//! Reading Polymarket against a made-up one on this machine: its data service, its live
//! feed and a node of Polygon. Every account, trade and amount here is invented.
use super::*;
use crate::{
    follow::{By, Item as Entry},
    net::tests::{Mock, amount, local_ws, market, rpc, settings, upgrade},
    orders::Portfolio,
    poly::Accounts,
    protocol::{
        Direction::{self, D, U},
        keccak, topic_address,
    },
};
use std::{
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering::SeqCst},
    },
};
use tokio::task::JoinHandle;
use url::Url;

const QUICK: Pace = Pace {
    tick: Duration::from_millis(10),
    list: Duration::from_millis(40),
    fed: Duration::from_millis(250),
    alone: Duration::from_millis(60),
    after: Duration::from_millis(60),
    apart: Duration::from_millis(5),
    quiet: Duration::from_millis(200),
    gather: Duration::from_millis(600),
    ping: Duration::from_millis(50),
    silent: Duration::from_secs(20),
};
const FIRST: &str = "0x00000000000000000000000000000000000b0b01";
const SECOND: &str = "0x00000000000000000000000000000000000b0b02";

/// A trade as the data service has it. `ago` is in seconds.
fn row(who: &str, start: i64, side: &str, up: bool, qty: f64, tx: &str, ago: i64) -> Value {
    json!({
        "proxy_wallet": who, "side": side, "size": qty, "price": 0.5,
        "timestamp": now() / 1000 - ago, "slug": format!("btc-updown-5m-{}", start / 1000),
        "outcome": if up { "Up" } else { "Down" }, "name": "", "transaction_hash": keccak(tx),
    })
}
/// The same as the live feed tells it.
fn spoken(row: &Value) -> Value {
    json!({
        "proxyWallet": row["proxy_wallet"], "side": row["side"], "size": row["size"],
        "price": row["price"], "timestamp": row["timestamp"], "slug": row["slug"],
        "eventSlug": row["slug"], "outcome": row["outcome"], "name": row["name"],
        "transactionHash": row["transaction_hash"],
    })
}

/// The data service and the node.
#[derive(Default)]
struct Site {
    trades: Mutex<Vec<Value>>,
    /// What the service answers instead of trades, with a line for the header.
    refuse: Mutex<Option<(u16, &'static str)>>,
    /// Rows on one page. All of them with 0.
    page: AtomicU64,
    refused: AtomicU64,
    /// The questions about trades, as they were asked.
    asked: Mutex<Vec<BTreeMap<String, String>>>,
    /// Cash by account, in millionths of a dollar. The node is down without any.
    cash: Mutex<BTreeMap<String, u64>>,
    looks: AtomicU64,
}
impl Site {
    fn has(&self, rows: &[&Value]) {
        let mut all = self.trades.lock().unwrap();
        all.extend(rows.iter().map(|r| (*r).clone()));
    }
    fn refuse(&self, with: Option<(u16, &'static str)>) {
        *self.refuse.lock().unwrap() = with;
    }
    fn asked(&self) -> usize {
        self.asked.lock().unwrap().len()
    }
    fn answer(&self, line: &str, body: &Value) -> (u16, Value, &'static str) {
        let path = line.split(' ').nth(1).unwrap_or_default();
        if path.starts_with("/polygon/") {
            self.looks.fetch_add(1, SeqCst);
            let (code, answer) = self.node(body);
            return (code, answer, "");
        }
        let Some((_, query)) = path.split_once("/poly/v2/trades?") else {
            return (404, Value::Null, "");
        };
        let query = url::form_urlencoded::parse(query.as_bytes())
            .into_owned()
            .collect::<BTreeMap<String, String>>();
        self.asked.lock().unwrap().push(query.clone());
        if let Some((code, header)) = *self.refuse.lock().unwrap() {
            self.refused.fetch_add(1, SeqCst);
            return (code, json!({"error": "no"}), header);
        }
        assert_eq!(query["taker_only"], "false");
        let since = query["start"].parse::<i64>().unwrap();
        let all = self.trades.lock().unwrap();
        // The newest first, as the service gives them.
        let mine = all
            .iter()
            .rev()
            .filter(|r| r["proxy_wallet"] == query["user"].as_str())
            .filter(|r| r["timestamp"].as_i64().is_some_and(|t| t >= since))
            .cloned()
            .collect::<Vec<_>>();
        let at = query.get("cursor").map_or(0, |c| c.parse().unwrap());
        let size = match self.page.load(SeqCst) {
            0 => query["limit"].parse::<usize>().unwrap(),
            n => n as usize,
        };
        let more = mine.len() > at + size;
        let next = more.then(|| (at + size).to_string());
        let rows = mine.into_iter().skip(at).take(size).collect::<Vec<_>>();
        let pages = json!({"limit": size, "offset": at, "has_more": more, "next_cursor": next});
        (200, json!({"data": rows, "pagination": pages}), "")
    }
    fn node(&self, body: &Value) -> (u16, Value) {
        let cash = self.cash.lock().unwrap();
        let call = &body["params"][0];
        if cash.is_empty() || body["method"] != "eth_call" || call["to"] != MULTICALL {
            return (500, Value::Null);
        }
        let asked = cash
            .iter()
            .filter(|(a, _)| {
                let data = call["data"].as_str().unwrap();
                data.contains(&topic_address(a)[2..])
            })
            .collect::<Vec<_>>();
        let mut words = vec![7, 64, asked.len() as u64];
        words.extend((0..asked.len()).map(|i| (32 * asked.len() + 64 * i) as u64));
        words.extend(asked.iter().flat_map(|(_, n)| [32, **n]));
        let data = words.iter().map(|w| format!("{w:064x}"));
        rpc(json!(format!("0x{}", data.collect::<String>())))
    }
}

enum Say {
    /// A trade of somebody, on the topic it belongs to.
    Trade(Value),
    Text(String),
    HangUp,
}
/// The live feed. It hears what it is asked for and says what a test has it say.
struct Feed {
    url: Url,
    say: mpsc::UnboundedSender<Say>,
    heard: Arc<Mutex<Vec<String>>>,
    lines: Arc<AtomicU64>,
    task: JoinHandle<()>,
}
impl Drop for Feed {
    fn drop(&mut self) {
        self.task.abort();
    }
}
impl Feed {
    async fn start() -> Result<Self> {
        let (listener, url) = local_ws().await?;
        let (say, mut said) = mpsc::unbounded_channel();
        let heard = Arc::<Mutex<Vec<String>>>::default();
        let lines = Arc::new(AtomicU64::new(0));
        let (ears, count) = (heard.clone(), lines.clone());
        let task = tokio::spawn(async move {
            loop {
                let Ok(mut ws) = upgrade(&listener, false).await else {
                    continue;
                };
                count.fetch_add(1, SeqCst);
                loop {
                    let text = tokio::select! {
                        frame = ws.next_frame() => {
                            let Ok(frame) = frame else { break };
                            let text = String::from_utf8_lossy(frame.payload()).into_owned();
                            ears.lock().unwrap().push(text);
                            continue;
                        }
                        Some(say) = said.recv() => match say {
                            Say::Trade(v) => json!({
                                "topic": "activity", "type": "trades", "timestamp": now(),
                                "connection_id": "x", "payload": v,
                            }).to_string(),
                            Say::Text(text) => text,
                            Say::HangUp => break,
                        },
                    };
                    if ws.send(Frame::text(text)).await.is_err() {
                        break;
                    }
                }
            }
        });
        Ok(Self {
            url,
            say,
            heard,
            lines,
            task,
        })
    }
    fn tells(&self, rows: &[&Value]) {
        for row in rows {
            self.say.send(Say::Trade(spoken(row))).unwrap();
        }
    }
    fn heard(&self, text: &str) -> usize {
        let heard = self.heard.lock().unwrap();
        heard.iter().filter(|h| h.contains(text)).count()
    }
}

/// A bot that watches Polymarket, with one round on Predict that has run for a minute.
struct Bot {
    net: Arc<Network>,
    c: Connection,
    site: Arc<Site>,
    feed: Feed,
    start: i64,
    path: PathBuf,
    _dir: tempfile::TempDir,
    _service: Mock,
    task: Option<JoinHandle<Result<()>>>,
}
impl Drop for Bot {
    fn drop(&mut self) {
        if let Some(task) = &self.task {
            task.abort();
        }
    }
}
impl Bot {
    async fn new() -> Result<Self> {
        let (cfg, w) = settings()?;
        let mut m = market()?;
        m.start -= m.start % 1000;
        (m.end, m.valid_until) = (m.start + 300_000, m.start + 300_000);
        let site = Arc::<Site>::default();
        let served = site.clone();
        let service = Mock::start_with_headers(move |line, body| served.answer(line, body)).await?;
        let feed = Feed::start().await?;
        let http = ReadClients::local(service.url.clone(), feed.url.clone())?;
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("test.sqlite");
        let net = Network::new(&path, cfg, w, http, vec![m.clone()])?;
        let c = crate::db::open(&path)?;
        crate::db::put(&c, "health:BSC RPC", &true)?;
        let bot = Self {
            net: Arc::new(net),
            c,
            site,
            feed,
            start: m.start,
            path,
            _dir: dir,
            _service: service,
            task: None,
        };
        bot.fresh_book().await;
        Ok(bot)
    }
    /// With the first account on the list since `ago` milliseconds, and the feed at work.
    async fn copying(ago: i64) -> Result<Self> {
        let mut bot = Self::new().await?;
        bot.list(&[(FIRST, true)], false, now() - ago)?;
        bot.run();
        bot.feed_works().await?;
        Ok(bot)
    }
    /// The book of the round is as new as its age limit asks for.
    async fn fresh_book(&self) {
        let mut cache = self.net.cache.write().await;
        cache.book(
            "77",
            Book {
                time: now(),
                bids: vec![(amount("0.49"), amount("1000"))],
                asks: vec![(amount("0.51"), amount("1000"))],
            },
        );
    }
    fn list(&self, who: &[(&str, bool)], remove: bool, time: i64) -> Result<()> {
        let items = who
            .iter()
            .map(|(a, follow)| Entry {
                address: (*a).to_owned(),
                follow: *follow,
                name: String::new(),
            })
            .collect::<Vec<_>>();
        let mut c = crate::db::open(&self.path)?;
        let cfg = &self.net.cfg;
        crate::db::write(&mut c, |c| {
            let seen = poly::preview(c, cfg, &items, remove, time)?.revision;
            poly::change(c, cfg, &items, remove, By::Web, time, &seen)
        })?;
        Ok(())
    }
    fn run(&mut self) {
        let net = self.net.clone();
        self.task = Some(tokio::spawn(async move { net.poly_watch(QUICK).await }));
    }
    async fn feed_works(&self) -> Result<()> {
        until("a line", || Ok(self.feed.lines.load(SeqCst) > 0)).await?;
        self.feed.tells(&[&self.other()]);
        until("the feed", || Ok(self.health(FEED)? == Some(true))).await?;
        // What the feed tells counts once the service has been read after that.
        let asked = self.site.asked();
        until("a reading", || Ok(self.site.asked() > asked + 1)).await
    }
    /// A trade of somebody who is not watched.
    fn other(&self) -> Value {
        let who = "0x00000000000000000000000000000000000b0bff";
        row(who, self.start, "BUY", true, 1.0, "somebody", 0)
    }
    fn bet(&self, side: &str, up: bool, qty: f64, tx: &str, ago: i64) -> Value {
        row(FIRST, self.start, side, up, qty, tx, ago)
    }
    fn health(&self, source: &str) -> Result<Option<bool>> {
        crate::db::get(&self.c, &format!("health:{source}"))
    }
    fn why(&self, source: &str) -> Result<String> {
        Ok(crate::db::get(&self.c, &format!("why:{source}"))?.unwrap_or_default())
    }
    /// The decisions about bets of an account, with the reason of each.
    fn decisions(&self) -> Result<Vec<(String, String)>> {
        let mut q = self
            .c
            .prepare("SELECT side||outcome,reason FROM decisions ORDER BY rowid")?;
        let rows = q.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }
    fn reasons(&self) -> Result<Vec<String>> {
        Ok(self.decisions()?.into_iter().map(|x| x.1).collect())
    }
    fn target(&self, dir: Direction) -> Result<Amount> {
        let wallet = poly::id(FIRST);
        let known = crate::engine::Engine::target_qty(&self.c, "77", &wallet, dir)?;
        Ok(known.unwrap_or(ZERO))
    }
    fn held(&self) -> Result<Amount> {
        let p = Portfolio::load(&self.c, &self.net.cfg, now())?;
        Ok(p.positions.values().map(|p| p.qty).max().unwrap_or(ZERO))
    }
}
/// Waits for something that the bot does by itself.
async fn until(what: &str, mut done: impl FnMut() -> Result<bool>) -> Result<()> {
    let began = Instant::now();
    while !done()? {
        ensure!(began.elapsed() < Duration::from_secs(10), "no {what}");
        sleep(Duration::from_millis(5)).await;
    }
    Ok(())
}

#[tokio::test]
async fn a_bet_the_feed_tells_of_is_copied_at_once_and_counts_once() -> Result<()> {
    let bot = Bot::copying(3_600_000).await?;
    let pieces = [
        bot.bet("BUY", true, 700.0, "one", 1),
        bot.bet("BUY", true, 300.0, "one", 1),
    ];
    // The service is silent, so that all of it comes from the feed. One piece comes twice.
    bot.fresh_book().await;
    bot.feed.tells(&[&pieces[0], &pieces[1], &pieces[0]]);
    until("a purchase", || Ok(!bot.decisions()?.is_empty())).await?;
    assert_eq!(bot.decisions()?, [("BUYU".to_owned(), "BUY".to_owned())]);
    assert_eq!(bot.target(U)?, amount("1000"));
    let held = bot.held()?;
    assert!(held > ZERO);

    // The service has a third piece, of the same size and price as the first.
    bot.site.has(&[&pieces[0], &pieces[1], &pieces[0]]);
    until("the third piece", || Ok(bot.target(U)? == amount("1700"))).await?;
    let asked = bot.site.asked();
    until("more readings", || Ok(bot.site.asked() > asked + 3)).await?;
    assert_eq!((bot.reasons()?.len(), bot.target(U)?), (2, amount("1700")));

    // A sale of half of it.
    bot.fresh_book().await;
    let sale = bot.bet("SELL", true, 850.0, "two", 1);
    bot.feed.tells(&[&sale]);
    until("the sale", || Ok(bot.reasons()?.len() == 3)).await?;
    assert_eq!(bot.reasons()?[2], "SELL");
    assert_eq!(bot.target(U)?, amount("850"));
    assert!(!crate::db::flag(&bot.c, "pause")? && !crate::db::flag(&bot.c, "lock:77")?);
    assert_eq!(bot.health(TRADES)?, Some(true));
    // The feed was asked for the round that runs and for the next one, by name.
    let length = 300_000;
    let first = now() / length * length;
    for start in [first, first + length] {
        let name = format!("btc-updown-5m-{}", start / 1000);
        assert_eq!(bot.feed.heard(&name), 1, "{name}");
    }
    assert!(bot.feed.heard("ping") > 0);
    Ok(())
}

#[tokio::test]
async fn the_service_alone_is_enough_while_the_feed_is_down() -> Result<()> {
    let mut bot = Bot::new().await?;
    bot.feed.task.abort();
    bot.list(&[(FIRST, true)], false, now() - 3_600_000)?;
    bot.run();
    until("an answer", || Ok(bot.health(TRADES)? == Some(true))).await?;
    until("a fault", || Ok(bot.health(FEED)? == Some(false))).await?;
    assert!(!bot.why(FEED)?.is_empty());
    bot.fresh_book().await;
    bot.site.has(&[&bot.bet("BUY", false, 1000.0, "one", 2)]);
    until("a purchase", || Ok(!bot.decisions()?.is_empty())).await?;
    assert_eq!(bot.decisions()?, [("BUYD".to_owned(), "BUY".to_owned())]);
    assert_eq!(bot.target(D)?, amount("1000"));
    Ok(())
}

/// A sale is followed by the share of the holding that it was. What was bought while the
/// line was down has to be known first.
#[tokio::test]
async fn what_a_new_line_tells_waits_until_the_service_has_been_read() -> Result<()> {
    let bot = Bot::copying(3_600_000).await?;
    bot.fresh_book().await;
    let first = bot.bet("BUY", true, 1000.0, "one", 2);
    bot.site.has(&[&first]);
    bot.feed.tells(&[&first]);
    until("a purchase", || Ok(bot.reasons()? == ["BUY"])).await?;
    let held = bot.held()?;
    // The line drops, and the service cannot be read.
    bot.site.refuse(Some((503, "")));
    until("a fault", || Ok(bot.health(TRADES)? == Some(false))).await?;
    assert!(bot.why(TRADES)?.contains("读取 Poly 0x000000… 的成交失败"));
    bot.feed.say.send(Say::HangUp).unwrap();
    until("a new line", || Ok(bot.feed.lines.load(SeqCst) == 2)).await?;
    // Meanwhile 1000 more were bought. Of the 2000, half are sold.
    let more = bot.bet("BUY", true, 1000.0, "two", 1);
    let sale = bot.bet("SELL", true, 1000.0, "three", 0);
    bot.feed.tells(&[&bot.other(), &sale]);
    until("the feed", || Ok(bot.health(FEED)? == Some(true))).await?;
    sleep(Duration::from_millis(300)).await;
    assert_eq!(
        bot.reasons()?,
        ["BUY"],
        "decided before the service was read"
    );
    bot.fresh_book().await;
    bot.site.has(&[&more, &sale]);
    bot.site.refuse(None);
    until("the sale", || Ok(bot.reasons()?.len() == 3)).await?;
    let sides = bot
        .decisions()?
        .into_iter()
        .map(|x| x.0)
        .collect::<Vec<_>>();
    assert_eq!(sides, ["BUYU", "BUYU", "SELLU"]);
    assert_eq!(bot.target(U)?, amount("1000"));
    // Half of what we held was sold with it. All of it would have been without the buy.
    assert_eq!(bot.reasons()?[2], "SELL");
    assert_eq!(bot.held()?, held.ratio(crate::units::ONE, amount("2"))?);
    Ok(())
}

#[tokio::test]
async fn bets_from_before_the_list_or_the_start_are_only_taken_in() -> Result<()> {
    let mut bot = Bot::new().await?;
    // Two of the first account: one before it was added, one while the bot was off. One of
    // the second a moment ago, which can still be copied.
    bot.list(&[(FIRST, true)], false, now() - 40_000)?;
    bot.list(&[(SECOND, true)], false, now() - 3_600_000)?;
    bot.site.has(&[
        &bot.bet("BUY", true, 400.0, "one", 50),
        &bot.bet("BUY", true, 600.0, "two", 30),
        &row(SECOND, bot.start, "BUY", false, 1000.0, "three", 3),
    ]);
    bot.fresh_book().await;
    bot.run();
    until("three", || Ok(bot.reasons()?.len() == 3)).await?;
    assert_eq!(bot.reasons()?, ["历史补账", "历史补账", "BUY"]);
    let notes = {
        let mut q = bot.c.prepare(
            "SELECT detail FROM decision_notes n JOIN decisions d ON d.id=n.id
             WHERE d.history=1 ORDER BY d.rowid",
        )?;
        let rows = q.query_map([], |r| r.get::<_, String>(0))?;
        rows.collect::<rusqlite::Result<Vec<_>>>()?
    };
    assert!(notes[0].contains("加入 Poly 名单前的下注"), "{notes:?}");
    assert!(notes[1].contains("机器人启动前的下注"), "{notes:?}");
    assert_eq!(bot.target(U)?, amount("1000"));
    // The first reading goes back over the round that ran before, the later ones not.
    until("readings", || Ok(bot.site.asked() > 6)).await?;
    let asked = bot.site.asked.lock().unwrap().clone();
    let since = |q: &BTreeMap<String, String>| now() / 1000 - q["start"].parse::<i64>().unwrap();
    assert!((1798..1810).contains(&since(&asked[0])), "{:?}", asked[0]);
    let last = asked.last().unwrap();
    assert!((118..140).contains(&since(last)), "{last:?}");
    assert_eq!((last["limit"].as_str(), last.get("cursor")), ("1000", None));
    Ok(())
}

#[tokio::test]
async fn an_account_nobody_wants_any_more_is_left_alone() -> Result<()> {
    let bot = Bot::copying(3_600_000).await?;
    until("cash", || Ok(bot.site.looks.load(SeqCst) > 0)).await?;
    assert!(bot.health(TRADES)?.is_some() && bot.health(FEED)?.is_some());
    bot.list(&[(FIRST, true)], true, now())?;
    until("rest", || {
        Ok(bot.health(TRADES)?.is_none() && bot.health(FEED)?.is_none())
    })
    .await?;
    let left: i64 = bot.c.query_row(
        "SELECT count(*) FROM kv WHERE key LIKE '%:Poly %'",
        [],
        |r| r.get(0),
    )?;
    assert_eq!(left, 0);
    let asked = bot.site.asked();
    bot.site.has(&[&bot.bet("BUY", true, 1000.0, "one", 1)]);
    sleep(Duration::from_millis(400)).await;
    assert_eq!((bot.site.asked(), bot.decisions()?.len()), (asked, 0));
    // Wanted again.
    bot.list(&[(SECOND, true)], false, now())?;
    until("a line", || Ok(bot.feed.lines.load(SeqCst) == 2)).await?;
    until("a question", || Ok(bot.site.asked() > asked)).await?;
    Ok(())
}

#[tokio::test]
async fn a_limit_of_the_service_is_waited_out() -> Result<()> {
    let mut bot = Bot::new().await?;
    bot.list(&[(FIRST, true)], false, now() - 3_600_000)?;
    bot.site.refuse(Some((429, "Retry-After: 2\r\n")));
    bot.run();
    until("a fault", || Ok(bot.health(TRADES)? == Some(false))).await?;
    let began = Instant::now();
    bot.site.refuse(None);
    until("an answer", || Ok(bot.health(TRADES)? == Some(true))).await?;
    let waited = began.elapsed().as_millis();
    assert!((1500..6000).contains(&waited), "{waited}");
    assert_eq!(bot.site.refused.load(SeqCst), 1, "asked in spite of it");
    // Any other caller is told so without a request.
    bot.site.refuse(Some((429, "Retry-After: 30\r\n")));
    until("the limit", || Ok(bot.health(TRADES)? == Some(false))).await?;
    let e = bot.net.http.poly_trades(FIRST, 0).await.unwrap_err();
    assert!(format!("{e:#}").contains("接口限流中，约"), "{e:#}");
    Ok(())
}

#[tokio::test]
async fn all_pages_are_read_and_rows_of_somebody_else_are_refused() -> Result<()> {
    let bot = Bot::new().await?;
    let rows = (0..7)
        .map(|i| bot.bet("BUY", true, 10.0 + i as f64, &format!("page {i}"), 5))
        .collect::<Vec<_>>();
    bot.site.has(&rows.iter().collect::<Vec<_>>());
    bot.site.page.store(3, SeqCst);
    let all = bot.net.http.poly_trades(FIRST, now() - 60_000).await?;
    assert_eq!((all.len(), bot.site.asked()), (7, 3));
    let mut sizes = all.iter().map(|t| t.qty).collect::<Vec<_>>();
    sizes.sort();
    assert_eq!((sizes[0], sizes[6]), (amount("10"), amount("16")));
    assert!(bot.net.http.poly_trades(SECOND, 0).await?.is_empty());

    let page_of = |rows: Value| page(&json!({"data": rows, "pagination": {}}), FIRST);
    let mut odd = rows[0].clone();
    odd["side"] = json!("HOLD");
    // One that makes no sense does not hide the others. When none does, something is wrong.
    assert_eq!(page_of(json!([odd, rows[1]]))?.0.len(), 1);
    assert!(page_of(json!([odd])).is_err());
    assert!(
        page_of(json!([
            rows[0],
            row(SECOND, bot.start, "BUY", true, 1.0, "x", 0)
        ]))
        .is_err()
    );
    assert!(page(&json!({"error": "no"}), FIRST).is_err());
    assert_eq!(page_of(json!([]))?, (vec![], None));
    // More pages without a word on where they are cannot be asked for.
    let more = json!({"data": [], "pagination": {"has_more": true, "next_cursor": null}});
    assert_eq!(page(&more, FIRST)?.1, None);
    Ok(())
}

#[tokio::test]
async fn names_other_markets_and_addresses_without_a_trade_are_noted() -> Result<()> {
    let mut bot = Bot::new().await?;
    let mut elsewhere = bot.bet("BUY", true, 5.0, "one", 7);
    elsewhere["slug"] = json!("will-it-rain");
    elsewhere["outcome"] = json!("Yes");
    elsewhere["name"] = json!("somebody");
    bot.site.has(&[&elsewhere]);
    bot.list(&[(FIRST, true), (SECOND, false)], false, now() - 3_600_000)?;
    bot.run();
    let wallet = poly::id(FIRST);
    until("a name", || {
        Ok(poly::labels(&bot.c)?[&wallet] == "somebody（Poly）")
    })
    .await?;
    let bets = follow::last_bets_at(&bot.c, now())?;
    assert_eq!(
        bets[&wallet].latest_detail().unwrap().0,
        elsewhere["timestamp"].as_i64().unwrap() * 1000
    );
    assert!(bot.decisions()?.is_empty());
    // The second address has no trade at all.
    let doubts = || -> Result<Vec<String>> {
        let mut q = bot.c.prepare("SELECT body FROM alerts WHERE kind=?")?;
        let rows = q.query_map([poly::DOUBTFUL], |r| r.get(0))?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    };
    until("a doubt", || Ok(!doubts()?.is_empty())).await?;
    let asked = bot.site.asked();
    until("more readings", || Ok(bot.site.asked() > asked + 6)).await?;
    let doubts = doubts()?;
    assert!(
        doubts.len() == 1 && doubts[0].contains(SECOND),
        "{doubts:?}"
    );
    // That was asked for over all time, and once.
    let asked = bot.site.asked.lock().unwrap();
    let ever = asked
        .iter()
        .filter(|q| q["start"] == "1")
        .collect::<Vec<_>>();
    assert_eq!((ever.len(), ever[0]["user"].as_str()), (1, SECOND));
    Ok(())
}

#[tokio::test]
async fn the_cash_of_the_accounts_is_read_with_one_question() -> Result<()> {
    let mut bot = Bot::new().await?;
    bot.site.cash.lock().unwrap().extend([
        (FIRST.to_owned(), 1_234_567_890),
        (SECOND.to_owned(), 5_000_000),
    ]);
    bot.list(&[(FIRST, true), (SECOND, false)], false, now())?;
    bot.run();
    until("cash", || Ok(poly::cash(&bot.c, FIRST)?.is_some())).await?;
    assert_eq!(poly::cash(&bot.c, FIRST)?, Some(amount("1234.56789")));
    assert_eq!(poly::cash(&bot.c, SECOND)?, Some(amount("5")));
    assert_eq!(bot.site.looks.load(SeqCst), 1);
    until("health", || Ok(bot.health(CASH)? == Some(true))).await?;
    let sent: String = bot.c.query_row(
        "SELECT body FROM alerts WHERE kind='余额超线'",
        [],
        |r| r.get(0),
    )?;
    assert!(
        sent.contains("现金 1234.56 U") || sent.contains("现金 1234.57 U"),
        "{sent}"
    );
    Ok(())
}

#[tokio::test]
async fn a_line_over_which_nothing_comes_is_a_dead_one() -> Result<()> {
    let mut bot = Bot::new().await?;
    bot.list(&[(FIRST, true)], false, now())?;
    let net = bot.net.clone();
    let pace = Pace {
        silent: Duration::from_millis(300),
        ..QUICK
    };
    bot.task = Some(tokio::spawn(async move { net.poly_watch(pace).await }));
    until("a line", || Ok(bot.feed.lines.load(SeqCst) == 1)).await?;
    // Words that are no trades: answers to the pings, and a message about something else.
    for text in [
        "",
        "pong",
        r#"{"message":"Connected"}"#,
        r#"{"topic":"comments","payload":{}}"#,
    ] {
        bot.feed.say.send(Say::Text(text.to_owned())).unwrap();
    }
    until("a second line", || Ok(bot.feed.lines.load(SeqCst) == 2)).await?;
    assert_eq!(bot.health(FEED)?, Some(false));
    assert!(
        bot.why(FEED)?.contains("没有收到任何人的成交"),
        "{}",
        bot.why(FEED)?
    );
    Ok(())
}

/// Bets on Polymarket are in no block of ours, and what is told of trades on Predict has no
/// word on them. A node that is down still stops an order.
#[tokio::test]
async fn the_records_of_our_chain_say_nothing_about_a_bet_there() -> Result<()> {
    let bot = Bot::new().await?;
    let faults =
        |wallet: &str| crate::engine::source_faults(&bot.c, &bot.net.cfg, "77", wallet, now());
    assert_eq!(faults(&poly::id(FIRST))?, Vec::<&str>::new());
    assert_eq!(faults(FIRST)?.len(), 2);
    crate::db::put(&bot.c, "health:BSC RPC", &false)?;
    assert_eq!(faults(&poly::id(FIRST))?, ["RPC节点异常"]);
    Ok(())
}

fn accounts(who: &[&str], added: i64) -> Accounts {
    let account = |a: &&str| {
        let x = poly::Account {
            name: String::new(),
            follow: true,
            added_ms: added,
        };
        ((*a).to_owned(), x)
    };
    who.iter().map(account).collect()
}
fn trade(row: &Value) -> Trade {
    poly::trade(row).unwrap()
}

#[tokio::test]
async fn the_desk_asks_for_the_rounds_around_now_and_keeps_none_for_long() -> Result<()> {
    let (cfg, _) = settings()?;
    let mut desk = Desk::new("btc-updown-5m-", 300, QUICK);
    let t = 1_800_000_000_000;
    assert_eq!(desk.wanted(t), Wanted::default());
    desk.list(&accounts(&[FIRST], t - 1), t);
    let names = |desk: &Desk, t: i64| desk.wanted(t).rounds.into_iter().collect::<Vec<_>>();
    // For half a minute after its end a round is still asked for.
    let name = |n: i64| format!("btc-updown-5m-{}", 1_800_000_000 + 300 * n);
    assert_eq!(names(&desk, t + 29_999), [name(-1), name(0), name(1)]);
    assert_eq!(names(&desk, t + 30_000), [name(0), name(1)]);
    assert_eq!(names(&desk, t + 299_999), [name(0), name(1)]);
    assert_eq!(names(&desk, t + 300_000), [name(0), name(1), name(2)]);

    // A bet in a round that Predict does not have yet waits for it.
    let mut m = market()?;
    (m.start, m.end) = (t + 300_000, t + 600_000);
    let mut bet = row(FIRST, m.start, "BUY", true, 10.0, "one", 0);
    bet["timestamp"] = json!(t / 1000 + 5);
    assert!(desk.hear(News::Trade(trade(&bet), t + 6000))?);
    assert!(!desk.hear(News::Trade(trade(&bet), t + 6100))?);
    // One of an account that is not watched does not.
    let mut other = bet.clone();
    other["proxy_wallet"] = json!(SECOND);
    assert!(!desk.hear(News::Trade(trade(&other), t + 6000))?);
    assert!(desk.ready(&cfg).is_empty());
    desk.rounds(vec![m.clone()], t + 7000);
    // What the feed tells counts once the service has been read, here without the feed.
    assert!(desk.ready(&cfg).is_empty());
    let reading = |trades: Vec<Trade>| Reading {
        account: FIRST.to_owned(),
        began: Instant::now(),
        began_ms: t + 7000,
        deep: true,
        trades: Ok(trades),
        never: None,
    };
    desk.take(reading(vec![]), t + 7100)?;
    let ready = desk.ready(&cfg);
    assert_eq!((ready.len(), ready[0].total.qty), (1, amount("10")));
    assert_eq!(
        (ready[0].came, ready[0].market.id.as_str()),
        (t + 6000, "77")
    );
    desk.given(&ready);
    assert!(desk.ready(&cfg).is_empty());
    // The service has less of it than the feed has told: nothing is taken back.
    let mut part = bet.clone();
    part["size"] = json!(4);
    desk.take(reading(vec![trade(&part)]), t + 8000)?;
    assert!(desk.ready(&cfg).is_empty());

    // Long after its end the round is gone, and a late word on it is of no use.
    desk.rounds(vec![], t + 600_000 + KEPT_MS - 1);
    assert_eq!(desk.accounts[FIRST].orders.len(), 1);
    desk.rounds(vec![], t + 600_000 + KEPT_MS);
    assert!(desk.accounts[FIRST].orders.is_empty() && desk.rounds.is_empty());
    assert!(!desk.hear(News::Trade(trade(&bet), t + 600_000 + KEPT_MS))?);
    assert!(desk.accounts[FIRST].orders.is_empty());
    // A round that Predict never had counts as a bet in another market.
    let never = t + 900_000;
    let mut bet = row(FIRST, never, "BUY", true, 10.0, "two", 0);
    bet["timestamp"] = json!(never / 1000 + 5);
    assert!(desk.hear(News::Trade(trade(&bet), never + 6000))?);
    desk.rounds(vec![], never + 300_000 + KEPT_MS);
    assert_eq!(desk.accounts[FIRST].elsewhere.0, never + 5000);
    Ok(())
}

#[tokio::test]
async fn the_desk_hands_on_in_the_order_things_happened() -> Result<()> {
    let (cfg, _) = settings()?;
    let mut desk = Desk::new("btc-updown-5m-", 300, QUICK);
    let mut m = market()?;
    m.start -= m.start % 1000;
    m.end = m.start + 300_000;
    let t = now();
    desk.list(&accounts(&[FIRST, SECOND], t - 3_600_000), t - 60_000);
    desk.rounds(vec![m.clone()], t);
    let bet = |who: &str, side: &str, tx: &str, ago: i64| {
        trade(&row(who, m.start, side, true, 10.0, tx, ago))
    };
    for (who, trades) in [
        (
            FIRST,
            vec![
                bet(FIRST, "SELL", "a", 5),
                bet(FIRST, "BUY", "b", 5),
                bet(FIRST, "BUY", "c", 9),
            ],
        ),
        (SECOND, vec![bet(SECOND, "BUY", "d", 7)]),
    ] {
        let reading = Reading {
            account: who.to_owned(),
            began: Instant::now(),
            began_ms: t,
            deep: true,
            trades: Ok(trades),
            never: None,
        };
        desk.take(reading, t)?;
    }
    let order = desk.ready(&cfg);
    let order = order.iter().map(|i| i.trade.tx.clone()).collect::<Vec<_>>();
    assert_eq!(order, ["c", "d", "b", "a"].map(keccak));

    // Taken off the list and put on it again: what was known is forgotten, and what was
    // bet before that is not copied.
    desk.list(&accounts(&[FIRST], t), t);
    assert!(desk.ready(&cfg).is_empty() && desk.accounts.len() == 1);
    // A reading that fails puts the next one off, for longer every time.
    let mut waits = vec![];
    for _ in 0..7 {
        desk.next = Instant::now();
        let failed = Reading {
            account: FIRST.to_owned(),
            began: Instant::now(),
            began_ms: t,
            deep: true,
            trades: Err(anyhow::anyhow!("no")),
            never: None,
        };
        desk.take(failed, t)?;
        waits.push((desk.next - Instant::now()).as_secs_f64().round() as u64);
        assert!(desk.next(t).is_none());
    }
    assert_eq!(waits, [1, 2, 4, 8, 16, 32, 32]);
    assert!(desk.state().unwrap().unwrap_err().contains("no"));
    Ok(())
}

/// The round that runs on Predict, as the market of the tests, with the first account on the
/// list for an hour.
fn running() -> Result<(Desk, Market)> {
    let mut m = market()?;
    m.start -= m.start % 1000;
    m.end = m.start + 300_000;
    let mut desk = Desk::new("btc-updown-5m-", 300, QUICK);
    desk.list(&accounts(&[FIRST], now() - 3_600_000), now() - 60_000);
    desk.rounds(vec![m.clone()], now());
    Ok((desk, m))
}

#[tokio::test]
async fn a_reading_begun_before_the_line_was_up_is_followed_by_another_at_once() -> Result<()> {
    let (cfg, _) = settings()?;
    let (mut desk, m) = running()?;
    let t = now();
    let empty = |began: Instant| Reading {
        account: FIRST.to_owned(),
        began,
        began_ms: t,
        deep: true,
        trades: Ok(vec![]),
        never: None,
    };
    let asks = |desk: &mut Desk| {
        desk.next = Instant::now();
        desk.next(t).is_some()
    };
    let before = Instant::now();
    assert!(asks(&mut desk));
    sleep(Duration::from_millis(2)).await;
    desk.hear(News::Up)?;
    // It is under way still, and nothing else is asked for the same account.
    assert!(!asks(&mut desk));
    let bet = trade(&row(FIRST, m.start, "BUY", true, 10.0, "one", 1));
    assert!(desk.hear(News::Trade(bet, t))?);
    // What was bought just before the line came about may be missing in this one.
    desk.take(empty(before), t)?;
    assert!(desk.ready(&cfg).is_empty() && asks(&mut desk));
    desk.take(empty(Instant::now()), t)?;
    assert_eq!(desk.ready(&cfg).len(), 1);
    // From here on at the usual pace.
    assert!(!asks(&mut desk));
    Ok(())
}

#[tokio::test]
async fn a_sale_the_feed_tells_of_stops_a_buy_that_is_on_its_way() -> Result<()> {
    let bot = Bot::new().await?;
    let (mut desk, m) = running()?;
    let mut shown = Shown::new();
    let t = now();
    let sold = |dir: Direction| {
        let wallet = poly::id(FIRST);
        let engine = &bot.net.engine;
        engine.has_recent_target_sell("77", &wallet, dir, t - 1000, t)
    };
    // The line has just come about. The service has not been read, so that the ledger gets
    // nothing yet.
    bot.net.poly_hear(&mut desk, &mut shown, News::Up).await?;
    let tell = |who: &str, side: &str, tx: &str| {
        News::Trade(trade(&row(who, m.start, side, true, 10.0, tx, 1)), t)
    };
    for news in [tell(FIRST, "BUY", "one"), tell(SECOND, "SELL", "two")] {
        bot.net.poly_hear(&mut desk, &mut shown, news).await?;
        assert!(!sold(U));
    }
    let sale = tell(FIRST, "SELL", "three");
    bot.net.poly_hear(&mut desk, &mut shown, sale).await?;
    assert!(sold(U) && !sold(D));
    assert!(desk.ready(&bot.net.cfg).is_empty());
    Ok(())
}

#[tokio::test]
async fn the_ledger_gets_when_a_bet_came_and_nothing_of_an_account_just_removed() -> Result<()> {
    let bot = Bot::new().await?;
    bot.list(&[(FIRST, true)], false, now() - 3_600_000)?;
    // Only rounds like those the bot trades are paired with one on Polymarket.
    for (id, asset, seconds) in [("78", "ETH", 300), ("79", "BTC", 900)] {
        let mut m = market()?;
        (m.id, m.asset, m.seconds) = (id.to_owned(), asset.to_owned(), seconds);
        let mut cache = bot.net.cache.write().await;
        cache.markets.insert(m.id.clone(), m);
    }
    let rounds = bot.net.poly_rounds().await;
    assert_eq!(rounds.iter().map(|m| &m.id).collect::<Vec<_>>(), ["77"]);

    let item = |tx: &str, came: i64| -> Result<Item> {
        let trade = trade(&bot.bet("BUY", true, 1000.0, tx, 3));
        let mut total = Total::default();
        total.add(&trade)?;
        Ok(Item {
            start: bot.start,
            key: trade.key(),
            trade,
            total,
            came,
            market: rounds[0].clone(),
            before: None,
        })
    };
    let came = now() - 700;
    bot.net.poly_give(vec![item("one", came)?]).await?;
    let sql = "SELECT group_concat(observed_ms) FROM decisions";
    let seen = || bot.c.query_row(sql, [], |r| r.get::<_, String>(0));
    assert_eq!(seen()?, came.to_string());
    // Taken off the list after the desk had looked at it the last time.
    crate::db::put(&bot.c, poly::ACCOUNTS, &Accounts::new())?;
    bot.net.poly_give(vec![item("two", now())?]).await?;
    assert_eq!(seen()?, came.to_string());
    Ok(())
}
