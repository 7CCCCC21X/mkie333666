//! Reading Polymarket against a made-up one on this machine: its data service, the service
//! that lists its markets, and nodes of Polygon. Every account, trade and amount here is
//! invented.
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
    units::ONE,
};
use futures_util::{SinkExt, future::join_all};
use std::{
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering::SeqCst},
    },
};
use tokio::task::JoinHandle;
use yawc::Frame;

const QUICK: Pace = Pace {
    tick: Duration::from_millis(10),
    list: Duration::from_millis(40),
    fed: Duration::from_millis(250),
    alone: Duration::from_millis(60),
    look: Duration::from_millis(50),
    quiet: Duration::from_millis(200),
    gather: Duration::from_millis(600),
    silent: Duration::from_secs(20),
    answer: PACE.answer,
    past: PACE.past,
};
const FIRST: &str = "0x00000000000000000000000000000000000b0b01";
const SECOND: &str = "0x00000000000000000000000000000000000b0b02";

/// A trade as the data service has it, in which the account took an offer. `ago` is in
/// seconds.
fn row(who: &str, start: i64, side: &str, up: bool, qty: f64, tx: &str, ago: i64) -> Value {
    json!({
        "proxy_wallet": who, "side": side, "size": qty, "price": 0.5,
        "timestamp": now() / 1000 - ago, "slug": format!("btc-updown-5m-{}", start / 1000),
        "outcome": if up { "Up" } else { "Down" }, "name": "", "transaction_hash": keccak(tx),
        // The service does not say this one, but goes by it when it is asked to.
        "took": true,
    })
}
/// The same, but somebody else took an offer of the account.
fn resting(mut row: Value) -> Value {
    row["took"] = json!(false);
    row
}
/// The number that stands for a side of a round.
fn token(start: i64, up: bool) -> u64 {
    start as u64 / 100 + if up { 1 } else { 2 }
}
/// The same as the exchange logs it.
fn logged(row: &Value) -> Value {
    let who = row["proxy_wallet"].as_str().unwrap();
    let slug = row["slug"].as_str().unwrap();
    // Every row that differs is an order of its own, unless it names the order.
    let order = row["order"].as_str().map(keccak);
    let order = order.unwrap_or_else(|| keccak(row.to_string()));
    let start = poly::round_start("btc-updown-5m-", slug);
    let token = start.map_or(9, |start| token(start, row["outcome"] == "Up"));
    let qty = row["size"].as_f64().unwrap() * 1e6;
    let cash = qty * row["price"].as_f64().unwrap();
    let sale = row["side"] == "SELL";
    let (given, got) = if sale { (qty, cash) } else { (cash, qty) };
    let words = [sale as u64, token, given as u64, got as u64, 0, 0, 0];
    let other = match row["took"] == true {
        true => poly::EXCHANGES[0],
        false => "0x00000000000000000000000000000000000b0bfe",
    };
    json!({
        "address": poly::EXCHANGES[0], "transactionHash": row["transaction_hash"],
        "blockNumber": "0x1", "logIndex": "0x1", "removed": false,
        "blockTimestamp": format!("0x{:x}", row["timestamp"].as_i64().unwrap()),
        "topics": [*poly::FILLED, order, topic_address(who), topic_address(other)],
        "data": words.iter().fold("0x".to_owned(), |s, w| s + &format!("{w:064x}")),
    })
}

/// The two services, and a node that is asked for the cash.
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
    /// The rounds that were looked up with each question, and whether that is refused.
    named: Mutex<Vec<Vec<String>>>,
    nameless: AtomicBool,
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
        if let Some((_, query)) = path.split_once("/gamma/events?") {
            let query = url::form_urlencoded::parse(query.as_bytes());
            let slugs = query.filter(|(name, _)| name == "slug");
            let slugs = slugs.map(|(_, x)| x.into_owned()).collect::<Vec<_>>();
            self.named.lock().unwrap().push(slugs.clone());
            if self.nameless.load(SeqCst) {
                return (502, Value::Null, "");
            }
            return (200, slugs.iter().map(|x| event(x)).collect(), "");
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
        let took = query["taker_only"].parse::<bool>().unwrap();
        let since = query["start"].parse::<i64>().unwrap();
        let all = self.trades.lock().unwrap();
        // The newest first, as the service gives them.
        let mine = all
            .iter()
            .rev()
            .filter(|r| r["proxy_wallet"] == query["user"].as_str())
            .filter(|r| r["timestamp"].as_i64().is_some_and(|t| t >= since))
            .filter(|r| !took || r["took"] == true)
            .cloned()
            .map(|mut r| {
                r.as_object_mut().unwrap().remove("took");
                r
            })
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

/// A round as the service that lists the markets gives it.
fn event(slug: &str) -> Value {
    let start = poly::round_start("btc-updown-5m-", slug).unwrap();
    let ids = [token(start, true), token(start, false)].map(|x| x.to_string());
    json!({"slug": slug, "markets": [{
        "slug": slug, "outcomes": json!(["Up", "Down"]).to_string(),
        "clobTokenIds": json!(ids).to_string(),
    }]})
}

enum Say {
    /// A log, to whoever has asked for the like.
    Log(Value),
    Text(String),
    HangUp,
}
/// What a node has seen, and how it does.
#[derive(Default)]
struct Seen {
    /// The requests, and the connections so far.
    heard: Mutex<Vec<Value>>,
    lines: AtomicU64,
    open: AtomicBool,
    /// Logs of blocks before now, and those of blocks that come while it looks for them.
    past: Mutex<Vec<Value>>,
    meanwhile: Mutex<Vec<Value>>,
    /// Its newest block.
    block: AtomicU64,
    /// It is of another chain, or gets no new block.
    other_chain: AtomicBool,
    still: AtomicBool,
    /// What it never answers: a method, or a subscription to this.
    deaf: Mutex<&'static str>,
}
/// The time that a block of it says, in seconds. There is one every one and a half, and what is
/// more than a whole second is left out.
fn stamp(block: u64) -> u64 {
    1_800_000_000 + block * 3 / 2
}
/// A node of Polygon with a new block every few milliseconds. It tells what a test has it
/// tell, to those who have asked for the like.
struct Node {
    url: Url,
    say: mpsc::UnboundedSender<Say>,
    seen: Arc<Seen>,
    task: JoinHandle<()>,
}
impl Drop for Node {
    fn drop(&mut self) {
        self.task.abort();
    }
}
fn matches(filter: &Value, log: &Value) -> bool {
    let has = |list: &Value, x: &Value| list.as_array().unwrap().contains(x);
    has(&filter["address"], &log["address"])
        && filter["topics"][0] == log["topics"][0]
        && filter["topics"][1].is_null()
        && has(&filter["topics"][2], &log["topics"][2])
}
impl Node {
    async fn start() -> Result<Self> {
        let (listener, url) = local_ws().await?;
        let (say, mut said) = mpsc::unbounded_channel();
        let seen = Arc::<Seen>::default();
        let at = seen.clone();
        let task = tokio::spawn(async move {
            at.block.store(0x1000, SeqCst);
            loop {
                at.open.store(false, SeqCst);
                let Ok(mut ws) = upgrade(&listener, false).await else {
                    continue;
                };
                at.lines.fetch_add(1, SeqCst);
                at.open.store(true, SeqCst);
                let (mut heads, mut topics) = (None, Vec::<(String, Value)>::new());
                let mut tick = interval(Duration::from_millis(15));
                let mut names = 0;
                'line: loop {
                    let push = |name: &str, x: &Value| {
                        let params = json!({"subscription": name, "result": x});
                        json!({"jsonrpc": "2.0", "method": "eth_subscription", "params": params})
                    };
                    let told = |topics: &[(String, Value)], log: &Value| {
                        let of = topics.iter().filter(|(_, filter)| matches(filter, log));
                        of.map(|(name, _)| push(name, log)).collect::<Vec<_>>()
                    };
                    let words = tokio::select! {
                        frame = ws.next_frame() => {
                            let Ok(frame) = frame else { break };
                            let Ok(q) = serde_json::from_slice::<Value>(frame.payload()) else {
                                break;
                            };
                            at.heard.lock().unwrap().push(q.clone());
                            let params = &q["params"];
                            let deaf = *at.deaf.lock().unwrap();
                            if q["method"] == deaf || params[0] == deaf {
                                continue;
                            }
                            let mut words = vec![];
                            let result = match q["method"].as_str().unwrap() {
                                "eth_chainId" if at.other_chain.load(SeqCst) => json!("0x38"),
                                "eth_chainId" => json!("0x89"),
                                "eth_subscribe" => {
                                    names += 1;
                                    let name = format!("0x{names:x}");
                                    match params[0].as_str().unwrap() {
                                        "newHeads" => heads = Some(name.clone()),
                                        _ => topics.push((name.clone(), params[1].clone())),
                                    }
                                    json!(name)
                                }
                                "eth_unsubscribe" => {
                                    topics.retain(|(name, _)| params[0] != **name);
                                    json!(true)
                                }
                                "eth_getLogs" => {
                                    for log in at.meanwhile.lock().unwrap().drain(..) {
                                        words.extend(told(&topics, &log));
                                    }
                                    let past = at.past.lock().unwrap();
                                    let past = past.iter().filter(|x| matches(&params[0], x));
                                    past.cloned().collect()
                                }
                                other => panic!("asked for {other}"),
                            };
                            words.push(json!({"jsonrpc": "2.0", "id": q["id"], "result": result}));
                            words
                        }
                        _ = tick.tick(), if !at.still.load(SeqCst) => {
                            let block = at.block.fetch_add(1, SeqCst) + 1;
                            let head = json!({
                                "number": format!("0x{block:x}"),
                                "timestamp": format!("0x{:x}", stamp(block)),
                            });
                            heads.iter().map(|name| push(name, &head)).collect()
                        }
                        Some(say) = said.recv() => match say {
                            Say::Log(log) => told(&topics, &log),
                            Say::Text(text) => {
                                vec![serde_json::from_str(&text).unwrap()]
                            }
                            Say::HangUp => break,
                        },
                    };
                    for word in words {
                        if ws.send(Frame::text(word.to_string())).await.is_err() {
                            break 'line;
                        }
                    }
                }
            }
        });
        Ok(Self {
            url,
            say,
            seen,
            task,
        })
    }
    fn tells(&self, rows: &[&Value]) {
        for row in rows {
            self.say.send(Say::Log(logged(row))).unwrap();
        }
    }
    fn says(&self, text: Value) {
        self.say.send(Say::Text(text.to_string())).unwrap();
    }
    fn hang_up(&self) {
        self.say.send(Say::HangUp).unwrap();
    }
    fn lines(&self) -> u64 {
        self.seen.lines.load(SeqCst)
    }
    /// The parameters of every request for `method` so far.
    fn heard(&self, method: &str) -> Vec<Value> {
        let heard = self.seen.heard.lock().unwrap();
        let of = heard.iter().filter(|q| q["method"] == method);
        of.map(|q| q["params"].clone()).collect()
    }
}

/// A bot that watches Polymarket, with one round on Predict.
struct Bot {
    net: Arc<Network>,
    c: Connection,
    site: Arc<Site>,
    nodes: [Node; 2],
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
        let (mut cfg, w) = settings()?;
        // No test here is about an old book, and a busy machine is not to make one.
        cfg.book_age = 30_000;
        let mut m = market()?;
        // Rounds begin every five minutes by the clock. In its last minute the one that runs
        // is of no use here. The next one can be traded on already.
        m.start = (now() + 60_000) / 300_000 * 300_000;
        (m.end, m.valid_until) = (m.start + 300_000, m.start + 300_000);
        let site = Arc::<Site>::default();
        let served = site.clone();
        let service = Mock::start_with_headers(move |line, body| served.answer(line, body)).await?;
        let nodes = [Node::start().await?, Node::start().await?];
        let urls = nodes.iter().map(|n| n.url.clone()).collect();
        let http = ReadClients::local_nodes(vec![service.url.clone()], urls)?;
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("test.sqlite");
        let net = Network::new(&path, cfg, w, http, vec![m.clone()])?;
        let c = crate::db::open(&path)?;
        crate::db::put(&c, "health:BSC RPC", &true)?;
        let bot = Self {
            net: Arc::new(net),
            c,
            site,
            nodes,
            start: m.start,
            path,
            _dir: dir,
            _service: service,
            task: None,
        };
        bot.fresh_book().await;
        Ok(bot)
    }
    /// With the first account on the list for an hour, and both lines at work.
    async fn copying() -> Result<Self> {
        Self::copying_at(QUICK).await
    }
    async fn copying_at(pace: Pace) -> Result<Self> {
        let mut bot = Self::new().await?;
        bot.list(&[(FIRST, true)], false, now() - 3_600_000)?;
        bot.run_at(pace);
        until("both lines", || Ok(bot.past_read() == [1, 1])).await?;
        until("the lines", || Ok(bot.health(FEED)? == Some(true))).await?;
        // At the latest, what they tell counts once the service has been read after that.
        let asked = bot.site.asked();
        until("a reading", || Ok(bot.site.asked() > asked + 1)).await?;
        Ok(bot)
    }
    /// How often each node was asked for the blocks before.
    fn past_read(&self) -> [usize; 2] {
        [0, 1].map(|n| self.nodes[n].heard("eth_getLogs").len())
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
        self.run_at(QUICK);
    }
    fn run_at(&mut self, pace: Pace) {
        let net = self.net.clone();
        self.task = Some(tokio::spawn(async move { net.poly_watch(pace).await }));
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
async fn a_bet_the_nodes_tell_of_is_copied_at_once_and_counts_once() -> Result<()> {
    let bot = Bot::copying().await?;
    let pieces = [
        bot.bet("BUY", true, 700.0, "one", 1),
        bot.bet("BUY", true, 300.0, "one", 1),
    ];
    // The service is silent, so that all of it comes from the nodes. Both tell of it, and
    // one of them says a piece twice.
    bot.fresh_book().await;
    bot.nodes[0].tells(&[&pieces[0], &pieces[1], &pieces[0]]);
    bot.nodes[1].tells(&[&pieces[0], &pieces[1]]);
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
    bot.nodes[1].tells(&[&sale]);
    until("the sale", || Ok(bot.reasons()?.len() == 3)).await?;
    assert_eq!(bot.reasons()?[2], "SELL");
    assert_eq!(bot.target(U)?, amount("850"));
    assert!(!crate::db::flag(&bot.c, "pause")? && !crate::db::flag(&bot.c, "lock:77")?);
    assert_eq!(bot.health(TRADES)?, Some(true));
    // The nodes had said whether an offer was taken. The service was not asked for that.
    let asked = bot.site.asked.lock().unwrap();
    assert!(asked.iter().all(|q| q["taker_only"] == "false"));
    // The rounds around now and those of the next hour were looked up with one question.
    let named = bot.site.named.lock().unwrap();
    let round = |n: i64| format!("btc-updown-5m-{}", (now() / 300_000 + n) * 300);
    assert_eq!((named.len(), named[0].len()), (1, 14));
    assert!([-1, 0, 1, 11].iter().all(|n| named[0].contains(&round(*n))));
    Ok(())
}

#[tokio::test]
async fn the_service_alone_is_enough_while_no_node_can_be_reached() -> Result<()> {
    let mut bot = Bot::new().await?;
    bot.nodes.iter().for_each(|node| node.task.abort());
    bot.list(&[(FIRST, true)], false, now() - 3_600_000)?;
    bot.run();
    until("an answer", || Ok(bot.health(TRADES)? == Some(true))).await?;
    until("a fault", || Ok(bot.health(FEED)? == Some(false))).await?;
    until("both faults", || {
        let why = bot.why(FEED)?;
        Ok(why.starts_with("Polygon 节点 ") && why.matches("127.0.0.1 ").count() == 2)
    })
    .await?;
    bot.fresh_book().await;
    bot.site.has(&[&bot.bet("BUY", false, 1000.0, "one", 2)]);
    until("a purchase", || Ok(!bot.decisions()?.is_empty())).await?;
    assert_eq!(bot.decisions()?, [("BUYD".to_owned(), "BUY".to_owned())]);
    assert_eq!(bot.target(D)?, amount("1000"));
    Ok(())
}

/// What the switch for offers that others take goes by, from either source.
#[tokio::test]
async fn both_sources_say_whether_the_account_took_an_offer() -> Result<()> {
    let bot = Bot::copying().await?;
    // Whether an offer was taken in this transaction, once the ledger has it.
    let taker = |tx: &str| -> Result<Option<bool>> {
        let sql = "SELECT json_extract(payload,'$.taker') FROM raw WHERE id LIKE ?";
        let id = format!("poly:{}:%", keccak(tx));
        let found = bot.c.query_row(sql, [id], |r| r.get(0));
        Ok(rusqlite::OptionalExtension::optional(found)?)
    };
    let roles = || {
        let asked = bot.site.asked.lock().unwrap();
        asked.iter().filter(|q| q["taker_only"] == "true").count()
    };
    bot.nodes[0].tells(&[
        &resting(bot.bet("BUY", true, 5.0, "one", 1)),
        &bot.bet("BUY", true, 5.0, "two", 1),
    ]);
    until("the second", || Ok(taker("two")?.is_some())).await?;
    assert_eq!((taker("one")?, taker("two")?), (Some(false), Some(true)));
    assert_eq!(roles(), 0);
    bot.site
        .has(&[&resting(bot.bet("BUY", true, 5.0, "three", 1))]);
    until("the third", || Ok(taker("three")?.is_some())).await?;
    bot.site.has(&[&bot.bet("BUY", true, 5.0, "four", 1)]);
    until("the fourth", || Ok(taker("four")?.is_some())).await?;
    assert_eq!((taker("three")?, taker("four")?), (Some(false), Some(true)));
    // It is asked about once for each of the two. After that it is known.
    let asked = bot.site.asked();
    until("more readings", || Ok(bot.site.asked() > asked + 2)).await?;
    assert_eq!(roles(), 2);
    Ok(())
}

/// Has bought 1000 shares when both lines drop while the service cannot be read. The lines
/// come about again and tell of `past`.
async fn interrupted(bot: &Bot, past: &[&Value]) -> Result<Amount> {
    bot.fresh_book().await;
    let first = bot.bet("BUY", true, 1000.0, "one", 2);
    bot.site.has(&[&first]);
    bot.nodes[0].tells(&[&first]);
    until("a purchase", || Ok(bot.reasons()? == ["BUY"])).await?;
    let held = bot.held()?;
    bot.site.refuse(Some((503, "")));
    until("a fault", || Ok(bot.health(TRADES)? == Some(false))).await?;
    assert!(bot.why(TRADES)?.contains("读取 Poly 0x000000… 的成交失败"));
    for node in &bot.nodes {
        let past = past.iter().map(|x| logged(x));
        node.seen.past.lock().unwrap().extend(past);
        node.hang_up();
    }
    bot.fresh_book().await;
    until("new lines", || Ok(bot.past_read() == [2, 2])).await?;
    Ok(held)
}

/// What happened during a short break is in the blocks that a new line reads.
#[tokio::test]
async fn a_short_break_needs_no_reading_of_the_service() -> Result<()> {
    let bot = Bot::copying().await?;
    let more = bot.bet("BUY", true, 1000.0, "two", 1);
    let sale = bot.bet("SELL", true, 1000.0, "three", 0);
    let held = interrupted(&bot, &[&more, &sale]).await?;
    until("the sale", || Ok(bot.reasons()?.len() == 3)).await?;
    assert_eq!(bot.reasons()?[2], "SELL");
    assert_eq!(bot.target(U)?, amount("1000"));
    assert_eq!(bot.held()?, held.ratio(ONE, amount("2"))?);
    assert_eq!(bot.health(TRADES)?, Some(false));
    // How long a bet was on its way is kept for the one that was told when it happened.
    // The two from the blocks that the new lines read came when those were back.
    let timed: i64 = bot
        .c
        .query_row("SELECT count(*) FROM timings", [], |r| r.get(0))?;
    assert_eq!(timed, 1);
    Ok(())
}

/// A sale is followed by the share of the holding that it was. What was bought during a
/// longer one has to be known first.
#[tokio::test]
async fn after_a_long_break_what_new_lines_tell_waits_for_the_service() -> Result<()> {
    let short = Pace {
        past: Duration::ZERO,
        ..QUICK
    };
    let bot = Bot::copying_at(short).await?;
    // 1000 more were bought, which the nodes do not say. Of the 2000, half are sold.
    let more = bot.bet("BUY", true, 1000.0, "two", 1);
    let sale = bot.bet("SELL", true, 1000.0, "three", 0);
    let held = interrupted(&bot, &[&sale]).await?;
    until("the lines", || Ok(bot.health(FEED)? == Some(true))).await?;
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
    assert_eq!(bot.held()?, held.ratio(ONE, amount("2"))?);
    Ok(())
}

/// With one of the two nodes gone nothing has to wait, and nothing is reported.
#[tokio::test]
async fn one_node_is_enough() -> Result<()> {
    let bot = Bot::copying().await?;
    bot.nodes[0].task.abort();
    bot.nodes[1].tells(&[&bot.bet("BUY", true, 5.0, "one", 1)]);
    until("the first", || Ok(bot.target(U)? == amount("5"))).await?;
    bot.site.refuse(Some((503, "")));
    until("a fault", || Ok(bot.health(TRADES)? == Some(false))).await?;
    bot.nodes[1].tells(&[&bot.bet("BUY", true, 6.0, "two", 1)]);
    until("the second", || Ok(bot.target(U)? == amount("11"))).await?;
    assert_eq!(bot.health(FEED)?, Some(true));
    Ok(())
}

/// The chain knows a side of a round by a number, which has to be looked up.
#[tokio::test]
async fn bets_wait_while_the_rounds_cannot_be_looked_up() -> Result<()> {
    let mut bot = Bot::new().await?;
    bot.site.nameless.store(true, SeqCst);
    bot.list(&[(FIRST, true)], false, now() - 3_600_000)?;
    bot.run();
    until("a fault", || Ok(bot.health(FEED)? == Some(false))).await?;
    let why = bot.why(FEED)?;
    assert!(
        why.starts_with("查不到这几场在 Polymarket 的编号："),
        "{why}"
    );
    until("both lines", || Ok(bot.past_read() == [1, 1])).await?;
    bot.nodes[0].tells(&[&bot.bet("BUY", true, 5.0, "one", 1)]);
    let looks = || bot.site.named.lock().unwrap().len();
    let before = looks();
    until("more looks", || Ok(looks() > before + 2)).await?;
    assert!(bot.decisions()?.is_empty());
    bot.site.nameless.store(false, SeqCst);
    until("the bet", || Ok(bot.target(U)? == amount("5"))).await?;
    until("the lines", || Ok(bot.health(FEED)? == Some(true))).await?;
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
    // The first reading goes back over more than a day, the later ones not.
    until("readings", || Ok(bot.site.asked() > 12)).await?;
    let asked = bot.site.asked.lock().unwrap().clone();
    let since = |q: &BTreeMap<String, String>| now() / 1000 - q["start"].parse::<i64>().unwrap();
    let first = since(&asked[0]);
    assert!((89_998..90_010).contains(&first), "{:?}", asked[0]);
    // Who took an offer is only asked for as far back as that is not known.
    let took = asked.iter().find(|q| q["taker_only"] == "true").unwrap();
    assert!((0..60).contains(&since(took)), "{took:?}");
    let last = asked.last().unwrap();
    assert!((118..140).contains(&since(last)), "{last:?}");
    assert_eq!((last["limit"].as_str(), last.get("cursor")), ("1000", None));
    Ok(())
}

#[tokio::test]
async fn an_account_nobody_wants_any_more_is_left_alone() -> Result<()> {
    let bot = Bot::copying().await?;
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
    let open = |n: usize| bot.nodes[n].seen.open.load(SeqCst);
    until("silence", || Ok(!open(0) && !open(1))).await?;
    let asked = bot.site.asked();
    bot.site.has(&[&bot.bet("BUY", true, 1000.0, "one", 1)]);
    sleep(Duration::from_millis(800)).await;
    assert_eq!((bot.site.asked(), bot.decisions()?.len()), (asked, 0));
    assert_eq!([0, 1].map(|n| bot.nodes[n].lines()), [1, 1]);
    // Wanted again.
    bot.list(&[(SECOND, true)], false, now())?;
    until("lines", || Ok(open(0) && open(1))).await?;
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
    // What it said stands until it is asked again.
    sleep(Duration::from_millis(800)).await;
    let why = "读取 Poly 0x000000… 的成交失败：只读请求 HTTP 429";
    assert_eq!(bot.why(TRADES)?, why);
    until("an answer", || Ok(bot.health(TRADES)? == Some(true))).await?;
    let waited = began.elapsed().as_millis();
    assert!((1500..6000).contains(&waited), "{waited}");
    assert_eq!(bot.site.refused.load(SeqCst), 1, "asked in spite of it");
    // Any other caller is told so without a request.
    bot.site.refuse(Some((429, "Retry-After: 30\r\n")));
    until("the limit", || Ok(bot.health(TRADES)? == Some(false))).await?;
    let e = bot.net.http.poly_trades(FIRST, 0, false).await.unwrap_err();
    assert!(format!("{e:#}").contains("接口限流中，约"), "{e:#}");
    Ok(())
}

/// However many accounts there are, a service that fails gets one question at a time.
#[tokio::test]
async fn a_service_that_fails_is_not_asked_for_every_account() -> Result<()> {
    let mut bot = Bot::new().await?;
    let who = [FIRST, SECOND, "0x00000000000000000000000000000000000b0b03"];
    bot.list(&who.map(|a| (a, true)), false, now())?;
    bot.site.refuse(Some((503, "")));
    bot.run();
    until("a fault", || Ok(bot.health(TRADES)? == Some(false))).await?;
    sleep(Duration::from_millis(500)).await;
    let before = bot.site.asked();
    sleep(Duration::from_millis(1500)).await;
    let asked = bot.site.asked() - before;
    // One every quarter of a second.
    assert!((1..=7).contains(&asked), "{asked}");
    // Each of them has its turn.
    let all = bot.site.asked.lock().unwrap().clone();
    let last = all.iter().rev().take(6).map(|q| &q["user"]);
    assert_eq!(last.collect::<BTreeSet<_>>().len(), 3);
    Ok(())
}

/// The service refuses some of them when they come too close together.
#[tokio::test]
async fn questions_to_the_service_go_out_one_after_the_other() -> Result<()> {
    let bot = Bot::new().await?;
    let began = Instant::now();
    let four = (0..4).map(|_| bot.net.http.poly_trades(FIRST, 0, false));
    for answer in join_all(four).await {
        assert!(answer?.is_empty());
    }
    assert!(began.elapsed() >= 3 * crate::net::http::QUICK_APART);
    Ok(())
}

/// Waiting for a turn takes nothing of the time that the service has for its answer.
#[tokio::test]
async fn a_request_has_its_time_from_when_it_goes_out() -> Result<()> {
    let bot = Bot::new().await?;
    let ms = Duration::from_millis;
    let mut http = bot.net.http.clone();
    http.pace_poly(ms(700), ms(2000));
    let four = (0..4).map(|_| http.poly_trades(FIRST, 0, false));
    for answer in join_all(four).await {
        assert!(answer?.is_empty());
    }
    // This one takes the connection and says nothing.
    let silent = tokio::net::TcpListener::bind(("127.0.0.1", 0)).await?;
    let url = Url::parse(&format!("http://{}/", silent.local_addr()?))?;
    let mut http = ReadClients::local(url, bot.nodes[0].url.clone())?;
    http.pace_poly(ms(0), ms(300));
    let e = http.poly_trades(FIRST, 0, false).await.unwrap_err();
    assert_eq!(e.to_string(), "接口没有及时回答");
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
    let all = bot
        .net
        .http
        .poly_trades(FIRST, now() - 60_000, false)
        .await?;
    assert_eq!((all.len(), bot.site.asked()), (7, 3));
    let mut sizes = all.iter().map(|t| t.qty).collect::<Vec<_>>();
    sizes.sort();
    assert_eq!((sizes[0], sizes[6]), (amount("10"), amount("16")));
    let none = bot.net.http.poly_trades(SECOND, 0, false).await?;
    assert!(none.is_empty());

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
    let last = || -> Result<i64> {
        let bets = follow::last_bets_at(&bot.c, now())?;
        Ok(bets[&wallet].latest_detail().unwrap().0)
    };
    assert_eq!(last()?, elsewhere["timestamp"].as_i64().unwrap() * 1000);
    // A node tells of a later one, by a number that is of none of the rounds.
    until("both lines", || Ok(bot.past_read() == [1, 1])).await?;
    elsewhere["timestamp"] = json!(now() / 1000 - 1);
    bot.nodes[0].tells(&[&elsewhere]);
    let later = elsewhere["timestamp"].as_i64().unwrap() * 1000;
    until("a later one", || Ok(last()? == later)).await?;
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

/// One line by itself: what it tells, in the order it does, and the node at its other end.
struct Line {
    node: Node,
    want: watch::Sender<Wanted>,
    news: mpsc::Receiver<News>,
    task: JoinHandle<Result<()>>,
}
impl Drop for Line {
    fn drop(&mut self) {
        self.task.abort();
    }
}
impl Line {
    async fn start(node: Node, who: &[&str], pace: Pace) -> Self {
        let (want, wanted) = watch::channel(Self::of(who, 0));
        let (tell, news) = mpsc::channel(64);
        let url = node.url.clone();
        let task = tokio::spawn(async move { line::keep(7, &url, wanted, tell, pace).await });
        Self {
            node,
            want,
            news,
            task,
        }
    }
    fn of(who: &[&str], again: u64) -> Wanted {
        let accounts = who.iter().map(|x| (*x).to_owned()).collect();
        Wanted { accounts, again }
    }
    /// What it tells next, in short.
    async fn next(&mut self) -> Result<String> {
        let news = timeout(Duration::from_secs(5), self.news.recv()).await?;
        Ok(match news.context("the line has ended")? {
            News::Up(line, who) => {
                let who = who.iter().map(|x| &x[40..]).collect::<Vec<_>>();
                format!("{line} up {}", who.join(" "))
            }
            News::Down(line, why) => format!("{line} down {}", why.unwrap_or_default()),
            News::Fill(x, came) => {
                assert!((now() - 2000..=now()).contains(&came));
                let (qty, who) = (x.trade.qty, &x.trade.account[40..]);
                format!("{who} {} {qty}", x.trade.side)
            }
        })
    }
    async fn goes_down(&mut self, why: &str) -> Result<()> {
        let told = self.next().await?;
        assert!(told.starts_with("7 down 127.0.0.1 "), "{told}");
        assert!(told.contains(why), "{told}");
        Ok(())
    }
    /// Nothing more comes for a while.
    async fn is_quiet(&mut self) -> bool {
        let wait = Duration::from_millis(150);
        timeout(wait, self.news.recv()).await.is_err()
    }
}
fn deal(who: &str, side: &str, qty: f64) -> Value {
    row(who, now() / 300_000 * 300_000, side, true, qty, "x", 1)
}

/// A sale is no use before the purchases that a missing connection has kept from us.
#[tokio::test]
async fn a_new_line_first_tells_what_was_in_the_blocks_before() -> Result<()> {
    let node = Node::start().await?;
    let past = [deal(FIRST, "BUY", 1.0), deal(FIRST, "BUY", 2.0)];
    let past = [&past[0], &past[1], &deal(SECOND, "BUY", 9.0)].map(logged);
    node.seen.past.lock().unwrap().extend(past);
    let meanwhile = logged(&deal(FIRST, "SELL", 3.0));
    node.seen.meanwhile.lock().unwrap().push(meanwhile);
    let mut line = Line::start(node, &[FIRST], QUICK).await;
    let mut told = vec![];
    for _ in 0..4 {
        told.push(line.next().await?);
    }
    assert_eq!(told, ["7 up 01", "01 BUY 1", "01 BUY 2", "01 SELL 3"]);
    line.node.tells(&[&deal(FIRST, "BUY", 4.0)]);
    assert_eq!(line.next().await?, "01 BUY 4");
    // It looked at the blocks before, not more than one of the nodes allows. It did not name
    // the newest one, which another machine of the node may not have yet.
    let asked = line.node.heard("eth_getLogs");
    assert_eq!(
        (asked.len(), &asked[0][0]["toBlock"]),
        (1, &json!("latest"))
    );
    let from = crate::units::hex_height(asked[0][0]["fromBlock"].as_str().unwrap())?;
    let newest = line.node.seen.block.load(SeqCst);
    assert!((0x1001..=newest).contains(&(from + 90)), "{from}");
    // Both contracts are watched, and only for the account.
    let logs = &line.node.heard("eth_subscribe")[1];
    assert_eq!(logs[1]["address"], json!(poly::EXCHANGES));
    let who = json!([topic_address(FIRST)]);
    assert_eq!(logs[1]["topics"], json!([*poly::FILLED, null, who]));
    // One that makes no sense or has been undone hides no other.
    let (mut odd, mut undone) = (
        logged(&deal(FIRST, "BUY", 5.0)),
        logged(&deal(FIRST, "BUY", 6.0)),
    );
    odd["data"] = json!("0x");
    undone["removed"] = json!(true);
    for log in [odd, undone, logged(&deal(FIRST, "BUY", 7.0))] {
        line.node.say.send(Say::Log(log)).unwrap();
    }
    assert_eq!(line.next().await?, "01 BUY 7");
    Ok(())
}

/// The times of blocks are in whole seconds, and every other block there is made at half a one.
#[tokio::test]
async fn a_line_knows_to_half_a_second_when_a_block_was_made() -> Result<()> {
    let mut line = Line::start(Node::start().await?, &[FIRST], QUICK).await;
    assert_eq!(line.next().await?, "7 up 01");
    let node = &line.node;
    // It knows of the blocks that have come. The one that is told of now comes after them.
    until("blocks", || Ok(node.seen.block.load(SeqCst) > 0x1010)).await?;
    node.seen.still.store(true, SeqCst);
    sleep(Duration::from_millis(50)).await;
    let last = node.seen.block.load(SeqCst);
    let in_block = |block: u64, second: u64, qty: f64| {
        let mut log = logged(&deal(FIRST, "BUY", qty));
        log["blockNumber"] = json!(format!("0x{block:x}"));
        log["blockTimestamp"] = json!(format!("0x{second:x}"));
        node.say.send(Say::Log(log)).unwrap();
    };
    let even = last + last % 2;
    let odd = last + 1 - last % 2;
    in_block(even, stamp(even), 1.0);
    in_block(odd, stamp(odd), 2.0);
    // One that is late is made when it says, as far as one can tell.
    in_block(last + 1, stamp(last) + 4, 3.0);
    // Nor is there more to know about one of long ago, or one after a gap.
    in_block(last - 9, stamp(last - 9), 4.0);
    in_block(last + 3, stamp(last + 3), 5.0);
    let mut more = vec![];
    for _ in 0..5 {
        let news = timeout(Duration::from_secs(5), line.news.recv()).await?;
        let Some(News::Fill(x, _)) = news else {
            panic!("no fill");
        };
        more.push(x.made - x.trade.time);
    }
    assert_eq!(more, [0, 500, 0, 0, 0]);
    Ok(())
}

#[tokio::test]
async fn somebody_new_is_told_of_without_a_new_connection() -> Result<()> {
    let mut line = Line::start(Node::start().await?, &[FIRST], QUICK).await;
    assert_eq!(line.next().await?, "7 up 01");
    let past = logged(&deal(SECOND, "BUY", 1.0));
    line.node.seen.past.lock().unwrap().push(past);
    line.want.send_replace(Line::of(&[FIRST, SECOND], 0));
    assert_eq!(line.next().await?, "7 up 01 02");
    assert_eq!(line.next().await?, "02 BUY 1");
    // The old subscription is given up, so that nothing comes twice.
    until("one", || Ok(line.node.heard("eth_unsubscribe").len() == 1)).await?;
    assert_eq!(line.node.heard("eth_unsubscribe"), [json!(["0x2"])]);
    line.node
        .tells(&[&deal(FIRST, "BUY", 2.0), &deal(SECOND, "BUY", 3.0)]);
    assert_eq!(line.next().await?, "01 BUY 2");
    assert_eq!(line.next().await?, "02 BUY 3");
    // With somebody gone it goes on as it is.
    line.want.send_replace(Line::of(&[SECOND], 0));
    assert!(line.is_quiet().await);
    assert_eq!(line.node.heard("eth_subscribe").len(), 3);
    // With nobody left it ends, and begins anew with the next one.
    line.want.send_replace(Line::of(&[], 0));
    assert_eq!(line.next().await?, "7 down ");
    until("the end", || Ok(!line.node.seen.open.load(SeqCst))).await?;
    assert!(line.is_quiet().await && line.node.lines() == 1);
    line.want.send_replace(Line::of(&[FIRST], 0));
    assert_eq!(line.next().await?, "7 up 01");
    assert_eq!(line.node.lines(), 2);
    Ok(())
}

#[tokio::test]
async fn a_line_that_is_of_no_use_is_given_up() -> Result<()> {
    let slow = Pace {
        silent: Duration::from_millis(300),
        ..QUICK
    };
    let mut line = Line::start(Node::start().await?, &[FIRST], slow).await;
    assert_eq!(line.next().await?, "7 up 01");
    // The desk has noticed that a trade is missing.
    line.want.send_replace(Line::of(&[FIRST], 1));
    line.goes_down("漏推了成交").await?;
    assert_eq!(line.next().await?, "7 up 01");
    // What is no log comes for a subscription that the node has dropped.
    let name = json!({"subscription": "0x2", "result": {"error": "gone"}});
    line.node
        .says(json!({"method": "eth_subscription", "params": name}));
    line.goes_down("推送的日志无效").await?;
    assert_eq!(line.next().await?, "7 up 01");
    line.node.says(json!({"id": 9, "error": {"code": -32000}}));
    line.goes_down("订阅被拒绝").await?;
    assert_eq!(line.next().await?, "7 up 01");
    // No new block.
    line.node.seen.still.store(true, SeqCst);
    line.goes_down("没有新区块").await?;
    line.node.seen.still.store(false, SeqCst);
    line.node.seen.other_chain.store(true, SeqCst);
    // It may have come about while the node still had no block.
    let mut told = line.next().await?;
    if told.contains("没有新区块") {
        told = line.next().await?;
    }
    assert!(told.contains("不是 Polygon 的节点"), "{told}");
    Ok(())
}

/// Its blocks go on coming, so that nothing else tells of it.
#[tokio::test]
async fn a_node_that_does_not_answer_is_given_up() -> Result<()> {
    let hasty = Pace {
        answer: Duration::from_millis(400),
        ..QUICK
    };
    for deaf in ["logs", "eth_getLogs"] {
        let node = Node::start().await?;
        *node.seen.deaf.lock().unwrap() = deaf;
        let mut line = Line::start(node, &[FIRST], hasty).await;
        line.goes_down("订阅确认超时").await?;
    }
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
    let mut trade = poly::trade(row).unwrap();
    trade.taker = row["took"].as_bool();
    trade
}
/// The same as a line tells it.
fn told(row: &Value, came: i64) -> News {
    let log = serde_json::from_value(logged(row)).unwrap();
    News::Fill(poly::piece(&log).unwrap().unwrap(), came)
}
fn up(line: usize, who: &[&str]) -> News {
    News::Up(line, who.iter().map(|x| (*x).to_owned()).collect())
}
fn read(who: &str, at: i64, trades: Vec<Trade>) -> Reading {
    Reading {
        account: who.to_owned(),
        began: Instant::now(),
        began_ms: at,
        deep: true,
        trades: Ok(trades),
        never: None,
    }
}
/// What a look at these rounds finds.
fn found(starts: impl IntoIterator<Item = i64>) -> Result<Tokens> {
    let sides = |start| [(true, U), (false, D)].map(|(up, dir)| (token(start, up), start, dir));
    let all = starts.into_iter().flat_map(sides);
    Ok(all
        .map(|(id, start, dir)| (id.to_string(), (start, dir)))
        .collect())
}

#[tokio::test]
async fn the_desk_looks_up_the_rounds_around_now_and_keeps_none_for_long() -> Result<()> {
    let (cfg, _) = settings()?;
    let mut desk = Desk::new("btc-updown-5m-", 300, QUICK);
    let (t, length) = (1_800_000_000_000, 300_000);
    assert!(desk.unnamed(t).is_empty() && desk.feed(t).is_none());
    desk.list(&accounts(&[FIRST], t - 1), t);
    let round = |n: i64| t + n * length;
    // The one that has just ended, the one that runs, and an hour of them ahead.
    let asked = desk.unnamed(t + 7);
    assert!(asked.iter().copied().eq((-1..=12).map(round)));
    // Polymarket has none of them, or cannot be asked: soon once more.
    assert!(desk.name(found([]), t).is_empty());
    let why = |desk: &Desk, t: i64| desk.feed(t).unwrap().unwrap_err();
    assert!(why(&desk, t).ends_with("：接口上没有这几场"));
    assert!(desk.look <= Instant::now() + QUICK.look && !desk.knows(t));
    desk.name(Err(anyhow::anyhow!("no")), t);
    assert!(why(&desk, t).ends_with("：no"));
    desk.name(found((-1..=11).map(round)), t);
    assert!(desk.knows(t) && desk.feed(t).is_none());
    assert!(desk.look > Instant::now() + LOOK_EVERY / 2 && desk.unnamed(t).is_empty());
    // A minute later the one that was missing is looked for, and the next one is.
    desk.look = Instant::now();
    assert!(desk.unnamed(t).into_iter().eq([round(12)]));
    assert!(
        desk.unnamed(round(1))
            .into_iter()
            .eq([round(12), round(13)])
    );
    // Trouble there is of no interest before the known ones run out.
    desk.name(Err(anyhow::anyhow!("no")), t);
    assert!(desk.feed(round(10)).is_none());
    assert!(why(&desk, round(11)).ends_with("：no"));

    // A bet in a round that Predict does not have yet waits for it.
    let mut m = market()?;
    (m.start, m.end) = (round(1), round(2));
    let mut bet = row(FIRST, m.start, "BUY", true, 10.0, "one", 0);
    bet["timestamp"] = json!(t / 1000 + 5);
    assert_eq!(desk.hear(told(&bet, t + 6000)).unwrap().1, t + 6000);
    assert!(desk.hear(told(&bet, t + 6100)).is_none());
    // One of an account that is not watched does not.
    let mut other = bet.clone();
    other["proxy_wallet"] = json!(SECOND);
    assert!(desk.hear(told(&other, t + 6000)).is_none());
    assert!(desk.ready(&cfg).is_empty());
    desk.rounds(vec![m.clone()], t + 7000);
    // What a line tells counts once the service has been read, here without a line.
    assert!(desk.ready(&cfg).is_empty());
    desk.take(read(FIRST, t + 7000, vec![]), t + 7100)?;
    let ready = desk.ready(&cfg);
    assert_eq!((ready.len(), ready[0].total.qty), (1, amount("10")));
    assert_eq!(
        (ready[0].came, ready[0].market.id.as_str()),
        (t + 6000, "77")
    );
    desk.given(&ready);
    assert!(desk.ready(&cfg).is_empty());
    // The service has less of it than the line has told: nothing is taken back.
    let mut part = bet.clone();
    part["size"] = json!(4);
    desk.take(read(FIRST, t + 7000, vec![trade(&part)]), t + 8000)?;
    assert!(desk.ready(&cfg).is_empty());
    // What a line read again after a break is marked. What the service then has beyond
    // that came with the reading, and is marked no longer.
    let mut second = row(FIRST, m.start, "BUY", true, 6.0, "two", 0);
    second["timestamp"] = json!(t / 1000 + 6);
    let News::Fill(mut piece, _) = told(&second, 0) else {
        unreachable!()
    };
    piece.reread = true;
    assert!(desk.hear(News::Fill(piece, t + 9000)).is_some());
    let ready = desk.ready(&cfg);
    let marks = |items: &[Item]| -> Vec<_> { items.iter().map(|i| (i.reread, i.came)).collect() };
    assert_eq!(marks(&ready), [(true, t + 9000)]);
    desk.given(&ready);
    let mut more = second.clone();
    more["size"] = json!(9);
    let both = vec![trade(&bet), trade(&more)];
    desk.take(read(FIRST, t + 9500, both), t + 9600)?;
    let ready = desk.ready(&cfg);
    assert_eq!(marks(&ready), [(false, t + 9600)]);
    assert_eq!(ready[0].total.qty, amount("9"));
    desk.given(&ready);

    // Long after its end the round is gone, and a late word on it is of no use.
    desk.rounds(vec![], round(2) + KEPT_MS - 1);
    assert_eq!(desk.accounts[FIRST].orders.len(), 1);
    assert!(desk.named.contains_key(&round(1)));
    desk.rounds(vec![], round(2) + KEPT_MS);
    assert!(desk.accounts[FIRST].orders.is_empty() && desk.rounds.is_empty());
    assert!(desk.named.keys().chain([&round(2)]).min() == Some(&round(2)));
    assert_eq!(desk.tokens.len(), 2 * desk.named.len());
    assert!(desk.hear(told(&bet, round(2) + KEPT_MS)).is_none());
    assert!(desk.accounts[FIRST].orders.is_empty());
    // A round that Predict never had counts as a bet in another market.
    let never = round(3);
    let mut bet = row(FIRST, never, "BUY", true, 10.0, "two", 0);
    bet["timestamp"] = json!(never / 1000 + 5);
    assert!(desk.hear(told(&bet, never + 6000)).is_some());
    desk.rounds(vec![], never + length + KEPT_MS);
    assert_eq!(desk.accounts[FIRST].elsewhere.0, never + 5000);
    Ok(())
}

/// When a bet came says how fast the bot sees one, unless something had held it up. What the
/// service has to tell after a line was away, or after it could not be read itself, came when
/// that was over. So did what was made before the program watched the account.
#[tokio::test]
async fn what_had_been_held_up_is_not_timed() -> Result<()> {
    let (cfg, _) = settings()?;
    for (name, ago, line, failed, held_up) in [
        ("the service alone tells of it", 5, false, false, false),
        ("made before the program watched", 30, false, false, true),
        ("made while the line was away", 5, true, false, true),
        ("made since the line is back", -3, true, false, false),
        ("the service had been away", 5, false, true, true),
    ] {
        let mut desk = Desk::new("btc-updown-5m-", 300, QUICK);
        let t = now();
        let mut m = market()?;
        m.start = t - t % 1000 - 60_000;
        m.end = m.start + 300_000;
        // On the list for an hour, and watched for 20 seconds.
        desk.list(&accounts(&[FIRST], t - 3_600_000), t - 20_000);
        desk.rounds(vec![m.clone()], t);
        if failed {
            let trades = Err(anyhow::anyhow!("no"));
            let trouble = Reading {
                trades,
                ..read(FIRST, t, vec![])
            };
            desk.take(trouble, t)?;
            assert!(desk.state().is_some_and(|state| state.is_err()), "{name}");
        }
        if line {
            assert!(desk.hear(up(0, &[FIRST])).is_none());
        }
        let bet = trade(&row(FIRST, m.start, "BUY", true, 10.0, "one", ago));
        desk.take(read(FIRST, t, vec![bet.clone()]), t + 100)?;
        let ready = desk.ready(&cfg);
        assert_eq!(ready.len(), 1, "{name}");
        assert_eq!(
            (ready[0].reread, ready[0].came),
            (held_up, t + 100),
            "{name}"
        );
        // Nothing holds up what comes after that.
        desk.given(&ready);
        let next = trade(&row(FIRST, m.start, "BUY", true, 10.0, "two", -4));
        desk.take(read(FIRST, t, vec![bet, next]), t + 200)?;
        let ready = desk.ready(&cfg);
        assert_eq!(ready.len(), 1, "{name}");
        assert!(!ready[0].reread, "{name}");
    }
    Ok(())
}

/// A number that is of no round says nothing before the rounds around now are known.
#[tokio::test]
async fn a_fill_waits_for_its_round_to_be_looked_up() -> Result<()> {
    let mut desk = Desk::new("btc-updown-5m-", 300, QUICK);
    let (t, length) = (1_800_000_000_000, 300_000);
    desk.list(&accounts(&[FIRST], t - 1), t);
    let bet = |start: i64, tx: &str| {
        let mut bet = row(FIRST, start, "BUY", true, 10.0, tx, 0);
        bet["timestamp"] = json!(t / 1000 + 5);
        bet
    };
    let mut rain = bet(t, "other");
    rain["slug"] = json!("rain");
    for x in [bet(t, "one"), rain.clone(), bet(t, "one")] {
        assert!(desk.hear(told(&x, t + 6000)).is_none());
    }
    assert_eq!(
        (desk.nameless.len(), desk.accounts[FIRST].elsewhere.0),
        (3, 0)
    );
    // A look that fails leaves them waiting, but not for ever.
    assert!(desk.name(Err(anyhow::anyhow!("no")), t + 7000).is_empty());
    assert_eq!(desk.nameless.len(), 3);
    let near = || found([t - length, t, t + length]);
    let news = desk.name(near(), t + 8000);
    // Each counts from when it came, and only once.
    assert_eq!((news.len(), news[0].1), (1, t + 6000));
    assert_eq!(news[0].0.key(), trade(&bet(t, "one")).key());
    assert!(desk.nameless.is_empty());
    assert_eq!(desk.accounts[FIRST].elsewhere.0, t + 5000);
    // Now that they are known, any other number is of another market.
    assert!(desk.hear(told(&rain, t + 9000)).is_none() && desk.nameless.is_empty());

    let mut desk = Desk::new("btc-updown-5m-", 300, QUICK);
    desk.list(&accounts(&[FIRST], t - 1), t);
    desk.hear(told(&bet(t, "one"), t + 6000));
    desk.name(Err(anyhow::anyhow!("no")), t + 6000 + NAMELESS_MS);
    assert_eq!(desk.nameless.len(), 1);
    desk.name(Err(anyhow::anyhow!("no")), t + 6001 + NAMELESS_MS);
    assert!(desk.nameless.is_empty());
    assert_eq!(desk.accounts[FIRST].elsewhere.0, t + 5000);
    // Nor any number of them.
    for n in 0..NAMELESS + 5 {
        desk.hear(told(&bet(t, &n.to_string()), t + 6000));
    }
    assert_eq!(desk.nameless.len(), NAMELESS);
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
    let first = vec![
        bet(FIRST, "SELL", "a", 5),
        bet(FIRST, "BUY", "b", 5),
        bet(FIRST, "BUY", "c", 9),
    ];
    desk.take(read(FIRST, t, first), t)?;
    desk.take(read(SECOND, t, vec![bet(SECOND, "BUY", "d", 7)]), t)?;
    let order = desk.ready(&cfg);
    let order = order.iter().map(|i| i.trade.tx.clone()).collect::<Vec<_>>();
    assert_eq!(order, ["c", "d", "b", "a"].map(keccak));

    // Taken off the list and put on it again: what was known is forgotten, and what was
    // bet before that is not copied.
    desk.list(&accounts(&[FIRST], t), t);
    assert!(desk.ready(&cfg).is_empty() && desk.accounts.len() == 1);
    // A reading that fails puts the next one off, but not for longer than usual.
    desk.pace = PACE;
    let mut waits = vec![];
    for _ in 0..7 {
        desk.next = Instant::now();
        let mut failed = read(FIRST, t, vec![]);
        failed.trades = Err(anyhow::anyhow!("no"));
        desk.take(failed, t)?;
        waits.push((desk.next - Instant::now()).as_secs_f64().round() as u64);
        assert!(desk.next(t).is_none());
    }
    assert_eq!(waits, [1, 2, 4, 5, 5, 5, 5]);
    assert!(desk.state().unwrap().unwrap_err().contains("no"));
    Ok(())
}

/// The round that runs on Predict, as the market of the tests, with the first account on the
/// list for an hour. The round and its neighbours have been looked up.
fn running() -> Result<(Desk, Market)> {
    let mut m = market()?;
    m.start = now() / 300_000 * 300_000;
    m.end = m.start + 300_000;
    let mut desk = Desk::new("btc-updown-5m-", 300, QUICK);
    desk.list(&accounts(&[FIRST], now() - 3_600_000), now() - 60_000);
    desk.rounds(vec![m.clone()], now());
    let near = (-1..=2).map(|n| m.start + n * 300_000);
    desk.name(found(near), now() - 60_000);
    Ok((desk, m))
}
/// Whether something is to be read, once the next reading may begin.
fn asks(desk: &mut Desk) -> bool {
    desk.next = Instant::now();
    desk.next(now()).is_some()
}

#[tokio::test]
async fn a_reading_begun_long_before_the_line_was_up_is_followed_by_another() -> Result<()> {
    let (cfg, _) = settings()?;
    let (mut desk, m) = running()?;
    desk.pace.past = Duration::from_secs(3);
    let t = now();
    let mut before = read(FIRST, t, vec![]);
    assert!(asks(&mut desk));
    desk.hear(up(0, &[FIRST]));
    before.began -= Duration::from_millis(3001);
    // It is under way still, and nothing else is asked for the same account.
    assert!(!asks(&mut desk));
    let bet = row(FIRST, m.start, "BUY", true, 10.0, "one", 1);
    assert!(desk.hear(told(&bet, t)).is_some());
    // What was bought after it began may be older than the blocks that the line has read.
    desk.take(before, t)?;
    assert!(desk.ready(&cfg).is_empty() && asks(&mut desk));
    desk.take(read(FIRST, t, vec![]), t)?;
    assert_eq!(desk.ready(&cfg).len(), 1);
    // From here on at the usual pace.
    assert!(!asks(&mut desk));

    // One that began no longer before than those reach back is enough.
    let (mut desk, _) = running()?;
    desk.pace.past = Duration::from_secs(3);
    let mut before = read(FIRST, t, vec![]);
    before.began -= Duration::from_millis(2000);
    desk.hear(up(0, &[FIRST]));
    desk.hear(told(&bet, t));
    desk.take(before, t)?;
    assert!(desk.ready(&cfg).len() == 1 && !asks(&mut desk));
    Ok(())
}

/// All that can be missing of such a round was bet long before Predict had it. That is why the
/// bets there are copied even if the service never answers, once it has been asked.
#[tokio::test]
async fn a_round_that_opens_while_the_lines_tell_waits_for_no_answer() -> Result<()> {
    let (cfg, _) = settings()?;
    let (mut desk, m) = running()?;
    let next = Market {
        id: "78".into(),
        start: m.end,
        end: m.end + 300_000,
        ..m.clone()
    };
    desk.rounds(vec![next.clone()], now());
    desk.hear(up(0, &[FIRST]));
    for (n, start) in [m.start, next.start].into_iter().enumerate() {
        let bet = row(FIRST, start, "BUY", true, 10.0, &n.to_string(), 1);
        assert!(desk.hear(told(&bet, now())).is_some());
    }
    let ready = |desk: &mut Desk, since: i64| {
        let journal = desk.accounts.get_mut(FIRST).unwrap();
        journal.covered = Some((Instant::now(), since));
        let ready = desk.ready(&cfg).into_iter();
        ready.map(|i| i.market.id).collect::<Vec<_>>()
    };
    let fails = |desk: &mut Desk, began: Instant| {
        let trades = Err(anyhow::anyhow!("no"));
        let failed = Reading {
            began,
            trades,
            ..read(FIRST, now(), vec![])
        };
        desk.take(failed, now())
    };
    // The answer may be on its way. So it is after a break that was longer than what a new
    // line reads.
    assert!(ready(&mut desk, m.start - 300_000).is_empty());
    let past = desk.pace.past;
    fails(&mut desk, Instant::now() - past - Duration::from_millis(1))?;
    assert!(ready(&mut desk, m.start - 300_000).is_empty());
    fails(&mut desk, Instant::now())?;
    // Each opens on Predict when the one before it starts.
    assert!(ready(&mut desk, m.start + 1).is_empty());
    assert_eq!(ready(&mut desk, m.start), ["78"]);
    assert_eq!(ready(&mut desk, m.start - 300_000 + 1), ["78"]);
    assert_eq!(ready(&mut desk, m.start - 300_000).len(), 2);
    // With an answer nothing is missing of any.
    desk.take(read(FIRST, now(), vec![]), now())?;
    assert_eq!(ready(&mut desk, m.start + 1).len(), 2);
    Ok(())
}

#[tokio::test]
async fn an_account_is_covered_while_any_line_tells_of_it() -> Result<()> {
    let (cfg, _) = settings()?;
    let (mut desk, m) = running()?;
    let bet = |tx: &str| told(&row(FIRST, m.start, "BUY", true, 10.0, tx, 1), now());
    let wait = |desk: &Desk| desk.accounts[FIRST].due - Instant::now();
    desk.hear(up(0, &[FIRST]));
    desk.take(read(FIRST, now(), vec![]), now())?;
    desk.hear(bet("one"));
    assert_eq!(desk.ready(&cfg).len(), 1);
    // A second line changes nothing, nor does it when the first one goes.
    desk.hear(up(1, &[FIRST]));
    desk.hear(News::Down(0, Some("a no".into())));
    desk.hear(bet("two"));
    assert_eq!(desk.ready(&cfg).len(), 2);
    assert!(wait(&desk) > QUICK.alone);
    assert_eq!(desk.feed(now()), Some(Ok(())));
    // With both gone the service is read more often.
    desk.hear(News::Down(1, Some("b no".into())));
    assert!(wait(&desk) <= QUICK.alone);
    assert_eq!(
        desk.feed(now()),
        Some(Err("Polygon 节点 a no；b no".into()))
    );
    // Back again. After a longer break what it tells waits for a reading.
    desk.hear(up(1, &[FIRST]));
    desk.hear(bet("three"));
    assert!(desk.ready(&cfg).len() == 3 && asks(&mut desk));
    desk.hear(News::Down(1, None));
    desk.pace.past = Duration::ZERO;
    sleep(Duration::from_millis(2)).await;
    desk.hear(up(1, &[FIRST]));
    desk.hear(bet("four"));
    assert!(desk.ready(&cfg).len() < 4);
    desk.take(read(FIRST, now(), vec![]), now())?;
    assert_eq!(desk.ready(&cfg).len(), 4);
    // Somebody new is not told of by a line that does not know of them yet.
    desk.list(&accounts(&[SECOND], now()), now());
    assert!(desk.accounts[SECOND].covered.is_none());
    desk.hear(up(1, &[FIRST, SECOND]));
    assert!(desk.accounts[SECOND].covered.is_some());
    // One that is taken off the list and put on it again is told of all the time.
    desk.list(&accounts(&[FIRST, SECOND], now() + 1), now());
    assert!(desk.accounts.values().all(|j| j.covered.is_some()));
    Ok(())
}

/// A line that comes back after a short break has read what happened meanwhile. So all is
/// known then, or as little as before.
#[tokio::test]
async fn after_a_short_break_as_much_is_known_as_before_it() -> Result<()> {
    let (cfg, _) = settings()?;
    let bet = |m: &Market, tx: &str| told(&row(FIRST, m.start, "BUY", true, 10.0, tx, 1), now());
    // The service has not been read for longer than a new line reaches back. The line has
    // told of everything since.
    let (mut desk, m) = running()?;
    desk.pace.past = Duration::from_millis(300);
    desk.hear(up(0, &[FIRST]));
    desk.take(read(FIRST, now(), vec![]), now())?;
    sleep(Duration::from_millis(400)).await;
    desk.hear(News::Down(0, None));
    desk.hear(up(0, &[FIRST]));
    desk.hear(bet(&m, "one"));
    assert_eq!(desk.ready(&cfg).len(), 1);
    // It has not been read at all.
    let (mut desk, m) = running()?;
    desk.hear(up(0, &[FIRST]));
    desk.hear(News::Down(0, None));
    desk.hear(up(0, &[FIRST]));
    desk.hear(bet(&m, "two"));
    assert!(desk.ready(&cfg).is_empty() && asks(&mut desk));
    Ok(())
}

/// The service can have a trade minutes after it was made.
#[tokio::test]
async fn a_reading_reaches_further_back_once_a_minute() -> Result<()> {
    let (mut desk, _) = running()?;
    let t = now();
    // How many seconds the next one reaches back, `ago` milliseconds after the last one that
    // went far.
    let ask = |desk: &mut Desk, ago: i64| {
        let journal = desk.accounts.get_mut(FIRST).unwrap();
        (journal.reading, journal.due) = (false, Instant::now());
        journal.deep_at = t - ago;
        desk.next = Instant::now();
        let question = desk.next(t).unwrap();
        ((t - question.from) / 1000, question.deep)
    };
    // The first one goes over all that can have been bought for the round that runs.
    assert_eq!(ask(&mut desk, 0), (90_000, true));
    desk.take(read(FIRST, t - 5000, vec![]), t)?;
    assert_eq!(desk.accounts[FIRST].deep_at, t - 5000);
    assert_eq!(ask(&mut desk, 59_999), (125, false));
    assert_eq!(ask(&mut desk, 60_000), (900, true));
    // After an outage the next one goes over all of it.
    desk.accounts.get_mut(FIRST).unwrap().read_at = Some(t - 7_200_000);
    assert_eq!(ask(&mut desk, 0), (7320, false));
    Ok(())
}

#[tokio::test]
async fn a_trade_that_the_lines_leave_out_is_noticed() -> Result<()> {
    let (mut desk, m) = running()?;
    desk.hear(up(0, &[FIRST]));
    let since = desk.accounts[FIRST].covered.unwrap().1;
    // Whole seconds after the line came about.
    let made = since / 1000 * 1000 + 2000;
    let bet = |tx: &str, at: i64| {
        let mut bet = row(FIRST, m.start, "BUY", true, 10.0, tx, 0);
        bet["timestamp"] = json!(at / 1000);
        bet
    };
    let reads = |desk: &mut Desk, bets: &[&Value], at: i64| {
        let trades = bets.iter().map(|x| trade(x)).collect();
        desk.take(read(FIRST, at, trades), at)
    };
    let wait = |desk: &Desk| desk.accounts[FIRST].due - Instant::now();
    let (earlier, one) = (bet("earlier", made - 3000), bet("one", made));
    // It may still come, and one from before the line came about is no surprise.
    reads(&mut desk, &[&earlier, &one], made + MISSED_MS)?;
    assert!(!desk.mute && desk.again.0 == 0 && wait(&desk) > QUICK.alone);
    assert_eq!(desk.feed(now()), Some(Ok(())));
    // By now it should have. The lines connect anew, and the service is read more often.
    let late = made + MISSED_MS + 1;
    reads(&mut desk, &[&earlier, &one], late)?;
    assert!(desk.mute && desk.wanted().again == 1 && wait(&desk) <= QUICK.alone);
    assert!(
        desk.feed(now())
            .unwrap()
            .unwrap_err()
            .contains("漏推了成交")
    );
    // The same one is no news, and another does not have them connect anew at once.
    let (two, three) = (bet("two", made + 1000), bet("three", made + 60_000));
    reads(&mut desk, &[&one, &two], late + 1000)?;
    assert_eq!(desk.again.0, 1);
    reads(&mut desk, &[&one, &two, &three], late + 60_001)?;
    assert_eq!(desk.again.0, 2);
    // They tell of a trade again.
    desk.hear(told(&bet("four", made + 61_000), late + 61_000));
    assert!(!desk.mute);
    assert_eq!(desk.feed(now()), Some(Ok(())));

    // One in a round that was looked up only later has been told, but not as such.
    let far = m.start + 5 * 300_000;
    let mut bet = row(FIRST, far, "BUY", true, 10.0, "far", 0);
    bet["timestamp"] = json!(made / 1000);
    desk.hear(told(&bet, made));
    assert_eq!(desk.accounts[FIRST].elsewhere.0, made);
    reads(&mut desk, &[&bet], late)?;
    desk.name(found([far]), made + 1000);
    reads(&mut desk, &[&bet], late)?;
    assert!(!desk.mute);
    Ok(())
}

/// Several orders of the account can be filled in one transaction.
#[tokio::test]
async fn an_offer_was_taken_if_any_of_the_orders_did_so() -> Result<()> {
    let (mut desk, m) = running()?;
    let took = |desk: &Desk, tx: &str| {
        let orders = &desk.accounts[FIRST].orders[&m.start];
        let key = trade(&row(FIRST, m.start, "BUY", true, 1.0, tx, 1)).key();
        orders[&key].trade.taker
    };
    let bet = |qty: f64, tx: &str| row(FIRST, m.start, "BUY", true, qty, tx, 1);
    for (tx, orders) in [
        ("one", [bet(1.0, "one"), resting(bet(2.0, "one"))]),
        ("two", [resting(bet(1.0, "two")), bet(2.0, "two")]),
    ] {
        for order in &orders {
            desk.hear(told(order, now()));
        }
        assert_eq!(took(&desk, tx), Some(true), "{tx}");
    }
    desk.hear(told(&resting(bet(1.0, "three")), now()));
    assert_eq!(took(&desk, "three"), Some(false));
    // What is known is not asked for.
    let known = desk.next(now()).unwrap().roles;
    assert_eq!(known.len(), 3);
    // The service names those in which an offer was taken. That it does not name one, or not
    // yet, says less than any word of it.
    let reads = |desk: &mut Desk, row: &Value| {
        let read = read(FIRST, now(), vec![trade(row)]);
        desk.take(read, now())
    };
    reads(&mut desk, &resting(bet(1.0, "one")))?;
    assert_eq!(took(&desk, "one"), Some(true));
    for (row, want) in [
        (resting(bet(1.0, "four")), false),
        (bet(1.0, "four"), true),
        (resting(bet(1.0, "four")), true),
        (bet(1.0, "three"), true),
    ] {
        reads(&mut desk, &row)?;
        let tx = if row["transaction_hash"] == keccak("three") {
            "three"
        } else {
            "four"
        };
        assert_eq!(took(&desk, tx), Some(want), "{tx}");
    }

    // Each line tells of one of them first. The line that has just come about does not know
    // yet that the block was made at half a second.
    for (qty, more) in [(1.0, 0), (2.0, 500)] {
        let News::Fill(mut piece, came) = told(&bet(qty, "five"), now()) else {
            unreachable!()
        };
        piece.made += more;
        desk.hear(News::Fill(piece, came));
    }
    let ready = desk.ready(&settings()?.0);
    let five = ready.iter().find(|i| i.trade.tx == keccak("five"));
    let five = five.context("not handed on")?;
    assert_eq!(five.made, five.trade.time + 500);
    Ok(())
}

#[tokio::test]
async fn a_sale_the_lines_tell_of_stops_a_buy_that_is_on_its_way() -> Result<()> {
    let bot = Bot::new().await?;
    let (mut desk, m) = running()?;
    let t = now();
    let sold = |dir: Direction| {
        let wallet = poly::id(FIRST);
        let engine = &bot.net.engine;
        engine.has_recent_target_sell("77", &wallet, dir, t - 1000, t)
    };
    // The line has just come about. The service has not been read, so that the ledger gets
    // nothing yet.
    bot.net.poly_hear(&mut desk, up(0, &[FIRST]));
    let tell =
        |who: &str, side: &str, tx: &str| told(&row(who, m.start, side, true, 10.0, tx, 1), t);
    for news in [tell(FIRST, "BUY", "one"), tell(SECOND, "SELL", "two")] {
        bot.net.poly_hear(&mut desk, news);
        assert!(!sold(U));
    }
    bot.net.poly_hear(&mut desk, tell(FIRST, "SELL", "three"));
    assert!(sold(U) && !sold(D));
    assert!(desk.ready(&bot.net.cfg).is_empty());
    Ok(())
}

/// A new line tells of the last two minutes once more. After a start nobody remembers that
/// the ledger has all of that.
#[tokio::test]
async fn a_sale_that_is_no_news_stops_no_buy_for_long() -> Result<()> {
    let bot = Bot::new().await?;
    bot.list(&[(FIRST, true)], false, now() - 3_600_000)?;
    let market = bot.net.poly_rounds().await.remove(0);
    // A desk as it is after a start, with the service read.
    let begin = || -> Result<Desk> {
        let mut desk = Desk::new("btc-updown-5m-", 300, QUICK);
        let list = crate::db::get(&bot.c, poly::ACCOUNTS)?.unwrap();
        desk.list(&list, now() - 60_000);
        desk.rounds(vec![market.clone()], now());
        desk.name(found([bot.start]), now());
        bot.net.poly_hear(&mut desk, up(0, &[FIRST]));
        desk.take(read(FIRST, now(), vec![]), now())?;
        Ok(desk)
    };
    let sold = |since: i64| {
        let (engine, wallet) = (&bot.net.engine, poly::id(FIRST));
        engine.has_recent_target_sell("77", &wallet, U, since, now())
    };
    // Whether a sale stops the buys while it is only heard of, and once the ledger was asked.
    let hear = async |desk: &mut Desk, bet: &Value| -> Result<(bool, bool)> {
        sleep(Duration::from_millis(3)).await;
        let since = now();
        bot.net.poly_hear(desk, told(bet, since));
        let heard = sold(since);
        bot.net.poly_hand_on(desk).await?;
        Ok((heard, sold(since)))
    };
    let mut desk = begin()?;
    let (bought, sale) = (
        bot.bet("BUY", true, 100.0, "one", 3),
        bot.bet("SELL", true, 40.0, "two", 2),
    );
    assert_eq!(hear(&mut desk, &bought).await?, (false, false));
    assert_eq!(hear(&mut desk, &sale).await?, (true, true));
    assert_eq!(bot.target(U)?, amount("60"));
    // Less than can be traded.
    let crumb = bot.bet("SELL", true, 0.001, "three", 1);
    assert_eq!(hear(&mut desk, &crumb).await?, (true, false));
    let mut desk = begin()?;
    assert_eq!(hear(&mut desk, &sale).await?, (true, false));
    // The next one stops them again.
    let sale = bot.bet("SELL", true, 10.0, "four", 1);
    assert_eq!(hear(&mut desk, &sale).await?, (true, true));
    assert_eq!(bot.target(U)?, amount("50"));
    // One that has come after it is still to be waited for.
    let (engine, wallet, t) = (&bot.net.engine, poly::id(SECOND), now());
    for place in [(5, 1), (7, 1)] {
        engine.notify_target_sell_seen("77", &wallet, U, place, t);
    }
    for (place, stops) in [((5, 1), true), ((7, 1), false)] {
        engine.target_sale_void("77", &wallet, U, place);
        let recent = engine.has_recent_target_sell("77", &wallet, U, t, t);
        assert_eq!(recent, stops, "{place:?}");
    }
    Ok(())
}

/// The service alone does not know of orders.
#[tokio::test]
async fn parts_of_one_order_are_one_bet_whatever_transaction_they_are_in() -> Result<()> {
    let bot = Bot::copying().await?;
    let part = |qty: f64, tx: &str| {
        let mut row = bot.bet("BUY", true, qty, tx, 1);
        row["order"] = json!("an order");
        row
    };
    bot.fresh_book().await;
    bot.nodes[0].tells(&[&part(1000.0, "one")]);
    until("a purchase", || Ok(bot.reasons()?.len() == 1)).await?;
    let held = bot.held()?;
    assert!(bot.reasons()? == ["BUY"] && held > ZERO);
    crate::db::put(&bot.c, "risk", &{
        let mut risk = crate::risk::Risk::load(&bot.c, &bot.net.cfg)?;
        (risk.max_adds, risk.instant_follow) = (3, true);
        risk
    })?;
    bot.fresh_book().await;
    bot.nodes[0].tells(&[&part(900.0, "two")]);
    until("the second part", || Ok(bot.reasons()?.len() == 2)).await?;
    assert_eq!((bot.held()?, bot.target(U)?), (held, amount("1900")));
    let sql = "SELECT detail FROM decision_notes JOIN decisions USING(id)
        ORDER BY decisions.rowid DESC LIMIT 1";
    let note: String = bot.c.query_row(sql, [], |r| r.get(0))?;
    assert!(note.contains("同笔目标订单"), "{note}");

    // Two orders in one transaction, and one that only the service tells of.
    bot.nodes[0].tells(&[
        &bot.bet("BUY", false, 5.0, "three", 1),
        &bot.bet("BUY", false, 6.0, "three", 1),
    ]);
    bot.site.has(&[&bot.bet("BUY", false, 7.0, "four", 1)]);
    until("the others", || Ok(bot.target(D)? == amount("18"))).await?;
    let sql = "SELECT group_concat(DISTINCT payload->>'hash') FROM raw WHERE id LIKE ?";
    let hash = |tx: &str| {
        let id = format!("poly:{}:%", keccak(tx));
        bot.c.query_row(sql, [id], |r| r.get::<_, String>(0))
    };
    assert_eq!(
        (hash("one")?, hash("two")?),
        (keccak("an order"), keccak("an order"))
    );
    assert_eq!(
        (hash("three")?, hash("four")?),
        (String::new(), String::new())
    );
    Ok(())
}

/// What the desk gives the ledger of the trade `row` in the round that started then.
fn item_of(row: &Value, start: i64, market: &Market, came: i64) -> Result<Item> {
    let trade = trade(row);
    let mut total = Total::default();
    total.add(&trade)?;
    Ok(Item {
        start,
        key: trade.key(),
        made: trade.time,
        order: String::new(),
        trade,
        total,
        came,
        market: market.clone(),
        before: None,
        reread: false,
    })
}
/// Following the account by share of its net position, 1 % of it.
fn by_share(bot: &Bot, set: impl FnOnce(&mut crate::risk::Risk)) -> Result<()> {
    let mut risk = crate::risk::Risk::load(&bot.c, &bot.net.cfg)?;
    (risk.sizing_mode, risk.ratio) = (crate::risk::SizingMode::TargetNetPosition, amount("0.01"));
    (risk.max_order, risk.max_market) = (amount("120"), amount("600"));
    (risk.capital, risk.loss) = (amount("2000"), amount("2000"));
    risk.instant_follow = true;
    set(&mut risk);
    crate::db::put(&bot.c, "risk", &risk)
}

/// An order on Polymarket is often filled by several transactions of one block, and a bet made
/// with several orders. Our order is for all of it: one after the other, the first part would
/// get an order, and the rest would wait for the result of that.
#[tokio::test]
async fn what_several_transactions_of_a_block_fill_is_one_bet() -> Result<()> {
    let bot = Bot::copying().await?;
    by_share(&bot, |_| ())?;
    let part = |qty: f64, tx: &str, order: &str| {
        let mut row = bot.bet("BUY", true, qty, tx, 1);
        row["order"] = json!(order);
        row
    };
    bot.fresh_book().await;
    bot.nodes[0].tells(&[
        &part(1000.0, "one", "an order"),
        &part(500.0, "two", "an order"),
        &part(1500.0, "three", "another"),
    ]);
    until("all of it", || Ok(bot.target(U)? == amount("3000"))).await?;
    assert_eq!(bot.reasons()?, ["BUY"]);
    let held = bot.held()?;
    assert!(held > amount("29.9") && held <= amount("30"), "{held}");
    // It is timed once, by its first part.
    let sql = "SELECT (SELECT group_concat(id) FROM timings)=d.id,d.observed_ms,
        (SELECT min(observed_ms) FROM raw WHERE source='poly'),
        (SELECT header_ms FROM timings) FROM decisions d";
    let (timed, seen, first, came) = bot.c.query_row(sql, [], |r| {
        Ok((
            r.get::<_, bool>(0)?,
            r.get::<_, i64>(1)?,
            r.get::<_, i64>(2)?,
            r.get::<_, i64>(3)?,
        ))
    })?;
    assert!(timed && (seen, came) == (first, first));
    Ok(())
}

/// What waited for somebody to take it is another matter than what took an offer: whether it
/// is copied is set by itself.
#[tokio::test]
async fn a_bet_that_took_an_offer_is_not_put_with_one_that_waited() -> Result<()> {
    for (maker, reasons, held) in [
        (false, ["BUY", "被动买入"], "20"),
        (true, ["BUY", "BUY"], "30"),
    ] {
        let bot = Bot::copying().await?;
        by_share(&bot, |r| r.follow_maker_buys = maker)?;
        bot.fresh_book().await;
        bot.nodes[0].tells(&[
            &bot.bet("BUY", true, 1000.0, "one", 1),
            &resting(bot.bet("BUY", true, 1000.0, "two", 1)),
            &bot.bet("BUY", true, 1000.0, "three", 1),
        ]);
        until("all of it", || Ok(bot.target(U)? == amount("3000"))).await?;
        assert_eq!(bot.reasons()?, reasons);
        let (got, want) = (bot.held()?, amount(held));
        assert!(got <= want && want.minus(got)? < amount("0.1"), "{got}");
    }
    Ok(())
}

/// The parts of a bet may come with those of others between them, but nothing else that the
/// account did in the round may.
#[tokio::test]
async fn a_bet_is_put_together_of_nothing_but_its_parts() -> Result<()> {
    let bot = Bot::new().await?;
    bot.list(&[(FIRST, true), (SECOND, true)], false, now() - 3_600_000)?;
    by_share(&bot, |_| ())?;
    let market = bot.net.poly_rounds().await[0].clone();
    let t = now();
    // By a name of its own each: who, in which round, on which side and how long ago.
    let item = |name: &str, who: &str, start: i64, (side, up): (&str, bool), ago: i64| {
        let mut row = row(who, start, side, up, 1000.0, name, 0);
        row["timestamp"] = json!(t / 1000 - ago);
        let mut market = market.clone();
        if start != bot.start {
            market.id += "0";
        }
        let order = name.to_owned();
        anyhow::Ok(Item {
            order,
            ..item_of(&row, start, &market, t)?
        })
    };
    let (this, next, buy) = (bot.start, bot.start + 300_000, ("BUY", true));
    let bet = |items: &[Item]| -> Result<(Vec<String>, Vec<String>)> {
        let mut left = VecDeque::new();
        for i in items {
            left.push_back((i, poly::fresh(&bot.c, &i.trade, i.total, &i.market)?));
        }
        let (i, f) = left.pop_front().unwrap();
        let rule = |f: &Fill| bot.net.engine.one_bet(&bot.c, f, t);
        let bet = whole_bet(&mut left, i, f.unwrap(), rule)?;
        // Each part is the fill of the item that it comes with.
        assert!(bet.iter().all(|(i, f)| f.id.starts_with(&i.key)));
        let names = |x: &Item| x.order.clone();
        let bet = bet.iter().map(|(i, _)| names(i)).collect();
        Ok((bet, left.iter().map(|(i, _)| names(i)).collect()))
    };
    let one = || item("one", FIRST, this, buy, 2);
    let two = || item("two", FIRST, this, buy, 2);
    let whole = [
        one()?,
        item("other", SECOND, this, buy, 2)?,
        item("round", FIRST, next, buy, 2)?,
        two()?,
        item("later", FIRST, this, buy, 1)?,
        item("three", FIRST, this, buy, 2)?,
    ];
    let strings = |all: &[&str]| all.iter().map(|x| (*x).to_owned()).collect::<Vec<_>>();
    let (bet_of, left) = bet(&whole)?;
    assert_eq!(bet_of, strings(&["one", "two"]));
    assert_eq!(left, strings(&["other", "round", "later", "three"]));
    // What it did in another round has nothing to do with that.
    let hedge = item("x", FIRST, next, ("BUY", false), 2)?;
    assert_eq!(bet(&[one()?, hedge, two()?])?.0, strings(&["one", "two"]));
    // What it did on the other side, or sold, ends a bet.
    for between in [("BUY", false), ("SELL", true), ("SELL", false)] {
        let (bet_of, left) = bet(&[one()?, item("x", FIRST, this, between, 2)?, two()?])?;
        assert_eq!((bet_of, left.len()), (strings(&["one"]), 2));
    }
    // So does one that is only taken in: it is no part of a bet, and has none.
    let taken = |mut i: Item| {
        i.before = Some("机器人启动前的下注");
        i
    };
    assert_eq!(bet(&[one()?, taken(two()?)])?.0, strings(&["one"]));
    assert_eq!(bet(&[taken(one()?), two()?])?.0, strings(&["one"]));
    assert_eq!(
        bet(&[one()?, taken(item("x", FIRST, this, buy, 2)?), two()?])?.0,
        strings(&["one", "two"])
    );
    // A sale has no parts.
    let sale = |name| item(name, FIRST, this, ("SELL", true), 2);
    assert_eq!(bet(&[sale("one")?, sale("two")?])?.0, strings(&["one"]));
    // The ledger has it already.
    bot.net.poly_give(vec![two()?]).await?;
    assert_eq!(
        bet(&[one()?, two()?, item("three", FIRST, this, buy, 2)?])?.0,
        strings(&["one", "three"])
    );
    Ok(())
}

/// Where every order of the account counts for itself, only its own parts are put together,
/// whatever came between them.
#[tokio::test]
async fn by_the_cost_of_an_order_only_its_own_parts_are_one_bet() -> Result<()> {
    let bot = Bot::copying().await?;
    by_share(&bot, |r| {
        r.sizing_mode = crate::risk::SizingMode::TargetCash
    })?;
    let part = |qty: f64, tx: &str, order: &str| {
        let mut row = bot.bet("BUY", true, qty, tx, 1);
        row["order"] = json!(order);
        row
    };
    let (one, three) = (
        part(1000.0, "one", "an order"),
        part(1500.0, "three", "an order"),
    );
    bot.fresh_book().await;
    bot.nodes[0].tells(&[&one, &part(500.0, "two", "another"), &three]);
    until("all of it", || Ok(bot.target(U)? == amount("3000"))).await?;
    let sql = "SELECT (SELECT count(*) FROM decisions),(SELECT group_concat(value) FROM kv
        WHERE key LIKE 'components:%'),(SELECT data FROM intents ORDER BY rowid LIMIT 1)";
    let (decisions, parts, order) = bot.c.query_row(sql, [], |r| {
        Ok((
            r.get::<_, i64>(0)?,
            r.get::<_, String>(1)?,
            r.get::<_, String>(2)?,
        ))
    })?;
    assert_eq!(decisions, 2);
    let parts = serde_json::from_str::<Vec<String>>(&parts)?;
    assert_eq!(parts, [&one, &three].map(|row| trade(row).key() + ":0"));
    // One hundredth of what the whole order cost, not of its first part.
    let spent = serde_json::from_str::<crate::orders::Intent>(&order)?
        .expected
        .cash;
    assert!(spent > amount("12.4") && spent <= amount("12.5"), "{spent}");
    Ok(())
}

/// A bet of several parts was made and came when the first of them did. One with a part that
/// was read again after a break has no such times.
#[tokio::test]
async fn a_bet_of_several_parts_is_timed_by_the_first_of_them() -> Result<()> {
    let bot = Bot::new().await?;
    bot.list(&[(FIRST, true)], false, now() - 3_600_000)?;
    by_share(&bot, |_| ())?;
    let market = bot.net.poly_rounds().await[0].clone();
    let t = now();
    let part = |tx: &str, made: i64, came: i64| {
        let mut item = item_of(
            &bot.bet("BUY", true, 1000.0, tx, 3),
            bot.start,
            &market,
            came,
        )?;
        item.made += made;
        anyhow::Ok(item)
    };
    let parts = [
        part("one", 300, t - 600)?,
        part("two", 100, t - 800)?,
        part("three", 200, t - 700)?,
    ];
    let times = || -> Result<(String, String)> {
        let sql = "SELECT (SELECT group_concat(observed_ms) FROM decisions),
            (SELECT group_concat(block_ms||' '||header_ms) FROM timings)";
        Ok(bot.c.query_row(sql, [], |r| Ok((r.get(0)?, r.get(1)?)))?)
    };
    bot.net.poly_give(parts.to_vec()).await?;
    let first = (t - 800).to_string();
    let timed = format!("{} {first}", parts[1].made);
    assert_eq!(times()?, (first.clone(), timed.clone()));
    // Each part keeps the time it came at itself.
    for part in &parts {
        let id = part.key.clone() + ":0";
        let sql = "SELECT observed_ms FROM raw WHERE id=?";
        let came = bot.c.query_row(sql, [id], |r| r.get::<_, i64>(0))?;
        assert_eq!(came, part.came);
    }
    let mut again = part("five", 0, t)?;
    again.reread = true;
    bot.net.poly_give(vec![part("four", 0, t)?, again]).await?;
    assert_eq!(times()?, (format!("{first},{t}"), timed));
    Ok(())
}

/// What only the lists show waits behind everything that goes into the ledger, and no bet
/// waits for it, or for what was in line before the bet came.
#[tokio::test]
async fn a_bet_does_not_wait_for_what_only_the_lists_show() -> Result<()> {
    let bot = Bot::copying().await?;
    // The ledger has a lot to write.
    let written = Arc::new(AtomicU64::new(0));
    let busy = (0..80).map(|_| {
        let (db, written) = (bot.net.db.clone(), written.clone());
        tokio::spawn(async move {
            db.run(move |_| {
                std::thread::sleep(Duration::from_millis(50));
                written.fetch_add(1, SeqCst);
                Ok(())
            })
            .await
        })
    });
    let busy = busy.collect::<Vec<_>>();
    let mut elsewhere = bot.bet("BUY", true, 5.0, "rain", 1);
    elsewhere["slug"] = json!("will-it-rain");
    bot.nodes[0].tells(&[&elsewhere]);
    // So does the service, which is news as well.
    let refused = bot.site.refused.load(SeqCst);
    bot.site.refuse(Some((502, "")));
    until("a refusal", || Ok(bot.site.refused.load(SeqCst) > refused)).await?;
    // The desk has taken both before the bet comes.
    sleep(QUICK.gather).await;
    bot.fresh_book().await;
    bot.nodes[0].tells(&[&bot.bet("BUY", true, 1000.0, "one", 1)]);
    until("a purchase", || Ok(!bot.reasons()?.is_empty())).await?;
    let before = written.load(SeqCst);
    assert_eq!(bot.reasons()?, ["BUY"]);
    assert!(before < 80, "only after all else");
    let last = || {
        let key = format!("last_bet_other:{}", poly::id(FIRST));
        crate::db::get::<i64>(&bot.c, &key)
    };
    let time = elsewhere["timestamp"].as_i64().unwrap() * 1000;
    until("the other one", || Ok(last()? == Some(time))).await?;
    for job in busy {
        job.await??;
    }
    Ok(())
}

/// What could not be saved for the lists is tried again, and keeps no bet from being copied.
#[tokio::test]
async fn what_the_lists_show_is_saved_once_that_works() -> Result<()> {
    let bot = Bot::copying().await?;
    bot.c.execute_batch(
        "CREATE TRIGGER no BEFORE INSERT ON kv WHEN NEW.key LIKE 'last_bet_other:%'
         BEGIN SELECT RAISE(FAIL,'no room'); END;",
    )?;
    let mut elsewhere = bot.bet("BUY", true, 5.0, "rain", 1);
    elsewhere["slug"] = json!("will-it-rain");
    elsewhere["name"] = json!("somebody");
    bot.site.has(&[&elsewhere]);
    let asked = bot.site.asked();
    until("readings", || Ok(bot.site.asked() > asked + 3)).await?;
    let wallet = poly::id(FIRST);
    let named = || Ok(poly::labels(&bot.c)?[&wallet] == "somebody（Poly）");
    assert!(!named()?);
    bot.fresh_book().await;
    bot.nodes[0].tells(&[&bot.bet("BUY", true, 1000.0, "one", 1)]);
    until("a purchase", || Ok(!bot.reasons()?.is_empty())).await?;
    assert_eq!(bot.reasons()?, ["BUY"]);
    assert_eq!(bot.health(TRADES)?, Some(true));
    bot.c.execute_batch("DROP TRIGGER no")?;
    until("the name", named).await?;
    let last = crate::db::get::<i64>(&bot.c, &format!("last_bet_other:{wallet}"))?;
    assert_eq!(last, Some(elsewhere["timestamp"].as_i64().unwrap() * 1000));
    Ok(())
}

/// What has changed while it was being saved still has to be.
#[tokio::test]
async fn what_is_newer_than_what_was_saved_for_the_lists_is_still_to_be() -> Result<()> {
    let (mut desk, _) = running()?;
    assert!(desk.notes().is_empty());
    let journal = |desk: &mut Desk, time: i64, name: &str| {
        let j = desk.accounts.get_mut(FIRST).unwrap();
        j.elsewhere(time);
        if j.name.0 != name {
            j.name = (name.to_owned(), true);
        }
    };
    journal(&mut desk, 5000, "somebody");
    let first = desk.notes();
    let note = |time: i64, name: &str| Note {
        account: FIRST.to_owned(),
        elsewhere: time,
        name: name.to_owned(),
    };
    assert_eq!(first, [note(5000, "somebody")]);
    journal(&mut desk, 6000, "somebody");
    desk.noted(first.clone());
    assert_eq!(desk.notes(), [note(6000, "somebody")]);
    let second = desk.notes();
    journal(&mut desk, 6000, "somebody else");
    desk.noted(second);
    assert_eq!(desk.notes(), [note(6000, "somebody else")]);
    desk.noted(desk.notes());
    assert!(desk.notes().is_empty());
    // One that is off the list by now is of no interest.
    desk.accounts.clear();
    desk.noted(first);
    assert!(desk.notes().is_empty());
    Ok(())
}

/// Polymarket has a round for a day before it starts.
#[tokio::test]
async fn what_was_bet_hours_ahead_counts_in_what_the_account_holds() -> Result<()> {
    let mut bot = Bot::new().await?;
    bot.list(&[(FIRST, true)], false, now() - 30 * 3_600_000)?;
    let risk = {
        let mut risk = crate::risk::Risk::load(&bot.c, &bot.net.cfg)?;
        (risk.sizing_mode, risk.ratio) =
            (crate::risk::SizingMode::TargetNetPosition, amount("0.05"));
        (risk.max_order, risk.max_market) = (amount("100"), amount("500"));
        (risk.capital, risk.loss) = (amount("1000"), amount("1000"));
        risk.instant_follow = true;
        risk
    };
    crate::db::put(&bot.c, "risk", &risk)?;
    // Made while the bot was off, the first of them 23 hours ago.
    bot.site.has(&[
        &bot.bet("BUY", true, 300.0, "one", 23 * 3600),
        &bot.bet("BUY", true, 100.0, "two", 2 * 3600),
    ]);
    bot.run();
    until("both", || Ok(bot.target(U)? == amount("400"))).await?;
    assert_eq!(bot.reasons()?, ["Predict 还没开放这一场"; 2]);
    // What is bought from now on is copied, and a sale takes the same part of ours as of all
    // that the account holds.
    let near = |want: &str| -> Result<()> {
        let (held, want) = (bot.held()?, amount(want));
        let off = held.saturating_sub(want).max(want.saturating_sub(held));
        assert!(off <= amount("0.03"), "{held} instead of {want}");
        Ok(())
    };
    bot.fresh_book().await;
    bot.site.has(&[&bot.bet("BUY", true, 600.0, "three", 1)]);
    until("a purchase", || Ok(bot.reasons()?.len() == 3)).await?;
    assert_eq!(bot.reasons()?[2], "BUY");
    near("30")?;
    bot.fresh_book().await;
    bot.site.has(&[&bot.bet("SELL", true, 500.0, "four", 1)]);
    until("the sale", || Ok(bot.reasons()?.len() == 4)).await?;
    assert_eq!(bot.reasons()?[3], "SELL");
    near("15")?;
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

    let item = |tx: &str, ago: i64, came: i64| -> Result<Item> {
        let mut item = item_of(
            &bot.bet("BUY", true, 1000.0, tx, ago),
            bot.start,
            &rounds[0],
            came,
        )?;
        item.made += 500;
        Ok(item)
    };
    let came = now() - 700;
    let old = Item {
        before: Some("机器人启动前的下注"),
        ..item("old", 3, came)?
    };
    bot.net.poly_give(vec![old]).await?;
    // Bet hours before the round could be traded on Predict: it was not on its way for hours.
    bot.net.poly_give(vec![item("early", 7200, came)?]).await?;
    assert_eq!(bot.reasons()?[1], "Predict 还没开放这一场");
    bot.c.execute("DELETE FROM decisions", [])?;
    let (first, given) = (item("one", 3, came)?, now());
    let made = first.made;
    bot.net.poly_give(vec![first]).await?;
    let sql = "SELECT group_concat(observed_ms) FROM decisions";
    let seen = || bot.c.query_row(sql, [], |r| r.get::<_, String>(0));
    assert_eq!(seen()?, came.to_string());
    // And how far it had come by when. What nobody could have copied has no such times.
    let sql = "SELECT group_concat(id=(SELECT id FROM decisions)),max(block_ms),max(header_ms),
        max(flush_ms) FROM timings";
    let times = bot.c.query_row(sql, [], |r| {
        Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get::<_, i64>(3)?))
    })?;
    assert_eq!((times.0, times.1, times.2), ("1".to_owned(), made, came));
    assert!((given..=now()).contains(&times.3));
    // What a line read again after a break is decided on like any other, without such times.
    let again = Item {
        reread: true,
        ..item("again", 3, now())?
    };
    bot.net.poly_give(vec![again]).await?;
    let counts = "SELECT (SELECT count(*) FROM decisions),(SELECT count(*) FROM timings)";
    let counts = bot
        .c
        .query_row(counts, [], |r| Ok((r.get(0)?, r.get(1)?)))?;
    assert_eq!(counts, (2, 1));
    bot.c
        .execute("DELETE FROM decisions WHERE observed_ms<>?", [came])?;
    // Taken off the list after the desk had looked at it the last time.
    crate::db::put(&bot.c, poly::ACCOUNTS, &Accounts::new())?;
    bot.net.poly_give(vec![item("two", 3, now())?]).await?;
    assert_eq!(seen()?, came.to_string());
    // The lists get nothing of it either.
    let note = Note {
        account: FIRST.to_owned(),
        elsewhere: came,
        name: "somebody".to_owned(),
    };
    let (_, saved) = bot.net.poly_note(vec![note]).await;
    saved?;
    let kept =
        "SELECT count(*) FROM kv WHERE key LIKE 'last_bet_other:%' OR value LIKE '%somebody%'";
    assert_eq!(bot.c.query_row(kept, [], |r| r.get::<_, i64>(0))?, 0);
    Ok(())
}

/// Every line tells of each fill. What the second one says once more is no reason to hold
/// the fill back, and neither is word of the line itself: with nothing new there is nothing
/// to wait for. A fill that is new is waited with for those that belong to it, for no longer
/// than `gather` after the first.
#[tokio::test]
async fn what_a_second_line_repeats_does_not_hold_a_fill_back() {
    /// How long it took with a piece `every` so often, and how many it heard. `new` says of
    /// each piece, by its number, whether it is a fill nobody knew.
    async fn took(every: Duration, new: fn(usize) -> bool) -> (Duration, usize) {
        let (tell, mut news) = mpsc::channel(64);
        let teller = tokio::spawn(async move {
            // It goes on for longer than `gather`.
            for _ in 0..12 {
                sleep(every).await;
                if tell.send(News::Down(1, None)).await.is_err() {
                    break;
                }
            }
        });
        let (began, mut heard) = (Instant::now(), 0);
        let hear = |_| {
            heard += 1;
            new(heard)
        };
        gathered(&mut news, News::Down(0, None), QUICK, hear).await;
        let took = began.elapsed();
        teller.abort();
        (took, heard)
    }
    let every = QUICK.quiet / 2;
    // Nothing new: back at once, and not after `quiet`.
    let (repeat, heard) = took(every, |_| false).await;
    assert!(repeat < every, "{repeat:?}");
    assert_eq!(heard, 1);
    // A new fill and its repeats: handed on once `quiet` has passed since the first, with
    // what came by then.
    let (repeats, heard) = took(every, |n| n == 1).await;
    assert!(
        repeats >= QUICK.quiet && repeats < QUICK.quiet + 2 * every,
        "{repeats:?}"
    );
    assert!((2..=4).contains(&heard), "{heard}");
    // New fills keep it waiting, up to `gather`.
    let (fresh, heard) = took(every, |_| true).await;
    assert!(
        fresh >= QUICK.gather && fresh < QUICK.gather + 2 * every,
        "{fresh:?}"
    );
    assert!(heard >= 5, "{heard}");
}
