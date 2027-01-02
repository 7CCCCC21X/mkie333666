//! The watch against local nodes. Every endpoint is bound to an ephemeral port on
//! 127.0.0.1, and every contract, sender and amount is made up.
use super::*;
use crate::{
    ahead::{
        Known, Sight,
        tests::{Made, SELECTOR, call},
    },
    net::tests::{amount, local_ws, market, settings, upgrade},
    protocol::{Book, Direction, keccak, topic_address},
};
use ethnum::U256;
use futures_util::SinkExt;
use tokio::{net::TcpListener, task::JoinHandle, time::timeout};
use url::Url;
use yawc::Frame;

const VENUE: &str = "0x00000000000000000000000000000000005e771e";
const SENDER: &str = "0x00000000000000000000000000000000000fab01";
const MAKER: &str = "0x0000000000000000000000000000000000000b0b";
const PUSHES: &str = "0xpushes";
const LOGS: &str = "0xlogs";

/// A quick pace, so that a test does not wait for long. A node counts as silent only
/// after `silent`, and a pushed transaction is given up after 600 ms.
fn pace(silent: u64, again: u64) -> Pace {
    Pace {
        check: Duration::from_millis(40),
        sweep: Duration::from_millis(20),
        answer: Duration::from_secs(5),
        silent: Duration::from_millis(silent),
        again: Duration::from_millis(again),
        names: Duration::from_millis(10),
        lost: Duration::from_millis(600),
    }
}

/// How a made-up node answers the subscription to pending transactions.
#[derive(Clone, Copy, PartialEq)]
enum Pending {
    Whole,
    Unknown,
    /// It refuses the subscription to the fill logs as well.
    NoLogs,
    /// It is a node of another chain.
    Foreign,
}
/// What a made-up node was asked, and how many connections it has had and has lost.
#[derive(Default)]
struct Seen {
    asked: Mutex<Vec<Value>>,
    connections: AtomicU64,
    gone: AtomicU64,
}
impl Seen {
    fn connections(&self) -> u64 {
        self.connections.load(Ordering::SeqCst)
    }
    fn gone(&self) -> u64 {
        self.gone.load(Ordering::SeqCst)
    }
    fn asked(&self, method: &str) -> Vec<Value> {
        let all = self.asked.lock().unwrap();
        let of = all.iter().filter(|v| v["method"] == method);
        of.map(|v| v["params"].clone()).collect()
    }
}
/// Serves one connection after another: answers the chain id and the subscriptions,
/// sends each message of `script` after its pause, and reads on until the client goes.
async fn serve(
    listener: TcpListener,
    pending: Pending,
    script: Vec<(u64, Value)>,
    seen: Arc<Seen>,
) -> Result<()> {
    loop {
        let mut s = upgrade(&listener, false).await?;
        seen.connections.fetch_add(1, Ordering::SeqCst);
        let mut answered = 0;
        let mut script = script.clone().into_iter();
        loop {
            // The script starts once everything is subscribed.
            if answered == 3
                && let Some((pause, message)) = script.next()
            {
                sleep(Duration::from_millis(pause)).await;
                if s.send(Frame::text(message.to_string())).await.is_err() {
                    break;
                }
                continue;
            }
            let Ok(frame) = s.next_frame().await else {
                break;
            };
            let Ok(ask) = serde_json::from_slice::<Value>(frame.payload()) else {
                break;
            };
            seen.asked.lock().unwrap().push(ask.clone());
            let answer = match (ask["method"].as_str(), ask["params"][0].as_str()) {
                (Some("eth_chainId"), _) if pending == Pending::Foreign => {
                    json!({"id":ask["id"],"result":"0x1"})
                }
                (Some("eth_chainId"), _) => json!({"id":ask["id"],"result":"0x38"}),
                (Some("eth_subscribe"), Some("newPendingTransactions")) => match pending {
                    Pending::Whole | Pending::Foreign => json!({"id":ask["id"],"result":PUSHES}),
                    Pending::Unknown | Pending::NoLogs => {
                        json!({"id":ask["id"],"error":{"code":-32601,"message":"no"}})
                    }
                },
                (Some("eth_subscribe"), _) if pending == Pending::NoLogs => {
                    json!({"id":ask["id"],"error":{"code":-32000,"message":"no"}})
                }
                (Some("eth_subscribe"), _) => json!({"id":ask["id"],"result":LOGS}),
                _ => json!({"id":ask["id"],"result":true}),
            };
            answered += 1;
            if s.send(Frame::text(answer.to_string())).await.is_err() {
                break;
            }
        }
        seen.gone.fetch_add(1, Ordering::SeqCst);
    }
}
fn told(subscription: &str, result: Value) -> Value {
    json!({"jsonrpc":"2.0","method":"eth_subscription",
        "params":{"subscription":subscription,"result":result}})
}

/// A network with one market and a book, two local nodes, and the first account of the
/// list buying 50 shares of "up" for 26 in one settlement.
struct Scene {
    net: Arc<Network>,
    c: Connection,
    _dir: tempfile::TempDir,
    listeners: Vec<TcpListener>,
    owner: String,
    market: Market,
    /// The contract of the market.
    exchange: String,
    tx: String,
    /// The settlement as a node pushes it, and the log of the account's fill.
    pushed: Value,
    log: Value,
}
async fn scene() -> Result<Scene> {
    scene_with(0).await
}
/// The same, with a book that counts as fresh for `book_age` ms if that is not zero.
async fn scene_with(book_age: i64) -> Result<Scene> {
    let (mut cfg, w) = settings()?;
    if book_age > 0 {
        cfg.book_age = book_age;
    }
    let m = market()?;
    let owner = w.accounts[0].address.clone();
    let token = |dir: Direction| {
        let of = m.tokens.iter().find(|(_, d)| **d == dir);
        of.unwrap().0.parse::<U256>().unwrap()
    };
    let (up, down) = (token(Direction::U), token(Direction::D));
    let made = |who: &str, token: U256, buy: bool, give: &str, want: &str| Made {
        who: who.into(),
        token,
        buy,
        give: amount(give),
        want: amount(want),
    };
    // 30 shares from an offer at 0.5, and 20 from somebody who buys the other outcome.
    let input = call(
        &made(&owner, up, true, "52", "100"),
        "26",
        "50",
        &[
            (made(MAKER, up, false, "60", "30"), "30"),
            (made(SENDER, down, true, "45", "100"), "9"),
        ],
    );
    let tx = keccak("a settlement");
    let pushed = json!({"hash":tx,"from":SENDER,"to":VENUE,"input":input,"type":"0x2"});
    // A block of this second: the log comes with its block.
    let log = json!({"blockNumber":"0xb","logIndex":"0x4","address":m.exchange,
        "blockHash":keccak("11"),"blockTimestamp":format!("0x{:x}",now()/1000),
        "transactionHash":tx,
        "topics":[*FILLED,keccak("order"),topic_address(&owner),topic_address(&m.exchange)],
        "data":format!("0x{:064x}{:064x}{:064x}{:064x}{:064x}",
            0,up,amount("26").0,amount("50").0,0)});
    let exchange = m.exchange.clone();
    let (first, first_url) = local_ws().await?;
    let (second, second_url) = local_ws().await?;
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("ahead.sqlite");
    let rpc = Url::parse("http://127.0.0.1:9/")?;
    let clients = ReadClients::local_nodes(vec![rpc], vec![first_url, second_url])?;
    let net = Arc::new(Network::new(&path, cfg, w, clients, vec![m.clone()])?);
    net.cache.write().await.book(
        "77",
        Book {
            time: now(),
            bids: vec![(amount("0.49"), amount("20"))],
            asks: vec![(amount("0.51"), amount("20")), (amount("0.6"), amount("9"))],
        },
    );
    Ok(Scene {
        c: db::open(&path)?,
        net,
        _dir: dir,
        listeners: vec![first, second],
        owner,
        market: m,
        exchange,
        tx,
        pushed,
        log,
    })
}
impl Scene {
    fn switch(&self, on: bool) -> Result<()> {
        let mut risk = Risk::load(&self.c, &self.net.cfg)?;
        risk.ahead_watch = on;
        db::put(&self.c, "risk", &risk)
    }
    /// Starts a node on the next free listener.
    fn node(&mut self, pending: Pending, script: Vec<(u64, Value)>) -> (Arc<Seen>, JoinHandle<()>) {
        let seen = Arc::new(Seen::default());
        let listener = self.listeners.remove(0);
        let served = serve(listener, pending, script, seen.clone());
        (seen, tokio::spawn(async move { drop(served.await) }))
    }
    fn watch(&self, pace: Pace) -> JoinHandle<()> {
        let net = self.net.clone();
        tokio::spawn(async move { drop(net.ahead_with(&pace).await) })
    }
    fn sights(&self) -> Result<Vec<Sight>> {
        let mut q = self
            .c
            .prepare("SELECT payload FROM raw WHERE source='ahead'")?;
        let rows = q.query_map([], |r| r.get::<_, String>(0))?;
        rows.map(|row| Ok(serde_json::from_str(&row?)?)).collect()
    }
    fn lines(&self) -> Result<Vec<(String, u64)>> {
        let state = db::get::<ahead::State>(&self.c, ahead::STATE)?;
        let lines = state.map(|s| s.lines).unwrap_or_default();
        Ok(lines.into_iter().map(|l| (l.state, l.pushes)).collect())
    }
}
/// Waits until `done` says so, for a few seconds at the most.
async fn until(mut done: impl FnMut() -> Result<bool>) -> Result<()> {
    timeout(Duration::from_secs(8), async {
        while !done()? {
            sleep(Duration::from_millis(20)).await;
        }
        Ok(())
    })
    .await?
}

#[tokio::test]
async fn a_settlement_that_two_nodes_tell_of_makes_one_record() -> Result<()> {
    let mut scene = scene().await?;
    scene.switch(true)?;
    // The first node pushes the transaction, and its log 150 ms later. The second does
    // not know the subscription, and sends the same log.
    let (first, a) = scene.node(
        Pending::Whole,
        vec![
            (0, told(PUSHES, scene.pushed.clone())),
            (150, told(LOGS, scene.log.clone())),
        ],
    );
    let (second, b) = scene.node(Pending::Unknown, vec![(200, told(LOGS, scene.log.clone()))]);
    let watch = scene.watch(pace(60_000, 60_000));
    until(|| Ok(!scene.sights()?.is_empty())).await?;
    let sights = scene.sights()?;
    assert_eq!(sights.len(), 1);
    let s = &sights[0];
    assert_eq!(
        (s.tx.as_str(), s.wallet.as_str(), s.market.as_str()),
        (scene.tx.as_str(), scene.owner.as_str(), "77")
    );
    assert_eq!((s.dir, s.side, s.taker), (Direction::U, Side::Buy, true));
    // Once, although two nodes sent the log: the call and the logs say the same.
    assert_eq!(
        (s.qty, s.cash, s.same),
        (amount("50"), amount("26"), Some(true))
    );
    assert_eq!(s.node, Some(0));
    assert!(
        s.lead().is_some_and(|lead| (100..3_000).contains(&lead)),
        "{s:?}"
    );
    // The book of the push: 20 shares at 0.51 are within what we would pay after a buy
    // at 0.52, and the 9 at 0.6 are not.
    assert_eq!(
        (s.ask0, s.room0),
        (Some(amount("0.51")), Some(amount("20")))
    );
    assert_eq!(
        (s.ask1, s.room1),
        (Some(amount("0.51")), Some(amount("20")))
    );
    // The logs bore out the contract and the sender, which nothing had named.
    let known = Known::load(&scene.c)?;
    let route = format!("{VENUE}:0x{SELECTOR}");
    assert_eq!(known.routes.keys().collect::<Vec<_>>(), [&route]);
    assert_eq!(known.senders.keys().collect::<Vec<_>>(), [SENDER]);
    until(|| Ok(scene.lines()?.first().is_some_and(|l| l.1 == 1))).await?;
    assert_eq!(
        scene.lines()?,
        [(PUSHING.to_owned(), 1), (UNKNOWN.to_owned(), 0)]
    );
    // Each node was asked for whole transactions and for every fill of the exchanges.
    for seen in [&first, &second] {
        let asked = seen.asked("eth_subscribe");
        assert_eq!(asked[0], json!(["newPendingTransactions", true]));
        assert_eq!(asked[1][0], "logs");
        assert_eq!(asked[1][1]["topics"], json!([*FILLED]));
        assert_eq!(
            asked[1][1]["address"].as_array().unwrap().len(),
            EXCHANGES.len()
        );
        assert_eq!((seen.connections(), seen.gone()), (1, 0));
    }
    let page = ahead::page(&scene.c, true, &Default::default(), "", now())?;
    for line in [
        "【开关】开，",
        "起在记录",
        "【平台的结算交易】提前推送 1 笔，成交 1 笔，60 秒内没成交 0 笔；",
        "【跟单对象的成交】1 笔（买 1，卖 0）",
        "提前看到 1 笔（100%）",
        "推送的内容和链上成交一致 1 笔，不一致 0 笔",
    ] {
        assert!(page.contains(line), "{line}\n--- in ---\n{page}");
    }

    // Turned off, it lets go of the nodes and does not come back.
    scene.switch(false)?;
    until(|| Ok(first.gone() == 1 && second.gone() == 1)).await?;
    sleep(Duration::from_millis(400)).await;
    assert_eq!((first.connections(), second.connections()), (1, 1));
    watch.abort();
    a.abort();
    b.abort();
    Ok(())
}

#[tokio::test]
async fn a_node_that_pushes_no_whole_transactions_is_kept_for_its_logs_and_asked_again()
-> Result<()> {
    let mut scene = scene().await?;
    // The first node pushes only the hashes of transactions. The second takes the
    // subscription and pushes nothing.
    let hash = told(PUSHES, json!(scene.tx));
    let (first, a) = scene.node(Pending::Whole, vec![(0, hash.clone()), (30, hash)]);
    let (second, b) = scene.node(Pending::Whole, vec![]);
    let watch = scene.watch(pace(150, 700));
    // Turned off, it connects to nothing.
    sleep(Duration::from_millis(300)).await;
    assert_eq!((first.connections(), second.connections()), (0, 0));
    assert!(scene.lines()?.is_empty());
    scene.switch(true)?;
    let quiet = [(HASHES.to_owned(), 0), (QUIET.to_owned(), 0)];
    until(|| Ok(scene.lines()? == quiet)).await?;
    // Hashes are of no use: the node is told to stop, once, and the connection stays
    // for the logs.
    assert_eq!(first.asked("eth_unsubscribe"), [json!([PUSHES])]);
    assert_eq!(second.asked("eth_unsubscribe"), Vec::<Value>::new());
    assert_eq!((first.gone(), second.gone()), (0, 0));
    assert!(scene.sights()?.is_empty());
    // After a while each is asked again, on a new connection.
    until(|| Ok(first.connections() >= 2 && second.connections() >= 2)).await?;
    watch.abort();
    a.abort();
    b.abort();
    Ok(())
}

#[tokio::test]
async fn a_node_that_gives_no_fill_logs_is_of_no_use_and_tried_again_later() -> Result<()> {
    let mut scene = scene().await?;
    scene.switch(true)?;
    let (first, a) = scene.node(Pending::NoLogs, vec![]);
    let (second, b) = scene.node(
        Pending::Whole,
        vec![(0, told(PUSHES, scene.pushed.clone()))],
    );
    let watch = scene.watch(pace(60_000, 60_000));
    let failed = |lines: Vec<(String, u64)>| {
        lines.len() == 2
            && lines[0].0 == "连接失败：订阅被拒绝"
            && lines[1] == (PUSHING.to_owned(), 1)
    };
    until(|| Ok(failed(scene.lines()?))).await?;
    // The other node goes on all the while, and the first is tried again.
    until(|| Ok(first.connections() >= 2)).await?;
    assert_eq!((second.connections(), second.gone()), (1, 0));
    watch.abort();
    a.abort();
    b.abort();
    Ok(())
}

#[tokio::test]
async fn a_node_of_another_chain_is_not_listened_to() -> Result<()> {
    let mut scene = scene().await?;
    scene.switch(true)?;
    // It would push the settlement and send its log.
    let (first, a) = scene.node(
        Pending::Foreign,
        vec![
            (0, told(PUSHES, scene.pushed.clone())),
            (30, told(LOGS, scene.log.clone())),
        ],
    );
    let (second, b) = scene.node(Pending::Whole, vec![]);
    let watch = scene.watch(pace(60_000, 60_000));
    let turned_away = |lines: Vec<(String, u64)>| {
        let first = lines.first();
        first.is_some_and(|l| l.0 == "连接失败：WSS 链 ID 不符" && l.1 == 0)
    };
    until(|| Ok(turned_away(scene.lines()?))).await?;
    // It is tried again, and still nothing that it says is taken up.
    until(|| Ok(first.connections() >= 3)).await?;
    assert_eq!(scene.lines()?[0].1, 0);
    assert!(scene.sights()?.is_empty());
    assert_eq!((second.connections(), second.gone()), (1, 0));
    watch.abort();
    a.abort();
    b.abort();
    Ok(())
}

/// A settlement that is pushed and gets no log in time did not settle, as far as a node
/// can tell that was heard all the while. A log that the chain took back is no log, and
/// what another contract says of a fill is not said of the tracked market.
#[tokio::test]
async fn a_settlement_without_a_log_in_time_counts_as_not_settled() -> Result<()> {
    let mut scene = scene().await?;
    scene.switch(true)?;
    let mut taken_back = scene.log.clone();
    taken_back["removed"] = json!(true);
    // The same fill in another transaction, which only another contract tells of.
    let other = keccak("another settlement");
    let (mut pushed, mut elsewhere) = (scene.pushed.clone(), scene.log.clone());
    pushed["hash"] = json!(other);
    elsewhere["transactionHash"] = json!(other);
    let foreign = EXCHANGES
        .iter()
        .find(|e| !e.eq_ignore_ascii_case(&scene.exchange));
    elsewhere["address"] = json!(foreign.unwrap());
    let (_, a) = scene.node(
        Pending::Whole,
        vec![
            (0, told(PUSHES, scene.pushed.clone())),
            (20, told(LOGS, taken_back)),
            (20, told(PUSHES, pushed)),
            (20, told(LOGS, elsewhere)),
        ],
    );
    let (_, b) = scene.node(Pending::Unknown, vec![]);
    let watch = scene.watch(pace(60_000, 60_000));
    until(|| Ok(scene.sights()?.len() == 2)).await?;
    let sights = scene.sights()?;
    let of = |tx: &str| sights.iter().find(|s| s.tx == tx).unwrap();
    let (never, elsewhere) = (of(&scene.tx), of(&other));
    assert!(
        never.pushed.is_some() && never.logged.is_none(),
        "{never:?}"
    );
    assert_eq!((never.lead(), never.same), (None, None));
    assert!(elsewhere.pushed.is_some() && elsewhere.logged.is_some());
    assert_eq!(elsewhere.same, Some(false), "{elsewhere:?}");
    let page = ahead::page(&scene.c, true, &Default::default(), "", now())?;
    for line in [
        "【平台的结算交易】提前推送 2 笔，成交 1 笔，60 秒内没成交 1 笔；",
        "一直没推送 0 笔；推送了但没成交 1 笔（",
        "推送的内容和链上成交一致 0 笔，不一致 1 笔",
    ] {
        assert!(page.contains(line), "{line}\n--- in ---\n{page}");
    }
    watch.abort();
    a.abort();
    b.abort();
    Ok(())
}

/// After the first log of a settlement, its other logs are given `ahead::SETTLE_MS` to
/// come. Then it is compared with its call, and bears out where it came from.
const BORNE_OUT: u64 = ahead::SETTLE_MS as u64 + 500;

/// A settlement with the call `input` as a node pushes it, the hash it goes by, and who
/// sent it. The simulated ledger takes the node's word for that. Where real orders are
/// made the signature is looked at, so there it is signed: by the made-up key `key`, and
/// said to be from the made-up key `says`.
#[cfg(not(feature = "exchange"))]
fn settlement(input: &str, n: u64, _key: u8, says: u8) -> (String, String, Value) {
    let (tx, from) = (keccak(format!("settlement {n}")), format!("0x{says:040x}"));
    let pushed = json!({"hash":tx,"from":from,"to":VENUE,"input":input,"type":"0x2"});
    (tx, from, pushed)
}
#[cfg(feature = "exchange")]
fn settlement(input: &str, n: u64, key: u8, says: u8) -> (String, String, Value) {
    use crate::ahead::tests::{account_of, signed};
    let of = |key: u8| k256::ecdsa::SigningKey::from_slice(&[key; 32]).unwrap();
    let from = account_of(&of(says));
    let pushed = signed(&of(key), 56, n, input, &from);
    (pushed["hash"].as_str().unwrap().to_owned(), from, pushed)
}
impl Scene {
    /// The call of a settlement in which the first account of the list buys 50 shares of
    /// "up" for 26 from MAKER, or from itself if `sells` as well.
    fn input(&self, sells: bool) -> String {
        let m = &self.market;
        let token = |dir: Direction| {
            let of = m.tokens.iter().find(|(_, d)| **d == dir);
            of.unwrap().0.parse::<U256>().unwrap()
        };
        let made = |who: &str, buy: bool, give: &str, want: &str| Made {
            who: who.into(),
            token: token(Direction::U),
            buy,
            give: amount(give),
            want: amount(want),
        };
        let maker = if sells { self.owner.as_str() } else { MAKER };
        call(
            &made(&self.owner, true, "52", "100"),
            "26",
            "50",
            &[(made(maker, false, "100", "52"), "50")],
        )
    }
    /// The log of that buy in the transaction `tx`.
    fn log_of(&self, tx: &str, index: u64) -> Value {
        let m = &self.market;
        let up = m.tokens.iter().find(|(_, d)| **d == Direction::U).unwrap();
        let up = up.0.parse::<U256>().unwrap();
        json!({"blockNumber":"0xb","logIndex":format!("0x{index:x}"),"address":m.exchange,
            "blockHash":keccak("11"),"blockTimestamp":format!("0x{:x}",now()/1000),
            "transactionHash":tx,
            "topics":[*FILLED,keccak("order"),topic_address(&self.owner),topic_address(&m.exchange)],
            "data":format!("0x{:064x}{:064x}{:064x}{:064x}{:064x}",
                0,up,amount("26").0,amount("50").0,0)})
    }
    /// A tenth of what the account holds is bought, each of its buys at once, and what
    /// the ledger has of the account is up to date.
    fn follows_by_share(&self, buys_ahead: bool) -> Result<()> {
        let mut risk = Risk::load(&self.c, &self.net.cfg)?;
        risk.sizing_mode = crate::risk::SizingMode::TargetNetPosition;
        risk.ratio = amount("0.1");
        risk.instant_follow = true;
        risk.net_continuous_add = true;
        risk.ahead_watch = true;
        risk.ahead_buys = buys_ahead;
        db::put(&self.c, "risk", &risk)?;
        for key in [
            format!("verified:77:{}", self.owner),
            "cursor:marketId:77".to_owned(),
        ] {
            db::put(&self.c, &key, &now())?;
        }
        db::put(&self.c, "health:BSC RPC", &true)
    }
    /// The orders made for pushed buys: the transaction, and the shares that it left us
    /// with once its fee was taken from them.
    fn early(&self) -> Result<Vec<(String, Amount)>> {
        let mut q = self.c.prepare(
            "SELECT d.id,i.data FROM decisions d JOIN intents i ON i.hash=d.intent
             WHERE d.id LIKE 'ahead:%' ORDER BY d.rowid",
        )?;
        let rows = q.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?;
        rows.map(|row| {
            let (id, data) = row?;
            let made: crate::orders::Intent = serde_json::from_str(&data)?;
            let tx = id.split(':').nth(1).unwrap_or_default().to_owned();
            let filled = made.filled;
            Ok((tx, filled.qty.saturating_sub(filled.fee_asset)))
        })
        .collect()
    }
    fn buys(&self) -> Result<ahead::Buys> {
        ahead::buys(&self.c, crate::units::beijing_day(now()))
    }
    fn waiting(&self) -> Result<Vec<String>> {
        let kept = db::get::<BTreeMap<String, i64>>(&self.c, "ahead:waiting")?;
        Ok(kept.unwrap_or_default().into_keys().collect())
    }
}

/// With the buying turned on, a followed account's pushed buy is bought with at once: if
/// it comes from where settlements were seen to come before, and only then. Whether its
/// transaction settles is looked up from then on. With the buying off, the same pushes
/// are only written up. So are they, and counted, while the ledger's record of the account
/// is behind: the order would be sized on a holding that is not the account's.
#[tokio::test]
async fn a_pushed_buy_is_bought_with_only_when_told_to_and_from_a_known_sender() -> Result<()> {
    for (on, behind) in [(false, false), (true, true), (true, false)] {
        let mut scene = scene_with(15_000).await?;
        scene.follows_by_share(on)?;
        if behind {
            let checked = format!("verified:77:{}", scene.owner);
            scene.c.execute("DELETE FROM kv WHERE key=?", [checked])?;
        }
        let input = scene.input(false);
        let (first, _, first_push) = settlement(&input, 1, 7, 7);
        let (second, _, second_push) = settlement(&input, 2, 7, 7);
        // The first settlement bears out where the venue's come from. Nothing had: its
        // buy is not bought with. The second comes the same way, once the logs of the
        // first have had their time to come, and no block holds it.
        let (_, a) = scene.node(
            Pending::Whole,
            vec![
                (0, told(PUSHES, first_push)),
                (100, told(LOGS, scene.log_of(&first, 4))),
                (BORNE_OUT, told(PUSHES, second_push.clone())),
                // Pushed once more, as a node does that hears of it again.
                (50, told(PUSHES, second_push)),
            ],
        );
        let (_, b) = scene.node(Pending::Unknown, vec![]);
        let watch = scene.watch(pace(60_000, 60_000));
        until(|| Ok(!scene.sights()?.is_empty())).await?;
        if !on || behind {
            // All three pushes have come, and an order has had its time to be made.
            until(|| Ok(scene.lines()?.first().is_some_and(|node| node.1 >= 3))).await?;
            sleep(Duration::from_millis(400)).await;
            assert_eq!(scene.early()?, []);
            let left: Vec<(&str, u64)> = match behind {
                true => vec![("这个账号的链上记录还没追上", 1)],
                false => vec![],
            };
            let left = left.into_iter().map(|(why, n)| (why.to_owned(), n));
            assert_eq!(
                scene.buys()?,
                ahead::Buys {
                    left: left.collect(),
                    ..Default::default()
                }
            );
            assert_eq!(scene.waiting()?, Vec::<String>::new());
        } else {
            until(|| Ok(!scene.early()?.is_empty())).await?;
            until(|| Ok(scene.buys()?.made == 1)).await?;
            // A tenth of the 50 shares, at the 0.51 they are offered for.
            assert_eq!(scene.early()?, [(second.clone(), amount("5"))]);
            assert_eq!(
                scene.buys()?,
                ahead::Buys {
                    made: 1,
                    ..Default::default()
                }
            );
            assert_eq!(scene.waiting()?, std::slice::from_ref(&second));
            // The account's holding is as the chain has shown it: nothing of this buy.
            let target = format!("target:77:{}", scene.owner);
            assert_eq!(db::get::<Value>(&scene.c, &target)?, None);
            // A block comes to hold the transaction, which the bot's own feed writes
            // down. The watch looks that up and stops waiting for it.
            let fill = format!("56:{second}:9");
            db::raw(&scene.c, "chain", &fill, now(), &json!({}))?;
            until(|| Ok(scene.waiting()?.is_empty())).await?;
            assert_eq!(scene.early()?.len(), 1);
            assert_eq!(scene.buys()?.unsettled, 0);
            assert!(Risk::load(&scene.c, &scene.net.cfg)?.ahead_buys);
        }
        for task in [a, b, watch] {
            task.abort();
        }
    }
    Ok(())
}

/// The buying can be turned on while the watch runs. The pushed buys that come after that
/// are bought with: nothing has to be started anew for it.
#[tokio::test]
async fn buying_that_is_turned_on_while_the_watch_runs_is_taken_up() -> Result<()> {
    let mut scene = scene_with(15_000).await?;
    scene.follows_by_share(false)?;
    let input = scene.input(false);
    let (first, _, first_push) = settlement(&input, 1, 7, 7);
    let (second, _, second_push) = settlement(&input, 2, 7, 7);
    let (_, a) = scene.node(
        Pending::Whole,
        vec![
            (0, told(PUSHES, first_push)),
            (100, told(LOGS, scene.log_of(&first, 4))),
            (BORNE_OUT, told(PUSHES, second_push)),
        ],
    );
    let (_, b) = scene.node(Pending::Unknown, vec![]);
    let watch = scene.watch(pace(60_000, 60_000));
    // The watch runs, with the buying off, and has taken the first push. The second one
    // is still a good two seconds away.
    until(|| Ok(scene.lines()?.first().is_some_and(|node| node.1 >= 1))).await?;
    assert_eq!(scene.early()?, []);
    scene.follows_by_share(true)?;
    until(|| Ok(!scene.early()?.is_empty())).await?;
    assert_eq!(scene.early()?, [(second, amount("5"))]);
    for task in [a, b, watch] {
        task.abort();
    }
    Ok(())
}

/// What is not bought with although the buying is on, and is counted by its reason: a
/// settlement in which the account sells as well, and, where real orders are made, one
/// that names a sender of the venue's and is signed by somebody else.
#[tokio::test]
async fn a_pushed_buy_that_is_not_to_be_trusted_is_counted_and_not_bought_with() -> Result<()> {
    let mut scene = scene_with(15_000).await?;
    scene.follows_by_share(true)?;
    let (input, both) = (scene.input(false), scene.input(true));
    let (first, _, first_push) = settlement(&input, 1, 7, 7);
    let (_, _, wash) = settlement(&both, 2, 7, 7);
    // Signed by the key 9 and said to be from the key 7, whose settlements were seen.
    let (forged, _, forged_push) = settlement(&input, 3, 9, 7);
    let (_, a) = scene.node(
        Pending::Whole,
        vec![
            (0, told(PUSHES, first_push)),
            (100, told(LOGS, scene.log_of(&first, 4))),
            (BORNE_OUT, told(PUSHES, wash)),
            (50, told(PUSHES, forged_push)),
        ],
    );
    let (_, b) = scene.node(Pending::Unknown, vec![]);
    let watch = scene.watch(pace(60_000, 60_000));
    let sells = "同一笔交易里对方也在卖";
    until(|| Ok(scene.buys()?.left.contains_key(sells))).await?;
    sleep(Duration::from_millis(500)).await;
    let buys = scene.buys()?;
    assert_eq!(buys.left.get(sells), Some(&1), "{buys:?}");
    // The simulated ledger risks nothing and takes the node's word for the sender.
    let forgery = buys.left.get("交易的签名和发送地址对不上");
    if cfg!(feature = "exchange") {
        assert_eq!((forgery, buys.made), (Some(&1), 0), "{buys:?}");
        assert_eq!(scene.early()?, []);
    } else {
        assert_eq!((forgery, buys.made), (None, 1), "{buys:?}");
        assert_eq!(scene.early()?, [(forged, amount("5"))]);
    }
    for task in [a, b, watch] {
        task.abort();
    }
    Ok(())
}
