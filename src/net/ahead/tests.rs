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
    /// The contract of the market.
    exchange: String,
    tx: String,
    /// The settlement as a node pushes it, and the log of the account's fill.
    pushed: Value,
    log: Value,
}
async fn scene() -> Result<Scene> {
    let (cfg, w) = settings()?;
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
    let net = Arc::new(Network::new(&path, cfg, w, clients, vec![m])?);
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
