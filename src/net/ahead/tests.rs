//! The watch against local nodes. Every endpoint is bound to an ephemeral port on
//! 127.0.0.1, and every contract, sender, key and amount is made up.
use super::*;
use crate::{
    ahead::{
        Known, Met, Sight,
        tests::{Made, SELECTOR, call, fill_log, receipt},
    },
    net::tests::{Mock, amount, local_ws, market, rpc, settings, upgrade},
    protocol::{Book, Direction, Log, keccak},
};
use ethnum::U256;
use futures_util::{SinkExt, future::try_join_all};
use tokio::{net::TcpListener, task::JoinHandle, time::timeout};
use yawc::Frame;

const VENUE: &str = "0x00000000000000000000000000000000005e771e";
const MAKER: &str = "0x0000000000000000000000000000000000000b0b";
const PUSHES: &str = "0xpushes";
const LOGS: &str = "0xlogs";
/// The made-up keys of a sender of the venue's, and of somebody who has nothing to do with
/// it.
const VENUES: u8 = 7;
const STRANGE: u8 = 9;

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
fn told(subscription: &str, result: &Value) -> Value {
    json!({"jsonrpc":"2.0","method":"eth_subscription",
        "params":{"subscription":subscription,"result":result}})
}

/// A settlement: the hash it goes by, who sent it, its call, and how a node pushes it.
#[derive(Clone)]
struct Settlement {
    tx: String,
    from: String,
    input: String,
    pushed: Value,
}
/// The transaction number `nonce` of the made-up key `key`, with the call `input`. The
/// simulated ledger takes a node's word for who sent it. Where real orders are made the
/// signature is looked at, so there it is signed.
#[cfg(not(feature = "exchange"))]
fn settlement(input: &str, nonce: u64, key: u8) -> Settlement {
    let (tx, from) = (keccak(format!("{nonce} of {key}: {input}")), sender(key));
    let pushed = json!({"hash":tx,"from":from,"to":VENUE,"input":input,"type":"0x2",
        "nonce":format!("0x{nonce:x}")});
    let input = input.to_owned();
    Settlement {
        tx,
        from,
        input,
        pushed,
    }
}
#[cfg(not(feature = "exchange"))]
fn sender(key: u8) -> String {
    format!("0x{key:040x}")
}
#[cfg(feature = "exchange")]
fn settlement(input: &str, nonce: u64, key: u8) -> Settlement {
    let from = sender(key);
    let pushed = crate::ahead::tests::signed(&secret(key), 56, nonce, input, &from);
    Settlement {
        tx: pushed["hash"].as_str().unwrap().to_owned(),
        from,
        input: input.to_owned(),
        pushed,
    }
}
#[cfg(feature = "exchange")]
fn secret(key: u8) -> k256::ecdsa::SigningKey {
    k256::ecdsa::SigningKey::from_slice(&[key; 32]).unwrap()
}
#[cfg(feature = "exchange")]
fn sender(key: u8) -> String {
    crate::ahead::tests::account_of(&secret(key))
}

/// A network with one market, a book, and two local nodes for the watch. What it works with
/// otherwise are a node of `BSC_WSS`, which counts who comes, and one of `BSC_RPC`, which
/// has the receipts that a test gives it. What was started for it ends with it.
struct Scene {
    net: Arc<Network>,
    c: Connection,
    _dir: tempfile::TempDir,
    listeners: Vec<TcpListener>,
    usual: Arc<Seen>,
    receipts: Arc<Mutex<BTreeMap<String, Value>>>,
    /// The transactions whose receipts were asked for.
    asked: Arc<Mutex<Vec<String>>>,
    _rpc: Mock,
    tasks: Vec<JoinHandle<()>>,
    /// The first account of the list.
    owner: String,
    market: Market,
}
impl Drop for Scene {
    fn drop(&mut self) {
        self.tasks.iter().for_each(JoinHandle::abort);
    }
}
async fn scene() -> Result<Scene> {
    scene_with(0, 2).await
}
/// The same, with a book that counts as fresh for `book_age` ms if that is not zero, and
/// `nodes` nodes for the watch.
async fn scene_with(book_age: i64, nodes: usize) -> Result<Scene> {
    let (mut cfg, w) = settings()?;
    if book_age > 0 {
        cfg.book_age = book_age;
    }
    let m = market()?;
    let receipts = Arc::new(Mutex::new(BTreeMap::<String, Value>::new()));
    let asked = Arc::new(Mutex::new(vec![]));
    let (has, asks) = (receipts.clone(), asked.clone());
    let node = Mock::start(move |_, ask| match ask["method"].as_str() {
        Some("eth_chainId") => rpc(json!("0x38")),
        Some("eth_getTransactionReceipt") => {
            let tx = ask["params"][0].as_str().unwrap_or_default().to_owned();
            let receipt = has.lock().unwrap().get(&tx).cloned();
            asks.lock().unwrap().push(tx);
            rpc(receipt.unwrap_or_default())
        }
        _ => (400, json!({})),
    })
    .await?;
    let (listener, url) = local_ws().await?;
    let mut clients = ReadClients::local_nodes(vec![node.url.clone()], vec![url])?;
    let usual = Arc::new(Seen::default());
    let served = serve(listener, Pending::Whole, vec![], usual.clone());
    let served = tokio::spawn(async move { drop(served.await) });
    let (mut listeners, mut urls) = (vec![], vec![]);
    for _ in 0..nodes {
        let (listener, url) = local_ws().await?;
        listeners.push(listener);
        urls.push(url);
    }
    clients.ahead_ws = urls.into();
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("ahead.sqlite");
    let owner = w.accounts[0].address.clone();
    let net = Arc::new(Network::new(&path, cfg, w, clients, vec![m.clone()])?);
    {
        let mut cache = net.cache.write().await;
        cache.recorded_since = m.start - 1;
        let book = Book {
            time: now(),
            bids: vec![(amount("0.49"), amount("20"))],
            asks: vec![(amount("0.51"), amount("20")), (amount("0.6"), amount("9"))],
        };
        cache.book("77", book);
    }
    Ok(Scene {
        c: db::open(&path)?,
        net,
        _dir: dir,
        listeners,
        usual,
        receipts,
        asked,
        _rpc: node,
        tasks: vec![served],
        owner,
        market: m,
    })
}
impl Scene {
    fn switch(&self, on: bool) -> Result<()> {
        let mut risk = Risk::load(&self.c, &self.net.cfg)?;
        risk.ahead_watch = on;
        db::put(&self.c, "risk", &risk)
    }
    /// Starts a node on the next free listener.
    fn node(&mut self, pending: Pending, script: Vec<(u64, Value)>) -> Arc<Seen> {
        let seen = Arc::new(Seen::default());
        let listener = self.listeners.remove(0);
        let served = serve(listener, pending, script, seen.clone());
        self.tasks
            .push(tokio::spawn(async move { drop(served.await) }));
        seen
    }
    /// Starts the watch. It is stopped with the handle, as by a restart of the program.
    fn watch(&mut self, pace: Pace) -> tokio::task::AbortHandle {
        let net = self.net.clone();
        let watch = tokio::spawn(async move { drop(net.ahead_with(&pace).await) });
        let handle = watch.abort_handle();
        self.tasks.push(watch);
        handle
    }
    fn made(&self, who: &str, dir: Direction, buy: bool, give: &str, want: &str) -> Made {
        let token = self.market.tokens.iter().find(|(_, d)| **d == dir).unwrap();
        Made {
            who: who.into(),
            token: token.0.parse::<U256>().unwrap(),
            buy,
            give: amount(give),
            want: amount(want),
        }
    }
    /// The call of a settlement in which the account buys `qty` shares of "up" for `cash`
    /// from MAKER.
    fn buys(&self, qty: &str, cash: &str) -> String {
        call(
            &self.made(&self.owner, Direction::U, true, cash, qty),
            cash,
            qty,
            &[(self.made(MAKER, Direction::U, false, qty, cash), qty)],
        )
    }
    /// And in which it sells them to MAKER.
    fn sells(&self, qty: &str, cash: &str) -> String {
        call(
            &self.made(&self.owner, Direction::U, false, qty, cash),
            qty,
            cash,
            &[(self.made(MAKER, Direction::U, true, cash, qty), cash)],
        )
    }
    /// And in which it buys 50 shares for 26 from an offer of its own.
    fn washes(&self) -> String {
        call(
            &self.made(&self.owner, Direction::U, true, "26", "50"),
            "26",
            "50",
            &[(
                self.made(&self.owner, Direction::U, false, "50", "26"),
                "50",
            )],
        )
    }
    /// And in which it buys 50 shares of each side: out of 50 U, 50 pairs are made.
    fn pairs(&self) -> String {
        call(
            &self.made(&self.owner, Direction::U, true, "26", "50"),
            "26",
            "50",
            &[(self.made(&self.owner, Direction::D, true, "24", "50"), "24")],
        )
    }
    /// The log of what the taker of `of` got, which is the account wherever it buys.
    fn log_of(&self, of: &Settlement) -> Value {
        let legs = ahead::legs(&of.input).unwrap();
        fill_log(&self.market.exchange, &of.tx, 4, &legs[0], &keccak("order"))
    }
    /// The node of `BSC_RPC` has the block that holds `of`, from now on.
    fn mined(&self, of: &Settlement) {
        let receipt = receipt(&of.tx, &of.from, &self.market.exchange, &of.input);
        self.receipts.lock().unwrap().insert(of.tx.clone(), receipt);
    }
    fn asked(&self) -> Vec<String> {
        self.asked.lock().unwrap().clone()
    }
    /// Settlements of the venue's sender were seen before: along the route that all of
    /// these take, with fills of `exchange`. The last of them had the number `nonce`.
    fn knows(&self, exchange: &str, nonce: Option<u64>) -> Result<()> {
        let met = |with: String, nonce| Met {
            times: 1,
            last: now(),
            with: [with].into(),
            nonce,
        };
        let known = Known {
            routes: [(route(), met(exchange.to_ascii_lowercase(), None))].into(),
            senders: [(sender(VENUES), met(route(), nonce))].into(),
        };
        db::put(&self.c, "ahead:known", &known)
    }
    /// What is known of senders and routes as the ledger has it.
    fn known(&self) -> Result<Known> {
        Known::load(&self.c)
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
    /// How many transactions the nodes have pushed, as far as that is written up.
    fn pushes(&self) -> Result<u64> {
        Ok(self.lines()?.iter().map(|line| line.1).sum())
    }
    fn tally(&self) -> Result<ahead::Tally> {
        let day = crate::units::beijing_day(now());
        let days = db::get::<BTreeMap<i64, ahead::Tally>>(&self.c, "ahead:tally")?;
        Ok(days
            .and_then(|days| days.get(&day).copied())
            .unwrap_or_default())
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
    /// The bot's own feed has the fill of `of`, as from its block.
    fn fed(&self, of: &Settlement) -> Result<()> {
        let fill = format!("56:{}:9", of.tx);
        db::raw(&self.c, "chain", &fill, now(), &json!({}))?;
        Ok(())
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
    fn bought(&self) -> Result<ahead::Buys> {
        ahead::buys(&self.c, crate::units::beijing_day(now()))
    }
    /// Why no order was made for pushed buys, and how often.
    fn left(&self) -> Result<Vec<(String, u64)>> {
        Ok(self.bought()?.left.into_iter().collect())
    }
    fn waiting(&self) -> Result<Vec<String>> {
        let kept = db::get::<BTreeMap<String, i64>>(&self.c, "ahead:waiting")?;
        Ok(kept.unwrap_or_default().into_keys().collect())
    }
}
/// The contract and the function that every settlement here calls.
fn route() -> String {
    format!("{VENUE}:0x{SELECTOR}")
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
/// Long enough for an order to be made and for what was done to be written up.
async fn settle() {
    sleep(Duration::from_millis(400)).await;
}

#[tokio::test]
async fn a_settlement_that_two_nodes_tell_of_makes_one_record() -> Result<()> {
    let mut scene = scene().await?;
    scene.switch(true)?;
    // 30 shares from an offer at 0.5, and 20 from somebody who buys the other outcome.
    let owner = scene.owner.clone();
    let input = call(
        &scene.made(&owner, Direction::U, true, "52", "100"),
        "26",
        "50",
        &[
            (scene.made(MAKER, Direction::U, false, "60", "30"), "30"),
            (scene.made(VENUE, Direction::D, true, "45", "100"), "9"),
        ],
    );
    let of = settlement(&input, 1, VENUES);
    scene.mined(&of);
    // The first node pushes the transaction, and its log 150 ms later. The second does
    // not know the subscription, and sends the same log.
    let log = scene.log_of(&of);
    let first = scene.node(
        Pending::Whole,
        vec![(0, told(PUSHES, &of.pushed)), (150, told(LOGS, &log))],
    );
    let second = scene.node(Pending::Unknown, vec![(200, told(LOGS, &log))]);
    scene.watch(pace(60_000, 60_000));
    until(|| Ok(!scene.sights()?.is_empty())).await?;
    let sights = scene.sights()?;
    assert_eq!(sights.len(), 1);
    let s = &sights[0];
    assert_eq!(
        (s.tx.as_str(), s.wallet.as_str(), s.market.as_str()),
        (of.tx.as_str(), scene.owner.as_str(), "77")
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
    // The logs bore out the contract and the sender, which nothing had named, and the
    // node that the bot works with was asked once whether it has the same.
    until(|| Ok(!scene.known()?.senders.is_empty())).await?;
    let known = scene.known()?;
    let with = |met: &Met| met.with.iter().cloned().collect::<Vec<_>>();
    let all = |met: &BTreeMap<String, Met>| {
        let all = met.iter().map(|(key, met)| (key.clone(), with(met)));
        all.collect::<Vec<_>>()
    };
    assert_eq!(
        all(&known.routes),
        [(route(), vec![scene.market.exchange.to_ascii_lowercase()])]
    );
    assert_eq!(all(&known.senders), [(of.from.clone(), vec![route()])]);
    assert_eq!(scene.asked(), std::slice::from_ref(&of.tx));
    until(|| Ok(scene.pushes()? == 1)).await?;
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
    settle().await;
    assert_eq!((first.connections(), second.connections()), (1, 1));
    Ok(())
}

/// The watch takes in every pending transaction of the chain and every fill of the venue,
/// which a node that bills each message would charge a month's allowance for within days.
/// So it is only ever put to the nodes that are there for it. The node of `BSC_WSS` does
/// not hear from it, neither beside those nor in their place, and without them nothing is
/// connected at all: also where an older version had left the switches on.
#[tokio::test]
async fn the_watch_never_turns_to_the_nodes_that_the_bot_works_with() -> Result<()> {
    let mut with = scene_with(15_000, 2).await?;
    with.follows_by_share(true)?;
    let (first, second) = (
        with.node(Pending::Whole, vec![]),
        with.node(Pending::Whole, vec![]),
    );
    with.watch(pace(150, 300));
    // Long enough for each to be asked again, and for the watch to have been turned off
    // and on.
    until(|| Ok(first.connections() >= 2 && second.connections() >= 2)).await?;
    with.switch(false)?;
    with.follows_by_share(false)?;
    settle().await;
    with.follows_by_share(true)?;
    until(|| Ok(first.connections() >= 4 && second.connections() >= 4)).await?;
    for node in [&first, &second] {
        let asked = node.asked("eth_subscribe");
        assert!(asked.contains(&json!(["newPendingTransactions", true])));
    }
    assert_eq!(with.usual.connections(), 0);

    let mut without = scene_with(15_000, 0).await?;
    without.follows_by_share(true)?;
    without.watch(pace(150, 300));
    until(|| Ok(db::get::<ahead::State>(&without.c, ahead::STATE)?.is_some())).await?;
    settle().await;
    assert_eq!(without.usual.connections(), 0);
    assert_eq!(without.lines()?, []);
    // The switches stay as they were left, and the page says that nothing runs.
    assert!(Risk::watches_ahead(&without.c)? && Risk::buys_ahead(&without.c)?);
    let page = ahead::page(&without.c, true, &Default::default(), "", now())?;
    assert!(page.contains("【开关】开，但没有配置 AHEAD_WSS"), "{page}");
    Ok(())
}

#[tokio::test]
async fn a_node_that_pushes_no_whole_transactions_is_kept_for_its_logs_and_asked_again()
-> Result<()> {
    let mut scene = scene().await?;
    // The first node pushes only the hashes of transactions. The second takes the
    // subscription and pushes nothing.
    let hash = told(PUSHES, &json!(keccak("a settlement")));
    let first = scene.node(Pending::Whole, vec![(0, hash.clone()), (30, hash)]);
    let second = scene.node(Pending::Whole, vec![]);
    scene.watch(pace(150, 700));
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
    Ok(())
}

#[tokio::test]
async fn a_node_that_gives_no_fill_logs_is_of_no_use_and_tried_again_later() -> Result<()> {
    let mut scene = scene().await?;
    scene.switch(true)?;
    let of = settlement(&scene.buys("50", "26"), 1, VENUES);
    let first = scene.node(Pending::NoLogs, vec![]);
    let second = scene.node(Pending::Whole, vec![(0, told(PUSHES, &of.pushed))]);
    scene.watch(pace(60_000, 60_000));
    let failed = |lines: Vec<(String, u64)>| {
        lines.len() == 2
            && lines[0].0 == "连接失败：订阅被拒绝"
            && lines[1] == (PUSHING.to_owned(), 1)
    };
    until(|| Ok(failed(scene.lines()?))).await?;
    // The other node goes on all the while, and the first is tried again.
    until(|| Ok(first.connections() >= 2)).await?;
    assert_eq!((second.connections(), second.gone()), (1, 0));
    Ok(())
}

#[tokio::test]
async fn a_node_of_another_chain_is_not_listened_to() -> Result<()> {
    let mut scene = scene().await?;
    scene.switch(true)?;
    // It would push the settlement and send its log.
    let of = settlement(&scene.buys("50", "26"), 1, VENUES);
    let log = scene.log_of(&of);
    let first = scene.node(
        Pending::Foreign,
        vec![(0, told(PUSHES, &of.pushed)), (30, told(LOGS, &log))],
    );
    let second = scene.node(Pending::Whole, vec![]);
    scene.watch(pace(60_000, 60_000));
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
    Ok(())
}

/// A settlement that is pushed and gets no log in time did not settle, as far as a node
/// can tell that was heard all the while. A log that the chain took back is no log, and
/// what another contract says of a fill is not said of the tracked market.
#[tokio::test]
async fn a_settlement_without_a_log_in_time_counts_as_not_settled() -> Result<()> {
    let mut scene = scene().await?;
    scene.switch(true)?;
    scene.knows(&scene.market.exchange, None)?;
    let input = scene.buys("50", "26");
    let (never, other) = (settlement(&input, 1, VENUES), settlement(&input, 2, VENUES));
    let mut taken_back = scene.log_of(&never);
    taken_back["removed"] = json!(true);
    // The same fill in another transaction, which only another contract tells of.
    let mut elsewhere = scene.log_of(&other);
    let foreign = EXCHANGES
        .iter()
        .find(|e| !e.eq_ignore_ascii_case(&scene.market.exchange));
    elsewhere["address"] = json!(foreign.unwrap());
    scene.node(
        Pending::Whole,
        vec![
            (0, told(PUSHES, &never.pushed)),
            (20, told(LOGS, &taken_back)),
            (20, told(PUSHES, &other.pushed)),
            (20, told(LOGS, &elsewhere)),
        ],
    );
    scene.node(Pending::Unknown, vec![]);
    scene.watch(pace(60_000, 60_000));
    until(|| Ok(scene.sights()?.len() == 2)).await?;
    let sights = scene.sights()?;
    let of = |tx: &str| sights.iter().find(|s| s.tx == tx).unwrap();
    let (never, elsewhere) = (of(&never.tx), of(&other.tx));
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
    Ok(())
}

/// After the first log of a settlement, its other logs are given `ahead::SETTLE_MS` to
/// come. Then it is compared with its call, the node that the bot works with is asked for
/// its receipt, and it bears out where it came from.
const BORNE_OUT: u64 = ahead::SETTLE_MS as u64 + 500;

/// With the buying turned on, a followed account's pushed buy is bought with at once: if
/// it comes from where settlements were seen to come before, and only then. Whether its
/// transaction settles is looked up from then on. With the buying off, the same pushes
/// are only written up. So are they, and counted, while the ledger's record of the account
/// is behind: the order would be sized on a holding that is not the account's.
#[tokio::test]
async fn a_pushed_buy_is_bought_with_only_when_told_to_and_from_a_known_sender() -> Result<()> {
    for (on, behind) in [(false, false), (true, true), (true, false)] {
        let mut scene = scene_with(15_000, 2).await?;
        scene.follows_by_share(on)?;
        if behind {
            let checked = format!("verified:77:{}", scene.owner);
            scene.c.execute("DELETE FROM kv WHERE key=?", [checked])?;
        }
        let input = scene.buys("50", "26");
        let (first, second) = (settlement(&input, 1, VENUES), settlement(&input, 2, VENUES));
        // The first settlement bears out where the venue's come from. Nothing had: its
        // buy is not bought with. The second comes the same way, once the logs of the
        // first have had their time to come, and no block holds it.
        scene.mined(&first);
        let log = scene.log_of(&first);
        scene.node(
            Pending::Whole,
            vec![
                (0, told(PUSHES, &first.pushed)),
                (100, told(LOGS, &log)),
                (BORNE_OUT, told(PUSHES, &second.pushed)),
                // Pushed once more, as a node does that hears of it again.
                (50, told(PUSHES, &second.pushed)),
            ],
        );
        scene.node(Pending::Unknown, vec![]);
        scene.watch(pace(60_000, 60_000));
        until(|| Ok(!scene.sights()?.is_empty())).await?;
        if !on || behind {
            // All three pushes have come, and an order has had its time to be made.
            until(|| Ok(scene.pushes()? >= 3)).await?;
            settle().await;
            assert_eq!(scene.early()?, []);
            let left: Vec<(&str, u64)> = match behind {
                true => vec![("这个账号的链上记录还没追上", 1)],
                false => vec![],
            };
            let left = left.into_iter().map(|(why, n)| (why.to_owned(), n));
            assert_eq!(
                scene.bought()?,
                ahead::Buys {
                    left: left.collect(),
                    ..Default::default()
                }
            );
            assert_eq!(scene.waiting()?, Vec::<String>::new());
        } else {
            until(|| Ok(!scene.early()?.is_empty())).await?;
            until(|| Ok(scene.bought()?.made == 1)).await?;
            // A tenth of the 50 shares, at the 0.51 they are offered for.
            assert_eq!(scene.early()?, [(second.tx.clone(), amount("5"))]);
            assert_eq!(
                scene.bought()?,
                ahead::Buys {
                    made: 1,
                    ..Default::default()
                }
            );
            assert_eq!(scene.waiting()?, std::slice::from_ref(&second.tx));
            // How long each step took is kept under the same name as the decision: when
            // the node pushed it, when it had been read, and when the decision began.
            let (id, pushed, read, began, decided) = scene.c.query_row(
                "SELECT t.id,t.block_ms,t.header_ms,t.flush_ms,d.decided_ms
                 FROM timings t JOIN decisions d ON d.id=t.id WHERE t.id LIKE 'ahead:%'",
                [],
                |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, i64>(1)?,
                        r.get::<_, i64>(2)?,
                        r.get::<_, i64>(3)?,
                        r.get::<_, i64>(4)?,
                    ))
                },
            )?;
            assert_eq!(id, format!("ahead:{}:{}:U", second.tx, scene.owner));
            assert!(
                pushed <= read && read <= began && began <= decided && decided - pushed < 5_000,
                "{pushed} {read} {began} {decided}"
            );
            // The account's holding is as the chain has shown it: nothing of this buy.
            let target = format!("target:77:{}", scene.owner);
            assert_eq!(db::get::<Value>(&scene.c, &target)?, None);
            // A block comes to hold the transaction, which the bot's own feed writes
            // down. The watch looks that up and stops waiting for it.
            scene.fed(&second)?;
            until(|| Ok(scene.waiting()?.is_empty())).await?;
            assert_eq!(scene.early()?.len(), 1);
            assert_eq!(scene.bought()?.unsettled, 0);
            assert!(Risk::load(&scene.c, &scene.net.cfg)?.ahead_buys);
        }
    }
    Ok(())
}

/// The buying can be turned on while the watch runs. The pushed buys that come after that
/// are bought with: nothing has to be started anew for it.
#[tokio::test]
async fn buying_that_is_turned_on_while_the_watch_runs_is_taken_up() -> Result<()> {
    let mut scene = scene_with(15_000, 1).await?;
    scene.knows(&scene.market.exchange, None)?;
    scene.follows_by_share(false)?;
    let input = scene.buys("50", "26");
    let (first, second) = (settlement(&input, 1, VENUES), settlement(&input, 2, VENUES));
    scene.node(
        Pending::Whole,
        vec![
            (0, told(PUSHES, &first.pushed)),
            (1_500, told(PUSHES, &second.pushed)),
        ],
    );
    scene.watch(pace(60_000, 60_000));
    // The watch runs, with the buying off, and has taken the first push. The second one
    // is still a good second away.
    until(|| Ok(scene.pushes()? == 1)).await?;
    assert_eq!(scene.early()?, []);
    scene.follows_by_share(true)?;
    until(|| Ok(!scene.early()?.is_empty())).await?;
    assert_eq!(scene.early()?, [(second.tx, amount("5"))]);
    Ok(())
}

/// How a buy that one node pushes is out of the ordinary, in the test below.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Odd {
    Nothing,
    /// The account sells to itself in the same settlement.
    Wash,
    /// It buys both sides in the same settlement.
    Pairs,
    /// Settlements along this route were only seen to fill orders of another exchange.
    Elsewhere,
    /// The bot's record of the chain begins after the market did.
    Unrecorded,
    /// One of the orders has run out, or is just about to.
    RunOut,
    RunsOut,
    /// The transaction has the number of one that has settled before.
    Used,
    /// A sale of the account's was pushed just before.
    Sold,
    /// The same, by somebody whom nothing has borne out.
    SoldByAStranger,
    /// Nobody has seen its sender settle anything.
    Stranger,
    /// Somebody else's transaction, which the node says is of the venue's sender.
    Forged,
}

/// What is not bought with although the buying is on and the venue's sender has sent it.
/// Each is counted by its reason, where it is a followed account's buy at all. The plain
/// buy among them is bought with, so that it is the one thing which keeps each from it.
#[tokio::test]
async fn a_pushed_buy_that_is_not_to_be_trusted_is_counted_and_not_bought_with() -> Result<()> {
    let sold = "对方刚推送过这一边的卖出";
    let run_out = "里面有订单已经过期，或马上过期";
    let mut cases = vec![
        (Odd::Nothing, None),
        (Odd::Wash, Some(("同一笔交易里对方也在卖", 1))),
        (Odd::Pairs, Some(("同一笔交易里对方涨跌都买", 2))),
        (Odd::Elsewhere, Some(("结算合约和这一场的交易所对不上", 1))),
        (Odd::Unrecorded, Some(("这一场开始时还没有链上记录", 1))),
        (Odd::RunOut, Some((run_out, 1))),
        (Odd::RunsOut, Some((run_out, 1))),
        (Odd::Used, None),
        (Odd::Sold, Some((sold, 1))),
        (Odd::SoldByAStranger, None),
        (Odd::Stranger, None),
    ];
    // The simulated ledger risks nothing and takes the node's word for the sender.
    if cfg!(feature = "exchange") {
        cases.push((Odd::Forged, None));
    }
    let run = cases.into_iter().map(|(odd, why)| async move {
        let mut scene = scene_with(15_000, 1).await?;
        scene.follows_by_share(true)?;
        let foreign = EXCHANGES
            .iter()
            .find(|x| !x.eq_ignore_ascii_case(&scene.market.exchange));
        let exchange = match odd {
            Odd::Elsewhere => foreign.unwrap().to_string(),
            _ => scene.market.exchange.clone(),
        };
        scene.knows(&exchange, (odd == Odd::Used).then_some(5))?;
        if odd == Odd::Unrecorded {
            scene.net.cache.write().await.recorded_since = scene.market.start;
        }
        let input = match odd {
            Odd::Wash => scene.washes(),
            Odd::Pairs => scene.pairs(),
            Odd::RunOut => run_out_at(&scene.buys("50", "26"), now() / 1000 - 1),
            // Less than a second is left: no block that could hold it comes in time.
            Odd::RunsOut => run_out_at(&scene.buys("50", "26"), now() / 1000 + 1),
            _ => run_out_at(&scene.buys("50", "26"), now() / 1000 + 60),
        };
        let key = match odd {
            Odd::Stranger | Odd::Forged => STRANGE,
            _ => VENUES,
        };
        let mut of = settlement(&input, 5, key);
        if odd == Odd::Forged {
            of.pushed["from"] = json!(sender(VENUES));
        }
        let mut script = vec![(100, told(PUSHES, &of.pushed))];
        if matches!(odd, Odd::Sold | Odd::SoldByAStranger) {
            let by = match odd {
                Odd::Sold => VENUES,
                _ => STRANGE,
            };
            let sale = settlement(&scene.sells("30", "15"), 4, by);
            script.insert(0, (0, told(PUSHES, &sale.pushed)));
        }
        let pushes = script.len() as u64;
        scene.node(Pending::Whole, script);
        scene.watch(pace(60_000, 60_000));
        until(|| Ok(scene.pushes()? == pushes)).await?;
        settle().await;
        let (early, left, tally) = (scene.early()?, scene.left()?, scene.tally()?);
        let why: Vec<_> = why
            .map(|(why, n)| (why.to_owned(), n))
            .into_iter()
            .collect();
        assert_eq!(left, why, "{odd:?}");
        let made = matches!(odd, Odd::Nothing | Odd::SoldByAStranger);
        let bought = made.then(|| (of.tx.clone(), amount("5")));
        assert_eq!(early, Vec::from_iter(bought), "{odd:?}");
        assert_eq!(
            (tally.stale, tally.forged),
            (u64::from(odd == Odd::Used), u64::from(odd == Odd::Forged)),
            "{odd:?}"
        );
        anyhow::Ok(())
    });
    try_join_all(run).await?;
    Ok(())
}
/// `input` with the order that takes the others running out at `at`, in seconds: its
/// eighth word, behind the call's five.
fn run_out_at(input: &str, at: i64) -> String {
    let from = 10 + 12 * 64;
    format!("{}{at:064x}{}", &input[..from], &input[from + 64..])
}

/// A sale that is pushed keeps the bot from buying that side with the account for three
/// seconds. It says nothing of another side, another market or another account.
#[test]
fn a_pushed_sale_is_kept_in_mind_for_three_seconds() {
    let (up, down) = (Direction::U, Direction::D);
    let t = 1_000_000;
    let mut sales = Sales::default();
    sales.add("alice", "77", up, t);
    for (wallet, market, dir, at, sold) in [
        ("alice", "77", up, t, true),
        ("alice", "77", up, t + SOLD_MS, true),
        ("alice", "77", up, t + SOLD_MS + 1, false),
        ("alice", "77", down, t, false),
        ("alice", "78", up, t, false),
        ("bob", "77", up, t, false),
    ] {
        let lately = sales.lately(wallet, market, dir, at);
        assert_eq!(lately, sold, "{wallet} {market} {dir:?} {at}");
    }
    assert_eq!(SOLD_MS, 3_000);
    // The next one begins the time anew, and nothing that is over is kept.
    sales.add("alice", "77", up, t + 2_000);
    assert!(sales.lately("alice", "77", up, t + 5_000));
    sales.add("bob", "77", down, t + 9_000);
    assert_eq!(sales.0.len(), 1);
}

/// What the nodes push of one transaction, and when, in the test below.
struct Told {
    name: &'static str,
    /// What the first node sends, and the second, each after its pause.
    nodes: [Vec<(u64, Value)>; 2],
    orders: usize,
    forged: u64,
    left: Option<&'static str>,
}
/// Several nodes push the same transaction, and a copy that lacks something, or that was
/// changed on its way, can come first. It must not use up the transaction's one chance: the
/// whole copy of another node is bought with. And however many whole copies come, and even
/// if the program is started again in between, there is one order, and none once the chain
/// holds the transaction.
#[tokio::test]
async fn one_whole_copy_of_a_transaction_is_bought_with_once() -> Result<()> {
    let whole = |of: &Settlement| told(PUSHES, &of.pushed);
    let without = |of: &Settlement, key: &str| {
        let mut copy = of.pushed.clone();
        copy.as_object_mut().unwrap().remove(key);
        told(PUSHES, &copy)
    };
    let changed = |of: &Settlement, key: &str, to: Value| {
        let mut copy = of.pushed.clone();
        copy[key] = to;
        told(PUSHES, &copy)
    };
    let scene = scene_with(15_000, 0).await?;
    let of = settlement(&scene.buys("50", "26"), 1, VENUES);
    let gone = settlement(&run_out_at(&of.input, now() / 1000 - 1), 1, VENUES);
    let log = told(LOGS, &scene.log_of(&of));
    let mut cases = vec![
        Told {
            name: "the first copy has no number",
            nodes: [vec![(0, without(&of, "nonce"))], vec![(80, whole(&of))]],
            orders: 1,
            forged: 0,
            left: None,
        },
        Told {
            name: "the first copy has half a call",
            nodes: [
                vec![(0, changed(&of, "input", json!(of.input[..2_000])))],
                vec![(80, whole(&of))],
            ],
            orders: 1,
            forged: 0,
            left: None,
        },
        Told {
            name: "both at once",
            nodes: [vec![(0, whole(&of))], vec![(0, whole(&of))]],
            orders: 1,
            forged: 0,
            left: None,
        },
        Told {
            name: "again and again",
            nodes: [
                vec![(0, whole(&of)), (40, whole(&of)), (40, whole(&of))],
                vec![(20, whole(&of)), (40, whole(&of)), (40, whole(&of))],
            ],
            orders: 1,
            forged: 0,
            left: None,
        },
        Told {
            name: "its log was here before",
            nodes: [vec![(0, log)], vec![(80, whole(&of))]],
            orders: 0,
            forged: 0,
            left: None,
        },
        Told {
            name: "its order has run out",
            nodes: [vec![(0, whole(&gone))], vec![(80, whole(&gone))]],
            orders: 0,
            forged: 0,
            left: Some("里面有订单已经过期，或马上过期"),
        },
    ];
    // Who sent it is only worked out where real orders are made.
    if cfg!(feature = "exchange") {
        for (name, copy) in [
            ("no parity", without(&of, "yParity")),
            ("half a signature", without(&of, "s")),
            ("another sender", changed(&of, "from", json!(MAKER))),
            ("another number", changed(&of, "nonce", json!("0x63"))),
            ("another hash", changed(&of, "r", json!("0x1"))),
        ] {
            cases.push(Told {
                name,
                nodes: [vec![(0, copy)], vec![(80, whole(&of))]],
                orders: 1,
                forged: 1,
                left: None,
            });
        }
    }
    let of = &of;
    let run = cases.into_iter().map(|case| async move {
        let name = case.name;
        let mut scene = scene_with(15_000, 2).await?;
        scene.follows_by_share(true)?;
        scene.knows(&scene.market.exchange, None)?;
        // A copy that is read as no transaction of the venue's is still a push.
        let pushes = case.nodes.iter().flatten();
        let pushes = pushes.filter(|(_, v)| v["params"]["subscription"] == PUSHES);
        let pushes = pushes.count() as u64;
        for script in case.nodes {
            scene.node(Pending::Whole, script);
        }
        scene.watch(pace(60_000, 60_000));
        until(|| Ok(scene.pushes()? == pushes)).await?;
        settle().await;
        let early = scene.early()?;
        assert_eq!(early.len(), case.orders, "{name}: {early:?}");
        assert!(early.iter().all(|(tx, _)| *tx == of.tx), "{name}");
        assert_eq!(scene.tally()?.forged, case.forged, "{name}");
        let left = case.left.map(|why| (why.to_owned(), 1));
        assert_eq!(scene.left()?, Vec::from_iter(left), "{name}");
        anyhow::Ok(())
    });
    try_join_all(run).await?;
    Ok(())
}

/// The program is started again with an order made for a transaction that the nodes still
/// push: it makes no second one, neither while no block holds the transaction nor after.
#[tokio::test]
async fn a_transaction_that_was_bought_with_is_not_bought_with_after_a_restart() -> Result<()> {
    let mut scene = scene_with(15_000, 1).await?;
    scene.follows_by_share(true)?;
    scene.knows(&scene.market.exchange, None)?;
    let of = settlement(&scene.buys("50", "26"), 1, VENUES);
    // A node sends its script to whoever connects: the same push each time.
    let node = scene.node(Pending::Whole, vec![(50, told(PUSHES, &of.pushed))]);
    let once = [(of.tx.clone(), amount("5"))];
    let running = scene.watch(pace(60_000, 60_000));
    until(|| Ok(scene.bought()?.made == 1)).await?;
    assert_eq!(scene.early()?, once);
    running.abort();
    until(|| Ok(node.gone() == 1)).await?;
    let running = scene.watch(pace(60_000, 60_000));
    let unproven = "上一笔提前下的单还没见到对方的成交上链";
    until(|| Ok(scene.left()? == [(unproven.to_owned(), 1)])).await?;
    assert_eq!(scene.early()?, once);
    running.abort();
    until(|| Ok(node.gone() == 2)).await?;
    scene.fed(&of)?;
    scene.watch(pace(60_000, 60_000));
    until(|| Ok(scene.left()?.contains(&("这笔成交已经上链".to_owned(), 1)))).await?;
    assert_eq!(scene.early()?, once);
    assert_eq!(scene.bought()?.made, 1);
    Ok(())
}

/// The fill of a buy is in the ledger as one of an unknown market: the list of markets could
/// not be read when it came. The list is back, and a node pushes the transaction, again with
/// every connection that is made anew. No order is made for it. One that no block holds yet
/// gets its one order.
#[tokio::test]
async fn what_settled_under_an_unknown_market_is_not_bought_with_after_a_reconnect() -> Result<()> {
    let mut scene = scene_with(15_000, 2).await?;
    scene.follows_by_share(true)?;
    scene.knows(&scene.market.exchange, None)?;
    let late = settlement(&scene.buys("50", "26"), 1, VENUES);
    let new = settlement(&scene.buys("50", "26"), 2, VENUES);
    let log: Log = serde_json::from_value(scene.log_of(&late))?;
    scene.net.engine.unmapped(&scene.c, &log, now())?;
    let push = |of: &Settlement| told(PUSHES, &of.pushed);
    let landed = |times: u64| [("这笔成交已经上链".to_owned(), times)];
    let node = scene.node(Pending::Whole, vec![(50, push(&late))]);
    for times in 1..=2 {
        let running = scene.watch(pace(60_000, 60_000));
        until(|| Ok(scene.left()? == landed(times))).await?;
        settle().await;
        assert!(scene.early()?.is_empty(), "connection {times}");
        running.abort();
        until(|| Ok(node.gone() == times)).await?;
    }
    scene.node(Pending::Whole, vec![(400, push(&new)), (50, push(&new))]);
    scene.watch(pace(60_000, 60_000));
    until(|| Ok(scene.bought()?.made == 1)).await?;
    settle().await;
    assert_eq!(scene.early()?, [(new.tx.clone(), amount("5"))]);
    assert_eq!(scene.left()?, landed(3));
    Ok(())
}

/// Who the venue sends with is learned from settlements alone, and none of that is taken
/// from the nodes of the watch, which are somebody else's. A node can push a true
/// settlement as somebody else's, and can make up a log to a transaction that somebody
/// signed themselves. Neither makes that somebody known: the signature does not fit, and
/// the nodes that the bot works with know of no such transaction, or have other amounts.
/// Once they say the same of a sender as the watch, and not before, its next buy is
/// bought with.
#[tokio::test]
async fn a_sender_is_only_trusted_once_the_bots_own_nodes_have_its_settlement() -> Result<()> {
    #[derive(Clone, Copy, Debug, PartialEq)]
    enum Has {
        /// Nothing under that hash.
        Nothing,
        /// The transaction, and it failed.
        Failed,
        /// It was sent by somebody else.
        Another,
        /// A cent less was paid than the call says, which the node's log has as well.
        Cheaper,
        /// Just what the call says.
        Same,
    }
    let all = [
        Has::Nothing,
        Has::Failed,
        Has::Another,
        Has::Cheaper,
        Has::Same,
    ];
    let run = all.into_iter().map(|has| async move {
        let mut scene = scene_with(15_000, 1).await?;
        scene.follows_by_share(true)?;
        // The route is known, and one sender of the venue's. This is another one.
        scene.knows(&scene.market.exchange, None)?;
        let input = scene.buys("50", "26");
        let (first, second) = (
            settlement(&input, 1, STRANGE),
            settlement(&input, 2, STRANGE),
        );
        let mut log = scene.log_of(&first);
        scene.mined(&first);
        {
            let mut receipts = scene.receipts.lock().unwrap();
            let receipt = receipts.get_mut(&first.tx).unwrap();
            match has {
                Has::Nothing => receipts.clear(),
                Has::Failed => receipt["status"] = json!("0x0"),
                Has::Another => receipt["from"] = json!(MAKER),
                Has::Cheaper => {
                    let mut legs = ahead::legs(&input).unwrap();
                    legs[0].cash = amount("25.99");
                    let exchange = &scene.market.exchange;
                    log = fill_log(exchange, &first.tx, 4, &legs[0], &keccak("order"));
                    receipt["logs"][1] = log.clone();
                }
                Has::Same => {}
            }
        }
        scene.node(
            Pending::Whole,
            vec![
                (0, told(PUSHES, &first.pushed)),
                (50, told(LOGS, &log)),
                (BORNE_OUT, told(PUSHES, &second.pushed)),
            ],
        );
        scene.watch(pace(60_000, 60_000));
        until(|| Ok(scene.pushes()? == 2)).await?;
        settle().await;
        // The node was asked, once, whatever it then said.
        assert_eq!(scene.asked(), std::slice::from_ref(&first.tx), "{has:?}");
        let senders = scene.known()?.senders;
        let learned = senders.contains_key(&first.from);
        assert_eq!(learned, has == Has::Same, "{has:?}");
        assert!(senders.contains_key(&sender(VENUES)), "{has:?}");
        let bought = (has == Has::Same).then(|| (second.tx.clone(), amount("5")));
        assert_eq!(scene.early()?, Vec::from_iter(bought), "{has:?}");
        // What came of a stranger is written up as seen, and not as a buy left out.
        assert_eq!(scene.left()?, [], "{has:?}");
        anyhow::Ok(())
    });
    try_join_all(run).await?;
    Ok(())
}

/// The whole of what a node could try that somebody else runs. It pushes a true settlement
/// of the venue's with the address of its own in the sender's place, before anyone else
/// does, and the log that the true one gets comes soon after. Then it pushes settlements
/// that it has made up and signed itself, with a log of its own making for the first. The
/// address comes to nothing: it is never taken for the venue's, no order is made, and the
/// true copy, which another node pushes, still counts as the venue's.
#[cfg(feature = "exchange")]
#[tokio::test]
async fn an_address_that_a_node_puts_in_the_senders_place_is_never_trusted() -> Result<()> {
    let mut scene = scene_with(15_000, 2).await?;
    scene.follows_by_share(true)?;
    scene.knows(&scene.market.exchange, None)?;
    // A settlement of other accounts, so that it is no buy to follow itself.
    let others = call(
        &scene.made(VENUE, Direction::U, true, "26", "50"),
        "26",
        "50",
        &[(scene.made(MAKER, Direction::U, false, "50", "26"), "50")],
    );
    let genuine = settlement(&others, 1, VENUES);
    scene.mined(&genuine);
    let mut swapped = genuine.pushed.clone();
    swapped["from"] = json!(sender(STRANGE));
    let input = scene.buys("50", "26");
    let (one, two) = (
        settlement(&input, 1, STRANGE),
        settlement(&input, 2, STRANGE),
    );
    let (log, made_up) = (scene.log_of(&genuine), scene.log_of(&one));
    scene.node(
        Pending::Whole,
        vec![
            (0, told(PUSHES, &swapped)),
            (400, told(LOGS, &log)),
            (50, told(PUSHES, &one.pushed)),
            (50, told(LOGS, &made_up)),
            (BORNE_OUT, told(PUSHES, &two.pushed)),
        ],
    );
    scene.node(Pending::Whole, vec![(100, told(PUSHES, &genuine.pushed))]);
    scene.watch(pace(60_000, 60_000));
    until(|| Ok(scene.pushes()? == 4)).await?;
    settle().await;
    let known = scene.known()?;
    assert_eq!(known.senders.keys().collect::<Vec<_>>(), [&sender(VENUES)]);
    assert_eq!(scene.early()?, []);
    assert_eq!(scene.left()?, []);
    let tally = scene.tally()?;
    assert_eq!(tally.forged, 1, "{tally:?}");
    // The true copy, and the made-up one that got a made-up log: that one is written up as
    // it was told, and leads to nothing.
    assert_eq!((tally.pushed, tally.settled), (2, 2), "{tally:?}");
    // The bot's own node does not know the made-up one.
    assert_eq!(scene.asked(), [one.tx]);
    Ok(())
}

/// One order that stands on nothing is as many as there may be. While no block is known to
/// hold what the last one was made for, further pushed buys are left to be followed from
/// the chain. As soon as one does, the next is bought with again.
#[tokio::test]
async fn no_second_order_is_made_ahead_while_the_first_ones_basis_is_unproven() -> Result<()> {
    let mut scene = scene_with(15_000, 1).await?;
    scene.follows_by_share(true)?;
    scene.knows(&scene.market.exchange, None)?;
    let [first, second, third, fourth] = [
        (1, "50", "26"),
        (2, "100", "52"),
        (3, "150", "78"),
        (4, "120", "62.4"),
    ]
    .map(|(n, qty, cash)| settlement(&scene.buys(qty, cash), n, VENUES));
    scene.node(
        Pending::Whole,
        vec![
            (0, told(PUSHES, &first.pushed)),
            (300, told(PUSHES, &second.pushed)),
            (50, told(PUSHES, &third.pushed)),
            (1_500, told(PUSHES, &fourth.pushed)),
        ],
    );
    scene.watch(pace(60_000, 60_000));
    let unproven = "上一笔提前下的单还没见到对方的成交上链";
    until(|| Ok(scene.left()? == [(unproven.to_owned(), 2)])).await?;
    assert_eq!(scene.early()?, [(first.tx.clone(), amount("5"))]);
    assert_eq!(scene.waiting()?, std::slice::from_ref(&first.tx));
    // A log of another transaction proves nothing of this one.
    scene.fed(&second)?;
    assert!(ahead::unproven(&scene.c)?);
    scene.fed(&first)?;
    assert!(!ahead::unproven(&scene.c)?);
    // A tenth of the 120 shares, less the 5 that are there.
    until(|| Ok(scene.bought()?.made == 2)).await?;
    assert_eq!(
        scene.early()?,
        [(first.tx, amount("5")), (fourth.tx, amount("7"))]
    );
    assert_eq!(scene.left()?, [(unproven.to_owned(), 2)]);
    Ok(())
}

/// The ledger can be busy for a while. What the nodes push in the meantime is read all the
/// same, at the time it comes: the connections do not wait until a buy has been decided on.
#[tokio::test]
async fn what_is_pushed_is_read_while_a_buy_waits_for_the_ledger() -> Result<()> {
    let mut scene = scene_with(15_000, 1).await?;
    scene.follows_by_share(true)?;
    scene.knows(&scene.market.exchange, None)?;
    let [first, second, third] = [1, 2, 3].map(|n| settlement(&scene.buys("50", "26"), n, VENUES));
    let node = scene.node(
        Pending::Whole,
        vec![
            (300, told(PUSHES, &first.pushed)),
            (60, told(PUSHES, &second.pushed)),
            (60, told(PUSHES, &third.pushed)),
        ],
    );
    scene.watch(pace(60_000, 60_000));
    until(|| Ok(node.asked("eth_subscribe").len() == 2)).await?;
    // Its writer does nothing else for longer than the three take to come.
    let db = scene.net.db.clone();
    let busy = tokio::spawn(async move {
        let wait = db.urgent_run(|_| {
            std::thread::sleep(Duration::from_millis(1_300));
            Ok(now())
        });
        wait.await
    });
    let free_again = busy.await??;
    until(|| Ok(scene.sights()?.len() == 3)).await?;
    let sights = scene.sights()?;
    for of in [&first, &second, &third] {
        let sight = sights.iter().find(|s| s.tx == of.tx).unwrap();
        let pushed = sight.pushed.unwrap();
        assert!(
            pushed < free_again - 300,
            "read {} ms after the ledger was free",
            pushed - free_again
        );
    }
    // The buy was decided on once the ledger was free.
    until(|| Ok(scene.bought()?.made == 1)).await?;
    assert_eq!(scene.early()?, [(first.tx, amount("5"))]);
    Ok(())
}

/// Anyone can have a node push any number of transactions that look like the venue's. They
/// take up little room, nothing is written up of them but how many there were, and a true
/// settlement that comes among them is recorded and bought with as ever.
#[tokio::test]
async fn a_flood_of_made_up_settlements_keeps_no_true_one_out() -> Result<()> {
    const FLOOD: u64 = 400;
    let mut scene = scene_with(15_000, 1).await?;
    scene.follows_by_share(true)?;
    scene.knows(&scene.market.exchange, None)?;
    let input = scene.buys("50", "26");
    let of = settlement(&input, 1, VENUES);
    let log = scene.log_of(&of);
    let mut script: Vec<_> = (0..FLOOD)
        .map(|n| (0, told(PUSHES, &settlement(&input, n, STRANGE).pushed)))
        .collect();
    script.insert(FLOOD as usize - 20, (0, told(PUSHES, &of.pushed)));
    script.push((50, told(LOGS, &log)));
    scene.node(Pending::Whole, script);
    scene.watch(pace(60_000, 60_000));
    until(|| Ok(scene.pushes()? == FLOOD + 1)).await?;
    until(|| Ok(scene.bought()?.made == 1)).await?;
    assert_eq!(scene.early()?, [(of.tx.clone(), amount("5"))]);
    until(|| Ok(!scene.sights()?.is_empty())).await?;
    until(|| Ok(scene.tally()?.strange == FLOOD)).await?;
    let sights = scene.sights()?;
    assert_eq!(sights.len(), 1, "{sights:?}");
    assert_eq!((&sights[0].tx, sights[0].same), (&of.tx, Some(true)));
    let tally = scene.tally()?;
    assert_eq!(
        (tally.pushed, tally.settled, tally.dropped, tally.lost),
        (1, 1, 0, 0),
        "{tally:?}"
    );
    assert_eq!(scene.left()?, []);
    Ok(())
}
