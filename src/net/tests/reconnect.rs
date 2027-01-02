//! A new connection to a WebSocket node: what it holds until the confirmed scan has caught
//! up, and how it takes over from the connection before.
use super::*;
use chain::Pace;
use tokio::task::JoinHandle;

/// Quick enough for a test. The second connection still gets longer than any step takes.
const QUICK: Pace = Pace {
    poll: Duration::from_millis(40),
    answer: Duration::from_secs(3),
};
/// Long enough for whatever a session does with a push at once, and for the next fill not to
/// be merged with the last.
const SOON: Duration = Duration::from_millis(300);

/// Settings that leave a test the time for its steps.
fn patient() -> Result<(Config, Watchlist)> {
    let (mut cfg, w) = settings()?;
    cfg.expiry = 30_000;
    cfg.book_age = 30_000;
    Ok((cfg, w))
}

/// A bot whose confirmed scan only moves when the test says so. Its ledger and its HTTPS node
/// stand at block 10.
struct Bot {
    net: Arc<Network>,
    c: rusqlite::Connection,
    w: Watchlist,
    m: Market,
    /// The first and the second wallet of the watchlist.
    wallets: [String; 2],
    /// The newest block of the HTTPS node, and the logs it has. At 0 it is down.
    tip: Arc<AtomicU64>,
    logs: Arc<Mutex<Vec<Value>>>,
    nodes: Vec<TcpListener>,
    t: i64,
    _mock: Mock,
    _tmp: tempfile::TempDir,
}
impl Bot {
    async fn new(nodes: usize) -> Result<Self> {
        let (cfg, w) = patient()?;
        Self::with(nodes, cfg, w).await
    }
    /// One that decides on every buy by itself. Two buys of a wallet that a busy machine reads
    /// at the same moment would be one to it otherwise, however far apart they were sent.
    async fn of_single_buys(nodes: usize) -> Result<Self> {
        let (mut cfg, w) = patient()?;
        cfg.buy_batch_ms = 0;
        Self::with(nodes, cfg, w).await
    }
    async fn with(nodes: usize, mut cfg: Config, w: Watchlist) -> Result<Self> {
        cfg.blocks = 0;
        let (m, t) = (market()?, now());
        let tip = Arc::new(AtomicU64::new(10));
        let logs: Arc<Mutex<Vec<Value>>> = Arc::default();
        let mock = Mock::start({
            let (tip, logs) = (tip.clone(), logs.clone());
            move |_, v| {
                let (p, tip) = (&v["params"], tip.load(SeqCst));
                match v["method"].as_str().unwrap() {
                    _ if tip == 0 => (503, json!({})),
                    "eth_blockNumber" => rpc(json!(format!("0x{tip:x}"))),
                    "eth_getBlockByNumber" => {
                        rpc(block(hex_height(p[0].as_str().unwrap()).unwrap(), t))
                    }
                    "eth_getLogs" => rpc(filter_logs(&p[0], &logs.lock().unwrap())),
                    _ => chain_reads(v),
                }
            }
        })
        .await?;
        let (mut listeners, mut urls) = (vec![], vec![]);
        for _ in 0..nodes {
            let (listener, url) = local_ws().await?;
            listeners.push(listener);
            urls.push(url);
        }
        let http = ReadClients::local_nodes(vec![mock.url.clone()], urls)?;
        let (net, c, tmp) = network_on(cfg, w.clone(), &m, http, t).await?;
        Ok(Self {
            net: Arc::new(net),
            c,
            wallets: [0, 1].map(|i| w.accounts[i].address.clone()),
            w,
            m,
            tip,
            logs,
            nodes: listeners,
            t,
            _mock: mock,
            _tmp: tmp,
        })
    }
    /// A buy of the wallet `who` on the chain. `index` names it in what was decided.
    fn buys(&self, who: usize, index: u64, block: u64) -> Result<Value> {
        let row = bought(&self.m, &self.wallets[who], index, block)?;
        self.logs.lock().unwrap().push(row.clone());
        Ok(row)
    }
    fn session(&self, node: usize) -> JoinHandle<Result<()>> {
        let net = self.net.clone();
        tokio::spawn(async move { net.chain_lines(node, QUICK).await })
    }
    /// What was decided, in this order: the log of the fill, and whether it came from a node
    /// in real time or from the scan.
    fn decided(&self) -> Result<Vec<(u64, &'static str)>> {
        let ids = (1..10).map(|i| (format!("56:{}:{i}", keccak(format!("tx-{i}"))), i));
        let index = ids.collect::<BTreeMap<_, _>>();
        let mut q = self
            .c
            .prepare("SELECT id,history FROM decisions ORDER BY rowid")?;
        q.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, bool>(1)?)))?
            .map(|row| {
                let (id, history) = row?;
                let from = if history { "scan" } else { "node" };
                Ok((*index.get(&id).context("unknown fill")?, from))
            })
            .collect()
    }
    /// Whether the first node has a connection that counts.
    fn connected(&self) -> Result<bool> {
        Ok(self.net.ws_hub.nodes.lock().unwrap()[0].connected)
    }
    fn frozen(&self) -> Result<bool> {
        db::flag(&self.c, "lock:77")
    }
    fn height(&self) -> Result<u64> {
        Ok(db::get::<Head>(&self.c, "head")?.context("head")?.height)
    }
    /// Rounds of the scan until the record is at `block`. A connection lets the scan go a
    /// moment after its last decision is in the ledger. The time is well below the one after
    /// which the scan goes on without the connection.
    async fn scans_to(&self, block: u64) -> Result<()> {
        let rounds = async {
            while self.height()? < block {
                self.net.sync_once(5).await?;
                sleep(Duration::from_millis(5)).await;
            }
            anyhow::Ok(())
        };
        let done = timeout(Duration::from_secs(2), rounds).await;
        done.context("the scan was not let go")?
    }
}

/// A connection that the bot has opened to a node.
struct Line {
    socket: WebSocket<TcpStream>,
    /// Everything it asked for, as text.
    asked: String,
    t: i64,
}
impl Line {
    /// Takes the next connection and confirms its subscriptions. `early` is pushed before the
    /// last of them is confirmed.
    async fn open(bot: &Bot, node: usize, early: Option<&Value>) -> Result<Self> {
        let accepted = timeout(Duration::from_secs(5), upgrade(&bot.nodes[node], false)).await;
        let mut line = Self {
            socket: accepted.context("no connection came")??,
            asked: String::new(),
            t: bot.t,
        };
        loop {
            let frame = line.socket.next_frame().await?;
            let req: Value = serde_json::from_slice(frame.payload())?;
            let heads = req["params"][0] == "newHeads";
            let result = match req["method"].as_str() {
                Some("eth_chainId") => "0x38".into(),
                _ if heads => "heads".into(),
                _ => format!("sub{}", req["id"]),
            };
            if heads && let Some(early) = early {
                line.fill(early).await?;
            }
            let answer = json!({"id":req["id"],"result":result});
            line.socket.send(Frame::text(answer.to_string())).await?;
            line.asked += &req["params"].to_string();
            if heads {
                return Ok(line);
            }
        }
    }
    async fn head(&mut self, n: u64) -> Result<()> {
        push(&mut self.socket, "heads", &block(n, self.t)).await
    }
    async fn fill(&mut self, log: &Value) -> Result<()> {
        push(&mut self.socket, "sub2", log).await
    }
    fn watches(&self, wallet: &str) -> bool {
        self.asked.contains(&topic_address(wallet))
    }
    /// Whether the bot hangs up in this time.
    async fn ends(&mut self, within: Duration) -> bool {
        let closed = async {
            while let Ok(frame) = self.socket.next_frame().await {
                if frame.opcode() == yawc::OpCode::Close {
                    break;
                }
            }
        };
        timeout(within, closed).await.is_ok()
    }
}

/// A connection that is made while the scan is still on its way to the newest block. What the
/// node pushed until the scan was there used to be dropped. A trader's next fill was then
/// decided first, and the scan froze the round with the dropped one.
#[tokio::test]
async fn fills_ahead_of_the_scan_are_held_and_then_followed_in_their_order() -> Result<()> {
    let bot = Bot::of_single_buys(1).await?;
    bot.tip.store(12, SeqCst);
    let session = bot.session(0);
    let mut line = Line::open(&bot, 0, None).await?;
    let (first, second) = (bot.buys(0, 1, 13)?, bot.buys(0, 2, 14)?);
    // Each new block wakes the scan, since what is held is only followed for a few seconds.
    let woken = async |within| timeout(within, bot.net.wake.notified()).await.is_ok();
    assert!(!woken(SOON).await);
    line.head(13).await?;
    assert!(woken(Duration::from_secs(5)).await);
    line.fill(&first).await?;
    sleep(SOON).await;
    line.head(14).await?;
    line.fill(&second).await?;
    sleep(SOON).await;
    assert_eq!(bot.decided()?, [], "the scan has not come so far");
    // By now the blocks of both fills are confirmed. A round that took them in would leave
    // nothing to follow.
    bot.tip.store(14, SeqCst);
    assert!(bot.net.sync_once(5).await?, "there is more to scan");
    assert_eq!(bot.height()?, 12);
    becomes(|| Ok(bot.decided()?.len() == 2)).await?;
    assert_eq!(decided_with(&bot.c, 1)?.0, "BUY");
    bot.net.sync_once(5).await?;
    assert_eq!(bot.height()?, 14);
    assert_eq!(bot.decided()?, [(1, "node"), (2, "node")]);
    assert!(!bot.frozen()?);
    assert!(!session.is_finished());
    session.abort();
    Ok(())
}

/// The scan goes on at once while more blocks are confirmed. The round after the one that
/// reached a connection's floor used to take in the blocks of the fills that the connection
/// still held, whenever it came first: they were history then, and not followed.
#[tokio::test]
async fn the_scan_goes_on_once_what_was_held_is_handed_on() -> Result<()> {
    let bot = Bot::of_single_buys(1).await?;
    let hub = &bot.net.ws_hub;
    bot.tip.store(12, SeqCst);
    let session = bot.session(0);
    let mut line = Line::open(&bot, 0, None).await?;
    let (first, second) = (bot.buys(0, 1, 13)?, bot.buys(0, 2, 14)?);
    line.head(13).await?;
    line.fill(&first).await?;
    sleep(SOON).await;
    line.head(14).await?;
    line.fill(&second).await?;
    sleep(SOON).await;
    bot.tip.store(14, SeqCst);
    // Something keeps the connection from deciding for a moment: here another one has its
    // turn, in the field a fill that came last still waits for the rest of its order.
    let turn = hub.turn.lock().await;
    assert!(bot.net.sync_once(5).await?, "there is more to scan");
    assert_eq!(bot.height()?, 12);
    // The rounds that follow, as the scan makes them: at once, and at every poll.
    for _ in 0..3 {
        assert!(!bot.net.sync_once(5).await?, "nothing to do for now");
        assert_eq!(bot.height()?, 12, "what is held comes first");
        sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(bot.decided()?, []);
    // The scan is told when the connection has handed on what it held.
    let woken = async |within| timeout(within, bot.net.wake.notified()).await.is_ok();
    while woken(Duration::ZERO).await {}
    drop(turn);
    assert!(woken(Duration::from_secs(5)).await);
    assert_eq!(bot.decided()?, [(1, "node"), (2, "node")]);
    assert_eq!(decided_with(&bot.c, 1)?.0, "BUY");
    bot.net.sync_once(5).await?;
    assert_eq!(bot.height()?, 14);
    assert_eq!(bot.decided()?, [(1, "node"), (2, "node")]);
    assert!(!bot.frozen()?);
    assert!(!session.is_finished());
    session.abort();
    Ok(())
}

/// A fill that was held may wait for the rest of its order once it is handed on. It is as
/// little decided as one that is still held, and the scan stays until it is.
#[tokio::test]
async fn the_scan_stays_while_a_fill_waits_for_the_rest_of_its_order() -> Result<()> {
    let (mut cfg, w) = patient()?;
    // How long a buy waits for more of its order. Long, so that scan rounds fall into it.
    (cfg.buy_batch_ms, cfg.buy_quiet_ms) = (3_000, 3_000);
    let bot = Bot::with(1, cfg, w).await?;
    bot.tip.store(12, SeqCst);
    let session = bot.session(0);
    let mut line = Line::open(&bot, 0, None).await?;
    let first = bot.buys(0, 1, 13)?;
    line.head(13).await?;
    line.fill(&first).await?;
    sleep(SOON).await;
    bot.tip.store(13, SeqCst);
    assert!(bot.net.sync_once(5).await?, "there is more to scan");
    assert_eq!(bot.height()?, 12);
    // The connection has its fill back and keeps it for the rest of the order. The rounds
    // that the scan makes meanwhile take in nothing.
    let mut stayed = 0;
    while bot.decided()?.is_empty() {
        sleep(Duration::from_millis(50)).await;
        bot.net.sync_once(5).await?;
        if bot.decided()?.is_empty() {
            assert_eq!(bot.height()?, 12, "what is still merged comes first");
            stayed += 1;
        }
    }
    assert!(stayed > 0, "no round fell into the wait");
    assert_eq!(bot.decided()?, [(1, "node")]);
    assert_eq!(decided_with(&bot.c, 1)?.0, "BUY");
    bot.scans_to(13).await?;
    assert_eq!(bot.decided()?, [(1, "node")]);
    assert!(!bot.frozen()?);
    assert!(!session.is_finished());
    session.abort();
    Ok(())
}

/// A bot that has just started knows where its record is from the ledger only. A connection
/// whose node is no further than that block waits to hear where the scan is, and the scan
/// waits for the connection. The round that stays where it is says where that is.
#[tokio::test]
async fn a_scan_that_stays_tells_a_connection_where_the_record_is() -> Result<()> {
    let bot = Bot::new(1).await?;
    // As after a start: no round has gone through yet.
    bot.net.cache.write().await.checkpoint = 0;
    let session = bot.session(0);
    let mut line = Line::open(&bot, 0, None).await?;
    let first = bot.buys(0, 1, 11)?;
    line.head(11).await?;
    line.fill(&first).await?;
    sleep(SOON).await;
    assert_eq!(bot.decided()?, [], "it does not know where the scan is");
    bot.tip.store(11, SeqCst);
    assert!(
        !bot.net.sync_once(5).await?,
        "the scan stays for the connection"
    );
    assert_eq!(bot.height()?, 10);
    // Well within the time that the scan stays for a connection.
    let told = timeout(
        Duration::from_secs(2),
        becomes(|| Ok(bot.decided()?.len() == 1)),
    );
    told.await.context("the connection was not told")??;
    assert_eq!(bot.decided()?, [(1, "node")]);
    assert_eq!(decided_with(&bot.c, 1)?.0, "BUY");
    bot.scans_to(11).await?;
    assert_eq!(bot.decided()?, [(1, "node")]);
    assert!(!bot.frozen()?);
    assert!(!session.is_finished());
    session.abort();
    Ok(())
}

/// A second connection has nothing to hold at first, so the scan does not wait for it. The
/// first thing it gets can be a fill, before any block: that one is held, and the scan waits
/// again until it is decided.
#[tokio::test]
async fn a_fill_held_after_the_scan_was_let_go_holds_it_again() -> Result<()> {
    let bot = Bot::new(1).await?;
    let hub = &bot.net.ws_hub;
    let session = bot.session(0);
    let mut old = Line::open(&bot, 0, None).await?;
    becomes(|| bot.connected()).await?;
    let candidate = format!("0x{:040x}", 0xabc);
    bot.net.cache.write().await.addresses.insert(candidate);
    let mut new = Line::open(&bot, 0, None).await?;
    let waiting = || hub.awaited.lock().unwrap().floors.len();
    becomes(|| Ok(waiting() == 0)).await?;
    // Something keeps the connection from deciding for a moment, as in the test above.
    let turn = hub.turn.lock().await;
    new.fill(&bot.buys(0, 1, 11)?).await?;
    becomes(|| Ok(waiting() == 1)).await?;
    sleep(SOON).await;
    bot.tip.store(11, SeqCst);
    assert!(!bot.net.sync_once(5).await?, "the fill is not decided yet");
    assert_eq!(bot.height()?, 10, "what is held comes first");
    assert_eq!(bot.decided()?, []);
    drop(turn);
    becomes(|| Ok(bot.decided()?.len() == 1)).await?;
    assert_eq!(bot.decided()?, [(1, "node")]);
    bot.scans_to(11).await?;
    assert_eq!(bot.decided()?, [(1, "node")]);
    assert!(!bot.frozen()?);
    assert!(
        old.ends(Duration::from_secs(5)).await,
        "the new one took over"
    );
    assert!(!session.is_finished());
    session.abort();
    Ok(())
}

/// A connection that ends while the scan waits for it holds the scan up no longer.
#[tokio::test]
async fn a_connection_that_ends_lets_the_scan_go_on() -> Result<()> {
    let bot = Bot::new(1).await?;
    let hub = &bot.net.ws_hub;
    bot.tip.store(12, SeqCst);
    let session = bot.session(0);
    let mut line = Line::open(&bot, 0, None).await?;
    let first = bot.buys(0, 1, 13)?;
    line.head(13).await?;
    line.fill(&first).await?;
    sleep(SOON).await;
    bot.tip.store(14, SeqCst);
    let turn = hub.turn.lock().await;
    assert!(bot.net.sync_once(5).await?);
    assert!(!bot.net.sync_once(5).await?);
    assert_eq!(bot.height()?, 12);
    let woken = async |within| timeout(within, bot.net.wake.notified()).await.is_ok();
    while woken(Duration::ZERO).await {}
    session.abort();
    assert!(session.await.is_err());
    assert!(woken(Duration::from_secs(5)).await);
    drop(turn);
    // The fill comes from the scan now, as one that was not seen in time.
    bot.net.sync_once(5).await?;
    assert_eq!(bot.height()?, 14);
    assert_eq!(bot.decided()?, [(1, "scan")]);
    Ok(())
}

/// A connection that cannot decide for long does not hold up the record, which everything
/// else is checked against. What it held comes from the scan then.
#[tokio::test]
async fn a_connection_that_is_stuck_keeps_the_scan_only_for_a_while() -> Result<()> {
    let bot = Bot::new(1).await?;
    let hub = &bot.net.ws_hub;
    hub.awaited.lock().unwrap().limit = Duration::from_millis(200);
    bot.tip.store(12, SeqCst);
    let session = bot.session(0);
    let mut line = Line::open(&bot, 0, None).await?;
    let first = bot.buys(0, 1, 13)?;
    line.head(13).await?;
    line.fill(&first).await?;
    sleep(SOON).await;
    bot.tip.store(14, SeqCst);
    let turn = hub.turn.lock().await;
    assert!(bot.net.sync_once(5).await?);
    assert!(!bot.net.sync_once(5).await?);
    assert_eq!(bot.height()?, 12);
    sleep(Duration::from_millis(250)).await;
    bot.net.sync_once(5).await?;
    assert_eq!(bot.height()?, 14);
    drop(turn);
    sleep(SOON).await;
    assert_eq!(bot.decided()?, [(1, "scan")]);
    assert!(!bot.frozen()?);
    assert!(!session.is_finished());
    session.abort();
    Ok(())
}

/// The HTTPS node that gives the height can be behind. The first push shows how far: what
/// happened before it is missing on this connection, and has to come from the scan.
#[tokio::test]
async fn a_first_push_ahead_of_https_waits_for_the_blocks_between() -> Result<()> {
    let bot = Bot::new(1).await?;
    let session = bot.session(0);
    let mut line = Line::open(&bot, 0, None).await?;
    let (_, second) = (bot.buys(0, 1, 12)?, bot.buys(0, 2, 13)?);
    line.head(13).await?;
    line.fill(&second).await?;
    sleep(SOON).await;
    assert_eq!(bot.decided()?, [], "the fill in block 12 is not known yet");
    bot.tip.store(13, SeqCst);
    assert!(bot.net.sync_once(5).await?);
    assert_eq!(bot.height()?, 12);
    becomes(|| Ok(bot.decided()?.len() == 2)).await?;
    bot.net.sync_once(5).await?;
    assert_eq!(bot.decided()?, [(1, "scan"), (2, "node")]);
    assert!(!bot.frozen()?);
    session.abort();
    Ok(())
}

/// A part of the first block can come too early for a subscription. That the block is not
/// complete shows in a push before the last answer, or in the height of the HTTPS node.
#[tokio::test]
async fn a_block_that_came_before_the_last_answer_is_left_to_the_scan() -> Result<()> {
    for early in [true, false] {
        let bot = Bot::new(1).await?;
        let first = bot.buys(0, 1, 11)?;
        let (rest, next) = (bot.buys(0, 2, 11)?, bot.buys(0, 3, 12)?);
        bot.tip.store(if early { 10 } else { 11 }, SeqCst);
        let session = bot.session(0);
        let mut line = Line::open(&bot, 0, early.then_some(&first)).await?;
        line.fill(&rest).await?;
        line.head(12).await?;
        line.fill(&next).await?;
        sleep(SOON).await;
        assert_eq!(bot.decided()?, [], "{early}");
        bot.tip.store(12, SeqCst);
        assert!(bot.net.sync_once(5).await?);
        assert_eq!(bot.height()?, 11);
        becomes(|| Ok(bot.decided()?.len() == 3)).await?;
        bot.net.sync_once(5).await?;
        assert_eq!(bot.decided()?, [(1, "scan"), (2, "scan"), (3, "node")]);
        assert!(!bot.frozen()?);
        session.abort();
    }
    Ok(())
}

#[tokio::test]
async fn a_fill_that_is_taken_back_while_it_is_held_is_never_followed() -> Result<()> {
    let bot = Bot::new(1).await?;
    bot.tip.store(12, SeqCst);
    let session = bot.session(0);
    let mut line = Line::open(&bot, 0, None).await?;
    let mut gone = bought(&bot.m, &bot.wallets[0], 1, 13)?;
    let stays = bot.buys(0, 2, 14)?;
    line.head(13).await?;
    line.fill(&gone).await?;
    sleep(SOON).await;
    line.head(14).await?;
    line.fill(&stays).await?;
    gone["removed"] = json!(true);
    line.fill(&gone).await?;
    sleep(SOON).await;
    bot.net.sync_once(5).await?;
    becomes(|| Ok(!bot.decided()?.is_empty())).await?;
    bot.tip.store(14, SeqCst);
    bot.net.sync_once(5).await?;
    assert_eq!(bot.decided()?, [(2, "node")]);
    assert!(!bot.frozen()?);
    session.abort();
    Ok(())
}

/// A scan that stands still must not fill the memory.
#[tokio::test]
async fn what_is_held_has_a_limit() -> Result<()> {
    let bot = Bot::new(1).await?;
    bot.tip.store(12, SeqCst);
    let session = bot.session(0);
    let mut line = Line::open(&bot, 0, None).await?;
    let fill = bought(&bot.m, &bot.wallets[0], 1, 13)?;
    for _ in 0..20_000 {
        if line.fill(&fill).await.is_err() {
            break;
        }
    }
    let ended = timeout(Duration::from_secs(5), session).await??;
    let e = ended.expect_err("too much to hold");
    assert!(e.downcast_ref::<chain::WsFault>().is_some(), "{e:#}");
    assert_eq!(bot.decided()?, []);
    Ok(())
}

/// A buy that waits for a better book is given up as soon as the trader is seen selling.
#[tokio::test]
async fn a_sale_is_noticed_while_it_is_still_held() -> Result<()> {
    let bot = Bot::new(1).await?;
    bot.tip.store(12, SeqCst);
    let session = bot.session(0);
    let mut line = Line::open(&bot, 0, None).await?;
    let sale = sold(&bot.m, &bot.wallets[0], 1, 13)?;
    let seen = || {
        let engine = &bot.net.engine;
        Ok(engine.has_recent_target_sell("77", &bot.wallets[0], Direction::U, 0, now()))
    };
    assert!(!seen()?);
    line.head(13).await?;
    line.fill(&sale).await?;
    becomes(seen).await?;
    assert_eq!(bot.decided()?, []);
    session.abort();
    Ok(())
}

/// What was held is asked for its header after that. The session only ends if the header then
/// takes too long.
#[tokio::test]
async fn a_long_hold_is_not_taken_for_a_header_that_never_comes() -> Result<()> {
    let (mut cfg, w) = settings()?;
    cfg.expiry = 700;
    let bot = Bot::with(1, cfg, w).await?;
    bot.tip.store(12, SeqCst);
    let session = bot.session(0);
    let mut line = Line::open(&bot, 0, None).await?;
    line.fill(&bot.buys(0, 1, 13)?).await?;
    sleep(Duration::from_millis(1_000)).await;
    assert_eq!(bot.decided()?, []);
    bot.net.sync_once(5).await?;
    becomes(|| Ok(bot.decided()? == [(1, "node")] || session.is_finished())).await?;
    assert!(!session.is_finished());
    session.abort();
    Ok(())
}

/// Two nodes can hand on fills of one account at the same moment. Neither may decide the
/// second one while the other is still at the first.
#[tokio::test]
async fn one_connection_at_a_time_decides() -> Result<()> {
    let bot = Bot::new(1).await?;
    let hub = &bot.net.ws_hub;
    let session = bot.session(0);
    let mut line = Line::open(&bot, 0, None).await?;
    let (first, second) = (bot.buys(0, 1, 11)?, bot.buys(0, 2, 12)?);
    // Another connection decides: this one does not even claim its fill.
    let turn = hub.turn.lock().await;
    line.head(11).await?;
    line.fill(&first).await?;
    sleep(SOON).await;
    let id = [Some(format!("56:{}:1", keccak("tx-1")))];
    assert_eq!(hub.claim_batch(&id), [0]);
    hub.unclaim_batch(&id.map(|id| id.unwrap_or_default()));
    drop(turn);
    becomes(|| Ok(bot.decided()? == [(1, "node")])).await?;
    // It has its turn until the decision is in the ledger, which another write holds up here.
    let (go, wait) = std::sync::mpsc::channel::<()>();
    let write = tokio::spawn({
        let net = bot.net.clone();
        async move { net.db.run(move |_| Ok(wait.recv()?)).await }
    });
    line.head(12).await?;
    line.fill(&second).await?;
    becomes(|| Ok(hub.turn.try_lock().is_err())).await?;
    sleep(SOON).await;
    assert!(hub.turn.try_lock().is_err());
    go.send(())?;
    write.await??;
    becomes(|| Ok(bot.decided()?.len() == 2 && hub.turn.try_lock().is_ok())).await?;
    session.abort();
    Ok(())
}

#[tokio::test]
async fn a_scan_round_ends_where_a_connection_waits() {
    let (hub, wake) = (WsHub::new(1), Notify::new());
    let woken = async || timeout(Duration::ZERO, wake.notified()).await.is_ok();
    assert_eq!(hub.scan_to(10, 20), 20);
    let mut waits = [14, 12, 12].map(|block| Some(hub.await_scan(block, &wake)));
    assert_eq!(hub.scan_to(10, 11), 11);
    assert_eq!(hub.scan_to(10, 20), 12);
    // At the block, the scan stays until every connection that waits there has let go.
    assert_eq!(hub.scan_to(12, 20), 12);
    assert!(!woken().await);
    waits[1] = None;
    assert!(woken().await, "the scan is told at once");
    assert_eq!(hub.scan_to(12, 20), 12);
    waits[2] = None;
    assert_eq!(hub.scan_to(12, 20), 14);
    // A scan that is past the block already stays where it is.
    assert_eq!(hub.scan_to(16, 20), 16);
    waits[0] = None;
    assert_eq!(hub.scan_to(16, 20), 20);
    assert_eq!(hub.scan_to(10, 20), 20);
    // A connection that does not let go keeps the scan for a time, not for good.
    hub.awaited.lock().unwrap().limit = Duration::from_millis(100);
    let _stuck = [hub.await_scan(12, &wake), hub.await_scan(18, &wake)];
    assert_eq!(hub.scan_to(12, 20), 12);
    sleep(Duration::from_millis(60)).await;
    // Kept at another block, the time starts over.
    assert_eq!(hub.scan_to(13, 20), 13);
    sleep(Duration::from_millis(60)).await;
    assert_eq!(hub.scan_to(13, 20), 13);
    sleep(Duration::from_millis(60)).await;
    assert_eq!(hub.scan_to(13, 20), 18, "as far as the next one that waits");
    assert_eq!(hub.scan_to(14, 20), 18, "and not kept again by the first");
    assert_eq!(hub.scan_to(18, 20), 18);
}

/// The wallets to watch change every now and then, for one when a candidate turns up. Every
/// node was hung up on for that, at the same moment. Now a second connection asks for the new
/// wallets, and the first one goes on until the second has everything.
#[tokio::test]
async fn a_wallet_is_added_without_a_gap_in_the_feed() -> Result<()> {
    let bot = Bot::new(1).await?;
    let [ours, added] = &bot.wallets;
    {
        let mut cache = bot.net.cache.write().await;
        cache.targets.remove(added);
        cache.addresses.remove(added);
    }
    let session = bot.session(0);
    let mut old = Line::open(&bot, 0, None).await?;
    assert!(old.watches(ours) && !old.watches(added));
    old.head(11).await?;
    old.fill(&bot.buys(0, 1, 11)?).await?;
    becomes(|| Ok(bot.decided()? == [(1, "node")])).await?;

    bot.tip.store(11, SeqCst);
    let graph = Graph::load(&bot.c, &bot.w)?;
    bot.net.cache.write().await.wallets(&bot.w, &graph);
    let mut new = Line::open(&bot, 0, None).await?;
    assert!(new.watches(ours) && new.watches(added));
    // The scan is at block 10. The new connection has everything after block 11.
    let (known, theirs) = (bot.buys(0, 2, 12)?, bot.buys(1, 3, 12)?);
    for line in [&mut old, &mut new] {
        line.head(12).await?;
        line.fill(&known).await?;
        // The first one is not asked for this wallet. Its earlier fills may be missing.
        line.fill(&theirs).await?;
    }
    becomes(|| Ok(bot.decided()?.len() == 2)).await?;
    assert!(!old.ends(SOON).await, "the feed goes on meanwhile");
    assert_eq!(bot.decided()?, [(1, "node"), (2, "node")]);

    bot.tip.store(12, SeqCst);
    assert!(bot.net.sync_once(5).await?);
    assert_eq!(bot.height()?, 11);
    assert!(old.ends(Duration::from_secs(5)).await);
    becomes(|| Ok(bot.decided()?.len() == 3)).await?;
    // The second is the connection of the node now, and the end of the first takes nothing
    // away from it.
    assert!(bot.connected()?);
    new.head(13).await?;
    new.fill(&bot.buys(1, 4, 13)?).await?;
    becomes(|| Ok(bot.decided()?.len() == 4)).await?;
    bot.tip.store(13, SeqCst);
    bot.net.sync_once(5).await?;
    assert_eq!(bot.height()?, 13);
    let all = [(1, "node"), (2, "node"), (3, "node"), (4, "node")];
    assert_eq!(bot.decided()?, all);
    assert!(!bot.frozen()?);
    assert!(!new.ends(SOON).await);
    assert!(!session.is_finished());
    session.abort();
    Ok(())
}

/// The confirmed scan looks for fills that a node left out. One that was pushed before the
/// second connection took over was not left out.
#[tokio::test]
async fn what_was_pushed_before_the_handover_is_not_missing_after_it() -> Result<()> {
    let bot = Bot::new(1).await?;
    let session = bot.session(0);
    let mut old = Line::open(&bot, 0, None).await?;
    old.head(11).await?;
    bot.tip.store(11, SeqCst);
    let candidate = format!("0x{:040x}", 0xabc);
    bot.net.cache.write().await.addresses.insert(candidate);
    let mut new = Line::open(&bot, 0, None).await?;
    // Of a market that is not traded. The scan archives it, and nothing is held for it.
    let mut other = bot.buys(0, 1, 12)?;
    let data = other["data"].as_str().context("data")?.to_owned();
    other["data"] = json!(format!("{}{:064x}{}", &data[..66], 12_345, &data[130..]));
    *bot.logs.lock().unwrap() = vec![other.clone()];
    new.head(12).await?;
    new.fill(&other).await?;
    sleep(SOON).await;
    bot.net.sync_once(5).await?;
    assert!(old.ends(Duration::from_secs(5)).await);
    bot.tip.store(12, SeqCst);
    bot.net.sync_once(5).await?;
    assert_eq!(bot.height()?, 12);
    assert!(!new.ends(SOON).await);
    assert!(!session.is_finished());
    session.abort();
    Ok(())
}

/// A connection that confirms every subscription can still be deaf. It never replaces one
/// that works.
#[tokio::test]
async fn a_second_connection_only_takes_over_once_it_pushes() -> Result<()> {
    let bot = Bot::new(1).await?;
    let session = bot.session(0);
    let mut old = Line::open(&bot, 0, None).await?;
    old.head(11).await?;
    let candidate = format!("0x{:040x}", 0xabc);
    bot.net.cache.write().await.addresses.insert(candidate);
    // The scan is where the new connection begins, so it does not wait for that.
    let mut deaf = Line::open(&bot, 0, None).await?;
    assert!(!old.ends(SOON).await);
    old.fill(&bot.buys(0, 1, 11)?).await?;
    becomes(|| Ok(bot.decided()? == [(1, "node")])).await?;
    assert!(deaf.ends(QUICK.answer * 2).await, "it is given up");
    assert!(bot.connected()?);
    let mut new = Line::open(&bot, 0, None).await?;
    assert!(!old.ends(SOON).await);
    new.head(11).await?;
    assert!(old.ends(Duration::from_secs(5)).await);
    assert!(!session.is_finished());
    session.abort();
    Ok(())
}

/// Some nodes allow one connection only. The one in use goes on. After a few refusals in a
/// row the session ends for one that asks for the new wallets, as it always did. What it has
/// read by then is still decided.
#[tokio::test]
async fn a_node_without_room_for_a_second_connection_is_reconnected_in_the_end() -> Result<()> {
    let (mut cfg, w) = patient()?;
    (cfg.buy_batch_ms, cfg.buy_quiet_ms) = (250, 250);
    let bot = Bot::with(1, cfg, w).await?;
    let session = bot.session(0);
    let mut line = Line::open(&bot, 0, None).await?;
    line.head(11).await?;
    let candidate = format!("0x{:040x}", 0xabc);
    let watch = async |on: bool| {
        let mut cache = bot.net.cache.write().await;
        match on {
            true => cache.addresses.insert(candidate.clone()),
            false => cache.addresses.remove(&candidate),
        }
    };
    watch(true).await;
    for index in 1..=5 {
        let refused = timeout(Duration::from_secs(5), bot.nodes[0].accept()).await??;
        line.fill(&bot.buys(0, index, 10 + index)?).await?;
        sleep(SOON / 6).await;
        // The candidate is gone for a while after two refusals. They count from 0 then.
        if index == 2 {
            watch(false).await;
        }
        drop(refused);
        if index == 2 {
            sleep(SOON).await;
            watch(true).await;
        }
        if index < 5 {
            becomes(|| Ok(bot.decided()?.len() as u64 == index)).await?;
        }
    }
    assert!(line.ends(Duration::from_secs(5)).await);
    timeout(Duration::from_secs(5), session).await???;
    assert_eq!(bot.decided()?, [1, 2, 3, 4, 5].map(|i| (i, "node")));
    assert!(timeout(SOON, bot.nodes[0].accept()).await.is_err());
    Ok(())
}

/// Before the second connection has everything, the first is the feed of the node.
#[tokio::test]
async fn a_first_connection_that_fails_too_early_ends_the_session() -> Result<()> {
    let bot = Bot::new(1).await?;
    bot.tip.store(12, SeqCst);
    let session = bot.session(0);
    let old = Line::open(&bot, 0, None).await?;
    let candidate = format!("0x{:040x}", 0xabc);
    bot.net.cache.write().await.addresses.insert(candidate);
    let mut new = Line::open(&bot, 0, None).await?;
    new.head(13).await?;
    sleep(SOON).await;
    drop(old);
    let ended = timeout(Duration::from_secs(5), session).await??;
    let e = ended.expect_err("the first connection failed");
    assert!(e.downcast_ref::<chain::WsFault>().is_some(), "{e:#}");
    assert!(new.ends(Duration::from_secs(5)).await);
    assert!(!bot.connected()?);
    Ok(())
}

/// The first connection may still be at work when the second takes over. If that one fails
/// right then, the session ends with its error, and what the first has is still decided.
#[tokio::test]
async fn a_second_connection_that_fails_at_once_ends_the_session() -> Result<()> {
    let bot = Bot::new(1).await?;
    let session = bot.session(0);
    let mut old = Line::open(&bot, 0, None).await?;
    becomes(|| bot.connected()).await?;
    // The first one has a fill and waits for its turn.
    let turn = bot.net.ws_hub.turn.lock().await;
    old.head(11).await?;
    old.fill(&bot.buys(0, 1, 11)?).await?;
    sleep(SOON).await;
    let candidate = format!("0x{:040x}", 0xabc);
    bot.net.cache.write().await.addresses.insert(candidate);
    let mut new = Line::open(&bot, 0, None).await?;
    new.head(11).await?;
    sleep(SOON).await;
    drop(new);
    sleep(SOON).await;
    assert!(!session.is_finished());
    drop(turn);
    let ended = timeout(Duration::from_secs(5), session).await??;
    let e = ended.expect_err("the second connection failed");
    assert!(e.downcast_ref::<chain::WsFault>().is_some(), "{e:#}");
    assert_eq!(bot.decided()?, [(1, "node")]);
    Ok(())
}

/// The connection in use still gets the fills of a wallet that was removed a moment ago. They
/// are of no concern any more, so nothing waits for a header of theirs.
#[tokio::test]
async fn a_removed_wallet_holds_nothing_up() -> Result<()> {
    let bot = Bot::new(1).await?;
    let session = bot.session(0);
    let mut line = Line::open(&bot, 0, None).await?;
    becomes(|| bot.connected()).await?;
    bot.net.cache.write().await.targets.remove(&bot.wallets[1]);
    bot.tip.store(0, SeqCst);
    line.fill(&bot.buys(1, 1, 11)?).await?;
    line.head(12).await?;
    line.fill(&bot.buys(0, 2, 12)?).await?;
    becomes(|| Ok(!bot.decided()?.is_empty())).await?;
    assert_eq!(bot.decided()?, [(2, "node")]);
    assert!(!session.is_finished());
    session.abort();
    Ok(())
}

/// A new connection asks an HTTPS node for the height. If that one is down, the connections
/// in use are no worse for it, and hanging up on them would only lose their fills as well.
#[tokio::test]
async fn a_dead_https_node_never_costs_a_working_connection() -> Result<()> {
    let bot = Bot::new(1).await?;
    let session = bot.session(0);
    let mut line = Line::open(&bot, 0, None).await?;
    becomes(|| bot.connected()).await?;
    line.head(11).await?;
    bot.tip.store(0, SeqCst);
    let candidate = format!("0x{:040x}", 0xabc);
    bot.net.cache.write().await.addresses.insert(candidate);
    for _ in 0..5 {
        let mut second = Line::open(&bot, 0, None).await?;
        assert!(second.ends(Duration::from_secs(5)).await);
    }
    // A late fill of a block that the scan has already needs no header, which could not be
    // had now.
    line.fill(&bot.buys(0, 1, 10)?).await?;
    line.fill(&bot.buys(0, 2, 11)?).await?;
    becomes(|| Ok(bot.decided()? == [(2, "node")])).await?;
    bot.tip.store(10, SeqCst);
    // One that began before that may still fail.
    let mut second = Line::open(&bot, 0, None).await?;
    if second.head(11).await.is_err() || second.ends(SOON).await {
        second = Line::open(&bot, 0, None).await?;
        second.head(11).await?;
    }
    assert!(line.ends(Duration::from_secs(5)).await);
    assert!(!second.ends(SOON).await);
    assert!(!session.is_finished());
    session.abort();
    Ok(())
}

/// Looking up the wallets to watch takes the same lock that the connections use. They have
/// to go on meanwhile: one that already stands in line for the lock would never let go of
/// it, and everything else in the bot would wait for that.
#[tokio::test]
async fn a_look_at_the_wallets_never_stops_the_connection() -> Result<()> {
    let bot = Bot::new(1).await?;
    let session = tokio::spawn({
        let net = bot.net.clone();
        let poll = SOON * 2;
        async move { net.chain_lines(0, Pace { poll, ..QUICK }).await }
    });
    let mut line = Line::open(&bot, 0, None).await?;
    becomes(|| bot.connected()).await?;
    line.head(11).await?;
    // In this order: a fill, another write, and the look at the wallets.
    let busy = bot.net.cache.write().await;
    line.fill(&bot.buys(0, 1, 11)?).await?;
    sleep(SOON / 3).await;
    let write = tokio::spawn({
        let net = bot.net.clone();
        async move { drop(net.cache.write().await) }
    });
    sleep(SOON * 2).await;
    drop(busy);
    timeout(Duration::from_secs(5), write).await??;
    becomes(|| Ok(bot.decided()? == [(1, "node")])).await?;
    session.abort();
    Ok(())
}
