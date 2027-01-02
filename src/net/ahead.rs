//! Has the nodes push the transactions they hear of, for `crate::ahead` to look at.
//!
//! All of it is beside the program's work. It has connections of its own, nothing waits
//! for it, and whatever fails here is tried again later and stops nothing else.
use super::chain::Behind;
use super::socket::Next;
use super::*;
use crate::{
    ahead::{self, Buys, Heard, Leg, Line, Names, Origin, Placed, Spot, State, Watch},
    config::EXCHANGES,
    engine::{Ahead, Early},
    protocol::{Direction, FILLED, Log, Market, Protocol, Side, scalar},
    risk::Risk,
    units::{Amount, hex_height},
};
use futures_util::future::join_all;
use serde_json::{Value, json};
use std::sync::atomic::{AtomicBool, AtomicU64};
use tokio::time::Instant;

/// How the watch paces itself.
pub(super) struct Pace {
    /// Between two looks at the switch, and at what the nodes are doing.
    pub check: Duration,
    /// Between two looks for what is finished.
    pub sweep: Duration,
    /// For a node to answer a subscription.
    pub answer: Duration,
    /// A node that pushes no transaction for this long does not push them.
    pub silent: Duration,
    /// Before such a node is asked again.
    pub again: Duration,
    /// How long the accounts that are looked for are taken as read.
    pub names: Duration,
    /// A pushed transaction without a log for this long did not settle.
    pub lost: Duration,
}
pub(super) const PACE: Pace = Pace {
    check: Duration::from_secs(5),
    sweep: Duration::from_millis(250),
    answer: Duration::from_secs(10),
    silent: Duration::from_secs(45),
    again: Duration::from_secs(600),
    names: Duration::from_secs(1),
    lost: Duration::from_millis(ahead::LOST_MS as u64),
};
/// A connection that held this long was no failure.
const HELD: Duration = Duration::from_secs(30);

/// What a node does, for the page. One that pushes no transactions still says which of
/// them settled.
const PUSHING: &str = "在推送";
const CONNECTING: &str = "连接中";
const WAITING: &str = "已连上，还没有推送";
const UNKNOWN: &str = "不支持订阅待打包交易，只用它的成交日志";
const HASHES: &str = "只推送交易哈希、不推送内容，只用它的成交日志";
const QUIET: &str = "不推送待打包交易，只用它的成交日志";

/// What the connections to the nodes share.
struct Desk {
    watch: Mutex<Watch>,
    /// What each node is doing, and how many transactions it has pushed.
    lines: Vec<(Mutex<String>, AtomicU64)>,
    since: i64,
    /// Whether a pushed buy of a followed account is bought with: `Risk::ahead_buys`, as
    /// it was when last looked at. Whoever buys asks the ledger again.
    acts: AtomicBool,
    /// What was done about those buys since it was last written up.
    buys: Mutex<Buys>,
    /// Whether the ledger may name transactions that an order was made for and that are
    /// not known to have settled: see `ahead::unsettled`.
    waits: AtomicBool,
}
impl Desk {
    fn say(&self, node: usize, state: impl Into<String>) {
        *self.lines[node]
            .0
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = state.into();
    }
    fn watch(&self) -> std::sync::MutexGuard<'_, Watch> {
        self.watch.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// What a connection waits for beside messages.
#[derive(Clone, Copy)]
enum Wait {
    /// The next pushed transaction, until then.
    Push(Instant),
    /// The time to ask the node again for what it does not push.
    Again(Instant),
}

impl Network {
    /// Runs for as long as the program does.
    pub(super) async fn ahead_loop(&self) -> Result<()> {
        self.ahead_with(&PACE).await
    }
    pub(super) async fn ahead_with(&self, pace: &Pace) -> Result<()> {
        // An order may have been made before the watch was turned off, or before the
        // program was started again.
        let mut waits = true;
        loop {
            if !self.ahead_wanted().await {
                if waits {
                    waits = self.ahead_settle().await;
                }
                sleep(pace.check).await;
                continue;
            }
            waits = true;
            let known = self.db.run(|c| ahead::Known::load(c)).await;
            let nodes = self.http.bsc_ws.len();
            if nodes == 0 {
                sleep(pace.check).await;
                continue;
            }
            let desk = Desk {
                watch: Mutex::new(
                    Watch::with(known.unwrap_or_default())
                        .gives_up_after(pace.lost.as_millis() as i64),
                ),
                lines: (0..nodes).map(|_| Default::default()).collect(),
                since: now(),
                acts: AtomicBool::new(self.ahead_acts().await),
                buys: Mutex::default(),
                waits: AtomicBool::new(true),
            };
            tokio::select! {
                _ = join_all((0..nodes).map(|node| self.ahead_node(node, &desk, pace))) => {}
                _ = self.ahead_keep(&desk, pace) => {}
                _ = self.ahead_unwanted(pace) => {}
            }
        }
    }
    /// Whether the watch is turned on. A ledger that cannot be read leaves it off.
    async fn ahead_wanted(&self) -> bool {
        let wanted = self.db.run(|c| Risk::watches_ahead(c)).await;
        wanted.unwrap_or(false)
    }
    /// Looks up whether the transactions that orders were made for have settled. That
    /// waits for the disk: it can turn the buying off. Says whether to look again.
    async fn ahead_settle(&self) -> bool {
        let cfg = self.cfg.clone();
        let left = self.db.atomic(move |c| ahead::unsettled(c, &cfg, now()));
        left.await.unwrap_or_else(|e| {
            eprintln!("提前下单：没能核对依据的交易有没有上链，稍后再查：{e:#}");
            true
        })
    }
    /// Whether pushed buys are bought with. A ledger that cannot be read leaves that off.
    async fn ahead_acts(&self) -> bool {
        let acts = self.db.run(|c| Risk::buys_ahead(c)).await;
        acts.unwrap_or(false)
    }
    /// Ends once the watch is turned off.
    async fn ahead_unwanted(&self, pace: &Pace) {
        loop {
            sleep(pace.check).await;
            if !self.ahead_wanted().await {
                return;
            }
        }
    }
    /// Writes up now and then what is finished and what the nodes are doing.
    ///
    /// The ledger has one writer, which the decisions share. So this comes seldom, all of
    /// it at once, and without waiting for the disk: what is lost of it with a power cut
    /// is only what was seen.
    async fn ahead_keep(&self, desk: &Desk, pace: &Pace) {
        let mut told: Option<Instant> = None;
        let mut done = ahead::Done::default();
        loop {
            sleep(pace.sweep).await;
            done.add(desk.watch().sweep(now()));
            if told.is_some_and(|told| told.elapsed() < pace.check) {
                continue;
            }
            told = Some(Instant::now());
            desk.acts.store(self.ahead_acts().await, Ordering::Relaxed);
            // Taken in one statement: the lock is not held while anything is waited for.
            done.buys =
                std::mem::take(&mut *desk.buys.lock().unwrap_or_else(PoisonError::into_inner));
            if desk.waits.load(Ordering::Relaxed) {
                // An order that is made while this runs sets it again.
                desk.waits.store(false, Ordering::Relaxed);
                if self.ahead_settle().await {
                    desk.waits.store(true, Ordering::Relaxed);
                }
                desk.acts.store(self.ahead_acts().await, Ordering::Relaxed);
            }
            let lines = desk.lines.iter().zip(self.http.bsc_ws.iter());
            let lines = lines.map(|((state, pushes), url)| Line {
                host: http::host(url),
                state: state.lock().unwrap_or_else(PoisonError::into_inner).clone(),
                pushes: pushes.load(Ordering::Relaxed),
            });
            let state = State {
                since: desk.since,
                at: now(),
                lines: lines.collect(),
            };
            let (cfg, done) = (self.cfg.clone(), std::mem::take(&mut done));
            let stored = self.db.aside(move |c| {
                ahead::store(c, &cfg, &done, now())?;
                db::put(c, ahead::STATE, &state)
            });
            if let Err(e) = stored.await {
                eprintln!("提前看：没能写下看到的交易，继续：{e:#}");
            }
        }
    }
    /// Keeps one node connected.
    async fn ahead_node(&self, node: usize, desk: &Desk, pace: &Pace) {
        let mut failures = 0;
        loop {
            desk.say(node, CONNECTING);
            let began = Instant::now();
            let ended = self.ahead_session(node, desk, pace).await;
            if began.elapsed() >= HELD {
                failures = 0;
            }
            if let Err(e) = ended {
                desk.say(node, format!("连接失败：{}", clip(&format!("{e:#}"), 60)));
                // From half a second on, like the other connections.
                backoff(&mut failures).await;
            }
        }
    }
    /// One connection, until it fails or it is time to ask the node again for what it
    /// did not push.
    async fn ahead_session(&self, node: usize, desk: &Desk, pace: &Pace) -> Result<()> {
        let mut ws = socket::connect(self.http.bsc_ws[node].clone(), false, None).await?;
        let ask = |id: u64, method: &str, params: Value| json!({"id":id,"method":method,"params":params,"jsonrpc":"2.0"});
        socket::send(&mut ws, ask(1, "eth_chainId", json!([]))).await?;
        socket::send(
            &mut ws,
            ask(2, "eth_subscribe", json!(["newPendingTransactions", true])),
        )
        .await?;
        // Every fill of the exchanges, whoever made it: a transaction is only known to
        // be one of the venue's once its logs have come.
        let fills = json!({"address":EXCHANGES,"topics":[*FILLED]});
        socket::send(&mut ws, ask(3, "eth_subscribe", json!(["logs", fills]))).await?;
        let (mut pushes, mut logs) = (String::new(), String::new());
        let (mut chain, mut refused) = (false, false);
        let answered = tokio::time::timeout(pace.answer, async {
            // Until the node has said which chain it is of and has answered both
            // subscriptions.
            let all = |chain: bool, refused: bool, pushes: &str, logs: &str| {
                chain && (refused || !pushes.is_empty()) && !logs.is_empty()
            };
            while !all(chain, refused, &pushes, &logs) {
                let never = std::future::pending::<std::convert::Infallible>();
                let v = match socket::next_any(&mut ws, never).await? {
                    Next::Message(v) => v,
                    Next::Woken(never) => match never {},
                };
                match v["id"].as_u64() {
                    Some(1) => {
                        let id = scalar(&v["result"]).and_then(|id| hex_height(&id));
                        ensure!(id.ok() == Some(56), "WSS 链 ID 不符");
                        chain = true;
                    }
                    // A node that does not offer the subscription answers with an error.
                    // Its logs are of use all the same.
                    Some(2) => match v["result"].as_str() {
                        Some(sub) if !sub.is_empty() => pushes = sub.to_owned(),
                        _ => refused = true,
                    },
                    Some(3) => {
                        logs = scalar(&v["result"]).unwrap_or_default();
                        ensure!(!logs.is_empty(), "订阅被拒绝");
                    }
                    _ => {}
                }
            }
            Ok(())
        });
        answered
            .await
            .map_err(|_| anyhow::anyhow!("订阅确认超时"))
            .flatten()?;
        desk.watch().hears(node, now());
        let mut wait = match refused {
            true => {
                desk.say(node, UNKNOWN);
                Wait::Again(Instant::now() + pace.again)
            }
            false => {
                desk.say(node, WAITING);
                Wait::Push(Instant::now() + pace.silent)
            }
        };
        let mut names = Names::default();
        let mut named: Option<Instant> = None;
        let mut pushing = false;
        loop {
            let (Wait::Push(until) | Wait::Again(until)) = wait;
            // An answer that refuses something, such as the end of a subscription, is
            // no reason to give the connection up.
            let v = match socket::next_any(&mut ws, tokio::time::sleep_until(until)).await? {
                Next::Message(v) => v,
                Next::Woken(()) => match wait {
                    // Its logs are of use all the same.
                    Wait::Push(_) => {
                        desk.say(node, QUIET);
                        pushing = false;
                        wait = Wait::Again(Instant::now() + pace.again);
                        continue;
                    }
                    Wait::Again(_) => return Ok(()),
                },
            };
            if v["method"] != "eth_subscription" {
                continue;
            }
            let at = now();
            if named.is_none_or(|read| read.elapsed() >= pace.names) {
                named = Some(Instant::now());
                let cache = self.cache.read().await;
                if cache.targets != names.accounts {
                    names = Names::of(&cache.targets);
                }
            }
            let sub = v["params"]["subscription"].as_str().unwrap_or_default();
            let result = &v["params"]["result"];
            if sub == pushes {
                if result.is_string() {
                    // Only the hash: nothing can be read from that.
                    if matches!(wait, Wait::Push(_)) {
                        desk.say(node, HASHES);
                        pushing = false;
                        wait = Wait::Again(Instant::now() + pace.again);
                        socket::send(&mut ws, ask(4, "eth_unsubscribe", json!([pushes]))).await?;
                    }
                    continue;
                }
                desk.lines[node].1.fetch_add(1, Ordering::Relaxed);
                if !std::mem::replace(&mut pushing, true) {
                    desk.say(node, PUSHING);
                }
                wait = Wait::Push(Instant::now() + pace.silent);
                let Some(heard) = ahead::heard(result) else {
                    continue;
                };
                let mine = names.mentioned(heard.input);
                if !mine && !desk.watch().knows(&heard.route()) {
                    continue;
                }
                let Some(legs) = ahead::legs(heard.input) else {
                    continue;
                };
                let mut placed = vec![];
                if mine {
                    let cache = self.cache.read().await;
                    for leg in legs.iter().filter(|leg| names.accounts.contains(&leg.who)) {
                        let market = cache.tokens.get(&leg.token);
                        let Some(m) = market.and_then(|id| cache.markets.get(id)) else {
                            continue;
                        };
                        let Some(&dir) = m.tokens.get(&leg.token) else {
                            continue;
                        };
                        placed.push(Placed {
                            spot: Spot {
                                wallet: leg.who.clone(),
                                market: m.id.clone(),
                                dir,
                                side: leg.side,
                            },
                            taker: leg.taker,
                            qty: leg.qty,
                            cash: leg.cash,
                            least: (m.min_qty, m.min_value),
                            asks: match leg.side {
                                Side::Buy => ahead::asks(cache.books.get(&m.id), dir),
                                Side::Sell => None,
                            },
                        });
                    }
                }
                let fresh = desk.watch().pushed(&heard, placed, at, node);
                if fresh && mine && desk.acts.load(Ordering::Relaxed) {
                    self.ahead_buy(desk, result, &heard, &legs, &names, at)
                        .await;
                }
            } else if sub == logs {
                // A node that drops a subscription pushes an empty result.
                let Ok(log) = serde_json::from_value::<Log>(result.clone()) else {
                    anyhow::bail!("订阅推送的日志无效");
                };
                // One that the chain took back does not read as a fill.
                let (Ok((token, side, qty, cash)), Ok((_, index))) = (log.moved(), log.order())
                else {
                    continue;
                };
                let stamp = log.block_timestamp.as_deref();
                let from = Origin {
                    node,
                    index,
                    stamp: stamp
                        .and_then(|time| hex_height(time).ok())
                        .map(|seconds| seconds as i64 * 1000),
                };
                let tx = log.transaction_hash.to_ascii_lowercase();
                let owner = log.owner().ok().filter(|o| names.accounts.contains(o));
                let mut fill = None;
                if let Some(wallet) = owner {
                    let cache = self.cache.read().await;
                    let market = cache.tokens.get(&token);
                    let m = market.and_then(|id| cache.markets.get(id));
                    let m = m.filter(|m| log.address.eq_ignore_ascii_case(&m.exchange));
                    if let Some((m, &dir)) = m.and_then(|m| Some((m, m.tokens.get(&token)?))) {
                        fill = Some(Placed {
                            spot: Spot {
                                wallet,
                                market: m.id.clone(),
                                dir,
                                side,
                            },
                            taker: log.taker_leg(),
                            qty,
                            cash,
                            least: (m.min_qty, m.min_value),
                            asks: match side {
                                Side::Buy => ahead::asks(cache.books.get(&m.id), dir),
                                Side::Sell => None,
                            },
                        });
                    }
                }
                desk.watch().logged(&tx, fill, at, from);
            }
        }
    }
}

/// The buys of one followed account on one side of a market, in one pushed transaction.
struct Wanted {
    wallet: String,
    market: Market,
    book: Option<Book>,
    dir: Direction,
    taker: bool,
    qty: Amount,
    cash: Amount,
    orders: Vec<String>,
}
impl Network {
    /// Has the engine buy with the followed accounts whose buys the transaction `pushed`
    /// holds, which the watch has just taken as new and as one of the venue's: see
    /// `Engine::ingest_ahead`. Nothing waits for this but the connection it came over.
    async fn ahead_buy(
        &self,
        desk: &Desk,
        pushed: &Value,
        heard: &Heard<'_>,
        legs: &[Leg],
        names: &Names,
        at: i64,
    ) {
        let note = |why: Option<&str>| {
            let mut buys = desk.buys.lock().unwrap_or_else(PoisonError::into_inner);
            buys.note(why);
        };
        let mut wanted = BTreeMap::<(String, String, Direction), Wanted>::new();
        let mut sold = BTreeSet::<(String, String)>::new();
        {
            let cache = self.cache.read().await;
            for leg in legs.iter().filter(|leg| names.accounts.contains(&leg.who)) {
                let market = cache.tokens.get(&leg.token);
                let Some(m) = market.and_then(|id| cache.markets.get(id)) else {
                    continue;
                };
                let Some(&dir) = m.tokens.get(&leg.token) else {
                    continue;
                };
                if leg.side == Side::Sell {
                    sold.insert((leg.who.clone(), m.id.clone()));
                    continue;
                }
                // Only the older kind of exchange gives an order this name, and only
                // its settlements are laid out as `ahead::legs` reads them.
                if m.protocol != Protocol::Legacy {
                    continue;
                }
                let key = (leg.who.clone(), m.id.clone(), dir);
                let w = wanted.entry(key).or_insert_with(|| Wanted {
                    wallet: leg.who.clone(),
                    market: m.clone(),
                    book: cache.books.get(&m.id).cloned(),
                    dir,
                    taker: false,
                    qty: Amount(0),
                    cash: Amount(0),
                    orders: vec![],
                });
                w.taker |= leg.taker;
                w.qty = Amount(w.qty.0.saturating_add(leg.qty.0));
                w.cash = Amount(w.cash.0.saturating_add(leg.cash.0));
                if let Some(name) = ahead::order_name(&leg.order, &m.exchange)
                    && !w.orders.contains(&name)
                {
                    w.orders.push(name);
                }
            }
        }
        // An account that buys and sells in one settlement is not going one way.
        wanted.retain(|(wallet, market, _), _| {
            let both = sold.contains(&(wallet.clone(), market.clone()));
            if both {
                note(Some("同一笔交易里对方也在卖"));
            }
            !both
        });
        if wanted.is_empty() {
            return;
        }
        // Anyone can have a node push a transaction that names one of the venue's
        // addresses as its sender. Only who holds that address's key can sign it. The
        // simulated ledger, which risks nothing, takes the node's word.
        #[cfg(feature = "exchange")]
        if ahead::signer(pushed).as_deref() != Some(heard.from.as_str()) {
            for _ in 0..wanted.len() {
                note(Some("交易的签名和发送地址对不上"));
            }
            return;
        }
        #[cfg(not(feature = "exchange"))]
        let _ = pushed;
        let (engine, tx) = (self.engine.clone(), heard.tx.clone());
        let can_trade = self.http.has_api();
        let job = move |c: &Connection| {
            let mut all = Vec::with_capacity(wanted.len());
            for w in wanted.values() {
                let t = now();
                // What the ledger holds of the account is behind: the order would be
                // sized on a holding that is not the account's.
                if Behind::now(c, &engine.cfg, &w.market.id, &w.wallet, can_trade, t)?.any() {
                    all.push(Early::Left("这个账号的链上记录还没追上"));
                    continue;
                }
                let seen = Ahead {
                    tx: &tx,
                    wallet: &w.wallet,
                    dir: w.dir,
                    taker: w.taker,
                    qty: w.qty,
                    cash: w.cash,
                    orders: &w.orders,
                };
                all.push(engine.ingest_ahead(c, &seen, &w.market, w.book.as_ref(), at, t)?);
            }
            Ok(all)
        };
        // Like a fill that can be traded on: before everything that waits for the ledger.
        // An order it makes waits for the disk with its send marker, and so does this.
        match self.db.urgent_unsynced(job).await {
            Ok(all) => {
                let mut made = false;
                for early in all {
                    match early {
                        Early::Bought(_) => {
                            made = true;
                            note(None);
                        }
                        Early::Left(why) => note(Some(why)),
                    }
                }
                if made {
                    desk.waits.store(true, Ordering::Relaxed);
                }
            }
            Err(e) => {
                // The engine may have noted a waiting exit that was then rolled back.
                self.engine.mark_exits_dirty();
                eprintln!("提前下单：没能处理这笔推送，继续：{e:#}");
            }
        }
    }
}

#[cfg(test)]
mod tests;
