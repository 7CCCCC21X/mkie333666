//! One confirmed cursor for USDT and backfill. Only new, contiguous WS fills are eligible to trade.
use super::{
    Network, WsHub, backoff,
    http::{ReadClients, host},
    many::{balance_answers, balance_calls},
    socket,
};
use crate::{
    check::{recover_command, resume_command},
    config::{Config, EXCHANGES, MULTICALL, PREDICT_EXCHANGE, USDT},
    db,
    engine::{Hold, Observation, brief, source_faults},
    monitor::{Balances, Graph, Tracker},
    protocol::{
        FILLED, Log, ORDERS_MATCHED, Protocol, Side, TRANSFER, Transfer, scalar, topic_address,
    },
    units::*,
};
use anyhow::{Context, Result, bail, ensure};
use futures_util::{FutureExt, StreamExt, future::BoxFuture, stream, stream::BoxStream};
use rusqlite::Connection;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::{
    sync::Notify,
    time::{MissedTickBehavior, interval, sleep, sleep_until},
};

const MAX_INBOX_BACKLOG: usize = 8192;

/// Every public node gives the logs of about this many of the newest blocks. PublicNode
/// goes back about 10,000 (75 minutes), 48 Club 250.
const SERVED_BLOCKS: u64 = 250;
/// Balances are audited only this close to the newest confirmed block: a full node keeps
/// the state of its newest 128 blocks. While the scan catches up, an audit waits.
const AUDIT_DEPTH: u64 = 64;
/// Why a round that was open when the confirmed record began is not traded.
const RECORDED_LATE: &str = "开始记录时市场已开，目标初始仓位不完整";
/// Why a round is frozen when a fill that was already acted on is no longer on the chain:
/// what is known of that account's shares is wrong.
const REVOKED: &str = "被跟账号的一笔成交已被链撤销";
/// Set in the ledger by the operator's `recover`: the scan may lift a reorganisation stop.
const RECOVER: &str = "recover";
/// The kind of the alerts that say where the confirmed record goes on after a break.
pub(crate) const RECORD: &str = "链上记录";
/// The record is behind once its newest block is this old. A confirmed block is a few
/// seconds old when it is recorded, and after a short outage the record is back in seconds.
pub(crate) const RECORD_LATE_MS: i64 = 60_000;
/// It keeps up again once its newest block is this new.
const RECORD_CURRENT_MS: i64 = 20_000;
/// The record is compared with what it was this long ago, to tell how it gets on.
const RECORD_SPAN_MS: i64 = 60_000;
/// The first time it is compared this soon, and the first time after it has fallen
/// behind: the alert waits half a minute, and it should say whether the record catches
/// up by itself.
const RECORD_FIRST_MS: i64 = 20_000;
/// The record is as far as the node asked first while a round found it so this short a
/// while ago. The scan looks every second or two.
const RECORD_LEVEL_MS: i64 = 10_000;
/// No node has got as far as the record.
const NODE_BEHIND: &str = "当前节点落后于账本";
/// Why a round fails when a fill the realtime feed has acted on cannot be looked up: no node
/// that answers has the block the round ends in. The next round asks again.
const NO_NODE_ON_CHAIN: &str = "没有与本轮区块一致的节点可核对实时成交";
/// Why the scan stands still after a reorganisation stop. No retry ends that.
pub(super) const REORG_STOP: &str = "链重组停机中，等待人工解除";
/// How long the scan puts up with what the nodes say about its checkpoint before it acts.
#[derive(Clone, Copy)]
pub(super) struct Patience {
    /// They refuse the logs of the next block while they serve those of the newest one. The
    /// scan then leaves the refused blocks out and starts again from the newest.
    pub refused: Duration,
    /// None of them has the checkpoint's block any more. The chain was reorganised below
    /// it, so everything stops. Until then the scan only fails, and nothing is opened.
    pub replaced: Duration,
    /// The rounds go through and the record stays at one block. A node can go on answering
    /// while it takes in no more blocks. The scan then looks for a node that is further.
    /// A block comes twice a second.
    pub stalled: Duration,
}
const PATIENCE: Patience = Patience {
    refused: Duration::from_secs(300),
    replaced: Duration::from_secs(60),
    stalled: Duration::from_secs(15),
};
/// What a round of the confirmed scan found out, even one that failed after that.
#[derive(Default)]
pub(super) struct Found {
    /// A node has shown the checkpoint's block.
    stood: bool,
    /// The round ended with the record at the newest confirmed block of the node that is
    /// asked first: when that block was made, in milliseconds.
    level: Option<i64>,
    /// The round asked for the logs of its blocks. One that failed before that did not
    /// fail for how many it asked for.
    asked: bool,
}
/// How many balances the scan reads with one request.
const BALANCES_AT_ONCE: usize = 100;
/// How often a read of the scan is made again when a node says that it is asked too often.
const LIMIT_TRIES: usize = 3;
/// A read of the confirmed scan, by `$net`. When it fails while a node says that it is
/// asked too often, it is made again: the request then waits for that node, if the node says
/// to wait no longer than a request waits, and the round goes on from where it was. The
/// round used to fail, and the next one asked again for all that this one had read. Under a
/// limit that comes back every few seconds, most requests went to rounds that came to
/// nothing, and the more a round reads, the more it would lose. Meanwhile the source is
/// down, as it was when the round failed: whether to buy is decided by that, and nothing
/// is bought on a node that does not answer. The end of the round sets it right.
///
/// A macro, because a function that took the read as a closure would return a future that
/// cannot be shown to be `Send`, and the network runs in a task of its own.
macro_rules! patient {
    ($net:expr, $read:expr) => {{
        let mut tries = 0;
        loop {
            let told = $net.http.limits_told();
            match $read.await {
                Err(e) if tries < LIMIT_TRIES && $net.http.limits_told() != told => {
                    tries += 1;
                    $net.health_of("BSC RPC", Err(format!("{e:#}"))).await?;
                }
                done => break done,
            }
        }
    }};
}
/// How many blocks a round of the confirmed scan asks for. A round takes about as many
/// requests whatever it reads, and public nodes count the requests. One that is asked too
/// often allows fewer of them than rounds of `near` blocks take to keep up with the chain,
/// so a record that is behind asks for more with each round.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Reach {
    /// What the next round asks for.
    pub size: u64,
    /// The most while the record keeps up: `maxBlockRange`. A node is taken to give that.
    near: u64,
    /// The most while it is behind: `catchUpBlockRange`, and no less than `near`.
    far: u64,
    /// No round that asked for more than `near` has failed since the record last kept up.
    /// The size doubles then. After such a failure it grows by one block a round, as it
    /// always has up to `near`: the node may give less than it was just asked for, and each
    /// round that finds that out again fails, which stops buying for a moment.
    unrefused: bool,
}
impl Reach {
    pub(super) fn new(cfg: &Config) -> Self {
        let near = cfg.max_block_range;
        Self {
            size: near,
            near,
            far: cfg.catch_up_block_range.max(near),
            unrefused: true,
        }
    }
    /// A round went through. `level` when the record is at the newest confirmed block,
    /// `behind` when blocks are still waiting. Neither while a connection keeps the scan
    /// at a block for a moment: that says nothing of what the nodes give.
    pub(super) fn went(&mut self, level: bool, behind: bool) {
        if level {
            self.size = (self.size + 1).min(self.near);
            self.unrefused = true;
        } else if behind {
            let more = if self.size >= self.near && self.unrefused {
                self.size * 2
            } else {
                self.size + 1
            };
            self.size = more.min(self.far);
        }
    }
    /// A round failed after it had asked for logs, and no node said meanwhile that it is
    /// asked too often. Nothing says whether it asked for too much, so the next asks for
    /// half. Above `near` the size does not go below it: a node is taken to give that.
    pub(super) fn refused(&mut self) {
        if self.size > self.near {
            self.unrefused = false;
            self.size = (self.size / 2).max(self.near);
        } else {
            self.size = (self.size / 2).max(1);
        }
    }
}
/// How the record got on over the last while, for the person who reads that it is behind.
#[derive(Clone, Copy, Default, PartialEq, Eq, Debug)]
enum Progress {
    /// Not compared yet.
    #[default]
    Unknown,
    /// It is at the same block.
    Standing,
    /// It goes on, and no faster than the chain does.
    Losing,
    /// It goes on faster than the chain does.
    Gaining,
}
impl Progress {
    fn told(self) -> &'static str {
        match self {
            Self::Unknown => "",
            Self::Standing => "，没有在前进",
            Self::Losing => "，在前进，但比出块慢",
            Self::Gaining => "，正在追赶",
        }
    }
}
/// What one look at the record found. See [`RecordWatch::look`].
pub(super) struct Look {
    /// How far behind the record is and how it gets on, when it is behind.
    pub state: std::result::Result<(), String>,
    /// Set when this look compared the record with what it was a while ago: the blocks it
    /// has gone on by since, and how many milliseconds ago that was. The chain makes about
    /// two blocks a second.
    pub went: Option<(u64, i64)>,
}
/// Watches whether the confirmed record keeps up with the chain.
#[derive(Default)]
pub(super) struct RecordWatch {
    /// Whether the record counted as behind at the last look.
    behind: bool,
    /// The record as it was when it was last compared, and when that was.
    mark: Option<(Head, i64)>,
    progress: Progress,
}
impl RecordWatch {
    /// Whether the record keeps up at time `t`, and if not, how far behind it is and why,
    /// as far as that shows. Between the two limits it stays what it was. `level` is when a
    /// round last found the record at the newest confirmed block of the node asked first.
    /// If that was just now, the node is no further than the record: the node is behind,
    /// or this machine's clock is wrong. Else the record is behind the node, because its
    /// rounds fail, take too long or do not come back, and the words say how it gets on.
    pub(super) fn look(&mut self, head: &Head, level: i64, t: i64) -> Look {
        let lag = t.saturating_sub(head.time);
        let was = self.behind;
        self.behind = lag > RECORD_LATE_MS || self.behind && lag > RECORD_CURRENT_MS;
        if self.behind && !was {
            // How it got on while it kept up says nothing of how it gets on now: a record
            // that has just stopped would be told as one that goes on. Compared anew from
            // here, soon enough for the alert.
            self.mark = None;
            self.progress = Progress::Unknown;
        }
        let mut went = None;
        let span = match self.progress {
            Progress::Unknown => RECORD_FIRST_MS,
            _ => RECORD_SPAN_MS,
        };
        match &self.mark {
            Some((old, at)) if t - at >= span => {
                self.progress = if head.height <= old.height {
                    Progress::Standing
                } else if head.time - old.time > t - at {
                    // Its newest block is later by more than the clock is.
                    Progress::Gaining
                } else {
                    Progress::Losing
                };
                went = Some((head.height.saturating_sub(old.height), t - at));
                self.mark = Some((head.clone(), t));
            }
            Some(_) => {}
            None => self.mark = Some((head.clone(), t)),
        }
        if !self.behind {
            return Look {
                state: Ok(()),
                went,
            };
        }
        let how = if t.saturating_sub(level) <= RECORD_LEVEL_MS {
            "，节点自己也只到这里：节点落后，或本机时间不准"
        } else {
            self.progress.told()
        };
        let state = Err(format!(
            "落后 {}，最新确认的区块是 {} 的（区块 {}）{how}",
            super::lasted(lag),
            clock_seconds(head.time),
            head.height
        ));
        Look { state, went }
    }
}
/// How often a stopped scan looks whether the operator has asked to `recover`.
const STOPPED_POLL: Duration = Duration::from_secs(2);
/// No node that answers has the block of the checkpoint, at this height.
#[derive(Debug)]
struct Replaced(u64);
impl std::fmt::Display for Replaced {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "记录到的区块 {} 已不在链上", self.0)
    }
}
impl std::error::Error for Replaced {}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Head {
    pub height: u64,
    pub hash: String,
    pub time: i64,
}
/// Blocks the confirmed scan had to leave out: those after `from`, the last one it had
/// read, up to and including `to`, the one it started again from.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Gap {
    pub from: Head,
    pub to: Head,
}
impl Gap {
    fn key(&self) -> String {
        format!("scan_gap:{:012}", self.to.height)
    }
}
/// The gaps in the confirmed record, the newest first.
fn gaps(c: &Connection) -> Result<Vec<Gap>> {
    c.prepare_cached(
        "SELECT value FROM kv WHERE key>'scan_gap:' AND key<'scan_gap;' ORDER BY key DESC",
    )?
    .query_map([], |r| r.get::<_, String>(0))?
    .map(|row| Ok(serde_json::from_str(&row?)?))
    .collect()
}
/// The time from which the confirmed record has no gap up to now. A round that was open
/// then lacks the fills before it. `None` before the first baseline.
pub(super) fn recorded_since(c: &Connection) -> Result<Option<i64>> {
    let first = db::get::<i64>(c, "first_snapshot")?;
    let last = gaps(c)?.first().map(|g| g.to.time);
    Ok(first.max(last))
}
/// Whether the confirmed scan has read every block of the time from `start` to `end`.
pub fn recorded(c: &Connection, start: i64, end: i64) -> Result<bool> {
    Ok(db::get::<Head>(c, "head")?.is_some_and(|h| h.time >= end)
        && db::get::<i64>(c, "first_snapshot")?.is_some_and(|t| t < start)
        && gaps(c)?
            .iter()
            .all(|g| g.from.time >= end || g.to.time < start))
}
pub(super) fn height(n: u64) -> String {
    format!("0x{n:x}")
}
/// Waits between asks for an announced block the HTTPS node has not seen yet, 620 ms in all.
pub(super) const ANNOUNCED_RETRY_MS: [u64; 5] = [20, 40, 80, 160, 320];
/// A WebSocket session that has lasted this long was working: when it drops, the same
/// node is tried again first.
const SESSION_SETTLED: Duration = Duration::from_secs(30);
/// How a session keeps up with the wallets to watch.
#[derive(Clone, Copy)]
pub(super) struct Pace {
    /// How often it looks whether they have changed.
    pub poll: Duration,
    /// How long a new connection may take to confirm its subscriptions, and a second one to
    /// push something after that. A block comes twice a second.
    pub answer: Duration,
}
const PACE: Pace = Pace {
    poll: Duration::from_secs(10),
    answer: Duration::from_secs(12),
};
/// A node that has failed this often in a row to take a second connection next to the one in
/// use may not allow two. The session then ends for a new one: wallets added since would
/// never be watched otherwise.
const REFUSED_LINES: u32 = 3;
/// An error of the WebSocket node itself: it could not be reached, refused the
/// subscriptions or dropped them. Only these move the feed to the next WebSocket node.
/// Shown as the error it wraps.
#[derive(Debug)]
pub(super) struct WsFault(anyhow::Error);
impl std::fmt::Display for WsFault {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:#}", self.0)
    }
}
impl std::error::Error for WsFault {}
fn ws_fault(e: anyhow::Error) -> anyhow::Error {
    anyhow::Error::new(WsFault(e))
}
/// The WebSocket node to use after a session on `node` ended. Only a node that failed
/// itself before its session had settled is left for the next one. A session that
/// worked for a while and dropped, or that an HTTPS or processing error ended, starts
/// again on the same node.
pub(super) fn next_ws_node(node: usize, nodes: usize, fault: bool, settled: bool) -> usize {
    if fault && !settled {
        (node + 1) % nodes
    } else {
        node
    }
}
/// Block time to the millisecond. Since BEP-520 a BSC header keeps the millisecond
/// part of its timestamp in `mixHash`. Any other value there means whole seconds.
pub(super) fn block_ms(r: &Value, seconds: u64) -> i64 {
    let millis = r["mixHash"]
        .as_str()
        .and_then(|h| h.strip_prefix("0x"))
        .filter(|h| h.len() == 64 && h[..61].bytes().all(|b| b == b'0'))
        .and_then(|h| u16::from_str_radix(&h[61..], 16).ok())
        .filter(|ms| *ms < 1000)
        .unwrap_or(0);
    seconds as i64 * 1000 + i64::from(millis)
}
/// The header of a block that a WebSocket log has just announced.
#[derive(Clone, Debug)]
pub(super) struct Announced {
    pub head: Head,
    /// Block time to the millisecond, see `block_ms`. `head.time` keeps whole seconds.
    pub block_ms: i64,
    /// Local time once the header had been checked.
    pub ready_ms: i64,
    /// Asks that came back empty because the HTTPS node had not seen the block yet.
    pub misses: u32,
}
/// A header as a node gives it, from `eth_getBlockByNumber` or a `newHeads` push, with
/// the block time to the millisecond.
pub(super) fn parse_header(r: &Value) -> Result<(Head, i64)> {
    let hash = scalar(&r["hash"])?.to_ascii_lowercase();
    ensure!(hex(&hash, 32), "区块头不一致");
    let n = hex_height(&scalar(&r["number"])?)?;
    let time = hex_height(&scalar(&r["timestamp"])?)?;
    ensure!(time < 100_000_000_000, "区块时间错误");
    let head = Head {
        height: n,
        hash,
        time: time as i64 * 1000,
    };
    Ok((head, block_ms(r, time)))
}
/// Whether a node's answer names the block with this hash.
fn named(header: &Value, hash: &str) -> bool {
    parse_header(header).is_ok_and(|(head, _)| head.hash.eq_ignore_ascii_case(hash))
}
/// The headers of recent blocks, by height and hash: pushed by any WebSocket node,
/// or fetched over HTTPS when a fill came before its push. Every fill of a block uses
/// the one with its own block hash.
#[derive(Default)]
pub(super) struct Heads(BTreeMap<(u64, String), Announced>);
impl Heads {
    /// About two minutes of blocks. Only the newest few are ever looked up.
    const KEEP: usize = 256;
    pub(super) fn get(&self, n: u64, hash: &str) -> Option<Announced> {
        self.0.get(&(n, hash.to_owned())).cloned()
    }
    pub(super) fn keep(&mut self, block: Announced) {
        self.0
            .insert((block.head.height, block.head.hash.clone()), block);
        while self.0.len() > Self::KEEP {
            self.0.pop_first();
        }
    }
}
/// A fill that waits for the header of its block `n`: the block hash it names, since when
/// it has been its turn, and the subscription that pushes headers.
struct Wait<'a> {
    node: usize,
    n: u64,
    hash: Option<&'a str>,
    since: i64,
    heads_sub: &'a str,
}
/// A `newHeads` push, read at `seen`. One that cannot be read is the node's fault, as a
/// log that cannot be read is: PublicNode pushes an empty result when it drops a
/// subscription.
fn pushed(message: &Value, seen: i64) -> Result<Announced> {
    let (head, block_ms) = parse_header(&message["params"]["result"])
        .map_err(|_| ws_fault(anyhow::anyhow!("订阅推送的区块头无效")))?;
    Ok(Announced {
        head,
        block_ms,
        ready_ms: seen,
        misses: 0,
    })
}
/// The next message of a session's socket stream, which only ends with the socket.
fn read(next: Option<Result<Value>>) -> Result<Value> {
    next.unwrap_or_else(|| Err(anyhow::anyhow!("WebSocket 连接断开")))
}
/// The block of a pushed header or log.
fn pushed_block(message: &Value) -> Option<u64> {
    let result = &message["params"]["result"];
    let number = result["blockNumber"]
        .as_str()
        .or(result["number"].as_str())?;
    hex_height(number).ok()
}
/// The id of a pushed log.
fn pushed_id(message: &Value) -> Option<String> {
    let log = serde_json::from_value::<Log>(message["params"]["result"].clone());
    log.ok().and_then(|log| log.id().ok())
}
/// Whom a connection to a WebSocket node is subscribed for. It stays the same for as long
/// as the connection lasts.
#[derive(Clone, PartialEq)]
struct Watched {
    targets: BTreeSet<String>,
    addresses: BTreeSet<String>,
    /// Whether a Predict v2 market is listed.
    predict: bool,
}
impl Watched {
    /// What to subscribe to: the fills of the targets, then the transfers of the addresses.
    fn filters(&self) -> Vec<Value> {
        let topics = |of: &BTreeSet<String>| {
            let topics = of.iter().map(|x| topic_address(x));
            topics.collect::<Vec<_>>()
        };
        let mut filters = vec![];
        for owners in topics(&self.targets).chunks(64) {
            filters.push(json!({"address":EXCHANGES,"topics":[*FILLED,null,owners]}));
        }
        if self.predict {
            filters.push(json!({"address":PREDICT_EXCHANGE,"topics":[*ORDERS_MATCHED]}));
        }
        for seeds in topics(&self.addresses).chunks(64) {
            filters.push(json!({"address":USDT,"topics":[*TRANSFER,seeds]}));
            filters.push(json!({"address":USDT,"topics":[*TRANSFER,null,seeds]}));
        }
        filters
    }
}
/// How a connection learns that a later one has every fill from here on.
#[derive(Default)]
struct Relief {
    given: AtomicBool,
    ready: Notify,
}
impl Relief {
    fn give(&self) {
        self.given.store(true, Ordering::Release);
        self.ready.notify_one();
    }
    fn given(&self) -> bool {
        self.given.load(Ordering::Acquire)
    }
}
/// The connection that counts for its node: whether the node is up, and which fills it has
/// pushed.
struct Seat<'a> {
    hub: &'a WsHub,
    node: usize,
    reconnect: Arc<Notify>,
}
impl Seat<'_> {
    /// Waits until the node turns out to have left out a fill.
    async fn deaf(seat: &Option<Self>) {
        match seat {
            Some(seat) => seat.reconnect.notified().await,
            None => std::future::pending().await,
        }
    }
}
impl Drop for Seat<'_> {
    fn drop(&mut self) {
        self.hub.clear_connected(self.node, &self.reconnect);
    }
}
/// What a session has read from its socket and not handled yet.
struct Inbox {
    /// The socket as a stream. A read cut short by a timer, or by the HTTPS answer to a
    /// header, carries on at the next poll, so no message is lost.
    messages: BoxStream<'static, Result<Value>>,
    /// Messages read while a fill waited for its header, handled next and in order.
    backlog: VecDeque<(Value, i64)>,
    /// The socket's error when a header wait met it. The session ends on it once the
    /// fills read before it have been handled.
    lost: Option<anyhow::Error>,
}
/// The node that is furthest, and its newest block. The node that is asked first stays the
/// one if no other is further: it is not left for a node that is only as far.
pub(super) fn furthest(tips: &[(usize, u64)], leader: usize) -> Option<(usize, u64)> {
    let rank = |(node, tip): &(usize, u64)| (*tip, *node == leader);
    tips.iter().copied().max_by_key(rank)
}
/// When a waiting burst is handed on, in wall-clock milliseconds. A sale waits out the
/// window that opened with its first fragment. A buy sweep is over once no further fill
/// of it has arrived for the quiet gap, and at the latest when that window ends: one
/// large order is then decided after the gap instead of after the whole window.
pub(super) fn burst_due(opened: i64, last: i64, window_ms: u64, quiet_ms: Option<u64>) -> i64 {
    let end = opened.saturating_add(window_ms as i64);
    match quiet_ms {
        Some(quiet) => end.min(last.saturating_add(quiet as i64)),
        None => end,
    }
}
/// When one realtime log reached the bot, kept with the decision for later review.
#[derive(Clone, Copy, Debug)]
pub(super) struct Seen {
    /// Local time the WebSocket message arrived.
    pub at: i64,
    /// Block time to the millisecond.
    pub block_ms: i64,
    /// Local time the block header had been checked, never before `at`.
    pub header_ms: i64,
}
/// What is behind when a real-time fill of a tracked wallet is decided on.
pub(super) struct Behind {
    why: Option<String>,
    brief: bool,
}
impl Behind {
    pub(super) fn now(
        c: &Connection,
        cfg: &Config,
        market: &str,
        wallet: &str,
        can_trade: bool,
        time: i64,
    ) -> Result<Self> {
        let mut faults = source_faults(c, cfg, market, wallet, time)?;
        if !can_trade {
            faults.push("断线重连追块中");
        }
        Ok(Self {
            brief: brief(&faults),
            why: (!faults.is_empty()).then(|| faults.join("、")),
        })
    }
    pub(super) fn any(&self) -> bool {
        self.why.is_some()
    }
    pub(super) fn hold(&self) -> Hold<'_> {
        Hold {
            why: self.why.as_deref(),
            brief: self.brief,
        }
    }
}
/// What an address holds as code.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Code {
    None,
    /// The mark of a wallet whose owner lets a contract's code run in the wallet's name
    /// (EIP-7702). The wallet's key moves what it holds as before.
    Lent,
    Contract,
}
impl Code {
    /// Reads what a node returned as the code of an address, in hex. The mark of a wallet
    /// that lends its name is three fixed bytes and the address of the contract. No contract
    /// can hold it: code may not begin with the first of those bytes (EIP-3541).
    pub(super) fn of(hex: &str) -> Self {
        match hex.get(2..) {
            None | Some("") => Self::None,
            Some(code) if code.len() == 46 && code[..6].eq_ignore_ascii_case("ef0100") => {
                Self::Lent
            }
            Some(_) => Self::Contract,
        }
    }
}

impl ReadClients {
    pub async fn check_chain(&self) -> Result<()> {
        ensure!(
            hex_height(&scalar(&self.rpc("eth_chainId", json!([])).await?)?)? == 56,
            "只允许 BNB Smart Chain 主网只读数据"
        );
        Ok(())
    }
    pub(super) async fn tip(&self) -> Result<u64> {
        hex_height(&scalar(&self.rpc("eth_blockNumber", json!([])).await?)?)
    }
    /// The newest block of every node that answers, each with the number of its node.
    async fn tips(&self) -> Result<Vec<(usize, u64)>> {
        let answers = self.every("eth_blockNumber", json!([])).await?;
        let read = |(i, v): (usize, Value)| Some((i, hex_height(&scalar(&v).ok()?).ok()?));
        Ok(answers.into_iter().filter_map(read).collect())
    }
    pub(super) async fn header(&self, n: u64) -> Result<Head> {
        self.header_opt(n)
            .await?
            .context("RPC eth_getBlockByNumber 返回空或不匹配的结果")
    }
    /// The newest block that the node asked first calls final: one that the validators have
    /// agreed never to replace. `None` when it does not say: see `spare`.
    #[cfg(feature = "exchange")]
    pub(super) async fn finalized(&self) -> Option<Head> {
        let said = self.spare("eth_getBlockByNumber", json!(["finalized", false]));
        parse_header(&said.await?).ok().map(|(head, _)| head)
    }
    /// Whether the chain still has this block. When the node in use names another one at its
    /// height, every node is asked. One that has the block is asked first from then on: the
    /// nodes disagree for a while, and the record goes on with one that shares it.
    pub(super) async fn stands(&self, block: &Head) -> Result<bool> {
        if self.header(block.height).await?.hash == block.hash {
            return Ok(true);
        }
        let holder = self.holder(block.height, &block.hash).await?;
        if let Some(i) = holder {
            self.prefer(i, "节点之间的区块不一致");
        }
        Ok(holder.is_some())
    }
    /// The first node, of all that answer, that has the block with this hash at height `n`.
    async fn holder(&self, n: u64, hash: &str) -> Result<Option<usize>> {
        Ok(self.holders(n, hash).await?.first().copied())
    }
    /// Every node, of all that answer, that has the block with this hash at height `n`.
    async fn holders(&self, n: u64, hash: &str) -> Result<Vec<usize>> {
        let params = json!([height(n), false]);
        let answers = self.every("eth_getBlockByNumber", params).await?;
        Ok(answers
            .into_iter()
            .filter(|(_, v)| named(v, hash))
            .map(|(i, _)| i)
            .collect())
    }
    /// What those of `nodes` that answer say to a question put to every node. An error when
    /// none of them answers.
    async fn asked(&self, nodes: &[usize], method: &str, params: Value) -> Result<Vec<Value>> {
        let answers = self.every(method, params).await?;
        let answers: Vec<Value> = answers
            .into_iter()
            .filter(|(node, _)| nodes.contains(node))
            .map(|(_, answer)| answer)
            .collect();
        ensure!(!answers.is_empty(), NO_NODE_ON_CHAIN);
        Ok(answers)
    }
    /// `None` while the node has not seen block `n` yet.
    pub(super) async fn header_opt(&self, n: u64) -> Result<Option<Head>> {
        Ok(self.header_timed(n, false).await?.map(|(head, _)| head))
    }
    /// Like `header_opt`, with the block time to the millisecond. A `race` asks every
    /// node at once, for a block whose fills wait for it: see `header_race`.
    async fn header_timed(&self, n: u64, race: bool) -> Result<Option<(Head, i64)>> {
        let params = json!([height(n), false]);
        let answer = if race {
            self.header_race(params).await?
        } else {
            self.rpc_opt("eth_getBlockByNumber", params).await?
        };
        let Some(r) = answer else {
            return Ok(None);
        };
        let (head, block_ms) = parse_header(&r)?;
        ensure!(head.height == n, "区块头不一致");
        Ok(Some((head, block_ms)))
    }
    /// The HTTPS node can be a moment behind the WebSocket. Giving up at once would end
    /// the session, and the fills of this block would only come back as history, too
    /// late to copy.
    pub(super) async fn announced(&self, n: u64) -> Result<Announced> {
        let mut misses = 0;
        for wait in ANNOUNCED_RETRY_MS {
            if let Some((head, block_ms)) = self.header_timed(n, true).await? {
                return Ok(Announced {
                    head,
                    block_ms,
                    ready_ms: now(),
                    misses,
                });
            }
            misses += 1;
            sleep(Duration::from_millis(wait)).await;
        }
        let (head, block_ms) = self
            .header_timed(n, true)
            .await?
            .context("RPC eth_getBlockByNumber 返回空或不匹配的结果")?;
        Ok(Announced {
            head,
            block_ms,
            ready_ms: now(),
            misses,
        })
    }
    pub(super) async fn balance(&self, a: &str, n: u64) -> Result<Amount> {
        let selector = format!("0x70a08231{}", &topic_address(&address(a)?)[2..]);
        let v = scalar(
            &self
                .rpc("eth_call", json!([{"to":USDT,"data":selector},height(n)]))
                .await?,
        )?;
        ensure!(hex(&v, 32), "balanceOf 无有效返回值");
        Amount::from_hex(&v)
    }
    /// The balances of all `wallets` at block `n`, with one request.
    async fn balances(&self, wallets: &[String], n: u64) -> Result<Balances> {
        let call = json!([{"to":MULTICALL,"data":balance_calls(USDT, wallets)?},height(n)]);
        balance_answers(
            &scalar(&self.rpc("eth_call", call).await?)?,
            wallets,
            Some(n),
        )
    }
    async fn code(&self, a: &str, n: u64) -> Result<Code> {
        let s = scalar(
            &self
                .rpc("eth_getCode", json!([address(a)?, height(n)]))
                .await?,
        )?;
        ensure!(
            s.starts_with("0x") && s[2..].bytes().all(|b| b.is_ascii_hexdigit()),
            "合约查询无效"
        );
        Ok(Code::of(&s))
    }
    /// Whether `a` is a contract at block `n`: an address that no key moves. A wallet that
    /// lets a contract act in its name is none. Whatever leaves it, its owner has signed for.
    pub(super) async fn contract(&self, a: &str, n: u64) -> Result<bool> {
        Ok(self.code(a, n).await? == Code::Contract)
    }
    /// Whether `a` holds code of any kind at block `n`, be it only the mark of a wallet that
    /// lets a contract act in its name: then others can move what it holds as well.
    #[cfg(feature = "exchange")]
    pub(super) async fn has_code(&self, a: &str, n: u64) -> Result<bool> {
        Ok(self.code(a, n).await? != Code::None)
    }
    pub(super) async fn logs(
        &self,
        start: u64,
        end: u64,
        contract: Value,
        topics: Value,
    ) -> Result<Vec<Log>> {
        let r=self.rpc("eth_getLogs",json!([{"address":contract,"topics":topics,"fromBlock":height(start),"toBlock":height(end)}])).await?;
        Ok(serde_json::from_value(r)?)
    }
}

impl Network {
    /// Stops every automatic action: confirmed blocks the ledger relies on are no longer on
    /// the chain. Only the scan decides this, once no node has had its checkpoint for a
    /// while. A single node that disagrees, or a fill revoked before it was confirmed,
    /// stops no more than that round. `recover` is the way out.
    async fn reorg(&self) -> Result<()> {
        self.db
            .atomic(|c| {
                db::put(c, "reorg", &true)?;
                db::put(c, "emergency", &true)?;
                c.execute("DELETE FROM kv WHERE key=?", [RECOVER])?;
                let live = db::flag(c, "live")?;
                db::pause(
                    c,
                    &format!("chain-reorg:{}", now()),
                    &format!(
                        "链重组：已经确认过的区块不在链上了，全部自动买卖已停止，包括跟卖。\n\
                         请先在平台核对持仓，再在服务器上执行 {}",
                        recover_command(live)
                    ),
                )
            })
            .await?;
        self.cache.write().await.books.clear();
        Ok(())
    }
    /// Re-query outgoing legs from newly seen addresses in the same range. A relay
    /// can forward in the very next log, before a new subscription would exist.
    async fn range(&self, start: u64, end: u64, g: &Graph, has_predict: bool) -> Result<Vec<Log>> {
        let w = &self.watch;
        let tracker = Tracker::new(w, &self.cfg);
        let mut found = BTreeMap::new();
        let targets = g
            .accounts
            .keys()
            .map(|a| topic_address(a))
            .collect::<Vec<_>>();
        for chunk in targets.chunks(64) {
            let topics = json!([*FILLED, null, chunk]);
            let filled = patient!(
                self,
                self.later
                    .logs(start, end, json!(EXCHANGES), topics.clone())
            )?;
            for log in filled {
                ensure!(
                    EXCHANGES.contains(&log.address.to_ascii_lowercase().as_str())
                        && g.accounts.contains_key(&log.owner()?),
                    "节点返回无关成交"
                );
                found.insert(log.order()?, log);
            }
        }
        if has_predict {
            let topics = json!([*ORDERS_MATCHED]);
            let matched = patient!(
                self,
                self.later
                    .logs(start, end, json!(PREDICT_EXCHANGE), topics.clone())
            )?;
            for log in matched {
                ensure!(
                    log.address.eq_ignore_ascii_case(PREDICT_EXCHANGE),
                    "节点返回无关成交"
                );
                ensure!(!log.removed, "节点返回已撤销的日志");
                match log.all_owners() {
                    Ok(owners) if owners.iter().any(|o| g.accounts.contains_key(o)) => {
                        found.insert(log.order()?, log);
                    }
                    Ok(_) => {}
                    Err(_) => {
                        // Retain malformed/unknown-version Predict exchange log so `sync_once`
                        // isolates it cleanly with `event-version` pause instead of failing `range()`.
                        found.insert(log.order()?, log);
                    }
                }
            }
        }
        let mut frontier = g.addresses(w);
        let mut seen = frontier.clone();
        for depth in 0..=self.cfg.hops {
            if frontier.is_empty() {
                break;
            }
            let keys: Vec<_> = frontier.iter().map(|a| topic_address(a)).collect();
            frontier.clear();
            for chunk in keys.chunks(64) {
                let (sent, got) = (json!([*TRANSFER, chunk]), json!([*TRANSFER, null, chunk]));
                let mut rows =
                    patient!(self, self.later.logs(start, end, json!(USDT), sent.clone()))?;
                if depth == 0 {
                    rows.extend(patient!(
                        self,
                        self.later.logs(start, end, json!(USDT), got.clone())
                    )?);
                }
                for log in rows {
                    ensure!(log.address.eq_ignore_ascii_case(USDT), "非 USDT 合约");
                    let mut test = log.clone();
                    test.block_timestamp = Some("0x0".into());
                    let h = test.transfer()?;
                    if tracker.candidate_recipient(&h, g)
                        && seen.contains(&h.from)
                        && seen.insert(h.to.clone())
                    {
                        frontier.insert(h.to);
                    }
                    found.insert(log.order()?, log);
                }
            }
            ensure!(
                frontier.len() <= self.cfg.relay_max_candidates,
                "本次中转地址过多，请缩小范围"
            );
        }
        let mut headers = BTreeMap::new();
        for ((block, _), log) in &mut found {
            ensure!(*block >= start && *block <= end, "节点返回越界日志");
            if !headers.contains_key(block) {
                let header = self.header(*block).await?;
                headers.insert(*block, header);
            }
            let h = &headers[block];
            if log.removed
                || log
                    .block_hash
                    .as_ref()
                    .is_none_or(|hash| !hash.eq_ignore_ascii_case(&h.hash))
            {
                // Nothing of this range is stored. The next round reads it again.
                bail!("节点返回的日志与区块头不是同一个区块")
            }
            log.block_timestamp = Some(height((h.time / 1000) as u64));
        }
        Ok(found.into_values().collect())
    }
    /// Whether a fill the realtime feed has acted on is on the chain this round records, the
    /// one that ends in `end`. A node with that block has the block the fill came from, or
    /// the block that took that one's place holds the same log, by transaction and number, so
    /// that the fill still counts once. A node without `end` is not asked: one that lags
    /// behind still names a block that a reorganisation has replaced, fill and all. When no
    /// node with `end` answers, the round fails and the next one asks again. Unlike
    /// [`Self::range`] this looks at every fill of the block, whoever made it.
    pub(super) async fn fill_stands(
        &self,
        id: &str,
        hash: &str,
        block: u64,
        end: &Head,
    ) -> Result<bool> {
        let ours = self.http.holders(end.height, &end.hash).await?;
        let header = json!([height(block), false]);
        let headers = self.http.asked(&ours, "eth_getBlockByNumber", header);
        if headers.await?.iter().any(|v| named(v, hash)) {
            return Ok(true);
        }
        for (contract, event) in [
            (json!(EXCHANGES), FILLED.as_str()),
            (json!(PREDICT_EXCHANGE), ORDERS_MATCHED.as_str()),
        ] {
            let filter = json!([{"address":contract,"topics":[event],
                "fromBlock":height(block),"toBlock":height(block)}]);
            for answer in self.http.asked(&ours, "eth_getLogs", filter).await? {
                let logs: Vec<Log> = serde_json::from_value(answer)?;
                if logs
                    .iter()
                    .any(|log| !log.removed && log.id().is_ok_and(|found| found == id))
                {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }
    /// The newest block of the node asked first, for the scan: see `patient`.
    async fn newest(&self) -> Result<u64> {
        patient!(self, self.later.tip())
    }
    /// The header of block `n`, for the scan: see `patient`.
    async fn header(&self, n: u64) -> Result<Head> {
        patient!(self, self.later.header(n))
    }
    /// The balances of `addresses` at block `n`, for the scan: see `patient`. A check reads
    /// those of all watched wallets. With a request for each of them, a node that limits the
    /// requests refused some every time, so that the round never got past the check, nor the
    /// record. A node that cannot read many at once is asked for one after the other.
    pub(super) async fn balances(&self, addresses: &BTreeSet<String>, n: u64) -> Result<Balances> {
        let all = addresses.iter().cloned().collect::<Vec<_>>();
        let mut found = Balances::new();
        for some in all.chunks(BALANCES_AT_ONCE) {
            let told = self.http.limits_told();
            match patient!(self, self.later.balances(some, n)) {
                Ok(read) => found.extend(read),
                Err(e) if self.http.limits_told() != told => return Err(e),
                Err(_) => {
                    for a in some {
                        let value = patient!(self, self.later.balance(a, n))?;
                        found.insert(a.clone(), value);
                    }
                }
            }
        }
        Ok(found)
    }
    pub async fn sync_once(&self, range: u64) -> Result<bool> {
        self.scan_blocks(range, false).await
    }
    /// A round for a caller that does not ask what became of the checkpoint.
    async fn scan_blocks(&self, range: u64, restart: bool) -> Result<bool> {
        self.round(range, restart, &mut Found::default()).await
    }
    /// One round of the confirmed scan: the next `range` blocks after the checkpoint, or the
    /// first baseline. A `restart` leaves out the blocks after the checkpoint, whatever became
    /// of it, and takes a new baseline at the newest confirmed block. That ends a
    /// reorganisation stop too, if the operator asked for it. Returns whether more blocks are
    /// waiting. `seen` is filled in along the way, whether or not the round goes through.
    async fn round(&self, range: u64, restart: bool, seen: &mut Found) -> Result<bool> {
        let watch = self.watch.clone();
        let (previous, g, has_provisional, waits) = self
            .db
            .run(move |c| {
                ensure!(
                    !db::flag(c, "reorg")? || restart && db::flag(c, RECOVER)?,
                    REORG_STOP
                );
                let has_prov: bool =
                    c.query_row("SELECT EXISTS(SELECT 1 FROM provisional)", [], |r| r.get(0))?;
                Ok((
                    db::get::<Head>(c, "head")?,
                    Graph::load(c, &watch)?,
                    has_prov,
                    // Only a matter of speed: what cannot be read is told where it counts.
                    crate::risk::buy_waits(c).unwrap_or_default(),
                ))
            })
            .await?;
        if self.cache.read().await.waits != waits {
            self.cache.write().await.waits = waits;
        }
        let mut confirmed = self
            .newest()
            .await?
            .checked_sub(self.cfg.blocks)
            .context("链高度不足")?;
        if let Some(p) = &previous {
            if p.height > confirmed {
                confirmed = self.caught_up(p.height).await?;
            }
            if restart {
                ensure!(p.height < confirmed, "还没有更新的确认区块");
            } else if !patient!(self, self.later.stands(p))? {
                return Err(Replaced(p.height).into());
            } else {
                seen.stood = true;
                if p.height == confirmed {
                    let mut cache = self.cache.write().await;
                    cache.checkpoint = confirmed;
                    cache.level = now();
                    seen.level = Some(p.time);
                    return Ok(false);
                }
            }
        }
        // Where the scan goes on. `None` takes a baseline, which reads no logs.
        let after = previous.as_ref().filter(|_| !restart);
        let n = after.map_or(confirmed, |p| {
            let to = (p.height + range).min(confirmed);
            self.ws_hub.scan_to(p.height, to)
        });
        if after.is_some_and(|p| p.height == n) {
            // A connection has yet to decide fills of the blocks after this one. It wakes
            // the scan when it has, and has to know that the record is here.
            let mut cache = self.cache.write().await;
            if cache.checkpoint != n {
                cache.checkpoint = n;
                drop(cache);
                self.ws_hub.scanned.send_replace(());
            }
            return Ok(false);
        }
        let end = self.header(n).await?;
        let has_predict = self.cache.read().await.has_predict() || has_provisional;
        let rows = if let Some(p) = after {
            seen.asked = true;
            self.range(p.height + 1, n, &g, has_predict).await?
        } else {
            Vec::new()
        };
        let mut grouped: Vec<Vec<Transfer>> = vec![];
        let mut order_logs = vec![];
        let mut confirmed_fills = vec![];
        let mut relay_senders = BTreeSet::new();
        let mut verified = BTreeMap::new();
        for log in rows {
            if !log.address.eq_ignore_ascii_case(USDT) {
                let id = log.id()?;
                if let (Ok((blk, _)), Ok(owners)) = (log.order(), log.all_owners()) {
                    for owner in owners {
                        if g.accounts.contains_key(&owner) {
                            confirmed_fills.push((id.clone(), blk, owner));
                        }
                    }
                }
                verified.insert(
                    id,
                    log.block_hash
                        .clone()
                        .unwrap_or_default()
                        .to_ascii_lowercase(),
                );
                order_logs.push(log);
                continue;
            }
            let h = log.transfer()?;
            if !g.accounts.contains_key(&h.from)
                && h.amount >= self.cfg.dust
                && !g.public.contains(&h.from)
                && (g.candidates.contains_key(&h.from)
                    || self.watch.funding_and_relay.contains(&h.from)
                    || g.funders.contains_key(&h.from)
                    || grouped.iter().flatten().any(|prev| prev.to == h.from))
            {
                relay_senders.insert(h.from.clone());
            }
            if grouped.last().is_none_or(|v| v[0].tx != h.tx) {
                grouped.push(vec![])
            }
            grouped.last_mut().unwrap().push(h);
        }
        let mut contracts = BTreeSet::new();
        for a in relay_senders {
            // The newest state: nodes no longer have that of a block far behind.
            if patient!(self, self.later.contract(&a, confirmed))? {
                contracts.insert(a);
            }
        }
        let mut transfer_addrs = BTreeSet::new();
        let mut incoming = BTreeSet::new();
        let mut transient = BTreeSet::new();
        for tx in &grouped {
            for h in tx {
                if g.accounts.contains_key(&h.from) {
                    transfer_addrs.insert(h.from.clone());
                }
                if g.accounts.contains_key(&h.to) {
                    transfer_addrs.insert(h.to.clone());
                }
                if incoming.contains(&h.from) {
                    transient.insert(h.from.clone());
                }
            }
            for h in tx {
                if g.accounts.contains_key(&h.to) {
                    incoming.insert(h.to.clone());
                }
            }
        }
        let has_account_deposit = !incoming.is_empty();
        let audit = confirmed - n <= AUDIT_DEPTH
            && g.last_snapshot
                .is_none_or(|last| n.saturating_sub(last) >= self.cfg.audit_blocks);
        let values = if after.is_none() {
            // Without the transfers up to here, no balance kept so far can be relied on.
            let every = g.addresses(&self.watch);
            Some(self.balances(&every, n).await?)
        } else if audit {
            let all_addrs = g.addresses(&self.watch);
            let cfg_sel = self.cfg.clone();
            let w_sel = self.watch.clone();
            let g_sel = g.clone();
            let tx_sel = transfer_addrs.clone();
            let to_query = self
                .db
                .run(move |c| {
                    crate::tier::select_balance_audit_targets(
                        c,
                        &cfg_sel,
                        &w_sel,
                        &all_addrs,
                        &g_sel,
                        &tx_sel,
                        now(),
                    )
                })
                .await?;
            Some(self.balances(&to_query, n).await?)
        } else {
            None
        };
        // A brief outage can fit within one RPC range. A credit followed by
        // a debit in that range still needs the latest confirmed balance in its
        // notification, even when the range already ends at the chain cursor.
        let report = if n < confirmed { incoming } else { transient };
        let catchup = if report.is_empty() {
            None
        } else {
            Some(self.balances(&report, confirmed).await?)
        };
        // Nothing of this round is stored yet. The next one reads it again.
        ensure!(self.header(n).await?.hash == end.hash, "核对期间区块头变化");
        let settings = self.cfg.clone();
        let w = self.watch.clone();
        let engine = self.engine.clone();
        let markets = self.cache.read().await.markets.clone();
        let baseline = after.is_none();
        let gap = previous.clone().filter(|_| restart).map(|from| Gap {
            from,
            to: end.clone(),
        });
        let after = after.cloned();
        let (time, last) = (end.time, end.clone());
        let result = self
            .db
            .atomic(move |c| {
                ensure!(
                    db::get::<Head>(c, "head")? == previous,
                    "检查点已被其他事务更新"
                );
                let mut graph = Graph::load(c, &w)?;
                // A restart lifts the stop with the record it starts, or not at all.
                let reorged = db::flag(c, "reorg")?;
                ensure!(!reorged || restart && db::flag(c, RECOVER)?, REORG_STOP);
                if let Some(ref p) = after {
                    let mut q = c.prepare(
                        "SELECT id,block_hash,block FROM provisional WHERE block>? AND block<=?",
                    )?;
                    let observed = q.query_map([p.height as i64, n as i64], |r| {
                        Ok((
                            (r.get::<_, String>(0)?, r.get::<_, String>(1)?),
                            r.get::<_, i64>(2)?,
                        ))
                    })?;
                    let (mut missing, mut moved) = (vec![], vec![]);
                    for row in observed {
                        let ((id, hash), block) = row?;
                        match verified.get(&id) {
                            Some(found) if *found == hash => {}
                            // The same log, by transaction and number, in another block. It
                            // still counts once.
                            Some(_) => moved.push((id, hash, block as u64)),
                            None => missing.push((id, hash, block as u64)),
                        }
                    }
                    if !missing.is_empty() {
                        return Ok(Err(missing));
                    }
                    if !moved.is_empty() {
                        db::audit(c, "provisional_moved", json!({"fills": moved}))?;
                    }
                    c.execute("DELETE FROM provisional WHERE block<=?", [n as i64])?;
                } else if let Some(gap) = &gap {
                    leave_out(c, gap, reorged)?;
                } else {
                    db::put(c, "first_snapshot", &end.time)?;
                }
                graph.found_contracts(c, contracts, end.time)?;
                let tracker = Tracker::new(&w, &settings);
                let events = grouped.iter().flatten().cloned().collect::<Vec<_>>();
                tracker.classify_batch(c, &mut graph, &events)?;
                for tx in grouped {
                    tracker.transaction(c, &mut graph, &tx, catchup.as_ref())?;
                }
                if let Some(v) = values {
                    graph.snapshot(c, &settings, &v, n, end.time)?;
                }
                // Build O(1) token -> Predict market lookup once per sync batch (R02 + R31).
                let mut predict_by_token: BTreeMap<&str, &crate::protocol::Market> =
                    BTreeMap::new();
                for m in markets.values().filter(|m| m.protocol == Protocol::Predict) {
                    for tok in m.tokens.keys() {
                        predict_by_token.insert(tok.as_str(), m);
                    }
                }
                for log in order_logs {
                    if log.is_orders_matched() {
                        let Ok(raw_fills) = log.raw_orders_matched() else {
                            db::pause(c, "event-version", "未知成交事件，暂停新开仓")?;
                            db::raw(c, "unmapped", &log.id()?, now(), &log)?;
                            continue;
                        };
                        let mut matched_markets: BTreeSet<&str> = BTreeSet::new();
                        let mut has_unmapped_target = false;
                        for (_, maker, pos_id, ..) in &raw_fills {
                            if !graph.accounts.contains_key(maker) {
                                continue;
                            }
                            if let Some(m) = predict_by_token.get(pos_id.as_str()) {
                                matched_markets.insert(m.id.as_str());
                            } else {
                                has_unmapped_target = true;
                            }
                        }
                        for mid in matched_markets {
                            let m = &markets[mid];
                            let fills = log.decode_all(m)?;
                            for fill in fills {
                                if !graph.accounts.contains_key(&fill.wallet) {
                                    continue;
                                }
                                let t = now();
                                engine.ingest_with_note(
                                    c,
                                    Observation {
                                        fill: &fill,
                                        market: m,
                                        book: None,
                                        observed: t,
                                        now: t,
                                        history: true,
                                    },
                                    &log,
                                    Some("确认日志补录"),
                                )?;
                            }
                        }
                        if has_unmapped_target {
                            let mapped_tokens: BTreeSet<String> =
                                predict_by_token.keys().map(|k| (*k).to_owned()).collect();
                            engine.unmapped_excluding(c, &log, now(), &mapped_tokens)?;
                        }
                        continue;
                    }
                    let (asset, _) = match log.asset() {
                        Ok(a) => a,
                        Err(_) => {
                            db::pause(c, "event-version", "未知成交事件，暂停新开仓")?;
                            db::raw(c, "unmapped", &log.id()?, now(), &log)?;
                            continue;
                        }
                    };
                    let Some(m) = markets.values().find(|m| m.tokens.contains_key(&asset)) else {
                        engine.unmapped(c, &log, now())?;
                        continue;
                    };
                    let fill = log.decode(m)?;
                    let t = now();
                    engine.ingest_with_note(
                        c,
                        Observation {
                            fill: &fill,
                            market: m,
                            book: None,
                            observed: t,
                            now: t,
                            history: true,
                        },
                        &log,
                        Some("确认日志补录"),
                    )?;
                }
                graph.save(c)?;
                db::put(c, "head", &end)?;
                if reorged {
                    lift(c)?;
                }
                Ok(Ok(graph))
            })
            .await?;
        let graph = match result {
            Ok(graph) => graph,
            Err(missing) => {
                // The range asks only for the wallets watched now. The fill of a wallet
                // deleted since the realtime feed acted on it is not in that answer, and
                // neither is one a node left out. Ask for each of them by its block, on the
                // chain that this range is of.
                let (mut standing, mut revoked) = (vec![], vec![]);
                for fill in missing {
                    let (id, hash, block) = &fill;
                    if self.fill_stands(id, hash, *block, &last).await? {
                        standing.push(fill);
                    } else {
                        revoked.push(fill);
                    }
                }
                let tokens = self.cache.read().await.tokens.clone();
                // Nothing of this range was stored, so it is read again without them. A fill
                // revoked before it was confirmed spoils what is known of its round alone.
                self.db
                    .atomic(move |c| {
                        for (id, hash, _) in standing.iter().chain(&revoked) {
                            c.execute(
                                "DELETE FROM provisional WHERE id=? AND block_hash=?",
                                [id, hash],
                            )?;
                        }
                        for (id, _, block) in &revoked {
                            freeze_revoked(c, id, *block, &tokens)?;
                        }
                        if !standing.is_empty() {
                            db::audit(
                                c,
                                "provisional_confirmed_by_block",
                                json!({"fills": standing}),
                            )?;
                        }
                        Ok(())
                    })
                    .await?;
                return Ok(true);
            }
        };
        if has_account_deposit {
            self.signer_wake.notify_one();
            self.market_wake.notify_one();
        }
        let kicked = self.ws_hub.check_missed_logs(&confirmed_fills);
        if !kicked.is_empty() {
            let hosts = kicked
                .iter()
                .filter_map(|&idx| self.http.bsc_ws.get(idx).map(host))
                .collect::<Vec<_>>();
            eprintln!(
                "BSC WS 节点 {} 静默漏推已确认成交，已触发强制重连",
                hosts.join("、")
            );
            let _ = self
                .db
                .atomic(move |c| {
                    db::audit(
                        c,
                        "ws_zombie_reconnect",
                        json!({"nodes": hosts, "block": n}),
                    )
                })
                .await;
        }
        let mut cache = self.cache.write().await;
        cache.checkpoint = n;
        if baseline {
            cache.recorded_since = time;
        }
        if n == confirmed {
            cache.level = now();
            seen.level = Some(time);
        }
        cache.wallets(&self.watch, &graph);
        drop(cache);
        self.ws_hub.scanned.send_replace(());
        Ok(n < confirmed)
    }
    /// Whether the nodes refuse the logs of the block after the checkpoint while they give
    /// those of the newest confirmed block. After a long stop, that block is older than any
    /// they still serve. `None` when this cannot be told.
    ///
    /// An error that is not about the age of a block leaves the newest failing too, or the
    /// old one served. It can also come and go: so the old one is asked for once more after
    /// the newest. And a node that is asked too often refuses whatever it is asked for.
    pub(super) async fn next_block_refused(&self) -> Option<bool> {
        let head = self
            .db
            .run(|c| {
                if db::flag(c, "reorg")? {
                    return Ok(None);
                }
                db::get::<Head>(c, "head")
            })
            .await
            .ok()??;
        let told = self.http.limits_told();
        let confirmed = self.later.tip().await.ok()?.checked_sub(self.cfg.blocks)?;
        if confirmed.saturating_sub(head.height) <= SERVED_BLOCKS {
            return Some(false);
        }
        let served = async |n| {
            self.later
                .logs(n, n, json!(EXCHANGES), json!([*FILLED]))
                .await
                .is_ok()
        };
        let next = head.height + 1;
        if served(next).await {
            return Some(false);
        }
        if !served(confirmed).await {
            return None;
        }
        if served(next).await {
            return Some(false);
        }
        (self.http.limits_told() == told).then_some(true)
    }
    /// Lifts a reorganisation stop once the operator has asked for it. The record goes on
    /// from the checkpoint if a node has that block after all, else from the newest confirmed
    /// one. Buying and selling stay stopped until the operator resumes them. `None` when
    /// there is no stop, and whether it was lifted otherwise.
    async fn recover(&self, range: u64) -> Result<Option<bool>> {
        let (stopped, asked, head) = self
            .db
            .run(|c| {
                Ok((
                    db::flag(c, "reorg")?,
                    db::flag(c, RECOVER)?,
                    db::get::<Head>(c, "head")?,
                ))
            })
            .await?;
        if !stopped || !asked {
            return Ok(stopped.then_some(false));
        }
        if let Some(head) = head
            && self.http.stands(&head).await?
        {
            self.db
                .atomic(move |c| {
                    lift(c)?;
                    db::emit(
                        c,
                        &format!("reorg_lifted:{}", now()),
                        RECORD,
                        now(),
                        &format!(
                            "链重组停机已解除：最后确认的区块 {} 仍在链上，是节点之间一时不一致。链上记录从那里接着读，没有中断。\n{}",
                            head.height,
                            still_stopped(c)?
                        ),
                    )
                })
                .await?;
        } else {
            self.scan_blocks(range, true).await?;
        }
        Ok(Some(true))
    }
    pub async fn sync_loop(&self) -> Result<()> {
        self.scan_loop(PATIENCE).await
    }
    /// The newest confirmed block of the node that is furthest, when the node asked first
    /// has not got as far as the record, which is at block `at`. The record was read from a
    /// node that was further. The one asked first took its place since, when that one
    /// failed once, or has fallen back by itself. This round used to fail then, and every
    /// round after it for as long as that node stayed behind: only an error from the node
    /// made the scan try another. The node that is furthest is asked first from now on. It
    /// is an error when none has got as far as the record.
    async fn caught_up(&self, at: u64) -> Result<u64> {
        let leader = self.http.leader();
        let tips = self.http.tips().await.unwrap_or_default();
        let reached = furthest(&tips, leader)
            .map(|(node, tip)| (node, tip.saturating_sub(self.cfg.blocks)))
            .filter(|(_, confirmed)| *confirmed >= at);
        let Some((node, confirmed)) = reached else {
            bail!(NODE_BEHIND)
        };
        if node != leader {
            self.http.prefer(node, "原节点落后于账本");
        }
        Ok(confirmed)
    }
    /// Called when the record is level with the node asked first, at block `at`, and that
    /// block is old. A node can fall behind the chain and still take in blocks, more slowly
    /// than they are made. The record then never stands for long, so [`Self::stalled`] does
    /// not see it, and falls behind with the node. If another node is clearly further, it
    /// is asked first from now on. Returns whether a node has blocks to read. It is nothing
    /// to tell of when none has: the block may be old by this machine's clock alone.
    pub(super) async fn further(&self, at: u64) -> bool {
        let leader = self.http.leader();
        let Ok(tips) = self.http.tips().await else {
            return false;
        };
        let Some((node, tip)) = furthest(&tips, leader) else {
            return false;
        };
        // By more than the nodes are apart when all is well: their answers come a block or
        // two apart, and the node asked first should not change with every look.
        if tip.saturating_sub(self.cfg.blocks) <= at + self.cfg.blocks {
            return false;
        }
        if node != leader {
            self.http.prefer(node, "原节点的最新区块落后");
        }
        true
    }
    /// Called when the record has stood at block `at` for `since` although its rounds went
    /// through. If a node is further than the one that is asked first, it is asked first
    /// from now on. It is an error if no node has a confirmed block after `at`: the chain
    /// stands still, or every node does, and the record is not going on.
    async fn stalled(&self, at: u64, since: Duration) -> Result<()> {
        let leader = self.http.leader();
        let tips = self.http.tips().await?;
        let (node, tip) = furthest(&tips, leader).context("没有节点回答区块高度")?;
        ensure!(
            tip.saturating_sub(self.cfg.blocks) > at,
            "BSC 节点的区块高度已 {} 秒没有增长（区块 {tip}）",
            since.as_secs()
        );
        if node != leader {
            self.http.prefer(node, "原节点的区块高度不再增长");
        }
        Ok(())
    }
    /// `patience` is [`PATIENCE`], shorter in tests.
    pub(super) async fn scan_loop(&self, patience: Patience) -> Result<()> {
        let mut reach = Reach::new(&self.cfg);
        let mut failures = 0;
        // Since when no node has had the checkpoint's block, and since when the nodes have
        // refused the logs of the block after it. The checkpoint only moves with a round that
        // goes through, and that ends both waits. A round that fails without finding out
        // leaves them as they are: with public nodes such rounds are common, and a wait that
        // each of them started over might never end. A round that finds the block on a node
        // starts the first one over, even if it fails after that. So does a node that gives
        // the logs of the block after it with the second one.
        let (mut replaced, mut refused) = (None, None);
        let now = tokio::time::Instant::now;
        // The block that the record is at, and since when.
        let mut still: Option<(u64, tokio::time::Instant)> = None;
        // When the nodes were last compared because the newest block of the one asked first
        // was old.
        let mut compared: Option<tokio::time::Instant> = None;
        let old_ms = i64::try_from(patience.stalled.as_millis()).unwrap_or(i64::MAX);
        loop {
            let mut seen = Found::default();
            let told = self.http.limits_told();
            match self.round(reach.size, false, &mut seen).await {
                Ok(behind) => {
                    let at = self.cache.read().await.checkpoint;
                    let since = match still {
                        Some((block, since)) if block == at => since,
                        _ => now(),
                    };
                    still = Some((at, since));
                    // The node asked first has nothing after the record, and what it has
                    // is old: it may be behind the chain itself.
                    let late = seen
                        .level
                        .is_some_and(|made| crate::units::now().saturating_sub(made) >= old_ms);
                    let mut further = false;
                    let moving = match since.elapsed() {
                        waited if waited >= patience.stalled => self.stalled(at, waited).await,
                        _ if late && compared.is_none_or(|t| t.elapsed() >= patience.stalled) => {
                            compared = Some(now());
                            further = self.further(at).await;
                            Ok(())
                        }
                        _ => Ok(()),
                    };
                    self.health_of("BSC RPC", moving.map_err(|e| format!("{e:#}")))
                        .await?;
                    (failures, replaced, refused) = (0, None, None);
                    reach.went(seen.level.is_some(), behind);
                    if behind || further {
                        continue;
                    }
                    tokio::select! {_=self.wake.notified()=>{},_=sleep(Duration::from_millis(self.cfg.poll_ms))=>{}}
                }
                Err(e) => {
                    // Fewer blocks at a time help a node that could not give so many at
                    // once. They take more requests for the same stretch, so they harm
                    // with a node that says it is asked too often: its next limit comes
                    // sooner, and a record that is behind falls further back. And a
                    // round that had not asked for logs yet did not fail for their number.
                    if seen.asked && self.http.limits_told() == told {
                        reach.refused();
                    }
                    self.health_of("BSC RPC", Err(format!("{e:#}"))).await?;
                    match self.recover(reach.size).await {
                        Ok(None) => {}
                        Ok(Some(true)) => {
                            (failures, replaced, refused) = (0, None, None);
                            continue;
                        }
                        Ok(Some(false)) => {
                            failures = 0;
                            sleep(STOPPED_POLL).await;
                            continue;
                        }
                        Err(e) => {
                            eprintln!("解除链重组停机没有完成，稍后重试：{e:#}");
                            backoff(&mut failures).await;
                            continue;
                        }
                    }
                    if e.is::<Replaced>() {
                        if replaced.get_or_insert_with(now).elapsed() >= patience.replaced {
                            self.reorg().await?;
                            continue;
                        }
                    } else {
                        if seen.stood {
                            replaced = None;
                        }
                        let given_up = match self.next_block_refused().await {
                            Some(true) => {
                                refused.get_or_insert_with(now).elapsed() >= patience.refused
                            }
                            Some(false) => {
                                refused = None;
                                false
                            }
                            None => false,
                        };
                        if given_up {
                            match self.scan_blocks(reach.size, true).await {
                                Ok(_) => {
                                    self.health("BSC RPC", true).await?;
                                    (failures, replaced, refused) = (0, None, None);
                                    continue;
                                }
                                Err(e) => eprintln!("重新开始链上记录失败，稍后重试：{e:#}"),
                            }
                        }
                    }
                    backoff(&mut failures).await;
                }
            }
        }
    }
}
/// Freezes the round of a fill the chain has revoked, if the engine has acted on it: what the
/// ledger holds of that account's shares is wrong, and the fill may come back under another
/// number and count twice. `tokens` names the rounds that are loaded. Any other one is over.
fn freeze_revoked(
    c: &Connection,
    id: &str,
    block: u64,
    tokens: &BTreeMap<String, String>,
) -> Result<()> {
    // One log can hold several fills. The first has the number of the log, and the others
    // add to it.
    let logs = c
        .prepare_cached(
            "SELECT payload FROM raw WHERE source='chain' AND (id=?1 OR id>?1||':' AND id<?1||';')",
        )?
        .query_map([id], |r| r.get::<_, String>(0))?
        .map(|log| Ok(serde_json::from_str::<Log>(&log?)?))
        .collect::<Result<Vec<_>>>()?;
    if logs.is_empty() {
        return Ok(());
    }
    let mut rounds = BTreeSet::new();
    for log in &logs {
        let traded = if log.is_orders_matched() {
            let fills = log.raw_orders_matched()?;
            fills.into_iter().map(|(_, _, token, ..)| token).collect()
        } else {
            vec![log.asset()?.0]
        };
        rounds.extend(traded.iter().filter_map(|token| tokens.get(token)));
    }
    for round in &rounds {
        let detail = format!("区块 {block}。这一场停止自动买卖，已有持仓请到平台核对");
        db::lock_with(c, round, REVOKED, &detail)?;
    }
    db::audit(
        c,
        "fill_revoked",
        json!({"fill": id, "block": block, "markets": rounds}),
    )
}
/// Ends a reorganisation stop. Pause and emergency stop stay until the operator resumes.
fn lift(c: &Connection) -> Result<()> {
    db::put(c, "reorg", &false)?;
    c.execute("DELETE FROM kv WHERE key=?", [RECOVER])?;
    db::audit(
        c,
        "reorg_lifted",
        json!({"head": db::get::<Head>(c, "head")?}),
    )
}
/// What the operator has to do after a reorganisation stop was lifted.
fn still_stopped(c: &Connection) -> Result<String> {
    Ok(format!(
        "自动买卖仍然停着。核对平台持仓后，在服务器上执行 {} 恢复。",
        resume_command(db::flag(c, "live")?)
    ))
}
/// What the operator's `recover` answers. It only leaves the request in the ledger, and
/// only when `confirmed`: the scan of the running bot does the rest. See `Network::recover`.
pub fn request_recovery(c: &Connection, confirmed: bool) -> Result<String> {
    ensure!(db::flag(c, "reorg")?, "没有链重组停机，不需要解除");
    let live = db::flag(c, "live")?;
    if !confirmed {
        return Ok(format!(
            "链重组停机中，自动买卖都停着。解除时机器人会这样做：\n\
             1. 重新核对最后确认的区块。还在链上，就从那里接着记录。\n\
             2. 不在链上，就从最新区块重新开始：中断期间的成交和转账不补录，余额全部重新读取，已经开始的场次不跟单。\n\
             3. 跟单名单、资金设置、订单和复盘都保留。\n\
             自动买卖不会马上恢复，要再执行 {}。\n\
             请先在平台核对持仓。确认解除，执行：{} yes",
            resume_command(live),
            recover_command(live)
        ));
    }
    db::put(c, RECOVER, &true)?;
    db::audit(
        c,
        "recover_requested",
        json!({"head": db::get::<Head>(c, "head")?}),
    )?;
    let next = if db::running(c, now())? {
        "机器人会在几秒内重新核对，结果看“链上记录”提醒。"
    } else {
        "机器人没有在运行，启动后会重新核对，结果看“链上记录”提醒。"
    };
    Ok(format!("已收到解除请求。{next}\n{}", still_stopped(c)?))
}
/// Starts the confirmed record again after `gap`. Everything that relies on an unbroken one
/// begins anew there: the fills waiting for confirmation, the time from which the REST
/// fills of an account must have a chain fill to match, and which rounds may be traded.
/// The gap comes from a long outage, or from a reorganisation the operator has reviewed.
fn leave_out(c: &Connection, gap: &Gap, reorged: bool) -> Result<()> {
    let unconfirmed = c.execute(
        "DELETE FROM provisional WHERE block<=?",
        [gap.to.height as i64],
    )?;
    c.execute(
        "UPDATE kv SET value=?1 WHERE key>'tracked:' AND key<'tracked;' AND CAST(value AS INTEGER)<?1",
        [gap.to.time],
    )?;
    db::put(c, &gap.key(), gap)?;
    db::audit(
        c,
        "scan_gap",
        json!({"gap": gap, "unconfirmed_fills": unconfirmed, "reorg": reorged}),
    )?;
    let (why, next) = if reorged {
        (
            "链重组停机已解除：之前确认的区块已不在链上，链上记录从最新区块重新开始。",
            still_stopped(c)?,
        )
    } else {
        (
            "停机或节点中断太久，节点已不提供当时的区块，链上记录从最新区块重新开始。",
            "这段时间已经开始的场次不跟单，之后开始的场次恢复正常。".to_owned(),
        )
    };
    db::emit(
        c,
        &gap.key(),
        RECORD,
        now(),
        &format!(
            "{why}\n\
             没有记录的区块：{} 到 {}（北京时间 {} 到 {}）\n\
             这段时间里跟随钱包的成交、转账和新关联账号不会补录，余额已全部重新读取。\n{next}",
            gap.from.height + 1,
            gap.to.height,
            bjt(gap.from.time),
            bjt(gap.to.time)
        ),
    )?;
    Ok(())
}

impl Network {
    /// Sells waiting in `burst` were already checked against their block. A session that
    /// ends for another reason hands them on first, or they would only come back as
    /// history: unfollowed, and with opening paused.
    async fn leave(&self, burst: &mut Vec<(Log, Seen)>, e: anyhow::Error) -> anyhow::Error {
        match self.flush_burst(burst).await {
            Ok(()) => e,
            Err(flushed) => flushed,
        }
    }
    async fn flush_burst(&self, pending: &mut Vec<(Log, Seen)>) -> Result<()> {
        if pending.is_empty() {
            return Ok(());
        }
        let _turn = self.ws_hub.turn.lock().await;
        let events = std::mem::take(pending);
        let opt_ids = events
            .iter()
            .map(|(log, _)| log.id().ok())
            .collect::<Vec<_>>();
        let claimed_idx = self.ws_hub.claim_batch(&opt_ids);
        if claimed_idx.is_empty() {
            return Ok(());
        }
        let claimed_ids = claimed_idx
            .iter()
            .filter_map(|&i| opt_ids[i].clone())
            .collect::<Vec<_>>();
        let mut owned = events.into_iter().map(Some).collect::<Vec<_>>();
        let batch = claimed_idx
            .into_iter()
            .filter_map(|i| owned[i].take())
            .collect::<Vec<_>>();
        if let Err(e) = self.realtime(batch).await {
            self.ws_hub.unclaim_batch(&claimed_ids);
            self.db
                .atomic(|c| db::pause(c, "decode", "成交无法安全解析，等待核对"))
                .await?;
            return Err(e);
        }
        Ok(())
    }
    async fn realtime(&self, events: Vec<(Log, Seen)>) -> Result<()> {
        let Some((first_log, _)) = events.first() else {
            return Ok(());
        };
        // Handed to the writer. After a sell's collection window, or at once for a buy.
        let flushed = now();
        if first_log.is_orders_matched() {
            let cache = self.cache.read().await;
            let targets = cache.targets.clone();
            let predict_markets = cache
                .markets
                .values()
                .filter(|m| m.protocol == Protocol::Predict)
                .cloned()
                .collect::<Vec<_>>();
            // Only clone books for active Predict markets instead of all cached markets (R31).
            let mut books = BTreeMap::new();
            for m in &predict_markets {
                if let Some(b) = cache.books.get(&m.id) {
                    books.insert(m.id.clone(), b.clone());
                }
            }
            let recorded_since = cache.recorded_since;
            drop(cache);
            let engine = self.engine.clone();
            let can_trade = self.http.has_api();
            // An order it makes waits for the disk with its send marker, and so does this.
            return self
                .db
                .urgent_unsynced(move |c| {
                    let checkpoint = db::get::<Head>(c, "head")?.context("尚无基线")?;
                    let mut by_token: BTreeMap<&str, usize> = BTreeMap::new();
                    for (mi, m) in predict_markets.iter().enumerate() {
                        for tok in m.tokens.keys() {
                            by_token.insert(tok.as_str(), mi);
                        }
                    }
                    let mut items: Vec<(usize, crate::protocol::Fill, Log, Seen)> = Vec::new();
                    let mut unmapped = Vec::new();
                    for (log, seen) in events {
                        let log_id = log.id()?;
                        let raw_fills = log.raw_orders_matched()?;
                        let mut matched_mi: BTreeSet<usize> = BTreeSet::new();
                        let mut has_unmapped_target = false;
                        for (_, maker, pos_id, ..) in &raw_fills {
                            if !targets.contains(maker) {
                                continue;
                            }
                            if let Some(&mi) = by_token.get(pos_id.as_str()) {
                                matched_mi.insert(mi);
                            } else {
                                has_unmapped_target = true;
                            }
                        }
                        for mi in matched_mi {
                            let m = &predict_markets[mi];
                            for f in log.decode_all(m)? {
                                if !targets.contains(&f.wallet) {
                                    continue;
                                }
                                if f.block <= checkpoint.height {
                                    continue;
                                }
                                let block_hash = log
                                    .block_hash
                                    .as_deref()
                                    .context("缺少区块哈希")?
                                    .to_ascii_lowercase();
                                ensure!(hex(&block_hash, 32), "非法区块哈希");
                                c.prepare_cached(
                                    "INSERT OR IGNORE INTO provisional VALUES(?,?,?)",
                                )?
                                .execute(rusqlite::params![&log_id, f.block as i64, block_hash])?;
                                items.push((mi, f, log.clone(), seen));
                            }
                        }
                        if has_unmapped_target {
                            unmapped.push((log, seen.at));
                        }
                    }
                    if !unmapped.is_empty() {
                        let mapped_tokens: BTreeSet<String> =
                            by_token.keys().map(|k| (*k).to_owned()).collect();
                        for (log, at) in unmapped {
                            engine.unmapped_excluding(c, &log, at, &mapped_tokens)?;
                        }
                    }
                    items.sort_by_key(|(_, f, _, _)| (f.block, f.index, f.sub_index()));
                    let t = now();
                    let mut timing =
                        c.prepare_cached("INSERT OR IGNORE INTO timings VALUES(?,?,?,?)")?;
                    for (mi, f, log, seen) in items {
                        let m = &predict_markets[mi];
                        if m.start <= recorded_since {
                            db::lock(c, &m.id, RECORDED_LATE)?;
                        }
                        timing.execute(rusqlite::params![
                            &f.id,
                            seen.block_ms,
                            seen.header_ms,
                            flushed
                        ])?;
                        let behind = Behind::now(c, &engine.cfg, &m.id, &f.wallet, can_trade, t)?;
                        engine.ingest_with_note(
                            c,
                            Observation {
                                fill: &f,
                                market: m,
                                book: books.get(&m.id),
                                observed: seen.at,
                                now: t,
                                history: behind.any(),
                            },
                            &log,
                            behind.hold(),
                        )?;
                    }
                    Ok(())
                })
                .await
                .inspect_err(|_| self.engine.mark_exits_dirty());
        }
        let owner = first_log.owner()?;
        let cache = self.cache.read().await;
        if !cache.targets.contains(&owner) {
            return Ok(());
        }
        let (token, _) = first_log.asset()?;
        let Some(m) = cache
            .tokens
            .get(&token)
            .and_then(|id| cache.markets.get(id))
            .cloned()
        else {
            drop(cache);
            let engine = self.engine.clone();
            return self
                .db
                .atomic(move |c| {
                    for (log, seen) in events {
                        engine.unmapped(c, &log, seen.at)?;
                    }
                    Ok(())
                })
                .await;
        };
        let b = cache.books.get(&m.id).cloned();
        let missing_history = m.start <= cache.recorded_since;
        drop(cache);
        let engine = self.engine.clone();
        let can_trade = self.http.has_api();
        // The decision goes before queued archive, scan and status writes. An order it makes
        // waits for the disk with its send marker, and so does this.
        self.db
            .urgent_unsynced(move |c| {
                if missing_history {
                    db::lock(c, &m.id, RECORDED_LATE)?;
                }
                let checkpoint = db::get::<Head>(c, "head")?.context("尚无基线")?;
                let mut rows = Vec::with_capacity(events.len());
                let mut first: Option<Seen> = None;
                for (log, seen) in events {
                    let f = log.decode(&m)?;
                    ensure!(f.wallet == owner, "合并记录钱包不一致");
                    if f.block <= checkpoint.height {
                        continue;
                    }
                    let block_hash = log
                        .block_hash
                        .as_deref()
                        .context("缺少区块哈希")?
                        .to_ascii_lowercase();
                    ensure!(hex(&block_hash, 32), "非法区块哈希");
                    c.prepare_cached("INSERT OR IGNORE INTO provisional VALUES(?,?,?)")?
                        .execute(rusqlite::params![f.id, f.block as i64, block_hash])?;
                    first.get_or_insert(seen);
                    rows.push((f, log, seen.at));
                }
                // One decision covers the whole burst and takes the id of one of its fills.
                // Each fill gets the stages of the first, the log the decision counts from.
                if let Some(first) = first {
                    let mut timing =
                        c.prepare_cached("INSERT OR IGNORE INTO timings VALUES(?,?,?,?)")?;
                    for (f, _, _) in &rows {
                        timing.execute(rusqlite::params![
                            f.id,
                            first.block_ms,
                            first.header_ms,
                            flushed
                        ])?;
                    }
                }
                let t = now();
                let behind = Behind::now(c, &engine.cfg, &m.id, &owner, can_trade, t)?;
                engine.ingest_burst_reason(
                    c,
                    &m,
                    b.as_ref(),
                    &rows,
                    t,
                    behind.any(),
                    behind.hold(),
                )?;
                Ok(())
            })
            .await
            // The engine may have noted a waiting exit that was then rolled back.
            .inspect_err(|_| self.engine.mark_exits_dirty())
    }
    async fn watched(&self) -> Watched {
        let cache = self.cache.read().await;
        Watched {
            targets: cache.targets.clone(),
            addresses: cache.addresses.clone(),
            predict: cache.has_predict(),
        }
    }
    /// Keeps a connection to `node` until it fails. When the wallets to watch change, a
    /// second one subscribes for the new ones. The first only hangs up once the second has
    /// every fill, so that none falls between the two.
    pub(super) async fn chain_session(&self, node: usize) -> Result<()> {
        self.chain_lines(node, PACE).await
    }
    /// `pace` is [`PACE`], quicker in tests.
    pub(super) async fn chain_lines(&self, node: usize, pace: Pace) -> Result<()> {
        let label = host(&self.http.bsc_ws[node]);
        let mut watched = self.watched().await;
        let mut relief = Arc::new(Relief::default());
        let mut line = self
            .chain_line(node, watched.clone(), relief.clone(), None, pace.answer)
            .boxed();
        let mut next: Option<(Watched, Arc<Relief>, BoxFuture<'_, Result<()>>)> = None;
        let mut refused = 0;
        let mut poll = interval(pace.poll);
        poll.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            let alone = next.is_none();
            let second = async {
                match &mut next {
                    Some((.., second)) => second.await,
                    None => std::future::pending().await,
                }
            };
            // Part of the `select!`, so that the connections go on meanwhile. One that stands
            // in line for the cache before this would block it for good otherwise.
            let look = async {
                poll.tick().await;
                self.watched().await
            };
            tokio::select! {
                // It failed, or the second one has taken over.
                ended = &mut line => match next.take().filter(|_| relief.given()) {
                    Some(second) => {
                        (watched, relief, line) = second;
                        eprintln!("BSC WS 节点 {label} 的关注地址有变化，已换到新连接，中间没有断开");
                    }
                    None => return ended,
                },
                ended = second => {
                    next = None;
                    if relief.given() {
                        // It was in charge already. The first one is just about to end.
                        let _ = line.await;
                        return ended;
                    }
                    if let Err(e) = ended {
                        // An HTTPS node that does not answer says nothing about this one.
                        refused += u32::from(e.downcast_ref::<WsFault>().is_some());
                        eprintln!("BSC WS 节点 {label} 按新地址另开的连接没有接上，旧连接继续用：{e:#}");
                    }
                }
                now = look, if alone => {
                    if now == watched {
                        refused = 0;
                    } else if refused == REFUSED_LINES {
                        eprintln!("BSC WS 节点 {label} 一直开不了第二条连接，断开后按新地址重连");
                        relief.give();
                    } else {
                        let (after, first) = (Arc::new(Relief::default()), Some(relief.clone()));
                        let second = self
                            .chain_line(node, now.clone(), after.clone(), first, pace.answer)
                            .boxed();
                        next = Some((now, after, second));
                    }
                }
            }
        }
    }
    /// One connection to `node`, for the same wallets throughout. It ends when it fails, or
    /// when it is given `relief`. A second connection `relieves` the first one.
    ///
    /// A connection only has every fill after some block, its floor. Those up to there come
    /// from the confirmed scan. Until the scan has reached the floor, the fills that are
    /// pushed are held: the fills of an account have to be handled in the order of the
    /// chain, and one that turns up after a later one freezes the round.
    ///
    /// Errors of the WebSocket node itself are `WsFault`.
    async fn chain_line(
        &self,
        node: usize,
        watched: Watched,
        relief: Arc<Relief>,
        mut relieves: Option<Arc<Relief>>,
        answer: Duration,
    ) -> Result<()> {
        let mut ws = socket::connect(self.http.bsc_ws[node].clone(), false, None)
            .await
            .map_err(ws_fault)?;
        socket::send(
            &mut ws,
            json!({"id":1,"method":"eth_chainId","params":[],"jsonrpc":"2.0"}),
        )
        .await
        .map_err(ws_fault)?;
        let identity = socket::next(&mut ws).await.map_err(ws_fault)?;
        let chain = scalar(&identity["result"]).and_then(|id| hex_height(&id));
        if identity["id"] != 1 || chain.ok() != Some(56) {
            return Err(ws_fault(anyhow::anyhow!("WSS 链 ID 不符")));
        }
        let filters = watched.filters();
        // Then the header of each new block. A fill whose header has been pushed needs
        // no HTTPS round trip before its decision.
        let heads_request = 2 + filters.len() as u64;
        let mut pending = BTreeSet::new();
        for (i, filter) in filters.into_iter().enumerate() {
            let sub = 2 + i as u64;
            pending.insert(sub);
            socket::send(
                &mut ws,
                json!({"id":sub,"method":"eth_subscribe","params":["logs",filter],"jsonrpc":"2.0"}),
            )
            .await
            .map_err(ws_fault)?;
        }
        pending.insert(heads_request);
        socket::send(
            &mut ws,
            json!({"id":heads_request,"method":"eth_subscribe","params":["newHeads"],"jsonrpc":"2.0"}),
        )
        .await
        .map_err(ws_fault)?;
        let (mut subscriptions, mut heads_sub) = (BTreeSet::new(), String::new());
        let mut floor = 0;
        tokio::time::timeout(answer, async {
            while !pending.is_empty() {
                let v = socket::next(&mut ws).await?;
                // A subscription that is not confirmed yet may have missed this block.
                floor = floor.max(pushed_block(&v).unwrap_or(0));
                if let Some(id) = v["id"].as_u64()
                    && pending.remove(&id)
                {
                    let sub = scalar(&v["result"])?;
                    ensure!(!sub.is_empty(), "订阅编号无效");
                    if id == heads_request {
                        heads_sub = sub;
                    } else {
                        subscriptions.insert(sub);
                    }
                }
            }
            Ok::<_, anyhow::Error>(())
        })
        .await
        .map_err(|_| anyhow::anyhow!("订阅确认超时"))
        .flatten()
        .map_err(ws_fault)?;
        floor = floor.max(self.http.tip().await?);
        // Kept until nothing of the blocks after the floor waits here any more.
        let mut waits = Some(self.ws_hub.await_scan(floor, &self.wake));
        // `from` is a block whose fills have all been pushed: only later ones are noted.
        let sit = |from: u64| Seat {
            hub: &self.ws_hub,
            node,
            reconnect: self
                .ws_hub
                .set_connected(node, from, watched.targets.clone()),
        };
        // A second connection does not count for the node before it takes over.
        let mut seat = None;
        if relieves.is_none() {
            seat = Some(sit(floor));
            self.health("BSC WS", true).await?;
            self.sync_ws_degraded().await;
        }
        let mut inbox = Inbox {
            messages: stream::unfold(ws, |mut ws| async move {
                let next = socket::next(&mut ws).await;
                Some((next, ws))
            })
            .boxed(),
            backlog: VecDeque::new(),
            lost: None,
        };
        let mut heads = Heads::default();
        let mut burst: Vec<(Log, Seen)> = Vec::new();
        let mut deadline = tokio::time::Instant::now();
        // The newest block pushed, 0 before the first push.
        let mut newest = 0;
        let silent = tokio::time::Instant::now() + answer;
        // What waits until the scan has reached the floor, and when that was.
        let mut held: VecDeque<(Value, i64)> = VecDeque::new();
        // How many of the messages that were held are still to be read again.
        let mut handing = 0usize;
        let (mut open, mut released) = (false, 0);
        let mut scanned = self.ws_hub.scanned.subscribe();
        'session: loop {
            let reached = open || self.cache.read().await.checkpoint >= floor;
            // The first connection works. Another one relieves it only if it pushes too.
            if !open && reached && (relieves.is_none() || newest > 0) {
                (open, released) = (true, now());
                if let Some(first) = relieves.take() {
                    seat = Some(sit(floor.max(newest)));
                    first.give();
                }
                // Ahead of anything that was read later.
                handing = held.len();
                for fill in held.drain(..).rev() {
                    inbox.backlog.push_front(fill);
                }
            }
            // The scan goes on once it is at the floor and nothing of the later blocks waits
            // here: nothing is held, and what was held has been decided.
            if waits.is_some() && reached && held.is_empty() && handing == 0 && burst.is_empty() {
                waits = None;
            }
            let (message, seen) = match inbox.backlog.pop_front() {
                Some(read) => {
                    handing = handing.saturating_sub(1);
                    read
                }
                None if inbox.lost.is_some() => {
                    let e = inbox
                        .lost
                        .take()
                        .unwrap_or_else(|| anyhow::anyhow!("WebSocket 连接断开"));
                    return Err(self.leave(&mut burst, ws_fault(e)).await);
                }
                // Every branch but the last starts the session's loop over, or ends it.
                None => tokio::select! {
                    _=relief.ready.notified()=>{
                        self.flush_burst(&mut burst).await?;
                        return Ok(());
                    },
                    _=Seat::deaf(&seat)=>{
                        let e = ws_fault(anyhow::anyhow!("WS 订阅静默漏推成交，已强制重连"));
                        return Err(self.leave(&mut burst, e).await);
                    },
                    _=sleep_until(deadline),if !burst.is_empty()=>{
                        self.flush_burst(&mut burst).await?;
                        // It may have been the last of what was held.
                        continue 'session;
                    },
                    _=scanned.changed(),if !open=>continue 'session,
                    _=sleep_until(silent),if relieves.is_some()&&newest==0=>{
                        return Err(ws_fault(anyhow::anyhow!("新连接没有推送任何区块")));
                    },
                    next=inbox.messages.next()=>match read(next) {
                        Ok(message)=>(message, now()),
                        Err(e)=>return Err(self.leave(&mut burst,ws_fault(e)).await),
                    }
                },
            };
            if message["method"] != "eth_subscription" {
                continue;
            }
            let subscription = message["params"]["subscription"].as_str().unwrap_or("");
            if subscription != heads_sub && !subscriptions.contains(subscription) {
                continue;
            }
            if let Some(block) = pushed_block(&message) {
                // The first push tells from which block on nothing is missing. The HTTPS
                // node that gave the height can be some blocks behind.
                if newest == 0 && block > floor + 1 {
                    (floor, open) = (block - 1, false);
                    waits = Some(self.ws_hub.await_scan(floor, &self.wake));
                }
                newest = newest.max(block);
            }
            if subscription == heads_sub {
                match pushed(&message, seen) {
                    Ok(block) => {
                        self.ws_hub.note_head(node, block.head.height);
                        self.ws_hub.keep_head(block.clone());
                        heads.keep(block);
                    }
                    Err(e) => return Err(self.leave(&mut burst, e).await),
                }
                if !open {
                    // The scan should not wait for its next poll: what is held here is only
                    // followed for a few seconds.
                    self.wake.notify_one();
                }
                continue;
            }
            // PublicNode pushes an empty result when it drops a subscription. Reconnect.
            let Ok(mut log) = serde_json::from_value::<Log>(message["params"]["result"].clone())
            else {
                let e = ws_fault(anyhow::anyhow!("订阅推送的日志无效"));
                return Err(self.leave(&mut burst, e).await);
            };
            if log.removed {
                let id = log.id().ok();
                burst.retain(|(waiting, _)| id.is_none() || waiting.id().ok() != id);
                held.retain(|(waiting, _)| id.is_none() || pushed_id(waiting) != id);
                // USDT transfers are read from confirmed blocks only. A fill counts as soon
                // as a node pushes it, so its round must not go on with one that may not
                // exist. One node says so here. The confirmed scan asks those that have the
                // blocks it records.
                if let Some(id) = id.filter(|_| !log.address.eq_ignore_ascii_case(USDT)) {
                    let block = log.order().map_or(0, |(block, _)| block);
                    let tokens = self.cache.read().await.tokens.clone();
                    let frozen = self
                        .db
                        .urgent(move |c| freeze_revoked(c, &id, block, &tokens))
                        .await;
                    if let Err(e) = frozen {
                        return Err(self.leave(&mut burst, e).await);
                    }
                }
                self.wake.notify_one();
                continue;
            }
            if log.address.eq_ignore_ascii_case(USDT) {
                self.wake.notify_one();
                continue;
            }
            if let Ok(id) = log.id() {
                self.ws_hub.mark_node_seen(node, &id);
            }
            let place = match log.order() {
                Ok(order) => order,
                Err(e) => return Err(self.leave(&mut burst, e).await),
            };
            let n = place.0;
            if n <= floor {
                continue;
            }
            // Only a fill of a traded market needs its block header now. Others are
            // archived from confirmed blocks and must not hold up the next fill. So are
            // those of a wallet added since: the next connection has all of its fills.
            let untraded = {
                let cache = self.cache.read().await;
                let ours = |wallet: &String| {
                    watched.targets.contains(wallet) && cache.targets.contains(wallet)
                };
                if log.is_orders_matched() {
                    log.raw_orders_matched().is_ok_and(|raw| {
                        !raw.iter()
                            .any(|r| ours(&r.1) && cache.tokens.contains_key(&r.2))
                    })
                } else {
                    log.owner().is_ok_and(|o| !ours(&o))
                        || log
                            .asset()
                            .is_ok_and(|(token, _)| !cache.tokens.contains_key(&token))
                }
            };
            if untraded {
                continue;
            }
            // BUG 06: Notify `Engine` at once, before the fill is held or batched and before its
            // header is awaited, so that no BUY for this wallet/dir goes out meanwhile.
            if log.is_orders_matched() {
                if let Ok(raws) = log.raw_orders_matched() {
                    let cache = self.cache.read().await;
                    for (_, maker, pos_id, side, ..) in raws {
                        if side == Side::Sell
                            && cache.targets.contains(&maker)
                            && let Some(m_id) = cache.tokens.get(&pos_id)
                            && let Some(dir) =
                                cache.markets.get(m_id).and_then(|m| m.tokens.get(&pos_id))
                        {
                            self.engine
                                .notify_target_sell_seen(m_id, &maker, *dir, place, seen);
                        }
                    }
                }
            } else if let (Ok(owner), Ok((token, Side::Sell))) = (log.owner(), log.asset()) {
                let cache = self.cache.read().await;
                if cache.targets.contains(&owner)
                    && let Some(m_id) = cache.tokens.get(&token)
                    && let Some(dir) = cache.markets.get(m_id).and_then(|m| m.tokens.get(&token))
                {
                    self.engine
                        .notify_target_sell_seen(m_id, &owner, *dir, place, seen);
                }
            }
            if !open {
                if held.len() >= MAX_INBOX_BACKLOG {
                    return Err(ws_fault(anyhow::anyhow!("WS 积压消息过多，主动重连")));
                }
                if waits.is_none() {
                    waits = Some(self.ws_hub.await_scan(floor, &self.wake));
                }
                held.push_back((message, seen));
                continue;
            }
            // Contiguous fragments of one legacy sell (`same_sale` within `sell_batch_ms`) or one
            // owner's taker buy sweep (`same_buy_burst` within `buy_batch_ms`) may share a decision.
            // A different side/owner/token, Predict v2 batch, or window expiry flushes immediately.
            let sale = !log.is_orders_matched()
                && matches!(log.asset(), Ok((_, Side::Sell)))
                && self.cfg.sell_batch_ms > 0;
            let buy_burst = !log.is_orders_matched()
                && log.taker_leg()
                && matches!(log.asset(), Ok((_, Side::Buy)))
                && self.cfg.buy_batch_ms > 0;
            let batch_ms = if sale {
                self.cfg.sell_batch_ms
            } else if buy_burst {
                self.cfg.buy_batch_ms
            } else {
                0
            };
            let flush = burst.first().is_some_and(|(first, arrival)| {
                let same_group = if sale {
                    log.same_sale(first)
                } else if buy_burst {
                    log.same_buy_burst(first)
                } else {
                    false
                };
                !same_group
                    || seen < arrival.at
                    || seen - arrival.at > batch_ms as i64
                    || burst.len() >= 4096
            });
            // The header this or any peer WS node pushed for the log's own block, if it came first.
            // Otherwise wait for a WS push or an HTTPS node, whichever answers first.
            // What is buffered needs no header of this log's block: hand it over
            // meanwhile, rather than after.
            let hash = log.block_hash.as_deref().map(str::to_ascii_lowercase);
            let known = hash
                .as_deref()
                .and_then(|h| heads.get(n, h).or_else(|| self.ws_hub.get_head(n, h)));
            let (flushed, header) = tokio::join!(
                async {
                    if flush {
                        self.flush_burst(&mut burst).await
                    } else {
                        Ok(())
                    }
                },
                async {
                    match known {
                        Some(block) => Ok(block),
                        None => {
                            let wait = Wait {
                                node,
                                n,
                                hash: hash.as_deref(),
                                since: seen.max(released),
                                heads_sub: &heads_sub,
                            };
                            self.header_for(wait, &mut inbox, &mut heads).await
                        }
                    }
                }
            );
            flushed?;
            let block = match header {
                Ok(block) => block,
                Err(e) => return Err(self.leave(&mut burst, e).await),
            };
            // Only a header from HTTPS can name another block. Which of the two nodes is wrong
            // is not known yet, so this fill is left to the confirmed scan.
            if hash.as_deref() != Some(block.head.hash.as_str()) {
                self.wake.notify_one();
                let e = ws_fault(anyhow::anyhow!("推送的成交与 HTTPS 节点的区块不一致"));
                return Err(self.leave(&mut burst, e).await);
            }
            log.block_timestamp = Some(height((block.head.time / 1000) as u64));
            self.ws_hub.keep_head(block.clone());
            heads.keep(block.clone());
            // Set again for every fill: a further fill of a buy sweep restarts its quiet gap.
            let opened = burst.first().map_or(seen, |(_, first)| first.at);
            let quiet = match log.owner() {
                Ok(owner) if buy_burst => {
                    let own = self.cache.read().await.waits.get(&owner).copied();
                    Some(self.cfg.buy_quiet_for(own))
                }
                _ => buy_burst.then(|| self.cfg.buy_quiet()),
            };
            let remaining =
                (burst_due(opened, seen, batch_ms, quiet) - now()).clamp(0, batch_ms as i64) as u64;
            deadline = tokio::time::Instant::now() + Duration::from_millis(remaining);
            let stages = Seen {
                at: seen,
                block_ms: block.block_ms,
                header_ms: block.ready_ms.max(seen),
            };
            burst.push((log, stages));
            // Fills read while a header was awaited wait in the backlog. Each one tells
            // by its own arrival time whether it still belongs to this burst.
            if batch_ms == 0
                || (tokio::time::Instant::now() >= deadline && inbox.backlog.is_empty())
            {
                self.flush_burst(&mut burst).await?;
            }
        }
    }
    /// The header of a block whose fill came before the node pushed it. The push (from
    /// this node or any peer WS node) and the HTTPS nodes race, and the first header wins.
    /// When the HTTPS ask fails, the push keeps the rest of the time that ask could have
    /// taken. Other messages read meanwhile wait in the backlog, in order. A socket that
    /// fails meanwhile leaves the HTTPS answer to finish: the fills already read are still decided.
    async fn header_for(
        &self,
        wait: Wait<'_>,
        inbox: &mut Inbox,
        heads: &mut Heads,
    ) -> Result<Announced> {
        let https = self.ws_hub.announced_singleflight(&self.http, wait.n);
        tokio::pin!(https);
        let budget = ANNOUNCED_RETRY_MS.iter().sum::<u64>() as i64;
        let left = (wait.since + budget - now()).max(0) as u64;
        let give_up = tokio::time::Instant::now() + Duration::from_millis(left);
        // Unconditional absolute ceiling so a stalled HTTPS RPC node can never block WS
        // ingestion past signal expiry (R16/NET-04).
        let hard_limit = self.cfg.expiry.clamp(budget, 5_000);
        let hard_left = (wait.since + hard_limit - now()).max(0) as u64;
        let hard_give_up = tokio::time::Instant::now() + Duration::from_millis(hard_left);
        let mut failed = None;
        loop {
            // Register notification interest BEFORE checking `get_head` so a concurrent peer WS
            // push between the check and `select!` can never be missed.
            let peer_head = self.ws_hub.head_notified();
            tokio::pin!(peer_head);
            peer_head.as_mut().enable();
            if let Some(h) = wait.hash
                && let Some(block) = self.ws_hub.get_head(wait.n, h)
            {
                heads.keep(block.clone());
                return Ok(block);
            }
            // Neither source can give the header any more.
            if inbox.lost.is_some()
                && let Some(e) = failed.take()
            {
                return Err(e);
            }
            tokio::select! {
                _ = &mut peer_head => {
                    if let Some(h) = wait.hash
                        && let Some(block) = self.ws_hub.get_head(wait.n, h)
                    {
                        heads.keep(block.clone());
                        return Ok(block);
                    }
                },
                result = &mut https, if failed.is_none() => match result {
                    Ok(block) => {
                        self.ws_hub.keep_head(block.clone());
                        return Ok(block);
                    }
                    Err(e) => failed = Some(e),
                },
                _ = sleep_until(give_up), if failed.is_some() => {
                    if let Some(e) = failed.take() {
                        return Err(e);
                    }
                },
                _ = sleep_until(hard_give_up) => {
                    return Err(failed.take().unwrap_or_else(|| {
                        anyhow::anyhow!("等待区块头超时（{} ms）", hard_limit)
                    }));
                },
                next = inbox.messages.next(), if inbox.lost.is_none() => match read(next) {
                    Err(e) => inbox.lost = Some(e),
                    Ok(message) => {
                        let at = now();
                        if message["method"] == "eth_subscription"
                            && message["params"]["subscription"] == wait.heads_sub
                        {
                            let block = pushed(&message, at)?;
                            self.ws_hub.note_head(wait.node, block.head.height);
                            self.ws_hub.keep_head(block.clone());
                            let found = block.head.height == wait.n
                                && wait.hash == Some(block.head.hash.as_str());
                            heads.keep(block.clone());
                            if found {
                                return Ok(block);
                            }
                        } else {
                            if inbox.backlog.len() >= MAX_INBOX_BACKLOG {
                                return Err(ws_fault(anyhow::anyhow!("WS 积压消息过多，主动重连")));
                            }
                            inbox.backlog.push_back((message, at));
                        }
                    }
                },
            }
        }
    }
    async fn sync_ws_degraded(&self) {
        if self.http.bsc_ws.len() <= 1 {
            return;
        }
        let issues = self
            .ws_hub
            .degraded_nodes()
            .into_iter()
            .filter_map(|(idx, why)| self.http.bsc_ws.get(idx).map(|u| (host(u), why)))
            .collect::<BTreeMap<_, _>>();
        let _ = self
            .db
            .atomic(move |c| {
                if issues.is_empty() {
                    c.execute("DELETE FROM kv WHERE key='ws_degraded'", [])?;
                    Ok(())
                } else {
                    db::put(c, "ws_degraded", &issues)
                }
            })
            .await;
    }
    /// Runs every configured BSC WebSocket node in parallel when more than one is configured
    /// so the fastest node wins every fill and one silently dropped subscription cannot stall
    /// live trading. Falls back to `chain_loop` when a single node is configured.
    pub async fn chain_race_loop(&self) -> Result<()> {
        let nodes = self.http.bsc_ws.len();
        if nodes <= 1 {
            return self.chain_loop().await;
        }
        futures_util::future::try_join_all((0..nodes).map(|node| self.chain_node_loop(node)))
            .await?;
        Ok(())
    }
    async fn chain_node_loop(&self, node: usize) -> Result<()> {
        let mut failures = 0;
        let label = host(&self.http.bsc_ws[node]);
        loop {
            let started = tokio::time::Instant::now();
            let Err(e) = self.chain_session(node).await else {
                failures = 0;
                continue;
            };
            let fault = e.downcast_ref::<WsFault>().is_some();
            let why = if fault {
                format!("{e:#}（{label}）")
            } else {
                format!("{e:#}")
            };
            let (any_up, errors) = self.ws_hub.set_disconnected(node, Some(why.clone()));
            self.sync_ws_degraded().await;
            if any_up {
                eprintln!("BSC WS 节点 {label} 断开（其余节点仍在运行）：{why}");
                let _ = self
                    .db
                    .atomic({
                        let label = label.clone();
                        let why = why.clone();
                        move |c| {
                            db::audit(
                                c,
                                "ws_node_drop",
                                json!({"node": label, "why": why, "others_up": true}),
                            )
                        }
                    })
                    .await;
            } else {
                self.engine.bump_net_epoch();
                let summary = if errors.is_empty() {
                    why
                } else {
                    errors.join("；")
                };
                self.health_of("BSC WS", Err(summary)).await?;
            }
            if started.elapsed() > SESSION_SETTLED {
                failures = 0;
            }
            backoff(&mut failures).await;
        }
    }
    /// With several WebSocket nodes, a node that fails before its session has settled
    /// hands over to the next one. See `next_ws_node`.
    pub async fn chain_loop(&self) -> Result<()> {
        let nodes = self.http.bsc_ws.len();
        let (mut failures, mut node) = (0, 0);
        loop {
            let started = tokio::time::Instant::now();
            let Err(e) = self.chain_session(node).await else {
                failures = 0;
                continue;
            };
            self.engine.bump_net_epoch();
            // Only a fault of the WebSocket node names it. An HTTPS error names its own.
            let fault = e.downcast_ref::<WsFault>().is_some();
            let why = if nodes > 1 && fault {
                format!("{e:#}（{}）", host(&self.http.bsc_ws[node]))
            } else {
                format!("{e:#}")
            };
            self.health_of("BSC WS", Err(why)).await?;
            let settled = started.elapsed() > SESSION_SETTLED;
            let next = next_ws_node(node, nodes, fault, settled);
            if next != node {
                node = next;
                eprintln!("BSC WS 改用 {}", host(&self.http.bsc_ws[node]));
            }
            if settled {
                failures = 0
            }
            backoff(&mut failures).await
        }
    }
}
