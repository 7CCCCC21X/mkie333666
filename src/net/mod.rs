//! Read-only BSC and Predict feeds. An opt-in feature adds a separate authenticated client.
#[cfg(feature = "exchange")]
pub mod exchange;
pub mod gas;
pub mod http;
pub mod latency;
pub mod socket;

use self::http::ReadClients;
use crate::{
    config::{Config, Watchlist, read_json},
    db::{self, Writer},
    engine::Engine,
    monitor::Graph,
    protocol::{Book, Market},
    units::{beijing_day, clip, now},
};
use anyhow::{Result, ensure};
use rusqlite::Connection;
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet, HashSet, VecDeque},
    path::Path,
    sync::{
        Arc, Mutex, PoisonError,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::sync::{Notify, RwLock};
use tokio::time::sleep;

const WS_SEEN_CAP: usize = 4096;

#[derive(Default)]
struct BoundedSet {
    order: VecDeque<String>,
    set: HashSet<String>,
}
impl BoundedSet {
    fn insert(&mut self, id: String) -> bool {
        if !self.set.insert(id.clone()) {
            return false;
        }
        self.order.push_back(id);
        while self.order.len() > WS_SEEN_CAP {
            if let Some(old) = self.order.pop_front() {
                self.set.remove(&old);
            }
        }
        true
    }
    fn contains(&self, id: &str) -> bool {
        self.set.contains(id)
    }
    fn remove(&mut self, id: &str) {
        if self.set.remove(id) {
            self.order.retain(|x| x != id);
        }
    }
    fn clear(&mut self) {
        self.order.clear();
        self.set.clear();
    }
}

struct WsNode {
    connected: bool,
    start_block: u64,
    first_head: Option<u64>,
    targets: BTreeSet<String>,
    seen: BoundedSet,
    last_error: Option<String>,
    reconnect: Arc<Notify>,
}
impl WsNode {
    fn new() -> Self {
        Self {
            connected: false,
            start_block: 0,
            first_head: None,
            targets: BTreeSet::new(),
            seen: BoundedSet::default(),
            last_error: None,
            reconnect: Arc::new(Notify::new()),
        }
    }
    fn effective_start(&self) -> u64 {
        self.first_head
            .map_or(self.start_block, |h| self.start_block.max(h))
    }
}

/// Coordinates concurrent BSC WebSocket nodes: deduplicates realtime fills atomically so the
/// fastest node wins without splitting bursts, shares pushed block headers across all nodes,
/// tracks per-node seen logs, and triggers forced reconnects whenever confirmed `eth_getLogs`
/// catches a fill that an active session silently missed.
struct InflightHead {
    seq: u64,
    tx: tokio::sync::broadcast::Sender<std::result::Result<chain::Announced, String>>,
    waiters: usize,
    cancel: Arc<Notify>,
}

struct WsHub {
    nodes: Mutex<Vec<WsNode>>,
    dispatched: Mutex<BoundedSet>,
    heads: Mutex<chain::Heads>,
    head_notify: Notify,
    inflight_seq: std::sync::atomic::AtomicU64,
    inflight_heads: Mutex<std::collections::HashMap<u64, InflightHead>>,
    /// Held from the claim of a burst until its decision is in the ledger. Connections that
    /// hand on fills at the same moment could change the order of one account's fills
    /// otherwise, which freezes the round.
    turn: tokio::sync::Mutex<()>,
    /// Changes whenever the confirmed scan has moved on.
    scanned: tokio::sync::watch::Sender<()>,
    /// Blocks that the confirmed scan does not go past for now. See `scan_to`.
    awaited: Mutex<Awaited>,
}
/// How long the confirmed scan stays at a block for a connection that has yet to decide
/// what it held. Deciding takes milliseconds. A connection that is stuck for this long does
/// not hold up the record, which everything else is checked against.
const SCAN_KEPT: Duration = Duration::from_secs(5);
struct Awaited {
    /// The blocks, each with a number of its own: two connections can wait at one block.
    floors: BTreeSet<(u64, u64)>,
    next: u64,
    /// The block that the scan is kept at, and since when.
    kept: Option<(u64, tokio::time::Instant)>,
    /// `SCAN_KEPT`, shorter in tests.
    limit: Duration,
}
/// A block that the confirmed scan does not go past for as long as a connection keeps this.
pub(super) struct Floor<'a> {
    hub: &'a WsHub,
    floor: (u64, u64),
    wake: &'a Notify,
}
impl Drop for Floor<'_> {
    fn drop(&mut self) {
        let mut awaited = self
            .hub
            .awaited
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        awaited.floors.remove(&self.floor);
        drop(awaited);
        // The scan goes on at once, not at its next poll.
        self.wake.notify_one();
    }
}
impl WsHub {
    fn new(count: usize) -> Self {
        let n = count.max(1);
        let nodes = (0..n).map(|_| WsNode::new()).collect();
        Self {
            nodes: Mutex::new(nodes),
            dispatched: Mutex::new(BoundedSet::default()),
            heads: Mutex::new(chain::Heads::default()),
            head_notify: Notify::new(),
            inflight_seq: std::sync::atomic::AtomicU64::new(1),
            inflight_heads: Mutex::new(std::collections::HashMap::new()),
            turn: tokio::sync::Mutex::new(()),
            scanned: tokio::sync::watch::Sender::new(()),
            awaited: Mutex::new(Awaited {
                floors: BTreeSet::new(),
                next: 0,
                kept: None,
                limit: SCAN_KEPT,
            }),
        }
    }
    /// A connection hands on what it holds once the confirmed scan has reached `block`. The
    /// scan goes no further until the connection lets go of what this returns: it has
    /// decided what it held by then, or it has ended. `wake` tells the scan so.
    fn await_scan<'a>(&'a self, block: u64, wake: &'a Notify) -> Floor<'a> {
        let mut awaited = self.awaited.lock().unwrap_or_else(PoisonError::into_inner);
        let floor = (block, awaited.next);
        awaited.next += 1;
        awaited.floors.insert(floor);
        Floor {
            hub: self,
            floor,
            wake,
        }
    }
    /// Where a scan round from `from` towards `to` ends: at a block that a connection waits
    /// for, if there is one on the way, and at `from` if the scan is there already. The fills
    /// that the connection holds are of later blocks. They would come as history, and not be
    /// followed, if the scan took those blocks in before the connection has decided them.
    /// The scan stays for `SCAN_KEPT` at most. After that it goes on as if the connection
    /// had let go.
    fn scan_to(&self, from: u64, to: u64) -> u64 {
        let mut awaited = self.awaited.lock().unwrap_or_else(PoisonError::into_inner);
        if awaited
            .floors
            .first()
            .is_some_and(|(block, _)| *block <= from)
        {
            let now = tokio::time::Instant::now();
            let since = match awaited.kept {
                Some((at, since)) if at == from => since,
                _ => now,
            };
            if now.duration_since(since) < awaited.limit {
                awaited.kept = Some((from, since));
                return from;
            }
            awaited.floors.retain(|(block, _)| *block > from);
        }
        awaited.kept = None;
        let next = awaited.floors.first();
        next.map_or(to, |(block, _)| to.min(*block))
    }
    /// Coalesces concurrent HTTPS `announced(n)` header fetches across racing BSC WS nodes
    /// into a single in-flight RPC call per block height (R17/NET-05), and cancels the shared
    /// HTTPS retry loop immediately once all waiters complete (e.g., when a WS `newHeads`
    /// push wins the race).
    pub(super) async fn announced_singleflight(
        self: &Arc<Self>,
        http: &ReadClients,
        n: u64,
    ) -> Result<chain::Announced> {
        struct WaitGuard {
            hub: Arc<WsHub>,
            n: u64,
            seq: u64,
        }
        impl Drop for WaitGuard {
            fn drop(&mut self) {
                let mut map = self
                    .hub
                    .inflight_heads
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner);
                if let Some(entry) = map.get_mut(&self.n)
                    && entry.seq == self.seq
                {
                    entry.waiters = entry.waiters.saturating_sub(1);
                    if entry.waiters == 0
                        && let Some(done) = map.remove(&self.n)
                    {
                        done.cancel.notify_one();
                    }
                }
            }
        }
        let (mut rx, seq) = {
            let mut map = self
                .inflight_heads
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            if let Some(entry) = map.get_mut(&n) {
                entry.waiters += 1;
                (entry.tx.subscribe(), entry.seq)
            } else {
                let seq = self
                    .inflight_seq
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                let (tx, rx) = tokio::sync::broadcast::channel(1);
                let cancel = Arc::new(Notify::new());
                map.insert(
                    n,
                    InflightHead {
                        seq,
                        tx: tx.clone(),
                        waiters: 1,
                        cancel: cancel.clone(),
                    },
                );
                let hub = Arc::clone(self);
                let http = http.clone();
                tokio::spawn(async move {
                    tokio::select! {
                        res = http.announced(n) => {
                            let msg = match res {
                                Ok(block) => {
                                    hub.keep_head(block.clone());
                                    Ok(block)
                                }
                                Err(e) => Err(format!("{e:#}")),
                            };
                            let mut map = hub
                                .inflight_heads
                                .lock()
                                .unwrap_or_else(PoisonError::into_inner);
                            if map.get(&n).is_some_and(|e| e.seq == seq) {
                                map.remove(&n);
                            }
                            drop(map);
                            let _ = tx.send(msg);
                        }
                        _ = cancel.notified() => {}
                    }
                });
                (rx, seq)
            }
        };
        let _guard = WaitGuard {
            hub: Arc::clone(self),
            n,
            seq,
        };
        match rx.recv().await {
            Ok(Ok(block)) => Ok(block),
            Ok(Err(e)) => anyhow::bail!("{e}"),
            Err(_) => http.announced(n).await,
        }
    }
    fn get_head(&self, n: u64, hash: &str) -> Option<chain::Announced> {
        self.heads
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(n, hash)
    }
    fn keep_head(&self, block: chain::Announced) {
        let mut heads = self.heads.lock().unwrap_or_else(PoisonError::into_inner);
        let is_new = heads.get(block.head.height, &block.head.hash).is_none();
        heads.keep(block);
        drop(heads);
        if is_new {
            self.head_notify.notify_waiters();
        }
    }
    fn head_notified(&self) -> tokio::sync::futures::Notified<'_> {
        self.head_notify.notified()
    }
    pub(super) fn set_connected(
        &self,
        node: usize,
        start_block: u64,
        targets: BTreeSet<String>,
    ) -> Arc<Notify> {
        let mut nodes = self.nodes.lock().unwrap_or_else(PoisonError::into_inner);
        let notify = Arc::new(Notify::new());
        if let Some(n) = nodes.get_mut(node) {
            n.connected = true;
            n.start_block = start_block;
            n.first_head = None;
            n.targets = targets;
            n.seen.clear();
            n.last_error = None;
            n.reconnect = notify.clone();
        }
        notify
    }
    /// `reconnect` is what `set_connected` gave the connection that ends. A later one may
    /// have taken its place since.
    pub(super) fn clear_connected(&self, node: usize, reconnect: &Arc<Notify>) {
        let mut nodes = self.nodes.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(n) = nodes.get_mut(node)
            && Arc::ptr_eq(&n.reconnect, reconnect)
        {
            n.connected = false;
        }
    }
    pub(super) fn set_disconnected(&self, node: usize, why: Option<String>) -> (bool, Vec<String>) {
        let mut nodes = self.nodes.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(n) = nodes.get_mut(node) {
            n.connected = false;
            n.last_error = why;
        }
        let any_up = nodes.iter().any(|n| n.connected);
        let errors = nodes
            .iter()
            .filter_map(|n| (!n.connected).then(|| n.last_error.clone()).flatten())
            .collect();
        (any_up, errors)
    }
    pub(super) fn degraded_nodes(&self) -> Vec<(usize, String)> {
        let nodes = self.nodes.lock().unwrap_or_else(PoisonError::into_inner);
        nodes
            .iter()
            .enumerate()
            .filter_map(|(i, n)| {
                (!n.connected)
                    .then(|| n.last_error.clone())
                    .flatten()
                    .map(|e| (i, e))
            })
            .collect()
    }
    pub(super) fn note_head(&self, node: usize, height: u64) {
        let mut nodes = self.nodes.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(n) = nodes.get_mut(node)
            && n.first_head.is_none()
        {
            n.first_head = Some(height);
        }
    }
    pub(super) fn mark_node_seen(&self, node: usize, id: &str) {
        let mut nodes = self.nodes.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(n) = nodes.get_mut(node) {
            n.seen.insert(id.to_owned());
        }
    }
    /// Atomically claims every unclaimed log id in `ids` under one lock, returning the
    /// indices that were claimed by this caller so concurrent WS nodes never race on bursts.
    pub(super) fn claim_batch(&self, ids: &[Option<String>]) -> Vec<usize> {
        let mut set = self
            .dispatched
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let mut claimed = Vec::with_capacity(ids.len());
        for (i, id) in ids.iter().enumerate() {
            match id {
                Some(id) => {
                    if set.insert(id.clone()) {
                        claimed.push(i);
                    }
                }
                None => claimed.push(i),
            }
        }
        claimed
    }
    pub(super) fn unclaim_batch(&self, ids: &[String]) {
        let mut set = self
            .dispatched
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        for id in ids {
            set.remove(id);
        }
    }
    /// Inspects confirmed exchange logs (`id`, `block`, `owner`). Any connected node
    /// whose subscription was active before `block`, watched `owner`, and never pushed `id`
    /// has a silently dropped `logs` subscription and is signalled to reconnect immediately.
    pub(super) fn check_missed_logs(&self, confirmed: &[(String, u64, String)]) -> Vec<usize> {
        if confirmed.is_empty() {
            return Vec::new();
        }
        let nodes = self.nodes.lock().unwrap_or_else(PoisonError::into_inner);
        let mut kicked = Vec::new();
        for (idx, node) in nodes.iter().enumerate() {
            if !node.connected {
                continue;
            }
            let floor = node.effective_start();
            let missed = confirmed.iter().any(|(id, block, owner)| {
                *block > floor && node.targets.contains(owner) && !node.seen.contains(id)
            });
            if missed {
                node.reconnect.notify_one();
                kicked.push(idx);
            }
        }
        kicked
    }
}

#[derive(Default)]
struct Cache {
    markets: BTreeMap<String, Market>,
    books: BTreeMap<String, Book>,
    tokens: BTreeMap<String, String>,
    targets: BTreeSet<String>,
    addresses: BTreeSet<String>,
    /// See `risk::buy_waits`. Read anew with each round of the scan.
    waits: BTreeMap<String, u32>,
    checkpoint: u64,
    /// When a round of the scan last found the record at the newest confirmed block of the
    /// node asked first, in wall-clock milliseconds. Zero before that.
    level: i64,
    /// See `chain::recorded_since`.
    recorded_since: i64,
    /// Slugs of the up/down series that are the configured market, and when they were read.
    series: Vec<String>,
    series_at: i64,
}
impl Cache {
    fn has_predict(&self) -> bool {
        self.markets
            .values()
            .any(|m| m.protocol == crate::protocol::Protocol::Predict)
    }
    fn install(&mut self, m: Market) -> Result<()> {
        m.validate()?;
        ensure!(
            m.id.parse::<u64>()
                .is_ok_and(|n| n > 0 && n.to_string() == m.id),
            "网络市场 ID 必须是正整数"
        );
        if let Some(prev) = self.markets.get(&m.id) {
            ensure!(
                prev.tokens == m.tokens
                    && prev.exchange == m.exchange
                    && prev.protocol == m.protocol
                    && prev.start == m.start
                    && prev.end == m.end
                    && prev.asset == m.asset,
                "场次映射冲突"
            );
        }
        for t in m.tokens.keys() {
            ensure!(
                self.tokens.get(t).is_none_or(|v| v == &m.id),
                "同一 token 被分配到多个市场"
            );
        }
        for t in m.tokens.keys() {
            self.tokens.insert(t.clone(), m.id.clone());
        }
        self.markets.insert(m.id.clone(), m);
        Ok(())
    }
    fn wallets(&mut self, w: &Watchlist, g: &Graph) {
        self.targets = g.accounts.keys().cloned().collect();
        self.addresses = g.addresses(w);
    }
    fn book(&mut self, id: &str, b: Book) -> bool {
        if self.books.get(id).is_some_and(|old| {
            old.time > b.time || old.time == b.time && old.asks == b.asks && old.bids == b.bids
        }) {
            return false;
        }
        self.books.insert(id.to_owned(), b);
        true
    }
}
/// Book snapshots on their way to the `books` table, which only `compare` reads.
/// Decisions use the books in memory, so the feed never waits for the disk.
type BookRow = (String, i64, i64, String);
type BookGap = (String, i64);

/// Minimum interval between disk writes per market in compact book mode (latest snapshot only).
const COMPACT_BOOK_SAVE_MS: i64 = 2_000;

/// Opt-in flag (`ARCHIVE_BOOKS=yes|1|true|on`) for full tick-by-tick orderbook archiving used by
/// offline `compare` research. Default `false` stores only the latest snapshot per market so
/// 7x24 production databases stay within tens of megabytes instead of growing gigabytes per day.
pub fn archive_books_enabled() -> bool {
    std::env::var("ARCHIVE_BOOKS").ok().is_some_and(|v| {
        matches!(
            v.trim().to_ascii_lowercase().as_str(),
            "yes" | "1" | "true" | "on"
        )
    })
}

struct Archive {
    full_history: AtomicBool,
    rows: Mutex<Vec<BookRow>>,
    compact_rows: Mutex<BTreeMap<String, BookRow>>,
    compact_pending: Mutex<BTreeMap<String, (Book, i64)>>,
    last_sampled: Mutex<BTreeMap<String, i64>>,
    gaps: Mutex<Vec<BookGap>>,
    ready: Notify,
}
impl Default for Archive {
    fn default() -> Self {
        Self {
            full_history: AtomicBool::new(true),
            rows: Mutex::default(),
            compact_rows: Mutex::default(),
            compact_pending: Mutex::default(),
            last_sampled: Mutex::default(),
            gaps: Mutex::default(),
            ready: Notify::new(),
        }
    }
}
impl Archive {
    fn is_full(&self) -> bool {
        self.full_history.load(Ordering::Relaxed)
    }
    fn set_full(&self, full: bool) {
        self.full_history.store(full, Ordering::Relaxed);
    }
    /// Returns true if compact mode should serialize and queue a latest snapshot for `market` now.
    fn should_sample_compact(&self, market: &str, observed: i64) -> bool {
        let mut seen = self
            .last_sampled
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if let Some(&prev) = seen.get(market)
            && observed.saturating_sub(prev) < COMPACT_BOOK_SAVE_MS
        {
            return false;
        }
        if seen.len() >= 64 && !seen.contains_key(market) {
            let cutoff = observed.saturating_sub(600_000);
            seen.retain(|_, &mut ts| ts >= cutoff);
        }
        seen.insert(market.to_owned(), observed);
        true
    }
    /// Buffers the newest compact book snapshot arriving inside the 2s throttle window so
    /// trailing price drops (e.g. `0.49 -> 0.05` with no later ticks) always flush on edge expiry (B15).
    fn defer_compact(&self, market: &str, book: Book, observed: i64) {
        let mut pending = self
            .compact_pending
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if pending.len() >= 64 && !pending.contains_key(market) {
            let cutoff = observed.saturating_sub(600_000);
            pending.retain(|_, (_, ts)| *ts >= cutoff);
        }
        pending.insert(market.to_owned(), (book, observed));
    }
    /// Promotes any trailing-edge deferred compact books whose 2s window has elapsed (or all when
    /// `force_all == true`) into `compact_rows`, returning the earliest remaining wait duration in ms.
    fn promote_due_compact(&self, now_ms: i64, force_all: bool) -> Option<u64> {
        let mut ready_items = Vec::<(String, Book, i64)>::new();
        let mut min_wait_ms: Option<u64> = None;
        {
            let mut pending = self
                .compact_pending
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            if pending.is_empty() {
                return None;
            }
            let mut seen = self
                .last_sampled
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let mut due_keys = Vec::new();
            for (market, (_, obs)) in pending.iter() {
                let prev = seen.get(market).copied().unwrap_or(0);
                let elapsed = now_ms.saturating_sub(prev);
                if force_all || elapsed >= COMPACT_BOOK_SAVE_MS || *obs < prev {
                    due_keys.push(market.clone());
                } else {
                    let wait = (COMPACT_BOOK_SAVE_MS - elapsed).max(1) as u64;
                    min_wait_ms = Some(min_wait_ms.map_or(wait, |cur| cur.min(wait)));
                }
            }
            for k in due_keys {
                if let Some((book, obs)) = pending.remove(&k) {
                    seen.insert(k.clone(), now_ms.max(obs));
                    ready_items.push((k, book, obs));
                }
            }
        }
        for (market, book, obs) in ready_items {
            if let Ok(json) = serde_json::to_string(&book) {
                self.push_compact((market, book.time, obs, json));
            }
        }
        min_wait_ms
    }
    /// Queues one full-history row and returns how many are waiting.
    fn push(&self, row: BookRow) -> usize {
        let mut rows = self.rows.lock().unwrap_or_else(PoisonError::into_inner);
        rows.push(row);
        rows.len()
    }
    /// Queues/replaces the latest compact row for a market and returns pending market count.
    fn push_compact(&self, row: BookRow) -> usize {
        self.compact_pending
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&row.0);
        let mut map = self
            .compact_rows
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        map.insert(row.0.clone(), row);
        map.len()
    }
    /// Queues one book-clear gap timestamp and returns how many gap markers are waiting.
    fn push_gap(&self, gap: BookGap) -> usize {
        let mut gaps = self.gaps.lock().unwrap_or_else(PoisonError::into_inner);
        gaps.push(gap);
        gaps.len()
    }
    #[cfg(test)]
    fn take(&self) -> Vec<BookRow> {
        std::mem::take(&mut *self.rows.lock().unwrap_or_else(PoisonError::into_inner))
    }
    fn take_all(&self) -> (Vec<BookRow>, Vec<BookRow>, Vec<BookGap>) {
        let rows = std::mem::take(&mut *self.rows.lock().unwrap_or_else(PoisonError::into_inner));
        let compact = std::mem::take(
            &mut *self
                .compact_rows
                .lock()
                .unwrap_or_else(PoisonError::into_inner),
        )
        .into_values()
        .collect();
        let gaps = std::mem::take(&mut *self.gaps.lock().unwrap_or_else(PoisonError::into_inner));
        (rows, compact, gaps)
    }
}
#[derive(Clone)]
pub struct Network {
    http: ReadClients,
    /// The same nodes for what can wait: the scan of the chain and the checks beside it.
    later: ReadClients,
    db: Writer,
    engine: Arc<Engine>,
    cfg: Arc<Config>,
    watch: Arc<Watchlist>,
    cache: Arc<RwLock<Cache>>,
    wake: Arc<Notify>,
    market_wake: Arc<Notify>,
    signer_wake: Arc<Notify>,
    archive: Arc<Archive>,
    ws_hub: Arc<WsHub>,
}
impl Network {
    /// Controls whether `books` stores every WS tick (`true`, for offline `compare` research)
    /// or only the latest sampled snapshot per market (`false`, default for production daemons).
    pub fn set_full_book_archive(&self, full: bool) {
        self.archive.set_full(full);
    }
}
pub fn load_markets(path: &Path) -> Result<Vec<Market>> {
    let ms: Vec<Market> = read_json(path)?;
    let mut cache = Cache::default();
    for m in &ms {
        ensure!(!cache.markets.contains_key(&m.id), "重复市场 ID");
        cache.install(m.clone())?;
    }
    Ok(ms)
}
impl Network {
    pub fn new(
        path: &Path,
        cfg: Config,
        watch: Watchlist,
        http: ReadClients,
        ms: Vec<Market>,
    ) -> Result<Self> {
        let conn = db::open(path)?;
        let mut cache = Cache::default();
        for m in ms {
            cache.install(m)?;
        }
        // Recover open, recently expired, or unresolved-order markets before scanning gaps after a restart (NET-02).
        let positions = crate::orders::Portfolio::load(&conn, &cfg, now())?.positions;
        let pending_markets: std::collections::BTreeSet<String> = {
            let mut pq = conn.prepare(
                "SELECT DISTINCT market FROM intents WHERE status IN ('UNKNOWN','PENDING')",
            )?;
            pq.query_map([], |r| r.get::<_, String>(0))?
                .collect::<rusqlite::Result<_>>()?
        };
        let mut q = conn
            .prepare("SELECT value FROM kv WHERE key >= 'market_meta:' AND key < 'market_meta;'")?;
        for row in q.query_map([], |r| r.get::<_, String>(0))? {
            let m: Market = serde_json::from_str(&row?)?;
            if m.end >= now() - cfg.overlap_ms
                || positions.iter().any(|(k, p)| {
                    crate::orders::pos_market(k) == m.id && p.qty > crate::units::ZERO
                })
                || pending_markets.contains(&m.id)
            {
                cache.install(m)?;
            }
        }
        cache.wallets(&watch, &Graph::load(&conn, &watch)?);
        cache.waits = crate::risk::buy_waits(&conn)?;
        cache.recorded_since = chain::recorded_since(&conn)?.unwrap_or(i64::MAX);
        let ws_count = http.bsc_ws.len();
        Ok(Self {
            later: http.queued(queue::Place::After),
            http,
            db: Writer::start(path)?,
            engine: Arc::new(Engine::new(&cfg, &watch)),
            cfg: Arc::new(cfg),
            watch: Arc::new(watch),
            cache: Arc::new(RwLock::new(cache)),
            wake: Arc::new(Notify::new()),
            market_wake: Arc::new(Notify::new()),
            signer_wake: Arc::new(Notify::new()),
            archive: Arc::default(),
            ws_hub: Arc::new(WsHub::new(ws_count)),
        })
    }
    async fn health(&self, source: &'static str, ok: bool) -> Result<()> {
        self.health_of(source, if ok { Ok(()) } else { Err(String::new()) })
            .await
    }
    /// Records whether a source works and, when it does not, why: `Err` holds the reason,
    /// empty when there is none. See `record_health`.
    async fn health_of(
        &self,
        source: &'static str,
        state: std::result::Result<(), String>,
    ) -> Result<()> {
        let grace = self.cfg.health_alert_ms;
        self.db
            .atomic(move |c| record_health(c, source, state, grace, now()))
            .await
    }
    /// Sends the alerts that `record_health` holds back, and ends outages once their
    /// source has stayed up.
    async fn outage_loop(&self) -> Result<()> {
        let grace = self.cfg.health_alert_ms;
        if grace == 0 {
            return std::future::pending().await;
        }
        loop {
            sleep(Duration::from_secs(2)).await;
            self.db
                .atomic(move |c| overdue_outages(c, grace, now()).map(drop))
                .await?;
        }
    }
}
/// A source that went down and has not stayed up for the grace period since. Drops that
/// follow one another within the grace period are one outage: a source that keeps
/// dropping is not working, even when each drop is short.
#[derive(Clone, Copy, Serialize, Deserialize)]
struct Outage {
    /// When the first drop began.
    since: i64,
    /// Whether Telegram has been told.
    alerted: bool,
    /// How many times the source went down.
    #[serde(default = "one")]
    drops: u32,
    /// Downtime of the drops that have ended, in milliseconds.
    #[serde(default)]
    down_ms: i64,
    /// While the source is down: when this drop began. `since` when absent.
    #[serde(default)]
    down_at: Option<i64>,
    /// While the source is up again: since when.
    #[serde(default)]
    up: Option<i64>,
}
fn one() -> u32 {
    1
}
impl Outage {
    /// All downtime by time `t`, the current drop included.
    fn downtime(&self, t: i64) -> i64 {
        let current = match self.up {
            Some(_) => 0,
            None => t - self.down_at.unwrap_or(self.since),
        };
        self.down_ms.saturating_add(current.max(0))
    }
    /// The outage as people read it: how long, or how often and for how long in all.
    fn summary(&self, t: i64) -> String {
        let end = self.up.unwrap_or(t);
        if self.drops > 1 {
            format!(
                "{}内断开 {} 次，累计不可用 {}",
                lasted(end - self.since),
                self.drops,
                lasted(self.downtime(t))
            )
        } else {
            format!("中断 {}", lasted(end - self.since))
        }
    }
}
/// Records whether `source` works at time `t`. Every change of state is logged and
/// audited at once. Telegram hears of an outage only once it has `grace` of downtime,
/// which `overdue_outages` checks, and of the recovery only after such an alert and once
/// the source has stayed up for `grace`. A drop within `grace` of the last recovery
/// continues the same outage. Outages that end without an alert are counted per day for
/// the status. With `grace` zero, every drop and every recovery is alerted at once. A
/// new reason while the source stays down replaces the stored one and is logged only.
fn record_health(
    c: &Connection,
    source: &str,
    state: std::result::Result<(), String>,
    grace: i64,
    t: i64,
) -> Result<()> {
    let ok = state.is_ok();
    let reason = state.err().map(|e| clip(&e, 160)).filter(|w| !w.is_empty());
    let key = format!("health:{source}");
    let why_key = format!("why:{source}");
    let previous = db::get::<bool>(c, &key)?;
    if let Some(w) = &reason {
        if db::get::<String>(c, &why_key)?.as_ref() != Some(w) {
            db::put(c, &why_key, w)?;
            if previous == Some(false) {
                eprintln!("{source} 仍不可用：{w}");
            }
        }
    } else if previous != Some(true) {
        c.execute("DELETE FROM kv WHERE key=?", [&why_key])?;
    }
    if previous == Some(ok) {
        return Ok(());
    }
    db::put(c, &key, &ok)?;
    db::audit(
        c,
        "health",
        serde_json::json!({"source":source,"ok":ok,"why":reason}),
    )?;
    let outage_key = format!("outage:{source}");
    let outage = db::get::<Outage>(c, &outage_key)?;
    if !ok {
        let note = down_note(source, reason.as_deref(), None);
        if let Some(mut o) = outage.filter(|o| o.up.is_some()) {
            o.drops = o.drops.saturating_add(1);
            o.down_at = Some(t);
            o.up = None;
            eprintln!(
                "{note}（与上次中断间隔不足提醒时长，合并计算，第 {} 次）",
                o.drops
            );
            return db::put(c, &outage_key, &o);
        }
        eprintln!("{note}");
        let alerted = grace == 0;
        if alerted {
            db::emit(c, &format!("health:{source}:{t}"), "数据源状态", t, &note)?;
        }
        let o = Outage {
            since: t,
            alerted,
            drops: 1,
            down_ms: 0,
            down_at: Some(t),
            up: None,
        };
        return db::put(c, &outage_key, &o);
    }
    if previous.is_none() {
        return Ok(());
    }
    match outage {
        Some(mut o) if grace > 0 => {
            o.down_ms = o.downtime(t);
            o.down_at = None;
            o.up = Some(t);
            eprintln!("{source} 已恢复，{}", o.summary(t));
            db::put(c, &outage_key, &o)
        }
        outage => {
            c.execute("DELETE FROM kv WHERE key=?", [&outage_key])?;
            let lasted = outage.map_or(String::new(), |o| format!("，{}", o.summary(t)));
            eprintln!("{source} 已恢复{lasted}");
            let body = format!("{source} 已恢复{lasted}");
            db::emit(c, &format!("health:{source}:{t}"), "数据源状态", t, &body).map(drop)
        }
    }
}
/// Outages of one source that ended before they were alerted, on one Beijing day.
#[derive(Serialize, Deserialize)]
struct Brief {
    day: i64,
    count: u32,
}
/// Adds `drops` to today's count of short outages of `source` and returns the count.
fn brief_outage(c: &Connection, source: &str, t: i64, drops: u32) -> Result<u32> {
    let key = format!("brief:{source}");
    let day = beijing_day(t);
    let count = db::get::<Brief>(c, &key)?
        .filter(|b| b.day == day)
        .map_or(0, |b| b.count)
        .saturating_add(drops);
    db::put(c, &key, &Brief { day, count })?;
    Ok(count)
}
/// At time `t`: alerts, once, each outage that has `grace` of downtime while its source
/// is down or keeps dropping, and ends each outage whose source has stayed up for
/// `grace`, with a recovery message after an alert. Returns how many messages it sent.
fn overdue_outages(c: &Connection, grace: i64, t: i64) -> Result<usize> {
    let rows = c
        .prepare_cached("SELECT key,value FROM kv WHERE key >= 'outage:' AND key < 'outage;'")?
        .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let mut sent = 0;
    for (key, value) in rows {
        let source = &key["outage:".len()..];
        let down = db::get::<bool>(c, &format!("health:{source}"))? == Some(false);
        // A record that cannot be read, or that a source left behind while up, is dropped.
        let Ok(mut outage) = serde_json::from_str::<Outage>(&value) else {
            c.execute("DELETE FROM kv WHERE key=?", [&key])?;
            continue;
        };
        if !down && outage.up.is_none() {
            c.execute("DELETE FROM kv WHERE key=?", [&key])?;
            continue;
        }
        if !outage.alerted && outage.downtime(t) >= grace && (down || outage.drops > 1) {
            let why = db::get::<String>(c, &format!("why:{source}"))?;
            let body = if outage.drops > 1 {
                let why = why.map_or(String::new(), |w| format!("。最近原因：{w}"));
                format!("{source} 反复中断：{}{why}", outage.summary(t))
            } else {
                let lasted = lasted(t - outage.since);
                down_note(source, why.as_deref(), Some(&lasted))
            };
            let id = format!("health:{source}:{}", outage.since);
            db::emit(c, &id, "数据源状态", t, &body)?;
            outage.alerted = true;
            db::put(c, &key, &outage)?;
            sent += 1;
        }
        let Some(up) = outage.up.filter(|_| !down) else {
            continue;
        };
        if t - up < grace {
            continue;
        }
        c.execute("DELETE FROM kv WHERE key=?", [&key])?;
        let summary = outage.summary(t);
        if outage.alerted {
            let body = format!("{source} 已恢复，{summary}");
            eprintln!("{body}");
            db::emit(c, &format!("health:{source}:{up}"), "数据源状态", t, &body)?;
            sent += 1;
        } else {
            let count = brief_outage(c, source, t, outage.drops)?;
            eprintln!("{source} 中断已结束，{summary}，未到提醒时长，今日累计 {count} 次");
        }
    }
    Ok(sent)
}
/// How often the record's newest block is compared with the clock.
const RECORD_POLL: Duration = Duration::from_secs(5);
/// Ends the reason of an outage that lasts until a missing setting is made.
const SETUP_NEEDED: &str = "，配置后重启生效";
/// What is said of a source that went down, or with `lasted`, of one that has stayed down
/// for that long.
fn down_note(source: &str, why: Option<&str>, lasted: Option<&str>) -> String {
    match (why, lasted) {
        // The record is read and written as ever, it is only behind. Its reason says by how
        // much at the last look, which is what the reader has to know, not since when.
        (Some(w), _) if source == chain::RECORD => format!("{source}{w}。{RECORD_MEANS}"),
        (Some(w), None) if needs_person(w) => format!("{source} 不可用：{w}"),
        (Some(w), None) => format!("{source} 不可用：{w}。等待退避重试"),
        (None, None) => format!("{source} 不可用，等待退避重试"),
        (Some(w), Some(l)) if needs_person(w) => format!("{source} 不可用：{w}。已持续 {l}"),
        (Some(w), Some(l)) => format!("{source} 不可用：{w}。已持续 {l}，等待退避重试"),
        (None, Some(l)) => format!("{source} 不可用，已持续 {l}，等待退避重试"),
    }
}
/// What a record that is behind means for the person who follows trades with it.
const RECORD_MEANS: &str = "追上之前，新的买入可能跟不上，场次也可能被冻结";
/// Whether no retry ends an outage for this reason, only a person.
fn needs_person(why: &str) -> bool {
    why.ends_with(SETUP_NEEDED) || why == chain::REORG_STOP
}
/// How long an outage lasted, as people read it.
fn lasted(ms: i64) -> String {
    let ms = ms.max(0);
    match ms {
        0..10_000 => format!("{:.1} 秒", ms as f64 / 1000.0),
        10_000..60_000 => format!("{} 秒", ms / 1000),
        _ => format!("{} 分 {} 秒", ms / 60_000, ms % 60_000 / 1000),
    }
}
async fn backoff(failures: &mut u32) {
    let base = (500u64 << (*failures).min(7)).min(60_000);
    *failures = failures.saturating_add(1);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.subsec_nanos() as u64);
    let jitter = (base / 4).max(1);
    let delay = (base - jitter) + (nanos % (jitter + 1));
    sleep(Duration::from_millis(delay.max(100))).await;
}
mod ahead;
pub mod chain;
mod many;
pub mod poly;
mod positions;
pub mod predict;
mod queue;
impl Network {
    async fn predict_loop(&self) -> Result<()> {
        if !self.http.has_api() {
            let why = format!("未配置 PREDICT_API_KEY{SETUP_NEEDED}");
            self.health_of("Predict 只读凭证", Err(why)).await?;
            return std::future::pending().await;
        }
        self.health("Predict 只读凭证", true).await?;
        tokio::try_join!(
            self.review_loop(),
            self.market_loop(),
            self.book_loop(),
            self.archive_loop(),
            self.matches_loop(),
            self.signer_loop()
        )?;
        Ok(())
    }
    /// Outages are watched from the start: the chain check can be the first source down.
    pub async fn run(&self) -> Result<()> {
        tokio::select! {
            result = self.start() => result,
            result = self.outage_loop() => result,
            result = self.record_loop() => result,
        }
    }
    /// Tells when the confirmed record is behind the chain. The scan says nothing of that
    /// while its rounds go through, and everything that is read at the record's newest
    /// block is as old as that block. This reads the ledger alone, so that it tells of a
    /// scan that does not come back as well.
    async fn record_loop(&self) -> Result<()> {
        let mut watch = chain::RecordWatch::default();
        let mut behind = None;
        loop {
            sleep(RECORD_POLL).await;
            // The watch is not what the program runs for: a look that fails is tried again.
            if let Err(e) = self.record_once(&mut watch, &mut behind, now()).await {
                eprintln!("查看链上记录的进度没有完成，稍后重试：{e:#}");
            }
        }
    }
    /// One look of [`Self::record_loop`] at time `t`. `behind` is what the look before
    /// found.
    async fn record_once(
        &self,
        watch: &mut chain::RecordWatch,
        behind: &mut Option<bool>,
        t: i64,
    ) -> Result<()> {
        let read = |c: &mut Connection| {
            let head = db::get::<chain::Head>(c, "head")?;
            Ok((db::flag(c, "reorg")?, head))
        };
        let (stopped, Some(head)) = self.db.run(read).await? else {
            return Ok(());
        };
        if stopped {
            // A reorganisation stop keeps the record where it is, and says so itself. What
            // was said of a record behind is of the time before it. How it gets on is
            // looked at anew once the stop is lifted.
            *watch = chain::RecordWatch::default();
            if *behind == Some(true) {
                let why = format!("停在区块 {}，链重组停机期间不会前进", head.height);
                let key = format!("why:{}", chain::RECORD);
                self.db.run(move |c| db::put(c, &key, &why)).await?;
            }
            return Ok(());
        }
        let level = self.cache.read().await.level;
        let look = watch.look(&head, level, t);
        match look.state {
            // Still behind. What is shown of it follows the record, and the log has a line
            // each time the record was compared: how fast it gets on tells what holds it.
            Err(why) if *behind == Some(true) => {
                if let Some((went, over)) = look.went {
                    let over = lasted(over);
                    eprintln!("{}{why}（最近 {over}前进 {went} 个区块）", chain::RECORD);
                }
                self.db
                    .run(move |c| db::put(c, &format!("why:{}", chain::RECORD), &why))
                    .await
            }
            state => {
                let now_behind = state.is_err();
                if *behind != Some(now_behind) {
                    let grace = self.cfg.health_alert_ms;
                    self.db
                        .atomic(move |c| record_health(c, chain::RECORD, state, grace, t))
                        .await?;
                    *behind = Some(now_behind);
                }
                Ok(())
            }
        }
    }
    async fn start(&self) -> Result<()> {
        let mut failures = 0;
        while let Err(e) = self.http.check_chain().await {
            self.health_of("BSC 链校验", Err(format!("{e:#}"))).await?;
            backoff(&mut failures).await;
        }
        self.health("BSC 链校验", true).await?;
        #[cfg(feature = "exchange")]
        if self.engine.exchange.is_some() {
            tokio::try_join!(self.venue_loop(), self.read_loop())?;
            return Ok(());
        }
        self.read_loop().await
    }
    async fn wait_expiry_loop(&self) -> Result<()> {
        let wake = self.engine.wait_notify();
        // Reload & expire any orphaned `kv["pending_waits"]` and `kv["pending_exits"]` persisted before a restart/crash.
        self.engine.mark_waits_dirty();
        self.engine.mark_exits_dirty();
        self.engine.mark_shadow_requotes_dirty();
        loop {
            let Some(deadline) = self.engine.next_wait_deadline() else {
                wake.notified().await;
                continue;
            };
            let delay_ms = deadline.saturating_sub(now()).max(0) as u64;
            if delay_ms > 0 {
                tokio::select! {
                    _ = wake.notified() => continue,
                    _ = sleep(Duration::from_millis(delay_ms.saturating_add(2))) => {}
                }
            }
            let engine = Arc::clone(&self.engine);
            if let Err(e) = self.db.urgent(move |c| engine.expire_waits(c, now())).await {
                eprintln!("限价回落超时清理失败：{e:#}");
                self.engine.mark_waits_dirty();
                sleep(Duration::from_millis(100)).await;
            }
            if self.engine.has_pending_exits() {
                let engine = Arc::clone(&self.engine);
                if let Err(e) = self
                    .db
                    .urgent(move |c| engine.expire_pending_exits(c, now()))
                    .await
                {
                    eprintln!("排队跟卖到期清理失败：{e:#}");
                    self.engine.mark_exits_dirty();
                    sleep(Duration::from_secs(1)).await;
                }
            }
            #[cfg(feature = "exchange")]
            self.retry_exits().await;
        }
    }
    /// Has the follow-sells that wait looked at again, as a move of their book does. A sale
    /// whose order did not leave is to be made again at a set time, and its book need not
    /// move at that moment. One that still has to wait stays as it is.
    #[cfg(feature = "exchange")]
    pub(crate) async fn retry_exits(&self) {
        let Some(exchange) = self.engine.exchange.clone() else {
            return;
        };
        for market in self.engine.exit_markets() {
            if !exchange.try_drain_exits(self, &market).await {
                // As for the other work of this timer: a fault that stays must not keep it
                // and the ledger's fast lane busy without a pause.
                sleep(Duration::from_secs(1)).await;
            }
        }
    }
    async fn read_loop(&self) -> Result<()> {
        tokio::try_join!(
            self.sync_loop(),
            self.gas_loop(),
            self.chain_race_loop(),
            self.mark_loop(),
            self.positions_loop(),
            self.predict_loop(),
            self.poly_loop(),
            self.wait_expiry_loop(),
            self.ahead_loop()
        )?;
        Ok(())
    }
}
#[cfg(test)]
mod tests;
