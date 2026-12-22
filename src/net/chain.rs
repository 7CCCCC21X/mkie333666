//! One confirmed cursor for USDT and backfill. Only new, contiguous WS fills are eligible to trade.
use super::{
    Network, backoff,
    http::{ReadClients, host},
    socket,
};
use crate::{
    config::{EXCHANGES, PREDICT_EXCHANGE, USDT},
    db,
    engine::Observation,
    monitor::{Balances, Graph, Tracker},
    protocol::{
        FILLED, Log, ORDERS_MATCHED, Protocol, Side, TRANSFER, Transfer, scalar, topic_address,
    },
    units::*,
};
use anyhow::{Context, Result, bail, ensure};
use futures_util::{StreamExt, TryStreamExt, stream, stream::BoxStream};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    time::Duration,
};
use tokio::time::{MissedTickBehavior, interval, sleep, sleep_until};

const MAX_INBOX_BACKLOG: usize = 8192;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Head {
    pub height: u64,
    pub hash: String,
    pub time: i64,
}
fn height(n: u64) -> String {
    format!("0x{n:x}")
}
/// Waits between asks for an announced block the HTTPS node has not seen yet, 620 ms in all.
pub(super) const ANNOUNCED_RETRY_MS: [u64; 5] = [20, 40, 80, 160, 320];
/// A WebSocket session that has lasted this long was working: when it drops, the same
/// node is tried again first.
const SESSION_SETTLED: Duration = Duration::from_secs(30);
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
/// A fill that waits for the header of its block `n`: the block hash it names, when it
/// was read, and the subscription that pushes headers.
struct Wait<'a> {
    node: usize,
    n: u64,
    hash: Option<&'a str>,
    seen: i64,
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
    pub(super) async fn header(&self, n: u64) -> Result<Head> {
        self.header_opt(n)
            .await?
            .context("RPC eth_getBlockByNumber 返回空或不匹配的结果")
    }
    /// `None` while the node has not seen block `n` yet.
    async fn header_opt(&self, n: u64) -> Result<Option<Head>> {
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
    async fn balances(&self, addresses: &BTreeSet<String>, n: u64) -> Result<Balances> {
        stream::iter(addresses.iter().cloned().collect::<Vec<_>>())
            .map(|a| async move {
                let value = self.balance(&a, n).await?;
                Ok((a, value))
            })
            .buffer_unordered(6)
            .try_collect()
            .await
    }
    pub(super) async fn contract(&self, a: &str, n: u64) -> Result<bool> {
        let s = scalar(
            &self
                .rpc("eth_getCode", json!([address(a)?, height(n)]))
                .await?,
        )?;
        ensure!(
            s.starts_with("0x") && s[2..].bytes().all(|b| b.is_ascii_hexdigit()),
            "合约查询无效"
        );
        Ok(s != "0x")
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
    pub(super) async fn reorg(&self) -> Result<()> {
        self.db
            .atomic(|c| {
                db::put(c, "reorg", &true)?;
                db::put(c, "emergency", &true)?;
                db::pause(
                    c,
                    "chain-reorg",
                    "检测到链重组，已停止自动动作。请核对仓位并重建确认快照。",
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
            for log in self
                .http
                .logs(start, end, json!(EXCHANGES), json!([*FILLED, null, chunk]))
                .await?
            {
                ensure!(
                    EXCHANGES.contains(&log.address.to_ascii_lowercase().as_str())
                        && g.accounts.contains_key(&log.owner()?),
                    "节点返回无关成交"
                );
                found.insert(log.order()?, log);
            }
        }
        if has_predict {
            for log in self
                .http
                .logs(
                    start,
                    end,
                    json!(PREDICT_EXCHANGE),
                    json!([*ORDERS_MATCHED]),
                )
                .await?
            {
                ensure!(
                    log.address.eq_ignore_ascii_case(PREDICT_EXCHANGE),
                    "节点返回无关成交"
                );
                if log.removed {
                    self.reorg().await?;
                    bail!("日志与规范区块不符");
                }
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
                let mut rows = self
                    .http
                    .logs(start, end, json!(USDT), json!([*TRANSFER, chunk]))
                    .await?;
                if depth == 0 {
                    rows.extend(
                        self.http
                            .logs(start, end, json!(USDT), json!([*TRANSFER, null, chunk]))
                            .await?,
                    );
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
                headers.insert(*block, self.http.header(*block).await?);
            }
            let h = &headers[block];
            if log.removed
                || log
                    .block_hash
                    .as_ref()
                    .is_none_or(|hash| !hash.eq_ignore_ascii_case(&h.hash))
            {
                self.reorg().await?;
                bail!("日志与规范区块不符")
            }
            log.block_timestamp = Some(height((h.time / 1000) as u64));
        }
        Ok(found.into_values().collect())
    }
    /// Whether the confirmed chain holds the fill `id` in the block with that hash. Unlike
    /// [`Self::range`] this asks for every fill of the block, whoever made it.
    async fn still_on_chain(&self, id: &str, hash: &str, block: u64) -> Result<bool> {
        for (contract, event) in [
            (json!(EXCHANGES), FILLED.as_str()),
            (json!(PREDICT_EXCHANGE), ORDERS_MATCHED.as_str()),
        ] {
            let logs = self
                .http
                .logs(block, block, contract, json!([event]))
                .await?;
            if logs.iter().any(|log| {
                !log.removed
                    && log.id().is_ok_and(|found| found == id)
                    && log
                        .block_hash
                        .as_deref()
                        .is_some_and(|found| found.eq_ignore_ascii_case(hash))
            }) {
                return Ok(true);
            }
        }
        Ok(false)
    }
    pub async fn sync_once(&self, range: u64) -> Result<bool> {
        let watch = self.watch.clone();
        let (previous, g, has_provisional) = self
            .db
            .run(move |c| {
                ensure!(!db::flag(c, "reorg")?, "链重组待复核");
                let has_prov: bool =
                    c.query_row("SELECT EXISTS(SELECT 1 FROM provisional)", [], |r| r.get(0))?;
                Ok((
                    db::get::<Head>(c, "head")?,
                    Graph::load(c, &watch)?,
                    has_prov,
                ))
            })
            .await?;
        let confirmed = self
            .http
            .tip()
            .await?
            .checked_sub(self.cfg.blocks)
            .context("链高度不足")?;
        if let Some(p) = &previous {
            ensure!(p.height <= confirmed, "当前节点落后于账本");
            if self.http.header(p.height).await?.hash != p.hash {
                self.reorg().await?;
                bail!("检查点哈希变化")
            }
            if p.height == confirmed {
                self.cache.write().await.checkpoint = confirmed;
                return Ok(false);
            }
        }
        let n = previous
            .as_ref()
            .map_or(confirmed, |p| (p.height + range).min(confirmed));
        let end = self.http.header(n).await?;
        let has_predict = self.cache.read().await.has_predict() || has_provisional;
        let rows = if let Some(p) = &previous {
            self.range(p.height + 1, n, &g, has_predict).await?
        } else {
            Vec::new()
        };
        let mut grouped: Vec<Vec<Transfer>> = vec![];
        let mut order_logs = vec![];
        let mut confirmed_fills = vec![];
        let mut relay_senders = BTreeSet::new();
        let mut verified_ids = BTreeSet::new();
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
                verified_ids.insert((
                    id,
                    log.block_hash
                        .clone()
                        .unwrap_or_default()
                        .to_ascii_lowercase(),
                ));
                order_logs.push(log);
                continue;
            }
            let h = log.transfer()?;
            if !g.accounts.contains_key(&h.from)
                && h.amount >= self.cfg.dust
                && !g.public.contains(&h.from)
                && (g.candidates.contains_key(&h.from)
                    || self.watch.funding_and_relay.contains(&h.from)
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
            if self.http.contract(&a, n).await? {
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
        let audit = g
            .last_snapshot
            .is_none_or(|last| n.saturating_sub(last) >= self.cfg.audit_blocks)
            || previous.is_none();
        let values = if audit {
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
            Some(self.http.balances(&to_query, n).await?)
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
            Some(self.http.balances(&report, confirmed).await?)
        };
        if self.http.header(n).await?.hash != end.hash {
            self.reorg().await?;
            bail!("确认期间发生重组")
        }
        let settings = self.cfg.clone();
        let w = self.watch.clone();
        let engine = self.engine.clone();
        let markets = self.cache.read().await.markets.clone();
        let initial = previous.is_none();
        let time = end.time;
        let result = self
            .db
            .atomic(move |c| {
                ensure!(
                    db::get::<Head>(c, "head")? == previous,
                    "检查点已被其他事务更新"
                );
                let mut graph = Graph::load(c, &w)?;
                if let Some(ref p) = previous {
                    let mut q = c.prepare(
                        "SELECT id,block_hash,block FROM provisional WHERE block>? AND block<=?",
                    )?;
                    let observed = q.query_map([p.height as i64, n as i64], |r| {
                        Ok((
                            (r.get::<_, String>(0)?, r.get::<_, String>(1)?),
                            r.get::<_, i64>(2)?,
                        ))
                    })?;
                    let mut missing = Vec::new();
                    for row in observed {
                        let (fill, block) = row?;
                        if !verified_ids.contains(&fill) {
                            missing.push((fill.0, fill.1, block as u64));
                        }
                    }
                    if !missing.is_empty() {
                        return Ok(Err(missing));
                    }
                    c.execute("DELETE FROM provisional WHERE block<=?", [n as i64])?;
                } else {
                    db::put(c, "first_snapshot", &end.time)?;
                }
                graph.contracts.extend(contracts);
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
                Ok(Ok(graph))
            })
            .await?;
        let graph = match result {
            Ok(graph) => graph,
            Err(missing) => {
                // The range asks only for the wallets watched now. The fill of a wallet
                // deleted since the realtime feed acted on it is not in that answer, and
                // neither is one a node left out. Ask for each of them by its block.
                for (id, hash, block) in &missing {
                    if !self.still_on_chain(id, hash, *block).await? {
                        self.reorg().await?;
                        bail!("实时成交在确认后消失")
                    }
                }
                // They stand. Nothing of this range was stored, so it is read again.
                self.db
                    .atomic(move |c| {
                        for (id, hash, _) in &missing {
                            c.execute(
                                "DELETE FROM provisional WHERE id=? AND block_hash=?",
                                [id, hash],
                            )?;
                        }
                        db::audit(
                            c,
                            "provisional_confirmed_by_block",
                            json!({"fills": missing}),
                        )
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
        if initial {
            cache.first_snapshot = time;
        }
        cache.wallets(&self.watch, &graph);
        Ok(n < confirmed)
    }
    pub async fn sync_loop(&self) -> Result<()> {
        let mut size = self.cfg.max_block_range;
        let mut failures = 0;
        loop {
            match self.sync_once(size).await {
                Ok(behind) => {
                    self.health("BSC RPC", true).await?;
                    failures = 0;
                    size = (size + 1).min(self.cfg.max_block_range);
                    if behind {
                        continue;
                    }
                    tokio::select! {_=self.wake.notified()=>{},_=sleep(Duration::from_millis(self.cfg.poll_ms))=>{}}
                }
                Err(e) => {
                    self.health_of("BSC RPC", Err(format!("{e:#}"))).await?;
                    size = (size / 2).max(1);
                    backoff(&mut failures).await;
                }
            }
        }
    }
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
            let first_snapshot = cache.first_snapshot;
            drop(cache);
            let engine = self.engine.clone();
            let can_trade = self.http.has_api();
            return self
                .db
                .urgent(move |c| {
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
                    let recent =
                        |ms: i64| (-CLOCK_SKEW_MS..=engine.cfg.reconcile_ms).contains(&(t - ms));
                    let rpc_ok = db::get::<bool>(c, "health:BSC RPC")? == Some(true);
                    let reorged = db::flag(c, "reorg")?;
                    let mut timing =
                        c.prepare_cached("INSERT OR IGNORE INTO timings VALUES(?,?,?,?)")?;
                    for (mi, f, log, seen) in items {
                        let m = &predict_markets[mi];
                        if m.start <= first_snapshot {
                            db::lock(c, &m.id, "首次启动时市场已开，目标初始仓位不完整")?;
                        }
                        timing.execute(rusqlite::params![
                            &f.id,
                            seen.block_ms,
                            seen.header_ms,
                            flushed
                        ])?;
                        let rest_ready = db::get::<i64>(c, &format!("cursor:marketId:{}", m.id))?
                            .is_some_and(recent);
                        let verified =
                            db::get::<i64>(c, &format!("verified:{}:{}", m.id, f.wallet))?
                                .is_some_and(recent);
                        let mut why = vec![];
                        if !verified {
                            why.push("目标持仓待核验");
                        }
                        if !rest_ready {
                            why.push("REST对账过期");
                        }
                        if !can_trade {
                            why.push("断线重连追块中");
                        }
                        if !rpc_ok {
                            why.push("RPC节点异常");
                        }
                        if reorged {
                            why.push("链重组冻结");
                        }
                        let unsafe_source = !why.is_empty();
                        let history_why = unsafe_source.then(|| why.join("、"));
                        engine.ingest_with_note(
                            c,
                            Observation {
                                fill: &f,
                                market: m,
                                book: books.get(&m.id),
                                observed: seen.at,
                                now: t,
                                history: unsafe_source,
                            },
                            &log,
                            history_why.as_deref(),
                        )?;
                    }
                    Ok(())
                })
                .await;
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
        let missing_history = m.start <= cache.first_snapshot;
        drop(cache);
        let engine = self.engine.clone();
        let can_trade = self.http.has_api();
        // The decision goes before queued archive, scan and status writes.
        self.db
            .urgent(move |c| {
                if missing_history {
                    db::lock(c, &m.id, "首次启动时市场已开，目标初始仓位不完整")?;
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
                let recent =
                    |ms: i64| (-CLOCK_SKEW_MS..=engine.cfg.reconcile_ms).contains(&(t - ms));
                let rest_ready =
                    db::get::<i64>(c, &format!("cursor:marketId:{}", m.id))?.is_some_and(recent);
                let verified =
                    db::get::<i64>(c, &format!("verified:{}:{}", m.id, owner))?.is_some_and(recent);
                let mut why = vec![];
                if !verified {
                    why.push("目标持仓待核验");
                }
                if !rest_ready {
                    why.push("REST对账过期");
                }
                if !can_trade {
                    why.push("断线重连追块中");
                }
                if db::get::<bool>(c, "health:BSC RPC")? != Some(true) {
                    why.push("RPC节点异常");
                }
                if db::flag(c, "reorg")? {
                    why.push("链重组冻结");
                }
                let unsafe_source = !why.is_empty();
                let history_why = unsafe_source.then(|| why.join("、"));
                engine.ingest_burst_reason(
                    c,
                    &m,
                    b.as_ref(),
                    &rows,
                    t,
                    unsafe_source,
                    history_why.as_deref(),
                )?;
                Ok(())
            })
            .await
    }
    /// A reconnect is an epoch boundary. Do not act until the confirmed scanner
    /// has reached the block at which subscriptions were established.
    /// Errors of the WebSocket node itself are `WsFault`.
    pub(super) async fn chain_session(&self, node: usize) -> Result<()> {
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
        let cache = self.cache.read().await;
        let targets = cache.targets.clone();
        let addresses = cache.addresses.clone();
        let has_predict = cache.has_predict();
        drop(cache);
        let mut filters = vec![];
        for owners in targets
            .iter()
            .map(|x| topic_address(x))
            .collect::<Vec<_>>()
            .chunks(64)
        {
            filters.push(json!({"address":EXCHANGES,"topics":[*FILLED,null,owners]}));
        }
        if has_predict {
            filters.push(json!({"address":PREDICT_EXCHANGE,"topics":[*ORDERS_MATCHED]}));
        }
        for seeds in addresses
            .iter()
            .map(|x| topic_address(x))
            .collect::<Vec<_>>()
            .chunks(64)
        {
            filters.push(json!({"address":USDT,"topics":[*TRANSFER,seeds]}));
            filters.push(json!({"address":USDT,"topics":[*TRANSFER,null,seeds]}));
        }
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
        tokio::time::timeout(Duration::from_secs(12), async {
            while !pending.is_empty() {
                let v = socket::next(&mut ws).await?;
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
        let start = self.http.tip().await?;
        let reconnect = self.ws_hub.set_connected(node, start, targets.clone());
        struct SessionGuard<'a> {
            hub: &'a super::WsHub,
            node: usize,
        }
        impl Drop for SessionGuard<'_> {
            fn drop(&mut self) {
                self.hub.clear_connected(self.node);
            }
        }
        let _guard = SessionGuard {
            hub: &self.ws_hub,
            node,
        };
        self.wake.notify_one();
        self.health("BSC WS", true).await?;
        self.sync_ws_degraded().await;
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
        let mut refresh = interval(Duration::from_secs(10));
        refresh.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            let (message, seen) = match inbox.backlog.pop_front() {
                Some(read) => read,
                None if inbox.lost.is_some() => {
                    let e = inbox
                        .lost
                        .take()
                        .unwrap_or_else(|| anyhow::anyhow!("WebSocket 连接断开"));
                    return Err(self.leave(&mut burst, ws_fault(e)).await);
                }
                None => loop {
                    tokio::select! {
                        _=reconnect.notified()=>{
                            let e = ws_fault(anyhow::anyhow!("WS 订阅静默漏推成交，已强制重连"));
                            return Err(self.leave(&mut burst, e).await);
                        },
                        _=sleep_until(deadline),if !burst.is_empty()=>{
                            self.flush_burst(&mut burst).await?;
                        },
                        _=refresh.tick()=>{
                            let cache=self.cache.read().await;
                            if cache.targets!=targets
                                || cache.addresses!=addresses
                                || cache.has_predict()!=has_predict
                            {
                                drop(cache);
                                self.flush_burst(&mut burst).await?;
                                return Ok(())
                            }
                            continue
                        },
                        next=inbox.messages.next()=>match read(next) {
                            Ok(message)=>break (message, now()),
                            Err(e)=>return Err(self.leave(&mut burst,ws_fault(e)).await),
                        }
                    }
                },
            };
            if message["method"] != "eth_subscription" {
                continue;
            }
            let subscription = message["params"]["subscription"].as_str().unwrap_or("");
            if subscription == heads_sub {
                match pushed(&message, seen) {
                    Ok(block) => {
                        self.ws_hub.note_head(node, block.head.height);
                        self.ws_hub.keep_head(block.clone());
                        heads.keep(block);
                    }
                    Err(e) => return Err(self.leave(&mut burst, e).await),
                }
                continue;
            }
            if !subscriptions.contains(subscription) {
                continue;
            }
            // PublicNode pushes an empty result when it drops a subscription. Reconnect.
            let Ok(mut log) = serde_json::from_value::<Log>(message["params"]["result"].clone())
            else {
                let e = ws_fault(anyhow::anyhow!("订阅推送的日志无效"));
                return Err(self.leave(&mut burst, e).await);
            };
            if log.removed {
                // USDT transfers are never acted on at 0-conf; wake confirmed scanner instead of locking down.
                if log.address.eq_ignore_ascii_case(USDT) {
                    self.wake.notify_one();
                    continue;
                }
                let removed_id = log.id().ok();
                let mut dropped_from_burst = false;
                if let Some(ref id) = removed_id {
                    let before = burst.len();
                    burst.retain(|(b, _)| b.id().ok().as_deref() != Some(id.as_str()));
                    dropped_from_burst = burst.len() != before;
                }
                // Always check `provisional` even if this socket still held the log in `burst`:
                // a peer WS node may have already flushed it into SQLite.
                let in_provisional = if let Some(id) = removed_id {
                    self.db
                        .run(move |c| {
                            Ok(
                                c.query_row("SELECT 1 FROM provisional WHERE id=?", [&id], |r| {
                                    r.get::<_, i64>(0)
                                })
                                .is_ok(),
                            )
                        })
                        .await
                        .unwrap_or(true)
                } else {
                    true
                };
                if dropped_from_burst && !in_provisional {
                    self.wake.notify_one();
                    continue;
                }
                // Only escalate to full reorg lockdown if this log affected a tracked target on a tracked market
                // or was already committed into `provisional`. Use `*_any` helpers because `log.removed` is true.
                let relevant = {
                    let cache = self.cache.read().await;
                    if log.is_orders_matched_any() {
                        log.raw_orders_matched_any().map_or(true, |raw| {
                            raw.iter().any(|r| {
                                cache.targets.contains(&r.1) && cache.tokens.contains_key(&r.2)
                            })
                        })
                    } else {
                        log.owner().map_or(true, |o| cache.targets.contains(&o))
                            && log
                                .asset_any()
                                .map_or(true, |(tok, _)| cache.tokens.contains_key(&tok))
                    }
                };
                if relevant || in_provisional {
                    self.reorg().await?;
                    bail!("订阅发现已撤销日志")
                }
                continue;
            }
            if log.address.eq_ignore_ascii_case(USDT) {
                self.wake.notify_one();
                continue;
            }
            if let Ok(id) = log.id() {
                self.ws_hub.mark_node_seen(node, &id);
            }
            if self.cache.read().await.checkpoint < start {
                continue;
            }
            let (n, _) = match log.order() {
                Ok(order) => order,
                Err(e) => return Err(self.leave(&mut burst, e).await),
            };
            if n <= start {
                continue;
            }
            // Only a fill of a traded market needs its block header now. Others are
            // archived from confirmed blocks and must not hold up the next fill.
            let untraded = {
                let cache = self.cache.read().await;
                if log.is_orders_matched() {
                    log.raw_orders_matched().is_ok_and(|raw| {
                        !raw.iter().any(|r| {
                            cache.targets.contains(&r.1) && cache.tokens.contains_key(&r.2)
                        })
                    })
                } else {
                    log.owner().is_ok_and(|o| !cache.targets.contains(&o))
                        || log
                            .asset()
                            .is_ok_and(|(token, _)| !cache.tokens.contains_key(&token))
                }
            };
            if untraded {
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
            // BUG 06: Immediately notify `Engine` BEFORE `sell_batch_ms` aggregation or header
            // await so no queued `PendingWait` BUY for this wallet/dir can fill during the batch delay.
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
                                .notify_target_sell_seen(m_id, &maker, *dir, seen);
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
                        .notify_target_sell_seen(m_id, &owner, *dir, seen);
                }
            }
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
                                seen,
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
            // Only a header from HTTPS can name another block.
            if hash.as_deref() != Some(block.head.hash.as_str()) {
                self.reorg().await?;
                bail!("WS 与 RPC 区块不一致")
            }
            log.block_timestamp = Some(height((block.head.time / 1000) as u64));
            self.ws_hub.keep_head(block.clone());
            heads.keep(block.clone());
            // Set again for every fill: a further fill of a buy sweep restarts its quiet gap.
            let opened = burst.first().map_or(seen, |(_, first)| first.at);
            let quiet = buy_burst.then(|| self.cfg.buy_quiet());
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
        let left = (wait.seen + budget - now()).max(0) as u64;
        let give_up = tokio::time::Instant::now() + Duration::from_millis(left);
        // Unconditional absolute ceiling so a stalled HTTPS RPC node can never block WS
        // ingestion past signal expiry (R16/NET-04).
        let hard_limit = self.cfg.expiry.clamp(budget, 5_000);
        let hard_left = (wait.seen + hard_limit - now()).max(0) as u64;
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
