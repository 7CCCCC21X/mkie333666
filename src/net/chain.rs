//! One confirmed cursor for USDT and backfill. Only new, contiguous WS fills are eligible to trade.
use super::{Network, backoff, http::ReadClients, socket};
use crate::{
    config::{EXCHANGES, USDT},
    db,
    engine::Observation,
    monitor::{Balances, Graph, Tracker},
    protocol::{FILLED, Log, TRANSFER, Transfer, scalar, topic_address},
    units::*,
};
use anyhow::{Context, Result, bail, ensure};
use futures_util::{StreamExt, TryStreamExt, stream};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    time::Duration,
};
use tokio::time::{MissedTickBehavior, interval, sleep};

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Head {
    pub height: u64,
    pub hash: String,
    pub time: i64,
}
fn height(n: u64) -> String {
    format!("0x{n:x}")
}
impl ReadClients {
    pub async fn check_chain(&self) -> Result<()> {
        ensure!(
            hex_height(&scalar(&self.rpc("eth_chainId", json!([])).await?)?)? == 56,
            "只允许 BNB Smart Chain 主网只读数据"
        );
        Ok(())
    }
    async fn tip(&self) -> Result<u64> {
        hex_height(&scalar(&self.rpc("eth_blockNumber", json!([])).await?)?)
    }
    pub(super) async fn header(&self, n: u64) -> Result<Head> {
        let r = self
            .rpc("eth_getBlockByNumber", json!([height(n), false]))
            .await?;
        let hash = scalar(&r["hash"])?.to_ascii_lowercase();
        ensure!(
            hex_height(&scalar(&r["number"])?)? == n && hex(&hash, 32),
            "区块头不一致"
        );
        let time = hex_height(&scalar(&r["timestamp"])?)?;
        ensure!(time < 100_000_000_000, "区块时间错误");
        Ok(Head {
            height: n,
            hash,
            time: time as i64 * 1000,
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
    async fn logs(&self, start: u64, end: u64, contract: Value, topics: Value) -> Result<Vec<Log>> {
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
    async fn range(&self, start: u64, end: u64, g: &Graph) -> Result<Vec<Log>> {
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
    pub async fn sync_once(&self, range: u64) -> Result<bool> {
        let watch = self.watch.clone();
        let (previous, g) = self
            .db
            .run(move |c| {
                ensure!(!db::flag(c, "reorg")?, "链重组待复核");
                Ok((db::get::<Head>(c, "head")?, Graph::load(c, &watch)?))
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
        let rows = if let Some(p) = &previous {
            self.range(p.height + 1, n, &g).await?
        } else {
            Vec::new()
        };
        let mut grouped: Vec<Vec<Transfer>> = vec![];
        let mut order_logs = vec![];
        let mut relay_senders = BTreeSet::new();
        let mut verified_ids = BTreeSet::new();
        for log in rows {
            if !log.address.eq_ignore_ascii_case(USDT) {
                verified_ids.insert((
                    log.id()?,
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
        let audit = g
            .last_snapshot
            .is_none_or(|last| n.saturating_sub(last) >= self.cfg.audit_blocks)
            || previous.is_none();
        let values = if audit {
            Some(self.http.balances(&g.addresses(&self.watch), n).await?)
        } else {
            None
        };
        let catchup = if n < confirmed && !grouped.is_empty() {
            Some(
                self.http
                    .balances(&g.accounts.keys().cloned().collect(), confirmed)
                    .await?,
            )
        } else {
            None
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
                        "SELECT id,block_hash FROM provisional WHERE block>? AND block<=?",
                    )?;
                    let observed = q.query_map([p.height as i64, n as i64], |r| {
                        Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
                    })?;
                    for row in observed {
                        if !verified_ids.contains(&row?) {
                            return Ok(None);
                        }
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
                for log in order_logs {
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
                    engine.ingest(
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
                    )?;
                }
                graph.save(c)?;
                db::put(c, "head", &end)?;
                Ok(Some(graph))
            })
            .await?;
        let Some(graph) = result else {
            self.reorg().await?;
            bail!("实时成交在确认后消失")
        };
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
                Err(_) => {
                    self.health("BSC RPC", false).await?;
                    size = (size / 2).max(1);
                    backoff(&mut failures).await;
                }
            }
        }
    }
}

impl Network {
    async fn realtime(&self, log: Log, observed: i64) -> Result<()> {
        let cache = self.cache.read().await;
        if !cache.targets.contains(&log.owner()?) {
            return Ok(());
        }
        let (token, _) = log.asset()?;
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
                .atomic(move |c| engine.unmapped(c, &log, observed))
                .await;
        };
        let b = cache.books.get(&m.id).cloned();
        let missing_history = m.start <= cache.first_snapshot;
        drop(cache);
        let engine = self.engine.clone();
        let can_trade = self.http.has_api();
        self.db
            .atomic(move |c| {
                let f = log.decode(&m)?;
                if missing_history {
                    db::lock(c, &m.id, "首次启动时市场已开，目标初始仓位不完整")?;
                }
                let checkpoint = db::get::<Head>(c, "head")?.context("尚无基线")?;
                if f.block <= checkpoint.height {
                    return Ok(());
                }
                let block_hash = log
                    .block_hash
                    .as_deref()
                    .context("缺少区块哈希")?
                    .to_ascii_lowercase();
                ensure!(hex(&block_hash, 32), "非法区块哈希");
                c.execute(
                    "INSERT OR IGNORE INTO provisional VALUES(?,?,?)",
                    rusqlite::params![f.id, f.block as i64, block_hash],
                )?;
                let rest_ready = db::get::<i64>(c, &format!("cursor:marketId:{}", m.id))?
                    .is_some_and(|t| now() - t <= engine.cfg.reconcile_ms);
                let verified = db::get::<i64>(c, &format!("verified:{}:{}", m.id, f.wallet))?
                    .is_some_and(|t| (0..=engine.cfg.reconcile_ms).contains(&(now() - t)));
                let unsafe_source = !verified
                    || !rest_ready
                    || !can_trade
                    || db::get::<bool>(c, "health:BSC RPC")? != Some(true)
                    || db::flag(c, "reorg")?;
                engine.ingest(
                    c,
                    Observation {
                        fill: &f,
                        market: &m,
                        book: b.as_ref(),
                        observed,
                        now: now(),
                        history: unsafe_source,
                    },
                    &log,
                )?;
                Ok(())
            })
            .await
    }
    /// A reconnect is an epoch boundary. Do not act until the confirmed scanner
    /// has reached the block at which subscriptions were established.
    pub(super) async fn chain_session(&self) -> Result<()> {
        let mut ws = socket::connect(self.http.bsc_ws.clone(), false).await?;
        socket::send(
            &mut ws,
            json!({"id":1,"method":"eth_chainId","params":[],"jsonrpc":"2.0"}),
        )
        .await?;
        let identity = socket::next(&mut ws).await?;
        ensure!(
            identity["id"] == 1 && hex_height(&scalar(&identity["result"])?)? == 56,
            "WSS 链 ID 不符"
        );
        let cache = self.cache.read().await;
        let targets = cache.targets.clone();
        let addresses = cache.addresses.clone();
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
        for seeds in addresses
            .iter()
            .map(|x| topic_address(x))
            .collect::<Vec<_>>()
            .chunks(64)
        {
            filters.push(json!({"address":USDT,"topics":[*TRANSFER,seeds]}));
            filters.push(json!({"address":USDT,"topics":[*TRANSFER,null,seeds]}));
        }
        let mut pending = BTreeSet::new();
        for (i, filter) in filters.into_iter().enumerate() {
            let sub = 2 + i as u64;
            pending.insert(sub);
            socket::send(
                &mut ws,
                json!({"id":sub,"method":"eth_subscribe","params":["logs",filter],"jsonrpc":"2.0"}),
            )
            .await?;
        }
        let mut subscriptions = BTreeSet::new();
        tokio::time::timeout(Duration::from_secs(12), async {
            while !pending.is_empty() {
                let v = socket::next(&mut ws).await?;
                if let Some(id) = v["id"].as_u64()
                    && pending.remove(&id)
                {
                    subscriptions.insert(scalar(&v["result"])?);
                }
            }
            Ok::<_, anyhow::Error>(())
        })
        .await??;
        let start = self.http.tip().await?;
        self.wake.notify_one();
        self.health("BSC WS", true).await?;
        let mut prev: Option<Head> = None;
        let mut refresh = interval(Duration::from_secs(10));
        refresh.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            let message = {
                let response = socket::next(&mut ws);
                tokio::pin!(response);
                loop {
                    tokio::select! {
                        _=refresh.tick()=>{
                            let cache=self.cache.read().await;
                            if cache.targets!=targets||cache.addresses!=addresses{return Ok(())}
                            continue
                        },
                        result=&mut response=>break result?
                    }
                }
            };
            let seen = now();
            if message["method"] != "eth_subscription"
                || !subscriptions.contains(message["params"]["subscription"].as_str().unwrap_or(""))
            {
                continue;
            }
            let mut log = serde_json::from_value::<Log>(message["params"]["result"].clone())?;
            if log.removed {
                self.reorg().await?;
                bail!("订阅发现已撤销日志")
            }
            if log.address.eq_ignore_ascii_case(USDT) {
                self.wake.notify_one();
                continue;
            }
            if self.cache.read().await.checkpoint < start {
                continue;
            }
            let (n, _) = log.order()?;
            if n <= start {
                continue;
            }
            if prev.as_ref().is_none_or(|b| b.height != n) {
                prev = Some(self.http.header(n).await?);
            }
            let head = prev.as_ref().unwrap();
            if !log
                .block_hash
                .as_ref()
                .is_some_and(|h| h.eq_ignore_ascii_case(&head.hash))
            {
                self.reorg().await?;
                bail!("WS 与 RPC 区块不一致")
            }
            log.block_timestamp = Some(height((head.time / 1000) as u64));
            if let Err(e) = self.realtime(log, seen).await {
                self.db
                    .atomic(|c| db::pause(c, "decode", "成交无法安全解析，等待核对"))
                    .await?;
                return Err(e);
            }
        }
    }
    pub async fn chain_loop(&self) -> Result<()> {
        let mut failures = 0;
        loop {
            let started = tokio::time::Instant::now();
            if self.chain_session().await.is_ok() {
                failures = 0;
                continue;
            }
            self.health("BSC WS", false).await?;
            if started.elapsed() > Duration::from_secs(30) {
                failures = 0
            }
            backoff(&mut failures).await
        }
    }
}
