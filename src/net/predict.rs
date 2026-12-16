//! Predict's public read API. Unknown/missing wire fields never imply permission to trade.
use super::{Network, backoff, socket};
use crate::{
    config::Config,
    db, matches,
    monitor::Graph,
    orders,
    protocol::{Book, Direction, Market, keccak, mark, scalar, timestamp},
    units::*,
};
use anyhow::{Context, Result, bail, ensure};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    time::Duration,
};
use tokio::time::{MissedTickBehavior, interval, sleep};

/// How long book snapshots wait to share one commit. Only `compare` reads them.
const ARCHIVE_MS: u64 = 100;
/// Queued snapshots beyond this make the feed wait for the writer.
pub(super) const ARCHIVE_BACKLOG: usize = 4096;

fn field<'a>(v: &'a Value, names: &[&str]) -> Result<&'a Value> {
    names
        .iter()
        .find_map(|k| v.get(k).filter(|x| !x.is_null()))
        .context("缺少必要接口字段")
}
fn outcome_map(v: &Value) -> Result<BTreeMap<String, Direction>> {
    let rows = v["outcomes"].as_array().context("缺少市场结果")?;
    ensure!(rows.len() == 2, "要求二元市场");
    let mut out = BTreeMap::new();
    for row in rows {
        let dir = match scalar(&row["name"])?.to_ascii_uppercase().as_str() {
            "UP" => Direction::U,
            "DOWN" => Direction::D,
            _ => bail!("非精确涨跌市场"),
        };
        if let Some(index) = row.get("indexSet") {
            ensure!(
                scalar(index)? == if dir == Direction::U { "1" } else { "2" },
                "YES 与涨方向不一致"
            );
        }
        out.insert(scalar(&row["onChainId"])?, dir);
    }
    ensure!(out.len() == 2, "重复 token ID");
    Ok(out)
}
fn is_open(v: &Value) -> bool {
    let status = v["status"].as_str().unwrap_or("");
    let trading = v["tradingStatus"].as_str().unwrap_or(status);
    matches!(status, "OPEN" | "REGISTERED" | "UNPAUSED")
        && trading == "OPEN"
        && v["isPaused"] != true
        && v["isVisible"] != false
}
fn symbol_matches(symbol: &str, asset: &str) -> bool {
    ["USDT", "_USD", "/USD", "/USDT"]
        .iter()
        .any(|suffix| symbol.strip_suffix(suffix) == Some(asset))
}
fn parameters(info: &Value, mut market: Market, ttl: i64) -> Result<Market> {
    if let Some(variant) = info.get("marketVariant") {
        ensure!(variant == "CRYPTO_UP_DOWN", "市场类型冲突");
    }
    if let Some(symbol) = info["variantData"].get("priceFeedSymbol") {
        ensure!(
            symbol_matches(&scalar(symbol)?, &market.asset),
            "行情标的不符"
        );
    }
    ensure!(
        scalar(&info["id"])? == market.id && outcome_map(info)? == market.tokens,
        "市场或结果映射冲突"
    );
    ensure!(
        info["isNegRisk"] == market.is_neg_risk
            && info["isYieldBearing"] == market.is_yield_bearing,
        "市场合约标志冲突"
    );
    if let Some(asset) = info.get("asset") {
        ensure!(asset.as_str() == Some(market.asset.as_str()), "标的不符")
    }
    if let Ok(t) = field(info, &["startTime", "startDate", "startsAt"]) {
        ensure!(timestamp(t)? == market.start, "市场开始时间不符")
    }
    if let Ok(t) = field(info, &["endTime", "endDate", "endsAt"]) {
        ensure!(timestamp(t)? == market.end, "市场截止时间不符")
    }
    market.precision = scalar(&info["decimalPrecision"])?.parse()?;
    market.fee_rate_bps = scalar(&info["feeRateBps"])?.parse()?;
    market.fee_exponent = scalar(&info["feeExponent"])?.parse()?;
    if let Ok(n) = field(info, &["minOrderSize", "minQuantity"]) {
        market.min_qty = scalar(n)?.parse()?;
    }
    if let Ok(n) = field(info, &["minOrderValue", "minOrderAmount"]) {
        market.min_value = scalar(n)?.parse()?;
    }
    market.valid_until = if is_open(info) { ttl } else { 0 };
    market.validate()?;
    Ok(market)
}
/// No substring guessing from titles. Manual mappings are required when fields are absent.
pub fn discover(info: &Value, cfg: &Config, t: i64) -> Result<Market> {
    let named = info["asset"] == cfg.asset;
    let crypto = info["marketVariant"] == "CRYPTO_UP_DOWN"
        && info["variantData"]["priceFeedSymbol"]
            .as_str()
            .is_some_and(|s| symbol_matches(s, &cfg.asset));
    ensure!(named || crypto, "标的不符");
    let start = timestamp(field(info, &["startTime", "startDate", "startsAt"])?)?;
    let end = timestamp(field(info, &["endTime", "endDate", "endsAt"])?)?;
    ensure!(
        end.checked_sub(start) == Some(cfg.seconds * 1000)
            && end > t
            && start <= t + cfg.seconds * 1000,
        "不是当前或下一期"
    );
    let is_neg_risk = info["isNegRisk"].as_bool().context("缺少风险类型")?;
    let is_yield_bearing = info["isYieldBearing"].as_bool().context("缺少收益类型")?;
    let exchange = crate::config::EXCHANGES[is_yield_bearing as usize * 2 + is_neg_risk as usize];
    let tokens = outcome_map(info)?;
    let market = Market {
        id: scalar(&info["id"])?,
        asset: cfg.asset.clone(),
        seconds: cfg.seconds,
        start,
        end,
        tokens,
        exchange: exchange.into(),
        precision: 0,
        fee_rate_bps: 0,
        fee_exponent: 0,
        min_qty: scalar(field(info, &["minOrderSize", "minQuantity"])?)?.parse()?,
        min_value: scalar(field(info, &["minOrderValue", "minOrderAmount"])?)?.parse()?,
        is_neg_risk,
        is_yield_bearing,
        valid_until: 0,
    };
    parameters(info, market, 0)
}
/// Category times and feed symbols supplement market metadata; disagreement is never ignored.
pub(super) fn category_markets(category: &Value, cfg: &Config, t: i64) -> Result<Vec<Market>> {
    ensure!(
        category["marketVariant"] == "CRYPTO_UP_DOWN" && category["isVisible"] != false,
        "非公开涨跌分类"
    );
    let symbol = scalar(&category["variantData"]["priceFeedSymbol"])?;
    ensure!(symbol_matches(&symbol, &cfg.asset), "分类标的错误");
    let mut markets = vec![];
    for row in category["markets"].as_array().context("分类缺少市场")? {
        let mut info = row.clone();
        ensure!(info.is_object(), "市场结构错误");
        for name in ["startsAt", "endsAt", "marketVariant", "variantData"] {
            if info[name].is_null() {
                info[name] = category[name].clone();
            }
        }
        for (k, names) in [
            ("startsAt", ["startTime", "startDate", "startsAt"]),
            ("endsAt", ["endTime", "endDate", "endsAt"]),
        ] {
            ensure!(
                timestamp(&category[k])? == timestamp(field(&info, &names)?)?,
                "分类与场次时间冲突"
            );
        }
        ensure!(
            info["variantData"]["priceFeedSymbol"] == symbol,
            "分类与市场预言机不符"
        );
        if let Ok(m) = discover(&info, cfg, t) {
            markets.push(m);
        }
    }
    Ok(markets)
}
fn cursor(page: &Value) -> Result<Option<String>> {
    let Some(v) = page.get("cursor").or_else(|| page.get("nextCursor")) else {
        return Ok(None);
    };
    if v.is_null() || v == "" {
        return Ok(None);
    }
    let s = scalar(v)?;
    ensure!(s.len() <= 4096, "游标太长");
    Ok(Some(s))
}
impl Network {
    async fn auto_markets(&self, t: i64) -> Result<()> {
        // Most current markets are reachable with the variant filter. Include upcoming categories.
        let direct = self.discovery_pages("markets", t).await;
        let complete = {
            let cache = self.cache.read().await;
            let active = cache.markets.values().any(|m| m.start <= t && m.end > t);
            let next = cache
                .markets
                .values()
                .any(|m| m.start > t && m.start <= t + self.cfg.seconds * 1000);
            active && next
        };
        if complete {
            return direct;
        }
        let categories = self.discovery_pages("categories", t).await;
        if direct.is_err() {
            return categories;
        }
        Ok(())
    }
    async fn discovery_pages(&self, path: &str, t: i64) -> Result<()> {
        let mut query = vec![
            ("first", "100".to_string()),
            ("marketVariant", "CRYPTO_UP_DOWN".to_owned()),
        ];
        let mut seen = BTreeSet::new();
        for _ in 0..3 {
            let page = self
                .http
                .get(path, &query)
                .await?
                .context("市场列表不可用")?;
            for info in page["data"].as_array().context("市场列表响应格式错误")? {
                let ms = if path == "categories" {
                    category_markets(info, &self.cfg, t).unwrap_or_default()
                } else {
                    discover(info, &self.cfg, t).into_iter().collect()
                };
                for m in ms {
                    let mut cache = self.cache.write().await;
                    if let Some(prev) = cache.markets.get(&m.id) {
                        ensure!(
                            prev.exchange == m.exchange
                                && prev.tokens == m.tokens
                                && prev.start == m.start
                                && prev.end == m.end,
                            "市场发现映射冲突"
                        );
                    } else {
                        cache.install(m)?;
                    }
                }
            }
            let Some(next) = cursor(&page)? else { break };
            ensure!(seen.insert(next.clone()), "重复市场游标");
            query.truncate(2);
            query.push(("after", next));
        }
        Ok(())
    }
    pub(super) async fn snapshot_book(&self, id: &str, b: Book) -> Result<()> {
        let observed = now();
        ensure!(b.time <= observed + 1000, "未来盘口");
        if self.cache.write().await.book(id, b.clone()) {
            // Books are the busiest feed. One commit per update made the socket wait for
            // the disk and queued fill decisions behind each sync on the one writer thread.
            let row = (id.to_owned(), b.time, observed, serde_json::to_string(&b)?);
            if self.archive.push(row) >= ARCHIVE_BACKLOG {
                // The writer is far behind. Wait for it rather than hold rows without bound.
                self.flush_books().await?;
            } else {
                self.archive.ready.notify_one();
            }
        }
        Ok(())
    }
    /// Commits every queued book snapshot in one transaction. The writer thread takes
    /// the queue when the job runs, so rows reach the table in the order observed.
    pub async fn flush_books(&self) -> Result<()> {
        let archive = self.archive.clone();
        self.db
            .run(move |c| {
                let rows = archive.take();
                if rows.is_empty() {
                    return Ok(());
                }
                db::write(c, |c| {
                    let mut insert =
                        c.prepare_cached("INSERT OR IGNORE INTO books VALUES(?,?,?,?)")?;
                    for (market, time, observed, snapshot) in &rows {
                        insert.execute(rusqlite::params![market, time, observed, snapshot])?;
                    }
                    Ok(())
                })
            })
            .await
    }
    pub(super) async fn archive_loop(&self) -> Result<()> {
        loop {
            self.archive.ready.notified().await;
            // Let the updates of the next moment join the same commit.
            sleep(Duration::from_millis(ARCHIVE_MS)).await;
            self.flush_books().await?;
        }
    }
    pub(super) async fn refresh_one(&self, m: Market) -> Result<()> {
        let id = m.id.clone();
        let data = self
            .http
            .get(&format!("markets/{id}"), &[])
            .await?
            .context("市场未找到")?;
        let info = &data["data"];
        let refreshed = parameters(info, m, now() + (self.cfg.rest_ms * 2 + 1000) as i64)?;
        if matches!(info["status"].as_str(), Some("RESOLVED" | "SETTLED")) && now() >= refreshed.end
        {
            let winners = info["outcomes"]
                .as_array()
                .context("结果缺失")?
                .iter()
                .filter(|r| r["status"] == "WON")
                .collect::<Vec<_>>();
            if winners.len() == 1 {
                let winner = matches::direction(&refreshed, winners[0])?;
                let cfg = self.cfg.clone();
                let market = refreshed.clone();
                self.db
                    .atomic(move |c| orders::settle(c, &cfg, &market, winner, now()))
                    .await?;
            }
        }
        let needs_book = self
            .cache
            .read()
            .await
            .books
            .get(&id)
            .is_none_or(|b| now() - b.time > self.cfg.book_age);
        let active = refreshed.valid_until > 0;
        let saved = refreshed.clone();
        self.cache.write().await.install(refreshed)?;
        let stamp = now();
        self.db
            .atomic(move |c| {
                db::put(c, &format!("market_meta:{}", saved.id), &saved)?;
                crate::study::save_terms(c, &saved, stamp)
            })
            .await?;
        if needs_book && active {
            let page = self
                .http
                .get(&format!("markets/{id}/orderbook"), &[])
                .await?
                .context("盘口缺失")?;
            if let Some(n) = page["data"].get("marketId") {
                ensure!(scalar(n)? == id, "盘口市场不匹配");
            }
            self.snapshot_book(&id, Book::parse(&page["data"])?).await?;
        }
        Ok(())
    }
    async fn invalidate(&self, id: &str) -> Result<()> {
        let saved = {
            let mut cache = self.cache.write().await;
            let Some(m) = cache.markets.get_mut(id) else {
                return Ok(());
            };
            m.valid_until = 0;
            m.clone()
        };
        let stamp = now();
        self.db
            .run(move |c| crate::study::save_terms(c, &saved, stamp))
            .await
    }
    pub(super) async fn relevant(&self, t: i64) -> Vec<Market> {
        let mut markets = self
            .cache
            .read()
            .await
            .markets
            .values()
            .filter(|m| m.start <= t + self.cfg.seconds * 1000 && m.end > t - self.cfg.overlap_ms)
            .cloned()
            .collect::<Vec<_>>();
        markets.sort_by_key(|m| (m.end <= t, m.start));
        markets
    }
    pub async fn market_loop(&self) -> Result<()> {
        let mut last_refresh = 0;
        loop {
            let t = now();
            if self.cfg.auto_markets && t - last_refresh >= self.cfg.refresh_ms as i64 {
                let ok = self.auto_markets(t).await.is_ok();
                self.health("市场发现", ok).await?;
                last_refresh = t;
            }
            let mut ms = self.relevant(t).await;
            let mut ok = !ms.is_empty();
            // Keep querying expired paper exposure until the venue gives an unambiguous result.
            let cfg = self.cfg.clone();
            let open = self
                .db
                .run(move |c| Ok(orders::Portfolio::load(c, &cfg, t)?.positions))
                .await?;
            {
                let mut cache = self.cache.write().await;
                cache.markets.retain(|id, m| {
                    m.end > t - self.cfg.overlap_ms || open.get(id).is_some_and(|p| p.qty > ZERO)
                });
                let keys = cache.markets.keys().cloned().collect::<BTreeSet<_>>();
                cache.tokens.retain(|_, id| keys.contains(id));
                cache.books.retain(|id, _| keys.contains(id));
                ms.extend(
                    cache
                        .markets
                        .values()
                        .filter(|m| m.end <= t - self.cfg.overlap_ms)
                        .cloned(),
                );
            }
            for m in ms {
                if self.refresh_one(m.clone()).await.is_err() {
                    ok = false;
                    self.invalidate(&m.id).await?;
                }
            }
            self.health("市场参数", ok).await?;
            sleep(Duration::from_millis(self.cfg.rest_ms)).await;
        }
    }
    pub(super) async fn book_session(&self, ids: &BTreeSet<String>) -> Result<()> {
        let mut ws = socket::connect(self.http.predict_ws.clone(), true).await?;
        let topics = ids
            .iter()
            .map(|id| format!("predictOrderbook/{id}"))
            .collect::<Vec<_>>();
        socket::send(
            &mut ws,
            json!({"method":"subscribe","requestId":1,"params":topics}),
        )
        .await?;
        let mut refresh = interval(Duration::from_secs(5));
        refresh.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let mut ready = false;
        loop {
            let msg = {
                let response = socket::next(&mut ws);
                tokio::pin!(response);
                loop {
                    tokio::select! {
                        _=refresh.tick()=>{
                            if &self.topics().await!=ids{return Ok(())}
                        }
                        v=&mut response=>break v?
                    }
                }
            };
            let Some(topic) = msg["topic"].as_str() else {
                continue;
            };
            let Some(id) = topic
                .strip_prefix("predictOrderbook/")
                .filter(|id| ids.contains(*id))
            else {
                continue;
            };
            let data = &msg["data"];
            if let Some(mid) = data.get("marketId") {
                ensure!(scalar(mid)? == id, "订阅市场不符");
            }
            self.snapshot_book(id, Book::parse(data)?).await?;
            if !ready {
                ready = true;
                self.health("Predict WS", true).await?;
            }
        }
    }
    async fn topics(&self) -> BTreeSet<String> {
        let t = now();
        self.relevant(t)
            .await
            .into_iter()
            .filter(|m| m.end > t)
            .map(|m| m.id)
            .collect()
    }
    pub async fn book_loop(&self) -> Result<()> {
        let mut failures = 0;
        loop {
            let ids = self.topics().await;
            if ids.is_empty() {
                sleep(Duration::from_secs(2)).await;
                continue;
            }
            let start = now();
            let result = self.book_session(&ids).await;
            self.cache.write().await.books.clear();
            if result.is_err() {
                self.health("Predict WS", false).await?;
                if now() - start > 30000 {
                    failures = 0
                }
                backoff(&mut failures).await;
            } else {
                failures = 0;
            }
        }
    }
}

impl Network {
    async fn check_candidate(
        &self,
        a: String,
        entry: &crate::monitor::Candidate,
        block: u64,
    ) -> Result<()> {
        let data = self.http.get(&format!("account/{a}"), &[]).await?;
        let profile = data.as_ref().and_then(|d| d.get("data"));
        // An EOA signer is not evidence for the address of its Predict smart wallet.
        let confirmed = profile.is_some_and(|v| {
            [
                "predictAccount",
                "smartWalletAddress",
                "walletAddress",
                "address",
            ]
            .iter()
            .find_map(|k| v.get(*k).and_then(Value::as_str))
            .is_some_and(|id| id.eq_ignore_ascii_case(&a))
        });
        let name = profile
            .and_then(|v| v["username"].as_str().or(v["name"].as_str()))
            .unwrap_or_default()
            .to_owned();
        let mut contract = false;
        let mut balance = None;
        if confirmed {
            balance = Some(self.http.balance(&a, block).await?);
        } else {
            contract = self.http.contract(&a, block).await?;
        }
        let watch = self.watch.clone();
        let cfg = self.cfg.clone();
        let evidence = entry.path.last().map(crate::protocol::Transfer::id);
        let graph = self
            .db
            .atomic(move |c| {
                let mut g = Graph::load(c, &watch)?;
                if g.candidates
                    .get(&a)
                    .and_then(|v| v.path.last())
                    .map(crate::protocol::Transfer::id)
                    != evidence
                    || db::flag(c, "reorg")?
                {
                    return Ok(g);
                }
                if !confirmed {
                    if contract {
                        g.contracts.insert(a.clone());
                    }
                    g.retry(&a, now());
                } else {
                    let current = db::get::<super::chain::Head>(c, "head")?.context("缺少快照")?;
                    if current.height != block {
                        balance = g.balances.get(&a).copied();
                        if balance.is_none() {
                            return Ok(g);
                        }
                    }
                    g.confirm(c, &cfg, &a, &name, balance, now())?;
                }
                g.save(c)?;
                Ok(g)
            })
            .await?;
        self.cache.write().await.wallets(&self.watch, &graph);
        Ok(())
    }
    pub async fn review_once(&self) -> Result<()> {
        let w = self.watch.clone();
        let (g, head) = self
            .db
            .run(move |c| {
                Ok((
                    Graph::load(c, &w)?,
                    db::get::<super::chain::Head>(c, "head")?,
                ))
            })
            .await?;
        let Some(head) = head else { return Ok(()) };
        for a in g.waiting(now(), 5) {
            self.check_candidate(a.clone(), &g.candidates[&a], head.height)
                .await?;
        }
        Ok(())
    }
    pub async fn review_loop(&self) -> Result<()> {
        loop {
            let ok = self.review_once().await.is_ok();
            self.health("账号复核", ok).await?;
            sleep(Duration::from_millis(self.cfg.review_ms)).await
        }
    }
    /// Cursor first, timestamps only bound the overlap. The checkpoint advances
    /// only after a full successful scan. Exact-boundary records are replayed.
    pub async fn scan(&self, market: Option<&Market>, signer: Option<&str>) -> Result<()> {
        let (field_name, id) = match (market, signer) {
            (Some(m), None) => ("marketId", m.id.clone()),
            (None, Some(a)) => ("signerAddress", address(a)?),
            _ => bail!("成交查询需要唯一筛选条件"),
        };
        let started = now();
        let target_set = self.cache.read().await.targets.clone();
        let key = format!("cursor:{field_name}:{id}");
        let lookup = key.clone();
        let from = self
            .db
            .run(move |c| db::get::<i64>(c, &lookup))
            .await?
            .unwrap_or_else(|| market.map_or(started, |m| m.start))
            - self.cfg.overlap_ms;
        let mut seen = BTreeSet::new();
        let mut query = vec![(field_name, id.clone()), ("first", "100".to_string())];
        loop {
            let page = self
                .http
                .get("orders/matches", &query)
                .await?
                .context("成交接口不可用")?;
            let rows = page["data"].as_array().context("成交分页格式错误")?;
            let mut all_old = !rows.is_empty();
            for row in rows {
                let t = field(row, &["executedAt", "createdAt", "timestamp"])
                    .and_then(timestamp)
                    .ok();
                if t.is_none_or(|ms| ms >= from) {
                    all_old = false
                }
                // Rows arriving after the previous scan can have the same timestamp or a slightly older one.
                if t.is_some_and(|ms| ms < from) {
                    continue;
                }
                let payload = row.clone();
                let cfg = self.cfg.clone();
                let stamp = now();
                if let Some(m) = market {
                    if let Some(mid) = payload.get("marketId") {
                        ensure!(scalar(mid)? == m.id, "成交市场字段冲突");
                    }
                    let m = m.clone();
                    let targets = target_set.clone();
                    let parsed = self
                        .db
                        .atomic(move |c| {
                            if matches::record(
                                c,
                                &m,
                                &payload,
                                &targets,
                                cfg.rest_amount_unit,
                                stamp,
                                cfg.reconcile_ms,
                            )
                            .is_err()
                            {
                                db::lock(c, &m.id, "REST 成交腿映射不明确")?;
                                db::raw(
                                    c,
                                    "unverified",
                                    &keccak(payload.to_string()),
                                    stamp,
                                    &payload,
                                )?;
                                return Ok(false);
                            }
                            Ok(true)
                        })
                        .await?;
                    ensure!(parsed, "成交腿字段不可验证");
                } else {
                    let a = id.clone();
                    self.db
                        .run(move |c| {
                            let matched = std::iter::once(&payload["taker"])
                                .chain(payload["makers"].as_array().into_iter().flatten())
                                .any(|x| {
                                    x["signer"]
                                        .as_str()
                                        .is_some_and(|s| s.eq_ignore_ascii_case(&a))
                                });
                            if matched {
                                let key = keccak(format!("{a}:{payload}"));
                                db::raw(c, "signer", &key, stamp, &payload)?;
                            }
                            Ok(())
                        })
                        .await?;
                }
            }
            if all_old {
                break;
            }
            let Some(next) = cursor(&page)? else { break };
            ensure!(
                seen.insert(next.clone()) && seen.len() < 500,
                "成交分页不收敛"
            );
            query.truncate(2);
            query.push(("after", next));
        }
        self.db.run(move |c| db::put(c, &key, &started)).await
    }
    pub async fn matches_loop(&self) -> Result<()> {
        loop {
            let t = now();
            let mut ok = true;
            for m in self.relevant(t).await.iter().filter(|m| m.start <= t) {
                if self.scan(Some(m), None).await.is_err() {
                    ok = false;
                    self.invalidate(&m.id).await?;
                }
            }
            self.health("成交对账", ok).await?;
            self.db
                .atomic(move |c| matches::check_due(c, now()))
                .await?;
            sleep(Duration::from_millis(self.cfg.rest_ms)).await
        }
    }
    pub async fn signer_loop(&self) -> Result<()> {
        let mut index = 0usize;
        loop {
            let targets = self.cache.read().await.targets.clone();
            if !targets.is_empty() {
                let address = targets.iter().nth(index % targets.len()).unwrap();
                let ok = self.scan(None, Some(address)).await.is_ok();
                self.health("按地址补账", ok).await?;
                index = index.wrapping_add(1);
            }
            sleep(Duration::from_millis(self.cfg.review_ms)).await
        }
    }
    pub async fn mark_once(&self) -> Result<()> {
        let cache = self.cache.read().await;
        let books = cache.books.clone();
        let markets = cache.markets.clone();
        drop(cache);
        let w = self.watch.clone();
        let max_age = self.cfg.book_age;
        self.db.run(move |c| {
            let g=Graph::load(c,&w)?;
            let mut summary=vec![];
            let time=now();
            let mut mapped=vec![];
            for (id,m) in &markets{
                if m.start>time {continue}
                let snapshot=db::get::<super::positions::Holdings>(c,&format!("holdings:{id}"))?;
                let winner=db::get::<Direction>(c,&format!("winner:{id}"))?;
                mapped.push((id,snapshot,winner));
            }
            for a in g.addresses(&w){
                let mut value=ZERO;
                let mut known=!mapped.is_empty()&&g.accounts.contains_key(&a);
                let mut details=vec![];
                if known{
                    for (id,snapshot,winner) in &mapped{
                        let Some(h)=snapshot.as_ref()else{known=false;continue};
                        let Some([up,down])=h.entries.get(&a)else{known=false;continue};
                        let book=books.get(*id).filter(|b|b.time<=time&&time-b.time<=max_age);
                        let mut market_value=Some(ZERO);
                        for (dir,qty) in [(Direction::U,*up),(Direction::D,*down)]{
                            market_value=match (market_value,mark(qty,dir,book,*winner)?){
                                (Some(total),Some(marked))=>Some(total.plus(marked)?),
                                _=>None,
                            };
                        }
                        if let Some(v)=market_value{value=value.plus(v)?;}else{known=false;}
                        let row=json!({"market":id,"block":h.block,"up":up,"down":down,"value":market_value});
                        details.push(row);
                    }
                }
                let row=json!({
                    "address":a,"group":g.accounts.get(&a).map(|x|x.group.as_str()).unwrap_or("external"),
                    "cash":g.balances.get(&a),"tracked_position_value":known.then_some(value),"markets":details,
                    "as_of":bjt(time)
                });
                summary.push(row);
            }
            db::put(c,"balance_report",&summary)
        }).await
    }
    pub async fn mark_loop(&self) -> Result<()> {
        loop {
            self.mark_once().await?;
            sleep(Duration::from_secs(5)).await
        }
    }
}
