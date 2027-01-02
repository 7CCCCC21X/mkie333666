//! Predict's public read API. Unknown/missing wire fields never imply permission to trade.
use super::{
    Network, backoff,
    http::{Limited, ReadClients, Status},
    socket,
};
use crate::{
    config::Config,
    db, follow, matches,
    monitor::Graph,
    orders,
    protocol::{Book, Direction, MIN_SHARES, Market, keccak, mark, outcome_id, scalar, timestamp},
    tier,
    units::*,
};
use anyhow::{Context, Result, bail, ensure};
use futures_util::stream::{self, StreamExt};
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
/// How long to wait before re-checking Predict for a username on an unnamed account.
const NAME_RETRY_MS: i64 = 6 * 3_600_000;
/// Maximum unnamed accounts queried per review tick to avoid API bursts.
const NAME_BATCH: usize = 5;

fn profile_name(profile: &Value) -> String {
    let raw = profile["username"]
        .as_str()
        .or_else(|| profile["name"].as_str())
        .or_else(|| profile["displayName"].as_str())
        .unwrap_or_default();
    clip(raw, follow::NAME)
}

fn profile_confirmed(data: Option<&Value>, a: &str) -> bool {
    data.and_then(|d| d.get("data")).is_some_and(|v| {
        [
            "predictAccount",
            "smartWalletAddress",
            "walletAddress",
            "address",
        ]
        .iter()
        .find_map(|k| v.get(*k).and_then(Value::as_str))
        .is_some_and(|id| id.eq_ignore_ascii_case(a))
    })
}

fn row_matches_signer(payload: &Value, a: &str) -> bool {
    let matches_field = |obj: &Value, key: &str| {
        obj.get(key)
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .is_some_and(|s| s.eq_ignore_ascii_case(a))
    };
    std::iter::once(&payload["taker"])
        .chain(payload["makers"].as_array().into_iter().flatten())
        .filter(|x| !x.is_null())
        .any(|x| {
            matches_field(x, "maker")
                || matches_field(x, "signer")
                || x.get("order")
                    .is_some_and(|o| matches_field(o, "maker") || matches_field(o, "signer"))
        })
}

/// Persists whether an address was confirmed on Predict. Never downgrades an address with
/// recorded Predict fills to `false`.
fn record_predict_exists(
    c: &rusqlite::Connection,
    a: &str,
    exists: bool,
    checked_ms: i64,
) -> Result<()> {
    if checked_ms > 0 {
        db::put(c, &format!("predict_checked:{a}"), &checked_ms)?;
    }
    if exists {
        db::put(c, &format!("predict_exists:{a}"), &true)?;
        return Ok(());
    }
    let has_kv = [
        "last_bet_api",
        "last_bet_api_v1",
        "last_bet_api_v2",
        "last_bet_rest",
        "last_bet_tracked",
        "last_bet_other",
    ]
    .iter()
    .any(|prefix| {
        db::get::<i64>(c, &format!("{prefix}:{a}"))
            .ok()
            .flatten()
            .unwrap_or(0)
            > 0
    });
    let has_decision: bool = c
        .prepare_cached("SELECT EXISTS(SELECT 1 FROM decisions WHERE wallet=?1 AND source_ms>0)")?
        .query_row([a], |r| r.get(0))?;
    if has_kv || has_decision {
        db::put(c, &format!("predict_exists:{a}"), &true)?;
    } else {
        db::put(c, &format!("predict_exists:{a}"), &false)?;
    }
    Ok(())
}

/// Selects the next non-muted wallet for signer REST polling: never-checked accounts first
/// (followed before watch-only) for rapid initial backfill, then oldest-checked first so a
/// failing wallet never starves other accounts (A05).
#[cfg(test)]
pub(super) fn pick_signer_target(
    c: &rusqlite::Connection,
    cfg: &Config,
    w: &crate::config::Watchlist,
    targets: &BTreeSet<String>,
) -> Result<Option<(String, bool)>> {
    let muted = follow::muted(c)?;
    let followed = follow::list(c, cfg, w)?;
    let statuses = follow::activity_statuses(c)?;
    let mut candidates: Vec<(bool, i64, bool, String)> = targets
        .iter()
        .filter(|a| !muted.contains(*a))
        .map(|a| {
            let last_checked = statuses.get(a).map(|s| s.last_checked_ms).unwrap_or(0);
            let checked = last_checked > 0;
            (checked, last_checked, !followed.contains(a), a.clone())
        })
        .collect();
    if candidates.is_empty() {
        return Ok(None);
    }
    candidates.sort();
    let (checked, _, _, addr) = candidates.remove(0);
    Ok(Some((addr, !checked)))
}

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
        out.insert(outcome_id(row)?.context("缺少结果 ID")?, dir);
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
/// A price feed names the asset in dollars: `BTCUSDT` on Binance, `BTC_USD` on Pyth,
/// also `BTC/USD` or `Crypto.BTC/USD`. Another base, such as `WBTCUSDT`, never matches.
fn symbol_matches(symbol: &str, asset: &str) -> bool {
    let symbol = symbol.to_ascii_uppercase();
    let symbol = symbol.strip_prefix("CRYPTO.").unwrap_or(&symbol);
    let base = match symbol.split_once(['/', '_', '-']) {
        Some((base, quote)) => matches!(quote, "USD" | "USDT" | "USDC").then_some(base),
        None => ["USDT", "USDC", "USD"]
            .iter()
            .find_map(|quote| symbol.strip_suffix(quote)),
    };
    base.is_some_and(|base| base.eq_ignore_ascii_case(asset))
}
/// The API's own minimums, the same in every market: a buy is worth at least 1 USDT
/// and a market sell is at least 0.01 share (dev.predict.fun/trading/place-orders).
/// Markets carry no minimum fields. A larger one, if a response ever has it, applies.
pub(crate) const MIN_BUY: Amount = ONE;
/// Rounds asked for per series: the live one, the next, and one spare for a page
/// that still lists a round that has just ended.
const ROUNDS: usize = 4;
/// More matching series than this is not a configuration the bot can trust.
const MAX_SERIES: usize = 4;
/// Optional text fields are often sent as `null`.
fn present<'a>(v: &'a Value, name: &str) -> Option<&'a Value> {
    v.get(name).filter(|x| !x.is_null())
}
fn parse_protocol(v: &Value) -> Result<Option<crate::protocol::Protocol>> {
    let Some(raw) = present(v, "protocol") else {
        return Ok(None);
    };
    match raw.as_str().map(str::to_ascii_uppercase).as_deref() {
        Some("LEGACY") => Ok(Some(crate::protocol::Protocol::Legacy)),
        Some("PREDICT") => Ok(Some(crate::protocol::Protocol::Predict)),
        _ => bail!("未知交易协议类型"),
    }
}
fn parameters(info: &Value, mut market: Market, ttl: i64) -> Result<Market> {
    if let Some(variant) = present(info, "marketVariant") {
        ensure!(variant == "CRYPTO_UP_DOWN", "市场类型冲突");
    }
    if let Some(symbol) = present(&info["variantData"], "priceFeedSymbol") {
        ensure!(
            symbol_matches(&scalar(symbol)?, &market.asset),
            "行情标的不符"
        );
    }
    if let Some(proto) = parse_protocol(info)? {
        ensure!(proto == market.protocol, "市场交易协议发生切换，需先核对");
    }
    ensure!(
        scalar(&info["id"])? == market.id && outcome_map(info)? == market.tokens,
        "市场或结果映射冲突"
    );
    if market.protocol == crate::protocol::Protocol::Legacy {
        ensure!(
            info["isNegRisk"] == market.is_neg_risk
                && info["isYieldBearing"] == market.is_yield_bearing,
            "市场合约标志冲突"
        );
    }
    if let Some(asset) = present(info, "asset") {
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
    if let Some(mfb) = present(info, "makerFeeBps") {
        market.maker_fee_bps = scalar(mfb)?.parse()?;
    }
    market.fee_exponent = scalar(&info["feeExponent"])?.parse()?;
    if let Ok(n) = field(info, &["minOrderSize", "minQuantity"]) {
        market.min_qty = scalar(n)?.parse::<Amount>()?.max(MIN_SHARES);
    }
    if let Ok(n) = field(info, &["minOrderValue", "minOrderAmount"]) {
        market.min_value = scalar(n)?.parse::<Amount>()?.max(MIN_BUY);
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
    let protocol = parse_protocol(info)?.unwrap_or(crate::protocol::Protocol::Legacy);
    let (is_neg_risk, is_yield_bearing, exchange) = match protocol {
        crate::protocol::Protocol::Legacy => {
            let neg = info["isNegRisk"].as_bool().context("缺少风险类型")?;
            let yb = info["isYieldBearing"].as_bool().context("缺少收益类型")?;
            (
                neg,
                yb,
                crate::config::EXCHANGES[yb as usize * 2 + neg as usize],
            )
        }
        crate::protocol::Protocol::Predict => (
            info["isNegRisk"].as_bool().unwrap_or(false),
            info["isYieldBearing"].as_bool().unwrap_or(false),
            crate::config::PREDICT_EXCHANGE,
        ),
    };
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
        maker_fee_bps: 0,
        fee_exponent: 0,
        min_qty: MIN_SHARES,
        min_value: MIN_BUY,
        is_neg_risk,
        is_yield_bearing,
        protocol,
        valid_until: 0,
    };
    parameters(info, market, 0)
}
/// A slug ends up in a request path. 256 is the API's own limit.
fn valid_slug(slug: &str) -> bool {
    (1..=256).contains(&slug.len())
        && slug
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}
/// "BTC 5 分钟", the configured market in messages.
pub(crate) fn period(cfg: &Config) -> String {
    if cfg.seconds % 60 == 0 {
        format!("{} {} 分钟", cfg.asset, cfg.seconds / 60)
    } else {
        format!("{} {} 秒", cfg.asset, cfg.seconds)
    }
}
/// The series whose rounds are the configured market: up/down rounds of the asset, one
/// every `seconds`. The list also has retired series, whose rounds simply never come.
pub(crate) fn matching_series(page: &Value, cfg: &Config) -> Result<Vec<String>> {
    let mut slugs = vec![];
    for s in page["data"].as_array().context("系列列表响应格式错误")? {
        let asset = s["symbol"]
            .as_str()
            .is_some_and(|x| x.eq_ignore_ascii_case(&cfg.asset));
        if asset
            && s["marketVariant"] == "CRYPTO_UP_DOWN"
            && s["intervalSeconds"].as_i64() == Some(cfg.seconds)
        {
            let slug = s["slug"]
                .as_str()
                .filter(|x| valid_slug(x))
                .context("系列标识无效")?;
            slugs.push(slug.to_owned());
        }
    }
    ensure!(!slugs.is_empty(), "Predict 没有 {}涨跌系列", period(cfg));
    ensure!(slugs.len() <= MAX_SERIES, "{}涨跌系列过多", period(cfg));
    Ok(slugs)
}
/// One round of a series already matched to the configured asset and length. A round
/// is a category: its times, variant and feed fill in what its markets leave out, and
/// any disagreement rejects the round. A round that is neither live nor next gives
/// nothing. Each market comes with its speed bump, the delay in milliseconds before a
/// new order reaches the book.
pub(crate) fn round_markets(
    round: &Value,
    series: &str,
    cfg: &Config,
    t: i64,
) -> Result<Vec<(Market, Option<i64>)>> {
    if let Some(slug) = present(round, "seriesSlug") {
        ensure!(slug == series, "场次不属于该系列");
    }
    ensure!(
        round["marketVariant"] == "CRYPTO_UP_DOWN" && round["isVisible"] != false,
        "非公开涨跌场次"
    );
    let symbol = present(&round["variantData"], "priceFeedSymbol");
    if let Some(symbol) = symbol {
        ensure!(symbol_matches(&scalar(symbol)?, &cfg.asset), "场次标的错误");
    }
    let start = timestamp(&round["startsAt"])?;
    let end = timestamp(present(round, "endsAt").context("场次缺少截止时间")?)?;
    if end <= t || start > t + cfg.seconds * 1000 {
        return Ok(vec![]);
    }
    let mut markets = vec![];
    for row in round["markets"].as_array().context("场次缺少市场")? {
        ensure!(row.is_object(), "市场结构错误");
        let mut info = row.clone();
        for name in [
            "startsAt",
            "endsAt",
            "marketVariant",
            "variantData",
            "protocol",
        ] {
            if info[name].is_null() {
                info[name] = round[name].clone();
            }
        }
        if let (Some(rp), Some(mp)) = (parse_protocol(round)?, parse_protocol(&info)?) {
            ensure!(rp == mp, "场次与市场协议冲突");
        }
        for (k, names) in [
            ("startsAt", ["startTime", "startDate", "startsAt"]),
            ("endsAt", ["endTime", "endDate", "endsAt"]),
        ] {
            ensure!(
                timestamp(&round[k])? == timestamp(field(&info, &names)?)?,
                "场次与市场时间冲突"
            );
        }
        if let Some(symbol) = symbol {
            ensure!(
                present(&info["variantData"], "priceFeedSymbol").is_none_or(|s| s == symbol),
                "场次与市场预言机不符"
            );
        }
        if let Some(slug) = present(&info, "seriesSlug") {
            ensure!(slug == series, "市场不属于该系列");
        }
        // The series says which asset this is, not a title or a feed symbol.
        if present(&info, "asset").is_none() {
            info["asset"] = json!(cfg.asset);
        }
        let delay = info["speedBump"]["delayMs"].as_i64();
        markets.push((discover(&info, cfg, t)?, delay));
    }
    ensure!(!markets.is_empty(), "场次没有市场");
    Ok(markets)
}
/// The configured series, from the list of every up/down series.
pub(crate) async fn find_series(http: &ReadClients, cfg: &Config) -> Result<Vec<String>> {
    let page = http
        .get("series", &[("marketVariant", "CRYPTO_UP_DOWN".to_owned())])
        .await?
        .context("系列列表不可用")?;
    matching_series(&page, cfg)
}
/// What the rounds of a series gave: the live and next markets, and why the last
/// rejected round was rejected.
pub(crate) struct Rounds {
    pub markets: Vec<(Market, Option<i64>)>,
    pub rejected: Option<anyhow::Error>,
}
impl Rounds {
    /// Why no market is live at `t`, or `None` when one is.
    pub fn missing(self, cfg: &Config, t: i64) -> Option<anyhow::Error> {
        if self.markets.iter().any(|(m, _)| m.start <= t && m.end > t) {
            return None;
        }
        Some(match self.rejected {
            Some(e) => e.context(format!("当前 {}场次未通过校验", period(cfg))),
            None => anyhow::anyhow!("没有找到当前 {}场次", period(cfg)),
        })
    }
}
/// Up/down markets come as series of rounds (dev.predict.fun/api/series). Market
/// objects carry no times, so only a round says when its market trades. Rounds that
/// have not ended come in start order: the first is live, the next follow.
pub(crate) async fn find_rounds(
    http: &ReadClients,
    cfg: &Config,
    slugs: &[String],
    t: i64,
) -> Result<Rounds> {
    let mut rounds = Rounds {
        markets: vec![],
        rejected: None,
    };
    for slug in slugs {
        let path = format!("series/{slug}/rounds");
        // A series that has gone since the list was read is simply skipped.
        let Some(page) = http.get(&path, &[("first", ROUNDS.to_string())]).await? else {
            continue;
        };
        for round in page["data"].as_array().context("系列场次响应格式错误")? {
            match round_markets(round, slug, cfg, t) {
                Ok(markets) => rounds.markets.extend(markets),
                Err(e) => rounds.rejected = Some(e),
            }
        }
    }
    Ok(rounds)
}
fn cursor(page: &Value) -> Result<Option<String>> {
    fn pick<'a>(obj: &'a Value, key: &str) -> Option<&'a Value> {
        obj.get(key)
            .filter(|v| !v.is_null() && v.as_str().map(str::trim) != Some(""))
    }
    let page_info = page.get("pageInfo").and_then(|p| {
        if p.get("hasNextPage").and_then(Value::as_bool) == Some(false) {
            None
        } else {
            pick(p, "endCursor").or_else(|| pick(p, "nextCursor"))
        }
    });
    let Some(v) = pick(page, "cursor")
        .or_else(|| pick(page, "nextCursor"))
        .or(page_info)
    else {
        return Ok(None);
    };
    let s = scalar(v)?.trim().to_owned();
    if s.is_empty() {
        return Ok(None);
    }
    ensure!(s.len() <= 4096, "游标太长");
    Ok(Some(s))
}
impl Network {
    /// Installs the live and next rounds. Fails, with the reason, while no market is live.
    pub(super) async fn auto_markets(&self, t: i64) -> Result<()> {
        let found = match self.series_slugs(t).await {
            Ok(slugs) => find_rounds(&self.http, &self.cfg, &slugs, t).await,
            Err(e) => Err(e),
        };
        let rounds = match found {
            Ok(rounds) => rounds,
            Err(e) => {
                if Limited::until(&e).is_none() {
                    self.cache.write().await.series_at = 0;
                }
                return Err(e);
            }
        };
        let mut added = false;
        for (m, _) in &rounds.markets {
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
                cache.install(m.clone())?;
                added = true;
            }
        }
        if added {
            self.market_wake.notify_waiters();
        }
        match rounds.missing(&self.cfg, t) {
            None => Ok(()),
            Some(e) => {
                // Read the series list again next time: it may have changed.
                self.cache.write().await.series_at = 0;
                Err(e)
            }
        }
    }
    /// The series list changes rarely. It is read again every ten minutes, and after
    /// any round lookup that found no live market.
    async fn series_slugs(&self, t: i64) -> Result<Vec<String>> {
        {
            let cache = self.cache.read().await;
            if !cache.series.is_empty() && cache.series_at > 0 && t - cache.series_at < 600_000 {
                return Ok(cache.series.clone());
            }
        }
        let slugs = find_series(&self.http, &self.cfg).await?;
        let mut cache = self.cache.write().await;
        cache.series = slugs.clone();
        cache.series_at = t;
        Ok(slugs)
    }
    pub(super) async fn snapshot_book(&self, id: &str, b: Book) -> Result<()> {
        let observed = now();
        ensure!(b.time <= observed + CLOCK_SKEW_MS, "未来盘口");
        if self.cache.write().await.book(id, b.clone()) {
            // Fast path: single relaxed atomic load when no signal, queued exit, or in-flight gap is waiting.
            if (self.engine.has_waits_for(id)
                || self.engine.has_pending_exits_for(id)
                || self.engine.has_in_flight_gap_for(id))
                && let Some(market) = self.cache.read().await.markets.get(id).cloned()
            {
                let engine = std::sync::Arc::clone(&self.engine);
                let book_now = b.clone();
                if let Err(e) = self
                    .db
                    .urgent(move |c| engine.on_book_update(c, &market, &book_now, now()))
                    .await
                {
                    eprintln!("市场 {id} 限价回落/排队退出触发检查失败：{e:#}");
                    self.engine.mark_waits_dirty();
                    self.engine.mark_exits_dirty();
                }
            } else if self.engine.has_shadow_requotes_for(id)
                && let Some(market) = self.cache.read().await.markets.get(id).cloned()
            {
                let engine = std::sync::Arc::clone(&self.engine);
                let book_now = b.clone();
                let _ = self
                    .db
                    .atomic(move |c| engine.eval_shadow_requotes(c, &market, &book_now, now()))
                    .await;
            }
            // Books are the busiest feed. One commit per update made the socket wait for
            // the disk and queued fill decisions behind each sync on the one writer thread.
            if self.archive.is_full() {
                let row = (id.to_owned(), b.time, observed, serde_json::to_string(&b)?);
                if self.archive.push(row) >= ARCHIVE_BACKLOG {
                    // The writer is far behind. Wait for it rather than hold rows without bound.
                    self.flush_books().await?;
                } else {
                    self.archive.ready.notify_one();
                }
            } else if self.archive.should_sample_compact(id, observed) {
                let row = (id.to_owned(), b.time, observed, serde_json::to_string(&b)?);
                self.archive.push_compact(row);
                self.archive.ready.notify_one();
            } else {
                // Buffer the latest update for trailing-edge flush so sudden price drops inside
                // the 2s throttle window are never dropped if no subsequent tick arrives (B15).
                self.archive.defer_compact(id, b, observed);
                self.archive.ready.notify_one();
            }
        }
        Ok(())
    }
    /// Records a book-clear tombstone timestamp in `kv["book_gaps:{market}"]` whenever live
    /// book state is cleared (crossed/malformed frame or WS disconnect) so counterfactual
    /// replay treats that interval as book-unavailable without polluting `books` (A6).
    /// Also bumps `engine.net_epoch` so pre-disconnect limit waits cancel immediately (BUG 05).
    async fn archive_book_tombstone(&self, id: &str) {
        self.engine.bump_net_epoch();
        let t = now();
        if self.archive.push_gap((id.to_owned(), t)) >= ARCHIVE_BACKLOG {
            let _ = self.flush_books().await;
        } else {
            self.archive.ready.notify_one();
        }
    }
    /// Commits every queued book snapshot and book-clear tombstone in one transaction.
    /// The writer thread takes the queue when the job runs, so rows reach the table in
    /// the order observed. In compact mode, pinned decision/miss book timestamps stored under
    /// `kv["book_ev:{market}"]` are preserved so compact pruning never erases trade evidence (B15).
    pub async fn flush_books(&self) -> Result<()> {
        self.flush_books_inner(false).await
    }
    /// Like [`Self::flush_books`], immediately promoting any trailing-edge deferred compact
    /// snapshots (used on graceful shutdown and tests).
    pub async fn flush_books_force(&self) -> Result<()> {
        self.flush_books_inner(true).await
    }
    async fn flush_books_inner(&self, force_compact: bool) -> Result<()> {
        let _ = self.archive.promote_due_compact(now(), force_compact);
        let archive = self.archive.clone();
        self.db
            .run(move |c| {
                let (rows, compact_rows, gaps) = archive.take_all();
                if rows.is_empty() && compact_rows.is_empty() && gaps.is_empty() {
                    return Ok(());
                }
                db::write(c, |c| {
                    if !rows.is_empty() {
                        let mut insert =
                            c.prepare_cached("INSERT OR IGNORE INTO books VALUES(?,?,?,?)")?;
                        for (market, time, observed, snapshot) in &rows {
                            insert.execute(rusqlite::params![market, time, observed, snapshot])?;
                        }
                    }
                    if !compact_rows.is_empty() {
                        let mut del_all = c.prepare_cached("DELETE FROM books WHERE market=?1")?;
                        let mut insert =
                            c.prepare_cached("INSERT OR REPLACE INTO books VALUES(?,?,?,?)")?;
                        let mut insert_ev =
                            c.prepare_cached("INSERT OR IGNORE INTO books VALUES(?,?,?,?)")?;
                        for (market, time, observed, snapshot) in &compact_rows {
                            let ev = db::get::<Value>(c, &format!("book_ev:{market}"))?;
                            let pinned: Vec<i64> = ev
                                .as_ref()
                                .and_then(|v| {
                                    v["pinned_times"].as_array().map(|arr| {
                                        arr.iter().filter_map(Value::as_i64).collect::<Vec<_>>()
                                    })
                                })
                                .unwrap_or_default();
                            if pinned.is_empty() {
                                del_all.execute([market])?;
                            } else {
                                let placeholders = (0..pinned.len())
                                    .map(|i| format!("?{}", i + 2))
                                    .collect::<Vec<_>>()
                                    .join(",");
                                let sql = format!(
                                    "DELETE FROM books WHERE market=?1 AND time_ms NOT IN ({placeholders})"
                                );
                                let mut params_vec: Vec<rusqlite::types::Value> =
                                    Vec::with_capacity(1 + pinned.len());
                                params_vec.push(rusqlite::types::Value::Text(market.clone()));
                                for ts in pinned {
                                    params_vec.push(rusqlite::types::Value::Integer(ts));
                                }
                                c.prepare(&sql)?
                                    .execute(rusqlite::params_from_iter(params_vec.iter()))?;
                                if let Some(arr) =
                                    ev.as_ref().and_then(|v| v["pinned_rows"].as_array())
                                {
                                    for item in arr {
                                        if let (Some(pt), Some(po), Some(ps)) = (
                                            item["time"].as_i64(),
                                            item["observed"].as_i64(),
                                            item["snapshot"].as_str(),
                                        ) {
                                            insert_ev.execute(rusqlite::params![
                                                market, pt, po, ps
                                            ])?;
                                        }
                                    }
                                }
                            }
                            insert.execute(rusqlite::params![market, time, observed, snapshot])?;
                        }
                    }
                    if !gaps.is_empty() {
                        let mut by_market: BTreeMap<String, Vec<i64>> = BTreeMap::new();
                        for (market, t) in gaps {
                            by_market.entry(market).or_default().push(t);
                        }
                        for (market, mut times) in by_market {
                            let key = format!("book_gaps:{market}");
                            let mut existing = db::get::<Vec<i64>>(c, &key)?.unwrap_or_default();
                            existing.append(&mut times);
                            existing.sort_unstable();
                            existing.dedup();
                            if existing.len() > 256 {
                                let drop_n = existing.len() - 256;
                                existing.drain(..drop_n);
                            }
                            db::put(c, &key, &existing)?;
                        }
                    }
                    Ok(())
                })
            })
            .await
    }
    pub(super) async fn archive_loop(&self) -> Result<()> {
        loop {
            let next_wait = self.archive.promote_due_compact(now(), false);
            match next_wait {
                Some(wait_ms) => {
                    tokio::select! {
                        _ = self.archive.ready.notified() => {
                            sleep(Duration::from_millis(ARCHIVE_MS)).await;
                        }
                        _ = sleep(Duration::from_millis(wait_ms)) => {}
                    }
                }
                None => {
                    self.archive.ready.notified().await;
                    // Let the updates of the next moment join the same commit.
                    sleep(Duration::from_millis(ARCHIVE_MS)).await;
                }
            }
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
                db::put_market(c, &saved, stamp)?;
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
    /// Also reports for every loop here that the Predict API has us pause: that stops them
    /// all, and is one outage. None of them takes it for a failure of the market or the
    /// account it was asking for.
    pub async fn market_loop(&self) -> Result<()> {
        let mut last_refresh = 0;
        loop {
            let t = now();
            let mut limited = None;
            if self.cfg.auto_markets && t - last_refresh >= self.cfg.refresh_ms as i64 {
                let found = self.auto_markets(t).await;
                limited = found.as_ref().err().and_then(Limited::until);
                if limited.is_none() {
                    let found = found.map_err(|e| format!("{e:#}"));
                    self.health_of("市场发现", found).await?;
                    last_refresh = t;
                }
            }
            let mut ms = self.relevant(t).await;
            let mut state = if !ms.is_empty() || limited.is_some() {
                Ok(())
            } else if self.cfg.auto_markets {
                Err(format!(
                    "没有当前或下一期 {}市场，原因见“市场发现”",
                    period(&self.cfg)
                ))
            } else {
                Err(format!(
                    "markets.json 里没有当前或下一期 {}市场",
                    period(&self.cfg)
                ))
            };
            // Keep querying expired exposure (held positions OR unresolved in-flight orders)
            // until the venue gives an unambiguous settlement result.
            let cfg = self.cfg.clone();
            let (open, pending_markets) = self
                .db
                .run(move |c| {
                    let pos = orders::Portfolio::load(c, &cfg, t)?.positions;
                    let mut q = c.prepare_cached(
                        "SELECT DISTINCT market FROM intents WHERE status IN ('UNKNOWN','PENDING')",
                    )?;
                    let pending = q
                        .query_map([], |r| r.get::<_, String>(0))?
                        .collect::<rusqlite::Result<BTreeSet<_>>>()?;
                    Ok((pos, pending))
                })
                .await?;
            {
                let mut cache = self.cache.write().await;
                cache.markets.retain(|id, m| {
                    m.end > t - self.cfg.overlap_ms
                        || open
                            .iter()
                            .any(|(k, p)| orders::pos_market(k) == id && p.qty > ZERO)
                        || pending_markets.contains(id)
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
                if let Err(e) = self.refresh_one(m.clone()).await {
                    // What was read before stays valid for the few seconds it is good for.
                    if let Some(until) = Limited::until(&e) {
                        limited = limited.max(Some(until));
                        continue;
                    }
                    state = Err(format!("市场 {} 刷新失败：{e:#}", m.id));
                    self.invalidate(&m.id).await?;
                }
            }
            if limited.is_none() || state.is_err() {
                self.health_of("市场参数", state).await?;
            }
            let quota = match limited.filter(|until| *until > now()) {
                Some(until) => Err(format!(
                    "请求过多被限流，{} 后再请求，期间不会下单",
                    clock_seconds(until)
                )),
                None => Ok(()),
            };
            self.health_of("Predict 接口额度", quota).await?;
            sleep(Duration::from_millis(self.cfg.rest_ms)).await;
        }
    }
    /// Ends without an error only once no market needs a book. Markets roll over every
    /// period. The connection follows them by subscribing to the new market and leaving
    /// the old one, so the books of the markets that stay are never dropped.
    pub(super) async fn book_session(&self, ids: &BTreeSet<String>) -> Result<()> {
        let mut ws = self.http.predict_socket().await?;
        let mut subscribed = BTreeSet::new();
        let mut want = ids.clone();
        let mut request = 0;
        let mut refresh = interval(Duration::from_secs(1));
        refresh.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let mut ready = false;
        loop {
            if want != subscribed {
                if want.is_empty() {
                    return Ok(());
                }
                // The server reads only the first topic of a request, so each market gets
                // its own. A refused one arrives as an error reply and ends the session.
                for (method, id) in want
                    .difference(&subscribed)
                    .map(|id| ("subscribe", id))
                    .chain(subscribed.difference(&want).map(|id| ("unsubscribe", id)))
                {
                    request += 1;
                    socket::send(
                        &mut ws,
                        json!({"method":method,"requestId":request,"params":[format!("predictOrderbook/{id}")]}),
                    )
                    .await?;
                }
                self.cache
                    .write()
                    .await
                    .books
                    .retain(|id, _| want.contains(id) || !subscribed.contains(id));
                subscribed = want.clone();
            }
            let changed = async {
                loop {
                    refresh.tick().await;
                    let topics = self.topics().await;
                    if topics != subscribed {
                        return topics;
                    }
                }
            };
            let msg = match socket::next_or(&mut ws, changed).await? {
                socket::Next::Woken(topics) => {
                    want = topics;
                    continue;
                }
                socket::Next::Message(msg) => msg,
            };
            let Some(topic) = msg["topic"].as_str() else {
                continue;
            };
            // Updates still on their way for a market just left are dropped.
            let Some(id) = topic
                .strip_prefix("predictOrderbook/")
                .filter(|id| subscribed.contains(*id))
            else {
                continue;
            };
            let data = &msg["data"];
            if let Some(mid) = data.get("marketId") {
                ensure!(scalar(mid)? == id, "订阅市场不符");
            }
            match Book::parse(data) {
                Ok(parsed) => {
                    self.snapshot_book(id, parsed).await?;
                }
                Err(e) => {
                    // Drop a transiently crossed/malformed book frame for this market alone
                    // instead of tearing down the whole WS session and clearing other markets.
                    self.cache.write().await.books.remove(id);
                    self.archive_book_tombstone(id).await;
                    eprintln!("市场 {id} 跳过异常盘口帧：{e:#}");
                    continue;
                }
            }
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
            let cleared: Vec<String> = {
                let mut cache = self.cache.write().await;
                let keys = cache.books.keys().cloned().collect();
                cache.books.clear();
                keys
            };
            for id in cleared {
                self.archive_book_tombstone(&id).await;
            }
            if let Err(e) = result {
                self.health_of("Predict WS", Err(format!("{e:#}"))).await?;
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
        let confirmed = profile_confirmed(data.as_ref(), &a);
        let name = profile.map(profile_name).unwrap_or_default();
        let mut contract = false;
        let mut balance = None;
        if confirmed {
            balance = Some(self.later.balance(&a, block).await?);
        } else {
            contract = self.later.contract(&a, block).await?;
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
                    if let Some(old) = g.retry(&a, now()) {
                        let why = "一周内未核实为 Predict 账号，不再复核";
                        db::audit(
                            c,
                            "expired",
                            json!({"address":a,"reason":why,"path":old.path}),
                        )?;
                    }
                } else {
                    let current = db::get::<super::chain::Head>(c, "head")?.context("缺少快照")?;
                    if current.height != block {
                        balance = g.balances.get(&a).copied();
                        if balance.is_none() {
                            return Ok(g);
                        }
                    }
                    let t = now();
                    g.confirm(c, &cfg, &a, &name, balance, t)?;
                    record_predict_exists(c, &a, true, t)?;
                }
                g.save(c)?;
                Ok(g)
            })
            .await?;
        self.cache.write().await.wallets(&self.watch, &graph);
        Ok(())
    }
    /// Backfills Predict usernames and existence status for unnamed, non-muted accounts
    /// without overwriting any name already saved. Each check waits `NAME_RETRY_MS`.
    async fn refresh_names(&self, g: &Graph) -> Result<()> {
        let unnamed: Vec<String> = g
            .accounts
            .iter()
            .filter(|(_, x)| x.name.trim().is_empty())
            .map(|(a, _)| a.clone())
            .collect();
        if unnamed.is_empty() {
            return Ok(());
        }
        let cfg = self.cfg.clone();
        let w = self.watch.clone();
        let t = now();
        // Shorter backoff on transient HTTP failure so one bad profile never starves others
        // or retries continuously on every tick.
        const NAME_FAIL_RETRY_MS: i64 = 15 * 60_000;
        let due = self
            .db
            .run(move |c| {
                let followed = follow::list(c, &cfg, &w)?;
                let muted = follow::muted(c)?;
                let tcfg = tier::TierConfig::load(c)?;
                let mons = tier::WalletMonitor::load_all(c)?;
                let mut list = vec![];
                for a in unnamed {
                    if muted.contains(&a) {
                        continue;
                    }
                    let tier_rank = mons.get(&a).map_or(tier::Tier::Normal, |m| m.tier);
                    if tcfg.enabled && tier_rank == tier::Tier::Dormant {
                        continue;
                    }
                    let last = db::get::<i64>(c, &format!("name_checked:{a}"))?.unwrap_or(0);
                    let failed = db::get::<i64>(c, &format!("name_failed:{a}"))?.unwrap_or(0);
                    if (last == 0 || t.saturating_sub(last) >= NAME_RETRY_MS)
                        && (failed == 0 || t.saturating_sub(failed) >= NAME_FAIL_RETRY_MS)
                    {
                        list.push((tier_rank as u8, !followed.contains(&a), a));
                    }
                }
                list.sort();
                Ok(list
                    .into_iter()
                    .take(NAME_BATCH)
                    .map(|(_, _, a)| a)
                    .collect::<Vec<_>>())
            })
            .await?;
        for a in due {
            match self.http.get(&format!("account/{a}"), &[]).await {
                Ok(data) => {
                    let exists = profile_confirmed(data.as_ref(), &a);
                    let resolved = data
                        .as_ref()
                        .and_then(|d| d.get("data"))
                        .map(profile_name)
                        .unwrap_or_default();
                    let watch = self.watch.clone();
                    let checked = now();
                    self.db
                        .atomic(move |c| {
                            db::put(c, &format!("name_checked:{a}"), &checked)?;
                            c.execute("DELETE FROM kv WHERE key=?", [format!("name_failed:{a}")])?;
                            record_predict_exists(c, &a, exists, checked)?;
                            if !resolved.is_empty() {
                                let mut g = Graph::load(c, &watch)?;
                                if let Some(account) = g.accounts.get_mut(&a)
                                    && account.name.trim().is_empty()
                                {
                                    account.name = resolved;
                                    g.save(c)?;
                                }
                            }
                            Ok(())
                        })
                        .await?;
                }
                Err(e) if Limited::until(&e).is_some() => break,
                Err(_) => {
                    let failed = now();
                    let _ = self
                        .db
                        .atomic(move |c| db::put(c, &format!("name_failed:{a}"), &failed))
                        .await;
                }
            }
        }
        Ok(())
    }
    /// Checks `GET /v1/account/{a}` for a trade-less watched account (such as a manually
    /// annotated non-Predict address) so the console can flag addresses absent from Predict.
    /// Rate-limited by `NAME_RETRY_MS` (and 15 min backoff on transient failures).
    pub(crate) async fn probe_predict_account(&self, a: &str) -> Result<()> {
        const FAIL_RETRY_MS: i64 = 15 * 60_000;
        let addr = address(a)?;
        let check_addr = addr.clone();
        let t = now();
        let should_probe = self
            .db
            .run(move |c| {
                if follow::is_muted(c, &check_addr)? {
                    return Ok(false);
                }
                let has_activity = [
                    "last_bet_api",
                    "last_bet_api_v1",
                    "last_bet_api_v2",
                    "last_bet_rest",
                    "last_bet_tracked",
                    "last_bet_other",
                ]
                .iter()
                .any(|prefix| {
                    db::get::<i64>(c, &format!("{prefix}:{check_addr}"))
                        .ok()
                        .flatten()
                        .unwrap_or(0)
                        > 0
                });
                if db::get::<bool>(c, &format!("predict_exists:{check_addr}"))? == Some(true)
                    || has_activity
                {
                    return Ok(false);
                }
                let last =
                    db::get::<i64>(c, &format!("predict_checked:{check_addr}"))?.unwrap_or(0);
                let failed = db::get::<i64>(c, &format!("name_failed:{check_addr}"))?.unwrap_or(0);
                Ok((last == 0 || t.saturating_sub(last) >= NAME_RETRY_MS)
                    && (failed == 0 || t.saturating_sub(failed) >= FAIL_RETRY_MS))
            })
            .await?;
        if !should_probe {
            return Ok(());
        }
        match self.http.get(&format!("account/{addr}"), &[]).await {
            Ok(data) => {
                let exists = profile_confirmed(data.as_ref(), &addr);
                let checked = now();
                self.db
                    .atomic(move |c| {
                        c.execute(
                            "DELETE FROM kv WHERE key=?",
                            [format!("name_failed:{addr}")],
                        )?;
                        record_predict_exists(c, &addr, exists, checked)
                    })
                    .await?;
            }
            Err(e) if Limited::until(&e).is_some() => {}
            Err(_) => {
                let failed = now();
                let _ = self
                    .db
                    .atomic(move |c| db::put(c, &format!("name_failed:{addr}"), &failed))
                    .await;
            }
        }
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
        // Candidate review runs independently of username backfill so profile API errors
        // can never stall new-account discovery or automatic following.
        let mut candidate_err = None;
        if let Some(head) = head {
            for a in g.waiting(now(), 5) {
                if let Err(e) = self
                    .check_candidate(a.clone(), &g.candidates[&a], head.height)
                    .await
                {
                    candidate_err = Some(e);
                    break;
                }
            }
        }
        let _ = self.refresh_names(&g).await;
        if let Some(e) = candidate_err {
            return Err(e);
        }
        Ok(())
    }
    pub async fn review_loop(&self) -> Result<()> {
        let mut failures = 0u32;
        loop {
            match self.review_once().await {
                Ok(()) => {
                    failures = 0;
                    self.health("账号复核", true).await?;
                    sleep(Duration::from_millis(self.cfg.review_ms)).await;
                }
                Err(e) if Limited::until(&e).is_some() => {
                    sleep(Duration::from_millis(self.cfg.review_ms)).await;
                }
                Err(e) => {
                    self.health_of("账号复核", Err(format!("{e:#}"))).await?;
                    backoff(&mut failures).await;
                }
            }
        }
    }
    /// Cursor first, timestamps only bound the overlap. The checkpoint advances
    /// only after a full successful scan. Exact-boundary records are replayed.
    pub async fn scan(&self, market: Option<&Market>, signer: Option<&str>) -> Result<()> {
        match (market, signer) {
            (Some(m), None) => {
                let use_v2 = m.protocol == crate::protocol::Protocol::Predict;
                self.scan_protocol(Some(m), None, use_v2).await
            }
            (None, Some(a)) => {
                let addr = address(a)?;
                // Always query V1 and V2 independently of each other and of the current market
                // cache so V1 failures never skip V2 and V2 activity is captured even when only
                // legacy markets are currently listed (A02).
                let v1 = self.scan_protocol(None, Some(&addr), false).await;
                if v1.as_ref().is_err_and(|e| Limited::until(e).is_some()) {
                    return v1;
                }
                let v2 = self.scan_protocol(None, Some(&addr), true).await;
                // The account has not been checked. It stays due, and has not failed.
                if v2.as_ref().is_err_and(|e| Limited::until(e).is_some()) {
                    return v2;
                }
                let checked_ms = now();
                let v1_ok = v1.is_ok();
                let v2_ok = v2.is_ok();
                let err_msg = match (&v1, &v2) {
                    (Ok(()), Ok(())) => None,
                    (Err(e1), Ok(())) => Some(clean(&format!("V1: {e1:#}"))),
                    (Ok(()), Err(e2)) => Some(clean(&format!("V2: {e2:#}"))),
                    (Err(e1), Err(e2)) => Some(clean(&format!("V1: {e1:#}; V2: {e2:#}"))),
                };
                let status_addr = addr.clone();
                let err_copy = err_msg.clone();
                let cfg_poll = self.cfg.clone();
                let w_poll = self.watch.clone();
                self.db
                    .atomic(move |c| {
                        let key = format!("activity_status:{status_addr}");
                        let mut st =
                            db::get::<follow::WalletActivityStatus>(c, &key)?.unwrap_or_default();
                        st.last_checked_ms = checked_ms;
                        st.v1_ok = Some(v1_ok);
                        st.v2_ok = Some(v2_ok);
                        if v1_ok && v2_ok {
                            st.last_ok_ms = Some(checked_ms);
                            st.consecutive_failures = 0;
                            st.last_error = None;
                        } else {
                            if v1_ok || v2_ok {
                                st.last_ok_ms = Some(checked_ms);
                            }
                            st.consecutive_failures = st.consecutive_failures.saturating_add(1);
                            st.last_error = err_copy.clone();
                        }
                        db::put(c, &key, &st)?;
                        if v1_ok && v2_ok {
                            db::put(c, &format!("bet_backfilled:{status_addr}"), &checked_ms)?;
                        }
                        tier::on_signer_poll_finished(
                            c,
                            &cfg_poll,
                            &w_poll,
                            &status_addr,
                            v1_ok,
                            v2_ok,
                            err_copy.as_deref(),
                            checked_ms,
                        )?;
                        Ok(())
                    })
                    .await?;
                match (v1, v2) {
                    (Ok(()), Ok(())) => Ok(()),
                    (Err(e1), Ok(())) => Err(e1.context("V1 成交查询失败（V2 已完成）")),
                    (Ok(()), Err(e2)) => Err(e2.context("V2 成交查询失败（V1 已完成）")),
                    (Err(e1), Err(e2)) => bail!("V1 与 V2 成交查询均失败：V1={e1:#}；V2={e2:#}"),
                }
            }
            _ => bail!("成交查询需要唯一筛选条件"),
        }
    }
    async fn scan_protocol(
        &self,
        market: Option<&Market>,
        signer: Option<&str>,
        use_v2: bool,
    ) -> Result<()> {
        let (field_name, id) = match (market, signer) {
            (Some(m), None) => ("marketId", m.id.clone()),
            (None, Some(a)) => ("signerAddress", address(a)?),
            _ => bail!("成交查询需要唯一筛选条件"),
        };
        let started = now();
        let target_set = self.cache.read().await.targets.clone();
        let key = if market.is_none() && use_v2 {
            format!("cursor:v2:{field_name}:{id}")
        } else {
            format!("cursor:{field_name}:{id}")
        };
        let (lookup, backfilled) = (key.clone(), format!("bet_backfilled:{id}"));
        let (since, known) = self
            .db
            .run(move |c| {
                let known = db::get::<i64>(c, &backfilled)?.is_some();
                Ok((db::get::<i64>(c, &lookup)?, known))
            })
            .await?;
        let from = since.unwrap_or_else(|| market.map_or(started, |m| m.start.min(started)))
            - self.cfg.overlap_ms;
        let mut seen = BTreeSet::new();
        let mut query = vec![(field_name, id.clone()), ("first", "100".to_string())];
        // Older ones are not asked for. They were read all the same, a hundred at a time and
        // each with the whole description of its market, only to be left out below: half a
        // megabyte for an account that has done nothing since. The first time an account is
        // asked for, its last trade is wanted however old it is.
        let newer = ("executedAfter", (from - 1).max(0).to_string());
        if market.is_some() || since.is_some() && known {
            query.push(newer);
        }
        let mut asked = query.len();
        loop {
            let page = if use_v2 {
                self.http.get_v2("orders/matches", &query).await
            } else {
                self.http.get("orders/matches", &query).await
            };
            // A list that has been begun goes on where it was. From the start again it could
            // use up every minute's requests and never reach its end.
            if !seen.is_empty()
                && let Some(until) = page.as_ref().err().and_then(Limited::until)
            {
                sleep(Duration::from_millis((until - now()).max(0) as u64)).await;
                continue;
            }
            // Without these lists markets freeze. A service that does not take the filter is
            // asked as before.
            if asked == 3 && page.as_ref().is_err_and(Status::bad_request) {
                query.remove(2);
                asked = 2;
                continue;
            }
            let page_opt = page?;
            let page = match (market, page_opt) {
                (_, Some(p)) => p,
                // A signer address absent from Predict may answer 404; treat as no matches
                // instead of alarming the per-address backfill health check.
                (None, None) => break,
                (Some(_), None) => bail!("成交接口不可用"),
            };
            let rows = page["data"].as_array().context("成交分页格式错误")?;
            let stamp = now();
            let mut all_old = !rows.is_empty();
            // One commit per page. Rows of the page before one that fails are kept, as
            // when each row had its own commit, and the scan fails at that row.
            let mut batch = Vec::with_capacity(rows.len());
            let mut latest_api_ms = 0i64;
            let mut stop = None;
            for row in rows {
                let t = field(row, &["executedAt", "createdAt", "timestamp"])
                    .and_then(timestamp)
                    .ok();
                // Predict sorts `orders/matches` by `executedAt DESC`. Capture the signer's
                // real latest valid Predict trade timestamp BEFORE the `t < from` skip so
                // wallets whose last trade predates startup still show real activity without
                // replaying old rows into trading intents (A01/A07).
                if market.is_none()
                    && let Some(ms) = t
                    && valid_activity_ts(ms, stamp)
                    && ms > latest_api_ms
                    && row_matches_signer(row, &id)
                {
                    latest_api_ms = ms;
                }
                if t.is_none_or(|ms| ms >= from) {
                    all_old = false
                }
                // Rows arriving after the previous scan can have the same timestamp or a slightly older one.
                if t.is_some_and(|ms| ms < from) {
                    continue;
                }
                if let Some(m) = market
                    && let Some(mid) = row.get("marketId")
                {
                    match scalar(mid) {
                        Ok(mid) if mid == m.id => {}
                        Ok(_) => stop = Some(anyhow::anyhow!("成交市场字段冲突")),
                        Err(e) => stop = Some(e),
                    }
                    if stop.is_some() {
                        break;
                    }
                }
                batch.push(row.clone());
            }
            match market {
                Some(_) if batch.is_empty() => {}
                None if batch.is_empty() && latest_api_ms == 0 => {}
                Some(m) => {
                    let m = m.clone();
                    let targets = target_set.clone();
                    let (unit, grace) = (self.cfg.rest_amount_unit, self.cfg.reconcile_ms);
                    let parsed = self
                        .db
                        .atomic(move |c| {
                            for payload in &batch {
                                // A row that cannot be mapped leaves nothing of itself behind.
                                c.execute_batch("SAVEPOINT row")?;
                                if matches::record(c, &m, payload, &targets, unit, stamp, grace)
                                    .is_ok()
                                {
                                    c.execute_batch("RELEASE row")?;
                                    continue;
                                }
                                c.execute_batch("ROLLBACK TO row; RELEASE row")?;
                                db::lock(c, &m.id, "REST 成交腿映射不明确")?;
                                db::raw(
                                    c,
                                    "unverified",
                                    &keccak(payload.to_string()),
                                    stamp,
                                    payload,
                                )?;
                                return Ok(false);
                            }
                            Ok(true)
                        })
                        .await?;
                    ensure!(parsed, "成交腿字段不可验证");
                }
                None => {
                    let a = id.clone();
                    let proto_key = if use_v2 {
                        format!("last_bet_api_v2:{a}")
                    } else {
                        format!("last_bet_api_v1:{a}")
                    };
                    self.db
                        .atomic(move |c| {
                            let mut latest = latest_api_ms;
                            for payload in &batch {
                                if row_matches_signer(payload, &a) {
                                    // By what is kept, which never changes. A row also has the
                                    // best offers of the moment: read again within the overlap,
                                    // the same trade was another row, and was stored each time.
                                    let kept = matches::kept(payload, Some(&a));
                                    let key = keccak(format!("{a}:{kept}"));
                                    db::raw(c, "signer", &key, stamp, &kept)?;
                                    if let Ok(ts) =
                                        field(payload, &["executedAt", "createdAt", "timestamp"])
                                            .and_then(timestamp)
                                        && valid_activity_ts(ts, stamp)
                                    {
                                        latest = latest.max(ts);
                                    }
                                }
                            }
                            if latest > 0 {
                                follow::record_activity_ts(c, &proto_key, latest, stamp)?;
                                follow::record_activity_ts(
                                    c,
                                    &format!("last_bet_api:{a}"),
                                    latest,
                                    stamp,
                                )?;
                                record_predict_exists(c, &a, true, 0)?;
                            }
                            Ok(())
                        })
                        .await?;
                }
            }
            if let Some(e) = stop {
                return Err(e);
            }
            if all_old {
                break;
            }
            let Some(next) = cursor(&page)? else { break };
            ensure!(
                seen.insert(next.clone()) && seen.len() < 500,
                "成交分页不收敛"
            );
            query.truncate(asked);
            query.push(("after", next));
        }
        self.db.atomic(move |c| db::put(c, &key, &started)).await
    }
    pub async fn matches_loop(&self) -> Result<()> {
        // Rounds that a limit has kept from being read. They are read once it ends, even
        // if they are long over by then.
        let mut owed: Vec<Market> = vec![];
        // Whether a round has been found since the start. Before that none can be read.
        let mut found = !self.cfg.auto_markets;
        loop {
            let t = now();
            let mut state = Ok(());
            // Reconcile every relevant round (current and open upcoming round) as soon as
            // Predict opens its orderbook so pre-round trades never hit `REST对账过期`.
            let mut rounds = self.relevant(t).await;
            for m in std::mem::take(&mut owed) {
                if rounds.iter().all(|r| r.id != m.id) {
                    rounds.push(m);
                }
            }
            found |= !rounds.is_empty();
            for m in rounds {
                if let Err(e) = self.scan(Some(&m), None).await {
                    if Limited::until(&e).is_some() {
                        owed.push(m);
                        continue;
                    }
                    state = Err(format!("市场 {}：{e:#}", m.id));
                    self.invalidate(&m.id).await?;
                }
            }
            if owed.is_empty() || state.is_err() {
                self.health_of("成交对账", state).await?;
            }
            // A trade in a list that was not read would look as if it were missing there,
            // and freeze its market.
            if found && owed.is_empty() {
                self.db
                    .atomic(move |c| matches::check_due(c, now()))
                    .await?;
            }
            tokio::select! {
                _ = self.market_wake.notified() => {}
                _ = sleep(Duration::from_millis(self.cfg.rest_ms)) => {}
            }
        }
    }
    pub async fn signer_loop(&self) -> Result<()> {
        loop {
            let targets = self.cache.read().await.targets.clone();
            let mut wait_ms = self.cfg.review_ms;
            if !targets.is_empty() {
                let cfg = self.cfg.clone();
                let w = self.watch.clone();
                let (picked, next_wait, conc) = self
                    .db
                    .run(move |c| {
                        let tcfg = tier::TierConfig::load(c)?;
                        let conc = tcfg.signer_concurrency.clamp(1, 4);
                        let (due, pace) =
                            tier::pick_due_signers(c, &cfg, &w, &targets, now(), conc)?;
                        Ok((due, pace, conc))
                    })
                    .await?;
                wait_ms = next_wait;
                if !picked.is_empty() {
                    let results: Vec<Result<()>> = stream::iter(picked)
                        .map(|addr| async move {
                            let state = self.scan(None, Some(&addr)).await;
                            if state.is_ok() {
                                let _ = self.probe_predict_account(&addr).await;
                            }
                            state
                        })
                        .buffer_unordered(conc)
                        .collect()
                        .await;
                    let mut overall = None;
                    for r in results {
                        match r {
                            Ok(()) => overall = overall.or(Some(Ok(()))),
                            Err(e) if Limited::until(&e).is_some() => {}
                            Err(e) => overall = Some(Err(format!("{e:#}"))),
                        }
                    }
                    if let Some(overall) = overall {
                        self.health_of("按地址补账", overall).await?;
                    }
                }
            }
            tokio::select! {
                _ = self.signer_wake.notified() => {}
                _ = sleep(Duration::from_millis(wait_ms)) => {}
            }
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
            let tcfg=tier::TierConfig::load(c)?;
            let mons=if tcfg.enabled { tier::WalletMonitor::load_all(c)? } else { BTreeMap::new() };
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
                let cash=g.balances.get(&a).copied();
                // Skip zero-cash Dormant watch-only wallets with no tracked holdings when
                // smart dormancy is enabled to cut JSON serialization and SQLite write load.
                if tcfg.enabled
                    && cash == Some(ZERO)
                    && mons.get(&a).is_some_and(|m| m.tier == tier::Tier::Dormant)
                    && !mapped.iter().any(|(_, s, _)| {
                        s.as_ref().and_then(|h| h.entries.get(&a)).is_some_and(|p| p[0] > ZERO || p[1] > ZERO)
                    })
                {
                    continue;
                }
                let mut value=ZERO;
                let mut known=!mapped.is_empty()&&g.accounts.contains_key(&a);
                let mut details=vec![];
                if known{
                    for (id,snapshot,winner) in &mapped{
                        let Some(h)=snapshot.as_ref()else{known=false;continue};
                        let Some([up,down])=h.entries.get(&a)else{known=false;continue};
                        let book=books.get(*id).filter(|b|b.time<=time+CLOCK_SKEW_MS&&time-b.time<=max_age);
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
                    "cash":cash,"tracked_position_value":known.then_some(value),"markets":details,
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
