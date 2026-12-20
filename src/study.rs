//! Counterfactual paper replay of one settled, confirmed market. The archive
//! stays read-only. Fees, parameters and books come from the original clock.
use crate::{
    config::{Config, Watchlist},
    db,
    engine::Engine,
    net::chain::Head,
    orders::{self, Intent, Portfolio},
    protocol::{Book, Direction, Fill, Log, Market},
    units::{CLOCK_SKEW_MS, ZERO, now},
};
use anyhow::{Context, Result, ensure};
use rusqlite::{Connection, OpenFlags, OptionalExtension, params};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
};

const DELAYS: [i64; 5] = [500, 1000, 2000, 3000, 5000];

pub(crate) fn save_terms(c: &Connection, m: &Market, t: i64) -> Result<()> {
    let meta = serde_json::to_string(m)?;
    // When the newest frame for this market has identical metadata, is still valid at `t`
    // (no validity gap), and `valid_until` does not shrink, extend `valid_until` in place
    // instead of appending duplicate rows every refresh cycle. Interruption frames
    // (`valid_until == 0`), recovery frames, and metadata changes always insert a new row.
    if m.valid_until > 0
        && let Some((last_obs, last_valid, last_meta)) = c
            .prepare_cached(
                "SELECT observed_ms,valid_until,metadata FROM market_frames WHERE market=?1 ORDER BY observed_ms DESC LIMIT 1",
            )?
            .query_row([&m.id], |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, i64>(1)?,
                    r.get::<_, String>(2)?,
                ))
            })
            .optional()?
        && last_obs <= t
        && last_valid >= t
        && m.valid_until >= last_valid
        && last_meta == meta
    {
        if m.valid_until > last_valid {
            c.prepare_cached(
                "UPDATE market_frames SET valid_until=?1 WHERE market=?2 AND observed_ms=?3",
            )?
            .execute(params![m.valid_until, m.id, last_obs])?;
        }
        return Ok(());
    }
    c.prepare_cached("INSERT INTO market_frames VALUES(?,?,?,?) ON CONFLICT(market,observed_ms) DO UPDATE SET valid_until=excluded.valid_until,metadata=excluded.metadata")?
        .execute(params![m.id, t, m.valid_until, meta])?;
    Ok(())
}

fn insufficient(market: Option<&str>, why: &str) -> Value {
    json!({"status":"insufficient","market":market,"reason":why,"extra_delays_ms":DELAYS,"confirmations":[1,2],"scenarios":[]})
}

struct Input {
    time: i64,
    rows: Vec<(Fill, Log, i64)>,
}
fn inputs(c: &Connection, m: &Market, w: &Watchlist) -> Result<Option<Vec<Input>>> {
    let targets = w.signals();
    let mut query = c.prepare(
        "SELECT id,decided_ms,history,wallet FROM decisions WHERE market=? ORDER BY rowid",
    )?;
    let mut data = query.query([&m.id])?;
    let mut result = Vec::new();
    let mut previous = None;
    let mut unique = BTreeSet::new();
    let mut statement =
        c.prepare_cached("SELECT payload,observed_ms FROM raw WHERE source='chain' AND id=?")?;
    while let Some(row) = data.next()? {
        let wallet: String = row.get(3)?;
        if !targets.contains(&wallet) {
            continue;
        }
        let time: i64 = row.get(1)?;
        if row.get::<_, bool>(2)? || previous.is_some_and(|t| time < t) {
            return Ok(None);
        }
        previous = Some(time);
        let id: String = row.get(0)?;
        let parts = db::get::<Vec<String>>(c, &format!("components:{id}"))?
            .unwrap_or_else(|| vec![id.clone()]);
        ensure!(parts.last() == Some(&id), "减仓来源不完整");
        let mut rows = Vec::with_capacity(parts.len());
        for component in parts {
            ensure!(unique.insert(component.clone()), "重复来源");
            let (payload, observed): (String, i64) =
                statement.query_row([&component], |r| Ok((r.get(0)?, r.get(1)?)))?;
            let log: Log = serde_json::from_str(&payload)?;
            let fill = log
                .decode_all(m)?
                .into_iter()
                .find(|f| f.id == component)
                .context("归档成交与市场或组件 ID 不匹配")?;
            ensure!(
                fill.id == component
                    && fill.wallet == wallet
                    && fill.time <= observed + CLOCK_SKEW_MS
                    && observed <= time,
                "归档时间或成交来源异常"
            );
            rows.push((fill, log, observed));
        }
        result.push(Input { time, rows });
    }
    Ok(Some(result))
}

// The venue timestamp alone is insufficient. A late book published before a
// decision but received after it must never be used by that decision. An empty
// tombstone snapshot (both sides empty) marks a dropped/crossed or disconnected book (A6).
fn book_at(c: &Connection, id: &str, t: i64) -> Result<Option<Book>> {
    let raw: Option<(i64, String)> = c
        .prepare_cached("SELECT observed_ms, snapshot FROM books WHERE market=?1 AND time_ms<=?2 AND observed_ms<=?2 ORDER BY time_ms DESC, observed_ms DESC LIMIT 1")?
        .query_row(params![id, t], |r| Ok((r.get(0)?, r.get(1)?)))
        .optional()?;
    let Some((observed_ms, s)) = raw else {
        return Ok(None);
    };
    if let Some(gaps) = db::get::<Vec<i64>>(c, &format!("book_gaps:{id}"))?
        && gaps.iter().any(|&g| g >= observed_ms && g <= t)
    {
        return Ok(None);
    }
    let book: Book = serde_json::from_str(&s)?;
    if book.bids.is_empty() && book.asks.is_empty() {
        return Ok(None);
    }
    Ok(Some(book))
}
fn terms_at(c: &Connection, market: &Market, t: i64) -> Result<Option<Market>> {
    let raw:Option<(String,i64)>=c.prepare_cached("SELECT metadata,valid_until FROM market_frames WHERE market=?1 AND observed_ms<=?2 ORDER BY observed_ms DESC LIMIT 1")?
        .query_row(params![market.id,t],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
    let Some((s, valid_until)) = raw else {
        return Ok(None);
    };
    let mut m: Market = serde_json::from_str(&s)?;
    m.validate()?;
    ensure!(
        m.id == market.id
            && m.start == market.start
            && m.end == market.end
            && m.exchange == market.exchange
            && m.tokens == market.tokens
            && m.asset == market.asset,
        "历史场次映射冲突"
    );
    m.valid_until = valid_until;
    Ok(Some(m))
}
struct Study<'a> {
    source: &'a Connection,
    market: &'a Market,
    trades: Vec<Input>,
    winner: Direction,
}
impl Study<'_> {
    fn scenario(
        &self,
        cfg: &Config,
        w: &Watchlist,
        delay: i64,
        confirmations: usize,
    ) -> Result<Value> {
        let mut cfg = cfg.clone();
        cfg.confirmations = confirmations;
        // Do not re-group fills using a different window. Their original grouping
        // and full observed collection delay are already part of each Input.
        cfg.sell_batch_ms = 250;
        let engine = Engine::new(&cfg, w);
        let mut db = db::memory()?;
        let mut fees = ZERO;
        let mut gaps = 0;
        let mut reasons: BTreeMap<&str, u64> = BTreeMap::new();
        let mut orders = Vec::new();
        let mut last = self.market.end;
        for signal in &self.trades {
            let t = signal.time.checked_add(delay).context("延迟时间越界")?;
            last = last.max(t);
            if t >= self.market.end {
                *reasons.entry("已到期").or_default() += 1;
                continue;
            }
            let Some(m) = terms_at(self.source, self.market, t)? else {
                *reasons.entry("缺少当时的市场参数").or_default() += 1;
                gaps += 1;
                break;
            };
            if m.valid_until < t {
                *reasons.entry("当时市场暂停或参数过期").or_default() += 1;
                gaps += 1;
                break;
            }
            let book = book_at(self.source, &m.id, t)?;
            let d = db::write(&mut db, |c| {
                engine.ingest_burst(c, &m, book.as_ref(), &signal.rows, t, false)
            })?;
            *reasons.entry(d.reason).or_default() += 1;
            if d.reason == "盘口过期" || db::flag(&db, &format!("lock:{}", m.id))? {
                gaps += 1;
                break;
            }
            if let Some(hash) = d.intent {
                let i = Intent::by_hash(&db, &hash)?.context("模拟订单缺失")?;
                fees = fees.plus(i.expected.fee)?;
                orders.push(json!({"side":i.side,"outcome":i.dir,"gross_usdt":i.filled.cash,
                  "shares":i.filled.qty,"fee_usdt_equivalent":i.expected.fee,"average":i.expected.avg,
                  "slippage":i.slippage,"impact":i.expected.impact,"decision_ms":t}));
            }
        }
        let status = if gaps > 0 {
            "insufficient"
        } else if orders.is_empty() {
            "no_order"
        } else {
            "simulated"
        };
        let pnl = if status == "simulated" {
            // Settlement is intentionally unavailable during all decision steps.
            db::write(&mut db, |c| {
                orders::settle(c, &cfg, self.market, self.winner, last)
            })?;
            Some(Portfolio::load(&db, &cfg, last)?.cash.diff(cfg.cash))
        } else {
            None
        };
        Ok(
            json!({"extra_delay_ms":delay,"confirmations":confirmations,"status":status,
            "net_usdt_after_settlement":pnl,"estimated_fees_usdt":(gaps==0).then_some(fees),
            "reasons":reasons,"orders":if gaps>0 {vec![]}else{orders}}),
        )
    }
}

pub fn compare(path: &Path, cfg: &Config, w: &Watchlist, requested: Option<&str>) -> Result<Value> {
    if let Some(id) = requested {
        ensure!(
            id.parse::<u64>()
                .is_ok_and(|n| n != 0 && n.to_string() == id),
            "请使用真实数字市场 ID"
        );
    }
    if !path.is_file() {
        return Ok(insufficient(
            requested,
            "没有本地模拟账本。先在联网模拟模式采集完整场次。",
        ));
    }
    let mut archive = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    let c = archive.transaction()?;
    ensure!(!db::flag(&c, "live")?, "只分析模拟数据");
    let selected=match requested{
        Some(id)=>Some(id.to_owned()),
        None=>c.query_row("SELECT d.market FROM decisions d JOIN kv k ON k.key='winner:'||d.market ORDER BY d.rowid DESC LIMIT 1",[],|r|r.get(0)).optional()?
    };
    let Some(id) = selected.as_deref() else {
        return Ok(insufficient(
            None,
            "没有完整的已结算场次，历史样本缺真实盘口及到达时间。",
        ));
    };
    let gap = |reason: &str| Ok::<_, anyhow::Error>(insufficient(Some(id), reason));
    let Some(m) = db::get::<Market>(&c, &format!("market_meta:{id}"))? else {
        return gap("缺少历史场次参数。");
    };
    let Some(winner) = db::get::<Direction>(&c, &format!("winner:{id}"))? else {
        return gap("缺少已核验的结算结果。");
    };
    m.validate()?;
    if m.id != id || m.asset != cfg.asset || m.seconds != cfg.seconds || now() < m.end {
        return gap("标的、周期或结算时间不符合配置。");
    }
    if db::flag(&c, "reorg")?
        || db::flag(&c, &format!("lock:{id}"))?
        || db::pending(&c, Some(id))?
        || db::get::<Head>(&c, "head")?.is_none_or(|h| h.time < m.end)
        || db::get::<i64>(&c, "first_snapshot")?.is_none_or(|t| t >= m.start)
    {
        return gap("首个快照过晚、链上确认不全，或该市场仍有未决状态。");
    }
    let complete:bool=c.query_row("SELECT EXISTS(SELECT 1 FROM totals WHERE market=?1) AND NOT EXISTS(SELECT 1 FROM totals WHERE market=?1 AND (chain_qty!=rest_qty OR checked=0)) AND EXISTS(SELECT 1 FROM books WHERE market=?1) AND EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='market_frames')",[id],|r|r.get(0))?;
    if !complete {
        return gap("缺少真实盘口、当时市场参数或完整的双源数量核对。");
    }
    let Some(trades) = inputs(&c, &m, w)? else {
        return gap("有历史补漏或观察时钟回退，无法还原完整实时顺序。");
    };
    if trades.is_empty() {
        return gap("该场次没有目标成交。");
    }
    let study = Study {
        source: &c,
        market: &m,
        winner,
        trades,
    };
    let mut rows = Vec::new();
    for ms in DELAYS {
        for n in [1, 2] {
            rows.push(study.scenario(cfg, w, ms, n)?);
        }
    }
    let any = rows.iter().any(|r| r["status"] == "simulated");
    Ok(
        json!({"market":id,"status":if any{"simulated"}else{"insufficient"},
        "scope":"单场次离线估算，额外延迟从原决策时间开始。无跨场资金占用或排队撮合建模。",
        "decision_count":study.trades.len(),"scenarios":rows}),
    )
}

/// Delay grid (ms) required for causal copy-trading sensitivity analysis.
pub const SWEEP_DELAYS_MS: [i64; 9] = [0, 50, 100, 200, 300, 500, 1000, 2000, 3000];
/// Chase-allowance grid in USDT price delta (0, 0.5, 1, 1.5, 2, 3 cents).
pub const SWEEP_CHASE_CENTS: [(&str, u128); 6] = [
    ("0¢", 0),
    ("0.5¢", 5_000_000_000_000_000),
    ("1¢", 10_000_000_000_000_000),
    ("1.5¢", 15_000_000_000_000_000),
    ("2¢", 20_000_000_000_000_000),
    ("3¢", 30_000_000_000_000_000),
];

#[derive(Clone)]
struct SweepSpec {
    label: String,
    delay_ms: i64,
    chase: crate::units::Amount,
    ratio: crate::units::Amount,
    fixed: crate::units::Amount,
    confirmations: usize,
    instant_follow: bool,
    expiry_ms: i64,
    sell_batch_ms: u64,
    exact_tick_recovery: bool,
    dynamic_shrink: bool,
    min_fill_ratio: crate::units::Amount,
    limit_wait_ms: u32,
    max_adds: u32,
    add_min_interval_ms: u32,
    add_no_raise_avg_cost: bool,
    copy_mode: crate::risk::CopyMode,
    sizing_mode: crate::risk::SizingMode,
    max_balance_pct: crate::units::Amount,
    max_chase_pct: crate::units::Amount,
    requote_on_zero_fill: bool,
}

impl SweepSpec {
    fn from_cfg(label: String, cfg: &Config) -> Self {
        Self {
            label,
            delay_ms: 0,
            chase: cfg.chase,
            ratio: cfg.ratio,
            fixed: cfg.fixed,
            confirmations: cfg.confirmations,
            instant_follow: false,
            expiry_ms: cfg.expiry,
            sell_batch_ms: cfg.sell_batch_ms,
            exact_tick_recovery: false,
            dynamic_shrink: false,
            min_fill_ratio: ZERO,
            limit_wait_ms: 0,
            max_adds: 0,
            add_min_interval_ms: 0,
            add_no_raise_avg_cost: false,
            copy_mode: crate::risk::CopyMode::SingleLeader,
            sizing_mode: crate::risk::SizingMode::TargetCash,
            max_balance_pct: ZERO,
            max_chase_pct: ZERO,
            requote_on_zero_fill: false,
        }
    }
}

#[derive(Default)]
struct SweepAgg {
    markets: usize,
    simulated: usize,
    insufficient: usize,
    no_order: usize,
    wins: usize,
    losses: usize,
    orders: usize,
    buys: usize,
    adds: usize,
    sells: usize,
    active_buy_signals: usize,
    net_wei: i128,
    peak_wei: i128,
    max_drawdown_wei: i128,
    fees: crate::units::Amount,
    slippage_sum_wei: i128,
    slippage_samples: usize,
    precision_boundary_hits: usize,
    risk_blocks: usize,
    skipped_reasons: BTreeMap<String, u64>,
}

impl SweepAgg {
    fn record_pnl(&mut self, p: i128) {
        self.net_wei = self.net_wei.saturating_add(p);
        if self.net_wei > self.peak_wei {
            self.peak_wei = self.net_wei;
        }
        let dd = self.peak_wei.saturating_sub(self.net_wei);
        if dd > self.max_drawdown_wei {
            self.max_drawdown_wei = dd;
        }
        if p > 0 {
            self.wins += 1;
        } else if p < 0 {
            self.losses += 1;
        }
    }
    fn json(&self, label: &str) -> Value {
        let settled = self.wins + self.losses;
        let win_rate =
            (settled > 0).then(|| (self.wins as f64 * 1000.0 / settled as f64).round() / 10.0);
        let fill_rate_pct = (self.active_buy_signals > 0)
            .then(|| (self.buys as f64 * 1000.0 / self.active_buy_signals as f64).round() / 10.0);
        let avg_slippage_cents = (self.slippage_samples > 0).then(|| {
            let avg = self.slippage_sum_wei as f64 / self.slippage_samples as f64;
            ((avg / 1e16) * 100.0).round() / 100.0
        });
        json!({
            "label": label,
            "markets": self.markets,
            "simulated": self.simulated,
            "no_order": self.no_order,
            "insufficient": self.insufficient,
            "wins": self.wins,
            "losses": self.losses,
            "win_rate_pct": win_rate,
            "orders": self.orders,
            "buys": self.buys,
            "adds": self.adds,
            "sells": self.sells,
            "active_buy_signals": self.active_buy_signals,
            "effective_fill_rate_pct": fill_rate_pct,
            "avg_slippage_cents": avg_slippage_cents,
            "net_pnl_u": crate::review::money(self.net_wei),
            "max_drawdown_u": crate::units::short(crate::units::Amount(self.max_drawdown_wei.max(0) as u128)),
            "fees_u": crate::units::short(self.fees),
            "precision_boundary_hits": self.precision_boundary_hits,
            "risk_blocks": self.risk_blocks,
            "top_skips": self.skipped_reasons,
        })
    }
}

enum EvalSource<'a> {
    Archive(&'a Connection),
    Flat(&'a Book),
    Timeline(&'a [(i64, Book)]),
}

struct EvalOutcome {
    status: &'static str,
    pnl_wei: Option<i128>,
    fees: crate::units::Amount,
    buys: usize,
    adds: usize,
    sells: usize,
    active_buy_signals: usize,
    slippage_sum_wei: i128,
    slippage_samples: usize,
    precision_boundary_hits: usize,
    risk_blocks: usize,
    reasons: BTreeMap<String, u64>,
}

/// Loads all archived book snapshots in `(after_ms, up_to_ms]` strictly causally (`time_ms <= observed_ms <= up_to_ms`).
fn books_between(
    c: &Connection,
    id: &str,
    after_ms: i64,
    up_to_ms: i64,
) -> Result<Vec<(i64, Book)>> {
    let mut out = Vec::new();
    let mut q = c.prepare_cached(
        "SELECT observed_ms, snapshot FROM books WHERE market=?1 AND observed_ms>?2 AND observed_ms<=?3 AND time_ms<=observed_ms ORDER BY observed_ms ASC, time_ms ASC",
    )?;
    for row in q.query_map(params![id, after_ms, up_to_ms], |r| {
        Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?))
    })? {
        let (obs_ms, raw) = row?;
        if let Ok(book) = serde_json::from_str::<Book>(&raw)
            && (!book.bids.is_empty() || !book.asks.is_empty())
        {
            out.push((obs_ms, book));
        }
    }
    Ok(out)
}

fn eval_market_spec(
    source: EvalSource<'_>,
    market: &Market,
    winner: Direction,
    trades: &[Input],
    base_cfg: &Config,
    w: &Watchlist,
    spec: &SweepSpec,
) -> Result<EvalOutcome> {
    let mut cfg = base_cfg.clone();
    cfg.chase = spec.chase;
    cfg.ratio = spec.ratio;
    cfg.fixed = spec.fixed;
    cfg.confirmations = spec.confirmations;
    cfg.expiry = spec.expiry_ms;
    // Archive inputs keep their original sell-burst grouping (up to 250 ms span);
    // do not shrink `sell_batch_ms` below that span when replaying pre-grouped archive inputs.
    cfg.sell_batch_ms = if matches!(source, EvalSource::Archive(_)) {
        250
    } else {
        spec.sell_batch_ms
    };
    let engine = Engine::new(&cfg, w);
    let mut db = db::memory()?;
    let mut r = crate::risk::Risk::of(&cfg);
    r.instant_follow = spec.instant_follow;
    r.exact_tick_recovery = spec.exact_tick_recovery;
    r.dynamic_shrink = spec.dynamic_shrink;
    r.min_fill_ratio = spec.min_fill_ratio;
    r.limit_wait_ms = spec.limit_wait_ms;
    r.max_adds = spec.max_adds;
    r.add_min_interval_ms = spec.add_min_interval_ms;
    r.add_no_raise_avg_cost = spec.add_no_raise_avg_cost;
    r.copy_mode = spec.copy_mode;
    r.sizing_mode = spec.sizing_mode;
    r.max_balance_pct = spec.max_balance_pct;
    r.max_chase_pct = spec.max_chase_pct;
    r.requote_on_zero_fill = spec.requote_on_zero_fill;
    if spec.copy_mode == crate::risk::CopyMode::Quorum {
        r.confirmations = Some(spec.confirmations.max(2));
    }
    db::put(&db, "risk", &r)?;

    let mut fees = ZERO;
    let mut gaps = 0usize;
    let mut buys = 0usize;
    let mut adds = 0usize;
    let mut sells = 0usize;
    let mut active_buy_signals = 0usize;
    let mut slippage_sum_wei: i128 = 0;
    let mut slippage_samples = 0usize;
    let mut reasons: BTreeMap<String, u64> = BTreeMap::new();
    let mut last = market.end;
    let mut prev_book_cursor = i64::MIN;
    let mut seen_intents = BTreeSet::<String>::new();

    let mut collect_new_intents = |db: &Connection| -> Result<()> {
        let mut q = db.prepare_cached("SELECT hash, data FROM intents ORDER BY rowid ASC")?;
        for row in q.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))? {
            let (hash, raw) = row?;
            if !seen_intents.insert(hash) {
                continue;
            }
            let i: Intent = serde_json::from_str(&raw)?;
            fees = fees.plus(i.expected.fee)?;
            match i.side {
                crate::protocol::Side::Buy => {
                    buys += 1;
                    if i.is_add {
                        adds += 1;
                    }
                    if i.vwap > ZERO && i.expected.avg > ZERO {
                        let s = i128::try_from(i.expected.avg.0).unwrap_or(0)
                            - i128::try_from(i.vwap.0).unwrap_or(0);
                        slippage_sum_wei = slippage_sum_wei.saturating_add(s);
                        slippage_samples += 1;
                    }
                }
                crate::protocol::Side::Sell => sells += 1,
            }
        }
        Ok(())
    };

    for signal in trades {
        let t = signal
            .time
            .checked_add(spec.delay_ms)
            .context("延迟时间越界")?;
        last = last.max(t);
        if signal
            .rows
            .iter()
            .any(|(f, _, _)| f.side == crate::protocol::Side::Buy && f.taker)
        {
            active_buy_signals += 1;
        }
        if t >= market.end {
            *reasons.entry("已到期".into()).or_default() += 1;
            continue;
        }
        // Strictly causal chronological book interleaving for `limit_wait_ms > 0`:
        // replay only snapshots observed in `(prev_book_cursor, t]` with `book.time <= obs_ms <= t`.
        if spec.limit_wait_ms > 0 && prev_book_cursor > i64::MIN {
            match source {
                EvalSource::Archive(src) => {
                    for (obs_ms, b) in books_between(src, &market.id, prev_book_cursor, t)? {
                        if let Some(bm) = terms_at(src, market, obs_ms)?
                            && bm.valid_until >= obs_ms
                        {
                            db::write(&mut db, |c| {
                                let _ = engine.on_book_update(c, &bm, &b, obs_ms)?;
                                Ok(())
                            })?;
                        }
                    }
                }
                EvalSource::Timeline(tl) => {
                    for (obs_ms, b) in tl {
                        if *obs_ms > prev_book_cursor && *obs_ms <= t && b.time <= *obs_ms {
                            db::write(&mut db, |c| {
                                let _ = engine.on_book_update(c, market, b, *obs_ms)?;
                                Ok(())
                            })?;
                        }
                    }
                }
                EvalSource::Flat(_) => {}
            }
            db::write(&mut db, |c| {
                let _ = engine.expire_waits(c, t)?;
                Ok(())
            })?;
            collect_new_intents(&db)?;
        }
        prev_book_cursor = t;

        let (m, book) = match source {
            EvalSource::Archive(src) => {
                let Some(m) = terms_at(src, market, t)? else {
                    *reasons.entry("缺少当时的市场参数".into()).or_default() += 1;
                    gaps += 1;
                    break;
                };
                if m.valid_until < t {
                    *reasons.entry("当时市场暂停或参数过期".into()).or_default() += 1;
                    gaps += 1;
                    break;
                }
                let book = book_at(src, &m.id, t)?;
                (m, book)
            }
            EvalSource::Flat(b) => (
                market.clone(),
                Some(Book {
                    time: t,
                    bids: b.bids.clone(),
                    asks: b.asks.clone(),
                }),
            ),
            EvalSource::Timeline(tl) => {
                let latest = tl
                    .iter()
                    .rev()
                    .find(|(obs_ms, b)| *obs_ms <= t && b.time <= t)
                    .map(|(_, b)| b.clone());
                (market.clone(), latest)
            }
        };
        let d = db::write(&mut db, |c| {
            engine.ingest_burst(c, &m, book.as_ref(), &signal.rows, t, false)
        })?;
        *reasons.entry(d.reason.to_owned()).or_default() += 1;
        if d.reason == "盘口过期" || db::flag(&db, &format!("lock:{}", m.id))? {
            gaps += 1;
            break;
        }
        collect_new_intents(&db)?;
    }

    // Drain any post-last-signal causal book updates within `limit_wait_ms` (never past `market.end`).
    if gaps == 0 && spec.limit_wait_ms > 0 && prev_book_cursor > i64::MIN {
        let horizon = prev_book_cursor
            .saturating_add(i64::from(spec.limit_wait_ms))
            .min(market.end);
        match source {
            EvalSource::Archive(src) => {
                for (obs_ms, b) in books_between(src, &market.id, prev_book_cursor, horizon)? {
                    if let Some(bm) = terms_at(src, market, obs_ms)?
                        && bm.valid_until >= obs_ms
                    {
                        db::write(&mut db, |c| {
                            let _ = engine.on_book_update(c, &bm, &b, obs_ms)?;
                            Ok(())
                        })?;
                    }
                }
            }
            EvalSource::Timeline(tl) => {
                for (obs_ms, b) in tl {
                    if *obs_ms > prev_book_cursor && *obs_ms <= horizon && b.time <= *obs_ms {
                        db::write(&mut db, |c| {
                            let _ = engine.on_book_update(c, market, b, *obs_ms)?;
                            Ok(())
                        })?;
                    }
                }
            }
            EvalSource::Flat(_) => {}
        }
        db::write(&mut db, |c| {
            let _ = engine.expire_waits(c, horizon.saturating_add(1))?;
            Ok(())
        })?;
        collect_new_intents(&db)?;
    }

    let mut precision_boundary_hits = 0usize;
    let mut risk_blocks = 0usize;
    {
        let mut q = db.prepare_cached("SELECT value FROM kv WHERE key>'diag:' AND key<'diag;'")?;
        for row in q.query_map([], |r| r.get::<_, String>(0))? {
            if let Ok(diag) = serde_json::from_str::<crate::engine::DecisionDiag>(&row?) {
                if diag.precision_boundary_hit {
                    precision_boundary_hits += 1;
                }
                if diag.cause_code.starts_with("RISK_")
                    || matches!(
                        diag.cause_code.as_str(),
                        "WALLET_COOLDOWN"
                            | "CASH_INSUFFICIENT"
                            | "MAX_ORDER_CAP"
                            | "MAX_MARKET_CAP"
                            | "MAX_MARKETS_CAP"
                            | "DAILY_LOSS_CAP"
                            | "ZERO_BUDGET"
                            | "WALLET_MARKET_CAP"
                            | "WALLET_DAILY_CAP"
                            | "DAILY_LOSS_LIMIT"
                            | "WALLET_DAILY_LOSS"
                            | "INSUFFICIENT_CASH"
                            | "MAX_MARKETS"
                            | "MARKET_CAP"
                            | "ORDER_CAP"
                    )
                {
                    risk_blocks += 1;
                }
            }
        }
    }

    let status = if gaps > 0 {
        "insufficient"
    } else if buys + sells == 0 {
        "no_order"
    } else {
        "simulated"
    };
    let pnl_wei = if status == "simulated" {
        db::write(&mut db, |c| orders::settle(c, &cfg, market, winner, last))?;
        let end_cash = Portfolio::load(&db, &cfg, last)?.cash;
        let diff = if end_cash >= cfg.cash {
            i128::try_from(end_cash.0 - cfg.cash.0).unwrap_or(i128::MAX)
        } else {
            -i128::try_from(cfg.cash.0 - end_cash.0).unwrap_or(i128::MAX)
        };
        Some(diff)
    } else {
        None
    };
    Ok(EvalOutcome {
        status,
        pnl_wei,
        fees,
        buys,
        adds,
        sells,
        active_buy_signals,
        slippage_sum_wei,
        slippage_samples,
        precision_boundary_hits,
        risk_blocks,
        reasons,
    })
}

fn default_sweep_specs(
    cfg: &Config,
    include_sell_batch: bool,
) -> Vec<(&'static str, Vec<SweepSpec>)> {
    let base = |label: String| SweepSpec::from_cfg(label, cfg);
    let delays = SWEEP_DELAYS_MS
        .into_iter()
        .map(|d| {
            let mut s = base(format!("{d}ms"));
            s.delay_ms = d;
            s
        })
        .collect();
    let chases = SWEEP_CHASE_CENTS
        .into_iter()
        .map(|(lbl, wei)| {
            let mut s = base(lbl.into());
            s.chase = crate::units::Amount(wei);
            s
        })
        .collect();
    let modes = vec![
        {
            let mut s = base("固定金额·单账号".into());
            s.ratio = ZERO;
            s.confirmations = 1;
            s
        },
        {
            let mut s = base("固定金额·双账号确认".into());
            s.ratio = ZERO;
            s.confirmations = 2;
            s
        },
        {
            let mut s = base("比例 10%·单账号".into());
            s.ratio = crate::units::Amount(100_000_000_000_000_000);
            s.confirmations = 1;
            s
        },
        {
            let mut s = base("比例 5%·单账号".into());
            s.ratio = crate::units::Amount(50_000_000_000_000_000);
            s.confirmations = 1;
            s
        },
        {
            let mut s = base("即时跟单(0U门槛)".into());
            s.instant_follow = true;
            s
        },
        {
            let mut s = base("原门槛(3s/500U)".into());
            s.instant_follow = false;
            s
        },
    ];
    let mut timing = vec![
        {
            let mut s = base("有效期 5s".into());
            s.expiry_ms = 5_000;
            s
        },
        {
            let mut s = base("有效期 15s".into());
            s.expiry_ms = 15_000;
            s
        },
        {
            let mut s = base("有效期 30s".into());
            s.expiry_ms = 30_000;
            s
        },
    ];
    if include_sell_batch {
        timing.extend([
            {
                let mut s = base("卖单合并 0ms".into());
                s.sell_batch_ms = 0;
                s
            },
            {
                let mut s = base("卖单合并 100ms".into());
                s.sell_batch_ms = 100;
                s
            },
            {
                let mut s = base("卖单合并 250ms".into());
                s.sell_batch_ms = 250;
                s
            },
        ]);
    }
    vec![
        ("delay_ms", delays),
        ("chase_cents", chases),
        ("mode", modes),
        ("timing", timing),
    ]
}

/// Builds the 14-group (A–N) strictly causal comparative strategy matrix (Item 42).
fn matrix_a_to_n_specs(cfg: &Config) -> Vec<SweepSpec> {
    let base = |label: &str| {
        let mut s = SweepSpec::from_cfg(label.to_owned(), cfg);
        s.instant_follow = true;
        if s.ratio == ZERO {
            s.ratio = crate::units::Amount(100_000_000_000_000_000); // 10%
        }
        s
    };
    vec![
        base("A · 基准（默认严格关闭所有实验开关）"),
        {
            let mut s = base("B · 单笔精确跳档还原");
            s.exact_tick_recovery = true;
            s
        },
        {
            let mut s = base("C · 动态缩单 ≥ 80%");
            s.dynamic_shrink = true;
            s.min_fill_ratio = crate::units::Amount(800_000_000_000_000_000);
            s
        },
        {
            let mut s = base("D · 动态缩单 ≥ 50%");
            s.dynamic_shrink = true;
            s.min_fill_ratio = crate::units::Amount(500_000_000_000_000_000);
            s
        },
        {
            let mut s = base("E · 动态缩单 ≥ 40%");
            s.dynamic_shrink = true;
            s.min_fill_ratio = crate::units::Amount(400_000_000_000_000_000);
            s
        },
        {
            let mut s = base("F · 动态缩单 ≥ 30%");
            s.dynamic_shrink = true;
            s.min_fill_ratio = crate::units::Amount(300_000_000_000_000_000);
            s
        },
        {
            let mut s = base("G · 限价回落短等 250ms");
            s.limit_wait_ms = 250;
            s
        },
        {
            let mut s = base("H · 限价回落短等 500ms");
            s.limit_wait_ms = 500;
            s
        },
        {
            let mut s = base("I · 限价回落短等 1000ms");
            s.limit_wait_ms = 1000;
            s
        },
        {
            let mut s = base("J · 同向加仓 ≤ 1 次 + 护栏");
            s.max_adds = 1;
            s.add_min_interval_ms = 3_000;
            s.add_no_raise_avg_cost = true;
            s
        },
        {
            let mut s = base("K · 按目标份额比例 (TargetShares)");
            s.sizing_mode = crate::risk::SizingMode::TargetShares;
            s
        },
        {
            let mut s = base("L · 按余额比例 + 单笔 ≤ 余额 10%");
            s.sizing_mode = crate::risk::SizingMode::Balance;
            s.max_balance_pct = crate::units::Amount(100_000_000_000_000_000);
            s
        },
        {
            let mut s = base("M · 多地址独立跟单 (Independent)");
            s.copy_mode = crate::risk::CopyMode::Independent;
            s
        },
        {
            let mut s = base("N · 双钱包同向确认 (Quorum=2) + 精确还原");
            s.copy_mode = crate::risk::CopyMode::Quorum;
            s.confirmations = 2;
            s.exact_tick_recovery = true;
            s
        },
    ]
}

/// Timestamped fill burst `(observed_ms, [(fill, log, seen_ms)])` for causal timeline replay.
pub type TimelineSignal = (i64, Vec<(Fill, Log, i64)>);

/// Timeline market input for strictly causal Matrix A–N evaluation across chronological book series.
pub struct TimelineMarket {
    pub market: Market,
    pub winner: Direction,
    pub books: Vec<(i64, Book)>,
    pub signals: Vec<TimelineSignal>,
}

/// Runs the 14-group (A–N) strictly causal strategy matrix against one or more chronological
/// `(market, books, signals)` series. Never peeks at books observed after the decision timestamp.
pub fn matrix_timeline(markets: &[TimelineMarket], cfg: &Config, w: &Watchlist) -> Result<Value> {
    let specs = matrix_a_to_n_specs(cfg);
    let mut rows = Vec::with_capacity(specs.len());
    for spec in specs {
        let mut agg = SweepAgg::default();
        for tm in markets {
            agg.markets += 1;
            let mut sorted_books = tm.books.clone();
            sorted_books.sort_by_key(|(obs_ms, b)| (*obs_ms, b.time));
            let trades: Vec<Input> = tm
                .signals
                .iter()
                .map(|(time, rows)| Input {
                    time: *time,
                    rows: rows.clone(),
                })
                .collect();
            let out = eval_market_spec(
                EvalSource::Timeline(&sorted_books),
                &tm.market,
                tm.winner,
                &trades,
                cfg,
                w,
                &spec,
            )?;
            agg.active_buy_signals += out.active_buy_signals;
            agg.precision_boundary_hits += out.precision_boundary_hits;
            agg.risk_blocks += out.risk_blocks;
            agg.slippage_sum_wei = agg.slippage_sum_wei.saturating_add(out.slippage_sum_wei);
            agg.slippage_samples += out.slippage_samples;
            match out.status {
                "simulated" => {
                    agg.simulated += 1;
                    if let Some(p) = out.pnl_wei {
                        agg.record_pnl(p);
                    }
                    agg.fees = agg.fees.plus(out.fees)?;
                    agg.buys += out.buys;
                    agg.adds += out.adds;
                    agg.sells += out.sells;
                    agg.orders += out.buys + out.sells;
                }
                "no_order" => agg.no_order += 1,
                _ => agg.insufficient += 1,
            }
            for (k, v) in out.reasons {
                if k != "BUY" && k != "SELL" {
                    *agg.skipped_reasons.entry(k).or_default() += v;
                }
            }
        }
        rows.push(agg.json(&spec.label));
    }
    Ok(json!({
        "status": "ok",
        "markets_count": markets.len(),
        "causal_guarantee": "严格因果：所有盘口、限价短等与信号回放均只使用 observed_ms <= t 的历史快照，严禁未来数据。",
        "matrix": rows,
    }))
}

/// Strictly causal sensitivity sweep over every complete settled market in a read-only
/// paper archive, with automatic chronological in-sample / out-of-sample split when N >= 4.
pub fn sweep_archive(path: &Path, cfg: &Config, w: &Watchlist) -> Result<Value> {
    if !path.is_file() {
        return Ok(json!({
            "status": "insufficient",
            "reason": "没有本地模拟账本，无法执行多场次因果回放敏感性分析。",
            "markets_count": 0,
            "out_of_sample": {"available": false, "reason": "无历史场次数据"},
            "groups": {}
        }));
    }
    let mut archive = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    let c = archive.transaction()?;
    ensure!(!db::flag(&c, "live")?, "只分析模拟数据");
    if db::flag(&c, "reorg")? {
        return Ok(json!({
            "status": "insufficient",
            "reason": "账本存在未核对的链重组，不能用于因果回放分析。",
            "markets_count": 0,
            "out_of_sample": {"available": false, "reason": "存在链重组"},
            "groups": {}
        }));
    }
    let head = db::get::<Head>(&c, "head")?;
    let first_snap = db::get::<i64>(&c, "first_snapshot")?;
    let mut ids = Vec::<String>::new();
    {
        let mut q = c.prepare(
            "SELECT substr(key,8) FROM kv WHERE key>'winner:' AND key<'winner;' ORDER BY key",
        )?;
        for row in q.query_map([], |r| r.get::<_, String>(0))? {
            ids.push(row?);
        }
    }
    let mut eligible = Vec::<(Market, Direction, Vec<Input>)>::new();
    for id in ids {
        let Some(m) = db::get::<Market>(&c, &format!("market_meta:{id}"))? else {
            continue;
        };
        let Some(winner) = db::get::<Direction>(&c, &format!("winner:{id}"))? else {
            continue;
        };
        if m.validate().is_err()
            || m.id != id
            || m.asset != cfg.asset
            || m.seconds != cfg.seconds
            || now() < m.end
            || db::flag(&c, &format!("lock:{id}"))?
            || db::pending(&c, Some(&id))?
            || head.as_ref().is_none_or(|h| h.time < m.end)
            || first_snap.is_none_or(|t| t >= m.start)
        {
            continue;
        }
        let complete: bool = c.query_row(
            "SELECT EXISTS(SELECT 1 FROM totals WHERE market=?1) AND NOT EXISTS(SELECT 1 FROM totals WHERE market=?1 AND (chain_qty!=rest_qty OR checked=0)) AND EXISTS(SELECT 1 FROM books WHERE market=?1) AND EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='market_frames')",
            [&id],
            |r| r.get(0),
        )?;
        if !complete {
            continue;
        }
        let Some(trades) = inputs(&c, &m, w)? else {
            continue;
        };
        if !trades.is_empty() {
            eligible.push((m, winner, trades));
        }
    }
    eligible.sort_by_key(|(m, _, _)| m.start);
    if eligible.is_empty() {
        return Ok(json!({
            "status": "insufficient",
            "reason": "账本中没有满足完整盘口、参数与双源核对条件的已结算场次。",
            "markets_count": 0,
            "out_of_sample": {"available": false, "reason": "样本场次为 0"},
            "groups": {}
        }));
    }
    let run_set = |slice: &[(Market, Direction, Vec<Input>)]| -> Result<(Value, usize)> {
        let mut groups = serde_json::Map::new();
        let mut max_simulated = 0usize;
        let mut spec_groups = default_sweep_specs(cfg, false);
        spec_groups.push(("matrix_a_to_n", matrix_a_to_n_specs(cfg)));
        for (name, specs) in spec_groups {
            let mut rows = Vec::with_capacity(specs.len());
            for spec in specs {
                let mut agg = SweepAgg::default();
                for (m, winner, trades) in slice {
                    agg.markets += 1;
                    let out = eval_market_spec(
                        EvalSource::Archive(&c),
                        m,
                        *winner,
                        trades,
                        cfg,
                        w,
                        &spec,
                    )?;
                    agg.active_buy_signals += out.active_buy_signals;
                    agg.precision_boundary_hits += out.precision_boundary_hits;
                    agg.risk_blocks += out.risk_blocks;
                    agg.slippage_sum_wei =
                        agg.slippage_sum_wei.saturating_add(out.slippage_sum_wei);
                    agg.slippage_samples += out.slippage_samples;
                    match out.status {
                        "simulated" => {
                            agg.simulated += 1;
                            if let Some(p) = out.pnl_wei {
                                agg.record_pnl(p);
                            }
                            agg.fees = agg.fees.plus(out.fees)?;
                            agg.buys += out.buys;
                            agg.adds += out.adds;
                            agg.sells += out.sells;
                            agg.orders += out.buys + out.sells;
                        }
                        "no_order" => agg.no_order += 1,
                        _ => agg.insufficient += 1,
                    }
                    for (k, v) in out.reasons {
                        if k != "BUY" && k != "SELL" {
                            *agg.skipped_reasons.entry(k).or_default() += v;
                        }
                    }
                }
                max_simulated = max_simulated.max(agg.simulated);
                rows.push(agg.json(&spec.label));
            }
            groups.insert(name.to_owned(), Value::Array(rows));
        }
        Ok((Value::Object(groups), max_simulated))
    };
    let (all_groups, _) = run_set(&eligible)?;
    let oos = if eligible.len() >= 4 {
        let mid = eligible.len() / 2;
        let (train, train_sim) = run_set(&eligible[..mid])?;
        let (test, test_sim) = run_set(&eligible[mid..])?;
        if train_sim > 0 && test_sim > 0 {
            json!({
                "available": true,
                "train_markets": mid,
                "test_markets": eligible.len() - mid,
                "train": train,
                "test": test,
            })
        } else {
            json!({
                "available": false,
                "reason": "样本内或样本外有效成交场次为 0，无法构成有效样本外验证。",
                "train_markets": mid,
                "test_markets": eligible.len() - mid,
                "train": train,
                "test": test,
            })
        }
    } else {
        json!({
            "available": false,
            "reason": format!("完整已结算场次仅 {} 期（需至少 4 期才能切分样本内外），以下结果仅供参考，不得据此自动调参。", eligible.len()),
        })
    };
    Ok(json!({
        "status": "ok",
        "markets_count": eligible.len(),
        "causal_guarantee": "严格因果：所有盘口、市场费率参数和信号仅取决策时刻 <= t 的历史快照，严禁未来数据。",
        "out_of_sample": oos,
        "groups": all_groups,
    }))
}

/// Runs the full causal sensitivity sweep on the repository's real historical on-chain fill
/// fixture paired with the explicitly synthetic `simulation.json` book. Explicitly annotates
/// the N=1 synthetic-book limitation so no result is ever misrepresented as live backtest proof.
pub fn sweep_fixture(
    root: &Path,
    sim: &crate::replay::Simulation,
    cfg: &Config,
    w: &Watchlist,
    winner: Direction,
) -> Result<Value> {
    let market = sim.market(root)?;
    let file = std::fs::File::open(root.join("orderfilled.jsonl"))?;
    let reader = std::io::BufReader::new(file);
    let mut entries = std::io::BufRead::lines(reader)
        .map(|line| {
            let raw: Log = serde_json::from_str(&line?)?;
            let fill = raw.decode(&market)?;
            let observed = fill.time;
            Ok((fill, raw, observed))
        })
        .collect::<Result<Vec<_>>>()?;
    entries.sort_by_key(|(f, _, _)| (f.block, f.index));
    let flat = Book {
        time: market.start,
        bids: vec![(sim.yes_bid(), sim.depth())],
        asks: vec![(sim.yes_ask(), sim.depth())],
    };
    let build_inputs = |sell_batch_ms: u64| -> Vec<Input> {
        let mut out = Vec::new();
        let mut start = 0;
        while start < entries.len() {
            let (f, _, seen) = &entries[start];
            let mut end = start + 1;
            let delay = if f.side == crate::protocol::Side::Sell {
                sell_batch_ms as i64
            } else {
                0
            };
            if delay > 0 {
                while let Some((next, _, stamp)) = entries.get(end) {
                    if next.side != crate::protocol::Side::Sell
                        || next.hash != f.hash
                        || next.wallet != f.wallet
                        || next.taker != f.taker
                        || next.dir != f.dir
                        || stamp - seen > delay
                    {
                        break;
                    }
                    end += 1;
                }
            }
            let time = entries
                .get(end)
                .map_or(seen + delay, |r| (seen + delay).min(r.2));
            out.push(Input {
                time,
                rows: entries[start..end].to_vec(),
            });
            start = end;
        }
        out
    };
    let mut groups = serde_json::Map::new();
    let mut spec_groups = default_sweep_specs(cfg, true);
    spec_groups.push(("matrix_a_to_n", matrix_a_to_n_specs(cfg)));
    for (name, specs) in spec_groups {
        let mut rows = Vec::with_capacity(specs.len());
        for spec in specs {
            let trades = build_inputs(spec.sell_batch_ms);
            let mut agg = SweepAgg {
                markets: 1,
                ..Default::default()
            };
            let out = eval_market_spec(
                EvalSource::Flat(&flat),
                &market,
                winner,
                &trades,
                cfg,
                w,
                &spec,
            )?;
            agg.active_buy_signals += out.active_buy_signals;
            agg.precision_boundary_hits += out.precision_boundary_hits;
            agg.risk_blocks += out.risk_blocks;
            agg.slippage_sum_wei = agg.slippage_sum_wei.saturating_add(out.slippage_sum_wei);
            agg.slippage_samples += out.slippage_samples;
            match out.status {
                "simulated" => agg.simulated += 1,
                "no_order" => agg.no_order += 1,
                _ => agg.insufficient += 1,
            }
            if let Some(p) = out.pnl_wei {
                agg.record_pnl(p);
            }
            agg.fees = agg.fees.plus(out.fees)?;
            agg.buys += out.buys;
            agg.adds += out.adds;
            agg.sells += out.sells;
            agg.orders += out.buys + out.sells;
            for (k, v) in out.reasons {
                *agg.skipped_reasons.entry(k).or_default() += v;
            }
            rows.push(agg.json(&spec.label));
        }
        groups.insert(name.to_owned(), Value::Array(rows));
    }
    Ok(json!({
        "status": "synthetic_fixture_only",
        "market": market.id,
        "assumed_winner": winner,
        "markets_count": 1,
        "limitation": "仓库样本仅包含 1 个真实链上成交场次（977 笔成交）配合成静态盘口（bid=0.50/ask=0.51/depth=500），无法反映真实延迟下盘口价差衰减，且无法做样本外验证；实盘调参需先在本地采集至少 4 个以上完整已结算场次后运行 compare --sweep。",
        "out_of_sample": {"available": false, "reason": "样本场次仅 1 期（合成静态盘口）"},
        "groups": groups,
    }))
}

#[cfg(test)]
mod tests;
