//! Counterfactual paper replay of one settled, confirmed market. The archive
//! stays read-only. Fees, parameters and books come from the original clock.
use crate::{
    config::{Config, Watchlist},
    db,
    engine::{Engine, ExitWait, load_pending_exits},
    net::chain::recorded,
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
/// Whether the sale `signal` waits because the archive has no book for its moment. What
/// it would have brought cannot be told then.
fn sale_without_book(c: &Connection, signal: &Input) -> Result<bool> {
    let Some((sale, ..)) = signal.rows.last() else {
        return Ok(false);
    };
    Ok(load_pending_exits(c)?
        .iter()
        .any(|x| x.fill.id == sale.id && x.waiting == ExitWait::Book))
}
/// Until when a sale that waits now may still go out.
fn sales_until(c: &Connection, cfg: &Config) -> Result<Option<i64>> {
    Ok(load_pending_exits(c)?.iter().map(|x| x.deadline(cfg)).max())
}
/// Plays the books recorded in `(from, to]` to whatever waits in `engine`: a buy for its
/// price, a sale for bids it can go to. Returns the orders and when they were made.
fn play_books(
    db: &mut Connection,
    engine: &Engine,
    source: &EvalSource<'_>,
    market: &Market,
    from: i64,
    to: i64,
) -> Result<Vec<(String, i64)>> {
    let mut orders = Vec::new();
    let mut play = |m: &Market, b: &Book, t: i64| -> Result<()> {
        let made = db::write(db, |c| engine.on_book_update(c, m, b, t))?;
        orders.extend(made.into_iter().filter_map(|d| Some((d.intent?, t))));
        Ok(())
    };
    match source {
        EvalSource::Archive(src) => {
            for (seen, b) in books_between(src, &market.id, from, to)? {
                if let Some(m) = terms_at(src, market, seen)?
                    && m.valid_until >= seen
                {
                    play(&m, &b, seen)?;
                }
            }
        }
        EvalSource::Timeline(tl) => {
            for (seen, b) in *tl {
                if *seen > from && *seen <= to && b.time <= *seen {
                    play(market, b, *seen)?;
                }
            }
        }
        EvalSource::Flat(_) => {}
    }
    Ok(orders)
}
/// Ends the buys and sales that have waited too long at `t`.
fn end_waits(db: &mut Connection, engine: &Engine, t: i64) -> Result<()> {
    db::write(db, |c| {
        engine.expire_waits(c, t)?;
        engine.expire_pending_exits(c, t)?;
        Ok(())
    })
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
        let books = EvalSource::Archive(self.source);
        let mut order = |db: &Connection, hash: &str, t: i64| -> Result<()> {
            let i = Intent::by_hash(db, hash)?.context("模拟订单缺失")?;
            fees = fees.plus(i.expected.fee)?;
            orders.push(
                json!({"side":i.side,"outcome":i.dir,"gross_usdt":i.filled.cash,
              "shares":i.filled.qty,"fee_usdt_equivalent":i.expected.fee,"average":i.expected.avg,
              "slippage":i.slippage,"impact":i.expected.impact,"decision_ms":t}),
            );
            Ok(())
        };
        let mut previous = i64::MIN;
        for signal in &self.trades {
            let t = signal.time.checked_add(delay).context("延迟时间越界")?;
            last = last.max(t);
            if let Some(until) = sales_until(&db, &cfg)? {
                let until = until.min(t).min(self.market.end);
                for (hash, at) in
                    play_books(&mut db, &engine, &books, self.market, previous, until)?
                {
                    order(&db, &hash, at)?;
                }
                end_waits(&mut db, &engine, t)?;
            }
            previous = t;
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
            if d.reason == "盘口过期"
                || sale_without_book(&db, signal)?
                || db::flag(&db, &format!("lock:{}", m.id))?
            {
                gaps += 1;
                break;
            }
            if let Some(hash) = d.intent {
                order(&db, &hash, t)?;
            }
        }
        if gaps == 0
            && let Some(until) = sales_until(&db, &cfg)?
        {
            let until = until.min(self.market.end);
            for (hash, at) in play_books(&mut db, &engine, &books, self.market, previous, until)? {
                order(&db, &hash, at)?;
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
        || !recorded(&c, m.start, m.end)?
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
    capital: crate::units::Amount,
    max_order: crate::units::Amount,
    max_market: crate::units::Amount,
    max_markets: usize,
    loss: crate::units::Amount,
    total_loss: crate::units::Amount,
    trigger: Option<crate::units::Amount>,
    window_ms: Option<i64>,
    max_price: Option<crate::units::Amount>,
    max_loss_streak: u32,
    wallet_loss_streak: u32,
    wallet_cooldown_mins: u32,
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
    add_max_order: crate::units::Amount,
    add_cutoff_ms: u32,
    add_no_raise_avg_cost: bool,
    copy_mode: crate::risk::CopyMode,
    sizing_mode: crate::risk::SizingMode,
    max_balance_pct: crate::units::Amount,
    max_chase_pct: crate::units::Amount,
    requote_on_zero_fill: bool,
    allow_pre_round: bool,
    pre_round_secs: u32,
    pre_round_max_order: crate::units::Amount,
    pre_round_allow_add: bool,
    catchup_enabled: bool,
    catchup_max_age_ms: u32,
    catchup_max_order: crate::units::Amount,
    net_continuous_add: bool,
    small_fill_accumulate: bool,
    allow_manual_takeover: bool,
    net_deviation_alert_bps: u32,
    wallet_rules: BTreeMap<String, crate::risk::WalletRule>,
}

impl SweepSpec {
    /// Builds a strict baseline spec directly from `risk`, `cfg`, and `wallet_rules`, faithfully
    /// preserving EVERY configured field (`copy_mode`, `sizing_mode`, `max_balance_pct`,
    /// `max_chase_pct`, `add_max_order`, `add_cutoff_ms`, switches, and per-wallet rules — B11).
    fn from_risk_with_rules(
        label: String,
        cfg: &Config,
        risk: &crate::risk::Risk,
        wallet_rules: &BTreeMap<String, crate::risk::WalletRule>,
    ) -> Self {
        Self {
            label,
            delay_ms: 0,
            chase: cfg.chase,
            ratio: risk.ratio,
            fixed: risk.fixed,
            capital: risk.capital,
            max_order: risk.max_order,
            max_market: risk.max_market,
            max_markets: risk.max_markets,
            loss: risk.loss,
            total_loss: risk.total_loss,
            trigger: risk.trigger,
            window_ms: risk.window_ms,
            max_price: risk.max_price,
            max_loss_streak: risk.max_loss_streak,
            wallet_loss_streak: risk.wallet_loss_streak,
            wallet_cooldown_mins: risk.wallet_cooldown_mins,
            confirmations: risk.effective_confirmations(cfg),
            instant_follow: risk.instant_follow,
            expiry_ms: cfg.expiry,
            sell_batch_ms: cfg.sell_batch_ms,
            exact_tick_recovery: risk.exact_tick_recovery,
            dynamic_shrink: risk.dynamic_shrink,
            min_fill_ratio: risk.min_fill_ratio,
            limit_wait_ms: risk.limit_wait_ms,
            max_adds: risk.max_adds,
            add_min_interval_ms: risk.add_min_interval_ms,
            add_max_order: risk.add_max_order,
            add_cutoff_ms: risk.add_cutoff_ms,
            add_no_raise_avg_cost: risk.add_no_raise_avg_cost,
            copy_mode: risk.copy_mode,
            sizing_mode: risk.sizing_mode,
            max_balance_pct: risk.max_balance_pct,
            max_chase_pct: risk.max_chase_pct,
            requote_on_zero_fill: risk.requote_on_zero_fill,
            allow_pre_round: risk.allow_pre_round,
            pre_round_secs: risk.pre_round_secs,
            pre_round_max_order: risk.pre_round_max_order,
            pre_round_allow_add: risk.pre_round_allow_add,
            catchup_enabled: risk.catchup_enabled,
            catchup_max_age_ms: risk.catchup_max_age_ms,
            catchup_max_order: risk.catchup_max_order,
            net_continuous_add: risk.net_continuous_add,
            small_fill_accumulate: risk.small_fill_accumulate,
            allow_manual_takeover: risk.allow_manual_takeover,
            net_deviation_alert_bps: risk.net_deviation_alert_bps,
            wallet_rules: wallet_rules.clone(),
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
    ending_cash: Option<crate::units::Amount>,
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
    fn record_outcome(&mut self, out: EvalOutcome) -> Result<()> {
        self.active_buy_signals += out.active_buy_signals;
        self.precision_boundary_hits += out.precision_boundary_hits;
        self.risk_blocks += out.risk_blocks;
        self.slippage_sum_wei = self.slippage_sum_wei.saturating_add(out.slippage_sum_wei);
        self.slippage_samples += out.slippage_samples;
        if let Some(ec) = out.ending_cash {
            self.ending_cash = Some(ec);
        }
        match out.status {
            "simulated" => {
                self.simulated += 1;
                if let Some(p) = out.pnl_wei {
                    self.record_pnl(p);
                }
                self.fees = self.fees.plus(out.fees)?;
                self.buys += out.buys;
                self.adds += out.adds;
                self.sells += out.sells;
                self.orders += out.buys + out.sells;
            }
            "no_order" => self.no_order += 1,
            _ => self.insufficient += 1,
        }
        for (k, v) in out.reasons {
            if k != "BUY" && k != "SELL" {
                *self.skipped_reasons.entry(k).or_default() += v;
            }
        }
        Ok(())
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
            "ending_cash_u": self.ending_cash.map(crate::units::short),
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
    ending_cash: Option<crate::units::Amount>,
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

/// Initializes a single persistent `(Config, Engine, Connection)` simulation context for a
/// `SweepSpec` so multi-market studies carry cash, daily loss, and loss streaks across rounds (BUG 33).
fn init_spec_context(
    base_cfg: &Config,
    w: &Watchlist,
    spec: &SweepSpec,
    archive_mode: bool,
) -> Result<(Config, Engine, Connection)> {
    let mut cfg = base_cfg.clone();
    cfg.chase = spec.chase;
    cfg.ratio = spec.ratio;
    cfg.fixed = spec.fixed;
    cfg.cash = spec.capital;
    cfg.max_order = spec.max_order;
    cfg.max_market = spec.max_market;
    cfg.max_markets = spec.max_markets;
    cfg.loss = spec.loss;
    cfg.confirmations = spec.confirmations;
    cfg.expiry = spec.expiry_ms;
    // Archive inputs keep their original sell-burst grouping (up to 250 ms span);
    // do not shrink `sell_batch_ms` below that span when replaying pre-grouped archive inputs.
    cfg.sell_batch_ms = if archive_mode {
        250
    } else {
        spec.sell_batch_ms
    };
    let engine = Engine::new(&cfg, w);
    let db = db::memory()?;
    let mut r = crate::risk::Risk::of(&cfg);
    r.capital = spec.capital;
    r.fixed = spec.fixed;
    r.ratio = spec.ratio;
    r.max_order = spec.max_order;
    r.max_market = spec.max_market;
    r.max_markets = spec.max_markets;
    r.loss = spec.loss;
    r.total_loss = spec.total_loss;
    r.trigger = spec.trigger;
    r.window_ms = spec.window_ms;
    r.max_price = spec.max_price;
    r.max_loss_streak = spec.max_loss_streak;
    r.wallet_loss_streak = spec.wallet_loss_streak;
    r.wallet_cooldown_mins = spec.wallet_cooldown_mins;
    r.instant_follow = spec.instant_follow;
    r.exact_tick_recovery = spec.exact_tick_recovery;
    r.dynamic_shrink = spec.dynamic_shrink;
    r.min_fill_ratio = spec.min_fill_ratio;
    r.limit_wait_ms = spec.limit_wait_ms;
    r.max_adds = spec.max_adds;
    r.add_min_interval_ms = spec.add_min_interval_ms;
    r.add_max_order = spec.add_max_order;
    r.add_cutoff_ms = spec.add_cutoff_ms;
    r.add_no_raise_avg_cost = spec.add_no_raise_avg_cost;
    r.copy_mode = spec.copy_mode;
    r.sizing_mode = spec.sizing_mode;
    r.max_balance_pct = spec.max_balance_pct;
    r.max_chase_pct = spec.max_chase_pct;
    r.requote_on_zero_fill = spec.requote_on_zero_fill;
    r.allow_pre_round = spec.allow_pre_round;
    r.pre_round_secs = spec.pre_round_secs;
    r.pre_round_max_order = spec.pre_round_max_order;
    r.pre_round_allow_add = spec.pre_round_allow_add;
    r.catchup_enabled = spec.catchup_enabled;
    r.catchup_max_age_ms = spec.catchup_max_age_ms;
    r.catchup_max_order = spec.catchup_max_order;
    r.net_continuous_add = spec.net_continuous_add;
    r.small_fill_accumulate = spec.small_fill_accumulate;
    r.allow_manual_takeover = spec.allow_manual_takeover;
    r.net_deviation_alert_bps = spec.net_deviation_alert_bps;
    if spec.copy_mode == crate::risk::CopyMode::Quorum {
        r.confirmations = Some(spec.confirmations.max(2));
    }
    db::put(&db, "risk", &r)?;
    if !spec.wallet_rules.is_empty() {
        db::put(&db, "wallet_rules", &spec.wallet_rules)?;
    }
    Ok((cfg, engine, db))
}

#[allow(clippy::too_many_arguments)]
fn eval_market_spec_in(
    db: &mut Connection,
    engine: &Engine,
    cfg: &Config,
    source: EvalSource<'_>,
    market: &Market,
    winner: Direction,
    trades: &[Input],
    spec: &SweepSpec,
    seen_intents: &mut BTreeSet<String>,
    seen_diags: &mut BTreeSet<String>,
) -> Result<EvalOutcome> {
    let start_t = trades.first().map_or(market.start, |s| s.time);
    let cash_before = Portfolio::load(db, cfg, start_t)?.cash;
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
        // Strictly causal chronological book interleaving for `limit_wait_ms > 0` and for
        // sales that wait: replay only snapshots observed in `(prev_book_cursor, t]` with
        // `book.time <= obs_ms <= t`.
        let sales = sales_until(db, cfg)?;
        if prev_book_cursor > i64::MIN && (spec.limit_wait_ms > 0 || sales.is_some()) {
            let until = match sales {
                Some(until) if spec.limit_wait_ms == 0 => until.min(t),
                _ => t,
            };
            play_books(db, engine, &source, market, prev_book_cursor, until)?;
            end_waits(db, engine, t)?;
            collect_new_intents(db)?;
        }
        prev_book_cursor = t;

        let (m, book) = match &source {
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
        let d = db::write(db, |c| {
            engine.ingest_burst(c, &m, book.as_ref(), &signal.rows, t, false)
        })?;
        *reasons.entry(d.reason.to_owned()).or_default() += 1;
        if d.reason == "盘口过期"
            || sale_without_book(db, signal)?
            || db::flag(db, &format!("lock:{}", m.id))?
        {
            gaps += 1;
            break;
        }
        collect_new_intents(db)?;
    }

    // Drain any post-last-signal causal book updates within `limit_wait_ms`, and within the
    // time a sale may wait (never past `market.end`).
    let sales = sales_until(db, cfg)?;
    if gaps == 0 && prev_book_cursor > i64::MIN && (spec.limit_wait_ms > 0 || sales.is_some()) {
        let horizon = prev_book_cursor
            .saturating_add(i64::from(spec.limit_wait_ms))
            .max(sales.unwrap_or(i64::MIN))
            .min(market.end);
        play_books(db, engine, &source, market, prev_book_cursor, horizon)?;
        collect_new_intents(db)?;
    }
    // Always end what still waits at market end so waits never leak across markets. A sale
    // that never went out pauses opening, as in the running bot.
    let over = sales_until(db, cfg)?.map_or(market.end, |t| t.max(market.end));
    end_waits(db, engine, over.saturating_add(1))?;

    let mut precision_boundary_hits = 0usize;
    let mut risk_blocks = 0usize;
    {
        let mut q =
            db.prepare_cached("SELECT key, value FROM kv WHERE key>'diag:' AND key<'diag;'")?;
        for row in q.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))? {
            let (k, raw) = row?;
            if !seen_diags.insert(k) {
                continue;
            }
            if let Ok(diag) = serde_json::from_str::<crate::engine::DecisionDiag>(&raw) {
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
                            | "TOTAL_LOSS_CAP"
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
    if buys + sells > 0 {
        db::write(db, |c| orders::settle(c, cfg, market, winner, last))?;
    }
    let end_cash = Portfolio::load(db, cfg, last)?.cash;
    let pnl_wei = if status == "simulated" {
        let diff = if end_cash >= cash_before {
            i128::try_from(end_cash.0 - cash_before.0).unwrap_or(i128::MAX)
        } else {
            -i128::try_from(cash_before.0 - end_cash.0).unwrap_or(i128::MAX)
        };
        Some(diff)
    } else {
        None
    };
    Ok(EvalOutcome {
        status,
        pnl_wei,
        ending_cash: Some(end_cash),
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

fn eval_market_spec(
    source: EvalSource<'_>,
    market: &Market,
    winner: Direction,
    trades: &[Input],
    base_cfg: &Config,
    w: &Watchlist,
    spec: &SweepSpec,
) -> Result<EvalOutcome> {
    let (cfg, engine, mut db) =
        init_spec_context(base_cfg, w, spec, matches!(source, EvalSource::Archive(_)))?;
    let mut seen_intents = BTreeSet::new();
    let mut seen_diags = BTreeSet::new();
    eval_market_spec_in(
        &mut db,
        &engine,
        &cfg,
        source,
        market,
        winner,
        trades,
        spec,
        &mut seen_intents,
        &mut seen_diags,
    )
}

fn default_sweep_specs(
    cfg: &Config,
    base_risk: &crate::risk::Risk,
    wallet_rules: &BTreeMap<String, crate::risk::WalletRule>,
    include_sell_batch: bool,
) -> Vec<(&'static str, Vec<SweepSpec>)> {
    let base = |label: String| SweepSpec::from_risk_with_rules(label, cfg, base_risk, wallet_rules);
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
    let net_ratios: Vec<SweepSpec> = [
        ("净持仓 1%", 10_000_000_000_000_000u128),
        ("净持仓 2%", 20_000_000_000_000_000u128),
        ("净持仓 3%", 30_000_000_000_000_000u128),
        ("净持仓 5%", 50_000_000_000_000_000u128),
        ("净持仓 10%", 100_000_000_000_000_000u128),
    ]
    .into_iter()
    .map(|(lbl, wei)| {
        let mut s = base(lbl.into());
        s.sizing_mode = crate::risk::SizingMode::TargetNetPosition;
        s.ratio = crate::units::Amount(wei);
        s.net_continuous_add = true;
        s.confirmations = 1;
        s
    })
    .collect();
    vec![
        ("delay_ms", delays),
        ("chase_cents", chases),
        ("mode", modes),
        ("timing", timing),
        ("net_position_ratio", net_ratios),
    ]
}

/// Builds the 14-group (A–N) strictly causal comparative strategy matrix (Item 42).
/// B11: Group A faithfully replays the exact unmodified `base_risk`, `cfg`, and `wallet_rules`
/// without zeroing `copy_mode`, `sizing_mode`, `max_balance_pct`, `max_chase_pct`,
/// `add_max_order`, `add_cutoff_ms`, or per-wallet rules.
fn matrix_a_to_n_specs(
    cfg: &Config,
    base_risk: &crate::risk::Risk,
    wallet_rules: &BTreeMap<String, crate::risk::WalletRule>,
) -> Vec<SweepSpec> {
    let base = |label: &str| {
        SweepSpec::from_risk_with_rules(label.to_owned(), cfg, base_risk, wallet_rules)
    };
    vec![
        base("A · 基准（严格按当前配置）"),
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
            let mut s = base(if base_risk.ratio == ZERO {
                "K · 按目标份额比例 (TargetShares，基线固定故按 10% 演示)"
            } else {
                "K · 按目标份额比例 (TargetShares)"
            });
            s.sizing_mode = crate::risk::SizingMode::TargetShares;
            if s.ratio == ZERO {
                s.ratio = crate::units::Amount(100_000_000_000_000_000);
            }
            s
        },
        {
            let mut s = base(if base_risk.ratio == ZERO {
                "L · 按余额比例 + 单笔 ≤ 余额 10%（基线固定故按 10% 演示）"
            } else {
                "L · 按余额比例 + 单笔 ≤ 余额 10%"
            });
            s.sizing_mode = crate::risk::SizingMode::Balance;
            s.max_balance_pct = crate::units::Amount(100_000_000_000_000_000);
            if s.ratio == ZERO {
                s.ratio = crate::units::Amount(100_000_000_000_000_000);
            }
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

/// Builds the 4-group (O–R) strictly causal `TargetNetPosition` comparison matrix.
fn matrix_o_to_r_specs(
    cfg: &Config,
    base_risk: &crate::risk::Risk,
    wallet_rules: &BTreeMap<String, crate::risk::WalletRule>,
) -> Vec<SweepSpec> {
    let base = |label: &str| {
        let mut s = SweepSpec::from_risk_with_rules(label.to_owned(), cfg, base_risk, wallet_rules);
        s.sizing_mode = crate::risk::SizingMode::TargetNetPosition;
        s.ratio = crate::units::Amount(50_000_000_000_000_000); // 5% recommended default
        s.net_continuous_add = true;
        s
    };
    vec![
        base("O · 按目标实时净持仓 5%（连续加仓，不补旧漏单）"),
        {
            let mut s = base("P · 净持仓 5% + 漏单补齐（30秒，下次买入触发）");
            s.catchup_enabled = true;
            s.catchup_max_age_ms = 30_000;
            s
        },
        {
            let mut s = base("Q · 净持仓 5% + 漏单补齐 + 小额合并 + 动态缩单 ≥ 40%");
            s.catchup_enabled = true;
            s.catchup_max_age_ms = 30_000;
            s.small_fill_accumulate = true;
            s.dynamic_shrink = true;
            s.min_fill_ratio = crate::units::Amount(400_000_000_000_000_000);
            s
        },
        {
            let mut s = base("R · 净持仓 5% + 多地址独立跟单 (Independent) + 漏单补齐");
            s.copy_mode = crate::risk::CopyMode::Independent;
            s.catchup_enabled = true;
            s.catchup_max_age_ms = 30_000;
            s
        },
    ]
}

/// Timestamped fill burst `(observed_ms, [(fill, log, seen_ms)])` for causal timeline replay.
pub type TimelineSignal = (i64, Vec<(Fill, Log, i64)>);

/// Timeline market input for strictly causal Matrix A–N & O–R evaluation across chronological book series.
pub struct TimelineMarket {
    pub market: Market,
    pub winner: Direction,
    pub books: Vec<(i64, Book)>,
    pub signals: Vec<TimelineSignal>,
}

/// Runs the 14-group (A–N) + 4-group TargetNetPosition (O–R) strictly causal strategy matrix against
/// one or more chronological `(market, books, signals)` series using the exact unmodified
/// `Risk::of(cfg)` baseline (BUG 31) and a single continuous cross-market portfolio per group (BUG 33).
pub fn matrix_timeline(markets: &[TimelineMarket], cfg: &Config, w: &Watchlist) -> Result<Value> {
    let base_risk = crate::risk::Risk::of(cfg);
    matrix_timeline_with_profile(markets, cfg, &base_risk, &BTreeMap::new(), w)
}

/// Like `matrix_timeline`, taking an explicit baseline `Risk` (such as an archive's saved risk
/// profile or a user's live risk profile) without silently mutating `instant_follow` or `ratio`.
pub fn matrix_timeline_with_risk(
    markets: &[TimelineMarket],
    cfg: &Config,
    base_risk: &crate::risk::Risk,
    w: &Watchlist,
) -> Result<Value> {
    matrix_timeline_with_profile(markets, cfg, base_risk, &BTreeMap::new(), w)
}

/// Like `matrix_timeline_with_risk`, also preserving per-wallet `wallet_rules` in Group A and
/// derived sweep groups (`B11`).
pub fn matrix_timeline_with_profile(
    markets: &[TimelineMarket],
    cfg: &Config,
    base_risk: &crate::risk::Risk,
    wallet_rules: &BTreeMap<String, crate::risk::WalletRule>,
    w: &Watchlist,
) -> Result<Value> {
    type PreparedSeries<'a> = (&'a TimelineMarket, Vec<(i64, Book)>, Vec<Input>);
    let mut order: Vec<usize> = (0..markets.len()).collect();
    order.sort_by_key(|&i| markets[i].market.start);
    let prepared: Vec<PreparedSeries<'_>> = order
        .into_iter()
        .map(|i| {
            let tm = &markets[i];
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
            (tm, sorted_books, trades)
        })
        .collect();

    let eval_specs = |specs: Vec<SweepSpec>| -> Result<Vec<Value>> {
        let mut out_rows = Vec::with_capacity(specs.len());
        for spec in specs {
            let (spec_cfg, engine, mut db) = init_spec_context(cfg, w, &spec, false)?;
            let mut seen_intents = BTreeSet::new();
            let mut seen_diags = BTreeSet::new();
            let mut agg = SweepAgg::default();
            for (tm, sorted_books, trades) in &prepared {
                agg.markets += 1;
                let out = eval_market_spec_in(
                    &mut db,
                    &engine,
                    &spec_cfg,
                    EvalSource::Timeline(sorted_books),
                    &tm.market,
                    tm.winner,
                    trades,
                    &spec,
                    &mut seen_intents,
                    &mut seen_diags,
                )?;
                agg.record_outcome(out)?;
            }
            out_rows.push(agg.json(&spec.label));
        }
        Ok(out_rows)
    };
    let rows = eval_specs(matrix_a_to_n_specs(cfg, base_risk, wallet_rules))?;
    let net_rows = eval_specs(matrix_o_to_r_specs(cfg, base_risk, wallet_rules))?;
    let ratio_rows = eval_specs(
        default_sweep_specs(cfg, base_risk, wallet_rules, false)
            .into_iter()
            .find(|(k, _)| *k == "net_position_ratio")
            .map(|(_, v)| v)
            .unwrap_or_default(),
    )?;
    Ok(json!({
        "status": "ok",
        "markets_count": markets.len(),
        "continuous_portfolio": true,
        "baseline": {
            "instant_follow": base_risk.instant_follow,
            "ratio": base_risk.ratio,
            "fixed": base_risk.fixed,
            "copy_mode": base_risk.copy_mode.as_str(),
            "sizing_mode": base_risk.sizing_mode.as_str(),
            "max_balance_pct": base_risk.max_balance_pct,
            "max_chase_pct": base_risk.max_chase_pct,
            "add_max_order": base_risk.add_max_order,
            "add_cutoff_ms": base_risk.add_cutoff_ms,
            "max_adds": base_risk.max_adds,
            "net_continuous_add": base_risk.net_continuous_add,
            "wallet_rules_count": wallet_rules.len(),
            "trigger": base_risk.effective_trigger(cfg),
            "capital": base_risk.capital,
            "loss": base_risk.loss,
        },
        "causal_guarantee": "严格因果且连续资金账户：所有盘口、限价短等与信号回放均只使用 observed_ms <= t 的历史快照，跨场次连续延续现金、当日亏损与连亏状态，严禁未来数据。",
        "matrix": rows,
        "matrix_o_to_r": net_rows,
        "net_position_ratio_sweep": ratio_rows,
    }))
}

/// Strictly causal sensitivity sweep over every complete settled market in a read-only
/// paper archive, with continuous cross-market portfolio accounting (BUG 33) and automatic
/// chronological in-sample / out-of-sample split when N >= 4.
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
    let archive_risk = crate::risk::Risk::load(&c, cfg)?;
    let archive_wallet_rules = crate::risk::wallet_rules(&c)?;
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
            || !recorded(&c, m.start, m.end)?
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
        let mut spec_groups = default_sweep_specs(cfg, &archive_risk, &archive_wallet_rules, false);
        spec_groups.push((
            "matrix_a_to_n",
            matrix_a_to_n_specs(cfg, &archive_risk, &archive_wallet_rules),
        ));
        spec_groups.push((
            "matrix_o_to_r",
            matrix_o_to_r_specs(cfg, &archive_risk, &archive_wallet_rules),
        ));
        for (name, specs) in spec_groups {
            let mut rows = Vec::with_capacity(specs.len());
            for spec in specs {
                let (spec_cfg, engine, mut db) = init_spec_context(cfg, w, &spec, true)?;
                let mut seen_intents = BTreeSet::new();
                let mut seen_diags = BTreeSet::new();
                let mut agg = SweepAgg::default();
                for (m, winner, trades) in slice {
                    agg.markets += 1;
                    let out = eval_market_spec_in(
                        &mut db,
                        &engine,
                        &spec_cfg,
                        EvalSource::Archive(&c),
                        m,
                        *winner,
                        trades,
                        &spec,
                        &mut seen_intents,
                        &mut seen_diags,
                    )?;
                    agg.record_outcome(out)?;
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
        "continuous_portfolio": true,
        "baseline": {
            "instant_follow": archive_risk.instant_follow,
            "ratio": archive_risk.ratio,
            "fixed": archive_risk.fixed,
            "copy_mode": archive_risk.copy_mode.as_str(),
            "sizing_mode": archive_risk.sizing_mode.as_str(),
            "max_balance_pct": archive_risk.max_balance_pct,
            "max_chase_pct": archive_risk.max_chase_pct,
            "add_max_order": archive_risk.add_max_order,
            "add_cutoff_ms": archive_risk.add_cutoff_ms,
            "wallet_rules_count": archive_wallet_rules.len(),
        },
        "causal_guarantee": "严格因果且连续资金账户：所有盘口、市场费率参数和信号仅取决策时刻 <= t 的历史快照，跨场次连续延续现金、当日亏损与连亏状态，严禁未来数据。",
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
    let base_risk = crate::risk::Risk::of(cfg);
    let empty_rules = BTreeMap::new();
    let mut groups = serde_json::Map::new();
    let mut spec_groups = default_sweep_specs(cfg, &base_risk, &empty_rules, true);
    spec_groups.push((
        "matrix_a_to_n",
        matrix_a_to_n_specs(cfg, &base_risk, &empty_rules),
    ));
    spec_groups.push((
        "matrix_o_to_r",
        matrix_o_to_r_specs(cfg, &base_risk, &empty_rules),
    ));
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
            agg.record_outcome(out)?;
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
