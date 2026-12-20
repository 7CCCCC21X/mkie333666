//! Paper execution against visible depth. No wallet, signer, allowance change or order API.
use crate::{
    config::Config,
    db,
    protocol::{Book, Direction, Fill, MIN_SHARES, Market, Protocol, Side, keccak},
    review,
    risk::Risk,
    units::{Amount, ONE, ZERO, beijing_day, now},
};
use anyhow::{Context, Result, ensure};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::BTreeMap;

/// The alert sent when a market the bot traded settles: what the round made.
pub const REVIEW: &str = "本期复盘";

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct Quote {
    pub qty: Amount,
    pub cash: Amount,
    pub fee: Amount,
    pub fee_in_received_asset: Amount,
    pub avg: Amount,
    pub worst: Amount,
    pub impact: String,
    pub full: bool,
}
/// For a buy, budget is cash. For a sell, it is strategy-owned net shares.
/// All fee estimates are rounded against the strategy independently at each level.
pub fn quote(
    m: &Market,
    b: &Book,
    dir: Direction,
    side: Side,
    budget: Amount,
    limit: Amount,
) -> Result<Quote> {
    let levels = b.levels(dir, side)?;
    let mut q = Quote::default();
    let best = levels.first().map(|r| r.0).unwrap_or(ZERO);
    for (price, size) in levels {
        ensure!(price.0.is_multiple_of(m.tick()), "报价不符合市场精度");
        let buy = side == Side::Buy;
        if (buy && price > limit) || (!buy && price < limit) {
            break;
        }
        let take = if buy {
            budget.minus(q.cash)?.ratio(ONE, price)?
        } else {
            budget.minus(q.qty)?
        }
        .min(size);
        if take == ZERO {
            break;
        }
        let gross = if buy {
            take.ceil_ratio(price, ONE)?
        } else {
            take.cost(price)?
        };
        if gross == ZERO {
            break;
        }
        let mut rate = ONE.ratio(Amount(m.fee_rate_bps as u128), Amount(10000))?;
        for _ in 0..m.fee_exponent {
            rate = rate
                .ceil_ratio(price, ONE)?
                .ceil_ratio(ONE.minus(price)?, ONE)?;
        }
        let (fee, received_fee) = if m.protocol == Protocol::Predict {
            // Predict v2: both buyer and seller pay `rate * (p*(1-p))^exp * shares` in USDT.
            let f = take.ceil_ratio(rate, ONE)?;
            (f, f)
        } else if m.fee_exponent == 0 {
            // Legacy flat fee when fee_exponent == 0: `rate` of value (USDT) / `rate` of shares.
            let f_usdt = gross.ceil_ratio(rate, ONE)?;
            let f_recv = if buy {
                take.ceil_ratio(rate, ONE)?
            } else {
                f_usdt
            };
            (f_usdt, f_recv)
        } else {
            let fee = take.ceil_ratio(rate, ONE)?;
            let received_fee = if buy {
                fee.ceil_ratio(ONE, price)?
            } else {
                fee
            };
            (fee, received_fee)
        };
        q.qty = q.qty.plus(take)?;
        q.cash = q.cash.plus(gross)?;
        q.fee = q.fee.plus(fee)?;
        q.fee_in_received_asset = q.fee_in_received_asset.plus(received_fee)?;
        q.worst = price;
    }
    if q.qty > ZERO {
        q.avg = q.cash.ratio(ONE, q.qty)?;
        q.impact = q.avg.diff(best);
        q.full = if side == Side::Buy {
            q.cash == budget
        } else {
            q.qty == budget
        };
    }
    Ok(q)
}

/// Normalizes cumulative fill updates for one order hash into exact non-overlapping deltas
/// and tracks proportional copy shares using floor-of-cumulative arithmetic so repeated or
/// multi-chunk fills (`30, 30, 80, 100` @ `10%` -> exact `10`) never double-count or drift.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct OrderFillTracker {
    pub cumulative_source: Amount,
    pub cumulative_copied: Amount,
}
impl OrderFillTracker {
    /// Applies a cumulative source quantity report and returns `(delta_source, delta_copy)`.
    /// Stale or duplicate reports (`cumulative <= self.cumulative_source`) return `(ZERO, ZERO)`.
    pub fn apply_cumulative(
        &mut self,
        cumulative: Amount,
        ratio: Amount,
    ) -> Result<(Amount, Amount)> {
        if cumulative <= self.cumulative_source {
            return Ok((ZERO, ZERO));
        }
        let delta_source = cumulative.minus(self.cumulative_source)?;
        let target_copy = cumulative.cost(ratio)?;
        let delta_copy = target_copy.saturating_sub(self.cumulative_copied);
        let next_copied = self.cumulative_copied.plus(delta_copy)?;
        self.cumulative_source = cumulative;
        self.cumulative_copied = next_copied;
        Ok((delta_source, delta_copy))
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Position {
    pub leader: String,
    pub dir: Direction,
    pub qty: Amount,
    pub basis: Amount,
    pub spent: Amount,
    pub opens: u32,
    pub sold: bool,
    pub seq: u32,
    #[serde(default)]
    pub leg_cost: Amount,
    #[serde(default)]
    pub leg_proceeds: Amount,
}
/// Live execution wallet's last confirmed on-chain USDT balance, if known.
pub fn live_cash(c: &Connection) -> Result<Option<Amount>> {
    Ok(db::get::<serde_json::Value>(c, "execution_cash")?
        .and_then(|v| v.as_str().and_then(|x| x.parse::<Amount>().ok())))
}

fn read_unredeemed_raw(c: &Connection) -> Result<Amount> {
    let mut total = db::get::<Amount>(c, "unredeemed_pending")?.unwrap_or(ZERO);
    // Backwards compatibility with ledgers written before `unredeemed_pending` replaced `unredeemed:*`.
    let mut q =
        c.prepare_cached("SELECT value FROM kv WHERE key>'unredeemed:' AND key<'unredeemed;'")?;
    for raw in q.query_map([], |r| r.get::<_, String>(0))? {
        let raw = raw?;
        if let Ok(a) = serde_json::from_str::<Amount>(&raw) {
            total = total.plus(a)?;
        }
    }
    Ok(total)
}

fn read_baseline(c: &Connection) -> Result<Option<i128>> {
    if let Some(s) = db::get::<String>(c, "live_cash_baseline")?
        && let Ok(v) = s.parse::<i128>()
    {
        return Ok(Some(v));
    }
    Ok(db::get::<Amount>(c, "unredeemed_ref_cash")?.and_then(|a| i128::try_from(a.0).ok()))
}

fn write_baseline(c: &Connection, baseline: i128) -> Result<()> {
    c.execute("DELETE FROM kv WHERE key='unredeemed_ref_cash'", [])?;
    db::put(c, "live_cash_baseline", &baseline.to_string())
}

fn write_unredeemed_pending(c: &Connection, pending: Amount) -> Result<()> {
    c.execute(
        "DELETE FROM kv WHERE key>'unredeemed:' AND key<'unredeemed;'",
        [],
    )?;
    if pending == ZERO {
        c.execute("DELETE FROM kv WHERE key='unredeemed_pending'", [])?;
    } else {
        db::put(c, "unredeemed_pending", &pending)?;
    }
    Ok(())
}

/// Estimates live winning payouts that have settled on Predict.fun but have not yet arrived
/// as redeemed USDT in `current_cash`. Automatically nets off any wallet cash gain above
/// `live_cash_baseline` so return % stays stable across any order of trades and redemptions.
pub fn live_unredeemed(c: &Connection, current_cash: Amount) -> Result<Amount> {
    let total = read_unredeemed_raw(c)?;
    if total == ZERO {
        return Ok(ZERO);
    }
    let now_i = i128::try_from(current_cash.0).unwrap_or(i128::MAX);
    let baseline = read_baseline(c)?.unwrap_or(now_i);
    let gained = Amount(now_i.saturating_sub(baseline).max(0) as u128);
    Ok(total.saturating_sub(gained))
}

/// Folds any already-received redemption gains up to `current_cash` into `unredeemed_pending`
/// and advances `live_cash_baseline` by the exact portion consumed, so neither partial
/// redemptions nor redemptions arriving before `settle()` ever distort live equity.
pub fn reconcile_unredeemed(
    c: &Connection,
    current_cash: Amount,
    has_open_positions: bool,
) -> Result<()> {
    let now_i = i128::try_from(current_cash.0).unwrap_or(i128::MAX);
    let total = read_unredeemed_raw(c)?;
    if total > ZERO {
        let baseline = read_baseline(c)?.unwrap_or(now_i);
        let gained = Amount(now_i.saturating_sub(baseline).max(0) as u128);
        let consumed = gained.min(total);
        let rem = total.saturating_sub(consumed);
        let next_base = if rem == ZERO && !has_open_positions {
            now_i
        } else {
            baseline.saturating_add(i128::try_from(consumed.0).unwrap_or(i128::MAX))
        };
        write_unredeemed_pending(c, rem)?;
        write_baseline(c, next_base)?;
    } else if !has_open_positions {
        write_baseline(c, now_i)?;
    }
    Ok(())
}

/// Sums USDT capital reserved by unresolved (`PENDING` / `UNKNOWN`) BUY intents so concurrent
/// triggers across targets or markets can never over-commit cash, market caps, or loss limits.
pub fn pending_buy_exposure(c: &Connection) -> Result<(Amount, BTreeMap<String, Amount>)> {
    let mut total = ZERO;
    let mut by_market: BTreeMap<String, Amount> = BTreeMap::new();
    let mut q =
        c.prepare_cached("SELECT data FROM intents WHERE status IN ('UNKNOWN','PENDING')")?;
    for row in q.query_map([], |r| r.get::<_, String>(0))? {
        let i: Intent = serde_json::from_str(&row?)?;
        if i.side == Side::Buy {
            // Remaining unbooked exposure of this open buy intent (including USDT buyer fee on Predict v2).
            let cap = if i.fee_in_cash {
                i.requested.plus(i.fee_hold.max(i.expected.fee))?
            } else {
                i.requested
            };
            let spent = if i.fee_in_cash {
                i.filled.cash.plus(i.filled.fee_asset)?
            } else {
                i.filled.cash
            };
            let rem = cap.saturating_sub(spent);
            if rem > ZERO {
                total = total.plus(rem)?;
                let entry = by_market.entry(i.market).or_insert(ZERO);
                *entry = entry.plus(rem)?;
            }
        }
    }
    Ok((total, by_market))
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Portfolio {
    pub cash: Amount,
    pub day: i64,
    pub loss: Amount,
    pub positions: std::collections::BTreeMap<String, Position>,
    #[serde(skip)]
    live: bool,
}
impl Portfolio {
    pub fn load(c: &Connection, cfg: &Config, time: i64) -> Result<Self> {
        let day = beijing_day(time);
        let live = db::flag(c, "live")?;
        let mut p = match db::get::<Self>(c, "portfolio")? {
            Some(p) => p,
            // Nothing booked yet: live uses real wallet cash; paper uses configured capital.
            None => Self {
                cash: if live {
                    live_cash(c)?.unwrap_or(ZERO)
                } else {
                    db::get(c, "capital")?.unwrap_or(cfg.cash)
                },
                loss: ZERO,
                day,
                positions: Default::default(),
                live,
            },
        };
        p.live = live;
        // In live mode there is no separate virtual strategy capital cap: the execution wallet's
        // confirmed on-chain USDT balance is directly spendable whenever no fill is awaiting sync.
        if live
            && !db::pending(c, None)?
            && !db::flag(c, "cash_dirty")?
            && let Some(wallet) = live_cash(c)?
        {
            p.cash = wallet;
        }
        if day > p.day {
            p.day = day;
            p.loss = ZERO;
        }
        Ok(p)
    }
    pub fn summary_for(&self, live: bool) -> String {
        let label = if live { "钱包余额" } else { "策略现金" };
        let mut text = format!("{label} {} U，今日已实现亏损 {} U", self.cash, self.loss);
        for (id, pos) in self.positions.iter().filter(|(_, p)| p.qty > ZERO) {
            text.push_str(&format!(
                "\n市场 {id}  {} {} 份，成本 {} U",
                pos.dir.cn(),
                pos.qty,
                pos.basis
            ));
        }
        text
    }
    pub fn summary(&self) -> String {
        self.summary_for(self.live)
    }
    pub fn save(&self, c: &Connection) -> Result<()> {
        let live = self.live || db::flag(c, "live")?;
        db::put(c, "portfolio", self)?;
        db::put(c, "portfolio_summary", &self.summary_for(live))
    }
    /// Like `check_open`, also accounting for USDT and market slots already reserved by
    /// `PENDING`/`UNKNOWN` BUY intents in `c` so concurrent entries never exceed limits.
    pub fn check_open_in(
        &self,
        c: &Connection,
        risk: &Risk,
        id: &str,
        budget: Amount,
    ) -> Result<Option<(&'static str, String)>> {
        self.check_open_with_fee(c, risk, id, budget, ZERO)
    }
    /// Like `check_open_in`, also including an extra USDT fee charged on top of `budget`
    /// (Predict v2 BUY taker fee) against free cash, market cap, and daily loss limits.
    pub fn check_open_with_fee(
        &self,
        c: &Connection,
        risk: &Risk,
        id: &str,
        budget: Amount,
        extra_fee: Amount,
    ) -> Result<Option<(&'static str, String)>> {
        let (pending_total, pending_by_market) = pending_buy_exposure(c)?;
        self.check_open_reserved(
            risk,
            id,
            budget,
            extra_fee,
            pending_total,
            &pending_by_market,
        )
    }
    /// Returns `Ok(None)` when `budget` fits every cash and risk limit, or
    /// `Ok(Some((reason, detail)))` naming the exact limit that rejected the entry.
    pub fn check_open(
        &self,
        risk: &Risk,
        id: &str,
        budget: Amount,
    ) -> Result<Option<(&'static str, String)>> {
        self.check_open_reserved(risk, id, budget, ZERO, ZERO, &BTreeMap::new())
    }
    fn check_open_reserved(
        &self,
        risk: &Risk,
        id: &str,
        budget: Amount,
        extra_fee: Amount,
        pending_total: Amount,
        pending_by_market: &BTreeMap<String, Amount>,
    ) -> Result<Option<(&'static str, String)>> {
        use crate::units::short;
        if budget == ZERO {
            return Ok(Some(("下单金额为 0", "计算出的下单金额为 0 U".into())));
        }
        let total_cost = budget.plus(extra_fee)?;
        let free_cash = self.cash.saturating_sub(pending_total);
        if total_cost > free_cash {
            let reason = if self.live {
                "钱包余额不足"
            } else {
                "策略现金不足"
            };
            return Ok(Some((
                reason,
                format!(
                    "{} {} U（在途预占 {} U），需要 {} U",
                    if self.live {
                        "钱包余额"
                    } else {
                        "策略现金"
                    },
                    short(self.cash),
                    short(pending_total),
                    short(total_cost)
                ),
            )));
        }
        if budget > risk.max_order {
            return Ok(Some((
                "单笔金额超限",
                format!(
                    "需 {} U，单笔上限 {} U",
                    short(budget),
                    short(risk.max_order)
                ),
            )));
        }
        let spent = self
            .positions
            .get(id)
            .map_or(ZERO, |p| p.spent)
            .plus(pending_by_market.get(id).copied().unwrap_or(ZERO))?;
        if spent.plus(total_cost)? > risk.max_market {
            return Ok(Some((
                "单场累计已满",
                format!(
                    "本场已买/预占 {} U + {} U 超过上限 {} U",
                    short(spent),
                    short(total_cost),
                    short(risk.max_market)
                ),
            )));
        }
        let mut open = self.positions.iter().filter(|(_, p)| p.qty >= MIN_SHARES);
        let active_held = open.clone().count();
        let pending_extra_markets = pending_by_market
            .keys()
            .filter(|mid| self.positions.get(*mid).is_none_or(|p| p.qty < MIN_SHARES))
            .count();
        let active = active_held + pending_extra_markets;
        if active >= risk.max_markets {
            return Ok(Some((
                "同时持仓已满",
                format!("当前已持仓/预占 {active} / {} 个市场", risk.max_markets),
            )));
        }
        let open_basis = open.try_fold(ZERO, |acc, (_, p)| acc.plus(p.basis))?;
        let worst = self
            .loss
            .plus(open_basis)?
            .plus(pending_total)?
            .plus(total_cost)?;
        if worst > risk.loss {
            return Ok(Some((
                "当日亏损额度不足",
                format!(
                    "今日已亏 {} U + 持仓/预占 {} U + 本单 {} U 超过上限 {} U",
                    short(self.loss),
                    short(open_basis.plus(pending_total)?),
                    short(total_cost),
                    short(risk.loss)
                ),
            )));
        }
        Ok(None)
    }
    pub fn can_open(&self, risk: &Risk, id: &str, budget: Amount) -> Result<bool> {
        Ok(self.check_open(risk, id, budget)?.is_none())
    }
    fn realize(&mut self, cost: Amount, credit: Amount) -> Result<()> {
        self.cash = self.cash.plus(credit)?;
        self.loss = self.loss.plus(cost)?.saturating_sub(credit);
        Ok(())
    }
    /// Live market settlement updates realized loss without adding unredeemed shares to cash;
    /// actual redeemed USDT becomes spendable as soon as the on-chain wallet check reads it.
    fn realize_loss_only(&mut self, cost: Amount, credit: Amount) -> Result<()> {
        self.loss = self.loss.plus(cost)?.saturating_sub(credit);
        Ok(())
    }
    /// A live sell keeps five significant digits, so selling a whole position leaves a
    /// rest behind. Under 0.01 share it can never be sold. It is booked as lost, so that
    /// the position closes and a reversal or the next market need not wait for settlement.
    fn write_off_leftover(&mut self, market: &str) -> Result<()> {
        if let Some(p) = self.positions.get_mut(market)
            && p.qty > ZERO
            && p.qty < MIN_SHARES
        {
            let basis = p.basis;
            p.qty = ZERO;
            p.basis = ZERO;
            self.realize(basis, ZERO)?;
        }
        Ok(())
    }
}
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum Status {
    Unknown,
    Pending,
    Filled,
    PartialCancelled,
    Cancelled,
    Failed,
}
impl Status {
    fn name(self) -> &'static str {
        match self {
            Self::Unknown => "UNKNOWN",
            Self::Pending => "PENDING",
            Self::Filled => "FILLED",
            Self::PartialCancelled => "PARTIAL_CANCELLED",
            Self::Cancelled => "CANCELLED",
            Self::Failed => "FAILED",
        }
    }
    fn open(self) -> bool {
        matches!(self, Self::Unknown | Self::Pending)
    }
}
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct Receipt {
    pub cash: Amount,
    pub qty: Amount,
    pub fee_asset: Amount,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Intent {
    pub id: String,
    pub hash: String,
    pub market: String,
    pub source: String,
    pub leader: String,
    pub dir: Direction,
    pub side: Side,
    pub seq: u32,
    pub target_qty: Amount,
    pub requested: Amount,
    pub limit: Amount,
    pub vwap: Amount,
    pub slippage: String,
    pub expected: Quote,
    pub status: Status,
    pub filled: Receipt,
    /// The fewest and most shares a complete live buy may give, when not exactly the
    /// plan's: the signed minimum, and the upper share bound including price improvement.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shares: Option<(Amount, Amount)>,
    /// True when `filled.fee_asset` is denominated in USDT collateral rather than outcome shares
    /// (always true for sells and for Predict v2 buys; false for legacy CTF buys).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub fee_in_cash: bool,
    /// Conservative USDT fee hold reserved on Predict v2 BUY intents (`predict_max_fee`).
    #[serde(default)]
    pub fee_hold: Amount,
}
impl Intent {
    pub fn plan(
        f: &Fill,
        seq: u32,
        requested: Amount,
        limit: Amount,
        vwap: Amount,
        q: Quote,
    ) -> Self {
        let id = format!("cluster:{}:{seq}", f.market);
        let hash = keccak(format!("paper:{id}:{}", f.id));
        Self {
            id,
            hash,
            market: f.market.clone(),
            source: f.id.clone(),
            leader: f.wallet.clone(),
            dir: f.dir,
            side: f.side,
            seq,
            target_qty: f.qty,
            requested,
            limit,
            vwap,
            slippage: q.avg.diff(vwap),
            expected: q,
            status: Status::Pending,
            filled: Receipt::default(),
            shares: None,
            fee_in_cash: f.fee_in_cash || f.side == Side::Sell,
            fee_hold: ZERO,
        }
    }
    pub fn receipt(&self) -> Receipt {
        Receipt {
            cash: self.expected.cash,
            qty: self.expected.qty,
            fee_asset: self.expected.fee_in_received_asset,
        }
    }
    pub fn reserve(&self, c: &Connection) -> Result<bool> {
        if db::flag(c, "emergency")?
            || db::pending(c, Some(&self.market))?
            || self.side == Side::Buy && (db::flag(c, "pause")? || db::pending(c, None)?)
        {
            return Ok(false);
        }
        let inserted = c
            .prepare_cached("INSERT INTO intents VALUES (?,?,?,?,?,?) ON CONFLICT DO NOTHING")?
            .execute(params![
                self.id,
                self.hash,
                self.market,
                self.status.name(),
                self.source,
                serde_json::to_string(self)?
            ])?;
        Ok(inserted == 1)
    }
    pub fn by_hash(c: &Connection, hash: &str) -> Result<Option<Self>> {
        let data = c
            .prepare_cached("SELECT data FROM intents WHERE hash=?")?
            .query_row([hash], |r| r.get::<_, String>(0))
            .optional()?;
        data.map(|s| Ok(serde_json::from_str(&s)?)).transpose()
    }
}

/// Apply *cumulative* callbacks in a write transaction. A stale callback cannot manufacture a fill.
pub fn reconcile(
    c: &Connection,
    cfg: &Config,
    hash: &str,
    status: Status,
    r: Receipt,
    time: i64,
) -> Result<Amount> {
    let mut intent = Intent::by_hash(c, hash)?.context("不属于本策略的订单")?;
    if !intent.status.open() {
        return Ok(ZERO);
    }
    let prev = &intent.filled;
    // Out-of-order stale or duplicate cumulative callback while still open: ignore idempotently.
    if status.open()
        && (r.qty < prev.qty
            || r.cash < prev.cash
            || r.fee_asset < prev.fee_asset
            || (status == intent.status
                && r.qty == prev.qty
                && r.cash == prev.cash
                && r.fee_asset == prev.fee_asset))
    {
        return Ok(ZERO);
    }
    let delta = r.qty.minus(prev.qty)?;
    let cash = r.cash.minus(prev.cash)?;
    let fee = r.fee_asset.minus(prev.fee_asset)?;
    let (least, most) = intent
        .shares
        .unwrap_or((intent.expected.qty, intent.expected.qty));
    ensure!(r.qty <= most, "累计成交超过委托份额");
    ensure!(
        status != Status::Filled || r.qty >= least,
        "不完整的成交回报"
    );
    ensure!(
        !matches!(status, Status::Failed | Status::Cancelled) || r.qty == ZERO,
        "已成交部分不能直接标记为失败或未成交撤单"
    );
    ensure!(
        (delta > ZERO && cash > ZERO) || (delta == ZERO && cash == ZERO && fee == ZERO),
        "回报缺少相应的成交增量"
    );
    let live = db::flag(c, "live")?;
    let mut portfolio = Portfolio::load(c, cfg, time)?;
    let mut closed_round: Option<(String, Amount, Amount)> = None;
    if delta > ZERO {
        // Second defense against double-deduction: if the latest on-chain wallet snapshot
        // was already taken at or after this fill's confirmed block height, its balance
        // already reflects this fill's USDT movement.
        let already_in_wallet = live
            && db::get::<u64>(c, "execution_cash_height")?
                .zip(db::get::<u64>(
                    c,
                    &format!("proof_height:{}", intent.market),
                )?)
                .is_some_and(|(cash_h, proof_h)| cash_h >= proof_h);
        if live
            && !already_in_wallet
            && prev.qty == ZERO
            && !db::flag(c, "cash_dirty")?
            && let Some(wallet) = live_cash(c)?
        {
            portfolio.cash = wallet;
        }
        match intent.side {
            Side::Buy => {
                if prev.qty == ZERO {
                    // A ledger from before leftovers were written off can still hold one.
                    portfolio.write_off_leftover(&intent.market)?;
                }
                let (net_shares, total_cash) = if intent.fee_in_cash {
                    // Predict v2 buy: buyer receives full shares and pays fee in USDT on top.
                    ensure!(
                        r.cash <= intent.requested
                            && r.cash <= r.qty.ceil_ratio(intent.limit, ONE)?,
                        "买入超限"
                    );
                    (delta, cash.plus(fee)?)
                } else {
                    // Legacy CTF buy: fee is deducted from received outcome shares.
                    ensure!(
                        r.cash <= intent.requested
                            && r.cash <= r.qty.ceil_ratio(intent.limit, ONE)?
                            && delta > fee,
                        "买入超限"
                    );
                    (delta.minus(fee)?, cash)
                };
                let has_other_open = portfolio
                    .positions
                    .iter()
                    .any(|(mid, pos)| mid != &intent.market && pos.qty >= MIN_SHARES);
                let pre_cash = if live {
                    if already_in_wallet {
                        live_cash(c)?.unwrap_or(portfolio.cash).plus(total_cash)?
                    } else {
                        portfolio.cash
                    }
                } else {
                    ZERO
                };
                let p = portfolio
                    .positions
                    .entry(intent.market.clone())
                    .or_insert_with(|| Position {
                        leader: intent.leader.clone(),
                        dir: intent.dir,
                        qty: ZERO,
                        basis: ZERO,
                        spent: ZERO,
                        opens: 0,
                        sold: false,
                        seq: 0,
                        leg_cost: ZERO,
                        leg_proceeds: ZERO,
                    });
                ensure!(p.leader == intent.leader, "跟随账号不匹配");
                if prev.qty == ZERO {
                    ensure!(p.qty == ZERO, "已有策略敞口");
                    p.opens += 1;
                    p.dir = intent.dir;
                    p.sold = false;
                    p.leg_cost = ZERO;
                    p.leg_proceeds = ZERO;
                }
                ensure!(p.dir == intent.dir, "不能混合不同方向的持仓");
                p.qty = p.qty.plus(net_shares)?;
                p.basis = p.basis.plus(total_cash)?;
                p.spent = p.spent.plus(total_cash)?;
                p.leg_cost = p.leg_cost.plus(total_cash)?;
                p.seq = intent.seq;
                if live {
                    if already_in_wallet {
                        if let Some(wallet) = live_cash(c)? {
                            portfolio.cash = wallet;
                        }
                    } else {
                        portfolio.cash = portfolio.cash.saturating_sub(total_cash);
                        db::put(c, "cash_dirty", &true)?;
                    }
                    let pre_i = i128::try_from(pre_cash.0).unwrap_or(i128::MAX);
                    let cash_i = i128::try_from(total_cash.0).unwrap_or(i128::MAX);
                    let base_before = if has_other_open || read_unredeemed_raw(c)? > ZERO {
                        read_baseline(c)?.unwrap_or(pre_i)
                    } else {
                        pre_i
                    };
                    write_baseline(c, base_before.saturating_sub(cash_i))?;
                } else {
                    portfolio.cash = portfolio.cash.minus(total_cash)?;
                }
            }
            Side::Sell => {
                ensure!(
                    r.qty <= intent.requested && r.cash >= r.qty.cost(intent.limit)? && fee < cash,
                    "卖出超限"
                );
                let net = cash.minus(fee)?;
                let pre_cash = if live {
                    if already_in_wallet {
                        live_cash(c)?.unwrap_or(portfolio.cash).saturating_sub(net)
                    } else {
                        portfolio.cash
                    }
                } else {
                    ZERO
                };
                let p = portfolio
                    .positions
                    .get_mut(&intent.market)
                    .context("无策略持仓")?;
                ensure!(
                    p.leader == intent.leader && p.dir == intent.dir && p.qty >= delta,
                    "不能卖出非策略净份额"
                );
                let cost = p.basis.ratio(delta, p.qty)?;
                if p.leg_cost == ZERO {
                    p.leg_cost = p.basis;
                }
                p.leg_proceeds = p.leg_proceeds.plus(net)?;
                p.qty = p.qty.minus(delta)?;
                p.basis = p.basis.minus(cost)?;
                p.sold = true;
                p.seq = intent.seq;
                if live && already_in_wallet {
                    portfolio.realize_loss_only(cost, net)?;
                    if let Some(wallet) = live_cash(c)? {
                        portfolio.cash = wallet;
                    }
                } else {
                    portfolio.realize(cost, net)?;
                    if live {
                        db::put(c, "cash_dirty", &true)?;
                    }
                }
                if live {
                    let pre_i = i128::try_from(pre_cash.0).unwrap_or(i128::MAX);
                    let net_i = i128::try_from(net.0).unwrap_or(i128::MAX);
                    let base_before = read_baseline(c)?.unwrap_or(pre_i);
                    write_baseline(c, base_before.saturating_add(net_i))?;
                }
            }
        }
    }
    // Only write off sub-minimum dust and close the round for streak accounting once a sell
    // reaches a terminal status (FILLED / PARTIAL_CANCELLED). Writing off during PENDING
    // partial fills would zero out the final fill's shares and reject its receipt.
    if intent.side == Side::Sell && matches!(status, Status::Filled | Status::PartialCancelled) {
        portfolio.write_off_leftover(&intent.market)?;
        if let Some(pos) = portfolio.positions.get_mut(&intent.market)
            && pos.qty == ZERO
            && pos.leg_cost > ZERO
        {
            closed_round = Some((pos.leader.clone(), pos.leg_cost, pos.leg_proceeds));
            pos.leg_cost = ZERO;
            pos.leg_proceeds = ZERO;
        }
    }
    if intent.side == Side::Buy && delta > ZERO {
        let key = format!("goal:{}:{}", intent.market, intent.dir);
        db::put(c, &key, &portfolio.positions[&intent.market].qty)?;
    }
    portfolio.save(c)?;
    if r.qty > ZERO {
        intent.slippage = r.cash.ratio(ONE, r.qty)?.diff(intent.vwap);
    }
    intent.status = status;
    intent.filled = r;
    c.prepare_cached("UPDATE intents SET status=?,data=? WHERE hash=?")?
        .execute(params![
            status.name(),
            serde_json::to_string(&intent)?,
            hash
        ])?;
    if let Some((leader, cost, net)) = closed_round {
        crate::risk::record_round_result(c, cfg, &leader, cost, net, time)?;
    }
    // A sell cut short by no more than a rest that was written off has nothing left to check.
    let exited = intent.side == Side::Sell
        && status == Status::PartialCancelled
        && portfolio
            .positions
            .get(&intent.market)
            .is_some_and(|p| p.qty == ZERO);
    if matches!(
        status,
        Status::Unknown | Status::Failed | Status::PartialCancelled
    ) && !exited
    {
        db::pause(
            c,
            hash,
            &format!(
                "{}，市场 {}，策略订单 {}，禁止重复提交，需核对剩余持仓",
                status.name(),
                intent.market,
                hash
            ),
        )?;
    }
    Ok(delta)
}
pub fn settle(
    c: &Connection,
    cfg: &Config,
    m: &Market,
    winner: Direction,
    time: i64,
) -> Result<()> {
    ensure!(
        time >= m.end && !db::pending(c, Some(&m.id))?,
        "不能结算未到期或在途的市场"
    );
    let key = format!("winner:{}", m.id);
    if let Some(existing) = db::get::<Direction>(c, &key)? {
        ensure!(existing == winner, "结算方向冲突");
        return Ok(());
    }
    let live = db::flag(c, "live")?;
    let mut p = Portfolio::load(c, cfg, time)?;
    let mut settled_outcome: Option<(String, Amount, Amount)> = None;
    if let Some(pos) = p.positions.get_mut(&m.id) {
        let paid = if pos.dir == winner { pos.qty } else { ZERO };
        let basis = pos.basis;
        let leader = pos.leader.clone();
        let round_cost = if pos.leg_cost > ZERO {
            pos.leg_cost
        } else {
            basis
        };
        let round_credit = pos.leg_proceeds.plus(paid)?;
        pos.qty = ZERO;
        pos.basis = ZERO;
        pos.leg_cost = ZERO;
        pos.leg_proceeds = ZERO;
        let has_other_open = p.positions.values().any(|x| x.qty >= MIN_SHARES);
        if live {
            p.realize_loss_only(basis, paid)?;
            let now_cash = if db::flag(c, "cash_dirty")? {
                p.cash
            } else {
                live_cash(c)?.unwrap_or(p.cash)
            };
            let now_i = i128::try_from(now_cash.0).unwrap_or(i128::MAX);
            let total = read_unredeemed_raw(c)?.plus(paid)?;
            let baseline = read_baseline(c)?.unwrap_or(now_i);
            let gained = Amount(now_i.saturating_sub(baseline).max(0) as u128);
            let consumed = gained.min(total);
            let rem = total.saturating_sub(consumed);
            let next_base = if rem == ZERO && !has_other_open {
                now_i
            } else {
                baseline.saturating_add(i128::try_from(consumed.0).unwrap_or(i128::MAX))
            };
            write_unredeemed_pending(c, rem)?;
            write_baseline(c, next_base)?;
        } else {
            p.realize(basis, paid)?;
        }
        p.save(c)?;
        if round_cost > ZERO {
            settled_outcome = Some((leader, round_cost, round_credit));
        }
    }
    if let Some((leader, cost, credit)) = settled_outcome {
        crate::risk::record_round_result(c, cfg, &leader, cost, credit, time)?;
    }
    db::put(c, &key, &winner)?;
    // Every market the bot traded gets its review, also one it left before the end.
    if let Some(body) = review::settled(c, cfg, &m.id)? {
        db::emit(c, &key, REVIEW, time, &body)?;
    }
    db::audit(
        c,
        "settled",
        json!({"market":m.id,"winner":winner,"reported":now()}),
    )
}
