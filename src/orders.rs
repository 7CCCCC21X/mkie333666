//! Paper execution against visible depth. No wallet, signer, allowance change or order API.
use crate::{
    config::Config,
    db,
    protocol::{Book, Direction, Fill, MIN_SHARES, Market, Protocol, Side, keccak},
    review,
    risk::{Risk, TotalLoss, WalletRule},
    units::{Amount, ONE, ZERO, beijing_day, now},
};
use anyhow::{Context, Result, ensure};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::{BTreeMap, btree_map::Entry};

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
/// For a buy, budget is cash (optionally capped at `max_shares` for TargetShares mode).
/// For a sell, budget is strategy-owned net shares.
/// All fee estimates are rounded against the strategy independently at each level.
pub fn quote(
    m: &Market,
    b: &Book,
    dir: Direction,
    side: Side,
    budget: Amount,
    limit: Amount,
) -> Result<Quote> {
    quote_capped(m, b, dir, side, budget, limit, None)
}

/// Like `quote`, optionally capping buy fill quantity at `max_shares` (TargetShares sizing mode).
pub fn quote_capped(
    m: &Market,
    b: &Book,
    dir: Direction,
    side: Side,
    budget: Amount,
    limit: Amount,
    max_shares: Option<Amount>,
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
        let mut take = if buy {
            budget.minus(q.cash)?.ratio(ONE, price)?
        } else {
            budget.minus(q.qty)?
        }
        .min(size);
        if buy && let Some(cap) = max_shares {
            let rem_shares = cap.saturating_sub(q.qty);
            take = take.min(rem_shares);
        }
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
            q.cash == budget || max_shares.is_some_and(|cap| cap > ZERO && q.qty >= cap)
        } else {
            q.qty == budget
        };
    }
    Ok(q)
}

/// Rounds a share quantity down to five significant digits (exact match to `signing::size_step`)
/// so dynamic-shrink coverage checks match the exact quantized order size sent to the venue (BUG 17).
pub fn quantize_5sig(qty: Amount) -> Amount {
    if qty == ZERO {
        return ZERO;
    }
    let step = 10u128.pow(qty.0.max(1).ilog10().saturating_sub(4));
    Amount(qty.0 / step * step)
}

/// Normalizes cumulative fill updates for one order hash into exact non-overlapping deltas
/// and tracks proportional copy shares using segmented floor-of-cumulative arithmetic so
/// constant-ratio multi-chunk fills (`30, 30, 80, 100` @ `10%` -> exact `10`) never drift,
/// while a mid-order ratio edit anchors a new segment and NEVER retroactively recalculates
/// earlier historical fills (A05).
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct OrderFillTracker {
    pub cumulative_source: Amount,
    pub cumulative_copied: Amount,
    #[serde(default, skip_serializing_if = "is_zero_amount")]
    pub segment_ratio: Amount,
    #[serde(default, skip_serializing_if = "is_zero_amount")]
    pub segment_base_source: Amount,
    #[serde(default, skip_serializing_if = "is_zero_amount")]
    pub segment_base_copied: Amount,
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
        if self.cumulative_source == ZERO {
            self.segment_ratio = ratio;
            self.segment_base_source = ZERO;
            self.segment_base_copied = ZERO;
        } else if self.segment_ratio != ratio {
            // Ratio changed mid-order (or legacy pre-segment row): lock prior fills into
            // the closed segment so only the new delta uses `ratio`.
            self.segment_base_source = self.cumulative_source;
            self.segment_base_copied = self.cumulative_copied;
            self.segment_ratio = ratio;
        }
        let delta_source = cumulative.minus(self.cumulative_source)?;
        let seg_source = cumulative.minus(self.segment_base_source)?;
        let seg_target_copy = seg_source.cost(ratio)?;
        let target_copy = self.segment_base_copied.plus(seg_target_copy)?;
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
    /// Legacy CTF buy fees paid in outcome shares on the active leg (upper bound on verifiable fee rebates).
    #[serde(default, skip_serializing_if = "is_zero_amount")]
    pub buy_fee_shares: Amount,
    /// Verifiable fee-rebate shares credited on the active leg from the execution wallet's first post-fill snapshot.
    #[serde(default, skip_serializing_if = "is_zero_amount")]
    pub rebate_shares: Amount,
    /// Block height of the legacy CTF BUY fill that opened/added to this leg (never bumped by SELLs or polls).
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub buy_proof_height: u64,
    /// Highest `buy_proof_height` already checked for a same-block fee rebate on this leg, preventing later
    /// manual buys or post-sell snapshots from ever being misattributed as fee rebates.
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub rebate_checked_height: u64,
    /// Pre-existing manual shares on the execution wallet captured before our BUY order was submitted,
    /// subtracted when computing post-fill surplus so manual holdings are never absorbed into strategy qty.
    #[serde(default, skip_serializing_if = "is_zero_amount")]
    pub pre_buy_shares: Amount,
    /// Number of same-direction add-ons executed on the current open leg (reset on reversal/close/settlement).
    #[serde(default, skip_serializing_if = "is_zero_u32")]
    pub adds: u32,
    /// Timestamp (ms) of the latest filled BUY on the active leg (used by `add_min_interval_ms`).
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub last_buy_ms: i64,
    /// Target BUY order hashes already copied on the active leg (prevents one split target order
    /// matching multiple makers from triggering duplicate add-ons).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub buy_order_hashes: Vec<String>,
}
impl Position {
    /// Whether nothing has ever been opened here. Such a row only keeps what was spent on
    /// buys that got too little to hold: see `write_off_trifle`.
    pub fn unopened(&self) -> bool {
        self.opens == 0 && self.qty < MIN_SHARES
    }
    /// Whether a part of this order of the trader's has been copied here already.
    pub fn bought_with(&self, order: &str) -> bool {
        let same = |h: &String| h.eq_ignore_ascii_case(order);
        self.buy_order_hashes.iter().any(same)
    }
}
fn is_zero_amount(a: &Amount) -> bool {
    *a == ZERO
}
fn is_zero_u64(v: &u64) -> bool {
    *v == 0
}
fn is_zero_i64(v: &i64) -> bool {
    *v == 0
}
fn is_zero_u32(v: &u32) -> bool {
    *v == 0
}
fn is_zero_u8(v: &u8) -> bool {
    *v == 0
}

/// Compact pre-submit orderbook & protection snapshot saved on every reserved intent.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct SubmitBook {
    pub best_price: Amount,
    pub worst_price: Amount,
    pub depth_cash: Amount,
    pub depth_qty: Amount,
    pub limit: Amount,
    pub book_age_ms: i64,
}
impl SubmitBook {
    /// Captures the visible book state within `limit` right before order reservation/signing.
    pub fn capture(
        m: &Market,
        b: &Book,
        dir: Direction,
        side: Side,
        limit: Amount,
        worst_price: Amount,
        now_ms: i64,
    ) -> Result<Self> {
        let levels = b.levels(dir, side)?;
        let best_price = levels.first().map(|r| r.0).unwrap_or(ZERO);
        let buy = side == Side::Buy;
        let mut depth_qty = ZERO;
        let mut depth_cash = ZERO;
        for (p, q) in levels {
            if !p.0.is_multiple_of(m.tick()) {
                break;
            }
            if (buy && p > limit) || (!buy && p < limit) {
                break;
            }
            depth_qty = depth_qty.plus(q)?;
            depth_cash = depth_cash.plus(q.cost(p)?)?;
        }
        Ok(Self {
            best_price,
            worst_price,
            depth_cash,
            depth_qty,
            limit,
            book_age_ms: (now_ms - b.time).max(0),
        })
    }
}

/// Live order execution stage timings (all in milliseconds), separating HTTP submit latency
/// from exchange terminal matching and on-chain confirmation latency.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct ExecTiming {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reserved_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub submit_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub venue_terminal_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub confirm_ms: Option<i64>,
    /// None for an order that an older version sent, whose times are not known that well.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sending: Option<Sending>,
}

/// When each step of sending a live order was taken, by the clock of this machine. A step
/// that was never reached has no time.
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct Sending {
    /// The marker that keeps the order from ever being sent twice was on the disk. It is
    /// written before the order is even signed, so it says nothing of a request.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub marked_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub signing_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub signed_ms: Option<i64>,
    /// The request was started. None as well where no connection to the venue came about.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sent_ms: Option<i64>,
    /// The venue had answered it, whatever it said.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub answered_ms: Option<i64>,
    /// It said that it has the order.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub accepted: bool,
}

/// What became of an order, as far as sending it and its result go.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Fate {
    Filled,
    Part,
    /// The venue had it, and nothing of it was filled.
    Unfilled,
    /// The venue answered that it does not take it.
    Rejected,
    /// A check held it back before it was to be sent.
    HeldBack,
    SigningFailed,
    /// It had become too old before the request began.
    TooLate,
    /// No request reached the venue: no connection, or the venue takes none for now.
    Unreached,
    /// It may have reached the venue, which has not said what became of it.
    Unknown,
    Waiting,
}
impl Fate {
    pub const ALL: [Self; 10] = [
        Self::Filled,
        Self::Part,
        Self::Unfilled,
        Self::Rejected,
        Self::HeldBack,
        Self::SigningFailed,
        Self::TooLate,
        Self::Unreached,
        Self::Unknown,
        Self::Waiting,
    ];
    /// Whether the venue may have had it: its request started, and was not cut off before a
    /// connection came about.
    pub fn sent(self) -> bool {
        match self {
            Self::HeldBack | Self::SigningFailed | Self::TooLate | Self::Unreached => false,
            Self::Filled
            | Self::Part
            | Self::Unfilled
            | Self::Rejected
            | Self::Unknown
            | Self::Waiting => true,
        }
    }
    pub fn cn(self) -> &'static str {
        match self {
            Self::Filled => "全部成交",
            Self::Part => "部分成交",
            Self::Unfilled => "未成交",
            Self::Rejected => "交易所拒绝",
            Self::HeldBack => "发出前作废",
            Self::SigningFailed => "签名失败",
            Self::TooLate => "发出前过期",
            Self::Unreached => "没连上交易所",
            Self::Unknown => "结果未知",
            Self::Waiting => "等结果",
        }
    }
    pub fn of(i: &Intent) -> Self {
        match i.status {
            Status::Filled => return Self::Filled,
            Status::PartialCancelled => return Self::Part,
            Status::Pending => return Self::Waiting,
            Status::Unknown => return Self::Unknown,
            _ if i.filled.qty > ZERO => return Self::Part,
            _ => {}
        }
        if i.cancel_source.as_deref() == Some("EXCHANGE_REJECT") {
            return Self::Rejected;
        }
        if intent_submitted_to_venue(i) {
            return Self::Unfilled;
        }
        let why = i.terminal_reason.as_deref().unwrap_or_default();
        match why.strip_prefix(NOT_SENT).unwrap_or_default() {
            SIGNING_FAILED | HASH_FAILED => Self::SigningFailed,
            TOO_LATE | SESSION_ENDS => Self::TooLate,
            "" => Self::HeldBack,
            _ => Self::Unreached,
        }
    }
}
/// What stood in the way of an order on this machine, as the reason after [`NOT_SENT`].
pub const SIGNING_FAILED: &str = "订单签名失败";
pub const HASH_FAILED: &str = "订单哈希无效";
pub const TOO_LATE: &str = "请求前信号已过期";
pub const SESSION_ENDS: &str = "会话即将失效";

/// Human-readable Chinese description of an order's exact terminal outcome, distinguishing
/// exchange `EXPIRED`, exchange `CANCELLED`, bot-initiated cancel, `INVALIDATED`, and pre-send void.
/// What stands around the check that stopped an order right before it was signed.
pub const UNSIGNED: (&str, &str) = ("签名前保护检查未通过（", "），未提交订单");
/// What follows the check that stopped an order when the order loop took it.
pub const UNTAKEN: &str = "，提交前已作废";

pub fn terminal_reason_cn(reason: Option<&str>, status: Status, buy: bool) -> String {
    match reason {
        Some("EXPIRED") => match status {
            Status::PartialCancelled => "部分成交，其余 FOK/IOC 过期（EXPIRED）".into(),
            _ if buy => "未买上（交易所 FOK/IOC 未匹配过期 EXPIRED）".into(),
            _ => "未成交（交易所 FOK/IOC 过期 EXPIRED）".into(),
        },
        Some("CANCELLED") => match status {
            Status::PartialCancelled => "部分成交，其余被交易所取消（CANCELLED）".into(),
            _ if buy => "未买上（交易所取消 CANCELLED）".into(),
            _ => "未成交（交易所取消 CANCELLED）".into(),
        },
        Some("BOT_CANCELLED") => match status {
            Status::PartialCancelled => "部分成交，其余超时主动撤单".into(),
            _ if buy => "未买上（挂单超时，机器人主动撤单）".into(),
            _ => "未成交（挂单超时，机器人主动撤单）".into(),
        },
        Some("INVALIDATED") => match status {
            Status::PartialCancelled => "部分成交，其余被交易所作废（INVALIDATED）".into(),
            _ if buy => "未买上（交易所作废 INVALIDATED）".into(),
            _ => "未成交（交易所作废 INVALIDATED）".into(),
        },
        Some("VOID_BEFORE_SEND") => {
            if buy {
                "未买上（提交前保护检查未通过，已作废）".into()
            } else {
                "未成交（提交前保护检查未通过，已作废）".into()
            }
        }
        Some("UNANSWERED_EXPIRED") => {
            if buy {
                "未买上（接口未响应，签名过期且链上零成交）".into()
            } else {
                "未成交（接口未响应，签名过期且链上零成交）".into()
            }
        }
        Some("UNUSABLE_EXPIRED") => {
            if buy {
                "未买上（交易所的回答用不了，签名过期且链上零成交）".into()
            } else {
                "未成交（交易所的回答用不了，签名过期且链上零成交）".into()
            }
        }
        Some("SETTLED_BY_HAND") => {
            if buy {
                "未买上（没有等到结果，由人工了结）".into()
            } else {
                "未成交（没有等到结果，由人工了结）".into()
            }
        }
        Some(other) if other.starts_with("NOT_SENT:") => {
            let why = other.trim_start_matches("NOT_SENT:");
            if buy {
                format!("未买上（未发出：{why}）")
            } else {
                format!("未成交（未发出：{why}）")
            }
        }
        _ => match status {
            Status::Filled => "已成交".into(),
            Status::PartialCancelled => "部分成交，其余已撤".into(),
            Status::Cancelled if buy => "未买上（零成交，具体原因待核实）".into(),
            Status::Cancelled => "未成交（零成交，具体原因待核实）".into(),
            Status::Failed if buy => "未买上（失败）".into(),
            Status::Failed => "失败".into(),
            Status::Pending => "待成交".into(),
            Status::Unknown => "状态未知".into(),
        },
    }
}

/// Returns `false` when an intent was voided or blocked locally before any request was sent to
/// the exchange (`cancel_source == "PREFLIGHT"`, `VOID_BEFORE_SEND`, `PRE_SEND_VOID`,
/// `NOT_SENT:*`), and `true` when an order actually reached the venue or filled in paper mode
/// (BUG 30).
pub fn intent_submitted_to_venue(i: &Intent) -> bool {
    if i.filled.qty > ZERO {
        return true;
    }
    if i.cancel_source.as_deref() == Some("PREFLIGHT") {
        return false;
    }
    if let Some(tr) = i.terminal_reason.as_deref()
        && (tr == "VOID_BEFORE_SEND"
            || tr == "PRE_SEND_VOID"
            || tr == "NOT_SENT"
            || tr.starts_with("NOT_SENT:"))
    {
        return false;
    }
    true
}

/// Persisted per-market verifiable legacy taker fee-rebate shares by direction (`kv["rebate:{market}"]`).
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct FeeRebateSummary {
    #[serde(default)]
    pub up: Amount,
    #[serde(default)]
    pub down: Amount,
    #[serde(default)]
    pub total: Amount,
    #[serde(default)]
    pub height: u64,
    #[serde(default)]
    pub time: i64,
}
impl Position {
    /// Worst-case remaining round loss exposure for this open position: total cost of the
    /// active direction leg minus net proceeds already recovered from partial exits.
    /// Falls back to `basis` on pre-upgrade rows that lack `leg_cost`.
    pub fn worst_round_loss(&self) -> Amount {
        let cost = if self.leg_cost > ZERO {
            self.leg_cost
        } else {
            self.basis
        };
        cost.saturating_sub(self.leg_proceeds)
    }
    /// Realized PnL (signed wei) already locked in from partial sells on this open leg:
    /// `leg_proceeds - (leg_cost - basis)`. Returns 0 when no partial sell has occurred yet.
    pub fn partial_realized_wei(&self) -> i128 {
        if self.qty == ZERO || self.leg_proceeds == ZERO || self.leg_cost <= self.basis {
            return 0;
        }
        let sold_cost = self.leg_cost.saturating_sub(self.basis);
        let proc_i = i128::try_from(self.leg_proceeds.0).unwrap_or(i128::MAX);
        let cost_i = i128::try_from(sold_cost.0).unwrap_or(i128::MAX);
        proc_i.saturating_sub(cost_i)
    }
}

/// Per-position Beijing-day partial sell ledger (`kv["partial_sell_day:{pk}"]`) so cross-midnight
/// partial sells attribute realized PnL & daily-loss risk to the exact sell day (B10).
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct PartialSellLedger {
    pub opens: u32,
    /// Map of `beijing_day(sell_time_ms) -> (sold_cost, net_proceeds)`.
    #[serde(default)]
    pub by_day: BTreeMap<i64, (Amount, Amount)>,
}

fn partial_sell_key(pk: &str) -> String {
    format!("partial_sell_day:{pk}")
}

fn record_partial_sell_day(
    c: &Connection,
    pk: &str,
    opens: u32,
    day: i64,
    sold_cost: Amount,
    net_proceeds: Amount,
) -> Result<()> {
    let key = partial_sell_key(pk);
    let mut ledger = db::get::<PartialSellLedger>(c, &key)?.unwrap_or_default();
    if ledger.opens != opens {
        ledger = PartialSellLedger {
            opens,
            by_day: BTreeMap::new(),
        };
    }
    let entry = ledger.by_day.entry(day).or_insert((ZERO, ZERO));
    entry.0 = entry.0.plus(sold_cost)?;
    entry.1 = entry.1.plus(net_proceeds)?;
    db::put(c, &key, &ledger)
}

/// Returns today's partial-sell realized PnL (signed wei) for an open position on Beijing `day` (B10).
/// Falls back to `Position::partial_realized_wei()` only on legacy/synthetic rows lacking
/// `partial_sell_day:{pk}` when `last_buy_ms == 0 || beijing_day(last_buy_ms) == day`.
pub fn partial_realized_for_day_wei(
    c: &Connection,
    pk: &str,
    pos: &Position,
    day: i64,
) -> Result<i128> {
    if pos.qty == ZERO {
        return Ok(0);
    }
    if let Some(ledger) = db::get::<PartialSellLedger>(c, &partial_sell_key(pk))?
        && ledger.opens == pos.opens
    {
        let Some(&(sold_cost, net_proc)) = ledger.by_day.get(&day) else {
            return Ok(0);
        };
        let proc_i = i128::try_from(net_proc.0).unwrap_or(i128::MAX);
        let cost_i = i128::try_from(sold_cost.0).unwrap_or(i128::MAX);
        return Ok(proc_i.saturating_sub(cost_i));
    }
    if pos.last_buy_ms == 0 || beijing_day(pos.last_buy_ms) == day {
        Ok(pos.partial_realized_wei())
    } else {
        Ok(0)
    }
}

/// Day-aware open worst-case round risk for a wallet's open position on Beijing `day` (B10):
/// includes remaining `pos.basis` PLUS today's partial-sell net loss (or minus today's partial-sell
/// profit), without letting yesterday's partial sells bleed into or offset today's risk cap.
pub fn wallet_open_risk_for_day(
    c: &Connection,
    pk: &str,
    pos: &Position,
    day: i64,
) -> Result<Amount> {
    if pos.qty < MIN_SHARES {
        return Ok(ZERO);
    }
    if let Some(ledger) = db::get::<PartialSellLedger>(c, &partial_sell_key(pk))?
        && ledger.opens == pos.opens
    {
        let (today_sold_cost, today_net_proc) =
            ledger.by_day.get(&day).copied().unwrap_or((ZERO, ZERO));
        let today_risk = pos
            .basis
            .plus(today_sold_cost)?
            .saturating_sub(today_net_proc);
        // Prior-day partial profits can never reduce today's open risk below `today_risk`,
        // while any unbooked prior-day open-round loss stays conservatively reflected until close.
        return Ok(today_risk.max(pos.worst_round_loss()));
    }
    Ok(pos.worst_round_loss())
}

/// Marker written when a target wallet sells (or goes flat) while our BUY order on
/// `(market, wallet, dir)` is still `PENDING`/`UNKNOWN` (A01). Consumed when the BUY later fills
/// so `goal`/`ideal_goal`/`exit_gap` immediately reflect the target's post-sell balance.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct InFlightBuySell {
    pub target_before: Amount,
    pub target_after: Amount,
    pub fill_id: String,
    pub time: i64,
}

pub fn in_flight_buy_sell_key(market: &str, wallet: &str, dir: Direction) -> String {
    format!("in_flight_buy_sell:{market}:{wallet}:{dir}")
}

/// Per-market global-streak accumulator (`kv["market_round:{market}"]`) so multiple Independent
/// wallets in the same market contribute at most ONCE to `StreakState.global_losses` using the
/// market's combined net PnL (B04).
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
struct MarketRoundAcc {
    cost: Amount,
    credit: Amount,
    global_counted: bool,
}
impl MarketRoundAcc {
    /// Counts the market with what has been made in it so far, or puts its result right.
    fn count(&mut self, c: &Connection, cfg: &Config, market: &str, time: i64) -> Result<()> {
        let round = (market, self.global_counted);
        crate::risk::record_global_round_result(c, cfg, round, self.cost, self.credit, time)?;
        self.global_counted |= self.cost > ZERO;
        Ok(())
    }
}

/// The refusal of the total loss limit. Unlike the daily one it does not end by itself.
pub const TOTAL_LOSS_SPENT: &str = "累计亏损额度不足";
/// The refusals of the limits that one wallet has of its own.
pub const WALLET_MARKET_FULL: &str = "单钱包单场累计已满";
pub const WALLET_OPEN_FULL: &str = "单钱包最大持仓成本已满";
pub const WALLET_DAY_LOST: &str = "单钱包日亏损已满";

/// Order-independent daily global PnL tracker (`kv["portfolio_day_pnl"]`) so winning then losing
/// vs losing then winning inside the same Beijing day produce identical `Portfolio.loss` (B10).
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
struct DayNetPnl {
    day: i64,
    net_wei: i128,
}

/// Books a realized result for the day, and for the total loss limit.
fn realize_global_day_loss(
    c: &Connection,
    p: &mut Portfolio,
    cost: Amount,
    credit: Amount,
    credit_cash: bool,
) -> Result<()> {
    if credit_cash {
        p.cash = p.cash.plus(credit)?;
    }
    TotalLoss::book(c, cost, credit)?;
    let mut rec = db::get::<DayNetPnl>(c, "portfolio_day_pnl")?.unwrap_or(DayNetPnl {
        day: p.day,
        net_wei: -(i128::try_from(p.loss.0).unwrap_or(i128::MAX)),
    });
    if rec.day != p.day {
        rec = DayNetPnl {
            day: p.day,
            net_wei: -(i128::try_from(p.loss.0).unwrap_or(i128::MAX)),
        };
    }
    let c_i = i128::try_from(cost.0).unwrap_or(i128::MAX);
    let r_i = i128::try_from(credit.0).unwrap_or(i128::MAX);
    rec.net_wei = rec.net_wei.saturating_add(r_i).saturating_sub(c_i);
    p.loss = if rec.net_wei < 0 {
        Amount(rec.net_wei.unsigned_abs())
    } else {
        ZERO
    };
    db::put(c, "portfolio_day_pnl", &rec)
}

/// Allocates a strictly monotonic per-market intent attempt sequence inside the current write
/// transaction so a zero-fill terminal order (`Cancelled`/`Failed`) never blocks a subsequent
/// independent exit or entry signal on `intents.id = cluster:{market}:{seq}`.
pub fn next_attempt_seq(c: &Connection, market: &str, pos_seq: u32) -> Result<u32> {
    let key = format!("intent_seq:{market}");
    let stored = db::get::<u32>(c, &key)?.unwrap_or(0);
    let mut floor = stored.max(pos_seq);
    // Backfill from existing intents rows on upgraded ledgers that predate `intent_seq:*`.
    if stored == 0 {
        let prefix = format!("cluster:{market}:");
        let mut q = c.prepare_cached("SELECT id FROM intents WHERE market=?")?;
        for row in q.query_map([market], |r| r.get::<_, String>(0))? {
            let id = row?;
            if let Some(tail) = id.strip_prefix(&prefix)
                && let Ok(n) = tail.parse::<u32>()
            {
                floor = floor.max(n);
            }
        }
    }
    floor.checked_add(1).context("订单尝试序号溢出")
}

/// Reconstructs `(leg_cost, leg_proceeds)` for the active direction leg of a pre-upgrade
/// `Position` whose `leg_cost` was zero-initialized by serde after upgrading mid-round.
fn reconstruct_leg_totals(
    c: &Connection,
    market: &str,
    leader: &str,
    dir: Direction,
) -> Result<Option<(Amount, Amount)>> {
    let mut q = c.prepare_cached("SELECT data FROM intents WHERE market=? ORDER BY rowid ASC")?;
    let mut leg_cost = ZERO;
    let mut leg_proceeds = ZERO;
    let mut saw_buy = false;
    for row in q.query_map([market], |r| r.get::<_, String>(0))? {
        let i: Intent = serde_json::from_str(&row?)?;
        if i.filled.qty == ZERO || i.leader != leader || i.dir != dir {
            continue;
        }
        match i.side {
            Side::Buy => {
                // Start a fresh leg if a prior BUY had already been followed by a SELL on this leg.
                if saw_buy && leg_proceeds > ZERO {
                    leg_cost = ZERO;
                    leg_proceeds = ZERO;
                }
                let spent = if i.fee_in_cash {
                    i.filled.cash.plus(i.filled.fee_asset)?
                } else {
                    i.filled.cash
                };
                leg_cost = leg_cost.plus(spent)?;
                saw_buy = true;
            }
            Side::Sell if saw_buy => {
                let net = i.filled.cash.saturating_sub(i.filled.fee_asset);
                leg_proceeds = leg_proceeds.plus(net)?;
            }
            Side::Sell => {}
        }
    }
    Ok((saw_buy && leg_cost > ZERO).then_some((leg_cost, leg_proceeds)))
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

fn read_unredeemed_lots(c: &Connection) -> Result<Vec<Amount>> {
    if let Some(lots) = db::get::<Vec<Amount>>(c, "unredeemed_lots")? {
        return Ok(lots.into_iter().filter(|a| *a > ZERO).collect());
    }
    let total = read_unredeemed_raw(c)?;
    if total > ZERO {
        Ok(vec![total])
    } else {
        Ok(Vec::new())
    }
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

fn shift_unredeemed_last_cash(c: &Connection, delta: i128) -> Result<()> {
    if delta == 0 {
        return Ok(());
    }
    if let Some(prev_s) = db::get::<String>(c, "unredeemed_last_cash")?
        && let Ok(prev_i) = prev_s.parse::<i128>()
    {
        db::put(
            c,
            "unredeemed_last_cash",
            &prev_i.saturating_add(delta).to_string(),
        )?;
    }
    Ok(())
}

fn write_unredeemed_lots(c: &Connection, lots: &[Amount]) -> Result<()> {
    c.execute(
        "DELETE FROM kv WHERE key>'unredeemed:' AND key<'unredeemed;'",
        [],
    )?;
    let clean: Vec<Amount> = lots.iter().copied().filter(|a| *a > ZERO).collect();
    let total = clean.iter().try_fold(ZERO, |acc, &a| acc.plus(a))?;
    if total == ZERO {
        c.execute(
            "DELETE FROM kv WHERE key IN ('unredeemed_pending','unredeemed_lots')",
            [],
        )?;
    } else {
        db::put(c, "unredeemed_pending", &total)?;
        db::put(c, "unredeemed_lots", &clean)?;
    }
    Ok(())
}

/// Matches a wallet cash increase `gained` ONLY against an exact settled winning payout lot
/// (or subset of lots within `1e-6 U` rounding dust). Unexplained external USDT deposits that do
/// not match any settled winning payout lot NEVER shrink `unredeemed_pending` (BUG 13).
fn match_redemption_lots(lots: &[Amount], gained: Amount) -> (Amount, Vec<Amount>) {
    const TOL: u128 = 1_000_000_000_000; // 1e-6 USDT
    if gained == ZERO || lots.is_empty() {
        return (ZERO, lots.to_vec());
    }
    let n = lots.len();
    if n <= 16 {
        let mut best_mask = 0usize;
        let mut best_sum = 0u128;
        let limit = 1usize << n;
        for mask in 1..limit {
            let mut sum = 0u128;
            let mut overflow = false;
            for (idx, lot) in lots.iter().enumerate() {
                if (mask & (1 << idx)) != 0 {
                    match sum.checked_add(lot.0) {
                        Some(v) => sum = v,
                        None => {
                            overflow = true;
                            break;
                        }
                    }
                }
            }
            if !overflow && gained.0.abs_diff(sum) <= TOL && sum > best_sum {
                best_sum = sum;
                best_mask = mask;
            }
        }
        if best_mask != 0 {
            let remaining: Vec<Amount> = lots
                .iter()
                .enumerate()
                .filter_map(|(idx, &a)| ((best_mask & (1 << idx)) == 0).then_some(a))
                .collect();
            return (Amount(best_sum), remaining);
        }
    } else {
        let total = lots.iter().fold(0u128, |acc, a| acc.saturating_add(a.0));
        if gained.0.abs_diff(total) <= TOL {
            return (Amount(total), Vec::new());
        }
        if let Some(pos) = lots.iter().position(|a| gained.0.abs_diff(a.0) <= TOL) {
            let mut remaining = lots.to_vec();
            let matched = remaining.remove(pos);
            return (matched, remaining);
        }
    }
    (ZERO, lots.to_vec())
}

/// Records an explicit external USDT deposit (+) or withdrawal (-) on the live execution wallet
/// so external transfers adjust `live_cash_baseline` directly and never masquerade as redemptions.
pub fn record_external_cash_flow(c: &Connection, delta_wei: i128) -> Result<()> {
    if delta_wei == 0 {
        return Ok(());
    }
    if let Some(base) = read_baseline(c)? {
        write_baseline(c, base.saturating_add(delta_wei))?;
    }
    shift_unredeemed_last_cash(c, delta_wei)?;
    Ok(())
}

/// Returns any unexplained cash change (`current_cash - baseline` not matched to settled winning
/// redemption lots), allowing overview/alerts to separate manual deposits/withdrawals from payouts.
pub fn unexplained_cash_delta(c: &Connection, current_cash: Amount) -> Result<i128> {
    let Some(baseline) = read_baseline(c)? else {
        return Ok(0);
    };
    let now_i = i128::try_from(current_cash.0).unwrap_or(i128::MAX);
    let diff = now_i.saturating_sub(baseline);
    if diff <= 0 {
        return Ok(diff);
    }
    let lots = read_unredeemed_lots(c)?;
    let (matched, _) = match_redemption_lots(&lots, Amount(diff as u128));
    let matched_i = i128::try_from(matched.0).unwrap_or(i128::MAX);
    Ok(diff.saturating_sub(matched_i))
}

/// Estimates live winning payouts that have settled on Predict.fun but have not yet arrived
/// as redeemed USDT in `current_cash`. Only consumes exact settled payout lots so external
/// deposits never falsely zero out pending redemptions (BUG 13).
pub fn live_unredeemed(c: &Connection, current_cash: Amount) -> Result<Amount> {
    let lots = read_unredeemed_lots(c)?;
    let total = lots.iter().try_fold(ZERO, |acc, &a| acc.plus(a))?;
    if total == ZERO {
        return Ok(ZERO);
    }
    let now_i = i128::try_from(current_cash.0).unwrap_or(i128::MAX);
    let baseline = read_baseline(c)?.unwrap_or(now_i);
    let gained = Amount(now_i.saturating_sub(baseline).max(0) as u128);
    let (mut matched, _) = match_redemption_lots(&lots, gained);
    if matched == ZERO
        && let Some(prev_s) = db::get::<String>(c, "unredeemed_last_cash")?
        && let Ok(prev_i) = prev_s.parse::<i128>()
        && now_i > prev_i
    {
        let step_gain = Amount((now_i - prev_i) as u128);
        let (m2, _) = match_redemption_lots(&lots, step_gain);
        matched = m2;
    }
    Ok(total.saturating_sub(matched))
}

/// Structured metadata for a pending winning-share redemption lot (`kv["unredeemed_lot_meta"]`)
/// so live wallet checks can verify on-chain ERC-1155 token burn before retiring a lot (B12).
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct UnredeemedLot {
    pub market: String,
    pub token_contract: String,
    pub token_id: String,
    pub qty: Amount,
}

pub fn read_unredeemed_lot_meta(c: &Connection) -> Result<Vec<UnredeemedLot>> {
    Ok(db::get::<Vec<UnredeemedLot>>(c, "unredeemed_lot_meta")?.unwrap_or_default())
}

pub fn write_unredeemed_lot_meta(c: &Connection, meta: &[UnredeemedLot]) -> Result<()> {
    db::put(c, "unredeemed_lot_meta", meta)
}

/// Folds verified settled redemption lots into `unredeemed_pending` and advances `live_cash_baseline`
/// by the exact matched redemption portion, preserving pending redemptions across external deposits.
pub fn reconcile_unredeemed(
    c: &Connection,
    current_cash: Amount,
    has_open_positions: bool,
) -> Result<()> {
    let empty = std::collections::BTreeSet::new();
    reconcile_unredeemed_checked(c, current_cash, has_open_positions, &empty)
}

/// Like [`reconcile_unredeemed`], additionally disqualifying any lot whose winning outcome
/// shares are confirmed still unburned on-chain (`unburned_markets`) so an exact-amount external
/// deposit can never falsely retire a pending redemption lot (B12).
pub fn reconcile_unredeemed_checked(
    c: &Connection,
    current_cash: Amount,
    has_open_positions: bool,
    unburned_markets: &std::collections::BTreeSet<String>,
) -> Result<()> {
    let now_i = i128::try_from(current_cash.0).unwrap_or(i128::MAX);
    let lots = read_unredeemed_lots(c)?;
    let meta = read_unredeemed_lot_meta(c)?;
    if !lots.is_empty() {
        let mut locked_lots: Vec<Amount> = Vec::new();
        let mut locked_meta: Vec<UnredeemedLot> = Vec::new();
        let mut eligible_lots: Vec<Amount> = Vec::new();
        let mut eligible_meta: Vec<UnredeemedLot> = Vec::new();
        if meta.len() == lots.len() {
            for (amt, m) in lots.iter().copied().zip(meta.into_iter()) {
                if unburned_markets.contains(&m.market) {
                    locked_lots.push(amt);
                    locked_meta.push(m);
                } else {
                    eligible_lots.push(amt);
                    eligible_meta.push(m);
                }
            }
        } else {
            // Legacy DB without parallel metadata: treat every lot as eligible (backward compatible),
            // except when all markets in meta are unburned and cover the same count.
            eligible_lots = lots.clone();
            eligible_meta = meta;
        }
        if !eligible_lots.is_empty() {
            let baseline = read_baseline(c)?.unwrap_or(now_i);
            let gained = Amount(now_i.saturating_sub(baseline).max(0) as u128);
            let (mut matched, mut remaining_eligible) =
                match_redemption_lots(&eligible_lots, gained);
            let mut exact_cum = matched > ZERO;
            if matched == ZERO
                && let Some(prev_s) = db::get::<String>(c, "unredeemed_last_cash")?
                && let Ok(prev_i) = prev_s.parse::<i128>()
                && now_i > prev_i
            {
                let step_gain = Amount((now_i - prev_i) as u128);
                let (m2, r2) = match_redemption_lots(&eligible_lots, step_gain);
                if m2 > ZERO {
                    matched = m2;
                    remaining_eligible = r2;
                    exact_cum = false;
                }
            }
            if matched > ZERO {
                // Prune matched entries from `eligible_meta` in exact multiset correspondence.
                let mut rem_counts: Vec<Amount> = remaining_eligible.clone();
                let mut kept_meta = locked_meta;
                for m in eligible_meta {
                    if let Some(pos) = rem_counts.iter().position(|&a| a == m.qty) {
                        rem_counts.remove(pos);
                        kept_meta.push(m);
                    }
                }
                let mut remaining = locked_lots;
                remaining.extend(remaining_eligible);
                let next_base = if remaining.is_empty() && !has_open_positions && exact_cum {
                    now_i
                } else {
                    baseline.saturating_add(i128::try_from(matched.0).unwrap_or(i128::MAX))
                };
                write_unredeemed_lots(c, &remaining)?;
                write_unredeemed_lot_meta(c, &kept_meta)?;
                write_baseline(c, next_base)?;
            }
        }
    } else if !has_open_positions {
        write_baseline(c, now_i)?;
    }
    db::put(c, "unredeemed_last_cash", &now_i.to_string())?;
    Ok(())
}

/// Like [`reconcile_unredeemed_checked`], and then retires every lot whose winning shares
/// the wallet check found gone at its height: `burned` names them by market and token id.
/// The payout is paid in the transaction that burns the shares, so such a lot is settled
/// whatever else moved the cash in the same step: a deposit, a withdrawal, another payout,
/// or a payout that differs from the ledger's lot. Matching by amount alone kept those lots
/// pending for good, and every pending lot costs later wallet checks a chain query. A lot
/// that was not looked at this time, or whose shares are still held, stays.
pub fn reconcile_unredeemed_burned(
    c: &Connection,
    current_cash: Amount,
    has_open_positions: bool,
    unburned_markets: &std::collections::BTreeSet<String>,
    burned: &std::collections::BTreeSet<(String, String)>,
) -> Result<()> {
    reconcile_unredeemed_checked(c, current_cash, has_open_positions, unburned_markets)?;
    if burned.is_empty() {
        return Ok(());
    }
    let mut lots = read_unredeemed_lots(c)?;
    let mut kept = Vec::new();
    let mut retired = ZERO;
    let mut dropped = false;
    // The entries name the markets. The lots are their amounts, in no reliable order.
    for entry in read_unredeemed_lot_meta(c)? {
        if !burned.contains(&(entry.market.clone(), entry.token_id.clone())) {
            kept.push(entry);
            continue;
        }
        dropped = true;
        if let Some(at) = lots.iter().position(|lot| *lot == entry.qty) {
            lots.remove(at);
            retired = retired.plus(entry.qty)?;
        }
    }
    if !dropped {
        return Ok(());
    }
    if retired > ZERO {
        let now_i = i128::try_from(current_cash.0).unwrap_or(i128::MAX);
        let baseline = read_baseline(c)?.unwrap_or(now_i);
        // The payout is in the cash and the baseline has not counted it: an open position
        // or a pending lot, this one included, has kept the baseline from following the cash.
        write_baseline(
            c,
            if lots.is_empty() && !has_open_positions {
                now_i
            } else {
                baseline.saturating_add(i128::try_from(retired.0).unwrap_or(i128::MAX))
            },
        )?;
        write_unredeemed_lots(c, &lots)?;
    }
    write_unredeemed_lot_meta(c, &kept)
}

/// Aggregated unresolved BUY exposure: `(global_total, by_market, by_wallet)`.
pub type PendingBuyExposure = (Amount, BTreeMap<String, Amount>, BTreeMap<String, Amount>);

/// The open buys, `except` the one with this hash, each with what it can still cost.
fn open_buys(c: &Connection, except: Option<&str>) -> Result<Vec<(Intent, Amount)>> {
    let mut q =
        c.prepare_cached("SELECT data FROM intents WHERE status IN ('UNKNOWN','PENDING')")?;
    let mut open = Vec::new();
    for row in q.query_map([], |r| r.get::<_, String>(0))? {
        let i: Intent = serde_json::from_str(&row?)?;
        if i.side != Side::Buy || except == Some(i.hash.as_str()) {
            continue;
        }
        // On Predict v2 the buyer pays the fee in USDT on top.
        let (most, spent) = if i.fee_in_cash {
            (
                i.requested.plus(i.fee_hold.max(i.expected.fee))?,
                i.filled.cash.plus(i.filled.fee_asset)?,
            )
        } else {
            (i.requested, i.filled.cash)
        };
        let left = most.saturating_sub(spent);
        if left > ZERO {
            open.push((i, left));
        }
    }
    Ok(open)
}

/// Sums USDT capital reserved by unresolved (`PENDING` / `UNKNOWN`) BUY intents globally,
/// per market, and per target wallet so concurrent entries never breach global or wallet caps.
pub fn pending_buy_exposure_all(c: &Connection) -> Result<PendingBuyExposure> {
    let mut total = ZERO;
    let mut by_market: BTreeMap<String, Amount> = BTreeMap::new();
    let mut by_wallet: BTreeMap<String, Amount> = BTreeMap::new();
    for (i, left) in open_buys(c, None)? {
        total = total.plus(left)?;
        let entry = by_market.entry(i.market).or_insert(ZERO);
        *entry = entry.plus(left)?;
        let wentry = by_wallet.entry(i.leader).or_insert(ZERO);
        *wentry = wentry.plus(left)?;
    }
    Ok((total, by_market, by_wallet))
}

/// Splits unresolved (`PENDING` / `UNKNOWN`) BUY reservations into `(principal_hold, max_fee_hold)`
/// so Overview / Telegram / Check can show principal and Predict v2 fee holds separately.
pub fn pending_buy_breakdown(c: &Connection) -> Result<(Amount, Amount)> {
    let mut principal = ZERO;
    let mut fee_hold = ZERO;
    let mut q =
        c.prepare_cached("SELECT data FROM intents WHERE status IN ('UNKNOWN','PENDING')")?;
    for row in q.query_map([], |r| r.get::<_, String>(0))? {
        let Ok(i) = serde_json::from_str::<Intent>(&row?) else {
            continue;
        };
        if i.side == Side::Buy {
            let rem_p = i.requested.saturating_sub(i.filled.cash);
            principal = principal.plus(rem_p)?;
            if i.fee_in_cash {
                let cap_fee = i.fee_hold.max(i.expected.fee);
                let rem_f = cap_fee.saturating_sub(i.filled.fee_asset);
                fee_hold = fee_hold.plus(rem_f)?;
            }
        }
    }
    Ok((principal, fee_hold))
}

/// The buy that follows `leader` on this side and is still open.
pub fn open_buy(
    c: &Connection,
    market: &str,
    leader: &str,
    dir: Direction,
) -> Result<Option<Intent>> {
    let mut q = c.prepare_cached(
        "SELECT data FROM intents WHERE market=? AND status IN ('UNKNOWN','PENDING')",
    )?;
    for row in q.query_map([market], |r| r.get::<_, String>(0))? {
        let i: Intent = serde_json::from_str(&row?)?;
        if i.side == Side::Buy && i.leader == leader && i.dir == dir {
            return Ok(Some(i));
        }
    }
    Ok(None)
}
/// Whether there is one.
pub fn buying(c: &Connection, market: &str, leader: &str, dir: Direction) -> Result<bool> {
    Ok(open_buy(c, market, leader, dir)?.is_some())
}

/// Composite position key for a `(market, leader)` slot:
/// - Legacy / single-leader entries stay keyed as `"{market}"` (100% backward compatible).
/// - Multi-address independent entries are keyed as `"{market}#{leader}"`.
pub fn pos_key(market: &str, leader: &str, independent: bool) -> String {
    if independent {
        format!("{market}#{leader}")
    } else {
        market.to_owned()
    }
}

/// Extracts the bare market ID from either a legacy `"{market}"` or composite `"{market}#{leader}"` key.
pub fn pos_market(key: &str) -> &str {
    key.split('#').next().unwrap_or(key)
}

/// Real-time opposite-direction hedged cost analysis for a market holding BOTH UP and DOWN
/// strategy positions simultaneously across independent followed wallets.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct HedgeSummary {
    pub market: String,
    pub up_qty: Amount,
    pub up_cost: Amount,
    pub up_leaders: Vec<String>,
    pub down_qty: Amount,
    pub down_cost: Amount,
    pub down_leaders: Vec<String>,
    pub paired_qty: Amount,
    pub total_cost: Amount,
    /// Estimated settlement PnL in wei (1e-18 U) if UP wins: `up_qty - total_cost`.
    pub if_up_wins_wei: i128,
    /// Estimated settlement PnL in wei (1e-18 U) if DOWN wins: `down_qty - total_cost`.
    pub if_down_wins_wei: i128,
    /// True when BOTH settlement outcomes lose money (`if_up_wins < 0 && if_down_wins < 0`).
    pub guaranteed_loss: bool,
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
        Self::load_but(c, cfg, time, None)
    }
    /// The portfolio as the order `own` found it, which is open but not sent yet: while any
    /// other order is open the cash does not follow the wallet.
    pub(crate) fn load_but(
        c: &Connection,
        cfg: &Config,
        time: i64,
        own: Option<&str>,
    ) -> Result<Self> {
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
            && !db::pending_but(c, own)?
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
    /// Keep at most this many most-recently-closed (`qty == ZERO`) markets inline inside the
    /// hot `portfolio` JSON blob; older closed markets spill to per-market `closed_pos:{id}` keys
    /// so `Portfolio::load` and `Portfolio::save` stay O(1) even after tens of thousands of rounds (R21).
    pub const RECENT_CLOSED_INLINE: usize = 8;

    /// Looks up an inline position key for `(market, leader)`, checking both composite
    /// `"{market}#{leader}"` and legacy `"{market}"` (when its leader matches).
    pub fn find_key(&self, market: &str, leader: &str) -> Option<String> {
        let indep = format!("{market}#{leader}");
        if self.positions.contains_key(&indep) {
            return Some(indep);
        }
        if self
            .positions
            .get(market)
            .is_some_and(|p| p.leader == leader)
        {
            return Some(market.to_owned());
        }
        None
    }

    /// Returns `(pos_key, &Position)` for an open (`qty >= MIN_SHARES`) position belonging to `(market, leader)`.
    pub fn find_open_for(&self, market: &str, leader: &str) -> Option<(String, &Position)> {
        let k = self.find_key(market, leader)?;
        let pos = self.positions.get(&k)?;
        (pos.qty >= MIN_SHARES).then_some((k, pos))
    }

    /// Looks up a position for `(market, leader)` in inline `positions` or archived `closed_pos:*`.
    pub fn position_for(
        &self,
        c: &Connection,
        market: &str,
        leader: &str,
    ) -> Result<Option<(String, Position)>> {
        if let Some(k) = self.find_key(market, leader)
            && let Some(p) = self.positions.get(&k)
        {
            return Ok(Some((k, p.clone())));
        }
        let indep = format!("{market}#{leader}");
        if let Some(p) = db::get::<Position>(c, &format!("closed_pos:{indep}"))? {
            return Ok(Some((indep, p)));
        }
        if let Some(p) = db::get::<Position>(c, &format!("closed_pos:{market}"))?
            && p.leader == leader
        {
            return Ok(Some((market.to_owned(), p)));
        }
        Ok(None)
    }

    /// Looks up a market's legacy position in O(1), checking the hot inline map first and falling back
    /// to archived `closed_pos:{id}` if that closed market was spilled out of `portfolio`.
    pub fn position_in(&self, c: &Connection, id: &str) -> Result<Option<Position>> {
        if let Some(p) = self.positions.get(id) {
            return Ok(Some(p.clone()));
        }
        db::get::<Position>(c, &format!("closed_pos:{id}"))
    }

    /// Returns every position (inline + archived) belonging to `market` across all followed wallets.
    /// It fails with [`unreadable`] rather than leave out one that cannot be read.
    pub fn positions_in_market_with_archived(
        &self,
        c: &Connection,
        market: &str,
    ) -> Result<Vec<(String, Position)>> {
        let mut out: BTreeMap<String, Position> = BTreeMap::new();
        for (k, p) in &self.positions {
            if pos_market(k) == market {
                out.insert(k.clone(), p.clone());
            }
        }
        if !out.contains_key(market)
            && let Some(p) = db::get::<Position>(c, &format!("closed_pos:{market}"))?
        {
            out.insert(market.to_owned(), p);
        }
        let lo = format!("closed_pos:{market}#");
        let hi = format!("closed_pos:{market}$");
        let mut q =
            c.prepare_cached("SELECT substr(key,12),value FROM kv WHERE key>=? AND key<?")?;
        for row in q.query_map(params![lo, hi], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
        })? {
            let (k, raw) = row?;
            if let Entry::Vacant(place) = out.entry(k) {
                place.insert(serde_json::from_str::<Position>(&raw)?);
            }
        }
        Ok(out.into_iter().collect())
    }

    /// Total USDT spent across ALL wallets in `market` (inline + archived), enforcing the global shared `max_market`.
    pub fn market_spent(&self, c: &Connection, market: &str) -> Result<Amount> {
        self.positions_in_market_with_archived(c, market)?
            .into_iter()
            .try_fold(ZERO, |acc, (_, p)| acc.plus(p.spent))
    }

    /// Aggregates `(total_up_shares, total_down_shares)` across all open positions in `market`.
    pub fn market_dir_totals(&self, market: &str) -> (Amount, Amount) {
        let mut up = ZERO;
        let mut down = ZERO;
        for (k, p) in &self.positions {
            if pos_market(k) == market && p.qty >= MIN_SHARES {
                match p.dir {
                    Direction::U => up = Amount(up.0.saturating_add(p.qty.0)),
                    Direction::D => down = Amount(down.0.saturating_add(p.qty.0)),
                }
            }
        }
        (up, down)
    }

    /// Computes opposite-direction hedged cost summaries for every market currently holding
    /// BOTH UP (`U`) and DOWN (`D`) open strategy positions across independent wallets.
    pub fn hedges(&self) -> Vec<HedgeSummary> {
        #[derive(Default)]
        struct Acc {
            up_qty: Amount,
            up_cost: Amount,
            up_leaders: Vec<String>,
            down_qty: Amount,
            down_cost: Amount,
            down_leaders: Vec<String>,
        }
        let mut by_market: BTreeMap<String, Acc> = BTreeMap::new();
        for (k, p) in &self.positions {
            if p.qty < MIN_SHARES {
                continue;
            }
            let e = by_market.entry(pos_market(k).to_owned()).or_default();
            match p.dir {
                Direction::U => {
                    e.up_qty = Amount(e.up_qty.0.saturating_add(p.qty.0));
                    e.up_cost = Amount(e.up_cost.0.saturating_add(p.basis.0));
                    if !e.up_leaders.contains(&p.leader) {
                        e.up_leaders.push(p.leader.clone());
                    }
                }
                Direction::D => {
                    e.down_qty = Amount(e.down_qty.0.saturating_add(p.qty.0));
                    e.down_cost = Amount(e.down_cost.0.saturating_add(p.basis.0));
                    if !e.down_leaders.contains(&p.leader) {
                        e.down_leaders.push(p.leader.clone());
                    }
                }
            }
        }
        let mut out = Vec::new();
        for (market, acc) in by_market {
            if acc.up_qty >= MIN_SHARES && acc.down_qty >= MIN_SHARES {
                let paired_qty = acc.up_qty.min(acc.down_qty);
                let total_cost = Amount(acc.up_cost.0.saturating_add(acc.down_cost.0));
                let up_i = i128::try_from(acc.up_qty.0).unwrap_or(i128::MAX);
                let dn_i = i128::try_from(acc.down_qty.0).unwrap_or(i128::MAX);
                let cost_i = i128::try_from(total_cost.0).unwrap_or(i128::MAX);
                let if_up_wins_wei = up_i.saturating_sub(cost_i);
                let if_down_wins_wei = dn_i.saturating_sub(cost_i);
                out.push(HedgeSummary {
                    market,
                    up_qty: acc.up_qty,
                    up_cost: acc.up_cost,
                    up_leaders: acc.up_leaders,
                    down_qty: acc.down_qty,
                    down_cost: acc.down_cost,
                    down_leaders: acc.down_leaders,
                    paired_qty,
                    total_cost,
                    if_up_wins_wei,
                    if_down_wins_wei,
                    guaranteed_loss: if_up_wins_wei < 0 && if_down_wins_wei < 0,
                });
            }
        }
        out
    }

    pub fn summary_for(&self, live: bool) -> String {
        let label = if live { "钱包余额" } else { "策略现金" };
        let mut text = format!("{label} {} U，今日已实现亏损 {} U", self.cash, self.loss);
        for (key, pos) in self.positions.iter().filter(|(_, p)| p.qty > ZERO) {
            let market = pos_market(key);
            if key.contains('#') {
                text.push_str(&format!(
                    "\n市场 {market}（{}） {} {} 份，成本 {} U",
                    &pos.leader[..pos.leader.len().min(10)],
                    pos.dir.cn(),
                    pos.qty,
                    pos.basis
                ));
            } else {
                text.push_str(&format!(
                    "\n市场 {market}  {} {} 份，成本 {} U",
                    pos.dir.cn(),
                    pos.qty,
                    pos.basis
                ));
            }
        }
        text
    }
    pub fn summary(&self) -> String {
        self.summary_for(self.live)
    }
    pub fn save(&self, c: &Connection) -> Result<()> {
        let live = self.live || db::flag(c, "live")?;
        let mut closed_ids: Vec<&str> = self
            .positions
            .iter()
            .filter(|(_, p)| p.qty == ZERO)
            .map(|(id, _)| id.as_str())
            .collect();
        if closed_ids.len() <= Self::RECENT_CLOSED_INLINE {
            db::put(c, "portfolio", self)?;
            return db::put(c, "portfolio_summary", &self.summary_for(live));
        }
        // Keep newest closed market IDs inline (numeric market IDs grow with time);
        // spill all older closed entries into individual `closed_pos:{id}` keys.
        closed_ids.sort_by(|a, b| {
            let (ma, mb) = (pos_market(a), pos_market(b));
            (mb.len(), mb, *b).cmp(&(ma.len(), ma, *a))
        });
        let keep_closed: std::collections::HashSet<&str> = closed_ids
            .iter()
            .take(Self::RECENT_CLOSED_INLINE)
            .copied()
            .collect();
        let mut compact = Self {
            cash: self.cash,
            loss: self.loss,
            day: self.day,
            positions: BTreeMap::new(),
            live: self.live,
        };
        for (id, pos) in &self.positions {
            if pos.qty > ZERO || keep_closed.contains(id.as_str()) {
                compact.positions.insert(id.clone(), pos.clone());
            } else {
                db::put(c, &format!("closed_pos:{id}"), pos)?;
            }
        }
        db::put(c, "portfolio", &compact)?;
        db::put(c, "portfolio_summary", &compact.summary_for(live))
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
        Room::load(c, risk, None, self, (id, ""), None, 0)?.refuses(budget, ZERO)
    }
    /// Returns `Ok(None)` when `budget` fits every cash and risk limit, or
    /// `Ok(Some((reason, detail)))` naming the exact limit that rejected the entry.
    pub fn check_open(
        &self,
        risk: &Risk,
        id: &str,
        budget: Amount,
    ) -> Result<Option<(&'static str, String)>> {
        let spent = self
            .positions
            .iter()
            .filter(|(k, _)| pos_market(k) == id)
            .try_fold(ZERO, |acc, (_, p)| acc.plus(p.spent))?;
        Room::of(risk, self, id, spent).refuses(budget, ZERO)
    }
    pub fn can_open(&self, risk: &Risk, id: &str, budget: Amount) -> Result<bool> {
        Ok(self.check_open(risk, id, budget)?.is_none())
    }
    fn realize(&mut self, cost: Amount, credit: Amount) -> Result<()> {
        self.cash = self.cash.plus(credit)?;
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
/// Whether a row of the ledger is there but makes no sense, while the ledger itself is fine.
pub fn unreadable(e: &anyhow::Error) -> bool {
    e.is::<serde_json::Error>()
}
/// What a buy has to fit into: the limits in force, for all wallets and for the one it
/// follows, and what is used of them. Every buy is held against this when it is planned,
/// when it is reserved and right before it is sent.
pub struct Room<'a> {
    risk: &'a Risk,
    portfolio: &'a Portfolio,
    market: &'a str,
    /// What the market has cost, with what open buys there can still cost. None if a
    /// position there cannot be read.
    spent: Option<Amount>,
    /// What all open buys can still cost, and where they are.
    open_total: Amount,
    open_markets: Vec<String>,
    total: Option<TotalLoss>,
    /// The limits of the wallet alone, each after what is used of it.
    wallet_market: Option<(Amount, Amount)>,
    wallet_open: Option<(Amount, Amount)>,
    /// Lost today, still at risk, and the limit.
    wallet_day: Option<(Amount, Amount, Amount)>,
}
impl<'a> Room<'a> {
    fn of(risk: &'a Risk, portfolio: &'a Portfolio, market: &'a str, spent: Amount) -> Self {
        Self {
            risk,
            portfolio,
            market,
            spent: Some(spent),
            open_total: ZERO,
            open_markets: vec![],
            total: None,
            wallet_market: None,
            wallet_open: None,
            wallet_day: None,
        }
    }
    /// For a buy that follows `leader`, whose own settings are `rule`. `own` is the hash of
    /// this buy if it is among the open ones already. It is not counted twice then.
    pub fn load(
        c: &Connection,
        risk: &'a Risk,
        rule: Option<&WalletRule>,
        portfolio: &'a Portfolio,
        (market, leader): (&'a str, &str),
        own: Option<&str>,
        time: i64,
    ) -> Result<Self> {
        let mut room = Self::of(risk, portfolio, market, ZERO);
        room.spent = match portfolio.market_spent(c, market) {
            Err(e) if unreadable(&e) => None,
            spent => Some(spent?),
        };
        room.total = TotalLoss::load(c, risk)?;
        let (mut wallet_here, mut wallet_all) = (ZERO, ZERO);
        for (i, left) in open_buys(c, own)? {
            room.open_total = room.open_total.plus(left)?;
            if i.market == market {
                room.spent = room.spent.map(|s| s.plus(left)).transpose()?;
            }
            if i.leader == leader {
                wallet_all = wallet_all.plus(left)?;
                if i.market == market {
                    wallet_here = wallet_here.plus(left)?;
                }
            }
            room.open_markets.push(i.market);
        }
        let Some(rule) = rule else {
            return Ok(room);
        };
        let held = || {
            let all = portfolio.positions.iter();
            all.filter(|(_, p)| p.qty >= MIN_SHARES && p.leader == leader)
        };
        if let Some(cap) = rule.max_market {
            let spent = portfolio
                .position_for(c, market, leader)?
                .map_or(ZERO, |(_, p)| p.spent);
            room.wallet_market = Some((spent.plus(wallet_here)?, cap));
        }
        if let Some(cap) = rule.max_open_cost {
            let basis = held().try_fold(wallet_all, |sum, (_, p)| sum.plus(p.basis))?;
            room.wallet_open = Some((basis, cap));
        }
        if let Some(cap) = rule.daily_loss {
            let streaks = crate::risk::StreakState::load(c, time)?;
            let lost = streaks.wallet_daily_loss.get(leader).copied();
            let day = beijing_day(time);
            let at_risk = held().try_fold(wallet_all, |sum, (key, p)| {
                sum.plus(wallet_open_risk_for_day(c, key, p, day)?)
            })?;
            room.wallet_day = Some((lost.unwrap_or(ZERO), at_risk, cap));
        }
        Ok(room)
    }
    /// The cash that no open buy can still take.
    pub fn free_cash(&self) -> Amount {
        self.portfolio.cash.saturating_sub(self.open_total)
    }
    /// The first limit that a buy of `budget` plus `fee` would break, and by how much.
    pub fn refuses(&self, budget: Amount, fee: Amount) -> Result<Option<(&'static str, String)>> {
        use crate::units::short;
        let p = self.portfolio;
        let cost = budget.plus(fee)?;
        let this = if fee > ZERO { "本单含费" } else { "本单" };
        let Some(spent) = self.spent else {
            let why = "这一场有旧仓位记录读不出，已经花了多少算不准，先不买";
            return Ok(Some(("资金或风控限额", why.to_owned())));
        };
        if let Some((used, cap)) = self.wallet_market
            && used.plus(cost)? > cap
        {
            return Ok(Some((
                WALLET_MARKET_FULL,
                format!(
                    "该钱包本市场已投入 {} U + {this} {} U 超过独立上限 {} U",
                    short(used),
                    short(cost),
                    short(cap)
                ),
            )));
        }
        if let Some((used, cap)) = self.wallet_open
            && used.plus(cost)? > cap
        {
            return Ok(Some((
                WALLET_OPEN_FULL,
                format!(
                    "该钱包当前持仓成本 {} U + {this} {} U 超过独立持仓成本上限 {} U",
                    short(used),
                    short(cost),
                    short(cap)
                ),
            )));
        }
        if let Some((lost, at_risk, cap)) = self.wallet_day
            && lost.plus(at_risk)?.plus(cost)? > cap
        {
            let at_risk = match at_risk {
                ZERO => String::new(),
                a => format!("在途风险 {} U + ", short(a)),
            };
            return Ok(Some((
                WALLET_DAY_LOST,
                format!(
                    "该钱包今日已亏 {} U + {at_risk}{this} {} U 超过独立上限 {} U",
                    short(lost),
                    short(cost),
                    short(cap)
                ),
            )));
        }
        if budget == ZERO {
            return Ok(Some(("下单金额为 0", "计算出的下单金额为 0 U".into())));
        }
        if cost > self.free_cash() {
            let reason = if p.live {
                "钱包余额不足"
            } else {
                "策略现金不足"
            };
            return Ok(Some((
                reason,
                format!(
                    "{} {} U（在途预占 {} U），需要 {} U",
                    if p.live {
                        "钱包余额"
                    } else {
                        "策略现金"
                    },
                    short(p.cash),
                    short(self.open_total),
                    short(cost)
                ),
            )));
        }
        if budget > self.risk.max_order {
            return Ok(Some((
                "单笔金额超限",
                format!(
                    "需 {} U，单笔上限 {} U",
                    short(budget),
                    short(self.risk.max_order)
                ),
            )));
        }
        if spent.plus(cost)? > self.risk.max_market {
            return Ok(Some((
                "单场累计已满",
                format!(
                    "本场已买/预占 {} U + {} U 超过上限 {} U",
                    short(spent),
                    short(cost),
                    short(self.risk.max_market)
                ),
            )));
        }
        // Count DISTINCT active markets (in independent mode, multiple wallets in the same
        // market share that 1 market slot while sharing the global `max_market` USDT cap above).
        let mut active_markets: std::collections::BTreeSet<&str> = p
            .positions
            .iter()
            .filter(|(_, p)| p.qty >= MIN_SHARES)
            .map(|(k, _)| pos_market(k))
            .collect();
        active_markets.extend(self.open_markets.iter().map(String::as_str));
        let market_already_active = active_markets.contains(self.market);
        let active = active_markets.len();
        if !market_already_active && active >= self.risk.max_markets {
            return Ok(Some((
                "同时持仓已满",
                format!(
                    "当前已持仓/预占 {active} / {} 个市场",
                    self.risk.max_markets
                ),
            )));
        }
        let open_basis = p
            .positions
            .values()
            .filter(|p| p.qty >= MIN_SHARES)
            .try_fold(ZERO, |acc, p| acc.plus(p.basis))?;
        // Before the daily limit: this one lasts until a person makes room.
        if let Some(t) = self.total
            && cost > t.room(self.risk, open_basis.plus(self.open_total)?)?
        {
            return Ok(Some((
                TOTAL_LOSS_SPENT,
                format!(
                    "从 {} 起累计已亏 {} U + 持仓/预占 {} U + 本单 {} U 超过上限 {} U",
                    t.since_text(),
                    short(t.lost()),
                    short(open_basis.plus(self.open_total)?),
                    short(cost),
                    short(self.risk.total_loss)
                ),
            )));
        }
        let worst = p.loss.plus(open_basis)?.plus(self.open_total)?.plus(cost)?;
        if worst > self.risk.loss {
            return Ok(Some((
                "当日亏损额度不足",
                format!(
                    "今日已亏 {} U + 持仓/预占 {} U + 本单 {} U 超过上限 {} U",
                    short(p.loss),
                    short(open_basis.plus(self.open_total)?),
                    short(cost),
                    short(self.risk.loss)
                ),
            )));
        }
        Ok(None)
    }
}

/// Why an order ended that never left for the venue: a check failed before it was sent,
/// or the request did not get out or was refused at the door. What refused it follows.
pub(crate) const VOID_BEFORE_SEND: &str = "VOID_BEFORE_SEND";
pub(crate) const NOT_SENT: &str = "NOT_SENT:";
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
    pub(crate) fn open(self) -> bool {
        matches!(self, Self::Unknown | Self::Pending)
    }
}
/// Where the ledger keeps why a sent order still has no result, until it has one. The
/// pause for such an order goes by the same name.
pub(crate) fn unsettled_key(hash: &str) -> String {
    format!("unsettled:{hash}")
}
/// What the pause goes by for a sent market order that the venue still shows as open when
/// it should have matched or ended. What was sent for the order is kept under the same key.
pub(crate) fn shown_open_key(hash: &str) -> String {
    format!("job:{hash}")
}
/// Why a sent order still has no result. Nothing for one that has.
pub(crate) fn unsettled(c: &Connection, i: &Intent) -> Result<Option<String>> {
    if !i.status.open() {
        return Ok(None);
    }
    db::get(c, &unsettled_key(&i.hash))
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
    /// Optional human-readable sizing summary (e.g. "按目标金额 10%" / "固定 50 U") for receipts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sizing: Option<String>,
    /// Target's triggering buy cash amount (USDT), for copy-ratio receipt transparency.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_cash: Option<Amount>,
    /// True when dynamic partial-depth shrinking reduced this order's budget to available depth.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub shrunk: bool,
    /// Milliseconds waited in orderbook limit-wait before book recovered and order was submitted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub waited_ms: Option<i64>,
    /// Pre-existing manual shares held by the execution wallet on `dir` before BUY submission.
    #[serde(default, skip_serializing_if = "is_zero_amount")]
    pub pre_buy_shares: Amount,
    /// True when this BUY intent intentionally adds to an already-open same-direction position.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub is_add: bool,
    /// Bounded re-quote counter (0 = primary signal, 1 = single safe re-quote after confirmed zero-fill).
    #[serde(default, skip_serializing_if = "is_zero_u8")]
    pub requote_attempt: u8,
    /// Exact venue/local terminal sub-reason (e.g. `EXPIRED`, `CANCELLED`, `BOT_CANCELLED`, `INVALIDATED`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub terminal_reason: Option<String>,
    /// Pre-submit orderbook snapshot & protection summary captured at reservation time.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub submit_book: Option<SubmitBook>,
    /// Stage timing breakdown (ms) separating HTTP submit from venue matching & chain confirmation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exec_timing: Option<ExecTiming>,
    /// Source target order hash (`Fill.hash`) used to deduplicate split-order add-ons.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_order_hash: Option<String>,
    /// Raw venue status string returned on lookup (`OPEN`, `FILLED`, `EXPIRED`, `CANCELLED`, `INVALIDATED`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub raw_venue_status: Option<String>,
    /// Sanitized exchange HTTP/application error code (secrets stripped).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_code: Option<String>,
    /// Sanitized human-readable exchange/local error message (bounded, secrets stripped).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_message: Option<String>,
    /// Cancellation/void originator (`EXCHANGE`, `BOT`, `PREFLIGHT`, `TIMEOUT`, `OPERATOR`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cancel_source: Option<String>,
    /// True when this BUY is a subsequent partial fill of the SAME target `order_hash` in
    /// `TargetNetPosition` mode (tracked via `OrderFillTracker`; does not increment `p.adds`).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub same_order_partial: bool,
    /// Target ideal net shares `D = T × R` at plan time in `TargetNetPosition` mode.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub net_desired_qty: Option<Amount>,
    /// Planned net shares delta requested in `TargetNetPosition` mode (normal + catch-up + small-accum).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub net_planned_delta: Option<Amount>,
    /// Portion of `net_planned_delta` sourced from `pending_gaps` (consumed ONLY on confirmed fill).
    #[serde(default, skip_serializing_if = "is_zero_amount")]
    pub net_catchup_shares: Amount,
    /// The missed buys those shares are for. Empty in orders of older versions.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub net_catchup_lots: Vec<crate::net_pos::Refill>,
    /// True when this BUY intent includes buffered `small_accum` shares (cleared ONLY on confirmed fill).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub net_clears_small_accum: bool,
    /// Global default ratio in force when this intent was planned (historical audit snapshot).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub global_ratio: Option<Amount>,
    /// Per-wallet independent ratio in force when this intent was planned, if configured.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wallet_ratio: Option<Amount>,
    /// Final effective ratio actually applied to this intent (never mutated by later rule edits).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effective_ratio: Option<Amount>,
    /// Source of effective ratio: `"independent"`, `"global"`, `"fixed_wallet"`, or `"fixed_global"`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ratio_source: Option<String>,
    /// Monotonic risk/wallet-rules config version active when this intent was planned.
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub risk_version_used: u64,
    /// Target net shares before this signal in `TargetNetPosition` mode.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub net_target_before: Option<Amount>,
    /// Target net shares after this signal in `TargetNetPosition` mode.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub net_target_after: Option<Amount>,
    /// Our strategy net shares before this order in `TargetNetPosition` mode.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub net_our_before: Option<Amount>,
    /// Explicit constraint explanation when actual planned/filled ratio was capped below configured ratio.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub net_limit_reason: Option<String>,
    /// Target net-position round generation active when this BUY intent was planned (A10).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub net_round_id: Option<u32>,
    /// Originating target signal timestamp (ms) so gap expiry always measures from signal time (B02).
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub signal_time_ms: i64,
    /// The trader's buy, for what this one may leave to be bought later. Only in net position
    /// mode.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub signal: Option<crate::net_pos::BuySignal>,
    /// The trader's prices that the chase was added to for `limit`: this buy's own and those
    /// of the missed buys it makes up for. A chase made smaller before the order leaves holds
    /// for each. Empty in orders of older versions.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub chase_refs: Vec<Amount>,
    /// A live buy that went out as IOC. A fill of a part of it is what it asked for, and no
    /// reason to stop opening.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub ioc: bool,
    /// What a buy has cost that got fewer shares than can ever be sold. It opened nothing,
    /// and this is booked as lost.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub written_off: Option<Amount>,
    /// It filled in part and that is its regular end: an IOC buy takes what the book has, and
    /// the venue drops the rest by itself. Nothing is to be looked into, and opening goes on.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub part_by_design: bool,
}
impl Intent {
    /// The shares that a buy has brought, after a fee that is taken in shares.
    pub fn net_shares(&self) -> Amount {
        match self.fee_in_cash {
            true => self.filled.qty,
            false => self.filled.qty.saturating_sub(self.filled.fee_asset),
        }
    }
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
            sizing: None,
            target_cash: None,
            shrunk: false,
            waited_ms: None,
            pre_buy_shares: ZERO,
            is_add: false,
            requote_attempt: 0,
            terminal_reason: None,
            submit_book: None,
            exec_timing: None,
            source_order_hash: (!f.hash.is_empty()).then(|| f.hash.clone()),
            raw_venue_status: None,
            error_code: None,
            error_message: None,
            cancel_source: None,
            same_order_partial: false,
            net_desired_qty: None,
            net_planned_delta: None,
            net_catchup_shares: ZERO,
            net_catchup_lots: Vec::new(),
            net_clears_small_accum: false,
            global_ratio: None,
            wallet_ratio: None,
            effective_ratio: None,
            ratio_source: None,
            risk_version_used: 0,
            net_target_before: None,
            net_target_after: None,
            net_our_before: None,
            net_limit_reason: None,
            net_round_id: None,
            signal_time_ms: f.time,
            signal: None,
            chase_refs: Vec::new(),
            ioc: false,
            written_off: None,
            part_by_design: false,
        }
    }
    /// Atomically updates non-accounting telemetry/terminal metadata on an existing intent row.
    pub fn update_meta(
        c: &Connection,
        hash: &str,
        terminal_reason: Option<String>,
        venue_terminal_ms: Option<i64>,
        confirm_ms: Option<i64>,
    ) -> Result<()> {
        let Some(mut intent) = Self::by_hash(c, hash)? else {
            return Ok(());
        };
        if let Some(reason) = terminal_reason {
            intent.terminal_reason = Some(reason);
        }
        if venue_terminal_ms.is_some() || confirm_ms.is_some() {
            let timing = intent.exec_timing.get_or_insert_with(ExecTiming::default);
            if let Some(v) = venue_terminal_ms {
                timing.venue_terminal_ms = Some(v);
            }
            if let Some(v) = confirm_ms {
                timing.confirm_ms = Some(v);
            }
        }
        c.prepare_cached("UPDATE intents SET data=? WHERE hash=?")?
            .execute(params![serde_json::to_string(&intent)?, hash])?;
        Ok(())
    }
    /// Notes how far the sending of the order came, and how long the venue took to answer it.
    /// One whose request never started has no such time.
    pub fn note_sending(c: &Connection, hash: &str, steps: Sending) -> Result<()> {
        let Some(mut intent) = Self::by_hash(c, hash)? else {
            return Ok(());
        };
        let timing = intent.exec_timing.get_or_insert_with(ExecTiming::default);
        timing.submit_ms = steps
            .sent_ms
            .zip(steps.answered_ms)
            .map(|(sent, answered)| (answered - sent).max(0));
        timing.sending = Some(steps);
        c.prepare_cached("UPDATE intents SET data=? WHERE hash=?")?
            .execute(params![serde_json::to_string(&intent)?, hash])?;
        Ok(())
    }
    /// When its request to the venue started. None where there was none, and for an order of
    /// an older version, which did not note it.
    pub fn sent_ms(&self) -> Option<i64> {
        self.exec_timing.as_ref()?.sending?.sent_ms
    }
    /// Why the bot itself did not send the order. The code stored with it is only for the
    /// program, unlike one that the venue answered with.
    pub fn held_back(&self) -> Option<&str> {
        let own = self.cancel_source.as_deref() == Some("PREFLIGHT");
        self.error_message
            .as_deref()
            .filter(|m| own && !m.is_empty())
    }
    /// The same without the words around it that the order's state says already: only
    /// which check it was. A list of orders has a line for each.
    pub fn held_back_by(&self) -> Option<&str> {
        let why = self.held_back()?;
        let (before, after) = UNSIGNED;
        let within = why.strip_prefix(before).and_then(|x| x.strip_suffix(after));
        Some(within.or_else(|| why.strip_suffix(UNTAKEN)).unwrap_or(why))
    }
    /// Atomically persists sanitized venue lifecycle diagnostics (`raw_venue_status`,
    /// `error_code`, `error_message`, `cancel_source`) on an existing intent row.
    pub fn update_lifecycle(
        c: &Connection,
        hash: &str,
        raw_venue_status: Option<String>,
        error_code: Option<String>,
        error_message: Option<String>,
        cancel_source: Option<String>,
    ) -> Result<()> {
        let Some(mut intent) = Self::by_hash(c, hash)? else {
            return Ok(());
        };
        if raw_venue_status.is_some() {
            intent.raw_venue_status = raw_venue_status;
        }
        if error_code.is_some() {
            intent.error_code = error_code;
        }
        if error_message.is_some() {
            intent.error_message = error_message;
        }
        if cancel_source.is_some() {
            intent.cancel_source = cancel_source;
        }
        c.prepare_cached("UPDATE intents SET data=? WHERE hash=?")?
            .execute(params![serde_json::to_string(&intent)?, hash])?;
        Ok(())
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
        // Source idempotency guard: the same fill source must never reserve two attempts
        // even when monotonic attempt sequence numbers advance across terminal failures.
        // Only an exit goes on, and only after orders that `lets_exit_go_on`.
        let mut same_source =
            c.prepare_cached("SELECT data FROM intents WHERE market=?1 AND source=?2")?;
        for row in
            same_source.query_map(params![self.market, self.source], |r| r.get::<_, String>(0))?
        {
            let earlier: Self = serde_json::from_str(&row?)?;
            if self.side == Side::Buy || !earlier.lets_exit_go_on() {
                return Ok(false);
            }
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
        if inserted == 1 {
            let seq_key = format!("intent_seq:{}", self.market);
            let prev = db::get::<u32>(c, &seq_key)?.unwrap_or(0);
            if self.seq > prev {
                db::put(c, &seq_key, &self.seq)?;
            }
        }
        Ok(inserted == 1)
    }
    /// Whether the sale this order was made for may get another one. The order has to be
    /// over for certain, with nothing the venue decided against: it never left, or it sold
    /// all it was for, which is no more than the book took at that moment.
    fn lets_exit_go_on(&self) -> bool {
        match self.status {
            Status::Filled => true,
            Status::Cancelled => {
                self.filled.qty == ZERO
                    && self
                        .terminal_reason
                        .as_deref()
                        .is_some_and(|r| r == VOID_BEFORE_SEND || r.starts_with(NOT_SENT))
            }
            Status::Unknown | Status::Pending | Status::PartialCancelled | Status::Failed => false,
        }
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
    reconcile_end(c, cfg, hash, status, r, time, End::Usual)
}
/// What brought an order to its end. It matters for a buy sent as IOC that got a part of
/// what it asked for. That is what such an order is for, if it was the venue that let go of
/// the rest as it does with each of them. Cut short in any other way, it is one to look at,
/// like a part of any other order.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum End {
    Usual,
    /// The venue called the order invalid, someone cancelled it, or nobody said what it
    /// came to and the chain's record had to do.
    Odd,
}
/// Like [`reconcile`], for an order whose `end` is known.
pub fn reconcile_end(
    c: &Connection,
    cfg: &Config,
    hash: &str,
    status: Status,
    r: Receipt,
    time: i64,
    end: End,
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
    let less = "确认的成交比已入账的少";
    let delta = r.qty.minus(prev.qty).context(less)?;
    let cash = r.cash.minus(prev.cash).context(less)?;
    let fee = r.fee_asset.minus(prev.fee_asset).context(less)?;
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
    let mut closed_round: Option<(String, Amount, Amount, Amount, Amount)> = None;
    let mut buy_net_added = ZERO;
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
                if prev.qty == ZERO
                    && let Some(existing_pk) = portfolio.find_key(&intent.market, &intent.leader)
                {
                    // A ledger from before leftovers were written off can still hold one.
                    portfolio.write_off_leftover(&existing_pk)?;
                }
                let (net_shares, total_cash) = if intent.fee_in_cash {
                    // Predict v2 buy: buyer receives full shares and pays fee in USDT on top.
                    ensure!(
                        r.cash <= intent.requested
                            && r.cash <= r.qty.ceil_ratio(intent.limit, ONE)?
                            && r.fee_asset < r.cash,
                        "买入超限"
                    );
                    // Defense-in-depth (B13): alert, lock, and pause if actual Predict v2 fee
                    // exceeds the pre-computed `fee_hold`.
                    let fee_slack = Amount(1_000_000_000_000);
                    if intent.fee_hold > ZERO && r.fee_asset > intent.fee_hold.plus(fee_slack)? {
                        let why = format!(
                            "Predict v2 买入异常手续费：实扣 {} U 超过预占上限 {} U",
                            crate::units::short(r.fee_asset),
                            crate::units::short(intent.fee_hold)
                        );
                        db::lock_with(c, &intent.market, "订单手续费异常，需先核对", &why)?;
                        db::pause(c, &format!("abnormal_fee:{hash}"), &why)?;
                        db::audit(
                            c,
                            "abnormal_fee",
                            json!({
                                "market": intent.market,
                                "hash": hash,
                                "fee_hold": intent.fee_hold,
                                "fee_asset": r.fee_asset,
                                "cash": r.cash,
                                "qty": r.qty,
                            }),
                        )?;
                        db::emit(
                            c,
                            &format!("abnormal_fee:{hash}:{}", r.fee_asset.0),
                            "异常手续费告警",
                            time,
                            &format!("市场 {} · 订单 {hash}\n{why}", intent.market),
                        )?;
                    }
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
                buy_net_added = net_shares;
                let pre_cash = if live {
                    if already_in_wallet {
                        live_cash(c)?.unwrap_or(portfolio.cash).plus(total_cash)?
                    } else {
                        portfolio.cash
                    }
                } else {
                    ZERO
                };
                // Resolve this `(market, leader)` slot first so `has_other_open` and same-direction
                // rebate-window isolation account for other wallets' open positions in the same market.
                let pk = if let Some(existing) = portfolio.find_key(&intent.market, &intent.leader)
                {
                    existing
                } else if let Some((archived_key, archived_pos)) =
                    portfolio.position_for(c, &intent.market, &intent.leader)?
                {
                    portfolio
                        .positions
                        .insert(archived_key.clone(), archived_pos);
                    c.execute(
                        "DELETE FROM kv WHERE key=?",
                        [format!("closed_pos:{archived_key}")],
                    )?;
                    archived_key
                } else {
                    let risk = Risk::load(c, cfg)?;
                    let legacy_taken = portfolio.positions.contains_key(&intent.market)
                        || db::get::<Position>(c, &format!("closed_pos:{}", intent.market))?
                            .is_some();
                    pos_key(
                        &intent.market,
                        &intent.leader,
                        risk.copy_mode == crate::risk::CopyMode::Independent || legacy_taken,
                    )
                };
                let has_other_open = portfolio
                    .positions
                    .iter()
                    .any(|(k, pos)| k != &pk && pos.qty >= MIN_SHARES);
                // P0 safety: if another wallet already holds an open position on the same
                // `(market, dir)`, permanently close the snapshot-rebate window on BOTH existing
                // positions and this new position so later exits can never cross-attribute rebates,
                // dust, or manual shares across wallets.
                let mut other_same_dir_open = false;
                for (k, other) in &mut portfolio.positions {
                    if k != &pk
                        && pos_market(k) == intent.market
                        && other.dir == intent.dir
                        && other.qty >= MIN_SHARES
                    {
                        other_same_dir_open = true;
                        other.rebate_checked_height = u64::MAX;
                    }
                }
                let p = portfolio
                    .positions
                    .entry(pk.clone())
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
                        buy_fee_shares: ZERO,
                        rebate_shares: ZERO,
                        buy_proof_height: 0,
                        rebate_checked_height: 0,
                        pre_buy_shares: ZERO,
                        adds: 0,
                        last_buy_ms: 0,
                        buy_order_hashes: Vec::new(),
                    });
                ensure!(p.leader == intent.leader, "跟随账号不匹配");
                if prev.qty == ZERO {
                    if intent.is_add && p.qty >= MIN_SHARES {
                        ensure!(p.dir == intent.dir, "不能混合不同方向的持仓");
                        if !intent.same_order_partial {
                            p.adds = p.adds.saturating_add(1);
                        }
                        // Permanently close snapshot rebate window once multiple buys stack on the
                        // same leg so post-add snapshots can never mix pre-add and post-add shares.
                        p.rebate_checked_height = u64::MAX;
                    } else {
                        ensure!(p.qty == ZERO, "已有策略敞口");
                        p.opens += 1;
                        p.adds = 0;
                        p.dir = intent.dir;
                        p.sold = false;
                        p.leg_cost = ZERO;
                        p.leg_proceeds = ZERO;
                        p.buy_fee_shares = ZERO;
                        p.rebate_shares = ZERO;
                        p.buy_proof_height = 0;
                        p.rebate_checked_height = 0;
                        p.pre_buy_shares = intent.pre_buy_shares;
                        p.last_buy_ms = 0;
                        p.buy_order_hashes.clear();
                    }
                }
                if other_same_dir_open {
                    p.rebate_checked_height = u64::MAX;
                }
                ensure!(p.dir == intent.dir, "不能混合不同方向的持仓");
                p.qty = p.qty.plus(net_shares)?;
                p.basis = p.basis.plus(total_cash)?;
                p.spent = p.spent.plus(total_cash)?;
                p.leg_cost = p.leg_cost.plus(total_cash)?;
                p.last_buy_ms = p.last_buy_ms.max(time);
                let followed = intent.source_order_hash.as_deref().unwrap_or_default();
                for order in crate::net_pos::orders_in(followed) {
                    if !p.bought_with(order) && p.buy_order_hashes.len() < 64 {
                        p.buy_order_hashes.push(order.to_owned());
                    }
                }
                if !intent.fee_in_cash && fee > ZERO {
                    p.buy_fee_shares = p.buy_fee_shares.plus(fee)?;
                    let bh =
                        db::get::<u64>(c, &format!("buy_proof_height:{hash}"))?.or_else(|| {
                            if other_same_dir_open {
                                None
                            } else {
                                db::get::<u64>(c, &format!("buy_proof_height:{}", intent.market))
                                    .ok()
                                    .flatten()
                            }
                        });
                    if let Some(bh) = bh
                        && bh > 0
                    {
                        p.buy_proof_height = p.buy_proof_height.max(bh);
                    }
                }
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
                    if !already_in_wallet {
                        shift_unredeemed_last_cash(c, -cash_i)?;
                    }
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
                let pk = portfolio
                    .find_key(&intent.market, &intent.leader)
                    .context("无策略持仓")?;
                let p = portfolio.positions.get_mut(&pk).context("无策略持仓")?;
                ensure!(
                    p.leader == intent.leader && p.dir == intent.dir && p.qty >= delta,
                    "不能卖出非策略净份额"
                );
                let cost = p.basis.ratio(delta, p.qty)?;
                if p.leg_cost == ZERO {
                    if let Some((rcost, rproc)) =
                        reconstruct_leg_totals(c, &intent.market, &p.leader, p.dir)?
                    {
                        p.leg_cost = rcost;
                        p.leg_proceeds = rproc;
                    } else {
                        p.leg_cost = p.basis;
                    }
                }
                p.leg_proceeds = p.leg_proceeds.plus(net)?;
                p.qty = p.qty.minus(delta)?;
                p.basis = p.basis.minus(cost)?;
                p.sold = true;
                p.seq = intent.seq;
                let sell_opens = p.opens;
                record_partial_sell_day(c, &pk, sell_opens, beijing_day(time), cost, net)?;
                if live && already_in_wallet {
                    realize_global_day_loss(c, &mut portfolio, cost, net, false)?;
                    if let Some(wallet) = live_cash(c)? {
                        portfolio.cash = wallet;
                    }
                } else {
                    realize_global_day_loss(c, &mut portfolio, cost, net, true)?;
                    if live {
                        db::put(c, "cash_dirty", &true)?;
                    }
                }
                if live {
                    let pre_i = i128::try_from(pre_cash.0).unwrap_or(i128::MAX);
                    let net_i = i128::try_from(net.0).unwrap_or(i128::MAX);
                    let base_before = read_baseline(c)?.unwrap_or(pre_i);
                    write_baseline(c, base_before.saturating_add(net_i))?;
                    if !already_in_wallet {
                        shift_unredeemed_last_cash(c, net_i)?;
                    }
                }
            }
        }
    }
    let active_pk = portfolio.find_key(&intent.market, &intent.leader);
    // Only write off sub-minimum dust and close the round for streak accounting once a sell
    // reaches a terminal status (FILLED / PARTIAL_CANCELLED). Writing off during PENDING
    // partial fills would zero out the final fill's shares and reject its receipt.
    if intent.side == Side::Sell
        && matches!(status, Status::Filled | Status::PartialCancelled)
        && let Some(ref pk) = active_pk
    {
        let leftover_basis = portfolio
            .positions
            .get(pk)
            .filter(|p| p.qty > ZERO && p.qty < MIN_SHARES)
            .map_or(ZERO, |p| p.basis);
        if leftover_basis > ZERO {
            if let Some(p) = portfolio.positions.get_mut(pk) {
                p.qty = ZERO;
                p.basis = ZERO;
            }
            realize_global_day_loss(c, &mut portfolio, leftover_basis, ZERO, false)?;
        }
        if let Some(pos) = portfolio.positions.get_mut(pk)
            && pos.qty == ZERO
        {
            let today_day = beijing_day(time);
            let rec_key = format!("risk_rec:{pk}:{}", pos.opens);
            if pos.leg_cost > ZERO && !db::flag(c, &rec_key)? {
                let (day_cost, day_credit) = if let Some(ledger) =
                    db::get::<PartialSellLedger>(c, &partial_sell_key(pk))?
                    && ledger.opens == pos.opens
                {
                    let (sc, np) = ledger
                        .by_day
                        .get(&today_day)
                        .copied()
                        .unwrap_or((ZERO, ZERO));
                    (sc.plus(leftover_basis)?, np)
                } else {
                    (pos.leg_cost, pos.leg_proceeds)
                };
                closed_round = Some((
                    pos.leader.clone(),
                    pos.leg_cost,
                    pos.leg_proceeds,
                    day_cost,
                    day_credit,
                ));
                db::put(c, &rec_key, &true)?;
                pos.leg_cost = ZERO;
                pos.leg_proceeds = ZERO;
            }
            pos.buy_fee_shares = ZERO;
            pos.rebate_shares = ZERO;
            pos.buy_proof_height = 0;
            pos.rebate_checked_height = 0;
            pos.pre_buy_shares = ZERO;
            pos.adds = 0;
            pos.last_buy_ms = 0;
            pos.buy_order_hashes.clear();
            c.execute(
                "DELETE FROM kv WHERE key IN (?1,?2,?3)",
                params![
                    format!("exit_gap:{pk}"),
                    format!("ideal_goal:{pk}:{}", intent.dir),
                    partial_sell_key(pk)
                ],
            )?;
        }
    }
    let bought = matches!(status, Status::Filled | Status::PartialCancelled);
    if let Some(ref pk) = active_pk
        && intent.side == Side::Buy
        && bought
    {
        intent.written_off = write_off_trifle(c, cfg, &mut portfolio, pk, &intent, time)?;
    }
    if intent.side == Side::Buy
        && delta > ZERO
        && intent.written_off.is_none()
        && let Some(ref pk) = active_pk
    {
        let qty = portfolio.positions[pk].qty;
        if intent.is_add {
            for prefix in ["goal", "ideal_goal"] {
                let k = format!("{prefix}:{pk}:{}", intent.dir);
                let next_goal = match db::get::<Amount>(c, &k)? {
                    Some(prev_goal) => prev_goal.plus(buy_net_added)?.min(qty),
                    None => qty,
                };
                db::put(c, &k, &next_goal)?;
            }
        } else {
            db::put(c, &format!("goal:{pk}:{}", intent.dir), &qty)?;
            db::put(c, &format!("ideal_goal:{pk}:{}", intent.dir), &qty)?;
            c.execute("DELETE FROM kv WHERE key=?", [format!("exit_gap:{pk}")])?;
        }
        // A01: If the target wallet sold or went flat while this BUY was in flight, scale
        // `goal`/`ideal_goal` immediately, record `exit_gap:{pk}`, and pause opening so the
        // queued deferred PendingExit (or operator) closes the stranded position immediately.
        let if_key = in_flight_buy_sell_key(&intent.market, &intent.leader, intent.dir);
        if let Some(ev) = db::get::<InFlightBuySell>(c, &if_key)? {
            let scaled_goal = if ev.target_after == ZERO || ev.target_before == ZERO {
                ZERO
            } else {
                qty.ratio(ev.target_after, ev.target_before)?.min(qty)
            };
            db::put(c, &format!("goal:{pk}:{}", intent.dir), &scaled_goal)?;
            db::put(c, &format!("ideal_goal:{pk}:{}", intent.dir), &scaled_goal)?;
            // Less than this can never be sold, so there is no exit to look after.
            if qty.saturating_sub(scaled_goal) >= MIN_SHARES {
                let (exit, then) =
                    if crate::engine::exit_waits(c, &intent.market, &intent.leader, intent.dir)? {
                        ("等待退出队列平仓", "已排队退出并暂停新开仓")
                    } else {
                        (
                            "没有排队退出，请核对持仓",
                            "没有自动卖出，已暂停新开仓，请核对持仓",
                        )
                    };
                db::put(
                    c,
                    &format!("exit_gap:{pk}"),
                    &crate::engine::ExitGap {
                        market: intent.market.clone(),
                        leader: intent.leader.clone(),
                        dir: intent.dir,
                        actual_qty: qty,
                        ideal_qty: scaled_goal,
                        gap_qty: qty.minus(scaled_goal)?,
                        target_before: ev.target_before,
                        target_after: ev.target_after,
                        reason: format!(
                            "买入在途期间目标已减仓或清仓，已重算目标仓位并暂停新开仓，{exit}"
                        ),
                        fill_id: ev.fill_id.clone(),
                        time,
                    },
                )?;
                db::pause(
                    c,
                    &format!("in_flight_buy_sell:{pk}:{}", ev.time),
                    &format!(
                        "市场 {} 买单成交时目标已减仓/清仓（目标剩余 {} 份，我方 {} 份），{then}",
                        intent.market,
                        crate::units::short(ev.target_after),
                        crate::units::short(qty)
                    ),
                )?;
            }
        }
    }
    if intent.side == Side::Buy && !status.open() {
        // The mark is of a sale while this buy was open, and it is open no longer. Left here
        // after a result whose fills had all been booked before, it kept every later buy of
        // this side from being sent.
        let if_key = in_flight_buy_sell_key(&intent.market, &intent.leader, intent.dir);
        c.prepare_cached("DELETE FROM kv WHERE key=?")?
            .execute([if_key])?;
    }
    portfolio.save(c)?;
    // Update TargetNetPosition state on terminal BUY transitions (paper & live identical).
    if intent.side == Side::Buy
        && let Some(desired) = intent.net_desired_qty
        && matches!(
            status,
            Status::Filled | Status::PartialCancelled | Status::Cancelled | Status::Failed
        )
    {
        let risk_now = Risk::load(c, cfg)?;
        let our_qty = active_pk
            .as_deref()
            .and_then(|pk| portfolio.positions.get(pk))
            .filter(|p| p.dir == intent.dir)
            .map_or(ZERO, |p| p.qty);
        let net_got = if intent.fee_in_cash {
            r.qty
        } else {
            r.qty.saturating_sub(r.fee_asset)
        };
        let planned = intent.net_planned_delta.unwrap_or(ZERO);
        let normal_planned = planned.saturating_sub(intent.net_catchup_shares);
        let mut st =
            crate::net_pos::NetTrackState::load(c, &intent.market, &intent.leader, intent.dir)?
                .unwrap_or_else(|| {
                    crate::net_pos::NetTrackState::new(
                        &intent.market,
                        &intent.leader,
                        intent.dir,
                        time,
                    )
                });
        // A10: Never allow a stale BUY from a previous round (or while `waiting_new_round`) to
        // push/consume gaps, clear `small_accum`, or mutate `takeover_mode` in the new round!
        let stale_round =
            intent.net_round_id.is_some_and(|rid| rid != st.round_id) || st.waiting_new_round;
        // Made ahead of a buy that has come since and that this order alone held up: what it
        // did not get is made up for like any buy that an order on its way held up. One that
        // filled whole is short of nothing but its fee, as any other order is.
        let held_up = st.waited_for(&intent.source) && status != Status::Filled;
        let noted = if held_up {
            let order = intent.source_order_hash.as_deref().unwrap_or_default();
            crate::net_pos::noted_orders(order)
        } else {
            Vec::new()
        };
        if stale_round {
            st.last_our_qty = our_qty;
            st.last_updated_ms = time;
            st.save(c)?;
        } else {
            // B02: Unify gap creation & expiry checks to signal timestamp (not late terminal time).
            let gap_ts = if intent.signal_time_ms > 0 {
                intent.signal_time_ms
            } else {
                time
            };
            st.last_our_qty = our_qty;
            st.last_desired_qty = desired;
            st.deviation_bps = crate::net_pos::compute_deviation_bps(our_qty, desired);
            st.price_improved_overbuy = our_qty > desired && desired > ZERO;
            st.last_updated_ms = time;
            // P0-1: `full_sync` manual takeover is strictly ONE-SHOT — once the first post-takeover
            // BUY settles (filled, partial, or zero-fill terminal), transition to `full_sync_done` so
            // later misses strictly obey `catchup_enabled`, `lot.max_price`, `catchup_max_age_ms`,
            // and `catchup_max_order`.
            if st.takeover_mode.as_deref() == Some("full_sync") {
                st.takeover_mode = Some("full_sync_done".to_owned());
            }
            if net_got > ZERO {
                if intent.net_clears_small_accum {
                    st.small_accum.clear();
                }
                if intent.requote_attempt > 0 {
                    // P1-3: A `#rq1` requote filled — clear/decrement any GapLot recorded by the
                    // initial zero-fill attempt for this exact source fill so no orphan remains.
                    let mut rem = net_got;
                    for lot in &mut st.pending_gaps {
                        if rem == ZERO {
                            break;
                        }
                        if lot.source_fill_id == intent.source && lot.round_id == st.round_id {
                            let take = lot.remaining_shares.min(rem);
                            lot.remaining_shares = lot.remaining_shares.saturating_sub(take);
                            rem = rem.saturating_sub(take);
                        }
                    }
                    st.pending_gaps.retain(|lot| {
                        lot.round_id == st.round_id && lot.remaining_shares >= MIN_SHARES
                    });
                }
                if intent.net_catchup_shares > ZERO {
                    // Consume catch-up lots ONLY for the filled net shares above normal increment
                    // (or full filled net shares when normal_planned == 0), enforcing worst-case
                    // signed limit (`intent.limit`) rather than blended average fill price.
                    let catchup_filled = net_got
                        .saturating_sub(normal_planned)
                        .min(intent.net_catchup_shares);
                    if catchup_filled > ZERO && !intent.net_catchup_lots.is_empty() {
                        // Against the buys this order was made for. Taking the oldest on
                        // record instead left the one bought on record, to be bought again
                        // with the next buy, whenever an older one was too old to be made
                        // up for and still within `catchup_max_age_ms`.
                        st.consume_refills(&intent.net_catchup_lots, catchup_filled)?;
                    } else if catchup_filled > ZERO {
                        // An order of an older version, which did not say which.
                        let rules_now = crate::risk::wallet_rules(c)?;
                        let in_flight_only = !crate::net_pos::effective_catchup(
                            &risk_now,
                            rules_now.get(&intent.leader),
                        );
                        let consume_price = if risk_now.catchup_use_current_limit {
                            ZERO
                        } else {
                            intent.limit
                        };
                        let _ = st.consume_gaps_filtered(
                            catchup_filled,
                            gap_ts,
                            crate::net_pos::effective_catchup_age_ms(&risk_now),
                            consume_price,
                            in_flight_only,
                        )?;
                    }
                }
                let shortfall = normal_planned.saturating_sub(net_got);
                if shortfall >= MIN_SHARES {
                    st.push_gap(crate::net_pos::GapLot {
                        source_fill_id: intent.source.clone(),
                        created_ms: gap_ts,
                        max_price: intent.limit,
                        remaining_shares: shortfall,
                        round_id: st.round_id,
                        reason: if held_up {
                            crate::net_pos::OWN_ORDER_OPEN.to_owned()
                        } else if status == Status::PartialCancelled {
                            "部分成交余量未满".to_owned()
                        } else {
                            "买单成交份额低于计划".to_owned()
                        },
                        target_qty_at_miss: st.last_target_qty,
                        signal: intent.signal.clone(),
                        orders: noted,
                    });
                    if held_up {
                        st.last_in_flight_vwap = intent.vwap;
                    }
                }
                st.last_action = if st.price_improved_overbuy {
                    "成交（价格改善略超目标比例，不补买也不强卖）".to_owned()
                } else if intent.net_catchup_shares > ZERO {
                    "同步加仓含漏单补齐".to_owned()
                } else if intent.is_add {
                    "净持仓同步加仓".to_owned()
                } else {
                    "净持仓同步开仓".to_owned()
                };
            } else {
                // Zero-fill terminal (Cancelled / Failed): NEVER consume existing pending_gaps!
                // Subtract shares that remain queued inside `st.small_accum` so they are not
                // double-counted into both `small_accum` and `pending_gaps`.
                let small_still_queued = if intent.net_clears_small_accum {
                    st.small_accum.pending_shares
                } else {
                    ZERO
                };
                let normal_for_gap = normal_planned.saturating_sub(small_still_queued);
                if normal_for_gap >= MIN_SHARES {
                    st.push_gap(crate::net_pos::GapLot {
                        source_fill_id: intent.source.clone(),
                        created_ms: gap_ts,
                        max_price: intent.limit,
                        remaining_shares: normal_for_gap,
                        round_id: st.round_id,
                        reason: if held_up {
                            crate::net_pos::OWN_ORDER_OPEN.to_owned()
                        } else {
                            "下单后零成交作废".to_owned()
                        },
                        target_qty_at_miss: st.last_target_qty,
                        signal: intent.signal.clone(),
                        orders: noted,
                    });
                    if held_up {
                        st.last_in_flight_vwap = intent.vwap;
                    }
                }
                st.last_action = "下单后零成交作废（已记入待补齐）".to_owned();
            }
            let _ = crate::net_pos::maybe_emit_deviation_alert(c, &risk_now, &mut st, time)?;
            st.save(c)?;
        }
    }
    if intent.side == Side::Sell
        && matches!(status, Status::Filled | Status::PartialCancelled)
        && let Some(mut st) =
            crate::net_pos::NetTrackState::load(c, &intent.market, &intent.leader, intent.dir)?
    {
        let our_qty = active_pk
            .as_deref()
            .and_then(|pk| portfolio.positions.get(pk))
            .filter(|p| p.dir == intent.dir)
            .map_or(ZERO, |p| p.qty);
        st.last_our_qty = our_qty;
        st.deviation_bps = crate::net_pos::compute_deviation_bps(our_qty, st.last_desired_qty);
        st.price_improved_overbuy = our_qty > st.last_desired_qty && st.last_desired_qty > ZERO;
        st.last_updated_ms = time;
        st.save(c)?;
    }
    if r.qty > ZERO {
        intent.slippage = r.cash.ratio(ONE, r.qty)?.diff(intent.vwap);
    }
    intent.status = status;
    intent.filled = r;
    // A buy sent as IOC was to take what the book had. A part of it is its regular result:
    // the position has it, and in net position mode the rest is noted as missed, which
    // catch-up makes up for where that is turned on.
    intent.part_by_design = intent.side == Side::Buy
        && intent.ioc
        && status == Status::PartialCancelled
        && end == End::Usual;
    let by_design = intent.part_by_design;
    c.prepare_cached("UPDATE intents SET status=?,data=? WHERE hash=?")?
        .execute(params![
            status.name(),
            serde_json::to_string(&intent)?,
            hash
        ])?;
    if let Some((leader, cost, net, day_cost, day_credit)) = closed_round {
        crate::risk::record_wallet_round_result_with_day(
            c, cfg, &leader, cost, net, day_cost, day_credit, time,
        )?;
        // B04: Accumulate per-market PnL in `market_round:{market}` and only bump the global
        // streak once all sub-positions in that market have closed (or at settlement).
        let mr_key = format!("market_round:{}", intent.market);
        let mut acc = db::get::<MarketRoundAcc>(c, &mr_key)?.unwrap_or_default();
        acc.cost = acc.cost.plus(cost)?;
        acc.credit = acc.credit.plus(net)?;
        let other_open_in_market = portfolio
            .positions
            .iter()
            .any(|(k, x)| pos_market(k) == intent.market && x.qty >= MIN_SHARES);
        let other_pending_in_market = db::pending(c, Some(&intent.market))?;
        if !other_open_in_market && !other_pending_in_market {
            acc.count(c, cfg, &intent.market, time)?;
        }
        db::put(c, &mr_key, &acc)?;
    }
    // A sell cut short has nothing left to check when its rest was written off, or is worth
    // next to nothing.
    let rest = intent.requested.saturating_sub(intent.filled.qty);
    let exited = intent.side == Side::Sell
        && status == Status::PartialCancelled
        && (active_pk
            .as_deref()
            .and_then(|pk| portfolio.positions.get(pk))
            .is_some_and(|p| p.qty == ZERO)
            || crate::engine::trifle(c, &intent.market, rest));
    if matches!(
        status,
        Status::Unknown | Status::Failed | Status::PartialCancelled
    ) && !exited
        && !by_design
    {
        let kept = db::get::<String>(c, &unsettled_key(hash))?;
        if status == Status::Unknown {
            // The reason comes first: a list of pauses shows only the start of each.
            let why = kept.map_or(String::new(), |why| format!("：{why}"));
            let next = if !db::lifts_left(c)? {
                "之前几笔订单的结果也确认得太慢，这次不会自动恢复。请检查网络、节点和 Predict 接口，核对持仓后人工解除"
            } else if intent.ioc && intent.side == Side::Buy {
                // A part of such a buy is a regular result as well.
                "结果确认后，如果是全部成交、部分成交（这是 IOC 买单，其余由平台正常取消）或没有成交，又没有别的暂停原因，会自动恢复开仓。否则核对剩余持仓后人工解除"
            } else {
                "结果确认后，如果是全部成交或没有成交，又没有别的暂停原因，会自动恢复开仓。否则核对剩余持仓后人工解除"
            };
            let text = format!(
                "订单结果不明{why}\n市场 {}，策略订单 {hash}，禁止重复提交\n{next}",
                intent.market
            );
            // Under a name of its own: this pause can end by itself, and one for what
            // became of the order, or for buys that never left, must not end with it.
            db::pause(c, &unsettled_key(hash), &text)?;
        } else {
            let why = kept.map_or(String::new(), |why| format!("\n原因：{why}"));
            db::pause(
                c,
                hash,
                &format!(
                    "{}，市场 {}，策略订单 {}，禁止重复提交，需核对剩余持仓{why}",
                    status.name(),
                    intent.market,
                    hash
                ),
            )?;
        }
    }
    if !status.open() {
        c.prepare_cached("DELETE FROM kv WHERE key=?")?
            .execute([unsettled_key(hash)])?;
    }
    if intent.side == Side::Sell || intent.written_off.is_some() {
        TotalLoss::check(c)?;
    }
    Ok(delta)
}

/// Verifies and attributes a STRICT same-block legacy taker fee rebate (shares transferred back
/// atomically in the exact same block as a legacy CTF BUY match) to the strategy position,
/// strictly refusing unverified, pre-existing, post-sell, multi-wallet ambiguous, or later-block
/// manual share transfers (BUG 01).
///
/// Safety invariants:
/// 1. Only runs when the market has no pending/unknown orders, exactly ONE open strategy position
///    holds `(market, dir)`, `!pos.sold`, `pos.buy_proof_height > 0`, and `snapshot_height == pos.buy_proof_height`.
/// 2. Any snapshot at `snapshot_height > pos.buy_proof_height` NEVER absorbs surplus into `pos.qty`
///    (a later-block balance increase could be a user manual transfer/buy!); instead it closes the
///    rebate window and records any surplus as `unattributed_shares` (excluded from auto-sell).
/// 3. Runs at most once per `pos.buy_proof_height` (`pos.rebate_checked_height < pos.buy_proof_height`).
/// 4. Subtracts `pos.pre_buy_shares` and bounds by `pos.buy_fee_shares - pos.rebate_shares`.
pub fn reconcile_fee_rebate_in(
    c: &Connection,
    p: &mut Portfolio,
    market: &str,
    dir: Direction,
    actual: Amount,
    snapshot_height: u64,
    time: i64,
) -> Result<Amount> {
    reconcile_fee_rebate_verified(c, p, market, dir, actual, snapshot_height, time, true)
}

/// Like `reconcile_fee_rebate_in`, requiring `has_explicit_rebate_proof == true` (verified
/// on-chain rebate transfer event in the same tx/block) before crediting `extra` shares into
/// strategy `pos.qty`. When `has_explicit_rebate_proof == false`, even a same-block balance
/// snapshot delta is NEVER absorbed into strategy `qty` and is recorded as `unattributed_shares`.
#[allow(clippy::too_many_arguments)]
pub fn reconcile_fee_rebate_verified(
    c: &Connection,
    p: &mut Portfolio,
    market: &str,
    dir: Direction,
    actual: Amount,
    snapshot_height: u64,
    time: i64,
    has_explicit_rebate_proof: bool,
) -> Result<Amount> {
    if db::pending(c, Some(market))? {
        return Ok(ZERO);
    }
    let matching_keys: Vec<String> = p
        .positions
        .iter()
        .filter(|(k, pos)| pos_market(k) == market && pos.dir == dir && pos.qty >= MIN_SHARES)
        .map(|(k, _)| k.clone())
        .collect();
    if matching_keys.len() > 1 {
        let mut changed = false;
        for k in &matching_keys {
            if let Some(pos) = p.positions.get_mut(k)
                && pos.rebate_checked_height != u64::MAX
            {
                pos.rebate_checked_height = u64::MAX;
                changed = true;
            }
        }
        if changed {
            p.save(c)?;
        }
        return Ok(ZERO);
    }
    if matching_keys.is_empty() {
        return Ok(ZERO);
    }
    let pk = matching_keys[0].clone();
    let Some(pos) = p.positions.get_mut(&pk) else {
        return Ok(ZERO);
    };
    let buy_height = pos.buy_proof_height;
    if pos.sold
        || pos.dir != dir
        || pos.qty < MIN_SHARES
        || buy_height == 0
        || snapshot_height < buy_height
        || pos.rebate_checked_height >= buy_height
    {
        return Ok(ZERO);
    }
    let expected_total = pos.qty.plus(pos.pre_buy_shares)?;
    let extra = actual.saturating_sub(expected_total);
    let max_rebate = pos.buy_fee_shares.saturating_sub(pos.rebate_shares);
    if extra == ZERO {
        pos.rebate_checked_height = buy_height;
        p.save(c)?;
        return Ok(ZERO);
    }
    // BUG 01 / Section 13 P0 guard: Predict fee rebates settle atomically in `buy_height` AND
    // require explicit on-chain rebate transfer provenance. A balance snapshot delta alone (even
    // in the same block!) or any later-block snapshot could reflect a user manual buy/transfer
    // and MUST NEVER be absorbed into strategy `qty`!
    let later_block = snapshot_height > buy_height;
    if !has_explicit_rebate_proof || later_block || max_rebate == ZERO || extra > max_rebate {
        let ledger_qty = pos.qty;
        let pre_buy = pos.pre_buy_shares;
        pos.rebate_checked_height = buy_height;
        p.save(c)?;
        let reason = if !has_explicit_rebate_proof {
            "unverified_balance_delta"
        } else if later_block {
            "later_block_snapshot"
        } else {
            "exceeds_fee_cap"
        };
        db::put(
            c,
            &format!("unattributed_shares:{market}:{dir}"),
            &json!({
                "market": market,
                "position_key": pk,
                "dir": dir,
                "extra": extra,
                "ledger": ledger_qty,
                "pre_buy_shares": pre_buy,
                "actual": actual,
                "buy_height": buy_height,
                "snapshot_height": snapshot_height,
                "has_explicit_rebate_proof": has_explicit_rebate_proof,
                "reason": reason,
                "time_ms": time,
            }),
        )?;
        db::audit(
            c,
            "extra_shares_unattributed",
            json!({
                "market": market,
                "position_key": pk,
                "dir": dir,
                "ledger": ledger_qty,
                "pre_buy_shares": pre_buy,
                "actual": actual,
                "extra": extra,
                "max_rebate": max_rebate,
                "buy_height": buy_height,
                "height": snapshot_height,
                "later_block": later_block,
                "has_explicit_rebate_proof": has_explicit_rebate_proof,
            }),
        )?;
        return Ok(ZERO);
    }
    let qty_before = pos.qty;
    let sold = pos.sold;
    pos.qty = pos.qty.plus(extra)?;
    pos.rebate_shares = pos.rebate_shares.plus(extra)?;
    pos.rebate_checked_height = buy_height;
    let qty_after = pos.qty;
    let buy_fee = pos.buy_fee_shares;
    let total_rebate = pos.rebate_shares;
    p.save(c)?;
    if !sold {
        for prefix in ["goal", "ideal_goal"] {
            let k = format!("{prefix}:{pk}:{dir}");
            if let Some(prev_goal) = db::get::<Amount>(c, &k)? {
                db::put(c, &k, &prev_goal.plus(extra)?)?;
            }
        }
    }
    let rkey = format!("rebate:{pk}");
    let mut summary = db::get::<FeeRebateSummary>(c, &rkey)?.unwrap_or_default();
    match dir {
        Direction::U => summary.up = summary.up.plus(extra)?,
        Direction::D => summary.down = summary.down.plus(extra)?,
    }
    summary.total = summary.total.plus(extra)?;
    summary.height = snapshot_height;
    summary.time = time;
    db::put(c, &rkey, &summary)?;
    db::audit(
        c,
        "fee_rebate",
        json!({
            "market": market,
            "position_key": pk,
            "dir": dir,
            "extra": extra,
            "buy_fee": buy_fee,
            "total_rebate": total_rebate,
            "qty_before": qty_before,
            "qty_after": qty_after,
            "height": snapshot_height,
        }),
    )?;
    Ok(extra)
}

/// Standalone wrapper around `reconcile_fee_rebate_in` that loads the current portfolio.
pub fn reconcile_fee_rebate(
    c: &Connection,
    cfg: &Config,
    market: &str,
    dir: Direction,
    actual: Amount,
    snapshot_height: u64,
    time: i64,
) -> Result<Amount> {
    let mut p = Portfolio::load(c, cfg, time)?;
    reconcile_fee_rebate_in(c, &mut p, market, dir, actual, snapshot_height, time)
}

/// A buy that is over and leaves its position with fewer shares than can ever be sold has
/// opened nothing. Kept as a position, it would bar its market until the end: to more of
/// the same side, to the other side and, where one wallet at a time has a market, to all
/// other wallets. So what it cost is booked as lost and the market is as it was before. What
/// was spent there stays spent, for the limits. Returns the cost, or `None` if the position
/// is one to hold.
fn write_off_trifle(
    c: &Connection,
    cfg: &Config,
    portfolio: &mut Portfolio,
    pk: &str,
    buy: &Intent,
    time: i64,
) -> Result<Option<Amount>> {
    let Some(p) = portfolio.positions.get_mut(pk) else {
        return Ok(None);
    };
    if p.qty == ZERO || p.qty >= MIN_SHARES {
        return Ok(None);
    }
    let cost = p.basis;
    *p = Position {
        leader: p.leader.clone(),
        dir: p.dir,
        qty: ZERO,
        basis: ZERO,
        spent: p.spent,
        // It was this buy that had opened the position: one that was there is added to.
        opens: p.opens.saturating_sub(1),
        sold: true,
        seq: p.seq,
        leg_cost: ZERO,
        leg_proceeds: ZERO,
        buy_fee_shares: ZERO,
        rebate_shares: ZERO,
        buy_proof_height: 0,
        rebate_checked_height: 0,
        pre_buy_shares: ZERO,
        adds: 0,
        last_buy_ms: 0,
        buy_order_hashes: Vec::new(),
    };
    if p.opens > 0 {
        // What was held here before may have been of the other side.
        let mut q =
            c.prepare_cached("SELECT data FROM intents WHERE market=? ORDER BY rowid DESC")?;
        for row in q.query_map([&buy.market], |r| r.get::<_, String>(0))? {
            let i: Intent = serde_json::from_str(&row?)?;
            if i.side == Side::Buy
                && i.leader == buy.leader
                && i.hash != buy.hash
                && i.written_off.is_none()
                && i.filled.qty > ZERO
            {
                p.dir = i.dir;
                break;
            }
        }
    }
    for key in [
        format!("goal:{pk}:{}", buy.dir),
        format!("ideal_goal:{pk}:{}", buy.dir),
        format!("exit_gap:{pk}"),
    ] {
        c.prepare_cached("DELETE FROM kv WHERE key=?")?
            .execute([key])?;
    }
    realize_global_day_loss(c, portfolio, cost, ZERO, false)?;
    // A loss of the wallet's day, but no round that it lost.
    crate::risk::record_wallet_round_result_with_day(
        c,
        cfg,
        &buy.leader,
        ZERO,
        ZERO,
        cost,
        ZERO,
        time,
    )?;
    Ok(Some(cost))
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
    let market_keys: Vec<String> = p
        .positions
        .keys()
        .filter(|k| pos_market(k) == m.id)
        .cloned()
        .collect();
    let mut settled_outcomes: Vec<(String, Amount, Amount, Amount, Amount)> = Vec::new();
    let mut total_basis = ZERO;
    let mut total_paid = ZERO;
    let today_day = beijing_day(time);
    if !market_keys.is_empty() {
        for pk in &market_keys {
            if let Some(pos) = p.positions.get_mut(pk) {
                let paid = if pos.dir == winner { pos.qty } else { ZERO };
                let basis = pos.basis;
                let leader = pos.leader.clone();
                let opens = pos.opens;
                let rec_key = format!("risk_rec:{pk}:{opens}");
                let already_recorded = db::flag(c, &rec_key)?;
                let (round_cost, round_proceeds) = if pos.leg_cost > ZERO {
                    (pos.leg_cost, pos.leg_proceeds)
                } else if pos.sold
                    && pos.qty > ZERO
                    && let Some((rcost, rproc)) =
                        reconstruct_leg_totals(c, &m.id, &leader, pos.dir)?
                {
                    (rcost, rproc)
                } else {
                    (basis, pos.leg_proceeds)
                };
                let round_credit = round_proceeds.plus(paid)?;
                let (day_cost, day_credit) = if let Some(ledger) =
                    db::get::<PartialSellLedger>(c, &partial_sell_key(pk))?
                    && ledger.opens == opens
                {
                    let (sc, np) = ledger
                        .by_day
                        .get(&today_day)
                        .copied()
                        .unwrap_or((ZERO, ZERO));
                    (basis.plus(sc)?, paid.plus(np)?)
                } else if pos.last_buy_ms == 0 || beijing_day(pos.last_buy_ms) == today_day {
                    (round_cost, round_credit)
                } else {
                    (basis, paid)
                };
                pos.qty = ZERO;
                pos.basis = ZERO;
                pos.leg_cost = ZERO;
                pos.leg_proceeds = ZERO;
                pos.buy_fee_shares = ZERO;
                pos.rebate_shares = ZERO;
                pos.buy_proof_height = 0;
                pos.rebate_checked_height = 0;
                pos.pre_buy_shares = ZERO;
                pos.adds = 0;
                pos.last_buy_ms = 0;
                pos.buy_order_hashes.clear();
                total_basis = total_basis.plus(basis)?;
                total_paid = total_paid.plus(paid)?;
                if round_cost > ZERO && !already_recorded {
                    db::put(c, &rec_key, &true)?;
                    settled_outcomes.push((leader, round_cost, round_credit, day_cost, day_credit));
                }
            }
        }
        let has_other_open = p.positions.values().any(|x| x.qty >= MIN_SHARES);
        if live {
            realize_global_day_loss(c, &mut p, total_basis, total_paid, false)?;
            let now_cash = if db::flag(c, "cash_dirty")? {
                p.cash
            } else {
                live_cash(c)?.unwrap_or(p.cash)
            };
            let now_i = i128::try_from(now_cash.0).unwrap_or(i128::MAX);
            let mut lots = read_unredeemed_lots(c)?;
            let mut meta = read_unredeemed_lot_meta(c)?;
            if total_paid > ZERO {
                lots.push(total_paid);
                let token_contract = if m.protocol == crate::protocol::Protocol::Predict {
                    crate::config::PREDICT_POSITION.to_owned()
                } else {
                    match (m.is_yield_bearing, m.is_neg_risk) {
                        (false, _) => "0x22da1810b194ca018378464a58f6ac2b10c9d244".to_owned(),
                        (true, false) => "0x9400f8ad57e9e0f352345935d6d3175975eb1d9f".to_owned(),
                        (true, true) => "0xf64b0b318aaf83bd9071110af24d24445719a07f".to_owned(),
                    }
                };
                let token_id = m
                    .tokens
                    .iter()
                    .find_map(|(tok, d)| (*d == winner).then(|| tok.clone()))
                    .unwrap_or_default();
                if meta.len() + 1 == lots.len() {
                    meta.push(UnredeemedLot {
                        market: m.id.clone(),
                        token_contract,
                        token_id,
                        qty: total_paid,
                    });
                }
            }
            let baseline = read_baseline(c)?.unwrap_or(now_i);
            let gained = Amount(now_i.saturating_sub(baseline).max(0) as u128);
            let (mut matched, mut remaining) = match_redemption_lots(&lots, gained);
            let mut exact_cum = matched > ZERO;
            if matched == ZERO
                && let Some(prev_s) = db::get::<String>(c, "unredeemed_last_cash")?
                && let Ok(prev_i) = prev_s.parse::<i128>()
                && now_i > prev_i
            {
                let step_gain = Amount((now_i - prev_i) as u128);
                let (m2, r2) = match_redemption_lots(&lots, step_gain);
                if m2 > ZERO {
                    matched = m2;
                    remaining = r2;
                    exact_cum = false;
                }
            }
            let next_base = if remaining.is_empty() && !has_other_open && exact_cum {
                now_i
            } else if matched > ZERO {
                baseline.saturating_add(i128::try_from(matched.0).unwrap_or(i128::MAX))
            } else if lots.is_empty() && !has_other_open {
                now_i
            } else {
                baseline
            };
            if meta.len() == lots.len() {
                let mut rem_counts = remaining.clone();
                let mut kept_meta = Vec::new();
                for entry in meta {
                    if let Some(pos) = rem_counts.iter().position(|&a| a == entry.qty) {
                        rem_counts.remove(pos);
                        kept_meta.push(entry);
                    }
                }
                write_unredeemed_lot_meta(c, &kept_meta)?;
            }
            write_unredeemed_lots(c, &remaining)?;
            write_baseline(c, next_base)?;
            db::put(c, "unredeemed_last_cash", &now_i.to_string())?;
        } else {
            realize_global_day_loss(c, &mut p, total_basis, total_paid, true)?;
        }
        p.save(c)?;
    }
    for pk in market_keys
        .iter()
        .map(String::as_str)
        .chain(std::iter::once(m.id.as_str()))
    {
        c.execute(
            "DELETE FROM kv WHERE key IN (?1,?2,?3,?4)",
            params![
                format!("exit_gap:{pk}"),
                format!("ideal_goal:{pk}:U"),
                format!("ideal_goal:{pk}:D"),
                partial_sell_key(pk)
            ],
        )?;
    }
    let mut combined_cost = ZERO;
    let mut combined_credit = ZERO;
    for (leader, cost, credit, day_cost, day_credit) in settled_outcomes {
        combined_cost = combined_cost.plus(cost)?;
        combined_credit = combined_credit.plus(credit)?;
        crate::risk::record_wallet_round_result_with_day(
            c, cfg, &leader, cost, credit, day_cost, day_credit, time,
        )?;
    }
    // B04: Combine with any earlier partial-wallet early exits in this market and count at most ONCE.
    let mr_key = format!("market_round:{}", m.id);
    let mut acc = db::get::<MarketRoundAcc>(c, &mr_key)?.unwrap_or_default();
    acc.cost = acc.cost.plus(combined_cost)?;
    acc.credit = acc.credit.plus(combined_credit)?;
    if acc.cost > ZERO {
        acc.count(c, cfg, &m.id, time)?;
        db::put(c, &mr_key, &acc)?;
    }
    TotalLoss::check(c)?;
    db::put(c, &key, &winner)?;
    let _ = crate::net_pos::on_market_settled(c, &m.id, time)?;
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

/// Total number of closed markets (`qty == ZERO`), counting both inline entries in `portfolio`
/// and archived `closed_pos:{market}` rows in `kv`.
pub fn closed_positions_count(c: &Connection, inline_closed: usize) -> Result<usize> {
    let archived: i64 = c
        .prepare_cached("SELECT count(*) FROM kv WHERE key>'closed_pos:' AND key<'closed_pos;'")?
        .query_row([], |r| r.get(0))?;
    Ok(inline_closed.saturating_add(archived.max(0) as usize))
}

/// Fetches up to `limit` newest archived closed positions (`closed_pos:{market}`), skipping any
/// position keys already present in `skip`. Scans keys only first, then deserializes at most `limit` rows.
pub fn recent_archived_closed(
    c: &Connection,
    skip: &std::collections::HashSet<String>,
    limit: usize,
) -> Result<Vec<(String, Position)>> {
    if limit == 0 {
        return Ok(vec![]);
    }
    let mut q = c.prepare_cached(
        "SELECT substr(key,12) FROM kv WHERE key>'closed_pos:' AND key<'closed_pos;'",
    )?;
    let mut ids: Vec<String> = q
        .query_map([], |r| r.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?
        .into_iter()
        .filter(|id| !skip.contains(id))
        .collect();
    ids.sort_by(|a, b| {
        let (ma, mb) = (pos_market(a), pos_market(b));
        (mb.len(), mb, b.as_str()).cmp(&(ma.len(), ma, a.as_str()))
    });
    let mut out = Vec::with_capacity(limit.min(ids.len()));
    for id in ids.into_iter().take(limit) {
        if let Some(pos) = db::get::<Position>(c, &format!("closed_pos:{id}"))? {
            out.push((id, pos));
        }
    }
    Ok(out)
}
