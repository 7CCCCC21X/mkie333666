//! Real-time target net-position proportional copy-trading (`SizingMode::TargetNetPosition`).
//!
//! All share, cash, ratio, gap, and deviation arithmetic uses exact 18-decimal `Amount` integers
//! (`u128` / `U256`) with ZERO floating-point math.
//!
//! Durable per-`(market, wallet, dir)` state lives in the existing SQLite `kv` table under
//! `net_track:{market}:{wallet}:{dir}` and `ord_track:{market}:{wallet}:{dir}`, requiring zero
//! SQLite schema changes and remaining 100% backward compatible and safely rollbackable.
use crate::{
    config::Config,
    db,
    orders::{OrderFillTracker, Portfolio},
    protocol::{Book, Direction, MIN_SHARES, Market, Protocol, Side},
    risk::{Risk, SizingMode, WalletRule, format_pct},
    units::{Amount, ONE, ZERO, clock, price, short},
};
use anyhow::{Result, bail, ensure};
use ethnum::U256;
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::BTreeMap;

/// SQLite `kv` prefix for per-`(market, wallet, dir)` net-position tracking state.
pub const NET_TRACK_PREFIX: &str = "net_track:";
/// SQLite `kv` prefix for per-`(market, wallet, dir)` incremental `OrderFillTracker` map.
pub const ORDER_TRACK_PREFIX: &str = "ord_track:";
/// Suggested default ratio (5%) when a user first enables `TargetNetPosition` in the UI.
/// Never hardcoded into trading math; always read from user-configured `Risk` / `WalletRule`.
pub const SUGGESTED_DEFAULT_RATIO: Amount = Amount(5 * ONE.0 / 100);
/// Default missed-fill catch-up max age (30 seconds) when `catchup_enabled` is turned on.
pub const DEFAULT_CATCHUP_MAX_AGE_MS: u32 = 30_000;
/// Hard upper bound for `catchup_max_age_ms` (5 minutes).
pub const MAX_CATCHUP_AGE_MS: u32 = 300_000;
/// Maximum structured `GapLot` records kept per `(market, wallet, dir)`.
pub const MAX_GAP_LOTS: usize = 32;
/// Maximum order hashes tracked in `ord_track:{market}:{wallet}:{dir}`.
pub const MAX_ORDER_TRACKERS: usize = 64;
/// Maximum basis points for deviation alert threshold (100%).
pub const MAX_DEVIATION_ALERT_BPS: u32 = 10_000;

/// One structured missed-fill catch-up lot recorded when a qualified target BUY could not be
/// fully copied. Never a timeless scalar: carries its originating fill ID, creation timestamp,
/// historical price ceiling, remaining shares, and round generation.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct GapLot {
    pub source_fill_id: String,
    pub created_ms: i64,
    /// Original historical buy price ceiling (`min(wallet_max_price, vwap + chase)`).
    /// Catch-up MUST NEVER execute above this historical ceiling.
    pub max_price: Amount,
    /// Exact remaining uncopied net strategy shares for this missed lot.
    pub remaining_shares: Amount,
    /// Target net-position round generation when created; invalidated on round reset.
    pub round_id: u32,
    pub reason: String,
    #[serde(default)]
    pub target_qty_at_miss: Amount,
}

/// Opt-in small-fill accumulator (`small_fill_accumulate`, default OFF) that collects consecutive
/// sub-min-order desired share increments until their sum meets `min_value` & `min_qty`.
/// NEVER bumps a sub-min order up to `min_value`.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct SmallAccum {
    pub pending_shares: Amount,
    pub pending_cash_est: Amount,
    pub fill_count: u32,
    pub first_ms: i64,
    pub last_ms: i64,
    pub round_id: u32,
    #[serde(default)]
    pub min_limit: Amount,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub fill_ids: Vec<String>,
}
impl SmallAccum {
    pub fn is_empty(&self) -> bool {
        self.pending_shares == ZERO
    }
    pub fn clear(&mut self) {
        *self = Self::default();
    }
}

/// Durable net-position tracking record for one `(market, wallet, dir)` under
/// `SizingMode::TargetNetPosition`.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct NetTrackState {
    pub market: String,
    pub wallet: String,
    pub dir: Direction,
    /// Monotonic round counter; incremented whenever target fully exits (`T == 0`).
    pub round_id: u32,
    /// True when the target already held `T > 0` while our confirmed strategy `H == 0`
    /// upon entering `TargetNetPosition` (new follow, mode switch, or re-enable).
    /// Blocks copying pre-existing position AND add-ons on top of it until target goes flat
    /// or the user explicitly confirms manual takeover.
    pub waiting_new_round: bool,
    /// Read-only snapshot of target balance when `waiting_new_round` or manual takeover began.
    #[serde(default)]
    pub baseline_target_qty: Amount,
    #[serde(default)]
    pub baseline_captured_ms: i64,
    #[serde(default)]
    pub baseline_reason: String,
    /// True if the user explicitly confirmed manual takeover of a pre-existing target position.
    #[serde(default)]
    pub taken_over: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub taken_over_ms: Option<i64>,
    /// `"future_only"` or `"full_sync"` when manually taken over.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub takeover_mode: Option<String>,
    /// FIFO missed-fill catch-up queue (only consumed on next qualified BUY when `catchup_enabled`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub pending_gaps: Vec<GapLot>,
    /// Opt-in small-fill accumulator (`small_fill_accumulate`).
    #[serde(default)]
    pub small_accum: SmallAccum,
    /// Last confirmed target net shares `T`.
    #[serde(default)]
    pub last_target_qty: Amount,
    /// Last confirmed strategy net shares `H`.
    #[serde(default)]
    pub last_our_qty: Amount,
    /// Last computed ideal net shares `D = effective_T * R`.
    #[serde(default)]
    pub last_desired_qty: Amount,
    /// Effective ratio `R` at last evaluation.
    #[serde(default)]
    pub last_ratio: Amount,
    /// Human-readable latest action/status description.
    #[serde(default)]
    pub last_action: String,
    #[serde(default)]
    pub last_updated_ms: i64,
    /// True when favorable FOK price improvement caused `H > D` (blocks new buys without auto-selling).
    #[serde(default)]
    pub price_improved_overbuy: bool,
    /// Exact integer signed deviation in basis points: `(H - D) * 10000 / D`.
    #[serde(default)]
    pub deviation_bps: i64,
    /// Last time a deviation alert was emitted (throttles repeated alerts).
    #[serde(default)]
    pub last_deviation_alert_ms: i64,
}

impl NetTrackState {
    pub fn key(market: &str, wallet: &str, dir: Direction) -> String {
        format!("{NET_TRACK_PREFIX}{market}:{wallet}:{dir}")
    }
    pub fn new(market: &str, wallet: &str, dir: Direction, time: i64) -> Self {
        Self {
            market: market.to_owned(),
            wallet: wallet.to_owned(),
            dir,
            round_id: 1,
            waiting_new_round: false,
            baseline_target_qty: ZERO,
            baseline_captured_ms: 0,
            baseline_reason: String::new(),
            taken_over: false,
            taken_over_ms: None,
            takeover_mode: None,
            pending_gaps: Vec::new(),
            small_accum: SmallAccum::default(),
            last_target_qty: ZERO,
            last_our_qty: ZERO,
            last_desired_qty: ZERO,
            last_ratio: ZERO,
            last_action: "初始化跟踪".to_owned(),
            last_updated_ms: time,
            price_improved_overbuy: false,
            deviation_bps: 0,
            last_deviation_alert_ms: 0,
        }
    }
    pub fn load(
        c: &Connection,
        market: &str,
        wallet: &str,
        dir: Direction,
    ) -> Result<Option<Self>> {
        db::get(c, &Self::key(market, wallet, dir))
    }
    pub fn save(&self, c: &Connection) -> Result<()> {
        db::put(c, &Self::key(&self.market, &self.wallet, self.dir), self)
    }
    /// Sum of remaining missed shares across all active `pending_gaps`.
    pub fn total_gap_shares(&self) -> Result<Amount> {
        self.pending_gaps
            .iter()
            .try_fold(ZERO, |acc, g| acc.plus(g.remaining_shares))
    }
    /// Removes expired or wrong-round gap lots and returns how many lots were pruned.
    pub fn prune_gaps(&mut self, now_ms: i64, max_age_ms: u32) -> usize {
        let before = self.pending_gaps.len();
        let age_limit = i64::from(if max_age_ms > 0 {
            max_age_ms
        } else {
            DEFAULT_CATCHUP_MAX_AGE_MS
        });
        let round = self.round_id;
        self.pending_gaps.retain(|lot| {
            lot.round_id == round
                && lot.remaining_shares >= MIN_SHARES
                && now_ms.saturating_sub(lot.created_ms) <= age_limit
        });
        before.saturating_sub(self.pending_gaps.len())
    }
    /// Appends or merges a structured missed-fill `GapLot`, bounded by `MAX_GAP_LOTS`.
    pub fn push_gap(&mut self, lot: GapLot) {
        if lot.remaining_shares < MIN_SHARES {
            return;
        }
        if let Some(existing) = self
            .pending_gaps
            .iter_mut()
            .find(|g| g.source_fill_id == lot.source_fill_id && g.round_id == lot.round_id)
        {
            existing.remaining_shares = lot.remaining_shares;
            existing.max_price = existing.max_price.min(lot.max_price);
            existing.reason = lot.reason;
            return;
        }
        self.pending_gaps.push(lot);
        if self.pending_gaps.len() > MAX_GAP_LOTS {
            let drop_n = self.pending_gaps.len() - MAX_GAP_LOTS;
            self.pending_gaps.drain(0..drop_n);
        }
    }
    /// Consumes `used_shares` from eligible FIFO `pending_gaps` (those matching `round_id`,
    /// unexpired, and with `lot.max_price >= effective_price_floor`).
    pub fn consume_gaps(
        &mut self,
        mut used_shares: Amount,
        now_ms: i64,
        max_age_ms: u32,
        exec_price: Amount,
    ) -> Result<Amount> {
        let age_limit = i64::from(if max_age_ms > 0 {
            max_age_ms
        } else {
            DEFAULT_CATCHUP_MAX_AGE_MS
        });
        let round = self.round_id;
        let mut consumed = ZERO;
        for lot in &mut self.pending_gaps {
            if used_shares == ZERO {
                break;
            }
            if lot.round_id != round
                || now_ms.saturating_sub(lot.created_ms) > age_limit
                || exec_price > lot.max_price
            {
                continue;
            }
            let take = lot.remaining_shares.min(used_shares);
            lot.remaining_shares = lot.remaining_shares.saturating_sub(take);
            used_shares = used_shares.saturating_sub(take);
            consumed = consumed.plus(take)?;
        }
        self.pending_gaps
            .retain(|lot| lot.round_id == round && lot.remaining_shares >= MIN_SHARES);
        Ok(consumed)
    }
    /// Handles target SELL transition `target_before -> target_after` on `(market, wallet, dir)`.
    /// - Full exit (`target_after < leftover`): invalidates all gaps & accumulator, lifts
    ///   `waiting_new_round`, advances `round_id`.
    /// - Partial sell (`0 < target_after < target_before`): shrinks every `GapLot` and
    ///   `small_accum.pending_shares` proportionally by `target_after / target_before` AND
    ///   scales `baseline_target_qty` proportionally if `future_only` takeover is active.
    pub fn on_target_sell(
        &mut self,
        target_before: Amount,
        target_after: Amount,
        leftover: Amount,
        our_after: Amount,
        ratio: Amount,
        time: i64,
    ) -> Result<()> {
        self.last_target_qty = target_after;
        self.last_our_qty = our_after;
        self.last_ratio = ratio;
        self.last_updated_ms = time;
        if target_after < leftover {
            self.round_id = self.round_id.saturating_add(1);
            self.waiting_new_round = false;
            self.baseline_target_qty = ZERO;
            self.baseline_captured_ms = 0;
            self.baseline_reason.clear();
            self.taken_over = false;
            self.taken_over_ms = None;
            self.takeover_mode = None;
            self.pending_gaps.clear();
            self.small_accum.clear();
            self.price_improved_overbuy = false;
            self.last_desired_qty = ZERO;
            self.deviation_bps = 0;
            self.last_action = "目标已清仓，轮次重置".to_owned();
            return Ok(());
        }
        if target_before > ZERO && target_after < target_before {
            for lot in &mut self.pending_gaps {
                lot.remaining_shares = lot.remaining_shares.ratio(target_after, target_before)?;
            }
            self.pending_gaps
                .retain(|lot| lot.remaining_shares >= MIN_SHARES);
            if !self.small_accum.is_empty() {
                self.small_accum.pending_shares = self
                    .small_accum
                    .pending_shares
                    .ratio(target_after, target_before)?;
                self.small_accum.pending_cash_est = self
                    .small_accum
                    .pending_cash_est
                    .ratio(target_after, target_before)?;
                if self.small_accum.pending_shares < MIN_SHARES {
                    self.small_accum.clear();
                }
            }
            if self.baseline_target_qty > ZERO {
                self.baseline_target_qty = self
                    .baseline_target_qty
                    .ratio(target_after, target_before)?;
            }
        }
        let eff_target = self.effective_target_qty(target_after);
        let desired = desired_net_shares(eff_target, ratio)?;
        self.last_desired_qty = desired;
        self.deviation_bps = compute_deviation_bps(our_after, desired);
        self.price_improved_overbuy = our_after > desired && desired > ZERO;
        self.last_action = "按目标减仓比例跟卖".to_owned();
        Ok(())
    }
    /// Effective target shares used for `D = effective_T * R`.
    /// When `future_only` takeover is active, subtracts `baseline_target_qty` so pre-existing
    /// shares are not retroactively chased while subsequent adds are scaled cleanly.
    pub fn effective_target_qty(&self, target_qty: Amount) -> Amount {
        if self.taken_over && self.takeover_mode.as_deref() == Some("future_only") {
            target_qty.saturating_sub(self.baseline_target_qty)
        } else {
            target_qty
        }
    }
    /// Short machine-readable status tag for Web Console & Telegram badges.
    pub fn status_tag(&self) -> &'static str {
        if self.waiting_new_round {
            "WAITING_NEW_ROUND"
        } else if !self.pending_gaps.is_empty() {
            "HAS_GAP"
        } else if !self.small_accum.is_empty() {
            "SMALL_ACCUM"
        } else if self.price_improved_overbuy {
            "OVERBUY_NO_ADD"
        } else if self.taken_over {
            "TAKEN_OVER"
        } else {
            "SYNCED"
        }
    }
    /// Human-readable Chinese status badge.
    pub fn status_cn(&self) -> &'static str {
        match self.status_tag() {
            "WAITING_NEW_ROUND" => "等待新轮（已有旧仓）",
            "HAS_GAP" => "有漏单待补齐",
            "SMALL_ACCUM" => "小额暂存待合并",
            "OVERBUY_NO_ADD" => "已超目标比例（不补买）",
            "TAKEN_OVER" => "已手动接管",
            _ => "比例同步中",
        }
    }
}

/// Exact integer `D = floor(target_net * ratio / 10^18)`.
pub fn desired_net_shares(target_net: Amount, ratio: Amount) -> Result<Amount> {
    target_net.cost(ratio)
}

/// Exact integer `(desired_D, buy_delta = max(0, D - our_net))`.
pub fn buy_delta_shares(
    target_net: Amount,
    ratio: Amount,
    our_net: Amount,
) -> Result<(Amount, Amount)> {
    let desired = desired_net_shares(target_net, ratio)?;
    Ok((desired, desired.saturating_sub(our_net)))
}

/// Exact signed basis-point deviation `(our - desired) * 10000 / desired`.
/// Returns `0` when `desired == 0 && our == 0`, or `+10000` when `desired == 0 && our > 0`.
pub fn compute_deviation_bps(our: Amount, desired: Amount) -> i64 {
    if desired == ZERO {
        return if our == ZERO { 0 } else { 10_000 };
    }
    if our >= desired {
        let diff = U256::from(our.0 - desired.0) * U256::from(10_000u64) / U256::from(desired.0);
        i64::try_from(diff).unwrap_or(i64::MAX)
    } else {
        let diff = U256::from(desired.0 - our.0) * U256::from(10_000u64) / U256::from(desired.0);
        -i64::try_from(diff).unwrap_or(i64::MAX)
    }
}

/// Formats signed basis-point deviation cleanly without floats (e.g. `-1250` -> `"-12.50%"`).
pub fn format_signed_bps(bps: i64) -> String {
    let sign = if bps > 0 {
        "+"
    } else if bps < 0 {
        "-"
    } else {
        ""
    };
    let abs = bps.unsigned_abs();
    let whole = abs / 100;
    let frac = abs % 100;
    if frac == 0 {
        format!("{sign}{whole}%")
    } else if frac.is_multiple_of(10) {
        format!("{sign}{whole}.{}%", frac / 10)
    } else {
        format!("{sign}{whole}.{frac:02}%")
    }
}

/// Returns effective `(sizing_mode, ratio)` for a wallet under global `risk` + optional `WalletRule`.
/// Returns `None` if fixed-amount sizing is active (no proportional ratio).
pub fn effective_sizing(risk: &Risk, rule: Option<&WalletRule>) -> Option<(SizingMode, Amount)> {
    if let Some(r) = rule.and_then(|r| r.ratio).filter(|&v| v > ZERO) {
        let mode = rule.and_then(|x| x.sizing_mode).unwrap_or(risk.sizing_mode);
        return Some((mode, r));
    }
    if rule.and_then(|r| r.fixed).is_some() {
        return None;
    }
    if risk.ratio > ZERO {
        let mode = rule.and_then(|x| x.sizing_mode).unwrap_or(risk.sizing_mode);
        return Some((mode, risk.ratio));
    }
    None
}

/// True when `TargetNetPosition` is active for this wallet.
pub fn is_net_position_mode(risk: &Risk, rule: Option<&WalletRule>) -> Option<Amount> {
    match effective_sizing(risk, rule) {
        Some((SizingMode::TargetNetPosition, ratio)) if ratio > ZERO => Some(ratio),
        _ => None,
    }
}

/// Effective `catchup_enabled` flag for a wallet (global `catchup_enabled == false` is a hard kill switch).
pub fn effective_catchup(risk: &Risk, rule: Option<&WalletRule>) -> bool {
    if !risk.catchup_enabled {
        return false;
    }
    rule.and_then(|r| r.catchup_enabled).unwrap_or(true)
}

/// Effective `small_fill_accumulate` flag for a wallet (global `small_fill_accumulate == false` is a hard kill switch).
pub fn effective_small_accum(risk: &Risk, rule: Option<&WalletRule>) -> bool {
    if !risk.small_fill_accumulate {
        return false;
    }
    rule.and_then(|r| r.small_fill_accumulate).unwrap_or(true)
}

/// Effective `catchup_max_age_ms` in milliseconds.
pub fn effective_catchup_age_ms(risk: &Risk) -> u32 {
    if risk.catchup_max_age_ms > 0 {
        risk.catchup_max_age_ms
    } else {
        DEFAULT_CATCHUP_MAX_AGE_MS
    }
}

/// Result of walking the visible ask book inside `limit` with exact Predict/Legacy fee math.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct NetBookPlan {
    pub gross_cap: Amount,
    pub cash_needed: Amount,
    pub est_net: Amount,
    pub est_fee_usdt: Amount,
    /// True when visible book depth inside `limit` reached `desired_net_shares`.
    pub reached: bool,
    /// True when the walk stopped because `max_cash_cap` was exhausted (rather than book depth).
    pub hit_cash_cap: bool,
}

/// Walks the visible ask book inside `limit` with exact Predict/Legacy integer fee math to find
/// the exact `NetBookPlan` needed to receive `desired_net_shares` net shares without exceeding
/// `max_cash_cap` (including USDT fees on Predict v2!).
///
/// - On `Protocol::Legacy`: buy fee is deducted from received shares, so `gross_cap` is
///   grossed up per price level so `gross - share_fee >= desired_net_shares` (capped by `max_cash_cap`).
/// - On `Protocol::Predict`: buy fee is paid in USDT on top of `cash`, so `net_shares == gross`,
///   and `cash + fee_usdt <= max_cash_cap` is enforced strictly at every price level.
pub fn gross_shares_for_net_buy(
    m: &Market,
    book: &Book,
    dir: Direction,
    desired_net_shares: Amount,
    max_cash_cap: Amount,
    limit: Amount,
) -> Result<NetBookPlan> {
    if desired_net_shares == ZERO || max_cash_cap == ZERO {
        return Ok(NetBookPlan::default());
    }
    let levels = book.levels(dir, Side::Buy)?;
    let mut plan = NetBookPlan::default();

    for (level_price, level_size) in levels {
        ensure!(level_price.0.is_multiple_of(m.tick()), "报价不符合市场精度");
        if level_price > limit {
            break;
        }
        let need_net = desired_net_shares.saturating_sub(plan.est_net);
        if need_net == ZERO {
            plan.reached = true;
            break;
        }
        let mut rate = ONE.ratio(Amount(m.fee_rate_bps as u128), Amount(10_000))?;
        for _ in 0..m.fee_exponent {
            rate = rate
                .ceil_ratio(level_price, ONE)?
                .ceil_ratio(ONE.minus(level_price)?, ONE)?;
        }
        let (gross_for_need, max_gross_by_cash) = if m.protocol == Protocol::Predict {
            let rem_budget = max_cash_cap.saturating_sub(plan.cash_needed.plus(plan.est_fee_usdt)?);
            let unit_total = level_price.plus(rate)?;
            let by_cash = if unit_total == ZERO {
                ZERO
            } else {
                rem_budget.ratio(ONE, unit_total)?
            };
            (need_net, by_cash)
        } else {
            let share_fee_rate = if m.fee_exponent == 0 {
                rate
            } else {
                rate.ceil_ratio(ONE, level_price)?
            };
            if share_fee_rate >= ONE {
                continue;
            }
            let keep_rate = ONE.minus(share_fee_rate)?;
            let mut gross_need = need_net.ceil_ratio(ONE, keep_rate)?;
            let est_fee = if m.fee_exponent == 0 {
                gross_need.ceil_ratio(rate, ONE)?
            } else {
                gross_need
                    .ceil_ratio(rate, ONE)?
                    .ceil_ratio(ONE, level_price)?
            };
            if gross_need.saturating_sub(est_fee) < need_net {
                let short_by = need_net.saturating_sub(gross_need.saturating_sub(est_fee));
                gross_need = gross_need.plus(short_by)?;
            }
            let rem_cash = max_cash_cap.saturating_sub(plan.cash_needed);
            let by_cash = rem_cash.ratio(ONE, level_price)?;
            (gross_need, by_cash)
        };

        let mut capped_by_cash =
            max_gross_by_cash < gross_for_need && max_gross_by_cash <= level_size;
        let mut take = gross_for_need.min(max_gross_by_cash).min(level_size);
        if take == ZERO {
            if max_gross_by_cash == ZERO && level_size > ZERO {
                plan.hit_cash_cap = true;
            }
            break;
        }
        let rem_cap = if m.protocol == Protocol::Predict {
            max_cash_cap.saturating_sub(plan.cash_needed.plus(plan.est_fee_usdt)?)
        } else {
            max_cash_cap.saturating_sub(plan.cash_needed)
        };
        let unit_cost = if m.protocol == Protocol::Predict {
            level_price.plus(rate)?
        } else {
            level_price
        };
        let mut level_cash = take.ceil_ratio(level_price, ONE)?;
        let (mut level_fee_usdt, mut level_net) = if m.protocol == Protocol::Predict {
            let f = take.ceil_ratio(rate, ONE)?;
            (f, take)
        } else if m.fee_exponent == 0 {
            let f_usdt = level_cash.ceil_ratio(rate, ONE)?;
            let f_shares = take.ceil_ratio(rate, ONE)?;
            (f_usdt, take.saturating_sub(f_shares))
        } else {
            let f_usdt = take.ceil_ratio(rate, ONE)?;
            let f_shares = f_usdt.ceil_ratio(ONE, level_price)?;
            (f_usdt, take.saturating_sub(f_shares))
        };
        // Exact 1-wei ceiling guard: independent ceil_ratio calls on cash and fee can overshoot
        // `rem_cap` by 1–2 wei; trim `take` deterministically so `spent <= max_cash_cap` holds strictly.
        for _ in 0..8 {
            let level_spend = if m.protocol == Protocol::Predict {
                level_cash.plus(level_fee_usdt)?
            } else {
                level_cash
            };
            if level_spend <= rem_cap || take == ZERO {
                break;
            }
            capped_by_cash = true;
            let over = level_spend.saturating_sub(rem_cap);
            let trim = if unit_cost > ZERO {
                over.ceil_ratio(ONE, unit_cost)?.max(Amount(1))
            } else {
                Amount(1)
            };
            take = take.saturating_sub(trim);
            if take == ZERO {
                level_cash = ZERO;
                level_fee_usdt = ZERO;
                level_net = ZERO;
                break;
            }
            level_cash = take.ceil_ratio(level_price, ONE)?;
            (level_fee_usdt, level_net) = if m.protocol == Protocol::Predict {
                let f = take.ceil_ratio(rate, ONE)?;
                (f, take)
            } else if m.fee_exponent == 0 {
                let f_usdt = level_cash.ceil_ratio(rate, ONE)?;
                let f_shares = take.ceil_ratio(rate, ONE)?;
                (f_usdt, take.saturating_sub(f_shares))
            } else {
                let f_usdt = take.ceil_ratio(rate, ONE)?;
                let f_shares = f_usdt.ceil_ratio(ONE, level_price)?;
                (f_usdt, take.saturating_sub(f_shares))
            };
        }
        if take == ZERO || level_cash == ZERO {
            if capped_by_cash {
                plan.hit_cash_cap = true;
            }
            break;
        }
        plan.gross_cap = plan.gross_cap.plus(take)?;
        plan.est_net = plan.est_net.plus(level_net)?;
        plan.cash_needed = plan.cash_needed.plus(level_cash)?;
        plan.est_fee_usdt = plan.est_fee_usdt.plus(level_fee_usdt)?;
        if plan.est_net >= desired_net_shares {
            plan.reached = true;
            break;
        }
        let spent_now = if m.protocol == Protocol::Predict {
            plan.cash_needed.plus(plan.est_fee_usdt)?
        } else {
            plan.cash_needed
        };
        if capped_by_cash || spent_now >= max_cash_cap {
            plan.hit_cash_cap = true;
            break;
        }
    }
    Ok(plan)
}

/// Persisted incremental `OrderFillTracker` map keyed by lowercase target `order_hash`
/// for one `(market, wallet, dir)`. Normalizes split / partial fills of the same economic
/// target order into exact non-overlapping deltas and detects whether an incoming fill
/// belongs to an already-seen order hash (so partial fills don't double-count `adds`).
pub fn record_order_fill(
    c: &Connection,
    market: &str,
    wallet: &str,
    dir: Direction,
    order_hash: &str,
    fill_qty: Amount,
    ratio: Amount,
) -> Result<(Amount, Amount, bool)> {
    if order_hash.is_empty() {
        return Ok((fill_qty, fill_qty.cost(ratio)?, false));
    }
    let key = format!("{ORDER_TRACK_PREFIX}{market}:{wallet}:{dir}");
    let mut map = db::get::<BTreeMap<String, OrderFillTracker>>(c, &key)?.unwrap_or_default();
    let norm = order_hash.to_ascii_lowercase();
    let seen_before = map.contains_key(&norm);
    let entry = map.entry(norm).or_default();
    let next_cum = entry.cumulative_source.plus(fill_qty)?;
    let (delta_source, delta_copy) = entry.apply_cumulative(next_cum, ratio)?;
    if map.len() > MAX_ORDER_TRACKERS
        && let Some(first_key) = map.keys().next().cloned()
    {
        map.remove(&first_key);
    }
    db::put(c, &key, &map)?;
    Ok((delta_source, delta_copy, seen_before))
}

/// Clears `ord_track` entries for `(market, wallet, dir)` when a round fully exits.
pub fn clear_order_trackers(
    c: &Connection,
    market: &str,
    wallet: &str,
    dir: Direction,
) -> Result<()> {
    let key = format!("{ORDER_TRACK_PREFIX}{market}:{wallet}:{dir}");
    c.prepare_cached("DELETE FROM kv WHERE key=?")?
        .execute([key])?;
    Ok(())
}

/// Loads all persisted `NetTrackState` rows across active or recent markets.
pub fn list_all(c: &Connection) -> Result<Vec<NetTrackState>> {
    let mut q =
        c.prepare("SELECT value FROM kv WHERE key>'net_track:' AND key<'net_track;' ORDER BY key")?;
    let mut out = Vec::new();
    for row in q.query_map([], |r| r.get::<_, String>(0))? {
        if let Ok(st) = serde_json::from_str::<NetTrackState>(&row?) {
            out.push(st);
        }
    }
    out.sort_by(|a, b| b.last_updated_ms.cmp(&a.last_updated_ms));
    Ok(out)
}

/// Proactively snapshots any pre-existing non-zero target holdings (`T >= MIN_SHARES`, our `H == 0`)
/// into `waiting_new_round = true` when a user switches to `TargetNetPosition`, enables a wallet,
/// or sets a per-wallet `TargetNetPosition` rule. Never places orders or alters `Portfolio`.
pub fn seed_waiting_for_existing_targets(
    c: &Connection,
    cfg: &Config,
    wallets: Option<&[String]>,
    time: i64,
) -> Result<usize> {
    seed_waiting_for_existing_targets_opts(c, cfg, wallets, false, time)
}

/// Like [`seed_waiting_for_existing_targets`], with `force_reseed = true` when genuinely
/// transitioning into `TargetNetPosition` (global mode switch, re-following a wallet, or
/// enabling per-wallet `TargetNetPosition`), ensuring prior completed-round `NetTrackState` rows
/// cannot bypass `waiting_new_round` isolation when `T > 0` and our `H == 0`.
pub fn seed_waiting_for_existing_targets_opts(
    c: &Connection,
    cfg: &Config,
    wallets: Option<&[String]>,
    force_reseed: bool,
    time: i64,
) -> Result<usize> {
    let risk = Risk::load(c, cfg)?;
    let rules = crate::risk::wallet_rules(c)?;
    let portfolio = Portfolio::load(c, cfg, time)?;
    let mut q = c.prepare("SELECT key, value FROM kv WHERE key>'target:' AND key<'target;'")?;
    let mut rows = q.query([])?;
    let mut seeded = 0usize;
    while let Some(r) = rows.next()? {
        let key: String = r.get(0)?;
        let val: String = r.get(1)?;
        let Some(rest) = key.strip_prefix("target:") else {
            continue;
        };
        let Some((market, wallet)) = rest.split_once(':') else {
            continue;
        };
        if let Some(filter) = wallets
            && !filter.iter().any(|w| w.eq_ignore_ascii_case(wallet))
        {
            continue;
        }
        // Skip already-settled markets.
        if db::get::<Direction>(c, &format!("winner:{market}"))?.is_some() {
            continue;
        }
        let Some(ratio) = is_net_position_mode(&risk, rules.get(wallet)) else {
            continue;
        };
        let Ok(t_val) = serde_json::from_str::<Value>(&val) else {
            continue;
        };
        let up = t_val
            .get("up")
            .and_then(|v| serde_json::from_value::<Amount>(v.clone()).ok())
            .unwrap_or(ZERO);
        let down = t_val
            .get("down")
            .and_then(|v| serde_json::from_value::<Amount>(v.clone()).ok())
            .unwrap_or(ZERO);
        for (dir, t_qty) in [(Direction::U, up), (Direction::D, down)] {
            if t_qty < MIN_SHARES {
                continue;
            }
            let our_qty = portfolio
                .find_open_for(market, wallet)
                .filter(|(_, p)| p.dir == dir)
                .map_or(ZERO, |(_, p)| p.qty);
            if our_qty >= MIN_SHARES {
                continue;
            }
            let existing = NetTrackState::load(c, market, wallet, dir)?;
            let mut st = match existing {
                None => NetTrackState::new(market, wallet, dir, time),
                Some(old) if force_reseed && !old.waiting_new_round && !old.taken_over => {
                    let mut next = old;
                    next.pending_gaps.clear();
                    next.small_accum.clear();
                    next.price_improved_overbuy = false;
                    next
                }
                Some(_) => continue,
            };
            st.waiting_new_round = true;
            st.baseline_target_qty = t_qty;
            st.baseline_captured_ms = time;
            st.baseline_reason =
                "开启净持仓跟单时目标已有持仓，默认等待其清仓后从新轮开始".to_owned();
            st.last_target_qty = t_qty;
            st.last_our_qty = ZERO;
            st.last_ratio = ratio;
            st.last_desired_qty = desired_net_shares(t_qty, ratio)?;
            st.deviation_bps = compute_deviation_bps(ZERO, st.last_desired_qty);
            st.last_action = "等待新轮（已有旧仓）".to_owned();
            st.last_updated_ms = time;
            st.save(c)?;
            seeded += 1;
        }
    }
    Ok(seeded)
}

/// Force-seeds `waiting_new_round = true` for one wallet newly transitioning into
/// `SizingMode::TargetNetPosition` (via per-wallet rule) without requiring `&Config`.
pub fn seed_waiting_for_wallet(
    c: &Connection,
    wallet: &str,
    ratio: Amount,
    time: i64,
) -> Result<usize> {
    if ratio == ZERO {
        return Ok(0);
    }
    let portfolio = db::get::<Portfolio>(c, "portfolio")?;
    let mut q = c.prepare("SELECT key, value FROM kv WHERE key>'target:' AND key<'target;'")?;
    let mut rows = q.query([])?;
    let mut seeded = 0usize;
    while let Some(r) = rows.next()? {
        let key: String = r.get(0)?;
        let val: String = r.get(1)?;
        let Some(rest) = key.strip_prefix("target:") else {
            continue;
        };
        let Some((market, w_addr)) = rest.split_once(':') else {
            continue;
        };
        if !w_addr.eq_ignore_ascii_case(wallet) {
            continue;
        }
        if db::get::<Direction>(c, &format!("winner:{market}"))?.is_some() {
            continue;
        }
        let Ok(t_val) = serde_json::from_str::<Value>(&val) else {
            continue;
        };
        let up = t_val
            .get("up")
            .and_then(|v| serde_json::from_value::<Amount>(v.clone()).ok())
            .unwrap_or(ZERO);
        let down = t_val
            .get("down")
            .and_then(|v| serde_json::from_value::<Amount>(v.clone()).ok())
            .unwrap_or(ZERO);
        for (dir, t_qty) in [(Direction::U, up), (Direction::D, down)] {
            if t_qty < MIN_SHARES {
                continue;
            }
            let our_qty = portfolio
                .as_ref()
                .and_then(|p| p.find_open_for(market, w_addr))
                .filter(|(_, p)| p.dir == dir)
                .map_or(ZERO, |(_, p)| p.qty);
            if our_qty >= MIN_SHARES {
                continue;
            }
            let mut st = match NetTrackState::load(c, market, w_addr, dir)? {
                None => NetTrackState::new(market, w_addr, dir, time),
                Some(old) if !old.waiting_new_round && !old.taken_over => {
                    let mut next = old;
                    next.pending_gaps.clear();
                    next.small_accum.clear();
                    next.price_improved_overbuy = false;
                    next
                }
                Some(_) => continue,
            };
            st.waiting_new_round = true;
            st.baseline_target_qty = t_qty;
            st.baseline_captured_ms = time;
            st.baseline_reason =
                "开启净持仓跟单时目标已有持仓，默认等待其清仓后从新轮开始".to_owned();
            st.last_target_qty = t_qty;
            st.last_our_qty = ZERO;
            st.last_ratio = ratio;
            st.last_desired_qty = desired_net_shares(t_qty, ratio)?;
            st.deviation_bps = compute_deviation_bps(ZERO, st.last_desired_qty);
            st.last_action = "等待新轮（已有旧仓）".to_owned();
            st.last_updated_ms = time;
            st.save(c)?;
            seeded += 1;
        }
    }
    Ok(seeded)
}

/// Invalidates all `NetTrackState` gaps & small-fill accumulators for a wallet when unfollowed/muted,
/// or for a market when settled.
pub fn clear_wallet_gaps(c: &Connection, wallet: &str, reason: &str, time: i64) -> Result<usize> {
    let all = list_all(c)?;
    let mut cleared = 0usize;
    for mut st in all {
        if !st.wallet.eq_ignore_ascii_case(wallet) {
            continue;
        }
        if !st.pending_gaps.is_empty() || !st.small_accum.is_empty() {
            st.pending_gaps.clear();
            st.small_accum.clear();
            st.last_action = reason.to_owned();
            st.last_updated_ms = time;
            st.save(c)?;
            cleared += 1;
        }
    }
    Ok(cleared)
}

/// Invalidates all `NetTrackState` gaps & accumulators for a settled market.
pub fn on_market_settled(c: &Connection, market: &str, time: i64) -> Result<usize> {
    let prefix = format!("{NET_TRACK_PREFIX}{market}:");
    let end = format!("{NET_TRACK_PREFIX}{market};");
    let mut q = c.prepare("SELECT key, value FROM kv WHERE key>?1 AND key<?2")?;
    let mut rows = q.query(params![prefix, end])?;
    let mut updated = Vec::new();
    while let Some(r) = rows.next()? {
        let val: String = r.get(1)?;
        if let Ok(mut st) = serde_json::from_str::<NetTrackState>(&val) {
            st.pending_gaps.clear();
            st.small_accum.clear();
            st.waiting_new_round = false;
            st.taken_over = false;
            st.last_action = "市场已结算，跟踪结束".to_owned();
            st.last_updated_ms = time;
            updated.push(st);
        }
    }
    drop(rows);
    drop(q);
    for st in &updated {
        st.save(c)?;
        clear_order_trackers(c, &st.market, &st.wallet, st.dir)?;
    }
    Ok(updated.len())
}

/// Read-only preview or confirmed execution of **手动接管已有持仓** (`POST /api/takeover`).
///
/// Safety guarantees:
/// 1. NEVER claims manual shares on the execution wallet into `Portfolio`.
/// 2. NEVER places an immediate un-signaled order or bypasses risk/price caps.
/// 3. Requires `risk.allow_manual_takeover == true` (opt-in, default OFF), active non-locked
///    market, zero pending orders, and `state.waiting_new_round == true`.
/// 4. Modes:
///    - `"future_only"` (default/safest): clears `waiting_new_round` and anchors
///      `baseline_target_qty = T` so only future target adds are followed proportionally.
///    - `"full_sync"`: clears `waiting_new_round` and sets `baseline_target_qty = 0` so the
///      NEXT qualified target BUY recalculates full `D = T × R - H` within all price & risk caps.
#[allow(clippy::too_many_arguments)]
pub fn manual_takeover(
    c: &Connection,
    cfg: &Config,
    market: &str,
    wallet: &str,
    dir: Direction,
    mode: &str,
    check_only: bool,
    time: i64,
) -> Result<Value> {
    let mode_norm = match mode.trim() {
        "" | "future_only" => "future_only",
        "full_sync" => "full_sync",
        other => bail!(crate::risk::Refused(format!(
            "不支持的接管模式：{other}（仅支持 future_only 或 full_sync）"
        ))),
    };
    let wallet_norm = crate::units::address(wallet)
        .map_err(|_| anyhow::Error::new(crate::risk::Refused("钱包地址格式不正确".into())))?;
    let risk = Risk::load(c, cfg)?;
    let rules = crate::risk::wallet_rules(c)?;
    let Some(ratio) = is_net_position_mode(&risk, rules.get(&wallet_norm)) else {
        bail!(crate::risk::Refused(
            "当前该钱包未启用「按目标实时净持仓比例」模式，无需手动接管".into()
        ));
    };
    if db::get::<Direction>(c, &format!("winner:{market}"))?.is_some() {
        bail!(crate::risk::Refused("该市场已结算，不能手动接管".into()));
    }
    if db::flag(c, &format!("lock:{market}"))? {
        bail!(crate::risk::Refused(
            "该市场当前已冻结，请先核对后再操作".into()
        ));
    }
    if db::pending(c, Some(market))? {
        bail!(crate::risk::Refused(
            "该市场存在未完成订单，暂不能手动接管".into()
        ));
    }
    let Some(mut st) = NetTrackState::load(c, market, &wallet_norm, dir)? else {
        bail!(crate::risk::Refused("未找到该市场的净持仓等待记录".into()));
    };
    if !st.waiting_new_round {
        bail!(crate::risk::Refused(
            "该持仓不在「等待新轮」状态，无需重复接管".into()
        ));
    }
    let target_qty = crate::engine::Engine::target_qty(c, market, &wallet_norm, dir)?
        .unwrap_or(st.last_target_qty);
    if target_qty < MIN_SHARES {
        bail!(crate::risk::Refused(
            "目标当前已空仓，将自动跟随新轮，无需手动接管".into()
        ));
    }
    let portfolio = Portfolio::load(c, cfg, time)?;
    let our_qty = portfolio
        .find_open_for(market, &wallet_norm)
        .filter(|(_, p)| p.dir == dir)
        .map_or(ZERO, |(_, p)| p.qty);
    let full_desired = desired_net_shares(target_qty, ratio)?;
    let desired = if mode_norm == "future_only" {
        ZERO
    } else {
        full_desired
    };
    let gap = desired.saturating_sub(our_qty);
    let who = crate::monitor::display_name(c, &wallet_norm)?;
    let mode_cn = if mode_norm == "future_only" {
        "仅跟随后续新增仓位（不追买已有旧仓）"
    } else {
        "下次目标合格买入时按完整净持仓差额同步（仍受单笔/单场/价格风控限制）"
    };
    let preview = json!({
        "check": check_only,
        "allow_manual_takeover": risk.allow_manual_takeover,
        "market": market,
        "wallet": wallet_norm,
        "name": who,
        "dir": dir,
        "mode": mode_norm,
        "mode_cn": mode_cn,
        "ratio": ratio,
        "ratio_pct": format_pct(ratio),
        "target_qty": target_qty,
        "our_qty": our_qty,
        "desired_qty": desired,
        "full_target_desired_qty": full_desired,
        "gap_shares": gap,
        "warnings": [
            "手动接管仅解除「等待新轮」隔离，不会立即盲目发单，也不会认领执行钱包中的任何手工持仓。",
            "后续仍须等待目标产生新的合格主动买入信号，并严格执行最高买价、追价、单笔、单场与当日亏损上限。",
            if risk.allow_manual_takeover {
                "已开启「允许手动接管已有旧持仓」开关，确认后立即生效。"
            } else {
                "当前未开启「允许手动接管已有旧持仓」开关：请在风控设置中先开启该开关后再确认执行。"
            }
        ],
    });
    if check_only {
        return Ok(preview);
    }
    if !risk.allow_manual_takeover {
        bail!(crate::risk::Refused(
            "未开启「允许手动接管已有旧持仓」开关，请先在风控设置中开启并保存后再执行接管".into()
        ));
    }
    st.waiting_new_round = false;
    st.taken_over = true;
    st.taken_over_ms = Some(time);
    st.takeover_mode = Some(mode_norm.to_owned());
    st.baseline_target_qty = if mode_norm == "future_only" {
        target_qty
    } else {
        ZERO
    };
    st.baseline_captured_ms = time;
    st.baseline_reason = format!("用户于 {} 手动接管（{mode_cn}）", clock(time));
    st.last_target_qty = target_qty;
    st.last_our_qty = our_qty;
    st.last_ratio = ratio;
    st.last_desired_qty = desired_net_shares(st.effective_target_qty(target_qty), ratio)?;
    st.deviation_bps = compute_deviation_bps(our_qty, st.last_desired_qty);
    st.last_action = format!("已手动接管（{mode_norm}）");
    st.last_updated_ms = time;
    st.save(c)?;
    db::audit(
        c,
        "net_takeover",
        json!({
            "market": market,
            "wallet": wallet_norm,
            "dir": dir,
            "mode": mode_norm,
            "target_qty": target_qty,
            "our_qty": our_qty,
            "desired_qty": desired,
            "ratio": ratio,
            "time_ms": time,
        }),
    )?;
    db::emit(
        c,
        &format!("takeover:{market}:{wallet_norm}:{dir}:{time}"),
        "手动接管已有持仓",
        time,
        &format!(
            "市场 {market} · {who}（{}）\n模式：{mode_cn}\n当前目标净持仓 {} 份，我方策略持仓 {} 份，比例 {}\n注意：不会立即发单，也不会认领手工持仓；将于下次目标合格主动买入时按风控执行。",
            dir.cn(),
            short(target_qty),
            short(our_qty),
            format_pct(ratio),
        ),
    )?;
    Ok(preview)
}

/// Formats a compact Chinese status summary of active `NetTrackState` rows for Telegram `/tracking`.
pub fn format_tracking_page(
    c: &Connection,
    cfg: &Config,
    filter: &str,
    time: i64,
) -> Result<String> {
    let risk = Risk::load(c, cfg)?;
    let rules = crate::risk::wallet_rules(c)?;
    let portfolio = Portfolio::load(c, cfg, time)?;
    let all = list_all(c)?;
    let filter_lc = filter.trim().to_ascii_lowercase();
    let mut lines = Vec::new();
    let mut shown = 0usize;
    for st in all {
        if db::get::<Direction>(c, &format!("winner:{}", st.market))?.is_some() {
            continue;
        }
        let who = crate::monitor::display_name(c, &st.wallet)?;
        if !filter_lc.is_empty()
            && !st.wallet.contains(&filter_lc)
            && !who.to_ascii_lowercase().contains(&filter_lc)
            && !st.market.contains(&filter_lc)
        {
            continue;
        }
        let t_live = crate::engine::Engine::target_qty(c, &st.market, &st.wallet, st.dir)?
            .unwrap_or(st.last_target_qty);
        let h_live = portfolio
            .find_open_for(&st.market, &st.wallet)
            .filter(|(_, p)| p.dir == st.dir)
            .map_or(ZERO, |(_, p)| p.qty);
        let ratio = is_net_position_mode(&risk, rules.get(&st.wallet)).unwrap_or(st.last_ratio);
        let eff_t = st.effective_target_qty(t_live);
        let d_live = desired_net_shares(eff_t, ratio)?;
        let dev = compute_deviation_bps(h_live, d_live);
        let gaps = st.total_gap_shares()?;
        let mut extra = String::new();
        if gaps > ZERO {
            extra.push_str(&format!(
                " · 漏单待补 {} 份（{} 笔）",
                short(gaps),
                st.pending_gaps.len()
            ));
        }
        if !st.small_accum.is_empty() {
            extra.push_str(&format!(
                " · 小额暂存 {} 份（{} 笔）",
                short(st.small_accum.pending_shares),
                st.small_accum.fill_count
            ));
        }
        lines.push(format!(
            "• 市场 {} · {} {}｜[{}]\n  目标 {} 份 · 我方 {} 份 · 理想 {} 份（{}，偏离 {}）{extra}",
            st.market,
            who,
            st.dir.cn(),
            st.status_cn(),
            short(t_live),
            short(h_live),
            short(d_live),
            format_pct(ratio),
            format_signed_bps(dev),
        ));
        shown += 1;
        if shown >= 20 {
            break;
        }
    }
    let header = if risk.sizing_mode == SizingMode::TargetNetPosition && risk.ratio > ZERO {
        format!(
            "净持仓比例跟踪（全局 {}，补齐：{}，小额合并：{}）",
            format_pct(risk.ratio),
            if risk.catchup_enabled {
                format!("开/{}秒", effective_catchup_age_ms(&risk) / 1000)
            } else {
                "关".into()
            },
            if risk.small_fill_accumulate {
                "开"
            } else {
                "关"
            },
        )
    } else {
        format!(
            "净持仓比例跟踪（全局当前为{}，发 /ratio 5% 50 net 可切换）",
            if risk.ratio > ZERO {
                risk.sizing_mode.cn()
            } else {
                "每单固定金额"
            }
        )
    };
    if lines.is_empty() {
        return Ok(format!("{header}\n\n当前没有进行中的净持仓跟踪记录。"));
    }
    Ok(format!("{header}\n\n{}", lines.join("\n\n")))
}

/// Formats active missed-fill `GapLot` records for Telegram `/gaps`.
pub fn format_gaps_page(c: &Connection, cfg: &Config, time: i64) -> Result<String> {
    let risk = Risk::load(c, cfg)?;
    let max_age_ms = i64::from(effective_catchup_age_ms(&risk));
    let all = list_all(c)?;
    let mut rows = Vec::new();
    for st in all {
        if st.pending_gaps.is_empty()
            || db::get::<Direction>(c, &format!("winner:{}", st.market))?.is_some()
        {
            continue;
        }
        let who = crate::monitor::display_name(c, &st.wallet)?;
        for lot in &st.pending_gaps {
            let age_s = time.saturating_sub(lot.created_ms).max(0) / 1000;
            let expired = time.saturating_sub(lot.created_ms) > max_age_ms;
            let state_tag = if expired { "已过期" } else { "有效" };
            rows.push(format!(
                "• 市场 {} · {} {}｜剩余 {} 份｜历史限价 {}｜{}秒前（{}）\n  原因：{}",
                st.market,
                who,
                st.dir.cn(),
                short(lot.remaining_shares),
                price(lot.max_price),
                age_s,
                state_tag,
                lot.reason,
            ));
            if rows.len() >= 25 {
                break;
            }
        }
        if rows.len() >= 25 {
            break;
        }
    }
    let mode_line = if risk.catchup_enabled {
        format!(
            "漏单补齐队列（补齐：已开启，有效期 {} 秒，仅在下次合格买入时触发）",
            max_age_ms / 1000
        )
    } else {
        "漏单补齐队列（补齐：已关闭，仅记录诊断；发 /catchup on 可开启）".to_owned()
    };
    if rows.is_empty() {
        return Ok(format!("{mode_line}\n\n当前没有待补齐的漏单记录。"));
    }
    Ok(format!("{mode_line}\n\n{}", rows.join("\n")))
}

/// Builds the JSON array for Web Console `report::positions()["net_tracking"]`.
pub fn report_tracking(
    c: &Connection,
    cfg: &Config,
    names: &BTreeMap<String, String>,
    time: i64,
) -> Result<Vec<Value>> {
    let risk = Risk::load(c, cfg)?;
    let rules = crate::risk::wallet_rules(c)?;
    let portfolio = Portfolio::load(c, cfg, time)?;
    let max_age_ms = i64::from(effective_catchup_age_ms(&risk));
    let all = list_all(c)?;
    let mut out = Vec::new();
    for st in all {
        let settled = db::get::<Direction>(c, &format!("winner:{}", st.market))?.is_some();
        if settled {
            continue;
        }
        let t_live = crate::engine::Engine::target_qty(c, &st.market, &st.wallet, st.dir)?
            .unwrap_or(st.last_target_qty);
        let h_live = portfolio
            .find_open_for(&st.market, &st.wallet)
            .filter(|(_, p)| p.dir == st.dir)
            .map_or(ZERO, |(_, p)| p.qty);
        let ratio = is_net_position_mode(&risk, rules.get(&st.wallet)).unwrap_or(st.last_ratio);
        let eff_t = st.effective_target_qty(t_live);
        let d_live = desired_net_shares(eff_t, ratio)?;
        let dev_bps = compute_deviation_bps(h_live, d_live);
        let valid_gaps: Vec<&GapLot> = st
            .pending_gaps
            .iter()
            .filter(|g| {
                g.round_id == st.round_id
                    && g.remaining_shares >= MIN_SHARES
                    && time.saturating_sub(g.created_ms) <= max_age_ms
            })
            .collect();
        let gap_shares = valid_gaps
            .iter()
            .try_fold(ZERO, |acc, g| acc.plus(g.remaining_shares))?;
        let locked = db::flag(c, &format!("lock:{}", st.market))?;
        let can_takeover = st.waiting_new_round && !locked && t_live >= MIN_SHARES;
        out.push(json!({
            "market": st.market,
            "wallet": st.wallet,
            "name": names.get(st.wallet.as_str()),
            "dir": st.dir,
            "round_id": st.round_id,
            "target_qty": t_live,
            "our_qty": h_live,
            "desired_qty": d_live,
            "ratio": ratio,
            "ratio_pct": format_pct(ratio),
            "deviation_bps": dev_bps,
            "deviation_pct": format_signed_bps(dev_bps),
            "waiting_new_round": st.waiting_new_round,
            "baseline_target_qty": st.baseline_target_qty,
            "baseline_reason": st.baseline_reason,
            "taken_over": st.taken_over,
            "takeover_mode": st.takeover_mode,
            "can_takeover": can_takeover,
            "allow_manual_takeover": risk.allow_manual_takeover,
            "pending_gaps_count": valid_gaps.len(),
            "pending_gaps_total": st.pending_gaps.len(),
            "pending_gaps_shares": gap_shares,
            "small_accum_shares": st.small_accum.pending_shares,
            "small_accum_count": st.small_accum.fill_count,
            "price_improved_overbuy": st.price_improved_overbuy,
            "status_tag": st.status_tag(),
            "status_cn": st.status_cn(),
            "last_action": st.last_action,
            "last_updated_ms": st.last_updated_ms,
            "locked": locked,
        }));
    }
    Ok(out)
}

/// Optional deviation warning check: emits a throttled Telegram/console alert when
/// `risk.net_deviation_alert_bps > 0` and `|H - D| / D >= threshold`.
pub fn maybe_emit_deviation_alert(
    c: &Connection,
    risk: &Risk,
    st: &mut NetTrackState,
    time: i64,
) -> Result<bool> {
    if risk.net_deviation_alert_bps == 0 || st.last_desired_qty < MIN_SHARES || st.waiting_new_round
    {
        return Ok(false);
    }
    let abs_bps = st.deviation_bps.unsigned_abs();
    if abs_bps < u64::from(risk.net_deviation_alert_bps) {
        return Ok(false);
    }
    // Throttle at most once per 60 seconds per (market, wallet, dir).
    if st.last_deviation_alert_ms > 0 && time.saturating_sub(st.last_deviation_alert_ms) < 60_000 {
        return Ok(false);
    }
    st.last_deviation_alert_ms = time;
    let who = crate::monitor::display_name(c, &st.wallet)?;
    let id = format!("net_dev:{}:{}:{}:{time}", st.market, st.wallet, st.dir);
    db::emit(
        c,
        &id,
        "持仓比例偏离提醒",
        time,
        &format!(
            "市场 {} · {} {}\n目标净持仓 {} 份，理想应持 {} 份（{}），实际策略持仓 {} 份，偏离 {}（阈值 {}）\n说明：偏离仅作提醒，机器人不会在无新信号时擅自追单或强平。",
            st.market,
            who,
            st.dir.cn(),
            short(st.last_target_qty),
            short(st.last_desired_qty),
            format_pct(st.last_ratio),
            short(st.last_our_qty),
            format_signed_bps(st.deviation_bps),
            format_signed_bps(i64::from(risk.net_deviation_alert_bps)),
        ),
    )
}
