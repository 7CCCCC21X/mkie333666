use crate::{
    config::{Config, Watchlist},
    db, follow, matches,
    orders::{self, Intent, Portfolio, Status},
    protocol::{Book, Direction, Fill, Log, MIN_SHARES, Market, Side},
    risk::Risk,
    units::*,
};
use anyhow::{Result, ensure};
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{
        Arc, Mutex, PoisonError,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Instant,
};

/// Maximum concurrent signals waiting for an orderbook limit pullback.
const MAX_PENDING_WAITS: usize = 64;
/// Authoritative SQLite `kv` key storing active limit-wait entries so memory and DB
/// can never diverge across SQLite transaction rollbacks or process restarts (P0-2).
const PENDING_WAITS_KEY: &str = "pending_waits";
/// Authoritative SQLite `kv` key storing queued independent follow-sell exits blocked solely
/// by another wallet's or same wallet's in-flight intent on the same market (A01, A02, A11).
pub const PENDING_EXITS_KEY: &str = "pending_exits";
const MAX_PENDING_EXITS: usize = follow::MOST * 2;
/// Monotonic process/Engine instance counter used to invalidate pre-restart limit waits (BUG 05).
static NEXT_BOOT_ID: AtomicU64 = AtomicU64::new(1);
/// SQLite `kv` key storing isolated shadow-only zero-fill re-quote experiment records (Item 11).
pub const SHADOW_REQUOTES_KEY: &str = "shadow_requotes";
/// Keep at most this many newest shadow zero-fill re-quote records in `kv`.
const MAX_SHADOW_REQUOTES: usize = 50;

/// Isolated read-only shadow experiment record after a strictly confirmed live zero-fill BUY
/// (`EXPIRED` / `CANCELLED`). NEVER creates real orders, reserves cash, or alters `portfolio`.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct ShadowRequote {
    pub orig_source: String,
    pub orig_hash: String,
    pub market: String,
    pub wallet: String,
    pub dir: Direction,
    pub venue_reason: String,
    pub target_cash: Amount,
    pub target_qty: Amount,
    pub vwap: Amount,
    pub limit: Amount,
    pub started_ms: i64,
    pub deadline_ms: i64,
    pub evaluated_ticks: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub best_seen_ask: Option<Amount>,
    pub max_fillable_cash: Amount,
    pub would_fill: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub would_fill_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub would_fill_avg: Option<Amount>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub would_fill_cash: Option<Amount>,
    /// `"WATCHING"` | `"WOULD_FILL"` | `"EXPIRED"` | `"CANCELLED"`
    pub final_status: String,
    pub note: String,
    /// `NetTrackState.round_id` at original signal time; round rollover cancels shadow watch (A10).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub net_round_id: Option<u32>,
}

/// Structured per-decision granular diagnostic record persisted at `kv["diag:{decision_id}"]`
/// (Item 8) so Web Console, Review, and Telegram can filter and inspect exact numeric miss causes
/// without breaking backward-compatible `decisions.reason` strings.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct DecisionDiag {
    pub cause_code: String,
    pub cause_cn: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_cash: Option<Amount>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_qty: Option<Amount>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub raw_vwap: Option<Amount>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recovered_vwap: Option<Amount>,
    #[serde(default)]
    pub tick_recovery_applied: bool,
    #[serde(default)]
    pub precision_boundary_hit: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ratio: Option<Amount>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub planned_budget: Option<Amount>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_price: Option<Amount>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub chase: Option<Amount>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub strict_limit: Option<Amount>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tick: Option<Amount>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_exec_tick: Option<Amount>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub best_ask: Option<Amount>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_ask: Option<Amount>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fillable_cash: Option<Amount>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fillable_qty: Option<Amount>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub coverage_pct: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub book_age_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub signal_lag_ms: Option<i64>,
    #[serde(default)]
    pub submitted: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub final_status: Option<String>,
    #[serde(default)]
    pub recorded_ms: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub waited_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wait_resolved_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub global_ratio: Option<Amount>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wallet_ratio: Option<Amount>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ratio_source: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_before: Option<Amount>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_after: Option<Amount>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub our_before: Option<Amount>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub desired_qty: Option<Amount>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub planned_delta: Option<Amount>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub catchup_shares: Option<Amount>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit_reason: Option<String>,
}

/// Loads recent shadow zero-fill re-quote experiment records (read-only).
pub fn load_shadow_requotes(c: &Connection) -> Result<Vec<ShadowRequote>> {
    Ok(db::get::<Vec<ShadowRequote>>(c, SHADOW_REQUOTES_KEY)?.unwrap_or_default())
}

fn save_shadow_requotes(c: &Connection, list: &[ShadowRequote]) -> Result<()> {
    if list.is_empty() {
        c.prepare_cached("DELETE FROM kv WHERE key=?")?
            .execute([SHADOW_REQUOTES_KEY])?;
    } else {
        db::put(c, SHADOW_REQUOTES_KEY, list)?;
    }
    Ok(())
}

/// Records an isolated, strictly shadow-only zero-fill re-quote candidate after a BUY order
/// reaches strictly terminal zero-fill `EXPIRED` or `CANCELLED`.
/// NEVER writes to `intents`, NEVER reserves cash, and NEVER submits any real order.
#[allow(clippy::too_many_arguments)]
pub fn record_shadow_zero_fill_requote(
    c: &Connection,
    cfg: &Config,
    market: &Market,
    orig_fill: &Fill,
    orig_hash: &str,
    total_cash: Amount,
    total_qty: Amount,
    vwap: Amount,
    limit: Amount,
    time: i64,
    venue_reason: &str,
) -> Result<bool> {
    if orig_fill.side != Side::Buy || !matches!(venue_reason, "EXPIRED" | "CANCELLED") {
        return Ok(false);
    }
    let risk = Risk::load(c, cfg)?;
    if !risk.requote_on_zero_fill || risk.limit_wait_ms == 0 {
        return Ok(false);
    }
    if time > market.valid_until
        || time >= market.end
        || market.end - time < cfg.cutoff
        || orig_fill.time > time + CLOCK_SKEW_MS
        || time - orig_fill.time > cfg.expiry
        || db::get::<Direction>(c, &format!("winner:{}", market.id))?.is_some()
    {
        return Ok(false);
    }
    let Some(orig) = Intent::by_hash(c, orig_hash)? else {
        return Ok(false);
    };
    if orig.status != Status::Cancelled || orig.filled.qty > ZERO || orig.requote_attempt > 0 {
        return Ok(false);
    }
    if db::flag(c, "pause")? || db::flag(c, "emergency")? || db::flag(c, "reorg")? {
        return Ok(false);
    }
    let st_now =
        crate::net_pos::NetTrackState::load(c, &market.id, &orig_fill.wallet, orig_fill.dir)?;
    if let Some(ref st) = st_now
        && (st.waiting_new_round || orig.net_round_id.is_some_and(|r| r != st.round_id))
    {
        return Ok(false);
    }
    let shadow_round_id = orig.net_round_id.or_else(|| st_now.map(|s| s.round_id));
    let target_now = db::get::<Target>(c, &format!("target:{}:{}", market.id, orig_fill.wallet))?
        .unwrap_or_default();
    if target_now.get(orig_fill.dir) < market.leftover()
        || target_now.get(orig_fill.dir.opposite()) >= market.leftover()
    {
        return Ok(false);
    }
    let max_valid = (orig_fill.time + cfg.expiry)
        .min(market.end - cfg.cutoff)
        .min(market.valid_until);
    let deadline = time
        .saturating_add(i64::from(risk.limit_wait_ms))
        .min(max_valid);
    if deadline <= time {
        return Ok(false);
    }
    let mut list = load_shadow_requotes(c)?;
    if list.iter().any(|x| x.orig_source == orig_fill.id) {
        return Ok(false);
    }
    list.push(ShadowRequote {
        orig_source: orig_fill.id.clone(),
        orig_hash: orig_hash.to_owned(),
        market: market.id.clone(),
        wallet: orig_fill.wallet.clone(),
        dir: orig_fill.dir,
        venue_reason: venue_reason.to_owned(),
        target_cash: total_cash,
        target_qty: total_qty,
        vwap,
        limit,
        started_ms: time,
        deadline_ms: deadline,
        evaluated_ticks: 0,
        best_seen_ask: None,
        max_fillable_cash: ZERO,
        would_fill: false,
        would_fill_ms: None,
        would_fill_avg: None,
        would_fill_cash: None,
        final_status: "WATCHING".to_owned(),
        note: format!(
            "影子实验观察中（原单零成交 {venue_reason}，最长观察 {}ms，不提交真实订单）",
            deadline - time
        ),
        net_round_id: shadow_round_id,
    });
    if list.len() > MAX_SHADOW_REQUOTES {
        let drop_n = list.len() - MAX_SHADOW_REQUOTES;
        list.drain(0..drop_n);
    }
    save_shadow_requotes(c, &list)?;
    Ok(true)
}

/// Evaluates watching shadow zero-fill re-quote candidates read-only against an incoming book.
/// Returns `(changed_count, still_watching)`. NEVER submits orders or mutates `intents`/`portfolio`.
pub fn evaluate_shadow_requotes(
    c: &Connection,
    cfg: &Config,
    market: &Market,
    book: &Book,
    time: i64,
) -> Result<(usize, bool)> {
    let mut list = load_shadow_requotes(c)?;
    if list.is_empty() {
        return Ok((0, false));
    }
    let risk = Risk::load(c, cfg)?;
    let rules = crate::risk::wallet_rules(c)?;
    let portfolio = Portfolio::load(c, cfg, time)?;
    let (pending_total, _, _) = orders::pending_buy_exposure_all(c)?;
    let free_cash = portfolio.cash.saturating_sub(pending_total);
    let mut changed = 0usize;
    let mut still_watching = false;
    for item in &mut list {
        if item.final_status != "WATCHING" {
            continue;
        }
        if time >= item.deadline_ms {
            item.final_status = "EXPIRED".to_owned();
            item.note = format!(
                "影子观察超时（共检查 {} 次盘口，最高可买 {} U，未产生真实订单）",
                item.evaluated_ticks,
                short(item.max_fillable_cash)
            );
            changed += 1;
            continue;
        }
        if item.market != market.id {
            still_watching = true;
            continue;
        }
        if !risk.requote_on_zero_fill || risk.limit_wait_ms == 0 {
            item.final_status = "CANCELLED".to_owned();
            item.note = "已关闭零成交影子重报实验".to_owned();
            changed += 1;
            continue;
        }
        if db::flag(c, "pause")? || db::flag(c, "emergency")? || db::flag(c, "reorg")? {
            item.final_status = "CANCELLED".to_owned();
            item.note = "影子观察期间触发暂停或急停".to_owned();
            changed += 1;
            continue;
        }
        if let Some(st) =
            crate::net_pos::NetTrackState::load(c, &market.id, &item.wallet, item.dir)?
            && (st.waiting_new_round || item.net_round_id.is_some_and(|r| r != st.round_id))
        {
            item.final_status = "CANCELLED".to_owned();
            item.note = "影子观察期间目标已切换新轮或等待新轮".to_owned();
            changed += 1;
            continue;
        }
        let target_now = db::get::<Target>(c, &format!("target:{}:{}", market.id, item.wallet))?
            .unwrap_or_default();
        if target_now.get(item.dir) < market.leftover()
            || target_now.get(item.dir.opposite()) >= market.leftover()
        {
            item.final_status = "CANCELLED".to_owned();
            item.note = "影子观察期间目标已减仓或双边持仓".to_owned();
            changed += 1;
            continue;
        }
        if book.time > time + CLOCK_SKEW_MS || time - book.time > cfg.book_age {
            still_watching = true;
            continue;
        }
        item.evaluated_ticks = item.evaluated_ticks.saturating_add(1);
        let rule = rules.get(&item.wallet);
        let (planned, share_cap, _) = risk.budget_for_wallet(
            item.target_cash,
            item.target_qty,
            item.limit,
            free_cash,
            rule,
        )?;
        let levels = book.levels(item.dir, Side::Buy)?;
        let mut improved = false;
        if let Some((best, _)) = levels.first() {
            let next_best = match item.best_seen_ask {
                Some(prev) => prev.min(*best),
                None => *best,
            };
            if item.best_seen_ask != Some(next_best) {
                item.best_seen_ask = Some(next_best);
                improved = true;
            }
        }
        let q = orders::quote_capped(
            market,
            book,
            item.dir,
            Side::Buy,
            planned,
            item.limit,
            share_cap,
        )?;
        if q.cash > item.max_fillable_cash {
            item.max_fillable_cash = q.cash;
            improved = true;
        }
        let fee_exceeds = market.protocol != crate::protocol::Protocol::Predict
            && q.qty > ZERO
            && q.fee_in_received_asset >= q.qty;
        let fillable =
            q.full && q.qty >= market.min_qty && q.cash >= market.min_value && !fee_exceeds;
        if fillable {
            item.would_fill = true;
            item.would_fill_ms = Some((time - item.started_ms).max(0));
            item.would_fill_avg = Some(q.avg);
            item.would_fill_cash = Some(q.cash);
            item.final_status = "WOULD_FILL".to_owned();
            item.note = format!(
                "影子假设可重报（{}ms 后卖盘恢复，假设均价 {}，可买 {} U，实盘未提交）",
                (time - item.started_ms).max(0),
                price(q.avg),
                short(q.cash)
            );
            changed += 1;
        } else {
            if improved {
                changed += 1;
            }
            still_watching = true;
        }
    }
    if changed > 0 {
        save_shadow_requotes(c, &list)?;
    }
    Ok((changed, still_watching))
}

/// Expires watching shadow zero-fill re-quote candidates past their deadline (read-only).
pub fn expire_shadow_requotes(c: &Connection, time: i64) -> Result<(usize, bool)> {
    let mut list = load_shadow_requotes(c)?;
    if list.is_empty() {
        return Ok((0, false));
    }
    let mut expired = 0usize;
    let mut still_watching = false;
    for item in &mut list {
        if item.final_status != "WATCHING" {
            continue;
        }
        if time >= item.deadline_ms {
            item.final_status = "EXPIRED".to_owned();
            item.note = format!(
                "影子观察超时（共检查 {} 次盘口，最高可买 {} U，未产生真实订单）",
                item.evaluated_ticks,
                short(item.max_fillable_cash)
            );
            expired += 1;
        } else {
            still_watching = true;
        }
    }
    if expired > 0 {
        save_shadow_requotes(c, &list)?;
    }
    Ok((expired, still_watching))
}

/// A real-time BUY signal temporarily waiting (up to `Risk.limit_wait_ms`) for fresh orderbook
/// depth/ask prices to pull back within `limit`. Never created for sells, history, risk blocks,
/// or already-submitted orders.
#[derive(Clone, Debug, Serialize, Deserialize)]
struct PendingWait {
    fill: Fill,
    market_id: String,
    total_cash: Amount,
    total_qty: Amount,
    vwap: Amount,
    #[serde(default)]
    raw_vwap: Amount,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    recovered_vwap: Option<Amount>,
    /// Target's share balance on `fill.dir` when registered; any reduction cancels the wait.
    target_qty_at_signal: Amount,
    observed_ms: i64,
    started_ms: i64,
    deadline_ms: i64,
    lowest_ask: Option<Amount>,
    max_fillable_cash: Amount,
    last_cause: String,
    last_note: String,
    ticks: u32,
    /// Prior confirming wallets when `cfg.confirmations > 1`, re-verified before post-wait fill.
    #[serde(default)]
    confirmers: Vec<String>,
    /// 0 for initial limit-wait; 1 for a single bounded re-quote in paper simulation only.
    #[serde(default)]
    requote_attempt: u8,
    /// Monotonic risk/follow version captured when queued; mismatch cancels stale waits (BUG 05).
    #[serde(default)]
    risk_version: u64,
    /// Canonical hash of global `Risk` captured when queued (catches direct DB edits too, BUG 05).
    #[serde(default)]
    risk_snapshot_hash: String,
    /// Canonical revision of `wallet_rules` captured when queued (BUG 05).
    #[serde(default)]
    wallet_rule_hash: String,
    /// Whether `instant_follow` was active when this wait was registered (BUG 05).
    #[serde(default)]
    was_instant_follow: bool,
    /// Process/Engine instance ID (`0` when created outside Engine); mismatch cancels pre-restart waits (BUG 05).
    #[serde(default)]
    boot_id: u64,
    /// Network reconnect epoch captured when queued; mismatch cancels pre-disconnect waits (BUG 05).
    #[serde(default)]
    net_epoch: u64,
    /// Optional rolling-window key + fill timestamp to mark copied once this wait fills (BUG 07).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    win_key: Option<String>,
    #[serde(default)]
    win_end_time: i64,
    /// Target's share balance on `fill.dir` BEFORE this fill arrived (for `TargetNetPosition`).
    #[serde(default)]
    target_qty_before: Amount,
    /// Normal net shares delta that missed if this wait expires without filling (`TargetNetPosition`).
    #[serde(default)]
    net_normal_shares: Amount,
    /// Historical price ceiling for GapLot creation if this wait expires without filling.
    #[serde(default)]
    net_limit: Amount,
    /// `NetTrackState.round_id` at signal time; round rollover invalidates stale waits (A10).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    net_round_id: Option<u32>,
    /// Monotonic `db::control_epoch` at signal time; pause/emergency/resume invalidates waits (B02).
    #[serde(default)]
    control_epoch: u64,
}

/// Maximum wait time for a queued protective exit waiting on a blocking live order confirmation
/// (Predict+BSC on-chain confirmation typically takes 3.0–4.2s, exceeding `cfg.expiry = 3s`).
pub const QUEUED_EXIT_TTL_MS: i64 = 20_000;

/// Queued independent follow-sell obligation blocked by an in-flight intent on the same market;
/// automatically drained once the blocking intent finishes (A01, A02, A11, BUG 09).
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PendingExit {
    pub fill: Fill,
    pub market_id: String,
    pub target_before: Amount,
    pub target_after: Amount,
    pub observed_ms: i64,
    pub queued_ms: i64,
    #[serde(default)]
    pub attempts: u32,
    /// True when queued while THIS wallet's own BUY was in flight (`A01`); once the BUY settles,
    /// `orders::reconcile` scales `goal` and `drain_pending_exits` closes the stranded shares.
    #[serde(default)]
    pub deferred_for_pending_buy: bool,
}

#[derive(Default)]
struct WaitHint {
    count: usize,
    markets: BTreeSet<String>,
    next_deadline: Option<i64>,
    dirty: bool,
}

fn risk_snapshot_hash(risk: &Risk) -> Result<String> {
    Ok(crate::protocol::keccak(serde_json::to_string(risk)?))
}

/// Records durable decision/miss orderbook evidence in `kv["book_ev:{market}"]` so
/// compact-mode `flush_books` materializes and preserves every trade/miss snapshot without
/// touching the `books` table on the hot decision path (B15).
fn pin_book_evidence(c: &Connection, market: &str, book: &Book, observed: i64) -> Result<()> {
    let key = format!("book_ev:{market}");
    let mut rows: Vec<(i64, i64, String)> = db::get::<serde_json::Value>(c, &key)?
        .and_then(|v| {
            v["pinned_rows"].as_array().map(|arr| {
                arr.iter()
                    .filter_map(|item| {
                        Some((
                            item["time"].as_i64()?,
                            item["observed"].as_i64()?,
                            item["snapshot"].as_str()?.to_owned(),
                        ))
                    })
                    .collect()
            })
        })
        .unwrap_or_default();
    if !rows.iter().any(|(t, _, _)| *t == book.time) {
        rows.push((book.time, observed, serde_json::to_string(book)?));
        rows.sort_by_key(|(t, _, _)| *t);
        if rows.len() > 16 {
            let drop_n = rows.len() - 16;
            rows.drain(0..drop_n);
        }
    }
    let times: Vec<i64> = rows.iter().map(|(t, _, _)| *t).collect();
    let pinned_rows: Vec<serde_json::Value> = rows
        .into_iter()
        .map(|(t, obs, snap)| {
            serde_json::json!({
                "time": t,
                "observed": obs,
                "snapshot": snap,
            })
        })
        .collect();
    db::put(
        c,
        &key,
        &serde_json::json!({
            "pinned_times": times,
            "pinned_rows": pinned_rows,
            "updated_ms": observed,
        }),
    )?;
    Ok(())
}

fn load_pending_waits(c: &Connection) -> Result<BTreeMap<String, PendingWait>> {
    Ok(db::get::<BTreeMap<String, PendingWait>>(c, PENDING_WAITS_KEY)?.unwrap_or_default())
}

fn save_pending_waits(c: &Connection, map: &BTreeMap<String, PendingWait>) -> Result<()> {
    if map.is_empty() {
        c.prepare_cached("DELETE FROM kv WHERE key=?")?
            .execute([PENDING_WAITS_KEY])?;
    } else {
        db::put(c, PENDING_WAITS_KEY, map)?;
    }
    Ok(())
}

/// Puts the follow-sell `f` into the exit queue, or brings the entry its wallet already has
/// on that side of the market up to this sale. False when the queue is full.
#[allow(clippy::too_many_arguments)]
fn queue_exit(
    exits: &mut Vec<PendingExit>,
    f: &Fill,
    market: &str,
    before: Amount,
    left: Amount,
    observed: i64,
    time: i64,
    pending_entry: bool,
) -> bool {
    if let Some(existing) = exits
        .iter_mut()
        .find(|x| x.market_id == market && x.fill.wallet == f.wallet && x.fill.dir == f.dir)
    {
        existing.fill = f.clone();
        existing.target_after = left;
        existing.observed_ms = observed;
        // The exit now follows this sale, so its time limit starts here. On the clock of
        // the sale it replaces, a sale that just arrived would expire at once, and pause
        // the bot instead of selling.
        existing.queued_ms = time;
        existing.deferred_for_pending_buy |= pending_entry;
        return true;
    }
    if exits.len() >= MAX_PENDING_EXITS {
        return false;
    }
    exits.push(PendingExit {
        fill: f.clone(),
        market_id: market.to_owned(),
        target_before: before,
        target_after: left,
        observed_ms: observed,
        queued_ms: time,
        attempts: 0,
        deferred_for_pending_buy: pending_entry,
    });
    true
}

/// Records how far a position is above the size its trader's sales call for, or clears
/// the record once it is not.
#[allow(clippy::too_many_arguments)]
fn write_queued_exit_gap(
    c: &Connection,
    pk: &str,
    pe: &PendingExit,
    actual: Amount,
    ideal: Amount,
    reason: &str,
    time: i64,
) -> Result<()> {
    let gkey = format!("exit_gap:{pk}");
    if actual > ideal {
        db::put(
            c,
            &gkey,
            &ExitGap {
                market: pe.market_id.clone(),
                leader: pe.fill.wallet.clone(),
                dir: pe.fill.dir,
                actual_qty: actual,
                ideal_qty: ideal,
                gap_qty: actual.minus(ideal)?,
                target_before: pe.target_before,
                target_after: pe.target_after,
                reason: reason.to_owned(),
                fill_id: pe.fill.id.clone(),
                time,
            },
        )?;
    } else {
        c.execute("DELETE FROM kv WHERE key=?", [gkey])?;
    }
    Ok(())
}

pub fn load_pending_exits(c: &Connection) -> Result<Vec<PendingExit>> {
    Ok(db::get::<Vec<PendingExit>>(c, PENDING_EXITS_KEY)?.unwrap_or_default())
}

fn save_pending_exits(c: &Connection, list: &[PendingExit]) -> Result<()> {
    if list.is_empty() {
        c.prepare_cached("DELETE FROM kv WHERE key=?")?
            .execute([PENDING_EXITS_KEY])?;
    } else {
        db::put(c, PENDING_EXITS_KEY, list)?;
    }
    Ok(())
}

/// Marks all rolling-window points up to `up_to_time` as copied so subsequent overlapping
/// windows never double-count already-copied target fills (BUG 07 / A12).
fn mark_window_copied(c: &Connection, wk: &str, up_to_time: i64) -> Result<()> {
    let Some(mut win) = db::get::<Vec<Point>>(c, wk)? else {
        return Ok(());
    };
    let mut changed = false;
    for pt in &mut win {
        let net_q = if pt.net_qty > ZERO {
            pt.net_qty
        } else {
            pt.qty
        };
        if pt.time <= up_to_time
            && (pt.copied_cash < pt.cash || pt.copied_qty < pt.qty || pt.copied_net_qty < net_q)
        {
            pt.copied_cash = pt.cash;
            pt.copied_qty = pt.qty;
            pt.copied_net_qty = net_q;
            changed = true;
        }
    }
    if changed {
        db::put(c, wk, &win)?;
    }
    Ok(())
}

/// Safely registers at most ONE bounded re-quote wait in PAPER/SIMULATION mode ONLY after a BUY
/// order reaches a strictly confirmed zero-fill terminal state (`EXPIRED` or `CANCELLED`, never
/// `UNKNOWN`/`PENDING`).
///
/// P0 Item 11 hard guard: LIVE mode ALWAYS returns `Ok(false)` — live zero-fill re-quote is
/// strictly shadow-only (`record_shadow_zero_fill_requote`) and NEVER auto-resubmits orders.
#[allow(clippy::too_many_arguments)]
pub fn enqueue_zero_fill_requote(
    c: &Connection,
    cfg: &Config,
    market: &Market,
    orig_fill: &Fill,
    total_cash: Amount,
    total_qty: Amount,
    vwap: Amount,
    observed_ms: i64,
    time: i64,
    venue_reason: &str,
) -> Result<bool> {
    // Hard P0 safety guard: live mode must never auto-resubmit zero-fill orders.
    if db::flag(c, "live")? {
        return Ok(false);
    }
    if orig_fill.side != Side::Buy || !matches!(venue_reason, "EXPIRED" | "CANCELLED") {
        return Ok(false);
    }
    let risk = Risk::load(c, cfg)?;
    if !risk.requote_on_zero_fill || risk.limit_wait_ms == 0 {
        return Ok(false);
    }
    // Quorum mode requires multi-wallet confirmation sets; keep re-quote scoped to single-voter entries.
    if risk.effective_confirmations(cfg) > 1 {
        return Ok(false);
    }
    if db::flag(c, "emergency")?
        || db::flag(c, "reorg")?
        || db::flag(c, "pause")?
        || db::flag(c, &format!("lock:{}", market.id))?
        || db::pending(c, None)?
    {
        return Ok(false);
    }
    if time > market.valid_until
        || time >= market.end
        || market.end - time < cfg.cutoff
        || orig_fill.time > time + CLOCK_SKEW_MS
        || time - orig_fill.time > cfg.expiry
        || db::get::<Direction>(c, &format!("winner:{}", market.id))?.is_some()
    {
        return Ok(false);
    }
    // Verify original order is strictly terminal CANCELLED with ZERO filled shares and no prior re-quote exists.
    let mut orig_ok = false;
    let mut orig_round_id: Option<u32> = None;
    {
        let mut q =
            c.prepare_cached("SELECT status,data FROM intents WHERE market=?1 AND source=?2")?;
        let mut rows = q.query(params![market.id, orig_fill.id])?;
        while let Some(r) = rows.next()? {
            let st: String = r.get(0)?;
            let Ok(i) = serde_json::from_str::<Intent>(r.get_ref(1)?.as_str()?) else {
                return Ok(false);
            };
            if st != "CANCELLED" || i.filled.qty > ZERO || i.requote_attempt > 0 {
                return Ok(false);
            }
            orig_round_id = i.net_round_id;
            orig_ok = true;
        }
    }
    if !orig_ok {
        return Ok(false);
    }
    // A10: Reject re-quote if target moved into a new round or `waiting_new_round`.
    let st_now =
        crate::net_pos::NetTrackState::load(c, &market.id, &orig_fill.wallet, orig_fill.dir)?;
    if let Some(ref st) = st_now
        && (st.waiting_new_round || orig_round_id.is_some_and(|r| r != st.round_id))
    {
        return Ok(false);
    }
    let wait_round_id = orig_round_id.or_else(|| st_now.map(|s| s.round_id));
    let rq_source = format!("{}#rq1", orig_fill.id);
    let dup_rq: bool = c
        .prepare_cached("SELECT EXISTS(SELECT 1 FROM intents WHERE market=?1 AND source=?2)")?
        .query_row(params![market.id, rq_source], |r| r.get(0))?;
    if dup_rq {
        return Ok(false);
    }
    let target_now = db::get::<Target>(c, &format!("target:{}:{}", market.id, orig_fill.wallet))?
        .unwrap_or_default();
    let held_side = target_now.get(orig_fill.dir);
    if held_side < market.leftover()
        || target_now.get(orig_fill.dir.opposite()) >= market.leftover()
    {
        return Ok(false);
    }
    let max_valid = (orig_fill.time + cfg.expiry)
        .min(market.end - cfg.cutoff)
        .min(market.valid_until);
    let deadline = time
        .saturating_add(i64::from(risk.limit_wait_ms))
        .min(max_valid);
    if deadline <= time {
        return Ok(false);
    }
    let mut map = load_pending_waits(c)?;
    if map.contains_key(&rq_source) || map.len() >= MAX_PENDING_WAITS {
        return Ok(false);
    }
    let mut rq_fill = orig_fill.clone();
    rq_fill.id = rq_source.clone();
    let note = format!(
        "原单确认零成交（{venue_reason}），原信号仍有效，等待新盘口最多 {}ms 评估重报 1 次",
        deadline - time
    );
    let wait = PendingWait {
        fill: rq_fill,
        market_id: market.id.clone(),
        total_cash,
        total_qty,
        vwap,
        raw_vwap: vwap,
        recovered_vwap: None,
        target_qty_at_signal: held_side,
        observed_ms,
        started_ms: time,
        deadline_ms: deadline,
        lowest_ask: None,
        max_fillable_cash: ZERO,
        last_cause: format!("原单零成交({venue_reason})等待重报"),
        last_note: note.clone(),
        ticks: 0,
        confirmers: Vec::new(),
        requote_attempt: 1,
        risk_version: crate::risk::risk_version(c)?,
        risk_snapshot_hash: risk_snapshot_hash(&risk)?,
        wallet_rule_hash: crate::risk::wallet_rules_revision(c)?,
        was_instant_follow: risk.instant_follow,
        boot_id: 0,
        net_epoch: 0,
        win_key: None,
        win_end_time: 0,
        target_qty_before: held_side.saturating_sub(total_qty),
        net_normal_shares: ZERO,
        net_limit: ZERO,
        net_round_id: wait_round_id,
        control_epoch: db::control_epoch(c)?,
    };
    map.insert(rq_source.clone(), wait);
    save_pending_waits(c, &map)?;
    c.prepare_cached(
        "INSERT OR IGNORE INTO decisions VALUES(?,?,?,?,?,?,?,?,0,'等待零成交重报',0,NULL,NULL,NULL)",
    )?
    .execute(params![
        rq_source,
        market.id,
        orig_fill.wallet,
        orig_fill.side.to_string(),
        orig_fill.dir.to_string(),
        orig_fill.time,
        observed_ms,
        time,
    ])?;
    c.prepare_cached("INSERT OR REPLACE INTO decision_notes VALUES(?,?)")?
        .execute(params![rq_source, note])?;
    Ok(true)
}

/// Fills of watched accounts in markets nobody follows, today, for the full check.
#[derive(Serialize, Deserialize)]
struct Elsewhere {
    day: i64,
    count: u64,
    last: i64,
    wallet: String,
}
#[derive(Debug, Default, Serialize, Deserialize)]
pub(crate) struct Target {
    pub(crate) up: Amount,
    pub(crate) down: Amount,
    last: Option<(u64, u64)>,
    #[serde(default)]
    last_sub: u64,
}
impl Target {
    pub(crate) fn get(&self, d: Direction) -> Amount {
        if d == Direction::U {
            self.up
        } else {
            self.down
        }
    }
    /// Applies one fill in chain order; false for a fill not after the last one applied.
    /// A sale of more shares than the ledger holds empties that side. The venue also
    /// pays shares that no fill reports (see `verify_target`), so a trader can sell more
    /// than its fills add up to.
    fn update(&mut self, f: &Fill) -> Result<bool> {
        let sub = f.sub_index();
        let order = (f.block, f.index, sub);
        if self
            .last
            .is_some_and(|(lb, li)| (lb, li, self.last_sub) >= order)
        {
            return Ok(false);
        }
        let current = if f.dir == Direction::U {
            &mut self.up
        } else {
            &mut self.down
        };
        *current = if f.side == Side::Buy {
            current.plus(f.net_buy_shares()?)?
        } else {
            current.saturating_sub(f.qty)
        };
        self.last = Some((f.block, f.index));
        self.last_sub = sub;
        Ok(true)
    }
}
/// The latest time a target's ledger was set to its shares on chain, for a later look.
#[derive(Serialize, Deserialize)]
struct Rebased {
    count: u64,
    height: u64,
    ledger: [Amount; 2],
    chain: [Amount; 2],
}
fn default_one() -> u32 {
    1
}
#[derive(Serialize, Deserialize)]
struct Point {
    time: i64,
    qty: Amount,
    cash: Amount,
    #[serde(default = "default_one")]
    fills: u32,
    /// Cumulative cash/qty from this point already copied by an earlier rolling-window trigger (BUG 07).
    #[serde(default)]
    copied_cash: Amount,
    #[serde(default)]
    copied_qty: Amount,
    /// TargetNetPosition round ID at the time this point arrived; prevents cross-round merging (A12).
    #[serde(default)]
    round_id: u32,
    /// Fee-adjusted net buy shares (`fill.net_buy_shares()`) matching `Target` ledger math (A12).
    #[serde(default)]
    net_qty: Amount,
    #[serde(default)]
    copied_net_qty: Amount,
}
pub struct Engine {
    pub cfg: Config,
    /// Followed while the ledger keeps no follow list, as before the first start of this
    /// version. The list in force decides otherwise.
    configured: BTreeSet<String>,
    #[cfg(feature = "exchange")]
    pub(crate) exchange: Option<std::sync::Arc<crate::net::exchange::Exchange>>,
    /// Unique runtime instance ID; invalidates pre-restart persisted `PendingWait` entries (BUG 05).
    boot_id: u64,
    /// Monotonic network reconnect epoch; bumped on WS disconnect/reconnect to invalidate stale waits (BUG 05).
    net_epoch: AtomicU64,
    /// Pre-batch target SELL arrival timestamps `(market, wallet, dir) -> seen_ms`, eliminating the
    /// `sell_batch_ms` race window where a waiting BUY could fill after target already sold (BUG 06).
    sell_seen: Mutex<BTreeMap<(String, String, Direction), i64>>,
    /// Lock-free Acquire/Release fast-path flag: false iff no pending waits and hint is clean.
    wait_active: AtomicBool,
    /// Lock-free fast-path flag: false iff no queued independent exits in `kv["pending_exits"]` (BUG 09).
    pending_exits_active: AtomicBool,
    /// Lock-free flag for read-only shadow zero-fill re-quote observation (zero cost when false).
    shadow_requote_active: AtomicBool,
    /// Cached summary of `kv["pending_waits"]`, updated only after all SQL statements succeed.
    wait_hint: Mutex<WaitHint>,
    /// Cached markets with queued independent exits (BUG 09).
    exit_hint: Mutex<WaitHint>,
    /// Cached summary of `WATCHING` shadow zero-fill requotes (markets + earliest deadline).
    shadow_hint: Mutex<WaitHint>,
    /// Markets that recorded an in-flight blocked BUY `GapLot` since last drain check.
    in_flight_gap_hint: Mutex<BTreeSet<String>>,
    /// Notifies the background expiry task whenever a new wait/shadow is registered or dirty-flagged.
    wait_wake: Arc<tokio::sync::Notify>,
}
pub struct Observation<'a> {
    pub fill: &'a Fill,
    pub market: &'a Market,
    pub book: Option<&'a Book>,
    pub observed: i64,
    pub now: i64,
    pub history: bool,
}
#[derive(Debug)]
pub struct Decision {
    pub reason: &'static str,
    pub intent: Option<String>,
    pub submit_us: Option<i64>,
    pub fill_us: Option<i64>,
    pub note: Option<String>,
    pub diag: Option<DecisionDiag>,
}
impl Decision {
    fn skip(reason: &'static str) -> Self {
        Self {
            reason,
            intent: None,
            submit_us: None,
            fill_us: None,
            note: None,
            diag: None,
        }
    }
    fn skip_note(reason: &'static str, note: String) -> Self {
        Self {
            reason,
            intent: None,
            submit_us: None,
            fill_us: None,
            note: Some(note),
            diag: None,
        }
    }
    fn with_diag(mut self, diag: DecisionDiag) -> Self {
        self.diag = Some(diag);
        self
    }
}
impl Engine {
    pub fn new(cfg: &Config, w: &Watchlist) -> Self {
        Self {
            cfg: cfg.clone(),
            #[cfg(feature = "exchange")]
            exchange: None,
            configured: follow::configured(cfg, w, false),
            boot_id: NEXT_BOOT_ID.fetch_add(1, Ordering::Relaxed),
            net_epoch: AtomicU64::new(0),
            sell_seen: Mutex::new(BTreeMap::new()),
            wait_active: AtomicBool::new(false),
            pending_exits_active: AtomicBool::new(false),
            shadow_requote_active: AtomicBool::new(false),
            wait_hint: Mutex::new(WaitHint::default()),
            exit_hint: Mutex::new(WaitHint::default()),
            shadow_hint: Mutex::new(WaitHint::default()),
            in_flight_gap_hint: Mutex::new(BTreeSet::new()),
            wait_wake: Arc::new(tokio::sync::Notify::new()),
        }
    }
    #[cfg(feature = "exchange")]
    pub(crate) fn execution(
        cfg: &Config,
        w: &Watchlist,
        exchange: std::sync::Arc<crate::net::exchange::Exchange>,
    ) -> Self {
        Self {
            cfg: cfg.clone(),
            configured: follow::configured(cfg, w, true),
            exchange: Some(exchange),
            boot_id: NEXT_BOOT_ID.fetch_add(1, Ordering::Relaxed),
            net_epoch: AtomicU64::new(0),
            sell_seen: Mutex::new(BTreeMap::new()),
            wait_active: AtomicBool::new(false),
            pending_exits_active: AtomicBool::new(false),
            shadow_requote_active: AtomicBool::new(false),
            wait_hint: Mutex::new(WaitHint::default()),
            exit_hint: Mutex::new(WaitHint::default()),
            shadow_hint: Mutex::new(WaitHint::default()),
            in_flight_gap_hint: Mutex::new(BTreeSet::new()),
            wait_wake: Arc::new(tokio::sync::Notify::new()),
        }
    }
    /// Bumps the network epoch on WS disconnect/reconnect so pre-disconnect limit waits cancel (BUG 05).
    pub fn bump_net_epoch(&self) -> u64 {
        self.net_epoch
            .fetch_add(1, Ordering::AcqRel)
            .saturating_add(1)
    }
    /// Records an observed target SELL immediately on arrival (before `sell_batch_ms` aggregation)
    /// so any queued `PendingWait` BUY on `(market, wallet, dir)` cancels immediately (BUG 06).
    pub fn notify_target_sell_seen(
        &self,
        market: &str,
        wallet: &str,
        dir: Direction,
        time_ms: i64,
    ) {
        let mut guard = self
            .sell_seen
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let key = (market.to_owned(), wallet.to_ascii_lowercase(), dir);
        let entry = guard.entry(key).or_insert(time_ms);
        if time_ms > *entry {
            *entry = time_ms;
        }
        if guard.len() > 256 {
            let cutoff = time_ms.saturating_sub(60_000);
            guard.retain(|_, ts| *ts >= cutoff);
        }
    }
    pub(crate) fn has_recent_target_sell(
        &self,
        market: &str,
        wallet: &str,
        dir: Direction,
        since_ms: i64,
    ) -> bool {
        let guard = self
            .sell_seen
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        guard
            .get(&(market.to_owned(), wallet.to_ascii_lowercase(), dir))
            .is_some_and(|&ts| ts >= since_ms)
    }
    pub fn mark_in_flight_gap_market(&self, market_id: &str) {
        let mut guard = self
            .in_flight_gap_hint
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if guard.len() > 64 {
            guard.clear();
        }
        guard.insert(market_id.to_owned());
    }
    pub fn clear_in_flight_gap_market(&self, market_id: &str) {
        let mut guard = self
            .in_flight_gap_hint
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        guard.remove(market_id);
    }
    pub fn has_in_flight_gap_for(&self, market_id: &str) -> bool {
        self.in_flight_gap_hint
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .contains(market_id)
    }
    fn sync_exit_hint(&self, list: &[PendingExit]) {
        let mut guard = self
            .exit_hint
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        guard.count = list.len();
        guard.markets = list.iter().map(|x| x.market_id.clone()).collect();
        guard.dirty = false;
        let active = !list.is_empty();
        self.pending_exits_active.store(active, Ordering::Release);
    }
    pub fn has_pending_exits_for(&self, market: &str) -> bool {
        if !self.pending_exits_active.load(Ordering::Acquire) {
            return false;
        }
        let guard = self
            .exit_hint
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        guard.dirty || guard.markets.contains(market)
    }
    pub fn mark_exits_dirty(&self) {
        let mut guard = self
            .exit_hint
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        guard.dirty = true;
        self.pending_exits_active.store(true, Ordering::Release);
    }
    pub fn mark_shadow_requotes_dirty(&self) {
        let mut guard = self
            .shadow_hint
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        guard.dirty = true;
        self.shadow_requote_active.store(true, Ordering::Release);
        drop(guard);
        self.wait_wake.notify_one();
    }
    fn sync_shadow_hint(&self, c: &Connection) {
        let list = load_shadow_requotes(c).unwrap_or_default();
        let mut guard = self
            .shadow_hint
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        guard.markets.clear();
        let mut count = 0usize;
        let mut earliest: Option<i64> = None;
        for item in &list {
            if item.final_status == "WATCHING" {
                count += 1;
                guard.markets.insert(item.market.clone());
                earliest = Some(earliest.map_or(item.deadline_ms, |e| e.min(item.deadline_ms)));
            }
        }
        guard.count = count;
        guard.next_deadline = earliest;
        guard.dirty = false;
        let active = count > 0;
        self.shadow_requote_active.store(active, Ordering::Release);
        drop(guard);
        if active {
            self.wait_wake.notify_one();
        }
    }
    pub fn has_shadow_requotes(&self) -> bool {
        self.shadow_requote_active.load(Ordering::Acquire)
    }
    pub fn has_shadow_requotes_for(&self, market: &str) -> bool {
        if !self.shadow_requote_active.load(Ordering::Acquire) {
            return false;
        }
        let guard = self
            .shadow_hint
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        guard.dirty || guard.markets.contains(market)
    }
    pub fn eval_shadow_requotes(
        &self,
        c: &Connection,
        market: &Market,
        book: &Book,
        time: i64,
    ) -> Result<usize> {
        if !self.has_shadow_requotes_for(&market.id) {
            return Ok(0);
        }
        let (changed, _) = evaluate_shadow_requotes(c, &self.cfg, market, book, time)?;
        self.sync_shadow_hint(c);
        Ok(changed)
    }
    /// Marks the in-memory wait hint dirty so the next book tick or expiry loop reloads
    /// authoritative `kv["pending_waits"]` from SQLite (e.g. after startup or a commit error).
    pub fn mark_waits_dirty(&self) {
        let mut guard = self
            .wait_hint
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        guard.dirty = true;
        self.wait_active.store(true, Ordering::Release);
        drop(guard);
        self.wait_wake.notify_one();
    }
    fn sync_wait_hint(&self, map: &BTreeMap<String, PendingWait>) {
        let mut guard = self
            .wait_hint
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        guard.count = map.len();
        guard.markets = map.values().map(|w| w.market_id.clone()).collect();
        guard.next_deadline = map.values().map(|w| w.deadline_ms).min();
        guard.dirty = false;
        let active = !map.is_empty();
        self.wait_active.store(active, Ordering::Release);
        drop(guard);
        if active {
            self.wait_wake.notify_one();
        }
    }
    pub fn has_waits(&self) -> bool {
        self.wait_active.load(Ordering::Acquire)
    }
    pub fn pending_wait_count(&self) -> usize {
        if !self.wait_active.load(Ordering::Acquire) {
            return 0;
        }
        self.wait_hint
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .count
    }
    pub fn has_waits_for(&self, market: &str) -> bool {
        if !self.wait_active.load(Ordering::Acquire) {
            return false;
        }
        let guard = self
            .wait_hint
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        guard.dirty || guard.markets.contains(market)
    }
    pub fn next_wait_deadline(&self) -> Option<i64> {
        let mut earliest: Option<i64> = None;
        if self.wait_active.load(Ordering::Acquire) {
            let guard = self
                .wait_hint
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let d = if guard.dirty {
                Some(0)
            } else {
                guard.next_deadline
            };
            if let Some(v) = d {
                earliest = Some(earliest.map_or(v, |e| e.min(v)));
            }
        }
        if self.shadow_requote_active.load(Ordering::Acquire) {
            let guard = self
                .shadow_hint
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let d = if guard.dirty {
                Some(0)
            } else {
                guard.next_deadline
            };
            if let Some(v) = d {
                earliest = Some(earliest.map_or(v, |e| e.min(v)));
            }
        }
        earliest
    }
    pub fn wait_notify(&self) -> Arc<tokio::sync::Notify> {
        Arc::clone(&self.wait_wake)
    }
    /// Never overwrite a fresher provisional position with an older confirmed snapshot.
    /// Compares a target's ledger with its shares on chain at a confirmed height.
    ///
    /// Shares also arrive without a fill. In the same transaction as a match the venue
    /// refunds a maker's fee in shares, passes makers part of the taker's fee, and refunds
    /// some takers a tenth of theirs. Splits and transfers move shares too, and a merge
    /// takes them out. So the chain is the measure: a ledger that differs is set to it.
    /// Only fewer shares than the fills leave, on the side our position or unresolved
    /// order follows this wallet on, freeze the market. That can be a sale we did not
    /// see, and our exit would follow the wrong amount.
    pub fn verify_target(
        c: &Connection,
        id: &str,
        wallet: &str,
        height: u64,
        pair: [Amount; 2],
        observed: i64,
    ) -> Result<()> {
        const MAX_BURST_GRACE_MS: i64 = 60_000;
        let key = format!("target:{id}:{wallet}");
        let vkey = format!("verified:{id}:{wallet}");
        let rkey = format!("real_verified:{id}:{wallet}");
        let skey = format!("target_snapshot:{id}:{wallet}");
        let hkey = format!("verified_height:{id}:{wallet}");
        // B03: Reject strictly older confirmed block heights from lagging/out-of-order RPC nodes
        // so stale snapshots can never roll back an existing `target:*` or `NetTrackState`.
        let existing_target = db::get::<Target>(c, &key)?;
        if existing_target.is_some()
            && let Some(prev_h) = db::get::<u64>(c, &hkey)?
            && height < prev_h
        {
            return Ok(());
        }
        let mut provisional_block = 0u64;
        let mut old_pair = [ZERO, ZERO];
        if let Some(mut p) = existing_target {
            old_pair = [p.up, p.down];
            if let Some((block, _)) = p.last {
                provisional_block = block;
                if block > height {
                    // Target has unconfirmed WS fills ahead of confirmed `head.height`.
                    // Never compare or overwrite `p` against an older block. Keep an already-
                    // established verification fresh ONLY while sync lag <= 16 blocks AND total
                    // time since the last REAL on-chain comparison is <= 60s (BUG 08), so endless
                    // rapid trading can never bypass real balance verification indefinitely.
                    let lag = block.saturating_sub(height);
                    let real_ms = match db::get::<i64>(c, &rkey)? {
                        Some(v) => Some(v),
                        None => db::get::<i64>(c, &vkey)?,
                    };
                    if lag <= 16
                        && let Some(rms) = real_ms
                        && observed.saturating_sub(rms) <= MAX_BURST_GRACE_MS
                    {
                        if db::get::<i64>(c, &rkey)?.is_none() {
                            db::put(c, &rkey, &rms)?;
                        }
                        db::put(c, &vkey, &observed)?;
                    }
                    db::put(
                        c,
                        &skey,
                        &serde_json::json!({
                            "snapshot_ms": observed,
                            "height": height,
                            "provisional_block": block,
                            "lag_blocks": lag,
                            "real_verified_ms": real_ms,
                            "provisional_only": true,
                        }),
                    )?;
                    return Ok(());
                }
            }
            if [p.up, p.down] != pair {
                let fewer = |d: Direction| {
                    if d == Direction::U {
                        pair[0] < p.up
                    } else {
                        pair[1] < p.down
                    }
                };
                if Self::followed_side(c, id, wallet)?.is_some_and(fewer) {
                    // The reason stays the same, so a market alerts once however the numbers move.
                    db::lock_with(
                        c,
                        id,
                        "链上份额与目标成交账本不符，需先核对",
                        &format!(
                            "{wallet}\n按成交记录：涨 {} 份，跌 {} 份\n链上（区块 {height}）：涨 {} 份，跌 {} 份",
                            p.up, p.down, pair[0], pair[1]
                        ),
                    )?;
                    return Ok(());
                }
                let note = format!("rebased:{id}:{wallet}");
                let count = db::get::<Rebased>(c, &note)?.map_or(0, |r| r.count);
                db::put(
                    c,
                    &note,
                    &Rebased {
                        count: count + 1,
                        height,
                        ledger: [p.up, p.down],
                        chain: pair,
                    },
                )?;
                [p.up, p.down] = pair;
                db::put(c, &key, &p)?;
            }
        } else {
            db::put(
                c,
                &key,
                &Target {
                    up: pair[0],
                    down: pair[1],
                    last: None,
                    last_sub: 0,
                },
            )?;
        }
        // Synchronize quorum votes, NetTrackState, rolling windows, and stale waits against
        // the confirmed on-chain balance (A10, A12, B03).
        for (dir, old_qty, qty) in [
            (Direction::U, old_pair[0], pair[0]),
            (Direction::D, old_pair[1], pair[1]),
        ] {
            if qty < MIN_SHARES {
                let vote_key = format!("votes:{id}:{dir}");
                if let Some(mut votes) = db::get::<BTreeMap<String, i64>>(c, &vote_key)?
                    && votes.remove(wallet).is_some()
                {
                    db::put(c, &vote_key, &votes)?;
                }
                // A12: Clear rolling window on verified flat balance so next round starts clean.
                c.prepare_cached("DELETE FROM kv WHERE key=?")?
                    .execute([format!("win:target:{id}:{wallet}:{dir}")])?;
                // A10: Drop any pending waits for this `(market, wallet, dir)` on verified flat.
                let mut waits = load_pending_waits(c)?;
                let prev_len = waits.len();
                waits.retain(|_, w| {
                    !(w.market_id == id && w.fill.wallet == wallet && w.fill.dir == dir)
                });
                if waits.len() != prev_len {
                    save_pending_waits(c, &waits)?;
                }
                if let Some(mut st) = crate::net_pos::NetTrackState::load(c, id, wallet, dir)?
                    && (st.waiting_new_round
                        || st.taken_over
                        || st.baseline_target_qty > ZERO
                        || st.last_target_qty >= MIN_SHARES
                        || !st.pending_gaps.is_empty()
                        || !st.small_accum.is_empty())
                {
                    let ratio = st.last_ratio;
                    st.on_target_sell(
                        st.last_target_qty,
                        ZERO,
                        MIN_SHARES,
                        st.last_our_qty,
                        ratio,
                        observed,
                    )?;
                    st.save(c)?;
                    crate::net_pos::clear_order_trackers(c, id, wallet, dir)?;
                }
            } else if let Some(mut st) = crate::net_pos::NetTrackState::load(c, id, wallet, dir)? {
                // B03: Synchronize NetTrackState on non-zero snapshot rebases too.
                let base_before = if old_qty > ZERO {
                    old_qty
                } else {
                    st.last_target_qty
                };
                if base_before > ZERO && qty < base_before {
                    let ratio = st.last_ratio;
                    st.on_target_sell(
                        base_before,
                        qty,
                        MIN_SHARES,
                        st.last_our_qty,
                        ratio,
                        observed,
                    )?;
                    st.last_action = "链上持仓快照下修同步".to_owned();
                    st.save(c)?;
                } else if qty != st.last_target_qty {
                    st.last_target_qty = qty;
                    let eff_t = st.effective_target_qty(qty);
                    st.last_desired_qty = crate::net_pos::desired_net_shares(eff_t, st.last_ratio)?;
                    st.deviation_bps =
                        crate::net_pos::compute_deviation_bps(st.last_our_qty, st.last_desired_qty);
                    st.price_improved_overbuy =
                        st.last_our_qty > st.last_desired_qty && st.last_desired_qty > ZERO;
                    st.last_updated_ms = observed;
                    st.save(c)?;
                }
            }
        }
        db::put(c, &hkey, &height)?;
        db::put(c, &rkey, &observed)?;
        db::put(
            c,
            &skey,
            &serde_json::json!({
                "snapshot_ms": observed,
                "height": height,
                "provisional_block": provisional_block,
                "lag_blocks": 0u64,
                "real_verified_ms": observed,
                "provisional_only": false,
            }),
        )?;
        db::put(c, &vkey, &observed)
    }
    /// The side on which our trading in a market follows this wallet: a position of ours
    /// opened after it, or an order after it whose result is not known yet.
    fn followed_side(c: &Connection, market: &str, wallet: &str) -> Result<Option<Direction>> {
        if let Some((_, p)) = db::get::<Portfolio>(c, "portfolio")?
            .as_ref()
            .and_then(|p| p.find_open_for(market, wallet))
        {
            return Ok(Some(p.dir));
        }
        let mut q = c.prepare_cached(
            "SELECT data FROM intents WHERE market=? AND status IN ('UNKNOWN','PENDING')",
        )?;
        let open = q.query_map([market], |r| r.get::<_, String>(0))?;
        for data in open {
            let i: Intent = serde_json::from_str(&data?)?;
            if i.leader == wallet {
                return Ok(Some(i.dir));
            }
        }
        Ok(None)
    }
    pub fn target_qty(
        c: &Connection,
        market: &str,
        wallet: &str,
        d: Direction,
    ) -> Result<Option<Amount>> {
        if db::flag(c, &format!("lock:{market}"))? {
            return Ok(None);
        }
        Ok(db::get::<Target>(c, &format!("target:{market}:{wallet}"))?.map(|p| p.get(d)))
    }
}

/// Persisted difference between actual held shares and ideal continuous-ratio target shares
/// when a target sell was missed, backfilled, blocked, or partially filled (R05/Q04).
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct ExitGap {
    pub market: String,
    pub leader: String,
    pub dir: Direction,
    pub actual_qty: Amount,
    pub ideal_qty: Amount,
    pub gap_qty: Amount,
    pub target_before: Amount,
    pub target_after: Amount,
    pub reason: String,
    pub fill_id: String,
    pub time: i64,
}

/// Per-day, per-wallet summary of fills observed in unmapped (other) markets,
/// keyed by `other_day:{beijing_day}:{wallet}` so cross-day activity never overwrites
/// yesterday's review attribution (A11).
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct OtherDayActivity {
    #[serde(default)]
    pub buy_count: u64,
    #[serde(default)]
    pub sell_count: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_buy_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_sell_ms: Option<i64>,
}

impl Engine {
    /// Retain logs for other markets, but never infer a direction or place an order.
    /// Supports both legacy `OrderFilled` and Predict v2 `Exchange__OrdersMatched`.
    pub fn unmapped(&self, c: &Connection, log: &Log, observed: i64) -> Result<()> {
        let empty = BTreeSet::new();
        self.unmapped_excluding(c, log, observed, &empty)
    }
    /// Same as `unmapped`, additionally excluding any fill legs whose `pos_id` belongs to
    /// a currently tracked market so mixed-market V2 `OrdersMatched` logs never misclassify
    /// tracked fills as other-market activity (A04).
    pub fn unmapped_excluding(
        &self,
        c: &Connection,
        log: &Log,
        observed: i64,
        mapped_tokens: &BTreeSet<String>,
    ) -> Result<()> {
        if !db::raw(c, "unmapped", &log.id()?, observed, log)? {
            return Ok(());
        }
        let entries: Vec<(String, String, Side)> = if log.is_orders_matched() {
            let raw_fills = log.raw_orders_matched()?;
            // Collect tracked account set from ledger `watch_graph` (A03) + `follow` + configured
            // seeds so dynamically discovered watch-only accounts are recognized while unrelated
            // counterparties in the same v2 match event never pollute `elsewhere`.
            let mut known = BTreeSet::<String>::new();
            if let Ok(Some(gval)) = db::get::<serde_json::Value>(c, "watch_graph")
                && let Some(obj) = gval.get("accounts").and_then(|v| v.as_object())
            {
                for addr in obj.keys() {
                    known.insert(addr.clone());
                }
            }
            known.extend(self.configured.iter().cloned());
            if let Ok(Some(list)) = db::get::<Vec<String>>(c, crate::follow::IN_FORCE) {
                known.extend(list);
            }
            if let Ok(del) = crate::follow::deleted(c) {
                for a in del.keys() {
                    known.remove(a);
                }
            }
            let mut matched = Vec::new();
            let mut seen_leg = BTreeSet::new();
            for (_, maker, pos_id, side, ..) in &raw_fills {
                if mapped_tokens.contains(pos_id) {
                    continue;
                }
                if known.contains(maker) && seen_leg.insert((maker.clone(), pos_id.clone(), *side))
                {
                    matched.push((maker.clone(), pos_id.clone(), *side));
                }
            }
            // Only record tracked wallets; never pollute `elsewhere` or emit `首笔观察`
            // alerts for unrelated strangers in Predict v2 `OrdersMatched` logs.
            matched
        } else {
            let wallet = log.owner()?;
            let (asset, side) = log.asset().unwrap_or_else(|_| (String::new(), Side::Buy));
            if mapped_tokens.contains(&asset) {
                Vec::new()
            } else {
                vec![(wallet, asset, side)]
            }
        };
        if entries.is_empty() {
            return Ok(());
        }
        // Only record activity timestamps from a valid on-chain block timestamp; never
        // fabricate a trade time from `observed` or allow corrupt future timestamps (A07).
        let ceiling = observed.max(now());
        let valid_at = log.time().ok().filter(|&ms| valid_activity_ts(ms, ceiling));
        let mut seen = valid_at.map(|at| {
            let day = beijing_day(at);
            let mut s = db::get::<Elsewhere>(c, "elsewhere")
                .ok()
                .flatten()
                .unwrap_or(Elsewhere {
                    day,
                    count: 0,
                    last: 0,
                    wallet: String::new(),
                });
            if !valid_activity_ts(s.last, ceiling) {
                s.last = 0;
            }
            if day > s.day {
                s.day = day;
                s.count = 0;
            }
            if day == s.day {
                s.count = s.count.saturating_add(entries.len() as u64);
            }
            (at, day, s)
        });
        for (wallet, asset, side) in entries {
            if let Some((at, day, ref mut s)) = seen {
                if at >= s.last {
                    s.last = at;
                    s.wallet.clone_from(&wallet);
                }
                follow::record_activity_ts(c, &format!("last_bet_other:{wallet}"), at, ceiling)?;
                let day_key = format!("other_day:{day}:{wallet}");
                let mut act = db::get::<OtherDayActivity>(c, &day_key)
                    .ok()
                    .flatten()
                    .unwrap_or_default();
                match side {
                    Side::Buy => {
                        act.buy_count = act.buy_count.saturating_add(1);
                        if act.last_buy_ms.is_none_or(|old| at > old) {
                            act.last_buy_ms = Some(at);
                        }
                    }
                    Side::Sell => {
                        act.sell_count = act.sell_count.saturating_add(1);
                        if act.last_sell_ms.is_none_or(|old| at > old) {
                            act.last_sell_ms = Some(at);
                        }
                    }
                }
                db::put(c, &day_key, &act)?;
            }
            let _ = crate::tier::on_chain_activity(
                c,
                &wallet,
                &format!("其他市场发现链上{}成交", side.cn()),
                "fill",
                observed,
            )?;
            let first = format!("first:{wallet}");
            if self.cfg.telegram_notify_first_fill
                && !self.cfg.own.contains(&wallet)
                && !self.cfg.blocked.contains(&wallet)
                && !follow::is_muted(c, &wallet)?
                && !db::flag(c, &first)?
            {
                let info = db::get::<String>(c, &format!("context:{wallet}"))?.unwrap_or_default();
                let who = match crate::monitor::context_name(c, &wallet)? {
                    Some(name) => format!("{name} {wallet}"),
                    None => wallet.clone(),
                };
                let detail = info.trim_start_matches('·').trim_start();
                let portfolio = predict_portfolio_url(&wallet)?;
                let tx_url = bscscan_transaction_url(&log.transaction_hash)
                    .unwrap_or_else(|_| format!("https://bscscan.com/tx/{}", log.transaction_hash));
                db::emit(
                    c,
                    &first,
                    "首笔观察",
                    observed,
                    &format!(
                        "{who}\n{detail}\n目标{}单，方向未映射，仅归档\nToken {asset}\n{portfolio}\n{tx_url}",
                        side.cn()
                    ),
                )?;
                db::put(c, &first, &true)?;
            }
        }
        if let Some((_, _, s)) = seen {
            db::put(c, "elsewhere", &s)?;
        }
        Ok(())
    }
    /// Caller holds an IMMEDIATE transaction covering raw evidence, position, intent and outbox.
    pub fn ingest(
        &self,
        c: &Connection,
        o: Observation<'_>,
        raw: &impl Serialize,
    ) -> Result<Decision> {
        let why = o.history.then_some("确认日志补录");
        self.ingest_with_note(c, o, raw, why)
    }

    pub fn ingest_with_note(
        &self,
        c: &Connection,
        o: Observation<'_>,
        raw: &impl Serialize,
        history_why: Option<&str>,
    ) -> Result<Decision> {
        let start = Instant::now();
        let f = o.fill;
        if !db::raw(c, "chain", &f.id, o.observed, raw)? {
            return Ok(Decision::skip("重复"));
        }
        matches::chain(c, f, o.now + self.cfg.reconcile_ms)?;
        self.evaluate(c, o, start, history_why)
    }

    /// Consume one contiguous burst of a sell order, or a single immediate buy.
    /// Each tx/log still has its own durable raw record and REST reconciliation key.
    /// The strategy sees only price and volume of previously unconsumed increments.
    pub fn ingest_burst<T: Serialize>(
        &self,
        c: &Connection,
        market: &Market,
        book: Option<&Book>,
        rows: &[(Fill, T, i64)],
        time: i64,
        history: bool,
    ) -> Result<Decision> {
        let why = history.then_some("确认日志补录");
        self.ingest_burst_reason(c, market, book, rows, time, history, why)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn ingest_burst_reason<T: Serialize>(
        &self,
        c: &Connection,
        market: &Market,
        book: Option<&Book>,
        rows: &[(Fill, T, i64)],
        time: i64,
        history: bool,
        history_why: Option<&str>,
    ) -> Result<Decision> {
        let [(first, raw, observed), ..] = rows else {
            return Ok(Decision::skip("空批次"));
        };
        if rows.len() == 1 {
            return self.ingest_with_note(
                c,
                Observation {
                    fill: first,
                    market,
                    book,
                    observed: *observed,
                    now: time,
                    history,
                },
                raw,
                history_why,
            );
        }
        let start = Instant::now();
        let is_buy_burst = first.side == Side::Buy;
        let window_ms = if is_buy_burst {
            self.cfg.buy_batch_ms as i64
        } else {
            self.cfg.sell_batch_ms as i64
        };
        let mut merged: Option<Fill> = None;
        let mut mixed_buy_hashes = false;
        let mut latest_time = 0i64;
        let mut ids = Vec::new();
        let mut first_seen = None;
        let mut ordered = true;
        let existing = db::get::<Target>(c, &format!("target:{}:{}", market.id, first.wallet))?;
        let mut last = existing.and_then(|v| v.last.map(|(b, i)| (b, i, v.last_sub)));
        for (f, raw, seen) in rows {
            if is_buy_burst {
                ensure!(
                    f.side == Side::Buy
                        && first.taker
                        && f.taker
                        && f.market == market.id
                        && f.dir == first.dir
                        && f.wallet == first.wallet
                        && f.fee_in_cash == first.fee_in_cash
                        && f.qty > ZERO
                        && f.cash > ZERO
                        && *seen <= time + CLOCK_SKEW_MS
                        && (0..=window_ms).contains(&(seen - observed)),
                    "非同一买入合并窗口的主动成交"
                );
            } else {
                ensure!(
                    f.side == Side::Sell
                        && f.market == market.id
                        && f.dir == first.dir
                        && f.wallet == first.wallet
                        && f.hash == first.hash
                        && f.taker == first.taker
                        && f.qty > ZERO
                        && f.cash > ZERO
                        && *seen <= time + CLOCK_SKEW_MS
                        && (0..=window_ms).contains(&(seen - observed)),
                    "非同一减仓窗口的成交"
                );
            }
            if !db::raw(c, "chain", &f.id, *seen, raw)? {
                continue;
            }
            matches::chain(c, f, time + self.cfg.reconcile_ms)?;
            let index = (f.block, f.index, f.sub_index());
            ordered &= last.is_none_or(|l| l < index);
            last = Some(index);
            ids.push(&f.id);
            first_seen.get_or_insert(*seen);
            latest_time = latest_time.max(f.time);
            if let Some(sum) = &mut merged {
                if is_buy_burst && !f.hash.eq_ignore_ascii_case(&sum.hash) {
                    mixed_buy_hashes = true;
                }
                sum.qty = sum.qty.plus(f.qty)?;
                sum.cash = sum.cash.plus(f.cash)?;
                sum.fee = sum.fee.plus(f.fee)?;
                sum.time = sum.time.min(f.time);
                sum.id.clone_from(&f.id);
                sum.tx.clone_from(&f.tx);
                sum.block = f.block;
                sum.index = f.index;
            } else {
                merged = Some(f.clone());
            }
        }
        let Some(mut f) = merged else {
            return Ok(Decision::skip("重复"));
        };
        if mixed_buy_hashes {
            f.hash = format!("burst:{}", f.id);
        }
        // Keep earliest `sum.time` on `f` for strategy/latency accounting while recording the
        // burst's true latest fill timestamp for recent activity display (A09).
        follow::record_activity_ts(
            c,
            &format!("last_bet_tracked:{}", f.wallet),
            latest_time,
            time,
        )?;
        db::put(c, &format!("components:{}", f.id), &ids)?;
        if !ordered {
            let why = if is_buy_burst {
                "同批买单成交顺序异常，等待持仓核对"
            } else {
                "同一卖单成交顺序异常，等待持仓核对"
            };
            db::lock(c, &market.id, why)?;
            return Ok(Decision::skip("仓位未知"));
        }
        self.evaluate(
            c,
            Observation {
                fill: &f,
                market,
                book,
                observed: first_seen.unwrap_or(*observed),
                now: time,
                history,
            },
            start,
            history_why,
        )
    }
    fn evaluate(
        &self,
        c: &Connection,
        o: Observation<'_>,
        start: Instant,
        history_why: Option<&str>,
    ) -> Result<Decision> {
        let f = o.fill;
        #[cfg(feature = "exchange")]
        let live = self.exchange.is_some();
        #[cfg(not(feature = "exchange"))]
        let live = false;
        ensure!(live == db::flag(c, "live")?, "执行器与账本命名空间不符");
        ensure!(
            f.market == o.market.id && f.qty > ZERO && f.cash > ZERO,
            "成交或市场 ID 无效"
        );
        let mut wait_sync: Option<BTreeMap<String, PendingWait>> = None;
        let decision = self.decide(c, &o, history_why, &mut wait_sync)?;
        let elapsed = start.elapsed().as_micros() as i64;
        let decision_us =
            elapsed - decision.submit_us.unwrap_or_default() - decision.fill_us.unwrap_or_default();
        c.prepare_cached("INSERT INTO decisions VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)")?
            .execute(params![
                f.id,
                f.market,
                f.wallet,
                f.side.to_string(),
                f.dir.to_string(),
                f.time,
                o.observed,
                o.now,
                o.history,
                decision.reason,
                decision_us,
                decision.submit_us,
                decision.fill_us,
                decision.intent
            ])?;
        if let Some(ref detail) = decision.note {
            c.prepare_cached("INSERT OR REPLACE INTO decision_notes VALUES(?,?)")?
                .execute(params![f.id, detail])?;
        }
        if let Some(ref diag) = decision.diag {
            db::put(c, &format!("diag:{}", f.id), diag)?;
        }
        // B15: Pin exact orderbook snapshot used for executed trades, limit-waits, and
        // actionable misses so compact-mode pruning never erases decision evidence.
        if !o.history
            && let Some(book) = o.book
            && (decision.intent.is_some()
                || decision.reason == "等待限价回落"
                || (f.side == Side::Buy && is_missed_buy_trigger(decision.reason))
                || (f.side == Side::Sell
                    && !matches!(decision.reason, "无对应策略仓位" | "仅观察" | "历史补账")))
        {
            pin_book_evidence(c, &f.market, book, o.observed)?;
        }
        let _ = crate::tier::on_chain_activity(
            c,
            &f.wallet,
            &format!("市场 {} 发现链上{}成交", f.market, f.side.cn()),
            "fill",
            o.now,
        )?;
        if !o.history && !self.cfg.own.contains(&f.wallet) && !self.cfg.blocked.contains(&f.wallet)
        {
            self.emit_decision_alert(c, f, &decision, o.now, live, false)?;
        }
        if let Some(map) = wait_sync {
            self.sync_wait_hint(&map);
        }
        Ok(decision)
    }

    fn emit_decision_alert(
        &self,
        c: &Connection,
        f: &Fill,
        decision: &Decision,
        now_ms: i64,
        live: bool,
        post_wait: bool,
    ) -> Result<()> {
        let muted = follow::is_muted(c, &f.wallet)?;
        let first = format!("first:{}", f.wallet);
        let is_first = !muted && self.cfg.telegram_notify_first_fill && !db::flag(c, &first)?;
        if is_first {
            db::put(c, &first, &true)?;
        }
        let trade = decision.intent.is_some() && self.cfg.telegram_notify_trades;
        let missed = !muted
            && decision.intent.is_none()
            && f.side == Side::Buy
            && self.cfg.telegram_notify_trades
            && is_missed_buy_trigger(decision.reason);
        let skip = !muted
            && decision.intent.is_none()
            && self.cfg.telegram_notify_skips
            && !matches!(
                decision.reason,
                "未首次跨线" | "本波已触发过" | "被动买入" | "仅观察" | "等待限价回落"
            );
        if !(is_first || trade || missed || skip) {
            return Ok(());
        }
        let context = db::get::<String>(c, &format!("context:{}", f.wallet))?.unwrap_or_default();
        let who = match crate::monitor::context_name(c, &f.wallet)? {
            Some(name) => format!("{name} {}", f.wallet),
            None => f.wallet.clone(),
        };
        let detail = context.trim_start_matches('·').trim_start();
        let extra = if let Some(ref hash) = decision.intent {
            let i = Intent::by_hash(c, hash)?.expect("reserved and reconciled");
            format_intent_alert_extra(c, &self.cfg, &i, now_ms, live)?
        } else {
            String::new()
        };
        let (alert_id, kind) = if is_first {
            (format!("decision:{}", f.id), "首笔观察")
        } else if trade {
            // Post-wait fills use a distinct suffix so a prior `首笔观察` alert recorded when
            // the signal entered limit-wait never collides with the eventual trade alert (P1-3).
            let id = if post_wait {
                format!("decision:{}:fill", f.id)
            } else {
                format!("decision:{}", f.id)
            };
            (id, if live { "实盘意图" } else { "模拟跟单" })
        } else if missed {
            // At most one quiet missed-buy alert per (market, wallet, dir, reason).
            (
                format!(
                    "missed:{}:{}:{}:{}",
                    f.market, f.wallet, f.dir, decision.reason
                ),
                "未买上",
            )
        } else {
            let id = if post_wait {
                format!("decision:{}:skip", f.id)
            } else {
                format!("decision:{}", f.id)
            };
            (id, "跳过")
        };
        let outcome = if decision.intent.is_none() && missed {
            let eff_cfg = Risk::config(c, &self.cfg).unwrap_or_else(|_| self.cfg.clone());
            let plain = crate::check::explain(decision.reason, &eff_cfg);
            match &decision.note {
                Some(note) if !note.is_empty() => {
                    format!("未买上：{}（{note}）", plain.trim_start_matches("没跟："))
                }
                _ => format!("未买上：{}", plain.trim_start_matches("没跟：")),
            }
        } else if extra.is_empty() {
            decision.reason.to_owned()
        } else {
            format!("{} {extra}", decision.reason)
        };
        let portfolio = predict_portfolio_url(&f.wallet)?;
        let tx_tail = if f.tx.is_empty() {
            String::new()
        } else {
            let tx_url = bscscan_transaction_url(&f.tx)
                .unwrap_or_else(|_| format!("https://bscscan.com/tx/{}", f.tx));
            format!("\n{tx_url}")
        };
        let target_avg = f.cash.ratio(ONE, f.qty).ok().map(price);
        let target_line = match target_avg {
            Some(avg) => format!(
                "市场 {} · 目标{}{}，{} U / {} 份（均价 {avg}）",
                f.market,
                f.side.cn(),
                f.dir.cn(),
                short(f.cash),
                short(f.qty)
            ),
            None => format!(
                "市场 {} · 目标{}{}，{} U / {} 份",
                f.market,
                f.side.cn(),
                f.dir.cn(),
                f.cash,
                f.qty
            ),
        };
        db::emit(
            c,
            &alert_id,
            kind,
            now_ms,
            &format!("{who}\n{detail}\n{target_line}\n{outcome}\n{portfolio}{tx_tail}"),
        )?;
        Ok(())
    }

    fn record_wait_miss_gap(c: &Connection, w: &PendingWait, why: &str, time: i64) -> Result<()> {
        if w.net_normal_shares < MIN_SHARES || w.net_limit == ZERO || w.requote_attempt > 0 {
            return Ok(());
        }
        let t_now = Self::target_qty(c, &w.market_id, &w.fill.wallet, w.fill.dir)?.unwrap_or(ZERO);
        if t_now >= MIN_SHARES
            && let Some(mut st) =
                crate::net_pos::NetTrackState::load(c, &w.market_id, &w.fill.wallet, w.fill.dir)?
            && !st.waiting_new_round
            && w.net_round_id.is_none_or(|rid| rid == st.round_id)
        {
            st.push_gap(crate::net_pos::GapLot {
                source_fill_id: w.fill.id.clone(),
                created_ms: w.fill.time,
                max_price: w.net_limit,
                remaining_shares: w.net_normal_shares,
                round_id: st.round_id,
                reason: why.to_owned(),
                target_qty_at_miss: t_now,
            });
            st.last_action = format!("{why}，已记入漏单待补齐");
            st.last_updated_ms = time;
            st.save(c)?;
        }
        Ok(())
    }

    fn finalize_cancelled_waits(
        &self,
        c: &Connection,
        waits: Vec<PendingWait>,
        reason: &'static str,
        note_prefix: &str,
        time: i64,
        emit_alert: bool,
    ) -> Result<()> {
        self.finalize_cancelled_waits_opt(c, waits, reason, note_prefix, time, emit_alert, false)
    }

    #[allow(clippy::too_many_arguments)]
    fn finalize_cancelled_waits_opt(
        &self,
        c: &Connection,
        waits: Vec<PendingWait>,
        reason: &'static str,
        note_prefix: &str,
        time: i64,
        emit_alert: bool,
        record_gap: bool,
    ) -> Result<()> {
        #[cfg(feature = "exchange")]
        let live = self.exchange.is_some();
        #[cfg(not(feature = "exchange"))]
        let live = false;
        for w in waits {
            let waited = (time - w.started_ms).max(0);
            let ask_summary = w
                .lowest_ask
                .map(price)
                .unwrap_or_else(|| "无卖盘".to_owned());
            let note = format!(
                "{note_prefix}｜已等 {waited}ms（期间最低卖一 {ask_summary}，检查 {} 次盘口），未提交订单",
                w.ticks
            );
            // BUG 32: preserve original `decisions.decided_ms` (initial decision time); record
            // wait duration and resolution time in `DecisionDiag` instead.
            c.prepare_cached("UPDATE decisions SET reason=? WHERE id=?")?
                .execute(params![reason, w.fill.id])?;
            c.prepare_cached("INSERT OR REPLACE INTO decision_notes VALUES(?,?)")?
                .execute(params![w.fill.id, note])?;
            if let Some(mut diag) = db::get::<DecisionDiag>(c, &format!("diag:{}", w.fill.id))? {
                diag.final_status = Some(format!("WAIT_CANCELLED:{reason}"));
                diag.waited_ms = Some(waited);
                diag.wait_resolved_ms = Some(time);
                diag.recorded_ms = time;
                db::put(c, &format!("diag:{}", w.fill.id), &diag)?;
            }
            if record_gap {
                Self::record_wait_miss_gap(c, &w, note_prefix, time)?;
            }
            if emit_alert
                && !self.cfg.own.contains(&w.fill.wallet)
                && !self.cfg.blocked.contains(&w.fill.wallet)
            {
                let dec = Decision::skip_note(reason, note);
                self.emit_decision_alert(c, &w.fill, &dec, time, live, true)?;
            }
        }
        Ok(())
    }

    fn finalize_expired_waits(
        &self,
        c: &Connection,
        expired: Vec<PendingWait>,
        time: i64,
    ) -> Result<()> {
        #[cfg(feature = "exchange")]
        let live = self.exchange.is_some();
        #[cfg(not(feature = "exchange"))]
        let live = false;
        for w in expired {
            let waited = (time - w.started_ms).max(0);
            let ask_summary = w
                .lowest_ask
                .map(price)
                .unwrap_or_else(|| "卖盘为空".to_owned());
            let note = format!(
                "{}｜等待回落 {waited}ms 未成交（期间最低卖一 {ask_summary}，最高可买 {} U，检查 {} 次盘口），已提交订单：否",
                w.last_note,
                short(w.max_fillable_cash),
                w.ticks
            );
            // BUG 32: never overwrite original `decisions.decided_ms` on wait timeout.
            c.prepare_cached("UPDATE decisions SET reason=? WHERE id=?")?
                .execute(params!["深度、限价或起订量", w.fill.id])?;
            c.prepare_cached("INSERT OR REPLACE INTO decision_notes VALUES(?,?)")?
                .execute(params![w.fill.id, note])?;
            if let Some(mut diag) = db::get::<DecisionDiag>(c, &format!("diag:{}", w.fill.id))? {
                diag.final_status = Some("WAIT_EXPIRED".to_owned());
                if diag.best_ask.is_none() {
                    diag.best_ask = w.lowest_ask;
                }
                diag.waited_ms = Some(waited);
                diag.wait_resolved_ms = Some(time);
                diag.recorded_ms = time;
                db::put(c, &format!("diag:{}", w.fill.id), &diag)?;
            }
            Self::record_wait_miss_gap(c, &w, &format!("等待回落超时（{}）", w.last_cause), time)?;
            if !self.cfg.own.contains(&w.fill.wallet) && !self.cfg.blocked.contains(&w.fill.wallet)
            {
                let dec = Decision::skip_note("深度、限价或起订量", note);
                self.emit_decision_alert(c, &w.fill, &dec, time, live, true)?;
            }
        }
        Ok(())
    }

    /// Expires any pending limit-wait signals whose deadline has been reached, updating their
    /// `decisions` row to `深度、限价或起订量` with wait diagnostics and emitting the `未买上` alert.
    pub fn expire_waits(&self, c: &Connection, time: i64) -> Result<usize> {
        if self.has_shadow_requotes() {
            let _ = expire_shadow_requotes(c, time)?;
            self.sync_shadow_hint(c);
        }
        if !self.has_waits() {
            return Ok(0);
        }
        let mut map = load_pending_waits(c)?;
        let cur_ctrl = db::control_epoch(c)?;
        let ctrl_keys: Vec<String> = map
            .iter()
            .filter(|(_, w)| w.control_epoch != cur_ctrl)
            .map(|(k, _)| k.clone())
            .collect();
        let mut ctrl_cancelled = Vec::with_capacity(ctrl_keys.len());
        for k in ctrl_keys {
            if let Some(w) = map.remove(&k) {
                ctrl_cancelled.push(w);
            }
        }
        let expired_keys: Vec<String> = map
            .iter()
            .filter(|(_, w)| time >= w.deadline_ms)
            .map(|(k, _)| k.clone())
            .collect();
        let mut expired = Vec::with_capacity(expired_keys.len());
        for k in expired_keys {
            if let Some(w) = map.remove(&k) {
                expired.push(w);
            }
        }
        let n = expired.len() + ctrl_cancelled.len();
        if n > 0 {
            save_pending_waits(c, &map)?;
            if !ctrl_cancelled.is_empty() {
                self.finalize_cancelled_waits(
                    c,
                    ctrl_cancelled,
                    "已暂停开仓",
                    "等待期间执行了暂停/急停/恢复操作，自动取消旧限价等待",
                    time,
                    true,
                )?;
            }
            if !expired.is_empty() {
                self.finalize_expired_waits(c, expired, time)?;
            }
        }
        self.sync_wait_hint(&map);
        Ok(n)
    }

    /// Drains queued independent follow-sell obligations (`kv["pending_exits"]`) for `market`
    /// once no blocking intent is pending on `market` (BUG 09). Executes at most one live exit
    /// at a time per market (remaining wallets stay queued and drain as soon as it finishes),
    /// or all queued paper exits sequentially inside the caller's transaction.
    pub fn drain_pending_exits(
        &self,
        c: &Connection,
        market: &Market,
        book: Option<&Book>,
        time: i64,
    ) -> Result<Vec<Decision>> {
        let mut list = load_pending_exits(c)?;
        if list.is_empty() {
            self.sync_exit_hint(&list);
            return Ok(Vec::new());
        }
        if db::flag(c, "reconcile_only")?
            || db::flag(c, "emergency")?
            || db::flag(c, "reorg")?
            || db::flag(c, &format!("lock:{}", market.id))?
            || db::pending(c, Some(&market.id))?
        {
            self.sync_exit_hint(&list);
            return Ok(Vec::new());
        }
        #[cfg(feature = "exchange")]
        let live = self.exchange.is_some();
        #[cfg(not(feature = "exchange"))]
        let live = false;
        let cfg = &self.cfg;
        let mut results = Vec::new();
        let mut modified = false;
        loop {
            if db::pending(c, Some(&market.id))? {
                break;
            }
            let Some(pos_idx) = list.iter().position(|x| x.market_id == market.id) else {
                break;
            };
            let pe = list.remove(pos_idx);
            modified = true;
            let portfolio = Portfolio::load(c, cfg, time)?;
            let Some((pk, p)) = portfolio.find_open_for(&market.id, &pe.fill.wallet) else {
                continue;
            };
            if p.dir != pe.fill.dir || p.qty < MIN_SHARES {
                continue;
            }
            if crate::risk::wallet_rules(c)?
                .get(&pe.fill.wallet)
                .and_then(|r| r.follow_sell)
                == Some(false)
            {
                continue;
            }
            let goal_key = format!("goal:{pk}:{}", pe.fill.dir);
            let ideal_key = format!("ideal_goal:{pk}:{}", pe.fill.dir);
            let desired_raw = db::get::<Amount>(c, &goal_key)?.unwrap_or(ZERO).min(p.qty);
            let desired = if desired_raw < market.min_qty {
                ZERO
            } else {
                desired_raw
            };
            let budget = p.qty.saturating_sub(desired);
            if budget < market.min_qty {
                continue;
            }
            let ideal_now = db::get::<Amount>(c, &ideal_key)?
                .unwrap_or(desired)
                .min(p.qty);
            let write_gap = |c: &Connection, actual: Amount, reason: &str| -> Result<()> {
                write_queued_exit_gap(c, &pk, &pe, actual, ideal_now, reason, time)
            };
            if time >= market.end
                || market.valid_until < time
                || db::get::<Direction>(c, &format!("winner:{}", market.id))?.is_some()
            {
                write_gap(c, p.qty, "排队退出时市场已关闭或结算")?;
                db::pause(c, &pe.fill.id, "排队退出时市场已关闭，退出需人工核对")?;
                c.prepare_cached("UPDATE decisions SET reason=? WHERE id=?")?
                    .execute(params!["市场不符或不可交易", pe.fill.id])?;
                c.prepare_cached("INSERT OR REPLACE INTO decision_notes VALUES(?,?)")?
                    .execute(params![
                        pe.fill.id,
                        "排队退出时市场已关闭或结算，已暂停开仓等待核对"
                    ])?;
                continue;
            }
            // Live Predict+BSC order confirmation takes ~3.0–4.2s (P50 ~3.5s), which exceeds
            // `cfg.expiry` (3s). Once a sell signal was validated fresh on arrival (`observed_ms`),
            // allow up to `QUEUED_EXIT_TTL_MS` (20s) while waiting for the prior order + wallet
            // share snapshot to finish, while still requiring live market, fresh book, and price floor.
            let queued_ttl = cfg.expiry.max(QUEUED_EXIT_TTL_MS);
            let queued_deadline = pe.queued_ms.saturating_add(queued_ttl);
            if pe.fill.time > time + CLOCK_SKEW_MS
                || pe.observed_ms.saturating_sub(pe.fill.time) > cfg.expiry
                || time > queued_deadline
            {
                write_gap(c, p.qty, "排队退出时卖出信号已过期")?;
                db::pause(c, &pe.fill.id, "排队退出时卖出信号过期，先核对实际仓位")?;
                c.prepare_cached("UPDATE decisions SET reason=? WHERE id=?")?
                    .execute(params!["卖出信号过期", pe.fill.id])?;
                c.prepare_cached("INSERT OR REPLACE INTO decision_notes VALUES(?,?)")?
                    .execute(params![
                        pe.fill.id,
                        "排队等待期间卖出信号已过期，已记录余仓差额"
                    ])?;
                continue;
            }
            let Some(fresh_book) =
                book.filter(|b| b.time <= time + CLOCK_SKEW_MS && time - b.time <= cfg.book_age)
            else {
                // Keep queued until a fresh book tick arrives (up to `queued_deadline`).
                let mut requeued = pe;
                requeued.attempts = requeued.attempts.saturating_add(1);
                list.insert(pos_idx, requeued);
                break;
            };
            let reference = pe.fill.cash.ratio(ONE, pe.fill.qty)?;
            let floor = reference
                .saturating_sub(cfg.sell_slip)
                .max(Amount(market.tick()));
            let q = orders::quote(market, fresh_book, pe.fill.dir, Side::Sell, budget, floor)?;
            let fee_exceeds = q.fee_in_received_asset >= q.cash;
            if q.qty < market.min_qty || fee_exceeds {
                write_gap(c, p.qty, "排队退出时卖出深度或底价不足")?;
                if pe.target_after < market.leftover() {
                    db::pause(c, &pe.fill.id, "目标已经平仓，排队退出未能成交")?;
                }
                let note = format!(
                    "排队退出失败：卖出底价 {}，可卖 {} 份",
                    price(floor),
                    short(q.qty)
                );
                c.prepare_cached("UPDATE decisions SET reason=? WHERE id=?")?
                    .execute(params!["深度、限价或起订量", pe.fill.id])?;
                c.prepare_cached("INSERT OR REPLACE INTO decision_notes VALUES(?,?)")?
                    .execute(params![pe.fill.id, note])?;
                continue;
            }
            let seq = orders::next_attempt_seq(c, &market.id, p.seq)?;
            let submit_book = orders::SubmitBook::capture(
                market,
                fresh_book,
                pe.fill.dir,
                Side::Sell,
                floor,
                q.worst,
                time,
            )?;
            let mut intent = Intent::plan(&pe.fill, seq, budget, floor, reference, q);
            intent.fee_in_cash = true;
            intent.signal_time_ms = pe.fill.time;
            intent.submit_book = Some(submit_book);
            intent.exec_timing = Some(orders::ExecTiming {
                reserved_ms: Some(time),
                ..Default::default()
            });
            #[cfg(feature = "exchange")]
            if let Some(exchange) = &self.exchange {
                let ob = Observation {
                    fill: &pe.fill,
                    market,
                    book: Some(fresh_book),
                    observed: pe.observed_ms,
                    now: time,
                    history: false,
                };
                let mut i = intent;
                if !exchange.reserve_queued_exit(c, cfg, &ob, &mut i, queued_deadline)? {
                    if queued_deadline > time {
                        // Awaiting fresh `funds:{market}` snapshot (e.g. after a peer wallet's
                        // order just settled) or transient guard — keep queued until deadline.
                        list.insert(pos_idx, pe);
                        break;
                    }
                    write_gap(c, p.qty, "排队实盘退出保护或资金核对未通过")?;
                    db::pause(c, &pe.fill.id, "排队实盘退出保护未通过，请复核剩余持仓")?;
                    c.prepare_cached("UPDATE decisions SET reason=? WHERE id=?")?
                        .execute(params!["执行钱包未就绪或签名保护不满足", pe.fill.id])?;
                    continue;
                }
                write_gap(c, desired, "历史漏卖后仍有余仓差额，请人工核对")?;
                let note = format!(
                    "排队结束后自动恢复独立跟卖（排队 {}ms）",
                    time.saturating_sub(pe.queued_ms)
                );
                c.prepare_cached("UPDATE decisions SET reason=?, intent=? WHERE id=?")?
                    .execute(params!["SELL", i.hash, pe.fill.id])?;
                c.prepare_cached("INSERT OR REPLACE INTO decision_notes VALUES(?,?)")?
                    .execute(params![pe.fill.id, note])?;
                let dec = Decision {
                    reason: "SELL",
                    intent: Some(i.hash),
                    submit_us: None,
                    fill_us: None,
                    note: Some(note),
                    diag: None,
                };
                if !cfg.own.contains(&pe.fill.wallet) && !cfg.blocked.contains(&pe.fill.wallet) {
                    self.emit_decision_alert(c, &pe.fill, &dec, time, live, true)?;
                }
                results.push(dec);
                // Live exchange now has a pending intent on `market`; remaining exits drain when it settles.
                break;
            }
            let started = Instant::now();
            if !intent.reserve(c)? {
                write_gap(c, p.qty, "排队退出意图已被占用")?;
                continue;
            }
            let submission = started.elapsed().as_micros() as i64;
            let confirm = Instant::now();
            let status = if intent.expected.full {
                Status::Filled
            } else {
                Status::PartialCancelled
            };
            orders::reconcile(c, cfg, &intent.hash, status, intent.receipt(), time)?;
            let actual_after = Portfolio::load(c, cfg, time)?
                .find_open_for(&market.id, &pe.fill.wallet)
                .map_or(ZERO, |(_, pos)| pos.qty);
            let rem_after = actual_after.max(desired);
            if status == Status::PartialCancelled && actual_after > desired {
                write_gap(c, rem_after, "排队跟卖部分成交，存在余仓差额，请核对")?;
                db::pause(
                    c,
                    &format!("partial_exit:{}", intent.hash),
                    "排队跟卖未全部成交，已暂停开仓，请核对剩余持仓",
                )?;
            } else {
                write_gap(c, rem_after, "历史漏卖后仍有余仓差额，请人工核对")?;
            }
            let note = format!(
                "前笔订单结束后自动执行独立跟卖（排队 {}ms）",
                time.saturating_sub(pe.queued_ms)
            );
            let fill_us = confirm.elapsed().as_micros() as i64;
            c.prepare_cached(
                "UPDATE decisions SET reason=?, submit_us=?, fill_us=?, intent=? WHERE id=?",
            )?
            .execute(params![
                "SELL",
                submission,
                fill_us,
                intent.hash,
                pe.fill.id
            ])?;
            c.prepare_cached("INSERT OR REPLACE INTO decision_notes VALUES(?,?)")?
                .execute(params![pe.fill.id, note])?;
            let dec = Decision {
                reason: "SELL",
                intent: Some(intent.hash),
                submit_us: Some(submission),
                fill_us: Some(fill_us),
                note: Some(note),
                diag: None,
            };
            if !cfg.own.contains(&pe.fill.wallet) && !cfg.blocked.contains(&pe.fill.wallet) {
                self.emit_decision_alert(c, &pe.fill, &dec, time, live, true)?;
            }
            results.push(dec);
        }
        if modified {
            save_pending_exits(c, &list)?;
        }
        self.sync_exit_hint(&list);
        Ok(results)
    }

    /// Whether any follow-sell waits in the exit queue, or the queue has to be read again.
    pub fn has_pending_exits(&self) -> bool {
        self.pending_exits_active.load(Ordering::Acquire)
    }

    /// Gives up on every queued exit whose time is over, whichever market it is for.
    ///
    /// [`Self::drain_pending_exits`] does this for the market it is called for, and it is
    /// called when that market's book moves or one of its orders ends. An exit whose
    /// market has closed, or one left over by a restart, gets neither. It would stay in
    /// the queue for good: never reported as missed, and its trader could not be deleted.
    /// An exit that waits behind an order is left alone, because the end of that order
    /// drains it.
    pub fn expire_pending_exits(&self, c: &Connection, time: i64) -> Result<usize> {
        let cfg = &self.cfg;
        let list = load_pending_exits(c)?;
        let limit = cfg.expiry.max(QUEUED_EXIT_TTL_MS);
        let mut kept = Vec::with_capacity(list.len());
        let mut state = None;
        let mut expired = 0;
        for pe in list {
            if time <= pe.queued_ms.saturating_add(limit) || db::pending(c, Some(&pe.market_id))? {
                kept.push(pe);
                continue;
            }
            expired += 1;
            let (portfolio, rules) = match &state {
                Some(loaded) => loaded,
                None => state.insert((
                    Portfolio::load(c, cfg, time)?,
                    crate::risk::wallet_rules(c)?,
                )),
            };
            // Nothing is left to protect once the position is closed or settled.
            let Some((pk, p)) = portfolio.find_open_for(&pe.market_id, &pe.fill.wallet) else {
                continue;
            };
            if p.dir != pe.fill.dir
                || rules.get(&pe.fill.wallet).and_then(|r| r.follow_sell) == Some(false)
            {
                continue;
            }
            // The size the sale called for, as the drain works it out.
            // A market record that cannot be read leaves the smallest size unknown, and
            // the exit is then reported rather than dropped.
            let min_qty = db::get::<Market>(c, &format!("market_meta:{}", pe.market_id))
                .ok()
                .flatten()
                .map(|m| m.min_qty);
            let goal = db::get::<Amount>(c, &format!("goal:{pk}:{}", pe.fill.dir))?
                .unwrap_or(ZERO)
                .min(p.qty);
            let desired = if min_qty.is_some_and(|least| goal < least) {
                ZERO
            } else {
                goal
            };
            let unsold = p.qty.saturating_sub(desired);
            if unsold == ZERO || min_qty.is_some_and(|least| unsold < least) {
                continue;
            }
            let ideal = db::get::<Amount>(c, &format!("ideal_goal:{pk}:{}", pe.fill.dir))?
                .unwrap_or(desired)
                .min(p.qty);
            write_queued_exit_gap(c, &pk, &pe, p.qty, ideal, "排队退出时卖出信号已过期", time)?;
            db::pause(c, &pe.fill.id, "排队退出时卖出信号过期，先核对实际仓位")?;
            c.prepare_cached("UPDATE decisions SET reason=? WHERE id=?")?
                .execute(params!["卖出信号过期", pe.fill.id])?;
            c.prepare_cached("INSERT OR REPLACE INTO decision_notes VALUES(?,?)")?
                .execute(params![
                    pe.fill.id,
                    "排队的跟卖到期仍未能执行，已记录余仓差额"
                ])?;
        }
        if expired > 0 {
            save_pending_exits(c, &kept)?;
        }
        self.sync_exit_hint(&kept);
        Ok(expired)
    }

    /// Automatically syncs fresh `TargetNetPosition` buys that were blocked solely because our
    /// own previous order on this market was waiting for exchange/BSC confirmation (`"同市场有在途订单"`
    /// / `"有未完成订单"`). Runs strictly AFTER `drain_pending_exits` and fresh wallet snapshot checks,
    /// honors every single risk/price/exposure/single-sided/no-sell guardrail, and gives each
    /// blocked gap lot at most ONE automatic sync attempt (`drained_in_flight_ids`).
    pub fn drain_in_flight_buy_gaps(
        &self,
        c: &Connection,
        market: &Market,
        book: Option<&Book>,
        time: i64,
    ) -> Result<Option<Decision>> {
        let started = Instant::now();
        #[cfg(feature = "exchange")]
        let live = self.exchange.is_some();
        #[cfg(not(feature = "exchange"))]
        let live = false;
        if db::flag(c, "emergency")?
            || db::flag(c, "reorg")?
            || db::flag(c, "pause")?
            || db::flag(c, "reconcile_only")?
            || db::flag(c, &format!("lock:{}", market.id))?
            || db::pending(c, None)?
        {
            return Ok(None);
        }
        if live && (!db::flag(c, "funds_ready")? || !db::flag(c, "wallet_ready")?) {
            return Ok(None);
        }
        if load_pending_exits(c)?
            .iter()
            .any(|x| x.market_id == market.id)
        {
            return Ok(None);
        }
        let open_from = market.trade_open();
        if market.asset != self.cfg.asset
            || market.seconds != self.cfg.seconds
            || market.end.checked_sub(market.start) != Some(self.cfg.seconds * 1000)
            || time < open_from
            || time >= market.end
            || market.end - time < self.cfg.cutoff
            || market.valid_until < time
            || db::get::<Direction>(c, &format!("winner:{}", market.id))?.is_some()
        {
            self.clear_in_flight_gap_market(&market.id);
            return Ok(None);
        }
        let Some(book) =
            book.filter(|b| b.time <= time + CLOCK_SKEW_MS && time - b.time <= self.cfg.book_age)
        else {
            return Ok(None);
        };
        let risk = Risk::load(c, &self.cfg)?;
        if !risk.net_continuous_add || !risk.auto_sync_in_flight {
            self.clear_in_flight_gap_market(&market.id);
            return Ok(None);
        }
        if risk.add_cutoff_ms > 0 && market.end.saturating_sub(time) < i64::from(risk.add_cutoff_ms)
        {
            self.clear_in_flight_gap_market(&market.id);
            return Ok(None);
        }
        let rules = crate::risk::wallet_rules(c)?;
        let states: Vec<crate::net_pos::NetTrackState> = crate::net_pos::list_active(c)?
            .into_iter()
            .filter(|st| {
                st.market == market.id && !st.waiting_new_round && !st.pending_gaps.is_empty()
            })
            .collect();
        let mut has_unexpired_in_flight = false;
        for st in states {
            if self.cfg.own.contains(&st.wallet) || self.cfg.blocked.contains(&st.wallet) {
                continue;
            }
            let listed = match follow::has(c, &st.wallet)? {
                Some(v) => v,
                None => self.configured.contains(&st.wallet),
            };
            if !listed {
                continue;
            }
            let rule = rules.get(&st.wallet);
            if crate::net_pos::is_net_position_mode(&risk, rule).is_none()
                || rule.and_then(|r| r.catchup_enabled) == Some(false)
            {
                continue;
            }
            let max_age = if crate::net_pos::effective_catchup(&risk, rule) {
                crate::net_pos::effective_catchup_age_ms(&risk)
            } else {
                crate::net_pos::IN_FLIGHT_GAP_MAX_AGE_MS
            };
            let fresh_lots: Vec<&crate::net_pos::GapLot> = st
                .pending_gaps
                .iter()
                .filter(|lot| {
                    lot.round_id == st.round_id
                        && crate::net_pos::is_in_flight_gap_reason(&lot.reason)
                        && !st.is_in_flight_drained(&lot.source_fill_id)
                        && time.saturating_sub(lot.created_ms) <= i64::from(max_age)
                })
                .collect();
            if fresh_lots.is_empty() {
                continue;
            }
            has_unexpired_in_flight = true;
            let latest_gap = fresh_lots
                .iter()
                .max_by_key(|g| g.created_ms)
                .expect("non-empty fresh_lots");
            if self.has_recent_target_sell(&market.id, &st.wallet, st.dir, latest_gap.created_ms) {
                continue;
            }
            let target = db::get::<Target>(c, &format!("target:{}:{}", market.id, st.wallet))?
                .unwrap_or_default();
            let target_qty_now = target.get(st.dir);
            if target_qty_now < MIN_SHARES || target.get(st.dir.opposite()) >= market.leftover() {
                continue;
            }
            let ref_vwap = if st.last_in_flight_vwap > ZERO {
                st.last_in_flight_vwap
            } else {
                latest_gap.max_price
            };
            let ref_cash = target_qty_now.cost(ref_vwap)?.max(ONE);
            let tx_from_gap = latest_gap
                .source_fill_id
                .split(':')
                .nth(1)
                .filter(|h| h.starts_with("0x") && h.len() == 66)
                .unwrap_or("")
                .to_owned();
            let synth_fill = Fill {
                id: format!("sync:{}:{}:{}:{time}", market.id, st.wallet, st.dir),
                block: 0,
                index: 0,
                tx: tx_from_gap,
                time,
                market: market.id.clone(),
                wallet: st.wallet.clone(),
                hash: format!("sync:{}", latest_gap.source_fill_id),
                dir: st.dir,
                side: Side::Buy,
                taker: true,
                cash: ref_cash,
                qty: target_qty_now,
                fee: ZERO,
                fee_in_cash: market.protocol == crate::protocol::Protocol::Predict,
            };
            let mut no_wait_sync = None;
            let outcome = self.try_buy_from_book(
                c,
                &synth_fill,
                market,
                book,
                ref_cash,
                target_qty_now,
                ref_vwap,
                ref_vwap,
                None,
                time,
                time,
                None,
                0,
                false,
                target_qty_now,
                target_qty_now,
                &[],
                None,
                &mut no_wait_sync,
                true,
            )?;
            if let BuyAttempt::Done(mut decision) = outcome
                && decision.intent.is_some()
            {
                let note = format!(
                    "前笔订单确认完成后自动补齐在途期间净持仓差额（共 {} 笔待补记录）",
                    fresh_lots.len()
                );
                decision.note = Some(note.clone());
                let elapsed = started.elapsed().as_micros() as i64;
                let decision_us = (elapsed
                    - decision.submit_us.unwrap_or_default()
                    - decision.fill_us.unwrap_or_default())
                .max(0);
                c.prepare_cached("INSERT INTO decisions VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)")?
                    .execute(params![
                        synth_fill.id,
                        synth_fill.market,
                        synth_fill.wallet,
                        synth_fill.side.to_string(),
                        synth_fill.dir.to_string(),
                        latest_gap.created_ms,
                        time,
                        time,
                        false,
                        decision.reason,
                        decision_us,
                        decision.submit_us,
                        decision.fill_us,
                        decision.intent,
                    ])?;
                c.prepare_cached("INSERT OR REPLACE INTO decision_notes VALUES(?,?)")?
                    .execute(params![synth_fill.id, note])?;
                if let Some(ref diag) = decision.diag {
                    db::put(c, &format!("diag:{}", synth_fill.id), diag)?;
                }
                pin_book_evidence(c, &market.id, book, time)?;
                self.emit_decision_alert(c, &synth_fill, &decision, time, live, true)?;
                return Ok(Some(decision));
            }
        }
        if !has_unexpired_in_flight {
            self.clear_in_flight_gap_market(&market.id);
        }
        Ok(None)
    }

    /// Called immediately when a fresh orderbook update arrives for `market`.
    /// Zero-cost no-op when no real-time BUY signal or queued independent exit is waiting for `market`.
    /// When a wait is active, performs full fresh P0 safety, target-position, risk, cash,
    /// and orderbook validation inside the caller's write transaction, guaranteeing at most
    /// 1 order per signal and immediate cancellation on target sell/reversal/pause/expiry/risk-edit.
    pub fn on_book_update(
        &self,
        c: &Connection,
        market: &Market,
        book: &Book,
        time: i64,
    ) -> Result<Vec<Decision>> {
        if self.has_shadow_requotes_for(&market.id) {
            let _ = self.eval_shadow_requotes(c, market, book, time)?;
        }
        let mut results = Vec::new();
        if self.has_pending_exits_for(&market.id) {
            results.extend(self.drain_pending_exits(c, market, Some(book), time)?);
        }
        if self.has_in_flight_gap_for(&market.id)
            && let Some(d) = self.drain_in_flight_buy_gaps(c, market, Some(book), time)?
        {
            results.push(d);
        }
        if !self.has_waits_for(&market.id) {
            return Ok(results);
        }
        let mut map = load_pending_waits(c)?;
        let mut dirty_map = false;
        // Expire any already-past-deadline waits across all markets first.
        let expired_keys: Vec<String> = map
            .iter()
            .filter(|(_, w)| time >= w.deadline_ms)
            .map(|(k, _)| k.clone())
            .collect();
        if !expired_keys.is_empty() {
            let mut expired = Vec::with_capacity(expired_keys.len());
            for k in expired_keys {
                if let Some(w) = map.remove(&k) {
                    expired.push(w);
                }
            }
            dirty_map = true;
            self.finalize_expired_waits(c, expired, time)?;
        }
        let candidate_ids: Vec<String> = map
            .iter()
            .filter(|(_, w)| w.market_id == market.id)
            .map(|(k, _)| k.clone())
            .collect();
        if candidate_ids.is_empty()
            || book.time > time + CLOCK_SKEW_MS
            || time - book.time > self.cfg.book_age
        {
            if dirty_map {
                save_pending_waits(c, &map)?;
            }
            self.sync_wait_hint(&map);
            return Ok(results);
        }
        #[cfg(feature = "exchange")]
        let live = self.exchange.is_some();
        #[cfg(not(feature = "exchange"))]
        let live = false;
        let risk_now = Risk::load(c, &self.cfg)?;
        let cur_risk_ver = crate::risk::risk_version(c)?;
        let cur_risk_hash = risk_snapshot_hash(&risk_now)?;
        let cur_rules_rev = crate::risk::wallet_rules_revision(c)?;
        let cur_net_epoch = self.net_epoch.load(Ordering::Acquire);
        let cur_control_epoch = db::control_epoch(c)?;
        let streaks_now = crate::risk::StreakState::load(c, time)?;
        for id in candidate_ids {
            let Some(w) = map.get(&id).cloned() else {
                continue;
            };
            // DB-level at-most-once guard: if any intent was already reserved for this signal, drop wait.
            let already_reserved: bool = c
                .prepare_cached(
                    "SELECT EXISTS(SELECT 1 FROM intents WHERE market=?1 AND source=?2)",
                )?
                .query_row(params![w.market_id, w.fill.id], |r| r.get(0))?;
            if already_reserved {
                map.remove(&id);
                dirty_map = true;
                continue;
            }
            // B02: Cancel immediately if pause/emergency/resume control epoch advanced while waiting.
            if w.control_epoch != cur_control_epoch {
                if let Some(removed) = map.remove(&id) {
                    dirty_map = true;
                    self.finalize_cancelled_waits(
                        c,
                        vec![removed],
                        "已暂停开仓",
                        "等待期间执行了暂停/急停/恢复操作，自动取消旧限价等待",
                        time,
                        true,
                    )?;
                }
                continue;
            }
            // BUG 05: Cancel immediately on process restart or WS disconnect/reconnect epoch change.
            if (w.boot_id != 0 && w.boot_id != self.boot_id) || w.net_epoch != cur_net_epoch {
                if let Some(removed) = map.remove(&id) {
                    dirty_map = true;
                    let msg = if removed.boot_id != 0 && removed.boot_id != self.boot_id {
                        "机器人已重启，自动取消重启前的旧限价等待"
                    } else {
                        "行情或链上连接中断重连，自动取消断线前的旧限价等待"
                    };
                    self.finalize_cancelled_waits(
                        c,
                        vec![removed],
                        "深度、限价或起订量",
                        msg,
                        time,
                        true,
                    )?;
                }
                continue;
            }
            // P1-1: Honor live risk edits that disable or shorten `limit_wait_ms` (or `requote_on_zero_fill`) while waits are queued.
            if risk_now.limit_wait_ms == 0
                || (w.requote_attempt > 0 && !risk_now.requote_on_zero_fill)
            {
                if let Some(removed) = map.remove(&id) {
                    dirty_map = true;
                    let msg = if removed.requote_attempt > 0 && !risk_now.requote_on_zero_fill {
                        "等待重报期间已关闭零成交安全重报，取消本次重报"
                    } else {
                        "等待回落期间已关闭限价等待，取消本次等待"
                    };
                    self.finalize_cancelled_waits(
                        c,
                        vec![removed],
                        "深度、限价或起订量",
                        msg,
                        time,
                        true,
                    )?;
                }
                continue;
            }
            let live_deadline = w.deadline_ms.min(
                w.started_ms
                    .saturating_add(i64::from(risk_now.limit_wait_ms)),
            );
            if time >= live_deadline {
                if let Some(removed) = map.remove(&id) {
                    dirty_map = true;
                    self.finalize_expired_waits(c, vec![removed], time)?;
                }
                continue;
            }
            // Re-verify every hard P0 safety guard against fresh DB state.
            let hard_block: Option<(&'static str, &'static str)> = if db::flag(c, "reconcile_only")?
            {
                Some((
                    "仅对账模式",
                    "当前运行于 --reconcile-only 只读对账模式，不自动下单",
                ))
            } else if db::flag(c, "emergency")?
                || db::flag(c, "reorg")?
                || db::flag(c, &format!("lock:{}", market.id))?
            {
                Some(("冻结", "等待回落期间触发紧急停止、重组或市场冻结"))
            } else if db::flag(c, "pause")? {
                Some(("已暂停开仓", "等待回落期间已暂停开仓"))
            } else if db::pending(c, None)? {
                Some(("有未完成订单", "等待回落期间存在未完成订单"))
            } else if market.valid_until < time
                || time >= market.end
                || db::get::<Direction>(c, &format!("winner:{}", market.id))?.is_some()
            {
                Some(("市场不符或不可交易", "等待回落期间市场已关闭或结算"))
            } else if w.fill.time > time + CLOCK_SKEW_MS || time - w.fill.time > self.cfg.expiry {
                Some(("买入信号过期", "等待回落期间买入信号已过期"))
            } else if market.end - time < self.cfg.cutoff {
                Some(("临近收盘", "等待回落期间进入收盘禁开期"))
            } else if self.has_recent_target_sell(
                &market.id,
                &w.fill.wallet,
                w.fill.dir,
                w.started_ms,
            ) {
                // BUG 06: Cancel immediately if a target SELL log already arrived (even while still
                // buffered in `sell_batch_ms` before hitting SQLite).
                Some((
                    "等待期间目标已减仓",
                    "已检测到目标链上卖出信号（批次汇总中），立即取消本次跟买",
                ))
            } else if let Some(rid) = w.net_round_id
                && crate::net_pos::NetTrackState::load(c, &market.id, &w.fill.wallet, w.fill.dir)?
                    .is_some_and(|st| st.waiting_new_round || st.round_id != rid)
            {
                // A10: Cancel stale wait immediately if target moved to a new round or waiting_new_round.
                Some((
                    "等待期间目标已减仓",
                    "等待回落期间目标已切换新轮，自动取消旧轮限价等待",
                ))
            } else {
                let listed = match follow::has(c, &w.fill.wallet)? {
                    Some(v) => v,
                    None => self.configured.contains(&w.fill.wallet),
                } && !follow::is_muted(c, &w.fill.wallet)?
                    && !self.cfg.own.contains(&w.fill.wallet)
                    && !self.cfg.blocked.contains(&w.fill.wallet);
                if !listed {
                    Some(("仅观察", "等待回落期间该钱包已移出跟单名单或屏蔽"))
                } else {
                    let t_now =
                        db::get::<Target>(c, &format!("target:{}:{}", market.id, w.fill.wallet))?
                            .unwrap_or_default();
                    if t_now.get(w.fill.dir.opposite()) >= market.leftover() {
                        Some(("目标双边持仓", "等待回落期间目标买入反方向"))
                    } else if t_now.get(w.fill.dir) < w.target_qty_at_signal
                        || t_now.get(w.fill.dir) < market.leftover()
                    {
                        Some(("等待期间目标已减仓", "等待回落期间目标已卖出减仓，取消跟买"))
                    } else if risk_now.effective_confirmations(&self.cfg) > 1
                        && w.confirmers.len() < risk_now.effective_confirmations(&self.cfg)
                    {
                        Some(("等待同向确认", "等待回落期间已切换为多钱包同向确认模式"))
                    } else if w.was_instant_follow && !risk_now.instant_follow {
                        // BUG 05: Turning off instant_follow invalidates waits created under instant_follow.
                        Some((
                            "未首次跨线",
                            "等待回落期间已关闭即时跟单，原信号需重新满足门槛规则，已取消等待",
                        ))
                    } else if cur_risk_ver != w.risk_version
                        || (!w.risk_snapshot_hash.is_empty()
                            && cur_risk_hash != w.risk_snapshot_hash)
                        || (!w.wallet_rule_hash.is_empty() && cur_rules_rev != w.wallet_rule_hash)
                    {
                        // BUG 05: Any change to global risk, per-wallet rules, or follow state invalidates old waits.
                        Some((
                            "深度、限价或起订量",
                            "等待回落期间风控参数或单钱包规则已修改，自动取消旧限价等待",
                        ))
                    } else if !w.confirmers.is_empty() {
                        // P2 #8: Re-verify multi-wallet confirming voters still hold the side.
                        let mut lost_quorum = false;
                        for voter in &w.confirmers {
                            if voter == &w.fill.wallet {
                                continue;
                            }
                            let v_listed = match follow::has(c, voter)? {
                                Some(v) => v,
                                None => self.configured.contains(voter),
                            } && !follow::is_muted(c, voter)?
                                && !self.cfg.own.contains(voter)
                                && !self.cfg.blocked.contains(voter);
                            let v_cooling = streaks_now
                                .wallet_cooldown
                                .get(voter)
                                .is_some_and(|&u| u > time);
                            let v_pos =
                                db::get::<Target>(c, &format!("target:{}:{voter}", market.id))?
                                    .is_some_and(|t| {
                                        t.get(w.fill.dir) >= market.leftover()
                                            && t.get(w.fill.dir.opposite()) < market.leftover()
                                    });
                            if !v_listed || v_cooling || !v_pos {
                                lost_quorum = true;
                                break;
                            }
                        }
                        if lost_quorum {
                            Some(("等待同向确认", "等待回落期间同向确认钱包已退出或失效"))
                        } else {
                            None
                        }
                    } else {
                        None
                    }
                }
            };
            if let Some((reason, why)) = hard_block {
                if let Some(removed) = map.remove(&id) {
                    dirty_map = true;
                    let record_gap = reason == "有未完成订单";
                    self.finalize_cancelled_waits_opt(
                        c,
                        vec![removed],
                        reason,
                        why,
                        time,
                        true,
                        record_gap,
                    )?;
                }
                continue;
            }
            let waited_ms = (time - w.started_ms).max(0);
            let mut no_wait_sync = None;
            let raw_v = if w.raw_vwap > ZERO {
                w.raw_vwap
            } else {
                w.vwap
            };
            let eff_vwap = if risk_now.exact_tick_recovery {
                w.recovered_vwap.unwrap_or(raw_v)
            } else {
                raw_v
            };
            let outcome = self.try_buy_from_book(
                c,
                &w.fill,
                market,
                book,
                w.total_cash,
                w.total_qty,
                eff_vwap,
                raw_v,
                w.recovered_vwap,
                w.observed_ms,
                time,
                Some(waited_ms),
                w.requote_attempt,
                false,
                w.target_qty_before,
                w.target_qty_at_signal,
                &[],
                None,
                &mut no_wait_sync,
                false,
            )?;
            match outcome {
                BuyAttempt::Done(decision) => {
                    map.remove(&id);
                    dirty_map = true;
                    pin_book_evidence(c, &market.id, book, time)?;
                    if decision.intent.is_some() {
                        // BUG 07: Mark rolling-window points as copied once the wait actually opens a BUY.
                        if let Some(ref wk) = w.win_key {
                            mark_window_copied(c, wk, w.win_end_time)?;
                        }
                        // Opened position on this market: in Independent mode only cancel this
                        // wallet's own remaining waits; in SingleLeader/Quorum cancel all waits on market.
                        let cancel_other_wallets =
                            risk_now.copy_mode != crate::risk::CopyMode::Independent;
                        let other_keys: Vec<String> = map
                            .iter()
                            .filter(|(_, x)| {
                                x.market_id == market.id
                                    && (cancel_other_wallets || x.fill.wallet == w.fill.wallet)
                            })
                            .map(|(k, _)| k.clone())
                            .collect();
                        let mut others = Vec::with_capacity(other_keys.len());
                        for k in other_keys {
                            if let Some(x) = map.remove(&k) {
                                others.push(x);
                            }
                        }
                        self.finalize_cancelled_waits(
                            c,
                            others,
                            "集群去重或反手次数已满",
                            "本市场已通过限价回落开仓，取消其余等待",
                            time,
                            true,
                        )?;
                        let note = if w.requote_attempt > 0 {
                            format!(
                                "零成交重报等待 {waited_ms}ms 后触发下单（经 {} 次盘口更新）",
                                w.ticks + 1
                            )
                        } else {
                            format!(
                                "等待 {waited_ms}ms 后限价回落成交（经 {} 次盘口更新）",
                                w.ticks + 1
                            )
                        };
                        // BUG 32: Keep original `decisions.decided_ms` intact; store `waited_ms` and
                        // `wait_resolved_ms` on `DecisionDiag` so latency breakdown & replay stay causal.
                        c.prepare_cached(
                            "UPDATE decisions SET reason=?, submit_us=?, fill_us=?, intent=? WHERE id=?",
                        )?
                        .execute(params![
                            decision.reason,
                            decision.submit_us,
                            decision.fill_us,
                            decision.intent,
                            w.fill.id
                        ])?;
                        c.prepare_cached("INSERT OR REPLACE INTO decision_notes VALUES(?,?)")?
                            .execute(params![w.fill.id, note])?;
                        if let Some(mut diag) = decision.diag.clone() {
                            diag.waited_ms = Some(waited_ms);
                            diag.wait_resolved_ms = Some(time);
                            db::put(c, &format!("diag:{}", w.fill.id), &diag)?;
                        }
                        if !self.cfg.own.contains(&w.fill.wallet)
                            && !self.cfg.blocked.contains(&w.fill.wallet)
                        {
                            self.emit_decision_alert(c, &w.fill, &decision, time, live, true)?;
                        }
                        results.push(decision);
                    } else {
                        // Hard risk / cooldown / cash failure during wait -> finalize immediately.
                        let note = match &decision.note {
                            Some(n) => format!("等待 {waited_ms}ms 后风控拦截：{n}"),
                            None => format!("等待 {waited_ms}ms 后被拦截：{}", decision.reason),
                        };
                        c.prepare_cached("UPDATE decisions SET reason=? WHERE id=?")?
                            .execute(params![decision.reason, w.fill.id])?;
                        c.prepare_cached("INSERT OR REPLACE INTO decision_notes VALUES(?,?)")?
                            .execute(params![w.fill.id, note])?;
                        if let Some(mut diag) = decision.diag.clone() {
                            diag.waited_ms = Some(waited_ms);
                            diag.wait_resolved_ms = Some(time);
                            db::put(c, &format!("diag:{}", w.fill.id), &diag)?;
                        }
                        let dec = Decision::skip_note(decision.reason, note);
                        if !self.cfg.own.contains(&w.fill.wallet)
                            && !self.cfg.blocked.contains(&w.fill.wallet)
                        {
                            self.emit_decision_alert(c, &w.fill, &dec, time, live, true)?;
                        }
                    }
                }
                BuyAttempt::BookMiss(miss) => {
                    dirty_map = true;
                    if let Some(entry) = map.get_mut(&id) {
                        entry.ticks = entry.ticks.saturating_add(1);
                        if let Some(ask) = miss.best_ask {
                            entry.lowest_ask = Some(match entry.lowest_ask {
                                Some(prev) => prev.min(ask),
                                None => ask,
                            });
                        }
                        if miss.fillable_cash > entry.max_fillable_cash {
                            entry.max_fillable_cash = miss.fillable_cash;
                        }
                        entry.last_cause = miss.cause.to_owned();
                        entry.last_note = miss.note;
                        entry.deadline_ms = entry.deadline_ms.min(live_deadline);
                    }
                }
            }
        }
        if dirty_map {
            save_pending_waits(c, &map)?;
        }
        self.sync_wait_hint(&map);
        Ok(results)
    }

    #[allow(clippy::too_many_arguments)]
    fn try_buy_from_book(
        &self,
        c: &Connection,
        f: &Fill,
        m: &Market,
        book: &Book,
        total_cash: Amount,
        total_qty: Amount,
        vwap: Amount,
        raw_vwap: Amount,
        recovered_vwap: Option<Amount>,
        observed: i64,
        time: i64,
        waited_ms: Option<i64>,
        requote_attempt: u8,
        allow_register_wait: bool,
        target_qty_before: Amount,
        target_qty_now: Amount,
        confirmers: &[String],
        win_key: Option<&str>,
        wait_sync: &mut Option<BTreeMap<String, PendingWait>>,
        in_flight_sync: bool,
    ) -> Result<BuyAttempt> {
        #[cfg(feature = "exchange")]
        let live_exec = self.exchange.is_some();
        #[cfg(not(feature = "exchange"))]
        let live_exec = false;
        // Defense-in-depth P0 Item 11 guard: live mode never auto-resubmits zero-fill orders.
        if live_exec && requote_attempt > 0 {
            return Ok(BuyAttempt::Done(Decision::skip("实盘禁止自动零成交重发")));
        }
        let cfg = &self.cfg;
        let risk = Risk::load(c, cfg)?;
        let rules = crate::risk::wallet_rules(c)?;
        let rule = rules.get(&f.wallet);
        let net_ratio = crate::net_pos::is_net_position_mode(&risk, rule);
        let ratio_info = risk.effective_ratio_info(rule);
        let tick_applied = risk.exact_tick_recovery && recovered_vwap.is_some();
        let eff_ratio = ratio_info.effective_ratio;
        let eff_add_min_interval_ms = risk.effective_add_min_interval_ms_for(rule);
        let base_diag = |code: &str, cn: &str| DecisionDiag {
            cause_code: code.to_owned(),
            cause_cn: cn.to_owned(),
            target_cash: Some(total_cash),
            target_qty: Some(total_qty),
            raw_vwap: Some(raw_vwap),
            recovered_vwap,
            tick_recovery_applied: tick_applied,
            precision_boundary_hit: false,
            ratio: eff_ratio,
            global_ratio: (ratio_info.global_ratio > ZERO).then_some(ratio_info.global_ratio),
            wallet_ratio: ratio_info.wallet_ratio,
            ratio_source: Some(ratio_info.ratio_source.to_owned()),
            target_before: Some(target_qty_before),
            target_after: Some(target_qty_now),
            tick: Some(Amount(m.tick())),
            book_age_ms: Some((time - book.time).max(0)),
            signal_lag_ms: Some((time - f.time).max(0)),
            submitted: false,
            recorded_ms: time,
            ..Default::default()
        };
        let streaks = crate::risk::StreakState::load(c, time)?;
        if let Some(&until) = streaks.wallet_cooldown.get(&f.wallet)
            && until > time
        {
            let cnt = streaks.wallet_losses.get(&f.wallet).copied().unwrap_or(0);
            return Ok(BuyAttempt::Done(
                Decision::skip_note(
                    "钱包连亏冷却中",
                    format!("连亏 {cnt} 期，冷却至 {}", clock(until)),
                )
                .with_diag(base_diag("WALLET_COOLDOWN", "钱包连亏冷却中")),
            ));
        }
        let max_reversals = match rule.and_then(|r| r.allow_reversal) {
            Some(false) => 0,
            Some(true) => cfg.reversals.max(1),
            None => cfg.reversals,
        };
        let add_limit = risk.effective_add_limit(net_ratio.is_some(), rule);
        if time < m.start {
            if !risk.allow_pre_round {
                let left_s = m.start.saturating_sub(time) / 1000;
                return Ok(BuyAttempt::Done(
                    Decision::skip_note(
                        "盘前禁开",
                        format!("当前已关闭盘前开仓（距正式开盘还剩 {left_s} 秒）"),
                    )
                    .with_diag(base_diag("PRE_ROUND_DISABLED", "当前已关闭盘前开仓")),
                ));
            }
            if risk.pre_round_secs > 0
                && m.start.saturating_sub(time) > i64::from(risk.pre_round_secs) * 1000
            {
                let left_s = m.start.saturating_sub(time) / 1000;
                return Ok(BuyAttempt::Done(
                    Decision::skip_note(
                        "盘前未到开仓窗口",
                        format!(
                            "距开盘还剩 {left_s} 秒，仅允许开盘前 {} 秒内开仓",
                            risk.pre_round_secs
                        ),
                    )
                    .with_diag(base_diag("PRE_ROUND_WINDOW", "盘前未到开仓窗口")),
                ));
            }
        }
        let portfolio = Portfolio::load(c, cfg, time)?;
        let own_pos = portfolio.position_for(c, &m.id, &f.wallet)?;
        if risk.copy_mode != crate::risk::CopyMode::Independent {
            let market_positions = portfolio.positions_in_market_with_archived(c, &m.id)?;
            if market_positions.iter().any(|(_, p)| p.leader != f.wallet) {
                return Ok(BuyAttempt::Done(
                    Decision::skip("集群去重或反手次数已满")
                        .with_diag(base_diag("OTHER_WALLET_OCCUPIED", "本市场已有其他钱包持仓")),
                ));
            }
        }
        let mut same_order_partial = false;
        let (pos_seq, is_add) = if let Some((pk, p)) = &own_pos {
            if p.dir == f.dir {
                if p.qty >= MIN_SHARES {
                    // B09: Never allow same-direction BUYs while an unresolved follow-sell `exit_gap`
                    // (or unclosed excess above `ideal_goal`) remains on this open position.
                    let has_exit_gap = db::get::<ExitGap>(c, &format!("exit_gap:{pk}"))?.is_some();
                    let over_ideal_goal =
                        db::get::<Amount>(c, &format!("ideal_goal:{pk}:{}", f.dir))?
                            .is_some_and(|ig| p.qty.saturating_sub(ig) >= MIN_SHARES);
                    if has_exit_gap || over_ideal_goal {
                        return Ok(BuyAttempt::Done(
                            Decision::skip_note(
                                "旧仓退出差额未核对",
                                "存在未结清的跟卖余仓差额，禁止同方向继续加买，请先核对实际持仓"
                                    .to_owned(),
                            )
                            .with_diag(base_diag(
                                "UNRESOLVED_EXIT_GAP",
                                "存在未结清的跟卖余仓差额",
                            )),
                        ));
                    }
                    let is_same_hash = !f.hash.is_empty()
                        && p.buy_order_hashes
                            .iter()
                            .any(|h| h.eq_ignore_ascii_case(&f.hash));
                    if net_ratio.is_some() {
                        // In TargetNetPosition mode, partial fills of the SAME economic target
                        // order hash are tracked incrementally via OrderFillTracker without
                        // burning add-on slots; distinct orders obey unified `AddLimit` (A04).
                        if is_same_hash {
                            same_order_partial = true;
                        } else {
                            match add_limit {
                                crate::risk::AddLimit::Disabled => {
                                    let why = if !risk.net_continuous_add {
                                        "已有同方向持仓，当前已关闭净持仓连续同步加仓"
                                    } else {
                                        "已有同方向持仓，单钱包风控已禁止同向加仓"
                                    };
                                    return Ok(BuyAttempt::Done(
                                        Decision::skip_note(
                                            "集群去重或反手次数已满",
                                            why.to_owned(),
                                        )
                                        .with_diag(base_diag("SAME_DIR_ADDON_DISABLED", why)),
                                    ));
                                }
                                crate::risk::AddLimit::Max(cap) if p.adds >= cap => {
                                    return Ok(BuyAttempt::Done(
                                        Decision::skip_note(
                                            "集群去重或反手次数已满",
                                            format!(
                                                "同方向已加仓 {} / {} 次，达到上限",
                                                p.adds, cap
                                            ),
                                        )
                                        .with_diag(
                                            base_diag(
                                                "SAME_DIR_ADDON_CAP",
                                                "同方向加仓次数已达上限",
                                            ),
                                        ),
                                    ));
                                }
                                crate::risk::AddLimit::Max(_)
                                | crate::risk::AddLimit::Unlimited => {}
                            }
                        }
                        if time < m.start && !risk.pre_round_allow_add {
                            return Ok(BuyAttempt::Done(
                                Decision::skip_note(
                                    "盘前禁开",
                                    "已关闭盘前同向加仓，开盘后再允许加仓".to_owned(),
                                )
                                .with_diag(base_diag("PRE_ROUND_NO_ADD", "盘前禁止同向加仓")),
                            ));
                        }
                        if !same_order_partial
                            && eff_add_min_interval_ms > 0
                            && p.last_buy_ms > 0
                            && time.saturating_sub(p.last_buy_ms)
                                < i64::from(eff_add_min_interval_ms)
                        {
                            let left_ms = i64::from(eff_add_min_interval_ms)
                                - time.saturating_sub(p.last_buy_ms);
                            return Ok(BuyAttempt::Done(
                                Decision::skip_note(
                                    "集群去重或反手次数已满",
                                    format!(
                                        "距上次加仓间隔不足（最小间隔 {}ms，还剩 {}ms）",
                                        eff_add_min_interval_ms, left_ms
                                    ),
                                )
                                .with_diag(base_diag("ADDON_MIN_INTERVAL", "距上次加仓间隔不足")),
                            ));
                        }
                        if risk.add_cutoff_ms > 0
                            && m.end.saturating_sub(time) < i64::from(risk.add_cutoff_ms)
                        {
                            return Ok(BuyAttempt::Done(
                                Decision::skip_note(
                                    "临近收盘",
                                    format!(
                                        "临近收盘禁止同向加仓（距收盘 {} 秒，加仓禁开 {} 秒）",
                                        m.end.saturating_sub(time) / 1000,
                                        risk.add_cutoff_ms / 1000
                                    ),
                                )
                                .with_diag(base_diag("ADDON_CUTOFF", "临近收盘禁止同向加仓")),
                            ));
                        }
                        (p.seq, true)
                    } else {
                        let non_net_cap = match add_limit {
                            crate::risk::AddLimit::Disabled => {
                                return Ok(BuyAttempt::Done(
                                    Decision::skip_note(
                                        "集群去重或反手次数已满",
                                        "已有同方向持仓，未开启同地址连续加仓".to_owned(),
                                    )
                                    .with_diag(base_diag(
                                        "SAME_DIR_ADDON_DISABLED",
                                        "已有同方向持仓，未开启同地址连续加仓",
                                    )),
                                ));
                            }
                            crate::risk::AddLimit::Max(cap) => cap,
                            crate::risk::AddLimit::Unlimited => u32::MAX,
                        };
                        if time < m.start && !risk.pre_round_allow_add {
                            return Ok(BuyAttempt::Done(
                                Decision::skip_note(
                                    "盘前禁开",
                                    "已关闭盘前同向加仓，开盘后再允许加仓".to_owned(),
                                )
                                .with_diag(base_diag("PRE_ROUND_NO_ADD", "盘前禁止同向加仓")),
                            ));
                        }
                        // P0 Item 19: Same target order split across multiple maker fills shares `f.hash`;
                        // never count or fire a duplicate add-on for the same target order hash!
                        if is_same_hash {
                            return Ok(BuyAttempt::Done(
                                Decision::skip_note(
                                    "集群去重或反手次数已满",
                                    "同笔目标订单拆单去重（该目标订单已跟买过，不重复加仓）"
                                        .to_owned(),
                                )
                                .with_diag(base_diag(
                                    "SPLIT_ORDER_HASH_DEDUP",
                                    "同笔目标订单拆单去重",
                                )),
                            ));
                        }
                        if p.adds >= non_net_cap {
                            return Ok(BuyAttempt::Done(
                                Decision::skip_note(
                                    "集群去重或反手次数已满",
                                    format!(
                                        "同方向已加仓 {} / {} 次，达到上限",
                                        p.adds, non_net_cap
                                    ),
                                )
                                .with_diag(base_diag(
                                    "SAME_DIR_ADDON_CAP",
                                    "同方向加仓次数已达上限",
                                )),
                            ));
                        }
                        if eff_add_min_interval_ms > 0
                            && p.last_buy_ms > 0
                            && time.saturating_sub(p.last_buy_ms)
                                < i64::from(eff_add_min_interval_ms)
                        {
                            let left_ms = i64::from(eff_add_min_interval_ms)
                                - time.saturating_sub(p.last_buy_ms);
                            return Ok(BuyAttempt::Done(
                                Decision::skip_note(
                                    "集群去重或反手次数已满",
                                    format!(
                                        "距上次加仓间隔不足（最小间隔 {}ms，还剩 {}ms）",
                                        eff_add_min_interval_ms, left_ms
                                    ),
                                )
                                .with_diag(base_diag("ADDON_MIN_INTERVAL", "距上次加仓间隔不足")),
                            ));
                        }
                        if risk.add_cutoff_ms > 0
                            && m.end.saturating_sub(time) < i64::from(risk.add_cutoff_ms)
                        {
                            return Ok(BuyAttempt::Done(
                                Decision::skip_note(
                                    "临近收盘",
                                    format!(
                                        "临近收盘禁止同向加仓（距收盘 {} 秒，加仓禁开 {} 秒）",
                                        m.end.saturating_sub(time) / 1000,
                                        risk.add_cutoff_ms / 1000
                                    ),
                                )
                                .with_diag(base_diag("ADDON_CUTOFF", "临近收盘禁止同向加仓")),
                            ));
                        }
                        (p.seq, true)
                    }
                } else if net_ratio.is_some()
                    && p.sold
                    && p.opens <= max_reversals
                    && risk.net_continuous_add
                {
                    // Target exited the previous round and started a new same-direction round
                    // within `max_reversals` and `max_market` caps.
                    (p.seq, false)
                } else {
                    return Ok(BuyAttempt::Done(
                        Decision::skip("集群去重或反手次数已满").with_diag(base_diag(
                            "REVERSAL_CAP_REACHED",
                            "本市场同方向旧仓已平，不再重复开仓",
                        )),
                    ));
                }
            } else {
                if p.opens > max_reversals {
                    return Ok(BuyAttempt::Done(
                        Decision::skip("集群去重或反手次数已满")
                            .with_diag(base_diag("REVERSAL_CAP_REACHED", "本市场反手次数已满")),
                    ));
                }
                if !p.sold || p.qty >= MIN_SHARES {
                    return Ok(BuyAttempt::Done(
                        Decision::skip("旧仓未确认平仓")
                            .with_diag(base_diag("PRIOR_POS_OPEN", "旧仓未确认平仓")),
                    ));
                }
                (p.seq, false)
            }
        } else {
            (0, false)
        };
        let wallet_max_price = risk.effective_max_price_for(cfg, rule);
        let eff_chase = risk.effective_chase_for_rule(cfg, vwap, rule)?;
        let chase_limit = vwap.plus(eff_chase)?;
        let unclamped_limit = if in_flight_sync {
            wallet_max_price
        } else {
            wallet_max_price.min(chase_limit)
        };
        // BUG 19 P0 guard: when `add_no_raise_avg_cost` is enabled, clamp `limit` BEFORE quoting
        // and FOK signing so even worst-case live slippage up to signed `limit` cannot raise
        // fee-inclusive average cost above the open position's current average cost.
        let mut limit = unclamped_limit;
        let mut avg_cost_clamped = false;
        let mut clamped_cur_avg: Option<Amount> = None;
        if is_add
            && risk.add_no_raise_avg_cost
            && let Some((_, p)) = &own_pos
            && p.qty > ZERO
        {
            let cur_avg = p.basis.ratio(ONE, p.qty)?;
            clamped_cur_avg = Some(cur_avg);
            let max_add_tick = max_fee_inclusive_add_tick(m, unclamped_limit, p.basis, p.qty)?;
            if max_add_tick == ZERO {
                return Ok(BuyAttempt::Done(
                    Decision::skip_note(
                        "集群去重或反手次数已满",
                        format!(
                            "当前持仓均价 {}，任何可成交档位含费均会抬高成本，触发不拉高均价保护",
                            price(cur_avg)
                        ),
                    )
                    .with_diag(base_diag(
                        "ADDON_COST_GUARD",
                        "含费加仓均价高于当前持仓成本",
                    )),
                ));
            }
            if max_add_tick < limit {
                limit = max_add_tick;
                avg_cost_clamped = true;
            }
        }

        let (pending_total, _, pending_by_wallet) = orders::pending_buy_exposure_all(c)?;
        let free_cash = portfolio.cash.saturating_sub(pending_total);
        // TargetNetPosition state & exact net-share delta planning.
        struct NetPlanCtx {
            state: crate::net_pos::NetTrackState,
            desired: Amount,
            normal_inc: Amount,
            planned_net_delta: Amount,
            catchup_shares: Amount,
            clears_small_accum: bool,
            our_before: Amount,
            limit_reason: Option<String>,
            synced_in_flight_ids: Vec<String>,
            sync_signal_ms: Option<i64>,
        }
        let mut net_ctx: Option<NetPlanCtx> = None;
        let mut non_net_limit_reason: Option<String> = None;
        let eff_max_balance_pct = risk.effective_max_balance_pct_for(rule);
        let eff_add_max_order = risk.effective_add_max_order_for(rule);
        let (planned_budget, share_cap, sizing_label) = if let Some(ratio) = net_ratio {
            let our_qty = own_pos
                .as_ref()
                .filter(|(_, p)| p.dir == f.dir)
                .map_or(ZERO, |(_, p)| p.qty);
            let st_opt = crate::net_pos::NetTrackState::load(c, &m.id, &f.wallet, f.dir)?;
            // Pre-existing position isolation (`waiting_new_round`): when newly following,
            // switching mode, or re-enabling while target already held `T > 0` and our `H == 0`,
            // wait for target to go flat (`T == 0`) or explicit confirmed manual takeover.
            if let Some(mut existing) = st_opt.clone()
                && existing.waiting_new_round
            {
                existing.last_target_qty = target_qty_now;
                existing.last_our_qty = our_qty;
                existing.last_ratio = ratio;
                existing.last_desired_qty =
                    crate::net_pos::desired_net_shares(target_qty_now, ratio)?;
                existing.deviation_bps =
                    crate::net_pos::compute_deviation_bps(our_qty, existing.last_desired_qty);
                existing.last_updated_ms = time;
                existing.save(c)?;
                return Ok(BuyAttempt::Done(
                    Decision::skip_note(
                        "等待目标新轮开仓",
                        format!(
                            "目标在开启跟踪前已有旧持仓（现持 {} 份），默认等待其清仓后从新轮开始，或在控制台确认手动接管",
                            short(target_qty_now)
                        ),
                    )
                    .with_diag(base_diag("WAITING_NEW_ROUND", "等待目标清仓开启新轮")),
                ));
            }
            if st_opt.is_none() && our_qty < MIN_SHARES && target_qty_before >= m.leftover() {
                let mut st = crate::net_pos::NetTrackState::new(&m.id, &f.wallet, f.dir, time);
                st.waiting_new_round = true;
                st.baseline_target_qty = target_qty_before;
                st.baseline_captured_ms = time;
                st.baseline_reason = "发现目标已有旧持仓，默认等待其清仓后从新轮开始".to_owned();
                st.last_target_qty = target_qty_now;
                st.last_our_qty = ZERO;
                st.last_ratio = ratio;
                st.last_desired_qty = crate::net_pos::desired_net_shares(target_qty_now, ratio)?;
                st.deviation_bps = crate::net_pos::compute_deviation_bps(ZERO, st.last_desired_qty);
                st.last_action = "等待新轮（已有旧仓）".to_owned();
                st.save(c)?;
                return Ok(BuyAttempt::Done(
                    Decision::skip_note(
                        "等待目标新轮开仓",
                        format!(
                            "目标此前已有旧持仓 {} 份（现持 {} 份），默认等待其清仓后从新轮开始，或在控制台确认手动接管",
                            short(target_qty_before),
                            short(target_qty_now)
                        ),
                    )
                    .with_diag(base_diag("WAITING_NEW_ROUND", "等待目标清仓开启新轮")),
                ));
            }
            let mut st = st_opt.unwrap_or_else(|| {
                crate::net_pos::NetTrackState::new(&m.id, &f.wallet, f.dir, time)
            });
            if st.small_accum.round_id != st.round_id {
                st.small_accum.clear();
            }
            // Record incremental order fill via `OrderFillTracker` on fresh signal only.
            let target_delta = target_qty_now.saturating_sub(target_qty_before);
            let tracked_copy_inc = if in_flight_sync {
                ZERO
            } else if waited_ms.is_none() && requote_attempt == 0 && !f.hash.is_empty() {
                let (_, delta_copy, _) = crate::net_pos::record_order_fill(
                    c,
                    &m.id,
                    &f.wallet,
                    f.dir,
                    &f.hash,
                    target_delta,
                    ratio,
                )?;
                delta_copy
            } else {
                target_delta.cost(ratio)?
            };
            let eff_target = st.effective_target_qty(target_qty_now);
            let (desired_d, total_shortfall) =
                crate::net_pos::buy_delta_shares(eff_target, ratio, our_qty)?;
            st.last_target_qty = target_qty_now;
            st.last_our_qty = our_qty;
            st.last_desired_qty = desired_d;
            st.last_ratio = ratio;
            st.deviation_bps = crate::net_pos::compute_deviation_bps(our_qty, desired_d);
            st.last_updated_ms = time;
            if total_shortfall < MIN_SHARES {
                st.price_improved_overbuy = our_qty > desired_d && desired_d > ZERO;
                st.last_action = "已达目标净持仓比例，无需补买".to_owned();
                if !in_flight_sync {
                    st.save(c)?;
                }
                return Ok(BuyAttempt::Done(
                    Decision::skip_note(
                        "已达目标净持仓比例",
                        format!(
                            "当前我方策略净持仓 {} 份 ≥ 理想目标 {} 份（目标 {} 份 × {}），无需加买（也不会自动卖出）",
                            short(our_qty),
                            short(desired_d),
                            short(eff_target),
                            crate::risk::format_pct(ratio)
                        ),
                    )
                    .with_diag(base_diag("NET_TARGET_REACHED", "已达目标净持仓比例")),
                ));
            }
            let catchup_on = crate::net_pos::effective_catchup(&risk, rule);
            let allow_in_flight_catchup = risk.net_continuous_add
                && risk.auto_sync_in_flight
                && rule.and_then(|r| r.catchup_enabled) != Some(false);
            let small_accum_on = crate::net_pos::effective_small_accum(&risk, rule);
            let catchup_age_ms = crate::net_pos::effective_catchup_age_ms(&risk);
            st.prune_gaps(time, catchup_age_ms);
            let is_full_sync_takeover =
                st.taken_over && st.takeover_mode.as_deref() == Some("full_sync");
            let normal_inc = if in_flight_sync {
                ZERO
            } else if is_full_sync_takeover
                || (our_qty < MIN_SHARES
                    && st.pending_gaps.is_empty()
                    && st.small_accum.is_empty()
                    && target_qty_before == ZERO)
            {
                total_shortfall
            } else {
                tracked_copy_inc.min(total_shortfall)
            };
            // Compute per-order USDT cap (single order, balance pct, add cap, pre-round cap)
            // before small_accum merge so historical min_limit trials respect exact cash caps (A08).
            let eff_max_order = rule
                .and_then(|r| r.max_order)
                .map_or(risk.max_order, |cap| cap.min(risk.max_order));
            let mut max_cash_cap = eff_max_order;
            let mut cap_reason = format!("受单笔金额上限 {} U 约束", short(eff_max_order));
            if eff_max_balance_pct > ZERO {
                let bal_cap = free_cash.cost(eff_max_balance_pct)?;
                if bal_cap < max_cash_cap {
                    max_cash_cap = bal_cap;
                    cap_reason = format!(
                        "受单笔余额占比上限 {} 约束（{} U）",
                        crate::risk::format_pct(eff_max_balance_pct),
                        short(bal_cap)
                    );
                }
            }
            if is_add && eff_add_max_order > ZERO && eff_add_max_order < max_cash_cap {
                max_cash_cap = eff_add_max_order;
                cap_reason = format!("受单次加仓上限 {} U 约束", short(eff_add_max_order));
            }
            if time < m.start
                && risk.pre_round_max_order > ZERO
                && risk.pre_round_max_order < max_cash_cap
            {
                max_cash_cap = risk.pre_round_max_order;
                cap_reason = format!("受盘前单笔上限 {} U 约束", short(risk.pre_round_max_order));
            }
            let best_ask_now = book
                .levels(f.dir, Side::Buy)
                .ok()
                .and_then(|lv| lv.first().map(|r| r.0));
            // A08: Strictly require a visible ask inside the older lot's historical `min_limit`
            // (unless `catchup_use_current_limit` is explicitly enabled), and clamp `limit` down
            // to `min_limit` when merging so older small lots never exceed their price ceiling.
            let mut small_used = ZERO;
            if !in_flight_sync && small_accum_on && !st.small_accum.is_empty() {
                let small_cap =
                    if !risk.catchup_use_current_limit && st.small_accum.min_limit > ZERO {
                        limit.min(st.small_accum.min_limit)
                    } else {
                        limit
                    };
                if best_ask_now.is_some_and(|ask| ask <= small_cap) {
                    let cand_small = st
                        .small_accum
                        .pending_shares
                        .min(total_shortfall.saturating_sub(normal_inc));
                    if cand_small > ZERO {
                        if small_cap < limit {
                            let normal_only = crate::net_pos::gross_shares_for_net_buy(
                                m,
                                book,
                                f.dir,
                                normal_inc,
                                max_cash_cap,
                                limit,
                            )?;
                            let merged_trial = crate::net_pos::gross_shares_for_net_buy(
                                m,
                                book,
                                f.dir,
                                normal_inc.plus(cand_small)?.min(total_shortfall),
                                max_cash_cap,
                                small_cap,
                            )?;
                            if merged_trial.est_net > normal_only.est_net {
                                small_used = cand_small;
                                limit = small_cap;
                            }
                        } else {
                            small_used = cand_small;
                        }
                    }
                }
            }
            let base_net_delta = normal_inc.plus(small_used)?.min(total_shortfall);
            // Select eligible catch-up shares when `catchup_on` OR for fresh in-flight confirmation
            // blocks (`is_in_flight_gap_reason`) when `auto_sync_in_flight` & `net_continuous_add` are
            // enabled, measuring exact multi-level cash+fee spend against `catchup_max_order`.
            let plan_spend = |p: &crate::net_pos::NetBookPlan| -> Result<Amount> {
                if m.protocol == crate::protocol::Protocol::Predict {
                    p.cash_needed.plus(p.est_fee_usdt)
                } else {
                    Ok(p.cash_needed)
                }
            };
            let base_plan = crate::net_pos::gross_shares_for_net_buy(
                m,
                book,
                f.dir,
                base_net_delta,
                max_cash_cap,
                limit,
            )?;
            let base_spend = plan_spend(&base_plan)?;
            let total_budget_with_cu = if risk.catchup_max_order > ZERO {
                max_cash_cap.min(base_spend.plus(risk.catchup_max_order)?)
            } else {
                max_cash_cap
            };
            let mut catchup_shares = ZERO;
            let mut catchup_limit_cap: Option<Amount> = None;
            let mut synced_in_flight_ids: Vec<String> = Vec::new();
            let mut sync_signal_ms: Option<i64> = None;
            if (catchup_on || allow_in_flight_catchup)
                && !st.pending_gaps.is_empty()
                && !base_plan.hit_cash_cap
                && base_spend < total_budget_with_cu
            {
                let mut headroom = total_shortfall.saturating_sub(base_net_delta);
                let mut prev_est_net = base_plan.est_net;
                for lot in &st.pending_gaps {
                    if headroom == ZERO {
                        break;
                    }
                    let is_in_flight = crate::net_pos::is_in_flight_gap_reason(&lot.reason);
                    if in_flight_sync {
                        if !is_in_flight || st.is_in_flight_drained(&lot.source_fill_id) {
                            continue;
                        }
                    } else if !catchup_on && !is_in_flight {
                        continue;
                    }
                    let lot_max_age = if catchup_on {
                        catchup_age_ms
                    } else {
                        crate::net_pos::IN_FLIGHT_GAP_MAX_AGE_MS
                    };
                    if lot.round_id != st.round_id
                        || time.saturating_sub(lot.created_ms) > i64::from(lot_max_age)
                    {
                        continue;
                    }
                    // Historical price ceiling guard: by default NEVER catch up a missed lot above
                    // its original `lot.max_price`. When `catchup_use_current_limit` is enabled,
                    // allow using the current wave's chase ceiling (still strictly capped by
                    // `wallet_max_price`, `eff_chase` / `max_chase_pct`, and `add_no_raise_avg_cost`).
                    let lot_cap = if risk.catchup_use_current_limit {
                        if in_flight_sync {
                            let ref_cap = if st.last_in_flight_vwap > ZERO {
                                wallet_max_price.min(st.last_in_flight_vwap.plus(eff_chase)?)
                            } else {
                                lot.max_price
                            };
                            limit.min(ref_cap)
                        } else {
                            limit
                        }
                    } else {
                        lot.max_price
                    };
                    if best_ask_now.is_some_and(|ask| ask > lot_cap) {
                        continue;
                    }
                    let want_take = lot.remaining_shares.min(headroom);
                    if want_take < MIN_SHARES {
                        continue;
                    }
                    let next_cap = catchup_limit_cap
                        .map_or(lot_cap, |prev| prev.min(lot_cap))
                        .min(limit);
                    let trial_net = base_net_delta.plus(catchup_shares)?.plus(want_take)?;
                    let trial_plan = crate::net_pos::gross_shares_for_net_buy(
                        m,
                        book,
                        f.dir,
                        trial_net,
                        total_budget_with_cu,
                        next_cap,
                    )?;
                    // Only include this lot (and tighten `limit` to `next_cap`) when it strictly
                    // adds fillable catch-up shares without losing normal shares inside `next_cap`
                    // and without exceeding `total_budget_with_cu` across all book levels.
                    if next_cap < limit && trial_plan.est_net <= base_plan.est_net {
                        continue;
                    }
                    let added_net = trial_plan
                        .est_net
                        .saturating_sub(prev_est_net)
                        .min(want_take);
                    if added_net < MIN_SHARES {
                        if trial_plan.hit_cash_cap {
                            break;
                        }
                        continue;
                    }
                    catchup_shares = catchup_shares.plus(added_net)?;
                    catchup_limit_cap = Some(next_cap);
                    prev_est_net = trial_plan.est_net;
                    headroom = headroom.saturating_sub(added_net);
                    if in_flight_sync {
                        synced_in_flight_ids.push(lot.source_fill_id.clone());
                        sync_signal_ms = Some(
                            sync_signal_ms.map_or(lot.created_ms, |prev| prev.max(lot.created_ms)),
                        );
                    }
                    if trial_plan.hit_cash_cap {
                        break;
                    }
                }
            }
            if in_flight_sync && catchup_shares < MIN_SHARES {
                return Ok(BuyAttempt::Done(Decision::skip("无在途漏单可补")));
            }
            let eff_net_cash_cap = if catchup_shares > ZERO {
                if let Some(cu_cap) = catchup_limit_cap
                    && cu_cap < limit
                {
                    limit = cu_cap;
                }
                total_budget_with_cu
            } else {
                max_cash_cap
            };
            let planned_net_delta = base_net_delta.plus(catchup_shares)?.min(total_shortfall);
            let book_plan = crate::net_pos::gross_shares_for_net_buy(
                m,
                book,
                f.dir,
                planned_net_delta,
                eff_net_cash_cap,
                limit,
            )?;
            // Sub-minimum order protection: NEVER bump a sub-min proportional order up to `min_value`!
            let is_sub_min_by_size = book_plan.reached
                && (book_plan.cash_needed < m.min_value || book_plan.gross_cap < m.min_qty);
            let is_sub_min_zero_take = book_plan.gross_cap == ZERO
                && !book_plan.hit_cash_cap
                && best_ask_now.is_some_and(|ask| ask <= limit)
                && (planned_net_delta < m.min_qty
                    || planned_net_delta.ceil_ratio(best_ask_now.unwrap_or(limit), ONE)?
                        < m.min_value);
            if is_sub_min_by_size || is_sub_min_zero_take {
                if in_flight_sync {
                    return Ok(BuyAttempt::Done(Decision::skip("在途漏单低于起订额")));
                }
                let est_u = if book_plan.cash_needed > ZERO {
                    book_plan.cash_needed
                } else {
                    planned_net_delta.cost(vwap)?
                };
                if small_accum_on {
                    if requote_attempt == 0 && normal_inc > ZERO {
                        st.small_accum.pending_shares =
                            st.small_accum.pending_shares.plus(normal_inc)?;
                        st.small_accum.pending_cash_est = st
                            .small_accum
                            .pending_cash_est
                            .plus(normal_inc.cost(vwap)?)?;
                        st.small_accum.fill_count = st.small_accum.fill_count.saturating_add(1);
                        if st.small_accum.first_ms == 0 {
                            st.small_accum.first_ms = f.time;
                        }
                        st.small_accum.last_ms = f.time;
                        st.small_accum.round_id = st.round_id;
                        st.small_accum.min_limit = if st.small_accum.min_limit == ZERO {
                            limit
                        } else {
                            st.small_accum.min_limit.min(limit)
                        };
                        if st.small_accum.fill_ids.len() < 16 {
                            st.small_accum.fill_ids.push(f.id.clone());
                        }
                    }
                    st.last_action = "小额暂存待合并".to_owned();
                    st.save(c)?;
                    return Ok(BuyAttempt::Done(
                        Decision::skip_note(
                            "小额暂存待合并",
                            format!(
                                "按净持仓比例需买 {} 份（约 {} U），低于起订额 {} U，已暂存等待后续同向小额成交合并（累计 {} 份，绝不强行凑单）",
                                short(planned_net_delta),
                                short(est_u),
                                short(m.min_value),
                                short(st.small_accum.pending_shares),
                            ),
                        )
                        .with_diag(base_diag("SMALL_FILL_ACCUMULATED", "小额暂存待合并")),
                    ));
                } else {
                    if requote_attempt == 0 && normal_inc >= MIN_SHARES {
                        st.push_gap(crate::net_pos::GapLot {
                            source_fill_id: f.id.clone(),
                            created_ms: f.time,
                            max_price: limit,
                            remaining_shares: normal_inc,
                            round_id: st.round_id,
                            reason: "低于起订额（不强行凑单）".to_owned(),
                            target_qty_at_miss: target_qty_now,
                        });
                    }
                    st.last_action = "低于起订额跳过（不强行凑单）".to_owned();
                    st.save(c)?;
                    return Ok(BuyAttempt::Done(
                        Decision::skip_note(
                            "深度、限价或起订量",
                            format!(
                                "按净持仓比例需买 {} 份（约 {} U），低于起订额 {} U，不强行凑单",
                                short(planned_net_delta),
                                short(est_u),
                                short(m.min_value),
                            ),
                        )
                        .with_diag(base_diag("BELOW_MIN_VALUE", "预算低于起订额")),
                    ));
                }
            }
            let eff_share_cap = if book_plan.reached || book_plan.hit_cash_cap {
                Some(book_plan.gross_cap)
            } else if book_plan.gross_cap > ZERO && book_plan.est_net > ZERO {
                // Depth ran out before hitting `planned_net_delta` or `max_cash_cap`:
                // pass full required gross shares so `quote_capped` marks `q.full = false`
                // (enforcing `dynamic_shrink` / `limit_wait_ms` faithfully).
                Some(planned_net_delta.ceil_ratio(book_plan.gross_cap, book_plan.est_net)?)
            } else {
                Some(planned_net_delta)
            };
            let net_limit_reason = if book_plan.hit_cash_cap {
                Some(cap_reason)
            } else if !book_plan.reached {
                Some("受限价内盘口深度不足约束".to_owned())
            } else {
                None
            };
            let pct = crate::risk::format_pct(ratio);
            let src_tag = if ratio_info.ratio_source == "independent" {
                "单钱包"
            } else {
                ""
            };
            let label = if in_flight_sync {
                format!(
                    "{src_tag}按目标实时净持仓 {pct}（在途确认后自动补齐 {} 份）",
                    short(catchup_shares)
                )
            } else if catchup_shares > ZERO {
                format!(
                    "{src_tag}按目标实时净持仓 {pct}（含补齐 {} 份）",
                    short(catchup_shares)
                )
            } else if small_used > ZERO {
                format!(
                    "{src_tag}按目标实时净持仓 {pct}（合并小额 {} 份）",
                    short(small_used)
                )
            } else {
                format!("{src_tag}按目标实时净持仓 {pct}")
            };
            if !in_flight_sync {
                st.save(c)?;
            }
            net_ctx = Some(NetPlanCtx {
                state: st,
                desired: desired_d,
                normal_inc,
                planned_net_delta,
                catchup_shares,
                clears_small_accum: small_used > ZERO,
                our_before: our_qty,
                limit_reason: net_limit_reason,
                synced_in_flight_ids,
                sync_signal_ms,
            });
            (eff_net_cash_cap, eff_share_cap, label)
        } else {
            let (mut b, sc, lbl) =
                risk.budget_for_wallet(total_cash, total_qty, limit, free_cash, rule)?;
            if is_add && eff_add_max_order > ZERO && eff_add_max_order < b {
                b = eff_add_max_order;
                non_net_limit_reason = Some(format!(
                    "受单次加仓上限 {} U 约束",
                    short(eff_add_max_order)
                ));
            }
            if time < m.start && risk.pre_round_max_order > ZERO && risk.pre_round_max_order < b {
                b = risk.pre_round_max_order;
                non_net_limit_reason = Some(format!(
                    "受盘前单笔上限 {} U 约束",
                    short(risk.pre_round_max_order)
                ));
            }
            (b, sc, lbl)
        };
        let record_net_miss_gap =
            |c: &Connection, ctx: &mut Option<NetPlanCtx>, why: &str| -> Result<()> {
                if requote_attempt == 0
                    && let Some(nc) = ctx.as_mut()
                {
                    if nc.state.takeover_mode.as_deref() == Some("full_sync") {
                        nc.state.takeover_mode = Some("full_sync_done".to_owned());
                    }
                    if nc.normal_inc >= MIN_SHARES {
                        nc.state.push_gap(crate::net_pos::GapLot {
                            source_fill_id: f.id.clone(),
                            created_ms: f.time,
                            max_price: limit,
                            remaining_shares: nc.normal_inc,
                            round_id: nc.state.round_id,
                            reason: why.to_owned(),
                            target_qty_at_miss: target_qty_now,
                        });
                    }
                    nc.state.last_action = format!("未买上：{why}（已记入待补齐）");
                    nc.state.last_updated_ms = time;
                    nc.state.save(c)?;
                }
                Ok(())
            };

        let diag_our_before = net_ctx.as_ref().map_or_else(
            || {
                own_pos
                    .as_ref()
                    .filter(|(_, p)| p.dir == f.dir)
                    .map_or(ZERO, |(_, p)| p.qty)
            },
            |nc| nc.our_before,
        );
        let diag_desired = net_ctx.as_ref().map(|nc| nc.desired);
        let diag_planned_delta = net_ctx.as_ref().map(|nc| nc.planned_net_delta);
        let diag_catchup = net_ctx
            .as_ref()
            .and_then(|nc| (nc.catchup_shares > ZERO).then_some(nc.catchup_shares));
        let diag_limit_reason = net_ctx
            .as_ref()
            .and_then(|nc| nc.limit_reason.clone())
            .or(non_net_limit_reason);

        let risk_diag = |code: &str, cn: &str| {
            let mut d = base_diag(code, cn);
            d.planned_budget = Some(planned_budget);
            d.max_price = Some(wallet_max_price);
            d.chase = Some(eff_chase);
            d.strict_limit = Some(limit);
            d.our_before = Some(diag_our_before);
            d.desired_qty = diag_desired;
            d.planned_delta = diag_planned_delta;
            d.catchup_shares = diag_catchup;
            d.limit_reason = diag_limit_reason.clone();
            if m.tick() > 0 {
                d.max_exec_tick = Some(Amount((limit.0 / m.tick()) * m.tick()));
            }
            d
        };

        let today_day = beijing_day(time);
        let wallet_daily_cap = rule
            .and_then(|r| r.daily_loss)
            .map(|cap| -> Result<_> {
                let today_loss = streaks
                    .wallet_daily_loss
                    .get(&f.wallet)
                    .copied()
                    .unwrap_or(ZERO);
                let pending_w = pending_by_wallet.get(&f.wallet).copied().unwrap_or(ZERO);
                let wallet_open_risk = portfolio
                    .positions
                    .iter()
                    .filter(|(_, p)| p.qty >= MIN_SHARES && p.leader == f.wallet)
                    .try_fold(ZERO, |acc, (pk, p)| {
                        acc.plus(orders::wallet_open_risk_for_day(c, pk, p, today_day)?)
                    })?
                    .plus(pending_w)?;
                Ok((cap, today_loss, wallet_open_risk))
            })
            .transpose()?;
        let wallet_market_cap = rule.and_then(|r| r.max_market);
        let wallet_market_used = if wallet_market_cap.is_some() {
            let spent = own_pos.as_ref().map_or(ZERO, |(_, p)| p.spent);
            let pending_mw = orders::pending_buy_exposure_for_market_wallet(c, &m.id, &f.wallet)?;
            spent.plus(pending_mw)?
        } else {
            ZERO
        };
        let wallet_open_cost_cap = rule
            .and_then(|r| r.max_open_cost)
            .map(|cap| -> Result<_> {
                let pending_w = pending_by_wallet.get(&f.wallet).copied().unwrap_or(ZERO);
                let open_basis = portfolio
                    .positions
                    .values()
                    .filter(|p| p.qty >= MIN_SHARES && p.leader == f.wallet)
                    .try_fold(ZERO, |acc, p| acc.plus(p.basis))?
                    .plus(pending_w)?;
                Ok((cap, open_basis))
            })
            .transpose()?;

        // Pre-book risk checks (P1-2): ensure risk/balance rejections never enter limit-wait or
        // get mislabeled as orderbook misses. In TargetShares/TargetNetPosition mode, check against
        // the minimum executable order size (`min(m.min_value, planned_budget)`) before quoting so
        // cheaper asks are never falsely rejected against a higher `vwap` estimate, while already-
        // exhausted wallet/market/daily caps are still blocked immediately; exact `q.cash + extra_fee`
        // is strictly enforced right after quoting below.
        let pre_budget = if share_cap.is_some() {
            m.min_value.min(planned_budget)
        } else {
            planned_budget
        };
        if let Some(cap) = wallet_market_cap
            && wallet_market_used.plus(pre_budget)? > cap
        {
            record_net_miss_gap(c, &mut net_ctx, "单钱包单场累计已满")?;
            return Ok(BuyAttempt::Done(
                Decision::skip_note(
                    "单钱包单场累计已满",
                    format!(
                        "该钱包本市场已投入 {} U + 本单 {} U 超过独立上限 {} U",
                        short(wallet_market_used),
                        short(pre_budget),
                        short(cap)
                    ),
                )
                .with_diag(risk_diag("WALLET_MARKET_CAP", "单钱包单场累计已满")),
            ));
        }
        if let Some((cap, open_basis)) = wallet_open_cost_cap
            && open_basis.plus(pre_budget)? > cap
        {
            record_net_miss_gap(c, &mut net_ctx, "单钱包最大持仓成本已满")?;
            return Ok(BuyAttempt::Done(
                Decision::skip_note(
                    "单钱包最大持仓成本已满",
                    format!(
                        "该钱包当前持仓成本 {} U + 本单 {} U 超过独立持仓成本上限 {} U",
                        short(open_basis),
                        short(pre_budget),
                        short(cap)
                    ),
                )
                .with_diag(risk_diag("WALLET_MAX_OPEN_COST", "单钱包最大持仓成本已满")),
            ));
        }
        if let Some((cap, today_loss, wallet_open_risk)) = wallet_daily_cap
            && today_loss.plus(wallet_open_risk)?.plus(pre_budget)? > cap
        {
            record_net_miss_gap(c, &mut net_ctx, "单钱包日亏损已满")?;
            let detail = format_wallet_daily_cap_detail(
                today_loss,
                wallet_open_risk,
                pre_budget,
                cap,
                false,
            );
            return Ok(BuyAttempt::Done(
                Decision::skip_note("单钱包日亏损已满", detail)
                    .with_diag(risk_diag("WALLET_DAILY_CAP", "单钱包日亏损已满")),
            ));
        }
        if let Some((reason, detail)) = portfolio.check_open_in(c, &risk, &m.id, pre_budget)? {
            record_net_miss_gap(c, &mut net_ctx, reason)?;
            return Ok(BuyAttempt::Done(
                Decision::skip_note(reason, detail)
                    .with_diag(risk_diag(risk_reason_code(reason), reason)),
            ));
        }

        let mut q =
            orders::quote_capped(m, book, f.dir, Side::Buy, planned_budget, limit, share_cap)?;
        let fee_exceeds = m.protocol != crate::protocol::Protocol::Predict
            && q.qty > ZERO
            && q.fee_in_received_asset >= q.qty;
        let mut shrunk = false;
        let mut accepted = q.full && q.qty >= m.min_qty && q.cash >= m.min_value && !fee_exceeds;
        if !accepted
            && risk.dynamic_shrink
            && q.qty >= m.min_qty
            && q.cash >= m.min_value
            && !fee_exceeds
            && planned_budget > ZERO
        {
            // BUG 17: verify coverage floor AFTER 5-significant-digit share quantization matching
            // `signing::size_step`, so quantized live orders never slip below `min_fill_ratio` or `min_value`.
            let min_ratio = risk.effective_min_fill_ratio();
            let q_sig = orders::quantize_5sig(q.qty);
            let q_quant = if q_sig > ZERO && q_sig < q.qty {
                orders::quote_capped(
                    m,
                    book,
                    f.dir,
                    Side::Buy,
                    planned_budget,
                    limit,
                    Some(q_sig),
                )?
            } else {
                q.clone()
            };
            let quant_fee_exceeds = m.protocol != crate::protocol::Protocol::Predict
                && q_quant.qty > ZERO
                && q_quant.fee_in_received_asset >= q_quant.qty;
            let ratio_ok = q_quant.qty >= m.min_qty
                && q_quant.cash >= m.min_value
                && !quant_fee_exceeds
                && match share_cap {
                    Some(cap) if cap > ZERO => {
                        q_quant.qty >= cap.cost(min_ratio)?
                            || q_quant.cash >= planned_budget.cost(min_ratio)?
                    }
                    _ => q_quant.cash >= planned_budget.cost(min_ratio)?,
                };
            if ratio_ok {
                q = q_quant;
                q.full = true;
                shrunk = true;
                accepted = true;
            }
        }
        if !accepted {
            if avg_cost_clamped && let Some(cur_avg) = clamped_cur_avg {
                let best_ask = book
                    .levels(f.dir, Side::Buy)
                    .ok()
                    .and_then(|lv| lv.first().map(|r| r.0));
                if best_ask.is_some_and(|ask| ask > limit) {
                    record_net_miss_gap(c, &mut net_ctx, "触发不拉高均价保护")?;
                    return Ok(BuyAttempt::Done(
                        Decision::skip_note(
                            "集群去重或反手次数已满",
                            format!(
                                "卖一价 {} 超过不拉高持仓均价上限 {}（当前持仓均价 {}），触发不拉高均价保护",
                                price(best_ask.unwrap_or(ZERO)),
                                price(limit),
                                price(cur_avg)
                            ),
                        )
                        .with_diag(risk_diag(
                            "ADDON_COST_GUARD",
                            "含费加仓均价高于当前持仓成本",
                        )),
                    ));
                }
            }
            let mut miss = diagnose_buy_book_miss(
                m,
                book,
                f.dir,
                total_cash,
                total_qty,
                vwap,
                raw_vwap,
                recovered_vwap,
                eff_ratio,
                eff_chase,
                wallet_max_price,
                chase_limit,
                limit,
                planned_budget,
                share_cap,
                &q,
                fee_exceeds,
                &risk,
                f.time,
                time,
            )?;
            miss.diag.global_ratio =
                (ratio_info.global_ratio > ZERO).then_some(ratio_info.global_ratio);
            miss.diag.wallet_ratio = ratio_info.wallet_ratio;
            miss.diag.ratio_source = Some(ratio_info.ratio_source.to_owned());
            miss.diag.target_before = Some(target_qty_before);
            miss.diag.target_after = Some(target_qty_now);
            miss.diag.our_before = Some(diag_our_before);
            miss.diag.desired_qty = diag_desired;
            miss.diag.planned_delta = diag_planned_delta;
            miss.diag.catchup_shares = diag_catchup;
            miss.diag.limit_reason = diag_limit_reason.clone();
            if allow_register_wait && miss.can_wait && risk.limit_wait_ms > 0 {
                let max_valid = (f.time + cfg.expiry)
                    .min(m.end - cfg.cutoff)
                    .min(m.valid_until);
                let deadline = time
                    .saturating_add(i64::from(risk.limit_wait_ms))
                    .min(max_valid);
                if deadline > time {
                    let mut map = match wait_sync.take() {
                        Some(m_existing) => m_existing,
                        None => load_pending_waits(c)?,
                    };
                    let mut evicted = Vec::new();
                    let dup_keys: Vec<String> = map
                        .iter()
                        .filter(|(_, old)| {
                            old.market_id == m.id
                                && old.fill.wallet == f.wallet
                                && old.fill.dir == f.dir
                        })
                        .map(|(k, _)| k.clone())
                        .collect();
                    for k in dup_keys {
                        if let Some(old) = map.remove(&k) {
                            evicted.push(old);
                        }
                    }
                    while map.len() >= MAX_PENDING_WAITS {
                        let oldest_key = map
                            .iter()
                            .min_by_key(|(_, x)| x.started_ms)
                            .map(|(k, _)| k.clone());
                        if let Some(k) = oldest_key
                            && let Some(old) = map.remove(&k)
                        {
                            evicted.push(old);
                        } else {
                            break;
                        }
                    }
                    let wait = PendingWait {
                        fill: f.clone(),
                        market_id: m.id.clone(),
                        total_cash,
                        total_qty,
                        vwap,
                        raw_vwap,
                        recovered_vwap,
                        target_qty_at_signal: target_qty_now,
                        observed_ms: observed,
                        started_ms: time,
                        deadline_ms: deadline,
                        lowest_ask: miss.best_ask,
                        max_fillable_cash: miss.fillable_cash,
                        last_cause: miss.cause.to_owned(),
                        last_note: miss.note.clone(),
                        ticks: 0,
                        confirmers: confirmers.to_vec(),
                        requote_attempt: 0,
                        risk_version: crate::risk::risk_version(c)?,
                        risk_snapshot_hash: risk_snapshot_hash(&risk)?,
                        wallet_rule_hash: crate::risk::wallet_rules_hash(&rules)?,
                        was_instant_follow: risk.instant_follow,
                        boot_id: self.boot_id,
                        net_epoch: self.net_epoch.load(Ordering::Acquire),
                        win_key: win_key.map(str::to_owned),
                        win_end_time: f.time,
                        target_qty_before,
                        net_normal_shares: net_ctx.as_ref().map_or(ZERO, |nc| nc.normal_inc),
                        net_limit: if net_ctx.is_some() { limit } else { ZERO },
                        net_round_id: net_ctx.as_ref().map(|nc| nc.state.round_id),
                        control_epoch: db::control_epoch(c)?,
                    };
                    map.insert(f.id.clone(), wait);
                    save_pending_waits(c, &map)?;
                    if !evicted.is_empty() {
                        // P2 #3 + B01: Replacing/evicting an older wait updates its decision note
                        // quietly and preserves its unbought `GapLot` so missed shares are not lost.
                        self.finalize_cancelled_waits_opt(
                            c,
                            evicted,
                            "深度、限价或起订量",
                            "新信号替代了同市场旧等待",
                            time,
                            false,
                            true,
                        )?;
                    }
                    *wait_sync = Some(map);
                    let mut wait_diag = miss.diag;
                    wait_diag.final_status = Some("LIMIT_WAIT_QUEUED".to_owned());
                    return Ok(BuyAttempt::Done(
                        Decision::skip_note(
                            "等待限价回落",
                            format!("{}（等待最长 {}ms）", miss.note, deadline - time),
                        )
                        .with_diag(wait_diag),
                    ));
                }
            }
            if waited_ms.is_none() {
                record_net_miss_gap(c, &mut net_ctx, miss.cause)?;
            }
            return Ok(BuyAttempt::BookMiss(miss));
        }

        // Optional add-on guard: never raise fee-adjusted average cost above current open leg cost.
        // Defense-in-depth exact U256 cross-product check in addition to pre-quote `limit` clamping above.
        if is_add
            && risk.add_no_raise_avg_cost
            && let Some((_, p)) = &own_pos
            && p.qty > ZERO
        {
            let cur_avg = p.basis.ratio(ONE, p.qty)?;
            let (eff_add_cost, eff_add_qty) = if m.protocol == crate::protocol::Protocol::Predict {
                (q.cash.plus(q.fee)?, q.qty)
            } else {
                (q.cash, q.qty.saturating_sub(q.fee_in_received_asset))
            };
            let raises_avg = eff_add_qty == ZERO
                || ethnum::U256::from(eff_add_cost.0) * ethnum::U256::from(p.qty.0)
                    > ethnum::U256::from(p.basis.0) * ethnum::U256::from(eff_add_qty.0);
            if raises_avg {
                record_net_miss_gap(c, &mut net_ctx, "触发不拉高均价保护")?;
                let eff_avg_str = eff_add_cost
                    .ratio(ONE, eff_add_qty)
                    .map(price)
                    .unwrap_or_else(|_| price(q.avg));
                return Ok(BuyAttempt::Done(
                    Decision::skip_note(
                        "集群去重或反手次数已满",
                        format!(
                            "含费加仓均价 {eff_avg_str} 高于当前持仓均价 {}，触发不拉高均价保护",
                            price(cur_avg)
                        ),
                    )
                    .with_diag(risk_diag(
                        "ADDON_COST_GUARD",
                        "含费加仓均价高于当前持仓成本",
                    )),
                ));
            }
        }

        let effective_budget = if shrunk || share_cap.is_some() {
            q.cash
        } else {
            planned_budget
        };
        let extra_fee = if m.protocol == crate::protocol::Protocol::Predict {
            if live_exec {
                // A09: Account for conservative Predict v2 `predict_max_fee` reserve so live
                // fee holds can never push wallet open cost / market / daily caps over limit.
                let worst_fee = crate::protocol::predict_max_fee(m, effective_budget, q.qty)?;
                q.fee.max(worst_fee)
            } else {
                q.fee
            }
        } else {
            ZERO
        };
        if let Some(cap) = wallet_market_cap {
            let total_out = effective_budget.plus(extra_fee)?;
            if wallet_market_used.plus(total_out)? > cap {
                record_net_miss_gap(c, &mut net_ctx, "单钱包单场累计已满")?;
                return Ok(BuyAttempt::Done(
                    Decision::skip_note(
                        "单钱包单场累计已满",
                        format!(
                            "该钱包本市场已投入 {} U + 本单{} {} U 超过独立上限 {} U",
                            short(wallet_market_used),
                            if extra_fee > ZERO { "含费" } else { "" },
                            short(total_out),
                            short(cap)
                        ),
                    )
                    .with_diag(risk_diag("WALLET_MARKET_CAP", "单钱包单场累计已满")),
                ));
            }
        }
        if let Some((cap, open_basis)) = wallet_open_cost_cap {
            let total_out = effective_budget.plus(extra_fee)?;
            if open_basis.plus(total_out)? > cap {
                record_net_miss_gap(c, &mut net_ctx, "单钱包最大持仓成本已满")?;
                return Ok(BuyAttempt::Done(
                    Decision::skip_note(
                        "单钱包最大持仓成本已满",
                        format!(
                            "该钱包当前持仓成本 {} U + 本单{} {} U 超过独立持仓成本上限 {} U",
                            short(open_basis),
                            if extra_fee > ZERO { "含费" } else { "" },
                            short(total_out),
                            short(cap)
                        ),
                    )
                    .with_diag(risk_diag("WALLET_MAX_OPEN_COST", "单钱包最大持仓成本已满")),
                ));
            }
        }
        if let Some((cap, today_loss, wallet_open_risk)) = wallet_daily_cap {
            let total_out = effective_budget.plus(extra_fee)?;
            if today_loss.plus(wallet_open_risk)?.plus(total_out)? > cap {
                record_net_miss_gap(c, &mut net_ctx, "单钱包日亏损已满")?;
                let detail = format_wallet_daily_cap_detail(
                    today_loss,
                    wallet_open_risk,
                    total_out,
                    cap,
                    extra_fee > ZERO,
                );
                return Ok(BuyAttempt::Done(
                    Decision::skip_note("单钱包日亏损已满", detail)
                        .with_diag(risk_diag("WALLET_DAILY_CAP", "单钱包日亏损已满")),
                ));
            }
        }
        if let Some((reason, detail)) =
            portfolio.check_open_with_fee(c, &risk, &m.id, effective_budget, extra_fee)?
        {
            record_net_miss_gap(c, &mut net_ctx, reason)?;
            return Ok(BuyAttempt::Done(
                Decision::skip_note(reason, detail)
                    .with_diag(risk_diag(risk_reason_code(reason), reason)),
            ));
        }

        let seq = orders::next_attempt_seq(c, &m.id, pos_seq)?;
        let submit_book =
            orders::SubmitBook::capture(m, book, f.dir, Side::Buy, limit, q.worst, time)?;
        let final_limit_reason = diag_limit_reason
            .clone()
            .or_else(|| shrunk.then(|| "受限价内盘口深度缩单约束".to_owned()));
        let risk_ver_now = crate::risk::risk_version(c)?;
        let mut plan_diag = risk_diag("BUY_PLANNED", "跟买下单");
        plan_diag.best_ask = (submit_book.best_price > ZERO).then_some(submit_book.best_price);
        plan_diag.fillable_cash = Some(submit_book.depth_cash);
        plan_diag.fillable_qty = Some(submit_book.depth_qty);
        plan_diag.limit_reason = final_limit_reason.clone();
        plan_diag.submitted = true;
        plan_diag.final_status = Some("SUBMITTED".to_owned());
        let mut intent = Intent::plan(f, seq, effective_budget, limit, vwap, q);
        intent.fee_in_cash = m.protocol == crate::protocol::Protocol::Predict;
        intent.signal_time_ms = f.time;
        intent.sizing = Some(sizing_label);
        intent.target_cash = Some(total_cash);
        intent.target_qty = total_qty;
        intent.shrunk = shrunk;
        intent.waited_ms = waited_ms;
        intent.is_add = is_add;
        intent.same_order_partial = same_order_partial;
        intent.requote_attempt = requote_attempt;
        intent.submit_book = Some(submit_book);
        intent.exec_timing = Some(orders::ExecTiming {
            reserved_ms: Some(time),
            ..Default::default()
        });
        intent.global_ratio = (ratio_info.global_ratio > ZERO).then_some(ratio_info.global_ratio);
        intent.wallet_ratio = ratio_info.wallet_ratio;
        intent.effective_ratio = ratio_info.effective_ratio;
        intent.ratio_source = Some(ratio_info.ratio_source.to_owned());
        intent.risk_version_used = risk_ver_now;
        intent.net_target_before = Some(target_qty_before);
        intent.net_target_after = Some(target_qty_now);
        intent.net_our_before = Some(diag_our_before);
        intent.net_limit_reason = final_limit_reason;
        if let Some(ref nc) = net_ctx {
            if in_flight_sync && let Some(sig_ms) = nc.sync_signal_ms {
                intent.signal_time_ms = sig_ms;
            }
            intent.net_desired_qty = Some(nc.desired);
            intent.net_planned_delta = Some(nc.planned_net_delta);
            intent.net_catchup_shares = nc.catchup_shares;
            intent.net_clears_small_accum = nc.clears_small_accum;
            intent.net_round_id = Some(nc.state.round_id);
        }

        #[cfg(feature = "exchange")]
        if let Some(exchange) = &self.exchange {
            let ob = Observation {
                fill: f,
                market: m,
                book: Some(book),
                observed,
                now: time,
                history: false,
            };
            let mut i = intent;
            if !exchange.reserve(c, cfg, &ob, &mut i)? {
                record_net_miss_gap(c, &mut net_ctx, "执行钱包未就绪或签名保护不满足")?;
                return Ok(BuyAttempt::Done(
                    Decision::skip("执行钱包未就绪或签名保护不满足").with_diag(risk_diag(
                        "PREFLIGHT_NOT_READY",
                        "执行钱包未就绪或签名保护不满足",
                    )),
                ));
            }
            if in_flight_sync
                && let Some(mut nc) = net_ctx
                && !nc.synced_in_flight_ids.is_empty()
            {
                nc.state.mark_in_flight_drained(&nc.synced_in_flight_ids);
                nc.state.save(c)?;
            }
            return Ok(BuyAttempt::Done(Decision {
                reason: "BUY",
                intent: Some(i.hash),
                submit_us: None,
                fill_us: None,
                note: None,
                diag: Some(plan_diag),
            }));
        }
        let started = Instant::now();
        if !intent.reserve(c)? {
            return Ok(BuyAttempt::Done(
                Decision::skip("意图已被占用")
                    .with_diag(risk_diag("INTENT_OCCUPIED", "意图已被占用")),
            ));
        }
        let submission = started.elapsed().as_micros() as i64;
        let confirm = Instant::now();
        let status = if intent.expected.full {
            Status::Filled
        } else {
            Status::PartialCancelled
        };
        orders::reconcile(c, cfg, &intent.hash, status, intent.receipt(), time)?;
        if in_flight_sync
            && let Some(nc) = net_ctx
            && !nc.synced_in_flight_ids.is_empty()
            && let Some(mut st_after) =
                crate::net_pos::NetTrackState::load(c, &m.id, &f.wallet, f.dir)?
        {
            st_after.mark_in_flight_drained(&nc.synced_in_flight_ids);
            st_after.save(c)?;
        }
        maybe_emit_hedge_alert(c, cfg, &m.id, time)?;
        plan_diag.final_status = Some(format!("{status:?}").to_ascii_uppercase());
        Ok(BuyAttempt::Done(Decision {
            reason: "BUY",
            intent: Some(intent.hash),
            submit_us: Some(submission),
            fill_us: Some(confirm.elapsed().as_micros() as i64),
            note: None,
            diag: Some(plan_diag),
        }))
    }

    fn decide(
        &self,
        c: &Connection,
        o: &Observation<'_>,
        history_why: Option<&str>,
        wait_sync: &mut Option<BTreeMap<String, PendingWait>>,
    ) -> Result<Decision> {
        let cfg = &self.cfg;
        let (f, m, time) = (o.fill, o.market, o.now);
        let key = format!("target:{}:{}", m.id, f.wallet);
        let stored_target = db::get::<Target>(c, &key)?;
        let target_missing = stored_target.is_none();
        let mut target = stored_target.unwrap_or_default();
        let before = target.get(f.dir);
        if !target.update(f)? {
            db::lock(c, &m.id, "目标仓位或顺序未知，等待核对")?;
            return Ok(Decision::skip("仓位未知"));
        }
        if f.side == Side::Sell && f.qty > before {
            db::audit(
                c,
                "oversold",
                serde_json::json!({"market":m.id,"wallet":f.wallet,"fill":f.id,"ledger":before,"sold":f.qty}),
            )?;
        }
        db::put(c, &key, &target)?;
        let buy = f.side == Side::Buy;
        // P1-4: Cancel any active limit-wait for this wallet on this market immediately when a
        // newer target sell or opposite-direction buy arrives (whether real-time OR via backfill).
        if self.has_waits_for(&m.id) {
            let f_ord = (f.block, f.index, f.sub_index());
            if !buy || target.get(f.dir.opposite()) >= m.leftover() {
                let mut map = match wait_sync.take() {
                    Some(existing) => existing,
                    None => load_pending_waits(c)?,
                };
                let cancel_keys: Vec<String> = map
                    .iter()
                    .filter(|(_, w)| {
                        w.market_id == m.id
                            && w.fill.wallet == f.wallet
                            && f_ord > (w.fill.block, w.fill.index, w.fill.sub_index())
                    })
                    .map(|(k, _)| k.clone())
                    .collect();
                if !cancel_keys.is_empty() {
                    let mut cancelled = Vec::with_capacity(cancel_keys.len());
                    for k in cancel_keys {
                        if let Some(w) = map.remove(&k) {
                            cancelled.push(w);
                        }
                    }
                    save_pending_waits(c, &map)?;
                    if !buy {
                        self.finalize_cancelled_waits(
                            c,
                            cancelled,
                            "等待期间目标已减仓",
                            "等待回落期间目标卖出，已取消本次跟买",
                            time,
                            true,
                        )?;
                    } else {
                        self.finalize_cancelled_waits(
                            c,
                            cancelled,
                            "目标双边持仓",
                            "等待回落期间目标买入反方向，已取消本次跟买",
                            time,
                            true,
                        )?;
                    }
                    *wait_sync = Some(map);
                } else {
                    *wait_sync = Some(map);
                }
            }
        }
        // A target that has left a side no longer confirms entries on it or carries rolling window points.
        if !buy && target.get(f.dir) < m.leftover() {
            // A12: Clear rolling window on full target exit so a new round never merges old-round volume.
            c.prepare_cached("DELETE FROM kv WHERE key=?")?
                .execute([format!("win:{key}:{}", f.dir)])?;
            let eff_confirmations = Risk::load(c, cfg)?.effective_confirmations(cfg);
            if eff_confirmations > 1 {
                let vote_key = format!("votes:{}:{}", f.market, f.dir);
                if let Some(mut votes) = db::get::<BTreeMap<String, i64>>(c, &vote_key)?
                    && votes.remove(&f.wallet).is_some()
                {
                    db::put(c, &vote_key, &votes)?;
                }
            }
        }
        // Only a sell has to know up front whether it exits our own position. A buy
        // reads the positions after crossing the trigger, which few fills ever do.
        let ours = if buy {
            None
        } else {
            Some(Portfolio::load(c, cfg, time)?)
        };
        let held_entry = ours
            .as_ref()
            .and_then(|p| p.find_open_for(&m.id, &f.wallet));
        let held_pk = held_entry.as_ref().map(|(k, _)| k.clone());
        let held = held_entry.map(|(_, p)| p);
        let unresolved = if buy {
            None
        } else {
            Some(db::pending(c, Some(&m.id))?)
        };
        // A sell can race our own first fill. It must stop an unsent entry and
        // request a position review even before the first receipt credits shares.
        let pending_entry = if unresolved == Some(true) {
            let mut q = c.prepare_cached(
                "SELECT data FROM intents WHERE market=? AND status IN ('UNKNOWN','PENDING')",
            )?;
            let mut found = false;
            for row in q.query_map([&m.id], |r| r.get::<_, String>(0))? {
                let i: Intent = serde_json::from_str(&row?)?;
                if i.side == Side::Buy && i.leader == f.wallet && i.dir == f.dir {
                    found = true;
                    break;
                }
            }
            found
        } else {
            false
        };
        let follows = pending_entry
            || held.is_some_and(|p| p.leader == f.wallet && p.dir == f.dir && p.qty >= MIN_SHARES);
        let sell_disabled = if f.side == Side::Sell && follows {
            crate::risk::wallet_rules(c)?
                .get(&f.wallet)
                .and_then(|r| r.follow_sell)
                == Some(false)
        } else {
            false
        };
        // The list in force decides whom to follow into a position. Also captured for
        // historical backfill records so later `/unfollow` never erases past backfill stats.
        let listed = match follow::has(c, &f.wallet)? {
            Some(listed) => listed,
            None => self.configured.contains(&f.wallet),
        } && !follow::is_muted(c, &f.wallet)?
            && !cfg.own.contains(&f.wallet)
            && !cfg.blocked.contains(&f.wallet);
        // Track ideal continuous-ratio target shares for any followed position whenever the
        // target sells (whether realtime or backfilled) so any missed/blocked exit records a
        // concrete, auditable `ExitGap` without auto-submitting unauthorized catch-up sells.
        let pk_ref = held_pk.as_deref().unwrap_or(m.id.as_str());
        let held_qty = held.map_or(ZERO, |p| p.qty);
        // P0-4B: On a clean brand-new round starting from `T == 0` for a followed wallet already
        // in `TargetNetPosition`, initialize `NetTrackState` (`waiting_new_round = false`) before
        // early skips (passive maker, below threshold, stale book, pause) so a skipped first fill
        // never falsely locks the 2nd fill of the same clean round into `waiting_new_round`.
        if f.side == Side::Buy
            && !o.history
            && listed
            && before < m.leftover()
            && target.get(f.dir) >= m.leftover()
            && crate::net_pos::NetTrackState::load(c, &m.id, &f.wallet, f.dir)?.is_none()
        {
            let risk_now = Risk::load(c, cfg)?;
            let rules_now = crate::risk::wallet_rules(c)?;
            if let Some(ratio_now) =
                crate::net_pos::is_net_position_mode(&risk_now, rules_now.get(&f.wallet))
            {
                let mut st = crate::net_pos::NetTrackState::new(&m.id, &f.wallet, f.dir, time);
                st.last_target_qty = target.get(f.dir);
                st.last_ratio = ratio_now;
                st.last_desired_qty =
                    crate::net_pos::desired_net_shares(target.get(f.dir), ratio_now)?;
                st.deviation_bps = crate::net_pos::compute_deviation_bps(ZERO, st.last_desired_qty);
                st.last_action = "新轮首次观察（从零起步）".to_owned();
                st.save(c)?;
            }
        }
        // Keep TargetNetPosition state synchronized on every target SELL (realtime or history)
        // when target ledger data is intact (`!target_missing && before > ZERO`):
        // proportional shrink of `pending_gaps` & `small_accum` on partial sell (`T1 / T0`),
        // and full round reset + gap clear + `waiting_new_round` release on full exit (`T1 == 0`).
        if f.side == Side::Sell
            && !target_missing
            && before > ZERO
            && let Some(mut st) = crate::net_pos::NetTrackState::load(c, &m.id, &f.wallet, f.dir)?
        {
            let risk_now = Risk::load(c, cfg)?;
            let rules_now = crate::risk::wallet_rules(c)?;
            let ratio_now =
                crate::net_pos::is_net_position_mode(&risk_now, rules_now.get(&f.wallet))
                    .unwrap_or(st.last_ratio);
            st.on_target_sell(
                before,
                target.get(f.dir),
                m.leftover(),
                held_qty,
                ratio_now,
                time,
            )?;
            st.save(c)?;
            if target.get(f.dir) < m.leftover() {
                crate::net_pos::clear_order_trackers(c, &m.id, &f.wallet, f.dir)?;
            }
        }
        let sell_ideal =
            if f.side == Side::Sell && follows && !sell_disabled && held_qty >= MIN_SHARES {
                let ideal_key = format!("ideal_goal:{pk_ref}:{}", f.dir);
                let prev_ideal = db::get::<Amount>(c, &ideal_key)?
                    .unwrap_or(held_qty)
                    .min(held_qty);
                let left = target.get(f.dir);
                let next_ideal = if before == ZERO {
                    prev_ideal
                } else if left < m.leftover() {
                    ZERO
                } else {
                    let raw = prev_ideal.ratio(left, before)?;
                    if raw < m.min_qty { ZERO } else { raw }
                };
                db::put(c, &ideal_key, &next_ideal)?;
                Some(next_ideal)
            } else {
                None
            };
        let save_exit_gap = |c: &Connection, actual: Amount, reason: &str| -> Result<()> {
            if let Some(ideal) = sell_ideal {
                let gap_key = format!("exit_gap:{pk_ref}");
                if actual > ideal {
                    let gap = ExitGap {
                        market: m.id.clone(),
                        leader: f.wallet.clone(),
                        dir: f.dir,
                        actual_qty: actual,
                        ideal_qty: ideal,
                        gap_qty: actual.minus(ideal)?,
                        target_before: before,
                        target_after: target.get(f.dir),
                        reason: reason.to_owned(),
                        fill_id: f.id.clone(),
                        time,
                    };
                    db::put(c, &gap_key, &gap)?;
                } else {
                    c.execute("DELETE FROM kv WHERE key=?", [gap_key])?;
                }
            }
            Ok(())
        };
        let record_in_flight_buy_sell = |c: &Connection| -> Result<()> {
            if pending_entry && !target_missing && before > ZERO {
                let if_key = orders::in_flight_buy_sell_key(&m.id, &f.wallet, f.dir);
                let orig_before = db::get::<orders::InFlightBuySell>(c, &if_key)?
                    .map_or(before, |prev| prev.target_before);
                let left = if target.get(f.dir) < m.leftover() {
                    ZERO
                } else {
                    target.get(f.dir)
                };
                db::put(
                    c,
                    &if_key,
                    &orders::InFlightBuySell {
                        target_before: orig_before,
                        target_after: left,
                        fill_id: f.id.clone(),
                        time,
                    },
                )?;
            }
            Ok(())
        };
        if o.history {
            let cause = history_why.unwrap_or("历史补账");
            let role = if listed { "跟单中" } else { "仅观察" };
            let flow = match (f.side, f.taker) {
                (Side::Buy, true) => "主动买",
                (Side::Sell, true) => "主动卖",
                (_, false) => "被动挂单",
            };
            if f.side == Side::Sell && follows && sell_disabled {
                return Ok(Decision::skip_note(
                    "历史补账",
                    format!("{cause}｜{role}｜{flow} {} U｜已关闭跟卖", short(f.cash)),
                ));
            }
            if f.side == Side::Sell && follows {
                record_in_flight_buy_sell(c)?;
                save_exit_gap(c, held_qty, cause)?;
                let gap_note = if let Some(ideal) = sell_ideal
                    && held_qty > ideal
                {
                    format!(
                        "（理想余仓 {} 份，实际 {} 份，差额 {} 份）",
                        short(ideal),
                        short(held_qty),
                        short(held_qty.saturating_sub(ideal))
                    )
                } else {
                    String::new()
                };
                db::pause(
                    c,
                    &f.id,
                    &format!("补漏发现卖出，需核对市场 {} 的退出{gap_note}", m.id),
                )?;
                return Ok(Decision::skip_note(
                    "历史补账",
                    format!(
                        "{cause}｜{role}｜{flow} {} U｜需核对退出{gap_note}",
                        short(f.cash)
                    ),
                ));
            }
            return Ok(Decision::skip_note(
                "历史补账",
                format!("{cause}｜{role}｜{flow} {} U", short(f.cash)),
            ));
        }
        let exits_ours = f.side == Side::Sell && follows;
        if !(listed || exits_ours) {
            return Ok(Decision::skip("仅观察"));
        }
        if db::flag(c, "reconcile_only")? {
            if exits_ours {
                record_in_flight_buy_sell(c)?;
                save_exit_gap(c, held_qty, "仅对账只读模式未自动下单")?;
            }
            return Ok(Decision::skip_note(
                "仅对账模式",
                "当前运行于 --reconcile-only 只读对账模式，只记录与对账，不自动下单".to_owned(),
            )
            .with_diag(DecisionDiag {
                cause_code: "RECONCILE_ONLY".into(),
                cause_cn: "仅对账只读模式".into(),
                recorded_ms: time,
                ..Default::default()
            }));
        }
        // Sells on a market where we have no followed position have no exit obligation:
        // classify them cleanly before market/freeze checks so they never pollute missed-sell alerts.
        if f.side == Side::Sell && !follows {
            return Ok(Decision::skip("无对应策略仓位"));
        }
        if f.side == Side::Sell && sell_disabled {
            return Ok(Decision::skip_note(
                "该钱包已关闭跟卖",
                "单钱包独立风控已关闭跟随卖出，持有至结算".to_owned(),
            ));
        }
        let open_from = m.trade_open();
        if m.asset != cfg.asset
            || m.seconds != cfg.seconds
            || m.end.checked_sub(m.start) != Some(cfg.seconds * 1000)
            || f.time < open_from
            || f.time >= m.end
            || time < open_from
            || time >= m.end
            || m.valid_until < time
            || db::get::<Direction>(c, &format!("winner:{}", m.id))?.is_some()
        {
            if follows && f.side == Side::Sell {
                record_in_flight_buy_sell(c)?;
                save_exit_gap(c, held_qty, "市场不符或不可交易")?;
                db::pause(c, &f.id, "市场状态未知，退出需人工核对")?;
            }
            return Ok(Decision::skip("市场不符或不可交易"));
        }
        if !buy {
            self.notify_target_sell_seen(&m.id, &f.wallet, f.dir, time);
        }
        let record_early_net_miss_gap =
            |c: &Connection, pre_t: Amount, vwap_opt: Option<Amount>, why: &str| -> Result<()> {
                let risk_g = Risk::load(c, cfg)?;
                let rules_g = crate::risk::wallet_rules(c)?;
                let rule_g = rules_g.get(&f.wallet);
                if let Some(ratio) = crate::net_pos::is_net_position_mode(&risk_g, rule_g)
                    && let Some(mut st) =
                        crate::net_pos::NetTrackState::load(c, &m.id, &f.wallet, f.dir)?
                    && !st.waiting_new_round
                {
                    let inc = target.get(f.dir).saturating_sub(pre_t).cost(ratio)?;
                    if inc >= MIN_SHARES {
                        let vwap_val = match vwap_opt {
                            Some(v) => v,
                            None => {
                                let (raw, rec) =
                                    check_exact_tick_recovery(f.cash, f.qty, m.tick(), 1)?;
                                if risk_g.exact_tick_recovery {
                                    rec.unwrap_or(raw)
                                } else {
                                    raw
                                }
                            }
                        };
                        let max_p = risk_g.effective_max_price_for(cfg, rule_g);
                        // A08: Always honor BOTH per-wallet absolute `chase` AND relative `max_chase_pct`.
                        let ch = risk_g.effective_chase_for_rule(cfg, vwap_val, rule_g)?;
                        st.push_gap(crate::net_pos::GapLot {
                            source_fill_id: f.id.clone(),
                            created_ms: f.time,
                            max_price: max_p.min(vwap_val.plus(ch)?),
                            remaining_shares: inc,
                            round_id: st.round_id,
                            reason: why.to_owned(),
                            target_qty_at_miss: target.get(f.dir),
                        });
                        if crate::net_pos::is_in_flight_gap_reason(why) {
                            st.last_in_flight_vwap = vwap_val;
                            self.mark_in_flight_gap_market(&m.id);
                        }
                        st.last_target_qty = target.get(f.dir);
                        st.last_action = format!("{why}未买上（已记入待补齐）");
                        st.last_updated_ms = time;
                        st.save(c)?;
                    }
                }
                Ok(())
            };
        let hard_freeze = db::flag(c, "emergency")?
            || db::flag(c, "reorg")?
            || db::flag(c, &format!("lock:{}", m.id))?;
        let has_pending = match unresolved {
            Some(known) => known,
            None => db::pending(c, Some(&m.id))?,
        };
        if hard_freeze || has_pending {
            // A01 + A02 + A11 + BUG 09: Queue follow-sell obligations blocked solely by an in-flight
            // order on `m.id` (whether another wallet's intent, this same wallet's earlier SELL, OR
            // this same wallet's in-flight BUY!). Check queue capacity BEFORE mutating `goal` so
            // saturation always fails closed (`exit_gap` + `pause` + alert + `"冻结"`).
            if !hard_freeze
                && has_pending
                && follows
                && f.side == Side::Sell
                && !sell_disabled
                && !target_missing
                && before > ZERO
                && (pending_entry || held_qty >= MIN_SHARES)
            {
                let left = target.get(f.dir);
                let mut exits = load_pending_exits(c)?;
                let existing_idx = exits.iter().position(|x| {
                    x.market_id == m.id && x.fill.wallet == f.wallet && x.fill.dir == f.dir
                });
                if existing_idx.is_none() && exits.len() >= MAX_PENDING_EXITS {
                    // A11: Queue saturated — fail closed without mutating `goal`.
                    record_in_flight_buy_sell(c)?;
                    save_exit_gap(c, held_qty, "退出排队队列已满，需人工核对")?;
                    let msg = format!(
                        "市场 {} 退出排队队列已满（上限 {}），已暂停新开仓，请立即核对并手动退出",
                        m.id, MAX_PENDING_EXITS
                    );
                    db::pause(c, &f.id, &msg)?;
                    db::emit(
                        c,
                        &format!("exit_queue_full:{}", f.id),
                        "退出队列已满",
                        time,
                        &msg,
                    )?;
                    return Ok(Decision::skip_note("冻结", msg));
                }
                if pending_entry {
                    // A01: Target sold/cleared while our BUY is still in flight. Persist the
                    // in-flight sell marker so `orders::reconcile` scales `goal` if the BUY fills,
                    // AND queue a deferred PendingExit so `drain_pending_exits` closes it immediately.
                    record_in_flight_buy_sell(c)?;
                }
                if held_qty >= MIN_SHARES {
                    let goal_key = format!("goal:{pk_ref}:{}", f.dir);
                    let old_goal = db::get::<Amount>(c, &goal_key)?
                        .unwrap_or(held_qty)
                        .min(held_qty);
                    let desired = if left < m.leftover() {
                        ZERO
                    } else {
                        let raw = old_goal.ratio(left, before)?;
                        if raw < m.min_qty { ZERO } else { raw }
                    };
                    db::put(c, &goal_key, &desired)?;
                }
                // Room was checked above, before the goal was touched.
                let queued = queue_exit(
                    &mut exits,
                    f,
                    &m.id,
                    before,
                    left,
                    o.observed,
                    time,
                    pending_entry,
                );
                debug_assert!(queued);
                save_pending_exits(c, &exits)?;
                self.sync_exit_hint(&exits);
                let note = if pending_entry {
                    format!(
                        "本钱包买单在途期间目标已减仓/清仓（目标剩余 {} 份），已登记在途卖出并排入退出队列，待买单落账后立即自动平仓",
                        short(left)
                    )
                } else {
                    format!(
                        "同市场订单在途，已排入跟卖退出队列（目标剩余 {} 份，待前笔结束后立即执行）",
                        short(left)
                    )
                };
                return Ok(Decision::skip_note("等待退出排队", note));
            }
            if !hard_freeze && has_pending && buy {
                let risk_pending = Risk::load(c, cfg)?;
                if f.taker || risk_pending.follow_maker_buys {
                    // B01: Transient in-flight order on this market blocked a qualified BUY signal;
                    // record missed shares into `GapLot` so `catchup_enabled` / `auto_sync_in_flight` can recover cleanly.
                    record_early_net_miss_gap(c, before, None, "同市场有在途订单")?;
                }
            }
            if follows && f.side == Side::Sell {
                record_in_flight_buy_sell(c)?;
                save_exit_gap(c, held_qty, "市场冻结或订单未决")?;
                db::pause(c, &f.id, "市场冻结或订单未决，已错过减仓，请核对实际持仓")?;
            }
            return Ok(Decision::skip("冻结"));
        }
        if buy {
            // Live-editable risk parameters (including instant_follow, follow_maker_buys, trigger, window, maxPrice, streaks).
            let risk = Risk::load(c, cfg)?;
            if !f.taker && !risk.follow_maker_buys {
                return Ok(Decision::skip("被动买入"));
            }
            let eff_trigger = risk.effective_trigger(cfg);
            let eff_window_ms = risk.effective_window_ms(cfg);
            let eff_confirmations = risk.effective_confirmations(cfg);

            let (total, total_qty, total_net_qty, raw_vwap, recovered_vwap, win_key_opt) = if risk
                .instant_follow
            {
                // Instant-follow switch enabled: copy immediately on any active buy fill
                // without waiting to accumulate `eff_trigger` U within `eff_window_ms`.
                let (raw, rec) = check_exact_tick_recovery(f.cash, f.qty, m.tick(), 1)?;
                (f.cash, f.qty, f.net_buy_shares()?, raw, rec, None)
            } else {
                let wk = format!("win:{key}:{}", f.dir);
                let cur_round_id = crate::net_pos::NetTrackState::load(c, &m.id, &f.wallet, f.dir)?
                    .map_or(0, |s| s.round_id);
                let mut win = db::get::<Vec<Point>>(c, &wk)?.unwrap_or_default();
                // A12: Retain only same-round points inside the rolling window so fast re-entries
                // never merge previous-round volume into the new round.
                win.retain(|x| {
                    x.time > f.time - eff_window_ms
                        && x.time <= f.time
                        && (cur_round_id == 0 || x.round_id == 0 || x.round_id == cur_round_id)
                });
                let previous = win.iter().try_fold(ZERO, |n, r| n.plus(r.cash))?;
                let total = previous.plus(f.cash)?;
                let f_net = f.net_buy_shares()?;
                // One order arrives as many logs and block times only have whole seconds.
                // Points expire by timestamp alone, so adding up equal timestamps keeps
                // every total while the stored window stays a few points long.
                if let Some(point) = win.iter_mut().find(|x| x.time == f.time) {
                    point.qty = point.qty.plus(f.qty)?;
                    point.net_qty = if point.net_qty > ZERO {
                        point.net_qty.plus(f_net)?
                    } else {
                        point.qty.saturating_sub(f.qty).plus(f_net)?
                    };
                    point.cash = point.cash.plus(f.cash)?;
                    point.fills = point.fills.saturating_add(1);
                    if cur_round_id > 0 {
                        point.round_id = cur_round_id;
                    }
                } else {
                    win.push(Point {
                        time: f.time,
                        qty: f.qty,
                        cash: f.cash,
                        fills: 1,
                        copied_cash: ZERO,
                        copied_qty: ZERO,
                        round_id: cur_round_id,
                        net_qty: f_net,
                        copied_net_qty: ZERO,
                    });
                }
                db::put(c, &wk, &win)?;
                if previous >= eff_trigger {
                    return Ok(Decision::skip_note(
                        "本波已触发过",
                        format!(
                            "{} 秒累计 {} U，本波已触发过",
                            eff_window_ms / 1000,
                            short(total)
                        ),
                    ));
                }
                if total < eff_trigger {
                    return Ok(Decision::skip_note(
                        "未首次跨线",
                        format!(
                            "{} 秒累计主动买 {} / {} U",
                            eff_window_ms / 1000,
                            short(total),
                            short(eff_trigger)
                        ),
                    ));
                }
                // BUG 07 + A12: Check threshold crossing against full rolling window `total`, while
                // sizing & VWAP use ONLY uncopied incremental volume, and `TargetNetPosition` uses
                // exact fee-adjusted `uncopied_net_qty` matching `Target` ledger shares.
                let uncopied_cash = win
                    .iter()
                    .try_fold(ZERO, |n, r| n.plus(r.cash.saturating_sub(r.copied_cash)))?;
                let uncopied_qty = win
                    .iter()
                    .try_fold(ZERO, |n, r| n.plus(r.qty.saturating_sub(r.copied_qty)))?;
                let uncopied_net_qty = win.iter().try_fold(ZERO, |n, r| {
                    let nq = if r.net_qty > ZERO { r.net_qty } else { r.qty };
                    let cq = if r.net_qty > ZERO {
                        r.copied_net_qty
                    } else {
                        r.copied_qty
                    };
                    n.plus(nq.saturating_sub(cq))
                })?;
                if uncopied_cash == ZERO || uncopied_qty == ZERO {
                    return Ok(Decision::skip_note(
                        "本波已触发过",
                        format!(
                            "{} 秒窗口内成交均已跟买，跳过重复计入",
                            eff_window_ms / 1000
                        ),
                    ));
                }
                let fill_count: u32 = win
                    .iter()
                    .filter(|r| r.cash > r.copied_cash)
                    .fold(0u32, |acc, r| acc.saturating_add(r.fills.max(1)));
                let (raw, rec) =
                    check_exact_tick_recovery(uncopied_cash, uncopied_qty, m.tick(), fill_count)?;
                (
                    uncopied_cash,
                    uncopied_qty,
                    uncopied_net_qty,
                    raw,
                    rec,
                    Some(wk),
                )
            };
            // P0 Item 7: exact tick recovery is strictly opt-in (default OFF); when OFF,
            // raw_vwap is used strictly while recovered_vwap feeds shadow precision diagnostics.
            let vwap = if risk.exact_tick_recovery {
                recovered_vwap.unwrap_or(raw_vwap)
            } else {
                raw_vwap
            };
            let pre_signal_target_qty = if win_key_opt.is_some() {
                target.get(f.dir).saturating_sub(total_net_qty)
            } else {
                before
            };
            // Each its own reason, so that a review can say which one held an entry back.
            // Rows written before this kept them as one: 暂停、过期或临近结束.
            if db::flag(c, "pause")? {
                return Ok(Decision::skip("已暂停开仓"));
            }
            if db::pending(c, None)? {
                // B01: Transient in-flight order on another market blocked this qualified BUY;
                // preserve its missed shares in `GapLot` (at signal time and wallet chase ceiling).
                record_early_net_miss_gap(c, pre_signal_target_qty, Some(vwap), "有未完成订单")?;
                return Ok(Decision::skip("有未完成订单"));
            }
            if f.time > time + CLOCK_SKEW_MS || time - f.time > cfg.expiry {
                return Ok(Decision::skip("买入信号过期"));
            }
            if m.end - time < cfg.cutoff {
                return Ok(Decision::skip("临近收盘"));
            }
            if target.get(f.dir.opposite()) >= m.leftover() {
                return Ok(Decision::skip("目标双边持仓"));
            }
            // Per-wallet cooldown checked BEFORE recording confirmation votes so a cooling wallet cannot vote.
            let streaks = crate::risk::StreakState::load(c, time)?;
            if let Some(&until) = streaks.wallet_cooldown.get(&f.wallet)
                && until > time
            {
                let cnt = streaks.wallet_losses.get(&f.wallet).copied().unwrap_or(0);
                return Ok(Decision::skip_note(
                    "钱包连亏冷却中",
                    format!("连亏 {cnt} 期，冷却至 {}", clock(until)),
                ));
            }
            // Skip `votes` DB read/write completely when `eff_confirmations == 1` (fast path),
            // or in Quorum + TargetNetPosition when this wallet is ALREADY the established leader
            // of the active open position on `f.dir` (explicit ownership rule).
            let quorum_leader_addon = eff_confirmations > 1 && {
                let rules_q = crate::risk::wallet_rules(c)?;
                crate::net_pos::is_net_position_mode(&risk, rules_q.get(&f.wallet)).is_some()
                    && Portfolio::load(c, cfg, time)?
                        .find_open_for(&m.id, &f.wallet)
                        .is_some_and(|(_, p)| p.dir == f.dir && p.qty >= MIN_SHARES)
            };
            let mut confirmers = Vec::new();
            if eff_confirmations > 1 && !quorum_leader_addon {
                let vote_key = format!("votes:{}:{}", f.market, f.dir);
                let old_votes = db::get::<BTreeMap<String, i64>>(c, &vote_key)?.unwrap_or_default();
                let mut votes = BTreeMap::new();
                for (voter, ts) in old_votes {
                    if ts <= f.time && f.time - ts <= cfg.confirm_ms {
                        // Re-verify follow-list eligibility, single-sided holding, and cooldown
                        // for every prior voter so unfollowed or dual-side wallets cannot vote (Q05).
                        let voter_listed = voter == f.wallet
                            || (match follow::has(c, &voter)? {
                                Some(v) => v,
                                None => self.configured.contains(&voter),
                            } && !cfg.own.contains(&voter)
                                && !cfg.blocked.contains(&voter));
                        let still_valid_pos = voter == f.wallet
                            || db::get::<Target>(c, &format!("target:{}:{voter}", f.market))?
                                .is_some_and(|t| {
                                    t.get(f.dir) >= m.leftover()
                                        && t.get(f.dir.opposite()) < m.leftover()
                                });
                        let cooling = streaks
                            .wallet_cooldown
                            .get(&voter)
                            .is_some_and(|&u| u > time);
                        if voter_listed && still_valid_pos && !cooling {
                            votes.insert(voter, ts);
                        }
                    }
                }
                votes.insert(f.wallet.clone(), f.time);
                if votes.len() < eff_confirmations {
                    db::put(c, &vote_key, &votes)?;
                    return Ok(Decision::skip("等待同向确认"));
                }
                confirmers = votes.keys().cloned().collect();
                // Quorum reached: clear consumed votes so stale votes cannot re-trigger later.
                c.prepare_cached("DELETE FROM kv WHERE key=?")?
                    .execute([&vote_key])?;
            }
            let Some(book) = o
                .book
                .filter(|b| b.time <= time + CLOCK_SKEW_MS && time - b.time <= cfg.book_age)
            else {
                // Record GapLot if TargetNetPosition missed on stale book (A08, A12, B02).
                record_early_net_miss_gap(c, pre_signal_target_qty, Some(vwap), "盘口过期")?;
                return Ok(Decision::skip("盘口过期"));
            };
            return match self.try_buy_from_book(
                c,
                f,
                m,
                book,
                total,
                total_qty,
                vwap,
                raw_vwap,
                recovered_vwap,
                o.observed,
                time,
                None,
                0,
                true,
                pre_signal_target_qty,
                target.get(f.dir),
                &confirmers,
                win_key_opt.as_deref(),
                wait_sync,
                false,
            )? {
                BuyAttempt::Done(dec) => {
                    if dec.intent.is_some() {
                        if let Some(ref wk) = win_key_opt {
                            mark_window_copied(c, wk, f.time)?;
                        }
                        if wait_sync.is_some() || self.has_waits_for(&m.id) {
                            let mut map = match wait_sync.take() {
                                Some(existing) => existing,
                                None => load_pending_waits(c)?,
                            };
                            let cancel_other_wallets =
                                risk.copy_mode != crate::risk::CopyMode::Independent;
                            let other_keys: Vec<String> = map
                                .iter()
                                .filter(|(_, w)| {
                                    w.market_id == m.id
                                        && (cancel_other_wallets || w.fill.wallet == f.wallet)
                                })
                                .map(|(k, _)| k.clone())
                                .collect();
                            if !other_keys.is_empty() {
                                let mut others = Vec::with_capacity(other_keys.len());
                                for k in other_keys {
                                    if let Some(w) = map.remove(&k) {
                                        others.push(w);
                                    }
                                }
                                save_pending_waits(c, &map)?;
                                self.finalize_cancelled_waits(
                                    c,
                                    others,
                                    "集群去重或反手次数已满",
                                    "本市场已即时开仓，取消其余等待",
                                    time,
                                    true,
                                )?;
                            }
                            *wait_sync = Some(map);
                        }
                    }
                    Ok(dec)
                }
                BuyAttempt::BookMiss(miss) => {
                    Ok(Decision::skip_note("深度、限价或起订量", miss.note).with_diag(miss.diag))
                }
            };
        }

        // SELL path (per-wallet independent sub-position or legacy market slot).
        let Some(p) = held.filter(|_| follows) else {
            return Ok(Decision::skip("无对应策略仓位"));
        };
        // Never assume a target cleared its position when we have zero prior target ledger
        // data for this side: freeze & pause for on-chain reconciliation instead.
        if target_missing || before == ZERO {
            save_exit_gap(c, held_qty, "目标持仓数据缺失")?;
            db::lock(c, &m.id, "目标持仓数据缺失，暂停自动退出，请先对账")?;
            db::pause(
                c,
                &f.id,
                &format!(
                    "市场 {} 目标卖出但缺少目标持仓记录，无法计算减仓比例，请先核对",
                    m.id
                ),
            )?;
            return Ok(Decision::skip("仓位未知"));
        }
        if f.time > time + CLOCK_SKEW_MS || time - f.time > cfg.expiry {
            save_exit_gap(c, held_qty, "卖出信号过期")?;
            db::pause(c, &f.id, "卖出信号过期，先核对实际仓位")?;
            return Ok(Decision::skip("卖出信号过期"));
        }
        let reference = f.cash.ratio(ONE, f.qty)?;
        let floor = reference
            .saturating_sub(cfg.sell_slip)
            .max(Amount(m.tick()));
        // Track the desired remaining size even when one individual reduction is below the venue minimum.
        let goal_key = format!("goal:{pk_ref}:{}", f.dir);
        let old_goal = db::get::<Amount>(c, &goal_key)?.unwrap_or(p.qty).min(p.qty);
        let left = target.get(f.dir);
        let desired = if left < m.leftover() {
            ZERO
        } else {
            old_goal.ratio(left, before)?
        };
        // A rest under the size minimum could never be sold later. Sell it now.
        let desired = if desired < m.min_qty { ZERO } else { desired };
        db::put(c, &goal_key, &desired)?;
        let pos_seq = p.seq;
        let budget = p.qty.minus(desired)?;
        let limit = floor;
        let vwap = reference;
        let sell_desired = Some(desired);

        let Some(book) = o
            .book
            .filter(|b| b.time <= time + CLOCK_SKEW_MS && time - b.time <= cfg.book_age)
        else {
            save_exit_gap(c, held_qty, "退出时盘口过期")?;
            db::pause(c, &f.id, "退出时盘口过期，请核对持仓")?;
            return Ok(Decision::skip("盘口过期"));
        };
        let q = orders::quote(m, book, f.dir, f.side, budget, limit)?;
        let fee_exceeds = q.fee_in_received_asset >= q.cash;
        // A sell only has to reach the size minimum, so a position that has lost most of its value can still be closed.
        if q.qty < m.min_qty || fee_exceeds {
            save_exit_gap(c, held_qty, "卖出深度或底价不足")?;
            if target.get(f.dir) < m.leftover() {
                db::pause(c, &f.id, "目标已经平仓，本策略未能退出")?;
            }
            let note = format!("卖出底价 {}，可卖 {} 份", price(limit), short(q.qty));
            return Ok(Decision::skip_note("深度、限价或起订量", note));
        }
        // Allocate a strictly monotonic per-market attempt number (R01) so a zero-fill
        // cancelled/failed order can never block the next independent exit or entry signal.
        let seq = orders::next_attempt_seq(c, &m.id, pos_seq)?;
        let submit_book =
            orders::SubmitBook::capture(m, book, f.dir, f.side, limit, q.worst, time)?;
        let mut intent = Intent::plan(f, seq, budget, limit, vwap, q);
        intent.fee_in_cash = true;
        intent.signal_time_ms = f.time;
        intent.submit_book = Some(submit_book);
        intent.exec_timing = Some(orders::ExecTiming {
            reserved_ms: Some(time),
            ..Default::default()
        });
        #[cfg(feature = "exchange")]
        if let Some(exchange) = &self.exchange {
            let mut i = intent;
            if !exchange.reserve(c, cfg, o, &mut i)? {
                // Most often the wallet check on file is older than our own fill and does
                // not show the shares yet, or the wallet link is down for a moment. The
                // queue tries again on every book update and wallet check, for as long as
                // a queued exit may wait, and only then gives up with a gap and a pause.
                let left = target.get(f.dir);
                let mut exits = load_pending_exits(c)?;
                if queue_exit(&mut exits, f, &m.id, before, left, o.observed, time, false) {
                    save_pending_exits(c, &exits)?;
                    self.sync_exit_hint(&exits);
                    exchange.recheck_wallet();
                    let note = format!(
                        "执行钱包核对还没跟上或下单保护暂未通过，已排入跟卖退出队列，{} 秒内自动重试（目标剩余 {} 份）",
                        cfg.expiry.max(QUEUED_EXIT_TTL_MS) / 1000,
                        short(left)
                    );
                    return Ok(Decision::skip_note("等待退出排队", note));
                }
                save_exit_gap(c, held_qty, "实盘退出保护或资金核对未通过")?;
                db::pause(c, &f.id, "实盘退出保护或资金核对未通过，请复核剩余持仓")?;
                return Ok(Decision::skip("执行钱包未就绪或签名保护不满足"));
            }
            if let Some(des) = sell_desired {
                save_exit_gap(c, des, "历史漏卖后仍有余仓差额，请人工核对")?;
            }
            return Ok(Decision {
                reason: "SELL",
                intent: Some(i.hash),
                submit_us: None,
                fill_us: None,
                note: None,
                diag: None,
            });
        }
        let started = Instant::now();
        if !intent.reserve(c)? {
            save_exit_gap(c, held_qty, "意图已被占用")?;
            return Ok(Decision::skip("意图已被占用"));
        }
        let submission = started.elapsed().as_micros() as i64;
        let confirm = Instant::now();
        let status = if intent.expected.full {
            Status::Filled
        } else {
            Status::PartialCancelled
        };
        orders::reconcile(c, cfg, &intent.hash, status, intent.receipt(), time)?;
        if let Some(des) = sell_desired {
            let actual_after = Portfolio::load(c, cfg, time)?
                .find_open_for(&m.id, &f.wallet)
                .map_or(ZERO, |(_, p)| p.qty);
            if let Some(mut st) = crate::net_pos::NetTrackState::load(c, &m.id, &f.wallet, f.dir)? {
                st.last_our_qty = actual_after;
                st.deviation_bps =
                    crate::net_pos::compute_deviation_bps(actual_after, st.last_desired_qty);
                st.price_improved_overbuy =
                    actual_after > st.last_desired_qty && st.last_desired_qty > ZERO;
                st.last_updated_ms = time;
                st.save(c)?;
            }
            let rem_after = actual_after.max(des);
            if status == Status::PartialCancelled && actual_after > des {
                save_exit_gap(c, rem_after, "跟卖部分成交未完全平仓，存在余仓差额，请核对")?;
                db::pause(
                    c,
                    &format!("partial_exit:{}", intent.hash),
                    "退出没有全部成交，已暂停开仓，请核对剩余持仓",
                )?;
            } else {
                save_exit_gap(c, rem_after, "历史漏卖后仍有余仓差额，请人工核对")?;
            }
        }
        Ok(Decision {
            reason: "SELL",
            intent: Some(intent.hash),
            submit_us: Some(submission),
            fill_us: Some(confirm.elapsed().as_micros() as i64),
            note: None,
            diag: None,
        })
    }
}

fn risk_reason_code(reason: &str) -> &'static str {
    match reason {
        "钱包余额不足" | "策略现金不足" => "CASH_INSUFFICIENT",
        "单笔金额超限" => "MAX_ORDER_CAP",
        "单场累计已满" => "MAX_MARKET_CAP",
        "同时持仓已满" => "MAX_MARKETS_CAP",
        "当日亏损额度不足" => "DAILY_LOSS_CAP",
        "下单金额为 0" => "ZERO_BUDGET",
        _ => "RISK_LIMIT",
    }
}

struct BookMissDiag {
    cause: &'static str,
    note: String,
    best_ask: Option<Amount>,
    fillable_cash: Amount,
    can_wait: bool,
    diag: DecisionDiag,
}

enum BuyAttempt {
    Done(Decision),
    BookMiss(BookMissDiag),
}

fn format_wallet_daily_cap_detail(
    today_loss: Amount,
    wallet_open_risk: Amount,
    amount: Amount,
    cap: Amount,
    with_fee: bool,
) -> String {
    let label = if with_fee { "本单含费" } else { "本单" };
    if wallet_open_risk > ZERO {
        format!(
            "该钱包今日已亏 {} U + 在途风险 {} U + {label} {} U 超过独立上限 {} U",
            short(today_loss),
            short(wallet_open_risk),
            short(amount),
            short(cap)
        )
    } else {
        format!(
            "该钱包今日已亏 {} U + {label} {} U 超过独立上限 {} U",
            short(today_loss),
            short(amount),
            short(cap)
        )
    }
}

#[allow(clippy::too_many_arguments)]
fn diagnose_buy_book_miss(
    m: &Market,
    book: &Book,
    dir: Direction,
    total_cash: Amount,
    total_qty: Amount,
    vwap: Amount,
    raw_vwap: Amount,
    recovered_vwap: Option<Amount>,
    eff_ratio: Option<Amount>,
    eff_chase: Amount,
    wallet_max_price: Amount,
    chase_limit: Amount,
    limit: Amount,
    planned_budget: Amount,
    share_cap: Option<Amount>,
    q: &orders::Quote,
    fee_exceeds: bool,
    risk: &Risk,
    fill_time: i64,
    now_ms: i64,
) -> Result<BookMissDiag> {
    let levels = book.levels(dir, Side::Buy)?;
    let best_ask = levels.first().map(|r| r.0);
    let next_ask = levels.get(1).map(|r| r.0);
    let precision_boundary_hit = !risk.exact_tick_recovery
        && recovered_vwap.is_some_and(|rec| {
            best_ask.is_some_and(|a| {
                a > limit
                    && rec
                        .plus(eff_chase)
                        .is_ok_and(|rec_lim| a <= rec_lim.min(wallet_max_price))
            })
        });
    let (cause_code, cause) = if best_ask.is_none() {
        ("EMPTY_BOOK", "卖盘为空")
    } else if precision_boundary_hit {
        (
            "PRICE_PRECISION_BOUNDARY",
            "价格精度边界（原均价差 1 wei，未开启精确档位还原）",
        )
    } else if best_ask.is_some_and(|a| a > limit) {
        if wallet_max_price < chase_limit {
            ("BEST_ASK_OVER_MAX_PRICE", "当前卖价超过最高买价上限")
        } else {
            ("BEST_ASK_OVER_CHASE_LIMIT", "当前卖价超过追价上限")
        }
    } else if planned_budget < m.min_value {
        ("BELOW_MIN_VALUE", "预算低于起订额")
    } else if q.qty == ZERO {
        ("ZERO_FILLABLE_QTY", "限价内可买份额为 0")
    } else if q.cash < m.min_value {
        ("BELOW_MIN_VALUE", "限价内可买金额低于起订额")
    } else if q.qty < m.min_qty {
        ("BELOW_MIN_QTY", "限价内可买份额低于起订量")
    } else if fee_exceeds {
        ("FEE_EXCEEDS_SHARES", "手续费超过可得份额")
    } else {
        ("INSUFFICIENT_DEPTH", "限价内盘口深度不足")
    };
    let ask_desc = match best_ask {
        Some(ask) if ask > limit => {
            let ask_m = round_milli(ask);
            let lim_m = round_milli(limit);
            let tick_hint = if m.tick() > 0 && ask.saturating_sub(limit).0 <= m.tick() {
                "，仅差 1 档"
            } else {
                ""
            };
            if ask_m > lim_m {
                format!(
                    "当前卖一 {}（超限 +{}{tick_hint}）",
                    format_milli(ask_m),
                    format_milli(ask_m - lim_m)
                )
            } else {
                format!("当前卖一 {}（略超限{tick_hint}）", format_milli(ask_m))
            }
        }
        Some(ask) => format!("当前卖一 {}", price(ask)),
        None => "当前卖盘为空".to_owned(),
    };
    let mut coverage_pct = None;
    let shrink_hint = if q.cash > ZERO && !q.full && planned_budget > ZERO {
        let ratio_opt = match share_cap {
            Some(cap) if cap > ZERO => q
                .qty
                .ratio(ONE, cap)
                .ok()
                .zip(q.cash.ratio(ONE, planned_budget).ok())
                .map(|(rq, rc)| rq.max(rc)),
            _ => q.cash.ratio(ONE, planned_budget).ok(),
        };
        if let Some(pct_ratio) = ratio_opt {
            let fill_pct = crate::risk::format_pct(pct_ratio);
            coverage_pct = Some(fill_pct.clone());
            if risk.dynamic_shrink {
                format!(
                    "（仅 {fill_pct}，低于缩单阈值 {}）",
                    crate::risk::format_pct(risk.effective_min_fill_ratio())
                )
            } else {
                format!("（占预算 {fill_pct}，未开启缩单）")
            }
        } else {
            String::new()
        }
    } else {
        if q.cash == ZERO {
            coverage_pct = Some("0%".to_owned());
        }
        String::new()
    };
    let note = format!(
        "{cause}｜目标均价 {}，限价 {}（追价 +{}，最高买价 {}），{ask_desc}，限价内可买 {} / {} U{shrink_hint}，已提交订单：否",
        price(vwap),
        price(limit),
        price(eff_chase),
        price(wallet_max_price),
        short(q.cash),
        short(planned_budget),
    );
    let can_wait = planned_budget >= m.min_value && !fee_exceeds;
    let tick = m.tick();
    let max_exec_tick = (tick > 0).then(|| Amount((limit.0 / tick) * tick));
    let diag = DecisionDiag {
        cause_code: cause_code.to_owned(),
        cause_cn: cause.to_owned(),
        target_cash: Some(total_cash),
        target_qty: Some(total_qty),
        raw_vwap: Some(raw_vwap),
        recovered_vwap,
        tick_recovery_applied: risk.exact_tick_recovery && recovered_vwap.is_some(),
        precision_boundary_hit,
        ratio: eff_ratio,
        planned_budget: Some(planned_budget),
        max_price: Some(wallet_max_price),
        chase: Some(eff_chase),
        strict_limit: Some(limit),
        tick: Some(Amount(tick)),
        max_exec_tick,
        best_ask,
        next_ask,
        fillable_cash: Some(q.cash),
        fillable_qty: Some(q.qty),
        coverage_pct,
        book_age_ms: Some((now_ms - book.time).max(0)),
        signal_lag_ms: Some((now_ms - fill_time).max(0)),
        submitted: false,
        final_status: Some("NOT_SUBMITTED".to_owned()),
        recorded_ms: now_ms,
        waited_ms: None,
        wait_resolved_ms: None,
        ..Default::default()
    };
    Ok(BookMissDiag {
        cause,
        note,
        best_ask,
        fillable_cash: q.cash,
        can_wait,
        diag,
    })
}

fn format_price_comparison(target_vwap: Amount, our_avg: Amount) -> String {
    let tm = round_milli(target_vwap);
    let om = round_milli(our_avg);
    let gap = match om.cmp(&tm) {
        std::cmp::Ordering::Less => format!("（便宜 {}）", format_milli(tm - om)),
        std::cmp::Ordering::Greater => format!("（贵 {}）", format_milli(om - tm)),
        std::cmp::Ordering::Equal => "（同价）".to_owned(),
    };
    format!(
        "目标均价 {}，我方均价 {}{gap}",
        format_milli(tm),
        format_milli(om)
    )
}

fn format_intent_alert_extra(
    c: &Connection,
    cfg: &Config,
    i: &Intent,
    now_ms: i64,
    live: bool,
) -> Result<String> {
    let mut tags = Vec::new();
    if let Some(ref s) = i.sizing {
        tags.push(format!("方式：{s}"));
    }
    tags.push(format!("预算 {} U", short(i.requested)));
    if i.is_add {
        if i.same_order_partial {
            tags.push("同笔拆单增量同步".to_owned());
        } else {
            tags.push("同向加仓".to_owned());
        }
    }
    if let Some(d) = i.net_desired_qty {
        tags.push(format!("目标理想持仓 {} 份", short(d)));
    }
    if i.net_catchup_shares > ZERO {
        tags.push(format!("含漏单补齐 {} 份", short(i.net_catchup_shares)));
    }
    if i.shrunk {
        tags.push("已动态缩单".to_owned());
    }
    if i.requote_attempt > 0 {
        tags.push("零成交重报".to_owned());
    }
    if let Some(ms) = i.waited_ms {
        tags.push(format!("等待回落 {ms}ms 后触发"));
    }
    let meta_line = tags.join(" · ");
    if live {
        if i.side == Side::Buy {
            let book_line = i
                .submit_book
                .as_ref()
                .map(|sb| {
                    format!(
                        "\n提交前盘口：卖一 {}，最差 {}，限价内深度 {} U（盘口龄 {}ms）",
                        price(sb.best_price),
                        price(sb.worst_price),
                        short(sb.depth_cash),
                        sb.book_age_ms
                    )
                })
                .unwrap_or_default();
            return Ok(format!(
                "实盘意图已记录，尚未确认成交\n订单 {}\n{meta_line}\n目标均价 {}，限价 {}，预计均价 {}{book_line}",
                i.hash,
                price(i.vwap),
                price(i.limit),
                price(i.expected.avg),
            ));
        }
        return Ok(format!("实盘意图已记录，尚未确认成交\n订单 {}", i.hash));
    }
    let portfolio = Portfolio::load(c, cfg, now_ms)?;
    let pf = portfolio.summary();
    if i.side == Side::Buy {
        let our_avg = i
            .filled
            .cash
            .ratio(ONE, i.filled.qty)
            .unwrap_or(i.expected.avg);
        let cmp = format_price_comparison(i.vwap, our_avg);
        let (fee_text, net_shares) = if i.fee_in_cash {
            (format!("{} U", short(i.filled.fee_asset)), i.filled.qty)
        } else {
            (
                format!("{} 份", short(i.filled.fee_asset)),
                i.filled.qty.saturating_sub(i.filled.fee_asset),
            )
        };
        let share_ratio = if i.net_desired_qty.is_some() {
            let our_total_net = portfolio
                .find_open_for(&i.market, &i.leader)
                .filter(|(_, p)| p.dir == i.dir)
                .map_or(net_shares, |(_, p)| p.qty)
                .max(net_shares);
            let target_total_net = i
                .net_target_after
                .filter(|&v| v > ZERO)
                .unwrap_or(i.target_qty);
            if target_total_net > ZERO {
                our_total_net
                    .ratio(ONE, target_total_net)
                    .ok()
                    .map(|r| format!("（占目标净持仓 {}）", crate::risk::format_pct(r)))
                    .unwrap_or_default()
            } else {
                String::new()
            }
        } else if i.target_qty > ZERO {
            i.filled
                .qty
                .ratio(ONE, i.target_qty)
                .ok()
                .map(|r| format!("（占目标份额 {}）", crate::risk::format_pct(r)))
                .unwrap_or_default()
        } else {
            String::new()
        };
        Ok(format!(
            "模拟成交 {} 份{share_ratio}，花 {} U，费用 {fee_text}，净持 {} 份\n{meta_line}\n{cmp}\n{pf}",
            short(i.filled.qty),
            short(i.filled.cash),
            short(net_shares),
        ))
    } else {
        Ok(format!(
            "模拟成交 {} 份，均价 {}，费用 {} U\n{pf}",
            i.filled.qty,
            price(i.expected.avg),
            i.expected.fee,
        ))
    }
}

/// Emits a deduplicated informational `反向持仓提醒` alert when `market` currently holds
/// BOTH UP (`U`) and DOWN (`D`) open strategy positions across independent followed wallets.
/// Never cancels, blocks, or modifies any wallet's independent execution.
pub fn maybe_emit_hedge_alert(c: &Connection, cfg: &Config, market: &str, time: i64) -> Result<()> {
    let portfolio = Portfolio::load(c, cfg, time)?;
    let Some(h) = portfolio.hedges().into_iter().find(|x| x.market == market) else {
        return Ok(());
    };
    let fmt_leaders = |list: &[String]| -> Result<String> {
        let mut names = Vec::with_capacity(list.len());
        for w in list {
            names.push(crate::monitor::display_name(c, w)?);
        }
        Ok(names.join("、"))
    };
    let up_names = fmt_leaders(&h.up_leaders)?;
    let down_names = fmt_leaders(&h.down_leaders)?;
    let up_pnl = crate::review::money(h.if_up_wins_wei);
    let down_pnl = crate::review::money(h.if_down_wins_wei);
    let title = if h.guaranteed_loss {
        format!("市场 {market} 存在反向持仓 ⚠️ 双边结算均亏损")
    } else {
        format!("市场 {market} 存在反向持仓（仅提醒，不干预独立跟单）")
    };
    let mut body = format!(
        "{title}\n买涨：{up_names} · {} 份，成本 {} U\n买跌：{down_names} · {} 份，成本 {} U\n对冲配对：{} 份 · 合并总成本 {} U\n估算盈亏：若涨胜 {up_pnl} U｜若跌胜 {down_pnl} U",
        short(h.up_qty),
        short(h.up_cost),
        short(h.down_qty),
        short(h.down_cost),
        short(h.paired_qty),
        short(h.total_cost),
    );
    if h.guaranteed_loss {
        body.push_str(
            "\n提示：合并成本高于任一方向兑付，无论涨跌均预计亏损（仅供参考，不自动撤单或减仓）。",
        );
    }
    let alert_id = format!("hedge:{market}:{}:{}", h.up_qty.0, h.down_qty.0);
    db::emit(c, &alert_id, "反向持仓提醒", time, &body)?;
    Ok(())
}

/// Finds the highest valid market tick `p <= upper_limit` whose fee-inclusive unit cost on `m`
/// does not exceed `pos_basis / pos_qty` (exact U256 cross-product, BUG 19). Returns `ZERO` if
/// even the lowest positive tick exceeds `pos_basis / pos_qty`.
fn max_fee_inclusive_add_tick(
    m: &Market,
    upper_limit: Amount,
    pos_basis: Amount,
    pos_qty: Amount,
) -> Result<Amount> {
    let tick = m.tick();
    if tick == 0 || pos_qty == ZERO || pos_basis == ZERO {
        return Ok(ZERO);
    }
    let cur_avg = pos_basis.ratio(ONE, pos_qty)?;
    let cap = upper_limit.min(cur_avg);
    let max_tick_u = ONE.0.saturating_sub(tick) / tick;
    let hi_ticks = (cap.0 / tick).min(max_tick_u.max(1));
    if hi_ticks == 0 {
        return Ok(ZERO);
    }
    let fits = |ticks: u128| -> Result<bool> {
        let p = Amount(ticks * tick);
        if p == ZERO || p > ONE {
            return Ok(false);
        }
        let mut rate = ONE.ratio(Amount(m.fee_rate_bps as u128), Amount(10_000))?;
        for _ in 0..m.fee_exponent {
            let comp = ONE.saturating_sub(p);
            rate = rate.ceil_ratio(p, ONE)?.ceil_ratio(comp, ONE)?;
        }
        if m.protocol == crate::protocol::Protocol::Predict {
            let eff_cost = p.plus(rate)?;
            Ok(
                ethnum::U256::from(eff_cost.0) * ethnum::U256::from(pos_qty.0)
                    <= ethnum::U256::from(pos_basis.0) * ethnum::U256::from(ONE.0),
            )
        } else if m.fee_exponent == 0 {
            let net = ONE.saturating_sub(rate);
            Ok(net > ZERO
                && ethnum::U256::from(p.0) * ethnum::U256::from(pos_qty.0)
                    <= ethnum::U256::from(pos_basis.0) * ethnum::U256::from(net.0))
        } else {
            let recv_fee = rate.ceil_ratio(ONE, p)?;
            let net = ONE.saturating_sub(recv_fee);
            Ok(net > ZERO
                && ethnum::U256::from(p.0) * ethnum::U256::from(pos_qty.0)
                    <= ethnum::U256::from(pos_basis.0) * ethnum::U256::from(net.0))
        }
    };
    if !fits(1)? {
        return Ok(ZERO);
    }
    let mut lo = 1u128;
    let mut hi = hi_ticks;
    while lo < hi {
        let mid = lo + (hi - lo).div_ceil(2);
        if fits(mid)? {
            lo = mid;
        } else {
            hi = mid - 1;
        }
    }
    Ok(Amount(lo * tick))
}

/// Realtime BUY skip reasons after crossing the entry trigger: real followable signals that
/// failed to open a position, unlike routine noise (passive fills, below trigger, watch-only)
/// or pre-trigger market-wide blocks (frozen/untradable) that can repeat on every fill.
fn is_missed_buy_trigger(reason: &str) -> bool {
    matches!(
        reason,
        "深度、限价或起订量"
            | "资金或风控限额"
            | "钱包余额不足"
            | "策略现金不足"
            | "单笔金额超限"
            | "单场累计已满"
            | "单钱包单场累计已满"
            | "同时持仓已满"
            | "当日亏损额度不足"
            | "下单金额为 0"
            | "钱包连亏冷却中"
            | "单钱包日亏损已满"
            | "执行钱包未就绪或签名保护不满足"
            | "盘口过期"
            | "已暂停开仓"
            | "有未完成订单"
            | "买入信号过期"
            | "临近收盘"
            | "目标双边持仓"
            | "等待期间目标已减仓"
            | "集群去重或反手次数已满"
            | "旧仓未确认平仓"
            | "意图已被占用"
    )
}
