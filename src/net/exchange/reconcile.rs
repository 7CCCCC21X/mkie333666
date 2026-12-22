//! Durable dispatch and hash-based reconciliation. A successful POST is never a fill.
use super::{
    Exchange, Plan, State, Submission,
    signing::size_step,
    venue::{CancelOutcome, NotSent, VenueHttpError},
};
use crate::{
    config::{Config, PREDICT_EXCHANGE},
    db, follow,
    net::{Network, chain::Head},
    orders::{self, Intent, Portfolio, Receipt, Status},
    protocol::{FILLED, Log, Market, ORDERS_MATCHED, Protocol, Side, scalar, topic_address},
    units::*,
};
use anyhow::{Context, Result, bail, ensure};
use ethnum::U256;
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::time::sleep;

/// A block whose time equals the signed expiration can still fill the order. Settling
/// an unanswered order waits for a checkpoint this many seconds past it.
const EXPIRY_MARGIN_S: i64 = 30;
/// A market order is matched or killed as soon as it reaches the book. It may still show
/// as open this long after that, while the venue updates the order.
const OPEN_GRACE_MS: i64 = 3000;
/// The longest hold taken from the venue's answer. Its clock is not ours, and a hold far
/// ahead would keep a resting order from being removed.
const HOLD_MAX_MS: i64 = 10_000;

/// Whether an order that shows as open has had its time to reach the book and match. Until
/// then, open is how the venue shows an order waiting out the market's speed bump.
fn rests(sent: i64, locked_until: Option<i64>, t: i64) -> bool {
    let reached = locked_until
        .unwrap_or(sent)
        .clamp(sent, sent.saturating_add(HOLD_MAX_MS));
    t >= reached.saturating_add(OPEN_GRACE_MS)
}

#[derive(Serialize, Deserialize, Default)]
struct Evidence {
    checkpoint: Option<Head>,
    receipt: Receipt,
}
struct Job {
    hash: String,
    submission: Submission,
    intent: Intent,
    send: bool,
}
fn status_cn(status: Status, buy: bool) -> &'static str {
    match status {
        Status::Filled => "已成交",
        Status::PartialCancelled => "部分成交，其余已撤",
        Status::Cancelled if buy => "未买上（已作废）",
        Status::Cancelled => "未成交（已作废）",
        Status::Failed if buy => "未买上（失败）",
        Status::Failed => "失败",
        Status::Pending => "待成交",
        Status::Unknown => "状态未知",
    }
}

#[cfg(test)]
fn allowed(c: &Connection, i: &Intent, sub: &Submission, t: i64) -> Result<bool> {
    allowed_with_cfg(c, None, i, sub, t)
}

fn allowed_with_cfg(
    c: &Connection,
    cfg: Option<&Config>,
    i: &Intent,
    sub: &Submission,
    t: i64,
) -> Result<bool> {
    // Verify execution lease ownership right before sending (C03/A03).
    if let Some(lid) = sub.lease_id.as_deref()
        && !db::verify_exec_lease(c, lid, t)?
    {
        return Ok(false);
    }
    // The list in force when the order goes out. Every live start stores one.
    let listed = follow::has(c, &i.leader)?.unwrap_or(false);
    let base_ok = (sub.created..=sub.expires).contains(&t)
        && db::flag(c, "live")?
        && !db::flag(c, "reconcile_only")?
        && !db::flag(c, "emergency")?
        && !db::flag(c, "reorg")?
        && !db::flag(c, &format!("lock:{}", i.market))?
        && db::flag(c, "wallet_ready")?
        // An exit only reduces a position the engine opened after an allowed account.
        && (listed || !sub.plan.buy)
        && (!sub.plan.buy || !db::flag(c, "pause")?);
    if !base_ok {
        return Ok(false);
    }
    if !sub.plan.buy {
        return Ok(true);
    }
    // A03: Re-check live BUY safety invariants right before signing/sending so changes
    // arriving during JWT auth or scheduling can never send a stale/oversized BUY.
    if follow::is_muted(c, &i.leader)? {
        return Ok(false);
    }
    let tgt = db::get::<crate::engine::Target>(c, &format!("target:{}:{}", i.market, i.leader))?
        .unwrap_or_default();
    // The engine's own rule for a second side. A rest below the smallest position, left by
    // the trader's order rounding on the side they sold out of, is not one: refusing it here
    // voided a buy the engine had just accepted and paused opening over it.
    if tgt.get(i.dir.opposite()) >= sub.market.leftover() {
        return Ok(false);
    }
    if let Some(prev_t) = sub.target_qty_at_reserve
        && tgt.get(i.dir) < prev_t
    {
        return Ok(false);
    }
    let if_key = orders::in_flight_buy_sell_key(&i.market, &i.leader, i.dir);
    if db::get::<orders::InFlightBuySell>(c, &if_key)?.is_some() {
        return Ok(false);
    }
    let recent_sell: bool = c
        .prepare_cached(
            "SELECT EXISTS(SELECT 1 FROM decisions WHERE market=?1 AND wallet=?2 AND side='SELL' AND outcome=?3 AND decided_ms>=?4)",
        )?
        .query_row(
            params![i.market, i.leader, i.dir.to_string(), sub.created],
            |r| r.get(0),
        )?;
    if recent_sell {
        return Ok(false);
    }
    let live_risk = match cfg {
        Some(c_cfg) => Some(crate::risk::Risk::load(c, c_cfg)?),
        None => db::get::<crate::risk::Risk>(c, "risk")?,
    };
    if let Some(risk) = live_risk {
        let rules = crate::risk::wallet_rules(c)?;
        let rule = rules.get(&i.leader);
        let eff_max_price = match cfg {
            Some(c_cfg) => risk.effective_max_price_for(c_cfg, rule),
            None => {
                let g = risk.max_price.unwrap_or(ONE);
                rule.and_then(|r| r.max_price).map_or(g, |w| w.min(g))
            }
        };
        if sub.plan.price > eff_max_price {
            return Ok(false);
        }
        let mut eff_max_order = risk.effective_max_order_for(rule);
        if i.is_add && risk.add_max_order > ZERO {
            eff_max_order = eff_max_order.min(risk.add_max_order);
        }
        if t < sub.market.start {
            if !risk.allow_pre_round || (i.is_add && !risk.pre_round_allow_add) {
                return Ok(false);
            }
            if risk.pre_round_max_order > ZERO {
                eff_max_order = eff_max_order.min(risk.pre_round_max_order);
            }
        }
        if sub.plan.maker > eff_max_order {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Synchronizes `exit_gap:{pk}` after ANY live SELL terminal/abort path (claim void, dispatch
/// void, not_sent, unanswered, or poll) so a manual resume can never reopen or add on top of
/// an unclosed sell shortfall (B09).
fn sync_sell_exit_gap(
    c: &Connection,
    cfg: &Config,
    current: &Intent,
    status: Status,
    expected_amount: Amount,
    t: i64,
    reason_override: Option<&str>,
) -> Result<()> {
    if current.side != Side::Sell {
        return Ok(());
    }
    let pf_after = Portfolio::load(c, cfg, t)?;
    let (pk, actual_qty) = pf_after
        .find_open_for(&current.market, &current.leader)
        .map(|(k, p)| (k, p.qty))
        .unwrap_or_else(|| {
            let k = pf_after
                .find_key(&current.market, &current.leader)
                .unwrap_or_else(|| current.market.clone());
            (k, ZERO)
        });
    let ideal = db::get::<Amount>(c, &format!("ideal_goal:{pk}:{}", current.dir))?
        .or(db::get::<Amount>(c, &format!("goal:{pk}:{}", current.dir))?)
        .unwrap_or(ZERO);
    let gkey = format!("exit_gap:{pk}");
    let is_missed = missed_exit(status, current.requested, expected_amount);
    let gap_dust = size_step(current.requested);
    if actual_qty > ideal && (is_missed || actual_qty.saturating_sub(ideal).0 >= gap_dust) {
        let target_after =
            crate::engine::Engine::target_qty(c, &current.market, &current.leader, current.dir)?
                .unwrap_or(ZERO);
        let reason = reason_override.map(str::to_owned).unwrap_or_else(|| {
            if is_missed {
                "实盘跟卖未完全成交，存在余仓差额，请核对".to_owned()
            } else {
                "历史漏卖后仍有余仓差额，请核对".to_owned()
            }
        });
        db::put(
            c,
            &gkey,
            &crate::engine::ExitGap {
                market: current.market.clone(),
                leader: current.leader.clone(),
                dir: current.dir,
                actual_qty,
                ideal_qty: ideal,
                gap_qty: actual_qty.minus(ideal)?,
                target_before: ZERO,
                target_after,
                reason,
                fill_id: current.source.clone(),
                time: t,
            },
        )?;
    } else {
        c.execute("DELETE FROM kv WHERE key=?", [gkey])?;
    }
    Ok(())
}

/// Checks whether a chain receipt's fee violates the market's fee schedule or `intent.fee_hold`
/// (B13). Returns `Some((reason, blocks_reconcile))` where `blocks_reconcile == true` means
/// `orders::reconcile` would reject or corrupt the ledger (`fee >= qty` on Legacy BUY or
/// `fee >= cash` on SELL / Predict v2 BUY).
fn abnormal_fee_check(
    m: &Market,
    plan: &Plan,
    current: &Intent,
    r: &Receipt,
) -> Result<Option<(String, bool)>> {
    if r.qty == ZERO || r.fee_asset == ZERO {
        return Ok(None);
    }
    let slack = Amount(1_000_000_000_000);
    if current.side == Side::Buy && current.fee_in_cash {
        let max_v2 = crate::protocol::predict_max_fee(m, plan.maker, plan.taker)?
            .max(current.fee_hold)
            .plus(slack)?;
        if r.fee_asset >= r.cash {
            return Ok(Some((
                format!(
                    "Predict v2 买入异常手续费：实扣 {} U >= 成交本金 {} U（最大预占 {} U）",
                    short(r.fee_asset),
                    short(r.cash),
                    short(max_v2)
                ),
                true,
            )));
        }
        if r.fee_asset > max_v2 {
            return Ok(Some((
                format!(
                    "Predict v2 买入异常手续费：实扣 {} U 超过最大允许上限 {} U",
                    short(r.fee_asset),
                    short(max_v2)
                ),
                false,
            )));
        }
    } else if current.side == Side::Buy {
        let max_shares = r
            .qty
            .ceil_ratio(Amount(u128::from(m.fee_rate_bps)), Amount(10_000))?
            .plus(slack)?;
        if r.fee_asset >= r.qty {
            return Ok(Some((
                format!(
                    "Legacy 买入异常手续费：扣费份额 {} >= 成交份额 {}",
                    short(r.fee_asset),
                    short(r.qty)
                ),
                true,
            )));
        }
        if r.fee_asset > max_shares {
            return Ok(Some((
                format!(
                    "Legacy 买入异常手续费：扣费份额 {} 超过费率上限 {}（{} bps）",
                    short(r.fee_asset),
                    short(max_shares),
                    m.fee_rate_bps
                ),
                false,
            )));
        }
    } else {
        let max_sell_fee = if m.protocol == Protocol::Predict {
            crate::protocol::predict_max_fee(m, r.cash, r.qty)?.plus(slack)?
        } else {
            r.cash
                .ceil_ratio(Amount(u128::from(m.fee_rate_bps)), Amount(10_000))?
                .max(
                    r.qty
                        .ceil_ratio(Amount(u128::from(m.fee_rate_bps)), Amount(10_000))?,
                )
                .plus(slack)?
        };
        if r.fee_asset >= r.cash {
            return Ok(Some((
                format!(
                    "卖出异常手续费：扣费 {} U >= 成交额 {} U",
                    short(r.fee_asset),
                    short(r.cash)
                ),
                true,
            )));
        }
        if r.fee_asset > max_sell_fee {
            return Ok(Some((
                format!(
                    "卖出异常手续费：扣费 {} U 超过费率上限 {} U（{} bps）",
                    short(r.fee_asset),
                    short(max_sell_fee),
                    m.fee_rate_bps
                ),
                false,
            )));
        }
    }
    Ok(None)
}

/// Persists market lock, global pause, audit row, and operator alert for an abnormal fee
/// inside the caller's committed SQLite transaction so the alert is never rolled back (B13).
/// Returns `true` if `orders::reconcile` must be bypassed (intent marked `Status::Unknown`).
#[allow(clippy::too_many_arguments)]
fn record_abnormal_fee_if_any(
    c: &Connection,
    cfg: &Config,
    m: &Market,
    plan: &Plan,
    current: &Intent,
    hash: &str,
    r: &Receipt,
    t: i64,
) -> Result<bool> {
    let Some((why, blocks_reconcile)) = abnormal_fee_check(m, plan, current, r)? else {
        return Ok(false);
    };
    let detail = format!(
        "市场 {} · 订单 {hash} · {}{}\n{why}",
        current.market,
        current.side.cn(),
        current.dir.cn()
    );
    db::lock_with(c, &current.market, "订单手续费异常，需先核对", &why)?;
    db::pause(c, &format!("abnormal_fee:{hash}"), &detail)?;
    db::audit(
        c,
        "abnormal_fee",
        serde_json::json!({
            "market": current.market,
            "hash": hash,
            "side": format!("{:?}", current.side),
            "fee_in_cash": current.fee_in_cash,
            "fee_hold": current.fee_hold,
            "fee_asset": r.fee_asset,
            "qty": r.qty,
            "cash": r.cash,
            "blocks_reconcile": blocks_reconcile,
            "reason": why,
        }),
    )?;
    db::emit(
        c,
        &format!("abnormal_fee:{hash}:{}", r.fee_asset.0),
        "异常手续费告警",
        t,
        &detail,
    )?;
    if blocks_reconcile {
        orders::reconcile(c, cfg, hash, Status::Unknown, current.filled.clone(), t)?;
        Intent::update_lifecycle(
            c,
            hash,
            None,
            Some("ABNORMAL_FEE".into()),
            Some(why),
            Some("RECONCILE".into()),
        )?;
        db::put(c, "funds_ready", &false)?;
        return Ok(true);
    }
    Ok(false)
}

fn funds_ok_for(
    c: &Connection,
    cfg: &Config,
    i: &Intent,
    sub: &Submission,
    t: i64,
) -> Result<bool> {
    let Some(state) = db::get::<State>(c, &format!("funds:{}", i.market))? else {
        return Ok(false);
    };
    let fresh = (-CLOCK_SKEW_MS..=cfg.reconcile_ms.min(10_000)).contains(&(t - state.time));
    if !fresh || !state.can_sell || state.nonce != sub.plan.nonce {
        return Ok(false);
    }
    if sub.plan.buy {
        let required_cash = sub.plan.maker.plus(i.fee_hold)?;
        Ok(db::flag(c, "funds_ready")?
            && state.orders_clear
            && state.cash >= required_cash
            && state.allowance >= required_cash)
    } else {
        // A protective SELL exit must not be blocked merely because an unrelated manual order
        // set `orders_clear = false`, YET must verify on-chain balance covers ALL open strategy
        // sub-positions on `(market, dir)` so one wallet's exit can never consume another wallet's shares (BUG 10).
        let available = match i.dir {
            crate::protocol::Direction::U => state.up,
            crate::protocol::Direction::D => state.down,
        };
        let pf = crate::orders::Portfolio::load(c, cfg, t)?;
        let (tot_u, tot_d) = pf.market_dir_totals(&i.market);
        let need_all = match i.dir {
            crate::protocol::Direction::U => tot_u,
            crate::protocol::Direction::D => tot_d,
        };
        let required = need_all.max(sub.plan.amount);
        if available < required {
            if available < need_all {
                let newer = db::get::<u64>(c, &format!("proof_height:{}", i.market))?
                    .is_some_and(|n| n > state.height);
                if !newer {
                    db::lock(
                        c,
                        &i.market,
                        "发单前核对：本人链上可卖份额低于全部策略子仓合计，已暂停该市场",
                    )?;
                }
            }
            return Ok(false);
        }
        Ok(true)
    }
}

fn claim_all_and_voided(
    c: &Connection,
    cfg: &Config,
    time: i64,
) -> Result<(Vec<Job>, Vec<String>)> {
    // Polled every few seconds. A plain `ORDER BY rowid` makes SQLite walk the whole
    // table in that order. The plus sign lets it read the partial index, which holds
    // only the few unresolved orders, and sort those.
    let mut stmt = c.prepare_cached(
        "SELECT hash FROM intents WHERE status IN ('UNKNOWN','PENDING') ORDER BY +rowid",
    )?;
    let hashes: Vec<String> = stmt
        .query_map([], |r| r.get::<_, String>(0))?
        .collect::<rusqlite::Result<_>>()?;
    let mut jobs = Vec::with_capacity(hashes.len());
    let mut voided_markets = Vec::new();
    for hash in hashes {
        let intent = Intent::by_hash(c, &hash)?.context("订单不存在")?;
        let sub = db::get::<Submission>(c, &format!("job:{hash}"))?.context("缺少订单意图")?;
        sub.market.validate()?;
        let p = &sub.plan;
        let protected = if p.buy {
            p.taker <= p.amount
                && p.maker <= p.taker.cost(intent.limit)?
                && p.maker >= sub.market.min_value
        } else {
            // A sell has no value minimum, only the size minimum checked below.
            p.maker == p.amount && p.taker >= p.maker.ceil_ratio(intent.limit, ONE)?
        };
        ensure!(
            protected
                && p.price == intent.expected.avg
                && p.price > ZERO
                && p.price <= ONE
                && p.amount >= sub.market.min_qty
                && p.maker > ZERO
                && p.taker > ZERO
                && p.protocol == sub.market.protocol
                && sub.plan.hash()? == hash
                && sub.market.id == intent.market
                && sub.market.exchange == sub.plan.exchange
                && sub.market.tokens.get(&sub.plan.token) == Some(&intent.dir)
                && sub.plan.buy == (intent.side == Side::Buy)
                && sub.plan.amount == intent.expected.qty
                && sub.plan.maker <= intent.requested
                && sub.plan.fee_rate_bps == sub.market.fee_rate_bps
                && db::get::<String>(c, "executor")?.as_deref() == Some(&sub.plan.wallet),
            "持久化订单与授权不匹配"
        );
        // The send marker is committed right before the request leaves, in the transaction
        // that makes the last checks. An order without it was never sent, even if an error
        // marked it unknown, so it can be voided. Claiming it writes nothing.
        let send = sub.attempted.is_none();
        if send
            && (intent.status != Status::Pending
                || !allowed_with_cfg(c, Some(cfg), &intent, &sub, time)?
                || !funds_ok_for(c, cfg, &intent, &sub, time)?)
        {
            orders::reconcile(c, cfg, &hash, Status::Cancelled, Receipt::default(), time)?;
            sync_sell_exit_gap(
                c,
                cfg,
                &intent,
                Status::Cancelled,
                p.amount,
                time,
                Some("实盘跟卖提交前作废，存在未平余仓，请核对"),
            )?;
            Intent::update_meta(c, &hash, Some("VOID_BEFORE_SEND".into()), None, None, None)?;
            Intent::update_lifecycle(
                c,
                &hash,
                None,
                Some("VOID_BEFORE_SEND".into()),
                Some("保护状态变化或信号已过期，提交前已作废".into()),
                Some("PREFLIGHT".into()),
            )?;
            let leader = crate::monitor::display_name(c, &intent.leader)?;
            let action = if p.buy { "未买上，" } else { "" };
            db::pause(
                c,
                &hash,
                &format!(
                    "市场 {} · 跟随 {leader} · {}{} · {action}保护状态变化或信号已过期，提交前已作废",
                    intent.market,
                    intent.side.cn(),
                    intent.dir.cn()
                ),
            )?;
            if !voided_markets.iter().any(|m| m == &intent.market) {
                voided_markets.push(intent.market.clone());
            }
            continue;
        }
        jobs.push(Job {
            hash,
            submission: sub,
            intent,
            send,
        });
    }
    // Always dispatch protective SELL exits before BUYs or already-sent polls so a stuck
    // `UNKNOWN` order on another market can never starve an urgent exit.
    jobs.sort_by_key(|j| match (j.send, j.submission.plan.buy) {
        (true, false) => 0u8,
        (true, true) => 1u8,
        (false, _) => 2u8,
    });
    Ok((jobs, voided_markets))
}

#[cfg(test)]
fn claim_all(c: &Connection, cfg: &Config, time: i64) -> Result<Vec<Job>> {
    Ok(claim_all_and_voided(c, cfg, time)?.0)
}

#[cfg(test)]
fn claim(c: &Connection, cfg: &Config, time: i64) -> Result<Option<Job>> {
    Ok(claim_all(c, cfg, time)?.into_iter().next())
}

/// Whether a failed step makes the order unknown, which stops opening until a person
/// checks it. A failed send does at once. A failed check of a sent order, such as one
/// lookup that timed out, does once the order has had the time a pending answer gets.
fn gives_up(job: &Job, time: i64, reconcile_ms: i64) -> bool {
    job.send
        || job
            .submission
            .attempted
            .is_none_or(|sent| time - sent > reconcile_ms)
}

fn verify_lookup(status: &Value, job: &Job) -> Result<(String, Amount)> {
    let p = &job.submission.plan;
    let max_qty = p.max_shares(job.submission.market.tick());
    match p.protocol {
        Protocol::Legacy => {
            let d = &status["order"];
            ensure!(
                scalar(&d["hash"])?.eq_ignore_ascii_case(&job.hash)
                    && address(&scalar(&d["maker"])?)? == p.wallet
                    && address(&scalar(&d["signer"])?)? == p.wallet
                    && scalar(&d["tokenId"])? == p.token
                    && scalar(&status["marketId"])? == job.intent.market
                    && scalar(&d["makerAmount"])? == p.maker.0.to_string()
                    && scalar(&d["takerAmount"])? == p.taker.0.to_string()
                    && d["side"] == u8::from(!p.buy)
                    && status["strategy"] == "MARKET",
                "订单查询与签名意图不符"
            );
        }
        Protocol::Predict => {
            let side_ok = match status["side"].as_str() {
                Some("BID") => p.buy,
                Some("ASK") => !p.buy,
                _ => false,
            };
            let tif_ok = matches!(status["timeInForce"].as_str(), Some("FOK" | "IOC"));
            ensure!(
                scalar(&status["hash"])?.eq_ignore_ascii_case(&job.hash)
                    && scalar(&status["positionId"])? == p.token
                    && scalar(&status["marketId"])? == job.intent.market
                    && side_ok
                    && tif_ok,
                "v2 订单查询与签名意图不符"
            );
        }
    }
    let qty = Amount::from_wei(&scalar(&status["amountFilled"])?)?;
    ensure!(qty <= max_qty, "查询份额大于签名目标");
    Ok((scalar(&status["status"])?, qty))
}
fn fold(log: &Log, job: &Job, r: &mut Receipt) -> Result<()> {
    let plan = &job.submission.plan;
    let fills = if log.is_orders_matched() {
        log.decode_all(&job.submission.market)?
            .into_iter()
            .filter(|f| f.hash == job.hash && f.wallet == plan.wallet)
            .collect::<Vec<_>>()
    } else {
        vec![log.decode(&job.submission.market)?]
    };
    ensure!(!fills.is_empty(), "本人成交证据缺失");
    for fill in fills {
        // Accept both taker and maker fills of our cryptographically matched order hash:
        // a resting or speed-bumped order filled mid-cancel may settle as maker on-chain.
        ensure!(
            fill.hash == job.hash
                && fill.wallet == plan.wallet
                && fill.side == job.intent.side
                && fill.dir == job.intent.dir,
            "本人成交证据不一致"
        );
        r.qty = r.qty.plus(fill.qty)?;
        r.cash = r.cash.plus(fill.cash)?;
        r.fee_asset = r.fee_asset.plus(fill.fee)?;
    }
    // Bound both cumulative spending and exchange rate by the signed integers.
    if plan.buy {
        ensure!(
            r.cash <= plan.maker && r.cash <= r.qty.ceil_ratio(plan.maker, plan.taker)?,
            "回执超过签名买入边界"
        );
    } else {
        ensure!(
            r.qty <= plan.maker && r.cash >= r.qty.ratio(plan.taker, plan.maker)?,
            "回执超过签名卖出边界"
        );
    }
    Ok(())
}
/// A finished sell that left shares the strategy meant to sell. Rounding the size to five
/// significant digits does not count: that rest stays in the position, or is written off
/// under 0.01 share. An order that did not fill, or a size cut by the book's depth, does.
fn missed_exit(status: Status, requested: Amount, sent: Amount) -> bool {
    status != Status::Filled || requested.saturating_sub(sent).0 >= size_step(requested)
}
/// `expected` is the most the order may fill and `least` the signed minimum. A sell gives
/// exactly its size. A buy spends its signed cost: with price improvement it can receive
/// more shares than planned (bounded by `max_shares`), and when the book moves within
/// slippage it gets fewer shares, never fewer than the signed minimum.
fn final_state(
    status: &str,
    remote: Amount,
    chain: Amount,
    expected: Amount,
    least: Amount,
) -> Result<Status> {
    ensure!(chain <= remote && remote <= expected, "回报与确认份额冲突");
    if chain != remote {
        return Ok(Status::Pending);
    }
    Ok(match status {
        "FILLED" if chain >= least && chain > ZERO => Status::Filled,
        "EXPIRED" | "INVALIDATED" | "CANCELLED" if chain > ZERO => Status::PartialCancelled,
        "EXPIRED" | "CANCELLED" => Status::Cancelled,
        "INVALIDATED" => Status::Failed,
        "OPEN" => Status::Pending,
        _ => bail!("未确认的订单状态"),
    })
}
impl Exchange {
    async fn evidence(&self, net: &Network, job: &Job) -> Result<Receipt> {
        let k = format!("proof:{}", job.hash);
        let key = k.clone();
        let mut e = net
            .db
            .run(move |c| Ok(db::get::<Evidence>(c, &key)?.unwrap_or_default()))
            .await?;
        let from = e
            .checkpoint
            .as_ref()
            .map_or(job.submission.from, |prev| prev.height);
        let Some(head) = net.db.run(|c| db::get::<Head>(c, "head")).await? else {
            bail!("尚无确认快照")
        };
        if let Some(prev) = &e.checkpoint
            && net.http.header(prev.height).await?.hash != prev.hash
        {
            net.reorg().await?;
            bail!("执行钱包确认高度重组")
        }
        if from >= head.height {
            return Ok(e.receipt);
        }
        let end = head.height.min(from + net.cfg.max_block_range);
        let last = net.http.header(end).await?;
        let rows = match job.submission.plan.protocol {
            Protocol::Legacy => {
                net.http
                    .logs(
                        from + 1,
                        end,
                        serde_json::json!(job.submission.plan.exchange),
                        serde_json::json!([
                            *FILLED,
                            job.hash,
                            topic_address(&job.submission.plan.wallet)
                        ]),
                    )
                    .await?
            }
            Protocol::Predict => {
                let all = net
                    .http
                    .logs(
                        from + 1,
                        end,
                        serde_json::json!(PREDICT_EXCHANGE),
                        serde_json::json!([*ORDERS_MATCHED]),
                    )
                    .await?;
                let mut matched = vec![];
                for l in all {
                    if l.removed {
                        net.reorg().await?;
                        bail!("执行日志重组");
                    }
                    // Never silently skip malformed or unknown-version OrdersMatched logs
                    // before advancing the evidence checkpoint (ORD-07).
                    let raw = l.raw_orders_matched()?;
                    if raw
                        .iter()
                        .any(|r| r.0 == job.hash && r.1 == job.submission.plan.wallet)
                    {
                        matched.push(l);
                    }
                }
                matched
            }
        };
        let mut logs = vec![];
        for mut l in rows {
            let (n, _) = l.order()?;
            ensure!(n > from && n <= end && !l.removed, "执行日志区块异常");
            let h = net.http.header(n).await?;
            if !l
                .block_hash
                .as_ref()
                .is_some_and(|s| s.eq_ignore_ascii_case(&h.hash))
            {
                net.reorg().await?;
                bail!("执行日志重组")
            }
            l.block_timestamp = Some(format!("0x{:x}", h.time / 1000));
            logs.push(l);
        }
        if net.http.header(end).await?.hash != last.hash
            || (end == head.height && head.hash != last.hash)
        {
            net.reorg().await?;
            bail!("执行确认高度变化")
        }
        let sub = job.submission.clone();
        let hash = job.hash.clone();
        let intent = job.intent.clone();
        net.db
            .atomic(move |c| {
                let j = Job {
                    hash,
                    submission: sub,
                    intent,
                    send: false,
                };
                let mut buy_fill_height = 0u64;
                for row in logs {
                    if db::raw(c, "own", &format!("{}:{}", j.hash, row.id()?), now(), &row)? {
                        let (blk, _) = row.order()?;
                        fold(&row, &j, &mut e.receipt)?;
                        if j.intent.side == Side::Buy && !j.intent.fee_in_cash {
                            buy_fill_height = buy_fill_height.max(blk);
                        }
                    }
                }
                let height = last.height;
                e.checkpoint = Some(last);
                db::put(c, &k, &e)?;
                // The wallet check reads shares at one block. A fill credited from a
                // later block is not in that reading yet: see `store_snapshot`.
                let mark = format!("proof_height:{}", j.intent.market);
                if db::get::<u64>(c, &mark)?.is_none_or(|n| n < height) {
                    db::put(c, &mark, &height)?;
                }
                // Dedicated BUY-only proof height keyed by order hash so SELLs, zero-fill polls,
                // or another wallet's buy in the same market never re-open or bump a fee-rebate window.
                if buy_fill_height > 0 {
                    let bmark = format!("buy_proof_height:{}", j.hash);
                    if db::get::<u64>(c, &bmark)?.is_none_or(|n| n < buy_fill_height) {
                        db::put(c, &bmark, &buy_fill_height)?;
                    }
                }
                Ok(e.receipt)
            })
            .await
    }
    async fn unknown(&self, net: &Network, h: &str) -> Result<()> {
        self.unknown_with_error(net, h, None, None).await
    }
    async fn unknown_with_error(
        &self,
        net: &Network,
        h: &str,
        error_code: Option<String>,
        error_message: Option<String>,
    ) -> Result<()> {
        let key = h.to_owned();
        let cfg = net.cfg.clone();
        net.db
            .atomic(move |c| {
                let i = Intent::by_hash(c, &key)?.context("缺少未决订单")?;
                if i.status == Status::Pending {
                    orders::reconcile(c, &cfg, &key, Status::Unknown, i.filled, now())?;
                }
                if error_code.is_some() || error_message.is_some() {
                    Intent::update_lifecycle(c, &key, None, error_code, error_message, None)?;
                }
                Ok(())
            })
            .await
    }
    async fn current_market(net: &Network, j: &Job) -> bool {
        let t = now();
        let cache = net.cache.read().await;
        let Some(m) = cache.markets.get(&j.intent.market) else {
            return false;
        };
        let mut terms = j.submission.market.clone();
        // valid_until is not serialized. Only fresh venue state may extend it.
        terms.valid_until = m.valid_until;
        if m != &terms || t > m.valid_until || !(m.trade_open()..m.end).contains(&t) {
            return false;
        }
        let Some(book) = cache.books.get(&m.id) else {
            return false;
        };
        if !(-CLOCK_SKEW_MS..=net.cfg.book_age).contains(&(t - book.time)) {
            return false;
        }
        let p = &j.submission.plan;
        let Ok(levels) = book.levels(j.intent.dir, j.intent.side) else {
            return false;
        };
        if p.buy {
            // Exact integer sweep: spending up to `p.maker` across valid ask levels `<= limit`
            // must yield at least the signed minimum `p.taker` shares.
            let mut cash_left = U256::from(p.maker.0);
            let mut shares = U256::ZERO;
            let one = U256::from(SCALE);
            let target = U256::from(p.taker.0);
            for (price, size) in levels {
                if !price.0.is_multiple_of(m.tick()) {
                    return false;
                }
                if price > j.intent.limit {
                    break;
                }
                let p_u = U256::from(price.0);
                let max_at_level = (cash_left * one) / p_u;
                let take = max_at_level.min(U256::from(size.0));
                if take == U256::ZERO {
                    break;
                }
                let cost = (take * p_u + one - U256::ONE) / one;
                if cost > cash_left {
                    break;
                }
                cash_left -= cost;
                shares += take;
                if shares >= target {
                    return true;
                }
            }
            shares >= target
        } else {
            // Exact integer sweep: selling `p.maker` shares across valid bid levels `>= limit`
            // must yield at least `p.taker` USDT.
            let mut left = U256::from(p.maker.0);
            let mut proceeds = U256::ZERO;
            let one = U256::from(SCALE);
            let min_usdt = U256::from(p.taker.0);
            for (price, size) in levels {
                if !price.0.is_multiple_of(m.tick()) {
                    return false;
                }
                if price < j.intent.limit {
                    break;
                }
                let take = left.min(U256::from(size.0));
                proceeds += (take * U256::from(price.0)) / one;
                left -= take;
                if left == U256::ZERO {
                    return proceeds >= min_usdt;
                }
            }
            false
        }
    }
    async fn dispatch(&self, net: &Network, j: &Job) -> Result<()> {
        ensure!(j.send, "无发送资格");
        if self.reconcile_only {
            return Ok(());
        }
        // Authentication can involve two network round trips. Recheck controls, book,
        // market terms and the durable reservation *after* authentication and before signing.
        let session = self.api.jwt().await;
        let fresh = session.is_ok() && Self::current_market(net, j).await;
        let hash = j.hash.clone();
        let sub = j.submission.clone();
        let cfg = net.cfg.clone();
        let lease_id = self.lease_id.clone();
        let (transmit, voided) = net
            .db
            .urgent(move |c| {
                let t = now();
                let intent = Intent::by_hash(c, &hash)?.context("缺少发送记录")?;
                let key = format!("transmit:{hash}");
                if intent.status != Status::Pending || db::get::<i64>(c, &key)?.is_some() {
                    return Ok((false, false));
                }
                let lease_ok = match lease_id.as_deref() {
                    Some(lid) => db::verify_exec_lease(c, lid, t)?,
                    None => true,
                };
                if !fresh
                    || !lease_ok
                    || !allowed_with_cfg(c, Some(&cfg), &intent, &sub, t)?
                    || !funds_ok_for(c, &cfg, &intent, &sub, t)?
                {
                    orders::reconcile(c, &cfg, &hash, Status::Cancelled, Receipt::default(), t)?;
                    sync_sell_exit_gap(
                        c,
                        &cfg,
                        &intent,
                        Status::Cancelled,
                        sub.plan.amount,
                        t,
                        Some("实盘跟卖签名前保护检查未通过，存在未平余仓，请核对"),
                    )?;
                    Intent::update_meta(
                        c,
                        &hash,
                        Some("VOID_BEFORE_SEND".into()),
                        None,
                        None,
                        None,
                    )?;
                    Intent::update_lifecycle(
                        c,
                        &hash,
                        None,
                        Some("VOID_BEFORE_SEND".into()),
                        Some("签名前保护检查未通过，未提交订单".into()),
                        Some("PREFLIGHT".into()),
                    )?;
                    db::pause(c, &hash, "签名前保护检查未通过，未提交订单")?;
                    return Ok((false, true));
                }
                // Commit the once-only send marker *before* the request. A crashed
                // worker leaves an unknown order to investigate, never one to send again.
                let k = format!("job:{hash}");
                let mut stored = db::get::<Submission>(c, &k)?.context("缺少订单意图")?;
                stored.attempted = Some(t);
                db::put(c, &k, &stored)?;
                db::put(c, &key, &t)?;
                db::put(c, "funds_ready", &false)?;
                Ok((true, false))
            })
            .await?;
        if !transmit {
            if voided {
                self.recheck.notify_one();
                self.try_drain_exits(net, &j.submission.market.id).await;
            }
            return Ok(());
        }
        let started = Instant::now();
        let result = self
            .api
            .submit(&j.submission.plan, j.submission.expires, &session?)
            .await;
        let elapsed = started.elapsed().as_micros() as i64;
        let locked = result.as_ref().ok().copied().flatten();
        // Post-submit telemetry & removalLockedUntil update must never turn an accepted
        // submission into Status::Unknown if SQLite briefly contends.
        let hash_meta = j.hash.clone();
        if let Err(e) = net
            .db
            .atomic(move |c| {
                c.execute(
                    "UPDATE decisions SET submit_us=? WHERE intent=?",
                    params![elapsed, hash_meta],
                )?;
                Intent::update_meta(c, &hash_meta, None, Some(elapsed / 1000), None, None)?;
                let k = format!("job:{hash_meta}");
                if let Some(until) = locked
                    && let Some(mut sub) = db::get::<Submission>(c, &k)?
                {
                    sub.locked_until = Some(until);
                    db::put(c, &k, &sub)?;
                }
                Ok(())
            })
            .await
        {
            eprintln!("记录下单耗时或锁定期失败（订单已送达，继续核对）：{e:#}");
        }
        if let Err(e) = &result {
            if let Some(why) = e.downcast_ref::<NotSent>() {
                self.not_sent(net, &j.hash, why).await?;
            } else if let Some(he) = e.downcast_ref::<VenueHttpError>() {
                self.unknown_with_error(
                    net,
                    &j.hash,
                    he.error_code.clone(),
                    he.error_message.clone(),
                )
                .await?;
            } else {
                self.unknown_with_error(
                    net,
                    &j.hash,
                    Some("UNCONFIRMED_SUBMIT".into()),
                    Some("交易请求未确认，进入链上核对".into()),
                )
                .await?;
            }
        }
        result.map(|_| ())
    }
    /// Nothing of the order entered the matching engine, so the venue cannot hold or fill it.
    async fn not_sent(&self, net: &Network, h: &str, why: &NotSent) -> Result<()> {
        let key = h.to_owned();
        let cfg = net.cfg.clone();
        let reason = why.reason;
        let err_code = why.error_code.clone();
        let err_msg = why.error_message.clone();
        let cancel_src = if err_code.is_some() {
            "EXCHANGE_REJECT"
        } else {
            "PREFLIGHT"
        }
        .to_owned();
        let cleared_market = net
            .db
            .atomic(move |c| {
                let i = Intent::by_hash(c, &key)?.context("缺少未决订单")?;
                if i.status == Status::Pending {
                    let t = now();
                    orders::reconcile(c, &cfg, &key, Status::Cancelled, Receipt::default(), t)?;
                    sync_sell_exit_gap(
                        c,
                        &cfg,
                        &i,
                        Status::Cancelled,
                        i.expected.qty,
                        t,
                        Some("实盘跟卖订单未发出，存在未平余仓，请核对"),
                    )?;
                    Intent::update_meta(
                        c,
                        &key,
                        Some(format!("NOT_SENT:{reason}")),
                        None,
                        None,
                        None,
                    )?;
                    Intent::update_lifecycle(
                        c,
                        &key,
                        None,
                        err_code.clone(),
                        err_msg.clone().or_else(|| Some(reason.to_owned())),
                        Some(cancel_src),
                    )?;
                    let leader = crate::monitor::display_name(c, &i.leader)?;
                    let action = if i.side == Side::Buy {
                        "未买上，"
                    } else {
                        ""
                    };
                    let detail_suffix = match (&err_code, &err_msg) {
                        (Some(code), Some(msg)) => format!(" [{code}: {msg}]"),
                        (Some(code), None) => format!(" [{code}]"),
                        (None, Some(msg)) => format!(" [{msg}]"),
                        (None, None) => String::new(),
                    };
                    db::pause(
                        c,
                        &key,
                        &format!(
                            "市场 {} · 跟随 {leader} · {}{} · {action}订单未发出（{reason}{detail_suffix}），已作废",
                            i.market,
                            i.side.cn(),
                            i.dir.cn()
                        ),
                    )?;
                    return Ok(Some(i.market));
                }
                Ok(None)
            })
            .await?;
        self.recheck.notify_one();
        if let Some(mid) = cleared_market {
            self.try_drain_exits(net, &mid).await;
        }
        Ok(())
    }
    /// The venue gives no answer for this order: it never received it, dropped it without
    /// a record, or is down. The signed expiration bounds every fill on chain, so once the
    /// canonical checkpoint lies past it, the confirmed chain logs are the complete receipt
    /// for both zero-fill and partially/fully filled orders.
    async fn unanswered(&self, net: &Network, job: &Job, error: anyhow::Error) -> Result<()> {
        let r = self.evidence(net, job).await?;
        let hash = job.hash.clone();
        let expiration = job.submission.plan.expiration;
        let expected = job.submission.plan.clone();
        let market_for_fee = job.submission.market.clone();
        let attempted_at = job.submission.attempted.unwrap_or(job.submission.created);
        let least = if expected.buy {
            expected.taker
        } else {
            expected.amount
        };
        let cfg = net.cfg.clone();
        let settled = net
            .db
            .atomic(move |c| {
                let proof = db::get::<Evidence>(c, &format!("proof:{hash}"))?;
                let past = proof
                    .and_then(|e| e.checkpoint)
                    .is_some_and(|h| h.time / 1000 > expiration + EXPIRY_MARGIN_S);
                let current = Intent::by_hash(c, &hash)?.context("订单丢失")?;
                if !past || !matches!(current.status, Status::Pending | Status::Unknown) {
                    return Ok(false);
                }
                let full_fill = if expected.buy {
                    r.qty >= least && (r.cash >= expected.maker || r.qty >= expected.amount)
                } else {
                    r.qty >= least
                };
                let final_status = if r.qty == ZERO {
                    Status::Cancelled
                } else if full_fill {
                    Status::Filled
                } else {
                    Status::PartialCancelled
                };
                let t = now();
                if record_abnormal_fee_if_any(
                    c,
                    &cfg,
                    &market_for_fee,
                    &expected,
                    &current,
                    &hash,
                    &r,
                    t,
                )? {
                    return Ok(false);
                }
                orders::reconcile(c, &cfg, &hash, final_status, r.clone(), t)?;
                Intent::update_meta(
                    c,
                    &hash,
                    (r.qty == ZERO).then(|| "UNANSWERED_EXPIRED".to_owned()),
                    None,
                    None,
                    Some((t - attempted_at).max(0)),
                )?;
                if r.qty == ZERO {
                    Intent::update_lifecycle(
                        c,
                        &hash,
                        None,
                        Some("UNANSWERED_EXPIRED".into()),
                        Some("交易所查不到此订单，签名过期且链上零成交".into()),
                        Some("TIMEOUT".into()),
                    )?;
                }
                db::put(c, "funds_ready", &false)?;
                sync_sell_exit_gap(c, &cfg, &current, final_status, expected.amount, t, None)?;
                if current.side == Side::Sell
                    && missed_exit(final_status, current.requested, expected.amount)
                {
                    db::pause(
                        c,
                        &format!("dust:{hash}"),
                        "退出订单未全部成交，已暂停开仓，请核对剩余持仓",
                    )?;
                }
                let portfolio = Portfolio::load(c, &cfg, t)?;
                let leader = crate::monitor::display_name(c, &current.leader)?;
                let body = if r.qty == ZERO {
                    let action = if current.side == Side::Buy {
                        "未买上，"
                    } else {
                        ""
                    };
                    format!(
                        "市场 {} · 跟随 {leader} · {}{} · {action}交易所查不到此订单，签名已过期且链上没有成交，已作废\n订单 {hash}\n{}",
                        current.market,
                        current.side.cn(),
                        current.dir.cn(),
                        portfolio.summary()
                    )
                } else {
                    let label = status_cn(final_status, expected.buy);
                    let fee_unit = if expected.buy && !current.fee_in_cash {
                        "份"
                    } else {
                        "U"
                    };
                    format!(
                        "市场 {} · 跟随 {leader} · {}{} · {label}（接口未响应，已按过期后链上确认日志入账）\n订单 {hash}\n累计 {} 份，{} U，费用 {} {fee_unit}\n{}",
                        current.market,
                        current.side.cn(),
                        current.dir.cn(),
                        r.qty,
                        r.cash,
                        r.fee_asset,
                        portfolio.summary()
                    )
                };
                if current.side == Side::Buy && r.qty > ZERO {
                    crate::engine::maybe_emit_hedge_alert(c, &cfg, &current.market, t)?;
                }
                db::emit(c, &format!("receipt:{hash}:expired"), "本人订单核对", t, &body)?;
                Ok(true)
            })
            .await?;
        if !settled {
            return Err(error);
        }
        self.recheck.notify_one();
        self.try_drain_exits(net, &job.submission.market.id).await;
        Ok(())
    }
    async fn poll(&self, net: &Network, job: &Job) -> Result<()> {
        let lookup = match self
            .api
            .lookup(job.submission.plan.protocol, &job.hash)
            .await
        {
            Ok(v) => v,
            Err(e) => return self.unanswered(net, job, e).await,
        };
        let (state, remote) = verify_lookup(&lookup, job)?;
        let hash = job.hash.clone();
        let cfg = net.cfg.clone();
        let attempted = job.submission.attempted.context("未调度订单")?;
        let mut cancel_err = None;
        let mut cancel_requested_now = job.submission.cancel_requested;
        if !self.reconcile_only
            && state == "OPEN"
            && !cancel_requested_now
            && rests(attempted, job.submission.locked_until, now())
        {
            // A resting MARKET is unexpected even while running. Never cancel unrelated orders.
            // Pause opening before attempting cancel, and only record cancel_requested once the
            // venue confirms `Removed` or `Noop` (`Pending`/`Rejected` must be retried).
            // Never mutate/cancel in `--reconcile-only` mode or after losing `exec_lease` (C03).
            let key = format!("job:{hash}");
            let lease_id = self.lease_id.clone();
            let need_cancel = net
                .db
                .atomic(move |c| {
                    if db::flag(c, "reconcile_only")? {
                        return Ok(false);
                    }
                    if let Some(lid) = lease_id.as_deref()
                        && !db::verify_exec_lease(c, lid, now())?
                    {
                        return Err(anyhow::Error::new(db::ExecLeaseLost(format!(
                            "执行租约已失效，禁止执行撤单（instance={lid}）"
                        ))));
                    }
                    let sub = db::get::<Submission>(c, &key)?.context("无原始意图")?;
                    if sub.cancel_requested {
                        return Ok(false);
                    }
                    db::pause(c, &key, "保护性市价单仍在挂单，已请求移除并继续核对")?;
                    Ok(true)
                })
                .await?;
            if need_cancel {
                match self.api.cancel_owned(&job.submission.plan).await {
                    Ok(CancelOutcome::Removed | CancelOutcome::Noop) => {
                        cancel_requested_now = true;
                        let key = format!("job:{hash}");
                        net.db
                            .atomic(move |c| {
                                let mut sub =
                                    db::get::<Submission>(c, &key)?.context("无原始意图")?;
                                if !sub.cancel_requested {
                                    sub.cancel_requested = true;
                                    db::put(c, &key, &sub)?;
                                }
                                Ok(())
                            })
                            .await?;
                    }
                    Ok(CancelOutcome::Pending | CancelOutcome::Rejected) => {
                        // Removal is still pending in the matching engine or rejected by removalLock:
                        // keep cancel_requested=false so the next poll retries removal while still
                        // reconciling any on-chain fills right now.
                    }
                    Err(e) => {
                        cancel_err = Some(e);
                    }
                }
            }
        }
        let r = self.evidence(net, job).await?;
        let p = &job.submission.plan;
        let least = if p.buy { p.taker } else { p.amount };
        let max_qty = p.max_shares(job.submission.market.tick());
        let mut result = final_state(&state, remote, r.qty, max_qty, least)?;
        let t = now();
        // A terminal response may arrive while the last fills are still awaiting
        // confirmations. Require the same status and quantity on a subsequent
        // lookup, plus a canonical checkpoint newer than the first observation.
        let key = format!("terminal:{hash}");
        let mut first_terminal_ms: Option<i64> = None;
        if matches!(
            result,
            Status::Cancelled | Status::Failed | Status::PartialCancelled
        ) {
            let proof = format!("proof:{hash}");
            let state_copy = state.clone();
            let (stable, first_ts) = net
                .db
                .atomic(move |c| {
                    if let Some((old, qty, first)) = db::get::<(String, Amount, i64)>(c, &key)?
                        && old == state_copy
                        && qty == remote
                    {
                        let evidence = db::get::<Evidence>(c, &proof)?.unwrap_or_default();
                        return Ok((
                            evidence.checkpoint.is_some_and(|h| h.time > first),
                            Some(first),
                        ));
                    }
                    db::put(c, &key, &(state_copy, remote, t))?;
                    Ok((false, Some(t)))
                })
                .await?;
            first_terminal_ms = first_ts;
            if !stable {
                result = Status::Pending;
            }
        } else {
            if result == Status::Filled {
                first_terminal_ms = Some(t);
            }
            net.db
                .atomic(move |c| {
                    c.execute("DELETE FROM kv WHERE key=?", [key])?;
                    Ok(())
                })
                .await?;
        }
        if result == Status::Pending && t - attempted > cfg.reconcile_ms {
            self.unknown(net, &hash).await?;
        }
        let terminal_code: Option<String> = if matches!(
            result,
            Status::Cancelled | Status::Failed | Status::PartialCancelled
        ) {
            Some(if cancel_requested_now && state == "CANCELLED" {
                "BOT_CANCELLED".to_owned()
            } else {
                state.clone()
            })
        } else {
            None
        };
        let raw_state_for_meta = state.clone();
        let cancel_source_for_meta = if matches!(
            result,
            Status::Cancelled | Status::Failed | Status::PartialCancelled
        ) {
            Some(if cancel_requested_now && state == "CANCELLED" {
                "BOT".to_owned()
            } else {
                "EXCHANGE".to_owned()
            })
        } else {
            None
        };
        let expected = job.submission.plan.clone();
        let market_for_fee = job.submission.market.clone();
        // `Market.valid_until` is intentionally skipped on serialization; use the live cached
        // market terms (and verify unchanged terms) so a paused/mutated market can never re-quote.
        let market_for_rq = {
            let live_m = net
                .cache
                .read()
                .await
                .markets
                .get(&job.submission.market.id)
                .cloned();
            live_m.filter(|m| {
                let mut terms = job.submission.market.clone();
                terms.valid_until = m.valid_until;
                m == &terms
            })
        };
        let requote_ctx = job.submission.requote.clone();
        let (terminal, shadow_rq_recorded) = net.db.atomic(move |c|{
            let current=Intent::by_hash(c,&hash)?.context("订单丢失")?;
            let status=if current.status==Status::Unknown && result==Status::Pending{Status::Unknown}else{result};
            if status==current.status && r==current.filled{return Ok((false,false))}
            if record_abnormal_fee_if_any(
                c,
                &cfg,
                &market_for_fee,
                &expected,
                &current,
                &hash,
                &r,
                t,
            )? {
                return Ok((false, false));
            }
            let delta=orders::reconcile(c,&cfg,&hash,status,r.clone(),t)?;
            if !matches!(status,Status::Pending|Status::Unknown){
                let sent = db::get::<i64>(c, &format!("transmit:{hash}"))?.unwrap_or(attempted);
                let total_ms = (t-sent).max(0);
                let venue_ms = first_terminal_ms.map(|ft| (ft - sent).max(0));
                c.execute("UPDATE decisions SET fill_us=max(0,?-coalesce(submit_us,0)) WHERE intent=?",params![total_ms*1000,hash])?;
                Intent::update_meta(c, &hash, terminal_code.clone(), None, venue_ms, Some(total_ms))?;
                Intent::update_lifecycle(
                    c,
                    &hash,
                    Some(raw_state_for_meta.clone()),
                    None,
                    None,
                    cancel_source_for_meta.clone(),
                )?;
                db::put(c,"funds_ready",&false)?;
                if current.side == Side::Sell {
                    sync_sell_exit_gap(c, &cfg, &current, status, expected.amount, t, None)?;
                    if missed_exit(status, current.requested, expected.amount) {
                        db::pause(c,&format!("dust:{hash}"),"退出没有全部成交，已暂停开仓，请核对剩余持仓")?;
                    }
                }
            }
            // P0 Item 11: live mode NEVER auto-resubmits zero-fill orders; opt-in `requote_on_zero_fill`
            // runs strictly as an isolated read-only shadow experiment (`kv["shadow_requotes"]`).
            let mut shadow_rq = false;
            if status == Status::Cancelled
                && r.qty == ZERO
                && expected.buy
                && current.requote_attempt == 0
                && let Some(ref live_market) = market_for_rq
                && let Some(ref rq) = requote_ctx
                && let Some(code) = terminal_code.as_deref()
                && matches!(code, "EXPIRED" | "CANCELLED")
            {
                shadow_rq = crate::engine::record_shadow_zero_fill_requote(
                    c,
                    &cfg,
                    live_market,
                    &rq.fill,
                    &hash,
                    rq.total_cash,
                    rq.total_qty,
                    rq.vwap,
                    current.limit,
                    t,
                    code,
                )?;
            }
            let portfolio=Portfolio::load(c,&cfg,t)?;
            let leader = crate::monitor::display_name(c, &current.leader)?;
            let label = orders::terminal_reason_cn(terminal_code.as_deref(), status, expected.buy);
            let fee_unit = if expected.buy && !current.fee_in_cash { "份" } else { "U" };
            let updated_meta = Intent::by_hash(c, &hash)?.unwrap_or(current.clone());
            let timing_line = updated_meta
                .exec_timing
                .as_ref()
                .map(|et| {
                    let mut p = Vec::new();
                    if let Some(ms) = et.submit_ms {
                        p.push(format!("下单响应 {ms}ms"));
                    }
                    if let Some(ms) = et.venue_terminal_ms {
                        p.push(format!("交易所终态 {ms}ms"));
                    }
                    if let Some(ms) = et.confirm_ms {
                        p.push(format!("链上确认 {ms}ms"));
                    }
                    if p.is_empty() {
                        String::new()
                    } else {
                        format!("\n耗时分解：{}", p.join(" · "))
                    }
                })
                .unwrap_or_default();
            let detail_line = if expected.buy && r.qty > ZERO {
                let our_avg = r.cash.ratio(ONE, r.qty).unwrap_or(expected.price);
                let tm = round_milli(current.vwap);
                let om = round_milli(our_avg);
                let gap = match om.cmp(&tm) {
                    std::cmp::Ordering::Less => format!("（便宜 {}）", format_milli(tm - om)),
                    std::cmp::Ordering::Greater => format!("（贵 {}）", format_milli(om - tm)),
                    std::cmp::Ordering::Equal => "（同价）".to_owned(),
                };
                let net_shares = if current.fee_in_cash {
                    r.qty
                } else {
                    r.qty.saturating_sub(r.fee_asset)
                };
                let holding_part = if current.net_desired_qty.is_some() {
                    let our_total_net = portfolio
                        .find_open_for(&current.market, &current.leader)
                        .filter(|(_, p)| p.dir == current.dir)
                        .map_or(net_shares, |(_, p)| p.qty)
                        .max(net_shares);
                    let target_total_net = db::get::<crate::engine::Target>(
                        c,
                        &format!("target:{}:{}", current.market, current.leader),
                    )?
                    .map(|tg| tg.get(current.dir))
                    .filter(|&v| v > ZERO)
                    .or(current.net_target_after.filter(|&v| v > ZERO))
                    .unwrap_or(current.target_qty);
                    let pct_part = if target_total_net > ZERO {
                        our_total_net
                            .ratio(ONE, target_total_net)
                            .ok()
                            .map(|ratio| format!("，占目标净持仓 {}", crate::risk::format_pct(ratio)))
                            .unwrap_or_default()
                    } else {
                        String::new()
                    };
                    if our_total_net > net_shares.plus(Amount(1_000_000_000_000_000)).unwrap_or(net_shares) {
                        format!(
                            "本次净得 {} 份，累计净持 {} 份{pct_part}",
                            short(net_shares),
                            short(our_total_net)
                        )
                    } else {
                        format!("净持 {} 份{pct_part}", short(net_shares))
                    }
                } else {
                    let share_pct = if current.target_qty > ZERO {
                        r.qty
                            .ratio(ONE, current.target_qty)
                            .ok()
                            .map(|ratio| format!("，占目标份额 {}", crate::risk::format_pct(ratio)))
                            .unwrap_or_default()
                    } else {
                        String::new()
                    };
                    format!("净持 {} 份{share_pct}", short(net_shares))
                };
                let mode_tag = current
                    .sizing
                    .as_deref()
                    .map(|s| format!("方式：{s} · "))
                    .unwrap_or_default();
                let mut flags = String::new();
                if current.is_add {
                    flags.push_str(" · 同向加仓");
                }
                if current.shrunk {
                    flags.push_str(" · 已缩单");
                }
                if current.requote_attempt > 0 {
                    flags.push_str(" · 零成交重报");
                }
                if let Some(ms) = current.waited_ms {
                    flags.push_str(&format!(" · 等回落 {ms}ms"));
                }
                format!(
                    "\n{mode_tag}预算 {} U{flags} · 目标均价 {}，我方均价 {}{gap} · {holding_part}{timing_line}",
                    short(current.requested),
                    format_milli(tm),
                    format_milli(om),
                )
            } else if expected.buy && r.qty == ZERO && !matches!(status, Status::Pending | Status::Unknown) {
                let book_part = updated_meta
                    .submit_book
                    .as_ref()
                    .map(|sb| {
                        format!(
                            "\n提交前盘口：卖一 {}，最差 {}，限价 {}，限价内深度 {} U",
                            price(sb.best_price),
                            price(sb.worst_price),
                            price(sb.limit),
                            short(sb.depth_cash)
                        )
                    })
                    .unwrap_or_default();
                let rq_part = if shadow_rq {
                    "\n已记入零成交影子重报实验（仅只读评估盘口，实盘不会自动重发订单）"
                } else {
                    ""
                };
                format!("{book_part}{timing_line}{rq_part}")
            } else if !expected.buy && r.qty > ZERO {
                let our_avg = r.cash.ratio(ONE, r.qty).unwrap_or(expected.price);
                let om = round_milli(our_avg);
                let price_cmp = if current.vwap > ZERO {
                    let tm = round_milli(current.vwap);
                    let gap = match om.cmp(&tm) {
                        std::cmp::Ordering::Greater => format!("（高卖 {}）", format_milli(om - tm)),
                        std::cmp::Ordering::Less => format!("（低卖 {}）", format_milli(tm - om)),
                        std::cmp::Ordering::Equal => "（同价）".to_owned(),
                    };
                    format!(
                        "\n目标均价 {}，我方卖价 {}{gap}",
                        format_milli(tm),
                        format_milli(om)
                    )
                } else {
                    format!("\n我方卖价 {}", format_milli(om))
                };
                format!("{price_cmp}{timing_line}")
            } else {
                timing_line
            };
            if current.side == Side::Buy && delta > ZERO {
                crate::engine::maybe_emit_hedge_alert(c, &cfg, &current.market, t)?;
            }
            db::emit(c,&format!("receipt:{hash}:{status:?}:{}",r.qty.0),"本人订单核对",t,
                &format!("市场 {} · 跟随 {leader} · {}{} · {label}\n订单 {hash}\n本次 {delta} 份，累计 {} 份，{} U，费用 {} {fee_unit}{detail_line}\n{}",
                    current.market,current.side.cn(),current.dir.cn(),r.qty,r.cash,r.fee_asset,portfolio.summary()))?;
            Ok((!matches!(status,Status::Pending|Status::Unknown), shadow_rq))
        }).await?;
        if shadow_rq_recorded {
            net.engine.mark_shadow_requotes_dirty();
        }
        if terminal {
            // Opening waits for a wallet check after every order. Check now, not in 3 s.
            self.recheck.notify_one();
            // BUG 09: Drain any queued independent wallet exits on this market immediately.
            self.try_drain_exits(net, &job.submission.market.id).await;
        } else if let Some(e) = cancel_err {
            return Err(e);
        }
        Ok(())
    }
    pub(super) async fn try_drain_exits(&self, net: &Network, market_id: &str) {
        if !net.engine.has_pending_exits_for(market_id) {
            return;
        }
        let (m_live, b_live) = {
            let cache = net.cache.read().await;
            (
                cache.markets.get(market_id).cloned(),
                cache.books.get(market_id).cloned(),
            )
        };
        if let Some(m_live) = m_live {
            let engine = Arc::clone(&net.engine);
            if let Ok(drained) = net
                .db
                .urgent(move |c| engine.drain_pending_exits(c, &m_live, b_live.as_ref(), now()))
                .await
                && drained.iter().any(|d| d.intent.is_some())
            {
                self.wake.notify_one();
            }
        }
    }
    pub(super) async fn try_drain_in_flight_buys(&self, net: &Network, market_id: &str) {
        if !net.engine.has_in_flight_gap_for(market_id) {
            return;
        }
        let (m_live, b_live) = {
            let cache = net.cache.read().await;
            (
                cache.markets.get(market_id).cloned(),
                cache.books.get(market_id).cloned(),
            )
        };
        if let Some(m_live) = m_live {
            let engine = Arc::clone(&net.engine);
            if let Ok(Some(d)) = net
                .db
                .urgent(move |c| {
                    engine.drain_in_flight_buy_gaps(c, &m_live, b_live.as_ref(), now())
                })
                .await
                && d.intent.is_some()
            {
                self.wake.notify_one();
            }
        }
    }
    pub(super) async fn orders(&self, net: &Network) -> Result<()> {
        loop {
            let cfg = Arc::clone(&net.cfg);
            // Most 2s ticks find nothing open. Check the partial index read-only before taking
            // an IMMEDIATE write lock on the priority lane.
            let (jobs, voided) = net
                .db
                .urgent_run(move |c| {
                    let has_open: bool = c
                        .prepare_cached(
                            "SELECT EXISTS(SELECT 1 FROM intents WHERE status IN ('UNKNOWN','PENDING'))",
                        )?
                        .query_row([], |r| r.get(0))?;
                    if !has_open {
                        return Ok((Vec::new(), Vec::new()));
                    }
                    db::write(c, |tx| claim_all_and_voided(tx, &cfg, now()))
                })
                .await?;
            if !voided.is_empty() {
                self.recheck.notify_one();
                for mid in &voided {
                    self.try_drain_exits(net, mid).await;
                }
            }
            if !jobs.is_empty() {
                let mut all_ok = true;
                for j in jobs {
                    let result = if j.send {
                        self.dispatch(net, &j).await
                    } else {
                        self.poll(net, &j).await
                    };
                    if result.is_err() {
                        all_ok = false;
                        if gives_up(&j, now(), net.cfg.reconcile_ms) {
                            self.unknown(net, &j.hash).await?;
                        }
                    }
                }
                net.health("本人订单检查", all_ok).await?;
                tokio::select! {_=self.wake.notified()=>{},_=sleep(Duration::from_millis(net.cfg.poll_ms))=>{}}
            } else {
                tokio::select! {_=self.wake.notified()=>{},_=sleep(Duration::from_secs(2))=>{}}
            }
        }
    }
}

#[cfg(test)]
mod tests;
