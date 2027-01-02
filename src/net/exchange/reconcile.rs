//! Durable dispatch and hash-based reconciliation. A successful POST is never a fill.
use super::{
    Exchange, Plan, State, Submission,
    preflight::{FINAL_DEPTH, confirmed},
    signing::size_step,
    venue::{CancelOutcome, NotSent, VenueHttpError},
};
use crate::{
    config::{Config, PREDICT_EXCHANGE},
    db,
    engine::{Again, Changed, bids_taken, call_off, exit_waits, queue_again, sold_short},
    follow,
    net::{Network, chain::Head},
    orders::{self, Intent, NOT_SENT, Portfolio, Receipt, Room, Status, VOID_BEFORE_SEND},
    protocol::{
        FILLED, Log, MIN_SHARES, Market, ORDERS_MATCHED, Protocol, Side, scalar, topic_address,
    },
    risk::Risk,
    units::*,
};
use anyhow::{Context, Result, anyhow, bail, ensure};
use ethnum::U256;
use rusqlite::{Connection, Transaction, TransactionBehavior, params};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    collections::{BTreeMap, HashMap, btree_map::Entry},
    sync::{Arc, atomic::Ordering},
    time::{Duration, Instant},
};
use tokio::time::sleep;

/// A block whose time equals the signed expiration can still fill the order. Settling
/// an order from the chain alone waits for a checkpoint this many seconds past it.
const EXPIRY_MARGIN_S: i64 = 30;
/// Why an order that got nothing ended without a result from the venue: no answer, an
/// answer that does not fit, or a person who closed it. See `orders::terminal_reason_cn`.
const UNANSWERED: &str = "UNANSWERED_EXPIRED";
const UNUSABLE: &str = "UNUSABLE_EXPIRED";
const BY_HAND: &str = "SETTLED_BY_HAND";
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

/// Names the record of an order whose result counted as soon as the chain had made its block
/// final, before that was `blocks` deep: the market, and the block. See `look_again`.
const SOONER: &str = "sooner:";
/// Why a market is locked when that block is gone.
const BLOCK_GONE: &str = "订单按链上已最终确认的区块入账，那个区块后来却被替换了，账本和钱包的份额可能对不上，请到平台核对";
/// Keeps the block that the fills of an order were counted by, to look at it once more.
fn keep_sooner(c: &Connection, cfg: &Config, i: &Intent, proof: &Evidence) -> Result<()> {
    if let Some(block) = &proof.checkpoint
        && proof.receipt.qty > ZERO
        && cfg.blocks > FINAL_DEPTH
        && Risk::final_counts_sooner(c)?
    {
        db::put(
            c,
            &format!("{SOONER}{}", i.hash),
            &(&i.market, block, false),
        )?;
    }
    Ok(())
}

/// The fills of one order found on chain, in all blocks up to `checkpoint`.
#[derive(Serialize, Deserialize, Default)]
struct Evidence {
    checkpoint: Option<Head>,
    receipt: Receipt,
}
impl Evidence {
    /// Whether the order can get no more fills than these. Its signed expiration bounds
    /// every fill on chain.
    fn complete(&self, plan: &Plan) -> bool {
        self.checkpoint
            .as_ref()
            .is_some_and(|h| h.time / 1000 > plan.expiration + EXPIRY_MARGIN_S)
    }
}
/// Which terms of a market differ between `a` and `b`, named for a person.
fn terms_changed(a: &Market, b: &Market) -> String {
    let kind = |m: &Market| (m.is_neg_risk, m.is_yield_bearing, m.protocol);
    let groups = [
        (
            "时间",
            (a.seconds, a.start, a.end) != (b.seconds, b.start, b.end),
        ),
        ("涨跌代币", a.tokens != b.tokens),
        ("交易合约", a.exchange != b.exchange || kind(a) != kind(b)),
        ("价格精度", a.precision != b.precision),
        (
            "手续费",
            (a.fee_rate_bps, a.maker_fee_bps, a.fee_exponent)
                != (b.fee_rate_bps, b.maker_fee_bps, b.fee_exponent),
        ),
        (
            "最小下单量",
            (a.min_qty, a.min_value) != (b.min_qty, b.min_value),
        ),
    ];
    let names = groups
        .iter()
        .filter(|g| g.1)
        .map(|g| g.0)
        .collect::<Vec<_>>();
    if names.is_empty() {
        "参数".to_owned()
    } else {
        names.join("、")
    }
}
struct Job {
    hash: String,
    submission: Submission,
    intent: Intent,
    send: bool,
}

/// Why an order that was made does not go out.
enum Stop {
    /// Something it needs is missing. If that lasts, no order gets through.
    Fault(String),
    /// A buy that is right not to go: the trader sells already, or it breaks a limit. This
    /// says nothing about the next one.
    Overtaken(String),
    /// A sale that is no longer due in this size.
    Exit(Changed),
}
/// The code of an order that ended with [`Stop::Overtaken`].
const OVERTAKEN: &str = "OVERTAKEN";
const SELLS_ALREADY: &str = "对方已经开始卖出，本单没有发送";
const AHEAD_OFF: &str = "提前下单已经关掉，本单没有发送";
/// Another process holds the ledger's execution lease now, or this one's ran out.
const LEASE_LOST: &str = "本进程已不是当前的下单进程";

/// Two amounts that differ, as short as still shows them apart.
fn apart(a: Amount, b: Amount) -> (String, String) {
    let (x, y) = (short(a), short(b));
    if x == y {
        (a.to_string(), b.to_string())
    } else {
        (x, y)
    }
}

/// How an order that was stopped right before it was signed is told. `which` is the check
/// that it did not pass.
fn unsigned(which: &str) -> String {
    let (before, after) = orders::UNSIGNED;
    format!("{before}{which}{after}")
}
/// How an order that was stopped when the order loop took it is told.
fn untaken(which: &str) -> String {
    format!("{which}{}", orders::UNTAKEN)
}

#[cfg(test)]
fn allowed(c: &Connection, i: &Intent, sub: &Submission, t: i64) -> Result<bool> {
    Ok(barred(c, i, sub, t)?.is_none())
}

/// What keeps the order `i` from going out now, in words for the person who reads why it
/// did not. `None` if nothing does. The first thing found is named; the order is stopped
/// by any of them alike.
fn barred(c: &Connection, i: &Intent, sub: &Submission, t: i64) -> Result<Option<String>> {
    let buy = sub.plan.buy;
    // Verify execution lease ownership right before sending (C03/A03).
    if let Some(lid) = sub.lease_id.as_deref()
        && !db::verify_exec_lease(c, lid, t)?
    {
        return Ok(Some(LEASE_LOST.to_owned()));
    }
    // The list in force when the order goes out. Every live start stores one.
    let listed = follow::has(c, &i.leader)?.unwrap_or(false);
    if !(sub.created..=sub.expires).contains(&t) {
        // `expires` is 0 for an order that a restart found unsent.
        return Ok(Some(if sub.expires == 0 {
            "程序重启前没发出的订单不再补发".to_owned()
        } else if t > sub.expires {
            let (age, span) = (t - sub.created, sub.expires - sub.created);
            format!("决策后 {age} 毫秒才轮到发出，有效期只有 {span} 毫秒")
        } else {
            "本机时间比决策时还早".to_owned()
        }));
    }
    let stopped = if !db::flag(c, "live")? {
        Some("账本不在实盘状态")
    } else if db::flag(c, "reconcile_only")? {
        Some("当前只对账不下单")
    } else if db::flag(c, "emergency")? {
        Some("已紧急停止")
    } else if db::flag(c, "reorg")? {
        Some("链重组停机中")
    } else if db::flag(c, &format!("lock:{}", i.market))? {
        Some("这一场已被冻结")
    } else if !db::flag(c, "wallet_ready")? {
        Some("执行钱包的订单推送没连上")
    } else if buy && !listed {
        // An exit only reduces a position the engine opened after an allowed account.
        Some("对方已不在跟单名单里")
    } else if buy && db::flag(c, "pause")? {
        Some("已暂停开仓")
    } else {
        None
    };
    if let Some(why) = stopped {
        return Ok(Some(why.to_owned()));
    }
    if !buy {
        return Ok(None);
    }
    // A03: Re-check live BUY safety invariants right before signing/sending so changes
    // arriving during JWT auth or scheduling can never send a stale/oversized BUY.
    if follow::is_muted(c, &i.leader)? {
        return Ok(Some("对方已被屏蔽".to_owned()));
    }
    let tgt = db::get::<crate::engine::Target>(c, &format!("target:{}:{}", i.market, i.leader))?
        .unwrap_or_default();
    // The engine's own rule for a second side. A rest below the smallest position, left by
    // the trader's order rounding on the side they sold out of, is not one: refusing it here
    // voided a buy the engine had just accepted and paused opening over it.
    if tgt.get(i.dir.opposite()) >= sub.market.leftover() {
        return Ok(Some("对方现在同时持有另一个方向".to_owned()));
    }
    Ok(trader_sold(c, i, sub)?.then(|| SELLS_ALREADY.to_owned()))
}

/// Whether the ledger has a sale of the trader that is newer than the buy `i` after them.
fn trader_sold(c: &Connection, i: &Intent, sub: &Submission) -> Result<bool> {
    let tgt = db::get::<crate::engine::Target>(c, &format!("target:{}:{}", i.market, i.leader))?
        .unwrap_or_default();
    if let Some(prev_t) = sub.target_qty_at_reserve
        && tgt.get(i.dir) < prev_t
    {
        return Ok(true);
    }
    let if_key = orders::in_flight_buy_sell_key(&i.market, &i.leader, i.dir);
    if db::get::<orders::InFlightBuySell>(c, &if_key)?.is_some() {
        return Ok(true);
    }
    Ok(c.prepare_cached(
        "SELECT EXISTS(SELECT 1 FROM decisions WHERE market=?1 AND wallet=?2 AND side='SELL' AND outcome=?3 AND decided_ms>=?4)",
    )?
    .query_row(
        params![i.market, i.leader, i.dir.to_string(), sub.created],
        |r| r.get(0),
    )?)
}

/// Which limit a buy that is about to be sent would break. It was made within the limits of
/// its moment. A person can have tightened one since, and a loss can have been booked.
fn over_limit(
    c: &Connection,
    cfg: &Config,
    i: &Intent,
    sub: &Submission,
    t: i64,
) -> Result<Option<String>> {
    let plan = &sub.plan;
    if !plan.buy {
        return Ok(None);
    }
    let no = |reason: &str, detail: String| {
        Ok(Some(format!("发出前复核没有通过：{reason}（{detail}）")))
    };
    let risk = Risk::load(c, cfg)?;
    let rules = crate::risk::wallet_rules(c)?;
    let rule = rules.get(&i.leader);
    let highest = risk.effective_max_price_for(cfg, rule);
    if plan.price > highest {
        let detail = format!("买价 {}，最高买价 {}", short(plan.price), short(highest));
        return no("超过最高买价", detail);
    }
    // The signature lets the venue fill at more than the price planned, up to the limit of
    // the decision. A highest price that was lowered since has to hold for that as well.
    if plan.maker > plan.taker.cost(highest)? {
        // To the thousandth, as prices are quoted, unless that hides the difference.
        let (mut cap, mut most) = (crate::units::price(i.limit), crate::units::price(highest));
        if cap == most {
            (cap, most) = (i.limit.to_string(), highest.to_string());
        }
        let detail = format!("本单最高可成交到 {cap}，最高买价 {most}");
        return no("超过最高买价", detail);
    }
    // The limit is the trader's price and the chase. A chase made smaller since the decision
    // holds as well. With the chase as it was, the limit is within each of these by how it
    // was made, so this turns nothing away.
    for &seen in &i.chase_refs {
        let chase = risk.effective_chase_for_rule(cfg, seen, rule)?;
        let most = highest.min(seen.plus(chase)?);
        if plan.maker > plan.taker.cost(most)? {
            let (mut cap, mut now) = (crate::units::price(i.limit), crate::units::price(most));
            if cap == now {
                (cap, now) = (i.limit.to_string(), most.to_string());
            }
            let seen = crate::units::price(seen);
            let detail = format!("本单最高可成交到 {cap}，对方均价 {seen}，按现在的追价最高 {now}");
            return no("超过追价上限", detail);
        }
    }
    let own = Some(i.hash.as_str());
    let portfolio = Portfolio::load_but(c, cfg, t, own)?;
    let place = (i.market.as_str(), i.leader.as_str());
    let room = Room::load(c, &risk, rule, &portfolio, place, own, t)?;
    let mut caps = vec![("单笔金额超限", risk.effective_max_order_for(rule))];
    let share = risk.effective_max_balance_pct_for(rule);
    if share > ZERO {
        caps.push(("单笔余额占比超限", room.free_cash().cost(share)?));
    }
    if i.is_add {
        let held = portfolio.position_for(c, &i.market, &i.leader)?;
        let adds = held.map_or(0, |(_, p)| p.adds);
        // Another part of the order that opened the position is not a further buy.
        let limit = risk.add_limit(rule);
        if !i.same_order_partial && adds >= limit.most() {
            return no("同向加仓次数已满", format!("已加仓 {adds} 次，现在{limit}"));
        }
        caps.push(("单次加仓金额超限", risk.effective_add_max_order_for(rule)));
    }
    if t < sub.market.start {
        let window = i64::from(risk.pre_round_secs) * 1000;
        if !risk.allow_pre_round
            || (window > 0 && sub.market.start - t > window)
            || (i.is_add && !risk.pre_round_allow_add)
        {
            return no("盘前禁开", "现在不允许盘前这样买".to_owned());
        }
        caps.push(("盘前单笔金额超限", risk.pre_round_max_order));
    }
    // The first one always counts. The others are off at 0.
    for (n, (reason, cap)) in caps.into_iter().enumerate() {
        if plan.maker > cap && (n == 0 || cap > ZERO) {
            let detail = format!("本单 {} U，上限 {} U", short(plan.maker), short(cap));
            return no(reason, detail);
        }
    }
    match room.refuses(plan.maker, i.fee_hold)? {
        Some((reason, detail)) => no(reason, detail),
        None => Ok(None),
    }
}

/// Synchronizes `exit_gap:{pk}` after ANY live SELL terminal/abort path (claim void, dispatch
/// void, not_sent, unanswered, or poll) so a manual resume can never reopen or add on top of
/// an unclosed sell shortfall (B09). An exit that still waits puts on record what it leaves.
fn sync_sell_exit_gap(
    c: &Connection,
    cfg: &Config,
    current: &Intent,
    status: Status,
    expected_amount: Amount,
    t: i64,
    reason_override: Option<&str>,
) -> Result<()> {
    if current.side != Side::Sell || exit_waits(c, &current.market, &current.leader, current.dir)? {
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

/// Puts the exit a sale was for back into the queue, in the transaction that closed its
/// order. False when it must not be tried again: the shares then go on record as unsold and
/// opening pauses for them, unless they are a trifle.
fn exit_goes_on(
    c: &Connection,
    cfg: &Config,
    sub: &Submission,
    again: &Again<'_>,
    t: i64,
) -> Result<bool> {
    // `expires` is 0 for an order that a restart found unsent.
    let Some(pe) = sub.exit.as_ref().filter(|_| sub.expires > 0) else {
        return Ok(false);
    };
    if let Some(id) = &sub.lease_id
        && !db::verify_exec_lease(c, id, t)?
    {
        return Ok(false);
    }
    queue_again(c, cfg, pe, again, t)
}

/// So many buys in a row that never left mean that none gets through: opening then pauses.
const UNSENT_BUYS: usize = 3;

/// How many buys in a row never left, from the newest back and `UNSENT_BUYS` at most. A buy
/// that the venue took ends the row, and so does a person's resume. One that was overtaken
/// ([`Stop::Overtaken`]) neither counts nor ends it.
fn unsent_in_a_row(c: &Connection) -> Result<usize> {
    let mut q = c.prepare_cached("SELECT data FROM intents WHERE rowid>? ORDER BY rowid DESC")?;
    let mut rows = q.query([db::resumed(c)?.order])?;
    let mut n = 0;
    while n < UNSENT_BUYS
        && let Some(r) = rows.next()?
    {
        // A record that cannot be read must not keep this order from being voided.
        let Ok(i) = serde_json::from_str::<Intent>(r.get_ref(0)?.as_str()?) else {
            break;
        };
        if i.side == Side::Sell || i.error_code.as_deref() == Some(OVERTAKEN) {
            continue;
        }
        if orders::intent_submitted_to_venue(&i) {
            break;
        }
        n += 1;
    }
    Ok(n)
}

/// Tells how the buy `i` ended, which was voided before the venue took it, as `why` says.
/// It cost nothing and is not sent again, so opening goes on. If a `fault` keeps stopping
/// buys it does not.
fn buy_never_left(c: &Connection, i: &Intent, why: &str, fault: bool, t: i64) -> Result<()> {
    let about = format!(
        "市场 {} · 跟随 {} · {}{}",
        i.market,
        crate::monitor::display_name(c, &i.leader)?,
        i.side.cn(),
        i.dir.cn()
    );
    let mut open = String::new();
    if !db::flag(c, "pause")? && !db::flag(c, "emergency")? {
        open = "，也没有暂停开仓".to_owned();
    }
    if fault && !open.is_empty() {
        let n = unsent_in_a_row(c)?;
        if n >= UNSENT_BUYS {
            return db::pause(
                c,
                &i.hash,
                &format!("连续 {n} 笔买单没有发出，没有花钱。最近一笔：{why}\n{about}"),
            );
        }
        open.push_str(&format!("（连续第 {n} 笔，满 {UNSENT_BUYS} 笔才暂停）"));
    }
    db::emit(
        c,
        &format!("receipt:{}:unsent", i.hash),
        "本人订单核对",
        t,
        &format!("{about} · 未买上，{why}\n没有花钱{open}"),
    )?;
    Ok(())
}

/// What the caller knows of an order that has not left yet, before the checks here.
enum Before<'a> {
    /// Nothing wrong. If one of the checks that every order has to pass fails, this tells
    /// it, given which one.
    Fine(fn(&str) -> String),
    /// This is wrong already, said in full. The checks are not made then.
    Wrong(&'a str),
}

/// Whether an order that has not left yet still may. A fault names what stopped it.
fn check_unsent(
    c: &Connection,
    cfg: &Config,
    (i, sub): (&Intent, &Submission),
    before: Before<'_>,
    t: i64,
) -> Result<Option<Stop>> {
    let fault = match before {
        Before::Wrong(fault) => fault.to_owned(),
        Before::Fine(tell) => {
            // The wallet is only looked at for an order that may go, as it always was: for
            // a sale that look can freeze the market.
            let found = match barred(c, i, sub, t)? {
                None => funds_short(c, cfg, i, sub, t)?,
                found => found,
            };
            let Some(which) = found else {
                // A person has turned this off since, or the bot has, after too many of
                // them came to nothing. Either means the ones that wait as well.
                let early = i.source.starts_with(crate::engine::AHEAD_ID);
                if sub.plan.buy && early && !Risk::buys_ahead(c)? {
                    return Ok(Some(Stop::Overtaken(AHEAD_OFF.to_owned())));
                }
                return Ok(over_limit(c, cfg, i, sub, t)?.map(Stop::Overtaken));
            };
            tell(&which)
        }
    };
    Ok(Some(if sub.plan.buy && trader_sold(c, i, sub)? {
        Stop::Overtaken(SELLS_ALREADY.to_owned())
    } else {
        Stop::Fault(fault)
    }))
}

/// The order `i` had no result and paused opening for it. Now it has ended as `how` says,
/// in a way that pauses nothing: a whole fill, or nothing bought or sold at all. If it
/// alone kept opening paused, opening goes on. Returns whether it does.
fn settled_well(c: &Connection, i: &Intent, how: &str) -> Result<bool> {
    let note = turned_out(c, i, "结果不明", how)?;
    db::unpause(c, &orders::unsettled_key(&i.hash), &note)
}
/// The order `i` still showed as open when it should have matched or ended, and opening
/// paused for that. Now it has ended as `how` says, and the venue's book never held it: it
/// had matched and waited for its settlement on chain, or the book itself ended it. If that
/// alone kept opening paused, opening goes on. Returns whether it does.
fn never_rested(c: &Connection, i: &Intent, how: &str) -> Result<bool> {
    let note = turned_out(c, i, "显示未完成", how)?;
    db::unpause(c, &orders::shown_open_key(&i.hash), &note)
}
/// What became of the order `i`, which paused opening while it `was` as said: for the
/// message that opening goes on, or that it does not.
fn turned_out(c: &Connection, i: &Intent, was: &str, how: &str) -> Result<String> {
    Ok(format!(
        "市场 {} · 跟随 {} · {}{}\n这笔订单之前{was}，现在已确认：{how}\n订单 {}",
        i.market,
        crate::monitor::display_name(c, &i.leader)?,
        i.side.cn(),
        i.dir.cn(),
        i.hash
    ))
}
/// What the pause says for the order `hash`, which the venue still shows as open `waited`
/// milliseconds after it was sent: longer than it takes to reach the book and to match or
/// end there. By the venue's interface description a fill-or-kill order fills completely
/// or is cancelled, and a fill counts once it is settled on chain. An order that matched
/// and waits for that is no reason to keep opening paused once it has its result.
fn shown_open(c: &Connection, hash: &str, waited: i64) -> Result<String> {
    // The pause does not wait for the words about it.
    let order = Intent::by_hash(c, hash)?;
    let of = match &order {
        Some(i) => format!(
            "市场 {} · 跟随 {} · {}{}，",
            i.market,
            crate::monitor::display_name(c, &i.leader)?,
            i.side.cn(),
            i.dir.cn()
        ),
        None => String::new(),
    };
    let next = if !db::lifts_left(c)? {
        "之前几笔订单的结果也确认得太慢，这次不会自动恢复。请检查网络、节点和 Predict 接口，核对持仓后人工解除"
    } else if order.is_some_and(|i| i.ioc && i.side == Side::Buy) {
        // The venue ends such a buy with the part it could fill.
        "结果确认后，如果是全部成交，或者平台自己取消了没成交的部分（这是 IOC 买单，能成交多少算多少），又没有别的暂停原因，会自动恢复开仓。否则（比如平台确认它挂在盘口并已移除）核对持仓后人工解除"
    } else {
        "结果确认后，如果是全部成交，或者平台自己取消、没有成交，又没有别的暂停原因，会自动恢复开仓。否则（比如平台确认它挂在盘口并已移除）核对持仓后人工解除"
    };
    let waited = waited.max(0);
    Ok(format!(
        "市价单发出 {}.{} 秒后平台仍显示未完成，已请求移除并继续核对\n{of}策略订单 {hash}，禁止重复提交\n{next}",
        waited / 1000,
        waited % 1000 / 100
    ))
}
/// Who the venue says ended a cancelled order, where it says: true for its owner, through
/// the API as this bot asks for an order that rests, or on chain. False for the venue itself.
/// The newer protocol gives the reason. The older one gives none. A reason that is not in the
/// venue's list tells as little, and neither does the end of the market: the order may have
/// rested until then.
fn ended_by_owner(status: &Value) -> Option<bool> {
    let why = status["statusReason"].as_str()?.to_ascii_uppercase();
    match why.as_str() {
        "USER" | "ONCHAIN" => Some(true),
        "REJECTED_POST_ONLY"
        | "SELF_TRADE"
        | "NO_MARKET_MATCH"
        | "INSUFFICIENT_BALANCE"
        | "INSUFFICIENT_ALLOWANCE"
        | "INVALID_SIGNATURE"
        | "SELF_EXCLUDED"
        | "SETTLEMENT_FAILED"
        | "ORDERBOOK_UNMATCHABLE"
        | "BLOCKED"
        | "PROTOCOL_HALTED"
        | "SYSTEM" => Some(false),
        _ => None,
    }
}
/// Voids an order that has not left. A buy is over with that. The exit a sale was for goes
/// back into the queue if anything of it is still due; the venue takes requests at `from`.
fn void_unsent(
    c: &Connection,
    cfg: &Config,
    (i, sub): (&Intent, &Submission),
    stop: &Stop,
    from: i64,
    t: i64,
) -> Result<()> {
    let hash = i.hash.as_str();
    let (code, why) = match stop {
        Stop::Fault(why) => (VOID_BEFORE_SEND, why),
        Stop::Overtaken(why) => (OVERTAKEN, why),
        Stop::Exit(Changed::Over(_, why) | Changed::Less(why)) => (OVERTAKEN, why),
    };
    orders::reconcile(c, cfg, hash, Status::Cancelled, Receipt::default(), t)?;
    Intent::update_meta(c, hash, Some(VOID_BEFORE_SEND.into()), None, None)?;
    Intent::update_lifecycle(
        c,
        hash,
        None,
        Some(code.into()),
        Some(why.clone()),
        Some("PREFLIGHT".into()),
    )?;
    // An error had marked it unknown before it left, and opening paused for that alone.
    // That is over first, so that what follows counts and pauses as for any order that
    // never left.
    if i.status == Status::Unknown {
        settled_well(c, i, "没有发出，没有成交")?;
    }
    if sub.plan.buy {
        return buy_never_left(c, i, why, matches!(stop, Stop::Fault(_)), t);
    }
    let again = match (stop, &sub.exit) {
        (Stop::Exit(Changed::Over(reason, note)), Some(pe)) => {
            return call_off(c, pe, hash, (reason, note), t);
        }
        (Stop::Exit(_), _) => Again::Less { hash, why },
        _ => Again::Unsent { hash, why, from },
    };
    if exit_goes_on(c, cfg, sub, &again, t)? {
        return Ok(());
    }
    sync_sell_exit_gap(
        c,
        cfg,
        i,
        Status::Cancelled,
        sub.plan.amount,
        t,
        Some("实盘跟卖提交前作废，存在未平余仓，请核对"),
    )?;
    let about = format!(
        "市场 {} · 跟随 {} · {}{} · {why}",
        i.market,
        crate::monitor::display_name(c, &i.leader)?,
        i.side.cn(),
        i.dir.cn()
    );
    sold_short(c, i, ZERO, why, (hash, &about), t)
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
/// Returns the reason if `orders::reconcile` must be bypassed (intent marked `Status::Unknown`).
/// The order then waits for a person, see `settle`.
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
) -> Result<Option<String>> {
    let Some((why, blocks_reconcile)) = abnormal_fee_check(m, plan, current, r)? else {
        return Ok(None);
    };
    // Recorded and alerted by an earlier check of this order.
    if blocks_reconcile && current.error_message.as_ref() == Some(&why) {
        return Ok(Some(why));
    }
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
            Some(why.clone()),
            Some("RECONCILE".into()),
        )?;
        db::put(c, &orders::unsettled_key(hash), &why)?;
        db::put(c, "funds_ready", &false)?;
        return Ok(Some(why));
    }
    Ok(None)
}

#[cfg(test)]
fn funds_ok_for(
    c: &Connection,
    cfg: &Config,
    i: &Intent,
    sub: &Submission,
    t: i64,
) -> Result<bool> {
    Ok(funds_short(c, cfg, i, sub, t)?.is_none())
}

/// What in the last check of the execution wallet keeps the order `i` from going out, in
/// words for the person who reads why it did not. `None` if the wallet covers it.
fn funds_short(
    c: &Connection,
    cfg: &Config,
    i: &Intent,
    sub: &Submission,
    t: i64,
) -> Result<Option<String>> {
    let Some(state) = db::get::<State>(c, &format!("funds:{}", i.market))? else {
        return Ok(Some("这一场还没有执行钱包的核对结果".to_owned()));
    };
    let (age, most) = (t - state.time, cfg.reconcile_ms.min(10_000));
    if !(-CLOCK_SKEW_MS..=most).contains(&age) {
        return Ok(Some(if age < 0 {
            "执行钱包的核对结果比本机时间还新".to_owned()
        } else {
            format!("执行钱包已 {age} 毫秒没有核对成功，最多 {most} 毫秒")
        }));
    }
    if !state.can_sell {
        return Ok(Some("执行钱包没有给交易合约卖出授权".to_owned()));
    }
    if state.nonce != sub.plan.nonce {
        return Ok(Some("执行钱包的订单序号变了".to_owned()));
    }
    if sub.plan.buy {
        let required_cash = sub.plan.maker.plus(i.fee_hold)?;
        Ok(if !db::flag(c, "funds_ready")? {
            Some("上一笔订单刚发出或钱包核对刚失败，执行钱包还没重新核对好".to_owned())
        } else if !state.orders_clear {
            Some("执行钱包在平台上还有别的挂单".to_owned())
        } else if state.cash < required_cash {
            let (has, needs) = apart(state.cash, required_cash);
            Some(format!("执行钱包现金 {has} U 不够，本单要 {needs} U"))
        } else if state.allowance < required_cash {
            let (has, needs) = apart(state.allowance, required_cash);
            Some(format!(
                "执行钱包给交易合约的 USDT 授权只有 {has} U，本单要 {needs} U"
            ))
        } else {
            None
        })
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
            let (has, needs) = apart(available, required);
            return Ok(Some(format!(
                "执行钱包链上可卖 {has} 份，不够要卖的 {needs} 份"
            )));
        }
        Ok(None)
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
                && sub.plan.ioc == intent.ioc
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
        let stop = if send {
            let before = if intent.status == Status::Pending {
                Before::Fine(untaken)
            } else {
                Before::Wrong("保护状态变化或信号已过期，提交前已作废")
            };
            check_unsent(c, cfg, (&intent, &sub), before, time)?
        } else {
            None
        };
        if let Some(stop) = stop {
            void_unsent(c, cfg, (&intent, &sub), &stop, time, time)?;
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
    // The order type is no part of what is signed. The venue says it back for Predict v2, and
    // where it does for the older exchange too, it has to be the one that was asked for.
    let told = [&status["isFillOrKill"], &status["order"]["isFillOrKill"]];
    let whole_ok = told.iter().all(|x| x.is_null() || **x == !p.ioc);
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
                    && status["strategy"] == "MARKET"
                    && whole_ok,
                "订单查询与签名意图不符"
            );
        }
        Protocol::Predict => {
            let side_ok = match status["side"].as_str() {
                Some("BID") => p.buy,
                Some("ASK") => !p.buy,
                _ => false,
            };
            let tif_ok = status["timeInForce"] == if p.ioc { "IOC" } else { "FOK" };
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
/// A line for the result of a buy that got more shares than it was planned for, or nothing.
/// The venue's interface description sizes a market buy by its cost over the price sent with
/// it, which is the number planned: a book that got cheaper then costs less. Should it fill
/// the whole cost at the better price instead, the shares are more than the share of the
/// trader's that was meant, and the person is told with the result. The cost stays within
/// what was signed either way. Rounding is not told: half a percent, and 0.01 share.
fn more_than_planned(plan: &Plan, got: Amount) -> String {
    let planned = plan.most();
    let more = got.saturating_sub(planned);
    if !plan.buy || more < MIN_SHARES || more.0 <= planned.0 / 200 {
        return String::new();
    }
    format!(
        "\n⚠️ 成交 {} 份，比下单时计划的 {} 份多 {} 份：成交价比下单时的盘口低。花的钱没有超过本单金额",
        short(got),
        short(planned),
        short(more)
    )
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
    ioc: bool,
) -> Result<Status> {
    ensure!(chain <= remote && remote <= expected, "回报与确认份额冲突");
    if chain != remote {
        return Ok(Status::Pending);
    }
    Ok(match status {
        "FILLED" if chain >= least && chain > ZERO => Status::Filled,
        // An IOC order is over once it took what was there, however the venue names that.
        "FILLED" if ioc && chain > ZERO => Status::PartialCancelled,
        "EXPIRED" | "INVALIDATED" | "CANCELLED" if chain > ZERO => Status::PartialCancelled,
        "EXPIRED" | "CANCELLED" => Status::Cancelled,
        "INVALIDATED" => Status::Failed,
        "OPEN" => Status::Pending,
        _ => bail!("未确认的订单状态"),
    })
}
/// Why the venue's answer does not settle an order, in words.
fn mismatch(state: &str, remote: Amount, chain: Amount) -> String {
    if remote != chain {
        format!("交易所说成交 {remote} 份，链上确认 {chain} 份")
    } else if state == "OPEN" {
        "交易所显示还在挂单".to_owned()
    } else {
        format!("交易所给出的状态 {} 对不上这笔订单", clip(state, 32))
    }
}
/// Ends an order the venue did not settle, with `r`, all the fills it got. `code` is kept
/// with an order that got none, and `why` says how this came about.
fn close(
    c: &Connection,
    cfg: &Config,
    hash: &str,
    r: &Receipt,
    code: &str,
    why: &str,
    t: i64,
) -> Result<()> {
    let i = Intent::by_hash(c, hash)?.context("订单丢失")?;
    let buy = i.side == Side::Buy;
    // Without a readable signature record, only the planned size tells a whole fill.
    let plan = job_of(c, hash).map(|job| job.plan);
    let whole = r.qty >= i.expected.qty
        || plan.is_some_and(|p| p.buy && r.qty >= p.taker && r.cash >= p.maker);
    let status = if r.qty == ZERO {
        Status::Cancelled
    } else if whole {
        Status::Filled
    } else {
        Status::PartialCancelled
    };
    // The chain tells what was filled. What became of the rest, nobody has said.
    orders::reconcile_end(c, cfg, hash, status, r.clone(), t, orders::End::Odd)?;
    if r.qty == ZERO {
        Intent::update_meta(c, hash, Some(code.to_owned()), None, None)?;
        let source = if code == BY_HAND {
            "OPERATOR"
        } else {
            "TIMEOUT"
        };
        Intent::update_lifecycle(
            c,
            hash,
            None,
            Some(code.to_owned()),
            Some(why.to_owned()),
            Some(source.to_owned()),
        )?;
    }
    db::put(c, "funds_ready", &false)?;
    sync_sell_exit_gap(c, cfg, &i, status, i.expected.qty, t, None)?;
    if !buy && missed_exit(status, i.requested, i.expected.qty) {
        let id = format!("dust:{hash}");
        let stop = "退出订单未全部成交，已暂停开仓，请核对剩余持仓";
        sold_short(c, &i, r.qty, "订单没有全部成交", (&id, stop), t)?;
    }
    if buy && r.qty > ZERO {
        crate::engine::maybe_emit_hedge_alert(c, cfg, &i.market, t)?;
    }
    let trifle = Intent::by_hash(c, hash)?.map_or(String::new(), |i| trifle_line(&i));
    let body = format!(
        "市场 {} · 跟随 {} · {}{} · {}\n{why}\n订单 {hash}\n累计 {} 份，{} U，费用 {} {}{trifle}\n{}",
        i.market,
        crate::monitor::display_name(c, &i.leader)?,
        i.side.cn(),
        i.dir.cn(),
        orders::terminal_reason_cn((r.qty == ZERO).then_some(code), status, buy),
        r.qty,
        r.cash,
        r.fee_asset,
        if buy && !i.fee_in_cash { "份" } else { "U" },
        Portfolio::load(c, cfg, t)?.summary()
    );
    db::emit(
        c,
        &format!("receipt:{hash}:expired"),
        "本人订单核对",
        t,
        &body,
    )?;
    // The venue never knew the order, and the chain has all of it: nothing is left to look
    // at. An answer that did not fit is, and so is what a person closed.
    if i.status == Status::Unknown && code == UNANSWERED {
        let how = match status {
            Status::Filled => Some("签名已过期，链上记录是全部成交"),
            Status::Cancelled => Some("签名已过期，链上没有成交"),
            _ => None,
        };
        if let Some(how) = how {
            settled_well(c, &i, how)?;
        }
    }
    Ok(())
}
/// A line for the result of a buy that was written off, or nothing.
fn trifle_line(i: &Intent) -> String {
    i.written_off.map_or(String::new(), |cost| {
        format!(
            "\n⚠️ 只买到 {} 份，不到 {} 份以后卖不出去：按亏损记 {} U，不算持仓，这一场还能继续跟",
            i.net_shares(),
            MIN_SHARES,
            price(cost)
        )
    })
}
/// The signature record of an order, if it is there and can be read.
fn job_of(c: &Connection, hash: &str) -> Option<Submission> {
    db::get(c, &format!("job:{hash}")).ok().flatten()
}
/// Closes an order without a result for a person: with the chain's record of it, or, when
/// the ledger cannot take that, with what is booked already. Returns the fills it ends with
/// and what they rest on.
fn close_by_hand(
    tx: &mut Transaction<'_>,
    cfg: &Config,
    i: &Intent,
    t: i64,
) -> Result<(Receipt, String)> {
    let job = job_of(tx, &i.hash);
    let proof = db::get::<Evidence>(tx, &format!("proof:{}", i.hash))
        .ok()
        .flatten()
        .unwrap_or_default();
    let (chain, booked) = (&proof.receipt, &i.filled);
    let fee = match &job {
        Some(job) => abnormal_fee_check(&job.market, &job.plan, i, chain)?,
        None => None,
    };
    let refused = match (&proof.checkpoint, fee) {
        (None, _) => "链上记录一直没有读到".to_owned(),
        (Some(_), Some((why, true))) => format!("链上的成交入不了账，{why}"),
        (Some(_), _) if chain.qty < booked.qty => {
            format!(
                "链上现在只有 {} 份，比已入账的 {} 份少",
                chain.qty, booked.qty
            )
        }
        (Some(read), _) => {
            let note = if job.is_some_and(|job| proof.complete(&job.plan)) {
                "链上记录已经查完，按链上的成交入账".to_owned()
            } else {
                let read = bjt(read.time);
                format!("链上记录只查到 {read}，按查到的成交入账，之后的不会计入")
            };
            let step = tx.savepoint()?;
            match close(&step, cfg, &i.hash, chain, BY_HAND, &by_a_person(&note), t) {
                Ok(()) => {
                    step.commit()?;
                    return Ok((proof.receipt, note));
                }
                Err(e) => format!("链上的成交入不了账，{e}"),
            }
        }
    };
    let note = format!("{refused}。按已入账的份额了结，之外的成交不会计入");
    close(tx, cfg, &i.hash, booked, BY_HAND, &by_a_person(&note), t)?;
    Ok((booked.clone(), note))
}
fn by_a_person(note: &str) -> String {
    format!("由人工了结。{note}")
}
/// The sent orders that still have no result, for a person at the server: what is known
/// about each, why it waits, and what closing it by hand books. With `confirmed`, closes
/// those whose signature has expired. The bot settles an order by itself as soon as it can.
/// This is for what it cannot settle: a fee the ledger does not take, blocks no node serves
/// any more, a chain record that fell below what was booked. Sends and cancels nothing.
pub fn settle(c: &mut Connection, cfg: &Config, confirmed: bool, t: i64) -> Result<String> {
    let mut tx = c.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let hashes = tx
        .prepare("SELECT hash FROM intents WHERE status IN ('UNKNOWN','PENDING') ORDER BY +rowid")?
        .query_map([], |r| r.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    if hashes.is_empty() {
        return Ok("没有等结果的订单，不需要了结".to_owned());
    }
    let mut text = vec![format!("没有结果的订单 {} 笔", hashes.len())];
    let mut due = 0;
    for hash in &hashes {
        let i = Intent::by_hash(&tx, hash)?.context("订单丢失")?;
        let job = job_of(&tx, hash);
        // An order without a readable signature record gets an hour, many times what a
        // signature lasts.
        let ends = job.as_ref().map_or(i.signal_time_ms + 3_600_000, |job| {
            1000 * (job.plan.expiration + EXPIRY_MARGIN_S)
        });
        let sent = match job.map(|job| job.attempted) {
            Some(Some(at)) => format!("{} 发出", bjt(at)),
            Some(None) => "还没有发出".to_owned(),
            None => "签名记录读不出来".to_owned(),
        };
        let why = db::get::<String>(&tx, &orders::unsettled_key(hash))?
            .unwrap_or_else(|| "还没有记录".to_owned());
        let mut one = format!(
            "市场 {} · 跟随 {} · {}{} {} {}\n订单 {hash}，{sent}\n没有结果的原因：{why}\n已入账 {} 份，{} U",
            i.market,
            crate::monitor::display_name(&tx, &i.leader)?,
            i.side.cn(),
            i.dir.cn(),
            i.requested,
            if i.side == Side::Buy { "U" } else { "份" },
            i.filled.qty,
            i.filled.cash,
        );
        if t <= ends {
            one += &format!(
                "\n{} 之前还可能成交，之后机器人会自己核对，现在不能了结",
                bjt(ends)
            );
        } else {
            let (r, note) = close_by_hand(&mut tx, cfg, &i, t)?;
            let done = if confirmed { "已了结" } else { "了结后" };
            one += &format!("\n{done}：{} 份，{} U。{note}", r.qty, r.cash);
            due += 1;
            db::audit(
                &tx,
                "order_settled_by_hand",
                serde_json::json!({"hash": hash, "why": why, "booked": r, "note": note}),
            )?;
        }
        text.push(one);
    }
    if confirmed && due > 0 {
        text.push(format!(
            "已了结 {due} 笔。开仓仍然暂停，核对持仓后执行 {} 恢复",
            crate::check::resume_command(true)
        ));
    } else if due > 0 {
        let first = if db::running(&tx, t)? {
            "机器人会自己核对过期的订单，等了几分钟还没有结果才需要人工了结。"
        } else {
            "机器人没有在运行。先启动它，过期的订单会自己核对，还是没有结果再人工了结。"
        };
        text.push(format!(
            "{first}\n了结前先到平台核对：平台上另有的成交不会计入复盘和策略现金。\n确认了结，执行：{} yes",
            crate::check::SETTLE
        ));
    }
    // Without a yes the text says what a yes would do, and nothing of it is kept.
    if confirmed {
        tx.commit()?;
    }
    Ok(text.join("\n\n"))
}
/// How old the newest block of the confirmed scan may be for an order to be checked no
/// further than that. A round comes every second or two as long as the nodes keep up.
const RECORD_FRESH_MS: i64 = 5_000;
/// How long a check waits for nodes that say they are asked too often, for an order that has
/// stopped opening already.
const LATE_PATIENCE_MS: i64 = 15_000;
/// How long after it was sent an order counts as just sent. Its result is due within a few
/// blocks: the venue holds it for its speed bump, the fill takes a block or two to be mined,
/// and the chain's record counts once it is `blocks` deep.
const JUST_SENT_MS: i64 = 6_000;
/// How soon an order that was just sent is checked again, about one block. Every buy waits
/// for the result of the one before, so a check that comes late by the usual pause between
/// two is time in which nothing can be bought.
const SOON_MS: u64 = 450;
/// Whether `job` was sent so lately that its result is due any moment.
fn just_sent(job: &Job, time: i64) -> bool {
    job.intent.status == Status::Pending
        && (job.send
            || job
                .submission
                .attempted
                .is_some_and(|sent| time - sent <= JUST_SENT_MS))
}
/// How long after its last check an order is checked again: soon if it was just sent, while
/// one that has waited longer keeps to the usual pace beside it. Until `held` the venue takes
/// no request, so that only the chain could tell of the order. That takes half a dozen
/// requests to a node each time, and seldom has the whole of it so early.
fn pause_ms(job: &Job, time: i64, poll_ms: u64, held: i64) -> u64 {
    if just_sent(job, time) && held <= time {
        poll_ms.min(SOON_MS)
    } else {
        poll_ms
    }
}
/// How long it is until `job` is due, which was `checked` last at that time. One that was not
/// checked yet is due now.
fn due_in(job: &Job, checked: Option<i64>, time: i64, poll_ms: u64, held: i64) -> u64 {
    checked.map_or(0, |at| {
        let pause = pause_ms(job, time, poll_ms, held);
        pause.saturating_sub(time.saturating_sub(at).max(0) as u64)
    })
}
/// A check gave way to an order that has yet to be sent. It says nothing of its own order.
#[derive(Debug)]
struct OrderFirst;
impl std::fmt::Display for OrderFirst {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("链上成交还没核对完，先发出新订单")
    }
}
impl std::error::Error for OrderFirst {}
/// Until when the check of a sent order waits for nodes that say they are asked too often. An
/// order without a result by its deadline stops opening, and waiting does not put that off.
fn patience(job: &Job, time: i64, reconcile_ms: i64) -> i64 {
    match job.submission.attempted {
        Some(sent) if job.intent.status == Status::Pending => sent + reconcile_ms,
        _ => time + LATE_PATIENCE_MS,
    }
}
/// A read of the chain for the result of a sent order, by the exchange `$x`. When it fails
/// because a node says that it is asked too often, it is made again, up to `$until`: the
/// request then waits for the node that is ready first. The check used to fail as a whole, and
/// the next one asked again for all that this one had read, while the order ran out of time.
///
/// An order that has yet to be sent comes first: the read ends with [`OrderFirst`].
///
/// A macro for the reason `patient!` of the confirmed scan is one.
macro_rules! result_read {
    ($x:expr, $net:expr, $until:expr, $read:expr) => {
        loop {
            let told = $net.http.limits_told();
            let read = tokio::select! {
                biased;
                read = $read => read,
                () = $x.order_to_send() => Err(anyhow::Error::new(OrderFirst)),
            };
            match read {
                Err(e)
                    if !e.is::<OrderFirst>()
                        && now() < $until
                        && $net.http.limits_told() != told => {}
                done => break done,
            }
        }
    };
}
/// The fills of the order of `job` in the blocks `from` to `end`, as the node has them.
async fn own_logs(net: &Network, job: &Job, from: u64, end: u64) -> Result<Vec<Log>> {
    let plan = &job.submission.plan;
    if plan.protocol == Protocol::Legacy {
        let topics = serde_json::json!([*FILLED, job.hash, topic_address(&plan.wallet)]);
        let exchange = serde_json::json!(plan.exchange);
        return net.http.logs(from, end, exchange, topics).await;
    }
    let (exchange, topics) = (
        serde_json::json!(PREDICT_EXCHANGE),
        serde_json::json!([*ORDERS_MATCHED]),
    );
    let mut matched = vec![];
    for l in net.http.logs(from, end, exchange, topics).await? {
        ensure!(!l.removed, "节点返回已撤销的执行日志");
        // Never silently skip malformed or unknown-version OrdersMatched logs
        // before advancing the evidence checkpoint (ORD-07).
        let raw = l.raw_orders_matched()?;
        if raw.iter().any(|r| r.0 == job.hash && r.1 == plan.wallet) {
            matched.push(l);
        }
    }
    Ok(matched)
}
impl Exchange {
    /// Comes back once an order has been made that is still to be sent.
    async fn order_to_send(&self) {
        loop {
            // Made before the look, this hears of an order that is made right after it.
            let told = self.sends.notified();
            if self.to_send.load(Ordering::Acquire) {
                return;
            }
            told.await;
        }
    }
    /// The block up to which an order is checked: as a rule the newest of the confirmed scan,
    /// `head`. The scan keeps the record of every watched wallet and asks for much more than
    /// one order needs. When the nodes allow few requests it falls behind, and an order that
    /// waited for it would have no result in time. So once `head` is old, the block that a
    /// wallet check would take now counts, which is as far below the tip. Not while a
    /// reorganisation has `stopped` everything: then a person decides what stands.
    ///
    /// Also whether the node that is asked first has just given that block.
    ///
    /// For an order that was sent `lately` the node is asked as well, although the scan is
    /// not behind: its newest block is up to one of its rounds old, and the order's result
    /// would wait that much longer for nothing.
    async fn up_to(
        &self,
        net: &Network,
        head: &Head,
        stopped: bool,
        lately: bool,
    ) -> Result<(Head, bool)> {
        let t = now();
        if stopped || (!lately && t - head.time <= RECORD_FRESH_MS) {
            return Ok((head.clone(), false));
        }
        let oldest = t - net.cfg.reconcile_ms.min(10_000);
        let depth = self.depth(net, true).await?;
        let (_, own, _) = confirmed(&net.http, depth, oldest).await?;
        Ok(if own.height > head.height {
            (own, true)
        } else {
            // The same block as the record has: it needs no second asking for.
            let same = own.height == head.height && own.hash == head.hash;
            (head.clone(), same)
        })
    }
    async fn evidence(&self, net: &Network, job: &Job) -> Result<Evidence> {
        let k = format!("proof:{}", job.hash);
        let key = k.clone();
        let mut e = net
            .db
            .run(move |c| Ok(db::get::<Evidence>(c, &key)?.unwrap_or_default()))
            .await?;
        let (head, stopped) = net
            .db
            .run(|c| Ok((db::get::<Head>(c, "head")?, db::flag(c, "reorg")?)))
            .await?;
        let head = head.context("尚无确认快照")?;
        let until = patience(job, now(), net.cfg.reconcile_ms);
        if let Some(prev) = &e.checkpoint
            && !result_read!(self, net, until, net.http.stands(prev))?
        {
            // Once the confirmed scan has started again after a reorganisation, the fills of
            // this order are read again from the block it was signed at. Until then the scan
            // relies on the replaced blocks too, and decides what becomes of them.
            ensure!(
                result_read!(self, net, until, net.http.stands(&head))?,
                "核对执行记录期间区块头变化"
            );
            let (key, hash, at) = (k.clone(), job.hash.clone(), prev.height);
            net.db
                .atomic(move |c| {
                    c.execute("DELETE FROM kv WHERE key=?", [&key])?;
                    c.execute(
                        "DELETE FROM raw WHERE source='own' AND id>?1||':' AND id<?1||';'",
                        [&hash],
                    )?;
                    db::audit(
                        c,
                        "proof_restarted",
                        serde_json::json!({"hash": hash, "block": at}),
                    )
                })
                .await?;
            e = Evidence::default();
        }
        let from = e
            .checkpoint
            .as_ref()
            .map_or(job.submission.from, |prev| prev.height);
        let lately = just_sent(job, now());
        let (head, given) =
            result_read!(self, net, until, self.up_to(net, &head, stopped, lately))?;
        if from >= head.height {
            return Ok(e);
        }
        let near = net.cfg.max_block_range;
        let mut reach = net.cfg.catch_up_block_range.max(near);
        let (last, rows) = loop {
            let end = head.height.min(from + reach);
            // A node that has yet to see the last of these blocks leaves out what is in it
            // without a word. So it is asked for that block before it is asked for the logs.
            let last = if given && end == head.height {
                head.clone()
            } else {
                result_read!(self, net, until, net.http.header(end))?
            };
            let told = net.http.limits_told();
            match result_read!(self, net, until, own_logs(net, job, from + 1, end)) {
                // The node may give fewer blocks at once than it was asked for.
                Err(e)
                    if end > from + near
                        && !e.is::<OrderFirst>()
                        && net.http.limits_told() == told =>
                {
                    reach = near;
                }
                rows => break (last, rows?),
            }
        };
        let end = last.height;
        let mut blocks = BTreeMap::from([(end, last.clone())]);
        let mut logs = vec![];
        for mut l in rows {
            let (n, _) = l.order()?;
            ensure!(n > from && n <= end && !l.removed, "执行日志区块异常");
            let h = match blocks.entry(n) {
                Entry::Occupied(read) => read.into_mut(),
                Entry::Vacant(new) => {
                    new.insert(result_read!(self, net, until, net.http.header(n))?)
                }
            };
            ensure!(
                l.block_hash
                    .as_ref()
                    .is_some_and(|s| s.eq_ignore_ascii_case(&h.hash)),
                "节点返回的执行日志与区块头不是同一个区块"
            );
            l.block_timestamp = Some(format!("0x{:x}", h.time / 1000));
            logs.push(l);
        }
        // Nothing of this step is stored yet. The next poll reads it again.
        ensure!(
            result_read!(self, net, until, net.http.header(end))?.hash == last.hash
                && (end < head.height || head.hash == last.hash),
            "核对执行记录期间区块头变化"
        );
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
                Ok(e)
            })
            .await
    }
    /// Marks an order unknown, which stops opening until a person has looked, and keeps why
    /// it has no result yet.
    async fn unknown(&self, net: &Network, h: &str, why: &str) -> Result<()> {
        self.unknown_with_error(net, h, why, None, None).await
    }
    async fn unknown_with_error(
        &self,
        net: &Network,
        h: &str,
        why: &str,
        error_code: Option<String>,
        error_message: Option<String>,
    ) -> Result<()> {
        let (key, why) = (h.to_owned(), clip(why, 160));
        let cfg = net.cfg.clone();
        net.db
            .atomic(move |c| {
                let i = Intent::by_hash(c, &key)?.context("缺少未决订单")?;
                // It got its result meanwhile, also from a person at the server.
                if !i.status.open() {
                    return Ok(());
                }
                let kept = orders::unsettled_key(&key);
                if db::get::<String>(c, &kept)?.as_ref() != Some(&why) {
                    db::put(c, &kept, &why)?;
                }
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
    /// Why the market and its book no longer carry the order of `j` as it was made, in
    /// words for the person who reads why it was not sent. `None` if they still do.
    async fn stale_market(net: &Network, j: &Job) -> Option<String> {
        let t = now();
        let cache = net.cache.read().await;
        let Some(m) = cache.markets.get(&j.intent.market) else {
            return Some("这一场已经不在跟踪的市场里".to_owned());
        };
        let mut terms = j.submission.market.clone();
        // valid_until is not serialized. Only fresh venue state may extend it.
        terms.valid_until = m.valid_until;
        if m != &terms {
            let which = terms_changed(m, &terms);
            return Some(format!("这一场的{which}在决策后变了"));
        }
        if t > m.valid_until {
            return Some(if m.valid_until == 0 {
                "这一场的市场信息没有刷新成功，或平台显示还不能交易".to_owned()
            } else {
                let late = t - m.valid_until;
                format!("这一场的市场信息过期了 {late} 毫秒")
            });
        }
        if !(m.trade_open()..m.end).contains(&t) {
            let which = if t >= m.end {
                "这一场已经收盘"
            } else {
                "这一场还没到能交易的时间"
            };
            return Some(which.to_owned());
        }
        let Some(book) = cache.books.get(&m.id) else {
            return Some("这一场当时没有盘口数据".to_owned());
        };
        let (age, most) = (t - book.time, net.cfg.book_age);
        if !(-CLOCK_SKEW_MS..=most).contains(&age) {
            return Some(if age < 0 {
                format!("盘口时间比本机时间晚 {} 毫秒", -age)
            } else {
                format!("盘口已 {age} 毫秒没有更新，最多 {most} 毫秒")
            });
        }
        let p = &j.submission.plan;
        let Ok(levels) = book.levels(j.intent.dir, j.intent.side) else {
            return Some("盘口数据无效".to_owned());
        };
        let limit = j.intent.limit;
        let off_tick = |price: Amount| format!("盘口价 {price} 不在最小价位上");
        // The best price there is against the order's limit.
        let best = levels.first().map(|l| l.0);
        if p.buy {
            // Exact integer sweep: spending up to `p.maker` across valid ask levels `<= limit`
            // must yield at least the signed minimum `p.taker` shares.
            let mut cash_left = U256::from(p.maker.0);
            let mut shares = U256::ZERO;
            let one = U256::from(SCALE);
            let target = U256::from(p.taker.0);
            for (price, size) in levels {
                if !price.0.is_multiple_of(m.tick()) {
                    return Some(off_tick(price));
                }
                if price > limit {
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
                    return None;
                }
            }
            if shares >= target {
                return None;
            }
            Some(match best {
                None => "盘口没有卖单".to_owned(),
                Some(ask) if ask > limit => format!("卖一 {ask} 已高于限价 {limit}"),
                Some(_) => format!("限价 {limit} 以内的卖单不够买本单"),
            })
        } else {
            // Exact integer sweep: selling `p.maker` shares across valid bid levels `>= limit`
            // must yield at least `p.taker` USDT.
            let mut left = U256::from(p.maker.0);
            let mut proceeds = U256::ZERO;
            let one = U256::from(SCALE);
            let min_usdt = U256::from(p.taker.0);
            for (price, size) in levels {
                if !price.0.is_multiple_of(m.tick()) {
                    return Some(off_tick(price));
                }
                if price < limit {
                    break;
                }
                let take = left.min(U256::from(size.0));
                proceeds += (take * U256::from(price.0)) / one;
                left -= take;
                if left == U256::ZERO {
                    return (proceeds < min_usdt)
                        .then(|| "按现在的买单卖出，到手不到本单的最低金额".to_owned());
                }
            }
            Some(match best {
                None => "盘口没有买单".to_owned(),
                Some(bid) if bid < limit => format!("买一 {bid} 已低于限价 {limit}"),
                Some(_) => format!("限价 {limit} 以上的买单不够卖本单"),
            })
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
        // What is wrong before the ledger is looked at, if anything.
        let wrong = match &session {
            Ok(_) => Self::stale_market(net, j)
                .await
                .map(|which| unsigned(&which)),
            Err(e) => Some(format!(
                "登录交易所失败（{}），未提交订单",
                clip(&e.to_string(), 80)
            )),
        };
        // A login the venue has put off fails again until then.
        let from = self.api.wait_until();
        let hash = j.hash.clone();
        let sub = j.submission.clone();
        let cfg = net.cfg.clone();
        let engine = net.engine.clone();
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
                let order = (&intent, &sub);
                let lost = unsigned(LEASE_LOST);
                let before = match (&wrong, lease_ok) {
                    (Some(wrong), _) => Before::Wrong(wrong),
                    (None, false) => Before::Wrong(&lost),
                    (None, true) => Before::Fine(unsigned),
                };
                let mut stop = check_unsent(c, &cfg, order, before, t)?;
                if stop.is_none() {
                    // What the trader has done since. The feed brings a sale of theirs a
                    // while before the ledger has it.
                    let i = &intent;
                    if sub.plan.buy {
                        stop = engine
                            .sale_on_its_way(&i.market, &i.leader, i.dir, t)
                            .then(|| Stop::Overtaken(SELLS_ALREADY.to_owned()));
                    } else if let Some(pe) = &sub.exit {
                        stop = engine
                            .exit_changed(c, pe, &sub.market, sub.plan.amount, t)?
                            .map(Stop::Exit);
                    }
                }
                if let Some(stop) = stop {
                    void_unsent(c, &cfg, order, &stop, from, t)?;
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
                net.engine.mark_exits_dirty();
                self.try_drain_exits(net, &j.submission.market.id).await;
            }
            return Ok(());
        }
        let started = Instant::now();
        let mut steps = orders::Sending {
            marked_ms: Some(now()),
            ..Default::default()
        };
        let session = session?;
        let result = self
            .api
            .submit(
                &j.submission.plan,
                j.submission.expires,
                &session,
                &mut steps,
            )
            .await;
        // From the marker to the answer. An order whose request never started took no time of
        // the venue's, and has none here.
        let elapsed = steps.sent_ms.map(|_| started.elapsed().as_micros() as i64);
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
                Intent::note_sending(c, &hash_meta, steps)?;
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
                // It is over and says why itself. The order check did not fail.
                return self.not_sent(net, &j.hash, why).await;
            } else if let Some(he) = e.downcast_ref::<VenueHttpError>() {
                self.unknown_with_error(
                    net,
                    &j.hash,
                    &e.to_string(),
                    he.error_code.clone(),
                    he.error_message.clone(),
                )
                .await?;
            } else {
                self.unknown_with_error(
                    net,
                    &j.hash,
                    &e.to_string(),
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
        // Until then the venue takes no request at all.
        let from = self.api.wait_until();
        let cleared_market = net
            .db
            .atomic(move |c| {
                let i = Intent::by_hash(c, &key)?.context("缺少未决订单")?;
                if i.status == Status::Pending {
                    let t = now();
                    orders::reconcile(c, &cfg, &key, Status::Cancelled, Receipt::default(), t)?;
                    Intent::update_meta(c, &key, Some(format!("{NOT_SENT}{reason}")), None, None)?;
                    Intent::update_lifecycle(
                        c,
                        &key,
                        None,
                        err_code.clone(),
                        err_msg.clone().or_else(|| Some(reason.to_owned())),
                        Some(cancel_src),
                    )?;
                    let detail_suffix = match (&err_code, &err_msg) {
                        (Some(code), Some(msg)) => format!(" [{code}: {msg}]"),
                        (Some(code), None) => format!(" [{code}]"),
                        (None, Some(msg)) => format!(" [{msg}]"),
                        (None, None) => String::new(),
                    };
                    let why = format!("{reason}{detail_suffix}");
                    let what = format!("订单未发出（{why}），已作废");
                    if i.side == Side::Buy {
                        buy_never_left(c, &i, &what, true, t)?;
                        return Ok(Some(i.market));
                    }
                    let again = Again::Unsent {
                        hash: &key,
                        why: &why,
                        from,
                    };
                    let goes_on = match db::get::<Submission>(c, &format!("job:{key}"))? {
                        Some(sub) => exit_goes_on(c, &cfg, &sub, &again, t)?,
                        None => false,
                    };
                    if goes_on {
                        return Ok(Some(i.market));
                    }
                    sync_sell_exit_gap(
                        c,
                        &cfg,
                        &i,
                        Status::Cancelled,
                        i.expected.qty,
                        t,
                        Some("实盘跟卖订单未发出，存在未平余仓，请核对"),
                    )?;
                    let leader = crate::monitor::display_name(c, &i.leader)?;
                    let stop = format!(
                        "市场 {} · 跟随 {leader} · {}{} · {what}",
                        i.market,
                        i.side.cn(),
                        i.dir.cn()
                    );
                    sold_short(c, &i, ZERO, &what, (&key, &stop), t)?;
                    return Ok(Some(i.market));
                }
                Ok(None)
            })
            .await?;
        self.recheck.notify_one();
        if let Some(mid) = cleared_market {
            net.engine.mark_exits_dirty();
            self.try_drain_exits(net, &mid).await;
        }
        Ok(())
    }
    /// The venue does not settle this order: it has no record of it, is down, or gives an
    /// answer that does not fit, as `why` says. Once the chain's record of the order is
    /// complete, that is the receipt, for an order without fills as well. Until then the
    /// order waits.
    async fn settle_by_chain(
        &self,
        net: &Network,
        job: &Job,
        proof: Evidence,
        code: &'static str,
        why: anyhow::Error,
    ) -> Result<()> {
        let sub = job.submission.clone();
        if !proof.complete(&sub.plan) {
            return Err(why);
        }
        let check = if code == UNUSABLE {
            "，请到平台核对这笔订单"
        } else {
            ""
        };
        let note = format!("{why}。签名已过期，按链上确认的成交入账{check}");
        let (hash, cfg) = (job.hash.clone(), net.cfg.clone());
        let refused = net
            .db
            .atomic(move |c| {
                let current = Intent::by_hash(c, &hash)?.context("订单丢失")?;
                // Closed by a person at the server meanwhile.
                if !current.status.open() {
                    return Ok(None);
                }
                let (r, t) = (&proof.receipt, now());
                if let Some(why) = record_abnormal_fee_if_any(
                    c,
                    &cfg,
                    &sub.market,
                    &sub.plan,
                    &current,
                    &hash,
                    r,
                    t,
                )? {
                    return Ok(Some(why));
                }
                close(c, &cfg, &hash, r, code, &note, t)?;
                keep_sooner(c, &cfg, &current, &proof)?;
                let sent = current.sent_ms().or(sub.attempted).unwrap_or(sub.created);
                Intent::update_meta(c, &hash, None, None, Some((t - sent).max(0)))?;
                Ok(None)
            })
            .await?;
        if let Some(why) = refused {
            bail!(why);
        }
        self.recheck.notify_one();
        self.try_drain_exits(net, &job.submission.market.id).await;
        Ok(())
    }
    async fn poll(&self, net: &Network, job: &Job) -> Result<()> {
        let answer = match self
            .api
            .lookup(job.submission.plan.protocol, &job.hash)
            .await
        {
            Ok(v) if v.is_null() => Err((UNANSWERED, anyhow!("交易所查不到这笔订单"))),
            Ok(v) => verify_lookup(&v, job)
                .map(|(state, qty)| (state, qty, ended_by_owner(&v)))
                .map_err(|e| (UNUSABLE, e)),
            Err(e) => Err((UNANSWERED, e)),
        };
        let (state, remote, by_owner) = match answer {
            Ok(v) => v,
            Err((code, why)) => {
                let proof = match self.evidence(net, job).await {
                    Err(e) if !e.is::<OrderFirst>() => bail!("{why}；{e}"),
                    proof => proof?,
                };
                return self.settle_by_chain(net, job, proof, code, why).await;
            }
        };
        let hash = job.hash.clone();
        let cfg = net.cfg.clone();
        let attempted = job.submission.attempted.context("未调度订单")?;
        let mut cancel_err = None;
        let mut cancel_requested_now = job.submission.cancel_requested;
        let mut book_empty = job.submission.not_held;
        let mut removal_unclear = job.submission.removal_unclear;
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
            let (shown, waited) = (hash.clone(), now() - attempted);
            // Whether to ask, and if so whether an earlier request had no clear answer.
            let asks = net
                .db
                .atomic(move |c| {
                    if db::flag(c, "reconcile_only")? {
                        return Ok(None);
                    }
                    if let Some(lid) = lease_id.as_deref()
                        && !db::verify_exec_lease(c, lid, now())?
                    {
                        return Err(anyhow::Error::new(db::ExecLeaseLost(format!(
                            "执行租约已失效，禁止执行撤单（instance={lid}）"
                        ))));
                    }
                    let mut sub = db::get::<Submission>(c, &key)?.context("无原始意图")?;
                    if sub.cancel_requested {
                        return Ok(None);
                    }
                    let why = shown_open(c, &shown, waited)?;
                    db::pause(c, &orders::shown_open_key(&shown), &why)?;
                    // So it is until the answer says more, also if the bot stops before that.
                    let earlier = std::mem::replace(&mut sub.removal_unclear, true);
                    db::put(c, &key, &sub)?;
                    Ok(Some(earlier))
                })
                .await?;
            if let Some(earlier) = asks {
                let answer = self.api.cancel_owned(&job.submission.plan).await;
                // Removed, the order had rested in the book. A no-op says the book was not
                // holding it: it had matched, or had ended already. After a request without a
                // clear answer it may have ended by that one. Until the book has let go of the
                // order (`Pending` and `Rejected` do not say so) the next poll asks again.
                (cancel_requested_now, removal_unclear) = match &answer {
                    Ok(CancelOutcome::Removed) => (true, false),
                    Ok(CancelOutcome::Noop) => (true, earlier),
                    // Too early to remove it, or the request never got there.
                    Ok(CancelOutcome::Rejected) => (false, earlier),
                    Err(e) if e.is::<NotSent>() => (false, earlier),
                    Ok(CancelOutcome::Pending) | Err(_) => (false, true),
                };
                book_empty = matches!(answer, Ok(CancelOutcome::Noop)) && !earlier;
                if cancel_requested_now || !removal_unclear {
                    let key = format!("job:{hash}");
                    net.db
                        .atomic(move |c| {
                            let mut sub = db::get::<Submission>(c, &key)?.context("无原始意图")?;
                            if !sub.cancel_requested {
                                sub.cancel_requested = cancel_requested_now;
                                sub.not_held = book_empty;
                                sub.removal_unclear = removal_unclear;
                                db::put(c, &key, &sub)?;
                            }
                            Ok(())
                        })
                        .await?;
                }
                cancel_err = answer.err();
            }
        }
        let proof = self.evidence(net, job).await?;
        let r = proof.receipt.clone();
        let p = &job.submission.plan;
        let least = if p.buy { p.taker } else { p.amount };
        let max_qty = p.max_shares(job.submission.market.tick());
        let why = mismatch(&state, remote, r.qty);
        let complete = proof.complete(p);
        let seen = proof.checkpoint.as_ref().map_or(0, |h| h.time);
        let mut result = match final_state(&state, remote, r.qty, max_qty, least, p.ioc) {
            // The chain brings nothing more, so this answer will not fit any better.
            Err(_) | Ok(Status::Pending) if complete => {
                return self
                    .settle_by_chain(net, job, proof, UNUSABLE, anyhow!(why))
                    .await;
            }
            Err(_) => bail!(why),
            Ok(v) => v,
        };
        let t = now();
        // A terminal response may arrive while the last fills are still awaiting
        // confirmations. Require the same status and quantity on a subsequent
        // lookup, plus a canonical checkpoint newer than the first observation,
        // unless the chain's record is complete already.
        let key = format!("terminal:{hash}");
        let mut first_terminal_ms: Option<i64> = None;
        if matches!(
            result,
            Status::Cancelled | Status::Failed | Status::PartialCancelled
        ) {
            let state_copy = state.clone();
            let (stable, first_ts) = net
                .db
                .atomic(move |c| {
                    if let Some((old, qty, first)) = db::get::<(String, Amount, i64)>(c, &key)?
                        && old == state_copy
                        && qty == remote
                    {
                        return Ok((complete || seen > first, Some(first)));
                    }
                    db::put(c, &key, &(state_copy, remote, t))?;
                    Ok((complete, Some(t)))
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
            let why = if first_terminal_ms.is_some() {
                "交易所已给出结果，等链上再次确认"
            } else {
                &why
            };
            self.unknown(net, &hash, why).await?;
        }
        // The venue took the order out of its book for the bot, as far as the bot can tell:
        // its removal was answered, and not with a book that was not holding the order.
        let taken_out = cancel_requested_now && !book_empty && !removal_unclear;
        // The bot's removal ended the order only then, unless the venue itself says who
        // did. Asked for an order its book was not holding, the venue changes nothing,
        // and what ends the order is the venue's own doing.
        let ours = state == "CANCELLED" && cancel_requested_now && by_owner.unwrap_or(taken_out);
        // Whether the order ended without having rested in the book: it filled, or the
        // book itself cancelled it. For the latter a removal has to have found nothing to
        // remove, or the venue has to give a reason of its own.
        let unrested = !taken_out
            && by_owner != Some(true)
            && match state.as_str() {
                "FILLED" => true,
                "CANCELLED" => book_empty || by_owner == Some(false),
                _ => false,
            };
        // How the venue ends an order that took what it could: by itself. Not so if it calls
        // the order invalid, if the owner or the chain cancelled it, or if the bot had to ask
        // for its removal and the book may have held it.
        let asked = cancel_requested_now || removal_unclear;
        let end = match state != "INVALIDATED" && by_owner != Some(true) && (!asked || unrested) {
            true => orders::End::Usual,
            false => orders::End::Odd,
        };
        let terminal_code: Option<String> = if matches!(
            result,
            Status::Cancelled | Status::Failed | Status::PartialCancelled
        ) {
            Some(if ours {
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
            Some(if ours {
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
        let exit_of = job.submission.clone();
        let (terminal, shadow_rq_recorded) = net.db.atomic(move |c|{
            let current=Intent::by_hash(c,&hash)?.context("订单丢失")?;
            // Closed by a person at the server meanwhile.
            if !current.status.open(){return Ok((false,false))}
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
            )?.is_some() {
                return Ok((false, false));
            }
            let delta=orders::reconcile_end(c,&cfg,&hash,status,r.clone(),t,end)?;
            if !matches!(status,Status::Pending|Status::Unknown){
                keep_sooner(c, &cfg, &current, &proof)?;
                let marked = db::get::<i64>(c, &format!("transmit:{hash}"))?.unwrap_or(attempted);
                let total_ms = (t-marked).max(0);
                c.execute("UPDATE decisions SET fill_us=max(0,?-coalesce(submit_us,0)) WHERE intent=?",params![total_ms*1000,hash])?;
                // From the request on, where it is known when that was.
                let sent = current.sent_ms().unwrap_or(marked);
                let venue_ms = first_terminal_ms.map(|ft| (ft - sent).max(0));
                Intent::update_meta(c, &hash, terminal_code.clone(), venue_ms, Some((t-sent).max(0)))?;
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
                    // An order that filled is done. What it leaves was never in it: the book
                    // had no bids for that when the order was made. It may have some now.
                    let missed = missed_exit(status, current.requested, expected.amount);
                    let goes_on = missed
                        && status == Status::Filled
                        && exit_goes_on(c, &cfg, &exit_of, &Again::Rest, t)?;
                    if !goes_on {
                        sync_sell_exit_gap(c, &cfg, &current, status, expected.amount, t, None)?;
                        if missed {
                            let id = format!("dust:{hash}");
                            let stop = "退出没有全部成交，已暂停开仓，请核对剩余持仓";
                            if status == Status::Failed {
                                // The venue calls the order invalid. That is a reason to look
                                // whatever the size.
                                db::pause(c, &id, stop)?;
                            } else {
                                let why = "订单没有全部成交";
                                sold_short(c, &current, r.qty, why, (&id, stop), t)?;
                            }
                        }
                    }
                }
                if r.qty > ZERO {
                    // The match came before the block that shows it, whose time is given in
                    // whole seconds.
                    bids_taken(c, &current, seen + 1000)?;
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
            let detail_line = if updated_meta.written_off.is_some() {
                format!("{}{timing_line}", trifle_line(&updated_meta))
            } else if expected.buy && r.qty > ZERO {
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
                if current.ioc {
                    flags.push_str(" · IOC");
                }
                if let Some(ms) = current.waited_ms {
                    flags.push_str(&format!(" · 等回落 {ms}ms"));
                }
                let more = more_than_planned(&expected, r.qty);
                format!(
                    "\n{mode_tag}预算 {} U{flags} · 目标均价 {}，我方均价 {}{gap} · {holding_part}{more}{timing_line}",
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
            // Last, after all that this result itself can pause for.
            let well = match status {
                Status::Filled => Some(("全部成交", "全部成交")),
                Status::Cancelled => Some(("没有成交", "没有成交，是平台自己取消的")),
                // What an IOC buy is for: the part the book had, and the rest cancelled.
                Status::PartialCancelled
                    if current.ioc && current.side == Side::Buy && end == orders::End::Usual =>
                {
                    Some(("部分成交", "部分成交，其余按 IOC 取消"))
                }
                _ => None,
            };
            if let Some((how, how_shown)) = well {
                // Opening paused because the order still showed as open when it should
                // have matched or ended.
                let shown = db::paused_for(c, &orders::shown_open_key(&hash))?;
                if current.status == Status::Unknown {
                    settled_well(c, &current, how)?;
                }
                if shown {
                    // One that rested in the book stays for a person to look at.
                    if unrested {
                        never_rested(c, &current, how_shown)?;
                    }
                } else if current.status == Status::Pending {
                    db::settled_in_time(c)?;
                }
            }
            Ok((!matches!(status,Status::Pending|Status::Unknown), shadow_rq))
        }).await?;
        if shadow_rq_recorded {
            net.engine.mark_shadow_requotes_dirty();
        }
        if terminal {
            // Opening waits for a wallet check after every order. Check now, not in 3 s.
            self.recheck.notify_one();
            if !job.submission.plan.buy {
                net.engine.mark_exits_dirty();
            }
            // BUG 09: Drain any queued independent wallet exits on this market immediately.
            self.try_drain_exits(net, &job.submission.market.id).await;
        } else if let Some(e) = cancel_err {
            return Err(e);
        }
        Ok(())
    }
    /// Looks once more at the blocks that orders got their result by before those were
    /// `blocks` deep, at each that is by now. The chain does not take back what it has made
    /// final, but what that is a node says, and a node can be wrong. A sale that is gone
    /// again leaves shares in the wallet that the ledger has sold, which nothing else would
    /// tell of.
    ///
    /// `at` is the block the wallet was just read at, so the tip is `FINAL_DEPTH` above it
    /// or further.
    pub(super) async fn look_again(&self, net: &Network, at: u64) -> Result<()> {
        type Kept = (String, Head, bool);
        let kept = net
            .db
            .run(|c| {
                let mut q = c.prepare_cached(
                    "SELECT substr(key,8),value FROM kv WHERE key>'sooner:' AND key<'sooner;'",
                )?;
                let rows =
                    q.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?;
                rows.map(|row| {
                    let (hash, kept) = row?;
                    Ok((hash, serde_json::from_str::<Kept>(&kept)?))
                })
                .collect::<Result<Vec<_>>>()
            })
            .await?;
        for (hash, (market, block, missed)) in kept {
            if at + FINAL_DEPTH < block.height + net.cfg.blocks {
                continue;
            }
            let stands = net.http.stands(&block).await?;
            net.db
                .atomic(move |c| {
                    let key = format!("{SOONER}{hash}");
                    if !stands && !missed {
                        // Nodes can disagree for a moment. The next check asks again.
                        return db::put(c, &key, &(&market, &block, true));
                    }
                    c.execute("DELETE FROM kv WHERE key=?", [&key])?;
                    if stands {
                        return Ok(());
                    }
                    let i = Intent::by_hash(c, &hash)?.context("订单丢失")?;
                    db::audit(
                        c,
                        "block_gone",
                        serde_json::json!({"hash": hash, "block": block}),
                    )?;
                    let what = format!(
                        "订单 {hash}：{}{} {} 份",
                        i.side.cn(),
                        i.dir.cn(),
                        short(i.filled.qty)
                    );
                    db::lock_with(c, &market, BLOCK_GONE, &what)
                })
                .await?;
        }
        Ok(())
    }
    /// Has the follow-sells that wait in `market_id` looked at. False if that failed, so
    /// that a caller on a timer does not come back at once.
    pub(in crate::net) async fn try_drain_exits(&self, net: &Network, market_id: &str) -> bool {
        if !net.engine.has_pending_exits_for(market_id) {
            return true;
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
            match net
                .db
                .urgent(move |c| engine.drain_pending_exits(c, &m_live, b_live.as_ref(), now()))
                .await
            {
                Ok(drained) if drained.iter().any(|d| d.intent.is_some()) => {
                    self.wake.notify_one();
                }
                Ok(_) => {}
                Err(e) => {
                    // The engine may have noted a state that was then rolled back.
                    net.engine.mark_exits_dirty();
                    eprintln!("市场 {market_id} 排队的跟卖没能处理，稍后再试：{e:#}");
                    return false;
                }
            }
        }
        true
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
        // When each order without a result was last checked, and what went wrong then.
        let mut checked = HashMap::<String, (i64, Option<String>)>::new();
        let poll_ms = net.cfg.poll_ms;
        loop {
            let cfg = Arc::clone(&net.cfg);
            // Whatever has been made up to here is found below.
            self.to_send.store(false, Ordering::Release);
            let news = self.news.swap(false, Ordering::AcqRel);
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
                net.engine.mark_exits_dirty();
                for mid in &voided {
                    self.try_drain_exits(net, mid).await;
                }
            }
            if !jobs.is_empty() {
                let due = |j: &Job, checked: &HashMap<String, (i64, Option<String>)>| {
                    let last = checked.get(&j.hash).map(|(at, _)| *at);
                    due_in(j, last, now(), poll_ms, self.api.wait_until())
                };
                checked.retain(|hash, _| jobs.iter().any(|j| j.hash == *hash));
                let mut order_first = false;
                for j in &jobs {
                    if !j.send && !news && due(j, &checked) > 0 {
                        continue;
                    }
                    let mut failed = None;
                    let result = if j.send {
                        self.dispatch(net, j).await
                    } else {
                        self.poll(net, j).await
                    };
                    if let Err(e) = result {
                        // Says nothing of the order under check, however long it has waited.
                        order_first = e.is::<OrderFirst>();
                        if order_first {
                            break;
                        }
                        let why = e.to_string();
                        if gives_up(j, now(), net.cfg.reconcile_ms) {
                            self.unknown(net, &j.hash, &why).await?;
                        }
                        failed = Some(why);
                    }
                    checked.insert(j.hash.clone(), (now(), failed));
                }
                if order_first {
                    if news {
                        self.news.store(true, Ordering::Release);
                    }
                    continue;
                }
                // An order that is not due yet still counts with what its last check said.
                let failed = jobs.iter().find_map(|j| checked.get(&j.hash)?.1.clone());
                net.health_of("本人订单检查", failed.map_or(Ok(()), Err))
                    .await?;
                let next = jobs.iter().map(|j| due(j, &checked)).min();
                let rest = Duration::from_millis(next.unwrap_or(poll_ms));
                tokio::select! {_=self.wake.notified()=>{},_=sleep(rest)=>{}}
            } else {
                checked.clear();
                tokio::select! {_=self.wake.notified()=>{},_=sleep(Duration::from_secs(2))=>{}}
            }
        }
    }
}

#[cfg(test)]
mod tests;
