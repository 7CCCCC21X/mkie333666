//! Follow-sells that cannot go out at once.
//!
//! When a trader we follow sells, our share of it goes as well. If that cannot be sold at
//! this moment, the exit waits in `kv["pending_exits"]` and is tried again on every book
//! update, wallet check and finished order of its market, for [`QUEUED_EXIT_TTL_MS`]. Only
//! then is it given up: the unsold shares go on record and opening pauses.
//!
//! The trader's holding is looked at again before each try, so shares they have bought back
//! meanwhile are not sold. An order that left for the venue is never repeated from here,
//! whatever became of it.
use super::{Decision, Engine, ExitGap, Target, source_faults};
use crate::{
    config::Config,
    db, follow,
    orders::{self, Intent, Portfolio, Status},
    protocol::{Book, Direction, Fill, MIN_SHARES, Market, Side},
    units::*,
};
use anyhow::Result;
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};
use std::{
    sync::{PoisonError, atomic::Ordering},
    time::Instant,
};

/// Authoritative SQLite `kv` key of the queue.
pub const PENDING_EXITS_KEY: &str = "pending_exits";
const MAX_PENDING_EXITS: usize = follow::MOST * 2;
/// How long an exit may wait. A live order before it takes 3.0–4.2 s to confirm on chain,
/// longer than `cfg.expiry` allows a signal that is followed at once.
pub const QUEUED_EXIT_TTL_MS: i64 = 20_000;
/// The pause after the first order of an exit that never left for the venue. It doubles
/// with every further one, so a lasting fault makes a handful of orders, not hundreds.
#[cfg(feature = "exchange")]
const UNSENT_RETRY_MS: i64 = 250;
/// When to look again at an exit whose time is over but that still waits behind an order.
const OVERDUE_RECHECK_MS: i64 = 1_000;
/// The reason of a decision whose exit waits, of one that a later sale stands for, and of
/// one that is no longer due.
const WAITING: &str = "等待退出排队";
const MERGED: &str = "已并入后一笔跟卖";
const BOUGHT_BACK: &str = "目标已买回";
/// A gap that remains after a sale sold all it was meant to.
const OLDER_GAP: &str = "历史漏卖后仍有余仓差额，请人工核对";
/// What is left of an exit whose trader has gone, when it is less than one sale may be.
const TOO_SMALL_GAP: &str = "排队退出时剩下的不到最小下单量";

/// What an exit waits for.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum ExitWait {
    /// The result of another order in its market.
    #[default]
    Order,
    /// A book that is not older than the strategy allows.
    Book,
    /// Bids at or above its floor for at least the smallest order.
    Depth,
    /// The market's terms, which are read again every few seconds.
    Terms,
    /// The sources that were behind when the sale arrived.
    Sources,
    /// A wallet check that shows our shares, or the order guard.
    Wallet,
    /// Another order: the last one never left for the venue.
    Unsent,
}
impl ExitWait {
    /// The reason for the decision when there is no room left to wait in.
    fn code(self) -> &'static str {
        match self {
            Self::Order | Self::Sources => "冻结",
            Self::Book => "盘口过期",
            Self::Depth => "深度、限价或起订量",
            Self::Terms => "市场不符或不可交易",
            Self::Wallet | Self::Unsent => "执行钱包未就绪或签名保护不满足",
        }
    }
}

/// Our side of an exit before the first sale it stands for: the shares held, the shares
/// the sales followed so far had left us with, and those all of the trader's sales had.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Ours {
    pub held: Amount,
    pub goal: Amount,
    pub ideal: Amount,
}

/// A follow-sell that waits. There is one for each wallet and side of a market: a further
/// sale of the trader updates it.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PendingExit {
    /// The newest sale it stands for.
    pub fill: Fill,
    pub market_id: String,
    /// The trader's shares before the first sale it stands for and after the newest.
    pub target_before: Amount,
    pub target_after: Amount,
    pub observed_ms: i64,
    pub queued_ms: i64,
    /// Orders made for it that never left for the venue.
    #[serde(default)]
    pub attempts: u32,
    /// True when queued while THIS wallet's own BUY was in flight (`A01`); once the BUY settles,
    /// `orders::reconcile` scales `goal` and `drain_pending_exits` closes the stranded shares.
    #[serde(default)]
    pub deferred_for_pending_buy: bool,
    /// Missing only in an entry of a version that did not store it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ours: Option<Ours>,
    /// Not tried again before this time.
    #[serde(default)]
    pub retry_ms: i64,
    #[serde(default)]
    pub waiting: ExitWait,
    /// More about what it waits for, in words.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub detail: String,
    /// The sale arrived while a source was behind. It is followed once all are current.
    #[serde(default)]
    pub sources: bool,
    /// A part of it has been sold, and this is the rest.
    #[serde(default)]
    pub rest: bool,
    /// Only a book of this time or later counts. An order of ours has taken bids of this
    /// side since the exit began to wait, and an older book may still show them.
    #[serde(default)]
    pub book_from: i64,
}
impl PendingExit {
    /// The exit that follows the sale `f`, which took the trader from `before` to `left`
    /// shares. An exit of the same side that still waits becomes part of it: it goes on
    /// from the holdings before that one, but on its own clock. On the clock of the sale it
    /// replaces, a sale that just arrived would expire at once.
    pub(super) fn following(
        waiting: &[Self],
        f: &Fill,
        (before, left): (Amount, Amount),
        ours: Ours,
        observed: i64,
        time: i64,
    ) -> Self {
        let mut pe = match waiting
            .iter()
            .find(|x| x.is_for(&f.market, &f.wallet, f.dir))
        {
            Some(earlier) => earlier.clone(),
            None => Self {
                fill: f.clone(),
                market_id: f.market.clone(),
                target_before: before,
                target_after: left,
                observed_ms: observed,
                queued_ms: time,
                attempts: 0,
                deferred_for_pending_buy: false,
                ours: Some(ours),
                retry_ms: 0,
                waiting: ExitWait::default(),
                detail: String::new(),
                sources: false,
                rest: false,
                book_from: 0,
            },
        };
        pe.fill = f.clone();
        // More than before the first sale: the trader had bought it all back, and more.
        pe.target_before = pe.target_before.max(before);
        pe.target_after = left;
        pe.observed_ms = observed;
        pe.queued_ms = time;
        pe
    }
    fn is_for(&self, market: &str, wallet: &str, dir: Direction) -> bool {
        self.market_id == market && self.fill.wallet == wallet && self.fill.dir == dir
    }
    /// The last moment it may be tried.
    pub(crate) fn deadline(&self, cfg: &Config) -> i64 {
        self.queued_ms.saturating_add(limit_ms(cfg))
    }
    /// The goal and the ideal before the first sale, with the shares a buy of ours has
    /// added to the position since. `None` when an older version left the entry.
    fn start(&self, held: Amount) -> Result<Option<(Amount, Amount)>> {
        let Some(ours) = self.ours else {
            return Ok(None);
        };
        let added = held.saturating_sub(ours.held);
        Ok(Some((ours.goal.plus(added)?, ours.ideal.plus(added)?)))
    }
    /// The goal and the ideal after its newest sale, which took the trader down from
    /// `before`. `now` is what both were just before that sale. Shares the trader bought
    /// back between two sales only show on the way from the first sale to the newest.
    pub(super) fn keep(
        &self,
        now: (Amount, Amount),
        held: Amount,
        before: Amount,
        limits: Limits,
    ) -> Result<(Amount, Amount)> {
        let start = self.start(held)?;
        let of = |now: Amount, start: Option<Amount>| -> Result<Amount> {
            let step = limits.follow(now, self.target_after, before)?;
            let whole = match start {
                Some(start) => limits.follow(start, self.target_after, self.target_before)?,
                None => ZERO,
            };
            Ok(step.max(whole).min(held))
        };
        Ok((
            of(now.0, start.map(|s| s.0))?,
            of(now.1, start.map(|s| s.1))?,
        ))
    }
    fn cause(&self) -> String {
        let what = match self.waiting {
            ExitWait::Order => "同一场还有订单没出结果",
            ExitWait::Book => "盘口没有更新",
            ExitWait::Depth => "底价以上的买盘不够",
            ExitWait::Terms => "市场参数还没刷新",
            ExitWait::Sources => "成交来源暂时异常",
            ExitWait::Wallet => "执行钱包核对还没跟上，或下单保护没通过",
            ExitWait::Unsent => "订单没有发出去",
        };
        if self.detail.is_empty() {
            what.to_owned()
        } else {
            format!("{what}（{}）", self.detail)
        }
    }
}

/// How long an exit may wait with these settings.
pub(crate) fn limit_ms(cfg: &Config) -> i64 {
    cfg.expiry.max(QUEUED_EXIT_TTL_MS)
}

/// The sizes in a market below which nothing counts.
#[derive(Clone, Copy)]
pub(super) struct Limits {
    /// The smallest sale the venue takes.
    pub least: Amount,
    /// With fewer shares than this a trader has left the side.
    leftover: Amount,
}
impl Limits {
    /// For a market whose record cannot be read: everything counts.
    const UNKNOWN: Self = Self {
        least: ZERO,
        leftover: ZERO,
    };
    pub(super) fn of(m: &Market) -> Self {
        Self {
            least: m.min_qty,
            leftover: m.leftover(),
        }
    }
    /// For the market `market` as the ledger has it.
    fn stored(c: &Connection, market: &str) -> Self {
        db::get::<Market>(c, &format!("market_meta:{market}"))
            .ok()
            .flatten()
            .map_or(Self::UNKNOWN, |m| Self::of(&m))
    }
    /// What stays of `own` shares when the trader goes from `from` shares to `left`. A rest
    /// under the size minimum could never be sold later, so it goes as well.
    pub(super) fn follow(self, own: Amount, left: Amount, from: Amount) -> Result<Amount> {
        if from == ZERO {
            return Ok(own);
        }
        if left < self.leftover {
            return Ok(ZERO);
        }
        let rest = own.ratio(left.min(from), from)?;
        Ok(if rest < self.least { ZERO } else { rest })
    }
    pub(super) fn gone(self, left: Amount) -> bool {
        left == ZERO || left < self.leftover
    }
    /// Whether `rest`, shares of ours that could not be sold, is too little to stop opening
    /// for: the smallest buy is worth more, even if their side wins.
    pub(super) fn trifle(self, rest: Amount) -> bool {
        rest < self.leftover
    }
}
/// Said of a rest that is a [`Limits::trifle`]. Such a message arrives without a sound.
pub(crate) const LEFT_ALONE: &str = "只剩零头，不用处理，没有因此暂停开仓";
/// Whether `rest` shares of ours in `market` are too few to stop opening for. Without a
/// readable record of the market they never are.
pub(crate) fn trifle(c: &Connection, market: &str, rest: Amount) -> bool {
    Limits::stored(c, market).trifle(rest)
}
/// Reports the follow-sell `i`, which is over and sold only `sold` of its shares, for the
/// reason `why`. Opening pauses with the message `stop`, unless the rest is a trifle.
#[cfg(feature = "exchange")]
pub(crate) fn sold_short(
    c: &Connection,
    i: &Intent,
    sold: Amount,
    why: &str,
    (id, stop): (&str, &str),
    time: i64,
) -> Result<()> {
    let rest = i.requested.saturating_sub(sold);
    if !trifle(c, &i.market, rest) {
        return db::pause(c, id, stop);
    }
    let text = format!(
        "市场 {} · 跟随 {} · 卖{} · 还有 {} 份没卖出，{why}。{LEFT_ALONE}",
        i.market,
        crate::monitor::display_name(c, &i.leader)?,
        i.dir.cn(),
        short(rest),
    );
    db::emit(c, &format!("unsold:{}", i.hash), "未卖出", time, &text)?;
    Ok(())
}

/// A position that is over the size its trader's sales call for.
pub(super) struct Open {
    pub pk: String,
    pub held: Amount,
    pub seq: u32,
    /// The shares to keep, and those all of the trader's sales would have left us with.
    pub keep: Amount,
    pub ideal: Amount,
}
impl Open {
    pub(super) fn unsold(&self) -> Amount {
        self.held.saturating_sub(self.keep)
    }
}
/// What a waiting exit still has to do.
enum Due {
    /// Nothing, for this reason.
    Nothing(&'static str, String),
    Sell(Open),
}
/// How a waiting exit ends without a sale.
#[derive(Clone, Copy, PartialEq, Eq)]
enum End {
    /// Its market has closed or is settled.
    Closed,
    /// The trader's sale was too old to follow when it arrived.
    Late,
    /// Its time in the queue is up.
    Over,
}
/// What came of trying to sell.
pub(super) enum Sale {
    /// An order for the venue (live), or a sale at the book's prices (paper).
    Order {
        hash: String,
        submit_us: Option<i64>,
        fill_us: Option<i64>,
        /// What the book did not take of it (paper). A live order shows that when it ends.
        rest: Amount,
    },
    /// Not possible now, and nothing was written.
    Wait(ExitWait, String),
    /// The signal already has an order.
    Taken,
}
/// Why an exit goes back into the queue after an order was made for it.
#[cfg(feature = "exchange")]
pub(crate) enum Again<'a> {
    /// The order `hash` never left for the venue, which takes requests again at `from`.
    Unsent {
        hash: &'a str,
        why: &'a str,
        from: i64,
    },
    /// The order `hash` was for more than is due by now, as `why` says, and did not leave.
    Less { hash: &'a str, why: &'a str },
    /// The order sold what the book took. It never held the rest.
    Rest,
}
/// What has become of an exit while its order was on its way.
#[cfg(feature = "exchange")]
pub(crate) enum Changed {
    /// Nothing is left to sell: the reason for the decision, and more in words.
    Over(&'static str, String),
    /// Less is due than the order is for, as this says.
    Less(String),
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
/// Adds `pe`, or puts it in the place of the exit its side already has. Returns the fill of
/// the exit it replaced; `None` when the queue is full.
fn put_exit(exits: &mut Vec<PendingExit>, pe: PendingExit) -> Option<Option<String>> {
    let f = &pe.fill;
    if let Some(slot) = exits
        .iter_mut()
        .find(|x| x.is_for(&pe.market_id, &f.wallet, f.dir))
    {
        return Some(Some(std::mem::replace(slot, pe).fill.id));
    }
    if exits.len() >= MAX_PENDING_EXITS {
        return None;
    }
    exits.push(pe);
    Some(None)
}
/// Whether an exit of `wallet` on that side of `market` waits.
pub(crate) fn exit_waits(
    c: &Connection,
    market: &str,
    wallet: &str,
    dir: Direction,
) -> Result<bool> {
    Ok(load_pending_exits(c)?
        .iter()
        .any(|x| x.is_for(market, wallet, dir)))
}
/// Whether a waiting exit keeps buys out of `market`: an order of ours would hold it up for
/// seconds. One that only waits for better bids, for a trader who is still in, does not.
pub(super) fn come_first(c: &Connection, market: &Market) -> Result<bool> {
    let limits = Limits::of(market);
    Ok(load_pending_exits(c)?.iter().any(|x| {
        x.market_id == market.id && (x.waiting != ExitWait::Depth || limits.gone(x.target_after))
    }))
}
/// What keeps every order out of `market`, for as long as a person has not looked.
fn stopped(c: &Connection, market: &str) -> Result<Option<&'static str>> {
    Ok(if db::flag(c, "emergency")? {
        Some("紧急停止")
    } else if db::flag(c, "reorg")? {
        Some("链重组停机")
    } else if db::flag(c, &format!("lock:{market}"))? {
        Some("市场被冻结")
    } else if db::flag(c, "reconcile_only")? {
        Some("仅对账模式")
    } else {
        None
    })
}

/// Records how far a position is above the size its trader's sales call for, or clears
/// the record once it is not.
fn write_exit_gap(
    c: &Connection,
    pk: &str,
    pe: &PendingExit,
    (actual, ideal): (Amount, Amount),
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

fn write_note(c: &Connection, id: &str, note: &str) -> Result<()> {
    c.prepare_cached("INSERT OR REPLACE INTO decision_notes VALUES(?,?)")?
        .execute(params![id, note])?;
    Ok(())
}
/// Writes the end of a sale that waited into its decision. The decision of a sale that
/// sold a part keeps its order; only the note changes.
fn close_decision(c: &Connection, id: &str, reason: &str, note: &str) -> Result<()> {
    c.prepare_cached("UPDATE decisions SET reason=? WHERE id=? AND intent IS NULL")?
        .execute(params![reason, id])?;
    write_note(c, id, note)
}
/// A later sale of the trader now stands for the sale `id` as well. The reason says so, and
/// what it was waiting for no longer matters.
fn close_merged(c: &Connection, id: &str) -> Result<()> {
    c.prepare_cached("UPDATE decisions SET reason=? WHERE id=? AND intent IS NULL")?
        .execute(params![MERGED, id])?;
    c.prepare_cached("DELETE FROM decision_notes WHERE id=?")?
        .execute([id])?;
    Ok(())
}
/// The note of a sale that sold what the book took and waits with the rest.
pub(super) fn rest_note(cfg: &Config) -> String {
    let secs = limit_ms(cfg) / 1000;
    format!("底价以上的买盘不够，先卖了一部分，剩下的 {secs} 秒内自动重试")
}

/// Our order `i` was matched before `matched`. The exits that wait to sell the side whose
/// bids it took no longer use an older book. A buy of one side takes the bids for the other.
#[cfg(feature = "exchange")]
pub(crate) fn bids_taken(c: &Connection, i: &Intent, matched: i64) -> Result<()> {
    let dir = match i.side {
        Side::Sell => i.dir,
        Side::Buy => i.dir.opposite(),
    };
    let mut exits = load_pending_exits(c)?;
    let mut changed = false;
    for pe in exits
        .iter_mut()
        .filter(|x| x.market_id == i.market && x.fill.dir == dir && x.book_from < matched)
    {
        pe.book_from = matched;
        changed = true;
    }
    if changed {
        save_pending_exits(c, &exits)?;
    }
    Ok(())
}

/// Takes the order `hash`, which never left, back out of the decision on the sale `id`.
#[cfg(feature = "exchange")]
fn undo_order(c: &Connection, id: &str, reason: &str, hash: &str) -> Result<()> {
    c.prepare_cached(
        "UPDATE decisions SET reason=?,intent=NULL,submit_us=NULL,fill_us=NULL WHERE id=? AND intent=?",
    )?
    .execute(params![reason, id, hash])?;
    Ok(())
}
/// Ends the exit `pe` whose order `hash` did not leave because nothing is left to sell. The
/// person was told of the sale, so they are told of this as well.
#[cfg(feature = "exchange")]
pub(crate) fn call_off(
    c: &Connection,
    pe: &PendingExit,
    hash: &str,
    (reason, note): (&str, &str),
    time: i64,
) -> Result<()> {
    let f = &pe.fill;
    undo_order(c, &f.id, reason, hash)?;
    write_note(c, &f.id, note)?;
    let text = format!(
        "市场 {} · 跟随 {} · 卖{} · 不用卖了，{note}",
        pe.market_id,
        crate::monitor::display_name(c, &f.wallet)?,
        f.dir.cn(),
    );
    db::emit(
        c,
        &format!("receipt:{hash}:unsent"),
        "本人订单核对",
        time,
        &text,
    )?;
    Ok(())
}

/// Puts an exit back into the queue after an order was made for it, in the time it had
/// left. False when it must not be tried again: trading is stopped, the market is frozen,
/// the time is up, or there is no room.
///
/// The caller has closed that order in the same transaction, and makes the engine read the
/// queue again after the commit.
#[cfg(feature = "exchange")]
pub(crate) fn queue_again(
    c: &Connection,
    cfg: &Config,
    pe: &PendingExit,
    again: &Again<'_>,
    time: i64,
) -> Result<bool> {
    if time > pe.deadline(cfg) || stopped(c, &pe.market_id)?.is_some() {
        return Ok(false);
    }
    let mut next = pe.clone();
    let secs = limit_ms(cfg) / 1000;
    let note = match *again {
        Again::Unsent { why, from, .. } => {
            let pause = UNSENT_RETRY_MS << next.attempts.min(6);
            next.attempts = next.attempts.saturating_add(1);
            next.retry_ms = time.saturating_add(pause).max(from);
            next.waiting = ExitWait::Unsent;
            next.detail = why.to_owned();
            format!("订单没有发出去（{why}），{secs} 秒内自动重试")
        }
        // Nothing has failed, so the next order goes at once.
        Again::Less { why, .. } => {
            next.waiting = ExitWait::Unsent;
            next.detail = why.to_owned();
            format!("{why}，重新下单")
        }
        Again::Rest => {
            next.waiting = ExitWait::Depth;
            next.detail.clear();
            next.rest = true;
            rest_note(cfg)
        }
    };
    let f = &pe.fill;
    let mut exits = load_pending_exits(c)?;
    // The trader has sold again while the order was open. The later sale already waits, and
    // now stands for this one as well.
    let later = exits
        .iter()
        .position(|x| x.is_for(&pe.market_id, &f.wallet, f.dir));
    if let Some(i) = later {
        let later = &mut exits[i];
        if next.ours.is_some() {
            later.target_before = later.target_before.max(next.target_before);
            later.ours = next.ours;
        }
        later.attempts = next.attempts;
        later.retry_ms = next.retry_ms;
        later.rest |= next.rest;
    } else if put_exit(&mut exits, next).is_none() {
        return Ok(false);
    }
    save_pending_exits(c, &exits)?;
    // The decision is back where it was before the order, unless an earlier order sold a part.
    if let Again::Unsent { hash, .. } | Again::Less { hash, .. } = again {
        undo_order(c, &f.id, WAITING, hash)?;
    }
    if later.is_some() {
        close_merged(c, &f.id)?;
    } else {
        write_note(c, &f.id, &note)?;
    }
    Ok(true)
}

impl Engine {
    /// Tells the hot path which markets have a waiting exit, and the timer when the next
    /// one is over or is to be tried again.
    fn sync_exit_hint(&self, list: &[PendingExit], time: i64) {
        let next = list
            .iter()
            .map(|x| {
                let over = x.deadline(&self.cfg).saturating_add(1);
                let over = if over > time {
                    over
                } else {
                    time.saturating_add(OVERDUE_RECHECK_MS)
                };
                // An order that did not leave is made again at a set time. Its book need
                // not move at that moment, so the timer has to know of it.
                if x.retry_ms > time {
                    over.min(x.retry_ms)
                } else {
                    over
                }
            })
            .min();
        let mut guard = self
            .exit_hint
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let moved = next.is_some() && guard.next_deadline != next;
        guard.count = list.len();
        guard.markets = list.iter().map(|x| x.market_id.clone()).collect();
        guard.next_deadline = next;
        guard.dirty = false;
        self.pending_exits_active
            .store(!list.is_empty(), Ordering::Release);
        drop(guard);
        if moved {
            self.wait_wake.notify_one();
        }
    }
    /// Whether any follow-sell waits in the exit queue, or the queue has to be read again.
    pub fn has_pending_exits(&self) -> bool {
        self.pending_exits_active.load(Ordering::Acquire)
    }
    /// The markets with a follow-sell in the exit queue, as of the last look at it.
    pub fn exit_markets(&self) -> Vec<String> {
        if !self.has_pending_exits() {
            return Vec::new();
        }
        let guard = self
            .exit_hint
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        guard.markets.iter().cloned().collect()
    }
    pub fn has_pending_exits_for(&self, market: &str) -> bool {
        if !self.has_pending_exits() {
            return false;
        }
        let guard = self
            .exit_hint
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        guard.dirty || guard.markets.contains(market)
    }
    /// Has the queue read again: after a start, a failed write, or a change from outside.
    pub fn mark_exits_dirty(&self) {
        let mut guard = self
            .exit_hint
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        guard.dirty = true;
        self.pending_exits_active.store(true, Ordering::Release);
        drop(guard);
        self.wait_wake.notify_one();
    }

    /// Lets the exit `pe` of a sale that was just decided on wait. `None` when the queue is
    /// full; nothing has been written then.
    pub(super) fn wait_to_sell(
        &self,
        c: &Connection,
        exits: &mut Vec<PendingExit>,
        mut pe: PendingExit,
        wait: ExitWait,
        detail: String,
        time: i64,
    ) -> Result<Option<Decision>> {
        pe.waiting = wait;
        pe.detail = detail;
        let note = format!(
            "{}，已排入跟卖退出队列，{} 秒内自动重试（目标剩余 {} 份）",
            pe.cause(),
            limit_ms(&self.cfg) / 1000,
            short(pe.target_after)
        );
        let Some(replaced) = put_exit(exits, pe) else {
            return Ok(None);
        };
        save_pending_exits(c, exits)?;
        self.sync_exit_hint(exits, time);
        if let Some(id) = replaced {
            close_merged(c, &id)?;
        }
        Ok(Some(Decision::skip_note(WAITING, note)))
    }
    /// Takes the exit of this side out of the queue, now that the newer sale `f` has been
    /// dealt with for both.
    pub(super) fn drop_waiting(
        &self,
        c: &Connection,
        exits: &mut Vec<PendingExit>,
        f: &Fill,
        time: i64,
    ) -> Result<()> {
        if let Some(i) = exits
            .iter()
            .position(|x| x.is_for(&f.market, &f.wallet, f.dir))
        {
            let old = exits.remove(i);
            save_pending_exits(c, exits)?;
            self.sync_exit_hint(exits, time);
            close_merged(c, &old.fill.id)?;
        }
        Ok(())
    }
    /// Gives up a sale at once because the queue has no room for it. Fails closed: the
    /// caller puts the unsold shares on record, and opening pauses.
    pub(super) fn no_room_to_wait(
        &self,
        c: &Connection,
        f: &Fill,
        wait: ExitWait,
        time: i64,
    ) -> Result<Decision> {
        let msg = format!(
            "市场 {} 退出排队队列已满（上限 {MAX_PENDING_EXITS}），已暂停新开仓，请立即核对并手动退出",
            f.market
        );
        db::pause(c, &f.id, &msg)?;
        db::emit(
            c,
            &format!("exit_queue_full:{}", f.id),
            "退出队列已满",
            time,
            &msg,
        )?;
        Ok(Decision::skip_note(wait.code(), msg))
    }

    /// Sells what `open` is over its goal, if that can be done now. `queued` gives a live
    /// order the time the exit has left; otherwise the signal's own time counts.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn sell_now(
        &self,
        c: &Connection,
        pe: &PendingExit,
        open: &Open,
        market: &Market,
        book: Option<&Book>,
        time: i64,
        queued: bool,
    ) -> Result<Sale> {
        #[cfg(not(feature = "exchange"))]
        let _ = queued;
        let cfg = &self.cfg;
        let (f, budget) = (&pe.fill, open.unsold());
        let wait = |wait: ExitWait, detail: String| Ok(Sale::Wait(wait, detail));
        if pe.sources {
            let faults = source_faults(c, cfg, &market.id, &f.wallet, time)?;
            if !faults.is_empty() {
                return wait(ExitWait::Sources, faults.join("、"));
            }
        }
        if market.valid_until < time {
            return wait(ExitWait::Terms, String::new());
        }
        if time < pe.retry_ms {
            return wait(ExitWait::Unsent, pe.detail.clone());
        }
        let usable = pe.book_from.max(time - cfg.book_age)..=time + CLOCK_SKEW_MS;
        let Some(book) = book.filter(|b| usable.contains(&b.time)) else {
            return wait(ExitWait::Book, String::new());
        };
        let reference = f.cash.ratio(ONE, f.qty)?;
        let floor = reference
            .saturating_sub(cfg.sell_slip)
            .max(Amount(market.tick()));
        let q = orders::quote(market, book, f.dir, Side::Sell, budget, floor)?;
        // A sell only has to reach the size minimum, so a position that has lost most of its value can still be closed.
        if q.qty < market.min_qty || q.fee_in_received_asset >= q.cash {
            return wait(ExitWait::Depth, format!("卖出底价 {}", price(floor)));
        }
        // Allocate a strictly monotonic per-market attempt number (R01) so a zero-fill
        // cancelled/failed order can never block the next independent exit or entry signal.
        let seq = orders::next_attempt_seq(c, &market.id, open.seq)?;
        let submit_book =
            orders::SubmitBook::capture(market, book, f.dir, Side::Sell, floor, q.worst, time)?;
        let mut intent = Intent::plan(f, seq, budget, floor, reference, q);
        intent.fee_in_cash = true;
        intent.signal_time_ms = f.time;
        intent.submit_book = Some(submit_book);
        intent.exec_timing = Some(orders::ExecTiming {
            reserved_ms: Some(time),
            ..Default::default()
        });
        // As it will be once the order has filled, or the rest of it has been sold.
        let settle_gap =
            || write_exit_gap(c, &open.pk, pe, (open.keep, open.ideal), OLDER_GAP, time);
        #[cfg(feature = "exchange")]
        if let Some(exchange) = &self.exchange {
            let ob = super::Observation {
                fill: f,
                market,
                book: Some(book),
                observed: pe.observed_ms,
                now: time,
                history: false,
            };
            let deadline = queued.then(|| pe.deadline(cfg));
            if !exchange.reserve_exit(c, cfg, &ob, &mut intent, pe, deadline)? {
                // Most often the wallet check on file is older than our own fill and does
                // not show the shares yet, or the wallet link is down for a moment.
                return wait(ExitWait::Wallet, String::new());
            }
            settle_gap()?;
            return Ok(Sale::Order {
                hash: intent.hash,
                submit_us: None,
                fill_us: None,
                rest: ZERO,
            });
        }
        let started = Instant::now();
        if !intent.reserve(c)? {
            return Ok(Sale::Taken);
        }
        let submit_us = started.elapsed().as_micros() as i64;
        let confirm = Instant::now();
        // Like a live order, this one was only ever for what the book takes.
        let filled = Status::Filled;
        orders::reconcile(c, cfg, &intent.hash, filled, intent.receipt(), time)?;
        let held = Portfolio::load(c, cfg, time)?
            .find_open_for(&market.id, &f.wallet)
            .map_or(ZERO, |(_, p)| p.qty);
        if let Some(mut st) = crate::net_pos::NetTrackState::load(c, &market.id, &f.wallet, f.dir)?
        {
            st.last_our_qty = held;
            st.deviation_bps = crate::net_pos::compute_deviation_bps(held, st.last_desired_qty);
            st.price_improved_overbuy = held > st.last_desired_qty && st.last_desired_qty > ZERO;
            st.last_updated_ms = time;
            st.save(c)?;
        }
        settle_gap()?;
        let rest = held.saturating_sub(open.keep);
        Ok(Sale::Order {
            hash: intent.hash,
            submit_us: Some(submit_us),
            fill_us: Some(confirm.elapsed().as_micros() as i64),
            rest: if rest < market.min_qty { ZERO } else { rest },
        })
    }

    /// What a waiting exit still has to sell, with the position and the trader's holding as
    /// they are now.
    fn due(&self, c: &Connection, pe: &PendingExit, limits: Limits, time: i64) -> Result<Due> {
        let f = &pe.fill;
        let portfolio = Portfolio::load(c, &self.cfg, time)?;
        let Some((pk, p)) = portfolio
            .find_open_for(&pe.market_id, &f.wallet)
            .filter(|(_, p)| p.dir == f.dir)
        else {
            // Settled or closed meanwhile, or the buy it waited for got nothing.
            return Ok(Due::Nothing(
                "无对应策略仓位",
                "排队期间已经没有仓位，不用再卖".to_owned(),
            ));
        };
        if crate::risk::wallet_rules(c)?
            .get(&f.wallet)
            .and_then(|r| r.follow_sell)
            == Some(false)
        {
            return Ok(Due::Nothing(
                "该钱包已关闭跟卖",
                "排队期间关闭了这个钱包的跟卖，持有至结算".to_owned(),
            ));
        }
        let goal_key = format!("goal:{pk}:{}", f.dir);
        let ideal_key = format!("ideal_goal:{pk}:{}", f.dir);
        let mut goal = db::get::<Amount>(c, &goal_key)?.unwrap_or(ZERO).min(p.qty);
        let mut ideal = db::get::<Amount>(c, &ideal_key)?.unwrap_or(goal).min(p.qty);
        // The trader may have bought back since. What they hold again is not ours to sell.
        // The goal only goes up here: every sale of theirs sets its own.
        let holds = db::get::<Target>(c, &format!("target:{}:{}", pe.market_id, f.wallet))?
            .map_or(pe.target_after, |t| t.get(f.dir));
        if holds > pe.target_after
            && let Some((start, ideal_start)) = pe.start(p.qty)?
        {
            let kept = limits.follow(start, holds, pe.target_before)?.min(p.qty);
            // Shares also arrive without a purchase, as a fee refund does. Less than a
            // hundredth of the position is not worth keeping a rest open for.
            let worth = limits.least.max(MIN_SHARES).max(Amount(start.0 / 100));
            if kept.saturating_sub(goal) >= worth {
                let ideal_kept = limits.follow(ideal_start, holds, pe.target_before)?;
                goal = kept;
                ideal = ideal.max(ideal_kept).min(p.qty);
                db::put(c, &goal_key, &goal)?;
                db::put(c, &ideal_key, &ideal)?;
            }
        }
        let open = Open {
            held: p.qty,
            seq: p.seq,
            keep: if goal < limits.least { ZERO } else { goal },
            ideal,
            pk,
        };
        let unsold = open.unsold();
        if unsold > ZERO && unsold >= limits.least {
            return Ok(Due::Sell(open));
        }
        // As for a sale that is followed at once: the trader has left the side, and what we
        // still hold is worth a buy but less than the venue takes in one sale. No order can
        // end that, so it stays on record and a person has to look.
        let stuck = unsold > ZERO
            && holds <= pe.target_after
            && limits.gone(holds)
            && !limits.trifle(unsold);
        let over_ideal = open.held.saturating_sub(ideal);
        let actual = if stuck || over_ideal >= limits.least.max(MIN_SHARES) {
            open.held
        } else {
            ideal
        };
        let gap = if stuck { TOO_SMALL_GAP } else { OLDER_GAP };
        write_exit_gap(c, &open.pk, pe, (actual, ideal), gap, time)?;
        if holds > pe.target_after {
            let note = format!("目标又买回到 {} 份", short(holds));
            return Ok(Due::Nothing(BOUGHT_BACK, note));
        }
        if stuck {
            let text = format!(
                "市场 {} · 跟随 {} · 卖{} · 还有 {} 份没卖出，不到最小下单量，下不了单。\
                 目标已经平仓，已暂停开仓，请核对持仓",
                pe.market_id,
                crate::monitor::display_name(c, &f.wallet)?,
                f.dir.cn(),
                short(unsold),
            );
            db::pause(c, &f.id, &text)?;
        }
        let note = "剩下要卖的不到最小下单量".to_owned();
        Ok(Due::Nothing("深度、限价或起订量", note))
    }

    /// Looks once more at the exit `pe`, whose order for `amount` shares is about to leave:
    /// the trader may have bought back since it was made. `None` when it still fits.
    #[cfg(feature = "exchange")]
    pub(crate) fn exit_changed(
        &self,
        c: &Connection,
        pe: &PendingExit,
        market: &Market,
        amount: Amount,
        time: i64,
    ) -> Result<Option<Changed>> {
        Ok(match self.due(c, pe, Limits::of(market), time)? {
            Due::Nothing(reason, note) => Some(Changed::Over(reason, note)),
            Due::Sell(open) if open.unsold() < amount => Some(Changed::Less(format!(
                "目标又买回了一部分，要卖的从 {} 份减到 {} 份",
                short(amount),
                short(open.unsold())
            ))),
            Due::Sell(_) => None,
        })
    }

    /// Ends an exit that could not be sold: puts the unsold shares on record, says so, and
    /// pauses opening when a person has to look at them.
    fn give_up(
        &self,
        c: &Connection,
        pe: &PendingExit,
        open: &Open,
        limits: Limits,
        end: End,
        time: i64,
    ) -> Result<()> {
        const TOO_LATE: &str = "卖出信号过期";
        let secs = limit_ms(&self.cfg) / 1000;
        let stop = stopped(c, &pe.market_id)?;
        let only_price = end == End::Over && stop.is_none() && pe.waiting == ExitWait::Depth;
        let (reason, gap, cause) = match end {
            End::Closed => (
                "市场不符或不可交易",
                "排队退出时市场已关闭或结算",
                "市场已经收盘或结算".to_owned(),
            ),
            End::Late => (
                TOO_LATE,
                "排队退出时卖出信号已过期",
                "目标的卖出送到时已经过期".to_owned(),
            ),
            End::Over => {
                let why = match stop {
                    Some(what) => format!("{what}，不能下单"),
                    None => pe.cause(),
                };
                let cause = format!("排队 {secs} 秒到期：{why}");
                if only_price {
                    ("深度、限价或起订量", "排队退出时卖出深度或底价不足", cause)
                } else {
                    (TOO_LATE, "排队退出时卖出信号已过期", cause)
                }
            }
        };
        write_exit_gap(c, &open.pk, pe, (open.held, open.ideal), gap, time)?;
        let f = &pe.fill;
        let left = short(open.unsold());
        let text = format!(
            "市场 {} · 跟随 {} · 卖{} · 还有 {left} 份没卖出，{cause}",
            pe.market_id,
            crate::monitor::display_name(c, &f.wallet)?,
            f.dir.cn(),
        );
        // The trader is still in, and only the price kept us from reducing with them. That
        // leaves us with more than our share of a position we want, which is no reason to
        // stop trading. Nor is a rest of next to no value. In all other cases a person has
        // to look first, also when an exit was cut short.
        let fine = if limits.trifle(open.unsold()) {
            Some(LEFT_ALONE)
        } else if only_price && !pe.rest && !limits.gone(pe.target_after) {
            Some("目标只是减仓，没有暂停开仓")
        } else {
            None
        };
        if let Some(fine) = fine {
            let id = format!("unsold:{}", f.id);
            db::emit(c, &id, "未卖出", time, &format!("{text}。{fine}"))?;
        } else {
            db::pause(c, &f.id, &format!("{text}。已暂停开仓，请核对持仓"))?;
        }
        let note = format!("还有 {left} 份没卖出，{cause}");
        close_decision(c, &f.id, reason, &note)
    }

    /// Tries the waiting exits of `market` again. Executes at most one live exit at a time per
    /// market (the others stay and go as soon as it finishes), or all paper exits one after
    /// another inside the caller's transaction (BUG 09).
    pub fn drain_pending_exits(
        &self,
        c: &Connection,
        market: &Market,
        book: Option<&Book>,
        time: i64,
    ) -> Result<Vec<Decision>> {
        let list = load_pending_exits(c)?;
        if list.is_empty() || stopped(c, &market.id)?.is_some() || db::pending(c, Some(&market.id))?
        {
            self.sync_exit_hint(&list, time);
            return Ok(Vec::new());
        }
        #[cfg(feature = "exchange")]
        let live = self.exchange.is_some();
        #[cfg(not(feature = "exchange"))]
        let live = false;
        let cfg = &self.cfg;
        let limits = Limits::of(market);
        let closed = time >= market.end
            || db::get::<Direction>(c, &format!("winner:{}", market.id))?.is_some();
        let mut kept = Vec::with_capacity(list.len());
        let mut results = Vec::new();
        let mut changed = false;
        for mut pe in list {
            // A live order placed in this pass has to end before the next can go.
            if pe.market_id != market.id || (live && !results.is_empty()) {
                kept.push(pe);
                continue;
            }
            let open = match self.due(c, &pe, limits, time)? {
                Due::Sell(open) => open,
                Due::Nothing(reason, note) => {
                    changed = true;
                    close_decision(c, &pe.fill.id, reason, &note)?;
                    continue;
                }
            };
            // A sale that was fresh on arrival (`observed_ms`) has the queue's time from then
            // on. It still needs an open market, a fresh book and its floor price.
            let end = if closed {
                Some(End::Closed)
            } else if pe.fill.time > time + CLOCK_SKEW_MS
                || pe.observed_ms.saturating_sub(pe.fill.time)
                    > cfg.expiry_for(&pe.fill.wallet, pe.fill.side)
            {
                Some(End::Late)
            } else if time > pe.deadline(cfg) {
                Some(End::Over)
            } else {
                None
            };
            if let Some(end) = end {
                changed = true;
                self.give_up(c, &pe, &open, limits, end, time)?;
                continue;
            }
            match self.sell_now(c, &pe, &open, market, book, time, true)? {
                Sale::Wait(wait, detail) => {
                    if (pe.waiting, &pe.detail) != (wait, &detail) {
                        changed = true;
                        (pe.waiting, pe.detail) = (wait, detail);
                    }
                    kept.push(pe);
                }
                Sale::Taken => {
                    changed = true;
                    let held = (open.held, open.ideal);
                    write_exit_gap(c, &open.pk, &pe, held, "排队退出意图已被占用", time)?;
                    close_decision(c, &pe.fill.id, "意图已被占用", "这笔卖出已经有订单")?;
                }
                Sale::Order {
                    hash,
                    submit_us,
                    fill_us,
                    rest,
                } => {
                    changed = true;
                    let mut note = format!(
                        "排队 {} 毫秒后跟卖，之前{}",
                        time.saturating_sub(pe.queued_ms),
                        pe.cause()
                    );
                    if rest > ZERO {
                        note.push_str("。先卖了一部分，剩下的继续排队");
                    }
                    // A decision that already sold a part keeps the order it did that with.
                    c.prepare_cached(
                        "UPDATE decisions SET reason='SELL',submit_us=?,fill_us=?,intent=? WHERE id=? AND intent IS NULL",
                    )?
                    .execute(params![submit_us, fill_us, hash, pe.fill.id])?;
                    write_note(c, &pe.fill.id, &note)?;
                    let decision = Decision {
                        reason: "SELL",
                        intent: Some(hash),
                        submit_us,
                        fill_us,
                        note: Some(note),
                        diag: None,
                    };
                    if !cfg.own.contains(&pe.fill.wallet) && !cfg.blocked.contains(&pe.fill.wallet)
                    {
                        self.emit_decision_alert(c, &pe.fill, &decision, time, live, true)?;
                    }
                    results.push(decision);
                    if rest > ZERO {
                        (pe.waiting, pe.detail) = (ExitWait::Depth, String::new());
                        pe.rest = true;
                        kept.push(pe);
                    }
                }
            }
        }
        if changed {
            save_pending_exits(c, &kept)?;
        }
        self.sync_exit_hint(&kept, time);
        Ok(results)
    }

    /// Gives up on every exit whose time is over, whichever market it is for.
    ///
    /// [`Self::drain_pending_exits`] does this for the market it is called for, and it is
    /// called when that market's book moves or one of its orders ends. An exit whose
    /// market has closed, or one left over by a restart, gets neither. It would stay in
    /// the queue for good: never reported as missed, and its trader could not be deleted.
    /// An exit that waits behind an order is left alone, because the end of that order
    /// drains it.
    pub fn expire_pending_exits(&self, c: &Connection, time: i64) -> Result<usize> {
        let list = load_pending_exits(c)?;
        let before = list.len();
        let mut kept = Vec::with_capacity(before);
        for pe in list {
            if time <= pe.deadline(&self.cfg) || db::pending(c, Some(&pe.market_id))? {
                kept.push(pe);
                continue;
            }
            // A market record that cannot be read leaves the smallest size unknown, and
            // the exit is then reported rather than dropped.
            let limits = Limits::stored(c, &pe.market_id);
            match self.due(c, &pe, limits, time)? {
                Due::Sell(open) => self.give_up(c, &pe, &open, limits, End::Over, time)?,
                Due::Nothing(reason, note) => close_decision(c, &pe.fill.id, reason, &note)?,
            }
        }
        if kept.len() < before {
            save_pending_exits(c, &kept)?;
        }
        self.sync_exit_hint(&kept, time);
        Ok(before - kept.len())
    }
}
