//! Where our buys landed: how many blocks after the fill that each of them followed. All of
//! it is worked out from the ledger, which has the log of the fill and those of our own.
//!
//! Only an order that followed a fill on Predict directly is in here. A bet on Polymarket
//! is on another chain, and an order that made up for shares that were missed earlier
//! followed nothing. One that bought nothing is counted as well: a figure of those that got
//! through alone would say that the bot is fast when it is only seldom through. On paper an
//! order is in no block, so there is nothing to count.
use crate::{
    db,
    engine::AHEAD_ID,
    orders::Intent,
    protocol::{FILL_ID, Log, Side},
    units::ZERO,
};
use anyhow::Result;
use rusqlite::{Connection, params};
use serde::Serialize;
use std::fmt::Write;

/// What became of some buys.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
pub struct Landing {
    /// Filled in a block before that of the fill. Only an order that was made before a block
    /// held the fill can be.
    pub before: usize,
    pub same: usize,
    pub next: usize,
    pub two: usize,
    pub more: usize,
    /// It bought nothing, sent or not.
    pub unfilled: usize,
    /// It bought something, and the ledger lacks the log of the fill or of ours.
    pub unknown: usize,
}
impl Landing {
    pub fn all(&self) -> usize {
        self.filled() + self.unfilled
    }
    fn filled(&self) -> usize {
        self.before + self.same + self.next + self.two + self.more + self.unknown
    }
    fn add(&mut self, after: Option<i64>) {
        *match after {
            None => &mut self.unknown,
            Some(..0) => &mut self.before,
            Some(0) => &mut self.same,
            Some(1) => &mut self.next,
            Some(2) => &mut self.two,
            Some(_) => &mut self.more,
        } += 1;
    }
    /// "同一区块 1 笔、下一区块 2 笔…，没买上 3 笔". None without an order to speak of.
    pub fn line(&self) -> Option<String> {
        if self.all() == 0 {
            return None;
        }
        let mut s = match self.before {
            0 => String::new(),
            n => format!("早于对方 {n} 笔、"),
        };
        write!(
            s,
            "同一区块 {} 笔、下一区块 {} 笔、晚 2 块 {} 笔、晚 3 块以上 {} 笔",
            self.same, self.next, self.two, self.more
        )
        .ok();
        if self.unknown > 0 {
            write!(s, "、查不到区块 {} 笔", self.unknown).ok();
        }
        write!(s, "，没买上 {} 笔", self.unfilled).ok();
        Some(s)
    }
}

/// Those buys that followed a fill when the chain showed it, and those that were made before
/// a block held it: see `Engine::ingest_ahead`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
pub struct Landings {
    pub followed: Landing,
    pub ahead: Landing,
}

/// Of the newest `most` buys whose signal came between `from` and `to`. An order without a
/// result yet is left out.
pub fn landings(c: &Connection, from: i64, to: i64, most: usize) -> Result<Landings> {
    let mut out = Landings::default();
    if !db::flag(c, "live")? {
        return Ok(out);
    }
    // The few orders are read first, and the decision of each is looked up.
    let mut q = c.prepare_cached(
        "SELECT i.hash,i.source,i.data FROM intents i CROSS JOIN decisions d ON d.id=i.source
         WHERE i.status NOT IN ('UNKNOWN','PENDING') AND d.observed_ms>=?1 AND d.observed_ms<?2
         ORDER BY i.rowid DESC",
    )?;
    let mut rows = q.query([from, to])?;
    let mut left = most;
    while let Some(r) = rows.next()? {
        if left == 0 {
            break;
        }
        let source = r.get_ref(1)?.as_str()?;
        let ahead = source.starts_with(AHEAD_ID);
        if !ahead && !source.starts_with(FILL_ID) {
            continue;
        }
        let Ok(order) = serde_json::from_str::<Intent>(r.get_ref(2)?.as_str()?) else {
            continue;
        };
        if order.side != Side::Buy {
            continue;
        }
        left -= 1;
        let of = match ahead {
            true => &mut out.ahead,
            false => &mut out.followed,
        };
        if order.filled.qty == ZERO {
            of.unfilled += 1;
            continue;
        }
        let ours = first_block(c, "own", r.get_ref(0)?.as_str()?)?;
        let after = match (ours, followed_block(c, source)?) {
            (Some(ours), Some(theirs)) => Some(ours as i64 - theirs as i64),
            _ => None,
        };
        of.add(after);
    }
    Ok(out)
}
/// The block of the fill that an order followed: of the first one, where it followed several
/// that came together.
fn followed_block(c: &Connection, source: &str) -> Result<Option<u64>> {
    if let Some(rest) = source.strip_prefix(AHEAD_ID) {
        let tx = rest.split(':').next().unwrap_or_default();
        return first_block(c, "chain", &format!("{FILL_ID}{tx}"));
    }
    let parts = db::get::<Vec<String>>(c, &format!("components:{source}"))?
        .unwrap_or_else(|| vec![source.to_owned()]);
    let mut q = c.prepare_cached("SELECT payload FROM raw WHERE source='chain' AND id=?")?;
    let mut first = None;
    for part in parts {
        let mut rows = q.query([&part])?;
        let Some(row) = rows.next()? else {
            return Ok(None);
        };
        first = earlier(first, row.get_ref(0)?.as_str()?);
    }
    Ok(first)
}
/// The first block that holds a log of `source` whose name starts with `head` and a colon.
fn first_block(c: &Connection, source: &str, head: &str) -> Result<Option<u64>> {
    let mut q =
        c.prepare_cached("SELECT payload FROM raw WHERE source=?1 AND id>?2||':' AND id<?2||';'")?;
    let mut rows = q.query(params![source, head])?;
    let mut first = None;
    while let Some(row) = rows.next()? {
        first = earlier(first, row.get_ref(0)?.as_str()?);
    }
    Ok(first)
}
/// The earlier one of the block `first` and that of the log `payload`.
fn earlier(first: Option<u64>, payload: &str) -> Option<u64> {
    let log = serde_json::from_str::<Log>(payload).ok()?;
    let (block, _) = log.order().ok()?;
    Some(first.map_or(block, |first| first.min(block)))
}
