//! Where a buy landed, seen from the fill that it followed: the block, and within a block the
//! log. All of it is worked out from the ledger, which has the log of the fill and those of
//! our own.
//!
//! What counts as having kept up is strict: behind the fill in the same block, or in the block
//! after. A buy in front of it, or settled by the very same transaction, was not made because
//! of it.
//!
//! [`landings`] is about orders: only those that followed a fill on Predict directly. A bet on
//! Polymarket is on another chain, and an order that made up for shares that were missed
//! earlier followed nothing. One that bought nothing is counted as well, and so is one that
//! waits for its result: a figure of those that got through alone would say that the bot is
//! fast when it is only seldom through. What no order was made for is not in it, see
//! [`crate::race`] for that. On paper an order is in no block, so there is nothing to count.
use crate::{
    db,
    engine::AHEAD_ID,
    orders::Intent,
    protocol::{FILL_ID, Fill, Log, Side},
    units::ZERO,
};
use anyhow::Result;
use rusqlite::{Connection, params};
use serde::Serialize;
use serde_json::{Value, json};
use std::{collections::BTreeMap, fmt::Write};

/// The place of a fill on the chain.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize)]
pub struct Place {
    pub block: u64,
    pub index: u64,
    pub tx: String,
}
impl Place {
    pub fn of(f: &Fill) -> Self {
        Self {
            block: f.block,
            index: f.index,
            tx: f.tx.to_ascii_lowercase(),
        }
    }
    fn of_log(payload: &str) -> Option<Self> {
        let log = serde_json::from_str::<Log>(payload).ok()?;
        let (block, index) = log.order().ok()?;
        let tx = log.transaction_hash.to_ascii_lowercase();
        Some(Self { block, index, tx })
    }
}

/// Where a buy landed, seen from the fill it is set against.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Spot {
    /// In an earlier block.
    Before,
    /// Settled by the very same transaction.
    SameTx,
    /// In the same block, and in front of it.
    SameBefore,
    /// In the same block, and behind it.
    SameAfter,
    Next,
    Two,
    More,
    /// It only had offers of its own taken, which takes no speed.
    Passive,
    /// It bought nothing.
    None,
    /// An order of ours has no result yet.
    Waiting,
    /// It bought, and the ledger lacks a log that says where.
    Unknown,
}
impl Spot {
    pub const ALL: [Self; 11] = [
        Self::Before,
        Self::SameTx,
        Self::SameBefore,
        Self::SameAfter,
        Self::Next,
        Self::Two,
        Self::More,
        Self::Passive,
        Self::None,
        Self::Waiting,
        Self::Unknown,
    ];
    pub fn between(theirs: &Place, buy: &Place) -> Self {
        if buy.tx == theirs.tx {
            return Self::SameTx;
        }
        match buy.block.checked_sub(theirs.block) {
            None => Self::Before,
            Some(0) if buy.index < theirs.index => Self::SameBefore,
            Some(0) => Self::SameAfter,
            Some(1) => Self::Next,
            Some(2) => Self::Two,
            Some(_) => Self::More,
        }
    }
    /// Whether it kept up.
    pub fn hit(self) -> bool {
        matches!(self, Self::SameAfter | Self::Next)
    }
    /// Whether it was made after the fill, however late.
    pub fn after(self) -> bool {
        self.hit() || matches!(self, Self::Two | Self::More)
    }
    pub fn cn(self) -> &'static str {
        match self {
            Self::Before => "早于对方",
            Self::SameTx => "同一笔交易",
            Self::SameBefore => "同块在前",
            Self::SameAfter => "同块在后",
            Self::Next => "下一区块",
            Self::Two => "晚 2 块",
            Self::More => "晚 3 块以上",
            Self::Passive => "只有挂单成交",
            Self::None => "没买上",
            Self::Waiting => "等结果",
            Self::Unknown => "查不到区块",
        }
    }
}

/// How many buys landed in each spot.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Tally(BTreeMap<Spot, usize>);
impl Tally {
    pub fn add(&mut self, spot: Spot) {
        *self.0.entry(spot).or_default() += 1;
    }
    pub fn of(&self, spot: Spot) -> usize {
        self.0.get(&spot).copied().unwrap_or(0)
    }
    /// All of them, with those that came to nothing.
    pub fn all(&self) -> usize {
        self.0.values().sum()
    }
    /// Those that kept up.
    pub fn hits(&self) -> usize {
        self.0
            .iter()
            .filter(|(spot, _)| spot.hit())
            .map(|x| x.1)
            .sum()
    }
    /// How many of all kept up, in percent. None of nothing: that is neither never nor always.
    pub fn rate(&self) -> Option<String> {
        percent(self.hits(), self.all())
    }
    pub fn json(&self) -> Value {
        let mut out = json!({"all": self.all(), "hits": self.hits(), "rate": self.rate()});
        out["spots"] = serde_json::to_value(&self.0).unwrap_or_default();
        out
    }
    /// "4/13（30.8%）". None without any.
    pub fn said(&self) -> Option<String> {
        let rate = self.rate()?;
        Some(format!("{}/{}（{rate}%）", self.hits(), self.all()))
    }
    /// "同块在后 1 笔、下一区块 3 笔、没买上 2 笔", with the spots that came up. None without any.
    pub fn line(&self) -> Option<String> {
        let mut s = String::new();
        for (spot, n) in &self.0 {
            let and = if s.is_empty() { "" } else { "、" };
            write!(s, "{and}{} {n} 笔", spot.cn()).ok();
        }
        (!s.is_empty()).then_some(s)
    }
}
impl FromIterator<(Spot, usize)> for Tally {
    fn from_iter<T: IntoIterator<Item = (Spot, usize)>>(all: T) -> Self {
        Self(all.into_iter().filter(|(_, n)| *n > 0).collect())
    }
}
/// `part` of `all` in percent, with one decimal, as in "33.3". None of nothing.
pub(crate) fn percent(part: usize, all: usize) -> Option<String> {
    let tenths = (part * 1000 + all / 2).checked_div(all)?;
    Some(format!("{}.{}", tenths / 10, tenths % 10))
}

/// Those buys that followed a fill when the chain showed it, and those that were made before
/// a block held it: see `Engine::ingest_ahead`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Landings {
    pub followed: Tally,
    pub ahead: Tally,
}
impl Landings {
    pub fn json(&self) -> Value {
        json!({"followed": self.followed.json(), "ahead": self.ahead.json()})
    }
}

/// Of the newest `most` buys whose signal came between `from` and `to`.
pub fn landings(c: &Connection, from: i64, to: i64, most: usize) -> Result<Landings> {
    let mut out = Landings::default();
    if !db::flag(c, "live")? {
        return Ok(out);
    }
    // The few orders are read first, and the decision of each is looked up.
    let mut q = c.prepare_cached(
        "SELECT i.hash,i.source,i.data FROM intents i CROSS JOIN decisions d ON d.id=i.source
         WHERE d.observed_ms>=?1 AND d.observed_ms<?2 ORDER BY i.rowid DESC",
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
        of.add(if order.status.open() {
            Spot::Waiting
        } else if order.filled.qty == ZERO {
            Spot::None
        } else {
            let ours = first(c, "own", r.get_ref(0)?.as_str()?)?;
            match (followed(c, source)?, ours) {
                (Some(theirs), Some(ours)) => Spot::between(&theirs, &ours),
                _ => Spot::Unknown,
            }
        });
    }
    Ok(out)
}
/// The place of the fill that an order followed: of the first one, where it followed several
/// that came together.
fn followed(c: &Connection, source: &str) -> Result<Option<Place>> {
    if let Some(rest) = source.strip_prefix(AHEAD_ID) {
        let tx = rest.split(':').next().unwrap_or_default();
        return first(c, "chain", &format!("{FILL_ID}{tx}"));
    }
    let parts = db::get::<Vec<String>>(c, &format!("components:{source}"))?
        .unwrap_or_else(|| vec![source.to_owned()]);
    let mut q = c.prepare_cached("SELECT payload FROM raw WHERE source='chain' AND id=?")?;
    let mut all = vec![];
    for part in parts {
        let mut rows = q.query([&part])?;
        let Some(row) = rows.next()? else {
            return Ok(None);
        };
        all.extend(Place::of_log(row.get_ref(0)?.as_str()?));
    }
    Ok(all.into_iter().min())
}
/// The first place of a log of `source` whose name starts with `head` and a colon.
fn first(c: &Connection, source: &str, head: &str) -> Result<Option<Place>> {
    let mut q =
        c.prepare_cached("SELECT payload FROM raw WHERE source=?1 AND id>?2||':' AND id<?2||';'")?;
    let mut rows = q.query(params![source, head])?;
    let mut all = vec![];
    while let Some(row) = rows.next()? {
        all.extend(Place::of_log(row.get_ref(0)?.as_str()?));
    }
    Ok(all.into_iter().min())
}
