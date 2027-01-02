//! Who buys how soon after whom. A chance is the first buy with which an account took an offer
//! in a round, on a side of it. Whoever else buys that side of that round is set against it by
//! the place on the chain. Our own buys and those of the other watched accounts are counted in
//! the same way and over the same chances, so that they can be compared.
//!
//! A chance that nobody took counts as well. A figure of the orders alone, as
//! [`crate::landing`] has it, says nothing of the buys that no order was made for.
//!
//! Only accounts on Predict are in here: a bet on Polymarket is on another chain and has no
//! block in common with us.
use crate::{
    config::{Config, Watchlist},
    db,
    engine::{AHEAD_BOUGHT, AHEAD_ID},
    follow,
    landing::{Place, Spot, Tally, percent},
    orders::Intent,
    protocol::{Direction, FILL_ID, Fill, Log, Market, Protocol, Side},
    units::{Amount, ONE, ZERO, format_milli, round_milli},
};
use anyhow::Result;
use rusqlite::Connection;
use serde::Serialize;
use serde_json::{Value, json};
use std::{collections::BTreeMap, fmt::Write};

/// A chance is only counted once it is this old: whoever follows needs a few blocks, and the
/// last moments of the stretch that is looked at would count as missed otherwise.
const GRACE_MS: i64 = 30_000;
/// How many accounts are looked at, those that are followed first.
const ACCOUNTS: usize = 12;
/// How many others are set against each of them.
const OTHERS: usize = 12;
/// How many chances of an account are listed one by one.
const LISTED: usize = 50;
/// What the bot itself is called.
const US: &str = "本机器人";

/// The first buy with which somebody took an offer on a side of a round.
#[derive(Clone, Debug)]
struct Buy {
    place: Place,
    at: i64,
    cash: Amount,
    price: Amount,
}
impl Buy {
    fn of(f: &Fill) -> Result<Self> {
        Ok(Self {
            place: Place::of(f),
            at: f.time,
            cash: f.cash,
            price: f.cash.ratio(ONE, f.qty)?,
        })
    }
}
/// What the bot did about the first buy of an account.
#[derive(Clone, Debug)]
struct Did {
    followed: bool,
    /// It made an order for that very buy.
    ordered: bool,
    reason: String,
}
/// What an account did on a side of a round.
#[derive(Clone, Debug, Default)]
struct Buys {
    first: Option<(Buy, Did)>,
    /// How many fills each of the first blocks has in which it took offers.
    blocks: BTreeMap<u64, usize>,
    /// It had offers of its own taken.
    passive: bool,
    /// A buy of it cannot be read back.
    unread: bool,
}
impl Buys {
    /// Whether the first buy was all there was in its block. The bot waits a moment for the
    /// rest of a buy, which is of use to those that come in pieces.
    fn in_one(&self) -> bool {
        let pieces = |(buy, _): &(Buy, Did)| self.blocks.get(&buy.place.block).copied();
        self.first.as_ref().and_then(pieces) == Some(1)
    }
    fn spot(&self, theirs: &Place) -> Spot {
        match &self.first {
            Some((buy, _)) => Spot::between(theirs, &buy.place),
            None if self.unread => Spot::Unknown,
            None if self.passive => Spot::Passive,
            None => Spot::None,
        }
    }
}
/// What we did on a side of a round.
#[derive(Clone, Debug, Default)]
struct Ours {
    first: Option<Buy>,
    /// That one was ordered before a block held what it followed.
    ahead: bool,
    /// An order waits for its result.
    waiting: bool,
    /// One bought something, and the ledger has no log of it.
    unread: bool,
}
impl Ours {
    fn spot(&self, theirs: &Place) -> Spot {
        match &self.first {
            Some(buy) => Spot::between(theirs, &buy.place),
            None if self.unread => Spot::Unknown,
            None if self.waiting => Spot::Waiting,
            None => Spot::None,
        }
    }
}

/// A side of a round: the market, and up or down.
type Half = (String, Direction);
/// What the ledger has of the rounds of a stretch of time.
#[derive(Default)]
struct Rounds {
    markets: BTreeMap<String, Market>,
    /// By account.
    buys: BTreeMap<String, BTreeMap<Half, Buys>>,
    ours: BTreeMap<Half, Ours>,
}
impl Rounds {
    /// Every round in which a buy was seen between `from` and `to`. All of a round is read,
    /// so that the first buy in it is that and not the first one after `from`.
    fn read(c: &Connection, listed: &follow::List, from: i64, to: i64) -> Result<Self> {
        let mut out = Self::default();
        let mut q = c.prepare_cached(
            "SELECT DISTINCT market FROM decisions
             WHERE observed_ms>=?1 AND observed_ms<?2 AND side='BUY'",
        )?;
        let markets = q
            .query_map([from, to], |r| r.get::<_, String>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        let live = db::flag(c, "live")?;
        for id in markets {
            let Some(m) = db::get::<Market>(c, &format!("market_meta:{id}"))? else {
                continue;
            };
            out.read_theirs(c, listed, &m)?;
            if live {
                out.read_ours(c, &m)?;
            }
            out.markets.insert(id, m);
        }
        Ok(out)
    }
    fn read_theirs(&mut self, c: &Connection, listed: &follow::List, m: &Market) -> Result<()> {
        let mut q = c.prepare_cached(
            "SELECT id,wallet,outcome,source_ms,history,reason,intent IS NOT NULL FROM decisions
             WHERE market=?1 AND side='BUY' ORDER BY source_ms,rowid",
        )?;
        let mut rows = q.query([&m.id])?;
        let mut found: BTreeMap<(String, Direction), i64> = BTreeMap::new();
        while let Some(r) = rows.next()? {
            let (id, wallet): (String, String) = (r.get(0)?, r.get(1)?);
            // Neither what was made up for later nor a bet on another chain is a buy here.
            if !id.starts_with(FILL_ID) || crate::poly::is(&wallet) {
                continue;
            }
            let Some(dir) = direction(r.get_ref(2)?.as_str()?) else {
                continue;
            };
            let at: i64 = r.get(3)?;
            let key = (wallet, dir);
            // Each has the time of the earliest fill in it: a later one has none before these.
            if found.get(&key).is_some_and(|first| at > *first) {
                continue;
            }
            let parts = db::get::<Vec<String>>(c, &format!("components:{id}"))?;
            let fills = fills(c, &parts.unwrap_or_else(|| vec![id]), m, &key.0)?;
            let of = self.buys.entry(key.0.clone()).or_default();
            let of = of.entry((m.id.clone(), dir)).or_default();
            let Some(fills) = fills else {
                of.unread = true;
                continue;
            };
            of.passive |= fills.iter().any(|f| !f.taker);
            for f in fills.iter().filter(|f| f.taker) {
                *of.blocks.entry(f.block).or_default() += 1;
            }
            let taken = fills.iter().filter(|f| f.taker);
            let Some(f) = taken.min_by_key(|f| Place::of(f)) else {
                continue;
            };
            let buy = Buy::of(f)?;
            if of.first.as_ref().is_none_or(|x| buy.place < x.0.place) {
                let (history, reason): (bool, String) = (r.get(4)?, r.get(5)?);
                let did = Did {
                    // One that was only read later is not decided on, whoever made it.
                    followed: match history {
                        true => listed.contains(&key.0),
                        false => reason != "仅观察",
                    },
                    ordered: r.get::<_, bool>(6)? || reason == AHEAD_BOUGHT,
                    reason,
                };
                of.first = Some((buy, did));
            }
            found.entry(key).or_insert(at);
        }
        Ok(())
    }
    fn read_ours(&mut self, c: &Connection, m: &Market) -> Result<()> {
        let mut q = c.prepare_cached("SELECT hash,data FROM intents WHERE market=?")?;
        let mut own = c.prepare_cached(
            "SELECT payload FROM raw WHERE source='own' AND id>?1||':' AND id<?1||';'",
        )?;
        let mut rows = q.query([&m.id])?;
        while let Some(r) = rows.next()? {
            let Ok(order) = serde_json::from_str::<Intent>(r.get_ref(1)?.as_str()?) else {
                continue;
            };
            if order.side != Side::Buy {
                continue;
            }
            let of = self.ours.entry((m.id.clone(), order.dir)).or_default();
            of.waiting |= order.status.open();
            if order.filled.qty == ZERO {
                continue;
            }
            let hash: String = r.get(0)?;
            let mut logs = own.query([&hash])?;
            let mut first: Option<Fill> = None;
            while let Some(log) = logs.next()? {
                let all = decoded(log.get_ref(0)?.as_str()?, m);
                let ours = all
                    .into_iter()
                    .filter(|f| f.hash.eq_ignore_ascii_case(&hash));
                first = ours.chain(first).min_by_key(Place::of);
            }
            let Some(f) = first else {
                of.unread = true;
                continue;
            };
            let buy = Buy::of(&f)?;
            if of.first.as_ref().is_none_or(|x| buy.place < x.place) {
                of.ahead = order.source.starts_with(AHEAD_ID);
                of.first = Some(buy);
            }
        }
        Ok(())
    }
}
fn direction(text: &str) -> Option<Direction> {
    match text {
        "U" => Some(Direction::U),
        "D" => Some(Direction::D),
        _ => None,
    }
}
fn decoded(payload: &str, m: &Market) -> Vec<Fill> {
    let log = serde_json::from_str::<Log>(payload).ok();
    log.and_then(|log| log.decode_all(m).ok())
        .unwrap_or_default()
}
/// The fills of those names. None if one of them cannot be read back.
fn fills(c: &Connection, parts: &[String], m: &Market, wallet: &str) -> Result<Option<Vec<Fill>>> {
    let mut q = c.prepare_cached("SELECT payload FROM raw WHERE source='chain' AND id=?")?;
    let mut out = vec![];
    for part in parts {
        let mut rows = q.query([part])?;
        let Some(row) = rows.next()? else {
            return Ok(None);
        };
        let all = decoded(row.get_ref(0)?.as_str()?, m);
        match all
            .into_iter()
            .find(|f| f.id == *part && f.wallet == wallet)
        {
            Some(f) => out.push(f),
            None => return Ok(None),
        }
    }
    Ok(Some(out))
}

/// A buyer set against the chances of an account.
#[derive(Clone, Debug, Default)]
pub struct Runner {
    /// None for the bot itself.
    pub wallet: Option<String>,
    pub name: String,
    pub follow: bool,
    pub tally: Tally,
    /// Of its buys after theirs: how many blocks later each was, and how much dearer, in
    /// thousandths.
    behind: Vec<u64>,
    dearer: Vec<i128>,
}
impl Runner {
    fn add(&mut self, theirs: &Buy, spot: Spot, buy: Option<&Buy>) {
        self.tally.add(spot);
        if let Some(buy) = buy.filter(|_| spot.after()) {
            self.behind.push(buy.place.block - theirs.place.block);
            let milli = |x: &Buy| round_milli(x.price) as i128;
            self.dearer.push(milli(buy) - milli(theirs));
        }
    }
    /// The most blocks that `pct` percent of its buys after theirs were behind.
    pub fn behind(&self, pct: usize) -> Option<u64> {
        let mut all = self.behind.clone();
        all.sort_unstable();
        let nth = (all.len() * pct).div_ceil(100).max(1);
        all.get(nth - 1).copied()
    }
    /// How much more than theirs it paid on average for a share: "0.008", or "-0.003".
    pub fn dearer(&self) -> Option<String> {
        let n = i128::try_from(self.dearer.len()).ok().filter(|n| *n > 0)?;
        let sum = self.dearer.iter().sum::<i128>();
        let mean = (sum.abs() + n / 2) / n;
        let sign = if sum < 0 && mean > 0 { "-" } else { "" };
        Some(format!("{sign}{}", format_milli(mean.unsigned_abs())))
    }
    fn json(&self) -> Value {
        json!({
            "wallet": self.wallet, "name": self.name, "follow": self.follow,
            "tally": self.tally.json(), "behind_p50": self.behind(50),
            "behind_p95": self.behind(95), "behind_max": self.behind(100),
            "dearer": self.dearer(),
        })
    }
    /// "跟上 8/12（66.7%）：同块在后 2 笔、…；晚几块的中位数 1，均价贵 0.008".
    fn line(&self) -> String {
        let mut s = format!(
            "{}：跟上 {}：{}",
            self.name,
            self.tally.said().unwrap_or_default(),
            self.tally.line().unwrap_or_default()
        );
        if let (Some(behind), Some(dearer)) = (self.behind(50), self.dearer()) {
            write!(s, "；中位晚 {behind} 块").ok();
            match dearer.strip_prefix('-') {
                Some(less) => write!(s, "，均价便宜 {less}"),
                None if dearer == "0" => Ok(()),
                None => write!(s, "，均价贵 {dearer}"),
            }
            .ok();
        }
        s
    }
}
/// One chance, and what we made of it.
#[derive(Clone, Debug, Serialize)]
pub struct Row {
    pub market: String,
    pub dir: Direction,
    /// The time of its block.
    pub at: i64,
    pub theirs: Place,
    pub price: Amount,
    pub ours: Option<Place>,
    pub our_price: Option<Amount>,
    pub spot: Spot,
    pub spot_cn: &'static str,
    /// Ours was ordered before a block held theirs.
    pub ahead: bool,
    /// An order was made for that very buy, and what the bot did about it.
    pub ordered: bool,
    pub reason: String,
}
/// The chances of one account, and who took them.
#[derive(Clone, Debug)]
pub struct Race {
    pub wallet: String,
    pub name: String,
    pub follow: bool,
    /// Its chances and what they cost it, by the kind of contract that settled them. Only
    /// those of the older kind can be bought before a block holds them.
    pub legacy: (usize, Amount),
    pub v2: (usize, Amount),
    /// How many of its chances were a single fill, with no other in the same block.
    pub in_one: usize,
    /// The bot, over the chances that it was to follow.
    pub us: Option<Runner>,
    /// The other accounts that bought any of it, those that kept up most first.
    pub others: Vec<Runner>,
    /// Those of our chances that an order was made for. What the limits let go by on purpose
    /// is in the count of `us` and not in this one.
    pub ordered: Tally,
    /// Why there was no order for the others, the most first.
    pub skipped: Vec<(String, usize)>,
    /// The newest chances of the bot first.
    pub rows: Vec<Row>,
}
impl Race {
    pub fn chances(&self) -> usize {
        self.legacy.0 + self.v2.0
    }
    fn json(&self) -> Value {
        let others: Vec<Value> = self.others.iter().map(Runner::json).collect();
        json!({
            "wallet": self.wallet, "name": self.name, "follow": self.follow,
            "chances": self.chances(),
            "legacy": {"n": self.legacy.0, "cash": self.legacy.1},
            "v2": {"n": self.v2.0, "cash": self.v2.1,
                "share": percent(self.v2.0, self.chances())},
            "in_one": {"n": self.in_one, "share": percent(self.in_one, self.chances())},
            "us": self.us.as_ref().map(Runner::json), "others": others,
            "ordered": self.ordered.json(), "skipped": self.skipped, "rows": self.rows,
        })
    }
}

/// The accounts that had chances between `from` and `to`, those that are followed first, then
/// by how many they had.
pub fn races(c: &Connection, cfg: &Config, w: &Watchlist, from: i64, to: i64) -> Result<Vec<Race>> {
    let listed = follow::list(c, cfg, w)?;
    let live = db::flag(c, "live")?;
    let all = Rounds::read(c, &listed, from, to)?;
    type Chances<'a> = Vec<(&'a Half, &'a (Buy, Did))>;
    let mut of: Vec<(&String, Chances)> = vec![];
    for (wallet, halves) in &all.buys {
        let chances: Chances = halves
            .iter()
            .filter_map(|(half, buys)| Some((half, buys.first.as_ref()?)))
            .filter(|(_, (buy, _))| (from..to - GRACE_MS).contains(&buy.at))
            .collect();
        if !chances.is_empty() {
            of.push((wallet, chances));
        }
    }
    of.sort_by_key(|(wallet, chances)| {
        let rank = (listed.contains(*wallet), chances.len());
        (std::cmp::Reverse(rank), *wallet)
    });
    of.truncate(ACCOUNTS);
    // From when on the ledger has the fills of an account. It did not miss what came before.
    let mut since = BTreeMap::new();
    for wallet in all.buys.keys() {
        let mut q = c.prepare_cached("SELECT min(source_ms) FROM decisions WHERE wallet=?")?;
        let first: Option<i64> = q.query_row([wallet], |r| r.get(0))?;
        since.insert(wallet, first.unwrap_or(i64::MAX));
    }
    let mut out = vec![];
    for (wallet, chances) in of {
        let mut race = Race {
            wallet: wallet.clone(),
            name: crate::monitor::display_name(c, wallet)?,
            follow: listed.contains(wallet),
            legacy: (0, ZERO),
            v2: (0, ZERO),
            in_one: 0,
            us: None,
            others: vec![],
            ordered: Tally::default(),
            skipped: vec![],
            rows: vec![],
        };
        let mut skipped: BTreeMap<String, usize> = BTreeMap::new();
        for &(half, (theirs, did)) in &chances {
            let newer = all.markets.get(&half.0).map(|m| m.protocol) == Some(Protocol::Predict);
            let kind = if newer {
                &mut race.v2
            } else {
                &mut race.legacy
            };
            *kind = (kind.0 + 1, kind.1.plus(theirs.cash)?);
            race.in_one += usize::from(all.buys[wallet][half].in_one());
            if !live || !did.followed {
                continue;
            }
            let ours = all.ours.get(half);
            let first = ours.and_then(|x| x.first.as_ref());
            let spot = ours.map_or(Spot::None, |x| x.spot(&theirs.place));
            let us = race.us.get_or_insert_with(|| Runner {
                name: US.into(),
                ..Runner::default()
            });
            us.add(theirs, spot, first);
            if did.ordered {
                race.ordered.add(spot);
            } else {
                let why = crate::review::short_skip_reason(&did.reason, cfg);
                *skipped.entry(why).or_default() += 1;
            }
            race.rows.push(Row {
                market: half.0.clone(),
                dir: half.1,
                at: theirs.at,
                theirs: theirs.place.clone(),
                price: theirs.price,
                ours: first.map(|x| x.place.clone()),
                our_price: first.map(|x| x.price),
                spot,
                spot_cn: spot.cn(),
                ahead: ours.is_some_and(|x| x.ahead),
                ordered: did.ordered,
                reason: did.reason.clone(),
            });
        }
        race.rows.sort_by(|a, b| b.theirs.cmp(&a.theirs));
        race.rows.truncate(LISTED);
        race.skipped = skipped.into_iter().collect();
        race.skipped.sort_by_key(|(_, n)| std::cmp::Reverse(*n));
        for (other, halves) in all.buys.iter().filter(|(other, _)| *other != wallet) {
            let mut runner = Runner {
                wallet: Some(other.clone()),
                follow: listed.contains(other),
                ..Runner::default()
            };
            let nothing = Buys::default();
            for &(half, (theirs, _)) in &chances {
                if theirs.at < since[other] {
                    continue;
                }
                let buys = halves.get(half).unwrap_or(&nothing);
                let first = buys.first.as_ref().map(|x| &x.0);
                runner.add(theirs, buys.spot(&theirs.place), first);
            }
            // One that never came after this account has nothing to do with it.
            if !runner.behind.is_empty() {
                race.others.push(runner);
            }
        }
        race.others.sort_by(|a, b| {
            let key = |x: &Runner| (x.tally.hits(), x.behind.len());
            key(b).cmp(&key(a)).then(a.wallet.cmp(&b.wallet))
        });
        race.others.truncate(OTHERS);
        for x in &mut race.others {
            x.name = crate::monitor::display_name(c, x.wallet.as_deref().unwrap_or_default())?;
        }
        out.push(race);
    }
    Ok(out)
}

/// The most hours that are looked at.
pub const MOST_HOURS: i64 = 168;
/// What the console shows of the last `hours` hours before `t`.
pub fn view(c: &Connection, cfg: &Config, w: &Watchlist, hours: i64, t: i64) -> Result<Value> {
    let hours = hours.clamp(1, MOST_HOURS);
    let races = races(c, cfg, w, t - hours * 3_600_000, t + 1)?;
    Ok(json!({
        "hours": hours, "live": db::flag(c, "live")?,
        "spots": Spot::ALL.map(|spot| json!([spot, spot.cn()])),
        "races": races.iter().map(Race::json).collect::<Vec<_>>(),
    }))
}

/// How many followed accounts the page of the chat has, and how many others for each.
const PAGE: usize = 6;
const PAGE_OTHERS: usize = 3;
const PAGE_REASONS: usize = 4;
/// Telegram `/race [time]`: how soon the bot and the other watched accounts buy after each
/// account that is followed.
pub fn page(c: &Connection, cfg: &Config, w: &Watchlist, arg: &str, t: i64) -> Result<String> {
    let Some(hours) = hours(arg) else {
        let how = "写法：/race 看最近 24 小时，/race 12小时、/race 3天 看别的时间，最多 7 天。";
        return Ok(how.into());
    };
    let what = match hours % 24 {
        0 if hours > 24 => format!("最近 {} 天", hours / 24),
        _ => format!("最近 {hours} 小时"),
    };
    let live = db::flag(c, "live")?;
    let all = races(c, cfg, w, t - hours * 3_600_000, t + 1)?;
    let followed: Vec<&Race> = all.iter().filter(|x| x.follow).collect();
    let mut s = format!("谁跟得快 · {what}");
    if followed.is_empty() {
        s.push_str("\n这段时间，跟单中的 Predict 账号没有主动买入过。");
        return Ok(s);
    }
    s.push_str("\n对方在每场每个方向的第一笔主动买入算一次机会，没下单的也算在内。跟上：排在对方后面的同一区块，或下一个区块。\n");
    for x in followed.iter().take(PAGE) {
        write!(s, "\n【{}】{} 次机会", x.name, x.chances()).ok();
        if x.v2.0 > 0 {
            write!(s, "，{} 次走新合约（不能提前下单）", x.v2.0).ok();
        }
        if let Some(share) = percent(x.in_one, x.chances()) {
            write!(s, "，{share}% 是一笔成交买完的").ok();
        }
        if let Some(us) = &x.us {
            write!(s, "\n{}", us.line()).ok();
            if let Some(said) = x.ordered.said() {
                write!(s, "\n其中下过单的，跟上 {said}").ok();
            }
            if !x.skipped.is_empty() {
                let named = x.skipped.iter().take(PAGE_REASONS);
                let named: Vec<String> = named.map(|(why, n)| format!("{why} {n} 次")).collect();
                write!(s, "\n没下单的：{}", named.join("、")).ok();
                let rest = x
                    .skipped
                    .iter()
                    .skip(PAGE_REASONS)
                    .map(|x| x.1)
                    .sum::<usize>();
                if rest > 0 {
                    write!(s, "、其他 {rest} 次").ok();
                }
            }
        }
        for other in x.others.iter().take(PAGE_OTHERS) {
            write!(s, "\n{}", other.line()).ok();
        }
        s.push('\n');
    }
    if followed.len() > PAGE {
        let rest = followed.len() - PAGE;
        write!(s, "\n另有 {rest} 个跟单中的账号，在网页控制台的测速页看。").ok();
    }
    s.push_str(if live {
        "\n把别的账号加成只观察，就能和它们比。机会不到 100 次时，比例会忽高忽低。"
    } else {
        "\n模拟盘的订单不上链，这里只比较其他账号。"
    });
    Ok(s)
}
/// How many hours "12小时", "12h", "3天" or "3d" are. A day without anything.
fn hours(text: &str) -> Option<i64> {
    let text = text.trim().to_lowercase();
    if text.is_empty() {
        return Some(24);
    }
    let end = text.find(|ch: char| !ch.is_ascii_digit())?;
    let n: i64 = text[..end].parse().ok()?;
    let hours = match text[end..].trim() {
        "小时" | "h" => n,
        "天" | "d" => n.checked_mul(24)?,
        _ => return None,
    };
    (1..=MOST_HOURS).contains(&hours).then_some(hours)
}

#[cfg(test)]
mod tests;
