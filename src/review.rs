//! 复盘: each round the bot traded, and each Beijing day of rounds, worked out from the ledger:
//! the orders, the settlement and the decisions behind them. Nothing new is stored, so the
//! rounds traded before this version are reviewed too.
//!
//! What a round made is what the strategy's cash gained from it: the proceeds of its sells
//! net of fees, plus one USDT a share of the winner still held at the end, less what its buys
//! cost. A buy pays its fee in shares, so the shares held are net of it, as the portfolio
//! books them, and a rest under the smallest order is written off, as the portfolio does.
use crate::{
    check::{Names, clock, explain, gist, pause_reason, price, resume_command, short},
    config::{Config, Watchlist},
    db,
    monitor::Graph,
    orders::Intent,
    protocol::{Direction, MIN_SHARES, Side},
    units::{Amount, ONE, ZERO, beijing_day, bjt, clean, clip},
};
use anyhow::Result;
use rusqlite::{Connection, OptionalExtension};
use serde_json::{Value, json};
use std::{
    cmp::Ordering,
    collections::{BTreeMap, HashMap, hash_map::DefaultHasher},
    fmt::Write as _,
    hash::{Hash, Hasher},
};

/// One round the bot traded: one market, from its first entry to its settlement.
#[derive(Clone, Debug)]
pub struct Round {
    pub market: String,
    /// The market's window, once its parameters were saved.
    pub start: Option<i64>,
    pub end: Option<i64>,
    /// The account the first entry followed. A reversal follows the same one.
    pub leader: String,
    /// The direction of the first entry.
    pub dir: Direction,
    pub winner: Option<Direction>,
    /// Orders that filled: entries and exits.
    pub buys: usize,
    pub sells: usize,
    /// USDT paid, and the shares it bought before the fee taken in shares.
    pub cost: Amount,
    pub bought: Amount,
    /// Shares sold, and the USDT they brought in net of fees.
    pub sold: Amount,
    pub proceeds: Amount,
    /// One USDT a share of the winner still held at the end. Known once the market settled,
    /// or once every share was sold.
    pub payout: Option<Amount>,
    /// The followed account's average price in the window that triggered the first entry.
    pub leader_price: Amount,
    /// Our average price for the shares of the first direction.
    pub price: Option<Amount>,
    /// From the block of the followed fill to our first order: its reservation on paper, the
    /// venue's answer live. Unknown without the fill's timings.
    pub delay_ms: Option<i64>,
    /// An order of the round still waits for its result.
    pub open: bool,
    /// When the first entry was decided.
    pub first_ms: Option<i64>,
    /// The round also bought the other direction.
    pub reversed: bool,
    /// Shares the venue kept as the fee on our buys. `bought` includes them.
    pub fee: Amount,
}
impl Round {
    /// What the round made, in wei of USDT, negative for a loss. Once its payout is known.
    pub fn pnl(&self) -> Option<i128> {
        let payout = self.payout?;
        Some(wei(self.proceeds) + wei(payout) - wei(self.cost))
    }
    /// The Beijing day it counts in: the day its market closed.
    pub fn day(&self) -> Option<i64> {
        self.end.or(self.first_ms).map(beijing_day)
    }
    /// "16:50–16:55", or the time of the first entry when the window is unknown.
    fn window(&self) -> String {
        match (self.start, self.end, self.first_ms) {
            (Some(start), Some(end), _) => format!("{}–{}", clock(start), clock(end)),
            (.., Some(first)) => clock(first),
            _ => "时间未知".into(),
        }
    }
    fn state(&self) -> &'static str {
        match self.pnl() {
            _ if self.open => "订单待核对",
            None => "等待结算",
            Some(_) if self.winner.is_none() => "已全部卖出",
            Some(n) if n > 0 => "赢",
            Some(n) if n < 0 => "输",
            Some(_) => "持平",
        }
    }
    fn json(&self, names: &Names) -> Value {
        json!({
            "market": self.market, "start": self.start, "end": self.end, "window": self.window(),
            "leader": self.leader, "name": names.of(&self.leader),
            "dir": self.dir, "winner": self.winner, "reversed": self.reversed,
            "buys": self.buys, "sells": self.sells,
            "cost": short(self.cost), "bought": short(self.bought), "sold": short(self.sold),
            "proceeds": short(self.proceeds), "payout": self.payout.map(short),
            "pnl": self.pnl().filter(|_| !self.open).map(money),
            "price": self.price.map(price), "leader_price": price(self.leader_price),
            "delay_ms": self.delay_ms, "open": self.open, "state": self.state(),
        })
    }
}

fn wei(a: Amount) -> i128 {
    i128::try_from(a.0).unwrap_or(i128::MAX)
}
/// Signed money in USDT as people read it: "+4.6", "-5", "0". Under a cent it keeps its
/// sign, "-0.00", so that it reads as the loss or gain it is counted as.
pub fn money(n: i128) -> String {
    let sign = match n.signum() {
        1 => "+",
        -1 => "-",
        _ => return "0".into(),
    };
    match short(Amount(n.unsigned_abs())) {
        cents if cents == "0" => format!("{sign}0.00"),
        cents => format!("{sign}{cents}"),
    }
}
fn side(d: Direction) -> usize {
    match d {
        Direction::U => 0,
        Direction::D => 1,
    }
}

/// A round while its orders are read.
struct Scan {
    x: Round,
    /// Shares held per direction, net of fees.
    held: [Amount; 2],
    /// Cost and gross shares of the first direction's buys.
    entry: (Amount, Amount),
}

/// Loads all saved market winners in one prefix scan instead of one query per round.
fn load_winners(c: &Connection) -> Result<HashMap<String, Direction>> {
    let mut out = HashMap::new();
    let mut q = c.prepare_cached(
        "SELECT substr(key,8),value FROM kv WHERE key>'winner:' AND key<'winner;'",
    )?;
    for row in q.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))? {
        let (id, raw) = row?;
        if let Ok(dir) = serde_json::from_str::<Direction>(&raw) {
            out.insert(id, dir);
        }
    }
    Ok(out)
}
/// Saved `(start, end)` window timestamps keyed by market id.
type MarketMetas = HashMap<String, (Option<i64>, Option<i64>)>;
/// Loads all saved market `(start, end)` windows in one prefix scan instead of one query per round.
fn load_metas(c: &Connection) -> Result<MarketMetas> {
    let mut out = HashMap::new();
    let mut q = c.prepare_cached(
        "SELECT substr(key,13),value FROM kv WHERE key>'market_meta:' AND key<'market_meta;'",
    )?;
    for row in q.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))? {
        let (id, raw) = row?;
        if let Ok(v) = serde_json::from_str::<Value>(&raw) {
            out.insert(id, (v["start"].as_i64(), v["end"].as_i64()));
        }
    }
    Ok(out)
}

/// Every round with an entry that filled or still waits, oldest first; or only `market`'s.
pub fn rounds(c: &Connection, market: Option<&str>) -> Result<Vec<Round>> {
    let live = db::flag(c, "live")?;
    // An order's source is the fill it followed, which keyed its decision and timings.
    let mut q = c.prepare_cached(
        "SELECT i.status,i.data,d.decided_ms,d.decision_us,d.submit_us,t.block_ms
         FROM intents i LEFT JOIN decisions d ON d.id=i.source LEFT JOIN timings t ON t.id=i.source
         WHERE ?1 IS NULL OR i.market=?1 ORDER BY i.rowid",
    )?;
    let mut rows = q.query([market])?;
    let mut found: Vec<Scan> = vec![];
    let mut at: HashMap<String, usize> = HashMap::new();
    while let Some(r) = rows.next()? {
        let status: String = r.get(0)?;
        let Ok(i) = serde_json::from_str::<Intent>(r.get_ref(1)?.as_str()?) else {
            continue;
        };
        let open = matches!(status.as_str(), "PENDING" | "UNKNOWN");
        let f = &i.filled;
        let n = match at.get(&i.market) {
            Some(n) => *n,
            // A round begins with an entry that filled or still waits for its result.
            None if i.side == Side::Buy && (open || f.qty > ZERO) => {
                let decided: Option<i64> = r.get(2)?;
                let delay_ms = delay(c, live, &i, decided, r.get(3)?, r.get(4)?, r.get(5)?)?;
                found.push(Scan {
                    x: Round {
                        market: i.market.clone(),
                        start: None,
                        end: None,
                        leader: i.leader.clone(),
                        dir: i.dir,
                        winner: None,
                        buys: 0,
                        sells: 0,
                        cost: ZERO,
                        bought: ZERO,
                        sold: ZERO,
                        proceeds: ZERO,
                        payout: None,
                        leader_price: i.vwap,
                        price: None,
                        delay_ms,
                        open: false,
                        first_ms: decided,
                        reversed: false,
                        fee: ZERO,
                    },
                    held: [ZERO; 2],
                    entry: (ZERO, ZERO),
                });
                at.insert(i.market.clone(), found.len() - 1);
                found.len() - 1
            }
            None => continue,
        };
        let s = &mut found[n];
        s.x.open |= open;
        if f.qty == ZERO {
            continue;
        }
        let held = &mut s.held[side(i.dir)];
        match i.side {
            Side::Buy => {
                s.x.buys += 1;
                s.x.cost = s.x.cost.plus(f.cash)?;
                s.x.bought = s.x.bought.plus(f.qty)?;
                s.x.fee = s.x.fee.plus(f.fee_asset)?;
                *held = held.plus(f.qty.saturating_sub(f.fee_asset))?;
                if i.dir == s.x.dir {
                    s.entry = (s.entry.0.plus(f.cash)?, s.entry.1.plus(f.qty)?);
                } else {
                    s.x.reversed = true;
                }
            }
            Side::Sell => {
                s.x.sells += 1;
                s.x.sold = s.x.sold.plus(f.qty)?;
                s.x.proceeds = s.x.proceeds.plus(f.cash.saturating_sub(f.fee_asset))?;
                *held = held.saturating_sub(f.qty);
            }
        }
    }
    let (winners, metas) = if market.is_none() && found.len() > 1 {
        (Some(load_winners(c)?), Some(load_metas(c)?))
    } else {
        (None, None)
    };
    let mut out = Vec::with_capacity(found.len());
    for Scan { mut x, held, entry } in found {
        x.winner = match &winners {
            Some(map) => map.get(&x.market).copied(),
            None => db::get::<Direction>(c, &format!("winner:{}", x.market))?,
        };
        match &metas {
            Some(map) => {
                if let Some(&(start, end)) = map.get(&x.market) {
                    x.start = start;
                    x.end = end;
                }
            }
            None => {
                if let Some(meta) = db::get::<Value>(c, &format!("market_meta:{}", x.market))? {
                    x.start = meta["start"].as_i64();
                    x.end = meta["end"].as_i64();
                }
            }
        }
        let left = |d: Direction| Some(held[side(d)]).filter(|n| *n >= MIN_SHARES);
        let sold_out = held.iter().all(|n| *n < MIN_SHARES);
        x.payout = match x.winner {
            _ if x.open => None,
            Some(w) => Some(left(w).unwrap_or(ZERO)),
            None if sold_out => Some(ZERO),
            None => None,
        };
        if entry.1 > ZERO {
            x.price = entry.0.ratio(ONE, entry.1).ok();
        }
        out.push(x);
    }
    Ok(out)
}
/// From the block of the followed fill to the order, as the latency page counts it.
fn delay(
    c: &Connection,
    live: bool,
    i: &Intent,
    decided: Option<i64>,
    decision_us: Option<i64>,
    submit_us: Option<i64>,
    block: Option<i64>,
) -> Result<Option<i64>> {
    let (Some(decided), Some(decision_us), Some(submit_us), Some(block)) =
        (decided, decision_us, submit_us, block)
    else {
        return Ok(None);
    };
    let done = if live {
        let Some(sent) = db::get::<i64>(c, &format!("transmit:{}", i.hash))? else {
            return Ok(None);
        };
        sent as f64 + submit_us as f64 / 1000.0
    } else {
        decided as f64 + (decision_us + submit_us) as f64 / 1000.0
    };
    Ok(Some((done - block as f64).round() as i64))
}

/// One round in a few lines: whom it followed, at what price and how fast, and what it made.
pub fn text(x: &Round, name: &str) -> String {
    let mut s = format!("市场 {}（{}）", x.market, x.window());
    if let Some(w) = x.winner {
        write!(s, "，胜方{}", w.cn()).ok();
    }
    write!(s, "\n跟随 {name} 买{}", x.dir.cn()).ok();
    if x.reversed {
        s.push_str("，之后反手");
    }
    if let Some(ours) = x.price {
        // A gap under a tenth of a cent reads as none.
        let gap = match ours.cmp(&x.leader_price) {
            Ordering::Greater => Some(("贵", ours.saturating_sub(x.leader_price))),
            Ordering::Less => Some(("便宜", x.leader_price.saturating_sub(ours))),
            Ordering::Equal => None,
        }
        .map(|(word, d)| (word, price(d)))
        .filter(|(_, d)| d != "0")
        .map(|(word, d)| format!("，{word} {d}"))
        .unwrap_or_default();
        write!(
            s,
            "，对方均价 {}，我们 {}{gap}",
            price(x.leader_price),
            price(ours)
        )
        .ok();
    }
    if let Some(ms) = x.delay_ms {
        write!(s, "，出块到下单 {ms} 毫秒").ok();
    }
    write!(s, "\n买入 {} 份，花 {} U", short(x.bought), short(x.cost)).ok();
    // The venue keeps its fee on a buy in shares, so fewer than were bought are held.
    if let Some(fee) = Some(short(x.fee)).filter(|f| f != "0") {
        write!(s, "，手续费 {fee} 份").ok();
    }
    if x.sells > 0 {
        write!(s, "；卖出 {} 份，得 {} U", short(x.sold), short(x.proceeds)).ok();
    }
    if let (Some(p), Some(_)) = (x.payout, x.winner) {
        write!(s, "；结算可兑付 {} U", short(p)).ok();
    }
    match x.pnl() {
        Some(n) if !x.open => write!(s, "\n本期盈亏 {} U，{}", money(n), x.state()).ok(),
        _ => write!(s, "\n{}", x.state()).ok(),
    };
    s
}

/// What a set of rounds made.
#[derive(Default)]
struct Tally {
    rounds: usize,
    settled: usize,
    wins: usize,
    losses: usize,
    pnl: i128,
    cost: Amount,
}
impl Tally {
    fn add(&mut self, x: &Round) {
        self.rounds += 1;
        self.cost = self.cost.plus(x.cost).unwrap_or(self.cost);
        if let Some(n) = x.pnl().filter(|_| !x.open) {
            self.settled += 1;
            self.pnl += n;
            match n.signum() {
                1 => self.wins += 1,
                -1 => self.losses += 1,
                _ => {}
            }
        }
    }
    /// Wins among the rounds that won or lost, in whole percent.
    fn rate(&self) -> Option<usize> {
        let decided = self.wins + self.losses;
        (decided > 0).then(|| (self.wins * 100 + decided / 2) / decided)
    }
    fn line(&self) -> String {
        let mut s = format!("{} 期", self.rounds);
        if self.settled > 0 {
            write!(s, "，赢 {} 输 {}", self.wins, self.losses).ok();
            if let Some(rate) = self.rate() {
                write!(s, "，胜率 {rate}%").ok();
            }
            write!(s, "，盈亏 {} U", money(self.pnl)).ok();
        }
        if self.settled < self.rounds {
            write!(s, "，{} 期还没有结果", self.rounds - self.settled).ok();
        }
        s
    }
    fn json(&self) -> Value {
        json!({
            "rounds": self.rounds, "settled": self.settled, "waiting": self.rounds - self.settled,
            "wins": self.wins, "losses": self.losses, "flat": self.settled - self.wins - self.losses,
            "win_rate": self.rate(), "pnl": money(self.pnl), "cost": short(self.cost),
        })
    }
}
/// Each followed account's tally, the best first.
fn by_leader<'a>(list: impl Iterator<Item = &'a Round>) -> Vec<(String, Tally)> {
    let mut map: BTreeMap<&str, Tally> = BTreeMap::new();
    for x in list {
        map.entry(&x.leader).or_default().add(x);
    }
    let mut rows = map
        .into_iter()
        .map(|(a, t)| (a.to_owned(), t))
        .collect::<Vec<_>>();
    rows.sort_by(|a, b| b.1.pnl.cmp(&a.1.pnl).then(b.1.rounds.cmp(&a.1.rounds)));
    rows
}

/// When a Beijing day began, in milliseconds.
fn day_start(day: i64) -> i64 {
    day.saturating_mul(86_400_000).saturating_sub(28_800_000)
}
/// "2026-12-18" for a Beijing day.
fn date(day: i64) -> String {
    let full = bjt(day_start(day));
    full.get(..10).map(str::to_owned).unwrap_or(full)
}
/// The Beijing day of a "2026-12-18" date, written exactly so.
pub fn parse_day(text: &str) -> Option<i64> {
    let d = chrono::NaiveDate::parse_from_str(text, "%Y-%m-%d").ok()?;
    if d.format("%Y-%m-%d").to_string() != text {
        return None;
    }
    let ms = d.and_hms_opt(0, 0, 0)?.and_utc().timestamp_millis();
    Some(beijing_day(ms.saturating_sub(28_800_000)))
}

/// Live fills of the tracked markets in a span.
struct Fills {
    all: i64,
    followed: i64,
    /// Why the rest were not followed, in plain words, the commonest first.
    skipped: Vec<(String, i64)>,
}
fn fills(c: &Connection, cfg: &Config, from: i64, to: i64) -> Result<Fills> {
    let mut q = c.prepare_cached(
        "SELECT reason,count(*) FROM decisions
         WHERE history=0 AND observed_ms>=? AND observed_ms<? GROUP BY reason",
    )?;
    let mut rows = q.query([from, to])?;
    let mut out = Fills {
        all: 0,
        followed: 0,
        skipped: vec![],
    };
    while let Some(r) = rows.next()? {
        let (reason, n): (String, i64) = (r.get(0)?, r.get(1)?);
        out.all += n;
        if matches!(reason.as_str(), "BUY" | "SELL") {
            out.followed += n;
            continue;
        }
        let plain = explain(&reason, cfg);
        match out.skipped.iter_mut().find(|(x, _)| *x == plain) {
            Some((_, m)) => *m += n,
            None => out.skipped.push((plain, n)),
        }
    }
    out.skipped
        .sort_by(|a, b| b.1.cmp(&a.1).then(a.0.cmp(&b.0)));
    Ok(out)
}

/// Rounds a Telegram review lists, newest first.
const SHOWN: usize = 6;
/// Missed buy attempts a Telegram review lists, newest first.
const MISSED_SHOWN: usize = 6;
/// Missed buy attempts the console lists per day, newest first.
const MISSED_CONSOLE: usize = 100;
/// Skip reasons it lists, the commonest first. The rest are added up in one line.
const REASONS: usize = 8;
/// Pauses, stops and resumptions it lists, the newest.
const EVENTS: usize = 8;
/// The console lists more of them.
const CONTROLS_SHOWN: usize = 100;

/// A missed followable buy attempt: either a BUY order that ended unfilled (cancelled/failed)
/// or one or more realtime BUY signals blocked before order creation, grouped per
/// (market, leader, direction, kind, reason).
struct Missed {
    time_ms: i64,
    market: String,
    window: String,
    leader: String,
    dir: String,
    kind: &'static str,
    reason: String,
    count: usize,
    leader_price: Option<String>,
    limit: Option<String>,
}
fn window_from_meta(metas: &MarketMetas, market: &str, fallback_ms: i64) -> String {
    if let Some(&(Some(start), Some(end))) = metas.get(market) {
        return format!("{}–{}", clock(start), clock(end));
    }
    clock(fallback_ms)
}
fn is_routine_buy_skip(reason: &str) -> bool {
    matches!(
        reason,
        "未首次跨线" | "被动买入" | "仅观察" | "等待同向确认" | "历史补账" | "重复" | "空批次"
    )
}
/// Collects missed buy attempts for a Beijing day: unfilled CANCELLED/FAILED BUY orders and
/// actionable skipped realtime BUY signals, grouped to prevent spam and sorted newest first.
fn missed(c: &Connection, cfg: &Config, day: i64, from: i64, to: i64) -> Result<Vec<Missed>> {
    type Key = (String, String, String, &'static str, String);
    let mut grouped: HashMap<Key, Missed> = HashMap::new();
    let metas = load_metas(c)?;
    // 1. BUY intents that were reserved/sent but ended cancelled or failed with zero fill.
    let mut q = c.prepare_cached(
        "SELECT i.status,i.data,d.decided_ms,d.observed_ms
         FROM intents i LEFT JOIN decisions d ON d.id=i.source
         WHERE i.status IN ('CANCELLED','FAILED') ORDER BY i.rowid",
    )?;
    let mut rows = q.query([])?;
    while let Some(r) = rows.next()? {
        let status: String = r.get(0)?;
        let Ok(i) = serde_json::from_str::<Intent>(r.get_ref(1)?.as_str()?) else {
            continue;
        };
        if i.side != Side::Buy || i.filled.qty > ZERO {
            continue;
        }
        let at: Option<i64> = r.get::<_, Option<i64>>(2)?.or(r.get(3)?);
        let (start, end) = metas.get(&i.market).copied().unwrap_or((None, None));
        let item_day = end.or(at).map(beijing_day);
        if item_day != Some(day) {
            continue;
        }
        let time_ms = at.or(end).unwrap_or(from);
        if time_ms >= to {
            continue;
        }
        let window = match (start, end) {
            (Some(start), Some(end)) => format!("{}–{}", clock(start), clock(end)),
            _ => clock(time_ms),
        };
        let reason = match status.as_str() {
            "FAILED" => "已下单但失败，未成交".to_owned(),
            _ => "已下单但未成交，已作废".to_owned(),
        };
        let dir = i.dir.to_string();
        let key: Key = (
            i.market.clone(),
            i.leader.clone(),
            dir.clone(),
            "order",
            reason.clone(),
        );
        let lp = (i.vwap > ZERO).then(|| price(i.vwap));
        let lim = (i.limit > ZERO).then(|| price(i.limit));
        match grouped.get_mut(&key) {
            Some(entry) => {
                entry.count += 1;
                if time_ms >= entry.time_ms {
                    entry.time_ms = time_ms;
                    entry.leader_price = lp;
                    entry.limit = lim;
                }
            }
            None => {
                grouped.insert(
                    key,
                    Missed {
                        time_ms,
                        market: i.market,
                        window,
                        leader: i.leader,
                        dir,
                        kind: "order",
                        reason,
                        count: 1,
                        leader_price: lp,
                        limit: lim,
                    },
                );
            }
        }
    }
    // 2. Realtime BUY decisions skipped for actionable reasons (not routine noise).
    let mut q = c.prepare_cached(
        "SELECT market,wallet,outcome,observed_ms,reason FROM decisions
         WHERE history=0 AND side='BUY' AND intent IS NULL AND observed_ms>=? AND observed_ms<?
         ORDER BY rowid",
    )?;
    let mut rows = q.query([from, to])?;
    while let Some(r) = rows.next()? {
        let (market, wallet, dir, observed_ms, raw_reason): (String, String, String, i64, String) =
            (r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?);
        if is_routine_buy_skip(&raw_reason) {
            continue;
        }
        let reason = explain(&raw_reason, cfg)
            .trim_start_matches("没跟：")
            .to_owned();
        let key: Key = (
            market.clone(),
            wallet.clone(),
            dir.clone(),
            "skip",
            reason.clone(),
        );
        match grouped.get_mut(&key) {
            Some(entry) => {
                entry.count += 1;
                if observed_ms > entry.time_ms {
                    entry.time_ms = observed_ms;
                }
            }
            None => {
                let window = window_from_meta(&metas, &market, observed_ms);
                grouped.insert(
                    key,
                    Missed {
                        time_ms: observed_ms,
                        market,
                        window,
                        leader: wallet,
                        dir,
                        kind: "skip",
                        reason,
                        count: 1,
                        leader_price: None,
                        limit: None,
                    },
                );
            }
        }
    }
    let mut list: Vec<Missed> = grouped.into_values().collect();
    list.sort_by(|a, b| {
        b.time_ms
            .cmp(&a.time_ms)
            .then_with(|| (b.kind == "order").cmp(&(a.kind == "order")))
            .then_with(|| b.count.cmp(&a.count))
    });
    Ok(list)
}
fn missed_line(x: &Missed, name: &str) -> String {
    let dir = match x.dir.as_str() {
        "U" => "涨",
        "D" => "跌",
        _ => "",
    };
    let mut s = format!(
        "{} 市场 {}（{}）· 跟随 {name} 买{dir} → {}",
        clock(x.time_ms),
        x.market,
        x.window,
        x.reason
    );
    let mut notes = vec![];
    if let Some(lp) = &x.leader_price {
        notes.push(format!("对方均价 {lp}"));
    }
    if let Some(lim) = &x.limit {
        notes.push(format!("限价 {lim}"));
    }
    if x.count > 1 {
        notes.push(format!("{} 笔", x.count));
    }
    if !notes.is_empty() {
        write!(s, "（{}）", notes.join("，")).ok();
    }
    s
}

/// What holds opening back right now, a line each, or that nothing does.
fn now_lines(c: &Connection, t: i64) -> Result<Vec<String>> {
    let resume = resume_command(db::flag(c, "live")?);
    let mut lines = vec![];
    // Once a daemon has ever written a heartbeat (or `started`), stopping or stalling it must
    // never read as "开仓正常".
    match db::get::<i64>(c, "heartbeat")? {
        Some(0) => lines.push("程序已停止运行，当前不会自动跟单".into()),
        Some(beat) if !db::running(c, t)? => lines.push(format!(
            "程序心跳已中断（最后心跳 {}），可能已退出或卡住，当前不会自动跟单",
            clock(beat)
        )),
        None if db::get::<i64>(c, "started")?.is_some() => {
            lines.push("程序未运行，当前不会自动跟单".into());
        }
        _ => {}
    }
    if db::flag(c, "emergency")? {
        lines.push(format!(
            "紧急停止中，全部自动交易已冻结。核对持仓后在服务器上执行 {resume} 解除"
        ));
    } else if db::flag(c, "pause")? {
        lines.push(format!(
            "开仓已暂停：{}。仍会跟随减仓，核对持仓后在服务器上执行 {resume} 解除",
            pause_reason(c, t)?
        ));
    }
    if db::flag(c, "reorg")? {
        lines.push("检测到链重组，自动交易已冻结，需要人工复核".into());
    }
    if db::pending(c, None)? {
        lines.push("有订单在等结果，核对完才开新仓".into());
    }
    // A market frozen while it still trades, or before it opens.
    let mut q = c.prepare_cached(
        "SELECT substr(key,6) FROM kv WHERE key>'lock:' AND key<'lock;' AND value='true'",
    )?;
    let ids = q
        .query_map([], |r| r.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for id in ids {
        let Some(meta) = db::get::<Value>(c, &format!("market_meta:{id}"))? else {
            continue;
        };
        let (Some(start), Some(end)) = (meta["start"].as_i64(), meta["end"].as_i64()) else {
            continue;
        };
        if end <= t {
            continue;
        }
        let why: Option<String> = c
            .prepare_cached(
                "SELECT body FROM alerts WHERE kind='市场已冻结' AND id>? AND id<?
                 ORDER BY created_ms DESC LIMIT 1",
            )?
            .query_row([format!("lock:{id}:"), format!("lock:{id};")], |r| r.get(0))
            .optional()?;
        let why = why
            .and_then(|b| b.lines().nth(2).map(str::to_owned))
            .unwrap_or_else(|| "原因未记录".into());
        lines.push(format!(
            "市场 {id}（{}–{}）已冻结：{why}",
            clock(start),
            clock(end)
        ));
    }
    if lines.is_empty() {
        lines.push("开仓正常".into());
    }
    Ok(lines)
}

/// Today's pauses, emergency stops and resumptions, and the markets frozen.
struct Events {
    /// When, and what happened, oldest first.
    controls: Vec<(i64, String)>,
    /// Each reason a market was frozen for: how often, and the newest time and market.
    frozen: Vec<(String, usize, i64, String)>,
}
fn events(c: &Connection, from: i64, to: i64) -> Result<Events> {
    let mut out = Events {
        controls: vec![],
        frozen: vec![],
    };
    // Manual pauses from CLI/web also emit a `control:Pause:...` alert alongside the `audit`
    // row below; exclude `control:%` here so each manual pause is counted once.
    let mut q = c.prepare_cached(
        "SELECT created_ms,kind,body FROM alerts
         WHERE ((kind='暂停新开仓' AND id NOT LIKE 'control:%') OR kind='市场已冻结')
           AND created_ms>=? AND created_ms<?",
    )?;
    let mut rows = q.query([from, to])?;
    while let Some(r) = rows.next()? {
        let at: i64 = r.get(0)?;
        let (kind, body): (String, String) = (r.get(1)?, r.get(2)?);
        if kind == "暂停新开仓" {
            out.controls
                .push((at, format!("暂停开仓：{}", gist(&body, 60))));
            continue;
        }
        // The header, "市场 <id>", then the reason and any details.
        let mut lines = body.lines().skip(1);
        let market = lines
            .next()
            .unwrap_or_default()
            .trim_start_matches("市场 ")
            .to_owned();
        let why = clip(lines.next().unwrap_or("原因未记录"), 40);
        match out.frozen.iter_mut().find(|e| e.0 == why) {
            Some(e) => {
                e.1 += 1;
                if at > e.2 {
                    (e.2, e.3) = (at, market);
                }
            }
            None => out.frozen.push((why, 1, at, market)),
        }
    }
    let mut q = c.prepare_cached(
        "SELECT time_ms,data FROM audit WHERE kind='control' AND time_ms>=? AND time_ms<?",
    )?;
    let mut rows = q.query([from, to])?;
    while let Some(r) = rows.next()? {
        let at: i64 = r.get(0)?;
        let what = match r.get_ref(1)?.as_str()? {
            "\"Pause\"" => "手动暂停开仓",
            "\"Emergency\"" => "紧急停止",
            "\"Resume\"" => "恢复开仓",
            _ => continue,
        };
        out.controls.push((at, what.to_owned()));
    }
    out.controls.sort_by_key(|e| e.0);
    out.frozen.sort_by(|a, b| b.1.cmp(&a.1).then(b.2.cmp(&a.2)));
    Ok(out)
}

/// The followed account's sells in the round's market from our first entry on: how many
/// were followed, and why the others were not. None without such sells.
fn exits(c: &Connection, cfg: &Config, x: &Round) -> Result<Option<String>> {
    let Some(from) = x.first_ms else {
        return Ok(None);
    };
    // A sell caught up after a gap is recorded late. Ten minutes after the end leaves room.
    let to = x.end.unwrap_or(from).saturating_add(600_000);
    let mut q = c.prepare_cached(
        "SELECT reason,count(*) FROM decisions WHERE observed_ms>=? AND observed_ms<=?
         AND market=? AND wallet=? AND side='SELL' GROUP BY reason",
    )?;
    let mut rows = q.query(rusqlite::params![from, to, x.market, x.leader])?;
    let (mut total, mut followed, mut missed) = (0, 0, Vec::<(String, i64)>::new());
    while let Some(r) = rows.next()? {
        let (reason, n): (String, i64) = (r.get(0)?, r.get(1)?);
        total += n;
        if reason == "SELL" {
            followed += n;
            continue;
        }
        let plain = explain(&reason, cfg);
        match missed.iter_mut().find(|(x, _)| *x == plain) {
            Some((_, m)) => *m += n,
            None => missed.push((plain, n)),
        }
    }
    if total == 0 {
        return Ok(None);
    }
    missed.sort_by(|a, b| b.1.cmp(&a.1).then(a.0.cmp(&b.0)));
    let mut parts = vec![];
    if followed > 0 {
        parts.push(format!("跟卖 {followed} 笔"));
    }
    parts.extend(missed.into_iter().map(|(why, n)| format!("{n} 笔，{why}")));
    Ok(Some(format!(
        "对方之后卖出 {total} 笔：{}",
        parts.join("；")
    )))
}

/// 复盘 for Telegram, in one message: what holds opening back now; today's rounds and what
/// they made, each followed account's share, missed buy attempts, the followed account's sells
/// in each round and why each other fill was not followed; today's pauses and frozen markets;
/// then yesterday and everything, a line each.
pub fn page(c: &Connection, cfg: &Config, w: &Watchlist, t: i64) -> Result<String> {
    let names = Names::new(&Graph::load(c, w)?);
    let all = rounds(c, None)?;
    let today = beijing_day(t);
    let of = |day: i64| all.iter().filter(move |x| x.day() == Some(day));
    let mut s = format!(
        "复盘 · 今天 {}\n【现在】",
        date(today).get(5..).unwrap_or_default()
    );
    s.push_str(&now_lines(c, t)?.join("\n"));
    s.push_str("\n\n【今天】");
    let mut tally = Tally::default();
    of(today).for_each(|x| tally.add(x));
    if tally.rounds == 0 {
        s.push_str("还没有下单的场次");
    } else {
        write!(s, "{}，共花 {} U", tally.line(), short(tally.cost)).ok();
        let mut delays = of(today).filter_map(|x| x.delay_ms).collect::<Vec<_>>();
        if !delays.is_empty() {
            delays.sort_unstable();
            write!(s, "\n出块到下单，中位数 {} 毫秒", delays[delays.len() / 2]).ok();
        }
        s.push_str("\n\n按跟单对象：");
        for (a, x) in by_leader(of(today)) {
            write!(s, "\n{}：{}", names.of(&a), x.line()).ok();
        }
        let list = of(today).collect::<Vec<_>>();
        if list.len() > SHOWN {
            write!(s, "\n\n最近 {SHOWN} 期，新的在上：").ok();
        } else {
            s.push_str("\n\n每一期，新的在上：");
        }
        for x in list.iter().rev().take(SHOWN) {
            write!(s, "\n\n{}", text(x, &names.of(&x.leader))).ok();
            if let Some(line) = exits(c, cfg, x)? {
                write!(s, "\n{line}").ok();
            }
        }
    }
    let missed_buys = missed(c, cfg, today, day_start(today), t.saturating_add(1))?;
    if !missed_buys.is_empty() {
        if missed_buys.len() > MISSED_SHOWN {
            write!(
                s,
                "\n\n今天未买上（共 {} 处，最近 {MISSED_SHOWN} 处，新的在上）：",
                missed_buys.len()
            )
            .ok();
        } else {
            write!(s, "\n\n今天未买上（{} 处，新的在上）：", missed_buys.len()).ok();
        }
        for x in missed_buys.iter().take(MISSED_SHOWN) {
            write!(s, "\n{}", missed_line(x, &names.of(&x.leader))).ok();
        }
    }
    let f = fills(c, cfg, day_start(today), t.saturating_add(1))?;
    if f.all > 0 {
        write!(
            s,
            "\n\n今天跟踪市场里的实时成交 {} 笔，跟单 {} 笔",
            f.all, f.followed
        )
        .ok();
        if !f.skipped.is_empty() {
            s.push_str("。没跟的原因：");
            for (reason, n) in f.skipped.iter().take(REASONS) {
                write!(s, "\n{n} 笔，{}", reason.trim_start_matches("没跟：")).ok();
            }
            let rest = f.skipped.iter().skip(REASONS).map(|(_, n)| n).sum::<i64>();
            if rest > 0 {
                write!(s, "\n{rest} 笔，其他原因").ok();
            }
        }
    }
    let e = events(c, day_start(today), t.saturating_add(1))?;
    if !e.controls.is_empty() {
        write!(s, "\n\n今天暂停和恢复 {} 次", e.controls.len()).ok();
        if e.controls.len() > EVENTS {
            write!(s, "，最近 {EVENTS} 次").ok();
        }
        s.push('：');
        let skip = e.controls.len().saturating_sub(EVENTS);
        for (at, what) in e.controls.iter().skip(skip) {
            write!(s, "\n{} {what}", clock(*at)).ok();
        }
    }
    if !e.frozen.is_empty() {
        let n = e.frozen.iter().map(|x| x.1).sum::<usize>();
        write!(s, "\n\n今天冻结市场 {n} 次：").ok();
        for (why, n, at, market) in &e.frozen {
            write!(s, "\n{why}：{n} 次，最近 {} 市场 {market}", clock(*at)).ok();
        }
    }
    let mut yesterday = Tally::default();
    of(today - 1).for_each(|x| yesterday.add(x));
    s.push_str("\n\n【昨天】");
    if yesterday.rounds == 0 {
        s.push_str("没有下单的场次");
    } else {
        s.push_str(&yesterday.line());
    }
    let mut total = Tally::default();
    all.iter().for_each(|x| total.add(x));
    if total.rounds > 0 {
        write!(s, "\n【全部】{}", total.line()).ok();
    }
    s.push_str("\n\n网页控制台的“复盘”页可以按天看每一期。");
    Ok(s)
}

/// Today in one line, for the full check and the daily report.
pub fn today(c: &Connection, t: i64) -> Result<String> {
    let day = beijing_day(t);
    let mut tally = Tally::default();
    rounds(c, None)?
        .iter()
        .filter(|x| x.day() == Some(day))
        .for_each(|x| tally.add(x));
    Ok(if tally.rounds == 0 {
        "今天还没有下单的场次".into()
    } else {
        format!("今天 {}", tally.line())
    })
}

/// The review of a market that just settled, or None when the bot did not trade it.
/// The name comes from the account's saved context: settling has no watchlist at hand.
pub fn settled(c: &Connection, cfg: &Config, market: &str) -> Result<Option<String>> {
    let Some(x) = rounds(c, Some(market))?.into_iter().next() else {
        return Ok(None);
    };
    let name = crate::monitor::display_name(c, &x.leader)?;
    let mut s = text(&x, &name);
    if let Some(line) = exits(c, cfg, &x)? {
        s.push('\n');
        s.push_str(&line);
    }
    Ok(Some(s))
}

/// Days the console lists.
const DAYS: usize = 120;

/// Rounded USDT float for chart coordinates only; displayed money always uses exact integer `money()`.
fn wei_f64(w: i128) -> f64 {
    ((w as f64 / 1e18) * 100.0).round() / 100.0
}

/// Cumulative PnL curve, max drawdown, and win/loss streaks across chronologically ordered rounds.
fn curve_and_stats(list: &[&Round]) -> Value {
    let mut cum: i128 = 0;
    let mut peak: i128 = 0;
    let mut max_dd: i128 = 0;
    let mut cur_win: usize = 0;
    let mut cur_loss: usize = 0;
    let mut max_win: usize = 0;
    let mut max_loss: usize = 0;
    let mut raw_points: Vec<Value> = vec![];
    for x in list {
        let Some(p) = x.pnl().filter(|_| !x.open) else {
            continue;
        };
        cum += p;
        if cum > peak {
            peak = cum;
        }
        let dd = peak - cum;
        if dd > max_dd {
            max_dd = dd;
        }
        match p.signum() {
            1 => {
                cur_win += 1;
                cur_loss = 0;
                max_win = max_win.max(cur_win);
            }
            -1 => {
                cur_loss += 1;
                cur_win = 0;
                max_loss = max_loss.max(cur_loss);
            }
            _ => {
                cur_win = 0;
                cur_loss = 0;
            }
        }
        let ts = x.end.or(x.first_ms).unwrap_or(0);
        raw_points.push(json!({
            "time_ms": ts,
            "market": x.market,
            "window": x.window(),
            "pnl": wei_f64(p),
            "pnl_text": money(p),
            "cum": wei_f64(cum),
            "cum_text": money(cum),
            "drawdown": wei_f64(dd),
        }));
    }
    let settled_rounds = raw_points.len();
    const MAX_POINTS: usize = 120;
    let points = if raw_points.len() > MAX_POINTS {
        let step = (raw_points.len() - 1) as f64 / (MAX_POINTS - 1) as f64;
        (0..MAX_POINTS)
            .map(|i| raw_points[((i as f64) * step).round() as usize].clone())
            .collect()
    } else {
        raw_points
    };
    let current_streak: i64 = if cur_win > 0 {
        cur_win as i64
    } else {
        -(cur_loss as i64)
    };
    json!({
        "settled_rounds": settled_rounds,
        "max_drawdown": short(Amount(max_dd.unsigned_abs())),
        "max_win_streak": max_win,
        "max_loss_streak": max_loss,
        "current_streak": current_streak,
        "points": points,
    })
}

/// Lightweight domain-specific stamp of tables/keys that affect review & performance metrics,
/// intentionally ignoring frequent `heartbeat`, `head`, `books`, and `delivery` writes so the
/// 4-second daemon heartbeat never busts console caches.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StatsStamp {
    intents_max_rowid: i64,
    intents_open: i64,
    intents_terminal: i64,
    decisions_max_rowid: i64,
    audit_max_id: i64,
    alerts_max_rowid: i64,
    winners_count: i64,
    locks_count: i64,
    metas_count: i64,
    kv_hash: u64,
}
impl StatsStamp {
    pub fn load(c: &Connection) -> Result<Self> {
        let one =
            |sql: &str| -> Result<i64> { Ok(c.prepare_cached(sql)?.query_row([], |r| r.get(0))?) };
        let intents_max_rowid = one("SELECT coalesce(max(rowid),0) FROM intents")?;
        let intents_open =
            one("SELECT count(*) FROM intents WHERE status IN ('UNKNOWN','PENDING')")?;
        let intents_terminal = one(
            "SELECT count(*) FROM intents WHERE status IN ('FILLED','PARTIAL_CANCELLED','CANCELLED','FAILED')",
        )?;
        let decisions_max_rowid = one("SELECT coalesce(max(rowid),0) FROM decisions")?;
        let audit_max_id = one("SELECT coalesce(max(id),0) FROM audit")?;
        let alerts_max_rowid = one("SELECT coalesce(max(rowid),0) FROM alerts")?;
        let winners_count = one("SELECT count(*) FROM kv WHERE key>'winner:' AND key<'winner;'")?;
        let locks_count =
            one("SELECT count(*) FROM kv WHERE key>'lock:' AND key<'lock;' AND value='true'")?;
        let metas_count =
            one("SELECT count(*) FROM kv WHERE key>'market_meta:' AND key<'market_meta;'")?;
        let mut h = DefaultHasher::new();
        let mut q = c.prepare_cached(
            "SELECT key,value FROM kv
             WHERE key IN ('pause','emergency','reorg','live','risk','follow_list','graph')
                OR (key>='last_bet_' AND key<'last_bet`')
             ORDER BY key",
        )?;
        for row in q.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))? {
            let (k, v) = row?;
            k.hash(&mut h);
            v.hash(&mut h);
        }
        Ok(Self {
            intents_max_rowid,
            intents_open,
            intents_terminal,
            decisions_max_rowid,
            audit_max_id,
            alerts_max_rowid,
            winners_count,
            locks_count,
            metas_count,
            kv_hash: h.finish(),
        })
    }
}

fn round_time(x: &Round) -> i64 {
    x.end.or(x.first_ms).unwrap_or(0)
}

fn leaderboard(c: &Connection, names: &Names, all: &[Round], t: i64) -> Result<Value> {
    let bets = crate::follow::last_bets(c)?;
    let build = |since: Option<i64>| {
        let rows = by_leader(
            all.iter()
                .filter(|x| since.is_none_or(|from| round_time(x) >= from)),
        );
        rows.into_iter()
            .map(|(a, tally)| {
                let mut v = tally.json();
                let last = bets.get(&a).and_then(crate::follow::LastBet::latest);
                v["leader"] = json!(a);
                v["name"] = json!(names.of(&a));
                v["last_bet_ms"] = json!(last.map(|(ms, _)| ms));
                v["last_bet_tracked"] = json!(last.and_then(|(_, tr)| tr));
                v
            })
            .collect::<Vec<_>>()
    };
    Ok(json!({
        "h24": build(Some(t.saturating_sub(86_400_000))),
        "d7": build(Some(t.saturating_sub(7 * 86_400_000))),
        "all": build(None),
    }))
}

/// Compact performance summary for the web console Overview tab (today & overall PnL, return %,
/// drawdown, equity curve, and multi-window wallet leaderboard).
pub fn overview_summary(c: &Connection, cfg: &Config, w: &Watchlist, t: i64) -> Result<Value> {
    let names = Names::new(&Graph::load(c, w)?);
    let all = rounds(c, None)?;
    let today = beijing_day(t);
    let (mut today_tally, mut overall_tally) = (Tally::default(), Tally::default());
    for x in &all {
        overall_tally.add(x);
        if x.day() == Some(today) {
            today_tally.add(x);
        }
    }
    let risk = crate::risk::Risk::load(c, cfg)?;
    let return_pct = if risk.capital > ZERO && overall_tally.settled > 0 {
        let pct = (overall_tally.pnl as f64 / risk.capital.0 as f64) * 100.0;
        Some((pct * 10.0).round() / 10.0)
    } else {
        None
    };
    let all_refs = all.iter().collect::<Vec<_>>();
    Ok(json!({
        "today": today_tally.json(),
        "overall": overall_tally.json(),
        "return_pct": return_pct,
        "stats": curve_and_stats(&all_refs),
        "rankings": leaderboard(c, &names, &all, t)?,
    }))
}

/// Telegram `/rank` page: wallet leaderboard over last 24h, 7d, and all time.
pub fn rank_page(c: &Connection, w: &Watchlist, t: i64) -> Result<String> {
    let names = Names::new(&Graph::load(c, w)?);
    let all = rounds(c, None)?;
    let mut s = String::from("钱包表现排行（按净盈亏排序）\n");
    if all.is_empty() {
        s.push_str("\n还没有下单的场次。");
        return Ok(s);
    }
    let windows = [
        ("近 24 小时", Some(t.saturating_sub(86_400_000)), 8usize),
        ("近 7 天", Some(t.saturating_sub(7 * 86_400_000)), 8usize),
        ("全部", None, 10usize),
    ];
    for (title, since, limit) in windows {
        let rows = by_leader(
            all.iter()
                .filter(|x| since.is_none_or(|from| round_time(x) >= from)),
        );
        writeln!(s, "\n【{title}】").ok();
        if rows.is_empty() {
            s.push_str("暂无下单场次\n");
            continue;
        }
        for (idx, (a, tally)) in rows.iter().take(limit).enumerate() {
            writeln!(s, "{}. {}：{}", idx + 1, names.of(a), tally.line()).ok();
        }
        if rows.len() > limit {
            writeln!(s, "…另有 {} 个钱包", rows.len() - limit).ok();
        }
    }
    s.push_str("\n发送 /wallet 用户名或地址 可查看单个钱包详情。");
    Ok(s.trim_end().to_owned())
}

/// Telegram `/wallet <query>` page: detailed stats, follow state, recent bet time, recent
/// rounds, and today's missed buys for a single matched wallet.
pub fn wallet_page(
    c: &Connection,
    cfg: &Config,
    w: &Watchlist,
    query: &str,
    t: i64,
) -> Result<String> {
    let q = query.trim();
    if q.is_empty() {
        return Ok(
            "用法：/wallet 用户名或地址前缀\n例如：/wallet andy8989 或 /wallet 0x94c250ca".into(),
        );
    }
    let ql = clean(q).to_ascii_lowercase();
    let g = Graph::load(c, w)?;
    let names = Names::new(&g);
    let followed = crate::follow::list(c, cfg, w)?;
    let all = rounds(c, None)?;
    // Keep full unclipped account names for matching so valid 21-32 char remarks match verbatim.
    let mut candidates = BTreeMap::<String, String>::new();
    for (a, acc) in &g.accounts {
        candidates.insert(a.clone(), clean(&acc.name));
    }
    for x in &all {
        candidates
            .entry(x.leader.clone())
            .or_insert_with(|| names.of(&x.leader));
    }
    let mut exact = vec![];
    let mut partial = vec![];
    for (a, full_name) in &candidates {
        let nl = full_name.to_ascii_lowercase();
        let disp = names.of(a).to_ascii_lowercase();
        if a == &ql || (!nl.is_empty() && nl == ql) || (!disp.is_empty() && disp == ql) {
            exact.push(a.clone());
        } else if a.starts_with(&ql) || a.contains(&ql) || nl.contains(&ql) || disp.contains(&ql) {
            partial.push(a.clone());
        }
    }
    let matches = if !exact.is_empty() { exact } else { partial };
    if matches.is_empty() {
        return Ok(format!(
            "没有找到匹配“{}”的钱包。发送 /list 查看完整跟单名单。",
            clip(q, 32)
        ));
    }
    if matches.len() > 1 {
        let mut s = format!(
            "匹配到 {} 个钱包，请输入更精确的用户名或地址：\n",
            matches.len()
        );
        for a in matches.iter().take(8) {
            writeln!(s, "{} {a}", names.of(a)).ok();
        }
        return Ok(s.trim_end().to_owned());
    }
    let addr = &matches[0];
    let display = names.of(addr);
    let live = db::flag(c, "live")?;
    let role = if followed.contains(addr) {
        if live { "实盘跟单" } else { "模拟跟单" }
    } else if g.accounts.contains_key(addr) {
        "仅观察"
    } else {
        "历史跟单对象"
    };
    let cash = g
        .balances
        .get(addr)
        .map_or_else(|| "未知".to_owned(), |n| format!("{} U", short(*n)));
    let bets = crate::follow::last_bets(c)?;
    let recent_bet = match bets.get(addr).and_then(crate::follow::LastBet::latest) {
        Some((ms, tracked)) => {
            let full = bjt(ms);
            let stamp = if beijing_day(ms) == beijing_day(t) {
                full.get(11..16)
            } else {
                full.get(5..16)
            }
            .unwrap_or(&full);
            if tracked == Some(false) {
                format!("{stamp}（其他市场）")
            } else {
                stamp.to_owned()
            }
        }
        None => "暂无".to_owned(),
    };
    let mine = all.iter().filter(|x| &x.leader == addr).collect::<Vec<_>>();
    let tally_since = |since: Option<i64>| {
        let mut tly = Tally::default();
        for x in &mine {
            if since.is_none_or(|from| round_time(x) >= from) {
                tly.add(x);
            }
        }
        tly
    };
    let t24 = tally_since(Some(t.saturating_sub(86_400_000)));
    let t7 = tally_since(Some(t.saturating_sub(7 * 86_400_000)));
    let tall = tally_since(None);
    let mut s = format!(
        "钱包详情：{display}\n{addr}\n状态：{role} · 最近确认现金 {cash} · 最近投注 {recent_bet}\n"
    );
    writeln!(
        s,
        "\n【战绩】\n近 24 小时：{}\n近 7 天：{}\n全部：{}",
        if t24.rounds == 0 {
            "暂无".to_owned()
        } else {
            t24.line()
        },
        if t7.rounds == 0 {
            "暂无".to_owned()
        } else {
            t7.line()
        },
        if tall.rounds == 0 {
            "暂无".to_owned()
        } else {
            format!("{}，共花 {} U", tall.line(), short(tall.cost))
        }
    )
    .ok();
    if !mine.is_empty() {
        s.push_str("\n【最近场次（新的在上）】");
        for x in mine.iter().rev().take(5) {
            write!(s, "\n\n{}", text(x, &display)).ok();
        }
    }
    let today = beijing_day(t);
    let missed_mine = missed(c, cfg, today, day_start(today), t.saturating_add(1))?
        .into_iter()
        .filter(|m| &m.leader == addr)
        .collect::<Vec<_>>();
    if !missed_mine.is_empty() {
        s.push_str("\n\n【今天未买上】");
        for m in missed_mine.iter().take(3) {
            write!(s, "\n{}", missed_line(m, &display)).ok();
        }
    }
    Ok(s.trim_end().to_owned())
}

/// Distinct Beijing days in the last `DAYS` that have at least one missed buy (unfilled
/// `CANCELLED`/`FAILED` BUY order or actionable skipped realtime BUY decision).
fn missed_days(c: &Connection, today: i64, metas: &MarketMetas) -> Result<Vec<i64>> {
    let mut out = vec![];
    let oldest = day_start(today.saturating_sub(DAYS as i64)).max(0);
    let mut q = c.prepare_cached(
        "SELECT DISTINCT ((observed_ms + 28800000) / 86400000)
         FROM decisions
         WHERE observed_ms >= ? AND history = 0 AND side = 'BUY' AND intent IS NULL
           AND reason NOT IN ('未首次跨线','被动买入','仅观察','等待同向确认','历史补账','重复','空批次')",
    )?;
    for row in q.query_map([oldest], |r| r.get::<_, i64>(0))? {
        out.push(row?);
    }
    let mut q = c.prepare_cached(
        "SELECT i.market, i.data, d.decided_ms, d.observed_ms
         FROM intents i LEFT JOIN decisions d ON d.id = i.source
         WHERE i.status IN ('CANCELLED','FAILED')",
    )?;
    let mut rows = q.query([])?;
    while let Some(r) = rows.next()? {
        let market: String = r.get(0)?;
        let Ok(i) = serde_json::from_str::<Intent>(r.get_ref(1)?.as_str()?) else {
            continue;
        };
        if i.side != Side::Buy || i.filled.qty > ZERO {
            continue;
        }
        let at = r.get::<_, Option<i64>>(2)?.or(r.get(3)?);
        let end = metas.get(&market).and_then(|(_, e)| *e);
        if let Some(d) = end.or(at).map(beijing_day) {
            out.push(d);
        }
    }
    Ok(out)
}

/// The console's 复盘 page for a Beijing day, today by default: its rounds and totals, each
/// followed account's share that day and overall, missed buy attempts, equity curve, rankings,
/// and why the other fills were not followed.
pub fn view(
    c: &Connection,
    cfg: &Config,
    w: &Watchlist,
    day: Option<i64>,
    t: i64,
) -> Result<Value> {
    let names = Names::new(&Graph::load(c, w)?);
    let all = rounds(c, None)?;
    let metas = load_metas(c)?;
    let today = beijing_day(t);
    let day = day.unwrap_or(today);
    // Newest first. Include days with rounds OR missed buys so a day with only missed buys
    // remains selectable in the console date picker.
    let mut days = all.iter().filter_map(Round::day).collect::<Vec<_>>();
    days.extend(missed_days(c, today, &metas)?);
    days.extend([today, day]);
    days.sort_unstable();
    days.dedup();
    days.reverse();
    days.truncate(DAYS);
    if !days.contains(&day) {
        days.push(day);
    }
    let of = |day: i64| all.iter().filter(move |x| x.day() == Some(day));
    let (mut tally, mut total) = (Tally::default(), Tally::default());
    of(day).for_each(|x| tally.add(x));
    all.iter().for_each(|x| total.add(x));
    let mut delays = of(day).filter_map(|x| x.delay_ms).collect::<Vec<_>>();
    delays.sort_unstable();
    let people = |rows: Vec<(String, Tally)>| {
        rows.into_iter()
            .map(|(a, x)| {
                let mut v = x.json();
                v["leader"] = json!(a);
                v["name"] = json!(names.of(&a));
                v
            })
            .collect::<Vec<_>>()
    };
    let f = fills(c, cfg, day_start(day), day_start(day + 1))?;
    let mut list = vec![];
    for x in of(day) {
        let mut v = x.json(&names);
        v["exits"] = json!(exits(c, cfg, x)?);
        list.push(v);
    }
    list.reverse();
    let missed_buys = missed(
        c,
        cfg,
        day,
        day_start(day),
        day_start(day + 1).min(t.saturating_add(1)),
    )?;
    let missed_total = missed_buys.len();
    let missed_rows = missed_buys
        .into_iter()
        .take(MISSED_CONSOLE)
        .map(|x| {
            let name = names.of(&x.leader);
            json!({
                "time_ms": x.time_ms,
                "market": x.market,
                "window": x.window,
                "leader": x.leader,
                "name": name,
                "dir": x.dir,
                "kind": x.kind,
                "reason": x.reason,
                "count": x.count,
                "leader_price": x.leader_price,
                "limit": x.limit,
            })
        })
        .collect::<Vec<_>>();
    let e = events(
        c,
        day_start(day),
        day_start(day + 1).min(t.saturating_add(1)),
    )?;
    let skip = e.controls.len().saturating_sub(CONTROLS_SHOWN);
    let day_refs = of(day).collect::<Vec<_>>();
    let all_refs = all.iter().collect::<Vec<_>>();
    Ok(json!({
        "live": db::flag(c, "live")?,
        "day": date(day), "today": date(today),
        "days": days.iter().map(|d| date(*d)).collect::<Vec<_>>(),
        "summary": tally.json(),
        "delay_ms": delays.get(delays.len() / 2),
        "rounds": list,
        "missed": missed_rows,
        "missed_total": missed_total,
        "leaders": people(by_leader(of(day))),
        "overall": total.json(),
        "overall_leaders": people(by_leader(all.iter())),
        "stats": curve_and_stats(&all_refs),
        "day_stats": curve_and_stats(&day_refs),
        "rankings": leaderboard(c, &names, &all, t)?,
        "fills": f.all, "followed": f.followed,
        "reasons": f.skipped.into_iter().map(|(r, n)| json!({"reason": r, "count": n})).collect::<Vec<_>>(),
        // What holds opening back now, whichever day is shown.
        "now": now_lines(c, t)?,
        "controls": e.controls.iter().skip(skip).map(|(at, what)| json!({"time_ms": at, "text": what})).collect::<Vec<_>>(),
        "controls_total": e.controls.len(),
        "frozen": e.frozen.iter().map(|(why, n, at, market)| json!({"reason": why, "count": n, "last_ms": at, "market": market})).collect::<Vec<_>>(),
    }))
}

#[cfg(test)]
mod tests;
