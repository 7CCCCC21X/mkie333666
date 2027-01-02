//! 复盘: each round the bot traded, and each Beijing day of rounds, worked out from the ledger:
//! the orders, the settlement and the decisions behind them. Nothing new is stored, so the
//! rounds traded before this version are reviewed too.
//!
//! What a round made is what the strategy's cash gained from it: the proceeds of its sells
//! net of fees, plus one USDT a share of the winner still held at the end, less what its buys
//! cost. A buy pays its fee in shares, so the shares held are net of it, as the portfolio
//! books them, and a rest under the smallest order is written off, as the portfolio does.
use crate::{
    check::{
        Names, clock, explain, gist, pause_reason, price, recover_command, resume_command, short,
    },
    config::{Config, Watchlist},
    db,
    monitor::Graph,
    orders::{Intent, TOTAL_LOSS_SPENT},
    protocol::{Direction, MIN_SHARES, Side},
    units::{Amount, ONE, ZERO, beijing_day, bjt, clean, clip},
};
use anyhow::Result;
use rusqlite::{Connection, params};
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
    /// What the followed account paid a share in the buys that our filled orders of the first
    /// direction followed, weighted by the shares each of ours got. That of the first order
    /// while none has filled.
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
    /// Shares the venue kept as the fee on LEGACY buys. `bought` includes them.
    pub fee: Amount,
    /// USDT paid as the fee on PREDICT v2 buys. `cost` already includes it.
    pub fee_cash: Amount,
    /// Verifiable legacy taker fee-rebate shares credited on-chain for this round.
    pub rebate: Amount,
    /// The first entry was made for a buy that no block held yet: `Engine::ingest_ahead`.
    /// Such an entry has no time from block to order.
    pub ahead: bool,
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
            "rebate": short(self.rebate),
            "pnl": self.pnl().filter(|_| !self.open).map(money),
            "price": self.price.map(price), "leader_price": price(self.leader_price),
            "delay_ms": self.delay_ms, "ahead": self.ahead, "open": self.open,
            "state": self.state(),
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
    /// Net shares bought per direction (after legacy buy fee, before rebates/sells).
    bought_net: [Amount; 2],
    /// Shares sold per direction.
    sold_dir: [Amount; 2],
    /// Cost and gross shares of the first direction's buys.
    entry: (Amount, Amount),
    /// What the same shares cost the trader, and how many of them have a price of theirs.
    theirs: (Amount, Amount),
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

/// Loads all saved verifiable legacy taker fee rebates in one prefix scan.
fn load_rebates(c: &Connection) -> Result<HashMap<String, crate::orders::FeeRebateSummary>> {
    let mut out = HashMap::new();
    let mut q = c.prepare_cached(
        "SELECT substr(key,8),value FROM kv WHERE key>'rebate:' AND key<'rebate;'",
    )?;
    for row in q.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))? {
        let (id, raw) = row?;
        if let Ok(summary) = serde_json::from_str::<crate::orders::FeeRebateSummary>(&raw) {
            out.insert(id, summary);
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
    let mut at: HashMap<(String, String), usize> = HashMap::new();
    while let Some(r) = rows.next()? {
        let status: String = r.get(0)?;
        let Ok(i) = serde_json::from_str::<Intent>(r.get_ref(1)?.as_str()?) else {
            continue;
        };
        // It got less than can be held, for less than a cent. That is no round won or lost.
        if i.written_off.is_some() {
            continue;
        }
        let open = matches!(status.as_str(), "PENDING" | "UNKNOWN");
        let f = &i.filled;
        let round_key = (i.market.clone(), i.leader.clone());
        let n = match at.get(&round_key) {
            Some(n) => *n,
            // A round begins with an entry that filled or still waits for its result.
            None if i.side == Side::Buy && (open || f.qty > ZERO) => {
                let decided: Option<i64> = r.get(2)?;
                // No block held the buy when it was ordered for. Its times begin with the
                // push.
                let ahead = i.source.starts_with(crate::engine::AHEAD_ID);
                let block = r.get::<_, Option<i64>>(5)?.filter(|_| !ahead);
                let delay_ms = delay(c, live, &i, decided, r.get(3)?, r.get(4)?, block)?;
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
                        fee_cash: ZERO,
                        rebate: ZERO,
                        ahead,
                    },
                    bought_net: [ZERO; 2],
                    sold_dir: [ZERO; 2],
                    entry: (ZERO, ZERO),
                    theirs: (ZERO, ZERO),
                });
                at.insert(round_key, found.len() - 1);
                found.len() - 1
            }
            None => continue,
        };
        let s = &mut found[n];
        s.x.open |= open;
        if f.qty == ZERO {
            continue;
        }
        let d_idx = side(i.dir);
        match i.side {
            Side::Buy => {
                s.x.buys += 1;
                if i.fee_in_cash {
                    // PREDICT v2 charges buyer fees in USDT on top of quote cash; full shares are credited.
                    s.x.cost = s.x.cost.plus(f.cash)?.plus(f.fee_asset)?;
                    s.x.fee_cash = s.x.fee_cash.plus(f.fee_asset)?;
                    s.bought_net[d_idx] = s.bought_net[d_idx].plus(f.qty)?;
                } else {
                    s.x.cost = s.x.cost.plus(f.cash)?;
                    s.x.fee = s.x.fee.plus(f.fee_asset)?;
                    s.bought_net[d_idx] =
                        s.bought_net[d_idx].plus(f.qty.saturating_sub(f.fee_asset))?;
                }
                s.x.bought = s.x.bought.plus(f.qty)?;
                if i.dir == s.x.dir {
                    s.entry = (s.entry.0.plus(f.cash)?, s.entry.1.plus(f.qty)?);
                    // Every order followed a buy at a price of its own. Ours is an average
                    // over all of them, and so theirs has to be one over the same shares.
                    if i.vwap > ZERO {
                        let cash = f.qty.ratio(i.vwap, ONE)?;
                        s.theirs = (s.theirs.0.plus(cash)?, s.theirs.1.plus(f.qty)?);
                    }
                } else {
                    s.x.reversed = true;
                }
            }
            Side::Sell => {
                s.x.sells += 1;
                s.x.sold = s.x.sold.plus(f.qty)?;
                s.x.proceeds = s.x.proceeds.plus(f.cash.saturating_sub(f.fee_asset))?;
                s.sold_dir[d_idx] = s.sold_dir[d_idx].plus(f.qty)?;
            }
        }
    }
    let mut market_round_counts: HashMap<String, usize> = HashMap::new();
    for s in &found {
        *market_round_counts.entry(s.x.market.clone()).or_insert(0) += 1;
    }
    let (winners, metas, rebates) = if market.is_none() && found.len() > 1 {
        (
            Some(load_winners(c)?),
            Some(load_metas(c)?),
            Some(load_rebates(c)?),
        )
    } else {
        (None, None, None)
    };
    let mut out = Vec::with_capacity(found.len());
    for Scan {
        mut x,
        bought_net,
        sold_dir,
        entry,
        theirs,
    } in found
    {
        let indep_rebate_key = format!("{}#{}", x.market, x.leader);
        let single_in_market = market_round_counts.get(&x.market).copied().unwrap_or(0) == 1;
        let rebate = match &rebates {
            Some(map) => {
                if let Some(rb) = map.get(&indep_rebate_key) {
                    Some(rb.clone())
                } else if let Some(rb) = map.get(&x.market) {
                    let owner_matches = single_in_market
                        || db::get::<crate::orders::Position>(
                            c,
                            &format!("closed_pos:{}", x.market),
                        )?
                        .is_some_and(|p| p.leader == x.leader)
                        || db::get::<crate::orders::Portfolio>(c, "portfolio")?
                            .and_then(|pf| pf.positions.get(&x.market).cloned())
                            .is_some_and(|p| p.leader == x.leader);
                    owner_matches.then(|| rb.clone())
                } else {
                    None
                }
            }
            None => match db::get::<crate::orders::FeeRebateSummary>(
                c,
                &format!("rebate:{indep_rebate_key}"),
            )? {
                Some(rb) => Some(rb),
                None => match db::get::<crate::orders::FeeRebateSummary>(
                    c,
                    &format!("rebate:{}", x.market),
                )? {
                    Some(rb) => {
                        let owner_matches = single_in_market
                            || db::get::<crate::orders::Position>(
                                c,
                                &format!("closed_pos:{}", x.market),
                            )?
                            .is_some_and(|p| p.leader == x.leader)
                            || db::get::<crate::orders::Portfolio>(c, "portfolio")?
                                .and_then(|pf| pf.positions.get(&x.market).cloned())
                                .is_some_and(|p| p.leader == x.leader);
                        owner_matches.then_some(rb)
                    }
                    None => None,
                },
            },
        };
        let mut held = bought_net;
        if let Some(rb) = rebate {
            if rb.up > ZERO {
                held[0] = held[0].plus(rb.up)?;
            }
            if rb.down > ZERO {
                held[1] = held[1].plus(rb.down)?;
            }
            x.rebate = rb.total;
        }
        held[0] = held[0].saturating_sub(sold_dir[0]);
        held[1] = held[1].saturating_sub(sold_dir[1]);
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
        if theirs.1 > ZERO {
            x.leader_price = theirs.0.ratio(ONE, theirs.1)?;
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
    let sending = i.exec_timing.as_ref().and_then(|t| t.sending);
    let done = if let Some(at) = sending {
        let Some(answered) = at.answered_ms else {
            return Ok(None);
        };
        answered as f64
    } else if live {
        // Noted by an older version, which only knew its marker and how long it took on.
        if !crate::orders::Fate::of(i).sent() {
            return Ok(None);
        }
        let Some(marked) = db::get::<i64>(c, &format!("transmit:{}", i.hash))? else {
            return Ok(None);
        };
        marked as f64 + submit_us as f64 / 1000.0
    } else {
        decided as f64 + (decision_us + submit_us) as f64 / 1000.0
    };
    Ok(Some((done - block as f64).round() as i64))
}

/// The middle one of the times from block to order: of the rounds that followed accounts on
/// Predict, and of those that followed accounts on Polymarket.
fn delays<'a>(rounds: impl Iterator<Item = &'a Round>) -> [Option<i64>; 2] {
    let mut all = [vec![], vec![]];
    for x in rounds {
        all[usize::from(crate::poly::is(&x.leader))].extend(x.delay_ms);
    }
    all.map(|mut v| {
        v.sort_unstable();
        v.get(v.len() / 2).copied()
    })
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
        // Round both prices half-up to the venue's 3-decimal tick and derive the shown gap
        // from those rounded ticks so displayed prices and gap always reconcile cleanly.
        let ours_m = crate::units::round_milli(ours);
        let leader_m = crate::units::round_milli(x.leader_price);
        let gap = match ours_m.cmp(&leader_m) {
            Ordering::Greater => format!("，贵 {}", crate::units::format_milli(ours_m - leader_m)),
            Ordering::Less => format!("，便宜 {}", crate::units::format_milli(leader_m - ours_m)),
            Ordering::Equal => String::new(),
        };
        write!(
            s,
            "，对方均价 {}，我们 {}{gap}",
            crate::units::format_milli(leader_m),
            crate::units::format_milli(ours_m)
        )
        .ok();
    }
    if x.ahead {
        s.push_str("，上链前下单");
    }
    if let Some(ms) = x.delay_ms {
        write!(s, "，出块到下单 {ms} 毫秒").ok();
    }
    write!(s, "\n买入 {} 份，花 {} U", short(x.bought), short(x.cost)).ok();
    // LEGACY keeps buy fees in shares; PREDICT v2 charges buy fees in USDT.
    if let Some(fee) = Some(short(x.fee)).filter(|f| f != "0") {
        if let Some(reb) = Some(short(x.rebate)).filter(|r| r != "0") {
            write!(s, "，手续费 {fee} 份（返还 {reb} 份）").ok();
        } else {
            write!(s, "，手续费 {fee} 份").ok();
        }
    } else if let Some(reb) = Some(short(x.rebate)).filter(|r| r != "0") {
        write!(s, "，返还手续费 {reb} 份").ok();
    }
    if let Some(fee_u) = Some(short(x.fee_cash)).filter(|f| f != "0") {
        write!(s, "，手续费 {fee_u} U").ok();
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

/// What a set of rounds made (my copied results).
#[derive(Default)]
pub struct Tally {
    pub rounds: usize,
    pub settled: usize,
    pub wins: usize,
    pub losses: usize,
    pub pnl: i128,
    pub cost: Amount,
    pub settled_cost: Amount,
    pub win_sum: i128,
    pub loss_sum: i128,
}
impl Tally {
    pub(crate) fn add(&mut self, x: &Round) {
        self.rounds += 1;
        self.cost = self.cost.plus(x.cost).unwrap_or(self.cost);
        if let Some(n) = x.pnl().filter(|_| !x.open) {
            self.settled += 1;
            self.settled_cost = self.settled_cost.plus(x.cost).unwrap_or(self.settled_cost);
            self.pnl += n;
            match n.signum() {
                1 => {
                    self.wins += 1;
                    self.win_sum += n;
                }
                -1 => {
                    self.losses += 1;
                    self.loss_sum += -n;
                }
                _ => {}
            }
        }
    }
    /// Wins among the rounds that won or lost, in whole percent.
    pub fn rate(&self) -> Option<usize> {
        let decided = self.wins + self.losses;
        (decided > 0).then(|| (self.wins * 100 + decided / 2) / decided)
    }
    /// Net PnL divided by settled bought cost, in percent to one decimal place.
    pub fn roi(&self) -> Option<f64> {
        if self.settled > 0 && self.settled_cost > ZERO {
            let pct = (self.pnl as f64 / self.settled_cost.0 as f64) * 100.0;
            Some((pct * 10.0).round() / 10.0)
        } else {
            None
        }
    }
    pub fn avg_win(&self) -> Option<Amount> {
        (self.wins > 0).then(|| Amount((self.win_sum / self.wins as i128).unsigned_abs()))
    }
    pub fn avg_loss(&self) -> Option<Amount> {
        (self.losses > 0).then(|| Amount((self.loss_sum / self.losses as i128).unsigned_abs()))
    }
    pub fn payoff_ratio(&self) -> Option<f64> {
        match (self.avg_win(), self.avg_loss()) {
            (Some(w), Some(l)) if l > ZERO => {
                Some(((w.0 as f64 / l.0 as f64) * 100.0).round() / 100.0)
            }
            _ => None,
        }
    }
    pub fn line(&self) -> String {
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
    pub fn json(&self) -> Value {
        json!({
            "rounds": self.rounds, "settled": self.settled, "waiting": self.rounds - self.settled,
            "wins": self.wins, "losses": self.losses, "flat": self.settled - self.wins - self.losses,
            "win_rate": self.rate(), "pnl": money(self.pnl), "pnl_num": wei_f64(self.pnl),
            "cost": short(self.cost), "roi": self.roi(),
            "avg_win": self.avg_win().map(short), "avg_loss": self.avg_loss().map(short),
            "payoff_ratio": self.payoff_ratio(),
        })
    }
}

/// My own copied trading performance (PnL, win rate, ROI, payoff ratio) when following one wallet.
#[derive(Default)]
pub struct WalletPerf {
    pub all: Tally,
    pub today: Tally,
    pub h24: Tally,
    pub d7: Tally,
}
impl WalletPerf {
    pub fn compact_line(&self) -> String {
        let mut s = self.all.line();
        let mut extra = vec![];
        if let Some(roi) = self.all.roi() {
            let sign = if roi > 0.0 { "+" } else { "" };
            extra.push(format!("ROI {sign}{roi:.1}%"));
        }
        if self.today.settled > 0 && self.today.rounds < self.all.rounds {
            extra.push(format!("今日 {} U", money(self.today.pnl)));
        }
        if !extra.is_empty() {
            write!(s, "（{}）", extra.join("，")).ok();
        }
        s
    }
    pub fn short_line(&self) -> String {
        if self.all.settled == 0 {
            format!("{} 期未结算", self.all.rounds)
        } else {
            let mut s = format!("{} 期", self.all.rounds);
            if let Some(rate) = self.all.rate() {
                write!(s, " 胜率 {rate}%").ok();
            }
            write!(s, " 盈亏 {} U", money(self.all.pnl)).ok();
            s
        }
    }
    pub fn json(&self) -> Value {
        json!({
            "rounds": self.all.rounds,
            "settled": self.all.settled,
            "waiting": self.all.rounds - self.all.settled,
            "wins": self.all.wins,
            "losses": self.all.losses,
            "flat": self.all.settled - self.all.wins - self.all.losses,
            "win_rate": self.all.rate(),
            "pnl": money(self.all.pnl),
            "pnl_num": wei_f64(self.all.pnl),
            "cost": short(self.all.cost),
            "roi": self.all.roi(),
            "avg_win": self.all.avg_win().map(short),
            "avg_loss": self.all.avg_loss().map(short),
            "payoff_ratio": self.all.payoff_ratio(),
            "today_rounds": self.today.rounds,
            "today_settled": self.today.settled,
            "today_wins": self.today.wins,
            "today_losses": self.today.losses,
            "today_win_rate": self.today.rate(),
            "today_pnl": money(self.today.pnl),
            "h24": self.h24.json(),
            "d7": self.d7.json(),
        })
    }
}

/// Computes my copied-trading performance per followed wallet across all time, today, 24h, and 7d.
pub fn wallet_perf_map(c: &Connection, t: i64) -> Result<BTreeMap<String, WalletPerf>> {
    let all = rounds(c, None)?;
    let today = beijing_day(t);
    let from_24h = t.saturating_sub(86_400_000);
    let from_7d = t.saturating_sub(7 * 86_400_000);
    let mut map = BTreeMap::<String, WalletPerf>::new();
    for x in &all {
        let entry = map.entry(x.leader.clone()).or_default();
        entry.all.add(x);
        if x.day() == Some(today) {
            entry.today.add(x);
        }
        let rt = round_time(x);
        if rt >= from_24h {
            entry.h24.add(x);
        }
        if rt >= from_7d {
            entry.d7.add(x);
        }
    }
    Ok(map)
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
/// Parses a Telegram date argument: empty/"今天", "昨天", "前天", "YYYY-MM-DD", or "MM-DD".
pub(crate) fn parse_day_arg(arg: &str, today: i64) -> Option<i64> {
    let q = arg.trim();
    if q.is_empty() || q == "今天" || q.eq_ignore_ascii_case("today") {
        return Some(today);
    }
    if q == "昨天" || q.eq_ignore_ascii_case("yesterday") {
        return Some(today - 1);
    }
    if q == "前天" {
        return Some(today - 2);
    }
    if let Some(day) = parse_day(q) {
        return Some(day);
    }
    if q.len() == 5 && q.as_bytes().get(2) == Some(&b'-') {
        let cur = date(today);
        let year: i32 = cur.get(..4)?.parse().ok()?;
        let candidate = parse_day(&format!("{year:04}-{q}"))?;
        if candidate <= today {
            return Some(candidate);
        }
        return parse_day(&format!("{:04}-{q}", year - 1));
    }
    None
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
const MISSED_SHOWN: usize = 10;
/// Missed buy/sell attempts a dedicated `/missed` diagnostic report lists, newest first.
const MISSED_PAGE_SHOWN: usize = 20;
/// Missed buy attempts the console lists per day, newest first.
const MISSED_CONSOLE: usize = 100;
/// Skip reasons it lists, the commonest first. The rest are added up in one line.
const REASONS: usize = 8;
/// Pauses, stops and resumptions it lists, the newest.
const EVENTS: usize = 8;
/// The console lists more of them.
const CONTROLS_SHOWN: usize = 100;

/// A missed followable buy or sell attempt: either an order that ended unfilled
/// (cancelled/failed) or one or more realtime signals blocked before order creation, grouped
/// per (market, leader, direction, kind, reason).
struct Missed {
    time_ms: i64,
    market: String,
    window: String,
    leader: String,
    dir: String,
    kind: &'static str,
    reason: String,
    detail: Option<String>,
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
        "未首次跨线"
            | "本波已触发过"
            | "被动买入"
            | "仅观察"
            | "等待同向确认"
            | "历史补账"
            | "重复"
            | "空批次"
            | "小额暂存待合并"
            | "已达目标净持仓比例"
            // The buy was bought with before its block. What that order got is told
            // with the order.
            | crate::engine::AHEAD_BOUGHT
    )
}
fn is_routine_sell_skip(reason: &str) -> bool {
    matches!(
        reason,
        "无对应策略仓位"
            | "该钱包已关闭跟卖"
            | "仅观察"
            | "重复"
            | "空批次"
            | "历史补账"
            | "微额卖出累计"
            | "等待合并"
            | "已并入后一笔跟卖"
            | "目标已买回"
    )
}
/// Maps market id -> latest freeze reason recorded in `alerts` during `[from, to)`.
fn market_freeze_reasons(c: &Connection, from: i64, to: i64) -> Result<HashMap<String, String>> {
    let mut out = HashMap::new();
    let mut q = c.prepare_cached(
        "SELECT body FROM alerts WHERE kind='市场已冻结' AND created_ms>=? AND created_ms<? ORDER BY created_ms ASC",
    )?;
    for body in q.query_map([from, to], |r| r.get::<_, String>(0))? {
        let body = body?;
        let mut lines = body.lines().skip(1);
        let market = lines
            .next()
            .and_then(|l| l.strip_prefix("市场 "))
            .unwrap_or_default()
            .trim();
        let why = lines.next().unwrap_or_default().trim();
        if !market.is_empty() && !why.is_empty() {
            out.insert(market.to_owned(), why.to_owned());
        }
    }
    Ok(out)
}
fn describe_skip(
    raw: &str,
    market: &str,
    cfg: &Config,
    freezes: &HashMap<String, String>,
) -> String {
    if raw == "冻结"
        && let Some(why) = freezes.get(market)
    {
        return format!("市场已冻结：{why}");
    }
    explain(raw, cfg).trim_start_matches("没跟：").to_owned()
}
/// Concise per-wallet skip reason for one-line wallet diagnostic summaries.
pub(crate) fn short_skip_reason(raw: &str, cfg: &Config) -> String {
    match raw {
        "被动买入" => "挂单被吃（只跟主动买）".into(),
        "未首次跨线" => format!("3 秒内主动买不到 {} U", short(cfg.trigger)),
        "本波已触发过" => "本波已触发过".into(),
        "仅观察" => "仅观察（未加入跟单）".into(),
        "等待同向确认" => format!("等 {} 个钱包同向确认", cfg.confirmations),
        "深度、限价或起订量" => "盘口深度不够或超限价".into(),
        "冻结" => "市场冻结或有未完成订单".into(),
        "已暂停开仓" => "已暂停开仓".into(),
        "资金或风控限额" => "资金或风控额度不够".into(),
        "钱包余额不足" => "钱包余额不足".into(),
        "策略现金不足" => "策略现金不足".into(),
        "单笔金额超限" => "单笔金额超限".into(),
        "单场累计已满" => "单场累计已满".into(),
        "同时持仓已满" => "同时持仓已满".into(),
        "当日亏损额度不足" => "当日亏损额度不足".into(),
        TOTAL_LOSS_SPENT => TOTAL_LOSS_SPENT.into(),
        "下单金额为 0" => "下单金额为 0".into(),
        "钱包连亏冷却中" => "连亏冷却中".into(),
        "单钱包日亏损已满" => "单钱包日亏损已满".into(),
        "单钱包单场累计已满" => "单钱包单场累计已满".into(),
        "该钱包已关闭跟卖" => "该钱包已关闭跟卖".into(),
        "目标双边持仓" => "目标同时持有涨和跌".into(),
        "等待期间目标已减仓" => "等待回落期间目标已卖出".into(),
        "集群去重或反手次数已满" => "本场已有仓或反手已满".into(),
        "小额暂存待合并" => "小额暂存（不到起订额，等合并）".into(),
        crate::engine::AHEAD_BOUGHT => "上链前已下过单".into(),
        "临近收盘" => format!("离收盘不到 {} 秒", cfg.cutoff / 1000),
        "买入信号过期" => "买入信号过期".into(),
        crate::engine::POLY_LATE => crate::engine::POLY_LATE.into(),
        crate::engine::POLY_EARLY => crate::engine::POLY_EARLY.into(),
        other => explain(other, cfg).trim_start_matches("没跟：").to_owned(),
    }
}
/// Collects missed buy attempts for a Beijing day: unfilled CANCELLED/FAILED BUY orders and
/// actionable skipped realtime BUY signals, grouped to prevent spam and sorted newest first.
fn missed(c: &Connection, cfg: &Config, day: i64, from: i64, to: i64) -> Result<Vec<Missed>> {
    let metas = load_metas(c)?;
    let freezes = market_freeze_reasons(c, from, to)?;
    missed_side(c, cfg, day, from, to, Side::Buy, &metas, &freezes)
}
fn missed_sells(
    c: &Connection,
    cfg: &Config,
    day: i64,
    from: i64,
    to: i64,
    metas: &MarketMetas,
    freezes: &HashMap<String, String>,
) -> Result<Vec<Missed>> {
    missed_side(c, cfg, day, from, to, Side::Sell, metas, freezes)
}
#[allow(clippy::too_many_arguments)]
fn missed_side(
    c: &Connection,
    cfg: &Config,
    day: i64,
    from: i64,
    to: i64,
    want: Side,
    metas: &MarketMetas,
    freezes: &HashMap<String, String>,
) -> Result<Vec<Missed>> {
    type Key = (String, String, String, &'static str, String);
    let mut grouped: HashMap<Key, Missed> = HashMap::new();
    // 1. Intents that were reserved/sent but ended cancelled or failed with zero fill.
    // A sale whose order never went out is tried again: its decision then has another
    // order, or a reason of its own, which part 2 lists.
    let mut q = c.prepare_cached(
        "SELECT i.status,i.data,d.decided_ms,d.observed_ms,d.id IS NOT NULL AND d.intent IS NOT i.hash
         FROM intents i LEFT JOIN decisions d ON d.id=i.source
         WHERE i.status IN ('CANCELLED','FAILED') ORDER BY i.rowid",
    )?;
    let mut rows = q.query([])?;
    while let Some(r) = rows.next()? {
        let status: String = r.get(0)?;
        let Ok(i) = serde_json::from_str::<Intent>(r.get_ref(1)?.as_str()?) else {
            continue;
        };
        let went_on = want == Side::Sell && r.get::<_, bool>(4)?;
        if i.side != want || i.filled.qty > ZERO || went_on {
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
        let status_enum = match status.as_str() {
            "FAILED" => crate::orders::Status::Failed,
            "PARTIAL_CANCELLED" => crate::orders::Status::PartialCancelled,
            _ => crate::orders::Status::Cancelled,
        };
        let reason = if i.terminal_reason.is_some() {
            crate::orders::terminal_reason_cn(
                i.terminal_reason.as_deref(),
                status_enum,
                want == Side::Buy,
            )
        } else {
            match (want, status.as_str()) {
                (Side::Buy, "FAILED") => "已下单但失败，未成交".to_owned(),
                (Side::Buy, _) => "已下单但未成交，已作废".to_owned(),
                (Side::Sell, "FAILED") => "卖单提交失败，未成交".to_owned(),
                (Side::Sell, _) => "卖单未成交，已作废".to_owned(),
            }
        };
        let mut meta_parts = Vec::new();
        if let Some(ref sb) = i.submit_book {
            let side_lbl = if want == Side::Buy {
                "卖一"
            } else {
                "买一"
            };
            meta_parts.push(format!(
                "提交前{side_lbl} {}，深度 {} U",
                price(sb.best_price),
                short(sb.depth_cash)
            ));
        }
        if let Some(ref et) = i.exec_timing {
            let mut tp = Vec::new();
            if let Some(ms) = et.submit_ms {
                tp.push(format!("下单 {ms}ms"));
            }
            if let Some(ms) = et.venue_terminal_ms {
                tp.push(format!("终态 {ms}ms"));
            }
            if let Some(ms) = et.confirm_ms {
                tp.push(format!("确认 {ms}ms"));
            }
            if !tp.is_empty() {
                meta_parts.push(tp.join(" · "));
            }
        }
        let held_back = i.held_back_by();
        if let Some(ref src) = i.cancel_source
            && !src.is_empty()
            && held_back.is_none()
        {
            meta_parts.push(format!("来源 {src}"));
        }
        if let Some(why) = held_back {
            if !reason.contains(why) {
                meta_parts.push(format!("没有发出：{why}"));
            }
        } else if let Some(ref code) = i.error_code
            && !code.is_empty()
        {
            match i.error_message.as_deref().filter(|m| !m.is_empty()) {
                Some(msg) => meta_parts.push(format!("错误 {code}：{msg}")),
                None => meta_parts.push(format!("错误 {code}")),
            }
        } else if let Some(ref msg) = i.error_message
            && !msg.is_empty()
        {
            meta_parts.push(format!("详情：{msg}"));
        }
        let detail = (!meta_parts.is_empty()).then(|| meta_parts.join("｜"));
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
                    if detail.is_some() {
                        entry.detail = detail;
                    }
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
                        detail,
                        count: 1,
                        leader_price: lp,
                        limit: lim,
                    },
                );
            }
        }
    }
    // 2. Realtime decisions skipped for actionable reasons, plus backfilled sells that
    //    triggered a held-position exit check ('需核对退出') so `/missed 卖` never hides them (A4/R05).
    let side_sql = if want == Side::Buy { "BUY" } else { "SELL" };
    let sql = if want == Side::Buy {
        "SELECT d.market,d.wallet,d.outcome,d.observed_ms,d.reason,n.detail,d.history
         FROM decisions d LEFT JOIN decision_notes n ON n.id=d.id
         WHERE d.history=0 AND d.side=? AND d.intent IS NULL AND d.observed_ms>=? AND d.observed_ms<?
         ORDER BY d.rowid"
    } else {
        "SELECT d.market,d.wallet,d.outcome,d.observed_ms,d.reason,n.detail,d.history
         FROM decisions d LEFT JOIN decision_notes n ON n.id=d.id
         WHERE d.side=? AND d.intent IS NULL AND d.observed_ms>=? AND d.observed_ms<?
           AND (d.history=0 OR (d.history=1 AND d.reason='历史补账' AND n.detail LIKE '%需核对退出%'))
         ORDER BY d.rowid"
    };
    let mut q = c.prepare_cached(sql)?;
    let mut rows = q.query(rusqlite::params![side_sql, from, to])?;
    while let Some(r) = rows.next()? {
        let (market, wallet, dir, observed_ms, raw_reason, detail, is_hist): (
            String,
            String,
            String,
            i64,
            String,
            Option<String>,
            bool,
        ) = (
            r.get(0)?,
            r.get(1)?,
            r.get(2)?,
            r.get(3)?,
            r.get(4)?,
            r.get(5)?,
            r.get(6)?,
        );
        let routine = if is_hist {
            false
        } else if want == Side::Buy {
            is_routine_buy_skip(&raw_reason)
        } else {
            is_routine_sell_skip(&raw_reason)
        };
        if routine {
            continue;
        }
        let reason = if is_hist {
            "历史补录卖出（需核对退出）".to_owned()
        } else {
            describe_skip(&raw_reason, &market, cfg, freezes)
        };
        let detail = detail.filter(|x| !x.is_empty());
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
                if observed_ms >= entry.time_ms {
                    entry.time_ms = observed_ms;
                    if detail.is_some() {
                        entry.detail = detail;
                    }
                }
            }
            None => {
                let window = window_from_meta(metas, &market, observed_ms);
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
                        detail,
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
    missed_side_line(x, name, "买")
}
fn missed_sell_line(x: &Missed, name: &str) -> String {
    missed_side_line(x, name, "卖")
}
fn missed_side_line(x: &Missed, name: &str, verb: &str) -> String {
    let dir = match x.dir.as_str() {
        "U" => "涨",
        "D" => "跌",
        _ => "",
    };
    let mut s = format!(
        "{} 市场 {}（{}）· 跟随 {name} {verb}{dir} → {}",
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
    if let Some(detail) = &x.detail {
        notes.push(detail.clone());
    }
    if x.count > 1 {
        notes.push(format!("{} 笔", x.count));
    }
    if !notes.is_empty() {
        write!(s, "（{}）", notes.join("，")).ok();
    }
    s
}

/// Followed-wallet buys caught only via history backfill (e.g. after a WebSocket outage or
/// while target inventory verification / REST reconciliation was catching up).
struct BackfillMiss {
    time_ms: i64,
    market: String,
    window: String,
    leader: String,
    dir: String,
    count: usize,
    active_count: usize,
    passive_count: usize,
    has_detail: bool,
    causes: BTreeMap<String, usize>,
}
impl BackfillMiss {
    fn top_cause(&self) -> String {
        self.causes
            .iter()
            .max_by(|a, b| a.1.cmp(b.1).then_with(|| b.0.cmp(a.0)))
            .map_or_else(|| "断线历史补账".to_owned(), |(k, _)| k.clone())
    }
    fn summary_line(&self, name: &str) -> String {
        let dir = if self.dir == "U" { "涨" } else { "跌" };
        if !self.has_detail {
            return format!(
                "{} 市场 {}（{}）· {name} 买{dir} → 断线历史补账未实时跟单（{} 笔）",
                clock(self.time_ms),
                self.market,
                self.window,
                self.count
            );
        }
        let mut parts = vec![];
        if self.active_count > 0 {
            parts.push(format!("主动买 {} 笔", self.active_count));
        }
        if self.passive_count > 0 {
            parts.push(format!("被动挂单 {} 笔", self.passive_count));
        }
        let flow = if parts.is_empty() {
            format!("{} 笔", self.count)
        } else {
            parts.join("，")
        };
        format!(
            "{} 市场 {}（{}）· {name} 买{dir} → {}（{flow}）",
            clock(self.time_ms),
            self.market,
            self.window,
            self.top_cause()
        )
    }
}
/// Parses a backfill `decision_notes` entry (`"{cause}｜{role}｜{flow} {amt} U"`).
fn parse_backfill_note(detail: Option<&str>) -> Option<(&str, &str, &str)> {
    let mut parts = detail?.split('｜');
    let cause = parts.next()?.trim();
    let role = parts.next()?.trim();
    let flow = parts.next()?.trim();
    (!cause.is_empty() && !role.is_empty()).then_some((cause, role, flow))
}
fn backfill_missed(
    c: &Connection,
    from: i64,
    to: i64,
    metas: &MarketMetas,
    followed: &std::collections::BTreeSet<String>,
) -> Result<Vec<BackfillMiss>> {
    let mut grouped: HashMap<(String, String, String), BackfillMiss> = HashMap::new();
    let mut q = c.prepare_cached(
        "SELECT d.market,d.wallet,d.outcome,d.observed_ms,n.detail
         FROM decisions d LEFT JOIN decision_notes n ON n.id=d.id
         WHERE d.history=1 AND d.side='BUY' AND d.reason='历史补账'
           AND d.observed_ms>=? AND d.observed_ms<?
         ORDER BY d.rowid",
    )?;
    let mut rows = q.query([from, to])?;
    while let Some(r) = rows.next()? {
        let (market, wallet, dir, observed_ms, detail): (
            String,
            String,
            String,
            i64,
            Option<String>,
        ) = (r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?);
        let parsed = parse_backfill_note(detail.as_deref());
        // Preserve historical backfill attribution even if the wallet was later unfollowed:
        // rows written with a note record whether the wallet was followed at that time.
        let was_followed = match parsed {
            Some((_, role, _)) => role == "跟单中",
            None => followed.contains(&wallet),
        };
        if !was_followed {
            continue;
        }
        let key = (market.clone(), wallet.clone(), dir.clone());
        let entry = grouped.entry(key).or_insert_with(|| {
            let window = window_from_meta(metas, &market, observed_ms);
            BackfillMiss {
                time_ms: observed_ms,
                market,
                window,
                leader: wallet,
                dir,
                count: 0,
                active_count: 0,
                passive_count: 0,
                has_detail: false,
                causes: BTreeMap::new(),
            }
        });
        entry.count += 1;
        if observed_ms > entry.time_ms {
            entry.time_ms = observed_ms;
        }
        if let Some((cause, _, flow)) = parsed {
            entry.has_detail = true;
            *entry.causes.entry(cause.to_owned()).or_insert(0) += 1;
            if flow.starts_with("主动") {
                entry.active_count += 1;
            } else {
                entry.passive_count += 1;
            }
        }
    }
    let mut list: Vec<BackfillMiss> = grouped.into_values().collect();
    list.sort_by(|a, b| b.time_ms.cmp(&a.time_ms).then(b.count.cmp(&a.count)));
    Ok(list)
}

/// Per-wallet diagnostic summary of why a wallet's buys on a day were not copied.
struct WalletMiss {
    wallet: String,
    is_followed: bool,
    realtime_buys: i64,
    copied_buys: i64,
    backfill_buys: i64,
    other_market_ms: Option<i64>,
    other_buy_count: u64,
    other_sell_count: u64,
    reasons: Vec<(String, i64)>,
}
fn wallet_misses(
    c: &Connection,
    cfg: &Config,
    from: i64,
    to: i64,
    followed: &std::collections::BTreeSet<String>,
    copied_wallets: &std::collections::BTreeSet<String>,
    only_wallet: Option<&str>,
) -> Result<Vec<WalletMiss>> {
    struct Acc {
        realtime_buys: i64,
        copied_buys: i64,
        backfill_buys: i64,
        other_market_ms: Option<i64>,
        other_buy_count: u64,
        other_sell_count: u64,
        reasons: HashMap<String, i64>,
    }
    let mut map: BTreeMap<String, Acc> = BTreeMap::new();
    let mut q = c.prepare_cached(
        "SELECT d.wallet,d.history,d.reason,n.detail
         FROM decisions d LEFT JOIN decision_notes n ON n.id=d.id
         WHERE d.side='BUY' AND d.observed_ms>=? AND d.observed_ms<?",
    )?;
    let mut rows = q.query([from, to])?;
    while let Some(r) = rows.next()? {
        let (wallet, history, raw_reason, detail): (String, bool, String, Option<String>) =
            (r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?);
        if only_wallet.is_some_and(|w| w != wallet) {
            continue;
        }
        let acc = map.entry(wallet.clone()).or_insert_with(|| Acc {
            realtime_buys: 0,
            copied_buys: 0,
            backfill_buys: 0,
            other_market_ms: None,
            other_buy_count: 0,
            other_sell_count: 0,
            reasons: HashMap::new(),
        });
        if history {
            if raw_reason == "历史补账" {
                let was_followed = match parse_backfill_note(detail.as_deref()) {
                    Some((_, role, _)) => role == "跟单中",
                    None => followed.contains(&wallet),
                };
                if was_followed {
                    acc.backfill_buys += 1;
                }
            }
            continue;
        }
        acc.realtime_buys += 1;
        if raw_reason == "BUY" {
            acc.copied_buys += 1;
        } else {
            let label = short_skip_reason(&raw_reason, cfg);
            *acc.reasons.entry(label).or_insert(0) += 1;
        }
    }
    // Read per-day unmapped-market records first so subsequent days never erase yesterday's
    // other-market attribution and buy/sell counts stay distinct (A11).
    let day = beijing_day(from);
    let day_prefix = format!("other_day:{day}:");
    let day_upper = format!("other_day:{day};");
    let day_start = (day_prefix.len() + 1) as i64;
    let mut seen_other_day = std::collections::BTreeSet::<String>::new();
    let mut q = c.prepare_cached("SELECT substr(key,?1),value FROM kv WHERE key>?2 AND key<?3")?;
    for row in q.query_map(rusqlite::params![day_start, day_prefix, day_upper], |r| {
        Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
    })? {
        let (wallet, raw) = row?;
        if only_wallet.is_some_and(|w| w != wallet) {
            continue;
        }
        let Ok(act) = serde_json::from_str::<crate::engine::OtherDayActivity>(&raw) else {
            continue;
        };
        if act.buy_count == 0 && act.sell_count == 0 {
            continue;
        }
        let latest_ms = [act.last_buy_ms, act.last_sell_ms]
            .into_iter()
            .flatten()
            .max();
        seen_other_day.insert(wallet.clone());
        let acc = map.entry(wallet).or_insert_with(|| Acc {
            realtime_buys: 0,
            copied_buys: 0,
            backfill_buys: 0,
            other_market_ms: None,
            other_buy_count: 0,
            other_sell_count: 0,
            reasons: HashMap::new(),
        });
        acc.other_buy_count = acc.other_buy_count.saturating_add(act.buy_count);
        acc.other_sell_count = acc.other_sell_count.saturating_add(act.sell_count);
        if let Some(ms) = latest_ms {
            acc.other_market_ms = Some(acc.other_market_ms.map_or(ms, |old| old.max(ms)));
        }
    }
    // Backwards-compatible fallback for historical rows recorded only in `last_bet_other:`.
    let mut q = c.prepare_cached(
        "SELECT substr(key,16),value FROM kv WHERE key>'last_bet_other:' AND key<'last_bet_other;'",
    )?;
    for row in q.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))? {
        let (wallet, raw) = row?;
        if seen_other_day.contains(&wallet) || only_wallet.is_some_and(|w| w != wallet) {
            continue;
        }
        let Ok(ms) = serde_json::from_str::<i64>(&raw) else {
            continue;
        };
        if ms >= from && ms < to {
            let acc = map.entry(wallet).or_insert_with(|| Acc {
                realtime_buys: 0,
                copied_buys: 0,
                backfill_buys: 0,
                other_market_ms: None,
                other_buy_count: 0,
                other_sell_count: 0,
                reasons: HashMap::new(),
            });
            acc.other_market_ms = Some(acc.other_market_ms.map_or(ms, |old| old.max(ms)));
        }
    }
    let mut out = vec![];
    for (wallet, acc) in map {
        let is_followed = followed.contains(&wallet);
        let has_unfollowed = !acc.reasons.is_empty()
            || acc.backfill_buys > 0
            || acc.other_market_ms.is_some()
            || acc.other_buy_count > 0
            || acc.other_sell_count > 0;
        if !has_unfollowed {
            continue;
        }
        // In the aggregate daily view, focus on wallets with 0 copied rounds today so the
        // operator immediately sees who placed orders without getting copied.
        if only_wallet.is_none() && (acc.copied_buys > 0 || copied_wallets.contains(&wallet)) {
            continue;
        }
        let mut reasons: Vec<(String, i64)> = acc.reasons.into_iter().collect();
        reasons.sort_by(|a, b| b.1.cmp(&a.1).then(a.0.cmp(&b.0)));
        out.push(WalletMiss {
            wallet,
            is_followed,
            realtime_buys: acc.realtime_buys,
            copied_buys: acc.copied_buys,
            backfill_buys: acc.backfill_buys,
            other_market_ms: acc.other_market_ms,
            other_buy_count: acc.other_buy_count,
            other_sell_count: acc.other_sell_count,
            reasons,
        });
    }
    out.sort_by(|a, b| {
        b.is_followed
            .cmp(&a.is_followed)
            .then(b.realtime_buys.cmp(&a.realtime_buys))
            .then(b.backfill_buys.cmp(&a.backfill_buys))
            .then(a.wallet.cmp(&b.wallet))
    });
    Ok(out)
}
fn wallet_miss_line(x: &WalletMiss, name: &str) -> String {
    let role = if x.is_followed {
        "跟单中"
    } else {
        "仅观察"
    };
    let mut parts = vec![];
    if !x.reasons.is_empty() {
        let top = x
            .reasons
            .iter()
            .take(3)
            .map(|(why, n)| format!("{why} {n} 笔"))
            .collect::<Vec<_>>()
            .join("、");
        if x.copied_buys == 0 {
            parts.push(format!("{} 笔买入 0 跟单（{top}）", x.realtime_buys));
        } else {
            parts.push(format!("另有未跟买入：{top}"));
        }
    }
    if x.backfill_buys > 0 {
        parts.push(format!("{} 笔历史补录未实时跟单", x.backfill_buys));
    }
    if x.other_buy_count > 0 || x.other_sell_count > 0 || x.other_market_ms.is_some() {
        let prefix = if x.realtime_buys == 0 && x.backfill_buys == 0 {
            "仅在"
        } else {
            "另在"
        };
        let time_part = x
            .other_market_ms
            .map(|ms| format!("（{}）", clock(ms)))
            .unwrap_or_default();
        let detail = match (x.other_buy_count, x.other_sell_count) {
            (b, s) if b > 0 && s > 0 => format!("其他非跟踪市场买入 {b} 笔、卖出 {s} 笔"),
            (b, 0) if b > 0 => format!("其他非跟踪市场买入 {b} 笔"),
            (0, s) if s > 0 => format!("其他非跟踪市场卖出 {s} 笔"),
            _ => "其他非跟踪市场投注".to_owned(),
        };
        parts.push(format!("{prefix}{detail}{time_part}"));
    }
    format!("{name}（{role}）：{}", parts.join("；"))
}

/// What holds opening back right now, a line each, or that nothing does.
/// Unified with `/check` so live wallet readiness, balance, daily loss cap, and data source
/// faults are never misreported as "开仓正常".
fn now_lines(c: &Connection, cfg: &Config, t: i64) -> Result<Vec<String>> {
    let cfg = &crate::risk::Risk::config(c, cfg)?;
    let live = db::flag(c, "live")?;
    let resume = resume_command(live);
    let mut lines = vec![];
    let beat = db::get::<i64>(c, "heartbeat")?;
    let started = db::get::<i64>(c, "started")?;
    let has_daemon = beat.is_some() || started.is_some();
    // Once a daemon has ever written a heartbeat (or `started`), stopping or stalling it must
    // never read as "开仓正常".
    match beat {
        Some(0) => lines.push("程序已停止运行，当前不会自动跟单".into()),
        Some(b) if !db::running(c, t)? => lines.push(format!(
            "程序心跳已中断（最后心跳 {}），可能已退出或卡住，当前不会自动跟单",
            clock(b)
        )),
        None if started.is_some() => {
            lines.push("程序未运行，当前不会自动跟单".into());
        }
        _ => {}
    }
    if db::flag(c, "emergency")? {
        lines.push(format!(
            "紧急停止中，全部自动交易已冻结。核对持仓后在服务器上执行 {resume} 解除"
        ));
    } else if db::flag(c, "pause")? {
        let way = crate::check::ends_by_itself(c, resume)?
            .unwrap_or_else(|| format!("核对持仓后在服务器上执行 {resume} 解除"));
        lines.push(format!(
            "开仓已暂停：{}。仍会跟随减仓，{way}",
            pause_reason(c, t)?
        ));
    }
    if db::flag(c, "reorg")? {
        lines.push(format!(
            "链重组停机中，自动交易已冻结。核对持仓后在服务器上先执行 {}，再执行 {resume}",
            recover_command(live)
        ));
    }
    if db::pending(c, None)? {
        lines.push("有订单在等结果，核对完才开新仓".into());
    }
    // Live wallet readiness and balance checks matching `/check`.
    let pf = crate::orders::Portfolio::load(c, cfg, t)?;
    let open: Vec<_> = pf
        .positions
        .iter()
        .filter(|(_, x)| x.qty >= MIN_SHARES)
        .collect();
    let basis = open.iter().try_fold(ZERO, |n, (_, x)| n.plus(x.basis))?;
    let budget = (cfg.ratio == ZERO).then(|| cfg.fixed.min(cfg.max_order));
    let (least, one) = crate::check::least_order(cfg);
    if live {
        let funds_set = db::get::<bool>(c, "funds_ready")?;
        let wallet_set = db::get::<bool>(c, "wallet_ready")?;
        if funds_set == Some(false) || (has_daemon && funds_set != Some(true)) {
            lines.push("执行钱包资金未就绪，期间不会下单".into());
        }
        if wallet_set == Some(false) || (has_daemon && wallet_set != Some(true)) {
            lines.push("执行钱包连接未就绪，期间不会下单".into());
        }
        if let Some(cash) = crate::orders::live_cash(c)? {
            let avail = if db::flag(c, "cash_dirty")? {
                pf.cash
            } else {
                cash
            };
            if avail < least {
                lines.push(format!("执行钱包只有 {} U，不够{one}", short(avail)));
            }
        }
    } else if least > pf.cash && db::get::<Value>(c, "portfolio")?.is_some() {
        lines.push(format!("策略现金只有 {} U，不够{one}", short(pf.cash)));
    }
    let room = cfg.loss.saturating_sub(pf.loss.plus(basis)?);
    if pf.loss >= cfg.loss {
        lines.push(format!(
            "今日已实现亏损 {} U 已达上限 {} U，今天不再开新仓",
            short(pf.loss),
            short(cfg.loss)
        ));
    } else if least > room {
        lines.push(format!("今日亏损额度只剩 {} U，不够{one}", short(room)));
    }
    // Once the total loss limit has paused opening, the pause above names it.
    let risk = crate::risk::Risk::load(c, cfg)?;
    if let Some(t) = crate::risk::TotalLoss::load(c, &risk)?.filter(|t| !t.stopped)
        && let left = t.room(&risk, basis)?
        && least > left
    {
        lines.push(if budget.is_none() && left == ZERO {
            "累计亏损额度已用完".to_owned()
        } else {
            format!("累计亏损额度只剩 {} U，不够{one}", short(left))
        });
    }
    let open_markets: std::collections::HashSet<&str> = open
        .iter()
        .map(|(k, _)| crate::orders::pos_market(k))
        .collect();
    if open_markets.len() >= cfg.max_markets {
        lines.push(format!("已在 {} 个市场持仓，名额已满", open_markets.len()));
    }
    // Unhealthy data sources currently flagged down.
    let mut down = vec![];
    let mut q = c.prepare_cached(
        "SELECT substr(key,8) FROM kv WHERE key>'health:' AND key<'health;' AND value='false' ORDER BY key",
    )?;
    for row in q.query_map([], |r| r.get::<_, String>(0))? {
        down.push(row?);
    }
    if !down.is_empty() {
        lines.push(format!("数据源异常：{}", down.join("、")));
    }
    // A market frozen while it still trades, or before it opens.
    let mut q = c.prepare_cached(
        "SELECT substr(key,6) FROM kv WHERE key>'lock:' AND key<'lock;' AND value='true'",
    )?;
    let ids = q
        .query_map([], |r| r.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let mut active_locks = Vec::<(String, i64, i64)>::new();
    for id in ids {
        let Some(meta) = db::get::<Value>(c, &format!("market_meta:{id}"))? else {
            continue;
        };
        let (Some(start), Some(end)) = (meta["start"].as_i64(), meta["end"].as_i64()) else {
            continue;
        };
        if end > t {
            active_locks.push((id, start, end));
        }
    }
    if !active_locks.is_empty() {
        let mut lock_bodies = HashMap::<String, String>::new();
        let mut aq = c.prepare_cached(
            "SELECT id, body FROM alerts WHERE kind='市场已冻结' ORDER BY created_ms ASC, rowid ASC",
        )?;
        for row in aq.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))? {
            let (aid, body) = row?;
            if let Some(rest) = aid.strip_prefix("lock:")
                && let Some((mid, _)) = rest.split_once(':')
            {
                lock_bodies.insert(mid.to_owned(), body);
            }
        }
        for (id, start, end) in active_locks {
            let why = lock_bodies
                .get(&id)
                .and_then(|b| b.lines().nth(2).map(str::to_owned))
                .unwrap_or_else(|| "原因未记录".into());
            lines.push(format!(
                "市场 {id}（{}–{}）已冻结：{why}",
                clock(start),
                clock(end)
            ));
        }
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
            "\"Lift\"" => "自动恢复开仓（订单结果已确认）",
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

/// Summarizes total backfill rows, active vs passive breakdown, and top causes.
fn backfill_overview(list: &[BackfillMiss]) -> (usize, usize, usize, bool, String) {
    let mut total = 0usize;
    let mut active = 0usize;
    let mut passive = 0usize;
    let mut has_detail = false;
    let mut causes: BTreeMap<&str, usize> = BTreeMap::new();
    for b in list {
        total += b.count;
        active += b.active_count;
        passive += b.passive_count;
        has_detail |= b.has_detail;
        for (k, v) in &b.causes {
            *causes.entry(k.as_str()).or_insert(0) += *v;
        }
    }
    let mut top: Vec<_> = causes.into_iter().collect();
    top.sort_by(|a, b| b.1.cmp(&a.1).then(a.0.cmp(b.0)));
    let cause_text = top
        .into_iter()
        .take(3)
        .map(|(k, n)| format!("{k} {n} 笔"))
        .collect::<Vec<_>>()
        .join("、");
    (total, active, passive, has_detail, cause_text)
}

/// 复盘 for Telegram: what holds opening back now, quick issue triage, the chosen day's
/// rounds, missed buys/sells, per-wallet unfollowed diagnosis, history backfill misses, pauses
/// and frozen markets.
pub fn page(c: &Connection, cfg: &Config, w: &Watchlist, t: i64) -> Result<String> {
    page_for(c, cfg, w, "", t)
}

/// Dated Telegram `/review [今天|昨天|YYYY-MM-DD|MM-DD]` page.
pub fn page_for(c: &Connection, cfg: &Config, w: &Watchlist, arg: &str, t: i64) -> Result<String> {
    let today = beijing_day(t);
    let Some(day) = parse_day_arg(arg, today) else {
        return Ok("用法：/review、/review 昨天 或 /review 2026-12-18".into());
    };
    let cfg = &crate::risk::Risk::config(c, cfg)?;
    let is_today = day == today;
    let from = day_start(day);
    let to = if is_today {
        t.saturating_add(1)
    } else {
        day_start(day + 1)
    };
    let day_word = if is_today { "今天" } else { "当天" };
    let g = Graph::load(c, w)?;
    let names = Names::new(&g);
    let followed = crate::follow::copied(c, cfg, w)?;
    let all = rounds(c, None)?;
    let metas = load_metas(c)?;
    let freezes = market_freeze_reasons(c, from, to)?;
    let of = |d: i64| all.iter().filter(move |x| x.day() == Some(d));
    let mut copied_wallets = std::collections::BTreeSet::new();
    of(day).for_each(|x| {
        copied_wallets.insert(x.leader.clone());
    });
    let missed_buys = missed_side(c, cfg, day, from, to, Side::Buy, &metas, &freezes)?;
    let missed_sell = missed_sells(c, cfg, day, from, to, &metas, &freezes)?;
    let backfills = backfill_missed(c, from, to, &metas, &followed)?;
    let unfollowed_wallets = wallet_misses(c, cfg, from, to, &followed, &copied_wallets, None)?;
    let f = fills(c, cfg, from, to)?;
    let e = events(c, from, to)?;

    let title = if is_today {
        format!("复盘 · 今天 {}", date(today).get(5..).unwrap_or_default())
    } else {
        format!("复盘 · {}", date(day))
    };
    let mut s = format!("{title}\n【现在】");
    s.push_str(&now_lines(c, cfg, t)?.join("\n"));

    // Problem-first triage right under 【现在】 so operators spot misses without scrolling.
    let mut flags = vec![];
    if !missed_sell.is_empty() {
        flags.push(format!("⚠️ 未跟卖出 {} 处", missed_sell.len()));
    }
    if !missed_buys.is_empty() {
        let orders = missed_buys.iter().filter(|m| m.kind == "order").count();
        if orders > 0 {
            flags.push(format!(
                "未买上 {} 处（含下单未成 {} 处）",
                missed_buys.len(),
                orders
            ));
        } else {
            flags.push(format!("未买上 {} 处", missed_buys.len()));
        }
    }
    if !backfills.is_empty() {
        let (total, active, passive, has_detail, _) = backfill_overview(&backfills);
        if has_detail {
            flags.push(format!(
                "历史补录 {total} 笔（主动买 {active} 笔，被动 {passive} 笔）"
            ));
        } else {
            flags.push(format!("断线补漏错过 {total} 笔跟单买单"));
        }
    }
    let frozen_n: usize = e.frozen.iter().map(|x| x.1).sum();
    if frozen_n > 0 {
        flags.push(format!("冻结市场 {frozen_n} 次"));
    }
    let zero_followed = unfollowed_wallets.iter().filter(|x| x.is_followed).count();
    if zero_followed > 0 && missed_buys.is_empty() {
        flags.push(format!("{zero_followed} 个跟单钱包有下单但 0 跟单"));
    }
    if !flags.is_empty() {
        write!(
            s,
            "\n【问题速览】{}（发 /missed 看完整排查）",
            flags.join("；")
        )
        .ok();
    }

    if is_today {
        s.push_str("\n\n【今天】");
    } else {
        write!(s, "\n\n【{}】", date(day).get(5..).unwrap_or(&date(day))).ok();
    }
    let mut tally = Tally::default();
    of(day).for_each(|x| tally.add(x));
    // Who bought how much and how much of it we got, whether or not anything was bought.
    let mut bought = String::new();
    let share_lines = shares::review_lines(&shares::shares(c, cfg, &followed, from, to)?, &names);
    if !share_lines.is_empty() {
        bought.push_str("\n\n份额核对（对方买入 → 我们买上，发 /shares 看份额去了哪）：");
        for line in share_lines {
            write!(bought, "\n{line}").ok();
        }
    }
    if tally.rounds == 0 {
        s.push_str(if is_today {
            "还没有下单的场次"
        } else {
            "没有下单的场次"
        });
        s.push_str(&bought);
    } else {
        write!(s, "{}，共花 {} U", tally.line(), short(tally.cost)).ok();
        match delays(of(day)) {
            [Some(ours), Some(poly)] => write!(
                s,
                "\n出块到下单，中位数：Predict 账号 {ours} 毫秒，Poly 账号 {poly} 毫秒"
            ),
            [Some(ms), None] | [None, Some(ms)] => write!(s, "\n出块到下单，中位数 {ms} 毫秒"),
            [None, None] => Ok(()),
        }
        .ok();
        let landed = crate::landing::landings(c, from, to, usize::MAX)?;
        for (what, of) in [("买单", &landed.followed), ("上链前下的单", &landed.ahead)] {
            if let (Some(said), Some(line)) = (of.said(), of.line()) {
                write!(s, "\n{what}跟上对方 {said}：{line}").ok();
            }
        }
        s.push_str("\n\n按跟单对象：");
        for (a, x) in by_leader(of(day)) {
            write!(s, "\n{}：{}", names.of(&a), x.line()).ok();
        }
        s.push_str(&bought);
        let day_list = of(day).collect::<Vec<_>>();
        let bands = price_band_tallies(&day_list);
        if bands.len() > 1 {
            s.push_str("\n\n按买入价格区间：");
            for (label, tly) in &bands {
                write!(s, "\n{label}：{}", tly.line()).ok();
            }
        }
        if day_list.len() > SHOWN {
            write!(s, "\n\n最近 {SHOWN} 期，新的在上：").ok();
        } else {
            s.push_str("\n\n每一期，新的在上：");
        }
        for x in day_list.iter().rev().take(SHOWN) {
            write!(s, "\n\n{}", text(x, &names.of(&x.leader))).ok();
            if let Some(line) = exits(c, cfg, x)? {
                write!(s, "\n{line}").ok();
            }
        }
    }
    if !missed_sell.is_empty() {
        write!(
            s,
            "\n\n⚠️ {day_word}未跟上卖出（{} 处，新的在上）：",
            missed_sell.len()
        )
        .ok();
        for x in missed_sell.iter().take(MISSED_SHOWN) {
            write!(s, "\n{}", missed_sell_line(x, &names.of(&x.leader))).ok();
        }
    }
    if !missed_buys.is_empty() {
        if missed_buys.len() > MISSED_SHOWN {
            write!(
                s,
                "\n\n{day_word}未买上（共 {} 处，最近 {MISSED_SHOWN} 处，新的在上）：",
                missed_buys.len()
            )
            .ok();
        } else {
            write!(
                s,
                "\n\n{day_word}未买上（{} 处，新的在上）：",
                missed_buys.len()
            )
            .ok();
        }
        for x in missed_buys.iter().take(MISSED_SHOWN) {
            write!(s, "\n{}", missed_line(x, &names.of(&x.leader))).ok();
        }
    }
    if f.all > 0 {
        write!(
            s,
            "\n\n{day_word}跟踪市场里的实时成交 {} 笔，跟单 {} 笔",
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
    if !unfollowed_wallets.is_empty() {
        let shown = unfollowed_wallets.len().min(6);
        write!(
            s,
            "\n\n有下单但{day_word} 0 跟单的钱包（共 {} 个{}）：",
            unfollowed_wallets.len(),
            if unfollowed_wallets.len() > shown {
                format!("，显示前 {shown} 个")
            } else {
                String::new()
            }
        )
        .ok();
        for wm in unfollowed_wallets.iter().take(shown) {
            write!(s, "\n{}", wallet_miss_line(wm, &names.of(&wm.wallet))).ok();
        }
    }
    if !backfills.is_empty() {
        let (_, active, passive, has_detail, cause_text) = backfill_overview(&backfills);
        if has_detail {
            write!(
                s,
                "\n\n历史补录未实时跟单（{} 处，主动买 {active} 笔 / 被动 {passive} 笔；主因：{cause_text}）：",
                backfills.len()
            )
            .ok();
        } else {
            write!(
                s,
                "\n\n断线补漏错过的跟单买入（{} 处，新的在上）：",
                backfills.len()
            )
            .ok();
        }
        for b in backfills.iter().take(5) {
            write!(s, "\n{}", b.summary_line(&names.of(&b.leader))).ok();
        }
    }
    if !e.controls.is_empty() {
        write!(s, "\n\n{day_word}暂停和恢复 {} 次", e.controls.len()).ok();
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
        write!(s, "\n\n{day_word}冻结市场 {frozen_n} 次：").ok();
        for (why, n, at, market) in &e.frozen {
            write!(s, "\n{why}：{n} 次，最近 {} 市场 {market}", clock(*at)).ok();
        }
    }
    if is_today {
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
    }
    s.push_str(
        "\n\n发 /missed 看完整未跟排查，/shares 核对份额，/review 昨天 或 /review YYYY-MM-DD 按天复盘，/wallet 用户名或地址 查单钱包。",
    );
    Ok(s)
}

/// Resolves a username, remark, address, or address prefix into exact or ambiguous matches.
fn find_wallets(g: &Graph, names: &Names, all: &[Round], query: &str) -> Vec<String> {
    let ql = crate::poly::linked(query)
        .map(|a| crate::poly::id(&a))
        .or_else(|| crate::units::extract_wallet_address(query.trim()))
        .unwrap_or_else(|| clean(query.trim()).to_ascii_lowercase());
    let mut candidates = BTreeMap::<String, String>::new();
    for (a, acc) in &g.accounts {
        candidates.insert(a.clone(), clean(&acc.name));
    }
    for (a, x) in &g.poly {
        candidates.insert(crate::poly::id(a), clean(&x.name));
    }
    for x in all {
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
    if !exact.is_empty() { exact } else { partial }
}

/// The accounts that a query names, by id, as the page of one wallet finds them.
pub(crate) fn wallets_named(c: &Connection, w: &Watchlist, query: &str) -> Result<Vec<String>> {
    if query.trim().is_empty() {
        return Ok(vec![]);
    }
    let g = Graph::load(c, w)?;
    Ok(find_wallets(&g, &Names::new(&g), &rounds(c, None)?, query))
}

/// Asks which of the accounts a query found was meant, with what to send for each.
fn choices(g: &Graph, names: &Names, all: &[Round], found: &[String]) -> String {
    let taken = |a: &str| g.accounts.contains_key(a) || all.iter().any(|x| x.leader == a);
    let mut s = format!(
        "匹配到 {} 个钱包，请输入更精确的用户名或地址：\n",
        found.len()
    );
    for a in found.iter().take(8) {
        writeln!(s, "{} {}", names.of(a), crate::poly::typed(a, taken)).ok();
    }
    s.trim_end().to_owned()
}

/// Parses an optional Telegram pagination token (`2`, `p2`, `第2页`).
fn parse_page_token(tok: &str) -> Option<usize> {
    let t = tok.trim();
    let digits = t
        .strip_prefix('p')
        .or_else(|| t.strip_prefix('P'))
        .or_else(|| t.strip_prefix('第').and_then(|s| s.strip_suffix('页')))
        .unwrap_or(t);
    if digits.is_empty() || digits.len() > 2 || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    digits.parse::<usize>().ok().filter(|&n| n >= 1)
}

fn is_reason_keyword(q: &str) -> bool {
    const KEYS: &[&str] = &[
        "余额",
        "现金",
        "资金",
        "风控",
        "限额",
        "单笔",
        "单场",
        "持仓",
        "亏损",
        "冻结",
        "盘口",
        "深度",
        "限价",
        "起订",
        "冷却",
        "连亏",
        "暂停",
        "过期",
        "收盘",
        "补账",
        "补录",
        "未成交",
        "作废",
        "失败",
        "双边",
        "反手",
        "未就绪",
        "卖出",
    ];
    KEYS.iter().any(|k| q.contains(k))
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum MissedSection {
    All,
    Sell,
    Backfill,
    Wallets,
}

fn parse_section_token(tok: &str) -> Option<(MissedSection, &'static str)> {
    match tok.trim() {
        "卖" | "卖出" | "漏卖" | "sell" => Some((MissedSection::Sell, "卖")),
        "补录" | "补账" | "断线" | "backfill" => Some((MissedSection::Backfill, "补录")),
        "钱包" | "0跟单" | "零跟单" | "wallets" => Some((MissedSection::Wallets, "钱包")),
        _ => None,
    }
}

/// Dedicated Telegram `/missed [昨天|YYYY-MM-DD] [卖|补录|钱包] [用户名/地址|原因关键词] [页码]`
/// diagnostic page answering "who placed orders and why didn't the bot follow?" with independent
/// pagination for buys, sells, backfills, and zero-copy wallets.
pub fn missed_page(
    c: &Connection,
    cfg: &Config,
    w: &Watchlist,
    arg: &str,
    t: i64,
) -> Result<String> {
    let cfg = &crate::risk::Risk::config(c, cfg)?;
    let today = beijing_day(t);
    let trimmed = arg.trim();
    let g = Graph::load(c, w)?;
    let names = Names::new(&g);
    let followed = crate::follow::copied(c, cfg, w)?;
    let all = rounds(c, None)?;

    let mut tokens: Vec<&str> = trimmed.split_whitespace().collect();
    let mut page_num: usize = 1;
    if let Some(last) = tokens.last().copied()
        && let Some(p) = parse_page_token(last)
    {
        page_num = p;
        tokens.pop();
    } else if let Some(first) = tokens.first().copied()
        && let Some(p) = parse_page_token(first)
    {
        page_num = p;
        tokens.remove(0);
    }

    let mut day = today;
    let mut explicit_day: Option<String> = None;
    if let Some(first) = tokens.first().copied()
        && let Some(d) = parse_day_arg(first, today)
    {
        day = d;
        explicit_day = Some(first.to_owned());
        tokens.remove(0);
    } else if let Some(last) = tokens.last().copied()
        && let Some(d) = parse_day_arg(last, today)
    {
        day = d;
        explicit_day = Some(last.to_owned());
        tokens.pop();
    }

    let mut section = MissedSection::All;
    let mut section_cmd: Option<&'static str> = None;
    if let Some(pos) = tokens
        .iter()
        .position(|tok| parse_section_token(tok).is_some())
        && let Some((sec, label)) = parse_section_token(tokens[pos])
    {
        section = sec;
        section_cmd = Some(label);
        tokens.remove(pos);
    }

    let rest = tokens.join(" ");
    let mut only_wallet: Option<String> = None;
    let mut reason_filter: Option<String> = None;
    if !rest.is_empty() {
        let matches = find_wallets(&g, &names, &all, &rest);
        if matches.len() == 1 {
            only_wallet = Some(matches[0].clone());
        } else if matches.len() > 1 {
            return Ok(choices(&g, &names, &all, &matches));
        } else if let Some(kw) = rest
            .strip_prefix("原因:")
            .or_else(|| rest.strip_prefix("原因："))
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            reason_filter = Some(kw.to_owned());
        } else if is_reason_keyword(&rest) {
            reason_filter = Some(rest.clone());
        } else {
            return Ok(format!(
                "没有找到匹配“{}”的日期、钱包或原因关键词。\n用法：/missed [昨天|YYYY-MM-DD] [卖|补录|钱包] [用户名/地址|原因关键词] [页码]\n例如：/missed 2、/missed 补录 2、/missed 余额、/missed 昨天 用户名",
                clip(&rest, 32)
            ));
        }
    }

    let is_today = day == today;
    let from = day_start(day);
    let to = if is_today {
        t.saturating_add(1)
    } else {
        day_start(day + 1)
    };
    let metas = load_metas(c)?;
    let freezes = market_freeze_reasons(c, from, to)?;
    let mut copied_wallets = std::collections::BTreeSet::new();
    all.iter().filter(|x| x.day() == Some(day)).for_each(|x| {
        copied_wallets.insert(x.leader.clone());
    });

    let filter = only_wallet.as_deref();
    let kw = reason_filter.as_deref();
    let matches_kw = |m: &Missed| {
        kw.is_none_or(|k| {
            m.reason.contains(k) || m.detail.as_deref().is_some_and(|d| d.contains(k))
        })
    };
    let missed_buys: Vec<Missed> = missed_side(c, cfg, day, from, to, Side::Buy, &metas, &freezes)?
        .into_iter()
        .filter(|m| filter.is_none_or(|a| m.leader == a) && matches_kw(m))
        .collect();
    let missed_sell: Vec<Missed> = missed_sells(c, cfg, day, from, to, &metas, &freezes)?
        .into_iter()
        .filter(|m| filter.is_none_or(|a| m.leader == a) && matches_kw(m))
        .collect();
    let backfills: Vec<BackfillMiss> = backfill_missed(c, from, to, &metas, &followed)?
        .into_iter()
        .filter(|b| {
            filter.is_none_or(|a| b.leader == a)
                && kw.is_none_or(|k| {
                    k.contains("补账")
                        || k.contains("补录")
                        || b.causes.keys().any(|c| c.contains(k))
                })
        })
        .collect();
    let wallets = if kw.is_none() {
        wallet_misses(c, cfg, from, to, &followed, &copied_wallets, filter)?
    } else {
        vec![]
    };
    let e = events(c, from, to)?;
    let pf_now = crate::orders::Portfolio::load(c, cfg, t)?;
    let mut exit_gaps: Vec<(String, String, crate::engine::ExitGap)> = vec![];
    {
        let mut q = c.prepare_cached(
            "SELECT substr(key,10),value FROM kv WHERE key>'exit_gap:' AND key<'exit_gap;'",
        )?;
        for row in q.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))? {
            let (pos_key, raw) = row?;
            let Ok(gap) = serde_json::from_str::<crate::engine::ExitGap>(&raw) else {
                continue;
            };
            let Some(pos) = pf_now.positions.get(&pos_key).filter(|p| p.qty > ZERO) else {
                continue;
            };
            if filter.is_some_and(|a| pos.leader != a) {
                continue;
            }
            if kw.is_some_and(|k| {
                !gap.reason.contains(k) && !k.contains("卖出") && !k.contains("余仓")
            }) {
                continue;
            }
            let market = if gap.market.is_empty() {
                crate::orders::pos_market(&pos_key).to_owned()
            } else {
                gap.market.clone()
            };
            exit_gaps.push((market, pos.leader.clone(), gap));
        }
        exit_gaps.sort_by(|a, b| b.2.time.cmp(&a.2.time));
    }

    let paged_len = match section {
        MissedSection::All => missed_buys.len(),
        MissedSection::Sell => missed_sell.len(),
        MissedSection::Backfill => backfills.len(),
        MissedSection::Wallets => wallets.len(),
    };
    let total_pages = paged_len.div_ceil(MISSED_PAGE_SHOWN).max(1);
    let cur_page = page_num.clamp(1, total_pages);
    let page_start = (cur_page - 1) * MISSED_PAGE_SHOWN;
    let page_end = (page_start + MISSED_PAGE_SHOWN).min(paged_len);

    let mut ctx_parts = vec![];
    if let Some(ref d) = explicit_day {
        ctx_parts.push(d.as_str());
    }
    if !rest.is_empty() {
        ctx_parts.push(rest.as_str());
    }
    let ctx_prefix = if ctx_parts.is_empty() {
        String::new()
    } else {
        format!("{} ", ctx_parts.join(" "))
    };

    let sec_tag = match section {
        MissedSection::All => "",
        MissedSection::Sell => " · 漏卖",
        MissedSection::Backfill => " · 历史补录",
        MissedSection::Wallets => " · 0跟单钱包",
    };
    let mut heading = match filter {
        Some(a) if is_today => format!(
            "未跟排查{sec_tag} · {}（今天 {}）",
            names.of(a),
            date(today).get(5..).unwrap_or_default()
        ),
        Some(a) => format!("未跟排查{sec_tag} · {}（{}）", names.of(a), date(day)),
        None if is_today => format!(
            "未跟排查{sec_tag} · 今天 {}",
            date(today).get(5..).unwrap_or_default()
        ),
        None => format!("未跟排查{sec_tag} · {}", date(day)),
    };
    if let Some(k) = kw {
        write!(heading, " · 筛选“{k}”").ok();
    }
    if total_pages > 1 {
        write!(heading, " · 第 {cur_page}/{total_pages} 页").ok();
    }
    let mut s = format!(
        "{heading}\n【当前状态】{}",
        now_lines(c, cfg, t)?.join("\n")
    );

    if let Some(a) = filter {
        let address = crate::poly::address_of(a);
        let role = if followed.contains(a) {
            "跟单中"
        } else if g.accounts.contains_key(a) || address.is_some_and(|x| g.poly.contains_key(x)) {
            "仅观察（不在跟单名单）"
        } else {
            "历史账号（不在跟单名单）"
        };
        write!(s, "\n钱包：{}\n状态：{role}", address.unwrap_or(a)).ok();
    }

    let mut any = false;
    let pager_text = |len: usize, start: usize, end: usize| -> String {
        if len > MISSED_PAGE_SHOWN {
            format!(
                "，第 {cur_page}/{total_pages} 页（第 {}–{} 条）",
                start + 1,
                end
            )
        } else {
            String::new()
        }
    };
    let write_exit_gaps = |s: &mut String, any: &mut bool| {
        if !exit_gaps.is_empty() {
            *any = true;
            write!(
                s,
                "\n\n【⚠️ 当前持仓待复核退出差额（{} 个市场，未自动补卖）】",
                exit_gaps.len()
            )
            .ok();
            for (market, leader, gap) in &exit_gaps {
                write!(
                    s,
                    "\n{} 市场 {market} · {} → 实际持仓 {} 份，理想余仓 {} 份，差额 {} 份（{}）",
                    clock(gap.time),
                    names.of(leader),
                    short(gap.actual_qty),
                    short(gap.ideal_qty),
                    short(gap.gap_qty),
                    gap.reason
                )
                .ok();
            }
        }
    };
    match section {
        MissedSection::Sell => {
            if cur_page == 1 {
                write_exit_gaps(&mut s, &mut any);
            }
            if !missed_sell.is_empty() {
                any = true;
                write!(
                    s,
                    "\n\n【⚠️ 未跟上卖出（共 {} 处{}，新的在上）】",
                    missed_sell.len(),
                    pager_text(missed_sell.len(), page_start, page_end)
                )
                .ok();
                for x in &missed_sell[page_start..page_end] {
                    write!(s, "\n{}", missed_sell_line(x, &names.of(&x.leader))).ok();
                }
            }
        }
        MissedSection::Backfill => {
            if !backfills.is_empty() {
                any = true;
                let (_, active, passive, has_detail, cause_text) = backfill_overview(&backfills);
                let pg = pager_text(backfills.len(), page_start, page_end);
                if has_detail {
                    write!(
                        s,
                        "\n\n【历史补录未实时跟单（共 {} 处{pg}，主动买 {active} 笔 / 被动 {passive} 笔；主因：{cause_text}）】",
                        backfills.len()
                    )
                    .ok();
                } else {
                    write!(
                        s,
                        "\n\n【断线补漏错过的买入（共 {} 处{pg}，新的在上）】",
                        backfills.len()
                    )
                    .ok();
                }
                for b in &backfills[page_start..page_end] {
                    write!(s, "\n{}", b.summary_line(&names.of(&b.leader))).ok();
                }
            }
        }
        MissedSection::Wallets => {
            if !wallets.is_empty() {
                any = true;
                write!(
                    s,
                    "\n\n【有下单但 0 跟单的钱包（共 {} 个{}，跟单优先）】",
                    wallets.len(),
                    pager_text(wallets.len(), page_start, page_end)
                )
                .ok();
                for wm in &wallets[page_start..page_end] {
                    write!(s, "\n{}", wallet_miss_line(wm, &names.of(&wm.wallet))).ok();
                }
            }
        }
        MissedSection::All => {
            if cur_page == 1 {
                write_exit_gaps(&mut s, &mut any);
            }
            if cur_page == 1 && !missed_sell.is_empty() {
                any = true;
                write!(
                    s,
                    "\n\n【⚠️ 未跟上卖出（共 {} 处，新的在上）】",
                    missed_sell.len()
                )
                .ok();
                for x in missed_sell.iter().take(MISSED_PAGE_SHOWN) {
                    write!(s, "\n{}", missed_sell_line(x, &names.of(&x.leader))).ok();
                }
                if missed_sell.len() > MISSED_PAGE_SHOWN {
                    write!(
                        s,
                        "\n… 还有 {} 处，发 /missed {ctx_prefix}卖 2 翻页查看",
                        missed_sell.len() - MISSED_PAGE_SHOWN
                    )
                    .ok();
                }
            }
            if !missed_buys.is_empty() {
                any = true;
                if cur_page == 1 {
                    let day_rounds = rounds(c, None)?;
                    let day_refs: Vec<&Round> =
                        day_rounds.iter().filter(|r| r.day() == Some(day)).collect();
                    let by_m = summarize_missed_by_market(&missed_buys, &day_refs);
                    let (buckets, _) = compute_missed_buckets_and_diags(
                        c,
                        from,
                        to,
                        &missed_buys,
                        &by_m,
                        &day_refs,
                    )?;
                    if !by_m.is_empty() {
                        write!(
                            s,
                            "\n\n【按市场漏单汇总（共 {} 场，新的在上）】",
                            by_m.len()
                        )
                        .ok();
                        write!(
                            s,
                            "\n四桶汇总：整场未跟 {} 场 · 首错后成 {} 场 · 下单零成交 {} 笔 · 同向加仓拦截 {} 笔（风控拦截 {} 笔{}）",
                            buckets.fully_missed_markets,
                            buckets.first_missed_then_filled,
                            buckets.ordered_zero_fill,
                            buckets.same_dir_addon_blocked,
                            buckets.risk_blocked,
                            if buckets.precision_boundary_hits > 0 {
                                format!("，1-wei 精度边界 {} 次", buckets.precision_boundary_hits)
                            } else {
                                String::new()
                            },
                        )
                        .ok();
                        for row in by_m.iter().take(6) {
                            let filled_tag = if row.filled_buys > 0 {
                                format!("已成交 {} 笔，", row.filled_buys)
                            } else {
                                String::new()
                            };
                            let causes: Vec<String> = row
                                .causes
                                .iter()
                                .take(3)
                                .map(|(r, n)| format!("{r} {n}"))
                                .collect();
                            write!(
                                s,
                                "\n市场 {}（{}）：{filled_tag}未买上 {} 次（{}）",
                                row.market,
                                row.window,
                                row.missed_total,
                                causes.join("、")
                            )
                            .ok();
                        }
                    }
                }
                let pager = pager_text(missed_buys.len(), page_start, page_end);
                write!(
                    s,
                    "\n\n【已下单未成交 / 跨线被拦截（共 {} 处{pager}，新的在上）】",
                    missed_buys.len()
                )
                .ok();
                for x in &missed_buys[page_start..page_end] {
                    write!(s, "\n{}", missed_line(x, &names.of(&x.leader))).ok();
                }
            }
            if cur_page == 1 && !backfills.is_empty() {
                any = true;
                let (_, active, passive, has_detail, cause_text) = backfill_overview(&backfills);
                if has_detail {
                    write!(
                        s,
                        "\n\n【历史补录未实时跟单（共 {} 处，主动买 {active} 笔 / 被动 {passive} 笔；主因：{cause_text}）】",
                        backfills.len()
                    )
                    .ok();
                } else {
                    write!(
                        s,
                        "\n\n【断线补漏错过的买入（共 {} 处，新的在上）】",
                        backfills.len()
                    )
                    .ok();
                }
                for b in backfills.iter().take(10) {
                    write!(s, "\n{}", b.summary_line(&names.of(&b.leader))).ok();
                }
                if backfills.len() > 10 {
                    write!(
                        s,
                        "\n… 还有 {} 处，发 /missed {ctx_prefix}补录 1 查看完整列表",
                        backfills.len() - 10
                    )
                    .ok();
                }
            }
            if cur_page == 1 && !wallets.is_empty() {
                any = true;
                let section_title = if filter.is_some() {
                    "【全部没跟原因汇总】".to_owned()
                } else {
                    format!(
                        "【有下单但 0 跟单的钱包（共 {} 个，跟单优先）】",
                        wallets.len()
                    )
                };
                write!(s, "\n\n{section_title}").ok();
                for wm in wallets.iter().take(20) {
                    write!(s, "\n{}", wallet_miss_line(wm, &names.of(&wm.wallet))).ok();
                }
                if wallets.len() > 20 {
                    write!(
                        s,
                        "\n… 还有 {} 个，发 /missed {ctx_prefix}钱包 2 翻页查看",
                        wallets.len() - 20
                    )
                    .ok();
                }
            }
            if cur_page == 1 && filter.is_none() && kw.is_none() && !e.frozen.is_empty() {
                any = true;
                let n: usize = e.frozen.iter().map(|x| x.1).sum();
                write!(s, "\n\n【冻结市场 {n} 次】").ok();
                for (why, count, at, market) in &e.frozen {
                    write!(s, "\n{why}：{count} 次，最近 {} 市场 {market}", clock(*at)).ok();
                }
            }
        }
    }
    if !any {
        let empty = match section {
            MissedSection::Sell => "\n\n这一天没有未跟上卖出的记录。",
            MissedSection::Backfill => "\n\n这一天没有历史补录未实时跟单的记录。",
            MissedSection::Wallets => "\n\n这一天没有有下单却 0 跟单的钱包。",
            MissedSection::All => "\n\n这一天没有未买上、漏卖或有下单却 0 跟单的记录。",
        };
        s.push_str(empty);
    }
    let mut cmd_prefix = vec![];
    if let Some(d) = explicit_day {
        cmd_prefix.push(d);
    }
    if let Some(sec) = section_cmd {
        cmd_prefix.push(sec.to_owned());
    }
    if !rest.is_empty() {
        cmd_prefix.push(rest);
    }
    let prefix = if cmd_prefix.is_empty() {
        String::new()
    } else {
        format!("{} ", cmd_prefix.join(" "))
    };
    if cur_page < total_pages {
        write!(
            s,
            "\n\n发 /missed {prefix}{} 看下一页（第 {cur_page}/{total_pages} 页）。",
            cur_page + 1
        )
        .ok();
    } else if total_pages > 1 {
        write!(
            s,
            "\n\n已到最后一页（第 {cur_page}/{total_pages} 页），发 /missed {prefix}1 返回首页。"
        )
        .ok();
    } else {
        s.push_str("\n\n发 /missed 昨天、/missed 余额、/missed 补录、/missed 卖 或 /missed 2 可筛选与翻页。");
    }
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
    let list = rounds(c, Some(market))?;
    if list.is_empty() {
        return Ok(None);
    }
    if list.len() == 1 {
        let x = &list[0];
        let name = crate::monitor::display_name(c, &x.leader)?;
        let mut s = text(x, &name);
        if let Some(line) = exits(c, cfg, x)? {
            s.push('\n');
            s.push_str(&line);
        }
        return Ok(Some(s));
    }
    let mut parts = Vec::with_capacity(list.len());
    let mut total_pnl: i128 = 0;
    let mut total_cost = ZERO;
    let mut all_settled = true;
    for x in &list {
        let name = crate::monitor::display_name(c, &x.leader)?;
        let mut block = text(x, &name);
        if let Some(line) = exits(c, cfg, x)? {
            block.push('\n');
            block.push_str(&line);
        }
        total_cost = total_cost.plus(x.cost)?;
        match x.pnl() {
            Some(p) => total_pnl += p,
            None => all_settled = false,
        }
        parts.push(block);
    }
    let mut out = parts.join("\n\n");
    if all_settled {
        let _ = write!(
            out,
            "\n\n本场 {} 个钱包合并：共花 {} U，合计盈亏 {} U",
            list.len(),
            short(total_cost),
            money(total_pnl)
        );
    }
    Ok(Some(out))
}

/// Days the console lists.
const DAYS: usize = 120;

/// Rounded USDT float for chart coordinates only; displayed money always uses exact integer `money()`.
fn wei_f64(w: i128) -> f64 {
    ((w as f64 / 1e18) * 100.0).round() / 100.0
}

/// Cumulative PnL curve, max drawdown, win/loss streaks, and avg win/loss payoff ratio across
/// chronologically ordered rounds.
fn curve_and_stats(list: &[&Round]) -> Value {
    let mut cum: i128 = 0;
    let mut peak: i128 = 0;
    let mut max_dd: i128 = 0;
    let mut cur_win: usize = 0;
    let mut cur_loss: usize = 0;
    let mut max_win: usize = 0;
    let mut max_loss: usize = 0;
    let mut win_sum: i128 = 0;
    let mut win_cnt: usize = 0;
    let mut loss_sum: i128 = 0;
    let mut loss_cnt: usize = 0;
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
                win_sum += p;
                win_cnt += 1;
                cur_win += 1;
                cur_loss = 0;
                max_win = max_win.max(cur_win);
            }
            -1 => {
                loss_sum += -p;
                loss_cnt += 1;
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
    let avg_win_wei = (win_cnt > 0).then(|| win_sum / win_cnt as i128);
    let avg_loss_wei = (loss_cnt > 0).then(|| loss_sum / loss_cnt as i128);
    let payoff_ratio = match (avg_win_wei, avg_loss_wei) {
        (Some(w), Some(l)) if l > 0 => Some(((w as f64 / l as f64) * 100.0).round() / 100.0),
        _ => None,
    };
    let breakeven_pct = match (avg_win_wei, avg_loss_wei) {
        (Some(w), Some(l)) if w + l > 0 => {
            Some(((l as f64 / (w + l) as f64) * 1000.0).round() / 10.0)
        }
        _ => None,
    };
    json!({
        "settled_rounds": settled_rounds,
        "max_drawdown": short(Amount(max_dd.unsigned_abs())),
        "max_win_streak": max_win,
        "max_loss_streak": max_loss,
        "current_streak": current_streak,
        "avg_win": avg_win_wei.map(|w| short(Amount(w.unsigned_abs()))),
        "avg_loss": avg_loss_wei.map(|l| short(Amount(l.unsigned_abs()))),
        "payoff_ratio": payoff_ratio,
        "breakeven_pct": breakeven_pct,
        "points": points,
    })
}

/// Entry-price bands for diagnosing risk/reward across odds levels.
const PRICE_BANDS: [(&str, u128, u128); 6] = [
    ("0.00–0.30", 0, 300_000_000_000_000_000),
    (
        "0.30–0.50",
        300_000_000_000_000_000,
        500_000_000_000_000_000,
    ),
    (
        "0.50–0.70",
        500_000_000_000_000_000,
        700_000_000_000_000_000,
    ),
    (
        "0.70–0.85",
        700_000_000_000_000_000,
        850_000_000_000_000_000,
    ),
    (
        "0.85–0.95",
        850_000_000_000_000_000,
        950_000_000_000_000_000,
    ),
    ("0.95–1.00", 950_000_000_000_000_000, u128::MAX),
];

fn price_band_tallies(list: &[&Round]) -> Vec<(&'static str, Tally)> {
    let mut tallies: Vec<(&'static str, Tally)> = PRICE_BANDS
        .iter()
        .map(|(label, _, _)| (*label, Tally::default()))
        .collect();
    for x in list {
        let Some(p) = x.price else {
            continue;
        };
        if let Some(idx) = PRICE_BANDS
            .iter()
            .position(|(_, lo, hi)| p.0 >= *lo && p.0 < *hi)
        {
            tallies[idx].1.add(x);
        }
    }
    tallies.into_iter().filter(|(_, t)| t.rounds > 0).collect()
}

fn price_bands_json(list: &[&Round]) -> Vec<Value> {
    price_band_tallies(list)
        .into_iter()
        .map(|(band, tally)| {
            let mut v = tally.json();
            v["band"] = json!(band);
            v
        })
        .collect()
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
        let mut h = DefaultHasher::new();
        // Use UNION ALL so SQLite executes every branch via PRIMARY KEY seek/range instead of
        // falling back to a full `SCAN kv` across a multi-gigabyte database. What is kept for
        // every market or day is not read as a whole: this runs each time the page asks.
        // `markets_recent` changes with every new market, and the days before do not change.
        let mut q = c.prepare_cached(
            "SELECT key, value FROM (
                SELECT key, value FROM kv WHERE key IN (
                    'pause','emergency','reorg','live','risk','follow',
                    'muted_accounts','deleted_accounts','watch_graph','execution_cash',
                    'poly_accounts','poly_names',
                    'cash_dirty','funds_ready','wallet_ready','streak_state','wallet_rules',
                    'unredeemed_pending','unredeemed_ref_cash','live_cash_baseline',
                    'monitor_tier_cfg','pending_waits','markets_recent'
                )
                UNION ALL
                SELECT key, value FROM kv WHERE key>='last_bet_' AND key<'last_bet`'
                UNION ALL
                SELECT key, value FROM kv WHERE key>'activity_status:' AND key<'activity_status;'
                UNION ALL
                SELECT key, value FROM (
                    SELECT key, value FROM kv WHERE key>'other_day:' AND key<'other_day;'
                    ORDER BY key DESC LIMIT 1000
                )
                UNION ALL
                SELECT key, value FROM kv WHERE key>'predict_exists:' AND key<'predict_exists;'
                UNION ALL
                SELECT key, value FROM kv WHERE key>'unredeemed:' AND key<'unredeemed;'
                UNION ALL
                SELECT key, value FROM kv WHERE key>'rebate:' AND key<'rebate;'
                UNION ALL
                SELECT key, value FROM kv WHERE key>'health:' AND key<'health;'
             ) ORDER BY key",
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
            kv_hash: h.finish(),
        })
    }
}

/// What a person has set, from wherever: whom the bot copies and how much. It stands still
/// while fills come in. The graph of accounts is not in it, as each scan saves that.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SettingsStamp(u64);
impl SettingsStamp {
    pub fn load(c: &Connection) -> Result<Self> {
        let mut h = DefaultHasher::new();
        let mut q = c.prepare_cached(
            "SELECT key,value FROM kv
             WHERE key IN ('live','risk','follow','wallet_rules','muted_accounts',
                 'deleted_accounts','poly_accounts','poly_names')
             ORDER BY key",
        )?;
        for row in q.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))? {
            row?.hash(&mut h);
        }
        Ok(Self(h.finish()))
    }
}

/// Dedicated lightweight stamp for `/api/quality` so volatile telemetry (`health:*`,
/// `execution_cash`, `last_bet_*`, `pending_waits`) never triggers expensive quality recomputation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct QualityStamp {
    pub intents_max_rowid: i64,
    pub intents_terminal: i64,
    pub decisions_max_rowid: i64,
    pub winners_count: i64,
    pub raw_fills_max_ms: i64,
    pub kv_hash: u64,
}
impl QualityStamp {
    pub fn load(c: &Connection) -> Result<Self> {
        let one =
            |sql: &str| -> Result<i64> { Ok(c.prepare_cached(sql)?.query_row([], |r| r.get(0))?) };
        let intents_max_rowid = one("SELECT coalesce(max(rowid),0) FROM intents")?;
        let intents_terminal = one(
            "SELECT count(*) FROM intents WHERE status IN ('FILLED','PARTIAL_CANCELLED','CANCELLED','FAILED')",
        )?;
        let decisions_max_rowid = one("SELECT coalesce(max(rowid),0) FROM decisions")?;
        let winners_count = one("SELECT count(*) FROM kv WHERE key>'winner:' AND key<'winner;'")?;
        let raw_fills_max_ms = newest_fill(c)?;
        let mut h = DefaultHasher::new();
        let mut q = c.prepare_cached(
            "SELECT key, value FROM kv
             WHERE key IN ('live','risk','follow','muted_accounts','deleted_accounts',
                 'watch_graph','poly_accounts','poly_names')
             ORDER BY key",
        )?;
        for row in q.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))? {
            let (k, v) = row?;
            k.hash(&mut h);
            v.hash(&mut h);
        }
        Ok(Self {
            intents_max_rowid,
            intents_terminal,
            decisions_max_rowid,
            winners_count,
            raw_fills_max_ms,
            kv_hash: h.finish(),
        })
    }
}

/// When the latest fill of a trader came, on either site. Each of the two reads one entry of
/// the index `raw_source_observed`.
fn newest_fill(c: &Connection) -> Result<i64> {
    let sql = "SELECT max((SELECT coalesce(max(observed_ms),0) FROM raw WHERE source='chain'),
                          (SELECT coalesce(max(observed_ms),0) FROM raw WHERE source='poly'))";
    Ok(c.prepare_cached(sql)?.query_row([], |r| r.get(0))?)
}
fn round_time(x: &Round) -> i64 {
    x.end.or(x.first_ms).unwrap_or(0)
}

fn followed_hint(c: &Connection, w: &Watchlist) -> Result<std::collections::BTreeSet<String>> {
    let mut list = match crate::follow::stored(c)? {
        Some(list) => list,
        None if db::flag(c, "live")? => w.live_allowlist.iter().cloned().collect(),
        None => w.signals(),
    };
    list.extend(crate::poly::followed(c)?);
    Ok(list)
}

fn leaderboard(
    c: &Connection,
    w: &Watchlist,
    names: &Names,
    all: &[Round],
    t: i64,
) -> Result<Value> {
    let bets = crate::follow::last_bets_at(c, t)?;
    let statuses = crate::follow::activity_statuses(c)?;
    let followed = followed_hint(c, w)?;
    let build = |since: Option<i64>| {
        let rows = by_leader(
            all.iter()
                .filter(|x| since.is_none_or(|from| round_time(x) >= from)),
        );
        rows.into_iter()
            .map(|(a, tally)| {
                let mut v = tally.json();
                let bet = bets.get(&a);
                let st = statuses.get(&a);
                let last = bet.and_then(crate::follow::LastBet::latest_detail);
                v["leader"] = json!(a);
                v["name"] = json!(names.of(&a));
                v["follow"] = json!(followed.contains(&a));
                v["last_bet_ms"] = json!(last.map(|(ms, _, _)| ms));
                v["last_bet_tracked"] = json!(last.and_then(|(_, _, tr)| tr));
                v["last_bet_source"] = json!(last.map(|(_, src, _)| src));
                v["activity_state"] = json!(crate::follow::activity_state(bet, st));
                v["activity_status"] = json!(st);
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
/// drawdown, equity curve, price-band breakdown, and multi-window wallet leaderboard).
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
    let live = db::flag(c, "live")?;
    let mut unredeemed = ZERO;
    let base_wei: Option<i128> = if live {
        let cash_dirty = db::flag(c, "cash_dirty")?;
        crate::orders::live_cash(c)?.and_then(|wallet| {
            let pf = crate::orders::Portfolio::load(c, cfg, t).ok()?;
            let cash = if cash_dirty { pf.cash } else { wallet };
            let open_basis = pf
                .positions
                .values()
                .filter(|x| x.qty >= MIN_SHARES)
                .try_fold(ZERO, |acc, x| acc.plus(x.basis))
                .ok()?;
            // Include settled winning payouts not yet redeemed into wallet cash so the
            // implied starting equity stays invariant before vs after on-chain redemption.
            let pending_payout = crate::orders::live_unredeemed(c, cash).ok()?;
            unredeemed = pending_payout;
            let equity_amt = cash.plus(open_basis).ok()?.plus(pending_payout).ok()?;
            let equity = i128::try_from(equity_amt.0).ok()?;
            let base = equity.saturating_sub(overall_tally.pnl);
            (base > 0).then_some(base)
        })
    } else {
        (risk.capital > ZERO)
            .then_some(i128::try_from(risk.capital.0).ok())
            .flatten()
    };
    let return_pct = if let Some(base) = base_wei
        && overall_tally.settled > 0
    {
        let pct = (overall_tally.pnl as f64 / base as f64) * 100.0;
        Some((pct * 10.0).round() / 10.0)
    } else {
        None
    };
    let roi_on_spent = overall_tally.roi();
    let all_refs = all.iter().collect::<Vec<_>>();
    Ok(json!({
        "today": today_tally.json(),
        "overall": overall_tally.json(),
        "return_pct": return_pct,
        "roi_on_spent": roi_on_spent,
        "unredeemed": short(unredeemed),
        "stats": curve_and_stats(&all_refs),
        "price_bands": price_bands_json(&all_refs),
        "rankings": leaderboard(c, w, &names, &all, t)?,
    }))
}

/// Telegram `/rank` page: my copied PnL, win rate, and ROI per wallet over 24h, 7d, and all time.
pub fn rank_page(c: &Connection, w: &Watchlist, t: i64) -> Result<String> {
    let names = Names::new(&Graph::load(c, w)?);
    let followed = followed_hint(c, w)?;
    let all = rounds(c, None)?;
    let mut s = String::from("钱包表现排行（我跟各地址的盈亏与胜率，按净盈亏排序）\n");
    if all.is_empty() {
        s.push_str("\n还没有下单的场次。");
        return Ok(s);
    }
    let windows = [
        ("近 24 小时", Some(t.saturating_sub(86_400_000)), 10usize),
        ("近 7 天", Some(t.saturating_sub(7 * 86_400_000)), 10usize),
        ("全部", None, 15usize),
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
            let tag = if followed.contains(a) {
                "[跟单中]"
            } else {
                "[已停跟]"
            };
            let roi_part = match tally.roi() {
                Some(r) => format!(
                    "（花 {} U，ROI {}{r:.1}%）",
                    short(tally.cost),
                    if r > 0.0 { "+" } else { "" }
                ),
                None if tally.cost > ZERO => format!("（花 {} U）", short(tally.cost)),
                None => String::new(),
            };
            writeln!(
                s,
                "{}. {} {tag}：{}{roi_part}",
                idx + 1,
                names.of(a),
                tally.line()
            )
            .ok();
        }
        if rows.len() > limit {
            writeln!(s, "…另有 {} 个钱包", rows.len() - limit).ok();
        }
    }
    let copied: std::collections::BTreeSet<&str> = all.iter().map(|x| x.leader.as_str()).collect();
    let silent = followed
        .iter()
        .filter(|a| !copied.contains(a.as_str()))
        .count();
    if silent > 0 {
        writeln!(s, "\n当前跟单中还有 {silent} 个地址暂未产生跟单场次。").ok();
    }
    s.push_str(
        "\n发送 /wallet 用户名或地址 查看单个钱包详情，/list 看完整跟单名单，/unfollow 取消跟单。",
    );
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
    let g = Graph::load(c, w)?;
    let names = Names::new(&g);
    let followed = crate::follow::copied(c, cfg, w)?;
    let all = rounds(c, None)?;
    let matches = find_wallets(&g, &names, &all, q);
    if matches.is_empty() {
        return Ok(format!(
            "没有找到匹配“{}”的钱包。发送 /list 查看完整跟单名单。",
            clip(q, 32)
        ));
    }
    if matches.len() > 1 {
        return Ok(choices(&g, &names, &all, &matches));
    }
    let addr = &matches[0];
    let display = names.of(addr);
    let live = db::flag(c, "live")?;
    let is_muted = crate::follow::is_muted(c, addr)?;
    let role = if is_muted {
        "已屏蔽（仍正常查询自动关联）"
    } else if followed.contains(addr) {
        if live { "实盘跟单" } else { "模拟跟单" }
    } else if g.accounts.contains_key(addr)
        || crate::poly::address_of(addr).is_some_and(|a| g.poly.contains_key(a))
    {
        "仅观察"
    } else {
        "历史跟单对象"
    };
    let cash = match crate::poly::address_of(addr) {
        Some(a) => crate::poly::cash(c, a)?,
        None => g.balances.get(addr).copied(),
    }
    .map_or_else(|| "未知".to_owned(), |n| format!("{} U", short(n)));
    let bets = crate::follow::last_bets_at(c, t)?;
    let statuses = crate::follow::activity_statuses(c)?;
    let bet = bets.get(addr);
    let act_status = statuses.get(addr);
    let latest_bet = bet.and_then(crate::follow::LastBet::latest_detail);
    let recent_bet = crate::follow::format_bet_time(t, bet, act_status);
    let predict_note = if latest_bet.is_none()
        && db::get::<bool>(c, &format!("predict_exists:{addr}"))? == Some(false)
    {
        " · Predict 无此地址"
    } else {
        ""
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
    let portfolio_line = crate::units::predict_portfolio_url(addr)
        .map(|u| format!("Predict 主页：{u}\n"))
        .unwrap_or_default();
    let bsc_line = crate::units::bscscan_address_url(addr)
        .map(|u| format!("BscScan：{u}\n"))
        .unwrap_or_default();
    let poly_line = crate::poly::profile_url(addr)
        .map(|u| format!("Polymarket 主页：{u}\n"))
        .unwrap_or_default();
    let shown = crate::poly::address_of(addr).unwrap_or(addr);
    let mut s = format!(
        "钱包详情：{display}\n{shown}\n{portfolio_line}{bsc_line}{poly_line}状态：{role}{predict_note} · 最近确认现金 {cash} · 最近投注 {recent_bet}\n"
    );
    if let Some(st) = act_status
        && (st.consecutive_failures > 0 || st.v1_ok == Some(false) || st.v2_ok == Some(false))
    {
        let fmt_ok = |ok: Option<bool>| match ok {
            Some(true) => "正常",
            Some(false) => "失败",
            None => "未查",
        };
        let err_part = st
            .last_error
            .as_deref()
            .filter(|e| !e.is_empty())
            .map(|e| format!("（{e}）"))
            .unwrap_or_default();
        s.push_str(&format!(
            "成交查询：V1 {} · V2 {} · 连续失败 {} 次{err_part}\n",
            fmt_ok(st.v1_ok),
            fmt_ok(st.v2_ok),
            st.consecutive_failures
        ));
    }
    if let Ok(mon) = crate::tier::evaluate_all(c, cfg, w, t)
        && let Some(eval) = mon.wallets.get(addr)
    {
        let mut meta = vec![eval.reason.clone()];
        if eval.state.balance_checked_ms > 0 {
            meta.push(format!(
                "余额核对 {}",
                crate::units::format_activity_bjt(t, eval.state.balance_checked_ms)
            ));
        }
        if eval.state.next_poll_ms > t {
            meta.push(format!(
                "下次补查 {}",
                crate::units::format_activity_bjt(t, eval.state.next_poll_ms)
            ));
        }
        if let Some(w_ms) = eval.state.last_wake_ms {
            meta.push(format!(
                "最近唤醒 {}",
                crate::units::format_activity_bjt(t, w_ms)
            ));
        }
        s.push_str(&format!(
            "监控分层：{} {}（{}）\n",
            eval.tier.icon(),
            eval.tier.label(),
            meta.join(" · ")
        ));
    }
    let risk = crate::risk::Risk::load(c, cfg)?;
    let rules = crate::risk::wallet_rules(c)?;
    let rule = rules.get(addr);
    let streaks = crate::risk::StreakState::load(c, t)?;
    let eff_max_order = rule
        .and_then(|r| r.max_order)
        .map(|v| v.min(risk.max_order))
        .unwrap_or(risk.max_order);
    let eff_order = match (rule.and_then(|r| r.ratio), rule.and_then(|r| r.fixed)) {
        (Some(r), _) if r > ZERO => {
            format!("按比例 ×{r}（上限 {} U，独立）", short(eff_max_order))
        }
        (_, Some(f)) if f > eff_max_order => {
            let cap_who = if rule
                .and_then(|r| r.max_order)
                .is_some_and(|m| m < risk.max_order)
            {
                "单钱包单笔上限"
            } else {
                "全局单笔上限"
            };
            format!("每单 {} U（受{cap_who}限制）", short(eff_max_order))
        }
        (_, Some(f)) => format!("每单 {} U（独立）", short(f)),
        _ if risk.ratio > ZERO => {
            let ratio = crate::risk::format_pct(risk.ratio);
            format!("按比例 × {ratio}（上限 {} U）", short(eff_max_order))
        }
        _ => format!("每单 {} U（全局）", short(risk.fixed.min(eff_max_order))),
    };
    // What is in force: a wallet's own highest price, chase and number of adds count only
    // as far as the settings for everybody allow.
    let eff_price = risk.effective_max_price_for(cfg, rule);
    let eff_streak = rule
        .and_then(|r| r.loss_streak)
        .unwrap_or(risk.wallet_loss_streak);
    let eff_cd = rule
        .and_then(|r| r.cooldown_mins)
        .unwrap_or(if risk.wallet_cooldown_mins > 0 {
            risk.wallet_cooldown_mins
        } else {
            30
        });
    let today_loss = streaks.wallet_daily_loss.get(addr).copied().unwrap_or(ZERO);
    let pf_now = crate::orders::Portfolio::load(c, cfg, t)?;
    let (_, _, pending_by_wallet) = crate::orders::pending_buy_exposure_all(c)?;
    let today_day = crate::units::beijing_day(t);
    let mut wallet_open_risk = pending_by_wallet.get(addr).copied().unwrap_or(ZERO);
    for (pk, pos) in pf_now
        .positions
        .iter()
        .filter(|(_, p)| p.qty > ZERO && p.leader == *addr)
    {
        wallet_open_risk = wallet_open_risk.plus(crate::orders::wallet_open_risk_for_day(
            c, pk, pos, today_day,
        )?)?;
    }
    let loss_line = match rule.and_then(|r| r.daily_loss) {
        Some(cap) => {
            let used = today_loss.plus(wallet_open_risk).unwrap_or(cap);
            if wallet_open_risk > ZERO {
                format!(
                    "单钱包日亏 {} + 在途/持仓风险 {} / {} U（剩 {} U）",
                    short(today_loss),
                    short(wallet_open_risk),
                    short(cap),
                    short(cap.saturating_sub(used))
                )
            } else {
                format!(
                    "单钱包日亏 {} / {} U（剩 {} U）",
                    short(today_loss),
                    short(cap),
                    short(cap.saturating_sub(used))
                )
            }
        }
        None => format!(
            "今日已亏 {} U（沿用全局上限 {} U）",
            short(today_loss),
            short(risk.loss)
        ),
    };
    let streak_desc = if eff_streak > 0 {
        format!("连亏 {eff_streak} 期冷却 {eff_cd} 分钟")
    } else {
        "连亏冷却关闭".to_owned()
    };
    let mut extra_rules: Vec<String> = vec![];
    if let Some(mm) = rule.and_then(|r| r.max_market) {
        extra_rules.push(format!("单场上限 {} U", short(mm.min(risk.max_market))));
    }
    if rule.and_then(|r| r.chase).is_some() {
        extra_rules.push(format!("追价 {}", price(risk.fixed_chase_for(cfg, rule))));
    }
    if rule.and_then(|r| r.follow_sell) == Some(false) {
        extra_rules.push("不跟卖".into());
    }
    if rule.and_then(|r| r.allow_reversal) == Some(false) {
        extra_rules.push("不反手".into());
    }
    if rule.and_then(|r| r.max_adds).is_some() {
        extra_rules.push(match risk.add_limit(rule) {
            crate::risk::AddLimit::Disabled => "禁止加仓".into(),
            crate::risk::AddLimit::Max(adds) => format!("最多加仓 {adds} 次"),
            crate::risk::AddLimit::Unlimited => "加仓不限次数".into(),
        });
    }
    let extra_suffix = if extra_rules.is_empty() {
        String::new()
    } else {
        format!(" · {}", extra_rules.join(" · "))
    };
    writeln!(
        s,
        "生效风控：{eff_order} · 最高买价 {} · {streak_desc}{extra_suffix}\n当日额度：{loss_line}",
        price(eff_price)
    )
    .ok();
    if let Some(rule) = rule {
        writeln!(s, "独立覆盖：{}", rule.describe()).ok();
    }
    let cur_losses = streaks.wallet_losses.get(addr).copied().unwrap_or(0);
    if let Some(&until) = streaks.wallet_cooldown.get(addr)
        && until > t
    {
        let left_mins = ((until - t) + 59_999) / 60_000;
        writeln!(
            s,
            "风控状态：连亏 {cur_losses} 期冷却中（剩 {left_mins} 分钟，至 {} 恢复开仓）",
            clock(until)
        )
        .ok();
    } else if cur_losses > 0 {
        writeln!(s, "风控状态：当前连亏 {cur_losses} 期").ok();
    }
    writeln!(
        s,
        "\n【战绩】（我跟该钱包的盈亏与胜率）\n近 24 小时：{}\n近 7 天：{}\n全部：{}",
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
    if tall.settled > 0 {
        let mut metrics = vec![];
        if let Some(roi) = tall.roi() {
            metrics.push(format!("ROI {}{roi:.1}%", if roi > 0.0 { "+" } else { "" }));
        }
        if let Some(w_avg) = tall.avg_win() {
            metrics.push(format!("均赢 {} U", short(w_avg)));
        }
        if let Some(l_avg) = tall.avg_loss() {
            metrics.push(format!("均亏 {} U", short(l_avg)));
        }
        if let Some(pr) = tall.payoff_ratio() {
            metrics.push(format!("盈亏比 {pr:.2}"));
        }
        if !metrics.is_empty() {
            writeln!(s, "收益质量：{}", metrics.join(" · ")).ok();
        }
    }
    if !mine.is_empty() {
        s.push_str("\n【最近场次（新的在上）】");
        for x in mine.iter().rev().take(5) {
            write!(s, "\n\n{}", text(x, &display)).ok();
        }
    }
    let today = beijing_day(t);
    let from = day_start(today);
    let to = t.saturating_add(1);
    let missed_mine = missed(c, cfg, today, from, to)?
        .into_iter()
        .filter(|m| &m.leader == addr)
        .collect::<Vec<_>>();
    if !missed_mine.is_empty() {
        s.push_str("\n\n【今天未买上】");
        for m in missed_mine.iter().take(5) {
            write!(s, "\n{}", missed_line(m, &display)).ok();
        }
    }
    let copied_today = std::collections::BTreeSet::new();
    let why_not = wallet_misses(c, cfg, from, to, &followed, &copied_today, Some(addr))?;
    if let Some(wm) = why_not.first() {
        write!(
            s,
            "\n\n【今天没跟的原因】\n{}",
            wallet_miss_line(wm, &display)
        )
        .ok();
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
           AND reason NOT IN ('未首次跨线','本波已触发过','被动买入','仅观察','等待同向确认','历史补账','重复','空批次')",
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
/// price-band performance, and why the other fills were not followed.
pub fn view(
    c: &Connection,
    cfg: &Config,
    w: &Watchlist,
    day: Option<i64>,
    t: i64,
) -> Result<Value> {
    let cfg = &crate::risk::Risk::config(c, cfg)?;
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
    let [delay_ms, poly_delay_ms] = delays(of(day));
    let followed = crate::follow::copied(c, cfg, w)?;
    let people = |rows: Vec<(String, Tally)>| {
        rows.into_iter()
            .map(|(a, x)| {
                let mut v = x.json();
                v["leader"] = json!(a);
                v["name"] = json!(names.of(&a));
                v["follow"] = json!(followed.contains(&a));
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
    let day_from = day_start(day);
    let day_to = day_start(day + 1).min(t.saturating_add(1));
    let missed_buys = missed(c, cfg, day, day_from, day_to)?;
    let day_refs = of(day).collect::<Vec<_>>();
    let by_market_rows = summarize_missed_by_market(&missed_buys, &day_refs);
    let (missed_buckets, granular_reasons) = compute_missed_buckets_and_diags(
        c,
        day_from,
        day_to,
        &missed_buys,
        &by_market_rows,
        &day_refs,
    )?;
    let missed_by_market: Vec<Value> = by_market_rows
        .into_iter()
        .take(30)
        .map(|row| {
            json!({
                "market": row.market,
                "window": row.window,
                "filled_rounds": row.filled_rounds,
                "filled_buys": row.filled_buys,
                "missed_total": row.missed_total,
                "order_unfilled": row.order_unfilled,
                "latest_ms": row.latest_ms,
                "causes": row.causes.into_iter().map(|(reason, count)| json!({"reason": reason, "count": count})).collect::<Vec<_>>(),
            })
        })
        .collect();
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
                "detail": x.detail,
                "count": x.count,
                "leader_price": x.leader_price,
                "limit": x.limit,
            })
        })
        .collect::<Vec<_>>();
    let e = events(c, day_from, day_to)?;
    let skip = e.controls.len().saturating_sub(CONTROLS_SHOWN);
    let all_refs = all.iter().collect::<Vec<_>>();
    Ok(json!({
        "live": db::flag(c, "live")?,
        "day": date(day), "today": date(today),
        "days": days.iter().map(|d| date(*d)).collect::<Vec<_>>(),
        "summary": tally.json(),
        "delay_ms": delay_ms,
        "poly_delay_ms": poly_delay_ms,
        "rounds": list,
        "missed": missed_rows,
        "missed_total": missed_total,
        "missed_by_market": missed_by_market,
        "missed_summary_buckets": missed_buckets.json(),
        "granular_reasons": granular_reasons.into_iter().map(|(code, cn, count)| json!({"code": code, "reason": cn, "count": count})).collect::<Vec<_>>(),
        "leaders": people(by_leader(of(day))),
        "overall": total.json(),
        "overall_leaders": people(by_leader(all.iter())),
        "stats": curve_and_stats(&all_refs),
        "day_stats": curve_and_stats(&day_refs),
        "price_bands": price_bands_json(&all_refs),
        "day_price_bands": price_bands_json(&day_refs),
        "rankings": leaderboard(c, w, &names, &all, t)?,
        "fills": f.all, "followed": f.followed,
        "reasons": f.skipped.into_iter().map(|(r, n)| json!({"reason": r, "count": n})).collect::<Vec<_>>(),
        // What holds opening back now, whichever day is shown.
        "now": now_lines(c, cfg, t)?,
        "controls": e.controls.iter().skip(skip).map(|(at, what)| json!({"time_ms": at, "text": what})).collect::<Vec<_>>(),
        "controls_total": e.controls.len(),
        "frozen": e.frozen.iter().map(|(why, n, at, market)| json!({"reason": why, "count": n, "last_ms": at, "market": market})).collect::<Vec<_>>(),
    }))
}

#[derive(Default)]
struct MissedSummaryBuckets {
    fully_missed_markets: usize,
    first_missed_then_filled: usize,
    ordered_zero_fill: usize,
    same_dir_addon_blocked: usize,
    risk_blocked: usize,
    precision_boundary_hits: usize,
}

impl MissedSummaryBuckets {
    fn json(&self) -> Value {
        json!({
            "fully_missed_markets": self.fully_missed_markets,
            "first_missed_then_filled": self.first_missed_then_filled,
            "ordered_zero_fill": self.ordered_zero_fill,
            "same_dir_addon_blocked": self.same_dir_addon_blocked,
            "risk_blocked": self.risk_blocked,
            "precision_boundary_hits": self.precision_boundary_hits,
        })
    }
}

fn is_addon_cause(code: &str) -> bool {
    matches!(
        code,
        "SAME_DIR_ADDON_DISABLED"
            | "SAME_DIR_ADDON_CAP"
            | "SPLIT_ORDER_HASH_DEDUP"
            | "ADDON_MIN_INTERVAL"
            | "ADDON_CUTOFF"
            | "ADDON_COST_GUARD"
    )
}

/// Whether a buy went by because a limit turned it away: by the code kept with the decision,
/// or by its reason where there is no code. The one list of these, also for the study.
pub(crate) fn is_risk_cause(code: &str, raw_reason: &str) -> bool {
    if !code.is_empty() {
        return code.starts_with("RISK_")
            || matches!(
                code,
                "WALLET_COOLDOWN"
                    | "CASH_INSUFFICIENT"
                    | "MAX_ORDER_CAP"
                    | "MAX_MARKET_CAP"
                    | "MAX_MARKETS_CAP"
                    | "DAILY_LOSS_CAP"
                    | "TOTAL_LOSS_CAP"
                    | "ZERO_BUDGET"
                    | "WALLET_MARKET_CAP"
                    | "WALLET_MAX_OPEN_COST"
                    | "WALLET_DAILY_CAP"
                    | "DAILY_LOSS_LIMIT"
                    | "WALLET_DAILY_LOSS"
                    | "INSUFFICIENT_CASH"
                    | "MAX_MARKETS"
                    | "MARKET_CAP"
                    | "ORDER_CAP"
            );
    }
    matches!(
        raw_reason,
        "资金或风控限额"
            | "钱包连亏冷却中"
            | "余额不足"
            | "钱包余额不足"
            | "策略现金不足"
            | "单笔金额超限"
            | "单场累计已满"
            | "同时持仓已满"
            | "当日亏损额度不足"
            | TOTAL_LOSS_SPENT
            | "单钱包日亏损已满"
            | "单钱包单场累计已满"
            | crate::orders::WALLET_OPEN_FULL
            | "下单金额为 0"
            | "超过余额比例上限"
    )
}

type GranularReasonRow = (String, String, usize);

/// Computes the 4-bucket missed summary + granular cause-code breakdown from `kv["diag:{id}"]`
/// and `decisions` for a Beijing day window.
///
/// BUG 28: `first_missed_then_filled` counts a market ONLY when at least one `(market, wallet)` had
/// a genuine non-addon missed BUY strictly BEFORE that same `(market, wallet)`'s earliest filled
/// BUY (`earliest_miss_ms < earliest_fill_ms`), never misclassifying post-fill add-on blocks or
/// second-wallet deduplication blocks as "missed first then filled".
fn compute_missed_buckets_and_diags(
    c: &Connection,
    from: i64,
    to: i64,
    missed_buys: &[Missed],
    by_market: &[MarketMissSummary],
    day_rounds: &[&Round],
) -> Result<(MissedSummaryBuckets, Vec<GranularReasonRow>)> {
    let mut b = MissedSummaryBuckets::default();
    for x in missed_buys {
        if x.kind == "order" {
            b.ordered_zero_fill += x.count;
        }
    }
    let mut first_fill_by_mw: HashMap<(String, String), i64> = HashMap::new();
    {
        let mut fq = c.prepare_cached(
            "SELECT d.market, d.wallet, MIN(d.observed_ms)
             FROM decisions d
             JOIN intents i ON i.hash = d.intent
             WHERE d.side = 'BUY' AND d.observed_ms >= ?1 AND d.observed_ms < ?2
               AND i.status IN ('FILLED', 'PARTIAL_CANCELLED')
             GROUP BY d.market, d.wallet",
        )?;
        let mut frows = fq.query([from, to])?;
        while let Some(r) = frows.next()? {
            let mkt: String = r.get(0)?;
            let wal: String = r.get(1)?;
            let ms: i64 = r.get(2)?;
            first_fill_by_mw
                .entry((mkt, wal))
                .and_modify(|cur| *cur = (*cur).min(ms))
                .or_insert(ms);
        }
    }
    for r in day_rounds {
        if r.buys > 0
            && let Some(ms) = r.first_ms
        {
            first_fill_by_mw
                .entry((r.market.clone(), r.leader.clone()))
                .and_modify(|cur| *cur = (*cur).min(ms))
                .or_insert(ms);
        }
    }

    let mut earliest_miss_by_mw: HashMap<(String, String), i64> = HashMap::new();
    {
        let mut oq = c.prepare_cached(
            "SELECT d.market, d.wallet, MIN(COALESCE(d.observed_ms, d.decided_ms))
             FROM intents i
             JOIN decisions d ON d.id = i.source
             WHERE d.side = 'BUY' AND i.status IN ('CANCELLED', 'FAILED')
               AND d.observed_ms >= ?1 AND d.observed_ms < ?2
             GROUP BY d.market, d.wallet",
        )?;
        let mut orows = oq.query([from, to])?;
        while let Some(r) = orows.next()? {
            let mkt: String = r.get(0)?;
            let wal: String = r.get(1)?;
            let ms: i64 = r.get(2)?;
            earliest_miss_by_mw
                .entry((mkt, wal))
                .and_modify(|cur| *cur = (*cur).min(ms))
                .or_insert(ms);
        }
    }

    let mut counts: HashMap<(String, String), usize> = HashMap::new();
    let mut q = c.prepare_cached(
        "SELECT d.market, d.wallet, d.observed_ms, d.reason, n.detail, k.value
         FROM decisions d
         LEFT JOIN decision_notes n ON n.id = d.id
         LEFT JOIN kv k ON k.key = 'diag:' || d.id
         WHERE d.history = 0 AND d.side = 'BUY' AND d.intent IS NULL
           AND d.observed_ms >= ? AND d.observed_ms < ?",
    )?;
    let mut rows = q.query([from, to])?;
    while let Some(r) = rows.next()? {
        let market: String = r.get(0)?;
        let wallet: String = r.get(1)?;
        let obs_ms: i64 = r.get(2)?;
        let raw_reason: String = r.get(3)?;
        let detail: Option<String> = r.get(4)?;
        let diag_json: Option<String> = r.get(5)?;
        let diag = diag_json
            .as_deref()
            .and_then(|s| serde_json::from_str::<crate::engine::DecisionDiag>(s).ok());
        let mut addon_block = false;
        let mut record_miss_time = false;
        if let Some(d) = diag {
            if d.precision_boundary_hit {
                b.precision_boundary_hits += 1;
            }
            if is_addon_cause(&d.cause_code) {
                b.same_dir_addon_blocked += 1;
                addon_block = true;
            } else if is_risk_cause(&d.cause_code, &raw_reason) {
                b.risk_blocked += 1;
            }
            if !addon_block && !is_routine_buy_skip(&raw_reason) {
                record_miss_time = true;
            }
            *counts.entry((d.cause_code, d.cause_cn)).or_default() += 1;
        } else if !is_routine_buy_skip(&raw_reason) {
            if raw_reason == "集群去重或反手次数已满"
                && detail.as_deref().is_some_and(|s| {
                    s.contains("同方向") || s.contains("加仓") || s.contains("拆分")
                })
            {
                b.same_dir_addon_blocked += 1;
                addon_block = true;
            } else if is_risk_cause("", &raw_reason) {
                b.risk_blocked += 1;
            }
            if !addon_block {
                record_miss_time = true;
            }
        }
        if record_miss_time {
            earliest_miss_by_mw
                .entry((market, wallet))
                .and_modify(|cur| *cur = (*cur).min(obs_ms))
                .or_insert(obs_ms);
        }
    }
    for m in by_market {
        if m.missed_total > 0 {
            if m.filled_rounds == 0 {
                b.fully_missed_markets += 1;
            } else {
                let had_prior_miss = first_fill_by_mw.iter().any(|((mkt, wal), &fill_ms)| {
                    mkt == &m.market
                        && earliest_miss_by_mw
                            .get(&(mkt.clone(), wal.clone()))
                            .is_some_and(|&miss_ms| miss_ms < fill_ms)
                });
                if had_prior_miss {
                    b.first_missed_then_filled += 1;
                }
            }
        }
    }
    let mut granular: Vec<(String, String, usize)> = counts
        .into_iter()
        .map(|((code, cn), n)| (code, cn, n))
        .collect();
    granular.sort_by(|a, b| b.2.cmp(&a.2).then_with(|| a.0.cmp(&b.0)));
    Ok((b, granular))
}

/// Telegram `/pnl` focused PnL summary: today, 7d, all-time win rate, ROI, payoff ratio,
/// max drawdown, current streak, and top wallets.
pub fn pnl_page(c: &Connection, cfg: &Config, w: &Watchlist, t: i64) -> Result<String> {
    let ov = overview_summary(c, cfg, w, t)?;
    let today = &ov["today"];
    let overall = &ov["overall"];
    let stats = &ov["stats"];
    let mut s = String::from("收益与胜率概览\n");
    let fmt_tally = |label: &str, v: &Value| -> String {
        let rounds = v["rounds"].as_u64().unwrap_or(0);
        if rounds == 0 {
            return format!("【{label}】暂无下单场次");
        }
        let wins = v["wins"].as_u64().unwrap_or(0);
        let losses = v["losses"].as_u64().unwrap_or(0);
        // BUG 29: `Tally::json()` serializes `"waiting"` and `"roi"` (not `"open"` / `"roi_pct"`).
        let open = v["waiting"]
            .as_u64()
            .or_else(|| v["open"].as_u64())
            .unwrap_or(0);
        let pnl = v["pnl"].as_str().unwrap_or("0");
        let cost = v["cost"].as_str().unwrap_or("0");
        let wr = v["win_rate"]
            .as_u64()
            .map_or_else(|| "待结算".to_owned(), |r| format!("{r}%"));
        let mut line = format!(
            "【{label}】{rounds} 期，赢 {wins} 输 {losses}{}，胜率 {wr}，盈亏 {pnl} U（共花 {cost} U",
            if open > 0 {
                format!("（未结算 {open}）")
            } else {
                String::new()
            }
        );
        if let Some(roi) = v["roi"].as_f64().or_else(|| v["roi_pct"].as_f64()) {
            write!(line, "，ROI {}{roi:.1}%", if roi > 0.0 { "+" } else { "" }).ok();
        }
        line.push(')');
        line
    };
    writeln!(s, "\n{}", fmt_tally("今天", today)).ok();
    writeln!(s, "{}", fmt_tally("累计", overall)).ok();
    let mut quality = vec![];
    if let Some(w_avg) = overall["avg_win"].as_str() {
        quality.push(format!("均赢 {w_avg} U"));
    }
    if let Some(l_avg) = overall["avg_loss"].as_str() {
        quality.push(format!("均亏 {l_avg} U"));
    }
    if let Some(pr) = overall["payoff_ratio"].as_f64() {
        quality.push(format!("盈亏比 {pr:.2}"));
    }
    if let Some(dd) = stats["max_drawdown"].as_str()
        && dd != "0"
    {
        quality.push(format!("最大回撤 {dd} U"));
    }
    if let Some(st) = stats["current_streak"].as_i64()
        && st != 0
    {
        quality.push(if st > 0 {
            format!("当前连赢 {st} 期")
        } else {
            format!("当前连亏 {} 期", -st)
        });
    }
    if !quality.is_empty() {
        writeln!(s, "质量：{}", quality.join(" · ")).ok();
    }
    if let Some(unred) = ov["unredeemed"].as_str()
        && unred != "0"
    {
        writeln!(s, "待兑付赢单：约 {unred} U").ok();
    }
    if let Some(rows) = ov["rankings"]["all"].as_array()
        && !rows.is_empty()
    {
        s.push_str("\n【按跟单对象（前 5）】");
        for row in rows.iter().take(5) {
            let name = row["name"].as_str().unwrap_or("-");
            let pnl = row["pnl"].as_str().unwrap_or("0");
            let wins = row["wins"].as_u64().unwrap_or(0);
            let losses = row["losses"].as_u64().unwrap_or(0);
            let wr = row["win_rate"]
                .as_u64()
                .map_or_else(|| "待结算".to_owned(), |r| format!("{r}%"));
            writeln!(
                s,
                "\n{name}：赢 {wins} 输 {losses}（胜率 {wr}），盈亏 {pnl} U"
            )
            .ok();
        }
    }
    s.push_str("\n\n发 /review 看逐期复盘，/rank 看 24h/7d/全周期排行，/quality 看交易质量分析。");
    Ok(s.trim_end().to_owned())
}

struct MarketMissSummary {
    market: String,
    window: String,
    /// Followed accounts with a buy of ours that filled in this market.
    filled_rounds: usize,
    /// Buy orders of ours that filled in this market, which is what a reader counts.
    filled_buys: usize,
    missed_total: usize,
    order_unfilled: usize,
    latest_ms: i64,
    causes: Vec<(String, usize)>,
}

fn summarize_missed_by_market(
    missed_buys: &[Missed],
    day_rounds: &[&Round],
) -> Vec<MarketMissSummary> {
    let mut filled_by_market: HashMap<&str, (usize, usize)> = HashMap::new();
    for r in day_rounds {
        let e = filled_by_market.entry(r.market.as_str()).or_default();
        *e = (e.0 + 1, e.1 + r.buys);
    }
    struct Acc {
        window: String,
        missed_total: usize,
        order_unfilled: usize,
        latest_ms: i64,
        causes: BTreeMap<String, usize>,
    }
    let mut by_market: HashMap<String, Acc> = HashMap::new();
    for x in missed_buys {
        let e = by_market.entry(x.market.clone()).or_insert_with(|| Acc {
            window: x.window.clone(),
            missed_total: 0,
            order_unfilled: 0,
            latest_ms: x.time_ms,
            causes: BTreeMap::new(),
        });
        e.missed_total += x.count;
        if x.kind == "order" {
            e.order_unfilled += x.count;
        }
        if x.time_ms > e.latest_ms {
            e.latest_ms = x.time_ms;
        }
        *e.causes.entry(x.reason.clone()).or_default() += x.count;
    }
    let mut out: Vec<MarketMissSummary> = by_market
        .into_iter()
        .map(|(market, acc)| {
            let mut causes: Vec<(String, usize)> = acc.causes.into_iter().collect();
            causes.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
            let (filled_rounds, filled_buys) = filled_by_market
                .get(market.as_str())
                .copied()
                .unwrap_or_default();
            MarketMissSummary {
                market,
                window: acc.window,
                filled_rounds,
                filled_buys,
                missed_total: acc.missed_total,
                order_unfilled: acc.order_unfilled,
                latest_ms: acc.latest_ms,
                causes,
            }
        })
        .collect();
    out.sort_by(|a, b| {
        b.latest_ms
            .cmp(&a.latest_ms)
            .then_with(|| b.market.cmp(&a.market))
    });
    out
}

#[derive(Default)]
struct TargetMarketAcc {
    cost: Amount,
    proceeds: Amount,
    held: [Amount; 2],
    fills: usize,
    incomplete_cost: bool,
}

#[derive(Clone, Default)]
struct TargetWalletAcc {
    rounds: usize,
    incomplete_rounds: usize,
    wins: usize,
    losses: usize,
    pnl_wei: i128,
    cost: Amount,
    per_market: HashMap<String, i128>,
}

/// Process-local memoized target-wallet raw PnL built from the traders' settled fills in
/// `raw`, keyed by `(winners_count, raw_fills_max_ms)` so repeated quality refreshes never
/// re-scan and re-decode the entire `raw` table on multi-gigabyte databases.
#[derive(Clone, Default)]
pub struct RawTargetPnlCache {
    winners_count: usize,
    raw_fills_max_ms: i64,
    target_wallets: HashMap<String, TargetWalletAcc>,
}

fn fill_canonical_order(f: &crate::protocol::Fill) -> (u64, u64, usize, &str) {
    let sub =
        f.id.rsplit_once(":m")
            .and_then(|(_, n)| n.parse::<usize>().ok())
            .map_or(0, |k| k + 1);
    (f.block, f.index, sub, f.id.as_str())
}

#[derive(Default)]
struct SideExecAcc {
    submitted: usize,
    filled: usize,
    partial: usize,
    unfilled: usize,
    slip_sum_cents: f64,
    slip_n: usize,
    fee_wei: u128,
}
impl SideExecAcc {
    fn json(&self) -> Value {
        let rate = (self.submitted > 0).then(|| {
            ((self.filled + self.partial) as f64 * 1000.0 / self.submitted as f64).round() / 10.0
        });
        let avg_slip = (self.slip_n > 0)
            .then(|| (self.slip_sum_cents * 100.0 / self.slip_n as f64).round() / 100.0);
        json!({
            "submitted": self.submitted,
            "filled": self.filled,
            "partial": self.partial,
            "unfilled": self.unfilled,
            "fill_rate_pct": rate,
            "avg_slippage_cents": avg_slip,
            "fee_u": short(Amount(self.fee_wei)),
        })
    }
}

#[derive(Default)]
struct BucketAcc {
    rounds: usize,
    settled: usize,
    wins: usize,
    losses: usize,
    pnl_wei: i128,
    cost: Amount,
}
impl BucketAcc {
    fn add(&mut self, r: &Round) {
        self.rounds += 1;
        if let Ok(c) = self.cost.plus(r.cost) {
            self.cost = c;
        }
        if !r.open
            && let Some(p) = r.pnl()
        {
            self.settled += 1;
            self.pnl_wei += p;
            if p > 0 {
                self.wins += 1;
            } else if p < 0 {
                self.losses += 1;
            }
        }
    }
    fn json(&self, label: &str) -> Value {
        let win_rate = (self.settled > 0)
            .then(|| (self.wins as f64 * 1000.0 / self.settled as f64).round() / 10.0);
        json!({
            "label": label,
            "rounds": self.rounds,
            "settled": self.settled,
            "wins": self.wins,
            "losses": self.losses,
            "win_rate_pct": win_rate,
            "pnl_u": money(self.pnl_wei),
            "cost_u": short(self.cost),
        })
    }
}

fn amount_to_cents(a: Amount) -> f64 {
    // 1 USDT = 10^18 wei = 100 cents => 1 cent = 10^16 wei.
    (a.0 as f64 / 1e16 * 100.0).round() / 100.0
}

fn intent_fee_usdt_wei(i: &Intent) -> u128 {
    let f = &i.filled;
    if f.qty == ZERO {
        return 0;
    }
    match i.side {
        Side::Sell => f.fee_asset.0,
        Side::Buy if i.fee_in_cash => f.fee_asset.0,
        Side::Buy => {
            // LEGACY buy fee is deducted in shares; value it at the actual execution price.
            if let Ok(avg) = f.cash.ratio(ONE, f.qty)
                && let Ok(u) = f.fee_asset.cost(avg)
            {
                u.0
            } else {
                i.expected.fee.0
            }
        }
    }
}

fn signed_slippage_cents(side: Side, leader: Amount, ours: Amount) -> f64 {
    // Positive = worse execution for us (paid higher on BUY, received lower on SELL).
    let diff = match side {
        Side::Buy => ours.0 as f64 - leader.0 as f64,
        Side::Sell => leader.0 as f64 - ours.0 as f64,
    };
    diff / 1e16
}

fn delay_bucket(ms: Option<i64>) -> &'static str {
    match ms {
        None => "未知",
        Some(v) if v < 100 => "<100ms",
        Some(v) if v < 300 => "100–300ms",
        Some(v) if v < 1000 => "300–1000ms",
        Some(_) => ">1000ms",
    }
}

fn chase_bucket(slip_cents: Option<f64>) -> &'static str {
    match slip_cents {
        None => "未知",
        Some(c) if c <= 0.0 => "≤0¢（更优/持平）",
        Some(c) if c <= 0.5 => "0–0.5¢",
        Some(c) if c <= 1.0 => "0.5–1¢",
        Some(c) if c <= 2.0 => "1–2¢",
        Some(_) => ">2¢",
    }
}

fn time_bucket_bjt(ms: Option<i64>) -> &'static str {
    let Some(ms) = ms else {
        return "未知";
    };
    let hour = ((ms + 28_800_000).rem_euclid(86_400_000)) / 3_600_000;
    match hour {
        0..=5 => "00:00–06:00",
        6..=11 => "06:00–12:00",
        12..=17 => "12:00–18:00",
        _ => "18:00–24:00",
    }
}

fn load_full_markets(c: &Connection) -> Result<HashMap<String, crate::protocol::Market>> {
    let mut out = HashMap::new();
    let mut q = c.prepare_cached(
        "SELECT substr(key,13),value FROM kv WHERE key>'market_meta:' AND key<'market_meta;'",
    )?;
    for row in q.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))? {
        let (id, raw) = row?;
        if let Ok(m) = serde_json::from_str::<crate::protocol::Market>(&raw) {
            out.insert(id, m);
        }
    }
    Ok(out)
}

/// Comprehensive copy-trading quality and profitability attribution report:
/// compares target raw performance against our copied execution across wallets, markets,
/// directions, Beijing time windows, latency buckets, and slippage/chase buckets, and
/// explicitly diagnoses cases where the target profited while our copy lost.
pub fn quality_report(c: &Connection, cfg: &Config, w: &Watchlist, t: i64) -> Result<Value> {
    quality_report_cached(c, cfg, w, t, None)
}

/// Like [`quality_report`], reusing a caller-owned [`RawTargetPnlCache`] when settled markets
/// and the traders' fills have not changed, and computing `wallet_baselines` in the same
/// single `decisions` pass without reloading `Graph`, `follow`, or `rounds`.
pub fn quality_report_cached(
    c: &Connection,
    cfg: &Config,
    w: &Watchlist,
    t: i64,
    raw_cache: Option<&mut Option<RawTargetPnlCache>>,
) -> Result<Value> {
    let cfg = &crate::risk::Risk::config(c, cfg)?;
    let names = Names::new(&Graph::load(c, w)?);
    let followed = crate::follow::copied(c, cfg, w)?;
    let all_rounds = rounds(c, None)?;
    let winners = load_winners(c)?;
    let raw_fills_max_ms = newest_fill(c)?;

    // 1. Reconstruct each target wallet's raw settled PnL from its recorded `raw` fills.
    // Reuse memoized settled PnL when `(winners.len(), raw_fills_max_ms)` is unchanged.
    let cached_target_wallets = raw_cache.as_ref().and_then(|slot| {
        slot.as_ref()
            .filter(|hit| {
                hit.winners_count == winners.len() && hit.raw_fills_max_ms == raw_fills_max_ms
            })
            .map(|hit| hit.target_wallets.clone())
    });
    let target_wallets: HashMap<String, TargetWalletAcc> = match cached_target_wallets {
        Some(hit) => hit,
        None => {
            let markets = load_full_markets(c)?;
            // Collect fills per `(wallet, market)` first and sort strictly in canonical on-chain
            // order `(block, log_index, sub_index)` before folding inventory so tx-hash ordering can
            // never reorder a SELL ahead of its BUY (R24/A2).
            let mut fills_by_wm: HashMap<(String, String), Vec<crate::protocol::Fill>> =
                HashMap::new();
            if !markets.is_empty() && !winners.is_empty() {
                let mut by_exchange_token: HashMap<(String, String), &crate::protocol::Market> =
                    HashMap::new();
                for (id, m) in &markets {
                    if winners.contains_key(id) {
                        let ex = m.exchange.to_ascii_lowercase();
                        for tok in m.tokens.keys() {
                            by_exchange_token.insert((ex.clone(), tok.clone()), m);
                        }
                    }
                }
                if !by_exchange_token.is_empty() {
                    let mut q =
                        c.prepare_cached("SELECT id, payload FROM raw WHERE source='chain'")?;
                    let mut rows = q.query([])?;
                    while let Some(r) = rows.next()? {
                        let raw_id = r.get_ref(0)?.as_str()?;
                        let Ok(log) =
                            serde_json::from_str::<crate::protocol::Log>(r.get_ref(1)?.as_str()?)
                        else {
                            continue;
                        };
                        let ex = log.address.to_ascii_lowercase();
                        let matched_fill = if log.is_orders_matched() {
                            let Ok(base_id) = log.id() else { continue };
                            let Ok(raw_fills) = log.raw_orders_matched() else {
                                continue;
                            };
                            // Find the exact sub-fill index corresponding to `raw_id`.
                            let sub_idx = if raw_id == base_id {
                                Some(0usize)
                            } else {
                                raw_id
                                    .strip_prefix(&base_id)
                                    .and_then(|s| s.strip_prefix(":m"))
                                    .and_then(|n| n.parse::<usize>().ok())
                                    .map(|k| k + 1)
                            };
                            let Some(idx) = sub_idx else { continue };
                            let Some(rf) = raw_fills.get(idx) else {
                                continue;
                            };
                            let Some(&m) = by_exchange_token.get(&(ex, rf.2.clone())) else {
                                continue;
                            };
                            log.decode_all(m)
                                .ok()
                                .and_then(|list| list.into_iter().find(|f| f.id == raw_id))
                                .map(|f| (m, f))
                        } else {
                            let Ok((tok, _)) = log.asset() else { continue };
                            let Some(&m) = by_exchange_token.get(&(ex, tok)) else {
                                continue;
                            };
                            log.decode(m)
                                .ok()
                                .filter(|f| f.id == raw_id)
                                .map(|f| (m, f))
                        };
                        let Some((m, f)) = matched_fill else {
                            continue;
                        };
                        fills_by_wm
                            .entry((f.wallet.clone(), m.id.clone()))
                            .or_default()
                            .push(f);
                    }
                }
            }
            // Bets on Polymarket, as they would have ended on Predict. No block orders them:
            // the time does, and of one second the buys come first.
            if !winners.is_empty() {
                let mut q = c.prepare_cached("SELECT payload FROM raw WHERE source='poly'")?;
                let mut rows = q.query([])?;
                while let Some(r) = rows.next()? {
                    let fill =
                        serde_json::from_str::<crate::protocol::Fill>(r.get_ref(0)?.as_str()?);
                    let Some(mut f) = fill.ok().filter(|f| winners.contains_key(&f.market)) else {
                        continue;
                    };
                    (f.block, f.index) = (f.time.max(0) as u64, u64::from(f.side == Side::Sell));
                    let key = (f.wallet.clone(), f.market.clone());
                    fills_by_wm.entry(key).or_default().push(f);
                }
            }
            let mut computed: HashMap<String, TargetWalletAcc> = HashMap::new();
            for ((wallet, market), mut fills) in fills_by_wm {
                let Some(&winner) = winners.get(&market) else {
                    continue;
                };
                fills.sort_by(|a, b| fill_canonical_order(a).cmp(&fill_canonical_order(b)));
                let mut acc = TargetMarketAcc::default();
                for f in fills {
                    acc.fills += 1;
                    match f.side {
                        Side::Buy => {
                            let cash_cost = if f.fee_in_cash {
                                f.cash.plus(f.fee).unwrap_or(f.cash)
                            } else {
                                f.cash
                            };
                            acc.cost = acc.cost.plus(cash_cost).unwrap_or(acc.cost);
                            let idx = side(f.dir);
                            let net_shares = f.net_buy_shares().unwrap_or(f.qty);
                            acc.held[idx] = acc.held[idx].plus(net_shares).unwrap_or(acc.held[idx]);
                        }
                        Side::Sell => {
                            let net = f.cash.saturating_sub(f.fee);
                            acc.proceeds = acc.proceeds.plus(net).unwrap_or(acc.proceeds);
                            let idx = side(f.dir);
                            if f.qty > acc.held[idx] {
                                // Missing opening cost basis (e.g., split/transfer or pre-recording fill).
                                acc.incomplete_cost = true;
                            }
                            acc.held[idx] = acc.held[idx].saturating_sub(f.qty);
                        }
                    }
                }
                if acc.cost == ZERO && acc.proceeds == ZERO {
                    continue;
                }
                let tw = computed.entry(wallet).or_default();
                if acc.incomplete_cost {
                    tw.incomplete_rounds += 1;
                    continue;
                }
                let payout = acc.held[side(winner)];
                let pnl = wei(acc.proceeds) + wei(payout) - wei(acc.cost);
                tw.rounds += 1;
                tw.pnl_wei += pnl;
                tw.cost = tw.cost.plus(acc.cost).unwrap_or(tw.cost);
                if pnl > 0 {
                    tw.wins += 1;
                } else if pnl < 0 {
                    tw.losses += 1;
                }
                tw.per_market.insert(market, pnl);
            }
            if let Some(slot) = raw_cache {
                *slot = Some(RawTargetPnlCache {
                    winners_count: winners.len(),
                    raw_fills_max_ms,
                    target_wallets: computed.clone(),
                });
            }
            computed
        }
    };

    // 2. Scan all intents for BUY/SELL execution quality, slippage, and fee drag.
    let mut buy_exec = SideExecAcc::default();
    let mut sell_exec = SideExecAcc::default();
    let mut wallet_slip: HashMap<String, (f64, usize)> = HashMap::new();
    let mut wallet_fee: HashMap<String, u128> = HashMap::new();
    let mut wallet_intents: HashMap<String, (usize, usize)> = HashMap::new(); // (submitted, filled_any)
    let mut market_entry_limit: HashMap<(String, String), Amount> = HashMap::new();
    let mut market_fee_wei: HashMap<(String, String), u128> = HashMap::new();
    {
        let mut q = c.prepare_cached("SELECT status,data FROM intents ORDER BY rowid")?;
        let mut rows = q.query([])?;
        while let Some(r) = rows.next()? {
            let status: String = r.get(0)?;
            let Ok(i) = serde_json::from_str::<Intent>(r.get_ref(1)?.as_str()?) else {
                continue;
            };
            let exec = match i.side {
                Side::Buy => &mut buy_exec,
                Side::Sell => &mut sell_exec,
            };
            exec.submitted += 1;
            let wi = wallet_intents.entry(i.leader.clone()).or_default();
            wi.0 += 1;
            if i.side == Side::Buy {
                market_entry_limit
                    .entry((i.market.clone(), i.leader.clone()))
                    .or_insert(i.limit);
            }
            let filled_any = i.filled.qty > ZERO;
            if filled_any {
                wi.1 += 1;
                if status == "PARTIAL_CANCELLED" {
                    exec.partial += 1;
                } else {
                    exec.filled += 1;
                }
                let fee_u = intent_fee_usdt_wei(&i);
                exec.fee_wei = exec.fee_wei.saturating_add(fee_u);
                *wallet_fee.entry(i.leader.clone()).or_default() += fee_u;
                *market_fee_wei
                    .entry((i.market.clone(), i.leader.clone()))
                    .or_default() += fee_u;
                if let Ok(avg) = i.filled.cash.ratio(ONE, i.filled.qty) {
                    let slip = signed_slippage_cents(i.side, i.vwap, avg);
                    exec.slip_sum_cents += slip;
                    exec.slip_n += 1;
                    let ws = wallet_slip.entry(i.leader.clone()).or_default();
                    ws.0 += slip;
                    ws.1 += 1;
                }
            } else if matches!(status.as_str(), "CANCELLED" | "FAILED") {
                exec.unfilled += 1;
            }
        }
    }

    // 3. Single-pass scan over realtime decisions for BOTH signal funnel AND 7d/30d wallet baselines.
    // Keep BUY and SELL denominators strictly separate so SELL exits never dilute BUY miss rate (R25/A3).
    #[derive(Default)]
    struct FunnelAcc {
        realtime: usize,
        buy_copied: usize,
        buy_missed: usize,
        sell_copied: usize,
        sell_missed: usize,
        skipped: usize,
        reasons: BTreeMap<String, u64>,
    }
    let mut global_funnel = FunnelAcc::default();
    let mut wallet_funnel: HashMap<String, FunnelAcc> = HashMap::new();
    let mut baseline_map: BTreeMap<String, BaselineAcc> = BTreeMap::new();
    let from_7d = t.saturating_sub(7 * 86_400_000);
    let from_30d = t.saturating_sub(30 * 86_400_000);
    // What 未跟排查 does not list as missed is no miss here either. This list was a shorter
    // one of its own: a sale that went with the next one, a small one kept until it is worth
    // an order, and one that the trader bought back all counted as sales we had missed.
    // A sale in the exit queue has no result yet.
    let is_benign_skip = |r: &str| {
        is_routine_buy_skip(r)
            || is_routine_sell_skip(r)
            || matches!(r, "无对应持仓" | "等待退出排队")
    };
    {
        let mut q = c.prepare_cached(
            "SELECT wallet,market,side,reason,intent,decided_ms FROM decisions WHERE history=0",
        )?;
        let mut rows = q.query([])?;
        while let Some(r) = rows.next()? {
            let wallet: String = r.get(0)?;
            let market: String = r.get(1)?;
            let side_s: String = r.get(2)?;
            let reason: String = r.get(3)?;
            let intent: Option<String> = r.get(4)?;
            let ms: i64 = r.get(5)?;
            if ms >= from_30d {
                let b = baseline_map.entry(wallet.clone()).or_default();
                b.d30_signals += 1;
                if side_s == "BUY" {
                    b.d30_buys += 1;
                }
                if intent.is_some() {
                    b.d30_copied += 1;
                }
                b.d30_markets.insert(market.clone());
                if ms >= from_7d {
                    b.d7_signals += 1;
                    if side_s == "BUY" {
                        b.d7_buys += 1;
                    }
                    if intent.is_some() {
                        b.d7_copied += 1;
                    }
                    b.d7_markets.insert(market);
                }
            }
            for f in [&mut global_funnel, wallet_funnel.entry(wallet).or_default()] {
                f.realtime += 1;
                if intent.is_some() {
                    if side_s == "SELL" {
                        f.sell_copied += 1;
                    } else {
                        f.buy_copied += 1;
                    }
                } else {
                    f.skipped += 1;
                    if !is_benign_skip(&reason) {
                        if side_s == "SELL" {
                            f.sell_missed += 1;
                        } else {
                            f.buy_missed += 1;
                        }
                    }
                    *f.reasons.entry(explain(&reason, cfg)).or_default() += 1;
                }
            }
        }
    }

    // 4. Dimensional breakdowns & divergence diagnosis across all our copied rounds.
    let mut overall_my = BucketAcc::default();
    let mut my_by_wallet: HashMap<String, BucketAcc> = HashMap::new();
    let mut wallet_delays: HashMap<String, Vec<f64>> = HashMap::new();
    let mut all_delays: Vec<f64> = Vec::new();
    let mut by_dir: BTreeMap<&'static str, BucketAcc> = BTreeMap::new();
    let mut by_time: BTreeMap<&'static str, BucketAcc> = BTreeMap::new();
    let mut by_delay: BTreeMap<&'static str, BucketAcc> = BTreeMap::new();
    let mut by_chase: BTreeMap<&'static str, BucketAcc> = BTreeMap::new();
    let mut divergences: Vec<Value> = Vec::new();
    let mut trade_rows: Vec<Value> = Vec::new();

    for r in &all_rounds {
        overall_my.add(r);
        my_by_wallet.entry(r.leader.clone()).or_default().add(r);
        let rt = round_time(r);
        if rt >= from_30d {
            let b = baseline_map.entry(r.leader.clone()).or_default();
            b.d30_tally.add(r);
            if rt >= from_7d {
                b.d7_tally.add(r);
            }
        }
        let slip_c = r
            .price
            .map(|p| signed_slippage_cents(Side::Buy, r.leader_price, p));
        if let Some(d) = r.delay_ms {
            all_delays.push(d as f64);
            wallet_delays
                .entry(r.leader.clone())
                .or_default()
                .push(d as f64);
        }
        by_dir.entry(r.dir.cn()).or_default().add(r);
        by_time
            .entry(time_bucket_bjt(r.first_ms.or(r.start)))
            .or_default()
            .add(r);
        by_delay.entry(delay_bucket(r.delay_ms)).or_default().add(r);
        by_chase.entry(chase_bucket(slip_c)).or_default().add(r);

        let fee_u_wei = market_fee_wei
            .get(&(r.market.clone(), r.leader.clone()))
            .copied()
            .unwrap_or(0);
        let my_pnl = r.pnl().filter(|_| !r.open);
        let target_pnl = target_wallets
            .get(&r.leader)
            .and_then(|tw| tw.per_market.get(&r.market).copied());
        if let (Some(tp), Some(mp)) = (target_pnl, my_pnl)
            && tp > 0
            && mp < 0
        {
            let mut causes = Vec::<&'static str>::new();
            if slip_c.is_some_and(|c| c >= 1.0) {
                causes.push("追价/成交滑点偏高(≥1¢)");
            } else if slip_c.is_some_and(|c| c > 0.0) {
                causes.push("我方买入均价劣于目标");
            }
            if fee_u_wei > 0 && mp.abs() <= fee_u_wei as i128 * 2 {
                causes.push("手续费损耗吞噬微薄利润");
            }
            if r.sells == 0 && r.winner.is_some_and(|w| w != r.dir) {
                causes.push("目标中途减仓或对冲盈利，我方持有至结算亏损");
            } else if r.reversed {
                causes.push("盘中反手叠加双向磨损");
            }
            if causes.is_empty() {
                causes.push("目标多笔建仓均价更优或仓位节奏不同");
            }
            divergences.push(json!({
                "market": r.market,
                "window": r.window(),
                "leader": r.leader,
                "name": names.of(&r.leader),
                "target_pnl_u": money(tp),
                "my_pnl_u": money(mp),
                "leader_price_cents": amount_to_cents(r.leader_price),
                "my_price_cents": r.price.map(amount_to_cents),
                "slippage_cents": slip_c.map(|c| (c * 100.0).round() / 100.0),
                "fee_u": short(Amount(fee_u_wei)),
                "delay_ms": r.delay_ms,
                "diagnosis": causes.join("；"),
            }));
        }
        trade_rows.push(json!({
            "market": r.market,
            "window": r.window(),
            "leader": r.leader,
            "name": names.of(&r.leader),
            "dir": r.dir.cn(),
            "target_time_bjt": r.first_ms.or(r.start).map(bjt),
            "target_price_cents": amount_to_cents(r.leader_price),
            "order_limit_cents": market_entry_limit
                .get(&(r.market.clone(), r.leader.clone()))
                .copied()
                .map(amount_to_cents),
            "fill_price_cents": r.price.map(amount_to_cents),
            "amount_u": short(r.cost),
            "shares": short(r.bought),
            "delay_ms": r.delay_ms,
            "slippage_cents": slip_c.map(|c| (c * 100.0).round() / 100.0),
            "fee_u": short(Amount(fee_u_wei)),
            "state": r.state(),
            "pnl_u": my_pnl.map(money),
        }));
    }
    trade_rows.reverse();
    trade_rows.truncate(100);
    divergences.reverse();
    divergences.truncate(50);

    // 5. Combine per-wallet target raw vs my copied quality summary.
    let mut wallet_ids: std::collections::BTreeSet<String> = followed.iter().cloned().collect();
    wallet_ids.extend(my_by_wallet.keys().cloned());
    wallet_ids.extend(target_wallets.keys().cloned());
    let mut by_wallet: Vec<Value> = Vec::new();
    for addr in wallet_ids {
        let tw = target_wallets.get(&addr);
        let my = my_by_wallet.get(&addr);
        let fnl = wallet_funnel.get(&addr);
        let (sub, fl) = wallet_intents.get(&addr).copied().unwrap_or((0, 0));
        if tw.is_none() && my.is_none() && fnl.is_none() {
            continue;
        }
        let target_wr = tw
            .filter(|x| x.rounds > 0)
            .map(|x| (x.wins as f64 * 1000.0 / x.rounds as f64).round() / 10.0);
        let my_wr = my
            .filter(|x| x.settled > 0)
            .map(|x| (x.wins as f64 * 1000.0 / x.settled as f64).round() / 10.0);
        let copy_ok = (sub > 0).then(|| (fl as f64 * 1000.0 / sub as f64).round() / 10.0);
        let miss_rate = fnl.filter(|f| f.buy_copied + f.buy_missed > 0).map(|f| {
            (f.buy_missed as f64 * 1000.0 / (f.buy_copied + f.buy_missed) as f64).round() / 10.0
        });
        let sell_miss_rate = fnl.filter(|f| f.sell_copied + f.sell_missed > 0).map(|f| {
            (f.sell_missed as f64 * 1000.0 / (f.sell_copied + f.sell_missed) as f64).round() / 10.0
        });
        let skip_rate = fnl
            .filter(|f| f.realtime > 0)
            .map(|f| (f.skipped as f64 * 1000.0 / f.realtime as f64).round() / 10.0);
        let avg_delay = wallet_delays
            .get(&addr)
            .filter(|v| !v.is_empty())
            .map(|v| (v.iter().sum::<f64>() * 10.0 / v.len() as f64).round() / 10.0);
        let avg_slip = wallet_slip
            .get(&addr)
            .filter(|(_, n)| *n > 0)
            .map(|(s, n)| (s * 100.0 / *n as f64).round() / 100.0);
        let top_skip = fnl.and_then(|f| {
            f.reasons
                .iter()
                .max_by_key(|(_, n)| **n)
                .map(|(r, n)| format!("{r}（{n} 笔）"))
        });
        let fee_u = wallet_fee.get(&addr).copied().unwrap_or(0);
        by_wallet.push(json!({
            "wallet": addr,
            "name": names.of(&addr),
            "follow": followed.contains(&addr),
            "target_rounds": tw.map_or(0, |x| x.rounds),
            "target_incomplete_rounds": tw.map_or(0, |x| x.incomplete_rounds),
            "target_wins": tw.map_or(0, |x| x.wins),
            "target_win_rate_pct": target_wr,
            "target_pnl_u": tw.map_or_else(|| "0".to_owned(), |x| money(x.pnl_wei)),
            "my_rounds": my.map_or(0, |x| x.rounds),
            "my_settled": my.map_or(0, |x| x.settled),
            "my_wins": my.map_or(0, |x| x.wins),
            "my_win_rate_pct": my_wr,
            "my_pnl_u": my.map_or_else(|| "0".to_owned(), |x| money(x.pnl_wei)),
            "my_pnl_wei": my.map_or(0, |x| x.pnl_wei),
            "copy_success_rate_pct": copy_ok,
            "miss_rate_pct": miss_rate,
            "sell_miss_rate_pct": sell_miss_rate,
            "active_skip_rate_pct": skip_rate,
            "avg_delay_ms": avg_delay,
            "avg_slippage_cents": avg_slip,
            "fee_drag_u": short(Amount(fee_u)),
            "top_skip": top_skip,
        }));
    }
    by_wallet.sort_by(|a, b| {
        b["my_rounds"]
            .as_u64()
            .cmp(&a["my_rounds"].as_u64())
            .then_with(|| {
                b["target_rounds"]
                    .as_u64()
                    .cmp(&a["target_rounds"].as_u64())
            })
    });
    for row in &mut by_wallet {
        row.as_object_mut().map(|m| m.remove("my_pnl_wei"));
    }

    let total_sub = buy_exec.submitted + sell_exec.submitted;
    let total_filled = buy_exec.filled + buy_exec.partial + sell_exec.filled + sell_exec.partial;
    let total_slip_n = buy_exec.slip_n + sell_exec.slip_n;
    let total_slip_sum = buy_exec.slip_sum_cents + sell_exec.slip_sum_cents;
    let total_fee_wei = buy_exec.fee_wei.saturating_add(sell_exec.fee_wei);
    let mut top_skips = global_funnel.reasons.into_iter().collect::<Vec<_>>();
    top_skips.sort_by(|a, b| b.1.cmp(&a.1));
    top_skips.truncate(8);

    let ordered_buckets = |map: &BTreeMap<&'static str, BucketAcc>, order: &[&'static str]| {
        order
            .iter()
            .filter_map(|k| map.get(k).map(|acc| acc.json(k)))
            .collect::<Vec<_>>()
    };
    let wallet_baselines = render_wallet_baselines(baseline_map, &names, &followed);
    Ok(json!({
        "summary": {
            "my_rounds": overall_my.rounds,
            "my_settled": overall_my.settled,
            "my_wins": overall_my.wins,
            "my_losses": overall_my.losses,
            "my_win_rate_pct": (overall_my.settled > 0).then(|| (overall_my.wins as f64 * 1000.0 / overall_my.settled as f64).round() / 10.0),
            "my_pnl_u": money(overall_my.pnl_wei),
            "copy_success_rate_pct": (total_sub > 0).then(|| (total_filled as f64 * 1000.0 / total_sub as f64).round() / 10.0),
            "miss_rate_pct": (global_funnel.buy_copied + global_funnel.buy_missed > 0).then(|| (global_funnel.buy_missed as f64 * 1000.0 / (global_funnel.buy_copied + global_funnel.buy_missed) as f64).round() / 10.0),
            "sell_miss_rate_pct": (global_funnel.sell_copied + global_funnel.sell_missed > 0).then(|| (global_funnel.sell_missed as f64 * 1000.0 / (global_funnel.sell_copied + global_funnel.sell_missed) as f64).round() / 10.0),
            "active_skip_rate_pct": (global_funnel.realtime > 0).then(|| (global_funnel.skipped as f64 * 1000.0 / global_funnel.realtime as f64).round() / 10.0),
            "avg_delay_ms": (!all_delays.is_empty()).then(|| (all_delays.iter().sum::<f64>() * 10.0 / all_delays.len() as f64).round() / 10.0),
            "delay_spread_ms": crate::report::spread(all_delays),
            "avg_slippage_cents": (total_slip_n > 0).then(|| (total_slip_sum * 100.0 / total_slip_n as f64).round() / 100.0),
            "fee_drag_u": short(Amount(total_fee_wei)),
            "buy_exec": buy_exec.json(),
            "sell_exec": sell_exec.json(),
            "top_skips": top_skips.into_iter().map(|(r, n)| json!({"reason": r, "count": n})).collect::<Vec<_>>(),
        },
        "by_wallet": by_wallet,
        "wallet_baselines": wallet_baselines,
        "by_market": trade_rows,
        "by_direction": ordered_buckets(&by_dir, &["涨", "跌"]),
        "by_time_bucket": ordered_buckets(&by_time, &["00:00–06:00", "06:00–12:00", "12:00–18:00", "18:00–24:00", "未知"]),
        "by_delay_bucket": ordered_buckets(&by_delay, &["<100ms", "100–300ms", "300–1000ms", ">1000ms", "未知"]),
        "by_chase_bucket": ordered_buckets(&by_chase, &["≤0¢（更优/持平）", "0–0.5¢", "0.5–1¢", "1–2¢", ">2¢", "未知"]),
        "divergences": divergences,
    }))
}

#[derive(Default)]
struct BaselineAcc {
    d7_signals: u64,
    d30_signals: u64,
    d7_buys: u64,
    d30_buys: u64,
    d7_copied: u64,
    d30_copied: u64,
    d7_markets: std::collections::BTreeSet<String>,
    d30_markets: std::collections::BTreeSet<String>,
    d7_tally: Tally,
    d30_tally: Tally,
}

fn render_wallet_baselines(
    map: BTreeMap<String, BaselineAcc>,
    names: &Names,
    followed: &std::collections::BTreeSet<String>,
) -> Vec<Value> {
    let mut out = Vec::new();
    for (addr, acc) in map {
        let d7_daily = (acc.d7_signals as f64 / 7.0 * 100.0).round() / 100.0;
        let d30_daily = (acc.d30_signals as f64 / 30.0 * 100.0).round() / 100.0;
        let drift = if acc.d30_signals < 5 {
            "样本不足"
        } else if d30_daily > 0.0 && d7_daily >= d30_daily * 1.5 {
            "活跃度上升"
        } else if d30_daily > 0.0 && d7_daily <= d30_daily * 0.5 {
            "活跃度下降"
        } else {
            "基本稳定"
        };
        out.push(json!({
            "wallet": addr,
            "name": names.of(&addr),
            "follow": followed.contains(&addr),
            "d7_signals": acc.d7_signals,
            "d30_signals": acc.d30_signals,
            "d7_buys": acc.d7_buys,
            "d30_buys": acc.d30_buys,
            "d7_copied": acc.d7_copied,
            "d30_copied": acc.d30_copied,
            "d7_markets": acc.d7_markets.len(),
            "d30_markets": acc.d30_markets.len(),
            "d7_daily_signals": d7_daily,
            "d30_daily_signals": d30_daily,
            "activity_drift": drift,
            "d7_rounds": acc.d7_tally.rounds,
            "d7_win_rate": acc.d7_tally.rate(),
            "d7_pnl_u": money(acc.d7_tally.pnl),
            "d30_rounds": acc.d30_tally.rounds,
            "d30_win_rate": acc.d30_tally.rate(),
            "d30_pnl_u": money(acc.d30_tally.pnl),
        }));
    }
    out.sort_by(|a, b| {
        b["d7_signals"]
            .as_u64()
            .cmp(&a["d7_signals"].as_u64())
            .then_with(|| b["d30_signals"].as_u64().cmp(&a["d30_signals"].as_u64()))
    });
    out
}

/// Computes per-wallet 7-day vs 30-day behavioral baselines (realtime signal frequency,
/// copied rounds, win rate, PnL, and activity drift) for review & daily summary.
pub fn wallet_behavior_baselines(
    c: &Connection,
    cfg: &Config,
    w: &Watchlist,
    t: i64,
) -> Result<Vec<Value>> {
    let cfg = &crate::risk::Risk::config(c, cfg)?;
    let names = Names::new(&Graph::load(c, w)?);
    let followed = crate::follow::copied(c, cfg, w)?;
    let from_7d = t.saturating_sub(7 * 86_400_000);
    let from_30d = t.saturating_sub(30 * 86_400_000);
    // Use indexed `observed_ms` range (`decision_time` index) with a small 60s slack so SQLite
    // never performs a full table scan on `decisions`, then filter precisely on `decided_ms`.
    let scan_from = from_30d.saturating_sub(60_000);
    let mut map: BTreeMap<String, BaselineAcc> = BTreeMap::new();
    {
        let mut q = c.prepare_cached(
            "SELECT wallet,market,side,decided_ms,intent FROM decisions \
             WHERE observed_ms>=? AND history=0 AND decided_ms>=?",
        )?;
        let mut rows = q.query(params![scan_from, from_30d])?;
        while let Some(r) = rows.next()? {
            let wallet: String = r.get(0)?;
            let market: String = r.get(1)?;
            let side_s: String = r.get(2)?;
            let ms: i64 = r.get(3)?;
            let intent: Option<String> = r.get(4)?;
            let e = map.entry(wallet).or_default();
            e.d30_signals += 1;
            if side_s == "BUY" {
                e.d30_buys += 1;
            }
            if intent.is_some() {
                e.d30_copied += 1;
            }
            e.d30_markets.insert(market.clone());
            if ms >= from_7d {
                e.d7_signals += 1;
                if side_s == "BUY" {
                    e.d7_buys += 1;
                }
                if intent.is_some() {
                    e.d7_copied += 1;
                }
                e.d7_markets.insert(market);
            }
        }
    }
    for x in &rounds(c, None)? {
        let rt = round_time(x);
        if rt >= from_30d {
            let e = map.entry(x.leader.clone()).or_default();
            e.d30_tally.add(x);
            if rt >= from_7d {
                e.d7_tally.add(x);
            }
        }
    }
    Ok(render_wallet_baselines(map, &names, &followed))
}

/// Concise automatic daily review & 7d/30d wallet behavior baseline summary appended to `check::daily`.
pub fn daily_auto_summary(c: &Connection, cfg: &Config, w: &Watchlist, t: i64) -> Result<String> {
    let today = beijing_day(t);
    let all = rounds(c, None)?;
    let mut today_tally = Tally::default();
    for x in &all {
        if x.day() == Some(today) {
            today_tally.add(x);
        }
    }
    let baselines = wallet_behavior_baselines(c, cfg, w, t)?;
    let drifted: Vec<&Value> = baselines
        .iter()
        .filter(|b| {
            matches!(
                b["activity_drift"].as_str(),
                Some("活跃度上升" | "活跃度下降")
            )
        })
        .take(5)
        .collect();
    let tracking = crate::net_pos::list_all(c)?
        .into_iter()
        .filter(|st| {
            db::get::<Direction>(c, &format!("winner:{}", st.market))
                .ok()
                .flatten()
                .is_none()
        })
        .collect::<Vec<_>>();
    if today_tally.rounds == 0 && drifted.is_empty() && tracking.is_empty() {
        return Ok(String::new());
    }
    let mut out = String::from("\n\n【每日自动复盘与行为基线】");
    if today_tally.rounds > 0 {
        writeln!(out, "\n今日结算：{}", today_tally.line()).ok();
    }
    if !tracking.is_empty() {
        let gaps_total: usize = tracking.iter().map(|s| s.pending_gaps.len()).sum();
        let waiting_cnt = tracking.iter().filter(|s| s.waiting_new_round).count();
        writeln!(
            out,
            "净持仓比例跟踪：进行中 {} 条（等待新轮 {}，待补漏单 {} 笔）",
            tracking.len(),
            waiting_cnt,
            gaps_total
        )
        .ok();
    }
    if !drifted.is_empty() {
        out.push_str("7日/30日钱包行为变化：");
        let parts: Vec<String> = drifted
            .into_iter()
            .map(|b| {
                format!(
                    "{}（{}，7日{}笔/30日{}笔）",
                    b["name"].as_str().unwrap_or("—"),
                    b["activity_drift"].as_str().unwrap_or("—"),
                    b["d7_signals"].as_u64().unwrap_or(0),
                    b["d30_signals"].as_u64().unwrap_or(0),
                )
            })
            .collect();
        out.push_str(&parts.join("；"));
    }
    Ok(out)
}

/// Concise Chinese copy-quality & profitability attribution summary for CLI and Telegram `/quality`.
pub fn quality_page(c: &Connection, cfg: &Config, w: &Watchlist, t: i64) -> Result<String> {
    let q = quality_report(c, cfg, w, t)?;
    let s = &q["summary"];
    let mut out = String::from("跟单质量与盈亏归因\n");
    let settled = s["my_settled"].as_u64().unwrap_or(0);
    let rounds = s["my_rounds"].as_u64().unwrap_or(0);
    let b = &s["buy_exec"];
    let sl = &s["sell_exec"];
    let b_sub = b["submitted"].as_u64().unwrap_or(0);
    let sl_sub = sl["submitted"].as_u64().unwrap_or(0);
    if rounds == 0 {
        out.push_str("还没有成交的跟单场次记录。\n");
        if b_sub > 0 || sl_sub > 0 {
            writeln!(
                out,
                "【下单执行】跟买提交 {b_sub} 笔（未成 {}），跟卖提交 {sl_sub} 笔（未成 {}）",
                b["unfilled"].as_u64().unwrap_or(0),
                sl["unfilled"].as_u64().unwrap_or(0),
            )
            .ok();
        }
        if let Some(skips) = s["top_skips"].as_array()
            && !skips.is_empty()
        {
            let top = skips
                .iter()
                .take(4)
                .map(|r| {
                    format!(
                        "{} {} 笔",
                        r["reason"].as_str().unwrap_or("—"),
                        r["count"].as_u64().unwrap_or(0)
                    )
                })
                .collect::<Vec<_>>()
                .join("、");
            writeln!(out, "主要未跟原因：{top}").ok();
        }
    } else {
        let wr = s["my_win_rate_pct"]
            .as_f64()
            .map_or_else(|| "—".to_owned(), |v| format!("{v:.1}%"));
        let ok = s["copy_success_rate_pct"]
            .as_f64()
            .map_or_else(|| "—".to_owned(), |v| format!("{v:.1}%"));
        let miss = s["miss_rate_pct"]
            .as_f64()
            .map_or_else(|| "—".to_owned(), |v| format!("{v:.1}%"));
        let delay = s["avg_delay_ms"]
            .as_f64()
            .map_or_else(|| "—".to_owned(), |v| format!("{v:.0} ms"));
        let slip = s["avg_slippage_cents"]
            .as_f64()
            .map_or_else(|| "—".to_owned(), |v| format!("{v:+.2}¢"));
        writeln!(
            out,
            "【整体表现】{} 期（已结算 {} 期），胜率 {wr}，我方净盈亏 {} U\n跟单成功率 {ok} · 漏单率 {miss} · 平均延迟 {delay} · 平均滑点 {slip} · 手续费损耗 {} U",
            rounds,
            settled,
            s["my_pnl_u"].as_str().unwrap_or("0"),
            s["fee_drag_u"].as_str().unwrap_or("0"),
        )
        .ok();
        writeln!(
            out,
            "跟买：提交 {} / 成交 {}（部分 {}，未成 {}），手续费 {} U\n跟卖：提交 {} / 成交 {}（部分 {}，未成 {}），手续费 {} U",
            b_sub,
            b["filled"].as_u64().unwrap_or(0) + b["partial"].as_u64().unwrap_or(0),
            b["partial"].as_u64().unwrap_or(0),
            b["unfilled"].as_u64().unwrap_or(0),
            b["fee_u"].as_str().unwrap_or("0"),
            sl_sub,
            sl["filled"].as_u64().unwrap_or(0) + sl["partial"].as_u64().unwrap_or(0),
            sl["partial"].as_u64().unwrap_or(0),
            sl["unfilled"].as_u64().unwrap_or(0),
            sl["fee_u"].as_str().unwrap_or("0"),
        )
        .ok();
    }
    if let Some(ws) = q["by_wallet"].as_array()
        && !ws.is_empty()
    {
        out.push_str("\n【按钱包对比（目标原始 vs 我方跟单）】");
        for row in ws.iter().take(8) {
            let name = row["name"].as_str().unwrap_or("—");
            let t_wr = row["target_win_rate_pct"]
                .as_f64()
                .map_or_else(|| "—".to_owned(), |v| format!("{v:.0}%"));
            let m_wr = row["my_win_rate_pct"]
                .as_f64()
                .map_or_else(|| "—".to_owned(), |v| format!("{v:.0}%"));
            let slip = row["avg_slippage_cents"]
                .as_f64()
                .map_or_else(|| "—".to_owned(), |v| format!("{v:+.2}¢"));
            let inc = row["target_incomplete_rounds"].as_u64().unwrap_or(0);
            let inc_note = if inc > 0 {
                format!("（另 {inc} 期缺建仓成本未计入）")
            } else {
                String::new()
            };
            writeln!(
                out,
                "\n{name}：目标 {} 期(胜率 {t_wr}, {} U){inc_note} | 我方 {} 期(胜率 {m_wr}, {} U) | 滑点 {slip} · 费用 {} U",
                row["target_rounds"].as_u64().unwrap_or(0),
                row["target_pnl_u"].as_str().unwrap_or("0"),
                row["my_rounds"].as_u64().unwrap_or(0),
                row["my_pnl_u"].as_str().unwrap_or("0"),
                row["fee_drag_u"].as_str().unwrap_or("0"),
            )
            .ok();
        }
    }
    if let Some(divs) = q["divergences"].as_array()
        && !divs.is_empty()
    {
        out.push_str("\n\n【目标盈利但我方亏损诊断（最近 5 笔）】");
        for d in divs.iter().take(5) {
            writeln!(
                out,
                "\n市场 {}（{}）· {}：目标 {} U / 我方 {} U → {}",
                d["market"].as_str().unwrap_or("—"),
                d["window"].as_str().unwrap_or("—"),
                d["name"].as_str().unwrap_or("—"),
                d["target_pnl_u"].as_str().unwrap_or("0"),
                d["my_pnl_u"].as_str().unwrap_or("0"),
                d["diagnosis"].as_str().unwrap_or("—"),
            )
            .ok();
        }
    }
    Ok(out.trim_end().to_owned())
}

mod shares;
pub use shares::{shares_page, shares_view};

#[cfg(test)]
pub(crate) mod tests;
