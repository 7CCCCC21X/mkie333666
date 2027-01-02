//! What the accounts on Polymarket bet, as it happens, and the cash they hold.
//!
//! Two public sources tell of a trade there, and neither asks for a login. The nodes of
//! Polygon push it as soon as it is in a block (see [`line`]). The data service has it some
//! seconds later, for whoever asks. The nodes say nothing of what happened while a connection
//! was down, and nobody notices a trade that they leave out. So the service is read all the
//! time as well and has the last word. The two are put together by what a trade is about (see
//! [`Trade::key`]): the ledger gets what either of them has of an order beyond what it was
//! given before.
//!
//! A sale is followed by the share of the holding that it was. What was bought while nobody
//! listened would be missing from that holding. So a new connection first reads the blocks of
//! the last two minutes, and if that does not reach back to where our knowledge ends, what it
//! tells waits until the service has been read once more. For a round that Predict opens
//! later on it is enough that the service has been asked. Should that be in vain, the bets
//! there go on all the same, and only one made hours ahead can be missing: Polymarket lists
//! its rounds a day before they begin, Predict five minutes.
//!
//! The chain knows a side of a market by a number only. Those of the rounds around now are
//! looked up ahead of time, at the service that lists the markets.
//!
//! All of it runs beside the feeds of BNB Chain and Predict and can end neither. It is at
//! rest while no account is on the list. The console and the bot are two programs, so the
//! list is looked at every few seconds.
use super::{
    Network, backoff,
    chain::Behind,
    http::{ReadClients, host},
    many::{balance_answers, balance_calls},
    record_health,
    socket::{self, Socket},
};
use crate::{
    config::{Config, MULTICALL},
    engine::{Hold, Observation, OneBet},
    follow,
    poly::{self, Piece, Total, Trade},
    protocol::{Book, Direction, Fill, Market, Side},
    units::{Amount, ZERO, address, now},
};
use anyhow::{Context, Result, ensure};
use futures_util::{StreamExt, future::try_join_all, stream::FuturesUnordered};
use line::{News, Wanted};
use rusqlite::Connection;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    time::Duration,
};
use tokio::{
    sync::{mpsc, watch},
    time::{Instant, MissedTickBehavior, interval, sleep, timeout, timeout_at},
};
use url::Url;

mod line;
#[cfg(test)]
mod tests;

/// The names of the three among the data sources.
pub const TRADES: &str = "Poly 成交";
pub const FEED: &str = "Poly 推送";
pub const CASH: &str = "Poly 余额";

/// How far back a reading of an account goes at most, and the first one always: over the
/// round that runs, and all that can have been bought for it before it began. The rounds are
/// listed a day ahead. The newest trades come first, so that of a very long list only the
/// oldest are left out.
const BACK_MS: i64 = 25 * 3_600_000;
/// Every further one begins this long before the one before it. The service can have a trade
/// some time after it was made.
const OVERLAP_MS: i64 = 120_000;
/// Once a minute one goes back further than that, for a trade that took it much longer.
const DEEP_MS: i64 = 15 * 60_000;
const DEEP_EVERY_MS: i64 = 60_000;
/// What is known of a round is kept for this long after its end.
const KEPT_MS: i64 = 10 * 60_000;
/// Rows on a page, the most there can be, and how many pages one reading takes at most.
const ROWS: usize = 1000;
const PAGES: usize = 5;
/// How many accounts are read at the same time while the service answers. After a failure
/// one question is enough to learn that it does so again.
const AT_ONCE: usize = 4;
/// How many trades go into the ledger in one step, so that a long list does not keep others
/// from it.
const STEP: usize = 40;
/// How many rounds ahead of the one that runs are looked up: an hour of them.
const AHEAD: i64 = 12;
/// From one look for more rounds to the next, once those around now are known.
const LOOK_EVERY: Duration = Duration::from_secs(60);
/// A fill whose market is not known waits for a look at the rounds, but no longer than this,
/// and no more than so many of them do.
const NAMELESS_MS: i64 = 30_000;
const NAMELESS: usize = 1000;
/// A trade that the service has and no line has told of by then has been left out by them.
const MISSED_MS: i64 = 10_000;
/// They connect anew for that reason no more often than this.
const AGAIN_MS: i64 = 60_000;
/// From one look at the cash of the accounts to the next.
const CASH_EVERY: Duration = Duration::from_secs(60);
/// Looks in a row that fail before the source counts as down.
const CASH_TRIES: u32 = 3;
/// What an account can spend on Polymarket, in tokens of six decimals.
/// Source: the official npm package @polymarket/client 0.24.0 (`collateral`).
const DOLLARS: [&str; 1] = ["0xc011a7e12a19f7b1f670d46f03b03f3342e82dfb"];

/// How soon things are done. Quicker in tests.
#[derive(Clone, Copy)]
pub(super) struct Pace {
    /// From one look at the rounds and at what is due to the next.
    tick: Duration,
    /// From one look at the list of accounts to the next.
    list: Duration,
    /// From one reading of an account to the next while a line tells of its trades, …
    fed: Duration,
    /// … and while none does.
    alone: Duration,
    /// Before the rounds are looked up again when one of those around now is missing.
    look: Duration,
    /// The logs of a block come one right after the other. They are handed on together once
    /// nothing has followed for `quiet`, or `gather` after the first one.
    quiet: Duration,
    gather: Duration,
    /// There is a block every one to two seconds. A line without one for this long is dead.
    silent: Duration,
    /// A node that has not said within this time what a new line needs is given up.
    answer: Duration,
    /// The blocks that a new line reads reach back this long at least, and further by as much
    /// as it takes to notice that a line is dead, or the service to have a trade.
    past: Duration,
}
const PACE: Pace = Pace {
    tick: Duration::from_millis(250),
    list: Duration::from_secs(2),
    fed: Duration::from_secs(5),
    alone: Duration::from_secs(2),
    look: Duration::from_secs(2),
    quiet: Duration::from_millis(40),
    gather: Duration::from_millis(150),
    silent: Duration::from_secs(15),
    answer: Duration::from_secs(15),
    past: Duration::from_secs(30),
};

/// What a token stands for: the start of a round and a side of it.
type Tokens = BTreeMap<String, (i64, Direction)>;

/// What an account did on one side of one round in one transaction. That can be several
/// orders of its own at once.
struct Order {
    /// The first piece that came, with the time of the earliest.
    trade: Trade,
    /// The most that one reading of the service has had of it.
    read: Total,
    /// What the lines have told of it, and the hashes of the orders. All of them tell of the
    /// same ones. The service does not have the hashes.
    told: Total,
    pieces: BTreeSet<String>,
    /// When the last new piece came, and whether a break had held it up until then: see
    /// `Journal::steady`. A line marks what it read from past blocks.
    came: i64,
    reread: bool,
    /// When its block was made, as the lines know it.
    made: Option<i64>,
    /// Shares of it that the ledger has.
    given: Amount,
    /// The lines are known to have left it out.
    missed: bool,
}
impl Order {
    fn new(trade: &Trade, came: i64) -> Self {
        Self {
            trade: trade.clone(),
            read: Total::default(),
            told: Total::default(),
            pieces: BTreeSet::new(),
            came,
            reread: false,
            made: None,
            given: ZERO,
            missed: false,
        }
    }
    /// All that is known of it. `level`: whether what the lines told counts yet.
    fn known(&self, level: bool) -> Total {
        if level && self.told.qty > self.read.qty {
            self.told
        } else {
            self.read
        }
    }
    /// The hash of the order of the account's that it is a part of. Empty when that is not
    /// known, or when there are several.
    fn hash(&self) -> String {
        let one = self.pieces.first().filter(|_| self.pieces.len() == 1);
        one.cloned().unwrap_or_default()
    }
}

/// What only the lists show of an account: when it last traded in a market that the ledger
/// gets nothing of, and the name it goes by.
#[derive(Clone, Debug, PartialEq)]
struct Note {
    account: String,
    elsewhere: i64,
    name: String,
}
/// What is known of one account since the program began to watch it.
struct Journal {
    note: String,
    /// On the list since then. An earlier bet is taken in and never copied.
    added: i64,
    /// Watched since then.
    since: i64,
    /// By the start of the round, then by key.
    orders: BTreeMap<i64, BTreeMap<String, Order>>,
    /// Since when at least one line has told of it without a break.
    covered: Option<(Instant, i64)>,
    /// Up to when all that it did was known without what such a line has told since: when the
    /// newest reading was begun, or a line went away.
    whole: Option<Instant>,
    /// When the newest reading that has come to an end was begun, with an answer or without.
    tried: Option<Instant>,
    /// When the newest reading that came in was begun, and the newest that went back far.
    read_at: Option<i64>,
    deep_at: i64,
    due: Instant,
    reading: bool,
    /// Why the last reading failed.
    fault: Option<String>,
    /// Whether it is known to have traded at all.
    known: bool,
    /// The newest trade in a market that the ledger gets nothing of, and what it goes by.
    /// Each with whether that still has to be saved.
    elsewhere: (i64, bool),
    name: (String, bool),
}
impl Journal {
    fn new(x: &poly::Account, t: i64, at: Instant) -> Self {
        Self {
            note: x.name.clone(),
            added: x.added_ms,
            since: t,
            orders: BTreeMap::new(),
            covered: None,
            whole: None,
            tried: None,
            read_at: None,
            deep_at: 0,
            due: at,
            reading: false,
            fault: None,
            known: false,
            elsewhere: (0, false),
            name: (String::new(), false),
        }
    }
    /// Where the next reading begins, and whether it goes back far.
    fn from(&self, t: i64) -> (i64, bool) {
        let Some(at) = self.read_at else {
            return (t - BACK_MS, true);
        };
        let deep = t - self.deep_at >= DEEP_EVERY_MS;
        let from = if deep {
            (at - OVERLAP_MS).min(t - DEEP_MS)
        } else {
            at - OVERLAP_MS
        };
        (from.max(t - BACK_MS), deep)
    }
    /// Whether nothing is missing between what was known before and what a line tells.
    fn level(&self, past: Duration) -> bool {
        self.reaches(self.whole, past)
    }
    /// Whether what a line tells begins no later than `at`.
    fn reaches(&self, at: Option<Instant>, past: Duration) -> bool {
        at.is_some_and(|at| self.covered.is_none_or(|(since, _)| at + past >= since))
    }
    /// Since when it is followed without a break: since the program watches it, or a line is
    /// back. When something from before that came says how long the break was, and not how
    /// fast a trade is seen.
    fn steady(&self) -> i64 {
        let back = self.covered.map(|(_, since)| since);
        back.map_or(self.since, |back| back.max(self.since))
    }
    /// Since when a line has told of it, once the service has been asked for what was before
    /// that, be it in vain.
    fn watched(&self, past: Duration) -> Option<i64> {
        let since = self.covered.map(|(_, since)| since);
        since.filter(|_| self.reaches(self.tried, past))
    }
    /// Notes what a trade says besides itself.
    fn meet(&mut self, trade: &Trade) {
        self.known = true;
        if !trade.name.is_empty() && self.name.0 != trade.name {
            self.name = (trade.name.clone(), true);
        }
    }
    fn elsewhere(&mut self, time: i64) {
        if time > self.elsewhere.0 {
            self.elsewhere = (time, true);
        }
    }
}

/// What to ask the service next.
struct Question {
    account: String,
    from: i64,
    /// Whether that goes back far.
    deep: bool,
    /// Whether it is not known yet that the account trades at all.
    new: bool,
    /// The trades of which it is known whether the account took an offer. The rounds up to
    /// `over` are of no interest any more.
    roles: BTreeSet<String>,
    over: i64,
}
/// What one reading of an account has come to.
struct Reading {
    account: String,
    began: Instant,
    began_ms: i64,
    deep: bool,
    trades: Result<Vec<Trade>>,
    /// Asked after a first reading without a trade: whether it has never made one.
    never: Option<bool>,
}
/// Trades that go into the ledger.
#[derive(Clone)]
struct Item {
    start: i64,
    key: String,
    trade: Trade,
    total: Total,
    came: i64,
    /// When its block was made, to half a second.
    made: i64,
    /// The hash of the order that it is a part of, if that is known.
    order: String,
    market: Market,
    /// Why it is only taken in: it was made before anybody could have copied it.
    before: Option<&'static str>,
    /// A break had held it up. When it came says nothing of how fast a trade is seen.
    reread: bool,
}

struct Desk {
    pace: Pace,
    series: String,
    /// The length of a round, in milliseconds.
    length: i64,
    accounts: BTreeMap<String, Journal>,
    /// The rounds on Predict by their start.
    rounds: BTreeMap<i64, Market>,
    /// Whom each line tells of, and why the others are gone.
    lines: BTreeMap<usize, BTreeSet<String>>,
    faults: BTreeMap<usize, String>,
    /// The lines have left out a trade, and have told of none since.
    mute: bool,
    /// How often they were to connect anew for that, and when they were the last time.
    again: (u64, i64),
    /// The rounds on Polymarket that have been looked up, with when that was, and their
    /// tokens.
    named: BTreeMap<i64, i64>,
    tokens: Tokens,
    /// When to look for more of them, and why the last look failed.
    look: Instant,
    blind: Option<String>,
    /// Fills in a market that is not known, and when they came.
    nameless: Vec<(Piece, i64)>,
    /// After a reading that failed, the next one begins no earlier.
    next: Instant,
    failures: u32,
}
impl Desk {
    fn new(series: &str, seconds: i64, pace: Pace) -> Self {
        let at = Instant::now();
        Self {
            pace,
            series: series.to_owned(),
            length: seconds * 1000,
            accounts: BTreeMap::new(),
            rounds: BTreeMap::new(),
            lines: BTreeMap::new(),
            faults: BTreeMap::new(),
            mute: false,
            again: (0, 0),
            named: BTreeMap::new(),
            tokens: Tokens::new(),
            look: at,
            blind: None,
            nameless: vec![],
            next: at,
            failures: 0,
        }
    }
    /// Takes over the list. An account that was taken off it and put on it again since the
    /// last look starts anew.
    fn list(&mut self, list: &poly::Accounts, t: i64) {
        self.accounts
            .retain(|a, j| list.get(a).is_some_and(|x| x.added_ms == j.added));
        for (a, x) in list {
            let journal = self
                .accounts
                .entry(a.clone())
                .or_insert_with(|| Journal::new(x, t, Instant::now()));
            journal.note.clone_from(&x.name);
        }
        // A line goes on telling of an account that was taken off the list.
        self.cover();
    }
    /// Works out anew of whom any line tells.
    fn cover(&mut self) {
        let at = Instant::now();
        for (account, journal) in &mut self.accounts {
            let on = self.lines.values().any(|of| of.contains(account));
            if on && journal.covered.is_none() {
                journal.covered = Some((at, now()));
                journal.due = at;
            } else if !on && journal.covered.is_some() {
                if journal.level(self.pace.past) {
                    journal.whole = Some(at);
                }
                journal.covered = None;
                journal.due = journal.due.min(at + self.pace.alone);
            }
        }
    }
    /// Takes over the rounds that Predict has, and forgets those that are long over.
    fn rounds(&mut self, markets: Vec<Market>, t: i64) {
        self.rounds
            .extend(markets.into_iter().map(|m| (m.start, m)));
        let over = self.over(t);
        self.rounds.retain(|start, _| *start > over);
        self.named.retain(|start, _| *start > over);
        self.tokens.retain(|_, (start, _)| *start > over);
        for journal in self.accounts.values_mut() {
            while let Some(entry) = journal.orders.first_entry().filter(|e| *e.key() <= over) {
                // Predict never had that round.
                let missed = entry.remove().into_values().filter(|o| o.given == ZERO);
                if let Some(time) = missed.map(|o| o.trade.time).max() {
                    journal.elsewhere(time);
                }
            }
        }
    }
    /// Rounds that began by then are long over.
    fn over(&self, t: i64) -> i64 {
        t - KEPT_MS - self.length
    }
    /// Whom the lines are to tell of.
    fn wanted(&self) -> Wanted {
        Wanted {
            accounts: self.accounts.keys().cloned().collect(),
            again: self.again.0,
        }
    }
    /// The starts of rounds, counted from the one that runs.
    fn starts(&self, t: i64, first: i64, last: i64) -> impl Iterator<Item = i64> + use<> {
        let (length, this) = (self.length, t.div_euclid(self.length));
        (this + first..=this + last).map(move |n| n * length)
    }
    /// Whether the rounds around now are known, so that any other token is of another market.
    fn knows(&self, t: i64) -> bool {
        self.starts(t, -1, 1).all(|x| self.named.contains_key(&x))
    }
    /// The rounds to look up now.
    fn unnamed(&self, t: i64) -> BTreeSet<i64> {
        if self.accounts.is_empty() || Instant::now() < self.look {
            return BTreeSet::new();
        }
        self.starts(t, -1, AHEAD)
            .filter(|x| !self.named.contains_key(x))
            .collect()
    }
    /// Takes in what a look has found. Returns what had waited for it and is news.
    fn name(&mut self, found: Result<Tokens>, t: i64) -> Vec<(Trade, i64)> {
        self.blind = match found {
            Ok(tokens) => {
                for (start, _) in tokens.values() {
                    self.named.entry(*start).or_insert(t);
                }
                self.tokens.extend(tokens);
                (!self.knows(t)).then(|| "接口上没有这几场".to_owned())
            }
            Err(e) => Some(format!("{e:#}")),
        };
        let pause = if self.knows(t) {
            LOOK_EVERY
        } else {
            self.pace.look
        };
        self.look = Instant::now() + pause;
        let waiting = std::mem::take(&mut self.nameless).into_iter();
        waiting
            .filter_map(|(piece, came)| self.fill(piece, came, t))
            .collect()
    }
    /// The start of the round that a trade is in. None in any other market, and in a round
    /// that is long over.
    fn round_of(&self, trade: &Trade, t: i64) -> Option<i64> {
        let start = poly::round_start(&self.series, &trade.slug)?;
        (trade.outcome.is_some() && start > self.over(t)).then_some(start)
    }
    /// Takes in what comes from the lines. Returns a trade in one of the rounds that was not
    /// known yet, with when it came.
    fn hear(&mut self, news: News) -> Option<(Trade, i64)> {
        match news {
            News::Up(line, accounts) => {
                self.faults.remove(&line);
                self.lines.insert(line, accounts);
            }
            News::Down(line, why) => {
                self.lines.remove(&line);
                self.faults.remove(&line);
                self.faults.extend(why.map(|why| (line, why)));
            }
            News::Fill(piece, came) => return self.fill(piece, came, came),
        }
        self.cover();
        None
    }
    fn fill(&mut self, piece: Piece, came: i64, t: i64) -> Option<(Trade, i64)> {
        let knows = self.knows(t);
        let journal = self.accounts.get_mut(&piece.trade.account)?;
        let Some((start, dir)) = self.tokens.get(&piece.token).copied() else {
            if knows || t - came > NAMELESS_MS || self.nameless.len() >= NAMELESS {
                journal.known = true;
                journal.elsewhere(piece.trade.time);
            } else {
                self.nameless.push((piece, came));
            }
            return None;
        };
        let mut trade = piece.trade;
        trade.slug = poly::round_name(&self.series, start);
        trade.outcome = Some(dir);
        journal.known = true;
        let order = journal
            .orders
            .entry(start)
            .or_default()
            .entry(trade.key())
            .or_insert_with(|| Order::new(&trade, came));
        if !order.pieces.insert(piece.order) {
            return None;
        }
        self.mute = false;
        order.made = order.made.max(Some(piece.made));
        order.trade.time = order.trade.time.min(trade.time);
        // It took an offer if it did so with any of its orders. The service sees it that way.
        order.trade.taker = trade.taker.max(order.trade.taker);
        if let Err(e) = order.told.add(&trade) {
            eprintln!("Polygon 上有一笔成交无法计入：{e:#}");
            return None;
        }
        if order.told.qty <= order.read.qty {
            return None;
        }
        order.came = came;
        order.reread = piece.reread;
        Some((trade, came))
    }
    /// Takes in what a reading has come to. `came` is when it did.
    fn take(&mut self, reading: Reading, came: i64) -> Result<()> {
        let at = Instant::now();
        if let Some(journal) = self.accounts.get_mut(&reading.account) {
            journal.tried = journal.tried.max(Some(reading.began));
        }
        let trades = match reading.trades {
            Ok(trades) => {
                self.failures = 0;
                trades
            }
            // It is not asked more often than when all is well, and not much less often. The
            // bets of somebody new wait for its answer.
            Err(e) => {
                let pause = Duration::from_secs(1 << self.failures.min(5)).min(self.pace.fed);
                self.next = self.next.max(at + pause);
                self.failures = self.failures.saturating_add(1);
                if let Some(journal) = self.accounts.get_mut(&reading.account) {
                    journal.reading = false;
                    journal.due = at + pause;
                    journal.fault = Some(format!("{e:#}"));
                }
                return Ok(());
            }
        };
        let mut totals = BTreeMap::<(i64, String), (Trade, Total)>::new();
        let (mut elsewhere, mut met) = (0, vec![]);
        for trade in trades {
            match self.round_of(&trade, came) {
                Some(start) => {
                    let (first, total) = totals
                        .entry((start, trade.key()))
                        .or_insert_with(|| (trade.clone(), Total::default()));
                    first.time = first.time.min(trade.time);
                    total.add(&trade)?;
                }
                None => elsewhere = elsewhere.max(trade.time),
            }
            met.push(trade);
        }
        let Some(journal) = self.accounts.get_mut(&reading.account) else {
            return Ok(());
        };
        let covered = journal.covered;
        // What a reading brings after others had failed waited for the service to be back.
        let (broken, steady) = (journal.fault.is_some(), journal.steady());
        journal.reading = false;
        journal.fault = None;
        journal.whole = journal.whole.max(Some(reading.began));
        journal.known |= reading.never.is_some();
        journal.read_at = Some(reading.began_ms);
        if reading.deep {
            journal.deep_at = reading.began_ms;
        }
        // The newest tells what it goes by now.
        if let Some(newest) = met.iter().max_by_key(|trade| trade.time) {
            journal.meet(newest);
        }
        journal.elsewhere(elsewhere);
        for ((start, key), (first, total)) in totals {
            let orders = journal.orders.entry(start).or_default();
            let order = orders
                .entry(key)
                .or_insert_with(|| Order::new(&first, came));
            order.trade.time = order.trade.time.min(first.time);
            order.trade.taker = order.trade.taker.max(first.taker);
            if total.qty > order.read.qty {
                if total.qty > order.told.qty {
                    // The newest of it came with this reading, not with a line.
                    order.came = came;
                    order.reread = broken || order.made.unwrap_or(first.time) < steady;
                }
                order.read = total;
            }
        }
        // What the lines should have told of long ago. They may have told of a trade in a
        // round that was not known then.
        let mut missed = false;
        if let Some((_, since)) = covered.filter(|_| self.nameless.is_empty()) {
            for (start, orders) in &mut journal.orders {
                let Some(since) = self.named.get(start).map(|at| since.max(*at)) else {
                    continue;
                };
                for o in orders.values_mut().filter(|o| o.told.qty == ZERO) {
                    let old = came - o.trade.time > MISSED_MS;
                    if old && o.trade.time > since && !o.missed {
                        (o.missed, missed) = (true, true);
                    }
                }
            }
        }
        if missed {
            self.mute = true;
            if came - self.again.1 > AGAIN_MS {
                self.again = (self.again.0 + 1, came);
            }
        }
        journal.due = if !journal.level(self.pace.past) {
            at
        } else if covered.is_some() && !self.mute {
            at + self.pace.fed
        } else {
            at + self.pace.alone
        };
        Ok(())
    }
    /// What to read next, if anything is due.
    fn next(&mut self, t: i64) -> Option<Question> {
        let at = Instant::now();
        if at < self.next {
            return None;
        }
        let (account, journal) = self
            .accounts
            .iter_mut()
            .filter(|(_, j)| !j.reading && j.due <= at)
            .min_by_key(|(_, j)| j.due)?;
        journal.reading = true;
        let (from, deep) = journal.from(t);
        let orders = journal.orders.values().flatten();
        Some(Question {
            account: account.clone(),
            from,
            deep,
            new: !journal.known,
            roles: orders
                .filter(|(_, o)| o.trade.taker.is_some())
                .map(|(key, _)| key.clone())
                .collect(),
            over: self.over(t),
        })
    }
    /// What the ledger does not have yet of the rounds that Predict has as well, in the order
    /// it happened.
    fn ready(&self, cfg: &Config) -> Vec<Item> {
        let mut items = vec![];
        for (account, journal) in &self.accounts {
            let level = journal.level(self.pace.past);
            let watched = journal.watched(self.pace.past);
            for (start, orders) in &journal.orders {
                let Some(market) = self.rounds.get(start) else {
                    continue;
                };
                let opens = start - self.length;
                let level = level || watched.is_some_and(|since| since <= opens);
                for (key, order) in orders {
                    let total = order.known(level);
                    if total.qty <= order.given {
                        continue;
                    }
                    let trade = order.trade.clone();
                    let limit = cfg.expiry_for(&poly::id(account), trade.side);
                    // Nobody could have copied a buy from before Predict opened the round,
                    // whether the bot was at work or not.
                    let early = trade.side == Side::Buy && trade.time < opens;
                    let late = order.came - trade.time > limit;
                    let before = if trade.time < journal.added {
                        Some("加入 Poly 名单前的下注")
                    } else if trade.time < journal.since && late && !early {
                        Some("机器人启动前的下注")
                    } else {
                        None
                    };
                    items.push(Item {
                        start: *start,
                        key: key.clone(),
                        total,
                        came: order.came,
                        reread: order.reread,
                        made: order.made.unwrap_or(trade.time),
                        order: order.hash(),
                        trade,
                        market: market.clone(),
                        before,
                    });
                }
            }
        }
        // Times are whole seconds. What was bought and sold within one was bought first.
        items.sort_by_key(|i| (i.trade.time, i.trade.side == Side::Sell, i.came));
        items
    }
    fn given(&mut self, items: &[Item]) {
        for i in items {
            if let Some(order) = self
                .accounts
                .get_mut(&i.trade.account)
                .and_then(|j| j.orders.get_mut(&i.start))
                .and_then(|orders| orders.get_mut(&i.key))
            {
                order.given = order.given.max(i.total.qty);
            }
        }
    }
    /// What of the accounts is still to be saved for the lists.
    fn notes(&self) -> Vec<Note> {
        let new = self.accounts.iter();
        new.filter(|(_, j)| j.elsewhere.1 || j.name.1)
            .map(|(account, j)| Note {
                account: account.clone(),
                elsewhere: j.elsewhere.0,
                name: j.name.0.clone(),
            })
            .collect()
    }
    /// They have been saved. What is newer by now has not.
    fn noted(&mut self, notes: Vec<Note>) {
        for note in notes {
            if let Some(j) = self.accounts.get_mut(&note.account) {
                j.elsewhere.1 = j.elsewhere.0 != note.elsewhere;
                j.name.1 = j.name.0 != note.name;
            }
        }
    }
    /// Whether the service can be read. None before the first answer.
    fn state(&self) -> Option<std::result::Result<(), String>> {
        if let Some((a, why)) = self
            .accounts
            .iter()
            .find_map(|(a, j)| Some((a, j.fault.as_ref()?)))
        {
            let who = poly::label(a, &self.accounts[a].note);
            return Some(Err(format!("读取 {who} 的成交失败：{why}")));
        }
        self.accounts
            .values()
            .any(|j| j.read_at.is_some())
            .then_some(Ok(()))
    }
    /// Whether a bet is seen as soon as it is on the chain. None before that is known.
    fn feed(&self, t: i64) -> Option<std::result::Result<(), String>> {
        if self.accounts.is_empty() {
            return None;
        }
        if let Some(why) = self.blind.as_ref().filter(|_| !self.knows(t)) {
            return Some(Err(format!("查不到这几场在 Polymarket 的编号：{why}")));
        }
        if self.lines.is_empty() {
            let faults = self.faults.values().cloned().collect::<Vec<_>>();
            return (!faults.is_empty())
                .then(|| Err(format!("Polygon 节点 {}", faults.join("；"))));
        }
        if self.mute {
            let why = "Polygon 节点漏推了成交，已重新连接，等它推送下一笔";
            return Some(Err(why.to_owned()));
        }
        Some(Ok(()))
    }
}

/// One page of the trades of an account.
fn page(v: &Value, account: &str) -> Result<(Vec<Trade>, Option<String>)> {
    let rows = v["data"].as_array().context("接口的回答无法识别")?;
    let (mut trades, mut odd) = (vec![], None);
    for row in rows {
        match poly::trade(row) {
            Ok(trade) => {
                ensure!(trade.account == account, "接口给的是别的账号的成交");
                trades.push(trade);
            }
            // One that makes no sense must not hide the others.
            Err(e) => odd = Some(e),
        }
    }
    if let Some(e) = odd.filter(|_| trades.is_empty()) {
        return Err(e);
    }
    let more = &v["pagination"];
    let cursor = more["next_cursor"].as_str().filter(|x| !x.is_empty());
    let next = cursor.filter(|_| more["has_more"] == true);
    Ok((trades, next.map(str::to_owned)))
}
impl ReadClients {
    /// The trades of an account since `from`, in milliseconds: all of them, or with `took`
    /// only those in which it took an offer and not those in which one of its own was taken.
    async fn poly_trades(&self, account: &str, from: i64, took: bool) -> Result<Vec<Trade>> {
        let mut params = vec![
            ("user", address(account)?),
            ("taker_only", took.to_string()),
            ("limit", ROWS.to_string()),
            ("start", (from.max(1000) / 1000).to_string()),
        ];
        let mut all = vec![];
        for _ in 0..PAGES {
            let answer = self.poly_get("v2/trades", &params).await?;
            let (trades, next) = page(&answer, account)?;
            all.extend(trades);
            let Some(next) = next else {
                break;
            };
            params.retain(|(name, _)| *name != "cursor");
            params.push(("cursor", next));
        }
        Ok(all)
    }
    /// Whether the account has never made a trade.
    async fn poly_never(&self, account: &str) -> Result<bool> {
        let params = [
            ("user", address(account)?),
            ("taker_only", "false".to_owned()),
            ("limit", "1".to_owned()),
            ("start", "1".to_owned()),
        ];
        let answer = self.poly_get("v2/trades", &params).await?;
        Ok(page(&answer, account)?.0.is_empty())
    }
    /// The tokens of the rounds with these starts, as far as Polymarket has them.
    async fn poly_tokens(&self, series: &str, starts: BTreeSet<i64>) -> Result<Tokens> {
        let mut params = vec![("limit", starts.len().to_string())];
        params.extend(
            starts
                .iter()
                .map(|x| ("slug", poly::round_name(series, *x))),
        );
        let answer = self.poly_list("events", &params).await?;
        let (mut tokens, mut odd) = (Tokens::new(), None);
        for event in answer.as_array().context("接口的回答无法识别")? {
            for market in event["markets"].as_array().into_iter().flatten() {
                match poly::tokens(series, market) {
                    Ok(found) => tokens.extend(found),
                    // One that makes no sense must not hide the others.
                    Err(e) => odd = Some(e),
                }
            }
        }
        match odd.filter(|_| tokens.is_empty()) {
            Some(e) => Err(e),
            None => Ok(tokens),
        }
    }
    /// The cash each of the accounts has.
    async fn poly_cash(&self, accounts: &[String]) -> Result<BTreeMap<String, Amount>> {
        let mut all = BTreeMap::<String, Amount>::new();
        for token in DOLLARS {
            let data = self
                .polygon_call(MULTICALL, &balance_calls(token, accounts)?)
                .await?;
            for (account, n) in balance_answers(&data, accounts, None)? {
                let sum = all.entry(account).or_default();
                *sum = sum.plus(poly::millionths(n)?)?;
            }
        }
        Ok(all)
    }
}

/// The sources as they were last reported.
type Shown = BTreeMap<&'static str, std::result::Result<(), String>>;

/// The buy `f` of `i`, and with it those of `left` that are of the same bet. They come out of
/// there. `rule` has what tells them, and is asked for once there is another that may be one.
fn whole_bet<'a>(
    left: &mut VecDeque<(&'a Item, Option<Fill>)>,
    i: &'a Item,
    f: Fill,
    rule: impl Fn(&Fill) -> Result<OneBet>,
) -> Result<Vec<(&'a Item, Fill)>> {
    let mut bet = vec![(i, f)];
    let (mut known, mut n) = (None, 0);
    while let Some((j, new)) = left.get(n) {
        let first = &bet[0].1;
        let here = (&j.trade.account, j.start) == (&i.trade.account, i.start);
        let Some(next) = new.as_ref().filter(|_| here) else {
            n += 1;
            continue;
        };
        // Anything else that it did in the round, or at another time, comes after the bet.
        let on = (next.side, next.dir, next.time) == (Side::Buy, first.dir, first.time);
        if first.side != Side::Buy || !on || i.before.is_some() {
            break;
        }
        let known = match &mut known {
            Some(known) => known,
            none => none.insert(rule(first)?),
        };
        if j.before.is_none() && known.joins(first, next) {
            let part = left.remove(n).and_then(|(j, new)| Some((j, new?)));
            bet.extend(part);
        } else {
            n += 1;
        }
    }
    Ok(bet)
}

/// Hands on what the lines tell while it keeps coming: `hear` takes each piece and says
/// whether it was a trade that nobody knew. It ends once no such trade has followed for
/// `quiet`, or `gather` after the first piece. After a piece that was none there is nothing
/// to wait for.
///
/// Every line tells of the same fill. What a second line says once more is not a log that
/// follows, and must not hold back what is already there.
async fn gathered(
    news: &mut mpsc::Receiver<News>,
    first: News,
    pace: Pace,
    mut hear: impl FnMut(News) -> bool,
) {
    if !hear(first) {
        return;
    }
    let until = Instant::now() + pace.gather;
    let mut still = Instant::now() + pace.quiet;
    while let Ok(Some(more)) = timeout_at(until.min(still), news.recv()).await {
        if hear(more) {
            still = Instant::now() + pace.quiet;
        }
    }
}
impl Network {
    /// Watches the accounts on the list for as long as the program runs. Trouble here ends
    /// nothing else: the rest of the program does not depend on Polymarket.
    pub(super) async fn poly_loop(&self) -> Result<()> {
        self.poly_watch(PACE).await
    }
    pub(super) async fn poly_watch(&self, pace: Pace) -> Result<()> {
        let Some(series) = poly::series(&self.cfg) else {
            return std::future::pending().await;
        };
        loop {
            let (ask, asked) = watch::channel(Wanted::default());
            let (tell, news) = mpsc::channel(256);
            let lines = self.http.polygon_ws.iter().enumerate();
            let lines = lines.map(|(n, url)| line::keep(n, url, asked.clone(), tell.clone(), pace));
            let ended = tokio::select! {
                ended = try_join_all(lines) => ended.map(|_| ()),
                ended = self.poly_desk(&series, pace, ask, news) => ended,
                ended = self.poly_cash_loop(pace) => ended,
            };
            if let Err(e) = ended {
                eprintln!("Poly 监控出错，稍后重新开始：{e:#}");
            }
            sleep(Duration::from_secs(5)).await;
            // What was reported of the sources is reported anew, if there is still a need.
            if let Err(e) = self.poly_forget(&[TRADES, FEED, CASH]).await {
                eprintln!("Poly 监控的状态没有清掉：{e:#}");
            }
        }
    }
    /// Reads the service, puts it together with what the lines tell and hands it to the
    /// ledger.
    async fn poly_desk(
        &self,
        series: &str,
        pace: Pace,
        ask: watch::Sender<Wanted>,
        mut news: mpsc::Receiver<News>,
    ) -> Result<()> {
        let mut desk = Desk::new(series, self.cfg.seconds, pace);
        let mut readings = FuturesUnordered::new();
        let mut looks = FuturesUnordered::new();
        let mut notes = FuturesUnordered::new();
        let mut tick = interval(pace.tick);
        tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let mut listed: Option<Instant> = None;
        let mut shown = Shown::new();
        let (mut again, mut note) = (Instant::now(), Instant::now());
        loop {
            tokio::select! {
                Some(first) = news.recv() => {
                    gathered(&mut news, first, pace, |told| self.poly_hear(&mut desk, told)).await;
                }
                Some(found) = looks.next(), if !looks.is_empty() => {
                    let news = desk.name(found, now());
                    self.poly_new(&desk, news);
                }
                Some(reading) = readings.next(), if !readings.is_empty() => {
                    self.poly_take(&mut desk, reading).await?;
                }
                Some((saved, done)) = notes.next(), if !notes.is_empty() => match done {
                    Ok(()) => desk.noted(saved),
                    Err(e) => {
                        eprintln!("Poly 账号的名字和在其他市场的成交时间没有存上，稍后再存：{e:#}");
                        note = Instant::now() + pace.list;
                    }
                },
                _ = tick.tick() => {
                    if listed.is_none_or(|at| at.elapsed() >= pace.list) {
                        listed = Some(Instant::now());
                        // Behind nothing but the job being written, as the next bet would be.
                        let list = self.db.urgent_run(|c| poly::accounts(c)).await?;
                        desk.list(&list, now());
                    }
                    if desk.accounts.is_empty() {
                        // An outage of what nobody needs is of no interest.
                        if !shown.is_empty() {
                            shown.clear();
                            self.poly_forget(&[TRADES, FEED]).await?;
                        }
                    } else {
                        desk.rounds(self.poly_rounds().await, now());
                    }
                    let wanted = desk.wanted();
                    ask.send_if_modified(|old| {
                        let changed = *old != wanted;
                        *old = wanted;
                        changed
                    });
                }
            }
            if Instant::now() >= again {
                let state = match self.poly_hand_on(&mut desk).await {
                    Ok(()) => desk.state(),
                    Err(e) => {
                        again = Instant::now() + Duration::from_secs(2);
                        Some(Err(format!("写入账本失败：{e:#}")))
                    }
                };
                if let Some(state) = state {
                    self.poly_show(&mut shown, TRADES, state).await?;
                }
            }
            if let Some(state) = desk.feed(now()) {
                self.poly_show(&mut shown, FEED, state).await?;
            }
            let at_once = if desk.failures == 0 { AT_ONCE } else { 1 };
            while readings.len() < at_once
                && self.http.poly_open()
                && let Some(question) = desk.next(now())
            {
                readings.push(self.poly_read(series, question));
            }
            // No bet waits for what only the lists show.
            if notes.is_empty() && Instant::now() >= note {
                let new = desk.notes();
                if !new.is_empty() {
                    notes.push(self.poly_note(new));
                }
            }
            if looks.is_empty() {
                let starts = desk.unnamed(now());
                if !starts.is_empty() {
                    looks.push(self.http.poly_tokens(series, starts));
                }
            }
        }
    }
    /// The rounds on Predict that the bot trades.
    async fn poly_rounds(&self) -> Vec<Market> {
        let cache = self.cache.read().await;
        cache
            .markets
            .values()
            .filter(|m| m.asset == self.cfg.asset && m.seconds == self.cfg.seconds)
            .cloned()
            .collect()
    }
    /// Reports how a source does, if that is news.
    async fn poly_show(
        &self,
        shown: &mut Shown,
        source: &'static str,
        state: std::result::Result<(), String>,
    ) -> Result<()> {
        if shown.get(source) != Some(&state) {
            shown.insert(source, state.clone());
            let grace = self.cfg.health_alert_ms;
            // Ahead of what is waiting, as the next bet does not wait for that either.
            self.db
                .urgent(move |c| record_health(c, source, state, grace, now()))
                .await?;
        }
        Ok(())
    }
    /// Takes back all that was reported of `sources`.
    async fn poly_forget(&self, sources: &'static [&'static str]) -> Result<()> {
        self.db
            .atomic(move |c| {
                for source in sources {
                    for kind in ["health", "why", "outage", "brief"] {
                        c.execute("DELETE FROM kv WHERE key=?", [format!("{kind}:{source}")])?;
                    }
                }
                Ok(())
            })
            .await
    }
    /// Whether it told of a trade that nobody knew.
    fn poly_hear(&self, desk: &mut Desk, news: News) -> bool {
        let news = desk.hear(news);
        let new = news.is_some();
        self.poly_new(desk, news);
        new
    }
    /// What the lines have told and nobody knew. A sale that still has to wait for the
    /// service stops a buy that is on its way.
    fn poly_new(&self, desk: &Desk, news: impl IntoIterator<Item = (Trade, i64)>) {
        for (trade, came) in news {
            let round = desk.round_of(&trade, came);
            let market = round.and_then(|start| desk.rounds.get(&start));
            if trade.side == Side::Sell
                && let (Some(m), Some(dir)) = (market, trade.outcome)
            {
                let (wallet, place) = (poly::id(&trade.account), (came as u64, 0));
                self.engine
                    .notify_target_sell_seen(&m.id, &wallet, dir, place, came);
            }
        }
    }
    async fn poly_take(&self, desk: &mut Desk, reading: Reading) -> Result<()> {
        if reading.never == Some(true)
            && let Some(journal) = desk.accounts.get(&reading.account)
        {
            let (account, added) = (reading.account.clone(), journal.added);
            self.db
                .urgent(move |c| poly::never_traded(c, &account, added, now()))
                .await?;
        }
        let account = reading.account.clone();
        if let Err(e) = desk.take(reading, now())
            && let Some(journal) = desk.accounts.get_mut(&account)
        {
            journal.fault = Some(format!("{e:#}"));
        }
        Ok(())
    }
    async fn poly_read(&self, series: &str, q: Question) -> Reading {
        let (began, began_ms) = (Instant::now(), now());
        let Question { account, from, .. } = &q;
        let asked = async {
            let mut trades = self.http.poly_trades(account, *from, false).await?;
            // The service does not say who took the offer, but it can leave out the others.
            // The lines say it of every fill, so that this is only asked without them.
            let open = |t: &&Trade| {
                let start = poly::round_start(series, &t.slug);
                start.is_some_and(|start| start > q.over) && !q.roles.contains(&t.key())
            };
            if let Some(first) = trades.iter().filter(open).map(|t| t.time).min() {
                let took = self.http.poly_trades(account, first, true).await?;
                let took = took.iter().map(Trade::key).collect::<BTreeSet<_>>();
                for t in trades.iter_mut().filter(|t| t.time >= first) {
                    t.taker = Some(took.contains(&t.key()));
                }
            }
            // One that has no trade at all is likely the wrong address of the right person.
            let never = if q.new && trades.is_empty() {
                self.http.poly_never(account).await.ok()
            } else {
                None
            };
            anyhow::Ok((trades, never))
        };
        let (trades, never) = match asked.await {
            Ok((trades, never)) => (Ok(trades), never),
            Err(e) => (Err(e), None),
        };
        Reading {
            account: q.account,
            began,
            began_ms,
            deep: q.deep,
            trades,
            never,
        }
    }
    /// Gives the ledger what is new.
    async fn poly_hand_on(&self, desk: &mut Desk) -> Result<()> {
        for items in desk.ready(&self.cfg).chunks(STEP) {
            self.poly_give(items.to_vec()).await?;
            desk.given(items);
        }
        Ok(())
    }
    /// Saves them, behind everything else that goes into the ledger. Gives them back with how
    /// that went.
    async fn poly_note(&self, notes: Vec<Note>) -> (Vec<Note>, Result<()>) {
        let all = notes.clone();
        let job = move |c: &Connection| {
            let list = poly::accounts(c)?;
            for note in all.iter().filter(|n| list.contains_key(&n.account)) {
                if note.elsewhere > 0 {
                    let key = format!("last_bet_other:{}", poly::id(&note.account));
                    follow::record_activity_ts(c, &key, note.elsewhere, now())?;
                }
                poly::learn_name(c, &note.account, &note.name)?;
            }
            Ok(())
        };
        (notes, self.db.aside(job).await)
    }
    async fn poly_give(&self, items: Vec<Item>) -> Result<()> {
        let books = {
            let cache = self.cache.read().await;
            let mut books = BTreeMap::<String, Book>::new();
            for m in items.iter().map(|i| &i.market.id) {
                if let Some(book) = cache.books.get(m).filter(|_| !books.contains_key(m)) {
                    books.insert(m.clone(), book.clone());
                }
            }
            books
        };
        let engine = self.engine.clone();
        let can_trade = self.http.has_api();
        let fresh = items.iter().any(|i| i.before.is_none());
        let flushed = now();
        let job = move |c: &Connection| {
            // The user may have taken an account off the list a moment ago.
            let list = poly::accounts(c)?;
            let mut timing = c.prepare_cached("INSERT OR IGNORE INTO timings VALUES(?,?,?,?)")?;
            // Each with what the ledger does not have of it.
            let mut left = VecDeque::with_capacity(items.len());
            for i in items.iter().filter(|i| list.contains_key(&i.trade.account)) {
                let mut new = poly::fresh(c, &i.trade, i.total, &i.market)?;
                if let Some(f) = &mut new {
                    f.hash.clone_from(&i.order);
                }
                left.push_back((i, new));
            }
            while let Some((i, new)) = left.pop_front() {
                let m = &i.market;
                let Some(f) = new else {
                    // A sale that is no news after all: see `poly_new`.
                    if let (Side::Sell, Some(dir)) = (i.trade.side, i.trade.outcome) {
                        let (wallet, place) = (poly::id(&i.trade.account), (i.came as u64, 0));
                        engine.target_sale_void(&m.id, &wallet, dir, place);
                    }
                    continue;
                };
                let t = now();
                let bet = whole_bet(&mut left, i, f, |f| engine.one_bet(c, f, t))?;
                let wallet = &bet[0].1.wallet;
                let behind = Behind::now(c, &engine.cfg, &m.id, wallet, can_trade, t)?;
                let (history, hold) = match i.before {
                    Some(_) => (true, Hold::from(i.before)),
                    None => (behind.any(), behind.hold()),
                };
                let made = bet.iter().map(|(i, _)| i.made).min().unwrap_or(i.made);
                let came = bet.iter().map(|(i, _)| i.came).min().unwrap_or(i.came);
                let reread = bet.iter().any(|(i, _)| i.reread);
                let parts = bet.into_iter().map(|(i, f)| (f, i.came));
                let parts = parts.collect::<Vec<_>>();
                // Its block needs no check of its own: it counts as looked at when it came. A bet
                // from before Predict opened the round waited for that, for up to a day. One
                // that a break had held up came when that was over. The decision on several
                // parts goes by the last of them.
                let (first, last) = (&parts[0].0, &parts[parts.len() - 1].0);
                if !history && !reread && first.time >= m.trade_open() {
                    timing.execute(rusqlite::params![&last.id, made, came, flushed])?;
                }
                let seen = Observation {
                    fill: first,
                    market: m,
                    book: books.get(&m.id),
                    observed: came,
                    now: t,
                    history,
                };
                engine.ingest_poly_bet(c, &parts, seen, hold)?;
            }
            Ok(())
        };
        // What can be traded on goes before everything that waits for the ledger. An order it
        // makes waits for the disk with its send marker, and so does this.
        let done = if fresh {
            self.db.urgent_unsynced(job).await
        } else {
            self.db.atomic(job).await
        };
        // The engine may have noted a waiting exit that was then rolled back.
        done.inspect_err(|_| self.engine.mark_exits_dirty())
    }

    /// Looks at the cash of the accounts, and at that of one just added within seconds.
    async fn poly_cash_loop(&self, pace: Pace) -> Result<()> {
        let mut shown = Shown::new();
        let mut last: Option<(Vec<String>, Instant)> = None;
        let mut misses = 0;
        loop {
            let list = self.db.run(|c| poly::accounts(c)).await?;
            let accounts = list.into_keys().collect::<Vec<_>>();
            let due = last
                .as_ref()
                .is_none_or(|(of, at)| *of != accounts || at.elapsed() >= CASH_EVERY);
            if due && !accounts.is_empty() {
                last = Some((accounts.clone(), Instant::now()));
                match self.http.poly_cash(&accounts).await {
                    Ok(found) => {
                        misses = 0;
                        let limit = self.cfg.threshold;
                        self.db
                            .atomic(move |c| poly::save_cash(c, &found, limit, now()))
                            .await?;
                        self.poly_show(&mut shown, CASH, Ok(())).await?;
                    }
                    // Public nodes refuse a request now and then.
                    Err(e) => {
                        misses += 1;
                        if misses >= CASH_TRIES {
                            let why = Err(format!("{e:#}"));
                            self.poly_show(&mut shown, CASH, why).await?;
                        }
                    }
                }
            }
            if accounts.is_empty() {
                (misses, last) = (0, None);
                if !shown.is_empty() {
                    shown.clear();
                    self.poly_forget(&[CASH]).await?;
                }
            }
            sleep(pace.list).await;
        }
    }
}
