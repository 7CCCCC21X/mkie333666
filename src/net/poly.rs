//! What the accounts on Polymarket bet, as it happens, and the cash they hold.
//!
//! Two public sources tell of a trade there, and neither asks for a login. The live feed has
//! the trades of everybody in the rounds one asks for, right after the match. The data
//! service has those of one account, for whoever asks, a little later. The feed knows nothing
//! of what happened while the connection was down, and of an order that was filled in pieces
//! it may not have every one. So the service is read all the time as well and has the last
//! word. The two are put together by what a trade is about (see [`Trade::key`]): the ledger
//! gets what either of them has of an order beyond what it was given before.
//!
//! When a connection of the feed has come about, what it tells waits until the service has
//! been read once more. A sale is followed by the share of the holding that it was, and what
//! was bought while nobody listened would be missing from that holding.
//!
//! All of it runs beside the feeds of BNB Chain and Predict and can end neither. It is at
//! rest while no account is on the list. The console and the bot are two programs, so the
//! list is looked at every few seconds.
use super::{
    Network, backoff,
    chain::Behind,
    http::ReadClients,
    many::{balance_answers, balance_calls},
    socket::{self, Socket},
};
use crate::{
    config::{Config, MULTICALL},
    engine::{Hold, Observation},
    follow,
    poly::{self, Total, Trade},
    protocol::{Book, Market, Side},
    units::{Amount, ZERO, address, now},
};
use anyhow::{Context, Result, ensure};
use futures_util::{SinkExt, StreamExt, stream::FuturesUnordered};
use rusqlite::Connection;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    time::Duration,
};
use tokio::{
    sync::{mpsc, watch},
    time::{Instant, MissedTickBehavior, interval, sleep, timeout, timeout_at},
};
use yawc::{Frame, OpCode};

#[cfg(test)]
mod tests;

/// The names of the three among the data sources.
pub const TRADES: &str = "Poly 成交";
pub const FEED: &str = "Poly 推送";
pub const CASH: &str = "Poly 余额";

/// How far back the first reading of an account goes: over the round that runs, and what was
/// bought for it before it began.
const BACK_MS: i64 = 30 * 60_000;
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
/// How many accounts are read at the same time, and the longest one reading may take.
const AT_ONCE: usize = 4;
const READING: Duration = Duration::from_secs(8);
/// How many trades go into the ledger in one step, so that a long list does not keep others
/// from it.
const STEP: usize = 40;
/// The trades of a round are asked for until this long after its end.
const AFTER_END_MS: i64 = 30_000;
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
    /// From one reading of an account to the next while the feed tells of its trades, …
    fed: Duration,
    /// … while it does not, …
    alone: Duration,
    /// … and after the feed has told of one. The service may have more of the same order.
    after: Duration,
    /// Between the starts of two requests.
    apart: Duration,
    /// The pieces of an order come one right after the other. They are handed on together
    /// once nothing has followed for `quiet`, or `gather` after the first one.
    quiet: Duration,
    gather: Duration,
    /// The feed closes a connection that says nothing.
    ping: Duration,
    /// Somebody trades in the round that runs all the time. A connection over which no trade
    /// has come for this long is a dead one, whatever else comes over it.
    silent: Duration,
}
const PACE: Pace = Pace {
    tick: Duration::from_millis(250),
    list: Duration::from_secs(2),
    fed: Duration::from_secs(5),
    alone: Duration::from_secs(2),
    after: Duration::from_secs(1),
    apart: Duration::from_millis(200),
    quiet: Duration::from_millis(40),
    gather: Duration::from_millis(150),
    ping: Duration::from_secs(5),
    silent: Duration::from_secs(30),
};

/// Whose trades the feed is to tell of, and in which rounds. No connection without rounds.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Wanted {
    rounds: BTreeSet<String>,
    accounts: BTreeSet<String>,
}
/// What comes from the feed.
enum News {
    /// A connection has come about and has asked for the rounds.
    Up,
    /// The first trade of anybody has come over it.
    Works,
    /// It is gone, with the reason unless none is needed any more.
    Down(Option<String>),
    /// A trade of an account on the list, and when it came.
    Trade(Trade, i64),
}

/// What an account did on one side of one round in one transaction: an order that was filled,
/// perhaps in pieces.
struct Order {
    /// The first piece that came, with the time of the earliest.
    trade: Trade,
    /// The most that one reading of the service has had of it.
    read: Total,
    /// What the feed has told of it, and the size and price of each piece. Two that look the
    /// same count once: only the service can tell them apart from one that came twice.
    told: Total,
    pieces: BTreeSet<(Amount, Amount)>,
    /// When the last new piece came.
    came: i64,
    /// Shares of it that the ledger has.
    given: Amount,
}
impl Order {
    fn new(trade: &Trade, came: i64) -> Self {
        Self {
            trade: trade.clone(),
            read: Total::default(),
            told: Total::default(),
            pieces: BTreeSet::new(),
            came,
            given: ZERO,
        }
    }
    /// All that is known of it. `level`: whether what the feed told counts yet.
    fn known(&self, level: bool) -> Total {
        if level && self.told.qty > self.read.qty {
            self.told
        } else {
            self.read
        }
    }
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
    /// Whether the service has been read since the feed's connection came about.
    level: bool,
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
            level: false,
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
    market: Market,
    /// Why it is only taken in: it was made before anybody could have copied it.
    before: Option<&'static str>,
}

struct Desk {
    pace: Pace,
    series: String,
    /// The length of a round, in milliseconds.
    length: i64,
    accounts: BTreeMap<String, Journal>,
    /// The rounds on Predict by their start.
    rounds: BTreeMap<i64, Market>,
    /// Since when the feed's connection has been up.
    up: Option<Instant>,
    /// The next request goes out no earlier. Later after one that failed.
    next: Instant,
    failures: u32,
}
impl Desk {
    fn new(series: &str, seconds: i64, pace: Pace) -> Self {
        Self {
            pace,
            series: series.to_owned(),
            length: seconds * 1000,
            accounts: BTreeMap::new(),
            rounds: BTreeMap::new(),
            up: None,
            next: Instant::now(),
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
    }
    /// Takes over the rounds that Predict has, and forgets those that are long over.
    fn rounds(&mut self, markets: Vec<Market>, t: i64) {
        self.rounds
            .extend(markets.into_iter().map(|m| (m.start, m)));
        let since = t - KEPT_MS - self.length;
        self.rounds.retain(|start, _| *start > since);
        for journal in self.accounts.values_mut() {
            while let Some(entry) = journal.orders.first_entry().filter(|e| *e.key() <= since) {
                // Predict never had that round.
                let missed = entry.remove().into_values().filter(|o| o.given == ZERO);
                if let Some(time) = missed.map(|o| o.trade.time).max() {
                    journal.elsewhere(time);
                }
            }
        }
    }
    /// What the feed is to tell of: the round that runs and the next one, and for a moment
    /// the one before.
    fn wanted(&self, t: i64) -> Wanted {
        if self.accounts.is_empty() {
            return Wanted::default();
        }
        let first = (t - AFTER_END_MS).div_euclid(self.length) * self.length;
        let last = t.div_euclid(self.length) * self.length + self.length;
        Wanted {
            rounds: (first..=last)
                .step_by(self.length as usize)
                .map(|start| poly::round_name(&self.series, start))
                .collect(),
            accounts: self.accounts.keys().cloned().collect(),
        }
    }
    /// The start of the round that a trade is in. None in any other market, and in a round
    /// that is long over.
    fn round_of(&self, trade: &Trade, t: i64) -> Option<i64> {
        let start = poly::round_start(&self.series, &trade.slug)?;
        (trade.outcome.is_some() && start > t - KEPT_MS - self.length).then_some(start)
    }
    /// Takes in what comes from the feed. Returns whether it tells of anything that was not
    /// known yet.
    fn hear(&mut self, news: News) -> Result<bool> {
        let at = Instant::now();
        match news {
            News::Up => {
                self.up = Some(at);
                for journal in self.accounts.values_mut() {
                    (journal.level, journal.due) = (false, at);
                }
            }
            News::Works => {}
            News::Down(_) => {
                self.up = None;
                for journal in self.accounts.values_mut() {
                    journal.due = journal.due.min(at + self.pace.alone);
                }
            }
            News::Trade(trade, came) => {
                let start = self.round_of(&trade, came);
                let after = at + self.pace.after;
                let Some(journal) = self.accounts.get_mut(&trade.account) else {
                    return Ok(false);
                };
                journal.meet(&trade);
                let Some(start) = start else {
                    journal.elsewhere(trade.time);
                    return Ok(false);
                };
                let orders = journal.orders.entry(start).or_default();
                let order = orders
                    .entry(trade.key())
                    .or_insert_with(|| Order::new(&trade, came));
                order.trade.time = order.trade.time.min(trade.time);
                journal.due = journal.due.min(after);
                if !order.pieces.insert((trade.qty, trade.price)) {
                    return Ok(false);
                }
                order.told.add(&trade)?;
                if order.told.qty > order.read.qty {
                    order.came = came;
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }
    /// Takes in what a reading has come to. `came` is when it did.
    fn take(&mut self, reading: Reading, came: i64) -> Result<()> {
        let at = Instant::now();
        let trades = match reading.trades {
            Ok(trades) => {
                self.failures = 0;
                trades
            }
            Err(e) => {
                let pause = Duration::from_secs(1 << self.failures.min(5)).min(READING * 4);
                self.next = self.next.max(at + pause);
                self.failures = self.failures.saturating_add(1);
                if let Some(journal) = self.accounts.get_mut(&reading.account) {
                    journal.reading = false;
                    journal.due = at + self.pace.fed;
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
        let level = self.up.is_none_or(|up| reading.began >= up);
        let every = if self.up.is_some() {
            self.pace.fed
        } else {
            self.pace.alone
        };
        let Some(journal) = self.accounts.get_mut(&reading.account) else {
            return Ok(());
        };
        journal.reading = false;
        journal.fault = None;
        journal.level |= level;
        journal.known |= reading.never.is_some();
        // A reading that was under way when the feed's connection came about has to be
        // followed by another at once.
        journal.due = if level { at + every } else { at };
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
            if total.qty > order.read.qty {
                if total.qty > order.told.qty {
                    order.came = came;
                }
                order.read = total;
            }
        }
        Ok(())
    }
    /// The account to read next, from when, and whether that goes back far.
    fn next(&mut self, t: i64) -> Option<(String, i64, bool, bool)> {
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
        self.next = at + self.pace.apart;
        let (from, deep) = journal.from(t);
        Some((account.clone(), from, deep, !journal.known))
    }
    /// What the ledger does not have yet of the rounds that Predict has as well, in the order
    /// it happened.
    fn ready(&self, cfg: &Config) -> Vec<Item> {
        let mut items = vec![];
        for (account, journal) in &self.accounts {
            for (start, orders) in &journal.orders {
                let Some(market) = self.rounds.get(start) else {
                    continue;
                };
                for (key, order) in orders {
                    let total = order.known(journal.level);
                    if total.qty <= order.given {
                        continue;
                    }
                    let trade = order.trade.clone();
                    let limit = cfg.expiry_for(&poly::id(account), trade.side);
                    let before = if trade.time < journal.added {
                        Some("加入 Poly 名单前的下注")
                    } else if trade.time < journal.since && order.came - trade.time > limit {
                        Some("机器人启动前的下注")
                    } else {
                        None
                    };
                    items.push(Item {
                        start: *start,
                        key: key.clone(),
                        trade,
                        total,
                        came: order.came,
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
    /// The trades of an account since `from`, in milliseconds. It took the offer in some of
    /// them, and had one of its own taken in others.
    async fn poly_trades(&self, account: &str, from: i64) -> Result<Vec<Trade>> {
        let mut params = vec![
            ("user", address(account)?),
            ("taker_only", "false".to_owned()),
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
    /// The cash each of the accounts has.
    async fn poly_cash(&self, accounts: &[String]) -> Result<BTreeMap<String, Amount>> {
        const TO_WEI: u128 = 1_000_000_000_000;
        let mut all = BTreeMap::<String, Amount>::new();
        for token in DOLLARS {
            let data = self
                .polygon_call(MULTICALL, &balance_calls(token, accounts)?)
                .await?;
            for (account, n) in balance_answers(&data, accounts, None)? {
                let n = Amount(n.0.checked_mul(TO_WEI).context("余额超出范围")?);
                let sum = all.entry(account).or_default();
                *sum = sum.plus(n)?;
            }
        }
        Ok(all)
    }
}

/// The sources as they were last reported.
type Shown = BTreeMap<&'static str, std::result::Result<(), String>>;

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
            let ended = tokio::select! {
                ended = self.poly_feed(asked, tell, pace) => ended,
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
    /// Reads the service, puts it together with what the feed tells and hands it to the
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
        let mut tick = interval(pace.tick);
        tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let mut listed: Option<Instant> = None;
        let mut shown = Shown::new();
        let mut again = Instant::now();
        loop {
            tokio::select! {
                Some(first) = news.recv() => {
                    self.poly_hear(&mut desk, &mut shown, first).await?;
                    let until = Instant::now() + pace.gather;
                    while let Ok(Some(more)) =
                        timeout_at(until.min(Instant::now() + pace.quiet), news.recv()).await
                    {
                        self.poly_hear(&mut desk, &mut shown, more).await?;
                    }
                }
                Some(reading) = readings.next(), if !readings.is_empty() => {
                    self.poly_take(&mut desk, reading).await?;
                }
                _ = tick.tick() => {
                    if listed.is_none_or(|at| at.elapsed() >= pace.list) {
                        listed = Some(Instant::now());
                        let list = self.db.run(|c| poly::accounts(c)).await?;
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
                    let wanted = desk.wanted(now());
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
            while readings.len() < AT_ONCE
                && let Some((account, from, deep, ask)) = desk.next(now())
            {
                readings.push(self.poly_read(account, from, deep, ask));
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
            self.health_of(source, state).await?;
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
    async fn poly_hear(&self, desk: &mut Desk, shown: &mut Shown, news: News) -> Result<()> {
        let mut sold = None;
        match &news {
            News::Works => self.poly_show(shown, FEED, Ok(())).await?,
            News::Down(Some(why)) if !desk.accounts.is_empty() => {
                self.poly_show(shown, FEED, Err(why.clone())).await?;
            }
            News::Trade(trade, came) if trade.side == Side::Sell => {
                let round = desk.round_of(trade, *came);
                let market = round.and_then(|start| desk.rounds.get(&start));
                if let (Some(m), Some(dir)) = (market, trade.outcome) {
                    sold = Some((m.id.clone(), poly::id(&trade.account), dir, *came));
                }
            }
            _ => {}
        }
        match (desk.hear(news), sold) {
            // A sale that has to wait for the service still stops a buy that is on its way.
            (Ok(true), Some((market, wallet, dir, came))) => {
                let place = (came as u64, 0);
                self.engine
                    .notify_target_sell_seen(&market, &wallet, dir, place, came);
            }
            // A trade that cannot be counted is one that makes no sense.
            (Err(e), _) => eprintln!("Poly 推送里有一笔成交无法计入：{e:#}"),
            _ => {}
        }
        Ok(())
    }
    async fn poly_take(&self, desk: &mut Desk, reading: Reading) -> Result<()> {
        if reading.never == Some(true)
            && let Some(journal) = desk.accounts.get(&reading.account)
        {
            let (account, added) = (reading.account.clone(), journal.added);
            self.db
                .atomic(move |c| poly::never_traded(c, &account, added, now()))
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
    async fn poly_read(&self, account: String, from: i64, deep: bool, new: bool) -> Reading {
        let (began, began_ms) = (Instant::now(), now());
        let asked = async {
            let trades = self.http.poly_trades(&account, from).await?;
            // One that has no trade at all is likely the wrong address of the right person.
            let never = if new && trades.is_empty() {
                self.http.poly_never(&account).await.ok()
            } else {
                None
            };
            anyhow::Ok((trades, never))
        };
        let (trades, never) = match timeout(READING, asked).await {
            Ok(Ok((trades, never))) => (Ok(trades), never),
            Ok(Err(e)) => (Err(e), None),
            Err(_) => (Err(anyhow::anyhow!("接口没有及时回答")), None),
        };
        Reading {
            account,
            began,
            began_ms,
            deep,
            trades,
            never,
        }
    }
    /// Gives the ledger what is new, and saves the names and the bets in other markets.
    async fn poly_hand_on(&self, desk: &mut Desk) -> Result<()> {
        for items in desk.ready(&self.cfg).chunks(STEP) {
            self.poly_give(items.to_vec()).await?;
            desk.given(items);
        }
        for (account, journal) in &mut desk.accounts {
            let (other, name) = (&mut journal.elsewhere, &mut journal.name);
            if !(other.1 || name.1) {
                continue;
            }
            let (account, time, called) = (account.clone(), other.0, name.0.clone());
            self.db
                .atomic(move |c| {
                    if time > 0 {
                        let key = format!("last_bet_other:{}", poly::id(&account));
                        follow::record_activity_ts(c, &key, time, now())?;
                    }
                    poly::learn_name(c, &account, &called)
                })
                .await?;
            (other.1, name.1) = (false, false);
        }
        Ok(())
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
        let job = move |c: &Connection| {
            // The user may have taken an account off the list a moment ago.
            let list = poly::accounts(c)?;
            for i in &items {
                let m = &i.market;
                if !list.contains_key(&i.trade.account) {
                    continue;
                }
                let Some(f) = poly::fresh(c, &i.trade, i.total, m)? else {
                    continue;
                };
                let t = now();
                let behind = Behind::now(c, &engine.cfg, &m.id, &f.wallet, can_trade, t)?;
                let (history, hold) = match i.before {
                    Some(_) => (true, Hold::from(i.before)),
                    None => (behind.any(), behind.hold()),
                };
                let seen = Observation {
                    fill: &f,
                    market: m,
                    book: books.get(&m.id),
                    observed: i.came,
                    now: t,
                    history,
                };
                engine.ingest_poly(c, seen, hold)?;
            }
            Ok(())
        };
        // What can be traded on goes before everything that waits for the ledger.
        let done = if fresh {
            self.db.urgent(job).await
        } else {
            self.db.atomic(job).await
        };
        // The engine may have noted a waiting exit that was then rolled back.
        done.inspect_err(|_| self.engine.mark_exits_dirty())
    }

    /// Keeps a connection to the live feed while there is somebody to watch.
    async fn poly_feed(
        &self,
        mut asked: watch::Receiver<Wanted>,
        tell: mpsc::Sender<News>,
        pace: Pace,
    ) -> Result<()> {
        let mut failures = 0;
        loop {
            if asked.wait_for(|w| !w.rounds.is_empty()).await.is_err() {
                return Ok(());
            }
            let began = Instant::now();
            let ended = self.poly_line(&mut asked, &tell, pace).await;
            if tell
                .send(News::Down(ended.err().map(|e| format!("{e:#}"))))
                .await
                .is_err()
            {
                return Ok(());
            }
            if began.elapsed() > Duration::from_secs(60) {
                failures = 0;
            }
            backoff(&mut failures).await;
        }
    }
    /// One connection. Ends without an error once nobody is to be watched any more.
    async fn poly_line(
        &self,
        asked: &mut watch::Receiver<Wanted>,
        tell: &mpsc::Sender<News>,
        pace: Pace,
    ) -> Result<()> {
        let connecting = socket::connect(self.http.poly_feed.clone(), false, None);
        let mut ws = timeout(Duration::from_secs(10), connecting)
            .await
            .map_err(|_| anyhow::anyhow!("连接超时"))??;
        let mut on = BTreeSet::new();
        let mut ping = interval(pace.ping);
        ping.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let (mut heard, mut works, mut up) = (Instant::now(), false, false);
        loop {
            let wanted = asked.borrow_and_update().clone();
            if wanted.rounds.is_empty() {
                return Ok(());
            }
            // The next round before the one that is over is given up.
            for round in wanted.rounds.difference(&on) {
                socket::send(&mut ws, subscription("subscribe", round)).await?;
            }
            for round in on.difference(&wanted.rounds) {
                socket::send(&mut ws, subscription("unsubscribe", round)).await?;
            }
            on = wanted.rounds;
            if !up {
                up = true;
                tell.send(News::Up).await?;
            }
            loop {
                let frame = tokio::select! {
                    frame = ws.next_frame() => {
                        frame.map_err(|_| anyhow::anyhow!("连接断开"))?
                    }
                    changed = asked.changed() => {
                        changed?;
                        break;
                    }
                    _ = ping.tick() => {
                        let silent = heard.elapsed();
                        let secs = silent.as_secs();
                        ensure!(silent < pace.silent, "已经 {secs} 秒没有收到任何人的成交");
                        say(&mut ws, "ping").await?;
                        continue;
                    }
                };
                match frame.opcode() {
                    OpCode::Text | OpCode::Binary => {}
                    OpCode::Close => anyhow::bail!("服务端关闭了连接"),
                    _ => continue,
                }
                // Empty texts and plain words answer the pings.
                let Ok(message) = serde_json::from_slice::<Value>(frame.payload()) else {
                    continue;
                };
                let came = now();
                for v in told(&message) {
                    heard = Instant::now();
                    if !works {
                        works = true;
                        tell.send(News::Works).await?;
                    }
                    let who = v["proxyWallet"].as_str().unwrap_or_default();
                    if !wanted.accounts.contains(&who.to_ascii_lowercase()) {
                        continue;
                    }
                    match poly::trade(v) {
                        Ok(trade) => tell.send(News::Trade(trade, came)).await?,
                        Err(e) => eprintln!("Poly 推送里有一笔成交无法识别：{e:#}"),
                    }
                }
            }
        }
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

/// Asks the feed for the trades of a round, or no longer to tell of them.
fn subscription(action: &str, round: &str) -> Value {
    let filters = json!({"event_slug": round}).to_string();
    let topic = json!({"topic": "activity", "type": "trades", "filters": filters});
    json!({"action": action, "subscriptions": [topic]})
}
/// The trades in a message of the feed, if it is about any.
fn told(message: &Value) -> &[Value] {
    if message["topic"] != "activity" {
        return &[];
    }
    match &message["payload"] {
        Value::Array(all) => all,
        one @ Value::Object(_) => std::slice::from_ref(one),
        _ => &[],
    }
}
async fn say(ws: &mut Socket, word: &'static str) -> Result<()> {
    timeout(Duration::from_secs(5), ws.send(Frame::text(word)))
        .await
        .map_err(|_| anyhow::anyhow!("发送超时"))?
        .map_err(|_| anyhow::anyhow!("连接断开"))
}
