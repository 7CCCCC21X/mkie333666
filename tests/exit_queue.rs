//! What becomes of a follow-sell that cannot go out at the moment the trader sells: it
//! waits, is tried again for 20 seconds, and only then is given up. Paper orders only; the
//! live ones are in `src/net/exchange/reconcile/tests.rs`.
use anyhow::{Context, Result};
use predict_cluster::{
    config::{Config, Watchlist, read_json},
    db,
    engine::{
        Decision, Engine, ExitGap, ExitWait, Hold, Observation, PENDING_EXITS_KEY, PendingExit,
        QUEUED_EXIT_TTL_MS, load_pending_exits,
    },
    orders::{self, Intent, Portfolio, Receipt, Status},
    protocol::{
        Book,
        Direction::{self, D, U},
        Fill, Market,
        Side::{self, Buy, Sell},
        keccak,
    },
    replay::Simulation,
    risk::{CopyMode, Risk, WalletRule},
    units::{Amount, ZERO},
};
use rusqlite::Connection;
use std::{collections::BTreeMap, path::Path};

const LIMIT: i64 = QUEUED_EXIT_TTL_MS;
const WAITS: &str = "等待退出排队";

fn a(v: &str) -> Amount {
    v.parse().unwrap()
}
fn bids(levels: &[(&str, &str)]) -> Vec<(Amount, Amount)> {
    levels.iter().map(|(p, q)| (a(p), a(q))).collect()
}

/// A decision as the ledger keeps it.
#[derive(Debug)]
struct Row {
    reason: String,
    intent: Option<String>,
    history: bool,
    note: String,
}
struct Sim {
    e: Engine,
    w: Watchlist,
    m: Market,
    c: Connection,
    /// The book that comes with a fill. `None` while the link is down.
    b: Option<Book>,
    t: i64,
    n: u64,
}
impl Sim {
    /// The first account has bought 1000 shares, and the bot its own share of that.
    fn new() -> Result<Self> {
        let w = Watchlist::load("watchlist.json")?;
        let cfg = Config::load("config.json")?;
        let m = read_json::<Simulation>("simulation.json")?.market(Path::new("fixtures"))?;
        let t = m.start + 30_000;
        let mut s = Self {
            e: Engine::new(&cfg, &w),
            w,
            m,
            c: db::memory()?,
            b: None,
            t,
            n: 0,
        };
        s.quotes(&[("0.49", "100")]);
        assert_eq!(s.trade(0, U, Buy, "1000")?.reason, "BUY");
        assert!(s.held()? > a("9"));
        s.later(1_000);
        Ok(s)
    }
    /// The same, with every account's position on its own.
    fn independent() -> Result<Self> {
        let s = Self::new()?;
        let mut r = Risk::of(&s.e.cfg);
        r.copy_mode = CopyMode::Independent;
        db::put(&s.c, "risk", &r)?;
        Ok(s)
    }
    /// A book of this moment with these bids.
    fn quotes(&mut self, levels: &[(&str, &str)]) {
        self.b = Some(Book {
            time: self.t,
            bids: bids(levels),
            asks: bids(&[("0.51", "100")]),
        });
    }
    /// Time passes and the book goes on ticking, if there is one.
    fn later(&mut self, ms: i64) {
        self.t += ms;
        if let Some(b) = &mut self.b {
            b.time = self.t;
        }
    }
    fn fill(&mut self, person: usize, dir: Direction, side: Side, qty: &str) -> Fill {
        self.n += 1;
        let qty = a(qty);
        Fill {
            id: format!("56:tx:{}", self.n),
            tx: keccak(format!("tx:{}", self.n)),
            hash: keccak(format!("order:{}", self.n)),
            wallet: self.w.accounts[person].address.clone(),
            block: 2,
            index: self.n,
            time: self.t,
            market: self.m.id.clone(),
            side,
            dir,
            taker: true,
            qty,
            cash: qty.cost(a("0.5")).unwrap(),
            fee: ZERO,
            fee_in_cash: side == Sell,
        }
    }
    fn decide(&mut self, f: &Fill, history: bool, hold: Hold<'_>) -> Result<Decision> {
        db::write(&mut self.c, |c| {
            let o = Observation {
                fill: f,
                market: &self.m,
                book: self.b.as_ref(),
                observed: self.t,
                now: self.t,
                history,
            };
            self.e.ingest_with_note(c, o, f, hold)
        })
    }
    /// A trade of an account at 0.5, seen at once.
    fn trade(&mut self, person: usize, dir: Direction, side: Side, qty: &str) -> Result<Decision> {
        let f = self.fill(person, dir, side, qty);
        self.decide(&f, false, Hold::default())
    }
    /// The first account sells, and the sale has to wait.
    fn waits(&mut self, qty: &str) -> Result<String> {
        let d = self.trade(0, U, Sell, qty)?;
        assert_eq!(d.reason, WAITS, "{:?}", d.note);
        Ok(format!("56:tx:{}", self.n))
    }
    /// The market's book moves to these bids.
    fn tick(&mut self, levels: &[(&str, &str)]) -> Result<Vec<Decision>> {
        self.quotes(levels);
        let b = self.b.clone().unwrap();
        db::write(&mut self.c, |c| {
            self.e.on_book_update(c, &self.m, &b, self.t)
        })
    }
    /// What the timer does.
    fn expire(&mut self) -> Result<usize> {
        db::write(&mut self.c, |c| self.e.expire_pending_exits(c, self.t))
    }
    fn held(&self) -> Result<Amount> {
        self.held_with(0)
    }
    /// Our shares that follow this account.
    fn held_with(&self, person: usize) -> Result<Amount> {
        let p = Portfolio::load(&self.c, &self.e.cfg, self.t)?;
        Ok(
            p.find_open_for(&self.m.id, &self.w.accounts[person].address)
                .map_or(ZERO, |(_, p)| p.qty),
        )
    }
    fn queue(&self) -> Result<Vec<PendingExit>> {
        load_pending_exits(&self.c)
    }
    fn paused(&self) -> Result<bool> {
        db::flag(&self.c, "pause")
    }
    fn gap(&self) -> Result<Option<ExitGap>> {
        db::get(&self.c, &format!("exit_gap:{}", self.m.id))
    }
    fn row(&self, id: &str) -> Result<Row> {
        Ok(self.c.query_row(
            "SELECT d.reason,d.intent,d.history,coalesce(n.detail,'') FROM decisions d
             LEFT JOIN decision_notes n ON n.id=d.id WHERE d.id=?",
            [id],
            |r| {
                Ok(Row {
                    reason: r.get(0)?,
                    intent: r.get(1)?,
                    history: r.get(2)?,
                    note: r.get(3)?,
                })
            },
        )?)
    }
    /// The orders made for the sale `id`, oldest first.
    fn orders(&self, id: &str) -> Result<Vec<Intent>> {
        let mut q = self
            .c
            .prepare("SELECT data FROM intents WHERE source=? ORDER BY rowid")?;
        let rows = q
            .query_map([id], |r| r.get::<_, String>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        rows.iter().map(|x| Ok(serde_json::from_str(x)?)).collect()
    }
    fn alerts(&self, kind: &str) -> Result<Vec<String>> {
        let mut q = self
            .c
            .prepare("SELECT body FROM alerts WHERE kind=? ORDER BY rowid")?;
        Ok(q.query_map([kind], |r| r.get(0))?
            .collect::<rusqlite::Result<_>>()?)
    }
    /// Nothing says that the sale was missed.
    fn untroubled(&self) -> Result<()> {
        assert!(!self.paused()?);
        assert!(self.gap()?.is_none());
        assert_eq!(self.alerts("暂停新开仓")?, Vec::<String>::new());
        assert_eq!(self.alerts("未卖出")?, Vec::<String>::new());
        Ok(())
    }
}

/// How far two amounts are apart, for shares worked out by proportion.
fn close(x: Amount, y: Amount) -> bool {
    x.saturating_sub(y) < a("0.0001") && y.saturating_sub(x) < a("0.0001")
}

#[test]
fn a_sale_waits_for_a_usable_book_and_then_goes_out() -> Result<()> {
    for lost in ["stale", "missing"] {
        let mut s = Sim::new()?;
        let held = s.held()?;
        // The book stopped a moment before the trader sold everything.
        match lost {
            "stale" => s.b.as_mut().unwrap().time = s.t - s.e.cfg.book_age - 1,
            _ => s.b = None,
        }
        let id = s.waits("1000")?;
        s.untroubled()?;
        assert_eq!(s.held()?, held);
        let queue = s.queue()?;
        assert_eq!(queue.len(), 1);
        assert_eq!(queue[0].waiting, ExitWait::Book);
        assert!(s.row(&id)?.note.contains("盘口没有更新"), "{lost}");
        assert!(s.e.has_pending_exits_for(&s.m.id));
        assert_eq!(s.e.next_wait_deadline(), Some(s.t + LIMIT + 1));

        // A book that is still too old changes nothing.
        s.later(1_500);
        let old = Book {
            time: s.t - s.e.cfg.book_age - 1,
            bids: bids(&[("0.49", "100")]),
            asks: bids(&[("0.51", "100")]),
        };
        let none = db::write(&mut s.c, |c| s.e.on_book_update(c, &s.m, &old, s.t))?;
        assert!(none.is_empty());
        assert_eq!(s.held()?, held);

        // The next one does. The sale goes out in full, 2 seconds late.
        s.later(500);
        let sold = s.tick(&[("0.49", "100")])?;
        assert_eq!(sold.len(), 1);
        assert_eq!(sold[0].reason, "SELL");
        assert_eq!(s.held()?, ZERO);
        s.untroubled()?;
        assert!(s.queue()?.is_empty() && !s.e.has_pending_exits());
        assert_eq!(s.e.next_wait_deadline(), None);
        let orders = s.orders(&id)?;
        assert_eq!(orders.len(), 1);
        assert_eq!(orders[0].filled.qty, held);
        let row = s.row(&id)?;
        assert_eq!(
            (row.reason.as_str(), row.history),
            ("SELL", false),
            "{lost}"
        );
        assert_eq!(row.intent.as_deref(), Some(orders[0].hash.as_str()));
        assert!(row.note.contains("排队 2000 毫秒"), "{}", row.note);
        // One message about the sale. The buy came with the note on a new account.
        let told = s.alerts("模拟跟单")?;
        assert!(told.len() == 1 && told[0].contains("目标卖涨"), "{told:?}");
        // Nothing is left to try or to give up.
        s.later(LIMIT * 2);
        assert!(s.tick(&[("0.49", "100")])?.is_empty());
        assert_eq!(s.expire()?, 0);
        s.untroubled()?;
    }
    Ok(())
}

#[test]
fn a_sale_waits_for_the_terms_to_be_read_again_but_a_buy_does_not() -> Result<()> {
    let mut s = Sim::new()?;
    let valid = std::mem::replace(&mut s.m.valid_until, s.t - 1);
    let id = s.waits("1000")?;
    assert_eq!(s.queue()?[0].waiting, ExitWait::Terms);
    s.untroubled()?;
    s.later(1_000);
    assert_eq!(s.trade(1, U, Buy, "1000")?.reason, "市场不符或不可交易");
    assert!(s.tick(&[("0.49", "100")])?.is_empty());
    s.later(1_000);
    s.m.valid_until = valid;
    assert_eq!(s.tick(&[("0.49", "100")])?.len(), 1);
    assert_eq!(s.held()?, ZERO);
    assert_eq!(s.row(&id)?.reason, "SELL");
    s.untroubled()
}

#[test]
fn a_sale_waits_for_bids_at_its_floor_and_never_goes_below_it() -> Result<()> {
    let mut s = Sim::new()?;
    // Sold at 0.5 on average, so ours goes for 0.47 or more.
    let floor = a("0.5").minus(s.e.cfg.sell_slip)?;
    assert_eq!(floor, a("0.47"));
    s.quotes(&[("0.46", "1000")]);
    let id = s.waits("1000")?;
    assert_eq!(s.queue()?[0].waiting, ExitWait::Depth);
    assert!(s.row(&id)?.note.contains("卖出底价 0.47"));
    for _ in 0..5 {
        s.later(3_000);
        assert!(s.tick(&[("0.46", "1000")])?.is_empty());
    }
    s.untroubled()?;
    // Only a part of these bids is at the floor, and exactly that part is taken.
    s.later(1_000);
    s.tick(&[("0.47", "3"), ("0.46", "1000")])?;
    s.later(1_000);
    s.tick(&[("0.48", "100"), ("0.46", "1000")])?;
    assert_eq!(s.held()?, ZERO);
    let orders = s.orders(&id)?;
    assert_eq!(orders.len(), 2);
    assert_eq!(orders[0].filled.qty, a("3"));
    for i in orders {
        assert_eq!(i.limit, floor);
        assert!(i.expected.worst >= floor);
    }
    s.untroubled()
}

/// Bids for less than the venue's smallest order are as good as none.
#[test]
fn a_sale_waits_for_bids_of_the_smallest_order() -> Result<()> {
    let mut s = Sim::new()?;
    s.m.min_qty = a("1");
    s.quotes(&[("0.49", "0.9")]);
    let id = s.waits("1000")?;
    assert_eq!(s.queue()?[0].waiting, ExitWait::Depth);
    s.later(1_000);
    assert!(s.tick(&[("0.49", "0.99")])?.is_empty() && s.orders(&id)?.is_empty());
    s.later(1_000);
    assert_eq!(s.tick(&[("0.49", "100")])?.len(), 1);
    assert_eq!(s.held()?, ZERO);
    s.untroubled()
}

#[test]
fn a_thin_book_takes_a_part_and_the_rest_follows_when_there_are_bids() -> Result<()> {
    let mut s = Sim::new()?;
    let held = s.held()?;
    s.quotes(&[("0.49", "4")]);
    let d = s.trade(0, U, Sell, "1000")?;
    let id = format!("56:tx:{}", s.n);
    assert_eq!(d.reason, "SELL");
    assert_eq!(s.held()?, held.minus(a("4"))?);
    s.untroubled()?;
    let queue = s.queue()?;
    assert_eq!((queue[0].waiting, queue[0].rest), (ExitWait::Depth, true));
    assert!(s.row(&id)?.note.contains("先卖了一部分"));
    // The bids are used up.
    s.later(1_000);
    assert!(s.tick(&[("0.30", "100")])?.is_empty());
    s.later(1_000);
    assert_eq!(s.tick(&[("0.48", "100")])?.len(), 1);
    assert_eq!(s.held()?, ZERO);
    assert!(s.queue()?.is_empty());
    s.untroubled()?;
    let orders = s.orders(&id)?;
    assert_eq!(orders.len(), 2);
    // Both sold all they were for, each at the bids of its moment.
    for i in &orders {
        assert_eq!((i.status, i.filled.qty), (Status::Filled, i.expected.qty));
    }
    assert_eq!(orders[0].filled.qty.plus(orders[1].filled.qty)?, held);
    // The decision keeps the order it was made with. Each part is reported.
    assert_eq!(s.row(&id)?.intent.as_ref(), Some(&orders[0].hash));
    assert_eq!(s.alerts("模拟跟单")?.len(), 2);
    Ok(())
}

/// A sale nothing ever takes is given up after 20 seconds and not a moment before, with
/// the unsold shares on record. Opening pauses, except when the trader is still in, only
/// the price was in the way, and nothing of the exit has been sold.
#[test]
fn a_sale_that_cannot_go_out_for_twenty_seconds_is_reported() -> Result<()> {
    const LATE: &str = "卖出信号过期";
    const PRICE: &str = "深度、限价或起订量";
    // What stands in the way, the trader's sale, the reason in the end, whether opening pauses.
    for (what, qty, reason, pauses) in [
        ("book", "1000", LATE, true),
        ("book", "500", LATE, true),
        ("terms", "500", LATE, true),
        ("price", "1000", PRICE, true),
        ("price", "500", PRICE, false),
        ("part", "1000", "SELL", true),
        ("part", "500", "SELL", true),
    ] {
        let mut s = Sim::new()?;
        let case = format!("{what} {qty}");
        let start = s.held()?;
        match what {
            "book" => s.b = None,
            "terms" => s.m.valid_until = s.t - 1,
            "price" => s.quotes(&[("0.40", "1000")]),
            _ => s.quotes(&[("0.49", "2")]),
        }
        s.trade(0, U, Sell, qty)?;
        let id = format!("56:tx:{}", s.n);
        let held = s.held()?;
        assert_eq!(held < start, what == "part", "{case}");
        assert_eq!(s.queue()?.len(), 1, "{case}");
        s.untroubled()?;

        // Until the last moment it is only tried again.
        s.later(LIMIT);
        assert_eq!(s.expire()?, 0, "{case}");
        if what != "book" {
            assert!(s.tick(&[("0.40", "1000")])?.is_empty(), "{case}");
        }
        s.untroubled()?;
        s.later(1);
        assert_eq!(s.expire()?, 1, "{case}");
        assert!(s.queue()?.is_empty() && !s.e.has_pending_exits());
        assert_eq!(s.held()?, held);
        assert_eq!(s.paused()?, pauses, "{case}");
        let (loud, soft) = (s.alerts("暂停新开仓")?, s.alerts("未卖出")?);
        assert_eq!((loud.len(), soft.len()), (pauses.into(), (!pauses).into()));
        let text = loud.first().or(soft.first()).context("no alert")?;
        assert!(
            text.contains("份没卖出") && text.contains("排队 20 秒到期"),
            "{case}: {text}"
        );
        let row = s.row(&id)?;
        assert_eq!(row.reason, reason, "{case}");
        assert!(row.note.contains("份没卖出"), "{case}: {}", row.note);
        let gap = s.gap()?.with_context(|| format!("no gap: {case}"))?;
        let ideal = if qty == "1000" {
            ZERO
        } else {
            Amount(start.0 / 2)
        };
        assert_eq!(gap.actual_qty, held, "{case}");
        assert!(close(gap.ideal_qty, ideal), "{case}: {gap:?}");
        assert_eq!(gap.gap_qty, held.minus(gap.ideal_qty)?, "{case}");
        assert_eq!(gap.fill_id, id);

        // It is over: good bids no longer sell anything, and nothing is reported twice.
        s.m.valid_until = i64::MAX;
        s.later(1_000);
        assert!(s.tick(&[("0.49", "1000")])?.is_empty(), "{case}");
        assert_eq!((s.held()?, s.expire()?), (held, 0));
        assert_eq!(s.alerts("暂停新开仓")?.len() + s.alerts("未卖出")?.len(), 1);
    }
    Ok(())
}

/// What could not be sold is told, however little it is. Opening pauses for it only when it
/// is worth at least the smallest buy: one share, whichever way the exit ends.
#[test]
fn a_rest_of_next_to_no_value_does_not_stop_opening() -> Result<()> {
    // Of 1000 shares the trader sells `first`, and we our part of them. Then the others go,
    // and nobody bids. How the exit ends, and whether opening pauses.
    for (first, how, pauses) in [
        ("998.8", "timer", false),
        ("998.8", "book", false),
        ("900", "timer", false),
        ("900", "book", false),
        ("900", "closed", false),
        ("890", "timer", true),
        ("890", "book", true),
        ("890", "closed", true),
        // Without a record of the market, nothing is known to be small.
        ("998.8", "unknown", true),
    ] {
        let case = format!("{first} {how}");
        let mut s = Sim::independent()?;
        // As on the venue. The simulation has smaller sizes.
        s.m.min_value = a("1");
        if how != "unknown" {
            db::put(&s.c, &format!("market_meta:{}", s.m.id), &s.m)?;
        }
        if how == "closed" {
            s.later(s.m.end - s.t - 6_000);
        }
        assert_eq!(s.trade(0, U, Sell, first)?.reason, "SELL", "{case}");
        let rest = s.held()?;
        assert!(rest >= s.m.min_qty, "{case}: {rest}");
        assert_eq!(rest < s.m.min_value, first != "890", "{case}: {rest}");
        s.later(1_000);
        s.quotes(&[("0.40", "1000")]);
        let others = a("1000").minus(a(first))?.to_string();
        let id = s.waits(&others)?;
        s.untroubled()?;
        s.later(if how == "closed" { 5_000 } else { LIMIT + 1 });
        if ["book", "closed"].contains(&how) {
            assert!(s.tick(&[("0.40", "1000")])?.is_empty(), "{case}");
        } else {
            assert_eq!(s.expire()?, 1, "{case}");
        }

        // Told once, and on record.
        assert!(s.queue()?.is_empty(), "{case}");
        assert_eq!(s.paused()?, pauses, "{case}");
        let (loud, soft) = (s.alerts("暂停新开仓")?, s.alerts("未卖出")?);
        assert_eq!((loud.len(), soft.len()), (pauses.into(), (!pauses).into()));
        let text = loud.first().or(soft.first()).context("no alert")?;
        assert!(text.contains("份没卖出"), "{case}: {text}");
        let small = "。只剩零头，不用处理，没有因此暂停开仓";
        assert_eq!(text.ends_with(small), !pauses, "{case}: {text}");
        assert!(s.row(&id)?.note.contains("份没卖出"), "{case}");
        let gap = s.gap()?.with_context(|| format!("no gap: {case}"))?;
        assert_eq!((gap.gap_qty, s.held()?), (rest, rest), "{case}");

        // Another account's buy in the same round is followed, or not.
        if how != "closed" {
            s.quotes(&[("0.49", "100")]);
            let reason = s.trade(1, U, Buy, "1000")?.reason;
            assert_eq!(reason == "BUY", !pauses, "{case}: {reason}");
        }
    }

    // Less than the venue takes in one sale is not even tried.
    for (first, pauses) in [("900", false), ("890", true)] {
        let mut s = Sim::new()?;
        s.m.min_value = a("1");
        assert_eq!(s.trade(0, U, Sell, first)?.reason, "SELL");
        s.later(1_000);
        s.m.min_qty = a("2");
        let others = a("1000").minus(a(first))?.to_string();
        let d = s.trade(0, U, Sell, &others)?;
        assert_eq!(d.reason, "深度、限价或起订量", "{first}");
        assert!(d.note.context("no note")?.contains("不到最小下单量"));
        assert_eq!(s.paused()?, pauses, "{first}");
        assert_eq!(s.gap()?.context("no gap")?.gap_qty, s.held()?);
    }

    // Nor when it has waited: by the time bids are back, or its time is up, the smallest
    // sale is more than what is left. With the trader gone that needs a person just the same.
    // The trader sells `first` of 1000 shares and then `second`, which has to wait.
    for (first, second, how, pauses) in [
        ("900", "100", "book", false),
        ("890", "110", "book", true),
        ("900", "100", "timer", false),
        ("890", "110", "timer", true),
        // A trader who keeps 60 shares has not left: what we still hold goes with their
        // next sale, and that one says so if it cannot.
        ("890", "50", "book", false),
        ("890", "50", "timer", false),
    ] {
        let case = format!("{first} {second} {how}");
        let mut s = Sim::new()?;
        s.m.min_value = a("1");
        assert_eq!(s.trade(0, U, Sell, first)?.reason, "SELL", "{case}");
        s.later(1_000);
        s.quotes(&[("0.40", "1000")]);
        let id = s.waits(second)?;
        s.untroubled()?;
        s.m.min_qty = a("2");
        db::put(&s.c, &format!("market_meta:{}", s.m.id), &s.m)?;
        if how == "book" {
            s.later(1_000);
            assert!(s.tick(&[("0.49", "1000")])?.is_empty(), "{case}");
        } else {
            s.later(LIMIT + 1);
            assert_eq!(s.expire()?, 1, "{case}");
        }
        assert!(s.queue()?.is_empty(), "{case}");
        let row = s.row(&id)?;
        assert_eq!(row.reason, "深度、限价或起订量", "{case}");
        assert!(row.note.contains("不到最小下单量"), "{case}: {}", row.note);
        assert_eq!(s.paused()?, pauses, "{case}");
        let loud = s.alerts("暂停新开仓")?;
        assert_eq!(loud.len(), usize::from(pauses), "{case}: {loud:?}");
        if let Some(text) = loud.first() {
            let end = "份没卖出，不到最小下单量，下不了单。目标已经平仓，已暂停开仓，请核对持仓";
            assert!(text.ends_with(end), "{case}: {text}");
        }
        // What a person has to look at is on record. A rest that is left alone is not.
        let gap = s.gap()?.map(|g| (g.gap_qty, g.reason));
        let stuck = (s.held()?, "排队退出时剩下的不到最小下单量".to_owned());
        assert_eq!(gap, pauses.then_some(stuck), "{case}");
        // Told once: nothing more comes of the same exit.
        s.later(1_000);
        assert!(s.tick(&[("0.49", "1000")])?.is_empty(), "{case}");
        assert_eq!(
            (s.expire()?, s.alerts("暂停新开仓")?.len()),
            (0, loud.len())
        );
    }
    Ok(())
}

/// The bids come back at the last moment, or a moment later and before the timer has run.
#[test]
fn bids_that_come_back_after_twenty_seconds_sell_nothing() -> Result<()> {
    for (late, sold) in [(0, true), (1, false)] {
        let mut s = Sim::new()?;
        s.quotes(&[("0.40", "1000")]);
        let id = s.waits("1000")?;
        s.later(LIMIT + late);
        assert_eq!(s.tick(&[("0.49", "1000")])?.len(), usize::from(sold));
        assert_eq!((s.held()? == ZERO, s.paused()?), (sold, !sold));
        assert!(s.queue()?.is_empty());
        assert_eq!(s.row(&id)?.intent.is_some(), sold);
    }
    Ok(())
}

/// The 20 seconds are for a sale we heard of in time. One that was old news when it came
/// is not followed, whether or not it had to wait.
#[test]
fn a_sale_that_came_too_late_is_not_sold_from_the_queue_either() -> Result<()> {
    for behind_an_order in [false, true] {
        let mut s = Sim::new()?;
        let held = s.held()?;
        let f = s.fill(1, U, Buy, "1000");
        let q = orders::quote(&s.m, s.b.as_ref().unwrap(), U, Buy, a("5"), a("0.52"))?;
        let other = Intent::plan(&f, 2, a("5"), a("0.52"), a("0.5"), q);
        if behind_an_order {
            assert!(db::write(&mut s.c, |c| other.reserve(c))?);
        }
        let mut late = s.fill(0, U, Sell, "1000");
        late.time -= s.e.cfg.expiry + 1;
        let d = s.decide(&late, false, Hold::default())?;
        if behind_an_order {
            assert_eq!(d.reason, WAITS);
            db::write(&mut s.c, |c| {
                let none = Receipt::default();
                orders::reconcile(c, &s.e.cfg, &other.hash, Status::Cancelled, none, s.t)
            })?;
            s.later(1_000);
            assert!(s.tick(&[("0.49", "100")])?.is_empty());
        }
        assert_eq!(s.row(&late.id)?.reason, "卖出信号过期");
        assert_eq!(s.held()?, held);
        assert!(s.paused()? && s.queue()?.is_empty());
        assert_eq!(s.gap()?.context("no gap")?.gap_qty, held);
    }
    Ok(())
}

/// A fill gets a second order only for a sale, and only after an order that is over for
/// certain and that the venue did not decide against.
#[test]
fn only_an_unsent_or_filled_sale_gets_another_order() -> Result<()> {
    for (side, status, why, again) in [
        (Sell, Status::Cancelled, Some("VOID_BEFORE_SEND"), true),
        (Sell, Status::Cancelled, Some("NOT_SENT:HTTP_400"), true),
        (Sell, Status::Filled, None, true),
        (Sell, Status::Cancelled, Some("EXPIRED"), false),
        (Sell, Status::Cancelled, None, false),
        (Buy, Status::Cancelled, Some("VOID_BEFORE_SEND"), false),
    ] {
        let mut s = Sim::new()?;
        let b = s.b.clone().unwrap();
        let f = s.fill(0, U, side, "1000");
        let (budget, limit) = match side {
            Buy => (a("2"), a("0.52")),
            Sell => (a("4"), a("0.47")),
        };
        let order = |s: &Sim, seq: u32| -> Result<Intent> {
            let q = orders::quote(&s.m, &b, U, side, budget, limit)?;
            Ok(Intent::plan(&f, seq, budget, limit, a("0.5"), q))
        };
        let first = order(&s, 2)?;
        let second = order(&s, 3)?;
        let made = db::write(&mut s.c, |c| {
            assert!(first.reserve(c)?);
            assert!(!second.reserve(c)?, "two open orders");
            let got = match status {
                Status::Filled => first.receipt(),
                _ => Receipt::default(),
            };
            orders::reconcile(c, &s.e.cfg, &first.hash, status, got, s.t)?;
            Intent::update_meta(c, &first.hash, why.map(str::to_owned), None, None, None)?;
            second.reserve(c)
        })?;
        assert_eq!(made, again, "{side:?} {status:?} {why:?}");
    }
    Ok(())
}

/// A stop that a person has to look at also stops waiting exits. They end as not sold.
#[test]
fn nothing_is_sold_while_trading_is_stopped() -> Result<()> {
    for (what, says) in [
        ("lock", "市场被冻结"),
        ("emergency", "紧急停止"),
        ("reorg", "链重组停机"),
    ] {
        let mut s = Sim::new()?;
        let held = s.held()?;
        let good = s.b.take();
        let id = s.waits("1000")?;
        match what {
            "lock" => db::put(&s.c, &format!("lock:{}", s.m.id), &true)?,
            _ => db::put(&s.c, what, &true)?,
        }
        s.b = good;
        for _ in 0..4 {
            s.later(5_000);
            assert!(s.tick(&[("0.49", "100")])?.is_empty(), "{what}");
            assert_eq!(s.expire()?, 0);
        }
        s.later(1);
        assert!(s.tick(&[("0.49", "100")])?.is_empty(), "{what}");
        assert_eq!(s.expire()?, 1, "{what}");
        assert_eq!(s.held()?, held);
        assert!(s.paused()?);
        let row = s.row(&id)?;
        assert_eq!(row.reason, "卖出信号过期");
        assert!(row.note.contains(says), "{what}: {}", row.note);
    }
    Ok(())
}

/// One bad answer of a node or of the venue's trade list used to turn a sale into
/// bookkeeping, and pause. It now waits for the next answer.
#[test]
fn a_sale_waits_out_a_short_fault_of_a_source() -> Result<()> {
    let current = |s: &Sim| -> Result<()> {
        let wallet = &s.w.accounts[0].address;
        db::put(&s.c, &format!("verified:{}:{wallet}", s.m.id), &s.t)?;
        db::put(&s.c, &format!("cursor:marketId:{}", s.m.id), &s.t)?;
        db::put(&s.c, "health:BSC RPC", &true)
    };
    let short = Hold {
        why: Some("REST对账过期"),
        brief: true,
    };
    let mut s = Sim::new()?;
    let held = s.held()?;
    current(&s)?;
    let late = s.t - s.e.cfg.reconcile_ms - 1;
    db::put(&s.c, &format!("cursor:marketId:{}", s.m.id), &late)?;
    let sale = s.fill(0, U, Sell, "1000");
    let d = s.decide(&sale, true, short)?;
    assert_eq!(d.reason, WAITS, "{:?}", d.note);
    s.untroubled()?;
    let queue = s.queue()?;
    assert!(queue[0].sources && queue[0].waiting == ExitWait::Sources);
    assert!(s.row(&sale.id)?.note.contains("REST对账过期"));
    // Followed like any other sale, so it counts as one.
    assert!(!s.row(&sale.id)?.history);
    // A good book alone does not make up for the source.
    s.later(1_000);
    assert!(s.tick(&[("0.49", "100")])?.is_empty());
    assert_eq!(s.held()?, held);
    // Another one that fails meanwhile holds it as well.
    s.later(1_000);
    current(&s)?;
    db::put(&s.c, "health:BSC RPC", &false)?;
    assert!(s.tick(&[("0.49", "100")])?.is_empty());
    s.later(1_000);
    current(&s)?;
    assert_eq!(s.tick(&[("0.49", "100")])?.len(), 1);
    assert_eq!(s.held()?, ZERO);
    s.untroubled()?;

    // A buy at such a moment is not followed later. It stays bookkeeping.
    let mut s = Sim::new()?;
    let buy = s.fill(1, D, Buy, "1000");
    assert_eq!(s.decide(&buy, true, short)?.reason, "历史补账");
    assert!(s.row(&buy.id)?.history);

    // Any other fault leaves the trader's holding in doubt. As before, nothing is sold on
    // that, and a person has to look.
    let mut s = Sim::new()?;
    let sale = s.fill(0, U, Sell, "1000");
    let doubt = Hold::from(Some("目标持仓待核验、REST对账过期"));
    assert_eq!(s.decide(&sale, true, doubt)?.reason, "历史补账");
    assert!(s.row(&sale.id)?.history);
    assert!(s.queue()?.is_empty());
    assert!(s.paused()? && s.gap()?.is_some());
    Ok(())
}

/// What the trader holds when it is our turn decides, not what they held when they sold.
#[test]
fn shares_the_trader_has_bought_back_are_not_sold() -> Result<()> {
    // Sold, bought back, and the hundredths of our position that stay.
    for (sold, back, keep) in [
        ("1000", "1000", 100),
        ("1000", "1500", 100),
        ("1000", "500", 50),
        ("500", "250", 75),
        ("500", "500", 100),
        ("1000", "4", 0),
        ("500", "4", 50),
    ] {
        let case = format!("sold {sold}, bought back {back}");
        let mut s = Sim::new()?;
        let held = s.held()?;
        s.b = None;
        let id = s.waits(sold)?;
        s.later(1_000);
        let again = s.trade(0, U, Buy, back)?;
        assert!(again.intent.is_none(), "{case}: {}", again.reason);
        assert_eq!(s.held()?, held, "{case}");
        s.later(1_000);
        let orders = s.tick(&[("0.49", "100")])?;
        let expected = Amount(held.0 / 100 * keep);
        assert!(close(s.held()?, expected), "{case}: {}", s.held()?);
        assert_eq!(orders.is_empty(), keep == 100, "{case}");
        assert!(s.queue()?.is_empty());
        s.untroubled()?;
        let row = s.row(&id)?;
        if keep == 100 {
            assert_eq!(row.reason, "目标已买回", "{case}");
            assert!(row.note.starts_with("目标又买回到 "), "{}", row.note);
            assert!(row.intent.is_none());
        } else {
            assert_eq!(row.reason, "SELL", "{case}");
        }
        // Their next sale is followed from what each side holds by then.
        if keep > 0 {
            s.later(1_000);
            let left = s.held()?;
            let total = a("1000").minus(a(sold))?.plus(a(back))?;
            let half = Amount(total.0 / 2).to_string();
            assert_eq!(s.trade(0, U, Sell, &half)?.reason, "SELL", "{case}");
            assert!(close(s.held()?, Amount(left.0 / 2)), "{case}");
            s.untroubled()?;
        }
    }
    Ok(())
}

/// The trader sells again while the first sale waits. The second stands for both, with
/// its own 20 seconds.
#[test]
fn a_second_sale_takes_the_one_that_waits_along() -> Result<()> {
    // The second one can go at once: one order for everything.
    let mut s = Sim::new()?;
    let held = s.held()?;
    s.b = None;
    let first = s.waits("500")?;
    s.later(2_000);
    s.quotes(&[("0.49", "100")]);
    assert_eq!(s.trade(0, U, Sell, "250")?.reason, "SELL");
    let second = format!("56:tx:{}", s.n);
    assert!(close(s.held()?, Amount(held.0 / 4)));
    assert!(s.queue()?.is_empty());
    assert_eq!(
        (s.orders(&first)?.len(), s.orders(&second)?.len()),
        (0, 1),
        "one order for both"
    );
    let row = s.row(&first)?;
    assert_eq!((&*row.reason, &*row.note), ("已并入后一笔跟卖", ""));
    s.untroubled()?;

    // The second one has to wait too.
    let mut s = Sim::new()?;
    s.b = None;
    let first = s.waits("500")?;
    s.later(15_000);
    let second = s.waits("500")?;
    let queue = s.queue()?;
    assert_eq!(queue.len(), 1);
    assert_eq!(queue[0].fill.id, second);
    assert_eq!(
        (queue[0].target_before, queue[0].target_after),
        (a("1000"), ZERO)
    );
    assert_eq!(s.row(&first)?.reason, "已并入后一笔跟卖");
    // The first one's time is up; the second one's is not.
    s.later(6_000);
    assert_eq!(s.expire()?, 0);
    assert_eq!(s.tick(&[("0.49", "100")])?.len(), 1);
    assert_eq!(s.held()?, ZERO);
    assert_eq!(s.row(&second)?.reason, "SELL");
    s.untroubled()?;

    // In between the trader bought most of it back: from 1000 over 200 and 1000 to 500.
    // Ours halves as well. Following each step on its own would leave a tenth.
    let mut s = Sim::new()?;
    let held = s.held()?;
    s.b = None;
    s.waits("800")?;
    s.later(1_000);
    s.trade(0, U, Buy, "800")?;
    s.later(1_000);
    s.waits("500")?;
    s.later(1_000);
    assert_eq!(s.tick(&[("0.49", "100")])?.len(), 1);
    assert!(close(s.held()?, Amount(held.0 / 2)), "{}", s.held()?);
    s.untroubled()
}

/// An order of ours holds a live market up for seconds, so nothing is opened in one with
/// an exit that can go any moment. An exit that only waits for its price does not count
/// while the trader is still in.
#[test]
fn a_waiting_exit_goes_before_a_buy_in_its_market() -> Result<()> {
    // The other account buys the moment the book is back, before the exit has been tried.
    let mut s = Sim::independent()?;
    s.b = None;
    s.waits("500")?;
    s.quotes(&[("0.49", "100")]);
    assert_eq!(s.trade(1, U, Buy, "1000")?.reason, "旧仓未确认平仓");
    assert_eq!(s.tick(&[("0.49", "100")])?.len(), 1);
    s.later(4_000);
    assert_eq!(s.trade(1, U, Buy, "1000")?.reason, "BUY");

    // Reduced, and the bids are too low: the buy goes ahead.
    let mut s = Sim::independent()?;
    s.quotes(&[("0.30", "100")]);
    s.waits("500")?;
    assert_eq!(s.trade(1, U, Buy, "1000")?.reason, "BUY");
    // Left altogether, with the same bids: the exit comes first.
    let mut s = Sim::independent()?;
    s.quotes(&[("0.30", "100")]);
    s.waits("1000")?;
    assert_eq!(s.trade(1, U, Buy, "1000")?.reason, "旧仓未确认平仓");
    Ok(())
}

/// Every exit has its own floor. One that waits for its price leaves the others free to go.
#[test]
fn a_waiting_exit_does_not_hold_up_that_of_another_account() -> Result<()> {
    let mut s = Sim::independent()?;
    assert_eq!(s.trade(1, U, Buy, "1000")?.reason, "BUY");
    s.later(1_000);
    s.b = None;
    // The first account sold at 0.5, the second one at 0.4.
    let first = s.waits("1000")?;
    let mut f = s.fill(1, U, Sell, "1000");
    f.cash = f.qty.cost(a("0.4"))?;
    assert_eq!(s.decide(&f, false, Hold::default())?.reason, WAITS);
    assert_eq!(s.queue()?.len(), 2);

    s.later(1_000);
    assert_eq!(s.tick(&[("0.40", "100")])?.len(), 1);
    assert_eq!((s.held()? > ZERO, s.held_with(1)?), (true, ZERO));
    let queue = s.queue()?;
    assert!(queue.len() == 1 && queue[0].fill.id == first);
    assert_eq!(queue[0].waiting, ExitWait::Depth);

    s.later(1_000);
    assert_eq!(s.tick(&[("0.47", "100")])?.len(), 1);
    assert_eq!(s.held()?, ZERO);
    s.untroubled()
}

/// The trader sells while our buy is still open. The report says that the shares will be
/// sold only if an exit really waits for that; otherwise a person has to do it.
#[test]
fn a_sale_behind_an_open_buy_is_only_called_queued_when_it_is() -> Result<()> {
    for backfilled in [false, true] {
        let mut s = Sim::independent()?;
        let leader = s.w.accounts[1].address.clone();
        let f = s.fill(1, U, Buy, "1000");
        let b = s.b.clone().unwrap();
        let q = orders::quote(&s.m, &b, U, Buy, a("5"), a("0.52"))?;
        let buy = Intent::plan(&f, 2, a("5"), a("0.52"), a("0.5"), q);
        db::write(&mut s.c, |c| {
            Engine::verify_target(c, &s.m.id, &leader, 2, [a("1000"), ZERO], s.t)?;
            assert!(buy.reserve(c)?);
            Ok(())
        })?;
        s.later(500);
        let f = s.fill(1, U, Sell, "1000");
        let d = s.decide(&f, backfilled, Hold::default())?;
        assert_eq!(d.reason, if backfilled { "历史补账" } else { WAITS });
        assert_eq!(s.queue()?.len(), usize::from(!backfilled));

        s.later(500);
        db::write(&mut s.c, |c| {
            let filled = buy.receipt();
            orders::reconcile(c, &s.e.cfg, &buy.hash, Status::Filled, filled, s.t)
        })?;
        assert!(s.paused()?);
        let said = s.alerts("暂停新开仓")?.join("\n");
        let sold = s.tick(&[("0.49", "100")])?.len();
        if backfilled {
            assert!(
                said.contains("没有自动卖出，已暂停新开仓，请核对持仓"),
                "{said}"
            );
            assert!(!said.contains("已排队退出"), "{said}");
            assert_eq!((sold, s.held_with(1)? > ZERO), (0, true));
        } else {
            assert!(said.contains("已排队退出并暂停新开仓"), "{said}");
            assert_eq!((sold, s.held_with(1)?), (1, ZERO));
        }
    }
    Ok(())
}

/// The trader halves while our buy is open, and buys back what was sold before or after our
/// buy fills. The shares that buy brings belong to the position they went back to.
#[test]
fn shares_our_own_buy_brings_are_kept_when_the_trader_comes_back() -> Result<()> {
    for back in ["before our fill", "after our fill", "never"] {
        let mut s = Sim::independent()?;
        let leader = s.w.accounts[1].address.clone();
        let f = s.fill(1, U, Buy, "1000");
        let b = s.b.clone().unwrap();
        let q = orders::quote(&s.m, &b, U, Buy, a("5"), a("0.52"))?;
        let buy = Intent::plan(&f, 2, a("5"), a("0.52"), a("0.5"), q);
        db::write(&mut s.c, |c| {
            Engine::verify_target(c, &s.m.id, &leader, 2, [a("1000"), ZERO], s.t)?;
            assert!(buy.reserve(c)?);
            Ok(())
        })?;
        s.later(500);
        assert_eq!(s.trade(1, U, Sell, "500")?.reason, WAITS);
        let id = format!("56:tx:{}", s.n);
        s.later(500);
        if back == "before our fill" {
            assert!(s.trade(1, U, Buy, "500")?.intent.is_none());
        }
        db::write(&mut s.c, |c| {
            let filled = buy.receipt();
            orders::reconcile(c, &s.e.cfg, &buy.hash, Status::Filled, filled, s.t)
        })?;
        if back == "after our fill" {
            assert!(s.trade(1, U, Buy, "500")?.intent.is_none());
        }
        let held = s.held_with(1)?;
        assert!(held > a("9"));
        s.later(500);
        let orders = s.tick(&[("0.49", "100")])?;
        assert!(s.queue()?.is_empty(), "{back}");
        if back == "never" {
            assert_eq!((orders.len(), s.row(&id)?.reason.as_str()), (1, "SELL"));
            assert!(close(s.held_with(1)?, Amount(held.0 / 2)));
        } else {
            assert_eq!(orders.len(), 0, "{back}");
            assert_eq!(s.row(&id)?.reason, "目标已买回", "{back}");
            assert_eq!(s.held_with(1)?, held, "{back}");
        }
    }
    Ok(())
}

#[test]
fn a_sale_that_waits_is_over_when_its_reason_is_gone() -> Result<()> {
    // The market closes. The position goes to settlement, and a person hears of it.
    let mut s = Sim::new()?;
    s.later(s.m.end - s.t - 5_000);
    s.b = None;
    let id = s.waits("1000")?;
    s.later(5_000);
    assert!(s.tick(&[("0.49", "100")])?.is_empty());
    assert_eq!(s.row(&id)?.reason, "市场不符或不可交易");
    assert!(s.paused()? && s.gap()?.is_some() && s.queue()?.is_empty());

    // Following this account's sales is turned off meanwhile.
    let mut s = Sim::new()?;
    let held = s.held()?;
    s.b = None;
    let id = s.waits("1000")?;
    let rule = WalletRule {
        follow_sell: Some(false),
        ..Default::default()
    };
    let rules = BTreeMap::from([(s.w.accounts[0].address.clone(), rule)]);
    db::put(&s.c, "wallet_rules", &rules)?;
    s.later(1_000);
    assert!(s.tick(&[("0.49", "100")])?.is_empty());
    assert_eq!(s.row(&id)?.reason, "该钱包已关闭跟卖");
    assert_eq!(s.held()?, held);
    assert!(s.queue()?.is_empty());
    s.untroubled()
}

/// A restart keeps the queue. So does an update: an entry the previous version wrote has
/// none of the fields added since.
#[test]
fn an_exit_outlives_a_restart_and_an_update() -> Result<()> {
    for old in [false, true] {
        let mut s = Sim::new()?;
        s.b = None;
        let id = s.waits("1000")?;
        if old {
            let mut list: Vec<serde_json::Value> =
                db::get(&s.c, PENDING_EXITS_KEY)?.context("no queue")?;
            let entry = list[0].as_object_mut().unwrap();
            for key in [
                "ours",
                "retry_ms",
                "waiting",
                "detail",
                "sources",
                "rest",
                "book_from",
            ] {
                entry.remove(key);
            }
            db::put(&s.c, PENDING_EXITS_KEY, &list)?;
        }
        s.e = Engine::new(&s.e.cfg, &s.w);
        assert!(!s.e.has_pending_exits());
        // What the timer does first of all: it reads the queue again.
        s.e.mark_exits_dirty();
        assert_eq!(s.e.next_wait_deadline(), Some(0));
        s.later(3_000);
        assert_eq!(s.expire()?, 0);
        assert_eq!(s.e.next_wait_deadline(), Some(s.t - 3_000 + LIMIT + 1));
        assert_eq!(s.tick(&[("0.49", "100")])?.len(), 1, "old: {old}");
        assert_eq!(s.held()?, ZERO);
        assert_eq!(s.row(&id)?.reason, "SELL");
        s.untroubled()?;
    }
    Ok(())
}
