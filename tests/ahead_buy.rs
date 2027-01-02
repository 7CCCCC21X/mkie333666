//! Buying with a followed account before the block that holds its buy: `Risk::ahead_buys`
//! (`/aheadbuy`), off unless it is turned on.
//!
//! What a node pushes and whose word is taken for it is tested in `src/ahead/tests.rs` and
//! `src/net/ahead/tests.rs`. Here: the order itself, every rule that holds it back, the
//! fill's own log afterwards, and what happens when the transaction never settles.

use anyhow::Result;
use predict_cluster::{
    ahead,
    config::{Config, Watchlist, read_json},
    db,
    engine::{AHEAD_BOUGHT, Ahead, Decision, Early, Engine, Observation, PENDING_EXITS_KEY},
    follow, monitor,
    net::chain::Head,
    net_pos::{self, NetTrackState},
    orders::{Intent, Portfolio},
    protocol::{Book, Direction, FILLED, Fill, Log, Market, Protocol, Side, keccak, topic_address},
    replay::Simulation,
    review,
    risk::{self, Risk, SizingMode, StreakState},
    units::{Amount, ZERO, beijing_day},
};
use rusqlite::{Connection, types::ValueRef};
use serde_json::json;
use std::{collections::BTreeSet, path::Path};

fn a(s: &str) -> Amount {
    s.parse().expect("a decimal amount")
}

/// A paper ledger that follows one account by a twentieth of its net position, with buying
/// ahead turned on, and a market half a minute into its round.
struct Desk {
    cfg: Config,
    w: Watchlist,
    leader: String,
    c: Connection,
    m: Market,
    t: i64,
}
impl Desk {
    fn new() -> Result<Self> {
        let mut cfg = Config::load("config.json")?;
        cfg.cash = a("1000");
        cfg.chase = a("0.01");
        cfg.max_price = a("0.99");
        let w = Watchlist::load("watchlist.json")?;
        let leader = w.accounts[0].address.clone();
        let c = db::memory()?;
        let mut risk = Risk::of(&cfg);
        risk.capital = a("1000");
        risk.sizing_mode = SizingMode::TargetNetPosition;
        risk.ratio = a("0.05");
        risk.max_order = a("500");
        risk.max_market = a("500");
        risk.max_markets = 3;
        risk.loss = a("1000");
        risk.instant_follow = true;
        risk.net_continuous_add = true;
        risk.follow_maker_buys = false;
        risk.ahead_watch = true;
        risk.ahead_buys = true;
        db::put(&c, "risk_file", &Risk::of(&cfg))?;
        db::put(&c, "risk", &risk)?;
        db::put(&c, "capital", &a("1000"))?;
        let mut m = read_json::<Simulation>("simulation.json")?.market(Path::new("fixtures"))?;
        m.id = "7000001".to_owned();
        m.valid_until = m.end;
        m.fee_rate_bps = 0;
        m.fee_exponent = 0;
        let t = m.start + 30_000;
        Ok(Self {
            cfg,
            w,
            leader,
            c,
            m,
            t,
        })
    }
    fn engine(&self) -> Engine {
        Engine::new(&self.cfg, &self.w)
    }
    fn risk(&self, change: impl FnOnce(&mut Risk)) -> Result<()> {
        let mut risk = Risk::load(&self.c, &self.cfg)?;
        change(&mut risk);
        db::put(&self.c, "risk", &risk)
    }
    /// Two thousand shares to buy at a half and as many bids a cent below.
    fn book(&self, time: i64) -> Book {
        Book {
            time,
            asks: vec![(a("0.50"), a("2000"))],
            bids: vec![(a("0.49"), a("2000"))],
        }
    }
    /// The pushed buy `seen`, handed to the engine the way the watch does.
    fn early(&mut self, e: &Engine, seen: &Seen) -> Result<Early> {
        let m = &self.m;
        db::write(&mut self.c, |tx| {
            e.ingest_ahead(
                tx,
                &seen.ahead(),
                m,
                seen.book.as_ref(),
                seen.time,
                seen.time,
            )
        })
    }
    /// One log of the account on the side it buys: a fill of `qty` shares for `cash`, of
    /// the order named `order`, in the transaction `tx`.
    #[allow(clippy::too_many_arguments)]
    fn log(
        &self,
        tx: &str,
        order: &str,
        seq: u64,
        side: Side,
        qty: &str,
        cash: &str,
        time: i64,
    ) -> Fill {
        Fill {
            id: format!("56:{tx}:{seq}"),
            tx: tx.to_owned(),
            block: 1_000 + seq,
            index: seq,
            time,
            market: self.m.id.clone(),
            wallet: self.leader.clone(),
            dir: Direction::U,
            side,
            taker: true,
            qty: a(qty),
            cash: a(cash),
            fee: ZERO,
            fee_in_cash: false,
            hash: order.to_owned(),
        }
    }
    /// A log that has come, decided on the way every fill is.
    fn feed(&mut self, e: &Engine, f: &Fill, book: Option<&Book>, time: i64) -> Result<Decision> {
        let m = &self.m;
        db::write(&mut self.c, |tx| {
            e.ingest(
                tx,
                Observation {
                    fill: f,
                    market: m,
                    book,
                    observed: time,
                    now: time,
                    history: false,
                },
                &(),
            )
        })
    }
    /// Several logs of one block, decided on together, as they come from the chain.
    fn feed_all(&mut self, e: &Engine, logs: &[Fill], book: &Book, time: i64) -> Result<Decision> {
        let m = &self.m;
        let rows: Vec<_> = logs.iter().map(|f| (f.clone(), (), time)).collect();
        db::write(&mut self.c, |tx| {
            e.ingest_burst(tx, m, Some(book), &rows, time, false)
        })
    }
    /// The account's holding as the confirmed chain has it at `height`, read at `time`.
    fn checked(&mut self, height: u64, held: &str, time: i64) -> Result<()> {
        let (id, leader) = (self.m.id.clone(), self.leader.clone());
        let pair = [a(held), ZERO];
        db::write(&mut self.c, |tx| {
            Engine::verify_target(tx, &id, &leader, height, pair, time)
        })
    }
    /// What is kept of the account's side in net position mode.
    fn track(&self) -> Result<NetTrackState> {
        let st = NetTrackState::load(&self.c, &self.m.id, &self.leader, Direction::U)?;
        Ok(st.expect("a state"))
    }
    /// The account's orders that were seen on that side.
    fn trackers(&self) -> Result<Vec<String>> {
        let all = dump(&self.c)?;
        let of = |row: &String| row.contains(net_pos::ORDER_TRACK_PREFIX);
        Ok(all.into_iter().filter(of).collect())
    }
    /// The shares we hold after the account in this market.
    fn held(&self, time: i64) -> Result<Amount> {
        Ok(Portfolio::load(&self.c, &self.cfg, time)?
            .find_open_for(&self.m.id, &self.leader)
            .map_or(ZERO, |(_, p)| p.qty))
    }
    fn orders(&self) -> Result<i64> {
        Ok(self
            .c
            .query_row("SELECT COUNT(*) FROM intents", [], |r| r.get(0))?)
    }
    /// The alerts of `kind`, oldest first.
    fn alerts(&self, kind: &str) -> Result<Vec<String>> {
        let mut q = self
            .c
            .prepare("SELECT body FROM alerts WHERE kind=? ORDER BY rowid")?;
        let rows = q.query_map([kind], |r| r.get(0))?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }
    /// The confirmed record of the chain has read every block up to `time`, from long
    /// before the desk's own time.
    fn recorded_to(&self, time: i64) -> Result<()> {
        db::put(&self.c, "first_snapshot", &(self.t - 600_000))?;
        let head = Head {
            height: 90_000_000,
            hash: keccak("ahead-buy-head"),
            time,
        };
        db::put(&self.c, "head", &head)
    }
}

/// A buy of the followed account in a settlement that a node has pushed: a thousand
/// shares for five hundred, by one order, as the taker.
struct Seen {
    tx: String,
    wallet: String,
    dir: Direction,
    taker: bool,
    qty: Amount,
    cash: Amount,
    orders: Vec<String>,
    book: Option<Book>,
    time: i64,
}
impl Seen {
    fn of(d: &Desk, n: u32) -> Self {
        Self {
            tx: keccak(format!("ahead-buy-tx:{n}")),
            wallet: d.leader.clone(),
            dir: Direction::U,
            taker: true,
            qty: a("1000"),
            cash: a("500"),
            orders: vec![keccak(format!("ahead-buy-order:{n}"))],
            book: Some(d.book(d.t)),
            time: d.t,
        }
    }
    fn at(mut self, d: &Desk, time: i64) -> Self {
        self.time = time;
        self.book = Some(d.book(time));
        self
    }
    fn ahead(&self) -> Ahead<'_> {
        Ahead {
            tx: &self.tx,
            wallet: &self.wallet,
            dir: self.dir,
            taker: self.taker,
            qty: self.qty,
            cash: self.cash,
            orders: &self.orders,
        }
    }
}

/// The order that was made for a pushed buy.
fn bought(early: Early) -> Decision {
    match early {
        Early::Bought(decision) => *decision,
        Early::Left(why) => panic!("no order was made: {why}"),
    }
}

/// Every row of every table, as text.
fn dump(c: &Connection) -> Result<Vec<String>> {
    let tables: Vec<String> = c
        .prepare("SELECT name FROM sqlite_master WHERE type='table' ORDER BY name")?
        .query_map([], |r| r.get(0))?
        .collect::<rusqlite::Result<_>>()?;
    let mut rows = vec![];
    for table in tables {
        let mut q = c.prepare(&format!("SELECT * FROM {table}"))?;
        let cells = q.column_count();
        let mut found = q.query([])?;
        while let Some(r) = found.next()? {
            let mut row = format!("{table}:");
            for cell in 0..cells {
                row += &match r.get_ref(cell)? {
                    ValueRef::Null => " -".to_owned(),
                    ValueRef::Integer(n) => format!(" {n}"),
                    ValueRef::Real(x) => format!(" {x}"),
                    ValueRef::Text(text) => format!(" {}", String::from_utf8_lossy(text)),
                    ValueRef::Blob(bytes) => format!(" {bytes:?}"),
                };
            }
            rows.push(row);
        }
    }
    rows.sort();
    Ok(rows)
}

/// Why no order is made on a desk and for a buy that `arrange` has changed. Nothing may
/// be written for such a buy: its fill is decided on as always once its log comes.
fn left(arrange: impl FnOnce(&mut Desk, &Engine, &mut Seen) -> Result<()>) -> Result<&'static str> {
    let mut d = Desk::new()?;
    let e = d.engine();
    let mut seen = Seen::of(&d, 1);
    arrange(&mut d, &e, &mut seen)?;
    let before = dump(&d.c)?;
    let early = d.early(&e, &seen)?;
    assert_eq!(
        dump(&d.c)?,
        before,
        "written for a buy that no order was made for"
    );
    match early {
        Early::Left(why) => Ok(why),
        Early::Bought(decision) => panic!("an order was made: {}", decision.reason),
    }
}

/// Why no order is made while the last one made ahead stands on nothing so far.
const UNPROVEN: &str = "上一笔提前下的单还没见到对方的成交上链";

#[test]
fn a_pushed_buy_is_bought_with_once_and_not_again_when_its_log_comes() -> Result<()> {
    let mut d = Desk::new()?;
    let e = d.engine();
    let seen = Seen::of(&d, 1);
    let t = d.t;

    let decision = bought(d.early(&e, &seen)?);
    assert_eq!(decision.reason, "BUY");
    let hash = decision.intent.clone().expect("an order");
    let order = Intent::by_hash(&d.c, &hash)?.expect("stored");
    assert_eq!(
        (order.leader.as_str(), order.dir, order.side),
        (d.leader.as_str(), Direction::U, Side::Buy)
    );
    // A twentieth of the thousand shares that the account is about to hold.
    assert_eq!(d.held(t)?, a("50"));
    assert_eq!(d.orders()?, 1);
    // What the ledger knows of the account's holding is what the chain has shown: nothing.
    let target = format!("target:{}:{}", d.m.id, d.leader);
    assert_eq!(db::get::<serde_json::Value>(&d.c, &target)?, None);
    // The decision is kept under a name of its own, with the order and what it was made on.
    let (reason, intent, detail): (String, String, String) = d.c.query_row(
        "SELECT d.reason,d.intent,n.detail FROM decisions d JOIN decision_notes n ON n.id=d.id
         WHERE d.id=?",
        [seen.ahead().id()],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
    )?;
    assert_eq!((reason.as_str(), intent.as_str()), ("BUY", hash.as_str()));
    assert!(detail.contains("当时还没上链"), "{detail}");
    assert!(detail.contains("1000 份"), "{detail}");
    // Whether a block comes to hold the transaction is looked up from now on.
    assert_eq!(ahead::last_ordered(&d.c)?, t);
    // The review of the round says how its first order was made. There is no time from
    // a block to that order: no block held the buy.
    let rounds = review::rounds(&d.c, Some(&d.m.id))?;
    assert_eq!(rounds.len(), 1);
    assert!(rounds[0].ahead && rounds[0].delay_ms.is_none());
    let told = review::text(&rounds[0], "甲");
    assert!(
        told.contains("，上链前下单\n") && !told.contains("出块到下单"),
        "{told}"
    );

    // The same transaction, pushed once more or by another node.
    let again = Seen::of(&d, 1).at(&d, t + 100);
    let before = dump(&d.c)?;
    assert!(matches!(d.early(&e, &again)?, Early::Left(UNPROVEN)));
    assert_eq!(dump(&d.c)?, before);

    // Its log comes. The buy was bought with: no second order, and it is told as that.
    let log = d.log(&seen.tx, &seen.orders[0], 7, Side::Buy, "1000", "500", t);
    let book = d.book(t + 400);
    let decision = d.feed(&e, &log, Some(&book), t + 400)?;
    assert_eq!(decision.reason, AHEAD_BOUGHT);
    assert_eq!(decision.intent, None);
    let note = decision.note.expect("a note");
    assert!(note.contains("上链前已经按它下过单"), "{note}");
    assert!(note.contains("不重复下单"), "{note}");
    assert_eq!((d.orders()?, d.held(t + 400)?), (1, a("50")));
    // Now the chain has shown the buy, and the ledger holds it.
    assert_eq!(
        db::get::<serde_json::Value>(&d.c, &target)?.expect("kept")["up"],
        json!("1000")
    );
    // Nobody is told of a buy that was missed.
    assert_eq!(d.alerts("未买上")?, Vec::<String>::new());
    // A push of it that comes this late finds the fill in the ledger.
    let late = Seen::of(&d, 1).at(&d, t + 500);
    assert!(matches!(
        d.early(&e, &late)?,
        Early::Left("这笔成交已经上链")
    ));

    // The account buys six hundred more, and that is bought with as always.
    let more = d.log(
        &keccak("ahead-buy-tx:more"),
        &keccak("ahead-buy-order:more"),
        9,
        Side::Buy,
        "600",
        "300",
        t + 2_000,
    );
    let book = d.book(t + 2_100);
    let decision = d.feed(&e, &more, Some(&book), t + 2_100)?;
    assert_eq!(decision.reason, "BUY");
    assert_eq!((d.orders()?, d.held(t + 2_100)?), (2, a("80")));
    Ok(())
}

#[test]
fn a_buy_in_several_orders_is_bought_with_once_as_well() -> Result<()> {
    let mut d = Desk::new()?;
    let e = d.engine();
    let mut seen = Seen::of(&d, 1);
    seen.orders.push(keccak("ahead-buy-order:second"));
    let t = d.t;
    bought(d.early(&e, &seen)?);
    assert_eq!(d.held(t)?, a("50"));
    // Its logs come one by one, each under the name of its own order.
    for (n, (order, qty, cash)) in [(0, "400", "200"), (1, "600", "300")]
        .map(|(n, qty, cash)| (seen.orders[n].clone(), qty, cash))
        .into_iter()
        .enumerate()
    {
        let log = d.log(&seen.tx, &order, 7 + n as u64, Side::Buy, qty, cash, t);
        let book = d.book(t + 400);
        let decision = d.feed(&e, &log, Some(&book), t + 400)?;
        assert_eq!(decision.reason, AHEAD_BOUGHT, "log {n}");
        assert_eq!(decision.intent, None);
    }
    assert_eq!((d.orders()?, d.held(t + 400)?), (1, a("50")));
    assert_eq!(d.alerts("未买上")?, Vec::<String>::new());
    Ok(())
}

#[test]
fn the_log_of_a_buy_that_was_bought_with_is_told_as_that_whatever_holds_it_back() -> Result<()> {
    // Opening is paused between the order and the log.
    let mut d = Desk::new()?;
    let e = d.engine();
    let seen = Seen::of(&d, 1);
    let t = d.t;
    bought(d.early(&e, &seen)?);
    db::put(&d.c, "pause", &true)?;
    let log = d.log(&seen.tx, &seen.orders[0], 7, Side::Buy, "1000", "500", t);
    let book = d.book(t + 400);
    let decision = d.feed(&e, &log, Some(&book), t + 400)?;
    assert_eq!(decision.reason, AHEAD_BOUGHT);
    let note = decision.note.expect("a note");
    assert!(note.contains("它上链时没有再下单"), "{note}");
    assert_eq!((d.orders()?, d.held(t + 400)?), (1, a("50")));
    assert_eq!(d.alerts("未买上")?, Vec::<String>::new());
    // Another buy of the account is held back by the pause, and says so.
    let other = d.log(
        &keccak("ahead-buy-tx:other"),
        &keccak("ahead-buy-order:other"),
        9,
        Side::Buy,
        "600",
        "300",
        t + 1_000,
    );
    let book = d.book(t + 1_100);
    let decision = d.feed(&e, &other, Some(&book), t + 1_100)?;
    assert!(
        decision.reason.starts_with("已暂停开仓"),
        "{}",
        decision.reason
    );

    // No book that is new enough when the log comes.
    let mut d = Desk::new()?;
    let e = d.engine();
    let seen = Seen::of(&d, 1);
    bought(d.early(&e, &seen)?);
    let log = d.log(&seen.tx, &seen.orders[0], 7, Side::Buy, "1000", "500", t);
    let decision = d.feed(&e, &log, None, t + 400)?;
    assert_eq!(decision.reason, AHEAD_BOUGHT);
    let note = decision.note.expect("a note");
    assert!(note.contains("盘口过期"), "{note}");
    assert_eq!((d.orders()?, d.held(t + 400)?), (1, a("50")));
    assert_eq!(d.alerts("未买上")?, Vec::<String>::new());

    // A fill that comes with the confirmed record, too late to be a signal, is told as
    // what it is.
    let mut d = Desk::new()?;
    let e = d.engine();
    let seen = Seen::of(&d, 1);
    bought(d.early(&e, &seen)?);
    let log = d.log(&seen.tx, &seen.orders[0], 7, Side::Buy, "1000", "500", t);
    let m = d.m.clone();
    let decision = db::write(&mut d.c, |tx| {
        e.ingest(
            tx,
            Observation {
                fill: &log,
                market: &m,
                book: None,
                observed: t + 400,
                now: t + 400,
                history: true,
            },
            &(),
        )
    })?;
    assert_eq!(decision.reason, "历史补账");
    Ok(())
}

#[test]
fn an_engine_that_starts_anew_knows_what_was_bought_ahead() -> Result<()> {
    let mut d = Desk::new()?;
    let seen = Seen::of(&d, 1);
    let t = d.t;
    bought(d.early(&d.engine(), &seen)?);
    // The process ends and starts again before the block comes.
    let e = d.engine();
    let log = d.log(&seen.tx, &seen.orders[0], 7, Side::Buy, "1000", "500", t);
    let book = d.book(t + 400);
    let decision = d.feed(&e, &log, Some(&book), t + 400)?;
    assert_eq!(decision.reason, AHEAD_BOUGHT);
    assert_eq!((d.orders()?, d.held(t + 400)?), (1, a("50")));

    // Where no such order waits, a decision is what it always was.
    let mut d = Desk::new()?;
    let e = d.engine();
    db::put(&d.c, "pause", &true)?;
    let log = d.log(&seen.tx, &seen.orders[0], 7, Side::Buy, "1000", "500", t);
    let book = d.book(t + 400);
    let decision = d.feed(&e, &log, Some(&book), t + 400)?;
    assert!(
        decision.reason.starts_with("已暂停开仓"),
        "{}",
        decision.reason
    );
    Ok(())
}

#[test]
fn every_rule_that_holds_a_buy_back_holds_one_that_no_block_holds_yet() -> Result<()> {
    const OUT: &str = "这一场不在可跟的范围内";
    const STOPPED: &str = "已紧急停止或这一场已冻结";
    const WATCHED: &str = "这个账号只观察、不跟单";
    const AMOUNTS: &str = "这笔买入的数量或价格不对";
    const AT_ONCE: &str = "没开即时跟单，或要多个账号同向确认";

    // The desk as it is makes an order, so each of these is what holds it back.
    let mut d = Desk::new()?;
    let e = d.engine();
    bought(d.early(&e, &Seen::of(&d, 1))?);

    assert_eq!(
        left(|d, _, _| d.risk(|r| r.ahead_buys = false))?,
        "开关已关"
    );

    let amounts = |qty: &'static str, cash: &'static str| {
        left(move |_, _, s| {
            (s.qty, s.cash) = (a(qty), a(cash));
            Ok(())
        })
    };
    assert_eq!(amounts("0.009", "0.0045")?, AMOUNTS);
    assert_eq!(amounts("1000", "0")?, AMOUNTS);
    // A share never costs more than one.
    assert_eq!(amounts("1000", "1000.01")?, AMOUNTS);

    let protocol = |d: &mut Desk, _: &Engine, _: &mut Seen| {
        d.m.protocol = Protocol::Predict;
        Ok(())
    };
    assert_eq!(left(protocol)?, OUT);
    let over = |d: &mut Desk, _: &Engine, s: &mut Seen| {
        s.time = d.m.end;
        s.book = Some(d.book(s.time));
        Ok(())
    };
    assert_eq!(left(over)?, OUT);
    let early = |d: &mut Desk, _: &Engine, s: &mut Seen| {
        s.time = d.m.trade_open() - 1;
        s.book = Some(d.book(s.time));
        Ok(())
    };
    assert_eq!(left(early)?, OUT);
    let terms = |d: &mut Desk, _: &Engine, _: &mut Seen| {
        d.m.valid_until = d.t - 1;
        Ok(())
    };
    assert_eq!(left(terms)?, OUT);
    let decided = |d: &mut Desk, _: &Engine, _: &mut Seen| {
        db::put(&d.c, &format!("winner:{}", d.m.id), &Direction::D)
    };
    assert_eq!(left(decided)?, OUT);
    let longer = |d: &mut Desk, _: &Engine, _: &mut Seen| {
        d.m.end += 60_000;
        d.m.valid_until = d.m.end;
        Ok(())
    };
    assert_eq!(left(longer)?, OUT);

    let closing = |d: &mut Desk, _: &Engine, s: &mut Seen| {
        s.time = d.m.end - d.cfg.cutoff + 1;
        s.book = Some(d.book(s.time));
        Ok(())
    };
    assert_eq!(left(closing)?, "离收盘太近");

    for flag in ["emergency", "reorg", "reconcile_only"] {
        assert_eq!(
            left(|d, _, _| db::put(&d.c, flag, &true))?,
            STOPPED,
            "{flag}"
        );
    }
    let frozen =
        |d: &mut Desk, _: &Engine, _: &mut Seen| db::put(&d.c, &format!("lock:{}", d.m.id), &true);
    assert_eq!(left(frozen)?, STOPPED);
    assert_eq!(left(|d, _, _| db::put(&d.c, "pause", &true))?, "已暂停开仓");

    let stranger = |_: &mut Desk, _: &Engine, s: &mut Seen| {
        s.wallet = "0x00000000000000000000000000000000000000aa".to_owned();
        Ok(())
    };
    assert_eq!(left(stranger)?, WATCHED);
    let muted = |d: &mut Desk, _: &Engine, _: &mut Seen| {
        db::put(&d.c, follow::MUTED, &BTreeSet::from([d.leader.clone()]))
    };
    assert_eq!(left(muted)?, WATCHED);
    // The list in the ledger is the one in force, and the account is not on it.
    let unlisted = |d: &mut Desk, _: &Engine, _: &mut Seen| {
        db::put(&d.c, follow::IN_FORCE, &BTreeSet::<String>::new())
    };
    assert_eq!(left(unlisted)?, WATCHED);

    let by_cash =
        |d: &mut Desk, _: &Engine, _: &mut Seen| d.risk(|r| r.sizing_mode = SizingMode::default());
    assert_eq!(left(by_cash)?, "这个账号不是按净持仓比例跟");
    assert_eq!(
        left(|d, _, _| d.risk(|r| r.instant_follow = false))?,
        AT_ONCE
    );
    assert_eq!(
        left(|d, _, _| d.risk(|r| r.confirmations = Some(2)))?,
        AT_ONCE
    );

    let resting = |_: &mut Desk, _: &Engine, s: &mut Seen| {
        s.taker = false;
        Ok(())
    };
    assert_eq!(left(resting)?, "对方是挂单成交，没开跟挂单");

    // An order in another market whose result is not known yet.
    let unanswered = |d: &mut Desk, _: &Engine, _: &mut Seen| {
        d.c.execute(
            "INSERT INTO intents VALUES('other','0xother','7000009','PENDING','other','{}')",
            [],
        )?;
        Ok(())
    };
    assert_eq!(left(unanswered)?, "还有订单在等结果");

    // An order made ahead for another buy, in another market, that no block is known to hold.
    let unproven = |d: &mut Desk, _: &Engine, _: &mut Seen| {
        ahead::ordered(&d.c, &keccak("ahead-buy-tx:other"), d.t - 1_000)
    };
    assert_eq!(left(unproven)?, UNPROVEN);

    let exit = |d: &mut Desk, _: &Engine, _: &mut Seen| {
        let sale = d.log(
            &keccak("ahead-buy-tx:sale"),
            "",
            3,
            Side::Sell,
            "100",
            "50",
            d.t,
        );
        let queued = json!([{
            "fill": sale, "market_id": d.m.id, "target_before": "100", "target_after": "0",
            "observed_ms": d.t, "queued_ms": d.t,
        }]);
        db::put(&d.c, PENDING_EXITS_KEY, &queued)
    };
    assert_eq!(left(exit)?, "这一场有卖出在排队");

    // Its fill is in the ledger, under a market that the bot knew or under none: it may
    // have come while the list of markets could not be read, and be known by now.
    for source in ["chain", "unmapped"] {
        let landed = |d: &mut Desk, _: &Engine, s: &mut Seen| {
            db::raw(&d.c, source, &format!("56:{}:3", s.tx), d.t, &json!({}))?;
            Ok(())
        };
        assert_eq!(left(landed)?, "这笔成交已经上链", "{source}");
    }

    let both = |d: &mut Desk, _: &Engine, _: &mut Seen| {
        let held = json!({"up": "0", "down": "100"});
        db::put(&d.c, &format!("target:{}:{}", d.m.id, d.leader), &held)
    };
    assert_eq!(left(both)?, "对方同时持有另一边");

    let cooling = |d: &mut Desk, _: &Engine, _: &mut Seen| {
        let mut streaks = StreakState::load(&d.c, d.t)?;
        streaks
            .wallet_cooldown
            .insert(d.leader.clone(), d.t + 60_000);
        streaks.save(&d.c)
    };
    assert_eq!(left(cooling)?, "这个账号在连亏冷却中");

    // The account held the side and sold a part of it a second ago.
    let sold = |d: &mut Desk, e: &Engine, _: &mut Seen| {
        let held = json!({"up": "500", "down": "0"});
        db::put(&d.c, &format!("target:{}:{}", d.m.id, d.leader), &held)?;
        let sale = d.log(
            &keccak("ahead-buy-tx:sale"),
            "",
            3,
            Side::Sell,
            "100",
            "50",
            d.t - 1_000,
        );
        let book = d.book(d.t - 900);
        d.feed(e, &sale, Some(&book), d.t - 900)?;
        Ok(())
    };
    assert_eq!(left(sold)?, "对方刚卖过这一边");

    let no_book = |_: &mut Desk, _: &Engine, s: &mut Seen| {
        s.book = None;
        Ok(())
    };
    assert_eq!(left(no_book)?, "盘口过期");
    let old_book = |d: &mut Desk, _: &Engine, s: &mut Seen| {
        s.book = Some(d.book(d.t - d.cfg.book_age - 1));
        Ok(())
    };
    assert_eq!(left(old_book)?, "盘口过期");

    // The cheapest ask is past what may be paid: a cent above the account's price.
    let dear = |d: &mut Desk, _: &Engine, s: &mut Seen| {
        let mut book = d.book(d.t);
        book.asks = vec![(a("0.52"), a("2000"))];
        s.book = Some(book);
        Ok(())
    };
    assert_eq!(left(dear)?, "深度、限价或起订量");

    // The account held the side before it was followed: its round is not ours. What the
    // attempt wrote about that is taken back with it.
    let held_before = |d: &mut Desk, _: &Engine, _: &mut Seen| {
        let held = json!({"up": "500", "down": "0"});
        db::put(&d.c, &format!("target:{}:{}", d.m.id, d.leader), &held)
    };
    assert_eq!(left(held_before)?, "等待目标新轮开仓");
    Ok(())
}

#[test]
fn an_order_whose_transaction_no_block_comes_to_hold_is_told_and_two_end_it() -> Result<()> {
    let mut d = Desk::new()?;
    let e = d.engine();
    let first = Seen::of(&d, 1);
    let t = d.t;
    let day = beijing_day(t);
    bought(d.early(&e, &first)?);

    // Nothing can be said while the confirmed record has not read the minute after it.
    assert!(ahead::unsettled(&d.c, &d.cfg, t + 1_000)?);
    d.recorded_to(t + ahead::LOST_MS - 1)?;
    assert!(ahead::unsettled(&d.c, &d.cfg, t + ahead::LOST_MS + 5_000)?);
    assert_eq!(d.alerts(ahead::UNSETTLED)?, Vec::<String>::new());
    assert_eq!(ahead::buys(&d.c, day)?.unsettled, 0);

    // It has, and holds no fill of the transaction.
    d.recorded_to(t + ahead::LOST_MS)?;
    assert!(!ahead::unsettled(&d.c, &d.cfg, t + ahead::LOST_MS + 6_000)?);
    let told = d.alerts(ahead::UNSETTLED)?;
    assert_eq!(told.len(), 1, "{told:?}");
    assert!(told[0].contains("60 秒内没有上链"), "{}", told[0]);
    assert!(
        told[0].contains(&format!("市场 {} · 买涨", d.m.id)),
        "{}",
        told[0]
    );
    assert!(told[0].contains("已成交 50 份，花了 25 U"), "{}", told[0]);
    assert!(told[0].contains("不会自动卖出"), "{}", told[0]);
    assert_eq!(ahead::buys(&d.c, day)?.unsettled, 1);
    assert_eq!(ahead::last_ordered(&d.c)?, 0);
    // One is no reason to stop, and it is told once.
    assert!(Risk::buys_ahead(&d.c)?);
    assert!(!ahead::unsettled(&d.c, &d.cfg, t + ahead::LOST_MS + 7_000)?);
    assert_eq!(d.alerts(ahead::UNSETTLED)?.len(), 1);
    // The shares stay, and the page of the day counts the order.
    assert_eq!(d.held(t + ahead::LOST_MS + 7_000)?, a("50"));
    let page = ahead::page(
        &d.c,
        true,
        &BTreeSet::from([d.leader.clone()]),
        "",
        t + 70_000,
    )?;
    assert!(page.contains("【提前下单】开"), "{page}");
    assert!(page.contains("没有上链（或一直查不出来）：1 笔"), "{page}");
    // What it came to, how long the market has left, and what one can do about it.
    let name = monitor::display_name(&d.c, &d.leader)?;
    let lost = format!(
        "其中买上 1 笔，没买上 0 笔，共花 25 U\n⚠️ 依据没有上链：{name} 市场 {} 买涨，已成交 50 份，花了 25 U，",
        d.m.id
    );
    assert!(page.contains(&lost), "{page}");
    assert!(page.contains("已买到的不会自动卖出"), "{page}");
    assert!(!page.contains("机器人自己关的"), "{page}");

    // The same transaction once more, sent again by whoever has it: no block may ever hold
    // it, and an order was made for it. Nothing else would hold this back, as nothing waits
    // any more.
    let t2 = t + 70_000;
    let again = Seen::of(&d, 1).at(&d, t2);
    assert!(matches!(
        d.early(&e, &again)?,
        Early::Left("这笔推送已经下过单")
    ));
    assert_eq!(d.held(t2)?, a("50"));

    // A second one on the same day. The account is taken to buy two thousand this time,
    // for what the ledger knows of its holding is still nothing.
    let mut second = Seen::of(&d, 2).at(&d, t2);
    (second.qty, second.cash) = (a("2000"), a("1000"));
    bought(d.early(&e, &second)?);
    assert_eq!(d.held(t2)?, a("100"));
    d.recorded_to(t2 + ahead::LOST_MS)?;
    // The limits as they were configured are gone from the ledger, which refuses a
    // person's change. This one is not refused.
    d.c.execute("DELETE FROM kv WHERE key='risk_file'", [])?;
    assert!(!ahead::unsettled(
        &d.c,
        &d.cfg,
        t2 + ahead::LOST_MS + 1_000
    )?);
    assert_eq!(d.alerts(ahead::UNSETTLED)?.len(), 2);
    assert_eq!(ahead::buys(&d.c, day)?.unsettled, 2);
    assert!(!Risk::buys_ahead(&d.c)?);
    // Written down as the bot's own doing, with the limits before and after.
    let audited: String = d.c.query_row(
        "SELECT data FROM audit WHERE kind='risk' ORDER BY id DESC LIMIT 1",
        [],
        |r| r.get(0),
    )?;
    let audited: serde_json::Value = serde_json::from_str(&audited)?;
    assert_eq!(audited["by"], "bot", "{audited}");
    assert_eq!(audited["from"]["aheadBuys"], true, "{audited}");
    assert!(audited["to"]["aheadBuys"].is_null(), "{audited}");
    // Nothing else of the limits has changed, and the watch goes on recording.
    let risk = Risk::load(&d.c, &d.cfg)?;
    assert!(risk.ahead_watch && risk.instant_follow);
    assert_eq!((risk.ratio, risk.max_order), (a("0.05"), a("500")));
    let changed = d.alerts("风控已修改")?;
    assert_eq!(changed.len(), 1, "{changed:?}");
    assert!(
        changed[0].contains("机器人已自动关闭提前下单"),
        "{}",
        changed[0]
    );
    assert!(changed[0].contains("提前下单"), "{}", changed[0]);
    assert!(
        changed[0].contains("关闭（等成交上链再下单）"),
        "{}",
        changed[0]
    );
    // From here on a pushed buy makes no order.
    let third = Seen::of(&d, 3).at(&d, t2 + 1_000);
    assert!(matches!(d.early(&e, &third)?, Early::Left("开关已关")));
    let page = ahead::page(
        &d.c,
        true,
        &BTreeSet::from([d.leader.clone()]),
        "",
        t2 + 70_000,
    )?;
    assert!(page.contains("【提前下单】关"), "{page}");
    assert!(page.contains("没有上链（或一直查不出来）：2 笔"), "{page}");
    assert!(
        page.contains("其中买上 2 笔，没买上 0 笔，共花 50 U"),
        "{page}"
    );
    assert_eq!(page.matches("⚠️ 依据没有上链：").count(), 2, "{page}");
    // Who turned it off, when and why. That goes once a person has turned it on again.
    let by_bot = "提前下单是机器人自己关的（";
    let why = "）：已有 2 笔提前下的单，依据的交易没有上链，机器人已自动关闭提前下单\n";
    assert!(page.contains(by_bot) && page.contains(why), "{page}");
    db::put(&d.c, ahead::NODES, &["node.example"])?;
    db::put(&d.c, "risk_file", &Risk::of(&d.cfg))?;
    let base = Risk::load(&d.c, &d.cfg)?;
    let turned = |on: bool, base: &Risk| Risk {
        ahead_buys: on,
        ..base.clone()
    };
    let t = t2 + 80_000;
    risk::change_from_telegram(&d.c, &d.cfg, &base, &turned(true, &base), 7, t)?;
    let shown = |d: &Desk| ahead::page(&d.c, true, &BTreeSet::from([d.leader.clone()]), "", t);
    assert!(shown(&d)?.contains("【提前下单】开"));
    assert!(!shown(&d)?.contains(by_bot));
    // And is not there when a person turns it off.
    let base = Risk::load(&d.c, &d.cfg)?;
    risk::change_from_telegram(&d.c, &d.cfg, &base, &turned(false, &base), 7, t + 1)?;
    assert!(shown(&d)?.contains("【提前下单】关") && !shown(&d)?.contains(by_bot));
    Ok(())
}

#[test]
fn a_transaction_that_settled_is_not_told_whichever_way_its_fill_was_kept() -> Result<()> {
    for source in ["chain", "unmapped"] {
        let mut d = Desk::new()?;
        let e = d.engine();
        let seen = Seen::of(&d, 1);
        let t = d.t;
        bought(d.early(&e, &seen)?);
        db::raw(
            &d.c,
            source,
            &format!("56:{}:12", seen.tx),
            t + 500,
            &json!({}),
        )?;
        // No need to wait for the confirmed record: the fill is there.
        assert!(!ahead::unsettled(&d.c, &d.cfg, t + 1_000)?, "{source}");
        assert_eq!(ahead::last_ordered(&d.c)?, 0);
        d.recorded_to(t + ahead::LOST_MS)?;
        assert!(!ahead::unsettled(&d.c, &d.cfg, t + ahead::LOST_MS + 1_000)?);
        assert_eq!(
            d.alerts(ahead::UNSETTLED)?,
            Vec::<String>::new(),
            "{source}"
        );
        assert_eq!(ahead::buys(&d.c, beijing_day(t))?.unsettled, 0);
        assert!(Risk::buys_ahead(&d.c)?);
    }
    // A fill of another transaction, or one kept under another source, says nothing of it.
    let mut d = Desk::new()?;
    let e = d.engine();
    let seen = Seen::of(&d, 1);
    let t = d.t;
    bought(d.early(&e, &seen)?);
    db::raw(
        &d.c,
        "chain",
        &format!("56:{}:12", keccak("ahead-buy-tx:else")),
        t,
        &json!({}),
    )?;
    db::raw(&d.c, "rest", &format!("56:{}:12", seen.tx), t, &json!({}))?;
    d.recorded_to(t + ahead::LOST_MS)?;
    assert!(!ahead::unsettled(&d.c, &d.cfg, t + ahead::LOST_MS + 1_000)?);
    assert_eq!(d.alerts(ahead::UNSETTLED)?.len(), 1);
    Ok(())
}

#[test]
fn what_cannot_be_found_out_is_told_as_that_and_counted_all_the_same() -> Result<()> {
    let mut d = Desk::new()?;
    let e = d.engine();
    let seen = Seen::of(&d, 1);
    let t = d.t;
    bought(d.early(&e, &seen)?);
    // The record has read past the minute, but left blocks out right after the order.
    d.recorded_to(t + 3 * ahead::LOST_MS)?;
    let at = |height: u64, time: i64| Head {
        height,
        hash: keccak(format!("ahead-buy-block:{height}")),
        time,
    };
    let gap = json!({"from": at(80_000_000, t + 2_000), "to": at(80_000_040, t + 20_000)});
    db::put(&d.c, &format!("scan_gap:{:012}", 80_000_040u64), &gap)?;
    let limit = ahead::LOST_MS + ahead::UNSURE_MS;
    assert!(ahead::unsettled(&d.c, &d.cfg, t + limit - 1)?);
    assert_eq!(d.alerts(ahead::UNSETTLED)?, Vec::<String>::new());
    // Ten minutes of that are enough.
    assert!(!ahead::unsettled(&d.c, &d.cfg, t + limit)?);
    let told = d.alerts(ahead::UNSETTLED)?;
    assert_eq!(told.len(), 1, "{told:?}");
    assert!(told[0].contains("一直查不出来"), "{}", told[0]);
    assert!(told[0].contains("10 分钟"), "{}", told[0]);
    assert!(!told[0].contains("对方这笔买入没有发生"), "{}", told[0]);
    assert_eq!(ahead::buys(&d.c, beijing_day(t))?.unsettled, 1);

    // A gap that lies outside the minute is no reason to wait.
    let mut d = Desk::new()?;
    let e = d.engine();
    bought(d.early(&e, &seen)?);
    d.recorded_to(t + 3 * ahead::LOST_MS)?;
    let gap = json!({
        "from": at(80_000_000, t + ahead::LOST_MS), "to": at(80_000_040, t + 2 * ahead::LOST_MS),
    });
    db::put(&d.c, &format!("scan_gap:{:012}", 80_000_040u64), &gap)?;
    assert!(!ahead::unsettled(&d.c, &d.cfg, t + 3 * ahead::LOST_MS)?);
    let told = d.alerts(ahead::UNSETTLED)?;
    assert!(told[0].contains("60 秒内没有上链"), "{}", told[0]);
    Ok(())
}

/// What a node pushes need not come: whoever sends it can have it fail. So no second order
/// is made ahead until the first one's buy is seen in a block, however long that takes to
/// find out. Once it is, the next pushed buy is bought with at once.
#[test]
fn one_order_at_a_time_stands_on_a_buy_that_no_block_holds_yet() -> Result<()> {
    let mut d = Desk::new()?;
    let e = d.engine();
    let t = d.t;
    let first = Seen::of(&d, 1);
    bought(d.early(&e, &first)?);
    // While the record of the chain is behind, nothing can be said of it: that can take
    // eleven minutes. Every buy that is pushed in the meantime is left alone.
    d.recorded_to(t + 1_000)?;
    for (n, later) in [(2, 300), (3, 59_000), (4, 61_000), (5, 200_000)] {
        assert!(ahead::unsettled(&d.c, &d.cfg, t + later)?, "{later}");
        let mut next = Seen::of(&d, n).at(&d, t + later);
        (next.qty, next.cash) = (a("3000"), a("1500"));
        let before = dump(&d.c)?;
        let early = d.early(&e, &next)?;
        assert!(matches!(early, Early::Left(UNPROVEN)), "{later}: {early:?}");
        assert_eq!(dump(&d.c)?, before, "{later}");
    }
    assert_eq!(d.orders()?, 1);
    // A fill of another transaction proves nothing. Its own does, whichever way it is kept.
    let other = format!("56:{}:3", keccak("ahead-buy-tx:2"));
    db::raw(&d.c, "chain", &other, t, &json!({}))?;
    assert!(ahead::unproven(&d.c)?);
    let (order, time) = (&first.orders[0], t + 200_000);
    let log = d.log(&first.tx, order, 7, Side::Buy, "1000", "500", time);
    let book = d.book(t + 200_100);
    let decision = d.feed(&e, &log, Some(&book), t + 200_100)?;
    assert_eq!(decision.intent, None, "{}", decision.reason);
    assert!(!ahead::unproven(&d.c)?);
    let next = Seen::of(&d, 6).at(&d, t + 200_200);
    bought(d.early(&e, &next)?);
    // A twentieth of two thousand by now.
    assert_eq!((d.orders()?, d.held(t + 200_200)?), (2, a("100")));
    Ok(())
}

/// The account's holding is checked against the confirmed chain all the time. Such a check
/// can come between an order made ahead and the block that holds the account's buy: the
/// chain has nothing of it then. That is no sale. The round goes on, with the orders of the
/// account that were seen in it, and what it buys next is an addition to the same round.
#[test]
fn a_check_before_the_block_does_not_end_the_round_of_a_buy_made_ahead() -> Result<()> {
    let mut d = Desk::new()?;
    let e = d.engine();
    let t = d.t;
    let seen = Seen::of(&d, 1);
    bought(d.early(&e, &seen)?);
    let (before, orders) = (d.track()?, d.trackers()?);
    assert_eq!(
        (before.round_id, before.last_target_qty),
        (1, a("1000")),
        "{before:?}"
    );
    assert!(!orders.is_empty());
    // Two checks, as the record gets on, and the second finds the row that the first made.
    for (n, height) in (1i64..).zip([990, 991]) {
        d.checked(height, "0", t + 100 * n)?;
        let after = d.track()?;
        assert_eq!(after.round_id, 1, "{after:?}");
        assert!(!after.waiting_new_round, "{after:?}");
        assert_eq!(d.trackers()?, orders);
    }
    // The chain is right about the holding: nothing so far.
    assert_eq!(d.track()?.last_target_qty, ZERO);
    let log = d.log(&seen.tx, &seen.orders[0], 7, Side::Buy, "1000", "500", t);
    let book = d.book(t + 400);
    let decision = d.feed(&e, &log, Some(&book), t + 400)?;
    assert_eq!(decision.reason, AHEAD_BOUGHT, "{:?}", decision.note);
    let (tx, order) = (keccak("ahead-buy-tx:more"), keccak("ahead-buy-order:more"));
    let more = d.log(&tx, &order, 9, Side::Buy, "600", "300", t + 2_000);
    let book = d.book(t + 2_100);
    let decision = d.feed(&e, &more, Some(&book), t + 2_100)?;
    assert_eq!(decision.reason, "BUY", "{:?}", decision.note);
    assert_eq!((d.orders()?, d.held(t + 2_100)?), (2, a("80")));
    assert_eq!(d.track()?.round_id, 1);
    Ok(())
}

/// Where the ledger has seen the account hold something, and the chain has it no longer, its
/// round is over as ever, and what was missed in it is not made up for any more. So is the
/// wait for an account's next round, whatever the ledger has of it.
#[test]
fn a_check_that_finds_an_account_with_nothing_still_ends_its_round() -> Result<()> {
    let mut d = Desk::new()?;
    let e = d.engine();
    let t = d.t;
    let log = d.log(
        &keccak("ahead-buy-tx:none"),
        &keccak("ahead-buy-order:none"),
        7,
        Side::Buy,
        "1000",
        "500",
        t,
    );
    // No book that is new enough to buy with.
    d.feed(&e, &log, None, t + 400)?;
    let st = d.track()?;
    assert_eq!((st.round_id, st.pending_gaps.len()), (1, 1), "{st:?}");
    d.checked(2_000, "0", t + 3_000)?;
    let st = d.track()?;
    assert_eq!(
        (st.round_id, st.pending_gaps.len(), st.last_target_qty),
        (2, 0, ZERO),
        "{st:?}"
    );
    assert_eq!(d.trackers()?, Vec::<String>::new());

    let mut d = Desk::new()?;
    let mut st = NetTrackState::new(&d.m.id, &d.leader, Direction::U, d.t);
    st.waiting_new_round = true;
    st.baseline_target_qty = a("500");
    st.last_target_qty = a("500");
    st.save(&d.c)?;
    d.checked(1_000, "0", d.t)?;
    let st = d.track()?;
    assert!(!st.waiting_new_round && st.baseline_target_qty == ZERO);
    assert_eq!(st.round_id, 2, "{st:?}");
    Ok(())
}

/// One that no node had pushed can come before the one that was, and by itself: in a block
/// before it, or from another node. It is no buy that was missed either, for it is another
/// part of the order that ours was made for. A buy by another order of the account's is one
/// of its own, and is told as what it is.
#[test]
fn another_part_of_the_order_that_was_bought_with_is_told_as_that() -> Result<()> {
    for same in [true, false] {
        let mut d = Desk::new()?;
        let e = d.engine();
        let t = d.t;
        let mut seen = Seen::of(&d, 1);
        let order = keccak("ahead-buy-order:large");
        seen.orders = vec![order.clone()];
        bought(d.early(&e, &seen)?);
        let of = if same { order } else { keccak("another order") };
        let tx = keccak("ahead-buy-tx:another part");
        let log = d.log(&tx, &of, 7, Side::Buy, "600", "300", t);
        let book = d.book(t + 400);
        let decision = d.feed(&e, &log, Some(&book), t + 400)?;
        assert!(decision.intent.is_none(), "{same}: {decision:?}");
        let want = if same {
            AHEAD_BOUGHT
        } else {
            "已达目标净持仓比例"
        };
        assert_eq!(decision.reason, want, "{same}: {:?}", decision.note);
        if same {
            let note = decision.note.expect("a note");
            assert!(note.contains("对方同一张订单的另一笔成交上链前"), "{note}");
        }
        assert_eq!((d.orders()?, d.held(t + 400)?), (1, a("50")), "{same}");
    }
    Ok(())
}

/// A large order is often settled in ten transactions or more, which come as one buy. An
/// order of ours was made for the one that was pushed first, and that can be any of them.
/// The buy is told as bought with either way, also where the decision on it was held back.
#[test]
fn a_buy_that_settles_in_parts_is_told_as_bought_with_whichever_part_was_pushed() -> Result<()> {
    let parts = [("500", "250"), ("300", "150"), ("200", "100")];
    let order = keccak("ahead-buy-order:large");
    for pushed in 0..parts.len() {
        for paused in [false, true] {
            let mut d = Desk::new()?;
            let e = d.engine();
            let t = d.t;
            let tx = |n: usize| keccak(format!("ahead-buy-tx:part {n}"));
            let mut seen = Seen::of(&d, 1);
            seen.tx = tx(pushed);
            (seen.qty, seen.cash) = (a(parts[pushed].0), a(parts[pushed].1));
            seen.orders = vec![order.clone()];
            bought(d.early(&e, &seen)?);
            let first = seen.qty.cost(a("0.05"))?;
            assert_eq!(d.held(t)?, first);
            db::put(&d.c, "pause", &paused)?;
            let logs: Vec<_> = (0..parts.len())
                .map(|n| {
                    let (qty, cash) = parts[n];
                    d.log(&tx(n), &order, 7 + n as u64, Side::Buy, qty, cash, t)
                })
                .collect();
            let book = d.book(t + 400);
            let decision = d.feed_all(&e, &logs, &book, t + 400)?;
            if !paused {
                // The rest of our share of all three is bought now, and that is a buy.
                assert_eq!(decision.reason, "BUY", "{pushed}: {:?}", decision.note);
                assert_eq!((d.orders()?, d.held(t + 400)?), (2, a("50")), "{pushed}");
                continue;
            }
            assert_eq!(decision.reason, AHEAD_BOUGHT, "{pushed}");
            let note = decision.note.expect("a note");
            assert!(
                note.contains("上链前已经按它下过单") && note.contains("它上链时没有再下单"),
                "{pushed}: {note}"
            );
            assert_eq!((d.orders()?, d.held(t + 400)?), (1, first), "{pushed}");
            assert_eq!(d.alerts("未买上")?, Vec::<String>::new(), "{pushed}");
            // What is on record as missed is what the order made ahead did not get of it.
            let gaps = d.track()?.pending_gaps;
            let missed: Vec<_> = gaps.iter().map(|lot| lot.remaining_shares).collect();
            assert!(
                missed.is_empty() || missed == [a("50").saturating_sub(first)],
                "{pushed}: {gaps:?}"
            );
        }
    }
    Ok(())
}

/// An earlier buy of the account can be waiting for a better price when an order is made
/// ahead of its next one. The wait ends there, as with any order: else the same share would
/// be bought a second time once the price has come back.
#[test]
fn an_order_made_ahead_ends_the_wait_for_a_better_price() -> Result<()> {
    let mut d = Desk::new()?;
    d.risk(|r| r.limit_wait_ms = 1_500)?;
    let e = d.engine();
    let t = d.t;
    let (tx, order) = (keccak("ahead-buy-tx:dear"), keccak("ahead-buy-order:dear"));
    let dear = d.log(&tx, &order, 3, Side::Buy, "1000", "500", t - 600);
    let mut book = d.book(t - 500);
    book.asks = vec![(a("0.60"), a("2000"))];
    d.feed(&e, &dear, Some(&book), t - 500)?;
    let waits = |d: &Desk| -> Result<usize> {
        let all = db::get::<serde_json::Map<String, serde_json::Value>>(&d.c, "pending_waits")?;
        Ok(all.map_or(0, |all| all.len()))
    };
    assert_eq!((waits(&d)?, d.orders()?), (1, 0));
    // The next buy is pushed, with offers at the account's price again.
    bought(d.early(&e, &Seen::of(&d, 1))?);
    assert_eq!((waits(&d)?, d.orders()?), (0, 1));
    Ok(())
}

/// A buy of two hundred shares that the pause held back, and the pause lifted after it.
/// The engine has looked for an order made ahead of that buy, and there was none so far.
fn held_back_before(d: &mut Desk, e: &Engine) -> Result<()> {
    let t = d.t;
    db::put(&d.c, "pause", &true)?;
    let before = d.log(
        &keccak("ahead-buy-tx:before"),
        &keccak("ahead-buy-order:before"),
        5,
        Side::Buy,
        "200",
        "100",
        t - 2_000,
    );
    let book = d.book(t - 1_900);
    let decision = d.feed(e, &before, Some(&book), t - 1_900)?;
    assert!(
        decision.reason.starts_with("已暂停开仓"),
        "{}",
        decision.reason
    );
    db::put(&d.c, "pause", &false)
}

/// An engine that has decided on fills before it makes its first order ahead still knows
/// of that order when the log comes.
#[test]
fn an_engine_that_decided_on_fills_before_knows_what_it_bought_ahead_since() -> Result<()> {
    let mut d = Desk::new()?;
    let e = d.engine();
    let t = d.t;
    held_back_before(&mut d, &e)?;
    let seen = Seen::of(&d, 1);
    bought(d.early(&e, &seen)?);
    assert_eq!(d.held(t)?, a("50"));
    // Paused again by the time the log comes.
    db::put(&d.c, "pause", &true)?;
    let log = d.log(&seen.tx, &seen.orders[0], 7, Side::Buy, "1000", "500", t);
    let book = d.book(t + 400);
    let decision = d.feed(&e, &log, Some(&book), t + 400)?;
    assert_eq!(decision.reason, AHEAD_BOUGHT);
    let note = decision.note.expect("a note");
    assert!(note.contains("它上链时没有再下单"), "{note}");
    assert_eq!((d.orders()?, d.held(t + 400)?), (1, a("50")));
    Ok(())
}

/// A log that makes an order of its own is told as the buy it is. What was bought ahead
/// was our share of that one buy. The account held more by then, of which nothing had
/// been bought: the log's decision buys the rest of our share, as it always does.
#[test]
fn the_log_that_buys_the_rest_of_our_share_is_told_as_a_buy_of_its_own() -> Result<()> {
    let mut d = Desk::new()?;
    let e = d.engine();
    let t = d.t;
    held_back_before(&mut d, &e)?;
    let seen = Seen::of(&d, 1);
    bought(d.early(&e, &seen)?);
    // A twentieth of the thousand that were pushed.
    assert_eq!(d.held(t)?, a("50"));
    let log = d.log(&seen.tx, &seen.orders[0], 7, Side::Buy, "1000", "500", t);
    let book = d.book(t + 400);
    let decision = d.feed(&e, &log, Some(&book), t + 400)?;
    assert_eq!(
        (decision.reason, decision.intent.is_some()),
        ("BUY", true),
        "{:?}",
        decision.note
    );
    // And a twentieth of the two hundred before it.
    assert_eq!((d.orders()?, d.held(t + 400)?), (2, a("60")));
    Ok(())
}

/// A log that is no signal at all is told as what it is, although its buy was bought
/// with: the account is only watched by then, the bot only reconciles, or the account's
/// holding can no longer be told, which freezes the market.
#[test]
fn a_log_that_is_no_signal_is_told_as_what_it_is_although_it_was_bought_with() -> Result<()> {
    for reason in ["仅观察", "仅对账模式", "仓位未知"] {
        let mut d = Desk::new()?;
        let e = d.engine();
        let seen = Seen::of(&d, 1);
        let t = d.t;
        bought(d.early(&e, &seen)?);
        let book = d.book(t + 400);
        match reason {
            "仅观察" => db::put(&d.c, follow::MUTED, &BTreeSet::from([d.leader.clone()]))?,
            "仅对账模式" => db::put(&d.c, "reconcile_only", &true)?,
            _ => {
                // A fill of the account further on in the chain is known already.
                let later = d.log(
                    &keccak("ahead-buy-tx:later"),
                    &keccak("ahead-buy-order:later"),
                    9,
                    Side::Buy,
                    "600",
                    "300",
                    t,
                );
                d.feed(&e, &later, Some(&book), t + 300)?;
            }
        }
        let log = d.log(&seen.tx, &seen.orders[0], 7, Side::Buy, "1000", "500", t);
        let decision = d.feed(&e, &log, Some(&book), t + 400)?;
        assert_eq!(decision.reason, reason);
        assert_eq!(d.orders()?, 1, "{reason}");
    }
    Ok(())
}

/// A block's time is in whole seconds and our clock is not the chain's: the block that
/// held the transaction may be dated a little before the order. A record that begins only
/// then cannot say that no block held it.
#[test]
fn a_record_that_begins_right_before_the_order_cannot_say_it_never_settled() -> Result<()> {
    let mut d = Desk::new()?;
    let e = d.engine();
    let seen = Seen::of(&d, 1);
    let t = d.t;
    bought(d.early(&e, &seen)?);
    d.recorded_to(t + ahead::LOST_MS)?;
    db::put(&d.c, "first_snapshot", &(t - 2_000))?;
    assert!(ahead::unsettled(&d.c, &d.cfg, t + ahead::LOST_MS + 1_000)?);
    assert_eq!(d.alerts(ahead::UNSETTLED)?, Vec::<String>::new());
    // One that reaches back further can.
    db::put(&d.c, "first_snapshot", &(t - 6_000))?;
    assert!(!ahead::unsettled(&d.c, &d.cfg, t + ahead::LOST_MS + 1_000)?);
    assert_eq!(d.alerts(ahead::UNSETTLED)?.len(), 1);
    Ok(())
}

/// The list of markets cannot be read for a while, so the log of a buy is kept as one of an
/// unknown market. The list is back when another node pushes the transaction, late: no order
/// is made for it, by this program or by one that starts anew on the same ledger. One of
/// which no log has come is bought with, and once, however often it is pushed.
#[test]
fn a_buy_that_settled_while_its_market_was_not_known_is_not_bought_ahead() -> Result<()> {
    let mut d = Desk::new()?;
    let e = d.engine();
    let word = |n: u128| format!("{n:064x}");
    let token = d.m.tokens.iter().find(|(_, dir)| **dir == Direction::U);
    let token = ethnum::U256::from_str_radix(token.expect("a token").0, 10)?;
    let late = Seen::of(&d, 1);
    let log = Log {
        address: d.m.exchange.clone(),
        transaction_hash: late.tx.clone(),
        block_number: "0x3e8".into(),
        log_index: "0x3".into(),
        block_timestamp: Some(format!("0x{:x}", d.t / 1000)),
        block_hash: None,
        removed: false,
        topics: vec![
            FILLED.clone(),
            late.orders[0].clone(),
            topic_address(&late.wallet),
            topic_address(&d.m.exchange),
        ],
        data: format!(
            "0x{}{token:064x}{}{}{}",
            word(0),
            word(late.cash.0),
            word(late.qty.0),
            word(0)
        ),
    };
    e.unmapped(&d.c, &log, d.t)?;
    let kept: String =
        d.c.query_row("SELECT source||':'||id FROM raw", [], |r| r.get(0))?;
    assert_eq!(kept, format!("unmapped:56:{}:3", late.tx));
    for e in [&e, &d.engine()] {
        match d.early(e, &late)? {
            Early::Left(why) => assert_eq!(why, "这笔成交已经上链"),
            Early::Bought(decision) => panic!("an order was made: {}", decision.reason),
        }
    }
    assert_eq!(d.orders()?, 0);

    let new = Seen::of(&d, 2);
    bought(d.early(&e, &new)?);
    for e in [&e, &d.engine()] {
        match d.early(e, &new)? {
            Early::Left(why) => assert_eq!(why, UNPROVEN),
            Early::Bought(decision) => panic!("a second order was made: {}", decision.reason),
        }
    }
    assert_eq!(d.orders()?, 1);
    Ok(())
}
