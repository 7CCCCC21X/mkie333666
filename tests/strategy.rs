use anyhow::Result;
use predict_cluster::{
    config::{Config, QuantityUnit, Watchlist, read_json},
    db,
    engine::{Engine, Observation},
    matches,
    orders::{self, Intent, Portfolio, Receipt, Status},
    protocol::{
        Book,
        Direction::{self, D, U},
        Fill, Log, Market,
        Side::{self, Buy, Sell},
        keccak, mark,
    },
    replay::Simulation,
    units::{Amount, CLOCK_SKEW_MS, ONE, ZERO, beijing_day},
};
use rusqlite::Connection;
use serde_json::json;
use std::{
    path::Path,
    sync::{Arc, Barrier},
};
fn a(v: &str) -> Amount {
    v.parse().unwrap()
}
struct Sim {
    w: Watchlist,
    e: Engine,
    m: Market,
    c: Connection,
    b: Book,
    t: i64,
}
impl Sim {
    fn new() -> Result<Self> {
        let w = Watchlist::load("watchlist.json")?;
        let cfg = Config::load("config.json")?;
        let m = read_json::<Simulation>("simulation.json")?.market(Path::new("fixtures"))?;
        let t = m.start + 30000;
        Ok(Self {
            e: Engine::new(&cfg, &w),
            m,
            c: db::memory()?,
            b: Book {
                time: t,
                bids: vec![(a("0.49"), a("100"))],
                asks: vec![(a("0.51"), a("100"))],
            },
            w,
            t,
        })
    }
    fn f(&self, i: u64, person: usize, dir: Direction, side: Side, n: &str) -> Fill {
        let qty = a(n);
        Fill {
            id: format!("56:tx:{i}"),
            tx: keccak(format!("tx:{i}")),
            hash: keccak("same-order"),
            wallet: self.w.accounts[person].address.clone(),
            block: 2,
            index: i,
            time: self.t,
            market: self.m.id.clone(),
            side,
            dir,
            taker: side == Buy,
            qty,
            cash: qty.cost(a("0.5")).unwrap(),
            fee: ZERO,
        }
    }
    fn play(&mut self, f: &Fill, hist: bool) -> Result<&'static str> {
        Ok(db::write(&mut self.c, |c| {
            self.e.ingest(
                c,
                Observation {
                    fill: f,
                    market: &self.m,
                    book: Some(&self.b),
                    observed: self.t,
                    now: self.t,
                    history: hist,
                },
                f,
            )
        })?
        .reason)
    }
    fn apply(&mut self, f: Fill) -> Result<&'static str> {
        self.play(&f, false)
    }
    fn p(&self) -> Result<Portfolio> {
        Portfolio::load(&self.c, &self.e.cfg, self.t)
    }
    fn count(&self) -> Result<i64> {
        Ok(self
            .c
            .query_row("SELECT count(*) FROM intents", [], |r| r.get(0))?)
    }
    fn advance(&mut self, ms: i64) {
        self.t += ms;
        self.b.time = self.t;
    }
}

#[test]
fn exact_price_protection_and_no_bump_to_meet_minimum() -> Result<()> {
    let mut s = Sim::new()?;
    s.b.asks = vec![
        (a("0.53"), a("3")),
        (a("0.56"), a("10")),
        (a("0.57"), a("100")),
    ];
    let q = orders::quote(&s.m, &s.b, U, Buy, a("5"), a("0.56"))?;
    assert!(q.full && q.worst == a("0.56") && q.avg < a("0.56") && q.fee_in_received_asset > ZERO);
    s.b.asks[1].0 = a("0.57");
    let mut f = s.f(1, 0, U, Buy, "1000");
    f.cash = a("550");
    assert_eq!(s.apply(f)?, "深度、限价或起订量");
    s.advance(4000);
    s.b.asks = vec![(a("0.50"), a("100"))];
    s.m.min_value = a("5.01");
    assert_eq!(s.apply(s.f(2, 0, U, Buy, "1000"))?, "深度、限价或起订量");
    s.advance(4000);
    s.m.min_value = ONE;
    s.m.min_qty = a("11");
    assert_eq!(s.apply(s.f(3, 0, U, Buy, "1000"))?, "深度、限价或起订量");
    assert_eq!(s.count()?, 0);
    Ok(())
}

#[test]
fn risk_funds_freshness_market_period_and_observation_only() -> Result<()> {
    for i in 0..13 {
        let mut s = Sim::new()?;
        let mut f = s.f(1, 0, U, Buy, "1000");
        match i {
            0 => s.e.cfg.cash = a("4"),
            1 => s.e.cfg.loss = a("4"),
            2 => s.e.cfg.max_market = a("4"),
            3 => s.b.time -= 1001,
            4 => f.time -= 3001,
            5 => s.m.seconds = 60,
            6 => s.m.asset = "ETH".into(),
            7 => s.m.valid_until = s.t - 1,
            8 => f = s.f(1, 12, U, Buy, "1000"),
            9 => f.taker = false,
            10 => db::control(&s.c, db::Control::Emergency)?,
            11 => s.e.cfg.chase = a("0.009"),
            _ => {
                s.t = s.m.end - 19000;
                f.time = s.t;
                s.b.time = s.t;
            }
        }
        assert_ne!(s.apply(f)?, "BUY", "case {i}");
        assert_eq!(s.count()?, 0);
    }
    Ok(())
}

#[test]
fn buys_sells_and_one_reversal_symmetrically_with_manual_position_untouched() -> Result<()> {
    for dir in [U, D] {
        let mut s = Sim::new()?;
        db::put(&s.c, "manual", &a("50"))?;
        assert_eq!(s.apply(s.f(1, 0, dir, Buy, "1000"))?, "BUY");
        let before = s.p()?.positions[&s.m.id].qty;
        assert!(before < a("5").ratio(ONE, a("0.51"))?);
        assert_ne!(s.apply(s.f(2, 1, dir, Buy, "1000"))?, "BUY");
        assert_ne!(s.apply(s.f(3, 2, dir.opposite(), Buy, "1000"))?, "BUY");
        assert_eq!(s.apply(s.f(4, 0, dir, Sell, "250"))?, "SELL");
        assert_eq!(s.p()?.positions[&s.m.id].qty, before.ratio(a("3"), a("4"))?);
        assert_eq!(s.apply(s.f(5, 0, dir, Sell, "750"))?, "SELL");
        assert_eq!(s.p()?.positions[&s.m.id].qty, ZERO);
        assert_eq!(s.apply(s.f(6, 0, dir.opposite(), Buy, "1000"))?, "BUY");
        assert_eq!(s.p()?.positions[&s.m.id].opens, 2);
        s.advance(4000);
        assert_eq!(s.apply(s.f(7, 0, dir.opposite(), Sell, "1000"))?, "SELL");
        assert_ne!(s.apply(s.f(8, 0, dir, Buy, "1000"))?, "BUY");
        assert_eq!(db::get::<Amount>(&s.c, "manual")?, Some(a("50")));
        assert_eq!(s.count()?, 5);
    }
    Ok(())
}
#[test]
fn an_account_taken_off_the_list_is_still_followed_out_of_our_position() -> Result<()> {
    let mut s = Sim::new()?;
    assert_eq!(s.apply(s.f(1, 0, U, Buy, "1000"))?, "BUY");
    // Account 12 is watched but never a signal.
    assert_eq!(s.apply(s.f(2, 12, U, Buy, "1000"))?, "仅观察");
    let held = s.p()?.positions[&s.m.id].qty;
    // Account 0 leaves the list while our position after it is still open.
    let mut w = s.w.clone();
    w.accounts[0].paper_signal = false;
    s.e = Engine::new(&s.e.cfg, &w);
    assert_eq!(s.apply(s.f(3, 0, U, Sell, "500"))?, "SELL");
    assert_eq!(s.p()?.positions[&s.m.id].qty, held.ratio(ONE, a("2"))?);
    // An exit by an account we did not follow means nothing to us.
    assert_eq!(s.apply(s.f(4, 12, U, Sell, "500"))?, "仅观察");
    assert_eq!(s.apply(s.f(5, 0, U, Sell, "500"))?, "SELL");
    assert_eq!(s.p()?.positions[&s.m.id].qty, ZERO);
    // With nothing left to exit, the account opens nothing new.
    assert_eq!(s.apply(s.f(6, 0, U, Buy, "1000"))?, "仅观察");
    Ok(())
}
#[test]
fn a_changed_capital_moves_the_cash_and_cannot_drop_below_open_positions() -> Result<()> {
    let mut s = Sim::new()?;
    let start = s.e.cfg.cash;
    assert_eq!(Portfolio::adopt_capital(&s.c, &s.e.cfg, s.t)?, None);
    assert_eq!(s.apply(s.f(1, 0, U, Buy, "1000"))?, "BUY");
    let p = s.p()?;
    let used = start.minus(p.cash)?;
    assert!(used > ZERO);
    // Raised by 10: ten more to spend.
    s.e.cfg.cash = start.plus(a("10"))?;
    assert!(Portfolio::adopt_capital(&s.c, &s.e.cfg, s.t)?.is_some());
    assert_eq!(s.p()?.cash, p.cash.plus(a("10"))?);
    assert_eq!(Portfolio::adopt_capital(&s.c, &s.e.cfg, s.t)?, None);
    // Lowered to exactly what the position uses: nothing left to spend.
    s.e.cfg.cash = used;
    assert!(Portfolio::adopt_capital(&s.c, &s.e.cfg, s.t)?.is_some());
    assert_eq!(s.p()?.cash, ZERO);
    // Lower than that is refused and changes nothing.
    s.e.cfg.cash = used.minus(a("0.01"))?;
    let err = Portfolio::adopt_capital(&s.c, &s.e.cfg, s.t).unwrap_err();
    assert!(err.to_string().contains("持仓还占用着这部分资金"), "{err}");
    assert_eq!(s.p()?.cash, ZERO);
    assert_eq!(db::get::<Amount>(&s.c, "capital")?, Some(used));
    Ok(())
}
#[test]
fn never_reverse_on_partial_exit_or_dual_position() -> Result<()> {
    let mut s = Sim::new()?;
    s.apply(s.f(1, 0, U, Buy, "1000"))?;
    db::control(&s.c, db::Control::Pause)?;
    s.b.bids[0].1 = a("2");
    assert_eq!(s.apply(s.f(2, 0, U, Sell, "1000"))?, "SELL");
    assert!(s.p()?.positions[&s.m.id].qty > ZERO);
    db::control(&s.c, db::Control::Resume)?;
    assert_eq!(s.apply(s.f(3, 0, D, Buy, "1000"))?, "旧仓未确认平仓");
    let mut s = Sim::new()?;
    s.apply(s.f(1, 0, U, Buy, "1000"))?;
    assert_eq!(s.apply(s.f(2, 0, D, Buy, "1000"))?, "目标双边持仓");
    Ok(())
}
#[test]
fn a_rounding_rest_is_an_exit_and_not_a_second_side() -> Result<()> {
    let mut s = Sim::new()?;
    s.m.min_value = ONE;
    s.m.min_qty = a("0.01");
    assert_eq!(s.apply(s.f(1, 0, U, Buy, "1000"))?, "BUY");
    // The leader's own size rounding leaves half a share. Ours would have kept 0.005.
    s.advance(1000);
    assert_eq!(s.apply(s.f(2, 0, U, Sell, "999.5"))?, "SELL");
    assert_eq!(s.p()?.positions[&s.m.id].qty, ZERO);
    // Half a share is not a second side, and nothing of ours is left to wait for.
    s.advance(1000);
    assert_eq!(s.apply(s.f(3, 0, D, Buy, "1000"))?, "BUY");
    assert!(!db::flag(&s.c, "pause")?);
    // With a stake of 3% of the leader's, the same half share would by proportion keep
    // 0.015 of ours: enough to sell, but the leader has left, so all of it goes.
    let mut s = Sim::new()?;
    s.m.min_value = ONE;
    s.m.min_qty = a("0.01");
    (s.e.cfg.fixed, s.e.cfg.max_order, s.e.cfg.max_market) = (a("15"), a("15"), a("20"));
    assert_eq!(s.apply(s.f(1, 0, U, Buy, "1000"))?, "BUY");
    s.advance(1000);
    assert_eq!(s.apply(s.f(2, 0, U, Sell, "999.5"))?, "SELL");
    assert_eq!(s.p()?.positions[&s.m.id].qty, ZERO);
    // A real holding on the other side still is one.
    let mut s = Sim::new()?;
    s.apply(s.f(1, 0, U, Buy, "1000"))?;
    s.advance(1000);
    s.apply(s.f(2, 0, U, Sell, "998"))?;
    s.advance(1000);
    assert_eq!(s.apply(s.f(3, 0, D, Buy, "1000"))?, "目标双边持仓");
    Ok(())
}
#[test]
fn an_exit_takes_along_a_rest_too_small_to_sell_later() -> Result<()> {
    let mut s = Sim::new()?;
    s.m.min_value = ONE;
    s.m.min_qty = a("0.01");
    assert_eq!(s.apply(s.f(1, 0, U, Buy, "1000"))?, "BUY");
    let held = s.p()?.positions[&s.m.id].qty;
    // The leader keeps one share, still a position, so ours shrinks by proportion. Our
    // rest of under 0.01 share could never be sold, so the sell takes it along.
    s.advance(1000);
    assert_eq!(s.apply(s.f(2, 0, U, Sell, "999"))?, "SELL");
    let data: String = s.c.query_row(
        "SELECT data FROM intents ORDER BY rowid DESC LIMIT 1",
        [],
        |r| r.get(0),
    )?;
    let exit: Intent = serde_json::from_str(&data)?;
    assert_eq!(exit.requested, held);
    assert_eq!(s.p()?.positions[&s.m.id].qty, ZERO);
    Ok(())
}
#[test]
fn a_rest_under_the_size_minimum_is_written_off() -> Result<()> {
    let mut s = Sim::new()?;
    s.m.min_qty = a("0.01");
    assert_eq!(s.apply(s.f(1, 0, U, Buy, "1000"))?, "BUY");
    let held = s.p()?.positions[&s.m.id].clone();
    // A sell that leaves 0.004 share, as rounding a live sell to five digits does.
    s.advance(1000);
    s.b.bids = vec![(a("0.49"), held.qty.minus(a("0.004"))?)];
    assert_eq!(s.apply(s.f(2, 0, U, Sell, "1000"))?, "SELL");
    let p = s.p()?;
    let rest = held.basis.ratio(a("0.004"), held.qty)?;
    assert_eq!(p.positions[&s.m.id].qty, ZERO);
    assert_eq!(p.positions[&s.m.id].basis, ZERO);
    // Its cost counts as lost, on top of the loss on the shares that were sold.
    assert!(p.loss >= rest && p.cash < held.basis.plus(p.cash)?);
    s.advance(1000);
    s.b.bids = vec![(a("0.49"), a("100"))];
    assert_eq!(s.apply(s.f(3, 0, D, Buy, "1000"))?, "BUY");
    Ok(())
}
#[test]
fn a_leader_who_left_no_longer_confirms() -> Result<()> {
    let mut s = Sim::new()?;
    s.e.cfg.confirmations = 2;
    assert_eq!(s.apply(s.f(1, 0, U, Buy, "1000"))?, "等待同向确认");
    assert_eq!(s.apply(s.f(2, 0, U, Sell, "1000"))?, "无对应策略仓位");
    assert_eq!(s.apply(s.f(3, 1, U, Buy, "1000"))?, "等待同向确认");
    // One that only trimmed still does.
    let mut s = Sim::new()?;
    s.e.cfg.confirmations = 2;
    s.apply(s.f(1, 0, U, Buy, "1000"))?;
    s.apply(s.f(2, 0, U, Sell, "500"))?;
    assert_eq!(s.apply(s.f(3, 1, U, Buy, "1000"))?, "BUY");
    Ok(())
}
#[test]
fn rolling_split_signals_cluster_confirmations_and_ratio_cap() -> Result<()> {
    let mut s = Sim::new()?;
    s.e.cfg.ratio = a("0.005");
    s.e.cfg.confirmations = 2;
    for i in 1..=200 {
        let f = s.f(i, 0, U, Buy, "5");
        let res = s.play(&f, false)?;
        assert_eq!(
            res,
            if i < 200 {
                "未首次跨线"
            } else {
                "等待同向确认"
            }
        );
        assert_eq!(s.play(&f, false)?, "重复");
    }
    assert_eq!(s.count()?, 0);
    assert_eq!(s.apply(s.f(201, 1, U, Buy, "1000"))?, "BUY");
    assert_eq!(s.p()?.positions[&s.m.id].spent, a("2.5"));
    s.advance(4000);
    assert_ne!(s.apply(s.f(202, 2, U, Buy, "1000"))?, "BUY");
    assert_eq!(s.count()?, 1);
    Ok(())
}
#[test]
fn equal_block_seconds_share_a_window_point_without_moving_any_crossing() -> Result<()> {
    let mut s = Sim::new()?;
    let (window, trigger) = (s.e.cfg.window_ms, s.e.cfg.trigger);
    // The reference keeps one point per log, the way the window used to be stored.
    let mut reference: Vec<(i64, Amount, Amount)> = vec![];
    let (mut index, mut crossings, mut bought) = (0, 0, 0);
    // Logs per block second. Quiet seconds drain the window so that it can cross again.
    for logs in [60, 60, 0, 0, 0, 90, 30, 0, 0, 0, 0, 120] {
        s.advance(1000);
        for part in 0..logs {
            index += 1;
            let mut f = s.f(index, 0, U, Buy, &(10 + part % 7).to_string());
            f.cash = f.qty.cost(a(["0.5", "0.52", "0.55"][part % 3]))?;
            // A log of the previous block can still arrive after newer ones.
            if part == 2 {
                f.time -= 1000;
            }
            reference.retain(|p| p.0 > f.time - window && p.0 <= f.time);
            let previous = reference.iter().try_fold(ZERO, |n, p| n.plus(p.2))?;
            let total = previous.plus(f.cash)?;
            reference.push((f.time, f.qty, f.cash));
            let reason = s.play(&f, false)?;
            if total < trigger || previous >= trigger {
                assert_eq!(reason, "未首次跨线", "log {index}");
                continue;
            }
            crossings += 1;
            assert_ne!(reason, "未首次跨线", "log {index}");
            if reason == "BUY" {
                bought += 1;
                let qty = reference.iter().try_fold(ZERO, |n, p| n.plus(p.1))?;
                let hash: String =
                    s.c.query_row("SELECT hash FROM intents", [], |r| r.get(0))?;
                let i = Intent::by_hash(&s.c, &hash)?.unwrap();
                assert_eq!(i.vwap, total.ratio(ONE, qty)?);
            }
        }
    }
    assert_eq!((crossings, bought), (3, 1));
    let stored: String =
        s.c.query_row("SELECT value FROM kv WHERE key LIKE 'win:%'", [], |r| {
            r.get(0)
        })?;
    let points = serde_json::from_str::<Vec<serde_json::Value>>(&stored)?.len();
    assert!(points <= 3, "{points} points stored for {index} logs");
    Ok(())
}
#[test]
fn small_exits_accumulate_and_stale_exit_freezes_opening() -> Result<()> {
    let mut s = Sim::new()?;
    // About 9.8 shares held: a tenth of them is under the size minimum, three tenths are not.
    s.m.min_qty = a("2");
    s.apply(s.f(1, 0, U, Buy, "1000"))?;
    assert_eq!(s.apply(s.f(2, 0, U, Sell, "100"))?, "深度、限价或起订量");
    assert_eq!(s.apply(s.f(3, 0, U, Sell, "200"))?, "SELL");
    let mut f = s.f(4, 0, U, Sell, "700");
    f.time -= 4000;
    assert_eq!(s.apply(f)?, "卖出信号过期");
    assert!(db::flag(&s.c, "pause")?);
    Ok(())
}
#[test]
fn a_sell_under_the_buy_minimum_still_closes_the_position() -> Result<()> {
    let mut s = Sim::new()?;
    // The venue wants a buy worth 1 USDT. A market sell only has to be 0.01 share.
    s.m.min_value = ONE;
    s.m.min_qty = a("0.01");
    assert_eq!(s.apply(s.f(1, 0, U, Buy, "1000"))?, "BUY");
    let held = s.p()?.positions[&s.m.id].qty;
    // The position has lost most of its value when the leader leaves.
    s.advance(1000);
    s.b.bids = vec![(a("0.05"), a("1000"))];
    let mut exit = s.f(2, 0, U, Sell, "1000");
    exit.cash = exit.qty.cost(a("0.05"))?;
    assert!(held.cost(a("0.05"))? < ONE);
    assert_eq!(s.apply(exit)?, "SELL");
    assert!(!db::flag(&s.c, "pause")?);
    // A buy under the minimum value is still refused: exact_price_protection_and_no_bump_to_meet_minimum.
    Ok(())
}
#[test]
fn clocks_up_to_a_second_ahead_still_trade_and_further_ahead_is_refused() -> Result<()> {
    // Block times and venue books may run up to a second ahead of our clock.
    let mut s = Sim::new()?;
    let mut f = s.f(1, 0, U, Buy, "1000");
    f.time += CLOCK_SKEW_MS;
    s.b.time = s.t + CLOCK_SKEW_MS;
    assert_eq!(s.apply(f)?, "BUY");
    let mut f = s.f(2, 0, U, Sell, "500");
    f.time += CLOCK_SKEW_MS;
    assert_eq!(s.apply(f)?, "SELL");
    assert!(!db::flag(&s.c, "pause")?);
    // A block time further ahead is no signal to enter.
    let mut s = Sim::new()?;
    let mut f = s.f(1, 0, U, Buy, "1000");
    f.time += CLOCK_SKEW_MS + 1;
    assert_eq!(s.apply(f)?, "暂停、过期或临近结束");
    // Nor is a book that far ahead a price to enter at.
    s.advance(5000);
    s.b.time += CLOCK_SKEW_MS + 1;
    assert_eq!(s.apply(s.f(2, 0, U, Buy, "1000"))?, "盘口过期");
    assert_eq!(s.count()?, 0);
    assert!(!db::flag(&s.c, "pause")?);
    // An exit stamped that far ahead stops opening until the position is checked.
    s.advance(5000);
    assert_eq!(s.apply(s.f(3, 0, U, Buy, "1000"))?, "BUY");
    let mut f = s.f(4, 0, U, Sell, "500");
    f.time += CLOCK_SKEW_MS + 1;
    assert_eq!(s.apply(f)?, "卖出信号过期");
    assert!(db::flag(&s.c, "pause")?);
    Ok(())
}
#[test]
fn two_connections_compete_and_restart_cannot_copy_twice() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("shared.sqlite");
    let barrier = Arc::new(Barrier::new(2));
    let mut workers = vec![];
    for _ in 0..2 {
        let b = barrier.clone();
        let mut sim = Sim::new()?;
        sim.c = db::open(&path)?;
        workers.push(std::thread::spawn(move || -> Result<&'static str> {
            b.wait();
            sim.apply(sim.f(1, 0, U, Buy, "1000"))
        }));
    }
    let mut results = vec![];
    for t in workers {
        results.push(t.join().unwrap()?);
    }
    assert!(results.contains(&"重复") && results.contains(&"BUY"));
    let mut s = Sim::new()?;
    s.c = db::open(&path)?;
    assert_eq!(s.apply(s.f(1, 0, U, Buy, "1000"))?, "重复");
    assert_eq!(s.play(&s.f(2, 0, U, Sell, "20"), true)?, "历史补账");
    assert!(db::flag(&s.c, "pause")?);
    let mut late = s.f(3, 0, U, Buy, "1000");
    late.block = 1;
    assert_eq!(s.apply(late)?, "仓位未知");
    assert_eq!(s.count()?, 1);
    Ok(())
}
#[test]
fn timeout_then_partial_then_confirmed_is_idempotent_and_pending_blocks() -> Result<()> {
    let mut s = Sim::new()?;
    let f = s.f(1, 0, U, Buy, "1000");
    let q = orders::quote(&s.m, &s.b, U, Buy, a("5"), a("0.51"))?;
    let intent = Intent::plan(&f, 1, a("5"), a("0.51"), a("0.50"), q);
    assert!(intent.reserve(&s.c)?);
    orders::reconcile(
        &s.c,
        &s.e.cfg,
        &intent.hash,
        Status::Unknown,
        Receipt::default(),
        s.t,
    )?;
    assert!(!intent.reserve(&s.c)?);
    assert!(db::control(&s.c, db::Control::Resume).is_err());
    assert_eq!(s.apply(s.f(2, 0, D, Buy, "1000"))?, "冻结");
    let r = Receipt {
        qty: a("2"),
        cash: a("1.02"),
        fee_asset: a("0.001"),
    };
    for delta in [a("2"), ZERO] {
        assert_eq!(
            orders::reconcile(
                &s.c,
                &s.e.cfg,
                &intent.hash,
                Status::Pending,
                r.clone(),
                s.t
            )?,
            delta
        );
    }
    let final_receipt = intent.receipt();
    let expected = final_receipt.qty.minus(final_receipt.fee_asset)?;
    orders::reconcile(
        &s.c,
        &s.e.cfg,
        &intent.hash,
        Status::Filled,
        final_receipt.clone(),
        s.t,
    )?;
    assert_eq!(
        orders::reconcile(
            &s.c,
            &s.e.cfg,
            &intent.hash,
            Status::Filled,
            final_receipt,
            s.t
        )?,
        ZERO
    );
    assert_eq!(s.p()?.positions[&s.m.id].qty, expected);
    assert!(!db::pending(&s.c, None)?);
    assert_eq!(s.p()?.cash, a("95"));
    assert!(!intent.reserve(&s.c)?);
    Ok(())
}
#[test]
fn depth_mirror_and_settlement_once() -> Result<()> {
    let mut s = Sim::new()?;
    s.b.bids.push((a("0.40"), ONE));
    assert_eq!(s.b.levels(D, Buy)?[1].0, a("0.6"));
    assert_eq!(mark(a("101"), D, Some(&s.b), None)?, None);
    assert_eq!(mark(a("5"), D, Some(&s.b), None)?, Some(a("2.45")));
    assert_eq!(mark(a("5"), D, None, Some(U))?, Some(ZERO));
    s.apply(s.f(1, 0, U, Buy, "1000"))?;
    let cash = s.p()?.cash.plus(s.p()?.positions[&s.m.id].qty)?;
    for _ in 0..2 {
        orders::settle(&s.c, &s.e.cfg, &s.m, U, s.m.end)?;
    }
    assert_eq!(s.p()?.cash, cash);
    assert_eq!(s.p()?.positions[&s.m.id].qty, ZERO);
    assert!(orders::settle(&s.c, &s.e.cfg, &s.m, D, s.m.end).is_err());
    Ok(())
}
#[test]
fn both_bids_cross_source_partial_dedup_and_conflict_freeze() -> Result<()> {
    let mut s = Sim::new()?;
    let f = s.f(1, 0, U, Buy, "1000");
    let mut other = s.f(2, 1, D, Buy, "2");
    other.taker = false;
    other.tx = f.tx.clone();
    s.play(&f, false)?;
    s.play(&other, false)?;
    let row = json!({"id":"a","transactionHash":f.tx,"taker":{"signer":f.wallet,"hash":f.hash,"quoteType":"Bid","outcome":"Up","amount":f.qty.0.to_string(),"price":"0.5","fee":"0"},"makers":[{"signer":other.wallet,"hash":other.hash,"quoteType":"Bid","outcome":"Down","amount":other.qty.0.to_string(),"price":"0.5","fee":"0"}]});
    let targets = s.w.signals();
    for n in [2, 0] {
        assert_eq!(
            matches::record(&s.c, &s.m, &row, &targets, QuantityUnit::Wei, s.t, 1)?,
            n
        );
    }
    assert_eq!(matches::check_due(&s.c, s.t + 1)?, 0);
    assert_eq!(s.count()?, 1);
    let mut conflict = row;
    conflict["taker"]["amount"] = json!("123");
    matches::record(&s.c, &s.m, &conflict, &targets, QuantityUnit::Wei, s.t, 1)?;
    assert!(db::flag(&s.c, &format!("lock:{}", s.m.id))?);
    Ok(())
}

#[test]
fn position_snapshot_cannot_replace_newer_provisional_fill_and_discrepancy_locks() -> Result<()> {
    let mut s = Sim::new()?;
    let w = s.w.accounts[0].address.clone();
    Engine::verify_target(&s.c, &s.m.id, &w, 1, [ZERO, ZERO], s.t)?;
    s.apply(s.f(1, 0, U, Buy, "1000"))?;
    Engine::verify_target(&s.c, &s.m.id, &w, 1, [ZERO, ZERO], s.t)?;
    assert_eq!(Engine::target_qty(&s.c, &s.m.id, &w, U)?, Some(a("1000")));
    Engine::verify_target(&s.c, &s.m.id, &w, 2, [a("999"), ZERO], s.t)?;
    assert_eq!(Engine::target_qty(&s.c, &s.m.id, &w, U)?, None);
    assert!(db::flag(&s.c, &format!("lock:{}", s.m.id))?);
    Ok(())
}

#[test]
fn first_fill_in_unmapped_market_notifies_once_without_inventing_direction() -> Result<()> {
    let s = Sim::new()?;
    let sample = std::fs::read_to_string("fixtures/orderfilled.jsonl")?;
    for line in sample.lines().take(2) {
        let log = serde_json::from_str(line)?;
        s.e.unmapped(&s.c, &log, s.t)?;
        s.e.unmapped(&s.c, &log, s.t)?;
    }
    assert_eq!(s.count()?, 0);
    assert_eq!(db::notifications(&s.c)?["queued"], 1);
    Ok(())
}

#[test]
fn fills_in_other_markets_are_counted_per_beijing_day_for_the_check() -> Result<()> {
    let s = Sim::new()?;
    let sample = std::fs::read_to_string("fixtures/orderfilled.jsonl")?;
    let logs = sample
        .lines()
        .take(2)
        .map(serde_json::from_str)
        .collect::<serde_json::Result<Vec<Log>>>()?;
    let at = logs[0].time()?;
    let owner = logs[0].owner()?;
    // Another log of the same block from someone else, `seconds` later.
    let other = |index: &str, seconds: i64| {
        let mut log = logs[1].clone();
        log.log_index = index.into();
        log.block_timestamp = Some(format!("{:#x}", at / 1000 + seconds));
        log.topics[2] = format!("0x{:064x}", 0xbbu8);
        log
    };
    let seen = |c: &Connection| -> Result<(i64, u64, i64, String)> {
        let v: serde_json::Value = db::get(c, "elsewhere")?.unwrap();
        Ok((
            v["day"].as_i64().unwrap(),
            v["count"].as_u64().unwrap(),
            v["last"].as_i64().unwrap(),
            v["wallet"].as_str().unwrap().to_owned(),
        ))
    };
    // Yesterday's count starts over. A repeat delivery is counted once.
    let day = beijing_day(at);
    db::put(
        &s.c,
        "elsewhere",
        &json!({"day": day - 1, "count": 50, "last": at - 86_400_000, "wallet": "0x00"}),
    )?;
    for log in &logs {
        s.e.unmapped(&s.c, log, s.t)?;
        s.e.unmapped(&s.c, log, s.t)?;
    }
    assert_eq!(seen(&s.c)?, (day, 2, at, owner.clone()));
    // A log that arrives late counts, but the latest one stays the latest.
    s.e.unmapped(&s.c, &other("0x900", -60), s.t)?;
    assert_eq!(seen(&s.c)?, (day, 3, at, owner));
    // The next Beijing day starts a new count.
    let tomorrow = (day + 1) * 86_400 - 8 * 3600 - at / 1000;
    s.e.unmapped(&s.c, &other("0x901", tomorrow), s.t)?;
    let wallet = format!("0x{:040x}", 0xbbu8);
    assert_eq!(
        seen(&s.c)?,
        (day + 1, 1, at + tomorrow * 1000, wallet.clone())
    );
    // A log of the day before no longer adds to today.
    s.e.unmapped(&s.c, &other("0x902", 1), s.t)?;
    assert_eq!(seen(&s.c)?, (day + 1, 1, at + tomorrow * 1000, wallet));
    // Nothing here becomes a decision.
    assert_eq!(s.count()?, 0);
    Ok(())
}

#[test]
fn hundreds_of_split_sales_consume_increment_once_even_on_overlapping_windows() -> Result<()> {
    let mut s = Sim::new()?;
    assert_eq!(s.apply(s.f(1, 0, U, Buy, "1000"))?, "BUY");
    let initial = s.p()?.positions[&s.m.id].qty;
    let sales = (2..=201)
        .map(|index| {
            let mut f = s.f(index, 0, U, Sell, "2");
            f.hash = keccak("burst-exit");
            (f.clone(), f, s.t)
        })
        .collect::<Vec<_>>();
    let play = |s: &mut Sim, rows: &[(Fill, Fill, i64)]| {
        db::write(&mut s.c, |c| {
            s.e.ingest_burst(c, &s.m, Some(&s.b), rows, s.t + 50, false)
        })
    };
    let d = play(&mut s, &sales)?;
    assert_eq!(d.reason, "SELL");
    let i = Intent::by_hash(&s.c, &d.intent.unwrap())?.unwrap();
    assert_eq!(i.target_qty, a("400"));
    assert_eq!(s.p()?.positions[&s.m.id].qty, initial.cost(a("0.6"))?);
    assert_eq!(play(&mut s, &sales)?.reason, "重复");
    assert_eq!(s.count()?, 2);
    let mut next = sales[190..].to_vec();
    let mut fresh = s.f(202, 0, U, Sell, "600");
    fresh.hash = keccak("burst-exit");
    next.push((fresh.clone(), fresh, s.t + 50));
    let d = play(&mut s, &next)?;
    assert_eq!(d.reason, "SELL");
    assert_eq!(
        Intent::by_hash(&s.c, &d.intent.unwrap())?
            .unwrap()
            .target_qty,
        a("600")
    );
    assert_eq!(s.p()?.positions[&s.m.id].qty, ZERO);
    assert_eq!(s.count()?, 3);
    assert_eq!(
        s.c.query_row("SELECT count(*) FROM raw WHERE source='chain'", [], |r| r
            .get::<_, i64>(
            0
        ))?,
        202
    );
    assert_eq!(s.apply(s.f(203, 0, D, Buy, "1000"))?, "BUY");
    Ok(())
}

#[test]
fn late_sale_or_mixed_accounts_cannot_be_merged() -> Result<()> {
    let mut s = Sim::new()?;
    s.apply(s.f(1, 0, U, Buy, "1000"))?;
    let before = s.p()?.positions[&s.m.id].qty;
    let part = |i, p, dt| {
        let f = s.f(i, p, U, Sell, "20");
        (f.clone(), f, s.t + dt)
    };
    let late = vec![part(2, 0, 0), part(3, 0, 51)];
    let other = vec![part(2, 0, 0), part(3, 1, 1)];
    let reversed = vec![part(3, 0, 0), part(2, 0, 1)];
    let mut dispatch = |rows: &[(Fill, Fill, i64)]| {
        db::write(&mut s.c, |c| {
            s.e.ingest_burst(c, &s.m, Some(&s.b), rows, s.t + 60, false)
        })
    };
    assert!(dispatch(&late).is_err());
    assert!(dispatch(&other).is_err());
    assert_eq!(dispatch(&reversed)?.reason, "仓位未知");
    assert!(db::flag(&s.c, &format!("lock:{}", s.m.id))?);
    assert_eq!(s.p()?.positions[&s.m.id].qty, before);
    assert_eq!(s.count()?, 1);
    Ok(())
}
