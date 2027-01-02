use anyhow::Result;
use predict_cluster::{
    check,
    config::{Account, Config, QuantityUnit, Watchlist, read_json},
    db,
    engine::{Engine, Observation},
    follow, matches,
    monitor::{Graph, TRACKED},
    orders::{self, Intent, Portfolio, Receipt, Status},
    protocol::{
        Book,
        Direction::{self, D, U},
        Fill, Log, Market, Protocol,
        Side::{self, Buy, Sell},
        keccak, mark,
    },
    replay::Simulation,
    review,
    risk::{self, Refused, Risk},
    units::{self, Amount, CLOCK_SKEW_MS, ONE, ZERO, beijing_day},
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
            fee_in_cash: side == Sell,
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
fn the_follow_list_in_the_ledger_decides_from_the_next_fill() -> Result<()> {
    let mut s = Sim::new()?;
    let (cfg, w) = (s.e.cfg.clone(), s.w.clone());
    let watched = w.accounts[12].address.clone();
    let first = w.accounts[0].address.clone();
    let configured = follow::configured(&cfg, &w, false);
    let t = s.t;
    db::write(&mut s.c, |c| follow::adopt(c, &cfg, &w, &configured, t))?;
    let console = |s: &mut Sim, a: &str, on: bool| -> Result<Vec<String>> {
        let item = follow::Item {
            address: a.to_owned(),
            follow: on,
            name: String::new(),
        };
        let t = s.t;
        db::write(&mut s.c, |c| {
            follow::change(c, &cfg, &w, &[item], follow::By::Web, t)
        })
    };
    // Account 12 is watched only until the console follows it. The engine stays as built.
    assert_eq!(s.apply(s.f(1, 12, U, Buy, "1000"))?, "仅观察");
    s.advance(4000);
    console(&mut s, &watched, true)?;
    assert_eq!(s.apply(s.f(2, 12, U, Buy, "1000"))?, "BUY");
    let held = s.p()?.positions[&s.m.id].qty;
    // An account the console stops following opens nothing.
    console(&mut s, &first, false)?;
    s.advance(4000);
    assert_eq!(s.apply(s.f(3, 0, D, Buy, "1000"))?, "仅观察");
    // Neither does account 12 once dropped, but our position after it follows its exit.
    console(&mut s, &watched, false)?;
    s.advance(4000);
    assert_eq!(s.apply(s.f(4, 12, U, Buy, "1000"))?, "仅观察");
    assert_eq!(s.apply(s.f(5, 12, U, Sell, "1000"))?, "SELL");
    assert!(s.p()?.positions.get(&s.m.id).is_none_or(|p| p.qty < held));
    // Our own wallet is never followed, whatever the ledger says.
    db::put(&s.c, follow::IN_FORCE, &[&watched])?;
    s.e.cfg.own.push(watched.clone());
    s.advance(4000);
    assert_eq!(s.apply(s.f(6, 12, D, Buy, "1000"))?, "仅观察");
    Ok(())
}
/// A start, which puts the configured limits in force when they changed.
fn start(s: &mut Sim) -> Result<Option<String>> {
    let (cfg, t) = (s.e.cfg.clone(), s.t);
    db::write(&mut s.c, |c| risk::adopt(c, &cfg, t))
}
/// A change from the web console, based on the limits in force.
fn console(s: &mut Sim, edit: impl FnOnce(&mut Risk)) -> Result<Vec<String>> {
    let base = Risk::load(&s.c, &s.e.cfg)?;
    let mut new = base.clone();
    edit(&mut new);
    let (cfg, t) = (s.e.cfg.clone(), s.t);
    db::write(&mut s.c, |c| risk::change(c, &cfg, &base, &new, t))
}
fn refusal(e: anyhow::Error) -> String {
    e.downcast_ref::<Refused>()
        .map(|r| r.0.clone())
        .unwrap_or_else(|| panic!("not a refusal: {e:#}"))
}
fn changes_alerted(s: &Sim) -> Result<Vec<String>> {
    let mut q =
        s.c.prepare("SELECT body FROM alerts WHERE kind=? ORDER BY rowid")?;
    let rows = q
        .query_map([risk::CHANGED], |r| r.get(0))?
        .collect::<rusqlite::Result<Vec<String>>>()?;
    Ok(rows)
}
#[test]
fn a_changed_capital_moves_the_cash_and_cannot_drop_below_open_positions() -> Result<()> {
    let mut s = Sim::new()?;
    let start_cash = s.e.cfg.cash;
    assert_eq!(start(&mut s)?, None);
    assert_eq!(s.apply(s.f(1, 0, U, Buy, "1000"))?, "BUY");
    let p = s.p()?;
    let used = start_cash.minus(p.cash)?;
    assert!(used > ZERO);
    // Configured 10 higher: ten more to spend after the restart.
    s.e.cfg.cash = start_cash.plus(a("10"))?;
    let text = start(&mut s)?.unwrap();
    assert!(text.contains("策略本金：100 → 110 U"), "{text}");
    assert_eq!(s.p()?.cash, p.cash.plus(a("10"))?);
    assert_eq!(start(&mut s)?, None);
    // Lowered to exactly what the position uses: nothing left to spend.
    s.e.cfg.cash = used;
    assert!(start(&mut s)?.is_some());
    assert_eq!(s.p()?.cash, ZERO);
    // Lower than that is refused, changes nothing and stops the start.
    s.e.cfg.cash = used.minus(a("0.01"))?;
    let err = start(&mut s).unwrap_err();
    assert!(refusal(err).contains("持仓还占用着这部分资金"));
    assert_eq!(s.p()?.cash, ZERO);
    assert_eq!(db::get::<Amount>(&s.c, "capital")?, Some(used));
    assert_eq!(Risk::load(&s.c, &s.e.cfg)?.capital, used);
    // The refused start left the configuration of the last good start in place.
    s.e.cfg.cash = used;
    assert_eq!(start(&mut s)?, None);
    // The console moves the cash the same way.
    console(&mut s, |r| r.capital = used.plus(a("4")).unwrap())?;
    assert_eq!(s.p()?.cash, a("4"));
    // Smaller entries, so that only the money in the position stands in the way.
    let err = console(&mut s, |r| {
        r.capital = used.minus(a("0.01")).unwrap();
        (r.fixed, r.max_order) = (a("1"), a("1"));
    })
    .unwrap_err();
    assert!(refusal(err).contains("持仓还占用着这部分资金"));
    assert_eq!(s.p()?.cash, a("4"));
    Ok(())
}
#[test]
fn a_ledger_from_before_the_console_keeps_its_capital_and_cash() -> Result<()> {
    let mut s = Sim::new()?;
    // An older version stored only the capital its cash was set to.
    db::put(&s.c, "capital", &a("80"))?;
    assert_eq!(s.p()?.cash, a("80"));
    let text = start(&mut s)?.unwrap();
    assert_eq!(
        text,
        "config.json 有改动，启动时按其生效：\n策略本金：80 → 100 U\n策略现金：80 → 100 U"
    );
    assert_eq!(s.p()?.cash, a("100"));
    // Nothing booked yet: a console change of the capital is the cash at once.
    console(&mut s, |r| r.capital = a("150"))?;
    assert_eq!(s.p()?.cash, a("150"));
    Ok(())
}
#[test]
fn console_limits_apply_from_the_next_decision_until_the_configuration_changes() -> Result<()> {
    let mut s = Sim::new()?;
    // Before a start of this version, a change would never reach the bot.
    let err = console(&mut s, |r| r.loss = a("25")).unwrap_err();
    assert!(refusal(err).contains("旧版本"));
    assert_eq!(start(&mut s)?, None);
    let lines = console(&mut s, |r| {
        r.fixed = a("8");
        r.max_order = a("8");
        r.max_market = a("16");
    })?;
    assert_eq!(
        lines,
        [
            "每单金额：5 U → 8 U",
            "单笔上限：5 → 8 U",
            "每期累计买入：10 → 16 U"
        ]
    );
    let alerts = changes_alerted(&s)?;
    assert_eq!(alerts.len(), 1);
    assert!(
        alerts[0].contains("\n来自网页控制台，下一笔决策起生效\n每单金额：5 U → 8 U\n"),
        "{}",
        alerts[0]
    );
    assert_eq!(s.apply(s.f(1, 0, U, Buy, "1000"))?, "BUY");
    let hash: String =
        s.c.query_row("SELECT hash FROM intents", [], |r| r.get(0))?;
    assert_eq!(Intent::by_hash(&s.c, &hash)?.unwrap().requested, a("8"));
    // A restart with the same configuration keeps the console's limits.
    let console_limits = Risk::load(&s.c, &s.e.cfg)?;
    assert_eq!(risk::next_start(&s.c, &s.e.cfg)?, console_limits);
    assert_eq!(start(&mut s)?, None);
    assert_eq!(Risk::load(&s.c, &s.e.cfg)?.max_order, a("8"));
    // A changed configuration puts all of it in force and says what changed.
    s.e.cfg.loss = a("30");
    assert_eq!(risk::next_start(&s.c, &s.e.cfg)?, Risk::of(&s.e.cfg));
    let text = start(&mut s)?.unwrap();
    for part in [
        "每单金额：8 U → 5 U",
        "单笔上限：8 → 5 U",
        "每期累计买入：16 → 10 U",
        "亏损上限：20 → 30 U",
    ] {
        assert!(text.contains(part), "{text}");
    }
    assert_eq!(Risk::load(&s.c, &s.e.cfg)?, Risk::of(&s.e.cfg));
    assert_eq!(changes_alerted(&s)?.len(), 2);
    let audited: i64 =
        s.c.query_row("SELECT count(*) FROM audit WHERE kind='risk'", [], |r| {
            r.get(0)
        })?;
    assert_eq!(audited, 2);
    Ok(())
}
#[test]
fn a_ratio_set_on_the_console_sizes_entries_from_the_leaders_buy() -> Result<()> {
    let mut s = Sim::new()?;
    start(&mut s)?;
    let lines = console(&mut s, |r| r.ratio = a("0.01"))?;
    assert_eq!(lines, ["每单金额：5 U → 目标买入额 × 1%"]);
    // 1% of the leader's 500 U is 5 U; of 300 U more it would be 8, capped at 5.
    let mut f = s.f(1, 0, U, Buy, "800");
    f.cash = a("400");
    assert_eq!(s.apply(f)?, "未首次跨线");
    s.advance(100);
    let mut f = s.f(2, 0, U, Buy, "400");
    f.cash = a("200");
    assert_eq!(s.apply(f)?, "BUY");
    let hash: String =
        s.c.query_row("SELECT hash FROM intents", [], |r| r.get(0))?;
    // 1% of the 600 U that crossed the trigger, under the 5 U cap.
    assert_eq!(Intent::by_hash(&s.c, &hash)?.unwrap().requested, a("5"));
    Ok(())
}
#[test]
fn the_console_refuses_limits_that_never_open_and_stale_or_empty_changes() -> Result<()> {
    let mut s = Sim::new()?;
    start(&mut s)?;
    let base = Risk::load(&s.c, &s.e.cfg)?;
    assert!(base.problems().is_empty(), "{:?}", base.problems());
    type Edit = fn(&mut Risk);
    let cases: [(Edit, &str); 14] = [
        (|r| r.max_order = ZERO, "都要大于 0"),
        (|r| r.max_markets = 0, "同时持仓市场至少 1 个"),
        (|r| r.capital = a("1000000.5"), "金额最多 1000000 U"),
        (|r| r.max_markets = 101, "最多 100 个"),
        (|r| r.ratio = a("1.5"), "比例最多 1"),
        (|r| r.fixed = ZERO, "每单金额要大于 0"),
        (
            |r| r.fixed = a("6"),
            "每单金额 6 U 超过单笔上限 5 U，实际只会下 5 U",
        ),
        (
            |r| r.max_market = a("4"),
            "每单金额 5 U 超过每期累计买入 4 U",
        ),
        (|r| r.loss = a("4.5"), "每单金额 5 U 超过亏损上限 4.5 U"),
        (
            |r| r.total_loss = a("4.5"),
            "每单金额 5 U 超过累计亏损上限 4.5 U",
        ),
        (|r| r.total_loss = a("1000001"), "金额最多 1000000 U"),
        (|r| r.capital = a("3"), "每单金额 5 U 超过策略本金 3 U"),
        (
            |r| {
                r.ratio = a("0.01");
                r.max_market = a("4");
            },
            "单笔上限 5 U 超过每期累计买入 4 U",
        ),
        (
            |r| {
                r.ratio = a("0.01");
                r.max_order = a("25");
                r.max_market = a("25");
            },
            "单笔上限 25 U 超过亏损上限 20 U",
        ),
    ];
    for (edit, text) in cases {
        let mut r = base.clone();
        edit(&mut r);
        assert!(
            r.problems().iter().any(|p| p.contains(text)),
            "{text}: {:?}",
            r.problems()
        );
        let err = console(&mut s, edit).unwrap_err();
        assert!(refusal(err).contains(text));
    }
    // A share of the leader's buy needs no fixed amount.
    let mut r = base.clone();
    (r.ratio, r.fixed) = (a("0.01"), ZERO);
    assert!(r.problems().is_empty(), "{:?}", r.problems());
    // Unchanged.
    assert_eq!(refusal(console(&mut s, |_| ()).unwrap_err()), "没有改动");
    // A page that still shows older limits cannot overwrite a newer change.
    console(&mut s, |r| r.loss = a("25"))?;
    let (cfg, t) = (s.e.cfg.clone(), s.t);
    let mut stale = base.clone();
    stale.loss = a("30");
    let err = db::write(&mut s.c, |c| risk::change(c, &cfg, &base, &stale, t)).unwrap_err();
    assert!(refusal(err).contains("已过期"));
    assert_eq!(Risk::load(&s.c, &s.e.cfg)?.loss, a("25"));
    assert_eq!(changes_alerted(&s)?.len(), 1);
    Ok(())
}
const DAY: i64 = 86_400_000;
/// On to another market, which starts `later` after the last one ended.
fn next_round(s: &mut Sim, later: i64) {
    s.m.id.push('+');
    s.m.start = s.m.end + later;
    s.m.end = s.m.start + 300_000;
    s.m.valid_until = s.m.end;
    s.t = s.m.start + 10_000;
    s.b.time = s.t;
}
/// Follows a buy of the leader's into 涨, 5 U at 0.5, and settles it.
fn round(s: &mut Sim, i: u64, winner: Direction) -> Result<()> {
    s.b.asks = vec![(a("0.5"), a("200"))];
    assert_eq!(s.apply(s.f(i, 0, U, Buy, "1000"))?, "BUY");
    orders::settle(&s.c, &s.e.cfg, &s.m, winner, s.m.end)
}
/// The book a decision saw is kept for a week after it was last written, and for as long
/// as its market has a position. It used to stay for good: the clean-up looked for a time
/// under a name it is not stored by.
#[test]
fn the_book_a_decision_saw_is_removed_a_week_after_its_market_is_over() -> Result<()> {
    let mut s = Sim::new()?;
    s.b.asks = vec![(a("0.5"), a("200"))];
    assert_eq!(s.apply(s.f(1, 0, U, Buy, "1000"))?, "BUY");
    let key = format!("book_ev:{}", s.m.id);
    let kept = |s: &Sim| db::get::<serde_json::Value>(&s.c, &key).map(|v| v.is_some());
    assert!(kept(&s)?);
    let week = db::PRUNE_RETENTION_MS;
    // Not while it is new.
    db::prune(&mut s.c, s.t + week - 1_000)?;
    assert!(kept(&s)?);
    // Nor later, while the position is still there.
    assert!(s.p()?.positions.values().any(|p| p.qty > ZERO));
    db::prune(&mut s.c, s.t + week + 1_000)?;
    assert!(kept(&s)?, "the book of an open position was removed");
    orders::settle(&s.c, &s.e.cfg, &s.m, D, s.m.end)?;
    assert!(s.p()?.positions.values().all(|p| p.qty == ZERO));
    db::prune(&mut s.c, s.t + week + 1_000)?;
    assert!(!kept(&s)?, "the book of a market that is over was kept");
    Ok(())
}
/// The books that decisions saw are each written once, and the sixteen newest of a market are
/// listed by their times. All of them used to be written again with every decision. Those
/// that an older version kept in the list itself go to the others.
#[test]
fn a_book_that_a_decision_saw_is_written_once() -> Result<()> {
    let mut s = Sim::new()?;
    db::control(&s.c, db::Control::Pause)?;
    let key = format!("book_ev:{}", s.m.id);
    let first = s.t;
    let old = serde_json::json!({
        "pinned_times": [first - 9], "updated_ms": first - 9,
        "pinned_rows": [{"time": first - 9, "observed": first - 8, "snapshot": "older"}],
    });
    db::put(&s.c, &key, &old)?;
    let listed =
        |s: &Sim| -> Result<serde_json::Value> { Ok(db::get(&s.c, &key)?.expect("a list")) };
    let mut times = vec![first - 9];
    for n in 0..20 {
        // Each buy crosses anew, on a book of its own. The third sees that of the second.
        s.c.execute("DELETE FROM kv WHERE key LIKE 'win:%'", [])?;
        if n != 2 {
            s.advance(4_000);
        }
        assert_eq!(s.apply(s.f(1 + n, 0, U, Buy, "1000"))?, "已暂停开仓");
        if n != 2 {
            times.push(s.b.time);
        }
        let list = listed(&s)?;
        assert!(list.get("pinned_rows").is_none(), "{list}");
        let newest = &times[times.len().saturating_sub(16)..];
        assert_eq!(list["pinned_times"], serde_json::json!(newest));
        assert_eq!(list["updated_ms"], *times.last().unwrap());
    }
    let mut q =
        s.c.prepare("SELECT time_ms,snapshot FROM books ORDER BY time_ms")?;
    let kept: Vec<(i64, String)> = q
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
        .collect::<rusqlite::Result<_>>()?;
    assert_eq!(kept.iter().map(|x| x.0).collect::<Vec<_>>(), times);
    assert_eq!(kept[0].1, "older");
    let seen: Book = serde_json::from_str(&kept[20 - 1].1)?;
    assert_eq!((seen.time, &seen.asks), (s.b.time, &s.b.asks));
    Ok(())
}
/// The total loss limit's count, `None` while the limit is off.
fn counted(s: &Sim) -> Result<Option<risk::TotalLoss>> {
    risk::TotalLoss::load(&s.c, &Risk::load(&s.c, &s.e.cfg)?)
}
fn lost(s: &Sim) -> Result<Amount> {
    Ok(counted(s)?.expect("the limit is set").lost())
}
/// The alerts of automatic pauses, oldest first.
fn pauses(s: &Sim) -> Result<Vec<String>> {
    let mut q =
        s.c.prepare("SELECT body FROM alerts WHERE kind='暂停新开仓' ORDER BY rowid")?;
    let rows = q
        .query_map([], |r| r.get(0))?
        .collect::<rusqlite::Result<Vec<String>>>()?;
    Ok(rows)
}
#[test]
fn the_total_loss_limit_goes_on_over_days_and_restarts_and_wins_offset_losses() -> Result<()> {
    let mut s = Sim::new()?;
    start(&mut s)?;
    // Off until someone sets it, and what was lost before does not count.
    round(&mut s, 1, D)?;
    assert_eq!(counted(&s)?, None);
    let lines = console(&mut s, |r| r.total_loss = a("30"))?;
    assert_eq!(lines, ["累计亏损上限：关闭 → 30 U（从现在起累计）"]);
    let set = counted(&s)?.unwrap();
    assert_eq!((set.net_wei, set.since, set.stopped), (0, s.t, false));
    let cash = s.p()?.cash;
    // A loss a day: the daily one starts again, this one goes on.
    for i in 2..4 {
        next_round(&mut s, DAY);
        assert_eq!(s.p()?.loss, ZERO);
        round(&mut s, i, D)?;
        assert_eq!(s.p()?.loss, a("5"));
    }
    assert_eq!(lost(&s)?, a("10"));
    // A win, and a round left early with a small loss, count as what the cash gained.
    next_round(&mut s, 0);
    round(&mut s, 4, U)?;
    assert_eq!(counted(&s)?.unwrap().net_wei, gained(&s, cash)?);
    assert!(lost(&s)? < a("10"));
    next_round(&mut s, 0);
    assert_eq!(s.apply(s.f(5, 0, U, Buy, "1000"))?, "BUY");
    // Money in an open position is not lost yet.
    assert!(gained(&s, cash)? < counted(&s)?.unwrap().net_wei);
    s.advance(1000);
    assert_eq!(s.apply(s.f(6, 0, U, Sell, "400"))?, "SELL");
    s.advance(1000);
    assert_eq!(s.apply(s.f(7, 0, U, Sell, "600"))?, "SELL");
    assert_eq!(counted(&s)?.unwrap().net_wei, gained(&s, cash)?);
    // A restart keeps it, also when the configuration puts its own limits in force.
    let before = counted(&s)?;
    assert_eq!(start(&mut s)?, None);
    s.e.cfg.loss = a("25");
    let text = start(&mut s)?.unwrap();
    assert!(text.contains("亏损上限：20 → 25 U"), "{text}");
    assert!(!text.contains("累计亏损上限"), "{text}");
    assert_eq!(Risk::load(&s.c, &s.e.cfg)?.total_loss, a("30"));
    assert_eq!(counted(&s)?, before);
    assert!(!db::flag(&s.c, "pause")?);
    // Ahead since it was set: nothing is lost, and the lead is kept for later losses.
    for i in 8..11 {
        next_round(&mut s, 0);
        round(&mut s, i, U)?;
    }
    let t = counted(&s)?.unwrap();
    assert!(t.net_wei > 0 && t.lost() == ZERO);
    assert_eq!(t.net_wei, gained(&s, cash)?);
    Ok(())
}
#[test]
fn a_used_up_total_loss_limit_pauses_opening_once_and_resume_counts_from_zero() -> Result<()> {
    let mut s = Sim::new()?;
    s.e.cfg.max_markets = 2;
    start(&mut s)?;
    console(&mut s, |r| r.total_loss = a("10.9"))?;
    round(&mut s, 1, D)?;
    // The second loss leaves 0.9 U, less than any order. Another market is still open.
    next_round(&mut s, 0);
    let first = s.m.clone();
    assert_eq!(s.apply(s.f(2, 0, U, Buy, "1000"))?, "BUY");
    assert!(!db::flag(&s.c, "pause")?);
    orders::settle(&s.c, &s.e.cfg, &first, D, first.end)?;
    assert!(db::flag(&s.c, "pause")?);
    assert!(counted(&s)?.unwrap().stopped);
    let told = pauses(&s)?;
    assert_eq!(told.len(), 1, "{told:?}");
    for part in [
        "累计亏损 10 U，上限 10.9 U\n",
        "已有持仓照常跟卖",
        "从 0 重新累计",
    ] {
        assert!(told[0].contains(part), "{part}: {}", told[0]);
    }
    // The full check names it once, with the way on.
    let check = check::text(&s.c, &s.e.cfg, &s.w, units::now())?;
    assert!(
        check.contains("\n⚠️ 已暂停开仓：累计亏损 10 U，上限 10.9 U，")
            && check.contains("执行 predict-cluster resume 解除")
            && !check.contains("⚠️ 累计亏损额度"),
        "{check}"
    );
    next_round(&mut s, 0);
    assert_eq!(s.apply(s.f(3, 0, U, Buy, "1000"))?, "已暂停开仓");
    // Another change of the limits does not repeat it.
    console(&mut s, |r| r.max_order = a("6"))?;
    assert_eq!(pauses(&s)?.len(), 1);
    // Resuming means to go on: with nothing left it would pause again at once.
    db::control(&s.c, db::Control::Resume)?;
    let t = counted(&s)?.unwrap();
    assert_eq!((t.net_wei, t.stopped), (0, false));
    let audited: String =
        s.c.query_row("SELECT data FROM audit WHERE kind='total_loss'", [], |r| {
            r.get(0)
        })?;
    assert!(audited.contains("-10000000000000000000"), "{audited}");
    next_round(&mut s, 0);
    round(&mut s, 4, D)?;
    assert_eq!(lost(&s)?, a("5"));
    // A pause for another reason leaves the count alone.
    db::control(&s.c, db::Control::Pause)?;
    db::control(&s.c, db::Control::Resume)?;
    assert_eq!(lost(&s)?, a("5"));
    // Used up again after that resume: told again.
    next_round(&mut s, 0);
    round(&mut s, 5, D)?;
    assert!(db::flag(&s.c, "pause")?);
    assert_eq!(pauses(&s)?.len(), 2);
    Ok(())
}
#[test]
fn an_order_above_the_rest_of_the_total_loss_limit_pauses_only_when_nothing_is_open() -> Result<()>
{
    let mut s = Sim::new()?;
    s.e.cfg.max_markets = 2;
    start(&mut s)?;
    console(&mut s, |r| r.total_loss = a("12"))?;
    round(&mut s, 1, D)?;
    // 5 U lost, 5 U in this market: another 5 U would not fit.
    next_round(&mut s, 0);
    let open = s.m.clone();
    assert_eq!(s.apply(s.f(2, 0, U, Buy, "1000"))?, "BUY");
    next_round(&mut s, 0);
    let refused = s.f(3, 1, U, Buy, "1000");
    assert_eq!(s.apply(refused.clone())?, orders::TOTAL_LOSS_SPENT);
    let note: String = s.c.query_row(
        "SELECT detail FROM decision_notes WHERE id=?",
        [&refused.id],
        |r| r.get(0),
    )?;
    assert!(
        note.contains("累计已亏 5 U + 持仓/预占 5 U + 本单 5 U 超过上限 12 U"),
        "{note}"
    );
    let diag = db::get::<serde_json::Value>(&s.c, &format!("diag:{}", refused.id))?;
    assert_eq!(diag.unwrap()["cause_code"], "TOTAL_LOSS_CAP");
    // It is told, and the review counts it under the limits.
    let told: i64 = s.c.query_row(
        "SELECT count(*) FROM alerts WHERE body LIKE '%未买上：累计亏损上限剩下的不够开这一单（从 %'",
        [],
        |r| r.get(0),
    )?;
    assert_eq!(told, 1);
    let missed = review::missed_page(&s.c, &s.e.cfg, &s.w, "", s.t)?;
    assert!(missed.contains("风控拦截 1 笔"), "{missed}");
    // The open market may still win and make room, so this is no reason to stop.
    assert!(!db::flag(&s.c, "pause")?);
    orders::settle(&s.c, &s.e.cfg, &open, U, open.end)?;
    next_round(&mut s, 0);
    round(&mut s, 4, D)?;
    next_round(&mut s, 0);
    round(&mut s, 5, D)?;
    // About 10 U lost and nothing open: only a person can make room for the next order. A
    // rest of half a cent's shares is nothing.
    assert!(!db::flag(&s.c, "pause")? && lost(&s)? > a("10"));
    let mut p = s.p()?;
    p.positions.get_mut(&s.m.id).unwrap().qty = a("0.005");
    p.save(&s.c)?;
    next_round(&mut s, 0);
    assert_eq!(
        s.apply(s.f(6, 0, U, Buy, "1000"))?,
        orders::TOTAL_LOSS_SPENT
    );
    assert!(db::flag(&s.c, "pause")?);
    let told = pauses(&s)?;
    assert_eq!(told.len(), 1);
    assert!(
        told[0].contains("上限 12 U，剩下的不够开这一单（5 U）\n"),
        "{}",
        told[0]
    );
    // With more room in the console it goes on with the same count.
    let before = counted(&s)?.unwrap();
    let lines = console(&mut s, |r| r.total_loss = a("40"))?;
    assert_eq!(lines, ["累计亏损上限：12 U → 40 U"]);
    assert!(db::flag(&s.c, "pause")?, "only a person resumes");
    db::control(&s.c, db::Control::Resume)?;
    let after = counted(&s)?.unwrap();
    assert_eq!((after.net_wei, after.since), (before.net_wei, before.since));
    next_round(&mut s, 0);
    round(&mut s, 7, D)?;
    assert!(lost(&s)? > a("15"));
    // Lowered below what is lost: stops as soon as it is saved.
    console(&mut s, |r| r.total_loss = a("15"))?;
    assert!(db::flag(&s.c, "pause")? && counted(&s)?.unwrap().stopped);
    // Turned off it forgets. Older versions can read the limits again.
    let lines = console(&mut s, |r| r.total_loss = ZERO)?;
    assert_eq!(lines, ["累计亏损上限：15 U → 关闭"]);
    assert_eq!(counted(&s)?, None);
    assert_eq!(db::get::<serde_json::Value>(&s.c, "total_loss")?, None);
    let stored = serde_json::to_string(&Risk::load(&s.c, &s.e.cfg)?)?;
    assert!(!stored.contains("totalLoss"), "{stored}");
    Ok(())
}
#[test]
fn follow_sells_go_on_after_the_total_loss_limit_paused_opening() -> Result<()> {
    let mut s = Sim::new()?;
    s.e.cfg.max_markets = 2;
    start(&mut s)?;
    console(&mut s, |r| r.total_loss = a("10.5"))?;
    round(&mut s, 1, D)?;
    next_round(&mut s, 0);
    let losing = s.m.clone();
    assert_eq!(s.apply(s.f(2, 0, U, Buy, "1000"))?, "BUY");
    next_round(&mut s, 0);
    // The rest only allows a smaller order beside the open one.
    console(&mut s, |r| r.fixed = a("0.4"))?;
    s.m.min_value = a("0.1");
    assert_eq!(s.apply(s.f(3, 1, U, Buy, "1000"))?, "BUY");
    orders::settle(&s.c, &s.e.cfg, &losing, D, losing.end)?;
    assert!(db::flag(&s.c, "pause")?);
    s.advance(1000);
    assert_eq!(s.apply(s.f(4, 1, U, Sell, "1000"))?, "SELL");
    assert_eq!(s.p()?.positions[&s.m.id].qty, ZERO);
    // The small loss of that exit is counted too.
    assert!(lost(&s)? > a("10"));
    assert_eq!(pauses(&s)?.len(), 1);
    Ok(())
}
#[test]
fn money_in_an_unanswered_buy_counts_against_the_total_loss_limit() -> Result<()> {
    let mut s = Sim::new()?;
    s.e.cfg.max_markets = 2;
    start(&mut s)?;
    console(&mut s, |r| r.total_loss = a("14"))?;
    round(&mut s, 1, D)?;
    // 5 U lost, and 5 U sent in an order that has no answer yet.
    next_round(&mut s, 0);
    let f = s.f(2, 0, U, Buy, "1000");
    let quote = orders::quote(&s.m, &s.b, U, Buy, a("5"), a("0.51"))?;
    let sent = Intent::plan(&f, 1, a("5"), a("0.51"), a("0.5"), quote);
    assert!(db::write(&mut s.c, |c| sent.reserve(c))?);
    let risk = Risk::load(&s.c, &s.e.cfg)?;
    let refusal = |cost: &str| -> Result<Option<(&'static str, String)>> {
        s.p()?.check_open_in(&s.c, &risk, "another", a(cost))
    };
    assert_eq!(refusal("4")?, None);
    let (reason, detail) = refusal("4.01")?.unwrap();
    assert_eq!(reason, orders::TOTAL_LOSS_SPENT);
    assert!(detail.contains("持仓/预占 5 U"), "{detail}");
    Ok(())
}
#[test]
fn an_order_may_use_up_the_total_loss_limit_exactly_but_not_with_a_fee_on_top() -> Result<()> {
    for fee_on_top in [false, true] {
        let mut s = Sim::new()?;
        start(&mut s)?;
        console(&mut s, |r| r.total_loss = a("10"))?;
        round(&mut s, 1, D)?;
        next_round(&mut s, 0);
        if fee_on_top {
            s.m.protocol = Protocol::Predict;
            (s.m.fee_rate_bps, s.m.fee_exponent) = (200, 1);
        }
        let said = s.apply(s.f(2, 0, U, Buy, "1000"))?;
        if fee_on_top {
            assert_eq!(said, orders::TOTAL_LOSS_SPENT);
            assert!(db::flag(&s.c, "pause")?);
            assert!(pauses(&s)?[0].contains("剩下的不够开这一单（5.0"));
        } else {
            assert_eq!(said, "BUY");
            assert!(!db::flag(&s.c, "pause")?);
        }
    }
    Ok(())
}
#[test]
fn a_losing_exit_that_uses_up_the_total_loss_limit_pauses_opening_at_once() -> Result<()> {
    let mut s = Sim::new()?;
    start(&mut s)?;
    console(&mut s, |r| r.total_loss = a("5"))?;
    assert_eq!(s.apply(s.f(1, 0, U, Buy, "1000"))?, "BUY");
    s.advance(1000);
    s.b.bids = vec![(a("0.05"), a("1000"))];
    let mut exit = s.f(2, 0, U, Sell, "1000");
    exit.cash = a("50");
    assert_eq!(s.apply(exit)?, "SELL");
    assert!(lost(&s)? > a("4") && lost(&s)? < a("5"));
    assert!(db::flag(&s.c, "pause")?);
    assert_eq!(pauses(&s)?.len(), 1);
    Ok(())
}
#[test]
fn a_pause_by_the_total_loss_limit_ends_the_catch_up_of_missed_buys() -> Result<()> {
    // Two leaders buy while an order is unanswered. The rest of the limit takes the order
    // after the second one, not the one after the first.
    for first_too_large in [false, true] {
        let mut s = Sim::new()?;
        s.e.cfg.max_order = a("20");
        s.e.cfg.max_market = a("40");
        s.e.cfg.loss = a("90");
        start(&mut s)?;
        console(&mut s, |r| {
            r.total_loss = a("30");
            r.sizing_mode = risk::SizingMode::TargetNetPosition;
            r.ratio = a("0.01");
            r.instant_follow = true;
            r.net_continuous_add = true;
        })?;
        db::put(
            &s.c,
            "total_loss",
            &json!({"since": s.t, "net_wei": -20 * 10_i128.pow(18)}),
        )?;
        s.b.asks = vec![(a("0.51"), a("9000"))];
        let f = s.f(1, 5, U, Buy, "1000");
        let quote = orders::quote(&s.m, &s.b, U, Buy, a("5"), a("0.51"))?;
        let sent = Intent::plan(&f, 1, a("5"), a("0.51"), a("0.5"), quote);
        let hash = sent.hash.clone();
        assert!(db::write(&mut s.c, |c| sent.reserve(c))?);
        for (i, person, shares) in [(2, 1, "300"), (3, 0, "3000")] {
            if person == 0 && !first_too_large {
                continue;
            }
            s.advance(100);
            let wallet = s.w.accounts[person].address.clone();
            Engine::verify_target(&s.c, &s.m.id, &wallet, 1, [ZERO, ZERO], s.t)?;
            assert_eq!(s.apply(s.f(i, person, U, Buy, shares))?, "冻结");
        }
        s.advance(1000);
        let t = s.t;
        orders::reconcile(
            &s.c,
            &s.e.cfg,
            &hash,
            Status::Cancelled,
            Receipt::default(),
            t,
        )?;
        let bought = db::write(&mut s.c, |c| {
            s.e.drain_in_flight_buy_gaps(c, &s.m, Some(&s.b), t)
        })?;
        assert_eq!(bought.is_none(), first_too_large);
        assert_eq!(db::flag(&s.c, "pause")?, first_too_large);
        assert_eq!(s.count()?, if first_too_large { 1 } else { 2 });
    }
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
            if previous >= trigger {
                assert_eq!(reason, "本波已触发过", "log {index}");
                continue;
            }
            if total < trigger {
                assert_eq!(reason, "未首次跨线", "log {index}");
                continue;
            }
            crossings += 1;
            assert_ne!(reason, "未首次跨线", "log {index}");
            assert_ne!(reason, "本波已触发过", "log {index}");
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
/// The alerts of one kind, oldest first.
fn alerts_of(s: &Sim, kind: &str) -> Result<Vec<String>> {
    let mut q =
        s.c.prepare("SELECT body FROM alerts WHERE kind=?1 ORDER BY rowid")?;
    let rows = q
        .query_map([kind], |r| r.get(0))?
        .collect::<rusqlite::Result<Vec<String>>>()?;
    Ok(rows)
}
/// Pauses opening the way the strategy does, at the simulated time.
fn pause_at(s: &Sim, id: &str, why: &str) -> Result<()> {
    db::put(&s.c, "pause", &true)?;
    let epoch = db::resumed(&s.c)?.epoch;
    db::emit(&s.c, &format!("risk:{id}@{epoch}"), "暂停新开仓", s.t, why)?;
    Ok(())
}
#[test]
fn buys_that_go_by_a_pause_are_told_together_every_four_hours_not_one_by_one() -> Result<()> {
    let mut s = Sim::new()?;
    assert!(s.e.cfg.telegram_notify_trades && s.e.cfg.telegram_notify_first_fill);
    // The ledger records a resume by the real clock, so the rounds are placed around it:
    // the first pause two days back, the second after the resume.
    s.m.end = units::now() - 2 * DAY;
    next_round(&mut s, 0);
    pause_at(&s, "exit", "退出没有全部成交")?;
    // The first buy that the pause holds back is told at once, with the way out.
    assert_eq!(s.apply(s.f(2, 0, U, Buy, "1000"))?, "已暂停开仓");
    let told = alerts_of(&s, check::STILL_PAUSED)?;
    assert_eq!(told.len(), 1, "{told:?}");
    for part in [
        "【模拟 · 开仓仍在暂停】",
        "\n开仓从 ",
        " 起暂停。\n原因：退出没有全部成交\n刚才这笔买入没跟：",
        &format!(" 买涨，市场 {}。\n已有持仓仍会跟随减仓。\n", s.m.id),
        "核对持仓后在服务器上执行 predict-cluster resume 解除。\n",
        "解除之前，再有买入没跟时每 4 小时提醒一次。",
    ] {
        assert!(told[0].contains(part), "{part}: {}", told[0]);
    }
    // The wallet's first fill is told as it was, in the same words.
    let seen = alerts_of(&s, "首笔观察")?;
    assert_eq!(seen.len(), 1, "{seen:?}");
    assert!(
        seen[0].contains("\n未买上：已暂停开仓，只跟减仓\n"),
        "{}",
        seen[0]
    );
    // The next markets are not followed either, and none of them is a message.
    for i in 3..=5 {
        next_round(&mut s, 0);
        assert_eq!(s.apply(s.f(i, 0, U, Buy, "1000"))?, "已暂停开仓");
    }
    assert_eq!(alerts_of(&s, check::STILL_PAUSED)?.len(), 1);
    assert!(alerts_of(&s, "未买上")?.is_empty());
    // Four hours after the first reminder, a buy that would not have been followed anyway
    // is no reason to say anything. The next one that the pause holds back is, with the count.
    next_round(&mut s, check::REMIND_EVERY_MS);
    assert_eq!(s.apply(s.f(1, 0, U, Buy, "10"))?, "未首次跨线");
    assert_eq!(alerts_of(&s, check::STILL_PAUSED)?.len(), 1);
    assert_eq!(s.apply(s.f(6, 0, U, Buy, "1000"))?, "已暂停开仓");
    let told = alerts_of(&s, check::STILL_PAUSED)?;
    assert_eq!(told.len(), 2, "{told:?}");
    assert!(
        told[1].contains("，已经 4 小时 20 分钟。\n")
            && told[1].contains("\n这段时间有 5 笔买入没跟（5 场），最近一笔："),
        "{}",
        told[1]
    );
    // It does not hang on trades being told.
    s.e.cfg.telegram_notify_trades = false;
    next_round(&mut s, check::REMIND_EVERY_MS);
    assert_eq!(s.apply(s.f(7, 0, U, Buy, "1000"))?, "已暂停开仓");
    assert_eq!(alerts_of(&s, check::STILL_PAUSED)?.len(), 3);
    s.e.cfg.telegram_notify_trades = true;
    // Nor is such a buy told as a skip, where every skip is asked for.
    s.e.cfg.telegram_notify_skips = true;
    next_round(&mut s, 0);
    assert_eq!(s.apply(s.f(9, 0, U, Buy, "10"))?, "未首次跨线");
    assert_eq!(s.apply(s.f(10, 0, U, Buy, "1000"))?, "已暂停开仓");
    assert!(alerts_of(&s, "跳过")?.is_empty());
    s.e.cfg.telegram_notify_skips = false;
    // The full check counts the same buys.
    let check = check::text(&s.c, &s.e.cfg, &s.w, s.t)?;
    assert!(
        check.contains("这段时间有 7 笔买入没跟。核对后在服务器上执行 predict-cluster resume 解除"),
        "{check}"
    );
    // After a resume the next pause is told with its first buy, and counts from there.
    db::control(&s.c, db::Control::Resume)?;
    s.m.end = units::now();
    next_round(&mut s, 0);
    pause_at(&s, "exit", "退出没有全部成交")?;
    assert_eq!(s.apply(s.f(8, 0, U, Buy, "1000"))?, "已暂停开仓");
    let told = alerts_of(&s, check::STILL_PAUSED)?;
    assert_eq!(told.len(), 4, "{told:?}");
    assert!(
        told[3].contains(" 起暂停。\n原因：") && told[3].contains("\n刚才这笔买入没跟："),
        "{}",
        told[3]
    );
    assert!(alerts_of(&s, "未买上")?.is_empty());
    Ok(())
}
/// A buy that some other hold turns away is still told market by market, as it was.
#[test]
fn a_buy_missed_for_another_reason_is_still_told_for_its_market() -> Result<()> {
    let mut s = Sim::new()?;
    s.c.execute(
        "INSERT INTO intents VALUES('other','0xother','other','PENDING','test','{}')",
        [],
    )?;
    assert_eq!(s.apply(s.f(1, 0, U, Buy, "1000"))?, "有未完成订单");
    next_round(&mut s, 0);
    assert_eq!(s.apply(s.f(2, 0, U, Buy, "1000"))?, "有未完成订单");
    assert_eq!(alerts_of(&s, "未买上")?.len(), 1);
    assert_eq!(alerts_of(&s, "首笔观察")?.len(), 1);
    assert!(alerts_of(&s, check::STILL_PAUSED)?.is_empty());
    Ok(())
}
/// So is one that the wallet's own limit on what its positions cost turns away, in plain
/// words and with the book that the decision saw.
#[test]
fn a_buy_over_the_wallets_own_position_limit_is_told_as_missed() -> Result<()> {
    let mut s = Sim::new()?;
    let who = s.w.accounts[0].address.clone();
    let rule = risk::WalletRule {
        max_open_cost: Some(a("1")),
        ..Default::default()
    };
    risk::set_wallet_rule(&s.c, &who, Some(rule), s.t)?;
    assert_eq!(
        s.apply(s.f(1, 0, U, Buy, "1000"))?,
        orders::WALLET_OPEN_FULL
    );
    // The first fill of a wallet is told as such, in the same words.
    assert!(alerts_of(&s, "未买上")?.is_empty());
    next_round(&mut s, 0);
    assert_eq!(
        s.apply(s.f(2, 0, U, Buy, "1000"))?,
        orders::WALLET_OPEN_FULL
    );
    let told = alerts_of(&s, "未买上")?;
    assert_eq!(told.len(), 1, "{told:?}");
    let words = "\n未买上：该钱包的持仓成本已达单钱包独立上限（";
    assert!(told[0].contains(words), "{}", told[0]);
    assert!(alerts_of(&s, "首笔观察")?[0].contains(words));
    let kept = db::get::<serde_json::Value>(&s.c, &format!("book_ev:{}", s.m.id))?;
    assert!(kept.is_some());
    Ok(())
}
#[test]
fn each_hold_on_a_crossing_entry_has_its_own_reason() -> Result<()> {
    // Opening is paused.
    let mut s = Sim::new()?;
    db::control(&s.c, db::Control::Pause)?;
    assert_eq!(s.apply(s.f(1, 0, U, Buy, "1000"))?, "已暂停开仓");
    // An order in another market still waits for its result.
    let mut s = Sim::new()?;
    s.c.execute(
        "INSERT INTO intents VALUES('other','0xother','other','PENDING','test','{}')",
        [],
    )?;
    assert_eq!(s.apply(s.f(1, 0, U, Buy, "1000"))?, "有未完成订单");
    // The signal is older than the expiry.
    let mut s = Sim::new()?;
    let mut f = s.f(1, 0, U, Buy, "1000");
    f.time -= s.e.cfg.expiry + 1;
    assert_eq!(s.apply(f)?, "买入信号过期");
    // The market ends within the cutoff.
    let mut s = Sim::new()?;
    let cutoff = s.e.cfg.cutoff;
    s.advance(s.m.end - cutoff + 1 - s.t);
    assert_eq!(s.apply(s.f(1, 0, U, Buy, "1000"))?, "临近收盘");
    // With exactly the cutoff left it still opens.
    let mut s = Sim::new()?;
    s.advance(s.m.end - cutoff - s.t);
    assert_eq!(s.apply(s.f(1, 0, U, Buy, "1000"))?, "BUY");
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
    assert_eq!(s.apply(f)?, "买入信号过期");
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
/// What the strategy's cash gained since `start`, in wei, negative for a loss.
fn gained(s: &Sim, start: Amount) -> Result<i128> {
    Ok(i128::try_from(s.p()?.cash.0)? - i128::try_from(start.0)?)
}
/// The alert sent when the market settled.
fn settled_alert(s: &Sim) -> Result<Option<(String, String)>> {
    use rusqlite::OptionalExtension;
    Ok(s.c
        .query_row(
            "SELECT kind,body FROM alerts WHERE id=?",
            [format!("winner:{}", s.m.id)],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?)
}
#[test]
fn a_rounds_review_is_what_its_cash_gained() -> Result<()> {
    // Entered, a quarter sold with the leader, the rest settled. Once a winner, once not.
    for (winner, result) in [(U, "赢"), (D, "输")] {
        let mut s = Sim::new()?;
        let start = s.p()?.cash;
        assert_eq!(s.apply(s.f(1, 0, U, Buy, "1000"))?, "BUY");
        let x = review::rounds(&s.c, None)?.remove(0);
        assert_eq!((x.buys, x.sells, x.payout, x.pnl()), (1, 0, None, None));
        assert_eq!(
            (x.leader.as_str(), x.dir, x.open),
            (s.w.accounts[0].address.as_str(), U, false)
        );
        assert_eq!(x.price, Some(x.cost.ratio(ONE, x.bought)?));
        assert_eq!(x.leader_price, a("0.5"));
        assert_eq!(x.cost, start.minus(s.p()?.cash)?);
        s.advance(1000);
        assert_eq!(s.apply(s.f(2, 0, U, Sell, "250"))?, "SELL");
        assert_eq!(review::rounds(&s.c, None)?[0].payout, None);
        orders::settle(&s.c, &s.e.cfg, &s.m, winner, s.m.end)?;
        let x = review::rounds(&s.c, Some(&s.m.id))?.remove(0);
        assert_eq!((x.buys, x.sells, x.winner), (1, 1, Some(winner)));
        assert!(x.proceeds > ZERO && x.sold > ZERO);
        assert_eq!(x.pnl(), Some(gained(&s, start)?));
        assert_eq!(x.payout == Some(ZERO), winner == D);
        let (kind, body) = settled_alert(&s)?.expect("a review at settlement");
        assert_eq!(kind, orders::REVIEW);
        assert!(
            body.contains(&format!(
                "\n本期盈亏 {} U，{result}",
                review::money(gained(&s, start)?)
            )),
            "{body}"
        );
        assert!(
            body.contains("跟随 ") && body.contains("对方均价 0.5"),
            "{body}"
        );
    }
    Ok(())
}
#[test]
fn a_round_left_before_the_end_and_a_reversal_are_reviewed_too() -> Result<()> {
    // Sold out with the leader: the result is known before the market settles.
    let mut s = Sim::new()?;
    let start = s.p()?.cash;
    s.apply(s.f(1, 0, U, Buy, "1000"))?;
    s.advance(1000);
    assert_eq!(s.apply(s.f(2, 0, U, Sell, "1000"))?, "SELL");
    let x = review::rounds(&s.c, None)?.remove(0);
    assert_eq!((x.payout, x.winner), (Some(ZERO), None));
    assert_eq!(x.pnl(), Some(gained(&s, start)?));
    assert!(x.pnl() < Some(0), "bought at the ask, sold at the bid");
    orders::settle(&s.c, &s.e.cfg, &s.m, U, s.m.end)?;
    let (_, body) = settled_alert(&s)?.expect("a round left early is reviewed at the end");
    assert!(
        body.contains("，胜方涨") && body.contains("本期盈亏 -"),
        "{body}"
    );
    // Out and into the other side, which wins.
    let mut s = Sim::new()?;
    let start = s.p()?.cash;
    s.apply(s.f(1, 0, U, Buy, "1000"))?;
    s.apply(s.f(2, 0, U, Sell, "1000"))?;
    assert_eq!(s.apply(s.f(3, 0, D, Buy, "1000"))?, "BUY");
    orders::settle(&s.c, &s.e.cfg, &s.m, D, s.m.end)?;
    let rounds = review::rounds(&s.c, None)?;
    assert_eq!(rounds.len(), 1);
    let x = &rounds[0];
    assert_eq!((x.buys, x.sells, x.dir, x.reversed), (2, 1, U, true));
    assert_eq!(x.pnl(), Some(gained(&s, start)?));
    assert!(x.payout > Some(ZERO));
    // A market the bot did not trade gets no review.
    let s = Sim::new()?;
    orders::settle(&s.c, &s.e.cfg, &s.m, U, s.m.end)?;
    assert!(settled_alert(&s)?.is_none());
    assert!(review::rounds(&s.c, None)?.is_empty());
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

/// A wallet joins the graph while a market runs: on 2026-12-19 an address added in Telegram
/// froze the market a minute later. REST lists the wallet's fills from before as well, while
/// the chain sync fetches its fills only from then on. Those leave no freeze. A fill that only
/// REST shows from later still freezes the market, and so does one the two sources disagree on.
#[test]
fn rest_fills_from_before_a_wallet_was_tracked_do_not_freeze() -> Result<()> {
    let s = Sim::new()?;
    let wallet = format!("0x{:040x}", 0xadd);
    let mut g = Graph::load(&s.c, &s.w)?;
    // The running bot saved its graph before: those accounts count as tracked all along.
    g.save(&s.c)?;
    let old = s.w.accounts[0].address.clone();
    assert_eq!(db::get::<i64>(&s.c, &format!("{TRACKED}{old}"))?, Some(0));
    g.accounts.insert(
        wallet.clone(),
        Account {
            name: String::new(),
            address: wallet.clone(),
            group: "manual".into(),
            paper_signal: false,
        },
    );
    g.save(&s.c)?;
    let since = db::get::<i64>(&s.c, &format!("{TRACKED}{wallet}"))?.unwrap();
    // Saving again keeps the first time.
    g.save(&s.c)?;
    assert_eq!(
        db::get::<i64>(&s.c, &format!("{TRACKED}{wallet}"))?,
        Some(since)
    );
    let targets = std::collections::BTreeSet::from([wallet.clone()]);
    let record = |n: u64, t: i64, shares: &str| -> Result<usize> {
        let row = json!({"id":n,"executedAt":t,"transactionHash":keccak(format!("tx{n}")),
            "taker":{"signer":wallet,"hash":keccak(format!("o{n}")),"quoteType":"Bid","outcome":"Up",
                "amount":a(shares).0.to_string(),"price":"0.5","fee":"0"},"makers":[]});
        matches::record(&s.c, &s.m, &row, &targets, QuantityUnit::Wei, s.t, 1)
    };
    let chain = |n: u64, shares: &str| -> Result<()> {
        let mut f = s.f(n, 0, U, Buy, shares);
        f.wallet = wallet.clone();
        f.tx = keccak(format!("tx{n}"));
        f.hash = keccak(format!("o{n}"));
        matches::chain(&s.c, &f, s.t + 1)
    };
    let lock = format!("lock:{}", s.m.id);
    let count = |sql: &str| -> Result<i64> { Ok(s.c.query_row(sql, [], |r| r.get(0))?) };
    // A minute before the add, and stamped up to 10 s after it: only REST has them.
    assert_eq!(record(1, since - 60_000, "10")?, 1);
    assert_eq!(record(2, since + 9_000, "10")?, 1);
    // Also from before, but the chain side has it too, with the same shares.
    record(3, since - 30_000, "10")?;
    chain(3, "10")?;
    assert_eq!(matches::check_due(&s.c, s.t + 1)?, 0);
    assert!(!db::flag(&s.c, &lock)?);
    assert_eq!(
        count("SELECT count(*) FROM audit WHERE kind='untracked'")?,
        2
    );
    assert_eq!(
        count("SELECT count(*) FROM kv WHERE key LIKE 'untracked:%'")?,
        0
    );
    // From before, but the chain side has other shares: they disagree.
    record(4, since - 30_000, "10")?;
    chain(4, "9")?;
    assert_eq!(matches::check_due(&s.c, s.t + 1)?, 1);
    assert!(db::flag(&s.c, &lock)?);
    // Stamped 11 s after the add: the chain side should have it.
    record(5, since + 11_000, "10")?;
    assert_eq!(matches::check_due(&s.c, s.t + 1)?, 1);
    // A fill without a time is compared as before.
    let mut row = json!({"id":6,"transactionHash":keccak("tx6"),
        "taker":{"signer":wallet,"hash":keccak("o6"),"quoteType":"Bid","outcome":"Up",
            "amount":a("10").0.to_string(),"price":"0.5","fee":"0"},"makers":[]});
    matches::record(&s.c, &s.m, &row, &targets, QuantityUnit::Wei, s.t, 1)?;
    assert_eq!(matches::check_due(&s.c, s.t + 1)?, 1);
    // An account tracked all along: a fill only REST shows freezes, however old.
    let mut early = row.clone();
    early["id"] = json!(8);
    early["executedAt"] = json!(s.t - 600_000);
    early["taker"]["signer"] = json!(old);
    let all = std::collections::BTreeSet::from([old.clone(), wallet.clone()]);
    assert_eq!(
        matches::record(&s.c, &s.m, &early, &all, QuantityUnit::Wei, s.t, 1)?,
        1
    );
    assert_eq!(matches::check_due(&s.c, s.t + 1)?, 1);
    // An account the graph never had is not a target, so REST adds nothing for it.
    row["taker"]["signer"] = json!(format!("0x{:040x}", 0xbad));
    row["id"] = json!(7);
    assert_eq!(
        matches::record(&s.c, &s.m, &row, &targets, QuantityUnit::Wei, s.t, 1)?,
        0
    );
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

/// The venue pays shares no fill reports: makers get their fee back and part of the
/// taker's, some takers get a tenth of theirs back. Only fewer shares, on the side our
/// position follows, can be a sale we missed.
#[test]
fn shares_paid_outside_fills_reset_the_ledger_and_only_a_short_followed_side_freezes() -> Result<()>
{
    let mut s = Sim::new()?;
    let (w0, w1) = (
        s.w.accounts[0].address.clone(),
        s.w.accounts[1].address.clone(),
    );
    let id = s.m.id.clone();
    let lock = format!("lock:{id}");
    let rebased = |s: &Sim, w: &str| -> Result<u64> {
        Ok(
            db::get::<serde_json::Value>(&s.c, &format!("rebased:{id}:{w}"))?
                .map_or(0, |v| v["count"].as_u64().unwrap()),
        )
    };
    for w in [&w0, &w1] {
        Engine::verify_target(&s.c, &id, w, 1, [ZERO, ZERO], s.t)?;
    }
    assert_eq!(s.apply(s.f(1, 0, U, Buy, "1000"))?, "BUY");
    assert_eq!(s.p()?.positions[&id].leader, w0);
    // The taker was refunded a tenth of a 10-share fee: more on chain, set to it.
    Engine::verify_target(&s.c, &id, &w0, 2, [a("1001"), ZERO], s.t + 1)?;
    assert!(!db::flag(&s.c, &lock)?);
    assert_eq!(Engine::target_qty(&s.c, &id, &w0, U)?, Some(a("1001")));
    assert_eq!(rebased(&s, &w0)?, 1);
    assert_eq!(
        db::get::<i64>(&s.c, &format!("verified:{id}:{w0}"))?,
        Some(s.t + 1)
    );
    // A crumb of the other side arrives, and leaves again: that side is not followed.
    Engine::verify_target(&s.c, &id, &w0, 2, [a("1001"), a("0.02")], s.t)?;
    Engine::verify_target(&s.c, &id, &w0, 2, [a("1001"), ZERO], s.t)?;
    assert!(!db::flag(&s.c, &lock)?);
    assert_eq!(rebased(&s, &w0)?, 3);
    // Another account's shares drop without a sale, as in a merge. Nothing of ours
    // follows it, so its ledger takes the chain's number.
    assert_eq!(s.apply(s.f(2, 1, D, Buy, "100"))?, "未首次跨线");
    Engine::verify_target(&s.c, &id, &w1, 2, [ZERO, a("40")], s.t)?;
    assert!(!db::flag(&s.c, &lock)?);
    assert_eq!(Engine::target_qty(&s.c, &id, &w1, D)?, Some(a("40")));
    // Unchanged numbers are not a correction.
    Engine::verify_target(&s.c, &id, &w1, 2, [ZERO, a("40")], s.t)?;
    assert_eq!(rebased(&s, &w1)?, 1);
    // An order of ours after the account, still unresolved, follows it as a position does.
    let (hash, data): (String, String) =
        s.c.query_row("SELECT hash,data FROM intents", [], |r| {
            Ok((r.get(0)?, r.get(1)?))
        })?;
    let mut entry: Intent = serde_json::from_str(&data)?;
    entry.leader.clone_from(&w1);
    entry.dir = D;
    s.c.execute(
        "UPDATE intents SET status='PENDING',data=? WHERE hash=?",
        rusqlite::params![serde_json::to_string(&entry)?, hash],
    )?;
    let mut p = s.p()?;
    let held = p.positions.remove(&id).unwrap();
    p.save(&s.c)?;
    Engine::verify_target(&s.c, &id, &w1, 2, [ZERO, a("39")], s.t)?;
    assert!(db::flag(&s.c, &lock)?);
    let body: String = s.c.query_row(
        "SELECT body FROM alerts WHERE kind='市场已冻结'",
        [],
        |r| r.get(0),
    )?;
    assert!(
        body.contains(&format!(
            "{w1}\n按成交记录：涨 0 份，跌 40 份\n链上（区块 2）：涨 0 份，跌 39 份"
        )),
        "{body}"
    );
    // The same for the position: fewer shares on its side freeze the market.
    s.c.execute("DELETE FROM kv WHERE key=?", [&lock])?;
    s.c.execute("UPDATE intents SET status='FILLED'", [])?;
    p.positions.insert(id.clone(), held);
    p.save(&s.c)?;
    Engine::verify_target(&s.c, &id, &w0, 2, [a("1000"), ZERO], s.t)?;
    assert!(db::flag(&s.c, &lock)?);
    // The ledger keeps its number until someone has looked.
    assert_eq!(rebased(&s, &w0)?, 3);
    Ok(())
}
/// A trader can sell shares the venue paid outside a fill. The sale empties the ledger's
/// side, and our position follows it out in full instead of freezing the market.
#[test]
fn a_sale_beyond_the_ledger_empties_the_side_and_exits_in_full() -> Result<()> {
    let mut s = Sim::new()?;
    let w0 = s.w.accounts[0].address.clone();
    let id = s.m.id.clone();
    assert_eq!(s.apply(s.f(1, 0, U, Buy, "1000"))?, "BUY");
    let held = s.p()?.positions[&id].qty;
    assert!(held > ZERO);
    s.advance(1000);
    assert_eq!(s.apply(s.f(2, 0, U, Sell, "1033"))?, "SELL");
    assert!(!db::flag(&s.c, &format!("lock:{id}"))?);
    assert!(!db::flag(&s.c, "pause")?);
    assert_eq!(Engine::target_qty(&s.c, &id, &w0, U)?, Some(ZERO));
    let sold: String = s.c.query_row(
        "SELECT data FROM intents WHERE json_extract(data,'$.side')='SELL'",
        [],
        |r| r.get(0),
    )?;
    let sold: Intent = serde_json::from_str(&sold)?;
    assert_eq!(sold.requested, held);
    let audit: String =
        s.c.query_row("SELECT data FROM audit WHERE kind='oversold'", [], |r| {
            r.get(0)
        })?;
    let audit: serde_json::Value = serde_json::from_str(&audit)?;
    assert_eq!(
        (audit["ledger"].as_str(), audit["sold"].as_str()),
        (Some("1000"), Some("1033"))
    );
    // A fill older than the last one applied still freezes: the order is unknown.
    assert_eq!(s.apply(s.f(1, 0, U, Buy, "5"))?, "重复");
    let mut late = s.f(0, 0, U, Buy, "5");
    late.id = "56:late".into();
    assert_eq!(s.apply(late)?, "仓位未知");
    assert!(db::flag(&s.c, &format!("lock:{id}"))?);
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

#[test]
fn missed_buy_emits_quiet_deduped_alert_with_username_and_unmapped_tracks_last_bet() -> Result<()> {
    let mut s = Sim::new()?;
    let wallet = s.w.accounts[0].address.clone();
    db::put(&s.c, &format!("first:{wallet}"), &true)?;
    db::put(
        &s.c,
        &format!("context:{wallet}"),
        "whale_u · 模拟跟单 · 最近确认现金 1000 U\n直接关注",
    )?;
    // Empty book makes a crossing BUY miss on depth/limit/min-qty.
    s.b.asks.clear();
    assert_eq!(s.apply(s.f(1, 0, U, Buy, "1000"))?, "深度、限价或起订量");
    // Second wave past the window still deduplicates the missed-buy alert for this market+wallet+dir+reason.
    s.advance(4_000);
    assert_eq!(s.apply(s.f(2, 0, U, Buy, "1000"))?, "深度、限价或起订量");
    let missed: Vec<String> =
        s.c.prepare("SELECT body FROM alerts WHERE kind='未买上' ORDER BY rowid")?
            .query_map([], |r| r.get(0))?
            .collect::<rusqlite::Result<_>>()?;
    assert_eq!(missed.len(), 1);
    assert!(
        missed[0].contains(&format!("whale_u {wallet}"))
            && missed[0].contains("未买上：盘口深度不够、价格超过限价或不到起订量"),
        "{}",
        missed[0]
    );
    // Unmapped fill records per-wallet last_bet_other timestamp.
    let sample = std::fs::read_to_string("fixtures/orderfilled.jsonl")?;
    let log: Log = serde_json::from_str(sample.lines().next().unwrap())?;
    let owner = log.owner()?;
    let at = log.time()?;
    s.e.unmapped(&s.c, &log, s.t)?;
    assert_eq!(
        db::get::<i64>(&s.c, &format!("last_bet_other:{owner}"))?,
        Some(at)
    );
    Ok(())
}

#[test]
fn cleared_wallet_no_longer_confirms_multi_wallet_entry() -> Result<()> {
    let mut s = Sim::new()?;
    s.e.cfg.confirmations = 2;
    let w0 = s.w.accounts[0].address.clone();
    // Wallet A buys and waits for a second confirming wallet.
    assert_eq!(s.apply(s.f(1, 0, U, Buy, "1000"))?, "等待同向确认");
    assert_eq!(s.count()?, 0);
    // On-chain verification finds Wallet A's shares have dropped to zero (e.g. merged/transferred).
    Engine::verify_target(&s.c, &s.m.id, &w0, 200, [ZERO, ZERO], s.t + 100)?;
    // Wallet B buys within confirm_ms: A's stale vote is gone, so B must still wait, not BUY.
    assert_eq!(s.apply(s.f(2, 1, U, Buy, "1000"))?, "等待同向确认");
    assert_eq!(s.count()?, 0);
    // Wallet C buys within confirm_ms: now B + C = 2 active holders -> triggers BUY.
    assert_eq!(s.apply(s.f(3, 2, U, Buy, "1000"))?, "BUY");
    assert_eq!(s.count()?, 1);
    Ok(())
}

#[test]
fn live_mode_uses_execution_wallet_balance_and_ignores_strategy_capital_cap() -> Result<()> {
    let mut s = Sim::new()?;
    db::put(&s.c, "live", &true)?;
    // Old live ledger had small capital=50 and low virtual cash=36.73, while real wallet has 337.21 U.
    s.e.cfg.cash = a("50");
    risk::adopt(&s.c, &s.e.cfg, s.t)?;
    let mut p = Portfolio::load(&s.c, &s.e.cfg, s.t)?;
    p.cash = a("36.73");
    p.save(&s.c)?;
    db::put(&s.c, "execution_cash", &"337.21")?;

    // Portfolio::load immediately uses live execution_cash without being capped by capital=50.
    let loaded = Portfolio::load(&s.c, &s.e.cfg, s.t)?;
    assert_eq!(loaded.cash, a("337.21"));
    assert!(loaded.summary().starts_with("钱包余额 337.21 U"));

    // Web console can raise single-order above old capital=50 without touching capital or cash.
    let base = Risk::load(&s.c, &s.e.cfg)?;
    let new = Risk {
        fixed: a("100"),
        max_order: a("100"),
        max_market: a("200"),
        loss: a("300"),
        ..base.clone()
    };
    let lines = risk::change(&s.c, &s.e.cfg, &base, &new, s.t)?;
    assert!(!lines.iter().any(|l| l.contains("策略本金")));
    assert_eq!(Portfolio::load(&s.c, &s.e.cfg, s.t)?.cash, a("337.21"));

    // Live fill decrements cash with saturating_sub and sets cash_dirty so stale execution_cash
    // does not overwrite the post-buy cash before the next on-chain snapshot.
    let mut intent = Intent::plan(
        &s.f(1, 0, U, Buy, "1000"),
        1,
        a("100"),
        a("0.55"),
        a("0.5"),
        orders::Quote {
            qty: a("200"),
            cash: a("100"),
            fee: a("1"),
            fee_in_received_asset: a("2"),
            avg: a("0.5"),
            worst: a("0.5"),
            impact: "0".into(),
            full: true,
        },
    );
    intent.status = Status::Pending;
    assert!(intent.reserve(&s.c)?);
    orders::reconcile(
        &s.c,
        &s.e.cfg,
        &intent.hash,
        Status::Filled,
        Receipt {
            cash: a("100"),
            qty: a("200"),
            fee_asset: a("2"),
        },
        s.t,
    )?;
    assert!(db::flag(&s.c, "cash_dirty")?);
    assert_eq!(Portfolio::load(&s.c, &s.e.cfg, s.t)?.cash, a("237.21"));

    // Live settlement updates realized loss without adding unredeemed winning shares to cash.
    orders::settle(&s.c, &s.e.cfg, &s.m, U, s.m.end)?;
    assert_eq!(Portfolio::load(&s.c, &s.e.cfg, s.m.end)?.cash, a("237.21"));
    assert_eq!(Portfolio::load(&s.c, &s.e.cfg, s.m.end)?.loss, ZERO);
    Ok(())
}

#[test]
fn live_restart_changing_deprecated_capital_preserves_console_risk_limits() -> Result<()> {
    let mut s = Sim::new()?;
    db::put(&s.c, "live", &true)?;
    // Initial live risk file: fixed=50, max_order=50, max_market=150, loss=10000, legacy capital=100.
    s.e.cfg.cash = a("100");
    s.e.cfg.fixed = a("50");
    s.e.cfg.max_order = a("50");
    s.e.cfg.max_market = a("150");
    s.e.cfg.loss = a("10000");
    risk::adopt(&s.c, &s.e.cfg, s.t)?;

    // Console lowers live risk to fixed=5, loss=20.
    let base = Risk::load(&s.c, &s.e.cfg)?;
    let console_risk = Risk {
        fixed: a("5"),
        max_order: a("5"),
        max_market: a("10"),
        loss: a("20"),
        ..base.clone()
    };
    risk::change(&s.c, &s.e.cfg, &base, &console_risk, s.t + 1000)?;
    assert_eq!(Risk::load(&s.c, &s.e.cfg)?.fixed, a("5"));
    assert_eq!(Risk::load(&s.c, &s.e.cfg)?.loss, a("20"));

    // P0 Bug 2 regression: removing/changing deprecated `capital` in the live risk file and
    // restarting MUST NOT overwrite the console's `fixed=5, loss=20` back to `50 / 10000`.
    s.e.cfg.cash = a("0");
    risk::adopt(&s.c, &s.e.cfg, s.t + 2000)?;
    let after = Risk::load(&s.c, &s.e.cfg)?;
    assert_eq!(after.fixed, a("5"));
    assert_eq!(after.loss, a("20"));

    // A genuine edit to an active field (e.g. loss=500) in the risk file DOES take precedence.
    s.e.cfg.loss = a("500");
    risk::adopt(&s.c, &s.e.cfg, s.t + 3000)?;
    let overridden = Risk::load(&s.c, &s.e.cfg)?;
    assert_eq!(overridden.fixed, a("50"));
    assert_eq!(overridden.loss, a("500"));
    Ok(())
}

#[test]
fn consecutive_loss_protection_wallet_rules_and_granular_skip_notes() -> Result<()> {
    let mut s = Sim::new()?;
    s.e.cfg.cash = a("100");
    s.e.cfg.loss = a("50");
    s.e.cfg.fixed = a("5");
    s.e.cfg.max_order = a("10");
    s.e.cfg.max_market = a("20");
    s.e.cfg.max_markets = 2;
    risk::adopt(&s.c, &s.e.cfg, s.t)?;

    // Configure global streak pause = 3, per-wallet streak cooldown = 2 (30 mins), live max_price = 0.85.
    let base = Risk::load(&s.c, &s.e.cfg)?;
    let next = Risk {
        max_price: Some(a("0.85")),
        max_loss_streak: 3,
        wallet_loss_streak: 2,
        wallet_cooldown_mins: 30,
        ..base.clone()
    };
    risk::change(&s.c, &s.e.cfg, &base, &next, s.t)?;

    // Wallet 0 gets independent rule: fixed=3 U, max_price=0.70, daily_loss=6 U.
    let w0 = s.w.accounts[0].address.clone();
    risk::set_wallet_rule(
        &s.c,
        &w0,
        Some(risk::WalletRule {
            fixed: Some(a("3")),
            max_price: Some(a("0.7")),
            daily_loss: Some(a("6")),
            ..Default::default()
        }),
        s.t,
    )?;

    // 1. Sub-threshold fill records granular detail in `decision_notes`.
    assert_eq!(s.apply(s.f(1, 0, U, Buy, "400"))?, "未首次跨线");
    let note1: String = s.c.query_row(
        "SELECT detail FROM decision_notes WHERE id=?",
        [s.f(1, 0, U, Buy, "400").id],
        |r| r.get(0),
    )?;
    assert!(note1.contains("3 秒累计主动买"), "{note1}");

    // 2. Price above wallet 0's independent max_price (0.70) is skipped with concrete note.
    s.b.asks = vec![(a("0.75"), a("200"))];
    let mut hi = s.f(2, 0, U, Buy, "1000");
    hi.cash = a("750");
    hi.time = s.t + 5_000;
    s.t += 5_000;
    s.b.time = s.t;
    assert_eq!(s.apply(hi.clone())?, "深度、限价或起订量");
    let note2: String = s.c.query_row(
        "SELECT detail FROM decision_notes WHERE id=?",
        [&hi.id],
        |r| r.get(0),
    )?;
    assert!(note2.contains("限价 0.7"), "{note2}");

    // 3. Normal entry uses wallet 0's independent fixed=3 U (not global 5 U).
    s.b.asks = vec![(a("0.5"), a("200"))];
    s.t += 5_000;
    s.b.time = s.t;
    let mut f3 = s.f(3, 0, U, Buy, "1000");
    f3.time = s.t;
    assert_eq!(s.apply(f3)?, "BUY");
    let pos = Portfolio::load(&s.c, &s.e.cfg, s.t)?.positions[&s.m.id].clone();
    assert_eq!(
        pos.basis,
        a("3"),
        "wallet rule fixed=3 U must override global 5 U"
    );

    // 4. Follow-up buy in the same 3-second wave records distinct "本波已触发过".
    let mut f4 = s.f(4, 0, U, Buy, "1000");
    f4.time = s.t;
    assert_eq!(s.apply(f4)?, "本波已触发过");

    // Settle Market 1 as LOSS #1 for wallet 0 (-3 U).
    orders::settle(&s.c, &s.e.cfg, &s.m, D, s.m.end)?;

    // Market 2: wallet 0 enters and settles as LOSS #2 (-3 U) -> triggers wallet 0 cooldown!
    s.m.id = "m2".into();
    s.m.start = s.m.end;
    s.m.end = s.m.start + 300_000;
    s.m.valid_until = s.m.end;
    s.t = s.m.start + 10_000;
    s.b.time = s.t;
    let mut f5 = s.f(5, 0, U, Buy, "1000");
    f5.time = s.t;
    assert_eq!(s.apply(f5)?, "BUY");
    orders::settle(&s.c, &s.e.cfg, &s.m, D, s.m.end)?;
    assert!(!db::flag(&s.c, "pause")?, "global pause is at 3, not 2");

    // Market 3: wallet 0 is now in cooldown ("钱包连亏冷却中"), while wallet 1 can still open!
    s.m.id = "m3".into();
    s.m.start = s.m.end;
    s.m.end = s.m.start + 300_000;
    s.m.valid_until = s.m.end;
    s.t = s.m.start + 10_000;
    s.b.time = s.t;
    let mut f6 = s.f(6, 0, U, Buy, "1000");
    f6.time = s.t;
    assert_eq!(s.apply(f6)?, "钱包连亏冷却中");

    // Wallet 1 opens (global fixed=5 U) and loses -> global streak hits 3 -> auto-pause!
    let mut f7 = s.f(7, 1, U, Buy, "1000");
    f7.time = s.t;
    assert_eq!(s.apply(f7)?, "BUY");
    orders::settle(&s.c, &s.e.cfg, &s.m, D, s.m.end)?;
    assert!(
        db::flag(&s.c, "pause")?,
        "3rd consecutive global loss must auto-pause opening"
    );

    // Clear global pause & advance past 30-min cooldown: wallet 0 now hits its independent
    // daily_loss cap (6 U lost already + 3 U > 5 U cap -> "单钱包日亏损已满").
    db::put(&s.c, "pause", &false)?;
    s.m.id = "m4".into();
    s.m.start = s.m.end + 35 * 60_000;
    s.m.end = s.m.start + 300_000;
    s.m.valid_until = s.m.end;
    s.t = s.m.start + 10_000;
    s.b.time = s.t;
    let mut f8 = s.f(8, 0, U, Buy, "1000");
    f8.time = s.t;
    assert_eq!(s.apply(f8)?, "单钱包日亏损已满");
    Ok(())
}

/// High 1 & High 2:
/// - Multi-batch split sells aggregate full-round cost and proceeds so a final profitable leg
///   never masks a net round loss or misses consecutive-loss auto-pause.
/// - A PENDING partial sell leaving < 0.01 shares must NOT prematurely zero the leftover shares
///   before the final fill receipt arrives.
#[test]
fn split_sells_count_full_round_loss_and_pending_partial_sell_preserves_leftover() -> Result<()> {
    let s = Sim::new()?;
    risk::adopt(&s.c, &s.e.cfg, s.t)?;
    let base = risk::Risk::of(&s.e.cfg);
    let mut cfg_risk = base.clone();
    cfg_risk.max_loss_streak = 1;
    risk::change(&s.c, &s.e.cfg, &base, &cfg_risk, s.t)?;

    // Buy 10 shares for 5 U (fee 0).
    let leader = s.w.accounts[0].address.clone();
    let buy_fill = s.f(1, 0, U, Buy, "1000");
    let buy_q = orders::Quote {
        qty: a("10"),
        cash: a("5"),
        fee: ZERO,
        fee_in_received_asset: ZERO,
        avg: a("0.5"),
        worst: a("0.5"),
        impact: "0".into(),
        full: true,
    };
    let buy_intent = orders::Intent::plan(&buy_fill, 1, a("5"), a("0.55"), a("0.5"), buy_q);
    assert!(buy_intent.reserve(&s.c)?);
    orders::reconcile(
        &s.c,
        &s.e.cfg,
        &buy_intent.hash,
        orders::Status::Filled,
        orders::Receipt {
            cash: a("5"),
            qty: a("10"),
            fee_asset: ZERO,
        },
        s.t,
    )?;

    // Sell #1 (6 shares sold for 0.5 U -> leg loss -2.5 U, 4 shares remain open).
    let sell1_fill = s.f(2, 0, U, Sell, "600");
    let sell1_q = orders::Quote {
        qty: a("6"),
        cash: a("0.5"),
        fee: ZERO,
        fee_in_received_asset: ZERO,
        avg: a("0.083333"),
        worst: a("0.08"),
        impact: "0".into(),
        full: true,
    };
    let sell1 = orders::Intent::plan(&sell1_fill, 2, a("6"), a("0.05"), a("0.08"), sell1_q);
    assert!(sell1.reserve(&s.c)?);
    orders::reconcile(
        &s.c,
        &s.e.cfg,
        &sell1.hash,
        orders::Status::Filled,
        orders::Receipt {
            cash: a("0.5"),
            qty: a("6"),
            fee_asset: ZERO,
        },
        s.t + 1_000,
    )?;
    assert!(!db::flag(&s.c, "pause")?, "round still open after Sell #1");

    // Sell #2 (4 shares total): FIRST arrives as PENDING partial fill of 3.995 shares (leaving 0.005 < 0.01!),
    // THEN arrives as FILLED 4.0 shares for 2.1 U total (leg profit +0.1 U, but full round is 2.6 - 5.0 = -2.4 U!).
    let sell2_fill = s.f(3, 0, U, Sell, "400");
    let sell2_q = orders::Quote {
        qty: a("4"),
        cash: a("2.1"),
        fee: ZERO,
        fee_in_received_asset: ZERO,
        avg: a("0.525"),
        worst: a("0.525"),
        impact: "0".into(),
        full: true,
    };
    let sell2 = orders::Intent::plan(&sell2_fill, 3, a("4"), a("0.5"), a("0.525"), sell2_q);
    assert!(sell2.reserve(&s.c)?);

    // High 2: PENDING partial fill leaving 0.005 shares must keep 0.005 intact for the final receipt.
    orders::reconcile(
        &s.c,
        &s.e.cfg,
        &sell2.hash,
        orders::Status::Pending,
        orders::Receipt {
            cash: a("2.097"),
            qty: a("3.995"),
            fee_asset: ZERO,
        },
        s.t + 2_000,
    )?;
    let mid_pf = orders::Portfolio::load(&s.c, &s.e.cfg, s.t + 2_000)?;
    assert_eq!(mid_pf.positions[&s.m.id].qty, a("0.005"));

    // Final 0.005 fill arrives -> succeeds cleanly AND triggers High 1 full-round loss streak & auto-pause!
    orders::reconcile(
        &s.c,
        &s.e.cfg,
        &sell2.hash,
        orders::Status::Filled,
        orders::Receipt {
            cash: a("2.1"),
            qty: a("4"),
            fee_asset: ZERO,
        },
        s.t + 3_000,
    )?;
    let streaks = risk::StreakState::load(&s.c, s.t + 3_000)?;
    assert_eq!(streaks.global_losses, 1);
    assert_eq!(streaks.wallet_losses.get(&leader).copied(), Some(1));
    assert_eq!(
        streaks.wallet_daily_loss.get(&leader).copied(),
        Some(a("2.4"))
    );
    assert!(
        db::flag(&s.c, "pause")?,
        "full-round net loss (-2.4 U) must increment streak and trigger auto-pause"
    );
    Ok(())
}

/// High 3:
/// - Editing `max_price` in the config file (0.99 -> 0.65) takes effect on restart even when
///   the console previously overrode `max_price` to 0.85.
/// - Editing config-file limits (`fixed` or `max_price`) on restart preserves console streak protections.
#[test]
fn restart_adopts_file_max_price_and_preserves_console_streak_protection() -> Result<()> {
    let s = Sim::new()?;
    let mut cfg = s.e.cfg.clone();
    cfg.max_price = a("0.99");
    risk::adopt(&s.c, &cfg, s.t)?;

    // Console sets max_price=0.85 and max_loss_streak=2, wallet_loss_streak=1, wallet_cooldown_mins=45.
    let base = risk::Risk::load(&s.c, &cfg)?;
    let mut edited = base.clone();
    edited.max_price = Some(a("0.85"));
    edited.max_loss_streak = 2;
    edited.wallet_loss_streak = 1;
    edited.wallet_cooldown_mins = 45;
    risk::change(&s.c, &cfg, &base, &edited, s.t + 1_000)?;

    // Restart with file max_price changed from 0.99 -> 0.65: new file max_price MUST take effect
    // and console streak protections MUST stay enabled.
    cfg.max_price = a("0.65");
    let msg = risk::adopt(&s.c, &cfg, s.t + 2_000)?;
    assert!(msg.as_deref().unwrap_or("").contains("0.65"), "{msg:?}");
    let after = risk::Risk::load(&s.c, &cfg)?;
    assert_eq!(after.effective_max_price(&cfg), a("0.65"));
    assert_eq!(after.max_loss_streak, 2);
    assert_eq!(after.wallet_loss_streak, 1);
    assert_eq!(after.wallet_cooldown_mins, 45);

    // Restart with file fixed changed from 5 -> 8: new fixed takes effect AND streak protections STILL stay enabled.
    cfg.fixed = a("8");
    cfg.max_order = a("8");
    cfg.max_market = a("16");
    let _ = risk::adopt(&s.c, &cfg, s.t + 3_000)?;
    let after2 = risk::Risk::load(&s.c, &cfg)?;
    assert_eq!(after2.fixed, a("8"));
    assert_eq!(after2.max_loss_streak, 2);
    assert_eq!(after2.wallet_loss_streak, 1);
    assert_eq!(after2.wallet_cooldown_mins, 45);
    Ok(())
}

/// The pre-check says where the limits it lists come from. A setting that only the console
/// or the chat has used to make it say "console", with every amount as in the risk file.
#[test]
fn only_a_limit_of_the_risk_file_makes_the_limits_the_consoles() -> Result<()> {
    let s = Sim::new()?;
    let cfg = s.e.cfg.clone();
    risk::adopt(&s.c, &cfg, s.t)?;
    let base = risk::Risk::load(&s.c, &cfg)?;
    assert!(base.file_limits_same(&cfg));

    // Set in the chat or on the console alone: the file has no place for these.
    let mut own = base.clone();
    own.follow_maker_buys = true;
    own.total_loss = a("200");
    own.max_loss_streak = 3;
    own.instant_follow = true;
    risk::change(&s.c, &cfg, &base, &own, s.t + 1_000)?;
    let next = risk::next_start(&s.c, &cfg)?;
    assert_eq!(next, own);
    assert!(next != risk::Risk::of(&cfg));
    assert!(next.file_limits_same(&cfg));

    // Each amount the pre-check lists, changed on the console.
    type Change = fn(&mut risk::Risk);
    let changes: [(&str, Change); 7] = [
        ("fixed", |r| r.fixed = a("4")),
        ("ratio", |r| r.ratio = a("0.05")),
        ("max_order", |r| r.max_order = a("4")),
        ("max_market", |r| r.max_market = a("9")),
        ("max_markets", |r| r.max_markets = 2),
        ("loss", |r| r.loss = a("15")),
        ("trigger", |r| r.trigger = Some(a("300"))),
    ];
    for (name, change) in changes {
        let mut r = own.clone();
        change(&mut r);
        assert!(!r.file_limits_same(&cfg), "{name}");
    }
    // The trigger of the file, set once more on the console, is no change.
    let mut r = own.clone();
    r.trigger = Some(cfg.trigger);
    assert!(r.file_limits_same(&cfg));
    Ok(())
}

/// Med 7 & Low 8:
/// - Per-wallet `daily_loss` cap includes currently open positions held for that wallet across
///   concurrent markets (cap 5 U blocks a second 4 U market while the first 4 U market is open).
/// - A wallet in streak cooldown cannot cast a confirmation vote in `confirmations=2` mode.
#[test]
fn wallet_daily_loss_counts_open_exposure_and_cooling_wallet_cannot_vote() -> Result<()> {
    // Med 7: max_markets=2, wallet 0 daily_loss=5 U, fixed=4 U -> market 1 opens 4 U, market 2 (4 U) blocked.
    let mut s = Sim::new()?;
    let w0 = s.w.accounts[0].address.clone();
    risk::adopt(&s.c, &s.e.cfg, s.t)?;
    let base = risk::Risk::load(&s.c, &s.e.cfg)?;
    let mut r = base.clone();
    r.max_markets = 2;
    risk::change(&s.c, &s.e.cfg, &base, &r, s.t)?;
    risk::set_wallet_rule(
        &s.c,
        &w0,
        Some(risk::WalletRule {
            fixed: Some(a("4")),
            daily_loss: Some(a("5")),
            ..Default::default()
        }),
        s.t,
    )?;
    assert_eq!(s.apply(s.f(1, 0, U, Buy, "1000"))?, "BUY");
    // Open second concurrent market while market 1 (4 U basis) is still open.
    s.m.id = "m-concurrent".into();
    assert_eq!(s.apply(s.f(2, 0, U, Buy, "1000"))?, "单钱包日亏损已满");

    // Low 8: confirmations=2; wallet 0 in cooldown must NOT contribute a confirmation vote.
    let mut s2 = Sim::new()?;
    s2.e.cfg.confirmations = 2;
    let cooled = s2.w.accounts[0].address.clone();
    let mut st = risk::StreakState::load(&s2.c, s2.t)?;
    st.wallet_losses.insert(cooled.clone(), 2);
    st.wallet_cooldown.insert(cooled.clone(), s2.t + 600_000);
    st.save(&s2.c)?;

    assert_eq!(s2.apply(s2.f(10, 0, U, Buy, "1000"))?, "钱包连亏冷却中");
    // Wallet 1 buys next: since cooled wallet 0 did NOT record a vote, wallet 1 only has 1/2 votes!
    assert_eq!(s2.apply(s2.f(11, 1, U, Buy, "1000"))?, "等待同向确认");
    Ok(())
}

#[test]
fn instant_follow_copies_immediately_without_window_threshold_and_respects_ratio() -> Result<()> {
    let mut s = Sim::new()?;
    risk::adopt(&s.c, &s.e.cfg, s.t)?;

    // 1. Default threshold mode: 40 U buy (< 500 U trigger) is skipped as 未首次跨线.
    let mut small = s.f(1, 0, U, Buy, "80");
    small.cash = a("40");
    assert_eq!(s.apply(small)?, "未首次跨线");

    // 2. Enable instant_follow + 10% ratio (max_order 5 U): passive maker buy is STILL skipped,
    //    but a 40 U active buy immediately triggers a 4 U copied order (40 * 0.1 = 4 U).
    let base = risk::Risk::load(&s.c, &s.e.cfg)?;
    let mut next = base.clone();
    next.instant_follow = true;
    next.ratio = a("0.1");
    risk::change(&s.c, &s.e.cfg, &base, &next, s.t)?;

    let mut passive = s.f(2, 0, U, Buy, "80");
    passive.cash = a("40");
    passive.taker = false;
    assert_eq!(s.apply(passive)?, "被动买入");

    let mut active = s.f(3, 0, U, Buy, "80");
    active.cash = a("40");
    assert_eq!(s.apply(active)?, "BUY");
    let pos = Portfolio::load(&s.c, &s.e.cfg, s.t)?.positions[&s.m.id].clone();
    assert_eq!(pos.basis, a("4"), "expected 40 U * 10% = 4 U");

    // 3. Second active buy in the same market & direction is still deduped cleanly.
    let mut dup = s.f(4, 0, U, Buy, "80");
    dup.cash = a("40");
    assert_eq!(s.apply(dup)?, "集群去重或反手次数已满");

    // 4. Restart with unchanged config (or money-only config change) preserves instant_follow.
    let mut cfg2 = s.e.cfg.clone();
    cfg2.loss = a("25");
    let _ = risk::adopt(&s.c, &cfg2, s.t + 1_000)?;
    let after = risk::Risk::load(&s.c, &cfg2)?;
    assert!(after.instant_follow);

    // 5. Turning instant_follow back off restores the 500 U threshold gate on a new market.
    let mut off = after.clone();
    off.instant_follow = false;
    risk::change(&s.c, &cfg2, &after, &off, s.t + 2_000)?;
    s.m.id = "m-after-off".into();
    let mut small2 = s.f(5, 0, U, Buy, "80");
    small2.cash = a("40");
    assert_eq!(s.apply(small2)?, "未首次跨线");
    Ok(())
}

#[test]
fn pre_round_trading_and_continuous_burst_verification() -> Result<()> {
    let mut s = Sim::new()?;
    let w0 = s.w.accounts[0].address.clone();
    // 1. Before `trade_open()` (`start - 300s`): strictly refused as out-of-window.
    s.t = s.m.trade_open() - 1;
    s.b.time = s.t;
    s.m.valid_until = s.t + 10_000;
    assert_eq!(s.apply(s.f(1, 0, D, Buy, "1000"))?, "市场不符或不可交易");
    assert_eq!(s.count()?, 0);

    // 2. Three minutes before `start` (`start - 180s`, venue already open): copies in real time!
    s.t = s.m.start - 180_000;
    s.b.time = s.t;
    s.m.valid_until = s.t + 10_000;
    assert_eq!(s.apply(s.f(2, 0, D, Buy, "1000"))?, "BUY");
    assert_eq!(s.count()?, 1);

    // 3. `verify_target` during continuous provisional WS fills:
    //    - Never forges initial verification if `verified` was never established.
    let mut s = Sim::new()?;
    let m2 = "burst-m".to_owned();
    s.m.id = m2.clone();
    s.t = s.m.start + 10_000;
    s.b.time = s.t;
    s.m.valid_until = s.t + 60_000;
    let mut f_init = s.f(3, 0, U, Buy, "1000");
    f_init.block = 20;
    assert_eq!(s.apply(f_init)?, "BUY");
    Engine::verify_target(&s.c, &m2, &w0, 18, [ZERO, ZERO], s.t + 5_000)?;
    assert_eq!(
        db::get::<i64>(&s.c, &format!("verified:{m2}:{w0}"))?,
        None,
        "must not forge first verification while provisional fill is ahead of head"
    );
    //    - Once verified at height >= 20, subsequent rapid fills at block 24 keep `verified`
    //      fresh while `lag <= 16` without overwriting `p.up` or locking the market.
    Engine::verify_target(&s.c, &m2, &w0, 20, [a("1000"), ZERO], s.t + 6_000)?;
    assert_eq!(
        db::get::<i64>(&s.c, &format!("verified:{m2}:{w0}"))?,
        Some(s.t + 6_000)
    );
    let mut f_burst = s.f(4, 0, U, Buy, "1000");
    f_burst.block = 24;
    let _ = s.apply(f_burst)?;
    Engine::verify_target(&s.c, &m2, &w0, 21, [a("1000"), ZERO], s.t + 40_000)?;
    assert_eq!(
        db::get::<i64>(&s.c, &format!("verified:{m2}:{w0}"))?,
        Some(s.t + 40_000),
        "healthy confirmation lag (3 blocks) must keep verified fresh during continuous bursts"
    );
    assert_eq!(Engine::target_qty(&s.c, &m2, &w0, U)?, Some(a("2000")));
    assert!(!db::flag(&s.c, &format!("lock:{m2}"))?);

    //    - If sync stalls severely (`lag > 16`), `verified` must NOT be refreshed.
    let mut f_far = s.f(5, 0, U, Buy, "1000");
    f_far.block = 50;
    let _ = s.apply(f_far)?;
    Engine::verify_target(&s.c, &m2, &w0, 22, [a("1000"), ZERO], s.t + 90_000)?;
    assert_eq!(
        db::get::<i64>(&s.c, &format!("verified:{m2}:{w0}"))?,
        Some(s.t + 40_000),
        "severe chain sync lag (> 16 blocks) must let verified expire"
    );
    Ok(())
}
