//! In net position mode, a buy that comes while an order of ours is open is made up for once
//! that order is through. It has to pass the same entry rules as any other buy, both when it
//! comes and when it is made up for. Offline: no network, no real order.

use anyhow::Result;
use predict_cluster::{
    config::{Config, Watchlist, read_json},
    db,
    engine::{self, Decision, Engine, Observation},
    follow,
    net_pos::{BuySignal, GapLot, NetTrackState},
    orders::{self, Intent, Portfolio, Receipt, Status},
    protocol::{
        Book,
        Direction::{self, D, U},
        Fill, Market,
        Side::{self, Buy, Sell},
        keccak,
    },
    replay::Simulation,
    risk::{self, CopyMode, Risk, SizingMode, WalletRule},
    units::{Amount, ZERO, now},
};
use rusqlite::Connection;
use std::path::Path;

fn a(s: &str) -> Amount {
    s.parse().expect("amount")
}

/// The round every test plays in: 5 % of the trader's net position, followed once the trader
/// has bought 500 U within 3 seconds, at 0.50 and with plenty on offer.
struct Room {
    c: Connection,
    e: Engine,
    cfg: Config,
    m: Market,
    who: Vec<String>,
    ask: &'static str,
    /// How old the order book is, in milliseconds.
    book_age: i64,
    t: i64,
    n: u64,
    /// The order of ours that is still open.
    open: Option<String>,
}

impl Room {
    fn new(set: impl FnOnce(&mut Risk)) -> Result<Self> {
        let mut cfg = Config::load("config.json")?;
        cfg.cash = a("10000");
        cfg.loss = a("10000");
        cfg.max_market = a("5000");
        cfg.max_order = a("1000");
        cfg.max_markets = 10;
        cfg.chase = a("0.01");
        let w = Watchlist::load("watchlist.json")?;
        let who: Vec<String> = (0..2).map(|i| w.accounts[i].address.clone()).collect();
        let t = now();
        let mut m = read_json::<Simulation>("simulation.json")?.market(Path::new("fixtures"))?;
        m.id = "5448742".into();
        m.start = t - 30_000;
        m.end = m.start + m.seconds * 1000;
        m.valid_until = m.end;
        m.fee_rate_bps = 0;
        m.fee_exponent = 0;
        let mut c = db::memory()?;
        db::write(&mut c, |c| {
            follow::adopt(c, &cfg, &w, &follow::configured(&cfg, &w, false), t)?;
            let mut r = Risk::of(&cfg);
            r.sizing_mode = SizingMode::TargetNetPosition;
            r.ratio = a("0.05");
            set(&mut r);
            db::put(c, "risk", &r)?;
            for x in &who {
                Engine::verify_target(c, &m.id, x, 999, [ZERO, ZERO], t)?;
            }
            Ok(())
        })?;
        Ok(Self {
            e: Engine::new(&cfg, &w),
            c,
            cfg,
            m,
            who,
            ask: "0.50",
            book_age: 0,
            t,
            n: 0,
            open: None,
        })
    }
    /// A room in which this trader has been followed before and has sold everything since, so
    /// that nothing is held and the next buy is a new signal of its own.
    fn known(set: impl FnOnce(&mut Risk)) -> Result<Self> {
        let mut r = Self::new(set)?;
        let (rule, cfg) = (Risk::load(&r.c, &r.cfg)?, r.cfg.clone());
        if rule.effective_confirmations(&cfg) > 1 {
            r.buys(1, "600")?;
        }
        assert_eq!(r.buys(0, "600")?, "BUY");
        let all = Engine::target_qty(&r.c, &r.m.id, &r.who[0], U)?.unwrap();
        assert_eq!(r.fill(0, U, Sell, all.cost(a("0.5"))?, all)?, "SELL");
        assert_eq!(r.held(0)?, ZERO);
        r.later(10_000);
        Ok(r)
    }
    fn later(&mut self, ms: i64) {
        self.t += ms;
    }
    fn book(&self) -> Book {
        Book {
            time: self.t - self.book_age,
            asks: vec![(a(self.ask), a("50000"))],
            bids: vec![(a("0.49"), a("50000"))],
        }
    }
    fn fill(
        &mut self,
        who: usize,
        dir: Direction,
        side: Side,
        cash: Amount,
        qty: Amount,
    ) -> Result<&'static str> {
        self.n += 1;
        let tx = keccak(format!("refill:{}", self.n));
        let f = Fill {
            id: format!("56:{tx}:{}", self.n),
            hash: keccak(format!("order:{}", self.n)),
            tx,
            block: 1000 + self.n,
            index: self.n,
            time: self.t,
            market: self.m.id.clone(),
            wallet: self.who[who].clone(),
            taker: true,
            side,
            dir,
            cash,
            qty,
            fee: ZERO,
            fee_in_cash: false,
        };
        self.play(&f)
    }
    fn play(&mut self, f: &Fill) -> Result<&'static str> {
        let (book, t) = (self.book(), self.t);
        let (e, m) = (&self.e, &self.m);
        Ok(db::write(&mut self.c, |c| {
            let o = Observation {
                fill: f,
                market: m,
                book: Some(&book),
                observed: t,
                now: t,
                history: false,
            };
            e.ingest(c, o, f)
        })?
        .reason)
    }
    /// The trader buys for `cash` U at 0.50.
    fn buys(&mut self, who: usize, cash: &str) -> Result<&'static str> {
        let cash = a(cash);
        self.fill(who, U, Buy, cash, cash.plus(cash)?)
    }
    /// The same with resting orders.
    fn rests(&mut self, who: usize, cash: &str) -> Result<&'static str> {
        self.n += 1;
        let cash = a(cash);
        let tx = keccak(format!("refill:{}", self.n));
        let f = Fill {
            id: format!("56:{tx}:{}", self.n),
            hash: keccak(format!("order:{}", self.n)),
            tx,
            block: 1000 + self.n,
            index: self.n,
            time: self.t,
            market: self.m.id.clone(),
            wallet: self.who[who].clone(),
            taker: false,
            side: Buy,
            dir: U,
            cash,
            qty: cash.plus(cash)?,
            fee: ZERO,
            fee_in_cash: false,
        };
        self.play(&f)
    }
    /// An order of ours goes out in this market and its result is not known yet.
    fn order_open(&mut self) -> Result<()> {
        self.order_open_in(None, None)
    }
    /// The same in another market, or one that follows this trader on the side they buy.
    fn order_open_in(&mut self, market: Option<&str>, follows: Option<usize>) -> Result<()> {
        self.n += 1;
        let f = Fill {
            id: format!("56:other:{}", self.n),
            hash: String::new(),
            tx: String::new(),
            block: 1,
            index: 1,
            time: self.t,
            market: market.unwrap_or(&self.m.id).to_owned(),
            wallet: self.who[follows.unwrap_or(1)].clone(),
            taker: true,
            side: Buy,
            dir: if follows.is_some() { U } else { D },
            cash: a("10"),
            qty: a("20"),
            fee: ZERO,
            fee_in_cash: false,
        };
        let q = orders::quote(&self.m, &self.book(), U, Buy, a("2"), a("0.60"))?;
        let i = Intent::plan(&f, 90 + self.n as u32, a("2"), a("0.60"), a("0.50"), q);
        assert!(db::write(&mut self.c, |c| i.reserve(c))?);
        self.open = Some(i.hash);
        Ok(())
    }
    /// That order ends without a fill.
    fn order_over(&mut self) -> Result<()> {
        self.order_ends(Status::Cancelled, Receipt::default())
    }
    /// It is filled: 4 shares for 2 U.
    fn order_filled(&mut self) -> Result<()> {
        let got = Receipt {
            cash: a("2"),
            qty: a("4"),
            fee_asset: ZERO,
        };
        self.order_ends(Status::Filled, got)
    }
    fn order_ends(&mut self, status: Status, got: Receipt) -> Result<()> {
        let hash = self.open.take().expect("an open order");
        let (cfg, t) = (&self.cfg, self.t);
        db::write(&mut self.c, |c| {
            orders::reconcile(c, cfg, &hash, status, got, t)
        })?;
        Ok(())
    }
    /// The best offer moves to this price.
    fn offers(&mut self, ask: &'static str) -> Result<()> {
        self.ask = ask;
        let (book, t) = (self.book(), self.t);
        let (e, m) = (&self.e, &self.m);
        db::write(&mut self.c, |c| e.on_book_update(c, m, &book, t))?;
        Ok(())
    }
    /// A sale of the first trader has come from a node. The ledger does not have it yet.
    fn sale_seen(&self, place: (u64, u64)) {
        let (id, who) = (&self.m.id, &self.who[0]);
        self.e.notify_target_sell_seen(id, who, U, place, self.t);
    }
    fn last_order(&self) -> Result<Intent> {
        let last = "SELECT data FROM intents ORDER BY rowid DESC LIMIT 1";
        let data: String = self.c.query_row(last, [], |r| r.get(0))?;
        Ok(serde_json::from_str(&data)?)
    }
    fn refill(&mut self) -> Result<Option<Decision>> {
        let (book, t) = (self.book(), self.t);
        let (e, m) = (&self.e, &self.m);
        db::write(&mut self.c, |c| {
            e.drain_in_flight_buy_gaps(c, m, Some(&book), t)
        })
    }
    fn set(&mut self, set: impl FnOnce(&mut Risk)) -> Result<()> {
        let mut r = Risk::load(&self.c, &self.cfg)?;
        set(&mut r);
        db::write(&mut self.c, |c| db::put(c, "risk", &r))
    }
    fn held(&self, who: usize) -> Result<Amount> {
        Ok(Portfolio::load(&self.c, &self.cfg, self.t)?
            .find_open_for(&self.m.id, &self.who[who])
            .map_or(ZERO, |(_, p)| p.qty))
    }
    fn missed(&self, who: usize) -> Result<Vec<GapLot>> {
        Ok(NetTrackState::load(&self.c, &self.m.id, &self.who[who], U)?
            .map_or_else(Vec::new, |s| s.pending_gaps))
    }
    /// An order is open while `buys` happens, then ends. What the refill bought, in shares.
    fn while_open(&mut self, buys: impl FnOnce(&mut Self) -> Result<()>) -> Result<Amount> {
        let before = self.held(0)?;
        self.order_open()?;
        self.later(500);
        buys(self)?;
        self.later(500);
        self.order_over()?;
        self.refill()?;
        self.held(0)?.minus(before)
    }
}

#[test]
fn a_buy_below_the_trigger_is_not_made_up_for() -> Result<()> {
    let mut r = Room::known(|_| {})?;
    // Without an open order 100 U in 3 seconds is no signal.
    assert_eq!(r.buys(0, "100")?, "未首次跨线");
    r.later(10_000);
    let bought = r.while_open(|r| {
        r.buys(0, "100")?;
        Ok(())
    })?;
    assert_eq!(bought, ZERO);
    assert!(r.missed(0)?.is_empty());
    Ok(())
}

#[test]
fn independent_wallets_need_the_trigger_as_well() -> Result<()> {
    let mut r = Room::known(|r| r.copy_mode = CopyMode::Independent)?;
    let bought = r.while_open(|r| {
        r.buys(0, "100")?;
        Ok(())
    })?;
    assert_eq!(bought, ZERO);
    Ok(())
}

#[test]
fn a_buy_that_meets_the_trigger_is_made_up_for() -> Result<()> {
    let mut r = Room::known(|_| {})?;
    let bought = r.while_open(|r| {
        assert_eq!(r.buys(0, "600")?, "冻结");
        Ok(())
    })?;
    // 5 % of 1200 shares.
    assert_eq!(bought, a("60"));
    // Once, however often the book moves.
    assert!(r.refill()?.is_none());
    Ok(())
}

#[test]
fn several_buys_meet_the_trigger_together() -> Result<()> {
    let mut r = Room::known(|_| {})?;
    let bought = r.while_open(|r| {
        assert_eq!(r.buys(0, "300")?, "未首次跨线");
        r.later(1000);
        assert_eq!(r.buys(0, "300")?, "冻结");
        Ok(())
    })?;
    assert_eq!(bought, a("60"));
    Ok(())
}

#[test]
fn a_buy_during_the_order_counts_towards_the_trigger_afterwards() -> Result<()> {
    let mut r = Room::known(|_| {})?;
    let bought = r.while_open(|r| {
        assert_eq!(r.buys(0, "300")?, "未首次跨线");
        Ok(())
    })?;
    assert_eq!(bought, ZERO);
    r.later(500);
    // 600 U within 3 seconds.
    assert_eq!(r.buys(0, "300")?, "BUY");
    assert_eq!(r.held(0)?, a("60"));
    Ok(())
}

#[test]
fn what_was_made_up_for_is_not_counted_again() -> Result<()> {
    let mut r = Room::known(|_| {})?;
    // Below the trigger and long ago: never to be followed.
    assert_eq!(r.buys(0, "200")?, "未首次跨线");
    r.later(10_000);
    let bought = r.while_open(|r| {
        assert_eq!(r.buys(0, "300")?, "未首次跨线");
        r.later(1500);
        assert_eq!(r.buys(0, "300")?, "冻结");
        Ok(())
    })?;
    assert_eq!(bought, a("60"));
    r.later(1500);
    // The first 300 U have left the window, the second 300 U and these make a new signal. Only
    // these are new.
    assert_eq!(r.buys(0, "300")?, "BUY");
    assert_eq!(r.held(0)?, a("90"));
    Ok(())
}

#[test]
fn one_of_two_needed_wallets_is_not_enough() -> Result<()> {
    let mut r = Room::known(|r| {
        r.copy_mode = CopyMode::Quorum;
        r.confirmations = Some(2);
    })?;
    let bought = r.while_open(|r| {
        assert_eq!(r.buys(0, "600")?, "等待同向确认");
        Ok(())
    })?;
    assert_eq!(bought, ZERO);
    Ok(())
}

#[test]
fn two_wallets_that_agree_during_the_order_are_enough() -> Result<()> {
    let mut r = Room::known(|r| {
        r.copy_mode = CopyMode::Quorum;
        r.confirmations = Some(2);
    })?;
    let bought = r.while_open(|r| {
        assert_eq!(r.buys(1, "600")?, "等待同向确认");
        assert_eq!(r.buys(0, "600")?, "冻结");
        Ok(())
    })?;
    assert_eq!(bought, a("60"));
    Ok(())
}

#[test]
fn the_wallet_we_hold_with_needs_no_second_vote() -> Result<()> {
    let mut r = Room::known(|r| {
        r.copy_mode = CopyMode::Quorum;
        r.confirmations = Some(2);
        r.instant_follow = true;
    })?;
    assert_eq!(r.buys(1, "600")?, "等待同向确认");
    assert_eq!(r.buys(0, "600")?, "BUY");
    r.later(5000);
    let bought = r.while_open(|r| {
        assert_eq!(r.buys(0, "600")?, "冻结");
        Ok(())
    })?;
    assert_eq!(bought, a("60"));
    Ok(())
}

#[test]
fn a_buy_on_top_of_our_own_open_buy_waits_for_its_result() -> Result<()> {
    // With that buy through we hold the side with this trader, and nobody else has to agree.
    // Without it a second wallet is still needed.
    for (filled, held) in [(true, a("60")), (false, ZERO)] {
        let mut r = Room::known(|r| {
            r.copy_mode = CopyMode::Quorum;
            r.confirmations = Some(2);
        })?;
        r.order_open_in(None, Some(0))?;
        r.later(500);
        assert_eq!(r.buys(0, "600")?, "冻结");
        assert_eq!(r.missed(0)?.len(), 1);
        r.later(500);
        if filled {
            r.order_filled()?;
        } else {
            r.order_over()?;
        }
        r.refill()?;
        assert_eq!(r.held(0)?, held);
        // Struck off for good, unless a part of it was bought.
        assert_eq!(r.missed(0)?.is_empty(), !filled);
    }
    Ok(())
}

#[test]
fn the_entry_rules_are_asked_again_before_the_refill() -> Result<()> {
    type Set = fn(&mut Risk);
    let cases: [(&str, Set, Set, bool); 7] = [
        (
            "被动买入关掉",
            |r| r.follow_maker_buys = true,
            |r| r.follow_maker_buys = false,
            true,
        ),
        ("门槛调高", |_| {}, |r| r.trigger = Some(a("700")), false),
        ("窗口缩短", |_| {}, |r| r.window_ms = Some(1000), false),
        (
            "关掉即时跟单",
            |r| {
                r.instant_follow = true;
                r.trigger = Some(a("700"));
            },
            |r| r.instant_follow = false,
            false,
        ),
        (
            "改成两个钱包同向",
            |_| {},
            |r| {
                r.copy_mode = CopyMode::Quorum;
                r.confirmations = Some(2);
            },
            false,
        ),
        (
            "关掉净持仓连续加仓",
            |_| {},
            |r| r.net_continuous_add = false,
            false,
        ),
        (
            "关掉自动补单",
            |_| {},
            |r| r.auto_sync_in_flight = false,
            false,
        ),
    ];
    for (name, before, after, passive) in cases {
        for change in [false, true] {
            let mut r = Room::known(before)?;
            r.order_open()?;
            r.later(500);
            let got = if passive {
                r.rests(0, "600")?
            } else {
                r.buys(0, "600")?
            };
            assert_eq!(got, "冻结", "{name}");
            r.later(500);
            if change {
                r.set(after)?;
            }
            r.order_over()?;
            r.refill()?;
            let want = if change { ZERO } else { a("60") };
            assert_eq!(r.held(0)?, want, "{name}，改了设置：{change}");
        }
    }
    Ok(())
}

#[test]
fn a_smaller_chase_or_top_price_holds_for_the_refill_too() -> Result<()> {
    // Seen at 0.50 with a chase of 0.01: up to 0.51.
    for (name, change, bought) in [
        ("没改", None, true),
        (
            "追价改成 0",
            Some(WalletRule {
                chase: Some(ZERO),
                ..Default::default()
            }),
            false,
        ),
        (
            "最高买价改成 0.50",
            Some(WalletRule {
                max_price: Some(a("0.50")),
                ..Default::default()
            }),
            false,
        ),
        // More room than the buy had when it came is not used.
        (
            "追价改大",
            Some(WalletRule {
                chase: Some(a("0.05")),
                ..Default::default()
            }),
            true,
        ),
    ] {
        let mut r = Room::known(|_| {})?;
        r.order_open()?;
        r.later(500);
        assert_eq!(r.buys(0, "600")?, "冻结");
        r.later(500);
        let (who, t) = (r.who[0].clone(), r.t);
        db::write(&mut r.c, |c| risk::set_wallet_rule(c, &who, change, t))?;
        r.order_over()?;
        r.ask = "0.52";
        r.refill()?;
        assert_eq!(r.held(0)?, ZERO, "{name}：0.52 太贵");
        r.ask = "0.51";
        r.refill()?;
        assert_eq!(r.held(0)? > ZERO, bought, "{name}");
    }
    Ok(())
}

#[test]
fn a_refill_on_its_own_comes_within_15_seconds() -> Result<()> {
    // Taking missed buys along with the next one has a time limit of its own.
    for (catchup, age, bought) in [
        (0, 14_000, true),
        (0, 17_000, false),
        (30_000, 14_000, true),
        (30_000, 17_000, false),
        (5_000, 4_000, true),
        (5_000, 6_000, false),
    ] {
        let mut r = Room::known(|r| {
            r.catchup_enabled = catchup > 0;
            r.catchup_max_age_ms = catchup;
        })?;
        r.order_open()?;
        assert_eq!(r.buys(0, "600")?, "冻结");
        r.later(age);
        r.order_over()?;
        r.refill()?;
        assert_eq!(r.held(0)? > ZERO, bought, "补齐 {catchup}，{age} 毫秒后");
    }
    // A later one does not take an older one along either.
    for catchup in [false, true] {
        let mut r = Room::known(|r| {
            r.instant_follow = true;
            r.catchup_enabled = catchup;
        })?;
        r.order_open()?;
        assert_eq!(r.buys(0, "600")?, "冻结");
        r.later(8_000);
        assert_eq!(r.buys(0, "200")?, "冻结");
        assert_eq!(r.missed(0)?.len(), 2);
        r.later(8_000);
        r.order_over()?;
        r.refill()?;
        assert_eq!(r.held(0)?, a("20"), "补齐 {catchup}");
    }
    Ok(())
}

/// Buys that an open order holds up one after another share a note. What it says has to hold
/// for each of them.
#[test]
fn a_note_for_several_buys_lets_through_what_holds_for_each() -> Result<()> {
    let first = BuySignal {
        vwap: a("0.50"),
        cash: a("900"),
        window_ms: 3000,
        votes: 1,
        passive: false,
    };
    let second = BuySignal {
        vwap: a("0.48"),
        cash: a("500"),
        window_ms: 2000,
        ..first.clone()
    };
    let both = BuySignal {
        vwap: a("0.48"),
        cash: a("500"),
        ..first.clone()
    };
    let agreed = BuySignal {
        votes: 2,
        ..first.clone()
    };
    let passive = BuySignal {
        passive: true,
        ..first.clone()
    };
    let (first, second) = (Some(first), Some(second));
    for (one, other, notes) in [
        (&first, &second, vec![Some(both)]),
        (&first, &Some(agreed), vec![]),
        (&first, &Some(passive), vec![]),
        // Of an older version.
        (&first, &None, vec![]),
        (&None, &None, vec![None]),
    ] {
        for (a1, b1) in [(one, other), (other, one)] {
            let mut st = NetTrackState::new("5448742", "0x1", U, 1_000);
            for (id, signal) in [("a", a1), ("b", b1)] {
                st.push_gap(GapLot {
                    source_fill_id: id.into(),
                    created_ms: 1_000,
                    max_price: a("0.51"),
                    remaining_shares: a("10"),
                    round_id: st.round_id,
                    reason: "同市场有在途订单".into(),
                    target_qty_at_miss: a("100"),
                    signal: signal.clone(),
                });
            }
            assert_eq!(st.total_gap_shares()?, a("20"));
            let got: Vec<_> = st.pending_gaps.into_iter().map(|g| g.signal).collect();
            // Where nothing holds for both they are noted apart.
            let want = if notes.is_empty() {
                vec![a1.clone(), b1.clone()]
            } else {
                notes.clone()
            };
            assert_eq!(got, want);
        }
    }
    Ok(())
}

/// Block times have whole seconds, so that an active and a passive buy can share one.
#[test]
fn a_passive_part_within_the_same_second_is_noted() -> Result<()> {
    for (change, held) in [(false, "60"), (true, "0")] {
        let mut r = Room::known(|r| r.follow_maker_buys = true)?;
        r.order_open()?;
        assert_eq!(r.buys(0, "300")?, "未首次跨线");
        assert_eq!(r.rests(0, "300")?, "冻结");
        if change {
            r.set(|r| r.follow_maker_buys = false)?;
        }
        r.order_over()?;
        r.refill()?;
        assert_eq!(r.held(0)?, a(held), "关掉被动 {change}");
    }
    Ok(())
}

/// A buy that waits for a better price keeps what it came by, for the order it becomes in
/// the end and for the note if it becomes none.
#[test]
fn a_buy_that_waits_for_its_price_keeps_its_signal() -> Result<()> {
    let came = BuySignal {
        vwap: a("0.5"),
        cash: a("600"),
        window_ms: 3000,
        votes: 1,
        passive: false,
    };
    for waits in [false, true] {
        for reached in [true, false] {
            let mut r = Room::known(|r| {
                r.limit_wait_ms = 500;
                r.catchup_enabled = true;
            })?;
            let had = r.last_order()?.hash;
            r.ask = if waits { "0.55" } else { "0.50" };
            let got = r.buys(0, "600")?;
            assert_eq!(got, if waits { "等待限价回落" } else { "BUY" });
            r.later(200);
            if waits && reached {
                r.offers("0.51")?;
            } else if waits {
                r.later(400);
                r.offers("0.55")?;
            }
            let last = r.last_order()?;
            if waits && !reached {
                assert_eq!(last.hash, had, "no order");
                let missed = r.missed(0)?;
                assert_eq!(missed.len(), 1);
                assert_eq!(missed[0].signal.as_ref(), Some(&came));
            } else {
                assert_ne!(last.hash, had);
                assert_eq!(last.signal.as_ref(), Some(&came), "等 {waits}");
                assert!(r.missed(0)?.is_empty());
            }
        }
    }
    Ok(())
}

/// The same for an order that is made once more after it got nothing (in paper mode).
#[test]
fn an_order_that_is_made_once_more_keeps_its_signal() -> Result<()> {
    let mut r = Room::known(|r| {
        r.limit_wait_ms = 500;
        r.requote_on_zero_fill = true;
    })?;
    let f = Fill {
        id: "56:again:1".into(),
        hash: keccak("again"),
        tx: keccak("again-tx"),
        block: 5000,
        index: 1,
        time: r.t,
        market: r.m.id.clone(),
        wallet: r.who[0].clone(),
        taker: true,
        side: Buy,
        dir: U,
        cash: a("600"),
        qty: a("1200"),
        fee: ZERO,
        fee_in_cash: false,
    };
    r.book_age = 5000;
    assert_eq!(r.play(&f)?, "盘口过期");
    r.book_age = 0;
    let came = BuySignal {
        vwap: a("0.5"),
        cash: a("600"),
        window_ms: 3000,
        votes: 1,
        passive: false,
    };
    let q = orders::quote(&r.m, &r.book(), U, Buy, a("30"), a("0.51"))?;
    let mut i = Intent::plan(&f, 91, a("30"), a("0.51"), a("0.5"), q);
    i.signal = Some(came.clone());
    assert!(db::write(&mut r.c, |c| i.reserve(c))?);
    r.open = Some(i.hash.clone());
    r.order_over()?;
    let (cfg, m, t) = (r.cfg.clone(), r.m.clone(), r.t);
    assert!(db::write(&mut r.c, |c| {
        engine::enqueue_zero_fill_requote(
            c, &cfg, &m, &f, f.cash, f.qty, came.vwap, t, t, "EXPIRED",
        )
    })?);
    r.later(100);
    r.e.mark_waits_dirty();
    r.offers("0.50")?;
    let last = r.last_order()?;
    assert_eq!((last.requote_attempt, last.signal), (1, Some(came)));
    Ok(())
}

/// A sale of the trader is known before the ledger has it. The refill waits for one that is
/// on its way, but not over an older one that a slower node sends again.
#[test]
fn a_refill_waits_for_a_sale_on_its_way() -> Result<()> {
    for again in [false, true] {
        let mut r = Room::known(|_| {})?;
        // The last fill in the ledger is that sale.
        let sold = (1000 + r.n, r.n);
        r.order_open()?;
        r.later(500);
        if !again {
            r.sale_seen((sold.0 + 1, 0));
        }
        r.later(500);
        assert_eq!(r.buys(0, "600")?, "冻结");
        r.later(500);
        if again {
            r.sale_seen(sold);
        }
        r.order_over()?;
        r.refill()?;
        let want = if again { a("60") } else { ZERO };
        assert_eq!(r.held(0)?, want, "旧的又送来一次 {again}");
    }
    Ok(())
}

#[test]
fn an_order_in_another_market_is_no_way_around_the_rules_either() -> Result<()> {
    for (cash, quorum, bought) in [
        ("100", false, ZERO),
        ("600", false, a("60")),
        ("600", true, ZERO),
    ] {
        let mut r = Room::known(|r| {
            if quorum {
                r.copy_mode = CopyMode::Quorum;
                r.confirmations = Some(2);
            }
        })?;
        r.order_open_in(Some("5448743"), None)?;
        r.later(500);
        r.buys(0, cash)?;
        r.later(500);
        r.order_over()?;
        r.refill()?;
        assert_eq!(r.held(0)?, bought, "{cash} U，两个钱包 {quorum}");
    }
    Ok(())
}

#[test]
fn a_buy_that_other_rules_turn_away_is_not_made_up_for() -> Result<()> {
    // Too old on arrival.
    let mut r = Room::known(|_| {})?;
    r.order_open()?;
    let late = r.t - 4000;
    let qty = a("1200");
    let f = Fill {
        id: "56:late:1".into(),
        hash: keccak("late"),
        tx: keccak("late-tx"),
        block: 5000,
        index: 1,
        time: late,
        market: r.m.id.clone(),
        wallet: r.who[0].clone(),
        taker: true,
        side: Buy,
        dir: U,
        cash: a("600"),
        qty,
        fee: ZERO,
        fee_in_cash: false,
    };
    assert_eq!(r.play(&f)?, "买入信号过期");
    r.later(500);
    r.order_over()?;
    r.refill()?;
    assert_eq!(r.held(0)?, ZERO);

    // Holds the other side as well.
    let mut r = Room::known(|_| {})?;
    assert_eq!(r.fill(0, D, Buy, a("50"), a("100"))?, "未首次跨线");
    r.later(5000);
    let bought = r.while_open(|r| {
        assert_eq!(r.buys(0, "600")?, "目标双边持仓");
        Ok(())
    })?;
    assert_eq!(bought, ZERO);

    // A passive buy, with passive buys off.
    let mut r = Room::known(|_| {})?;
    let bought = r.while_open(|r| {
        assert_eq!(r.rests(0, "600")?, "被动买入");
        Ok(())
    })?;
    assert_eq!(bought, ZERO);
    Ok(())
}

#[test]
fn a_buy_noted_by_an_older_version_is_left_alone() -> Result<()> {
    let mut r = Room::known(|_| {})?;
    r.order_open()?;
    r.later(500);
    assert_eq!(r.buys(0, "600")?, "冻结");
    // As it was written before the entry rules were asked.
    let key = NetTrackState::key(&r.m.id, &r.who[0], U);
    let mut st: serde_json::Value = db::get(&r.c, &key)?.unwrap();
    let lots = st["pending_gaps"].as_array_mut().unwrap();
    assert_eq!(lots.len(), 1);
    lots[0].as_object_mut().unwrap().remove("signal").unwrap();
    db::write(&mut r.c, |c| db::put(c, &key, &st))?;
    r.order_over()?;
    r.refill()?;
    assert_eq!(r.held(0)?, ZERO);
    Ok(())
}

#[test]
fn without_a_refill_an_open_order_changes_nothing_else() -> Result<()> {
    // Nothing will be made up for, so the buys during the order leave no trace: the wave that
    // follows is judged on its own, as before.
    let mut r = Room::known(|r| r.auto_sync_in_flight = false)?;
    r.order_open()?;
    r.later(100);
    assert_eq!(r.buys(0, "600")?, "冻结");
    r.later(100);
    r.order_over()?;
    assert!(r.refill()?.is_none());
    assert_eq!(r.buys(0, "600")?, "BUY");
    Ok(())
}

#[test]
fn a_buy_takes_only_those_missed_along_that_the_rules_still_allow() -> Result<()> {
    // Missed because an order was open, or because the order book was too old.
    for order in [true, false] {
        for (change, held) in [(false, "80"), (true, "20")] {
            let mut r = Room::known(|r| {
                r.catchup_enabled = true;
                r.instant_follow = true;
                r.follow_maker_buys = true;
            })?;
            if order {
                r.order_open()?;
                assert_eq!(r.rests(0, "600")?, "冻结");
                r.order_over()?;
            } else {
                r.book_age = 5000;
                assert_eq!(r.rests(0, "600")?, "盘口过期");
                r.book_age = 0;
            }
            assert_eq!(r.missed(0)?.len(), 1);
            if change {
                r.set(|r| r.follow_maker_buys = false)?;
            }
            r.later(500);
            assert_eq!(r.buys(0, "200")?, "BUY");
            assert_eq!(r.held(0)?, a(held), "在途 {order}，关掉被动 {change}");
            // Struck off, not left for the buy after that.
            assert!(r.missed(0)?.is_empty(), "{:?}", r.missed(0)?);
            r.later(500);
            assert_eq!(r.buys(0, "200")?, "BUY");
            assert_eq!(r.held(0)?, a(held).plus(a("20"))?);
        }
    }
    Ok(())
}

#[test]
fn a_missed_buy_is_not_taken_along_above_the_smaller_chase() -> Result<()> {
    for (chase, held) in [("0.01", "80"), ("0", "20")] {
        let mut r = Room::known(|r| {
            r.catchup_enabled = true;
            r.instant_follow = true;
        })?;
        r.order_open()?;
        // Seen at 0.50.
        assert_eq!(r.buys(0, "600")?, "冻结");
        r.order_over()?;
        let (who, t) = (r.who[0].clone(), r.t);
        let rule = WalletRule {
            chase: Some(a(chase)),
            ..Default::default()
        };
        db::write(&mut r.c, |c| risk::set_wallet_rule(c, &who, Some(rule), t))?;
        r.later(500);
        // The next one is at 0.51, and so is the best offer.
        r.ask = "0.51";
        assert_eq!(r.fill(0, U, Buy, a("204"), a("400"))?, "BUY");
        assert_eq!(r.held(0)?, a(held), "追价 {chase}");
    }
    Ok(())
}

#[test]
fn passive_and_active_buys_are_noted_apart() -> Result<()> {
    for (change, held) in [(false, "90"), (true, "60")] {
        let mut r = Room::known(|r| {
            r.instant_follow = true;
            r.follow_maker_buys = true;
        })?;
        r.order_open()?;
        for _ in 0..3 {
            r.later(100);
            assert_eq!(r.buys(0, "200")?, "冻结");
            r.later(100);
            assert_eq!(r.rests(0, "100")?, "冻结");
        }
        assert_eq!(r.missed(0)?.len(), 2);
        if change {
            r.set(|r| r.follow_maker_buys = false)?;
        }
        r.order_over()?;
        r.refill()?;
        assert_eq!(r.held(0)?, a(held));
    }
    Ok(())
}
