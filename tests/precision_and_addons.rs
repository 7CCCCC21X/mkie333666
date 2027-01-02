//! Offline regression tests for the live-trade execution & diagnostics upgrade:
//! 1. Exact tick-price wei-truncation recovery (`5366076` / `5365692` / `5366161`) without
//!    ever rounding genuine sub-tick averages upward.
//! 2. Configurable dynamic shrink floor down to 10% (`min_fill_ratio` 0.10..=1.00) on `5366161`
//!    (`22.5 / 50 U = 45%`) while preserving exchange `min_value`/`min_qty` floors.
//! 3. Opt-in same-wallet consecutive add-ons (`max_adds`, global & per-wallet), risk caps,
//!    permanent rebate-window closure on stacked legs, and exact proportional exits.
//! 4. Safe bounded zero-fill re-quote (`enqueue_zero_fill_requote` + `on_book_update`):
//!    strictly terminal zero-fill `EXPIRED`/`CANCELLED` only, max 1 attempt, live toggle cancel.
//! 5. Decision-to-intent terminal linkage (`terminal_reason_cn`, `submit_book`, `exec_timing`)
//!    and automatic per-market missed summary in both Telegram `/missed` and Web Console Review.

use anyhow::Result;
use predict_cluster::{
    check,
    config::{Config, Watchlist, read_json},
    db,
    engine::{self, Engine, Observation},
    orders::{self, ExecTiming, Intent, Portfolio, Receipt, Status, SubmitBook},
    protocol::{Book, Direction, Fill, Market, Side, keccak},
    replay::Simulation,
    report, review,
    risk::{self, Risk, WalletRule},
    units::{Amount, ONE, ZERO, exact_tick_vwap, short},
};
use rusqlite::{Connection, params};
use std::path::Path;

fn a(s: &str) -> Amount {
    s.parse().expect("valid decimal amount")
}

fn status_str(status: Status) -> &'static str {
    match status {
        Status::Unknown => "UNKNOWN",
        Status::Pending => "PENDING",
        Status::Filled => "FILLED",
        Status::PartialCancelled => "PARTIAL_CANCELLED",
        Status::Cancelled => "CANCELLED",
        Status::Failed => "FAILED",
    }
}

fn fixture_market(id: &str) -> Result<Market> {
    let mut m = read_json::<Simulation>("simulation.json")?.market(Path::new("fixtures"))?;
    m.id = id.to_owned();
    m.valid_until = m.end;
    Ok(m)
}

fn book_with_asks(time: i64, up_asks: &[(&str, &str)], up_bids: &[(&str, &str)]) -> Book {
    Book {
        time,
        asks: up_asks.iter().map(|(p, q)| (a(p), a(q))).collect(),
        bids: up_bids.iter().map(|(p, q)| (a(p), a(q))).collect(),
    }
}

#[allow(clippy::too_many_arguments)]
fn mk_fill(
    m: &Market,
    wallet: &str,
    seq: u64,
    dir: Direction,
    side: Side,
    cash: Amount,
    qty: Amount,
    time: i64,
) -> Fill {
    let tx = keccak(format!("prec-addon:{}:{seq}:{wallet}", m.id));
    Fill {
        id: format!("56:{tx}:{seq}"),
        tx,
        block: 500 + seq,
        index: seq,
        time,
        market: m.id.clone(),
        wallet: wallet.to_owned(),
        dir,
        side,
        taker: true,
        qty,
        cash,
        fee: ZERO,
        fee_in_cash: false,
        hash: keccak(format!("ord:{}:{seq}", m.id)),
    }
}

fn save_risk(c: &Connection, cfg: &Config, r: &Risk) -> Result<()> {
    db::put(c, "risk_file", &Risk::of(cfg))?;
    db::put(c, "risk", r)?;
    Ok(())
}

/// 1. Real live trades `5366076` (0.52 -> 0.53) & `5366161` (0.45 -> 0.46) recover exact tick
///    prices despite 1-wei integer truncation, while genuine sub-tick averages never round up.
#[test]
fn live_wei_truncation_matches_adjacent_tick_and_never_rounds_genuine_subtick() -> Result<()> {
    let mut cfg = Config::load("config.json")?;
    cfg.cash = a("500");
    cfg.chase = a("0.01");
    let w = Watchlist::load("watchlist.json")?;
    let wallet = w.accounts[0].address.clone();

    // Case A: Market 5366076 real fill (`481.48148148148148148 / 925.925925925925925924`) -> 0.52 + 0.01 = 0.53.
    {
        let m = fixture_market("5366076")?;
        let mut c = db::memory()?;
        let t = m.start + 30_000;
        let mut r = Risk::of(&cfg);
        r.capital = a("500");
        r.fixed = a("50");
        r.max_order = a("50");
        r.max_market = a("150");
        r.loss = a("500");
        r.instant_follow = true;
        r.exact_tick_recovery = true;
        save_risk(&c, &cfg, &r)?;
        db::put(&c, "capital", &a("500"))?;

        let e = Engine::new(&cfg, &w);
        let cash = a("481.48148148148148148");
        let qty = a("925.925925925925925924");
        assert_eq!(cash.ratio(ONE, qty)?, a("0.519999999999999999"));
        assert_eq!(exact_tick_vwap(cash, qty, m.tick(), 1)?, a("0.52"));

        // Book has best ask at exact 0.53 — previously rejected because limit was 0.529999999999999999!
        let book = book_with_asks(t, &[("0.53", "500")], &[("0.52", "500")]);
        let fill = mk_fill(&m, &wallet, 1, Direction::U, Side::Buy, cash, qty, t);
        let dec = db::write(&mut c, |tx| {
            e.ingest(
                tx,
                Observation {
                    fill: &fill,
                    market: &m,
                    book: Some(&book),
                    observed: t,
                    now: t,
                    history: false,
                },
                &(),
            )
        })?;
        assert_eq!(
            dec.reason, "BUY",
            "5366076 must match exact 0.53 ask: {dec:?}"
        );
        let hash = dec.intent.expect("intent hash");
        let intent = Intent::by_hash(&c, &hash)?.expect("intent stored");
        assert_eq!(intent.vwap, a("0.52"));
        assert_eq!(intent.limit, a("0.53"));
        let sb = intent.submit_book.expect("pre-submit book captured");
        assert_eq!(sb.best_price, a("0.53"));
        assert_eq!(sb.limit, a("0.53"));
        assert!(sb.depth_cash >= a("50"));
    }

    // Case B: Market 5366161 real boundary (`0.45` - 1 wei, Down side -> UP bid at `0.54` => DOWN ask at `0.46`).
    {
        let m = fixture_market("5366161")?;
        let mut c = db::memory()?;
        let t = m.start + 30_000;
        let mut r = Risk::of(&cfg);
        r.capital = a("500");
        r.fixed = a("50");
        r.max_order = a("50");
        r.max_market = a("150");
        r.loss = a("500");
        r.instant_follow = true;
        r.exact_tick_recovery = true;
        save_risk(&c, &cfg, &r)?;
        db::put(&c, "capital", &a("500"))?;

        let e = Engine::new(&cfg, &w);
        let cash = Amount(a("450").0 - 1); // 449.999999999999999999 -> raw vwap = 0.449999999999999999
        let qty = a("1000");
        assert_eq!(cash.ratio(ONE, qty)?, a("0.449999999999999999"));
        assert_eq!(exact_tick_vwap(cash, qty, m.tick(), 1)?, a("0.45"));

        // DOWN ask = 1 - UP bid = 1 - 0.54 = 0.46.
        let book = book_with_asks(t, &[("0.55", "500")], &[("0.54", "500")]);
        let fill = mk_fill(&m, &wallet, 2, Direction::D, Side::Buy, cash, qty, t);
        let dec = db::write(&mut c, |tx| {
            e.ingest(
                tx,
                Observation {
                    fill: &fill,
                    market: &m,
                    book: Some(&book),
                    observed: t,
                    now: t,
                    history: false,
                },
                &(),
            )
        })?;
        assert_eq!(
            dec.reason, "BUY",
            "5366161 must match exact 0.46 ask: {dec:?}"
        );
    }

    // Case C: Genuine sub-tick fill (`0.51999`, NOT integer wei truncation) MUST STILL BE BLOCKED at 0.53!
    {
        let m = fixture_market("5366077")?;
        let mut c = db::memory()?;
        let t = m.start + 30_000;
        let mut r = Risk::of(&cfg);
        r.capital = a("500");
        r.fixed = a("50");
        r.max_order = a("50");
        r.max_market = a("150");
        r.loss = a("500");
        r.instant_follow = true;
        save_risk(&c, &cfg, &r)?;
        db::put(&c, "capital", &a("500"))?;

        let e = Engine::new(&cfg, &w);
        let cash = a("519.99");
        let qty = a("1000");
        assert_eq!(exact_tick_vwap(cash, qty, m.tick(), 1)?, a("0.51999"));

        let book = book_with_asks(t, &[("0.53", "500")], &[("0.52", "500")]);
        let fill = mk_fill(&m, &wallet, 3, Direction::U, Side::Buy, cash, qty, t);
        let dec = db::write(&mut c, |tx| {
            e.ingest(
                tx,
                Observation {
                    fill: &fill,
                    market: &m,
                    book: Some(&book),
                    observed: t,
                    now: t,
                    history: false,
                },
                &(),
            )
        })?;
        assert_eq!(dec.reason, "深度、限价或起订量", "{dec:?}");
        assert!(
            dec.note.as_deref().is_some_and(|n| n.contains("仅差 1 档")),
            "expected 1-tick diagnostic hint: {:?}",
            dec.note
        );
    }
    Ok(())
}

/// 2. Configurable dynamic shrink floor (`0.10..=1.00`) on `5366161` (`22.5 / 50 U = 45%`).
#[test]
fn dynamic_shrink_floor_supports_40pct_and_30pct_while_preserving_min_value_and_bounds()
-> Result<()> {
    let mut cfg = Config::load("config.json")?;
    cfg.cash = a("500");
    cfg.chase = a("0.01");
    let w = Watchlist::load("watchlist.json")?;
    let wallet = w.accounts[0].address.clone();

    // Validation bounds: 0.10 valid, 0.09 / 0.05 invalid.
    let mut r_check = Risk::of(&cfg);
    r_check.dynamic_shrink = true;
    r_check.min_fill_ratio = a("0.1");
    assert!(r_check.problems().is_empty(), "{:?}", r_check.problems());
    r_check.min_fill_ratio = a("0.09");
    assert!(!r_check.problems().is_empty());

    // Helper: try buying 50 U when book has only 22.5 U (50 shares @ 0.45) inside limit 0.46.
    let run_case = |min_ratio: &str, ask_qty: &str| -> Result<(&'static str, Option<Intent>)> {
        let m = fixture_market("5366161")?;
        let mut c = db::memory()?;
        let t = m.start + 30_000;
        let mut r = Risk::of(&cfg);
        r.capital = a("500");
        r.fixed = a("50");
        r.max_order = a("50");
        r.max_market = a("150");
        r.loss = a("500");
        r.instant_follow = true;
        r.dynamic_shrink = true;
        r.min_fill_ratio = a(min_ratio);
        save_risk(&c, &cfg, &r)?;
        db::put(&c, "capital", &a("500"))?;

        let e = Engine::new(&cfg, &w);
        // UP asks @ 0.45 with `ask_qty` shares (50 shares = 22.5 U = 45% of 50 U budget).
        let book = book_with_asks(t, &[("0.45", ask_qty), ("0.50", "500")], &[("0.44", "500")]);
        let fill = mk_fill(
            &m,
            &wallet,
            1,
            Direction::U,
            Side::Buy,
            a("450"),
            a("1000"),
            t,
        );
        let dec = db::write(&mut c, |tx| {
            e.ingest(
                tx,
                Observation {
                    fill: &fill,
                    market: &m,
                    book: Some(&book),
                    observed: t,
                    now: t,
                    history: false,
                },
                &(),
            )
        })?;
        let intent = match &dec.intent {
            Some(h) => Intent::by_hash(&c, h)?,
            None => None,
        };
        Ok((dec.reason, intent))
    };

    // 45% coverage: blocked at 50%, accepted at 40% and 30%.
    let (reason50, i50) = run_case("0.5", "50")?;
    assert_eq!(reason50, "深度、限价或起订量");
    assert!(i50.is_none());

    let (reason40, i40) = run_case("0.4", "50")?;
    assert_eq!(reason40, "BUY");
    let i40 = i40.expect("40% shrink intent");
    assert!(i40.shrunk);
    assert_eq!(i40.requested, a("22.5"));
    assert_eq!(i40.filled.cash, a("22.5"));

    let (reason30, i30) = run_case("0.3", "50")?;
    assert_eq!(reason30, "BUY");
    assert!(i30.expect("30% shrink intent").shrunk);

    // Hard exchange floor: even at min_fill_ratio = 0.10, 0.45 U (< min_value = 1 U) MUST be blocked!
    let (reason_tiny, i_tiny) = run_case("0.1", "1")?;
    assert_eq!(reason_tiny, "深度、限价或起订量");
    assert!(i_tiny.is_none());
    Ok(())
}

/// 3. Opt-in same-wallet consecutive add-ons (`max_adds`), per-wallet override, risk caps,
///    rebate window closure, and exact proportional exit math.
#[test]
fn same_wallet_addons_respect_caps_override_and_exact_proportional_exit() -> Result<()> {
    let mut cfg = Config::load("config.json")?;
    cfg.cash = a("500");
    cfg.chase = a("0.02");
    cfg.book_age = 30_000;
    let w = Watchlist::load("watchlist.json")?;
    let wallet = w.accounts[0].address.clone();
    let mut m = fixture_market("5366161")?;
    m.fee_rate_bps = 0; // clean zero-fee share arithmetic for exact proportional exit check
    let t = m.start + 30_000;
    let book = book_with_asks(t, &[("0.50", "5000")], &[("0.49", "5000")]);

    // A) Default max_adds = 0 blocks second same-direction fill (live 22:43:47 + 22:43:58).
    {
        let mut c = db::memory()?;
        let mut r = Risk::of(&cfg);
        r.capital = a("500");
        r.fixed = a("50");
        r.max_order = a("50");
        r.max_market = a("200");
        r.max_markets = 1;
        r.loss = a("500");
        r.instant_follow = true;
        save_risk(&c, &cfg, &r)?;
        db::put(&c, "capital", &a("500"))?;
        let e = Engine::new(&cfg, &w);

        let f1 = mk_fill(
            &m,
            &wallet,
            1,
            Direction::U,
            Side::Buy,
            a("250"),
            a("500"),
            t,
        );
        let d1 = db::write(&mut c, |tx| {
            e.ingest(
                tx,
                Observation {
                    fill: &f1,
                    market: &m,
                    book: Some(&book),
                    observed: t,
                    now: t,
                    history: false,
                },
                &(),
            )
        })?;
        assert_eq!(d1.reason, "BUY");

        let f2 = mk_fill(
            &m,
            &wallet,
            2,
            Direction::U,
            Side::Buy,
            a("250"),
            a("500"),
            t + 1_000,
        );
        let d2 = db::write(&mut c, |tx| {
            e.ingest(
                tx,
                Observation {
                    fill: &f2,
                    market: &m,
                    book: Some(&book),
                    observed: t + 1_000,
                    now: t + 1_000,
                    history: false,
                },
                &(),
            )
        })?;
        assert_eq!(d2.reason, "集群去重或反手次数已满");
        assert!(
            d2.note
                .as_deref()
                .is_some_and(|n| n.contains("未开启同地址连续加仓"))
        );
    }

    // B) Global max_adds = 2 allows 1 initial open + 2 add-ons (even with max_markets = 1),
    //    closes rebate window permanently, blocks 3rd add-on, and sells exact 50% on target 50% exit.
    {
        let mut c = db::memory()?;
        let mut r = Risk::of(&cfg);
        r.capital = a("500");
        r.fixed = a("50");
        r.max_order = a("50");
        r.max_market = a("200");
        r.max_markets = 1;
        r.loss = a("500");
        r.instant_follow = true;
        r.max_adds = 2;
        save_risk(&c, &cfg, &r)?;
        db::put(&c, "capital", &a("500"))?;
        let e = Engine::new(&cfg, &w);

        // Open (100 shares, target 500)
        let f1 = mk_fill(
            &m,
            &wallet,
            1,
            Direction::U,
            Side::Buy,
            a("250"),
            a("500"),
            t,
        );
        let d1 = db::write(&mut c, |tx| {
            e.ingest(
                tx,
                Observation {
                    fill: &f1,
                    market: &m,
                    book: Some(&book),
                    observed: t,
                    now: t,
                    history: false,
                },
                &(),
            )
        })?;
        assert_eq!(d1.reason, "BUY");
        let i1 = Intent::by_hash(&c, d1.intent.as_deref().unwrap())?.unwrap();
        assert!(!i1.is_add);

        // Add-on #1 (+100 shares -> total 200, target 1000)
        let f2 = mk_fill(
            &m,
            &wallet,
            2,
            Direction::U,
            Side::Buy,
            a("250"),
            a("500"),
            t + 1_000,
        );
        let d2 = db::write(&mut c, |tx| {
            e.ingest(
                tx,
                Observation {
                    fill: &f2,
                    market: &m,
                    book: Some(&book),
                    observed: t + 1_000,
                    now: t + 1_000,
                    history: false,
                },
                &(),
            )
        })?;
        assert_eq!(d2.reason, "BUY", "add-on #1 failed: {d2:?}");
        let i2 = Intent::by_hash(&c, d2.intent.as_deref().unwrap())?.unwrap();
        assert!(i2.is_add);

        let pf = Portfolio::load(&c, &cfg, t + 1_000)?;
        let pos = &pf.positions[&m.id];
        assert_eq!(pos.opens, 1);
        assert_eq!(pos.adds, 1);
        assert_eq!(pos.qty, a("200"));
        assert_eq!(pos.spent, a("100"));
        assert_eq!(
            pos.rebate_checked_height,
            u64::MAX,
            "stacked leg must close rebate window"
        );

        // Add-on #2 (+100 shares -> total 300, target 1500)
        let f3 = mk_fill(
            &m,
            &wallet,
            3,
            Direction::U,
            Side::Buy,
            a("250"),
            a("500"),
            t + 2_000,
        );
        let d3 = db::write(&mut c, |tx| {
            e.ingest(
                tx,
                Observation {
                    fill: &f3,
                    market: &m,
                    book: Some(&book),
                    observed: t + 2_000,
                    now: t + 2_000,
                    history: false,
                },
                &(),
            )
        })?;
        assert_eq!(d3.reason, "BUY", "add-on #2 failed: {d3:?}");
        let pf = Portfolio::load(&c, &cfg, t + 2_000)?;
        assert_eq!(pf.positions[&m.id].adds, 2);
        assert_eq!(pf.positions[&m.id].qty, a("300"));
        assert_eq!(pf.positions[&m.id].spent, a("150"));

        // Add-on #3 exceeds max_adds = 2 -> blocked!
        let f4 = mk_fill(
            &m,
            &wallet,
            4,
            Direction::U,
            Side::Buy,
            a("250"),
            a("500"),
            t + 3_000,
        );
        let d4 = db::write(&mut c, |tx| {
            e.ingest(
                tx,
                Observation {
                    fill: &f4,
                    market: &m,
                    book: Some(&book),
                    observed: t + 3_000,
                    now: t + 3_000,
                    history: false,
                },
                &(),
            )
        })?;
        assert_eq!(d4.reason, "集群去重或反手次数已满");
        assert!(d4.note.as_deref().is_some_and(|n| n.contains("2 / 2")));

        // Target now holds 2000 shares (f1..f4 = 4 * 500); target sells 50% (1000 of 2000) ->
        // bot sells EXACTLY 150 of 300 stacked shares!
        let s1 = mk_fill(
            &m,
            &wallet,
            5,
            Direction::U,
            Side::Sell,
            a("490"),
            a("1000"),
            t + 4_000,
        );
        let ds1 = db::write(&mut c, |tx| {
            e.ingest(
                tx,
                Observation {
                    fill: &s1,
                    market: &m,
                    book: Some(&book),
                    observed: t + 4_000,
                    now: t + 4_000,
                    history: false,
                },
                &(),
            )
        })?;
        assert_eq!(ds1.reason, "SELL");
        let is1 = Intent::by_hash(&c, ds1.intent.as_deref().unwrap())?.unwrap();
        assert_eq!(
            is1.filled.qty,
            a("150"),
            "50% exit of stacked 300 shares must sell exact 150"
        );
        let pf = Portfolio::load(&c, &cfg, t + 4_000)?;
        assert_eq!(pf.positions[&m.id].qty, a("150"));

        // Target sells remaining 1000 -> full exit resets `adds = 0`.
        let s2 = mk_fill(
            &m,
            &wallet,
            6,
            Direction::U,
            Side::Sell,
            a("490"),
            a("1000"),
            t + 5_000,
        );
        let ds2 = db::write(&mut c, |tx| {
            e.ingest(
                tx,
                Observation {
                    fill: &s2,
                    market: &m,
                    book: Some(&book),
                    observed: t + 5_000,
                    now: t + 5_000,
                    history: false,
                },
                &(),
            )
        })?;
        assert_eq!(ds2.reason, "SELL");
        let pf = Portfolio::load(&c, &cfg, t + 5_000)?;
        assert_eq!(pf.positions[&m.id].qty, ZERO);
        assert_eq!(pf.positions[&m.id].adds, 0);
    }

    // C) Per-wallet WalletRule.max_adds = Some(0) overrides global max_adds = 2;
    //    and global max_market cap still blocks add-ons when spent reaches max_market.
    {
        let mut c = db::memory()?;
        let mut r = Risk::of(&cfg);
        r.capital = a("500");
        r.fixed = a("50");
        r.max_order = a("50");
        r.max_market = a("80"); // room for 1 buy (50), NOT 2 buys (100)!
        r.loss = a("500");
        r.instant_follow = true;
        r.max_adds = 2;
        save_risk(&c, &cfg, &r)?;
        db::put(&c, "capital", &a("500"))?;
        let e = Engine::new(&cfg, &w);

        let f1 = mk_fill(
            &m,
            &wallet,
            1,
            Direction::U,
            Side::Buy,
            a("250"),
            a("500"),
            t,
        );
        let d1 = db::write(&mut c, |tx| {
            e.ingest(
                tx,
                Observation {
                    fill: &f1,
                    market: &m,
                    book: Some(&book),
                    observed: t,
                    now: t,
                    history: false,
                },
                &(),
            )
        })?;
        assert_eq!(d1.reason, "BUY");

        // Blocked by max_market = 80 (50 + 50 > 80) even though max_adds = 2!
        let f2 = mk_fill(
            &m,
            &wallet,
            2,
            Direction::U,
            Side::Buy,
            a("250"),
            a("500"),
            t + 1_000,
        );
        let d2 = db::write(&mut c, |tx| {
            e.ingest(
                tx,
                Observation {
                    fill: &f2,
                    market: &m,
                    book: Some(&book),
                    observed: t + 1_000,
                    now: t + 1_000,
                    history: false,
                },
                &(),
            )
        })?;
        assert_eq!(d2.reason, "单场累计已满", "{d2:?}");

        // Now raise max_market to 200, but set WalletRule.max_adds = Some(0) for this wallet -> blocked!
        r.max_market = a("200");
        save_risk(&c, &cfg, &r)?;
        let rule = WalletRule {
            max_adds: Some(0),
            ..WalletRule::default()
        };
        risk::set_wallet_rule(&c, &wallet, Some(rule), t + 1_500)?;
        let f3 = mk_fill(
            &m,
            &wallet,
            3,
            Direction::U,
            Side::Buy,
            a("250"),
            a("500"),
            t + 2_000,
        );
        let d3 = db::write(&mut c, |tx| {
            e.ingest(
                tx,
                Observation {
                    fill: &f3,
                    market: &m,
                    book: Some(&book),
                    observed: t + 2_000,
                    now: t + 2_000,
                    history: false,
                },
                &(),
            )
        })?;
        assert_eq!(d3.reason, "集群去重或反手次数已满");
        assert!(
            d3.note
                .as_deref()
                .is_some_and(|n| n.contains("未开启同地址连续加仓"))
        );
    }
    Ok(())
}

/// 4. Zero-fill safe bounded re-quote: strict terminal zero-fill guards, max 1 attempt,
///    and live toggle cancellation.
#[test]
fn zero_fill_requote_enforces_strict_safety_guards_and_at_most_once() -> Result<()> {
    let mut cfg = Config::load("config.json")?;
    cfg.cash = a("500");
    cfg.chase = a("0.01");
    let w = Watchlist::load("watchlist.json")?;
    let wallet = w.accounts[0].address.clone();
    let m = fixture_market("5365692")?;
    let t = m.start + 30_000;

    let setup_with_orig_status = |status: Status,
                                  filled_qty: Amount,
                                  requote_on: bool,
                                  wait_ms: u32|
     -> Result<(Connection, Engine, Fill)> {
        let c = db::memory()?;
        let mut r = Risk::of(&cfg);
        r.capital = a("500");
        r.fixed = a("50");
        r.max_order = a("50");
        r.max_market = a("150");
        r.loss = a("500");
        r.instant_follow = true;
        r.limit_wait_ms = wait_ms;
        r.requote_on_zero_fill = requote_on;
        save_risk(&c, &cfg, &r)?;
        db::put(&c, "capital", &a("500"))?;

        // Target holds 1000 UP shares (still valid signal).
        db::put(
            &c,
            &format!("target:{}:{wallet}", m.id),
            &serde_json::json!({"up": "1000", "down": "0", "last": [501, 1], "last_sub": 0}),
        )?;

        let orig_fill = mk_fill(
            &m,
            &wallet,
            1,
            Direction::U,
            Side::Buy,
            a("520"),
            a("1000"),
            t,
        );
        let orig_hash = keccak(format!("orig:{status:?}:{}", filled_qty.0));
        let intent = Intent {
            id: "cluster:5365692:1".into(),
            hash: orig_hash.clone(),
            market: m.id.clone(),
            source: orig_fill.id.clone(),
            leader: wallet.clone(),
            dir: Direction::U,
            side: Side::Buy,
            seq: 1,
            target_qty: a("1000"),
            requested: a("50"),
            limit: a("0.53"),
            vwap: a("0.52"),
            slippage: String::new(),
            expected: orders::Quote::default(),
            status,
            filled: Receipt {
                cash: if filled_qty > ZERO { a("25") } else { ZERO },
                qty: filled_qty,
                fee_asset: ZERO,
            },
            shares: None,
            fee_in_cash: false,
            fee_hold: ZERO,
            sizing: None,
            target_cash: Some(a("520")),
            shrunk: false,
            waited_ms: None,
            pre_buy_shares: ZERO,
            is_add: false,
            requote_attempt: 0,
            terminal_reason: Some("EXPIRED".into()),
            submit_book: None,
            exec_timing: None,
            source_order_hash: None,
            raw_venue_status: None,
            error_code: None,
            error_message: None,
            cancel_source: None,
            same_order_partial: false,
            net_desired_qty: None,
            net_planned_delta: None,
            net_catchup_shares: ZERO,
            net_catchup_lots: Vec::new(),
            chase_refs: Vec::new(),
            ioc: false,
            written_off: None,
            part_by_design: false,
            net_clears_small_accum: false,
            global_ratio: None,
            wallet_ratio: None,
            effective_ratio: None,
            ratio_source: None,
            risk_version_used: 0,
            net_target_before: None,
            net_target_after: None,
            net_our_before: None,
            net_limit_reason: None,
            net_round_id: None,
            signal_time_ms: 0,
            signal: None,
        };
        c.execute(
            "INSERT INTO intents VALUES(?,?,?,?,?,?)",
            params![
                intent.id,
                intent.hash,
                intent.market,
                status_str(status),
                intent.source,
                serde_json::to_string(&intent)?
            ],
        )?;
        c.execute(
            "INSERT INTO decisions VALUES(?,?,?,?,?,?,?,?,0,'BUY',100,40000,NULL,?)",
            params![
                orig_fill.id,
                m.id,
                wallet,
                "BUY",
                "U",
                orig_fill.time,
                t,
                t,
                orig_hash
            ],
        )?;
        Ok((c, Engine::new(&cfg, &w), orig_fill))
    };

    // Refused when requote_on_zero_fill = false (default).
    let (c, _, f) = setup_with_orig_status(Status::Cancelled, ZERO, false, 500)?;
    assert!(!engine::enqueue_zero_fill_requote(
        &c,
        &cfg,
        &m,
        &f,
        a("520"),
        a("1000"),
        a("0.52"),
        t,
        t + 300,
        "EXPIRED"
    )?);

    // Refused when limit_wait_ms = 0.
    let (c, _, f) = setup_with_orig_status(Status::Cancelled, ZERO, true, 0)?;
    assert!(!engine::enqueue_zero_fill_requote(
        &c,
        &cfg,
        &m,
        &f,
        a("520"),
        a("1000"),
        a("0.52"),
        t,
        t + 300,
        "EXPIRED"
    )?);

    // Refused on UNKNOWN, PENDING, PARTIAL_CANCELLED, or non-zero fill!
    for (st, fq) in [
        (Status::Unknown, ZERO),
        (Status::Pending, ZERO),
        (Status::PartialCancelled, a("50")),
        (Status::Cancelled, a("1")),
    ] {
        let (c, _, f) = setup_with_orig_status(st, fq, true, 500)?;
        assert!(
            !engine::enqueue_zero_fill_requote(
                &c,
                &cfg,
                &m,
                &f,
                a("520"),
                a("1000"),
                a("0.52"),
                t,
                t + 300,
                "EXPIRED"
            )?,
            "must NEVER requote status={st:?} filled_qty={fq}"
        );
    }

    // Refused on BOT_CANCELLED / INVALIDATED / NOT_SENT.
    let (c, _, f) = setup_with_orig_status(Status::Cancelled, ZERO, true, 500)?;
    for bad_reason in [
        "BOT_CANCELLED",
        "INVALIDATED",
        "NOT_SENT:400",
        "VOID_BEFORE_SEND",
    ] {
        assert!(
            !engine::enqueue_zero_fill_requote(
                &c,
                &cfg,
                &m,
                &f,
                a("520"),
                a("1000"),
                a("0.52"),
                t,
                t + 300,
                bad_reason
            )?,
            "must refuse {bad_reason}"
        );
    }

    // Accepted on strictly terminal zero-fill EXPIRED, runs ONCE via on_book_update, and refuses a 2nd requote!
    let (mut c, e, f) = setup_with_orig_status(Status::Cancelled, ZERO, true, 500)?;
    let queued = db::write(&mut c, |tx| {
        engine::enqueue_zero_fill_requote(
            tx,
            &cfg,
            &m,
            &f,
            a("520"),
            a("1000"),
            a("0.52"),
            t,
            t + 300,
            "EXPIRED",
        )
    })?;
    assert!(queued);
    e.mark_waits_dirty();

    // Duplicate enqueue while wait is active -> refused!
    let dup = db::write(&mut c, |tx| {
        engine::enqueue_zero_fill_requote(
            tx,
            &cfg,
            &m,
            &f,
            a("520"),
            a("1000"),
            a("0.52"),
            t,
            t + 310,
            "EXPIRED",
        )
    })?;
    assert!(!dup);

    // Fresh fillable book at 0.52 arrives at t + 400 -> re-quote executes with requote_attempt == 1!
    let good_book = book_with_asks(t + 400, &[("0.52", "500")], &[("0.51", "500")]);
    let res = db::write(&mut c, |tx| e.on_book_update(tx, &m, &good_book, t + 400))?;
    assert_eq!(res.len(), 1);
    assert_eq!(res[0].reason, "BUY");
    let rq_hash = res[0].intent.as_deref().expect("requote intent hash");
    let rq_intent = Intent::by_hash(&c, rq_hash)?.expect("requote intent");
    assert_eq!(rq_intent.requote_attempt, 1);
    assert_eq!(rq_intent.source, format!("{}#rq1", f.id));

    // Even after re-quote finishes, a second re-quote for the same original fill is strictly refused!
    let second = db::write(&mut c, |tx| {
        engine::enqueue_zero_fill_requote(
            tx,
            &cfg,
            &m,
            &f,
            a("520"),
            a("1000"),
            a("0.52"),
            t,
            t + 450,
            "EXPIRED",
        )
    })?;
    assert!(!second, "must allow at most 1 re-quote per signal");

    // Live toggle off mid-wait cancels queued re-quote without placing an order!
    let (mut c2, e2, f2) = setup_with_orig_status(Status::Cancelled, ZERO, true, 500)?;
    assert!(db::write(&mut c2, |tx| {
        engine::enqueue_zero_fill_requote(
            tx,
            &cfg,
            &m,
            &f2,
            a("520"),
            a("1000"),
            a("0.52"),
            t,
            t + 200,
            "CANCELLED",
        )
    })?);
    e2.mark_waits_dirty();
    let mut r_off = Risk::load(&c2, &cfg)?;
    r_off.requote_on_zero_fill = false;
    save_risk(&c2, &cfg, &r_off)?;
    let res2 = db::write(&mut c2, |tx| e2.on_book_update(tx, &m, &good_book, t + 300))?;
    assert!(
        res2.is_empty(),
        "disabled requote must not execute: {res2:?}"
    );
    let rq_count: i64 = c2.query_row(
        "SELECT count(*) FROM intents WHERE source LIKE '%#rq1'",
        [],
        |r| r.get(0),
    )?;
    assert_eq!(rq_count, 0);
    Ok(())
}

/// 5. Decision-to-intent terminal linkage & automatic per-market missed summary in Telegram + Review API.
#[test]
fn decisions_linkage_and_per_market_missed_summary_distinguish_terminal_reasons() -> Result<()> {
    let cfg = Config::load("config.json")?;
    let w = Watchlist::load("watchlist.json")?;
    let wallet = w.accounts[0].address.clone();
    let m1 = fixture_market("5365692")?;
    let m2 = fixture_market("5366161")?;
    let t = m1.end + 60_000;
    let c = db::memory()?;
    db::put(&c, &format!("market_meta:{}", m1.id), &m1)?;
    db::put(&c, &format!("market_meta:{}", m2.id), &m2)?;
    db::put(&c, "live", &true)?;

    let insert_order = |market: &str,
                        seq: u32,
                        status: Status,
                        term_reason: &str,
                        filled_cash: Amount,
                        filled_qty: Amount,
                        at: i64|
     -> Result<()> {
        let src = format!("sig:{market}:{seq}");
        let hash = keccak(format!("h:{market}:{seq}"));
        let i = Intent {
            id: format!("cluster:{market}:{seq}"),
            hash: hash.clone(),
            market: market.into(),
            source: src.clone(),
            leader: wallet.clone(),
            dir: Direction::U,
            side: Side::Buy,
            seq,
            target_qty: a("1000"),
            requested: a("50"),
            limit: a("0.53"),
            vwap: a("0.52"),
            slippage: "0".into(),
            expected: orders::Quote::default(),
            status,
            filled: Receipt {
                cash: filled_cash,
                qty: filled_qty,
                fee_asset: ZERO,
            },
            shares: None,
            fee_in_cash: false,
            fee_hold: ZERO,
            sizing: None,
            target_cash: Some(a("520")),
            shrunk: false,
            waited_ms: None,
            pre_buy_shares: ZERO,
            is_add: seq == 2,
            requote_attempt: u8::from(seq == 3),
            terminal_reason: (!term_reason.is_empty()).then(|| term_reason.to_owned()),
            submit_book: Some(SubmitBook {
                best_price: a("0.52"),
                worst_price: a("0.53"),
                limit: a("0.53"),
                depth_cash: a("120"),
                depth_qty: a("230.76"),
                book_age_ms: 15,
            }),
            exec_timing: Some(ExecTiming {
                reserved_ms: Some(at),
                submit_ms: Some(42),
                venue_terminal_ms: Some(210),
                confirm_ms: Some(3800),
                ..Default::default()
            }),
            source_order_hash: None,
            raw_venue_status: None,
            error_code: None,
            error_message: None,
            cancel_source: None,
            same_order_partial: false,
            net_desired_qty: None,
            net_planned_delta: None,
            net_catchup_shares: ZERO,
            net_catchup_lots: Vec::new(),
            chase_refs: Vec::new(),
            ioc: false,
            written_off: None,
            part_by_design: false,
            net_clears_small_accum: false,
            global_ratio: None,
            wallet_ratio: None,
            effective_ratio: None,
            ratio_source: None,
            risk_version_used: 0,
            net_target_before: None,
            net_target_after: None,
            net_our_before: None,
            net_limit_reason: None,
            net_round_id: None,
            signal_time_ms: 0,
            signal: None,
        };
        c.execute(
            "INSERT INTO intents VALUES(?,?,?,?,?,?)",
            params![
                i.id,
                i.hash,
                i.market,
                status_str(status),
                i.source,
                serde_json::to_string(&i)?
            ],
        )?;
        c.execute(
            "INSERT INTO decisions VALUES(?,?,?,?,?,?,?,?,0,'BUY',150,42000,3800000,?)",
            params![src, market, wallet, "BUY", "U", at - 200, at - 50, at, hash],
        )?;
        Ok(())
    };

    // m1 (5365692): 1 EXPIRED zero-fill + 1 skipped depth miss
    insert_order(
        &m1.id,
        1,
        Status::Cancelled,
        "EXPIRED",
        ZERO,
        ZERO,
        m1.start + 10_000,
    )?;
    c.execute(
        "INSERT INTO decisions VALUES('sig:5365692:skip',?,?,'BUY','U',?,?,?,0,'深度、限价或起订量',80,NULL,NULL,NULL)",
        params![
            m1.id,
            wallet,
            m1.start + 20_000,
            m1.start + 20_050,
            m1.start + 20_100
        ],
    )?;
    // m2 (5366161): 1 FILLED + 1 BOT_CANCELLED zero-fill
    insert_order(
        &m2.id,
        1,
        Status::Filled,
        "",
        a("50"),
        a("100"),
        m2.start + 15_000,
    )?;
    insert_order(
        &m2.id,
        3,
        Status::Cancelled,
        "BOT_CANCELLED",
        ZERO,
        ZERO,
        m2.start + 25_000,
    )?;

    // 1. `report::decisions` links every decision to exact intent status & Chinese terminal reason.
    let decs = report::decisions(&c, &w, 20)?;
    let arr = decs.as_array().expect("decisions array");
    let d_exp = arr
        .iter()
        .find(|x| x["id"] == "sig:5365692:1")
        .expect("expired decision");
    assert_eq!(d_exp["intent_status"], "CANCELLED");
    assert_eq!(d_exp["terminal_reason"], "EXPIRED");
    assert!(
        d_exp["terminal_reason_cn"]
            .as_str()
            .is_some_and(|s| s.contains("FOK/IOC 未匹配过期 EXPIRED")),
        "{d_exp}"
    );
    assert_eq!(d_exp["exec_timing"]["submit_ms"], 42);
    assert_eq!(d_exp["exec_timing"]["confirm_ms"], 3800);
    assert_eq!(d_exp["submit_book"]["best_price"], "0.52");

    let d_bot = arr
        .iter()
        .find(|x| x["id"] == "sig:5366161:3")
        .expect("bot cancelled decision");
    assert_eq!(d_bot["requote_attempt"], 1);
    assert!(
        d_bot["terminal_reason_cn"]
            .as_str()
            .is_some_and(|s| s.contains("机器人主动撤单")),
        "{d_bot}"
    );

    // 2. Telegram `check::decisions` shows distinct reasons (not a generic "已作废").
    let tg_decs = check::decisions(&c, &cfg, &w, t)?;
    assert!(tg_decs.contains("FOK/IOC 未匹配过期 EXPIRED"), "{tg_decs}");
    assert!(tg_decs.contains("机器人主动撤单"), "{tg_decs}");

    // 3. Telegram `/missed` includes `【按市场漏单汇总】` and Review API returns `missed_by_market`.
    let missed_text = review::missed_page(&c, &cfg, &w, "", t)?;
    assert!(
        missed_text.contains("【按市场漏单汇总（共 2 场"),
        "{missed_text}"
    );
    assert!(
        missed_text.contains("5365692") && missed_text.contains("5366161"),
        "{missed_text}"
    );
    assert!(
        missed_text.contains("FOK/IOC 未匹配过期 EXPIRED"),
        "{missed_text}"
    );
    assert!(missed_text.contains("机器人主动撤单"), "{missed_text}");
    assert!(
        missed_text.contains("下单 42ms") && missed_text.contains("确认 3800ms"),
        "expected stage timing breakdown in /missed: {missed_text}"
    );

    let view = review::view(&c, &cfg, &w, None, t)?;
    let by_m = view["missed_by_market"]
        .as_array()
        .expect("missed_by_market array");
    assert_eq!(by_m.len(), 2, "{by_m:?}");
    let row_m2 = by_m
        .iter()
        .find(|r| r["market"] == m2.id)
        .expect("5366161 summary");
    assert_eq!(row_m2["filled_rounds"], 1);
    assert_eq!(row_m2["missed_total"], 1);
    assert_eq!(row_m2["order_unfilled"], 1);
    let row_m1 = by_m
        .iter()
        .find(|r| r["market"] == m1.id)
        .expect("5365692 summary");
    assert_eq!(row_m1["filled_rounds"], 0);
    assert_eq!(row_m1["missed_total"], 2);
    assert_eq!(row_m1["order_unfilled"], 1);
    assert!(!short(a("50")).is_empty());
    Ok(())
}
