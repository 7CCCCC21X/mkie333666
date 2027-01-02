//! Comprehensive offline regression tests for:
//! 1. Multi-address independent copy mode (`CopyMode::Independent`): opposite-direction sub-positions,
//!    independent proportional exits, reversals, per-wallet PnL/reviews, and multi-round settlement.
//! 2. Same-direction shared-wallet isolation (A=100, B=200, manual=50 -> independent sells never touch
//!    other wallets or manual shares; ambiguous multi-wallet same-dir rebate snapshot refused).
//! 3. Opposite-direction hedged cost analysis (`HedgeSummary`, `guaranteed_loss`, informational
//!    `反向持仓提醒` alert, `check::text`, `check::orders`, `report::overview`, `report::positions`).
//! 4. Two-tier risk controls (per-wallet `ratio`/`max_order`/`max_market`/`chase`/`follow_sell`/`allow_reversal`
//!    + shared global `max_market`, `max_markets`, `loss`, and cash caps).
//! 5. Three copy modes (`SingleLeader`, `Independent`, `Quorum`) and seamless mid-round mode switching.

use anyhow::Result;
use predict_cluster::{
    check,
    config::{Config, Watchlist, read_json},
    db,
    engine::{Engine, Observation},
    orders::{self, Portfolio},
    protocol::{Book, Direction, Fill, Market, Side, keccak},
    replay::Simulation,
    report, review,
    risk::{self, CopyMode, Risk, WalletRule},
    units::{Amount, ONE, ZERO},
};
use rusqlite::Connection;
use std::path::Path;

fn a(s: &str) -> Amount {
    s.parse().expect("valid decimal amount")
}

fn market_zero_fee(id: &str) -> Result<Market> {
    let mut m = read_json::<Simulation>("simulation.json")?.market(Path::new("fixtures"))?;
    m.id = id.to_owned();
    m.valid_until = m.end;
    m.fee_rate_bps = 0;
    m.fee_exponent = 0;
    Ok(m)
}

/// Builds an orderbook where UP asks/bids are given explicitly.
/// Note: in Predict binary markets, DOWN ask = `1 - UP bid`, DOWN bid = `1 - UP ask`.
fn book_up(time: i64, up_asks: &[(&str, &str)], up_bids: &[(&str, &str)]) -> Book {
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
    cash: &str,
    price: &str,
    time: i64,
) -> Fill {
    let c_amt = a(cash);
    let p_amt = a(price);
    let qty = c_amt.ratio(ONE, p_amt).expect("valid qty");
    let tx = keccak(format!("indep:{}:{seq}:{wallet}", m.id));
    Fill {
        id: format!("56:{tx}:{seq}"),
        tx,
        block: 1000 + seq,
        index: seq,
        time,
        market: m.id.clone(),
        wallet: wallet.to_owned(),
        dir,
        side,
        taker: true,
        qty,
        cash: c_amt,
        fee: ZERO,
        fee_in_cash: false,
        hash: keccak(format!("ord:{}:{seq}:{wallet}", m.id)),
    }
}

fn save_risk(c: &Connection, cfg: &Config, r: &Risk) -> Result<()> {
    db::put(c, "risk_file", &Risk::of(cfg))?;
    db::put(c, "risk", r)?;
    Ok(())
}

fn ingest(
    c: &mut Connection,
    e: &Engine,
    m: &Market,
    b: &Book,
    f: &Fill,
    time: i64,
) -> Result<&'static str> {
    let mut fresh = b.clone();
    fresh.time = time;
    let d = db::write(c, |tx| {
        e.ingest(
            tx,
            Observation {
                fill: f,
                market: m,
                book: Some(&fresh),
                observed: time,
                now: time,
                history: false,
            },
            &serde_json::json!({}),
        )
    })?;
    Ok(d.reason)
}

/// 1. Full independent opposite-direction lifecycle:
///    A buys UP 500 U -> bot buys 50 U (100 UP); B buys DOWN 300 U -> bot buys 30 U (60 DOWN);
///    A sells 50% -> only A reduced to 50 UP, B stays 60 DOWN;
///    A clears 100% -> only A closes, B stays 60 DOWN;
///    A reverses to DOWN 200 U -> A holds 40 DOWN, B still holds 60 DOWN;
///    B clears 100% -> only B closes, A stays 40 DOWN;
///    Settle winner = DOWN -> independent rounds, PnL, and multi-wallet settled review.
#[test]
fn independent_opposite_directions_full_lifecycle() -> Result<()> {
    let cfg = Config::load("config.json")?;
    let w = Watchlist::load("watchlist.json")?;
    let wa = w.accounts[0].address.clone();
    let wb = w.accounts[1].address.clone();
    let m = market_zero_fee("5400001")?;
    let t = m.start + 30_000;

    let mut c = db::memory()?;
    db::put(&c, "capital", &a("500"))?;
    let mut r = Risk::of(&cfg);
    r.copy_mode = CopyMode::Independent;
    r.capital = a("500");
    r.fixed = ZERO;
    r.ratio = a("0.1");
    r.max_order = a("100");
    r.max_market = a("200");
    r.max_markets = 1; // Only 1 distinct market allowed; A & B share this market slot!
    r.loss = a("500");
    r.instant_follow = true;
    save_risk(&c, &cfg, &r)?;

    let e = Engine::new(&cfg, &w);
    // UP ask=0.50, UP bid=0.50 => DOWN ask=0.50, DOWN bid=0.50.
    let b = book_up(t, &[("0.5", "5000")], &[("0.5", "5000")]);

    // Step 1: A buys UP 500 U @ 0.50 -> bot buys 50 U = 100 UP shares.
    let fa1 = mk_fill(&m, &wa, 1, Direction::U, Side::Buy, "500", "0.5", t);
    assert_eq!(ingest(&mut c, &e, &m, &b, &fa1, t)?, "BUY");

    // Step 2: B buys DOWN 300 U @ 0.50 -> bot buys 30 U = 60 DOWN shares (same market!).
    let fb1 = mk_fill(&m, &wb, 2, Direction::D, Side::Buy, "300", "0.5", t + 1000);
    assert_eq!(ingest(&mut c, &e, &m, &b, &fb1, t + 1000)?, "BUY");

    let pf = Portfolio::load(&c, &cfg, t + 1000)?;
    let (_, pos_a) = pf.find_open_for(&m.id, &wa).expect("A open");
    let (_, pos_b) = pf.find_open_for(&m.id, &wb).expect("B open");
    assert_eq!(pos_a.dir, Direction::U);
    assert_eq!(pos_a.qty, a("100"));
    assert_eq!(pos_a.basis, a("50"));
    assert_eq!(pos_b.dir, Direction::D);
    assert_eq!(pos_b.qty, a("60"));
    assert_eq!(pos_b.basis, a("30"));

    // Verify opposite-direction hedge summary & alert.
    let hedges = pf.hedges();
    assert_eq!(hedges.len(), 1);
    assert_eq!(hedges[0].up_qty, a("100"));
    assert_eq!(hedges[0].down_qty, a("60"));
    assert_eq!(hedges[0].paired_qty, a("60"));
    assert_eq!(hedges[0].total_cost, a("80"));
    assert_eq!(hedges[0].if_up_wins_wei, 20 * ONE.0 as i128);
    assert_eq!(hedges[0].if_down_wins_wei, -20 * ONE.0 as i128);
    assert!(!hedges[0].guaranteed_loss);

    let hedge_alerts: i64 = c.query_row(
        "SELECT count(*) FROM alerts WHERE kind='反向持仓提醒'",
        [],
        |r| r.get(0),
    )?;
    assert_eq!(hedge_alerts, 1);

    // Step 3: A sells 50% (250 U / 500 shares) -> ONLY A reduced to 50 UP; B untouched!
    let b2 = book_up(t + 5000, &[("0.5", "5000")], &[("0.5", "5000")]);
    let fa2 = mk_fill(&m, &wa, 3, Direction::U, Side::Sell, "250", "0.5", t + 5000);
    assert_eq!(ingest(&mut c, &e, &m, &b2, &fa2, t + 5000)?, "SELL");

    let pf2 = Portfolio::load(&c, &cfg, t + 5000)?;
    assert_eq!(pf2.find_open_for(&m.id, &wa).unwrap().1.qty, a("50"));
    assert_eq!(pf2.find_open_for(&m.id, &wb).unwrap().1.qty, a("60"));

    // Step 4: A sells remaining 50% -> A closed, B untouched!
    let b3 = book_up(t + 10_000, &[("0.5", "5000")], &[("0.5", "5000")]);
    let fa3 = mk_fill(
        &m,
        &wa,
        4,
        Direction::U,
        Side::Sell,
        "250",
        "0.5",
        t + 10_000,
    );
    assert_eq!(ingest(&mut c, &e, &m, &b3, &fa3, t + 10_000)?, "SELL");

    let pf3 = Portfolio::load(&c, &cfg, t + 10_000)?;
    assert!(pf3.find_open_for(&m.id, &wa).is_none());
    assert_eq!(pf3.find_open_for(&m.id, &wb).unwrap().1.qty, a("60"));
    assert!(pf3.hedges().is_empty());

    // Step 5: A reverses and buys DOWN 200 U @ 0.50 -> A gets 40 DOWN, B still has 60 DOWN!
    let b4 = book_up(t + 15_000, &[("0.5", "5000")], &[("0.5", "5000")]);
    let fa4 = mk_fill(
        &m,
        &wa,
        5,
        Direction::D,
        Side::Buy,
        "200",
        "0.5",
        t + 15_000,
    );
    assert_eq!(ingest(&mut c, &e, &m, &b4, &fa4, t + 15_000)?, "BUY");

    let pf4 = Portfolio::load(&c, &cfg, t + 15_000)?;
    let (_, pos_a4) = pf4.find_open_for(&m.id, &wa).expect("A reversed");
    assert_eq!(pos_a4.dir, Direction::D);
    assert_eq!(pos_a4.qty, a("40"));
    assert_eq!(pos_a4.opens, 2);
    assert_eq!(pf4.find_open_for(&m.id, &wb).unwrap().1.qty, a("60"));
    assert_eq!(pf4.market_dir_totals(&m.id), (ZERO, a("100")));

    // Step 6: B sells 100% of DOWN -> ONLY B closes; A still holds 40 DOWN!
    let b5 = book_up(t + 20_000, &[("0.5", "5000")], &[("0.5", "5000")]);
    let fb2 = mk_fill(
        &m,
        &wb,
        6,
        Direction::D,
        Side::Sell,
        "300",
        "0.5",
        t + 20_000,
    );
    assert_eq!(ingest(&mut c, &e, &m, &b5, &fb2, t + 20_000)?, "SELL");

    let pf5 = Portfolio::load(&c, &cfg, t + 20_000)?;
    assert_eq!(pf5.find_open_for(&m.id, &wa).unwrap().1.qty, a("40"));
    assert!(pf5.find_open_for(&m.id, &wb).is_none());

    // Step 7: Settle with winner = D -> A collects 40 U on leg 2 (spent 70 total, proceeds 50 + payout 40 => +20 U);
    // B sold at cost (spent 30, proceeds 30 => 0 U).
    db::write(&mut c, |tx| {
        orders::settle(tx, &cfg, &m, Direction::D, m.end + 1000)
    })?;
    let pf_end = Portfolio::load(&c, &cfg, m.end + 1000)?;
    assert!(pf_end.positions.values().all(|p| p.qty == ZERO));
    assert_eq!(pf_end.cash, a("520")); // Started 500 + A made +20, B made 0.

    let rounds = review::rounds(&c, Some(&m.id))?;
    assert_eq!(rounds.len(), 2);
    let ra = rounds.iter().find(|x| x.leader == wa).unwrap();
    let rb = rounds.iter().find(|x| x.leader == wb).unwrap();
    assert!(ra.reversed);
    assert_eq!(ra.pnl(), Some(20 * ONE.0 as i128));
    assert_eq!(rb.pnl(), Some(0));

    let settled_text = review::settled(&c, &cfg, &m.id)?.expect("settled review");
    assert!(
        settled_text.contains("本场 2 个钱包合并") && settled_text.contains("+20 U"),
        "{settled_text}"
    );
    Ok(())
}

/// 2. Same-direction shared-wallet isolation:
///    A holds 100 UP, B holds 200 UP, manual holds 50 UP (350 total on-chain).
///    A sells 50% -> A=50, B=200 (250 strategy, manual untouched).
///    B clears 100% -> A=50, B=0 (50 strategy, manual untouched).
///    Also verifies same-direction multi-wallet snapshot surplus is NOT ambiguously credited as rebate.
#[test]
fn independent_same_direction_shared_wallet_isolation_and_rebate_guard() -> Result<()> {
    let cfg = Config::load("config.json")?;
    let w = Watchlist::load("watchlist.json")?;
    let wa = w.accounts[0].address.clone();
    let wb = w.accounts[1].address.clone();
    let m = market_zero_fee("5400002")?;
    let t = m.start + 30_000;

    let mut c = db::memory()?;
    db::put(&c, "capital", &a("500"))?;
    let mut r = Risk::of(&cfg);
    r.copy_mode = CopyMode::Independent;
    r.capital = a("500");
    r.fixed = ZERO;
    r.ratio = a("0.1");
    r.max_order = a("150");
    r.max_market = a("300");
    r.max_markets = 1;
    r.loss = a("500");
    r.instant_follow = true;
    save_risk(&c, &cfg, &r)?;

    let e = Engine::new(&cfg, &w);
    let b = book_up(t, &[("0.5", "5000")], &[("0.5", "5000")]);

    // A buys 500 U @ 0.50 -> bot buys 50 U = 100 UP.
    let fa1 = mk_fill(&m, &wa, 1, Direction::U, Side::Buy, "500", "0.5", t);
    assert_eq!(ingest(&mut c, &e, &m, &b, &fa1, t)?, "BUY");

    // B buys 1000 U @ 0.50 -> bot buys 100 U = 200 UP.
    let fb1 = mk_fill(&m, &wb, 2, Direction::U, Side::Buy, "1000", "0.5", t + 1000);
    assert_eq!(ingest(&mut c, &e, &m, &b, &fb1, t + 1000)?, "BUY");

    let pf = Portfolio::load(&c, &cfg, t + 1000)?;
    assert_eq!(pf.find_open_for(&m.id, &wa).unwrap().1.qty, a("100"));
    assert_eq!(pf.find_open_for(&m.id, &wb).unwrap().1.qty, a("200"));
    assert_eq!(pf.market_dir_totals(&m.id), (a("300"), ZERO));

    // P0 rebate guard: when 2 wallets hold open UP positions in the same market, an on-chain
    // snapshot showing 350 UP (e.g., +50 manual or ambiguous rebate) MUST NOT credit either wallet.
    let credited = db::write(&mut c, |tx| {
        let mut p_mut = Portfolio::load(tx, &cfg, t + 1500)?;
        let add = orders::reconcile_fee_rebate_in(
            tx,
            &mut p_mut,
            &m.id,
            Direction::U,
            a("350"),
            1002,
            t + 1500,
        )?;
        p_mut.save(tx)?;
        Ok(add)
    })?;
    assert_eq!(credited, ZERO);

    // A sells 50% -> A becomes 50 UP, B stays 200 UP.
    let b2 = book_up(t + 5000, &[("0.5", "5000")], &[("0.5", "5000")]);
    let fa2 = mk_fill(&m, &wa, 3, Direction::U, Side::Sell, "250", "0.5", t + 5000);
    assert_eq!(ingest(&mut c, &e, &m, &b2, &fa2, t + 5000)?, "SELL");

    let pf2 = Portfolio::load(&c, &cfg, t + 5000)?;
    assert_eq!(pf2.find_open_for(&m.id, &wa).unwrap().1.qty, a("50"));
    assert_eq!(pf2.find_open_for(&m.id, &wb).unwrap().1.qty, a("200"));
    assert_eq!(pf2.market_dir_totals(&m.id), (a("250"), ZERO));

    // B sells 100% -> B becomes 0 UP, A stays 50 UP!
    let b3 = book_up(t + 10_000, &[("0.5", "5000")], &[("0.5", "5000")]);
    let fb2 = mk_fill(
        &m,
        &wb,
        4,
        Direction::U,
        Side::Sell,
        "1000",
        "0.5",
        t + 10_000,
    );
    assert_eq!(ingest(&mut c, &e, &m, &b3, &fb2, t + 10_000)?, "SELL");

    let pf3 = Portfolio::load(&c, &cfg, t + 10_000)?;
    assert_eq!(pf3.find_open_for(&m.id, &wa).unwrap().1.qty, a("50"));
    assert!(pf3.find_open_for(&m.id, &wb).is_none());
    assert_eq!(pf3.market_dir_totals(&m.id), (a("50"), ZERO));
    Ok(())
}

/// 3. Exact guaranteed-loss opposite-direction hedge alert:
///    80 UP @ 0.60 (48 U) + 80 DOWN @ 0.45 (36 U) => total cost 84 U => -4 U either way.
///    Verify informational-only alert, /check, /positions, and JSON reports.
#[test]
fn opposite_direction_guaranteed_loss_hedge_alert_and_reports() -> Result<()> {
    let cfg = Config::load("config.json")?;
    let w = Watchlist::load("watchlist.json")?;
    let wa = w.accounts[0].address.clone();
    let wb = w.accounts[1].address.clone();
    let m = market_zero_fee("5400003")?;
    let t = m.start + 30_000;

    let mut c = db::memory()?;
    db::put(&c, "capital", &a("500"))?;
    let mut r = Risk::of(&cfg);
    r.copy_mode = CopyMode::Independent;
    r.capital = a("500");
    r.fixed = a("48");
    r.ratio = ZERO;
    r.max_order = a("100");
    r.max_market = a("200");
    r.max_markets = 1;
    r.loss = a("500");
    r.instant_follow = true;
    save_risk(&c, &cfg, &r)?;

    // Wallet B fixed at 36 U so it buys 80 DOWN @ 0.45.
    risk::set_wallet_rule(
        &c,
        &wb,
        Some(WalletRule {
            fixed: Some(a("36")),
            ..Default::default()
        }),
        t,
    )?;

    let e = Engine::new(&cfg, &w);
    // UP ask = 0.60, UP bid = 0.55 => DOWN ask = 1 - 0.55 = 0.45!
    let b = book_up(t, &[("0.6", "5000")], &[("0.55", "5000")]);

    let fa = mk_fill(&m, &wa, 1, Direction::U, Side::Buy, "500", "0.6", t);
    assert_eq!(ingest(&mut c, &e, &m, &b, &fa, t)?, "BUY");
    let fb = mk_fill(&m, &wb, 2, Direction::D, Side::Buy, "500", "0.45", t + 500);
    assert_eq!(ingest(&mut c, &e, &m, &b, &fb, t + 500)?, "BUY");

    let pf = Portfolio::load(&c, &cfg, t + 500)?;
    let hedges = pf.hedges();
    assert_eq!(hedges.len(), 1);
    let h = &hedges[0];
    assert_eq!(h.up_qty, a("80"));
    assert_eq!(h.up_cost, a("48"));
    assert_eq!(h.down_qty, a("80"));
    assert_eq!(h.down_cost, a("36"));
    assert_eq!(h.paired_qty, a("80"));
    assert_eq!(h.total_cost, a("84"));
    assert_eq!(h.if_up_wins_wei, -4 * ONE.0 as i128);
    assert_eq!(h.if_down_wins_wei, -4 * ONE.0 as i128);
    assert!(h.guaranteed_loss);

    let alert_body: String = c.query_row(
        "SELECT body FROM alerts WHERE kind='反向持仓提醒' ORDER BY rowid DESC LIMIT 1",
        [],
        |r| r.get(0),
    )?;
    assert!(
        alert_body.contains("双边结算均亏损")
            && alert_body.contains("若涨胜 -4 U")
            && alert_body.contains("若跌胜 -4 U"),
        "{alert_body}"
    );

    // Check report::overview & report::positions payloads.
    let ov = report::overview(&c, &cfg, &w)?;
    assert_eq!(ov["limits"]["copy_mode"], "independent");
    assert_eq!(ov["portfolio"]["open"], 2);
    assert_eq!(ov["portfolio"]["open_markets"], 1);
    assert_eq!(ov["hedges"][0]["guaranteed_loss"], true);
    assert_eq!(ov["hedges"][0]["if_up_wins"], "-4");
    assert_eq!(ov["hedges"][0]["if_down_wins"], "-4");

    let pos = report::positions(&c, &cfg, &w)?;
    assert_eq!(pos["positions"].as_array().unwrap().len(), 2);
    assert_eq!(pos["positions"][0]["market"], m.id);
    assert_eq!(pos["hedges"][0]["total_cost"], "84");

    // Check Telegram /check and /positions text views.
    let chk = check::text(&c, &cfg, &w, t + 1000)?;
    assert!(
        chk.contains("跟单模式：多地址独立（各买各卖）")
            && chk.contains("双边结算均预计亏损")
            && chk.contains("-4 U"),
        "{chk}"
    );
    let ord_text = check::orders(&c, &cfg, &w, t + 1000)?;
    assert!(
        ord_text.contains("反向持仓成本提醒") && ord_text.contains("双边结算均预计亏损"),
        "{ord_text}"
    );
    Ok(())
}

/// 4. Two-tier risk controls: per-wallet overrides (`ratio`, `max_order`, `max_market`, `chase`,
///    `follow_sell=false`, `allow_reversal=false`) AND global shared caps (`max_market`, `max_markets`, `loss`).
#[test]
fn two_tier_risk_controls_per_wallet_and_global_caps() -> Result<()> {
    let cfg = Config::load("config.json")?;
    let w = Watchlist::load("watchlist.json")?;
    let wa = w.accounts[0].address.clone();
    let wb = w.accounts[1].address.clone();
    let m1 = market_zero_fee("5400010")?;
    let m2 = market_zero_fee("5400011")?;
    let t = m1.start + 30_000;

    let mut c = db::memory()?;
    db::put(&c, "capital", &a("500"))?;
    let mut r = Risk::of(&cfg);
    r.copy_mode = CopyMode::Independent;
    r.capital = a("500");
    r.fixed = a("30");
    r.ratio = ZERO;
    r.max_order = a("50");
    r.max_market = a("45"); // Shared across ALL wallets in one market!
    r.max_markets = 1; // Shared across ALL wallets!
    r.loss = a("500");
    r.instant_follow = true;
    save_risk(&c, &cfg, &r)?;

    // Wallet A: per-wallet ratio=5%, max_order=15, max_market=20, chase=0.01, follow_sell=false, allow_reversal=false.
    risk::set_wallet_rule(
        &c,
        &wa,
        Some(WalletRule {
            ratio: Some(a("0.05")),
            max_order: Some(a("15")),
            max_market: Some(a("20")),
            chase: Some(a("0.01")),
            follow_sell: Some(false),
            allow_reversal: Some(false),
            ..Default::default()
        }),
        t,
    )?;

    let e = Engine::new(&cfg, &w);
    // Test A's per-wallet chase = 0.01: target buys @ 0.50, ask is 0.52 (+0.02 > 0.01) -> rejected!
    let b_chase = book_up(t, &[("0.52", "5000")], &[("0.48", "5000")]);
    let fa_chase = mk_fill(&m1, &wa, 1, Direction::U, Side::Buy, "500", "0.5", t);
    assert_eq!(
        ingest(&mut c, &e, &m1, &b_chase, &fa_chase, t)?,
        "深度、限价或起订量"
    );

    // Ask at 0.50: A buys 500 U -> 5% = 25 U, capped by wallet max_order = 15 U!
    let b_ok = book_up(t + 1000, &[("0.5", "5000")], &[("0.5", "5000")]);
    let fa_ok = mk_fill(&m1, &wa, 2, Direction::U, Side::Buy, "500", "0.5", t + 1000);
    assert_eq!(ingest(&mut c, &e, &m1, &b_ok, &fa_ok, t + 1000)?, "BUY");
    let pf1 = Portfolio::load(&c, &cfg, t + 1000)?;
    assert_eq!(pf1.find_open_for(&m1.id, &wa).unwrap().1.basis, a("15"));

    // A sells 100%, but `follow_sell = false` -> skipped cleanly without pausing or recording ExitGap!
    let fa_sell = mk_fill(
        &m1,
        &wa,
        3,
        Direction::U,
        Side::Sell,
        "500",
        "0.5",
        t + 2000,
    );
    assert_eq!(
        ingest(&mut c, &e, &m1, &b_ok, &fa_sell, t + 2000)?,
        "该钱包已关闭跟卖"
    );
    assert!(!db::flag(&c, "pause")?);
    assert_eq!(
        Portfolio::load(&c, &cfg, t + 2000)?
            .find_open_for(&m1.id, &wa)
            .unwrap()
            .1
            .qty,
        a("30")
    );

    // Global shared `max_market = 45`: A already spent 15 U in m1.
    // B uses global fixed 30 U -> 15 + 30 = 45 <= 45 -> ALLOWED!
    let fb_m1 = mk_fill(&m1, &wb, 4, Direction::D, Side::Buy, "500", "0.5", t + 3000);
    assert_eq!(ingest(&mut c, &e, &m1, &b_ok, &fb_m1, t + 3000)?, "BUY");

    // Third wallet C tries to spend 30 U in m1 -> 45 + 30 = 75 > global max_market 45 -> BLOCKED!
    let wc = w.accounts[2].address.clone();
    let fc_m1 = mk_fill(&m1, &wc, 5, Direction::U, Side::Buy, "500", "0.5", t + 4000);
    assert_eq!(
        ingest(&mut c, &e, &m1, &b_ok, &fc_m1, t + 4000)?,
        "单场累计已满"
    );

    // Global shared `max_markets = 1`: m1 is open; wallet C tries to open m2 -> BLOCKED!
    let fc_m2 = mk_fill(&m2, &wc, 6, Direction::U, Side::Buy, "500", "0.5", t + 5000);
    assert_eq!(
        ingest(&mut c, &e, &m2, &b_ok, &fc_m2, t + 5000)?,
        "同时持仓已满"
    );

    // Test per-wallet `max_market` & `allow_reversal=false` on a fresh market m2 after m1 settles.
    db::write(&mut c, |tx| {
        orders::settle(tx, &cfg, &m1, Direction::U, m1.end + 1000)
    })?;
    // Allow A to follow sells now, keep `max_market = 20` and `allow_reversal = false`.
    risk::set_wallet_rule(
        &c,
        &wa,
        Some(WalletRule {
            fixed: Some(a("12")),
            max_market: Some(a("20")),
            allow_reversal: Some(false),
            ..Default::default()
        }),
        t + 6000,
    )?;
    let b2 = book_up(t + 6000, &[("0.5", "5000")], &[("0.5", "5000")]);
    let fa_m2_buy = mk_fill(&m2, &wa, 7, Direction::U, Side::Buy, "500", "0.5", t + 6000);
    assert_eq!(ingest(&mut c, &e, &m2, &b2, &fa_m2_buy, t + 6000)?, "BUY");
    let fa_m2_sell = mk_fill(
        &m2,
        &wa,
        8,
        Direction::U,
        Side::Sell,
        "500",
        "0.5",
        t + 7000,
    );
    assert_eq!(ingest(&mut c, &e, &m2, &b2, &fa_m2_sell, t + 7000)?, "SELL");
    // Reversal blocked because `allow_reversal = Some(false)`.
    let fa_m2_rev = mk_fill(&m2, &wa, 9, Direction::D, Side::Buy, "500", "0.5", t + 8000);
    assert_eq!(
        ingest(&mut c, &e, &m2, &b2, &fa_m2_rev, t + 8000)?,
        "集群去重或反手次数已满"
    );
    // Enable reversal, keep `max_market = 20`: A already spent 12 U, another 12 U = 24 > 20 -> blocked!
    risk::set_wallet_rule(
        &c,
        &wa,
        Some(WalletRule {
            fixed: Some(a("12")),
            max_market: Some(a("20")),
            allow_reversal: Some(true),
            ..Default::default()
        }),
        t + 8500,
    )?;
    let fa_m2_rev2 = mk_fill(
        &m2,
        &wa,
        10,
        Direction::D,
        Side::Buy,
        "500",
        "0.5",
        t + 9000,
    );
    assert_eq!(
        ingest(&mut c, &e, &m2, &b2, &fa_m2_rev2, t + 9000)?,
        "单钱包单场累计已满"
    );
    Ok(())
}

/// 5. Quorum mode (`CopyMode::Quorum`, `confirmations = 2`):
///    Opposite directions (A=UP, B=DOWN) -> neither opens; C=UP agrees with A -> opens!
#[test]
fn quorum_mode_requires_same_direction_agreement() -> Result<()> {
    let cfg = Config::load("config.json")?;
    let w = Watchlist::load("watchlist.json")?;
    let wa = w.accounts[0].address.clone();
    let wb = w.accounts[1].address.clone();
    let wc = w.accounts[2].address.clone();
    let m = market_zero_fee("5400020")?;
    let t = m.start + 30_000;

    let mut c = db::memory()?;
    db::put(&c, "capital", &a("500"))?;
    let mut r = Risk::of(&cfg);
    r.copy_mode = CopyMode::Quorum;
    r.confirmations = Some(2);
    r.capital = a("500");
    r.fixed = a("20");
    r.ratio = ZERO;
    r.max_order = a("50");
    r.max_market = a("100");
    r.max_markets = 1;
    r.loss = a("500");
    r.instant_follow = true;
    save_risk(&c, &cfg, &r)?;

    let e = Engine::new(&cfg, &w);
    let b = book_up(t, &[("0.5", "5000")], &[("0.5", "5000")]);

    let fa = mk_fill(&m, &wa, 1, Direction::U, Side::Buy, "500", "0.5", t);
    assert_eq!(ingest(&mut c, &e, &m, &b, &fa, t)?, "等待同向确认");

    // B buys opposite direction -> also waits, does NOT open!
    let fb = mk_fill(&m, &wb, 2, Direction::D, Side::Buy, "500", "0.5", t + 1000);
    assert_eq!(ingest(&mut c, &e, &m, &b, &fb, t + 1000)?, "等待同向确认");
    assert!(Portfolio::load(&c, &cfg, t + 1000)?.positions.is_empty());

    // C buys UP -> 2 wallets (A & C) agree on UP -> BUY!
    let fc = mk_fill(&m, &wc, 3, Direction::U, Side::Buy, "500", "0.5", t + 2000);
    assert_eq!(ingest(&mut c, &e, &m, &b, &fc, t + 2000)?, "BUY");
    let pf = Portfolio::load(&c, &cfg, t + 2000)?;
    assert_eq!(pf.positions.len(), 1);
    assert!(pf.positions.contains_key(&m.id)); // Quorum uses legacy single market slot.
    Ok(())
}

/// 6. Mid-round mode switching (`SingleLeader` <-> `Independent`) never orphans open positions
///    and preserves clean independent exits & settlement in both directions.
#[test]
fn mid_round_mode_switching_preserves_open_positions() -> Result<()> {
    let cfg = Config::load("config.json")?;
    let w = Watchlist::load("watchlist.json")?;
    let wa = w.accounts[0].address.clone();
    let wb = w.accounts[1].address.clone();
    let m1 = market_zero_fee("5400030")?;
    let m2 = market_zero_fee("5400031")?;
    let t = m1.start + 30_000;

    let mut c = db::memory()?;
    db::put(&c, "capital", &a("500"))?;
    let mut r = Risk::of(&cfg);
    r.copy_mode = CopyMode::SingleLeader;
    r.capital = a("500");
    r.fixed = a("20");
    r.ratio = ZERO;
    r.max_order = a("50");
    r.max_market = a("100");
    r.max_markets = 2;
    r.loss = a("500");
    r.instant_follow = true;
    save_risk(&c, &cfg, &r)?;

    let e = Engine::new(&cfg, &w);
    let b = book_up(t, &[("0.5", "5000")], &[("0.5", "5000")]);

    // Part A: SingleLeader -> Independent mid-round.
    let fa1 = mk_fill(&m1, &wa, 1, Direction::U, Side::Buy, "500", "0.5", t);
    assert_eq!(ingest(&mut c, &e, &m1, &b, &fa1, t)?, "BUY");
    // Legacy key `"{m1.id}"` is used.
    assert!(Portfolio::load(&c, &cfg, t)?.positions.contains_key(&m1.id));

    // Switch to Independent mid-round -> B opens `"{m1.id}#{wb}"` without clobbering A's legacy slot!
    r.copy_mode = CopyMode::Independent;
    save_risk(&c, &cfg, &r)?;
    let fb1 = mk_fill(&m1, &wb, 2, Direction::D, Side::Buy, "500", "0.5", t + 1000);
    assert_eq!(ingest(&mut c, &e, &m1, &b, &fb1, t + 1000)?, "BUY");
    let pf_mid = Portfolio::load(&c, &cfg, t + 1000)?;
    assert_eq!(pf_mid.find_open_for(&m1.id, &wa).unwrap().1.qty, a("40"));
    assert_eq!(pf_mid.find_open_for(&m1.id, &wb).unwrap().1.qty, a("40"));

    // Both A (legacy slot) and B (composite slot) exit cleanly on target sells!
    let fa_sell = mk_fill(
        &m1,
        &wa,
        3,
        Direction::U,
        Side::Sell,
        "500",
        "0.5",
        t + 2000,
    );
    assert_eq!(ingest(&mut c, &e, &m1, &b, &fa_sell, t + 2000)?, "SELL");
    let fb_sell = mk_fill(
        &m1,
        &wb,
        4,
        Direction::D,
        Side::Sell,
        "500",
        "0.5",
        t + 3000,
    );
    assert_eq!(ingest(&mut c, &e, &m1, &b, &fb_sell, t + 3000)?, "SELL");
    assert!(
        Portfolio::load(&c, &cfg, t + 3000)?
            .positions
            .values()
            .all(|p| p.qty == ZERO)
    );

    // Part B: Independent -> SingleLeader mid-round.
    let fa2 = mk_fill(&m2, &wa, 5, Direction::U, Side::Buy, "500", "0.5", t + 4000);
    assert_eq!(ingest(&mut c, &e, &m2, &b, &fa2, t + 4000)?, "BUY");
    r.copy_mode = CopyMode::SingleLeader;
    save_risk(&c, &cfg, &r)?;

    // Now B is blocked on m2 by SingleLeader mode!
    let fb2 = mk_fill(&m2, &wb, 6, Direction::D, Side::Buy, "500", "0.5", t + 5000);
    assert_eq!(
        ingest(&mut c, &e, &m2, &b, &fb2, t + 5000)?,
        "集群去重或反手次数已满"
    );
    // And A's composite position `m2#wa` still exits cleanly!
    let fa2_sell = mk_fill(
        &m2,
        &wa,
        7,
        Direction::U,
        Side::Sell,
        "500",
        "0.5",
        t + 6000,
    );
    assert_eq!(ingest(&mut c, &e, &m2, &b, &fa2_sell, t + 6000)?, "SELL");
    assert!(
        Portfolio::load(&c, &cfg, t + 6000)?
            .find_open_for(&m2.id, &wa)
            .is_none()
    );
    Ok(())
}

/// 7. P0 audit regression: same-direction overlap in `CopyMode::Independent` permanently closes
///    snapshot fee-rebate windows on BOTH wallets (in both `orders::reconcile` and
///    `reconcile_fee_rebate_in`), so if Wallet B later sells out leaving only Wallet A open,
///    Wallet A can NEVER absorb Wallet B's rebate, dust, or manual shares.
#[test]
fn rebate_window_closes_permanently_on_same_dir_overlap() -> Result<()> {
    let cfg = Config::load("config.json")?;
    let w = Watchlist::load("watchlist.json")?;
    let wa = w.accounts[0].address.clone();
    let wb = w.accounts[1].address.clone();
    let mut m = market_zero_fee("5400040")?;
    m.fee_rate_bps = 200; // Legacy CTF fee paid in outcome shares
    m.fee_exponent = 1;
    let t = m.start + 30_000;

    let mut c = db::memory()?;
    db::put(&c, "capital", &a("500"))?;
    let mut r = Risk::of(&cfg);
    r.copy_mode = CopyMode::Independent;
    r.capital = a("500");
    r.fixed = a("50");
    r.ratio = ZERO;
    r.max_order = a("50");
    r.max_market = a("200");
    r.max_markets = 2;
    r.loss = a("500");
    r.instant_follow = true;
    save_risk(&c, &cfg, &r)?;

    let e = Engine::new(&cfg, &w);
    let b = book_up(t, &[("0.5", "5000")], &[("0.5", "5000")]);

    // Step 1: Wallet A buys UP (legacy fee in shares > 0). Simulate live buy proof height 100.
    let fa = mk_fill(&m, &wa, 1, Direction::U, Side::Buy, "500", "0.5", t);
    assert_eq!(ingest(&mut c, &e, &m, &b, &fa, t)?, "BUY");
    let a_qty_after_buy = db::write(&mut c, |tx| {
        let mut pf = Portfolio::load(tx, &cfg, t)?;
        let ak = pf.find_key(&m.id, &wa).unwrap();
        let pa = pf.positions.get_mut(&ak).unwrap();
        assert!(pa.buy_fee_shares > ZERO, "legacy buy must record share fee");
        pa.buy_proof_height = 100;
        pa.rebate_checked_height = 0;
        let q = pa.qty;
        pf.save(tx)?;
        Ok(q)
    })?;

    // Step 2: Wallet B also buys UP in the same market -> `orders::reconcile` detects overlap
    // and permanently closes rebate_checked_height = u64::MAX on BOTH A and B!
    let fb = mk_fill(&m, &wb, 2, Direction::U, Side::Buy, "500", "0.5", t + 1000);
    assert_eq!(ingest(&mut c, &e, &m, &b, &fb, t + 1000)?, "BUY");
    let pf_overlap = Portfolio::load(&c, &cfg, t + 1000)?;
    assert_eq!(
        pf_overlap
            .find_open_for(&m.id, &wa)
            .unwrap()
            .1
            .rebate_checked_height,
        u64::MAX
    );
    assert_eq!(
        pf_overlap
            .find_open_for(&m.id, &wb)
            .unwrap()
            .1
            .rebate_checked_height,
        u64::MAX
    );

    // Step 3: Wallet B sells out 100%, leaving ONLY Wallet A open on UP!
    let fb_sell = mk_fill(&m, &wb, 3, Direction::U, Side::Sell, "500", "0.5", t + 2000);
    assert_eq!(ingest(&mut c, &e, &m, &b, &fb_sell, t + 2000)?, "SELL");

    // Step 4: On-chain snapshot arrives at height 105 showing A.qty + 0.5 extra shares (e.g., B's
    // rebate or dust). Because overlap permanently closed A's window, A must NOT absorb any shares!
    let credited = db::write(&mut c, |tx| {
        let mut pf = Portfolio::load(tx, &cfg, t + 3000)?;
        orders::reconcile_fee_rebate_in(
            tx,
            &mut pf,
            &m.id,
            Direction::U,
            a_qty_after_buy.plus(a("0.5"))?,
            105,
            t + 3000,
        )
    })?;
    assert_eq!(credited, ZERO);
    assert_eq!(
        Portfolio::load(&c, &cfg, t + 3000)?
            .find_open_for(&m.id, &wa)
            .unwrap()
            .1
            .qty,
        a_qty_after_buy
    );

    // Step 5: Defense-in-depth check on `reconcile_fee_rebate_in` directly: even if two same-dir
    // positions somehow both had open rebate windows (`rebate_checked_height = 0`), a single poll
    // while both are open permanently closes BOTH windows before returning ZERO.
    db::write(&mut c, |tx| {
        let mut pf = Portfolio::load(tx, &cfg, t + 4000)?;
        let ak = pf.find_key(&m.id, &wa).unwrap();
        let bk = pf.find_key(&m.id, &wb).unwrap();
        pf.positions.get_mut(&ak).unwrap().rebate_checked_height = 0;
        let pb = pf.positions.get_mut(&bk).unwrap();
        pb.qty = a("50");
        pb.dir = Direction::U;
        pb.buy_fee_shares = a("1");
        pb.buy_proof_height = 100;
        pb.rebate_checked_height = 0;
        let out = orders::reconcile_fee_rebate_in(
            tx,
            &mut pf,
            &m.id,
            Direction::U,
            a_qty_after_buy.plus(a("50.5"))?,
            106,
            t + 4000,
        )?;
        assert_eq!(out, ZERO);
        Ok(())
    })?;
    let pf_closed = Portfolio::load(&c, &cfg, t + 4000)?;
    assert_eq!(
        pf_closed
            .find_open_for(&m.id, &wa)
            .unwrap()
            .1
            .rebate_checked_height,
        u64::MAX
    );
    assert_eq!(
        pf_closed
            .find_open_for(&m.id, &wb)
            .unwrap()
            .1
            .rebate_checked_height,
        u64::MAX
    );
    Ok(())
}

/// 8. P1 audit regression: multi-wallet settlement updates per-wallet streaks independently while
///    updating the global loss streak ONCE based on combined net market PnL — never depending on
///    hex address iteration order in `BTreeMap`.
#[test]
fn settlement_global_streak_is_order_independent_across_wallets() -> Result<()> {
    let cfg = Config::load("config.json")?;
    let w = Watchlist::load("watchlist.json")?;
    let (w_low, w_high) = if w.accounts[0].address < w.accounts[1].address {
        (w.accounts[0].address.clone(), w.accounts[1].address.clone())
    } else {
        (w.accounts[1].address.clone(), w.accounts[0].address.clone())
    };
    let m1 = market_zero_fee("5400050")?;
    let m2 = market_zero_fee("5400051")?;
    let t = m1.start + 30_000;

    let mut c = db::memory()?;
    db::put(&c, "capital", &a("500"))?;
    let mut r = Risk::of(&cfg);
    r.copy_mode = CopyMode::Independent;
    r.capital = a("500");
    r.fixed = a("20");
    r.ratio = ZERO;
    r.max_order = a("50");
    r.max_market = a("200");
    r.max_markets = 2;
    r.loss = a("500");
    r.max_loss_streak = 1; // Trigger global pause immediately on 1 net losing market!
    r.wallet_loss_streak = 1;
    r.wallet_cooldown_mins = 30;
    r.instant_follow = true;
    save_risk(&c, &cfg, &r)?;

    // Lower-hex wallet bets 10 U, higher-hex wallet bets 40 U.
    risk::set_wallet_rule(
        &c,
        &w_low,
        Some(WalletRule {
            fixed: Some(a("10")),
            ..Default::default()
        }),
        t,
    )?;
    risk::set_wallet_rule(
        &c,
        &w_high,
        Some(WalletRule {
            fixed: Some(a("40")),
            ..Default::default()
        }),
        t,
    )?;

    let e = Engine::new(&cfg, &w);
    let b = book_up(t, &[("0.5", "5000")], &[("0.5", "5000")]);

    // Market 1: w_low buys DOWN (loses -10 U), w_high buys UP (wins +40 U).
    // Combined market result = 50 U cost, 80 U credit (+30 U net profit!).
    // Previously, iterating `w_low` first would trigger global auto-pause even though market netted +30 U!
    assert_eq!(
        ingest(
            &mut c,
            &e,
            &m1,
            &b,
            &mk_fill(&m1, &w_low, 1, Direction::D, Side::Buy, "500", "0.5", t),
            t
        )?,
        "BUY"
    );
    assert_eq!(
        ingest(
            &mut c,
            &e,
            &m1,
            &b,
            &mk_fill(
                &m1,
                &w_high,
                2,
                Direction::U,
                Side::Buy,
                "500",
                "0.5",
                t + 1000
            ),
            t + 1000
        )?,
        "BUY"
    );
    db::write(&mut c, |tx| {
        orders::settle(tx, &cfg, &m1, Direction::U, m1.end + 1000)
    })?;

    let st1 = risk::StreakState::load(&c, m1.end + 1000)?;
    assert_eq!(st1.wallet_losses.get(&w_low).copied().unwrap_or(0), 1);
    assert_eq!(st1.wallet_losses.get(&w_high).copied().unwrap_or(0), 0);
    assert!(
        st1.wallet_cooldown
            .get(&w_low)
            .is_some_and(|&until| until > m1.end + 1000),
        "losing wallet must enter per-wallet cooldown"
    );
    assert_eq!(
        st1.global_losses, 0,
        "net-profitable market must not bump global streak"
    );
    assert!(
        !db::flag(&c, "pause")?,
        "net-profitable market must not auto-pause globally"
    );

    // Market 2: clear w_low cooldown, let w_low win (+10 U) and w_high lose (-40 U) ->
    // Combined market result = 50 U cost, 20 U credit (-30 U net loss) -> MUST trigger global auto-pause!
    let t2 = m2.start + 30_000;
    let b2 = book_up(t2, &[("0.5", "5000")], &[("0.5", "5000")]);
    db::write(&mut c, |tx| {
        let mut st = risk::StreakState::load(tx, t2)?;
        st.wallet_cooldown.clear();
        st.save(tx)
    })?;
    assert_eq!(
        ingest(
            &mut c,
            &e,
            &m2,
            &b2,
            &mk_fill(&m2, &w_low, 3, Direction::U, Side::Buy, "500", "0.5", t2),
            t2
        )?,
        "BUY"
    );
    assert_eq!(
        ingest(
            &mut c,
            &e,
            &m2,
            &b2,
            &mk_fill(
                &m2,
                &w_high,
                4,
                Direction::D,
                Side::Buy,
                "500",
                "0.5",
                t2 + 1000
            ),
            t2 + 1000
        )?,
        "BUY"
    );
    db::write(&mut c, |tx| {
        orders::settle(tx, &cfg, &m2, Direction::U, m2.end + 1000)
    })?;

    let st2 = risk::StreakState::load(&c, m2.end + 1000)?;
    assert_eq!(st2.wallet_losses.get(&w_low).copied().unwrap_or(0), 0);
    assert_eq!(st2.wallet_losses.get(&w_high).copied().unwrap_or(0), 1);
    assert_eq!(
        st2.global_losses, 1,
        "net-losing market must increment global streak"
    );
    assert!(
        db::flag(&c, "pause")?,
        "net-losing market must trigger global auto-pause"
    );
    Ok(())
}

/// A market is one round, whoever trades in it and whenever: once a first wallet is out, a
/// second one can still come and turn the result of the market around.
#[test]
fn a_market_counts_once_by_all_that_was_made_in_it() -> Result<()> {
    let cfg = Config::load("config.json")?;
    let w = Watchlist::load("watchlist.json")?;
    let e = Engine::new(&cfg, &w);
    let (early, late) = (&w.accounts[0].address, &w.accounts[1].address);
    // How the first wallet leaves the market before its end, what the second one makes of it
    // later on, and the rounds that are counted meanwhile. Two were lost before.
    // The limit is three. A market that was lost before stays one loss, and does not pause
    // opening again after a person has let it go on.
    for (first, then, second, streak, paused) in [
        ("0.6", &[][..], "lost", 3, true),
        ("0.6", &[], "won", 0, false),
        ("0.6", &[], "stays out", 0, false),
        ("0.4", &[], "lost", 3, false),
        ("0.4", &[], "won", 0, false),
        ("0.4", &[], "stays out", 3, false),
        ("0.6", &["lost"], "lost", 4, true),
        ("0.6", &["lost"], "won", 1, false),
        ("0.6", &["won"], "lost", 0, false),
        ("0.6", &["lost", "won", "lost"], "lost", 1, false),
        ("0.4", &["lost"], "won", 1, false),
        ("0.4", &["won"], "won", 0, false),
    ] {
        let case = format!("{first} {then:?} {second}");
        let mut c = db::memory()?;
        db::put(&c, "capital", &a("500"))?;
        save_risk(
            &c,
            &cfg,
            &Risk {
                copy_mode: CopyMode::Independent,
                capital: a("500"),
                fixed: a("10"),
                ratio: ZERO,
                max_order: a("50"),
                max_market: a("200"),
                max_markets: 5,
                loss: a("500"),
                max_loss_streak: 3,
                instant_follow: true,
                ..Risk::of(&cfg)
            },
        )?;
        let mut seq = 0;
        let mut trade = |c: &mut Connection, m: &Market, who: &str, side: Side, price: &str| {
            seq += 1;
            let time = m.start + 30_000 + seq as i64 * 1_000;
            let b = book_up(time, &[("0.5", "5000")], &[(price, "5000")]);
            let cash = a("1000").cost(a(price))?.to_string();
            let f = mk_fill(m, who, seq, Direction::U, side, &cash, price, time);
            ingest(c, &e, m, &b, &f, time)
        };
        let settle = |c: &mut Connection, m: &Market, won: bool| {
            let side = if won { Direction::U } else { Direction::D };
            db::write(c, |c| orders::settle(c, &cfg, m, side, m.end + 1_000))
        };
        let resume = |c: &mut Connection| db::write(c, |c| db::control(c, db::Control::Resume));
        for id in ["5410001", "5410002"] {
            let m = market_zero_fee(id)?;
            assert_eq!(trade(&mut c, &m, early, Side::Buy, "0.5")?, "BUY", "{case}");
            settle(&mut c, &m, false)?;
        }
        let streak_now = |c: &Connection| anyhow::Ok(risk::StreakState::load(c, 0)?.global_losses);
        assert_eq!(streak_now(&c)?, 2, "{case}");

        let m = market_zero_fee("5410010")?;
        assert_eq!(trade(&mut c, &m, early, Side::Buy, "0.5")?, "BUY", "{case}");
        assert_eq!(
            trade(&mut c, &m, early, Side::Sell, first)?,
            "SELL",
            "{case}"
        );
        // It counts at once: the limit may have been reached with it.
        let at_once = if first == "0.4" { 3 } else { 0 };
        assert_eq!(streak_now(&c)?, at_once, "{case}");
        assert_eq!(db::flag(&c, "pause")?, at_once == 3, "{case}");
        // A person has another look and goes on.
        resume(&mut c)?;
        if second != "stays out" {
            assert_eq!(trade(&mut c, &m, late, Side::Buy, "0.5")?, "BUY", "{case}");
        }
        for (i, how) in then.iter().enumerate() {
            let m = market_zero_fee(&format!("541002{i}"))?;
            assert_eq!(trade(&mut c, &m, early, Side::Buy, "0.5")?, "BUY", "{case}");
            settle(&mut c, &m, *how == "won")?;
            resume(&mut c)?;
        }
        settle(&mut c, &m, second == "won")?;
        assert_eq!(streak_now(&c)?, streak, "{case}");
        assert_eq!(db::flag(&c, "pause")?, paused, "{case}");
    }
    Ok(())
}

/// A streak is counted to its end however long it gets, and goes on from the number that an
/// older version has left, which kept nothing else.
#[test]
fn a_long_streak_is_counted_to_its_end() -> Result<()> {
    let cfg = Config::load("config.json")?;
    let c = db::memory()?;
    let mut left = risk::StreakState::load(&c, 0)?;
    left.global_losses = 3;
    left.save(&c)?;
    let ends = |n: u32, counted: bool, won: bool| {
        let (market, credit) = (n.to_string(), if won { a("10") } else { ZERO });
        risk::record_global_round_result(&c, &cfg, (&market, counted), a("5"), credit, 0)?;
        anyhow::Ok(risk::StreakState::load(&c, 0)?.global_losses)
    };
    for n in 4..=200 {
        assert_eq!(ends(n, false, false)?, n);
    }
    // One of the latest turns around, and back again. One that long ago changes nothing.
    assert_eq!(ends(190, true, true)?, 10);
    assert_eq!(ends(20, true, true)?, 10);
    assert_eq!(ends(190, true, false)?, 200);
    assert_eq!(ends(201, false, true)?, 0);
    Ok(())
}

/// Until its result is known an open buy takes up all that it can still cost, its fee
/// included: of the limits for all wallets, and of those of the wallet that it follows.
#[test]
fn an_open_buy_takes_up_what_it_can_still_cost() -> Result<()> {
    let cfg = Config::load("config.json")?;
    let w = Watchlist::load("watchlist.json")?;
    let (who, other) = (&w.accounts[0].address, &w.accounts[1].address);
    let here = "5410060";
    for (market, leader) in [
        (here, who),
        (here, other),
        ("5410061", who),
        ("5410061", other),
    ] {
        let (same_market, same_wallet) = (market == here, leader == who);
        let c = db::memory()?;
        let m = market_zero_fee(market)?;
        let t = m.start + 30_000;
        let b = book_up(t, &[("0.5", "5000")], &[("0.5", "5000")]);
        let f = mk_fill(&m, leader, 1, Direction::U, Side::Buy, "500", "0.5", t);
        let q = orders::quote(&m, &b, Direction::U, Side::Buy, a("10"), a("0.5"))?;
        let mut i = orders::Intent::plan(&f, 1, a("10"), a("0.5"), a("0.5"), q);
        // 10 U and 0.5 U at most in fees. 4 U and 0.2 U of that are spent, 6.3 U can follow.
        (i.fee_in_cash, i.fee_hold) = (true, a("0.5"));
        i.filled = orders::Receipt {
            cash: a("4"),
            qty: a("8"),
            fee_asset: a("0.2"),
        };
        assert!(i.reserve(&c)?);
        type Set = fn(&mut Risk, &mut WalletRule, Amount);
        let limits: [(&str, Set, bool); 6] = [
            ("单场累计已满", |r, _, x| r.max_market = x, same_market),
            ("当日亏损额度不足", |r, _, x| r.loss = x, true),
            ("累计亏损额度不足", |r, _, x| r.total_loss = x, true),
            (
                orders::WALLET_MARKET_FULL,
                |_, w, x| w.max_market = Some(x),
                same_market && same_wallet,
            ),
            (
                orders::WALLET_OPEN_FULL,
                |_, w, x| w.max_open_cost = Some(x),
                same_wallet,
            ),
            (
                orders::WALLET_DAY_LOST,
                |_, w, x| w.daily_loss = Some(x),
                same_wallet,
            ),
        ];
        db::put(
            &c,
            "total_loss",
            &serde_json::json!({"since": 1, "net_wei": 0}),
        )?;
        let portfolio = orders::Portfolio::load(&c, &cfg, t)?;
        for (reason, set, counts) in limits {
            // For another buy of 5 U in `here`.
            let needs = a(if counts { "11.3" } else { "5" });
            for (cap, goes) in [(needs, true), (Amount(needs.0 - 1), false)] {
                let mut risk = Risk {
                    max_order: a("50"),
                    max_market: a("200"),
                    max_markets: 5,
                    loss: a("500"),
                    ..Risk::of(&cfg)
                };
                let mut rule = WalletRule::default();
                set(&mut risk, &mut rule, cap);
                let place = (here, who.as_str());
                let room = orders::Room::load(&c, &risk, Some(&rule), &portfolio, place, None, t)?;
                assert_eq!(room.free_cash(), portfolio.cash.minus(a("6.3"))?);
                let refused = room.refuses(a("5"), ZERO)?.map(|(why, _)| why);
                let want = (!goes).then_some(reason);
                assert_eq!(refused, want, "{market} {leader} {reason} {cap}");
            }
        }
    }
    Ok(())
}

/// What was spent in a market includes the positions that are closed and put aside. One of
/// them that cannot be read must not make room for another buy.
#[test]
fn a_closed_position_that_cannot_be_read_leaves_no_room() -> Result<()> {
    let cfg = Config::load("config.json")?;
    let w = Watchlist::load("watchlist.json")?;
    let e = Engine::new(&cfg, &w);
    let (gone, wallet) = (&w.accounts[0].address, &w.accounts[1].address);
    let m = market_zero_fee("5410050")?;
    let t = m.start + 30_000;
    let b = book_up(t, &[("0.5", "5000")], &[("0.5", "5000")]);
    let f = mk_fill(&m, wallet, 1, Direction::U, Side::Buy, "500", "0.5", t);
    for (mode, spent, damaged, reason) in [
        (CopyMode::Independent, "5", false, "BUY"),
        (CopyMode::Independent, "95", false, "单场累计已满"),
        (CopyMode::Independent, "95", true, "资金或风控限额"),
        (CopyMode::Independent, "5", true, "资金或风控限额"),
        (CopyMode::SingleLeader, "5", false, "集群去重或反手次数已满"),
        (CopyMode::SingleLeader, "5", true, "资金或风控限额"),
    ] {
        let case = format!("{mode:?} {spent} {damaged}");
        let mut c = db::memory()?;
        db::put(&c, "capital", &a("500"))?;
        save_risk(
            &c,
            &cfg,
            &Risk {
                copy_mode: mode,
                capital: a("500"),
                fixed: a("10"),
                ratio: ZERO,
                max_order: a("50"),
                max_market: a("100"),
                loss: a("500"),
                instant_follow: true,
                ..Risk::of(&cfg)
            },
        )?;
        let mut closed = serde_json::json!({
            "leader": gone, "dir": "U", "qty": "0", "basis": "0", "spent": spent,
            "opens": 1, "sold": true, "seq": 1,
        });
        if damaged {
            closed.as_object_mut().expect("a row").remove("seq");
        }
        db::put(&c, &format!("closed_pos:{}#{gone}", m.id), &closed)?;
        assert_eq!(ingest(&mut c, &e, &m, &b, &f, t)?, reason, "{case}");
        let note: Option<String> =
            c.query_row("SELECT max(detail) FROM decision_notes", [], |r| r.get(0))?;
        assert_eq!(
            note.is_some_and(|n| n.contains("读不出")),
            damaged,
            "{case}"
        );
    }
    Ok(())
}

/// 9. P1 audit regression: `db::prune` extracts bare market IDs from composite `"{market}#{leader}"`
///    open position keys so orderbook snapshots of open independent markets are never pruned.
#[test]
fn db_prune_preserves_books_for_composite_open_positions() -> Result<()> {
    let cfg = Config::load("config.json")?;
    let w = Watchlist::load("watchlist.json")?;
    let wa = w.accounts[0].address.clone();
    let m_open = market_zero_fee("5400099")?;
    let t_old = m_open.start + 30_000;
    let t_now = t_old + 30 * 86_400_000; // 30 days later (past retention cutoff)

    let mut c = db::memory()?;
    db::put(&c, "capital", &a("500"))?;
    let mut r = Risk::of(&cfg);
    r.copy_mode = CopyMode::Independent;
    r.capital = a("500");
    r.fixed = a("20");
    r.ratio = ZERO;
    r.max_order = a("50");
    r.max_market = a("100");
    r.max_markets = 2;
    r.loss = a("500");
    r.instant_follow = true;
    save_risk(&c, &cfg, &r)?;

    let e = Engine::new(&cfg, &w);
    let b = book_up(t_old, &[("0.5", "5000")], &[("0.5", "5000")]);
    assert_eq!(
        ingest(
            &mut c,
            &e,
            &m_open,
            &b,
            &mk_fill(
                &m_open,
                &wa,
                1,
                Direction::U,
                Side::Buy,
                "500",
                "0.5",
                t_old
            ),
            t_old
        )?,
        "BUY"
    );
    // Confirm the open position is stored under the composite key `5400099#<wa>`.
    assert!(
        Portfolio::load(&c, &cfg, t_old)?
            .positions
            .contains_key(&format!("5400099#{wa}"))
    );

    // Insert old orderbook rows for both the open independent market and an unrelated closed market.
    // That of the decision is there already.
    c.execute(
        "INSERT OR IGNORE INTO books(market,time_ms,observed_ms,snapshot) VALUES (?1,?2,?2,?3),(?4,?2,?2,?3)",
        rusqlite::params!["5400099", t_old, "{}", "5400098"],
    )?;

    let stats = db::prune(&mut c, t_now)?;
    assert_eq!(
        stats.books, 1,
        "only the unrelated market's old book should be pruned"
    );
    let remain_open: i64 = c.query_row(
        "SELECT count(*) FROM books WHERE market='5400099'",
        [],
        |r| r.get(0),
    )?;
    let remain_closed: i64 = c.query_row(
        "SELECT count(*) FROM books WHERE market='5400098'",
        [],
        |r| r.get(0),
    )?;
    assert_eq!(
        remain_open, 1,
        "open composite-key market book must be preserved"
    );
    assert_eq!(remain_closed, 0, "unrelated old market book must be pruned");
    Ok(())
}
