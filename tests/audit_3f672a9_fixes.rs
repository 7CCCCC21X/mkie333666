//! Comprehensive offline regression tests reproducing and verifying all 33 bugs (BUG 01–BUG 33)
//! plus the pre-round trading switch from the `3f672a9` deep audit report.
//! All tests are strictly offline and deterministic; no real keys, network calls, or live orders.

use anyhow::Result;
use predict_cluster::{
    check,
    config::{Account, Config, Watchlist, read_json},
    db,
    engine::{Engine, Observation, QUEUED_EXIT_TTL_MS},
    matches,
    monitor::Graph,
    orders::{self, ExecTiming, Intent, Portfolio, Quote, Status},
    protocol::{Book, Direction, Fill, Log, Market, Side, keccak},
    replay::Simulation,
    report, review,
    risk::{CopyMode, Risk, SizingMode, StreakState, WalletRule},
    study::{self, TimelineMarket},
    tier::{self, TierConfig, WalletMonitor},
    units::{Amount, ZERO},
};
use rusqlite::{Connection, params};
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

fn a(s: &str) -> Amount {
    s.parse().expect("valid decimal amount")
}

fn fixture_market(id: &str, start: i64) -> Result<Market> {
    let mut m = read_json::<Simulation>("simulation.json")?.market(Path::new("fixtures"))?;
    m.id = id.to_owned();
    m.start = start;
    m.end = start + 300_000;
    m.valid_until = m.end + 60_000;
    Ok(m)
}

fn book(time: i64, up_asks: &[(&str, &str)], up_bids: &[(&str, &str)]) -> Book {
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
    order_hash: Option<String>,
) -> Fill {
    let tx = keccak(format!("audit3f672a9:{}:{seq}:{wallet}", m.id));
    Fill {
        id: format!("56:{tx}:{seq}"),
        tx,
        block: 2000 + seq,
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
        hash: order_hash.unwrap_or_else(|| keccak(format!("ord3f672a9:{}:{seq}:{wallet}", m.id))),
    }
}

fn encode_fill_log(m: &Market, f: &Fill) -> Log {
    let sig =
        keccak("OrderFilled(bytes32,address,address,uint256,uint256,uint256,uint256,uint256)");
    let pad_addr = |addr: &str| {
        let hex = addr.trim_start_matches("0x");
        format!("0x{:0>64}", hex.to_ascii_lowercase())
    };
    let pad_u256 = |n: u128| format!("{n:064x}");
    let tok_str = m
        .tokens
        .iter()
        .find_map(|(k, d)| (*d == f.dir).then_some(k.as_str()))
        .unwrap_or("1");
    let tok = ethnum::U256::from_str_radix(tok_str, 10)
        .map(|v| format!("{v:064x}"))
        .unwrap_or_else(|_| pad_u256(1));
    let (a_word, b_word, c_word, d_word) = match f.side {
        Side::Buy => (pad_u256(0), tok, pad_u256(f.cash.0), pad_u256(f.qty.0)),
        Side::Sell => (tok, pad_u256(0), pad_u256(f.qty.0), pad_u256(f.cash.0)),
    };
    let counterparty = if f.taker {
        m.exchange.as_str()
    } else {
        "0x1111111111111111111111111111111111111111"
    };
    Log {
        address: m.exchange.clone(),
        transaction_hash: f.tx.clone(),
        block_number: format!("0x{:x}", f.block),
        log_index: format!("0x{:x}", f.index),
        block_timestamp: Some(format!("0x{:x}", f.time / 1000)),
        block_hash: Some(keccak(format!("blk3f:{}", f.block))),
        removed: false,
        topics: vec![
            sig,
            f.hash.clone(),
            pad_addr(&f.wallet),
            pad_addr(counterparty),
        ],
        data: format!("0x{a_word}{b_word}{c_word}{d_word}{}", pad_u256(f.fee.0)),
    }
}

fn empty_position(dir: Direction, leader: String) -> orders::Position {
    orders::Position {
        leader,
        dir,
        qty: ZERO,
        basis: ZERO,
        spent: ZERO,
        opens: 1,
        sold: false,
        seq: 1,
        leg_cost: ZERO,
        leg_proceeds: ZERO,
        buy_fee_shares: ZERO,
        rebate_shares: ZERO,
        buy_proof_height: 0,
        rebate_checked_height: 0,
        pre_buy_shares: ZERO,
        adds: 0,
        last_buy_ms: 0,
        buy_order_hashes: Vec::new(),
    }
}

fn save_risk(c: &Connection, cfg: &Config, r: &Risk) -> Result<()> {
    db::put(c, "risk_file", &Risk::of(cfg))?;
    db::put(c, "risk", r)?;
    let _ = predict_cluster::risk::bump_risk_version(c)?;
    Ok(())
}

/// BUG 01: Later-block manual share transfer is NEVER absorbed as a fee rebate into `pos.qty`,
/// whereas an exact same-block bounded surplus is recognized as a verifiable rebate.
#[test]
fn bug01_later_block_manual_shares_never_claimed_as_fee_rebate() -> Result<()> {
    let cfg = Config::load("config.json")?;
    let w = Watchlist::load("watchlist.json")?;
    let leader = w.accounts[0].address.clone();
    let t = 1_797_780_000_000i64;

    // Case 1: Snapshot at block 105 > buy_proof_height 100 with +0.5 manual shares -> MUST NOT claim!
    let mut c = db::memory()?;
    let mut pf = Portfolio::load(&c, &cfg, t)?;
    let mut pos = empty_position(Direction::U, leader.clone());
    pos.qty = a("419.9986");
    pos.basis = a("8.5714");
    pos.leg_cost = a("8.5714");
    pos.spent = a("8.5714");
    pos.buy_fee_shares = a("8.5714");
    pos.buy_proof_height = 100;
    pf.positions.insert("5364604".into(), pos);
    pf.save(&c)?;

    let applied = db::write(&mut c, |tx| {
        let mut pf = Portfolio::load(tx, &cfg, t)?;
        let app = orders::reconcile_fee_rebate_in(
            tx,
            &mut pf,
            "5364604",
            Direction::U,
            a("420.4986"),
            105,
            t,
        )?;
        pf.save(tx)?;
        Ok(app)
    })?;
    assert_eq!(
        applied, ZERO,
        "later-block manual transfer must NOT be claimed"
    );
    let pf_after = Portfolio::load(&c, &cfg, t)?;
    assert_eq!(pf_after.positions["5364604"].qty, a("419.9986"));
    assert_eq!(pf_after.positions["5364604"].rebate_shares, ZERO);
    assert_eq!(pf_after.positions["5364604"].rebate_checked_height, 100);
    let unattr: serde_json::Value =
        db::get(&c, "unattributed_shares:5364604:U")?.expect("unattributed_shares recorded");
    assert_eq!(unattr["extra"], "0.5");
    assert_eq!(unattr["snapshot_height"], 105);
    assert_eq!(unattr["buy_height"], 100);

    // Case 2: Exact same-block snapshot (height == 100) with bounded +0.85714 rebate -> claimed!
    let mut c2 = db::memory()?;
    let mut pf2 = Portfolio::load(&c2, &cfg, t)?;
    let mut pos2 = empty_position(Direction::U, leader);
    pos2.qty = a("419.9986");
    pos2.basis = a("8.5714");
    pos2.leg_cost = a("8.5714");
    pos2.spent = a("8.5714");
    pos2.buy_fee_shares = a("8.5714");
    pos2.buy_proof_height = 100;
    pf2.positions.insert("5364604".into(), pos2);
    pf2.save(&c2)?;

    let applied2 = db::write(&mut c2, |tx| {
        let mut pf = Portfolio::load(tx, &cfg, t)?;
        let app = orders::reconcile_fee_rebate_in(
            tx,
            &mut pf,
            "5364604",
            Direction::U,
            a("420.85574"),
            100,
            t,
        )?;
        pf.save(tx)?;
        Ok(app)
    })?;
    assert_eq!(applied2, a("0.85714"));
    let pf2_after = Portfolio::load(&c2, &cfg, t)?;
    assert_eq!(pf2_after.positions["5364604"].qty, a("420.85574"));
    assert_eq!(pf2_after.positions["5364604"].rebate_shares, a("0.85714"));
    Ok(())
}

/// BUG 02, BUG 03, BUG 04: Per-wallet sizingMode isolation, global-to-wallet impact detection,
/// global `max_adds == 0` hard kill-switch, and global `max_price` / `chase` hard ceilings.
#[test]
fn bug02_03_04_risk_wallet_rule_isolation_and_global_ceilings() -> Result<()> {
    let mut cfg = Config::load("config.json")?;
    cfg.cash = a("500");
    cfg.chase = a("0.01");
    cfg.max_price = a("0.80");
    let w = Watchlist::load("watchlist.json")?;
    let wa = w.accounts[0].address.clone();

    // BUG 02: Per-wallet sizing_mode works independently of global sizing_mode; changing global
    // sizing_mode flags `raises_for` and `wallet_rule_impacts` reports impacted wallets.
    let mut r_old = Risk::of(&cfg);
    r_old.ratio = a("0.1");
    r_old.max_order = a("50");
    r_old.sizing_mode = SizingMode::TargetShares;

    let mut r_new = r_old.clone();
    r_new.sizing_mode = SizingMode::TargetCash;
    assert!(
        r_old.raises_for(&r_new, false),
        "switching TargetShares -> TargetCash must be flagged as raising exposure"
    );

    let mut rules = BTreeMap::new();
    rules.insert(
        wa.clone(),
        WalletRule {
            ratio: Some(a("0.1")),
            sizing_mode: None, // inherits global sizing_mode!
            ..Default::default()
        },
    );
    let impacts = r_old.wallet_rule_impacts(&r_new, &rules);
    assert!(
        !impacts.is_empty(),
        "global sizing_mode change must warn about wallet rule inheriting global sizing_mode"
    );

    // Explicit per-wallet sizing_mode = TargetShares stays TargetShares even when global is TargetCash.
    let explicit_rule = WalletRule {
        ratio: Some(a("0.1")),
        sizing_mode: Some(SizingMode::TargetShares),
        ..Default::default()
    };
    let (budget, share_cap, _) = r_new.budget_for_wallet(
        a("85.714285"),
        a("2857.14285"),
        a("0.02"),
        a("500"),
        Some(&explicit_rule),
    )?;
    assert_eq!(share_cap, Some(a("285.714285")));
    assert!(
        budget <= a("6"),
        "TargetShares budget at 0.02 should be ~5.72 U, got {budget}"
    );

    // BUG 03: Global `max_adds == 0` is a hard kill-switch over per-wallet `max_adds = Some(3)`.
    let mut r_add = Risk::of(&cfg);
    r_add.max_adds = 0;
    let rule_adds = WalletRule {
        max_adds: Some(3),
        ..Default::default()
    };
    assert_eq!(r_add.effective_max_adds_for(Some(&rule_adds)), 0);
    r_add.max_adds = 1;
    assert_eq!(r_add.effective_max_adds_for(Some(&rule_adds)), 1);
    r_add.max_adds = 5;
    assert_eq!(r_add.effective_max_adds_for(Some(&rule_adds)), 3);

    // BUG 04: Global `max_price` and `cfg.chase` are hard ceilings over looser per-wallet rules.
    let mut r_cap = Risk::of(&cfg);
    r_cap.max_price = Some(a("0.80"));
    let loose_rule = WalletRule {
        max_price: Some(a("0.95")),
        chase: Some(a("0.05")),
        ..Default::default()
    };
    // Whoever sets them is told what holds instead.
    assert_eq!(
        loose_rule.overruled(&r_cap, &cfg),
        [
            "允许追价填的 0.05 高于全局的 0.01，按 0.01 生效",
            "最高买价填的 0.95 高于全局的 0.8，按 0.8 生效",
        ]
    );
    assert_eq!(
        r_cap.effective_max_price_for(&cfg, Some(&loose_rule)),
        a("0.80")
    );
    assert_eq!(
        r_cap.effective_chase_for(&cfg, a("0.50"), loose_rule.chase)?,
        a("0.01")
    );

    // End-to-end Engine verification of BUG 04 ceiling: target buys at 0.82 (under wallet's 0.95
    // but over global 0.80) -> MUST be blocked by global 0.80 ceiling!
    let mut c = db::memory()?;
    r_cap.instant_follow = true;
    r_cap.fixed = a("10");
    r_cap.max_order = a("10");
    r_cap.max_market = a("50");
    r_cap.loss = a("100");
    save_risk(&c, &cfg, &r_cap)?;
    db::put(
        &c,
        "wallet_rules",
        &BTreeMap::from([(wa.clone(), loose_rule)]),
    )?;
    let engine = Engine::new(&cfg, &w);
    let m = fixture_market("9100004", 1_797_780_000_000)?;
    let t1 = m.start + 10_000;
    let b = book(t1, &[("0.82", "500")], &[("0.81", "500")]);
    let f = mk_fill(
        &m,
        &wa,
        1,
        Direction::U,
        Side::Buy,
        a("82"),
        a("100"),
        t1,
        None,
    );
    let log = encode_fill_log(&m, &f);
    let d = db::write(&mut c, |tx| {
        engine.ingest(
            tx,
            Observation {
                fill: &f,
                market: &m,
                book: Some(&b),
                observed: t1,
                now: t1,
                history: false,
            },
            &log,
        )
    })?;
    assert_ne!(
        d.reason, "BUY",
        "global max_price 0.80 must block ask 0.82 despite wallet rule 0.95"
    );
    Ok(())
}

/// BUG 05 & BUG 06: Pending `limit_wait_ms` waits immediately invalidate on global risk change,
/// `instant_follow` off, WS reconnect (`bump_net_epoch`), and early target SELL arrival
/// (`notify_target_sell_seen`) BEFORE `sell_batch_ms` flushes.
#[test]
fn bug05_06_limit_wait_invalidation_and_sell_batch_race() -> Result<()> {
    let mut cfg = Config::load("config.json")?;
    cfg.cash = a("500");
    cfg.chase = a("0.01");
    let w = Watchlist::load("watchlist.json")?;
    let wa = w.accounts[0].address.clone();
    let m = fixture_market("9100005", 1_797_780_000_000)?;

    let queue_wait = |c: &mut Connection, engine: &Engine, seq: u64, t: i64| -> Result<()> {
        let b_high = book(t, &[("0.55", "500")], &[("0.50", "500")]);
        let f = mk_fill(
            &m,
            &wa,
            seq,
            Direction::U,
            Side::Buy,
            a("50"),
            a("100"),
            t,
            None,
        );
        let log = encode_fill_log(&m, &f);
        let d = db::write(c, |tx| {
            engine.ingest(
                tx,
                Observation {
                    fill: &f,
                    market: &m,
                    book: Some(&b_high),
                    observed: t,
                    now: t,
                    history: false,
                },
                &log,
            )
        })?;
        assert_eq!(d.reason, "等待限价回落", "expected wait queued");
        assert!(engine.has_waits());
        Ok(())
    };

    let setup = || -> Result<(Connection, Engine, Risk)> {
        let c = db::memory()?;
        let mut r = Risk::of(&cfg);
        r.instant_follow = true;
        r.fixed = a("10");
        r.max_order = a("10");
        r.max_market = a("50");
        r.loss = a("100");
        r.limit_wait_ms = 500;
        save_risk(&c, &cfg, &r)?;
        Ok((c, Engine::new(&cfg, &w), r))
    };

    let t0 = m.start + 10_000;
    let b_good = book(t0 + 100, &[("0.50", "500")], &[("0.49", "500")]);

    // 5a: Global risk version bump cancels wait.
    let (mut c, engine, mut r) = setup()?;
    queue_wait(&mut c, &engine, 1, t0)?;
    r.fixed = a("8");
    save_risk(&c, &cfg, &r)?;
    let out = db::write(&mut c, |tx| {
        engine.on_book_update(tx, &m, &b_good, t0 + 100)
    })?;
    assert!(
        out.is_empty(),
        "risk edit must cancel wait instead of filling"
    );
    assert!(!engine.has_waits());

    // 5b: WS reconnect (`bump_net_epoch`) cancels wait.
    let (mut c, engine, _) = setup()?;
    queue_wait(&mut c, &engine, 2, t0)?;
    engine.bump_net_epoch();
    let out = db::write(&mut c, |tx| {
        engine.on_book_update(tx, &m, &b_good, t0 + 100)
    })?;
    assert!(out.is_empty(), "WS disconnect/reconnect must cancel wait");
    assert!(!engine.has_waits());

    // 5c: `instant_follow` turned off cancels wait.
    let (mut c, engine, mut r) = setup()?;
    queue_wait(&mut c, &engine, 3, t0)?;
    r.instant_follow = false;
    db::put(&c, "risk", &r)?;
    let out = db::write(&mut c, |tx| {
        engine.on_book_update(tx, &m, &b_good, t0 + 100)
    })?;
    assert!(out.is_empty(), "disabling instant_follow must cancel wait");
    assert!(!engine.has_waits());

    // BUG 06: Target SELL arrives into sell-batch buffer (`notify_target_sell_seen`) BEFORE batch
    // flush -> queued BUY wait MUST immediately cancel on the favorable book tick instead of buying!
    let (mut c, engine, _) = setup()?;
    queue_wait(&mut c, &engine, 4, t0)?;
    engine.notify_target_sell_seen(&m.id, &wa, Direction::U, (1_000_000, 1), t0 + 50);
    let out = db::write(&mut c, |tx| {
        engine.on_book_update(tx, &m, &b_good, t0 + 100)
    })?;
    assert!(
        out.is_empty(),
        "early target SELL arrival must cancel waiting BUY immediately"
    );
    assert!(!engine.has_waits());
    let pf = Portfolio::load(&c, &cfg, t0 + 100)?;
    assert!(
        pf.positions.is_empty(),
        "must hold zero shares after cancelled wait"
    );
    Ok(())
}

/// BUG 07: Overlapping rolling windows copy ONLY uncopied incremental target fills (300+200 -> 50 U,
/// then after 300 expires, remaining 200 + new 300 -> 30 U incremental, total 80 U NOT 100 U).
#[test]
fn bug07_rolling_window_never_double_copies_overlapping_fills() -> Result<()> {
    let mut cfg = Config::load("config.json")?;
    cfg.cash = a("500");
    cfg.ratio = a("0.1");
    cfg.max_order = a("100");
    cfg.max_market = a("200");
    cfg.loss = a("500");
    cfg.trigger = a("500");
    cfg.window_ms = 3_000;
    let w = Watchlist::load("watchlist.json")?;
    let wa = w.accounts[0].address.clone();
    let m = fixture_market("9100007", 1_797_780_000_000)?;
    let mut c = db::memory()?;
    let mut r = Risk::of(&cfg);
    r.instant_follow = false;
    r.max_adds = 1;
    r.add_min_interval_ms = 0;
    save_risk(&c, &cfg, &r)?;
    let engine = Engine::new(&cfg, &w);

    let t1 = m.start + 10_000;
    let t2 = t1 + 1_000;
    let t3 = t1 + 3_500; // t1 expired (> 3000ms), t2 (200 U) still inside window!
    let b = |t: i64| book(t, &[("0.50", "5000")], &[("0.49", "5000")]);

    let f1 = mk_fill(
        &m,
        &wa,
        1,
        Direction::U,
        Side::Buy,
        a("300"),
        a("600"),
        t1,
        None,
    );
    let d1 = db::write(&mut c, |tx| {
        engine.ingest(
            tx,
            Observation {
                fill: &f1,
                market: &m,
                book: Some(&b(t1)),
                observed: t1,
                now: t1,
                history: false,
            },
            &encode_fill_log(&m, &f1),
        )
    })?;
    assert_eq!(d1.reason, "未首次跨线");

    let f2 = mk_fill(
        &m,
        &wa,
        2,
        Direction::U,
        Side::Buy,
        a("200"),
        a("400"),
        t2,
        None,
    );
    let d2 = db::write(&mut c, |tx| {
        engine.ingest(
            tx,
            Observation {
                fill: &f2,
                market: &m,
                book: Some(&b(t2)),
                observed: t2,
                now: t2,
                history: false,
            },
            &encode_fill_log(&m, &f2),
        )
    })?;
    assert_eq!(d2.reason, "BUY");
    let i1 = Intent::by_hash(&c, d2.intent.as_deref().unwrap())?.unwrap();
    assert_eq!(
        i1.requested,
        a("50"),
        "first crossing copies 10% of 500 U = 50 U"
    );

    // Second crossing: 200 U (already copied) + 300 U (new) = 500 U total -> MUST copy only 10% of 300 U = 30 U!
    let f3 = mk_fill(
        &m,
        &wa,
        3,
        Direction::U,
        Side::Buy,
        a("300"),
        a("600"),
        t3,
        None,
    );
    let d3 = db::write(&mut c, |tx| {
        engine.ingest(
            tx,
            Observation {
                fill: &f3,
                market: &m,
                book: Some(&b(t3)),
                observed: t3,
                now: t3,
                history: false,
            },
            &encode_fill_log(&m, &f3),
        )
    })?;
    assert_eq!(d3.reason, "BUY");
    let i2 = Intent::by_hash(&c, d3.intent.as_deref().unwrap())?.unwrap();
    assert_eq!(
        i2.requested,
        a("30"),
        "overlapping window must size ONLY uncopied 300 U -> 30 U (not 50 U)"
    );
    Ok(())
}

/// BUG 08: `verify_target` burst grace is bounded to `<= 16 blocks` AND `<= 60_000 ms` since the
/// last real on-chain comparison (not refreshed forever on stale snapshots).
#[test]
fn bug08_verify_target_burst_grace_bounded_at_60s() -> Result<()> {
    let cfg = Config::load("config.json")?;
    let w = Watchlist::load("watchlist.json")?;
    let wa = w.accounts[0].address.clone();
    let m = fixture_market("9100008", 1_797_780_000_000)?;
    let mut c = db::memory()?;
    let engine = Engine::new(&cfg, &w);
    let t0 = m.start + 10_000;

    // Seed real verified comparison at block 2001.
    let f1 = mk_fill(
        &m,
        &wa,
        1,
        Direction::U,
        Side::Buy,
        a("50"),
        a("100"),
        t0,
        None,
    );
    let _ = db::write(&mut c, |tx| {
        engine.ingest(
            tx,
            Observation {
                fill: &f1,
                market: &m,
                book: Some(&book(t0, &[("0.50", "500")], &[("0.49", "500")])),
                observed: t0,
                now: t0,
                history: true,
            },
            &encode_fill_log(&m, &f1),
        )
    })?;
    db::write(&mut c, |tx| {
        Engine::verify_target(tx, &m.id, &wa, 2001, [a("100"), ZERO], t0)
    })?;
    assert_eq!(
        db::get::<i64>(&c, &format!("real_verified:{}:{wa}", m.id))?,
        Some(t0)
    );
    assert_eq!(
        db::get::<i64>(&c, &format!("verified:{}:{wa}", m.id))?,
        Some(t0)
    );

    // Newer provisional fill at block 2005 (lag = 4 <= 16).
    let f2 = mk_fill(
        &m,
        &wa,
        5,
        Direction::U,
        Side::Buy,
        a("50"),
        a("100"),
        t0 + 34_000,
        None,
    );
    let _ = db::write(&mut c, |tx| {
        engine.ingest(
            tx,
            Observation {
                fill: &f2,
                market: &m,
                book: Some(&book(t0 + 34_000, &[("0.50", "500")], &[("0.49", "500")])),
                observed: t0 + 34_000,
                now: t0 + 34_000,
                history: true,
            },
            &encode_fill_log(&m, &f2),
        )
    })?;

    // Within 60s (`t0 + 34_000`, block 2001 < 2005, lag=4): grace refreshes `verified`, NOT `real_verified`!
    db::write(&mut c, |tx| {
        Engine::verify_target(tx, &m.id, &wa, 2001, [a("100"), ZERO], t0 + 34_000)
    })?;
    assert_eq!(
        db::get::<i64>(&c, &format!("verified:{}:{wa}", m.id))?,
        Some(t0 + 34_000)
    );
    assert_eq!(
        db::get::<i64>(&c, &format!("real_verified:{}:{wa}", m.id))?,
        Some(t0),
        "grace snapshot must NOT refresh real_verified timestamp"
    );

    // Past 60s (`t0 + 65_000`, still behind block 2005): grace MUST expire (`verified` stays stale at t0 + 34_000)!
    db::write(&mut c, |tx| {
        Engine::verify_target(tx, &m.id, &wa, 2001, [a("100"), ZERO], t0 + 65_000)
    })?;
    assert_eq!(
        db::get::<i64>(&c, &format!("verified:{}:{wa}", m.id))?,
        Some(t0 + 34_000),
        "BUG 08: burst grace past 60s must NOT keep refreshing verified timestamp"
    );
    Ok(())
}

/// BUG 09: In `CopyMode::Independent`, Wallet B's SELL while Wallet A has a PENDING intent on the
/// same market queues into `pending_exits`, then drains automatically once Wallet A's intent ends.
#[test]
fn bug09_independent_mode_pending_exit_queues_and_drains() -> Result<()> {
    let mut cfg = Config::load("config.json")?;
    cfg.cash = a("500");
    cfg.max_order = a("50");
    cfg.max_market = a("200");
    cfg.loss = a("500");
    let w = Watchlist::load("watchlist.json")?;
    let wa = w.accounts[0].address.clone();
    let wb = w.accounts[1].address.clone();
    let m = fixture_market("9100009", 1_797_780_000_000)?;
    let mut c = db::memory()?;
    let mut r = Risk::of(&cfg);
    r.instant_follow = true;
    r.copy_mode = CopyMode::Independent;
    r.fixed = a("10");
    r.max_order = a("50");
    r.max_market = a("200");
    r.loss = a("500");
    save_risk(&c, &cfg, &r)?;
    let engine = Engine::new(&cfg, &w);
    let t0 = m.start + 10_000;
    let bk = book(t0, &[("0.50", "1000")], &[("0.49", "1000")]);

    // Both A and B open Up positions on market `m`.
    for (seq, wal) in [(1u64, &wa), (2u64, &wb)] {
        let f = mk_fill(
            &m,
            wal,
            seq,
            Direction::U,
            Side::Buy,
            a("50"),
            a("100"),
            t0,
            None,
        );
        let d = db::write(&mut c, |tx| {
            engine.ingest(
                tx,
                Observation {
                    fill: &f,
                    market: &m,
                    book: Some(&bk),
                    observed: t0,
                    now: t0,
                    history: false,
                },
                &encode_fill_log(&m, &f),
            )
        })?;
        assert_eq!(d.reason, "BUY");
    }

    // Simulate an in-flight PENDING order owned by Wallet A on market `m`.
    let fa_pend = mk_fill(
        &m,
        &wa,
        9,
        Direction::U,
        Side::Sell,
        a("5"),
        a("10"),
        t0 + 1_000,
        None,
    );
    let q_pend = Quote {
        qty: a("10"),
        cash: a("4.9"),
        fee: ZERO,
        avg: a("0.49"),
        worst: a("0.49"),
        full: true,
        ..Default::default()
    };
    let pend = Intent::plan(&fa_pend, 99, a("10"), a("0.46"), a("0.49"), q_pend);
    c.execute(
        "INSERT INTO intents VALUES(?,?,?,?,?,?)",
        params![
            pend.id,
            pend.hash,
            pend.market,
            "PENDING",
            pend.source,
            serde_json::to_string(&pend)?
        ],
    )?;

    // Wallet B exits 100% while Wallet A's order is PENDING -> MUST queue in `pending_exits`!
    let fb_sell = mk_fill(
        &m,
        &wb,
        10,
        Direction::U,
        Side::Sell,
        a("49"),
        a("100"),
        t0 + 2_000,
        None,
    );
    let d_sell = db::write(&mut c, |tx| {
        engine.ingest(
            tx,
            Observation {
                fill: &fb_sell,
                market: &m,
                book: Some(&book(t0 + 2_000, &[("0.50", "1000")], &[("0.49", "1000")])),
                observed: t0 + 2_000,
                now: t0 + 2_000,
                history: false,
            },
            &encode_fill_log(&m, &fb_sell),
        )
    })?;
    assert_eq!(d_sell.reason, "等待退出排队");
    assert!(engine.has_pending_exits_for(&m.id));

    // Wallet A's pending order terminates -> drain_pending_exits executes Wallet B's exit!
    c.execute(
        "UPDATE intents SET status='CANCELLED' WHERE hash=?",
        [&pend.hash],
    )?;
    let b_after = book(t0 + 2_500, &[("0.50", "1000")], &[("0.49", "1000")]);
    let drained = db::write(&mut c, |tx| {
        engine.drain_pending_exits(tx, &m, Some(&b_after), t0 + 2_500)
    })?;
    assert_eq!(drained.len(), 1);
    assert_eq!(drained[0].reason, "SELL");
    assert!(!engine.has_pending_exits_for(&m.id));
    let pf = Portfolio::load(&c, &cfg, t0 + 2_500)?;
    assert_eq!(
        pf.find_open_for(&m.id, &wb).map_or(ZERO, |(_, p)| p.qty),
        ZERO
    );
    Ok(())
}

/// BUG 11 & BUG 12: Paper partial sell with sellable leftover writes `exit_gap` + pauses;
/// early full sell at a loss + subsequent `settle()` counts loss/streak ONCE (no double counting).
#[test]
fn bug11_12_partial_sell_exit_gap_and_no_double_streak_counting() -> Result<()> {
    let mut cfg = Config::load("config.json")?;
    cfg.cash = a("500");
    cfg.fixed = a("10");
    cfg.max_order = a("10");
    cfg.max_market = a("50");
    cfg.loss = a("100");
    let w = Watchlist::load("watchlist.json")?;
    let wa = w.accounts[0].address.clone();
    let m = fixture_market("9100011", 1_797_780_000_000)?;
    let mut c = db::memory()?;
    let mut r = Risk::of(&cfg);
    r.instant_follow = true;
    r.max_loss_streak = 2;
    save_risk(&c, &cfg, &r)?;
    let engine = Engine::new(&cfg, &w);
    let t0 = m.start + 10_000;

    // Open ~20 shares at 0.50.
    let f1 = mk_fill(
        &m,
        &wa,
        1,
        Direction::U,
        Side::Buy,
        a("50"),
        a("100"),
        t0,
        None,
    );
    let d1 = db::write(&mut c, |tx| {
        engine.ingest(
            tx,
            Observation {
                fill: &f1,
                market: &m,
                book: Some(&book(t0, &[("0.50", "500")], &[("0.49", "500")])),
                observed: t0,
                now: t0,
                history: false,
            },
            &encode_fill_log(&m, &f1),
        )
    })?;
    assert_eq!(d1.reason, "BUY");

    // BUG 11: Target sells 100%, but bid depth only covers 5 shares -> partial sell MUST record
    // `exit_gap` and pause opening, once the rest has waited its time for better bids!
    let f2 = mk_fill(
        &m,
        &wa,
        2,
        Direction::U,
        Side::Sell,
        a("48"),
        a("100"),
        t0 + 2_000,
        None,
    );
    let d2 = db::write(&mut c, |tx| {
        engine.ingest(
            tx,
            Observation {
                fill: &f2,
                market: &m,
                book: Some(&book(t0 + 2_000, &[("0.50", "500")], &[("0.48", "5")])),
                observed: t0 + 2_000,
                now: t0 + 2_000,
                history: false,
            },
            &encode_fill_log(&m, &f2),
        )
    })?;
    assert_eq!(d2.reason, "SELL");
    assert!(!db::flag(&c, "pause")?, "the rest is still being tried");
    let over = t0 + 2_000 + QUEUED_EXIT_TTL_MS + 1;
    assert_eq!(
        db::write(&mut c, |tx| engine.expire_pending_exits(tx, over))?,
        1
    );
    assert!(
        db::flag(&c, "pause")?,
        "partial sell with sellable leftover must pause opening"
    );
    let gap: serde_json::Value =
        db::get(&c, &format!("exit_gap:{}", m.id))?.expect("exit_gap saved");
    assert!(gap["gap_qty"].as_str().unwrap().parse::<Amount>()? > a("10"));

    // BUG 12: Separate market — full early sell at a loss, THEN `settle()` -> global_losses MUST be 1, NOT 2!
    let mut c2 = db::memory()?;
    save_risk(&c2, &cfg, &r)?;
    let m2 = fixture_market("9100012", 1_797_780_300_000)?;
    let t2 = m2.start + 10_000;
    let fb = mk_fill(
        &m2,
        &wa,
        1,
        Direction::U,
        Side::Buy,
        a("50"),
        a("100"),
        t2,
        None,
    );
    let _ = db::write(&mut c2, |tx| {
        engine.ingest(
            tx,
            Observation {
                fill: &fb,
                market: &m2,
                book: Some(&book(t2, &[("0.50", "500")], &[("0.40", "500")])),
                observed: t2,
                now: t2,
                history: false,
            },
            &encode_fill_log(&m2, &fb),
        )
    })?;
    let fs = mk_fill(
        &m2,
        &wa,
        2,
        Direction::U,
        Side::Sell,
        a("40"),
        a("100"),
        t2 + 2_000,
        None,
    );
    let ds = db::write(&mut c2, |tx| {
        engine.ingest(
            tx,
            Observation {
                fill: &fs,
                market: &m2,
                book: Some(&book(t2 + 2_000, &[("0.42", "500")], &[("0.40", "500")])),
                observed: t2 + 2_000,
                now: t2 + 2_000,
                history: false,
            },
            &encode_fill_log(&m2, &fs),
        )
    })?;
    assert_eq!(ds.reason, "SELL");
    let st_mid = StreakState::load(&c2, t2 + 2_000)?;
    assert_eq!(st_mid.global_losses, 1, "early full loss close counts once");
    assert!(
        !db::flag(&c2, "pause")?,
        "1 loss < max_loss_streak 2 must NOT pause"
    );

    db::write(&mut c2, |tx| {
        orders::settle(tx, &cfg, &m2, Direction::D, m2.end + 1_000)
    })?;
    let st_end = StreakState::load(&c2, m2.end + 1_000)?;
    assert_eq!(
        st_end.global_losses, 1,
        "settle() after full early sell MUST NOT double-count streak"
    );
    assert!(
        !db::flag(&c2, "pause")?,
        "no spurious streak pause after settle()"
    );
    Ok(())
}

/// BUG 13: External `+100 U` deposit does NOT wipe pending `60 U` winning redemption; subsequent
/// `+60 U` redemption consumes the exact `60 U` lot cleanly.
#[test]
fn bug13_external_deposit_preserves_unredeemed_payout_lot() -> Result<()> {
    let cfg = Config::load("config.json")?;
    let w = Watchlist::load("watchlist.json")?;
    let wa = w.accounts[0].address.clone();
    let m = fixture_market("9100013", 1_797_780_000_000)?;
    let mut c = db::memory()?;
    db::put(&c, "live", &true)?;
    db::put(&c, "execution_cash", &"100")?;
    let mut pf = Portfolio::load(&c, &cfg, m.start)?;
    pf.cash = a("100");
    let mut pos = empty_position(Direction::U, wa);
    pos.qty = a("60");
    pos.basis = a("30");
    pos.leg_cost = a("30");
    pos.spent = a("30");
    pf.positions.insert(m.id.clone(), pos);
    pf.save(&c)?;

    // Settle winning market -> 60 U unredeemed lot added, baseline anchored at 100 U.
    db::write(&mut c, |tx| {
        orders::settle(tx, &cfg, &m, Direction::U, m.end + 1_000)
    })?;
    assert_eq!(orders::live_unredeemed(&c, a("100"))?, a("60"));

    // User deposits +100 U externally (cash becomes 200 U) -> NOT a 60 U redemption!
    db::write(&mut c, |tx| {
        orders::reconcile_unredeemed(tx, a("200"), false)
    })?;
    assert_eq!(
        orders::live_unredeemed(&c, a("200"))?,
        a("60"),
        "external +100 U deposit must NOT shrink 60 U unredeemed payout"
    );
    assert_eq!(
        orders::unexplained_cash_delta(&c, a("200"))?,
        a("100").0 as i128
    );

    // Later, Predict redeems the 60 U winning lot -> cash steps 200 -> 260 U (+60 U step matches lot!).
    db::write(&mut c, |tx| {
        orders::reconcile_unredeemed(tx, a("260"), false)
    })?;
    assert_eq!(
        orders::live_unredeemed(&c, a("260"))?,
        ZERO,
        "exact +60 U redemption step must clear the 60 U lot"
    );

    // Second-pass Finding 6: If another market settles right after an unexplained deposit + redemption
    // (before `reconcile_unredeemed` runs), `orders::settle()` must also match via `step_gain` so the
    // redeemed lot is not orphaned while preserving `unexplained_cash_delta`.
    let m2 = fixture_market("9100014", m.end + 60_000)?;
    let m3 = fixture_market("9100015", m2.end + 60_000)?;
    db::put(&c, "execution_cash", &"100")?;
    db::put(&c, "live_cash_baseline", &a("100").0.to_string())?;
    db::put(&c, "unredeemed_last_cash", &a("100").0.to_string())?;
    let mut pf2 = Portfolio::load(&c, &cfg, m2.start)?;
    pf2.cash = a("100");
    let mut p2 = empty_position(Direction::U, w.accounts[0].address.clone());
    p2.qty = a("40");
    p2.basis = a("20");
    p2.leg_cost = a("20");
    p2.spent = a("20");
    pf2.positions.insert(m2.id.clone(), p2);
    let mut p3 = empty_position(Direction::U, w.accounts[0].address.clone());
    p3.qty = a("20");
    p3.basis = a("10");
    p3.leg_cost = a("10");
    p3.spent = a("10");
    pf2.positions.insert(m3.id.clone(), p3);
    pf2.save(&c)?;

    // m2 settles winning 40 U.
    db::write(&mut c, |tx| {
        orders::settle(tx, &cfg, &m2, Direction::U, m2.end + 1_000)
    })?;
    assert_eq!(orders::live_unredeemed(&c, a("100"))?, a("40"));
    // Unexplained external +15 U deposit seen at cash = 115 U.
    db::write(&mut c, |tx| {
        orders::reconcile_unredeemed(tx, a("115"), true)
    })?;
    assert_eq!(orders::live_unredeemed(&c, a("115"))?, a("40"));
    // m2's 40 U redeems -> execution_cash becomes 155 U, then m3 settles losing (0 U) BEFORE reconcile_unredeemed!
    db::put(&c, "execution_cash", &"155")?;
    db::put(&c, "cash_dirty", &false)?;
    db::write(&mut c, |tx| {
        orders::settle(tx, &cfg, &m3, Direction::D, m3.end + 1_000)
    })?;
    assert_eq!(
        orders::live_unredeemed(&c, a("155"))?,
        ZERO,
        "settle() step_gain fallback must retire the 40 U redeemed lot after external +15 U deposit"
    );
    assert_eq!(
        orders::unexplained_cash_delta(&c, a("155"))?,
        a("15").0 as i128,
        "settle() must keep the +15 U unexplained external deposit visible"
    );
    Ok(())
}

/// BUG 14, BUG 15, BUG 16: `capital_breakdown_for` includes partial-sell realized PnL, reflects
/// per-wallet rule ceilings in `next_executable_buy` & `risk_warnings`, and reconciles
/// `daily_risk_used + daily_loss_room == daily_loss_cap` including `pending_buy_hold`.
#[test]
fn bug14_15_16_capital_breakdown_partial_pnl_wallet_rules_and_daily_risk() -> Result<()> {
    let mut cfg = Config::load("config.json")?;
    cfg.cash = a("100");
    cfg.fixed = a("5");
    cfg.max_order = a("50");
    cfg.max_market = a("100");
    cfg.loss = a("100");
    let w = Watchlist::load("watchlist.json")?;
    let wa = w.accounts[0].address.clone();
    let now_ms = predict_cluster::units::now();
    let c = db::memory()?;
    let mut r = Risk::of(&cfg);
    r.fixed = a("5");
    r.max_order = a("50");
    r.loss = a("100");
    save_risk(&c, &cfg, &r)?;

    // Wallet A has per-wallet fixed = 40 U (40% of 100 U cash, > global fixed 5 U).
    db::put(
        &c,
        "wallet_rules",
        &BTreeMap::from([(
            wa.clone(),
            WalletRule {
                fixed: Some(a("40")),
                ..Default::default()
            },
        )]),
    )?;

    // Open position with partial sell already realized +8 U (leg_cost 50, remaining basis 20 -> sold_cost 30, leg_proceeds 38 -> +8 U!).
    let mut pf = Portfolio::load(&c, &cfg, now_ms)?;
    pf.cash = a("100");
    pf.loss = a("10");
    let mut pos = empty_position(Direction::U, wa.clone());
    pos.qty = a("40");
    pos.basis = a("20");
    pos.leg_cost = a("50");
    pos.leg_proceeds = a("38");
    pos.spent = a("50");
    pos.last_buy_ms = now_ms - 5_000;
    pf.positions.insert("5390014".into(), pos);
    pf.save(&c)?;

    // Pending BUY reserving 14 U principal + 1 U fee_hold = 15 U.
    let mp = fixture_market("5390015", now_ms - 30_000)?;
    let fp = mk_fill(
        &mp,
        &wa,
        1,
        Direction::U,
        Side::Buy,
        a("50"),
        a("100"),
        now_ms - 2_000,
        None,
    );
    let qp = Quote {
        qty: a("28"),
        cash: a("14"),
        fee: a("1"),
        avg: a("0.50"),
        worst: a("0.50"),
        full: true,
        ..Default::default()
    };
    let mut pend = Intent::plan(&fp, 1, a("14"), a("0.50"), a("0.50"), qp);
    pend.fee_in_cash = true;
    pend.fee_hold = a("1");
    c.execute(
        "INSERT INTO intents VALUES(?,?,?,?,?,?)",
        params![
            pend.id,
            pend.hash,
            pend.market,
            "PENDING",
            pend.source,
            serde_json::to_string(&pend)?
        ],
    )?;

    let perf = review::overview_summary(&c, &cfg, &w, now_ms)?;
    let cb = report::capital_breakdown_for(&c, &cfg, Some(&w), now_ms, Some(&perf))?;

    // BUG 14: Partial realized PnL = +8 U surfaced and added into realized_pnl_today/total.
    assert_eq!(cb["partial_realized_pnl"], "+8");
    assert_eq!(cb["realized_pnl_today"], "+8");
    assert_eq!(cb["realized_pnl_total"], "+8");

    // BUG 15: `next_executable_buy` reflects Wallet A's 40 U (vs global 5 U), and high-risk warning fires!
    assert_eq!(cb["global_next_executable_buy"], "5");
    assert_eq!(cb["next_executable_buy"], "40");
    let warns = cb["risk_warnings"].as_array().unwrap();
    assert!(
        warns
            .iter()
            .any(|v| v.as_str().unwrap_or("").contains("40")),
        "risk_warnings must flag per-wallet 40 U order size: {warns:?}"
    );

    // BUG 16: daily_risk_used (10 + 20 + 15 = 45) + daily_loss_room (55) == daily_loss_cap (100)!
    assert_eq!(cb["daily_loss_realized"], "10");
    assert_eq!(cb["daily_risk_used"], "45");
    assert_eq!(cb["daily_loss_used"], "45");
    assert_eq!(cb["daily_loss_room"], "55");
    assert_eq!(cb["daily_loss_cap"], "100");

    let bal_txt = check::balance_page(&c, &cfg, &w, now_ms)?;
    assert!(bal_txt.contains("部分平仓已实现：+8 U"), "{bal_txt}");
    assert!(bal_txt.contains("已占 45 / 100 U"), "{bal_txt}");
    assert!(
        bal_txt.contains("下一单最高可执行：40 U（全局默认 5 U"),
        "{bal_txt}"
    );
    Ok(())
}

/// BUG 17 & BUG 19: Dynamic shrink validates 5-sig-fig quantized size against `min_fill_ratio` &
/// `min_value`; `add_no_raise_avg_cost` clamps `intent.limit` to the highest fee-inclusive tick
/// `<= cur_avg` BEFORE signing.
#[test]
fn bug17_19_shrink_5sig_quantization_and_fee_inclusive_addon_limit_clamp() -> Result<()> {
    // BUG 17 unit verification of `quantize_5sig`: 123456.78 -> 123450 (floor to 5 sig figs).
    assert_eq!(orders::quantize_5sig(a("123456.78")), a("123450"));
    assert_eq!(orders::quantize_5sig(a("9.99999")), a("9.9999"));

    let mut cfg = Config::load("config.json")?;
    cfg.cash = a("500");
    cfg.fixed = a("10");
    cfg.max_order = a("50");
    cfg.max_market = a("200");
    cfg.loss = a("500");
    cfg.chase = a("0.05");
    let w = Watchlist::load("watchlist.json")?;
    let wa = w.accounts[0].address.clone();
    let m = fixture_market("9100017", 1_797_780_000_000)?;
    let t0 = m.start + 10_000;

    // BUG 19: Initial entry at ask 0.50 (with legacy taker fee, fee-inclusive avg cost > 0.50).
    // Then target buys again at 0.52 (with chase +0.05 -> unclamped limit would be 0.57!).
    // With `add_no_raise_avg_cost = true`, our add-on BUY `intent.limit` MUST be clamped `<= cur_avg`!
    let mut c = db::memory()?;
    let mut r = Risk::of(&cfg);
    r.instant_follow = true;
    r.max_adds = 1;
    r.add_min_interval_ms = 0;
    r.add_no_raise_avg_cost = true;
    save_risk(&c, &cfg, &r)?;
    let engine = Engine::new(&cfg, &w);

    let f1 = mk_fill(
        &m,
        &wa,
        1,
        Direction::U,
        Side::Buy,
        a("50"),
        a("100"),
        t0,
        None,
    );
    let d1 = db::write(&mut c, |tx| {
        engine.ingest(
            tx,
            Observation {
                fill: &f1,
                market: &m,
                book: Some(&book(t0, &[("0.50", "500")], &[("0.49", "500")])),
                observed: t0,
                now: t0,
                history: false,
            },
            &encode_fill_log(&m, &f1),
        )
    })?;
    assert_eq!(d1.reason, "BUY");
    let pf1 = Portfolio::load(&c, &cfg, t0)?;
    let p1 = &pf1.positions[&m.id];
    let cur_avg = p1.basis.ratio(predict_cluster::units::ONE, p1.qty)?;

    // Add-on signal with target VWAP 0.52 and book ask 0.49 (cheaper than cur_avg) -> fills,
    // AND signed `intent.limit` is strictly `<= cur_avg` (NOT 0.52 + 0.05 = 0.57)!
    let f2 = mk_fill(
        &m,
        &wa,
        2,
        Direction::U,
        Side::Buy,
        a("52"),
        a("100"),
        t0 + 2_000,
        None,
    );
    let d2 = db::write(&mut c, |tx| {
        engine.ingest(
            tx,
            Observation {
                fill: &f2,
                market: &m,
                book: Some(&book(t0 + 2_000, &[("0.49", "500")], &[("0.48", "500")])),
                observed: t0 + 2_000,
                now: t0 + 2_000,
                history: false,
            },
            &encode_fill_log(&m, &f2),
        )
    })?;
    assert_eq!(d2.reason, "BUY");
    let add_intent = Intent::by_hash(&c, d2.intent.as_deref().unwrap())?.unwrap();
    assert!(add_intent.is_add);
    assert!(
        add_intent.limit <= cur_avg,
        "BUG 19: signed add-on limit {} must be clamped <= cur_avg {}",
        add_intent.limit,
        cur_avg
    );

    // Add-on signal when ask 0.51 would raise avg cost -> rejected with ADDON_COST_GUARD!
    r.max_adds = 2;
    save_risk(&c, &cfg, &r)?;
    let f3 = mk_fill(
        &m,
        &wa,
        3,
        Direction::U,
        Side::Buy,
        a("52"),
        a("100"),
        t0 + 4_000,
        None,
    );
    let d3 = db::write(&mut c, |tx| {
        engine.ingest(
            tx,
            Observation {
                fill: &f3,
                market: &m,
                book: Some(&book(t0 + 4_000, &[("0.51", "500")], &[("0.50", "500")])),
                observed: t0 + 4_000,
                now: t0 + 4_000,
                history: false,
            },
            &encode_fill_log(&m, &f3),
        )
    })?;
    assert_eq!(d3.reason, "集群去重或反手次数已满");
    assert_eq!(
        d3.diag.as_ref().map(|d| d.cause_code.as_str()),
        Some("ADDON_COST_GUARD")
    );
    Ok(())
}

/// BUG 21, BUG 22, BUG 23, BUG 24: `pick_due_signers` never panics with `review_ms < 500`,
/// never starves watch-only wallets behind 80+ followed wallets, disables dormant timers cleanly,
/// and `matches::record` deduplicates signer+maker views of the same REST leg.
#[test]
fn bug21_22_23_24_tier_scheduler_and_rest_dedup() -> Result<()> {
    let mut cfg = Config::load("config.json")?;
    let w = Watchlist::load("watchlist.json")?;
    let now_ms = 1_797_780_000_000i64;

    // BUG 21: `cfg.review_ms = 200` (< 500 ms floor) must NOT panic in clamp!
    cfg.review_ms = 200;
    let c = db::memory()?;
    let mut tc = TierConfig::load(&c)?;
    tc.enabled = true;
    tc.save(&c, "test")?;
    let targets0: BTreeSet<String> = w.accounts.iter().map(|a| a.address.clone()).collect();
    let (picked, _) = tier::pick_due_signers(&c, &cfg, &w, &targets0, now_ms, 8)?;
    assert!(!picked.is_empty());

    // BUG 22: 85 freshly due followed wallets (already checked once) + 1 watch-only wallet overdue
    // by >= 2x its tier interval -> watch-only wallet MUST be scheduled (no starvation)!
    let c2 = db::memory()?;
    cfg.review_ms = 5_000;
    let mut tc2 = TierConfig::load(&c2)?;
    tc2.enabled = true;
    tc2.save(&c2, "test")?;
    let mut g = Graph::load(&c2, &w)?;
    let mut extra_follow = Vec::new();
    let mut all_targets = BTreeSet::new();
    for idx in 0..85usize {
        let addr = format!("0x{:040x}", 0x1000 + idx);
        g.accounts.insert(
            addr.clone(),
            Account {
                address: addr.clone(),
                name: format!("F{idx}"),
                group: "discovered".into(),
                paper_signal: false,
            },
        );
        extra_follow.push(addr.clone());
        all_targets.insert(addr.clone());
        // Already checked recently, freshly due (only 100ms overdue).
        db::put(
            &c2,
            &format!("activity_status:{addr}"),
            &predict_cluster::follow::WalletActivityStatus {
                last_checked_ms: now_ms - 30_100,
                last_ok_ms: Some(now_ms - 30_100),
                ..Default::default()
            },
        )?;
        let st = WalletMonitor {
            next_poll_ms: now_ms - 100,
            ..Default::default()
        };
        st.save_one(&c2, &addr)?;
    }
    let watch_addr = format!("0x{:040x}", 0x9999);
    g.accounts.insert(
        watch_addr.clone(),
        Account {
            address: watch_addr.clone(),
            name: "WatchOnly".into(),
            group: "discovered".into(),
            paper_signal: false,
        },
    );
    all_targets.insert(watch_addr.clone());
    g.save(&c2)?;
    db::put(&c2, "follow_extra", &extra_follow)?;
    // Watch-only wallet was previously checked and is now overdue by 6 hours (> 2x interval!).
    db::put(
        &c2,
        &format!("activity_status:{watch_addr}"),
        &predict_cluster::follow::WalletActivityStatus {
            last_checked_ms: now_ms - 10 * 3_600_000,
            last_ok_ms: Some(now_ms - 10 * 3_600_000),
            ..Default::default()
        },
    )?;
    let watch_st = WalletMonitor {
        next_poll_ms: now_ms - 6 * 3_600_000,
        ..Default::default()
    };
    watch_st.save_one(&c2, &watch_addr)?;
    let (batch, _) = tier::pick_due_signers(&c2, &cfg, &w, &all_targets, now_ms, 8)?;
    assert!(
        batch.iter().any(|s| s == &watch_addr),
        "BUG 22: severely overdue watch-only wallet must not starve behind 85 followed wallets: {batch:?}"
    );

    // BUG 23: Turning TierConfig off (`enabled: true -> false`) immediately clears dormant
    // `next_poll_ms` timers so previously dormant wallets become immediately schedulable!
    let dormant_addr = format!("0x{:040x}", 0x8888);
    let mut g3 = Graph::load(&c2, &w)?;
    g3.accounts.insert(
        dormant_addr.clone(),
        Account {
            address: dormant_addr.clone(),
            name: "DormantTest".into(),
            group: "discovered".into(),
            paper_signal: false,
        },
    );
    g3.save(&c2)?;
    let future_st = WalletMonitor {
        next_poll_ms: now_ms + 3_600_000,
        next_balance_ms: now_ms + 3_600_000,
        ..Default::default()
    };
    future_st.save_one(&c2, &dormant_addr)?;
    tc2.enabled = false;
    tc2.save(&c2, "test")?;
    let cleared = WalletMonitor::load_one(&c2, &dormant_addr)?;
    assert_eq!(
        cleared.next_poll_ms, 0,
        "disabling tiering must clear next_poll_ms"
    );
    assert_eq!(
        cleared.next_balance_ms, 0,
        "disabling tiering must clear next_balance_ms"
    );

    // BUG 24: Ingesting a REST match under `signer` then again under `maker` produces 0 duplicate
    // `raw` rows and 0 double-counting in `totals`, while updating `last_bet_rest:{maker}`.
    let mut c4 = db::memory()?;
    let m = fixture_market("9100024", 1_797_780_000_000)?;
    let signer = "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    let maker = "0xbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    let tok_u = m
        .tokens
        .iter()
        .find_map(|(k, d)| (*d == Direction::U).then_some(k.clone()))
        .unwrap();
    let event_both = json!({
        "transactionHash": keccak("rest-dedup-tx2"),
        "executedAt": "2026-12-20T12:00:00Z",
        "market": { "id": m.id },
        "taker": {
            "signer": signer,
            "maker": maker,
            "quoteType": "Bid",
            "hash": keccak("rest-dedup-order2"),
            "price": "0.50",
            "amount": "10000000000000000000",
            "positionId": tok_u
        },
        "makers": []
    });
    // Pass 1: only `signer` watched.
    let s1 = BTreeSet::from([signer.to_owned()]);
    db::write(&mut c4, |tx| {
        matches::record(
            tx,
            &m,
            &event_both,
            &s1,
            cfg.rest_amount_unit,
            now_ms,
            cfg.overlap_ms,
        )?;
        Ok(())
    })?;
    let raw_1: i64 = c4.query_row("SELECT count(*) FROM raw WHERE source='rest'", [], |r| {
        r.get(0)
    })?;
    assert_eq!(raw_1, 1);

    // Pass 2: now `maker` is ALSO watched; replaying the same REST event MUST NOT duplicate raw or totals!
    let s2 = BTreeSet::from([signer.to_owned(), maker.to_owned()]);
    db::write(&mut c4, |tx| {
        matches::record(
            tx,
            &m,
            &event_both,
            &s2,
            cfg.rest_amount_unit,
            now_ms + 1_000,
            cfg.overlap_ms,
        )?;
        Ok(())
    })?;
    let raw_2: i64 = c4.query_row("SELECT count(*) FROM raw WHERE source='rest'", [], |r| {
        r.get(0)
    })?;
    assert_eq!(
        raw_2, 1,
        "BUG 24: signer+maker must share one canonical REST leg without duplicate raw rows"
    );
    let totals_rows: i64 = c4.query_row("SELECT count(*) FROM totals", [], |r| r.get(0))?;
    assert_eq!(
        totals_rows, 1,
        "BUG 24: totals must NOT double-count signer+maker"
    );
    assert!(
        db::get::<serde_json::Value>(&c4, &format!("last_bet_rest:{maker}"))?.is_some(),
        "BUG 24: maker's last_bet_rest must still be updated"
    );
    Ok(())
}

/// BUG 28, BUG 29, BUG 30, BUG 32: Temporal `first_missed_then_filled` bucket, `/pnl` `waiting` +
/// `roi` display, `submitted_to_venue: false` for pre-send voided intents, and preserved
/// `decisions.decided_ms` + `waited_ms` after limit-wait resolution.
#[test]
fn bug28_29_30_32_review_pnl_submitted_flag_and_wait_decided_ms() -> Result<()> {
    let mut cfg = Config::load("config.json")?;
    cfg.cash = a("500");
    cfg.fixed = a("10");
    cfg.max_order = a("50");
    cfg.max_market = a("200");
    cfg.loss = a("500");
    cfg.chase = a("0.01");
    let w = Watchlist::load("watchlist.json")?;
    let wa = w.accounts[0].address.clone();
    let t_base = 1_797_780_000_000i64; // 2026-12-20 Beijing

    let mut c = db::memory()?;
    let mut r = Risk::of(&cfg);
    r.instant_follow = true;
    r.max_adds = 0;
    r.limit_wait_ms = 500;
    save_risk(&c, &cfg, &r)?;
    let engine = Engine::new(&cfg, &w);

    // Market A: fills FIRST, then a second buy is blocked by add-on disabled -> NOT first_missed_then_filled!
    let ma = fixture_market("9100028", t_base)?;
    db::put(&c, &format!("market_meta:{}", ma.id), &ma)?;
    let fa1 = mk_fill(
        &ma,
        &wa,
        1,
        Direction::U,
        Side::Buy,
        a("50"),
        a("100"),
        ma.start + 5_000,
        None,
    );
    let _ = db::write(&mut c, |tx| {
        engine.ingest(
            tx,
            Observation {
                fill: &fa1,
                market: &ma,
                book: Some(&book(
                    ma.start + 5_000,
                    &[("0.50", "500")],
                    &[("0.49", "500")],
                )),
                observed: ma.start + 5_000,
                now: ma.start + 5_000,
                history: false,
            },
            &encode_fill_log(&ma, &fa1),
        )
    })?;
    let fa2 = mk_fill(
        &ma,
        &wa,
        2,
        Direction::U,
        Side::Buy,
        a("50"),
        a("100"),
        ma.start + 10_000,
        None,
    );
    let _ = db::write(&mut c, |tx| {
        engine.ingest(
            tx,
            Observation {
                fill: &fa2,
                market: &ma,
                book: Some(&book(
                    ma.start + 10_000,
                    &[("0.50", "500")],
                    &[("0.49", "500")],
                )),
                observed: ma.start + 10_000,
                now: ma.start + 10_000,
                history: false,
            },
            &encode_fill_log(&ma, &fa2),
        )
    })?;
    // Settle Market A as winner so `/pnl` has a settled winning round (positive ROI!).
    db::write(&mut c, |tx| {
        orders::settle(tx, &cfg, &ma, Direction::U, ma.end + 1_000)
    })?;

    // Market B: misses first (ask 0.60 > limit 0.51), then queues wait & fills 300ms later (BUG 32!).
    let mb = fixture_market("9100029", t_base + 300_000)?;
    db::put(&c, &format!("market_meta:{}", mb.id), &mb)?;
    let fb_miss = mk_fill(
        &mb,
        &wa,
        1,
        Direction::U,
        Side::Buy,
        a("50"),
        a("100"),
        mb.start + 1_000,
        None,
    );
    r.limit_wait_ms = 0;
    save_risk(&c, &cfg, &r)?;
    let _ = db::write(&mut c, |tx| {
        engine.ingest(
            tx,
            Observation {
                fill: &fb_miss,
                market: &mb,
                book: Some(&book(
                    mb.start + 1_000,
                    &[("0.60", "500")],
                    &[("0.59", "500")],
                )),
                observed: mb.start + 1_000,
                now: mb.start + 1_000,
                history: false,
            },
            &encode_fill_log(&mb, &fb_miss),
        )
    })?;

    // Now re-enable `limit_wait_ms = 500`, queue wait at t_wait, fill 300ms later (BUG 32!).
    r.limit_wait_ms = 500;
    save_risk(&c, &cfg, &r)?;
    let t_wait = mb.start + 5_000;
    let fb_wait = mk_fill(
        &mb,
        &wa,
        2,
        Direction::U,
        Side::Buy,
        a("50"),
        a("100"),
        t_wait,
        None,
    );
    let dw = db::write(&mut c, |tx| {
        engine.ingest(
            tx,
            Observation {
                fill: &fb_wait,
                market: &mb,
                book: Some(&book(t_wait, &[("0.55", "500")], &[("0.49", "500")])),
                observed: t_wait,
                now: t_wait,
                history: false,
            },
            &encode_fill_log(&mb, &fb_wait),
        )
    })?;
    assert_eq!(dw.reason, "等待限价回落");
    let dec_ms_before: i64 = c.query_row(
        "SELECT decided_ms FROM decisions WHERE id=?",
        [&fb_wait.id],
        |row| row.get(0),
    )?;
    assert_eq!(dec_ms_before, t_wait);

    let filled_waits = db::write(&mut c, |tx| {
        engine.on_book_update(
            tx,
            &mb,
            &book(t_wait + 300, &[("0.50", "500")], &[("0.49", "500")]),
            t_wait + 300,
        )
    })?;
    assert_eq!(filled_waits.len(), 1);
    assert_eq!(filled_waits[0].reason, "BUY");
    let dec_ms_after: i64 = c.query_row(
        "SELECT decided_ms FROM decisions WHERE id=?",
        [&fb_wait.id],
        |row| row.get(0),
    )?;
    // BUG 32: `decisions.decided_ms` MUST stay at `t_wait`, while `diag.waited_ms == 300`!
    assert_eq!(
        dec_ms_after, t_wait,
        "BUG 32: limit-wait fill must preserve original decided_ms"
    );
    let wait_diag: predict_cluster::engine::DecisionDiag =
        db::get(&c, &format!("diag:{}", fb_wait.id))?.expect("wait diag saved");
    assert_eq!(wait_diag.waited_ms, Some(300));
    assert_eq!(wait_diag.wait_resolved_ms, Some(t_wait + 300));

    // Market B stays unsettled -> `/pnl` should show `未结算 1` AND positive `ROI` from Market A! (BUG 29)
    let pnl_txt = review::pnl_page(&c, &cfg, &w, t_wait + 1_000)?;
    assert!(
        pnl_txt.contains("未结算 1"),
        "BUG 29: /pnl must show open/waiting rounds: {pnl_txt}"
    );
    assert!(
        pnl_txt.contains("ROI +"),
        "BUG 29: /pnl must show ROI percentage: {pnl_txt}"
    );

    // BUG 28: Review buckets — Market A filled first (0), Market B missed before fill (1) => total 1!
    let rev = review::view(&c, &cfg, &w, None, t_wait + 1_000)?;
    assert_eq!(
        rev["missed_summary_buckets"]["first_missed_then_filled"], 1,
        "BUG 28: only Market B missed before fill; Market A filled first so must NOT be counted"
    );

    // BUG 30: Pre-send voided intent (`cancel_source = PREFLIGHT`, `VOID_BEFORE_SEND`) reports
    // `submitted_to_venue: false`, whereas Market A's filled order reports `submitted_to_venue: true`.
    let mc = fixture_market("9100030", t_base + 600_000)?;
    let fc = mk_fill(
        &mc,
        &wa,
        1,
        Direction::U,
        Side::Buy,
        a("50"),
        a("100"),
        mc.start + 2_000,
        None,
    );
    let mut voided = Intent::plan(
        &fc,
        1,
        a("10"),
        a("0.50"),
        a("0.50"),
        Quote {
            qty: a("20"),
            cash: a("10"),
            avg: a("0.50"),
            worst: a("0.50"),
            full: true,
            ..Default::default()
        },
    );
    voided.status = Status::Cancelled;
    voided.cancel_source = Some("PREFLIGHT".into());
    voided.terminal_reason = Some("VOID_BEFORE_SEND".into());
    voided.exec_timing = Some(ExecTiming::default());
    c.execute(
        "INSERT INTO intents VALUES(?,?,?,?,?,?)",
        params![
            voided.id,
            voided.hash,
            voided.market,
            "CANCELLED",
            voided.source,
            serde_json::to_string(&voided)?
        ],
    )?;
    c.execute(
        "INSERT INTO decisions VALUES(?,?,?,?,?,?,?,?,0,'BUY',120,NULL,NULL,?)",
        params![
            fc.id,
            mc.id,
            wa,
            "BUY",
            "U",
            fc.time,
            fc.time,
            fc.time,
            voided.hash
        ],
    )?;

    let decs = report::decisions(&c, &w, 20)?;
    let arr = decs.as_array().unwrap();
    let row_void = arr
        .iter()
        .find(|x| x["id"] == fc.id)
        .expect("voided decision row");
    assert_eq!(
        row_void["submitted_to_venue"], false,
        "BUG 30: pre-send voided intent must be submitted_to_venue=false"
    );
    let row_filled = arr
        .iter()
        .find(|x| x["id"] == fa1.id)
        .expect("filled decision row");
    assert_eq!(
        row_filled["submitted_to_venue"], true,
        "filled intent must be submitted_to_venue=true"
    );
    Ok(())
}

/// BUG 31 & BUG 33: `study::matrix_timeline` preserves unmodified `cfg` baseline (no silent
/// `instant_follow=true` / `ratio=10%` override) AND carries portfolio cash & daily loss
/// continuously across chronological markets!
#[test]
fn bug31_33_study_unmodified_baseline_and_continuous_portfolio() -> Result<()> {
    let mut cfg = Config::load("config.json")?;
    cfg.cash = a("100");
    cfg.fixed = a("60");
    cfg.ratio = ZERO; // Fixed 60 U, NOT ratio!
    cfg.max_order = a("60");
    cfg.max_market = a("60");
    cfg.max_markets = 3;
    cfg.loss = a("100");
    cfg.trigger = a("500"); // 500 U threshold, instant_follow = false!
    let w = Watchlist::load("watchlist.json")?;
    let wa = w.accounts[0].address.clone();
    let base_t = 1_797_780_000_000i64;

    // BUG 31: Signal is 481.48 U (< 500 U trigger). With unmodified `cfg` (`instant_follow = false`),
    // Group A MUST skip it (0 buys) instead of silently enabling `instant_follow = true`!
    let m1 = fixture_market("9100031", base_t)?;
    let t1 = m1.start + 10_000;
    let f1 = mk_fill(
        &m1,
        &wa,
        1,
        Direction::U,
        Side::Buy,
        a("481.48"),
        a("925.92"),
        t1,
        None,
    );
    let tm_under = TimelineMarket {
        market: m1.clone(),
        winner: Direction::U,
        books: vec![(
            t1 - 100,
            book(t1 - 100, &[("0.52", "500")], &[("0.51", "500")]),
        )],
        signals: vec![(t1, vec![(f1.clone(), encode_fill_log(&m1, &f1), t1)])],
    };
    let res_base = study::matrix_timeline(&[tm_under], &cfg, &w)?;
    assert_eq!(res_base["baseline"]["instant_follow"], false);
    assert_eq!(res_base["baseline"]["ratio"], "0");
    assert_eq!(
        res_base["matrix"][0]["buys"], 0,
        "BUG 31: Group A must honor cfg's unmodified instant_follow=false & trigger=500"
    );

    // BUG 33: 3 chronological losing markets (target buys Up 600 U each, Down wins all 3).
    // Account starts with 100 U cash and buys 60 U per round -> Round 1 loses 60 U (40 U cash left),
    // Rounds 2 & 3 MUST be blocked by cash insufficiency (only 1 buy total, net_pnl = -60 U, ending_cash = 40 U)!
    let mut tms = Vec::new();
    for idx in 0..3i64 {
        let m = fixture_market(&format!("910033{idx}"), base_t + idx * 300_000)?;
        let t = m.start + 10_000;
        let f = mk_fill(
            &m,
            &wa,
            (idx + 1) as u64,
            Direction::U,
            Side::Buy,
            a("600"),
            a("1200"),
            t,
            None,
        );
        tms.push(TimelineMarket {
            market: m.clone(),
            winner: Direction::D, // loses!
            books: vec![(
                t - 100,
                book(t - 100, &[("0.50", "500")], &[("0.49", "500")]),
            )],
            signals: vec![(t, vec![(f.clone(), encode_fill_log(&m, &f), t)])],
        });
    }
    let res_cont = study::matrix_timeline(&tms, &cfg, &w)?;
    assert_eq!(res_cont["continuous_portfolio"], true);
    let grp_a = &res_cont["matrix"][0];
    assert_eq!(
        grp_a["buys"], 1,
        "BUG 33: 100 U account at 60 U/trade can only take 1 losing round, not 3: {grp_a}"
    );
    assert_eq!(grp_a["ending_cash_u"], "40", "{grp_a}");
    assert_eq!(grp_a["net_pnl_u"], "-60", "{grp_a}");
    Ok(())
}

/// Pre-round trading switch: `allow_pre_round`, `pre_round_secs`, `pre_round_max_order`,
/// and `pre_round_allow_add` gate pre-start BUYs cleanly while never blocking SELL exits.
#[test]
fn pre_round_trading_switch_window_cap_and_add_guard() -> Result<()> {
    let mut cfg = Config::load("config.json")?;
    cfg.cash = a("500");
    cfg.fixed = a("40");
    cfg.max_order = a("50");
    cfg.max_market = a("200");
    cfg.loss = a("500");
    let w = Watchlist::load("watchlist.json")?;
    let wa = w.accounts[0].address.clone();
    let m = fixture_market("9100099", 1_797_780_000_000)?;
    let engine = Engine::new(&cfg, &w);

    // 1. `allow_pre_round = false` blocks pre-start BUY (`m.start - 10s`), allows post-start BUY (`m.start + 5s`).
    let mut c = db::memory()?;
    let mut r = Risk::of(&cfg);
    r.instant_follow = true;
    r.allow_pre_round = false;
    save_risk(&c, &cfg, &r)?;

    let t_pre = m.start - 10_000;
    let f_pre = mk_fill(
        &m,
        &wa,
        1,
        Direction::U,
        Side::Buy,
        a("50"),
        a("100"),
        t_pre,
        None,
    );
    let d_pre = db::write(&mut c, |tx| {
        engine.ingest(
            tx,
            Observation {
                fill: &f_pre,
                market: &m,
                book: Some(&book(t_pre, &[("0.50", "500")], &[("0.49", "500")])),
                observed: t_pre,
                now: t_pre,
                history: false,
            },
            &encode_fill_log(&m, &f_pre),
        )
    })?;
    assert_eq!(d_pre.reason, "盘前禁开");

    let t_post = m.start + 5_000;
    let f_post = mk_fill(
        &m,
        &wa,
        2,
        Direction::U,
        Side::Buy,
        a("50"),
        a("100"),
        t_post,
        None,
    );
    let d_post = db::write(&mut c, |tx| {
        engine.ingest(
            tx,
            Observation {
                fill: &f_post,
                market: &m,
                book: Some(&book(t_post, &[("0.50", "500")], &[("0.49", "500")])),
                observed: t_post,
                now: t_post,
                history: false,
            },
            &encode_fill_log(&m, &f_post),
        )
    })?;
    assert_eq!(d_post.reason, "BUY");

    // 2. `pre_round_secs = 30`, `pre_round_max_order = 15`, `pre_round_allow_add = false` (with `max_adds = 1`).
    let mut c2 = db::memory()?;
    let mut r2 = Risk::of(&cfg);
    r2.instant_follow = true;
    r2.max_adds = 1;
    r2.allow_pre_round = true;
    r2.pre_round_secs = 30;
    r2.pre_round_max_order = a("15");
    r2.pre_round_allow_add = false;
    save_risk(&c2, &cfg, &r2)?;

    // Too early (`m.start - 45s` > 30s before start) -> blocked!
    let t_early = m.start - 45_000;
    let f_early = mk_fill(
        &m,
        &wa,
        1,
        Direction::U,
        Side::Buy,
        a("50"),
        a("100"),
        t_early,
        None,
    );
    let d_early = db::write(&mut c2, |tx| {
        engine.ingest(
            tx,
            Observation {
                fill: &f_early,
                market: &m,
                book: Some(&book(t_early, &[("0.50", "500")], &[("0.49", "500")])),
                observed: t_early,
                now: t_early,
                history: false,
            },
            &encode_fill_log(&m, &f_early),
        )
    })?;
    assert_eq!(d_early.reason, "盘前未到开仓窗口");

    // Within 30s (`m.start - 20s`) -> fills AND capped at `pre_round_max_order = 15 U` (not 40 U)!
    let t_in = m.start - 20_000;
    let f_in = mk_fill(
        &m,
        &wa,
        2,
        Direction::U,
        Side::Buy,
        a("50"),
        a("100"),
        t_in,
        None,
    );
    let d_in = db::write(&mut c2, |tx| {
        engine.ingest(
            tx,
            Observation {
                fill: &f_in,
                market: &m,
                book: Some(&book(t_in, &[("0.50", "500")], &[("0.49", "500")])),
                observed: t_in,
                now: t_in,
                history: false,
            },
            &encode_fill_log(&m, &f_in),
        )
    })?;
    assert_eq!(d_in.reason, "BUY");
    let i_pre = Intent::by_hash(&c2, d_in.intent.as_deref().unwrap())?.unwrap();
    assert_eq!(
        i_pre.requested,
        a("15"),
        "pre-round BUY must be capped at pre_round_max_order=15 U"
    );

    // Pre-round add-on at `m.start - 10s` with `pre_round_allow_add = false` -> blocked!
    let t_add = m.start - 10_000;
    let f_add = mk_fill(
        &m,
        &wa,
        3,
        Direction::U,
        Side::Buy,
        a("50"),
        a("100"),
        t_add,
        None,
    );
    let d_add = db::write(&mut c2, |tx| {
        engine.ingest(
            tx,
            Observation {
                fill: &f_add,
                market: &m,
                book: Some(&book(t_add, &[("0.50", "500")], &[("0.49", "500")])),
                observed: t_add,
                now: t_add,
                history: false,
            },
            &encode_fill_log(&m, &f_add),
        )
    })?;
    assert_eq!(d_add.reason, "盘前禁开");
    assert_eq!(
        d_add.diag.as_ref().map(|d| d.cause_code.as_str()),
        Some("PRE_ROUND_NO_ADD")
    );

    // Pre-round SELL exit is NEVER blocked even if `allow_pre_round` is turned off!
    r2.allow_pre_round = false;
    save_risk(&c2, &cfg, &r2)?;
    let t_sell = m.start - 5_000;
    let f_sell = mk_fill(
        &m,
        &wa,
        4,
        Direction::U,
        Side::Sell,
        a("50"),
        a("100"),
        t_sell,
        None,
    );
    let d_sell = db::write(&mut c2, |tx| {
        engine.ingest(
            tx,
            Observation {
                fill: &f_sell,
                market: &m,
                book: Some(&book(t_sell, &[("0.50", "500")], &[("0.49", "500")])),
                observed: t_sell,
                now: t_sell,
                history: false,
            },
            &encode_fill_log(&m, &f_sell),
        )
    })?;
    assert_eq!(
        d_sell.reason, "SELL",
        "SELL exits must NEVER be blocked by pre-round switch"
    );
    Ok(())
}

/// Static contract checks for Web/CSS/Telegram UI fixes (BUG 18, BUG 25, BUG 26, BUG 27, BUG 30).
#[test]
fn bug18_25_26_27_30_web_css_and_telegram_contracts() -> Result<()> {
    let css = std::fs::read_to_string("src/web/app.css")?;
    let js = std::fs::read_to_string("src/web/app.js")?;
    let html = std::fs::read_to_string("src/web/index.html")?;
    let tg = std::fs::read_to_string("src/telegram/previews.rs")?;

    // BUG 18: FOK budget price-improvement caveat documented in both Web HTML and Telegram `/ratio`.
    assert!(html.contains("实盘 FOK 成交价更优时可能成交更多份额"));
    assert!(tg.contains("撮合瞬间") && tg.contains("实盘 FOK 按预算成交"));

    // BUG 25: Mobile 390px overflow protections in CSS.
    assert!(css.contains("overflow-x: clip"));
    assert!(css.contains(".field-row { grid-template-columns: minmax(0, 1fr);"));
    assert!(css.contains(".kv { grid-template-columns: minmax(0, 1fr);"));

    // BUG 26: Per-wallet rule high-risk edit confirmation dialog in app.js.
    assert!(js.contains("清除单钱包独立风控？"));
    assert!(js.contains("wr-sizing-mode"));

    // BUG 27: `controlGen += 1` incremented across mutation handlers (follow, rule, mute, tier, auto, limits, control).
    assert!(
        js.matches("controlGen += 1").count() >= 6,
        "BUG 27: controlGen must be incremented across all Web console mutation handlers"
    );

    // BUG 30: Decision dialog uses `d.submitted_to_venue` instead of blindly trusting `d.intent`.
    assert!(js.contains("d.submitted_to_venue"));
    Ok(())
}

/// A wallet's own limit counts only where it is the tighter one. Which of them do not is
/// said when they are saved, and it is the same limits that the orders are held to.
#[test]
fn own_limits_that_the_global_ones_overrule_are_named() -> Result<()> {
    let cfg = Config::load("config.json")?;
    let mut risk = Risk::of(&cfg);
    risk.max_order = a("50");
    risk.max_market = a("200");
    risk.loss = a("300");
    risk.max_price = Some(a("0.8"));
    risk.max_balance_pct = a("0.1");
    risk.max_chase_pct = a("0.02");
    risk.add_max_order = a("20");
    risk.max_adds = 2;
    risk.add_min_interval_ms = 3_000;
    let own = |n: usize| {
        // Below, at and above the global limit. An interval is stricter the longer it is.
        let at = |three: [&str; 3]| Some(a(three[n]));
        WalletRule {
            max_order: at(["49", "50", "80"]),
            max_market: at(["199", "200", "201"]),
            daily_loss: at(["299", "300", "300.5"]),
            max_price: at(["0.79", "0.8", "0.81"]),
            chase: at(["0.009", "0.01", "0.015"]),
            max_balance_pct: at(["0.05", "0.1", "0.2"]),
            max_chase_pct: at(["0.01", "0.02", "0.025"]),
            add_max_order: at(["19", "20", "21"]),
            max_adds: Some([1, 2, 3][n]),
            add_min_interval_ms: Some([3_001, 3_000, 0][n]),
            buy_quiet_ms: Some([30, 80, 81][n]),
            ..Default::default()
        }
    };
    let none: [&str; 0] = [];
    assert_eq!(own(0).overruled(&risk, &cfg), none);
    assert_eq!(own(1).overruled(&risk, &cfg), none);
    let loose = own(2);
    assert_eq!(
        loose.overruled(&risk, &cfg),
        [
            "单笔上限填的 80 U 高于全局的 50 U，按 50 U 生效",
            "单笔余额占比上限填的 20% 高于全局的 10%，按 10% 生效",
            "单场累计上限填的 201 U 高于全局的 200 U，按 200 U 生效",
            "单次加仓上限填的 21 U 高于全局的 20 U，按 20 U 生效",
            "日亏损上限填的 300.5 U 高于全局的 300 U，按 300 U 生效",
            "允许追价填的 0.015 高于全局的 0.01，按 0.01 生效",
            "相对追价上限填的 2.5% 高于全局的 2%，按 2% 生效",
            "最高买价填的 0.81 高于全局的 0.8，按 0.8 生效",
            "同向加仓上限填的 3 次高于全局的 2 次，按 2 次生效",
            "加仓最小间隔填的 0 毫秒短于全局的 3000 毫秒，按 3000 毫秒生效",
            "买入合并等待填的 81 毫秒超过一笔买入最多等的 80 毫秒，按 80 毫秒生效",
        ]
    );
    // These are what holds for the wallet.
    let rule = Some(&loose);
    assert_eq!(risk.effective_max_order_for(rule), a("50"));
    assert_eq!(risk.effective_max_balance_pct_for(rule), a("0.1"));
    assert_eq!(risk.effective_max_chase_pct_for(rule), a("0.02"));
    assert_eq!(risk.effective_add_max_order_for(rule), a("20"));
    assert_eq!(risk.effective_max_price_for(&cfg, rule), a("0.8"));
    assert_eq!(risk.effective_max_adds_for(rule), 2);
    assert_eq!(risk.effective_add_min_interval_ms_for(rule), 3_000);

    // Global settings that are left out hold nothing back.
    risk.max_balance_pct = ZERO;
    risk.max_chase_pct = ZERO;
    risk.add_max_order = ZERO;
    let some = WalletRule {
        max_balance_pct: Some(a("0.2")),
        max_chase_pct: Some(a("0.5")),
        add_max_order: Some(a("50")),
        ..Default::default()
    };
    assert_eq!(some.overruled(&risk, &cfg), none);
    // An add is an order as well.
    let add = WalletRule {
        add_max_order: Some(a("51")),
        ..Default::default()
    };
    assert_eq!(
        add.overruled(&risk, &cfg),
        ["单次加仓上限填的 51 U 高于全局的 50 U，按 50 U 生效"]
    );
    // The amount of each buy is held to the limit of one order.
    let fixed = WalletRule {
        fixed: Some(a("60")),
        ..Default::default()
    };
    assert_eq!(
        fixed.overruled(&risk, &cfg),
        ["每单金额填的 60 U 高于全局的 50 U，按 50 U 生效"]
    );
    let (budget, ..) =
        risk.budget_for_wallet(a("500"), a("1000"), a("0.5"), a("900"), Some(&fixed))?;
    assert_eq!(budget, a("50"));
    // Where adding is switched off for all, no number of adds switches it on.
    risk.max_adds = 0;
    let adds = WalletRule {
        max_adds: Some(3),
        ..Default::default()
    };
    assert_eq!(risk.effective_max_adds_for(Some(&adds)), 0);
    assert_eq!(
        adds.overruled(&risk, &cfg),
        ["同向加仓上限填的 3 次不起作用：全局关着同向加仓"]
    );
    Ok(())
}
