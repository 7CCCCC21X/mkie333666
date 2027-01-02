//! Comprehensive offline regression test suite for `SizingMode::TargetNetPosition`
//! ("按目标实时净持仓比例跟单") and all accompanying production-safety upgrades.
//!
//! Covers:
//! - Group A (A01–A25): TargetNetPosition math, continuous add-ons, partial-fill `order_hash`
//!   incremental tracking, Legacy/Predict v2 fee handling, FOK overbuy, SmallAccum, CopyMode
//!   compatibility (`SingleLeader` / `Independent` / `Quorum`), validation & deviation alerts.
//! - Group B (B26–B45): Structured FIFO `GapLot` missed-fill catch-up (default OFF, opt-in ONLY
//!   on next qualified BUY, historical `lot.max_price` strict ceiling + signed order limit clamp,
//!   age expiry, cash cap, zero-fill & partial-fill reconciliation, proportional shrink on sell,
//!   invalidation on full exit / settlement / unfollow / mute).
//! - Group C (C46–C60): Proportional SELL even when under-target (`H0 < D0`), never reverse-buy on
//!   sell, full exit round reset, pre-existing position `waiting_new_round` isolation, and opt-in
//!   `manual_takeover` (`future_only` & `full_sync`) preview/confirm/guards.
//! - Group D (D61–D80): `ExecLease` single-instance lock, `--reconcile-only` read-only guard,
//!   explicit fee-rebate provenance check, reporting/pagination/daily-review/baselines, legacy
//!   JSON backward compatibility, and zero-float 18-decimal precision extremes.
//! - Group E (E81–E83): Study/Backtest Matrix groups O–R & 1%/2%/3%/5%/10% net-position ratio
//!   sweep (E84–E89 live in `src/web/tests.rs`; E90–E95 live in `src/telegram/tests.rs`).
//! - Real Historical Cases (R1–R4): Markets `5364604`, `5366161`, `10000 U` daily-cap warning,
//!   and the canonical `2000 -> 1000` missed-fill + 50% proportional sell + catch-up lifecycle.
//! - Group G (96–108): Per-wallet custom copy ratios (`WalletRule.ratio`) + global default,
//!   higher/lower overrides, `ratio == 0` rejection, restart persistence, reset-to-global preserving
//!   other overrides, global hard safety caps + `max_open_cost`, zero-auto-order `next_trade` &
//!   `reevaluate_now`, multi-wallet independent add-ons/sells/opposite directions, unfollow/re-follow
//!   `existing_rule` warning.
//! - Group H (113–120): Mixed-case EIP-55 normalization, cluster auto-discovery zero rule
//!   inheritance, pending/unknown order preview guards, per-wallet catchup/sell-without-reverse-buy/
//!   full-exit round reset, immutable historical order ratio snapshots, and all 5 sizing modes.

use anyhow::Result;
use predict_cluster::{
    check,
    config::{Account, Config, Watchlist, read_json},
    db::{self, EXEC_LEASE_TTL_MS},
    engine::{self, Engine, Observation, QUEUED_EXIT_TTL_MS},
    follow,
    monitor::{Candidate, Graph},
    net_pos::{
        self, DEFAULT_CATCHUP_MAX_AGE_MS, GapLot, MAX_GAP_LOTS, NetTrackState,
        SUGGESTED_DEFAULT_RATIO, buy_delta_shares, compute_deviation_bps, desired_net_shares,
        effective_catchup, effective_catchup_age_ms, effective_small_accum, format_signed_bps,
        gross_shares_for_net_buy, is_net_position_mode, manual_takeover,
        maybe_emit_deviation_alert, seed_waiting_for_existing_targets,
    },
    orders::{self, Intent, Portfolio, Receipt, Status},
    protocol::{Book, Direction, Fill, Log, Market, Protocol, Side, Transfer, keccak},
    replay::Simulation,
    report, review,
    risk::{self, CopyMode, Risk, SizingMode, WalletRule},
    study::{self, TimelineMarket},
    units::{Amount, ONE, ZERO, checksum_address, now},
};
use rusqlite::{Connection, params};
use std::collections::BTreeMap;
use std::path::Path;

fn a(s: &str) -> Amount {
    s.parse().expect("valid decimal amount")
}

fn fixture_market(id: &str) -> Result<Market> {
    let mut m = read_json::<Simulation>("simulation.json")?.market(Path::new("fixtures"))?;
    m.id = id.to_owned();
    m.valid_until = m.end;
    Ok(m)
}

fn zero_fee_market(id: &str) -> Result<Market> {
    let mut m = fixture_market(id)?;
    m.fee_rate_bps = 0;
    m.fee_exponent = 0;
    Ok(m)
}

fn predict_v2_market(id: &str, fee_bps: u32, fee_exp: u32) -> Result<Market> {
    let mut m = fixture_market(id)?;
    m.protocol = Protocol::Predict;
    m.fee_rate_bps = fee_bps;
    m.fee_exponent = fee_exp;
    Ok(m)
}

fn book_with(time: i64, up_asks: &[(&str, &str)], up_bids: &[(&str, &str)]) -> Book {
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
    mk_fill_with_hash(
        m,
        wallet,
        seq,
        dir,
        side,
        cash,
        qty,
        time,
        keccak(format!("netpos-ord:{}:{wallet}:{seq}", m.id)),
    )
}

#[allow(clippy::too_many_arguments)]
fn mk_fill_with_hash(
    m: &Market,
    wallet: &str,
    seq: u64,
    dir: Direction,
    side: Side,
    cash: Amount,
    qty: Amount,
    time: i64,
    order_hash: String,
) -> Fill {
    let tx = keccak(format!("netpos-tx:{}:{wallet}:{seq}", m.id));
    Fill {
        id: format!("56:{tx}:{seq}"),
        tx,
        block: 1_000 + seq,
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
        hash: order_hash,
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
    let data = format!("0x{a_word}{b_word}{c_word}{d_word}{}", pad_u256(f.fee.0));
    Log {
        address: m.exchange.clone(),
        transaction_hash: f.tx.clone(),
        block_number: format!("0x{:x}", f.block),
        log_index: format!("0x{:x}", f.index),
        block_timestamp: Some(format!("0x{:x}", (f.time / 1000).max(0))),
        block_hash: Some(keccak(format!("blk:{}", f.block))),
        removed: false,
        topics: vec![
            sig,
            f.hash.clone(),
            pad_addr(&f.wallet),
            pad_addr(counterparty),
        ],
        data,
    }
}

fn base_cfg() -> Result<(Config, Watchlist, String, String)> {
    let mut cfg = Config::load("config.json")?;
    cfg.cash = a("1000");
    cfg.chase = a("0.01");
    cfg.max_price = a("0.99");
    let w = Watchlist::load("watchlist.json")?;
    let w1 = w.accounts[0].address.clone();
    let w2 = w.accounts[1].address.clone();
    Ok((cfg, w, w1, w2))
}

fn enable_live_db(c: &Connection, cash: Amount) -> Result<()> {
    db::put(c, "live", &true)?;
    db::put(c, "execution_cash", &cash)?;
    db::put(c, "funds_ready", &true)?;
    Ok(())
}

fn setup_net_risk(c: &Connection, cfg: &Config, ratio: Amount) -> Result<Risk> {
    let mut r = Risk::of(cfg);
    r.capital = a("1000");
    r.sizing_mode = SizingMode::TargetNetPosition;
    r.ratio = ratio;
    r.max_order = a("500");
    r.max_market = a("500");
    r.max_markets = 3;
    r.loss = a("1000");
    r.instant_follow = true;
    r.net_continuous_add = true;
    r.catchup_enabled = false;
    r.small_fill_accumulate = false;
    r.allow_manual_takeover = false;
    db::put(c, "risk_file", &Risk::of(cfg))?;
    db::put(c, "risk", &r)?;
    db::put(c, "capital", &a("1000"))?;
    Ok(r)
}

fn save_risk(c: &Connection, cfg: &Config, r: &Risk) -> Result<()> {
    db::put(c, "risk_file", &Risk::of(cfg))?;
    db::put(c, "risk", r)?;
    Ok(())
}

fn obs(
    e: &Engine,
    c: &mut Connection,
    m: &Market,
    f: &Fill,
    b: &Book,
    time: i64,
) -> Result<engine::Decision> {
    let mut fresh = b.clone();
    fresh.time = time;
    db::write(c, |tx| {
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
            &(),
        )
    })
}

fn load_intent(c: &Connection, hash: &str) -> Result<Intent> {
    let raw: String = c.query_row("SELECT data FROM intents WHERE hash=?", [hash], |r| {
        r.get(0)
    })?;
    Ok(serde_json::from_str(&raw)?)
}

fn our_qty(c: &Connection, cfg: &Config, market: &str, wallet: &str, time: i64) -> Result<Amount> {
    Ok(Portfolio::load(c, cfg, time)?
        .find_open_for(market, wallet)
        .map_or(ZERO, |(_, p)| p.qty))
}

fn seed_target_balance(
    c: &Connection,
    market: &str,
    wallet: &str,
    up: Amount,
    down: Amount,
) -> Result<()> {
    db::put(
        c,
        &format!("target:{market}:{wallet}"),
        &serde_json::json!({ "up": up, "down": down }),
    )
}

fn diag_code(d: &engine::Decision) -> Option<&str> {
    d.diag.as_ref().map(|x| x.cause_code.as_str())
}

// ============================================================================
// GROUP A (A01–A25): TargetNetPosition core math, add-ons, fees, modes & guards
// ============================================================================

/// A01, A02, A13, A25: Defaults are strictly OFF; exact 18-decimal integer math;
/// invalid config rejections; exact bps deviation & throttled alert.
#[test]
fn group_a_defaults_math_validation_and_deviation_alerts() -> Result<()> {
    let (cfg, _w, w1, _w2) = base_cfg()?;
    let mut c = db::memory()?;

    // A01: Default OFF, never auto-enables TargetNetPosition or opt-in helpers.
    let def = Risk::of(&cfg);
    assert_ne!(def.sizing_mode, SizingMode::TargetNetPosition);
    assert!(!def.catchup_enabled);
    assert!(!def.small_fill_accumulate);
    assert!(!def.allow_manual_takeover);
    assert!(def.net_continuous_add);
    assert_eq!(effective_catchup_age_ms(&def), DEFAULT_CATCHUP_MAX_AGE_MS);
    assert_eq!(def.catchup_max_order, ZERO);
    assert_eq!(def.net_deviation_alert_bps, 0);
    assert_eq!(SUGGESTED_DEFAULT_RATIO, a("0.05"));

    // A02: Exact 18-decimal integer math across ratios (1%, 3.5%, 5%, 10%, 25%, 100%).
    assert_eq!(desired_net_shares(a("1000"), a("0.05"))?, a("50"));
    assert_eq!(desired_net_shares(a("1000"), a("0.01"))?, a("10"));
    assert_eq!(desired_net_shares(a("1000"), a("0.035"))?, a("35"));
    assert_eq!(
        desired_net_shares(a("333.333333333333333333"), a("0.05"))?,
        a("16.666666666666666666")
    );
    let (d, delta) = buy_delta_shares(a("2000"), a("0.05"), a("75"))?;
    assert_eq!(d, a("100"));
    assert_eq!(delta, a("25"));
    let (d2, delta2) = buy_delta_shares(a("2000"), a("0.05"), a("120"))?;
    assert_eq!(d2, a("100"));
    assert_eq!(delta2, ZERO);

    // A13: Invalid config rejections.
    let mut bad_zero_ratio = def.clone();
    bad_zero_ratio.sizing_mode = SizingMode::TargetNetPosition;
    bad_zero_ratio.ratio = ZERO;
    assert!(!bad_zero_ratio.problems().is_empty());

    let mut bad_age = def.clone();
    bad_age.catchup_max_age_ms = 300_001;
    assert!(!bad_age.problems().is_empty());

    let mut bad_bps = def.clone();
    bad_bps.net_deviation_alert_bps = 10_001;
    assert!(!bad_bps.problems().is_empty());

    let bad_rule = WalletRule {
        fixed: Some(a("10")),
        sizing_mode: Some(SizingMode::TargetNetPosition),
        ..Default::default()
    };
    assert!(!bad_rule.problems().is_empty());

    // A25: Exact signed deviation bps & throttled deviation alerts.
    assert_eq!(compute_deviation_bps(a("50"), a("50")), 0);
    assert_eq!(compute_deviation_bps(a("43.75"), a("50")), -1250);
    assert_eq!(compute_deviation_bps(a("55"), a("50")), 1000);
    assert_eq!(format_signed_bps(-1250), "-12.5%");
    assert_eq!(format_signed_bps(1025), "+10.25%");
    assert_eq!(format_signed_bps(0), "0%");

    let mut r_alert = setup_net_risk(&c, &cfg, a("0.05"))?;
    r_alert.net_deviation_alert_bps = 1_000; // 10%
    let mut st = NetTrackState::new("m-dev", &w1, Direction::U, 10_000);
    st.last_target_qty = a("1000");
    st.last_desired_qty = a("50");
    st.last_our_qty = a("40");
    st.last_ratio = a("0.05");
    st.deviation_bps = compute_deviation_bps(a("40"), a("50")); // -2000 bps
    assert!(db::write(&mut c, |tx| {
        maybe_emit_deviation_alert(tx, &r_alert, &mut st, 10_000)
    })?);
    // Throttled within 60s
    assert!(!db::write(&mut c, |tx| {
        maybe_emit_deviation_alert(tx, &r_alert, &mut st, 40_000)
    })?);
    // Fires again after 60s
    assert!(db::write(&mut c, |tx| {
        maybe_emit_deviation_alert(tx, &r_alert, &mut st, 75_000)
    })?);
    // Never fires while waiting_new_round
    st.waiting_new_round = true;
    assert!(!db::write(&mut c, |tx| {
        maybe_emit_deviation_alert(tx, &r_alert, &mut st, 200_000)
    })?);

    Ok(())
}

/// A03, A04, A05, A06, A07, A17: Clean open, continuous add-ons, H >= D no-buy,
/// net_continuous_add=false, same order_hash split partial fills (no SPLIT_ORDER_HASH_DEDUP,
/// no p.adds bump), and re-entry after full exit (round_id++).
#[test]
fn group_a_lifecycle_continuous_adds_split_hash_and_reentry() -> Result<()> {
    let (cfg, w, w1, _w2) = base_cfg()?;
    let m = zero_fee_market("6000001")?;
    let t = m.start + 30_000;
    let book = book_with(t, &[("0.50", "2000")], &[("0.49", "2000")]);
    let e = Engine::new(&cfg, &w);
    let mut c = db::memory()?;
    let mut r = setup_net_risk(&c, &cfg, a("0.05"))?;

    // A03: Initial clean round buy: T 0 -> 1000 @ 0.50, R = 5% -> H = 50.
    let d1 = obs(
        &e,
        &mut c,
        &m,
        &mk_fill(&m, &w1, 1, Direction::U, Side::Buy, a("500"), a("1000"), t),
        &book,
        t,
    )?;
    assert_eq!(d1.reason, "BUY");
    assert_eq!(our_qty(&c, &cfg, &m.id, &w1, t)?, a("50"));

    // A04: Continuous add-ons: T 1000 -> 1600 -> 2200 => H 50 -> 80 -> 110.
    let d2 = obs(
        &e,
        &mut c,
        &m,
        &mk_fill(
            &m,
            &w1,
            2,
            Direction::U,
            Side::Buy,
            a("300"),
            a("600"),
            t + 5_000,
        ),
        &book,
        t + 5_000,
    )?;
    assert_eq!(d2.reason, "BUY");
    assert_eq!(our_qty(&c, &cfg, &m.id, &w1, t + 5_000)?, a("80"));

    let d3 = obs(
        &e,
        &mut c,
        &m,
        &mk_fill(
            &m,
            &w1,
            3,
            Direction::U,
            Side::Buy,
            a("300"),
            a("600"),
            t + 10_000,
        ),
        &book,
        t + 10_000,
    )?;
    assert_eq!(d3.reason, "BUY");
    assert_eq!(our_qty(&c, &cfg, &m.id, &w1, t + 10_000)?, a("110"));

    // A07: Partial fills of the SAME order_hash (3 fills: 300 + 400 + 300 = +1000 -> +15, +20, +15 = +50).
    let shared_hash = keccak("same-economic-order-A07");
    let p_before = Portfolio::load(&c, &cfg, t + 10_000)?
        .find_open_for(&m.id, &w1)
        .unwrap()
        .1
        .adds;
    let d4a = obs(
        &e,
        &mut c,
        &m,
        &mk_fill_with_hash(
            &m,
            &w1,
            4,
            Direction::U,
            Side::Buy,
            a("150"),
            a("300"),
            t + 15_000,
            shared_hash.clone(),
        ),
        &book,
        t + 15_000,
    )?;
    let d4b = obs(
        &e,
        &mut c,
        &m,
        &mk_fill_with_hash(
            &m,
            &w1,
            5,
            Direction::U,
            Side::Buy,
            a("200"),
            a("400"),
            t + 15_200,
            shared_hash.clone(),
        ),
        &book,
        t + 15_200,
    )?;
    let d4c = obs(
        &e,
        &mut c,
        &m,
        &mk_fill_with_hash(
            &m,
            &w1,
            6,
            Direction::U,
            Side::Buy,
            a("150"),
            a("300"),
            t + 15_400,
            shared_hash,
        ),
        &book,
        t + 15_400,
    )?;
    assert_eq!(d4a.reason, "BUY");
    assert_eq!(d4b.reason, "BUY");
    assert_eq!(d4c.reason, "BUY");
    assert_eq!(our_qty(&c, &cfg, &m.id, &w1, t + 15_400)?, a("160")); // 3200 * 5% = 160
    let p_after = Portfolio::load(&c, &cfg, t + 15_400)?
        .find_open_for(&m.id, &w1)
        .unwrap()
        .1
        .adds;
    // Only the first fill of that order_hash counted as a new add; 2nd & 3rd partial fills did NOT bump adds!
    assert_eq!(p_after, p_before + 1);

    // A05: Lower ratio 5% -> 2% so H (160) >= D (3400 * 2% = 68): skips cleanly, ZERO buy, ZERO auto-sell.
    r.ratio = a("0.02");
    save_risk(&c, &cfg, &r)?;
    let d5 = obs(
        &e,
        &mut c,
        &m,
        &mk_fill(
            &m,
            &w1,
            7,
            Direction::U,
            Side::Buy,
            a("100"),
            a("200"),
            t + 20_000,
        ),
        &book,
        t + 20_000,
    )?;
    assert_ne!(d5.reason, "BUY");
    assert_eq!(diag_code(&d5), Some("NET_TARGET_REACHED"));
    assert_eq!(our_qty(&c, &cfg, &m.id, &w1, t + 20_000)?, a("160"));

    // A06: Restore ratio to 10% (D = 3600 * 10% = 360 > 160), but set net_continuous_add = false -> blocked!
    r.ratio = a("0.10");
    r.net_continuous_add = false;
    save_risk(&c, &cfg, &r)?;
    let d6 = obs(
        &e,
        &mut c,
        &m,
        &mk_fill(
            &m,
            &w1,
            8,
            Direction::U,
            Side::Buy,
            a("100"),
            a("200"),
            t + 25_000,
        ),
        &book,
        t + 25_000,
    )?;
    assert_ne!(d6.reason, "BUY");
    assert_eq!(our_qty(&c, &cfg, &m.id, &w1, t + 25_000)?, a("160"));

    // A17: Target full exit (3600 -> 0) resets round_id (1 -> 2), then fresh round buy enters cleanly!
    r.ratio = a("0.05");
    r.net_continuous_add = true;
    save_risk(&c, &cfg, &r)?;
    let d_exit = obs(
        &e,
        &mut c,
        &m,
        &mk_fill(
            &m,
            &w1,
            9,
            Direction::U,
            Side::Sell,
            a("1764"),
            a("3600"),
            t + 30_000,
        ),
        &book,
        t + 30_000,
    )?;
    assert_eq!(d_exit.reason, "SELL");
    assert_eq!(our_qty(&c, &cfg, &m.id, &w1, t + 30_000)?, ZERO);
    let st_after_exit = NetTrackState::load(&c, &m.id, &w1, Direction::U)?.unwrap();
    assert_eq!(st_after_exit.round_id, 2);

    let d_re = obs(
        &e,
        &mut c,
        &m,
        &mk_fill(
            &m,
            &w1,
            10,
            Direction::U,
            Side::Buy,
            a("400"),
            a("800"),
            t + 35_000,
        ),
        &book,
        t + 35_000,
    )?;
    assert_eq!(d_re.reason, "BUY");
    assert_eq!(our_qty(&c, &cfg, &m.id, &w1, t + 35_000)?, a("40"));

    Ok(())
}

/// A08, A09, A10: Legacy CTF share-fee gross-up, Predict v2 USDT-fee budget protection,
/// and FOK price-improved overbuy tracking without auto-selling.
#[test]
fn group_a_legacy_fee_grossup_predict_v2_budget_and_fok_overbuy() -> Result<()> {
    let (cfg, w, w1, _w2) = base_cfg()?;
    let e = Engine::new(&cfg, &w);

    // A08: Legacy CTF share-fee gross-up (`fee_rate_bps=200, fee_exponent=2` at 0.50).
    let m_leg = fixture_market("6000002")?;
    let t = m_leg.start + 20_000;
    let book_leg = book_with(t, &[("0.50", "500")], &[("0.49", "500")]);
    let plan_leg = gross_shares_for_net_buy(
        &m_leg,
        &book_leg,
        Direction::U,
        a("50"),
        a("100"),
        a("0.51"),
    )?;
    assert!(plan_leg.reached);
    assert!(
        plan_leg.gross_cap > a("50"),
        "Legacy must gross up above 50 to net 50 after share fee"
    );
    assert!(plan_leg.est_net >= a("50"));

    let mut c_leg = db::memory()?;
    setup_net_risk(&c_leg, &cfg, a("0.05"))?;
    let d_leg = obs(
        &e,
        &mut c_leg,
        &m_leg,
        &mk_fill(
            &m_leg,
            &w1,
            1,
            Direction::U,
            Side::Buy,
            a("500"),
            a("1000"),
            t,
        ),
        &book_leg,
        t,
    )?;
    assert_eq!(d_leg.reason, "BUY");
    let net_held = our_qty(&c_leg, &cfg, &m_leg.id, &w1, t)?;
    assert!(
        net_held >= a("49.99") && net_held <= a("50.05"),
        "net shares after fee gross-up={net_held}"
    );

    // A09: Predict v2 USDT-fee budget cap: `cash + fee_usdt <= max_cash_cap`.
    let m_v2 = predict_v2_market("6000003", 200, 1)?;
    let book_v2 = book_with(t, &[("0.50", "500")], &[("0.49", "500")]);
    let plan_v2 =
        gross_shares_for_net_buy(&m_v2, &book_v2, Direction::U, a("100"), a("20"), a("0.51"))?;
    assert!(plan_v2.hit_cash_cap);
    assert!(
        plan_v2.cash_needed.plus(plan_v2.est_fee_usdt)? <= a("20"),
        "Predict v2 cash + fee ({} + {}) must never exceed cap 20",
        plan_v2.cash_needed,
        plan_v2.est_fee_usdt
    );

    // A10: FOK price-improved overbuy (`H > D`): sets `price_improved_overbuy = true`,
    // blocks further buys without auto-selling surplus.
    let m_fok = zero_fee_market("6000004")?;
    let mut c_fok = db::memory()?;
    setup_net_risk(&c_fok, &cfg, a("0.05"))?;
    let book_fok = book_with(t, &[("0.50", "500")], &[("0.49", "500")]);
    seed_target_balance(&c_fok, &m_fok.id, &w1, a("1000"), ZERO)?;
    let mut st0 = NetTrackState::new(&m_fok.id, &w1, Direction::U, t);
    st0.last_target_qty = a("1000");
    st0.last_desired_qty = a("50");
    st0.last_ratio = a("0.05");
    st0.save(&c_fok)?;
    let f_fok = mk_fill(
        &m_fok,
        &w1,
        1,
        Direction::U,
        Side::Buy,
        a("500"),
        a("1000"),
        t,
    );
    let q_fok = orders::quote(
        &m_fok,
        &book_fok,
        Direction::U,
        Side::Buy,
        a("25"),
        a("0.51"),
    )?;
    let mut i_fok = Intent::plan(&f_fok, 1, a("25"), a("0.51"), a("0.50"), q_fok);
    i_fok.shares = Some((a("50"), a("100")));
    i_fok.net_desired_qty = Some(a("50"));
    i_fok.net_planned_delta = Some(a("50"));
    // Exchange filled at improved price 0.40 -> 62.5 shares for 25 U (H = 62.5 > D = 50)!
    db::write(&mut c_fok, |tx| {
        assert!(i_fok.reserve(tx)?);
        orders::reconcile(
            tx,
            &cfg,
            &i_fok.hash,
            Status::Filled,
            Receipt {
                cash: a("25"),
                qty: a("62.5"),
                fee_asset: ZERO,
            },
            t + 500,
        )
    })?;
    let st_fok = NetTrackState::load(&c_fok, &m_fok.id, &w1, Direction::U)?.unwrap();
    assert!(st_fok.price_improved_overbuy);
    assert_eq!(st_fok.status_tag(), "OVERBUY_NO_ADD");
    assert!(st_fok.deviation_bps > 0);
    // Target adds +200 (T=1200 -> D=60 <= H=62.5): blocked, NO buy and NO auto-sell!
    let d_next = obs(
        &e,
        &mut c_fok,
        &m_fok,
        &mk_fill(
            &m_fok,
            &w1,
            2,
            Direction::U,
            Side::Buy,
            a("100"),
            a("200"),
            t + 5_000,
        ),
        &book_fok,
        t + 5_000,
    )?;
    assert_eq!(diag_code(&d_next), Some("NET_TARGET_REACHED"));
    assert_eq!(our_qty(&c_fok, &cfg, &m_fok.id, &w1, t + 5_000)?, a("62.5"));

    Ok(())
}

/// A11, A12, A14, A15, A16: Per-wallet overrides + CopyMode::SingleLeader / Independent / Quorum.
#[test]
fn group_a_per_wallet_rules_and_all_three_copy_modes() -> Result<()> {
    let (cfg, w, w1, w2) = base_cfg()?;
    let m = zero_fee_market("6000005")?;
    let t = m.start + 20_000;
    let book = book_with(t, &[("0.50", "2000")], &[("0.50", "2000")]);
    let e = Engine::new(&cfg, &w);

    // A11 & A12: Per-wallet override (w1 = TargetNetPosition 10%, w2 = Fixed 15 U while global is TargetNetPosition 5%).
    let mut c_rule = db::memory()?;
    let r = setup_net_risk(&c_rule, &cfg, a("0.05"))?;
    let mut rules = BTreeMap::new();
    rules.insert(
        w1.clone(),
        WalletRule {
            ratio: Some(a("0.10")),
            sizing_mode: Some(SizingMode::TargetNetPosition),
            ..Default::default()
        },
    );
    rules.insert(
        w2.clone(),
        WalletRule {
            fixed: Some(a("15")),
            ..Default::default()
        },
    );
    assert_eq!(is_net_position_mode(&r, rules.get(&w1)), Some(a("0.10")));
    assert_eq!(is_net_position_mode(&r, rules.get(&w2)), None);

    // A14: SingleLeader blocks 2nd wallet in same market.
    let d1 = obs(
        &e,
        &mut c_rule,
        &m,
        &mk_fill(&m, &w1, 1, Direction::U, Side::Buy, a("500"), a("1000"), t),
        &book,
        t,
    )?;
    assert_eq!(d1.reason, "BUY");
    let d2_single = obs(
        &e,
        &mut c_rule,
        &m,
        &mk_fill(
            &m,
            &w2,
            2,
            Direction::D,
            Side::Buy,
            a("500"),
            a("1000"),
            t + 1_000,
        ),
        &book,
        t + 1_000,
    )?;
    assert_ne!(d2_single.reason, "BUY");

    // A15: CopyMode::Independent — w1 (10% net) buys U, w2 (5% net) buys D!
    let mut c_ind = db::memory()?;
    let mut r_ind = setup_net_risk(&c_ind, &cfg, a("0.05"))?;
    r_ind.copy_mode = CopyMode::Independent;
    save_risk(&c_ind, &cfg, &r_ind)?;
    let mut w_rules = BTreeMap::new();
    w_rules.insert(
        w1.clone(),
        WalletRule {
            ratio: Some(a("0.10")),
            sizing_mode: Some(SizingMode::TargetNetPosition),
            ..Default::default()
        },
    );
    db::put(&c_ind, "wallet_rules", &w_rules)?;
    let da = obs(
        &e,
        &mut c_ind,
        &m,
        &mk_fill(&m, &w1, 1, Direction::U, Side::Buy, a("500"), a("1000"), t),
        &book,
        t,
    )?;
    let db_ = obs(
        &e,
        &mut c_ind,
        &m,
        &mk_fill(
            &m,
            &w2,
            2,
            Direction::D,
            Side::Buy,
            a("500"),
            a("1000"),
            t + 1_000,
        ),
        &book,
        t + 1_000,
    )?;
    assert_eq!(da.reason, "BUY");
    assert_eq!(db_.reason, "BUY");
    assert_eq!(our_qty(&c_ind, &cfg, &m.id, &w1, t + 1_000)?, a("100")); // 10%
    assert_eq!(our_qty(&c_ind, &cfg, &m.id, &w2, t + 1_000)?, a("50")); // 5%
    assert!(NetTrackState::load(&c_ind, &m.id, &w1, Direction::U)?.is_some());
    assert!(NetTrackState::load(&c_ind, &m.id, &w2, Direction::D)?.is_some());

    // A16: CopyMode::Quorum (confirmations = 2) — waits for 2nd wallet, triggering wallet becomes sole leader.
    let mut c_q = db::memory()?;
    let mut r_q = setup_net_risk(&c_q, &cfg, a("0.05"))?;
    r_q.copy_mode = CopyMode::Quorum;
    r_q.confirmations = Some(2);
    save_risk(&c_q, &cfg, &r_q)?;
    let dq1 = obs(
        &e,
        &mut c_q,
        &m,
        &mk_fill(&m, &w1, 1, Direction::U, Side::Buy, a("500"), a("1000"), t),
        &book,
        t,
    )?;
    assert_ne!(dq1.reason, "BUY", "first wallet alone must wait for quorum");
    let dq2 = obs(
        &e,
        &mut c_q,
        &m,
        &mk_fill(
            &m,
            &w2,
            2,
            Direction::U,
            Side::Buy,
            a("400"),
            a("800"),
            t + 1_000,
        ),
        &book,
        t + 1_000,
    )?;
    assert_eq!(dq2.reason, "BUY");
    assert_eq!(our_qty(&c_q, &cfg, &m.id, &w2, t + 1_000)?, a("40")); // w2's 800 * 5% = 40
    assert_eq!(our_qty(&c_q, &cfg, &m.id, &w1, t + 1_000)?, ZERO);

    Ok(())
}

/// A18, A19, A20, A21, A22, A23, A24: Sub-min order protection (never bumps 0.75 U to 1 U),
/// opt-in SmallAccum merging + global kill switch, risk caps, price caps, and signal guards.
#[test]
fn group_a_small_fill_accum_risk_caps_price_and_signal_guards() -> Result<()> {
    let (cfg, w, w1, _w2) = base_cfg()?;
    let mut m = zero_fee_market("6000006")?;
    m.min_value = a("1");
    m.min_qty = a("1");
    let t = m.start + 20_000;
    let book = book_with(t, &[("0.50", "2000")], &[("0.49", "2000")]);
    let e = Engine::new(&cfg, &w);

    // A18: Sub-min order (`30 @ 0.50 * 5% = 1.5 shares = 0.75 U < 1 U`) with small_fill_accumulate = false
    // NEVER bumps to 1 U!
    let mut c1 = db::memory()?;
    let r1 = setup_net_risk(&c1, &cfg, a("0.05"))?;
    let d_sub = obs(
        &e,
        &mut c1,
        &m,
        &mk_fill(&m, &w1, 1, Direction::U, Side::Buy, a("15"), a("30"), t),
        &book,
        t,
    )?;
    assert_eq!(diag_code(&d_sub), Some("BELOW_MIN_VALUE"));
    assert_eq!(our_qty(&c1, &cfg, &m.id, &w1, t)?, ZERO);

    // A19: Opt-in `small_fill_accumulate = true`: 30 + 30 @ 0.50 * 5% = 0.75 + 0.75 = 1.50 U >= 1 U -> fires 3 shares!
    let mut c2 = db::memory()?;
    let mut r2 = setup_net_risk(&c2, &cfg, a("0.05"))?;
    r2.small_fill_accumulate = true;
    save_risk(&c2, &cfg, &r2)?;
    let ds1 = obs(
        &e,
        &mut c2,
        &m,
        &mk_fill(&m, &w1, 1, Direction::U, Side::Buy, a("15"), a("30"), t),
        &book,
        t,
    )?;
    assert_eq!(diag_code(&ds1), Some("SMALL_FILL_ACCUMULATED"));
    let st_mid = NetTrackState::load(&c2, &m.id, &w1, Direction::U)?.unwrap();
    assert_eq!(st_mid.small_accum.pending_shares, a("1.5"));
    assert_eq!(st_mid.status_tag(), "SMALL_ACCUM");
    let ds2 = obs(
        &e,
        &mut c2,
        &m,
        &mk_fill(
            &m,
            &w1,
            2,
            Direction::U,
            Side::Buy,
            a("15"),
            a("30"),
            t + 2_000,
        ),
        &book,
        t + 2_000,
    )?;
    assert_eq!(ds2.reason, "BUY");
    assert_eq!(our_qty(&c2, &cfg, &m.id, &w1, t + 2_000)?, a("3"));
    let st_clr = NetTrackState::load(&c2, &m.id, &w1, Direction::U)?.unwrap();
    assert!(st_clr.small_accum.is_empty());

    // A20: Global kill switch for `small_fill_accumulate`.
    let rule_on = WalletRule {
        small_fill_accumulate: Some(true),
        ..Default::default()
    };
    assert!(!effective_small_accum(&r1, Some(&rule_on)));
    assert!(effective_small_accum(&r2, Some(&rule_on)));

    // A21 & A22: max_order, add_max_order, max_market, daily_loss caps.
    let mut c3 = db::memory()?;
    let mut r3 = setup_net_risk(&c3, &cfg, a("0.05"))?;
    r3.max_order = a("20");
    r3.add_max_order = a("10");
    r3.max_market = a("25");
    save_risk(&c3, &cfg, &r3)?;
    // Buy 1: 1000 @ 0.50 -> D=50 (25 U), capped by max_order=20 U -> 40 shares (20 U).
    let dc1 = obs(
        &e,
        &mut c3,
        &m,
        &mk_fill(&m, &w1, 1, Direction::U, Side::Buy, a("500"), a("1000"), t),
        &book,
        t,
    )?;
    assert_eq!(dc1.reason, "BUY");
    assert_eq!(our_qty(&c3, &cfg, &m.id, &w1, t)?, a("40"));
    // Buy 2: +1000 @ 0.50 -> add_max_order=10 U -> 20 shares (10 U), 20 + 10 = 30 > max_market 25 -> rejected!
    let dc2 = obs(
        &e,
        &mut c3,
        &m,
        &mk_fill(
            &m,
            &w1,
            2,
            Direction::U,
            Side::Buy,
            a("500"),
            a("1000"),
            t + 5_000,
        ),
        &book,
        t + 5_000,
    )?;
    assert_eq!(dc2.reason, "单场累计已满");
    assert_eq!(diag_code(&dc2), Some("MAX_MARKET_CAP"));
    assert_eq!(our_qty(&c3, &cfg, &m.id, &w1, t + 5_000)?, a("40"));

    // A23: Price protection (`max_price` + `add_no_raise_avg_cost`).
    let mut c4 = db::memory()?;
    let mut r4 = setup_net_risk(&c4, &cfg, a("0.05"))?;
    r4.max_price = Some(a("0.60"));
    r4.add_no_raise_avg_cost = true;
    save_risk(&c4, &cfg, &r4)?;
    let dp1 = obs(
        &e,
        &mut c4,
        &m,
        &mk_fill(&m, &w1, 1, Direction::U, Side::Buy, a("500"), a("1000"), t),
        &book,
        t,
    )?;
    assert_eq!(dp1.reason, "BUY");
    // Ask moves to 0.55 > open avg 0.50: add_no_raise_avg_cost blocks buying at 0.55!
    let book_hi = book_with(t + 3_000, &[("0.55", "1000")], &[("0.54", "1000")]);
    let dp2 = obs(
        &e,
        &mut c4,
        &m,
        &mk_fill(
            &m,
            &w1,
            2,
            Direction::U,
            Side::Buy,
            a("550"),
            a("1000"),
            t + 3_000,
        ),
        &book_hi,
        t + 3_000,
    )?;
    assert_ne!(dp2.reason, "BUY");
    assert_eq!(our_qty(&c4, &cfg, &m.id, &w1, t + 3_000)?, a("50"));

    // A24: Passive maker fill (`taker=false`), late close window, paused state all block cleanly.
    let mut c5 = db::memory()?;
    setup_net_risk(&c5, &cfg, a("0.05"))?;
    let mut passive = mk_fill(&m, &w1, 1, Direction::U, Side::Buy, a("500"), a("1000"), t);
    passive.taker = false;
    let d_pas = obs(&e, &mut c5, &m, &passive, &book, t)?;
    assert_eq!(d_pas.reason, "被动买入");

    let late_t = m.end - 5_000;
    let d_late = obs(
        &e,
        &mut c5,
        &m,
        &mk_fill(
            &m,
            &w1,
            2,
            Direction::U,
            Side::Buy,
            a("500"),
            a("1000"),
            late_t,
        ),
        &book,
        late_t,
    )?;
    assert_ne!(d_late.reason, "BUY");

    db::write(&mut c5, |tx| db::pause(tx, "test-pause", "手动测试暂停"))?;
    let d_paused = obs(
        &e,
        &mut c5,
        &m,
        &mk_fill(
            &m,
            &w1,
            3,
            Direction::U,
            Side::Buy,
            a("500"),
            a("1000"),
            t + 1_000,
        ),
        &book,
        t + 1_000,
    )?;
    assert_ne!(d_paused.reason, "BUY");

    Ok(())
}

// ============================================================================
// GROUP B (B26–B45): Missed-fill GapLot & opt-in Catch-Up invariants
// ============================================================================

/// B26, B27, B28, B29, B30, B31, B32, B33, B34: GapLot FIFO catch-up rules,
/// default OFF vs opt-in ON, NEVER triggered by book tick / sell / restart,
/// historical `lot.max_price` strict guard + signed order limit clamp, age & cash caps.
#[test]
fn group_b_gap_catchup_invariants_price_ceiling_expiry_and_caps() -> Result<()> {
    let (cfg, w, w1, _w2) = base_cfg()?;
    let m = zero_fee_market("6000010")?;
    let t = m.start + 20_000;
    let e = Engine::new(&cfg, &w);

    // B26 & B28: Default catchup_enabled = false records GapLot, book tick never buys,
    // and next BUY copies only the new increment!
    {
        let mut c = db::memory()?;
        setup_net_risk(&c, &cfg, a("0.05"))?;
        let high_book = book_with(t, &[("0.55", "1000")], &[("0.54", "1000")]);
        let d1 = obs(
            &e,
            &mut c,
            &m,
            &mk_fill(&m, &w1, 1, Direction::U, Side::Buy, a("500"), a("1000"), t),
            &high_book,
            t,
        )?;
        assert_ne!(d1.reason, "BUY");
        let st1 = NetTrackState::load(&c, &m.id, &w1, Direction::U)?.unwrap();
        assert_eq!(st1.pending_gaps.len(), 1);
        assert_eq!(st1.pending_gaps[0].remaining_shares, a("50"));
        assert_eq!(st1.pending_gaps[0].max_price, a("0.51"));

        // B28: Price drops to 0.50 -> `on_book_update` with NO new target BUY MUST NOT buy!
        let good_book = book_with(t + 2_000, &[("0.50", "1000")], &[("0.49", "1000")]);
        let tick_decs = db::write(&mut c, |tx| e.on_book_update(tx, &m, &good_book, t + 2_000))?;
        assert!(tick_decs.is_empty());
        assert_eq!(our_qty(&c, &cfg, &m.id, &w1, t + 2_000)?, ZERO);

        // Fill 2: +500 @ 0.50 with catchup OFF -> buys ONLY 25 shares, NOT 75!
        let d2 = obs(
            &e,
            &mut c,
            &m,
            &mk_fill(
                &m,
                &w1,
                2,
                Direction::U,
                Side::Buy,
                a("250"),
                a("500"),
                t + 5_000,
            ),
            &good_book,
            t + 5_000,
        )?;
        assert_eq!(d2.reason, "BUY");
        assert_eq!(our_qty(&c, &cfg, &m.id, &w1, t + 5_000)?, a("25"));
    }

    // B27, B30, B31: Opt-in catchup_enabled = true enforces historical `lot.max_price` ceiling
    // AND clamps signed `Intent.limit <= lot.max_price` when catchup IS included!
    {
        let mut c = db::memory()?;
        let mut r = setup_net_risk(&c, &cfg, a("0.05"))?;
        r.catchup_enabled = true;
        r.catchup_max_age_ms = 30_000;
        save_risk(&c, &cfg, &r)?;

        // Miss #1: vwap = 0.50, chase = 0.01 -> lot.max_price = 0.51; ask is 0.55 -> missed!
        let high_book = book_with(t, &[("0.55", "1000")], &[("0.54", "1000")]);
        let d1 = obs(
            &e,
            &mut c,
            &m,
            &mk_fill(&m, &w1, 1, Direction::U, Side::Buy, a("500"), a("1000"), t),
            &high_book,
            t,
        )?;
        assert_ne!(d1.reason, "BUY");

        // B30: Signal #2 at 0.54 (limit 0.55) while book ask is 0.54 > lot.max_price (0.51):
        // buys ONLY normal 25 shares @ 0.54, SKIPS Lot 1 (leaves 50-share gap untouched!).
        let book_54 = book_with(t + 3_000, &[("0.54", "1000")], &[("0.53", "1000")]);
        let d2 = obs(
            &e,
            &mut c,
            &m,
            &mk_fill(
                &m,
                &w1,
                2,
                Direction::U,
                Side::Buy,
                a("270"),
                a("500"),
                t + 3_000,
            ),
            &book_54,
            t + 3_000,
        )?;
        assert_eq!(d2.reason, "BUY");
        assert_eq!(our_qty(&c, &cfg, &m.id, &w1, t + 3_000)?, a("25"));
        let st2 = NetTrackState::load(&c, &m.id, &w1, Direction::U)?.unwrap();
        assert_eq!(st2.total_gap_shares()?, a("50"));

        // B31: Signal #3 at vwap = 0.53 (signal limit = 0.54), book ask drops to 0.49 with deep liquidity:
        // Catch-up IS included (25 normal + 50 catchup = 75 shares -> H = 100), AND signed intent.limit <= 0.51!
        let book_49 = book_with(t + 6_000, &[("0.49", "1000")], &[("0.48", "1000")]);
        let d3 = obs(
            &e,
            &mut c,
            &m,
            &mk_fill(
                &m,
                &w1,
                3,
                Direction::U,
                Side::Buy,
                a("265"),
                a("500"),
                t + 6_000,
            ),
            &book_49,
            t + 6_000,
        )?;
        assert_eq!(d3.reason, "BUY");
        let intent3 = load_intent(&c, d3.intent.as_deref().unwrap())?;
        assert!(
            intent3.limit <= a("0.51"),
            "signed limit {} must be clamped to lot.max_price 0.51",
            intent3.limit
        );
        assert_eq!(intent3.net_catchup_shares, a("50"));
        assert_eq!(our_qty(&c, &cfg, &m.id, &w1, t + 6_000)?, a("100"));
        let st3 = NetTrackState::load(&c, &m.id, &w1, Direction::U)?.unwrap();
        assert!(st3.pending_gaps.is_empty());
    }

    // B32, B33, B34: FIFO ordering, `catchup_max_age_ms` expiry, and `catchup_max_order` cap.
    {
        let mut c = db::memory()?;
        let mut r = setup_net_risk(&c, &cfg, a("0.05"))?;
        r.catchup_enabled = true;
        r.catchup_max_age_ms = 10_000;
        r.catchup_max_order = a("15"); // at 0.50 allows max 30 catch-up shares
        save_risk(&c, &cfg, &r)?;

        let high = book_with(t, &[("0.60", "1000")], &[("0.59", "1000")]);
        // Miss A at t (50 shares) — will expire by t + 12_000
        let _ = obs(
            &e,
            &mut c,
            &m,
            &mk_fill(&m, &w1, 1, Direction::U, Side::Buy, a("500"), a("1000"), t),
            &high,
            t,
        )?;
        // Miss B at t + 5_000 (40 shares) — valid at t + 12_000
        let _ = obs(
            &e,
            &mut c,
            &m,
            &mk_fill(
                &m,
                &w1,
                2,
                Direction::U,
                Side::Buy,
                a("400"),
                a("800"),
                t + 5_000,
            ),
            &high,
            t + 5_000,
        )?;
        // Miss C at t + 8_000 (40 shares) — valid at t + 12_000
        let _ = obs(
            &e,
            &mut c,
            &m,
            &mk_fill(
                &m,
                &w1,
                3,
                Direction::U,
                Side::Buy,
                a("400"),
                a("800"),
                t + 8_000,
            ),
            &high,
            t + 8_000,
        )?;

        // At t + 12_000: Miss A expired (>10s), Miss B (40) & Miss C (40) valid; catchup_max_order = 15 U => 30 shares from Miss B (FIFO)!
        let good = book_with(t + 12_000, &[("0.50", "2000")], &[("0.49", "2000")]);
        let d_cu = obs(
            &e,
            &mut c,
            &m,
            &mk_fill(
                &m,
                &w1,
                4,
                Direction::U,
                Side::Buy,
                a("100"),
                a("200"),
                t + 12_000,
            ),
            &good,
            t + 12_000,
        )?;
        assert_eq!(d_cu.reason, "BUY");
        assert_eq!(our_qty(&c, &cfg, &m.id, &w1, t + 12_000)?, a("40"));
        let st = NetTrackState::load(&c, &m.id, &w1, Direction::U)?.unwrap();
        assert_eq!(st.pending_gaps.len(), 2);
        assert_eq!(st.pending_gaps[0].remaining_shares, a("10"));
        assert_eq!(st.pending_gaps[1].remaining_shares, a("40"));
    }

    // B29: Restart & history backfill never trigger catch-up autonomously.
    {
        let mut c = db::memory()?;
        let mut r = setup_net_risk(&c, &cfg, a("0.05"))?;
        r.catchup_enabled = true;
        save_risk(&c, &cfg, &r)?;
        let high = book_with(t, &[("0.60", "1000")], &[("0.59", "1000")]);
        let _ = obs(
            &e,
            &mut c,
            &m,
            &mk_fill(&m, &w1, 1, Direction::U, Side::Buy, a("500"), a("1000"), t),
            &high,
            t,
        )?;
        let e_restarted = Engine::new(&cfg, &w);
        let good = book_with(t + 3_000, &[("0.50", "1000")], &[("0.49", "1000")]);
        let hist_f = mk_fill(
            &m,
            &w1,
            2,
            Direction::U,
            Side::Buy,
            a("250"),
            a("500"),
            t + 2_000,
        );
        let hist = db::write(&mut c, |tx| {
            e_restarted.ingest(
                tx,
                Observation {
                    fill: &hist_f,
                    market: &m,
                    book: Some(&good),
                    observed: t + 3_000,
                    now: t + 3_000,
                    history: true,
                },
                &(),
            )
        })?;
        assert_eq!(hist.reason, "历史补账");
        assert_eq!(our_qty(&c, &cfg, &m.id, &w1, t + 3_000)?, ZERO);
    }

    Ok(())
}

/// B35–B45: Zero-fill & partial-fill gap accounting, proportional shrink on sell,
/// invalidation on exit/settlement/unfollow/mute, MAX_GAP_LOTS bound & kill switches.
#[test]
fn group_b_zero_partial_reconcile_cleanup_and_kill_switches() -> Result<()> {
    let (cfg, w, w1, _w2) = base_cfg()?;
    let m = zero_fee_market("6000011")?;
    let t = m.start + 20_000;
    let book = book_with(t, &[("0.50", "2000")], &[("0.49", "2000")]);

    // B35 & B36: Zero-fill NEVER consumes existing gaps; partial-fill consumes ONLY excess over normal.
    {
        let mut c = db::memory()?;
        let mut r = setup_net_risk(&c, &cfg, a("0.05"))?;
        r.catchup_enabled = true;
        save_risk(&c, &cfg, &r)?;

        // Seed an existing 20-share GapLot on target=400.
        seed_target_balance(&c, &m.id, &w1, a("400"), ZERO)?;
        let mut st = NetTrackState::new(&m.id, &w1, Direction::U, t);
        st.last_target_qty = a("400");
        st.push_gap(GapLot {
            source_fill_id: "prior-miss".into(),
            created_ms: t,
            max_price: a("0.55"),
            remaining_shares: a("20"),
            round_id: 1,
            reason: "prior".into(),
            target_qty_at_miss: a("400"),
            signal: None,
            orders: Vec::new(),
        });
        st.save(&c)?;

        // B35: Planned order for +600 (normal=30, catchup=20 => planned=50) reconciles ZERO-FILL Cancelled
        // -> existing 20-share gap MUST survive AND new 30-share gap added (= 50)!
        let f_z = mk_fill(
            &m,
            &w1,
            1,
            Direction::U,
            Side::Buy,
            a("300"),
            a("600"),
            t + 2_000,
        );
        let q_z = orders::quote(&m, &book, Direction::U, Side::Buy, a("25"), a("0.51"))?;
        let mut i_z = Intent::plan(&f_z, 1, a("25"), a("0.51"), a("0.50"), q_z);
        i_z.net_desired_qty = Some(a("50"));
        i_z.net_planned_delta = Some(a("50"));
        i_z.net_catchup_shares = a("20");
        db::write(&mut c, |tx| {
            assert!(i_z.reserve(tx)?);
            orders::reconcile(
                tx,
                &cfg,
                &i_z.hash,
                Status::Cancelled,
                Receipt::default(),
                t + 2_500,
            )
        })?;
        let st_z = NetTrackState::load(&c, &m.id, &w1, Direction::U)?.unwrap();
        assert_eq!(st_z.total_gap_shares()?, a("50")); // 20 + 30

        // B36: Next planned order for +400 (normal=20, catchup=50 => planned=70) reconciles
        // PartialCancelled with 35 shares filled (20 normal + 15 catchup) -> consumes ONLY 15 of 50!
        let f_p = mk_fill(
            &m,
            &w1,
            2,
            Direction::U,
            Side::Buy,
            a("200"),
            a("400"),
            t + 4_000,
        );
        let q_p = orders::quote(&m, &book, Direction::U, Side::Buy, a("35"), a("0.51"))?;
        let mut i_p = Intent::plan(&f_p, 2, a("35"), a("0.51"), a("0.50"), q_p);
        i_p.net_desired_qty = Some(a("70"));
        i_p.net_planned_delta = Some(a("70"));
        i_p.net_catchup_shares = a("50");
        db::write(&mut c, |tx| {
            assert!(i_p.reserve(tx)?);
            orders::reconcile(
                tx,
                &cfg,
                &i_p.hash,
                Status::PartialCancelled,
                Receipt {
                    cash: a("17.5"),
                    qty: a("35"),
                    fee_asset: ZERO,
                },
                t + 4_500,
            )
        })?;
        let st_p = NetTrackState::load(&c, &m.id, &w1, Direction::U)?.unwrap();
        assert_eq!(st_p.total_gap_shares()?, a("35")); // 50 - 15 = 35
    }

    // B37–B45: MAX_GAP_LOTS bound, proportional shrink on sell, unfollow/mute/settle cleanup & kill switches.
    {
        let mut c = db::memory()?;
        let mut r = setup_net_risk(&c, &cfg, a("0.05"))?;
        let configured = follow::configured(&cfg, &w, false);
        db::write(&mut c, |tx| {
            follow::adopt(tx, &cfg, &w, &configured, t)?;
            Ok(())
        })?;
        let mut st = NetTrackState::new(&m.id, &w1, Direction::U, t);
        // B43: Dedup by (source_fill_id, round_id) + MAX_GAP_LOTS bound.
        for i in 0..(MAX_GAP_LOTS + 8) {
            st.push_gap(GapLot {
                source_fill_id: format!("fill-{i}"),
                created_ms: t + i as i64,
                max_price: a("0.55"),
                remaining_shares: a("10"),
                round_id: 1,
                reason: "miss".into(),
                target_qty_at_miss: a("200"),
                signal: None,
                orders: Vec::new(),
            });
        }
        assert_eq!(st.pending_gaps.len(), MAX_GAP_LOTS);
        // B37 & B38: Proportional shrink of gaps & small_accum on 50% partial sell (2000 -> 1000).
        st.pending_gaps.truncate(1);
        st.pending_gaps[0].remaining_shares = a("25");
        st.small_accum.pending_shares = a("2");
        st.small_accum.pending_cash_est = a("1");
        st.on_target_sell(
            a("2000"),
            a("1000"),
            m.leftover(),
            a("37.5"),
            a("0.05"),
            t + 1_000,
        )?;
        assert_eq!(st.pending_gaps[0].remaining_shares, a("12.5"));
        assert_eq!(st.small_accum.pending_shares, a("1"));
        st.save(&c)?;

        // B41: Unfollowing wallet via `follow::change_checked` clears its gaps & small_accum!
        let rev0 = follow::revision(&c, &cfg, &w)?;
        let _ = db::write(&mut c, |tx| {
            follow::change_checked(
                tx,
                &cfg,
                &w,
                &[follow::Item {
                    address: w1.clone(),
                    follow: false,
                    name: String::new(),
                }],
                follow::By::Web,
                t + 2_000,
                &rev0,
            )
        })?;
        let st_un = NetTrackState::load(&c, &m.id, &w1, Direction::U)?.unwrap();
        assert!(st_un.pending_gaps.is_empty());
        assert!(st_un.small_accum.is_empty());

        // B42: Muting wallet via `follow::set_muted_checked` clears its gaps & small_accum!
        let mut st_m = st_un;
        st_m.push_gap(GapLot {
            source_fill_id: "before-mute".into(),
            created_ms: t + 2_500,
            max_price: a("0.55"),
            remaining_shares: a("10"),
            round_id: 1,
            reason: "miss".into(),
            target_qty_at_miss: a("200"),
            signal: None,
            orders: Vec::new(),
        });
        st_m.save(&c)?;
        let rev1 = follow::revision(&c, &cfg, &w)?;
        let _ = db::write(&mut c, |tx| {
            follow::set_muted_checked(
                tx,
                &cfg,
                &w,
                std::slice::from_ref(&w1),
                true,
                follow::By::Web,
                t + 3_000,
                &rev1,
            )
        })?;
        let st_muted = NetTrackState::load(&c, &m.id, &w1, Direction::U)?.unwrap();
        assert!(st_muted.pending_gaps.is_empty());

        // B40: Market settlement clears gaps, waiting_new_round, and ord_track.
        let mut st_s = st_muted;
        st_s.waiting_new_round = true;
        st_s.push_gap(GapLot {
            source_fill_id: "before-settle".into(),
            created_ms: t + 3_500,
            max_price: a("0.55"),
            remaining_shares: a("10"),
            round_id: 1,
            reason: "miss".into(),
            target_qty_at_miss: a("200"),
            signal: None,
            orders: Vec::new(),
        });
        st_s.save(&c)?;
        db::write(&mut c, |tx| {
            orders::settle(tx, &cfg, &m, Direction::U, m.end + 1_000)
        })?;
        let st_settled = NetTrackState::load(&c, &m.id, &w1, Direction::U)?.unwrap();
        assert!(st_settled.pending_gaps.is_empty());
        assert!(!st_settled.waiting_new_round);

        // B44 & B45: Global catchup kill switch vs per-wallet disable.
        r.catchup_enabled = false;
        assert!(!effective_catchup(
            &r,
            Some(&WalletRule {
                catchup_enabled: Some(true),
                ..Default::default()
            })
        ));
        r.catchup_enabled = true;
        assert!(!effective_catchup(
            &r,
            Some(&WalletRule {
                catchup_enabled: Some(false),
                ..Default::default()
            })
        ));
        assert!(effective_catchup(
            &r,
            Some(&WalletRule {
                catchup_enabled: None,
                ..Default::default()
            })
        ));
    }

    Ok(())
}

// ============================================================================
// GROUP C (C46–C60): Proportional SELL, pre-existing isolation & manual takeover
// ============================================================================

/// C46–C50: Proportional SELL (synced, under-target, never reverse-buy on sell, full exit
/// preserving manual shares, partial sell ExitGap & pause).
#[test]
fn group_c_proportional_sell_never_reverse_buy_and_exit_gaps() -> Result<()> {
    let (cfg, w, w1, _w2) = base_cfg()?;
    let m = zero_fee_market("6000020")?;
    let t = m.start + 20_000;
    let book = book_with(t, &[("0.50", "2000")], &[("0.49", "2000")]);
    let e = Engine::new(&cfg, &w);

    // C46 & C49: Synced partial sell 50% (1000 -> 500 => H: 50 -> 25), then full exit (500 -> 0 => H: 0).
    {
        let mut c = db::memory()?;
        setup_net_risk(&c, &cfg, a("0.05"))?;
        assert_eq!(
            obs(
                &e,
                &mut c,
                &m,
                &mk_fill(&m, &w1, 1, Direction::U, Side::Buy, a("500"), a("1000"), t),
                &book,
                t
            )?
            .reason,
            "BUY"
        );
        assert_eq!(our_qty(&c, &cfg, &m.id, &w1, t)?, a("50"));
        assert_eq!(
            obs(
                &e,
                &mut c,
                &m,
                &mk_fill(
                    &m,
                    &w1,
                    2,
                    Direction::U,
                    Side::Sell,
                    a("245"),
                    a("500"),
                    t + 5_000
                ),
                &book,
                t + 5_000
            )?
            .reason,
            "SELL"
        );
        assert_eq!(our_qty(&c, &cfg, &m.id, &w1, t + 5_000)?, a("25"));
        assert_eq!(
            obs(
                &e,
                &mut c,
                &m,
                &mk_fill(
                    &m,
                    &w1,
                    3,
                    Direction::U,
                    Side::Sell,
                    a("245"),
                    a("500"),
                    t + 10_000
                ),
                &book,
                t + 10_000
            )?
            .reason,
            "SELL"
        );
        assert_eq!(our_qty(&c, &cfg, &m.id, &w1, t + 10_000)?, ZERO);
    }

    // C47 & C48: Under-target (`H0 = 50 < D1 = 90` when T: 2000 -> 1800) MUST still sell 10% (5 shares -> 45),
    // NEVER skipping sell and NEVER reverse-buying +40!
    {
        let mut c = db::memory()?;
        setup_net_risk(&c, &cfg, a("0.05"))?;
        assert_eq!(
            obs(
                &e,
                &mut c,
                &m,
                &mk_fill(&m, &w1, 1, Direction::U, Side::Buy, a("500"), a("1000"), t),
                &book,
                t
            )?
            .reason,
            "BUY"
        );
        assert_eq!(our_qty(&c, &cfg, &m.id, &w1, t)?, a("50"));
        // Target buys +1000 at high price -> missed (T = 2000, H = 50 < D = 100).
        let high = book_with(t + 2_000, &[("0.80", "1000")], &[("0.49", "1000")]);
        let _ = obs(
            &e,
            &mut c,
            &m,
            &mk_fill(
                &m,
                &w1,
                2,
                Direction::U,
                Side::Buy,
                a("500"),
                a("1000"),
                t + 2_000,
            ),
            &high,
            t + 2_000,
        )?;
        assert_eq!(our_qty(&c, &cfg, &m.id, &w1, t + 2_000)?, a("50"));
        // Target sells 10% (200 shares: T 2000 -> 1800, D1 = 90 > H0 = 50): MUST sell 5 shares leaving 45!
        let d_sell = obs(
            &e,
            &mut c,
            &m,
            &mk_fill(
                &m,
                &w1,
                3,
                Direction::U,
                Side::Sell,
                a("98"),
                a("200"),
                t + 5_000,
            ),
            &book,
            t + 5_000,
        )?;
        assert_eq!(d_sell.reason, "SELL");
        assert_eq!(our_qty(&c, &cfg, &m.id, &w1, t + 5_000)?, a("45"));
    }

    // C50: Partial-fill sell shortfall updates `NetTrackState.last_our_qty`, waits its time for better bids,
    // and then pauses opening with an `ExitGap`.
    {
        let mut c = db::memory()?;
        setup_net_risk(&c, &cfg, a("0.05"))?;
        assert_eq!(
            obs(
                &e,
                &mut c,
                &m,
                &mk_fill(&m, &w1, 1, Direction::U, Side::Buy, a("500"), a("1000"), t),
                &book,
                t
            )?
            .reason,
            "BUY"
        );
        // Shallow bid book has only 10 shares when we want to sell 25 -> 15 are left over!
        let thin_bid = book_with(t + 5_000, &[("0.50", "1000")], &[("0.49", "10")]);
        let d_ps = obs(
            &e,
            &mut c,
            &m,
            &mk_fill(
                &m,
                &w1,
                2,
                Direction::U,
                Side::Sell,
                a("245"),
                a("500"),
                t + 5_000,
            ),
            &thin_bid,
            t + 5_000,
        )?;
        assert_eq!(d_ps.reason, "SELL");
        assert_eq!(our_qty(&c, &cfg, &m.id, &w1, t + 5_000)?, a("40"));
        let st = NetTrackState::load(&c, &m.id, &w1, Direction::U)?.unwrap();
        assert_eq!(st.last_our_qty, a("40"));
        assert!(
            !db::flag(&c, "pause")?,
            "the other 15 are still being tried"
        );
        let over = t + 5_000 + QUEUED_EXIT_TTL_MS + 1;
        assert_eq!(db::write(&mut c, |tx| e.expire_pending_exits(tx, over))?, 1);
        assert!(db::flag(&c, "pause")?);
        let gap: predict_cluster::engine::ExitGap =
            db::get(&c, &format!("exit_gap:{}", m.id))?.expect("exit_gap saved");
        assert_eq!((gap.actual_qty, gap.gap_qty), (a("40"), a("15")));
    }

    Ok(())
}

/// C51–C60: Pre-existing position isolation (`waiting_new_round`), partial sell keeps isolation,
/// full exit lifts isolation, runtime auto-isolation, and opt-in `manual_takeover` (`future_only`
/// with proportional baseline scaling + `full_sync` + all safety refusals).
#[test]
fn group_c_waiting_new_round_and_opt_in_manual_takeover() -> Result<()> {
    let (cfg, w, w1, _w2) = base_cfg()?;
    let m = zero_fee_market("6000021")?;
    let t = m.start + 20_000;
    let book = book_with(t, &[("0.50", "5000")], &[("0.49", "5000")]);
    let e = Engine::new(&cfg, &w);

    // C51–C54: Proactive seeding -> add-on blocked -> partial sell keeps waiting -> full exit lifts -> next round buys!
    {
        let mut c = db::memory()?;
        setup_net_risk(&c, &cfg, a("0.05"))?;
        seed_target_balance(&c, &m.id, &w1, a("1000"), ZERO)?;
        let seeded = db::write(&mut c, |tx| {
            seed_waiting_for_existing_targets(tx, &cfg, None, t)
        })?;
        assert_eq!(seeded, 1);
        let st0 = NetTrackState::load(&c, &m.id, &w1, Direction::U)?.unwrap();
        assert!(st0.waiting_new_round);
        assert_eq!(st0.baseline_target_qty, a("1000"));
        assert_eq!(st0.status_tag(), "WAITING_NEW_ROUND");

        // C52: Target adds +500 (T: 1000 -> 1500) -> BLOCKED!
        let d_add = obs(
            &e,
            &mut c,
            &m,
            &mk_fill(
                &m,
                &w1,
                1,
                Direction::U,
                Side::Buy,
                a("250"),
                a("500"),
                t + 2_000,
            ),
            &book,
            t + 2_000,
        )?;
        assert_eq!(diag_code(&d_add), Some("WAITING_NEW_ROUND"));
        assert_eq!(our_qty(&c, &cfg, &m.id, &w1, t + 2_000)?, ZERO);

        // C53: Target partially sells 1000 (T: 1500 -> 500) -> STILL waiting!
        let _ = obs(
            &e,
            &mut c,
            &m,
            &mk_fill(
                &m,
                &w1,
                2,
                Direction::U,
                Side::Sell,
                a("490"),
                a("1000"),
                t + 4_000,
            ),
            &book,
            t + 4_000,
        )?;
        assert!(
            NetTrackState::load(&c, &m.id, &w1, Direction::U)?
                .unwrap()
                .waiting_new_round
        );
        let d_add2 = obs(
            &e,
            &mut c,
            &m,
            &mk_fill(
                &m,
                &w1,
                3,
                Direction::U,
                Side::Buy,
                a("100"),
                a("200"),
                t + 6_000,
            ),
            &book,
            t + 6_000,
        )?;
        assert_eq!(diag_code(&d_add2), Some("WAITING_NEW_ROUND"));

        // C54: Target fully exits 700 (T: 700 -> 0) -> waiting lifted, round_id=2, next fresh buy copies cleanly!
        let _ = obs(
            &e,
            &mut c,
            &m,
            &mk_fill(
                &m,
                &w1,
                4,
                Direction::U,
                Side::Sell,
                a("343"),
                a("700"),
                t + 8_000,
            ),
            &book,
            t + 8_000,
        )?;
        let st_flat = NetTrackState::load(&c, &m.id, &w1, Direction::U)?.unwrap();
        assert!(!st_flat.waiting_new_round);
        assert_eq!(st_flat.round_id, 2);

        let d_fresh = obs(
            &e,
            &mut c,
            &m,
            &mk_fill(
                &m,
                &w1,
                5,
                Direction::U,
                Side::Buy,
                a("500"),
                a("1000"),
                t + 10_000,
            ),
            &book,
            t + 10_000,
        )?;
        assert_eq!(d_fresh.reason, "BUY");
        assert_eq!(our_qty(&c, &cfg, &m.id, &w1, t + 10_000)?, a("50"));
    }

    // C55: Runtime auto-isolation even if `seed_waiting_for_existing_targets` wasn't called beforehand.
    {
        let mut c = db::memory()?;
        setup_net_risk(&c, &cfg, a("0.05"))?;
        seed_target_balance(&c, &m.id, &w1, a("800"), ZERO)?;
        let d = obs(
            &e,
            &mut c,
            &m,
            &mk_fill(&m, &w1, 1, Direction::U, Side::Buy, a("200"), a("400"), t),
            &book,
            t,
        )?;
        assert_eq!(diag_code(&d), Some("WAITING_NEW_ROUND"));
        assert!(
            NetTrackState::load(&c, &m.id, &w1, Direction::U)?
                .unwrap()
                .waiting_new_round
        );
    }

    // C56, C57, C59, C60: Opt-in manual_takeover `future_only` + preview + refusals + baseline scaling.
    {
        let mut c = db::memory()?;
        let mut r = setup_net_risk(&c, &cfg, a("0.05"))?;
        seed_target_balance(&c, &m.id, &w1, a("1000"), ZERO)?;
        db::write(&mut c, |tx| {
            seed_waiting_for_existing_targets(tx, &cfg, None, t)
        })?;

        // Preview works when allow_manual_takeover == false, but commit REFUSES!
        let prev = manual_takeover(&c, &cfg, &m.id, &w1, Direction::U, "future_only", true, t)?;
        assert_eq!(prev["allow_manual_takeover"], false);
        assert_eq!(prev["desired_qty"], "0");
        assert_eq!(prev["gap_shares"], "0");
        assert_eq!(prev["full_target_desired_qty"], "50");
        assert!(
            db::write(&mut c, |tx| {
                manual_takeover(tx, &cfg, &m.id, &w1, Direction::U, "future_only", false, t)
            })
            .is_err()
        );

        // C59: Refuses when market is locked!
        r.allow_manual_takeover = true;
        save_risk(&c, &cfg, &r)?;
        db::write(&mut c, |tx| db::lock(tx, &m.id, "测试冻结"))?;
        assert!(
            db::write(&mut c, |tx| {
                manual_takeover(tx, &cfg, &m.id, &w1, Direction::U, "future_only", false, t)
            })
            .is_err()
        );
        c.execute("DELETE FROM kv WHERE key=?", [format!("lock:{}", m.id)])?;

        // C57: Confirm `future_only` -> ZERO immediate order, ZERO manual shares claimed!
        let _ = db::write(&mut c, |tx| {
            manual_takeover(tx, &cfg, &m.id, &w1, Direction::U, "future_only", false, t)
        })?;
        assert_eq!(our_qty(&c, &cfg, &m.id, &w1, t)?, ZERO);
        // Next buy +400 (T: 1000 -> 1400) -> copies ONLY 400 * 5% = 20 shares!
        let d_fu = obs(
            &e,
            &mut c,
            &m,
            &mk_fill(
                &m,
                &w1,
                1,
                Direction::U,
                Side::Buy,
                a("200"),
                a("400"),
                t + 2_000,
            ),
            &book,
            t + 2_000,
        )?;
        assert_eq!(d_fu.reason, "BUY");
        assert_eq!(our_qty(&c, &cfg, &m.id, &w1, t + 2_000)?, a("20"));

        // C60: Target sells 50% (T: 1400 -> 700): our 20 -> 10, baseline_target_qty scales 1000 -> 500;
        // Next buy +200 (T: 700 -> 900) => eff_target = 900 - 500 = 400 => D = 20 => buys +10!
        let _ = obs(
            &e,
            &mut c,
            &m,
            &mk_fill(
                &m,
                &w1,
                2,
                Direction::U,
                Side::Sell,
                a("343"),
                a("700"),
                t + 4_000,
            ),
            &book,
            t + 4_000,
        )?;
        assert_eq!(our_qty(&c, &cfg, &m.id, &w1, t + 4_000)?, a("10"));
        assert_eq!(
            NetTrackState::load(&c, &m.id, &w1, Direction::U)?
                .unwrap()
                .baseline_target_qty,
            a("500")
        );
        let d_post = obs(
            &e,
            &mut c,
            &m,
            &mk_fill(
                &m,
                &w1,
                3,
                Direction::U,
                Side::Buy,
                a("100"),
                a("200"),
                t + 6_000,
            ),
            &book,
            t + 6_000,
        )?;
        assert_eq!(d_post.reason, "BUY");
        assert_eq!(our_qty(&c, &cfg, &m.id, &w1, t + 6_000)?, a("20"));
    }

    // C58: Opt-in manual_takeover `full_sync` syncs full `D = T * R` on NEXT qualified BUY (bounded by risk caps).
    {
        let mut c = db::memory()?;
        let mut r = setup_net_risk(&c, &cfg, a("0.05"))?;
        r.allow_manual_takeover = true;
        save_risk(&c, &cfg, &r)?;
        seed_target_balance(&c, &m.id, &w1, a("1000"), ZERO)?;
        db::write(&mut c, |tx| {
            seed_waiting_for_existing_targets(tx, &cfg, None, t)
        })?;
        let _ = db::write(&mut c, |tx| {
            manual_takeover(tx, &cfg, &m.id, &w1, Direction::U, "full_sync", false, t)
        })?;
        assert_eq!(our_qty(&c, &cfg, &m.id, &w1, t)?, ZERO);
        // Next buy +200 (T: 1000 -> 1200) -> full D = 1200 * 5% = 60 shares!
        let d_fs = obs(
            &e,
            &mut c,
            &m,
            &mk_fill(
                &m,
                &w1,
                1,
                Direction::U,
                Side::Buy,
                a("100"),
                a("200"),
                t + 2_000,
            ),
            &book,
            t + 2_000,
        )?;
        assert_eq!(d_fs.reason, "BUY");
        assert_eq!(our_qty(&c, &cfg, &m.id, &w1, t + 2_000)?, a("60"));
    }

    Ok(())
}

// ============================================================================
// GROUP D (D61–D80): ExecLease, Reconcile-Only, Rebate Provenance & Reports
// ============================================================================

/// D61–D66: ExecLease lock/renew/expiry/release, `--reconcile-only` hard guard,
/// and fee-rebate explicit provenance verification.
#[test]
fn group_d_exec_lease_reconcile_only_and_rebate_provenance() -> Result<()> {
    let (cfg, w, w1, _w2) = base_cfg()?;
    let m = zero_fee_market("6000030")?;
    let t = m.start + 20_000;
    let book = book_with(t, &[("0.50", "2000")], &[("0.49", "2000")]);
    let mut c = db::memory()?;

    // D61–D63: ExecLease single-instance mutual exclusion, renew, release & TTL expiry.
    let l_a = db::write(&mut c, |tx| {
        db::acquire_exec_lease(tx, "inst-A", "live", false, t)
    })?;
    assert_eq!(l_a.instance_id, "inst-A");
    assert!(
        db::write(&mut c, |tx| {
            db::acquire_exec_lease(tx, "inst-B", "live", false, t + 5_000)
        })
        .is_err()
    );
    assert!(db::write(&mut c, |tx| db::renew_exec_lease(tx, "inst-B", t + 6_000)).is_err());
    let l_a2 = db::write(&mut c, |tx| db::renew_exec_lease(tx, "inst-A", t + 10_000))?;
    assert_eq!(l_a2.expires_ms, t + 10_000 + EXEC_LEASE_TTL_MS);
    // Non-owner release is a no-op
    db::write(&mut c, |tx| db::release_exec_lease(tx, "inst-B"))?;
    assert!(db::active_exec_lease(&c, t + 15_000)?.is_some());
    // After TTL expiry, inst-B cleanly takes over
    let l_b = db::write(&mut c, |tx| {
        db::acquire_exec_lease(tx, "inst-B", "live", false, l_a2.expires_ms + 1)
    })?;
    assert_eq!(l_b.instance_id, "inst-B");
    db::write(&mut c, |tx| db::release_exec_lease(tx, "inst-B"))?;
    assert!(db::active_exec_lease(&c, l_a2.expires_ms + 2)?.is_none());

    // D64: `--reconcile-only` / `kv["reconcile_only"]` blocks ALL buys & sells while keeping ledger synced.
    setup_net_risk(&c, &cfg, a("0.05"))?;
    db::put(&c, "reconcile_only", &true)?;
    let e_ro = Engine::new(&cfg, &w);
    let d_ro = obs(
        &e_ro,
        &mut c,
        &m,
        &mk_fill(&m, &w1, 1, Direction::U, Side::Buy, a("500"), a("1000"), t),
        &book,
        t,
    )?;
    assert_eq!(diag_code(&d_ro), Some("RECONCILE_ONLY"));
    assert_eq!(our_qty(&c, &cfg, &m.id, &w1, t)?, ZERO);
    // Target ledger STILL tracked the 1000 shares!
    assert_eq!(
        Engine::target_qty(&c, &m.id, &w1, Direction::U)?,
        Some(a("1000"))
    );

    // D65 & D66: Fee-rebate provenance check: unverified same-block surplus REFUSED; verified proof ACCEPTED.
    let mut c_reb = db::memory()?;
    setup_net_risk(&c_reb, &cfg, a("0.05"))?;
    let m_leg = fixture_market("6000031")?;
    let f_reb = mk_fill(
        &m_leg,
        &w1,
        1,
        Direction::U,
        Side::Buy,
        a("500"),
        a("1000"),
        t,
    );
    let q_reb = orders::quote(
        &m_leg,
        &book,
        Direction::U,
        Side::Buy,
        a("8.5714"),
        a("0.51"),
    )?;
    let mut i_reb = Intent::plan(&f_reb, 1, a("8.5714"), a("0.51"), a("0.50"), q_reb);
    i_reb.shares = Some((a("428.57"), a("428.57")));
    db::write(&mut c_reb, |tx| {
        assert!(i_reb.reserve(tx)?);
        db::put(tx, &format!("buy_proof_height:{}", m_leg.id), &100u64)?;
        orders::reconcile(
            tx,
            &cfg,
            &i_reb.hash,
            Status::Filled,
            Receipt {
                cash: a("8.5714"),
                qty: a("428.57"),
                fee_asset: a("8.5714"),
            },
            t + 500,
        )
    })?;
    // Anchor buy_proof_height = 100 as exchange preflight does on confirmed buy block.
    db::write(&mut c_reb, |tx| {
        let mut p = Portfolio::load(tx, &cfg, t + 550)?;
        p.positions.get_mut(&m_leg.id).unwrap().buy_proof_height = 100;
        p.save(tx)
    })?;
    // D65: Without explicit rebate proof (`has_explicit_rebate_proof = false`), same-block surplus (+0.85714) is REFUSED
    // and closes the rebate window permanently!
    let mut p_unv = Portfolio::load(&c_reb, &cfg, t + 600)?;
    let mut p_ver = p_unv.clone();
    let applied_false = db::write(&mut c_reb, |tx| {
        let res = orders::reconcile_fee_rebate_verified(
            tx,
            &mut p_unv,
            &m_leg.id,
            Direction::U,
            a("420.85574"),
            100,
            t + 600,
            false,
        )?;
        p_unv.save(tx)?;
        Ok(res)
    })?;
    assert_eq!(applied_false, ZERO);
    assert_eq!(
        p_unv.find_open_for(&m_leg.id, &w1).unwrap().1.qty,
        a("419.9986")
    );

    // D66: On a fresh unclosed window WITH explicit rebate proof (`has_explicit_rebate_proof = true`),
    // exact 0.85714 rebate IS applied once, and a second call returns ZERO!
    let applied_true = db::write(&mut c_reb, |tx| {
        let res = orders::reconcile_fee_rebate_verified(
            tx,
            &mut p_ver,
            &m_leg.id,
            Direction::U,
            a("420.85574"),
            100,
            t + 700,
            true,
        )?;
        p_ver.save(tx)?;
        Ok(res)
    })?;
    assert_eq!(applied_true, a("0.85714"));
    assert_eq!(
        p_ver.find_open_for(&m_leg.id, &w1).unwrap().1.qty,
        a("420.85574")
    );
    let applied_again = db::write(&mut c_reb, |tx| {
        orders::reconcile_fee_rebate_verified(
            tx,
            &mut p_ver,
            &m_leg.id,
            Direction::U,
            a("420.85574"),
            100,
            t + 800,
            true,
        )
    })?;
    assert_eq!(applied_again, ZERO);

    Ok(())
}

/// D67–D80: Reporting (`status`, `limits`, `positions`, `decisions_page` >200 pagination, `watch`),
/// `check::text`/`risk_page`/`daily`, `review::wallet_behavior_baselines`, `format_tracking_page` /
/// `format_gaps_page`, legacy JSON backward compatibility, `db::prune`, and 18-decimal extremes.
#[test]
fn group_d_reports_pagination_baselines_compat_and_extremes() -> Result<()> {
    let (cfg, w, w1, _w2) = base_cfg()?;
    let m = zero_fee_market("6000032")?;
    let t = m.start + 20_000;
    let mut c = db::memory()?;
    let mut r = setup_net_risk(&c, &cfg, a("0.05"))?;
    r.catchup_enabled = true;
    r.catchup_max_age_ms = 45_000;
    r.catchup_max_order = a("25");
    r.small_fill_accumulate = true;
    r.allow_manual_takeover = true;
    r.net_deviation_alert_bps = 500;
    save_risk(&c, &cfg, &r)?;
    db::put(&c, "reconcile_only", &true)?;
    let _ = db::write(&mut c, |tx| {
        db::acquire_exec_lease(tx, "inst-rep", "paper", true, now())
    })?;

    // Seed a waiting target + per-wallet rule
    seed_target_balance(&c, &m.id, &w1, a("1000"), ZERO)?;
    db::write(&mut c, |tx| {
        seed_waiting_for_existing_targets(tx, &cfg, None, t)
    })?;
    let mut w_rules = BTreeMap::new();
    w_rules.insert(
        w1.clone(),
        WalletRule {
            catchup_enabled: Some(false),
            small_fill_accumulate: Some(true),
            ..Default::default()
        },
    );
    db::put(&c, "wallet_rules", &w_rules)?;

    // D67 & D68: report::status exposes reconcile_only & exec_lease; report::overview exposes all 7 new limits fields!
    let st_json = report::status(&c, &cfg, &w)?;
    assert_eq!(st_json["reconcile_only"], true);
    assert_eq!(st_json["exec_lease"]["instance_id"], "inst-rep");
    let ov_json = report::overview(&c, &cfg, &w)?;
    let lim_json = &ov_json["limits"];
    assert_eq!(lim_json["sizing_mode"], "target_net_position");
    assert_eq!(lim_json["net_continuous_add"], true);
    assert_eq!(lim_json["catchup_enabled"], true);
    assert_eq!(lim_json["catchup_max_age_ms"], 45_000);
    assert_eq!(lim_json["catchup_max_order"], "25");
    assert_eq!(lim_json["small_fill_accumulate"], true);
    assert_eq!(lim_json["allow_manual_takeover"], true);
    assert_eq!(lim_json["net_deviation_alert_bps"], 500);

    // D69: report::positions exposes `net_tracking`
    let pos_json = report::positions(&c, &cfg, &w)?;
    let tracking = pos_json["net_tracking"].as_array().unwrap();
    assert_eq!(tracking.len(), 1);
    assert_eq!(tracking[0]["status_tag"], "WAITING_NEW_ROUND");
    assert_eq!(tracking[0]["can_takeover"], true);

    // D70: report::decisions_page paginates >250 rows cleanly via `before_rowid`
    for i in 0..255i64 {
        let ts = t + i * 100;
        c.execute(
            "INSERT INTO decisions(id,market,wallet,side,outcome,source_ms,observed_ms,decided_ms,history,reason,decision_us,submit_us,fill_us,intent)
             VALUES(?1,?2,?3,'BUY','U',?4,?4,?4,0,'未首次跨线',40,NULL,NULL,NULL)",
            params![format!("dec-{i}"), m.id, w1, ts],
        )?;
    }
    let (p1_val, total1, has_more1, next1) = report::decisions_page(&c, &w, 100, None)?;
    let p1 = p1_val.as_array().unwrap();
    assert_eq!(total1, 255);
    assert_eq!(p1.len(), 100);
    assert!(has_more1);
    let (p2_val, _, has_more2, next2) = report::decisions_page(&c, &w, 100, next1)?;
    let p2 = p2_val.as_array().unwrap();
    assert_eq!(p2.len(), 100);
    assert!(has_more2);
    let (p3_val, _, has_more3, _) = report::decisions_page(&c, &w, 100, next2)?;
    let p3 = p3_val.as_array().unwrap();
    assert_eq!(p3.len(), 55);
    assert!(!has_more3);
    assert_ne!(p1[99]["rowid"], p2[0]["rowid"]);

    // D71: report::watch exposes per-wallet catchup_enabled & small_fill_accumulate
    let watch_json = report::watch(&c, &cfg, &w)?;
    let w1_row = watch_json["accounts"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["address"].as_str() == Some(w1.as_str()))
        .unwrap();
    assert_eq!(w1_row["rule"]["catchupEnabled"], false);
    assert_eq!(w1_row["rule"]["smallFillAccumulate"], true);
    assert_eq!(w1_row["effective_rule"]["catchup_enabled"], false);
    assert_eq!(w1_row["effective_rule"]["small_fill_accumulate"], true);

    // D72, D73, D74, D75: check pages, daily auto summary, wallet baselines, Telegram pages
    let check_txt = check::text(&c, &cfg, &w, t)?;
    assert!(
        check_txt.contains("仅对账只读") && check_txt.contains("净持仓跟单"),
        "{check_txt}"
    );
    let risk_txt = check::risk_page(&c, &cfg, &w, t)?;
    assert!(
        risk_txt.contains("按目标实时净持仓") && risk_txt.contains("净持仓跟单选项"),
        "{risk_txt}"
    );
    let daily_summary = review::daily_auto_summary(&c, &cfg, &w, t)?;
    assert!(daily_summary.contains("每日自动复盘"), "{daily_summary}");
    let baselines = review::wallet_behavior_baselines(&c, &cfg, &w, t)?;
    let _ = baselines.len();
    let track_txt = net_pos::format_tracking_page(&c, &cfg, "", t)?;
    assert!(track_txt.contains("等待新轮"), "{track_txt}");
    let gaps_txt = net_pos::format_gaps_page(&c, &cfg, t)?;
    assert!(gaps_txt.contains("漏单补齐队列"), "{gaps_txt}");

    // D76 & D77: Legacy JSON backward compatibility (missing all new fields).
    let legacy_risk: Risk = serde_json::from_str(
        r#"{"capital":"500","fixed":"50","ratio":"0.1","maxOrder":"50","maxMarket":"150","maxMarkets":1,"loss":"1000","trigger":"500","windowMs":3000,"confirmations":1}"#,
    )?;
    assert_eq!(legacy_risk.sizing_mode, SizingMode::TargetCash);
    assert!(!legacy_risk.catchup_enabled);
    assert!(!legacy_risk.small_fill_accumulate);
    assert!(!legacy_risk.allow_manual_takeover);
    assert!(legacy_risk.net_continuous_add);

    let legacy_rule: WalletRule = serde_json::from_str(r#"{"ratio":"0.1"}"#)?;
    assert_eq!(legacy_rule.catchup_enabled, None);
    assert_eq!(legacy_rule.small_fill_accumulate, None);

    // D79: `db::prune` preserves active `net_track:*` records safely.
    let _ = db::prune(&mut c, t + 1_000)?;
    assert!(NetTrackState::load(&c, &m.id, &w1, Direction::U)?.is_some());

    // D80: Zero-float 18-decimal extreme scale (`999_999_999` shares × `0.000001` ratio, no overflow!).
    let huge = a("999999999.123456789012345678");
    let tiny_r = a("0.000001");
    let res = desired_net_shares(huge, tiny_r)?;
    assert_eq!(res, a("999.999999123456789012"));

    Ok(())
}

// ============================================================================
// GROUP E (E81–E83): Study / Backtest Matrix O–R & 1%/2%/3%/5%/10% Ratio Sweep
// ============================================================================

/// E81–E83: `matrix_timeline_with_risk` preserves 14 A–N rows AND returns 4-row `matrix_o_to_r`
/// (groups O, P, Q, R) + 5-row `net_position_ratio_sweep` (1%, 2%, 3%, 5%, 10%);
/// `sweep_fixture` includes `matrix_o_to_r`.
#[test]
fn group_e_study_matrix_o_to_r_and_net_ratio_sweep() -> Result<()> {
    let (cfg, w, w1, _w2) = base_cfg()?;
    let m = zero_fee_market("6000040")?;
    let t = m.start + 20_000;
    let book = book_with(t - 100, &[("0.50", "5000")], &[("0.49", "5000")]);
    let f1 = mk_fill(&m, &w1, 1, Direction::U, Side::Buy, a("500"), a("1000"), t);
    let f2 = mk_fill(
        &m,
        &w1,
        2,
        Direction::U,
        Side::Buy,
        a("250"),
        a("500"),
        t + 5_000,
    );
    let f3 = mk_fill(
        &m,
        &w1,
        3,
        Direction::U,
        Side::Sell,
        a("367.5"),
        a("750"),
        t + 10_000,
    );
    let tm = TimelineMarket {
        market: m.clone(),
        winner: Direction::U,
        books: vec![(t - 100, book)],
        signals: vec![
            (t, vec![(f1.clone(), encode_fill_log(&m, &f1), t)]),
            (
                t + 5_000,
                vec![(f2.clone(), encode_fill_log(&m, &f2), t + 5_000)],
            ),
            (
                t + 10_000,
                vec![(f3.clone(), encode_fill_log(&m, &f3), t + 10_000)],
            ),
        ],
    };
    let res = study::matrix_timeline_with_risk(&[tm], &cfg, &Risk::of(&cfg), &w)?;
    // Backward compatibility: `matrix` remains exact 14 rows (A–N).
    assert_eq!(res["matrix"].as_array().unwrap().len(), 14);
    // New O–R groups present!
    let o_to_r = res["matrix_o_to_r"].as_array().unwrap();
    assert_eq!(o_to_r.len(), 4);
    assert!(o_to_r[0]["label"].as_str().unwrap().starts_with("O "));
    assert!(o_to_r[1]["label"].as_str().unwrap().starts_with("P "));
    assert!(o_to_r[2]["label"].as_str().unwrap().starts_with("Q "));
    assert!(o_to_r[3]["label"].as_str().unwrap().starts_with("R "));
    // New 1%/2%/3%/5%/10% net-position ratio sweep present!
    let ratio_sweep = res["net_position_ratio_sweep"].as_array().unwrap();
    assert_eq!(ratio_sweep.len(), 5);
    assert!(ratio_sweep[3]["label"].as_str().unwrap().contains("5%"));

    // E83: `sweep_fixture` includes `matrix_o_to_r` and `net_position_ratio` inside `groups`.
    let sim = read_json::<Simulation>("simulation.json")?;
    let fix = study::sweep_fixture(Path::new("fixtures"), &sim, &cfg, &w, Direction::U)?;
    assert_eq!(fix["groups"]["matrix_o_to_r"].as_array().unwrap().len(), 4);
    assert_eq!(
        fix["groups"]["net_position_ratio"]
            .as_array()
            .unwrap()
            .len(),
        5
    );

    Ok(())
}

// ============================================================================
// REAL HISTORICAL CASES (R1–R4)
// ============================================================================

/// R1 (Market 5364604): 85.714285 U @ 0.03 vs 0.02 fill + fee-rebate provenance isolation.
#[test]
fn real_case_r1_market_5364604_net_ratio_and_rebate_proof() -> Result<()> {
    let (cfg, w, w1, _w2) = base_cfg()?;
    let m = fixture_market("5364604")?;
    let t = m.start + 30_000;
    let mut c = db::memory()?;
    setup_net_risk(&c, &cfg, a("0.10"))?;
    let e = Engine::new(&cfg, &w);
    // Target buys 2857.142857142857142856 shares @ 0.03 (85.714285714285714285 U); book ask is 0.02!
    let book = book_with(t, &[("0.02", "2000")], &[("0.01", "2000")]);
    let fill = mk_fill(
        &m,
        &w1,
        1,
        Direction::U,
        Side::Buy,
        a("85.714285714285714285"),
        a("2857.142857142857142856"),
        t,
    );
    let d = obs(&e, &mut c, &m, &fill, &book, t)?;
    assert_eq!(d.reason, "BUY");
    let intent = load_intent(&c, d.intent.as_deref().unwrap())?;
    // Under TargetNetPosition 10%, desired net shares = 285.714285714285714285 (NOT 428.57!),
    // preventing price-drop over-buying when book ask drops from 0.03 to 0.02!
    let des = intent.net_desired_qty.unwrap();
    assert_eq!(des, a("285.714285714285714285"));
    assert!(
        intent.expected.cash < a("6.5"),
        "net-share sizing spends ~5.8 U at 0.02 instead of 8.57 U!"
    );
    // Verify fee-rebate provenance isolation on the actual paper-filled position:
    let base_qty = our_qty(&c, &cfg, &m.id, &w1, t)?;
    let rebate_bonus = a("0.5");
    db::write(&mut c, |tx| {
        let mut p = Portfolio::load(tx, &cfg, t + 450)?;
        let pos = p.positions.get_mut(&m.id).unwrap();
        pos.buy_proof_height = 200;
        pos.buy_fee_shares = a("5.83");
        p.save(tx)
    })?;
    let mut p_unv = Portfolio::load(&c, &cfg, t + 500)?;
    let mut p_ver = p_unv.clone();
    let actual_with_rebate = base_qty.plus(rebate_bonus)?;
    assert_eq!(
        db::write(&mut c, |tx| {
            orders::reconcile_fee_rebate_verified(
                tx,
                &mut p_unv,
                &m.id,
                Direction::U,
                actual_with_rebate,
                200,
                t + 500,
                false,
            )
        })?,
        ZERO
    );
    assert_eq!(
        db::write(&mut c, |tx| {
            orders::reconcile_fee_rebate_verified(
                tx,
                &mut p_ver,
                &m.id,
                Direction::U,
                actual_with_rebate,
                200,
                t + 600,
                true,
            )
        })?,
        rebate_bonus
    );
    Ok(())
}

/// R2 (Market 5366161): Partial book depth (45% fillability) — strict rejects & logs GapLot,
/// dynamic_shrink=true (40% floor) executes cleanly and records remaining uncopied shares.
#[test]
fn real_case_r2_market_5366161_partial_depth_and_gap() -> Result<()> {
    let (cfg, w, w1, _w2) = base_cfg()?;
    let m = zero_fee_market("5366161")?;
    let t = m.start + 30_000;
    // Target buys 2222.22 shares @ 0.45 (~1000 U) -> 5% = 111.11 shares (~50 U); book has only 50 shares (~22.5 U = 45%)!
    // Down ask at 0.45 corresponds to Up bid at 0.55!
    let book_45pct = book_with(t, &[("0.56", "500")], &[("0.55", "50")]);
    let e = Engine::new(&cfg, &w);

    // Strict mode (dynamic_shrink = false): rejects & records GapLot(111.11).
    let mut c1 = db::memory()?;
    setup_net_risk(&c1, &cfg, a("0.05"))?;
    let d1 = obs(
        &e,
        &mut c1,
        &m,
        &mk_fill(
            &m,
            &w1,
            1,
            Direction::D,
            Side::Buy,
            a("1000"),
            a("2222.222222222222222222"),
            t,
        ),
        &book_45pct,
        t,
    )?;
    assert_ne!(d1.reason, "BUY");
    let st1 = NetTrackState::load(&c1, &m.id, &w1, Direction::D)?.unwrap();
    assert_eq!(st1.pending_gaps.len(), 1);

    // With dynamic_shrink = true & min_fill_ratio = 40%: buys 50 shares (22.5 U) AND records 61.11 shortfall GapLot!
    let mut c2 = db::memory()?;
    let mut r2 = setup_net_risk(&c2, &cfg, a("0.05"))?;
    r2.dynamic_shrink = true;
    r2.min_fill_ratio = a("0.40");
    save_risk(&c2, &cfg, &r2)?;
    let d2 = obs(
        &e,
        &mut c2,
        &m,
        &mk_fill(
            &m,
            &w1,
            1,
            Direction::D,
            Side::Buy,
            a("1000"),
            a("2222.222222222222222222"),
            t,
        ),
        &book_45pct,
        t,
    )?;
    assert_eq!(d2.reason, "BUY");
    assert_eq!(our_qty(&c2, &cfg, &m.id, &w1, t)?, a("50"));
    let st2 = NetTrackState::load(&c2, &m.id, &w1, Direction::D)?.unwrap();
    assert_eq!(st2.pending_gaps.len(), 1);
    assert!(st2.pending_gaps[0].remaining_shares > a("61"));

    Ok(())
}

/// R3 (10000 U daily cap risk warning & enforcement with 340.34 U balance & 50 U cap).
#[test]
fn real_case_r3_10000u_daily_cap_warning_and_enforcement() -> Result<()> {
    let (mut cfg, w, w1, _w2) = base_cfg()?;
    cfg.cash = a("340.34");
    let mut c = db::memory()?;
    enable_live_db(&c, a("340.34"))?;
    let mut r = setup_net_risk(&c, &cfg, a("0.05"))?;
    r.capital = a("340.34");
    r.max_order = a("50");
    r.max_market = a("150");
    r.loss = a("10000");
    save_risk(&c, &cfg, &r)?;
    db::put(&c, "capital", &a("340.34"))?;

    // Health check surfaces dangerous daily loss cap vs execution wallet balance!
    let chk = check::text(&c, &cfg, &w, 1_797_780_000_000)?;
    assert!(
        chk.contains("今日亏损上限") && chk.contains("超过执行钱包余额"),
        "{chk}"
    );

    // Enforcement in paper mode: even with 10000 U daily cap, single order is still strictly capped at 50 U!
    db::put(&c, "live", &false)?;
    let m = zero_fee_market("6000050")?;
    let t = m.start + 20_000;
    let book = book_with(t, &[("0.50", "5000")], &[("0.49", "5000")]);
    let e = Engine::new(&cfg, &w);
    // Target buys 4000 shares @ 0.50 -> 5% = 200 shares (100 U), strictly capped to max_order 50 U (100 shares)!
    let d = obs(
        &e,
        &mut c,
        &m,
        &mk_fill(&m, &w1, 1, Direction::U, Side::Buy, a("2000"), a("4000"), t),
        &book,
        t,
    )?;
    assert_eq!(d.reason, "BUY");
    assert_eq!(our_qty(&c, &cfg, &m.id, &w1, t)?, a("100"));

    Ok(())
}

/// R4 (Canonical 2000 -> 1000 missed-fill + 50% proportional sell + next buy catchup comparison):
/// 1. T=1000 -> H=50
/// 2. T=1500 -> H=75
/// 3. T=2000 missed -> H=75, GapLot(25)
/// 4. Target sells 50% (T: 2000 -> 1000) -> we sell exact 37.5 leaving H=37.5, GapLot shrinks 25 -> 12.5
/// 5. Target buys +500 (T: 1000 -> 1500):
///    - catchup OFF: buys 25 -> H=62.5
///    - catchup ON:  buys 25 + 12.5 = 37.5 -> H=75 (exact 1500 * 5%!)
#[test]
fn real_case_r4_2000_to_1000_miss_half_sell_and_catchup_exact() -> Result<()> {
    let (cfg, w, w1, _w2) = base_cfg()?;
    let m = zero_fee_market("6000051")?;
    let t = m.start + 20_000;
    let good = book_with(t, &[("0.50", "5000")], &[("0.49", "5000")]);
    let high = book_with(t + 4_000, &[("0.60", "5000")], &[("0.49", "5000")]);
    let e = Engine::new(&cfg, &w);

    for catchup in [false, true] {
        let mut c = db::memory()?;
        let mut r = setup_net_risk(&c, &cfg, a("0.05"))?;
        r.catchup_enabled = catchup;
        r.catchup_max_age_ms = 60_000;
        save_risk(&c, &cfg, &r)?;

        // 1. T: 0 -> 1000 -> H = 50
        assert_eq!(
            obs(
                &e,
                &mut c,
                &m,
                &mk_fill(&m, &w1, 1, Direction::U, Side::Buy, a("500"), a("1000"), t),
                &good,
                t
            )?
            .reason,
            "BUY"
        );
        assert_eq!(our_qty(&c, &cfg, &m.id, &w1, t)?, a("50"));

        // 2. T: 1000 -> 1500 -> H = 75
        assert_eq!(
            obs(
                &e,
                &mut c,
                &m,
                &mk_fill(
                    &m,
                    &w1,
                    2,
                    Direction::U,
                    Side::Buy,
                    a("250"),
                    a("500"),
                    t + 2_000
                ),
                &good,
                t + 2_000
            )?
            .reason,
            "BUY"
        );
        assert_eq!(our_qty(&c, &cfg, &m.id, &w1, t + 2_000)?, a("75"));

        // 3. T: 1500 -> 2000 missed (ask 0.60 > 0.51) -> H = 75, GapLot = 25
        let d_miss = obs(
            &e,
            &mut c,
            &m,
            &mk_fill(
                &m,
                &w1,
                3,
                Direction::U,
                Side::Buy,
                a("250"),
                a("500"),
                t + 4_000,
            ),
            &high,
            t + 4_000,
        )?;
        assert_ne!(d_miss.reason, "BUY");
        assert_eq!(our_qty(&c, &cfg, &m.id, &w1, t + 4_000)?, a("75"));
        assert_eq!(
            NetTrackState::load(&c, &m.id, &w1, Direction::U)?
                .unwrap()
                .total_gap_shares()?,
            a("25")
        );

        // 4. Target sells 50% (T: 2000 -> 1000) -> sells 37.5 leaving H = 37.5; GapLot shrinks 25 -> 12.5!
        let d_sell = obs(
            &e,
            &mut c,
            &m,
            &mk_fill(
                &m,
                &w1,
                4,
                Direction::U,
                Side::Sell,
                a("490"),
                a("1000"),
                t + 6_000,
            ),
            &good,
            t + 6_000,
        )?;
        assert_eq!(d_sell.reason, "SELL");
        assert_eq!(our_qty(&c, &cfg, &m.id, &w1, t + 6_000)?, a("37.5"));
        assert_eq!(
            NetTrackState::load(&c, &m.id, &w1, Direction::U)?
                .unwrap()
                .total_gap_shares()?,
            a("12.5")
        );

        // 5. Target buys +500 (T: 1000 -> 1500 @ 0.50):
        let d_next = obs(
            &e,
            &mut c,
            &m,
            &mk_fill(
                &m,
                &w1,
                5,
                Direction::U,
                Side::Buy,
                a("250"),
                a("500"),
                t + 8_000,
            ),
            &good,
            t + 8_000,
        )?;
        assert_eq!(d_next.reason, "BUY");
        if catchup {
            assert_eq!(our_qty(&c, &cfg, &m.id, &w1, t + 8_000)?, a("75"));
            assert!(
                NetTrackState::load(&c, &m.id, &w1, Direction::U)?
                    .unwrap()
                    .pending_gaps
                    .is_empty()
            );
        } else {
            assert_eq!(our_qty(&c, &cfg, &m.id, &w1, t + 8_000)?, a("62.5"));
            assert_eq!(
                NetTrackState::load(&c, &m.id, &w1, Direction::U)?
                    .unwrap()
                    .total_gap_shares()?,
                a("12.5")
            );
        }
    }

    Ok(())
}

/// Second-pass independent audit regression tests:
/// - P0-1: `full_sync` manual takeover is strictly ONE-SHOT (never keeps catching up across
///   subsequent buys when `catchup_enabled = false`, whether 1st buy fills or misses).
/// - P0-2: `risk::next_start` cleanly resets `TargetNetPosition -> TargetCash` when config file
///   switches back to fixed (`ratio = 0`) and clamps `catchup_max_order <= max_order`.
/// - P0-3: `db::renew_exec_lease` returns typed fatal `db::ExecLeaseLost` on lost/hijacked lease.
/// - P0-4: Re-following a wallet or enabling per-wallet `TargetNetPosition` re-isolates into
///   `waiting_new_round` even when a prior `NetTrackState` exists; AND a clean round starting
///   from `T = 0` whose 1st fill is passive (`taker = false`) does NOT falsely lock the 2nd fill.
/// - P0-5: `--reconcile-only` hard guard blocks `drain_pending_exits` and `on_book_update`.
/// - P1-1: Multi-level book `[1 @ 0.10, 500 @ 0.50]` strictly enforces `catchup_max_order` cap.
/// - P1-2: Predict v2 `gross_shares_for_net_buy` obeys `cash_needed + est_fee_usdt <= max_cash_cap`
///   to the exact 1 wei (`10 U @ 0.33, 200 bps, exp 1`).
/// - P1-3: Zero-fill BUY with active `small_accum` does not double-count `small_accum` into `pending_gaps`.
/// - P1-4: Missing-ledger SELL (`before == ZERO`) does not prematurely reset `NetTrackState`;
///   `Engine::verify_target([0, 0])` clears `taken_over` & `baseline_target_qty` and bumps `round_id`.
#[test]
fn second_pass_audit_security_and_edge_case_regressions() -> Result<()> {
    let (cfg, w, w1, _w2) = base_cfg()?;
    let m = zero_fee_market("6000099")?;
    let t = m.start + 20_000;
    let book = book_with(t, &[("0.50", "5000")], &[("0.49", "5000")]);
    let e = Engine::new(&cfg, &w);

    // P0-1a: `full_sync` is ONE-SHOT when 1st BUY fills partially under `max_order` (`catchup_enabled = false`).
    {
        let mut c = db::memory()?;
        let mut r = setup_net_risk(&c, &cfg, a("0.05"))?;
        r.allow_manual_takeover = true;
        r.catchup_enabled = false;
        r.max_order = a("15"); // caps 1st buy at 30 shares @ 0.50
        save_risk(&c, &cfg, &r)?;
        seed_target_balance(&c, &m.id, &w1, a("1000"), ZERO)?;
        db::write(&mut c, |tx| {
            seed_waiting_for_existing_targets(tx, &cfg, None, t)
        })?;
        db::write(&mut c, |tx| {
            manual_takeover(tx, &cfg, &m.id, &w1, Direction::U, "full_sync", false, t)
        })?;
        // 1st BUY +200 (T: 1000 -> 1200): full D=60 (30 U), capped by max_order=15 U -> buys 30 shares!
        let d1 = obs(
            &e,
            &mut c,
            &m,
            &mk_fill(
                &m,
                &w1,
                1,
                Direction::U,
                Side::Buy,
                a("100"),
                a("200"),
                t + 1_000,
            ),
            &book,
            t + 1_000,
        )?;
        assert_eq!(d1.reason, "BUY");
        assert_eq!(our_qty(&c, &cfg, &m.id, &w1, t + 1_000)?, a("30"));
        let st1 = NetTrackState::load(&c, &m.id, &w1, Direction::U)?.unwrap();
        assert_eq!(st1.takeover_mode.as_deref(), Some("full_sync_done"));
        // 2nd BUY +100 (T: 1200 -> 1300): since full_sync already fired and catchup_enabled=false,
        // MUST buy ONLY 100 * 5% = 5 shares (NOT catch up the remaining 30 shares from the old pre-existing position!).
        let d2 = obs(
            &e,
            &mut c,
            &m,
            &mk_fill(
                &m,
                &w1,
                2,
                Direction::U,
                Side::Buy,
                a("50"),
                a("100"),
                t + 3_000,
            ),
            &book,
            t + 3_000,
        )?;
        assert_eq!(d2.reason, "BUY");
        assert_eq!(our_qty(&c, &cfg, &m.id, &w1, t + 3_000)?, a("35"));
    }

    // P0-1b: `full_sync` is ALSO ONE-SHOT when 1st BUY misses (e.g. ask too high).
    {
        let mut c = db::memory()?;
        let mut r = setup_net_risk(&c, &cfg, a("0.05"))?;
        r.allow_manual_takeover = true;
        r.catchup_enabled = false;
        save_risk(&c, &cfg, &r)?;
        seed_target_balance(&c, &m.id, &w1, a("1000"), ZERO)?;
        db::write(&mut c, |tx| {
            seed_waiting_for_existing_targets(tx, &cfg, None, t)
        })?;
        db::write(&mut c, |tx| {
            manual_takeover(tx, &cfg, &m.id, &w1, Direction::U, "full_sync", false, t)
        })?;
        let hi_book = book_with(t + 1_000, &[("0.60", "5000")], &[("0.49", "5000")]);
        let d_miss = obs(
            &e,
            &mut c,
            &m,
            &mk_fill(
                &m,
                &w1,
                1,
                Direction::U,
                Side::Buy,
                a("100"),
                a("200"),
                t + 1_000,
            ),
            &hi_book,
            t + 1_000,
        )?;
        assert_ne!(d_miss.reason, "BUY");
        let st_miss = NetTrackState::load(&c, &m.id, &w1, Direction::U)?.unwrap();
        assert_eq!(st_miss.takeover_mode.as_deref(), Some("full_sync_done"));
        // 2nd BUY +100 @ 0.50 with catchup_enabled=false buys ONLY 5 shares, NOT 65!
        let d2 = obs(
            &e,
            &mut c,
            &m,
            &mk_fill(
                &m,
                &w1,
                2,
                Direction::U,
                Side::Buy,
                a("50"),
                a("100"),
                t + 3_000,
            ),
            &book,
            t + 3_000,
        )?;
        assert_eq!(d2.reason, "BUY");
        assert_eq!(our_qty(&c, &cfg, &m.id, &w1, t + 3_000)?, a("5"));
    }

    // P0-2: `risk::next_start` cleanly resets TargetNetPosition -> TargetCash & clamps catchup_max_order.
    {
        let c = db::memory()?;
        let mut r = setup_net_risk(&c, &cfg, a("0.05"))?;
        r.catchup_enabled = true;
        r.catchup_max_order = a("40");
        r.max_order = a("50");
        save_risk(&c, &cfg, &r)?;
        let mut cfg_back = cfg.clone();
        cfg_back.ratio = ZERO;
        cfg_back.fixed = a("10");
        cfg_back.max_order = a("15");
        let merged = predict_cluster::risk::next_start(&c, &cfg_back)?;
        assert_eq!(merged.ratio, ZERO);
        assert_eq!(merged.sizing_mode, SizingMode::TargetCash);
        assert_eq!(merged.catchup_max_order, a("15"));
        assert!(merged.problems().is_empty(), "{:?}", merged.problems());
    }

    // P0-3: `db::renew_exec_lease` returns typed fatal `db::ExecLeaseLost`.
    {
        let c = db::memory()?;
        let _ = db::acquire_exec_lease(&c, "inst-a", "paper", false, t)?;
        // Steal after TTL expires so inst-a loses its lease.
        let t2 = t + EXEC_LEASE_TTL_MS + 1_000;
        let _ = db::acquire_exec_lease(&c, "inst-b", "paper", false, t2)?;
        let err = db::renew_exec_lease(&c, "inst-a", t2 + 100).unwrap_err();
        assert!(
            err.downcast_ref::<db::ExecLeaseLost>().is_some(),
            "expected typed ExecLeaseLost, got: {err:#}"
        );
    }

    // P0-4a & P0-4b: Re-follow & per-wallet TargetNetPosition re-isolate existing T>0 even with prior NetTrackState.
    {
        let mut c = db::memory()?;
        setup_net_risk(&c, &cfg, a("0.05"))?;
        follow::adopt(&c, &cfg, &w, &follow::configured(&cfg, &w, false), t)?;
        // Seed a completed-round NetTrackState (`waiting_new_round = false`) AND live T = 1000, H = 0.
        let mut old_st = NetTrackState::new(&m.id, &w1, Direction::U, t);
        old_st.round_id = 2;
        old_st.waiting_new_round = false;
        old_st.save(&c)?;
        seed_target_balance(&c, &m.id, &w1, a("1000"), ZERO)?;
        // Unfollow then re-follow via `follow::change_checked`!
        let rev0 = follow::revision(&c, &cfg, &w)?;
        db::write(&mut c, |tx| {
            follow::change_checked(
                tx,
                &cfg,
                &w,
                &[follow::Item {
                    address: w1.clone(),
                    follow: false,
                    name: String::new(),
                }],
                follow::By::Web,
                t + 1_000,
                &rev0,
            )
        })?;
        let rev1 = follow::revision(&c, &cfg, &w)?;
        db::write(&mut c, |tx| {
            follow::change_checked(
                tx,
                &cfg,
                &w,
                &[follow::Item {
                    address: w1.clone(),
                    follow: true,
                    name: String::new(),
                }],
                follow::By::Web,
                t + 2_000,
                &rev1,
            )
        })?;
        let st_re = NetTrackState::load(&c, &m.id, &w1, Direction::U)?.unwrap();
        assert!(
            st_re.waiting_new_round,
            "re-followed wallet with T>0 & H=0 must be isolated into waiting_new_round"
        );

        // P0-4b: Per-wallet TargetNetPosition rule also re-isolates existing T>0 with prior NetTrackState.
        let mut c_rule = db::memory()?;
        predict_cluster::risk::adopt(&c_rule, &cfg, t)?;
        let mut prev_st = NetTrackState::new(&m.id, &w1, Direction::U, t);
        prev_st.waiting_new_round = false;
        prev_st.save(&c_rule)?;
        seed_target_balance(&c_rule, &m.id, &w1, a("1000"), ZERO)?;
        db::write(&mut c_rule, |tx| {
            predict_cluster::risk::set_wallet_rule(
                tx,
                &w1,
                Some(WalletRule {
                    ratio: Some(a("0.05")),
                    sizing_mode: Some(SizingMode::TargetNetPosition),
                    ..Default::default()
                }),
                t + 1_000,
            )
        })?;
        let st_wr = NetTrackState::load(&c_rule, &m.id, &w1, Direction::U)?.unwrap();
        assert!(
            st_wr.waiting_new_round,
            "per-wallet TargetNetPosition transition must isolate pre-existing T>0"
        );
    }

    // P0-4c: Clean round starting from T=0 whose 1st fill is passive (skipped) does NOT falsely lock 2nd active fill!
    {
        let mut c = db::memory()?;
        setup_net_risk(&c, &cfg, a("0.05"))?;
        let mut passive1 = mk_fill(&m, &w1, 1, Direction::U, Side::Buy, a("250"), a("500"), t);
        passive1.taker = false;
        let d1 = obs(&e, &mut c, &m, &passive1, &book, t)?;
        assert_eq!(d1.reason, "被动买入");
        // 2nd active BUY +500 (T: 500 -> 1000) MUST NOT hit WAITING_NEW_ROUND!
        let d2 = obs(
            &e,
            &mut c,
            &m,
            &mk_fill(
                &m,
                &w1,
                2,
                Direction::U,
                Side::Buy,
                a("250"),
                a("500"),
                t + 2_000,
            ),
            &book,
            t + 2_000,
        )?;
        assert_eq!(
            d2.reason, "BUY",
            "2nd active buy must not be falsely locked: {d2:?}"
        );
        assert_eq!(our_qty(&c, &cfg, &m.id, &w1, t + 2_000)?, a("25"));
    }

    // P0-5: `--reconcile-only` hard guard blocks `drain_pending_exits` and `on_book_update`.
    {
        let mut c = db::memory()?;
        let mut r = setup_net_risk(&c, &cfg, a("0.05"))?;
        r.limit_wait_ms = 2_000;
        save_risk(&c, &cfg, &r)?;
        // Queue a limit-wait buy when ask is too high.
        let hi_book = book_with(t, &[("0.60", "5000")], &[("0.49", "5000")]);
        let d_wait = obs(
            &e,
            &mut c,
            &m,
            &mk_fill(&m, &w1, 1, Direction::U, Side::Buy, a("500"), a("1000"), t),
            &hi_book,
            t,
        )?;
        assert_ne!(d_wait.reason, "BUY");
        // Enable reconcile_only: book improves to 0.50 -> on_book_update MUST NOT place an order!
        db::put(&c, "reconcile_only", &true)?;
        let waited_decs = db::write(&mut c, |tx| e.on_book_update(tx, &m, &book, t + 500))?;
        assert!(waited_decs.is_empty());
        assert_eq!(our_qty(&c, &cfg, &m.id, &w1, t + 500)?, ZERO);
        // Also verify drain_pending_exits skips while reconcile_only=true.
        let pe_decs = db::write(&mut c, |tx| {
            e.drain_pending_exits(tx, &m, Some(&book), t + 600)
        })?;
        assert!(pe_decs.is_empty());
    }

    // P1-1: Multi-level book `[1 @ 0.10, 500 @ 0.50]` strictly enforces `catchup_max_order = 10 U`.
    {
        let mut c = db::memory()?;
        let mut r = setup_net_risk(&c, &cfg, a("0.05"))?;
        r.catchup_enabled = true;
        r.catchup_max_age_ms = 60_000;
        r.catchup_max_order = a("10");
        r.max_order = a("50");
        save_risk(&c, &cfg, &r)?;
        // Miss 1: 800 @ 0.50 (limit 0.51) -> 40-share GapLot (worth 20 U @ 0.50).
        let hi_book = book_with(t, &[("0.60", "5000")], &[("0.49", "5000")]);
        let _ = obs(
            &e,
            &mut c,
            &m,
            &mk_fill(&m, &w1, 1, Direction::U, Side::Buy, a("400"), a("800"), t),
            &hi_book,
            t,
        )?;
        // Signal 2: +200 @ 0.50 -> base = 10 shares (0.10*1 + 0.50*9 = 4.60 U).
        // With catchup_max_order = 10 U, total order spend MUST be <= 4.60 + 10 = 14.60 U (<= 30 shares)!
        let stepped = book_with(
            t + 2_000,
            &[("0.10", "1"), ("0.50", "500")],
            &[("0.49", "500")],
        );
        let d2 = obs(
            &e,
            &mut c,
            &m,
            &mk_fill(
                &m,
                &w1,
                2,
                Direction::U,
                Side::Buy,
                a("100"),
                a("200"),
                t + 2_000,
            ),
            &stepped,
            t + 2_000,
        )?;
        assert_eq!(d2.reason, "BUY");
        let p = Portfolio::load(&c, &cfg, t + 2_000)?;
        let pos = p.find_open_for(&m.id, &w1).unwrap().1;
        assert!(
            pos.spent <= a("14.60"),
            "multi-level catchup exceeded catchup_max_order (spent={})",
            pos.spent
        );
        assert!(
            pos.qty <= a("30"),
            "multi-level catchup bought too many shares ({})",
            pos.qty
        );
    }

    // P1-2: Predict v2 1-wei ceiling trim (`10 U @ 0.33, 200 bps, exp 1`).
    {
        let mv2 = predict_v2_market("6000098", 200, 1)?;
        let book_33 = book_with(t, &[("0.33", "500")], &[("0.32", "500")]);
        let max_cap = a("10");
        let plan =
            gross_shares_for_net_buy(&mv2, &book_33, Direction::U, a("100"), max_cap, a("0.34"))?;
        let total = plan.cash_needed.plus(plan.est_fee_usdt)?;
        assert!(
            total <= max_cap,
            "Predict v2 cash({}) + fee({}) = {total} exceeded cap {max_cap}!",
            plan.cash_needed,
            plan.est_fee_usdt
        );
        assert!(plan.gross_cap > ZERO);
    }

    // P1-3: Zero-fill BUY with active `small_accum` does not double-count `small_accum` into `pending_gaps`.
    {
        let mut c = db::memory()?;
        let mut r = setup_net_risk(&c, &cfg, a("0.05"))?;
        r.small_fill_accumulate = true;
        save_risk(&c, &cfg, &r)?;
        let mut st = NetTrackState::new(&m.id, &w1, Direction::U, t);
        st.small_accum.pending_shares = a("2");
        st.small_accum.fill_count = 1;
        st.save(&c)?;
        // Simulate a zero-fill BUY intent that requested 5 net shares (2 from small_accum + 3 new).
        let f_zf = mk_fill(&m, &w1, 1, Direction::U, Side::Buy, a("50"), a("100"), t);
        let q_zf = orders::quote(&m, &book, Direction::U, Side::Buy, a("2.5"), a("0.51"))?;
        let mut intent = Intent::plan(&f_zf, 1, a("2.5"), a("0.51"), a("0.50"), q_zf);
        intent.sizing = Some("target_net_position".into());
        intent.net_desired_qty = Some(a("5"));
        intent.net_planned_delta = Some(a("5"));
        intent.net_clears_small_accum = true;
        intent.shares = Some((a("5"), a("5")));
        db::write(&mut c, |tx| {
            assert!(intent.reserve(tx)?);
            orders::reconcile(
                tx,
                &cfg,
                &intent.hash,
                Status::Cancelled,
                Receipt::default(),
                t + 1_000,
            )
        })?;
        let st_after = NetTrackState::load(&c, &m.id, &w1, Direction::U)?.unwrap();
        assert_eq!(st_after.total_gap_shares()?, a("3"));
        assert_eq!(st_after.small_accum.pending_shares, a("2"));
        let combined = st_after
            .total_gap_shares()?
            .plus(st_after.small_accum.pending_shares)?;
        assert_eq!(
            combined,
            a("5"),
            "gap({}) + small_accum({}) must equal 5, never double-counted!",
            st_after.total_gap_shares()?,
            st_after.small_accum.pending_shares
        );
    }

    // P1-4: Missing-ledger SELL does not reset NetTrackState; `verify_target([0,0])` resets taken_over & baseline.
    {
        let mut c = db::memory()?;
        setup_net_risk(&c, &cfg, a("0.05"))?;
        let mut st = NetTrackState::new(&m.id, &w1, Direction::U, t);
        st.taken_over = true;
        st.takeover_mode = Some("future_only".into());
        st.baseline_target_qty = a("1000");
        st.last_target_qty = a("1000");
        st.push_gap(GapLot {
            source_fill_id: "g-p14".into(),
            created_ms: t,
            max_price: a("0.51"),
            remaining_shares: a("20"),
            round_id: 1,
            reason: "test".into(),
            target_qty_at_miss: a("1000"),
            signal: None,
            orders: Vec::new(),
        });
        st.save(&c)?;
        // No `target:` row in DB (missing ledger): a SELL fill must NOT wipe pending_gaps or bump round_id!
        let _ = obs(
            &e,
            &mut c,
            &m,
            &mk_fill(
                &m,
                &w1,
                1,
                Direction::U,
                Side::Sell,
                a("50"),
                a("100"),
                t + 1_000,
            ),
            &book,
            t + 1_000,
        )?;
        let st_keep = NetTrackState::load(&c, &m.id, &w1, Direction::U)?.unwrap();
        assert_eq!(st_keep.round_id, 1);
        assert_eq!(st_keep.total_gap_shares()?, a("20"));
        assert!(st_keep.taken_over);

        // Now confirmed on-chain balance [0, 0] via `Engine::verify_target` at height 2000 (> fill block 1001)
        // MUST clear taken_over & baseline!
        db::write(&mut c, |tx| {
            Engine::verify_target(tx, &m.id, &w1, 2_000, [ZERO, ZERO], t + 5_000)
        })?;
        let st_reset = NetTrackState::load(&c, &m.id, &w1, Direction::U)?.unwrap();
        assert!(!st_reset.taken_over);
        assert_eq!(st_reset.baseline_target_qty, ZERO);
        assert_eq!(st_reset.round_id, 2);
        assert!(st_reset.pending_gaps.is_empty());
    }

    Ok(())
}

// ============================================================================
// GROUP G (Scenarios 96–108): Per-wallet custom ratios, priority, hard caps,
// zero-auto-order position safety, multi-wallet isolation & unfollow retention
// ============================================================================

/// Scenarios 96–108:
/// - 96: Global 5% + Wallet A 10% + Wallet B 3% + Wallet C default (5%) in Independent mode.
/// - 97: Global ratio change (5% -> 8%) does NOT overwrite Wallet A (10%) or B (3%), updates C (8%).
/// - 98: Independent ratio both higher (10% > 5%) and lower (1% < 5%) than global work accurately.
/// - 99: `ratio = 0` strictly refused in WalletRule & wallet-ratio APIs (never silently fixed).
/// - 100: Restart persistence (`risk::adopt` + fresh `Engine`) preserves all per-wallet ratios.
/// - 101: Resetting one wallet to global clears ONLY `ratio`, preserving all other overrides.
/// - 102: Global hard safety caps (`max_order`, `max_balance_pct`, `max_price`, `chase`,
///   `max_chase_pct`, `daily_loss`, `pause`/`emergency`) + per-wallet `max_open_cost`
///   cannot be bypassed by any independent ratio, and record exact `limit_reason`.
/// - 103 & 104: Modifying ratio while holding open positions (`next_trade` AND `reevaluate_now`)
///   places ZERO automatic orders; `reevaluate_now` updates tracking snapshot/deviation only.
/// - 105, 106, 107: Independent continuous add-ons, independent proportional sells, and opposite
///   directions in the same market without cross-wallet interference.
/// - 108: Unfollow + re-follow preserves `WalletRule` and surfaces `existing_rule` warning.
#[test]
fn group_g_per_wallet_custom_ratios_and_hard_caps_scenarios_96_108() -> Result<()> {
    let (cfg, w, w1, w2) = base_cfg()?;
    let w3 = w.accounts[2].address.clone();
    let e = Engine::new(&cfg, &w);
    let m1 = zero_fee_market("mkt-g-96")?;
    let m2 = zero_fee_market("mkt-g-97")?;
    let t = m1.start + 15_000;
    let book = book_with(
        t,
        &[("0.50", "50000"), ("0.51", "50000")],
        &[("0.49", "50000"), ("0.50", "50000")],
    );

    // ------------------------------------------------------------------------
    // Scenarios 96, 97, 98, 99, 100, 101
    // ------------------------------------------------------------------------
    {
        let mut c = db::memory()?;
        let mut r = setup_net_risk(&c, &cfg, a("0.05"))?;
        r.copy_mode = CopyMode::Independent;
        r.capital = a("5000");
        r.max_order = a("1000");
        r.max_market = a("2000");
        r.max_markets = 5;
        r.loss = a("5000");
        save_risk(&c, &cfg, &r)?;
        db::put(&c, "capital", &a("5000"))?;

        // Set Wallet A = 10% (higher than global 5%), Wallet B = 3% (lower than global 5%),
        // Wallet C = no independent rule (inherits global 5%).
        risk::set_wallet_rule(
            &c,
            &w1,
            Some(WalletRule {
                ratio: Some(a("0.10")),
                max_order: Some(a("400")),
                max_price: Some(a("0.85")),
                max_open_cost: Some(a("500")),
                daily_loss: Some(a("300")),
                follow_sell: Some(true),
                catchup_enabled: Some(true),
                ..Default::default()
            }),
            t,
        )?;
        risk::set_wallet_rule(
            &c,
            &w2,
            Some(WalletRule {
                ratio: Some(a("0.03")),
                ..Default::default()
            }),
            t,
        )?;

        // Scenario 99: `ratio = 0` is strictly refused everywhere (never silently switches to fixed).
        let zero_rule = WalletRule {
            ratio: Some(ZERO),
            ..Default::default()
        };
        assert!(!zero_rule.problems().is_empty());
        assert!(risk::set_wallet_rule(&c, &w3, Some(zero_rule), t).is_err());
        assert!(
            risk::preview_wallet_ratio_change(&c, &cfg, &w3, Some(ZERO), "next_trade", t).is_err()
        );
        let rev = risk::wallet_ratio_revision(&c, &cfg)?;
        assert!(
            risk::set_wallet_ratio_checked(
                &c,
                &cfg,
                &w3,
                Some(ZERO),
                "next_trade",
                &rev,
                "test",
                t
            )
            .is_err()
        );
        assert!(!risk::wallet_rules(&c)?.contains_key(&w3));

        // Scenario 96 & 98: Each target buys 1,000 shares @ 0.50 -> A=100, B=30, C=50.
        let d_a = obs(
            &e,
            &mut c,
            &m1,
            &mk_fill(&m1, &w1, 1, Direction::U, Side::Buy, a("500"), a("1000"), t),
            &book,
            t,
        )?;
        let d_b = obs(
            &e,
            &mut c,
            &m1,
            &mk_fill(
                &m1,
                &w2,
                2,
                Direction::U,
                Side::Buy,
                a("500"),
                a("1000"),
                t + 1_000,
            ),
            &book,
            t + 1_000,
        )?;
        let d_c = obs(
            &e,
            &mut c,
            &m1,
            &mk_fill(
                &m1,
                &w3,
                3,
                Direction::U,
                Side::Buy,
                a("500"),
                a("1000"),
                t + 2_000,
            ),
            &book,
            t + 2_000,
        )?;
        assert_eq!(d_a.reason, "BUY");
        assert_eq!(d_b.reason, "BUY");
        assert_eq!(d_c.reason, "BUY");
        assert_eq!(our_qty(&c, &cfg, &m1.id, &w1, t + 2_000)?, a("100"));
        assert_eq!(our_qty(&c, &cfg, &m1.id, &w2, t + 2_000)?, a("30"));
        assert_eq!(our_qty(&c, &cfg, &m1.id, &w3, t + 2_000)?, a("50"));

        // Scenario 98 lower bound: set Wallet B to 1% (0.01 < global 5%) and verify effective info.
        let rev = risk::wallet_ratio_revision(&c, &cfg)?;
        risk::set_wallet_ratio_checked(
            &c,
            &cfg,
            &w2,
            Some(a("0.01")),
            "next_trade",
            &rev,
            "test",
            t + 3_000,
        )?;
        let info_b = Risk::load(&c, &cfg)?.effective_ratio_info(risk::wallet_rules(&c)?.get(&w2));
        assert_eq!(info_b.effective_ratio, Some(a("0.01")));
        assert_eq!(info_b.ratio_source, "independent");

        // Restore B back to 3% before testing Scenario 97 global change.
        let rev = risk::wallet_ratio_revision(&c, &cfg)?;
        risk::set_wallet_ratio_checked(
            &c,
            &cfg,
            &w2,
            Some(a("0.03")),
            "next_trade",
            &rev,
            "test",
            t + 4_000,
        )?;

        // Scenario 97: Global ratio changes 5% -> 8%. A stays 10%, B stays 3%, C becomes 8%.
        let mut r_next = Risk::load(&c, &cfg)?;
        r_next.ratio = a("0.08");
        db::put(&c, "risk", &r_next)?;
        let rules_after_global = risk::wallet_rules(&c)?;
        assert_eq!(
            r_next
                .effective_ratio_info(rules_after_global.get(&w1))
                .effective_ratio,
            Some(a("0.10"))
        );
        assert_eq!(
            r_next
                .effective_ratio_info(rules_after_global.get(&w2))
                .effective_ratio,
            Some(a("0.03"))
        );
        assert_eq!(
            r_next
                .effective_ratio_info(rules_after_global.get(&w3))
                .effective_ratio,
            Some(a("0.08"))
        );
        assert_eq!(
            r_next
                .effective_ratio_info(rules_after_global.get(&w3))
                .ratio_source,
            "global"
        );

        // Scenario 100: Simulated restart (`risk::adopt` + brand new `Engine::new` instance)
        // preserves per-wallet ratios and global overrides intact.
        let _ = risk::adopt(&c, &cfg, t + 5_000)?;
        let e_restarted = Engine::new(&cfg, &w);
        assert_eq!(
            risk::wallet_rules(&c)?.get(&w1).and_then(|x| x.ratio),
            Some(a("0.10"))
        );
        assert_eq!(
            risk::wallet_rules(&c)?.get(&w2).and_then(|x| x.ratio),
            Some(a("0.03"))
        );

        // Trade in a fresh market `m2` after restart -> A=100 (10%), B=30 (3%), C=80 (global 8%).
        let _ = obs(
            &e_restarted,
            &mut c,
            &m2,
            &mk_fill(
                &m2,
                &w1,
                1,
                Direction::U,
                Side::Buy,
                a("500"),
                a("1000"),
                t + 6_000,
            ),
            &book,
            t + 6_000,
        )?;
        let _ = obs(
            &e_restarted,
            &mut c,
            &m2,
            &mk_fill(
                &m2,
                &w2,
                2,
                Direction::U,
                Side::Buy,
                a("500"),
                a("1000"),
                t + 7_000,
            ),
            &book,
            t + 7_000,
        )?;
        let _ = obs(
            &e_restarted,
            &mut c,
            &m2,
            &mk_fill(
                &m2,
                &w3,
                3,
                Direction::U,
                Side::Buy,
                a("500"),
                a("1000"),
                t + 8_000,
            ),
            &book,
            t + 8_000,
        )?;
        assert_eq!(our_qty(&c, &cfg, &m2.id, &w1, t + 8_000)?, a("100"));
        assert_eq!(our_qty(&c, &cfg, &m2.id, &w2, t + 8_000)?, a("30"));
        assert_eq!(our_qty(&c, &cfg, &m2.id, &w3, t + 8_000)?, a("80"));

        // Scenario 101: Resetting Wallet A to global (`None`) clears ONLY `ratio`,
        // preserving `max_order`, `max_price`, `max_open_cost`, `daily_loss`, `follow_sell`, `catchup_enabled`.
        let rev = risk::wallet_ratio_revision(&c, &cfg)?;
        risk::set_wallet_ratio_checked(&c, &cfg, &w1, None, "next_trade", &rev, "test", t + 9_000)?;
        let rule_a = risk::wallet_rules(&c)?
            .get(&w1)
            .cloned()
            .expect("other overrides must keep WalletRule present");
        assert_eq!(rule_a.ratio, None);
        assert_eq!(rule_a.max_order, Some(a("400")));
        assert_eq!(rule_a.max_price, Some(a("0.85")));
        assert_eq!(rule_a.max_open_cost, Some(a("500")));
        assert_eq!(rule_a.daily_loss, Some(a("300")));
        assert_eq!(rule_a.follow_sell, Some(true));
        assert_eq!(rule_a.catchup_enabled, Some(true));
        let info_a_after = Risk::load(&c, &cfg)?.effective_ratio_info(Some(&rule_a));
        assert_eq!(info_a_after.effective_ratio, Some(a("0.08")));
        assert_eq!(info_a_after.ratio_source, "global");
    }

    // ------------------------------------------------------------------------
    // Scenario 102: Global hard safety caps + per-wallet max_open_cost
    // ------------------------------------------------------------------------
    {
        let mut c = db::memory()?;
        let mut r = setup_net_risk(&c, &cfg, a("0.05"))?;
        r.copy_mode = CopyMode::Independent;
        r.capital = a("1000");
        r.max_order = a("20"); // hard global max_order = 20 U
        r.max_balance_pct = a("0.015"); // hard global 1.5% of 1000 U = 15 U (< 20 U!)
        r.max_market = a("50");
        r.max_price = Some(a("0.70")); // hard global max_price = 0.70
        r.max_chase_pct = a("0.02"); // hard global 2% chase cap
        r.loss = a("100");
        save_risk(&c, &cfg, &r)?;

        // Wallet tries aggressive 50% ratio, higher max_order (500), higher max_price (0.95),
        // higher chase (0.10), higher max_chase_pct (0.50), and tight per-wallet max_open_cost (15 U).
        risk::set_wallet_rule(
            &c,
            &w1,
            Some(WalletRule {
                ratio: Some(a("0.50")),
                max_order: Some(a("500")),
                max_balance_pct: Some(a("0.50")),
                max_price: Some(a("0.95")),
                chase: Some(a("0.10")),
                max_chase_pct: Some(a("0.50")),
                max_open_cost: Some(a("15")),
                ..Default::default()
            }),
            t,
        )?;
        let rule_w1 = risk::wallet_rules(&c)?.get(&w1).cloned();
        // Verify hard global clamping helpers directly:
        assert_eq!(
            r.effective_max_price_for(&cfg, rule_w1.as_ref()),
            a("0.70"),
            "wallet max_price=0.95 must NOT bypass global 0.70"
        );
        assert_eq!(
            r.effective_max_balance_pct_for(rule_w1.as_ref()),
            a("0.015"),
            "wallet max_balance_pct=0.50 must NOT bypass global 0.015"
        );
        assert_eq!(
            r.effective_max_chase_pct_for(rule_w1.as_ref()),
            a("0.02"),
            "wallet max_chase_pct=0.50 must NOT bypass global 0.02"
        );
        // At vwap 0.50: global chase=0.01 and 2% of 0.50 = 0.01 -> must NOT reach wallet chase 0.10!
        assert_eq!(
            r.effective_chase_for_rule(&cfg, a("0.50"), rule_w1.as_ref())?,
            a("0.01")
        );

        // Over-priced fill @ 0.75 must be blocked by global max_price 0.70 even though wallet has 0.95!
        let book_hi = book_with(t, &[("0.75", "10000")], &[("0.74", "10000")]);
        let d_price = obs(
            &e,
            &mut c,
            &m1,
            &mk_fill(&m1, &w1, 1, Direction::U, Side::Buy, a("75"), a("100"), t),
            &book_hi,
            t,
        )?;
        assert_ne!(d_price.reason, "BUY");

        // Normal fill @ 0.50 (target buys 1000 -> ideal 500 shares = 250 U, but clamped by
        // global max_balance_pct = 15 U => 30 shares!), recording `net_limit_reason`.
        let d_cap = obs(
            &e,
            &mut c,
            &m1,
            &mk_fill(
                &m1,
                &w1,
                2,
                Direction::U,
                Side::Buy,
                a("500"),
                a("1000"),
                t + 1_000,
            ),
            &book,
            t + 1_000,
        )?;
        assert_eq!(d_cap.reason, "BUY");
        let intent_cap = load_intent(&c, d_cap.intent.as_deref().unwrap())?;
        assert_eq!(intent_cap.expected.cash, a("15"));
        assert_eq!(our_qty(&c, &cfg, &m1.id, &w1, t + 1_000)?, a("30"));
        assert!(
            intent_cap.net_limit_reason.is_some(),
            "capped order must persist exact limit_reason on Intent"
        );

        // Second buy in a fresh market `m2`: wallet already holds 15 U open cost, which hits
        // `max_open_cost = 15 U` -> MUST be blocked with `WALLET_MAX_OPEN_COST`!
        let d_open = obs(
            &e,
            &mut c,
            &m2,
            &mk_fill(
                &m2,
                &w1,
                3,
                Direction::U,
                Side::Buy,
                a("100"),
                a("200"),
                t + 2_000,
            ),
            &book,
            t + 2_000,
        )?;
        assert_ne!(d_open.reason, "BUY");
        assert_eq!(diag_code(&d_open), Some("WALLET_MAX_OPEN_COST"));

        // Global pause / emergency blocks even with aggressive wallet ratio.
        db::put(&c, "pause", &true)?;
        let d_pause = obs(
            &e,
            &mut c,
            &m2,
            &mk_fill(
                &m2,
                &w2,
                4,
                Direction::U,
                Side::Buy,
                a("100"),
                a("200"),
                t + 3_000,
            ),
            &book,
            t + 3_000,
        )?;
        assert_ne!(d_pause.reason, "BUY");
        db::put(&c, "pause", &false)?;
        db::put(&c, "emergency", &true)?;
        let d_emg = obs(
            &e,
            &mut c,
            &m2,
            &mk_fill(
                &m2,
                &w2,
                5,
                Direction::U,
                Side::Buy,
                a("100"),
                a("200"),
                t + 4_000,
            ),
            &book,
            t + 4_000,
        )?;
        assert_ne!(d_emg.reason, "BUY");
    }

    // ------------------------------------------------------------------------
    // Scenarios 103 & 104: Zero auto-orders when changing ratio while holding
    // ------------------------------------------------------------------------
    {
        let mut c = db::memory()?;
        let mut r = setup_net_risk(&c, &cfg, a("0.05"))?;
        r.copy_mode = CopyMode::Independent;
        save_risk(&c, &cfg, &r)?;
        risk::set_wallet_rule(
            &c,
            &w1,
            Some(WalletRule {
                ratio: Some(a("0.05")),
                ..Default::default()
            }),
            t,
        )?;
        let d1 = obs(
            &e,
            &mut c,
            &m1,
            &mk_fill(&m1, &w1, 1, Direction::U, Side::Buy, a("500"), a("1000"), t),
            &book,
            t,
        )?;
        assert_eq!(d1.reason, "BUY");
        assert_eq!(our_qty(&c, &cfg, &m1.id, &w1, t)?, a("50"));
        let intents_before: i64 = c.query_row("SELECT count(*) FROM intents", [], |r| r.get(0))?;

        // Scenario 103: Raise 5% -> 10% with `next_trade`: ZERO orders placed, holding still 50.
        let rev = risk::wallet_ratio_revision(&c, &cfg)?;
        risk::set_wallet_ratio_checked(
            &c,
            &cfg,
            &w1,
            Some(a("0.10")),
            "next_trade",
            &rev,
            "test",
            t + 1_000,
        )?;
        let intents_after_next: i64 =
            c.query_row("SELECT count(*) FROM intents", [], |r| r.get(0))?;
        assert_eq!(intents_after_next, intents_before);
        assert_eq!(our_qty(&c, &cfg, &m1.id, &w1, t + 1_000)?, a("50"));

        // Scenario 104: Raise 10% -> 15% with `reevaluate_now`: STILL zero orders placed,
        // holding still 50, AND `NetTrackState` refreshed to last_ratio=0.15, desired=150, dev=-6667 bps.
        let rev2 = risk::wallet_ratio_revision(&c, &cfg)?;
        risk::set_wallet_ratio_checked(
            &c,
            &cfg,
            &w1,
            Some(a("0.15")),
            "reevaluate_now",
            &rev2,
            "test",
            t + 2_000,
        )?;
        let intents_after_re: i64 =
            c.query_row("SELECT count(*) FROM intents", [], |r| r.get(0))?;
        assert_eq!(intents_after_re, intents_before);
        assert_eq!(our_qty(&c, &cfg, &m1.id, &w1, t + 2_000)?, a("50"));
        let st = NetTrackState::load(&c, &m1.id, &w1, Direction::U)?.unwrap();
        assert_eq!(st.last_ratio, a("0.15"));
        assert_eq!(st.last_desired_qty, a("150"));
        assert_eq!(st.deviation_bps, compute_deviation_bps(a("50"), a("150")));
    }

    // ------------------------------------------------------------------------
    // Scenarios 105, 106, 107: Multi-wallet independent add-ons, sells & opposite dirs
    // ------------------------------------------------------------------------
    {
        let mut c = db::memory()?;
        let mut r = setup_net_risk(&c, &cfg, a("0.05"))?;
        r.copy_mode = CopyMode::Independent;
        r.capital = a("5000");
        r.max_order = a("1000");
        r.max_market = a("2000");
        r.loss = a("5000");
        save_risk(&c, &cfg, &r)?;
        db::put(&c, "capital", &a("5000"))?;
        risk::set_wallet_rule(
            &c,
            &w1,
            Some(WalletRule {
                ratio: Some(a("0.10")),
                ..Default::default()
            }),
            t,
        )?;
        risk::set_wallet_rule(
            &c,
            &w2,
            Some(WalletRule {
                ratio: Some(a("0.03")),
                ..Default::default()
            }),
            t,
        )?;

        // Scenario 107 + 105: Wallet A buys UP 1000 (+500 add-on) @ 10% -> 100 -> 150;
        // Wallet B simultaneously buys DOWN 1000 (+500 add-on) @ 3% -> 30 -> 45 in the SAME market!
        let _ = obs(
            &e,
            &mut c,
            &m1,
            &mk_fill(&m1, &w1, 1, Direction::U, Side::Buy, a("500"), a("1000"), t),
            &book,
            t,
        )?;
        let _ = obs(
            &e,
            &mut c,
            &m1,
            &mk_fill(
                &m1,
                &w2,
                2,
                Direction::D,
                Side::Buy,
                a("500"),
                a("1000"),
                t + 1_000,
            ),
            &book,
            t + 1_000,
        )?;
        assert_eq!(our_qty(&c, &cfg, &m1.id, &w1, t + 1_000)?, a("100"));
        assert_eq!(our_qty(&c, &cfg, &m1.id, &w2, t + 1_000)?, a("30"));

        // Continuous add-on +500 each:
        let _ = obs(
            &e,
            &mut c,
            &m1,
            &mk_fill(
                &m1,
                &w1,
                3,
                Direction::U,
                Side::Buy,
                a("250"),
                a("500"),
                t + 2_000,
            ),
            &book,
            t + 2_000,
        )?;
        let _ = obs(
            &e,
            &mut c,
            &m1,
            &mk_fill(
                &m1,
                &w2,
                4,
                Direction::D,
                Side::Buy,
                a("250"),
                a("500"),
                t + 3_000,
            ),
            &book,
            t + 3_000,
        )?;
        assert_eq!(our_qty(&c, &cfg, &m1.id, &w1, t + 3_000)?, a("150"));
        assert_eq!(our_qty(&c, &cfg, &m1.id, &w2, t + 3_000)?, a("45"));

        // Scenario 106: Wallet A sells 50% (750 of 1500) -> A drops to 75, B remains 45.
        let ds_a = obs(
            &e,
            &mut c,
            &m1,
            &mk_fill(
                &m1,
                &w1,
                5,
                Direction::U,
                Side::Sell,
                a("375"),
                a("750"),
                t + 4_000,
            ),
            &book,
            t + 4_000,
        )?;
        assert_eq!(ds_a.reason, "SELL");
        assert_eq!(our_qty(&c, &cfg, &m1.id, &w1, t + 4_000)?, a("75"));
        assert_eq!(our_qty(&c, &cfg, &m1.id, &w2, t + 4_000)?, a("45"));

        // Wallet B exits 100% (1500 of 1500) -> B drops to 0, A stays 75!
        let ds_b = obs(
            &e,
            &mut c,
            &m1,
            &mk_fill(
                &m1,
                &w2,
                6,
                Direction::D,
                Side::Sell,
                a("750"),
                a("1500"),
                t + 5_000,
            ),
            &book,
            t + 5_000,
        )?;
        assert_eq!(ds_b.reason, "SELL");
        assert_eq!(our_qty(&c, &cfg, &m1.id, &w2, t + 5_000)?, ZERO);
        assert_eq!(our_qty(&c, &cfg, &m1.id, &w1, t + 5_000)?, a("75"));
    }

    // ------------------------------------------------------------------------
    // Scenario 108: Unfollow & re-follow preserves WalletRule & warns operator
    // ------------------------------------------------------------------------
    {
        let c = db::memory()?;
        let _ = follow::adopt(&c, &cfg, &w, &w.signals(), t)?;
        risk::set_wallet_rule(
            &c,
            &w1,
            Some(WalletRule {
                ratio: Some(a("0.10")),
                max_order: Some(a("100")),
                ..Default::default()
            }),
            t,
        )?;
        let rev1 = follow::check(&c, &cfg, &w, &[])?["revision"]
            .as_str()
            .unwrap()
            .to_owned();
        let unfollow_item = follow::Item {
            address: w1.clone(),
            name: String::new(),
            follow: false,
        };
        follow::change_checked(
            &c,
            &cfg,
            &w,
            &[unfollow_item],
            follow::By::Web,
            t + 1_000,
            &rev1,
        )?;
        // WalletRule is still preserved in DB after unfollow.
        assert_eq!(
            risk::wallet_rules(&c)?.get(&w1).and_then(|x| x.ratio),
            Some(a("0.10"))
        );
        // Re-follow check surfaces `existing_rule` warning reminder.
        let refollow_item = follow::Item {
            address: w1.clone(),
            name: String::new(),
            follow: true,
        };
        let chk = follow::check(&c, &cfg, &w, &[refollow_item])?;
        let row = &chk["rows"][0];
        let existing = row["existing_rule"].as_str().unwrap_or("");
        assert!(
            existing.contains("10%"),
            "re-follow preview must warn about preserved independent rule, got: {existing}"
        );
    }

    Ok(())
}

// ============================================================================
// GROUP H (Scenarios 113–120): EIP-55 normalization, cluster non-inheritance,
// unresolved order guards, catchup/sell/full-exit, immutable audit & 5 modes
// ============================================================================

#[test]
fn group_h_wallet_ratio_isolation_catchup_immutability_and_five_modes_scenarios_113_120()
-> Result<()> {
    let (cfg, w, w1, w2) = base_cfg()?;
    let w3 = w.accounts[2].address.clone();
    let w4 = w.accounts[3].address.clone();
    let e = Engine::new(&cfg, &w);
    let m1 = zero_fee_market("mkt-h-113")?;
    let t = m1.start + 15_000;
    let book = book_with(
        t,
        &[("0.50", "50000"), ("0.51", "50000")],
        &[("0.49", "50000"), ("0.50", "50000")],
    );

    // ------------------------------------------------------------------------
    // Scenario 113: Mixed-case EIP-55 normalization — zero duplicate keys
    // ------------------------------------------------------------------------
    {
        let mut c = db::memory()?;
        setup_net_risk(&c, &cfg, a("0.05"))?;
        let mixed = checksum_address(&w1)?;
        let upper = format!("0x{}", w1.trim_start_matches("0x").to_ascii_uppercase());
        assert_ne!(mixed, w1);
        risk::set_wallet_rule(
            &c,
            &mixed,
            Some(WalletRule {
                ratio: Some(a("0.10")),
                ..Default::default()
            }),
            t,
        )?;
        let rev = risk::wallet_ratio_revision(&c, &cfg)?;
        risk::set_wallet_ratio_checked(
            &c,
            &cfg,
            &upper,
            Some(a("0.12")),
            "next_trade",
            &rev,
            "test",
            t + 500,
        )?;
        let rules = risk::wallet_rules(&c)?;
        assert_eq!(rules.len(), 1, "must store single canonical lowercase key");
        assert_eq!(rules.get(&w1).and_then(|r| r.ratio), Some(a("0.12")));

        // Lowercase fill matches the 12% rule cleanly (1000 * 0.12 = 120 shares).
        let d = obs(
            &e,
            &mut c,
            &m1,
            &mk_fill(
                &m1,
                &w1,
                1,
                Direction::U,
                Side::Buy,
                a("500"),
                a("1000"),
                t + 1_000,
            ),
            &book,
            t + 1_000,
        )?;
        assert_eq!(d.reason, "BUY");
        assert_eq!(our_qty(&c, &cfg, &m1.id, &w1, t + 1_000)?, a("120"));
    }

    // ------------------------------------------------------------------------
    // Scenario 114: Cluster auto-discovered wallet NEVER inherits parent's ratio
    // ------------------------------------------------------------------------
    {
        let c = db::memory()?;
        setup_net_risk(&c, &cfg, a("0.05"))?;
        let _ = follow::adopt(&c, &cfg, &w, &w.signals(), t)?;
        db::put(&c, "follow_auto", &true)?;
        // Parent wallet w1 has independent 15% ratio & tight custom overrides.
        risk::set_wallet_rule(
            &c,
            &w1,
            Some(WalletRule {
                ratio: Some(a("0.15")),
                max_order: Some(a("250")),
                ..Default::default()
            }),
            t,
        )?;
        // Auto-discover a brand new child address funded directly from w1.
        let child = "0x1234567890abcdef1234567890abcdef12345678".to_owned();
        let mut g = Graph::load(&c, &w)?;
        g.candidates.insert(
            child.clone(),
            Candidate {
                path: vec![Transfer {
                    token: predict_cluster::config::USDT.to_owned(),
                    from: w1.clone(),
                    to: child.clone(),
                    amount: a("100"),
                    block: 100,
                    index: 1,
                    tx: keccak("cluster-114"),
                    time: t,
                }],
                next_ms: t,
                attempts: 0,
                reason: "direct funding".into(),
            },
        );
        assert!(g.confirm(&c, &cfg, &child, "AutoChild114", Some(a("100")), t)?);
        let rules = risk::wallet_rules(&c)?;
        assert!(
            !rules.contains_key(&child),
            "auto-discovered child MUST NOT inherit parent wallet's WalletRule"
        );
        let eff_child = Risk::load(&c, &cfg)?.effective_ratio_info(rules.get(&child));
        assert_eq!(eff_child.effective_ratio, Some(a("0.05")));
        assert_eq!(eff_child.ratio_source, "global");
    }

    // ------------------------------------------------------------------------
    // Scenario 115: Pending / Unknown orders reported in preview & left untouched
    // ------------------------------------------------------------------------
    {
        let mut c = db::memory()?;
        setup_net_risk(&c, &cfg, a("0.05"))?;
        let m_u = zero_fee_market("mkt-h-115-u")?;
        let f_p = mk_fill(&m1, &w1, 1, Direction::U, Side::Buy, a("100"), a("200"), t);
        let f_u = mk_fill(
            &m_u,
            &w1,
            2,
            Direction::U,
            Side::Buy,
            a("100"),
            a("200"),
            t + 500,
        );
        let q_p = orders::quote(&m1, &book, Direction::U, Side::Buy, a("5"), a("0.51"))?;
        let q_u = orders::quote(&m_u, &book, Direction::U, Side::Buy, a("5"), a("0.51"))?;
        let i_pending = Intent::plan(&f_p, 1, a("5"), a("0.51"), a("0.50"), q_p);
        let i_unknown = Intent::plan(&f_u, 1, a("5"), a("0.51"), a("0.50"), q_u);
        db::write(&mut c, |tx| {
            assert!(i_pending.reserve(tx)?);
            tx.execute(
                "INSERT INTO intents VALUES (?,?,?,?,?,?)",
                params![
                    i_unknown.id,
                    i_unknown.hash,
                    i_unknown.market,
                    "UNKNOWN",
                    i_unknown.source,
                    serde_json::to_string(&i_unknown)?
                ],
            )?;
            Ok(())
        })?;
        let prev = risk::preview_wallet_ratio_change(
            &c,
            &cfg,
            &w1,
            Some(a("0.10")),
            "next_trade",
            t + 1_000,
        )?;
        assert_eq!(prev["has_unresolved_orders"], true);
        assert_eq!(prev["pending_orders_count"], 1);
        assert_eq!(prev["unknown_orders_count"], 1);

        let rev = prev["revision"].as_str().unwrap().to_owned();
        risk::set_wallet_ratio_checked(
            &c,
            &cfg,
            &w1,
            Some(a("0.10")),
            "next_trade",
            &rev,
            "test",
            t + 1_000,
        )?;
        let st_p: String = c.query_row(
            "SELECT status FROM intents WHERE hash=?",
            [&i_pending.hash],
            |r| r.get(0),
        )?;
        let st_u: String = c.query_row(
            "SELECT status FROM intents WHERE hash=?",
            [&i_unknown.hash],
            |r| r.get(0),
        )?;
        assert_eq!(st_p, "PENDING");
        assert_eq!(st_u, "UNKNOWN");
    }

    // ------------------------------------------------------------------------
    // Scenarios 116, 117, 118: Independent 10% + catchup, proportional sell
    // without reverse-buy when under-target, and full-exit round reset
    // ------------------------------------------------------------------------
    {
        let mut c = db::memory()?;
        let mut r = setup_net_risk(&c, &cfg, a("0.05"))?;
        r.copy_mode = CopyMode::Independent;
        r.capital = a("5000");
        r.max_order = a("1000");
        r.max_market = a("2000");
        r.loss = a("5000");
        // Verify global kill-switch: when global catchup_enabled=false, wallet Some(true) cannot bypass it.
        let rule_catch = WalletRule {
            ratio: Some(a("0.10")),
            catchup_enabled: Some(true),
            ..Default::default()
        };
        assert!(!effective_catchup(&r, Some(&rule_catch)));
        r.catchup_enabled = true;
        assert!(effective_catchup(&r, Some(&rule_catch)));
        save_risk(&c, &cfg, &r)?;
        db::put(&c, "capital", &a("5000"))?;

        risk::set_wallet_rule(&c, &w1, Some(rule_catch), t)?;

        // Fill 1: Buy 500 @ 0.50 -> we buy 50 shares (10%).
        let d1 = obs(
            &e,
            &mut c,
            &m1,
            &mk_fill(&m1, &w1, 1, Direction::U, Side::Buy, a("250"), a("500"), t),
            &book,
            t,
        )?;
        assert_eq!(d1.reason, "BUY");
        assert_eq!(our_qty(&c, &cfg, &m1.id, &w1, t)?, a("50"));

        // Fill 2: Target adds 500 @ 0.50 (total 1000), but book is too expensive (0.60 > 0.51) ->
        // MISSED -> records 50-share GapLot (max_price = 0.51), we remain under-target (50 vs 100).
        let book_exp = book_with(t + 1_000, &[("0.60", "50000")], &[("0.49", "50000")]);
        let d2 = obs(
            &e,
            &mut c,
            &m1,
            &mk_fill(
                &m1,
                &w1,
                2,
                Direction::U,
                Side::Buy,
                a("250"),
                a("500"),
                t + 1_000,
            ),
            &book_exp,
            t + 1_000,
        )?;
        assert_ne!(d2.reason, "BUY");
        assert_eq!(our_qty(&c, &cfg, &m1.id, &w1, t + 1_000)?, a("50"));
        let st_gap = NetTrackState::load(&c, &m1.id, &w1, Direction::U)?.unwrap();
        assert_eq!(st_gap.total_gap_shares()?, a("50"));

        // Scenario 117: While under-target (50 actual vs 100 desired), target sells 50% (500 of 1000).
        // We MUST sell 50% of actual holding (25 shares -> 25 left) and NEVER reverse-buy!
        let d3 = obs(
            &e,
            &mut c,
            &m1,
            &mk_fill(
                &m1,
                &w1,
                3,
                Direction::U,
                Side::Sell,
                a("250"),
                a("500"),
                t + 2_000,
            ),
            &book,
            t + 2_000,
        )?;
        assert_eq!(d3.reason, "SELL");
        assert_eq!(our_qty(&c, &cfg, &m1.id, &w1, t + 2_000)?, a("25"));
        // Gap shrinks proportionally by 50%: 50 -> 25.
        let st_shrunk = NetTrackState::load(&c, &m1.id, &w1, Direction::U)?.unwrap();
        assert_eq!(st_shrunk.total_gap_shares()?, a("25"));

        // Scenario 116: Target buys 200 @ 0.50 (total 700, desired 70 vs actual 25 -> +20 new + 25 catchup = +45 -> 70)!
        let d4 = obs(
            &e,
            &mut c,
            &m1,
            &mk_fill(
                &m1,
                &w1,
                4,
                Direction::U,
                Side::Buy,
                a("100"),
                a("200"),
                t + 3_000,
            ),
            &book,
            t + 3_000,
        )?;
        assert_eq!(d4.reason, "BUY");
        assert_eq!(our_qty(&c, &cfg, &m1.id, &w1, t + 3_000)?, a("70"));

        // Add another missed fill (500 shares @ 0.60 expensive -> 50 gap), then Scenario 118:
        // target sells ALL 1200 shares -> full exit wipes pending gaps & bumps round_id.
        let _ = obs(
            &e,
            &mut c,
            &m1,
            &mk_fill(
                &m1,
                &w1,
                5,
                Direction::U,
                Side::Buy,
                a("250"),
                a("500"),
                t + 4_000,
            ),
            &book_exp,
            t + 4_000,
        )?;
        let st_before_exit = NetTrackState::load(&c, &m1.id, &w1, Direction::U)?.unwrap();
        assert_eq!(st_before_exit.total_gap_shares()?, a("50"));
        let r_before = st_before_exit.round_id;

        let d_exit = obs(
            &e,
            &mut c,
            &m1,
            &mk_fill(
                &m1,
                &w1,
                6,
                Direction::U,
                Side::Sell,
                a("600"),
                a("1200"),
                t + 5_000,
            ),
            &book,
            t + 5_000,
        )?;
        assert_eq!(d_exit.reason, "SELL");
        assert_eq!(our_qty(&c, &cfg, &m1.id, &w1, t + 5_000)?, ZERO);
        let st_after_exit = NetTrackState::load(&c, &m1.id, &w1, Direction::U)?.unwrap();
        assert!(st_after_exit.pending_gaps.is_empty());
        assert_eq!(st_after_exit.round_id, r_before + 1);

        // New buy in round+1 (100 shares @ 0.50) buys clean 10 shares, NOT 10 + old 50 gap!
        let d_new = obs(
            &e,
            &mut c,
            &m1,
            &mk_fill(
                &m1,
                &w1,
                7,
                Direction::U,
                Side::Buy,
                a("50"),
                a("100"),
                t + 6_000,
            ),
            &book,
            t + 6_000,
        )?;
        assert_eq!(d_new.reason, "BUY");
        assert_eq!(our_qty(&c, &cfg, &m1.id, &w1, t + 6_000)?, a("10"));
    }

    // ------------------------------------------------------------------------
    // Scenario 119: Immutable historical order ratio & net-position snapshot
    // ------------------------------------------------------------------------
    {
        let mut c = db::memory()?;
        setup_net_risk(&c, &cfg, a("0.05"))?;
        risk::set_wallet_rule(
            &c,
            &w1,
            Some(WalletRule {
                ratio: Some(a("0.10")),
                ..Default::default()
            }),
            t,
        )?;
        let ver_at_trade = risk::risk_version(&c)?;
        assert!(ver_at_trade > 0);
        let d = obs(
            &e,
            &mut c,
            &m1,
            &mk_fill(&m1, &w1, 1, Direction::U, Side::Buy, a("500"), a("1000"), t),
            &book,
            t,
        )?;
        assert_eq!(d.reason, "BUY");
        let hash = d.intent.clone().unwrap();

        // Now reset wallet A to global AND change global ratio to 2%.
        let rev = risk::wallet_ratio_revision(&c, &cfg)?;
        risk::set_wallet_ratio_checked(&c, &cfg, &w1, None, "next_trade", &rev, "test", t + 1_000)?;
        let mut r2 = Risk::load(&c, &cfg)?;
        r2.ratio = a("0.02");
        db::put(&c, "risk", &r2)?;

        // Historical Intent MUST remain completely immutable!
        let intent = load_intent(&c, &hash)?;
        assert_eq!(intent.global_ratio, Some(a("0.05")));
        assert_eq!(intent.wallet_ratio, Some(a("0.10")));
        assert_eq!(intent.effective_ratio, Some(a("0.10")));
        assert_eq!(intent.ratio_source.as_deref(), Some("independent"));
        assert_eq!(intent.risk_version_used, ver_at_trade);
        assert_eq!(intent.net_target_before, Some(ZERO));
        assert_eq!(intent.net_target_after, Some(a("1000")));
        assert_eq!(intent.net_our_before, Some(ZERO));
        assert_eq!(intent.net_desired_qty, Some(a("100")));
        assert_eq!(intent.net_planned_delta, Some(a("100")));

        // `report::decisions_page` MUST ALSO surface the immutable historical values!
        let (rows, _, _, _) = report::decisions_page(&c, &w, 10, None)?;
        let row0 = &rows[0];
        assert_eq!(row0["global_ratio"], "0.05");
        assert_eq!(row0["wallet_ratio"], "0.1");
        assert_eq!(row0["effective_ratio"], "0.1");
        assert_eq!(row0["ratio_source"], "independent");
        assert_eq!(row0["risk_version_used"], ver_at_trade);
        assert_eq!(row0["net_target_before"], "0");
        assert_eq!(row0["net_target_after"], "1000");
        assert_eq!(row0["net_our_before"], "0");
        assert_eq!(row0["net_desired_qty"], "100");
        assert_eq!(row0["net_planned_delta"], "100");
    }

    // ------------------------------------------------------------------------
    // Scenario 120: All 5 sizing modes verified on per-wallet rules with exact math
    // ------------------------------------------------------------------------
    {
        let mut c = db::memory()?;
        let mut r = setup_net_risk(&c, &cfg, a("0.05"))?;
        r.copy_mode = CopyMode::Independent;
        r.capital = a("1000");
        r.max_order = a("500");
        r.max_market = a("500");
        r.max_markets = 6;
        r.loss = a("1000");
        save_risk(&c, &cfg, &r)?;
        db::put(&c, "capital", &a("1000"))?;

        // Mode 1: Fixed 25 U (w1) -> @ 0.50 buys 50 shares (25 U).
        risk::set_wallet_rule(
            &c,
            &w1,
            Some(WalletRule {
                fixed: Some(a("25")),
                ..Default::default()
            }),
            t,
        )?;
        // Mode 2: TargetCash 10% (w2) -> target spends 100 U -> 10 U -> @ 0.50 buys 20 shares.
        risk::set_wallet_rule(
            &c,
            &w2,
            Some(WalletRule {
                sizing_mode: Some(SizingMode::TargetCash),
                ratio: Some(a("0.10")),
                ..Default::default()
            }),
            t,
        )?;
        // Mode 3: TargetShares 10% (w3) -> target buys 200 shares @ 0.50; our book is cheaper @ 0.40,
        // so budget = 10 U could buy 25 shares, BUT TargetShares caps fill qty to 200 * 10% = 20 shares (8 U)!
        risk::set_wallet_rule(
            &c,
            &w3,
            Some(WalletRule {
                sizing_mode: Some(SizingMode::TargetShares),
                ratio: Some(a("0.10")),
                ..Default::default()
            }),
            t,
        )?;
        // Mode 4: Balance 10% (w4) -> free cash 1000 U -> 100 U -> @ 0.50 buys 200 shares.
        risk::set_wallet_rule(
            &c,
            &w4,
            Some(WalletRule {
                sizing_mode: Some(SizingMode::Balance),
                ratio: Some(a("0.10")),
                ..Default::default()
            }),
            t,
        )?;
        // Mode 5: TargetNetPosition 10% (5th wallet) -> target buys 200 (+100 add-on) -> 20 -> 30 shares.
        let w5 = w.accounts[4].address.clone();
        risk::set_wallet_rule(
            &c,
            &w5,
            Some(WalletRule {
                sizing_mode: Some(SizingMode::TargetNetPosition),
                ratio: Some(a("0.10")),
                ..Default::default()
            }),
            t,
        )?;

        // Mode 4 first while free cash is exact 1000 U -> 10% of 1000 U = 100 U -> 200 shares!
        let d4 = obs(
            &e,
            &mut c,
            &m1,
            &mk_fill(&m1, &w4, 1, Direction::U, Side::Buy, a("100"), a("200"), t),
            &book,
            t,
        )?;
        assert_eq!(d4.reason, "BUY");
        assert_eq!(our_qty(&c, &cfg, &m1.id, &w4, t)?, a("200"));

        // Mode 1 (Fixed 25 U) -> 50 shares @ 0.50.
        let d1 = obs(
            &e,
            &mut c,
            &m1,
            &mk_fill(
                &m1,
                &w1,
                2,
                Direction::U,
                Side::Buy,
                a("100"),
                a("200"),
                t + 1_000,
            ),
            &book,
            t + 1_000,
        )?;
        assert_eq!(d1.reason, "BUY");
        assert_eq!(our_qty(&c, &cfg, &m1.id, &w1, t + 1_000)?, a("50"));

        // Mode 2 (TargetCash 10%) -> 10 U -> 20 shares @ 0.50.
        let d2 = obs(
            &e,
            &mut c,
            &m1,
            &mk_fill(
                &m1,
                &w2,
                3,
                Direction::U,
                Side::Buy,
                a("100"),
                a("200"),
                t + 2_000,
            ),
            &book,
            t + 2_000,
        )?;
        assert_eq!(d2.reason, "BUY");
        assert_eq!(our_qty(&c, &cfg, &m1.id, &w2, t + 2_000)?, a("20"));

        // Mode 3 (TargetShares 10%) with cheaper book @ 0.40 -> capped to exact 20 shares (8 U)!
        let book_cheap = book_with(t + 3_000, &[("0.40", "50000")], &[("0.39", "50000")]);
        let d3 = obs(
            &e,
            &mut c,
            &m1,
            &mk_fill(
                &m1,
                &w3,
                4,
                Direction::U,
                Side::Buy,
                a("100"),
                a("200"),
                t + 3_000,
            ),
            &book_cheap,
            t + 3_000,
        )?;
        assert_eq!(d3.reason, "BUY");
        assert_eq!(our_qty(&c, &cfg, &m1.id, &w3, t + 3_000)?, a("20"));
        assert_eq!(
            load_intent(&c, d3.intent.as_deref().unwrap())?
                .expected
                .cash,
            a("8")
        );

        // Mode 5 (TargetNetPosition 10%) -> 200 shares => 20; add-on +100 => 30 shares!
        let d5a = obs(
            &e,
            &mut c,
            &m1,
            &mk_fill(
                &m1,
                &w5,
                5,
                Direction::U,
                Side::Buy,
                a("100"),
                a("200"),
                t + 4_000,
            ),
            &book,
            t + 4_000,
        )?;
        let d5b = obs(
            &e,
            &mut c,
            &m1,
            &mk_fill(
                &m1,
                &w5,
                6,
                Direction::U,
                Side::Buy,
                a("50"),
                a("100"),
                t + 5_000,
            ),
            &book,
            t + 5_000,
        )?;
        assert_eq!(d5a.reason, "BUY");
        assert_eq!(d5b.reason, "BUY");
        assert_eq!(our_qty(&c, &cfg, &m1.id, &w5, t + 5_000)?, a("30"));

        // Verify `Account` & `ONE` sanity to avoid unused imports and verify 18-decimal precision.
        let _ = Account {
            name: "s120".into(),
            address: w5,
            group: "g".into(),
            paper_signal: true,
        };
        assert_eq!(ONE, a("1"));
    }

    Ok(())
}
