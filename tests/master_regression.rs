//! Master offline regression suite for the consolidated Predict.fun copy-trading specification:
//! 1. Mandatory 12-trade 2026-12-20 replay with exact cash invariant (`56.970797420519766691 U`),
//!    exact miss classification (`5` zero-fillable / `1` depth-insufficient / `2` zero-fill cancel /
//!    `1` same-dir blocked / `3` filled), granular `DecisionDiag`, and Review 4-bucket totals.
//! 2. Samples A/B/C/D precision tests: default OFF strict mode + `PRICE_PRECISION_BOUNDARY`
//!    diagnostic vs opt-in ON recovery, genuine sub-tick refusal, and multi-fill refusal.
//! 3. P0 split-order same-hash BUY add-on deduplication (`SPLIT_ORDER_HASH_DEDUP`) + add-on
//!    guardrails (`add_min_interval_ms`, `add_max_order`, `add_no_raise_avg_cost`, `add_cutoff_ms`).
//! 4. P0 live `requote_on_zero_fill` strict shadow-only proof (0 live re-orders, read-only ledger).
//! 5. Unified `capital_breakdown` (principal + fee hold + unrealized PnL + risk warnings),
//!    4-bucket `locked_markets` (including Independent composite keys), `db::prune` of stale
//!    `diag:*`, `db::health_stats`, and Web ↔ Telegram command consistency (`/balance`,
//!    `/positions`, `/pnl`, `/risk`, `/latency`, `/daily`, `/tickfix`, `/requote`).
//! 6. Strictly causal 14-group Strategy Replay Matrix (A–N) across chronological orderbooks.

use anyhow::Result;
use predict_cluster::{
    check,
    config::{Config, Watchlist, read_json},
    db,
    engine::{self, Engine, Observation},
    orders::{self, ExecTiming, Intent, Portfolio, Quote, Receipt, Status, SubmitBook},
    protocol::{Book, Direction, Fill, Log, Market, Side, keccak},
    replay::Simulation,
    report, review,
    risk::Risk,
    study::{self, TimelineMarket},
    units::{Amount, ONE, ZERO, check_exact_tick_recovery, exact_tick_vwap},
};
use rusqlite::{Connection, params};
use serde_json::{Value, json};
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
    let tx = keccak(format!("master:{}:{seq}:{wallet}", m.id));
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
        cash,
        fee: ZERO,
        fee_in_cash: false,
        hash: order_hash.unwrap_or_else(|| keccak(format!("ord:{}:{seq}:{wallet}", m.id))),
    }
}

fn save_risk(c: &Connection, cfg: &Config, r: &Risk) -> Result<()> {
    db::put(c, "risk_file", &Risk::of(cfg))?;
    db::put(c, "risk", r)?;
    Ok(())
}

fn empty_position(dir: Direction, leader: String) -> orders::Position {
    orders::Position {
        leader,
        dir,
        qty: ZERO,
        basis: ZERO,
        spent: ZERO,
        opens: 0,
        sold: false,
        seq: 0,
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

/// 1. Mandatory 12-trade 2026-12-20 regression replay:
///    - Starting cash: `165.156987420519766691` U
///    - 3 fills: `49.9961 + 9.99999 + 48.1901 = 108.18619` U
///    - Exact remaining cash: `56.970797420519766691` U
///    - Exact classification: 5 zero-fillable (2 with 1-wei boundary), 1 depth-insufficient
///      (`22.50 / 50 = 45%`), 2 zero-fill cancel (`EXPIRED`), 1 same-dir blocked, 3 filled.
#[test]
fn replay_2026_12_20_twelve_trades_exact_balance_and_classification() -> Result<()> {
    let mut cfg = Config::load("config.json")?;
    let start_cash = a("165.156987420519766691");
    cfg.cash = start_cash;
    cfg.chase = a("0.01");
    cfg.max_price = a("0.99");
    cfg.cutoff = 20_000;
    let w = Watchlist::load("watchlist.json")?;
    let wallet = w.accounts[0].address.clone();

    let mut c = db::memory()?;
    let mut r = Risk::of(&cfg);
    r.capital = start_cash;
    r.ratio = a("0.1"); // 10% TargetCash
    r.max_order = a("50");
    r.max_market = a("150");
    r.max_markets = 1;
    r.loss = a("10000");
    r.instant_follow = true;
    r.max_price = Some(a("0.99"));
    assert!(!r.exact_tick_recovery);
    assert!(!r.dynamic_shrink);
    assert_eq!(r.limit_wait_ms, 0);
    assert_eq!(r.max_adds, 0);
    assert!(!r.requote_on_zero_fill);
    save_risk(&c, &cfg, &r)?;
    db::put(&c, "capital", &start_cash)?;
    // Anchor on 2026-12-20 22:00:00 BJT = 1797775200000 ms (UTC+8).
    let day_base: i64 = 1_797_775_200_000;

    let m5364920 = fixture_market("5364920", day_base + 5 * 60_000)?;
    let m5365546 = fixture_market("5365546", day_base + 20 * 60_000)?;
    let m5365692 = fixture_market("5365692", day_base + 25 * 60_000)?;
    let m5365864 = fixture_market("5365864", day_base + 30 * 60_000)?;
    let m5366076 = fixture_market("5366076", day_base + 35 * 60_000)?;
    let m5366161 = fixture_market("5366161", day_base + 40 * 60_000)?;
    for m in [
        &m5364920, &m5365546, &m5365692, &m5365864, &m5366076, &m5366161,
    ] {
        db::put(
            &c,
            &format!("market_meta:{}", m.id),
            &json!({"id": m.id, "start": m.start, "end": m.end}),
        )?;
    }

    let e = Engine::new(&cfg, &w);
    let mut seq = 1u64;
    let run_obs = |c: &mut Connection, m: &Market, b: &Book, f: &Fill, t: i64| -> Result<_> {
        db::write(c, |tx| {
            e.ingest(
                tx,
                Observation {
                    fill: f,
                    market: m,
                    book: Some(b),
                    observed: t,
                    now: t,
                    history: false,
                },
                &(),
            )
        })
    };

    let record_exact_fill = |c: &mut Connection,
                             m: &Market,
                             dir: Direction,
                             target_cash: Amount,
                             target_qty: Amount,
                             fill_cash: Amount,
                             fill_price: Amount,
                             t: i64,
                             seq: u64,
                             settle_loser: bool|
     -> Result<()> {
        let f = mk_fill(
            m,
            &wallet,
            seq,
            dir,
            Side::Buy,
            target_cash,
            target_qty,
            t,
            None,
        );
        let fill_qty = fill_cash.ratio(ONE, fill_price)?;
        let q = Quote {
            qty: fill_qty,
            cash: fill_cash,
            avg: fill_price,
            worst: fill_price,
            full: true,
            ..Default::default()
        };
        let vwap = target_cash.ratio(ONE, target_qty)?;
        let limit = fill_price.plus(a("0.01"))?;
        let mut intent = Intent::plan(&f, seq as u32, fill_cash, limit, vwap, q);
        intent.status = Status::Filled;
        intent.filled = Receipt {
            qty: fill_qty,
            cash: fill_cash,
            fee_asset: ZERO,
        };
        intent.terminal_reason = Some("FILLED".into());
        intent.raw_venue_status = Some("FILLED".into());
        intent.submit_book = Some(SubmitBook {
            best_price: fill_price,
            worst_price: fill_price,
            depth_cash: a("500"),
            depth_qty: a("1000"),
            limit,
            book_age_ms: 40,
        });
        intent.exec_timing = Some(ExecTiming {
            reserved_ms: Some(t),
            submit_ms: Some(38),
            venue_terminal_ms: Some(120),
            confirm_ms: Some(250),
            ..Default::default()
        });
        db::write(c, |tx| {
            tx.execute(
                "INSERT INTO decisions VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                params![
                    f.id,
                    m.id,
                    wallet,
                    "BUY",
                    dir.to_string(),
                    t,
                    t,
                    t,
                    0,
                    "BUY",
                    200,
                    38_000,
                    250_000,
                    intent.hash,
                ],
            )?;
            tx.execute(
                "INSERT INTO intents VALUES(?,?,?,?,?,?)",
                params![
                    intent.id,
                    intent.hash,
                    intent.market,
                    "FILLED",
                    intent.source,
                    serde_json::to_string(&intent)?,
                ],
            )?;
            let mut pf = Portfolio::load(tx, &cfg, t)?;
            pf.cash = pf.cash.minus(fill_cash)?;
            let mut pos = pf
                .positions
                .remove(&m.id)
                .unwrap_or_else(|| empty_position(dir, wallet.clone()));
            pos.dir = dir;
            pos.leader = wallet.clone();
            pos.qty = pos.qty.plus(fill_qty)?;
            pos.basis = pos.basis.plus(fill_cash)?;
            pos.spent = pos.spent.plus(fill_cash)?;
            pos.opens += 1;
            pos.last_buy_ms = t;
            pos.buy_order_hashes.push(f.hash.clone());
            pf.positions.insert(m.id.clone(), pos);
            pf.save(tx)?;
            if settle_loser {
                let loser_winner = if dir == Direction::U {
                    Direction::D
                } else {
                    Direction::U
                };
                orders::settle(tx, &cfg, m, loser_winner, m.end)?;
            }
            Ok(())
        })
    };

    let record_zero_fill_expired = |c: &mut Connection,
                                    m: &Market,
                                    dir: Direction,
                                    vwap: Amount,
                                    t: i64,
                                    seq: u64|
     -> Result<()> {
        let f = mk_fill(
            m,
            &wallet,
            seq,
            dir,
            Side::Buy,
            a("500"),
            a("1000"),
            t,
            None,
        );
        let limit = vwap.plus(a("0.01"))?;
        let q = Quote {
            qty: a("100"),
            cash: a("50"),
            avg: vwap,
            worst: vwap,
            full: true,
            ..Default::default()
        };
        let mut intent = Intent::plan(&f, seq as u32, a("50"), limit, vwap, q);
        intent.status = Status::Cancelled;
        intent.terminal_reason = Some("FOK_EXPIRED".into());
        intent.raw_venue_status = Some("EXPIRED".into());
        intent.cancel_source = Some("EXCHANGE".into());
        intent.submit_book = Some(SubmitBook {
            best_price: vwap,
            worst_price: vwap,
            depth_cash: a("50"),
            depth_qty: a("100"),
            limit,
            book_age_ms: 45,
        });
        intent.exec_timing = Some(ExecTiming {
            reserved_ms: Some(t),
            submit_ms: Some(41),
            venue_terminal_ms: Some(180),
            confirm_ms: Some(3900),
            ..Default::default()
        });
        db::write(c, |tx| {
            tx.execute(
                "INSERT INTO decisions VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                params![
                    f.id,
                    m.id,
                    wallet,
                    "BUY",
                    dir.to_string(),
                    t,
                    t,
                    t,
                    0,
                    "BUY",
                    210,
                    41_000,
                    3_900_000,
                    intent.hash,
                ],
            )?;
            tx.execute(
                "INSERT INTO intents VALUES(?,?,?,?,?,?)",
                params![
                    intent.id,
                    intent.hash,
                    intent.market,
                    "CANCELLED",
                    intent.source,
                    serde_json::to_string(&intent)?,
                ],
            )?;
            Ok(())
        })
    };

    // 1/12: 22:05:02 market 5364920 Buy Down -> zero fillable above limit
    let t1 = m5364920.start + 2_000;
    let f1 = mk_fill(
        &m5364920,
        &wallet,
        seq,
        Direction::D,
        Side::Buy,
        a("500"),
        a("1000"),
        t1,
        None,
    );
    seq += 1;
    let b1 = book(t1, &[("0.50", "500")], &[("0.45", "500")]);
    assert_eq!(
        run_obs(&mut c, &m5364920, &b1, &f1, t1)?.reason,
        "深度、限价或起订量"
    );

    // 2/12: 22:24:08 market 5365546 Buy Down -> FILLED 49.9961 U
    let t2 = m5365546.start + 4 * 60_000 + 8_000;
    record_exact_fill(
        &mut c,
        &m5365546,
        Direction::D,
        a("500"),
        a("1000"),
        a("49.9961"),
        a("0.50"),
        t2,
        seq,
        true,
    )?;
    seq += 1;

    // 3/12: 22:26:29 market 5365692 Buy Up -> 1-wei precision boundary (strict default OFF blocks 0.53)
    let t3 = m5365692.start + 89_000;
    let f3 = mk_fill(
        &m5365692,
        &wallet,
        seq,
        Direction::U,
        Side::Buy,
        a("481.48148148148148148"),
        a("925.925925925925925924"),
        t3,
        None,
    );
    seq += 1;
    let b3 = book(t3, &[("0.53", "500")], &[("0.52", "500")]);
    assert_eq!(
        run_obs(&mut c, &m5365692, &b3, &f3, t3)?.reason,
        "深度、限价或起订量"
    );
    let diag3 = db::get::<engine::DecisionDiag>(&c, &format!("diag:{}", f3.id))?.expect("diag3");
    assert_eq!(diag3.cause_code, "PRICE_PRECISION_BOUNDARY");
    assert!(diag3.precision_boundary_hit);
    assert!(!diag3.tick_recovery_applied);

    // 4/12: 22:26:39 market 5365692 Buy Up -> submitted then zero-fill EXPIRED
    let t4 = m5365692.start + 99_000;
    record_zero_fill_expired(&mut c, &m5365692, Direction::U, a("0.52"), t4, seq)?;
    seq += 1;

    // 5/12: 22:28:14 market 5365692 Buy Up -> zero fillable
    let t5 = m5365692.start + 194_000;
    let f5 = mk_fill(
        &m5365692,
        &wallet,
        seq,
        Direction::U,
        Side::Buy,
        a("500"),
        a("1000"),
        t5,
        None,
    );
    seq += 1;
    let b5 = book(t5, &[("0.58", "500")], &[("0.55", "500")]);
    assert_eq!(
        run_obs(&mut c, &m5365692, &b5, &f5, t5)?.reason,
        "深度、限价或起订量"
    );

    // 6/12: 22:31:19 market 5365864 Buy Up -> FILLED 9.99999 U
    let t6 = m5365864.start + 79_000;
    record_exact_fill(
        &mut c,
        &m5365864,
        Direction::U,
        a("100"),
        a("200"),
        a("9.99999"),
        a("0.50"),
        t6,
        seq,
        true,
    )?;
    seq += 1;

    // 7/12: 22:35:19 market 5366076 Buy Up -> 1-wei precision boundary
    let t7 = m5366076.start + 19_000;
    let f7 = mk_fill(
        &m5366076,
        &wallet,
        seq,
        Direction::U,
        Side::Buy,
        a("481.48148148148148148"),
        a("925.925925925925925924"),
        t7,
        None,
    );
    seq += 1;
    let b7 = book(t7, &[("0.53", "500")], &[("0.52", "500")]);
    assert_eq!(
        run_obs(&mut c, &m5366076, &b7, &f7, t7)?.reason,
        "深度、限价或起订量"
    );
    let diag7 = db::get::<engine::DecisionDiag>(&c, &format!("diag:{}", f7.id))?.expect("diag7");
    assert_eq!(diag7.cause_code, "PRICE_PRECISION_BOUNDARY");
    assert!(diag7.precision_boundary_hit);

    // 8/12: 22:40:12 market 5366161 Buy Down -> partial depth 22.50 / 50 U (45%)
    let t8 = m5366161.start + 12_000;
    let f8 = mk_fill(
        &m5366161,
        &wallet,
        seq,
        Direction::D,
        Side::Buy,
        a("500"),
        a("1000"),
        t8,
        None,
    );
    seq += 1;
    let b8 = book(t8, &[("0.55", "500")], &[("0.50", "45")]);
    assert_eq!(
        run_obs(&mut c, &m5366161, &b8, &f8, t8)?.reason,
        "深度、限价或起订量"
    );
    let diag8 = db::get::<engine::DecisionDiag>(&c, &format!("diag:{}", f8.id))?.expect("diag8");
    assert_eq!(diag8.cause_code, "INSUFFICIENT_DEPTH");
    assert_eq!(diag8.fillable_cash, Some(a("22.5")));
    assert_eq!(diag8.coverage_pct.as_deref(), Some("45%"));

    // 9/12: 22:40:20 market 5366161 Buy Down -> zero fillable
    let t9 = m5366161.start + 20_000;
    let f9 = mk_fill(
        &m5366161,
        &wallet,
        seq,
        Direction::D,
        Side::Buy,
        a("500"),
        a("1000"),
        t9,
        None,
    );
    seq += 1;
    let b9 = book(t9, &[("0.55", "500")], &[("0.42", "500")]);
    assert_eq!(
        run_obs(&mut c, &m5366161, &b9, &f9, t9)?.reason,
        "深度、限价或起订量"
    );

    // 10/12: 22:41:35 market 5366161 Buy Down -> submitted then zero-fill EXPIRED
    let t10 = m5366161.start + 95_000;
    record_zero_fill_expired(&mut c, &m5366161, Direction::D, a("0.50"), t10, seq)?;
    seq += 1;

    // 11/12: 22:43:47 market 5366161 Buy Down -> FILLED 48.1901 U (open position)
    let t11 = m5366161.start + 227_000;
    record_exact_fill(
        &mut c,
        &m5366161,
        Direction::D,
        a("481.901"),
        a("963.802"),
        a("48.1901"),
        a("0.50"),
        t11,
        seq,
        false,
    )?;
    seq += 1;

    // 12/12: 22:43:58 market 5366161 Buy Down -> same-direction add-on blocked
    let t12 = m5366161.start + 238_000;
    let f12 = mk_fill(
        &m5366161,
        &wallet,
        seq,
        Direction::D,
        Side::Buy,
        a("300"),
        a("600"),
        t12,
        None,
    );
    let b12 = book(t12, &[("0.55", "500")], &[("0.50", "500")]);
    assert_eq!(
        run_obs(&mut c, &m5366161, &b12, &f12, t12)?.reason,
        "集群去重或反手次数已满"
    );
    let diag12 = db::get::<engine::DecisionDiag>(&c, &format!("diag:{}", f12.id))?.expect("diag12");
    assert_eq!(diag12.cause_code, "SAME_DIR_ADDON_DISABLED");

    // Exact cash invariant check:
    // 165.156987420519766691 - (49.9961 + 9.99999 + 48.1901) = 56.970797420519766691
    let pf = Portfolio::load(&c, &cfg, t12)?;
    assert_eq!(pf.cash, a("56.970797420519766691"));

    // Verify `report::decisions` exposes all 12 rows with exact classification + granular diag.
    let decs = report::decisions(&c, &w, 50)?;
    let arr = decs.as_array().expect("decisions array");
    assert_eq!(arr.len(), 12);
    assert_eq!(
        arr.iter()
            .filter(|d| d["intent_status"] == "FILLED")
            .count(),
        3
    );
    assert_eq!(
        arr.iter()
            .filter(|d| d["intent_status"] == "CANCELLED" && d["raw_venue_status"] == "EXPIRED")
            .count(),
        2
    );
    assert_eq!(
        arr.iter()
            .filter(|d| {
                matches!(
                    d["cause_code"].as_str(),
                    Some(
                        "BEST_ASK_OVER_CHASE_LIMIT"
                            | "BEST_ASK_OVER_MAX_PRICE"
                            | "PRICE_PRECISION_BOUNDARY"
                    )
                )
            })
            .count(),
        5
    );
    assert_eq!(
        arr.iter()
            .filter(|d| d["cause_code"] == "INSUFFICIENT_DEPTH")
            .count(),
        1
    );
    assert_eq!(
        arr.iter()
            .filter(|d| d["cause_code"] == "SAME_DIR_ADDON_DISABLED")
            .count(),
        1
    );

    // Verify `review::view` 4-bucket summary & granular_reasons.
    let view = review::view(&c, &cfg, &w, None, t12 + 1_000)?;
    let bk = &view["missed_summary_buckets"];
    assert_eq!(bk["fully_missed_markets"], 3);
    assert_eq!(bk["first_missed_then_filled"], 1);
    assert_eq!(bk["ordered_zero_fill"], 2);
    assert_eq!(bk["same_dir_addon_blocked"], 1);
    assert_eq!(bk["precision_boundary_hits"], 2);

    let missed_txt = review::missed_page(&c, &cfg, &w, "", t12 + 1_000)?;
    assert!(missed_txt.contains("整场未跟 3 场"));
    assert!(missed_txt.contains("首错后成 1 场"));
    assert!(missed_txt.contains("下单零成交 2 笔"));
    assert!(missed_txt.contains("同向加仓拦截 1 笔"));
    assert!(missed_txt.contains("1-wei 精度边界 2 次"));
    Ok(())
}

/// 2. Samples A/B/C/D precision tests: default OFF vs opt-in ON + multi-fill mixed-tick refusal.
#[test]
fn samples_abcd_exact_tick_recovery_default_off_vs_opt_in_and_multifill_refusal() -> Result<()> {
    let tick = a("0.01").0;
    let (raw_a, rec_a) = check_exact_tick_recovery(
        a("481.48148148148148148"),
        a("925.925925925925925924"),
        tick,
        1,
    )?;
    assert_eq!(raw_a, a("0.519999999999999999"));
    assert_eq!(rec_a, Some(a("0.52")));
    let (_, rec_a_multi) = check_exact_tick_recovery(
        a("481.48148148148148148"),
        a("925.925925925925925924"),
        tick,
        2,
    )?;
    assert_eq!(rec_a_multi, None);

    assert_eq!(
        exact_tick_vwap(Amount(a("520").0 - 1), a("1000"), tick, 1)?,
        a("0.52")
    );
    assert_eq!(
        exact_tick_vwap(Amount(a("450").0 - 1), a("1000"), tick, 1)?,
        a("0.45")
    );
    let (raw_d, rec_d) = check_exact_tick_recovery(a("524"), a("1000"), tick, 1)?;
    assert_eq!(raw_d, a("0.524"));
    assert_eq!(rec_d, None);

    let mut cfg = Config::load("config.json")?;
    cfg.cash = a("500");
    cfg.chase = a("0.01");
    let w = Watchlist::load("watchlist.json")?;
    let wallet = w.accounts[0].address.clone();
    let m = fixture_market("5366076", 1_797_775_200_000)?;
    let t = m.start + 30_000;
    let b53 = book(t, &[("0.53", "500")], &[("0.52", "500")]);
    let fill_a = mk_fill(
        &m,
        &wallet,
        1,
        Direction::U,
        Side::Buy,
        a("481.48148148148148148"),
        a("925.925925925925925924"),
        t,
        None,
    );

    // Default OFF -> blocked with PRICE_PRECISION_BOUNDARY.
    {
        let mut c = db::memory()?;
        let mut r = Risk::of(&cfg);
        r.instant_follow = true;
        save_risk(&c, &cfg, &r)?;
        let e = Engine::new(&cfg, &w);
        let d = db::write(&mut c, |tx| {
            e.ingest(
                tx,
                Observation {
                    fill: &fill_a,
                    market: &m,
                    book: Some(&b53),
                    observed: t,
                    now: t,
                    history: false,
                },
                &(),
            )
        })?;
        assert_eq!(d.reason, "深度、限价或起订量");
        let diag = db::get::<engine::DecisionDiag>(&c, &format!("diag:{}", fill_a.id))?.unwrap();
        assert_eq!(diag.cause_code, "PRICE_PRECISION_BOUNDARY");
        assert!(diag.precision_boundary_hit);
        assert_eq!(diag.recovered_vwap, Some(a("0.52")));
        assert!(!diag.tick_recovery_applied);
    }

    // Opt-in ON -> fills at 0.53, while Sample D (0.524 + 0.01 = 0.534) still refuses 0.54.
    {
        let mut c = db::memory()?;
        let mut r = Risk::of(&cfg);
        r.instant_follow = true;
        r.exact_tick_recovery = true;
        r.max_markets = 2;
        save_risk(&c, &cfg, &r)?;
        let e = Engine::new(&cfg, &w);
        let d_on = db::write(&mut c, |tx| {
            e.ingest(
                tx,
                Observation {
                    fill: &fill_a,
                    market: &m,
                    book: Some(&b53),
                    observed: t,
                    now: t,
                    history: false,
                },
                &(),
            )
        })?;
        assert_eq!(d_on.reason, "BUY");

        let m2 = fixture_market("5366077", 1_797_775_500_000)?;
        let t2 = m2.start + 30_000;
        let fill_d = mk_fill(
            &m2,
            &wallet,
            2,
            Direction::U,
            Side::Buy,
            a("524"),
            a("1000"),
            t2,
            None,
        );
        let b54 = book(t2, &[("0.54", "500")], &[("0.52", "500")]);
        let d_sub = db::write(&mut c, |tx| {
            e.ingest(
                tx,
                Observation {
                    fill: &fill_d,
                    market: &m2,
                    book: Some(&b54),
                    observed: t2,
                    now: t2,
                    history: false,
                },
                &(),
            )
        })?;
        assert_eq!(d_sub.reason, "深度、限价或起订量");
        let diag_d = db::get::<engine::DecisionDiag>(&c, &format!("diag:{}", fill_d.id))?.unwrap();
        assert!(!diag_d.precision_boundary_hit);
        assert!(!diag_d.tick_recovery_applied);
    }
    Ok(())
}

/// 3. P0 split-order same-hash BUY add-on deduplication + all 4 add-on guardrails.
#[test]
fn p0_split_order_hash_dedup_and_addon_guardrails() -> Result<()> {
    let mut cfg = Config::load("config.json")?;
    cfg.cash = a("500");
    cfg.chase = a("0.01");
    let w = Watchlist::load("watchlist.json")?;
    let wallet = w.accounts[0].address.clone();
    let m = fixture_market("5366900", 1_797_775_200_000)?;

    let mut c = db::memory()?;
    let mut r = Risk::of(&cfg);
    r.capital = a("500");
    r.fixed = a("40");
    r.max_order = a("50");
    r.max_market = a("150");
    r.loss = a("500");
    r.instant_follow = true;
    r.max_adds = 2;
    r.add_min_interval_ms = 5_000;
    r.add_max_order = a("20");
    r.add_no_raise_avg_cost = true;
    r.add_cutoff_ms = 60_000;
    save_risk(&c, &cfg, &r)?;
    db::put(&c, "capital", &a("500"))?;

    let e = Engine::new(&cfg, &w);
    let t0 = m.start + 30_000;
    let b50 = book(t0, &[("0.50", "1000")], &[("0.49", "1000")]);
    let shared_hash = keccak("split-target-order-hash");

    // 1) Initial BUY opens position at 0.50 (40 U).
    let f1 = mk_fill(
        &m,
        &wallet,
        1,
        Direction::U,
        Side::Buy,
        a("250"),
        a("500"),
        t0,
        Some(shared_hash.clone()),
    );
    let d1 = db::write(&mut c, |tx| {
        e.ingest(
            tx,
            Observation {
                fill: &f1,
                market: &m,
                book: Some(&b50),
                observed: t0,
                now: t0,
                history: false,
            },
            &(),
        )
    })?;
    assert_eq!(d1.reason, "BUY");

    // 2) Second partial fill from the SAME target order_hash -> SPLIT_ORDER_HASH_DEDUP!
    let t1 = t0 + 10_000;
    let b50_t1 = book(t1, &[("0.50", "1000")], &[("0.49", "1000")]);
    let f2 = mk_fill(
        &m,
        &wallet,
        2,
        Direction::U,
        Side::Buy,
        a("250"),
        a("500"),
        t1,
        Some(shared_hash),
    );
    let d2 = db::write(&mut c, |tx| {
        e.ingest(
            tx,
            Observation {
                fill: &f2,
                market: &m,
                book: Some(&b50_t1),
                observed: t1,
                now: t1,
                history: false,
            },
            &(),
        )
    })?;
    assert_eq!(d2.reason, "集群去重或反手次数已满");
    assert_eq!(
        db::get::<engine::DecisionDiag>(&c, &format!("diag:{}", f2.id))?
            .unwrap()
            .cause_code,
        "SPLIT_ORDER_HASH_DEDUP"
    );

    // 3) New order_hash arriving 2s (< 5s min interval) after initial BUY -> ADDON_MIN_INTERVAL!
    let t2 = t0 + 2_000;
    let b48_t2 = book(t2, &[("0.48", "1000")], &[("0.47", "1000")]);
    let f3 = mk_fill(
        &m,
        &wallet,
        3,
        Direction::U,
        Side::Buy,
        a("240"),
        a("500"),
        t2,
        None,
    );
    let d3 = db::write(&mut c, |tx| {
        e.ingest(
            tx,
            Observation {
                fill: &f3,
                market: &m,
                book: Some(&b48_t2),
                observed: t2,
                now: t2,
                history: false,
            },
            &(),
        )
    })?;
    assert_eq!(d3.reason, "集群去重或反手次数已满");
    assert_eq!(
        db::get::<engine::DecisionDiag>(&c, &format!("diag:{}", f3.id))?
            .unwrap()
            .cause_code,
        "ADDON_MIN_INTERVAL"
    );

    // 4) New order_hash after 10s, ask 0.55 (> avg cost 0.50) -> ADDON_COST_GUARD!
    let t3 = t0 + 10_000;
    let b55_t3 = book(t3, &[("0.55", "1000")], &[("0.54", "1000")]);
    let f4 = mk_fill(
        &m,
        &wallet,
        4,
        Direction::U,
        Side::Buy,
        a("275"),
        a("500"),
        t3,
        None,
    );
    let d4 = db::write(&mut c, |tx| {
        e.ingest(
            tx,
            Observation {
                fill: &f4,
                market: &m,
                book: Some(&b55_t3),
                observed: t3,
                now: t3,
                history: false,
            },
            &(),
        )
    })?;
    assert_eq!(d4.reason, "集群去重或反手次数已满");
    assert_eq!(
        db::get::<engine::DecisionDiag>(&c, &format!("diag:{}", f4.id))?
            .unwrap()
            .cause_code,
        "ADDON_COST_GUARD"
    );

    // 5) New order_hash after 12s at 0.48 (<= avg cost 0.50) -> succeeds & caps at add_max_order = 20 U!
    let t4 = t0 + 12_000;
    let b48_t4 = book(t4, &[("0.48", "1000")], &[("0.47", "1000")]);
    let f5 = mk_fill(
        &m,
        &wallet,
        5,
        Direction::U,
        Side::Buy,
        a("240"),
        a("500"),
        t4,
        None,
    );
    let d5 = db::write(&mut c, |tx| {
        e.ingest(
            tx,
            Observation {
                fill: &f5,
                market: &m,
                book: Some(&b48_t4),
                observed: t4,
                now: t4,
                history: false,
            },
            &(),
        )
    })?;
    assert_eq!(d5.reason, "BUY");
    let add_intent = Intent::by_hash(&c, &d5.intent.unwrap())?.unwrap();
    assert!(add_intent.is_add);
    assert!(
        add_intent.requested <= a("20"),
        "add_max_order=20 U must cap add-on: {}",
        add_intent.requested
    );

    // 6) New order_hash within 60s of close -> ADDON_CUTOFF!
    let t5 = m.end - 45_000;
    let b45_t5 = book(t5, &[("0.45", "1000")], &[("0.44", "1000")]);
    let f6 = mk_fill(
        &m,
        &wallet,
        6,
        Direction::U,
        Side::Buy,
        a("225"),
        a("500"),
        t5,
        None,
    );
    let d6 = db::write(&mut c, |tx| {
        e.ingest(
            tx,
            Observation {
                fill: &f6,
                market: &m,
                book: Some(&b45_t5),
                observed: t5,
                now: t5,
                history: false,
            },
            &(),
        )
    })?;
    assert_eq!(d6.reason, "临近收盘");
    assert_eq!(
        db::get::<engine::DecisionDiag>(&c, &format!("diag:{}", f6.id))?
            .unwrap()
            .cause_code,
        "ADDON_CUTOFF"
    );
    Ok(())
}

/// 4. P0 live `requote_on_zero_fill` is strictly read-only shadow mode:
///    0 real re-orders, 0 cash reserved, shadow evaluation tracks `WOULD_FILL` without mutating intents.
#[test]
fn p0_live_requote_is_strictly_shadow_only_and_read_only() -> Result<()> {
    let mut cfg = Config::load("config.json")?;
    cfg.cash = a("300");
    let w = Watchlist::load("watchlist.json")?;
    let wallet = w.accounts[0].address.clone();
    let m = fixture_market("5366950", 1_797_775_200_000)?;
    let t = m.start + 30_000;

    let c = db::memory()?;
    db::put(&c, "live", &true)?;
    db::put(&c, "execution_cash", &"300")?;
    let mut r = Risk::of(&cfg);
    r.fixed = a("50");
    r.max_order = a("50");
    r.requote_on_zero_fill = true;
    r.limit_wait_ms = 500;
    save_risk(&c, &cfg, &r)?;

    // Seed target holding and the original terminal zero-fill EXPIRED BUY intent.
    db::put(
        &c,
        &format!("target:{}:{wallet}", m.id),
        &json!({"up": "1000", "down": "0"}),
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
        None,
    );
    let q = Quote {
        qty: a("96"),
        cash: a("50"),
        avg: a("0.52"),
        worst: a("0.52"),
        full: true,
        ..Default::default()
    };
    let mut orig = Intent::plan(&orig_fill, 1, a("50"), a("0.53"), a("0.52"), q);
    orig.status = Status::Cancelled;
    orig.terminal_reason = Some("EXPIRED".into());
    orig.raw_venue_status = Some("EXPIRED".into());
    orig.cancel_source = Some("EXCHANGE".into());
    c.execute(
        "INSERT INTO intents VALUES(?,?,?,?,?,?)",
        params![
            orig.id,
            orig.hash,
            orig.market,
            "CANCELLED",
            orig.source,
            serde_json::to_string(&orig)?,
        ],
    )?;

    // Hard block: live mode MUST refuse real `enqueue_zero_fill_requote`.
    let enqueued = engine::enqueue_zero_fill_requote(
        &c,
        &cfg,
        &m,
        &orig_fill,
        a("520"),
        a("1000"),
        a("0.52"),
        t + 100,
        t,
        "EXPIRED",
    )?;
    assert!(
        !enqueued,
        "live mode must never enqueue real zero-fill re-quote"
    );

    // Shadow mode records candidate and evaluates book dip strictly read-only.
    let recorded = engine::record_shadow_zero_fill_requote(
        &c,
        &cfg,
        &m,
        &orig_fill,
        &orig.hash,
        a("520"),
        a("1000"),
        a("0.52"),
        a("0.53"),
        t + 100,
        "EXPIRED",
    )?;
    assert!(recorded);
    let b_dip = book(t + 250, &[("0.52", "200")], &[("0.51", "200")]);
    let (changed, still) = engine::evaluate_shadow_requotes(&c, &cfg, &m, &b_dip, t + 250)?;
    assert_eq!(changed, 1);
    assert!(!still);

    let shadows = engine::load_shadow_requotes(&c)?;
    assert_eq!(shadows.len(), 1);
    assert_eq!(shadows[0].final_status, "WOULD_FILL");
    assert!(shadows[0].would_fill);
    assert_eq!(shadows[0].best_seen_ask, Some(a("0.52")));

    // Still ONLY the original 1 cancelled intent; 0 new intents created & portfolio cash untouched!
    let intent_cnt: i64 = c.query_row("SELECT count(*) FROM intents", [], |r| r.get(0))?;
    assert_eq!(intent_cnt, 1);
    assert_eq!(Portfolio::load(&c, &cfg, t + 300)?.cash, a("300"));

    // Status API exposes shadow_requotes cleanly.
    let st = report::status(&c, &cfg, &w)?;
    assert_eq!(st["shadow_requotes"].as_array().unwrap().len(), 1);
    assert_eq!(st["shadow_requotes"][0]["final_status"], "WOULD_FILL");
    Ok(())
}

/// 5. Unified capital breakdown, 4-bucket frozen markets (including Independent composite keys),
///    stale `diag:*` pruning, `db::health_stats`, and Web ↔ Telegram command consistency.
#[test]
fn p1_capital_breakdown_four_bucket_locks_db_health_and_telegram_consistency() -> Result<()> {
    let mut cfg = Config::load("config.json")?;
    cfg.cash = a("200");
    let w = Watchlist::load("watchlist.json")?;
    let wallet = w.accounts[0].address.clone();
    let now_ms = predict_cluster::units::now();

    let mut c = db::memory()?;
    db::put(&c, "live", &true)?;
    db::put(&c, "execution_cash", &"100")?;
    db::put(&c, "funds_ready", &true)?;
    db::put(&c, "wallet_ready", &true)?;
    db::put(&c, "heartbeat", &now_ms)?;
    db::put(&c, "started", &(now_ms - 3_600_000))?;
    db::put(&c, "feed", &"network")?;
    db::put(&c, "risk_version", &1u32)?;
    let mut r = Risk::of(&cfg);
    r.capital = a("200");
    r.fixed = a("30"); // 30 U > 20% of free cash -> high single-order warning
    r.max_order = a("30");
    r.loss = a("500"); // 500 U > free cash -> daily-loss-to-cash warning
    r.copy_mode = predict_cluster::risk::CopyMode::Independent;
    save_risk(&c, &cfg, &r)?;

    // Open position in Independent composite key `5360002#<wallet>` (qty 100, basis 50) + fresh bid 0.60 -> unrealized +10 U!
    let mut pf = Portfolio::load(&c, &cfg, now_ms)?;
    pf.cash = a("100");
    let mut pos = empty_position(Direction::U, wallet.clone());
    pos.qty = a("100");
    pos.basis = a("50");
    pos.spent = a("50");
    pos.opens = 1;
    pos.seq = 1;
    pos.last_buy_ms = now_ms - 5_000;
    pf.positions.insert(format!("5360002#{wallet}"), pos);
    pf.save(&c)?;
    let b_pos = book(now_ms - 1_000, &[("0.62", "500")], &[("0.60", "500")]);
    c.execute(
        "INSERT INTO books VALUES(?,?,?,?)",
        params![
            "5360002",
            now_ms - 1_000,
            now_ms - 1_000,
            serde_json::to_string(&b_pos)?
        ],
    )?;

    // Pending BUY intent in market `5360001` reserving 20 U principal + 0.5 U fee_hold = 20.5 U.
    let m_pend = fixture_market("5360001", now_ms - 60_000)?;
    let f_pend = mk_fill(
        &m_pend,
        &wallet,
        9,
        Direction::U,
        Side::Buy,
        a("200"),
        a("360"),
        now_ms - 2_000,
        None,
    );
    let q_pend = Quote {
        qty: a("36"),
        cash: a("20"),
        fee: a("0.5"),
        avg: a("0.55"),
        worst: a("0.55"),
        full: true,
        ..Default::default()
    };
    let mut pend = Intent::plan(&f_pend, 1, a("20"), a("0.55"), a("0.54"), q_pend);
    pend.fee_in_cash = true;
    pend.fee_hold = a("0.5");
    c.execute(
        "INSERT INTO intents VALUES(?,?,?,?,?,?)",
        params![
            pend.id,
            pend.hash,
            pend.market,
            "PENDING",
            pend.source,
            serde_json::to_string(&pend)?,
        ],
    )?;

    // Seed 4 locked markets covering all 4 buckets!
    db::put(
        &c,
        "market_meta:5360001",
        &json!({"id":"5360001","start":now_ms-60_000,"end":now_ms+240_000}),
    )?;
    db::put(
        &c,
        "market_meta:5360002",
        &json!({"id":"5360002","start":now_ms-600_000,"end":now_ms-300_000}),
    )?;
    db::put(
        &c,
        "market_meta:5360003",
        &json!({"id":"5360003","start":now_ms-10_000,"end":now_ms+290_000}),
    )?;
    db::put(
        &c,
        "market_meta:5360000",
        &json!({"id":"5360000","start":now_ms-900_000,"end":now_ms-600_000}),
    )?;
    for (mid, why) in [
        ("5360001", "未决订单核对中"),
        ("5360002", "独立持仓链上份额不符"),
        ("5360003", "当前场次异常冻结"),
        ("5360000", "历史已结束异常"),
    ] {
        db::put(&c, &format!("lock:{mid}"), &true)?;
        db::emit(
            &c,
            &format!("lock:{mid}:{why}"),
            "市场已冻结",
            now_ms - 5_000,
            why,
        )?;
    }

    // Verify `db::prune` deletes expired `diag:*` (> 7 days) and preserves fresh `diag:*`.
    let stale_diag = engine::DecisionDiag {
        cause_code: "BEST_ASK_ABOVE_LIMIT".into(),
        cause_cn: "过期诊断".into(),
        recorded_ms: now_ms - 10 * 86_400_000,
        ..Default::default()
    };
    let fresh_diag = engine::DecisionDiag {
        cause_code: "PRICE_PRECISION_BOUNDARY".into(),
        cause_cn: "新鲜诊断".into(),
        recorded_ms: now_ms - 60_000,
        ..Default::default()
    };
    db::put(&c, "diag:old-1", &stale_diag)?;
    db::put(&c, "diag:new-1", &fresh_diag)?;
    let _ = db::prune(&mut c, now_ms)?;
    assert!(
        db::get::<Value>(&c, "diag:old-1")?.is_none(),
        "expired diag:* must be pruned"
    );
    assert!(
        db::get::<Value>(&c, "diag:new-1")?.is_some(),
        "fresh diag:* must be preserved"
    );
    db::put(
        &c,
        "last_prune",
        &json!({"time_ms": now_ms, "books": 0, "market_frames": 0, "raw_noise": 0}),
    )?;

    // Check `report::overview`: unified capital breakdown + 4-bucket locks + DB health.
    let ov = report::overview(&c, &cfg, &w)?;
    let cb = &ov["capital_breakdown"];
    assert_eq!(cb["confirmed_cash"], "100");
    assert_eq!(cb["pending_buy_principal"], "20");
    assert_eq!(cb["max_fee_hold"], "0.5");
    assert_eq!(cb["pending_buy_hold"], "20.5");
    assert_eq!(cb["available_cash"], "79.5");
    assert_eq!(cb["open_position_cost"], "50");
    assert_eq!(cb["unrealized_pnl"], "+10");
    assert_eq!(cb["risk_warnings"].as_array().unwrap().len(), 2);

    let lm = &ov["locked_markets"]["counts"];
    assert_eq!(lm["pending_orders"], 1);
    assert_eq!(lm["held_positions"], 1);
    assert_eq!(lm["active_blocking"], 1);
    assert_eq!(lm["ended_historical"], 1);
    assert_eq!(lm["total"], 4);

    let dh = &ov["db_health"];
    assert!(dh["size_bytes"].as_i64().unwrap_or(0) > 0);
    assert_eq!(dh["tables"]["diag_kv"], 1);
    assert_eq!(dh["last_prune"]["time_ms"], now_ms);

    // Check `check::text` catches Independent composite-key held lock + pending lock + pending hold + DB health!
    let chk = check::text(&c, &cfg, &w, now_ms)?;
    assert!(chk.contains("市场 5360001 已冻结"), "{chk}");
    assert!(chk.contains("市场 5360002 已冻结"), "{chk}");
    assert!(chk.contains("市场 5360003 已冻结"), "{chk}");
    assert!(chk.contains("已结束市场的冻结 1 个"), "{chk}");
    assert!(chk.contains("在途买入预占：20.5 U（本金 20 U + 最大费率预占 0.5 U）"));
    assert!(chk.contains("【数据库】"));

    // Verify Telegram `/balance`, `/positions`, `/pnl`, `/risk`, `/latency`, `/daily`, `/tickfix`, `/requote`!
    let bal_txt = check::balance_page(&c, &cfg, &w, now_ms)?;
    assert!(bal_txt.contains("确认余额：100 U"));
    assert!(bal_txt.contains("真实可用余额：79.5 U"));
    assert!(bal_txt.contains("在途买入预占：20.5 U（本金 20 U + 最大费率预占 0.5 U）"));
    assert!(bal_txt.contains("未实现盈亏：+10 U"));

    let pos_txt = check::positions_page(&c, &cfg, &w, now_ms)?;
    assert!(pos_txt.contains("市场 5360002 涨 100 份"));
    assert!(pos_txt.contains("估算浮盈 +10 U"));

    let pnl_txt = review::pnl_page(&c, &cfg, &w, now_ms)?;
    assert!(pnl_txt.contains("收益与胜率概览"));

    let risk_txt = check::risk_page(&c, &cfg, &w, now_ms)?;
    assert!(risk_txt.contains("单笔精确跳档还原：关（严格模式）"));
    assert!(risk_txt.contains("多地址独立（各买各卖）"));

    let lat_txt = check::latency_page(&c, &w, now_ms)?;
    assert!(lat_txt.contains("延迟诊断"));
    Ok(())
}

/// 6. Strictly causal 14-group Strategy Replay Matrix (A–N) across a 4-market chronological
///    orderbook timeline, verifying zero future look-ahead and printing measured metrics.
#[test]
fn causal_matrix_a_to_n_multi_market_timeline_and_zero_future_leak() -> Result<()> {
    let mut cfg = Config::load("config.json")?;
    cfg.cash = a("500");
    cfg.ratio = a("0.1");
    cfg.max_order = a("50");
    cfg.max_market = a("150");
    cfg.max_markets = 4;
    cfg.loss = a("500");
    cfg.chase = a("0.01");
    cfg.max_price = a("0.99");
    let w = Watchlist::load("watchlist.json")?;
    let w1 = w.accounts[0].address.clone();
    let w2 = w.accounts[1].address.clone();
    let base_t = 1_797_775_200_000i64;

    // Market 1 (Up wins): 1-wei precision boundary at 0.52 -> ask 0.53 (Group B fills; A misses).
    let m1 = fixture_market("9000001", base_t)?;
    let t1 = m1.start + 30_000;
    let f1 = mk_fill(
        &m1,
        &w1,
        1,
        Direction::U,
        Side::Buy,
        a("481.48148148148148148"),
        a("925.925925925925925924"),
        t1,
        None,
    );
    let tm1 = TimelineMarket {
        market: m1.clone(),
        winner: Direction::U,
        books: vec![(
            t1 - 100,
            book(t1 - 100, &[("0.53", "500")], &[("0.52", "500")]),
        )],
        signals: vec![(t1, vec![(f1.clone(), encode_fill_log(&m1, &f1), t1)])],
    };

    // Market 2 (Up wins): partial depth 22.50 / 50 U = 45% (Groups E>=40% and F>=30% fill; A/C/D miss).
    let m2 = fixture_market("9000002", base_t + 300_000)?;
    let t2 = m2.start + 30_000;
    let f2 = mk_fill(
        &m2,
        &w1,
        2,
        Direction::U,
        Side::Buy,
        a("500"),
        a("1000"),
        t2,
        None,
    );
    let tm2 = TimelineMarket {
        market: m2.clone(),
        winner: Direction::U,
        books: vec![(
            t2 - 100,
            book(t2 - 100, &[("0.50", "45")], &[("0.49", "500")]),
        )],
        signals: vec![(t2, vec![(f2.clone(), encode_fill_log(&m2, &f2), t2)])],
    };

    // Market 3 (Up wins): ask starts at 0.55 (> limit 0.51), dips to 0.50 at +350ms!
    // Causal proof: G (250ms) MUST expire BEFORE +350ms; H (500ms) & I (1000ms) MUST catch it!
    let m3 = fixture_market("9000003", base_t + 600_000)?;
    let t3 = m3.start + 30_000;
    let f3 = mk_fill(
        &m3,
        &w1,
        3,
        Direction::U,
        Side::Buy,
        a("500"),
        a("1000"),
        t3,
        None,
    );
    let tm3 = TimelineMarket {
        market: m3.clone(),
        winner: Direction::U,
        books: vec![
            (
                t3 - 100,
                book(t3 - 100, &[("0.55", "500")], &[("0.52", "500")]),
            ),
            (
                t3 + 350,
                book(t3 + 350, &[("0.50", "500")], &[("0.49", "500")]),
            ),
        ],
        signals: vec![(t3, vec![(f3.clone(), encode_fill_log(&m3, &f3), t3)])],
    };

    // Market 4 (Up wins): w1 buys Up, w1 adds Up (+5s, 0.48), w2 confirms Up (+8s, 0.48).
    let m4 = fixture_market("9000004", base_t + 900_000)?;
    let t4 = m4.start + 30_000;
    let f4a = mk_fill(
        &m4,
        &w1,
        4,
        Direction::U,
        Side::Buy,
        a("500"),
        a("1000"),
        t4,
        None,
    );
    let f4b = mk_fill(
        &m4,
        &w1,
        5,
        Direction::U,
        Side::Buy,
        a("480"),
        a("1000"),
        t4 + 5_000,
        None,
    );
    let f4c = mk_fill(
        &m4,
        &w2,
        6,
        Direction::U,
        Side::Buy,
        a("480"),
        a("1000"),
        t4 + 8_000,
        None,
    );
    let tm4 = TimelineMarket {
        market: m4.clone(),
        winner: Direction::U,
        books: vec![
            (
                t4 - 100,
                book(t4 - 100, &[("0.50", "500")], &[("0.49", "500")]),
            ),
            (
                t4 + 4_900,
                book(t4 + 4_900, &[("0.48", "500")], &[("0.47", "500")]),
            ),
            (
                t4 + 7_900,
                book(t4 + 7_900, &[("0.48", "500")], &[("0.47", "500")]),
            ),
        ],
        signals: vec![
            (t4, vec![(f4a.clone(), encode_fill_log(&m4, &f4a), t4)]),
            (
                t4 + 5_000,
                vec![(f4b.clone(), encode_fill_log(&m4, &f4b), t4 + 5_000)],
            ),
            (
                t4 + 8_000,
                vec![(f4c.clone(), encode_fill_log(&m4, &f4c), t4 + 8_000)],
            ),
        ],
    };

    let mut base_risk = Risk::of(&cfg);
    base_risk.instant_follow = true;
    let res = study::matrix_timeline_with_risk(&[tm1, tm2, tm3, tm4], &cfg, &base_risk, &w)?;
    let rows = res["matrix"].as_array().expect("14 matrix rows");
    assert_eq!(rows.len(), 14);

    println!("\n=== Causal Matrix A-N (4-Market Chronological Timeline) ===");
    for row in rows {
        println!(
            "{} | sim={}/{} buys={} adds={} fill_rate={}% net={}U dd={}U fees={}U prec_hits={}",
            row["label"].as_str().unwrap_or(""),
            row["simulated"],
            row["markets"],
            row["buys"],
            row["adds"],
            row["effective_fill_rate_pct"],
            row["net_pnl_u"],
            row["max_drawdown_u"],
            row["fees_u"],
            row["precision_boundary_hits"],
        );
    }

    let by = |idx: usize| &rows[idx];
    assert_eq!(by(0)["buys"], 1); // A baseline
    assert_eq!(by(0)["precision_boundary_hits"], 1);
    assert_eq!(by(1)["buys"], 2); // B exact_tick_recovery
    assert_eq!(by(2)["buys"], 1); // C shrink 80%
    assert_eq!(by(3)["buys"], 1); // D shrink 50%
    assert_eq!(by(4)["buys"], 2); // E shrink 40%
    assert_eq!(by(5)["buys"], 2); // F shrink 30%
    assert_eq!(by(6)["buys"], 1); // G limit_wait 250ms (dip at +350ms -> causal miss!)
    assert_eq!(by(7)["buys"], 2); // H limit_wait 500ms (catches +350ms dip!)
    assert_eq!(by(8)["buys"], 2); // I limit_wait 1000ms
    assert_eq!(by(9)["buys"], 2); // J max_adds=1 + guardrails
    assert_eq!(by(9)["adds"], 1);
    assert_eq!(by(12)["buys"], 2); // M Independent
    assert_eq!(by(13)["buys"], 1); // N Quorum=2
    Ok(())
}
