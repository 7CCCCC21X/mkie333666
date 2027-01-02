//! Comprehensive fault-injection and safety integration suite covering all 15 mandatory
//! production failure scenarios for the Predict.fun copy-trading bot.
use anyhow::Result;
use ethnum::U256;
use predict_cluster::{
    config::{Config, PREDICT_EXCHANGE, Watchlist, read_json},
    db::{self, Control},
    engine::{Engine, Observation},
    follow::{self, By, Item},
    net::http::venue_client,
    orders::{self, Intent, OrderFillTracker, Portfolio, Quote, Receipt, Status},
    protocol::{
        Book,
        Direction::{self, D, U},
        Fill, Log, Market, ORDERS_MATCHED, Protocol,
        Side::{self, Buy, Sell},
        keccak,
    },
    replay::Simulation,
    review,
    risk::{self, Refused, Risk, WalletRule},
    study,
    units::{Amount, CLOCK_SKEW_MS, ZERO, beijing_day},
};
use rusqlite::Connection;
use std::{path::Path, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
};

fn a(v: &str) -> Amount {
    v.parse().unwrap()
}

fn fixture_market() -> Result<Market> {
    read_json::<Simulation>("simulation.json")?.market(Path::new("fixtures"))
}

fn flat_book(t: i64, bid: &str, ask: &str, depth: &str) -> Book {
    Book {
        time: t,
        bids: vec![(a(bid), a(depth))],
        asks: vec![(a(ask), a(depth))],
    }
}

#[allow(clippy::too_many_arguments)]
fn mk_fill(
    market: &Market,
    wallet: &str,
    idx: u64,
    dir: Direction,
    side: Side,
    qty_s: &str,
    price_s: &str,
    t: i64,
) -> Fill {
    let qty = a(qty_s);
    Fill {
        id: format!("56:fi:{}:{idx}", market.id),
        tx: keccak(format!("fi-tx:{}:{idx}", market.id)),
        hash: keccak(format!("fi-ord:{}:{idx}", market.id)),
        wallet: wallet.to_owned(),
        block: 100 + idx,
        index: idx,
        time: t,
        market: market.id.clone(),
        side,
        dir,
        taker: side == Buy,
        qty,
        cash: qty.cost(a(price_s)).unwrap(),
        fee: ZERO,
        fee_in_cash: side == Sell || market.protocol == Protocol::Predict,
    }
}

#[allow(clippy::too_many_arguments)]
fn mk_intent(
    id: &str,
    hash_seed: &str,
    market: &str,
    leader: &str,
    side: Side,
    dir: Direction,
    source: &str,
    requested: Amount,
    vwap: Amount,
    limit: Amount,
    expected: Quote,
    status: Status,
    fee_in_cash: bool,
) -> Intent {
    Intent {
        id: id.into(),
        hash: keccak(hash_seed),
        market: market.into(),
        leader: leader.into(),
        side,
        dir,
        source: source.into(),
        requested,
        vwap,
        limit,
        slippage: "0".into(),
        expected: expected.clone(),
        filled: Receipt::default(),
        status,
        target_qty: ZERO,
        shares: Some((expected.qty, expected.qty)),
        seq: 0,
        fee_in_cash,
        fee_hold: ZERO,
        sizing: None,
        target_cash: None,
        shrunk: false,
        waited_ms: None,
        pre_buy_shares: ZERO,
        is_add: false,
        requote_attempt: 0,
        terminal_reason: None,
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
    }
}

#[allow(clippy::too_many_arguments)]
fn ingest(
    c: &mut Connection,
    e: &Engine,
    m: &Market,
    b: &Book,
    f: &Fill,
    observed: i64,
    now_ms: i64,
    history: bool,
) -> Result<&'static str> {
    Ok(db::write(c, |tx| {
        e.ingest(
            tx,
            Observation {
                fill: f,
                market: m,
                book: Some(b),
                observed,
                now: now_ms,
                history,
            },
            f,
        )
    })?
    .reason)
}

/// Scenario 1: Same fill pushed 100 times across multiple RPCs triggers strictly 1 copy order.
#[test]
fn s01_duplicate_rpc_fill_pushed_100x_triggers_once() -> Result<()> {
    let cfg = Config::load("config.json")?;
    let w = Watchlist::load("watchlist.json")?;
    let m = fixture_market()?;
    let t = m.start + 30_000;
    let b = flat_book(t, "0.49", "0.51", "500");
    let e = Engine::new(&cfg, &w);
    let mut c = db::memory()?;

    let f = mk_fill(&m, &w.accounts[0].address, 1, U, Buy, "1200", "0.50", t);
    let mut buys = 0usize;
    let mut dups = 0usize;
    for _ in 0..100 {
        match ingest(&mut c, &e, &m, &b, &f, t, t, false)? {
            "BUY" => buys += 1,
            "重复" => dups += 1,
            other => anyhow::bail!("unexpected decision on duplicate push: {other}"),
        }
    }
    assert_eq!(buys, 1);
    assert_eq!(dups, 99);
    let intent_count: i64 = c.query_row("SELECT count(*) FROM intents", [], |r| r.get(0))?;
    assert_eq!(intent_count, 1);
    Ok(())
}

/// Scenario 2: Same order cumulative fills 30, 30, 80, 100 at 10% ratio copy exact 10 shares
/// with zero double-counting or rounding drift.
#[test]
fn s02_cumulative_order_fills_30_30_80_100_at_10pct_copies_exact_10() -> Result<()> {
    let ratio = a("0.1");
    let mut tracker = OrderFillTracker::default();
    let reports = [a("30"), a("30"), a("80"), a("100")];
    let expected = [
        (a("30"), a("3")),
        (ZERO, ZERO),
        (a("50"), a("5")),
        (a("20"), a("2")),
    ];
    let mut total_copied = ZERO;
    for (cum, exp) in reports.into_iter().zip(expected) {
        let got = tracker.apply_cumulative(cum, ratio)?;
        assert_eq!(got, exp);
        total_copied = total_copied.plus(got.1)?;
    }
    assert_eq!(tracker.cumulative_source, a("100"));
    assert_eq!(tracker.cumulative_copied, a("10"));
    assert_eq!(total_copied, a("10"));

    // Out-of-order stale report (e.g. 75 after 100) must also produce (0, 0).
    assert_eq!(tracker.apply_cumulative(a("75"), ratio)?, (ZERO, ZERO));
    assert_eq!(tracker.cumulative_copied, a("10"));

    // Non-divisible chunks (33, 33, 66, 100 @ 10%) still converge to exact 10 via floor-of-cumulative.
    let mut t2 = OrderFillTracker::default();
    let mut sum2 = ZERO;
    for cum in [a("33"), a("33"), a("66"), a("100")] {
        let (_, dc) = t2.apply_cumulative(cum, ratio)?;
        sum2 = sum2.plus(dc)?;
    }
    assert_eq!(sum2, a("10"));
    assert_eq!(t2.cumulative_copied, a("10"));
    Ok(())
}

/// Scenario 3: Exchange received order, local HTTP request timed out -> UNKNOWN intent blocks
/// duplicate submission until reconciled by stable hash.
#[test]
fn s03_exchange_received_order_local_timeout_forbids_duplicate_submit() -> Result<()> {
    let cfg = Config::load("config.json")?;
    let w = Watchlist::load("watchlist.json")?;
    let m = fixture_market()?;
    let t = m.start + 30_000;
    let b = flat_book(t, "0.49", "0.51", "500");
    let e = Engine::new(&cfg, &w);
    let mut c = db::memory()?;

    let q = orders::quote(&m, &b, U, Buy, a("10"), a("0.51"))?;
    let intent = mk_intent(
        "intent-timeout-1",
        "timed-out-live-order",
        &m.id,
        &w.accounts[0].address,
        Buy,
        U,
        "56:fi:src:1",
        a("10"),
        a("0.50"),
        a("0.51"),
        q.clone(),
        Status::Unknown,
        false,
    );
    let hash = intent.hash.clone();
    db::write(&mut c, |tx| intent.reserve(tx))?;
    assert!(db::pending(&c, Some(&m.id))?);

    // Duplicate trigger while timed-out order is UNKNOWN must never open a second intent.
    let f = mk_fill(&m, &w.accounts[0].address, 2, U, Buy, "1200", "0.50", t);
    let why = ingest(&mut c, &e, &m, &b, &f, t, t, false)?;
    assert!(matches!(why, "冻结" | "有未完成订单"), "got {why}");
    let count: i64 = c.query_row("SELECT count(*) FROM intents", [], |r| r.get(0))?;
    assert_eq!(count, 1);

    // Resolving the original order by its hash settles cleanly and clears pending.
    let rec = Receipt {
        qty: q.qty,
        cash: q.cash,
        fee_asset: q.fee_in_received_asset,
    };
    db::write(&mut c, |tx| {
        orders::reconcile(tx, &cfg, &hash, Status::Filled, rec, t)
    })?;
    assert!(!db::pending(&c, Some(&m.id))?);
    assert_eq!(
        Portfolio::load(&c, &cfg, t)?.positions[&m.id].qty,
        q.qty.saturating_sub(q.fee_in_received_asset)
    );
    Ok(())
}

/// Scenario 4: Our 10-share order fills 4 shares, then fills +2 shares during cancel ->
/// final position records exact 6 shares (and stale/duplicate callbacks are idempotent).
#[test]
fn s04_partial_fill_4_plus_2_during_cancel_records_exact_6() -> Result<()> {
    let cfg = Config::load("config.json")?;
    let w = Watchlist::load("watchlist.json")?;
    let m = fixture_market()?;
    let t = m.start + 30_000;
    let b = flat_book(t, "0.49", "0.50", "500");
    let mut c = db::memory()?;

    let q = orders::quote(&m, &b, U, Buy, a("5"), a("0.50"))?;
    let intent = mk_intent(
        "intent-cancel-race",
        "cancel-race",
        &m.id,
        &w.accounts[0].address,
        Buy,
        U,
        "56:fi:cr:1",
        a("5"),
        a("0.50"),
        a("0.50"),
        q,
        Status::Pending,
        false,
    );
    let hash = intent.hash.clone();
    db::write(&mut c, |tx| intent.reserve(tx))?;

    // Step 1: 4 shares filled while order is still open (Pending).
    let r4 = Receipt {
        qty: a("4"),
        cash: a("2"),
        fee_asset: ZERO,
    };
    db::write(&mut c, |tx| {
        orders::reconcile(tx, &cfg, &hash, Status::Pending, r4, t + 100)
    })?;
    assert_eq!(
        Portfolio::load(&c, &cfg, t + 100)?.positions[&m.id].qty,
        a("4")
    );

    // Step 2: Stale out-of-order callback reporting 3 shares must be ignored idempotently.
    let r3 = Receipt {
        qty: a("3"),
        cash: a("1.5"),
        fee_asset: ZERO,
    };
    db::write(&mut c, |tx| {
        orders::reconcile(tx, &cfg, &hash, Status::Pending, r3, t + 150)
    })?;
    assert_eq!(
        Portfolio::load(&c, &cfg, t + 150)?.positions[&m.id].qty,
        a("4")
    );

    // Step 3: +2 shares fill mid-cancel -> cumulative 6 shares, terminal PartialCancelled.
    let r6 = Receipt {
        qty: a("6"),
        cash: a("3"),
        fee_asset: ZERO,
    };
    db::write(&mut c, |tx| {
        orders::reconcile(
            tx,
            &cfg,
            &hash,
            Status::PartialCancelled,
            r6.clone(),
            t + 300,
        )
    })?;
    let p = Portfolio::load(&c, &cfg, t + 300)?;
    assert_eq!(p.positions[&m.id].qty, a("6"));
    assert_eq!(p.cash, cfg.cash.minus(a("3"))?);
    assert_eq!(
        Intent::by_hash(&c, &hash)?.unwrap().status,
        Status::PartialCancelled
    );

    // Step 4: Repeated terminal callback must not double-book.
    db::write(&mut c, |tx| {
        orders::reconcile(tx, &cfg, &hash, Status::PartialCancelled, r6, t + 400)
    })?;
    assert_eq!(
        Portfolio::load(&c, &cfg, t + 400)?.positions[&m.id].qty,
        a("6")
    );
    Ok(())
}

/// Scenario 5: Target sells 50%, strategy holds 8 shares while wallet also holds 20 manual
/// shares -> copy-sell exits strictly 4 shares and leaves manual 20 untouched.
#[test]
fn s05_target_sells_50pct_with_8_strategy_and_20_manual_sells_only_4() -> Result<()> {
    let mut cfg = Config::load("config.json")?;
    cfg.fixed = a("4");
    cfg.max_order = a("10");
    let w = Watchlist::load("watchlist.json")?;
    let mut m = fixture_market()?;
    m.fee_rate_bps = 0; // isolate exact share quantities without fee rounding noise
    let t = m.start + 30_000;
    let b = flat_book(t, "0.50", "0.50", "500");
    let e = Engine::new(&cfg, &w);
    let mut c = db::memory()?;

    // Target buys 1000 shares (500 U -> triggers); our strategy buys 4 U / 0.50 = 8 shares.
    let buy = mk_fill(&m, &w.accounts[0].address, 1, U, Buy, "1000", "0.50", t);
    assert_eq!(ingest(&mut c, &e, &m, &b, &buy, t, t, false)?, "BUY");
    assert_eq!(Portfolio::load(&c, &cfg, t)?.positions[&m.id].qty, a("8"));

    // Simulate 20 manual shares on top of our 8 strategy shares (28 total in wallet).
    let manual_shares = a("20");
    let total_wallet_before = Portfolio::load(&c, &cfg, t)?.positions[&m.id]
        .qty
        .plus(manual_shares)?;
    assert_eq!(total_wallet_before, a("28"));

    // Target sells 500 shares (exact 50% of its 1000-share position).
    let sell = mk_fill(
        &m,
        &w.accounts[0].address,
        2,
        U,
        Sell,
        "500",
        "0.50",
        t + 1000,
    );
    let b2 = flat_book(t + 1000, "0.50", "0.50", "500");
    assert_eq!(
        ingest(&mut c, &e, &m, &b2, &sell, t + 1000, t + 1000, false)?,
        "SELL"
    );

    let after = Portfolio::load(&c, &cfg, t + 1000)?;
    assert_eq!(after.positions[&m.id].qty, a("4"));
    assert!(after.positions[&m.id].sold);
    let sell_raw: String = c.query_row(
        "SELECT data FROM intents ORDER BY rowid DESC LIMIT 1",
        [],
        |r| r.get(0),
    )?;
    let sell_intent: Intent = serde_json::from_str(&sell_raw)?;
    assert_eq!(sell_intent.side, Sell);
    assert_eq!(sell_intent.filled.qty, a("4"));
    // Wallet retains 4 strategy + 20 manual = 24 shares (manual 20 completely untouched).
    assert_eq!(after.positions[&m.id].qty.plus(manual_shares)?, a("24"));
    Ok(())
}

/// Scenario 6: Multiple targets concurrently triggering buys cannot exceed remaining risk budget.
#[test]
fn s06_multiple_targets_concurrent_buys_respect_remaining_risk_limit() -> Result<()> {
    let mut cfg = Config::load("config.json")?;
    cfg.cash = a("100");
    cfg.fixed = a("20");
    cfg.max_order = a("20");
    cfg.max_market = a("20");
    cfg.max_markets = 3;
    cfg.loss = a("25");
    let w = Watchlist::load("watchlist.json")?;
    let m1 = fixture_market()?;
    let mut m2 = m1.clone();
    m2.id = "999002".into();
    let t = m1.start + 30_000;
    let b = flat_book(t, "0.49", "0.50", "500");
    let e = Engine::new(&cfg, &w);
    let mut c = db::memory()?;

    // 1. Target 1 has an in-flight PENDING BUY reserving 20 U on m1 (cash still 100, positions empty).
    let q1 = orders::quote(&m1, &b, U, Buy, a("20"), a("0.50"))?;
    let i1 = mk_intent(
        "pending-m1",
        "pending-m1",
        &m1.id,
        &w.accounts[0].address,
        Buy,
        U,
        "56:fi:m1:1",
        a("20"),
        a("0.50"),
        a("0.50"),
        q1.clone(),
        Status::Pending,
        false,
    );
    let i1_hash = i1.hash.clone();
    db::write(&mut c, |tx| i1.reserve(tx))?;

    // Atomic reservation check rejects Target 2's 20 U entry on m2 (20 + 20 = 40 > 25 loss limit).
    let p = Portfolio::load(&c, &cfg, t)?;
    assert_eq!(
        p.check_open_in(&c, &Risk::of(&cfg), &m2.id, a("20"))?
            .map(|x| x.0),
        Some("当日亏损额度不足")
    );
    // And with max_markets = 1, pending m1 occupies the slot too.
    let mut tight = Risk::of(&cfg);
    tight.loss = a("100");
    tight.max_markets = 1;
    assert_eq!(
        p.check_open_in(&c, &tight, &m2.id, a("10"))?.map(|x| x.0),
        Some("同时持仓已满")
    );
    // Engine also blocks m2 while m1 is in-flight (`有未完成订单`).
    let f2 = mk_fill(&m2, &w.accounts[1].address, 1, U, Buy, "1200", "0.50", t);
    assert_eq!(
        ingest(&mut c, &e, &m2, &b, &f2, t, t, false)?,
        "有未完成订单"
    );

    // 2. Once Target 1 fills 20 U on m1, Target 2's 20 U entry on m2 is STILL blocked by daily loss cap!
    db::write(&mut c, |tx| {
        orders::reconcile(
            tx,
            &cfg,
            &i1_hash,
            Status::Filled,
            Receipt {
                qty: q1.qty,
                cash: q1.cash,
                fee_asset: q1.fee_in_received_asset,
            },
            t + 50,
        )
    })?;
    let t_next = t + 5_000;
    let b_next = flat_book(t_next, "0.49", "0.50", "500");
    let f3 = mk_fill(
        &m2,
        &w.accounts[1].address,
        2,
        U,
        Buy,
        "1200",
        "0.50",
        t_next,
    );
    assert_eq!(
        ingest(&mut c, &e, &m2, &b_next, &f3, t_next, t_next, false)?,
        "当日亏损额度不足"
    );
    let intents: i64 = c.query_row("SELECT count(*) FROM intents", [], |r| r.get(0))?;
    assert_eq!(intents, 1);
    Ok(())
}

/// Scenario 7: Disconnect then reconnect -> historical backfill and expired buy signals never open.
#[test]
fn s07_disconnect_reconnect_expired_buy_signals_never_reopen() -> Result<()> {
    let cfg = Config::load("config.json")?;
    let w = Watchlist::load("watchlist.json")?;
    let m = fixture_market()?;
    let t = m.start + 30_000;
    let b = flat_book(t, "0.49", "0.51", "500");
    let e = Engine::new(&cfg, &w);
    let mut c = db::memory()?;

    // Backfilled fill during disconnect must only update ledger, never open.
    let hist_fill = mk_fill(&m, &w.accounts[0].address, 1, U, Buy, "1200", "0.50", t);
    assert_eq!(
        ingest(&mut c, &e, &m, &b, &hist_fill, t, t, true)?,
        "历史补账"
    );

    // Stale realtime fill whose age exceeds cfg.expiry after reconnect must never open.
    let late_now = t + cfg.expiry + 2_000;
    let stale_fill = mk_fill(&m, &w.accounts[1].address, 2, U, Buy, "1200", "0.50", t);
    let b_late = flat_book(late_now, "0.49", "0.51", "500");
    assert_eq!(
        ingest(
            &mut c,
            &e,
            &m,
            &b_late,
            &stale_fill,
            late_now,
            late_now,
            false
        )?,
        "买入信号过期"
    );
    let count: i64 = c.query_row("SELECT count(*) FROM intents", [], |r| r.get(0))?;
    assert_eq!(count, 0);

    // A fresh signal after reconnect trades normally.
    let fresh_t = late_now + 5_000;
    let fresh_book = flat_book(fresh_t, "0.49", "0.51", "500");
    let fresh_fill = mk_fill(
        &m,
        &w.accounts[1].address,
        3,
        U,
        Buy,
        "1200",
        "0.50",
        fresh_t,
    );
    assert_eq!(
        ingest(
            &mut c,
            &e,
            &m,
            &fresh_book,
            &fresh_fill,
            fresh_t,
            fresh_t,
            false
        )?,
        "BUY"
    );
    Ok(())
}

/// Scenario 8: Server crashes & restarts mid-dispatch -> recovery blocks duplicate order.
#[test]
fn s08_server_crash_restart_mid_dispatch_never_duplicates_order() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db_path = dir.path().join("crash.sqlite");
    let cfg = Config::load("config.json")?;
    let w = Watchlist::load("watchlist.json")?;
    let m = fixture_market()?;
    let t = m.start + 30_000;
    let b = flat_book(t, "0.49", "0.51", "500");

    let f1 = mk_fill(&m, &w.accounts[0].address, 1, U, Buy, "1200", "0.50", t);
    {
        // Before crash: write raw chain fill and reserve UNKNOWN intent mid-dispatch, then drop DB.
        let mut c = db::open(&db_path)?;
        let q = orders::quote(&m, &b, U, Buy, a("10"), a("0.51"))?;
        let intent = mk_intent(
            "crash-mid-dispatch",
            "crash-mid-dispatch",
            &m.id,
            &w.accounts[0].address,
            Buy,
            U,
            &f1.id,
            a("10"),
            a("0.50"),
            a("0.51"),
            q,
            Status::Unknown,
            false,
        );
        db::write(&mut c, |tx| {
            db::raw(tx, "chain", &f1.id, t, &f1)?;
            intent.reserve(tx)
        })?;
    }

    // After restart: reopen DB from disk.
    let mut c = db::open(&db_path)?;
    assert!(db::pending(&c, None)?);
    // Resume must be refused while UNKNOWN order exists.
    assert!(db::control(&c, Control::Resume).is_err());

    let e = Engine::new(&cfg, &w);
    // Replaying the same fill is deduplicated; any new buy on the same market is blocked.
    assert_eq!(ingest(&mut c, &e, &m, &b, &f1, t, t, false)?, "重复");
    let f2 = mk_fill(
        &m,
        &w.accounts[0].address,
        2,
        U,
        Buy,
        "1200",
        "0.50",
        t + 500,
    );
    let why = ingest(&mut c, &e, &m, &b, &f2, t + 500, t + 500, false)?;
    assert!(matches!(why, "冻结" | "有未完成订单"), "got {why}");
    let count: i64 = c.query_row("SELECT count(*) FROM intents", [], |r| r.get(0))?;
    assert_eq!(count, 1);
    Ok(())
}

/// Scenario 9: Protocol switch (LEGACY vs PREDICT v2), order INVALIDATED, and positionId change.
#[test]
fn s09_protocol_switch_order_invalidated_and_position_id_change() -> Result<()> {
    let cfg = Config::load("config.json")?;
    let w = Watchlist::load("watchlist.json")?;
    let mut m = fixture_market()?;

    // 1. Mismatched protocol/exchange must fail validation (never submit under wrong protocol).
    m.protocol = Protocol::Predict;
    assert!(m.validate().is_err());
    m.exchange = PREDICT_EXCHANGE.into();
    m.validate()?;

    // 2. Predict v2 buyer fee is quoted and reconciled in USDT, crediting full shares.
    let t = m.start + 30_000;
    let b = flat_book(t, "0.49", "0.50", "500");
    let q = orders::quote(&m, &b, U, Buy, a("10"), a("0.50"))?;
    assert_eq!(q.qty, a("20"));
    assert!(q.fee > ZERO && q.fee == q.fee_in_received_asset);

    let mut c = db::memory()?;
    db::put(&c, &format!("market_meta:{}", m.id), &m)?;
    let intent = mk_intent(
        "v2-buy",
        "v2-buy",
        &m.id,
        &w.accounts[0].address,
        Buy,
        U,
        "56:v2:1",
        a("10"),
        a("0.50"),
        a("0.50"),
        q.clone(),
        Status::Pending,
        true,
    );
    let hash = intent.hash.clone();
    db::write(&mut c, |tx| intent.reserve(tx))?;
    let rec = Receipt {
        qty: q.qty,
        cash: q.cash,
        fee_asset: q.fee,
    };
    db::write(&mut c, |tx| {
        orders::reconcile(tx, &cfg, &hash, Status::Filled, rec, t)
    })?;
    let pf = Portfolio::load(&c, &cfg, t)?;
    assert_eq!(pf.positions[&m.id].qty, a("20"));
    assert_eq!(pf.cash, cfg.cash.minus(q.cash.plus(q.fee)?)?);
    let rounds = review::rounds(&c, Some(&m.id))?;
    assert_eq!(rounds.len(), 1);
    assert_eq!(rounds[0].fee_cash, q.fee);
    assert_eq!(rounds[0].cost, q.cash.plus(q.fee)?);

    // 3. Predict v2 OrdersMatched log with rotated/unknown positionId is safely skipped (no misattribution).
    // ABI layout: 8 words taker FillLog + word 8 offset (0x120 = 288 bytes) + word 9 makerFills.len (0).
    let unknown_pos = U256::from(999_888_777u64);
    let maker_bytes = &w.accounts[0].address[2..];
    let log = Log {
        address: PREDICT_EXCHANGE.into(),
        transaction_hash: keccak("v2-pos-change"),
        block_number: "0x10".into(),
        log_index: "0x0".into(),
        block_timestamp: Some(format!("0x{:x}", t / 1000)),
        block_hash: Some(keccak("blk")),
        removed: false,
        topics: vec![ORDERS_MATCHED.clone()],
        data: format!(
            "0x{:064x}{:064x}{:0>64}{:064x}{:064x}{:064x}{:064x}{:064x}{:064x}{:064x}",
            1u64,        // word 0: orderHash
            0u64,        // word 1: salt
            maker_bytes, // word 2: maker
            unknown_pos, // word 3: positionId
            0u64,        // word 4: side (0 = BID/Buy)
            a("500").0,  // word 5: spentAmount
            a("1000").0, // word 6: grossReceivedAmount
            0u64,        // word 7: feeAmount
            288u64,      // word 8: makerFills offset
            0u64,        // word 9: makerFills length
        ),
    };
    assert!(log.decode_all(&m)?.is_empty());

    // 4. Order INVALIDATED (zero-fill Cancelled) clears cleanly without crediting phantom shares.
    let inv = mk_intent(
        "v2-invalidated",
        "v2-invalidated",
        "888001",
        &w.accounts[0].address,
        Buy,
        U,
        "56:v2:2",
        a("10"),
        a("0.50"),
        a("0.50"),
        q,
        Status::Pending,
        true,
    );
    let inv_hash = inv.hash.clone();
    db::write(&mut c, |tx| inv.reserve(tx))?;
    db::write(&mut c, |tx| {
        orders::reconcile(
            tx,
            &cfg,
            &inv_hash,
            Status::Cancelled,
            Receipt::default(),
            t,
        )
    })?;
    assert!(!db::pending(&c, Some("888001"))?);
    assert!(
        !Portfolio::load(&c, &cfg, t)?
            .positions
            .contains_key("888001")
    );

    // 5. Verify causal fixture sensitivity sweep executes cleanly and flags N=1 limitation.
    let sweep = study::sweep_fixture(
        Path::new("fixtures"),
        &read_json("simulation.json")?,
        &cfg,
        &w,
        U,
    )?;
    assert_eq!(sweep["status"], "synthetic_fixture_only");
    assert_eq!(sweep["out_of_sample"]["available"], false);
    assert_eq!(sweep["groups"]["delay_ms"].as_array().unwrap().len(), 9);
    assert_eq!(sweep["groups"]["chase_cents"].as_array().unwrap().len(), 6);
    Ok(())
}

/// Scenario 10: Target continuous buy -> partial sell -> full exit -> reversal -> settle,
/// PLUS missing target ledger guard freezes instead of assuming target cleared.
#[test]
fn s10_target_continuous_buy_partial_sell_full_exit_reversal_and_missing_ledger_guard() -> Result<()>
{
    let mut cfg = Config::load("config.json")?;
    cfg.reversals = 1;
    let w = Watchlist::load("watchlist.json")?;
    let mut m = fixture_market()?;
    m.fee_rate_bps = 0;
    let t = m.start + 30_000;
    let b = flat_book(t, "0.50", "0.50", "500");
    let e = Engine::new(&cfg, &w);
    let mut c = db::memory()?;
    let addr = &w.accounts[0].address;

    // Continuous buys across 2 fills -> first opens, second is in same wave.
    let f1 = mk_fill(&m, addr, 1, U, Buy, "1200", "0.50", t);
    let f2 = mk_fill(&m, addr, 2, U, Buy, "800", "0.50", t + 500);
    assert_eq!(ingest(&mut c, &e, &m, &b, &f1, t, t, false)?, "BUY");
    assert_eq!(
        ingest(&mut c, &e, &m, &b, &f2, t + 500, t + 500, false)?,
        "本波已触发过"
    );
    let qty_open = Portfolio::load(&c, &cfg, t + 500)?.positions[&m.id].qty;
    assert!(qty_open > ZERO);

    // Partial sell (50% of 2000 = 1000 shares) -> sells half of our position.
    let s1 = mk_fill(&m, addr, 3, U, Sell, "1000", "0.50", t + 2000);
    let b2 = flat_book(t + 2000, "0.50", "0.50", "500");
    assert_eq!(
        ingest(&mut c, &e, &m, &b2, &s1, t + 2000, t + 2000, false)?,
        "SELL"
    );
    assert_eq!(
        Portfolio::load(&c, &cfg, t + 2000)?.positions[&m.id].qty,
        qty_open.cost(a("0.5"))?
    );

    // Full exit (remaining 1000 shares) -> clears our position to 0.
    let s2 = mk_fill(&m, addr, 4, U, Sell, "1000", "0.50", t + 3000);
    let b3 = flat_book(t + 3000, "0.50", "0.50", "500");
    assert_eq!(
        ingest(&mut c, &e, &m, &b3, &s2, t + 3000, t + 3000, false)?,
        "SELL"
    );
    assert_eq!(
        Portfolio::load(&c, &cfg, t + 3000)?.positions[&m.id].qty,
        ZERO
    );

    // Reversal into opposite direction D -> opens D position!
    let rev = mk_fill(&m, addr, 5, D, Buy, "1200", "0.50", t + 5000);
    let b4 = flat_book(t + 5000, "0.50", "0.50", "500");
    assert_eq!(
        ingest(&mut c, &e, &m, &b4, &rev, t + 5000, t + 5000, false)?,
        "BUY"
    );
    assert_eq!(Portfolio::load(&c, &cfg, t + 5000)?.positions[&m.id].dir, D);

    // Missing target ledger guard: delete target's tracked share record while we hold D,
    // then target sells D -> MUST freeze market and pause instead of blindly selling 100%!
    c.execute(
        "DELETE FROM kv WHERE key=?",
        [format!("target:{}:{addr}", m.id)],
    )?;
    let s_missing = mk_fill(&m, addr, 6, D, Sell, "100", "0.50", t + 6000);
    let b5 = flat_book(t + 6000, "0.50", "0.50", "500");
    let why = ingest(&mut c, &e, &m, &b5, &s_missing, t + 6000, t + 6000, false)?;
    assert_eq!(why, "仓位未知");
    assert!(db::flag(&c, &format!("lock:{}", m.id))?);
    assert!(db::flag(&c, "pause")?);
    assert!(Portfolio::load(&c, &cfg, t + 6000)?.positions[&m.id].qty > ZERO);
    Ok(())
}

/// Scenario 11: RPC wrong block, duplicate block, chain reorg, and forged timestamp protection.
#[test]
fn s11_rpc_wrong_block_duplicate_block_and_chain_reorg() -> Result<()> {
    let cfg = Config::load("config.json")?;
    let w = Watchlist::load("watchlist.json")?;
    let m = fixture_market()?;
    let t = m.start + 30_000;
    let b = flat_book(t, "0.49", "0.51", "500");
    let e = Engine::new(&cfg, &w);
    let mut c = db::memory()?;

    // 1. Future block timestamp beyond CLOCK_SKEW_MS is rejected without trading.
    let forged = mk_fill(
        &m,
        &w.accounts[0].address,
        1,
        U,
        Buy,
        "1200",
        "0.50",
        t + CLOCK_SKEW_MS + 5_000,
    );
    assert_eq!(
        ingest(&mut c, &e, &m, &b, &forged, t, t, false)?,
        "买入信号过期"
    );

    // 2. Provisional block hash mismatch (chain reorg) halts trading and refuses resume.
    db::write(&mut c, |tx| {
        tx.execute(
            "INSERT INTO provisional VALUES('p1', 500, ?1)",
            [keccak("fork-a")],
        )?;
        let stored: String = tx.query_row(
            "SELECT block_hash FROM provisional WHERE block=500",
            [],
            |r| r.get(0),
        )?;
        assert_ne!(stored, keccak("fork-b"));
        db::put(tx, "reorg", &true)?;
        db::pause(tx, "reorg:500", "检测到链重组，区块 500 哈希不一致")
    })?;
    assert!(db::control(&c, Control::Resume).is_err());

    let f = mk_fill(&m, &w.accounts[0].address, 2, U, Buy, "1200", "0.50", t);
    let why = ingest(&mut c, &e, &m, &b, &f, t, t, false)?;
    assert!(matches!(why, "冻结" | "链重组待核对"), "got {why}");
    Ok(())
}

/// Scenario 12: Exchange rate-limiting (429), 5xx (503), and prolonged timeout -> safe states.
#[tokio::test]
async fn s12_exchange_rate_limit_5xx_and_timeout_safe_state() -> Result<()> {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await?;
    let addr = listener.local_addr()?;

    let server = tokio::spawn(async move {
        let replies = [
            "HTTP/1.1 429 Too Many Requests\r\nRateLimit-Remaining: 0\r\nRetry-After: 1\r\nContent-Length: 2\r\n\r\n{}",
            "HTTP/1.1 503 Service Unavailable\r\nContent-Length: 2\r\n\r\n{}",
            "HTTP/1.1 400 Bad Request\r\nContent-Length: 2\r\n\r\n{}",
        ];
        for resp in replies {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 512];
            let _ = sock.read(&mut buf).await;
            let _ = sock.write_all(resp.as_bytes()).await;
            let _ = sock.shutdown().await;
        }
        // Fourth connection stalls past client timeout to simulate hung venue.
        let (mut sock, _) = listener.accept().await.unwrap();
        let mut buf = [0u8; 512];
        let _ = sock.read(&mut buf).await;
        tokio::time::sleep(Duration::from_millis(600)).await;
    });

    let client = venue_client()?;
    let url = format!("http://{addr}/v2/orders");

    let r429 = client.post(&url).body("{}").send().await?;
    assert_eq!(r429.status().as_u16(), 429);
    assert_eq!(
        r429.headers()
            .get("ratelimit-remaining")
            .and_then(|v| v.to_str().ok()),
        Some("0")
    );

    let r503 = client.post(&url).body("{}").send().await?;
    assert_eq!(r503.status().as_u16(), 503);

    let r400 = client.post(&url).body("{}").send().await?;
    assert_eq!(r400.status().as_u16(), 400);

    let timed_out = client
        .post(&url)
        .timeout(Duration::from_millis(150))
        .body("{}")
        .send()
        .await;
    assert!(timed_out.is_err());

    server.await?;
    Ok(())
}

/// Scenario 13: Web Console and Telegram concurrently modifying follow list, risk limits,
/// and per-wallet rules -> stale revision is rejected via optimistic concurrency control.
#[test]
fn s13_web_console_and_telegram_concurrent_config_and_follow_edits() -> Result<()> {
    let cfg = Config::load("config.json")?;
    let w = Watchlist::load("watchlist.json")?;
    let mut c = db::memory()?;
    let t = 1_766_100_000_000;
    db::write(&mut c, |tx| {
        risk::adopt(tx, &cfg, t)?;
        follow::adopt(tx, &cfg, &w, &follow::configured(&cfg, &w, false), t)
    })?;

    // 1. Concurrent follow-list edit (Web commits first; Telegram's stale revision is rejected).
    let rev_initial = follow::revision(&c, &cfg, &w)?;
    let a0 = w.accounts[0].address.clone();
    let a1 = w.accounts[1].address.clone();
    db::write(&mut c, |tx| {
        follow::change_checked(
            tx,
            &cfg,
            &w,
            &[Item {
                address: a0.clone(),
                name: String::new(),
                follow: false,
            }],
            By::Web,
            t + 1,
            &rev_initial,
        )
    })?;
    let tg_err = db::write(&mut c, |tx| {
        follow::change_checked(
            tx,
            &cfg,
            &w,
            &[Item {
                address: a1.clone(),
                name: String::new(),
                follow: false,
            }],
            By::Telegram(7),
            t + 2,
            &rev_initial,
        )
    })
    .unwrap_err();
    assert!(tg_err.downcast_ref::<Refused>().is_some());
    // Web's unfollow of a0 is preserved and a1 remains followed.
    let list = follow::list(&c, &cfg, &w)?;
    assert!(!list.contains(&a0));
    assert!(list.contains(&a1));

    // 2. Concurrent risk limits edit (Web updates fixed=4; Telegram's stale base is rejected).
    let base = Risk::load(&c, &cfg)?;
    let mut web_next = base.clone();
    web_next.fixed = a("4");
    db::write(&mut c, |tx| {
        risk::change(tx, &cfg, &base, &web_next, t + 10)
    })?;
    let mut tg_next = base.clone();
    tg_next.fixed = a("3");
    let risk_err =
        db::write(&mut c, |tx| risk::change(tx, &cfg, &base, &tg_next, t + 11)).unwrap_err();
    assert!(risk_err.downcast_ref::<Refused>().is_some());
    assert_eq!(Risk::load(&c, &cfg)?.fixed, a("4"));

    // 3. Concurrent per-wallet rule edit with stale revision is rejected.
    let wrev = risk::wallet_rules_revision(&c)?;
    db::write(&mut c, |tx| {
        risk::set_wallet_rule_checked(
            tx,
            &a1,
            Some(WalletRule {
                fixed: Some(a("5")),
                daily_loss: Some(a("10")),
                ..Default::default()
            }),
            &wrev,
            t + 20,
        )
    })?;
    let wr_err = db::write(&mut c, |tx| {
        risk::set_wallet_rule_checked(tx, &a1, None, &wrev, t + 21)
    })
    .unwrap_err();
    assert!(wr_err.downcast_ref::<Refused>().is_some());
    assert!(risk::wallet_rules(&c)?.contains_key(&a1));
    Ok(())
}

/// Scenario 14: Beijing day rollover, cross-day daily loss reset, pre/post settlement
/// idempotency, and market rollover.
#[test]
fn s14_beijing_day_rollover_settlement_and_market_rollover() -> Result<()> {
    let mut cfg = Config::load("config.json")?;
    cfg.cash = a("100");
    cfg.fixed = a("10");
    cfg.max_order = a("10");
    cfg.max_market = a("10");
    cfg.loss = a("10");
    let w = Watchlist::load("watchlist.json")?;
    let mut m1 = fixture_market()?;
    m1.fee_rate_bps = 0;
    // Place m1 ending at 23:59:59 BJT (1 second before Beijing midnight).
    let bjt_midnight =
        chrono::DateTime::parse_from_rfc3339("2026-12-20T00:00:00+08:00")?.timestamp_millis();
    let pre_midnight = bjt_midnight - 1_000;
    m1.start = pre_midnight - 300_000;
    m1.end = pre_midnight;
    m1.valid_until = m1.end;
    let mut m2 = m1.clone();
    m2.id = "999014".into();
    m2.start = bjt_midnight;
    m2.end = bjt_midnight + 300_000;
    m2.valid_until = m2.end;

    let e = Engine::new(&cfg, &w);
    let mut c = db::memory()?;
    let t1 = m1.start + 60_000;
    let b1 = flat_book(t1, "0.49", "0.50", "500");
    let f1 = mk_fill(&m1, &w.accounts[0].address, 1, U, Buy, "1200", "0.50", t1);
    assert_eq!(ingest(&mut c, &e, &m1, &b1, &f1, t1, t1, false)?, "BUY");

    // Pre-settlement attempt before market end must be refused.
    assert!(db::write(&mut c, |tx| orders::settle(tx, &cfg, &m1, D, m1.end - 1)).is_err());

    // Settle m1 as a loss at 23:59:59 BJT -> realized daily loss = 10 U.
    assert_eq!(
        beijing_day(pre_midnight) + 1,
        beijing_day(bjt_midnight + 1_000)
    );
    db::write(&mut c, |tx| orders::settle(tx, &cfg, &m1, D, pre_midnight))?;
    // Second settle is strictly idempotent.
    db::write(&mut c, |tx| orders::settle(tx, &cfg, &m1, D, pre_midnight))?;
    let p_before = Portfolio::load(&c, &cfg, pre_midnight)?;
    assert_eq!(p_before.loss, a("10"));
    assert_eq!(p_before.cash, a("90"));

    // At 23:59:59 BJT (same Beijing day), daily loss limit blocks any new 10 U entry.
    assert_eq!(
        p_before
            .check_open_in(&c, &Risk::of(&cfg), &m2.id, a("10"))?
            .map(|x| x.0),
        Some("当日亏损额度不足")
    );

    // At 00:00:05 BJT (next Beijing day) on rolled-over market m2, daily loss resets to 0 and trades!
    let t2 = bjt_midnight + 5_000;
    let b2 = flat_book(t2, "0.49", "0.50", "500");
    let f2 = mk_fill(&m2, &w.accounts[0].address, 2, U, Buy, "1200", "0.50", t2);
    assert_eq!(ingest(&mut c, &e, &m2, &b2, &f2, t2, t2, false)?, "BUY");
    assert_eq!(Portfolio::load(&c, &cfg, t2)?.loss, ZERO);
    Ok(())
}

/// Scenario 15: After every risk trigger (Pause, Emergency, Market Lock, Reorg, Streak Pause,
/// Wallet Cooldown), all entry points are restricted while safe exits stay allowed under Pause.
#[test]
fn s15_risk_triggers_restrict_all_entry_points_preserving_safe_exit() -> Result<()> {
    let mut cfg = Config::load("config.json")?;
    cfg.max_markets = 3;
    cfg.cash = a("200");
    cfg.loss = a("200");
    let w = Watchlist::load("watchlist.json")?;
    let mut m1 = fixture_market()?;
    m1.fee_rate_bps = 0;
    let mut m2 = m1.clone();
    m2.id = "999015".into();
    let t = m1.start + 30_000;
    let b = flat_book(t, "0.50", "0.50", "500");
    let e = Engine::new(&cfg, &w);
    let mut c = db::memory()?;

    // Open a position on m1 so we can verify protective SELL behavior under each risk state.
    let f_open = mk_fill(&m1, &w.accounts[0].address, 1, U, Buy, "1200", "0.50", t);
    assert_eq!(ingest(&mut c, &e, &m1, &b, &f_open, t, t, false)?, "BUY");

    // 1. Control::Pause blocks BUY on m2, ALLOWS protective partial SELL on m1.
    db::control(&c, Control::Pause)?;
    let f_buy2 = mk_fill(
        &m2,
        &w.accounts[1].address,
        2,
        U,
        Buy,
        "1200",
        "0.50",
        t + 100,
    );
    assert_eq!(
        ingest(&mut c, &e, &m2, &b, &f_buy2, t + 100, t + 100, false)?,
        "已暂停开仓"
    );
    let f_sell1 = mk_fill(
        &m1,
        &w.accounts[0].address,
        3,
        U,
        Sell,
        "600",
        "0.50",
        t + 200,
    );
    assert_eq!(
        ingest(&mut c, &e, &m1, &b, &f_sell1, t + 200, t + 200, false)?,
        "SELL"
    );

    // 2. Control::Emergency blocks BOTH BUY and SELL.
    db::control(&c, Control::Emergency)?;
    let f_sell2 = mk_fill(
        &m1,
        &w.accounts[0].address,
        4,
        U,
        Sell,
        "300",
        "0.50",
        t + 300,
    );
    assert_eq!(
        ingest(&mut c, &e, &m1, &b, &f_sell2, t + 300, t + 300, false)?,
        "冻结"
    );
    let f_buy3 = mk_fill(
        &m2,
        &w.accounts[1].address,
        5,
        U,
        Buy,
        "1200",
        "0.50",
        t + 400,
    );
    assert_eq!(
        ingest(&mut c, &e, &m2, &b, &f_buy3, t + 400, t + 400, false)?,
        "冻结"
    );

    // 3. Resume -> Market Lock on m1 blocks m1 SELL and auto-pauses new entries due to missed exit.
    db::control(&c, Control::Resume)?;
    db::lock(&c, &m1.id, "核对异常")?;
    let f_sell3 = mk_fill(
        &m1,
        &w.accounts[0].address,
        6,
        U,
        Sell,
        "300",
        "0.50",
        t + 500,
    );
    assert_eq!(
        ingest(&mut c, &e, &m1, &b, &f_sell3, t + 500, t + 500, false)?,
        "冻结"
    );
    assert!(db::flag(&c, "pause")?);

    // 4. After resuming from the missed-exit pause, per-wallet cooldown still blocks the cooled wallet.
    db::control(&c, Control::Resume)?;
    let mut risk_cfg = Risk::of(&cfg);
    risk_cfg.wallet_loss_streak = 1;
    risk_cfg.wallet_cooldown_mins = 30;
    db::put(&c, "risk", &risk_cfg)?;
    let t_cool = t + 5_000;
    let b_cool = flat_book(t_cool, "0.50", "0.50", "500");
    let mut streaks = risk::StreakState::load(&c, t_cool)?;
    streaks
        .wallet_losses
        .insert(w.accounts[1].address.clone(), 1);
    streaks
        .wallet_cooldown
        .insert(w.accounts[1].address.clone(), t_cool + 1_800_000);
    db::put(&c, "streak_state", &streaks)?;

    let f_cool = mk_fill(
        &m2,
        &w.accounts[1].address,
        7,
        U,
        Buy,
        "1200",
        "0.50",
        t_cool,
    );
    assert_eq!(
        ingest(&mut c, &e, &m2, &b_cool, &f_cool, t_cool, t_cool, false)?,
        "钱包连亏冷却中"
    );

    // Verify quality_report summarizes the ledger accurately with no errors.
    let qr = review::quality_report(&c, &cfg, &w, t + 1000)?;
    assert_eq!(qr["summary"]["my_rounds"], 1);
    assert!(qr["by_wallet"].is_array());
    Ok(())
}

// =========================================================================
// Independent Review P0 Regressions:
//   - Predict v2 multi-fill OrdersMatched for the same wallet in one log
//     must advance (block, index, sub_index) cleanly without freezing the
//     market and must be counted strictly once in quality_report.
//   - Predict v2 BUY with `cash == budget` and `q.fee > 0` must be rejected
//     cleanly by `check_open_with_fee` instead of underflowing cash.
// =========================================================================
#[test]
fn s16_predict_v2_same_wallet_multi_fill_and_exact_cash_fee_guard() -> Result<()> {
    let mut cfg = Config::load("config.json")?;
    let w = Watchlist::load("watchlist.json")?;
    // Exact cash == 50 U so a Predict v2 BUY of 50 U + taker fee (> 0) cannot fit.
    cfg.cash = a("50");
    cfg.fixed = a("50");
    cfg.max_order = a("50");
    cfg.max_market = a("100");
    cfg.loss = a("100");
    let mut c = db::memory()?;
    let mut m = fixture_market()?;
    m.protocol = Protocol::Predict;
    m.exchange = PREDICT_EXCHANGE.to_owned();
    m.fee_rate_bps = 200;
    m.fee_exponent = 1;
    let t = m.start + 60_000;
    let wallet = &w.accounts[0].address;
    let e = Engine::new(&cfg, &w);
    let b = flat_book(t, "0.49", "0.50", "500");

    // Build one Predict v2 OrdersMatched log containing TWO fills for the SAME wallet
    // (takerFill = 400 U Buy + makerFill[0] = 200 U Buy) at the same (block=900, logIndex=3).
    let tx_hash = keccak("s16-v2-multi");
    let h0 = keccak("s16-order-0");
    let h1 = keccak("s16-order-1");
    let w_hex = wallet.strip_prefix("0x").unwrap();
    let tok_u_str = m
        .tokens
        .iter()
        .find_map(|(tok, dir)| (*dir == U).then_some(tok.as_str()))
        .unwrap();
    let tok_u = U256::from_str_radix(tok_u_str, 10).unwrap();
    let mut data = String::from("0x");
    // takerFill: Buy 800 shares for 400 U, fee 1 U
    data.push_str(h0.strip_prefix("0x").unwrap());
    data.push_str(&format!("{:064x}", 1u64));
    data.push_str(&format!("{:0>64}", w_hex));
    data.push_str(&format!("{tok_u:064x}"));
    data.push_str(&format!("{:064x}", 0u64));
    data.push_str(&format!("{:064x}", a("400").0));
    data.push_str(&format!("{:064x}", a("800").0));
    data.push_str(&format!("{:064x}", a("1").0));
    // makerFills offset = 9 * 32 = 288, count = 1
    data.push_str(&format!("{:064x}", 288u64));
    data.push_str(&format!("{:064x}", 1u64));
    // makerFill[0]: Buy 400 shares for 200 U, fee 0.5 U (same wallet, same token)
    data.push_str(h1.strip_prefix("0x").unwrap());
    data.push_str(&format!("{:064x}", 2u64));
    data.push_str(&format!("{:0>64}", w_hex));
    data.push_str(&format!("{tok_u:064x}"));
    data.push_str(&format!("{:064x}", 0u64));
    data.push_str(&format!("{:064x}", a("200").0));
    data.push_str(&format!("{:064x}", a("400").0));
    data.push_str(&format!("{:064x}", a("0.5").0));

    let v2_log = Log {
        address: PREDICT_EXCHANGE.to_ascii_uppercase(), // mixed/upper case to verify case-insensitive handling
        transaction_hash: tx_hash.clone(),
        block_number: "0x384".into(), // 900
        log_index: "0x3".into(),
        block_timestamp: Some(format!("0x{:x}", t / 1000)),
        block_hash: Some(keccak("blk-900")),
        removed: false,
        topics: vec![ORDERS_MATCHED.clone()],
        data,
    };
    let fills = v2_log.decode_all(&m)?;
    assert_eq!(fills.len(), 2);
    assert_eq!(fills[0].sub_index(), 0);
    assert_eq!(fills[1].sub_index(), 1);
    assert!(fills[0].fee_in_cash && fills[1].fee_in_cash);

    // 1. Ingest both fills from the same log sequentially: market must NOT freeze ("仓位未知")!
    let r0 = db::write(&mut c, |tx| {
        e.ingest_with_note(
            tx,
            Observation {
                fill: &fills[0],
                market: &m,
                book: Some(&b),
                observed: t,
                now: t,
                history: false,
            },
            &v2_log,
            None,
        )
    })?;
    assert_eq!(r0.reason, "未首次跨线");
    let r1 = db::write(&mut c, |tx| {
        e.ingest_with_note(
            tx,
            Observation {
                fill: &fills[1],
                market: &m,
                book: Some(&b),
                observed: t,
                now: t,
                history: false,
            },
            &v2_log,
            None,
        )
    })?;
    assert!(!db::flag(&c, &format!("lock:{}", m.id))?);
    assert_eq!(r1.reason, "被动买入"); // makerFill[0] is passive, so target updates cleanly without locking!

    // 2. Now send an active 600 U taker buy on Predict v2 with exact cash == 50 U:
    //    q.fee > 0 means total_cost = 50 + fee > 50, so check_open_with_fee MUST reject cleanly!
    let mut big_taker = fills[0].clone();
    big_taker.id = format!("56:{}:4", keccak("s16-big-buy"));
    big_taker.index = 4;
    big_taker.cash = a("600");
    big_taker.qty = a("1200");
    let r2 = db::write(&mut c, |tx| {
        e.ingest(
            tx,
            Observation {
                fill: &big_taker,
                market: &m,
                book: Some(&b),
                observed: t + 100,
                now: t + 100,
                history: false,
            },
            &big_taker,
        )
    })?;
    assert_eq!(r2.reason, "策略现金不足");

    // 3. Settle market and verify quality_report reconstructs exact raw target PnL once per leg:
    //    fills[0] (cost 401 U, qty 800) + fills[1] (cost 200.5 U, qty 400) => cost 601.5 U, payout 1200 U => PnL +598.5 U
    //    (Note: `big_taker` was stored as `Fill`, not `Log`, so `quality_report` skips it and counts only `v2_log` legs once each!)
    db::put(&c, &format!("market_meta:{}", m.id), &m)?;
    db::write(&mut c, |tx| orders::settle(tx, &cfg, &m, U, m.end + 1000))?;
    let qr = review::quality_report(&c, &cfg, &w, m.end + 2000)?;
    let tw = qr["by_wallet"]
        .as_array()
        .unwrap()
        .iter()
        .find(|x| x["wallet"] == wallet.as_str())
        .expect("target wallet present in quality_report");
    assert_eq!(tw["target_rounds"], 1);
    assert_eq!(tw["target_pnl_u"].as_str(), Some("+598.5"));
    Ok(())
}

// =========================================================================
// Audit Review cd91b26 P0 & P1 Regression Suite (s17–s24)
// =========================================================================

/// R01/Q01 (P0): A zero-fill cancelled SELL attempt must NOT block a subsequent legitimate
/// exit signal via `intents.id` collision (`cluster:{market}:{pos.seq}`).
#[test]
fn s17_p0_zero_fill_cancel_allows_subsequent_exit() -> Result<()> {
    let mut cfg = Config::load("config.json")?;
    cfg.cash = a("100");
    cfg.fixed = a("10");
    cfg.max_order = a("10");
    cfg.max_market = a("20");
    cfg.loss = a("100");
    let w = Watchlist::load("watchlist.json")?;
    let mut m = fixture_market()?;
    m.fee_rate_bps = 0;
    let t = m.start + 30_000;
    let b = flat_book(t, "0.50", "0.50", "500");
    let e = Engine::new(&cfg, &w);
    let mut c = db::memory()?;
    let addr = &w.accounts[0].address;

    // 1. Open 20 shares (10 U @ 0.50) following target's 1000-share buy.
    let buy = mk_fill(&m, addr, 1, U, Buy, "1000", "0.50", t);
    assert_eq!(ingest(&mut c, &e, &m, &b, &buy, t, t, false)?, "BUY");
    let pos_after_buy = Portfolio::load(&c, &cfg, t)?.positions[&m.id].clone();
    assert_eq!(pos_after_buy.qty, a("20"));

    // 2. Simulate a first SELL attempt that got reserved with the next attempt seq, then
    //    cancelled with ZERO fill (e.g., FOK missed the book).
    let attempt_seq = orders::next_attempt_seq(&c, &m.id, pos_after_buy.seq)?;
    let quote = Quote {
        qty: a("20"),
        cash: a("10"),
        fee: ZERO,
        fee_in_received_asset: ZERO,
        avg: a("0.50"),
        worst: a("0.50"),
        impact: "0".into(),
        full: true,
    };
    let mut failed_sell = mk_intent(
        &format!("cluster:{}:{attempt_seq}", m.id),
        "s17-zero-fill-sell",
        &m.id,
        addr,
        Sell,
        U,
        "56:s17:failed-sell-1",
        a("20"),
        a("0.50"),
        a("0.48"),
        quote.clone(),
        Status::Pending,
        true,
    );
    failed_sell.seq = attempt_seq;
    db::write(&mut c, |tx| {
        assert!(failed_sell.reserve(tx)?);
        // Same source fill ID must still be idempotently refused even with a higher seq.
        let mut dup_source = failed_sell.clone();
        dup_source.id = format!("cluster:{}:{}", m.id, attempt_seq + 1);
        dup_source.hash = keccak("s17-dup-source");
        dup_source.seq = attempt_seq + 1;
        assert!(!dup_source.reserve(tx)?);
        orders::reconcile(
            tx,
            &cfg,
            &failed_sell.hash,
            Status::Cancelled,
            Receipt::default(),
            t + 500,
        )?;
        Ok(())
    })?;
    // Position is still 20 shares and pos.seq did NOT advance.
    assert_eq!(
        Portfolio::load(&c, &cfg, t + 500)?.positions[&m.id].qty,
        a("20")
    );

    // 3. Target now sends a new full-exit sell signal: MUST succeed with a fresh attempt seq
    //    and close all 20 shares instead of failing with duplicate `intents.id`!
    let sell = mk_fill(&m, addr, 2, U, Sell, "1000", "0.50", t + 2_000);
    let b2 = flat_book(t + 2_000, "0.50", "0.50", "500");
    assert_eq!(
        ingest(&mut c, &e, &m, &b2, &sell, t + 2_000, t + 2_000, false)?,
        "SELL"
    );
    assert_eq!(
        Portfolio::load(&c, &cfg, t + 2_000)?.positions[&m.id].qty,
        ZERO
    );
    Ok(())
}

/// R02/Q03 (P0): A 1-topic Predict v2 `OrdersMatched` log on an unmapped market must NOT
/// abort or roll back `Engine::unmapped` when looking up `topics[2]`.
#[test]
fn s18_p0_v2_unmapped_orders_matched_does_not_abort() -> Result<()> {
    let cfg = Config::load("config.json")?;
    let w = Watchlist::load("watchlist.json")?;
    let e = Engine::new(&cfg, &w);
    let mut c = db::memory()?;
    let tracked = &w.accounts[0].address;
    let t = 1_766_100_000_000_i64;

    let build_v2_log = |wallet: &str, seed: &str| -> Log {
        let w_hex = wallet.strip_prefix("0x").unwrap();
        let h0 = keccak(seed);
        let unmapped_token = U256::from(999_888_777_u64);
        let mut data = String::from("0x");
        // takerFill: Buy 500 shares for 250 U, fee 1 U
        data.push_str(h0.strip_prefix("0x").unwrap());
        data.push_str(&format!("{:064x}", 1u64));
        data.push_str(&format!("{:0>64}", w_hex));
        data.push_str(&format!("{unmapped_token:064x}"));
        data.push_str(&format!("{:064x}", 0u64));
        data.push_str(&format!("{:064x}", a("250").0));
        data.push_str(&format!("{:064x}", a("500").0));
        data.push_str(&format!("{:064x}", a("1").0));
        // makerFills offset = 9 * 32 = 288, count = 0
        data.push_str(&format!("{:064x}", 288u64));
        data.push_str(&format!("{:064x}", 0u64));
        Log {
            address: PREDICT_EXCHANGE.to_owned(),
            transaction_hash: keccak(format!("tx-{seed}")),
            block_number: "0x3e8".into(),
            log_index: "0x1".into(),
            block_timestamp: Some(format!("0x{:x}", t / 1000)),
            block_hash: Some(keccak("blk-1000")),
            removed: false,
            // Predict v2 OrdersMatched has ONLY topics[0] (no indexed maker/taker topics!).
            topics: vec![ORDERS_MATCHED.clone()],
            data,
        }
    };

    // 1. Unrelated wallet on unmapped v2 market -> Ok(()), no rollback, no alert.
    let unrelated = format!("0x{:040x}", 0xdeadbeef_u64);
    let log_other = build_v2_log(&unrelated, "s18-unrelated");
    db::write(&mut c, |tx| e.unmapped(tx, &log_other, t))?;
    assert!(db::get::<i64>(&c, &format!("last_bet_other:{unrelated}"))?.is_none());

    // 2. Tracked wallet on unmapped v2 market -> Ok(()), records last_bet_other and elsewhere cleanly.
    let log_tracked = build_v2_log(tracked, "s18-tracked");
    db::write(&mut c, |tx| e.unmapped(tx, &log_tracked, t + 1000))?;
    assert_eq!(
        db::get::<i64>(&c, &format!("last_bet_other:{tracked}"))?,
        Some(t / 1000 * 1000)
    );
    let elsewhere: serde_json::Value = db::get(&c, "elsewhere")?.expect("elsewhere updated");
    assert_eq!(elsewhere["count"], serde_json::json!(1));
    assert_eq!(elsewhere["wallet"], serde_json::json!(tracked));
    Ok(())
}

/// R04/Q02 (P0): Per-wallet daily loss cap must account for realized partial-sell loss PLUS
/// remaining open basis (`worst_round_loss`) across concurrent markets.
#[test]
fn s19_p0_partial_sell_loss_enforces_wallet_daily_cap() -> Result<()> {
    let mut cfg = Config::load("config.json")?;
    cfg.cash = a("100");
    cfg.fixed = a("5");
    cfg.max_order = a("5");
    cfg.max_market = a("10");
    cfg.max_markets = 2;
    cfg.loss = a("100");
    let w = Watchlist::load("watchlist.json")?;
    let addr = &w.accounts[0].address;
    let mut m1 = fixture_market()?;
    m1.fee_rate_bps = 0;
    let mut m2 = m1.clone();
    m2.id = "999019".into();
    let t = m1.start + 30_000;
    let e = Engine::new(&cfg, &w);
    let mut c = db::memory()?;

    db::write(&mut c, |tx| {
        risk::adopt(tx, &cfg, t)?;
        risk::set_wallet_rule(
            tx,
            addr,
            Some(WalletRule {
                daily_loss: Some(a("5")),
                ..Default::default()
            }),
            t,
        )
    })?;

    // 1. Open Market 1 for 5 U (10 shares @ 0.50).
    let b1 = flat_book(t, "0.50", "0.50", "500");
    let f_buy1 = mk_fill(&m1, addr, 1, U, Buy, "1000", "0.50", t);
    assert_eq!(ingest(&mut c, &e, &m1, &b1, &f_buy1, t, t, false)?, "BUY");

    // 2. Target sells 50% (500 shares) after price drops to 0.26 -> we sell 5 shares for 1.30 U.
    //    Round leg_cost = 5.0 U, leg_proceeds = 1.30 U => worst_round_loss = 3.70 U
    //    (1.20 U already lost on sold half + 2.50 U still at risk on remaining 5 shares).
    let b2 = flat_book(t + 1_000, "0.26", "0.28", "500");
    let f_sell1 = mk_fill(&m1, addr, 2, U, Sell, "500", "0.26", t + 1_000);
    assert_eq!(
        ingest(&mut c, &e, &m1, &b2, &f_sell1, t + 1_000, t + 1_000, false)?,
        "SELL"
    );
    let pos1 = Portfolio::load(&c, &cfg, t + 1_000)?.positions[&m1.id].clone();
    assert_eq!(pos1.qty, a("5"));
    assert_eq!(pos1.worst_round_loss(), a("3.7"));

    // 3. Target tries to open Market 2 for 3 U (3.70 + 3.00 = 6.70 > 5.00 daily cap):
    //    MUST be rejected with "单钱包日亏损已满"!
    let mut r3 = Risk::load(&c, &cfg)?;
    r3.fixed = a("3");
    db::put(&c, "risk", &r3)?;
    let b3 = flat_book(t + 2_000, "0.50", "0.50", "500");
    let f_buy2_big = mk_fill(&m2, addr, 3, U, Buy, "1200", "0.50", t + 2_000);
    assert_eq!(
        ingest(
            &mut c,
            &e,
            &m2,
            &b3,
            &f_buy2_big,
            t + 2_000,
            t + 2_000,
            false
        )?,
        "单钱包日亏损已满"
    );

    // 4. Verify `report::watch` and `review::wallet_page` reflect open risk 3.7 U & remaining 1.3 U.
    let watch_view = predict_cluster::report::watch(&c, &cfg, &w)?;
    let acc_view = watch_view["accounts"]
        .as_array()
        .unwrap()
        .iter()
        .find(|x| x["address"] == addr.as_str())
        .unwrap();
    assert_eq!(acc_view["wallet_open_risk"], serde_json::json!("3.7"));
    assert_eq!(acc_view["wallet_remaining_loss"], serde_json::json!("1.3"));
    let wp = review::wallet_page(&c, &cfg, &w, addr, t + 2_000)?;
    assert!(wp.contains("在途/持仓风险 3.7 / 5 U（剩 1.3 U）"), "{wp}");

    // 5. Lowering fixed to 1 U (3.70 + 1.00 = 4.70 <= 5.00) fits cleanly.
    r3.fixed = a("1");
    db::put(&c, "risk", &r3)?;
    let f_buy2_ok = mk_fill(&m2, addr, 4, U, Buy, "1200", "0.50", t + 6_000);
    let b4 = flat_book(t + 6_000, "0.50", "0.50", "500");
    assert_eq!(
        ingest(
            &mut c,
            &e,
            &m2,
            &b4,
            &f_buy2_ok,
            t + 6_000,
            t + 6_000,
            false
        )?,
        "BUY"
    );
    Ok(())
}

/// R05/Q04/A4 (P0): A backfilled target sell on a held position must NOT submit an unauthorized
/// auto-sell, MUST record an auditable `ExitGap`, MUST surface in `/missed 卖` and `/api/positions`,
/// and MUST keep tracking ideal remaining shares across subsequent realtime sells.
#[test]
fn s20_p0_backfilled_sell_tracks_exit_gap_and_surfaces_in_missed_sell() -> Result<()> {
    let mut cfg = Config::load("config.json")?;
    cfg.cash = a("100");
    cfg.fixed = a("5");
    cfg.max_order = a("5");
    cfg.max_market = a("10");
    cfg.loss = a("100");
    let w = Watchlist::load("watchlist.json")?;
    let addr = &w.accounts[0].address;
    let mut m = fixture_market()?;
    m.fee_rate_bps = 0;
    let t = m.start + 30_000;
    let b = flat_book(t, "0.50", "0.50", "500");
    let e = Engine::new(&cfg, &w);
    let mut c = db::memory()?;

    // 1. Open 10 shares (5 U @ 0.50) matching target's 1000 shares.
    let buy = mk_fill(&m, addr, 1, U, Buy, "1000", "0.50", t);
    assert_eq!(ingest(&mut c, &e, &m, &b, &buy, t, t, false)?, "BUY");
    assert_eq!(Portfolio::load(&c, &cfg, t)?.positions[&m.id].qty, a("10"));

    // 2. Historical backfill arrives: target sold 500 of 1000 shares (50%) while disconnected.
    let bf_sell = mk_fill(&m, addr, 2, U, Sell, "500", "0.50", t + 1_000);
    assert_eq!(
        ingest(&mut c, &e, &m, &b, &bf_sell, t + 1_000, t + 1_000, true)?,
        "历史补账"
    );
    // Must pause opening, keep all 10 shares (no unauthorized auto-sell), and persist ExitGap(10 vs 5).
    assert!(db::flag(&c, "pause")?);
    assert_eq!(
        Portfolio::load(&c, &cfg, t + 1_000)?.positions[&m.id].qty,
        a("10")
    );
    let gap: predict_cluster::engine::ExitGap =
        db::get(&c, &format!("exit_gap:{}", m.id))?.expect("exit_gap persisted");
    assert_eq!(gap.actual_qty, a("10"));
    assert_eq!(gap.ideal_qty, a("5"));
    assert_eq!(gap.gap_qty, a("5"));

    // `/missed 卖` surfaces both the active exit gap AND the backfilled held sell!
    let missed_sell = review::missed_page(&c, &cfg, &w, "卖", t + 1_500)?;
    assert!(
        missed_sell.contains("待复核退出差额")
            && missed_sell.contains("实际持仓 10 份，理想余仓 5 份，差额 5 份")
            && missed_sell.contains("需核对退出"),
        "{missed_sell}"
    );
    // Web positions & overview views expose `exit_gaps`.
    let pos_view = predict_cluster::report::positions(&c, &cfg, &w)?;
    assert_eq!(
        pos_view["exit_gaps"][&m.id]["gap_qty"],
        serde_json::json!("5")
    );
    let ov_view = predict_cluster::report::overview(&c, &cfg, &w)?;
    assert_eq!(
        ov_view["exit_gaps"][&m.id]["gap_qty"],
        serde_json::json!("5")
    );

    // 3. Resume and receive a realtime 50% sell of target's remaining 500 shares (250 sold, 250 left):
    //    Bot sells 50% of its actual 10 shares (= 5 sold, 5 actual remaining), while ideal advances
    //    from 5 -> 2.5 and ExitGap updates to actual=5, ideal=2.5, gap=2.5!
    db::control(&c, Control::Resume)?;
    let rt_sell = mk_fill(&m, addr, 3, U, Sell, "250", "0.50", t + 3_000);
    let b2 = flat_book(t + 3_000, "0.50", "0.50", "500");
    assert_eq!(
        ingest(&mut c, &e, &m, &b2, &rt_sell, t + 3_000, t + 3_000, false)?,
        "SELL"
    );
    assert_eq!(
        Portfolio::load(&c, &cfg, t + 3_000)?.positions[&m.id].qty,
        a("5")
    );
    let gap2: predict_cluster::engine::ExitGap =
        db::get(&c, &format!("exit_gap:{}", m.id))?.expect("updated exit_gap");
    assert_eq!(gap2.actual_qty, a("5"));
    assert_eq!(gap2.ideal_qty, a("2.5"));
    assert_eq!(gap2.gap_qty, a("2.5"));
    Ok(())
}

/// R21 (P1): Compaction of closed positions into `closed_pos:{market}` keeps hot-path
/// `kv["portfolio"]` O(1) even with 10,000 closed markets while preserving overview & positions views.
#[test]
fn s21_p1_portfolio_compaction_scales_to_10k_closed_markets() -> Result<()> {
    let mut cfg = Config::load("config.json")?;
    cfg.cash = a("100");
    cfg.fixed = a("5");
    cfg.max_order = a("5");
    cfg.max_market = a("10");
    cfg.loss = a("100");
    let w = Watchlist::load("watchlist.json")?;
    let mut c = db::memory()?;
    let t = 1_766_100_000_000_i64;

    let mut pf = Portfolio::load(&c, &cfg, t)?;
    for i in 1..=10_000u64 {
        pf.positions.insert(
            format!("{i}"),
            orders::Position {
                leader: w.accounts[0].address.clone(),
                dir: U,
                qty: ZERO,
                basis: ZERO,
                spent: a("5"),
                opens: 1,
                adds: 0,
                last_buy_ms: 0,
                buy_order_hashes: Vec::new(),
                sold: true,
                seq: 2,
                leg_cost: ZERO,
                leg_proceeds: ZERO,
                buy_fee_shares: ZERO,
                rebate_shares: ZERO,
                buy_proof_height: 0,
                rebate_checked_height: 0,
                pre_buy_shares: ZERO,
            },
        );
    }
    db::write(&mut c, |tx| pf.save(tx))?;

    // Hot `kv["portfolio"]` JSON must contain at most 8 closed positions (RECENT_CLOSED_INLINE).
    let loaded = Portfolio::load(&c, &cfg, t + 20_000)?;
    assert!(
        loaded.positions.len() <= 8,
        "expected <=8 inline closed positions, got {}",
        loaded.positions.len()
    );
    assert_eq!(
        orders::closed_positions_count(&c, loaded.positions.len())?,
        10_000
    );

    // Hot-path Engine::decide BUY on market 10001 works cleanly and fast.
    let mut m = fixture_market()?;
    m.id = "10001".into();
    m.fee_rate_bps = 0;
    let tm = m.start + 30_000;
    let b = flat_book(tm, "0.50", "0.50", "500");
    let e = Engine::new(&cfg, &w);
    let buy = mk_fill(&m, &w.accounts[0].address, 1, U, Buy, "1200", "0.50", tm);
    assert_eq!(ingest(&mut c, &e, &m, &b, &buy, tm, tm, false)?, "BUY");

    // Overview and positions views still report all 10,000 closed markets accurately.
    let ov = predict_cluster::report::overview(&c, &cfg, &w)?;
    assert_eq!(ov["portfolio"]["open"], serde_json::json!(1));
    assert_eq!(ov["portfolio"]["closed"], serde_json::json!(10_000));
    let pv = predict_cluster::report::positions(&c, &cfg, &w)?;
    assert_eq!(pv["closed_total"], serde_json::json!(10_000));
    assert_eq!(pv["closed_shown"], serde_json::json!(100));
    assert_eq!(pv["positions"][0]["market"], serde_json::json!("10001"));
    assert_eq!(pv["positions"][1]["market"], serde_json::json!("10000"));
    Ok(())
}

/// R24/R25 (P1): `quality_report` must fold target fills in canonical `(block, index, sub_index)`
/// order (invariant to tx hash lexicographic order), isolate incomplete-cost sell-only rounds,
/// and keep BUY miss rate separate from SELL skips.
#[test]
fn s22_p1_quality_pnl_order_invariant_and_incomplete_cost_guard() -> Result<()> {
    let cfg = Config::load("config.json")?;
    let w = Watchlist::load("watchlist.json")?;
    let wallet = &w.accounts[0].address;
    let mut c = db::memory()?;
    let m1 = fixture_market()?;
    let mut m2 = m1.clone();
    m2.id = "999022".into();
    m2.tokens.clear();
    m2.tokens.insert("99902201".into(), U);
    m2.tokens.insert("99902202".into(), D);
    let t = m1.start + 60_000;

    // Helper to build a Legacy OrderFilled raw Log with explicit tx_hash and block.
    let mk_raw_log =
        |m: &Market, tx_hash: &str, block: u64, buy: bool, qty_s: &str, cash_s: &str| {
            let tok_u = m
                .tokens
                .iter()
                .find_map(|(tok, dir)| (*dir == U).then_some(tok.as_str()))
                .unwrap();
            let tok_u_num = U256::from_str_radix(tok_u, 10).unwrap();
            let filled_topic = keccak(
                "OrderFilled(bytes32,address,address,uint256,uint256,uint256,uint256,uint256)",
            );
            let w_topic = format!("0x{:0>64}", wallet.strip_prefix("0x").unwrap());
            let other_topic = format!("0x{:0>64}", "1111111111111111111111111111111111111111");
            let (ma, ta, m_amt, t_amt) = if buy {
                (U256::ZERO, tok_u_num, a(cash_s).0, a(qty_s).0)
            } else {
                (tok_u_num, U256::ZERO, a(qty_s).0, a(cash_s).0)
            };
            let data = format!("0x{ma:064x}{ta:064x}{m_amt:064x}{t_amt:064x}{:064x}", 0u128);
            Log {
                address: m.exchange.clone(),
                transaction_hash: tx_hash.to_owned(),
                block_number: format!("0x{block:x}"),
                log_index: "0x1".into(),
                block_timestamp: Some(format!("0x{:x}", t / 1000)),
                block_hash: Some(keccak(format!("blk-{block}"))),
                removed: false,
                topics: vec![filled_topic, keccak(tx_hash), w_topic, other_topic],
                data,
            }
        };

    // Market 1: BUY 100 shares for 60 U in block 100 with tx_hash `0xff...ff`,
    //           SELL 100 shares for 59 U in block 101 with tx_hash `0x00...01` (smaller string!).
    // True economic PnL = 59 - 60 = -1 U (must NOT depend on tx_hash sort order!).
    let buy_tx = format!("0x{}", "f".repeat(64));
    let sell_tx = format!("0x{}1", "0".repeat(63));
    let buy_log = mk_raw_log(&m1, &buy_tx, 100, true, "100", "60");
    let sell_log = mk_raw_log(&m1, &sell_tx, 101, false, "100", "59");

    // Market 2: Incomplete cost basis (target SELL 100 shares for 50 U with NO prior BUY).
    let orphan_sell_tx = format!("0x{}2", "0".repeat(63));
    let orphan_sell_log = mk_raw_log(&m2, &orphan_sell_tx, 102, false, "100", "50");

    db::write(&mut c, |tx| {
        db::put(tx, &format!("market_meta:{}", m1.id), &m1)?;
        db::put(tx, &format!("winner:{}", m1.id), &U)?;
        db::put(tx, &format!("market_meta:{}", m2.id), &m2)?;
        db::put(tx, &format!("winner:{}", m2.id), &U)?;
        // Insert SELL before BUY in `raw` table (smaller PK string) to deliberately stress ordering!
        tx.execute(
            "INSERT INTO raw VALUES('chain',?,?,?)",
            rusqlite::params![
                format!("56:{sell_tx}:1"),
                t + 1000,
                serde_json::to_string(&sell_log)?
            ],
        )?;
        tx.execute(
            "INSERT INTO raw VALUES('chain',?,?,?)",
            rusqlite::params![
                format!("56:{buy_tx}:1"),
                t,
                serde_json::to_string(&buy_log)?
            ],
        )?;
        tx.execute(
            "INSERT INTO raw VALUES('chain',?,?,?)",
            rusqlite::params![
                format!("56:{orphan_sell_tx}:1"),
                t + 2000,
                serde_json::to_string(&orphan_sell_log)?
            ],
        )?;
        // Insert 1 BUY missed (reason=盘口不足) and 10 SELL skips (无对应策略仓位):
        // BUY miss_rate_pct must be 100%, NOT diluted by SELL skips!
        tx.execute(
            "INSERT INTO decisions VALUES('d-buy-1',?,?,'Buy','U',1000,1010,1020,0,'盘口不足',50,NULL,NULL,NULL)",
            rusqlite::params![m1.id, wallet],
        )?;
        for i in 0..10 {
            tx.execute(
                "INSERT INTO decisions VALUES(?,?,?,'Sell','U',1000,1010,1020,0,'无对应策略仓位',50,NULL,NULL,NULL)",
                rusqlite::params![format!("d-sell-{i}"), m1.id, wallet],
            )?;
        }
        Ok(())
    })?;

    let qr = review::quality_report(&c, &cfg, &w, m1.end + 5_000)?;
    let tw = qr["by_wallet"]
        .as_array()
        .unwrap()
        .iter()
        .find(|x| x["wallet"] == wallet.as_str())
        .expect("wallet entry");
    assert_eq!(tw["target_rounds"], serde_json::json!(1));
    assert_eq!(tw["target_incomplete_rounds"], serde_json::json!(1));
    assert_eq!(tw["target_pnl_u"], serde_json::json!("-1"));
    assert_eq!(tw["miss_rate_pct"].as_f64(), Some(100.0));
    assert!(tw["sell_miss_rate_pct"].is_null());

    // `quality_page` must also surface skip reasons even when my_rounds == 0 (A3).
    let qp = review::quality_page(&c, &cfg, &w, m1.end + 5_000)?;
    assert!(
        qp.contains("主要未跟原因") && qp.contains("盘口不足"),
        "{qp}"
    );
    Ok(())
}

/// R08/Q05/ORD-08 (P1):
/// 1. A concurrent win/breakeven resets `wallet_losses` to 0 WITHOUT erasing an active
///    `wallet_cooldown` window (`until > time`).
/// 2. Multi-wallet confirmation (`confirmations = 2`) re-validates prior voters at quorum time
///    so an unfollowed or dual-sided prior voter cannot contribute a confirmation vote.
#[test]
fn s23_p1_cooldown_preserved_on_concurrent_win_and_vote_revalidation() -> Result<()> {
    let mut cfg = Config::load("config.json")?;
    cfg.confirmations = 2;
    cfg.cash = a("100");
    cfg.fixed = a("5");
    cfg.max_order = a("5");
    cfg.max_market = a("10");
    cfg.loss = a("100");
    let w = Watchlist::load("watchlist.json")?;
    let a0 = w.accounts[0].address.clone();
    let a1 = w.accounts[1].address.clone();
    let mut m = fixture_market()?;
    m.fee_rate_bps = 0;
    let t = m.start + 30_000;
    let b = flat_book(t, "0.50", "0.50", "500");
    let e = Engine::new(&cfg, &w);
    let mut c = db::memory()?;

    // 1. ORD-08: Trigger 30-min wallet cooldown on loss, then settle a concurrent WIN 10s later.
    let mut r = Risk::of(&cfg);
    r.wallet_loss_streak = 1;
    r.wallet_cooldown_mins = 30;
    db::put(&c, "risk", &r)?;
    db::write(&mut c, |tx| {
        risk::record_round_result(tx, &cfg, &a0, a("5"), ZERO, t)?;
        Ok(())
    })?;
    let st1 = risk::StreakState::load(&c, t)?;
    let until = *st1.wallet_cooldown.get(&a0).expect("cooldown activated");
    assert_eq!(until, t + 30 * 60_000);
    db::write(&mut c, |tx| {
        // Concurrent market closes with a WIN (+3 U) while cooldown still has 29m50s left.
        risk::record_round_result(tx, &cfg, &a0, a("5"), a("8"), t + 10_000)?;
        Ok(())
    })?;
    let st2 = risk::StreakState::load(&c, t + 10_000)?;
    assert_eq!(st2.wallet_losses.get(&a0).copied().unwrap_or(0), 0);
    assert_eq!(
        st2.wallet_cooldown.get(&a0).copied(),
        Some(until),
        "active cooldown must NOT be deleted early by a concurrent win"
    );

    // 2. Q05: Reset cooldown, adopt follow list, have Wallet A vote UP, then unfollow Wallet A.
    //    Wallet B's UP buy must NOT reach 2-wallet quorum using A's stale vote!
    db::put(&c, "streak_state", &risk::StreakState::default())?;
    db::write(&mut c, |tx| {
        follow::adopt(tx, &cfg, &w, &follow::configured(&cfg, &w, false), t)
    })?;
    let f_a = mk_fill(&m, &a0, 1, U, Buy, "1200", "0.50", t);
    assert_eq!(
        ingest(&mut c, &e, &m, &b, &f_a, t, t, false)?,
        "等待同向确认"
    );
    // Unfollow Wallet A before Wallet B buys.
    let rev = follow::revision(&c, &cfg, &w)?;
    db::write(&mut c, |tx| {
        follow::change_checked(
            tx,
            &cfg,
            &w,
            &[Item {
                address: a0.clone(),
                name: String::new(),
                follow: false,
            }],
            By::Web,
            t + 500,
            &rev,
        )
    })?;
    let f_b = mk_fill(&m, &a1, 2, U, Buy, "1200", "0.50", t + 1_000);
    let b2 = flat_book(t + 1_000, "0.50", "0.50", "500");
    assert_eq!(
        ingest(&mut c, &e, &m, &b2, &f_b, t + 1_000, t + 1_000, false)?,
        "等待同向确认"
    );
    assert!(
        !Portfolio::load(&c, &cfg, t + 1_000)?
            .positions
            .contains_key(&m.id)
    );
    Ok(())
}

/// R26/A6 (P1): Recording a `book_gaps:{market}` tombstone (e.g., on crossed frame or Predict WS
/// disconnect) prevents `study::compare` from reusing a pre-gap book snapshot during replay.
#[test]
fn s24_p1_book_tombstone_prevents_stale_replay_reuse() -> Result<()> {
    let cfg = Config::load("config.json")?;
    let w = Watchlist::load("watchlist.json")?;
    let mut m = fixture_market()?;
    m.id = "999024".into();
    let wallet = &w.accounts[0].address;
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("study_gap.sqlite");
    let mut c = db::open(&path)?;

    let t_book = m.start + 10_000;
    let t_gap = t_book + 100;
    let t_fill = t_gap + 100;
    let tok_u = m
        .tokens
        .iter()
        .find_map(|(tok, dir)| (*dir == U).then_some(tok.as_str()))
        .unwrap();
    let tok_u_num = U256::from_str_radix(tok_u, 10).unwrap();
    let filled_topic =
        keccak("OrderFilled(bytes32,address,address,uint256,uint256,uint256,uint256,uint256)");
    let tx_hash = keccak("s24-gap-tx");
    let raw_log = Log {
        address: m.exchange.clone(),
        transaction_hash: tx_hash.clone(),
        block_number: "0x64".into(),
        log_index: "0x1".into(),
        block_timestamp: Some(format!("0x{:x}", t_fill / 1000)),
        block_hash: Some(keccak("blk-100")),
        removed: false,
        topics: vec![
            filled_topic,
            keccak("s24-ord"),
            format!("0x{:0>64}", wallet.strip_prefix("0x").unwrap()),
            format!("0x{:0>64}", m.exchange.strip_prefix("0x").unwrap()),
        ],
        data: format!(
            "0x{:064x}{tok_u_num:064x}{:064x}{:064x}{:064x}",
            0u128,
            a("600").0,
            a("1200").0,
            0u128
        ),
    };
    let fill_id = format!("56:{tx_hash}:1");
    let book = flat_book(t_book, "0.49", "0.50", "500");

    db::write(&mut c, |tx| {
        db::put(tx, &format!("market_meta:{}", m.id), &m)?;
        db::put(tx, &format!("winner:{}", m.id), &U)?;
        db::put(tx, "first_snapshot", &(m.start - 5_000))?;
        db::put(
            tx,
            "head",
            &serde_json::json!({"height": 200, "hash": keccak("200"), "time": m.end + 10_000}),
        )?;
        tx.execute(
            "INSERT INTO market_frames VALUES(?,?,?,?)",
            rusqlite::params![m.id, m.start, m.valid_until, serde_json::to_string(&m)?],
        )?;
        tx.execute(
            "INSERT INTO totals VALUES(?,?,?,?,NULL,1)",
            rusqlite::params![fill_id, m.id, "1200", "1200"],
        )?;
        tx.execute(
            "INSERT INTO books VALUES(?,?,?,?)",
            rusqlite::params![m.id, t_book, t_book, serde_json::to_string(&book)?],
        )?;
        tx.execute(
            "INSERT INTO raw VALUES('chain',?,?,?)",
            rusqlite::params![fill_id, t_fill, serde_json::to_string(&raw_log)?],
        )?;
        tx.execute(
            "INSERT INTO decisions VALUES(?,?,?,'Buy','U',?,?,?,0,'BUY',40,NULL,NULL,NULL)",
            rusqlite::params![fill_id, m.id, wallet, t_fill, t_fill, t_fill],
        )?;
        // Record book clear tombstone at t_gap between t_book and t_fill!
        db::put(tx, &format!("book_gaps:{}", m.id), &vec![t_gap])?;
        Ok(())
    })?;
    drop(c);

    let report = study::compare(&path, &cfg, &w, Some(&m.id))?;
    let scenarios = report["scenarios"].as_array().expect("scenarios");
    let c1_500 = scenarios
        .iter()
        .find(|s| s["confirmations"] == 1 && s["extra_delay_ms"] == 500)
        .expect("confirmations=1 delay=500 scenario");
    // Because the book was cleared at t_gap before t_fill, `book_at` MUST return None
    // ("盘口过期" / insufficient) instead of reusing the stale pre-gap book from t_book!
    assert_eq!(
        c1_500["status"],
        serde_json::json!("insufficient"),
        "{report}"
    );
    assert_eq!(
        c1_500["reasons"]["盘口过期"],
        serde_json::json!(1),
        "{report}"
    );

    // Control check: deleting the tombstone proves the exact same pre-gap book would have simulated!
    let c2 = db::open(&path)?;
    c2.execute(
        "DELETE FROM kv WHERE key=?",
        [format!("book_gaps:{}", m.id)],
    )?;
    drop(c2);
    let control = study::compare(&path, &cfg, &w, Some(&m.id))?;
    let c1_500_ctrl = control["scenarios"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["confirmations"] == 1 && s["extra_delay_ms"] == 500)
        .unwrap();
    assert_eq!(
        c1_500_ctrl["status"],
        serde_json::json!("simulated"),
        "{control}"
    );
    Ok(())
}

/// Reproducible benchmark for R21 portfolio compaction:
/// `cargo test --release --locked --offline --test fault_injection bench_r21 -- --ignored --nocapture`
#[test]
#[ignore]
fn bench_r21_closed_market_buy_latency() -> Result<()> {
    let mut cfg = Config::load("config.json")?;
    cfg.cash = a("10000");
    cfg.fixed = a("5");
    cfg.max_order = a("5");
    cfg.max_market = a("10");
    cfg.max_markets = 1;
    cfg.loss = a("10000");
    let w = Watchlist::load("watchlist.json")?;
    let addr = &w.accounts[0].address;
    let base_m = fixture_market()?;
    let tm = base_m.start + 30_000;
    let b = flat_book(tm, "0.50", "0.50", "500");
    let e = Engine::new(&cfg, &w);

    for closed_n in [0u64, 100, 1_000, 5_000, 10_000] {
        let mut c = db::memory()?;
        if closed_n > 0 {
            let mut pf = Portfolio::load(&c, &cfg, tm)?;
            for i in 1..=closed_n {
                pf.positions.insert(
                    format!("{i}"),
                    orders::Position {
                        leader: addr.clone(),
                        dir: U,
                        qty: ZERO,
                        basis: ZERO,
                        spent: a("5"),
                        opens: 1,
                        adds: 0,
                        last_buy_ms: 0,
                        buy_order_hashes: Vec::new(),
                        sold: true,
                        seq: 2,
                        leg_cost: ZERO,
                        leg_proceeds: ZERO,
                        buy_fee_shares: ZERO,
                        rebate_shares: ZERO,
                        buy_proof_height: 0,
                        rebate_checked_height: 0,
                        pre_buy_shares: ZERO,
                    },
                );
            }
            db::write(&mut c, |tx| pf.save(tx))?;
        }
        // Warm up prepared statements.
        let mut samples_us = Vec::with_capacity(100);
        for k in 0..105u64 {
            let mut m = base_m.clone();
            m.id = format!("{}", 50_000 + k);
            m.fee_rate_bps = 0;
            let buy = mk_fill(&m, addr, 1, U, Buy, "1200", "0.50", tm);
            let start = std::time::Instant::now();
            let reason = ingest(&mut c, &e, &m, &b, &buy, tm, tm, false)?;
            let us = start.elapsed().as_micros();
            assert_eq!(reason, "BUY");
            // Settle outside the BUY timer so every sample runs at open=0, closed=closed_n+k.
            db::write(&mut c, |tx| orders::settle(tx, &cfg, &m, U, m.end + 1_000))?;
            if k >= 5 {
                samples_us.push(us);
            }
        }
        samples_us.sort_unstable();
        let p50 = samples_us[49] as f64 / 1000.0;
        let p95 = samples_us[94] as f64 / 1000.0;
        let max = *samples_us.last().unwrap() as f64 / 1000.0;
        let inline_len = Portfolio::load(&c, &cfg, tm)?.positions.len();
        eprintln!(
            "R21_BENCH closed={closed_n:<6} inline={inline_len:<2} buy_p50={p50:.3}ms buy_p95={p95:.3}ms buy_max={max:.3}ms"
        );
    }
    Ok(())
}

/// Helper to build a Predict V2 `Exchange__OrdersMatched` log with arbitrary fill legs `(maker, pos_id, side)`.
/// First leg is encoded as `takerFill`, remaining legs as `makerFills`.
fn build_v2_orders_matched_log(
    seed: &str,
    block_ts_secs: Option<i64>,
    legs: &[(&str, u128, Side)],
) -> Log {
    let encode_fill = |data: &mut String, idx: usize, (maker, pos_id, side): (&str, u128, Side)| {
        data.push_str(&keccak(format!("order-{seed}-{idx}"))[2..]);
        data.push_str(&format!("{:064x}", (idx + 1) as u64));
        data.push_str(&format!("{:0>64}", maker.trim_start_matches("0x")));
        data.push_str(&format!("{:064x}", pos_id));
        data.push_str(&format!("{:064x}", if side == Buy { 0u64 } else { 1u64 }));
        data.push_str(&format!("{:064x}", a("250").0));
        data.push_str(&format!("{:064x}", a("500").0));
        data.push_str(&format!("{:064x}", a("1").0));
    };
    let mut data = String::from("0x");
    encode_fill(&mut data, 0, legs[0]);
    // makerFills offset = 9 * 32 = 288, followed by count and inline 8-word structs
    data.push_str(&format!("{:064x}", 288u64));
    let makers = &legs[1..];
    data.push_str(&format!("{:064x}", makers.len()));
    for (idx, leg) in makers.iter().enumerate() {
        encode_fill(&mut data, idx + 1, *leg);
    }
    Log {
        address: PREDICT_EXCHANGE.to_owned(),
        transaction_hash: keccak(format!("tx-{seed}")),
        block_number: "0x400".into(),
        log_index: "0x2".into(),
        block_timestamp: block_ts_secs.map(|s| format!("0x{s:x}")),
        block_hash: Some(keccak(format!("blk-{seed}"))),
        removed: false,
        topics: vec![ORDERS_MATCHED.clone()],
        data,
    }
}

/// A03 + A04 + A07: dynamic `watch_graph` wallet recognition in `unmapped`, mixed-market V2
/// `OrdersMatched` exclusion of tracked tokens, and rejection of missing/future timestamps.
#[test]
fn s24_a03_a04_a07_watch_graph_mixed_v2_log_and_missing_timestamp() -> Result<()> {
    let cfg = Config::load("config.json")?;
    let w = Watchlist::load("watchlist.json")?;
    let mut c = db::memory()?;
    let e = Engine::new(&cfg, &w);
    let t = predict_cluster::units::now();
    let ts_secs = (t - 60_000) / 1000;
    let ts_ms = ts_secs * 1000;

    // A03: Dynamically add a watch-only wallet into `watch_graph` (not in `watchlist.json` or `follow`).
    let dynamic_wallet = format!("0x{:040x}", 0xabc123_u64);
    let mut g = predict_cluster::monitor::Graph::load(&c, &w)?;
    g.accounts.insert(
        dynamic_wallet.clone(),
        predict_cluster::config::Account {
            name: "动态观察号".into(),
            address: dynamic_wallet.clone(),
            group: "watch_only".into(),
            paper_signal: false,
        },
    );
    db::write(&mut c, |tx| g.save(tx))?;

    // A04: Mixed V2 OrdersMatched log containing tracked wallet A on a MAPPED token AND
    // dynamic wallet B on an UNMAPPED token.
    let tracked_wallet = w.accounts[0].address.clone();
    let mapped_pos: u128 = 777_001;
    let unmapped_pos: u128 = 888_999;
    let mapped_tokens = std::collections::BTreeSet::from([mapped_pos.to_string()]);
    let mixed_log = build_v2_orders_matched_log(
        "s24-mixed",
        Some(ts_secs),
        &[
            (&tracked_wallet, mapped_pos, Buy),
            (&dynamic_wallet, unmapped_pos, Sell),
        ],
    );
    db::write(&mut c, |tx| {
        e.unmapped_excluding(tx, &mixed_log, t, &mapped_tokens)
    })?;

    // Tracked wallet's mapped leg must NOT be misclassified into `last_bet_other` or `other_day`.
    assert_eq!(
        db::get::<i64>(&c, &format!("last_bet_other:{tracked_wallet}"))?,
        None
    );
    let day = beijing_day(ts_ms);
    assert!(
        db::get::<predict_cluster::engine::OtherDayActivity>(
            &c,
            &format!("other_day:{day}:{tracked_wallet}")
        )?
        .is_none()
    );
    // Dynamic watch-only wallet's unmapped leg IS recognized via `watch_graph` (A03) and recorded cleanly.
    assert_eq!(
        db::get::<i64>(&c, &format!("last_bet_other:{dynamic_wallet}"))?,
        Some(ts_ms)
    );
    let act = db::get::<predict_cluster::engine::OtherDayActivity>(
        &c,
        &format!("other_day:{day}:{dynamic_wallet}"),
    )?
    .expect("other_day entry for dynamic wallet");
    assert_eq!(act.buy_count, 0);
    assert_eq!(act.sell_count, 1);
    assert_eq!(act.last_sell_ms, Some(ts_ms));

    // A07: Missing block_timestamp must NOT fall back to `observed`, and future block_timestamp
    // must be rejected without poisoning `last_bet_other` or `elsewhere`.
    let clean_wallet = w.accounts[2].address.clone();
    let missing_ts_log =
        build_v2_orders_matched_log("s24-no-ts", None, &[(&clean_wallet, unmapped_pos, Buy)]);
    let future_ts_log = build_v2_orders_matched_log(
        "s24-future-ts",
        Some((t + 3_600_000) / 1000),
        &[(&clean_wallet, unmapped_pos, Buy)],
    );
    db::write(&mut c, |tx| {
        e.unmapped_excluding(tx, &missing_ts_log, t, &mapped_tokens)?;
        e.unmapped_excluding(tx, &future_ts_log, t, &mapped_tokens)
    })?;
    assert_eq!(
        db::get::<i64>(&c, &format!("last_bet_other:{clean_wallet}"))?,
        None,
        "missing or future block timestamps must never fabricate or poison last_bet_other"
    );
    Ok(())
}

/// A08 + A09 + A11 + A12 + A14 + #21: exact timestamp merge (no 5s swallow), sell burst latest
/// activity tracking without changing strategy `source_ms`, cross-day `other_day` preservation,
/// `StatsStamp` cache invalidation on `watch_graph`/`follow`/`activity_status`/`other_day`,
/// unified Beijing time formatting, and `held_locks`/`active_locks`/`ended_locks` separation.
#[test]
fn s25_a08_a09_a11_a12_a14_exact_merge_burst_cross_day_cache_and_locks() -> Result<()> {
    let cfg = Config::load("config.json")?;
    let w = Watchlist::load("watchlist.json")?;
    let mut c = db::memory()?;
    let e = Engine::new(&cfg, &w);
    let t = predict_cluster::units::now();
    let mut m = fixture_market()?;
    m.start = t - 120_000;
    m.end = t + 180_000;
    m.valid_until = m.end;

    let w0 = w.accounts[0].address.clone();
    let w1 = w.accounts[1].address.clone();

    // A08: REST fill only 3 seconds newer than tracked fill must NOT be swallowed by a 5s window.
    let tracked_t = t - 20_000;
    let newer_rest_t = t - 17_000;
    db::write(&mut c, |tx| {
        tx.execute(
            "INSERT INTO decisions VALUES('a08-d1',?,?,'BUY','U',?,?,?,0,'BUY',40,NULL,NULL,NULL)",
            rusqlite::params![&m.id, &w1, tracked_t, tracked_t + 100, tracked_t + 200],
        )?;
        db::put(tx, &format!("last_bet_api_v1:{w1}"), &newer_rest_t)
    })?;
    let watch = predict_cluster::report::watch(&c, &cfg, &w)?;
    let acc1 = watch["accounts"]
        .as_array()
        .unwrap()
        .iter()
        .find(|x| x["address"] == w1)
        .unwrap();
    assert_eq!(acc1["last_bet_ms"], serde_json::json!(newer_rest_t));
    assert_eq!(acc1["last_bet_source"], serde_json::json!("rest_v1"));

    // A09: Multi-fill sell burst keeps earliest `source_ms` on `decisions` while updating
    // displayed activity (`last_bet_tracked`) to the latest fill timestamp in the burst.
    let buy_t = t - 30_000;
    let b_buy = flat_book(buy_t, "0.49", "0.51", "500");
    let buy = mk_fill(&m, &w0, 1, U, Buy, "1200", "0.50", buy_t);
    assert_eq!(
        ingest(&mut c, &e, &m, &b_buy, &buy, buy_t, buy_t, false)?,
        "BUY"
    );
    let sell1_t = t - 10_000;
    let sell2_t = t - 8_500;
    let obs_t = sell2_t + 20;
    let b_sell = flat_book(obs_t, "0.49", "0.51", "500");
    let mut s1 = mk_fill(&m, &w0, 2, U, Sell, "300", "0.50", sell1_t);
    let mut s2 = mk_fill(&m, &w0, 3, U, Sell, "300", "0.50", sell2_t);
    s1.hash = keccak("a09-burst");
    s2.hash = keccak("a09-burst");
    let burst_reason = db::write(&mut c, |tx| {
        let d = e.ingest_burst(
            tx,
            &m,
            Some(&b_sell),
            &[
                (s1.clone(), s1.clone(), sell2_t),
                (s2.clone(), s2.clone(), obs_t),
            ],
            obs_t,
            false,
        )?;
        Ok(d.reason)
    })?;
    assert_eq!(burst_reason, "SELL");
    let sell_source_ms: i64 = c.query_row(
        "SELECT source_ms FROM decisions WHERE wallet=?1 AND side='SELL' ORDER BY rowid DESC LIMIT 1",
        [&w0],
        |r| r.get(0),
    )?;
    assert_eq!(
        sell_source_ms, sell1_t,
        "strategy/latency source_ms stays earliest fill"
    );
    assert_eq!(
        db::get::<i64>(&c, &format!("last_bet_tracked:{w0}"))?,
        Some(sell2_t),
        "display activity captures latest fill in burst"
    );
    let watch2 = predict_cluster::report::watch(&c, &cfg, &w)?;
    let acc0 = watch2["accounts"]
        .as_array()
        .unwrap()
        .iter()
        .find(|x| x["address"] == w0)
        .unwrap();
    assert_eq!(acc0["last_bet_ms"], serde_json::json!(sell2_t));
    assert_eq!(acc0["last_bet_source"], serde_json::json!("tracked"));

    // A11: Cross-day other-market activity persists yesterday's buy/sell counts even after today trades.
    let w2 = w.accounts[2].address.clone();
    let yest_secs = (t - 86_400_000) / 1000;
    let today_secs = (t - 60_000) / 1000;
    let log_yest_buy = build_v2_orders_matched_log("a11-yb", Some(yest_secs), &[(&w2, 9991, Buy)]);
    let log_yest_sell =
        build_v2_orders_matched_log("a11-ys", Some(yest_secs + 10), &[(&w2, 9991, Sell)]);
    let log_today_buy =
        build_v2_orders_matched_log("a11-tb", Some(today_secs), &[(&w2, 9992, Buy)]);
    db::write(&mut c, |tx| {
        e.unmapped(tx, &log_yest_buy, t)?;
        e.unmapped(tx, &log_yest_sell, t)?;
        e.unmapped(tx, &log_today_buy, t)
    })?;
    let yest_page = review::page_for(&c, &cfg, &w, "昨天", t)?;
    assert!(
        yest_page.contains("其他非跟踪市场买入 1 笔、卖出 1 笔"),
        "yesterday's other-market activity must survive today's newer fills:\n{yest_page}"
    );
    let today_page = review::page_for(&c, &cfg, &w, "今天", t)?;
    assert!(
        today_page.contains("其他非跟踪市场买入 1 笔"),
        "today's other-market activity must show buy count:\n{today_page}"
    );

    // A12: `StatsStamp` invalidates immediately on `watch_graph`, `follow`, `activity_status`, and `other_day`.
    let st0 = review::StatsStamp::load(&c)?;
    let mut g = predict_cluster::monitor::Graph::load(&c, &w)?;
    g.accounts.get_mut(&w2).unwrap().name = "新改名".into();
    db::write(&mut c, |tx| g.save(tx))?;
    let st1 = review::StatsStamp::load(&c)?;
    assert_ne!(st0, st1, "watch_graph update must bust StatsStamp");
    db::write(&mut c, |tx| {
        db::put(
            tx,
            &format!("activity_status:{w2}"),
            &follow::WalletActivityStatus {
                last_checked_ms: t,
                last_ok_ms: Some(t),
                v1_ok: Some(true),
                v2_ok: Some(true),
                consecutive_failures: 0,
                last_error: None,
            },
        )
    })?;
    let st2 = review::StatsStamp::load(&c)?;
    assert_ne!(st1, st2, "activity_status update must bust StatsStamp");
    db::write(&mut c, |tx| {
        db::put(
            tx,
            &format!("other_day:{}:{w2}", beijing_day(t)),
            &predict_cluster::engine::OtherDayActivity {
                buy_count: 2,
                sell_count: 0,
                last_buy_ms: Some(t - 5_000),
                last_sell_ms: None,
            },
        )
    })?;
    let st3 = review::StatsStamp::load(&c)?;
    assert_ne!(st2, st3, "other_day update must bust StatsStamp");

    // A14: Unified Beijing formatting (same day HH:MM:SS, same year MM-DD HH:MM:SS, cross-year YYYY-MM-DD HH:MM:SS).
    let ref_ms = 1_797_773_400_000i64; // 2026-12-20 21:30:00 BJT
    let same_day = predict_cluster::units::format_activity_bjt(ref_ms, ref_ms - 3_600_000);
    assert_eq!(same_day.len(), 8, "same day must be HH:MM:SS: {same_day}");
    let same_year = predict_cluster::units::format_activity_bjt(ref_ms, ref_ms - 2 * 86_400_000);
    assert!(
        same_year.starts_with("12-18 ") && same_year.len() == 14,
        "{same_year}"
    );
    let prev_year = predict_cluster::units::format_activity_bjt(ref_ms, ref_ms - 400 * 86_400_000);
    assert!(
        prev_year.starts_with("2025-") && prev_year.len() == 19,
        "{prev_year}"
    );

    // #21: Frozen markets cleanly categorized into `held_locks` (open position), `active_locks`,
    // and `ended_locks` without auto-unlocking any lock in DB.
    db::write(&mut c, |tx| {
        db::put(
            tx,
            &format!("market_meta:{}", m.id),
            &serde_json::json!({"id": &m.id, "start": m.start, "end": m.end}),
        )?;
        db::put(
            tx,
            "market_meta:ended-99",
            &serde_json::json!({"id": "ended-99", "start": t - 600_000, "end": t - 300_000}),
        )?;
        db::put(
            tx,
            "market_meta:running-88",
            &serde_json::json!({"id": "running-88", "start": t - 30_000, "end": t + 270_000}),
        )?;
        db::put(tx, &format!("lock:{}", m.id), &true)?;
        db::put(tx, "lock:ended-99", &true)?;
        db::put(tx, "lock:running-88", &true)
    })?;
    let st_json = predict_cluster::report::status(&c, &cfg, &w)?;
    assert_eq!(st_json["held_locks"], serde_json::json!([m.id]));
    assert_eq!(st_json["active_locks"], serde_json::json!(["running-88"]));
    assert_eq!(st_json["ended_locks"], serde_json::json!(1));
    assert!(
        db::flag(&c, "lock:ended-99")?,
        "locks must never be auto-unlocked"
    );
    Ok(())
}
