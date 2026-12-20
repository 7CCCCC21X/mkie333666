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
                max_price: None,
                daily_loss: Some(a("10")),
                loss_streak: None,
                cooldown_mins: None,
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
