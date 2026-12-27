//! Comprehensive offline regression test suite for the `61c9561` 35-item safety audit
//! (`A01`–`A15`, `B01`–`B15`, `C01`–`C05`) and the Web Console Review-page hang fixes.
//!
//! Strictly offline: zero real network calls, zero live orders, zero secrets touched.

use anyhow::Result;
use predict_cluster::{
    config::{Config, Watchlist, read_json},
    db::{self, Control},
    engine::{self, Engine, ExitGap, Observation, PendingExit},
    follow::{self, By, Item},
    net_pos::{self, GapLot, NetTrackState, TakeoverSnapshot, manual_takeover_checked},
    orders::{self, Intent, OrderFillTracker, Portfolio, Receipt, Status, UnredeemedLot},
    protocol::{Book, Direction, Fill, Log, Market, Protocol, Side, keccak},
    replay::Simulation,
    review,
    risk::{self, AddLimit, CopyMode, Risk, SizingMode, WalletRule},
    study::{self, TimelineMarket},
    units::{Amount, ZERO, beijing_day, now},
};
use rusqlite::{Connection, params};
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

fn a(s: &str) -> Amount {
    s.parse().expect("valid decimal amount")
}

fn fixture_market(id: &str, start: i64) -> Result<Market> {
    let mut m = read_json::<Simulation>("simulation.json")?.market(Path::new("fixtures"))?;
    m.id = id.to_owned();
    m.start = start;
    m.end = start + m.seconds * 1000;
    m.valid_until = m.end;
    m.fee_rate_bps = 0;
    m.fee_exponent = 0;
    Ok(m)
}

fn predict_v2_market(id: &str, start: i64, fee_bps: u32, fee_exp: u32) -> Result<Market> {
    let mut m = fixture_market(id, start)?;
    m.protocol = Protocol::Predict;
    m.fee_rate_bps = fee_bps;
    m.fee_exponent = fee_exp;
    Ok(m)
}

fn book_with(time: i64, asks: &[(&str, &str)], bids: &[(&str, &str)]) -> Book {
    Book {
        time,
        asks: asks.iter().map(|(p, q)| (a(p), a(q))).collect(),
        bids: bids.iter().map(|(p, q)| (a(p), a(q))).collect(),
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
    let tx = keccak(format!("audit61-tx:{}:{wallet}:{seq}", m.id));
    Fill {
        id: format!("56:{tx}:{seq}"),
        tx,
        hash: keccak(format!("audit61-ord:{}:{wallet}:{seq}", m.id)),
        block: 1000 + seq,
        index: seq,
        time,
        market: m.id.clone(),
        wallet: wallet.to_owned(),
        taker: true,
        side,
        dir,
        cash,
        qty,
        fee: ZERO,
        fee_in_cash: false,
    }
}

fn encode_log(m: &Market, f: &Fill) -> Log {
    let token = m
        .tokens
        .iter()
        .find(|(_, d)| **d == f.dir)
        .expect("token for dir")
        .0
        .parse::<ethnum::U256>()
        .expect("u256 token");
    let (maker_asset, taker_asset, maker_amt, taker_amt) = match f.side {
        Side::Buy => (ethnum::U256::ZERO, token, f.cash.0, f.qty.0),
        Side::Sell => (token, ethnum::U256::ZERO, f.qty.0, f.cash.0),
    };
    Log {
        address: m.exchange.clone(),
        transaction_hash: f.tx.clone(),
        block_number: format!("0x{:x}", f.block),
        log_index: format!("0x{:x}", f.index),
        block_timestamp: Some(format!("0x{:x}", f.time / 1000)),
        block_hash: Some(keccak(format!("blk:{}", f.block))),
        removed: false,
        topics: vec![
            predict_cluster::protocol::FILLED.clone(),
            f.hash.clone(),
            predict_cluster::protocol::topic_address(&f.wallet),
            predict_cluster::protocol::topic_address(&m.exchange),
        ],
        data: format!(
            "0x{maker_asset:064x}{taker_asset:064x}{maker_amt:064x}{taker_amt:064x}{:064x}",
            0u128
        ),
    }
}

fn load_intent(c: &Connection, hash: &str) -> Result<Intent> {
    let raw: String = c.query_row("SELECT data FROM intents WHERE hash=?", [hash], |r| {
        r.get(0)
    })?;
    Ok(serde_json::from_str(&raw)?)
}

fn seed_live_funds(c: &Connection, m: &Market, cash: Amount, t: i64) -> Result<()> {
    db::put(c, "live", &true)?;
    db::put(c, "funds_ready", &true)?;
    db::put(c, "execution_cash", &cash)?;
    db::put(
        c,
        &format!("funds:{}", m.id),
        &serde_json::json!({
            "time": t,
            "height": 1000u64,
            "cash": cash,
            "allowance": cash,
            "can_sell": true,
            "up": ZERO,
            "down": ZERO,
            "nonce": "0",
            "orders_clear": true,
        }),
    )?;
    Ok(())
}

/// A01: Target sells / goes flat while our BUY intent is still PENDING.
/// Verifies `in_flight_buy_sell` + deferred `PendingExit` are recorded, reconciling the filled BUY
/// immediately rescales `goal` to 0, records `exit_gap`, pauses new opening, and
/// `drain_pending_exits` subsequently exits the stranded shares cleanly.
#[test]
fn a01_in_flight_buy_target_sell_queues_deferred_exit_and_closes_orphan() -> Result<()> {
    let mut cfg = Config::load("config.json")?;
    cfg.cash = a("500");
    cfg.fixed = a("10");
    cfg.ratio = ZERO;
    cfg.max_order = a("50");
    cfg.max_market = a("100");
    cfg.max_markets = 3;
    cfg.loss = a("500");
    let w = Watchlist::load("watchlist.json")?;
    let wa = w.accounts[0].address.clone();
    let t = now();
    let m = fixture_market("6100001", t - 30_000)?;
    let b = book_with(t, &[("0.50", "500")], &[("0.49", "500")]);
    let mut c = db::memory()?;
    let configured = follow::configured(&cfg, &w, false);
    // 1. Reserve a PENDING BUY intent (20 shares @ 0.50 = 10 U) after target bought 1000 shares.
    let f_buy = mk_fill(&m, &wa, 1, Direction::U, Side::Buy, a("500"), a("1000"), t);
    let q_buy = orders::quote(&m, &b, Direction::U, Side::Buy, a("10"), a("0.51"))?;
    let i_buy = Intent::plan(&f_buy, 1, a("10"), a("0.51"), a("0.50"), q_buy);
    let buy_hash = i_buy.hash.clone();
    db::write(&mut c, |tx| {
        follow::adopt(tx, &cfg, &w, &configured, t)?;
        let mut r = Risk::of(&cfg);
        r.instant_follow = true;
        db::put(tx, "risk", &r)?;
        Engine::verify_target(tx, &m.id, &wa, 1001, [a("1000"), ZERO], t)?;
        assert!(i_buy.reserve(tx)?);
        Ok(())
    })?;
    assert!(db::pending(&c, Some(&m.id))?);

    let e = Engine::new(&cfg, &w);
    // 2. While BUY is still PENDING, target sells all 1000 shares!
    let f_sell = mk_fill(
        &m,
        &wa,
        2,
        Direction::U,
        Side::Sell,
        a("490"),
        a("1000"),
        t + 200,
    );
    let log_sell = encode_log(&m, &f_sell);
    let d2 = db::write(&mut c, |tx| {
        e.ingest(
            tx,
            Observation {
                fill: &f_sell,
                market: &m,
                book: Some(&b),
                observed: t + 200,
                now: t + 200,
                history: false,
            },
            &log_sell,
        )
    })?;
    assert_eq!(d2.reason, "等待退出排队");
    let if_key = orders::in_flight_buy_sell_key(&m.id, &wa, Direction::U);
    assert!(db::get::<orders::InFlightBuySell>(&c, &if_key)?.is_some());
    let queued = engine::load_pending_exits(&c)?;
    assert_eq!(queued.len(), 1);
    assert!(queued[0].deferred_for_pending_buy);

    // 3. BUY unexpectedly fills on-chain -> reconcile must detect `in_flight_buy_sell`, set goal=0,
    //    write `exit_gap`, and pause new opening!
    db::write(&mut c, |tx| {
        orders::reconcile(
            tx,
            &cfg,
            &buy_hash,
            Status::Filled,
            Receipt {
                cash: a("10"),
                qty: a("20"),
                fee_asset: ZERO,
            },
            t + 500,
        )
    })?;
    assert!(
        db::flag(&c, "pause")?,
        "in-flight buy+sell must pause opening"
    );
    assert_eq!(
        db::get::<Amount>(&c, &format!("goal:{}:U", m.id))?,
        Some(ZERO),
        "goal must be rescaled to 0 on target flat"
    );
    let gap = db::get::<ExitGap>(&c, &format!("exit_gap:{}", m.id))?
        .expect("exit_gap must be recorded for stranded shares");
    assert_eq!(gap.gap_qty, a("20"));

    // 4. Drain pending exits -> closes all 20 stranded orphan shares cleanly!
    let drained = db::write(&mut c, |tx| {
        e.drain_pending_exits(tx, &m, Some(&b), t + 600)
    })?;
    assert_eq!(
        drained.len(),
        1,
        "deferred exit must drain once buy completes"
    );
    assert_eq!(drained[0].reason, "SELL");
    let sell_intent = load_intent(&c, drained[0].intent.as_deref().unwrap())?;
    assert_eq!(sell_intent.side, Side::Sell);
    assert_eq!(sell_intent.expected.qty, a("20"));
    let p_after = Portfolio::load(&c, &cfg, t + 600)?;
    assert!(
        p_after.positions.get(&m.id).is_none_or(|p| p.qty == ZERO),
        "stranded orphan shares must be completely closed"
    );
    Ok(())
}

/// A02 & A11: Overlapping sequential sells by the SAME leader merge cleanly in `pending_exits`,
/// and queue saturation past `MAX_PENDING_EXITS` (200) fails closed (freezes + pauses + writes
/// `exit_gap`, without mutating `goal`).
#[test]
fn a02_a11_same_leader_sell_merge_and_queue_saturation_fail_closed() -> Result<()> {
    let mut cfg = Config::load("config.json")?;
    cfg.cash = a("500");
    cfg.fixed = a("20");
    cfg.ratio = ZERO;
    cfg.max_order = a("50");
    cfg.max_market = a("100");
    cfg.max_markets = 3;
    cfg.loss = a("500");
    let w = Watchlist::load("watchlist.json")?;
    let wa = w.accounts[0].address.clone();
    let t = now();
    let m = fixture_market("6100002", t - 30_000)?;
    let b = book_with(t, &[("0.50", "500")], &[("0.49", "500")]);
    let mut c = db::memory()?;
    let configured = follow::configured(&cfg, &w, false);
    db::write(&mut c, |tx| {
        follow::adopt(tx, &cfg, &w, &configured, t)?;
        let mut r = Risk::of(&cfg);
        r.instant_follow = true;
        db::put(tx, "risk", &r)?;
        Engine::verify_target(tx, &m.id, &wa, 999, [ZERO, ZERO], t)?;
        Ok(())
    })?;

    let e = Engine::new(&cfg, &w);
    // Open 40 shares (20 U @ 0.50) in paper mode.
    let f_buy = mk_fill(&m, &wa, 1, Direction::U, Side::Buy, a("500"), a("1000"), t);
    let d_buy = db::write(&mut c, |tx| {
        e.ingest(
            tx,
            Observation {
                fill: &f_buy,
                market: &m,
                book: Some(&b),
                observed: t,
                now: t,
                history: false,
            },
            &encode_log(&m, &f_buy),
        )
    })?;
    assert_eq!(d_buy.reason, "BUY");

    // Simulate Sell #1 (target sells 250 -> 750 remaining) in flight as a PENDING SELL intent (10 shares).
    let f_s1 = mk_fill(
        &m,
        &wa,
        2,
        Direction::U,
        Side::Sell,
        a("122.5"),
        a("250"),
        t + 300,
    );
    let q_s1 = orders::quote(&m, &b, Direction::U, Side::Sell, a("10"), a("0.48"))?;
    let i_s1 = Intent::plan(&f_s1, 2, a("10"), a("0.48"), a("0.49"), q_s1);
    let sell1_hash = i_s1.hash.clone();
    db::write(&mut c, |tx| {
        db::put(
            tx,
            &format!("target:{}:{wa}", m.id),
            &serde_json::json!({"up": a("750"), "down": ZERO, "last": [1002u64, 2u64], "last_sub": 0u64}),
        )?;
        db::put(tx, &format!("goal:{}:U", m.id), &a("30"))?;
        assert!(i_s1.reserve(tx)?);
        Ok(())
    })?;

    // Sell #2 & #3 from SAME leader while Sell #1 is PENDING: must queue & merge (never drop!).
    let f_s2 = mk_fill(
        &m,
        &wa,
        3,
        Direction::U,
        Side::Sell,
        a("122.5"),
        a("250"),
        t + 400,
    );
    let d_s2 = db::write(&mut c, |tx| {
        e.ingest(
            tx,
            Observation {
                fill: &f_s2,
                market: &m,
                book: Some(&b),
                observed: t + 400,
                now: t + 400,
                history: false,
            },
            &encode_log(&m, &f_s2),
        )
    })?;
    assert_eq!(d_s2.reason, "等待退出排队");
    let f_s3 = mk_fill(
        &m,
        &wa,
        4,
        Direction::U,
        Side::Sell,
        a("245"),
        a("500"),
        t + 500,
    );
    let d_s3 = db::write(&mut c, |tx| {
        e.ingest(
            tx,
            Observation {
                fill: &f_s3,
                market: &m,
                book: Some(&b),
                observed: t + 500,
                now: t + 500,
                history: false,
            },
            &encode_log(&m, &f_s3),
        )
    })?;
    assert_eq!(d_s3.reason, "等待退出排队");
    let q = engine::load_pending_exits(&c)?;
    assert_eq!(
        q.len(),
        1,
        "same-leader overlapping sells must merge into 1 entry"
    );
    assert_eq!(
        q[0].target_after, ZERO,
        "merged exit must reflect final flat target"
    );

    // Reconcile Sell #1 (10 shares sold, 30 left) and drain merged exit -> sells remaining 30!
    db::write(&mut c, |tx| {
        orders::reconcile(
            tx,
            &cfg,
            &sell1_hash,
            Status::Filled,
            Receipt {
                cash: a("4.9"),
                qty: a("10"),
                fee_asset: ZERO,
            },
            t + 600,
        )
    })?;
    let drained = db::write(&mut c, |tx| {
        e.drain_pending_exits(tx, &m, Some(&b), t + 650)
    })?;
    assert_eq!(drained.len(), 1);
    let sell2_intent = load_intent(&c, drained[0].intent.as_deref().unwrap())?;
    assert_eq!(sell2_intent.expected.qty, a("30"));

    // A11: Queue saturation test (200 distinct entries already queued -> 201st fails closed!).
    let mut fake_queue: Vec<PendingExit> = Vec::new();
    for idx in 0..200u64 {
        let mut pf = f_s2.clone();
        pf.market = format!("990{idx:03}");
        pf.id = format!("sat-{idx}");
        fake_queue.push(PendingExit {
            market_id: pf.market.clone(),
            fill: pf,
            target_before: a("100"),
            target_after: ZERO,
            observed_ms: t + 700,
            queued_ms: t + 700,
            attempts: 0,
            deferred_for_pending_buy: false,
            ours: None,
            retry_ms: 0,
            waiting: engine::ExitWait::Order,
            detail: String::new(),
            sources: false,
            rest: false,
            book_from: 0,
        });
    }
    db::put(&c, "pending_exits", &fake_queue)?;
    let m2 = fixture_market("6100201", t - 20_000)?;
    db::write(&mut c, |tx| {
        Engine::verify_target(tx, &m2.id, &wa, 1005, [a("100"), ZERO], t + 700)?;
        let mut p = Portfolio::load(tx, &cfg, t + 700)?;
        p.positions.insert(
            m2.id.clone(),
            orders::Position {
                leader: wa.clone(),
                dir: Direction::U,
                qty: a("10"),
                basis: a("5"),
                spent: a("5"),
                opens: 1,
                adds: 0,
                last_buy_ms: t,
                buy_order_hashes: Vec::new(),
                sold: false,
                seq: 1,
                leg_cost: a("5"),
                leg_proceeds: ZERO,
                buy_fee_shares: ZERO,
                rebate_shares: ZERO,
                buy_proof_height: 0,
                rebate_checked_height: 0,
                pre_buy_shares: ZERO,
            },
        );
        p.save(tx)?;
        db::put(tx, &format!("goal:{}:U", m2.id), &a("10"))?;
        let dummy_f = mk_fill(
            &m2,
            &wa,
            9,
            Direction::U,
            Side::Buy,
            a("5"),
            a("10"),
            t + 700,
        );
        let q_d = orders::quote(&m2, &b, Direction::U, Side::Buy, a("5"), a("0.51"))?;
        let i_d = Intent::plan(&dummy_f, 1, a("5"), a("0.51"), a("0.50"), q_d);
        assert!(i_d.reserve(tx)?);
        Ok(())
    })?;
    let f_overflow = mk_fill(
        &m2,
        &wa,
        10,
        Direction::U,
        Side::Sell,
        a("49"),
        a("100"),
        t + 800,
    );
    let d_ov = db::write(&mut c, |tx| {
        e.ingest(
            tx,
            Observation {
                fill: &f_overflow,
                market: &m2,
                book: Some(&b),
                observed: t + 800,
                now: t + 800,
                history: false,
            },
            &encode_log(&m2, &f_overflow),
        )
    })?;
    assert_eq!(
        d_ov.reason, "冻结",
        "201st exit must fail closed, never silently drop"
    );
    assert!(db::flag(&c, "pause")?);
    assert!(db::get::<ExitGap>(&c, &format!("exit_gap:{}", m2.id))?.is_some());
    assert_eq!(
        db::get::<Amount>(&c, &format!("goal:{}:U", m2.id))?,
        Some(a("10")),
        "goal must remain untouched when queue saturation rejects exit"
    );
    Ok(())
}

/// A04: Exhaustive 24-combination add-on switch matrix (`net_mode` × `net_continuous_add` ×
/// `global max_adds` × `wallet max_adds`).
#[test]
fn a04_exhaustive_24_combo_addon_matrix() -> Result<()> {
    let cfg = Config::load("config.json")?;
    let mut checked = 0usize;
    for net_mode in [false, true] {
        for net_cont in [false, true] {
            for global_max in [0u32, 2u32] {
                for wallet_max in [None, Some(0u32), Some(1u32)] {
                    let mut r = Risk::of(&cfg);
                    r.net_continuous_add = net_cont;
                    r.max_adds = global_max;
                    let wr = wallet_max.map(|m| WalletRule {
                        max_adds: Some(m),
                        ..Default::default()
                    });
                    let got = r.effective_add_limit(net_mode, wr.as_ref());
                    let expected = if !net_mode {
                        if global_max == 0 || wallet_max == Some(0) {
                            AddLimit::Disabled
                        } else {
                            AddLimit::Max(wallet_max.map_or(global_max, |w| global_max.min(w)))
                        }
                    } else if !net_cont || wallet_max == Some(0) {
                        AddLimit::Disabled
                    } else {
                        match (global_max, wallet_max) {
                            (0, None) => AddLimit::Unlimited,
                            (0, Some(w)) => AddLimit::Max(w),
                            (g, None) => AddLimit::Max(g),
                            (g, Some(w)) => AddLimit::Max(g.min(w)),
                        }
                    };
                    assert_eq!(
                        got, expected,
                        "mismatch for net_mode={net_mode} net_cont={net_cont} g={global_max} w={wallet_max:?}"
                    );
                    checked += 1;
                }
            }
        }
    }
    assert_eq!(checked, 24);
    Ok(())
}

/// A05: Segmented `OrderFillTracker` never retroactively recalculates earlier fills of the same
/// `order_hash` when copy ratio changes mid-order.
#[test]
fn a05_order_fill_tracker_segmented_mid_order_ratio_change() -> Result<()> {
    let mut tr = OrderFillTracker::default();
    // Fill #1: cumulative 1000 shares @ 5% -> delta_source=1000, delta_copy=50.
    let (s1, c1) = tr.apply_cumulative(a("1000"), a("0.05"))?;
    assert_eq!(s1, a("1000"));
    assert_eq!(c1, a("50"));

    // Ratio raised mid-order to 10%! Fill #2: cumulative 2000 -> delta_source=1000, delta_copy=100 (NOT 150)!
    let (s2, c2) = tr.apply_cumulative(a("2000"), a("0.10"))?;
    assert_eq!(s2, a("1000"));
    assert_eq!(
        c2,
        a("100"),
        "mid-order ratio change must apply ONLY to new segment"
    );

    // Ratio lowered mid-order to 2%! Fill #3: cumulative 2500 -> delta_source=500, delta_copy=10!
    let (s3, c3) = tr.apply_cumulative(a("2500"), a("0.02"))?;
    assert_eq!(s3, a("500"));
    assert_eq!(c3, a("10"));
    Ok(())
}

/// A06, A13, B06: Composite wallet-ratio revision detects concurrent global Risk edits,
/// orphan `TargetNetPosition` without ratio under fixed global mode is rejected,
/// and `future_only` ratio preview uses `effective_target_qty = target - baseline`.
#[test]
fn a06_a13_b06_composite_revision_orphan_net_mode_and_future_only_preview() -> Result<()> {
    let mut cfg = Config::load("config.json")?;
    cfg.ratio = a("0.05");
    cfg.fixed = a("10");
    cfg.max_order = a("50");
    cfg.max_market = a("200");
    cfg.loss = a("500");
    let w = Watchlist::load("watchlist.json")?;
    let wa = w.accounts[0].address.clone();
    let t = now();
    let mut c = db::memory()?;
    let configured = follow::configured(&cfg, &w, false);
    db::write(&mut c, |tx| {
        follow::adopt(tx, &cfg, &w, &configured, t)?;
        let mut r = Risk::of(&cfg);
        r.sizing_mode = SizingMode::TargetNetPosition;
        r.ratio = a("0.05");
        db::put(tx, "risk", &r)?;
        Ok(())
    })?;

    // B06: Seed target=1400 with `future_only` takeover baseline=1000 -> effective_target=400!
    let m = fixture_market("6100006", t - 10_000)?;
    db::write(&mut c, |tx| {
        Engine::verify_target(tx, &m.id, &wa, 1000, [a("1400"), ZERO], t)?;
        let mut st = NetTrackState::new(&m.id, &wa, Direction::U, t);
        st.taken_over = true;
        st.takeover_mode = Some("future_only".into());
        st.baseline_target_qty = a("1000");
        st.last_target_qty = a("1400");
        st.save(tx)?;
        Ok(())
    })?;
    let pv = risk::preview_wallet_ratio_change(&c, &cfg, &wa, Some(a("0.10")), "next_trade", t)?;
    assert_eq!(pv["total_target_qty"], serde_json::json!("1400"));
    assert_eq!(pv["total_effective_target_qty"], serde_json::json!("400"));
    assert_eq!(pv["total_old_desired_qty"], serde_json::json!("20")); // 400 * 5%
    assert_eq!(pv["total_new_desired_qty"], serde_json::json!("40")); // 400 * 10%
    let composite_rev = pv["revision"].as_str().unwrap().to_owned();
    assert!(
        composite_rev.contains(':'),
        "revision must bind rules:global_risk"
    );

    // A06: Edit global risk concurrently -> committing with stale composite revision MUST fail!
    db::write(&mut c, |tx| {
        let mut r = Risk::load(tx, &cfg)?;
        r.ratio = a("0.02");
        db::put(tx, "risk", &r)?;
        Ok(())
    })?;
    let err = db::write(&mut c, |tx| {
        risk::set_wallet_ratio_checked(
            tx,
            &cfg,
            &wa,
            Some(a("0.10")),
            "next_trade",
            &composite_rev,
            "网页控制台",
            t + 100,
        )
    })
    .unwrap_err();
    assert!(
        format!("{err:#}").contains("全局风控") || format!("{err:#}").contains("其他窗口"),
        "stale global risk must reject ratio commit: {err:#}"
    );

    // A13: Switch global risk to fixed mode (`ratio = 0`) and try saving TargetNetPosition with ratio=None -> rejected!
    db::write(&mut c, |tx| {
        let mut r = Risk::load(tx, &cfg)?;
        r.ratio = ZERO;
        r.sizing_mode = SizingMode::TargetCash;
        db::put(tx, "risk", &r)?;
        Ok(())
    })?;
    let rev_now = risk::wallet_ratio_revision(&c, &cfg)?;
    let bad_rule = WalletRule {
        sizing_mode: Some(SizingMode::TargetNetPosition),
        ratio: None,
        ..Default::default()
    };
    let err_a13 = db::write(&mut c, |tx| {
        risk::set_wallet_rule_checked_with_risk(tx, &cfg, &wa, Some(bad_rule), &rev_now, t + 200)
    })
    .unwrap_err();
    assert!(
        format!("{err_a13:#}").contains("固定金额"),
        "A13 must reject orphan TargetNetPosition without ratio under fixed global: {err_a13:#}"
    );
    Ok(())
}

/// A07 & B08: Takeover snapshot token enforces session, TTL, round_id, target_qty, and risk_version;
/// unfollowing revokes unused `taken_over`; deleting a wallet with a `WalletRule` requires
/// `wallet_rules_revision` and audits `wiped_rules`.
#[test]
fn a07_b08_takeover_snapshot_binding_revocation_and_delete_rules_revision() -> Result<()> {
    let mut cfg = Config::load("config.json")?;
    cfg.ratio = a("0.05");
    cfg.max_order = a("50");
    cfg.max_market = a("200");
    cfg.loss = a("500");
    let w = Watchlist::load("watchlist.json")?;
    let wa = w.accounts[0].address.clone();
    let t = now();
    let m = fixture_market("6100007", t - 10_000)?;
    let mut c = db::memory()?;
    let configured = follow::configured(&cfg, &w, false);
    db::write(&mut c, |tx| {
        follow::adopt(tx, &cfg, &w, &configured, t)?;
        let mut r = Risk::of(&cfg);
        r.sizing_mode = SizingMode::TargetNetPosition;
        r.ratio = a("0.05");
        r.allow_manual_takeover = true;
        db::put(tx, "risk", &r)?;
        Engine::verify_target(tx, &m.id, &wa, 1000, [a("1000"), ZERO], t)?;
        let mut st = NetTrackState::new(&m.id, &wa, Direction::U, t);
        st.waiting_new_round = true;
        st.last_target_qty = a("1000");
        st.save(tx)?;
        Ok(())
    })?;

    let sess_a = "sess-a";
    let pv = manual_takeover_checked(
        &c,
        &cfg,
        &m.id,
        &wa,
        Direction::U,
        "future_only",
        true,
        sess_a,
        None,
        t,
    )?;
    let snap = TakeoverSnapshot {
        snapshot_token: pv["snapshot_token"].as_str().unwrap().to_owned(),
        session_hash: sess_a.to_owned(),
        round_id: pv["round_id"].as_u64().map(|v| v as u32),
        preview_ms: pv["preview_ms"].as_i64(),
        expires_ms: pv["expires_ms"].as_i64(),
        target_qty: pv["target_qty"].as_str().and_then(|s| s.parse().ok()),
        our_qty: pv["our_qty"].as_str().and_then(|s| s.parse().ok()),
        ratio: pv["ratio"].as_str().and_then(|s| s.parse().ok()),
        risk_version: pv["risk_version"].as_u64(),
    };
    let expires_ms = snap.expires_ms.unwrap();
    // Wrong session rejected:
    assert!(
        manual_takeover_checked(
            &c,
            &cfg,
            &m.id,
            &wa,
            Direction::U,
            "future_only",
            false,
            "sess-b",
            Some(&snap),
            t + 100,
        )
        .is_err()
    );
    // Expired TTL rejected:
    assert!(
        manual_takeover_checked(
            &c,
            &cfg,
            &m.id,
            &wa,
            Direction::U,
            "future_only",
            false,
            sess_a,
            Some(&snap),
            expires_ms + 1,
        )
        .is_err()
    );
    // Valid commit succeeds:
    manual_takeover_checked(
        &c,
        &cfg,
        &m.id,
        &wa,
        Direction::U,
        "future_only",
        false,
        sess_a,
        Some(&snap),
        t + 100,
    )?;
    let st1 = NetTrackState::load(&c, &m.id, &wa, Direction::U)?.unwrap();
    assert!(st1.taken_over && !st1.waiting_new_round);

    // A07: Unfollowing revokes unused `taken_over`!
    let frev = follow::revision(&c, &cfg, &w)?;
    db::write(&mut c, |tx| {
        follow::change_checked(
            tx,
            &cfg,
            &w,
            &[Item {
                address: wa.clone(),
                name: String::new(),
                follow: false,
            }],
            By::Web,
            t + 200,
            &frev,
        )?;
        Ok(())
    })?;
    let st2 = NetTrackState::load(&c, &m.id, &wa, Direction::U)?.unwrap();
    assert!(
        !st2.taken_over,
        "unfollow must revoke unused manual takeover"
    );

    // B08: Assign an independent rule + gap lot to `wa`, then verify delete refuses missing/stale
    // `wallet_rules_revision` and succeeds + clears rule + gaps + audits `wiped_rules` with exact revision!
    let rrev0 = risk::wallet_rules_hash(&risk::wallet_rules(&c)?)?;
    db::write(&mut c, |tx| {
        risk::set_wallet_rule_checked(
            tx,
            &wa,
            Some(WalletRule {
                ratio: Some(a("0.08")),
                ..Default::default()
            }),
            &rrev0,
            t + 300,
        )?;
        let mut st = NetTrackState::load(tx, &m.id, &wa, Direction::U)?.unwrap();
        st.push_gap(GapLot {
            source_fill_id: "g-del".into(),
            created_ms: t + 300,
            max_price: a("0.55"),
            remaining_shares: a("10"),
            round_id: st.round_id,
            reason: "miss".into(),
            target_qty_at_miss: a("1000"),
            signal: None,
            orders: Vec::new(),
        });
        st.save(tx)?;
        Ok(())
    })?;
    let frev2 = follow::revision(&c, &cfg, &w)?;
    // Missing wallet_rules_revision must be rejected when wallet owns a rule!
    assert!(
        db::write(&mut c, |tx| {
            follow::delete_accounts_checked_with_rules(
                tx,
                &cfg,
                &w,
                std::slice::from_ref(&wa),
                By::Web,
                t + 400,
                &frev2,
                None,
            )
        })
        .is_err()
    );
    // Stale wallet_rules_revision rejected!
    assert!(
        db::write(&mut c, |tx| {
            follow::delete_accounts_checked_with_rules(
                tx,
                &cfg,
                &w,
                std::slice::from_ref(&wa),
                By::Web,
                t + 400,
                &frev2,
                Some(&rrev0),
            )
        })
        .is_err()
    );
    let rrev1 = risk::wallet_rules_hash(&risk::wallet_rules(&c)?)?;
    db::write(&mut c, |tx| {
        follow::delete_accounts_checked_with_rules(
            tx,
            &cfg,
            &w,
            std::slice::from_ref(&wa),
            By::Web,
            t + 400,
            &frev2,
            Some(&rrev1),
        )?;
        Ok(())
    })?;
    assert!(
        !risk::wallet_rules(&c)?.contains_key(&wa),
        "deleted wallet rule must be wiped"
    );
    assert!(
        NetTrackState::load(&c, &m.id, &wa, Direction::U)?
            .is_none_or(|s| s.pending_gaps.is_empty()),
        "deleted wallet pending gaps must be cleared"
    );
    let audit_body: String = c.query_row(
        "SELECT data FROM audit WHERE kind='delete_account' ORDER BY id DESC LIMIT 1",
        [],
        |r| r.get(0),
    )?;
    assert!(
        audit_body.contains("wiped_rules"),
        "delete audit must record wiped_rules: {audit_body}"
    );
    Ok(())
}

/// A08, A09, A10, B02, B03, B04, B10, B13: Core engine, fee-cap, round-isolation, streak,
/// cross-day attribution, and abnormal-fee lock regressions.
#[test]
fn a08_a09_a10_b02_b03_b04_b10_b13_engine_and_orders_safety() -> Result<()> {
    let mut cfg = Config::load("config.json")?;
    cfg.cash = a("500");
    cfg.fixed = a("10");
    cfg.ratio = a("0.05");
    cfg.max_order = a("50");
    cfg.max_market = a("200");
    cfg.max_markets = 3;
    cfg.loss = a("500");
    let w = Watchlist::load("watchlist.json")?;
    let wa = w.accounts[0].address.clone();
    let wb = w.accounts[1].address.clone();
    let t = now();

    // A09 & B13: Predict v2 fee reserve counted against wallet `max_open_cost`, and abnormal fee
    // receipt triggers lock + pause + `abnormal_fee` audit!
    {
        let mut c = db::memory()?;
        let m_v2 = predict_v2_market("6100009", t - 10_000, 200, 1)?; // 2% fee
        let b_v2 = book_with(t, &[("0.50", "500")], &[("0.49", "500")]);
        let configured = follow::configured(&cfg, &w, false);
        db::write(&mut c, |tx| {
            follow::adopt(tx, &cfg, &w, &configured, t)?;
            let mut r = Risk::of(&cfg);
            r.instant_follow = true;
            r.ratio = ZERO;
            r.fixed = a("10");
            db::put(tx, "risk", &r)?;
            risk::set_wallet_rule(
                tx,
                &wa,
                Some(WalletRule {
                    max_open_cost: Some(a("10.05")), // 10 U + v2 fee 0.10 U = 10.10 U > 10.05 U!
                    ..Default::default()
                }),
                t,
            )?;
            Engine::verify_target(tx, &m_v2.id, &wa, 1000, [ZERO, ZERO], t)?;
            Ok(())
        })?;
        let e = Engine::new(&cfg, &w);
        let f_v2 = mk_fill(
            &m_v2,
            &wa,
            1,
            Direction::U,
            Side::Buy,
            a("500"),
            a("1000"),
            t,
        );
        let d_v2 = db::write(&mut c, |tx| {
            e.ingest(
                tx,
                Observation {
                    fill: &f_v2,
                    market: &m_v2,
                    book: Some(&b_v2),
                    observed: t,
                    now: t,
                    history: false,
                },
                &encode_log(&m_v2, &f_v2),
            )
        })?;
        assert_eq!(
            d_v2.reason, "单钱包最大持仓成本已满",
            "A09: 10 U + Predict v2 cash fee must be blocked by 10.05 U max_open_cost"
        );
        assert!(
            d_v2.note.as_deref().unwrap_or("").contains("含费"),
            "A09 note should explain fee inclusion: {:?}",
            d_v2.note
        );
        // Raising max_open_cost to cover budget + Predict v2 cash fee allows the buy!
        db::write(&mut c, |tx| {
            risk::set_wallet_rule(
                tx,
                &wa,
                Some(WalletRule {
                    max_open_cost: Some(a("10.25")),
                    ..Default::default()
                }),
                t + 50,
            )?;
            Ok(())
        })?;
        let f_v2_ok = mk_fill(
            &m_v2,
            &wa,
            2,
            Direction::U,
            Side::Buy,
            a("500"),
            a("1000"),
            t + 50,
        );
        let d_v2_ok = db::write(&mut c, |tx| {
            e.ingest(
                tx,
                Observation {
                    fill: &f_v2_ok,
                    market: &m_v2,
                    book: Some(&b_v2),
                    observed: t + 50,
                    now: t + 50,
                    history: false,
                },
                &encode_log(&m_v2, &f_v2_ok),
            )
        })?;
        assert_eq!(d_v2_ok.reason, "BUY");
        let p_after = Portfolio::load(&c, &cfg, t + 50)?;
        let pos = p_after.positions.get(&m_v2.id).unwrap();
        assert!(
            pos.basis <= a("10.25"),
            "A09: Predict v2 fee-inclusive cost {} must stay <= max_open_cost 10.25",
            pos.basis
        );

        // B13: Reconciling a Predict v2 BUY with fee_asset > fee_hold locks market + pauses + audits.
        let mut c2 = db::memory()?;
        seed_live_funds(&c2, &m_v2, a("500"), t)?;
        let q_v2 = orders::quote(&m_v2, &b_v2, Direction::U, Side::Buy, a("10"), a("0.51"))?;
        let mut i_v2 = Intent::plan(&f_v2, 1, a("10"), a("0.51"), a("0.50"), q_v2);
        i_v2.fee_in_cash = true;
        i_v2.fee_hold = a("0.20");
        db::write(&mut c2, |tx| {
            assert!(i_v2.reserve(tx)?);
            orders::reconcile(
                tx,
                &cfg,
                &i_v2.hash,
                Status::Filled,
                Receipt {
                    cash: a("10"),
                    qty: a("20"),
                    fee_asset: a("1.50"), // >> 0.20 fee_hold!
                },
                t + 200,
            )
        })?;
        assert!(
            db::flag(&c2, &format!("lock:{}", m_v2.id))?,
            "B13 must lock market"
        );
        assert!(db::flag(&c2, "pause")?, "B13 must pause opening");
        let af_cnt: i64 = c2.query_row(
            "SELECT count(*) FROM audit WHERE kind='abnormal_fee'",
            [],
            |r| r.get(0),
        )?;
        assert_eq!(af_cnt, 1, "B13 must write abnormal_fee audit");
    }

    // A08, A10, B02, B03: Stale book early gap respects wallet `max_chase_pct`; old-round cancel
    // never resurrects gaps in round 2; Control::Pause clears gaps and bumps control_epoch;
    // verify_target rejects older block heights.
    {
        let mut c = db::memory()?;
        let m = fixture_market("6100010", t - 10_000)?;
        let b = book_with(t, &[("0.50", "500")], &[("0.49", "500")]);
        let configured = follow::configured(&cfg, &w, false);
        db::write(&mut c, |tx| {
            follow::adopt(tx, &cfg, &w, &configured, t)?;
            let mut r = Risk::of(&cfg);
            r.sizing_mode = SizingMode::TargetNetPosition;
            r.ratio = a("0.05");
            r.instant_follow = true;
            r.catchup_enabled = true;
            r.max_chase_pct = a("0.05"); // +5% on 0.10 = +0.005 (tighter than cfg.chase 0.01!)
            db::put(tx, "risk", &r)?;
            Engine::verify_target(tx, &m.id, &wa, 999, [ZERO, ZERO], t)?;
            Ok(())
        })?;
        // A08: Missing book early gap on low-price 0.10 fill must cap `lot.max_price` at 0.105 (not 0.11)!
        let e = Engine::new(&cfg, &w);
        let f_low = mk_fill(&m, &wa, 1, Direction::U, Side::Buy, a("100"), a("1000"), t);
        let d_low = db::write(&mut c, |tx| {
            e.ingest(
                tx,
                Observation {
                    fill: &f_low,
                    market: &m,
                    book: None,
                    observed: t,
                    now: t,
                    history: false,
                },
                &encode_log(&m, &f_low),
            )
        })?;
        assert_eq!(d_low.reason, "盘口过期");
        let st_low = NetTrackState::load(&c, &m.id, &wa, Direction::U)?.unwrap();
        assert_eq!(st_low.pending_gaps.len(), 1);
        assert!(
            st_low.pending_gaps[0].max_price <= a("0.105"),
            "A08: stale-book GapLot max_price {} must enforce max_chase_pct (+5% => 0.105)",
            st_low.pending_gaps[0].max_price
        );

        // A10: Advance to round 2 and reconcile a stale round-1 zero-fill cancel -> must NOT push gap!
        db::write(&mut c, |tx| {
            let mut st = NetTrackState::load(tx, &m.id, &wa, Direction::U)?.unwrap();
            st.round_id = 2;
            st.pending_gaps.clear();
            st.save(tx)?;
            let f_old = mk_fill(&m, &wa, 2, Direction::U, Side::Buy, a("200"), a("400"), t);
            let q = orders::quote(&m, &b, Direction::U, Side::Buy, a("10"), a("0.51"))?;
            let mut i_old = Intent::plan(&f_old, 1, a("10"), a("0.51"), a("0.50"), q);
            i_old.net_desired_qty = Some(a("20"));
            i_old.net_planned_delta = Some(a("20"));
            i_old.net_round_id = Some(1); // Stale round 1!
            assert!(i_old.reserve(tx)?);
            orders::reconcile(
                tx,
                &cfg,
                &i_old.hash,
                Status::Cancelled,
                Receipt::default(),
                t + 100,
            )?;
            Ok(())
        })?;
        let st_r2 = NetTrackState::load(&c, &m.id, &wa, Direction::U)?.unwrap();
        assert!(
            st_r2.pending_gaps.is_empty(),
            "A10: stale round-1 cancel must NEVER push GapLot into round 2"
        );

        // B02: Control::Pause clears gaps and bumps control_epoch!
        let ep0 = db::control_epoch(&c)?;
        db::write(&mut c, |tx| {
            let mut st = NetTrackState::load(tx, &m.id, &wa, Direction::U)?.unwrap();
            st.push_gap(GapLot {
                source_fill_id: "g-ctl".into(),
                created_ms: t,
                max_price: a("0.52"),
                remaining_shares: a("10"),
                round_id: 2,
                reason: "miss".into(),
                target_qty_at_miss: a("200"),
                signal: None,
                orders: Vec::new(),
            });
            st.save(tx)?;
            db::control(tx, Control::Pause)?;
            Ok(())
        })?;
        assert!(db::control_epoch(&c)? > ep0);
        assert!(
            NetTrackState::load(&c, &m.id, &wa, Direction::U)?
                .unwrap()
                .pending_gaps
                .is_empty()
        );

        // B03: verify_target ignores strictly older block height when target already exists!
        db::write(&mut c, |tx| {
            Engine::verify_target(tx, &m.id, &wa, 5000, [a("100"), ZERO], t + 200)?;
            Engine::verify_target(tx, &m.id, &wa, 4900, [a("10"), ZERO], t + 300)?;
            Ok(())
        })?;
        assert_eq!(
            Engine::target_qty(&c, &m.id, &wa, Direction::U)?,
            Some(a("100")),
            "B03: lagging block 4900 must not roll back verified block 5000 balance"
        );
    }

    // B04: Two Independent wallets in the same market (A exits early at a loss, B settles at a loss)
    // must increment `StreakState.global_losses` ONLY ONCE for that market!
    {
        let mut c = db::memory()?;
        let m = fixture_market("6100004", t - 10_000)?;
        let b = book_with(t, &[("0.50", "500")], &[("0.40", "500")]);
        let configured = follow::configured(&cfg, &w, false);
        db::write(&mut c, |tx| {
            follow::adopt(tx, &cfg, &w, &configured, t)?;
            let mut r = Risk::of(&cfg);
            r.copy_mode = CopyMode::Independent;
            r.instant_follow = true;
            r.ratio = ZERO;
            r.fixed = a("10");
            r.max_loss_streak = 5;
            db::put(tx, "risk", &r)?;
            Engine::verify_target(tx, &m.id, &wa, 999, [ZERO, ZERO], t)?;
            Engine::verify_target(tx, &m.id, &wb, 999, [ZERO, ZERO], t)?;
            Ok(())
        })?;
        let e = Engine::new(&cfg, &w);
        for (idx, wallet) in [(1u64, &wa), (2u64, &wb)] {
            let f = mk_fill(
                &m,
                wallet,
                idx,
                Direction::U,
                Side::Buy,
                a("500"),
                a("1000"),
                t + idx as i64 * 100,
            );
            let d = db::write(&mut c, |tx| {
                e.ingest(
                    tx,
                    Observation {
                        fill: &f,
                        market: &m,
                        book: Some(&b),
                        observed: f.time,
                        now: f.time,
                        history: false,
                    },
                    &encode_log(&m, &f),
                )
            })?;
            assert_eq!(d.reason, "BUY");
        }
        // Wallet A exits early at 0.40 (loss -2 U) while Wallet B is still open!
        let f_sell_a = mk_fill(
            &m,
            &wa,
            3,
            Direction::U,
            Side::Sell,
            a("400"),
            a("1000"),
            t + 500,
        );
        let d_sa = db::write(&mut c, |tx| {
            e.ingest(
                tx,
                Observation {
                    fill: &f_sell_a,
                    market: &m,
                    book: Some(&b),
                    observed: t + 500,
                    now: t + 500,
                    history: false,
                },
                &encode_log(&m, &f_sell_a),
            )
        })?;
        assert_eq!(d_sa.reason, "SELL");
        assert_eq!(
            risk::StreakState::load(&c, t + 500)?.global_losses,
            0,
            "B04: global streak must wait until all sub-positions in the market finish"
        );
        // Market settles Down -> Wallet B also loses (-10 U). Global streak must be 1 (NOT 2)!
        db::write(&mut c, |tx| {
            orders::settle(tx, &cfg, &m, Direction::D, m.end + 1_000)
        })?;
        assert_eq!(
            risk::StreakState::load(&c, m.end + 1_000)?.global_losses,
            1,
            "B04: two losing Independent wallets in one market must count as 1 global loss"
        );
    }

    // B10: Cross-Beijing-midnight partial sell PnL attribution.
    {
        let day1_t = 1_797_782_340_000i64; // 2026-12-20 23:59:00 BJT
        let day2_t = day1_t + 120_000; // 2026-12-21 00:01:00 BJT
        assert_ne!(beijing_day(day1_t), beijing_day(day2_t));
        let mut c = db::memory()?;
        let m = fixture_market("6100010", day1_t - 60_000)?;
        let b1 = book_with(day1_t, &[("0.50", "500")], &[("0.50", "500")]);
        let b2 = book_with(day2_t, &[("0.72", "500")], &[("0.70", "500")]);
        let configured = follow::configured(&cfg, &w, false);
        db::write(&mut c, |tx| {
            follow::adopt(tx, &cfg, &w, &configured, day1_t)?;
            let mut r = Risk::of(&cfg);
            r.instant_follow = true;
            r.ratio = ZERO;
            r.fixed = a("10");
            db::put(tx, "risk", &r)?;
            Engine::verify_target(tx, &m.id, &wa, 999, [ZERO, ZERO], day1_t)?;
            Ok(())
        })?;
        let e = Engine::new(&cfg, &w);
        // Buy on Day 1: 20 shares @ 0.50 = 10 U.
        let f_b = mk_fill(
            &m,
            &wa,
            1,
            Direction::U,
            Side::Buy,
            a("500"),
            a("1000"),
            day1_t,
        );
        db::write(&mut c, |tx| {
            e.ingest(
                tx,
                Observation {
                    fill: &f_b,
                    market: &m,
                    book: Some(&b1),
                    observed: day1_t,
                    now: day1_t,
                    history: false,
                },
                &encode_log(&m, &f_b),
            )
        })?;
        // Partial sell 50% on Day 2: 10 shares @ 0.70 = +2.0 U realized on Day 2!
        let f_s = mk_fill(
            &m,
            &wa,
            2,
            Direction::U,
            Side::Sell,
            a("350"),
            a("500"),
            day2_t,
        );
        db::write(&mut c, |tx| {
            e.ingest(
                tx,
                Observation {
                    fill: &f_s,
                    market: &m,
                    book: Some(&b2),
                    observed: day2_t,
                    now: day2_t,
                    history: false,
                },
                &encode_log(&m, &f_s),
            )
        })?;
        let pf = Portfolio::load(&c, &cfg, day2_t)?;
        let pos = &pf.positions[&m.id];
        assert_eq!(
            orders::partial_realized_for_day_wei(&c, &m.id, pos, beijing_day(day2_t))?,
            a("2").0 as i128,
            "B10: Day-2 partial sell on Day-1 open must be attributed to Day 2"
        );
        assert_eq!(
            orders::partial_realized_for_day_wei(&c, &m.id, pos, beijing_day(day1_t))?,
            0,
            "B10: Day-2 partial sell must NOT be attributed to Day 1"
        );
    }

    Ok(())
}

/// A14, A15, C05 & Review-hang fix:
/// - Exclusive maintenance lock prevents concurrent compaction (`A14`)
/// - `compact_without_books` preserves extra indexes/views/triggers and replaces DB atomically (`A15`)
/// - Settled `net_track:*` archives cleanly into `net_track_closed:*` and `db::prune` advances
///   `prune_diag_cursor` (`C05`)
/// - `db::health_stats` and `QualityStamp` / `quality_report_cached` avoid full scans and hit cache.
#[test]
fn a14_a15_c05_review_cache_compact_flock_and_schema_preservation() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db_path = dir.path().join("test.sqlite");
    {
        let mut c = db::open(&db_path)?;
        c.execute_batch(
            "CREATE INDEX idx_custom_audit_kind ON audit(kind);
             CREATE VIEW v_custom_decisions AS SELECT id, market FROM decisions;
             CREATE TRIGGER trg_custom_kv AFTER INSERT ON kv BEGIN SELECT 1; END;",
        )?;
        db::write(&mut c, |tx| {
            db::put(tx, "custom_marker", &"ok")?;
            tx.execute(
                "INSERT INTO books(market,time_ms,observed_ms,snapshot) VALUES('m1',1000,1000,'{}')",
                [],
            )?;
            // Seed settled & active NetTrackState rows (`C05`).
            db::put(tx, "winner:m_old", &Direction::U)?;
            NetTrackState::new(
                "m_old",
                "0x0000000000000000000000000000000000000001",
                Direction::U,
                1000,
            )
            .save(tx)?;
            NetTrackState::new(
                "m_live",
                "0x0000000000000000000000000000000000000001",
                Direction::U,
                2000,
            )
            .save(tx)?;
            // Seed old diag entries for rolling cursor prune (`C05`).
            for i in 0..5 {
                db::put(tx, &format!("diag:k{i}"), &serde_json::json!({"t": i}))?;
            }
            Ok(())
        })?;
        // C05: `list_active` skips settled `m_old` and returns only `m_live`.
        let active = net_pos::list_active(&c)?;
        assert_eq!(active.len(), 1);
        assert_eq!(active[0].market, "m_live");
        // C05: `db::prune` archives settled `m_old` into `net_track_closed:*`.
        let _ = db::prune(&mut c, now() + 30 * 86_400_000)?;
        let archived: i64 = c.query_row(
            "SELECT count(*) FROM kv WHERE key LIKE 'net_track_closed:%'",
            [],
            |r| r.get(0),
        )?;
        assert_eq!(
            archived, 1,
            "C05: settled net_track must archive to net_track_closed:*"
        );
        // Insert a live book snapshot to verify `health_stats` and `compact_without_books`.
        let t_now = now();
        c.execute(
            "INSERT INTO books(market,time_ms,observed_ms,snapshot) VALUES('m_live',?1,?1,'{}')",
            [t_now],
        )?;
        // Review-hang fix: `health_stats` works cleanly and `QualityStamp` caches!
        let hs = db::health_stats(&c, t_now)?;
        assert_eq!(hs["tables"]["books"], serde_json::json!(1));
        let cfg = Config::load("config.json")?;
        let w = Watchlist::load("watchlist.json")?;
        let qs1 = review::QualityStamp::load(&c)?;
        let mut raw_cache: Option<review::RawTargetPnlCache> = None;
        let _q1 = review::quality_report_cached(&c, &cfg, &w, now(), Some(&mut raw_cache))?;
        let qs2 = review::QualityStamp::load(&c)?;
        assert_eq!(qs1, qs2);
    }

    // A14: Holding `lock_exclusive` must block `compact_without_books`!
    {
        let _guard = db::lock_exclusive(&db_path)?;
        let err = db::compact_without_books(&db_path, 0, now()).unwrap_err();
        assert!(
            format!("{err:#}").contains("占用") || format!("{err:#}").contains("停止"),
            "A14: compaction while exclusive lock held must fail cleanly: {err:#}"
        );
    }

    // A15: After lock released, `compact_without_books` succeeds, clears books, preserves marker
    // AND preserves extra index, view, and trigger with zero leftover temp/bak files!
    let summary = db::compact_without_books(&db_path, 0, now())?;
    assert_eq!(summary["books_removed"], serde_json::json!(1));
    let c_after = db::open_readonly(&db_path)?;
    assert_eq!(
        db::get::<String>(&c_after, "custom_marker")?,
        Some("ok".into())
    );
    let books_after: i64 = c_after.query_row("SELECT count(*) FROM books", [], |r| r.get(0))?;
    assert_eq!(books_after, 0);
    for (kind, name) in [
        ("index", "idx_custom_audit_kind"),
        ("view", "v_custom_decisions"),
        ("trigger", "trg_custom_kv"),
    ] {
        let exists: bool = c_after.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type=?1 AND name=?2)",
            params![kind, name],
            |r| r.get(0),
        )?;
        assert!(
            exists,
            "A15: compact_without_books must preserve {kind} {name}"
        );
    }
    let leftovers: Vec<String> = std::fs::read_dir(dir.path())?
        .filter_map(|e| e.ok())
        .map(|e| e.file_name().to_string_lossy().to_string())
        .filter(|n| n.contains(".compact.") || n.contains(".bak."))
        .collect();
    assert!(
        leftovers.is_empty(),
        "A15: no temp/bak files left behind: {leftovers:?}"
    );
    Ok(())
}

/// B05, B11, B12, C02, C04:
/// - Unified `LiveTrackRow` across Watch, Positions, and Telegram `/tracking` & `/gaps` pagination
/// - Expired `GapLot` never renders `HAS_GAP`; tiny non-zero ratio never renders `"0%"`
/// - `study::matrix_timeline_with_profile` Group A faithfully preserves full `Risk` + `wallet_rules`
/// - `orders::reconcile_unredeemed_checked` protects unburned winning lots against exact-amount
///   external deposits.
#[test]
fn b05_b11_b12_c02_c04_unified_tracking_study_unredeemed_and_pagination() -> Result<()> {
    let mut cfg = Config::load("config.json")?;
    cfg.ratio = a("0.05");
    cfg.fixed = a("10");
    cfg.max_order = a("50");
    cfg.max_market = a("200");
    cfg.loss = a("500");
    let w = Watchlist::load("watchlist.json")?;
    let wa = w.accounts[0].address.clone();
    let t = now();

    // C04: Tiny non-zero ratio formatting never displays "0%".
    assert_eq!(risk::format_pct(a("0.00004")), "0.004%");
    assert_eq!(
        net_pos::format_actual_ratio_pct(a("0.04"), a("1000")).as_deref(),
        Some("0.004%")
    );

    // B05, C02, C04: Expired gap never produces `HAS_GAP`, and `/tracking` + `/gaps` paginate with totals!
    {
        let mut c = db::memory()?;
        let configured = follow::configured(&cfg, &w, false);
        db::write(&mut c, |tx| {
            follow::adopt(tx, &cfg, &w, &configured, t)?;
            let mut r = Risk::of(&cfg);
            r.sizing_mode = SizingMode::TargetNetPosition;
            r.ratio = a("0.05");
            r.catchup_enabled = true;
            r.catchup_max_age_ms = 10_000;
            db::put(tx, "risk", &r)?;
            for idx in 0..18u32 {
                let mid = format!("6101{idx:03}");
                Engine::verify_target(tx, &mid, &wa, 1000, [a("1000"), ZERO], t)?;
                let mut st = NetTrackState::new(&mid, &wa, Direction::U, t - 60_000);
                st.last_target_qty = a("1000");
                if idx == 0 {
                    // Expired gap (created 60s ago > 10s max_age_ms) -> MUST NOT show HAS_GAP!
                    st.push_gap(GapLot {
                        source_fill_id: "exp-1".into(),
                        created_ms: t - 60_000,
                        max_price: a("0.55"),
                        remaining_shares: a("10"),
                        round_id: 1,
                        reason: "old miss".into(),
                        target_qty_at_miss: a("1000"),
                        signal: None,
                        orders: Vec::new(),
                    });
                } else {
                    st.push_gap(GapLot {
                        source_fill_id: format!("gap-{idx}"),
                        created_ms: t - 1_000,
                        max_price: a("0.55"),
                        remaining_shares: a("5"),
                        round_id: 1,
                        reason: "recent miss".into(),
                        target_qty_at_miss: a("1000"),
                        signal: None,
                        orders: Vec::new(),
                    });
                }
                st.save(tx)?;
            }
            Ok(())
        })?;
        let names = BTreeMap::new();
        let tracked = net_pos::report_tracking(&c, &cfg, &names, t)?;
        let exp_row = tracked.iter().find(|r| r["market"] == "6101000").unwrap();
        assert_eq!(exp_row["pending_gaps_count"], serde_json::json!(0));
        assert_eq!(exp_row["expired_gaps_count"], serde_json::json!(1));
        assert_ne!(
            exp_row["status_tag"],
            serde_json::json!("HAS_GAP"),
            "B05: expired gap must never render HAS_GAP"
        );
        // Pagination check for /tracking (15 per page -> 18 items = 2 pages):
        let p1 = net_pos::format_tracking_page(&c, &cfg, "", t)?;
        let p2 = net_pos::format_tracking_page(&c, &cfg, "p2", t)?;
        assert!(p1.contains("第 1/2 页 · 共 18 条"), "{p1}");
        assert!(p2.contains("第 2/2 页 · 共 18 条"), "{p2}");
        let g1 = net_pos::format_gaps_page_paged(&c, &cfg, "", t)?;
        assert!(g1.contains("共 18 条（有效 17 / 已过期 1）"), "{g1}");
    }

    // B11: `study::matrix_timeline_with_profile` Group A faithfully preserves `copy_mode`,
    // `sizing_mode`, `max_balance_pct`, `max_chase_pct`, `add_max_order`, `add_cutoff_ms`, and `wallet_rules`.
    {
        let m = fixture_market("6100011", t - 60_000)?;
        let t_sig = m.start + 10_000;
        let f_b = mk_fill(
            &m,
            &wa,
            1,
            Direction::U,
            Side::Buy,
            a("500"),
            a("1000"),
            t_sig,
        );
        let tm = TimelineMarket {
            market: m.clone(),
            winner: Direction::U,
            books: vec![(
                t_sig - 100,
                book_with(t_sig - 100, &[("0.50", "500")], &[("0.49", "500")]),
            )],
            signals: vec![(t_sig, vec![(f_b.clone(), encode_log(&m, &f_b), t_sig)])],
        };
        let mut base_risk = Risk::of(&cfg);
        base_risk.instant_follow = true;
        base_risk.copy_mode = CopyMode::Independent;
        base_risk.sizing_mode = SizingMode::TargetNetPosition;
        base_risk.ratio = a("0.05");
        base_risk.max_balance_pct = a("0.10");
        base_risk.max_chase_pct = a("0.05");
        base_risk.add_max_order = a("25");
        base_risk.add_cutoff_ms = 45_000;
        let mut wrs = BTreeMap::new();
        wrs.insert(
            wa.clone(),
            WalletRule {
                max_price: Some(a("0.40")), // Strictly below 0.50 ask -> Group A must skip!
                ..Default::default()
            },
        );
        let res = study::matrix_timeline_with_profile(&[tm], &cfg, &base_risk, &wrs, &w)?;
        assert_eq!(
            res["baseline"]["copy_mode"],
            serde_json::json!("independent")
        );
        assert_eq!(
            res["baseline"]["sizing_mode"],
            serde_json::json!("target_net_position")
        );
        assert_eq!(res["baseline"]["max_balance_pct"], serde_json::json!("0.1"));
        assert_eq!(res["baseline"]["max_chase_pct"], serde_json::json!("0.05"));
        assert_eq!(res["baseline"]["add_max_order"], serde_json::json!("25"));
        assert_eq!(res["baseline"]["add_cutoff_ms"], serde_json::json!(45_000));
        assert_eq!(res["baseline"]["wallet_rules_count"], serde_json::json!(1));
        assert_eq!(
            res["matrix"][0]["buys"],
            serde_json::json!(0),
            "B11: Group A must honor wallet_rule max_price=0.40 instead of dropping wallet_rules"
        );
    }

    // B12: Unburned winning outcome tokens block exact-amount external deposit from falsely retiring
    // a pending unredeemed payout lot.
    {
        let c = db::memory()?;
        db::put(&c, "live", &true)?;
        db::put(&c, "live_cash_baseline", &a("100").0.to_string())?;
        db::put(&c, "unredeemed_lots", &vec![a("50")])?;
        orders::write_unredeemed_lot_meta(
            &c,
            &[UnredeemedLot {
                market: "6100012".into(),
                token_contract: "0x22da1810b194ca018378464a58f6ac2b10c9d244".into(),
                token_id: "12345".into(),
                qty: a("50"),
            }],
        )?;
        let mut unburned = BTreeSet::new();
        unburned.insert("6100012".to_owned());
        // Cash jumped from 100 -> 150 (exact match to 50 U!), but winning tokens are still unburned:
        orders::reconcile_unredeemed_checked(&c, a("150"), false, &unburned)?;
        assert_eq!(
            db::get::<Vec<Amount>>(&c, "unredeemed_lots")?.unwrap_or_default(),
            vec![a("50")],
            "B12: exact-amount external deposit must NOT retire an unburned winning lot"
        );
        // Once winning tokens are burned on-chain (`unburned` empty), the lot retires cleanly!
        orders::reconcile_unredeemed_checked(&c, a("150"), false, &BTreeSet::new())?;
        assert!(
            db::get::<Vec<Amount>>(&c, "unredeemed_lots")?
                .unwrap_or_default()
                .is_empty(),
            "B12: once winning shares are burned, redemption lot must retire cleanly"
        );
    }

    Ok(())
}

/// A winning round's payout arrives in the transaction that burns its shares. Once the wallet
/// check sees those shares gone, the payout lot is settled, whatever else moved the cash in
/// the same step. Waiting for a cash change equal to the lot left it pending for good, and
/// every pending lot costs each later wallet check a chain query.
#[test]
fn a_payout_lot_is_retired_once_its_shares_are_burned_whatever_else_moved_the_cash() -> Result<()> {
    let lot = |market: &str, qty: &str| UnredeemedLot {
        market: market.into(),
        token_contract: "0x22da1810b194ca018378464a58f6ac2b10c9d244".into(),
        token_id: "12345".into(),
        qty: a(qty),
    };
    let set = |ids: &[&str]| ids.iter().map(|x| (*x).to_owned()).collect::<BTreeSet<_>>();
    // A lot is named by its market and its winning token.
    let gone = |ids: &[&str]| {
        ids.iter()
            .map(|x| ((*x).to_owned(), "12345".to_owned()))
            .collect::<BTreeSet<_>>()
    };
    let pending = |c: &rusqlite::Connection| -> Result<(Vec<Amount>, Vec<String>)> {
        Ok((
            db::get::<Vec<Amount>>(c, "unredeemed_lots")?.unwrap_or_default(),
            orders::read_unredeemed_lot_meta(c)?
                .into_iter()
                .map(|m| m.market)
                .collect(),
        ))
    };
    let none = BTreeSet::new();
    let nothing = BTreeSet::new();

    // A 5 U buy took the baseline from 100 to 95. The owner then deposited 20 U and the round
    // paid 10 U, both before the venue reported the result: the cash stood at 125 when the
    // lot was recorded, so no later step and no total equals 10.
    let seed = || -> Result<rusqlite::Connection> {
        let c = db::memory()?;
        db::put(&c, "live", &true)?;
        db::put(&c, "live_cash_baseline", &a("95").0.to_string())?;
        db::put(&c, "unredeemed_last_cash", &a("125").0.to_string())?;
        db::put(&c, "unredeemed_lots", &vec![a("10")])?;
        db::put(&c, "unredeemed_pending", &a("10"))?;
        orders::write_unredeemed_lot_meta(&c, &[lot("6100012", "10")])?;
        Ok(c)
    };
    let c = seed()?;
    // Matching by amount alone never lets go of it.
    for _ in 0..3 {
        orders::reconcile_unredeemed_checked(&c, a("125"), false, &none)?;
    }
    assert_eq!(pending(&c)?, (vec![a("10")], vec!["6100012".to_owned()]));
    assert_eq!(orders::live_unredeemed(&c, a("125"))?, a("10"));
    // Shares still in the wallet, or not checked this time: it stays.
    orders::reconcile_unredeemed_burned(&c, a("125"), false, &set(&["6100012"]), &nothing)?;
    orders::reconcile_unredeemed_burned(&c, a("125"), false, &none, &nothing)?;
    // Another token of the same market is not this lot.
    let other = BTreeSet::from([("6100012".to_owned(), "54321".to_owned())]);
    orders::reconcile_unredeemed_burned(&c, a("125"), false, &none, &other)?;
    assert_eq!(pending(&c)?.0, vec![a("10")]);
    // Shares gone: settled. With nothing open the cash is the new baseline.
    orders::reconcile_unredeemed_burned(&c, a("125"), false, &none, &gone(&["6100012"]))?;
    assert_eq!(pending(&c)?, (vec![], vec![]));
    assert_eq!(orders::live_unredeemed(&c, a("125"))?, ZERO);
    assert_eq!(orders::unexplained_cash_delta(&c, a("125"))?, 0);
    assert!(db::get::<Amount>(&c, "unredeemed_pending")?.is_none());

    // With another position still open the baseline moves by the payout alone, so the
    // deposit shows as what it is.
    let c = seed()?;
    orders::reconcile_unredeemed_burned(&c, a("125"), true, &none, &gone(&["6100012"]))?;
    assert_eq!(pending(&c)?, (vec![], vec![]));
    assert_eq!(
        orders::unexplained_cash_delta(&c, a("125"))?,
        i128::try_from(a("20").0)?
    );

    // A payout larger than the ledger's lot, and two lots of which one is still held.
    let c = db::memory()?;
    db::put(&c, "live", &true)?;
    db::put(&c, "live_cash_baseline", &a("100").0.to_string())?;
    db::put(&c, "unredeemed_last_cash", &a("100").0.to_string())?;
    db::put(&c, "unredeemed_lots", &vec![a("7"), a("419.9986")])?;
    orders::write_unredeemed_lot_meta(&c, &[lot("6100013", "7"), lot("6100014", "419.9986")])?;
    orders::reconcile_unredeemed_burned(
        &c,
        a("520.85574"),
        false,
        &set(&["6100013"]),
        &gone(&["6100014"]),
    )?;
    assert_eq!(pending(&c)?, (vec![a("7")], vec!["6100013".to_owned()]));
    assert_eq!(orders::live_unredeemed(&c, a("520.85574"))?, a("7"));

    // A burned market whose lot an amount match already took leaves no entry to query again.
    let c = db::memory()?;
    db::put(&c, "live", &true)?;
    db::put(&c, "live_cash_baseline", &a("100").0.to_string())?;
    db::put(&c, "unredeemed_lots", &vec![a("5")])?;
    orders::write_unredeemed_lot_meta(&c, &[lot("6100015", "9"), lot("6100016", "5")])?;
    orders::reconcile_unredeemed_burned(&c, a("100"), true, &none, &gone(&["6100015"]))?;
    assert_eq!(pending(&c)?, (vec![a("5")], vec!["6100016".to_owned()]));
    Ok(())
}

/// Real-world live regression (market 5436536): when a blocking live order takes 4.5s to confirm
/// on Predict+BSC (> `cfg.expiry = 3s`), a queued protective exit that arrived fresh MUST still
/// drain and sell cleanly without falsely pausing opening — while exits queued longer than
/// `QUEUED_EXIT_TTL_MS` (20s) or stale on arrival STILL expire and pause safely.
#[test]
fn queued_exit_survives_live_confirmation_window_past_3s_expiry() -> Result<()> {
    let mut cfg = Config::load("config.json")?;
    cfg.expiry = 3_000;
    cfg.book_age = 1_000;
    cfg.cash = a("500");
    cfg.fixed = a("10");
    cfg.ratio = ZERO;
    cfg.max_order = a("50");
    cfg.max_market = a("100");
    cfg.max_markets = 3;
    cfg.loss = a("500");
    let w = Watchlist::load("watchlist.json")?;
    let wa = w.accounts[0].address.clone();
    let t = now();
    let m = fixture_market("5436536", t - 30_000)?;
    let b0 = book_with(t, &[("0.50", "500")], &[("0.49", "500")]);
    let mut c = db::memory()?;
    let configured = follow::configured(&cfg, &w, false);
    db::write(&mut c, |tx| {
        follow::adopt(tx, &cfg, &w, &configured, t)?;
        let mut r = Risk::of(&cfg);
        r.instant_follow = true;
        db::put(tx, "risk", &r)?;
        Engine::verify_target(tx, &m.id, &wa, 999, [ZERO, ZERO], t)?;
        Ok(())
    })?;
    let e = Engine::new(&cfg, &w);
    // 1. Open 20 shares (10 U @ 0.50) and then simulate a subsequent order still PENDING on `m`.
    let f_buy = mk_fill(&m, &wa, 1, Direction::U, Side::Buy, a("500"), a("1000"), t);
    let d_buy = db::write(&mut c, |tx| {
        e.ingest(
            tx,
            Observation {
                fill: &f_buy,
                market: &m,
                book: Some(&b0),
                observed: t,
                now: t,
                history: false,
            },
            &encode_log(&m, &f_buy),
        )
    })?;
    assert_eq!(d_buy.reason, "BUY");
    let f_blocker = mk_fill(
        &m,
        &wa,
        2,
        Direction::U,
        Side::Buy,
        a("100"),
        a("200"),
        t + 100,
    );
    let q_blk = orders::quote(&m, &b0, Direction::U, Side::Buy, a("5"), a("0.51"))?;
    let i_blk = Intent::plan(&f_blocker, 2, a("5"), a("0.51"), a("0.50"), q_blk);
    let blk_hash = i_blk.hash.clone();
    db::write(&mut c, |tx| {
        assert!(i_blk.reserve(tx)?);
        Ok(())
    })?;

    // 2. Target sells all 1000 shares cleanly 200ms after block -> queued into `pending_exits`.
    let f_sell = mk_fill(
        &m,
        &wa,
        3,
        Direction::U,
        Side::Sell,
        a("490"),
        a("1000"),
        t + 200,
    );
    let d_sell = db::write(&mut c, |tx| {
        e.ingest(
            tx,
            Observation {
                fill: &f_sell,
                market: &m,
                book: Some(&b0),
                observed: t + 400,
                now: t + 400,
                history: false,
            },
            &encode_log(&m, &f_sell),
        )
    })?;
    assert_eq!(d_sell.reason, "等待退出排队");

    // 3. Blocking order takes 4.5s (> 3.0s cfg.expiry!) to resolve on-chain as Cancelled/0-fill.
    let t_drain = t + 4_700;
    db::write(&mut c, |tx| {
        orders::reconcile(
            tx,
            &cfg,
            &blk_hash,
            Status::Cancelled,
            Receipt::default(),
            t_drain,
        )
    })?;
    let b_fresh = book_with(t_drain, &[("0.50", "500")], &[("0.49", "500")]);
    let drained = db::write(&mut c, |tx| {
        e.drain_pending_exits(tx, &m, Some(&b_fresh), t_drain)
    })?;
    assert_eq!(
        drained.len(),
        1,
        "queued exit must drain cleanly after 4.5s confirmation wait"
    );
    assert_eq!(drained[0].reason, "SELL");
    assert!(
        !db::flag(&c, "pause")?,
        "clean queued exit must NOT falsely pause opening"
    );
    let pf_after = Portfolio::load(&c, &cfg, t_drain)?;
    assert!(
        pf_after.positions.get(&m.id).is_none_or(|p| p.qty == ZERO),
        "position must be fully closed by queued exit"
    );

    // 4. Conversely, an exit stuck past QUEUED_EXIT_TTL_MS (20s) MUST expire and pause safely.
    let m2 = fixture_market("5436537", t - 30_000)?;
    db::write(&mut c, |tx| {
        Engine::verify_target(tx, &m2.id, &wa, 999, [ZERO, ZERO], t)?;
        Ok(())
    })?;
    let f_b2 = mk_fill(
        &m2,
        &wa,
        10,
        Direction::U,
        Side::Buy,
        a("500"),
        a("1000"),
        t,
    );
    db::write(&mut c, |tx| {
        e.ingest(
            tx,
            Observation {
                fill: &f_b2,
                market: &m2,
                book: Some(&b0),
                observed: t,
                now: t,
                history: false,
            },
            &encode_log(&m2, &f_b2),
        )
    })?;
    let f_s2 = mk_fill(
        &m2,
        &wa,
        11,
        Direction::U,
        Side::Sell,
        a("490"),
        a("1000"),
        t + 200,
    );
    db::write(&mut c, |tx| {
        tx.execute(
            "INSERT INTO decisions(id,market,wallet,side,outcome,source_ms,observed_ms,decided_ms,history,reason,decision_us,submit_us,fill_us,intent) VALUES(?1,?2,?3,'SELL','U',?4,?5,?5,0,'等待退出排队',10,NULL,NULL,NULL)",
            params![f_s2.id, m2.id, wa, f_s2.time, t + 400],
        )?;
        db::put(tx, &format!("goal:{}:U", m2.id), &ZERO)?;
        db::put(tx, &format!("ideal_goal:{}:U", m2.id), &ZERO)?;
        db::put(
            tx,
            "pending_exits",
            &vec![PendingExit {
                fill: f_s2.clone(),
                market_id: m2.id.clone(),
                target_before: a("1000"),
                target_after: ZERO,
                observed_ms: t + 400,
                queued_ms: t + 400,
                attempts: 0,
                deferred_for_pending_buy: false,
                ours: None,
                retry_ms: 0,
                waiting: engine::ExitWait::Order,
                detail: String::new(),
                sources: false,
                rest: false,
                book_from: 0,
            }],
        )?;
        Ok(())
    })?;
    let t_expired = t + 400 + engine::QUEUED_EXIT_TTL_MS + 1;
    let b_late = book_with(t_expired, &[("0.50", "500")], &[("0.49", "500")]);
    let drained_late = db::write(&mut c, |tx| {
        e.drain_pending_exits(tx, &m2, Some(&b_late), t_expired)
    })?;
    assert!(drained_late.is_empty());
    assert!(
        db::flag(&c, "pause")?,
        "queued exit past 20s QUEUED_EXIT_TTL_MS must still pause safely"
    );
    assert!(db::get::<ExitGap>(&c, &format!("exit_gap:{}", m2.id))?.is_some());
    Ok(())
}

/// A queued exit that the target sells into again follows the newer sale, and that sale has
/// its own twenty seconds. It must not expire, and pause the bot, on the clock of the
/// sale it replaced.
#[test]
fn a_newer_sale_gives_a_queued_exit_its_own_time_limit() -> Result<()> {
    let mut cfg = Config::load("config.json")?;
    cfg.expiry = 3_000;
    cfg.book_age = 1_000;
    cfg.cash = a("500");
    cfg.fixed = a("10");
    cfg.ratio = ZERO;
    cfg.max_order = a("50");
    cfg.max_market = a("100");
    cfg.max_markets = 3;
    cfg.loss = a("500");
    let w = Watchlist::load("watchlist.json")?;
    let wa = w.accounts[0].address.clone();
    let t = now();
    let m = fixture_market("5436540", t - 30_000)?;
    let b0 = book_with(t, &[("0.50", "500")], &[("0.49", "500")]);
    let mut c = db::memory()?;
    let configured = follow::configured(&cfg, &w, false);
    db::write(&mut c, |tx| {
        follow::adopt(tx, &cfg, &w, &configured, t)?;
        let mut r = Risk::of(&cfg);
        r.instant_follow = true;
        db::put(tx, "risk", &r)?;
        Engine::verify_target(tx, &m.id, &wa, 999, [ZERO, ZERO], t)?;
        Ok(())
    })?;
    let e = Engine::new(&cfg, &w);
    let play = |c: &mut rusqlite::Connection, f: &Fill, book: &Book, at: i64| {
        db::write(c, |tx| {
            e.ingest(
                tx,
                Observation {
                    fill: f,
                    market: &m,
                    book: Some(book),
                    observed: at,
                    now: at,
                    history: false,
                },
                &encode_log(&m, f),
            )
        })
    };
    // Our position, and a later order on the market that takes long to resolve.
    let f_buy = mk_fill(&m, &wa, 1, Direction::U, Side::Buy, a("500"), a("1000"), t);
    assert_eq!(play(&mut c, &f_buy, &b0, t)?.reason, "BUY");
    let f_blocker = mk_fill(
        &m,
        &wa,
        2,
        Direction::U,
        Side::Buy,
        a("100"),
        a("200"),
        t + 100,
    );
    let q_blk = orders::quote(&m, &b0, Direction::U, Side::Buy, a("5"), a("0.51"))?;
    let i_blk = Intent::plan(&f_blocker, 2, a("5"), a("0.51"), a("0.50"), q_blk);
    let blk_hash = i_blk.hash.clone();
    db::write(&mut c, |tx| {
        assert!(i_blk.reserve(tx)?);
        Ok(())
    })?;
    // The target sells half, then the rest nineteen seconds later. Both wait in the queue.
    let f_half = mk_fill(
        &m,
        &wa,
        3,
        Direction::U,
        Side::Sell,
        a("245"),
        a("500"),
        t + 200,
    );
    assert_eq!(play(&mut c, &f_half, &b0, t + 400)?.reason, "等待退出排队");
    let t_rest = t + 19_000;
    let f_rest = mk_fill(
        &m,
        &wa,
        4,
        Direction::U,
        Side::Sell,
        a("245"),
        a("500"),
        t_rest,
    );
    let b_rest = book_with(t_rest, &[("0.50", "500")], &[("0.49", "500")]);
    assert_eq!(
        play(&mut c, &f_rest, &b_rest, t_rest + 200)?.reason,
        "等待退出排队"
    );
    // The blocking order ends two seconds after that: more than twenty seconds after the
    // first sale was queued, two seconds after the second.
    let t_drain = t_rest + 2_200;
    assert!(t_drain > t + 400 + engine::QUEUED_EXIT_TTL_MS);
    db::write(&mut c, |tx| {
        orders::reconcile(
            tx,
            &cfg,
            &blk_hash,
            Status::Cancelled,
            Receipt::default(),
            t_drain,
        )
    })?;
    let b_fresh = book_with(t_drain, &[("0.50", "500")], &[("0.49", "500")]);
    let drained = db::write(&mut c, |tx| {
        e.drain_pending_exits(tx, &m, Some(&b_fresh), t_drain)
    })?;
    assert_eq!(drained.len(), 1);
    assert_eq!(drained[0].reason, "SELL");
    assert!(!db::flag(&c, "pause")?);
    assert!(db::get::<ExitGap>(&c, &format!("exit_gap:{}", m.id))?.is_none());
    let left = Portfolio::load(&c, &cfg, t_drain)?;
    assert!(left.positions.get(&m.id).is_none_or(|p| p.qty == ZERO));
    // A queued exit nobody sells into again still expires twenty seconds after it was queued.
    let pending = db::get::<Vec<PendingExit>>(&c, "pending_exits")?.unwrap_or_default();
    assert!(pending.is_empty());
    Ok(())
}

/// The sweep that gives up queued exits by the clock leaves one that waits behind an order
/// alone, however long that order takes: its end drains the exit. Once the order has
/// ended and nothing drained the exit, the sweep gives it up, with the unsold shares on
/// record and opening paused.
#[test]
fn an_exit_queued_behind_an_order_outlives_its_time_limit_until_that_order_ends() -> Result<()> {
    let mut cfg = Config::load("config.json")?;
    cfg.expiry = 3_000;
    cfg.book_age = 1_000;
    cfg.cash = a("500");
    cfg.fixed = a("10");
    cfg.ratio = ZERO;
    cfg.max_order = a("50");
    cfg.max_market = a("100");
    cfg.max_markets = 3;
    cfg.loss = a("500");
    let w = Watchlist::load("watchlist.json")?;
    let wa = w.accounts[0].address.clone();
    let t = now();
    let m = fixture_market("5436541", t - 30_000)?;
    let b0 = book_with(t, &[("0.50", "500")], &[("0.49", "500")]);
    let mut c = db::memory()?;
    let configured = follow::configured(&cfg, &w, false);
    db::write(&mut c, |tx| {
        follow::adopt(tx, &cfg, &w, &configured, t)?;
        let mut r = Risk::of(&cfg);
        r.instant_follow = true;
        db::put(tx, "risk", &r)?;
        Engine::verify_target(tx, &m.id, &wa, 999, [ZERO, ZERO], t)?;
        Ok(())
    })?;
    let e = Engine::new(&cfg, &w);
    let play = |c: &mut rusqlite::Connection, f: &Fill, book: &Book, at: i64| {
        db::write(c, |tx| {
            e.ingest(
                tx,
                Observation {
                    fill: f,
                    market: &m,
                    book: Some(book),
                    observed: at,
                    now: at,
                    history: false,
                },
                &encode_log(&m, f),
            )
        })
    };
    let f_buy = mk_fill(&m, &wa, 1, Direction::U, Side::Buy, a("500"), a("1000"), t);
    assert_eq!(play(&mut c, &f_buy, &b0, t)?.reason, "BUY");
    let held = Portfolio::load(&c, &cfg, t)?
        .positions
        .get(&m.id)
        .map(|p| p.qty)
        .expect("position");
    let f_blocker = mk_fill(
        &m,
        &wa,
        2,
        Direction::U,
        Side::Buy,
        a("100"),
        a("200"),
        t + 100,
    );
    let q_blk = orders::quote(&m, &b0, Direction::U, Side::Buy, a("5"), a("0.51"))?;
    let i_blk = Intent::plan(&f_blocker, 2, a("5"), a("0.51"), a("0.50"), q_blk);
    let blk_hash = i_blk.hash.clone();
    db::write(&mut c, |tx| {
        assert!(i_blk.reserve(tx)?);
        Ok(())
    })?;
    // The target sells everything while that order is in flight.
    let f_all = mk_fill(
        &m,
        &wa,
        3,
        Direction::U,
        Side::Sell,
        a("490"),
        a("1000"),
        t + 200,
    );
    assert_eq!(play(&mut c, &f_all, &b0, t + 400)?.reason, "等待退出排队");
    let queued = |c: &rusqlite::Connection| -> Result<usize> {
        Ok(db::get::<Vec<PendingExit>>(c, "pending_exits")?
            .unwrap_or_default()
            .len())
    };

    // Long past the limit, with the order still unresolved: untouched.
    let late = t + 400 + engine::QUEUED_EXIT_TTL_MS + 30_000;
    assert_eq!(db::write(&mut c, |tx| e.expire_pending_exits(tx, late))?, 0);
    assert_eq!(queued(&c)?, 1);
    assert!(!db::flag(&c, "pause")?);

    // The order ends and nothing drains the exit, as when its market has left the cache.
    db::write(&mut c, |tx| {
        orders::reconcile(
            tx,
            &cfg,
            &blk_hash,
            Status::Cancelled,
            Receipt::default(),
            late,
        )
    })?;
    assert_eq!(
        db::write(&mut c, |tx| e.expire_pending_exits(tx, late + 1))?,
        1
    );
    assert_eq!(queued(&c)?, 0);
    assert!(db::flag(&c, "pause")?);
    let gap = db::get::<ExitGap>(&c, &format!("exit_gap:{}", m.id))?.expect("gap on record");
    assert_eq!(
        (gap.actual_qty, gap.ideal_qty, gap.gap_qty),
        (held, ZERO, held)
    );
    Ok(())
}

/// Real-world live regression (market 5448742): contiguous taker BUY fills from one whale sweep
/// arriving within `buy_batch_ms` MUST coalesce into ONE full-size order (preserving exact VWAP),
/// while mixing maker + taker BUY fills in a burst MUST be rejected.
#[test]
fn buy_burst_coalescing_merges_same_block_taker_fills_and_rejects_mixed_maker() -> Result<()> {
    let mut cfg = Config::load("config.json")?;
    assert_eq!(cfg.buy_batch_ms, 80, "default buy_batch_ms should be 80ms");
    cfg.cash = a("1000");
    cfg.max_order = a("100");
    cfg.max_market = a("500");
    cfg.max_markets = 3;
    cfg.loss = a("1000");
    cfg.chase = a("0.02");
    let w = Watchlist::load("watchlist.json")?;
    let wa = w.accounts[0].address.clone();
    let t = now();
    let m = fixture_market("5448742", t - 30_000)?;
    let b = book_with(t, &[("0.52", "5000")], &[("0.50", "5000")]);
    let mut c = db::memory()?;
    let configured = follow::configured(&cfg, &w, false);
    db::write(&mut c, |tx| {
        follow::adopt(tx, &cfg, &w, &configured, t)?;
        let mut r = Risk::of(&cfg);
        r.sizing_mode = SizingMode::TargetNetPosition;
        r.ratio = a("0.01");
        r.instant_follow = true;
        r.net_continuous_add = true;
        db::put(tx, "risk", &r)?;
        Engine::verify_target(tx, &m.id, &wa, 999, [ZERO, ZERO], t)?;
        Ok(())
    })?;
    let e = Engine::new(&cfg, &w);

    // 3 contiguous taker BUY fills within 30ms (94 + 406 + 1500 = 2000 shares @ ~0.52)
    let f1 = mk_fill(&m, &wa, 1, Direction::U, Side::Buy, a("47.94"), a("94"), t);
    let mut f2 = mk_fill(
        &m,
        &wa,
        2,
        Direction::U,
        Side::Buy,
        a("211.12"),
        a("406"),
        t,
    );
    f2.hash = "0x2222222222222222222222222222222222222222222222222222222222222222".into();
    let mut f3 = mk_fill(&m, &wa, 3, Direction::U, Side::Buy, a("780"), a("1500"), t);
    f3.hash = "0x3333333333333333333333333333333333333333333333333333333333333333".into();
    let rows = vec![
        (f1.clone(), encode_log(&m, &f1), t),
        (f2.clone(), encode_log(&m, &f2), t + 10),
        (f3.clone(), encode_log(&m, &f3), t + 30),
    ];
    let d = db::write(&mut c, |tx| {
        e.ingest_burst(tx, &m, Some(&b), &rows, t + 40, false)
    })?;
    assert_eq!(d.reason, "BUY");
    assert!(d.intent.is_some());
    let pf = Portfolio::load(&c, &cfg, t + 40)?;
    let (_, pos) = pf
        .find_open_for(&m.id, &wa)
        .expect("merged BUY burst must open full 1% position in one order");
    assert!(
        pos.qty >= a("19.5") && pos.qty <= a("20.5"),
        "expected ~20 net shares (1% of 2000), got {}",
        pos.qty
    );

    // Mixing taker + maker BUY legs in one burst MUST fail loudly.
    let f_t = mk_fill(
        &m,
        &wa,
        4,
        Direction::U,
        Side::Buy,
        a("50"),
        a("100"),
        t + 500,
    );
    let mut f_m = mk_fill(
        &m,
        &wa,
        5,
        Direction::U,
        Side::Buy,
        a("50"),
        a("100"),
        t + 500,
    );
    f_m.taker = false;
    let bad_rows = vec![
        (f_t.clone(), encode_log(&m, &f_t), t + 500),
        (f_m.clone(), encode_log(&m, &f_m), t + 510),
    ];
    let err = db::write(&mut c, |tx| {
        e.ingest_burst(tx, &m, Some(&b), &bad_rows, t + 520, false)
    });
    assert!(
        err.is_err(),
        "BUY burst mixing maker+taker must be rejected"
    );
    Ok(())
}

/// Real-world live regression (market 5448742):
/// - 40 consecutive fills blocked during a 3.6s in-flight confirmation coalesce cleanly (no MAX_GAP_LOTS drop).
/// - Once the blocking order settles, `drain_in_flight_buy_gaps` automatically syncs the shortfall
///   even when `catchup_enabled = false` (provided `net_continuous_add = true` and price <= `lot.max_price`).
/// - Strictly honors: one-shot anti-loop (`drained_in_flight_ids`), `lot.max_price` ceiling,
///   target-sell veto (`notify_target_sell_seen`), and per-wallet `catchup_enabled: Some(false)` opt-out.
#[test]
fn in_flight_gap_coalescing_and_post_confirm_auto_sync_reproducing_5448742() -> Result<()> {
    let mut cfg = Config::load("config.json")?;
    cfg.cash = a("1000");
    cfg.max_order = a("100");
    cfg.max_market = a("500");
    cfg.max_markets = 3;
    cfg.loss = a("1000");
    cfg.chase = a("0.01");
    let w = Watchlist::load("watchlist.json")?;
    let wa = w.accounts[0].address.clone();
    let t = now();
    let m = fixture_market("5448742", t - 30_000)?;
    let b0 = book_with(t, &[("0.52", "5000")], &[("0.50", "5000")]);
    let mut c = db::memory()?;
    let configured = follow::configured(&cfg, &w, false);
    db::write(&mut c, |tx| {
        follow::adopt(tx, &cfg, &w, &configured, t)?;
        let mut r = Risk::of(&cfg);
        r.sizing_mode = SizingMode::TargetNetPosition;
        r.ratio = a("0.01");
        r.instant_follow = true;
        r.net_continuous_add = true;
        r.catchup_enabled = false; // Default OFF: in-flight confirmation gaps must STILL auto-sync!
        db::put(tx, "risk", &r)?;
        Engine::verify_target(tx, &m.id, &wa, 999, [ZERO, ZERO], t)?;
        Ok(())
    })?;
    let e = Engine::new(&cfg, &w);

    // 1. First fill opens 2 shares (1% of 200) cleanly.
    let f_init = mk_fill(&m, &wa, 1, Direction::U, Side::Buy, a("102"), a("200"), t);
    let d_init = db::write(&mut c, |tx| {
        e.ingest(
            tx,
            Observation {
                fill: &f_init,
                market: &m,
                book: Some(&b0),
                observed: t,
                now: t,
                history: false,
            },
            &encode_log(&m, &f_init),
        )
    })?;
    assert_eq!(d_init.reason, "BUY");

    // 2. Simulate an in-flight PENDING order holding the market lock for 3.6s while target sweeps
    //    40 fills × 75 shares = 3000 shares @ 0.52 (max_price = 0.53).
    let f_blk = mk_fill(
        &m,
        &wa,
        2,
        Direction::U,
        Side::Buy,
        a("10"),
        a("20"),
        t + 50,
    );
    let q_blk = orders::quote(&m, &b0, Direction::U, Side::Buy, a("2"), a("0.53"))?;
    let i_blk = Intent::plan(&f_blk, 2, a("2"), a("0.53"), a("0.52"), q_blk);
    let blk_hash = i_blk.hash.clone();
    db::write(&mut c, |tx| {
        assert!(i_blk.reserve(tx)?);
        Ok(())
    })?;
    for k in 0..40u64 {
        let ts = t + 100 + (k as i64) * 50;
        let fk = mk_fill(
            &m,
            &wa,
            10 + k,
            Direction::U,
            Side::Buy,
            a("39"),
            a("75"),
            ts,
        );
        let dk = db::write(&mut c, |tx| {
            e.ingest(
                tx,
                Observation {
                    fill: &fk,
                    market: &m,
                    book: Some(&b0),
                    observed: ts,
                    now: ts,
                    history: false,
                },
                &encode_log(&m, &fk),
            )
        })?;
        assert_eq!(dk.reason, "冻结");
    }
    assert!(e.has_in_flight_gap_for(&m.id));
    let st_blocked = NetTrackState::load(&c, &m.id, &wa, Direction::U)?.unwrap();
    assert!(
        st_blocked.pending_gaps.len() <= 2,
        "40 contiguous same-price in-flight fills must coalesce instead of overflowing MAX_GAP_LOTS (got {})",
        st_blocked.pending_gaps.len()
    );
    assert_eq!(
        st_blocked.total_gap_shares()?,
        a("30"),
        "coalesced in-flight gap must preserve all 40 * 0.75 = 30 missed shares"
    );

    // 3. Blocking order settles at t + 4_000 (past 3s cfg.expiry, inside 15s IN_FLIGHT_GAP_MAX_AGE_MS).
    let t_confirm = t + 4_000;
    db::write(&mut c, |tx| {
        orders::reconcile(
            tx,
            &cfg,
            &blk_hash,
            Status::Cancelled,
            Receipt::default(),
            t_confirm,
        )
    })?;

    // Guard A: Price moved above lot.max_price (0.56 > 0.53) -> MUST refuse to chase!
    let b_expensive = book_with(t_confirm, &[("0.56", "5000")], &[("0.55", "5000")]);
    let d_exp = db::write(&mut c, |tx| {
        e.drain_in_flight_buy_gaps(tx, &m, Some(&b_expensive), t_confirm)
    })?;
    assert!(d_exp.is_none(), "must never chase above lot.max_price 0.53");

    // Guard B: Explicit per-wallet opt-out (`catchup_enabled: Some(false)`) MUST be honored!
    db::write(&mut c, |tx| {
        risk::set_wallet_rule(
            tx,
            &wa,
            Some(WalletRule {
                catchup_enabled: Some(false),
                ..Default::default()
            }),
            t_confirm,
        )
    })?;
    let b_ok = book_with(t_confirm, &[("0.53", "5000")], &[("0.51", "5000")]);
    let d_optout = db::write(&mut c, |tx| {
        e.drain_in_flight_buy_gaps(tx, &m, Some(&b_ok), t_confirm)
    })?;
    assert!(
        d_optout.is_none(),
        "per-wallet catchup_enabled=Some(false) must disable in-flight auto-sync"
    );
    db::write(&mut c, |tx| risk::set_wallet_rule(tx, &wa, None, t_confirm))?;

    // Guard C: Normal post-confirmation sync with ask 0.53 <= lot.max_price 0.53 MUST buy ~30 shares!
    let d_sync = db::write(&mut c, |tx| {
        e.drain_in_flight_buy_gaps(tx, &m, Some(&b_ok), t_confirm)
    })?;
    let d_sync = d_sync.expect("post-confirm in-flight sync must fire");
    assert_eq!(d_sync.reason, "BUY");
    assert!(d_sync.intent.is_some());
    let pf_after = Portfolio::load(&c, &cfg, t_confirm)?;
    let (_, pos_after) = pf_after.find_open_for(&m.id, &wa).unwrap();
    assert!(
        pos_after.qty >= a("31") && pos_after.qty <= a("32.5"),
        "expected ~32 net shares (1% of 3200), got {}",
        pos_after.qty
    );

    // Guard D: One-shot anti-loop — calling drain again immediately returns None!
    let d_again = db::write(&mut c, |tx| {
        e.drain_in_flight_buy_gaps(tx, &m, Some(&b_ok), t_confirm + 100)
    })?;
    assert!(
        d_again.is_none(),
        "second drain must be a no-op (no retry loop)"
    );

    // Guard E: If target starts selling after a new in-flight gap, drain MUST veto buying!
    let mut st_sell = NetTrackState::load(&c, &m.id, &wa, Direction::U)?.unwrap();
    st_sell.push_gap(GapLot {
        source_fill_id: "56:0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa:99"
            .into(),
        created_ms: t_confirm + 200,
        max_price: a("0.55"),
        remaining_shares: a("10"),
        round_id: st_sell.round_id,
        reason: "同市场有在途订单".into(),
        target_qty_at_miss: a("4200"),
        signal: None,
        orders: Vec::new(),
    });
    db::write(&mut c, |tx| {
        st_sell.save(tx)?;
        Ok(())
    })?;
    e.mark_in_flight_gap_market(&m.id);
    e.notify_target_sell_seen(&m.id, &wa, Direction::U, (1_000_000, 1), t_confirm + 250);
    let d_veto = db::write(&mut c, |tx| {
        e.drain_in_flight_buy_gaps(tx, &m, Some(&b_ok), t_confirm + 300)
    })?;
    assert!(
        d_veto.is_none(),
        "drain_in_flight_buy_gaps must NEVER buy after target sell seen"
    );
    Ok(())
}

/// `/missed` report must NOT classify intentional net-position small-fill buffering (`小额暂存待合并`)
/// or already-at-target skips (`已达目标净持仓比例`) as missed buys.
#[test]
fn missed_report_excludes_small_accum_and_target_reached_skips() -> Result<()> {
    let cfg = Config::load("config.json")?;
    let w = Watchlist::load("watchlist.json")?;
    let wa = w.accounts[0].address.clone();
    let t = now();
    let c = db::memory()?;
    let m = fixture_market("5440230", t - 30_000)?;
    c.execute(
        "INSERT INTO decisions(id,market,wallet,side,outcome,source_ms,observed_ms,decided_ms,history,reason,decision_us,submit_us,fill_us,intent) VALUES('d-small',?1,?2,'BUY','D',?3,?3,?3,0,'小额暂存待合并',10,NULL,NULL,NULL)",
        params![m.id, wa, t],
    )?;
    c.execute(
        "INSERT INTO decisions(id,market,wallet,side,outcome,source_ms,observed_ms,decided_ms,history,reason,decision_us,submit_us,fill_us,intent) VALUES('d-reached',?1,?2,'BUY','D',?3,?3,?3,0,'已达目标净持仓比例',10,NULL,NULL,NULL)",
        params![m.id, wa, t + 100],
    )?;
    c.execute(
        "INSERT INTO decisions(id,market,wallet,side,outcome,source_ms,observed_ms,decided_ms,history,reason,decision_us,submit_us,fill_us,intent) VALUES('d-real',?1,?2,'BUY','D',?3,?3,?3,0,'深度、限价或起订量',10,NULL,NULL,NULL)",
        params![m.id, wa, t + 200],
    )?;
    let day = beijing_day(t);
    let data = review::view(&c, &cfg, &w, Some(day), t + 1_000)?;
    let missed = data["missed"].as_array().expect("missed array");
    assert_eq!(
        missed.len(),
        1,
        "only genuine miss should appear: {missed:?}"
    );
    assert!(
        missed[0]["reason"]
            .as_str()
            .unwrap_or("")
            .contains("盘口深度"),
        "unexpected missed row: {:?}",
        missed[0]
    );
    Ok(())
}

/// Regression: `catchup_use_current_limit` allows catching up older missed lots when the target
/// pushes price up (while still enforcing `wallet_max_price` and current chase ceiling) AND retires
/// the caught-up GapLots cleanly in `orders::reconcile`. Also tests post-confirm `drain_in_flight_buy_gaps`.
#[test]
fn catchup_use_current_limit_unblocks_rising_price_and_retires_lots() -> Result<()> {
    let mut cfg = Config::load("config.json")?;
    cfg.cash = a("1000");
    cfg.max_order = a("200");
    cfg.max_market = a("500");
    cfg.loss = a("500");
    cfg.chase = a("0.01");
    cfg.max_price = a("0.95");
    let w = Watchlist::load("watchlist.json")?;
    let wa = w.accounts[0].address.clone();
    let t0 = now();
    let m = fixture_market("5448801", t0 - 30_000)?;
    let configured = follow::configured(&cfg, &w, false);

    // Part A: Normal triggering BUY with catchup_enabled=true.
    let run_case = |use_cur: bool, ask_str: &str| -> Result<(Amount, usize)> {
        let mut c = db::memory()?;
        db::write(&mut c, |tx| {
            follow::adopt(tx, &cfg, &w, &configured, t0)?;
            let mut r = Risk::of(&cfg);
            r.ratio = a("0.01");
            r.sizing_mode = SizingMode::TargetNetPosition;
            r.instant_follow = true;
            r.net_continuous_add = true;
            r.catchup_enabled = true;
            r.catchup_use_current_limit = use_cur;
            r.auto_sync_in_flight = true;
            r.max_order = a("200");
            r.max_market = a("500");
            r.loss = a("500");
            db::put(tx, "risk", &r)?;
            Engine::verify_target(tx, &m.id, &wa, 999, [ZERO, ZERO], t0)?;
            Ok(())
        })?;
        let e = Engine::new(&cfg, &w);
        // 1st BUY: target buys 200 @ 0.50 -> we buy 2 shares.
        let b0 = book_with(t0, &[("0.50", "5000")], &[("0.49", "5000")]);
        let f0 = mk_fill(&m, &wa, 1, Direction::U, Side::Buy, a("100"), a("200"), t0);
        let d0 = db::write(&mut c, |tx| {
            e.ingest(
                tx,
                Observation {
                    fill: &f0,
                    market: &m,
                    book: Some(&b0),
                    observed: t0,
                    now: t0,
                    history: false,
                },
                &encode_log(&m, &f0),
            )
        })?;
        assert_eq!(d0.reason, "BUY");

        // 2nd BUY: target buys 1,000 @ 0.51 while ask is 0.60 -> missed, recorded as GapLot(max_price=0.52, 10 shares).
        let t1 = t0 + 1_000;
        let b_miss = book_with(t1, &[("0.60", "5000")], &[("0.59", "5000")]);
        let f1 = mk_fill(&m, &wa, 2, Direction::U, Side::Buy, a("510"), a("1000"), t1);
        let d1 = db::write(&mut c, |tx| {
            e.ingest(
                tx,
                Observation {
                    fill: &f1,
                    market: &m,
                    book: Some(&b_miss),
                    observed: t1,
                    now: t1,
                    history: false,
                },
                &encode_log(&m, &f1),
            )
        })?;
        assert_ne!(d1.reason, "BUY");
        let st_mid = NetTrackState::load(&c, &m.id, &wa, Direction::U)?.unwrap();
        assert_eq!(st_mid.pending_gaps.len(), 1);
        assert_eq!(st_mid.pending_gaps[0].max_price, a("0.52"));

        // 3rd BUY: target sweeps 200 @ 0.53 (new chase limit = 0.54); book ask is `ask_str`.
        let t2 = t0 + 2_000;
        let b2 = book_with(t2, &[(ask_str, "5000")], &[("0.52", "5000")]);
        let f2 = mk_fill(&m, &wa, 3, Direction::U, Side::Buy, a("106"), a("200"), t2);
        let _d2 = db::write(&mut c, |tx| {
            e.ingest(
                tx,
                Observation {
                    fill: &f2,
                    market: &m,
                    book: Some(&b2),
                    observed: t2,
                    now: t2,
                    history: false,
                },
                &encode_log(&m, &f2),
            )
        })?;
        let pf = Portfolio::load(&c, &cfg, t2)?;
        let (_, pos) = pf.find_open_for(&m.id, &wa).unwrap();
        let st_after = NetTrackState::load(&c, &m.id, &wa, Direction::U)?.unwrap();
        Ok((pos.qty, st_after.pending_gaps.len()))
    };

    // Default OFF: ask=0.54 > old lot.max_price=0.52 -> buys ONLY 2 current shares (~4 total), 1 gap remains!
    let (qty_off, gaps_off) = run_case(false, "0.54")?;
    assert!(
        qty_off >= a("3.8") && qty_off <= a("4.2"),
        "with catchup_use_current_limit=false expected ~4 shares, got {qty_off}"
    );
    assert_eq!(gaps_off, 1, "old 0.52 gap must remain untouched when OFF");

    // Enabled ON: ask=0.54 <= current chase limit 0.54 -> catches up all 10 missed shares (~14 total) AND retires GapLot!
    let (qty_on, gaps_on) = run_case(true, "0.54")?;
    assert!(
        qty_on >= a("13.5") && qty_on <= a("14.5"),
        "with catchup_use_current_limit=true expected ~14 shares (2+10+2), got {qty_on}"
    );
    assert_eq!(
        gaps_on, 0,
        "caught-up GapLot must be retired cleanly in orders::reconcile when filled at 0.54"
    );

    // Guard: Enabled ON MUST still refuse ask=0.56 > current chase limit 0.54 (never infinite chasing)!
    let (qty_cap, gaps_cap) = run_case(true, "0.56")?;
    assert!(
        qty_cap <= a("2.2"),
        "ask 0.56 > current limit 0.54 must NOT buy, got {qty_cap}"
    );
    assert!(gaps_cap >= 1);

    // Part B: Post-confirm `drain_in_flight_buy_gaps` with `catchup_use_current_limit = true`
    // uses `last_in_flight_vwap + chase` (NOT raw `wallet_max_price = 0.95`)!
    let mut c = db::memory()?;
    db::write(&mut c, |tx| {
        follow::adopt(tx, &cfg, &w, &configured, t0)?;
        let mut r = Risk::of(&cfg);
        r.ratio = a("0.01");
        r.sizing_mode = SizingMode::TargetNetPosition;
        r.instant_follow = true;
        r.net_continuous_add = true;
        r.catchup_enabled = false;
        r.catchup_use_current_limit = true;
        r.auto_sync_in_flight = true;
        r.max_order = a("200");
        r.max_market = a("500");
        r.loss = a("500");
        db::put(tx, "risk", &r)?;
        Engine::verify_target(tx, &m.id, &wa, 999, [ZERO, ZERO], t0)?;
        Ok(())
    })?;
    let e = Engine::new(&cfg, &w);
    let b0 = book_with(t0, &[("0.51", "5000")], &[("0.50", "5000")]);
    let f0 = mk_fill(&m, &wa, 1, Direction::U, Side::Buy, a("102"), a("200"), t0);
    assert_eq!(
        db::write(&mut c, |tx| {
            e.ingest(
                tx,
                Observation {
                    fill: &f0,
                    market: &m,
                    book: Some(&b0),
                    observed: t0,
                    now: t0,
                    history: false,
                },
                &encode_log(&m, &f0),
            )
        })?
        .reason,
        "BUY"
    );
    // Simulate in-flight pending order while whale buys 1,000 @ 0.51 (lot.max_price=0.52),
    // then 1,000 @ 0.53 (last_in_flight_vwap=0.53 -> ref chase ceiling = 0.54).
    let f_blk = mk_fill(
        &m,
        &wa,
        2,
        Direction::U,
        Side::Buy,
        a("10"),
        a("20"),
        t0 + 50,
    );
    let q_blk = orders::quote(&m, &b0, Direction::U, Side::Buy, a("2"), a("0.52"))?;
    let i_blk = Intent::plan(&f_blk, 2, a("2"), a("0.52"), a("0.51"), q_blk);
    let blk_hash = i_blk.hash.clone();
    db::write(&mut c, |tx| {
        assert!(i_blk.reserve(tx)?);
        Ok(())
    })?;
    let f_a = mk_fill(
        &m,
        &wa,
        3,
        Direction::U,
        Side::Buy,
        a("510"),
        a("1000"),
        t0 + 500,
    );
    let f_b = mk_fill(
        &m,
        &wa,
        4,
        Direction::U,
        Side::Buy,
        a("530"),
        a("1000"),
        t0 + 1_000,
    );
    db::write(&mut c, |tx| {
        e.ingest(
            tx,
            Observation {
                fill: &f_a,
                market: &m,
                book: Some(&b0),
                observed: t0 + 500,
                now: t0 + 500,
                history: false,
            },
            &encode_log(&m, &f_a),
        )
    })?;
    db::write(&mut c, |tx| {
        e.ingest(
            tx,
            Observation {
                fill: &f_b,
                market: &m,
                book: Some(&b0),
                observed: t0 + 1_000,
                now: t0 + 1_000,
                history: false,
            },
            &encode_log(&m, &f_b),
        )
    })?;
    db::write(&mut c, |tx| {
        orders::reconcile(
            tx,
            &cfg,
            &blk_hash,
            Status::Cancelled,
            Receipt::default(),
            t0 + 2_000,
        )
    })?;
    // Ask = 0.56 > 0.53 + 0.01 = 0.54 MUST still be refused (proves wallet_max_price 0.95 is NOT used unboundedly!).
    let b_too_high = book_with(t0 + 2_000, &[("0.56", "5000")], &[("0.54", "5000")]);
    assert!(
        db::write(&mut c, |tx| {
            e.drain_in_flight_buy_gaps(tx, &m, Some(&b_too_high), t0 + 2_000)
        })?
        .is_none(),
        "in-flight sync with catchup_use_current_limit=true must stay bounded by last_in_flight_vwap + chase"
    );
    // Ask = 0.54 <= 0.54 MUST catch up BOTH the 0.51 lot (10 shares) and 0.53 lot (10 shares) -> ~22 total!
    let b_ok = book_with(t0 + 2_100, &[("0.54", "5000")], &[("0.52", "5000")]);
    let d_sync = db::write(&mut c, |tx| {
        e.drain_in_flight_buy_gaps(tx, &m, Some(&b_ok), t0 + 2_100)
    })?
    .expect("in-flight sync at 0.54 must succeed");
    assert_eq!(d_sync.reason, "BUY");
    let pf_end = Portfolio::load(&c, &cfg, t0 + 2_100)?;
    let (_, pos_end) = pf_end.find_open_for(&m.id, &wa).unwrap();
    assert!(
        pos_end.qty >= a("21.5") && pos_end.qty <= a("22.5"),
        "expected ~22 net shares (1% of 2200), got {}",
        pos_end.qty
    );
    Ok(())
}

/// Regression: turning `auto_sync_in_flight = false` disables post-confirmation automatic gap draining.
#[test]
fn auto_sync_in_flight_toggle_disables_post_confirm_drain() -> Result<()> {
    let mut cfg = Config::load("config.json")?;
    cfg.cash = a("1000");
    cfg.max_order = a("200");
    cfg.max_market = a("500");
    cfg.loss = a("500");
    cfg.chase = a("0.01");
    let w = Watchlist::load("watchlist.json")?;
    let wa = w.accounts[0].address.clone();
    let t0 = now();
    let m = fixture_market("5448802", t0 - 30_000)?;
    let configured = follow::configured(&cfg, &w, false);
    let mut c = db::memory()?;
    db::write(&mut c, |tx| {
        follow::adopt(tx, &cfg, &w, &configured, t0)?;
        let mut r = Risk::of(&cfg);
        r.ratio = a("0.01");
        r.sizing_mode = SizingMode::TargetNetPosition;
        r.instant_follow = true;
        r.net_continuous_add = true;
        r.auto_sync_in_flight = false;
        r.max_order = a("200");
        r.max_market = a("500");
        r.loss = a("500");
        db::put(tx, "risk", &r)?;
        Engine::verify_target(tx, &m.id, &wa, 999, [ZERO, ZERO], t0)?;
        Ok(())
    })?;
    let e = Engine::new(&cfg, &w);
    let b0 = book_with(t0, &[("0.50", "5000")], &[("0.49", "5000")]);
    let f0 = mk_fill(&m, &wa, 1, Direction::U, Side::Buy, a("100"), a("200"), t0);
    assert_eq!(
        db::write(&mut c, |tx| {
            e.ingest(
                tx,
                Observation {
                    fill: &f0,
                    market: &m,
                    book: Some(&b0),
                    observed: t0,
                    now: t0,
                    history: false,
                },
                &encode_log(&m, &f0),
            )
        })?
        .reason,
        "BUY"
    );
    let f_blk = mk_fill(
        &m,
        &wa,
        2,
        Direction::U,
        Side::Buy,
        a("10"),
        a("20"),
        t0 + 50,
    );
    let q_blk = orders::quote(&m, &b0, Direction::U, Side::Buy, a("2"), a("0.51"))?;
    let i_blk = Intent::plan(&f_blk, 2, a("2"), a("0.51"), a("0.50"), q_blk);
    let blk_hash = i_blk.hash.clone();
    db::write(&mut c, |tx| {
        assert!(i_blk.reserve(tx)?);
        Ok(())
    })?;
    let f1 = mk_fill(
        &m,
        &wa,
        3,
        Direction::U,
        Side::Buy,
        a("500"),
        a("1000"),
        t0 + 500,
    );
    db::write(&mut c, |tx| {
        e.ingest(
            tx,
            Observation {
                fill: &f1,
                market: &m,
                book: Some(&b0),
                observed: t0 + 500,
                now: t0 + 500,
                history: false,
            },
            &encode_log(&m, &f1),
        )
    })?;
    db::write(&mut c, |tx| {
        orders::reconcile(
            tx,
            &cfg,
            &blk_hash,
            Status::Cancelled,
            Receipt::default(),
            t0 + 1_000,
        )
    })?;

    // With auto_sync_in_flight=false, drain MUST return None even though ask=0.50 <= 0.51!
    let d_off = db::write(&mut c, |tx| {
        e.drain_in_flight_buy_gaps(tx, &m, Some(&b0), t0 + 1_000)
    })?;
    assert!(
        d_off.is_none(),
        "auto_sync_in_flight=false must disable post-confirm auto-sync"
    );

    // Re-enabling auto_sync_in_flight=true allows draining immediately!
    db::write(&mut c, |tx| {
        let mut r = Risk::load(tx, &cfg)?;
        r.auto_sync_in_flight = true;
        db::put(tx, "risk", &r)?;
        Ok(())
    })?;
    e.mark_in_flight_gap_market(&m.id);
    let b_on = book_with(t0 + 1_100, &[("0.50", "5000")], &[("0.49", "5000")]);
    let d_on = db::write(&mut c, |tx| {
        e.drain_in_flight_buy_gaps(tx, &m, Some(&b_on), t0 + 1_100)
    })?;
    assert_eq!(d_on.expect("drain must fire once enabled").reason, "BUY");
    Ok(())
}

/// Regression: `follow_maker_buys` controls whether passive maker BUY fills (`taker=false`)
/// trigger copy buys and record in-flight gaps when blocked by pending orders.
#[test]
fn follow_maker_buys_toggle_controls_passive_maker_copies_and_in_flight_gaps() -> Result<()> {
    let mut cfg = Config::load("config.json")?;
    cfg.cash = a("1000");
    cfg.max_order = a("200");
    cfg.max_market = a("500");
    cfg.loss = a("500");
    cfg.chase = a("0.01");
    let w = Watchlist::load("watchlist.json")?;
    let wa = w.accounts[0].address.clone();
    let t0 = now();
    let m = fixture_market("5448803", t0 - 30_000)?;
    let configured = follow::configured(&cfg, &w, false);
    let mut c = db::memory()?;
    db::write(&mut c, |tx| {
        follow::adopt(tx, &cfg, &w, &configured, t0)?;
        let mut r = Risk::of(&cfg);
        r.ratio = a("0.05");
        r.sizing_mode = SizingMode::TargetNetPosition;
        r.instant_follow = true;
        r.follow_maker_buys = false;
        r.max_order = a("200");
        r.max_market = a("500");
        r.loss = a("500");
        db::put(tx, "risk", &r)?;
        Engine::verify_target(tx, &m.id, &wa, 999, [ZERO, ZERO], t0)?;
        Ok(())
    })?;
    let e = Engine::new(&cfg, &w);
    let b0 = book_with(t0, &[("0.50", "5000")], &[("0.49", "5000")]);

    // Default OFF: passive maker buy MUST skip with "被动买入".
    let mut f_maker1 = mk_fill(&m, &wa, 1, Direction::U, Side::Buy, a("100"), a("200"), t0);
    f_maker1.taker = false;
    let d1 = db::write(&mut c, |tx| {
        e.ingest(
            tx,
            Observation {
                fill: &f_maker1,
                market: &m,
                book: Some(&b0),
                observed: t0,
                now: t0,
                history: false,
            },
            &encode_log(&m, &f_maker1),
        )
    })?;
    assert_eq!(d1.reason, "被动买入");
    assert!(d1.intent.is_none());

    // Turn ON follow_maker_buys: passive maker buy now triggers BUY cleanly!
    db::write(&mut c, |tx| {
        let mut r = Risk::load(tx, &cfg)?;
        r.follow_maker_buys = true;
        db::put(tx, "risk", &r)?;
        Ok(())
    })?;
    let mut f_maker2 = mk_fill(
        &m,
        &wa,
        2,
        Direction::U,
        Side::Buy,
        a("100"),
        a("200"),
        t0 + 500,
    );
    f_maker2.taker = false;
    let d2 = db::write(&mut c, |tx| {
        e.ingest(
            tx,
            Observation {
                fill: &f_maker2,
                market: &m,
                book: Some(&b0),
                observed: t0 + 500,
                now: t0 + 500,
                history: false,
            },
            &encode_log(&m, &f_maker2),
        )
    })?;
    assert_eq!(
        d2.reason, "BUY",
        "follow_maker_buys=true must copy maker BUY"
    );
    assert!(d2.intent.is_some());

    // While a pending order is in flight and follow_maker_buys=true, a blocked maker BUY records an in-flight GapLot!
    let f_blk = mk_fill(
        &m,
        &wa,
        3,
        Direction::U,
        Side::Buy,
        a("10"),
        a("20"),
        t0 + 600,
    );
    let q_blk = orders::quote(&m, &b0, Direction::U, Side::Buy, a("2"), a("0.51"))?;
    let i_blk = Intent::plan(&f_blk, 2, a("2"), a("0.51"), a("0.50"), q_blk);
    db::write(&mut c, |tx| {
        assert!(i_blk.reserve(tx)?);
        Ok(())
    })?;
    let mut f_maker3 = mk_fill(
        &m,
        &wa,
        4,
        Direction::U,
        Side::Buy,
        a("200"),
        a("400"),
        t0 + 1_000,
    );
    f_maker3.taker = false;
    let d3 = db::write(&mut c, |tx| {
        e.ingest(
            tx,
            Observation {
                fill: &f_maker3,
                market: &m,
                book: Some(&b0),
                observed: t0 + 1_000,
                now: t0 + 1_000,
                history: false,
            },
            &encode_log(&m, &f_maker3),
        )
    })?;
    assert_eq!(d3.reason, "冻结");
    let st = NetTrackState::load(&c, &m.id, &wa, Direction::U)?.unwrap();
    assert!(
        st.pending_gaps
            .iter()
            .any(|g| g.reason == "同市场有在途订单"),
        "in-flight maker buy must record GapLot when follow_maker_buys=true"
    );
    Ok(())
}
