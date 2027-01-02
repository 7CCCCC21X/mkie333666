//! Comprehensive offline regression tests for:
//! 1. Half-up 3-decimal price display rounding (Market 5364604 & 5364920).
//! 2. Verifiable same-block legacy taker fee-rebate attribution (and strict refusal of manual buys).
//! 3. Three copy-sizing modes (`target_cash`, `target_shares`, `balance`) + triple budget protection (`max_balance_pct`).
//! 4. Dynamic relative chase cap (`max_chase_pct`).
//! 5. Market 5364920 orderbook matrix + dynamic partial-depth shrink (`dynamic_shrink`, `min_fill_ratio`).
//! 6. Orderbook-triggered `limit_wait_ms` with all P0 safety guards (at-most-once, target sell/reversal cancel,
//!    pause/emergency/risk re-check, deadline expiry, zero delay on fillable books).
//! 7. Backward-compatible legacy 7-field Risk JSON & Telegram/Web settings integration.

use anyhow::Result;
use predict_cluster::{
    config::{Config, Watchlist, read_json},
    db,
    engine::{Engine, Observation},
    orders::{self, Intent, Portfolio, Receipt, Status},
    protocol::{Book, Direction, Fill, Market, Protocol, Side, keccak},
    replay::Simulation,
    review,
    risk::{self, Risk, SizingMode},
    units::{Amount, ONE, ZERO, price, short},
};
use rusqlite::{Connection, params};
use serde_json::json;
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

fn book_with_asks(time: i64, up_asks: &[(&str, &str)], up_bids: &[(&str, &str)]) -> Book {
    Book {
        time,
        asks: up_asks.iter().map(|(p, q)| (a(p), a(q))).collect(),
        bids: up_bids.iter().map(|(p, q)| (a(p), a(q))).collect(),
    }
}

#[allow(clippy::too_many_arguments)]
fn mk_fill_exact(
    m: &Market,
    wallet: &str,
    seq: u64,
    dir: Direction,
    side: Side,
    cash: Amount,
    qty: Amount,
    time: i64,
) -> Fill {
    let tx = keccak(format!("exec-enh:{}:{seq}:{wallet}", m.id));
    Fill {
        id: format!("56:{tx}:{seq}"),
        tx,
        block: 100 + seq,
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

/// 1. Exact Market 5364604 & 5364920 price rounding regression (`0.029999...` -> `0.03`, diff `0.01`).
#[test]
fn price_rounding_fixes_repeating_decimals_without_altering_internal_math() -> Result<()> {
    let cash = a("85.714285714285714285");
    let qty = a("2857.142857142857142856");
    let target_vwap = cash.ratio(ONE, qty)?;
    // Internal 18-decimal precision stays untouched (0.029999999999999999).
    assert_eq!(target_vwap, a("0.029999999999999999"));
    // Displayed 3-decimal price rounds half-up cleanly to 0.03 (not 0.029).
    assert_eq!(price(target_vwap), "0.03");
    assert_eq!(price(a("0.02")), "0.02");
    assert_eq!(price(target_vwap.saturating_sub(a("0.02"))), "0.01");

    // Market 5364920 prices round half-up cleanly (0.482798 -> 0.483, 0.492798 -> 0.493).
    assert_eq!(price(a("0.482798")), "0.483");
    assert_eq!(price(a("0.492798")), "0.493");

    // Boundary & overflow safety.
    assert_eq!(price(a("0.000499999999999999")), "0");
    assert_eq!(price(a("0.0005")), "0.001");
    assert_eq!(price(a("0.9995")), "1");
    assert!(!price(Amount(u128::MAX)).is_empty());

    // End-to-end review::text output on Market 5364604 values.
    let cfg = Config::load("config.json")?;
    let w = Watchlist::load("watchlist.json")?;
    let wallet = w.accounts[0].address.clone();
    let m = fixture_market("5364604")?;
    let mut c = db::memory()?;
    let t = m.start + 30_000;
    let mut r = Risk::of(&cfg);
    r.capital = a("500");
    r.ratio = a("0.1");
    r.max_order = a("50");
    r.max_market = a("150");
    r.loss = a("500");
    r.instant_follow = true;
    save_risk(&c, &cfg, &r)?;
    db::put(&c, "capital", &a("500"))?;
    db::put(&c, &format!("market_meta:{}", m.id), &m)?;

    let mut cfg_run = cfg.clone();
    cfg_run.cash = a("500");
    let e = Engine::new(&cfg_run, &w);
    // Ask at 0.02 (cheaper than target's 0.03).
    let b = book_with_asks(t, &[("0.02", "1000")], &[("0.019", "1000")]);
    let f = mk_fill_exact(&m, &wallet, 1, Direction::U, Side::Buy, cash, qty, t);
    let dec = db::write(&mut c, |tx| {
        e.ingest(
            tx,
            Observation {
                fill: &f,
                market: &m,
                book: Some(&b),
                observed: t,
                now: t,
                history: false,
            },
            &json!({"t": 1}),
        )
    })?;
    assert_eq!(dec.reason, "BUY");
    db::write(&mut c, |tx| {
        orders::settle(tx, &cfg_run, &m, Direction::D, m.end + 1_000)
    })?;
    let rounds = review::rounds(&c, Some("5364604"))?;
    assert_eq!(rounds.len(), 1);
    let txt = review::text(&rounds[0], "TargetWallet");
    assert!(
        txt.contains("对方均价 0.03，我们 0.02，便宜 0.01"),
        "expected rounded 0.03 / 0.02 / 便宜 0.01, got:\n{txt}"
    );
    Ok(())
}

/// 2. Verifiable same-block legacy fee rebate attribution vs strict rejection of manual buys.
#[test]
fn fee_rebate_credits_verifiable_same_block_rebate_and_rejects_manual_purchases() -> Result<()> {
    let mut cfg = Config::load("config.json")?;
    cfg.cash = a("500");
    cfg.max_order = a("50");
    cfg.max_market = a("150");
    cfg.loss = a("500");
    let w = Watchlist::load("watchlist.json")?;
    let wallet = w.accounts[0].address.clone();

    // --- Case A: Verifiable 10% taker fee rebate on Market 5364604 ---
    let mut m = fixture_market("5364604")?;
    m.fee_rate_bps = 200;
    m.fee_exponent = 0; // flat 2% share fee -> 428.57 * 2% = 8.5714 shares fee
    let mut c = db::memory()?;
    let t = m.start + 30_000;
    db::put(&c, "live", &true)?;
    db::put(&c, "execution_cash", &"500")?;
    db::put(&c, &format!("market_meta:{}", m.id), &m)?;

    let f = mk_fill_exact(
        &m,
        &wallet,
        1,
        Direction::U,
        Side::Buy,
        a("85.714285714285714285"),
        a("2857.142857142857142856"),
        t,
    );
    let b = book_with_asks(t, &[("0.02", "1000")], &[("0.019", "1000")]);
    let q = orders::quote(&m, &b, Direction::U, Side::Buy, a("8.5714"), a("0.04"))?;
    let mut intent = Intent::plan(&f, 1, a("8.5714"), a("0.04"), a("0.03"), q.clone());
    intent.fee_in_cash = false;
    db::write(&mut c, |tx| {
        assert!(intent.reserve(tx)?);
        db::put(tx, "buy_proof_height:5364604", &100u64)?;
        orders::reconcile(
            tx,
            &cfg,
            &intent.hash,
            Status::Filled,
            Receipt {
                qty: a("428.57"),
                cash: a("8.5714"),
                fee_asset: a("8.5714"),
            },
            t,
        )?;
        Ok(())
    })?;
    let p0 = Portfolio::load(&c, &cfg, t)?;
    let pos0 = &p0.positions["5364604"];
    assert_eq!(pos0.qty, a("419.9986"));
    assert_eq!(pos0.buy_fee_shares, a("8.5714"));
    assert_eq!(pos0.rebate_shares, ZERO);

    // Snapshot before proof_height (height 99) must NOT run rebate attribution.
    let early = db::write(&mut c, |tx| {
        orders::reconcile_fee_rebate(tx, &cfg, "5364604", Direction::U, a("420.85574"), 99, t)
    })?;
    assert_eq!(early, ZERO);

    // First snapshot at proof_height (100) observes +0.85714 shares (10% of 8.5714 fee) -> credited!
    let credited = db::write(&mut c, |tx| {
        orders::reconcile_fee_rebate(tx, &cfg, "5364604", Direction::U, a("420.85574"), 100, t)
    })?;
    assert_eq!(credited, a("0.85714"));
    let p1 = Portfolio::load(&c, &cfg, t)?;
    assert_eq!(p1.positions["5364604"].qty, a("420.85574"));
    assert_eq!(p1.positions["5364604"].rebate_shares, a("0.85714"));
    assert_eq!(p1.positions["5364604"].rebate_checked_height, 100);
    // Goal updated so a full proportional sell exits the rebated shares too!
    assert_eq!(
        db::get::<Amount>(&c, "goal:5364604:U")?,
        Some(a("420.85574"))
    );

    // Later manual purchase of +5 shares at height 105 must NEVER be absorbed!
    let manual = db::write(&mut c, |tx| {
        orders::reconcile_fee_rebate(tx, &cfg, "5364604", Direction::U, a("425.85574"), 105, t)
    })?;
    assert_eq!(manual, ZERO);
    assert_eq!(
        Portfolio::load(&c, &cfg, t)?.positions["5364604"].qty,
        a("420.85574")
    );

    // Settle as WINNER: payout includes the verifiable rebate (420.85574 U, matching Predict UI 420.85).
    db::write(&mut c, |tx| {
        orders::settle(tx, &cfg, &m, Direction::U, m.end + 1_000)
    })?;
    let rounds = review::rounds(&c, Some("5364604"))?;
    assert_eq!(rounds[0].rebate, a("0.85714"));
    assert_eq!(rounds[0].payout, Some(a("420.85574")));
    let rtxt = review::text(&rounds[0], "MixedSpikeGap666");
    assert!(rtxt.contains("返还 0.85 份"), "{rtxt}");
    assert!(rtxt.contains("结算可兑付 420.85 U"), "{rtxt}");

    // --- Case B: Same-block surplus EXCEEDING recorded buy fee (manual buy in same block) -> REJECTED! ---
    let mut c2 = db::memory()?;
    db::put(&c2, "live", &true)?;
    db::put(&c2, "execution_cash", &"500")?;
    let mut intent2 = Intent::plan(&f, 1, a("8.5714"), a("0.04"), a("0.03"), q.clone());
    intent2.fee_in_cash = false;
    db::write(&mut c2, |tx| {
        assert!(intent2.reserve(tx)?);
        db::put(tx, "buy_proof_height:5364604", &100u64)?;
        orders::reconcile(
            tx,
            &cfg,
            &intent2.hash,
            Status::Filled,
            Receipt {
                qty: a("428.57"),
                cash: a("8.5714"),
                fee_asset: a("8.5714"),
            },
            t,
        )?;
        Ok(())
    })?;
    let rejected = db::write(&mut c2, |tx| {
        // +50 shares > 8.5714 fee -> must reject and audit extra_shares_unattributed!
        orders::reconcile_fee_rebate(tx, &cfg, "5364604", Direction::U, a("469.9986"), 100, t)
    })?;
    assert_eq!(rejected, ZERO);
    assert_eq!(
        Portfolio::load(&c2, &cfg, t)?.positions["5364604"].qty,
        a("419.9986")
    );
    let unattr: i64 = c2.query_row(
        "SELECT count(*) FROM audit WHERE kind='extra_shares_unattributed'",
        [],
        |r| r.get(0),
    )?;
    assert_eq!(unattr, 1);

    // --- Case C: First snapshot has zero extra -> locks out any later-block small manual buy! ---
    let mut c3 = db::memory()?;
    db::put(&c3, "live", &true)?;
    db::put(&c3, "execution_cash", &"500")?;
    let mut intent3 = Intent::plan(&f, 1, a("8.5714"), a("0.04"), a("0.03"), q.clone());
    intent3.fee_in_cash = false;
    db::write(&mut c3, |tx| {
        assert!(intent3.reserve(tx)?);
        db::put(tx, "buy_proof_height:5364604", &100u64)?;
        orders::reconcile(
            tx,
            &cfg,
            &intent3.hash,
            Status::Filled,
            Receipt {
                qty: a("428.57"),
                cash: a("8.5714"),
                fee_asset: a("8.5714"),
            },
            t,
        )?;
        Ok(())
    })?;
    // Block 100 sees exact 419.9986 (no rebate occurred).
    assert_eq!(
        db::write(&mut c3, |tx| orders::reconcile_fee_rebate(
            tx,
            &cfg,
            "5364604",
            Direction::U,
            a("419.9986"),
            100,
            t
        ))?,
        ZERO
    );
    // Block 101 user manually buys 0.5 shares (smaller than buy fee 8.5714!) -> STILL REJECTED!
    assert_eq!(
        db::write(&mut c3, |tx| orders::reconcile_fee_rebate(
            tx,
            &cfg,
            "5364604",
            Direction::U,
            a("420.4986"),
            101,
            t
        ))?,
        ZERO
    );
    assert_eq!(
        Portfolio::load(&c3, &cfg, t)?.positions["5364604"].qty,
        a("419.9986")
    );

    // --- Case D: Selling ALL shares including rebated shares leaves ZERO ghost shares in review ---
    let mut c4 = db::memory()?;
    db::put(&c4, "live", &true)?;
    db::put(&c4, "execution_cash", &"500")?;
    let mut intent4 = Intent::plan(&f, 1, a("8.5714"), a("0.04"), a("0.03"), q.clone());
    intent4.fee_in_cash = false;
    db::write(&mut c4, |tx| {
        assert!(intent4.reserve(tx)?);
        db::put(tx, "buy_proof_height:5364604", &100u64)?;
        orders::reconcile(
            tx,
            &cfg,
            &intent4.hash,
            Status::Filled,
            Receipt {
                qty: a("428.57"),
                cash: a("8.5714"),
                fee_asset: a("8.5714"),
            },
            t,
        )?;
        assert_eq!(
            orders::reconcile_fee_rebate(
                tx,
                &cfg,
                "5364604",
                Direction::U,
                a("420.85574"),
                100,
                t
            )?,
            a("0.85714")
        );
        // Now sell all 420.85574 shares at 0.03.
        let sell_fill = mk_fill_exact(
            &m,
            &wallet,
            2,
            Direction::U,
            Side::Sell,
            a("12.6256722"),
            a("420.85574"),
            t + 5_000,
        );
        let sq = orders::quote(
            &m,
            &book_with_asks(t + 5_000, &[("0.04", "1000")], &[("0.03", "1000")]),
            Direction::U,
            Side::Sell,
            a("420.85574"),
            a("0.02"),
        )?;
        let mut sell_i = Intent::plan(&sell_fill, 2, a("420.85574"), a("0.02"), a("0.03"), sq);
        sell_i.fee_in_cash = true;
        assert!(sell_i.reserve(tx)?);
        orders::reconcile(
            tx,
            &cfg,
            &sell_i.hash,
            Status::Filled,
            Receipt {
                qty: a("420.85574"),
                cash: a("12.6256722"),
                fee_asset: a("0.252513444"),
            },
            t + 5_000,
        )?;
        Ok(())
    })?;
    let rounds4 = review::rounds(&c4, Some("5364604"))?;
    assert_eq!(rounds4[0].payout, Some(ZERO)); // completely exited, NO ghost rebated shares!
    assert!(rounds4[0].winner.is_none() && rounds4[0].pnl().is_some());
    let text4 = review::text(&rounds4[0], "Trader");
    assert!(text4.contains("已全部卖出"), "{text4}");

    // --- Case E (P0-1a): Partial SELL advancing shared proof_height NEVER re-opens rebate window ---
    let mut c5 = db::memory()?;
    db::put(&c5, "live", &true)?;
    db::put(&c5, "execution_cash", &"500")?;
    let mut intent5 = Intent::plan(&f, 1, a("8.5714"), a("0.04"), a("0.03"), q.clone());
    intent5.fee_in_cash = false;
    db::write(&mut c5, |tx| {
        assert!(intent5.reserve(tx)?);
        db::put(tx, "buy_proof_height:5364604", &100u64)?;
        db::put(tx, "proof_height:5364604", &100u64)?;
        orders::reconcile(
            tx,
            &cfg,
            &intent5.hash,
            Status::Filled,
            Receipt {
                qty: a("428.57"),
                cash: a("8.5714"),
                fee_asset: a("8.5714"),
            },
            t,
        )?;
        Ok(())
    })?;
    // Partial SELL of 100 shares advances shared proof_height to 120 (pos.sold = true, qty = 319.9986).
    let f_psell = mk_fill_exact(
        &m,
        &wallet,
        2,
        Direction::U,
        Side::Sell,
        a("3"),
        a("100"),
        t + 2_000,
    );
    let q_psell = orders::quote(
        &m,
        &book_with_asks(t + 2_000, &[("0.031", "1000")], &[("0.03", "1000")]),
        Direction::U,
        Side::Sell,
        a("100"),
        a("0.02"),
    )?;
    let psell_i = Intent::plan(&f_psell, 2, a("100"), a("0.02"), a("0.03"), q_psell);
    db::write(&mut c5, |tx| {
        assert!(psell_i.reserve(tx)?);
        db::put(tx, "proof_height:5364604", &120u64)?;
        orders::reconcile(
            tx,
            &cfg,
            &psell_i.hash,
            Status::Filled,
            Receipt {
                qty: a("100"),
                cash: a("3"),
                fee_asset: a("0.06"),
            },
            t + 2_000,
        )?;
        Ok(())
    })?;
    // User manually buys +2 shares (< remaining buy_fee_shares 8.5714) at block 120 -> MUST BE IGNORED!
    let post_sell = db::write(&mut c5, |tx| {
        orders::reconcile_fee_rebate(tx, &cfg, "5364604", Direction::U, a("321.9986"), 120, t)
    })?;
    assert_eq!(post_sell, ZERO);
    assert_eq!(
        Portfolio::load(&c5, &cfg, t)?.positions["5364604"].qty,
        a("319.9986")
    );

    // --- Case F (P0-1b): Pre-existing manual shares on execution wallet are NEVER absorbed ---
    let mut c6 = db::memory()?;
    db::put(&c6, "live", &true)?;
    db::put(&c6, "execution_cash", &"500")?;
    let mut intent6 = Intent::plan(&f, 1, a("8.5714"), a("0.04"), a("0.03"), q);
    intent6.fee_in_cash = false;
    intent6.pre_buy_shares = a("5"); // User already held 5 manual shares before our BUY!
    db::write(&mut c6, |tx| {
        assert!(intent6.reserve(tx)?);
        db::put(tx, "buy_proof_height:5364604", &100u64)?;
        orders::reconcile(
            tx,
            &cfg,
            &intent6.hash,
            Status::Filled,
            Receipt {
                qty: a("428.57"),
                cash: a("8.5714"),
                fee_asset: a("8.5714"),
            },
            t,
        )?;
        Ok(())
    })?;
    // On-chain actual = 5 manual + 419.9986 strategy + 0.85714 rebate = 425.85574.
    // Only the exact 0.85714 rebate is credited; the 5 manual shares stay untouched!
    let cred6 = db::write(&mut c6, |tx| {
        orders::reconcile_fee_rebate(tx, &cfg, "5364604", Direction::U, a("425.85574"), 100, t)
    })?;
    assert_eq!(cred6, a("0.85714"));
    assert_eq!(
        Portfolio::load(&c6, &cfg, t)?.positions["5364604"].qty,
        a("420.85574")
    );
    Ok(())
}

/// 3. Three copy-sizing modes (`target_cash`, `target_shares`, `balance`) + triple budget cap (`max_balance_pct`).
#[test]
fn three_sizing_modes_and_triple_budget_protection() -> Result<()> {
    let mut cfg = Config::load("config.json")?;
    cfg.cash = a("165.16");
    let w = Watchlist::load("watchlist.json")?;
    let wallet = w.accounts[0].address.clone();
    let mut m = fixture_market("5364604")?;
    m.fee_rate_bps = 0;
    let t = m.start + 30_000;
    let b = book_with_asks(t, &[("0.02", "5000")], &[("0.019", "5000")]);
    let target_cash = a("85.714285714285714285");
    let target_qty = a("2857.142857142857142856");

    let run_mode = |mode: SizingMode,
                    ratio: &str,
                    max_bal_pct: &str,
                    cash_start: &str,
                    t_cash: Amount,
                    t_qty: Amount|
     -> Result<(Intent, String)> {
        let mut c = db::memory()?;
        db::put(&c, "capital", &a(cash_start))?;
        let mut r = Risk::of(&cfg);
        r.capital = a(cash_start);
        r.ratio = a(ratio);
        r.sizing_mode = mode;
        r.max_order = a("50");
        r.max_market = a("150");
        r.loss = a("500");
        r.max_balance_pct = a(max_bal_pct);
        r.instant_follow = true;
        save_risk(&c, &cfg, &r)?;
        let mut cfg_m = cfg.clone();
        cfg_m.cash = a(cash_start);
        let e = Engine::new(&cfg_m, &w);
        let f = mk_fill_exact(&m, &wallet, 1, Direction::U, Side::Buy, t_cash, t_qty, t);
        let dec = db::write(&mut c, |tx| {
            e.ingest(
                tx,
                Observation {
                    fill: &f,
                    market: &m,
                    book: Some(&b),
                    observed: t,
                    now: t,
                    history: false,
                },
                &json!({}),
            )
        })?;
        assert_eq!(dec.reason, "BUY");
        let intent = Intent::by_hash(&c, dec.intent.as_deref().unwrap())?.unwrap();
        let alert: String = c.query_row(
            "SELECT body FROM alerts ORDER BY rowid DESC LIMIT 1",
            [],
            |r| r.get(0),
        )?;
        Ok((intent, alert))
    };

    // Mode 1: TargetCash (10% of 85.714285 U = 8.5714285 U -> buys ~428.57 shares at 0.02 = 15% of target shares).
    let (i_cash, alert_cash) = run_mode(
        SizingMode::TargetCash,
        "0.1",
        "0",
        "165.16",
        target_cash,
        target_qty,
    )?;
    assert_eq!(short(i_cash.filled.cash), "8.57");
    assert_eq!(short(i_cash.filled.qty), "428.57");
    assert!(
        alert_cash.contains("方式：按目标金额 10%")
            && alert_cash.contains("目标均价 0.03，我方均价 0.02（便宜 0.01）")
            && alert_cash.contains("占目标份额 15%"),
        "{alert_cash}"
    );

    // Mode 2: TargetShares (10% of 2857.142857 shares = 285.714285 shares -> spends only ~5.71 U at 0.02!).
    // Also works when cash_start (7 U) < cap_shares * limit (285.71 * 0.04 = 11.43 U)!
    let (i_shares, alert_shares) = run_mode(
        SizingMode::TargetShares,
        "0.1",
        "0",
        "7",
        target_cash,
        target_qty,
    )?;
    assert_eq!(short(i_shares.filled.qty), "285.71");
    assert_eq!(short(i_shares.filled.cash), "5.71");
    assert!(
        alert_shares.contains("方式：按目标份额 10%") && alert_shares.contains("占目标份额 10%"),
        "{alert_shares}"
    );

    // Mode 3: Balance (5% of 165.16 U = 8.258 U regardless of target size 1000 U).
    let (i_bal, alert_bal) = run_mode(
        SizingMode::Balance,
        "0.05",
        "0",
        "165.16",
        a("1000"),
        a("2000"),
    )?;
    assert_eq!(short(i_bal.filled.cash), "8.25");
    assert!(alert_bal.contains("方式：按可用余额 5%"), "{alert_bal}");

    // Triple Budget Protection: TargetCash 10% of 1000 U = 100 U, max_order = 50 U,
    // max_balance_pct = 10% of 165.16 U = 16.516 U -> strictly capped to 16.516 U!
    let (i_tri, _) = run_mode(
        SizingMode::TargetCash,
        "0.1",
        "0.1",
        "165.16",
        a("1000"),
        a("33333"),
    )?;
    assert_eq!(short(i_tri.filled.cash), "16.51");
    assert!(i_tri.filled.cash <= a("16.516"));
    Ok(())
}

/// 4. Dynamic relative chase cap (`max_chase_pct`): prevents +0.01 causing +50% slippage at 0.02
///    while preserving +0.01 on 0.50 contracts.
#[test]
fn dynamic_relative_chase_cap_protects_low_price_contracts() -> Result<()> {
    let mut cfg = Config::load("config.json")?;
    cfg.cash = a("500");
    cfg.chase = a("0.01");
    let w = Watchlist::load("watchlist.json")?;
    let wallet = w.accounts[0].address.clone();
    let mut m = fixture_market("5364610")?;
    m.precision = 3;
    m.fee_rate_bps = 0;
    let t = m.start + 30_000;

    let run = |target_price: &str,
               ask_price: &str,
               max_chase_pct: &str|
     -> Result<(&'static str, Option<String>)> {
        let mut c = db::memory()?;
        db::put(&c, "capital", &a("500"))?;
        let mut r = Risk::of(&cfg);
        r.capital = a("500");
        r.fixed = a("10");
        r.ratio = ZERO;
        r.max_order = a("50");
        r.max_market = a("150");
        r.loss = a("500");
        r.instant_follow = true;
        r.max_chase_pct = a(max_chase_pct);
        save_risk(&c, &cfg, &r)?;
        let e = Engine::new(&cfg, &w);
        let target_cash = a("100");
        let target_qty = target_cash.ratio(ONE, a(target_price))?;
        let f = mk_fill_exact(
            &m,
            &wallet,
            1,
            Direction::U,
            Side::Buy,
            target_cash,
            target_qty,
            t,
        );
        let b = book_with_asks(t, &[(ask_price, "5000")], &[("0.01", "5000")]);
        let dec = db::write(&mut c, |tx| {
            e.ingest(
                tx,
                Observation {
                    fill: &f,
                    market: &m,
                    book: Some(&b),
                    observed: t,
                    now: t,
                    history: false,
                },
                &json!({}),
            )
        })?;
        Ok((dec.reason, dec.note))
    };

    // At 0.02 with max_chase_pct=0.20 -> effective chase = min(0.01, 0.004) = 0.004 -> limit = 0.024.
    let (r_high, note_high) = run("0.02", "0.025", "0.2")?;
    assert_eq!(r_high, "深度、限价或起订量");
    assert!(
        note_high.as_deref().unwrap_or("").contains("追价 +0.004")
            && note_high
                .as_deref()
                .unwrap_or("")
                .contains("当前卖一 0.025"),
        "{note_high:?}"
    );
    assert_eq!(run("0.02", "0.024", "0.2")?.0, "BUY");

    // At 0.50 with max_chase_pct=0.20 -> effective chase = min(0.01, 0.10) = 0.01 -> limit = 0.51.
    assert_eq!(run("0.5", "0.51", "0.2")?.0, "BUY");
    assert_eq!(run("0.5", "0.511", "0.2")?.0, "深度、限价或起订量");
    Ok(())
}

/// 5. Market 5364920 7-scenario orderbook matrix + dynamic partial-depth shrink (`49.98 / 50 U`).
#[test]
fn market_5364920_orderbook_matrix_and_dynamic_shrink() -> Result<()> {
    let mut cfg = Config::load("config.json")?;
    cfg.cash = a("500");
    cfg.chase = a("0.01");
    let w = Watchlist::load("watchlist.json")?;
    let wallet = w.accounts[0].address.clone();
    let mut m = fixture_market("5364920")?;
    m.precision = 3;
    m.fee_rate_bps = 0;
    let t = m.start + 30_000;
    // Target avg price ≈ 0.482798 -> limit = 0.492798 (displays 0.483 / 0.493).
    let target_qty = a("1000");
    let target_cash = a("482.798");

    let run = |asks: &[(&str, &str)],
               shrink: bool,
               min_ratio: &str|
     -> Result<(String, Option<String>, Option<Intent>)> {
        let mut c = db::memory()?;
        db::put(&c, "capital", &a("500"))?;
        let mut r = Risk::of(&cfg);
        r.capital = a("500");
        r.fixed = a("50");
        r.ratio = ZERO;
        r.max_order = a("50");
        r.max_market = a("150");
        r.loss = a("500");
        r.instant_follow = true;
        r.dynamic_shrink = shrink;
        r.min_fill_ratio = a(min_ratio);
        save_risk(&c, &cfg, &r)?;
        let e = Engine::new(&cfg, &w);
        let f = mk_fill_exact(
            &m,
            &wallet,
            1,
            Direction::U,
            Side::Buy,
            target_cash,
            target_qty,
            t,
        );
        let b = book_with_asks(t, asks, &[("0.48", "1000")]);
        let dec = db::write(&mut c, |tx| {
            e.ingest(
                tx,
                Observation {
                    fill: &f,
                    market: &m,
                    book: Some(&b),
                    observed: t,
                    now: t,
                    history: false,
                },
                &json!({}),
            )
        })?;
        let intent = match dec.intent {
            Some(ref h) => Intent::by_hash(&c, h)?,
            None => None,
        };
        Ok((dec.reason.to_owned(), dec.note, intent))
    };

    // 1. 0.49 × 103 (50.47 U) -> full 50 U fill even with shrink OFF.
    let (r1, _, i1) = run(&[("0.49", "103")], false, "0")?;
    assert_eq!(r1, "BUY");
    assert_eq!(short(i1.as_ref().unwrap().filled.cash), "50");
    assert!(!i1.unwrap().shrunk);

    // 2a. 0.49 × 102 (49.98 U = 99.96%) with shrink OFF -> REFUSED with detailed note.
    let (r2a, n2a, i2a) = run(&[("0.49", "102")], false, "0")?;
    assert_eq!(r2a, "深度、限价或起订量");
    assert!(i2a.is_none());
    let n2a = n2a.unwrap();
    assert!(
        n2a.contains("限价内盘口深度不足")
            && n2a.contains("49.98 / 50 U")
            && n2a.contains("未开启缩单")
            && n2a.contains("已提交订单：否"),
        "{n2a}"
    );

    // 2b. 0.49 × 102 (49.98 U = 99.96%) with shrink ON (default 95%) -> SHRUNK to ONE clean 49.98 U order!
    let (r2b, _, i2b) = run(&[("0.49", "102")], true, "0")?;
    assert_eq!(r2b, "BUY");
    let i2b = i2b.unwrap();
    assert!(i2b.shrunk);
    assert_eq!(i2b.status, Status::Filled);
    assert_eq!(i2b.filled.cash, a("49.98"));
    assert_eq!(i2b.filled.qty, a("102"));

    // 3. 0.49 × 90 (44.10 U = 88.2% < 95%) with shrink ON -> REFUSED cleanly.
    let (r3, n3, _) = run(&[("0.49", "90")], true, "0.95")?;
    assert_eq!(r3, "深度、限价或起订量");
    assert!(n3.unwrap().contains("低于缩单阈值 95%"));

    // 4. 0.492 × 1000 (<= 0.492798) -> FILLS.
    assert_eq!(run(&[("0.492", "1000")], false, "0")?.0, "BUY");

    // 5. 0.493 × 1000 (> 0.492798) -> REFUSED.
    let (r5, n5, _) = run(&[("0.493", "1000")], false, "0")?;
    assert_eq!(r5, "深度、限价或起订量");
    assert!(n5.unwrap().contains("当前卖价超过追价上限"));

    // 6. 0.50 × 1000 (> 0.492798) -> REFUSED with exact best ask & over-limit gap.
    let (r6, n6, _) = run(&[("0.50", "1000")], false, "0")?;
    assert_eq!(r6, "深度、限价或起订量");
    let n6 = n6.unwrap();
    assert!(
        n6.contains("当前卖价超过追价上限")
            && n6.contains("目标均价 0.483")
            && n6.contains("限价 0.493")
            && n6.contains("当前卖一 0.5（超限 +0.007）")
            && n6.contains("已提交订单：否"),
        "{n6}"
    );

    // 7. Empty asks -> REFUSED as 卖盘为空.
    let (r7, n7, _) = run(&[], false, "0")?;
    assert_eq!(r7, "深度、限价或起订量");
    assert!(n7.unwrap().contains("卖盘为空"));
    Ok(())
}

/// 6. Orderbook-triggered `limit_wait_ms` P0 safety suite:
///    - 0ms delay on normal fillable book
///    - Recovery within window -> EXACTLY 1 order (later deeper drop never duplicates)
///    - Target sell during wait -> immediate cancel, subsequent drop NEVER buys
///    - Target opposite-side buy during wait -> immediate cancel, subsequent drop NEVER buys
///    - Pause/emergency during wait -> fresh DB check blocks buy
///    - Expiry without fill -> emits rich `未买上` diagnostic with lowest ask, later drop NEVER buys
#[test]
fn limit_wait_p0_safety_guards_and_book_recovery() -> Result<()> {
    let mut cfg = Config::load("config.json")?;
    cfg.cash = a("500");
    cfg.chase = a("0.01");
    let w = Watchlist::load("watchlist.json")?;
    let wallet = w.accounts[0].address.clone();
    let mut m = fixture_market("5364920")?;
    m.precision = 3;
    m.fee_rate_bps = 0;
    let t = m.start + 30_000;

    let setup = |wait_ms: u32| -> Result<(Connection, Engine)> {
        let c = db::memory()?;
        db::put(&c, "capital", &a("500"))?;
        db::put(&c, &format!("first:{wallet}"), &true)?;
        let mut r = Risk::of(&cfg);
        r.capital = a("500");
        r.fixed = a("50");
        r.ratio = ZERO;
        r.max_order = a("50");
        r.max_market = a("150");
        r.loss = a("500");
        r.instant_follow = true;
        r.limit_wait_ms = wait_ms;
        save_risk(&c, &cfg, &r)?;
        Ok((c, Engine::new(&cfg, &w)))
    };

    // Case A: Normal fillable book executes immediately (0 waits queued, waited_ms = None).
    {
        let (mut c, e) = setup(250)?;
        let f = mk_fill_exact(
            &m,
            &wallet,
            1,
            Direction::U,
            Side::Buy,
            a("482.798"),
            a("1000"),
            t,
        );
        let b = book_with_asks(t, &[("0.49", "500")], &[("0.48", "500")]);
        let dec = db::write(&mut c, |tx| {
            e.ingest(
                tx,
                Observation {
                    fill: &f,
                    market: &m,
                    book: Some(&b),
                    observed: t,
                    now: t,
                    history: false,
                },
                &json!({}),
            )
        })?;
        assert_eq!(dec.reason, "BUY");
        assert_eq!(e.pending_wait_count(), 0);
        let intent = Intent::by_hash(&c, dec.intent.as_deref().unwrap())?.unwrap();
        assert_eq!(intent.waited_ms, None);
    }

    // Case B: Ask 0.50 -> waits -> drops to 0.49 at +80ms -> executes EXACTLY 1 order -> drops to 0.48 at +150ms -> 0 extra orders!
    {
        let (mut c, e) = setup(250)?;
        let f = mk_fill_exact(
            &m,
            &wallet,
            1,
            Direction::U,
            Side::Buy,
            a("482.798"),
            a("1000"),
            t,
        );
        let b_high = book_with_asks(t, &[("0.50", "500")], &[("0.48", "500")]);
        let dec0 = db::write(&mut c, |tx| {
            e.ingest(
                tx,
                Observation {
                    fill: &f,
                    market: &m,
                    book: Some(&b_high),
                    observed: t,
                    now: t,
                    history: false,
                },
                &json!({}),
            )
        })?;
        assert_eq!(dec0.reason, "等待限价回落");
        assert_eq!(e.pending_wait_count(), 1);
        // No premature 未买上 alert while waiting!
        let missed0: i64 = c.query_row(
            "SELECT count(*) FROM alerts WHERE kind='未买上'",
            [],
            |r| r.get(0),
        )?;
        assert_eq!(missed0, 0);

        // +80ms: orderbook pulls back to 0.49 -> immediate fill!
        let b_ok = book_with_asks(t + 80, &[("0.49", "500")], &[("0.48", "500")]);
        let fired = db::write(&mut c, |tx| e.on_book_update(tx, &m, &b_ok, t + 80))?;
        assert_eq!(fired.len(), 1);
        assert_eq!(fired[0].reason, "BUY");
        assert_eq!(e.pending_wait_count(), 0);
        let intent = Intent::by_hash(&c, fired[0].intent.as_deref().unwrap())?.unwrap();
        assert_eq!(intent.waited_ms, Some(80));

        // +150ms: book drops even further to 0.48 -> MUST NOT trigger a 2nd order!
        let b_low = book_with_asks(t + 150, &[("0.48", "500")], &[("0.47", "500")]);
        let fired2 = db::write(&mut c, |tx| e.on_book_update(tx, &m, &b_low, t + 150))?;
        assert!(fired2.is_empty());
        let order_cnt: i64 = c.query_row("SELECT count(*) FROM intents", [], |r| r.get(0))?;
        assert_eq!(order_cnt, 1);
        let dec_reason: String =
            c.query_row("SELECT reason FROM decisions WHERE id=?", [&f.id], |r| {
                r.get(0)
            })?;
        assert_eq!(dec_reason, "BUY");
    }

    // Case C: Target sells during wait -> wait cancelled immediately; later book drop at +100ms NEVER buys!
    {
        let (mut c, e) = setup(250)?;
        let f_buy = mk_fill_exact(
            &m,
            &wallet,
            1,
            Direction::U,
            Side::Buy,
            a("482.798"),
            a("1000"),
            t,
        );
        let b_high = book_with_asks(t, &[("0.50", "500")], &[("0.48", "500")]);
        assert_eq!(
            db::write(&mut c, |tx| e.ingest(
                tx,
                Observation {
                    fill: &f_buy,
                    market: &m,
                    book: Some(&b_high),
                    observed: t,
                    now: t,
                    history: false
                },
                &json!({})
            ))?
            .reason,
            "等待限价回落"
        );
        assert_eq!(e.pending_wait_count(), 1);

        // +60ms: target sells 500 shares!
        let f_sell = mk_fill_exact(
            &m,
            &wallet,
            2,
            Direction::U,
            Side::Sell,
            a("240"),
            a("500"),
            t + 60,
        );
        db::write(&mut c, |tx| {
            e.ingest(
                tx,
                Observation {
                    fill: &f_sell,
                    market: &m,
                    book: Some(&b_high),
                    observed: t + 60,
                    now: t + 60,
                    history: false,
                },
                &json!({}),
            )
        })?;
        assert_eq!(e.pending_wait_count(), 0);
        let dec_reason: String = c.query_row(
            "SELECT reason FROM decisions WHERE id=?",
            [&f_buy.id],
            |r| r.get(0),
        )?;
        assert_eq!(dec_reason, "等待期间目标已减仓");

        // +100ms: book drops to 0.48 -> 0 orders!
        let b_low = book_with_asks(t + 100, &[("0.48", "500")], &[("0.47", "500")]);
        assert!(db::write(&mut c, |tx| e.on_book_update(tx, &m, &b_low, t + 100))?.is_empty());
        let cnt: i64 = c.query_row("SELECT count(*) FROM intents", [], |r| r.get(0))?;
        assert_eq!(cnt, 0);
    }

    // Case D: Target buys opposite direction during wait -> cancelled immediately!
    {
        let (mut c, e) = setup(250)?;
        let f_up = mk_fill_exact(
            &m,
            &wallet,
            1,
            Direction::U,
            Side::Buy,
            a("482.798"),
            a("1000"),
            t,
        );
        let b_high = book_with_asks(t, &[("0.50", "500")], &[("0.48", "500")]);
        assert_eq!(
            db::write(&mut c, |tx| e.ingest(
                tx,
                Observation {
                    fill: &f_up,
                    market: &m,
                    book: Some(&b_high),
                    observed: t,
                    now: t,
                    history: false
                },
                &json!({})
            ))?
            .reason,
            "等待限价回落"
        );
        let f_dn = mk_fill_exact(
            &m,
            &wallet,
            2,
            Direction::D,
            Side::Buy,
            a("200"),
            a("400"),
            t + 50,
        );
        db::write(&mut c, |tx| {
            e.ingest(
                tx,
                Observation {
                    fill: &f_dn,
                    market: &m,
                    book: Some(&b_high),
                    observed: t + 50,
                    now: t + 50,
                    history: false,
                },
                &json!({}),
            )
        })?;
        assert_eq!(e.pending_wait_count(), 0);
        let b_low = book_with_asks(t + 90, &[("0.48", "500")], &[("0.47", "500")]);
        assert!(db::write(&mut c, |tx| e.on_book_update(tx, &m, &b_low, t + 90))?.is_empty());
        assert_eq!(
            c.query_row::<i64, _, _>("SELECT count(*) FROM intents", [], |r| r.get(0))?,
            0
        );
    }

    // Case E: Pause during wait blocks buy when book recovers!
    {
        let (mut c, e) = setup(250)?;
        let f = mk_fill_exact(
            &m,
            &wallet,
            1,
            Direction::U,
            Side::Buy,
            a("482.798"),
            a("1000"),
            t,
        );
        let b_high = book_with_asks(t, &[("0.50", "500")], &[("0.48", "500")]);
        db::write(&mut c, |tx| {
            e.ingest(
                tx,
                Observation {
                    fill: &f,
                    market: &m,
                    book: Some(&b_high),
                    observed: t,
                    now: t,
                    history: false,
                },
                &json!({}),
            )
        })?;
        db::put(&c, "pause", &true)?;
        let b_low = book_with_asks(t + 80, &[("0.48", "500")], &[("0.47", "500")]);
        assert!(db::write(&mut c, |tx| e.on_book_update(tx, &m, &b_low, t + 80))?.is_empty());
        assert_eq!(e.pending_wait_count(), 0);
        let dec_reason: String =
            c.query_row("SELECT reason FROM decisions WHERE id=?", [&f.id], |r| {
                r.get(0)
            })?;
        assert_eq!(dec_reason, "已暂停开仓");
        assert_eq!(
            c.query_row::<i64, _, _>("SELECT count(*) FROM intents", [], |r| r.get(0))?,
            0
        );
        // A wait that the pause called off is told on its own, with what it waited for.
        // The reminder that opening is still paused is for buys that come after.
        let mut q = c.prepare("SELECT kind,body FROM alerts ORDER BY rowid")?;
        let told = q
            .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        assert_eq!(told.len(), 1, "{told:?}");
        assert_eq!(told[0].0, "未买上");
        assert!(
            told[0]
                .1
                .contains("\n未买上：已暂停开仓，只跟减仓（等待回落期间已暂停开仓｜已等 80ms"),
            "{}",
            told[0].1
        );
    }

    // Case F: Expiry after 250ms emits detailed 未买上 with lowest seen ask (0.495) and never buys later!
    {
        let (mut c, e) = setup(250)?;
        let f = mk_fill_exact(
            &m,
            &wallet,
            1,
            Direction::U,
            Side::Buy,
            a("482.798"),
            a("1000"),
            t,
        );
        let b_high = book_with_asks(t, &[("0.50", "500")], &[("0.48", "500")]);
        db::write(&mut c, |tx| {
            e.ingest(
                tx,
                Observation {
                    fill: &f,
                    market: &m,
                    book: Some(&b_high),
                    observed: t,
                    now: t,
                    history: false,
                },
                &json!({}),
            )
        })?;
        // +150ms: ask improves slightly to 0.495, still > 0.492798 limit.
        let b_mid = book_with_asks(t + 150, &[("0.495", "500")], &[("0.48", "500")]);
        assert!(db::write(&mut c, |tx| e.on_book_update(tx, &m, &b_mid, t + 150))?.is_empty());
        assert_eq!(e.pending_wait_count(), 1);
        // +260ms: deadline expired!
        let expired = db::write(&mut c, |tx| e.expire_waits(tx, t + 260))?;
        assert_eq!(expired, 1);
        assert_eq!(e.pending_wait_count(), 0);
        let note: String = c.query_row(
            "SELECT detail FROM decision_notes WHERE id=?",
            [&f.id],
            |r| r.get(0),
        )?;
        assert!(
            note.contains("等待回落 260ms 未成交") && note.contains("期间最低卖一 0.495"),
            "{note}"
        );
        let missed_alert: String =
            c.query_row("SELECT body FROM alerts WHERE kind='未买上'", [], |r| {
                r.get(0)
            })?;
        assert!(
            missed_alert.contains("期间最低卖一 0.495"),
            "{missed_alert}"
        );
        // +300ms: book drops to 0.48 AFTER expiry -> MUST NOT BUY!
        let b_late = book_with_asks(t + 300, &[("0.48", "500")], &[("0.47", "500")]);
        assert!(db::write(&mut c, |tx| e.on_book_update(tx, &m, &b_late, t + 300))?.is_empty());
        assert_eq!(
            c.query_row::<i64, _, _>("SELECT count(*) FROM intents", [], |r| r.get(0))?,
            0
        );
    }

    // Case G: Existing UNKNOWN/PENDING intent for same source NEVER allows wait trigger!
    {
        let (mut c, e) = setup(250)?;
        let f = mk_fill_exact(
            &m,
            &wallet,
            1,
            Direction::U,
            Side::Buy,
            a("482.798"),
            a("1000"),
            t,
        );
        let b_high = book_with_asks(t, &[("0.50", "500")], &[("0.48", "500")]);
        db::write(&mut c, |tx| {
            e.ingest(
                tx,
                Observation {
                    fill: &f,
                    market: &m,
                    book: Some(&b_high),
                    observed: t,
                    now: t,
                    history: false,
                },
                &json!({}),
            )
        })?;
        // Simulate an already-recorded UNKNOWN intent for the same fill source.
        let stub = Intent::plan(&f, 1, a("50"), a("0.493"), a("0.483"), Default::default());
        c.execute(
            "INSERT INTO intents VALUES(?,?,?,?,?,?)",
            params![
                stub.id,
                stub.hash,
                stub.market,
                "UNKNOWN",
                stub.source,
                serde_json::to_string(&stub)?
            ],
        )?;
        let b_low = book_with_asks(t + 80, &[("0.48", "500")], &[("0.47", "500")]);
        assert!(db::write(&mut c, |tx| e.on_book_update(tx, &m, &b_low, t + 80))?.is_empty());
        assert_eq!(e.pending_wait_count(), 0);
        assert_eq!(
            c.query_row::<i64, _, _>("SELECT count(*) FROM intents", [], |r| r.get(0))?,
            1
        );
    }

    // Case H (P0-2): Rolled-back SQLite transaction after ingest registers a wait leaves ZERO ghost waits!
    {
        let (mut c, e) = setup(250)?;
        let f = mk_fill_exact(
            &m,
            &wallet,
            1,
            Direction::U,
            Side::Buy,
            a("482.798"),
            a("1000"),
            t,
        );
        let b_high = book_with_asks(t, &[("0.50", "500")], &[("0.48", "500")]);
        let rolled: Result<()> = db::write(&mut c, |tx| {
            let dec = e.ingest(
                tx,
                Observation {
                    fill: &f,
                    market: &m,
                    book: Some(&b_high),
                    observed: t,
                    now: t,
                    history: false,
                },
                &json!({}),
            )?;
            assert_eq!(dec.reason, "等待限价回落");
            anyhow::bail!("simulated SQLite rollback after ingest");
        });
        assert!(rolled.is_err());
        // Even if the in-memory hint saw active=true before outer rollback, authoritative SQLite
        // rolled back `kv["pending_waits"]`, so book drop MUST NOT submit any ghost order!
        let b_low = book_with_asks(t + 50, &[("0.48", "500")], &[("0.47", "500")]);
        let fired = db::write(&mut c, |tx| e.on_book_update(tx, &m, &b_low, t + 50))?;
        assert!(fired.is_empty());
        assert_eq!(e.pending_wait_count(), 0);
        assert_eq!(
            c.query_row::<i64, _, _>("SELECT count(*) FROM intents", [], |r| r.get(0))?,
            0
        );
    }

    // Case I (P1-1): Disabling limit_wait_ms=0 while a wait is active cancels it immediately on next book update!
    {
        let (mut c, e) = setup(250)?;
        let f = mk_fill_exact(
            &m,
            &wallet,
            1,
            Direction::U,
            Side::Buy,
            a("482.798"),
            a("1000"),
            t,
        );
        let b_high = book_with_asks(t, &[("0.50", "500")], &[("0.48", "500")]);
        db::write(&mut c, |tx| {
            e.ingest(
                tx,
                Observation {
                    fill: &f,
                    market: &m,
                    book: Some(&b_high),
                    observed: t,
                    now: t,
                    history: false,
                },
                &json!({}),
            )
        })?;
        assert_eq!(e.pending_wait_count(), 1);
        // Live edit turns limit_wait_ms off before book recovers.
        let mut r_off = Risk::load(&c, &cfg)?;
        r_off.limit_wait_ms = 0;
        save_risk(&c, &cfg, &r_off)?;
        let b_low = book_with_asks(t + 60, &[("0.48", "500")], &[("0.47", "500")]);
        assert!(db::write(&mut c, |tx| e.on_book_update(tx, &m, &b_low, t + 60))?.is_empty());
        assert_eq!(e.pending_wait_count(), 0);
        assert_eq!(
            c.query_row::<i64, _, _>("SELECT count(*) FROM intents", [], |r| r.get(0))?,
            0
        );
    }

    // Case J (P1-3): First fill of a brand-new wallet waits then fills -> BOTH 首笔观察 and 模拟跟单 alerts emitted!
    {
        let (mut c, e) = setup(250)?;
        c.execute("DELETE FROM kv WHERE key=?", [format!("first:{wallet}")])?;
        let f = mk_fill_exact(
            &m,
            &wallet,
            1,
            Direction::U,
            Side::Buy,
            a("482.798"),
            a("1000"),
            t,
        );
        let b_high = book_with_asks(t, &[("0.50", "500")], &[("0.48", "500")]);
        db::write(&mut c, |tx| {
            e.ingest(
                tx,
                Observation {
                    fill: &f,
                    market: &m,
                    book: Some(&b_high),
                    observed: t,
                    now: t,
                    history: false,
                },
                &json!({}),
            )
        })?;
        let b_ok = book_with_asks(t + 70, &[("0.49", "500")], &[("0.48", "500")]);
        let fired = db::write(&mut c, |tx| e.on_book_update(tx, &m, &b_ok, t + 70))?;
        assert_eq!(fired.len(), 1);
        let trade_alerts: i64 = c.query_row(
            "SELECT count(*) FROM alerts WHERE kind='模拟跟单'",
            [],
            |r| r.get(0),
        )?;
        assert_eq!(trade_alerts, 1);
    }

    // Case K (P1-4): Backfilled (history=true) target SELL with newer chain order cancels active wait immediately!
    {
        let (mut c, e) = setup(250)?;
        let f_buy = mk_fill_exact(
            &m,
            &wallet,
            1,
            Direction::U,
            Side::Buy,
            a("482.798"),
            a("1000"),
            t,
        );
        let b_high = book_with_asks(t, &[("0.50", "500")], &[("0.48", "500")]);
        db::write(&mut c, |tx| {
            e.ingest(
                tx,
                Observation {
                    fill: &f_buy,
                    market: &m,
                    book: Some(&b_high),
                    observed: t,
                    now: t,
                    history: false,
                },
                &json!({}),
            )
        })?;
        let f_sell_hist = mk_fill_exact(
            &m,
            &wallet,
            2,
            Direction::U,
            Side::Sell,
            a("100"),
            a("200"),
            t + 40,
        );
        db::write(&mut c, |tx| {
            e.ingest(
                tx,
                Observation {
                    fill: &f_sell_hist,
                    market: &m,
                    book: Some(&b_high),
                    observed: t + 40,
                    now: t + 40,
                    history: true,
                },
                &json!({}),
            )
        })?;
        assert_eq!(e.pending_wait_count(), 0);
        let b_low = book_with_asks(t + 80, &[("0.48", "500")], &[("0.47", "500")]);
        assert!(db::write(&mut c, |tx| e.on_book_update(tx, &m, &b_low, t + 80))?.is_empty());
        assert_eq!(
            c.query_row::<i64, _, _>("SELECT count(*) FROM intents", [], |r| r.get(0))?,
            0
        );
    }

    // Case L (P1-2): TargetShares allows cheaper ask within max_market/loss AND blocks exhausted wallet_daily_cap before wait!
    {
        let mut c = db::memory()?;
        db::put(&c, "capital", &a("500"))?;
        let mut r = Risk::of(&cfg);
        r.capital = a("500");
        r.fixed = ZERO;
        r.ratio = a("0.1");
        r.sizing_mode = SizingMode::TargetShares;
        r.max_order = a("50");
        r.max_market = a("6"); // Fits actual ask cost 5.71 U at 0.02, even though vwap estimate 8.57 U > 6 U!
        r.loss = a("6");
        r.instant_follow = true;
        r.limit_wait_ms = 250;
        save_risk(&c, &cfg, &r)?;
        let e = Engine::new(&cfg, &w);
        let f = mk_fill_exact(
            &m,
            &wallet,
            1,
            Direction::U,
            Side::Buy,
            a("85.714285714285714285"),
            a("2857.142857142857142856"),
            t,
        );
        let b_cheap = book_with_asks(t, &[("0.02", "5000")], &[("0.019", "5000")]);
        let dec = db::write(&mut c, |tx| {
            e.ingest(
                tx,
                Observation {
                    fill: &f,
                    market: &m,
                    book: Some(&b_cheap),
                    observed: t,
                    now: t,
                    history: false,
                },
                &json!({}),
            )
        })?;
        assert_eq!(dec.reason, "BUY");

        // Now test exhausted wallet_daily_cap with TargetShares + limit_wait_ms > 0 -> immediate risk block, NO wait!
        let mut c2 = db::memory()?;
        db::put(&c2, "capital", &a("500"))?;
        save_risk(&c2, &cfg, &r)?;
        let wrule = risk::WalletRule {
            daily_loss: Some(a("5")),
            ..Default::default()
        };
        risk::set_wallet_rule(&c2, &wallet, Some(wrule), t)?;
        risk::record_round_result(&c2, &cfg, &wallet, a("5"), ZERO, t)?;
        let e2 = Engine::new(&cfg, &w);
        let b_high = book_with_asks(t, &[("0.05", "5000")], &[("0.01", "5000")]);
        let dec2 = db::write(&mut c2, |tx| {
            e2.ingest(
                tx,
                Observation {
                    fill: &f,
                    market: &m,
                    book: Some(&b_high),
                    observed: t,
                    now: t,
                    history: false,
                },
                &json!({}),
            )
        })?;
        assert_eq!(dec2.reason, "单钱包日亏损已满");
        assert_eq!(e2.pending_wait_count(), 0);
    }

    Ok(())
}

/// 7. Legacy 7-field Risk JSON deserialization & validation & diff checks.
#[test]
fn legacy_risk_json_backward_compat_and_new_fields_validation() -> Result<()> {
    let legacy_json = json!({
        "capital": "150",
        "fixed": "50",
        "ratio": "0.1",
        "maxOrder": "50",
        "maxMarket": "150",
        "maxMarkets": 1,
        "loss": "500"
    });
    let r: Risk = serde_json::from_value(legacy_json)?;
    assert_eq!(r.sizing_mode, SizingMode::TargetCash);
    assert_eq!(r.max_balance_pct, ZERO);
    assert_eq!(r.max_chase_pct, ZERO);
    assert!(!r.dynamic_shrink);
    assert_eq!(r.min_fill_ratio, ZERO);
    assert_eq!(r.effective_min_fill_ratio(), a("0.95"));
    assert_eq!(r.limit_wait_ms, 0);
    assert!(r.problems().is_empty());

    // Invalid bounds rejected cleanly.
    let mut bad = r.clone();
    bad.max_balance_pct = a("1.1");
    bad.max_chase_pct = a("1.5");
    bad.min_fill_ratio = a("0.05");
    bad.limit_wait_ms = 2500;
    let probs = bad.problems();
    assert_eq!(probs.len(), 4, "{probs:?}");

    // Valid configuration raises/diff checks.
    let mut next = r.clone();
    next.sizing_mode = SizingMode::TargetShares;
    next.max_balance_pct = a("0.1");
    next.max_chase_pct = a("0.2");
    next.dynamic_shrink = true;
    next.min_fill_ratio = a("0.9");
    next.limit_wait_ms = 250;
    assert!(next.problems().is_empty());
    assert!(r.raises(&next));
    let changes = r.changes(&next);
    let joined = changes.join("\n");
    assert!(
        joined.contains("目标买入份额 × 10%")
            && joined.contains("单笔余额占比上限：关闭 → 不超过可用余额 10%")
            && joined.contains("相对追价上限：关闭（仅用固定追价） → 不超过目标均价 +20%")
            && joined.contains("盘口不足动态缩单：关闭（必须全额凑齐） → 开启（最低凑齐 90%）")
            && joined.contains("限价回落短等：关闭（立即判定） → 开启（最长等 250 毫秒）"),
        "{joined}"
    );

    // Ensure Predict v2 buy rejects extra shares cleanly (buy_fee_shares == 0).
    let cfg = Config::load("config.json")?;
    let mut m_v2 = fixture_market("5364999")?;
    m_v2.protocol = Protocol::Predict;
    let mut c = db::memory()?;
    let t = m_v2.start + 30_000;
    let mut f = mk_fill_exact(
        &m_v2,
        "0x0000000000000000000000000000000000000001",
        1,
        Direction::U,
        Side::Buy,
        a("100"),
        a("200"),
        t,
    );
    f.fee_in_cash = true;
    let q = orders::quote(
        &m_v2,
        &book_with_asks(t, &[("0.5", "500")], &[("0.49", "500")]),
        Direction::U,
        Side::Buy,
        a("10"),
        a("0.55"),
    )?;
    let mut i_v2 = Intent::plan(&f, 1, a("10"), a("0.55"), a("0.5"), q);
    i_v2.fee_in_cash = true;
    db::write(&mut c, |tx| {
        assert!(i_v2.reserve(tx)?);
        db::put(tx, "proof_height:5364999", &100u64)?;
        orders::reconcile(
            tx,
            &cfg,
            &i_v2.hash,
            Status::Filled,
            Receipt {
                qty: a("20"),
                cash: a("10"),
                fee_asset: a("0.1"),
            },
            t,
        )?;
        Ok(())
    })?;
    let v2_reb = db::write(&mut c, |tx| {
        orders::reconcile_fee_rebate(tx, &cfg, "5364999", Direction::U, a("20.05"), 100, t)
    })?;
    assert_eq!(v2_reb, ZERO);
    Ok(())
}

/// Turning IOC buys on lets a buy take a part where it took nothing before, so it is a change
/// to be looked at twice, like every change that lets more be bought. Turning it off is not.
#[test]
fn turning_ioc_buys_on_is_a_change_to_look_at_twice() -> Result<()> {
    let cfg = Config::load("config.json")?;
    let off = Risk::of(&cfg);
    assert!(!off.ioc_buys);
    let mut on = off.clone();
    on.ioc_buys = true;
    for live in [false, true] {
        assert!(off.raises_with(&on, &cfg, live));
        assert!(!on.raises_with(&off, &cfg, live));
        assert!(!off.same_for(&on, &cfg, live));
        assert_eq!(
            off.changes_with(&on, &cfg, live),
            [
                "实盘买单的订单类型：FOK（不能全部成交就整单取消） → IOC（能成交多少算多少，剩下的取消）"
            ]
        );
        assert_eq!(
            on.changes_with(&off, &cfg, live),
            [
                "实盘买单的订单类型：IOC（能成交多少算多少，剩下的取消） → FOK（不能全部成交就整单取消）"
            ]
        );
    }
    // Stored only when it is on: an older version still reads a ledger where it never was.
    assert!(!serde_json::to_string(&off)?.contains("iocBuys"));
    assert!(serde_json::to_string(&on)?.contains("\"iocBuys\":true"));
    Ok(())
}

/// Letting a final block count sooner takes a confirmation the bot waited for before, so
/// turning it on is a change to be looked at twice. Turning it off is not. Without limits in
/// the ledger it is off.
#[test]
fn letting_a_final_block_count_sooner_is_a_change_to_look_at_twice() -> Result<()> {
    let cfg = Config::load("config.json")?;
    let off = Risk::of(&cfg);
    assert!(!off.final_sooner);
    let mut on = off.clone();
    on.final_sooner = true;
    let (fixed, by_final) = (
        "按固定的确认区块数",
        "按链上最终确认（至少低于最新区块 2 个）",
    );
    for live in [false, true] {
        assert!(off.raises_with(&on, &cfg, live));
        assert!(!on.raises_with(&off, &cfg, live));
        assert!(!off.same_for(&on, &cfg, live));
        assert_eq!(
            off.changes_with(&on, &cfg, live),
            [format!(
                "自己订单和执行钱包的确认方式：{fixed} → {by_final}"
            )]
        );
        assert_eq!(
            on.changes_with(&off, &cfg, live),
            [format!(
                "自己订单和执行钱包的确认方式：{by_final} → {fixed}"
            )]
        );
    }
    // Stored only when it is on: an older version still reads a ledger where it never was.
    assert!(!serde_json::to_string(&off)?.contains("finalSooner"));
    assert!(serde_json::to_string(&on)?.contains("\"finalSooner\":true"));
    let mut c = db::memory()?;
    assert!(!Risk::final_counts_sooner(&c)?);
    db::write(&mut c, |tx| risk::adopt(tx, &cfg, 1_797_770_000_000))?;
    assert!(!Risk::final_counts_sooner(&c)?);
    let base = Risk::load(&c, &cfg)?;
    db::write(&mut c, |tx| {
        risk::change(tx, &cfg, &base, &on, 1_797_770_001_000)
    })?;
    assert!(Risk::final_counts_sooner(&c)?);
    Ok(())
}

/// Recording what the nodes push ahead of the chain places no order and loosens no limit,
/// so turning it on is not a change to be looked at twice. Without limits in the ledger it
/// is off.
#[test]
fn recording_what_is_pushed_ahead_is_no_riskier_change() -> Result<()> {
    let cfg = Config::load("config.json")?;
    let off = Risk::of(&cfg);
    assert!(!off.ahead_watch);
    let mut on = off.clone();
    on.ahead_watch = true;
    let name = "提前看（记录节点提前推送的平台结算交易）";
    for live in [false, true] {
        assert!(!off.raises_with(&on, &cfg, live));
        assert!(!on.raises_with(&off, &cfg, live));
        assert!(!off.same_for(&on, &cfg, live));
        assert_eq!(
            off.changes_with(&on, &cfg, live),
            [format!("{name}：关闭 → 开启（只记录，不下单）")]
        );
        assert_eq!(
            on.changes_with(&off, &cfg, live),
            [format!("{name}：开启（只记录，不下单） → 关闭")]
        );
    }
    // Stored only when it is on: an older version still reads a ledger where it never was.
    assert!(!serde_json::to_string(&off)?.contains("aheadWatch"));
    assert!(serde_json::to_string(&on)?.contains("\"aheadWatch\":true"));
    let mut c = db::memory()?;
    assert!(!Risk::watches_ahead(&c)?);
    db::write(&mut c, |tx| risk::adopt(tx, &cfg, 1_797_770_000_000))?;
    assert!(!Risk::watches_ahead(&c)?);
    let base = Risk::load(&c, &cfg)?;
    db::write(&mut c, |tx| {
        risk::change(tx, &cfg, &base, &on, 1_797_770_001_000)
    })?;
    assert!(Risk::watches_ahead(&c)?);
    Ok(())
}

/// Buying with what is pushed ahead of the chain makes orders for what no block holds yet:
/// turning it on is a change to be looked at twice, turning it off is not. Without limits
/// in the ledger it is off. On, it has the nodes push although the record was not asked for.
#[test]
fn buying_with_what_is_pushed_ahead_is_a_riskier_change() -> Result<()> {
    let cfg = Config::load("config.json")?;
    let off = Risk::of(&cfg);
    assert!(!off.ahead_buys);
    let mut on = off.clone();
    on.ahead_buys = true;
    let name = "提前下单（按节点提前推送的平台结算交易）";
    let (no, yes) = (
        "关闭（等成交上链再下单）",
        "开启（对方的买入还没上链就跟着下单）",
    );
    for live in [false, true] {
        assert!(off.raises_with(&on, &cfg, live));
        assert!(!on.raises_with(&off, &cfg, live));
        assert!(!off.same_for(&on, &cfg, live));
        assert_eq!(
            off.changes_with(&on, &cfg, live),
            [format!("{name}：{no} → {yes}")]
        );
        assert_eq!(
            on.changes_with(&off, &cfg, live),
            [format!("{name}：{yes} → {no}")]
        );
    }
    // Stored only when it is on: an older version still reads a ledger where it never was.
    assert!(!serde_json::to_string(&off)?.contains("aheadBuys"));
    assert!(serde_json::to_string(&on)?.contains("\"aheadBuys\":true"));
    let mut c = db::memory()?;
    assert!(!Risk::buys_ahead(&c)? && !Risk::watches_ahead(&c)?);
    db::write(&mut c, |tx| risk::adopt(tx, &cfg, 1_797_770_000_000))?;
    assert!(!Risk::buys_ahead(&c)? && !Risk::watches_ahead(&c)?);
    let base = Risk::load(&c, &cfg)?;
    db::write(&mut c, |tx| {
        risk::change(tx, &cfg, &base, &on, 1_797_770_001_000)
    })?;
    assert!(Risk::buys_ahead(&c)?);
    assert!(!Risk::load(&c, &cfg)?.ahead_watch);
    assert!(
        Risk::watches_ahead(&c)?,
        "what it buys with has to be pushed"
    );
    // The bot may turn it off on its own account, and says whether it did.
    assert!(risk::stop_ahead_buys(
        &c,
        &cfg,
        "made up",
        1_797_770_002_000
    )?);
    assert!(!Risk::buys_ahead(&c)? && !Risk::watches_ahead(&c)?);
    assert!(!risk::stop_ahead_buys(
        &c,
        &cfg,
        "made up",
        1_797_770_003_000
    )?);
    Ok(())
}

/// 8. Risk restart preservation (`risk::next_start`) keeps console execution helpers across file edits.
#[test]
fn risk_restart_preserves_new_console_execution_helpers() -> Result<()> {
    let cfg = Config::load("config.json")?;
    let mut c = db::memory()?;
    let t = 1_797_770_000_000i64;
    db::write(&mut c, |tx| risk::adopt(tx, &cfg, t))?;
    let base = Risk::load(&c, &cfg)?;
    let mut edited = base.clone();
    edited.sizing_mode = SizingMode::Balance;
    edited.max_balance_pct = a("0.1");
    edited.max_chase_pct = a("0.2");
    edited.dynamic_shrink = true;
    edited.min_fill_ratio = a("0.9");
    edited.limit_wait_ms = 250;
    edited.ioc_buys = true;
    edited.final_sooner = true;
    edited.ahead_watch = true;
    edited.ahead_buys = true;
    db::write(&mut c, |tx| {
        risk::change(tx, &cfg, &base, &edited, t + 1_000)
    })?;

    // Simulate config file money-limit edit on restart: new money limits apply, console execution helpers stay!
    let mut cfg2 = cfg.clone();
    cfg2.max_order = a("25");
    let adopted = risk::next_start(&c, &cfg2)?;
    assert_eq!(adopted.max_order, a("25"));
    assert!(
        adopted.ioc_buys && adopted.final_sooner && adopted.ahead_watch && adopted.ahead_buys,
        "set in the chat, the file has no place for them"
    );
    assert_eq!(adopted.sizing_mode, SizingMode::Balance);
    assert_eq!(adopted.max_balance_pct, a("0.1"));
    assert_eq!(adopted.max_chase_pct, a("0.2"));
    assert!(adopted.dynamic_shrink);
    assert_eq!(adopted.min_fill_ratio, a("0.9"));
    assert_eq!(adopted.limit_wait_ms, 250);
    Ok(())
}
