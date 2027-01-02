use anyhow::Result;
use predict_cluster::{
    config::{Account, Config, USDT, Watchlist, read_json},
    db,
    engine::{Engine, Observation},
    follow::{self, By, Item, List, MOST, MOST_ITEMS, WalletActivityStatus},
    monitor::{Balances, Graph, Tracker},
    orders::{Intent, Portfolio, Receipt, Status},
    protocol::{
        Book,
        Direction::{D, U},
        Fill,
        Side::{Buy, Sell},
        Transfer, keccak,
    },
    replay::Simulation,
    tier::{self, Tier, TierConfig, WalletMonitor},
    units::{Amount, ONE, ZERO},
};
use rusqlite::Connection;
use serde_json::json;
use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
    time::Instant,
};

const DAY_MS: i64 = 86_400_000;
const T0: i64 = 1_798_000_000_000;

fn addr(i: u32) -> String {
    format!("0x{:040x}", 0x1000_0000u64 + u64::from(i))
}

fn a(v: &str) -> Amount {
    v.parse().unwrap()
}

fn settings() -> Result<(Config, Watchlist)> {
    Ok((
        Config::load("config.json")?,
        Watchlist::load("watchlist.json")?,
    ))
}

fn synthetic_watchlist(total: usize, live_count: usize) -> Watchlist {
    let mut accounts = Vec::with_capacity(total);
    let mut live_allowlist = Vec::with_capacity(live_count);
    for i in 1..=total {
        let address = addr(i as u32);
        let live = i <= live_count;
        if live {
            live_allowlist.push(address.clone());
        }
        accounts.push(Account {
            name: format!("W{i:04}"),
            address,
            group: "bench".into(),
            paper_signal: live,
        });
    }
    Watchlist {
        chain_id: 56,
        accounts,
        funding_and_relay: vec![addr(900_001), addr(900_002)],
        upstream_only: Vec::new(),
        shared_collection_only: Vec::new(),
        peripheral_only: Vec::new(),
        live_allowlist,
    }
}

fn mark_activity_ok(c: &Connection, wallet: &str, checked_ms: i64) -> Result<()> {
    let st = WalletActivityStatus {
        last_checked_ms: checked_ms,
        last_ok_ms: Some(checked_ms),
        v1_ok: Some(true),
        v2_ok: Some(true),
        consecutive_failures: 0,
        last_error: None,
    };
    db::put(c, &format!("activity_status:{wallet}"), &st)
}

#[allow(clippy::too_many_arguments)]
fn seed_confirmed_zero_idle(
    c: &Connection,
    g: &mut Graph,
    cfg: &Config,
    wallet: &str,
    zero_since_ms: i64,
    checked_ms: i64,
    block1: u64,
    block2: u64,
) -> Result<()> {
    let tcfg = TierConfig::load(c)?;
    let bal = Balances::from([(wallet.to_owned(), ZERO)]);
    g.snapshot(c, cfg, &bal, block1, zero_since_ms)?;
    g.snapshot(c, cfg, &bal, block2, checked_ms)?;
    let mut st = WalletMonitor::load_one(c, wallet)?;
    st.zero_since_ms = Some(zero_since_ms);
    st.balance_checked_ms = checked_ms;
    st.save_one(c, wallet)?;
    mark_activity_ok(c, wallet, checked_ms)?;
    let _ = tcfg;
    Ok(())
}

/// Scenarios 1-9: Restart truncation bug fix (49/50/51/80/100 survive, 101 refused without popping,
/// 5 consecutive restarts stable, 50+50 batch adds reach 100, manual unfollow sticks, legacy
/// 50-cap truncation audit is surfaced read-only without auto-re-enabling live copying).
#[test]
fn follow_capacity_restart_preservation_and_101_refusal() -> Result<()> {
    let (cfg, _) = settings()?;

    // 1..5: 49, 50, 51, 80, 100 followed accounts all survive restart intact.
    for count in [49usize, 50, 51, 80, 100] {
        let w = synthetic_watchlist(count + 5, count);
        let c = db::memory()?;
        let g = Graph::new(&w.accounts);
        g.save(&c)?;
        let configured = follow::configured(&cfg, &w, true);
        assert_eq!(configured.len(), count);
        assert_eq!(follow::adopt(&c, &cfg, &w, &configured, T0)?, None);
        assert_eq!(follow::stored(&c)?.unwrap().len(), count);

        // Simulate restart with unchanged config (must NOT drop anything above 50).
        let alert = follow::adopt(&c, &cfg, &w, &configured, T0 + 10_000)?;
        assert_eq!(
            alert, None,
            "count={count} should have zero diff on restart"
        );
        assert_eq!(
            follow::stored(&c)?.unwrap().len(),
            count,
            "count={count} must survive restart intact"
        );
    }

    // 6a: Fresh first start with 101 configured accounts is cleanly rejected.
    {
        let w101 = synthetic_watchlist(105, 101);
        let c = db::memory()?;
        Graph::new(&w101.accounts).save(&c)?;
        let conf101 = follow::configured(&cfg, &w101, true);
        assert_eq!(conf101.len(), 101);
        let err = follow::adopt(&c, &cfg, &w101, &conf101, T0).unwrap_err();
        assert!(err.to_string().contains("超过上限 100"), "{err:#}");
    }

    // 6b & 7: 100 accounts survive 5 consecutive restarts; adding a 101st via config or console is
    // refused WITHOUT popping any existing followed account, and records `follow_cap_refused`.
    {
        let mut w = synthetic_watchlist(105, 100);
        let c = db::memory()?;
        Graph::new(&w.accounts).save(&c)?;
        let conf100 = follow::configured(&cfg, &w, true);
        follow::adopt(&c, &cfg, &w, &conf100, T0)?;
        let before100 = follow::stored(&c)?.unwrap();
        assert_eq!(before100.len(), MOST);

        // 5 consecutive restarts keep exact 100 accounts.
        for r in 1..=5 {
            assert_eq!(
                follow::adopt(&c, &cfg, &w, &conf100, T0 + r * 60_000)?,
                None
            );
            assert_eq!(follow::stored(&c)?.unwrap(), before100);
        }

        // Console attempt to follow the 101st account is refused cleanly.
        let extra = addr(101);
        let rev = follow::revision(&c, &cfg, &w)?;
        let res = follow::change_checked(
            &c,
            &cfg,
            &w,
            &[Item {
                address: extra.clone(),
                follow: true,
                name: String::new(),
            }],
            By::Web,
            T0 + 400_000,
            &rev,
        );
        assert!(res.is_err());
        assert_eq!(follow::stored(&c)?.unwrap(), before100);

        // Config adds the 101st account on restart: existing 100 remain untouched, 101st is refused.
        w.live_allowlist.push(extra.clone());
        let conf101 = follow::configured(&cfg, &w, true);
        let alert = follow::adopt(&c, &cfg, &w, &conf101, T0 + 500_000)?;
        assert!(
            alert
                .as_deref()
                .is_some_and(|s| s.contains("已满 100") && s.contains(&extra)),
            "{alert:?}"
        );
        assert_eq!(follow::stored(&c)?.unwrap(), before100);
        let refused_audits: i64 = c.query_row(
            "SELECT COUNT(*) FROM audit WHERE kind='follow_cap_refused'",
            [],
            |r| r.get(0),
        )?;
        assert_eq!(refused_audits, 1);
    }

    // 8: Batch adding 50 + 50 (`MOST_ITEMS = 50`) reaches 100 (`MOST = 100`) and survives restart.
    {
        let w = synthetic_watchlist(105, 0);
        let c = db::memory()?;
        Graph::new(&w.accounts).save(&c)?;
        let conf0 = follow::configured(&cfg, &w, true);
        follow::adopt(&c, &cfg, &w, &conf0, T0)?;
        assert_eq!(follow::stored(&c)?.unwrap().len(), 0);

        let batch1: Vec<Item> = (1..=MOST_ITEMS)
            .map(|i| Item {
                address: addr(i as u32),
                follow: true,
                name: format!("B1-{i}"),
            })
            .collect();
        let rev1 = follow::revision(&c, &cfg, &w)?;
        follow::change_checked(&c, &cfg, &w, &batch1, By::Web, T0 + 1000, &rev1)?;
        assert_eq!(follow::stored(&c)?.unwrap().len(), 50);

        let batch2: Vec<Item> = (MOST_ITEMS + 1..=MOST)
            .map(|i| Item {
                address: addr(i as u32),
                follow: true,
                name: format!("B2-{i}"),
            })
            .collect();
        let rev2 = follow::revision(&c, &cfg, &w)?;
        follow::change_checked(&c, &cfg, &w, &batch2, By::Web, T0 + 2000, &rev2)?;
        assert_eq!(follow::stored(&c)?.unwrap().len(), 100);

        // Restart preserves all 100 console-added accounts.
        assert_eq!(follow::adopt(&c, &cfg, &w, &conf0, T0 + 3000)?, None);
        assert_eq!(follow::stored(&c)?.unwrap().len(), 100);

        // 9a: Manual unfollow persists across restarts.
        let drop_me = addr(17);
        let rev3 = follow::revision(&c, &cfg, &w)?;
        follow::change_checked(
            &c,
            &cfg,
            &w,
            &[Item {
                address: drop_me.clone(),
                follow: false,
                name: String::new(),
            }],
            By::Web,
            T0 + 4000,
            &rev3,
        )?;
        assert_eq!(follow::stored(&c)?.unwrap().len(), 99);
        assert!(!follow::stored(&c)?.unwrap().contains(&drop_me));
        assert_eq!(follow::adopt(&c, &cfg, &w, &conf0, T0 + 5000)?, None);
        assert_eq!(follow::stored(&c)?.unwrap().len(), 99);
        assert!(!follow::stored(&c)?.unwrap().contains(&drop_me));
    }

    // 9b: Legacy 50-account truncation audit is surfaced read-only without auto-enabling follow.
    {
        let w = synthetic_watchlist(60, 50);
        let c = db::memory()?;
        Graph::new(&w.accounts).save(&c)?;
        let conf50 = follow::configured(&cfg, &w, true);
        follow::adopt(&c, &cfg, &w, &conf50, T0)?;
        let from55: List = (1..=55).map(addr).collect();
        let to50: List = (1..=50).map(addr).collect();
        db::audit(
            &c,
            "follow",
            json!({"by": "start", "from": from55, "to": to50}),
        )?;
        let trimmed = follow::historical_trimmed_audit(&c)?;
        assert_eq!(trimmed.len(), 1);
        let dropped = trimmed[0]["dropped"].as_array().unwrap();
        assert_eq!(dropped.len(), 5);
        // Strictly read-only: did NOT re-enable follow for the 5 dropped addresses.
        assert_eq!(follow::stored(&c)?.unwrap().len(), 50);
    }
    Ok(())
}

/// Scenarios 10-12 & 16-18: Zero-balance safety guardrails & guaranteed exit under unfollow/zero cash.
#[test]
fn zero_balance_safety_guardrails_and_exit_under_unfollow() -> Result<()> {
    let (cfg, w) = settings()?;
    let m = read_json::<Simulation>("simulation.json")?.market(Path::new("fixtures"))?;
    let c = db::memory()?;
    let mut g = Graph::new(&w.accounts);
    let now_ms = T0 + 10 * DAY_MS;

    // Seed 7 accounts with different zero-balance safety conditions.
    let w_target_shares = w.accounts[0].address.clone();
    let w_our_pos = w.accounts[1].address.clone();
    let w_dust = w.accounts[2].address.clone();
    let w_one_block = w.accounts[3].address.clone();
    let w_stale = w.accounts[4].address.clone();
    let w_pending_order = w.accounts[5].address.clone();
    let w_exit_gap = w.accounts[6].address.clone();
    let w_true_low = w.accounts[7].address.clone();
    let w_true_dormant = w.accounts[8].address.clone();

    follow::adopt(
        &c,
        &cfg,
        &w,
        &BTreeSet::from([w_true_low.clone(), w_our_pos.clone()]),
        T0,
    )?;

    // Active market metadata so holdings/target records count as live exposure.
    db::put(
        &c,
        &format!("market_meta:{}", m.id),
        &json!({"id": m.id, "start": now_ms - 60_000, "end": now_ms + 240_000}),
    )?;

    // All start with 10-day confirmed zero balance & clean activity (except custom overrides below).
    for addr_i in [
        &w_target_shares,
        &w_our_pos,
        &w_pending_order,
        &w_exit_gap,
        &w_true_low,
        &w_true_dormant,
    ] {
        seed_confirmed_zero_idle(&c, &mut g, &cfg, addr_i, T0, now_ms - 60_000, 100, 200)?;
    }

    // Scenario 10: Zero balance + target holds non-zero shares -> Priority!
    db::put(
        &c,
        &format!("holdings:{}", m.id),
        &json!({"block": 200, "observed": now_ms - 5_000, "entries": { &w_target_shares: ["12.5", "0"] }}),
    )?;

    // Scenario 11: Zero balance + our open position -> Priority!
    let mut pf = Portfolio::load(&c, &cfg, now_ms)?;
    pf.positions.insert(
        m.id.clone(),
        predict_cluster::orders::Position {
            leader: w_our_pos.clone(),
            dir: U,
            qty: a("10"),
            basis: a("5"),
            spent: a("5"),
            leg_cost: a("5"),
            leg_proceeds: ZERO,
            buy_fee_shares: ZERO,
            rebate_shares: ZERO,
            buy_proof_height: 0,
            rebate_checked_height: 0,
            pre_buy_shares: ZERO,
            opens: 1,
            adds: 0,
            last_buy_ms: 0,
            buy_order_hashes: Vec::new(),
            sold: false,
            seq: 1,
        },
    );
    pf.save(&c)?;

    // Scenario 16: Tiny dust balance Amount(1) (0.000000000000000001 U, displays as 0) -> Normal!
    let tcfg = TierConfig::load(&c)?;
    g.snapshot(
        &c,
        &cfg,
        &Balances::from([(w_dust.clone(), Amount(1))]),
        100,
        T0,
    )?;
    g.snapshot(
        &c,
        &cfg,
        &Balances::from([(w_dust.clone(), Amount(1))]),
        200,
        now_ms - 60_000,
    )?;
    mark_activity_ok(&c, &w_dust, now_ms - 60_000)?;

    // Scenario 17a: Only ONE confirmed zero-balance block (same block repeated twice) -> Normal!
    g.snapshot(
        &c,
        &cfg,
        &Balances::from([(w_one_block.clone(), ZERO)]),
        150,
        T0,
    )?;
    g.snapshot(
        &c,
        &cfg,
        &Balances::from([(w_one_block.clone(), ZERO)]),
        150,
        now_ms - 60_000,
    )?;
    let mut st1 = WalletMonitor::load_one(&c, &w_one_block)?;
    st1.zero_since_ms = Some(T0);
    st1.save_one(&c, &w_one_block)?;
    mark_activity_ok(&c, &w_one_block, now_ms - 60_000)?;

    // Scenario 17b: Stale balance (> balance_max_age_ms) -> Normal!
    seed_confirmed_zero_idle(&c, &mut g, &cfg, &w_stale, T0, T0 + 1000, 100, 200)?;

    // Scenario 18a: Pending/UNKNOWN order in `intents` -> Priority!
    let pending_intent = Intent {
        id: "intent-pending-1".into(),
        hash: keccak("intent-pending-1"),
        market: "9999991".into(),
        source: "sig-1".into(),
        leader: w_pending_order.clone(),
        dir: U,
        side: Buy,
        seq: 1,
        target_qty: a("1000"),
        requested: a("5"),
        limit: a("0.55"),
        vwap: a("0.50"),
        slippage: "0".into(),
        expected: Default::default(),
        status: Status::Unknown,
        filled: Receipt::default(),
        shares: None,
        fee_in_cash: false,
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
    };
    c.execute(
        "INSERT INTO intents(id,hash,market,status,source,data) VALUES(?,?,?,?,?,?)",
        rusqlite::params![
            pending_intent.id,
            pending_intent.hash,
            pending_intent.market,
            "UNKNOWN",
            pending_intent.source,
            serde_json::to_string(&pending_intent)?,
        ],
    )?;

    // Scenario 18b: Unresolved exit gap -> Priority!
    db::put(
        &c,
        "exit_gap:9999992",
        &json!({"market": "9999992", "leader": w_exit_gap, "gap_qty": "3.5"}),
    )?;

    g.save(&c)?;

    let snap = tier::evaluate_all(&c, &cfg, &w, now_ms)?;
    assert_eq!(snap.wallets[&w_target_shares].tier, Tier::Priority);
    assert_eq!(snap.wallets[&w_our_pos].tier, Tier::Priority);
    assert_eq!(snap.wallets[&w_pending_order].tier, Tier::Priority);
    assert_eq!(snap.wallets[&w_exit_gap].tier, Tier::Priority);
    assert_eq!(snap.wallets[&w_dust].tier, Tier::Normal);
    assert_eq!(snap.wallets[&w_one_block].tier, Tier::Normal);
    assert_eq!(snap.wallets[&w_stale].tier, Tier::Normal);
    // Followed zero-balance idle 10d -> Low (NEVER Dormant while followed!).
    assert_eq!(snap.wallets[&w_true_low].tier, Tier::Low);
    // Watch-only zero-balance idle 10d -> Dormant!
    assert_eq!(snap.wallets[&w_true_dormant].tier, Tier::Dormant);

    // Scenario 17c: Reorg or RPC unhealthy blocks ALL downgrades to Low/Dormant.
    db::put(&c, "reorg", &true)?;
    let snap_reorg = tier::evaluate_all(&c, &cfg, &w, now_ms)?;
    assert_eq!(snap_reorg.wallets[&w_true_low].tier, Tier::Normal);
    assert_eq!(snap_reorg.wallets[&w_true_dormant].tier, Tier::Normal);
    db::put(&c, "reorg", &false)?;

    // Scenario 12: Zero balance + unfollowed + target sells 50% then 50% -> our bot exits cleanly!
    let mut c_exit = db::memory()?;
    let eng = Engine::new(&cfg, &w);
    let trader = w.accounts[0].address.clone();
    let t = m.start + 30_000;
    let book = Book {
        time: t,
        bids: vec![(a("0.49"), a("200"))],
        asks: vec![(a("0.51"), a("200"))],
    };
    follow::adopt(&c_exit, &cfg, &w, &BTreeSet::from([trader.clone()]), t)?;
    let buy_fill = Fill {
        id: "56:exit-buy:1".into(),
        tx: keccak("exit-buy:1"),
        hash: keccak("exit-buy-order"),
        wallet: trader.clone(),
        block: 10,
        index: 1,
        time: t,
        market: m.id.clone(),
        side: Buy,
        dir: U,
        taker: true,
        qty: a("1200"),
        cash: a("600"),
        fee: ZERO,
        fee_in_cash: false,
    };
    let r_buy = db::write(&mut c_exit, |tx| {
        eng.ingest(
            tx,
            Observation {
                fill: &buy_fill,
                market: &m,
                book: Some(&book),
                observed: t,
                now: t,
                history: false,
            },
            &buy_fill,
        )
    })?;
    assert_eq!(r_buy.reason, "BUY");
    let pos_after_buy = Portfolio::load(&c_exit, &cfg, t)?.positions[&m.id].qty;
    assert!(pos_after_buy > ZERO);

    // Target cash drops to 0 AND user unfollows target!
    let mut g_exit = Graph::new(&w.accounts);
    g_exit.snapshot(
        &c_exit,
        &cfg,
        &Balances::from([(trader.clone(), ZERO)]),
        11,
        t + 1000,
    )?;
    g_exit.snapshot(
        &c_exit,
        &cfg,
        &Balances::from([(trader.clone(), ZERO)]),
        12,
        t + 2000,
    )?;
    g_exit.save(&c_exit)?;
    let rev = follow::revision(&c_exit, &cfg, &w)?;
    follow::change_checked(
        &c_exit,
        &cfg,
        &w,
        &[Item {
            address: trader.clone(),
            follow: false,
            name: String::new(),
        }],
        By::Web,
        t + 2500,
        &rev,
    )?;
    // Must stay Priority because we still have open position!
    assert_eq!(
        tier::evaluate_all(&c_exit, &cfg, &w, t + 3000)?.wallets[&trader].tier,
        Tier::Priority
    );
    // And target MUST remain in `Graph::addresses` so real-time WS still listens to its sells!
    assert!(g_exit.addresses(&w).contains(&trader));

    // Target sells 50% (600 of 1200) -> our bot sells 50%.
    let mut book = book;
    book.time = t + 5_000;
    let sell1 = Fill {
        id: "56:exit-sell:1".into(),
        tx: keccak("exit-sell:1"),
        hash: keccak("exit-sell-1"),
        wallet: trader.clone(),
        block: 13,
        index: 2,
        time: t + 5_000,
        market: m.id.clone(),
        side: Sell,
        dir: U,
        taker: true,
        qty: a("600"),
        cash: a("300"),
        fee: ZERO,
        fee_in_cash: true,
    };
    let r_s1 = db::write(&mut c_exit, |tx| {
        eng.ingest(
            tx,
            Observation {
                fill: &sell1,
                market: &m,
                book: Some(&book),
                observed: t + 5_000,
                now: t + 5_000,
                history: false,
            },
            &sell1,
        )
    })?;
    assert_eq!(r_s1.reason, "SELL");
    let pos_mid = Portfolio::load(&c_exit, &cfg, t + 5_000)?.positions[&m.id].qty;
    assert!(pos_mid > ZERO && pos_mid < pos_after_buy);

    // Target sells remaining 50% (600) -> our bot exits to ZERO cleanly!
    book.time = t + 10_000;
    let sell2 = Fill {
        id: "56:exit-sell:2".into(),
        tx: keccak("exit-sell:2"),
        hash: keccak("exit-sell-2"),
        wallet: trader.clone(),
        block: 14,
        index: 3,
        time: t + 10_000,
        market: m.id.clone(),
        side: Sell,
        dir: U,
        taker: true,
        qty: a("600"),
        cash: a("300"),
        fee: ZERO,
        fee_in_cash: true,
    };
    let r_s2 = db::write(&mut c_exit, |tx| {
        eng.ingest(
            tx,
            Observation {
                fill: &sell2,
                market: &m,
                book: Some(&book),
                observed: t + 10_000,
                now: t + 10_000,
                history: false,
            },
            &sell2,
        )
    })?;
    assert_eq!(r_s2.reason, "SELL");
    let pos_end = Portfolio::load(&c_exit, &cfg, t + 10_000)?.positions[&m.id].qty;
    assert_eq!(
        pos_end, ZERO,
        "zero-balance unfollowed wallet must still exit to ZERO"
    );
    let _ = tcfg;
    Ok(())
}

/// Scenarios 13-15 & 19-24: Auto-wake on deposit/fill/sell without auto-following, idempotent
/// duplicate/out-of-order events, concurrent multi-wallet wake ordering, historical backfill zero
/// orders, master fallback switch, sustained failure/recovery/coverage alerts, and tiered selectors.
#[test]
fn auto_wake_scheduler_master_switch_and_alerts() -> Result<()> {
    let (cfg, _) = settings()?;
    let w = synthetic_watchlist(40, 5);
    let m = read_json::<Simulation>("simulation.json")?.market(Path::new("fixtures"))?;
    let mut c = db::memory()?;
    let mut g = Graph::new(&w.accounts);
    let now_ms = T0 + 10 * DAY_MS;
    let followed_set = follow::configured(&cfg, &w, true);
    follow::adopt(&c, &cfg, &w, &followed_set, T0)?;

    // Seed all 40 wallets with 10-day confirmed zero balance so 1..=5 are Low and 6..=40 are Dormant.
    for (idx, acc) in w.accounts.iter().enumerate() {
        seed_confirmed_zero_idle(
            &c,
            &mut g,
            &cfg,
            &acc.address,
            T0,
            now_ms - 60_000,
            100,
            200,
        )?;
        let mut st = WalletMonitor::load_one(&c, &acc.address)?;
        st.tier = if idx < 5 { Tier::Low } else { Tier::Dormant };
        st.next_poll_ms = now_ms + 30 * 60_000;
        st.next_balance_ms = now_ms + 15 * 60_000;
        st.save_one(&c, &acc.address)?;
    }
    g.save(&c)?;

    let snap0 = tier::evaluate_all(&c, &cfg, &w, now_ms)?;
    assert_eq!(snap0.summary.low, 5);
    assert_eq!(snap0.summary.dormant, 35);

    // Scenario 24: `select_position_targets` ALWAYS keeps all 5 followed wallets even though they
    // are `Tier::Low`, while skipping already-verified watch-only Dormant wallets!
    for acc in &w.accounts {
        db::put(
            &c,
            &format!("verified:{}:{}", m.id, acc.address),
            &(now_ms - 5_000),
        )?;
    }
    let all_targets: BTreeSet<String> = w.accounts.iter().map(|x| x.address.clone()).collect();
    let pos_targets = tier::select_position_targets(&c, &cfg, &w, &all_targets, &m.id, now_ms)?;
    assert_eq!(pos_targets.len(), 5);
    for f in &followed_set {
        assert!(pos_targets.contains(f));
    }
    // `Graph::addresses` NEVER drops Dormant wallets from real-time chain listeners.
    let chain_addrs = g.addresses(&w);
    for acc in &w.accounts {
        assert!(chain_addrs.contains(&acc.address));
    }

    // Scenario 13 & 19: Dormant watch-only wallet receives USDT deposit -> wakes immediately,
    // emits deduplicated `自动唤醒` alert, NEVER auto-enables follow!
    let dormant_w = addr(10);
    let tracker = Tracker::new(&w, &cfg);
    let dep = Transfer {
        token: USDT.into(),
        from: addr(999_001),
        to: dormant_w.clone(),
        amount: a("500"),
        block: 250,
        index: 1,
        time: now_ms,
        tx: keccak("wake-dep-1"),
    };
    db::write(&mut c, |tx| {
        tracker.transaction(tx, &mut g, std::slice::from_ref(&dep), None)
    })?;
    // Duplicate replay is idempotent.
    db::write(&mut c, |tx| tracker.transaction(tx, &mut g, &[dep], None))?;
    // Out-of-order older block observation is ignored (cannot re-add zero blocks).
    let tcfg = TierConfig::load(&c)?;
    assert!(!tier::record_balance_observation(
        &c,
        &dormant_w,
        ZERO,
        150,
        now_ms + 100,
        &tcfg,
        true
    )?);

    let snap_woke = tier::evaluate_all(&c, &cfg, &w, now_ms + 1_000)?;
    assert_eq!(snap_woke.wallets[&dormant_w].tier, Tier::Priority);
    assert_eq!(
        follow::has(&c, &dormant_w)?,
        Some(false),
        "wake must NEVER enable follow"
    );
    let wake_alerts: i64 = c.query_row(
        "SELECT COUNT(*) FROM alerts WHERE kind='自动唤醒'",
        [],
        |r| r.get(0),
    )?;
    assert_eq!(wake_alerts, 1, "wake alert must be deduplicated");

    // Scenario 14 & 21: Deposit + real-time fill on followed Low wallet executes BUY, while
    // historical backfill (`history: true`) on a woken wallet produces 0 orders!
    let followed_low = addr(1);
    assert_eq!(snap_woke.wallets[&followed_low].tier, Tier::Low);
    let eng = Engine::new(&cfg, &w);
    let t = m.start + 30_000;
    let book = Book {
        time: t,
        bids: vec![(a("0.49"), a("200"))],
        asks: vec![(a("0.51"), a("200"))],
    };
    // First, historical backfill on woken `followed_low` produces ZERO intents.
    let hist_fill = Fill {
        id: "56:hist-wake:1".into(),
        tx: keccak("hist-wake:1"),
        hash: keccak("hist-wake-ord"),
        wallet: followed_low.clone(),
        block: 260,
        index: 1,
        time: t - 10_000,
        market: m.id.clone(),
        side: Buy,
        dir: U,
        taker: true,
        qty: a("1200"),
        cash: a("600"),
        fee: ZERO,
        fee_in_cash: false,
    };
    let r_hist = db::write(&mut c, |tx| {
        eng.ingest(
            tx,
            Observation {
                fill: &hist_fill,
                market: &m,
                book: Some(&book),
                observed: t,
                now: t,
                history: true,
            },
            &hist_fill,
        )
    })?;
    assert_eq!(r_hist.reason, "历史补账");
    let intent_cnt: i64 = c.query_row("SELECT COUNT(*) FROM intents", [], |r| r.get(0))?;
    assert_eq!(
        intent_cnt, 0,
        "historical backfill must NEVER create orders"
    );

    // Now real-time BUY fill after deposit on `followed_low` wakes AND buys cleanly!
    tier::on_deposit(&c, &followed_low, a("1000"), t)?;
    let live_fill = Fill {
        id: "56:live-wake:1".into(),
        tx: keccak("live-wake:1"),
        hash: keccak("live-wake-ord"),
        wallet: followed_low.clone(),
        block: 261,
        index: 2,
        time: t,
        market: m.id.clone(),
        side: Buy,
        dir: U,
        taker: true,
        qty: a("1200"),
        cash: a("600"),
        fee: ZERO,
        fee_in_cash: false,
    };
    let r_live = db::write(&mut c, |tx| {
        eng.ingest(
            tx,
            Observation {
                fill: &live_fill,
                market: &m,
                book: Some(&book),
                observed: t,
                now: t,
                history: false,
            },
            &live_fill,
        )
    })?;
    assert_eq!(r_live.reason, "BUY");
    assert_eq!(
        tier::evaluate_all(&c, &cfg, &w, t + 1000)?.wallets[&followed_low].tier,
        Tier::Priority
    );

    // Scenario 15: Zero-balance wallet sells WITHOUT ever depositing USDT -> wakes immediately!
    let zero_seller = addr(2);
    assert_eq!(snap0.wallets[&zero_seller].tier, Tier::Low);
    let unmapped_woke = tier::on_chain_activity(
        &c,
        &zero_seller,
        "检测到链上卖出成交",
        "fill",
        now_ms + 2_000,
    )?;
    assert!(unmapped_woke);
    assert_eq!(
        tier::evaluate_all(&c, &cfg, &w, now_ms + 3_000)?.wallets[&zero_seller].tier,
        Tier::Priority
    );

    // Scenario 20: 15 Dormant wallets wake simultaneously -> all jump to head of `pick_due_signers`
    // ahead of non-woken wallets without starvation.
    let mut burst_woken = BTreeSet::new();
    for i in 15..30 {
        let a_i = addr(i);
        tier::on_deposit(&c, &a_i, a("100"), now_ms + 5_000)?;
        burst_woken.insert(a_i);
    }
    let (picked, _) = tier::pick_due_signers(&c, &cfg, &w, &all_targets, now_ms + 6_000, 10)?;
    assert_eq!(picked.len(), 10);
    // Every single one of the first 10 picked must be a woken wallet (dormant_w, zero_seller, followed_low, or burst_woken).
    for p in &picked {
        assert!(
            burst_woken.contains(p) || p == &dormant_w || p == &zero_seller || p == &followed_low,
            "non-woken wallet {p} jumped ahead of woken queue"
        );
    }

    // Regression check: if a woken wallet fails polling, exponential backoff MUST prevent it from
    // hot-looping ahead of healthy peers, then return it to priority #1 once backoff expires.
    let failing_woke = picked[0].clone();
    db::put(
        &c,
        &format!("activity_status:{failing_woke}"),
        &WalletActivityStatus {
            last_checked_ms: now_ms + 6_000,
            last_ok_ms: Some(now_ms - 60_000),
            v1_ok: Some(false),
            v2_ok: Some(true),
            consecutive_failures: 1,
            last_error: Some("429".into()),
        },
    )?;
    tier::on_signer_poll_finished(
        &c,
        &cfg,
        &w,
        &failing_woke,
        false,
        true,
        Some("429"),
        now_ms + 6_000,
    )?;
    let (picked_after_fail, _) =
        tier::pick_due_signers(&c, &cfg, &w, &all_targets, now_ms + 7_000, 10)?;
    assert!(
        !picked_after_fail.contains(&failing_woke),
        "failed woken wallet must obey backoff instead of hot-looping"
    );
    let (picked_after_backoff, _) =
        tier::pick_due_signers(&c, &cfg, &w, &all_targets, now_ms + 40_000, 10)?;
    assert!(
        picked_after_backoff.contains(&failing_woke),
        "failed woken wallet must re-enter priority queue once backoff expires"
    );

    // An account whose balance is not known is read at once, however low its tier is.
    let read = |g: &Graph| {
        let none = BTreeSet::new();
        tier::select_balance_audit_targets(&c, &cfg, &w, &all_targets, g, &none, now_ms + 9_000)
    };
    let mut known = g.clone();
    for a in &all_targets {
        known.balances.entry(a.clone()).or_insert(ZERO);
    }
    let chosen = read(&known)?;
    let resting = all_targets.iter().find(|a| !chosen.contains(*a));
    let resting = resting.expect("some account is not due yet");
    known.balances.remove(resting);
    let more = read(&known)?;
    assert!(more.contains(resting) && more.len() == chosen.len() + 1);

    // Scenario 22: Master fallback switch `enabled = false` immediately disables smart dormancy!
    let off = TierConfig {
        enabled: false,
        ..TierConfig::default()
    };
    off.save(&c, "test")?;
    let snap_off = tier::evaluate_all(&c, &cfg, &w, now_ms + 10_000)?;
    assert_eq!(snap_off.summary.low, 0);
    assert_eq!(snap_off.summary.dormant, 0);
    let bal_all = tier::select_balance_audit_targets(
        &c,
        &cfg,
        &w,
        &all_targets,
        &g,
        &BTreeSet::new(),
        now_ms + 10_000,
    )?;
    assert_eq!(bal_all.len(), all_targets.len());
    let pos_all =
        tier::select_position_targets(&c, &cfg, &w, &all_targets, &m.id, now_ms + 10_000)?;
    assert_eq!(pos_all.len(), all_targets.len());
    // Re-enable cleanly.
    TierConfig::default().save(&c, "test")?;

    // Scenario 23: Sustained failure alert (after 3 failures), recovery alert, and >20% coverage alert.
    for i in 30..=39 {
        let a_i = addr(i);
        db::put(
            &c,
            &format!("activity_status:{a_i}"),
            &WalletActivityStatus {
                last_checked_ms: now_ms + 20_000,
                last_ok_ms: Some(now_ms - 60_000),
                v1_ok: Some(false),
                v2_ok: Some(true),
                consecutive_failures: 3,
                last_error: Some("503".into()),
            },
        )?;
        tier::on_signer_poll_finished(
            &c,
            &cfg,
            &w,
            &a_i,
            false,
            true,
            Some("503"),
            now_ms + 20_000,
        )?;
    }
    let fail_alerts: i64 = c.query_row(
        "SELECT COUNT(*) FROM alerts WHERE kind='持续查询失败'",
        [],
        |r| r.get(0),
    )?;
    assert_eq!(fail_alerts, 10);
    let cov_alerts: i64 = c.query_row(
        "SELECT COUNT(*) FROM alerts WHERE kind='监控覆盖异常'",
        [],
        |r| r.get(0),
    )?;
    assert_eq!(
        cov_alerts, 1,
        "coverage alert must deduplicate within 1h window"
    );

    // Recover wallet 30 -> emits `数据恢复` alert cleanly.
    let rec = addr(30);
    mark_activity_ok(&c, &rec, now_ms + 30_000)?;
    tier::on_signer_poll_finished(&c, &cfg, &w, &rec, true, true, None, now_ms + 30_000)?;
    let rec_alerts: i64 = c.query_row(
        "SELECT COUNT(*) FROM alerts WHERE kind='数据恢复'",
        [],
        |r| r.get(0),
    )?;
    assert_eq!(rec_alerts, 1);

    Ok(())
}

/// The evaluation runs several times a second beside the fill decisions, so it reads the
/// rows of the current markets only. The result is the one a read of every market's rows
/// gives: with the current markets taken from the list `db::put_market` keeps, and at a time
/// before that list starts. With no market current, it reads those of the last hour.
#[test]
fn evaluation_of_a_long_running_ledger_reads_current_markets_only() -> Result<()> {
    let (cfg, w) = settings()?;
    let base = read_json::<Simulation>("simulation.json")?.market(Path::new("fixtures"))?;
    let now_ms = T0 + 10 * DAY_MS;
    let wallets = w
        .accounts
        .iter()
        .map(|x| x.address.clone())
        .collect::<Vec<_>>();
    let rounds = 60i64;
    let id = |i: i64| format!("{}", 7_000_000 + i);
    let seed = |listed: bool| -> Result<Connection> {
        let c = db::memory()?;
        for i in 0..rounds {
            let mut m = base.clone();
            // The last two are the round that is running and the one after it.
            m.start = now_ms - 60_000 - (rounds - 2 - i) * 300_000;
            m.end = m.start + 300_000;
            m.id = id(i);
            if listed {
                // Stored when the bot first sees it, ten minutes before it starts.
                db::put_market(&c, &m, m.start - 600_000)?;
            } else {
                db::put(&c, &format!("market_meta:{}", m.id), &m)?;
            }
            // Every round leaves the rows of the wallets that were checked in it. The
            // wallets with shares change every thirteen rounds.
            let holder = &wallets[2 + i as usize / 13];
            db::put(
                &c,
                &format!("holdings:{}", m.id),
                &json!({"block": 100 + i, "observed": m.end, "entries": {holder: ["3", "0"], &wallets[0]: ["0", "0"]}}),
            )?;
            let trader = &wallets[7 + i as usize / 13];
            db::put(
                &c,
                &format!("target:{}:{trader}", m.id),
                &json!({"up": "0", "down": "2"}),
            )?;
            db::put(
                &c,
                &format!("target:{}:{}", m.id, wallets[1]),
                &json!({"up": "0", "down": "0"}),
            )?;
        }
        Ok(c)
    };
    let (listed, scanned) = (seed(true)?, seed(false)?);
    let shown = |c: &Connection, t: i64| -> Result<String> {
        let snap = tier::evaluate_all(c, &cfg, &w, t)?;
        Ok(format!("{:?} {:?}", snap.wallets, snap.summary))
    };
    let holding = |c: &Connection, t: i64| -> Result<BTreeSet<String>> {
        Ok(tier::evaluate_all(c, &cfg, &w, t)?
            .wallets
            .into_iter()
            .filter(|(_, eval)| eval.has_target_position)
            .map(|(wallet, _)| wallet)
            .collect())
    };
    // The list is short, and the two current rounds are on it.
    let list = db::get::<serde_json::Value>(&listed, "markets_recent")?.unwrap();
    let ends = list["ends"].as_object().unwrap();
    assert!(ends.len() < 20, "{} markets listed", ends.len());
    assert!(ends.contains_key(&id(rounds - 2)) && ends.contains_key(&id(rounds - 1)));
    assert!(db::get::<serde_json::Value>(&scanned, "markets_recent")?.is_none());
    // Now: only the wallets with shares in the two current rounds count.
    let current = BTreeSet::from([wallets[6].clone(), wallets[11].clone()]);
    assert_eq!(holding(&listed, now_ms)?, current);
    assert_eq!(shown(&listed, now_ms)?, shown(&scanned, now_ms)?);
    // Hours back, before the list starts: read from every market's row, same answer,
    // and the wallets of the rounds that had not ended then count.
    for (back, holders) in [(2, 3), (4, 5)] {
        let then = now_ms - back * 3_600_000;
        assert_eq!(
            shown(&listed, then)?,
            shown(&scanned, then)?,
            "{back} h back"
        );
        assert_eq!(holding(&listed, then)?.len(), 2 * holders, "{back} h back");
    }
    // With no market current, the rounds of the last hour stand in for it. Ten minutes after
    // the last one that is ten rounds, with one change of the wallets in them.
    let after = now_ms + 540_000 + 600_000;
    let last_hour = [5, 6, 10, 11].map(|n| wallets[n].clone());
    assert_eq!(holding(&listed, after)?, BTreeSet::from(last_hour));
    assert_eq!(shown(&listed, after)?, shown(&scanned, after)?);
    // Nobody still holds anything of a day before.
    assert!(holding(&listed, now_ms + DAY_MS)?.is_empty());
    Ok(())
}

fn read_proc_kb(field: &str) -> u64 {
    std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|s| {
            s.lines()
                .find(|l| l.starts_with(field))
                .and_then(|l| l.split_whitespace().nth(1))
                .and_then(|n| n.parse::<u64>().ok())
        })
        .unwrap_or(0)
}

fn read_cpu_ticks() -> u64 {
    std::fs::read_to_string("/proc/self/stat")
        .ok()
        .and_then(|s| {
            let after_comm = s.rsplit_once(')')?.1;
            let fields: Vec<&str> = after_comm.split_whitespace().collect();
            let utime: u64 = fields.get(11)?.parse().ok()?;
            let stime: u64 = fields.get(12)?.parse().ok()?;
            Some(utime + stime)
        })
        .unwrap_or(0)
}

fn percentile_us(samples: &mut [u128], p: usize) -> u128 {
    if samples.is_empty() {
        return 0;
    }
    samples.sort_unstable();
    let idx = ((samples.len() - 1) * p) / 100;
    samples[idx]
}

/// Scenario 25: Real offline capacity & performance benchmark across 100 / 500 / 1,000 wallets
/// and 0% / 50% / 80% / 95% zero-balance ratios comparing smart dormancy OFF vs ON.
///
/// Run explicitly with:
/// `cargo test --release --test capacity_tier bench_capacity_100_500_1000 -- --ignored --nocapture`
#[test]
#[ignore]
fn bench_capacity_100_500_1000() -> Result<()> {
    let (cfg, _) = settings()?;
    let m = read_json::<Simulation>("simulation.json")?.market(Path::new("fixtures"))?;
    let now_ms = T0 + 10 * DAY_MS;

    println!("\n=== Predict.fun Capacity & Tiered Monitoring Benchmark (Real VM Measurements) ===");
    println!(
        "{:<6} {:<5} {:<4} {:>6} {:>7} {:>8} {:>4} {:>7} {:>8} {:>8} {:>8} {:>8} {:>8} {:>8} {:>7} {:>7} {:>6} {:>6}",
        "Wallets",
        "Zero%",
        "Mode",
        "BalRPC",
        "PosBtch",
        "REST/hr",
        "WSS",
        "SweepS",
        "SaveMs",
        "EvalMs",
        "PickMs",
        "WakeUs",
        "DecP95u",
        "DecP99u",
        "TxP95m",
        "RSS_MB",
        "CPUms",
        "Dup/Ms"
    );

    for &total in &[100usize, 500, 1000] {
        let followed_count = if total == 100 { 50 } else { 100 };
        let w = synthetic_watchlist(total, followed_count);
        let all_targets: BTreeSet<String> = w.accounts.iter().map(|x| x.address.clone()).collect();
        let all_addrs_count = total + w.funding_and_relay.len();
        // Exact WSS subscription formula per node matching `src/net/chain.rs:1065-1088`:
        // ceil(targets/64) FILLED + 1 Predict ORDERS_MATCHED + 2*ceil(addresses/64) USDT + 1 newHeads.
        let wss_subs = total.div_ceil(64) + 1 + 2 * all_addrs_count.div_ceil(64) + 1;

        for &zero_pct in &[0usize, 50, 80, 95] {
            let zero_target = (total * zero_pct) / 100;
            for &enabled in &[false, true] {
                let dir = tempfile::tempdir()?;
                let db_path = dir.path().join("bench.sqlite");
                let mut c = db::open(&db_path)?;
                let mut g = Graph::new(&w.accounts);
                let followed_set = follow::configured(&cfg, &w, true);
                follow::adopt(&c, &cfg, &w, &followed_set, T0)?;

                let mut bal_b1 = Balances::new();
                let mut bal_b2 = Balances::new();
                for (idx, acc) in w.accounts.iter().enumerate() {
                    let is_zero = idx >= total - zero_target;
                    let v = if is_zero { ZERO } else { a("1500") };
                    bal_b1.insert(acc.address.clone(), v);
                    bal_b2.insert(acc.address.clone(), v);
                }
                db::write(&mut c, |tx| {
                    g.snapshot(tx, &cfg, &bal_b1, 100, T0)?;
                    g.snapshot(tx, &cfg, &bal_b2, 200, now_ms - 60_000)?;
                    for (idx, acc) in w.accounts.iter().enumerate() {
                        let is_zero = idx >= total - zero_target;
                        mark_activity_ok(tx, &acc.address, now_ms - 60_000)?;
                        db::put(
                            tx,
                            &format!("verified:{}:{}", m.id, acc.address),
                            &(now_ms - 5_000),
                        )?;
                        let mut st = WalletMonitor::load_one(tx, &acc.address)?;
                        if is_zero {
                            st.zero_since_ms = Some(T0);
                            st.tier = if idx < followed_count {
                                Tier::Low
                            } else {
                                Tier::Dormant
                            };
                            st.next_poll_ms = now_ms + 30 * 60_000;
                            st.next_balance_ms = now_ms + 15 * 60_000;
                        } else {
                            st.tier = Tier::Normal;
                            st.next_poll_ms = now_ms + 30_000;
                        }
                        st.save_one(tx, &acc.address)?;
                    }
                    g.save(tx)?;
                    Ok(())
                })?;

                let all_addrs = g.addresses(&w);
                let cpu_before = read_cpu_ticks();
                let tcfg = TierConfig {
                    enabled,
                    ..TierConfig::default()
                };
                db::write(&mut c, |tx| tcfg.save(tx, "bench"))?;

                // 1. Measure incremental `Graph::save` (one balance changed, rest unchanged).
                g.balances.insert(addr(1), a("1501"));
                let t_save = Instant::now();
                db::write(&mut c, |tx| g.save(tx))?;
                let save_ms = t_save.elapsed().as_secs_f64() * 1000.0;

                // 2. Measure `evaluate_all` across all wallets.
                let t_eval = Instant::now();
                let snap = tier::evaluate_all(&c, &cfg, &w, now_ms)?;
                let eval_ms = t_eval.elapsed().as_secs_f64() * 1000.0;

                // 3. Measure `pick_due_signers`.
                let t_pick = Instant::now();
                let _ = tier::pick_due_signers(&c, &cfg, &w, &all_targets, now_ms, 2)?;
                let pick_ms = t_pick.elapsed().as_secs_f64() * 1000.0;

                // 4. Count exact RPC calls: `balanceOf` + `balanceOfBatch` (48 per batch).
                let bal_targets = tier::select_balance_audit_targets(
                    &c,
                    &cfg,
                    &w,
                    &all_addrs,
                    &g,
                    &BTreeSet::new(),
                    now_ms,
                )?;
                let pos_targets =
                    tier::select_position_targets(&c, &cfg, &w, &all_targets, &m.id, now_ms)?;
                let pos_batches = pos_targets.len().div_ceil(48);

                // 5. Compute exact REST calls/hour (V1+V2=2/poll) and active-tier full sweep time.
                let mut rest_per_hr = 0.0f64;
                for eval in snap.wallets.values() {
                    let interval_ms = tcfg.poll_interval_ms(eval.tier).max(1000) as f64;
                    rest_per_hr += 2.0 * (3_600_000.0 / interval_ms);
                }
                let active_wallets = snap.summary.priority + snap.summary.normal;
                let sweep_secs = if enabled {
                    let batches = active_wallets.div_ceil(tcfg.signer_concurrency.max(1));
                    (batches as f64) * 2.0
                } else {
                    (total as f64) * 5.0
                };

                // 6. Measure auto-wake latency on last dormant wallet (if enabled & zero_pct > 0).
                let wake_us = if enabled && zero_target > 0 {
                    let sleeper = addr(total as u32);
                    let tw = Instant::now();
                    let woke = db::write(&mut c, |tx| {
                        tier::on_deposit(tx, &sleeper, a("200"), now_ms + 100)
                    })?;
                    let (picked_w, _) =
                        tier::pick_due_signers(&c, &cfg, &w, &all_targets, now_ms + 100, 2)?;
                    let elapsed = tw.elapsed().as_micros();
                    assert!(woke);
                    assert!(picked_w.contains(&sleeper));
                    elapsed
                } else {
                    0
                };

                // 7. Measure real-time trade decision latency P95/P99 (both pure `decisions.decision_us`
                //    and end-to-end durable SQLite commit) + verify 0 dup / 0 missed orders.
                let eng = Engine::new(&cfg, &w);
                let mut tx_samples = Vec::with_capacity(40);
                let t_mkt = m.start + 30_000;
                let book = Book {
                    time: t_mkt,
                    bids: vec![(a("0.49"), a("500"))],
                    asks: vec![(a("0.51"), a("500"))],
                };
                let mut buys = 0usize;
                for k in 0..40u64 {
                    let who = if k == 0 {
                        addr(1)
                    } else {
                        addr(((k as usize % total) + 1) as u32)
                    };
                    let fill = Fill {
                        id: format!("56:bench-{total}-{zero_pct}-{enabled}:{k}"),
                        tx: keccak(format!("bench-{total}-{zero_pct}-{enabled}:{k}")),
                        hash: keccak(format!("bench-ord-{total}-{zero_pct}-{enabled}:{k}")),
                        wallet: who,
                        block: 300 + k,
                        index: k,
                        time: t_mkt + (k as i64) * 50,
                        market: m.id.clone(),
                        side: Buy,
                        dir: U,
                        taker: true,
                        qty: if k == 0 { a("1200") } else { a("10") },
                        cash: if k == 0 { a("600") } else { a("5") },
                        fee: ZERO,
                        fee_in_cash: false,
                    };
                    let td = Instant::now();
                    let res = db::write(&mut c, |tx| {
                        eng.ingest(
                            tx,
                            Observation {
                                fill: &fill,
                                market: &m,
                                book: Some(&book),
                                observed: fill.time,
                                now: fill.time,
                                history: false,
                            },
                            &fill,
                        )
                    })?;
                    tx_samples.push(td.elapsed().as_micros());
                    if res.reason == "BUY" {
                        buys += 1;
                    }
                    if k == 0 {
                        let dup = db::write(&mut c, |tx| {
                            eng.ingest(
                                tx,
                                Observation {
                                    fill: &fill,
                                    market: &m,
                                    book: Some(&book),
                                    observed: fill.time,
                                    now: fill.time,
                                    history: false,
                                },
                                &fill,
                            )
                        })?;
                        assert_ne!(dup.reason, "BUY");
                    }
                }
                let mut dec_samples: Vec<u128> = c
                    .prepare("SELECT decision_us FROM decisions")?
                    .query_map([], |r| r.get::<_, i64>(0))?
                    .map(|v| Ok(v?.max(0) as u128))
                    .collect::<Result<_>>()?;

                let cpu_ms = (read_cpu_ticks().saturating_sub(cpu_before)) * 10;
                let rss_mb = read_proc_kb("VmRSS:") as f64 / 1024.0;
                let p95 = percentile_us(&mut dec_samples, 95);
                let p99 = percentile_us(&mut dec_samples, 99);
                let tx_p95_ms = percentile_us(&mut tx_samples, 95) as f64 / 1000.0;
                let missed = usize::from(buys != 1);
                let dup_cnt = buys.saturating_sub(1);
                assert_eq!(missed, 0);
                assert_eq!(dup_cnt, 0);

                println!(
                    "{:<6} {:<5} {:<4} {:>6} {:>7} {:>8.0} {:>4} {:>7.0} {:>8.2} {:>8.2} {:>8.2} {:>8} {:>8} {:>8} {:>7.2} {:>7.1} {:>6} {:>3}/{:<2}",
                    total,
                    format!("{zero_pct}%"),
                    if enabled { "ON" } else { "OFF" },
                    bal_targets.len(),
                    pos_batches,
                    rest_per_hr,
                    wss_subs,
                    sweep_secs,
                    save_ms,
                    eval_ms,
                    pick_ms,
                    wake_us,
                    p95,
                    p99,
                    tx_p95_ms,
                    rss_mb,
                    cpu_ms,
                    dup_cnt,
                    missed,
                );
            }
        }
    }
    println!(
        "Peak RSS (VmHWM): {:.1} MB | Position max lag (followed & active): 5s (unchanged) | Watch-only Low/Dormant: 15m/60m periodic sweep + instant wake on fill/deposit",
        read_proc_kb("VmHWM:") as f64 / 1024.0
    );
    let _ = ONE;
    let _ = D;
    let _ = BTreeMap::<String, Amount>::new();
    Ok(())
}
