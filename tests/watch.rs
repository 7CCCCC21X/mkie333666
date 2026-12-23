use anyhow::Result;
use predict_cluster::{
    config::{Config, EXCHANGES, EXCLUDED, USDT, Watchlist},
    db,
    monitor::{Balances, CANDIDATE_TTL_MS, Graph, Tracker},
    protocol::{Transfer, keccak},
    units::{Amount, ZERO, hex},
};
use std::collections::{BTreeMap, BTreeSet};

fn wallet(i: u32) -> String {
    format!("0x{i:040x}")
}
fn transfer(i: u64, from: &str, to: &str, amount: &str) -> Transfer {
    Transfer {
        token: USDT.into(),
        from: from.into(),
        to: to.into(),
        amount: amount.parse().unwrap(),
        block: 1,
        index: i,
        time: 1000,
        tx: keccak(i.to_string()),
    }
}
fn settings() -> Result<(Config, Watchlist)> {
    Ok((
        Config::load("config.json")?,
        Watchlist::load("watchlist.json")?,
    ))
}

#[test]
fn strict_crossing_tx_aggregation_and_redelivery_after_clear() -> Result<()> {
    let (cfg, w) = settings()?;
    let mut c = db::memory()?;
    let mut g = Graph::new(&w.accounts);
    let a = &w.accounts[2].address;
    let tracker = Tracker::new(&w, &cfg);
    let initial = Balances::from([(a.clone(), "1000".parse()?)]);
    assert!(g.snapshot(&c, &cfg, &initial, 1, 1000)?.is_empty());
    let x = transfer(1, &wallet(1), a, "25");
    let mut y = transfer(2, a, &wallet(1), "25");
    y.tx = x.tx.clone();
    assert!(tracker.transaction(&c, &mut g, &[x, y], None)?.is_empty());
    // Crossing again after a dip is reported on the next Beijing day only.
    const DAY: i64 = 86_400_000;
    for (i, n, deposit, day, cross) in [
        (3, "0.000000000000000001", true, 0, 1),
        (4, "20", true, 0, 0),
        (5, "1020.000000000000000001", false, 0, 0),
        (6, "1001", true, 0, 0),
        (7, "1", false, 0, 0),
        (8, "1", true, 1, 1),
        (9, "1", false, 1, 0),
        (10, "1", true, 1, 0),
    ] {
        let mut t = if deposit {
            transfer(i, &wallet(1), a, n)
        } else {
            transfer(i, a, &wallet(1), n)
        };
        t.time += day * DAY;
        let count = db::write(&mut c, |c| {
            tracker.transaction(c, &mut g, std::slice::from_ref(&t), None)
        })?
        .len();
        assert_eq!(count, cross);
        assert!(tracker.transaction(&c, &mut g, &[t], None)?.is_empty());
    }
    assert_eq!(db::notifications(&c)?["queued"], 2);
    assert_eq!(g.balances[a], "1001".parse()?);
    // A late report of the first day, after a gap, is not sent any more.
    let mut late = transfer(11, a, &wallet(1), "1");
    tracker.transaction(&c, &mut g, &[late.clone()], None)?;
    late = transfer(12, &wallet(1), a, "1");
    assert!(tracker.transaction(&c, &mut g, &[late], None)?.is_empty());
    let body: String = c.query_row(
        "SELECT body FROM alerts WHERE kind='余额超线' ORDER BY created_ms DESC LIMIT 1",
        [],
        |r| r.get(0),
    )?;
    assert!(
        body.ends_with("\n同一账号每天只提醒第一次超线（北京时间）"),
        "{body}"
    );
    Ok(())
}
#[test]
fn a_balance_alert_rounds_the_cash_and_shows_the_address_when_there_is_no_note() -> Result<()> {
    let (cfg, mut w) = settings()?;
    let c = db::memory()?;
    // An account added without a note, and one with a note.
    w.accounts[2].name = " ".into();
    let (a, b) = (w.accounts[2].address.clone(), w.accounts[3].address.clone());
    let mut g = Graph::new(&w.accounts);
    let tracker = Tracker::new(&w, &cfg);
    let below = Balances::from([(a.clone(), "999.5".parse()?), (b.clone(), "999.5".parse()?)]);
    assert!(g.snapshot(&c, &cfg, &below, 1, 1000)?.is_empty());
    for (i, who) in [(1, &a), (2, &b)] {
        let paid = transfer(i, &wallet(1), who, "0.56260576170212766");
        assert_eq!(tracker.transaction(&c, &mut g, &[paid], None)?.len(), 1);
    }
    let bodies = c
        .prepare("SELECT body FROM alerts WHERE kind='余额超线' ORDER BY rowid")?
        .query_map([], |r| r.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let top = |body: &str| {
        body.lines()
            .skip(1)
            .take(4)
            .map(str::to_owned)
            .collect::<Vec<_>>()
    };
    // Not yet on a list of its own, the configured paper signal decides.
    assert!(w.accounts[2].paper_signal && w.accounts[3].paper_signal);
    for (body, title, who) in [
        (&bodies[0], "模拟跟单".to_owned(), &a),
        (
            &bodies[1],
            format!("{}  ·  模拟跟单", w.accounts[3].name),
            &b,
        ),
    ] {
        let expected_portfolio = predict_cluster::units::predict_portfolio_url(who)?;
        assert_eq!(
            top(body),
            [
                title,
                who.clone(),
                "Predict 钱包现金 1000.06 U，持仓另计".to_owned(),
                expected_portfolio,
            ],
            "{body}"
        );
    }
    Ok(())
}
#[test]
fn two_hop_debit_fee_and_combined_alert_remain_watch_only_on_restart() -> Result<()> {
    let (cfg, w) = settings()?;
    let temp = tempfile::tempdir()?;
    let path = temp.path().join("watch.sqlite");
    let c = db::open(&path)?;
    let mut g = Graph::new(&w.accounts);
    let root = &w.funding_and_relay[0];
    let tracker = Tracker::new(&w, &cfg);
    for h in [
        transfer(1, root, &wallet(1), "1500"),
        transfer(2, &wallet(1), &wallet(2), "1498"),
        transfer(3, &wallet(2), &wallet(3), "1497"),
    ] {
        tracker.transaction(&c, &mut g, &[h], None)?;
    }
    let a = wallet(3);
    assert_eq!(g.candidates[&a].path.len(), 3);
    assert!(g.retry(&a, 2000).is_none());
    assert!(!g.waiting(2001, 10).contains(&a));
    assert!(g.confirm(&c, &cfg, &a, "", Some("1497".parse()?), 5000)?);
    assert!(!g.confirm(&c, &cfg, &a, "重命名", Some("1500".parse()?), 6000)?);
    g.save(&c)?;
    drop(c);
    let c = db::open(&path)?;
    let g = Graph::load(&c, &w)?;
    assert!(!g.accounts[&a].paper_signal);
    assert_eq!(g.accounts[&a].group, "watch_only");
    assert_eq!(g.paths[&a][0].from, *root);
    assert_eq!(db::notifications(&c)?["queued"], 1);
    let message: String = c.query_row("SELECT body FROM alerts", [], |r| r.get(0))?;
    assert!(message.contains("余额同时超过") && message.contains(root) && message.contains(&a));
    Ok(())
}
#[test]
fn a_candidate_unconfirmed_a_week_after_its_funding_is_dropped_until_funded_again() -> Result<()> {
    let (cfg, w) = settings()?;
    let c = db::memory()?;
    let mut g = Graph::new(&w.accounts);
    let tracker = Tracker::new(&w, &cfg);
    let root = &w.funding_and_relay[0];
    let a = wallet(77);
    tracker.transaction(&c, &mut g, &[transfer(1, root, &a, "1500")], None)?;
    // The funding in `transfer` is dated 1000.
    let week = 1000 + CANDIDATE_TTL_MS;
    assert!(g.retry(&a, week).is_none());
    assert_eq!(g.candidates[&a].attempts, 1);
    let dropped = g
        .retry(&a, week + 1)
        .expect("dropped a week after its funding");
    assert_eq!(dropped.path[0].to, a);
    assert!(!g.candidates.contains_key(&a) && !g.addresses(&w).contains(&a));
    assert!(g.retry(&a, week + 2).is_none());
    // New funding from a watched account is new evidence.
    let mut again = transfer(2, root, &a, "1500");
    again.time = week + 3;
    tracker.transaction(&c, &mut g, &[again], None)?;
    assert_eq!(g.candidates[&a].attempts, 0);
    assert!(g.retry(&a, week + 4).is_none());
    Ok(())
}
#[test]
fn a_dropped_candidate_leaves_no_balance_behind() -> Result<()> {
    let (cfg, w) = settings()?;
    let c = db::memory()?;
    let tracker = Tracker::new(&w, &cfg);
    let (root, known) = (&w.funding_and_relay[0], &w.accounts[0].address);
    let a = wallet(77);
    let mut g = Graph::load(&c, &w)?;
    tracker.transaction(&c, &mut g, &[transfer(1, root, &a, "1500")], None)?;
    let audited = Balances::from([(a.clone(), "1500".parse()?), (known.clone(), ZERO)]);
    g.snapshot(&c, &cfg, &audited, 1, 1000)?;
    g.save(&c)?;
    let mut g = Graph::load(&c, &w)?;
    assert_eq!(g.balances, audited);
    // A week without a Predict account. From here on nothing it receives is read.
    assert!(g.retry(&a, 1001 + CANDIDATE_TTL_MS).is_some());
    g.save(&c)?;
    let mut g = Graph::load(&c, &w)?;
    assert_eq!(g.balances, Balances::from([(known.clone(), ZERO)]));
    // It pays a watched account more than it once had.
    tracker.transaction(&c, &mut g, &[transfer(2, &a, known, "9000")], None)?;
    assert_eq!(
        g.balances,
        Balances::from([(known.clone(), "9000".parse()?)])
    );
    Ok(())
}
#[test]
fn a_payment_beyond_the_stored_balance_forgets_it_and_asks_for_an_audit() -> Result<()> {
    let (cfg, w) = settings()?;
    let c = db::memory()?;
    let tracker = Tracker::new(&w, &cfg);
    let (from, to) = (&w.accounts[0].address, &w.accounts[1].address);
    let mut g = Graph::load(&c, &w)?;
    let audited = Balances::from([(from.clone(), "100".parse()?), (to.clone(), ZERO)]);
    g.snapshot(&c, &cfg, &audited, 1, 1000)?;
    let sent = tracker.transaction(&c, &mut g, &[transfer(1, from, to, "150")], None)?;
    assert!(sent.is_empty());
    // The other side of the transfer still counts.
    assert_eq!(g.balances, Balances::from([(to.clone(), "150".parse()?)]));
    assert_eq!(g.last_snapshot, None);
    let audit: String = c.query_row(
        "SELECT data FROM audit WHERE kind='balance_unknown'",
        [],
        |r| r.get(0),
    )?;
    assert!(audit.contains(from) && audit.contains("\"150\""), "{audit}");
    Ok(())
}
#[test]
fn fake_assets_shared_paths_own_dust_wrong_order_and_hot_fanout_do_not_promote() -> Result<()> {
    let (mut cfg, w) = settings()?;
    let c = db::memory()?;
    cfg.own = vec![wallet(45)];
    cfg.blocked = vec![wallet(11)];
    cfg.fanout = 3;
    let tracker = Tracker::new(&w, &cfg);
    let mut g = Graph::new(&w.accounts);
    let root = &w.funding_and_relay[0];
    let mut fake = transfer(1, root, &wallet(2), "1001");
    fake.token = wallet(90);
    let events = [
        fake,
        transfer(2, root, &wallet(2), "0.01"),
        transfer(3, &w.shared_collection_only[0], &wallet(2), "1200"),
        transfer(4, EXCHANGES[0], &wallet(2), "1000"),
        transfer(5, root, &wallet(45), "600"),
        transfer(6, root, &wallet(11), "800"),
    ];
    for e in events {
        tracker.transaction(&c, &mut g, &[e], None)?;
    }
    assert!(g.candidates.is_empty());
    tracker.transaction(&c, &mut g, &[transfer(22, root, &wallet(2), "100")], None)?;
    for h in [
        transfer(20, &wallet(2), &wallet(7), "100"),
        transfer(23, &wallet(2), &wallet(7), "150"),
        transfer(24, &wallet(2), &wallet(7), "70"),
    ] {
        tracker.transaction(&c, &mut g, &[h], None)?;
    }
    assert!(!g.candidates.contains_key(&wallet(7)));
    let batch = (0..3)
        .map(|i| transfer(i, root, &wallet(100 + i as u32), "1000"))
        .collect::<Vec<_>>();
    tracker.classify_batch(&c, &mut g, &batch)?;
    for t in batch {
        tracker.transaction(&c, &mut g, &[t], None)?;
    }
    assert!(g.candidates.is_empty());
    assert!(g.public.contains(root));
    assert!(EXCHANGES.iter().chain(&EXCLUDED).all(|a| hex(a, 20)));
    Ok(())
}
#[test]
fn unknown_balance_is_not_zero_and_new_account_below_threshold_is_announced() -> Result<()> {
    let (cfg, w) = settings()?;
    let c = db::memory()?;
    let mut g = Graph::new(&w.accounts);
    let tracker = Tracker::new(&w, &cfg);
    for i in 0..2 {
        let a = wallet(200 + i);
        tracker.transaction(
            &c,
            &mut g,
            &[transfer(i as u64, &w.funding_and_relay[0], &a, "20")],
            None,
        )?;
        assert!(g.confirm(
            &c,
            &cfg,
            &a,
            "新号",
            if i == 0 { None } else { Some("20".parse()?) },
            100
        )?);
    }
    assert_eq!(db::notifications(&c)?["queued"], 2);
    assert!(!g.balances.contains_key(&wallet(200)));
    assert!(
        g.snapshot(&c, &cfg, &BTreeMap::from([(wallet(201), ZERO)]), 12, 3000)?
            .is_empty()
    );
    Ok(())
}
#[test]
fn precision_round_trip_and_256_bit_intermediate() -> Result<()> {
    let big = Amount(u128::MAX);
    assert_eq!(big.to_string().parse::<Amount>()?, big);
    assert_eq!(big.ratio(big, big)?, big);
    assert_eq!(big.ceil_ratio(big, big)?, big);
    for bad in ["-1", "1e-2", "NaN", "1.0000000000000000001"] {
        assert!(bad.parse::<Amount>().is_err());
    }
    Ok(())
}

#[test]
fn public_sender_limit_uses_unique_recipients_across_confirmed_ranges_and_restarts() -> Result<()> {
    let (mut cfg, w) = settings()?;
    cfg.fanout = 3;
    cfg.fanout_window_seconds = Some(60);
    let c = db::memory()?;
    let source = &w.funding_and_relay[0];
    let tracker = Tracker::new(&w, &cfg);
    // The first recipient expires. Repeated recipients must not increase the count.
    for (i, (stamp, recipient)) in [(1, 1), (67000, 2), (72000, 2), (78000, 3), (80000, 4)]
        .into_iter()
        .enumerate()
    {
        let mut g = Graph::load(&c, &w)?;
        let mut tx = transfer(i as u64, source, &wallet(recipient), "50");
        tx.block = 100 + i as u64;
        tx.time = stamp;
        tracker.classify_batch(&c, &mut g, std::slice::from_ref(&tx))?;
        tracker.transaction(&c, &mut g, &[tx], None)?;
        assert_eq!(g.public.contains(source), i == 4);
        g.save(&c)?;
    }
    let g = Graph::load(&c, &w)?;
    assert!(g.public.contains(source));
    assert!(g.candidates.is_empty());
    assert!(w.live_allowlist.is_empty());
    Ok(())
}
#[test]
fn live_allowlist_comes_from_the_file_or_the_setting_never_both() -> Result<()> {
    let file = "watchlist.json";
    // Paper never reads the setting, and live never assumes a list.
    assert!(
        Watchlist::checked_with(file, false, Some("all"))?
            .live_allowlist
            .is_empty()
    );
    for setting in [None, Some(""), Some("  ")] {
        assert!(Watchlist::checked_with(file, true, setting).is_err());
    }
    if !cfg!(feature = "exchange") {
        assert!(Watchlist::checked_with(file, true, Some("all")).is_err());
        return Ok(());
    }
    let all = Watchlist::checked_with(file, true, Some(" all "))?;
    assert_eq!(all.live_allowlist.len(), 12);
    assert_eq!(
        all.live_allowlist.iter().cloned().collect::<BTreeSet<_>>(),
        all.signals()
    );
    let (a, b) = (&all.live_allowlist[0], &all.live_allowlist[5]);
    let two = Watchlist::checked_with(
        file,
        true,
        Some(&format!(" 0x{} ,{b}", a[2..].to_uppercase())),
    )?;
    assert_eq!(two.live_allowlist, [a.clone(), b.clone()]);
    let outside = all
        .accounts
        .iter()
        .find(|x| !x.paper_signal)
        .map(|x| x.address.clone())
        .unwrap();
    for bad in [
        format!("{a},{a}"),
        format!("{a},"),
        outside,
        "All".to_owned(),
        "0x1234".to_owned(),
    ] {
        assert!(
            Watchlist::checked_with(file, true, Some(&bad)).is_err(),
            "{bad}"
        );
    }
    // A list in the file and a setting at the same time is refused.
    let dir = tempfile::tempdir()?;
    let listed = dir.path().join("watchlist.json");
    let text = std::fs::read_to_string(file)?;
    assert_eq!(text.matches(r#""live_allowlist": []"#).count(), 1);
    std::fs::write(
        &listed,
        text.replace(
            r#""live_allowlist": []"#,
            &format!(r#""live_allowlist": ["{a}"]"#),
        ),
    )?;
    assert_eq!(
        Watchlist::checked_with(&listed, true, None)?.live_allowlist,
        std::slice::from_ref(a)
    );
    assert!(Watchlist::checked_with(&listed, true, Some("all")).is_err());
    assert!(Watchlist::checked_with(&listed, false, None).is_err());
    Ok(())
}
