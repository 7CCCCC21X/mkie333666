//! Synthetic archive for the as-of and missing data tests only.
use super::*;
use crate::net::chain::Head;
use crate::{
    config::read_json,
    engine::Observation,
    protocol::{FILLED, keccak, topic_address},
    replay::Simulation,
    units::Amount,
};
use ethnum::U256;

fn a(s: &str) -> Amount {
    s.parse().unwrap()
}
fn book(c: &Connection, t: i64, seen: i64, ask: &str) -> Result<Book> {
    let b = Book {
        time: t,
        bids: vec![(a("0.1"), a("100"))],
        asks: vec![(a(ask), a("100"))],
    };
    c.execute(
        "INSERT INTO books VALUES('77',?,?,?)",
        params![t, seen, serde_json::to_string(&b)?],
    )?;
    Ok(b)
}
/// The comparison starts from the chase in force, also when that is not the one in the file,
/// and each try runs under the one it names.
#[test]
fn every_try_runs_under_the_chase_it_names() -> Result<()> {
    let cfg = Config::load("config.json")?;
    let w = Watchlist::load("watchlist.json")?;
    let set = a("0.2");
    assert_ne!(cfg.chase, set);
    let risk = crate::risk::Risk {
        chase: Some(set),
        ..crate::risk::Risk::of(&cfg)
    };
    let mut tried = 0;
    for (group, specs) in default_sweep_specs(&cfg, &risk, &BTreeMap::new(), false) {
        let named = group == "chase_cents";
        for (n, spec) in specs.iter().enumerate() {
            let want = if named {
                Amount(SWEEP_CHASE_CENTS[n].1)
            } else {
                set
            };
            let (cfg, _, db) = init_spec_context(&cfg, &w, spec, false)?;
            let used = crate::risk::Risk::load(&db, &cfg)?.fixed_chase(&cfg);
            assert_eq!(used, want, "{group} {}", spec.label);
            tried += usize::from(named);
        }
    }
    assert_eq!(tried, SWEEP_CHASE_CENTS.len());
    Ok(())
}

#[test]
fn no_archive_or_incomplete_evidence_returns_no_profit_estimate() -> Result<()> {
    let cfg = Config::load("config.json")?;
    let w = Watchlist::load("watchlist.json")?;
    let root = tempfile::tempdir()?;
    let file = root.path().join("paper.sqlite");
    let report = compare(&file, &cfg, &w, None)?;
    assert_eq!(report["status"], "insufficient");
    assert!(!file.exists());
    let c = db::open(&file)?;
    assert_eq!(
        compare(&file, &cfg, &w, Some("77"))?["scenarios"],
        json!([])
    );
    assert!(compare(&file, &cfg, &w, Some("ABC")).is_err());
    db::put(&c, "live", &true)?;
    assert!(compare(&file, &cfg, &w, None).is_err());
    Ok(())
}

#[test]
fn delayed_research_uses_no_future_prices_terms_or_outcomes_and_preserves_original_ledger()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let file = root.path().join("paper.sqlite");
    let mut c = db::open(&file)?;
    let cfg = Config::load("config.json")?;
    let w = Watchlist::load("watchlist.json")?;
    let e = Engine::new(&cfg, &w);
    let mut m = read_json::<Simulation>("simulation.json")?.market(Path::new("fixtures"))?;
    m.id = "77".to_string();
    m.start = (now() / 1000 - 600) * 1000;
    m.end = m.start + m.seconds * 1000;
    m.valid_until = m.end;
    let t = m.start + 10000;
    let token = m
        .tokens
        .iter()
        .find(|(_, d)| **d == Direction::U)
        .unwrap()
        .0
        .parse::<U256>()?;
    db::put(&c, "market_meta:77", &m)?;
    db::put(&c, "first_snapshot", &(m.start - 5000))?;
    db::put(
        &c,
        "head",
        &Head {
            height: 1000,
            hash: keccak("head"),
            time: m.end + 1000,
        },
    )?;
    save_terms(&c, &m, t - 50)?;
    let b = book(&c, t, t, "0.5")?;
    // Published earlier but only received after the 500 ms decision.
    book(&c, t + 250, t + 750, "0.45")?;
    // A future-dated snapshot received early is also ineligible.
    book(&c, t + 1500, t + 100, "0.3")?;
    book(&c, t + 2500, t + 2500, "0.4")?;
    assert_eq!(book_at(&c, "77", t + 500)?.unwrap().asks[0].0, a("0.5"));
    assert_eq!(book_at(&c, "77", t + 1000)?.unwrap().asks[0].0, a("0.45"));
    for index in 0..2 {
        let raw = Log {
            address: m.exchange.clone(),
            transaction_hash: keccak(format!("tx{index}")),
            block_number: "0xb".into(),
            log_index: format!("0x{index:x}"),
            block_timestamp: Some(format!("0x{:x}", t / 1000)),
            block_hash: Some(keccak("block")),
            removed: false,
            topics: vec![
                FILLED.clone(),
                keccak(format!("o{index}")),
                topic_address(&w.accounts[index].address),
                topic_address(&m.exchange),
            ],
            data: format!(
                "0x{:064x}{token:064x}{:064x}{:064x}{:064x}",
                0,
                a("500").0,
                a("1000").0,
                0
            ),
        };
        let f = raw.decode(&m)?;
        let instant = t + index as i64;
        db::write(&mut c, |c| {
            e.ingest(
                c,
                Observation {
                    fill: &f,
                    market: &m,
                    book: Some(&b),
                    observed: instant,
                    now: instant,
                    history: false,
                },
                &raw,
            )
        })?;
    }
    assert_eq!(compare(&file, &cfg, &w, None)?["status"], "insufficient");
    db::put(&c, "winner:77", &Direction::U)?;
    assert_eq!(compare(&file, &cfg, &w, None)?["status"], "insufficient");
    c.execute("UPDATE totals SET rest_qty=chain_qty,checked=1", [])?;
    let before = c.total_changes();
    let report = compare(&file, &cfg, &w, None)?;
    assert_eq!(report["status"], "simulated");
    let cases = report["scenarios"].as_array().unwrap();
    assert_eq!(cases.len(), 10);
    for (n, v) in cases.iter().take(2).enumerate() {
        assert_eq!(v["confirmations"], n + 1);
        assert_eq!(v["orders"][0]["average"], "0.5");
        assert_eq!(v["orders"][0]["decision_ms"], t + 500 + n as i64);
        assert_eq!(v["estimated_fees_usdt"], "0.025");
        assert_eq!(v["net_usdt_after_settlement"], "4.95");
    }
    assert_eq!(cases[2]["orders"][0]["average"], "0.45");
    assert_eq!(cases[8]["status"], "no_order");
    assert!(cases[8]["net_usdt_after_settlement"].is_null());
    assert_eq!(c.total_changes(), before);
    assert_eq!(
        c.query_row("SELECT count(*) FROM intents", [], |r| r.get::<_, i64>(0))?,
        1
    );
    // A known interruption at 800 ms must not invalidate an earlier decision.
    m.valid_until = 0;
    save_terms(&c, &m, t + 800)?;
    let report = compare(&file, &cfg, &w, Some("77"))?;
    assert_eq!(report["scenarios"][0]["status"], "simulated");
    assert_eq!(report["scenarios"][2]["status"], "insufficient");
    assert!(report["scenarios"][2]["net_usdt_after_settlement"].is_null());
    c.execute("UPDATE decisions SET history=1", [])?;
    assert_eq!(compare(&file, &cfg, &w, None)?["status"], "insufficient");
    Ok(())
}

#[test]
fn save_terms_deduplicates_contiguous_frames_without_losing_interruptions() -> Result<()> {
    let c = db::memory()?;
    let mut m = read_json::<Simulation>("simulation.json")?.market(Path::new("fixtures"))?;
    m.id = "88".into();
    m.valid_until = 20_000;
    save_terms(&c, &m, 10_000)?;
    // Identical contiguous refresh extends valid_until in place instead of appending a new row.
    m.valid_until = 30_000;
    save_terms(&c, &m, 15_000)?;
    let count: i64 = c.query_row(
        "SELECT count(*) FROM market_frames WHERE market='88'",
        [],
        |r| r.get(0),
    )?;
    assert_eq!(count, 1);
    assert_eq!(terms_at(&c, &m, 25_000)?.unwrap().valid_until, 30_000);
    // An interruption frame (`valid_until == 0`) always inserts a new row.
    m.valid_until = 0;
    save_terms(&c, &m, 26_000)?;
    // Recovery after interruption also inserts a new row.
    m.valid_until = 50_000;
    save_terms(&c, &m, 28_000)?;
    let count: i64 = c.query_row(
        "SELECT count(*) FROM market_frames WHERE market='88'",
        [],
        |r| r.get(0),
    )?;
    assert_eq!(count, 3);
    assert_eq!(terms_at(&c, &m, 25_000)?.unwrap().valid_until, 30_000);
    assert_eq!(terms_at(&c, &m, 27_000)?.unwrap().valid_until, 0);
    assert_eq!(terms_at(&c, &m, 29_000)?.unwrap().valid_until, 50_000);
    Ok(())
}

/// A sale that has to wait goes out at the first recorded book that takes it. Without a
/// book on record for its moment the study says nothing about it.
#[test]
fn a_sale_that_waits_is_played_on_the_books_recorded_after_it() -> Result<()> {
    let root = tempfile::tempdir()?;
    let cfg = Config::load("config.json")?;
    let w = Watchlist::load("watchlist.json")?;
    let mut m = read_json::<Simulation>("simulation.json")?.market(Path::new("fixtures"))?;
    m.id = "77".to_string();
    m.start = (now() / 1000 - 600) * 1000;
    m.end = m.start + m.seconds * 1000;
    m.valid_until = m.end;
    let token = m
        .tokens
        .iter()
        .find(|(_, d)| **d == Direction::U)
        .unwrap()
        .0
        .parse::<U256>()?;
    let bought = m.start + 10_000;
    let sold = m.start + 30_000;
    // Bids over the sale's floor of 0.47 come 3.5 seconds after it.
    let bids_at = sold + 3_500;
    for recorded in [true, false] {
        let file = root.path().join(format!("{recorded}.sqlite"));
        let mut c = db::open(&file)?;
        let e = Engine::new(&cfg, &w);
        db::put(&c, "market_meta:77", &m)?;
        db::put(&c, "first_snapshot", &(m.start - 5000))?;
        let head = Head {
            height: 1000,
            hash: keccak("head"),
            time: m.end + 1000,
        };
        db::put(&c, "head", &head)?;
        save_terms(&c, &m, m.start)?;
        for t in (bought..sold + 8_000).step_by(500) {
            if !recorded && t > sold && t < bids_at {
                continue;
            }
            let b = Book {
                time: t,
                bids: vec![(a(if t < bids_at { "0.1" } else { "0.49" }), a("100"))],
                asks: vec![(a("0.5"), a("100"))],
            };
            c.execute(
                "INSERT INTO books VALUES('77',?,?,?)",
                params![t, t, serde_json::to_string(&b)?],
            )?;
        }
        for (index, t) in [bought, sold].into_iter().enumerate() {
            let token = format!("{token:064x}");
            let usdt = format!("{:064x}", 0);
            let (cash, shares) = (a("500").0, a("1000").0);
            let (gives, gets) = if index == 0 {
                ((usdt, cash), (token, shares))
            } else {
                ((token, shares), (usdt, cash))
            };
            let raw = Log {
                address: m.exchange.clone(),
                transaction_hash: keccak(format!("tx{index}")),
                block_number: format!("0x{:x}", 11 + index),
                log_index: "0x0".into(),
                block_timestamp: Some(format!("0x{:x}", t / 1000)),
                block_hash: Some(keccak(format!("block{index}"))),
                removed: false,
                topics: vec![
                    FILLED.clone(),
                    keccak(format!("o{index}")),
                    topic_address(&w.accounts[0].address),
                    topic_address(&m.exchange),
                ],
                data: format!(
                    "0x{}{}{:064x}{:064x}{:064x}",
                    gives.0, gets.0, gives.1, gets.1, 0
                ),
            };
            let f = raw.decode(&m)?;
            let b = book_at(&c, "77", t)?;
            db::write(&mut c, |c| {
                let ob = Observation {
                    fill: &f,
                    market: &m,
                    book: b.as_ref(),
                    observed: t,
                    now: t,
                    history: false,
                };
                e.ingest(c, ob, &raw)
            })?;
        }
        db::put(&c, "winner:77", &Direction::U)?;
        c.execute("UPDATE totals SET rest_qty=chain_qty,checked=1", [])?;
        let report = compare(&file, &cfg, &w, None)?;
        let one_wallet: Vec<_> = report["scenarios"]
            .as_array()
            .context("no scenarios")?
            .iter()
            .filter(|x| x["confirmations"] == 1)
            .collect();
        assert_eq!(one_wallet.len(), DELAYS.len());
        for x in one_wallet {
            let delay = x["extra_delay_ms"].as_i64().unwrap();
            let status = if delay > cfg.expiry {
                "no_order" // The buy itself was too late.
            } else if !recorded && delay > cfg.book_age {
                "insufficient"
            } else {
                "simulated"
            };
            assert_eq!(x["status"], status, "{x}");
            if status != "simulated" {
                continue;
            }
            let orders = x["orders"].as_array().unwrap();
            assert_eq!(orders.len(), 2, "{x}");
            assert_eq!(orders[0]["side"], "BUY");
            assert_eq!(orders[1]["side"], "SELL");
            assert_eq!(orders[1]["average"], "0.49");
            assert_eq!(orders[1]["decision_ms"], bids_at);
        }
    }
    Ok(())
}
