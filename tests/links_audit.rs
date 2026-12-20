use anyhow::Result;
use predict_cluster::{
    config::{Config, USDT, Watchlist, read_json},
    db,
    engine::{Engine, Observation},
    follow,
    monitor::{Balances, Graph, Tracker},
    protocol::{Book, Direction::U, Fill, Log, Side::Buy, Transfer, keccak},
    replay::Simulation,
    report, review, tier,
    units::{
        Amount, ZERO, bscscan_address_url, bscscan_transaction_url, checksum_address,
        extract_wallet_address, normalize_legacy_predict_links, predict_portfolio_url,
        validate_wallet_address,
    },
};
use std::{collections::BTreeSet, fs, path::Path};

const TARGET_LOWER: &str = "0x02d202e2ff628c84f3458575dc49a7ce1bb74137";
const TARGET_EIP55: &str = "0x02d202e2fF628C84f3458575dC49a7CE1bB74137";
const TARGET_URL: &str =
    "https://predict.fun/zh-cn/portfolio/0x02d202e2fF628C84f3458575dC49a7CE1bB74137";

#[test]
fn eip55_checksum_and_canonical_urls_match_fixed_vectors() -> Result<()> {
    // Independent fixed test vector specified in the audit.
    assert_eq!(checksum_address(TARGET_LOWER)?, TARGET_EIP55);
    assert_eq!(checksum_address(TARGET_EIP55)?, TARGET_EIP55);
    assert_eq!(
        checksum_address(&TARGET_LOWER.to_ascii_uppercase().replace("0X", "0x"))?,
        TARGET_EIP55
    );
    assert_eq!(predict_portfolio_url(TARGET_LOWER)?, TARGET_URL);
    assert_eq!(predict_portfolio_url(TARGET_EIP55)?, TARGET_URL);
    assert_eq!(
        bscscan_address_url(TARGET_LOWER)?,
        format!("https://bscscan.com/address/{TARGET_EIP55}")
    );
    assert_eq!(validate_wallet_address(TARGET_EIP55)?, TARGET_LOWER);

    // Official EIP-55 specification vectors + README mkie333666 address.
    for expected in [
        "0x5aAeb6053F3E94C9b9A09f33669435E7Ef1BeAed",
        "0xfB6916095ca1df60bB79Ce92cE3Ea74c37c5d359",
        "0xdbF03B407c01E7cD3CBea99509d93f8DDDC8C6FB",
        "0xD1220A0cf47c7B9Be7A2E6BA89F429762e7b9aDb",
        "0x52908400098527886E0F7030069857D2E4169EE7",
        "0x8617E340B3D01FA5F11F306F4090FD50E238070D",
        "0xde709f2102306220921060314715629080e2fb77",
        "0x27b1fdb04752bbc536007a920d24acb045561c26",
        "0xEA19C59A0F350a2ee314f99995a0d45885ed8188",
    ] {
        let lower = expected.to_ascii_lowercase();
        assert_eq!(checksum_address(&lower)?, expected);
        assert_eq!(
            predict_portfolio_url(&lower)?,
            format!("https://predict.fun/zh-cn/portfolio/{expected}")
        );
    }

    // Valid & invalid transaction hashes.
    let tx = keccak("sample-tx");
    assert_eq!(
        bscscan_transaction_url(&tx.to_ascii_uppercase().replace("0X", "0x"))?,
        format!("https://bscscan.com/tx/{tx}")
    );
    assert!(bscscan_transaction_url(TARGET_LOWER).is_err());
    assert!(bscscan_transaction_url("0x1234").is_err());

    // Invalid wallet addresses must always fail.
    for bad in [
        "",
        "0x",
        "0x1234",
        &format!("{TARGET_LOWER}a"),
        &TARGET_LOWER[..41],
        "0x02d202e2ff628c84f3458575dc49a7ce1bb7413g",
        &tx,
        "not-an-address",
    ] {
        assert!(validate_wallet_address(bad).is_err(), "{bad}");
        assert!(checksum_address(bad).is_err(), "{bad}");
        assert!(predict_portfolio_url(bad).is_err(), "{bad}");
        assert!(bscscan_address_url(bad).is_err(), "{bad}");
    }
    Ok(())
}

#[test]
fn legacy_link_normalization_is_exact_safe_and_idempotent() -> Result<()> {
    let tx = keccak("legacy-norm-tx");
    let b_lower = "0xea19c59a0f350a2ee314f99995a0d45885ed8188";
    let b_url = "https://predict.fun/zh-cn/portfolio/0xEA19C59A0F350a2ee314f99995a0d45885ed8188";

    let raw = format!(
        "🔥 历史消息测试\n\
         旧无语言：https://predict.fun/profile/{TARGET_LOWER}\n\
         旧中文：https://predict.fun/zh-cn/profile/{TARGET_LOWER}\n\
         无语言新路径：https://predict.fun/portfolio/{b_lower}\n\
         已正确：{TARGET_URL}\n\
         误长串不改：https://predict.fun/profile/{tx}\n\
         BscScan 交易：https://bscscan.com/tx/{tx}\n\
         其他域名不改：https://evil.example/profile/{TARGET_LOWER}"
    );
    let once = normalize_legacy_predict_links(&raw);
    let expected = format!(
        "🔥 历史消息测试\n\
         旧无语言：{TARGET_URL}\n\
         旧中文：{TARGET_URL}\n\
         无语言新路径：{b_url}\n\
         已正确：{TARGET_URL}\n\
         误长串不改：https://predict.fun/profile/{tx}\n\
         BscScan 交易：https://bscscan.com/tx/{tx}\n\
         其他域名不改：https://evil.example/profile/{TARGET_LOWER}"
    );
    assert_eq!(once, expected);
    // Repeated normalization must be strictly idempotent.
    assert_eq!(normalize_legacy_predict_links(&once), expected);
    assert_eq!(normalize_legacy_predict_links(TARGET_URL), TARGET_URL);
    Ok(())
}

#[test]
fn paste_url_extraction_accepts_strict_wallet_urls_and_rejects_tx_or_untrusted() -> Result<()> {
    let tx = keccak("not-a-wallet");
    for ok in [
        TARGET_LOWER,
        TARGET_EIP55,
        &TARGET_LOWER.to_ascii_uppercase(),
        TARGET_URL,
        &format!("https://predict.fun/zh-cn/portfolio/{TARGET_LOWER}?tab=positions"),
        &format!("https://predict.fun/portfolio/{TARGET_EIP55}/"),
        &format!("https://predict.fun/profile/{TARGET_LOWER}"),
        &format!("https://predict.fun/zh-cn/profile/{TARGET_LOWER}"),
        &format!("https://bscscan.com/address/{TARGET_EIP55}#tokentxns"),
        &format!("({TARGET_URL})"),
    ] {
        assert_eq!(
            extract_wallet_address(ok).as_deref(),
            Some(TARGET_LOWER),
            "{ok}"
        );
    }
    for rejected in [
        "",
        tx.as_str(),
        &format!("https://bscscan.com/tx/{tx}"),
        &format!("https://bscscan.com/tx/{TARGET_LOWER}"),
        &format!("http://predict.fun/zh-cn/portfolio/{TARGET_EIP55}"),
        &format!("https://evil@predict.fun/portfolio/{TARGET_EIP55}"),
        &format!("https://predict.fun:8443/portfolio/{TARGET_EIP55}"),
        &format!("https://evil.com/zh-cn/portfolio/{TARGET_EIP55}"),
        &format!("https://predict.fun.evil.com/portfolio/{TARGET_EIP55}"),
        &format!("javascript:alert('{TARGET_EIP55}')"),
        &format!("https://predict.fun/zh-cn/portfolio/{tx}"),
        "https://predict.fun/zh-cn/portfolio/0x1234",
    ] {
        assert_eq!(extract_wallet_address(rejected), None, "{rejected}");
    }

    // Batch parsing in `follow::parse` supports mixed bare addresses + URLs + remarks,
    // and rejects tx URLs and untrusted URLs cleanly into `bad`.
    let pasted = format!(
        "{TARGET_URL} 大户一号\n\
         https://bscscan.com/address/0xEA19C59A0F350a2ee314f99995a0d45885ed8188 老板\n\
         https://bscscan.com/tx/{tx}\n\
         https://evil.com/portfolio/{TARGET_EIP55}"
    );
    let (items, bad) = follow::parse(&pasted, true);
    assert_eq!(items.len(), 2);
    assert_eq!(items[0].address, TARGET_LOWER);
    assert_eq!(items[0].name, "大户一号");
    assert_eq!(
        items[1].address,
        "0xea19c59a0f350a2ee314f99995a0d45885ed8188"
    );
    assert_eq!(items[1].name, "老板");
    assert_eq!(bad.len(), 2);
    Ok(())
}

#[test]
fn runtime_alerts_and_wallet_detail_use_canonical_portfolio_links_and_normalize_legacy_history()
-> Result<()> {
    let cfg = Config::load("config.json")?;
    let mut w = Watchlist::load("watchlist.json")?;
    w.accounts[0].address = TARGET_LOWER.to_owned();
    w.accounts[0].name = "TargetWhale".into();
    w.accounts[0].paper_signal = true;
    let m = read_json::<Simulation>("simulation.json")?.market(Path::new("fixtures"))?;
    let t = m.start + 30_000;
    let mut c = db::memory()?;
    let mut g = Graph::new(&w.accounts);
    follow::adopt(&c, &cfg, &w, &BTreeSet::from([TARGET_LOWER.to_owned()]), t)?;

    // 1. Balance crossing alert (`monitor.rs`) emits canonical EIP-55 portfolio URL.
    let tracker = Tracker::new(&w, &cfg);
    g.snapshot(
        &c,
        &cfg,
        &Balances::from([(TARGET_LOWER.to_owned(), "999".parse::<Amount>()?)]),
        10,
        t,
    )?;
    let dep = Transfer {
        token: USDT.into(),
        from: "0x0000000000000000000000000000000000000099".into(),
        to: TARGET_LOWER.to_owned(),
        amount: "10".parse()?,
        block: 11,
        index: 1,
        time: t + 1000,
        tx: keccak("balance-cross-tx"),
    };
    tracker.transaction(&c, &mut g, &[dep], None)?;
    g.save(&c)?;

    // 2. Trade copy alert & missed alert (`engine.rs`) emit canonical EIP-55 portfolio URL.
    let eng = Engine::new(&cfg, &w);
    let book = Book {
        time: t,
        bids: vec![("0.49".parse()?, "200".parse()?)],
        asks: vec![("0.51".parse()?, "200".parse()?)],
    };
    let fill = Fill {
        id: "56:link-buy:1".into(),
        tx: keccak("link-buy:1"),
        hash: keccak("link-buy-order"),
        wallet: TARGET_LOWER.to_owned(),
        block: 12,
        index: 1,
        time: t,
        market: m.id.clone(),
        side: Buy,
        dir: U,
        taker: true,
        qty: "1200".parse()?,
        cash: "600".parse()?,
        fee: ZERO,
        fee_in_cash: false,
    };
    db::write(&mut c, |tx| {
        eng.ingest(
            tx,
            Observation {
                fill: &fill,
                market: &m,
                book: Some(&book),
                observed: t,
                now: t,
                history: false,
            },
            &fill,
        )
    })?;

    // 3. Unmapped market first-fill alert (`engine.rs`) uses canonical portfolio URL.
    let other_addr = w.accounts[1].address.clone();
    let other_url = predict_portfolio_url(&other_addr)?;
    let unmapped_log = Log {
        address: predict_cluster::config::EXCHANGES[0].into(),
        topics: vec![
            predict_cluster::protocol::FILLED.clone(),
            keccak("ord"),
            predict_cluster::protocol::topic_address(&other_addr),
            predict_cluster::protocol::topic_address("0x0000000000000000000000000000000000000088"),
        ],
        data: format!(
            "0x{:064x}{:064x}{:064x}{:064x}{:064x}",
            0u64, 999_999u64, 100u64, 200u64, 0u64
        ),
        block_number: "0xd".into(),
        block_hash: Some(keccak("blk13")),
        block_timestamp: Some(format!("0x{:x}", (t + 2000) / 1000)),
        transaction_hash: keccak("unmapped-tx"),
        log_index: "0x1".into(),
        removed: false,
    };
    eng.unmapped_excluding(&c, &unmapped_log, t + 2000, &BTreeSet::new())?;

    // Every alert emitted by runtime code must contain ZERO `/profile/` paths.
    let bodies: Vec<String> = c
        .prepare("SELECT body FROM alerts")?
        .query_map([], |r| r.get(0))?
        .collect::<rusqlite::Result<_>>()?;
    assert!(!bodies.is_empty());
    assert!(bodies.iter().any(|b| b.contains(TARGET_URL)), "{bodies:?}");
    assert!(bodies.iter().any(|b| b.contains(&other_url)), "{bodies:?}");
    for b in &bodies {
        assert!(!b.contains("/profile/"), "legacy /profile/ emitted: {b}");
    }

    // 4. `/wallet` detail view accepts pasted Predict URL and outputs canonical links.
    let detail = review::wallet_page(&c, &cfg, &w, TARGET_URL, t + 5_000)?;
    assert!(
        detail.contains(TARGET_URL)
            && detail.contains(&format!("https://bscscan.com/address/{TARGET_EIP55}"))
            && detail.contains(TARGET_LOWER),
        "{detail}"
    );
    // `/wake` resolver also accepts pasted Predict URL.
    let resolved = tier::resolve_watched_address(&c, &w, TARGET_URL)?.unwrap();
    assert_eq!(resolved.0, TARGET_LOWER);

    // 5. Legacy historical alert already stored in SQLite is normalized by `report::alerts`
    //    WITHOUT mutating the stored `alerts.body` row!
    let legacy_body = format!(
        "【实盘 · 余额超线】2026-12-19 08:00:00 北京时间\n旧通知\nhttps://predict.fun/profile/{TARGET_LOWER}"
    );
    c.execute(
        "INSERT INTO alerts(id,kind,created_ms,body) VALUES('legacy-1','余额超线',?,?)",
        rusqlite::params![t + 10_000, legacy_body],
    )?;
    let api_alerts = report::alerts(&c, 20)?;
    let legacy_view = api_alerts
        .as_array()
        .unwrap()
        .iter()
        .find(|a| a["id"] == "legacy-1")
        .unwrap();
    let shown = legacy_view["text"].as_str().unwrap();
    assert!(shown.contains(TARGET_URL), "{shown}");
    assert!(!shown.contains("/profile/"), "{shown}");
    // Database row must remain strictly untouched.
    let stored_raw: String =
        c.query_row("SELECT body FROM alerts WHERE id='legacy-1'", [], |r| {
            r.get(0)
        })?;
    assert_eq!(stored_raw, legacy_body);
    Ok(())
}

/// Static regression guard: runtime source code & README must never re-introduce hardcoded
/// legacy `/profile/` Predict links (only `src/units.rs` normalizer and test modules may refer
/// to `/profile/` for backward compatibility verification).
#[test]
fn no_runtime_legacy_profile_links_remain() -> Result<()> {
    fn walk(dir: &Path, out: &mut Vec<std::path::PathBuf>) -> Result<()> {
        for entry in fs::read_dir(dir)? {
            let p = entry?.path();
            if p.is_dir() {
                walk(&p, out)?;
            } else if matches!(
                p.extension().and_then(|e| e.to_str()),
                Some("rs" | "js" | "html" | "md")
            ) {
                out.push(p);
            }
        }
        Ok(())
    }
    let mut files = vec![Path::new("README.md").to_path_buf()];
    walk(Path::new("src"), &mut files)?;
    for file in files {
        let s = file.to_string_lossy();
        if s.ends_with("src/units.rs") || s.ends_with("tests.rs") || s.contains("/tests/") {
            continue;
        }
        let content = fs::read_to_string(&file)?;
        // Strip inline `#[cfg(test)]` tail for Rust files that contain embedded unit tests.
        let runtime = content.split("#[cfg(test)]").next().unwrap_or(&content);
        assert!(
            !runtime.contains("predict.fun/profile/")
                && !runtime.contains("predict.fun/zh-cn/profile/"),
            "Found forbidden legacy Predict /profile/ URL in runtime file {s}"
        );
        if s.ends_with("src/web/app.js") {
            assert!(
                !runtime.contains("innerHTML"),
                "Forbidden innerHTML usage in {s}"
            );
        }
    }
    Ok(())
}

/// Executes the exact EIP-55 Keccak-256 and URL helper functions extracted from `src/web/app.js`
/// under Node.js (when present) to guarantee frontend/backend checksum parity.
#[test]
fn js_frontend_eip55_and_url_helpers_match_rust_exactly() -> Result<()> {
    let script = r#"
const fs = require("fs");
const src = fs.readFileSync("src/web/app.js", "utf8");
const m = src.match(/const ADDRESS =[\s\S]*?function safeAlertLink[\s\S]*?\n  \}/);
if (!m) { console.error("helpers block not found"); process.exit(2); }
const fn = new Function(m[0] + "\nreturn { ADDRESS, keccak256Ascii, checksumAddress, predictPortfolioUrl, bscscanAddressUrl, bscscanTxUrl, extractWalletAddress, safeAlertLink };")();
if (fn.keccak256Ascii("") !== "c5d2460186f7233c927e7db2dcc703c0e500b653ca82273b7bfad8045d85a470") {
  console.error("empty keccak mismatch"); process.exit(3);
}
const vectors = [
  "0x02d202e2fF628C84f3458575dC49a7CE1bB74137",
  "0x5aAeb6053F3E94C9b9A09f33669435E7Ef1BeAed",
  "0xfB6916095ca1df60bB79Ce92cE3Ea74c37c5d359",
  "0xdbF03B407c01E7cD3CBea99509d93f8DDDC8C6FB",
  "0xD1220A0cf47c7B9Be7A2E6BA89F429762e7b9aDb",
  "0x52908400098527886E0F7030069857D2E4169EE7",
  "0x8617E340B3D01FA5F11F306F4090FD50E238070D",
  "0xde709f2102306220921060314715629080e2fb77",
  "0x27b1fdb04752bbc536007a920d24acb045561c26",
  "0xEA19C59A0F350a2ee314f99995a0d45885ed8188",
];
for (const v of vectors) {
  for (const inp of [v.toLowerCase(), v, "0x" + v.slice(2).toUpperCase()]) {
    if (!fn.ADDRESS.test(inp)) { console.error("ADDRESS regex failed", inp); process.exit(4); }
    if (fn.checksumAddress(inp) !== v) { console.error("checksum mismatch", inp, fn.checksumAddress(inp), v); process.exit(5); }
    const expected = "https://predict.fun/zh-cn/portfolio/" + v;
    if (fn.predictPortfolioUrl(inp) !== expected) { console.error("predict url mismatch", inp); process.exit(6); }
    if (fn.bscscanAddressUrl(inp) !== "https://bscscan.com/address/" + v) { console.error("bscscan url mismatch", inp); process.exit(7); }
    if (fn.extractWalletAddress(expected) !== v.toLowerCase()) { console.error("extract failed", expected); process.exit(8); }
  }
}
const targetLower = "0x02d202e2ff628c84f3458575dc49a7ce1bb74137";
const targetUrl = "https://predict.fun/zh-cn/portfolio/0x02d202e2fF628C84f3458575dC49a7CE1bB74137";
for (const legacy of [
  "https://predict.fun/profile/" + targetLower,
  "https://predict.fun/zh-cn/profile/" + targetLower,
  "https://predict.fun/portfolio/" + targetLower,
  targetUrl,
]) {
  const res = fn.safeAlertLink(legacy);
  if (!res || res.href !== targetUrl) { console.error("safeAlertLink failed", legacy, res); process.exit(9); }
}
const tx = "0x" + "ab".repeat(32);
if (fn.extractWalletAddress("https://bscscan.com/tx/" + tx) !== null) { console.error("tx extracted as wallet"); process.exit(10); }
if (fn.extractWalletAddress("https://evil@predict.fun/portfolio/" + targetLower) !== null) { console.error("userinfo accepted"); process.exit(15); }
if (fn.extractWalletAddress("https://predict.fun:8443/portfolio/" + targetLower) !== null) { console.error("port accepted"); process.exit(16); }
if (fn.safeAlertLink("https://evil@predict.fun/portfolio/" + targetLower) !== null) { console.error("safeAlertLink userinfo accepted"); process.exit(17); }
if (fn.safeAlertLink("https://predict.fun:8443/portfolio/" + targetLower) !== null) { console.error("safeAlertLink port accepted"); process.exit(18); }
if (fn.safeAlertLink("https://evil.example/profile/" + targetLower) !== null) { console.error("evil domain allowed"); process.exit(11); }
if (fn.safeAlertLink("javascript:alert(1)") !== null) { console.error("javascript allowed"); process.exit(12); }

const pm = src.match(/function parseImport\(text, most\)[\s\S]*?return \{ items, bad \};\n  \}/);
if (!pm) { console.error("parseImport not found"); process.exit(13); }
const parseImport = new Function(m[0] + "\n" + pm[0] + "\nreturn parseImport;")();
const resOk = parseImport(
  targetUrl + " 导入备注\n" +
  "https://bscscan.com/address/0xEA19C59A0F350a2ee314f99995a0d45885ed8188 老板\n" +
  "https://predict.fun/profile/" + targetLower + "\n" +
  "https://bscscan.com/tx/" + tx + "\n" +
  "https://evil.example/portfolio/" + targetLower,
  { name: 24 }
);
if (resOk.items.length !== 2 || resOk.items[0].address !== targetLower || resOk.items[0].name !== "导入备注" ||
    resOk.items[1].address !== "0xea19c59a0f350a2ee314f99995a0d45885ed8188" || resOk.items[1].name !== "老板" ||
    resOk.bad.length !== 2) {
  console.error("parseImport mismatch", resOk); process.exit(14);
}
"#;
    let out = std::process::Command::new("node")
        .arg("-e")
        .arg(script)
        .output();
    if let Ok(output) = out {
        assert!(
            output.status.success(),
            "JS parity check failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
    Ok(())
}
