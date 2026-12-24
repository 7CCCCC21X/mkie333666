//! Gas that funding wallets hand out, and the funding wallets a person names. Every address
//! here is made up.
use anyhow::Result;
use predict_cluster::{
    config::{Config, EXCHANGES, USDT, Watchlist},
    db,
    follow::{self, By, GAS_TRIAL, Item},
    monitor::{
        self, BNB, CANDIDATE_TTL_MS, FUNDERS_CHANGED, FUNDING_MOVE, GAS_GIVEN, GAS_PAID, Graph,
        MOST_FUNDERS, Tracker,
    },
    protocol::{Transfer, keccak},
    risk::{self, Refused},
};
use rusqlite::Connection;

const T: i64 = 1_800_000_000_000;

fn wallet(i: u32) -> String {
    format!("0x{i:040x}")
}
/// A transfer in `block`, half a second a block.
fn moved(token: &str, i: u64, from: &str, to: &str, amount: &str, block: u64) -> Transfer {
    Transfer {
        token: token.into(),
        from: from.into(),
        to: to.into(),
        amount: amount.parse().unwrap(),
        block,
        index: i,
        time: T + block as i64 * 500,
        tx: keccak(i.to_string()),
    }
}
fn gas(i: u64, from: &str, to: &str, block: u64) -> Transfer {
    moved(BNB, i, from, to, "0.0025", block)
}
fn usdt(i: u64, from: &str, to: &str, amount: &str, block: u64) -> Transfer {
    moved(USDT, i, from, to, amount, block)
}
fn settings() -> Result<(Config, Watchlist)> {
    Ok((
        Config::load("config.json")?,
        Watchlist::load("watchlist.json")?,
    ))
}
fn alerts(c: &Connection, kind: &str) -> Result<Vec<String>> {
    let mut q = c.prepare("SELECT body FROM alerts WHERE kind=? ORDER BY rowid")?;
    let rows = q.query_map([kind], |r| r.get(0))?;
    Ok(rows.collect::<rusqlite::Result<_>>()?)
}
fn item(a: &str, name: &str) -> Item {
    Item {
        address: a.into(),
        follow: false,
        name: name.into(),
    }
}
/// Adds or removes funding wallets as a confirmed change from Telegram does.
fn funders(c: &Connection, items: &[Item], remove: bool) -> Result<String> {
    let (cfg, w) = settings()?;
    let p = monitor::funders_preview(c, &cfg, &w, items, remove)?;
    monitor::funders_change(c, &cfg, &w, items, remove, By::Telegram(7), T, &p.revision)
}
fn refusal(e: anyhow::Error) -> String {
    e.downcast_ref::<Refused>()
        .map(|r| r.0.clone())
        .unwrap_or_else(|| format!("not a refusal: {e:#}"))
}

#[test]
fn gas_from_a_funding_wallet_links_what_its_receiver_pays_and_caps_the_new_account() -> Result<()> {
    let (cfg, w) = settings()?;
    let c = db::memory()?;
    follow::adopt(&c, &cfg, &w, &follow::configured(&cfg, &w, false), T)?;
    follow::set_auto(&c, true, T)?;
    let mut g = Graph::load(&c, &w)?;
    let tracker = Tracker::new(&w, &cfg);
    let source = &w.funding_and_relay[0];
    let (fresh, paid, onward) = (wallet(900), wallet(901), wallet(902));
    // Gas alone makes its receiver an address under review, and says so.
    assert!(tracker.gas(&c, &mut g, &gas(1, source, &fresh, 100), Some(0))?);
    let under_review = &g.candidates[&fresh];
    assert_eq!(under_review.reason, GAS_GIVEN);
    assert_eq!(under_review.path.len(), 1);
    let told = alerts(&c, FUNDING_MOVE)?;
    assert_eq!(told.len(), 1);
    assert!(
        told[0].contains("转出 0.0025 BNB")
            && told[0].contains(&format!("{source} → {fresh}"))
            && told[0].contains("是新地址"),
        "{}",
        told[0]
    );
    // Whatever it pays later, in any amount that is no dust, links the one it pays.
    let payment = usdt(2, &fresh, &paid, "41250.5", 140);
    tracker.transaction(&c, &mut g, &[payment], None)?;
    assert_eq!(g.candidates[&paid].reason, GAS_PAID);
    assert_eq!(g.candidates[&paid].path.len(), 2);
    // From there on a transfer has to pass the same sum on, like any other relay.
    tracker.transaction(&c, &mut g, &[usdt(3, &paid, &onward, "700", 150)], None)?;
    assert!(!g.candidates.contains_key(&onward));
    tracker.transaction(&c, &mut g, &[usdt(4, &paid, &onward, "41249", 151)], None)?;
    assert_eq!(g.candidates[&onward].path.len(), 3);
    // Confirmed as a Predict account, it is followed with a cap of its own on one order.
    assert!(g.confirm(
        &c,
        &cfg,
        &paid,
        "newcomer",
        Some("41250.5".parse()?),
        T + 90_000
    )?);
    assert_eq!(follow::has(&c, &paid)?, Some(true));
    assert_eq!(risk::wallet_rules(&c)?[&paid].max_order, Some(GAS_TRIAL));
    let found = alerts(&c, "新关联账号")?;
    assert_eq!(found.len(), 1);
    assert!(
        found[0].contains("0.0025 BNB（Gas）")
            && found[0].contains("41250.5 U")
            && found[0].contains("先按单笔上限 5 U 试跟"),
        "{}",
        found[0]
    );
    // An account that only funds link, as before, has no cap of its own.
    let direct = wallet(903);
    tracker.transaction(&c, &mut g, &[usdt(5, source, &direct, "800", 160)], None)?;
    assert!(g.confirm(&c, &cfg, &direct, "funded", None, T + 95_000)?);
    assert_eq!(follow::has(&c, &direct)?, Some(true));
    assert!(!risk::wallet_rules(&c)?.contains_key(&direct));
    Ok(())
}

#[test]
fn an_account_found_through_gas_keeps_a_rule_it_has_and_is_not_followed_without_a_cap() -> Result<()>
{
    let (cfg, w) = settings()?;
    let c = db::memory()?;
    follow::adopt(&c, &cfg, &w, &follow::configured(&cfg, &w, false), T)?;
    follow::set_auto(&c, true, T)?;
    assert_eq!(GAS_TRIAL, "5".parse()?);
    // A rule the person has set stays as it is.
    let ruled = wallet(910);
    let own = risk::WalletRule {
        max_order: Some("40".parse()?),
        ..Default::default()
    };
    risk::set_wallet_rule(&c, &ruled, Some(own.clone()), T)?;
    let line = follow::discovered(&c, &cfg, &ruled, true, T)?.unwrap_or_default();
    assert!(line.contains("按它已有的单钱包风控跟"), "{line}");
    assert_eq!(risk::wallet_rules(&c)?[&ruled], own);
    assert_eq!(follow::has(&c, &ruled)?, Some(true));
    // Where the cap cannot be saved, the account is not followed at all.
    let odd = "0xnot-an-address";
    let line = follow::discovered(&c, &cfg, odd, true, T)?.unwrap_or_default();
    assert!(line.contains("没有自动加入跟单"), "{line}");
    assert_eq!(follow::has(&c, odd)?, Some(false));
    // With automatic following off, nothing is followed and no rule is made.
    follow::set_auto(&c, false, T)?;
    let quiet = wallet(911);
    assert_eq!(follow::discovered(&c, &cfg, &quiet, true, T)?, None);
    assert!(!risk::wallet_rules(&c)?.contains_key(&quiet));
    Ok(())
}

#[test]
fn only_what_a_gas_receiver_pays_afterwards_and_in_time_is_linked() -> Result<()> {
    let (cfg, w) = settings()?;
    let c = db::memory()?;
    let mut g = Graph::new(&w.accounts);
    let tracker = Tracker::new(&w, &cfg);
    let source = &w.funding_and_relay[0];
    let fresh = wallet(920);
    assert!(tracker.gas(&c, &mut g, &gas(1, source, &fresh, 100), None)?);
    let mut late = usdt(5, &fresh, &wallet(925), "300", 400);
    late.time = T + 100 * 500 + CANDIDATE_TTL_MS + 1;
    for (what, payment) in [
        // A log and a transaction of one block cannot be put in order.
        ("same block", usdt(2, &fresh, &wallet(921), "300", 100)),
        ("earlier", usdt(3, &fresh, &wallet(922), "300", 99)),
        // Anyone can make a wallet "send" nothing: a transfer of zero needs no signature.
        ("nothing", usdt(4, &fresh, &wallet(923), "0", 120)),
        ("dust", usdt(6, &fresh, &wallet(924), "4.99", 120)),
        ("a week later", late),
        // What it receives says nothing.
        ("incoming", usdt(7, &wallet(926), &fresh, "300", 120)),
    ] {
        let to = payment.to.clone();
        tracker.transaction(&c, &mut g, &[payment], None)?;
        assert!(
            to == fresh || !g.candidates.contains_key(&to),
            "{what} was linked"
        );
    }
    assert_eq!(g.candidates.len(), 1);
    assert_eq!(g.candidates[&fresh].reason, GAS_GIVEN);
    // The first block after the gas counts.
    tracker.transaction(&c, &mut g, &[usdt(8, &fresh, &wallet(927), "5", 101)], None)?;
    assert_eq!(g.candidates[&wallet(927)].reason, GAS_PAID);
    Ok(())
}

#[test]
fn gas_starts_nothing_for_an_address_that_is_known_or_shut_out() -> Result<()> {
    let (cfg, w) = settings()?;
    let c = db::memory()?;
    let mut g = Graph::new(&w.accounts);
    let tracker = Tracker::new(&w, &cfg);
    let source = &w.funding_and_relay[0];
    let (public, contract, deleted, funded) = (wallet(930), wallet(931), wallet(932), wallet(933));
    g.public.insert(public.clone());
    g.contracts.insert(contract.clone());
    g.deleted_names.insert(deleted.clone(), "gone".into());
    tracker.transaction(&c, &mut g, &[usdt(1, source, &funded, "900", 90)], None)?;
    let direct = g.candidates[&funded].clone();
    let found = wallet(938);
    tracker.transaction(&c, &mut g, &[usdt(20, source, &found, "900", 91)], None)?;
    assert!(g.confirm(&c, &cfg, &found, "found", None, T)?);
    for (what, to) in [
        ("an account", w.accounts[0].address.clone()),
        ("an account the bot found", found),
        ("a funding address", w.funding_and_relay[1].clone()),
        ("an excluded address", w.peripheral_only[0].clone()),
        ("a public wallet", public.clone()),
        ("a contract", contract),
        ("a deleted account", deleted),
        ("itself", source.clone()),
        // What an address was sent in funds says more than who paid its gas.
        ("funded already", funded.clone()),
    ] {
        assert!(
            !tracker.gas(&c, &mut g, &gas(2, source, &to, 100), Some(0))?,
            "{what}"
        );
    }
    assert_eq!(g.candidates.len(), 1);
    assert_eq!(g.candidates[&funded].path, direct.path);
    assert_eq!(g.candidates[&funded].reason, "直接资金关联");
    // Nor does gas count that comes from a wallet nobody named, from an account, from a
    // wallet that pays out to the public, or that is no BNB.
    let stranger = wallet(934);
    let account = &w.accounts[0].address;
    assert!(!tracker.gas(&c, &mut g, &gas(3, &stranger, &wallet(935), 100), Some(0))?);
    assert!(!tracker.gas(&c, &mut g, &gas(4, account, &wallet(935), 100), Some(0))?);
    assert!(!tracker.gas(&c, &mut g, &gas(5, &public, &wallet(935), 100), Some(0))?);
    assert!(!tracker.gas(
        &c,
        &mut g,
        &usdt(6, source, &wallet(935), "1", 100),
        Some(0)
    )?);
    // Nor a transfer of no BNB at all.
    let nothing = moved(BNB, 9, source, &wallet(935), "0", 100);
    assert!(!tracker.gas(&c, &mut g, &nothing, Some(0))?);
    assert!(alerts(&c, FUNDING_MOVE)?.is_empty());
    // Gas for an address that is under review for gas already tells the new transfer.
    assert!(tracker.gas(&c, &mut g, &gas(7, source, &wallet(936), 100), Some(0))?);
    assert!(tracker.gas(&c, &mut g, &gas(8, source, &wallet(936), 300), Some(3))?);
    assert_eq!(g.candidates[&wallet(936)].path[0].block, 300);
    let told = alerts(&c, FUNDING_MOVE)?;
    assert_eq!(told.len(), 2);
    assert!(told[1].contains("不是新地址"), "{}", told[1]);
    // A transfer the scan has passed, read late, changes nothing for a receiver that is
    // under review already: the scan saw it arrive there.
    let passed = usdt(10, &wallet(936), &funded, "300", 310);
    tracker.late(&c, &mut g, &passed)?;
    assert_eq!(g.candidates[&funded].path, direct.path);
    assert_eq!(g.candidates.len(), 2);
    // With the queue of addresses under review full, gas takes up no new one. An address
    // that is in it for gas still gets its newer transfer.
    let mut full = cfg.clone();
    full.relay_max_candidates = g.candidates.len();
    let tight = Tracker::new(&w, &full);
    assert!(!tight.gas(&c, &mut g, &gas(11, source, &wallet(937), 320), Some(0))?);
    assert!(tight.gas(&c, &mut g, &gas(12, source, &wallet(936), 330), Some(4))?);
    assert_eq!(g.candidates.len(), 2);
    assert_eq!(alerts(&c, "复核队列已满")?.len(), 1);
    Ok(())
}

#[test]
fn a_gas_receiver_or_a_named_funding_wallet_that_pays_a_known_account_is_told() -> Result<()> {
    let (cfg, w) = settings()?;
    let c = db::memory()?;
    follow::adopt(&c, &cfg, &w, &follow::configured(&cfg, &w, false), T)?;
    let named = wallet(940);
    funders(&c, &[item(&named, "金主")], false)?;
    let mut g = Graph::load(&c, &w)?;
    let tracker = Tracker::new(&w, &cfg);
    let source = &w.funding_and_relay[0];
    let (fresh, account, other) = (wallet(941), &w.accounts[0].address, &w.accounts[1].address);
    assert!(tracker.gas(&c, &mut g, &gas(1, source, &fresh, 100), Some(0))?);
    assert_eq!(alerts(&c, FUNDING_MOVE)?.len(), 1);
    // The receiver of the gas pays into an account the bot knows.
    let payment = usdt(2, &fresh, account, "41250.5", 140);
    tracker.transaction(&c, &mut g, std::slice::from_ref(&payment), None)?;
    let told = alerts(&c, FUNDING_MOVE)?;
    assert_eq!(told.len(), 2);
    assert!(
        told[1].contains(account)
            && told[1].contains("收到 41250.5 U，来自 0x")
            && told[1].contains(&fresh)
            && told[1].contains("付款地址的 Gas 来自资金钱包")
            && told[1].contains("0.0025 BNB"),
        "{}",
        told[1]
    );
    // The same transfer read a second time, as after a late look, is told once.
    tracker.late(&c, &mut g, &payment)?;
    assert_eq!(alerts(&c, FUNDING_MOVE)?.len(), 2);
    // A funding wallet the person named pays into an account.
    tracker.transaction(&c, &mut g, &[usdt(3, &named, other, "2000", 147)], None)?;
    let told = alerts(&c, FUNDING_MOVE)?;
    assert_eq!(told.len(), 3);
    assert!(
        told[2].contains(other) && told[2].contains("收到 2000 U，来自资金钱包 金主（0x"),
        "{}",
        told[2]
    );
    // Not told: dust, a built-in funding address as before, a stranger, and an account
    // the person has muted.
    tracker.transaction(&c, &mut g, &[usdt(4, &fresh, account, "4", 148)], None)?;
    tracker.transaction(&c, &mut g, &[usdt(5, source, account, "900", 149)], None)?;
    tracker.transaction(
        &c,
        &mut g,
        &[usdt(6, &wallet(942), account, "900", 150)],
        None,
    )?;
    let revision = follow::revision(&c, &cfg, &w)?;
    follow::set_muted_checked(
        &c,
        &cfg,
        &w,
        std::slice::from_ref(account),
        true,
        By::Web,
        T,
        &revision,
    )?;
    tracker.transaction(&c, &mut g, &[usdt(7, &fresh, account, "900", 151)], None)?;
    assert_eq!(alerts(&c, FUNDING_MOVE)?.len(), 3);
    // Nor what an address pays in the very block it got its gas in: which of the two came
    // first cannot be told.
    let hasty = wallet(943);
    assert!(tracker.gas(&c, &mut g, &gas(8, source, &hasty, 200), Some(0))?);
    assert_eq!(alerts(&c, FUNDING_MOVE)?.len(), 4);
    tracker.transaction(&c, &mut g, &[usdt(9, &hasty, other, "900", 200)], None)?;
    assert_eq!(alerts(&c, FUNDING_MOVE)?.len(), 4);
    tracker.transaction(&c, &mut g, &[usdt(10, &hasty, other, "900", 201)], None)?;
    assert_eq!(alerts(&c, FUNDING_MOVE)?.len(), 5);
    Ok(())
}

#[test]
fn a_wallet_that_hands_gas_to_many_is_public_and_links_nothing() -> Result<()> {
    let (cfg, w) = settings()?;
    let c = db::memory()?;
    let named = wallet(950);
    funders(&c, &[item(&named, "")], false)?;
    let mut g = Graph::load(&c, &w)?;
    let tracker = Tracker::new(&w, &cfg);
    let hops: Vec<Transfer> = (0..cfg.fanout as u32)
        .map(|i| gas(u64::from(i), &named, &wallet(1000 + i), 100 + u64::from(i)))
        .collect();
    // One short of the limit, every receiver is taken up.
    tracker.classify_batch(&c, &mut g, &hops[..hops.len() - 1])?;
    for hop in &hops[..hops.len() - 1] {
        assert!(tracker.gas(&c, &mut g, hop, Some(0))?);
    }
    assert_eq!(g.candidates.len(), cfg.fanout - 1);
    assert!(g.gas_sources(&w).contains(&named));
    // The one that reaches it makes the wallet public: nothing it sent links any more.
    tracker.classify_batch(&c, &mut g, &hops[hops.len() - 1..])?;
    assert!(g.public.contains(&named) && g.candidates.is_empty());
    assert!(!tracker.gas(&c, &mut g, hops.last().unwrap(), Some(0))?);
    assert!(!g.gas_sources(&w).contains(&named));
    // The scan no longer asks for it either.
    assert!(!g.addresses(&w).contains(&named));
    let told = alerts(&c, FUNDING_MOVE)?;
    let last = told.last().unwrap();
    assert!(
        last.contains(&format!("给 {} 个地址转过账", cfg.fanout)) && last.contains(&named),
        "{last}"
    );
    g.save(&c)?;
    // A contract among the named wallets is told once and is no source of gas.
    let contract = wallet(951);
    funders(&c, &[item(&contract, "多签")], false)?;
    let mut g = Graph::load(&c, &w)?;
    g.found_contracts(&c, [contract.clone(), wallet(952)], T)?;
    g.found_contracts(&c, [contract.clone()], T)?;
    assert!(!g.gas_sources(&w).contains(&contract) && !g.addresses(&w).contains(&contract));
    // Nor is what it pays into an account told as a funding wallet's move, and nor is
    // what the wallet pays that hands out to the public.
    let tracker = Tracker::new(&w, &cfg);
    let account = &w.accounts[0].address;
    let before = alerts(&c, FUNDING_MOVE)?.len();
    tracker.transaction(
        &c,
        &mut g,
        &[usdt(900, &contract, account, "700", 300)],
        None,
    )?;
    tracker.transaction(&c, &mut g, &[usdt(901, &named, account, "700", 301)], None)?;
    assert_eq!(alerts(&c, FUNDING_MOVE)?.len(), before);
    let told = alerts(&c, FUNDING_MOVE)?;
    assert_eq!(told.iter().filter(|t| t.contains("是合约地址")).count(), 1);
    Ok(())
}

#[test]
fn funding_wallets_are_added_checked_renamed_and_removed() -> Result<()> {
    let (cfg, w) = settings()?;
    let c = db::memory()?;
    let (first, second) = (wallet(960), wallet(961));
    // What cannot be one is named with the reason, and nothing of it is saved.
    let (public, contract, own, signer) = (wallet(966), wallet(967), wallet(968), wallet(969));
    let mut g = Graph::load(&c, &w)?;
    g.public.insert(public.clone());
    g.contracts.insert(contract.clone());
    g.save(&c)?;
    db::put(&c, "executor", &own)?;
    db::put(&c, "signer_owner", &signer)?;
    let odd = [
        item(&w.funding_and_relay[0], ""),
        item(&w.accounts[0].address, ""),
        item(&w.peripheral_only[0], ""),
        item(&public, ""),
        item(&contract, ""),
        item(&own, ""),
        item(&signer, ""),
        item(EXCHANGES[0], ""),
    ];
    let p = monitor::funders_preview(&c, &cfg, &w, &odd, false)?;
    assert!(p.save.is_empty() && p.lines.len() == 8, "{:?}", p.lines);
    assert!(p.lines[0].contains("内置的资金地址") && p.lines[1].contains("Predict 账号"));
    assert!(p.lines[2].contains("排除的地址"), "{:?}", p.lines);
    assert!(p.lines[3].contains("公共钱包") && p.lines[4].contains("合约地址"));
    assert!(p.lines[5..].iter().all(|l| l.contains("自己的钱包")));
    let nothing = funders(&c, &odd, false).unwrap_err();
    assert_eq!(refusal(nothing), "没有需要保存的改动");
    // Added, it is one of the addresses the scan asks for, and a source of gas.
    let saved = funders(&c, &[item(&first, "金主"), item(&second, "")], false)?;
    assert!(saved.contains("现在盯 2 个资金钱包"), "{saved}");
    let g = Graph::load(&c, &w)?;
    assert!(g.addresses(&w).contains(&first) && g.gas_sources(&w).contains(&second));
    assert_eq!(g.funders[&first].name, "金主");
    assert_eq!(alerts(&c, FUNDERS_CHANGED)?.len(), 1);
    // What it sends in USDT links its receiver at once, like a built-in funding address.
    let mut g = Graph::load(&c, &w)?;
    let tracker = Tracker::new(&w, &cfg);
    tracker.transaction(
        &c,
        &mut g,
        &[usdt(1, &first, &wallet(962), "300", 100)],
        None,
    )?;
    assert!(tracker.gas(&c, &mut g, &gas(2, &second, &wallet(963), 100), Some(0))?);
    assert_eq!(g.candidates[&wallet(962)].reason, "直接资金关联");
    g.save(&c)?;
    // A change checked against an older list is refused, and so is one past the most.
    let stale = monitor::funders_preview(&c, &cfg, &w, &[item(&wallet(964), "")], false)?;
    funders(&c, &[item(&first, "老金主")], false)?;
    assert_eq!(Graph::load(&c, &w)?.funders[&first].name, "老金主");
    let again = [item(&wallet(964), "")];
    let e = monitor::funders_change(&c, &cfg, &w, &again, false, By::Web, T, &stale.revision);
    assert!(refusal(e.unwrap_err()).contains("刚被改过"));
    let many: Vec<Item> = (0..MOST_FUNDERS as u32)
        .map(|i| item(&wallet(2000 + i), ""))
        .collect();
    let p = monitor::funders_preview(&c, &cfg, &w, &many, false)?;
    assert!(
        p.problems[0].contains(&format!("最多 {MOST_FUNDERS} 个")),
        "{:?}",
        p.problems
    );
    assert!(refusal(funders(&c, &many, false).unwrap_err()).contains("最多"));
    let fits = &many[..MOST_FUNDERS - 2];
    let p = monitor::funders_preview(&c, &cfg, &w, fits, false)?;
    assert!(p.problems.is_empty() && p.count == MOST_FUNDERS);
    // Removed, it is no longer asked for, and what was under review because of it goes too.
    let gone = funders(&c, &[item(&first, ""), item(&wallet(965), "")], true)?;
    assert!(
        gone.contains("移除：老金主")
            && gone.contains("不是资金钱包")
            && gone.contains("1 个地址已一并移除"),
        "{gone}"
    );
    let g = Graph::load(&c, &w)?;
    assert!(!g.addresses(&w).contains(&first) && !g.candidates.contains_key(&wallet(962)));
    assert!(g.candidates.contains_key(&wallet(963)));
    let text = monitor::funders_text(&c, &w)?;
    assert!(
        text.contains("你添加的 1 个")
            && text.contains(&second)
            && text.contains("其中 1 个因 Gas 关联"),
        "{text}"
    );
    Ok(())
}
