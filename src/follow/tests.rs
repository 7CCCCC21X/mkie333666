use super::*;
use crate::{monitor::Candidate, protocol::Transfer, units::Amount};
use anyhow::Context;

const T: i64 = 1_797_400_000_000;

fn settings() -> Result<(Config, Watchlist)> {
    Ok((
        Config::load("config.json")?,
        Watchlist::load("watchlist.json")?,
    ))
}
fn addr(n: u32) -> String {
    format!("0x{n:040x}")
}
fn alerts(c: &Connection, kind: &str) -> Result<Vec<String>> {
    let mut q = c.prepare("SELECT body FROM alerts WHERE kind=? ORDER BY rowid")?;
    let rows = q
        .query_map([kind], |r| r.get(0))?
        .collect::<rusqlite::Result<Vec<String>>>()?;
    Ok(rows)
}
fn item(a: &str, follow: bool, name: &str) -> Item {
    Item {
        address: a.into(),
        follow,
        name: name.into(),
    }
}
/// A pending address funded by `from`, as the review leaves one.
fn pending(c: &Connection, w: &Watchlist, a: &str, from: &str) -> Result<()> {
    let mut g = Graph::load(c, w)?;
    g.candidates.insert(
        a.into(),
        Candidate {
            path: vec![Transfer {
                token: crate::config::USDT.into(),
                from: from.into(),
                to: a.into(),
                amount: "2153".parse::<Amount>()?,
                block: 7,
                index: 3,
                tx: format!("0x{:064x}", 9),
                time: T - 60_000,
            }],
            next_ms: T + 60_000,
            attempts: 2,
            reason: "直接资金关联".into(),
        },
    );
    g.save(c)
}

#[test]
fn a_first_start_follows_the_configured_list_without_an_alert() -> Result<()> {
    let (cfg, w) = settings()?;
    let c = db::memory()?;
    let first = w.accounts[0].address.clone();
    let watched = w.accounts[12].address.clone();
    assert_eq!(has(&c, &first)?, None);
    assert!(!editable(&c)?);
    // What versions before the list kept, and nothing reads any more.
    db::put(&c, LEGACY, &[&first])?;
    let configured = configured(&cfg, &w, false);
    assert_eq!(configured, w.signals());
    assert_eq!(adopt(&c, &cfg, &w, &configured, T)?, None);
    assert_eq!(stored(&c)?, Some(w.signals()));
    assert!(editable(&c)?);
    assert_eq!(db::get::<Vec<String>>(&c, LEGACY)?, None);
    assert_eq!(has(&c, &first)?, Some(true));
    assert_eq!(has(&c, &watched)?, Some(false));
    assert_eq!(has(&c, "0x")?, Some(false));
    assert!(alerts(&c, CHANGED)?.is_empty());
    // The same start again changes nothing.
    assert_eq!(adopt(&c, &cfg, &w, &configured, T)?, None);
    assert_eq!(stored(&c)?, Some(w.signals()));
    Ok(())
}

#[test]
fn console_changes_stay_and_a_changed_configuration_applies_as_a_difference() -> Result<()> {
    let (mut cfg, mut w) = settings()?;
    let s = w.signals().into_iter().collect::<Vec<_>>();
    let watched = w.accounts[12].address.clone();
    let c = db::memory()?;
    db::put(&c, "live", &true)?;
    w.live_allowlist = s[..3].to_vec();
    adopt(&c, &cfg, &w, &configured(&cfg, &w, true), T)?;
    assert_eq!(stored(&c)?, Some(s[..3].iter().cloned().collect()));

    // On the console: follow the watched account, stop following the first.
    let lines = change(
        &c,
        &cfg,
        &w,
        &[item(&watched, true, ""), item(&s[0], false, "")],
        By::Web,
        T,
    )?;
    assert_eq!(lines.len(), 2);
    let after = [s[1].clone(), s[2].clone(), watched.clone()]
        .into_iter()
        .collect::<List>();
    assert_eq!(stored(&c)?, Some(after.clone()));

    // A start with the same configuration keeps them.
    assert_eq!(adopt(&c, &cfg, &w, &configured(&cfg, &w, true), T)?, None);
    assert_eq!(stored(&c)?, Some(after));

    // The configuration adds the fourth and drops the second. Only that changes.
    w.live_allowlist = vec![s[0].clone(), s[2].clone(), s[3].clone()];
    let text = adopt(&c, &cfg, &w, &configured(&cfg, &w, true), T)?.context("alert")?;
    let expected = [s[2].clone(), s[3].clone(), watched.clone()]
        .into_iter()
        .collect::<List>();
    assert_eq!(stored(&c)?, Some(expected));
    let name = |a: &str| {
        w.accounts
            .iter()
            .find(|x| x.address == a)
            .unwrap()
            .name
            .clone()
    };
    assert!(
        text.contains(&format!("加入跟单：{} {}", name(&s[3]), s[3]))
            && text.contains(&format!("取消跟单：{} {}", name(&s[1]), s[1]))
            && text.ends_with("现在跟单 3 个账号"),
        "{text}"
    );
    assert_eq!(alerts(&c, CHANGED)?.len(), 2);

    // A wallet blocked in the config is never followed, whoever added it.
    cfg.blocked.push(watched.clone());
    adopt(&c, &cfg, &w, &configured(&cfg, &w, true), T)?;
    assert_eq!(has(&c, &watched)?, Some(false));
    assert_eq!(stored(&c)?.map(|l| l.len()), Some(2));
    Ok(())
}

#[test]
fn a_pending_address_is_confirmed_as_an_account_and_followed() -> Result<()> {
    let (cfg, w) = settings()?;
    let c = db::memory()?;
    adopt(&c, &cfg, &w, &configured(&cfg, &w, false), T)?;
    let a = addr(0x8899);
    pending(&c, &w, &a, &w.accounts[0].address)?;

    // The check says what saving does and saves nothing.
    let view = check(&c, &cfg, &w, &[item(&a, true, "新号")])?;
    let row = &view["rows"][0];
    assert_eq!(
        (
            &row["state"],
            &row["reason"],
            &row["refused"],
            &row["changes"]
        ),
        (
            &json!("candidate"),
            &json!("直接资金关联"),
            &Value::Null,
            &json!(true)
        )
    );
    assert_eq!(
        row["text"],
        json!(format!(
            "确认为关联账号并加入跟单：新号 {a}（直接资金关联）"
        ))
    );
    assert_eq!((&view["before"], &view["count"]), (&json!(12), &json!(13)));
    assert!(Graph::load(&c, &w)?.candidates.contains_key(&a));
    assert_eq!(has(&c, &a)?, Some(false));

    let lines = change(&c, &cfg, &w, &[item(&a, true, "新号")], By::Web, T)?;
    assert_eq!(
        lines,
        [format!(
            "确认为关联账号并加入跟单：新号 {a}（直接资金关联）"
        )]
    );
    let g = Graph::load(&c, &w)?;
    let account = &g.accounts[&a];
    assert_eq!(
        (account.name.as_str(), account.group.as_str()),
        ("新号", MANUAL)
    );
    assert!(!account.paper_signal && !g.candidates.contains_key(&a));
    // The funding path that made it a candidate stays with the account.
    assert_eq!(g.paths[&a].len(), 1);
    assert_eq!(has(&c, &a)?, Some(true));
    // The bot tracks every account in real time: its next look at the graph includes it.
    assert!(g.addresses(&w).contains(&a));
    let alert = &alerts(&c, CHANGED)?[0];
    for part in [
        "来自网页控制台，下一笔决策起生效",
        &lines[0],
        "现在跟单 13 个账号",
        "新加的账号一般 15 秒内开始实时跟踪",
    ] {
        assert!(alert.contains(part), "{part}\n{alert}");
    }
    // Alerts about the account name its part.
    let context = db::get::<String>(&c, &format!("context:{a}"))?.context("context")?;
    assert!(context.starts_with("新号 · 模拟跟单"), "{context}");
    let audit: String = c.query_row(
        "SELECT data FROM audit WHERE kind='follow' ORDER BY rowid DESC",
        [],
        |r| r.get(0),
    )?;
    assert!(
        audit.contains("\"by\":\"web\"") && audit.contains(&a),
        "{audit}"
    );
    Ok(())
}

#[test]
fn imports_choose_watch_or_follow_per_address_and_refuse_what_is_no_account() -> Result<()> {
    let (mut cfg, w) = settings()?;
    let c = db::memory()?;
    db::put(&c, "live", &true)?;
    let mut w = w;
    w.live_allowlist = vec![w.accounts[0].address.clone()];
    adopt(&c, &cfg, &w, &configured(&cfg, &w, true), T)?;
    let executor = addr(0xe0);
    db::put(&c, "executor", &executor)?;
    cfg.blocked.push(addr(0xb1));
    let (watch, follow) = (addr(0xa1), addr(0xa2));
    // The same address once more, in capitals.
    let upper = format!("0x{}", follow[2..].to_uppercase());
    let items = [
        item(&format!("  {watch} "), false, "  备注名\u{202e}  "),
        item(&follow, true, ""),
        item("0x123", true, ""),
        item(&upper, true, ""),
        item(&executor, true, ""),
        item(&addr(0xb1), false, ""),
        item(crate::config::EXCHANGES[0], false, ""),
        item(crate::config::USDT, false, ""),
        item(&w.funding_and_relay[0], false, ""),
        item(&w.peripheral_only[0], true, ""),
    ];
    let view = check(&c, &cfg, &w, &items)?;
    let refused = view["rows"]
        .as_array()
        .context("rows")?
        .iter()
        .map(|r| r["refused"].as_str().unwrap_or("").to_owned())
        .collect::<Vec<_>>();
    assert_eq!(
        refused,
        [
            "",
            "",
            "地址格式不对：应为 0x 加 40 位十六进制字符",
            "这个地址在列表里重复了",
            "这是本机器人自己的钱包",
            "在 config.json 的排除名单里",
            "这是交易所合约或系统地址，不是交易账号",
            "这是交易所合约或系统地址，不是交易账号",
            "这是观察名单里的资金或中转地址，资金往来已在监控，不是交易账号",
            "观察名单把它标为非交易账号（上游、共用归集或外围地址）",
        ]
    );
    // The name is trimmed and stripped of characters that reorder text.
    assert_eq!(view["rows"][0]["name"], json!("备注名"));
    assert_eq!(view["rows"][0]["state"], json!("new"));
    assert_eq!(view["rows"][2]["state"], json!("invalid"));
    // One refusal refuses the whole change, with every reason, and saves nothing.
    let Err(e) = change(&c, &cfg, &w, &items, By::Web, T) else {
        panic!("saved despite refusals")
    };
    let why = e.downcast_ref::<Refused>().context("refused")?.0.clone();
    assert!(
        why.contains("0x123：地址格式不对")
            && why.contains(&format!("{executor}：这是本机器人自己的钱包")),
        "{why}"
    );
    assert!(!Graph::load(&c, &w)?.accounts.contains_key(&watch));

    // Each address as chosen: one watched only, one followed.
    let lines = change(&c, &cfg, &w, &items[..2], By::Web, T)?;
    assert_eq!(
        lines,
        [
            format!("新增观察：备注名 {watch}"),
            format!("新增并加入跟单：{follow}")
        ]
    );
    let g = Graph::load(&c, &w)?;
    assert_eq!(g.accounts[&watch].name, "备注名");
    assert_eq!(g.accounts[&follow].group, MANUAL);
    assert_eq!(
        (has(&c, &watch)?, has(&c, &follow)?),
        (Some(false), Some(true))
    );
    let alert = &alerts(&c, CHANGED)?[0];
    assert!(alert.contains("现在跟单 2 个账号"), "{alert}");
    let context = db::get::<String>(&c, &format!("context:{follow}"))?.unwrap_or_default();
    assert!(context.contains("实盘跟单"), "{context}");

    // Watching another address only is no change of whom the bot follows.
    let other = addr(0xa3);
    change(&c, &cfg, &w, &[item(&other, false, "")], By::Web, T)?;
    let added = alerts(&c, ADDED)?;
    assert_eq!(added.len(), 1);
    assert!(!added[0].contains("现在跟单"), "{}", added[0]);

    // Stopping, then the same again.
    let lines = change(
        &c,
        &cfg,
        &w,
        &[item(&follow, false, "改名无效")],
        By::Web,
        T,
    )?;
    assert_eq!(lines, [format!("取消跟单，继续观察：{follow}")]);
    assert!(alerts(&c, CHANGED)?[1].contains("已有持仓仍跟随它减仓"));
    assert_eq!(Graph::load(&c, &w)?.accounts[&follow].name, "");
    let Err(e) = change(&c, &cfg, &w, &[item(&follow, false, "")], By::Web, T) else {
        panic!("saved nothing as a change")
    };
    assert_eq!(
        e.downcast_ref::<Refused>().context("refused")?.0,
        "没有改动"
    );
    assert_eq!(alerts(&c, CHANGED)?.len(), 2);
    Ok(())
}

#[test]
fn an_old_bot_and_a_long_list_are_refused() -> Result<()> {
    let (cfg, w) = settings()?;
    let c = db::memory()?;
    // No start of this version yet: the bot would ignore the change.
    let Err(e) = change(&c, &cfg, &w, &[item(&addr(1), true, "")], By::Web, T) else {
        panic!("changed a list no bot reads")
    };
    assert!(
        e.downcast_ref::<Refused>()
            .context("refused")?
            .0
            .contains("旧版本")
    );
    assert!(Graph::load(&c, &w)?.accounts.len() == w.accounts.len());
    adopt(&c, &cfg, &w, &configured(&cfg, &w, false), T)?;
    let room = MOST - stored(&c)?.map_or(0, |l| l.len());
    let many = (1..=room as u32 + 1)
        .map(|n| item(&addr(n), true, ""))
        .collect::<Vec<_>>();
    let Err(e) = change(&c, &cfg, &w, &many, By::Web, T) else {
        panic!("followed more than the most")
    };
    assert_eq!(
        e.downcast_ref::<Refused>().context("refused")?.0,
        format!("跟单账号最多 {MOST} 个，这次改完会有 {} 个", MOST + 1)
    );
    change(&c, &cfg, &w, &many[..room], By::Web, T)?;
    assert_eq!(stored(&c)?.map(|l| l.len()), Some(MOST));
    Ok(())
}

#[test]
fn new_associated_accounts_are_followed_only_while_automatic_following_is_on() -> Result<()> {
    let (cfg, w) = settings()?;
    let c = db::memory()?;
    let leader = w.accounts[0].address.clone();
    // The bot confirms a pending address as the review does once Predict knows it.
    let confirm = |a: &str| -> Result<String> {
        pending(&c, &w, a, &leader)?;
        let mut g = Graph::load(&c, &w)?;
        assert!(g.confirm(&c, &cfg, a, "alt", None, T)?);
        g.save(&c)?;
        alerts(&c, "新关联账号")?.pop().context("新关联账号")
    };

    // An old bot cannot turn it on: it would never follow anyone.
    let refused = set_auto(&c, true, T).unwrap_err();
    assert!(refused.downcast_ref::<Refused>().is_some(), "{refused}");
    adopt(&c, &cfg, &w, &configured(&cfg, &w, false), T)?;

    // Off by default: the account is watched only.
    assert!(!auto(&c)?);
    let off = confirm(&addr(0x51))?;
    assert!(
        off.contains("仅观察") && !off.contains("跟单，现在"),
        "{off}"
    );
    assert_eq!(has(&c, &addr(0x51))?, Some(false));

    // On: the next new account joins the list, the alert says so, and it is audited.
    set_auto(&c, true, T)?;
    assert!(auto(&c)?);
    let switched = alerts(&c, CHANGED)?.pop().context("开关提醒")?;
    assert!(switched.contains("新关联账号自动跟单已打开"), "{switched}");
    let again = set_auto(&c, true, T).unwrap_err();
    assert_eq!(
        again.downcast_ref::<Refused>().map(|r| r.0.as_str()),
        Some("已经是打开的")
    );
    let on = confirm(&addr(0x52))?;
    assert!(on.contains("模拟跟单"), "{on}");
    assert!(
        on.contains("已按控制台的设置自动加入跟单，现在跟单 13 个账号"),
        "{on}"
    );
    assert_eq!(has(&c, &addr(0x52))?, Some(true));
    let audit: String = c.query_row(
        "SELECT data FROM audit WHERE kind='follow' ORDER BY rowid DESC LIMIT 1",
        [],
        |r| r.get(0),
    )?;
    assert!(
        audit.contains("\"auto\"") && audit.contains(&addr(0x52)),
        "{audit}"
    );
    // The account it was before stays watched only.
    assert_eq!(has(&c, &addr(0x51))?, Some(false));

    // Never the wallet the bot trades with, which `own` does not name for a smart wallet.
    db::put(&c, "executor", &addr(0x53))?;
    let own = confirm(&addr(0x53))?;
    assert!(
        own.contains("没有自动加入跟单") && own.contains("仅观察"),
        "{own}"
    );
    assert_eq!(has(&c, &addr(0x53))?, Some(false));

    // A full list takes no more.
    let full = (0..MOST as u32).map(|n| addr(0x1000 + n)).collect::<List>();
    db::put(&c, IN_FORCE, &full)?;
    let capped = confirm(&addr(0x54))?;
    assert!(
        capped.contains(&format!("跟单账号已满 {MOST} 个")),
        "{capped}"
    );
    assert_eq!(has(&c, &addr(0x54))?, Some(false));

    // Off again: the accounts it added stay followed, new ones are watched only.
    db::put(&c, IN_FORCE, &BTreeSet::from([addr(0x52)]))?;
    set_auto(&c, false, T)?;
    let switched = alerts(&c, CHANGED)?.pop().context("开关提醒")?;
    assert!(switched.contains("已关闭"), "{switched}");
    let later = confirm(&addr(0x55))?;
    assert!(
        later.contains("仅观察") && !later.contains("自动加入"),
        "{later}"
    );
    assert_eq!(has(&c, &addr(0x52))?, Some(true));
    assert_eq!(has(&c, &addr(0x55))?, Some(false));
    Ok(())
}

#[test]
fn follow_list_and_watch_report_show_recent_bet_time() -> Result<()> {
    let (cfg, w) = settings()?;
    let c = db::memory()?;
    adopt(&c, &cfg, &w, &configured(&cfg, &w, false), T)?;
    let a = w.accounts[0].address.clone();
    let b = w.accounts[1].address.clone();
    let d = w.accounts[2].address.clone();
    let e = w.accounts[3].address.clone();
    // Tracked-market bet today.
    c.execute(
        "INSERT INTO decisions VALUES('d1','m1',?,'BUY','U',?,?,?,0,'BUY',40,NULL,NULL,NULL)",
        rusqlite::params![a, T - 60_000, T - 59_000, T - 58_000],
    )?;
    // Tracked bet earlier, plus a newer bet in another market.
    c.execute(
        "INSERT INTO decisions VALUES('d2','m1',?,'BUY','U',?,?,?,0,'BUY',40,NULL,NULL,NULL)",
        rusqlite::params![b, T - 120_000, T - 119_000, T - 118_000],
    )?;
    db::put(&c, &format!("last_bet_other:{b}"), &(T - 30_000))?;
    // Historical bet only known from signer REST scan yesterday.
    db::put(&c, &format!("last_bet_api:{d}"), &(T - 86_400_000))?;
    let reply = text_at(&c, &cfg, &w, T)?;
    let line_of = |addr: &str| {
        reply
            .lines()
            .find(|l| l.contains(addr))
            .unwrap_or("")
            .to_owned()
    };
    let a_line = line_of(&a);
    let b_line = line_of(&b);
    let d_line = line_of(&d);
    let e_line = line_of(&e);
    assert!(
        a_line.contains("最近投注 ") && !a_line.contains("暂无") && !a_line.contains("其他市场"),
        "{a_line}"
    );
    assert!(
        b_line.contains("最近投注 ") && b_line.contains("（其他市场）"),
        "{b_line}"
    );
    assert!(
        d_line.contains("最近投注 12-") && !d_line.contains("其他市场"),
        "{d_line}"
    );
    assert!(e_line.ends_with("最近投注 等待首次查询"), "{e_line}");
    // Lines are ordered by most recent bet descending: b (T-30s) -> a (T-60s) -> d (T-1d) -> e (none).
    let pos_of = |addr: &str| reply.lines().position(|l| l.contains(addr)).unwrap();
    assert!(
        pos_of(&b) < pos_of(&a) && pos_of(&a) < pos_of(&d) && pos_of(&d) < pos_of(&e),
        "expected b -> a -> d -> e order:\n{reply}"
    );
    let view = crate::report::watch(&c, &cfg, &w)?;
    let accounts = view["accounts"].as_array().context("accounts")?;
    let find = |addr: &str| accounts.iter().find(|x| x["address"] == addr).unwrap();
    assert_eq!(find(&a)["last_bet_ms"], json!(T - 60_000));
    assert_eq!(find(&a)["last_bet_tracked"], json!(true));
    assert_eq!(find(&b)["last_bet_ms"], json!(T - 30_000));
    assert_eq!(find(&b)["last_bet_tracked"], json!(false));
    assert_eq!(find(&d)["last_bet_ms"], json!(T - 86_400_000));
    assert_eq!(find(&d)["last_bet_tracked"], Value::Null);
    assert_eq!(find(&e)["last_bet_ms"], Value::Null);
    Ok(())
}

#[test]
fn concurrent_follow_list_edits_are_rejected_by_revision() -> Result<()> {
    let (cfg, w) = settings()?;
    let c = db::memory()?;
    adopt(&c, &cfg, &w, &configured(&cfg, &w, false), T)?;
    let a = w.signals().into_iter().next().context("signal")?;
    let extra = addr(0x77);
    // Window 1 inspects the follow list at revision R1.
    let r1 = revision(&c, &cfg, &w)?;
    let checked = check(&c, &cfg, &w, &[item(&extra, true, "新号")])?;
    assert_eq!(checked["revision"], json!(r1));
    // Window 2 unfollows `a`, moving the revision forward to R2.
    change_checked(&c, &cfg, &w, &[item(&a, false, "")], By::Web, T, &r1)?;
    assert_eq!(has(&c, &a)?, Some(false));
    let r2 = revision(&c, &cfg, &w)?;
    assert_ne!(r1, r2);
    // Missing/empty revision (e.g. legacy unversioned client) is strictly refused.
    let err = change_checked(
        &c,
        &cfg,
        &w,
        &[item(&extra, true, "新号")],
        By::Web,
        T + 1,
        "",
    )
    .unwrap_err();
    let why = err.downcast_ref::<Refused>().context("refused")?.0.as_str();
    assert!(why.contains("缺少跟单名单版本号"), "{why}");
    // Window 1 tries to save its stale edit (which would have re-followed `a`) using R1: refused.
    let err = change_checked(
        &c,
        &cfg,
        &w,
        &[item(&a, true, ""), item(&extra, true, "新号")],
        By::Web,
        T + 1,
        &r1,
    )
    .unwrap_err();
    let why = err.downcast_ref::<Refused>().context("refused")?.0.as_str();
    assert!(why.contains("其他窗口或设备修改"), "{why}");
    assert_eq!(has(&c, &a)?, Some(false));
    assert_eq!(has(&c, &extra)?, Some(false));
    // Re-checking against R2 succeeds without touching `a`.
    change_checked(
        &c,
        &cfg,
        &w,
        &[item(&extra, true, "新号")],
        By::Web,
        T + 2,
        &r2,
    )?;
    assert_eq!(has(&c, &a)?, Some(false));
    assert_eq!(has(&c, &extra)?, Some(true));
    Ok(())
}

#[test]
fn muting_unfollows_silences_alerts_and_preserves_cluster_discovery() -> Result<()> {
    let (cfg, w) = settings()?;
    let c = db::memory()?;
    let initial = configured(&cfg, &w, false);
    adopt(&c, &cfg, &w, &initial, T)?;
    let target = w.accounts[0].address.clone();
    assert_eq!(has(&c, &target)?, Some(true));
    assert!(!is_muted(&c, &target)?);

    // Missing or stale revision must be refused.
    let r1 = revision(&c, &cfg, &w)?;
    assert!(
        set_muted_checked(
            &c,
            &cfg,
            &w,
            std::slice::from_ref(&target),
            true,
            By::Web,
            T,
            ""
        )
        .is_err()
    );
    assert!(
        set_muted_checked(
            &c,
            &cfg,
            &w,
            std::slice::from_ref(&target),
            true,
            By::Web,
            T,
            "0xstale"
        )
        .is_err()
    );

    // Muting removes from follow list, advances revision, and emits an audit alert.
    let lines = set_muted_checked(
        &c,
        &cfg,
        &w,
        std::slice::from_ref(&target),
        true,
        By::Web,
        T,
        &r1,
    )?;
    assert_eq!(lines.len(), 1);
    assert!(lines[0].contains("已屏蔽并取消跟单"), "{lines:?}");
    assert!(is_muted(&c, &target)?);
    assert_eq!(has(&c, &target)?, Some(false));
    let r2 = revision(&c, &cfg, &w)?;
    assert_ne!(r1, r2);

    // Following a muted address must be refused until unmuted.
    let err =
        change_checked(&c, &cfg, &w, &[item(&target, true, "")], By::Web, T, &r2).unwrap_err();
    let why = err.downcast_ref::<Refused>().context("refused")?.0.as_str();
    assert!(why.contains("已屏蔽"), "{why}");

    // Auto-follow and restart adoption must never re-follow a muted address.
    set_auto(&c, true, T)?;
    let auto_msg = discovered(&c, &cfg, &target, false, T)?.unwrap_or_default();
    assert!(auto_msg.contains("已屏蔽"), "{auto_msg}");
    assert!(!next_start(&c, &cfg, &initial)?.contains(&target));

    // Telegram /list omits the muted address and reports the muted summary footer.
    let reply = text_at(&c, &cfg, &w, T)?;
    assert!(!reply.contains(&target), "{reply}");
    assert!(
        reply.contains("已屏蔽：1 个地址（不影响自动关联查询"),
        "{reply}"
    );

    // CRITICAL: Automatic cluster discovery still keeps the muted address in Graph.addresses(w)
    // and traces its outgoing USDT transfers into `g.candidates`, while silencing balance alerts.
    let mut g = Graph::load(&c, &w)?;
    assert!(g.accounts.contains_key(&target));
    assert!(g.addresses(&w).contains(&target));
    let downstream = addr(0xbeef);
    let tracker = crate::monitor::Tracker::new(&w, &cfg);
    g.balances.insert(target.clone(), "5000".parse()?);
    let sent_alerts = tracker.transaction(
        &c,
        &mut g,
        &[crate::protocol::Transfer {
            token: crate::config::USDT.into(),
            from: target.clone(),
            to: downstream.clone(),
            amount: "2000".parse()?,
            block: 100,
            index: 1,
            tx: crate::protocol::keccak("muted-cluster-tx"),
            time: T,
        }],
        None,
    )?;
    assert!(
        sent_alerts.is_empty(),
        "muted account must not emit balance-crossing alerts"
    );
    assert!(
        g.candidates.contains_key(&downstream),
        "outgoing USDT transfer from muted account must still create an automatic cluster candidate"
    );
    // Incoming credit crossing threshold on muted account also emits no alert.
    g.balances.insert(target.clone(), "100".parse()?);
    let cross_alerts = tracker.transaction(
        &c,
        &mut g,
        &[crate::protocol::Transfer {
            token: crate::config::USDT.into(),
            from: addr(0xfeed),
            to: target.clone(),
            amount: "5000".parse()?,
            block: 101,
            index: 1,
            tx: crate::protocol::keccak("muted-cross-tx"),
            time: T + 1000,
        }],
        None,
    )?;
    assert!(
        cross_alerts.is_empty(),
        "threshold crossing on muted account must stay silent"
    );

    // Unmuting restores as watch-only (does NOT auto-follow) and allows manual follow again.
    let r3 = revision(&c, &cfg, &w)?;
    let unmuted = set_muted_checked(
        &c,
        &cfg,
        &w,
        std::slice::from_ref(&target),
        false,
        By::Web,
        T + 2000,
        &r3,
    )?;
    assert!(unmuted[0].contains("已取消屏蔽"), "{unmuted:?}");
    assert!(!is_muted(&c, &target)?);
    assert_eq!(has(&c, &target)?, Some(false));
    let r4 = revision(&c, &cfg, &w)?;
    change_checked(
        &c,
        &cfg,
        &w,
        &[item(&target, true, "")],
        By::Web,
        T + 3000,
        &r4,
    )?;
    assert_eq!(has(&c, &target)?, Some(true));
    Ok(())
}

/// The newest tracked bet of each wallet is found by one seek per wallet. It is the same
/// time a read of every decision gives, whatever the wallets and however many rows.
#[test]
fn the_newest_bet_per_wallet_matches_a_read_of_every_decision() -> Result<()> {
    let c = db::memory()?;
    assert!(last_bets_at(&c, T)?.is_empty());
    let mut seed = 11u64;
    let mut next = |n: u64| {
        seed = seed
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (seed >> 33) % n
    };
    let mut newest = BTreeMap::<String, i64>::new();
    for i in 0..3000u32 {
        let wallet = addr(1 + next(40) as u32);
        // Most are recent. Some are before any real activity or after the clock allows:
        // those do not count, and a wallet with only such rows has no tracked bet.
        let at = match next(10) {
            0 => MIN_ACTIVITY_MS - 1 - next(1000) as i64,
            1 => T + CLOCK_SKEW_MS + 1 + next(1000) as i64,
            _ => T - next(30 * 86_400_000) as i64,
        };
        c.execute(
            "INSERT INTO decisions VALUES(?,'m',?,'BUY','U',?,?,?,0,'BUY',40,NULL,NULL,NULL)",
            rusqlite::params![format!("d{i}"), wallet, at, at, at],
        )?;
        if (MIN_ACTIVITY_MS..=T + CLOCK_SKEW_MS).contains(&at) {
            let slot = newest.entry(wallet).or_insert(at);
            *slot = (*slot).max(at);
        }
        if i % 500 == 499 || i < 3 {
            let found = last_bets_at(&c, T)?
                .into_iter()
                .filter_map(|(wallet, bet)| Some((wallet, bet.tracked_ms?)))
                .collect::<BTreeMap<_, _>>();
            assert_eq!(found, newest, "after {} rows", i + 1);
        }
    }
    // A wallet whose only decision is out of range is not listed with a tracked bet.
    let lone = addr(999);
    c.execute(
        "INSERT INTO decisions VALUES('late','m',?,'BUY','U',?,?,?,0,'BUY',40,NULL,NULL,NULL)",
        rusqlite::params![lone, T + CLOCK_SKEW_MS + 5, T, T],
    )?;
    assert!(
        last_bets_at(&c, T)?
            .get(&lone)
            .is_none_or(|bet| bet.tracked_ms.is_none())
    );
    Ok(())
}

#[test]
fn emptying_the_list_names_who_goes_who_stays_and_what_is_saved() -> Result<()> {
    let (cfg, w) = settings()?;
    let c = db::memory()?;
    let configured = configured(&cfg, &w, false);
    adopt(&c, &cfg, &w, &configured, T)?;
    let before = list(&c, &cfg, &w)?;
    assert!(before.len() > 2);
    // Everybody goes: one change with each of them, and nobody left.
    let e = preview_emptied(&c, &cfg, &w, None)?;
    assert_eq!(
        (e.off.len(), e.save.len(), e.count),
        (before.len(), before.len(), 0)
    );
    assert!(e.kept.is_none() && e.kept_address.is_none());
    assert!(e.stay.is_empty() && e.problems.is_empty());
    assert!(
        e.save
            .iter()
            .all(|i| !i.follow && before.contains(&i.address))
    );
    assert_eq!(e.revision, revision(&c, &cfg, &w)?);
    // One that is followed stays: the rest go, and it is not saved again.
    let kept = before.iter().next().unwrap().clone();
    let e = preview_emptied(&c, &cfg, &w, Some(&item(&kept, true, "")))?;
    assert_eq!(
        (e.off.len(), e.save.len(), e.count),
        (before.len() - 1, before.len() - 1, 1)
    );
    // It keeps the name that it has, whatever is written after the address.
    let own = w.accounts.iter().find(|a| a.address == kept).unwrap();
    let own = Some((kept.clone(), own.name.clone()));
    assert_eq!(e.kept_address, own);
    let renamed = preview_emptied(&c, &cfg, &w, Some(&item(&kept, true, "另一个")))?;
    assert_eq!(renamed.kept_address, own);
    assert!(
        e.kept
            .as_deref()
            .unwrap()
            .starts_with("已在跟单，没有改动：")
    );
    assert!(e.save.iter().all(|i| !i.follow && i.address != kept));
    assert!(!e.off.iter().any(|who| who.contains(&kept)));
    // A new one stays: it is saved as followed along with the rest going.
    let new = addr(0xabc1);
    let e = preview_emptied(&c, &cfg, &w, Some(&item(&new, true, "带单")))?;
    assert_eq!(
        (e.off.len(), e.save.len(), e.count),
        (before.len(), before.len() + 1, 1)
    );
    assert_eq!(
        e.kept.as_deref(),
        Some(format!("新增并加入跟单：带单 {new}").as_str())
    );
    assert_eq!(e.kept_address, Some((new.clone(), "带单".to_owned())));
    assert_eq!(e.save.iter().filter(|i| i.follow).count(), 1);
    change_checked(&c, &cfg, &w, &e.save, By::Telegram(7), T, &e.revision)?;
    assert_eq!(
        list(&c, &cfg, &w)?.into_iter().collect::<Vec<_>>(),
        [new.as_str()]
    );
    // One that cannot be followed is told, and then nothing may be saved.
    db::put(&c, "executor", &addr(0xabc2))?;
    let e = preview_emptied(&c, &cfg, &w, Some(&item(&addr(0xabc2), true, "")))?;
    assert_eq!(e.kept_address, None);
    assert_eq!(
        e.kept.as_deref(),
        Some(format!("不能加入：{}，这是本机器人自己的钱包", addr(0xabc2)).as_str())
    );
    assert_eq!(e.problems, ["要留下的地址不能加入跟单"]);
    // One that cannot be taken off stays, is told, and is left out of the change.
    db::put(&c, "executor", &new)?;
    let e = preview_emptied(&c, &cfg, &w, None)?;
    assert_eq!((e.off.len(), e.save.len(), e.count), (0, 0, 1));
    assert_eq!(e.stay, [format!("带单 {new}，这是本机器人自己的钱包")]);
    // What a change can save is what it does not refuse.
    let asked = [item(&new, true, ""), item(&addr(0xabc3), true, "")];
    let able = savable(&c, &cfg, &w, &asked)?;
    assert_eq!(able, [(addr(0xabc3), String::new())].into());
    Ok(())
}

#[test]
fn the_switch_says_who_turned_it_off_and_that_the_list_was_emptied() -> Result<()> {
    let (cfg, w) = settings()?;
    let c = db::memory()?;
    let configured = configured(&cfg, &w, false);
    adopt(&c, &cfg, &w, &configured, T)?;
    set_auto(&c, true, T)?;
    set_auto_by(&c, false, By::Telegram(7), true, T + 1)?;
    assert!(!auto(&c)?);
    let told = alerts(&c, CHANGED)?;
    assert_eq!(
        told.last().unwrap().lines().skip(1).collect::<Vec<_>>(),
        [
            "来自 Telegram 私信：新关联账号自动跟单已关闭",
            "清空跟单名单或只留一个账号时一并关闭，新发现的账号只观察。要重新打开，用总控台（/switches）或网页控制台“集群”页"
        ]
    );
    let audit: String = c.query_row(
        "SELECT data FROM audit WHERE kind='follow_auto' ORDER BY id DESC LIMIT 1",
        [],
        |r| r.get(0),
    )?;
    let audit: serde_json::Value = serde_json::from_str(&audit)?;
    assert_eq!(audit, json!({"by": "telegram", "user": 7, "on": false}));
    // Turned off already, there is nothing to turn off.
    let again = set_auto_by(&c, false, By::Telegram(7), true, T + 2).unwrap_err();
    assert!(again.downcast_ref::<Refused>().is_some(), "{again}");
    // From the console it reads as before.
    set_auto(&c, true, T + 3)?;
    set_auto(&c, false, T + 4)?;
    let told = alerts(&c, CHANGED)?;
    assert_eq!(
        told.last().unwrap().lines().skip(1).collect::<Vec<_>>(),
        [
            "来自网页控制台：新关联账号自动跟单已关闭",
            "新发现的账号只观察。已经自动加入的账号继续跟单"
        ]
    );
    Ok(())
}

/// A note given by hand lasts: over a restart, in alerts, and when the account is deleted and
/// brought back. An account that is added anew under another name starts over.
#[test]
fn a_note_given_by_hand_lasts_and_is_saved_to_the_list_it_was_written_for() -> Result<()> {
    let (cfg, w) = settings()?;
    let c = db::memory()?;
    adopt(&c, &cfg, &w, &configured(&cfg, &w, true), T)?;
    let a = addr(0x77);
    change(&c, &cfg, &w, &[item(&a, false, "甲")], By::Web, 2)?;
    let by = || By::Telegram(7);
    let named =
        |c: &Connection| Ok::<_, anyhow::Error>(Graph::load(c, &w)?.accounts[&a].name.clone());
    // Another change of the list came first.
    let old = revision(&c, &cfg, &w)?;
    change(&c, &cfg, &w, &[item(&addr(0x78), true, "")], By::Web, 3)?;
    let refused = rename_checked(&c, &cfg, &w, &a, "乙", by(), 4, &old).unwrap_err();
    assert!(refused.to_string().contains("其他窗口或设备修改"));
    assert_eq!(named(&c)?, "甲");
    for (who, note) in [(a.as_str(), " "), (a.as_str(), "甲"), (&addr(0x79), "乙")] {
        let now = revision(&c, &cfg, &w)?;
        assert!(rename_checked(&c, &cfg, &w, who, note, by(), 4, &now).is_err());
    }
    let now = revision(&c, &cfg, &w)?;
    assert_eq!(
        rename_checked(&c, &cfg, &w, &a, " 乙 ", by(), 5, &now)?,
        "改备注：甲 → 乙"
    );
    assert_eq!(named(&c)?, "乙");
    // One of the file, whose name comes from there with every start.
    let of_file = w.accounts[0].address.clone();
    let now = revision(&c, &cfg, &w)?;
    rename_checked(&c, &cfg, &w, &of_file, "丙", by(), 6, &now)?;
    assert_eq!(Graph::load(&c, &w)?.accounts[&of_file].name, "丙");
    // Deleted and brought back, both still have it.
    for (who, note) in [(&a, "乙"), (&of_file, "丙")] {
        if list(&c, &cfg, &w)?.contains(who) {
            change(&c, &cfg, &w, &[item(who, false, "")], By::Web, 7)?;
        }
        let one = [who.clone()];
        let now = revision(&c, &cfg, &w)?;
        delete_accounts_checked(&c, &cfg, &w, &one, By::Web, 8, &now)?;
        let now = revision(&c, &cfg, &w)?;
        assert_eq!(
            restore_deleted_checked(&c, &cfg, &w, &one, By::Web, 9, &now)?,
            [format!("已恢复为仅观察：{note} ({who})")]
        );
    }
    let g = Graph::load(&c, &w)?;
    assert_eq!(
        (&g.accounts[&a].name, &g.accounts[&of_file].name),
        (&"乙".into(), &"丙".into())
    );
    // Added anew under another name, it is called by that.
    let now = revision(&c, &cfg, &w)?;
    delete_accounts_checked(&c, &cfg, &w, std::slice::from_ref(&a), By::Web, 10, &now)?;
    change(&c, &cfg, &w, &[item(&a, false, "丁")], By::Web, 11)?;
    assert_eq!(named(&c)?, "丁");
    Ok(())
}
