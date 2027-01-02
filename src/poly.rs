//! Accounts on Polymarket whose bets are watched, and copied on Predict when the user says so.
//!
//! Both sites run the same BTC 5-minute rounds, named by their start: a bet on "Up" there is
//! a buy of "Up" in the round of the same start here. Everything after the fill is the same
//! as for a Predict account: the ledger of the trader's shares, the rules for an entry, the
//! money limits, the follow-sell and the reviews.
//!
//! Such an account stands wherever a trader's wallet does under an id of its own,
//! `poly-0x…`, so that nothing takes it for a wallet on BNB Chain. The accounts are kept in a
//! list of their own, not in the account graph: Polymarket runs on Polygon, and the transfers
//! that link accounts on BNB Chain say nothing about it.
use crate::{
    config::Config,
    db,
    follow::{self, By, Item, Preview},
    risk::Refused,
    units::{Amount, address, beijing_day, checksum_address, clean, clip, hex, short},
};
use anyhow::{Context, Result, bail, ensure};
use rusqlite::Connection;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::BTreeMap;

mod bets;
pub(crate) use bets::settle_order;
pub use bets::{
    EXCHANGES, FILL_ID, FILLED, Piece, SOURCE, Total, Trade, fresh, is_fill, millionths, piece,
    round_name, round_start, series, tokens, trade,
};

/// What the id of an account on Polymarket starts with. Its address follows.
pub const PREFIX: &str = "poly-";
/// Key: the accounts by address.
pub const ACCOUNTS: &str = "poly_accounts";
/// Key: what accounts without a note go by on Polymarket, and the notes of removed ones.
const NAMES: &str = "poly_names";
/// Key: the cash each account was last seen with, by address.
const CASH: &str = "poly_cash";
/// Every account is asked about by itself, several times a minute.
pub const MOST: usize = 20;
/// The alert kind of a change of the list, by a person.
pub const CHANGED: &str = "Poly 名单已修改";
/// The alert kind of an address that is likely not the one meant.
pub const DOUBTFUL: &str = "Poly 地址待核对";

/// An account the user has added.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Account {
    pub name: String,
    /// Copy its bets, or only watch it.
    pub follow: bool,
    pub added_ms: i64,
}
/// By address, not by id.
pub type Accounts = BTreeMap<String, Account>;

/// The id under which the account with this address stands in the ledger.
pub fn id(address: &str) -> String {
    format!("{PREFIX}{address}")
}
/// The address of an account on Polymarket. None for any other wallet.
pub fn address_of(wallet: &str) -> Option<&str> {
    wallet.strip_prefix(PREFIX)
}
pub fn is(wallet: &str) -> bool {
    wallet.starts_with(PREFIX)
}
/// A trader's wallet as the ledger has it: an address, or the id of a Polymarket account.
pub fn wallet(text: &str) -> Result<String> {
    match text
        .get(..PREFIX.len())
        .filter(|p| p.eq_ignore_ascii_case(PREFIX))
    {
        Some(_) => Ok(id(&address(&text[PREFIX.len()..])?)),
        None => address(text),
    }
}
pub fn accounts(c: &Connection) -> Result<Accounts> {
    Ok(db::get(c, ACCOUNTS)?.unwrap_or_default())
}
/// Whether the account with this id is copied.
pub fn follows(c: &Connection, wallet: &str) -> Result<bool> {
    let Some(a) = address_of(wallet) else {
        return Ok(false);
    };
    Ok(accounts(c)?.get(a).is_some_and(|x| x.follow))
}
/// The ids of the accounts that are copied.
pub fn followed(c: &Connection) -> Result<follow::List> {
    Ok(accounts(c)?
        .into_iter()
        .filter(|(_, x)| x.follow)
        .map(|(a, _)| id(&a))
        .collect())
}
/// Names by address for the accounts without a note, and for those taken off the list.
fn names(c: &Connection) -> Result<BTreeMap<String, String>> {
    Ok(db::get(c, NAMES)?.unwrap_or_default())
}
/// How reports name every account they can come across, by id.
pub fn labels(c: &Connection) -> Result<BTreeMap<String, String>> {
    let mut all = names(c)?;
    for (a, x) in accounts(c)? {
        if !x.name.trim().is_empty() {
            all.insert(a, x.name);
        } else {
            all.entry(a).or_default();
        }
    }
    Ok(all.iter().map(|(a, n)| (id(a), label(a, n))).collect())
}
/// The whole name of each account on the list, by address: its note, or what it goes by on
/// Polymarket. Empty when it has neither.
pub fn called(c: &Connection) -> Result<BTreeMap<String, String>> {
    let mut known = names(c)?;
    let mut name = |a: &str, x: Account| match x.name.trim() {
        "" => known.remove(a).unwrap_or_default(),
        note => note.to_owned(),
    };
    let list = accounts(c)?.into_iter();
    Ok(list
        .map(|(a, x)| (a.clone(), name(&a, x)))
        .collect::<BTreeMap<_, _>>())
}
/// Takes note of the name an account goes by on Polymarket, for as long as the user has
/// given it none.
pub fn learn_name(c: &Connection, address: &str, name: &str) -> Result<()> {
    let list = accounts(c)?;
    let Some(x) = list.get(address) else {
        return Ok(());
    };
    let mut all = names(c)?;
    if name.is_empty() || all.get(address).is_some_and(|n| n == name) {
        return Ok(());
    }
    all.insert(address.to_owned(), name.to_owned());
    db::put(c, NAMES, &all)?;
    save_context(c, address, Some(x))
}
fn all_cash(c: &Connection) -> Result<BTreeMap<String, Amount>> {
    Ok(db::get(c, CASH)?.unwrap_or_default())
}
/// The cash the account with this address was last seen with.
pub fn cash(c: &Connection, address: &str) -> Result<Option<Amount>> {
    Ok(all_cash(c)?.get(address).copied())
}
/// Saves the cash that the accounts have now. One that has risen above `limit` is told of,
/// the first time on a Beijing day, as for the accounts on Predict.
pub fn save_cash(
    c: &Connection,
    found: &BTreeMap<String, Amount>,
    limit: Amount,
    time: i64,
) -> Result<()> {
    let (list, old) = (accounts(c)?, all_cash(c)?);
    let mut next = found.clone();
    next.retain(|a, _| list.contains_key(a));
    if next == old {
        return Ok(());
    }
    db::put(c, CASH, &next)?;
    for (a, n) in &next {
        if *n <= limit || old.get(a).is_some_and(|n| *n > limit) {
            continue;
        }
        let (wallet, day) = (id(a), beijing_day(time));
        let told = format!("cross_day:{wallet}");
        if db::get::<i64>(c, &told)?.is_some_and(|d| d >= day) {
            continue;
        }
        db::put(c, &told, &day)?;
        let who = db::get::<String>(c, &format!("context:{wallet}"))?.unwrap_or_default();
        let body = format!(
            "{who}\n{a}\nPolymarket 账户现金 {} U，持仓另计\n{}\n严格超过 {limit} U\n同一账号每天只提醒第一次超线（北京时间）",
            short(*n),
            profile_url(&wallet)?
        );
        db::emit(
            c,
            &format!("cross:{wallet}:{time}"),
            "余额超线",
            time,
            &body,
        )?;
    }
    Ok(())
}
/// Tells once of an account, on the list since `added`, that has never made a trade. Every
/// account there has two addresses, and the other one is easily taken for it.
pub fn never_traded(c: &Connection, address: &str, added: i64, time: i64) -> Result<bool> {
    let list = accounts(c)?;
    let Some(x) = list.get(address).filter(|x| x.added_ms == added) else {
        return Ok(false);
    };
    let text = format!(
        "{}\n{address}\n在 Polymarket 上查不到它的任何成交，请核对地址。要填的是交易地址，也就是账号主页链接里的那个 0x 地址，不是签名用的钱包地址。地址没错就不用管，它一有成交就会看到",
        label(address, &x.name)
    );
    db::emit(
        c,
        &format!("poly-never:{address}:{added}"),
        DOUBTFUL,
        time,
        &text,
    )
}
/// How messages and reports name the account: its note, or the start of its address. No
/// longer than the names in them are allowed to be.
pub fn label(address: &str, name: &str) -> String {
    let name = clip(name.trim(), 14);
    if name.is_empty() {
        format!("Poly {}…", address.get(..8).unwrap_or(address))
    } else {
        format!("{name}（Poly）")
    }
}
/// The address of a wallet as people are shown it, whichever of the two sites it is on.
pub fn shown(wallet: &str) -> String {
    checksum_address(address_of(wallet).unwrap_or(wallet)).unwrap_or_else(|_| wallet.to_owned())
}
/// What to send to mean this account and no other: its address, or its id where `taken` says
/// that the address by itself means a wallet on Predict.
pub fn typed(wallet: &str, taken: impl Fn(&str) -> bool) -> String {
    match address_of(wallet) {
        Some(a) if taken(a) => format!("{PREFIX}{}", shown(wallet)),
        _ => shown(wallet),
    }
}
/// The public page of the account with this id.
pub fn profile_url(wallet: &str) -> Result<String> {
    let a = address_of(wallet).context("不是 Poly 账号")?;
    Ok(format!(
        "https://polymarket.com/profile/{}",
        checksum_address(a)?
    ))
}
/// The page of a transaction on Polygon.
pub fn transaction_url(tx: &str) -> Result<String> {
    ensure!(hex(tx, 32), "交易哈希格式错误");
    Ok(format!(
        "https://polygonscan.com/tx/{}",
        tx.to_ascii_lowercase()
    ))
}
/// The rounds the accounts are followed in, as people name them.
pub fn rounds(cfg: &Config) -> String {
    format!("BTC {} 分钟场", cfg.seconds / 60)
}
/// Names the list as it stands, so that a change checked against it is saved to no other.
pub fn revision(list: &Accounts) -> Result<String> {
    Ok(crate::protocol::keccak(serde_json::to_string(list)?))
}

/// Accounts pasted as text: addresses, or links to their page on polymarket.com. A line with
/// one address can carry a name. Returns what was read and what could not be.
pub fn parse(text: &str, follow: bool) -> (Vec<Item>, Vec<String>) {
    let mut items: Vec<Item> = vec![];
    let mut bad = vec![];
    for line in text.lines() {
        let words = line
            .split(|ch: char| ch.is_whitespace() || matches!(ch, ',' | '，' | ';' | '；'))
            .filter(|w| !w.is_empty())
            .collect::<Vec<_>>();
        if words.is_empty() {
            continue;
        }
        let (mut found, mut wrong, mut name) = (vec![], vec![], vec![]);
        for w in &words {
            if let Some(a) = extract(w) {
                found.push(a);
            } else if is_address_like(w) {
                wrong.push(clip(w, 64));
            } else {
                name.push(*w);
            }
        }
        if !wrong.is_empty() {
            bad.extend(wrong);
            continue;
        }
        if found.is_empty() {
            bad.push(clip(line.trim(), 64));
            continue;
        }
        let name = if found.len() == 1 {
            clip(&name.join(" "), follow::NAME)
        } else {
            String::new()
        };
        for address in found {
            if items.iter().all(|i| i.address != address) {
                items.push(Item {
                    address,
                    follow,
                    name: name.clone(),
                });
            }
        }
    }
    (items, bad)
}
fn is_address_like(word: &str) -> bool {
    let w = word.to_ascii_lowercase();
    w.starts_with("0x") || w.starts_with(PREFIX) || w.contains("://") || w.contains(".com/")
}
/// Whether the text has a link to polymarket.com, which only this list takes.
pub fn has_link(text: &str) -> bool {
    text.to_ascii_lowercase().contains("polymarket.com/")
}
/// The address in text that can only mean an account on Polymarket: an id of ours, or a link
/// to its page.
pub fn linked(text: &str) -> Option<String> {
    let text = text.trim();
    (is(&text.to_ascii_lowercase()) || has_link(text))
        .then(|| extract(text))
        .flatten()
}
/// The address in a bare address, an id of ours or a link to an account's page.
pub(crate) fn extract(word: &str) -> Option<String> {
    let word = word.trim_matches(|ch: char| "<>()[]（）\"'`".contains(ch));
    let lower = word.to_ascii_lowercase();
    if let Some(a) = lower.strip_prefix(PREFIX) {
        return address(a).ok();
    }
    if lower.starts_with("0x") {
        return address(&lower).ok();
    }
    let rest = lower.strip_prefix("https://")?;
    let (host, path) = rest.split_once('/')?;
    if !matches!(host, "polymarket.com" | "www.polymarket.com") {
        return None;
    }
    let path = path.split(['?', '#']).next().unwrap_or("");
    let parts: Vec<&str> = path.split('/').filter(|s| !s.is_empty()).collect();
    // An account that has chosen no name has its address after the @ as well.
    let a = match parts.as_slice() {
        [.., "profile", a] => a,
        [.., a] => a.strip_prefix('@')?,
        [] => return None,
    };
    address(a).ok()
}

/// A change of the list, worked out against the ledger and not saved.
struct Plan {
    lines: Vec<String>,
    save: Vec<Item>,
    next: Accounts,
    problems: Vec<String>,
    revision: String,
}
/// Why the account with this id cannot be taken off the list now: a position copied from it
/// has to be sold when it sells, and only an account on the list is read.
fn still_needed(c: &Connection, cfg: &Config, wallet: &str, time: i64) -> Result<bool> {
    let held = crate::orders::Portfolio::load(c, cfg, time)?
        .positions
        .values()
        .any(|p| p.leader == wallet && p.qty > crate::units::ZERO);
    if held
        || crate::engine::load_pending_exits(c)?
            .iter()
            .any(|e| e.fill.wallet == wallet)
    {
        return Ok(true);
    }
    let mut q =
        c.prepare_cached("SELECT data FROM intents WHERE status IN ('UNKNOWN','PENDING')")?;
    for row in q.query_map([], |r| r.get::<_, String>(0))? {
        if serde_json::from_str::<crate::orders::Intent>(&row?).is_ok_and(|i| i.leader == wallet) {
            return Ok(true);
        }
    }
    Ok(false)
}
fn plan(c: &Connection, cfg: &Config, items: &[Item], remove: bool, time: i64) -> Result<Plan> {
    let before = accounts(c)?;
    let mut next = before.clone();
    let (mut lines, mut save) = (vec![], vec![]);
    let who = |a: &str, x: &Account| {
        if x.name.trim().is_empty() {
            a.to_owned()
        } else {
            format!("{} {a}", clean(&x.name))
        }
    };
    for i in items {
        let a = &i.address;
        let name = clip(i.name.trim(), follow::NAME);
        if remove {
            match next.get(a) {
                Some(_) if still_needed(c, cfg, &id(a), time)? => lines.push(format!(
                    "不能移除：{a}，还有跟着它买的仓位、订单或排队的卖出没完，等这一场结束再移除"
                )),
                Some(x) => {
                    lines.push(format!("移除：{}", who(a, x)));
                    next.remove(a);
                    save.push(i.clone());
                }
                None => lines.push(format!("不在 Poly 名单里，没有改动：{a}")),
            }
            continue;
        }
        if crate::config::EXCLUDED.contains(&a.as_str()) || is_contract(a) {
            lines.push(format!("不能添加：{a}，这是系统地址或交易所合约，不是账号"));
            continue;
        }
        let state = if i.follow { "跟单" } else { "只观察" };
        match next.get_mut(a) {
            Some(x) => {
                let renamed = !name.is_empty() && x.name != name;
                if x.follow == i.follow && !renamed {
                    lines.push(format!("已经是{state}，没有改动：{}", who(a, x)));
                    continue;
                }
                let moved = x.follow != i.follow;
                x.follow = i.follow;
                if renamed {
                    x.name = name;
                }
                lines.push(if moved {
                    format!("改为{state}：{}", who(a, x))
                } else {
                    format!("改备注：{a}，备注 {}", clean(&x.name))
                });
            }
            None => {
                let x = Account {
                    name,
                    follow: i.follow,
                    added_ms: time,
                };
                lines.push(format!("添加，{state}：{}", who(a, &x)));
                next.insert(a.clone(), x);
            }
        }
        save.push(i.clone());
    }
    let mut problems = vec![];
    if !remove && series(cfg).is_none() {
        problems.push(format!(
            "机器人现在跟的是 {} 分钟一场的市场，Poly 跟单只支持 5 分钟和 15 分钟的",
            cfg.seconds / 60
        ));
    }
    if next.len() > MOST && next.len() > before.len() {
        problems.push(format!(
            "Poly 账号最多 {MOST} 个，保存后会有 {} 个",
            next.len()
        ));
    }
    Ok(Plan {
        lines,
        save,
        revision: revision(&before)?,
        next,
        problems,
    })
}
/// Contracts of Polymarket that hold or move everybody's money.
fn is_contract(a: &str) -> bool {
    CONTRACTS.contains(&a)
}
/// Source: the official npm packages @polymarket/client 0.24.0 and @polymarket/bindings 0.22.0.
const CONTRACTS: [&str; 7] = [
    "0x4bfb41d5b3570defd03c39a9a4d8de6bd8b8982e",
    "0xe111180000d2663c0091e4f400237545b87b996b",
    "0xe2222d279d744050d28e00520010520000310f59",
    "0xe3333700ca9d93003f00f0f71f8515005f6c00aa",
    "0x4d97dcd97ec945f40cf65f87097ace5ea0476045",
    "0x006f54f7f9a22e0000cc2ab60031000000ae9fef",
    "0x12121212006e4cd160d18e3f00711da5c3372600",
];
/// What saving `items` would do to the list: adding or changing them, or with `remove`
/// taking them off it.
pub fn preview(
    c: &Connection,
    cfg: &Config,
    items: &[Item],
    remove: bool,
    time: i64,
) -> Result<Preview> {
    let p = plan(c, cfg, items, remove, time)?;
    Ok(Preview {
        lines: p.lines,
        save: p.save,
        count: p.next.values().filter(|x| x.follow).count(),
        revision: p.revision,
        problems: p.problems,
    })
}
/// Saves a change of the list that was checked against the list named by `revision`. An
/// account that is added counts from now on: a bet it made before is not copied.
pub fn change(
    c: &Connection,
    cfg: &Config,
    items: &[Item],
    remove: bool,
    by: By,
    time: i64,
    revision: &str,
) -> Result<String> {
    let p = plan(c, cfg, items, remove, time)?;
    if p.revision != revision {
        bail!(Refused("Poly 名单刚被改过，请重新发送".into()));
    }
    if let Some(why) = p.problems.first() {
        bail!(Refused(why.clone()));
    }
    if p.save.is_empty() {
        bail!(Refused("没有需要保存的改动".into()));
    }
    let (before, was) = (accounts(c)?, followed(c)?);
    db::put(c, ACCOUNTS, &p.next)?;
    for i in &p.save {
        let (a, now) = (&i.address, p.next.get(&i.address));
        if now.is_none() {
            forget(c, a, before.get(a))?;
        }
        save_context(c, a, now)?;
    }
    // Whom the bot follows from now on and whom no longer, as with an account on Predict.
    let is = followed(c)?;
    if was != is {
        crate::risk::bump_risk_version(c)?;
        let begun = is.difference(&was).cloned().collect::<Vec<_>>();
        let ended = was.difference(&is).cloned().collect::<Vec<_>>();
        crate::net_pos::on_follow_change(c, cfg, &begun, &ended, time)?;
    }
    let mut audit = json!({"by": "web", "remove": remove, "items": p.save, "count": p.next.len()});
    if let By::Telegram(user) = by {
        audit["by"] = json!("telegram");
        audit["user"] = json!(user);
    }
    db::audit(c, "poly_accounts", audit)?;
    let mut text = format!("{}：Poly 名单已修改\n{}", by.text(), p.lines.join("\n"));
    let copied = p.next.values().filter(|x| x.follow).count();
    text.push_str(&format!(
        "\n现在跟单 {copied} 个 Poly 账号，只观察 {} 个",
        p.next.len() - copied
    ));
    if !remove && p.save.iter().any(|i| i.follow) {
        let money = if db::flag(c, "live")? {
            "，用执行钱包的真钱"
        } else {
            ""
        };
        text.push_str(&format!(
            "。它们在 Polymarket 的 {}里下注后，满足跟单条件就在 Predict 同一场买同方向{money}",
            rounds(cfg)
        ));
    }
    db::emit(
        c,
        &format!("poly-accounts:{}", c.last_insert_rowid()),
        CHANGED,
        time,
        &text,
    )?;
    Ok(text)
}
/// What a change of the list means, for the person asked to confirm it. How often the two
/// sites end a round differently was counted once, see docs/validation.md.
pub fn terms(cfg: &Config, live: bool, follow: bool, remove: bool) -> String {
    if remove {
        return "移除后不再看它的成交，它的单独比例和风控也一起清掉。".into();
    }
    if !follow {
        return "只观察的账号不跟单，只提醒首笔下注和余额。".into();
    }
    let money = if live { "用执行钱包的真钱" } else { "" };
    format!(
        "它们在 Polymarket 的 {}下注后，满足跟单条件就{money}在 Predict 同一场买同方向。两边结算规则不同：5 分钟场实测 864 场里 104 场（12%）结果相反，多在涨跌很小时，对方赢了我们也可能输。",
        rounds(cfg)
    )
}
/// The words the alerts about an account start with, as an account of the graph has them.
/// `x` is what the list has of it.
fn save_context(c: &Connection, address: &str, x: Option<&Account>) -> Result<()> {
    let state = match x {
        Some(x) if x.follow => "跟单中",
        Some(_) => "仅观察",
        None => "已移除",
    };
    let note = x.map(|x| x.name.trim()).filter(|n| !n.is_empty());
    let name = match note {
        Some(note) => note.to_owned(),
        None => names(c)?.remove(address).unwrap_or_default(),
    };
    let text = format!("{} · {state}", label(address, &name));
    let key = format!("context:{}", id(address));
    if db::get::<String>(c, &key)?.as_deref() != Some(text.as_str()) {
        db::put(c, &key, &text)?;
    }
    Ok(())
}
/// Takes the settings of a removed account away with it. Its past rounds and orders stay,
/// and so does the name they are shown under.
fn forget(c: &Connection, address: &str, was: Option<&Account>) -> Result<()> {
    if let Some(x) = was.filter(|x| !x.name.trim().is_empty()) {
        let mut all = names(c)?;
        all.insert(address.to_owned(), x.name.clone());
        db::put(c, NAMES, &all)?;
    }
    let mut rules = crate::risk::wallet_rules(c)?;
    if rules.remove(&id(address)).is_some() {
        db::put(c, crate::risk::WALLET_RULES, &rules)?;
        crate::risk::bump_risk_version(c)?;
    }
    crate::net_pos::clear_wallet_tracking_on_delete(c, &id(address))?;
    Ok(())
}
/// The list as a chat shows it.
pub fn text(c: &Connection, cfg: &Config, time: i64) -> Result<String> {
    let list = accounts(c)?;
    let copied = list.values().filter(|x| x.follow).count();
    let mut s = format!(
        "Poly 账号：跟单 {copied} 个，只观察 {} 个（最多 {MOST} 个）",
        list.len() - copied
    );
    if list.is_empty() {
        s.push_str(&format!(
            "\n还没有添加。账号在 Polymarket 的 {}里下注后，在 Predict 同一场买同方向",
            rounds(cfg)
        ));
        return Ok(s);
    }
    let bets = follow::last_bets_at(c, time)?;
    let cash = all_cash(c)?;
    for (a, x) in &list {
        let name = if x.name.trim().is_empty() {
            String::new()
        } else {
            format!(" {}", clean(&x.name))
        };
        let state = if x.follow { "跟单" } else { "只观察" };
        let last = bets
            .get(&id(a))
            .and_then(follow::LastBet::latest)
            .map_or_else(
                || "还没有看到下注".to_owned(),
                |(ms, _)| format!("最近下注 {}", crate::units::format_activity_bjt(time, ms)),
            );
        let cash = cash
            .get(a)
            .map_or_else(String::new, |n| format!(" · 现金 {} U", short(*n)));
        s.push_str(&format!("\n{a}{name} · {state} · {last}{cash}"));
    }
    Ok(s)
}

/// What the full check says of the accounts. None without any.
pub fn check_line(c: &Connection) -> Result<Option<String>> {
    let list = accounts(c)?;
    if list.is_empty() {
        return Ok(None);
    }
    let copied = list.values().filter(|x| x.follow).count();
    Ok(Some(format!(
        "Poly 账号：跟单 {copied} 个，只观察 {} 个",
        list.len() - copied
    )))
}
