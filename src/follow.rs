//! The follow list: the accounts whose entries the bot copies. LIVE_ALLOWLIST configures it in
//! live mode and the watchlist's signal group in paper mode. The web console, and a person on
//! the Telegram allowlist in a private chat with the bot, can add an address as an account,
//! follow an account and stop following one while the bot runs. The list in force is kept in
//! the ledger, so the resident process, the console, Telegram and every command read the same
//! list, and a change applies from the bot's next decision. An exit still follows the account
//! a position was opened after, listed or not.
//!
//! At start, a configured list that differs from the one of the last start applies as a
//! difference: accounts it adds are followed and accounts it drops are not. The console's own
//! changes stay.
//!
//! With automatic following turned on from the console, a new associated account joins the
//! list as soon as the bot confirms it. It is off until turned on. An account that only the
//! gas it was given links joins with a small cap of its own on each order.
use crate::{
    config::{Account, Config, EXCLUDED, Watchlist},
    db,
    monitor::Graph,
    risk::{Refused, WalletRule},
    units::{
        Amount, CLOCK_SKEW_MS, MIN_ACTIVITY_MS, SCALE, address, clip, format_activity_bjt, now,
        short, valid_activity_ts,
    },
};
use anyhow::{Result, bail};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};

/// The list in force. `has` spells this key in its query.
pub const IN_FORCE: &str = "follow";
/// Watched accounts muted by the user: never followed, hidden by default, silent on alerts,
/// while remaining in `Graph.accounts` so automatic cluster discovery keeps tracing normally.
pub const MUTED: &str = "muted_accounts";
/// Watched accounts explicitly deleted by the user from the watch list (`address -> DeletedAccount`).
/// Historical orders, reviews, and alert context stay intact; deleted addresses stop being
/// monitored/followed and are not silently resurrected on restart or auto-discovery unless
/// explicitly restored or re-imported.
pub const DELETED: &str = "deleted_accounts";
/// The notes that people gave accounts in the place of the names these came with, by address.
/// The watchlist puts its own names back whenever it is read, so these go on top of them.
const NOTES: &str = "account_notes";
/// The configured list at the last start.
const CONFIGURED: &str = "follow_config";
/// Whether new associated accounts are followed once confirmed.
const AUTO: &str = "follow_auto";
/// Where versions before the follow list kept the live list. Nothing reads it any more.
const LEGACY: &str = "live_allowlist";
/// The alert kind of a change of whom the bot follows.
pub const CHANGED: &str = "跟单名单已修改";
/// The alert kind of accounts added on the console to watch only.
pub const ADDED: &str = "观察账号已添加";
/// The alert kind of accounts muted or unmuted on the console.
pub const MUTED_ALERT: &str = "屏蔽名单已修改";
/// The alert kind of accounts removed from the watch list on the console.
pub const DELETED_ALERT: &str = "观察账号已删除";
/// The alert kind of deleted accounts restored to watch-only on the console.
pub const RESTORED_ALERT: &str = "观察账号已恢复";
/// Accounts followed at most. A slip of the hand stops here.
pub const MOST: usize = 100;
/// Addresses in one change from the console.
pub const MOST_ITEMS: usize = 50;
/// Characters kept of a name given on the console.
pub const NAME: usize = 32;
/// The group of an account added on the console.
pub const MANUAL: &str = "manual";
/// Why the console cannot change the list yet.
const OLD: &str = "机器人还在用旧版本，改了也不会生效。请先重启换上新版本（实盘：sudo bash live.sh start），再在这里修改";

pub type List = BTreeSet<String>;

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct DeletedAccount {
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub group: String,
    #[serde(default)]
    pub deleted_ms: i64,
}

/// The configured list: LIVE_ALLOWLIST in live mode, the signal group in paper mode. Never
/// our own or a blocked wallet.
pub fn configured(cfg: &Config, w: &Watchlist, live: bool) -> List {
    let list = if live {
        w.live_allowlist.iter().cloned().collect()
    } else {
        w.signals()
    };
    list.into_iter().filter(|a| permitted(cfg, a)).collect()
}
fn permitted(cfg: &Config, a: &str) -> bool {
    !cfg.own.iter().chain(&cfg.blocked).any(|x| x == a)
}
/// The list in force. None before the first start of this version.
pub fn stored(c: &Connection) -> Result<Option<List>> {
    db::get(c, IN_FORCE)
}
/// The list in force, else the configured one.
pub fn list(c: &Connection, cfg: &Config, w: &Watchlist) -> Result<List> {
    match stored(c)? {
        Some(list) => Ok(list),
        None => Ok(configured(cfg, w, db::flag(c, "live")?)),
    }
}
/// Everybody the bot copies: the list in force, and the accounts on Polymarket by the ids
/// they have as traders.
pub fn copied(c: &Connection, cfg: &Config, w: &Watchlist) -> Result<List> {
    let mut all = list(c, cfg, w)?;
    all.extend(crate::poly::followed(c)?);
    Ok(all)
}
/// Whether the list in force has `a`. Read for every decision, so SQLite looks it up in
/// place. None before the first start of this version. An account on Polymarket stands in
/// the list of its own.
pub fn has(c: &Connection, a: &str) -> Result<Option<bool>> {
    if crate::poly::is(a) {
        return Ok(Some(crate::poly::follows(c, a)?));
    }
    Ok(c.prepare_cached(
        "SELECT EXISTS(SELECT 1 FROM json_each(kv.value) AS j WHERE j.value=?1)
             FROM kv WHERE kv.key='follow'",
    )?
    .query_row([a], |r| r.get(0))
    .optional()?)
}
/// Accounts muted by the user. They stay in the cluster graph so automatic association
/// discovery continues normally, but are never followed or alerted on.
pub fn muted(c: &Connection) -> Result<List> {
    Ok(db::get::<List>(c, MUTED)?.unwrap_or_default())
}
/// Fast in-place SQLite lookup for whether `a` is muted.
pub fn is_muted(c: &Connection, a: &str) -> Result<bool> {
    Ok(c.prepare_cached(
        "SELECT EXISTS(SELECT 1 FROM json_each(kv.value) AS j WHERE j.value=?1)
             FROM kv WHERE kv.key='muted_accounts'",
    )?
    .query_row([a], |r| r.get(0))
    .optional()?
    .unwrap_or(false))
}
/// Accounts explicitly deleted from the watch list by the user.
pub fn deleted(c: &Connection) -> Result<BTreeMap<String, DeletedAccount>> {
    Ok(db::get::<BTreeMap<String, DeletedAccount>>(c, DELETED)?.unwrap_or_default())
}
/// Fast lookup for whether `a` was explicitly deleted from the watch list.
pub fn is_deleted(c: &Connection, a: &str) -> Result<bool> {
    Ok(deleted(c)?.contains_key(a))
}
/// Cached Predict existence checks (`predict_exists:{wallet}` -> `true`/`false`).
pub(crate) fn notes(c: &Connection) -> Result<BTreeMap<String, String>> {
    Ok(db::get(c, NOTES)?.unwrap_or_default())
}
/// Gives a watched account another note, by which lists, pages and alerts call it from then
/// on. Takes the revision of the list like every other change of it.
#[allow(clippy::too_many_arguments)]
pub fn rename_checked(
    c: &Connection,
    cfg: &Config,
    w: &Watchlist,
    who: &str,
    note: &str,
    by: By,
    time: i64,
    expected_revision: &str,
) -> Result<String> {
    if !editable(c)? {
        bail!(Refused(OLD.into()));
    }
    let mut g = Graph::load(c, w)?;
    if expected_revision != fingerprint(&list(c, cfg, w)?, &muted(c)?, &g) {
        bail!(Refused(
            "跟单名单刚才已在其他窗口或设备修改，请刷新核对后再改备注".into()
        ));
    }
    let a = address(who.trim())?;
    let new = clip(note.trim(), NAME);
    let Some(account) = g.accounts.get_mut(&a) else {
        bail!(Refused(format!("不在观察账号列表中：{a}")));
    };
    let old = clip(&account.name, NAME);
    if new.is_empty() || new == old {
        bail!(Refused(
            if new.is_empty() {
                "备注不能是空的"
            } else {
                "没有改动"
            }
            .into()
        ));
    }
    account.name = new.clone();
    let mut all = notes(c)?;
    all.insert(a.clone(), new.clone());
    db::put(c, NOTES, &all)?;
    // Alerts call the account by what is saved with the graph.
    g.save(c)?;
    let mut audit = json!({"by": "web", "address": a, "from": old, "to": new});
    if let By::Telegram(user) = by {
        audit["by"] = json!("telegram");
        audit["user"] = json!(user);
    }
    db::audit(c, "rename", audit)?;
    let old = if old.is_empty() { "没有" } else { &old };
    let line = format!("改备注：{old} → {new}");
    let text = format!("{}\n{line}\n{a}", by.text());
    db::emit(c, &alert_id(c), CHANGED, time, &text)?;
    Ok(line)
}
pub(crate) fn predict_statuses(c: &Connection) -> Result<BTreeMap<String, bool>> {
    let mut out = BTreeMap::new();
    let mut q = c.prepare_cached(
        "SELECT substr(key,16), value FROM kv WHERE key>'predict_exists:' AND key<'predict_exists;'",
    )?;
    for row in q.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))? {
        let (wallet, raw) = row?;
        if let Ok(exists) = serde_json::from_str::<bool>(&raw) {
            out.insert(wallet, exists);
        }
    }
    Ok(out)
}
/// Only a resident process of this version reads the list from the ledger. An older one
/// would ignore a change.
pub fn editable(c: &Connection) -> Result<bool> {
    Ok(db::get::<List>(c, CONFIGURED)?.is_some())
}
/// Whether the bot follows the new associated accounts it confirms.
pub fn auto(c: &Connection) -> Result<bool> {
    Ok(db::get::<bool>(c, AUTO)?.unwrap_or(false))
}
/// Turns automatic following on or off from the web console, with an alert and an audit.
pub fn set_auto(c: &Connection, on: bool, time: i64) -> Result<()> {
    set_auto_by(c, on, By::Web, false, time)
}
/// Like `set_auto`, for whoever asked. `emptied` says that the list was emptied in the same
/// change, which is why the switch goes off: left on, the list would fill again by itself.
pub fn set_auto_by(c: &Connection, on: bool, by: By, emptied: bool, time: i64) -> Result<()> {
    if !editable(c)? {
        bail!(Refused(OLD.into()));
    }
    if auto(c)? == on {
        bail!(Refused(
            if on {
                "已经是打开的"
            } else {
                "已经是关闭的"
            }
            .into()
        ));
    }
    db::put(c, AUTO, &on)?;
    let mut audit = json!({"by": "web", "on": on});
    if let By::Telegram(user) = by {
        audit["by"] = json!("telegram");
        audit["user"] = json!(user);
    }
    db::audit(c, "follow_auto", audit)?;
    let from = by.text();
    let text = if on {
        let money = if db::flag(c, "live")? {
            "，满足跟单条件时用执行钱包的真钱下单"
        } else {
            ""
        };
        format!(
            "{from}：新关联账号自动跟单已打开\n机器人核实的新关联账号会自动加入跟单{money}。每加入一个都会提醒，可在 /manage 或控制台“集群”页取消"
        )
    } else if emptied {
        format!(
            "{from}：新关联账号自动跟单已关闭\n清空跟单名单或只留一个账号时一并关闭，新发现的账号只观察。要重新打开，用总控台（/switches）或网页控制台“集群”页"
        )
    } else {
        format!("{from}：新关联账号自动跟单已关闭\n新发现的账号只观察。已经自动加入的账号继续跟单")
    };
    db::emit(c, &alert_id(c), CHANGED, time, &text).map(|_| ())
}
/// The most a wallet spends on one order when it joined the list by itself and nothing but
/// the gas it was given links it. Who paid an address its gas says less than who sent it
/// funds. It is saved as that wallet's own rule, which the user changes like any other.
pub const GAS_TRIAL: Amount = Amount(5 * SCALE);
/// A new associated account the bot has just confirmed. With automatic following on, it joins
/// the list in force. `by_gas` says that gas is part of what links it: such an account
/// joins with `GAS_TRIAL` as its cap on one order, unless it has a rule of its own already,
/// and does not join when the cap cannot be saved. Returns a line for its alert: what was
/// done, or why not.
pub fn discovered(
    c: &Connection,
    cfg: &Config,
    a: &str,
    by_gas: bool,
    time: i64,
) -> Result<Option<String>> {
    if !auto(c)? {
        return Ok(None);
    }
    // An old ledger has no list to add to.
    let Some(mut list) = stored(c)? else {
        return Ok(None);
    };
    if list.contains(a) {
        return Ok(None);
    }
    if is_muted(c, a)? {
        return Ok(Some("该地址已屏蔽，没有自动加入跟单".into()));
    }
    if is_deleted(c, a)? {
        return Ok(Some("该地址已从观察名单删除，没有自动加入跟单".into()));
    }
    // Refuse our own execution wallet, EOA signer owner, exchanges (v1+v2), and excluded addresses.
    if db::get::<String>(c, "executor")?.as_deref() == Some(a)
        || db::get::<String>(c, "signer_owner")?.as_deref() == Some(a)
        || !permitted(cfg, a)
        || crate::config::is_exchange(a)
        || EXCLUDED.contains(&a)
    {
        return Ok(Some(
            "这是本机器人自己的钱包或排除的地址，没有自动加入跟单".into(),
        ));
    }
    if list.len() >= MOST {
        return Ok(Some(format!("跟单账号已满 {MOST} 个，没有自动加入跟单")));
    }
    let mut trial = String::new();
    if by_gas {
        if crate::risk::wallet_rules(c)?.contains_key(a) {
            trial = "。它只有 Gas 关联，按它已有的单钱包风控跟".into();
        } else {
            let rule = WalletRule {
                max_order: Some(GAS_TRIAL),
                ..Default::default()
            };
            // A refusal comes before anything is written, so nothing is left half done.
            match crate::risk::set_wallet_rule(c, a, Some(rule), time) {
                Ok(_) => {}
                Err(e) if e.downcast_ref::<Refused>().is_some() => {
                    return Ok(Some(format!(
                        "它只有 Gas 关联，没能给它设单笔上限 {} U，没有自动加入跟单",
                        short(GAS_TRIAL)
                    )));
                }
                Err(e) => return Err(e),
            }
            trial = format!(
                "。它只有 Gas 关联，先按单笔上限 {} U 试跟，可在 /manage 或控制台“集群”页的单钱包风控里改",
                short(GAS_TRIAL)
            );
        }
    }
    let before = list.clone();
    list.insert(a.to_owned());
    db::put(c, IN_FORCE, &list)?;
    db::audit(
        c,
        "follow",
        json!({"by": "auto", "address": a, "from": before, "to": list, "by_gas": by_gas}),
    )?;
    Ok(Some(format!(
        "已按控制台的设置自动加入跟单，现在跟单 {} 个账号{trial}。不想跟可在 /manage 或控制台“集群”页取消",
        list.len()
    )))
}

/// Result of merging configured follow list with persisted console edits at startup.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StartMerge {
    pub list: List,
    /// Newly configured accounts refused because the `MOST` (100) follow limit is full.
    pub refused: Vec<String>,
}

/// Computes the startup follow list and any newly configured additions refused due to `MOST` (100).
/// Never truncates or pops existing legal followed accounts on restart.
pub fn next_start_detail(c: &Connection, cfg: &Config, configured: &List) -> Result<StartMerge> {
    let muted_set = muted(c)?;
    let deleted_map = deleted(c)?;
    let mut refused = Vec::new();
    let list = match (db::get::<List>(c, CONFIGURED)?, stored(c)?) {
        (Some(last), Some(mut current)) => {
            for a in last.difference(configured) {
                current.remove(a);
            }
            current.retain(|a| {
                permitted(cfg, a) && !muted_set.contains(a) && !deleted_map.contains_key(a)
            });
            for a in configured.difference(&last) {
                if !permitted(cfg, a)
                    || muted_set.contains(a)
                    || deleted_map.contains_key(a)
                    || current.contains(a)
                {
                    continue;
                }
                if current.len() < MOST {
                    current.insert(a.clone());
                } else {
                    refused.push(a.clone());
                }
            }
            current
        }
        _ => {
            let filtered: List = configured
                .iter()
                .filter(|a| {
                    permitted(cfg, a) && !muted_set.contains(*a) && !deleted_map.contains_key(*a)
                })
                .cloned()
                .collect();
            if filtered.len() > MOST {
                bail!(
                    "配置的跟单账号共 {} 个，超过上限 {MOST} 个，请缩减后再启动",
                    filtered.len()
                );
            }
            filtered
        }
    };
    Ok(StartMerge { list, refused })
}

/// The list a start with `configured` puts in force: the configured one on a first start,
/// otherwise the one in force with what the configuration changed since the last start.
pub fn next_start(c: &Connection, cfg: &Config, configured: &List) -> Result<List> {
    Ok(next_start_detail(c, cfg, configured)?.list)
}

/// Inspects `audit` for any historical startup truncation caused by the legacy 50-account bug
/// (`from.len() > MOST_ITEMS && to.len() == MOST_ITEMS`). Read-only for operator review;
/// never auto-enables live copying without explicit user action.
pub fn historical_trimmed_audit(c: &Connection) -> Result<Vec<Value>> {
    let current = stored(c)?.unwrap_or_default();
    let muted_set = muted(c)?;
    let mut q = c.prepare_cached(
        "SELECT time_ms, data FROM audit WHERE kind='follow' ORDER BY id DESC LIMIT 100",
    )?;
    let mut out = Vec::new();
    let mut seen_addrs = BTreeSet::new();
    for row in q.query_map([], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?)))? {
        let (ts, raw) = row?;
        let Ok(v) = serde_json::from_str::<Value>(&raw) else {
            continue;
        };
        if v.get("by").and_then(Value::as_str) != Some("start") {
            continue;
        }
        let (Some(from_arr), Some(to_arr)) = (
            v.get("from").and_then(Value::as_array),
            v.get("to").and_then(Value::as_array),
        ) else {
            continue;
        };
        if from_arr.len() <= MOST_ITEMS || to_arr.len() != MOST_ITEMS {
            continue;
        }
        let to_set: BTreeSet<&str> = to_arr.iter().filter_map(Value::as_str).collect();
        let dropped: Vec<String> = from_arr
            .iter()
            .filter_map(Value::as_str)
            .filter(|a| {
                !to_set.contains(*a)
                    && !current.contains(*a)
                    && !muted_set.contains(*a)
                    && seen_addrs.insert((*a).to_owned())
            })
            .map(str::to_owned)
            .collect();
        if !dropped.is_empty() {
            out.push(json!({
                "time_ms": ts,
                "from_count": from_arr.len(),
                "to_count": to_arr.len(),
                "dropped": dropped,
            }));
        }
    }
    Ok(out)
}

/// At start, puts `next_start` in force. Returns what changed, for an alert.
pub fn adopt(
    c: &Connection,
    cfg: &Config,
    w: &Watchlist,
    configured: &List,
    time: i64,
) -> Result<Option<String>> {
    let old = stored(c)?;
    let merge = next_start_detail(c, cfg, configured)?;
    let new = merge.list;
    db::put(c, IN_FORCE, &new)?;
    db::put(c, CONFIGURED, configured)?;
    c.execute("DELETE FROM kv WHERE key=?", [LEGACY])?;
    let g = Graph::load(c, w)?;
    let mut alert_parts = Vec::new();
    if let Some(ref old) = old.as_ref().filter(|old| **old != new) {
        let lines = new
            .difference(old)
            .map(|a| format!("加入跟单：{}", label(&g, a)))
            .chain(
                old.difference(&new)
                    .map(|a| format!("取消跟单：{}", label(&g, a))),
            )
            .collect::<Vec<_>>();
        alert_parts.push(format!(
            "配置有改动，启动时按改动增减了跟单名单：\n{}\n现在跟单 {} 个账号",
            lines.join("\n"),
            new.len()
        ));
        db::audit(
            c,
            "follow",
            json!({"by": "start", "from": old, "to": new, "refused": merge.refused}),
        )?;
    }
    if !merge.refused.is_empty() {
        let refused_lines = merge
            .refused
            .iter()
            .map(|a| format!("已拒绝超限新增：{}", label(&g, a)))
            .collect::<Vec<_>>();
        alert_parts.push(format!(
            "跟单账号已满 {MOST} 个，以下配置新增项已拒绝（原有跟单名单未裁剪）：\n{}",
            refused_lines.join("\n")
        ));
        db::audit(
            c,
            "follow_cap_refused",
            json!({"by": "start", "limit": MOST, "count": new.len(), "refused": merge.refused}),
        )?;
    }
    if alert_parts.is_empty() {
        return Ok(None);
    }
    let text = alert_parts.join("\n");
    db::emit(c, &alert_id(c), CHANGED, time, &text)?;
    Ok(Some(text))
}

/// Where a change of the list came from, named in its alert and audit.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum By {
    Web,
    /// A private chat with the bot, by this Telegram user.
    Telegram(i64),
}
impl By {
    pub(crate) fn text(self) -> &'static str {
        match self {
            By::Web => "来自网页控制台",
            By::Telegram(_) => "来自 Telegram 私信",
        }
    }
}

/// One address of a change from the web console or Telegram.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Item {
    pub address: String,
    /// Follow it, or watch it only.
    pub follow: bool,
    /// The name of an address that becomes an account. An account keeps its own.
    #[serde(default)]
    pub name: String,
}

/// What an address is before the change.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum State {
    Invalid,
    Account,
    Candidate,
    New,
}
impl State {
    fn key(self) -> &'static str {
        match self {
            State::Invalid => "invalid",
            State::Account => "account",
            State::Candidate => "candidate",
            State::New => "new",
        }
    }
}

/// What a change does to one address.
struct Row {
    address: String,
    name: String,
    group: Option<String>,
    state: State,
    /// Why it is waiting for review, for an address that is.
    reason: Option<String>,
    followed: bool,
    follow: bool,
    refused: Option<String>,
    existing_rule: Option<String>,
}
impl Row {
    fn changes(&self) -> bool {
        self.refused.is_none() && (self.state != State::Account || self.followed != self.follow)
    }
    fn label(&self) -> String {
        if self.name.is_empty() {
            self.address.clone()
        } else {
            format!("{} {}", self.name, self.address)
        }
    }
    /// What saving does, in the words of the alert.
    fn line(&self) -> String {
        let who = self.label();
        let why = self
            .reason
            .as_ref()
            .map(|r| format!("（{r}）"))
            .unwrap_or_default();
        let rule_note = if self.follow && !self.followed {
            self.existing_rule
                .as_ref()
                .map(|r| {
                    format!("（保留原独立配置：{r}；如需恢复全局请在「修改比例/风控」里清除）")
                })
                .unwrap_or_default()
        } else {
            String::new()
        };
        match (self.state, self.followed, self.follow) {
            (State::Invalid, ..) => who,
            (State::Candidate, _, true) => {
                format!("确认为关联账号并加入跟单：{who}{why}{rule_note}")
            }
            (State::Candidate, _, false) => format!("确认为关联账号，只观察：{who}{why}"),
            (State::New, _, true) => format!("新增并加入跟单：{who}{rule_note}"),
            (State::New, _, false) => format!("新增观察：{who}"),
            (State::Account, false, true) => format!("加入跟单：{who}{rule_note}"),
            (State::Account, true, false) => format!("取消跟单，继续观察：{who}"),
            (State::Account, true, true) => format!("已在跟单，没有改动：{who}"),
            (State::Account, false, false) => format!("已在观察，没有改动：{who}"),
        }
    }
    fn json(&self) -> Value {
        json!({
            "address": self.address, "name": self.name, "group": self.group,
            "state": self.state.key(), "reason": self.reason, "followed": self.followed,
            "follow": self.follow, "refused": self.refused, "changes": self.changes(),
            "existing_rule": self.existing_rule,
            "text": self.refused.as_ref().map_or_else(|| self.line(), |why| why.clone()),
        })
    }
}

/// Stable digest of the follow list, muted set, deleted set, watched accounts, and candidates before a change.
/// Rejecting a save when the digest moved prevents two windows or Telegram from silently
/// undoing a concurrent unfollow, mute, or deletion.
fn fingerprint(before: &List, muted_set: &List, g: &Graph) -> String {
    let payload = json!({
        "follow": before,
        "muted": muted_set,
        "deleted": g.deleted_names.keys().collect::<Vec<_>>(),
        "accounts": g.accounts.keys().collect::<Vec<_>>(),
        "candidates": g.candidates.keys().collect::<Vec<_>>(),
    });
    crate::protocol::keccak(payload.to_string())
}

/// Current revision digest of the follow list, muted set, and graph for optimistic concurrency checks.
pub fn revision(c: &Connection, cfg: &Config, w: &Watchlist) -> Result<String> {
    let g = Graph::load(c, w)?;
    let before = list(c, cfg, w)?;
    let muted_set = muted(c)?;
    Ok(fingerprint(&before, &muted_set, &g))
}

/// A change worked out against the ledger, not yet saved.
struct Plan {
    graph: Graph,
    before: List,
    list: List,
    revision: String,
    rows: Vec<Row>,
    /// Reasons that refuse the change as a whole.
    problems: Vec<String>,
}

fn plan(c: &Connection, cfg: &Config, w: &Watchlist, items: &[Item]) -> Result<Plan> {
    let mut graph = Graph::load(c, w)?;
    let before = list(c, cfg, w)?;
    let muted_set = muted(c)?;
    let saved_rules = crate::risk::wallet_rules(c)?;
    let revision = fingerprint(&before, &muted_set, &graph);
    let mut after = before.clone();
    let executor = db::get::<String>(c, "executor")?;
    let signer_owner = db::get::<String>(c, "signer_owner")?;
    let not_accounts = w
        .upstream_only
        .iter()
        .chain(&w.shared_collection_only)
        .chain(&w.peripheral_only)
        .collect::<BTreeSet<_>>();
    let mut seen = BTreeSet::new();
    let mut rows = vec![];
    for item in items {
        let given = clip(item.address.trim(), 64);
        let Ok(a) = address(&given) else {
            rows.push(Row {
                address: given,
                name: String::new(),
                group: None,
                state: State::Invalid,
                reason: None,
                followed: false,
                follow: item.follow,
                refused: Some("地址格式不对：应为 0x 加 40 位十六进制字符".into()),
                existing_rule: None,
            });
            continue;
        };
        let account = graph.accounts.get(&a);
        let state = match (account, graph.candidates.get(&a)) {
            (Some(_), _) => State::Account,
            (None, Some(_)) => State::Candidate,
            (None, None) => State::New,
        };
        let refused = if !seen.insert(a.clone()) {
            Some("这个地址在列表里重复了")
        } else if item.follow && muted_set.contains(&a) {
            Some("该地址已屏蔽，请先取消屏蔽再加入跟单")
        } else if executor.as_ref() == Some(&a)
            || signer_owner.as_ref() == Some(&a)
            || cfg.own.contains(&a)
        {
            Some("这是本机器人自己的钱包")
        } else if cfg.blocked.contains(&a) {
            Some("在 config.json 的排除名单里")
        } else if crate::config::is_exchange(&a) || EXCLUDED.contains(&a.as_str()) {
            Some("这是交易所合约或系统地址，不是交易账号")
        } else if state == State::New && w.funding_and_relay.contains(&a) {
            Some("这是观察名单里的资金或中转地址，资金往来已在监控，不是交易账号")
        } else if state == State::New && not_accounts.contains(&a) {
            Some("观察名单把它标为非交易账号（上游、共用归集或外围地址）")
        } else {
            None
        };
        let existing_rule = saved_rules.get(&a).map(crate::risk::WalletRule::describe);
        let row = Row {
            name: match account {
                Some(x) => clip(&x.name, NAME),
                None => {
                    let trimmed = item.name.trim();
                    if trimmed.is_empty() {
                        graph
                            .deleted_names
                            .get(&a)
                            .map(|s| clip(s, NAME))
                            .unwrap_or_default()
                    } else {
                        clip(trimmed, NAME)
                    }
                }
            },
            group: account.map(|x| clip(&x.group, NAME)),
            state,
            reason: graph.candidates.get(&a).map(|x| clip(&x.reason, 64)),
            followed: before.contains(&a),
            follow: item.follow,
            refused: refused.map(str::to_owned),
            existing_rule,
            address: a,
        };
        if row.refused.is_none() {
            if row.follow {
                after.insert(row.address.clone());
            } else {
                after.remove(&row.address);
            }
            if row.state != State::Account {
                let a = row.address.clone();
                graph.deleted_names.remove(&a);
                if let Some(candidate) = graph.candidates.remove(&a) {
                    graph.paths.insert(a.clone(), candidate.path);
                }
                let restored_group = w
                    .accounts
                    .iter()
                    .find(|x| x.address == a)
                    .map(|x| x.group.clone())
                    .unwrap_or_else(|| MANUAL.into());
                graph.accounts.insert(
                    a.clone(),
                    Account {
                        name: row.name.clone(),
                        address: a,
                        group: restored_group,
                        paper_signal: false,
                    },
                );
            }
        }
        rows.push(row);
    }
    let mut problems = vec![];
    if after.len() > MOST && after.len() > before.len() {
        problems.push(format!(
            "跟单账号最多 {MOST} 个，这次改完会有 {} 个",
            after.len()
        ));
    }
    Ok(Plan {
        graph,
        before,
        list: after,
        revision,
        rows,
        problems,
    })
}

/// What saving `items` would do, address by address, without saving.
pub fn check(c: &Connection, cfg: &Config, w: &Watchlist, items: &[Item]) -> Result<Value> {
    let p = plan(c, cfg, w, items)?;
    Ok(json!({
        "rows": p.rows.iter().map(Row::json).collect::<Vec<_>>(),
        "problems": p.problems,
        "count": p.list.len(),
        "before": p.before.len(),
        "live": db::flag(c, "live")?,
        "editable": editable(c)?,
        "revision": p.revision,
    }))
}

/// A change from the web console or Telegram. Every address is checked first and the change
/// is refused as a whole if one cannot be saved. An address that is not an account yet becomes
/// one, a pending one with its funding path. Alerts and audits the change in the same
/// transaction and returns one line per address that changed.
pub fn change(
    c: &Connection,
    cfg: &Config,
    w: &Watchlist,
    items: &[Item],
    by: By,
    time: i64,
) -> Result<Vec<String>> {
    apply_change(c, cfg, w, items, by, time, None)
}

/// Like `change`, strictly requiring a matching non-empty `expected_revision` inside the same
/// write transaction so stale or unversioned requests (e.g. an older console tab) cannot silently
/// overwrite concurrent edits.
pub fn change_checked(
    c: &Connection,
    cfg: &Config,
    w: &Watchlist,
    items: &[Item],
    by: By,
    time: i64,
    expected_revision: &str,
) -> Result<Vec<String>> {
    apply_change(c, cfg, w, items, by, time, Some(expected_revision))
}

fn apply_change(
    c: &Connection,
    cfg: &Config,
    w: &Watchlist,
    items: &[Item],
    by: By,
    time: i64,
    expected_revision: Option<&str>,
) -> Result<Vec<String>> {
    if !editable(c)? {
        bail!(Refused(OLD.into()));
    }
    let p = plan(c, cfg, w, items)?;
    if let Some(exp) = expected_revision {
        if exp.trim().is_empty() {
            bail!(Refused(
                "请求缺少跟单名单版本号（可能是旧版页面），请刷新页面核对后再保存".into()
            ));
        }
        if exp != p.revision {
            bail!(Refused(
                "跟单名单刚才已在其他窗口或设备修改，请刷新核对后再保存".into()
            ));
        }
    }
    let refusals = p
        .rows
        .iter()
        .filter_map(|r| {
            r.refused
                .as_ref()
                .map(|why| format!("{}：{why}", r.address))
        })
        .chain(p.problems.iter().cloned())
        .collect::<Vec<_>>();
    if !refusals.is_empty() {
        bail!(Refused(refusals.join("；")));
    }
    let changed = p.rows.iter().filter(|r| r.changes()).collect::<Vec<_>>();
    if changed.is_empty() {
        bail!(Refused("没有改动".into()));
    }
    // The list first: saving the graph names each account's part in its alert context.
    db::put(c, IN_FORCE, &p.list)?;
    let mut del_map = deleted(c)?;
    let mut del_changed = false;
    for r in &changed {
        if r.state != State::Account && del_map.remove(&r.address).is_some() {
            del_changed = true;
        }
    }
    if del_changed {
        if del_map.is_empty() {
            c.execute("DELETE FROM kv WHERE key=?", [DELETED])?;
        } else {
            db::put(c, DELETED, &del_map)?;
        }
    }
    // An account that comes back with another name does not keep the note of its first time.
    // One of the file is called by the file with every start, so its new name is a note.
    let mut named = notes(c)?;
    let before = named.clone();
    let of_file = |a: &str| w.accounts.iter().find(|x| x.address == a);
    for r in changed.iter().filter(|r| r.state != State::Account) {
        let other = of_file(&r.address).is_some_and(|x| clip(&x.name, NAME) != r.name);
        if r.name.is_empty() {
            named.remove(&r.address);
        } else if other || named.contains_key(&r.address) {
            named.insert(r.address.clone(), r.name.clone());
        }
    }
    if named != before {
        db::put(c, NOTES, &named)?;
    }
    crate::risk::bump_risk_version(c)?;
    p.graph.save(c)?;
    let (mut begun, mut ended) = (vec![], vec![]);
    for r in &changed {
        if r.follow && !r.followed {
            let _ = crate::tier::wake_wallet(c, &r.address, "新增跟单授权", "follow", time, false)?;
            begun.push(r.address.clone());
        } else if r.followed && !r.follow {
            ended.push(r.address.clone());
        }
    }
    crate::net_pos::on_follow_change(c, cfg, &begun, &ended, time)?;
    let lines = changed.iter().map(|r| r.line()).collect::<Vec<_>>();
    let mut audit = json!({"by": "web", "items": items, "from": p.before, "to": p.list});
    if let By::Telegram(user) = by {
        audit["by"] = json!("telegram");
        audit["user"] = json!(user);
    }
    db::audit(c, "follow", audit)?;
    let follows = changed.iter().any(|r| r.followed != r.follow);
    let mut text = format!("{}，下一笔决策起生效\n{}", by.text(), lines.join("\n"));
    if follows {
        text.push_str(&format!("\n现在跟单 {} 个账号", p.list.len()));
    }
    if changed.iter().any(|r| r.followed && !r.follow) {
        text.push_str("\n取消跟单的账号不再开新仓，已有持仓仍跟随它减仓");
    }
    if changed.iter().any(|r| r.state != State::Account) {
        text.push_str("\n新加的账号一般 15 秒内开始实时跟踪");
    }
    let kind = if follows { CHANGED } else { ADDED };
    db::emit(c, &alert_id(c), kind, time, &text)?;
    Ok(lines)
}

/// Mutes or unmutes one or more watched accounts with optimistic concurrency verification.
/// Muting removes an account from the follow list, hides it by default, and silences its
/// alerts, while keeping it in `Graph.accounts` so automatic cluster discovery continues
/// tracing its USDT transfers normally. Unmuting restores it as watch-only.
#[allow(clippy::too_many_arguments)]
pub fn set_muted_checked(
    c: &Connection,
    cfg: &Config,
    w: &Watchlist,
    addresses: &[String],
    mute: bool,
    by: By,
    time: i64,
    expected_revision: &str,
) -> Result<Vec<String>> {
    if !editable(c)? {
        bail!(Refused(OLD.into()));
    }
    if addresses.is_empty() || addresses.len() > MOST {
        bail!(Refused(format!("一次最多处理 1 到 {MOST} 个地址")));
    }
    let g = Graph::load(c, w)?;
    let before_follow = list(c, cfg, w)?;
    let before_muted = muted(c)?;
    let rev = fingerprint(&before_follow, &before_muted, &g);
    if expected_revision.trim().is_empty() {
        bail!(Refused(
            "请求缺少跟单名单版本号（可能是旧版页面），请刷新页面核对后再操作".into()
        ));
    }
    if expected_revision != rev {
        bail!(Refused(
            "跟单名单刚才已在其他窗口或设备修改，请刷新核对后再操作".into()
        ));
    }
    let mut normalized = Vec::with_capacity(addresses.len());
    let mut seen = BTreeSet::new();
    for raw in addresses {
        let Ok(a) = address(raw.trim()) else {
            bail!(Refused(format!(
                "地址格式不对：{}（应为 0x 加 40 位十六进制字符）",
                clip(raw.trim(), 64)
            )));
        };
        if !g.accounts.contains_key(&a) {
            bail!(Refused(format!("不在观察账号列表中：{a}")));
        }
        if seen.insert(a.clone()) {
            normalized.push(a);
        }
    }
    let mut after_muted = before_muted.clone();
    let mut after_follow = before_follow.clone();
    let mut changed = Vec::new();
    let mut unfollowed = Vec::new();
    for a in normalized {
        if mute {
            if after_muted.insert(a.clone()) {
                let dropped = after_follow.remove(&a);
                if dropped {
                    unfollowed.push(a.clone());
                }
                changed.push((a, dropped));
            }
        } else if after_muted.remove(&a) {
            changed.push((a, false));
        }
    }
    if changed.is_empty() {
        bail!(Refused("没有改动".into()));
    }
    db::put(c, MUTED, &after_muted)?;
    if after_follow != before_follow {
        db::put(c, IN_FORCE, &after_follow)?;
    }
    crate::risk::bump_risk_version(c)?;
    if mute {
        for (a, _) in &changed {
            let _ = crate::net_pos::clear_wallet_gaps(c, a, "账号已屏蔽，清空待补齐漏单", time)?;
            let _ = crate::net_pos::revoke_unused_takeovers(
                c,
                Some(std::slice::from_ref(a)),
                false,
                "账号已屏蔽，撤销未开仓手动接管",
                time,
            )?;
        }
    }
    // Refresh materialized `context:{a}` labels (followed / watch-only / muted).
    g.save(c)?;
    let lines: Vec<String> = changed
        .iter()
        .map(|(a, dropped)| {
            let who = label(&g, a);
            if mute {
                if *dropped {
                    format!("已屏蔽并取消跟单：{who}")
                } else {
                    format!("已屏蔽：{who}")
                }
            } else {
                format!("已取消屏蔽（恢复为仅观察）：{who}")
            }
        })
        .collect();
    let mut audit = json!({
        "by": "web",
        "mute": mute,
        "addresses": changed.iter().map(|(a, _)| a).collect::<Vec<_>>(),
        "unfollowed": unfollowed,
        "muted_count": after_muted.len(),
        "follow_count": after_follow.len(),
    });
    if let By::Telegram(user) = by {
        audit["by"] = json!("telegram");
        audit["user"] = json!(user);
    }
    db::audit(c, "mute", audit)?;
    let mut text = format!("{}，立即生效\n{}", by.text(), lines.join("\n"));
    if mute {
        if !unfollowed.is_empty() {
            text.push_str(&format!(
                "\n现在跟单 {} 个账号（已取消跟单的账号不再开新仓，已有持仓仍跟随它减仓）",
                after_follow.len()
            ));
        }
        text.push_str(
            "\n已屏蔽账号默认隐藏且不发余额/观察提醒；自动关联地址仍正常查询，随时可在 /manage 或控制台取消屏蔽",
        );
    } else {
        text.push_str("\n取消屏蔽后默认恢复为“仅观察”，如需跟单请在 /manage 或控制台手动开启");
    }
    db::emit(c, &alert_id(c), MUTED_ALERT, time, &text)?;
    Ok(lines)
}

/// Removes one or more accounts from the active watch/follow graph with optimistic concurrency
/// checks and P0 position/order safety guards. Refuses to delete any wallet that currently has
/// an open strategy position, an unresolved order, or a queued pending exit. Historical orders,
/// decisions, reviews, and archived display names are preserved intact; deleted wallets can be
/// restored anytime via `restore_deleted_checked` or by re-importing the address.
#[allow(clippy::too_many_arguments)]
pub fn delete_accounts_checked(
    c: &Connection,
    cfg: &Config,
    w: &Watchlist,
    addresses: &[String],
    by: By,
    time: i64,
    expected_revision: &str,
) -> Result<Vec<String>> {
    delete_accounts_checked_with_rules(c, cfg, w, addresses, by, time, expected_revision, None)
}

/// Like [`delete_accounts_checked`], also enforcing `expected_rules_revision` whenever supplied OR
/// whenever any deleted account has an independent `WalletRule`, clearing stale `net_track:*` /
/// `ord_track:*` state, and auditing wiped per-wallet rules (A07, B08).
#[allow(clippy::too_many_arguments)]
pub fn delete_accounts_checked_with_rules(
    c: &Connection,
    cfg: &Config,
    w: &Watchlist,
    addresses: &[String],
    by: By,
    time: i64,
    expected_revision: &str,
    expected_rules_revision: Option<&str>,
) -> Result<Vec<String>> {
    if !editable(c)? {
        bail!(Refused(OLD.into()));
    }
    if addresses.is_empty() || addresses.len() > MOST {
        bail!(Refused(format!("一次最多删除 1 到 {MOST} 个地址")));
    }
    let mut g = Graph::load(c, w)?;
    let before_follow = list(c, cfg, w)?;
    let before_muted = muted(c)?;
    let rev = fingerprint(&before_follow, &before_muted, &g);
    if expected_revision.trim().is_empty() {
        bail!(Refused(
            "请求缺少跟单名单版本号（可能是旧版页面），请刷新页面核对后再删除".into()
        ));
    }
    if expected_revision != rev {
        bail!(Refused(
            "跟单名单刚才已在其他窗口或设备修改，请刷新核对后再删除".into()
        ));
    }
    let mut normalized = Vec::with_capacity(addresses.len());
    let mut seen = BTreeSet::new();
    for raw in addresses {
        let Ok(a) = address(raw.trim()) else {
            bail!(Refused(format!(
                "地址格式不对：{}（应为 0x 加 40 位十六进制字符）",
                clip(raw.trim(), 64)
            )));
        };
        if !g.accounts.contains_key(&a) {
            bail!(Refused(format!("不在观察账号列表中：{a}")));
        }
        if seen.insert(a.clone()) {
            normalized.push(a);
        }
    }
    // B08: Check `wallet_rules_revision` when supplied OR whenever any deleted wallet owns an
    // independent rule so concurrent per-wallet rule edits are never silently wiped by delete.
    let mut rules = crate::risk::wallet_rules(c)?;
    let has_any_rule = normalized.iter().any(|a| rules.contains_key(a));
    if expected_rules_revision.is_some() || has_any_rule {
        let current_rules_rev = crate::risk::wallet_rules_hash(&rules)?;
        match expected_rules_revision.map(str::trim) {
            None | Some("") => {
                bail!(Refused(
                    "待删除账号包含独立风控/跟单比例规则，请求缺少单钱包风控版本号，请刷新页面核对后再删除"
                        .into()
                ));
            }
            Some(exp_r) if exp_r != current_rules_rev => {
                bail!(Refused(
                    "单钱包风控/独立比例刚才已在其他窗口修改，请刷新核对后再删除".into()
                ));
            }
            Some(_) => {}
        }
    }
    // P0 safety guards: NEVER delete a wallet that still owns an open strategy position,
    // an unresolved order, or a queued pending exit.
    let pf = crate::orders::Portfolio::load(c, cfg, time)?;
    let open_pos_leaders: BTreeSet<String> = pf
        .positions
        .values()
        .filter(|p| p.qty > crate::units::ZERO)
        .map(|p| p.leader.clone())
        .collect();
    let mut open_intent_leaders = BTreeSet::new();
    {
        let mut q =
            c.prepare_cached("SELECT data FROM intents WHERE status IN ('UNKNOWN','PENDING')")?;
        for row in q.query_map([], |r| r.get::<_, String>(0))? {
            if let Ok(intent) = serde_json::from_str::<crate::orders::Intent>(&row?) {
                open_intent_leaders.insert(intent.leader);
            }
        }
    }
    let pending_exit_leaders: BTreeSet<String> = crate::engine::load_pending_exits(c)?
        .into_iter()
        .map(|e| e.fill.wallet)
        .collect();
    for a in &normalized {
        let who = label(&g, a);
        if open_pos_leaders.contains(a) {
            bail!(Refused(format!(
                "{who} 当前仍有未平仓策略持仓，请等待平仓或结算后再删除"
            )));
        }
        if open_intent_leaders.contains(a) {
            bail!(Refused(format!(
                "{who} 当前有未完成订单，请等订单确认完结后再删除"
            )));
        }
        if pending_exit_leaders.contains(a) {
            bail!(Refused(format!(
                "{who} 当前有排队待执行的退出单，请等退出完成后再删除"
            )));
        }
    }
    let mut after_follow = before_follow.clone();
    let mut after_muted = before_muted.clone();
    let mut after_deleted = deleted(c)?;
    let mut rules_changed = false;
    let mut wiped_rules = BTreeMap::<String, String>::new();
    let mut removed_lines = Vec::with_capacity(normalized.len());
    let mut unfollowed = Vec::new();
    for a in &normalized {
        let who = label(&g, a);
        let acc = g.accounts.remove(a).expect("checked above");
        g.balances.remove(a);
        g.paths.remove(a);
        g.candidates.remove(a);
        let clean_name = crate::units::clean(&acc.name);
        g.deleted_names.insert(a.clone(), clean_name.clone());
        after_deleted.insert(
            a.clone(),
            DeletedAccount {
                name: clean_name,
                group: acc.group,
                deleted_ms: time,
            },
        );
        let dropped = after_follow.remove(a);
        if dropped {
            unfollowed.push(a.clone());
        }
        after_muted.remove(a);
        let rule_note = if let Some(old_rule) = rules.remove(a) {
            rules_changed = true;
            let desc = old_rule.describe();
            wiped_rules.insert(a.clone(), desc.clone());
            format!("（已同步清除独立规则：{desc}）")
        } else {
            String::new()
        };
        // A07 + B08: Clear active unsettled net_track/ord_track/gaps/takeover state for deleted wallet.
        let _ = crate::net_pos::clear_wallet_tracking_on_delete(c, a)?;
        c.execute("DELETE FROM kv WHERE key=?", [format!("wallet_mon:{a}")])?;
        // Restored or imported again, it is tracked from then: the chain side has none of
        // the fills it makes while deleted, and REST lists them all.
        c.execute(
            "DELETE FROM kv WHERE key=?",
            [format!("{}{a}", crate::monitor::TRACKED)],
        )?;
        if dropped {
            removed_lines.push(format!("已删除并取消跟单：{who}{rule_note}"));
        } else {
            removed_lines.push(format!("已删除观察账号：{who}{rule_note}"));
        }
    }
    db::put(c, DELETED, &after_deleted)?;
    if after_follow != before_follow {
        db::put(c, IN_FORCE, &after_follow)?;
    }
    if after_muted != before_muted {
        db::put(c, MUTED, &after_muted)?;
    }
    if rules_changed {
        db::put(c, "wallet_rules", &rules)?;
    }
    crate::risk::bump_risk_version(c)?;
    g.save(c)?;
    let mut audit = json!({
        "by": "web",
        "addresses": normalized,
        "unfollowed": unfollowed,
        "wiped_rules": wiped_rules,
        "deleted_count": after_deleted.len(),
        "follow_count": after_follow.len(),
    });
    if let By::Telegram(user) = by {
        audit["by"] = json!("telegram");
        audit["user"] = json!(user);
    }
    db::audit(c, "delete_account", audit)?;
    let mut text = format!("{}，立即生效\n{}", by.text(), removed_lines.join("\n"));
    if !unfollowed.is_empty() {
        text.push_str(&format!("\n现在跟单 {} 个账号", after_follow.len()));
    }
    if !wiped_rules.is_empty() {
        text.push_str(&format!(
            "\n已清除 {} 个账号的独立比例/风控规则（如需恢复请重新配置）",
            wiped_rules.len()
        ));
    }
    text.push_str("\n历史订单、复盘与盈亏记录均保留不受影响；如需重新跟踪，可在 /deleted 或控制台“已删除”列表一键恢复，或重新导入地址");
    db::emit(c, &alert_id(c), DELETED_ALERT, time, &text)?;
    Ok(removed_lines)
}

/// Restores one or more previously deleted accounts back into `Graph.accounts` as watch-only
/// (never auto-following). Requires a matching `expected_revision`.
#[allow(clippy::too_many_arguments)]
pub fn restore_deleted_checked(
    c: &Connection,
    cfg: &Config,
    w: &Watchlist,
    addresses: &[String],
    by: By,
    time: i64,
    expected_revision: &str,
) -> Result<Vec<String>> {
    if !editable(c)? {
        bail!(Refused(OLD.into()));
    }
    if addresses.is_empty() || addresses.len() > MOST {
        bail!(Refused(format!("一次最多恢复 1 到 {MOST} 个地址")));
    }
    let mut g = Graph::load(c, w)?;
    let before_follow = list(c, cfg, w)?;
    let before_muted = muted(c)?;
    let rev = fingerprint(&before_follow, &before_muted, &g);
    if expected_revision.trim().is_empty() {
        bail!(Refused(
            "请求缺少跟单名单版本号（可能是旧版页面），请刷新页面核对后再恢复".into()
        ));
    }
    if expected_revision != rev {
        bail!(Refused(
            "跟单名单刚才已在其他窗口或设备修改，请刷新核对后再恢复".into()
        ));
    }
    let mut del_map = deleted(c)?;
    let mut normalized = Vec::with_capacity(addresses.len());
    let mut seen = BTreeSet::new();
    for raw in addresses {
        let Ok(a) = address(raw.trim()) else {
            bail!(Refused(format!(
                "地址格式不对：{}（应为 0x 加 40 位十六进制字符）",
                clip(raw.trim(), 64)
            )));
        };
        if !del_map.contains_key(&a) {
            bail!(Refused(format!("不在已删除列表中：{a}")));
        }
        if seen.insert(a.clone()) {
            normalized.push(a);
        }
    }
    let named = notes(c)?;
    let mut lines = Vec::with_capacity(normalized.len());
    for a in &normalized {
        let meta = del_map.remove(a).expect("checked above");
        g.deleted_names.remove(a);
        let mut restored = w
            .accounts
            .iter()
            .find(|x| x.address == *a)
            .cloned()
            .unwrap_or_else(|| Account {
                name: meta.name.clone(),
                address: a.clone(),
                group: if meta.group.trim().is_empty() {
                    MANUAL.into()
                } else {
                    meta.group.clone()
                },
                paper_signal: false,
            });
        if let Some(note) = named.get(a) {
            restored.name.clone_from(note);
        }
        let who = if restored.name.trim().is_empty() {
            a.clone()
        } else {
            format!("{} ({a})", clip(&restored.name, NAME))
        };
        g.accounts.insert(a.clone(), restored);
        lines.push(format!("已恢复为仅观察：{who}"));
    }
    if del_map.is_empty() {
        c.execute("DELETE FROM kv WHERE key=?", [DELETED])?;
    } else {
        db::put(c, DELETED, &del_map)?;
    }
    crate::risk::bump_risk_version(c)?;
    g.save(c)?;
    let mut audit = json!({
        "by": "web",
        "addresses": normalized,
        "deleted_count": del_map.len(),
    });
    if let By::Telegram(user) = by {
        audit["by"] = json!("telegram");
        audit["user"] = json!(user);
    }
    db::audit(c, "restore_account", audit)?;
    let text = format!(
        "{}，立即生效\n{}\n恢复后默认为“仅观察”，不会自动开启跟单；如需跟单请在 /manage 或控制台手动开启",
        by.text(),
        lines.join("\n")
    );
    db::emit(c, &alert_id(c), RESTORED_ALERT, time, &text)?;
    Ok(lines)
}

/// Addresses pasted as text, read as the console's import reads them: one or more on a line,
/// and a line with one address can carry a name after it. Every word that starts with 0x must
/// Parses pasted addresses (bare `0x...` or strict Predict.fun / BscScan wallet URLs).
/// Every `0x` word or URL token must yield a valid 20-byte wallet address; transaction URLs,
/// hashes, and untrusted domains are rejected into `bad`.
pub fn parse(text: &str, follow: bool) -> (Vec<Item>, Vec<String>) {
    let looks_addr_or_url = |w: &str| {
        w.get(..2).is_some_and(|p| p.eq_ignore_ascii_case("0x"))
            || w.contains("://")
            || w.to_ascii_lowercase().starts_with("predict.fun/")
            || w.to_ascii_lowercase().starts_with("bscscan.com/")
    };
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
        let mut found = vec![];
        let mut wrong = vec![];
        let mut name_words = vec![];
        for w in &words {
            if let Some(a) = crate::units::extract_wallet_address(w) {
                found.push(a);
            } else if looks_addr_or_url(w) {
                wrong.push(clip(w, 64));
            } else {
                name_words.push(*w);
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
            clip(&name_words.join(" "), NAME)
        } else {
            String::new()
        };
        for a in found {
            if items.iter().all(|i| i.address != a) {
                items.push(Item {
                    address: a,
                    follow,
                    name: name.clone(),
                });
            }
        }
    }
    (items, bad)
}

/// A change asked for in a Telegram chat, worked out against the ledger and not saved.
pub struct Preview {
    /// One line per address: what saving does to it, or why it cannot be saved.
    pub lines: Vec<String>,
    /// What a confirmation saves: the addresses that change something and can be saved.
    pub save: Vec<Item>,
    /// Accounts followed once it is saved.
    pub count: usize,
    /// Follow-list revision when checked, verified again on confirmation.
    pub revision: String,
    /// Why nothing can be saved, such as a list that would grow past the most.
    pub problems: Vec<String>,
}
/// What saving `items` would do. With `unfollow`, an address that is not followed now is left
/// alone instead of being added to watch.
pub fn preview(
    c: &Connection,
    cfg: &Config,
    w: &Watchlist,
    items: &[Item],
    unfollow: bool,
) -> Result<Preview> {
    let followed = list(c, cfg, w)?;
    let (skipped, asked): (Vec<&Item>, Vec<&Item>) = items
        .iter()
        .partition(|i| unfollow && !followed.contains(&i.address));
    let asked = asked.into_iter().cloned().collect::<Vec<_>>();
    let p = plan(c, cfg, w, &asked)?;
    let mut rows = p.rows.iter().zip(&asked);
    let mut lines = vec![];
    let mut save = vec![];
    for i in items {
        if skipped.iter().any(|s| s.address == i.address) {
            lines.push(format!(
                "不在跟单名单里，没有改动：{}",
                label(&p.graph, &i.address)
            ));
            continue;
        }
        let Some((row, item)) = rows.next() else {
            break;
        };
        match &row.refused {
            Some(why) => lines.push(format!("不能加入：{}，{why}", row.address)),
            None => {
                lines.push(row.line());
                if row.changes() {
                    save.push(item.clone());
                }
            }
        }
    }
    let mut problems = p.problems;
    if !editable(c)? {
        problems.insert(0, OLD.into());
    }
    Ok(Preview {
        lines,
        save,
        count: p.list.len(),
        revision: p.revision,
        problems,
    })
}

/// The addresses of `items` a change can save, those it does not refuse, each with the name
/// it has then. An account keeps its own, whatever was written after the address.
pub fn savable(
    c: &Connection,
    cfg: &Config,
    w: &Watchlist,
    items: &[Item],
) -> Result<BTreeMap<String, String>> {
    Ok(plan(c, cfg, w, items)?
        .rows
        .into_iter()
        .filter(|r| r.refused.is_none())
        .map(|r| (r.address, r.name))
        .collect())
}

/// The list emptied at once, worked out against the ledger and not saved.
pub struct Emptied {
    /// What saving does to the one address that is kept, or why it cannot be. None without one.
    pub kept: Option<String>,
    /// That address as the ledger spells it, where it can be followed, and the name it has
    /// then.
    pub kept_address: Option<(String, String)>,
    /// The accounts taken off the list, one entry each. They stay watched.
    pub off: Vec<String>,
    /// Accounts that cannot be taken off it, each with the reason.
    pub stay: Vec<String>,
    /// What a confirmation saves.
    pub save: Vec<Item>,
    /// Accounts followed once it is saved.
    pub count: usize,
    /// Follow-list revision when checked, verified again on confirmation.
    pub revision: String,
    /// Why nothing can be saved.
    pub problems: Vec<String>,
}
/// What taking everybody off the list would do. With `keep`, that address is followed alone
/// afterwards, whether it is on the list now or not. An account taken off stays watched, as
/// after an unfollow, so its own ratio and limits wait for the day it is followed again.
pub fn preview_emptied(
    c: &Connection,
    cfg: &Config,
    w: &Watchlist,
    keep: Option<&Item>,
) -> Result<Emptied> {
    let alone = keep.and_then(|i| address(i.address.trim()).ok());
    let mut items = list(c, cfg, w)?
        .into_iter()
        .filter(|a| Some(a) != alone.as_ref())
        .map(|address| Item {
            address,
            follow: false,
            name: String::new(),
        })
        .collect::<Vec<_>>();
    let others = items.len();
    if let Some(i) = keep {
        items.push(Item {
            follow: true,
            ..i.clone()
        });
    }
    let p = plan(c, cfg, w, &items)?;
    let (mut kept, mut kept_address) = (None, None);
    let (mut off, mut stay, mut save) = (vec![], vec![], vec![]);
    let mut problems = p.problems;
    for (n, (row, item)) in p.rows.iter().zip(&items).enumerate() {
        match (&row.refused, n < others) {
            (Some(why), true) => stay.push(format!("{}，{why}", row.label())),
            (Some(why), false) => {
                kept = Some(format!("不能加入：{}，{why}", row.address));
                // The others stay followed when the one to keep cannot be.
                problems.push("要留下的地址不能加入跟单".into());
            }
            (None, others_row) => {
                if others_row {
                    off.push(row.label());
                } else {
                    kept = Some(row.line());
                    kept_address = Some((row.address.clone(), row.name.clone()));
                }
                if row.changes() {
                    save.push(item.clone());
                }
            }
        }
    }
    if !editable(c)? {
        problems.insert(0, OLD.into());
    }
    Ok(Emptied {
        kept,
        kept_address,
        off,
        stay,
        save,
        count: p.list.len(),
        revision: p.revision,
        problems,
    })
}

/// How to change the list from Telegram.
pub const HOW: &str = "加入跟单：点“添加跟单”或发送 /follow，在弹出的回复框里发地址
只观察：发送 /watch，取消跟单：发送 /unfollow，同样直接回复地址
也可以把地址写在指令后面一次发完，例如 /follow 地址 备注。行末加上比例（/follow 地址 备注 5%）同时设它的单独比例
清空名单：点“清空跟单”或发送 /clear，全部账号改为只观察
只跟一个：发送 /only 地址 5%，其余账号全部取消跟单，只跟它，并把它的比例设为 5%
一行一个地址，备注可以不写，一次最多 50 个。机器人先核对，60 秒内点确认才保存。只能在和机器人的私信里修改，网页控制台的“集群”页也能改。";

/// Writes an activity timestamp to `kv` when valid and either newer than the stored value or
/// replacing a corrupted/out-of-range stored timestamp (self-healing A07).
pub fn record_activity_ts(c: &Connection, key: &str, ts: i64, now_ms: i64) -> Result<bool> {
    if !valid_activity_ts(ts, now_ms) {
        return Ok(false);
    }
    let prev = db::get::<i64>(c, key).ok().flatten();
    if prev.is_some_and(|old| valid_activity_ts(old, now_ms) && ts <= old) {
        return Ok(false);
    }
    db::put(c, key, &ts)?;
    Ok(true)
}

/// Per-wallet signer REST query status persisted under `activity_status:{addr}` so Web and
/// Telegram clearly distinguish never-checked, confirmed-empty, partial-failure, and failure.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct WalletActivityStatus {
    pub last_checked_ms: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_ok_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub v1_ok: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub v2_ok: Option<bool>,
    #[serde(default)]
    pub consecutive_failures: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
}

/// Loads all persisted per-wallet signer query statuses.
pub(crate) fn activity_statuses(c: &Connection) -> Result<BTreeMap<String, WalletActivityStatus>> {
    let mut out = BTreeMap::new();
    let mut q = c.prepare_cached(
        "SELECT substr(key,17), value FROM kv WHERE key>'activity_status:' AND key<'activity_status;'",
    )?;
    for row in q.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))? {
        let (wallet, raw) = row?;
        if let Ok(st) = serde_json::from_str::<WalletActivityStatus>(&raw) {
            out.insert(wallet, st);
        }
    }
    Ok(out)
}

/// Most recent fill timestamps observed for a wallet across tracked markets, market REST
/// reconciliation, other on-chain markets, and Predict's V1/V2 REST signer scans.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct LastBet {
    pub tracked_ms: Option<i64>,
    pub rest_market_ms: Option<i64>,
    pub other_ms: Option<i64>,
    pub api_v2_ms: Option<i64>,
    pub api_v1_ms: Option<i64>,
    pub api_legacy_ms: Option<i64>,
}
impl LastBet {
    /// Returns `(timestamp_ms, source_code, tracked_flag)` using exact timestamp comparison
    /// (no tolerance window swallowing newer fills) with deterministic semantic tie-breaking.
    pub(crate) fn latest_detail(&self) -> Option<(i64, &'static str, Option<bool>)> {
        let mut best: Option<(i64, &'static str, Option<bool>)> = None;
        for (candidate, source, tracked) in [
            (self.tracked_ms, "tracked", Some(true)),
            (self.rest_market_ms, "rest_market", Some(true)),
            (self.other_ms, "other", Some(false)),
            (self.api_v2_ms, "rest_v2", None),
            (self.api_v1_ms, "rest_v1", None),
            (self.api_legacy_ms, "rest", None),
        ] {
            if let Some(ms) = candidate
                && best.is_none_or(|(old, _, _)| ms > old)
            {
                best = Some((ms, source, tracked));
            }
        }
        best
    }
    /// Returns `(timestamp_ms, tracked_flag)`: `Some(true)` for tracked markets,
    /// `Some(false)` when a newer fill was seen in another market, `None` when sourced
    /// only from REST signer history whose market type was not checked.
    pub(crate) fn latest(&self) -> Option<(i64, Option<bool>)> {
        self.latest_detail().map(|(ms, _, tracked)| (ms, tracked))
    }
}

/// Classifies a wallet's activity query state for consistent Web and Telegram display.
pub(crate) fn activity_state(
    bet: Option<&LastBet>,
    status: Option<&WalletActivityStatus>,
) -> &'static str {
    if let Some(st) = status {
        let partial = matches!(
            (st.v1_ok, st.v2_ok),
            (Some(true), Some(false)) | (Some(false), Some(true))
        );
        if partial {
            return "partial_fail";
        }
        let full_fail = matches!((st.v1_ok, st.v2_ok), (Some(false), Some(false)))
            || (st.consecutive_failures > 0 && st.v1_ok != Some(true) && st.v2_ok != Some(true));
        if full_fail {
            return "fail";
        }
    }
    if bet.and_then(LastBet::latest_detail).is_some() {
        return "ok";
    }
    if status.is_some_and(|st| st.last_ok_ms.is_some()) {
        return "empty";
    }
    "pending"
}

fn merge_max(slot: &mut Option<i64>, ms: i64) {
    if slot.is_none_or(|old| ms > old) {
        *slot = Some(ms);
    }
}

/// Reads each wallet's most recent valid bet timestamp from `decisions` and `kv` relative to `now_ms`.
pub(crate) fn last_bets_at(c: &Connection, now_ms: i64) -> Result<BTreeMap<String, LastBet>> {
    let mut out = BTreeMap::<String, LastBet>::new();
    let max_ts = now_ms.saturating_add(CLOCK_SKEW_MS);
    // One index seek per wallet. Grouping every decision by wallet reads the whole index,
    // and this runs several times a second beside the fill decisions.
    let mut q = c.prepare_cached(
        "WITH RECURSIVE w(wallet) AS (
             SELECT MIN(wallet) FROM decisions
             UNION ALL
             SELECT (SELECT MIN(wallet) FROM decisions WHERE wallet > w.wallet)
             FROM w WHERE w.wallet IS NOT NULL
         )
         SELECT wallet, (SELECT MAX(source_ms) FROM decisions d
                         WHERE d.wallet = w.wallet AND d.source_ms >= ?1 AND d.source_ms <= ?2)
         FROM w WHERE wallet IS NOT NULL",
    )?;
    for row in q.query_map(params![MIN_ACTIVITY_MS, max_ts], |r| {
        Ok((r.get::<_, String>(0)?, r.get::<_, Option<i64>>(1)?))
    })? {
        if let (wallet, Some(ms)) = row? {
            merge_max(&mut out.entry(wallet).or_default().tracked_ms, ms);
        }
    }
    type BetSlot = fn(&mut LastBet) -> &mut Option<i64>;
    let prefixes: &[(&str, BetSlot)] = &[
        ("last_bet_tracked:", |b| &mut b.tracked_ms),
        ("last_bet_rest:", |b| &mut b.rest_market_ms),
        ("last_bet_other:", |b| &mut b.other_ms),
        ("last_bet_api_v2:", |b| &mut b.api_v2_ms),
        ("last_bet_api_v1:", |b| &mut b.api_v1_ms),
        ("last_bet_api:", |b| &mut b.api_legacy_ms),
    ];
    for &(prefix, pick) in prefixes {
        let upper = format!("{};", &prefix[..prefix.len() - 1]);
        let start = (prefix.len() + 1) as i64;
        let mut q =
            c.prepare_cached("SELECT substr(key, ?1), value FROM kv WHERE key > ?2 AND key < ?3")?;
        for row in q.query_map(params![start, prefix, upper], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
        })? {
            let (wallet, raw) = row?;
            if let Ok(ms) = serde_json::from_str::<i64>(&raw)
                && valid_activity_ts(ms, now_ms)
            {
                merge_max(pick(out.entry(wallet).or_default()), ms);
            }
        }
    }
    Ok(out)
}

pub(crate) fn format_bet_time(
    t: i64,
    bet: Option<&LastBet>,
    status: Option<&WalletActivityStatus>,
) -> String {
    let state = activity_state(bet, status);
    let Some((ms, _source, tracked)) = bet.and_then(LastBet::latest_detail) else {
        return match state {
            "empty" => "已查未见成交",
            "partial_fail" => "部分查询失败",
            "fail" => "查询失败",
            _ => "等待首次查询",
        }
        .to_owned();
    };
    let stamp = format_activity_bjt(t, ms);
    let mut tags = Vec::new();
    if tracked == Some(false) {
        tags.push("其他市场");
    }
    match state {
        "partial_fail" => tags.push("部分查询失败"),
        "fail" => tags.push("查询失败"),
        _ => {}
    }
    if tags.is_empty() {
        stamp
    } else {
        format!("{stamp}（{}）", tags.join("·"))
    }
}

/// The followed accounts, one entry each: named ones first, by name, then bare addresses,
/// annotated with my copied PnL and win rate whenever that address has copied rounds.
pub fn lines(c: &Connection, cfg: &Config, w: &Watchlist) -> Result<Vec<String>> {
    let g = Graph::load(c, w)?;
    let muted_set = muted(c)?;
    let perf = crate::review::wallet_perf_map(c, now())?;
    let mut named = list(c, cfg, w)?
        .into_iter()
        .filter(|a| !muted_set.contains(a))
        .map(|a| {
            let name = g
                .accounts
                .get(&a)
                .map(|x| clip(&x.name, NAME))
                .unwrap_or_default();
            (name.is_empty(), name, a)
        })
        .collect::<Vec<_>>();
    named.sort();
    Ok(named
        .into_iter()
        .map(|(_, name, a)| {
            let base = if name.is_empty() {
                a.clone()
            } else {
                format!("{name} {a}")
            };
            match perf.get(&a).filter(|p| p.all.rounds > 0) {
                Some(p) => format!("{base} · 我跟 {}", p.short_line()),
                None => base,
            }
        })
        .collect())
}
/// The follow list for a Telegram reply: each account with its name, recent bet time,
/// and my copied PnL & win rate sorted from most recently active to oldest, then how to change it.
pub fn text(c: &Connection, cfg: &Config, w: &Watchlist) -> Result<String> {
    text_at(c, cfg, w, now())
}
fn text_at(c: &Connection, cfg: &Config, w: &Watchlist, t: i64) -> Result<String> {
    let g = Graph::load(c, w)?;
    let muted_set = muted(c)?;
    let bets = last_bets_at(c, t)?;
    let statuses = activity_statuses(c)?;
    let perf = crate::review::wallet_perf_map(c, t)?;
    let mut named = list(c, cfg, w)?
        .into_iter()
        .filter(|a| !muted_set.contains(a))
        .map(|a| {
            let name = g
                .accounts
                .get(&a)
                .map(|x| clip(&x.name, NAME))
                .unwrap_or_default();
            let last_ms = bets.get(&a).and_then(LastBet::latest).map(|(ms, _)| ms);
            (last_ms, name.is_empty(), name, a)
        })
        .collect::<Vec<_>>();
    named.sort_by(|x, y| {
        y.0.cmp(&x.0)
            .then_with(|| x.1.cmp(&y.1))
            .then_with(|| x.2.cmp(&y.2))
            .then_with(|| x.3.cmp(&y.3))
    });
    let mode = if db::flag(c, "live")? {
        "实盘跟单"
    } else {
        "模拟跟单"
    };
    let mut s = format!("跟单名单：{} 个账号，{mode}\n", named.len());
    let mut agg = crate::review::Tally::default();
    let mut active_wallets = 0usize;
    for (_, _, _, a) in &named {
        if let Some(p) = perf.get(a)
            && p.all.rounds > 0
        {
            active_wallets += 1;
            agg.rounds += p.all.rounds;
            agg.settled += p.all.settled;
            agg.wins += p.all.wins;
            agg.losses += p.all.losses;
            agg.pnl += p.all.pnl;
            agg.cost = agg.cost.plus(p.all.cost).unwrap_or(agg.cost);
            agg.settled_cost = agg
                .settled_cost
                .plus(p.all.settled_cost)
                .unwrap_or(agg.settled_cost);
        }
    }
    if active_wallets > 0 {
        let roi_part = match agg.roi() {
            Some(r) => format!("（ROI {}{r:.1}%）", if r > 0.0 { "+" } else { "" }),
            None => String::new(),
        };
        s.push_str(&format!(
            "我的跟单汇总（{active_wallets}/{} 个已有成交）：{}{roi_part}\n",
            named.len(),
            agg.line()
        ));
    }
    for (_, _, name, a) in named {
        let recent = format_bet_time(t, bets.get(&a), statuses.get(&a));
        if name.is_empty() {
            s.push_str(&format!("{a} · 最近投注 {recent}\n"));
        } else {
            s.push_str(&format!("{name} {a} · 最近投注 {recent}\n"));
        }
        if let Some(p) = perf.get(&a)
            && p.all.rounds > 0
        {
            s.push_str(&format!("  └ 我的跟单：{}\n", p.compact_line()));
        }
    }
    let muted_in_graph = muted_set
        .iter()
        .filter(|a| g.accounts.contains_key(*a))
        .count();
    if muted_in_graph > 0 {
        s.push_str(&format!(
            "已屏蔽：{muted_in_graph} 个地址（不影响自动关联查询，可在 /manage 或控制台“集群”页取消屏蔽）\n"
        ));
    }
    if !g.poly.is_empty() {
        s.push_str(&crate::poly::text(c, cfg, t)?);
        s.push('\n');
    }
    let auto = if auto(c)? { "已打开" } else { "已关闭" };
    s.push_str(&format!(
        "跟单上限：{} / {MOST} 个（发 /monitor 查看监控分层）\n新关联账号自动跟单：{auto}\n\n{HOW}",
        list(c, cfg, w)?
            .into_iter()
            .filter(|a| !muted_set.contains(a))
            .count()
    ));
    Ok(s)
}

fn label(g: &Graph, a: &str) -> String {
    match g.accounts.get(a).map(|x| clip(&x.name, NAME)) {
        Some(name) if !name.is_empty() => format!("{name} {a}"),
        _ => a.to_owned(),
    }
}
/// Named after the audit row just written, which no other change shares, even within the
/// same millisecond.
fn alert_id(c: &Connection) -> String {
    format!("follow:{}", c.last_insert_rowid())
}

#[cfg(test)]
mod tests;
