//! Confirmed USDT flow graph, and the gas that funding wallets hand out. Whom the bot copies
//! is the follow list, kept apart from it.
use crate::{
    check::short,
    config::{Account, Config, USDT, Watchlist},
    db, follow,
    protocol::Transfer,
    units::*,
};
use anyhow::{Result, ensure};
use rusqlite::Connection;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};

pub type Balances = BTreeMap<String, Amount>;
/// Key prefix: when an account was first saved in the graph. The confirmed chain sync
/// reads the graph before each block range and fetches the fills of its accounts, so an
/// account's fills are on the chain side from the next range on. That range starts at a
/// confirmed block, which is older than the moment of saving. Accounts never leave the graph.
pub const TRACKED: &str = "tracked:";
/// A candidate that is still not a Predict account a week after the funding that made
/// it one is no longer asked about. New funding from a watched account adds it again.
pub const CANDIDATE_TTL_MS: i64 = 7 * 86_400_000;
/// The token of a hop that carried BNB and no USDT: gas from a funding wallet. Its amount
/// is in BNB and its index is that of the transaction in its block, not of a log.
pub const BNB: &str = "BNB";
/// Key: the wallets the user has named as funding wallets, with their notes.
pub const FUNDERS: &str = "funders";
/// Each funding wallet is asked about from time to time, so the list stays short.
pub const MOST_FUNDERS: usize = 20;
/// Kind of the alerts about what a funding wallet has done.
pub const FUNDING_MOVE: &str = "资金钱包动向";
/// Kind of the alert of a change of the funding wallets, by a person.
pub const FUNDERS_CHANGED: &str = "资金钱包已修改";
/// Why an address is reviewed that a funding wallet gave gas to.
pub const GAS_GIVEN: &str = "资金钱包转 Gas";
/// And one that such an address has paid.
pub const GAS_PAID: &str = "Gas 关联地址转入";
/// A funding wallet the user has named.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Funder {
    pub name: String,
    pub added_ms: i64,
}
/// Whether the USDT transfer `h` follows the gas `gas` closely enough to be linked to it:
/// in a later block, while the address that got the gas is still reviewed. A log and a
/// transaction of one block cannot be put in order by their numbers.
fn after_gas(gas: &Transfer, h: &Transfer) -> bool {
    gas.token == BNB
        && h.block > gas.block
        && h.time >= gas.time
        && h.time - gas.time <= CANDIDATE_TTL_MS
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Candidate {
    pub path: Vec<Transfer>,
    pub next_ms: i64,
    pub attempts: u32,
    pub reason: String,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Graph {
    pub accounts: BTreeMap<String, Account>,
    pub balances: Balances,
    pub candidates: BTreeMap<String, Candidate>,
    pub paths: BTreeMap<String, Vec<Transfer>>,
    pub public: BTreeSet<String>,
    pub contracts: BTreeSet<String>,
    #[serde(default)]
    recent_recipients: BTreeMap<String, BTreeMap<String, i64>>,
    pub last_snapshot: Option<u64>,
    /// In-memory lookup of user-deleted accounts (`address -> archived display name`).
    /// Loaded from `kv["deleted_accounts"]` so historical reviews keep usernames while active
    /// monitoring, restarts, and discovery exclude deleted addresses.
    #[serde(skip)]
    pub deleted_names: BTreeMap<String, String>,
    /// The funding wallets the user has named, from `kv["funders"]`. What they send links
    /// its receiver, like what the funding addresses of the watchlist send.
    #[serde(skip)]
    pub funders: BTreeMap<String, Funder>,
    /// The accounts on Polymarket, by address, and how reports name them, by the id each has
    /// as a trader. They are no part of the graph: nothing here is found out from them.
    #[serde(skip)]
    pub poly: crate::poly::Accounts,
    #[serde(skip)]
    pub poly_labels: BTreeMap<String, String>,
}
impl Graph {
    pub fn new(accounts: &[Account]) -> Self {
        Self {
            accounts: accounts
                .iter()
                .cloned()
                .map(|a| (a.address.clone(), a))
                .collect(),
            balances: Balances::new(),
            candidates: BTreeMap::new(),
            paths: BTreeMap::new(),
            public: BTreeSet::new(),
            contracts: BTreeSet::new(),
            recent_recipients: BTreeMap::new(),
            last_snapshot: None,
            deleted_names: BTreeMap::new(),
            funders: BTreeMap::new(),
            poly: BTreeMap::new(),
            poly_labels: BTreeMap::new(),
        }
    }
    pub fn load(db: &Connection, w: &Watchlist) -> Result<Self> {
        let mut graph =
            db::get::<Self>(db, "watch_graph")?.unwrap_or_else(|| Self::new(&w.accounts));
        let deleted = follow::deleted(db)?;
        graph.deleted_names = deleted
            .iter()
            .map(|(a, meta)| (a.clone(), clean(&meta.name)))
            .collect();
        // `paper_signal` marks the watchlist's signal group, which only the checked file
        // sets. Whom the bot follows is the follow list in force.
        for a in graph.accounts.values_mut() {
            a.paper_signal = false;
        }
        for a in &w.accounts {
            if !deleted.contains_key(&a.address) {
                graph.accounts.insert(a.address.clone(), a.clone());
            }
        }
        for a in deleted.keys() {
            graph.accounts.remove(a);
            graph.candidates.remove(a);
            graph.balances.remove(a);
        }
        for (a, note) in follow::notes(db)? {
            if let Some(x) = graph.accounts.get_mut(&a) {
                x.name = note;
            }
        }
        graph.funders = db::get(db, FUNDERS)?.unwrap_or_default();
        graph.poly = crate::poly::accounts(db)?;
        graph.poly_labels = crate::poly::labels(db)?;
        // A balance is right only while the scan reads every transfer of its address. One
        // left behind by a dropped candidate misses what the address received since.
        let scanned = graph.addresses(w);
        graph.balances.retain(|a, _| scanned.contains(a));
        Ok(graph)
    }
    pub fn save(&self, db: &Connection) -> Result<()> {
        // A small materialized alert context avoids a profile lookup or full graph read on the fill path.
        let (live, followed, muted) = (
            db::flag(db, "live")?,
            follow::stored(db)?,
            follow::muted(db)?,
        );
        // Load existing `tracked:` and `context:` maps in two single-scan queries so saving
        // 500-1000 accounts only writes rows that actually changed.
        let mut existing_tracked = BTreeSet::<String>::new();
        {
            let mut q = db.prepare_cached(
                "SELECT substr(key,9) FROM kv WHERE key>'tracked:' AND key<'tracked;'",
            )?;
            for row in q.query_map([], |r| r.get::<_, String>(0))? {
                existing_tracked.insert(row?);
            }
        }
        let mut existing_context = BTreeMap::<String, String>::new();
        {
            let mut q = db.prepare_cached(
                "SELECT substr(key,9), value FROM kv WHERE key>'context:' AND key<'context;'",
            )?;
            for row in q.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))? {
                let (k, raw) = row?;
                if let Ok(v) = serde_json::from_str::<String>(&raw) {
                    existing_context.insert(k, v);
                }
            }
        }
        // Accounts saved before these times were kept count as tracked all along.
        let time = if existing_tracked.is_empty() {
            0
        } else {
            now()
        };
        for (a, account) in &self.accounts {
            if !existing_tracked.contains(a) {
                db::put(db, &format!("{TRACKED}{a}"), &time)?;
            }
            let group = permission(live, followed.as_ref(), muted.contains(a), a, account);
            let cash = self
                .balances
                .get(a)
                .map_or_else(|| "未知".to_owned(), |n| format!("{} U", short(*n)));
            let summary = format!(
                "{} · {} · 最近确认现金 {}\n{}",
                clean(&account.name),
                group,
                cash,
                self.describe_path(a)
            );
            let trimmed = summary.trim();
            if existing_context.get(a).map(String::as_str) != Some(trimmed) {
                db::put(db, &format!("context:{a}"), trimmed)?;
            }
        }
        db::put(db, "watch_graph", self)
    }
    pub fn addresses(&self, w: &Watchlist) -> BTreeSet<String> {
        w.seeds()
            .into_iter()
            .filter(|a| !self.deleted_names.contains_key(a))
            // One that pays out to the public, or is a contract, links nothing any more.
            .chain(
                self.funders
                    .keys()
                    .filter(|a| !self.contracts.contains(*a) && !self.public.contains(*a))
                    .cloned(),
            )
            .chain(self.accounts.keys().cloned())
            .chain(
                self.candidates
                    .keys()
                    .filter(|a| {
                        !self.contracts.contains(*a)
                            && !self.public.contains(*a)
                            && !self.deleted_names.contains_key(*a)
                    })
                    .cloned(),
            )
            .collect()
    }
    /// The wallets whose plain BNB transfers are looked for: the funding addresses of the
    /// watchlist and those the user has named, unless one turned out to pay out to many
    /// addresses at once or to be a contract.
    pub fn gas_sources(&self, w: &Watchlist) -> BTreeSet<String> {
        w.funding_and_relay
            .iter()
            .chain(self.funders.keys())
            .filter(|a| !self.public.contains(*a) && !self.contracts.contains(*a))
            .cloned()
            .collect()
    }
    /// How alerts name a funding wallet: by the user's note and the start of its address.
    pub fn funder_name(&self, a: &str) -> String {
        let start = a.get(..10).unwrap_or(a);
        match self.funders.get(a).map(|f| clean(&f.name)) {
            Some(name) if !name.trim().is_empty() => format!("{name}（{start}…）"),
            _ => format!("{start}…"),
        }
    }
    /// An address that counted as a contract is a wallet after all, and links like one from
    /// here on. A funding wallet the user named was told as of no use, and that is taken
    /// back. Returns whether it counted as a contract.
    pub fn found_wallet(&mut self, db: &Connection, a: &str, time: i64) -> Result<bool> {
        if !self.contracts.remove(a) {
            return Ok(false);
        }
        db::audit(db, "wallet_after_all", json!({"address":a}))?;
        if self.funders.contains_key(a) {
            db::emit(
                db,
                &format!("funder-wallet:{a}"),
                FUNDING_MOVE,
                time,
                &format!(
                    "资金钱包 {} 之前被当成合约地址，重新核对后是普通钱包，已重新用它做资金关联\n{a}",
                    self.funder_name(a)
                ),
            )?;
        }
        Ok(true)
    }
    /// Takes down which senders turned out to be contracts. A funding wallet the user named
    /// that is one cannot link anything, and that is told once.
    pub fn found_contracts(
        &mut self,
        db: &Connection,
        contracts: impl IntoIterator<Item = String>,
        time: i64,
    ) -> Result<()> {
        for a in contracts {
            if self.contracts.insert(a.clone()) && self.funders.contains_key(&a) {
                db::emit(
                    db,
                    &format!("funder-contract:{a}"),
                    FUNDING_MOVE,
                    time,
                    &format!(
                        "资金钱包 {} 是合约地址，只有普通钱包能用来做资金关联。已不再用它\n{a}\n可以把它从资金钱包里移除",
                        self.funder_name(&a)
                    ),
                )?;
            }
        }
        Ok(())
    }
    /// New transactions of a funding wallet that were not found: the bot was stopped while
    /// they were sent, or the nodes did not answer until their blocks were out of reach.
    /// `nonce` is the wallet's count after them, which keeps one alert to each batch.
    pub fn gas_unseen(
        &self,
        db: &Connection,
        a: &str,
        count: u64,
        nonce: u64,
        time: i64,
    ) -> Result<()> {
        let url =
            bscscan_address_url(a).unwrap_or_else(|_| format!("https://bscscan.com/address/{a}"));
        db::emit(
            db,
            &format!("gas-unseen:{a}:{nonce}"),
            FUNDING_MOVE,
            time,
            &format!(
                "资金钱包 {} 有 {count} 笔新交易，没能自动查看\n{a}\n{url}\n可能是机器人停过，或节点没有回答。请在上面的链接里看这几笔：如果是给新地址转 Gas，把收款地址也加为资金钱包，它转出的 USDT 就会被盯上",
                self.funder_name(a)
            ),
        )
        .map(drop)
    }
    /// A funding wallet that sends more transactions than are worth reading one by one. It
    /// is told once a Beijing day.
    pub fn gas_busy(&self, db: &Connection, a: &str, count: u64, time: i64) -> Result<()> {
        let url =
            bscscan_address_url(a).unwrap_or_else(|_| format!("https://bscscan.com/address/{a}"));
        db::emit(
            db,
            &format!("gas-busy:{a}:{}", beijing_day(time)),
            FUNDING_MOVE,
            time,
            &format!(
                "资金钱包 {} 短时间内发了 {count} 笔交易，太多，没有逐笔查看\n{a}\n{url}\n它像交易所或程序在用的钱包。今天不再重复提醒；它转出的 USDT 照常在盯",
                self.funder_name(a)
            ),
        )
        .map(drop)
    }
    pub fn waiting(&self, ms: i64, n: usize) -> Vec<String> {
        let mut q = self
            .candidates
            .iter()
            .filter(|(_, v)| v.next_ms <= ms)
            .collect::<Vec<_>>();
        q.sort_by_key(|(_, c)| c.next_ms);
        q.into_iter().take(n).map(|(a, _)| a.clone()).collect()
    }
    /// After a check that did not confirm `a`. Gives back the candidate if it was
    /// dropped because its evidence is older than `CANDIDATE_TTL_MS`.
    pub fn retry(&mut self, a: &str, time: i64) -> Option<Candidate> {
        let c = self.candidates.get_mut(a)?;
        if c.path
            .last()
            .is_none_or(|h| time - h.time > CANDIDATE_TTL_MS)
        {
            return self.candidates.remove(a);
        }
        c.attempts = c.attempts.saturating_add(1);
        c.next_ms = time + (15_000_i64 << c.attempts.min(8)).min(3_600_000);
        None
    }
    pub fn external_above(&self, cfg: &Config) -> Balances {
        self.balances
            .iter()
            .filter(|(a, v)| !self.accounts.contains_key(*a) && **v > cfg.threshold)
            .map(|(a, v)| (a.clone(), *v))
            .collect()
    }
    pub fn describe_path(&self, a: &str) -> String {
        self.paths
            .get(a)
            .map(|steps| {
                steps
                    .iter()
                    .map(|h| {
                        let tx_url = bscscan_transaction_url(&h.tx)
                            .unwrap_or_else(|_| format!("https://bscscan.com/tx/{}", h.tx));
                        let unit = if h.token == BNB { "BNB（Gas）" } else { "U" };
                        format!(
                            "{} → {}\n{} {unit}，{}，区块 {}\n{tx_url}",
                            h.from,
                            h.to,
                            h.amount,
                            bjt(h.time),
                            h.block
                        )
                    })
                    .collect::<Vec<_>>()
                    .join("\n")
            })
            .unwrap_or_default()
    }
    fn notify(
        &self,
        db: &Connection,
        a: &str,
        event: &str,
        time: i64,
        new: bool,
        info: &str,
    ) -> Result<bool> {
        let Some(acc) = self.accounts.get(a) else {
            return Ok(false);
        };
        if follow::is_muted(db, a)? {
            return Ok(false);
        }
        let cash = self
            .balances
            .get(a)
            .map_or_else(|| "未知".to_string(), |n| format!("{} U", short(*n)));
        let path = self.describe_path(a);
        let label = permission(
            db::flag(db, "live")?,
            follow::stored(db)?.as_ref(),
            false,
            a,
            acc,
        );
        // An account added without a note goes by its address, on the next line.
        let name = clean(&acc.name);
        let title = if name.trim().is_empty() {
            label.to_owned()
        } else {
            format!("{name}  ·  {label}")
        };
        let key = if new {
            format!("discovered:{a}")
        } else {
            format!("cross:{a}:{event}")
        };
        let portfolio = predict_portfolio_url(a)?;
        let body =
            format!("{title}\n{a}\nPredict 钱包现金 {cash}，持仓另计\n{portfolio}\n{info}\n{path}");
        if new {
            return db::emit(db, &key, "新关联账号", time, body.trim());
        }
        // An active account spends below the line and is paid back over it many times a
        // day. Only its first crossing of a Beijing day is reported. A late report of an
        // earlier day, after a gap, is not sent once a later day has been.
        let day = beijing_day(time);
        let reported = format!("cross_day:{a}");
        if db::get::<i64>(db, &reported)?.is_some_and(|d| d >= day) {
            return Ok(false);
        }
        db::put(db, &reported, &day)?;
        let body = format!("{}\n同一账号每天只提醒第一次超线（北京时间）", body.trim());
        db::emit(db, &key, "余额超线", time, &body)
    }
    pub fn snapshot(
        &mut self,
        db: &Connection,
        cfg: &Config,
        values: &Balances,
        block: u64,
        time: i64,
    ) -> Result<Vec<String>> {
        let tcfg = crate::tier::TierConfig::load(db)?;
        let mut sent = vec![];
        for (a, &v) in values {
            let old = self.balances.insert(a.clone(), v);
            if self.accounts.contains_key(a) {
                let _ =
                    crate::tier::record_balance_observation(db, a, v, block, time, &tcfg, true)?;
            }
            if !cfg.own.contains(a)
                && !cfg.blocked.contains(a)
                && v > cfg.threshold
                && old.is_none_or(|n| n <= cfg.threshold)
                && self.notify(
                    db,
                    a,
                    &format!("snapshot:{block}"),
                    time,
                    false,
                    &format!("已确认区块 {block}，严格超过 {} U", cfg.threshold),
                )?
            {
                sent.push(a.clone());
            }
        }
        self.last_snapshot = Some(block);
        Ok(sent)
    }
    pub fn confirm(
        &mut self,
        db: &Connection,
        cfg: &Config,
        a: &str,
        name: &str,
        balance: Option<Amount>,
        time: i64,
    ) -> Result<bool> {
        if self.accounts.contains_key(a) || self.deleted_names.contains_key(a) {
            self.candidates.remove(a);
            return Ok(false);
        }
        let Some(candidate) = self.candidates.get(a) else {
            return Ok(false);
        };
        if self.public.contains(a)
            || cfg.own.contains(&a.to_owned())
            || cfg.blocked.contains(&a.to_owned())
            || candidate.path.is_empty()
            || candidate.path.iter().any(|h| {
                self.public.contains(&h.from)
                    || self.contracts.contains(&h.from) && !self.accounts.contains_key(&h.from)
            })
        {
            db::audit(
                db,
                "weak",
                json!({"address":a,"reason":"路径含公共或未核验的合约"}),
            )?;
            self.candidates.remove(a);
            return Ok(false);
        }
        let reason = candidate.reason.clone();
        // Who paid an address its gas says less than who sent it funds.
        let by_gas = candidate.path.iter().any(|h| h.token == BNB);
        self.paths.insert(a.into(), candidate.path.clone());
        self.candidates.remove(a);
        self.accounts.insert(
            a.into(),
            Account {
                name: clean(name),
                address: address(a)?,
                group: "watch_only".into(),
                paper_signal: false,
            },
        );
        if let Some(amount) = balance {
            self.balances.insert(a.into(), amount);
        }
        let mut info = if self.balances.get(a).is_some_and(|n| *n > cfg.threshold) {
            format!("{reason}，余额同时超过 {} U", cfg.threshold)
        } else {
            reason
        };
        // Before the alert, which names whether the account is followed.
        if let Some(line) = follow::discovered(db, cfg, a, by_gas, time)? {
            info = format!("{info}\n{line}");
        }
        self.notify(db, a, "", time, true, &info)
    }
}
/// The funding wallets the user has named.
pub fn funders(c: &Connection) -> Result<BTreeMap<String, Funder>> {
    Ok(db::get(c, FUNDERS)?.unwrap_or_default())
}
/// Names the list as it stands, so that a change checked against it is saved to no other.
pub fn funders_revision(list: &BTreeMap<String, Funder>) -> Result<String> {
    Ok(crate::protocol::keccak(serde_json::to_string(list)?))
}
/// What a change of the funding wallets is checked and saved against. For a wallet that is
/// added, that is the list and whether the accounts found through it are followed without
/// being asked: the check tells both, and neither may have changed when it is saved.
fn funders_basis(c: &Connection, list: &BTreeMap<String, Funder>, remove: bool) -> Result<String> {
    let list = funders_revision(list)?;
    Ok(match remove {
        true => list,
        false if follow::auto(c)? => format!("{list}:auto"),
        false => format!("{list}:asks"),
    })
}
/// Why `a` cannot be a funding wallet.
fn no_funder(
    c: &Connection,
    cfg: &Config,
    w: &Watchlist,
    g: &Graph,
    a: &str,
) -> Result<Option<&'static str>> {
    let own = |key| Ok::<_, anyhow::Error>(db::get::<String>(c, key)?.as_deref() == Some(a));
    Ok(if w.funding_and_relay.iter().any(|x| x == a) {
        Some("它已经在内置的资金地址里，本来就在盯")
    } else if g.accounts.contains_key(a) || g.deleted_names.contains_key(a) {
        Some("它是已记录的 Predict 账号，账号用“只观察”或“跟单”来盯")
    } else if own("executor")? || own("signer_owner")? || w.excluded(cfg).contains(a) {
        Some("这是本机器人自己的钱包或排除的地址")
    } else if g.public.contains(a) {
        Some("它在短时间内给很多地址转过账，已被判为公共钱包")
    } else if g.contracts.contains(a) {
        Some("它是合约地址，只有普通钱包能用来做资金关联")
    } else {
        None
    })
}
/// A change of the funding wallets, worked out against the ledger and not saved.
struct FunderPlan {
    lines: Vec<String>,
    save: Vec<follow::Item>,
    next: BTreeMap<String, Funder>,
    problems: Vec<String>,
    revision: String,
    graph: Graph,
}
fn funder_plan(
    c: &Connection,
    cfg: &Config,
    w: &Watchlist,
    items: &[follow::Item],
    remove: bool,
    time: i64,
) -> Result<FunderPlan> {
    let graph = Graph::load(c, w)?;
    let mut next = graph.funders.clone();
    let (mut lines, mut save) = (vec![], vec![]);
    for i in items {
        let a = &i.address;
        let name = clean(i.name.trim());
        if remove {
            if next.remove(a).is_some() {
                lines.push(format!("移除：{}", graph.funder_name(a)));
                save.push(i.clone());
            } else {
                lines.push(format!("不是资金钱包，没有改动：{a}"));
            }
            continue;
        }
        if let Some(why) = no_funder(c, cfg, w, &graph, a)? {
            lines.push(format!("不能添加：{a}，{why}"));
            continue;
        }
        let note = if name.is_empty() {
            String::new()
        } else {
            format!("，备注 {name}")
        };
        match next.get_mut(a) {
            Some(old) if name.is_empty() || old.name == name => {
                lines.push(format!(
                    "已经是资金钱包，没有改动：{}",
                    graph.funder_name(a)
                ));
                continue;
            }
            Some(old) => {
                old.name = name;
                lines.push(format!("改备注：{a}{note}"));
            }
            None => {
                next.insert(
                    a.clone(),
                    Funder {
                        name,
                        added_ms: time,
                    },
                );
                lines.push(format!("添加：{a}{note}"));
            }
        }
        save.push(i.clone());
    }
    let mut problems = vec![];
    if next.len() > MOST_FUNDERS {
        problems.push(format!(
            "资金钱包最多 {MOST_FUNDERS} 个，保存后会有 {} 个",
            next.len()
        ));
    }
    Ok(FunderPlan {
        lines,
        save,
        revision: funders_basis(c, &graph.funders, remove)?,
        next,
        problems,
        graph,
    })
}
/// What saving `items` would do to the funding wallets: adding them, or with `remove`
/// taking them off the list.
pub fn funders_preview(
    c: &Connection,
    cfg: &Config,
    w: &Watchlist,
    items: &[follow::Item],
    remove: bool,
) -> Result<follow::Preview> {
    let p = funder_plan(c, cfg, w, items, remove, now())?;
    Ok(follow::Preview {
        lines: p.lines,
        save: p.save,
        count: p.next.len(),
        revision: p.revision,
        problems: p.problems,
    })
}
/// Saves a change of the funding wallets that was checked against the list named by
/// `revision`. A wallet that is added is looked at from now on: what it sent before is not
/// looked up. With a wallet that is removed go the addresses under review because of it.
#[allow(clippy::too_many_arguments)]
pub fn funders_change(
    c: &Connection,
    cfg: &Config,
    w: &Watchlist,
    items: &[follow::Item],
    remove: bool,
    by: follow::By,
    time: i64,
    revision: &str,
) -> Result<String> {
    use crate::risk::Refused;
    let p = funder_plan(c, cfg, w, items, remove, time)?;
    if p.revision != revision {
        // With the list as it was checked, the switch is what changed.
        let list = funders_revision(&p.graph.funders)?;
        let same_list = revision
            .split_once(':')
            .is_some_and(|(seen, _)| seen == list);
        anyhow::bail!(Refused(
            if same_list {
                "自动跟单的开关刚被改过，核对时说的已经不对，请重新发送"
            } else {
                "资金钱包名单刚被改过，请重新发送"
            }
            .into()
        ));
    }
    if let Some(why) = p.problems.first() {
        anyhow::bail!(Refused(why.clone()));
    }
    if p.save.is_empty() {
        anyhow::bail!(Refused("没有需要保存的改动".into()));
    }
    let mut graph = p.graph;
    let mut dropped = 0;
    if remove {
        let gone: BTreeSet<&String> = p.save.iter().map(|i| &i.address).collect();
        let before = graph.candidates.len();
        graph
            .candidates
            .retain(|_, v| !v.path.iter().any(|h| gone.contains(&h.from)));
        dropped = before - graph.candidates.len();
        for a in &gone {
            graph.recent_recipients.remove(*a);
        }
    }
    db::put(c, FUNDERS, &p.next)?;
    graph.funders = p.next;
    graph.save(c)?;
    let mut audit =
        json!({"by": "web", "remove": remove, "items": p.save, "count": graph.funders.len()});
    if let follow::By::Telegram(user) = by {
        audit["by"] = json!("telegram");
        audit["user"] = json!(user);
    }
    db::audit(c, "funders", audit)?;
    let mut text = format!("{}：资金钱包已修改\n{}", by.text(), p.lines.join("\n"));
    if dropped > 0 {
        text.push_str(&format!("\n因它而在复核的 {dropped} 个地址已一并移除"));
    }
    text.push_str(&format!("\n现在盯 {} 个资金钱包", graph.funders.len()));
    if !remove {
        text.push_str("。从现在起，它转 Gas 或 USDT 给谁都会跟进，之前的转账不补查");
    }
    db::emit(
        c,
        &format!("funders:{}", c.last_insert_rowid()),
        FUNDERS_CHANGED,
        time,
        &text,
    )?;
    Ok(text)
}
/// The funding wallets as a chat names them: the user's own and how many are built in.
pub fn funders_text(c: &Connection, w: &Watchlist) -> Result<String> {
    let g = Graph::load(c, w)?;
    let mut s = format!(
        "资金钱包：你添加的 {} 个（最多 {MOST_FUNDERS} 个），内置 {} 个",
        g.funders.len(),
        w.funding_and_relay.len()
    );
    for (a, f) in &g.funders {
        let state = if g.public.contains(a) {
            "，已判为公共钱包，不再用它做关联"
        } else if g.contracts.contains(a) {
            "，是合约地址，不能用它做关联"
        } else {
            ""
        };
        let name = clean(&f.name);
        let name = if name.trim().is_empty() {
            String::new()
        } else {
            format!(" {name}")
        };
        s.push_str(&format!("\n{a}{name}{state}"));
    }
    let by_gas = g
        .candidates
        .values()
        .filter(|c| c.path.iter().any(|h| h.token == BNB))
        .count();
    s.push_str(&format!(
        "\n待复核地址 {} 个，其中 {by_gas} 个因 Gas 关联",
        g.candidates.len()
    ));
    Ok(s)
}
pub struct Tracker<'a> {
    pub cfg: &'a Config,
    trusted: BTreeSet<String>,
    excluded: BTreeSet<String>,
}
impl<'a> Tracker<'a> {
    pub fn new(w: &Watchlist, cfg: &'a Config) -> Self {
        Self {
            cfg,
            trusted: w
                .funding_and_relay
                .iter()
                .cloned()
                .chain(w.accounts.iter().map(|a| a.address.clone()))
                .collect(),
            excluded: w.excluded(cfg),
        }
    }
    /// Whether what `a` sends links its receiver without more: a funding address or an
    /// account of the watchlist, or a funding wallet the user has named.
    fn trusts(&self, g: &Graph, a: &str) -> bool {
        self.trusted.contains(a) || g.funders.contains_key(a)
    }
    /// Whether the transfer counts for a link: USDT that is no dust, or gas.
    fn counts(&self, h: &Transfer) -> bool {
        h.token == BNB || h.token == USDT && h.amount >= self.cfg.dust
    }
    pub fn candidate_recipient(&self, h: &Transfer, g: &Graph) -> bool {
        h.token == USDT
            && h.amount >= self.cfg.dust
            && h.from != h.to
            && !self.trusts(g, &h.to)
            && !g.accounts.contains_key(&h.to)
            && !g.deleted_names.contains_key(&h.to)
            && !self.excluded.contains(&h.from)
            && !self.excluded.contains(&h.to)
            && !g.public.contains(&h.from)
            && !g.public.contains(&h.to)
    }
    pub fn classify_batch(
        &self,
        db: &Connection,
        g: &mut Graph,
        events: &[Transfer],
    ) -> Result<()> {
        if events.is_empty() {
            return Ok(());
        }
        // Classify over a moving time window, not over a variable-size RPC
        // response. Only store a recipient's latest confirmed transfer time.
        // This state is part of the same durable graph as the confirmed cursor.
        let window = self
            .cfg
            .fanout_window_seconds
            .unwrap_or(self.cfg.relay_seconds)
            * 1000;
        let mut tracked: BTreeSet<&str> = self
            .trusted
            .iter()
            .chain(g.funders.keys())
            .chain(g.candidates.keys())
            .chain(g.accounts.keys())
            .map(String::as_str)
            .collect();
        for h in events {
            if self.counts(h) && tracked.contains(h.from.as_str()) {
                tracked.insert(&h.to);
            }
        }
        let senders = tracked
            .into_iter()
            .map(str::to_owned)
            .collect::<BTreeSet<_>>();
        for h in events.iter().filter(|h| self.counts(h) && h.from != h.to) {
            let a = &h.from;
            if !senders.contains(a) || g.public.contains(a) || self.excluded.contains(a) {
                continue;
            }
            let dest = g.recent_recipients.entry(a.clone()).or_default();
            dest.retain(|_, stamp| *stamp >= h.time - window);
            dest.entry(h.to.clone())
                .and_modify(|t| *t = (*t).max(h.time))
                .or_insert(h.time);
            let recipients = dest.len();
            if recipients >= self.cfg.fanout && g.public.insert(a.clone()) {
                db::audit(
                    db,
                    "weak",
                    json!({"address":a,"recipients":recipients,
                    "window_ms":window,"reason":"多地址批量转出，暂停关联"}),
                )?;
                g.candidates
                    .retain(|addr, v| addr != a && !v.path.iter().any(|x| x.from == *a));
                // A wallet the user named is theirs to judge: say that it no longer counts.
                if g.funders.contains_key(a) {
                    db::emit(
                        db,
                        &format!("funder-public:{a}"),
                        FUNDING_MOVE,
                        h.time,
                        &format!(
                            "资金钱包 {} 在短时间内给 {recipients} 个地址转过账，像交易所或公共钱包。已不再用它做资金关联\n{a}\n它如果不是你要盯的钱包，可以把它从资金钱包里移除",
                            g.funder_name(a)
                        ),
                    )?;
                }
                for (account, path) in &g.paths {
                    if path.iter().any(|h| h.from == *a) && !follow::is_muted(db, account)? {
                        let role = if crate::follow::has(db, account)?.unwrap_or(false) {
                            "跟单中账号"
                        } else {
                            "仅观察账号"
                        };
                        db::emit(
                            db,
                            &format!("review-public:{a}:{account}"),
                            "关联路径待复核",
                            h.time,
                            &format!(
                                "资金来源 {a} 已触发批量转出规则。请复核{role} {account} 的路径。"
                            ),
                        )?;
                    }
                }
                g.recent_recipients.remove(a);
            }
        }
        if let Some(last) = events.last() {
            g.recent_recipients.retain(|_, dest| {
                dest.retain(|_, stamp| *stamp >= last.time - window);
                !dest.is_empty()
            });
        }
        Ok(())
    }
    /// A plain BNB transfer out of a funding wallet, which the gas step has found. Its
    /// receiver is reviewed like one the wallet sent USDT to, and what it pays from then on
    /// is followed. `sent` is how many transactions the receiver had sent before, if that
    /// could be read. Returns whether the receiver was taken up.
    pub fn gas(
        &self,
        db: &Connection,
        g: &mut Graph,
        h: &Transfer,
        sent: Option<u64>,
    ) -> Result<bool> {
        let known = |a: &String| {
            self.trusts(g, a)
                || g.accounts.contains_key(a)
                || g.deleted_names.contains_key(a)
                || self.excluded.contains(a)
                || g.public.contains(a)
                || g.contracts.contains(a)
        };
        if h.token != BNB
            || h.amount == ZERO
            || h.from == h.to
            || !self.trusts(g, &h.from)
            || g.accounts.contains_key(&h.from)
            || g.public.contains(&h.from)
            || known(&h.to)
        {
            return Ok(false);
        }
        // What an address was sent in USDT says more than who paid its gas.
        let kept = g.candidates.get(&h.to);
        if kept.is_some_and(|c| c.path.last().is_none_or(|x| x.token != BNB)) {
            return Ok(false);
        }
        if g.candidates.len() >= self.cfg.relay_max_candidates && kept.is_none() {
            db::emit(
                db,
                "candidate-cap",
                "复核队列已满",
                h.time,
                "暂停加入新候选，请复核公共地址及容量",
            )?;
            return Ok(false);
        }
        let path = vec![h.clone()];
        db::audit(
            db,
            "candidate",
            json!({"reason":GAS_GIVEN,"path":path,"sent_before":sent}),
        )?;
        g.candidates.insert(
            h.to.clone(),
            Candidate {
                path,
                next_ms: 0,
                attempts: 0,
                reason: GAS_GIVEN.into(),
            },
        );
        let tx_url = bscscan_transaction_url(&h.tx)
            .unwrap_or_else(|_| format!("https://bscscan.com/tx/{}", h.tx));
        let before = match sent {
            Some(0) => "收款地址此前没有发过交易，是新地址。",
            Some(_) => "收款地址此前发过交易，不是新地址。",
            None => "",
        };
        db::emit(
            db,
            &format!("gas:{}", h.tx),
            FUNDING_MOVE,
            h.time,
            &format!(
                "资金钱包 {} 转出 {} BNB\n{} → {}\n{}，区块 {}\n{tx_url}\n{before}已开始盯它转出的 USDT：一周内它转给谁、对方是不是 Predict 账号，都会提醒",
                g.funder_name(&h.from),
                h.amount,
                h.from,
                h.to,
                bjt(h.time),
                h.block
            ),
        )?;
        Ok(true)
    }
    /// A transfer the scan passed before its sender was watched: one of an address that was
    /// given gas, sent between the gas and the block the scan has reached. Balances are
    /// left alone. The scan has counted the transfer if an address it knew took part, and
    /// it reads the balance of a new address afresh.
    pub fn late(&self, db: &Connection, g: &mut Graph, h: &Transfer) -> Result<()> {
        if h.token != USDT || h.amount == ZERO || g.candidates.contains_key(&h.to) {
            return Ok(());
        }
        self.trace(db, g, h)
    }
    /// A funding wallet the user has named, or an address a funding wallet gave gas to,
    /// pays into an account that is known already. That makes nothing new to review, but
    /// the wallet behind the account has moved, and that is told.
    fn paid_in(&self, db: &Connection, g: &Graph, h: &Transfer) -> Result<()> {
        if h.token != USDT || h.amount < self.cfg.dust || h.from == h.to {
            return Ok(());
        }
        let Some(account) = g.accounts.get(&h.to) else {
            return Ok(());
        };
        let named = g.funders.contains_key(&h.from)
            && !g.public.contains(&h.from)
            && !g.contracts.contains(&h.from);
        let gas = g.candidates.get(&h.from).and_then(|c| c.path.last());
        let gas = gas.filter(|gas| after_gas(gas, h));
        if !named && gas.is_none() || follow::is_muted(db, &h.to)? {
            return Ok(());
        }
        let label = permission(
            db::flag(db, "live")?,
            follow::stored(db)?.as_ref(),
            false,
            &h.to,
            account,
        );
        let name = clean(&account.name);
        let title = if name.trim().is_empty() {
            label.to_owned()
        } else {
            format!("{name}  ·  {label}")
        };
        let url = |tx: &str| {
            bscscan_transaction_url(tx).unwrap_or_else(|_| format!("https://bscscan.com/tx/{tx}"))
        };
        let from = match gas {
            Some(gas) => format!(
                "来自 {}\n{}\n付款地址的 Gas 来自资金钱包 {}：{} BNB，{}\n{}",
                h.from,
                url(&h.tx),
                g.funder_name(&gas.from),
                gas.amount,
                bjt(gas.time),
                url(&gas.tx)
            ),
            None => format!(
                "来自资金钱包 {}\n{}\n{}",
                g.funder_name(&h.from),
                h.from,
                url(&h.tx)
            ),
        };
        db::emit(
            db,
            &format!("paid-in:{}", h.id()),
            FUNDING_MOVE,
            h.time,
            &format!(
                "{title}\n{}\n{} 收到 {} U，{from}",
                h.to,
                bjt(h.time),
                h.amount
            ),
        )?;
        Ok(())
    }
    fn trace(&self, db: &Connection, g: &mut Graph, h: &Transfer) -> Result<()> {
        self.paid_in(db, g, h)?;
        if (g.contracts.contains(&h.from) && !g.accounts.contains_key(&h.from))
            || !self.candidate_recipient(h, g)
        {
            if !g.accounts.contains_key(&h.to) && !self.trusts(g, &h.to) {
                db::audit(
                    db,
                    "weak",
                    json!({"reason":"排除地址、尘埃或公共路径","transfer":h}),
                )?;
            }
            return Ok(());
        }
        let mut path = vec![];
        if !self.trusts(g, &h.from) {
            let previous = g
                .candidates
                .get(&h.from)
                .map(|c| &c.path)
                .or_else(|| g.paths.get(&h.from));
            let valid = previous.is_some_and(|p| {
                p.len() <= self.cfg.hops
                    && !p
                        .iter()
                        .any(|x| x.from == h.to || g.public.contains(&x.from))
                    && (!g.contracts.contains(&h.from) || g.accounts.contains_key(&h.from))
                    && p.last().is_some_and(|last| {
                        // Gas names no amount to compare: whatever its receiver pays
                        // while it is reviewed is linked.
                        if last.token == BNB {
                            return after_gas(last, h);
                        }
                        (h.block, h.index) > (last.block, last.index)
                            && h.time >= last.time
                            && h.time - last.time <= self.cfg.relay_seconds * 1000
                            && last.amount >= h.amount
                            && last.amount.saturating_sub(h.amount) <= self.cfg.relay_fee
                    })
            });
            if !valid {
                db::audit(
                    db,
                    "weak",
                    json!({"reason":"缺乏连续、同额、正序中转证据","transfer":h}),
                )?;
                return Ok(());
            }
            path = previous.cloned().unwrap_or_default();
        }
        if g.candidates.len() >= self.cfg.relay_max_candidates && !g.candidates.contains_key(&h.to)
        {
            db::emit(
                db,
                "candidate-cap",
                "复核队列已满",
                h.time,
                "暂停加入新候选，请复核公共地址及容量",
            )?;
            return Ok(());
        }
        let by_gas = path.last().is_some_and(|last| last.token == BNB);
        path.push(h.clone());
        let reason = if path.len() == 1 {
            "直接资金关联"
        } else if by_gas {
            GAS_PAID
        } else {
            "正序同额或扣费中转"
        };
        db::audit(db, "candidate", json!({"reason":reason,"path":path}))?;
        g.candidates.insert(
            h.to.clone(),
            Candidate {
                path,
                next_ms: 0,
                attempts: 0,
                reason: reason.into(),
            },
        );
        Ok(())
    }
    /// Apply each confirmed transaction once, aggregating all of its logs before comparing balances.
    pub fn transaction(
        &self,
        db: &Connection,
        g: &mut Graph,
        events: &[Transfer],
        catchup: Option<&Balances>,
    ) -> Result<Vec<String>> {
        let Some(first) = events.first() else {
            return Ok(vec![]);
        };
        let mut changes = BTreeMap::<String, (Amount, Amount)>::new();
        let mut last = None;
        let mut credited_accounts = BTreeMap::<String, Amount>::new();
        for h in events {
            ensure!(
                h.tx == first.tx && h.block == first.block && last.is_none_or(|i| i < h.index),
                "交易日志顺序无效"
            );
            last = Some(h.index);
            if h.token != USDT || h.amount == ZERO || !db::raw(db, "transfer", &h.id(), now(), h)? {
                continue;
            }
            self.trace(db, g, h)?;
            if g.accounts.contains_key(&h.to) {
                let entry = credited_accounts.entry(h.to.clone()).or_insert(ZERO);
                *entry = entry.plus(h.amount)?;
            }
            if g.balances.contains_key(&h.from) {
                let entry = changes.entry(h.from.clone()).or_default();
                entry.1 = entry.1.plus(h.amount)?;
            }
            if g.balances.contains_key(&h.to) {
                let entry = changes.entry(h.to.clone()).or_default();
                entry.0 = entry.0.plus(h.amount)?;
            }
        }
        for (a, credit) in credited_accounts {
            let _ = crate::tier::on_deposit(db, &a, credit, first.time)?;
        }
        let mut sent = vec![];
        for (a, (credit, debit)) in changes {
            let old = g.balances[&a];
            // The transfer is on the chain, so a stored balance that cannot pay it is wrong.
            // Forget it and read it again with the next audit, which comes at once. An error
            // here would hold the confirmed scan at this block for good.
            let Some(balance) = old.plus(credit).and_then(|n| n.minus(debit)).ok() else {
                g.balances.remove(&a);
                g.last_snapshot = None;
                db::audit(
                    db,
                    "balance_unknown",
                    json!({"address":a,"balance":old,"credit":credit,"debit":debit,
                    "block":first.block,"tx":first.tx,"reason":"记录的余额不够支付链上转账，重新读取"}),
                )?;
                continue;
            };
            g.balances.insert(a.clone(), balance);
            if !self.excluded.contains(&a)
                && old <= self.cfg.threshold
                && balance > self.cfg.threshold
            {
                let tx_url = bscscan_transaction_url(&first.tx)
                    .unwrap_or_else(|_| format!("https://bscscan.com/tx/{}", first.tx));
                let mut note = format!("跨过 {} U\n{tx_url}", self.cfg.threshold);
                if let Some(current) = catchup.and_then(|snapshot| snapshot.get(&a)) {
                    note.push_str(&format!("\n断线补报，当前已确认现金 {current} U"));
                }
                if g.notify(db, &a, &first.tx, first.time, false, &note)? {
                    sent.push(a);
                }
            }
        }
        Ok(sent)
    }
}

/// The account's part, as alerts name it. Before the first start of this version, a paper
/// ledger followed the signal group and a live one the list it kept elsewhere.
fn permission(
    live: bool,
    followed: Option<&follow::List>,
    muted: bool,
    a: &str,
    account: &Account,
) -> &'static str {
    if muted {
        return "已屏蔽";
    }
    let follows = match followed {
        Some(list) => list.contains(a),
        None => !live && account.paper_signal,
    };
    match (follows, live) {
        (true, true) => "实盘跟单",
        (true, false) => "模拟跟单",
        (false, _) => "仅观察",
    }
}

/// The account's display name read from its saved alert context, if one was recorded.
/// "name · group · …". An account without a name starts with the dot.
pub fn context_name(c: &Connection, wallet: &str) -> Result<Option<String>> {
    let Some(context) = db::get::<String>(c, &format!("context:{wallet}"))? else {
        return Ok(None);
    };
    if context.starts_with('·') {
        return Ok(None);
    }
    let raw = context
        .split(" · ")
        .next()
        .map(str::trim)
        .unwrap_or_default();
    let name = clip(raw, 20);
    Ok((!name.is_empty()).then_some(name))
}

/// The account's display name from its saved context, or the start of its address.
pub fn display_name(c: &Connection, wallet: &str) -> Result<String> {
    Ok(context_name(c, wallet)?.unwrap_or_else(|| {
        wallet
            .get(..10)
            .map_or_else(|| wallet.to_owned(), |s| format!("{s}…"))
    }))
}
