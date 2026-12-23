//! Confirmed USDT flow graph. Whom the bot copies is the follow list, kept apart from it.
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
                        format!(
                            "{} → {}\n{} U，{}，区块 {}\n{tx_url}",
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
        if let Some(line) = follow::discovered(db, cfg, a)? {
            info = format!("{info}\n{line}");
        }
        self.notify(db, a, "", time, true, &info)
    }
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
    pub fn candidate_recipient(&self, h: &Transfer, g: &Graph) -> bool {
        h.token == USDT
            && h.amount >= self.cfg.dust
            && h.from != h.to
            && !self.trusted.contains(&h.to)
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
            .chain(g.candidates.keys())
            .chain(g.accounts.keys())
            .map(String::as_str)
            .collect();
        for h in events {
            if h.token == USDT && h.amount >= self.cfg.dust && tracked.contains(h.from.as_str()) {
                tracked.insert(&h.to);
            }
        }
        let senders = tracked
            .into_iter()
            .map(str::to_owned)
            .collect::<BTreeSet<_>>();
        for h in events
            .iter()
            .filter(|h| h.token == USDT && h.amount >= self.cfg.dust && h.from != h.to)
        {
            let a = &h.from;
            if !senders.contains(a) || g.public.contains(a) || self.excluded.contains(a) {
                continue;
            }
            let dest = g.recent_recipients.entry(a.clone()).or_default();
            dest.retain(|_, stamp| *stamp >= h.time - window);
            dest.entry(h.to.clone())
                .and_modify(|t| *t = (*t).max(h.time))
                .or_insert(h.time);
            if dest.len() >= self.cfg.fanout && g.public.insert(a.clone()) {
                db::audit(
                    db,
                    "weak",
                    json!({"address":a,"recipients":dest.len(),
                    "window_ms":window,"reason":"多地址批量转出，暂停关联"}),
                )?;
                g.candidates
                    .retain(|addr, v| addr != a && !v.path.iter().any(|x| x.from == *a));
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
    fn trace(&self, db: &Connection, g: &mut Graph, h: &Transfer) -> Result<()> {
        if (g.contracts.contains(&h.from) && !g.accounts.contains_key(&h.from))
            || !self.candidate_recipient(h, g)
        {
            if !g.accounts.contains_key(&h.to) && !self.trusted.contains(&h.to) {
                db::audit(
                    db,
                    "weak",
                    json!({"reason":"排除地址、尘埃或公共路径","transfer":h}),
                )?;
            }
            return Ok(());
        }
        let mut path = vec![];
        if !self.trusted.contains(&h.from) {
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
        path.push(h.clone());
        let reason = if path.len() == 1 {
            "直接资金关联"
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
