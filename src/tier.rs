//! Intelligent 4-tier wallet monitoring, zero-balance frequency reduction, and instant auto-wake.
//!
//! Monitoring tier is strictly orthogonal to follow permission (`follow::IN_FORCE`) and risk limits:
//! - Downgrading a wallet to Low or Dormant NEVER unfollows it, removes it from `watch_graph`,
//!   or drops it from real-time chain fill / USDT transfer listening.
//! - Waking a wallet NEVER auto-enables live copy trading or alters any risk parameter.
//! - Setting `TierConfig.enabled = false` disables smart frequency reduction immediately and
//!   restores full legacy monitoring across all watched wallets.
use crate::{
    config::{Config, Watchlist},
    db, follow,
    monitor::Graph,
    orders::Portfolio,
    risk::Refused,
    units::*,
};
use anyhow::{Result, bail};
use rusqlite::Connection;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};

/// `kv` key storing operator-tunable smart dormancy configuration.
pub const CFG_KEY: &str = "monitor_tier_cfg";
/// `kv` prefix storing per-wallet durable monitoring state (`wallet_mon:{addr}`).
pub const WALLET_PREFIX: &str = "wallet_mon:";
/// Hold window after a wake event so newly woken accounts stay Normal/Priority while re-verified.
const WAKE_HOLD_MS: i64 = 30 * 60_000;
/// Active trading recency window qualifying a wallet for Priority monitoring.
const PRIORITY_ACTIVE_MS: i64 = 30 * 60_000;
/// Base and maximum failure backoff for signer REST polling.
const FAIL_BASE_MS: i64 = 30_000;
const FAIL_MAX_MS: i64 = 15 * 60_000;
/// Cooldown between repeated sustained-failure alerts for the same wallet.
const FAIL_ALERT_COOLDOWN_MS: i64 = 6 * 3_600_000;
/// Cooldown for coverage-degradation alerts.
const COVERAGE_ALERT_COOLDOWN_MS: i64 = 3_600_000;

fn default_true() -> bool {
    true
}
fn default_low_idle_hours() -> u32 {
    24
}
fn default_dormant_idle_days() -> u32 {
    7
}
fn default_normal_poll_secs() -> u64 {
    60
}
fn default_low_poll_mins() -> u64 {
    30
}
fn default_dormant_poll_hours() -> u64 {
    6
}
fn default_low_balance_mins() -> u64 {
    15
}
fn default_dormant_balance_mins() -> u64 {
    60
}
fn default_signer_concurrency() -> usize {
    2
}

/// Configurable smart-dormancy and background polling schedule.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct TierConfig {
    /// Master switch: `false` disables smart frequency reduction and restores full monitoring.
    #[serde(default = "default_true")]
    pub enabled: bool,
    /// Hours of continuous confirmed zero balance + no activity before entering Low tier.
    #[serde(default = "default_low_idle_hours")]
    pub low_idle_hours: u32,
    /// Days of continuous confirmed zero balance + no activity before watch-only enters Dormant.
    #[serde(default = "default_dormant_idle_days")]
    pub dormant_idle_days: u32,
    /// Signer REST poll interval (seconds) for Normal wallets.
    #[serde(default = "default_normal_poll_secs")]
    pub normal_poll_secs: u64,
    /// Signer REST poll interval (minutes) for Low-frequency wallets.
    #[serde(default = "default_low_poll_mins")]
    pub low_poll_mins: u64,
    /// Signer REST poll interval (hours) for Dormant wallets.
    #[serde(default = "default_dormant_poll_hours")]
    pub dormant_poll_hours: u64,
    /// Balance audit interval (minutes) for risk-free Low wallets.
    #[serde(default = "default_low_balance_mins")]
    pub low_balance_mins: u64,
    /// Balance audit interval (minutes) for risk-free Dormant watch-only wallets.
    #[serde(default = "default_dormant_balance_mins")]
    pub dormant_balance_mins: u64,
    /// Bounded concurrency for background signer REST polling (1..=4).
    #[serde(default = "default_signer_concurrency")]
    pub signer_concurrency: usize,
}

impl Default for TierConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            low_idle_hours: default_low_idle_hours(),
            dormant_idle_days: default_dormant_idle_days(),
            normal_poll_secs: default_normal_poll_secs(),
            low_poll_mins: default_low_poll_mins(),
            dormant_poll_hours: default_dormant_poll_hours(),
            low_balance_mins: default_low_balance_mins(),
            dormant_balance_mins: default_dormant_balance_mins(),
            signer_concurrency: default_signer_concurrency(),
        }
    }
}

impl TierConfig {
    pub fn load(c: &Connection) -> Result<Self> {
        Ok(db::get::<Self>(c, CFG_KEY)?.unwrap_or_default())
    }
    pub fn validate(&self) -> Result<()> {
        if !(1..=720).contains(&self.low_idle_hours) {
            bail!(Refused("低频空闲阈值须在 1 到 720 小时之间".into()));
        }
        if !(1..=90).contains(&self.dormant_idle_days) {
            bail!(Refused("休眠空闲阈值须在 1 到 90 天之间".into()));
        }
        if (self.dormant_idle_days as u64) * 24 < self.low_idle_hours as u64 {
            bail!(Refused("休眠空闲天数不能小于低频空闲小时数".into()));
        }
        if !(5..=3600).contains(&self.normal_poll_secs) {
            bail!(Refused("正常补查间隔须在 5 到 3600 秒之间".into()));
        }
        if !(1..=1440).contains(&self.low_poll_mins) {
            bail!(Refused("低频补查间隔须在 1 到 1440 分钟之间".into()));
        }
        if !(1..=168).contains(&self.dormant_poll_hours) {
            bail!(Refused("休眠补查间隔须在 1 到 168 小时之间".into()));
        }
        if !(1..=1440).contains(&self.low_balance_mins) {
            bail!(Refused("低频余额核对间隔须在 1 到 1440 分钟之间".into()));
        }
        if !(5..=1440).contains(&self.dormant_balance_mins) {
            bail!(Refused("休眠余额核对间隔须在 5 到 1440 分钟之间".into()));
        }
        if !(1..=4).contains(&self.signer_concurrency) {
            bail!(Refused("后台并发数须在 1 到 4 之间".into()));
        }
        Ok(())
    }
    pub fn save(&self, c: &Connection, by: &str) -> Result<()> {
        self.validate()?;
        let old = Self::load(c)?;
        db::put(c, CFG_KEY, self)?;
        // BUG 23: When disabling smart dormancy (`enabled: true -> false`), immediately clear
        // stale long-interval `next_poll_ms` / `next_balance_ms` timers so every wallet resumes
        // full monitoring on the very next cycle instead of staying asleep for hours.
        if old.enabled && !self.enabled {
            let states = WalletMonitor::load_all(c)?;
            for (addr, mut st) in states {
                if st.next_poll_ms > 0 || st.next_balance_ms > 0 {
                    st.next_poll_ms = 0;
                    st.next_balance_ms = 0;
                    st.save_one(c, &addr)?;
                }
            }
        }
        db::audit(
            c,
            "monitor_tier_cfg",
            json!({"by": by, "from": old, "to": self}),
        )?;
        Ok(())
    }
    pub fn low_idle_ms(&self) -> i64 {
        (self.low_idle_hours as i64).saturating_mul(3_600_000)
    }
    pub fn dormant_idle_ms(&self) -> i64 {
        (self.dormant_idle_days as i64).saturating_mul(86_400_000)
    }
    pub fn poll_interval_ms(&self, tier: Tier) -> i64 {
        if !self.enabled {
            return (self.normal_poll_secs as i64).saturating_mul(1000);
        }
        match tier {
            Tier::Priority => (self.normal_poll_secs.min(30) as i64).saturating_mul(1000),
            Tier::Normal => (self.normal_poll_secs as i64).saturating_mul(1000),
            Tier::Low => (self.low_poll_mins as i64).saturating_mul(60_000),
            Tier::Dormant => (self.dormant_poll_hours as i64).saturating_mul(3_600_000),
        }
    }
    pub fn balance_interval_ms(&self, tier: Tier) -> i64 {
        if !self.enabled {
            return 0;
        }
        match tier {
            Tier::Priority | Tier::Normal => 0,
            Tier::Low => (self.low_balance_mins as i64).saturating_mul(60_000),
            Tier::Dormant => (self.dormant_balance_mins as i64).saturating_mul(60_000),
        }
    }
    fn balance_max_age_ms(&self, current_tier: Tier) -> i64 {
        match current_tier {
            Tier::Priority | Tier::Normal => 10 * 60_000,
            Tier::Low => (self.low_balance_mins as i64)
                .saturating_mul(2)
                .max(30)
                .saturating_mul(60_000),
            Tier::Dormant => (self.dormant_balance_mins as i64)
                .saturating_mul(2)
                .max(120)
                .saturating_mul(60_000),
        }
    }
}

/// Monitoring tier (independent of follow permission and risk controls).
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "snake_case")]
pub enum Tier {
    Priority = 0,
    #[default]
    Normal = 1,
    Low = 2,
    Dormant = 3,
}

impl Tier {
    pub fn code(self) -> &'static str {
        match self {
            Self::Priority => "priority",
            Self::Normal => "normal",
            Self::Low => "low",
            Self::Dormant => "dormant",
        }
    }
    pub fn label(self) -> &'static str {
        match self {
            Self::Priority => "重点监控",
            Self::Normal => "正常监控",
            Self::Low => "低频监控",
            Self::Dormant => "长期休眠",
        }
    }
    pub fn icon(self) -> &'static str {
        match self {
            Self::Priority => "🟢",
            Self::Normal => "🔵",
            Self::Low => "🟡",
            Self::Dormant => "⚪",
        }
    }
}

/// Per-wallet durable monitoring state stored at `kv["wallet_mon:{addr}"]`.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct WalletMonitor {
    #[serde(default)]
    pub tier: Tier,
    #[serde(default)]
    pub reason: String,
    /// Two most recent DISTINCT confirmed block heights where raw `Amount == ZERO` was observed.
    #[serde(default)]
    pub zero_balance_blocks: Vec<u64>,
    #[serde(default)]
    pub balance_block: u64,
    #[serde(default)]
    pub balance_checked_ms: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub zero_since_ms: Option<i64>,
    #[serde(default)]
    pub next_poll_ms: i64,
    #[serde(default)]
    pub next_balance_ms: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wake_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_wake_ms: Option<i64>,
    #[serde(default)]
    pub last_wake_day: i64,
    #[serde(default)]
    pub last_alert_fail_ms: i64,
    #[serde(default)]
    pub alerted_failing: bool,
}

impl WalletMonitor {
    pub fn load_one(c: &Connection, addr: &str) -> Result<Self> {
        Ok(db::get::<Self>(c, &format!("{WALLET_PREFIX}{addr}"))?.unwrap_or_default())
    }
    pub fn save_one(&self, c: &Connection, addr: &str) -> Result<()> {
        db::put(c, &format!("{WALLET_PREFIX}{addr}"), self)
    }
    pub fn load_all(c: &Connection) -> Result<BTreeMap<String, Self>> {
        let mut out = BTreeMap::new();
        let start = (WALLET_PREFIX.len() + 1) as i64;
        let upper = format!("{};", &WALLET_PREFIX[..WALLET_PREFIX.len() - 1]);
        let mut q =
            c.prepare_cached("SELECT substr(key,?1), value FROM kv WHERE key>?2 AND key<?3")?;
        for row in q.query_map(rusqlite::params![start, WALLET_PREFIX, upper], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
        })? {
            let (wallet, raw) = row?;
            if let Ok(st) = serde_json::from_str::<Self>(&raw) {
                out.insert(wallet, st);
            }
        }
        Ok(out)
    }
    pub fn has_two_distinct_zero_blocks(&self) -> bool {
        self.zero_balance_blocks.len() >= 2
            && self.zero_balance_blocks[0] != self.zero_balance_blocks[1]
    }
}

/// Live evaluated classification and metadata for one watched wallet.
#[derive(Clone, Debug)]
pub struct WalletEval {
    pub tier: Tier,
    pub reason: String,
    pub has_our_position: bool,
    pub has_pending_order: bool,
    pub has_exit_gap: bool,
    pub has_target_position: bool,
    pub has_reconcile_issue: bool,
    pub state: WalletMonitor,
}

/// Aggregate summary for Web Console header and Telegram `/monitor` & `/check`.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct TierSummary {
    pub total_accounts: usize,
    pub follow_count: usize,
    pub follow_limit: usize,
    pub priority: usize,
    pub normal: usize,
    pub low: usize,
    pub dormant: usize,
    pub woken_today: usize,
    pub pending_count: usize,
    pub error_count: usize,
    pub last_full_sweep_ms: Option<i64>,
}

/// Full evaluated monitoring snapshot across all accounts in `watch_graph`.
pub struct MonitorSnapshot {
    pub config: TierConfig,
    pub wallets: BTreeMap<String, WalletEval>,
    pub summary: TierSummary,
}

/// Records a reliably confirmed balance observation at `block` for `addr`.
/// Uses raw 18-decimal `Amount` (never rounded display values). Returns `true` if a Low/Dormant
/// wallet was automatically woken because its balance became non-zero.
pub fn record_balance_observation(
    c: &Connection,
    addr: &str,
    amount: Amount,
    block: u64,
    time: i64,
    tcfg: &TierConfig,
    emit_alert: bool,
) -> Result<bool> {
    let mut st = WalletMonitor::load_one(c, addr)?;
    if block > 0 && block < st.balance_block {
        return Ok(false);
    }
    st.balance_block = block;
    st.balance_checked_ms = time;
    if amount > ZERO {
        let was_sleeping = matches!(st.tier, Tier::Low | Tier::Dormant);
        st.zero_balance_blocks.clear();
        st.zero_since_ms = None;
        st.next_balance_ms = 0;
        if was_sleeping {
            st.tier = Tier::Priority;
            st.reason = "自动唤醒：检测到余额非零".to_owned();
            st.wake_reason = Some(format!("确认余额 {} U", short(amount)));
            st.next_poll_ms = 0;
            st.last_wake_ms = Some(time);
            st.last_wake_day = beijing_day(time);
        } else if st.tier == Tier::Low || st.tier == Tier::Dormant {
            st.tier = Tier::Normal;
        }
        st.save_one(c, addr)?;
        if was_sleeping && emit_alert {
            emit_wake_alert(
                c,
                addr,
                &format!("确认余额变为 {} U（区块 {block}）", short(amount)),
                "balance",
                time,
            )?;
        }
        return Ok(was_sleeping);
    }
    // Raw Amount == ZERO: record distinct confirmed block height.
    if block > 0 && !st.zero_balance_blocks.contains(&block) {
        st.zero_balance_blocks.push(block);
        st.zero_balance_blocks.sort_unstable();
        if st.zero_balance_blocks.len() > 2 {
            let drain = st.zero_balance_blocks.len() - 2;
            st.zero_balance_blocks.drain(..drain);
        }
    }
    if st.zero_since_ms.is_none() {
        st.zero_since_ms = Some(time);
    }
    let bal_step = tcfg.balance_interval_ms(st.tier);
    st.next_balance_ms = if bal_step > 0 {
        time.saturating_add(bal_step)
    } else {
        0
    };
    st.save_one(c, addr)?;
    Ok(false)
}

/// Immediately wakes a wallet into Priority verification without changing follow permissions or risk.
/// Returns `true` if the wallet was previously in `Low` or `Dormant` state.
pub fn wake_wallet(
    c: &Connection,
    addr: &str,
    reason: &str,
    trigger_kind: &str,
    time: i64,
    emit_alert: bool,
) -> Result<bool> {
    let a = address(addr)?;
    let mut st = WalletMonitor::load_one(c, &a)?;
    let was_sleeping = matches!(st.tier, Tier::Low | Tier::Dormant);
    st.tier = Tier::Priority;
    st.reason = format!("已唤醒：{reason}");
    st.wake_reason = Some(reason.to_owned());
    st.next_poll_ms = 0;
    st.next_balance_ms = 0;
    st.last_wake_ms = Some(time);
    st.last_wake_day = beijing_day(time);
    if matches!(trigger_kind, "deposit" | "fill" | "shares" | "balance") {
        st.zero_balance_blocks.clear();
        st.zero_since_ms = None;
    }
    st.save_one(c, &a)?;
    if was_sleeping || matches!(trigger_kind, "manual" | "refresh") {
        db::audit(
            c,
            "wallet_wake",
            json!({
                "address": a,
                "kind": trigger_kind,
                "reason": reason,
                "from_sleeping": was_sleeping,
            }),
        )?;
    }
    if was_sleeping && emit_alert {
        emit_wake_alert(c, &a, reason, trigger_kind, time)?;
    }
    Ok(was_sleeping)
}

/// Queues an immediate manual refresh for a wallet without altering follow permissions or risk.
pub fn request_refresh(c: &Connection, addr: &str, by: &str, time: i64) -> Result<()> {
    let a = address(addr)?;
    let mut st = WalletMonitor::load_one(c, &a)?;
    st.next_poll_ms = 0;
    st.next_balance_ms = 0;
    st.wake_reason = Some(format!("手动立即刷新（{by}）"));
    if matches!(st.tier, Tier::Low | Tier::Dormant) {
        st.tier = Tier::Priority;
        st.reason = format!("手动刷新（{by}）");
        st.last_wake_ms = Some(time);
        st.last_wake_day = beijing_day(time);
    }
    st.save_one(c, &a)?;
    db::audit(c, "wallet_refresh", json!({"address": a, "by": by}))?;
    Ok(())
}

/// Fast-path hook called when a watched account receives a USDT deposit.
/// Wakes Low/Dormant wallets immediately; clears zero-balance streak if already active.
pub fn on_deposit(c: &Connection, addr: &str, amount: Amount, time: i64) -> Result<bool> {
    if amount == ZERO {
        return Ok(false);
    }
    let st = WalletMonitor::load_one(c, addr)?;
    if matches!(st.tier, Tier::Low | Tier::Dormant) {
        return wake_wallet(
            c,
            addr,
            &format!("收到 USDT 转入 {} U", short(amount)),
            "deposit",
            time,
            true,
        );
    }
    if !st.zero_balance_blocks.is_empty() || st.zero_since_ms.is_some() {
        let mut next = st;
        next.zero_balance_blocks.clear();
        next.zero_since_ms = None;
        next.next_balance_ms = 0;
        next.save_one(c, addr)?;
    }
    Ok(false)
}

/// Fast-path hook called on chain fills or non-zero target holdings.
/// Zero SQLite writes when the wallet is already Priority/Normal (keeps trade hot path <1 ms).
pub fn on_chain_activity(
    c: &Connection,
    addr: &str,
    reason: &str,
    trigger_kind: &str,
    time: i64,
) -> Result<bool> {
    let st = WalletMonitor::load_one(c, addr)?;
    if matches!(st.tier, Tier::Low | Tier::Dormant) {
        return wake_wallet(c, addr, reason, trigger_kind, time, true);
    }
    Ok(false)
}

fn emit_wake_alert(
    c: &Connection,
    addr: &str,
    reason: &str,
    trigger_kind: &str,
    time: i64,
) -> Result<()> {
    if follow::is_muted(c, addr)? {
        return Ok(());
    }
    let day = beijing_day(time);
    let key = format!("wake:{day}:{addr}:{trigger_kind}");
    let who = match crate::monitor::context_name(c, addr)? {
        Some(name) => format!("{name} {addr}"),
        None => addr.to_owned(),
    };
    let followed = follow::has(c, addr)?.unwrap_or(false);
    let role = if followed { "跟单中" } else { "仅观察" };
    let portfolio = predict_portfolio_url(addr)
        .map(|u| format!("\n{u}"))
        .unwrap_or_default();
    let body = format!(
        "{who}\n状态：{role} · 已自动唤醒并加入优先核验队列\n触发原因：{reason}{portfolio}\n说明：唤醒仅恢复监控核验频率，不会自动开启或更改原有跟单授权与风控。"
    );
    db::emit(c, &key, "自动唤醒", time, &body)?;
    Ok(())
}

/// Evaluates all accounts in `watch_graph` and computes current 4-tier classification + summary.
pub fn evaluate_all(
    c: &Connection,
    cfg: &Config,
    w: &Watchlist,
    t: i64,
) -> Result<MonitorSnapshot> {
    let tcfg = TierConfig::load(c)?;
    let g = Graph::load(c, w)?;
    let followed = follow::list(c, cfg, w)?;
    let muted = follow::muted(c)?;
    let bets = follow::last_bets_at(c, t)?;
    let act_statuses = follow::activity_statuses(c)?;
    let stored = WalletMonitor::load_all(c)?;
    let pf = Portfolio::load(c, cfg, t)?;
    let reorg = db::flag(c, "reorg")?;
    let rpc_ok = db::get::<bool>(c, "health:BSC RPC")?.unwrap_or(true);
    let pos_ok = db::get::<bool>(c, "health:持仓核对")?.unwrap_or(true);

    // 1. Our open positions (even for unfollowed/zero-balance wallets).
    let mut our_pos = BTreeSet::<String>::new();
    for pos in pf.positions.values().filter(|p| p.qty > ZERO) {
        our_pos.insert(pos.leader.clone());
    }

    // 2. Pending / unknown orders by leader (extract leader from intents.data JSON).
    let mut pending_leaders = BTreeSet::<String>::new();
    {
        let mut q =
            c.prepare_cached("SELECT data FROM intents WHERE status IN ('UNKNOWN','PENDING')")?;
        for row in q.query_map([], |r| r.get::<_, String>(0))? {
            if let Ok(v) = serde_json::from_str::<Value>(&row?)
                && let Some(l) = v.get("leader").and_then(Value::as_str)
                && !l.is_empty()
            {
                pending_leaders.insert(l.to_owned());
            }
        }
    }

    // 3. Unresolved exit gaps by leader.
    let mut exit_gap_leaders = BTreeSet::<String>::new();
    {
        let mut q =
            c.prepare_cached("SELECT value FROM kv WHERE key>'exit_gap:' AND key<'exit_gap;'")?;
        for row in q.query_map([], |r| r.get::<_, String>(0))? {
            if let Ok(v) = serde_json::from_str::<Value>(&row?)
                && let Some(l) = v.get("leader").and_then(Value::as_str)
            {
                exit_gap_leaders.insert(l.to_owned());
            }
        }
    }

    // 4. Target non-zero share holdings in active markets (both `holdings:*` and `target:*`).
    let mut target_pos = BTreeSet::<String>::new();
    let active_markets = db::markets_ending_after(c, t - 60_000)?;
    let mut held = |raw: &str| {
        if let Ok(v) = serde_json::from_str::<Value>(raw)
            && let Some(entries) = v.get("entries").and_then(Value::as_object)
        {
            for (addr, arr) in entries {
                if let Some(pair) = arr.as_array()
                    && pair.len() == 2
                {
                    let u = pair[0]
                        .as_str()
                        .and_then(|s| s.parse::<Amount>().ok())
                        .unwrap_or(ZERO);
                    let d = pair[1]
                        .as_str()
                        .and_then(|s| s.parse::<Amount>().ok())
                        .unwrap_or(ZERO);
                    if u > ZERO || d > ZERO {
                        target_pos.insert(addr.clone());
                    }
                }
            }
        }
    };
    // These rows are kept for every market ever traded. With a current market known, read
    // that market's rows only: this runs several times a second beside the fill decisions.
    if active_markets.is_empty() {
        let mut q =
            c.prepare_cached("SELECT value FROM kv WHERE key>'holdings:' AND key<'holdings;'")?;
        let mut rows = q.query([])?;
        while let Some(r) = rows.next()? {
            held(r.get_ref(0)?.as_str()?);
        }
    } else {
        let mut q = c.prepare_cached("SELECT value FROM kv WHERE key=?")?;
        for id in &active_markets {
            let mut rows = q.query([format!("holdings:{id}")])?;
            if let Some(r) = rows.next()? {
                held(r.get_ref(0)?.as_str()?);
            }
        }
    }
    // Also inspect `target:{market}:{wallet}` for active markets so fresh fills immediately protect.
    let mut tracked = |addr: &str, raw: &str| {
        if let Ok(v) = serde_json::from_str::<Value>(raw) {
            let u = v["up"]
                .as_str()
                .and_then(|s| s.parse::<Amount>().ok())
                .unwrap_or(ZERO);
            let d = v["down"]
                .as_str()
                .and_then(|s| s.parse::<Amount>().ok())
                .unwrap_or(ZERO);
            if u > ZERO || d > ZERO {
                target_pos.insert(addr.to_owned());
            }
        }
    };
    if active_markets.is_empty() {
        let mut q = c.prepare_cached(
            "SELECT substr(key,8), value FROM kv WHERE key>'target:' AND key<'target;'",
        )?;
        let mut rows = q.query([])?;
        while let Some(r) = rows.next()? {
            if let Some((_, addr)) = r.get_ref(0)?.as_str()?.split_once(':') {
                tracked(addr, r.get_ref(1)?.as_str()?);
            }
        }
    } else {
        let mut q =
            c.prepare_cached("SELECT substr(key,?1), value FROM kv WHERE key>?2 AND key<?3")?;
        for id in &active_markets {
            let (from, to) = (format!("target:{id}:"), format!("target:{id};"));
            let mut rows = q.query(rusqlite::params![from.len() as i64 + 1, from, to])?;
            while let Some(r) = rows.next()? {
                tracked(r.get_ref(0)?.as_str()?, r.get_ref(1)?.as_str()?);
            }
        }
    }

    let today = beijing_day(t);
    let mut wallets = BTreeMap::new();
    let mut summary = TierSummary {
        total_accounts: g.accounts.len(),
        follow_count: followed.iter().filter(|a| !muted.contains(*a)).count(),
        follow_limit: follow::MOST,
        ..Default::default()
    };
    let mut min_checked_ms: Option<i64> = None;
    let mut all_checked = true;

    for addr in g.accounts.keys() {
        let is_followed = followed.contains(addr);
        let is_muted = muted.contains(addr);
        let st = stored.get(addr).cloned().unwrap_or_default();
        let bet = bets.get(addr);
        let act_st = act_statuses.get(addr);
        let act_state = follow::activity_state(bet, act_st);
        let last_act_ms = bet
            .and_then(follow::LastBet::latest_detail)
            .map(|(ms, _, _)| ms);

        let has_our_position = our_pos.contains(addr);
        let has_pending_order = pending_leaders.contains(addr);
        let has_exit_gap = exit_gap_leaders.contains(addr);
        let has_target_position = target_pos.contains(addr);
        let has_reconcile_issue = matches!(act_state, "fail" | "partial_fail");

        let raw_balance = g.balances.get(addr).copied();
        let max_age = tcfg.balance_max_age_ms(st.tier);
        let balance_fresh =
            st.balance_checked_ms > 0 && t.saturating_sub(st.balance_checked_ms) <= max_age;
        let ever_checked_ok = act_st.is_some_and(|s| {
            s.last_ok_ms.is_some() && s.v1_ok == Some(true) && s.v2_ok == Some(true)
        });
        let recent_wake = st.wake_reason.is_some()
            || st
                .last_wake_ms
                .is_some_and(|w_ms| t.saturating_sub(w_ms) < WAKE_HOLD_MS);

        let (tier, reason) = classify_one(ClassifyInput {
            tcfg: &tcfg,
            now_ms: t,
            is_followed,
            has_our_position,
            has_pending_order,
            has_exit_gap,
            has_target_position,
            has_reconcile_issue,
            raw_balance,
            balance_fresh,
            two_zero_blocks: st.has_two_distinct_zero_blocks(),
            zero_since_ms: st.zero_since_ms,
            last_act_ms,
            ever_checked_ok,
            wake_reason: st.wake_reason.as_deref(),
            recent_wake,
            reorg,
            rpc_ok,
            pos_ok,
        });

        if !is_muted {
            match tier {
                Tier::Priority => summary.priority += 1,
                Tier::Normal => summary.normal += 1,
                Tier::Low => summary.low += 1,
                Tier::Dormant => summary.dormant += 1,
            }
            if st.last_wake_day == today && st.last_wake_ms.is_some() {
                summary.woken_today += 1;
            }
            if act_state == "pending" {
                summary.pending_count += 1;
            }
            if matches!(act_state, "fail" | "partial_fail") {
                summary.error_count += 1;
            }
            if let Some(checked) = act_st.map(|s| s.last_checked_ms).filter(|&ms| ms > 0) {
                min_checked_ms = Some(min_checked_ms.map_or(checked, |old| old.min(checked)));
            } else {
                all_checked = false;
            }
        }

        let mut updated_state = st;
        updated_state.tier = tier;
        updated_state.reason = reason.clone();
        wallets.insert(
            addr.clone(),
            WalletEval {
                tier,
                reason,
                has_our_position,
                has_pending_order,
                has_exit_gap,
                has_target_position,
                has_reconcile_issue,
                state: updated_state,
            },
        );
    }
    if all_checked {
        summary.last_full_sweep_ms = min_checked_ms;
    }

    Ok(MonitorSnapshot {
        config: tcfg,
        wallets,
        summary,
    })
}

struct ClassifyInput<'a> {
    tcfg: &'a TierConfig,
    now_ms: i64,
    is_followed: bool,
    has_our_position: bool,
    has_pending_order: bool,
    has_exit_gap: bool,
    has_target_position: bool,
    has_reconcile_issue: bool,
    raw_balance: Option<Amount>,
    balance_fresh: bool,
    two_zero_blocks: bool,
    zero_since_ms: Option<i64>,
    last_act_ms: Option<i64>,
    ever_checked_ok: bool,
    wake_reason: Option<&'a str>,
    recent_wake: bool,
    reorg: bool,
    rpc_ok: bool,
    pos_ok: bool,
}

fn classify_one(x: ClassifyInput<'_>) -> (Tier, String) {
    // 1. Priority tier: any open risk, target holdings, active wake, or very recent trades.
    if x.has_our_position {
        return (Tier::Priority, "我方存在关联持仓".into());
    }
    if x.has_pending_order {
        return (Tier::Priority, "存在未决或未知状态订单".into());
    }
    if x.has_exit_gap {
        return (Tier::Priority, "存在未处理退出差额".into());
    }
    if x.has_target_position {
        return (Tier::Priority, "目标持有相关市场份额".into());
    }
    if let Some(why) = x.wake_reason {
        return (Tier::Priority, format!("已唤醒待核验：{why}"));
    }
    if x.has_reconcile_issue {
        return (Tier::Priority, "存在查询或对账异常".into());
    }
    if x.last_act_ms
        .is_some_and(|ms| x.now_ms.saturating_sub(ms) <= PRIORITY_ACTIVE_MS)
    {
        return (Tier::Priority, "近期活跃（30 分钟内有成交）".into());
    }

    // 2. Master fallback switch: disabling smart dormancy restores full Normal monitoring.
    if !x.tcfg.enabled {
        return (Tier::Normal, "智能降频已关闭（完整监控）".into());
    }

    // 3. Strict safety guards before ANY downgrade to Low or Dormant.
    if x.reorg || !x.rpc_ok || !x.pos_ok {
        return (Tier::Normal, "链重组或数据源核验中，暂不降频".into());
    }
    let Some(bal) = x.raw_balance else {
        return (Tier::Normal, "余额未知，暂不降频".into());
    };
    if bal > ZERO {
        return (Tier::Normal, format!("存在非零余额（{} U）", short(bal)));
    }
    if !x.balance_fresh {
        return (Tier::Normal, "余额数据过期，等待重新核对".into());
    }
    if !x.two_zero_blocks {
        return (Tier::Normal, "零余额待两次不同区块高度确认".into());
    }
    if !x.ever_checked_ok {
        return (Tier::Normal, "尚未完成首次完整成交查询".into());
    }
    if x.recent_wake {
        return (Tier::Normal, "刚唤醒，保持正常监控观察期".into());
    }
    let low_idle_ms = x.tcfg.low_idle_ms();
    if x.last_act_ms
        .is_some_and(|ms| x.now_ms.saturating_sub(ms) < low_idle_ms)
    {
        return (
            Tier::Normal,
            format!("{} 小时内有成交活动", x.tcfg.low_idle_hours),
        );
    }
    let zero_elapsed = x.zero_since_ms.map_or(0, |z| x.now_ms.saturating_sub(z));
    if zero_elapsed < low_idle_ms {
        return (
            Tier::Normal,
            format!("连续零余额未满 {} 小时", x.tcfg.low_idle_hours),
        );
    }

    // 4. Dormant tier: watch-only accounts with 7+ days confirmed zero balance and no activity.
    let dormant_idle_ms = x.tcfg.dormant_idle_ms();
    if !x.is_followed
        && zero_elapsed >= dormant_idle_ms
        && x.last_act_ms
            .is_none_or(|ms| x.now_ms.saturating_sub(ms) >= dormant_idle_ms)
    {
        return (
            Tier::Dormant,
            format!("仅观察且连续 {} 天零余额无活动", x.tcfg.dormant_idle_days),
        );
    }

    // 5. Low-frequency tier: confirmed zero balance + idle >= low_idle_hours.
    if x.is_followed {
        (
            Tier::Low,
            format!(
                "跟单中·零余额低频补查（实时监听与持仓核验保持开启，每 {} 分钟补查）",
                x.tcfg.low_poll_mins
            ),
        )
    } else {
        (
            Tier::Low,
            format!(
                "连续确认零余额且 {} 小时无活动（每 {} 分钟补查）",
                x.tcfg.low_idle_hours, x.tcfg.low_poll_mins
            ),
        )
    }
}

/// Persists updated tier & next poll timestamp after a wallet completes a signer REST scan,
/// and emits deduplicated sustained-failure / recovery / coverage alerts.
#[allow(clippy::too_many_arguments)]
pub fn on_signer_poll_finished(
    c: &Connection,
    cfg: &Config,
    w: &Watchlist,
    addr: &str,
    v1_ok: bool,
    v2_ok: bool,
    err: Option<&str>,
    now_ms: i64,
) -> Result<()> {
    let snap = evaluate_all(c, cfg, w, now_ms)?;
    let tcfg = &snap.config;
    let eval = snap.wallets.get(addr);
    let tier = eval.map_or(Tier::Normal, |e| e.tier);
    let reason = eval.map_or_else(String::new, |e| e.reason.clone());
    let mut st = WalletMonitor::load_one(c, addr)?;
    st.tier = tier;
    st.reason = reason;
    let act_st = db::get::<follow::WalletActivityStatus>(c, &format!("activity_status:{addr}"))?;
    let fails = act_st.as_ref().map_or(0, |s| s.consecutive_failures);
    let full_ok = v1_ok && v2_ok;
    if full_ok {
        // Clear pending wake once verified cleanly; `last_wake_ms` keeps the 30-min grace hold.
        st.wake_reason = None;
        let step = tcfg.poll_interval_ms(tier);
        st.next_poll_ms = now_ms.saturating_add(step);
        if st.alerted_failing {
            st.alerted_failing = false;
            if !follow::is_muted(c, addr)? {
                let who = crate::monitor::context_name(c, addr)?
                    .map_or_else(|| addr.to_owned(), |n| format!("{n} {addr}"));
                let _ = db::emit(
                    c,
                    &format!("activity-recover:{}:{addr}", beijing_day(now_ms)),
                    "数据恢复",
                    now_ms,
                    &format!("{who}\nPredict V1/V2 成交查询已恢复正常。"),
                );
            }
        }
    } else {
        let shift = fails.saturating_sub(1).min(6);
        let backoff = (FAIL_BASE_MS.saturating_mul(1i64 << shift)).min(FAIL_MAX_MS);
        st.next_poll_ms = now_ms.saturating_add(backoff);
        if fails >= 3
            && now_ms.saturating_sub(st.last_alert_fail_ms) >= FAIL_ALERT_COOLDOWN_MS
            && !follow::is_muted(c, addr)?
        {
            st.alerted_failing = true;
            st.last_alert_fail_ms = now_ms;
            let who = crate::monitor::context_name(c, addr)?
                .map_or_else(|| addr.to_owned(), |n| format!("{n} {addr}"));
            let detail = err.unwrap_or("接口请求失败");
            let _ = db::emit(
                c,
                &format!("activity-fail:{}:{addr}", now_ms / FAIL_ALERT_COOLDOWN_MS),
                "持续查询失败",
                now_ms,
                &format!(
                    "{who}\n成交查询已连续失败 {fails} 次：{detail}\n已保留最近一次有效记录并继续退避重试。"
                ),
            );
        }
    }
    st.save_one(c, addr)?;

    // Coverage degradation check: alert (max once/hour) if >= 5 wallets and > 20% are failing.
    let active_total =
        snap.summary.priority + snap.summary.normal + snap.summary.low + snap.summary.dormant;
    if active_total >= 5 && snap.summary.error_count * 5 > active_total {
        let bucket = now_ms / COVERAGE_ALERT_COOLDOWN_MS;
        let _ = db::emit(
            c,
            &format!("coverage-degraded:{bucket}"),
            "监控覆盖异常",
            now_ms,
            &format!(
                "当前 {}/{} 个观察账号存在成交查询异常，请检查 Predict API 或网络状态。",
                snap.summary.error_count, active_total
            ),
        );
    }
    Ok(())
}

/// Priority-ordered bounded-concurrency scheduler for background signer REST polling.
/// Returns `(due_addresses, suggested_sleep_ms)`.
pub fn pick_due_signers(
    c: &Connection,
    cfg: &Config,
    w: &Watchlist,
    targets: &BTreeSet<String>,
    now_ms: i64,
    max_batch: usize,
) -> Result<(Vec<String>, u64)> {
    let snap = evaluate_all(c, cfg, w, now_ms)?;
    let muted = follow::muted(c)?;
    let followed = follow::list(c, cfg, w)?;
    let statuses = follow::activity_statuses(c)?;
    let mut due = Vec::new();
    let mut earliest_future: Option<i64> = None;

    for addr in targets {
        if muted.contains(addr) {
            continue;
        }
        let eval = snap.wallets.get(addr);
        let tier = eval.map_or(Tier::Normal, |e| e.tier);
        let wake_pending = eval.is_some_and(|e| e.state.wake_reason.is_some());
        let st_poll = eval.map_or(0, |e| e.state.next_poll_ms);
        let st_status = statuses.get(addr);
        let last_checked = st_status.map_or(0, |s| s.last_checked_ms);
        let failing = st_status.is_some_and(|s| s.consecutive_failures > 0);
        let never_checked = last_checked == 0;
        let interval = snap.config.poll_interval_ms(tier).max(1000);
        // BUG 23: When smart dormancy is disabled, bypass stale long-interval dormant `st_poll`
        // (unless actively in error backoff) and schedule by standard `normal_poll_secs`.
        let eff_poll = if snap.config.enabled || failing {
            st_poll
        } else {
            last_checked.saturating_add(interval).min(st_poll)
        };
        // Freshly woken wallets set `next_poll_ms = 0` so they are immediately due at rank #1,
        // while failed woken wallets obey exponential backoff (`eff_poll > now_ms`) without starving peers.
        let is_due = never_checked || eff_poll <= now_ms;
        if is_due {
            let overdue_ms = if never_checked {
                0
            } else {
                now_ms.saturating_sub(eff_poll)
            };
            // BUG 22: Anti-starvation fairness — any wallet overdue by >= 2× its own tier
            // poll interval is promoted ahead of fresh normal-cadence picks (sorted by highest
            // overdue multiple descending) so watch-only / lower-tier wallets can NEVER starve
            // indefinitely behind large numbers of followed wallets. Woken and never-checked
            // wallets always retain top priority.
            let starved =
                !wake_pending && !never_checked && overdue_ms >= interval.saturating_mul(2);
            let overdue_rank = if starved {
                // Higher overdue multiple -> smaller sort key -> picked first.
                let permille = overdue_ms
                    .saturating_mul(1000)
                    .checked_div(interval)
                    .unwrap_or(i64::MAX);
                i64::MAX.saturating_sub(permille)
            } else {
                0
            };
            // Priority order:
            // 1. Woken wallets
            // 2. Never-checked wallets (rapid first backfill)
            // 3. Starved wallets (overdue >= 2× tier interval, highest overdue multiple first)
            // 4. Tier rank (Priority < Normal < Low < Dormant)
            // 5. Followed before watch-only
            // 6. Oldest effective due timestamp
            due.push((
                !wake_pending,
                !never_checked,
                !starved,
                overdue_rank,
                tier as u8,
                !followed.contains(addr),
                eff_poll.min(last_checked),
                addr.clone(),
            ));
        } else {
            earliest_future = Some(earliest_future.map_or(eff_poll, |old| old.min(eff_poll)));
        }
    }
    due.sort();
    let batch_size = max_batch.max(1);
    let picked: Vec<String> = due
        .into_iter()
        .take(batch_size)
        .map(|(_, _, _, _, _, _, _, a)| a)
        .collect();
    if !picked.is_empty() {
        // Short pacing when urgent/never-checked work remains, otherwise gentle cadence.
        let fast = picked.iter().any(|a| {
            statuses.get(a).is_none_or(|s| s.last_checked_ms == 0)
                || snap
                    .wallets
                    .get(a)
                    .is_some_and(|e| e.state.wake_reason.is_some())
        });
        let pace = if fast {
            cfg.review_ms.min(1000)
        } else {
            cfg.review_ms.min(2000)
        };
        return Ok((picked, pace));
    }
    // BUG 21: Guard `clamp(min, max)` when `cfg.review_ms < 500` so small review intervals never panic.
    let max_ms = (cfg.review_ms as i64).max(1);
    let min_ms = 500i64.min(max_ms);
    let sleep_ms = earliest_future
        .map(|next| next.saturating_sub(now_ms).clamp(min_ms, max_ms) as u64)
        .unwrap_or(cfg.review_ms);
    Ok((Vec::new(), sleep_ms))
}

/// Selects which addresses need a `balanceOf` RPC query in the current block audit cycle.
/// When `TierConfig.enabled == false`, returns every address in `all_addrs` (full legacy audit).
/// Never fabricates `0` or updates `balance_block` for skipped watch-only Low/Dormant accounts.
pub fn select_balance_audit_targets(
    c: &Connection,
    cfg: &Config,
    w: &Watchlist,
    all_addrs: &BTreeSet<String>,
    g: &Graph,
    transfer_addrs: &BTreeSet<String>,
    now_ms: i64,
) -> Result<BTreeSet<String>> {
    let snap = evaluate_all(c, cfg, w, now_ms)?;
    if !snap.config.enabled {
        return Ok(all_addrs.clone());
    }
    let mut selected = BTreeSet::new();
    for addr in all_addrs {
        // Always audit seeds/candidates outside `accounts`, any address with transfers in range
        // and any without a known balance.
        if !g.accounts.contains_key(addr)
            || transfer_addrs.contains(addr)
            || !g.balances.contains_key(addr)
        {
            selected.insert(addr.clone());
            continue;
        }
        let Some(eval) = snap.wallets.get(addr) else {
            selected.insert(addr.clone());
            continue;
        };
        let bal_step = snap.config.balance_interval_ms(eval.tier);
        let due_low_dormant = matches!(eval.tier, Tier::Low | Tier::Dormant)
            && if eval.state.next_balance_ms > 0 {
                eval.state.next_balance_ms <= now_ms
            } else {
                now_ms.saturating_sub(eval.state.balance_checked_ms) >= bal_step
            };
        if matches!(eval.tier, Tier::Priority | Tier::Normal)
            || !eval.state.has_two_distinct_zero_blocks()
            || eval.state.balance_checked_ms == 0
            || due_low_dormant
        {
            selected.insert(addr.clone());
        }
    }
    Ok(selected)
}

/// Selects which accounts need `balanceOfBatch` share verification in `positions_once` for `market_id`.
/// Always includes ALL followed accounts (even zero-balance), ALL Priority & Normal accounts,
/// and any Low/Dormant watch-only account due for periodic sweep.
pub fn select_position_targets(
    c: &Connection,
    cfg: &Config,
    w: &Watchlist,
    all_targets: &BTreeSet<String>,
    market_id: &str,
    now_ms: i64,
) -> Result<Vec<String>> {
    let snap = evaluate_all(c, cfg, w, now_ms)?;
    if !snap.config.enabled {
        return Ok(all_targets.iter().cloned().collect());
    }
    let followed = follow::list(c, cfg, w)?;
    let mut out = Vec::with_capacity(all_targets.len());
    for addr in all_targets {
        if followed.contains(addr) {
            out.push(addr.clone());
            continue;
        }
        let Some(eval) = snap.wallets.get(addr) else {
            out.push(addr.clone());
            continue;
        };
        if matches!(eval.tier, Tier::Priority | Tier::Normal) {
            out.push(addr.clone());
            continue;
        }
        // Watch-only Low/Dormant accounts with zero exposure get periodic safety sweeps.
        let interval = snap.config.balance_interval_ms(eval.tier);
        let verified_at = db::get::<i64>(c, &format!("verified:{market_id}:{addr}"))?.unwrap_or(0);
        if verified_at == 0 || now_ms.saturating_sub(verified_at) >= interval {
            out.push(addr.clone());
        }
    }
    Ok(out)
}

/// Resolves a user query (exact address, prefix, or account name) into a watched account address.
pub fn resolve_watched_address(
    c: &Connection,
    w: &Watchlist,
    query: &str,
) -> Result<std::result::Result<(String, String), String>> {
    let raw = query.trim();
    if raw.is_empty() {
        return Ok(Err("请附上钱包地址或名称，例如 /wake 0x...".into()));
    }
    let g = Graph::load(c, w)?;
    if let Some(addr) = extract_wallet_address(raw) {
        if let Some(acc) = g.accounts.get(&addr) {
            return Ok(Ok((addr, clean(&acc.name))));
        }
        return Ok(Err(format!("观察名单里没有这个地址：{addr}")));
    }
    let needle = raw.to_ascii_lowercase();
    let matches: Vec<(String, String)> = g
        .accounts
        .iter()
        .filter(|(a, x)| {
            a.starts_with(&needle)
                || x.name.eq_ignore_ascii_case(raw)
                || (!x.name.is_empty() && x.name.to_ascii_lowercase().contains(&needle))
        })
        .map(|(a, x)| (a.clone(), clean(&x.name)))
        .collect();
    match matches.as_slice() {
        [] => Ok(Err(format!("找不到匹配的观察账号：{raw}"))),
        [one] => Ok(Ok(one.clone())),
        _ => Ok(Err(format!(
            "匹配到 {} 个账号，请直接输入完整地址",
            matches.len()
        ))),
    }
}

/// Telegram `/monitor` summary page.
pub fn monitor_page(c: &Connection, cfg: &Config, w: &Watchlist, t: i64) -> Result<String> {
    let snap = evaluate_all(c, cfg, w, t)?;
    let s = &snap.summary;
    let tc = &snap.config;
    let mode = if tc.enabled {
        format!(
            "已开启（低频 {}h/{}m，休眠 {}d/{}h，并发 {}）",
            tc.low_idle_hours,
            tc.low_poll_mins,
            tc.dormant_idle_days,
            tc.dormant_poll_hours,
            tc.signer_concurrency
        )
    } else {
        "已关闭（全部钱包完整监控）".to_owned()
    };
    let sweep = s.last_full_sweep_ms.map_or_else(
        || "尚未完成首轮全量巡检".to_owned(),
        |ms| format_activity_bjt(t, ms),
    );
    let trimmed = follow::historical_trimmed_audit(c)?;
    let mut text = format!(
        "【钱包监控资源与分层状态】\n\
         观察账号总数：{}\n\
         跟单账号：{} / {}\n\
         智能降频：{mode}\n\n\
         🟢 重点监控：{}\n\
         🔵 正常监控：{}\n\
         🟡 低频监控：{}\n\
         ⚪ 长期休眠：{}\n\n\
         今日自动唤醒：{}\n\
         等待首次查询：{}\n\
         查询异常：{}\n\
         最近完整巡检：{sweep}\n",
        s.total_accounts,
        s.follow_count,
        s.follow_limit,
        s.priority,
        s.normal,
        s.low,
        s.dormant,
        s.woken_today,
        s.pending_count,
        s.error_count,
    );
    if !trimmed.is_empty() {
        let count: usize = trimmed
            .iter()
            .filter_map(|v| v["dropped"].as_array().map(Vec::len))
            .sum();
        text.push_str(&format!(
            "\n⚠️ 历史审计提醒：旧版 50 上限曾在重启时移出 {count} 个账号，请在控制台“集群”页人工核对（不会自动重新跟单）。\n"
        ));
    }
    text.push_str("\n指令：/active 看活跃钱包，/sleeping 看低频与休眠，/wake 地址 手动唤醒，/refresh 地址 立即核验");
    Ok(text)
}

/// Telegram `/active` page listing Priority and Normal watched wallets.
pub fn active_page(c: &Connection, cfg: &Config, w: &Watchlist, t: i64) -> Result<String> {
    let snap = evaluate_all(c, cfg, w, t)?;
    let g = Graph::load(c, w)?;
    let followed = follow::list(c, cfg, w)?;
    let muted = follow::muted(c)?;
    let bets = follow::last_bets_at(c, t)?;
    let statuses = follow::activity_statuses(c)?;
    let mut rows: Vec<(u8, bool, String, &WalletEval)> = snap
        .wallets
        .iter()
        .filter(|(a, e)| !muted.contains(*a) && matches!(e.tier, Tier::Priority | Tier::Normal))
        .map(|(a, e)| (e.tier as u8, !followed.contains(a), a.clone(), e))
        .collect();
    rows.sort_by(|x, y| x.0.cmp(&y.0).then(x.1.cmp(&y.1)).then(x.2.cmp(&y.2)));
    let mut s = format!(
        "【活跃监控钱包】共 {} 个（🟢 重点 {} · 🔵 正常 {}）\n",
        rows.len(),
        snap.summary.priority,
        snap.summary.normal
    );
    if rows.is_empty() {
        s.push_str("当前无重点或正常监控钱包。");
        return Ok(s);
    }
    for (_, _, a, e) in rows {
        let name = g
            .accounts
            .get(&a)
            .map(|x| clip(&x.name, follow::NAME))
            .unwrap_or_default();
        let who = if name.is_empty() {
            a.clone()
        } else {
            format!("{name} {a}")
        };
        let role = if followed.contains(&a) {
            "跟单中"
        } else {
            "仅观察"
        };
        let cash = g
            .balances
            .get(&a)
            .map_or_else(|| "未知".to_owned(), |v| format!("{} U", short(*v)));
        let recent = follow::format_bet_time(t, bets.get(&a), statuses.get(&a));
        s.push_str(&format!(
            "{} {} · {who}\n  └ {role} · 余额 {cash} · 最近投注 {recent} · {}\n",
            e.tier.icon(),
            e.tier.label(),
            e.reason
        ));
    }
    Ok(s)
}

/// Telegram `/sleeping` page listing Low and Dormant watched wallets.
pub fn sleeping_page(c: &Connection, cfg: &Config, w: &Watchlist, t: i64) -> Result<String> {
    let snap = evaluate_all(c, cfg, w, t)?;
    let g = Graph::load(c, w)?;
    let followed = follow::list(c, cfg, w)?;
    let muted = follow::muted(c)?;
    let mut rows: Vec<(u8, String, &WalletEval)> = snap
        .wallets
        .iter()
        .filter(|(a, e)| !muted.contains(*a) && matches!(e.tier, Tier::Low | Tier::Dormant))
        .map(|(a, e)| (e.tier as u8, a.clone(), e))
        .collect();
    rows.sort_by(|x, y| x.0.cmp(&y.0).then(x.1.cmp(&y.1)));
    let mut s = format!(
        "【低频与休眠钱包】共 {} 个（🟡 低频 {} · ⚪ 休眠 {}）\n",
        rows.len(),
        snap.summary.low,
        snap.summary.dormant
    );
    if rows.is_empty() {
        s.push_str("当前没有进入低频或休眠状态的钱包。");
        return Ok(s);
    }
    for (_, a, e) in rows {
        let name = g
            .accounts
            .get(&a)
            .map(|x| clip(&x.name, follow::NAME))
            .unwrap_or_default();
        let who = if name.is_empty() {
            a.clone()
        } else {
            format!("{name} {a}")
        };
        let role = if followed.contains(&a) {
            "跟单中"
        } else {
            "仅观察"
        };
        let next = if e.state.next_poll_ms > 0 {
            format_activity_bjt(t, e.state.next_poll_ms)
        } else {
            "即将补查".to_owned()
        };
        s.push_str(&format!(
            "{} {} · {who}\n  └ {role} · 下次补查 {next} · {}\n",
            e.tier.icon(),
            e.tier.label(),
            e.reason
        ));
    }
    s.push_str("\n发送 /wake 地址 可立即唤醒，/refresh 地址 立即核验（不改跟单授权）");
    Ok(s)
}
