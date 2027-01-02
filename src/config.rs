use crate::units::{Amount, ONE, ZERO, address};
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;

pub fn read_json<T: DeserializeOwned>(path: impl AsRef<Path>) -> Result<T> {
    let p = path.as_ref();
    serde_json::from_slice(&fs::read(p).with_context(|| format!("文件不可读 {}", p.display()))?)
        .with_context(|| format!("配置或输入无效 {}", p.display()))
}
pub const USDT: &str = "0x55d398326f99059ff775485246999027b3197955";
// Slots are (yieldBearing << 1) | negRisk. Source: @predictdotfun/sdk 1.3.8 AddressesByChainId[56].
pub const EXCHANGES: [&str; 4] = [
    "0x8bc070bedab741406f4b1eb65a72bee27894b689",
    "0x365fb81bd4a24d6303cd2f19c349de6894d8d58a",
    "0x6beb5a40c032afc305961162d8204cda16decfa5",
    "0x8a289d458f5a134ba40015085a8f50ffb681b41d",
];
/// Predict protocol (v2) contracts on BNB Mainnet (chainId 56). Source: @predictdotfun/sdk src/predict/Constants.ts.
pub const PREDICT_EXCHANGE: &str = "0x00000000009b45227835cf7dffe6385d4ee937cc";
pub const PREDICT_POSITION: &str = "0x00000000000b18e1d8f3f0e671490cd0c727b19c";
pub const PREDICT_GATEWAY: &str = "0x00000000002617c0f2effe3a27b1c482f9c41090";
/// Multicall3, which makes many reads for one request. It is at this address on every chain,
/// has no owner and cannot be changed. Source: github.com/mds1/multicall3.
pub const MULTICALL: &str = "0xca11bde05977b3631167028862be2a173976ca11";

pub fn is_exchange(addr: &str) -> bool {
    let lower = addr.to_ascii_lowercase();
    EXCHANGES.contains(&lower.as_str()) || lower == PREDICT_EXCHANGE
}

pub const EXCLUDED: [&str; 13] = [
    "0x0000000000000000000000000000000000000000",
    "0x000000000000000000000000000000000000dead",
    USDT,
    "0x41dce1a4b8fb5e6327701750af6231b7cd0b2a40",
    "0x9400f8ad57e9e0f352345935d6d3175975eb1d9f",
    "0xf64b0b318aaf83bd9071110af24d24445719a07f",
    "0xc3cf7c252f65e0d8d88537df96569ae94a7f1a6e",
    "0x22da1810b194ca018378464a58f6ac2b10c9d244",
    "0xbac849bb641841b44e965fb01a4bf5f074f84b4d",
    "0x845adb2c711129d4f3966735ed98a9f09fc4ce57",
    PREDICT_EXCHANGE,
    PREDICT_POSITION,
    PREDICT_GATEWAY,
];

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct Account {
    pub name: String,
    pub address: String,
    pub group: String,
    pub paper_signal: bool,
}
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Watchlist {
    pub chain_id: u64,
    pub accounts: Vec<Account>,
    pub funding_and_relay: Vec<String>,
    pub upstream_only: Vec<String>,
    pub shared_collection_only: Vec<String>,
    pub peripheral_only: Vec<String>,
    pub live_allowlist: Vec<String>,
}
impl Watchlist {
    pub fn load(path: impl AsRef<Path>) -> Result<Self> {
        Self::checked(path, false)
    }
    pub fn checked(path: impl AsRef<Path>, live: bool) -> Result<Self> {
        let setting = std::env::var("LIVE_ALLOWLIST").ok();
        Self::checked_with(path, live, setting.as_deref())
    }
    /// `allowlist` is the LIVE_ALLOWLIST setting, read in live mode only: `all` for every
    /// signal account, or addresses separated by commas. The live list comes from it or
    /// from the file, never from both, and never by default.
    pub fn checked_with(
        path: impl AsRef<Path>,
        live: bool,
        allowlist: Option<&str>,
    ) -> Result<Self> {
        let mut w: Self = read_json(path)?;
        ensure!(w.chain_id == 56, "仅支持 BSC 56");
        if !live {
            ensure!(w.live_allowlist.is_empty(), "模拟模式只接受空实盘名单");
        }
        ensure!(
            w.accounts.len() == 13
                && w.funding_and_relay.len()
                    + w.upstream_only.len()
                    + w.shared_collection_only.len()
                    == 24
                && w.peripheral_only.len() == 19,
            "初始地址分组不符"
        );
        let mut groups = BTreeMap::new();
        for a in &mut w.accounts {
            a.address = address(&a.address)?;
            ensure!(
                a.paper_signal == matches!(a.group.as_str(), "original9" | "related3"),
                "模拟权限与分组不符"
            );
            *groups.entry(a.group.clone()).or_insert(0) += 1;
        }
        ensure!(
            groups.get("original9") == Some(&9)
                && groups.get("related3") == Some(&3)
                && groups.get("indirect1") == Some(&1),
            "初始策略分组不符"
        );
        for a in w
            .funding_and_relay
            .iter_mut()
            .chain(&mut w.upstream_only)
            .chain(&mut w.shared_collection_only)
            .chain(&mut w.peripheral_only)
        {
            *a = address(a)?;
        }
        ensure!(w.seeds().len() == 56, "相关钱包去重后不足 56 个");
        let allowed = w.signals();
        if live {
            if let Some(setting) = allowlist.map(str::trim).filter(|s| !s.is_empty()) {
                ensure!(
                    w.live_allowlist.is_empty(),
                    "实盘名单只能在观察名单文件或 LIVE_ALLOWLIST 中选一处配置"
                );
                w.live_allowlist = if setting == "all" {
                    allowed.iter().cloned().collect()
                } else {
                    setting.split(',').map(|a| a.trim().to_owned()).collect()
                };
            }
            ensure!(
                cfg!(feature = "exchange") && !w.live_allowlist.is_empty(),
                "实盘白名单必须单独显式配置"
            );
        }
        let mut unique = BTreeSet::new();
        for a in &mut w.live_allowlist {
            *a = address(a)?;
            ensure!(
                allowed.contains(a) && unique.insert(a.clone()),
                "实盘名单只允许不重复的初始组成员"
            );
        }
        Ok(w)
    }
    pub fn seeds(&self) -> BTreeSet<String> {
        self.accounts
            .iter()
            .map(|a| &a.address)
            .chain(&self.funding_and_relay)
            .chain(&self.upstream_only)
            .chain(&self.shared_collection_only)
            .chain(&self.peripheral_only)
            .cloned()
            .collect()
    }
    pub fn signals(&self) -> BTreeSet<String> {
        self.accounts
            .iter()
            .filter(|a| a.paper_signal)
            .map(|a| a.address.clone())
            .collect()
    }
    pub fn excluded(&self, cfg: &Config) -> BTreeSet<String> {
        self.upstream_only
            .iter()
            .chain(&self.shared_collection_only)
            .chain(&self.peripheral_only)
            .chain(&cfg.blocked)
            .chain(&cfg.own)
            .cloned()
            .chain(EXCHANGES.into_iter().chain(EXCLUDED).map(str::to_owned))
            .collect()
    }
}
#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum QuantityUnit {
    Wei,
    Shares,
}
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Config {
    pub threshold: Amount,
    pub dust: Amount,
    pub relay_seconds: i64,
    pub relay_fee: Amount,
    pub hops: usize,
    pub fanout: usize,
    #[serde(default)]
    pub fanout_window_seconds: Option<i64>,
    pub relay_max_candidates: usize,
    pub blocked: Vec<String>,
    pub own: Vec<String>,
    pub asset: String,
    pub seconds: i64,
    pub window_ms: i64,
    #[serde(default)]
    pub sell_batch_ms: u64,
    #[serde(default = "default_buy_batch_ms")]
    pub buy_batch_ms: u64,
    /// A taker buy sweep is decided once no further fill of it has arrived for this long,
    /// and at the latest `buy_batch_ms` after its first fill. 0 waits out the whole window.
    #[serde(default = "default_buy_quiet_ms")]
    pub buy_quiet_ms: u64,
    pub trigger: Amount,
    pub confirmations: usize,
    pub confirm_ms: i64,
    pub fixed: Amount,
    pub ratio: Amount,
    pub max_order: Amount,
    pub max_market: Amount,
    pub max_markets: usize,
    pub loss: Amount,
    pub cash: Amount,
    pub chase: Amount,
    pub max_price: Amount,
    pub sell_slip: Amount,
    pub expiry: i64,
    /// `expiry` for the bets of accounts on Polymarket. When no node of Polygon tells of one,
    /// its data service does, and that has it only some seconds after the fact.
    #[serde(default = "default_poly_buy_ms")]
    pub poly_buy_ms: i64,
    /// The same for their sales. A late exit is better than none.
    #[serde(default = "default_poly_sell_ms")]
    pub poly_sell_ms: i64,
    pub book_age: i64,
    pub cutoff: i64,
    pub reversals: u32,
    pub blocks: u64,
    pub audit_blocks: u64,
    pub poll_ms: u64,
    pub overlap_ms: i64,
    pub reconcile_ms: i64,
    pub rest_ms: u64,
    pub review_ms: u64,
    pub refresh_ms: u64,
    pub max_block_range: u64,
    /// The most blocks a round of the confirmed scan asks for while the record is behind:
    /// see `net::chain::Reach`. Also the most that are read at once for the fills of an order.
    /// No less than `max_block_range`, whatever this says.
    #[serde(default = "default_catch_up_block_range")]
    pub catch_up_block_range: u64,
    /// A data source must stay down this long before its outage is alerted. Shorter
    /// outages are only counted. Zero alerts every outage at once.
    #[serde(default = "default_health_alert_ms")]
    pub health_alert_ms: i64,
    pub rest_amount_unit: QuantityUnit,
    pub auto_markets: bool,
    pub telegram_users: Vec<String>,
    pub telegram_chats: Vec<String>,
    pub telegram_notify_trades: bool,
    pub telegram_notify_first_fill: bool,
    pub telegram_notify_skips: bool,
    pub telegram_notify_startup: bool,
    pub telegram_poll: bool,
    pub telegram_max_attempts: u32,
    pub telegram_retry_seconds: u64,
    /// When the full check goes out each day, as "HH:MM" in Beijing time. Null turns
    /// it off. The environment variable TELEGRAM_DAILY_REPORT overrides it.
    #[serde(default = "default_daily_report")]
    pub telegram_daily_report: Option<String>,
}
fn default_health_alert_ms() -> i64 {
    30_000
}
fn default_catch_up_block_range() -> u64 {
    500
}
fn default_daily_report() -> Option<String> {
    Some("23:55".into())
}
/// "HH:MM" (or "H:MM") as minutes after midnight.
pub fn daily_minute(text: &str) -> Option<i64> {
    let (h, m) = text.trim().split_once(':')?;
    let number = |s: &str, len: std::ops::RangeInclusive<usize>, max: i64| {
        (len.contains(&s.len()) && s.bytes().all(|b| b.is_ascii_digit()))
            .then(|| s.parse::<i64>().ok())
            .flatten()
            .filter(|n| *n <= max)
    };
    Some(number(h, 1..=2, 23)? * 60 + number(m, 2..=2, 59)?)
}
impl Config {
    pub fn load(path: impl AsRef<Path>) -> Result<Self> {
        let mut c: Self = read_json(path)?;
        for a in c.blocked.iter_mut().chain(&mut c.own) {
            *a = address(a)?;
        }
        ensure!(
            !c.asset.is_empty()
                && c.asset.len() <= 16
                && c.asset
                    .bytes()
                    .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
                && (1..=86400).contains(&c.seconds),
            "标的或周期无效"
        );
        ensure!(
            c.trigger > ZERO
                && c.dust > ZERO
                && c.max_order > ZERO
                && c.max_market > ZERO
                && c.max_markets > 0
                && c.loss > ZERO
                && c.max_price > ZERO
                && c.max_price <= ONE
                && c.chase <= ONE
                && c.sell_slip < ONE,
            "金额或价格配置无效"
        );
        ensure!(
            [
                c.window_ms,
                c.expiry,
                c.confirm_ms,
                c.book_age,
                c.overlap_ms,
                c.reconcile_ms,
                c.relay_seconds
            ]
            .into_iter()
            .all(|t| (1..=86_400_000).contains(&t))
                && c.sell_batch_ms <= 250
                && (c.sell_batch_ms as i64) < c.expiry
                && c.buy_batch_ms <= 250
                && (c.buy_batch_ms as i64) < c.expiry
                && c.buy_quiet_ms <= 250
                && (1..=60_000).contains(&c.poly_buy_ms)
                && (1..=120_000).contains(&c.poly_sell_ms)
                && c.cutoff >= 0
                && c.cutoff < c.seconds * 1000
                && (0..=600_000).contains(&c.health_alert_ms),
            "时间窗口无效"
        );
        ensure!(
            [c.poll_ms, c.rest_ms, c.review_ms, c.refresh_ms]
                .into_iter()
                .all(|t| (100..=3_600_000).contains(&t))
                && c.blocks > 0
                && c.audit_blocks > 0
                && (1..=1000).contains(&c.max_block_range)
                && (1..=1000).contains(&c.catch_up_block_range),
            "轮询或确认配置无效"
        );
        ensure!(
            c.hops <= 8
                && c.fanout > 1
                && c.fanout_window_seconds
                    .is_none_or(|n| (1..=86_400).contains(&n))
                && c.relay_max_candidates > 0
                && (1..=12).contains(&c.confirmations),
            "发现或确认设置无效"
        );
        ensure!(
            (1..=30).contains(&c.telegram_max_attempts)
                && (1..=3600).contains(&c.telegram_retry_seconds),
            "Telegram 重试设置无效"
        );
        ensure!(
            c.telegram_daily_report
                .as_deref()
                .is_none_or(|at| daily_minute(at).is_some()),
            "telegramDailyReport 应为北京时间 HH:MM，或 null 关闭"
        );
        Ok(c)
    }
}

fn default_buy_batch_ms() -> u64 {
    80
}
/// A public node sends the fills of one block in pieces. In a five-minute recording,
/// 97 in 100 gaps between the fills of one wallet's sweep were shorter than 30 ms.
fn default_buy_quiet_ms() -> u64 {
    30
}
fn default_poly_buy_ms() -> i64 {
    10_000
}
fn default_poly_sell_ms() -> i64 {
    60_000
}
impl Config {
    /// How old a trader's fill may be when it is copied.
    pub fn expiry_for(&self, wallet: &str, side: crate::protocol::Side) -> i64 {
        match (crate::poly::is(wallet), side) {
            (false, _) => self.expiry,
            (true, crate::protocol::Side::Buy) => self.poly_buy_ms,
            (true, crate::protocol::Side::Sell) => self.poly_sell_ms,
        }
    }
    /// How long a buy sweep may stay silent before it is decided. Never beyond the window.
    pub fn buy_quiet(&self) -> u64 {
        match self.buy_quiet_ms {
            0 => self.buy_batch_ms,
            quiet => quiet.min(self.buy_batch_ms),
        }
    }
    /// The same for a wallet whose rule says `own`, where 0 waits for nothing.
    pub fn buy_quiet_for(&self, own: Option<u32>) -> u64 {
        own.map_or(self.buy_quiet(), |ms| u64::from(ms).min(self.buy_batch_ms))
    }
}
