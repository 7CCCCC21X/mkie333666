//! The money limits: the strategy's capital, the size of each entry and the caps on
//! exposure and loss. They come from the config, in live mode from the risk file, and the
//! web console can change them while the bot runs. The limits in force are kept in the
//! ledger, so the resident process, the console, Telegram and every command read the same
//! values, and a change applies from the next decision.
//!
//! At start, limits configured differently from the last start replace the ones in force,
//! console changes included. When the configuration is unchanged, the console's changes stay.
use crate::{
    config::Config,
    db,
    orders::{Portfolio, Position},
    protocol::MIN_SHARES,
    units::{Amount, ONE, ZERO, beijing_day, bjt, clock, now, price, short},
};
use anyhow::{Context, Result, bail};
use rusqlite::Connection;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::{
    collections::{BTreeMap, VecDeque},
    fmt,
};

/// The limits in force.
const IN_FORCE: &str = "risk";
/// The configured limits at the last start.
const CONFIGURED: &str = "risk_file";
/// The configured strategy fields (`trigger`, `window_ms`, `max_price`, `chase`) at the last start,
/// stored separately so `CONFIGURED` keeps its 7-field wire shape while restarts still detect
/// edits to `config.json` / `risk.json` strategy parameters.
const CONFIGURED_STRATEGY: &str = "risk_file_strategy";
/// The capital the strategy's cash was last set to.
const CAPITAL: &str = "capital";
/// Per-wallet independent risk overrides.
pub(crate) const WALLET_RULES: &str = "wallet_rules";
/// Runtime consecutive-loss and per-wallet daily loss tracker.
const STREAK_STATE: &str = "streak_state";
const STREAK_ROUNDS: &str = "streak_rounds";
/// What the total loss limit counts, while there is one.
const TOTAL_LOSS: &str = "total_loss";
/// Monotonic counter bumped whenever global risk or any per-wallet rule changes (BUG 05).
pub const RISK_VERSION: &str = "risk_version";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct FileStrategy {
    trigger: Amount,
    window_ms: i64,
    max_price: Amount,
    /// None when a version noted this that could only change the chase in the file.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    chase: Option<Amount>,
}
impl FileStrategy {
    fn of(cfg: &Config) -> Self {
        Self {
            trigger: cfg.trigger,
            window_ms: cfg.window_ms,
            max_price: cfg.max_price,
            chase: Some(cfg.chase),
        }
    }
    /// The chase of the last start, if `cfg` has another one now. A note without one tells
    /// nothing of a change.
    fn old_chase(&self, cfg: &Config) -> Option<Amount> {
        self.chase.filter(|&v| v != cfg.chase)
    }
}
/// Typing errors stop here. A real allotment is far smaller.
const MOST: u128 = 1_000_000;
const MOST_MARKETS: usize = 100;
const MOST_STREAK: u32 = 20;
const MOST_COOLDOWN_MINS: u32 = 1440;
/// Maximum orderbook-triggered limit-wait duration in milliseconds.
pub const MOST_LIMIT_WAIT_MS: u32 = 2000;
/// How many minutes a wallet rests after a streak of losses where nothing is set.
pub const DEFAULT_COOLDOWN_MINS: u32 = 30;
/// Default minimum fillable ratio (95%) when dynamic partial-depth shrinking is enabled.
pub const DEFAULT_MIN_FILL_RATIO: Amount = Amount(95 * ONE.0 / 100);
/// Lowest permitted `min_fill_ratio` (10%) when dynamic shrinking is enabled; exchange `min_value` & `min_qty` remain hard floors.
const MIN_ALLOWED_FILL_RATIO: Amount = Amount(10 * ONE.0 / 100);
/// Maximum permitted same-direction add-ons per wallet per market leg (0 = disabled).
pub const MOST_ADDS: u32 = 10;
/// Maximum permitted minimum add-on interval in milliseconds (5 minutes).
const MOST_ADD_INTERVAL_MS: u32 = 300_000;
/// As long as the config file may have it: see `Config::buy_quiet_ms`.
const MOST_BUY_QUIET_MS: u32 = 250;
/// How far below the tip a block that the chain has made final has to stand at least before
/// it counts as confirmed for the bot's own orders and wallet, where that is asked for (see
/// `Risk::final_sooner`). By the chain's rules a block becomes final two blocks after it at
/// the soonest, so a node that names a shallower one is taken at its word no further than
/// this. It is also the least depth a live process may be given at all.
pub const FINAL_DEPTH: u64 = 2;
/// The alert kind of every change.
pub const CHANGED: &str = "风控已修改";
/// That of a change of nothing but the ratio of one wallet.
pub const RATIO_CHANGED: &str = "单钱包跟单比例已修改";

fn is_zero_u32(v: &u32) -> bool {
    *v == 0
}
fn is_zero_amount(v: &Amount) -> bool {
    *v == ZERO
}
fn is_false(v: &bool) -> bool {
    !*v
}
fn default_true() -> bool {
    true
}
fn is_true(v: &bool) -> bool {
    *v
}

/// How proportional copy sizing computes the order budget when `ratio > 0`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SizingMode {
    /// Target buy USDT amount × ratio (default — preserves legacy behavior).
    #[default]
    TargetCash,
    /// Target bought shares × ratio (caps both budget and fill quantity to target_qty × ratio).
    TargetShares,
    /// Our own free available cash × ratio.
    Balance,
    /// Real-time target net shares × ratio (`D = T × R`): continuous sync on buys, proportional sell on reductions.
    TargetNetPosition,
}
impl SizingMode {
    pub fn is_default(&self) -> bool {
        *self == Self::TargetCash
    }
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::TargetCash => "target_cash",
            Self::TargetShares => "target_shares",
            Self::Balance => "balance",
            Self::TargetNetPosition => "target_net_position",
        }
    }
    pub fn cn(&self) -> &'static str {
        match self {
            Self::TargetCash => "按目标金额比例",
            Self::TargetShares => "按目标份额比例",
            Self::Balance => "按可用余额比例",
            Self::TargetNetPosition => "按目标实时净持仓比例",
        }
    }
    pub fn parse(s: &str) -> Option<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "target_cash" | "cash" | "amount" | "金额" => Some(Self::TargetCash),
            "target_shares" | "shares" | "qty" | "份额" => Some(Self::TargetShares),
            "balance" | "equity" | "余额" => Some(Self::Balance),
            "target_net_position"
            | "net"
            | "net_position"
            | "net_pos"
            | "净持仓"
            | "实时净持仓"
            | "按净持仓" => Some(Self::TargetNetPosition),
            _ => None,
        }
    }
}

/// Maximum distinct confirming wallets in Quorum mode.
pub const MOST_CONFIRMATIONS: usize = 10;

/// How multiple followed target wallets interact within the same market.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CopyMode {
    /// Default: first followed wallet to fill locks the market; other wallets are ignored until settlement.
    #[default]
    SingleLeader,
    /// Multi-address independent mode: each followed wallet holds its own sub-position, exit, reversal, PnL, and rules.
    Independent,
    /// Multi-address same-direction quorum mode: requires `effective_confirmations()` (>= 2) wallets on the same side.
    Quorum,
}
impl CopyMode {
    pub fn is_default(&self) -> bool {
        *self == Self::SingleLeader
    }
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::SingleLeader => "single_leader",
            Self::Independent => "independent",
            Self::Quorum => "quorum",
        }
    }
    pub fn cn(&self) -> &'static str {
        match self {
            Self::SingleLeader => "单地址优先（先到先跟）",
            Self::Independent => "多地址独立（各买各卖）",
            Self::Quorum => "多地址同向确认",
        }
    }
    pub fn parse(s: &str) -> Option<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "single" | "single_leader" | "first" | "单地址" | "单地址优先" | "先到先跟" => {
                Some(Self::SingleLeader)
            }
            "independent" | "multi" | "indep" | "独立" | "多地址" | "多地址独立" => {
                Some(Self::Independent)
            }
            "quorum" | "confirm" | "同向" | "同向确认" | "多地址同向确认" => {
                Some(Self::Quorum)
            }
            _ => None,
        }
    }
}

/// Formats a decimal ratio (e.g. `0.1` -> `"10%"`, `0.025` -> `"2.5%"`, `0.149999999999999999` -> `"15%"`,
/// `0.00004` -> `"0.004%"`). Never rounds a non-zero ratio down to `"0%"` (C04).
pub fn format_pct(ratio: Amount) -> String {
    if ratio == ZERO {
        return "0%".to_owned();
    }
    let step = ONE.0 / 10_000;
    let bps = ratio.0.saturating_add(step / 2) / step;
    if bps > 0 {
        let whole = bps / 100;
        let frac = bps % 100;
        return if frac == 0 {
            format!("{whole}%")
        } else if frac.is_multiple_of(10) {
            format!("{whole}.{}%", frac / 10)
        } else {
            format!("{whole}.{frac:02}%")
        };
    }
    // Tiny positive ratio (< 0.005%): format to 4 decimal places of `%` (10^-6 of ONE) using U256.
    let fine_step = ONE.0 / 1_000_000;
    let fine = ratio.0.saturating_add(fine_step / 2) / fine_step;
    if fine == 0 {
        return "<0.0001%".to_owned();
    }
    let frac_str = format!("{fine:04}");
    let trimmed = frac_str.trim_end_matches('0');
    format!("0.{trimmed}%")
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Risk {
    /// The strategy's allotment (paper mode only). Live mode spends directly from wallet cash.
    pub capital: Amount,
    /// The amount of every entry while `ratio` is zero.
    pub fixed: Amount,
    /// Otherwise every entry scales by this ratio according to `sizing_mode`.
    pub ratio: Amount,
    pub max_order: Amount,
    /// Bought in one market in total.
    pub max_market: Amount,
    pub max_markets: usize,
    /// Today's realized loss, the cost of open positions and a new entry stay within this.
    pub loss: Amount,
    /// The same for the loss of all days together, wins offset, counted from when this was
    /// set (`TotalLoss`). Used up, it pauses opening until a person makes room (0 = off).
    #[serde(default, skip_serializing_if = "is_zero_amount")]
    pub total_loss: Amount,
    /// When true, copy immediately on any active buy fill without requiring `trigger` U in `window_ms`.
    #[serde(default, skip_serializing_if = "is_false")]
    pub instant_follow: bool,
    /// Optional live-editable trigger threshold (U) in `window_ms`; None inherits config.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trigger: Option<Amount>,
    /// Optional live-editable trigger window in ms; None inherits config.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub window_ms: Option<i64>,
    /// Optional live-editable max buy price (0..=1); None inherits config.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_price: Option<Amount>,
    /// The most a buy may cost above the trader's average price, in price (0..1). None
    /// inherits config. `max_chase_pct` can only make it smaller.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub chase: Option<Amount>,
    /// Auto-pause new entries after this many consecutive settled losses globally (0 = off).
    #[serde(default, skip_serializing_if = "is_zero_u32")]
    pub max_loss_streak: u32,
    /// Cool down a specific wallet after this many consecutive settled losses (0 = off).
    #[serde(default, skip_serializing_if = "is_zero_u32")]
    pub wallet_loss_streak: u32,
    /// Minutes to cool down a wallet after hitting `wallet_loss_streak` (0 = default 30 min).
    #[serde(default, skip_serializing_if = "is_zero_u32")]
    pub wallet_cooldown_mins: u32,
    /// Proportional sizing mode when `ratio > 0` (default: `target_cash`).
    #[serde(default, skip_serializing_if = "SizingMode::is_default")]
    pub sizing_mode: SizingMode,
    /// Optional single-order cap as a fraction of our available cash (0 = off, e.g. 0.1 = 10%).
    #[serde(default, skip_serializing_if = "is_zero_amount")]
    pub max_balance_pct: Amount,
    /// Optional relative slippage cap as a fraction of target avg price (0 = off, e.g. 0.2 = +20%).
    #[serde(default, skip_serializing_if = "is_zero_amount")]
    pub max_chase_pct: Amount,
    /// When true, shrink an order down to available depth inside `limit` if >= `min_fill_ratio` (default: false).
    #[serde(default, skip_serializing_if = "is_false")]
    pub dynamic_shrink: bool,
    /// Minimum fillable ratio required for `dynamic_shrink` (0 = default 0.95; valid 0.10..=1.00).
    #[serde(default, skip_serializing_if = "is_zero_amount")]
    pub min_fill_ratio: Amount,
    /// Orderbook-triggered limit-wait window in ms when a real-time BUY misses solely on ask > limit / depth (0 = off, max 2000).
    #[serde(default, skip_serializing_if = "is_zero_u32")]
    pub limit_wait_ms: u32,
    /// Multi-wallet conflict/position mode within the same market (default: `single_leader`).
    #[serde(default, skip_serializing_if = "CopyMode::is_default")]
    pub copy_mode: CopyMode,
    /// Optional override for distinct same-direction confirming wallets (used in `quorum` mode, 2..=10).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub confirmations: Option<usize>,
    /// Maximum same-direction add-ons allowed per wallet per open leg (0 = disabled; max 10).
    #[serde(default, skip_serializing_if = "is_zero_u32")]
    pub max_adds: u32,
    /// When true (and `limit_wait_ms > 0`), runs an isolated shadow-only zero-fill re-quote experiment
    /// in live mode (read-only book evaluation; NEVER auto-resubmits live orders or reserves funds).
    #[serde(default, skip_serializing_if = "is_false")]
    pub requote_on_zero_fill: bool,
    /// Opt-in strict single-fill exact tick VWAP recovery for on-chain 1-wei integer truncation (default: false).
    #[serde(default, skip_serializing_if = "is_false")]
    pub exact_tick_recovery: bool,
    /// Minimum milliseconds between consecutive same-direction add-ons on one open leg (0 = off; max 300000).
    #[serde(default, skip_serializing_if = "is_zero_u32")]
    pub add_min_interval_ms: u32,
    /// Optional tighter single-order cap (USDT) specifically for same-direction add-ons (0 = inherit `max_order`).
    #[serde(default, skip_serializing_if = "is_zero_amount")]
    pub add_max_order: Amount,
    /// When true, block same-direction add-ons whose fill avg price exceeds current position avg cost (default: false).
    #[serde(default, skip_serializing_if = "is_false")]
    pub add_no_raise_avg_cost: bool,
    /// Optional earlier cutoff before market close (ms) specifically for same-direction add-ons (0 = inherit `cutoff`).
    #[serde(default, skip_serializing_if = "is_zero_u32")]
    pub add_cutoff_ms: u32,
    /// Whether BUY entries are permitted before `market.start` (pre-round window; default: true).
    #[serde(default = "default_true", skip_serializing_if = "is_true")]
    pub allow_pre_round: bool,
    /// Optional earliest window before `market.start` (seconds) when pre-round BUY is allowed (0 = unlimited).
    #[serde(default, skip_serializing_if = "is_zero_u32")]
    pub pre_round_secs: u32,
    /// Optional tighter single-order cap (USDT) during pre-round trading (`time < market.start`; 0 = inherit `max_order`).
    #[serde(default, skip_serializing_if = "is_zero_amount")]
    pub pre_round_max_order: Amount,
    /// Whether same-direction add-ons are permitted during pre-round trading (default: true).
    #[serde(default = "default_true", skip_serializing_if = "is_true")]
    pub pre_round_allow_add: bool,
    /// Opt-in missed-fill catch-up on the next qualified BUY in `TargetNetPosition` mode (default: false).
    #[serde(default, skip_serializing_if = "is_false")]
    pub catchup_enabled: bool,
    /// Max age (ms) of missed-fill `GapLot` records eligible for catch-up (0 = default 30000 ms; max 300000 ms).
    #[serde(default, skip_serializing_if = "is_zero_u32")]
    pub catchup_max_age_ms: u32,
    /// Optional tighter single-order cap (USDT) when catching up missed fills (0 = inherit `max_order`).
    #[serde(default, skip_serializing_if = "is_zero_amount")]
    pub catchup_max_order: Amount,
    /// Whether `TargetNetPosition` continuously syncs same-direction target add-ons (default: true; ONLY applies in `TargetNetPosition`).
    #[serde(default = "default_true", skip_serializing_if = "is_true")]
    pub net_continuous_add: bool,
    /// Opt-in small-fill accumulation for consecutive sub-min-order fills in `TargetNetPosition` (default: false; never bumps below min_value).
    #[serde(default, skip_serializing_if = "is_false")]
    pub small_fill_accumulate: bool,
    /// Opt-in gate allowing manual takeover of pre-existing `waiting_new_round` target positions after preview + confirmation (default: false).
    #[serde(default, skip_serializing_if = "is_false")]
    pub allow_manual_takeover: bool,
    /// Optional net-position deviation warning threshold in basis points (0 = off; 100..=10000, e.g. 1500 = 15%).
    #[serde(default, skip_serializing_if = "is_zero_u32")]
    pub net_deviation_alert_bps: u32,
    /// Opt-in catch-up using current signal's chase ceiling instead of each missed lot's older historical
    /// `max_price` (default: false; still strictly bounded by `max_price`, chase/max_chase_pct, and `add_no_raise_avg_cost`).
    #[serde(default, skip_serializing_if = "is_false")]
    pub catchup_use_current_limit: bool,
    /// Whether in-flight confirmation buy gaps in `TargetNetPosition` auto-sync once the blocking order
    /// settles (default: true).
    #[serde(default = "default_true", skip_serializing_if = "is_true")]
    pub auto_sync_in_flight: bool,
    /// Opt-in copying of passive maker BUY fills (`!fill.taker`, resting limit orders filled by counterparty;
    /// default: false — only active taker buys are copied).
    #[serde(default, skip_serializing_if = "is_false")]
    pub follow_maker_buys: bool,
    /// Opt-in: a live buy goes out as IOC, which takes what the book has within the signed
    /// price and cancels the rest, where FOK is cancelled whole unless all of it fills
    /// (default: false). A sell is always FOK. Paper orders fill against the book they were
    /// decided on and are the same either way.
    #[serde(default, skip_serializing_if = "is_false")]
    pub ioc_buys: bool,
    /// Opt-in: for the bot's own wallet and orders, a block that the chain has made final
    /// counts as confirmed once it is two below the newest, and not only after the
    /// configured number of blocks (default: false). The record of the watched wallets
    /// keeps the configured depth either way.
    #[serde(default, skip_serializing_if = "is_false")]
    pub final_sooner: bool,
    /// Opt-in: the nodes are asked to push the transactions they hear of before a block
    /// holds them, and what they show of the tracked accounts is written down
    /// (default: false). Nothing is bought or sold for it: see `crate::ahead`.
    #[serde(default, skip_serializing_if = "is_false")]
    pub ahead_watch: bool,
    /// Opt-in: a buy of a followed account that such a transaction shows is bought with
    /// before a block holds it (default: false). Only for accounts followed by share of
    /// their net position, and only where a single buy is followed at once: see
    /// `Engine::ingest_ahead`. The transaction may never settle.
    #[serde(default, skip_serializing_if = "is_false")]
    pub ahead_buys: bool,
}

/// Optional per-wallet independent risk overrides. Unset fields inherit global limits.
/// Per-wallet monetary caps, max_price, chase, and max_adds can only tighten global limits;
/// global wallet/market/daily caps always apply.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct WalletRule {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fixed: Option<Amount>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ratio: Option<Amount>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sizing_mode: Option<SizingMode>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_order: Option<Amount>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_balance_pct: Option<Amount>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_market: Option<Amount>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_open_cost: Option<Amount>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub chase: Option<Amount>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_chase_pct: Option<Amount>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_price: Option<Amount>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub daily_loss: Option<Amount>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub loss_streak: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cooldown_mins: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub follow_sell: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allow_reversal: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_adds: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub add_max_order: Option<Amount>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub add_min_interval_ms: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub catchup_enabled: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub small_fill_accumulate: Option<bool>,
    /// How long the rest of a buy of this wallet is waited for, instead of
    /// `Config::buy_quiet_ms`. 0 waits for nothing. A matter of speed, not of risk: the
    /// pieces of a buy are then decided on one by one, each within all limits. Without
    /// effect on an account of Polymarket, whose buys come another way.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub buy_quiet_ms: Option<u32>,
}
impl WalletRule {
    pub fn is_empty(&self) -> bool {
        self.fixed.is_none()
            && self.ratio.is_none()
            && self.sizing_mode.is_none()
            && self.max_order.is_none()
            && self.max_balance_pct.is_none()
            && self.max_market.is_none()
            && self.max_open_cost.is_none()
            && self.chase.is_none()
            && self.max_chase_pct.is_none()
            && self.max_price.is_none()
            && self.daily_loss.is_none()
            && self.loss_streak.is_none()
            && self.cooldown_mins.is_none()
            && self.follow_sell.is_none()
            && self.allow_reversal.is_none()
            && self.max_adds.is_none()
            && self.add_max_order.is_none()
            && self.add_min_interval_ms.is_none()
            && self.catchup_enabled.is_none()
            && self.small_fill_accumulate.is_none()
            && self.buy_quiet_ms.is_none()
    }
    pub fn problems(&self) -> Vec<String> {
        let most = Amount(MOST * ONE.0);
        let mut p = vec![];
        if self.fixed.is_some() && self.ratio.is_some() {
            p.push("单钱包不能同时设置固定金额和跟单比例，请二选一".into());
        }
        if self.fixed.is_some() && self.sizing_mode == Some(SizingMode::TargetNetPosition) {
            p.push("单钱包使用按目标实时净持仓比例时不能设置固定金额，请改设跟单比例".into());
        }
        if let Some(v) = self.fixed
            && (v == ZERO || v > most)
        {
            p.push(format!("单钱包每单金额必须在 0 到 {MOST} U 之间"));
        }
        if let Some(v) = self.ratio {
            if v == ZERO {
                p.push(
                    "单钱包跟单比例不能为 0（不会自动切回固定金额）；如需恢复全局比例请选「恢复全局」，如需停止跟随请暂停或取消跟单"
                        .into(),
                );
            } else if v > ONE {
                p.push("单钱包跟单比例必须在 0 到 1 之间（例如 0.05 表示 5%）".into());
            }
        }
        if let Some(v) = self.max_order
            && (v == ZERO || v > most)
        {
            p.push(format!("单钱包单笔上限必须在 0 到 {MOST} U 之间"));
        }
        if let Some(v) = self.max_balance_pct
            && (v == ZERO || v > ONE)
        {
            p.push("单钱包单笔余额占比上限必须在 0 到 1 之间（例如 0.1 表示 10%）".into());
        }
        if let Some(v) = self.max_market
            && (v == ZERO || v > most)
        {
            p.push(format!("单钱包单场累计上限必须在 0 到 {MOST} U 之间"));
        }
        if let Some(v) = self.max_open_cost
            && (v == ZERO || v > most)
        {
            p.push(format!("单钱包最大持仓成本必须在 0 到 {MOST} U 之间"));
        }
        if let (Some(mo), Some(mm)) = (self.max_order, self.max_market)
            && mo > mm
        {
            p.push("单钱包单笔上限不能超过单钱包单场累计上限".into());
        }
        if let (Some(f), Some(mo)) = (self.fixed, self.max_order)
            && f > mo
        {
            p.push("单钱包固定金额不能超过单钱包单笔上限".into());
        }
        if let Some(v) = self.chase
            && v > ONE
        {
            p.push("单钱包允许追价必须在 0 到 1 之间（例如 0.01）".into());
        }
        if let Some(v) = self.max_chase_pct
            && (v == ZERO || v > ONE)
        {
            p.push("单钱包相对追价上限必须在 0 到 1 之间（例如 0.05 表示 5%）".into());
        }
        if let Some(v) = self.max_price
            && (v == ZERO || v > ONE)
        {
            p.push("单钱包最高买价必须在 0 到 1 之间".into());
        }
        if let Some(v) = self.daily_loss
            && (v == ZERO || v > most)
        {
            p.push(format!("单钱包日亏损上限必须在 0 到 {MOST} U 之间"));
        }
        if let Some(v) = self.loss_streak
            && v > MOST_STREAK
        {
            p.push(format!("单钱包连亏次数上限最多 {MOST_STREAK} 次"));
        }
        if let Some(v) = self.cooldown_mins
            && (v == 0 || v > MOST_COOLDOWN_MINS)
        {
            p.push(format!(
                "单钱包冷却时间必须在 1 到 {MOST_COOLDOWN_MINS} 分钟之间"
            ));
        }
        if let Some(v) = self.max_adds
            && v > MOST_ADDS
        {
            p.push(format!("单钱包同向加仓次数上限最多 {MOST_ADDS} 次"));
        }
        if let Some(v) = self.add_max_order
            && (v == ZERO || v > most)
        {
            p.push(format!("单钱包单次加仓上限必须在 0 到 {MOST} U 之间"));
        }
        if let (Some(ao), Some(mo)) = (self.add_max_order, self.max_order)
            && ao > mo
        {
            p.push("单钱包单次加仓上限不能超过单钱包单笔上限".into());
        }
        if let Some(v) = self.add_min_interval_ms
            && v > MOST_ADD_INTERVAL_MS
        {
            p.push(format!(
                "单钱包加仓最小间隔最多 {MOST_ADD_INTERVAL_MS} 毫秒"
            ));
        }
        if self.buy_quiet_ms.is_some_and(|v| v > MOST_BUY_QUIET_MS) {
            p.push(format!("单钱包买入合并等待最多 {MOST_BUY_QUIET_MS} 毫秒"));
        }
        p
    }
    /// Like [`Self::problems`], also validating cross-field consistency with global `risk` (A13):
    /// rejects `sizing_mode == Some(TargetNetPosition)` with `ratio == None` when global `risk.ratio == 0`.
    pub fn problems_with_risk(&self, risk: &Risk) -> Vec<String> {
        let mut p = self.problems();
        if self.sizing_mode == Some(SizingMode::TargetNetPosition)
            && self.ratio.is_none()
            && risk.ratio == ZERO
        {
            p.push(
                "当前全局为固定金额模式（未设全局比例），单钱包选择「按目标实时净持仓比例」时必须同时填写大于 0 的独立跟单比例"
                    .into(),
            );
        }
        p
    }
    /// Which of these limits are looser than the global ones, which hold then, in words.
    /// They are saved all the same, and count once the global one is raised.
    pub fn overruled(&self, risk: &Risk, cfg: &Config) -> Vec<String> {
        let mut lines = vec![];
        let mut tell =
            |what: &str, own: Option<Amount>, all: Amount, shown: fn(Amount) -> String| {
                if let Some(own) = own.filter(|&v| v > all) {
                    lines.push(format!(
                        "{what}填的 {} 高于全局的 {}，按 {} 生效",
                        shown(own),
                        shown(all),
                        shown(all)
                    ));
                }
            };
        // Zero is no limit in the settings that may be left out.
        let or_none = |v: Amount| if v > ZERO { v } else { Amount(u128::MAX) };
        let cash = |v| format!("{} U", short(v));
        let price = |v: Amount| v.to_string();
        tell("每单金额", self.fixed, risk.max_order, cash);
        tell("单笔上限", self.max_order, risk.max_order, cash);
        let balance = or_none(risk.max_balance_pct);
        tell(
            "单笔余额占比上限",
            self.max_balance_pct,
            balance,
            format_pct,
        );
        tell("单场累计上限", self.max_market, risk.max_market, cash);
        let most_add = or_none(risk.add_max_order).min(risk.max_order);
        tell("单次加仓上限", self.add_max_order, most_add, cash);
        tell("日亏损上限", self.daily_loss, or_none(risk.loss), cash);
        tell("允许追价", self.chase, risk.fixed_chase(cfg), price);
        let chase = or_none(risk.max_chase_pct);
        tell("相对追价上限", self.max_chase_pct, chase, format_pct);
        tell(
            "最高买价",
            self.max_price,
            risk.effective_max_price(cfg),
            price,
        );
        if let Some(own) = self.max_adds.filter(|&n| n > 0) {
            match risk.add_limit(Some(self)) {
                AddLimit::Disabled => {
                    lines.push(format!(
                        "同向加仓上限填的 {own} 次不起作用：全局关着同向加仓"
                    ));
                }
                AddLimit::Max(n) if n < own => lines.push(format!(
                    "同向加仓上限填的 {own} 次高于全局的 {n} 次，按 {n} 次生效"
                )),
                _ => {}
            }
        }
        if let Some(own) = self
            .add_min_interval_ms
            .filter(|&ms| ms < risk.add_min_interval_ms)
        {
            let all = risk.add_min_interval_ms;
            lines.push(format!(
                "加仓最小间隔填的 {own} 毫秒短于全局的 {all} 毫秒，按 {all} 毫秒生效"
            ));
        }
        let held = cfg.buy_quiet_for(self.buy_quiet_ms);
        if let Some(own) = self.buy_quiet_ms.filter(|&ms| u64::from(ms) > held) {
            lines.push(format!(
                "买入合并等待填的 {own} 毫秒超过一笔买入最多等的 {held} 毫秒，按 {held} 毫秒生效"
            ));
        }
        lines
    }
    pub fn describe(&self) -> String {
        let mut parts = vec![];
        if let Some(v) = self.ratio {
            if let Some(sm) = self.sizing_mode {
                parts.push(format!("{} {}", sm.cn(), format_pct(v)));
            } else {
                parts.push(format!("比例 {}", format_pct(v)));
            }
        } else if let Some(sm) = self.sizing_mode {
            parts.push(format!("比例口径 {}", sm.cn()));
        }
        if let Some(v) = self.fixed {
            parts.push(format!("每单 {} U", short(v)));
        }
        if let Some(v) = self.max_order {
            parts.push(format!("单笔上限 {} U", short(v)));
        }
        if let Some(v) = self.max_balance_pct {
            parts.push(format!("余额占比上限 {}", format_pct(v)));
        }
        if let Some(v) = self.max_market {
            parts.push(format!("单场上限 {} U", short(v)));
        }
        if let Some(v) = self.max_open_cost {
            parts.push(format!("最大持仓成本 {} U", short(v)));
        }
        if let Some(v) = self.chase {
            parts.push(format!("追价 +{v}"));
        }
        if let Some(v) = self.max_chase_pct {
            parts.push(format!("相对追价 ≤ {}", format_pct(v)));
        }
        if let Some(v) = self.max_price {
            parts.push(format!("最高买价 {v}"));
        }
        if let Some(v) = self.daily_loss {
            parts.push(format!("日亏损上限 {} U", short(v)));
        }
        if let Some(v) = self.loss_streak {
            parts.push(if v == 0 {
                "关闭连亏冷却".into()
            } else {
                format!("连亏 {v} 期冷却")
            });
        }
        if let Some(v) = self.cooldown_mins {
            parts.push(format!("冷却 {v} 分钟"));
        }
        if let Some(v) = self.follow_sell {
            parts.push(if v { "跟卖开" } else { "关闭跟卖" }.into());
        }
        if let Some(v) = self.allow_reversal {
            parts.push(if v { "允许反手" } else { "禁止反手" }.into());
        }
        if let Some(v) = self.max_adds {
            parts.push(if v == 0 {
                "禁止同向加仓".into()
            } else {
                format!("最多同向加仓 {v} 次")
            });
        }
        if let Some(v) = self.add_max_order {
            parts.push(format!("单次加仓上限 {} U", short(v)));
        }
        if let Some(v) = self.add_min_interval_ms {
            parts.push(format!("加仓间隔 ≥ {v}ms"));
        }
        if let Some(v) = self.catchup_enabled {
            parts.push(
                if v {
                    "允许漏单补齐"
                } else {
                    "关闭漏单补齐"
                }
                .into(),
            );
        }
        if let Some(v) = self.small_fill_accumulate {
            parts.push(
                if v {
                    "允许小额合并"
                } else {
                    "关闭小额合并"
                }
                .into(),
            );
        }
        match self.buy_quiet_ms {
            Some(0) => parts.push("买入不等合并".into()),
            Some(ms) => parts.push(format!("买入合并等待 {ms} 毫秒")),
            None => {}
        }
        if parts.is_empty() {
            "沿用全局风控".into()
        } else {
            parts.join("，")
        }
    }
}

/// Resolved effective copy ratio and source for one wallet under global `Risk` + optional `WalletRule`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EffectiveRatioInfo {
    pub global_ratio: Amount,
    pub wallet_ratio: Option<Amount>,
    pub effective_ratio: Option<Amount>,
    pub ratio_source: &'static str,
    pub ratio_source_cn: &'static str,
    pub sizing_mode: SizingMode,
    pub fixed_amount: Option<Amount>,
}
impl EffectiveRatioInfo {
    pub fn display_cn(&self) -> String {
        if let Some(r) = self.effective_ratio {
            format!("{}（{}）", format_pct(r), self.ratio_source_cn)
        } else if let Some(f) = self.fixed_amount {
            format!("固定 {} U（{}）", short(f), self.ratio_source_cn)
        } else {
            "未设置".into()
        }
    }
    /// What the ratio is a ratio of. A fixed amount follows none.
    pub fn basis_cn(&self) -> &'static str {
        match self.effective_ratio {
            Some(_) => self.sizing_mode.cn(),
            None => "固定金额，不按比例",
        }
    }
    /// `display_cn` with what the ratio is a ratio of, where there is one. A sizing mode can
    /// be set while a fixed amount is in force: it says nothing about that amount.
    pub fn with_basis_cn(&self) -> String {
        match self.effective_ratio {
            Some(_) => format!("{}（{}）", self.display_cn(), self.sizing_mode.cn()),
            None => self.display_cn(),
        }
    }
    pub fn json(&self) -> serde_json::Value {
        json!({
            "global_ratio": self.global_ratio,
            "wallet_ratio": self.wallet_ratio,
            "effective_ratio": self.effective_ratio,
            "ratio_source": self.ratio_source,
            "ratio_source_cn": self.ratio_source_cn,
            "sizing_mode": self.sizing_mode.as_str(),
            "sizing_mode_cn": self.sizing_mode.cn(),
            "fixed_amount": self.fixed_amount,
            "display": self.display_cn(),
            "display_cn": self.display_cn(),
        })
    }
}

/// Persisted runtime consecutive-loss streaks, per-wallet daily losses, and cooldown deadlines.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct StreakState {
    pub day: i64,
    pub global_losses: u32,
    pub wallet_losses: BTreeMap<String, u32>,
    pub wallet_daily_loss: BTreeMap<String, Amount>,
    pub wallet_cooldown: BTreeMap<String, i64>,
}
impl StreakState {
    pub fn load(c: &Connection, time: i64) -> Result<Self> {
        let day = beijing_day(time);
        let mut s = db::get::<Self>(c, STREAK_STATE)?.unwrap_or_default();
        if day > s.day {
            s.day = day;
            s.wallet_daily_loss.clear();
        }
        Ok(s)
    }
    pub fn save(&self, c: &Connection) -> Result<()> {
        db::put(c, STREAK_STATE, self)
    }
}

/// The latest rounds behind `StreakState::global_losses`, in the order in which they were
/// first counted. A market is one round, whoever trades in it. When one wallet is out and
/// another one still comes, the market keeps its place and its result can turn around.
#[derive(Debug, Default, Serialize, Deserialize)]
struct Rounds {
    /// Lost in a row before the first of these.
    before: u32,
    /// Each market, and whether it was lost.
    last: VecDeque<(String, bool)>,
}
impl Rounds {
    /// More than the longest streak that can be set, and than the markets open at a time.
    const KEPT: usize = 128;
    fn lost_in_a_row(&self) -> u32 {
        let lost = self.last.iter().rev().take_while(|(_, lost)| *lost);
        let lost = lost.count();
        let before = if lost == self.last.len() {
            self.before
        } else {
            0
        };
        before.saturating_add(lost as u32)
    }
    fn push(&mut self, market: &str, lost: bool) {
        if self.last.len() == Self::KEPT
            && let Some((_, lost)) = self.last.pop_front()
        {
            self.before = if lost {
                self.before.saturating_add(1)
            } else {
                0
            };
        }
        self.last.push_back((market.to_owned(), lost));
    }
}

/// The results booked since the total loss limit was set, for that limit alone. A new day,
/// a restart or another number for the limit does not clear it. A person's resume does,
/// once it has paused opening.
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct TotalLoss {
    /// When it started to count, epoch ms.
    pub since: i64,
    /// Gains less losses since then, in wei.
    pub net_wei: i128,
    /// It has paused opening.
    #[serde(default)]
    pub stopped: bool,
}
/// Less than this left opens nothing: about the smallest order the venue takes.
const LEAST_ROOM: Amount = ONE;
impl TotalLoss {
    fn starting(since: i64) -> Self {
        Self {
            since,
            ..Self::default()
        }
    }
    /// What was counted, `None` while the limit is off.
    pub fn load(c: &Connection, risk: &Risk) -> Result<Option<Self>> {
        if risk.total_loss == ZERO {
            return Ok(None);
        }
        let kept = db::get(c, TOTAL_LOSS)?;
        Ok(Some(kept.unwrap_or_else(|| Self::starting(now()))))
    }
    /// The same with the limits in force, read from the ledger.
    fn in_force(c: &Connection) -> Result<Option<(Risk, Self)>> {
        let Some(risk) = db::get::<Risk>(c, IN_FORCE)? else {
            return Ok(None);
        };
        Ok(Self::load(c, &risk)?.map(|t| (risk, t)))
    }
    pub fn lost(&self) -> Amount {
        if self.net_wei < 0 {
            Amount(self.net_wei.unsigned_abs())
        } else {
            ZERO
        }
    }
    /// What the limit leaves for the next order while `held` is in open positions and
    /// unanswered buys, which may all be lost.
    pub fn room(&self, risk: &Risk, held: Amount) -> Result<Amount> {
        Ok(risk.total_loss.saturating_sub(self.lost().plus(held)?))
    }
    /// "12-23 19:22" in Beijing time.
    pub fn since_text(&self) -> String {
        let full = bjt(self.since);
        full.get(5..16).map_or_else(|| full.clone(), str::to_owned)
    }
    /// "累计亏损 183.78 / 200 U（12-23 19:22 起算）" for the pages that show the limits.
    pub fn line(&self, risk: &Risk) -> String {
        let ahead = match u128::try_from(self.net_wei) {
            Ok(gain) if gain > 0 => format!("，目前净赚 {} U", short(Amount(gain))),
            _ => String::new(),
        };
        format!(
            "累计亏损 {} / {} U（{} 起算{ahead}）",
            short(self.lost()),
            short(risk.total_loss),
            self.since_text(),
        )
    }
    /// `line` below another one, empty while the limit is off. A stop shows it too and must
    /// not fail over it, so what cannot be read is left out.
    pub fn below(c: &Connection) -> String {
        let shown = Self::in_force(c).ok().flatten();
        shown.map_or(String::new(), |(risk, t)| format!("\n{}", t.line(&risk)))
    }
    /// Set when `money`, all that can still be lost, is gone before this limit is.
    pub fn too_high(&self, risk: &Risk, money: Amount) -> Option<String> {
        let wei = |x: Amount| i128::try_from(x.0).unwrap_or(i128::MAX);
        // What was gained since it was set can be lost on top.
        let left = wei(risk.total_loss).saturating_add(self.net_wei);
        (left > wei(money)).then(|| {
            format!(
                "累计亏损上限还能再亏 {} U，比全部资金 {} U（余额、持仓成本和待兑付）还多，起不到保护作用，建议调低",
                short(Amount(left.unsigned_abs())),
                short(money)
            )
        })
    }
    /// What to know before saving `new` over `old`. The change is already in `c`.
    pub fn notes(c: &Connection, old: &Risk, new: &Risk) -> Result<Vec<String>> {
        if old.total_loss == new.total_loss {
            return Ok(vec![]);
        }
        let Some(t) = Self::load(c, new)? else {
            return Ok(vec!["已累计的亏损会清掉，以后再设上时从 0 开始".into()]);
        };
        let mut notes = vec![if old.total_loss == ZERO {
            "累计亏损从保存这一刻起算，之前已经亏的不算在内".to_owned()
        } else {
            format!("接着原来的数算：{}", t.line(new))
        }];
        if t.stopped {
            notes.push("剩下的不到 1 U，保存后马上暂停开仓".into());
        } else if db::flag(c, "pause")? {
            notes.push(format!(
                "现在是暂停开仓状态，改上限不会恢复开仓，要另外执行 {}",
                crate::check::resume_command(db::flag(c, "live")?)
            ));
        }
        Ok(notes)
    }
    /// Adds a booked result. Without the limit there is nothing to count.
    pub fn book(c: &Connection, cost: Amount, credit: Amount) -> Result<()> {
        let Some((_, mut t)) = Self::in_force(c)? else {
            return Ok(());
        };
        let wei = |a: Amount| i128::try_from(a.0).unwrap_or(i128::MAX);
        t.net_wei = t
            .net_wei
            .saturating_add(wei(credit))
            .saturating_sub(wei(cost));
        db::put(c, TOTAL_LOSS, &t)
    }
    /// Pauses opening once the limit has no room for any order.
    pub fn check(c: &Connection) -> Result<()> {
        match Self::in_force(c)? {
            Some((risk, t)) if t.room(&risk, ZERO)? < LEAST_ROOM => t.stop(c, &risk, None),
            _ => Ok(()),
        }
    }
    /// This limit refused an order of `cost`. Pauses opening unless a position is open that
    /// can still make room by winning. Going on with only the smaller orders would no longer
    /// be the strategy that was set up. No order is unanswered here: the engine waits for it
    /// before it looks at the limits.
    pub fn refused(c: &Connection, risk: &Risk, portfolio: &Portfolio, cost: Amount) -> Result<()> {
        let open = |p: &Position| p.qty >= MIN_SHARES;
        if portfolio.positions.values().any(open) {
            return Ok(());
        }
        match Self::load(c, risk)? {
            Some(t) => t.stop(c, risk, Some(cost)),
            None => Ok(()),
        }
    }
    fn stop(mut self, c: &Connection, risk: &Risk, order: Option<Amount>) -> Result<()> {
        self.stopped = true;
        db::put(c, TOTAL_LOSS, &self)?;
        let left = match order {
            Some(cost) => format!("，剩下的不够开这一单（{} U）", short(cost)),
            None => String::new(),
        };
        db::pause(
            c,
            "total-loss",
            &format!(
                "累计亏损 {} U，上限 {} U{left}\n\n从 {} 起算，赢的已抵扣。已自动暂停开仓，已有持仓照常跟卖\n要继续：执行 {}，从 0 重新累计；或先在控制台调高累计亏损上限再执行，接着原来的数算",
                short(self.lost()),
                short(risk.total_loss),
                self.since_text(),
                crate::check::resume_command(db::flag(c, "live")?),
            ),
        )
    }
    /// A person resumes. If this limit had paused opening, it counts from 0 again.
    pub fn resumed(c: &Connection, time: i64) -> Result<()> {
        let Some(old) = db::get::<Self>(c, TOTAL_LOSS)?.filter(|t| t.stopped) else {
            return Ok(());
        };
        let new = Self::starting(time);
        db::audit(c, "total_loss", json!({"from": old, "to": new}))?;
        db::put(c, TOTAL_LOSS, &new)
    }
    /// Another number for the limit goes on with what was counted. Turned on it counts from
    /// `time`, turned off it forgets.
    fn limit_changed(c: &Connection, old: &Risk, new: &Risk, time: i64) -> Result<()> {
        if old.total_loss == new.total_loss {
            return Ok(());
        }
        if new.total_loss == ZERO {
            c.prepare_cached("DELETE FROM kv WHERE key=?")?
                .execute([TOTAL_LOSS])?;
            return Ok(());
        }
        let mut t = db::get(c, TOTAL_LOSS)?.unwrap_or_else(|| Self::starting(time));
        t.stopped = false;
        db::put(c, TOTAL_LOSS, &t)
    }
}

/// A change the limits do not allow. The text is meant for the person who asked.
#[derive(Debug)]
pub struct Refused(pub String);
impl fmt::Display for Refused {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for Refused {}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AddLimit {
    Disabled,
    Max(u32),
    Unlimited,
}
impl AddLimit {
    /// The most times it lets us add.
    pub(crate) fn most(self) -> u32 {
        match self {
            Self::Disabled => 0,
            Self::Max(n) => n,
            Self::Unlimited => u32::MAX,
        }
    }
}
impl fmt::Display for AddLimit {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Disabled => f.write_str("禁止同向加仓"),
            Self::Max(n) => write!(f, "最多加仓 {n} 次"),
            Self::Unlimited => f.write_str("不限次数"),
        }
    }
}

impl Risk {
    pub fn of(cfg: &Config) -> Self {
        Self {
            capital: cfg.cash,
            fixed: cfg.fixed,
            ratio: cfg.ratio,
            max_order: cfg.max_order,
            max_market: cfg.max_market,
            max_markets: cfg.max_markets,
            loss: cfg.loss,
            total_loss: ZERO,
            instant_follow: false,
            trigger: None,
            window_ms: None,
            max_price: None,
            chase: None,
            max_loss_streak: 0,
            wallet_loss_streak: 0,
            wallet_cooldown_mins: 0,
            sizing_mode: SizingMode::TargetCash,
            max_balance_pct: ZERO,
            max_chase_pct: ZERO,
            dynamic_shrink: false,
            min_fill_ratio: ZERO,
            limit_wait_ms: 0,
            copy_mode: CopyMode::SingleLeader,
            confirmations: None,
            max_adds: 0,
            requote_on_zero_fill: false,
            exact_tick_recovery: false,
            add_min_interval_ms: 0,
            add_max_order: ZERO,
            add_no_raise_avg_cost: false,
            add_cutoff_ms: 0,
            allow_pre_round: true,
            pre_round_secs: 0,
            pre_round_max_order: ZERO,
            pre_round_allow_add: true,
            catchup_enabled: false,
            catchup_max_age_ms: 0,
            catchup_max_order: ZERO,
            net_continuous_add: true,
            small_fill_accumulate: false,
            allow_manual_takeover: false,
            net_deviation_alert_bps: 0,
            catchup_use_current_limit: false,
            auto_sync_in_flight: true,
            follow_maker_buys: false,
            ioc_buys: false,
            final_sooner: false,
            ahead_watch: false,
            ahead_buys: false,
        }
    }
    pub fn apply(&self, cfg: &mut Config) {
        cfg.cash = self.capital;
        cfg.fixed = self.fixed;
        cfg.ratio = self.ratio;
        cfg.max_order = self.max_order;
        cfg.max_market = self.max_market;
        cfg.max_markets = self.max_markets;
        cfg.loss = self.loss;
        if let Some(v) = self.trigger {
            cfg.trigger = v;
        }
        if let Some(v) = self.window_ms {
            cfg.window_ms = v;
        }
        if let Some(v) = self.max_price {
            cfg.max_price = v;
        }
        if let Some(v) = self.chase {
            cfg.chase = v;
        }
        cfg.confirmations = self.effective_confirmations(cfg);
    }
    pub fn effective_trigger(&self, cfg: &Config) -> Amount {
        self.trigger.unwrap_or(cfg.trigger)
    }
    pub fn effective_window_ms(&self, cfg: &Config) -> i64 {
        self.window_ms.unwrap_or(cfg.window_ms)
    }
    pub fn effective_max_price(&self, cfg: &Config) -> Amount {
        self.max_price.unwrap_or(cfg.max_price)
    }
    /// The fixed chase in force, before `max_chase_pct` makes it smaller for a low price.
    pub fn fixed_chase(&self, cfg: &Config) -> Amount {
        self.chase.unwrap_or(cfg.chase)
    }
    pub fn effective_confirmations(&self, cfg: &Config) -> usize {
        match self.copy_mode {
            CopyMode::Independent => 1,
            CopyMode::Quorum => self
                .confirmations
                .unwrap_or(cfg.confirmations.max(2))
                .max(2),
            CopyMode::SingleLeader => self.confirmations.unwrap_or(cfg.confirmations).max(1),
        }
    }
    pub fn effective_min_fill_ratio(&self) -> Amount {
        if self.min_fill_ratio > ZERO {
            self.min_fill_ratio
        } else {
            DEFAULT_MIN_FILL_RATIO
        }
    }
    /// Effective absolute chase cap above `vwap`, bounded by optional `max_chase_pct * vwap`.
    pub fn effective_chase(&self, cfg: &Config, vwap: Amount) -> Result<Amount> {
        self.effective_chase_for(cfg, vwap, None)
    }
    /// Like `effective_chase`, honoring an optional per-wallet absolute chase override.
    /// The global `fixed_chase` is a hard ceiling: per-wallet `chase` can only tighten (BUG 04).
    pub fn effective_chase_for(
        &self,
        cfg: &Config,
        vwap: Amount,
        wallet_chase: Option<Amount>,
    ) -> Result<Amount> {
        let all = self.fixed_chase(cfg);
        let base = wallet_chase.map_or(all, |wc| wc.min(all));
        if self.max_chase_pct > ZERO {
            Ok(base.min(vwap.cost(self.max_chase_pct)?))
        } else {
            Ok(base)
        }
    }
    /// Effective price chase for one wallet, honoring both per-wallet absolute `chase`
    /// and per-wallet relative `max_chase_pct` while never loosening global limits.
    pub fn effective_chase_for_rule(
        &self,
        cfg: &Config,
        vwap: Amount,
        rule: Option<&WalletRule>,
    ) -> Result<Amount> {
        let base = self.fixed_chase_for(cfg, rule);
        let eff_pct = self.effective_max_chase_pct_for(rule);
        if eff_pct > ZERO {
            Ok(base.min(vwap.cost(eff_pct)?))
        } else {
            Ok(base)
        }
    }
    /// The most a share may cost when the trader paid `seen` on average.
    pub fn most_for(
        &self,
        cfg: &Config,
        seen: Amount,
        rule: Option<&WalletRule>,
    ) -> Result<Amount> {
        let chase = self.effective_chase_for_rule(cfg, seen, rule)?;
        Ok(self
            .effective_max_price_for(cfg, rule)
            .min(seen.plus(chase)?))
    }
    /// What the chase, its relative cap and the highest price come to together.
    pub fn chase_examples(&self, cfg: &Config) -> Result<String> {
        let mut shown = vec![];
        for tenths in [2, 5, 7] {
            let seen = Amount(tenths * ONE.0 / 10);
            let most = self.most_for(cfg, seen, None)?;
            shown.push(format!("{} → {}", price(seen), price(most)));
        }
        Ok(format!("最多出到（对方均价 → 我们）：{}", shown.join("，")))
    }
    /// The fixed chase for a wallet, which the global one limits.
    pub fn fixed_chase_for(&self, cfg: &Config, rule: Option<&WalletRule>) -> Amount {
        let all = self.fixed_chase(cfg);
        rule.and_then(|r| r.chase).map_or(all, |own| own.min(all))
    }
    /// Effective max price for a wallet; global `effective_max_price(cfg)` is a hard ceiling (BUG 04).
    pub fn effective_max_price_for(&self, cfg: &Config, rule: Option<&WalletRule>) -> Amount {
        let global = self.effective_max_price(cfg);
        rule.and_then(|r| r.max_price)
            .map_or(global, |wp| wp.min(global))
    }
    /// Effective single-order cap for a wallet; global `max_order` is a hard ceiling.
    pub fn effective_max_order_for(&self, rule: Option<&WalletRule>) -> Amount {
        rule.and_then(|r| r.max_order)
            .map_or(self.max_order, |cap| cap.min(self.max_order))
    }
    /// Effective max same-direction add-ons for a wallet; global `max_adds == 0` is a hard kill-switch,
    /// and per-wallet `max_adds` can never exceed global `max_adds` (BUG 03).
    pub fn effective_max_adds_for(&self, rule: Option<&WalletRule>) -> u32 {
        if self.max_adds == 0 {
            0
        } else {
            rule.and_then(|r| r.max_adds)
                .map_or(self.max_adds, |w| w.min(self.max_adds))
        }
    }
    /// Unified effective same-direction add-on policy across both non-net and `TargetNetPosition` modes (A04).
    ///
    /// - Non-net (`net_mode == false`): `global.max_adds == 0` or `wallet.max_adds == Some(0)` disables;
    ///   otherwise bounded by `min(global.max_adds, wallet.max_adds)`.
    /// - `TargetNetPosition` (`net_mode == true`): `net_continuous_add == false` is a hard kill-switch
    ///   (even when `global.max_adds > 0` or `wallet.max_adds > 0`); `wallet.max_adds == Some(0)` disables;
    ///   `(global=0, wallet=None)` is `Unlimited`; `(global=0, wallet=Some(w))` is `Max(w)`;
    ///   `(global=g, wallet=None)` is `Max(g)`; `(global=g, wallet=Some(w))` is `Max(g.min(w))`.
    pub fn effective_add_limit(&self, net_mode: bool, rule: Option<&WalletRule>) -> AddLimit {
        let w = rule.and_then(|r| r.max_adds);
        if !net_mode {
            if self.max_adds == 0 || w == Some(0) {
                return AddLimit::Disabled;
            }
            return AddLimit::Max(w.map_or(self.max_adds, |x| self.max_adds.min(x)));
        }
        if !self.net_continuous_add || w == Some(0) {
            return AddLimit::Disabled;
        }
        match (self.max_adds, w) {
            (0, None) => AddLimit::Unlimited,
            (0, Some(x)) => AddLimit::Max(x),
            (g, None) => AddLimit::Max(g),
            (g, Some(x)) => AddLimit::Max(g.min(x)),
        }
    }
    /// That for a wallet, by how it is followed under these settings. None: without rules of
    /// its own.
    pub fn add_limit(&self, rule: Option<&WalletRule>) -> AddLimit {
        let net = crate::net_pos::is_net_position_mode(self, rule).is_some();
        self.effective_add_limit(net, rule)
    }
    /// Empty, or that some wallets have no limit on adding although the others do. They are
    /// followed by net position on their own.
    pub fn unlimited_note(&self, rules: &BTreeMap<String, WalletRule>) -> String {
        let unlimited = |rule| self.add_limit(rule) == AddLimit::Unlimited;
        match rules.values().filter(|rule| unlimited(Some(rule))).count() {
            n if n > 0 && !unlimited(None) => {
                format!("（{n} 个单独按净持仓跟的钱包不限次数）")
            }
            _ => String::new(),
        }
    }
    /// These settings in the form in which a change of them is kept. What says the same as
    /// the config is left to the config, so that later edits of the file come through, and
    /// the part of a switch that is off is as if it had never been set.
    pub fn as_stored(&self, cfg: &Config) -> Self {
        let mut new = self.clone();
        if new.trigger == Some(cfg.trigger) {
            new.trigger = None;
        }
        if new.window_ms == Some(cfg.window_ms) {
            new.window_ms = None;
        }
        if new.max_price == Some(cfg.max_price) {
            new.max_price = None;
        }
        if new.chase == Some(cfg.chase) {
            new.chase = None;
        }
        if !new.dynamic_shrink || new.min_fill_ratio == DEFAULT_MIN_FILL_RATIO {
            new.min_fill_ratio = ZERO;
        }
        if !new.catchup_enabled
            || new.catchup_max_age_ms == crate::net_pos::DEFAULT_CATCHUP_MAX_AGE_MS
        {
            new.catchup_max_age_ms = 0;
        }
        if new.wallet_cooldown_mins == DEFAULT_COOLDOWN_MINS {
            new.wallet_cooldown_mins = 0;
        }
        match new.copy_mode {
            CopyMode::Independent => new.confirmations = None,
            CopyMode::SingleLeader => {
                if new.confirmations == Some(cfg.confirmations) {
                    new.confirmations = None;
                }
            }
            CopyMode::Quorum => {
                if new.confirmations.is_none() {
                    new.confirmations = Some(cfg.confirmations.max(2));
                }
            }
        }
        new
    }
    /// Compares two configured snapshots, ignoring deprecated `capital` in live mode
    /// and treating `None` optional overrides as equal to `cfg` defaults.
    pub fn same_for(&self, other: &Self, cfg: &Config, live: bool) -> bool {
        let norm = |r: &Self| Self {
            capital: if live { ZERO } else { r.capital },
            trigger: Some(r.effective_trigger(cfg)),
            window_ms: Some(r.effective_window_ms(cfg)),
            max_price: Some(r.effective_max_price(cfg)),
            chase: Some(r.fixed_chase(cfg)),
            confirmations: Some(r.effective_confirmations(cfg)),
            min_fill_ratio: if !r.dynamic_shrink || r.min_fill_ratio == DEFAULT_MIN_FILL_RATIO {
                ZERO
            } else {
                r.min_fill_ratio
            },
            catchup_max_age_ms: if !r.catchup_enabled
                || r.catchup_max_age_ms == crate::net_pos::DEFAULT_CATCHUP_MAX_AGE_MS
            {
                0
            } else {
                r.catchup_max_age_ms
            },
            wallet_cooldown_mins: match r.wallet_cooldown_mins {
                DEFAULT_COOLDOWN_MINS => 0,
                mins => mins,
            },
            ..r.clone()
        };
        norm(self) == norm(other)
    }
    /// Whether the limits the pre-check lists are those of the risk file `cfg` was read
    /// from. A setting that only the console or the chat has, like the total loss limit or
    /// following resting-order fills, has no place in the file and is not looked at.
    pub fn file_limits_same(&self, cfg: &Config) -> bool {
        self.fixed == cfg.fixed
            && self.ratio == cfg.ratio
            && self.max_order == cfg.max_order
            && self.max_market == cfg.max_market
            && self.max_markets == cfg.max_markets
            && self.loss == cfg.loss
            && self.effective_trigger(cfg) == cfg.trigger
    }
    /// The limits in force: those in the ledger, else the configured ones.
    pub fn load(c: &Connection, cfg: &Config) -> Result<Self> {
        Ok(db::get(c, IN_FORCE)?.unwrap_or_else(|| Self::of(cfg)))
    }
    /// Whether `final_sooner` is turned on. Without limits in the ledger it is not: the
    /// configured ones never turn it on.
    pub fn final_counts_sooner(c: &Connection) -> Result<bool> {
        Ok(db::get::<Self>(c, IN_FORCE)?.is_some_and(|risk| risk.final_sooner))
    }
    /// Whether the nodes are to push what they hear of: `ahead_watch` is turned on, or
    /// `ahead_buys`, which needs the same. The configured limits never turn it on either.
    pub fn watches_ahead(c: &Connection) -> Result<bool> {
        Ok(db::get::<Self>(c, IN_FORCE)?.is_some_and(|risk| risk.ahead_watch || risk.ahead_buys))
    }
    /// Whether `ahead_buys` is turned on. The configured limits never turn it on.
    pub fn buys_ahead(c: &Connection) -> Result<bool> {
        Ok(db::get::<Self>(c, IN_FORCE)?.is_some_and(|risk| risk.ahead_buys))
    }
    /// `cfg` with the limits in force, for the pages that show them.
    pub fn config(c: &Connection, cfg: &Config) -> Result<Config> {
        let mut cfg = cfg.clone();
        Self::load(c, &cfg)?.apply(&mut cfg);
        Ok(cfg)
    }
    /// The entry for a leader's buy of `total` (TargetCash mode / legacy helper).
    pub fn budget(&self, total: Amount) -> Result<Amount> {
        Ok(if self.ratio > ZERO {
            total.cost(self.ratio)?
        } else {
            self.fixed
        }
        .min(self.max_order))
    }
    /// Computes `(cash_budget, optional_share_cap, sizing_label)` applying the selected
    /// sizing mode (`target_cash` / `target_shares` / `balance` / `target_net_position`)
    /// plus triple budget protection:
    /// `min(mode_budget, available_cash * max_balance_pct [if > 0], max_order)`.
    pub fn budget_for(
        &self,
        target_cash: Amount,
        target_qty: Amount,
        limit: Amount,
        available_cash: Amount,
        wallet_fixed: Option<Amount>,
    ) -> Result<(Amount, Option<Amount>, String)> {
        let rule = wallet_fixed.map(|f| WalletRule {
            fixed: Some(f),
            ..Default::default()
        });
        self.budget_for_wallet(
            target_cash,
            target_qty,
            limit,
            available_cash,
            rule.as_ref(),
        )
    }
    /// Like `budget_for`, honoring full per-wallet `ratio`, `sizing_mode`, `fixed`, and `max_order`
    /// overrides while always respecting the global `max_order` and `max_balance_pct` caps (BUG 02).
    pub fn budget_for_wallet(
        &self,
        target_cash: Amount,
        target_qty: Amount,
        limit: Amount,
        available_cash: Amount,
        rule: Option<&WalletRule>,
    ) -> Result<(Amount, Option<Amount>, String)> {
        let wallet_ratio = rule.and_then(|r| r.ratio).filter(|&v| v > ZERO);
        let wallet_fixed = rule.and_then(|r| r.fixed);
        let eff_max_order = rule
            .and_then(|r| r.max_order)
            .map_or(self.max_order, |cap| cap.min(self.max_order));
        let (raw_budget, share_cap, label) = if let Some(ratio) = wallet_ratio {
            let pct = format_pct(ratio);
            let mode = rule.and_then(|r| r.sizing_mode).unwrap_or(self.sizing_mode);
            match mode {
                SizingMode::TargetCash => (
                    target_cash.cost(ratio)?,
                    None,
                    format!("单钱包按目标金额 {pct}"),
                ),
                SizingMode::TargetShares => {
                    let cap_shares = target_qty.cost(ratio)?;
                    let max_cash = cap_shares.ceil_ratio(limit, ONE)?;
                    (
                        max_cash,
                        Some(cap_shares),
                        format!("单钱包按目标份额 {pct}"),
                    )
                }
                SizingMode::Balance => (
                    available_cash.cost(ratio)?,
                    None,
                    format!("单钱包按可用余额 {pct}"),
                ),
                SizingMode::TargetNetPosition => {
                    let cap_shares = target_qty.cost(ratio)?;
                    let max_cash = cap_shares.ceil_ratio(limit, ONE)?;
                    (
                        max_cash,
                        Some(cap_shares),
                        format!("单钱包按目标实时净持仓 {pct}"),
                    )
                }
            }
        } else if let Some(fixed) = wallet_fixed {
            (fixed, None, format!("单钱包固定 {} U", short(fixed)))
        } else if self.ratio == ZERO {
            (self.fixed, None, format!("固定 {} U", short(self.fixed)))
        } else {
            let pct = format_pct(self.ratio);
            let mode = rule.and_then(|r| r.sizing_mode).unwrap_or(self.sizing_mode);
            match mode {
                SizingMode::TargetCash => (
                    target_cash.cost(self.ratio)?,
                    None,
                    format!("按目标金额 {pct}"),
                ),
                SizingMode::TargetShares => {
                    let cap_shares = target_qty.cost(self.ratio)?;
                    let max_cash = cap_shares.ceil_ratio(limit, ONE)?;
                    (max_cash, Some(cap_shares), format!("按目标份额 {pct}"))
                }
                SizingMode::Balance => (
                    available_cash.cost(self.ratio)?,
                    None,
                    format!("按可用余额 {pct}"),
                ),
                SizingMode::TargetNetPosition => {
                    let cap_shares = target_qty.cost(self.ratio)?;
                    let max_cash = cap_shares.ceil_ratio(limit, ONE)?;
                    (
                        max_cash,
                        Some(cap_shares),
                        format!("按目标实时净持仓 {pct}"),
                    )
                }
            }
        };
        let mut capped = raw_budget.min(eff_max_order);
        let eff_bal_pct = self.effective_max_balance_pct_for(rule);
        if eff_bal_pct > ZERO {
            let bal_cap = available_cash.cost(eff_bal_pct)?;
            capped = capped.min(bal_cap);
        }
        Ok((capped, share_cap, label))
    }
    /// Effective per-wallet single-order balance percentage cap (strictly tightens global cap).
    pub fn effective_max_balance_pct_for(&self, rule: Option<&WalletRule>) -> Amount {
        match (
            self.max_balance_pct > ZERO,
            rule.and_then(|r| r.max_balance_pct).filter(|&v| v > ZERO),
        ) {
            (true, Some(w)) => self.max_balance_pct.min(w),
            (true, None) => self.max_balance_pct,
            (false, Some(w)) => w,
            (false, None) => ZERO,
        }
    }
    /// Effective per-wallet relative chase cap (strictly tightens global cap).
    pub fn effective_max_chase_pct_for(&self, rule: Option<&WalletRule>) -> Amount {
        match (
            self.max_chase_pct > ZERO,
            rule.and_then(|r| r.max_chase_pct).filter(|&v| v > ZERO),
        ) {
            (true, Some(w)) => self.max_chase_pct.min(w),
            (true, None) => self.max_chase_pct,
            (false, Some(w)) => w,
            (false, None) => ZERO,
        }
    }
    /// Effective per-wallet single add-on order cap (strictly tightens global cap).
    pub fn effective_add_max_order_for(&self, rule: Option<&WalletRule>) -> Amount {
        match (
            self.add_max_order > ZERO,
            rule.and_then(|r| r.add_max_order).filter(|&v| v > ZERO),
        ) {
            (true, Some(w)) => self.add_max_order.min(w),
            (true, None) => self.add_max_order,
            (false, Some(w)) => w,
            (false, None) => ZERO,
        }
    }
    /// Effective per-wallet minimum add-on interval in ms (larger interval is stricter).
    pub fn effective_add_min_interval_ms_for(&self, rule: Option<&WalletRule>) -> u32 {
        rule.and_then(|r| r.add_min_interval_ms)
            .map_or(self.add_min_interval_ms, |w| {
                self.add_min_interval_ms.max(w)
            })
    }
    /// Resolves effective copy ratio, sizing mode, and explicit source (`independent` / `global` / `fixed_*`).
    pub fn effective_ratio_info(&self, rule: Option<&WalletRule>) -> EffectiveRatioInfo {
        let mode = rule.and_then(|r| r.sizing_mode).unwrap_or(self.sizing_mode);
        if let Some(w_ratio) = rule.and_then(|r| r.ratio).filter(|&v| v > ZERO) {
            return EffectiveRatioInfo {
                global_ratio: self.ratio,
                wallet_ratio: Some(w_ratio),
                effective_ratio: Some(w_ratio),
                ratio_source: "independent",
                ratio_source_cn: "独立",
                sizing_mode: mode,
                fixed_amount: None,
            };
        }
        if let Some(w_fixed) = rule.and_then(|r| r.fixed).filter(|&v| v > ZERO) {
            return EffectiveRatioInfo {
                global_ratio: self.ratio,
                wallet_ratio: None,
                effective_ratio: None,
                ratio_source: "fixed_wallet",
                ratio_source_cn: "单钱包固定",
                sizing_mode: mode,
                fixed_amount: Some(w_fixed),
            };
        }
        if self.ratio > ZERO {
            return EffectiveRatioInfo {
                global_ratio: self.ratio,
                wallet_ratio: None,
                effective_ratio: Some(self.ratio),
                ratio_source: "global",
                ratio_source_cn: "全局",
                sizing_mode: mode,
                fixed_amount: None,
            };
        }
        EffectiveRatioInfo {
            global_ratio: ZERO,
            wallet_ratio: None,
            effective_ratio: None,
            ratio_source: "fixed_global",
            ratio_source_cn: "全局固定",
            sizing_mode: mode,
            fixed_amount: Some(self.fixed.min(self.max_order)),
        }
    }
    /// The largest entry these limits can make (global default, without per-wallet rules).
    pub fn largest(&self) -> Amount {
        if self.ratio > ZERO {
            self.max_order
        } else {
            self.fixed.min(self.max_order)
        }
    }
    /// Upper bound on a single order's cash budget for one wallet rule given `available_cash` (BUG 15).
    pub fn max_order_for_wallet(
        &self,
        rule: Option<&WalletRule>,
        available_cash: Amount,
    ) -> Amount {
        let eff_max = rule
            .and_then(|r| r.max_order)
            .map_or(self.max_order, |cap| cap.min(self.max_order));
        let raw = if let Some(ratio) = rule.and_then(|r| r.ratio).filter(|&v| v > ZERO) {
            let mode = rule.and_then(|r| r.sizing_mode).unwrap_or(self.sizing_mode);
            match mode {
                SizingMode::Balance => available_cash.cost(ratio).unwrap_or(eff_max),
                SizingMode::TargetCash
                | SizingMode::TargetShares
                | SizingMode::TargetNetPosition => eff_max,
            }
        } else if let Some(fixed) = rule.and_then(|r| r.fixed) {
            fixed
        } else if self.ratio > ZERO {
            let mode = rule.and_then(|r| r.sizing_mode).unwrap_or(self.sizing_mode);
            match mode {
                SizingMode::Balance => available_cash.cost(self.ratio).unwrap_or(eff_max),
                SizingMode::TargetCash
                | SizingMode::TargetShares
                | SizingMode::TargetNetPosition => eff_max,
            }
        } else {
            self.fixed
        };
        let mut out = raw.min(eff_max);
        let eff_bal_pct = self.effective_max_balance_pct_for(rule);
        if eff_bal_pct > ZERO
            && let Ok(bal_cap) = available_cash.cost(eff_bal_pct)
        {
            out = out.min(bal_cap);
        }
        out
    }
    /// Lists per-wallet rules whose effective sizing or cap behavior changes when updating from `self` to `new` (BUG 02).
    pub fn wallet_rule_impacts(
        &self,
        new: &Self,
        rules: &BTreeMap<String, WalletRule>,
    ) -> Vec<(String, String)> {
        let mut impacts = Vec::new();
        for (addr, r) in rules {
            if r.ratio.is_some() && r.sizing_mode.is_none() && self.sizing_mode != new.sizing_mode {
                impacts.push((
                    addr.clone(),
                    format!(
                        "该钱包独立比例 {} 继承全局比例口径，将从「{}」变为「{}」",
                        format_pct(r.ratio.unwrap_or(ZERO)),
                        self.sizing_mode.cn(),
                        new.sizing_mode.cn()
                    ),
                ));
            }
            if r.ratio.is_none()
                && r.sizing_mode == Some(SizingMode::TargetNetPosition)
                && self.ratio > ZERO
                && new.ratio == ZERO
            {
                impacts.push((
                    addr.clone(),
                    "该钱包设置了净持仓口径但未设独立比例；全局切换为固定金额后，其净持仓模式将同步清除并改按全局固定金额跟单"
                        .to_owned(),
                ));
            }
            if r.max_order.is_none()
                && new.max_order > self.max_order
                && (r.ratio.is_some() || r.fixed.is_some_and(|f| f > self.max_order))
            {
                impacts.push((
                    addr.clone(),
                    format!(
                        "该钱包独立规则受全局单笔上限约束，将从 {} U 放宽到 {} U",
                        short(self.max_order),
                        short(new.max_order)
                    ),
                ));
            }
            // What the change does to all the others is in the list of changes.
            let (from, to) = (self.add_limit(Some(r)), new.add_limit(Some(r)));
            if to.most() > from.most() && (from, to) != (self.add_limit(None), new.add_limit(None))
            {
                impacts.push((addr.clone(), format!("该钱包同向加仓：{from} → {to}")));
            }
        }
        impacts
    }
    /// Why the console may not set these limits, one reason each. Limits that could never
    /// open an entry are refused too: they would look like a working setting.
    pub fn problems(&self) -> Vec<String> {
        self.problems_for(false)
    }
    pub fn problems_for(&self, live: bool) -> Vec<String> {
        let most = Amount(MOST * ONE.0);
        let mut p = vec![];
        let zero_bad = if live {
            [self.max_order, self.max_market, self.loss].contains(&ZERO) || self.max_markets == 0
        } else {
            [self.capital, self.max_order, self.max_market, self.loss].contains(&ZERO)
                || self.max_markets == 0
        };
        if zero_bad {
            p.push(
                if live {
                    "单笔上限、每期累计买入和亏损上限都要大于 0，同时持仓市场至少 1 个"
                } else {
                    "策略本金、单笔上限、每期累计买入和亏损上限都要大于 0，同时持仓市场至少 1 个"
                }
                .to_owned(),
            );
        }
        let over_most = [
            self.fixed,
            self.max_order,
            self.max_market,
            self.loss,
            self.total_loss,
        ]
        .iter()
        .any(|a| *a > most)
            || (!live && self.capital > most);
        if over_most || self.max_markets > MOST_MARKETS {
            p.push(format!(
                "金额最多 {MOST} U，同时持仓市场最多 {MOST_MARKETS} 个"
            ));
        }
        if self.ratio > ONE {
            p.push("比例最多 1，即目标买入额的 100%".to_owned());
        }
        if self.ratio == ZERO {
            if self.sizing_mode == SizingMode::TargetNetPosition {
                p.push("按目标实时净持仓比例跟单必须设置大于 0 的跟单比例（例如 5%）".to_owned());
            }
            if self.fixed == ZERO {
                p.push("每单金额要大于 0".to_owned());
            } else if self.fixed > self.max_order {
                p.push(format!(
                    "每单金额 {} U 超过单笔上限 {} U，实际只会下 {} U。请一起调高单笔上限",
                    self.fixed, self.max_order, self.max_order
                ));
            }
        }
        let top = self.largest();
        if top > ZERO {
            let what = if self.ratio > ZERO {
                format!("单笔上限 {top} U")
            } else {
                format!("每单金额 {top} U")
            };
            let mut caps = vec![
                ("每期累计买入", self.max_market),
                ("亏损上限", self.loss),
                ("累计亏损上限", self.total_loss),
            ];
            if !live {
                caps.push(("策略本金", self.capital));
            }
            for (name, cap) in caps {
                if cap > ZERO && top > cap {
                    p.push(format!("{what} 超过{name} {cap} U，这样的一单开不出来"));
                }
            }
        }
        if let Some(tr) = self.trigger
            && (tr == ZERO || tr > most)
        {
            p.push(format!("触发门槛必须在 0 到 {MOST} U 之间"));
        }
        if let Some(w) = self.window_ms
            && !(1000..300_000).contains(&w)
        {
            p.push("触发窗口必须在 1 到 299 秒之间".into());
        }
        if let Some(mp) = self.max_price
            && (mp == ZERO || mp > ONE)
        {
            p.push("最高买价必须在 0 到 1 之间（例如 0.85）".into());
        }
        if self.chase.is_some_and(|v| v >= ONE) {
            p.push("固定追价是价格，不是百分比，必须小于 1（例如 0.05 就是最多贵 0.05）".into());
        }
        if self.max_loss_streak > MOST_STREAK || self.wallet_loss_streak > MOST_STREAK {
            p.push(format!("连续亏损保护次数最多 {MOST_STREAK} 次"));
        }
        if self.wallet_cooldown_mins > MOST_COOLDOWN_MINS {
            p.push(format!("钱包冷却时间最多 {MOST_COOLDOWN_MINS} 分钟"));
        }
        if self.max_balance_pct > ONE {
            p.push("单笔占余额上限必须在 0 到 1 之间（例如 0.1 表示 10%）".into());
        }
        if self.max_chase_pct > ONE {
            p.push("相对追价上限必须在 0 到 1 之间（例如 0.2 表示 20%）".into());
        }
        if self.min_fill_ratio > ZERO
            && (self.min_fill_ratio < MIN_ALLOWED_FILL_RATIO || self.min_fill_ratio > ONE)
        {
            p.push("缩单最低比例必须在 0.1 到 1 之间（例如 0.95 表示 95%，0.4 表示 40%）".into());
        }
        if self.limit_wait_ms > MOST_LIMIT_WAIT_MS {
            p.push(format!("限价回落等待时长最多 {MOST_LIMIT_WAIT_MS} 毫秒"));
        }
        if self.max_adds > MOST_ADDS {
            p.push(format!("同地址同向加仓次数上限最多 {MOST_ADDS} 次"));
        }
        if self.add_min_interval_ms > 300_000 {
            p.push("同向加仓最小间隔最多 300000 毫秒（5 分钟）".into());
        }
        if self.add_max_order > most {
            p.push(format!("同向加仓单笔上限最多 {MOST} U"));
        }
        if self.add_cutoff_ms > 300_000 {
            p.push("同向加仓收盘前禁开时长最多 300000 毫秒（5 分钟）".into());
        }
        if self.pre_round_secs > 3600 {
            p.push("盘前开仓窗口最多 3600 秒（1 小时）".into());
        }
        if self.pre_round_max_order > most {
            p.push(format!("盘前单笔上限最多 {MOST} U"));
        }
        if self.catchup_max_age_ms > crate::net_pos::MAX_CATCHUP_AGE_MS {
            p.push(format!(
                "漏单补齐有效时长最多 {} 毫秒（{} 分钟）",
                crate::net_pos::MAX_CATCHUP_AGE_MS,
                crate::net_pos::MAX_CATCHUP_AGE_MS / 60_000
            ));
        }
        if self.catchup_max_order > most {
            p.push(format!("单次漏单补齐上限最多 {MOST} U"));
        }
        if self.catchup_max_order > ZERO && self.catchup_max_order > self.max_order {
            p.push(format!(
                "单次漏单补齐上限 {} U 不能超过单笔上限 {} U",
                self.catchup_max_order, self.max_order
            ));
        }
        if self.net_deviation_alert_bps > 0
            && !(100..=crate::net_pos::MAX_DEVIATION_ALERT_BPS)
                .contains(&self.net_deviation_alert_bps)
        {
            p.push("持仓偏离提醒阈值须为 0（关闭）或在 1% 到 100%（100–10000 bps）之间".into());
        }
        if let Some(c) = self.confirmations {
            if self.copy_mode == CopyMode::Quorum {
                if !(2..=MOST_CONFIRMATIONS).contains(&c) {
                    p.push(format!(
                        "同向确认钱包数必须在 2 到 {MOST_CONFIRMATIONS} 个之间"
                    ));
                }
            } else if c == 0 || c > MOST_CONFIRMATIONS {
                p.push(format!("确认钱包数必须在 1 到 {MOST_CONFIRMATIONS} 个之间"));
            }
        }
        p
    }
    /// Whether `new` allows more money at risk anywhere.
    pub fn raises(&self, new: &Self) -> bool {
        self.raises_for(new, false)
    }
    pub fn raises_for(&self, new: &Self, live: bool) -> bool {
        let weaker_streak = |old: u32, cur: u32| old > 0 && (cur == 0 || cur > old);
        let weaker_cap = |old: Amount, cur: Amount| old > ZERO && (cur == ZERO || cur > old);
        let eff_cd = |m: u32| if m == 0 { DEFAULT_COOLDOWN_MINS } else { m };
        let eff_catchup_age = |r: &Self| {
            if !r.catchup_enabled {
                0
            } else {
                crate::net_pos::effective_catchup_age_ms(r)
            }
        };
        let looser_mode = (self.copy_mode != CopyMode::Independent
            && new.copy_mode == CopyMode::Independent)
            || (self.copy_mode == CopyMode::Quorum && new.copy_mode != CopyMode::Quorum)
            || (self.copy_mode == CopyMode::Quorum
                && new.copy_mode == CopyMode::Quorum
                && new.confirmations.unwrap_or(2) < self.confirmations.unwrap_or(2));
        (!live && new.capital > self.capital)
            || looser_mode
            // No limit is 0 as well, when following by net position.
            || new.add_limit(None).most() > self.add_limit(None).most()
            || (!self.requote_on_zero_fill && new.requote_on_zero_fill)
            || (!self.exact_tick_recovery && new.exact_tick_recovery)
            || (!self.allow_pre_round && new.allow_pre_round)
            || (self.pre_round_secs > 0
                && (new.pre_round_secs == 0 || new.pre_round_secs > self.pre_round_secs))
            || weaker_cap(self.pre_round_max_order, new.pre_round_max_order)
            || (!self.pre_round_allow_add && new.pre_round_allow_add)
            || (!self.catchup_enabled && new.catchup_enabled)
            || (!self.catchup_use_current_limit && new.catchup_use_current_limit)
            || (!self.auto_sync_in_flight && new.auto_sync_in_flight)
            || (!self.follow_maker_buys && new.follow_maker_buys)
            || (!self.ioc_buys && new.ioc_buys)
            || (!self.final_sooner && new.final_sooner)
            || (!self.ahead_buys && new.ahead_buys)
            || eff_catchup_age(new) > eff_catchup_age(self)
            || weaker_cap(self.catchup_max_order, new.catchup_max_order)
            || (!self.net_continuous_add && new.net_continuous_add)
            || (!self.small_fill_accumulate && new.small_fill_accumulate)
            || (!self.allow_manual_takeover && new.allow_manual_takeover)
            || (self.add_min_interval_ms > 0
                && (new.add_min_interval_ms == 0
                    || new.add_min_interval_ms < self.add_min_interval_ms))
            || weaker_cap(self.add_max_order, new.add_max_order)
            || (self.add_no_raise_avg_cost && !new.add_no_raise_avg_cost)
            || (self.add_cutoff_ms > 0 && new.add_cutoff_ms < self.add_cutoff_ms)
            || new.largest() > self.largest()
            || new.max_order > self.max_order
            || new.max_market > self.max_market
            || new.max_markets > self.max_markets
            || new.loss > self.loss
            || weaker_cap(self.total_loss, new.total_loss)
            || (new.ratio > ZERO) != (self.ratio > ZERO)
            || new.ratio > self.ratio
            || new.sizing_mode != self.sizing_mode
            || weaker_cap(self.max_balance_pct, new.max_balance_pct)
            || weaker_cap(self.max_chase_pct, new.max_chase_pct)
            || (!self.dynamic_shrink && new.dynamic_shrink)
            || (new.dynamic_shrink
                && new.effective_min_fill_ratio() < self.effective_min_fill_ratio())
            || new.limit_wait_ms > self.limit_wait_ms
            || (!self.instant_follow && new.instant_follow)
            || matches!((self.trigger, new.trigger), (Some(o), Some(n)) if n < o)
            || matches!((self.window_ms, new.window_ms), (Some(o), Some(n)) if n > o)
            || matches!((self.max_price, new.max_price), (Some(o), Some(n)) if n > o)
            || matches!((self.chase, new.chase), (Some(o), Some(n)) if n > o)
            || weaker_streak(self.max_loss_streak, new.max_loss_streak)
            || weaker_streak(self.wallet_loss_streak, new.wallet_loss_streak)
            || eff_cd(new.wallet_cooldown_mins) < eff_cd(self.wallet_cooldown_mins)
    }
    /// Like `raises_for`, resolving `None` strategy fields against `cfg`.
    pub fn raises_with(&self, new: &Self, cfg: &Config, live: bool) -> bool {
        self.raises_for(new, live)
            || new.effective_trigger(cfg) < self.effective_trigger(cfg)
            || new.effective_window_ms(cfg) > self.effective_window_ms(cfg)
            || new.effective_max_price(cfg) > self.effective_max_price(cfg)
            || new.fixed_chase(cfg) > self.fixed_chase(cfg)
            || new.effective_confirmations(cfg) < self.effective_confirmations(cfg)
    }
    /// One line per change, old → new.
    pub fn changes(&self, new: &Self) -> Vec<String> {
        self.changes_for(new, false)
    }
    pub fn changes_for(&self, new: &Self, live: bool) -> Vec<String> {
        self.changes_inner(new, None, live)
    }
    pub fn changes_with(&self, new: &Self, cfg: &Config, live: bool) -> Vec<String> {
        self.changes_inner(new, Some(cfg), live)
    }
    fn changes_inner(&self, new: &Self, cfg: Option<&Config>, live: bool) -> Vec<String> {
        fn amount(lines: &mut Vec<String>, name: &str, old: Amount, new: Amount) {
            if old != new {
                lines.push(format!("{name}：{old} → {new} U"));
            }
        }
        let size = |r: &Self| {
            if r.ratio > ZERO {
                match r.sizing_mode {
                    SizingMode::TargetCash => format!("目标买入额 × {}", format_pct(r.ratio)),
                    SizingMode::TargetShares => format!("目标买入份额 × {}", format_pct(r.ratio)),
                    SizingMode::Balance => format!("可用余额 × {}", format_pct(r.ratio)),
                    SizingMode::TargetNetPosition => {
                        format!("目标实时净持仓 × {}", format_pct(r.ratio))
                    }
                }
            } else {
                format!("{} U", r.fixed)
            }
        };
        let mut lines = vec![];
        if !live {
            amount(&mut lines, "策略本金", self.capital, new.capital);
        }
        let (from, to) = (size(self), size(new));
        if from != to {
            lines.push(format!("每单金额：{from} → {to}"));
        } else if self.fixed != new.fixed {
            amount(
                &mut lines,
                "固定金额（按比例下单时不用）",
                self.fixed,
                new.fixed,
            );
        } else if self.sizing_mode != new.sizing_mode {
            lines.push(format!(
                "比例模式：{} → {}",
                self.sizing_mode.cn(),
                new.sizing_mode.cn()
            ));
        }
        amount(&mut lines, "单笔上限", self.max_order, new.max_order);
        if self.max_balance_pct != new.max_balance_pct {
            let fmt_cap = |v: Amount| {
                if v == ZERO {
                    "关闭".to_owned()
                } else {
                    format!("不超过可用余额 {}", format_pct(v))
                }
            };
            lines.push(format!(
                "单笔余额占比上限：{} → {}",
                fmt_cap(self.max_balance_pct),
                fmt_cap(new.max_balance_pct)
            ));
        }
        amount(&mut lines, "每期累计买入", self.max_market, new.max_market);
        if self.max_markets != new.max_markets {
            lines.push(format!(
                "同时持仓市场：{} → {} 个",
                self.max_markets, new.max_markets
            ));
        }
        amount(&mut lines, "亏损上限", self.loss, new.loss);
        if self.total_loss != new.total_loss {
            let show = |v: Amount| {
                if v == ZERO {
                    "关闭".to_owned()
                } else {
                    format!("{v} U")
                }
            };
            lines.push(format!(
                "累计亏损上限：{} → {}{}",
                show(self.total_loss),
                show(new.total_loss),
                if self.total_loss == ZERO {
                    "（从现在起累计）"
                } else {
                    ""
                }
            ));
        }
        if self.instant_follow != new.instant_follow {
            let threshold_desc = match cfg {
                Some(cfg) => format!(
                    "按金额门槛（{} 秒内主动买满 {} U）",
                    new.effective_window_ms(cfg) / 1000,
                    short(new.effective_trigger(cfg))
                ),
                None => "按金额门槛".to_owned(),
            };
            if new.instant_follow {
                lines.push(format!(
                    "触发模式：{threshold_desc} → 即时跟单（一有主动买入就自动跟）"
                ));
            } else {
                lines.push(format!("触发模式：即时跟单 → {threshold_desc}"));
            }
        }
        if let Some(cfg) = cfg {
            let (ot, nt) = (self.effective_trigger(cfg), new.effective_trigger(cfg));
            if ot != nt {
                lines.push(format!("触发门槛：{ot} → {nt} U"));
            }
            let (ow, nw) = (self.effective_window_ms(cfg), new.effective_window_ms(cfg));
            if ow != nw {
                lines.push(format!("触发窗口：{} → {} 秒", ow / 1000, nw / 1000));
            }
            let (op, np) = (self.effective_max_price(cfg), new.effective_max_price(cfg));
            if op != np {
                lines.push(format!("最高买价：{op} → {np}"));
            }
            let (oc, nc) = (self.fixed_chase(cfg), new.fixed_chase(cfg));
            if oc != nc {
                lines.push(format!("固定追价：{oc} → {nc}"));
            }
        } else {
            if self.trigger != new.trigger
                && let Some(n) = new.trigger
            {
                match self.trigger {
                    Some(o) => lines.push(format!("触发门槛：{o} → {n} U")),
                    None => lines.push(format!("触发门槛：调整为 {n} U")),
                }
            }
            if self.window_ms != new.window_ms
                && let Some(n) = new.window_ms
            {
                match self.window_ms {
                    Some(o) => lines.push(format!("触发窗口：{} → {} 秒", o / 1000, n / 1000)),
                    None => lines.push(format!("触发窗口：调整为 {} 秒", n / 1000)),
                }
            }
            if self.max_price != new.max_price
                && let Some(n) = new.max_price
            {
                match self.max_price {
                    Some(o) => lines.push(format!("最高买价：{o} → {n}")),
                    None => lines.push(format!("最高买价：调整为 {n}")),
                }
            }
            if self.chase != new.chase
                && let Some(n) = new.chase
            {
                match self.chase {
                    Some(o) => lines.push(format!("固定追价：{o} → {n}")),
                    None => lines.push(format!("固定追价：调整为 {n}")),
                }
            }
        }
        if self.max_chase_pct != new.max_chase_pct {
            let fmt_c = |v: Amount| {
                if v == ZERO {
                    "关闭（仅用固定追价）".to_owned()
                } else {
                    format!("不超过目标均价 +{}", format_pct(v))
                }
            };
            lines.push(format!(
                "相对追价上限：{} → {}",
                fmt_c(self.max_chase_pct),
                fmt_c(new.max_chase_pct)
            ));
        }
        if self.dynamic_shrink != new.dynamic_shrink
            || (new.dynamic_shrink
                && self.effective_min_fill_ratio() != new.effective_min_fill_ratio())
        {
            let fmt_sh = |on: bool, r: Amount| {
                if on {
                    format!("开启（最低凑齐 {}）", format_pct(r))
                } else {
                    "关闭（必须全额凑齐）".to_owned()
                }
            };
            lines.push(format!(
                "盘口不足动态缩单：{} → {}",
                fmt_sh(self.dynamic_shrink, self.effective_min_fill_ratio()),
                fmt_sh(new.dynamic_shrink, new.effective_min_fill_ratio())
            ));
        }
        if self.limit_wait_ms != new.limit_wait_ms {
            let fmt_w = |ms: u32| {
                if ms == 0 {
                    "关闭（立即判定）".to_owned()
                } else {
                    format!("开启（最长等 {ms} 毫秒）")
                }
            };
            lines.push(format!(
                "限价回落短等：{} → {}",
                fmt_w(self.limit_wait_ms),
                fmt_w(new.limit_wait_ms)
            ));
        }
        let fmt_mode = |r: &Self| match r.copy_mode {
            CopyMode::SingleLeader => {
                let n = cfg.map_or_else(
                    || r.confirmations.unwrap_or(1).max(1),
                    |c| r.effective_confirmations(c),
                );
                if n > 1 {
                    format!("{}（需 {n} 个钱包同向）", CopyMode::SingleLeader.cn())
                } else {
                    CopyMode::SingleLeader.cn().to_owned()
                }
            }
            CopyMode::Independent => CopyMode::Independent.cn().to_owned(),
            CopyMode::Quorum => {
                let n = cfg.map_or_else(
                    || r.confirmations.unwrap_or(2).max(2),
                    |c| r.effective_confirmations(c),
                );
                format!("{}（需 {n} 个钱包）", CopyMode::Quorum.cn())
            }
        };
        if fmt_mode(self) != fmt_mode(new) {
            lines.push(format!(
                "同场多钱包模式：{} → {}",
                fmt_mode(self),
                fmt_mode(new)
            ));
        }
        let (from, to) = (self.add_limit(None), new.add_limit(None));
        if from != to {
            lines.push(format!("同地址同向加仓：{from} → {to}"));
        } else if self.max_adds != new.max_adds {
            lines.push(format!(
                "同地址同向加仓上限：{} 次 → {} 次（净持仓连续加仓关着，仍是{to}）",
                self.max_adds, new.max_adds
            ));
        }
        if self.requote_on_zero_fill != new.requote_on_zero_fill {
            let fmt_r = |on: bool| {
                if on {
                    "开启（实盘仅只读影子实验，不自动重发）"
                } else {
                    "关闭"
                }
            };
            lines.push(format!(
                "零成交影子重报实验：{} → {}",
                fmt_r(self.requote_on_zero_fill),
                fmt_r(new.requote_on_zero_fill)
            ));
        }
        if self.exact_tick_recovery != new.exact_tick_recovery {
            lines.push(format!(
                "单笔精确档位还原：{} → {}",
                if self.exact_tick_recovery {
                    "开启（仅还原单笔 1-wei 截断）"
                } else {
                    "关闭（严格按原始截断均价）"
                },
                if new.exact_tick_recovery {
                    "开启（仅还原单笔 1-wei 截断）"
                } else {
                    "关闭（严格按原始截断均价）"
                }
            ));
        }
        if self.add_min_interval_ms != new.add_min_interval_ms {
            let fmt_i = |ms: u32| {
                if ms == 0 {
                    "关闭".to_owned()
                } else {
                    format!("{ms} 毫秒")
                }
            };
            lines.push(format!(
                "同向加仓最小间隔：{} → {}",
                fmt_i(self.add_min_interval_ms),
                fmt_i(new.add_min_interval_ms)
            ));
        }
        if self.add_max_order != new.add_max_order {
            let fmt_a = |v: Amount| {
                if v == ZERO {
                    "沿用单笔上限".to_owned()
                } else {
                    format!("{v} U")
                }
            };
            lines.push(format!(
                "同向加仓单笔上限：{} → {}",
                fmt_a(self.add_max_order),
                fmt_a(new.add_max_order)
            ));
        }
        if self.add_no_raise_avg_cost != new.add_no_raise_avg_cost {
            lines.push(format!(
                "加仓不拉高持仓均价：{} → {}",
                if self.add_no_raise_avg_cost {
                    "开启"
                } else {
                    "关闭"
                },
                if new.add_no_raise_avg_cost {
                    "开启"
                } else {
                    "关闭"
                }
            ));
        }
        if self.add_cutoff_ms != new.add_cutoff_ms {
            let fmt_c = |ms: u32| {
                if ms == 0 {
                    "沿用收盘禁开".to_owned()
                } else {
                    format!("收盘前 {} 秒禁加仓", ms / 1000)
                }
            };
            lines.push(format!(
                "同向加仓收盘禁开：{} → {}",
                fmt_c(self.add_cutoff_ms),
                fmt_c(new.add_cutoff_ms)
            ));
        }
        if self.allow_pre_round != new.allow_pre_round {
            lines.push(format!(
                "盘前开仓（未到开盘时间）：{} → {}",
                if self.allow_pre_round {
                    "允许"
                } else {
                    "禁止"
                },
                if new.allow_pre_round {
                    "允许"
                } else {
                    "禁止"
                }
            ));
        }
        if self.pre_round_secs != new.pre_round_secs {
            let fmt_p = |s: u32| {
                if s == 0 {
                    "不限（按交易所开盘时间）".to_owned()
                } else {
                    format!("开盘前 {s} 秒内")
                }
            };
            lines.push(format!(
                "盘前开仓窗口：{} → {}",
                fmt_p(self.pre_round_secs),
                fmt_p(new.pre_round_secs)
            ));
        }
        if self.pre_round_max_order != new.pre_round_max_order {
            let fmt_pm = |v: Amount| {
                if v == ZERO {
                    "沿用单笔上限".to_owned()
                } else {
                    format!("{v} U")
                }
            };
            lines.push(format!(
                "盘前单笔上限：{} → {}",
                fmt_pm(self.pre_round_max_order),
                fmt_pm(new.pre_round_max_order)
            ));
        }
        if self.pre_round_allow_add != new.pre_round_allow_add {
            lines.push(format!(
                "盘前允许同向加仓：{} → {}",
                if self.pre_round_allow_add {
                    "允许"
                } else {
                    "禁止"
                },
                if new.pre_round_allow_add {
                    "允许"
                } else {
                    "禁止"
                }
            ));
        }
        if self.catchup_enabled != new.catchup_enabled
            || (new.catchup_enabled
                && crate::net_pos::effective_catchup_age_ms(self)
                    != crate::net_pos::effective_catchup_age_ms(new))
        {
            let fmt_cu = |on: bool, age_ms: u32| {
                if on {
                    format!("开启（仅下次合格买入补齐，有效 {} 秒）", age_ms / 1000)
                } else {
                    "关闭（漏单不自动补齐）".to_owned()
                }
            };
            lines.push(format!(
                "净持仓漏单补齐：{} → {}",
                fmt_cu(
                    self.catchup_enabled,
                    crate::net_pos::effective_catchup_age_ms(self)
                ),
                fmt_cu(
                    new.catchup_enabled,
                    crate::net_pos::effective_catchup_age_ms(new)
                ),
            ));
        }
        if self.catchup_use_current_limit != new.catchup_use_current_limit {
            lines.push(format!(
                "漏单补齐按当前价上限：{} → {}",
                if self.catchup_use_current_limit {
                    "开启（按当前波次追价上限，仍受最高买价/追价/不拉高均价约束）"
                } else {
                    "关闭（严格受旧碎片历史限价约束）"
                },
                if new.catchup_use_current_limit {
                    "开启（按当前波次追价上限，仍受最高买价/追价/不拉高均价约束）"
                } else {
                    "关闭（严格受旧碎片历史限价约束）"
                },
            ));
        }
        if self.auto_sync_in_flight != new.auto_sync_in_flight {
            lines.push(format!(
                "确认后自动补在途漏单：{} → {}",
                if self.auto_sync_in_flight {
                    "开启（前笔确认后自动补齐在途期间差额）"
                } else {
                    "关闭（前笔确认后不自动补单）"
                },
                if new.auto_sync_in_flight {
                    "开启（前笔确认后自动补齐在途期间差额）"
                } else {
                    "关闭（前笔确认后不自动补单）"
                },
            ));
        }
        if self.follow_maker_buys != new.follow_maker_buys {
            lines.push(format!(
                "跟随被动挂单买入（maker）：{} → {}",
                if self.follow_maker_buys {
                    "开启（主动买入与被动挂单成交均跟）"
                } else {
                    "关闭（仅跟主动买入）"
                },
                if new.follow_maker_buys {
                    "开启（主动买入与被动挂单成交均跟）"
                } else {
                    "关闭（仅跟主动买入）"
                },
            ));
        }
        if self.ioc_buys != new.ioc_buys {
            let named = |on: bool| {
                if on {
                    "IOC（能成交多少算多少，剩下的取消）"
                } else {
                    "FOK（不能全部成交就整单取消）"
                }
            };
            lines.push(format!(
                "实盘买单的订单类型：{} → {}",
                named(self.ioc_buys),
                named(new.ioc_buys)
            ));
        }
        if self.final_sooner != new.final_sooner {
            let named = |on: bool| {
                if on {
                    format!("按链上最终确认（至少低于最新区块 {FINAL_DEPTH} 个）")
                } else {
                    "按固定的确认区块数".to_owned()
                }
            };
            lines.push(format!(
                "自己订单和执行钱包的确认方式：{} → {}",
                named(self.final_sooner),
                named(new.final_sooner)
            ));
        }
        if self.ahead_watch != new.ahead_watch {
            let named = |on: bool| {
                if on {
                    "开启（只记录，不下单）"
                } else {
                    "关闭"
                }
            };
            lines.push(format!(
                "提前看（记录节点提前推送的平台结算交易）：{} → {}",
                named(self.ahead_watch),
                named(new.ahead_watch)
            ));
        }
        if self.ahead_buys != new.ahead_buys {
            let named = |on: bool| {
                if on {
                    "开启（对方的买入还没上链就跟着下单）"
                } else {
                    "关闭（等成交上链再下单）"
                }
            };
            lines.push(format!(
                "提前下单（按节点提前推送的平台结算交易）：{} → {}",
                named(self.ahead_buys),
                named(new.ahead_buys)
            ));
        }
        if self.catchup_max_order != new.catchup_max_order {
            let fmt_co = |v: Amount| {
                if v == ZERO {
                    "沿用单笔上限".to_owned()
                } else {
                    format!("{v} U")
                }
            };
            lines.push(format!(
                "单次漏单补齐上限：{} → {}",
                fmt_co(self.catchup_max_order),
                fmt_co(new.catchup_max_order)
            ));
        }
        if self.net_continuous_add != new.net_continuous_add {
            lines.push(format!(
                "净持仓连续同步加仓：{} → {}",
                if self.net_continuous_add {
                    "开启"
                } else {
                    "关闭"
                },
                if new.net_continuous_add {
                    "开启"
                } else {
                    "关闭"
                },
            ));
        }
        if self.small_fill_accumulate != new.small_fill_accumulate {
            lines.push(format!(
                "小额成交暂存合并：{} → {}",
                if self.small_fill_accumulate {
                    "开启"
                } else {
                    "关闭"
                },
                if new.small_fill_accumulate {
                    "开启"
                } else {
                    "关闭"
                },
            ));
        }
        if self.allow_manual_takeover != new.allow_manual_takeover {
            lines.push(format!(
                "允许手动接管已有旧持仓：{} → {}",
                if self.allow_manual_takeover {
                    "允许"
                } else {
                    "关闭"
                },
                if new.allow_manual_takeover {
                    "允许"
                } else {
                    "关闭"
                },
            ));
        }
        if self.net_deviation_alert_bps != new.net_deviation_alert_bps {
            let fmt_dev = |bps: u32| {
                if bps == 0 {
                    "关闭".to_owned()
                } else {
                    crate::net_pos::format_signed_bps(i64::from(bps))
                        .trim_start_matches('+')
                        .to_owned()
                }
            };
            lines.push(format!(
                "持仓比例偏离提醒阈值：{} → {}",
                fmt_dev(self.net_deviation_alert_bps),
                fmt_dev(new.net_deviation_alert_bps)
            ));
        }
        if self.max_loss_streak != new.max_loss_streak {
            let fmt_s = |n: u32| {
                if n == 0 {
                    "关闭".to_owned()
                } else {
                    format!("连亏 {n} 期自动暂停")
                }
            };
            lines.push(format!(
                "全局连亏保护：{} → {}",
                fmt_s(self.max_loss_streak),
                fmt_s(new.max_loss_streak)
            ));
        }
        if self.wallet_loss_streak != new.wallet_loss_streak {
            let fmt_w = |n: u32| {
                if n == 0 {
                    "关闭".to_owned()
                } else {
                    format!("连亏 {n} 期冷却")
                }
            };
            lines.push(format!(
                "单钱包连亏保护：{} → {}",
                fmt_w(self.wallet_loss_streak),
                fmt_w(new.wallet_loss_streak)
            ));
        }
        if self.wallet_cooldown_mins != new.wallet_cooldown_mins {
            let fmt_m = |n: u32| {
                if n == 0 {
                    "默认 30 分钟".to_owned()
                } else {
                    format!("{n} 分钟")
                }
            };
            lines.push(format!(
                "单钱包冷却时长：{} → {}",
                fmt_m(self.wallet_cooldown_mins),
                fmt_m(new.wallet_cooldown_mins)
            ));
        }
        lines
    }
}

/// The configured limits as of the last start, else those of `cfg`.
pub fn configured(c: &Connection, cfg: &Config) -> Result<Risk> {
    Ok(db::get(c, CONFIGURED)?.unwrap_or_else(|| Risk::of(cfg)))
}
/// The limits a start with `cfg` puts in force: the configured ones on a first start and
/// whenever they differ from those of the last start, otherwise those in force.
/// - In live mode, changes to the deprecated `capital` field never reset console edits.
/// - Changes to file strategy fields (`trigger`, `window_ms`, `max_price`, `chase`) take effect
///   on restart.
/// - Console consecutive-loss protections and execution helpers (not present in config files) are preserved across file edits.
pub fn next_start(c: &Connection, cfg: &Config) -> Result<Risk> {
    let live = db::flag(c, "live")?;
    let configured = Risk::of(cfg);
    let cur_strategy = FileStrategy::of(cfg);
    let (Some(last), Some(current)) = (
        db::get::<Risk>(c, CONFIGURED)?,
        db::get::<Risk>(c, IN_FORCE)?,
    ) else {
        return Ok(configured);
    };
    let money_same = last.same_for(&configured, cfg, live);
    let last_strategy = db::get::<FileStrategy>(c, CONFIGURED_STRATEGY)?;
    let strategy_same = match last_strategy {
        Some(ref prev_s) => *prev_s == cur_strategy,
        None => true,
    };
    if money_same && strategy_same {
        return Ok(current);
    }
    let mut next = if !money_same {
        let next_sizing_mode =
            if configured.ratio == ZERO && current.sizing_mode == SizingMode::TargetNetPosition {
                SizingMode::TargetCash
            } else {
                current.sizing_mode
            };
        let next_catchup_max = if current.catchup_max_order > configured.max_order {
            configured.max_order
        } else {
            current.catchup_max_order
        };
        Risk {
            // Preserve console streak protections & execution helpers which have no config-file counterpart.
            instant_follow: current.instant_follow,
            total_loss: current.total_loss,
            max_loss_streak: current.max_loss_streak,
            wallet_loss_streak: current.wallet_loss_streak,
            wallet_cooldown_mins: current.wallet_cooldown_mins,
            sizing_mode: next_sizing_mode,
            max_balance_pct: current.max_balance_pct,
            max_chase_pct: current.max_chase_pct,
            dynamic_shrink: current.dynamic_shrink,
            min_fill_ratio: current.min_fill_ratio,
            limit_wait_ms: current.limit_wait_ms,
            copy_mode: current.copy_mode,
            confirmations: current.confirmations,
            max_adds: current.max_adds,
            requote_on_zero_fill: current.requote_on_zero_fill,
            exact_tick_recovery: current.exact_tick_recovery,
            add_min_interval_ms: current.add_min_interval_ms,
            add_max_order: current.add_max_order,
            add_no_raise_avg_cost: current.add_no_raise_avg_cost,
            add_cutoff_ms: current.add_cutoff_ms,
            allow_pre_round: current.allow_pre_round,
            pre_round_secs: current.pre_round_secs,
            pre_round_max_order: current.pre_round_max_order,
            pre_round_allow_add: current.pre_round_allow_add,
            catchup_enabled: current.catchup_enabled,
            catchup_max_age_ms: current.catchup_max_age_ms,
            catchup_max_order: next_catchup_max,
            net_continuous_add: current.net_continuous_add,
            small_fill_accumulate: current.small_fill_accumulate,
            allow_manual_takeover: current.allow_manual_takeover,
            net_deviation_alert_bps: current.net_deviation_alert_bps,
            catchup_use_current_limit: current.catchup_use_current_limit,
            auto_sync_in_flight: current.auto_sync_in_flight,
            follow_maker_buys: current.follow_maker_buys,
            ioc_buys: current.ioc_buys,
            final_sooner: current.final_sooner,
            ahead_watch: current.ahead_watch,
            ahead_buys: current.ahead_buys,
            // Preserve unchanged strategy overrides when only money limits changed.
            trigger: current.trigger,
            window_ms: current.window_ms,
            max_price: current.max_price,
            chase: current.chase,
            ..configured
        }
    } else {
        current
    };
    if let Some(prev_s) = last_strategy {
        if prev_s.trigger != cur_strategy.trigger {
            next.trigger = None;
        }
        if prev_s.window_ms != cur_strategy.window_ms {
            next.window_ms = None;
        }
        if prev_s.max_price != cur_strategy.max_price {
            next.max_price = None;
        }
        if prev_s.old_chase(cfg).is_some() {
            next.chase = None;
        }
    }
    Ok(next)
}
/// Only a resident process of this version adopts the limits at start and reads them from
/// the ledger. An older one would ignore a change.
pub fn editable(c: &Connection) -> Result<bool> {
    Ok(db::get::<Risk>(c, CONFIGURED)?.is_some())
}

/// At start, puts `next_start` in force. Returns what changed, for an alert.
pub fn adopt(c: &Connection, cfg: &Config, time: i64) -> Result<Option<String>> {
    let prev_strategy = db::get::<FileStrategy>(c, CONFIGURED_STRATEGY)?;
    let old_in_force = db::get::<Risk>(c, IN_FORCE)?;
    let new = next_start(c, cfg)?;
    let mut lines = put_in_force(c, cfg, &new, time)?;
    if let Some(prev_s) = prev_strategy {
        if old_in_force.as_ref().is_none_or(|o| o.trigger.is_none())
            && new.trigger.is_none()
            && prev_s.trigger != cfg.trigger
        {
            lines.push(format!("触发门槛：{} → {} U", prev_s.trigger, cfg.trigger));
        }
        if old_in_force.as_ref().is_none_or(|o| o.window_ms.is_none())
            && new.window_ms.is_none()
            && prev_s.window_ms != cfg.window_ms
        {
            lines.push(format!(
                "触发窗口：{} → {} 秒",
                prev_s.window_ms / 1000,
                cfg.window_ms / 1000
            ));
        }
        if old_in_force.as_ref().is_none_or(|o| o.max_price.is_none())
            && new.max_price.is_none()
            && prev_s.max_price != cfg.max_price
        {
            lines.push(format!(
                "最高买价：{} → {}",
                prev_s.max_price, cfg.max_price
            ));
        }
        if old_in_force.as_ref().is_none_or(|o| o.chase.is_none())
            && new.chase.is_none()
            && let Some(old) = prev_s.old_chase(cfg)
        {
            lines.push(format!("固定追价：{old} → {}", cfg.chase));
        }
    }
    db::put(c, CONFIGURED, &Risk::of(cfg))?;
    db::put(c, CONFIGURED_STRATEGY, &FileStrategy::of(cfg))?;
    if lines.is_empty() {
        return Ok(None);
    }
    // Spaced the way Chinese text sets a Latin word.
    let source = if db::flag(c, "live")? {
        "风控文件"
    } else {
        "config.json "
    };
    let text = format!("{source}有改动，启动时按其生效：\n{}", lines.join("\n"));
    db::audit(c, "risk", json!({"by": "start", "to": new}))?;
    db::emit(c, &alert_id(c), CHANGED, time, &text)?;
    Ok(Some(text))
}

/// How many wallets with a smaller chase of their own are named.
const SHOWN_TIGHTER: usize = 3;
/// What a change of the chase, its relative cap or the highest price comes to, said before it
/// is saved. Empty when none of the three changes.
pub fn chase_notes(c: &Connection, cfg: &Config, old: &Risk, new: &Risk) -> Result<Vec<String>> {
    let set = |r: &Risk| {
        (
            r.fixed_chase(cfg),
            r.max_chase_pct,
            r.effective_max_price(cfg),
        )
    };
    if set(old) == set(new) {
        return Ok(vec![]);
    }
    let mut notes = vec![new.chase_examples(cfg)?];
    let seen = Amount(ONE.0 / 2);
    let most = new.most_for(cfg, seen, None)?;
    if most <= old.most_for(cfg, seen, None)? && new.fixed_chase(cfg) <= old.fixed_chase(cfg) {
        return Ok(notes);
    }
    // A share pays 1, so its price is the part of the rounds that has to be won.
    notes.push(format!(
        "按 {} 买到的，胜率要超过 {} 才不亏，手续费还没算",
        price(most),
        format_pct(most)
    ));
    let chase = new.fixed_chase(cfg);
    if chase > old.fixed_chase(cfg) && new.effective_chase_for_rule(cfg, seen, None)? < chase {
        notes.push(format!(
            "相对追价上限 +{} 比固定追价 {} 更紧，先按它算。要用满固定追价，把它关掉（Telegram 发 /chasepct off，控制台填 0）",
            format_pct(new.max_chase_pct),
            price(chase)
        ));
    }
    // Who has a smaller chase or highest price of their own stays below the new limit. Some
    // of them were held by the old one and not by their own: those move, up to what is theirs.
    let (mut same, mut moved) = (vec![], vec![]);
    for (wallet, rule) in wallet_rules(c)? {
        let own = new.most_for(cfg, seen, Some(&rule))?;
        if own < most && crate::follow::has(c, &wallet)? != Some(false) {
            let was = old.most_for(cfg, seen, Some(&rule))?;
            let name = crate::monitor::display_name(c, &wallet)?;
            if was == own {
                same.push(format!("{name}（0.5 → {}）", price(own)));
            } else {
                moved.push(format!(
                    "{name}（0.5 → 原来 {}，现在 {}）",
                    price(was),
                    price(own)
                ));
            }
        }
    }
    for (what, named) in [("不受影响", same), ("只变到自己的设置为止", moved)] {
        if named.is_empty() {
            continue;
        }
        let more = match named.len() {
            n if n > SHOWN_TIGHTER => format!("等 {n} 个"),
            _ => String::new(),
        };
        notes.push(format!(
            "自己设了更低追价或最高买价的账号{what}：{}{more}",
            named[..named.len().min(SHOWN_TIGHTER)].join("、")
        ));
    }
    Ok(notes)
}

/// A change from the web console. `base` is what the page showed, so that a change made
/// meanwhile is not overwritten. Alerts and audits the change in the same transaction and
/// returns one line per change.
pub fn change(
    c: &Connection,
    cfg: &Config,
    base: &Risk,
    new: &Risk,
    time: i64,
) -> Result<Vec<String>> {
    change_by(c, cfg, base, new, "web", "来自网页控制台", time)
}

/// A change confirmed in a private Telegram chat by an allowlisted user. Shares the same
/// optimistic concurrency (`base`), validation, audit trail, and alert delivery as the web console.
pub fn change_from_telegram(
    c: &Connection,
    cfg: &Config,
    base: &Risk,
    new: &Risk,
    user: i64,
    time: i64,
) -> Result<Vec<String>> {
    // The button can be older than the process, which may have other nodes now.
    let on = |was: bool, is: bool| is && !was;
    if (on(base.ahead_watch, new.ahead_watch) || on(base.ahead_buys, new.ahead_buys))
        && crate::ahead::nodes(c)?.is_empty()
    {
        bail!(Refused(crate::ahead::UNSET.into()));
    }
    change_by(
        c,
        cfg,
        base,
        new,
        &format!("tg:{user}"),
        &format!("来自 Telegram（用户 {user}）"),
        time,
    )
}

/// Turns `ahead_buys` off on the bot's own account, because its use went wrong: `why` says
/// so at the head of the alert. Audited and told like a person's change. It is never
/// refused as one of theirs can be: nothing else of the limits is looked at or touched, and
/// what cannot be read for the alert is left out of it. Says whether the switch was on.
pub fn stop_ahead_buys(c: &Connection, cfg: &Config, why: &str, time: i64) -> Result<bool> {
    let current = Risk::load(c, cfg)?;
    if !current.ahead_buys {
        return Ok(false);
    }
    let new = Risk {
        ahead_buys: false,
        ..current.clone()
    };
    let lines = current.changes_with(&new, cfg, db::flag(c, "live")?);
    db::put(c, IN_FORCE, &new)?;
    crate::ahead::stopped(c, why, time)?;
    bump_risk_version(c)?;
    db::audit(c, "risk", json!({"by": "bot", "from": current, "to": new}))?;
    let holds = Portfolio::load(c, cfg, time).map_or(String::new(), |p| p.summary());
    let body = format!(
        "{why}，下一笔决策起生效\n{}\n{holds}{}",
        lines.join("\n"),
        TotalLoss::below(c)
    );
    db::emit(c, &alert_id(c), CHANGED, time, body.trim_end())?;
    Ok(true)
}

fn change_by(
    c: &Connection,
    cfg: &Config,
    base: &Risk,
    new: &Risk,
    by_audit: &str,
    by_label: &str,
    time: i64,
) -> Result<Vec<String>> {
    if !editable(c)? {
        bail!(Refused(
            "机器人还在用旧版本，改了也不会生效。请先重启换上新版本（实盘：sudo bash live.sh start），再在这里修改"
                .into()
        ));
    }
    let live = db::flag(c, "live")?;
    let current = Risk::load(c, cfg)?;
    if !current.same_for(base, cfg, live) {
        bail!(Refused(
            "风控刚被修改过，页面上的数值已过期。请刷新后重新修改".into()
        ));
    }
    let mut new = new.clone();
    if live {
        // Live mode spends directly from the execution wallet; keep capital unchanged.
        new.capital = current.capital;
    }
    let new = new.as_stored(cfg);
    let problems = new.problems_for(live);
    if !problems.is_empty() {
        bail!(Refused(problems.join("；")));
    }
    if current.same_for(&new, cfg, live) {
        bail!(Refused("没有改动".into()));
    }
    let lines = put_in_force(c, cfg, &new, time)?;
    // A13: If global switches to fixed mode (`new.ratio == ZERO`), clean up any orphaned
    // `WalletRule { sizing_mode: Some(TargetNetPosition), ratio: None }` so no rule silently
    // claims TargetNetPosition while executing fixed-amount trades.
    if new.ratio == ZERO {
        let mut all_rules = wallet_rules(c)?;
        let mut cleaned = false;
        let mut to_remove = Vec::new();
        for (addr, r) in &mut all_rules {
            if r.ratio.is_none() && r.sizing_mode == Some(SizingMode::TargetNetPosition) {
                r.sizing_mode = None;
                cleaned = true;
                if r.is_empty() {
                    to_remove.push(addr.clone());
                }
            }
        }
        for addr in to_remove {
            all_rules.remove(&addr);
        }
        if cleaned {
            db::put(c, WALLET_RULES, &all_rules)?;
        }
    }
    // A07: Disabling `allow_manual_takeover` revokes all unused takeovers and re-isolates them
    // into `waiting_new_round = true` so an old takeover cannot linger after disabling the switch.
    if current.allow_manual_takeover && !new.allow_manual_takeover {
        let _ = crate::net_pos::revoke_unused_takeovers(
            c,
            None,
            true,
            "已关闭允许手动接管开关，撤销未开仓接管并恢复等待新轮",
            time,
        )?;
    }
    // A07: Leaving `TargetNetPosition` revokes unused takeovers for wallets no longer in net mode.
    let was_global_net =
        current.sizing_mode == SizingMode::TargetNetPosition && current.ratio > ZERO;
    let is_global_net = new.sizing_mode == SizingMode::TargetNetPosition && new.ratio > ZERO;
    if was_global_net && !is_global_net {
        let rules_after = wallet_rules(c)?;
        let non_net_wallets: Vec<String> = crate::net_pos::list_active(c)?
            .into_iter()
            .filter(|st| st.taken_over)
            .map(|st| st.wallet)
            .filter(|w| crate::net_pos::is_net_position_mode(&new, rules_after.get(w)).is_none())
            .collect();
        if !non_net_wallets.is_empty() {
            let _ = crate::net_pos::revoke_unused_takeovers(
                c,
                Some(&non_net_wallets),
                false,
                "全局已退出净持仓模式，撤销未开仓手动接管",
                time,
            )?;
        }
    }
    if is_global_net {
        let entering_net = !was_global_net;
        let _ = crate::net_pos::seed_waiting_for_existing_targets_opts(
            c,
            cfg,
            None,
            entering_net,
            time,
        )?;
    }
    db::audit(
        c,
        "risk",
        json!({"by": by_audit, "from": current, "to": new}),
    )?;
    db::emit(
        c,
        &alert_id(c),
        CHANGED,
        time,
        &format!(
            "{by_label}，下一笔决策起生效\n{}\n{}{}",
            lines.join("\n"),
            Portfolio::load(c, cfg, time)?.summary(),
            TotalLoss::below(c)
        ),
    )?;
    // Another number can leave no room for anything.
    TotalLoss::check(c)?;
    Ok(lines)
}

/// All configured per-wallet independent risk overrides.
pub fn wallet_rules(c: &Connection) -> Result<BTreeMap<String, WalletRule>> {
    Ok(db::get(c, WALLET_RULES)?.unwrap_or_default())
}

/// How long the rest of a buy is waited for, for the wallets that have a time of their own.
pub fn buy_waits(c: &Connection) -> Result<BTreeMap<String, u32>> {
    let own = |(wallet, rule): (String, WalletRule)| Some((wallet, rule.buy_quiet_ms?));
    Ok(wallet_rules(c)?.into_iter().filter_map(own).collect())
}

/// Optimistic-concurrency revision token computed directly from an already-loaded rules map.
pub fn wallet_rules_hash(all: &BTreeMap<String, WalletRule>) -> Result<String> {
    Ok(crate::protocol::keccak(serde_json::to_string(all)?))
}

/// Optimistic-concurrency revision token for `wallet_rules`.
pub fn wallet_rules_revision(c: &Connection) -> Result<String> {
    wallet_rules_hash(&wallet_rules(c)?)
}

/// Canonical revision digest of the global `Risk` configuration (A06).
pub fn global_risk_hash(risk: &Risk) -> Result<String> {
    Ok(crate::protocol::keccak(serde_json::to_string(risk)?))
}

/// Composite revision token binding BOTH `wallet_rules` and global `Risk` (A06).
pub fn wallet_ratio_revision(c: &Connection, cfg: &Config) -> Result<String> {
    let rules_rev = wallet_rules_revision(c)?;
    let risk_rev = global_risk_hash(&Risk::load(c, cfg)?)?;
    Ok(format!("{rules_rev}:{risk_rev}"))
}

/// Refuses a change to one wallet's settings that was decided on others than those in force:
/// the rules of single wallets, and the limits `risk` that apply wherever a wallet has none.
fn check_revision(c: &Connection, risk: Option<&Risk>, expected: &str) -> Result<()> {
    if expected.trim().is_empty() {
        bail!(Refused(
            "缺少单钱包风控版本号，页面可能来自旧版本，请刷新页面后再保存".into()
        ));
    }
    let (rules, limits) = expected.split_once(':').unwrap_or((expected, ""));
    let changed = if rules != wallet_rules_revision(c)? {
        "单钱包风控"
    } else if risk
        .map(global_risk_hash)
        .transpose()?
        .is_some_and(|in_force| in_force != limits)
    {
        "全局风控或跟单比例"
    } else {
        return Ok(());
    };
    bail!(Refused(format!(
        "{changed}刚才已在其他窗口或设备修改，已刷新最新配置，请重新核对后再保存"
    )))
}

/// Sets or clears one wallet's independent risk rule after checking `expected_revision`
/// so concurrent edits in separate windows never silently wipe each other.
pub fn set_wallet_rule_checked(
    c: &Connection,
    wallet: &str,
    rule: Option<WalletRule>,
    expected_revision: &str,
    time: i64,
) -> Result<String> {
    set_wallet_rule_checked_inner(c, None, wallet, rule, expected_revision, time)
}

/// Like [`set_wallet_rule_checked`], also loading full `Risk::load(c, cfg)` to enforce
/// cross-field `WalletRule::problems_with_risk` (A13). What the rule leaves open falls back to
/// those limits, so the revision is [`wallet_ratio_revision`], which covers them too.
pub fn set_wallet_rule_checked_with_risk(
    c: &Connection,
    cfg: &Config,
    wallet: &str,
    rule: Option<WalletRule>,
    expected_revision: &str,
    time: i64,
) -> Result<String> {
    set_wallet_rule_checked_inner(c, Some(cfg), wallet, rule, expected_revision, time)
}

fn set_wallet_rule_checked_inner(
    c: &Connection,
    cfg: Option<&Config>,
    wallet: &str,
    rule: Option<WalletRule>,
    expected_revision: &str,
    time: i64,
) -> Result<String> {
    let risk = cfg.map(|cfg| Risk::load(c, cfg)).transpose()?;
    check_revision(c, risk.as_ref(), expected_revision)?;
    set_wallet_rule_inner(c, cfg, wallet, rule, time)
}

/// Current monotonic risk/rules configuration version (bumped on every risk or wallet-rule edit).
pub fn risk_version(c: &Connection) -> Result<u64> {
    Ok(db::get::<u64>(c, RISK_VERSION)?.unwrap_or(0))
}

/// Bumps and persists the monotonic risk/rules configuration version (invalidates queued limit-waits).
pub fn bump_risk_version(c: &Connection) -> Result<u64> {
    let next = risk_version(c)?.saturating_add(1);
    db::put(c, RISK_VERSION, &next)?;
    Ok(next)
}

/// Sets or clears one wallet's independent risk rule from the console.
pub fn set_wallet_rule(
    c: &Connection,
    wallet: &str,
    rule: Option<WalletRule>,
    time: i64,
) -> Result<String> {
    set_wallet_rule_inner(c, None, wallet, rule, time)
}

fn set_wallet_rule_inner(
    c: &Connection,
    cfg: Option<&Config>,
    wallet: &str,
    rule: Option<WalletRule>,
    time: i64,
) -> Result<String> {
    let addr = crate::poly::wallet(wallet)
        .map_err(|_| anyhow::Error::new(Refused("钱包地址格式不正确".into())))?;
    let mut all = wallet_rules(c)?;
    let risk_in_force = match cfg {
        Some(c_cfg) => Some(Risk::load(c, c_cfg)?),
        None => db::get::<Risk>(c, IN_FORCE)?,
    };
    let prev_net = risk_in_force
        .as_ref()
        .and_then(|rk| crate::net_pos::is_net_position_mode(rk, all.get(&addr)));
    let desc = match rule {
        Some(r) if !r.is_empty() => {
            let probs = match &risk_in_force {
                Some(rk) => r.problems_with_risk(rk),
                None => r.problems(),
            };
            if !probs.is_empty() {
                bail!(Refused(probs.join("；")));
            }
            let mut d = r.describe();
            if let (Some(cfg), Some(rk)) = (cfg, &risk_in_force) {
                for line in r.overruled(rk, cfg) {
                    d.push_str("\n注意：");
                    d.push_str(&line);
                }
            }
            all.insert(addr.clone(), r);
            d
        }
        _ => {
            all.remove(&addr);
            "恢复沿用全局风控".into()
        }
    };
    db::put(c, WALLET_RULES, &all)?;
    bump_risk_version(c)?;
    let next_net = risk_in_force
        .as_ref()
        .and_then(|rk| crate::net_pos::is_net_position_mode(rk, all.get(&addr)))
        .or_else(|| {
            all.get(&addr)
                .filter(|r| r.sizing_mode == Some(SizingMode::TargetNetPosition))
                .and_then(|r| r.ratio)
                .filter(|&v| v > ZERO)
        });
    if prev_net.is_none()
        && let Some(ratio) = next_net
    {
        let _ = crate::net_pos::seed_waiting_for_wallet(c, &addr, ratio, time)?;
    } else if prev_net.is_some() && next_net.is_none() {
        // A07: Leaving TargetNetPosition on this wallet revokes any unused manual takeovers.
        let _ = crate::net_pos::revoke_unused_takeovers(
            c,
            Some(std::slice::from_ref(&addr)),
            false,
            "单钱包已退出净持仓模式，撤销未开仓手动接管",
            time,
        )?;
    }
    let who = crate::monitor::display_name(c, &addr)?;
    let shown = crate::poly::address_of(&addr).unwrap_or(&addr);
    let msg = format!("单钱包风控已更新：{who}（{shown}）\n规则：{desc}");
    db::audit(c, "wallet_rule", json!({"wallet": addr, "desc": desc}))?;
    db::emit(c, &alert_id(c), CHANGED, time, &msg)?;
    Ok(msg)
}

fn build_updated_rule_for_ratio(
    existing: Option<&WalletRule>,
    next_ratio: Option<Amount>,
    global_ratio_zero: bool,
) -> Result<(Option<WalletRule>, bool)> {
    let mut r = existing.cloned().unwrap_or_default();
    match next_ratio {
        Some(v) => {
            if v == ZERO {
                bail!(Refused(
                    "单钱包跟单比例不能为 0（不会自动切回固定金额）；如需恢复全局比例请选「恢复全局」，如需停止跟随请暂停或取消跟单"
                        .into()
                ));
            }
            if v > ONE {
                bail!(Refused(
                    "单钱包跟单比例必须在 0 到 1 之间（例如 5% / 0.05）".into()
                ));
            }
            r.ratio = Some(v);
            r.fixed = None;
            let probs = r.problems();
            if !probs.is_empty() {
                bail!(Refused(probs.join("；")));
            }
            Ok((Some(r), false))
        }
        None => {
            // Clear ONLY the independent ratio field; preserve all other independent risk overrides.
            // A13: If global is fixed-amount (`global_ratio_zero`), also clear an orphaned
            // `sizing_mode == Some(TargetNetPosition)` so the saved rule remains valid & truthful.
            r.ratio = None;
            let mut cleared_orphan_mode = false;
            if global_ratio_zero && r.sizing_mode == Some(SizingMode::TargetNetPosition) {
                r.sizing_mode = None;
                cleared_orphan_mode = true;
            }
            Ok((
                if r.is_empty() { None } else { Some(r) },
                cleared_orphan_mode,
            ))
        }
    }
}

/// Read-only impact preview for modifying or resetting one wallet's independent copy ratio.
/// Surfaces wallet identity, old/new effective ratio & source, active target/our positions,
/// theoretical before/after holdings, possible share/cash delta, pending/unknown orders,
/// and explicit risk warnings. NEVER places orders or mutates state.
pub fn preview_wallet_ratio_change(
    c: &Connection,
    cfg: &Config,
    wallet: &str,
    next_ratio: Option<Amount>,
    effective_mode: &str,
    time: i64,
) -> Result<serde_json::Value> {
    let eff_mode = match effective_mode.trim() {
        "" | "next_trade" => "next_trade",
        "reevaluate_now" => "reevaluate_now",
        other => bail!(Refused(format!(
            "不支持的生效方式：{other}（仅支持 next_trade 或 reevaluate_now）"
        ))),
    };
    let addr = crate::poly::wallet(wallet)
        .map_err(|_| anyhow::Error::new(Refused("钱包地址格式不正确".into())))?;
    let risk = Risk::load(c, cfg)?;
    let all = wallet_rules(c)?;
    let rules_rev = wallet_rules_hash(&all)?;
    let risk_rev = global_risk_hash(&risk)?;
    // A06: Bind preview revision to BOTH `wallet_rules` AND global `Risk` so concurrent global
    // ratio / mode / cap edits between preview and confirm cannot silently commit a different rule!
    let revision = format!("{rules_rev}:{risk_rev}");
    let old_rule = all.get(&addr);
    let (next_rule, cleared_orphan_mode) =
        build_updated_rule_for_ratio(old_rule, next_ratio, risk.ratio == ZERO)?;
    let old_info = risk.effective_ratio_info(old_rule);
    let new_info = risk.effective_ratio_info(next_rule.as_ref());
    let who = crate::monitor::display_name(c, &addr)?;
    let eip55 = crate::poly::shown(&addr);
    let eff_max_order = next_rule
        .as_ref()
        .and_then(|r| r.max_order)
        .map_or(risk.max_order, |v| v.min(risk.max_order));
    let eff_max_market = next_rule
        .as_ref()
        .and_then(|r| r.max_market)
        .map_or(risk.max_market, |v| v.min(risk.max_market));
    let has_other_overrides = next_rule.as_ref().is_some_and(|r| {
        let mut without_ratio = r.clone();
        without_ratio.ratio = None;
        !without_ratio.is_empty()
    });

    // Scan active unsettled target holdings and our open strategy positions for this wallet.
    let portfolio = Portfolio::load(c, cfg, time)?;
    let mut active_markets: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
    let mut t_q = c.prepare("SELECT key FROM kv WHERE key>'target:' AND key<'target;'")?;
    for row in t_q.query_map([], |r| r.get::<_, String>(0))? {
        let key = row?;
        if let Some(rest) = key.strip_prefix("target:")
            && let Some((mkt, w)) = rest.split_once(':')
            && w.eq_ignore_ascii_case(&addr)
            && db::get::<crate::protocol::Direction>(c, &format!("winner:{mkt}"))?.is_none()
        {
            active_markets.insert(mkt.to_owned());
        }
    }
    for (pk, pos) in &portfolio.positions {
        if pos.leader.eq_ignore_ascii_case(&addr) && pos.qty >= crate::protocol::MIN_SHARES {
            let mkt = crate::orders::pos_market(pk);
            if db::get::<crate::protocol::Direction>(c, &format!("winner:{mkt}"))?.is_none() {
                active_markets.insert(mkt.to_owned());
            }
        }
    }

    let mut positions_out = Vec::new();
    let mut total_target = ZERO;
    let mut total_effective_target = ZERO;
    let mut total_our = ZERO;
    let mut total_old_desired = ZERO;
    let mut total_new_desired = ZERO;
    let mut total_delta_shares = ZERO;
    let mut total_est_cash = ZERO;
    let half_u = Amount(ONE.0 / 2);

    for mkt in &active_markets {
        let open_pos = portfolio.find_open_for(mkt, &addr).map(|(_, p)| p);
        for dir in [crate::protocol::Direction::U, crate::protocol::Direction::D] {
            let t_qty = crate::engine::Engine::target_qty(c, mkt, &addr, dir)?.unwrap_or(ZERO);
            let h_qty = open_pos.filter(|p| p.dir == dir).map_or(ZERO, |p| p.qty);
            if t_qty < crate::protocol::MIN_SHARES && h_qty < crate::protocol::MIN_SHARES {
                continue;
            }
            // B06: Honor `future_only` takeover baseline (`effective_target_qty = target - baseline`)
            // so ratio preview matches the exact runtime `D = effective_T * R` calculation!
            let st_opt = crate::net_pos::NetTrackState::load(c, mkt, &addr, dir)?;
            let eff_t = st_opt
                .as_ref()
                .map_or(t_qty, |st| st.effective_target_qty(t_qty));
            let baseline_t = st_opt.as_ref().map_or(ZERO, |st| {
                if st.taken_over && st.takeover_mode.as_deref() == Some("future_only") {
                    st.baseline_target_qty
                } else {
                    ZERO
                }
            });
            let old_des = match old_info.effective_ratio {
                Some(r) => crate::net_pos::desired_net_shares(eff_t, r)?,
                None => ZERO,
            };
            let new_des = match new_info.effective_ratio {
                Some(r) => crate::net_pos::desired_net_shares(eff_t, r)?,
                None => ZERO,
            };
            let delta_vs_our = new_des.saturating_sub(h_qty);
            let delta_vs_old = new_des.saturating_sub(old_des);
            let ref_price = open_pos
                .filter(|p| p.dir == dir && p.qty > ZERO && p.basis > ZERO)
                .and_then(|p| p.basis.ratio(ONE, p.qty).ok())
                .filter(|&p| p > ZERO && p <= ONE)
                .unwrap_or(half_u);
            let est_cash = delta_vs_our.cost(ref_price)?.min(eff_max_order);
            total_target = total_target.plus(t_qty)?;
            total_effective_target = total_effective_target.plus(eff_t)?;
            total_our = total_our.plus(h_qty)?;
            total_old_desired = total_old_desired.plus(old_des)?;
            total_new_desired = total_new_desired.plus(new_des)?;
            total_delta_shares = total_delta_shares.plus(delta_vs_our)?;
            total_est_cash = total_est_cash.plus(est_cash)?;
            positions_out.push(json!({
                "market": mkt,
                "dir": dir,
                "target_qty": t_qty,
                "effective_target_qty": eff_t,
                "baseline_target_qty": baseline_t,
                "takeover_mode": st_opt.as_ref().and_then(|s| s.takeover_mode.clone()),
                "our_qty": h_qty,
                "old_desired_qty": old_des,
                "new_desired_qty": new_des,
                "delta_vs_our": delta_vs_our,
                "delta_vs_old": delta_vs_old,
                "ref_price": ref_price,
                "est_added_cash": est_cash,
            }));
        }
    }

    // Count pending and unknown intents belonging to this wallet (Scenario 115).
    let mut pending_orders = 0u64;
    let mut unknown_orders = 0u64;
    let mut iq =
        c.prepare("SELECT status, data FROM intents WHERE UPPER(status) IN ('PENDING','UNKNOWN')")?;
    for row in iq.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))? {
        let (st, raw) = row?;
        if let Ok(intent) = serde_json::from_str::<crate::orders::Intent>(&raw)
            && intent.leader.eq_ignore_ascii_case(&addr)
        {
            if st.eq_ignore_ascii_case("unknown") {
                unknown_orders += 1;
            } else {
                pending_orders += 1;
            }
        }
    }

    let raised = match (old_info.effective_ratio, new_info.effective_ratio) {
        (Some(o), Some(n)) => n > o,
        (None, Some(_)) => true,
        _ => false,
    };
    let unchanged = old_rule.and_then(|r| r.ratio) == next_rule.as_ref().and_then(|r| r.ratio)
        && old_rule.and_then(|r| r.fixed) == next_rule.as_ref().and_then(|r| r.fixed)
        && !cleared_orphan_mode;

    let mut warnings = Vec::new();
    if raised {
        warnings.push(format!(
            "跟单比例提高（{} → {}）：后续合格买入的目标份额与单次风险占用将上升。",
            old_info.display_cn(),
            new_info.display_cn()
        ));
    }
    if cleared_orphan_mode {
        warnings.push(
            "当前全局为固定金额模式，清除独立比例后该钱包的净持仓模式已同步恢复沿用全局。".into(),
        );
    }
    if unknown_orders > 0 || pending_orders > 0 {
        warnings.push(format!(
            "该钱包当前存在 {pending_orders} 笔待确认订单、{unknown_orders} 笔未知状态订单；修改比例不会撤改已有订单，仅作用于后续新信号。"
        ));
    }
    if !positions_out.is_empty() {
        if eff_mode == "reevaluate_now" {
            warnings.push(format!(
                "已选择「立即重新评估现有仓位」：将刷新 {} 条现有跟踪记录的理想目标与偏离度，但绝不会立即自动发单买入或卖出。",
                positions_out.len()
            ));
        } else {
            warnings.push(format!(
                "该钱包当前有 {} 条活跃持仓/目标记录；保存后默认从下一笔合格交易起生效，绝不会对已有持仓自动买卖。",
                positions_out.len()
            ));
        }
    }
    if next_ratio.is_none() && has_other_overrides {
        warnings.push("恢复全局比例仅清除该钱包的独立比例字段，其余独立风控参数保持不变。".into());
    }
    warnings.push(format!(
        "全局资金安全硬限制始终生效：单笔上限 {} U、单场上限 {} U、当日风险上限 {} U、最高买价与追价保护不可突破。",
        short(eff_max_order),
        short(eff_max_market),
        short(risk.loss)
    ));

    let effective_mode_cn = if eff_mode == "reevaluate_now" {
        "立即重新评估现有仓位（仅刷新快照，不自动买卖）"
    } else {
        "下一笔合格交易"
    };

    Ok(json!({
        "wallet": addr,
        "eip55": eip55,
        "name": who,
        "revision": revision,
        "wallet_rules_revision": rules_rev,
        "global_risk_revision": risk_rev,
        "unchanged": unchanged,
        "raised": raised,
        "effective_mode": eff_mode,
        "effective_mode_cn": effective_mode_cn,
        "old_ratio": old_info.json(),
        "new_ratio": new_info.json(),
        "old_ratio_cn": old_info.display_cn(),
        "new_ratio_cn": new_info.display_cn(),
        "sizing_mode": new_info.sizing_mode.as_str(),
        "sizing_mode_cn": new_info.basis_cn(),
        "global_ratio": risk.ratio,
        "max_order": eff_max_order,
        "max_market": eff_max_market,
        "has_other_overrides": has_other_overrides,
        "positions": positions_out,
        "total_target_qty": total_target,
        "total_effective_target_qty": total_effective_target,
        "total_our_qty": total_our,
        "total_old_desired_qty": total_old_desired,
        "total_new_desired_qty": total_new_desired,
        "total_possible_delta_shares": total_delta_shares,
        "est_added_cash": total_est_cash,
        "pending_orders_count": pending_orders,
        "unknown_orders_count": unknown_orders,
        "has_unresolved_orders": pending_orders > 0 || unknown_orders > 0,
        "risk_warnings": warnings,
    }))
}

/// Applies a ratio-only update (or clears ONLY the independent ratio to inherit global) for one
/// wallet with optimistic revision protection (binding BOTH `wallet_rules` and global `Risk`, A06),
/// preserving all other `WalletRule` fields, NEVER placing any automatic order, recording audit log,
/// and emitting the structured `【单钱包跟单比例已修改】` notification.
#[allow(clippy::too_many_arguments)]
pub fn set_wallet_ratio_checked(
    c: &Connection,
    cfg: &Config,
    wallet: &str,
    next_ratio: Option<Amount>,
    effective_mode: &str,
    expected_revision: &str,
    by: &str,
    time: i64,
) -> Result<(String, serde_json::Value)> {
    let risk = Risk::load(c, cfg)?;
    check_revision(c, Some(&risk), expected_revision)?;
    let preview = preview_wallet_ratio_change(c, cfg, wallet, next_ratio, effective_mode, time)?;
    let addr = preview["wallet"]
        .as_str()
        .context("wallet normalized")?
        .to_owned();
    let eff_mode = preview["effective_mode"]
        .as_str()
        .unwrap_or("next_trade")
        .to_owned();
    let mut all = wallet_rules(c)?;
    let prev_net = crate::net_pos::is_net_position_mode(&risk, all.get(&addr));
    let (next_rule, _) =
        build_updated_rule_for_ratio(all.get(&addr), next_ratio, risk.ratio == ZERO)?;
    match next_rule.clone() {
        Some(r) => {
            all.insert(addr.clone(), r);
        }
        None => {
            all.remove(&addr);
        }
    }
    db::put(c, WALLET_RULES, &all)?;
    bump_risk_version(c)?;

    let next_net = crate::net_pos::is_net_position_mode(&risk, all.get(&addr));
    if prev_net.is_none()
        && let Some(r_net) = next_net
    {
        let _ = crate::net_pos::seed_waiting_for_wallet(c, &addr, r_net, time)?;
    } else if prev_net.is_some() && next_net.is_none() {
        // A07: Leaving TargetNetPosition after clearing/changing wallet ratio revokes unused takeovers.
        let _ = crate::net_pos::revoke_unused_takeovers(
            c,
            Some(std::slice::from_ref(&addr)),
            false,
            "单钱包恢复全局后退出净持仓模式，撤销未开仓手动接管",
            time,
        )?;
    }

    // If user explicitly chose `reevaluate_now`, refresh tracking snapshots & deviation ONLY —
    // NEVER create buy/sell intents or modify Portfolio!
    if eff_mode == "reevaluate_now" {
        let portfolio = Portfolio::load(c, cfg, time)?;
        let eff_r = risk
            .effective_ratio_info(all.get(&addr))
            .effective_ratio
            .unwrap_or(ZERO);
        for mut st in crate::net_pos::list_all(c)? {
            if !st.wallet.eq_ignore_ascii_case(&addr) {
                continue;
            }
            if db::get::<crate::protocol::Direction>(c, &format!("winner:{}", st.market))?.is_some()
            {
                continue;
            }
            let t_live = crate::engine::Engine::target_qty(c, &st.market, &addr, st.dir)?
                .unwrap_or(st.last_target_qty);
            let h_live = portfolio
                .find_open_for(&st.market, &addr)
                .filter(|(_, p)| p.dir == st.dir)
                .map_or(ZERO, |(_, p)| p.qty);
            let eff_t = st.effective_target_qty(t_live);
            let d_live = crate::net_pos::desired_net_shares(eff_t, eff_r)?;
            st.last_target_qty = t_live;
            st.last_our_qty = h_live;
            st.last_ratio = eff_r;
            st.last_desired_qty = d_live;
            st.deviation_bps = crate::net_pos::compute_deviation_bps(h_live, d_live);
            st.price_improved_overbuy = h_live > d_live && d_live > ZERO;
            st.last_action = "重新评估现有仓位（仅刷新比例与偏差，未自动买卖）".to_owned();
            st.last_updated_ms = time;
            let _ = crate::net_pos::maybe_emit_deviation_alert(c, &risk, &mut st, time)?;
            st.save(c)?;
        }
    }

    let who = preview["name"].as_str().unwrap_or(&addr);
    let old_cn = preview["old_ratio_cn"].as_str().unwrap_or("—");
    let new_cn = preview["new_ratio_cn"].as_str().unwrap_or("—");
    let mode_cn = preview["sizing_mode_cn"].as_str().unwrap_or("—");
    let eff_cn = preview["effective_mode_cn"]
        .as_str()
        .unwrap_or("下一笔合格交易");
    let eff_max_order = all
        .get(&addr)
        .and_then(|r| r.max_order)
        .map_or(risk.max_order, |v| v.min(risk.max_order));
    let eff_max_market = all
        .get(&addr)
        .and_then(|r| r.max_market)
        .map_or(risk.max_market, |v| v.min(risk.max_market));
    let shown = crate::poly::address_of(&addr).unwrap_or(&addr);
    let msg = format!(
        "目标钱包 {who}\n钱包地址 {shown}\n\n原跟单比例 {old_cn}\n新跟单比例 {new_cn}\n\n当前跟单方式 {mode_cn}\n生效方式 {eff_cn}\n单笔金额上限 {} U\n单场累计上限 {} U\n来源：{by}\n\n其他钱包跟单比例保持不变。",
        short(eff_max_order),
        short(eff_max_market),
    );
    db::audit(
        c,
        "wallet_ratio",
        json!({
            "wallet": addr,
            "by": by,
            "old_ratio": old_cn,
            "new_ratio": new_cn,
            "effective_mode": eff_mode,
            "pending_orders": preview["pending_orders_count"],
            "unknown_orders": preview["unknown_orders_count"],
        }),
    )?;
    db::emit(c, &alert_id(c), RATIO_CHANGED, time, &msg)?;
    Ok((msg, preview))
}

/// Updates per-wallet consecutive loss streak, daily loss, and cooldown for one wallet's round.
pub fn record_wallet_round_result(
    c: &Connection,
    cfg: &Config,
    leader: &str,
    cost: Amount,
    credit: Amount,
    time: i64,
) -> Result<()> {
    record_wallet_round_result_with_day(c, cfg, leader, cost, credit, cost, credit, time)
}

/// Like [`record_wallet_round_result`], separating full-round PnL (`round_cost`, `round_credit`)
/// used for consecutive-loss streak/cooldown from today's Beijing-day realized PnL (`day_cost`,
/// `day_credit`) used for `wallet_daily_loss` so cross-midnight partial sells never bleed across
/// days (B10).
#[allow(clippy::too_many_arguments)]
pub fn record_wallet_round_result_with_day(
    c: &Connection,
    cfg: &Config,
    leader: &str,
    round_cost: Amount,
    round_credit: Amount,
    day_cost: Amount,
    day_credit: Amount,
    time: i64,
) -> Result<()> {
    if round_cost == ZERO && day_cost == ZERO {
        return Ok(());
    }
    let risk = Risk::load(c, cfg)?;
    let rules = wallet_rules(c)?;
    let rule = rules.get(leader);
    let mut state = StreakState::load(c, time)?;
    let today_loss_delta = day_cost.saturating_sub(day_credit);
    if today_loss_delta > ZERO {
        let prev_loss = state.wallet_daily_loss.get(leader).copied().unwrap_or(ZERO);
        state
            .wallet_daily_loss
            .insert(leader.to_owned(), prev_loss.plus(today_loss_delta)?);
    }
    if round_cost > ZERO {
        if round_credit >= round_cost {
            state.wallet_losses.insert(leader.to_owned(), 0);
            // Keep an active cooldown deadline intact so a concurrent market settling flat/up
            // cannot prematurely lift a cooldown just triggered by a losing streak (ORD-08).
            if state
                .wallet_cooldown
                .get(leader)
                .is_some_and(|&until| until <= time)
            {
                state.wallet_cooldown.remove(leader);
            }
        } else {
            let ws = state.wallet_losses.entry(leader.to_owned()).or_insert(0);
            *ws = ws.saturating_add(1);
            let w_streak = *ws;

            // Per-wallet consecutive-loss cooldown.
            let w_cap = rule
                .and_then(|r| r.loss_streak)
                .unwrap_or(risk.wallet_loss_streak);
            if w_cap > 0 && w_streak >= w_cap {
                let mins = rule.and_then(|r| r.cooldown_mins).unwrap_or(
                    if risk.wallet_cooldown_mins > 0 {
                        risk.wallet_cooldown_mins
                    } else {
                        30
                    },
                );
                let until = time.saturating_add(i64::from(mins) * 60_000);
                state.wallet_cooldown.insert(leader.to_owned(), until);
                let who = crate::monitor::display_name(c, leader)?;
                db::emit(
                    c,
                    &format!("cooldown:{leader}:{until}"),
                    "钱包风控冷却",
                    time,
                    &format!(
                        "{who} 连续亏损 {w_streak} 期，已暂停跟随该钱包开仓 {mins} 分钟（至 {}，已有仓位仍会跟随减仓）",
                        clock(until)
                    ),
                )?;
            }
        }
    }
    state.save(c)
}

/// Updates the global losing streak with what all wallets together have made in `market` so
/// far, and pauses opening when a loss reaches the limit. A market that has been `counted`
/// is not counted again. Its result is put right if it has turned around since.
pub fn record_global_round_result(
    c: &Connection,
    cfg: &Config,
    (market, counted): (&str, bool),
    cost: Amount,
    credit: Amount,
    time: i64,
) -> Result<()> {
    if cost == ZERO {
        return Ok(());
    }
    let lost = credit < cost;
    let mut state = StreakState::load(c, time)?;
    let mut rounds = db::get::<Rounds>(c, STREAK_ROUNDS)?.unwrap_or_default();
    if rounds.lost_in_a_row() != state.global_losses {
        // An older version has counted since. It kept the number alone.
        rounds = Rounds {
            before: state.global_losses,
            last: VecDeque::new(),
        };
    }
    if !counted {
        rounds.push(market, lost);
    } else if let Some(round) = rounds.last.iter_mut().find(|(m, _)| m == market)
        && round.1 != lost
    {
        round.1 = lost;
    } else {
        return Ok(());
    }
    state.global_losses = rounds.lost_in_a_row();
    let limit = Risk::load(c, cfg)?.max_loss_streak;
    if lost && limit > 0 && state.global_losses >= limit {
        db::pause(
            c,
            &format!("streak:{}:{time}", state.global_losses),
            &format!(
                "全局连续亏损 {} 期（已达上限 {limit} 期），已自动暂停开仓，仍会跟随减仓",
                state.global_losses
            ),
        )?;
    }
    db::put(c, STREAK_ROUNDS, &rounds)?;
    state.save(c)
}

/// Records one finished round's outcome (on settlement or full exit), updating global and
/// per-wallet consecutive loss streaks, per-wallet daily loss, cooldowns, and auto-pause.
pub fn record_round_result(
    c: &Connection,
    cfg: &Config,
    leader: &str,
    cost: Amount,
    credit: Amount,
    time: i64,
) -> Result<()> {
    if cost == ZERO {
        return Ok(());
    }
    record_wallet_round_result(c, cfg, leader, cost, credit, time)?;
    record_global_round_result(c, cfg, ("", false), cost, credit, time)
}

/// Named after the audit row just written, which no other change shares, even within
/// the same millisecond.
fn alert_id(c: &Connection) -> String {
    format!("limits:{}", c.last_insert_rowid())
}
/// Puts `new` in force. In paper mode a new capital moves the strategy's cash by the
/// difference; in live mode cash always tracks the execution wallet directly.
fn put_in_force(c: &Connection, cfg: &Config, new: &Risk, time: i64) -> Result<Vec<String>> {
    let live = db::flag(c, "live")?;
    let capital = db::get::<Amount>(c, CAPITAL)?;
    let old = match db::get::<Risk>(c, IN_FORCE)? {
        Some(old) => old,
        // Older versions kept only the capital and used the configured rest.
        None => Risk {
            capital: capital.unwrap_or(new.capital),
            ..Risk::of(cfg)
        },
    };
    let mut lines = old.changes_with(new, cfg, live);
    if !live
        && let Some(from) = capital
        && from != new.capital
    {
        let mut p = Portfolio::load(c, cfg, time)?;
        let Ok(cash) = p.cash.plus(new.capital)?.minus(from) else {
            bail!(Refused(format!(
                "策略本金不能从 {from} U 降到 {} U：持仓还占用着这部分资金，请等持仓结算后再调低",
                new.capital
            )));
        };
        lines.push(format!("策略现金：{} → {cash} U", p.cash));
        p.cash = cash;
        p.save(c)?;
    }
    TotalLoss::limit_changed(c, &old, new, time)?;
    db::put(c, CAPITAL, &new.capital)?;
    db::put(c, IN_FORCE, new)?;
    if new.ahead_buys && !old.ahead_buys {
        crate::ahead::started(c)?;
    }
    if !lines.is_empty() {
        bump_risk_version(c)?;
    }
    Ok(lines)
}
