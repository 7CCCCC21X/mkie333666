//! Telegram outbox, read-only and risk-reducing control commands, and changes of the follow
//! list from a private chat, each saved only once confirmed.
//! The Bot API puts credentials in the URL. Never propagate request errors or response bodies.
use crate::{
    config::{Config, Watchlist},
    db::{self, Control},
    follow::{self, By, Item},
    risk::{self, Refused, Risk, TotalLoss},
    units::{Amount, ONE, ZERO, beijing_day, now, short},
};
use anyhow::{Context, Result, bail, ensure};
use reqwest::Client;
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};
use std::{
    collections::BTreeSet,
    env, fs,
    io::Read,
    path::Path,
    sync::{Arc, OnceLock},
    time::{Duration, Instant},
};
use tokio::time::sleep;

/// The read-only pages a chat can ask for, each by a command and a button.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Page {
    Check,
    Decisions,
    Orders,
    Review,
    Missed,
    Rank,
    Quality,
    List,
}
impl Page {
    const ALL: [Self; 8] = [
        Self::Check,
        Self::Decisions,
        Self::Orders,
        Self::Review,
        Self::Missed,
        Self::Rank,
        Self::Quality,
        Self::List,
    ];
    /// Its button, and how its replies are named.
    pub fn title(self) -> &'static str {
        match self {
            Self::Check => "全面检查",
            Self::Decisions => "最近决策",
            Self::Orders => "订单持仓",
            Self::Review => "复盘",
            Self::Missed => "未跟排查",
            Self::Rank => "钱包排行",
            Self::Quality => "跟单质量",
            Self::List => "跟单名单",
        }
    }
    fn command(self) -> &'static str {
        match self {
            Self::Check => "/check",
            Self::Decisions => "/decisions",
            Self::Orders => "/orders",
            Self::Review => "/review",
            Self::Missed => "/missed",
            Self::Rank => "/rank",
            Self::Quality => "/quality",
            Self::List => "/list",
        }
    }
}
/// Builds a page from the ledger. The running process supplies it, since only it
/// holds the settings the pages report against.
pub type Pages = Arc<dyn Fn(&Connection, Page) -> Result<String> + Send + Sync>;
#[derive(Clone)]
pub struct Bot {
    base: String,
    chats: Vec<i64>,
    users: Vec<i64>,
    poll: bool,
    retry_seconds: u64,
    max_attempts: u32,
    client: Client,
    /// Prefix of this bot's keys in the ledger: handled commands and their replies.
    scope: String,
    /// This bot's username, once Telegram has told it. Until then a command with any
    /// `@name` counts, which at worst pauses this bot for a command meant for another.
    name: OnceLock<String>,
    pages: Option<Pages>,
    /// The settings a change of the follow list is checked against. Only the resident
    /// process has them.
    settings: Option<Arc<(Config, Watchlist)>>,
}
#[derive(Debug)]
pub struct Delivery {
    id: String,
    chat: i64,
    kind: String,
    text: String,
    attempts: u32,
    lease: i64,
}
#[derive(Debug, PartialEq, Eq)]
pub enum SendResult {
    Sent,
    Retry(u64, u16),
    Rejected(u16),
}

fn ids(input: Vec<String>, positive: bool) -> Result<Vec<i64>> {
    let mut all = BTreeSet::new();
    for value in input {
        for part in value.split(',').map(str::trim).filter(|s| !s.is_empty()) {
            let id = part.parse::<i64>().context("Telegram ID 应为整数")?;
            ensure!(
                id != 0 && (!positive || id > 0) && id.unsigned_abs() < 1 << 53,
                "Telegram ID 超出范围"
            );
            all.insert(id);
        }
    }
    Ok(all.into_iter().collect())
}

pub fn secret(key: &str) -> Result<Option<String>> {
    let file = env::var(format!("{key}_FILE"))
        .ok()
        .filter(|x| !x.is_empty());
    let inline = env::var(key).ok().filter(|x| !x.trim().is_empty());
    ensure!(
        file.is_none() || inline.is_none(),
        "请只指定 {key} 或 {key}_FILE 之一"
    );
    let value = match file {
        Some(f) => Some(secret_file(Path::new(&f), key)?),
        None => inline,
    };
    Ok(value
        .map(|x| x.trim().to_string())
        .filter(|x| !x.is_empty()))
}
/// Tokens, API keys and node URLs are far shorter than this.
const SECRET_FILE_LIMIT: u64 = 4096;
/// A wrong path, such as a device or a large file, fails at start instead of filling
/// memory. The type and mode stay free: pipes and read-only mounted secrets are common.
fn secret_file(path: &Path, key: &str) -> Result<String> {
    let unreadable = || anyhow::anyhow!("{key}_FILE 不可读");
    let mut text = String::new();
    fs::File::open(path)
        .map_err(|_| unreadable())?
        .take(SECRET_FILE_LIMIT + 1)
        .read_to_string(&mut text)
        .map_err(|_| unreadable())?;
    ensure!(
        text.len() as u64 <= SECRET_FILE_LIMIT,
        "{key}_FILE 超过 {SECRET_FILE_LIMIT} 字节"
    );
    Ok(text)
}

/// The command in a message, without the `@botname` that clients add in groups.
/// Anything else, such as arguments or a malformed name, is not a command. A command
/// addressed to `@botname` is only accepted once our own username `me` is known and matches,
/// preventing accidental execution of another bot's group command before `getMe` completes (UX-04).
fn command<'a>(text: &'a str, me: Option<&str>) -> Option<&'a str> {
    parse_command_inner(text, me, false)
}

/// Like `command`, used only by `chat_summary` to inspect candidate chat IDs from `/start`
/// or `/status` updates without executing any command.
fn command_any_bot(text: &str) -> Option<&str> {
    parse_command_inner(text, None, true)
}

fn parse_command_inner<'a>(
    text: &'a str,
    me: Option<&str>,
    allow_unknown_mention: bool,
) -> Option<&'a str> {
    let text = text.trim();
    let name = match text.split_once('@') {
        Some((name, bot))
            if !bot.is_empty() && bot.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_') =>
        {
            match me {
                // Telegram usernames ignore letter case.
                Some(me) if me.eq_ignore_ascii_case(bot) => name,
                None if allow_unknown_mention => name,
                _ => return None,
            }
        }
        Some(_) => return None,
        None => text,
    };
    (name.len() > 1
        && name.starts_with('/')
        && name[1..]
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b == b'_'))
    .then_some(name)
}
/// Reply keyboard labels. A tap sends the label as an ordinary message.
const STATUS_BUTTON: &str = "状态";
const CANCEL_BUTTON: &str = "取消";
/// Opens a reply box for addresses to follow, like /follow sent alone.
const ADD_BUTTON: &str = "添加跟单";
/// Shows current copy-sizing and trigger settings with quick commands.
const SETTINGS_BUTTON: &str = "跟单设置";
/// One-tap toggle check for instant-follow mode (copy on any active buy without 3s/500U threshold).
const INSTANT_BUTTON: &str = "即时跟单";
/// Opens the interactive copy-trading switch panel (catchup, catchup price, auto-sync, maker buys).
const SWITCHES_BUTTON: &str = "跟单开关";
const SWITCHES_MENU_TAG: &str = "switches_menu";
const SW_CATCHUP_BUTTON: &str = "开关：漏单补齐";
const SW_CATCHUP_PRICE_BUTTON: &str = "开关：补齐按当前价";
const SW_AUTOSYNC_BUTTON: &str = "开关：确认后自动补单";
const SW_MAKER_BUTTON: &str = "开关：跟被动挂单";
const SW_INDEPENDENT_BUTTON: &str = "开关：多地址独立跟单";
const BACK_MENU_BUTTON: &str = "返回主菜单";
/// Confirmation button prefix for risk/sizing/trigger changes in private chat.
const RISK_CONFIRM_BUTTON: &str = "确认修改风控";
const RISK_CONFIRM_TAG: &str = "confirm_risk";
/// Confirmation button prefix for per-wallet ratio changes in private chat.
const WALLET_RATIO_CONFIRM_BUTTON: &str = "确认修改单钱包比例";
const WALLET_RATIO_CONFIRM_TAG: &str = "confirm_wratio";
/// Takes every account off the follow list at once, like /clear. It asks first.
const CLEAR_BUTTON: &str = "清空跟单";
const CLEAR_CONFIRM_BUTTON: &str = "确认清空跟单";
const CLEAR_CONFIRM_TAG: &str = "confirm_clear";
/// Confirms /only: one account followed alone, everybody else off the list.
const ONLY_CONFIRM_BUTTON: &str = "确认只跟这一个";
const ONLY_CONFIRM_TAG: &str = "confirm_only";
/// A confirmation counts only this soon after the tap that asked for it.
const CONFIRM_MS: i64 = 60_000;
/// The list behind Telegram's menu button. Picking one sends it at once, like typing it.
const MENU: [(&str, &str); 55] = [
    ("status", "查看数据源、暂停状态和持仓"),
    (
        "check",
        "全面检查：运行、数据源、市场、资金、持仓、信号、延迟和提醒",
    ),
    ("decisions", "最近决策：目标的每笔成交跟了没有，没跟的原因"),
    ("orders", "订单持仓：现金、当前持仓和最近订单的结果"),
    (
        "review",
        "复盘：问题速览、盈亏胜率与未跟原因，支持 /review 昨天 或日期",
    ),
    (
        "missed",
        "未跟排查：支持日期、用户名、原因筛选与翻页（如 /missed 2、/missed 余额）",
    ),
    (
        "shares",
        "份额核对：对方买入的份额和我们买上的份额，支持 /shares 昨天 或日期",
    ),
    ("rank", "钱包排行：我跟各地址在 24h、7 天和全部的胜率与盈亏"),
    (
        "quality",
        "跟单质量：目标原始 vs 我方盈亏、滑点、手续费及亏钱归因",
    ),
    (
        "wallet",
        "单钱包详情：/wallet 用户名或地址，查看我的跟单盈亏胜率和最近投注",
    ),
    ("list", "跟单名单：当前跟单地址、我的盈亏胜率和最近投注时间"),
    (
        "balance",
        "资金余额：确认余额、在途预占、真实可用、持仓成本与风险提醒",
    ),
    (
        "positions",
        "当前持仓：按买一估算浮盈、双边反向持仓与未决订单",
    ),
    (
        "pnl",
        "收益胜率：今日/累计盈亏、胜率、盈亏比、最大回撤与钱包排行",
    ),
    ("risk", "风控开关：查看全部资金限额、执行实验开关与连亏冷却"),
    (
        "latency",
        "延迟诊断：出块、推送、决策与下单 P50/P95/P99/最大耗时",
    ),
    (
        "daily",
        "每日复盘：等同 /review，支持 /daily 昨天 或 YYYY-MM-DD",
    ),
    (
        "monitor",
        "监控资源与四级分层统计（重点/正常/低频/休眠与唤醒）",
    ),
    ("active", "活跃钱包：查看当前重点与正常监控的账号"),
    ("sleeping", "休眠钱包：查看当前低频监控与长期休眠的账号"),
    (
        "wake",
        "手动唤醒：/wake 地址或名称，立即恢复优先核验（私信）",
    ),
    (
        "refresh",
        "立即核验：/refresh 地址或名称，立即排入优先刷新（私信）",
    ),
    (
        "settings",
        "跟单设置：查看当前下单比例/固定金额与即时跟单开关",
    ),
    (
        "switches",
        "跟单开关面板：一键切换漏单补齐、补齐按当前价、确认后自动补单、跟被动挂单、多地址独立跟单",
    ),
    (
        "ratio",
        "设置全局跟单比例：如 /ratio 5% 50 net（按目标实时净持仓 5%，上限 50 U；也支持 cash|shares|balance）",
    ),
    (
        "wratios",
        "单钱包比例列表：查看全部跟单及自定义比例钱包与生效来源",
    ),
    (
        "wratio",
        "单钱包比例：/wratio 地址或名称 [5%|default]（查或私信修改）",
    ),
    ("fixed", "设置每单固定金额：如 /fixed 20（或 /fixed 20 50）"),
    (
        "chase",
        "固定追价：如 /chase 0.05（最多比对方均价贵 0.05；单发看现在的）",
    ),
    (
        "tracking",
        "净持仓跟踪：查看目标净持仓、我方持仓、偏离与等待新轮状态（/tracking [钱包]）",
    ),
    ("gaps", "漏单待补队列：查看历史漏买记录、限价与剩余有效期"),
    (
        "catchup",
        "漏单补齐开关：/catchup on|off [秒数] [上限U]（默认关闭，仅在下次合格买入时触发）",
    ),
    (
        "catchup_price",
        "补齐按当前价开关：/catchup_price on|off（不被旧碎片历史限价卡死，仍受追价/最高价约束）",
    ),
    (
        "autosync",
        "确认后自动补单开关：/autosync on|off（前笔确认后自动补齐在途期间净持仓差额）",
    ),
    (
        "maker",
        "跟被动挂单开关：/maker on|off（是否跟随目标挂单被吃的被动买入，默认关闭）",
    ),
    (
        "ioc",
        "买单部分成交开关：/ioc on|off（实盘买单能成交多少算多少，其余取消，默认关闭）",
    ),
    (
        "final",
        "确认加快开关：/final on|off（自己订单和钱包核对按链上最终确认算，通常早 1 个区块，默认关闭）",
    ),
    (
        "ahead",
        "提前看：节点提前推送的平台结算交易，只记录不下单；/ahead on|off 开关，/ahead 昨天 或日期看别的日子",
    ),
    (
        "aheadbuy",
        "提前下单开关：/aheadbuy on|off（对方的买入还没上链就跟着下单，那笔交易可能不上链，默认关闭）",
    ),
    (
        "instant",
        "即时跟单开关：/instant on|off（开启后一有主动买入就自动跟）",
    ),
    (
        "mode",
        "跟单模式：/mode single|independent|quorum [N]（单地址/多地址独立/同向确认）",
    ),
    (
        "tickfix",
        "精确跳档还原开关：/tickfix on|off（仅还原可证明的单笔 1-wei 截断，默认关闭）",
    ),
    (
        "follow",
        "加入跟单：发送后直接回复地址，核对后确认才保存（地址后可写比例，如 5%）",
    ),
    ("unfollow", "取消跟单：发送后直接回复地址，核对后确认才保存"),
    (
        "clear",
        "清空跟单名单：全部账号改为只观察，核对后确认才保存（私信）",
    ),
    (
        "only",
        "只跟一个：/only 地址 5%，其余全部取消跟单并设它的比例（私信）",
    ),
    ("watch", "只观察：发送后直接回复地址，核对后确认才保存"),
    (
        "fund",
        "资金钱包：盯它转出的 Gas 和 USDT，发送后直接回复地址，核对后确认才保存",
    ),
    (
        "unfund",
        "移除资金钱包：发送后直接回复地址，核对后确认才保存",
    ),
    ("poly", "跟单 Poly 账号，单发看名单"),
    ("polywatch", "只观察 Poly 账号"),
    ("unpoly", "移除 Poly 账号"),
    ("pause", "暂停开仓，仍会跟随减仓（立即执行）"),
    ("emergency", "紧急停止全部自动交易，包括减仓（立即执行）"),
    ("menu", "显示按钮"),
];
const MENU_TEXT: &str = "按钮在输入框下方：
状态：查看数据源、暂停状态和持仓
全面检查：运行、版本、数据源、市场、资金、持仓、信号、延迟和提醒，有问题的排在最前
未跟排查：快速看今天谁下单没跟上、未跟上卖出、历史补录原因和 0 跟单钱包（支持 /missed 2 翻页、/missed 昨天、/missed 余额 或 /missed 用户名）
份额核对（/shares）：按跟单对象看对方买了多少份、我们买上多少份、其余的份额被哪条规则挡下（支持 /shares 昨天 或 /shares 2026-12-18）
提前看（/ahead）：跟单对象的成交有多少能在上链前从节点提前看到、早多久、两个时刻的盘口差多少；只记录不下单，默认关闭，私信发 /ahead on 打开（支持 /ahead 昨天 或日期）
提前下单（/aheadbuy）：节点提前推送了跟单对象的买入，就不等它上链直接下单；那笔交易可能不上链，默认关闭，私信发 /aheadbuy on 打开，下了几笔、没下的原因在 /ahead 里看
最近决策：目标钱包最近 10 笔实时成交，跟了没有，没跟的原因
订单持仓：现金、当前持仓和最近 8 笔订单的结果
复盘（/review、/daily）：顶部问题速览 + 每一期盈亏胜率 + 未跟原因（支持 /review 昨天 或 /review 2026-12-18）
资金与快捷查询：/balance（资金余额明细）、/positions（当前持仓与浮盈）、/tracking（净持仓比例跟踪）、/gaps（漏单待补队列）、/wratios（单钱包跟单比例列表）、/pnl（收益与盈亏比）、/risk（风控开关与冷却）、/latency（延迟分布）
钱包排行：按近 24 小时、7 天、全部统计我跟各钱包的胜率、ROI 与净盈亏（/wallet 用户名或地址 看单钱包详情）
跟单质量（/quality）：对比目标原始盈亏与我方实盘盈亏、滑点、手续费及“目标赢但我方亏”归因
跟单名单：现在跟单的账号、我的跟单盈亏胜率、最近投注时间和修改方法
监控分层（/monitor、/active、/sleeping）：查看四级监控统计、活跃/低频/休眠钱包与今日唤醒
添加跟单：弹出回复框，直接回复要跟单的地址
清空跟单：一次取消全部跟单，账号改为只观察（先核对，再点确认）
跟单设置：查看当前的跟单模式、下单方式（固定金额/按比例/按目标净持仓）、单笔上限和即时跟单开关
即时跟单：一键核对并切换“一有主动买入就自动跟”（开启后不再要求 3 秒内买满 500 U）
跟单开关（/switches）：打开快捷开关菜单，一键切换「漏单补齐」「补齐按当前价」「确认后自动补单」「跟被动挂单」「多地址独立跟单」
暂停开仓：不再开新仓，仍会跟随减仓
紧急停止：冻结全部自动交易，包括减仓
暂停开仓和紧急停止要在 60 秒内再点一次确认。解除只能在服务器上操作。
输入框旁的“菜单”里也有这些指令，选中后立即执行，不再确认。
私信机器人：
• 改跟单名单：点“添加跟单”或发 /follow、/watch、/unfollow，核对后 60 秒内点确认保存。地址后面可以写比例，如 /follow 地址 备注 5%，同时设它的单独比例。
• 清空与只跟一个：点“清空跟单”或发 /clear，取消全部跟单（账号改为只观察，自动跟单一并关闭）。发 /only 地址 5% 只跟这一个，其余全部取消。
• 盯资金钱包：发 /fund 地址 备注 添加，/unfund 地址 移除，单发 /fund 看现在盯的。它给新地址转 Gas 或 USDT 会提醒，并继续盯收款地址转出的 USDT。
• Poly 账号：发 /poly 地址 备注 跟单，/polywatch 只观察，/unpoly 移除，单发 /poly 看名单。它们在 Polymarket 的 BTC 涨跌场下注后，满足跟单条件就在 Predict 同一场买同方向。
• 唤醒与刷新：发 /wake 地址或名称 手动唤醒，/refresh 地址或名称 立即核验（不改跟单授权）。
• 切跟单模式：发 /mode independent（多地址独立跟单）、/mode single（单地址先到先跟）或 /mode quorum 2（多钱包同向确认）。
• 设全局跟单比例/固定金额：发 /ratio 5% 50 net（按目标实时净持仓 5%，上限 50 U）、/ratio 10% 50 或 /fixed 20。
• 设单钱包独立比例：发 /wratio 地址或名称 10%（修改独立比例）、/wratio 地址或名称 default（仅恢复全局比例，保留其余风控）、/wratio 地址或名称（查看详情）或 /wratios（列表）。
• 改追价：发 /chase 0.05，最多比对方均价贵 0.05（单发 /chase 看现在的），/chasepct off 关掉相对追价上限。
• 快捷开关菜单：点“跟单开关”或发 /switches，或直接发 /catchup on 30、/catchup_price on|off、/autosync on|off、/maker on|off、/ioc on|off、/final on|off、/ahead on|off、/aheadbuy on|off、/instant on|off、/tickfix on|off、/shrink on 40%、/wait 250、/add 2 或 /requote on|off。";

/// The two risk-reducing actions a chat can take.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Act {
    Pause,
    Emergency,
}
impl Act {
    const ALL: [Self; 2] = [Self::Pause, Self::Emergency];
    fn control(self) -> Control {
        match self {
            Self::Pause => Control::Pause,
            Self::Emergency => Control::Emergency,
        }
    }
    fn button(self) -> &'static str {
        match self {
            Self::Pause => "暂停开仓",
            Self::Emergency => "紧急停止",
        }
    }
    fn confirm_button(self) -> &'static str {
        match self {
            Self::Pause => "确认暂停开仓",
            Self::Emergency => "确认紧急停止",
        }
    }
    /// Ends the id of the reply that asks for a confirmation, and names the request.
    fn tag(self) -> &'static str {
        match self {
            Self::Pause => "confirm_pause",
            Self::Emergency => "confirm_emergency",
        }
    }
    fn question(self) -> &'static str {
        match self {
            Self::Pause => {
                "确认暂停开仓？暂停后不再开新仓，仍会跟随减仓。解除只能在服务器上操作。\n60 秒内点“确认暂停开仓”执行，点“取消”放弃。"
            }
            Self::Emergency => {
                "确认紧急停止？这会冻结全部自动交易，包括减仓，持仓会一直保留到你在服务器上解除。\n60 秒内点“确认紧急停止”执行，点“取消”放弃。"
            }
        }
    }
    fn done(self) -> &'static str {
        match self {
            Self::Pause => "已暂停新开仓，仍可按策略减仓。解除只能在服务器上操作",
            Self::Emergency => "紧急停止，已冻结全部自动动作。解除只能在服务器上操作",
        }
    }
}
/// A change of the follow list, of the funding wallets or of the accounts on Polymarket,
/// asked for with addresses in a private chat.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mode {
    Follow,
    Watch,
    Unfollow,
    /// A wallet whose gas and USDT going out are watched, see `monitor::funders_change`.
    Fund,
    Unfund,
    /// An account on Polymarket, see `poly::change`.
    Poly,
    PolyWatch,
    Unpoly,
}
impl Mode {
    const ALL: [Self; 8] = [
        Self::Follow,
        Self::Watch,
        Self::Unfollow,
        Self::Fund,
        Self::Unfund,
        Self::Poly,
        Self::PolyWatch,
        Self::Unpoly,
    ];
    fn command(self) -> &'static str {
        match self {
            Self::Follow => "/follow",
            Self::Watch => "/watch",
            Self::Unfollow => "/unfollow",
            Self::Fund => "/fund",
            Self::Unfund => "/unfund",
            Self::Poly => "/poly",
            Self::PolyWatch => "/polywatch",
            Self::Unpoly => "/unpoly",
        }
    }
    fn title(self) -> &'static str {
        match self {
            Self::Follow => "加入跟单",
            Self::Watch => "只观察",
            Self::Unfollow => "取消跟单",
            Self::Fund => "添加资金钱包",
            Self::Unfund => "移除资金钱包",
            Self::Poly => "跟单 Poly 账号",
            Self::PolyWatch => "只观察 Poly 账号",
            Self::Unpoly => "移除 Poly 账号",
        }
    }
    fn confirm_button(self) -> &'static str {
        match self {
            Self::Follow => "确认跟单",
            Self::Watch => "确认只观察",
            Self::Unfollow => "确认取消跟单",
            Self::Fund => "确认添加资金钱包",
            Self::Unfund => "确认移除资金钱包",
            Self::Poly => "确认跟单 Poly",
            Self::PolyWatch => "确认只观察 Poly",
            Self::Unpoly => "确认移除 Poly",
        }
    }
    /// Ends the id of the reply that asks for a confirmation, and names the request.
    fn tag(self) -> &'static str {
        match self {
            Self::Follow => "confirm_follow",
            Self::Watch => "confirm_watch",
            Self::Unfollow => "confirm_unfollow",
            Self::Fund => "confirm_fund",
            Self::Unfund => "confirm_unfund",
            Self::Poly => "confirm_poly",
            Self::PolyWatch => "confirm_polywatch",
            Self::Unpoly => "confirm_unpoly",
        }
    }
    /// Ends the id of the prompt that asks for addresses, whose reply box opens by itself.
    fn ask_tag(self) -> &'static str {
        match self {
            Self::Follow => "ask_follow",
            Self::Watch => "ask_watch",
            Self::Unfollow => "ask_unfollow",
            Self::Fund => "ask_fund",
            Self::Unfund => "ask_unfund",
            Self::Poly => "ask_poly",
            Self::PolyWatch => "ask_polywatch",
            Self::Unpoly => "ask_unpoly",
        }
    }
    /// Opens that prompt. A reply to a message of this bot holding it is this change.
    fn prompt(self) -> &'static str {
        match self {
            Self::Follow => "回复这条消息，发送要跟单的钱包地址",
            Self::Watch => "回复这条消息，发送只观察的钱包地址",
            Self::Unfollow => "回复这条消息，发送要取消跟单的钱包地址",
            Self::Fund => "回复这条消息，发送要盯的资金钱包地址",
            Self::Unfund => "回复这条消息，发送要移除的资金钱包地址",
            Self::Poly => "回复这条消息，发送要跟单的 Poly 账号地址",
            Self::PolyWatch => "回复这条消息，发送只观察的 Poly 账号地址",
            Self::Unpoly => "回复这条消息，发送要移除的 Poly 账号地址",
        }
    }
    /// Shown in the empty reply box. Telegram allows 64 characters.
    fn placeholder(self) -> &'static str {
        if self.removes() {
            "0x 地址，一行一个"
        } else {
            "0x 地址 备注，一行一个"
        }
    }
    /// Whether the change is one of the funding wallets.
    fn funding(self) -> bool {
        matches!(self, Self::Fund | Self::Unfund)
    }
    /// Whether the change is one of the accounts on Polymarket.
    fn polymarket(self) -> bool {
        matches!(self, Self::Poly | Self::PolyWatch | Self::Unpoly)
    }
    /// The most addresses in one message: no more than its list can hold.
    fn most(self) -> usize {
        if self.funding() {
            crate::monitor::MOST_FUNDERS
        } else if self.polymarket() {
            crate::poly::MOST
        } else {
            follow::MOST_ITEMS
        }
    }
    /// Whether it takes addresses off its list.
    fn removes(self) -> bool {
        matches!(self, Self::Unfollow | Self::Unfund | Self::Unpoly)
    }
    /// What the change is made to, as a chat names it.
    fn list(self) -> &'static str {
        if self.funding() {
            "资金钱包"
        } else if self.polymarket() {
            "Poly 名单"
        } else {
            "跟单名单"
        }
    }
}
#[derive(Clone, Debug, PartialEq, Eq)]
enum Ask {
    Status,
    Page(Page),
    /// `/wallet <query>`: inspect one wallet's stats and recent rounds.
    Wallet(String),
    /// `/review <day>`: inspect a specific day's review (e.g. `昨天` or `2026-12-18`).
    ReviewDay(String),
    /// `/missed <arg>`: diagnose missed copies for a day and/or wallet.
    MissedFor(String),
    /// `/shares [day]`: the shares the accounts bought against the shares we got.
    Shares(String),
    /// `/settings` or `/config` or `跟单设置`: show current sizing & trigger settings.
    Settings,
    /// `/ratio <5%> [max_order] [cash|shares|balance]`: configure copy ratio & sizing mode.
    Ratio(String),
    /// `/wratio <addr_or_unique_name> [5%|default] [reevaluate]`: query or update one wallet's ratio.
    WalletRatio(String),
    /// `/wratios`: list all followed wallets and wallets with independent ratios & effective sources.
    WalletRatios,
    /// `/fixed <amount> [max_order]`: configure fixed order size (private chat, confirmed).
    Fixed(String),
    /// `/instant [on|off]` or `即时跟单`: toggle instant-follow mode (private chat, confirmed).
    Instant(String),
    /// `/cap <pct_or_off>`: configure single-order available-balance percentage cap (0 = off).
    Cap(String),
    /// `/shrink <on [95%]|off>`: configure dynamic partial-depth shrinking.
    Shrink(String),
    /// `/wait <ms|off>`: configure orderbook-triggered limit-wait duration (0–2000 ms).
    Wait(String),
    /// `/chase <price>`: the most a buy may cost above the trader's average price.
    Chase(String),
    /// `/chasepct <pct_or_off>`: configure relative slippage cap above target avg price.
    ChasePct(String),
    /// `/mode <single|independent|quorum [N]>`: configure market copy mode.
    Mode(String),
    /// `/add <0..10|on|off>`: configure same-wallet same-direction add-on cap.
    Add(String),
    /// `/requote <on|off>`: toggle zero-fill re-quote (strictly shadow-only in live mode).
    Requote(String),
    /// `/tickfix <on|off>`: toggle provable single-fill 1-wei tick recovery (default OFF).
    TickFix(String),
    /// `/catchup <on|off> [secs] [max_order]`: toggle missed-fill catch-up in TargetNetPosition mode.
    Catchup(String),
    /// `/catchup_price [on|off]` or `开关：补齐按当前价`: toggle current-wave chase ceiling for catch-up.
    CatchupPrice(String),
    /// `/autosync [on|off]` or `开关：确认后自动补单`: toggle post-confirm in-flight gap auto-sync.
    AutoSync(String),
    /// `/maker [on|off]` or `开关：跟被动挂单`: toggle following passive maker BUY fills.
    Maker(String),
    /// `/ioc [on|off]`: whether a live buy goes out as IOC and may fill in part.
    Ioc(String),
    /// `/final [on|off]`: whether a block that the chain has made final counts sooner for
    /// the bot's own orders and wallet.
    Final(String),
    /// `/ahead [day]`: what the nodes pushed ahead of the chain on a day.
    Ahead(String),
    /// `/ahead on|off`: whether that is recorded.
    AheadSwitch(String),
    /// `/aheadbuy [on|off]`: whether a buy that is pushed ahead of the chain is bought with.
    AheadBuy(String),
    /// `/switches` or `跟单开关`: show switch status panel and open switch submenu keyboard.
    Switches,
    /// `返回主菜单`: return from submenu keyboard back to main persistent keyboard.
    BackMenu,
    /// Confirmation button for a checked risk/sizing/trigger change.
    ApplyRisk(Option<i64>),
    /// Confirmation button for a checked per-wallet ratio change.
    ApplyWalletRatio(Option<i64>),
    Menu,
    /// A typed command, or one picked from the menu list: runs at once.
    Now(Act),
    /// A keyboard button: a stray tap must not stop trading, so it asks first.
    Confirm(Act),
    Confirmed(Act),
    Cancel,
    /// Addresses after /follow, /watch or /unfollow: checked, then saved by its button.
    Change(Mode),
    /// Addresses pasted without a command, which ask to follow them. Links to polymarket.com
    /// ask for that list.
    Paste(Mode),
    /// One of those commands without an address, or the 添加跟单 button: a prompt whose
    /// reply box opens by itself.
    Prompt(Mode),
    /// A reply to that prompt: its text holds the addresses.
    Reply(Mode),
    /// The button that saves a checked change, carrying its unique confirmation code.
    Apply(Mode, Option<i64>),
    /// `/clear`, `/unfollow all` or the 清空跟单 button: everybody off the follow list, once
    /// confirmed. The text after the command is kept to tell a mistyped one.
    Clear(String),
    /// `/only <address> [note] [5%]`: that account followed alone, with its own ratio.
    Only(String),
    /// The button that saves a checked `Clear`, or a checked `Only` when true.
    ApplyClear(bool, Option<i64>),
    /// Tiered wallet monitoring resource & counts summary (`/monitor`).
    Monitor,
    /// Active (Priority + Normal) watched wallets (`/active`).
    Active,
    /// Low-frequency and Dormant watched wallets (`/sleeping`).
    Sleeping,
    /// Unified capital & balance breakdown (`/balance`).
    Balance,
    /// Open positions, hedges, and mark-to-market (`/positions`).
    Positions,
    /// Net-position tracking dashboard (`/tracking [wallet]`).
    Tracking(String),
    /// Pending missed-fill catch-up queue (`/gaps`).
    Gaps(String),
    /// Today & overall PnL, win rate, payoff ratio, and top wallets (`/pnl`).
    Pnl,
    /// Active risk limits, guardrails, and cooldowns (`/risk`).
    RiskView,
    /// Realtime latency distribution & latest probe (`/latency`).
    Latency,
    /// Manually wakes a watched wallet (`/wake <addr|name>`, private chat only).
    Wake(String),
    /// Requests immediate verification for a watched wallet (`/refresh <addr|name>`, private chat only).
    Refresh(String),
}
/// Room reserved for the "【实盘 · 机器人状态】YYYY-MM-DD HH:MM:SS 北京时间\n" alert header.
const CONFIRM_HEADER_MARGIN: usize = 80;

fn parse_apply(text: &str) -> Option<(Mode, Option<i64>)> {
    for mode in Mode::ALL {
        let label = mode.confirm_button();
        if text == label {
            return Some((mode, None));
        }
        if let Some(rest) = text.strip_prefix(label)
            && let Some(code) = rest.trim().strip_prefix('#')
            && let Ok(id) = code.parse::<i64>()
            && id > 0
        {
            return Some((mode, Some(id)));
        }
    }
    None
}
fn parse_apply_risk(text: &str) -> Option<Option<i64>> {
    if text == RISK_CONFIRM_BUTTON {
        return Some(None);
    }
    if let Some(rest) = text.strip_prefix(RISK_CONFIRM_BUTTON)
        && let Some(code) = rest.trim().strip_prefix('#')
        && let Ok(id) = code.parse::<i64>()
        && id > 0
    {
        return Some(Some(id));
    }
    None
}
fn parse_apply_wallet_ratio(text: &str) -> Option<Option<i64>> {
    if text == WALLET_RATIO_CONFIRM_BUTTON {
        return Some(None);
    }
    if let Some(rest) = text.strip_prefix(WALLET_RATIO_CONFIRM_BUTTON)
        && let Some(code) = rest.trim().strip_prefix('#')
        && let Ok(id) = code.parse::<i64>()
        && id > 0
    {
        return Some(Some(id));
    }
    None
}
/// The code of a confirmation button `label #code`, or none for the bare label.
fn parse_confirm(text: &str, label: &str) -> Option<Option<i64>> {
    if text == label {
        return Some(None);
    }
    let code = text
        .strip_prefix(label)?
        .trim()
        .strip_prefix('#')?
        .parse::<i64>()
        .ok()?;
    (code > 0).then_some(Some(code))
}
/// The button of a checked 清空跟单, or of a checked /only when true.
fn parse_apply_clear(text: &str) -> Option<(bool, Option<i64>)> {
    parse_confirm(text, CLEAR_CONFIRM_BUTTON)
        .map(|code| (false, code))
        .or_else(|| parse_confirm(text, ONLY_CONFIRM_BUTTON).map(|code| (true, code)))
}
/// Whether the text after a command asks for every account rather than naming some.
fn everybody(arg: &str) -> bool {
    matches!(
        arg.trim().to_ascii_lowercase().as_str(),
        "all" | "全部" | "所有" | "全部账号"
    )
}
/// The text after a change command, or all of it without one.
fn addresses(text: &str) -> &str {
    let text = text.trim();
    match text.split_whitespace().next() {
        Some(first) if first.starts_with('/') => &text[first.len()..],
        _ => text,
    }
}
/// `replied` is the change a prompt asked for, when the text replies to that prompt.
fn ask(text: &str, me: Option<&str>, replied: Option<Mode>) -> Option<Ask> {
    // A change command carries its addresses after it, on its line or the next ones.
    let first = text.split_whitespace().next().unwrap_or_default();
    if let Some(name) = command(first, me) {
        if name == "/wallet" {
            return Some(Ask::Wallet(addresses(text).trim().to_owned()));
        }
        if name == "/wake" {
            return Some(Ask::Wake(addresses(text).trim().to_owned()));
        }
        if name == "/refresh" {
            return Some(Ask::Refresh(addresses(text).trim().to_owned()));
        }
        if name == "/tracking" {
            return Some(Ask::Tracking(addresses(text).trim().to_owned()));
        }
        if name == "/review" || name == "/daily" {
            let arg = addresses(text).trim();
            if !arg.is_empty() {
                return Some(Ask::ReviewDay(arg.to_owned()));
            }
            if name == "/daily" {
                return Some(Ask::ReviewDay(String::new()));
            }
        }
        if name == "/missed" {
            let arg = addresses(text).trim();
            if !arg.is_empty() {
                return Some(Ask::MissedFor(arg.to_owned()));
            }
        }
        if name == "/shares" {
            return Some(Ask::Shares(addresses(text).trim().to_owned()));
        }
        if name == "/ratio" {
            return Some(Ask::Ratio(addresses(text).trim().to_owned()));
        }
        if name == "/wratio" {
            return Some(Ask::WalletRatio(addresses(text).trim().to_owned()));
        }
        if name == "/fixed" {
            return Some(Ask::Fixed(addresses(text).trim().to_owned()));
        }
        if name == "/instant" {
            return Some(Ask::Instant(addresses(text).trim().to_owned()));
        }
        if name == "/cap" {
            return Some(Ask::Cap(addresses(text).trim().to_owned()));
        }
        if name == "/shrink" {
            return Some(Ask::Shrink(addresses(text).trim().to_owned()));
        }
        if name == "/wait" {
            return Some(Ask::Wait(addresses(text).trim().to_owned()));
        }
        if name == "/chase" {
            return Some(Ask::Chase(addresses(text).trim().to_owned()));
        }
        if name == "/chasepct" {
            return Some(Ask::ChasePct(addresses(text).trim().to_owned()));
        }
        if name == "/mode" {
            return Some(Ask::Mode(addresses(text).trim().to_owned()));
        }
        if name == "/add" {
            return Some(Ask::Add(addresses(text).trim().to_owned()));
        }
        if name == "/requote" {
            return Some(Ask::Requote(addresses(text).trim().to_owned()));
        }
        if name == "/tickfix" {
            return Some(Ask::TickFix(addresses(text).trim().to_owned()));
        }
        if name == "/catchup" {
            return Some(Ask::Catchup(addresses(text).trim().to_owned()));
        }
        if name == "/catchup_price" {
            return Some(Ask::CatchupPrice(addresses(text).trim().to_owned()));
        }
        if name == "/autosync" {
            return Some(Ask::AutoSync(addresses(text).trim().to_owned()));
        }
        if name == "/maker" {
            return Some(Ask::Maker(addresses(text).trim().to_owned()));
        }
        if name == "/ioc" {
            return Some(Ask::Ioc(addresses(text).trim().to_owned()));
        }
        if name == "/final" {
            return Some(Ask::Final(addresses(text).trim().to_owned()));
        }
        if name == "/ahead" {
            let arg = addresses(text).trim().to_owned();
            return Some(match on_or_off(&arg) {
                Some(_) => Ask::AheadSwitch(arg),
                None => Ask::Ahead(arg),
            });
        }
        if name == "/aheadbuy" {
            return Some(Ask::AheadBuy(addresses(text).trim().to_owned()));
        }
        if name == "/gaps" {
            return Some(Ask::Gaps(addresses(text).trim().to_owned()));
        }
        if name == "/only" {
            return Some(Ask::Only(addresses(text).trim().to_owned()));
        }
        if name == "/clear" {
            return Some(Ask::Clear(addresses(text).trim().to_owned()));
        }
        // Everybody at once is not an address of /unfollow.
        if name == "/unfollow" && everybody(addresses(text)) {
            return Some(Ask::Clear(String::new()));
        }
        if let Some(mode) = Mode::ALL.into_iter().find(|m| m.command() == name) {
            return Some(if addresses(text).trim().is_empty() {
                Ask::Prompt(mode)
            } else {
                Ask::Change(mode)
            });
        }
    }
    Some(match command(text, me) {
        Some("/status") => Ask::Status,
        Some("/settings" | "/config") => Ask::Settings,
        Some("/switches") => Ask::Switches,
        Some("/wratios") => Ask::WalletRatios,
        Some("/monitor") => Ask::Monitor,
        Some("/active") => Ask::Active,
        Some("/sleeping") => Ask::Sleeping,
        Some("/balance") => Ask::Balance,
        Some("/positions") => Ask::Positions,
        Some("/pnl") => Ask::Pnl,
        Some("/risk") => Ask::RiskView,
        Some("/latency") => Ask::Latency,
        Some("/start" | "/menu" | "/help") => Ask::Menu,
        Some("/pause" | "/stop_open") => Ask::Now(Act::Pause),
        Some("/emergency") => Ask::Now(Act::Emergency),
        Some(name) => Ask::Page(Page::ALL.into_iter().find(|p| p.command() == name)?),
        None => match text.trim() {
            STATUS_BUTTON => Ask::Status,
            CANCEL_BUTTON => Ask::Cancel,
            ADD_BUTTON => Ask::Prompt(Mode::Follow),
            CLEAR_BUTTON => Ask::Clear(String::new()),
            SETTINGS_BUTTON => Ask::Settings,
            INSTANT_BUTTON => Ask::Instant(String::new()),
            SWITCHES_BUTTON => Ask::Switches,
            SW_CATCHUP_BUTTON => Ask::Catchup("toggle".to_owned()),
            SW_CATCHUP_PRICE_BUTTON => Ask::CatchupPrice(String::new()),
            SW_AUTOSYNC_BUTTON => Ask::AutoSync(String::new()),
            SW_MAKER_BUTTON => Ask::Maker(String::new()),
            SW_INDEPENDENT_BUTTON => Ask::Mode("toggle_independent".to_owned()),
            BACK_MENU_BUTTON => Ask::BackMenu,
            text => Page::ALL
                .into_iter()
                .find(|p| p.title() == text)
                .map(Ask::Page)
                .or_else(|| {
                    Act::ALL.into_iter().find_map(|act| {
                        if text == act.button() {
                            Some(Ask::Confirm(act))
                        } else if text == act.confirm_button() {
                            Some(Ask::Confirmed(act))
                        } else {
                            None
                        }
                    })
                })
                .or_else(|| parse_apply(text).map(|(m, code)| Ask::Apply(m, code)))
                .or_else(|| parse_apply_risk(text).map(Ask::ApplyRisk))
                .or_else(|| parse_apply_wallet_ratio(text).map(Ask::ApplyWalletRatio))
                .or_else(|| parse_apply_clear(text).map(|(only, code)| Ask::ApplyClear(only, code)))
                // Buttons keep their meaning while the reply box is open.
                .or_else(|| replied.map(Ask::Reply))
                .or_else(|| {
                    // Only a text that is all whole addresses, such as one pasted alone.
                    // Never let an unrecognized slash command (e.g. /unfollow@OtherBot 0x...)
                    // silently fall through into an add-follow paste.
                    if text.trim_start().starts_with('/') {
                        return None;
                    }
                    let whole = |(items, bad): (Vec<Item>, Vec<String>)| {
                        !items.is_empty() && bad.is_empty()
                    };
                    if crate::poly::has_link(text) {
                        return whole(crate::poly::parse(text, true))
                            .then_some(Ask::Paste(Mode::Poly));
                    }
                    whole(follow::parse(text, true)).then_some(Ask::Paste(Mode::Follow))
                })?,
        },
    })
}
fn buttons(rows: &[&[&str]]) -> Value {
    rows.iter()
        .map(|row| Value::Array(row.iter().map(|text| json!({ "text": text })).collect()))
        .collect()
}

fn parse_usdt(raw: &str) -> Option<Amount> {
    let s = raw.trim();
    let s = s
        .strip_suffix("USDT")
        .or_else(|| s.strip_suffix("usdt"))
        .or_else(|| s.strip_suffix('U'))
        .or_else(|| s.strip_suffix('u'))
        .unwrap_or(s)
        .trim();
    if s.is_empty() {
        return None;
    }
    s.parse::<Amount>().ok()
}

/// Parses a ratio written as a percentage (`10%`, `5.5%`, `100%`). A number alone is not
/// taken: 1 is 1% on the console, and would be all of it as a factor. Only 0 is the same.
fn parse_ratio(raw: &str) -> std::result::Result<Amount, String> {
    let s = raw.trim();
    let percent = s.strip_suffix('%').or_else(|| s.strip_suffix('％'));
    let number = percent
        .unwrap_or(s)
        .trim()
        .parse::<Amount>()
        .map_err(|_| format!("比例格式不对：{s}。请写成百分比，如 10%"))?;
    if percent.is_none() && number > ONE {
        return Err(format!("比例要带百分号。要 {number}% 就写 {number}%"));
    }
    if percent.is_none() && number > ZERO {
        let whole = number
            .cost(Amount(100 * ONE.0))
            .map_err(|e| e.to_string())?;
        return Err(format!(
            "比例要带百分号，不然看不出 {number} 是 {number}% 还是 {whole}%。请写成 {number}% 或 {whole}%"
        ));
    }
    if number > Amount(100 * ONE.0) {
        return Err("比例最多 100%（即目标买入额的 1 倍）".into());
    }
    Ok(Amount(number.0 / 100))
}

/// Read-only view of current copy-sizing and trigger settings, plus copy-pasteable commands.
fn settings_page(c: &Connection, cfg: &Config) -> Result<String> {
    let live = db::flag(c, "live")?;
    let risk = Risk::load(c, cfg)?;
    let eff_trigger = risk.effective_trigger(cfg);
    let eff_window_s = risk.effective_window_ms(cfg) / 1000;
    let eff_max_price = risk.effective_max_price(cfg);
    let eff_confirmations = risk.effective_confirmations(cfg);
    let bal_cap = if risk.max_balance_pct > ZERO {
        format!("，余额占比 ≤ {}", risk::format_pct(risk.max_balance_pct))
    } else {
        String::new()
    };
    let sizing = if risk.ratio > ZERO {
        let mode_basis = match risk.sizing_mode {
            risk::SizingMode::TargetCash => "目标买入额",
            risk::SizingMode::TargetShares => "目标买入份额",
            risk::SizingMode::Balance => "可用余额",
            risk::SizingMode::TargetNetPosition => "目标实时净持仓",
        };
        format!(
            "按比例：{mode_basis} × {}，单笔上限 {} U{bal_cap}",
            risk::format_pct(risk.ratio),
            short(risk.max_order)
        )
    } else {
        format!(
            "固定金额：每单 {} U（单笔上限 {} U{bal_cap}）",
            short(risk.fixed.min(risk.max_order)),
            short(risk.max_order)
        )
    };
    let copy_mode_line = match risk.copy_mode {
        risk::CopyMode::Quorum => format!(
            "{}（需 {eff_confirmations} 个账号同向）",
            risk.copy_mode.cn()
        ),
        _ => risk.copy_mode.cn().to_owned(),
    };
    let confirm_note = if eff_confirmations > 1 {
        format!("，仍需 {eff_confirmations} 个账号同向确认")
    } else {
        String::new()
    };
    let trigger = if risk.instant_follow {
        format!(
            "即时跟单（已开启）：跳过 {eff_window_s} 秒满 {} U 门槛{confirm_note}",
            short(eff_trigger)
        )
    } else {
        format!(
            "按门槛触发（即时跟单已关闭）：{eff_window_s} 秒内主动买入满 {} U 才跟{confirm_note}",
            short(eff_trigger)
        )
    };
    let exec_opts = {
        let mut parts = vec![];
        if risk.exact_tick_recovery {
            parts.push("单笔精确跳档还原开".into());
        } else {
            parts.push("精确跳档还原关（严格模式）".into());
        }
        if risk.max_chase_pct > ZERO {
            parts.push(format!(
                "相对追价上限 +{}",
                risk::format_pct(risk.max_chase_pct)
            ));
        } else {
            parts.push("相对追价关闭".into());
        }
        if risk.dynamic_shrink {
            parts.push(format!(
                "动态缩单 ≥ {}",
                risk::format_pct(risk.effective_min_fill_ratio())
            ));
        } else {
            parts.push("缩单关闭".into());
        }
        if risk.limit_wait_ms > 0 {
            parts.push(format!("限价短等 {} ms", risk.limit_wait_ms));
        } else {
            parts.push("短等关闭".into());
        }
        let mut adds = match risk.add_limit(None) {
            risk::AddLimit::Disabled => "同向加仓关闭".to_owned(),
            risk::AddLimit::Max(n) => format!("同向加仓 ≤ {n} 次"),
            risk::AddLimit::Unlimited => "同向加仓不限次数".to_owned(),
        };
        adds.push_str(&risk.unlimited_note(&risk::wallet_rules(c)?));
        parts.push(adds);
        if risk.sizing_mode == risk::SizingMode::TargetNetPosition
            || risk.catchup_enabled
            || risk.catchup_use_current_limit
            || !risk.auto_sync_in_flight
        {
            parts.push(if risk.catchup_enabled {
                format!(
                    "漏单补齐开（{}秒）",
                    crate::net_pos::effective_catchup_age_ms(&risk) / 1000
                )
            } else {
                "漏单补齐关".into()
            });
            parts.push(if risk.catchup_use_current_limit {
                "补齐按当前价开".into()
            } else {
                "补齐按旧限价".into()
            });
            parts.push(if risk.auto_sync_in_flight {
                "确认后自动补单开".into()
            } else {
                "确认后自动补单关".into()
            });
        }
        if risk.follow_maker_buys {
            parts.push("跟被动挂单开".into());
        } else {
            parts.push("仅跟主动买入".into());
        }
        if risk.ioc_buys {
            parts.push("买单可部分成交（IOC）".into());
        }
        if risk.final_sooner {
            parts.push("确认加快开（按链上最终确认）".into());
        }
        if risk.ahead_buys || risk.ahead_watch {
            let what = match risk.ahead_buys {
                true => "提前下单开（买入没上链就跟）",
                false => "提前看开（只记录）",
            };
            parts.push(format!("{what}{}", crate::ahead::lacks_nodes(c)?));
        }
        if risk.small_fill_accumulate {
            parts.push("小额合并开".into());
        }
        if risk.requote_on_zero_fill {
            if live {
                parts.push("零成交安全重报开（实盘仅只读影子）".into());
            } else {
                parts.push("零成交安全重报开（模拟重报）".into());
            }
        }
        if !risk.allow_pre_round {
            parts.push("盘前开仓关闭".into());
        } else if risk.pre_round_secs > 0
            || risk.pre_round_max_order > ZERO
            || !risk.pre_round_allow_add
        {
            parts.push("盘前开仓限流".into());
        }
        parts.join(" · ")
    };
    let streak = {
        let mut parts = vec![];
        if risk.max_loss_streak > 0 {
            parts.push(format!("全局连亏 {} 期暂停", risk.max_loss_streak));
        }
        if risk.wallet_loss_streak > 0 {
            let mins = if risk.wallet_cooldown_mins > 0 {
                risk.wallet_cooldown_mins
            } else {
                30
            };
            parts.push(format!(
                "单钱包连亏 {} 期冷却 {mins} 分钟",
                risk.wallet_loss_streak
            ));
        }
        if parts.is_empty() {
            "未开启".into()
        } else {
            parts.join("；")
        }
    };
    let mode = if live { "实盘" } else { "模拟" };
    Ok(format!(
        "跟单设置（{mode}）\n\
跟单模式：{copy_mode_line}\n\
下单方式：{sizing}\n\
触发模式：{trigger}\n\
执行保护：{exec_opts}\n\
资金风控：每期累计最多 {} U · 同时最多 {} 个市场 · 当日亏损上限 {} U{}\n\
买价与连亏：固定追价 +{} · 最高买价 {} · 连亏保护：{streak}\n\n\
快捷修改（私信机器人发送，核对后点确认保存）：\n\
• 点下方“跟单开关”或发 /switches — 一键切换漏单补齐、补齐按当前价、确认后自动补单、跟被动挂单、多地址独立跟单\n\
• /mode independent — 切为多地址独立跟单（single 单地址 / quorum 2 多钱包同向确认）\n\
• /ratio 10% 50 — 按目标买入金额 10% 跟单，单笔上限 50 U（也支持 shares / balance）\n\
• /ratio 5% 50 net — 按目标实时净持仓 5% 跟单，单笔上限 50 U\n\
• /wratios — 查看全部跟单及自定义比例钱包；/wratio 地址或名称 10% 设独立比例；/wratio 地址或名称 default 恢复全局\n\
• /tracking [钱包] — 查看净持仓比例跟踪与偏离；/gaps 查看待补漏单\n\
• /catchup on 30 — 开启净持仓漏单补齐（30 秒内，仅下次合格买入触发；/catchup off 关闭）\n\
• /catchup_price on|off — 补齐是否按当前波次追价上限（不被旧碎片历史限价卡死）\n\
• /autosync on|off — 前笔买单确认完成后是否自动补齐在途期间差额\n\
• /maker on|off — 是否跟随目标被动挂单（maker）买入\n\
• /ioc on|off — 实盘买单是否用 IOC：能成交多少算多少，其余取消（默认关，整单成交或整单取消）\n\
• /final on|off — 自己订单的结果和执行钱包核对是否按链上最终确认算：通常早 1 个区块（默认关，按固定的确认区块数）\n\
• /ahead on|off — 提前看：记下跟单对象的成交能比上链早多久看到，只记录不下单（默认关，要先配置 AHEAD_WSS）\n\
• /aheadbuy on|off — 提前下单：对方的买入还没上链就跟（默认关，只对按净持仓比例跟的账号，要先配置 AHEAD_WSS）\n\
• /fixed 20 — 切回每单固定 20 U（也可 /fixed 20 50 同时设单笔上限）\n\
• /cap 10% — 单笔不超过可用余额 10%（/cap off 关闭）\n\
• /tickfix on — 开启单笔精确 1-wei 跳档还原（默认关闭，仅还原可证明的取整截断）\n\
• /shrink on 40% — 盘口不足时自动缩单（最低 10%–100%，/shrink off 关闭）\n\
• /wait 250 — 盘口超限价时短等 250ms 按推送触发（/wait off 关闭）\n\
• /requote on — 零成交作废重报（实盘仅只读影子实验，不自动重发订单；/requote off 关闭）\n\
• /add 2 — 允许同地址同方向连续加仓最多 2 次（/add off 禁止加仓；按净持仓跟单时可用 /add on 不限次数）\n\
• /chase 0.05 — 固定追价，最多比对方均价贵 0.05（不超过最高买价）\n\
• /chasepct 20% — 低价档相对追价上限 +20%（/chasepct off 关闭）\n\
• /instant on — 开启即时跟单（/instant off 恢复 {eff_window_s} 秒满 {} U 门槛）\n\
• 直接点下方“即时跟单”按钮可一键核对切换",
        short(risk.max_market),
        risk.max_markets,
        short(risk.loss),
        TotalLoss::load(c, &risk)?.map_or(String::new(), |t| format!(" · {}", t.line(&risk))),
        crate::check::price(risk.fixed_chase(cfg)),
        crate::check::price(eff_max_price),
        short(eff_trigger),
    ))
}

/// Interactive status panel for the 5 core copy-execution switches (`/switches` or `跟单开关`).
fn switches_page(c: &Connection, cfg: &Config, private: bool) -> Result<String> {
    let live = db::flag(c, "live")?;
    let risk = Risk::load(c, cfg)?;
    let mode = if live { "实盘" } else { "模拟" };
    let cu_state = if risk.catchup_enabled {
        let cap = if risk.catchup_max_order > ZERO {
            format!("，单次上限 {} U", short(risk.catchup_max_order))
        } else {
            String::new()
        };
        format!(
            "🟢 已开启（有效期 {} 秒{cap}）",
            crate::net_pos::effective_catchup_age_ms(&risk) / 1000
        )
    } else {
        "⚪ 已关闭（默认）".to_owned()
    };
    let cu_price_state = if risk.catchup_use_current_limit {
        "🟢 已开启（按当前波次追价上限）"
    } else {
        "⚪ 已关闭（默认，严格按旧碎片历史限价）"
    };
    let autosync_state = if risk.auto_sync_in_flight {
        "🟢 已开启（默认）"
    } else {
        "⚪ 已关闭"
    };
    let maker_state = if risk.follow_maker_buys {
        "🟢 已开启（主动买 + 被动挂单均跟）"
    } else {
        "⚪ 已关闭（默认，仅跟主动买入）"
    };
    let ioc_state = if risk.ioc_buys {
        "🟢 已开启（IOC：能成交多少算多少）"
    } else {
        "⚪ 已关闭（默认，FOK：整单成交或整单取消）"
    };
    let final_state = if risk.final_sooner {
        format!(
            "🟢 已开启（按链上最终确认，至少低于最新区块 {} 个）",
            risk::FINAL_DEPTH
        )
    } else {
        format!("⚪ 已关闭（默认，固定等 {} 个确认区块）", cfg.blocks)
    };
    let listens = !crate::ahead::nodes(c)?.is_empty();
    let ahead_state = if !listens && (risk.ahead_buys || risk.ahead_watch) {
        "🟡 开着，但没配置 AHEAD_WSS（提前看专用的节点），没有在记录"
    } else if risk.ahead_buys {
        "🟢 已开启（记录照常；下不下单看第 9 项）"
    } else if risk.ahead_watch {
        "🟢 已开启（只记录，不下单）"
    } else if !listens {
        "⚪ 已关闭（默认；打开前要先配置 AHEAD_WSS）"
    } else {
        "⚪ 已关闭（默认）"
    };
    let aheadbuy_state = if !listens && risk.ahead_buys {
        "🟡 开着，但没配置 AHEAD_WSS，不会提前下单"
    } else if risk.ahead_buys {
        "🟢 已开启（对方的买入没上链就下单）"
    } else {
        "⚪ 已关闭（默认，等成交上链再下单）"
    };
    let indep_state = match risk.copy_mode {
        risk::CopyMode::Independent => "🟢 已开启（多地址独立分仓，互不占位）".to_owned(),
        risk::CopyMode::SingleLeader => "⚪ 已关闭（当前：单地址先到先跟）".to_owned(),
        risk::CopyMode::Quorum => format!(
            "⚪ 已关闭（当前：多钱包同向确认，需 {} 个同向）",
            risk.effective_confirmations(cfg)
        ),
    };
    let footer = if private {
        "点下方对应按钮即可一键核对切换（60 秒内确认后立即生效），点“返回主菜单”切回主键盘。"
    } else {
        "修改开关请在和机器人的私信中操作（私信点“跟单开关”或发 /switches 会弹出快捷切换按钮）。"
    };
    Ok(format!(
        "跟单开关面板（{mode}）\n\n\
1. 漏单补齐（/catchup）：{cu_state}\n\
   目标下一次合格买入时，合并补齐前面有效期内漏掉的差额\n\n\
2. 补齐按当前价（/catchup_price）：{cu_price_state}\n\
   开启后大户拉盘涨价不再被旧碎片历史限价卡死（仍严格受最高买价、追价上限与不拉高均价约束）\n\n\
3. 确认后自动补单（/autosync）：{autosync_state}\n\
   前笔买单确认完成后，自动补上在途几秒里目标继续加仓、本来就会跟的部分，无需等下一波新买单\n\n\
4. 跟被动挂单（/maker）：{maker_state}\n\
   开启后目标挂出的限价单被别人砸成交（maker）也会触发跟单买入\n\n\
5. 多地址独立跟单（/mode）：{indep_state}\n\
   开启后同一场内多个跟单钱包各自独立开仓、加仓与跟卖，不再互相抢占名额\n\n\
6. 买单部分成交（/ioc）：{ioc_state}\n\
   只影响实盘买单。开启后盘口被别人抢先吃掉一部分时，买到剩下的那部分，不再整单作废；没有按钮，发 /ioc on 或 /ioc off 切换\n\n\
7. 确认加快（/final）：{final_state}\n\
   只影响实盘。开启后自己订单的结果和执行钱包的核对按节点报告的“已最终确认”区块算，通常早 1 个区块，下一笔买单能早一点发出；没有按钮，发 /final on 或 /final off 切换\n\n\
8. 提前看（/ahead）：{ahead_state}\n\
   它自己只记录，不下单。开启后记下跟单对象的成交有多少能在上链前从节点提前看到、早多久；发 /ahead 看记录，没有按钮，发 /ahead on 或 /ahead off 切换（/ahead off 会连第 9 项一起关掉）\n\n\
9. 提前下单（/aheadbuy）：{aheadbuy_state}\n\
   开启后节点提前推送了跟单对象的买入，就不等它上链直接下单，能早零点几秒；那笔交易可能不上链。只对按净持仓比例跟、开着即时跟单的账号生效；没有按钮，发 /aheadbuy on 或 /aheadbuy off 切换\n\n\
{footer}"
    ))
}

/// Validates and formats a proposed Telegram risk update. Returns `(reply, Some((base, new)))`
/// when ready for user confirmation, or `(reply, None)` when refused or informational only.
fn preview_risk_change(
    c: &Connection,
    cfg: &Config,
    title: &str,
    new: Risk,
    extra: Option<String>,
    code: i64,
) -> Result<(String, Option<(Risk, Risk)>)> {
    if !risk::editable(c)? {
        return Ok((
            "机器人还在用旧版本，改了也不会生效。请先重启换上新版本（实盘：sudo bash live.sh start），再在这里修改"
                .into(),
            None,
        ));
    }
    let live = db::flag(c, "live")?;
    let current = Risk::load(c, cfg)?;
    let mut next = new;
    if live {
        next.capital = current.capital;
    }
    let problems = next.problems_for(live);
    if !problems.is_empty() {
        return Ok((format!("不能保存：{}", problems.join("；")), None));
    }
    if current.same_for(&next, cfg, live) {
        return Ok(("当前已经是这个设置，没有改动。".into(), None));
    }
    let changes = current.changes_with(&next, cfg, live);
    let mut reply = format!("{title}前的核对：\n{}", changes.join("\n"));
    if let Some(note) = extra
        && !note.is_empty()
    {
        reply.push('\n');
        reply.push_str(&note);
    }
    for note in risk::chase_notes(c, cfg, &current, &next)? {
        reply.push('\n');
        reply.push_str(&note);
    }
    let rules = risk::wallet_rules(c)?;
    let impacts = current.wallet_rule_impacts(&next, &rules);
    if !impacts.is_empty() {
        reply.push_str("\n⚠️ 影响单钱包独立规则：\n");
        for (wallet, desc) in &impacts {
            let short_w = wallet.get(..10).unwrap_or(wallet.as_str());
            reply.push_str("• ");
            reply.push_str(short_w);
            reply.push_str("…：");
            reply.push_str(desc);
            reply.push('\n');
        }
        reply.pop();
    }
    if live && (current.raises_with(&next, cfg, live) || !impacts.is_empty()) {
        reply.push_str("\n⚠️ 实盘提醒：本次修改会提高下单敞口、改变按份额/金额口径或影响单钱包规则，请仔细核对。");
    }
    reply.push_str(&format!(
        "\n60 秒内点“{RISK_CONFIRM_BUTTON} #{code}”保存，点“{CANCEL_BUTTON}”放弃。"
    ));
    Ok((reply, Some((current, next))))
}

fn preview_ratio(
    c: &Connection,
    cfg: &Config,
    arg: &str,
    code: i64,
) -> Result<(String, Option<(Risk, Risk)>)> {
    let parts: Vec<&str> = arg.split_whitespace().collect();
    let current = Risk::load(c, cfg)?;
    if parts.is_empty() {
        let now_mode = if current.ratio > ZERO {
            format!(
                "当前：{} × {}，单笔上限 {} U",
                current.sizing_mode.cn(),
                risk::format_pct(current.ratio),
                short(current.max_order)
            )
        } else {
            format!(
                "当前：每单固定 {} U（单笔上限 {} U）",
                short(current.fixed.min(current.max_order)),
                short(current.max_order)
            )
        };
        return Ok((
            format!(
                "设置跟单比例\n{now_mode}\n\n用法：\n\
• /ratio 5% 50 net — 按目标实时净持仓 5% 同步跟单，单笔上限 50 U（支持连续加仓与等比例跟卖；开启时目标已有旧仓默认等待新轮）\n\
• /ratio 10% 50 — 按目标买入额 10% 跟单，单笔上限 50 U\n\
• /ratio 10% 50 shares — 按目标成交份额 10% 计算盘口预算（我方盘口更便宜时少花 U；注：实盘 FOK 按预算成交，撮合瞬间价格改善时成交份额可能略高于该比例）\n\
• /ratio 5% 50 balance — 按自身可用余额 5% 跟单\n\
• /ratio 10% — 按 10% 跟单，保持当前模式与单笔上限 {} U\n\
• /fixed 20 — 切回每单固定 20 U",
                short(current.max_order)
            ),
            None,
        ));
    }
    if parts.len() > 3 {
        return Ok((
            "参数太多。用法：/ratio 5% 50 net（或 cash|shares|balance）".into(),
            None,
        ));
    }
    let first = parts[0].to_ascii_lowercase();
    if matches!(first.as_str(), "0" | "0%" | "0％" | "off" | "关" | "关闭") {
        let mut next = current.clone();
        next.ratio = ZERO;
        if next.sizing_mode == risk::SizingMode::TargetNetPosition {
            next.sizing_mode = risk::SizingMode::TargetCash;
        }
        if let Some(cap_str) = parts.get(1) {
            let Some(cap) = parse_usdt(cap_str) else {
                return Ok((
                    format!("单笔上限格式不对：{cap_str}，请填正数（如 50）"),
                    None,
                ));
            };
            next.max_order = cap;
        }
        return preview_risk_change(
            c,
            cfg,
            "关闭按比例跟单",
            next,
            Some(format!(
                "将恢复每单固定 {} U（如需改固定金额可发 /fixed 金额）",
                short(current.fixed)
            )),
            code,
        );
    }
    let ratio = match parse_ratio(parts[0]) {
        Ok(r) if r > ZERO => r,
        Ok(_) => {
            return Ok((
                "比例必须大于 0（若想关闭按比例并恢复固定金额，请发 /ratio off 或 /fixed 金额）"
                    .into(),
                None,
            ));
        }
        Err(msg) => return Ok((msg, None)),
    };
    let mut next = current.clone();
    next.ratio = ratio;
    for extra_arg in &parts[1..] {
        if let Some(m) = risk::SizingMode::parse(extra_arg) {
            next.sizing_mode = m;
        } else if let Some(cap) = parse_usdt(extra_arg) {
            next.max_order = cap;
        } else {
            return Ok((
                format!(
                    "无法识别参数：{extra_arg}。单笔上限请填正数（如 50），模式可填 net / cash / shares / balance"
                ),
                None,
            ));
        }
    }
    let extra = match next.sizing_mode {
        risk::SizingMode::TargetCash => {
            let sample = |u: u128| -> String {
                let target = Amount(u * ONE.0);
                let mine = next.budget(target).unwrap_or(ZERO);
                format!("目标 {u} U → 我跟 {} U", short(mine))
            };
            format!(
                "按目标金额 × {}、单笔上限 {} U 示例：{}；{}；{}",
                risk::format_pct(next.ratio),
                short(next.max_order),
                sample(100),
                sample(500),
                sample(2000),
            )
        }
        risk::SizingMode::TargetShares => format!(
            "按目标份额 × {}、单笔上限 {} U：按当前盘口报价将下单预算控制在对方份额的 {} 以内（我方盘口更便宜时少花 U；注：实盘 FOK 按预算成交，若撮合瞬间出现更优价格改善，实际成交份额可能略高于该比例）",
            risk::format_pct(next.ratio),
            short(next.max_order),
            risk::format_pct(next.ratio),
        ),
        risk::SizingMode::Balance => format!(
            "按可用余额 × {}、单笔上限 {} U：每单按自身可用余额比例计算，与对方单笔体量解耦",
            risk::format_pct(next.ratio),
            short(next.max_order),
        ),
        risk::SizingMode::TargetNetPosition => format!(
            "按目标实时净持仓 × {}、单笔上限 {} U：仅跟踪目标主动买入后的净持仓差额，支持连续加仓与等比例跟卖；开启时目标已有旧仓默认等待其清仓后从新轮开始（注：实盘 FOK 若撮合价格改善，实际成交份额可能略高于该比例，后续不会自动卖出多余份额）{}",
            risk::format_pct(next.ratio),
            short(next.max_order),
            if next.net_continuous_add {
                ""
            } else {
                "\n提示：连续加仓现在是关着的，只跟目标的首次买入。发 /add on 可以打开。"
            },
        ),
    };
    preview_risk_change(c, cfg, "修改跟单比例", next, Some(extra), code)
}

/// The account a `/wratio` command means.
struct Meant {
    /// Its address, or its id when it is on Polymarket.
    wallet: String,
    name: String,
    /// What to send to mean it again.
    typed: String,
    /// What to send for the account on Polymarket that has the address of this wallet.
    twin: Option<String>,
}
impl Meant {
    /// Added to a reply about a wallet that a person may have meant as the other one.
    fn twin_line(&self) -> String {
        match &self.twin {
            Some(id) => {
                format!(
                    "\n注意：Poly 名单里也有这个地址，这里是 Predict 上的账号。Poly 账号请用 {id}"
                )
            }
            None => String::new(),
        }
    }
}

/// Strictly resolves a wallet query for `/wratio` commands.
/// Accepts a full 20-byte `0x...` address (any casing, or Predict/BscScan URL), or a unique
/// username / address prefix. Refuses ambiguous or duplicate usernames listing every candidate's
/// full EIP-55 address (Scenario 112).
fn resolve_wallet_for_ratio(
    c: &Connection,
    w: &Watchlist,
    query: &str,
) -> Result<std::result::Result<Meant, String>> {
    let q = query.trim();
    if q.is_empty() {
        return Ok(Err("请提供钱包地址或唯一用户名。".into()));
    }
    let g = crate::monitor::Graph::load(c, w)?;
    let rules = risk::wallet_rules(c)?;
    // An account on Polymarket goes by its own id. Its plain address finds it as well,
    // unless a wallet here has the same one.
    let called = crate::poly::called(c)?;
    let taken = |a: &str| g.accounts.contains_key(a) || rules.contains_key(a);
    let meant = |wallet: String, name: String| Meant {
        typed: crate::poly::typed(&wallet, taken),
        twin: called
            .contains_key(&wallet)
            .then(|| crate::poly::typed(&crate::poly::id(&wallet), taken)),
        wallet,
        name,
    };
    let poly = |a: &str| {
        let name = called.get(a)?;
        Some(meant(crate::poly::id(a), crate::poly::label(a, name)))
    };
    if let Some(a) = crate::poly::linked(q) {
        return Ok(poly(&a).ok_or_else(|| {
            format!("未在 Poly 名单中找到 {a}。\n请先使用 /poly 或 /polywatch 添加后再设置比例。")
        }));
    }
    if let Some(addr) = crate::units::extract_wallet_address(q) {
        if let Some(acc) = g.accounts.get(&addr) {
            return Ok(Ok(meant(addr, acc.name.clone())));
        }
        if rules.contains_key(&addr) {
            return Ok(Ok(meant(addr, String::new())));
        }
        if let Some(found) = poly(&addr) {
            return Ok(Ok(found));
        }
        let cs = crate::units::checksum_address(&addr).unwrap_or_else(|_| addr.clone());
        return Ok(Err(format!(
            "未在观察名单中找到地址 {cs}。\n请先使用 /follow 或 /watch 添加该地址后再设置比例。"
        )));
    }
    let q_low = q.to_ascii_lowercase();
    // Each with the names it is found by. One on Polymarket is told apart from a wallet here
    // by what messages call it, which can be sent as well.
    let all: Vec<(String, String, Vec<String>)> = g
        .accounts
        .iter()
        .map(|(a, acc)| {
            (
                a.clone(),
                acc.name.clone(),
                vec![acc.name.to_ascii_lowercase()],
            )
        })
        .chain(called.iter().map(|(a, name)| {
            let label = crate::poly::label(a, name);
            let names = match name.as_str() {
                "" => vec![],
                name => vec![name.to_ascii_lowercase(), label.to_ascii_lowercase()],
            };
            (crate::poly::id(a), label, names)
        }))
        .collect();
    let mut exact: Vec<(String, String)> = all
        .iter()
        .filter(|(.., names)| names.contains(&q_low))
        .map(|(a, name, _)| (a.clone(), name.clone()))
        .collect();
    exact.sort_by(|x, y| x.0.cmp(&y.0));
    if exact.len() == 1 {
        let (a, name) = exact.remove(0);
        return Ok(Ok(meant(a, name)));
    }
    if exact.len() > 1 {
        let mut msg = format!(
            "存在 {} 个同名账号「{q}」，为防改错钱包已拒绝操作，请直接使用完整 0x 地址：\n",
            exact.len()
        );
        for (a, name) in exact.iter().take(10) {
            let cs = crate::poly::typed(a, taken);
            msg.push_str(&format!("• {name}：{cs}\n"));
        }
        return Ok(Err(msg.trim_end().to_owned()));
    }
    let mut partial: Vec<(String, String)> = all
        .into_iter()
        .filter(|(a, _, names)| {
            let a = crate::poly::address_of(a).unwrap_or(a);
            (q_low.starts_with("0x") && q_low.len() >= 6 && a.starts_with(&q_low))
                || names.iter().any(|name| name.contains(&q_low))
        })
        .map(|(a, name, _)| (a, name))
        .collect();
    partial.sort_by(|x, y| x.0.cmp(&y.0));
    match partial.len() {
        0 => Ok(Err(format!(
            "未找到匹配的观察钱包：{q}。\n请检查用户名或直接输入完整 0x 地址。"
        ))),
        1 => {
            let (a, name) = partial.remove(0);
            Ok(Ok(meant(a, name)))
        }
        n => {
            let mut msg =
                format!("「{q}」匹配到 {n} 个钱包，为防改错对象已拒绝操作，请改用完整 0x 地址：\n");
            for (a, name) in partial.iter().take(10) {
                let cs = crate::poly::typed(a, taken);
                let label = if name.is_empty() {
                    cs.clone()
                } else {
                    format!("{name}：{cs}")
                };
                msg.push_str(&format!("• {label}\n"));
            }
            Ok(Err(msg.trim_end().to_owned()))
        }
    }
}

/// Read-only `/wratios` list showing global default ratio and every followed / custom-rule wallet.
fn wallet_ratios_page(c: &Connection, cfg: &Config, w: &Watchlist, time: i64) -> Result<String> {
    let risk = Risk::load(c, cfg)?;
    let rules = risk::wallet_rules(c)?;
    let g = crate::monitor::Graph::load(c, w)?;
    let followed = follow::copied(c, cfg, w)?;
    let muted = follow::muted(c)?;
    let global_info = risk.effective_ratio_info(None);
    let mut addrs: BTreeSet<String> = followed.iter().cloned().collect();
    for a in rules.keys() {
        addrs.insert(a.clone());
    }
    let mut rows: Vec<(bool, bool, String)> = addrs
        .into_iter()
        .filter(|a| !muted.contains(a))
        .map(|a| {
            let has_indep = rules.get(&a).and_then(|r| r.ratio).is_some();
            let is_fol = followed.contains(&a);
            (has_indep, is_fol, a)
        })
        .collect();
    rows.sort_by(|x, y| y.0.cmp(&x.0).then(y.1.cmp(&x.1)).then(x.2.cmp(&y.2)));
    let indep_cnt = rows.iter().filter(|r| r.0).count();
    let mut out = format!(
        "【单钱包跟单比例列表】\n\
         全局默认：{}\n\
         全局硬上限：单笔 {} U · 单场 {} U · 日风险 {} U\n\
         展示 {} 个钱包（其中独立比例 {} 个，跟单中 {} 个）\n",
        global_info.with_basis_cn(),
        short(risk.max_order),
        short(risk.max_market),
        short(risk.loss),
        rows.len(),
        indep_cnt,
        followed.len(),
    );
    if rows.is_empty() {
        out.push_str("\n当前暂无跟单中或配置了独立规则的钱包。");
    } else {
        out.push('\n');
        let pf = crate::orders::Portfolio::load(c, cfg, time)?;
        for (_, is_fol, a) in &rows {
            let rule = rules.get(a);
            let info = risk.effective_ratio_info(rule);
            let name = g
                .accounts
                .get(a)
                .map(|x| x.name.as_str())
                .or_else(|| g.poly_labels.get(a).map(String::as_str))
                .filter(|s| !s.is_empty());
            // What it is changed with, too.
            let cs = crate::poly::typed(a, |x| g.accounts.contains_key(x) || rules.contains_key(x));
            let who = match name {
                Some(n) => format!("{n} ({cs})"),
                None => cs,
            };
            let role = if *is_fol { "跟单中" } else { "仅观察" };
            let open_cost = pf
                .positions
                .values()
                .filter(|p| p.leader == *a && p.qty >= crate::protocol::MIN_SHARES)
                .try_fold(ZERO, |acc, p| acc.plus(p.basis))?;
            let cost_part = if open_cost > ZERO {
                format!(" · 持仓成本 {} U", short(open_cost))
            } else {
                String::new()
            };
            let extra_rule = rule
                .map(|r| {
                    let mut copy = r.clone();
                    copy.ratio = None;
                    copy.describe()
                })
                .filter(|s| !s.is_empty())
                .map(|s| format!(" · 其余独立规则：{s}"))
                .unwrap_or_default();
            out.push_str(&format!(
                "• {who}\n  └ {role} · 生效：{}{cost_part}{extra_rule}\n",
                info.with_basis_cn(),
            ));
        }
    }
    out.push_str(
        "\n用法：\n\
         • /wratio 地址或名称 — 查看该钱包详细比例与生效上限\n\
         • /wratio 地址或名称 10% — 私信设置独立跟单比例\n\
         • /wratio 地址或名称 default — 私信恢复全局默认比例（保留其余独立风控）",
    );
    Ok(out)
}

/// Read-only `/wratio <target>` single-wallet ratio & effective parameter view.
fn wallet_ratio_detail_page(
    c: &Connection,
    cfg: &Config,
    w: &Watchlist,
    query: &str,
    time: i64,
) -> Result<String> {
    let meant = match resolve_wallet_for_ratio(c, w, query)? {
        Ok(found) => found,
        Err(msg) => return Ok(msg),
    };
    let twin = meant.twin_line();
    let Meant {
        wallet: addr,
        name,
        typed,
        ..
    } = meant;
    let risk = Risk::load(c, cfg)?;
    let rules = risk::wallet_rules(c)?;
    let rule = rules.get(&addr);
    let info = risk.effective_ratio_info(rule);
    let global_info = risk.effective_ratio_info(None);
    let followed = follow::copied(c, cfg, w)?.contains(&addr);
    let cs = crate::poly::shown(&addr);
    let who = if name.is_empty() {
        cs
    } else {
        format!("{name} ({cs})")
    };
    let eff_max_order = rule
        .and_then(|r| r.max_order)
        .map_or(risk.max_order, |v| v.min(risk.max_order));
    let eff_max_market = rule
        .and_then(|r| r.max_market)
        .map_or(risk.max_market, |v| v.min(risk.max_market));
    let eff_max_price = risk.effective_max_price_for(cfg, rule);
    let eff_bal_pct = risk.effective_max_balance_pct_for(rule);
    let pv = risk::preview_wallet_ratio_change(
        c,
        cfg,
        &addr,
        rule.and_then(|r| r.ratio),
        "next_trade",
        time,
    )?;
    let mut out = format!(
        "【单钱包跟单比例详情】\n\
         钱包：{who}\n\
         状态：{}\n\
         当前生效：{}\n\
         全局默认：{}\n\
         生效上限：单笔 {} U · 单场 {} U · 最高买价 {}",
        if followed { "跟单中" } else { "仅观察" },
        info.with_basis_cn(),
        global_info.display_cn(),
        short(eff_max_order),
        short(eff_max_market),
        crate::units::price(eff_max_price),
    );
    if eff_bal_pct > ZERO {
        out.push_str(&format!(" · 余额占比 ≤ {}", risk::format_pct(eff_bal_pct)));
    }
    if let Some(oc) = rule.and_then(|r| r.max_open_cost) {
        out.push_str(&format!(" · 最大持仓成本 {} U", short(oc)));
    }
    if let Some(r) = rule {
        let desc = r.describe();
        if !desc.is_empty() {
            out.push_str(&format!("\n独立风控：{desc}"));
        }
    }
    if let Some(arr) = pv["positions"].as_array()
        && !arr.is_empty()
    {
        out.push_str(&format!(
            "\n当前活跃仓位：{} 条 · 目标净持仓 {} 份 · 我方当前 {} 份 · 理想目标 {} 份",
            arr.len(),
            pv["total_target_qty"].as_str().unwrap_or("0"),
            pv["total_our_qty"].as_str().unwrap_or("0"),
            pv["total_new_desired_qty"].as_str().unwrap_or("0"),
        ));
    }
    if pv["has_unresolved_orders"].as_bool() == Some(true) {
        out.push_str(&format!(
            "\n在途订单：待确认 {} 笔 · 状态未知 {} 笔",
            pv["pending_orders_count"].as_u64().unwrap_or(0),
            pv["unknown_orders_count"].as_u64().unwrap_or(0),
        ));
    }
    out.push_str(&twin);
    out.push_str(&format!(
        "\n\n快捷修改（私信发送，确认后生效）：\n\
         • /wratio {typed} 10% — 设为独立比例 10%\n\
         • /wratio {typed} default — 恢复全局默认比例（保留其余独立风控）"
    ));
    Ok(out)
}

/// Parses and previews `/wratio <target> <5%|default> [reevaluate]` for private-chat confirmation.
fn preview_wallet_ratio(
    c: &Connection,
    cfg: &Config,
    w: &Watchlist,
    arg: &str,
    code: i64,
    time: i64,
) -> Result<(String, Option<Value>)> {
    let parts: Vec<&str> = arg.split_whitespace().collect();
    if parts.len() < 2 || parts.len() > 3 {
        return Ok((
            "用法：\n\
             • /wratio 地址或名称 — 查看该钱包当前比例\n\
             • /wratio 地址或名称 10% — 设置独立比例 10%\n\
             • /wratio 地址或名称 default — 恢复全局默认比例（仅清除比例，保留其余风控）\n\
             • /wratios — 查看全部跟单及自定义比例钱包"
                .into(),
            None,
        ));
    }
    let meant = match resolve_wallet_for_ratio(c, w, parts[0])? {
        Ok(found) => found,
        Err(msg) => return Ok((msg, None)),
    };
    let twin = meant.twin_line();
    let (addr, typed) = (meant.wallet, meant.typed);
    let val_low = parts[1].trim().to_ascii_lowercase();
    let is_reset = matches!(
        val_low.as_str(),
        "default"
            | "global"
            | "inherit"
            | "reset"
            | "clear"
            | "全局"
            | "默认"
            | "恢复全局"
            | "继承全局"
    );
    let next_ratio = if is_reset {
        None
    } else {
        match parse_ratio(parts[1]) {
            Ok(r) if r == ZERO => {
                return Ok((
                    "单钱包跟单比例不能为 0（不会自动切回固定金额）。\n如需恢复全局默认比例，请发送：/wratio <地址> default；如需停止跟随请使用 /unfollow。"
                        .into(),
                    None,
                ));
            }
            Ok(r) => Some(r),
            Err(msg) => {
                return Ok((
                    format!("{msg}\n示例：/wratio {typed} 10% 或 /wratio {typed} default"),
                    None,
                ));
            }
        }
    };
    let eff_mode = match parts.get(2).map(|s| s.trim().to_ascii_lowercase()) {
        None => "next_trade",
        Some(m) if matches!(m.as_str(), "next" | "next_trade" | "下一笔") => "next_trade",
        Some(m)
            if matches!(
                m.as_str(),
                "now" | "reevaluate" | "reevaluate_now" | "重评" | "立即重评"
            ) =>
        {
            "reevaluate_now"
        }
        Some(other) => {
            return Ok((
                format!(
                    "无法识别生效时机参数：{other}。可省略（默认下一笔合格交易），或填 reevaluate（仅重新评估快照，不自动买卖）。"
                ),
                None,
            ));
        }
    };
    let pv = match risk::preview_wallet_ratio_change(c, cfg, &addr, next_ratio, eff_mode, time) {
        Ok(v) => v,
        Err(e) => match e.downcast_ref::<Refused>() {
            Some(why) => return Ok((format!("不能修改：{}", why.0), None)),
            None => return Err(e),
        },
    };
    if pv["unchanged"].as_bool() == Some(true) && eff_mode != "reevaluate_now" {
        return Ok((
            format!(
                "没有改动：{} 当前已是 {}。",
                pv["name"].as_str().unwrap_or(&addr),
                pv["old_ratio_cn"].as_str().unwrap_or("—")
            ),
            None,
        ));
    }
    let mut text = format!(
        "请核对单钱包跟单比例修改：\n\
         钱包：{}（{}）\n\
         跟单比例：{} → {}\n\
         计算口径：{}\n\
         生效时机：{}",
        pv["name"].as_str().unwrap_or(&addr),
        pv["eip55"].as_str().unwrap_or(&addr),
        pv["old_ratio_cn"].as_str().unwrap_or("—"),
        pv["new_ratio_cn"].as_str().unwrap_or("—"),
        pv["sizing_mode_cn"].as_str().unwrap_or("—"),
        pv["effective_mode_cn"].as_str().unwrap_or("下一笔合格交易"),
    );
    if let Some(arr) = pv["positions"].as_array()
        && !arr.is_empty()
    {
        text.push_str(&format!(
            "\n当前活跃持仓：目标净持仓 {} 份 · 我方当前 {} 份\n\
             理论理想持仓：{} → {} 份（差额 {} 份，估算新增资金 {} U）",
            pv["total_target_qty"].as_str().unwrap_or("0"),
            pv["total_our_qty"].as_str().unwrap_or("0"),
            pv["total_old_desired_qty"].as_str().unwrap_or("0"),
            pv["total_new_desired_qty"].as_str().unwrap_or("0"),
            pv["total_possible_delta_shares"].as_str().unwrap_or("0"),
            pv["est_added_cash"].as_str().unwrap_or("0"),
        ));
    }
    if pv["has_unresolved_orders"].as_bool() == Some(true) {
        text.push_str(&format!(
            "\n⚠️ 在途订单：待确认 {} 笔 · 状态未知 {} 笔（不会撤改已有订单）",
            pv["pending_orders_count"].as_u64().unwrap_or(0),
            pv["unknown_orders_count"].as_u64().unwrap_or(0),
        ));
    }
    if let Some(warns) = pv["risk_warnings"].as_array() {
        for w_item in warns {
            if let Some(s) = w_item.as_str() {
                text.push_str(&format!("\n注意：{s}"));
            }
        }
    }
    text.push_str(&twin);
    text.push_str(&format!(
        "\n\n60 秒内点“{WALLET_RATIO_CONFIRM_BUTTON} #{code}”保存（绝不自动买卖已有持仓），点“取消”放弃。"
    ));
    let plan = json!({
        "wallet": addr,
        "next_ratio": next_ratio,
        "effective_mode": eff_mode,
        "revision": pv["revision"].as_str().unwrap_or(""),
    });
    Ok((text, Some(plan)))
}

fn preview_fixed(
    c: &Connection,
    cfg: &Config,
    arg: &str,
    code: i64,
) -> Result<(String, Option<(Risk, Risk)>)> {
    let parts: Vec<&str> = arg.split_whitespace().collect();
    let current = Risk::load(c, cfg)?;
    if parts.is_empty() {
        return Ok((
            format!(
                "设置每单固定金额\n当前：{}（单笔上限 {} U）\n\n用法：\n\
• /fixed 20 — 切回每单固定 20 U（需不超过单笔上限）\n\
• /fixed 20 50 — 每单固定 20 U，同时设单笔上限为 50 U",
                if current.ratio > ZERO {
                    format!("按比例 × {}", risk::format_pct(current.ratio))
                } else {
                    format!("每单固定 {} U", short(current.fixed.min(current.max_order)))
                },
                short(current.max_order)
            ),
            None,
        ));
    }
    if parts.len() > 2 {
        return Ok((
            "参数太多。用法：/fixed 20（或 /fixed 20 50 同时设置单笔上限）".into(),
            None,
        ));
    }
    let Some(fixed) = parse_usdt(parts[0]) else {
        return Ok((
            format!("金额格式不对：{}，请填正数（如 20）", parts[0]),
            None,
        ));
    };
    let mut next = current.clone();
    next.ratio = ZERO;
    if next.sizing_mode == risk::SizingMode::TargetNetPosition {
        next.sizing_mode = risk::SizingMode::TargetCash;
    }
    next.fixed = fixed;
    if let Some(cap_str) = parts.get(1) {
        let Some(cap) = parse_usdt(cap_str) else {
            return Ok((
                format!("单笔上限格式不对：{cap_str}，请填正数（如 50）"),
                None,
            ));
        };
        next.max_order = cap;
    } else if fixed > next.max_order {
        return Ok((
            format!(
                "不能保存：每单金额 {} U 超过当前单笔上限 {} U。如需一起调高单笔上限，请发送：/fixed {} {}",
                short(fixed),
                short(next.max_order),
                short(fixed),
                short(fixed)
            ),
            None,
        ));
    }
    preview_risk_change(c, cfg, "修改每单固定金额", next, None, code)
}

fn preview_instant(
    c: &Connection,
    cfg: &Config,
    arg: &str,
    code: i64,
) -> Result<(String, Option<(Risk, Risk)>)> {
    let current = Risk::load(c, cfg)?;
    let eff_trigger = current.effective_trigger(cfg);
    let eff_window_s = current.effective_window_ms(cfg) / 1000;
    let target = match arg.trim().to_ascii_lowercase().as_str() {
        "" => !current.instant_follow,
        "on" | "1" | "true" | "open" | "开" | "开启" => true,
        "off" | "0" | "false" | "close" | "关" | "关闭" => false,
        other => {
            return Ok((
                format!(
                    "无法识别：{other}\n用法：/instant on（开启即时跟单）或 /instant off（关闭，恢复 {eff_window_s} 秒满 {} U 门槛），直接发 /instant 可一键切换。",
                    short(eff_trigger)
                ),
                None,
            ));
        }
    };
    if target == current.instant_follow {
        let msg = if current.instant_follow {
            "即时跟单已经是开启状态（跳过金额门槛，仍受同向确认与风控限制）。如需恢复门槛模式，请发 /instant off。"
                .into()
        } else {
            format!(
                "即时跟单已经是关闭状态（当前为 {eff_window_s} 秒内主动买入满 {} U 才跟）。如需开启，请发 /instant on。",
                short(eff_trigger)
            )
        };
        return Ok((msg, None));
    }
    let mut next = current.clone();
    next.instant_follow = target;
    let eff_confirmations = current.effective_confirmations(cfg);
    let conf_clause = if eff_confirmations > 1 {
        format!("{eff_confirmations} 个账号同向确认、")
    } else {
        String::new()
    };
    let extra = if target {
        format!(
            "开启后：目标钱包主动买入不再要求 {eff_window_s} 秒内买满 {} U。\n（{conf_clause}被动挂单过滤、单笔/单场/日亏损上限、最高买价和同场去重等风控仍保持生效）",
            short(eff_trigger)
        )
    } else {
        format!(
            "关闭后：恢复按时间窗口与金额门槛触发（{eff_window_s} 秒内主动买入累计满 {} U 才跟单）。",
            short(eff_trigger)
        )
    };
    let title = if target {
        "开启即时跟单"
    } else {
        "关闭即时跟单"
    };
    preview_risk_change(c, cfg, title, next, Some(extra), code)
}

fn preview_mode(
    c: &Connection,
    cfg: &Config,
    arg: &str,
    code: i64,
) -> Result<(String, Option<(Risk, Risk)>)> {
    let current = Risk::load(c, cfg)?;
    let parts: Vec<&str> = arg.split_whitespace().collect();
    if parts.is_empty() {
        let eff_conf = current.effective_confirmations(cfg);
        let cur = match current.copy_mode {
            risk::CopyMode::Quorum => {
                format!("{}（需 {eff_conf} 个钱包同向）", current.copy_mode.cn())
            }
            _ => current.copy_mode.cn().to_owned(),
        };
        return Ok((
            format!(
                "当前跟单模式：{cur}\n\
可选模式：\n\
• /mode single — 单地址先到先跟（默认：同一市场只跟第一个满足条件的钱包）\n\
• /mode independent — 多地址独立跟单（每个钱包独立建仓、跟卖、反手与计盈亏，共用总余额与全局总上限，反向持仓仅提醒不干预）\n\
• /mode quorum 2 — 多钱包同向确认（至少 2–{} 个不同钱包买同一方向才开仓）",
                risk::MOST_CONFIRMATIONS
            ),
            None,
        ));
    }
    if parts.len() > 2 {
        return Ok((
            "参数太多。用法：/mode single | /mode independent | /mode quorum [2-10]".into(),
            None,
        ));
    }
    let mode = if parts[0].eq_ignore_ascii_case("toggle_independent") {
        if current.copy_mode == risk::CopyMode::Independent {
            risk::CopyMode::SingleLeader
        } else {
            risk::CopyMode::Independent
        }
    } else {
        let Some(mode) = risk::CopyMode::parse(parts[0]) else {
            return Ok((
                format!(
                    "未识别的模式：{}。可选：single（单地址）、independent（多地址独立）、quorum（多钱包同向确认）。",
                    parts[0]
                ),
                None,
            ));
        };
        mode
    };
    let mut next = current.clone();
    next.copy_mode = mode;
    let extra = match mode {
        risk::CopyMode::SingleLeader => {
            if parts.len() > 1 {
                return Ok(("single 模式不接受额外参数，请发 /mode single".into(), None));
            }
            next.confirmations = Some(1);
            "切换后：同一市场只跟随第一个满足条件的钱包，其他钱包的同场信号将被跳过（已有未平独立仓位仍可正常跟卖与结算）。".to_owned()
        }
        risk::CopyMode::Independent => {
            if parts.len() > 1 {
                return Ok((
                    "independent 模式不接受额外参数，请发 /mode independent".into(),
                    None,
                ));
            }
            next.confirmations = None;
            "切换后：每个跟单钱包拥有独立策略仓位、独立跟卖/反手、独立盈亏统计与单钱包风控；同时仍共用钱包可用余额、全局单场累计上限、全局同时持仓市场数和全局日亏损上限。\n同场出现相反方向持仓时将发送“反向持仓提醒”（仅提醒，不干预各钱包执行）。".to_owned()
        }
        risk::CopyMode::Quorum => {
            let n = if let Some(raw) = parts.get(1) {
                match raw.parse::<usize>() {
                    Ok(v) if (2..=risk::MOST_CONFIRMATIONS).contains(&v) => v,
                    _ => {
                        return Ok((
                            format!(
                                "同向确认数量必须是 2 到 {} 之间的整数（例如 /mode quorum 2）",
                                risk::MOST_CONFIRMATIONS
                            ),
                            None,
                        ));
                    }
                }
            } else {
                cfg.confirmations.max(2)
            };
            next.confirmations = Some(n);
            format!(
                "切换后：同一市场需要至少 {n} 个不同跟单钱包在同一方向买入才开仓；两钱包方向相反时不自动开仓。"
            )
        }
    };
    preview_risk_change(c, cfg, "切换跟单模式", next, Some(extra), code)
}

fn preview_cap(
    c: &Connection,
    cfg: &Config,
    arg: &str,
    code: i64,
) -> Result<(String, Option<(Risk, Risk)>)> {
    let current = Risk::load(c, cfg)?;
    let trimmed = arg.trim();
    if trimmed.is_empty() {
        let cur = if current.max_balance_pct > ZERO {
            format!(
                "当前：单笔不超过可用余额 {}",
                risk::format_pct(current.max_balance_pct)
            )
        } else {
            "当前：关闭（仅按单笔上限约束）".into()
        };
        return Ok((
            format!("{cur}\n用法：/cap 10%（单笔最多用余额 10%）或 /cap off（关闭）"),
            None,
        ));
    }
    let mut next = current.clone();
    let lower = trimmed.to_ascii_lowercase();
    if matches!(lower.as_str(), "0" | "0%" | "off" | "关" | "关闭") {
        next.max_balance_pct = ZERO;
    } else {
        match parse_ratio(trimmed) {
            Ok(r) if r > ZERO => next.max_balance_pct = r,
            Ok(_) => next.max_balance_pct = ZERO,
            Err(msg) => return Ok((msg, None)),
        }
    }
    preview_risk_change(c, cfg, "修改单笔余额占比上限", next, None, code)
}

/// Reads the chase the way the pages show it, as a price: `0.05` or `+0.05`. A percentage and
/// a number of cents are what it is easily taken for, so those are told what to send.
fn parse_chase(raw: &str) -> std::result::Result<Amount, String> {
    let s = raw.trim();
    if matches!(s.to_ascii_lowercase().as_str(), "off" | "关" | "关闭") {
        return Err(
            "固定追价没有“关”，最小是 0，也就是不比对方均价贵（发 /chase 0）。要关的是相对追价上限，就发 /chasepct off"
                .into(),
        );
    }
    if s.ends_with(['%', '％']) {
        return Err(format!(
            "固定追价填价格，不填百分比：最多比对方均价贵 0.05，就发 /chase 0.05。要按百分比限制，发 /chasepct {s}"
        ));
    }
    let number = s
        .trim_start_matches(['+', '＋'])
        .parse::<Amount>()
        .map_err(|_| format!("追价的格式不对：{s}。请填价格，如 /chase 0.05"))?;
    if number >= ONE {
        return Err("固定追价是每份最多贵多少，必须小于 1：最多贵 0.2，就发 /chase 0.2".into());
    }
    Ok(number)
}

fn preview_chase(
    c: &Connection,
    cfg: &Config,
    arg: &str,
    code: i64,
) -> Result<(String, Option<(Risk, Risk)>)> {
    let current = Risk::load(c, cfg)?;
    if arg.trim().is_empty() {
        let chase = crate::check::price(current.fixed_chase(cfg));
        let mut reply = format!("当前：最多比对方均价贵 {chase}");
        if current.max_chase_pct > ZERO {
            reply.push_str(&format!(
                "，并且不超过均价的 +{}（相对追价上限，/chasepct）",
                risk::format_pct(current.max_chase_pct)
            ));
        }
        reply.push_str(&format!(
            "；最高买价 {}\n{}\n用法：/chase 0.05（填价格，不是百分比；0 就是不比对方贵）",
            crate::check::price(current.effective_max_price(cfg)),
            current.chase_examples(cfg)?
        ));
        return Ok((reply, None));
    }
    let mut next = current.clone();
    match parse_chase(arg) {
        Ok(chase) => next.chase = Some(chase),
        Err(msg) => return Ok((msg, None)),
    }
    preview_risk_change(c, cfg, "修改固定追价", next, None, code)
}

fn preview_chase_pct(
    c: &Connection,
    cfg: &Config,
    arg: &str,
    code: i64,
) -> Result<(String, Option<(Risk, Risk)>)> {
    let current = Risk::load(c, cfg)?;
    let trimmed = arg.trim();
    if trimmed.is_empty() {
        let cur = if current.max_chase_pct > ZERO {
            format!(
                "当前：不超过目标均价 +{}",
                risk::format_pct(current.max_chase_pct)
            )
        } else {
            "当前：关闭（仅用固定追价）".into()
        };
        return Ok((
            format!("{cur}\n用法：/chasepct 20%（低价档最多追价 +20%）或 /chasepct off（关闭）"),
            None,
        ));
    }
    let mut next = current.clone();
    let lower = trimmed.to_ascii_lowercase();
    if matches!(lower.as_str(), "0" | "0%" | "off" | "关" | "关闭") {
        next.max_chase_pct = ZERO;
    } else {
        match parse_ratio(trimmed) {
            Ok(r) if r > ZERO => next.max_chase_pct = r,
            Ok(_) => next.max_chase_pct = ZERO,
            Err(msg) => return Ok((msg, None)),
        }
    }
    preview_risk_change(c, cfg, "修改相对追价上限", next, None, code)
}

fn preview_shrink(
    c: &Connection,
    cfg: &Config,
    arg: &str,
    code: i64,
) -> Result<(String, Option<(Risk, Risk)>)> {
    let current = Risk::load(c, cfg)?;
    let parts: Vec<&str> = arg.split_whitespace().collect();
    if parts.is_empty() {
        let cur = if current.dynamic_shrink {
            format!(
                "当前：开启（限价内至少凑齐 {} 才缩单一次买入）",
                risk::format_pct(current.effective_min_fill_ratio())
            )
        } else {
            "当前：关闭（必须全额凑齐预算）".into()
        };
        return Ok((
            format!(
                "{cur}\n用法：/shrink on [40%]（开启，最低比例 10%–100%，默认 95%）或 /shrink off（关闭）"
            ),
            None,
        ));
    }
    let mut next = current.clone();
    match parts[0].to_ascii_lowercase().as_str() {
        "off" | "0" | "false" | "关" | "关闭" => {
            next.dynamic_shrink = false;
            next.min_fill_ratio = ZERO;
        }
        "on" | "1" | "true" | "开" | "开启" => {
            next.dynamic_shrink = true;
            if let Some(r_str) = parts.get(1) {
                match parse_ratio(r_str) {
                    Ok(r) if r == ZERO => {
                        return Ok(("最低凑齐比例必须在 10%–100% 之间，不能填 0%".into(), None));
                    }
                    Ok(r) => next.min_fill_ratio = r,
                    Err(msg) => return Ok((msg, None)),
                }
            }
        }
        other => {
            return Ok((
                format!("无法识别：{other}\n用法：/shrink on 40% 或 /shrink off"),
                None,
            ));
        }
    }
    preview_risk_change(c, cfg, "修改动态缩单", next, None, code)
}

fn preview_wait(
    c: &Connection,
    cfg: &Config,
    arg: &str,
    code: i64,
) -> Result<(String, Option<(Risk, Risk)>)> {
    let current = Risk::load(c, cfg)?;
    let trimmed = arg.trim();
    if trimmed.is_empty() {
        let cur = if current.limit_wait_ms > 0 {
            format!("当前：开启（最长等 {} 毫秒）", current.limit_wait_ms)
        } else {
            "当前：关闭（立即判定）".into()
        };
        return Ok((
            format!("{cur}\n用法：/wait 250（建议 100–500 ms，最大 2000）或 /wait off（关闭）"),
            None,
        ));
    }
    let mut next = current.clone();
    let lower = trimmed.to_ascii_lowercase();
    if matches!(lower.as_str(), "0" | "off" | "关" | "关闭") {
        next.limit_wait_ms = 0;
    } else {
        let digits = lower.trim_end_matches("ms").trim();
        let Ok(ms) = digits.parse::<u32>() else {
            return Ok((
                format!("时长格式不对：{trimmed}，请填毫秒数（如 250）或 off"),
                None,
            ));
        };
        next.limit_wait_ms = ms;
    }
    preview_risk_change(c, cfg, "修改限价回落短等", next, None, code)
}

fn preview_add(
    c: &Connection,
    cfg: &Config,
    arg: &str,
    code: i64,
) -> Result<(String, Option<(Risk, Risk)>)> {
    let current = Risk::load(c, cfg)?;
    let trimmed = arg.trim();
    if trimmed.is_empty() {
        let cur = match current.add_limit(None) {
            risk::AddLimit::Disabled => "当前：禁止同向加仓（仅开一次，防止重复建仓）".to_owned(),
            risk::AddLimit::Max(n) => {
                format!("当前：允许同一钱包同方向连续加仓最多 {n} 次")
            }
            risk::AddLimit::Unlimited => {
                "当前：同向加仓不限次数（按目标净持仓连续加仓，仍受单笔/单场/余额/日亏上限约束）"
                    .to_owned()
            }
        };
        return Ok((
            format!(
                "{cur}{}\n用法：/add 2（允许连续加仓 1–{} 次，仍受单场/余额/日亏上限约束）、/add off（禁止加仓）或 /add on（不限次数，只有按净持仓跟单时能用）",
                current.unlimited_note(&risk::wallet_rules(c)?),
                risk::MOST_ADDS
            ),
            None,
        ));
    }
    // Following by net position has a switch of its own for adding, and takes 0 for no limit.
    // Both are set, so that the command does what it says however a wallet is followed.
    let mut next = current.clone();
    let lower = trimmed.to_ascii_lowercase();
    if matches!(lower.as_str(), "0" | "off" | "关" | "关闭" | "禁止") {
        next.max_adds = 0;
        next.net_continuous_add = false;
    } else if matches!(lower.as_str(), "on" | "开" | "开启" | "不限" | "不限次数") {
        next.max_adds = 0;
        next.net_continuous_add = true;
        if next.add_limit(None) != risk::AddLimit::Unlimited {
            return Ok((
                format!(
                    "只有按净持仓跟单时才能不限次数。现在请填次数，例如 /add 2（1–{} 次）。",
                    risk::MOST_ADDS
                ),
                None,
            ));
        }
    } else {
        let digits = lower.trim_end_matches('次').trim();
        let Ok(n) = digits.parse::<u32>() else {
            return Ok((
                format!(
                    "次数格式不对：{trimmed}，请填 0–{} 的整数、on 或 off",
                    risk::MOST_ADDS
                ),
                None,
            ));
        };
        // "0次" and "00" are no adds, as "0" is. With the switch left on, a count of 0 would
        // mean no limit at all to a wallet that is followed by net position.
        next.max_adds = n;
        next.net_continuous_add = n > 0;
    }
    preview_risk_change(c, cfg, "修改同向加仓上限", next, None, code)
}

fn preview_requote(
    c: &Connection,
    cfg: &Config,
    arg: &str,
    code: i64,
) -> Result<(String, Option<(Risk, Risk)>)> {
    let live = db::flag(c, "live")?;
    let current = Risk::load(c, cfg)?;
    let trimmed = arg.trim();
    if trimmed.is_empty() {
        let cur = if current.requote_on_zero_fill {
            if live {
                "当前：开启（实盘模式仅执行只读影子重报实验，记录若重报是否可成交，绝不自动提交实盘订单或占用资金）".into()
            } else {
                format!(
                    "当前：开启（模拟模式确认 FOK 零成交作废后按盘口安全重报最多 1 次；当前短等 {} ms）",
                    current.limit_wait_ms
                )
            }
        } else {
            "当前：关闭（订单零成交作废后不再自动补单）".into()
        };
        return Ok((
            format!("{cur}\n用法：/requote on（开启）或 /requote off（关闭）"),
            None,
        ));
    }
    let mut next = current.clone();
    let lower = trimmed.to_ascii_lowercase();
    match lower.as_str() {
        "on" | "1" | "true" | "开" | "开启" => next.requote_on_zero_fill = true,
        "off" | "0" | "false" | "关" | "关闭" => next.requote_on_zero_fill = false,
        other => {
            return Ok((
                format!("无法识别：{other}\n用法：/requote on 或 /requote off"),
                None,
            ));
        }
    }
    let note = if next.requote_on_zero_fill && live {
        Some(
            "说明：实盘模式下仅作为只读影子实验运行，绝不会自动发送真实重报订单或预占资金"
                .to_owned(),
        )
    } else if next.requote_on_zero_fill && next.limit_wait_ms == 0 {
        Some(
            "提示：当前限价短等已关闭，请同时发送 /wait 500 开启短等窗口，模拟重报才会生效"
                .to_owned(),
        )
    } else {
        None
    };
    preview_risk_change(c, cfg, "修改零成交作废安全重报", next, note, code)
}

fn preview_tickfix(
    c: &Connection,
    cfg: &Config,
    arg: &str,
    code: i64,
) -> Result<(String, Option<(Risk, Risk)>)> {
    let current = Risk::load(c, cfg)?;
    let trimmed = arg.trim();
    if trimmed.is_empty() {
        let cur = if current.exact_tick_recovery {
            "当前：开启（仅对单笔成交且可证明由 1-wei 整数截断导致的均价还原到精确档位；多笔混合成交与真实档间均价绝不上调）"
        } else {
            "当前：关闭（严格使用原始截断均价；若因 1-wei 精度卡在相邻档位，会在决策诊断中标出 PRICE_PRECISION_BOUNDARY）"
        };
        return Ok((
            format!("{cur}\n用法：/tickfix on（开启）或 /tickfix off（关闭）"),
            None,
        ));
    }
    let mut next = current.clone();
    let lower = trimmed.to_ascii_lowercase();
    match lower.as_str() {
        "on" | "1" | "true" | "开" | "开启" => next.exact_tick_recovery = true,
        "off" | "0" | "false" | "关" | "关闭" => next.exact_tick_recovery = false,
        other => {
            return Ok((
                format!("无法识别：{other}\n用法：/tickfix on 或 /tickfix off"),
                None,
            ));
        }
    }
    let note = next.exact_tick_recovery.then(|| {
        "说明：仅当目标单笔成交满足 cash == floor(qty * tick_price)（误差 ≤ 1 wei）时才还原，绝不放宽真实限价或对多笔混合成交向上取整".to_owned()
    });
    preview_risk_change(c, cfg, "修改单笔精确跳档还原", next, note, code)
}

fn preview_catchup(
    c: &Connection,
    cfg: &Config,
    arg: &str,
    code: i64,
) -> Result<(String, Option<(Risk, Risk)>)> {
    let current = Risk::load(c, cfg)?;
    let parts: Vec<&str> = arg.split_whitespace().collect();
    if parts.is_empty() {
        let cur = if current.catchup_enabled {
            format!(
                "当前：开启（有效期 {} 秒，单次补齐上限 {}）",
                crate::net_pos::effective_catchup_age_ms(&current) / 1000,
                if current.catchup_max_order > ZERO {
                    format!("{} U", short(current.catchup_max_order))
                } else {
                    "沿用单笔上限".to_owned()
                }
            )
        } else {
            "当前：关闭（漏买仅记录待补队列，不在下次买入时追加补齐）".to_owned()
        };
        return Ok((
            format!(
                "{cur}\n用法：\n\
• /catchup on — 开启漏单补齐（默认 30 秒，仅在下次合格买入信号时触发，绝不因盘口漂移或重启自动追买）\n\
• /catchup on 45 20 — 开启并设有效期 45 秒、单次补齐上限 20 U\n\
• /catchup off — 关闭漏单补齐"
            ),
            None,
        ));
    }
    if parts.len() > 3 {
        return Ok((
            "参数太多。用法：/catchup on|off [秒数] [上限U]".into(),
            None,
        ));
    }
    let mut next = current.clone();
    let lower = parts[0].to_ascii_lowercase();
    match lower.as_str() {
        "toggle" => {
            next.catchup_enabled = !current.catchup_enabled;
            if next.catchup_enabled && next.catchup_max_age_ms == 0 {
                next.catchup_max_age_ms = crate::net_pos::DEFAULT_CATCHUP_MAX_AGE_MS;
            }
        }
        "on" | "1" | "true" | "开" | "开启" => {
            next.catchup_enabled = true;
            if let Some(sec_raw) = parts.get(1) {
                let digits = sec_raw
                    .to_ascii_lowercase()
                    .trim_end_matches('s')
                    .trim_end_matches('秒')
                    .to_owned();
                let Ok(secs) = digits.parse::<u32>() else {
                    return Ok((
                        format!("有效期格式不对：{sec_raw}，请填 1–300 之间的秒数"),
                        None,
                    ));
                };
                if !(1..=300).contains(&secs) {
                    return Ok(("补齐有效期须在 1 至 300 秒之间".into(), None));
                }
                next.catchup_max_age_ms = secs.saturating_mul(1000);
            } else if next.catchup_max_age_ms == 0 {
                next.catchup_max_age_ms = crate::net_pos::DEFAULT_CATCHUP_MAX_AGE_MS;
            }
            if let Some(cap_raw) = parts.get(2) {
                let cap_lc = cap_raw.to_ascii_lowercase();
                if matches!(cap_lc.as_str(), "0" | "off" | "none") {
                    next.catchup_max_order = ZERO;
                } else {
                    let Some(cap) = parse_usdt(cap_raw) else {
                        return Ok((
                            format!("补齐上限格式不对：{cap_raw}，请填正数（如 20）或 0"),
                            None,
                        ));
                    };
                    next.catchup_max_order = cap;
                }
            }
        }
        "off" | "0" | "false" | "关" | "关闭" => {
            next.catchup_enabled = false;
        }
        other => {
            return Ok((
                format!("无法识别：{other}\n用法：/catchup on [秒数] [上限U] 或 /catchup off"),
                None,
            ));
        }
    }
    let note = if next.catchup_enabled {
        let price_hint = if next.catchup_use_current_limit {
            "当前已开「补齐按当前价」，将按当前波次追价上限补齐"
        } else {
            "当前按旧碎片历史限价补齐；若大户拉盘涨价被卡，可再开启「补齐按当前价」（/catchup_price on）"
        };
        Some(format!(
            "说明：补齐仅在目标产生下一次合格买入信号时触发，严格受有效期、最高买价、追价上限与单笔/单场/余额/日亏上限约束（{price_hint}）；目标减仓时按比例缩减待补额度，目标清仓或市场结算时自动清空"
        ))
    } else {
        None
    };
    preview_risk_change(c, cfg, "修改净持仓漏单补齐", next, note, code)
}

fn preview_catchup_price(
    c: &Connection,
    cfg: &Config,
    arg: &str,
    code: i64,
) -> Result<(String, Option<(Risk, Risk)>)> {
    let current = Risk::load(c, cfg)?;
    let target = match arg.trim().to_ascii_lowercase().as_str() {
        "" => !current.catchup_use_current_limit,
        "on" | "1" | "true" | "open" | "开" | "开启" => true,
        "off" | "0" | "false" | "close" | "关" | "关闭" => false,
        other => {
            return Ok((
                format!(
                    "无法识别：{other}\n用法：/catchup_price on（按当前波次追价上限补齐）或 /catchup_price off（严格按旧碎片历史限价），直接发 /catchup_price 可一键切换。"
                ),
                None,
            ));
        }
    };
    if target == current.catchup_use_current_limit {
        let msg = if current.catchup_use_current_limit {
            "「补齐按当前价」已经是开启状态。如需恢复按旧碎片历史限价，请发 /catchup_price off。"
        } else {
            "「补齐按当前价」已经是关闭状态（严格按旧碎片历史限价）。如需开启，请发 /catchup_price on。"
        };
        return Ok((msg.into(), None));
    }
    let mut next = current.clone();
    next.catchup_use_current_limit = target;
    let note = if target {
        let extra = if !next.catchup_enabled && !next.auto_sync_in_flight {
            "\n提示：当前「漏单补齐」和「确认后自动补单」均已关闭，开启其中至少一项后该选项才会生效。"
        } else {
            ""
        };
        format!(
            "开启后：漏单补齐与确认后自动补单不再被旧碎片历史限价卡死，改为按当前波次追价上限补齐（仍严格受最高买价、固定/相对追价上限、不拉高均价、单笔/单场/余额/日亏上限约束，绝不无限追价）。{extra}"
        )
    } else {
        "关闭后：恢复默认严格模式，仅当盘口卖价 ≤ 旧碎片记录的历史限价时才补齐。".to_owned()
    };
    let title = if target {
        "开启补齐按当前价"
    } else {
        "关闭补齐按当前价"
    };
    preview_risk_change(c, cfg, title, next, Some(note), code)
}

fn preview_autosync(
    c: &Connection,
    cfg: &Config,
    arg: &str,
    code: i64,
) -> Result<(String, Option<(Risk, Risk)>)> {
    let current = Risk::load(c, cfg)?;
    let target = match arg.trim().to_ascii_lowercase().as_str() {
        "" => !current.auto_sync_in_flight,
        "on" | "1" | "true" | "open" | "开" | "开启" => true,
        "off" | "0" | "false" | "close" | "关" | "关闭" => false,
        other => {
            return Ok((
                format!(
                    "无法识别：{other}\n用法：/autosync on（前笔确认后自动补齐在途漏单）或 /autosync off（关闭），直接发 /autosync 可一键切换。"
                ),
                None,
            ));
        }
    };
    if target == current.auto_sync_in_flight {
        let msg = if current.auto_sync_in_flight {
            "「确认后自动补单」已经是开启状态。如需关闭，请发 /autosync off。"
        } else {
            "「确认后自动补单」已经是关闭状态。如需开启，请发 /autosync on。"
        };
        return Ok((msg.into(), None));
    }
    let mut next = current.clone();
    next.auto_sync_in_flight = target;
    let note = if target {
        "开启后：在「按目标实时净持仓」模式下，当你的前笔买单确认完成后，若确认在途期间目标继续加仓被拦住，机器人会自动补齐该部分差额（15 秒内有效，单笔一次性补齐不循环，且若目标已卖出则自动取消）。只补本来就会跟的买入：跟单门槛、同向确认、被动买入和追价，补之前按当时的设置再核对一遍。".to_owned()
    } else {
        "关闭后：前笔买单确认完成后不再自动补齐在途期间漏掉的买单差额（若开启了「漏单补齐」，仍可在目标下次新买入时合并补齐）。".to_owned()
    };
    let title = if target {
        "开启确认后自动补单"
    } else {
        "关闭确认后自动补单"
    };
    preview_risk_change(c, cfg, title, next, Some(note), code)
}

fn preview_maker(
    c: &Connection,
    cfg: &Config,
    arg: &str,
    code: i64,
) -> Result<(String, Option<(Risk, Risk)>)> {
    let current = Risk::load(c, cfg)?;
    let target = match arg.trim().to_ascii_lowercase().as_str() {
        "" => !current.follow_maker_buys,
        "on" | "1" | "true" | "open" | "开" | "开启" => true,
        "off" | "0" | "false" | "close" | "关" | "关闭" => false,
        other => {
            return Ok((
                format!(
                    "无法识别：{other}\n用法：/maker on（跟被动挂单买入）或 /maker off（仅跟主动买入），直接发 /maker 可一键切换。"
                ),
                None,
            ));
        }
    };
    if target == current.follow_maker_buys {
        let msg = if current.follow_maker_buys {
            "「跟被动挂单」已经是开启状态（主动买与被动挂单成交均跟）。如需关闭，请发 /maker off。"
        } else {
            "「跟被动挂单」已经是关闭状态（仅跟目标主动买入）。如需开启，请发 /maker on。"
        };
        return Ok((msg.into(), None));
    }
    let mut next = current.clone();
    next.follow_maker_buys = target;
    let note = if target {
        "开启后：目标钱包挂出的限价买单被别人吃掉（被动挂单 / maker 成交）也会触发跟单买入（仍严格受最高买价、追价上限、目标双边持仓拦截、净持仓比例与单笔/单场/余额/日亏上限约束）。注意：目标低价挂单被砸穿时盘口可能正反向急跌，建议开启后观察复盘表现。".to_owned()
    } else {
        "关闭后：恢复默认模式，仅跟随目标钱包主动吃单买入（taker），被动挂单成交自动跳过。"
            .to_owned()
    };
    let title = if target {
        "开启跟被动挂单"
    } else {
        "关闭跟被动挂单"
    };
    preview_risk_change(c, cfg, title, next, Some(note), code)
}
/// `/ioc [on|off]`: the order type of a live buy, with what changes written out before the
/// button saves it.
fn preview_ioc(
    c: &Connection,
    cfg: &Config,
    arg: &str,
    code: i64,
) -> Result<(String, Option<(Risk, Risk)>)> {
    let current = Risk::load(c, cfg)?;
    let target = match arg.trim().to_ascii_lowercase().as_str() {
        "" => !current.ioc_buys,
        "on" | "1" | "true" | "open" | "开" | "开启" => true,
        "off" | "0" | "false" | "close" | "关" | "关闭" => false,
        other => {
            return Ok((
                format!(
                    "无法识别：{other}\n用法：/ioc on（实盘买单能成交多少算多少）或 /ioc off（整单成交或整单取消），直接发 /ioc 可一键切换。"
                ),
                None,
            ));
        }
    };
    if target == current.ioc_buys {
        let msg = if current.ioc_buys {
            "实盘买单已经是 IOC（能成交多少算多少，剩下的取消）。要改回整单成交或整单取消，请发 /ioc off。"
        } else {
            "实盘买单已经是 FOK（不能全部成交就整单取消，默认）。要改成能成交多少算多少，请发 /ioc on。"
        };
        return Ok((msg.into(), None));
    }
    let mut next = current.clone();
    next.ioc_buys = target;
    let note = if target {
        "开启后：实盘买单发出去时，限价以内的卖盘已经被别人吃掉一部分，就买到剩下的那部分，其余取消；现在是整单作废、一份也买不到。\n\
不变的：每一份的成交价仍不超过这一单签名的限价，花的钱不超过这一单的金额；卖单仍是整单成交或整单取消。\n\
要知道的：会出现比计划小的仓位，小到卖不掉的会一直持有到结算。没买到的部分不会自己补上，只有在“按目标实时净持仓比例”模式下开着漏单补齐（/catchup）时，才在有效期内按原限价随对方下一笔买入补。买到一部分后，同一场之后的买入算同向加仓，受加仓设置限制。部分成交是正常结果，不再因此暂停开仓。只影响之后新下的买单，模拟盘不受影响。"
            .to_owned()
    } else {
        "关闭后：实盘买单恢复默认的 FOK，不能全部成交就整单取消；已经发出的订单不受影响。部分成交重新按异常处理，会暂停开仓等人核对。"
            .to_owned()
    };
    let title = if target {
        "实盘买单改用 IOC（可部分成交）"
    } else {
        "实盘买单改回 FOK（整单成交或取消）"
    };
    preview_risk_change(c, cfg, title, next, Some(note), code)
}
/// `/final [on|off]`: whether a block that the chain has made final counts sooner for the
/// bot's own orders and wallet, with what changes written out before the button saves it.
fn preview_final(
    c: &Connection,
    cfg: &Config,
    arg: &str,
    code: i64,
) -> Result<(String, Option<(Risk, Risk)>)> {
    let current = Risk::load(c, cfg)?;
    let target = match arg.trim().to_ascii_lowercase().as_str() {
        "" => !current.final_sooner,
        "on" | "1" | "true" | "open" | "开" | "开启" => true,
        "off" | "0" | "false" | "close" | "关" | "关闭" => false,
        other => {
            return Ok((
                format!(
                    "无法识别：{other}\n用法：/final on（自己订单和钱包核对按链上最终确认算）或 /final off（按固定的确认区块数），直接发 /final 可一键切换。"
                ),
                None,
            ));
        }
    };
    let (blocks, least) = (cfg.blocks, risk::FINAL_DEPTH);
    if target == current.final_sooner {
        let msg = if current.final_sooner {
            "自己订单和执行钱包的核对已经按链上最终确认算。要改回固定的确认区块数，请发 /final off。"
        } else {
            "自己订单和执行钱包的核对已经按固定的确认区块数算（默认）。要改成按链上最终确认算，请发 /final on。"
        };
        return Ok((msg.into(), None));
    }
    if target && blocks <= least {
        let msg = format!(
            "现在的确认区块数已经是 {blocks} 个，按链上最终确认也不会更早（最少也要低于最新区块 {least} 个），不用打开。"
        );
        return Ok((msg, None));
    }
    let mut next = current.clone();
    next.final_sooner = target;
    let note = if target {
        format!(
            "开启后：自己订单的结果和执行钱包的核对，改按节点报告的“已最终确认”区块算，并且至少低于最新区块 {least} 个；现在是固定等 {blocks} 个区块。通常早 1 个区块知道上一笔买单的结果，下一笔买单也就能早这么多发出。\n\
不变的：跟单对象的成交记录、余额与资金监控、启动前检查仍按固定的 {blocks} 个确认区块。节点不报告最终确认、报告的区块不够新，或者节点正在限流时，照旧按 {blocks} 个区块算。\n\
要知道的：只在订单刚发出、或成交后等钱包核对的时候，每次核对多问节点 1 次，平时不多问，节点限流期间也不问。最坏的情况是节点把还没有最终确认的区块报成已最终确认，这时相当于只等 {least} 个区块，也就是实盘本来允许的最低确认数。模拟盘不受影响。"
        )
    } else {
        format!(
            "关闭后：自己订单的结果和执行钱包的核对恢复按固定的 {blocks} 个确认区块算，不再多问节点；已经确认的结果不受影响。"
        )
    };
    let title = if target {
        "开启确认加快（按链上最终确认）"
    } else {
        "关闭确认加快（按固定确认区块数）"
    };
    preview_risk_change(c, cfg, title, next, Some(note), code)
}
/// What `on`, `off` and the words that mean the same say. `None` for anything else.
fn on_or_off(arg: &str) -> Option<bool> {
    match arg.trim().to_ascii_lowercase().as_str() {
        "on" | "1" | "true" | "open" | "开" | "开启" => Some(true),
        "off" | "0" | "false" | "close" | "关" | "关闭" => Some(false),
        _ => None,
    }
}
/// `/ahead on|off`: whether the settlements that nodes push ahead of the chain are
/// recorded, with what that costs written out before the button saves it.
fn preview_ahead(
    c: &Connection,
    cfg: &Config,
    arg: &str,
    code: i64,
) -> Result<(String, Option<(Risk, Risk)>)> {
    let current = Risk::load(c, cfg)?;
    let Some(target) = on_or_off(arg) else {
        let usage = "用法：/ahead on 打开记录，/ahead off 关掉，/ahead 看今天的记录。";
        return Ok((usage.into(), None));
    };
    let nodes = crate::ahead::nodes(c)?;
    if target && nodes.is_empty() {
        return Ok((
            no_ahead_nodes(current.ahead_watch || current.ahead_buys),
            None,
        ));
    }
    // The buying needs the watch: turning the watch off turns both off.
    let on = current.ahead_watch || current.ahead_buys;
    if target == on && (target || !current.ahead_watch) {
        let msg = if target {
            "提前看已经开着。发 /ahead 看记录，/ahead off 关掉。"
        } else {
            "提前看已经关着（默认）。发 /ahead on 打开。"
        };
        return Ok((msg.into(), None));
    }
    let mut next = current.clone();
    next.ahead_watch = target;
    if !target {
        next.ahead_buys = false;
    }
    let days = crate::ahead::KEPT_DAYS;
    let note = if target {
        format!(
            "开启后：机器人连到专门为它配置的节点（AHEAD_WSS：{}），请节点把它收到的待打包交易推过来，从里面认出平台的结算交易，记下跟单对象的每笔成交提前多久能看到、那时的盘口和机器人收到成交时差多少。发 /ahead 看结果。\n\
不变的：只记录，不下单，不改变任何一笔跟单；跟单的判断、下单和风控和现在完全一样。记录用自己的连接，它出错只影响记录本身；BSC_WSS 里的节点不会被用来做这件事。\n\
要知道的：{} 不是每个节点都推送，/ahead 里能看到每个节点的情况。记录保留 {days} 天。",
            nodes.join("、"),
            crate::ahead::COSTS
        )
    } else {
        format!(
            "关闭后：断开记录用的连接，不再接收待打包交易。已有的记录保留到满 {days} 天，发 /ahead 仍然能看。{}",
            match current.ahead_buys {
                true => format!("\n{}", ahead_orders_left(c)?),
                false => String::new(),
            }
        )
    };
    let title = match (target, current.ahead_buys) {
        (true, _) => "开启提前看（只记录，不下单）",
        (false, true) => "关闭提前看和提前下单",
        (false, false) => "关闭提前看",
    };
    preview_risk_change(c, cfg, title, next, Some(note), code)
}
/// Why neither the watch nor the buying on it can be turned on. `on`: one is already.
fn no_ahead_nodes(on: bool) -> String {
    match on {
        true => format!("开关已经开着，但{}。", crate::ahead::UNSET),
        false => format!(
            "不能打开：{}，之后再来打开。\n{}",
            crate::ahead::UNSET,
            crate::ahead::COSTS
        ),
    }
}
/// What becomes of the orders that were made ahead of the chain and have no result when
/// that is turned off.
fn ahead_orders_left(c: &Connection) -> Result<String> {
    if !db::flag(c, "live")? {
        return Ok("已经下的模拟单照常出结果。".to_owned());
    }
    let now = match crate::ahead::open_orders(c)? {
        (0, 0) => "现在没有这样的单。".to_owned(),
        (unsent, sent) => {
            format!("现在还没发出的 {unsent} 笔，已经发出、在等结果的 {sent} 笔。")
        }
    };
    Ok(format!(
        "已经判断好、还没发给平台的提前单会作废，不花钱；已经发给平台的收不回来，照常等结果、记账。{now}"
    ))
}
/// `/aheadbuy on|off`: whether a buy of a followed account that a node pushes ahead of the
/// chain is bought with at once, with what that risks written out before the button saves it.
fn preview_aheadbuy(
    c: &Connection,
    cfg: &Config,
    arg: &str,
    code: i64,
) -> Result<(String, Option<(Risk, Risk)>)> {
    let current = Risk::load(c, cfg)?;
    let target = match arg.trim() {
        "" => !current.ahead_buys,
        arg => match on_or_off(arg) {
            Some(target) => target,
            None => {
                let usage = "用法：/aheadbuy on 打开提前下单，/aheadbuy off 关掉；下了几笔、没下的原因发 /ahead 看。";
                return Ok((usage.into(), None));
            }
        },
    };
    let nodes = crate::ahead::nodes(c)?;
    if target && nodes.is_empty() {
        return Ok((no_ahead_nodes(current.ahead_buys), None));
    }
    if target == current.ahead_buys {
        let msg = if target {
            "提前下单已经开着。发 /ahead 看下了几笔，/aheadbuy off 关掉。"
        } else {
            "提前下单已经关着（默认）。发 /aheadbuy on 打开。"
        };
        return Ok((msg.into(), None));
    }
    let mut next = current.clone();
    next.ahead_buys = target;
    let note = if target {
        // The buying needs the watch, and the record is where its results are read.
        next.ahead_watch = true;
        let rules = risk::wallet_rules(c)?;
        let by_share = crate::net_pos::is_net_position_mode(&current, None).is_some()
            || rules
                .values()
                .any(|rule| crate::net_pos::is_net_position_mode(&current, Some(rule)).is_some());
        let mut lacks = vec![];
        if !current.instant_follow {
            lacks.push("即时跟单没开（发 /instant on）");
        }
        if current.effective_confirmations(cfg) > 1 {
            lacks.push("现在要多个账号同向确认才跟");
        }
        if !by_share {
            lacks.push("没有按净持仓比例跟的账号（发 /ratio 5% 这样设置）");
        }
        let now = match lacks.is_empty() {
            true => "现在的设置满足这些条件。".to_owned(),
            false => format!(
                "现在的设置下它不会下单：{}。可以先打开，条件满足后自动生效。",
                lacks.join("；")
            ),
        };
        let most = crate::ahead::UNSETTLED_MOST;
        format!(
            "开启后：节点提前推送了平台的结算交易、里面有跟单对象的买入时，不等这笔成交上链就按它下单，用的规则和限额与正常跟单完全一样（比例、单笔上限、每场上限、追价、最高买价、临近收盘等）。在我的抓包里，推送比成交日志早约 0.4 秒（中位数），你的服务器上早多少发 /ahead 看。\n\
只在这些条件下才下单：这个账号按净持仓比例跟；开着即时跟单；不需要多个账号同向确认；是平台的老合约市场；当时没有别的订单在等结果。{now}\n\
不变的：卖出仍然等成交上链才跟；等这笔成交真的上链时不会再买一次，只按比例补还差的份额；其他风控都不变。同时会打开“提前看”，用的是专门为它配置的节点（AHEAD_WSS：{}），不用 BSC_WSS 里的。{}\n\
要知道的风险：依据的是还没上链的交易，它可能最后没有上链，那时我们已经买了而对方并没有买，已买的不会自动卖出。跟单对象也可以故意让这类交易失败来诱导跟单。机器人只认平台自己的发送地址并在本地验证交易签名（实盘）；上一笔提前下的单还没见到对方的成交上链时，不再提前下第二笔，所以一次最多错一笔；当天有 {most} 笔这样没上链的就自动关掉这个开关并提醒你。提前下的单占着“在途订单”的位置，它没成交的话，真正上链的那笔只能之后补。这个功能没有在真实平台上试过。",
            nodes.join("、"),
            crate::ahead::COSTS
        )
    } else {
        format!(
            "关闭后：恢复等成交上链再下单。{}“提前看”的记录不受影响，要一起关掉请发 /ahead off。",
            ahead_orders_left(c)?
        )
    };
    let title = if target {
        "开启提前下单（对方的买入没上链就跟）"
    } else {
        "关闭提前下单"
    };
    preview_risk_change(c, cfg, title, next, Some(note), code)
}
/// The reply to addresses sent after /follow, /watch or /unfollow, and what its button saves:
/// nothing when there is nothing to save or when the confirmation text would be truncated.
/// The message has the number `code` and came at `time`. A ratio written after an address
/// to follow, as in `地址 备注 5%`, is saved with the list as that wallet's own.
fn checked(
    c: &Connection,
    cfg: &Config,
    w: &Watchlist,
    mode: Mode,
    text: &str,
    (code, time): (i64, i64),
) -> Result<(String, Option<Value>)> {
    // Only following takes a ratio: an account that is only watched buys nothing.
    let (body, ratios) = if mode == Mode::Follow {
        match split_ratios(addresses(text)) {
            Ok(split) => split,
            Err(why) => return Ok((format!("{why}\n没有保存任何改动。"), None)),
        }
    } else {
        (addresses(text).to_owned(), vec![])
    };
    let (items, bad) = if mode.polymarket() {
        crate::poly::parse(&body, mode == Mode::Poly)
    } else {
        follow::parse(&body, mode == Mode::Follow)
    };
    if items.len() > mode.most() {
        return Ok((
            format!(
                "一次最多 {} 个地址，这次有 {} 个，请分几次发送。没有保存任何改动。",
                mode.most(),
                items.len()
            ),
            None,
        ));
    }
    let p = if mode.funding() {
        crate::monitor::funders_preview(c, cfg, w, &items, mode.removes())?
    } else if mode.polymarket() {
        crate::poly::preview(c, cfg, &items, mode.removes(), time)?
    } else {
        follow::preview(c, cfg, w, &items, mode.removes())?
    };
    let mut reply = format!("{}前的核对：", mode.title());
    for line in &p.lines {
        reply.push('\n');
        reply.push_str(line);
    }
    // The ratios of the addresses that can be saved, each told with what it does.
    let (mut own, mut ratio_revision) = (vec![], String::new());
    let mut problems = p.problems.clone();
    if !ratios.is_empty() {
        let able = follow::savable(c, cfg, w, &items)?;
        for (wallet, ratio) in &ratios {
            let Some(name) = able.get(wallet) else {
                continue;
            };
            match ratio_line(c, cfg, wallet, *ratio, name, time)? {
                Ok((line, revision)) => {
                    reply.push('\n');
                    reply.push_str(&line);
                    if let Some(revision) = revision {
                        own.push((wallet.clone(), *ratio));
                        ratio_revision = revision;
                    }
                }
                Err(why) => problems.push(why),
            }
        }
    }
    if mode == Mode::Follow {
        let unasked = |item: &&Item| !ratios.iter().any(|(wallet, _)| *wallet == item.address);
        for hint in items.iter().filter(unasked).filter_map(number_note_hint) {
            reply.push('\n');
            reply.push_str(&hint);
        }
    }
    if !bad.is_empty() {
        reply.push_str(&format!("\n不是完整的地址，已跳过：{}", bad.join("、")));
    }
    if !mode.polymarket() && crate::poly::has_link(text) {
        reply.push_str("\nPolymarket 的账号用 /poly 跟单，用 /polywatch 只观察。");
    }
    if !problems.is_empty() {
        reply.push_str(&format!("\n不能保存：{}", problems.join("；")));
        return Ok((reply, None));
    }
    if p.save.is_empty() && own.is_empty() {
        reply.push_str("\n没有需要保存的改动。");
        return Ok((reply, None));
    }
    if mode.funding() {
        reply.push_str(&format!("\n保存后盯 {} 个你添加的资金钱包", p.count));
    } else if mode.polymarket() {
        reply.push_str(&format!(
            "\n保存后跟单 {} 个 Poly 账号。{}",
            p.count,
            crate::poly::terms(
                cfg,
                db::flag(c, "live")?,
                mode == Mode::Poly,
                mode.removes()
            )
        ));
    } else {
        reply.push_str(&format!("\n保存后跟单 {} 个账号", p.count));
    }
    reply.push_str(match mode {
        Mode::Poly | Mode::PolyWatch | Mode::Unpoly => "",
        Mode::Follow if db::flag(c, "live")? => "，满足跟单条件时用执行钱包的真钱下单。",
        Mode::Follow => "。",
        Mode::Watch => "。只观察的账号不跟单，只提醒资金往来和余额。",
        Mode::Unfollow => "。取消跟单的账号不再开新仓，已有持仓仍跟随它减仓。",
        Mode::Fund => {
            "。从保存起，它给新地址转 Gas 或 USDT 会提醒，并继续盯收款地址；它转给已知账号也会提醒。之前的转账不补查。"
        }
        Mode::Unfund => "。因它而在复核的地址会一并移除。",
    });
    if mode == Mode::Fund {
        // What is found through the wallet is followed without asking where that is switched
        // on. The save is held to the switch as it is told here.
        reply.push_str(if follow::auto(c)? {
            "\n自动跟单开着：这样发现的新号核实后会自动加入跟单，因 Gas 关联的先按单笔 5 U。"
        } else {
            "\n自动跟单关着：这样发现的新号只提醒，不会自己跟单。"
        });
    }
    reply.push_str(&format!(
        "\n60 秒内点“{} #{code}”保存，点“取消”放弃。",
        mode.confirm_button()
    ));
    // Never let a user confirm addresses that Telegram would truncate off the message.
    if reply.encode_utf16().count() + CONFIRM_HEADER_MARGIN > MESSAGE_UNITS {
        return Ok((
            format!(
                "这次待核对的 {} 个地址清单超过 Telegram 单条消息上限，无法完整显示全部内容，因此没有进入确认，也没有保存任何改动。请分批发送（建议每次 20 个以内）。",
                items.len()
            ),
            None,
        ));
    }
    let plan = json!({
        "items": p.save,
        "revision": p.revision,
        "ratios": own,
        "ratio_revision": ratio_revision,
    });
    Ok((reply, Some(plan)))
}
/// The ratios written after addresses in a request to follow, as in `0x… 备注 5%`, taken out
/// of its text: the text without them, and the ratio asked for each address. A ratio belongs
/// to the one address on its line.
fn split_ratios(text: &str) -> std::result::Result<(String, Vec<(String, Amount)>), String> {
    let number = |n: &str| {
        n.chars().any(|ch| ch.is_ascii_digit())
            && n.chars().all(|ch| ch.is_ascii_digit() || ch == '.')
    };
    let percent = |word: &str| -> Option<String> {
        let n = word.strip_suffix('%').or_else(|| word.strip_suffix('％'));
        n.map(str::to_owned)
    };
    let is_ratio = |word: &str| percent(word).is_some_and(|n| number(&n));
    // With a sign in front it is a slip, and would else be kept as a note without a word.
    let unsigned = |n: &str| {
        n.strip_prefix(['-', '－', '−', '–', '—', '+', '＋'])
            .map(str::to_owned)
    };
    let is_signed = |word: &str| {
        let n = percent(word).and_then(|n| unsigned(&n));
        n.is_some_and(|n| number(&n))
    };
    let mut kept = String::new();
    let mut ratios: Vec<(String, Amount)> = vec![];
    for line in text.lines() {
        // The words as a change of the list reads them, with `5 %` read as `5%`.
        let mut words: Vec<String> = vec![];
        for word in line
            .split(|ch: char| ch.is_whitespace() || matches!(ch, ',' | '，' | ';' | '；'))
            .filter(|word| !word.is_empty())
        {
            match words.last_mut() {
                Some(last)
                    if matches!(word, "%" | "％")
                        && number(unsigned(last).as_deref().unwrap_or(last)) =>
                {
                    last.push('%');
                }
                _ => words.push(word.to_owned()),
            }
        }
        if let Some(word) = words.iter().find(|word| is_signed(word)) {
            return Err(format!("跟单比例不能带正负号：{word}。请写成百分比，如 5%"));
        }
        let asked: Vec<&String> = words.iter().filter(|word| is_ratio(word)).collect();
        if asked.is_empty() {
            kept.push_str(line);
            kept.push('\n');
            continue;
        }
        let shown = crate::units::clip(line.trim(), 64);
        if asked.len() > 1 {
            return Err(format!(
                "一行只能写一个比例，这一行写了 {} 个：{shown}",
                asked.len()
            ));
        }
        let ratio = parse_ratio(asked[0])?;
        if ratio == ZERO {
            return Err("跟单比例不能为 0。不想跟它，就不要加入跟单，或发 /watch 只观察。".into());
        }
        let found: Vec<String> = words
            .iter()
            .filter_map(|word| crate::units::extract_wallet_address(word))
            .collect();
        let [address] = found.as_slice() else {
            return Err(if found.is_empty() {
                format!("比例要和地址写在同一行，这一行没有完整的地址：{shown}")
            } else {
                format!(
                    "带比例的一行只能写一个地址，这一行有 {} 个。请一行一个地址，各写各的比例。",
                    found.len()
                )
            });
        };
        match ratios.iter().find(|(known, _)| known == address) {
            Some((_, other)) if *other != ratio => {
                return Err(format!("{address} 写了两个不同的比例，请只留一个。"));
            }
            Some(_) => {}
            None => ratios.push((address.clone(), ratio)),
        }
        let rest: Vec<&str> = words
            .iter()
            .filter(|word| !is_ratio(word))
            .map(String::as_str)
            .collect();
        kept.push_str(&rest.join(" "));
        kept.push('\n');
    }
    Ok((kept, ratios))
}
/// A note that is only a number, where a ratio may have been meant: `/follow 0x… 5` keeps
/// "5" as the note of the account, as it always did. The line says how a ratio is written.
fn number_note_hint(item: &Item) -> Option<String> {
    let note = item.name.trim();
    parse_ratio(&format!("{note}%"))
        .ok()
        .filter(|r| *r > ZERO)?;
    Some(format!(
        "注意：{} 后面的“{note}”被当作备注，不是跟单比例。要把它的比例设成 {note}%，请写成 {note}%。",
        item.address
    ))
}
/// What giving `wallet` its own ratio would do, for the check before a save: the line that
/// says it, and the revision it was worked out against where there is something to save.
/// A refusal comes back as its reason. `name` is the one the account has once it is saved.
fn ratio_line(
    c: &Connection,
    cfg: &Config,
    wallet: &str,
    ratio: Amount,
    name: &str,
    time: i64,
) -> Result<std::result::Result<(String, Option<String>), String>> {
    let pv =
        match risk::preview_wallet_ratio_change(c, cfg, wallet, Some(ratio), "next_trade", time) {
            Ok(pv) => pv,
            Err(e) => match e.downcast_ref::<Refused>() {
                Some(why) => return Ok(Err(format!("{wallet} 的比例不能设：{}", why.0))),
                None => return Err(e),
            },
        };
    let text = |key: &str| pv[key].as_str().unwrap_or("—").to_owned();
    let who = if name.is_empty() {
        text("name")
    } else {
        name.to_owned()
    };
    if pv["unchanged"].as_bool() == Some(true) {
        return Ok(Ok((
            format!("跟单比例（{who}）：已是 {}，没有改动", text("old_ratio_cn")),
            None,
        )));
    }
    let most = |key: &str| {
        serde_json::from_value::<Amount>(pv[key].clone()).map_or_else(|_| "—".to_owned(), short)
    };
    let mut line = format!(
        "跟单比例（{who}）：{} → {}，{}，单笔最多 {} U，单场最多 {} U",
        text("old_ratio_cn"),
        text("new_ratio_cn"),
        text("sizing_mode_cn"),
        most("max_order"),
        most("max_market"),
    );
    if pv["raised"].as_bool() == Some(true) {
        line.push_str("。比原来高，之后每笔买得更多");
    }
    if pv["has_unresolved_orders"].as_bool() == Some(true) {
        line.push_str("。已经发出的订单不会撤改");
    }
    if pv["positions"]
        .as_array()
        .is_some_and(|rows| !rows.is_empty())
    {
        line.push_str("。已有持仓不会因此自动买卖，下一笔合格交易起按新比例");
    }
    Ok(Ok((line, Some(text("revision")))))
}
/// Runs a save made of several parts so that a refusal part-way leaves none of them saved.
/// Each part checks again that nothing changed since the person was shown the change.
fn all_or_nothing<T>(c: &Connection, save: impl FnOnce() -> Result<T>) -> Result<T> {
    c.execute_batch("SAVEPOINT chat_change")?;
    match save() {
        Ok(saved) => {
            c.execute_batch("RELEASE chat_change")?;
            Ok(saved)
        }
        Err(e) => {
            c.execute_batch("ROLLBACK TO chat_change; RELEASE chat_change")?;
            Err(e)
        }
    }
}
/// Saves a change of the follow list as it was checked, with the ratios written after its
/// addresses, and says what is followed now. `emptied` is 清空跟单 and /only, which also
/// take the accounts on Polymarket off the list and switch automatic following off. Run
/// inside `all_or_nothing`: it saves in parts.
fn list_saved(
    c: &Connection,
    cfg: &Config,
    w: &Watchlist,
    plan: &Value,
    emptied: bool,
    (user, time): (i64, i64),
) -> Result<String> {
    let items: Vec<Item> = serde_json::from_value(plan["items"].clone())?;
    let revision = plan["revision"].as_str().unwrap_or_default();
    let ratios: Vec<(String, Amount)> = match &plan["ratios"] {
        Value::Null => vec![],
        listed => serde_json::from_value(listed.clone())?,
    };
    let by = By::Telegram(user);
    // The ratios were worked out against these settings: checked before anything is saved.
    if !ratios.is_empty()
        && plan["ratio_revision"].as_str() != Some(risk::wallet_ratio_revision(c, cfg)?.as_str())
    {
        bail!(Refused("跟单比例或风控设置刚被改过，请重新发送".into()));
    }
    if !items.is_empty() {
        follow::change_checked(c, cfg, w, &items, by, time, revision)?;
    } else if follow::revision(c, cfg, w)? != revision {
        bail!(Refused(
            "跟单名单刚才已在其他窗口或设备修改，请重新发送".into()
        ));
    }
    let mut told = vec![];
    if emptied {
        let poly: Vec<Item> = serde_json::from_value(plan["poly"].clone())?;
        let poly_revision = plan["poly_revision"].as_str().unwrap_or_default();
        if !poly.is_empty() {
            crate::poly::change(c, cfg, &poly, false, by, time, poly_revision)?;
            told.push(format!(
                "Poly 名单里跟单的 {} 个账号已改为只观察。",
                poly.len()
            ));
        } else if crate::poly::revision(&crate::poly::accounts(c)?)? != poly_revision {
            bail!(Refused("Poly 名单刚被改过，请重新发送".into()));
        }
        // Left on, the list would fill again by itself. The check said which it was.
        let auto = follow::auto(c)?;
        if plan["auto"].as_bool() != Some(auto) {
            bail!(Refused(
                "自动跟单的开关刚被改过，核对时说的已经不对，请重新发送".into()
            ));
        }
        if auto {
            follow::set_auto_by(c, false, by, true, time)?;
            told.push("新关联账号自动跟单已一并关闭。".to_owned());
        }
    }
    let count = follow::list(c, cfg, w)?.len();
    let mut reply = format!("已保存，下一笔决策起生效。现在跟单 {count} 个账号。");
    for (wallet, ratio) in &ratios {
        // Each save moves the revision. The one the person saw was checked above.
        let now = risk::wallet_ratio_revision(c, cfg)?;
        let by = format!("Telegram 用户 {user}");
        let (_, pv) = risk::set_wallet_ratio_checked(
            c,
            cfg,
            wallet,
            Some(*ratio),
            "next_trade",
            &now,
            &by,
            time,
        )?;
        let text = |key: &str| pv[key].as_str().unwrap_or("—");
        reply.push_str(&format!(
            "\n跟单比例（{}）：{}，{}",
            text("name"),
            text("new_ratio_cn"),
            text("sizing_mode_cn")
        ));
    }
    for line in told {
        reply.push('\n');
        reply.push_str(&line);
    }
    if emptied && count == 0 {
        reply.push_str("\n要重新跟单：点“添加跟单”，或发 /follow 地址 5%。");
    }
    Ok(reply)
}
const ONLY_USAGE: &str = "用法：/only 地址 备注 5%（备注和比例可以不写）。
只能写一个地址：保存后只跟它，其余账号全部取消跟单，改为只观察。写了比例就同时设成它的单独比例。
要清空整个名单，发 /clear。";
/// The reply to 清空跟单, /clear or /only, and what its button saves: nothing where there
/// is nothing to save. `only` is what was sent after /only: one address, with a note and a
/// ratio if wanted, which is then followed alone. Emptying the list also takes the accounts
/// on Polymarket off it and switches automatic following off, or it would fill again by
/// itself. The accounts stay watched, each with its own ratio and limits, as after /unfollow.
fn clear_checked(
    c: &Connection,
    cfg: &Config,
    w: &Watchlist,
    only: Option<&str>,
    (code, time): (i64, i64),
) -> Result<(String, Option<Value>)> {
    let mut keep: Option<(Item, Option<Amount>)> = None;
    if let Some(text) = only {
        if crate::poly::has_link(text) {
            return Ok((
                "/only 只管 Predict 的账号，Polymarket 的账号用 /poly 跟单。没有保存任何改动。"
                    .into(),
                None,
            ));
        }
        let (body, ratios) = match split_ratios(text) {
            Ok(split) => split,
            Err(why) => return Ok((format!("{why}\n没有保存任何改动。"), None)),
        };
        let (mut items, bad) = follow::parse(&body, true);
        if items.len() != 1 || !bad.is_empty() {
            return Ok((ONLY_USAGE.into(), None));
        }
        keep = Some((items.remove(0), ratios.first().map(|(_, ratio)| *ratio)));
    }
    let e = follow::preview_emptied(c, cfg, w, keep.as_ref().map(|(item, _)| item))?;
    let mut reply = String::from(if keep.is_some() {
        "只跟一个账号前的核对："
    } else {
        "清空跟单名单前的核对："
    });
    let mut problems = e.problems.clone();
    if let Some(line) = &e.kept {
        reply.push('\n');
        reply.push_str(line);
    }
    // The ratio of the one that is kept: the one written after it, or the one in force.
    let (mut own, mut ratio_revision) = (vec![], String::new());
    if let (Some((wallet, name)), Some((item, ratio))) = (&e.kept_address, &keep) {
        match ratio {
            Some(ratio) => match ratio_line(c, cfg, wallet, *ratio, name, time)? {
                Ok((line, revision)) => {
                    reply.push('\n');
                    reply.push_str(&line);
                    if let Some(revision) = revision {
                        own.push((wallet.clone(), *ratio));
                        ratio_revision = revision;
                    }
                }
                Err(why) => problems.push(why),
            },
            None => {
                let rules = risk::wallet_rules(c)?;
                let info = Risk::load(c, cfg)?.effective_ratio_info(rules.get(wallet.as_str()));
                reply.push_str(&format!(
                    "\n它的跟单比例：{}。要单独设，在地址后面写上，如 /only 地址 5%",
                    info.with_basis_cn()
                ));
                if let Some(hint) = number_note_hint(item) {
                    reply.push('\n');
                    reply.push_str(&hint);
                }
            }
        }
    }
    if !e.off.is_empty() {
        reply.push_str(&if keep.is_some() {
            format!("\n其余 {} 个账号取消跟单，继续观察：", e.off.len())
        } else {
            format!("\n这 {} 个账号全部取消跟单，继续观察：", e.off.len())
        });
        for who in &e.off {
            reply.push('\n');
            reply.push_str(who);
        }
    } else if keep.is_none() {
        reply.push_str("\n跟单名单现在是空的。");
    }
    for line in &e.stay {
        reply.push_str(&format!("\n不能取消跟单：{line}"));
    }
    // An account followed on Polymarket makes the bot buy here as well.
    let listed = crate::poly::accounts(c)?;
    let poly_revision = crate::poly::revision(&listed)?;
    let copied = listed
        .iter()
        .filter(|(_, account)| account.follow)
        .map(|(address, _)| Item {
            address: address.clone(),
            follow: false,
            name: String::new(),
        })
        .collect::<Vec<_>>();
    let mut poly = vec![];
    if !copied.is_empty() {
        let p = crate::poly::preview(c, cfg, &copied, false, time)?;
        if p.problems.is_empty() {
            reply.push_str("\nPoly 名单里跟单的账号：");
            for line in &p.lines {
                reply.push('\n');
                reply.push_str(line);
            }
            poly = p.save;
        } else {
            reply.push_str(&format!("\nPoly 名单没有改动：{}", p.problems.join("；")));
        }
    }
    let auto = follow::auto(c)?;
    if auto {
        reply.push_str(
            "\n新关联账号自动跟单现在开着，保存后一并关闭，不然新发现的账号会自己加进名单。要重新打开，在网页控制台“集群”页操作。",
        );
    }
    if !problems.is_empty() {
        reply.push_str(&format!("\n不能保存：{}", problems.join("；")));
        return Ok((reply, None));
    }
    if e.save.is_empty() && poly.is_empty() && own.is_empty() && !auto {
        reply.push_str(if keep.is_some() {
            "\n没有需要保存的改动：现在已经只跟它一个。"
        } else {
            "\n没有需要保存的改动：现在没有在跟单的账号。"
        });
        return Ok((reply, None));
    }
    reply.push_str(&format!("\n保存后跟单 {} 个账号", e.count));
    reply.push_str(match (keep.is_some(), db::flag(c, "live")?) {
        (true, true) => {
            "，满足跟单条件时用执行钱包的真钱下单。取消跟单的账号不再开新仓，已有持仓仍跟随它减仓。"
        }
        (true, false) => "。取消跟单的账号不再开新仓，已有持仓仍跟随它减仓。",
        (false, _) => {
            "。取消跟单的账号不再开新仓，已有持仓仍跟随它减仓。它们继续观察，各自的比例和风控设置保留，重新跟单时照旧生效。"
        }
    });
    let button = if keep.is_some() {
        ONLY_CONFIRM_BUTTON
    } else {
        CLEAR_CONFIRM_BUTTON
    };
    reply.push_str(&format!(
        "\n60 秒内点“{button} #{code}”保存，点“取消”放弃。"
    ));
    let plan = json!({
        "items": e.save,
        "revision": e.revision,
        "ratios": own,
        "ratio_revision": ratio_revision,
        "poly": poly,
        "poly_revision": poly_revision,
        "auto": auto,
    });
    Ok((reply, Some(plan)))
}
/// The prompt for addresses. Telegram opens its reply box on it, so the addresses can
/// simply be sent. Leaving the list asks which accounts, so it shows them.
fn prompt(c: &Connection, cfg: &Config, w: &Watchlist, mode: Mode, time: i64) -> Result<String> {
    let mut s = format!("{}。\n一行一个 0x 地址", mode.prompt());
    if !mode.removes() {
        s.push_str("，地址后面可以空一格写备注");
    }
    s.push_str(&format!(
        "，一次最多 {} 个。\n发送后先核对，再点“{}”才保存。",
        mode.most(),
        mode.confirm_button()
    ));
    match mode {
        Mode::Follow => s.push_str(
            "\n想单独设某个账号的跟单比例，在它那一行最后写上，如：0x地址 备注 5%。不写就按全局比例。",
        ),
        Mode::Watch => s.push_str("\n只观察的账号不跟单，只提醒资金往来和余额。"),
        Mode::Unfollow => {
            s.push_str("\n要全部取消，点“清空跟单”或发 /clear。");
            let followed = follow::lines(c, cfg, w)?;
            s.push_str(&format!("\n现在跟单 {} 个账号：", followed.len()));
            for line in followed {
                s.push('\n');
                s.push_str(&line);
            }
        }
        Mode::Fund => {
            s.push_str(
                "\n资金钱包是给目标的新号打钱或转 Gas 的钱包。它转出 BNB（Gas）或 USDT 给新地址，机器人会提醒并继续盯收款地址：收款地址转出的 USDT 到了谁手里、对方是不是 Predict 账号，都会提醒。它转给已知账号也会提醒。\n",
            );
            s.push_str(&crate::monitor::funders_text(c, w)?);
        }
        Mode::Unfund => {
            s.push('\n');
            s.push_str(&crate::monitor::funders_text(c, w)?);
        }
        Mode::Poly | Mode::PolyWatch => {
            s.push_str(&match mode {
                Mode::Poly => format!(
                    "\n账号在 Polymarket 的 {}下注后，满足跟单条件就在 Predict 同一场买同方向。",
                    crate::poly::rounds(cfg)
                ),
                _ => "\n只观察的账号不跟单，只提醒首笔下注和余额。".to_owned(),
            });
            s.push_str("\n要填账号的交易地址，就是 polymarket.com/profile/ 后面那个 0x 地址，不是登录用的钱包地址。也可以直接发主页链接。\n");
            s.push_str(&crate::poly::text(c, cfg, time)?);
        }
        Mode::Unpoly => {
            s.push('\n');
            s.push_str(&crate::poly::text(c, cfg, time)?);
        }
    }
    Ok(s)
}
/// Status lines shared by every reply that reports the state.
fn report(c: &Connection, head: &str) -> Result<String> {
    let summary =
        db::get::<String>(c, "portfolio_summary")?.unwrap_or_else(|| "暂无策略持仓".into());
    let feed = db::get::<String>(c, "feed")?.unwrap_or_else(|| "offline".to_owned());
    let height = db::get::<Value>(c, "head")?
        .and_then(|v| v["height"].as_u64())
        .map_or_else(|| "未知".to_owned(), |n| n.to_string());
    let yes = |flag: bool| if flag { "是" } else { "否" };
    // Sources that are down, each with its reason when one was recorded.
    let mut down = vec![];
    let mut q = c.prepare_cached(
        "SELECT substr(key,8) FROM kv WHERE key>'health:' AND key<'health;' AND value='false' ORDER BY key",
    )?;
    for name in q.query_map([], |r| r.get::<_, String>(0))? {
        let name = name?;
        down.push(match db::get::<String>(c, &format!("why:{name}"))? {
            Some(why) => format!("{name}（{why}）"),
            None => name,
        });
    }
    let mut sources = if down.is_empty() {
        String::new()
    } else {
        format!("\n异常数据源：{}", down.join("；"))
    };
    // Outages too short to be alerted, today.
    let today = beijing_day(now());
    let mut brief = vec![];
    let mut q = c.prepare_cached(
        "SELECT substr(key,7),value FROM kv WHERE key>'brief:' AND key<'brief;' ORDER BY key",
    )?;
    for row in q.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))? {
        let (name, value) = row?;
        let v: Value = serde_json::from_str(&value)?;
        if v["day"].as_i64() == Some(today)
            && let Some(n) = v["count"].as_u64()
        {
            brief.push(format!("{name} {n} 次"));
        }
    }
    if !brief.is_empty() {
        sources += &format!("\n今日短暂中断（已自动恢复）：{}", brief.join("；"));
    }
    // A pause names its reason, so that nobody has to look for it among the alerts.
    let paused = if db::flag(c, "pause")? {
        format!("是（{}）", crate::check::pause_reason(c, now())?)
    } else {
        "否".to_owned()
    };
    Ok(format!(
        "{head}\n数据源 {feed}，已确认区块 {height}{sources}\n暂停开仓：{paused}，紧急停止：{}\n{summary}{}",
        yes(db::flag(c, "emergency")?),
        TotalLoss::below(c)
    ))
}
/// Telegram takes up to 4096 UTF-16 code units in one message. Leave some room.
const MESSAGE_UNITS: usize = 4000;
/// Ends a message that had to be cut, so that nobody takes it for the whole text.
const CUT: &str = "\n…（太长，后面的已截断）";
fn fit(text: &str) -> String {
    let units = |s: &str| s.encode_utf16().count();
    if units(text) <= MESSAGE_UNITS {
        return text.to_owned();
    }
    let room = MESSAGE_UNITS - units(CUT);
    let mut used = 0;
    let mut kept: String = text
        .chars()
        .take_while(|c| {
            used += c.len_utf16();
            used <= room
        })
        .collect();
    kept.push_str(CUT);
    kept
}
/// Maximum Telegram messages one long read-only report may split across.
const MAX_PAGES: usize = 10;
/// Room reserved at the end of each page for `\n（第 i/N 页）`.
const PAGE_FOOT_MARGIN: usize = 24;
/// Splits an overlong message on newline boundaries so long read-only reports
/// (`/list`, `/review`, `/rank`) arrive complete instead of losing trailing lines.
/// Short messages are returned unchanged as a single item.
fn split_pages(text: &str) -> Vec<String> {
    let units = |s: &str| s.encode_utf16().count();
    if units(text) <= MESSAGE_UNITS {
        return vec![text.to_owned()];
    }
    let room = MESSAGE_UNITS - PAGE_FOOT_MARGIN;
    let mut pages: Vec<String> = vec![];
    let mut cur = String::new();
    let mut cur_u = 0usize;
    let mut overflowed = false;
    for line in text.split('\n') {
        if overflowed {
            break;
        }
        let line_u = units(line);
        let sep_u = usize::from(!cur.is_empty());
        if cur_u + sep_u + line_u <= room {
            if !cur.is_empty() {
                cur.push('\n');
                cur_u += 1;
            }
            cur.push_str(line);
            cur_u += line_u;
            continue;
        }
        if !cur.is_empty() {
            if pages.len() + 1 >= MAX_PAGES {
                overflowed = true;
                break;
            }
            pages.push(std::mem::take(&mut cur));
            cur_u = 0;
        }
        if line_u <= room {
            cur.push_str(line);
            cur_u = line_u;
        } else {
            for ch in line.chars() {
                let u = ch.len_utf16();
                if cur_u + u > room {
                    if pages.len() + 1 >= MAX_PAGES {
                        overflowed = true;
                        break;
                    }
                    pages.push(std::mem::take(&mut cur));
                    cur_u = 0;
                }
                cur.push(ch);
                cur_u += u;
            }
        }
    }
    if !cur.is_empty() || pages.is_empty() {
        pages.push(cur);
    }
    if pages.len() == 1 && !overflowed {
        return pages;
    }
    let total = pages.len();
    for (i, page) in pages.iter_mut().enumerate() {
        let foot = format!("\n（第 {}/{total} 页）", i + 1);
        if i + 1 == total && overflowed {
            let keep = MESSAGE_UNITS - units(CUT) - units(&foot);
            let mut used = 0;
            let kept: String = page
                .chars()
                .take_while(|c| {
                    used += c.len_utf16();
                    used <= keep
                })
                .collect();
            *page = format!("{kept}{CUT}{foot}");
        } else {
            page.push_str(&foot);
        }
    }
    pages
}
/// Alerts that arrive without a sound: routine news nobody has to act on at once.
/// Anything that stops trading, needs a person or concerns real money still rings.
/// Telegram does not take more marks than this in one message.
const MOST_CODES: usize = 100;
/// Each whole wallet address in `text`, marked as code, which Telegram copies with one tap.
/// Offsets and lengths count UTF-16 units, as the Bot API wants them.
fn codes(text: &str) -> Vec<Value> {
    let b = text.as_bytes();
    let word = |i: usize| {
        b.get(i)
            .is_some_and(|c| c.is_ascii_alphanumeric() || *c == b'_')
    };
    let (mut marks, mut units, mut counted, mut from) = (vec![], 0, 0, 0);
    while marks.len() < MOST_CODES {
        let Some(at) = text[from..].find("0x").map(|n| n + from) else {
            break;
        };
        let end = at + 42;
        // Marking part of a link would cut the link short, so an address in one stays plain.
        let linked = || {
            text[..at]
                .rsplit(char::is_whitespace)
                .next()
                .is_some_and(|w| w.contains("://"))
        };
        if end <= b.len()
            && b[at + 2..end].iter().all(u8::is_ascii_hexdigit)
            && (at == 0 || !word(at - 1))
            && !word(end)
            && !linked()
        {
            units += text[counted..at].encode_utf16().count();
            marks.push(json!({"type":"code","offset":units,"length":42}));
            units += 42;
            (counted, from) = (end, end);
        } else {
            from = at + 2;
        }
    }
    marks
}
fn quiet(kind: &str, text: &str) -> bool {
    match kind {
        "跳过" | "未买上" | "首笔观察" | "模拟跟单" => true,
        // A paper round's review is routine. A live one is about real money.
        crate::orders::REVIEW => text.starts_with("【模拟"),
        // The line after the header names the source and what happened to it.
        "数据源状态" => text
            .lines()
            .nth(1)
            .is_some_and(|line| line.contains(" 已恢复")),
        "未卖出" => text.contains(crate::engine::LEFT_ALONE),
        // Real money stands still for a reason nobody chose. A pause a person asked for,
        // and a paper ledger, are told without a sound.
        crate::check::STILL_PAUSED => {
            text.starts_with("【模拟") || crate::check::reminds_of_own_pause(text)
        }
        // A daily report that found a problem rings.
        crate::check::DAILY => text.contains("\n结论：正常"),
        _ => false,
    }
}
/// Commands already handled, kept to skip a repeat delivery after a restart.
const SEEN_COMMANDS: usize = 1000;
/// Shown with the other sources: false while another program takes this bot's commands.
const POLL_HEALTH: &str = "health:Telegram 指令";

impl Bot {
    pub fn load(cfg: &Config) -> Result<Self> {
        let send = match env::var("TELEGRAM_SEND").unwrap_or_default().as_str() {
            "yes" => true,
            "" | "no" => false,
            _ => bail!("TELEGRAM_SEND 只接受 yes 或 no"),
        };
        let mut bot = Self::preview(cfg)?;
        if !send {
            return Ok(bot);
        }
        bot.set_token()?;
        let override_ids = |name: &str, defaults: &Vec<String>| {
            env::var(name)
                .ok()
                .filter(|s| !s.trim().is_empty())
                .map(|s| vec![s])
                .unwrap_or_else(|| defaults.clone())
        };
        bot.chats = ids(override_ids("TELEGRAM_CHAT_ID", &cfg.telegram_chats), false)?;
        bot.users = ids(override_ids("TELEGRAM_USER_IDS", &cfg.telegram_users), true)?;
        bot.poll = match env::var("TELEGRAM_POLL").unwrap_or_default().as_str() {
            "" => cfg.telegram_poll,
            "yes" => true,
            "no" => false,
            _ => bail!("TELEGRAM_POLL 只接受 yes 或 no"),
        };
        ensure!(!bot.chats.is_empty(), "Telegram 收件人名单为空");
        ensure!(
            !bot.poll || !bot.users.is_empty(),
            "启用 Telegram 指令前须配置用户白名单"
        );
        Ok(bot)
    }
    fn set_token(&mut self) -> Result<()> {
        let token = secret("TELEGRAM_BOT_TOKEN")?
            .or(secret("TELEGRAM_TOKEN")?)
            .context("未设置 TELEGRAM_BOT_TOKEN 或其 _FILE")?;
        let (bot_id, secret) = token.split_once(':').context("Telegram Token 格式无效")?;
        ensure!(
            bot_id.parse::<u64>().is_ok()
                && secret.len() >= 20
                && secret
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-'),
            "Telegram Token 格式无效"
        );
        self.base = format!("https://api.telegram.org/bot{token}");
        self.scope = format!("tg_cmd:{bot_id}");
        Ok(())
    }
    /// Read only recent /start and /status requests. Do not advance the cursor, configure
    /// a webhook, add permissions, print message bodies, or send any message.
    pub async fn chat_ids(cfg: &Config) -> Result<Value> {
        let mut client = Self::preview(cfg)?;
        client.set_token()?;
        let data = client
            .call("getUpdates", json!({"limit":100,"timeout":0}))
            .await
            .map_err(|_| {
                anyhow::anyhow!(
                    "Telegram 查询失败。请检查网络、Token 和占用同一机器人的 webhook 或轮询进程。"
                )
            })?;
        Ok(Self::chat_summary(&data))
    }
    fn chat_summary(data: &Value) -> Value {
        let mut seen = BTreeSet::new();
        let mut rows = vec![];
        for update in data.as_array().into_iter().flatten().rev() {
            let m = &update["message"];
            if !matches!(
                m["text"].as_str().and_then(command_any_bot),
                Some("/start" | "/status")
            ) || m["from"]["is_bot"] == true
                || m.get("forward_origin").is_some()
                || m.get("sender_chat").is_some()
            {
                continue;
            }
            if let (Some(chat), Some(user)) = (m["chat"]["id"].as_i64(), m["from"]["id"].as_i64())
                && seen.insert((chat, user))
            {
                rows.push(json!({"chat_id":chat,"user_id":user,"time_utc_seconds":m["date"]}));
            }
        }
        json!({"candidates":rows,"auto_authorized":false})
    }
    pub fn preview(cfg: &Config) -> Result<Self> {
        Ok(Self {
            base: String::new(),
            chats: vec![],
            users: vec![],
            poll: false,
            scope: "preview".into(),
            name: OnceLock::new(),
            pages: None,
            settings: None,
            retry_seconds: cfg.telegram_retry_seconds,
            max_attempts: cfg.telegram_max_attempts,
            client: Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .connect_timeout(Duration::from_secs(5))
                .timeout(Duration::from_secs(15))
                .build()?,
        })
    }
    pub fn enabled(&self) -> bool {
        !self.chats.is_empty()
    }
    pub fn polls(&self) -> bool {
        self.poll
    }
    pub fn install(&self, con: &Connection) -> Result<()> {
        db::put(con, "routes", &self.chats)
    }
    pub fn claim(&self, db: &mut Connection, time: i64) -> Result<Option<Delivery>> {
        let mut routes = self.chats.clone();
        routes.push(0);
        let routes = serde_json::to_string(&routes)?;
        // Polled four times a second, and most polls find nothing due. Look without the
        // write lock first, so that an idle queue never holds up a decision.
        let due: bool = db
            .prepare_cached(
                "SELECT EXISTS(SELECT 1 FROM delivery WHERE state='queued' AND due_ms<=?1
                    AND lease_until<=?1 AND chat IN (SELECT value FROM json_each(?2)))",
            )?
            .query_row(params![time, routes], |r| r.get(0))?;
        if !due {
            return Ok(None);
        }
        db::write(db, |c| {
            let mut statement=c.prepare_cached("SELECT d.alert,d.chat,a.kind,a.body,d.attempts FROM delivery d JOIN alerts a ON a.id=d.alert
                WHERE d.state='queued' AND d.due_ms<=? AND d.lease_until<=?
                AND d.chat IN (SELECT value FROM json_each(?)) ORDER BY CASE
                    WHEN a.kind IN ('紧急停止','暂停新开仓','自动恢复开仓','开仓仍在暂停','市场已冻结','链上记录','机器人状态','风控已修改','单钱包跟单比例已修改','跟单名单已修改','Poly 名单已修改','资金钱包已修改','退出队列已满','异常手续费告警','手动接管已有持仓') THEN 0
                    WHEN a.kind IN ('余额超线','新关联账号','资金钱包动向','观察账号已添加','Poly 地址待核对','数据源状态','反向持仓提醒','持仓比例偏离提醒','监控覆盖异常') THEN 1
                    ELSE 2 END,d.rowid LIMIT 1")?;
            let job = statement
                .query_row(params![time, time, routes], |r| {
                    Ok(Delivery {
                        id: r.get(0)?,
                        chat: r.get(1)?,
                        kind: r.get(2)?,
                        text: r.get(3)?,
                        attempts: r.get(4)?,
                        lease: time + 30000,
                    })
                })
                .optional()?;
            if let Some(j) = &job {
                c.execute(
                    "UPDATE delivery SET lease_until=? WHERE alert=? AND chat=?",
                    params![j.lease, j.id, j.chat],
                )?;
            }
            Ok(job)
        })
    }
    async fn call(&self, method: &str, body: Value) -> std::result::Result<Value, SendResult> {
        if self.base.is_empty() || method != "getUpdates" && !self.enabled() {
            return Err(SendResult::Rejected(0));
        }
        let transient = SendResult::Retry(0, 0);
        let res = self
            .client
            .post(format!("{}/{method}", self.base))
            .json(&body)
            .send()
            .await
            .map_err(|_| transient)?;
        let status = res.status().as_u16();
        let data = res.json::<Value>().await.unwrap_or(Value::Null);
        if (200..300).contains(&status) && data["ok"] == true {
            return Ok(data["result"].clone());
        }
        let code = data["error_code"]
            .as_u64()
            .and_then(|n| u16::try_from(n).ok())
            .unwrap_or(status);
        Err(
            if code == 429 || code == 408 || !(300..500).contains(&code) {
                SendResult::Retry(
                    data["parameters"]["retry_after"]
                        .as_u64()
                        .unwrap_or_default()
                        .min(86400),
                    code,
                )
            } else {
                SendResult::Rejected(code)
            },
        )
    }
    fn prompt_mode(&self, alert: &str) -> Option<Mode> {
        let reply = alert.strip_prefix(self.scope.as_str())?.strip_prefix(':')?;
        let last = reply.rsplit(':').next()?;
        Mode::ALL.into_iter().find(|m| m.ask_tag() == last)
    }
    /// The keyboard a reply to a command carries, read from its alert id. A chat keeps
    /// showing the last keyboard it received, so other alerts carry none.
    fn keyboard(&self, alert: &str) -> Option<Value> {
        let reply = alert.strip_prefix(self.scope.as_str())?.strip_prefix(':')?;
        let parts: Vec<&str> = reply.split(':').collect();
        let last = parts.last().copied();
        if let Some(mode) = Mode::ALL.into_iter().find(|m| last == Some(m.ask_tag())) {
            // As if the person had picked this message and tapped “reply”.
            return Some(json!({
                "force_reply": true,
                "input_field_placeholder": mode.placeholder(),
            }));
        }
        let confirm = Act::ALL
            .into_iter()
            .find(|act| last == Some(act.tag()))
            .map(|act| act.confirm_button().to_owned())
            .or_else(|| {
                // `<chat>:<msg>:confirm_follow:<code_id>`, `confirm_risk:<code_id>`, or `confirm_wratio:<code_id>` binds the button.
                if parts.len() >= 4
                    && let Some(tag) = parts.get(parts.len() - 2).copied()
                    && let Some(code) = last
                    && code.parse::<i64>().is_ok()
                {
                    if tag == RISK_CONFIRM_TAG {
                        return Some(format!("{RISK_CONFIRM_BUTTON} #{code}"));
                    }
                    if tag == WALLET_RATIO_CONFIRM_TAG {
                        return Some(format!("{WALLET_RATIO_CONFIRM_BUTTON} #{code}"));
                    }
                    if tag == CLEAR_CONFIRM_TAG {
                        return Some(format!("{CLEAR_CONFIRM_BUTTON} #{code}"));
                    }
                    if tag == ONLY_CONFIRM_TAG {
                        return Some(format!("{ONLY_CONFIRM_BUTTON} #{code}"));
                    }
                    if let Some(mode) = Mode::ALL.into_iter().find(|m| m.tag() == tag) {
                        return Some(format!("{} #{code}", mode.confirm_button()));
                    }
                }
                Mode::ALL
                    .into_iter()
                    .find(|m| last == Some(m.tag()))
                    .map(|m| m.confirm_button().to_owned())
            });
        if let Some(button) = confirm {
            return Some(json!({
                "keyboard": buttons(&[&[button.as_str()], &[CANCEL_BUTTON]]),
                "resize_keyboard": true,
                "one_time_keyboard": true,
            }));
        }
        if last == Some(SWITCHES_MENU_TAG) {
            return Some(json!({
                "keyboard": buttons(&[
                    &[SW_CATCHUP_BUTTON, SW_CATCHUP_PRICE_BUTTON],
                    &[SW_AUTOSYNC_BUTTON, SW_MAKER_BUTTON],
                    &[SW_INDEPENDENT_BUTTON, BACK_MENU_BUTTON],
                ]),
                "resize_keyboard": true,
                "is_persistent": true,
                "input_field_placeholder": "点下方按钮一键切换开关，或点返回主菜单",
            }));
        }
        Some(json!({
            "keyboard": buttons(&[
                &[STATUS_BUTTON, Page::Check.title(), Page::Missed.title()],
                &[
                    Page::Decisions.title(),
                    Page::Orders.title(),
                    Page::Review.title(),
                ],
                &[
                    Page::List.title(),
                    Page::Rank.title(),
                    ADD_BUTTON,
                    CLEAR_BUTTON,
                ],
                &[SETTINGS_BUTTON, INSTANT_BUTTON, SWITCHES_BUTTON],
                &[Act::Pause.button(), Act::Emergency.button()],
            ]),
            "resize_keyboard": true,
            "is_persistent": true,
            "input_field_placeholder": "点下方按钮，或发 /switches、/ratio、/settings",
        }))
    }
    pub async fn send(&self, job: &Delivery) -> SendResult {
        self.send_with_ids_from(job, 0).await.0
    }
    fn page_cursor_key(alert: &str, chat: i64) -> String {
        format!("tg_page_cursor:{alert}:{chat}")
    }
    async fn send_with_ids_from(
        &self,
        job: &Delivery,
        start_page: usize,
    ) -> (SendResult, Vec<i64>, usize) {
        // Normalize legacy `/profile/` links before pagination, truncation, and UTF-16 entity
        // offset computation without modifying historical rows or delivery IDs in SQLite.
        let body = crate::units::normalize_legacy_predict_links(&job.text);
        if job.chat == 0 {
            println!("Telegram 预览\n{body}");
            return (SendResult::Sent, vec![], 1);
        }
        if !self.chats.contains(&job.chat) {
            return (SendResult::Rejected(403), vec![], start_page);
        }
        // Long read-only pages (/list, /review, /rank) and long /unfollow prompts are split
        // cleanly on newline boundaries instead of dropping trailing lines.
        let mut pages = split_pages(&body);
        // When a force_reply prompt (e.g. /unfollow with 95 followed accounts) spans multiple
        // pages, Telegram's reply box quotes the final message. Put the instruction on its own
        // final message so the quoted message always carries `mode.prompt()` and force_reply.
        if pages.len() > 1
            && let Some(mode) = self.prompt_mode(&job.id)
        {
            pages.push(format!(
                "{}。\n一行一个 0x 地址，一次最多 {} 个。发送后先核对，再点“{}”才保存。",
                mode.prompt(),
                mode.most(),
                mode.confirm_button()
            ));
        }
        let quiet_msg = quiet(&job.kind, &job.text);
        let keyboard = self.keyboard(&job.id);
        let total = pages.len();
        let mut sent_ids = vec![];
        let mut next_cursor = start_page.min(total);
        for (idx, chunk) in pages.into_iter().enumerate().skip(next_cursor) {
            let text = fit(&chunk);
            let mut message = json!({
                "chat_id": job.chat,
                "text": text,
                "link_preview_options": {"is_disabled": true}
            });
            // Attach the reply keyboard only on the last page so the final chat state keeps it.
            if idx + 1 == total
                && let Some(kb) = &keyboard
            {
                message["reply_markup"] = kb.clone();
            }
            if quiet_msg {
                message["disable_notification"] = json!(true);
            }
            let codes = codes(&text);
            let marked = !codes.is_empty();
            if marked {
                message["entities"] = json!(codes);
            }
            let res = match self.post(&message).await {
                // Telegram refuses the whole message over a mark it cannot place. The text
                // matters more than the marks, so it goes again without them.
                Err(SendResult::Rejected(400)) if marked => {
                    message.as_object_mut().map(|m| m.remove("entities"));
                    self.post(&message).await
                }
                result => result,
            };
            match res {
                Ok(id) => {
                    sent_ids.push(id);
                    next_cursor = idx + 1;
                }
                Err(err) => return (err, sent_ids, next_cursor),
            }
        }
        (SendResult::Sent, sent_ids, total)
    }
    async fn post(&self, message: &Value) -> std::result::Result<i64, SendResult> {
        match self.call("sendMessage", message.clone()).await {
            Ok(v) if v["message_id"].is_i64() => Ok(v["message_id"].as_i64().unwrap()),
            Ok(_) => Err(SendResult::Retry(0, 200)),
            Err(e) => Err(e),
        }
    }
    fn remember_prompts(&self, db: &Connection, chat: i64, mode: Mode, ids: &[i64]) -> Result<()> {
        if ids.is_empty() {
            return Ok(());
        }
        let key = format!("{}:prompts:{chat}", self.scope);
        let mut list = db::get::<Vec<(i64, String)>>(db, &key)?.unwrap_or_default();
        let tag = mode.ask_tag().to_owned();
        for &id in ids {
            list.retain(|(existing, _)| *existing != id);
            list.push((id, tag.clone()));
        }
        let extra = list.len().saturating_sub(32);
        list.drain(..extra);
        db::put(db, &key, &list)
    }
    pub fn finish(
        &self,
        db: &Connection,
        job: &Delivery,
        result: SendResult,
        time: i64,
    ) -> Result<()> {
        self.finish_with_cursor(db, job, result, None, time)
    }
    fn finish_with_cursor(
        &self,
        db: &Connection,
        job: &Delivery,
        result: SendResult,
        next_cursor: Option<usize>,
        time: i64,
    ) -> Result<()> {
        let (state, code, wait) = match result {
            SendResult::Sent => (if job.chat == 0 { "preview" } else { "sent" }, 200, 0),
            SendResult::Retry(sec, code) if job.attempts + 1 < self.max_attempts => {
                let delay = (self.retry_seconds << job.attempts.min(15)).min(3600);
                ("queued", code, sec.max(delay))
            }
            SendResult::Rejected(code) | SendResult::Retry(_, code) => ("failed", code, 0),
        };
        db.execute("UPDATE delivery SET state=?,attempts=attempts+1,due_ms=?,lease_until=0,last_status=?,sent_ms=?
            WHERE alert=? AND chat=? AND lease_until=? AND state='queued'",
            params![state,time+(wait*1000) as i64,code,(state=="sent"||state=="preview").then_some(time),job.id,job.chat,job.lease])?;
        let cursor_key = Self::page_cursor_key(&job.id, job.chat);
        if state == "queued" {
            if let Some(cur) = next_cursor.filter(|&c| c > 0) {
                db::put(db, &cursor_key, &cur)?;
            }
        } else {
            db.execute("DELETE FROM kv WHERE key=?", [&cursor_key])?;
        }
        if state == "failed" {
            eprintln!("Telegram 投递失败，状态码 {code}，请检查收件人和本地配置")
        }
        Ok(())
    }
    pub async fn deliver(&self, db: &mut Connection) -> Result<bool> {
        let Some(job) = self.claim(db, now())? else {
            return Ok(false);
        };
        let start_page =
            db::get::<usize>(db, &Self::page_cursor_key(&job.id, job.chat))?.unwrap_or(0);
        let (result, sent_ids, next_cursor) = self.send_with_ids_from(&job, start_page).await;
        let prompt = self.prompt_mode(&job.id);
        let t = now();
        db::write(db, |c| {
            if let Some(mode) = prompt {
                self.remember_prompts(c, job.chat, mode, &sent_ids)?;
            }
            self.finish_with_cursor(c, &job, result, Some(next_cursor), t)
        })?;
        Ok(true)
    }
    async fn deliver_offloaded(&self, db: &Arc<std::sync::Mutex<Connection>>) -> Result<bool> {
        let claimed = {
            let (bot, db) = (self.clone(), db.clone());
            tokio::task::spawn_blocking(move || {
                let mut c = db
                    .lock()
                    .map_err(|_| anyhow::anyhow!("Telegram 发送数据库连接锁异常"))?;
                let Some(job) = bot.claim(&mut c, now())? else {
                    return Ok::<_, anyhow::Error>(None);
                };
                let start_page =
                    db::get::<usize>(&c, &Self::page_cursor_key(&job.id, job.chat))?.unwrap_or(0);
                Ok(Some((job, start_page)))
            })
            .await
            .context("Telegram 发送取件任务异常退出")??
        };
        let Some((job, start_page)) = claimed else {
            return Ok(false);
        };
        let (result, sent_ids, next_cursor) = self.send_with_ids_from(&job, start_page).await;
        let prompt = self.prompt_mode(&job.id);
        let t = now();
        let (bot, db) = (self.clone(), db.clone());
        tokio::task::spawn_blocking(move || {
            let mut c = db
                .lock()
                .map_err(|_| anyhow::anyhow!("Telegram 发送数据库连接锁异常"))?;
            db::write(&mut c, |c| {
                if let Some(mode) = prompt {
                    bot.remember_prompts(c, job.chat, mode, &sent_ids)?;
                }
                bot.finish_with_cursor(c, &job, result, Some(next_cursor), t)
            })
        })
        .await
        .context("Telegram 发送落库任务异常退出")??;
        Ok(true)
    }
    pub async fn run_sender(&self, path: &Path) -> Result<()> {
        let db = Arc::new(std::sync::Mutex::new(db::open(path)?));
        let mut retry = db::Retry::new("Telegram 发送队列");
        loop {
            let pause = match retry.step(self.deliver_offloaded(&db).await)? {
                Some(true) if self.enabled() => 1100,
                Some(true) => 5,
                Some(false) => 250,
                None => 1000,
            };
            sleep(Duration::from_millis(pause)).await
        }
    }
    pub fn handle(&self, db: &mut Connection, update: &Value) -> Result<bool> {
        let m = &update["message"];
        let (Some(chat), Some(message), Some(user), Some(text)) = (
            m["chat"]["id"].as_i64(),
            m["message_id"].as_i64(),
            m["from"]["id"].as_i64(),
            m["text"].as_str(),
        ) else {
            return Ok(false);
        };
        if !self.poll
            || !self.chats.contains(&chat)
            || !self.users.contains(&user)
            || m["from"]["is_bot"] == true
            || m.get("sender_chat").is_some()
            || m.get("forward_origin").is_some()
        {
            return Ok(false);
        }
        // A reply to this bot's prompt for addresses carries the change the prompt asked for.
        // Match by recorded prompt message_id first (works for every page of a paginated prompt
        // such as a long /unfollow list), then fall back to the prompt text.
        let me = self.name.get().map(String::as_str);
        let to = &m["reply_to_message"];
        let from_me = to["from"]["is_bot"] == true
            && me.is_none_or(|me| {
                to["from"]["username"]
                    .as_str()
                    .is_some_and(|name| name.eq_ignore_ascii_case(me))
            });
        let replied = if from_me {
            let by_id = to["message_id"].as_i64().and_then(|reply_id| {
                let key = format!("{}:prompts:{chat}", self.scope);
                db::get::<Vec<(i64, String)>>(db, &key)
                    .ok()
                    .flatten()
                    .and_then(|list| {
                        list.into_iter().rev().find_map(|(id, tag)| {
                            (id == reply_id)
                                .then(|| Mode::ALL.into_iter().find(|m| m.ask_tag() == tag))
                                .flatten()
                        })
                    })
            });
            by_id.or_else(|| {
                to["text"]
                    .as_str()
                    .and_then(|t| Mode::ALL.into_iter().find(|mode| t.contains(mode.prompt())))
            })
        } else {
            None
        };
        let Some(asked) = ask(text, me, replied) else {
            return Ok(false);
        };
        // The follow list changes only in a private chat, which Telegram gives the id of the
        // person in it. An address pasted in a group is talk, not a request.
        let private = m["chat"]["type"] == "private" && chat == user;
        if matches!(asked, Ask::Paste(_) | Ask::Reply(_)) && !private {
            return Ok(false);
        }
        // A page reads a lot, so it is built before the write lock that fills wait on.
        let mut page = match &asked {
            Ask::Page(page) => Some(self.page(db, *page)),
            Ask::Wallet(query) => Some(self.wallet_detail(db, query)),
            Ask::ReviewDay(arg) => Some(self.review_day(db, arg)),
            Ask::MissedFor(arg) => Some(self.missed_detail(db, arg)),
            Ask::Shares(arg) => Some(self.shares_view(db, arg)),
            Ask::Ahead(arg) => Some(self.ahead_view(db, arg)),
            Ask::Settings => Some(self.settings_view(db)),
            Ask::Switches => Some(self.switches_view(db, private)),
            Ask::WalletRatios => Some(self.wratios_view(db)),
            Ask::WalletRatio(arg) if arg.split_whitespace().count() <= 1 => {
                Some(self.wratio_query_view(db, arg))
            }
            Ask::Monitor => Some(self.monitor_view(db)),
            Ask::Active => Some(self.active_view(db)),
            Ask::Sleeping => Some(self.sleeping_view(db)),
            Ask::Balance => Some(self.balance_view(db)),
            Ask::Positions => Some(self.positions_view(db)),
            Ask::Tracking(arg) => Some(self.tracking_view(db, arg)),
            Ask::Gaps(arg) => Some(self.gaps_view(db, arg)),
            Ask::Pnl => Some(self.pnl_view(db)),
            Ask::RiskView => Some(self.risk_view(db)),
            Ask::Latency => Some(self.latency_view(db)),
            _ => None,
        };
        db::write(db, |c| {
            // A repeat delivery is recognised by the message, whose id never repeats
            // within a chat. Update ids may restart lower after a quiet week.
            let seen_key = format!("{}:seen", self.scope);
            let mut seen = db::get::<Vec<(i64, i64)>>(c, &seen_key)?.unwrap_or_default();
            if seen.contains(&(chat, message)) {
                return Ok(false);
            }
            seen.push((chat, message));
            let extra = seen.len().saturating_sub(SEEN_COMMANDS);
            seen.drain(..extra);
            db::put(c, &seen_key, &seen)?;
            let time = now();
            // A button that asks for a confirmation waits here, for this person in this
            // chat only. The next command or button they send ends the wait, so only
            // that one can confirm it. Other text never reaches this point.
            let waiting_key = format!("{}:confirm:{chat}:{user}", self.scope);
            let waiting = db::get::<(String, i64)>(c, &waiting_key)?;
            c.execute("DELETE FROM kv WHERE key=?", [&waiting_key])?;
            // The addresses and follow-list revision a checked change saves once confirmed.
            let plan_key = format!("{}:plan:{chat}:{user}", self.scope);
            let planned = db::get::<Value>(c, &plan_key)?;
            c.execute("DELETE FROM kv WHERE key=?", [&plan_key])?;
            let asked_for = |tag: &str| {
                waiting.as_ref().is_some_and(|(waits, asked_at)| {
                    waits == tag && (0..=CONFIRM_MS).contains(&(time - asked_at))
                })
            };
            let mut key = format!("{}:{chat}:{message}", self.scope);
            let text = match asked {
                Ask::Status => report(c, "当前状态")?,
                Ask::Page(_)
                | Ask::Wallet(_)
                | Ask::ReviewDay(_)
                | Ask::MissedFor(_)
                | Ask::Shares(_)
                | Ask::Ahead(_)
                | Ask::Settings
                | Ask::WalletRatios
                | Ask::Monitor
                | Ask::Active
                | Ask::Sleeping
                | Ask::Balance
                | Ask::Positions
                | Ask::Tracking(_)
                | Ask::Gaps(_)
                | Ask::Pnl
                | Ask::RiskView
                | Ask::Latency => page.take().unwrap_or_default(),
                Ask::WalletRatio(_) if page.is_some() => page.take().unwrap_or_default(),
                Ask::WalletRatio(_) | Ask::ApplyWalletRatio(_) if !private => {
                    "单钱包跟单比例只能在和机器人的私信里修改，请私信机器人（群里可发 /wratios 或 /wratio 地址 只读查询）。"
                        .to_owned()
                }
                Ask::WalletRatio(_) | Ask::ApplyWalletRatio(_) if self.settings.is_none() => {
                    "单钱包跟单比例只能由常驻进程修改，请在运行机器人的服务器上操作。".to_owned()
                }
                Ask::WalletRatio(arg) => {
                    let (cfg, w) = self.settings.as_deref().context("缺少设置")?;
                    let (reply, plan) = preview_wallet_ratio(c, cfg, w, &arg, message, time)?;
                    if let Some(plan) = plan {
                        let tag = format!("{WALLET_RATIO_CONFIRM_TAG}:{message}");
                        db::put(c, &waiting_key, &(tag.as_str(), time))?;
                        db::put(c, &plan_key, &plan)?;
                        key = format!("{key}:{tag}");
                    }
                    reply
                }
                Ask::ApplyWalletRatio(code) => {
                    let matched = code.is_some_and(|id| {
                        let tag = format!("{WALLET_RATIO_CONFIRM_TAG}:{id}");
                        asked_for(&tag)
                    });
                    let parsed = if matched {
                        planned.and_then(|v| {
                            let wallet = v["wallet"].as_str()?.to_owned();
                            let next_ratio: Option<Amount> =
                                serde_json::from_value(v["next_ratio"].clone()).ok()?;
                            let effective_mode = v["effective_mode"]
                                .as_str()
                                .unwrap_or("next_trade")
                                .to_owned();
                            let revision =
                                v["revision"].as_str().filter(|s| !s.is_empty())?.to_owned();
                            Some((wallet, next_ratio, effective_mode, revision))
                        })
                    } else {
                        None
                    };
                    match parsed {
                        Some((wallet, next_ratio, effective_mode, revision)) => {
                            let (cfg, _) = self.settings.as_deref().context("缺少设置")?;
                            match risk::set_wallet_ratio_checked(
                                c,
                                cfg,
                                &wallet,
                                next_ratio,
                                &effective_mode,
                                &revision,
                                &format!("Telegram 用户 {user}"),
                                time,
                            ) {
                                Ok((summary, _)) => format!("已保存：{summary}"),
                                Err(e) => match e.downcast_ref::<Refused>() {
                                    Some(why) => format!("没有保存：{}", why.0),
                                    None => return Err(e),
                                },
                            }
                        }
                        None => format!(
                            "没有保存：请先发送 /wratio 地址 比例（或 default），再在 60 秒内点最新核对消息里的“{WALLET_RATIO_CONFIRM_BUTTON}”按钮。"
                        ),
                    }
                }
                Ask::Wake(_) | Ask::Refresh(_) if !private => {
                    "唤醒或立即核验只能在和机器人的私信里执行，请私信机器人。".to_owned()
                }
                Ask::Wake(_) | Ask::Refresh(_) if self.settings.is_none() => {
                    "唤醒或立即核验只能由常驻进程执行。".to_owned()
                }
                Ask::Wake(query) => {
                    let (_, w) = self.settings.as_deref().context("缺少设置")?;
                    match crate::tier::resolve_watched_address(c, w, &query)? {
                        Ok((addr, name)) => {
                            let label = if name.is_empty() {
                                addr.clone()
                            } else {
                                format!("{name} {addr}")
                            };
                            crate::tier::wake_wallet(
                                c,
                                &addr,
                                &format!("Telegram 手动唤醒（用户 {user}）"),
                                "manual",
                                time,
                                false,
                            )?;
                            format!(
                                "已唤醒并加入优先核验队列：{label}\n将立即重新核对余额、持仓与最近成交（不会更改原有跟单授权与风控）。"
                            )
                        }
                        Err(msg) => msg,
                    }
                }
                Ask::Refresh(query) => {
                    let (_, w) = self.settings.as_deref().context("缺少设置")?;
                    match crate::tier::resolve_watched_address(c, w, &query)? {
                        Ok((addr, name)) => {
                            let label = if name.is_empty() {
                                addr.clone()
                            } else {
                                format!("{name} {addr}")
                            };
                            crate::tier::request_refresh(
                                c,
                                &addr,
                                &format!("telegram:{user}"),
                                time,
                            )?;
                            format!(
                                "已排入立即核验队列：{label}\n将优先刷新余额、持仓与最近成交（不会更改原有跟单授权与风控）。"
                            )
                        }
                        Err(msg) => msg,
                    }
                }
                Ask::Menu => MENU_TEXT.to_owned(),
                Ask::Switches => {
                    if private && self.settings.is_some() {
                        key = format!("{key}:{SWITCHES_MENU_TAG}");
                    }
                    page.take().unwrap_or_default()
                }
                Ask::BackMenu => "已返回主菜单。".to_owned(),
                Ask::Cancel => "已取消，没有执行任何操作。".to_owned(),
                Ask::Confirm(act) => {
                    db::put(c, &waiting_key, &(act.tag(), time))?;
                    key = format!("{key}:{}", act.tag());
                    act.question().to_owned()
                }
                Ask::Confirmed(act) if asked_for(act.tag()) => {
                    db::control(c, act.control())?;
                    report(c, act.done())?
                }
                Ask::Confirmed(act) => format!(
                    "没有执行：要先点“{}”，再在 60 秒内点确认。需要的话请重新点按钮。",
                    act.button()
                ),
                Ask::Now(act) => {
                    db::control(c, act.control())?;
                    report(c, act.done())?
                }
                Ask::Ratio(_)
                | Ask::Fixed(_)
                | Ask::Instant(_)
                | Ask::Cap(_)
                | Ask::Shrink(_)
                | Ask::Wait(_)
                | Ask::Chase(_)
                | Ask::ChasePct(_)
                | Ask::Mode(_)
                | Ask::Add(_)
                | Ask::Requote(_)
                | Ask::TickFix(_)
                | Ask::Catchup(_)
                | Ask::CatchupPrice(_)
                | Ask::AutoSync(_)
                | Ask::Maker(_)
                | Ask::Ioc(_)
                | Ask::Final(_)
                | Ask::AheadSwitch(_)
                | Ask::AheadBuy(_)
                | Ask::ApplyRisk(_)
                    if !private =>
                {
                    "跟单参数只能在和机器人的私信里修改，请私信机器人。".to_owned()
                }
                Ask::Ratio(_)
                | Ask::Fixed(_)
                | Ask::Instant(_)
                | Ask::Cap(_)
                | Ask::Shrink(_)
                | Ask::Wait(_)
                | Ask::Chase(_)
                | Ask::ChasePct(_)
                | Ask::Mode(_)
                | Ask::Add(_)
                | Ask::Requote(_)
                | Ask::TickFix(_)
                | Ask::Catchup(_)
                | Ask::CatchupPrice(_)
                | Ask::AutoSync(_)
                | Ask::Maker(_)
                | Ask::Ioc(_)
                | Ask::Final(_)
                | Ask::AheadSwitch(_)
                | Ask::AheadBuy(_)
                | Ask::ApplyRisk(_)
                    if self.settings.is_none() =>
                {
                    "跟单参数只能由常驻进程修改，请在运行机器人的服务器上操作。".to_owned()
                }
                Ask::Ratio(_)
                | Ask::Fixed(_)
                | Ask::Instant(_)
                | Ask::Cap(_)
                | Ask::Shrink(_)
                | Ask::Wait(_)
                | Ask::Chase(_)
                | Ask::ChasePct(_)
                | Ask::Mode(_)
                | Ask::Add(_)
                | Ask::Requote(_)
                | Ask::TickFix(_)
                | Ask::Catchup(_)
                | Ask::CatchupPrice(_)
                | Ask::AutoSync(_)
                | Ask::Maker(_)
                | Ask::Ioc(_)
                | Ask::Final(_)
                | Ask::AheadSwitch(_)
                | Ask::AheadBuy(_) => {
                    let (cfg, _) = self.settings.as_deref().context("缺少设置")?;
                    let (reply, plan) = match &asked {
                        Ask::Ratio(arg) => preview_ratio(c, cfg, arg, message)?,
                        Ask::Fixed(arg) => preview_fixed(c, cfg, arg, message)?,
                        Ask::Instant(arg) => preview_instant(c, cfg, arg, message)?,
                        Ask::Cap(arg) => preview_cap(c, cfg, arg, message)?,
                        Ask::Shrink(arg) => preview_shrink(c, cfg, arg, message)?,
                        Ask::Wait(arg) => preview_wait(c, cfg, arg, message)?,
                        Ask::Chase(arg) => preview_chase(c, cfg, arg, message)?,
                        Ask::ChasePct(arg) => preview_chase_pct(c, cfg, arg, message)?,
                        Ask::Mode(arg) => preview_mode(c, cfg, arg, message)?,
                        Ask::Add(arg) => preview_add(c, cfg, arg, message)?,
                        Ask::Requote(arg) => preview_requote(c, cfg, arg, message)?,
                        Ask::TickFix(arg) => preview_tickfix(c, cfg, arg, message)?,
                        Ask::Catchup(arg) => preview_catchup(c, cfg, arg, message)?,
                        Ask::CatchupPrice(arg) => preview_catchup_price(c, cfg, arg, message)?,
                        Ask::AutoSync(arg) => preview_autosync(c, cfg, arg, message)?,
                        Ask::Maker(arg) => preview_maker(c, cfg, arg, message)?,
                        Ask::Ioc(arg) => preview_ioc(c, cfg, arg, message)?,
                        Ask::Final(arg) => preview_final(c, cfg, arg, message)?,
                        Ask::AheadSwitch(arg) => preview_ahead(c, cfg, arg, message)?,
                        Ask::AheadBuy(arg) => preview_aheadbuy(c, cfg, arg, message)?,
                        _ => unreachable!(),
                    };
                    if let Some((base, next)) = plan {
                        let tag = format!("{RISK_CONFIRM_TAG}:{message}");
                        db::put(c, &waiting_key, &(tag.as_str(), time))?;
                        db::put(c, &plan_key, &json!({"base": base, "new": next}))?;
                        key = format!("{key}:{tag}");
                    }
                    reply
                }
                Ask::ApplyRisk(code) => {
                    let matched = code.is_some_and(|id| {
                        let tag = format!("{RISK_CONFIRM_TAG}:{id}");
                        asked_for(&tag)
                    });
                    let parsed = if matched {
                        planned.and_then(|v| {
                            let base: Risk = serde_json::from_value(v["base"].clone()).ok()?;
                            let next: Risk = serde_json::from_value(v["new"].clone()).ok()?;
                            Some((base, next))
                        })
                    } else {
                        None
                    };
                    match parsed {
                        Some((base, next)) => {
                            let (cfg, _) = self.settings.as_deref().context("缺少设置")?;
                            match risk::change_from_telegram(c, cfg, &base, &next, user, time) {
                                Ok(lines) => {
                                    format!("已保存，下一笔决策起生效：\n{}", lines.join("\n"))
                                }
                                Err(e) => match e.downcast_ref::<Refused>() {
                                    Some(why) => format!("没有保存：{}", why.0),
                                    None => return Err(e),
                                },
                            }
                        }
                        None => format!(
                            "没有保存：请先点“跟单开关”或发送 /mode、/ratio、/fixed、/instant 等指令，再在 60 秒内点最新核对消息里的“{RISK_CONFIRM_BUTTON}”按钮。"
                        ),
                    }
                }
                Ask::Clear(_) | Ask::Only(_) | Ask::ApplyClear(..) if !private => {
                    "跟单名单只能在和机器人的私信里修改，请私信机器人。".to_owned()
                }
                Ask::Clear(_) | Ask::Only(_) | Ask::ApplyClear(..) if self.settings.is_none() => {
                    "跟单名单只能由常驻进程修改，请在运行机器人的服务器上操作。".to_owned()
                }
                Ask::Clear(arg) if !arg.is_empty() && !everybody(&arg) => {
                    "清空整个跟单名单发 /clear，后面不用写地址。\n只取消某几个：/unfollow 地址。只跟一个、其余全部取消：/only 地址 5%。没有保存任何改动。"
                        .to_owned()
                }
                asked @ (Ask::Clear(_) | Ask::Only(_)) => {
                    let (cfg, w) = self.settings.as_deref().context("缺少设置")?;
                    let (only, tag) = match &asked {
                        Ask::Only(arg) => (Some(arg.as_str()), ONLY_CONFIRM_TAG),
                        _ => (None, CLEAR_CONFIRM_TAG),
                    };
                    let (reply, plan) = clear_checked(c, cfg, w, only, (message, time))?;
                    if let Some(plan) = plan {
                        let tag = format!("{tag}:{message}");
                        db::put(c, &waiting_key, &(tag.as_str(), time))?;
                        db::put(c, &plan_key, &plan)?;
                        key = format!("{key}:{tag}");
                    }
                    reply
                }
                Ask::ApplyClear(only, code) => {
                    let (tag, button, first) = if only {
                        (ONLY_CONFIRM_TAG, ONLY_CONFIRM_BUTTON, "发送 /only 和地址")
                    } else {
                        (
                            CLEAR_CONFIRM_TAG,
                            CLEAR_CONFIRM_BUTTON,
                            "点“清空跟单”或发送 /clear",
                        )
                    };
                    let matched = code.is_some_and(|id| asked_for(&format!("{tag}:{id}")));
                    match planned.filter(|_| matched) {
                        Some(plan) => {
                            let (cfg, w) = self.settings.as_deref().context("缺少设置")?;
                            let saved = all_or_nothing(c, || {
                                list_saved(c, cfg, w, &plan, true, (user, time))
                            });
                            match saved {
                                Ok(told) => told,
                                // Checked again in this transaction: the lists or the
                                // settings can have changed since.
                                Err(e) => match e.downcast_ref::<Refused>() {
                                    Some(why) => format!("没有保存：{}", why.0),
                                    None => return Err(e),
                                },
                            }
                        }
                        None => format!(
                            "没有保存：要先{first}，再在 60 秒内点最新核对消息里的“{button}”按钮。需要的话请重新发送。"
                        ),
                    }
                }
                Ask::Change(mode) | Ask::Apply(mode, _) | Ask::Prompt(mode) | Ask::Reply(mode)
                    if !private =>
                {
                    format!(
                        "{}只能在和机器人的私信里修改，请私信机器人。",
                        mode.list()
                    )
                }
                Ask::Paste(mode) if !private => {
                    format!(
                        "{}只能在和机器人的私信里修改，请私信机器人。",
                        mode.list()
                    )
                }
                Ask::Change(mode) | Ask::Apply(mode, _) | Ask::Prompt(mode) | Ask::Reply(mode)
                    if self.settings.is_none() =>
                {
                    format!(
                        "{}只能由常驻进程处理，请在运行机器人的服务器上操作。",
                        mode.title()
                    )
                }
                Ask::Paste(mode) if self.settings.is_none() => {
                    format!("{}只能由常驻进程修改。", mode.list())
                }
                Ask::Prompt(mode) => {
                    let (cfg, w) = self.settings.as_deref().context("缺少设置")?;
                    key = format!("{key}:{}", mode.ask_tag());
                    prompt(c, cfg, w, mode, time)?
                }
                Ask::Change(mode) | Ask::Reply(mode) | Ask::Paste(mode) => {
                    let (cfg, w) = self.settings.as_deref().context("缺少设置")?;
                    let (reply, plan) = checked(c, cfg, w, mode, text, (message, time))?;
                    if let Some(plan) = plan {
                        let tag = format!("{}:{message}", mode.tag());
                        db::put(c, &waiting_key, &(tag.as_str(), time))?;
                        db::put(c, &plan_key, &plan)?;
                        key = format!("{key}:{tag}");
                    }
                    reply
                }
                Ask::Apply(mode, code) => {
                    let matched = code.is_some_and(|id| {
                        let tag = format!("{}:{id}", mode.tag());
                        asked_for(&tag)
                    });
                    let parsed = if matched {
                        planned.and_then(|v| {
                            let items: Vec<Item> =
                                serde_json::from_value(v["items"].clone()).ok()?;
                            let revision =
                                v["revision"].as_str().filter(|s| !s.is_empty())?.to_owned();
                            Some((items, revision, v))
                        })
                    } else {
                        None
                    };
                    match parsed {
                        Some((items, revision, plan)) => {
                            let (cfg, w) = self.settings.as_deref().context("缺少设置")?;
                            let by = By::Telegram(user);
                            let saved = if mode.funding() {
                                let remove = mode == Mode::Unfund;
                                crate::monitor::funders_change(
                                    c, cfg, w, &items, remove, by, time, &revision,
                                )
                                .map(|_| {
                                    let most = crate::monitor::MOST_FUNDERS;
                                    crate::monitor::funders(c).map(|list| {
                                        format!(
                                            "已保存。现在盯 {} 个你添加的资金钱包（最多 {most} 个）。",
                                            list.len()
                                        )
                                    })
                                })
                            } else if mode.polymarket() {
                                let remove = mode.removes();
                                crate::poly::change(c, cfg, &items, remove, by, time, &revision)
                                    .map(|_| {
                                        crate::poly::accounts(c).map(|list| {
                                            let copied = list.values().filter(|x| x.follow).count();
                                            format!(
                                                "已保存。现在跟单 {copied} 个 Poly 账号，只观察 {} 个。",
                                                list.len() - copied
                                            )
                                        })
                                    })
                            } else {
                                // With the ratios written after the addresses, or neither.
                                all_or_nothing(c, || {
                                    list_saved(c, cfg, w, &plan, false, (user, time))
                                })
                                .map(Ok)
                            };
                            match saved {
                                Ok(told) => told?,
                                // Checked again in this transaction: the list or the graph can
                                // have changed since.
                                Err(e) => match e.downcast_ref::<Refused>() {
                                    Some(why) => format!("没有保存：{}", why.0),
                                    None => return Err(e),
                                },
                            }
                        }
                        None => format!(
                            "没有保存：要先发送 {} 和地址，再在 60 秒内点最新核对消息里的“{}”按钮。需要的话请重新发送。",
                            mode.command(),
                            mode.confirm_button()
                        ),
                    }
                }
            };
            // Reply only to the chat issuing the command.
            if db::emit(c, &key, "机器人状态", time, &text)? {
                c.execute(
                    "DELETE FROM delivery WHERE alert=? AND chat!=?",
                    params![key, chat],
                )?;
            }
            Ok(true)
        })
    }
    /// The process that runs the bot passes in how to build its pages.
    pub fn with_pages(mut self, pages: Pages) -> Self {
        self.pages = Some(pages);
        self
    }
    /// And the settings a change of the follow list is checked against.
    pub fn with_settings(mut self, cfg: Config, w: Watchlist) -> Self {
        self.settings = Some(Arc::new((cfg, w)));
        self
    }
    /// A page on one snapshot of the ledger. It never fails the command: an error, or
    /// a bug that panics, becomes the reply. A command that failed would be fetched
    /// again, and fail again, after every restart.
    fn page(&self, db: &mut Connection, page: Page) -> String {
        let Some(pages) = &self.pages else {
            return format!("{}只能在常驻进程里使用", page.title());
        };
        crate::check::snapshot(db, |c| pages(c, page))
            .unwrap_or_else(|e| format!("{}没有完成：{e:#}", page.title()))
    }
    /// Single-wallet performance & activity detail for `/wallet <query>`, built on one snapshot.
    fn wallet_detail(&self, db: &mut Connection, query: &str) -> String {
        let Some(settings) = &self.settings else {
            return "单钱包详情只能在常驻进程里使用".to_owned();
        };
        let (cfg, w) = settings.as_ref();
        crate::check::snapshot(db, |c| crate::review::wallet_page(c, cfg, w, query, now()))
            .unwrap_or_else(|e| format!("单钱包详情没有完成：{e:#}"))
    }
    /// Dated review for `/review <day>`, built on one snapshot.
    fn review_day(&self, db: &mut Connection, arg: &str) -> String {
        let Some(settings) = &self.settings else {
            return "按日期复盘只能在常驻进程里使用".to_owned();
        };
        let (cfg, w) = settings.as_ref();
        crate::check::snapshot(db, |c| crate::review::page_for(c, cfg, w, arg, now()))
            .unwrap_or_else(|e| format!("复盘没有完成：{e:#}"))
    }
    /// Missed-copy diagnostic for `/missed <day|wallet>`, built on one snapshot.
    fn missed_detail(&self, db: &mut Connection, arg: &str) -> String {
        let Some(settings) = &self.settings else {
            return "未跟排查只能在常驻进程里使用".to_owned();
        };
        let (cfg, w) = settings.as_ref();
        crate::check::snapshot(db, |c| crate::review::missed_page(c, cfg, w, arg, now()))
            .unwrap_or_else(|e| format!("未跟排查没有完成：{e:#}"))
    }
    /// 份额核对 for `/shares [day]`, built on one snapshot.
    fn shares_view(&self, db: &mut Connection, arg: &str) -> String {
        let Some(settings) = &self.settings else {
            return "份额核对只能在常驻进程里使用".to_owned();
        };
        let (cfg, w) = settings.as_ref();
        crate::check::snapshot(db, |c| crate::review::shares_page(c, cfg, w, arg, now()))
            .unwrap_or_else(|e| format!("份额核对没有完成：{e:#}"))
    }
    /// 提前看 for `/ahead [day]`, built on one snapshot.
    fn ahead_view(&self, db: &mut Connection, arg: &str) -> String {
        let Some(settings) = &self.settings else {
            return "提前看只能在常驻进程里使用".to_owned();
        };
        let (cfg, w) = settings.as_ref();
        crate::check::snapshot(db, |c| {
            let on = Risk::watches_ahead(c)?;
            let copied = crate::follow::copied(c, cfg, w)?;
            crate::ahead::page(c, on, &copied, arg, now())
        })
        .unwrap_or_else(|e| format!("提前看没有完成：{e:#}"))
    }
    /// Current copy-sizing and trigger settings for `/settings`, built on one snapshot.
    fn settings_view(&self, db: &mut Connection) -> String {
        let Some(settings) = &self.settings else {
            return "跟单设置只能在常驻进程里使用".to_owned();
        };
        let (cfg, _) = settings.as_ref();
        crate::check::snapshot(db, |c| settings_page(c, cfg))
            .unwrap_or_else(|e| format!("跟单设置没有完成：{e:#}"))
    }
    /// Interactive 4-switch status panel for `/switches` or `跟单开关`, built on one snapshot.
    fn switches_view(&self, db: &mut Connection, private: bool) -> String {
        let Some(settings) = &self.settings else {
            return "跟单开关只能在常驻进程里使用".to_owned();
        };
        let (cfg, _) = settings.as_ref();
        crate::check::snapshot(db, |c| switches_page(c, cfg, private))
            .unwrap_or_else(|e| format!("跟单开关没有完成：{e:#}"))
    }
    /// All followed / custom-ratio wallets list for `/wratios`, built on one snapshot.
    fn wratios_view(&self, db: &mut Connection) -> String {
        let Some(settings) = &self.settings else {
            return "单钱包比例列表只能在常驻进程里使用".to_owned();
        };
        let (cfg, w) = settings.as_ref();
        crate::check::snapshot(db, |c| wallet_ratios_page(c, cfg, w, now()))
            .unwrap_or_else(|e| format!("单钱包比例列表查询没有完成：{e:#}"))
    }
    /// Single-wallet ratio detail (or usage help when empty) for `/wratio [target]`.
    fn wratio_query_view(&self, db: &mut Connection, arg: &str) -> String {
        let q = arg.trim();
        if q.is_empty() {
            return "单钱包跟单比例用法：\n\
                • /wratios — 查看全部跟单及独立比例钱包\n\
                • /wratio 地址或名称 — 查看单个钱包生效比例与风控上限\n\
                • /wratio 地址或名称 10% — 私信设置独立跟单比例\n\
                • /wratio 地址或名称 default — 私信恢复全局默认比例（保留其余风控）"
                .to_owned();
        }
        let Some(settings) = &self.settings else {
            return "单钱包比例详情只能在常驻进程里使用".to_owned();
        };
        let (cfg, w) = settings.as_ref();
        crate::check::snapshot(db, |c| wallet_ratio_detail_page(c, cfg, w, q, now()))
            .unwrap_or_else(|e| format!("单钱包比例查询没有完成：{e:#}"))
    }
    /// Active TargetNetPosition tracking summary for `/tracking [wallet]`.
    fn tracking_view(&self, db: &mut Connection, filter: &str) -> String {
        let Some(settings) = &self.settings else {
            return "净持仓跟踪只能在常驻进程里使用".to_owned();
        };
        let (cfg, _) = settings.as_ref();
        crate::check::snapshot(db, |c| {
            crate::net_pos::format_tracking_page(c, cfg, filter, now())
        })
        .unwrap_or_else(|e| format!("净持仓跟踪查询没有完成：{e:#}"))
    }
    /// Pending missed-fill catch-up queue for `/gaps [页码]`.
    fn gaps_view(&self, db: &mut Connection, arg: &str) -> String {
        let Some(settings) = &self.settings else {
            return "漏单待补队列只能在常驻进程里使用".to_owned();
        };
        let (cfg, _) = settings.as_ref();
        crate::check::snapshot(db, |c| {
            crate::net_pos::format_gaps_page_paged(c, cfg, arg, now())
        })
        .unwrap_or_else(|e| format!("漏单待补队列查询没有完成：{e:#}"))
    }
    fn monitor_view(&self, db: &mut Connection) -> String {
        let Some(settings) = &self.settings else {
            return "监控统计只能在常驻进程里使用".to_owned();
        };
        let (cfg, w) = settings.as_ref();
        crate::check::snapshot(db, |c| crate::tier::monitor_page(c, cfg, w, now()))
            .unwrap_or_else(|e| format!("监控统计没有完成：{e:#}"))
    }
    fn active_view(&self, db: &mut Connection) -> String {
        let Some(settings) = &self.settings else {
            return "活跃钱包列表只能在常驻进程里使用".to_owned();
        };
        let (cfg, w) = settings.as_ref();
        crate::check::snapshot(db, |c| crate::tier::active_page(c, cfg, w, now()))
            .unwrap_or_else(|e| format!("活跃钱包列表没有完成：{e:#}"))
    }
    fn sleeping_view(&self, db: &mut Connection) -> String {
        let Some(settings) = &self.settings else {
            return "休眠钱包列表只能在常驻进程里使用".to_owned();
        };
        let (cfg, w) = settings.as_ref();
        crate::check::snapshot(db, |c| crate::tier::sleeping_page(c, cfg, w, now()))
            .unwrap_or_else(|e| format!("休眠钱包列表没有完成：{e:#}"))
    }
    fn balance_view(&self, db: &mut Connection) -> String {
        let Some(settings) = &self.settings else {
            return "资金余额只能在常驻进程里使用".to_owned();
        };
        let (cfg, w) = settings.as_ref();
        crate::check::snapshot(db, |c| crate::check::balance_page(c, cfg, w, now()))
            .unwrap_or_else(|e| format!("资金余额没有完成：{e:#}"))
    }
    fn positions_view(&self, db: &mut Connection) -> String {
        let Some(settings) = &self.settings else {
            return "当前持仓只能在常驻进程里使用".to_owned();
        };
        let (cfg, w) = settings.as_ref();
        crate::check::snapshot(db, |c| crate::check::positions_page(c, cfg, w, now()))
            .unwrap_or_else(|e| format!("当前持仓没有完成：{e:#}"))
    }
    fn pnl_view(&self, db: &mut Connection) -> String {
        let Some(settings) = &self.settings else {
            return "收益概览只能在常驻进程里使用".to_owned();
        };
        let (cfg, w) = settings.as_ref();
        crate::check::snapshot(db, |c| crate::review::pnl_page(c, cfg, w, now()))
            .unwrap_or_else(|e| format!("收益概览没有完成：{e:#}"))
    }
    fn risk_view(&self, db: &mut Connection) -> String {
        let Some(settings) = &self.settings else {
            return "风控详情只能在常驻进程里使用".to_owned();
        };
        let (cfg, w) = settings.as_ref();
        crate::check::snapshot(db, |c| crate::check::risk_page(c, cfg, w, now()))
            .unwrap_or_else(|e| format!("风控详情没有完成：{e:#}"))
    }
    fn latency_view(&self, db: &mut Connection) -> String {
        let Some(settings) = &self.settings else {
            return "延迟诊断只能在常驻进程里使用".to_owned();
        };
        let (_, w) = settings.as_ref();
        crate::check::snapshot(db, |c| crate::check::latency_page(c, w, now()))
            .unwrap_or_else(|e| format!("延迟诊断没有完成：{e:#}"))
    }
    /// Fill the menu button's list, for the allowed chats only. Telegram keeps the list,
    /// so a failure here only waits for the next start; typed commands work regardless.
    async fn publish_menu(&self) {
        let commands: Vec<Value> = MENU
            .iter()
            .map(|(command, description)| json!({"command":command,"description":description}))
            .collect();
        let mut failed = 0;
        for chat in &self.chats {
            let list = json!({"commands":commands,"scope":{"type":"chat","chat_id":chat}});
            if self.call("setMyCommands", list).await.is_err() {
                failed += 1;
            }
        }
        if failed > 0 {
            eprintln!("Telegram 菜单有 {failed} 个聊天没有设置成功，直接发送指令不受影响");
        }
    }
    pub async fn run_commands(&self, path: &Path) -> Result<()> {
        ensure!(self.poll, "Telegram 指令没有启用");
        self.poll_commands(db::open(path)?).await
    }
    async fn poll_commands(&self, c: Connection) -> Result<()> {
        let db = Arc::new(std::sync::Mutex::new(c));
        // Apart from the polling loop, which must not wait for it.
        let menu = self.clone();
        tokio::spawn(async move { menu.publish_menu().await });
        // An offset confirms every update below it, and Telegram then deletes them. Kept
        // between batches, it would also delete an update whose id restarted below it.
        // So it is sent once, to confirm the batch just handled, and then dropped.
        let mut confirm: Option<i64> = None;
        let mut unhealthy = false;
        let mut fail_streak: u32 = 0;
        let mut retry = db::Retry::new("Telegram 指令");
        let mut named: Option<Instant> = None;
        let poll_why = "why:Telegram 指令";
        loop {
            if self.name.get().is_none()
                && named.is_none_or(|t| t.elapsed() >= Duration::from_secs(60))
            {
                named = Some(Instant::now());
                if let Ok(me) = self.call("getMe", json!({})).await
                    && let Some(name) = me["username"].as_str()
                {
                    let _ = self.name.set(name.to_owned());
                }
            }
            let mut ask = json!({"timeout":8,"allowed_updates":["message"]});
            if let Some(offset) = confirm {
                ask["offset"] = json!(offset);
            }
            match self.call("getUpdates", ask).await {
                Ok(Value::Array(items)) => {
                    // The offset just sent has confirmed the batch before.
                    confirm = None;
                    fail_streak = 0;
                    if unhealthy {
                        let db = db.clone();
                        let res = tokio::task::spawn_blocking(move || {
                            let mut c = db
                                .lock()
                                .map_err(|_| anyhow::anyhow!("Telegram 指令数据库连接锁异常"))?;
                            db::write(&mut c, |c| {
                                db::put(c, POLL_HEALTH, &true)?;
                                c.execute("DELETE FROM kv WHERE key=?", [poll_why])?;
                                Ok(())
                            })
                        })
                        .await
                        .context("Telegram 指令健康状态写入异常")?;
                        if retry.step(res)?.is_some() {
                            unhealthy = false;
                        }
                    }
                    let mut handled = true;
                    for update in &items {
                        let (bot, db, upd) = (self.clone(), db.clone(), update.clone());
                        let res = tokio::task::spawn_blocking(move || {
                            let mut c = db
                                .lock()
                                .map_err(|_| anyhow::anyhow!("Telegram 指令数据库连接锁异常"))?;
                            bot.handle(&mut c, &upd)
                        })
                        .await
                        .context("Telegram 指令处理任务异常")?;
                        if retry.step(res)?.is_none() {
                            handled = false;
                            break;
                        }
                    }
                    // Confirm a batch only once all of it was handled. Otherwise Telegram
                    // sends it again, and `handle` knows the commands it already ran.
                    if handled {
                        confirm = items
                            .iter()
                            .filter_map(|u| u["update_id"].as_i64())
                            .max()
                            .map(|id| id.saturating_add(1));
                    } else {
                        sleep(Duration::from_secs(1)).await
                    }
                }
                Err(SendResult::Retry(delay, why)) => {
                    fail_streak = fail_streak.saturating_add(1);
                    if fail_streak >= 3 && !unhealthy {
                        let db = db.clone();
                        let reason = format!("轮询连续失败（{why}）");
                        let res = tokio::task::spawn_blocking(move || {
                            let mut c = db
                                .lock()
                                .map_err(|_| anyhow::anyhow!("Telegram 指令数据库连接锁异常"))?;
                            db::write(&mut c, |c| {
                                db::put(c, POLL_HEALTH, &false)?;
                                db::put(c, poll_why, &reason)?;
                                Ok(())
                            })
                        })
                        .await
                        .context("Telegram 指令健康状态写入异常")?;
                        if retry.step(res)?.is_some() {
                            unhealthy = true;
                        }
                    }
                    sleep(Duration::from_secs(delay.max(3))).await
                }
                Err(SendResult::Rejected(409)) => {
                    // Another program polls this token, or a webhook is set. A /pause or
                    // /emergency can then reach that program instead of this one.
                    unhealthy = true;
                    let db = db.clone();
                    let res = tokio::task::spawn_blocking(move || {
                        let mut c = db
                            .lock()
                            .map_err(|_| anyhow::anyhow!("Telegram 指令数据库连接锁异常"))?;
                        db::write(&mut c, |c| {
                            db::put(c, POLL_HEALTH, &false)?;
                            db::put(c, poll_why, &"另一程序或 webhook 占用了同一个机器人（HTTP 409）")?;
                            let t = now();
                            // One alert an hour while it lasts.
                            db::emit(
                                c,
                                &format!("tg_conflict:{}", t / 3_600_000),
                                "机器人状态",
                                t,
                                "Telegram 指令冲突：另一个程序正在用同一个机器人接收指令，/pause 和 /emergency 可能被它收走。请只让一个服务接收指令，例如停止模拟服务。",
                            )?;
                            Ok(())
                        })
                    })
                    .await
                    .context("Telegram 冲突落库任务异常")?;
                    retry.step(res)?;
                    sleep(Duration::from_secs(3)).await
                }
                other => {
                    eprintln!("Telegram 指令轮询失败，请检查 Bot 配置");
                    let reason = match other {
                        Err(SendResult::Rejected(code)) => {
                            format!("Telegram 拒绝轮询（HTTP {code}），请检查 Bot Token")
                        }
                        _ => "Telegram 轮询返回异常响应".to_owned(),
                    };
                    let db = db.clone();
                    let res = tokio::task::spawn_blocking(move || {
                        let mut c = db
                            .lock()
                            .map_err(|_| anyhow::anyhow!("Telegram 指令数据库连接锁异常"))?;
                        db::write(&mut c, |c| {
                            db::put(c, POLL_HEALTH, &false)?;
                            db::put(c, poll_why, &reason)?;
                            Ok(())
                        })
                    })
                    .await
                    .context("Telegram 指令健康状态写入异常")?;
                    if retry.step(res)?.is_some() {
                        unhealthy = true;
                    }
                    sleep(Duration::from_secs(30)).await
                }
            }
            sleep(Duration::from_millis(200)).await
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::{BTreeMap, VecDeque};
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
    };

    #[test]
    fn secret_files_are_read_whole_up_to_a_limit() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("token");
        fs::write(&path, format!("  {}\n", "a".repeat(4000)))?;
        assert_eq!(secret_file(&path, "T")?.trim(), "a".repeat(4000));
        fs::write(&path, "a".repeat(4097))?;
        let err = secret_file(&path, "T").unwrap_err();
        assert_eq!(err.to_string(), "T_FILE 超过 4096 字节");
        for unreadable in [dir.path().join("missing"), dir.path().to_path_buf()] {
            let err = secret_file(&unreadable, "T").unwrap_err();
            assert_eq!(err.to_string(), "T_FILE 不可读");
        }
        // An endless device stops at the limit.
        #[cfg(target_os = "linux")]
        assert!(secret_file(Path::new("/dev/zero"), "T").is_err());
        Ok(())
    }
    #[test]
    fn chat_setup_reveals_only_ids_without_authorizing_or_echoing_text() {
        let update = json!({"message":{"chat":{"id":-10,"title":"secret"},"from":{"id":15},"text":"/start","date":50}});
        let other = json!({"message":{"chat":{"id":3},"from":{"id":4},"text":"irrelevant"}});
        let result = Bot::chat_summary(&json!([update, other, update]));
        assert_eq!(
            result,
            json!({"candidates":[{"chat_id":-10,"user_id":15,"time_utc_seconds":50}],"auto_authorized":false})
        );
    }
    #[test]
    fn risk_and_deposit_alerts_preempt_split_fill_backlog() -> Result<()> {
        let mut c = db::memory()?;
        let bot = test_bot()?;
        for (id, kind) in [
            ("1", "模拟跟单"),
            ("2", "余额超线"),
            ("3", "紧急停止"),
            ("4", crate::check::STILL_PAUSED),
            // Shares that cannot be queued for sale and a fee that is out of line: both
            // come with a pause and wait for a person.
            ("5", "退出队列已满"),
            ("6", "异常手续费告警"),
            ("7", "持仓比例偏离提醒"),
            // A position the person took over, and accounts that are no longer watched.
            ("8", "手动接管已有持仓"),
            ("9", "监控覆盖异常"),
            // Whom the bot follows on Polymarket was changed, with real money maybe, and an
            // address that is no account there.
            ("10", "Poly 名单已修改"),
            ("11", "Poly 地址待核对"),
        ] {
            db::emit(&c, id, kind, 0, kind)?;
        }
        for id in ["3", "4", "5", "6", "8", "10", "2", "7", "9", "11", "1"] {
            let job = bot.claim(&mut c, 0)?.unwrap();
            assert_eq!(job.id, id);
            bot.finish(&c, &job, SendResult::Sent, 1)?;
        }
        Ok(())
    }
    fn test_bot() -> Result<Bot> {
        let mut bot = Bot::preview(&Config::load("config.json")?)?;
        bot.users = vec![7];
        bot.chats = vec![-17, 42];
        bot.poll = true;
        bot.scope = "tg_cmd:local".into();
        Ok(bot)
    }
    async fn server(
        responses: Vec<(u16, Value)>,
    ) -> Result<(String, tokio::task::JoinHandle<Vec<Value>>)> {
        let (url, task) = api_server(
            responses
                .into_iter()
                .map(|(code, body)| ("sendmessage", code, body))
                .collect(),
        )
        .await?;
        let bodies = tokio::spawn(async move {
            let requests = task.await.unwrap();
            requests.into_iter().map(|(_, body)| body).collect()
        });
        Ok((url, bodies))
    }
    /// A stand-in for the Bot API. Each method answers from its own queue, in order.
    /// A request for a method whose queue has run out waits unanswered, so calls made
    /// side by side may arrive in any order. Any other method fails the test. Returns
    /// the answered requests, as (method, body) in arrival order, once all are answered.
    async fn api_server(
        responses: Vec<(&'static str, u16, Value)>,
    ) -> Result<(String, tokio::task::JoinHandle<Vec<(String, Value)>>)> {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await?;
        let url = format!("http://{}/local", listener.local_addr()?);
        let mut queues: BTreeMap<String, VecDeque<(u16, Value)>> = BTreeMap::new();
        for (method, code, body) in responses {
            queues
                .entry(method.into())
                .or_default()
                .push_back((code, body));
        }
        let task = tokio::spawn(async move {
            let mut requests = Vec::new();
            let mut unanswered = Vec::new();
            while queues.values().any(|queue| !queue.is_empty()) {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut data = vec![];
                let (method, body) = loop {
                    let mut buf = [0; 2048];
                    let len = stream.read(&mut buf).await.unwrap();
                    assert!(len > 0);
                    data.extend_from_slice(&buf[..len]);
                    let Some(end) = data.windows(4).position(|x| x == b"\r\n\r\n") else {
                        continue;
                    };
                    let headers = std::str::from_utf8(&data[..end])
                        .unwrap()
                        .to_ascii_lowercase();
                    let n: usize = headers
                        .lines()
                        .find_map(|h| h.strip_prefix("content-length: "))
                        .unwrap()
                        .parse()
                        .unwrap();
                    if data.len() >= end + 4 + n {
                        let method = headers
                            .strip_prefix("post /local/")
                            .and_then(|rest| rest.split_once(' '))
                            .unwrap()
                            .0
                            .to_owned();
                        break (method, serde_json::from_slice(&data[end + 4..]).unwrap());
                    }
                };
                let queue = queues.get_mut(&method).expect("unexpected Bot API method");
                let Some((code, answer)) = queue.pop_front() else {
                    unanswered.push(stream);
                    continue;
                };
                requests.push((method, body));
                let answer = answer.to_string();
                stream.write_all(format!("HTTP/1.1 {code} test\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{answer}",answer.len()).as_bytes()).await.unwrap();
            }
            requests
        });
        Ok((url, task))
    }
    #[tokio::test]
    async fn bot_api_retries_only_undelivered_recipient_after_restart() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let path = tmp.path().join("alerts.sqlite");
        let mut c = db::open(&path)?;
        let mut bot = test_bot()?;
        let ok = json!({"ok":true,"result":{"message_id":78}});
        let (base, task) = server(vec![
            (429, json!({"ok":false,"parameters":{"retry_after":12}})),
            (200, ok.clone()),
            (200, ok),
        ])
        .await?;
        bot.base = base;
        bot.install(&c)?;
        db::write(&mut c, |c| {
            assert!(db::emit(c, "notice", "余额", 0, "充值超过 1000 U")?);
            assert!(!db::emit(c, "notice", "余额", 0, "重复")?);
            Ok(())
        })?;
        let j = bot.claim(&mut c, 0)?.unwrap();
        let res = bot.send(&j).await;
        assert_eq!(res, SendResult::Retry(12, 429));
        bot.finish(&c, &j, res, 1)?;
        let j2 = bot.claim(&mut c, 2)?.unwrap();
        assert_ne!(j.chat, j2.chat);
        bot.finish(&c, &j2, bot.send(&j2).await, 3)?;
        drop(c);
        let mut c = db::open(&path)?;
        assert!(bot.claim(&mut c, 12000)?.is_none());
        let third = bot.claim(&mut c, 12001)?.unwrap();
        assert_eq!(third.chat, j.chat);
        assert!(bot.claim(&mut db::open(&path)?, 12002)?.is_none());
        bot.finish(&c, &third, bot.send(&third).await, 12003)?;
        assert_eq!(db::notifications(&c)?, json!({"sent":2}));
        let messages = task.await?;
        assert_eq!(messages.len(), 3);
        assert_eq!(messages[0], messages[2]);
        assert_eq!(messages[1]["chat_id"], 42);
        assert!(messages[0]["text"].as_str().unwrap().contains("北京时间"));
        Ok(())
    }
    #[tokio::test]
    async fn preview_is_never_sent_and_permanent_failure_is_terminal() -> Result<()> {
        let mut c = db::memory()?;
        let mut bot = test_bot()?;
        db::emit(&c, "preview", "告警", 0, "本地")?;
        bot.chats = vec![42];
        let (base, task) = server(vec![(403, json!({"ok":false,"error_code":403}))]).await?;
        bot.base = base;
        bot.install(&c)?;
        db::emit(&c, "error", "测试", 0, "测试")?;
        assert!(bot.deliver(&mut c).await?);
        assert!(bot.deliver(&mut c).await?);
        assert!(!bot.deliver(&mut c).await?);
        assert_eq!(task.await?.len(), 1);
        assert_eq!(db::notifications(&c)?, json!({"failed":1,"preview":1}));
        Ok(())
    }
    #[test]
    fn command_authorization_and_repeat_check_are_atomic() -> Result<()> {
        let mut c = db::memory()?;
        let bot = test_bot()?;
        bot.install(&c)?;
        let msg = |id: i64, user: i64, chat: i64, text: &str| json!({"update_id":id,"message":{"message_id":id,"chat":{"id":chat},"from":{"id":user},"text":text}});
        assert!(!bot.handle(&mut c, &msg(1, 7, 123, "/emergency"))?);
        assert!(!bot.handle(&mut c, &msg(2, 77, 42, "/emergency"))?);
        assert!(!bot.handle(&mut c, &msg(3, 7, 42, "/live"))?);
        assert!(!db::flag(&c, "pause")?);
        assert!(bot.handle(&mut c, &msg(4, 7, 42, "/pause"))?);
        assert!(db::flag(&c, "pause")?);
        assert!(!bot.handle(&mut c, &msg(4, 7, 42, "/emergency"))?);
        assert!(!db::flag(&c, "emergency")?);
        assert!(bot.handle(&mut c, &msg(5, 7, 42, "/emergency"))?);
        assert!(db::flag(&c, "emergency")?);
        assert!(!bot.handle(&mut c, &msg(6, 7, 42, "/resume"))?);
        assert!(bot.handle(&mut c, &msg(7, 7, 42, "/status"))?);
        assert_eq!(db::notifications(&c)?, json!({"queued":3}));
        assert_eq!(
            c.query_row("SELECT count(*) FROM delivery WHERE chat!=42", [], |r| r
                .get::<_, i64>(0))?,
            0
        );
        Ok(())
    }
    #[test]
    fn commands_survive_an_update_id_restart_and_accept_the_bot_name() -> Result<()> {
        let mut c = db::memory()?;
        let bot = test_bot()?;
        bot.install(&c)?;
        let msg = |update: i64, message: i64, text: &str| json!({"update_id":update,"message":{"message_id":message,"chat":{"id":42},"from":{"id":7},"text":text}});
        // Before `getMe` fills the bot username, bare commands work but `@OtherBot` mentions are ignored (UX-04).
        assert!(bot.handle(&mut c, &msg(900_000_000, 10, "/status"))?);
        assert!(!bot.handle(&mut c, &msg(4, 109, "/pause@OtherBot"))?);
        assert!(!db::flag(&c, "pause")?);
        let _ = bot.name.set("Predict_Bot".into());
        // A week without updates: Telegram restarts update ids at a random lower number.
        assert!(bot.handle(&mut c, &msg(5, 11, "/pause@Predict_Bot"))?);
        assert!(db::flag(&c, "pause")?);
        // The same message delivered again after a restart is not run twice.
        assert!(!bot.handle(&mut c, &msg(900_000_000, 10, "/status"))?);
        assert!(!bot.handle(&mut c, &msg(6, 11, "/pause@Predict_Bot"))?);
        for text in [
            "/emergency now",
            "/emergency@",
            "/emergency@bad-name",
            "/emergency@OtherBot",
            "/Emergency",
            "emergency",
        ] {
            assert!(!bot.handle(&mut c, &msg(7, 12, text))?, "{text}");
        }
        assert!(!db::flag(&c, "emergency")?);
        assert!(bot.handle(&mut c, &msg(8, 13, " /emergency@Predict_Bot "))?);
        assert!(db::flag(&c, "emergency")?);
        assert_eq!(db::notifications(&c)?, json!({"queued":3}));
        let found = Bot::chat_summary(&json!([
            {"update_id":1,"message":{"message_id":1,"chat":{"id":42},"from":{"id":7},"text":"/start@Predict_Bot","date":1}}
        ]));
        assert_eq!(found["candidates"][0]["chat_id"], 42);
        Ok(())
    }
    /// Sends `text` from `user` in chat 42 as message `id`. Returns the reply and the
    /// labels of the buttons it carries, or None when the bot ignores the message.
    fn tap(
        bot: &Bot,
        c: &mut Connection,
        id: i64,
        user: i64,
        text: &str,
    ) -> Result<Option<(String, Vec<String>)>> {
        let update = json!({"update_id":id,"message":{"message_id":id,"chat":{"id":42},"from":{"id":user},"text":text}});
        if !bot.handle(c, &update)? {
            return Ok(None);
        }
        let reply = format!("{}:42:{id}", bot.scope);
        let (alert, body): (String, String) = c.query_row(
            "SELECT id,body FROM alerts WHERE id=?1 OR substr(id,1,length(?1)+1)=?1||':'",
            [&reply],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        let keyboard = bot.keyboard(&alert).context("命令回复应带按钮")?;
        let labels = keyboard["keyboard"]
            .as_array()
            .unwrap()
            .iter()
            .flat_map(|row| row.as_array().unwrap())
            .map(|button| button["text"].as_str().unwrap().to_owned())
            .collect();
        Ok(Some((body, labels)))
    }
    #[test]
    fn menu_buttons_ask_once_more_before_stopping() -> Result<()> {
        let mut c = db::memory()?;
        let mut bot = test_bot()?;
        let _ = bot.name.set("Predict_Bot".into());
        bot.users = vec![7, 8];
        bot.install(&c)?;
        let main = [
            "状态",
            "全面检查",
            "未跟排查",
            "最近决策",
            "订单持仓",
            "复盘",
            "跟单名单",
            "钱包排行",
            "添加跟单",
            "清空跟单",
            "跟单设置",
            "即时跟单",
            "跟单开关",
            "暂停开仓",
            "紧急停止",
        ];
        let stopped = |c: &Connection| -> Result<(bool, bool)> {
            Ok((db::flag(c, "pause")?, db::flag(c, "emergency")?))
        };
        for (id, text) in [(1, "/menu"), (2, "/start@Predict_Bot")] {
            let (reply, keys) = tap(&bot, &mut c, id, 7, text)?.unwrap();
            assert!(reply.contains("按钮在输入框下方"), "{text}");
            assert_eq!(keys, main);
        }
        let (reply, keys) = tap(&bot, &mut c, 3, 7, " 状态 ")?.unwrap();
        assert!(reply.contains("当前状态") && reply.contains("暂停开仓：否，紧急停止：否"));
        assert_eq!(keys, main);
        // A button only asks.
        let (reply, keys) = tap(&bot, &mut c, 4, 7, "暂停开仓")?.unwrap();
        assert!(reply.starts_with("【模拟 · 机器人状态】") && reply.contains("确认暂停开仓？"));
        assert_eq!(keys, ["确认暂停开仓", "取消"]);
        assert_eq!(stopped(&c)?, (false, false));
        let (reply, keys) = tap(&bot, &mut c, 5, 7, "取消")?.unwrap();
        assert!(reply.contains("已取消"));
        assert_eq!(keys, main);
        // Nothing waits after a cancel, and a confirmation needs its own button first.
        let (reply, _) = tap(&bot, &mut c, 6, 7, "确认暂停开仓")?.unwrap();
        assert!(reply.contains("没有执行"));
        tap(&bot, &mut c, 7, 7, "暂停开仓")?.unwrap();
        let (reply, _) = tap(&bot, &mut c, 8, 7, "确认紧急停止")?.unwrap();
        assert!(reply.contains("没有执行"));
        // That wrong confirmation also ended the wait.
        let (reply, _) = tap(&bot, &mut c, 9, 7, "确认暂停开仓")?.unwrap();
        assert!(reply.contains("没有执行"));
        assert_eq!(stopped(&c)?, (false, false));
        // A confirmation after 60 seconds is too late.
        tap(&bot, &mut c, 10, 7, "暂停开仓")?.unwrap();
        let waiting = "tg_cmd:local:confirm:42:7";
        let (tag, at) = db::get::<(String, i64)>(&c, waiting)?.unwrap();
        assert_eq!(tag, "confirm_pause");
        db::put(&c, waiting, &(tag, at - CONFIRM_MS - 1))?;
        let (reply, _) = tap(&bot, &mut c, 11, 7, "确认暂停开仓")?.unwrap();
        assert!(reply.contains("没有执行"));
        assert_eq!(stopped(&c)?, (false, false));
        tap(&bot, &mut c, 12, 7, "暂停开仓")?.unwrap();
        let (reply, keys) = tap(&bot, &mut c, 13, 7, "确认暂停开仓")?.unwrap();
        assert!(reply.contains("已暂停新开仓"), "{reply}");
        // The status names who paused it and when.
        assert!(
            reply.contains("暂停开仓：是（手动暂停，") && reply.contains("），紧急停止：否"),
            "{reply}"
        );
        assert_eq!(keys, main);
        assert_eq!(stopped(&c)?, (true, false));
        // A confirmation counts only from the person who asked.
        let (_, keys) = tap(&bot, &mut c, 14, 7, "紧急停止")?.unwrap();
        assert_eq!(keys, ["确认紧急停止", "取消"]);
        let (reply, _) = tap(&bot, &mut c, 15, 8, "确认紧急停止")?.unwrap();
        assert!(reply.contains("没有执行"));
        assert!(tap(&bot, &mut c, 16, 77, "确认紧急停止")?.is_none());
        // Other text is not a button and leaves the wait alone.
        assert!(tap(&bot, &mut c, 17, 7, "紧急")?.is_none());
        assert_eq!(stopped(&c)?, (true, false));
        let (reply, keys) = tap(&bot, &mut c, 18, 7, "确认紧急停止")?.unwrap();
        assert!(reply.contains("已冻结全部自动动作") && reply.contains("紧急停止：是"));
        assert_eq!(keys, main);
        assert_eq!(stopped(&c)?, (true, true));
        // A repeat delivery runs nothing twice, and nothing is left waiting.
        assert!(tap(&bot, &mut c, 18, 7, "确认紧急停止")?.is_none());
        assert!(db::get::<(String, i64)>(&c, waiting)?.is_none());
        // `/help` used to get no answer at all.
        let (reply, keys) = tap(&bot, &mut c, 19, 7, "/help")?.unwrap();
        assert!(reply.contains("按钮在输入框下方"), "{reply}");
        assert_eq!(keys, main);
        assert_eq!(
            c.query_row("SELECT count(*) FROM delivery WHERE chat!=42", [], |r| r
                .get::<_, i64>(0))?,
            0
        );
        Ok(())
    }
    #[test]
    fn status_names_the_sources_that_are_down_and_why() -> Result<()> {
        let mut c = db::memory()?;
        let bot = test_bot()?;
        bot.install(&c)?;
        let (reply, _) = tap(&bot, &mut c, 1, 7, "/status")?.unwrap();
        assert!(!reply.contains("异常数据源"), "{reply}");
        db::put(&c, "health:BSC RPC", &true)?;
        db::put(&c, "health:Predict WS", &false)?;
        db::put(&c, "health:市场发现", &false)?;
        db::put(&c, "why:市场发现", "没有找到当前 BTC 5 分钟场次")?;
        let (reply, _) = tap(&bot, &mut c, 2, 7, "/status")?.unwrap();
        assert!(
            reply.contains("\n异常数据源：Predict WS；市场发现（没有找到当前 BTC 5 分钟场次）\n"),
            "{reply}"
        );
        assert!(!reply.contains("短暂中断"), "{reply}");
        // Short outages of today are listed, older days are not.
        let today = beijing_day(now());
        db::put(&c, "brief:BSC WS", &json!({"day": today, "count": 3}))?;
        db::put(&c, "brief:BSC RPC", &json!({"day": today - 1, "count": 9}))?;
        let (reply, _) = tap(&bot, &mut c, 3, 7, "/status")?.unwrap();
        assert!(
            reply.contains("\n今日短暂中断（已自动恢复）：BSC WS 3 次\n"),
            "{reply}"
        );
        Ok(())
    }
    #[tokio::test]
    async fn only_replies_to_commands_carry_buttons() -> Result<()> {
        let mut c = db::memory()?;
        let mut bot = test_bot()?;
        bot.chats = vec![42];
        let ok = (200, json!({"ok":true,"result":{"message_id":1}}));
        let (base, task) = server(vec![ok.clone(), ok.clone(), ok]).await?;
        bot.base = base;
        bot.install(&c)?;
        db::emit(&c, "notice", "余额超线", 0, "充值超过 1000 U")?;
        let msg = |id: i64, text: &str| json!({"update_id":id,"message":{"message_id":id,"chat":{"id":42},"from":{"id":7},"text":text}});
        assert!(bot.handle(&mut c, &msg(1, "/menu"))?);
        assert!(bot.handle(&mut c, &msg(2, "紧急停止"))?);
        while bot.deliver(&mut c).await? {}
        let sent = task.await?;
        let find = |needle: &str| {
            sent.iter()
                .find(|m| m["text"].as_str().unwrap().contains(needle))
                .unwrap()
        };
        // An alert leaves the chat's keyboard as it is.
        assert!(find("充值超过").get("reply_markup").is_none());
        let menu = &find("按钮在输入框下方")["reply_markup"];
        assert_eq!(
            menu["keyboard"],
            json!([
                [{"text":"状态"},{"text":"全面检查"},{"text":"未跟排查"}],
                [{"text":"最近决策"},{"text":"订单持仓"},{"text":"复盘"}],
                [{"text":"跟单名单"},{"text":"钱包排行"},{"text":"添加跟单"},{"text":"清空跟单"}],
                [{"text":"跟单设置"},{"text":"即时跟单"},{"text":"跟单开关"}],
                [{"text":"暂停开仓"},{"text":"紧急停止"}]
            ])
        );
        assert_eq!(menu["is_persistent"], true);
        let confirm = &find("确认紧急停止？")["reply_markup"];
        assert_eq!(
            confirm["keyboard"],
            json!([[{"text":"确认紧急停止"}],[{"text":"取消"}]])
        );
        assert_eq!(confirm["one_time_keyboard"], true);
        assert_eq!(sent.len(), 3);
        Ok(())
    }
    #[tokio::test]
    async fn a_second_program_polling_the_same_bot_raises_an_alert() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let path = tmp.path().join("commands.sqlite");
        let mut bot = test_bot()?;
        let conflict = (
            409,
            json!({"ok":false,"error_code":409,"description":"Conflict"}),
        );
        let empty = (200, json!({"ok":true,"result":[]}));
        let menu = ("setmycommands", 200, json!({"ok":true,"result":true}));
        let mut answers: Vec<_> = [conflict.clone(), conflict, empty.clone(), empty]
            .into_iter()
            .map(|(code, body)| ("getupdates", code, body))
            .collect();
        answers.extend([menu.clone(), menu, me()]);
        let (base, task) = api_server(answers).await?;
        bot.base = base;
        bot.install(&db::open(&path)?)?;
        let polling = tokio::spawn(async move { bot.run_commands(&path).await });
        tokio::time::timeout(Duration::from_secs(20), task).await??;
        polling.abort();
        let c = db::open(tmp.path().join("commands.sqlite"))?;
        // Two conflicts within the hour raise one alert, and polling recovers after.
        let alerts: Vec<String> = c
            .prepare("SELECT body FROM alerts WHERE id LIKE 'tg_conflict:%'")?
            .query_map([], |r| r.get(0))?
            .collect::<rusqlite::Result<_>>()?;
        assert_eq!(alerts.len(), 1);
        assert!(alerts[0].contains("指令冲突"));
        assert_eq!(db::get::<bool>(&c, POLL_HEALTH)?, Some(true));
        Ok(())
    }
    #[tokio::test]
    async fn polling_confirms_each_batch_once_and_then_drops_the_offset() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let path = tmp.path().join("commands.sqlite");
        let mut bot = test_bot()?;
        let update = |update: i64, message: i64, text: &str| json!({"update_id":update,"message":{"message_id":message,"chat":{"id":42},"from":{"id":7},"text":text}});
        let batch = |items: Vec<Value>| ("getupdates", 200, json!({"ok":true,"result":items}));
        let menu = ("setmycommands", 200, json!({"ok":true,"result":true}));
        let (base, task) = api_server(vec![
            batch(vec![update(50, 1, "/status"), update(51, 2, "/status")]),
            batch(vec![]),
            // After a quiet week the next update id is random and may be lower.
            // A command for another bot in the group is not for this one.
            batch(vec![
                update(3, 3, "/pause"),
                update(4, 4, "/emergency@Other_Bot"),
            ]),
            batch(vec![]),
            menu.clone(),
            menu,
            me(),
        ])
        .await?;
        bot.base = base;
        bot.install(&db::open(&path)?)?;
        let polling = tokio::spawn(async move { bot.run_commands(&path).await });
        let requests = tokio::time::timeout(Duration::from_secs(20), task).await??;
        polling.abort();
        let sent = |method: &str| -> Vec<Value> {
            requests
                .iter()
                .filter(|(m, _)| m == method)
                .map(|(_, body)| body.clone())
                .collect()
        };
        // The menu button lists the commands, in each allowed chat only.
        let lists = sent("setmycommands");
        let chats: Vec<&Value> = lists.iter().map(|l| &l["scope"]["chat_id"]).collect();
        assert_eq!(chats, [&json!(-17), &json!(42)]);
        for list in &lists {
            assert_eq!(list["scope"]["type"], "chat");
            let names: Vec<&str> = list["commands"]
                .as_array()
                .unwrap()
                .iter()
                .map(|c| c["command"].as_str().unwrap())
                .collect();
            assert_eq!(
                names,
                [
                    "status",
                    "check",
                    "decisions",
                    "orders",
                    "review",
                    "missed",
                    "shares",
                    "rank",
                    "quality",
                    "wallet",
                    "list",
                    "balance",
                    "positions",
                    "pnl",
                    "risk",
                    "latency",
                    "daily",
                    "monitor",
                    "active",
                    "sleeping",
                    "wake",
                    "refresh",
                    "settings",
                    "switches",
                    "ratio",
                    "wratios",
                    "wratio",
                    "fixed",
                    "chase",
                    "tracking",
                    "gaps",
                    "catchup",
                    "catchup_price",
                    "autosync",
                    "maker",
                    "ioc",
                    "final",
                    "ahead",
                    "aheadbuy",
                    "instant",
                    "mode",
                    "tickfix",
                    "follow",
                    "unfollow",
                    "clear",
                    "only",
                    "watch",
                    "fund",
                    "unfund",
                    "poly",
                    "polywatch",
                    "unpoly",
                    "pause",
                    "emergency",
                    "menu"
                ]
            );
            // Each listed command is one the bot answers.
            assert!(
                names
                    .iter()
                    .all(|name| ask(&format!("/{name}"), Some("Predict_Bot"), None).is_some())
            );
        }
        let asked = sent("getupdates");
        let offsets: Vec<Value> = asked.iter().map(|a| a["offset"].clone()).collect();
        assert_eq!(offsets, [Value::Null, json!(52), Value::Null, json!(5)]);
        // The bot asked for its own name before the first poll.
        let position = |method: &str| requests.iter().position(|(m, _)| m == method).unwrap();
        assert!(position("getme") < position("getupdates"));
        assert!(
            asked
                .iter()
                .all(|a| a["allowed_updates"] == json!(["message"]))
        );
        let c = db::open(tmp.path().join("commands.sqlite"))?;
        assert!(db::flag(&c, "pause")?);
        assert!(!db::flag(&c, "emergency")?);
        assert_eq!(db::notifications(&c)?, json!({"queued":3}));
        Ok(())
    }
    fn me() -> (&'static str, u16, Value) {
        let bot = json!({"id":1,"is_bot":true,"first_name":"Predict","username":"Predict_Bot"});
        ("getme", 200, json!({"ok":true,"result":bot}))
    }
    #[test]
    fn a_command_for_another_bot_in_the_group_is_ignored() -> Result<()> {
        let mut c = db::memory()?;
        let bot = test_bot()?;
        bot.install(&c)?;
        bot.name.set("Predict_Bot".into()).unwrap();
        let msg = |message: i64, text: &str| json!({"update_id":message,"message":{"message_id":message,"chat":{"id":-17},"from":{"id":7},"text":text}});
        assert!(!bot.handle(&mut c, &msg(1, "/emergency@Other_Bot"))?);
        assert!(!bot.handle(&mut c, &msg(2, "/pause@Predict_Bot_2"))?);
        assert!(!db::flag(&c, "emergency")? && !db::flag(&c, "pause")?);
        // Telegram usernames ignore letter case.
        assert!(bot.handle(&mut c, &msg(3, "/pause@predict_bot"))?);
        assert!(bot.handle(&mut c, &msg(4, "/status"))?);
        assert!(db::flag(&c, "pause")?);
        Ok(())
    }
    #[test]
    fn an_empty_queue_never_waits_for_the_write_lock() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let path = tmp.path().join("queue.sqlite");
        let mut c = db::open(&path)?;
        let mut bot = test_bot()?;
        bot.chats = vec![42];
        bot.install(&c)?;
        db::emit(&c, "later", "告警", 0, "稍后")?;
        let time = now();
        c.execute("UPDATE delivery SET due_ms=?", [time + 60_000])?;
        c.busy_timeout(Duration::ZERO)?;
        // Another connection, such as the decision writer, holds the write lock.
        let other = db::open(&path)?;
        other.execute_batch("BEGIN IMMEDIATE")?;
        assert!(bot.claim(&mut c, time)?.is_none());
        // Due work still needs the lock, and waits for it.
        assert!(bot.claim(&mut c, time + 60_000).is_err());
        other.execute_batch("ROLLBACK")?;
        assert_eq!(
            bot.claim(&mut c, time + 60_000)?.map(|d| d.id),
            Some("later".into())
        );
        Ok(())
    }
    #[tokio::test]
    async fn a_batch_that_could_not_be_handled_is_asked_for_again() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let path = tmp.path().join("commands.sqlite");
        let mut bot = test_bot()?;
        let pause = json!({"ok":true,"result":[{"update_id":50,"message":{"message_id":1,"chat":{"id":42},"from":{"id":7},"text":"/pause"}}]});
        let menu = ("setmycommands", 200, json!({"ok":true,"result":true}));
        let (base, task) = api_server(vec![
            ("getupdates", 200, pause.clone()),
            ("getupdates", 200, pause),
            menu.clone(),
            menu,
            me(),
        ])
        .await?;
        bot.base = base;
        let c = db::open(&path)?;
        bot.install(&c)?;
        c.busy_timeout(Duration::ZERO)?;
        // The ledger stays locked by another connection for the whole test.
        let other = db::open(&path)?;
        other.execute_batch("BEGIN IMMEDIATE")?;
        let polling = tokio::spawn(async move { bot.poll_commands(c).await });
        let requests = tokio::time::timeout(Duration::from_secs(20), task).await??;
        // A failed command does not stop polling, and its batch is never confirmed.
        assert!(!polling.is_finished());
        polling.abort();
        let offsets: Vec<&Value> = requests
            .iter()
            .filter(|(m, _)| m == "getupdates")
            .map(|(_, body)| &body["offset"])
            .collect();
        assert_eq!(offsets, [&Value::Null, &Value::Null]);
        other.execute_batch("ROLLBACK")?;
        assert!(!db::flag(&db::open(&path)?, "pause")?);
        Ok(())
    }

    #[test]
    fn pages_answer_even_when_they_cannot_finish() -> Result<()> {
        let mut c = db::memory()?;
        let main = [
            "状态",
            "全面检查",
            "未跟排查",
            "最近决策",
            "订单持仓",
            "复盘",
            "跟单名单",
            "钱包排行",
            "添加跟单",
            "清空跟单",
            "跟单设置",
            "即时跟单",
            "跟单开关",
            "暂停开仓",
            "紧急停止",
        ];
        // Without pages, as in a one-off command, each says where it works.
        let bot = test_bot()?;
        bot.install(&c)?;
        let (reply, keys) = tap(&bot, &mut c, 1, 7, "/check")?.unwrap();
        assert!(reply.ends_with("\n全面检查只能在常驻进程里使用"), "{reply}");
        assert_eq!(keys, main);
        // Each command and button opens its own page, on its own snapshot of the
        // ledger: what a page writes is not kept.
        let pages: Pages = Arc::new(|c: &Connection, page: Page| {
            db::put(c, "scratch", &true)?;
            Ok(format!(
                "{}（暂停：{}）",
                page.title(),
                db::flag(c, "pause")?
            ))
        });
        let bot = test_bot()?.with_pages(pages);
        let _ = bot.name.set("Predict_Bot".into());
        for (id, text, title) in [
            (2, "全面检查", "全面检查"),
            (3, " /check ", "全面检查"),
            (4, "/check@Predict_Bot", "全面检查"),
            (5, "最近决策", "最近决策"),
            (6, "/decisions", "最近决策"),
            (7, "订单持仓", "订单持仓"),
            (8, "/orders@predict_bot", "订单持仓"),
        ] {
            let (reply, keys) = tap(&bot, &mut c, id, 7, text)?.unwrap();
            assert!(reply.starts_with("【模拟 · 机器人状态】"), "{reply}");
            assert!(
                reply.ends_with(&format!("\n{title}（暂停：false）")),
                "{text}: {reply}"
            );
            assert_eq!(keys, main);
        }
        assert!(!db::flag(&c, "scratch")?);
        // Close is not enough.
        for (id, text) in [(9, "/order"), (10, "最近决策 "), (11, "/decisions now")] {
            let answered = tap(&bot, &mut c, id, 7, text)?;
            assert_eq!(answered.is_some(), text == "最近决策 ", "{text}");
        }
        // An error or a bug in a page becomes the reply. The command is answered
        // once, so a restart does not fetch it again.
        let failing: Pages = Arc::new(|_: &Connection, _| Err(anyhow::anyhow!("账本读取失败")));
        let bot = test_bot()?.with_pages(failing);
        let (reply, _) = tap(&bot, &mut c, 12, 7, "/orders")?.unwrap();
        assert!(
            reply.ends_with("\n订单持仓没有完成：账本读取失败"),
            "{reply}"
        );
        let broken: Pages =
            Arc::new(|_: &Connection, _| -> Result<String> { panic!("报告里的错误") });
        let bot = test_bot()?.with_pages(broken);
        let (reply, keys) = tap(&bot, &mut c, 13, 7, "全面检查")?.unwrap();
        assert!(
            reply.ends_with("\n全面检查没有完成：检查程序出错"),
            "{reply}"
        );
        assert_eq!(keys, main);
        assert!(!bot.handle(&mut c, &json!({"update_id":13,"message":{"message_id":13,"chat":{"id":42},"from":{"id":7},"text":"全面检查"}}))?);
        // Only the people allowed to command the bot get a page.
        assert!(tap(&bot, &mut c, 14, 8, "/check")?.is_none());
        assert!(tap(&bot, &mut c, 15, 8, "订单持仓")?.is_none());
        Ok(())
    }

    /// Sends `text` from `user` in their private chat with the bot, as message `id`.
    /// Returns the reply and its buttons, or None when the bot ignores the message.
    /// A reply that opens the reply box has one label: “回复：” and its placeholder.
    fn dm(
        bot: &Bot,
        c: &mut Connection,
        id: i64,
        user: i64,
        text: &str,
    ) -> Result<Option<(String, Vec<String>)>> {
        dm_reply(bot, c, id, user, text, None)
    }
    /// Like `dm`, replying to an earlier message of the bot with this text.
    fn dm_reply(
        bot: &Bot,
        c: &mut Connection,
        id: i64,
        user: i64,
        text: &str,
        to: Option<&str>,
    ) -> Result<Option<(String, Vec<String>)>> {
        let mut update = json!({"update_id":id,"message":{"message_id":id,"chat":{"id":user,"type":"private"},"from":{"id":user},"text":text}});
        if let Some(to) = to {
            update["message"]["reply_to_message"] = json!({"message_id":id - 1,"chat":{"id":user,"type":"private"},
                "from":{"id":1,"is_bot":true,"first_name":"Predict","username":"Predict_Bot"},"text":to});
        }
        if !bot.handle(c, &update)? {
            return Ok(None);
        }
        let reply = format!("{}:{user}:{id}", bot.scope);
        let (alert, body): (String, String) = c.query_row(
            "SELECT id,body FROM alerts WHERE id=?1 OR substr(id,1,length(?1)+1)=?1||':'",
            [&reply],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        // A reply goes only to the chat that asked.
        let chats: Vec<i64> = c
            .prepare("SELECT chat FROM delivery WHERE alert=?")?
            .query_map([&alert], |r| r.get(0))?
            .collect::<rusqlite::Result<_>>()?;
        assert_eq!(chats, [user]);
        let keyboard = bot.keyboard(&alert).context("命令回复应带按钮")?;
        if keyboard["force_reply"] == true {
            let placeholder = keyboard["input_field_placeholder"].as_str().unwrap();
            return Ok(Some((body, vec![format!("回复：{placeholder}")])));
        }
        let labels = keyboard["keyboard"]
            .as_array()
            .unwrap()
            .iter()
            .flat_map(|row| row.as_array().unwrap())
            .map(|button| button["text"].as_str().unwrap().to_owned())
            .collect();
        Ok(Some((body, labels)))
    }
    /// A bot with the public settings, a list in force, and person 7 allowed in a private chat.
    fn follow_bot(c: &Connection) -> Result<(Bot, Config, Watchlist)> {
        let cfg = Config::load("config.json")?;
        let w = Watchlist::load("watchlist.json")?;
        let configured = follow::configured(&cfg, &w, false);
        follow::adopt(c, &cfg, &w, &configured, now())?;
        let mut bot = test_bot()?.with_settings(cfg.clone(), w.clone());
        bot.chats.push(7);
        bot.install(c)?;
        Ok((bot, cfg, w))
    }
    fn changes(c: &Connection) -> Result<Vec<String>> {
        let mut q =
            c.prepare("SELECT body FROM alerts WHERE kind='跟单名单已修改' ORDER BY rowid")?;
        let rows = q.query_map([], |r| r.get(0))?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    #[test]
    fn a_private_chat_checks_then_saves_a_follow_on_its_button() -> Result<()> {
        let mut c = db::memory()?;
        let (bot, cfg, w) = follow_bot(&c)?;
        let new = "0x00000000000000000000000000000000000000AB";
        let lower = new.to_ascii_lowercase();
        let before = follow::list(&c, &cfg, &w)?.len();
        // A command alone opens the reply box under a prompt.
        let (reply, keys) = dm(&bot, &mut c, 1, 7, "/follow")?.unwrap();
        assert!(
            reply.contains("\n回复这条消息，发送要跟单的钱包地址。\n"),
            "{reply}"
        );
        assert_eq!(keys, ["回复：0x 地址 备注，一行一个"]);
        // Checked first, nothing saved.
        let (reply, keys) = dm(&bot, &mut c, 2, 7, &format!("/follow {new} 鲸鱼乙"))?.unwrap();
        assert!(
            reply.contains("\n加入跟单前的核对：\n新增并加入跟单：鲸鱼乙 0x0000"),
            "{reply}"
        );
        assert!(
            reply.contains(&format!(
                "\n保存后跟单 {} 个账号。\n60 秒内点“确认跟单 #2”保存",
                before + 1
            )),
            "{reply}"
        );
        assert_eq!(keys, ["确认跟单 #2", "取消"]);
        assert_eq!(follow::has(&c, &lower)?, Some(false));
        // Its button saves it, and the change is alerted with who asked.
        let (reply, _) = dm(&bot, &mut c, 3, 7, &keys[0])?.unwrap();
        assert!(
            reply.ends_with(&format!(
                "已保存，下一笔决策起生效。现在跟单 {} 个账号。",
                before + 1
            )),
            "{reply}"
        );
        assert_eq!(follow::has(&c, &lower)?, Some(true));
        let alert = changes(&c)?;
        assert_eq!(alert.len(), 1);
        assert!(
            alert[0].contains("\n来自 Telegram 私信，下一笔决策起生效"),
            "{}",
            alert[0]
        );
        let audit: String = c.query_row(
            "SELECT data FROM audit WHERE kind='follow' ORDER BY id DESC LIMIT 1",
            [],
            |r| r.get(0),
        )?;
        let audit: Value = serde_json::from_str(&audit)?;
        assert_eq!(
            (audit["by"].as_str(), audit["user"].as_i64()),
            (Some("telegram"), Some(7))
        );
        // The button again has nothing waiting.
        let (reply, _) = dm(&bot, &mut c, 4, 7, &keys[0])?.unwrap();
        assert!(
            reply.ends_with(
                "没有保存：要先发送 /follow 和地址，再在 60 秒内点最新核对消息里的“确认跟单”按钮。需要的话请重新发送。"
            ),
            "{reply}"
        );
        // /list shows it with its name.
        let bot = bot.with_pages(Arc::new(move |c: &Connection, page: Page| match page {
            Page::List => crate::follow::text(c, &cfg, &w),
            _ => Ok(String::new()),
        }));
        let (reply, _) = dm(&bot, &mut c, 5, 7, "跟单名单")?.unwrap();
        assert!(
            reply.contains(&format!("\n鲸鱼乙 {lower} · 最近投注 等待首次查询\n")),
            "{reply}"
        );
        Ok(())
    }

    #[test]
    fn a_private_chat_changes_the_list_of_poly_accounts_on_its_buttons() -> Result<()> {
        use crate::poly;
        let mut c = db::memory()?;
        let (bot, cfg, w) = follow_bot(&c)?;
        let _ = bot.name.set("Predict_Bot".into());
        let first = "0x00000000000000000000000000000000000B0b01";
        let second = "0x00000000000000000000000000000000000b0b02";
        let lower = first.to_ascii_lowercase();
        let link = format!("https://polymarket.com/profile/{first}?tab=activity");
        let list = |c: &Connection| -> Result<Vec<(String, bool, String)>> {
            let list = poly::accounts(c)?.into_iter();
            Ok(list.map(|(a, x)| (a, x.follow, x.name)).collect())
        };
        // The command alone says which address is meant, and opens the reply box.
        let (reply, keys) = dm(&bot, &mut c, 1, 7, "/poly")?.unwrap();
        for part in [
            "\n回复这条消息，发送要跟单的 Poly 账号地址。\n",
            "满足跟单条件就在 Predict 同一场买同方向",
            "不是登录用的钱包地址",
            "\nPoly 账号：跟单 0 个，只观察 0 个（最多 20 个）\n还没有添加",
        ] {
            assert!(reply.contains(part), "{part}: {reply}");
        }
        assert_eq!(keys.len(), 1);
        assert!(keys[0].starts_with("回复："), "{keys:?}");
        // A link to the page of the account does as an answer. Nothing is saved yet.
        let answer = format!("{link} 甲");
        let (reply, keys) = dm_reply(&bot, &mut c, 2, 7, &answer, Some(&reply))?.unwrap();
        for part in [
            &format!("前的核对：\n添加，跟单：甲 {lower}\n保存后跟单 1 个 Poly 账号。") as &str,
            "它们在 Polymarket 的 BTC 5 分钟场下注后，满足跟单条件就在 Predict 同一场买同方向。",
            "两边结算规则不同：5 分钟场实测 864 场里 104 场（12%）结果相反，多在涨跌很小时，对方赢了我们也可能输。",
            "\n60 秒内点“确认跟单 Poly #2”保存，点“取消”放弃。",
        ] {
            assert!(reply.contains(part), "{part}: {reply}");
        }
        assert!(!reply.contains("真钱"), "{reply}");
        assert_eq!(keys, ["确认跟单 Poly #2", "取消"]);
        assert!(list(&c)?.is_empty());
        // The button of another list saves nothing.
        let (reply, _) = dm(&bot, &mut c, 3, 7, "确认跟单 #2")?.unwrap();
        assert!(reply.contains("没有保存"), "{reply}");
        assert!(list(&c)?.is_empty() && follow::has(&c, &lower)? == Some(false));
        // Its own does. Real money is named where the ledger is one with real money.
        db::put(&c, "live", &true)?;
        let (reply, keys) = dm(&bot, &mut c, 4, 7, &format!("/poly {first} 甲"))?.unwrap();
        assert!(
            reply.contains("就用执行钱包的真钱在 Predict 同一场买同方向"),
            "{reply}"
        );
        let (reply, _) = dm(&bot, &mut c, 5, 7, &keys[0])?.unwrap();
        assert!(
            reply.ends_with("已保存。现在跟单 1 个 Poly 账号，只观察 0 个。"),
            "{reply}"
        );
        db::put(&c, "live", &false)?;
        assert_eq!(list(&c)?, [(lower.clone(), true, "甲".to_owned())]);
        let audit: String = c.query_row(
            "SELECT data FROM audit WHERE kind='poly_accounts' ORDER BY id DESC LIMIT 1",
            [],
            |r| r.get(0),
        )?;
        let audit: Value = serde_json::from_str(&audit)?;
        assert_eq!(
            (audit["by"].as_str(), audit["user"].as_i64()),
            (Some("telegram"), Some(7))
        );
        // The list of Predict is as it was.
        assert_eq!(follow::has(&c, &lower)?, Some(false));
        // Links sent without a command ask for this list.
        let text = format!("https://polymarket.com/profile/{second}");
        let (reply, keys) = dm(&bot, &mut c, 6, 7, &text)?.unwrap();
        assert!(
            reply.contains(&format!("\n添加，跟单：{second}\n")),
            "{reply}"
        );
        assert_eq!(keys, ["确认跟单 Poly #6", "取消"]);
        // As links in a command for wallets of Predict are not taken for one of those.
        let (reply, keys) = dm(&bot, &mut c, 7, 7, &format!("/follow {text}"))?.unwrap();
        assert!(
            reply.contains("Polymarket 的账号用 /poly 跟单，用 /polywatch 只观察。"),
            "{reply}"
        );
        assert!(!keys.iter().any(|k| k.starts_with("确认")), "{keys:?}");
        // One that is only watched.
        let (reply, keys) = dm(&bot, &mut c, 8, 7, &format!("/polywatch {second}"))?.unwrap();
        assert!(
            reply.contains(&format!(
                "\n添加，只观察：{second}\n保存后跟单 1 个 Poly 账号。只观察的账号不跟单"
            )),
            "{reply}"
        );
        let (reply, _) = dm(&bot, &mut c, 9, 7, &keys[0])?.unwrap();
        assert!(
            reply.ends_with("已保存。现在跟单 1 个 Poly 账号，只观察 1 个。"),
            "{reply}"
        );
        // A share of its own is set by the page, the address or the name.
        let shown = crate::units::checksum_address(first)?;
        for (id, who) in [(10, link.as_str()), (11, first), (12, "甲")] {
            let (reply, _) = dm(&bot, &mut c, id, 7, &format!("/wratio {who} 3%"))?.unwrap();
            let asked = format!("\n钱包：甲（Poly）（{shown}）\n");
            assert!(reply.contains(&asked), "{who}: {reply}");
        }
        let missing = format!("https://polymarket.com/profile/0x{:040x}", 9);
        let (reply, _) = dm(&bot, &mut c, 13, 7, &format!("/wratio {missing} 3%"))?.unwrap();
        assert!(reply.contains("未在 Poly 名单中找到"), "{reply}");
        let page = wallet_ratio_detail_page(&c, &cfg, &w, first, now())?;
        assert!(page.contains(&format!("• /wratio {shown} 10%")), "{page}");
        let page = wallet_ratios_page(&c, &cfg, &w, now())?;
        assert!(page.contains(&format!("• 甲（Poly） ({shown})")), "{page}");
        // /list has both lists.
        let pages: Pages = Arc::new(move |c: &Connection, page: Page| match page {
            Page::List => crate::follow::text(c, &cfg, &w),
            _ => Ok(String::new()),
        });
        let bot = bot.with_pages(pages);
        let (reply, _) = dm(&bot, &mut c, 14, 7, "/list")?.unwrap();
        for part in [
            "\nPoly 账号：跟单 1 个，只观察 1 个（最多 20 个）".to_owned(),
            format!("\n{lower} 甲 · 跟单 · 还没有看到下注"),
            format!("\n{second} · 只观察 · 还没有看到下注"),
        ] {
            assert!(reply.contains(&part), "{part}: {reply}");
        }
        // Removing shows who is there, checks, and saves on its own button.
        let (reply, keys) = dm(&bot, &mut c, 15, 7, "/unpoly")?.unwrap();
        assert!(
            reply.contains("发送要移除的 Poly 账号地址")
                && reply.contains(&format!("\n{lower} 甲")),
            "{reply}"
        );
        assert!(keys[0].starts_with("回复："), "{keys:?}");
        let (reply, keys) = dm(&bot, &mut c, 16, 7, &format!("/unpoly {first}"))?.unwrap();
        assert!(
            reply.contains("\n移除：甲") && reply.contains("保存后跟单 0 个 Poly 账号。"),
            "{reply}"
        );
        assert_eq!(keys, ["确认移除 Poly #16", "取消"]);
        dm(&bot, &mut c, 17, 7, &keys[0])?;
        assert_eq!(list(&c)?, [(second.to_owned(), false, String::new())]);
        // Outside a private chat the list cannot be changed.
        let group = json!({"update_id":18,"message":{"message_id":18,"chat":{"id":-100,"type":"supergroup"},
            "from":{"id":7},"text":format!("/poly@Predict_Bot {first}")}});
        let mut shared = bot.clone();
        shared.chats.push(-100);
        shared.install(&c)?;
        assert!(shared.handle(&mut c, &group)?);
        let told: String = c.query_row(
            "SELECT body FROM alerts WHERE kind='机器人状态' ORDER BY rowid DESC LIMIT 1",
            [],
            |r| r.get(0),
        )?;
        assert!(told.contains("只能在和机器人的私信里修改"), "{told}");
        assert_eq!(list(&c)?.len(), 1);
        Ok(())
    }
    /// One address can be a wallet on Predict and an account on Polymarket. By itself it
    /// means the first. What the bot prints to be sent back means what it is printed for.
    #[test]
    fn an_address_on_both_lists_is_told_apart_in_what_can_be_copied() -> Result<()> {
        use crate::poly;
        let mut c = db::memory()?;
        let (bot, cfg, w) = follow_bot(&c)?;
        let named = |(a, x): (&String, &crate::config::Account)| {
            (!x.name.is_empty()).then(|| (a.clone(), x.name.clone()))
        };
        let g = crate::monitor::Graph::load(&c, &w)?;
        g.save(&c)?;
        let (both, name) = g.accounts.iter().find_map(named).unwrap();
        let shown = crate::units::checksum_address(&both)?;
        let id = format!("poly-{shown}");
        let other = "0x00000000000000000000000000000000000b0b02";
        let other_shown = crate::units::checksum_address(other)?;
        let time = now();
        let item = |a: &str, name: &str| follow::Item {
            address: a.into(),
            follow: true,
            name: name.into(),
        };
        let items = [item(&both, &name), item(other, "")];
        let p = poly::preview(&c, &cfg, &items, false, time)?;
        poly::change(&c, &cfg, &items, false, By::Web, time, &p.revision)?;
        poly::learn_name(&c, other, "Learned Name")?;
        let label = poly::label(&both, &name);
        assert_ne!(label, name);

        // The wallet on Predict, and what to send for the other one.
        let (reply, _) = dm(&bot, &mut c, 1, 7, &format!("/wratio {both} 3%"))?.unwrap();
        assert!(
            reply.contains(&format!("\n钱包：{name}（{shown}）\n")),
            "{reply}"
        );
        let twin = format!(
            "\n注意：Poly 名单里也有这个地址，这里是 Predict 上的账号。Poly 账号请用 {id}\n"
        );
        assert!(reply.contains(&twin), "{reply}");
        let page = wallet_ratio_detail_page(&c, &cfg, &w, &both, time)?;
        assert!(page.contains(&twin), "{page}");
        assert!(
            page.contains(&format!("• /wratio {shown} default")),
            "{page}"
        );
        // Sent back, the id means the account on Polymarket, and so does what that prints.
        let (reply, _) = dm(&bot, &mut c, 2, 7, &format!("/wratio {id} 3%"))?.unwrap();
        assert!(
            reply.contains(&format!("\n钱包：{label}（{shown}）\n")),
            "{reply}"
        );
        assert!(!reply.contains("Poly 名单里也有这个地址"), "{reply}");
        let page = wallet_ratio_detail_page(&c, &cfg, &w, &id, time)?;
        assert!(page.contains(&format!("• /wratio {id} 10%")), "{page}");
        assert!(page.contains(&format!("{label} ({shown})")), "{page}");
        let (reply, _) = dm(&bot, &mut c, 3, 7, &format!("/wratio {id} 太多"))?.unwrap();
        assert!(
            reply.contains(&format!("示例：/wratio {id} 10%")),
            "{reply}"
        );
        // The two go by one name. They are listed as what has to be sent for each.
        let (reply, keys) = dm(&bot, &mut c, 4, 7, &format!("/wratio {name} 3%"))?.unwrap();
        for line in [format!("• {name}：{shown}\n"), format!("• {label}：{id}")] {
            assert!(reply.contains(&line), "{line}: {reply}");
        }
        assert!(!keys.iter().any(|k| k.starts_with("确认")), "{keys:?}");
        // As messages call it, it is the one on Polymarket.
        let (reply, _) = dm(&bot, &mut c, 5, 7, &format!("/wratio {label} 3%"))?.unwrap();
        assert!(reply.contains(&format!("\n钱包：{label}（")), "{reply}");

        let page = wallet_ratios_page(&c, &cfg, &w, time)?;
        for line in [
            format!("• {name} ({shown})\n"),
            format!("• {label} ({id})\n"),
        ] {
            assert!(page.contains(&line), "{line}: {page}");
        }

        // An address on that list alone needs no more than itself, and the name it goes by
        // there finds it like a note does.
        let page = wallet_ratio_detail_page(&c, &cfg, &w, other, time)?;
        assert!(
            page.contains(&format!("• /wratio {other_shown} 10%")),
            "{page}"
        );
        let named = poly::label(other, "Learned Name");
        for who in ["Learned Name", "learned", &named] {
            let page = wallet_ratio_detail_page(&c, &cfg, &w, who, time)?;
            assert!(
                page.contains(&format!("{named} ({other_shown})")),
                "{who}: {page}"
            );
        }
        // The pages about one account list the same choices for the name, and take an address
        // the same way.
        for (page, asked) in [
            (
                crate::review::wallet_page(&c, &cfg, &w, &name, time)?,
                "/wallet",
            ),
            (
                crate::review::missed_page(&c, &cfg, &w, &name, time)?,
                "/missed",
            ),
        ] {
            for line in [format!("\n{name} {shown}"), format!("\n{label} {id}")] {
                assert!(page.contains(&line), "{asked} {line}: {page}");
            }
        }
        for (who, called) in [(&both, &name), (&shown, &name), (&id, &label)] {
            let page = crate::review::wallet_page(&c, &cfg, &w, who, time)?;
            let first = format!("钱包详情：{called}\n{both}\n");
            assert!(page.starts_with(&first), "{who}: {page}");
            let page = crate::review::missed_page(&c, &cfg, &w, who, time)?;
            let told = format!("\n钱包：{both}\n状态：跟单中\n");
            assert!(
                page.contains(&told) && page.contains(called),
                "{who}: {page}"
            );
        }
        Ok(())
    }
    /// A message holds no more addresses than the list it changes.
    #[test]
    fn a_message_takes_as_many_addresses_as_its_list_can_hold() -> Result<()> {
        let mut c = db::memory()?;
        let (bot, ..) = follow_bot(&c)?;
        let _ = bot.name.set("Predict_Bot".into());
        let many = |n: usize| -> String {
            (0..n)
                .map(|i| format!("0x{:040x}\n", 0xb0b00 + i))
                .collect()
        };
        for (at, (command, most)) in [
            ("/follow", follow::MOST_ITEMS),
            ("/poly", crate::poly::MOST),
            ("/fund", crate::monitor::MOST_FUNDERS),
        ]
        .into_iter()
        .enumerate()
        {
            let id = 10 * at as i64;
            let (reply, _) = dm(&bot, &mut c, id + 1, 7, command)?.unwrap();
            assert!(reply.contains(&format!("一次最多 {most} 个")), "{reply}");
            let text = format!("{command} {}", many(most + 1));
            let (reply, keys) = dm(&bot, &mut c, id + 2, 7, &text)?.unwrap();
            let told = format!("一次最多 {most} 个地址，这次有 {} 个", most + 1);
            assert!(reply.contains(&told), "{reply}");
            assert!(!keys.iter().any(|k| k.starts_with("确认")), "{keys:?}");
            let text = format!("{command} {}", many(most));
            let (reply, keys) = dm(&bot, &mut c, id + 3, 7, &text)?.unwrap();
            assert!(keys[0].starts_with("确认"), "{command}: {reply}");
        }
        Ok(())
    }
    #[test]
    fn a_private_chat_adds_and_removes_funding_wallets_on_their_buttons() -> Result<()> {
        let mut c = db::memory()?;
        let (bot, _, w) = follow_bot(&c)?;
        let _ = bot.name.set("Predict_Bot".into());
        let new = "0x00000000000000000000000000000000000000Fd";
        let lower = new.to_ascii_lowercase();
        let changes = |c: &Connection| -> Result<Vec<String>> {
            let mut q =
                c.prepare("SELECT body FROM alerts WHERE kind='资金钱包已修改' ORDER BY rowid")?;
            let rows = q.query_map([], |r| r.get(0))?;
            Ok(rows.collect::<rusqlite::Result<_>>()?)
        };
        // The command alone says what a funding wallet is, names those there are, and
        // opens the reply box.
        let (reply, keys) = dm(&bot, &mut c, 1, 7, "/fund")?.unwrap();
        assert!(
            reply.contains("\n回复这条消息，发送要盯的资金钱包地址。\n"),
            "{reply}"
        );
        assert!(
            reply.contains(&format!(
                "\n资金钱包：你添加的 0 个（最多 20 个），内置 {} 个\n",
                w.funding_and_relay.len()
            )),
            "{reply}"
        );
        assert_eq!(keys, ["回复：0x 地址 备注，一行一个"]);
        // A reply to it is checked first. Nothing is saved.
        let (reply, keys) =
            dm_reply(&bot, &mut c, 2, 7, &format!("{new} 金主"), Some(&reply))?.unwrap();
        assert!(
            reply.contains(&format!(
                "\n添加资金钱包前的核对：\n添加：{lower}，备注 金主\n保存后盯 1 个你添加的资金钱包。从保存起"
            )),
            "{reply}"
        );
        assert!(
            reply.ends_with("60 秒内点“确认添加资金钱包 #2”保存，点“取消”放弃。"),
            "{reply}"
        );
        assert_eq!(keys, ["确认添加资金钱包 #2", "取消"]);
        assert!(crate::monitor::funders(&c)?.is_empty());
        // The button of another change saves nothing.
        let (reply, _) = dm(&bot, &mut c, 3, 7, "确认跟单 #2")?.unwrap();
        assert!(reply.contains("没有保存"), "{reply}");
        assert!(crate::monitor::funders(&c)?.is_empty());
        // Checked again, its own button saves it, and the change is alerted with who asked.
        let (_, keys) = dm(&bot, &mut c, 4, 7, &format!("/fund {new} 金主"))?.unwrap();
        let (reply, _) = dm(&bot, &mut c, 5, 7, &keys[0])?.unwrap();
        assert!(
            reply.ends_with("已保存。现在盯 1 个你添加的资金钱包（最多 20 个）。"),
            "{reply}"
        );
        assert_eq!(crate::monitor::funders(&c)?[&lower].name, "金主");
        let alert = changes(&c)?;
        assert_eq!(alert.len(), 1);
        assert!(
            alert[0].contains(&format!(
                "\n来自 Telegram 私信：资金钱包已修改\n添加：{lower}，备注 金主\n现在盯 1 个资金钱包"
            )),
            "{}",
            alert[0]
        );
        let audit: String = c.query_row(
            "SELECT data FROM audit WHERE kind='funders' ORDER BY id DESC LIMIT 1",
            [],
            |r| r.get(0),
        )?;
        let audit: Value = serde_json::from_str(&audit)?;
        assert_eq!(
            (audit["by"].as_str(), audit["user"].as_i64()),
            (Some("telegram"), Some(7))
        );
        // The follow list is as it was: a funding wallet is not followed.
        assert_eq!(follow::has(&c, &lower)?, Some(false));
        // What cannot be one is named with the reason, and has no button to save it.
        let account = &w.accounts[0].address;
        let (reply, keys) = dm(&bot, &mut c, 6, 7, &format!("/fund {account}"))?.unwrap();
        assert!(
            reply.contains("不能添加：") && reply.contains("没有需要保存的改动"),
            "{reply}"
        );
        assert!(!keys.iter().any(|k| k.starts_with("确认")), "{keys:?}");
        // Removing names the wallets there are, checks, and saves on its own button.
        let (reply, keys) = dm(&bot, &mut c, 7, 7, "/unfund")?.unwrap();
        assert!(
            reply.contains("\n回复这条消息，发送要移除的资金钱包地址。\n")
                && reply.contains(&format!("\n{lower} 金主")),
            "{reply}"
        );
        assert_eq!(keys, ["回复：0x 地址，一行一个"]);
        let (reply, keys) = dm(&bot, &mut c, 8, 7, &format!("/unfund {new}"))?.unwrap();
        assert!(
            reply.contains("\n移除资金钱包前的核对：\n移除：金主（0x00000000…）\n保存后盯 0 个你添加的资金钱包。")
                && reply.contains("因它而在复核的地址会一并移除"),
            "{reply}"
        );
        assert_eq!(keys, ["确认移除资金钱包 #8", "取消"]);
        let (reply, _) = dm(&bot, &mut c, 9, 7, &keys[0])?.unwrap();
        assert!(
            reply.ends_with("已保存。现在盯 0 个你添加的资金钱包（最多 20 个）。"),
            "{reply}"
        );
        assert!(crate::monitor::funders(&c)?.is_empty());
        assert_eq!(changes(&c)?.len(), 2);
        // Outside a private chat the list cannot be changed.
        let group = json!({"update_id":10,"message":{"message_id":10,"chat":{"id":-100,"type":"supergroup"},
            "from":{"id":7},"text":format!("/fund@Predict_Bot {new}")}});
        let mut shared = bot.clone();
        shared.chats.push(-100);
        shared.install(&c)?;
        assert!(shared.handle(&mut c, &group)?);
        let told: String = c.query_row(
            "SELECT body FROM alerts WHERE kind='机器人状态' ORDER BY rowid DESC LIMIT 1",
            [],
            |r| r.get(0),
        )?;
        assert!(
            told.ends_with("资金钱包只能在和机器人的私信里修改，请私信机器人。"),
            "{told}"
        );
        assert!(crate::monitor::funders(&c)?.is_empty());
        Ok(())
    }

    /// The check of a funding wallet says whether what it leads to is followed without
    /// asking. A button of a check made before that was switched saves nothing.
    #[test]
    fn a_funding_wallet_checked_before_automatic_following_changed_is_not_saved() -> Result<()> {
        let mut c = db::memory()?;
        let (bot, _, _) = follow_bot(&c)?;
        let new = "0x00000000000000000000000000000000000000Fd";
        let lower = new.to_ascii_lowercase();
        let asks = "\n自动跟单关着：这样发现的新号只提醒，不会自己跟单。\n60 秒内点";
        let follows = "\n自动跟单开着：这样发现的新号核实后会自动加入跟单，因 Gas 关联的先按单笔 5 U。\n60 秒内点";
        let stale = "没有保存：自动跟单的开关刚被改过，核对时说的已经不对，请重新发送";
        for (id, on, told) in [(1, true, asks), (3, false, follows)] {
            let (reply, keys) = dm(&bot, &mut c, id, 7, &format!("/fund {new} 金主"))?.unwrap();
            assert!(reply.contains(told), "{reply}");
            follow::set_auto(&c, on, now())?;
            let (reply, _) = dm(&bot, &mut c, id + 1, 7, &keys[0])?.unwrap();
            assert!(reply.ends_with(stale), "{reply}");
            assert!(crate::monitor::funders(&c)?.is_empty());
        }
        // Checked with the switch as it is, it is saved.
        let (reply, keys) = dm(&bot, &mut c, 5, 7, &format!("/fund {new} 金主"))?.unwrap();
        assert!(reply.contains(asks), "{reply}");
        let (reply, _) = dm(&bot, &mut c, 6, 7, &keys[0])?.unwrap();
        assert!(reply.contains("已保存。现在盯 1 个"), "{reply}");
        assert!(crate::monitor::funders(&c)?.contains_key(&lower));
        // Taking one off the list says nothing of the switch, and is saved whatever that is.
        let (reply, keys) = dm(&bot, &mut c, 7, 7, &format!("/unfund {new}"))?.unwrap();
        assert!(!reply.contains("自动跟单"), "{reply}");
        follow::set_auto(&c, true, now())?;
        let (reply, _) = dm(&bot, &mut c, 8, 7, &keys[0])?.unwrap();
        assert!(reply.contains("已保存。现在盯 0 个"), "{reply}");
        assert!(crate::monitor::funders(&c)?.is_empty());
        Ok(())
    }

    #[test]
    fn watch_unfollow_and_pasted_addresses_in_a_private_chat() -> Result<()> {
        let mut c = db::memory()?;
        let (bot, cfg, w) = follow_bot(&c)?;
        let _ = bot.name.set("Predict_Bot".into());
        let followed = w.signals().into_iter().next().unwrap();
        let other = "0x00000000000000000000000000000000000000cd";
        // A slash command addressed to another bot must never fall through to pasted-address follow.
        assert!(dm(&bot, &mut c, 99, 7, &format!("/unfollow@OtherBot {other}"))?.is_none());
        assert_eq!(follow::has(&c, other)?, Some(false));
        // An address pasted alone asks to follow it.
        let (reply, keys) = dm(&bot, &mut c, 1, 7, other)?.unwrap();
        assert!(
            reply.contains("\n加入跟单前的核对：\n新增并加入跟单："),
            "{reply}"
        );
        assert_eq!(keys, ["确认跟单 #1", "取消"]);
        // Anything else sent in between ends the wait.
        let (reply, _) = dm(&bot, &mut c, 2, 7, "/status")?.unwrap();
        assert!(reply.contains("当前状态"));
        let (reply, _) = dm(&bot, &mut c, 3, 7, &keys[0])?.unwrap();
        assert!(reply.contains("没有保存：要先发送 /follow"), "{reply}");
        assert_eq!(follow::has(&c, other)?, Some(false));
        // Watching only.
        let (reply, keys) = dm(&bot, &mut c, 4, 7, &format!("/watch {other} 观察丙"))?.unwrap();
        assert!(
            reply.contains("\n新增观察：观察丙 ") && reply.contains("只观察的账号不跟单"),
            "{reply}"
        );
        assert_eq!(keys, ["确认只观察 #4", "取消"]);
        // The other change's button does not save this one.
        let (reply, _) = dm(&bot, &mut c, 5, 7, "确认跟单 #4")?.unwrap();
        assert!(reply.contains("没有保存"), "{reply}");
        let (_, watch_keys) = dm(&bot, &mut c, 6, 7, &format!("/watch {other}"))?.unwrap();
        assert_eq!(watch_keys, ["确认只观察 #6", "取消"]);
        let (reply, _) = dm(&bot, &mut c, 7, 7, &watch_keys[0])?.unwrap();
        assert!(reply.contains("已保存"), "{reply}");
        assert_eq!(follow::has(&c, other)?, Some(false));
        assert!(
            crate::monitor::Graph::load(&c, &w)?
                .accounts
                .contains_key(other)
        );
        // Unfollowing what is not followed changes nothing and offers no button.
        let (reply, keys) = dm(&bot, &mut c, 8, 7, &format!("/unfollow {other}"))?.unwrap();
        assert!(
            reply.contains("不在跟单名单里，没有改动：") && reply.ends_with("没有需要保存的改动。"),
            "{reply}"
        );
        assert!(keys.contains(&"复盘".to_owned()));
        // Unfollowing a followed account.
        let (reply, keys) = dm(
            &bot,
            &mut c,
            9,
            7,
            &format!("/unfollow@Predict_Bot {followed}"),
        )?
        .unwrap();
        assert!(
            reply.contains("取消跟单，继续观察：") && reply.contains("已有持仓仍跟随它减仓"),
            "{reply}"
        );
        assert_eq!(keys, ["确认取消跟单 #9", "取消"]);
        dm(&bot, &mut c, 10, 7, &keys[0])?.unwrap();
        assert_eq!(follow::has(&c, &followed)?, Some(false));
        assert_eq!(follow::list(&c, &cfg, &w)?.len(), w.signals().len() - 1);
        // Cancel drops a checked change.
        let (_, follow_keys) = dm(&bot, &mut c, 11, 7, &format!("/follow {followed}"))?.unwrap();
        let (reply, _) = dm(&bot, &mut c, 12, 7, "取消")?.unwrap();
        assert!(reply.contains("已取消"));
        let (reply, _) = dm(&bot, &mut c, 13, 7, &follow_keys[0])?.unwrap();
        assert!(reply.contains("没有保存"));
        assert_eq!(follow::has(&c, &followed)?, Some(false));
        Ok(())
    }

    #[test]
    fn a_reply_to_the_prompt_is_the_change_it_asked_for() -> Result<()> {
        let mut c = db::memory()?;
        let (bot, cfg, w) = follow_bot(&c)?;
        let new = "0x00000000000000000000000000000000000000ab";
        let other = "0x00000000000000000000000000000000000000cd";
        let followed = w.signals().into_iter().next().unwrap();
        let before = follow::list(&c, &cfg, &w)?.len();
        // The button opens the reply box under a prompt for addresses to follow.
        let (prompt, keys) = dm(&bot, &mut c, 1, 7, "添加跟单")?.unwrap();
        assert!(
            prompt.contains("发送后先核对，再点“确认跟单”才保存。"),
            "{prompt}"
        );
        assert_eq!(keys, ["回复：0x 地址 备注，一行一个"]);
        // A reply with an address and a name is /follow with them.
        let (reply, keys) =
            dm_reply(&bot, &mut c, 2, 7, &format!("{new} 鲸鱼丁"), Some(&prompt))?.unwrap();
        assert!(
            reply.contains("\n加入跟单前的核对：\n新增并加入跟单：鲸鱼丁 "),
            "{reply}"
        );
        assert_eq!(keys, ["确认跟单 #2", "取消"]);
        let (reply, _) = dm(&bot, &mut c, 3, 7, &keys[0])?.unwrap();
        assert!(reply.contains("已保存"), "{reply}");
        assert_eq!(follow::has(&c, new)?, Some(true));
        // A reply that holds no address says so and saves nothing.
        let (reply, keys) = dm_reply(&bot, &mut c, 4, 7, "鲸鱼戊", Some(&prompt))?.unwrap();
        assert!(
            reply.contains("不是完整的地址，已跳过：鲸鱼戊")
                && reply.ends_with("没有需要保存的改动。"),
            "{reply}"
        );
        assert!(keys.contains(&"添加跟单".to_owned()));
        // Buttons keep their meaning while the reply box is open.
        let (reply, _) = dm_reply(&bot, &mut c, 5, 7, "状态", Some(&prompt))?.unwrap();
        assert!(reply.contains("当前状态"), "{reply}");
        // /watch alone asks for addresses to watch, and a reply to it watches.
        let (watch, keys) = dm(&bot, &mut c, 6, 7, "/watch")?.unwrap();
        assert!(watch.contains("只观察的账号不跟单"), "{watch}");
        assert_eq!(keys, ["回复：0x 地址 备注，一行一个"]);
        let (reply, keys) = dm_reply(&bot, &mut c, 7, 7, other, Some(&watch))?.unwrap();
        assert!(reply.contains("\n新增观察："), "{reply}");
        assert_eq!(keys, ["确认只观察 #7", "取消"]);
        // /unfollow alone lists the accounts to pick from.
        let (leave, keys) = dm(&bot, &mut c, 8, 7, "/unfollow")?.unwrap();
        assert!(
            leave.contains(&format!("\n现在跟单 {} 个账号：\n", before + 1))
                && leave.contains(&format!("\n鲸鱼丁 {new}")),
            "{leave}"
        );
        assert_eq!(keys, ["回复：0x 地址，一行一个"]);
        let (reply, keys) = dm_reply(&bot, &mut c, 9, 7, &followed, Some(&leave))?.unwrap();
        assert!(reply.contains("取消跟单，继续观察："), "{reply}");
        assert_eq!(keys, ["确认取消跟单 #9", "取消"]);
        dm(&bot, &mut c, 10, 7, &keys[0])?.unwrap();
        assert_eq!(follow::has(&c, &followed)?, Some(false));
        // A reply to another message of the bot is an address pasted alone: it follows.
        let (reply, _) =
            dm_reply(&bot, &mut c, 11, 7, other, Some("当前状态\n暂停开仓：否"))?.unwrap();
        assert!(reply.contains("加入跟单前的核对"), "{reply}");
        // Once the bot knows its name, a prompt quoted by another bot is not its own.
        bot.name.set("Predict_Bot".into()).unwrap();
        let mut update = json!({"update_id":12,"message":{"message_id":12,"chat":{"id":7,"type":"private"},"from":{"id":7},"text":"鲸鱼己",
            "reply_to_message":{"message_id":11,"from":{"id":2,"is_bot":true,"username":"Other_Bot"},"text":watch}}});
        assert!(!bot.handle(&mut c, &update)?);
        update["update_id"] = json!(13);
        update["message"]["message_id"] = json!(13);
        update["message"]["reply_to_message"]["from"]["username"] = json!("predict_bot");
        assert!(bot.handle(&mut c, &update)?);
        Ok(())
    }

    #[test]
    fn the_follow_list_changes_only_where_it_should() -> Result<()> {
        let mut c = db::memory()?;
        let (bot, cfg, w) = follow_bot(&c)?;
        let other = "0x00000000000000000000000000000000000000ef";
        // In the group: a command is refused, a pasted address is talk.
        let (reply, _) = tap(&bot, &mut c, 1, 7, &format!("/follow {other}"))?.unwrap();
        assert!(
            reply.ends_with("跟单名单只能在和机器人的私信里修改，请私信机器人。"),
            "{reply}"
        );
        assert!(tap(&bot, &mut c, 2, 7, other)?.is_none());
        // Nor does the group get a reply box, and a reply there is talk too.
        for (id, text) in [(31, "/follow"), (32, "添加跟单")] {
            let (reply, keys) = tap(&bot, &mut c, id, 7, text)?.unwrap();
            assert!(reply.ends_with("请私信机器人。"), "{reply}");
            assert!(keys.contains(&"添加跟单".to_owned()));
        }
        let replied = json!({"update_id":33,"message":{"message_id":33,"chat":{"id":42,"type":"group"},"from":{"id":7},"text":other,
            "reply_to_message":{"message_id":30,"from":{"id":1,"is_bot":true,"username":"Predict_Bot"},"text":Mode::Follow.prompt()}}});
        assert!(!bot.handle(&mut c, &replied)?);
        // A person not on the list, even in their own private chat.
        let update = json!({"update_id":3,"message":{"message_id":3,"chat":{"id":9,"type":"private"},"from":{"id":9},"text":format!("/follow {other}")}});
        assert!(!bot.handle(&mut c, &update)?);
        // Neither an own wallet nor a malformed address is saved.
        db::put(
            &c,
            "executor",
            &"0x00000000000000000000000000000000000000aa",
        )?;
        let (reply, keys) = dm(
            &bot,
            &mut c,
            4,
            7,
            "/follow 0x00000000000000000000000000000000000000AA",
        )?
        .unwrap();
        assert!(
            reply.contains(
                "不能加入：0x00000000000000000000000000000000000000aa，这是本机器人自己的钱包"
            ),
            "{reply}"
        );
        assert!(!keys.iter().any(|k| k.starts_with("确认跟单")));
        let (reply, _) = dm(&bot, &mut c, 5, 7, &format!("/follow 0x12345 {other}"))?.unwrap();
        assert!(reply.contains("不是完整的地址，已跳过：0x12345"), "{reply}");
        // A wait older than a minute is over.
        let (_, expired_keys) = dm(&bot, &mut c, 6, 7, &format!("/follow {other}"))?.unwrap();
        let key = format!("{}:confirm:7:7", bot.scope);
        let (tag, at) = db::get::<(String, i64)>(&c, &key)?.unwrap();
        db::put(&c, &key, &(tag, at - CONFIRM_MS - 1))?;
        let (reply, _) = dm(&bot, &mut c, 7, 7, &expired_keys[0])?.unwrap();
        assert!(reply.contains("没有保存"), "{reply}");
        assert_eq!(follow::has(&c, other)?, Some(false));
        // Live, the check says real money is at stake.
        db::put(&c, "live", &true)?;
        let (reply, _) = dm(&bot, &mut c, 8, 7, &format!("/follow {other}"))?.unwrap();
        assert!(
            reply.contains("满足跟单条件时用执行钱包的真钱下单"),
            "{reply}"
        );
        // More than one request's worth.
        let many = (0..51)
            .map(|n| format!("0x{n:040x}"))
            .collect::<Vec<_>>()
            .join("\n");
        let (reply, _) = dm(&bot, &mut c, 9, 7, &format!("/follow {many}"))?.unwrap();
        assert!(
            reply.ends_with("一次最多 50 个地址，这次有 51 个，请分几次发送。没有保存任何改动。"),
            "{reply}"
        );
        // A one-off command process cannot change it.
        let one_off = test_bot()?;
        let mut d = db::memory()?;
        follow::adopt(&d, &cfg, &w, &follow::configured(&cfg, &w, false), now())?;
        let mut one_off = one_off;
        one_off.chats.push(7);
        one_off.install(&d)?;
        let (reply, _) = dm(&one_off, &mut d, 1, 7, &format!("/follow {other}"))?.unwrap();
        assert!(
            reply.ends_with("加入跟单只能由常驻进程处理，请在运行机器人的服务器上操作。"),
            "{reply}"
        );
        Ok(())
    }

    #[test]
    fn the_real_pages_fit_one_message() -> Result<()> {
        let mut c = db::memory()?;
        let cfg = Config::load("config.json")?;
        let w = crate::config::Watchlist::load("watchlist.json")?;
        let (cfg_p, w_p) = (cfg.clone(), w.clone());
        let pages: Pages = Arc::new(move |c: &Connection, page: Page| match page {
            Page::Check => crate::check::text(c, &cfg_p, &w_p, now()),
            Page::Decisions => crate::check::decisions(c, &cfg_p, &w_p, now()),
            Page::Orders => crate::check::orders(c, &cfg_p, &w_p, now()),
            Page::Review => crate::review::page(c, &cfg_p, &w_p, now()),
            Page::Missed => crate::review::missed_page(c, &cfg_p, &w_p, "", now()),
            Page::Rank => crate::review::rank_page(c, &w_p, now()),
            Page::Quality => crate::review::quality_page(c, &cfg_p, &w_p, now()),
            Page::List => crate::follow::text(c, &cfg_p, &w_p),
        });
        let bot = test_bot()?.with_settings(cfg, w).with_pages(pages);
        bot.install(&c)?;
        let (reply, _) = tap(&bot, &mut c, 1, 7, "/check")?.unwrap();
        assert!(reply.contains("\n全面检查\n结论："), "{reply}");
        assert!(
            reply.contains("\n【运行】\n") && reply.contains("\n【提醒】"),
            "{reply}"
        );
        assert!(fit(&reply) == reply);
        let (reply, _) = tap(&bot, &mut c, 2, 7, "/decisions")?.unwrap();
        assert!(reply.contains("\n最近决策（新的在上）\n"), "{reply}");
        let (reply, _) = tap(&bot, &mut c, 3, 7, "/orders")?.unwrap();
        assert!(reply.contains("\n订单持仓\n策略现金 "), "{reply}");
        // Before the first start of this version, the list is the configured one.
        let (reply, _) = tap(&bot, &mut c, 4, 7, "/list")?.unwrap();
        assert!(
            reply.contains("\n跟单名单：12 个账号，模拟跟单\n"),
            "{reply}"
        );
        assert!(
            reply.contains("新关联账号自动跟单：已关闭") && reply.contains("/follow 地址 备注")
        );
        assert!(fit(&reply) == reply);
        let (reply, _) = tap(&bot, &mut c, 5, 7, "/review")?.unwrap();
        assert!(reply.contains("\n复盘 · 今天 "), "{reply}");
        assert!(reply.contains("\n【现在】开仓正常\n"), "{reply}");
        assert!(
            reply.contains("【今天】还没有下单的场次") && reply.contains("【昨天】没有下单的场次")
        );
        assert!(fit(&reply) == reply);
        let (reply, _) = tap(&bot, &mut c, 6, 7, "/rank")?.unwrap();
        assert!(reply.contains("\n钱包表现排行"), "{reply}");
        assert!(fit(&reply) == reply);
        let (reply, _) = tap(&bot, &mut c, 7, 7, "/wallet")?.unwrap();
        assert!(reply.contains("用法：/wallet"), "{reply}");
        let (reply, _) = tap(&bot, &mut c, 8, 7, "未跟排查")?.unwrap();
        assert!(reply.contains("\n未跟排查 · 今天 "), "{reply}");
        assert!(fit(&reply) == reply);
        let (reply, _) = tap(&bot, &mut c, 9, 7, "/missed 昨天")?.unwrap();
        assert!(reply.contains("\n未跟排查 · 20"), "{reply}");
        let (reply, _) = tap(&bot, &mut c, 12, 7, "/shares")?.unwrap();
        assert!(reply.contains("\n份额核对 · 今天 "), "{reply}");
        assert!(
            reply.contains("\n这一天没有看到名单里的账号买入。\n"),
            "{reply}"
        );
        assert!(fit(&reply) == reply);
        let (reply, _) = tap(&bot, &mut c, 13, 7, "/shares 昨天")?.unwrap();
        assert!(reply.contains("\n份额核对 · 20"), "{reply}");
        let (reply, _) = tap(&bot, &mut c, 14, 7, "/shares x")?.unwrap();
        assert!(reply.contains("\n用法：/shares"), "{reply}");
        let (reply, _) = tap(&bot, &mut c, 10, 7, "/review 昨天")?.unwrap();
        assert!(reply.contains("\n复盘 · 20"), "{reply}");
        let (reply, _) = tap(&bot, &mut c, 11, 7, "/quality")?.unwrap();
        assert!(reply.contains("\n跟单质量与盈亏归因\n"), "{reply}");
        assert!(fit(&reply) == reply);
        Ok(())
    }

    #[test]
    fn routine_alerts_arrive_without_a_sound() {
        let head = |kind: &str| format!("【实盘 · {kind}】2026-12-16 22:31:34 北京时间\n");
        for (kind, body, silent) in [
            ("跳过", "0xabc 未首次跨线", true),
            ("未买上", "0xabc 未买上：盘口深度不够", true),
            ("首笔观察", "0xabc 首次成交", true),
            ("模拟跟单", "模拟成交 5 份", true),
            (
                "未卖出",
                "还有 0.01 份没卖出。只剩零头，不用处理，没有因此暂停开仓",
                true,
            ),
            (
                "未卖出",
                "还有 5 份没卖出。目标只是减仓，没有暂停开仓",
                false,
            ),
            ("数据源状态", "BSC RPC 已恢复，中断 1 分 15 秒", true),
            ("数据源状态", "BSC RPC 已恢复", true),
            ("数据源状态", "BSC RPC 不可用，等待退避重试", false),
            ("数据源状态", "BSC WS 反复中断，1 分钟内 4 次", false),
            ("每日巡检", "全面检查\n结论：正常，没有需要处理的问题", true),
            ("每日巡检", "全面检查\n结论：有 2 项需要注意", false),
            ("实盘意图", "实盘下单 5 U", false),
            ("紧急停止", "已冻结全部自动动作", false),
            ("暂停新开仓", "卖出信号过期", false),
            // The bot buys again by itself: that is told as loudly as the pause was.
            (
                db::LIFTED,
                "市场 1 · 跟随 0xabc… · 买涨\n这笔订单之前结果不明，现在已确认：全部成交\n没有别的暂停原因，已自动恢复开仓",
                false,
            ),
            // Opening stands still for a reason nobody chose: it rings.
            (
                "开仓仍在暂停",
                "开仓从 21:02 起暂停，已经 1 小时 30 分钟。\n原因：退出没有全部成交\n刚才这笔买入没跟：0xabc… 买涨，市场 1。",
                false,
            ),
            // A person asked for this pause and knows.
            (
                "开仓仍在暂停",
                "开仓从 21:02 起暂停，已经 1 小时 30 分钟。\n原因：手动暂停\n刚才这笔买入没跟：0xabc… 买涨，市场 1。",
                true,
            ),
            ("市场已冻结", "持仓核对不一致", false),
            ("新关联账号", "0xabc", false),
            ("余额超线", "充值超过 1000 U", false),
            ("机器人状态", "当前状态", false),
            ("提醒测试", "测试", false),
        ] {
            assert_eq!(quiet(kind, &(head(kind) + body)), silent, "{kind} {body}");
        }
        // Only what follows the header counts.
        assert!(!quiet("数据源状态", "BSC RPC 已恢复"));
        // A round's review rings for real money only.
        let review = "市场 1，胜方涨\n本期盈亏 +4.6 U，赢";
        let kind = crate::orders::REVIEW;
        assert!(!quiet(kind, &(head(kind) + review)));
        assert!(quiet(
            kind,
            &format!("【模拟 · {kind}】2026-12-16 22:31:34 北京时间\n{review}")
        ));
        // So does the reminder of a pause.
        let kind = crate::check::STILL_PAUSED;
        assert_eq!(kind, "开仓仍在暂停");
        let paused = "开仓暂停中。\n原因：退出没有全部成交";
        assert!(!quiet(kind, &(head(kind) + paused)));
        assert!(quiet(
            kind,
            &format!("【模拟 · {kind}】2026-12-16 22:31:34 北京时间\n{paused}")
        ));
    }

    #[tokio::test]
    async fn quiet_alerts_are_sent_with_notifications_off() -> Result<()> {
        let mut c = db::memory()?;
        let mut bot = test_bot()?;
        bot.chats = vec![42];
        let ok = (200, json!({"ok":true,"result":{"message_id":1}}));
        let (base, task) = server(vec![ok.clone(), ok]).await?;
        bot.base = base;
        bot.install(&c)?;
        db::emit(&c, "a", "跳过", 0, "0xabc 未首次跨线")?;
        db::emit(&c, "b", "数据源状态", 1, "BSC RPC 不可用，等待退避重试")?;
        while bot.deliver(&mut c).await? {}
        let sent = task.await?;
        let quiet: Vec<_> = sent
            .iter()
            .map(|m| {
                (
                    m["text"].as_str().unwrap().contains("跳过"),
                    m.get("disable_notification").cloned(),
                )
            })
            .collect();
        assert_eq!(quiet.len(), 2);
        assert!(quiet.contains(&(true, Some(json!(true)))));
        assert!(quiet.contains(&(false, None)));
        Ok(())
    }

    #[test]
    fn whole_addresses_are_marked_to_copy_with_one_tap() {
        let a = "0x00000000000000000000000000000000000000Ab";
        let b = "0x00000000000000000000000000000000000000cd";
        let at = |marks: Vec<Value>| -> Vec<u64> {
            marks
                .iter()
                .inspect(|m| assert_eq!((&m["type"], &m["length"]), (&json!("code"), &json!(42))))
                .map(|m| m["offset"].as_u64().unwrap())
                .collect()
        };
        // Chinese counts one unit a character, an emoji two.
        assert_eq!(at(codes(&format!("钱包 {a} 和 {b}"))), [3, 48]);
        assert_eq!(at(codes(&format!("🐳{a}\n{b}。"))), [2, 45]);
        assert_eq!(at(codes(&format!("{a}，鲸鱼"))), [0]);
        // Not a transaction hash, nor part of a longer word, nor a short one.
        let hash = format!("0x{}", "ab".repeat(32));
        let short = &a[..41];
        for text in [
            hash.as_str(),
            &format!("x{a}"),
            &format!("{a}9"),
            &format!("{a}_"),
            short,
            "0x",
            "",
        ] {
            assert!(codes(text).is_empty(), "{text}");
        }
        // An address in a link stays plain. A mark there would cut the link short.
        let link = crate::units::predict_portfolio_url(a).unwrap();
        assert!(link.starts_with("https://predict.fun/zh-cn/portfolio/"));
        assert!(codes(&link).is_empty());
        assert!(codes(&format!("资料页：{link}")).is_empty());
        assert_eq!(
            at(codes(&format!("{a}\n{link}\n{b}"))),
            [0, (43 + link.len() + 1) as u64]
        );
        // Telegram takes at most 100 marks.
        let many = (0..150).map(|n| format!("0x{n:040x}")).collect::<Vec<_>>();
        let marks = codes(&many.join("\n"));
        assert_eq!(marks.len(), MOST_CODES);
        assert_eq!(marks[99]["offset"], 99 * 43);
    }
    #[tokio::test]
    async fn a_message_whose_marks_are_refused_goes_again_without_them() -> Result<()> {
        let mut c = db::memory()?;
        let mut bot = test_bot()?;
        bot.chats = vec![42];
        let refused = (
            400,
            json!({"ok":false,"error_code":400,"description":"Bad Request: can't parse entities"}),
        );
        let ok = (200, json!({"ok":true,"result":{"message_id":1}}));
        let (base, task) = server(vec![ok.clone(), refused, ok]).await?;
        bot.base = base;
        bot.install(&c)?;
        let a = "0x00000000000000000000000000000000000000ab";
        db::emit(&c, "plain", "余额超线", 0, "充值超过 1000 U")?;
        db::emit(&c, "marked", "新关联账号", 1, &format!("新号 {a}"))?;
        while bot.deliver(&mut c).await? {}
        // The stand-in waits for all three requests.
        let sent = tokio::time::timeout(Duration::from_secs(5), task).await??;
        // A message without an address carries no marks.
        assert!(sent[0].get("entities").is_none());
        let offset = format!(
            "【模拟 · 新关联账号】{} 北京时间\n新号 ",
            crate::units::bjt(1)
        )
        .encode_utf16()
        .count();
        assert_eq!(
            sent[1]["entities"],
            json!([{"type":"code","offset":offset,"length":42}])
        );
        assert_eq!(sent[2]["text"], sent[1]["text"]);
        assert!(sent[2].get("entities").is_none());
        let states: Vec<String> = c
            .prepare("SELECT state FROM delivery ORDER BY alert")?
            .query_map([], |r| r.get(0))?
            .collect::<rusqlite::Result<_>>()?;
        assert_eq!(states, ["sent", "sent"]);
        Ok(())
    }
    #[test]
    fn long_messages_are_cut_at_telegram_units_and_say_so() {
        let units = |s: &str| s.encode_utf16().count();
        // A message that fits is left whole, up to the last unit.
        assert_eq!(fit(&"中".repeat(4000)), "中".repeat(4000));
        assert_eq!(fit(""), "");
        let room = MESSAGE_UNITS - units(CUT);
        // Chinese counts one unit, an emoji two, and a cut never splits a character.
        for (text, kept) in [
            ("中".repeat(4001), "中".repeat(room)),
            ("😀".repeat(2001), "😀".repeat(room / 2)),
            (format!("{}😀", "a".repeat(3999)), "a".repeat(room)),
            // An emoji that would straddle the end is left out whole.
            (
                format!("{}😀{}", "a".repeat(room - 1), "b".repeat(100)),
                "a".repeat(room - 1),
            ),
        ] {
            let cut = fit(&text);
            assert_eq!(cut, format!("{kept}{CUT}"));
            assert!(units(&cut) <= MESSAGE_UNITS);
        }
        assert!(CUT.contains("已截断"));
    }

    #[test]
    fn batch_follow_refuses_when_confirmation_text_would_be_truncated() -> Result<()> {
        let mut c = db::memory()?;
        let (bot, cfg, w) = follow_bot(&c)?;
        let before = follow::list(&c, &cfg, &w)?.len();
        // 50 addresses each with a 32-character note exceeds Telegram's 4000-unit message limit.
        let note = "备".repeat(32);
        let batch = (1..=50_u32)
            .map(|n| format!("0x{n:040x} {note}"))
            .collect::<Vec<_>>()
            .join("\n");
        let (reply, keys) = dm(&bot, &mut c, 1, 7, &format!("/follow {batch}"))?.unwrap();
        assert!(
            reply.contains("超过 Telegram 单条消息上限") && reply.contains("没有保存任何改动"),
            "{reply}"
        );
        // Must not enter confirmation state or offer a confirm button.
        assert!(!keys.iter().any(|k| k.starts_with("确认跟单")));
        let waiting = format!("{}:confirm:7:7", bot.scope);
        assert!(db::get::<(String, i64)>(&c, &waiting)?.is_none());
        assert_eq!(follow::list(&c, &cfg, &w)?.len(), before);
        Ok(())
    }

    #[test]
    fn follow_confirmation_buttons_cannot_cross_confirm_or_overwrite_concurrent_edits() -> Result<()>
    {
        let mut c = db::memory()?;
        let (bot, cfg, w) = follow_bot(&c)?;
        let a = "0x00000000000000000000000000000000000000a1";
        let b = "0x00000000000000000000000000000000000000b2";
        // User submits request A (msg #2), then before confirming submits request B (msg #3).
        let (_, keys_a) = dm(&bot, &mut c, 2, 7, &format!("/follow {a}"))?.unwrap();
        assert_eq!(keys_a, ["确认跟单 #2", "取消"]);
        let (_, keys_b) = dm(&bot, &mut c, 3, 7, &format!("/follow {b}"))?.unwrap();
        assert_eq!(keys_b, ["确认跟单 #3", "取消"]);
        // Tapping A's stale button must NOT confirm B!
        let (reply, _) = dm(&bot, &mut c, 4, 7, &keys_a[0])?.unwrap();
        assert!(reply.contains("没有保存"), "{reply}");
        assert_eq!(follow::has(&c, a)?, Some(false));
        assert_eq!(follow::has(&c, b)?, Some(false));

        // Bare "确认跟单" without the unique request code also refuses.
        let (_, keys_b2) = dm(&bot, &mut c, 5, 7, &format!("/follow {b}"))?.unwrap();
        assert_eq!(keys_b2, ["确认跟单 #5", "取消"]);
        let (reply, _) = dm(&bot, &mut c, 6, 7, "确认跟单")?.unwrap();
        assert!(reply.contains("没有保存"), "{reply}");
        assert_eq!(follow::has(&c, b)?, Some(false));

        // Concurrent edit via web console between Telegram check and confirm is refused.
        let (_, keys_c) = dm(&bot, &mut c, 7, 7, &format!("/follow {a}"))?.unwrap();
        let existing = w.signals().into_iter().next().unwrap();
        follow::change(
            &c,
            &cfg,
            &w,
            &[Item {
                address: existing.clone(),
                follow: false,
                name: String::new(),
            }],
            By::Web,
            now(),
        )?;
        let (reply, _) = dm(&bot, &mut c, 8, 7, &keys_c[0])?.unwrap();
        assert!(
            reply.contains("没有保存：") && reply.contains("其他窗口或设备修改"),
            "{reply}"
        );
        assert_eq!(follow::has(&c, a)?, Some(false));
        assert_eq!(follow::has(&c, &existing)?, Some(false));

        // Fresh check + matching unique button succeeds cleanly.
        let (_, keys_ok) = dm(&bot, &mut c, 9, 7, &format!("/follow {b}"))?.unwrap();
        let (reply, _) = dm(&bot, &mut c, 10, 7, &keys_ok[0])?.unwrap();
        assert!(reply.contains("已保存"), "{reply}");
        assert_eq!(follow::has(&c, b)?, Some(true));
        Ok(())
    }

    #[tokio::test]
    async fn long_read_only_messages_are_split_into_complete_pages() -> Result<()> {
        let mut c = db::memory()?;
        let mut bot = test_bot()?;
        bot.chats = vec![42];
        // Build a long `/list`-style reply (90 addresses * ~55 chars > 4000 UTF-16 units).
        let lines = (1..=90_u32)
            .map(|n| format!("用户{n:02} 0x{n:040x} · 最近投注 08:15"))
            .collect::<Vec<_>>()
            .join("\n");
        let pages = split_pages(&lines);
        assert_eq!(pages.len(), 2);
        assert!(
            pages
                .iter()
                .all(|p| p.encode_utf16().count() <= MESSAGE_UNITS)
        );
        assert!(pages[0].ends_with("\n（第 1/2 页）"));
        assert!(pages[1].ends_with("\n（第 2/2 页）"));
        // Every single line from 01 to 90 survives across the pages.
        let combined = pages.join("\n");
        for n in 1..=90_u32 {
            assert!(combined.contains(&format!("0x{n:040x}")), "missing {n}");
        }

        // Sending via bot.send delivers both pages and attaches the keyboard only to the last page.
        let ok = (200, json!({"ok":true,"result":{"message_id":1}}));
        let (base, task) = server(vec![ok.clone(), ok]).await?;
        bot.base = base;
        bot.install(&c)?;
        let alert_id = format!("{}:42:10", bot.scope);
        db::emit(&c, &alert_id, "机器人状态", 0, &lines)?;
        assert!(bot.deliver(&mut c).await?);
        let sent = task.await?;
        assert_eq!(sent.len(), 2);
        assert!(sent[0].get("reply_markup").is_none());
        assert!(sent[1].get("reply_markup").is_some());
        assert!(sent[0]["text"].as_str().unwrap().contains("（第 1/2 页）"));
        assert!(sent[1]["text"].as_str().unwrap().contains("（第 2/2 页）"));
        Ok(())
    }

    #[test]
    fn wallet_command_returns_single_wallet_details() -> Result<()> {
        let mut c = db::memory()?;
        let (bot, _cfg, w) = follow_bot(&c)?;
        let leader = w.signals().into_iter().next().unwrap();
        let (reply, _) = dm(&bot, &mut c, 1, 7, &format!("/wallet {}", &leader[..10]))?.unwrap();
        assert!(
            reply.contains("钱包详情：") && reply.contains(&leader) && reply.contains("【战绩】"),
            "{reply}"
        );
        let (usage, _) = dm(&bot, &mut c, 2, 7, "/wallet")?.unwrap();
        assert!(usage.contains("用法：/wallet"), "{usage}");
        Ok(())
    }

    #[tokio::test]
    async fn paginated_unfollow_prompt_never_reverses_to_follow() -> Result<()> {
        let mut c = db::memory()?;
        let (mut bot, cfg, w) = follow_bot(&c)?;
        bot.chats = vec![7];
        bot.install(&c)?;
        // Populate 95 followed accounts so `/unfollow` overflows a single Telegram message.
        let mut g = crate::monitor::Graph::load(&c, &w)?;
        let mut followed = follow::list(&c, &cfg, &w)?;
        let mut added = vec![];
        for n in 1..=85_u32 {
            let a = format!("0x{n:040x}");
            g.accounts.insert(
                a.clone(),
                crate::config::Account {
                    address: a.clone(),
                    group: "manual".into(),
                    name: format!("账号{n:02}"),
                    paper_signal: false,
                },
            );
            followed.insert(a.clone());
            added.push(a);
        }
        g.save(&c)?;
        db::put(&c, follow::IN_FORCE, &followed)?;

        let (prompt_body, _) = dm(&bot, &mut c, 1, 7, "/unfollow")?.unwrap();
        assert!(
            prompt_body.encode_utf16().count() > MESSAGE_UNITS,
            "95 accounts should exceed one Telegram message"
        );
        // Deliver the paginated `/unfollow` prompt through the mock Telegram API.
        let expected_pages = split_pages(&prompt_body).len() + 1; // list pages + dedicated prompt page
        let replies: Vec<_> = (101..101 + expected_pages as i64)
            .map(|id| (200, json!({"ok": true, "result": {"message_id": id}})))
            .collect();
        let (base, task) = server(replies).await?;
        bot.base = base;
        assert!(bot.deliver(&mut c).await?);
        let sent = task.await?;
        assert_eq!(sent.len(), expected_pages);
        // Final message carries force_reply AND the unfollow prompt text.
        let last_msg = sent.last().unwrap();
        assert_eq!(last_msg["reply_markup"]["force_reply"], true);
        assert!(
            last_msg["text"]
                .as_str()
                .unwrap()
                .contains(Mode::Unfollow.prompt())
        );
        let middle_page_id = 102_i64;
        let final_prompt_id = 100 + expected_pages as i64;
        let middle_text = sent[1]["text"].as_str().unwrap();
        assert!(
            !middle_text.contains(Mode::Unfollow.prompt()),
            "page 2 holds only addresses, testing message_id fallback"
        );

        // 1. Replying to the dedicated final prompt with a followed address -> unfollow confirm!
        let target = &added[0];
        let u1 = json!({
            "update_id": 2,
            "message": {
                "message_id": 2,
                "chat": {"id": 7, "type": "private"},
                "from": {"id": 7},
                "text": target,
                "reply_to_message": {
                    "message_id": final_prompt_id,
                    "from": {"id": 1, "is_bot": true, "username": "Predict_Bot"},
                    "text": last_msg["text"].as_str().unwrap()
                }
            }
        });
        assert!(bot.handle(&mut c, &u1)?);
        let body1: String = c.query_row(
            "SELECT body FROM alerts WHERE id LIKE ?1",
            [format!("{}:7:2:%", bot.scope)],
            |r| r.get(0),
        )?;
        assert!(
            body1.contains("取消跟单前的核对：") && body1.contains("确认取消跟单 #2"),
            "{body1}"
        );

        // 2. Replying to page 2 (which has NO prompt text!) with an unknown address STILL stays
        // in Mode::Unfollow (never reverses to "确认跟单"!).
        let stranger = "0x0000000000000000000000000000000000009999";
        let u2 = json!({
            "update_id": 3,
            "message": {
                "message_id": 3,
                "chat": {"id": 7, "type": "private"},
                "from": {"id": 7},
                "text": stranger,
                "reply_to_message": {
                    "message_id": middle_page_id,
                    "from": {"id": 1, "is_bot": true, "username": "Predict_Bot"},
                    "text": middle_text
                }
            }
        });
        assert!(bot.handle(&mut c, &u2)?);
        let body2: String = c.query_row(
            "SELECT body FROM alerts WHERE id=?1 OR id LIKE ?2",
            params![format!("{}:7:3", bot.scope), format!("{}:7:3:%", bot.scope)],
            |r| r.get(0),
        )?;
        assert!(
            body2.contains("不在跟单名单里，没有改动") && !body2.contains("确认跟单"),
            "{body2}"
        );
        Ok(())
    }

    #[test]
    fn missed_and_dated_review_commands_diagnose_problems() -> Result<()> {
        let mut c = db::memory()?;
        let (bot, cfg, w) = follow_bot(&c)?;
        let leader = w.signals().into_iter().next().unwrap();
        // Never before the last midnight in Beijing: the pages are about today.
        let t = now();
        let midnight = t - (t + 28_800_000) % 86_400_000;
        let ago = |ms: i64| (t - ms).max(midnight);
        // Record a freeze alert (db::lock_with format) + a frozen BUY skip + a passive BUY skip today.
        db::emit(
            &c,
            "freeze:9901",
            "市场已冻结",
            ago(60_000),
            "市场 9901\n链上份额与目标成交账本不符，需先核对",
        )?;
        c.execute(
            "INSERT INTO decisions VALUES('tg-miss-1','9901',?,'BUY','U',?,?,?,0,'冻结',40,NULL,NULL,NULL)",
            params![leader, ago(30_200), ago(30_000), ago(30_000)],
        )?;
        c.execute(
            "INSERT INTO decisions VALUES('tg-miss-2','9901',?,'BUY','U',?,?,?,0,'被动买入',40,NULL,NULL,NULL)",
            params![leader, ago(20_200), ago(20_000), ago(20_000)],
        )?;
        let (cfg_p, w_p) = (cfg.clone(), w.clone());
        let bot = bot.with_pages(Arc::new(move |c: &Connection, page: Page| match page {
            Page::Review => crate::review::page(c, &cfg_p, &w_p, now()),
            Page::Missed => crate::review::missed_page(c, &cfg_p, &w_p, "", now()),
            _ => Ok(String::new()),
        }));
        let (rev, _) = dm(&bot, &mut c, 1, 7, "/review")?.unwrap();
        assert!(
            rev.contains("【问题速览】")
                && rev.contains("未买上 1 处")
                && rev.contains("市场已冻结：链上份额与目标成交账本不符，需先核对"),
            "{rev}"
        );
        let (missed, _) = dm(&bot, &mut c, 2, 7, "未跟排查")?.unwrap();
        assert!(
            missed.contains("未跟排查 · 今天 ")
                && missed.contains("市场已冻结：链上份额与目标成交账本不符，需先核对"),
            "{missed}"
        );
        let (missed_w, _) = dm(&bot, &mut c, 3, 7, &format!("/missed {}", &leader[..10]))?.unwrap();
        assert!(
            missed_w.contains(&leader) && missed_w.contains("挂单被吃（只跟主动买） 1 笔"),
            "{missed_w}"
        );
        let (rev_y, _) = dm(&bot, &mut c, 4, 7, "/review 昨天")?.unwrap();
        assert!(rev_y.contains("复盘 · 20"), "{rev_y}");
        let (rev_bad, _) = dm(&bot, &mut c, 5, 7, "/review 明天")?.unwrap();
        assert!(rev_bad.contains("用法：/review"), "{rev_bad}");
        Ok(())
    }

    #[test]
    fn telegram_shows_the_total_loss_limit_and_its_changes_keep_the_count() -> Result<()> {
        let mut c = db::memory()?;
        let (mut bot, cfg, _) = follow_bot(&c)?;
        risk::adopt(&c, &cfg, now())?;
        bot.chats.push(42);
        bot.install(&c)?;
        for (id, page) in [(1, "/settings"), (2, "/status")] {
            let (off, _) = dm(&bot, &mut c, id, 7, page)?.unwrap();
            assert!(!off.contains("累计亏损"), "{off}");
        }
        let base = Risk::load(&c, &cfg)?;
        let new = Risk {
            total_loss: "200".parse()?,
            ..base.clone()
        };
        risk::change(&c, &cfg, &base, &new, now())?;
        let net = -50 * 10_i128.pow(18);
        let count = json!({"since": 1_797_431_548_000_i64, "net_wei": net, "stopped": false});
        db::put(&c, "total_loss", &count)?;
        let line = "累计亏损 50 / 200 U（12-16 22:32 起算）";
        let (settings, _) = dm(&bot, &mut c, 3, 7, "/settings")?.unwrap();
        assert!(settings.contains(&format!(" U · {line}\n")), "{settings}");
        let (status, _) = tap(&bot, &mut c, 4, 7, "/status")?.unwrap();
        assert!(status.ends_with(&format!("\n{line}")), "{status}");
        // Another setting changed here leaves the limit and what it has counted alone.
        dm(&bot, &mut c, 5, 7, "/fixed 4")?.unwrap();
        dm(&bot, &mut c, 6, 7, "确认修改风控 #5")?.unwrap();
        let after = Risk::load(&c, &cfg)?;
        assert_eq!(
            (after.fixed, after.total_loss),
            ("4".parse()?, "200".parse()?)
        );
        assert_eq!(db::get::<Value>(&c, "total_loss")?, Some(count));
        Ok(())
    }
    #[test]
    fn telegram_settings_ratio_fixed_and_instant_follow_commands() -> Result<()> {
        let mut c = db::memory()?;
        let (mut bot, cfg, w) = follow_bot(&c)?;
        risk::adopt(&c, &cfg, now())?;
        bot.chats.push(42);
        bot.install(&c)?;

        // 1. `/settings` shows current sizing & trigger status cleanly.
        let (s0, _) = dm(&bot, &mut c, 1, 7, "/settings")?.unwrap();
        assert!(
            s0.contains("跟单设置")
                && s0.contains("固定金额：每单 5 U")
                && s0.contains("即时跟单已关闭")
                && s0.contains("/ratio 10% 50")
                && s0.contains("/instant on"),
            "{s0}"
        );

        // 2. Group chat cannot modify ratio or instant-follow.
        let (grp, _) = tap(&bot, &mut c, 2, 7, "/ratio 10% 8")?.unwrap();
        assert!(grp.contains("只能在和机器人的私信里修改"), "{grp}");
        let (grp_i, _) = tap(&bot, &mut c, 3, 7, "/instant on")?.unwrap();
        assert!(grp_i.contains("只能在和机器人的私信里修改"), "{grp_i}");

        // 3. A number without `%` is not guessed at: the console takes 1 for 1%.
        for (update, typed, one, other) in [
            (4, "/ratio 10", "10%", "就写"),
            (5, "/ratio 1", "1%", "100%"),
            (6, "/ratio 0.05 8 net", "0.05%", "5%"),
            (7, "/cap 0.1", "0.1%", "10%"),
            (8, "/chasepct 0.2", "0.2%", "20%"),
            (9, "/shrink on 0.4", "0.4%", "40%"),
        ] {
            let (hint, keys) = dm(&bot, &mut c, update, 7, typed)?.unwrap();
            assert!(hint.contains("比例要带百分号"), "{typed}: {hint}");
            assert!(hint.contains(one) && hint.contains(other), "{hint}");
            assert!(
                !keys.iter().any(|k| k.contains("确认")),
                "{typed}: {keys:?}"
            );
        }

        // 4. `/ratio 10% 8` previews diff + examples + bound confirmation button.
        let (p_ratio, keys_ratio) = dm(&bot, &mut c, 10, 7, "/ratio 10% 8")?.unwrap();
        assert!(
            p_ratio.contains("修改跟单比例前的核对")
                && p_ratio.contains("目标买入额 × 10%")
                && p_ratio.contains("目标 100 U → 我跟 8 U")
                && p_ratio.contains("确认修改风控 #10"),
            "{p_ratio}"
        );
        assert_eq!(keys_ratio, ["确认修改风控 #10", "取消"]);

        // 5. Cross-confirm guard: issuing `/instant on` (#11) supersedes #10, so #10 cannot apply #11.
        let (p_inst, keys_inst) = dm(&bot, &mut c, 11, 7, "/instant on")?.unwrap();
        assert!(p_inst.contains("开启即时跟单前的核对"), "{p_inst}");
        assert_eq!(keys_inst, ["确认修改风控 #11", "取消"]);
        let (stale_confirm, _) = dm(&bot, &mut c, 12, 7, "确认修改风控 #10")?.unwrap();
        assert!(stale_confirm.contains("没有保存"), "{stale_confirm}");
        assert!(!Risk::load(&c, &cfg)?.instant_follow);

        // 6. Tapping `即时跟单` button toggles instant_follow with confirmation.
        let (p_btn, keys_btn) = dm(&bot, &mut c, 13, 7, "即时跟单")?.unwrap();
        assert!(p_btn.contains("开启即时跟单前的核对"), "{p_btn}");
        assert_eq!(keys_btn, ["确认修改风控 #13", "取消"]);
        let (saved_inst, _) = dm(&bot, &mut c, 14, 7, "确认修改风控 #13")?.unwrap();
        assert!(
            saved_inst.contains("已保存，下一笔决策起生效") && saved_inst.contains("即时跟单"),
            "{saved_inst}"
        );
        assert!(Risk::load(&c, &cfg)?.instant_follow);
        let chk = crate::check::text(&c, &cfg, &w, now())?;
        assert!(chk.contains("跟单条件：即时跟单"), "{chk}");

        // 7. Apply `/ratio 10% 8` cleanly and verify `/settings` reflects both changes.
        let (_, _) = dm(&bot, &mut c, 15, 7, "/ratio 10% 8")?.unwrap();
        let (saved_ratio, _) = dm(&bot, &mut c, 16, 7, "确认修改风控 #15")?.unwrap();
        assert!(
            saved_ratio.contains("已保存，下一笔决策起生效"),
            "{saved_ratio}"
        );
        let r = Risk::load(&c, &cfg)?;
        assert_eq!(r.ratio, "0.1".parse()?);
        assert_eq!(r.max_order, "8".parse()?);
        assert!(r.instant_follow);
        let (s1, _) = dm(&bot, &mut c, 17, 7, "跟单设置")?.unwrap();
        assert!(
            s1.contains("按比例：目标买入额 × 10%，单笔上限 8 U")
                && s1.contains("即时跟单（已开启）"),
            "{s1}"
        );

        // 8. Switch back to fixed amount via `/fixed 6` (keeping instant_follow on).
        let (p_fix, keys_fix) = dm(&bot, &mut c, 18, 7, "/fixed 6")?.unwrap();
        assert!(p_fix.contains("修改每单固定金额前的核对"), "{p_fix}");
        assert_eq!(keys_fix, ["确认修改风控 #18", "取消"]);
        let (saved_fix, _) = dm(&bot, &mut c, 19, 7, "确认修改风控 #18")?.unwrap();
        assert!(
            saved_fix.contains("已保存，下一笔决策起生效"),
            "{saved_fix}"
        );
        let r2 = Risk::load(&c, &cfg)?;
        assert_eq!(r2.ratio, ZERO);
        assert_eq!(r2.fixed, "6".parse()?);
        assert!(r2.instant_follow);

        // 9. Turn instant_follow back off via `/instant off`.
        let (p_off, _) = dm(&bot, &mut c, 20, 7, "/instant off")?.unwrap();
        assert!(p_off.contains("关闭即时跟单前的核对"), "{p_off}");
        let (saved_off, _) = dm(&bot, &mut c, 21, 7, "确认修改风控 #20")?.unwrap();
        assert!(
            saved_off.contains("已保存，下一笔决策起生效"),
            "{saved_off}"
        );
        assert!(!Risk::load(&c, &cfg)?.instant_follow);
        Ok(())
    }

    #[test]
    fn telegram_monitor_active_sleeping_wake_and_refresh_commands() -> Result<()> {
        let mut c = db::memory()?;
        let (mut bot, cfg, w) = follow_bot(&c)?;
        bot.chats.push(42);
        bot.install(&c)?;
        let now_ms = now();
        let ten_days_ago = now_ms - 10 * 86_400_000;
        let sleeper = w.accounts[0].address.clone();

        // Make `sleeper` watch-only with 10-day confirmed zero balance so it enters Dormant.
        let mut list = follow::list(&c, &cfg, &w)?;
        list.remove(&sleeper);
        db::put(&c, follow::IN_FORCE, &list)?;
        let mut g = crate::monitor::Graph::load(&c, &w)?;
        g.snapshot(
            &c,
            &cfg,
            &crate::monitor::Balances::from([(sleeper.clone(), ZERO)]),
            100,
            ten_days_ago,
        )?;
        g.snapshot(
            &c,
            &cfg,
            &crate::monitor::Balances::from([(sleeper.clone(), ZERO)]),
            200,
            now_ms - 60_000,
        )?;
        g.save(&c)?;
        let mut st = crate::tier::WalletMonitor::load_one(&c, &sleeper)?;
        st.zero_since_ms = Some(ten_days_ago);
        st.balance_checked_ms = now_ms - 60_000;
        st.save_one(&c, &sleeper)?;
        db::put(
            &c,
            &format!("activity_status:{sleeper}"),
            &follow::WalletActivityStatus {
                last_checked_ms: now_ms - 60_000,
                last_ok_ms: Some(now_ms - 60_000),
                v1_ok: Some(true),
                v2_ok: Some(true),
                consecutive_failures: 0,
                last_error: None,
            },
        )?;

        // 1. Read-only `/monitor`, `/active`, `/sleeping` work in both DM and group chats.
        let (mon, _) = dm(&bot, &mut c, 1, 7, "/monitor")?.unwrap();
        assert!(
            mon.contains("钱包监控资源与分层状态")
                && mon.contains("⚪ 长期休眠：1")
                && mon.contains("/ 100"),
            "{mon}"
        );
        let (act, _) = tap(&bot, &mut c, 2, 7, "/active")?.unwrap();
        assert!(act.contains("活跃监控钱包"), "{act}");
        let (slp, _) = dm(&bot, &mut c, 3, 7, "/sleeping")?.unwrap();
        assert!(
            slp.contains("低频与休眠钱包") && slp.contains(&sleeper),
            "{slp}"
        );

        // 2. Group chat cannot invoke `/wake` or `/refresh`.
        let (gw, _) = tap(&bot, &mut c, 4, 7, &format!("/wake {sleeper}"))?.unwrap();
        assert!(gw.contains("只能在和机器人的私信里"), "{gw}");
        let (gr, _) = tap(&bot, &mut c, 5, 7, &format!("/refresh {sleeper}"))?.unwrap();
        assert!(gr.contains("只能在和机器人的私信里"), "{gr}");

        // 3. Private chat `/wake` wakes `sleeper` to Priority without enabling follow.
        let (woke, _) = dm(&bot, &mut c, 6, 7, &format!("/wake {}", &sleeper[..10]))?.unwrap();
        assert!(
            woke.contains("已唤醒并加入优先核验队列") && woke.contains(&sleeper),
            "{woke}"
        );
        assert_eq!(follow::has(&c, &sleeper)?, Some(false));
        assert_eq!(
            crate::tier::evaluate_all(&c, &cfg, &w, now_ms)?.wallets[&sleeper].tier,
            crate::tier::Tier::Priority
        );

        // 4. Private chat `/refresh` schedules immediate re-verification cleanly.
        let (refr, _) = dm(&bot, &mut c, 7, 7, &format!("/refresh {}", &sleeper[..10]))?.unwrap();
        assert!(
            refr.contains("已排入立即核验队列") && refr.contains(&sleeper),
            "{refr}"
        );
        assert_eq!(follow::has(&c, &sleeper)?, Some(false));

        // 5. `/wallet` detail view includes monitoring tier and reason.
        let (wd, _) = dm(&bot, &mut c, 8, 7, &format!("/wallet {}", &sleeper[..10]))?.unwrap();
        assert!(wd.contains("监控分层：") && wd.contains("重点监控"), "{wd}");
        Ok(())
    }

    #[tokio::test]
    async fn telegram_normalizes_legacy_queued_links_and_accepts_pasted_urls() -> Result<()> {
        let mut c = db::memory()?;
        let mut bot = test_bot()?;
        bot.chats = vec![42];
        let ok = (200, json!({"ok":true,"result":{"message_id":1}}));
        let (base, task) = server(vec![ok.clone(), ok.clone(), ok.clone(), ok]).await?;
        bot.base = base;
        bot.install(&c)?;

        let lower = "0x02d202e2ff628c84f3458575dc49a7ce1bb74137";
        let expected_url =
            "https://predict.fun/zh-cn/portfolio/0x02d202e2fF628C84f3458575dC49a7CE1bB74137";
        let legacy1 = format!(
            "【实盘 · 余额超线】2026-12-19 08:00:00 北京时间\n🎯 目标钱包 {lower}\nhttps://predict.fun/profile/{lower}\n另一行"
        );
        let legacy2 = format!(
            "【实盘 · 模拟跟单】2026-12-19 08:01:00 北京时间\n中文和Emoji🚀 {lower}\nhttps://predict.fun/zh-cn/profile/{lower}"
        );
        // Exceed MESSAGE_UNITS (4000 UTF-16 code units) so `split_pages` genuinely emits 2 pages.
        let filler = "历史回放明细行，包含中文和表情🔥，验证分页与实体偏移。\n".repeat(145);
        let legacy_long = format!(
            "【实盘 · 新关联账号】2026-12-19 08:02:00 北京时间\n{filler}末尾钱包 {lower}\nhttps://predict.fun/profile/{lower}"
        );
        for (id, body, attempts) in [("legacy-q1", &legacy1, 0i64), ("legacy-q2", &legacy2, 2i64)] {
            c.execute(
                "INSERT INTO alerts(id,kind,created_ms,body) VALUES(?,'余额超线',1000,?)",
                params![id, body],
            )?;
            c.execute(
                "INSERT INTO delivery(alert,chat,state,attempts,due_ms,lease_until) VALUES(?,42,'queued',?,0,0)",
                params![id, attempts],
            )?;
        }
        // Deliver both queued & retried legacy alerts.
        let mut delivered = 0;
        while bot.deliver(&mut c).await? {
            delivered += 1;
        }
        assert_eq!(delivered, 2);

        // Also test multi-page paginated legacy message via direct send.
        let _ = bot
            .send(&Delivery {
                id: "legacy-paged".into(),
                chat: 42,
                kind: "新关联账号".into(),
                text: legacy_long,
                attempts: 0,
                lease: 0,
            })
            .await;

        let sent = tokio::time::timeout(Duration::from_secs(5), task).await??;
        assert_eq!(sent.len(), 4);
        let assert_marked_only_lower = |idx: usize, msg: &Value| -> Result<()> {
            let txt = msg["text"].as_str().unwrap();
            assert!(!txt.contains("/profile/"), "msg {idx}: {txt}");
            assert!(txt.contains(expected_url), "msg {idx}: {txt}");
            let ents = msg["entities"].as_array().unwrap();
            assert_eq!(ents.len(), 1, "msg {idx}: {ents:?}");
            let off = ents[0]["offset"].as_u64().unwrap() as usize;
            let len = ents[0]["length"].as_u64().unwrap() as usize;
            let utf16: Vec<u16> = txt.encode_utf16().collect();
            let marked = String::from_utf16(&utf16[off..off + len])?;
            assert_eq!(marked, lower);
            Ok(())
        };
        assert_marked_only_lower(0, &sent[0])?;
        assert_marked_only_lower(1, &sent[1])?;
        let page1 = sent[2]["text"].as_str().unwrap();
        assert!(page1.ends_with("（第 1/2 页）"), "{page1}");
        assert!(!page1.contains("/profile/"));
        let page2 = sent[3]["text"].as_str().unwrap();
        assert!(page2.ends_with("（第 2/2 页）"), "{page2}");
        assert_marked_only_lower(3, &sent[3])?;
        // Stored SQLite rows MUST remain untouched!
        let stored1: String =
            c.query_row("SELECT body FROM alerts WHERE id='legacy-q1'", [], |r| {
                r.get(0)
            })?;
        assert_eq!(stored1, legacy1);

        // Pasting a Predict portfolio URL alone in DM triggers follow preview (Ask::Paste),
        // while a BscScan tx URL is NOT misrecognized as a wallet address.
        assert_eq!(
            ask(expected_url, Some("Bot"), None),
            Some(Ask::Paste(Mode::Follow))
        );
        let tx_url = format!("https://bscscan.com/tx/{}", crate::protocol::keccak("tx1"));
        assert_eq!(ask(&tx_url, Some("Bot"), None), None);
        Ok(())
    }

    #[test]
    fn telegram_execution_enhancement_commands_work_end_to_end() -> Result<()> {
        let mut c = db::memory()?;
        let (mut bot, cfg, w) = follow_bot(&c)?;
        risk::adopt(&c, &cfg, now())?;
        bot.chats.push(42);
        bot.install(&c)?;

        // Group chats must be refused for all new execution commands.
        for (idx, cmd) in ["/cap 10%", "/shrink on 90%", "/wait 250", "/chasepct 20%"]
            .iter()
            .enumerate()
        {
            let (grp, _) = tap(&bot, &mut c, 2 + idx as i64, 7, cmd)?.unwrap();
            assert!(grp.contains("私信"), "{cmd}: {grp}");
        }

        // 1. `/ratio 10% 8 shares` -> TargetShares mode.
        let (p1, k1) = dm(&bot, &mut c, 10, 7, "/ratio 10% 8 shares")?.unwrap();
        assert!(p1.contains("目标买入份额 × 10%"), "{p1}");
        assert_eq!(k1, ["确认修改风控 #10", "取消"]);
        let (s1, _) = dm(&bot, &mut c, 11, 7, "确认修改风控 #10")?.unwrap();
        assert!(s1.contains("已保存"), "{s1}");
        assert_eq!(
            Risk::load(&c, &cfg)?.sizing_mode,
            risk::SizingMode::TargetShares
        );

        // 2. `/cap 10%` -> max_balance_pct = 0.1.
        let (p2, _) = dm(&bot, &mut c, 12, 7, "/cap 10%")?.unwrap();
        assert!(p2.contains("不超过可用余额 10%"), "{p2}");
        dm(&bot, &mut c, 13, 7, "确认修改风控 #12")?.unwrap();
        assert_eq!(Risk::load(&c, &cfg)?.max_balance_pct, "0.1".parse()?);

        // 3. `/shrink on 90%` -> dynamic_shrink = true, min_fill_ratio = 0.9.
        let (p3, _) = dm(&bot, &mut c, 14, 7, "/shrink on 90%")?.unwrap();
        assert!(p3.contains("开启（最低凑齐 90%）"), "{p3}");
        dm(&bot, &mut c, 15, 7, "确认修改风控 #14")?.unwrap();
        let r3 = Risk::load(&c, &cfg)?;
        assert!(r3.dynamic_shrink && r3.min_fill_ratio == "0.9".parse()?);

        // 4. `/wait 250` -> limit_wait_ms = 250.
        let (p4, _) = dm(&bot, &mut c, 16, 7, "/wait 250")?.unwrap();
        assert!(p4.contains("开启（最长等 250 毫秒）"), "{p4}");
        dm(&bot, &mut c, 17, 7, "确认修改风控 #16")?.unwrap();
        assert_eq!(Risk::load(&c, &cfg)?.limit_wait_ms, 250);

        // 5. `/chasepct 20%` -> max_chase_pct = 0.2.
        let (p5, _) = dm(&bot, &mut c, 18, 7, "/chasepct 20%")?.unwrap();
        assert!(p5.contains("不超过目标均价 +20%"), "{p5}");
        dm(&bot, &mut c, 19, 7, "确认修改风控 #18")?.unwrap();
        assert_eq!(Risk::load(&c, &cfg)?.max_chase_pct, "0.2".parse()?);

        // 6. `/settings` & `/check` surface all enabled protections cleanly.
        let (st, _) = dm(&bot, &mut c, 20, 7, "/settings")?.unwrap();
        assert!(
            st.contains("目标买入份额 × 10%")
                && st.contains("余额占比 ≤ 10%")
                && st.contains("相对追价上限 +20%")
                && st.contains("动态缩单 ≥ 90%")
                && st.contains("限价短等 250 ms"),
            "{st}"
        );
        let chk = crate::check::text(&c, &cfg, &w, now())?;
        assert!(
            chk.contains("目标买入份额")
                && chk.contains("且不超过余额 10%")
                && chk.contains("相对追价上限 +20%")
                && chk.contains("动态缩单 ≥ 90%")
                && chk.contains("限价短等 250 ms"),
            "{chk}"
        );
        // 7. `/shrink on 0%` must be refused, and `/shrink off` clears `min_fill_ratio` to ZERO.
        let (bad_s, _) = dm(&bot, &mut c, 21, 7, "/shrink on 0%")?.unwrap();
        assert!(bad_s.contains("不能填 0%"), "{bad_s}");
        let (off_s, _) = dm(&bot, &mut c, 22, 7, "/shrink off")?.unwrap();
        assert!(off_s.contains("关闭（必须全额凑齐）"), "{off_s}");
        dm(&bot, &mut c, 23, 7, "确认修改风控 #22")?.unwrap();
        let r_off = Risk::load(&c, &cfg)?;
        assert!(!r_off.dynamic_shrink && r_off.min_fill_ratio == ZERO);
        Ok(())
    }

    #[test]
    fn the_fixed_chase_is_changed_in_a_private_chat() -> Result<()> {
        let mut c = db::memory()?;
        let (mut bot, mut cfg, w) = follow_bot(&c)?;
        cfg.chase = "0.01".parse()?;
        cfg.max_price = "0.95".parse()?;
        bot = bot.with_settings(cfg.clone(), w.clone());
        risk::adopt(&c, &cfg, now())?;
        bot.chats.push(42);
        bot.install(&c)?;
        let chase = |c: &Connection| -> Result<Option<Amount>> { Ok(Risk::load(c, &cfg)?.chase) };
        let asks = |keys: &[String]| keys.iter().any(|k| k.contains("确认"));

        let (group, _) = tap(&bot, &mut c, 1, 7, "/chase 0.2")?.unwrap();
        assert!(group.contains("只能在和机器人的私信里修改"), "{group}");

        // Alone it says what is in force and what that comes to.
        let (shown, keys) = dm(&bot, &mut c, 2, 7, "/chase")?.unwrap();
        assert!(
            shown.contains("当前：最多比对方均价贵 0.01；最高买价 0.95")
                && shown.contains("0.2 → 0.21，0.5 → 0.51，0.7 → 0.71")
                && shown.contains("用法：/chase 0.05"),
            "{shown}"
        );
        assert!(!asks(&keys), "{keys:?}");

        // What is easily typed by mistake is explained and changes nothing.
        for (n, (typed, hint)) in [
            ("off", "发 /chase 0）"),
            ("关闭", "/chasepct off"),
            ("20%", "发 /chasepct 20%"),
            ("20％", "填价格，不填百分比"),
            ("1", "必须小于 1"),
            ("20", "必须小于 1"),
            ("-0.2", "格式不对"),
            ("0.2 0.7", "格式不对"),
            ("两毛", "格式不对"),
        ]
        .into_iter()
        .enumerate()
        {
            let typed = format!("/chase {typed}");
            let (said, keys) = dm(&bot, &mut c, 10 + n as i64, 7, &typed)?.unwrap();
            assert!(said.contains(hint), "{typed}: {said}");
            assert!(!asks(&keys), "{typed}: {keys:?}");
        }
        assert_eq!(chase(&c)?, None);

        // The check before saving, with what it comes to. Nothing is saved without the button.
        db::put(&c, "live", &true)?;
        let (check, keys) = dm(&bot, &mut c, 30, 7, "/chase 0.2")?.unwrap();
        assert!(
            check.contains("修改固定追价前的核对：\n固定追价：0.01 → 0.2\n最多出到")
                && check.contains("0.5 → 0.7")
                && check.contains("胜率要超过 70% 才不亏")
                && check.contains("⚠️ 实盘提醒"),
            "{check}"
        );
        assert!(!check.contains("相对追价上限"), "{check}");
        assert_eq!(keys, ["确认修改风控 #30", "取消"]);
        assert_eq!(chase(&c)?, None);
        let (saved, _) = dm(&bot, &mut c, 31, 7, "确认修改风控 #30")?.unwrap();
        assert!(saved.contains("已保存"), "{saved}");
        assert_eq!(chase(&c)?, Some("0.2".parse()?));
        let (page, _) = dm(&bot, &mut c, 32, 7, "/settings")?.unwrap();
        assert!(page.contains("固定追价 +0.2 · 最高买价 0.95"), "{page}");
        let page = crate::check::text(&c, &cfg, &w, now())?;
        assert!(page.contains("，固定追价 +0.2"), "{page}");

        // Written the way the pages show it. A smaller one is no risk to warn of.
        for (n, typed, want) in [(40, "+0.15", "0.15"), (42, "＋0.1", "0.1")] {
            let (check, keys) = dm(&bot, &mut c, n, 7, &format!("/chase {typed}"))?.unwrap();
            assert!(
                !check.contains("实盘提醒") && !check.contains("胜率"),
                "{check}"
            );
            assert!(asks(&keys), "{typed}: {keys:?}");
            dm(&bot, &mut c, n + 1, 7, &format!("确认修改风控 #{n}"))?.unwrap();
            assert_eq!(chase(&c)?, Some(want.parse()?), "{typed}");
        }

        // With a tighter cap in percent a larger chase changes nothing, and the check says so.
        dm(&bot, &mut c, 50, 7, "/chasepct 5%")?.unwrap();
        dm(&bot, &mut c, 51, 7, "确认修改风控 #50")?.unwrap();
        let (shown, _) = dm(&bot, &mut c, 52, 7, "/chase")?.unwrap();
        assert!(
            shown.contains("最多比对方均价贵 0.1，并且不超过均价的 +5%")
                && shown.contains("0.5 → 0.525"),
            "{shown}"
        );
        let (check, _) = dm(&bot, &mut c, 53, 7, "/chase 0.3")?.unwrap();
        assert!(
            check.contains("0.5 → 0.525")
                && check.contains("相对追价上限 +5% 比固定追价 0.3 更紧，先按它算"),
            "{check}"
        );
        dm(&bot, &mut c, 54, 7, "取消")?.unwrap();
        let (check, _) = dm(&bot, &mut c, 55, 7, "/chasepct off")?.unwrap();
        assert!(check.contains("0.5 → 0.6，0.7 → 0.8"), "{check}");
        dm(&bot, &mut c, 56, 7, "确认修改风控 #55")?.unwrap();

        // Back at the file's own value there is nothing of it left in the ledger.
        dm(&bot, &mut c, 60, 7, "/chase 0.01")?.unwrap();
        dm(&bot, &mut c, 61, 7, "确认修改风控 #60")?.unwrap();
        assert_eq!(chase(&c)?, None);
        let (same, keys) = dm(&bot, &mut c, 62, 7, "/chase 0.01")?.unwrap();
        assert!(same.contains("没有改动") && !asks(&keys), "{same}");
        Ok(())
    }

    #[test]
    fn telegram_copy_mode_command_switches_all_three_modes_safely() -> Result<()> {
        let mut c = db::memory()?;
        let (mut bot, cfg, _) = follow_bot(&c)?;
        risk::adopt(&c, &cfg, now())?;
        bot.chats.push(42);
        bot.install(&c)?;

        // Group chat must refuse /mode changes.
        let (grp, _) = tap(&bot, &mut c, 1, 7, "/mode independent")?.unwrap();
        assert!(grp.contains("私信"), "{grp}");

        // Bare `/mode` displays current mode and options without modifying state.
        let (help, _) = dm(&bot, &mut c, 2, 7, "/mode")?.unwrap();
        assert!(
            help.contains("当前跟单模式：单地址优先（先到先跟）")
                && help.contains("/mode independent")
                && help.contains("/mode quorum 2"),
            "{help}"
        );

        // Switch to independent mode with bound confirmation.
        let (p1, k1) = dm(&bot, &mut c, 10, 7, "/mode independent")?.unwrap();
        assert!(p1.contains("多地址独立"), "{p1}");
        assert_eq!(k1, ["确认修改风控 #10", "取消"]);
        let (s1, _) = dm(&bot, &mut c, 11, 7, "确认修改风控 #10")?.unwrap();
        assert!(s1.contains("已保存"), "{s1}");
        assert_eq!(Risk::load(&c, &cfg)?.copy_mode, risk::CopyMode::Independent);
        let (st1, _) = dm(&bot, &mut c, 12, 7, "/settings")?.unwrap();
        assert!(st1.contains("跟单模式：多地址独立（各买各卖）"), "{st1}");

        // Invalid quorum count (< 2) rejected.
        let (bad_q, _) = dm(&bot, &mut c, 13, 7, "/mode quorum 1")?.unwrap();
        assert!(bad_q.contains("2 到 10"), "{bad_q}");

        // Switch to quorum 3.
        let (p2, k2) = dm(&bot, &mut c, 14, 7, "/mode quorum 3")?.unwrap();
        assert!(p2.contains("多地址同向确认") && p2.contains("3 个"), "{p2}");
        assert_eq!(k2, ["确认修改风控 #14", "取消"]);
        dm(&bot, &mut c, 15, 7, "确认修改风控 #14")?.unwrap();
        let r2 = Risk::load(&c, &cfg)?;
        assert_eq!(r2.copy_mode, risk::CopyMode::Quorum);
        assert_eq!(r2.effective_confirmations(&cfg), 3);
        let (st2, _) = dm(&bot, &mut c, 16, 7, "/settings")?.unwrap();
        assert!(st2.contains("多地址同向确认（需 3 个账号同向）"), "{st2}");

        // Switch back to single_leader.
        let (p3, _) = dm(&bot, &mut c, 17, 7, "/mode single")?.unwrap();
        assert!(p3.contains("单地址优先"), "{p3}");
        dm(&bot, &mut c, 18, 7, "确认修改风控 #17")?.unwrap();
        let r3 = Risk::load(&c, &cfg)?;
        assert_eq!(r3.copy_mode, risk::CopyMode::SingleLeader);
        assert_eq!(r3.effective_confirmations(&cfg), 1);
        Ok(())
    }

    #[test]
    fn telegram_shrink_40pct_add_and_requote_commands_work_safely() -> Result<()> {
        let mut c = db::memory()?;
        let (mut bot, cfg, _) = follow_bot(&c)?;
        risk::adopt(&c, &cfg, now())?;
        bot.chats.push(42);
        bot.install(&c)?;

        // Group chat must refuse /add and /requote.
        let (grp_add, _) = tap(&bot, &mut c, 1, 7, "/add 2")?.unwrap();
        assert!(grp_add.contains("私信"), "{grp_add}");
        let (grp_rq, _) = tap(&bot, &mut c, 2, 7, "/requote on")?.unwrap();
        assert!(grp_rq.contains("私信"), "{grp_rq}");

        // `/shrink on 40%` now passes validation (10%–100%), while `/shrink on 5%` is rejected.
        let (bad_s, _) = dm(&bot, &mut c, 3, 7, "/shrink on 5%")?.unwrap();
        assert!(bad_s.contains("0.1 到 1"), "{bad_s}");
        let (p_s, k_s) = dm(&bot, &mut c, 4, 7, "/shrink on 40%")?.unwrap();
        assert!(p_s.contains("40%"), "{p_s}");
        assert_eq!(k_s, ["确认修改风控 #4", "取消"]);
        dm(&bot, &mut c, 5, 7, "确认修改风控 #4")?.unwrap();
        let r1 = Risk::load(&c, &cfg)?;
        assert!(r1.dynamic_shrink);
        assert_eq!(r1.effective_min_fill_ratio(), "0.4".parse()?);

        // `/add 2` enables consecutive add-ons up to 2, `/add 15` is rejected.
        let (bad_a, _) = dm(&bot, &mut c, 6, 7, "/add 15")?.unwrap();
        assert!(bad_a.contains("最多 10"), "{bad_a}");
        let (p_a, k_a) = dm(&bot, &mut c, 7, 7, "/add 2")?.unwrap();
        assert!(p_a.contains("最多加仓 2 次"), "{p_a}");
        assert_eq!(k_a, ["确认修改风控 #7", "取消"]);
        dm(&bot, &mut c, 8, 7, "确认修改风控 #7")?.unwrap();
        assert_eq!(Risk::load(&c, &cfg)?.max_adds, 2);

        // `/requote on` reminds user to enable /wait when limit_wait_ms == 0, and saves on confirm.
        let (p_rq, k_rq) = dm(&bot, &mut c, 9, 7, "/requote on")?.unwrap();
        assert!(
            p_rq.contains("零成交作废安全重报") && p_rq.contains("/wait"),
            "{p_rq}"
        );
        assert_eq!(k_rq, ["确认修改风控 #9", "取消"]);
        dm(&bot, &mut c, 10, 7, "确认修改风控 #9")?.unwrap();
        assert!(Risk::load(&c, &cfg)?.requote_on_zero_fill);

        // `/settings` surfaces all new controls clearly.
        let (st, _) = dm(&bot, &mut c, 11, 7, "/settings")?.unwrap();
        assert!(
            st.contains("动态缩单 ≥ 40%")
                && st.contains("同向加仓 ≤ 2 次")
                && st.contains("零成交安全重报开"),
            "{st}"
        );
        Ok(())
    }

    #[test]
    fn add_off_stops_adding_in_every_sizing_mode() -> Result<()> {
        use crate::risk::{AddLimit, SizingMode, WalletRule};
        // For a wallet without settings of its own, and for one that is followed by net
        // position whatever the others are.
        let limits = |r: &Risk| {
            let own = WalletRule {
                sizing_mode: Some(SizingMode::TargetNetPosition),
                ratio: Some("0.05".parse().unwrap()),
                ..Default::default()
            };
            [None, Some(&own)].map(|rule| {
                let net = crate::net_pos::is_net_position_mode(r, rule).is_some();
                r.effective_add_limit(net, rule)
            })
        };
        // However "none" is written. "0次" used to be taken for a count, and a count of 0 is
        // no limit to a wallet that is followed by net position.
        let none = ["/add off", "/add 0", "/add 0次", "/add 0 次", "/add 00"];
        let modes = [SizingMode::TargetNetPosition, SizingMode::TargetCash];
        for (mode, off) in modes.into_iter().flat_map(|m| none.map(|off| (m, off))) {
            let mut c = db::memory()?;
            let (mut bot, cfg, _) = follow_bot(&c)?;
            risk::adopt(&c, &cfg, now())?;
            bot.chats.push(42);
            bot.install(&c)?;
            let mut r = Risk::load(&c, &cfg)?;
            r.sizing_mode = mode;
            r.ratio = "0.05".parse()?;
            r.max_adds = 2;
            db::put(&c, "risk", &r)?;
            assert_eq!(limits(&r), [AddLimit::Max(2); 2]);
            let mut n = 0;
            let mut send = |c: &mut Connection, text: &str| -> Result<String> {
                n += 1;
                Ok(dm(&bot, c, n, 7, text)?.unwrap().0)
            };

            let p = send(&mut c, off)?;
            assert!(p.contains("最多加仓 2 次 → 禁止同向加仓"), "{off}：{p}");
            assert!(!p.contains("不限"), "{off}：{p}");
            send(&mut c, "确认修改风控 #1")?;
            let r = Risk::load(&c, &cfg)?;
            assert_eq!(limits(&r), [AddLimit::Disabled; 2], "{mode:?} {off}");
            let now = send(&mut c, "/add")?;
            assert!(now.contains("当前：禁止同向加仓"), "{now}");
            let st = send(&mut c, "/settings")?;
            assert!(st.contains("同向加仓关闭"), "{st}");
            assert!(send(&mut c, "/add off")?.contains("没有改动"));

            // Back on, and really on.
            let p = send(&mut c, "/add 3")?;
            assert!(p.contains("禁止同向加仓 → 最多加仓 3 次"), "{p}");
            send(&mut c, "确认修改风控 #6")?;
            assert_eq!(limits(&Risk::load(&c, &cfg)?), [AddLimit::Max(3); 2]);
        }
        Ok(())
    }

    /// The trader buys 1,000 shares at 0.50 five times in one round, and 5 % of the position
    /// is followed: what the bot buys once a limit was confirmed in the chat.
    #[test]
    fn the_add_command_sets_how_often_one_round_is_bought() -> Result<()> {
        use crate::protocol::{Book, Direction, Fill, Side};
        let mut m = crate::config::read_json::<crate::replay::Simulation>("simulation.json")?
            .market(std::path::Path::new("fixtures"))?;
        (m.valid_until, m.fee_rate_bps) = (m.end, 0);
        let cases = [
            ("/add 2", 3, "75"),
            ("/add 2次", 3, "75"),
            ("/add off", 1, "25"),
            ("/add 0次", 1, "25"),
        ];
        for (command, buys, cost) in cases {
            let mut c = db::memory()?;
            let (bot, cfg, w) = follow_bot(&c)?;
            risk::adopt(&c, &cfg, now())?;
            let mut r = Risk::load(&c, &cfg)?;
            (r.sizing_mode, r.ratio) = (risk::SizingMode::TargetNetPosition, "0.05".parse()?);
            (r.capital, r.loss) = ("1000".parse()?, "1000".parse()?);
            (r.max_order, r.max_market) = ("100".parse()?, "500".parse()?);
            (r.max_adds, r.instant_follow) = (5, true);
            db::put(&c, "risk", &r)?;
            db::put(&c, "capital", &r.capital)?;
            dm(&bot, &mut c, 1, 7, command)?.unwrap();
            dm(&bot, &mut c, 2, 7, "确认修改风控 #1")?.unwrap();

            let e = crate::engine::Engine::new(&cfg, &w);
            for n in 1..=5 {
                let t = m.start + 20_000 + 10_000 * n as i64;
                let tx = crate::protocol::keccak(format!("add:{n}"));
                let fill = Fill {
                    id: format!("56:{tx}:{n}"),
                    hash: crate::protocol::keccak(format!("order:{n}")),
                    tx,
                    block: 1_000 + n,
                    index: n,
                    time: t,
                    market: m.id.clone(),
                    wallet: w.accounts[0].address.clone(),
                    dir: Direction::U,
                    side: Side::Buy,
                    taker: true,
                    qty: "1000".parse()?,
                    cash: "500".parse()?,
                    fee: ZERO,
                    fee_in_cash: false,
                };
                let level = |p: &str| Ok::<_, anyhow::Error>((p.parse()?, "5000".parse()?));
                let book = Book {
                    time: t,
                    asks: vec![level("0.5")?],
                    bids: vec![level("0.49")?],
                };
                let seen = crate::engine::Observation {
                    fill: &fill,
                    market: &m,
                    book: Some(&book),
                    observed: t,
                    now: t,
                    history: false,
                };
                db::write(&mut c, |c| e.ingest(c, seen, &json!({})))?;
            }
            let held = crate::orders::Portfolio::load(&c, &cfg, m.start + 80_000)?;
            let p = held.positions.values().next().unwrap();
            assert_eq!((1 + p.adds, p.spent), (buys, cost.parse()?), "{command}");
        }
        Ok(())
    }

    #[test]
    fn adding_without_a_limit_is_named_and_warned_about() -> Result<()> {
        use crate::risk::{AddLimit, SizingMode, WalletRule};
        let mut c = db::memory()?;
        let (mut bot, cfg, w) = follow_bot(&c)?;
        risk::adopt(&c, &cfg, now())?;
        bot.chats.push(42);
        bot.install(&c)?;
        db::put(&c, "live", &true)?;
        let mut r = Risk::load(&c, &cfg)?;
        r.sizing_mode = SizingMode::TargetNetPosition;
        r.ratio = "0.05".parse()?;
        r.max_adds = 2;
        db::put(&c, "risk", &r)?;

        let (p, _) = dm(&bot, &mut c, 1, 7, "/add on")?.unwrap();
        assert!(p.contains("最多加仓 2 次 → 不限次数"), "{p}");
        assert!(p.contains("实盘提醒"), "{p}");
        dm(&bot, &mut c, 2, 7, "确认修改风控 #1")?.unwrap();
        let r = Risk::load(&c, &cfg)?;
        assert_eq!(r.effective_add_limit(true, None), AddLimit::Unlimited);
        let (now_, _) = dm(&bot, &mut c, 3, 7, "/add")?.unwrap();
        assert!(now_.contains("当前：同向加仓不限次数"), "{now_}");
        let (st, _) = dm(&bot, &mut c, 4, 7, "/settings")?.unwrap();
        assert!(st.contains("同向加仓不限次数"), "{st}");

        // Fewer adds than without a limit is no step up.
        let (p, _) = dm(&bot, &mut c, 5, 7, "/add 2")?.unwrap();
        assert!(p.contains("不限次数 → 最多加仓 2 次"), "{p}");
        assert!(!p.contains("实盘提醒"), "{p}");

        // By the cash of each buy there is always a limit. A wallet that is followed by net
        // position on its own still has none, and that is said.
        let mut r = Risk::load(&c, &cfg)?;
        r.sizing_mode = SizingMode::TargetCash;
        db::put(&c, "risk", &r)?;
        let (no, k) = dm(&bot, &mut c, 6, 7, "/add on")?.unwrap();
        assert!(no.contains("只有按净持仓跟单"), "{no}");
        assert!(!k.iter().any(|b| b.contains("确认")), "{k:?}");
        let who = w.accounts[0].address.clone();
        let own = WalletRule {
            sizing_mode: Some(SizingMode::TargetNetPosition),
            ratio: Some("0.05".parse()?),
            ..Default::default()
        };
        db::write(&mut c, |c| risk::set_wallet_rule(c, &who, Some(own), now()))?;
        for (id, ask) in [(7, "/add"), (8, "/settings")] {
            let (s, _) = dm(&bot, &mut c, id, 7, ask)?.unwrap();
            assert!(s.contains("1 个单独按净持仓跟的钱包不限次数"), "{ask}：{s}");
        }
        // The same for a change that lifts the limit of that wallet alone.
        let mut r = Risk::load(&c, &cfg)?;
        r.max_adds = 2;
        db::put(&c, "risk", &r)?;
        let mut next = r.clone();
        next.max_adds = 0;
        let hit = r.wallet_rule_impacts(&next, &risk::wallet_rules(&c)?);
        assert_eq!(hit.len(), 1, "{hit:?}");
        assert!(hit[0].1.contains("最多加仓 2 次 → 不限次数"), "{hit:?}");
        Ok(())
    }

    #[test]
    fn new_readonly_aliases_and_tickfix_confirmed_flow() -> Result<()> {
        let mut c = db::memory()?;
        let (mut bot, cfg, _) = follow_bot(&c)?;
        risk::adopt(&c, &cfg, now())?;
        bot.chats.push(42);
        bot.install(&c)?;
        db::put(&c, "live", &true)?;
        db::put(&c, "execution_cash", &"120")?;

        // Read-only aliases work in both group and private chat and match canonical helpers.
        let (bal, _) = tap(&bot, &mut c, 1, 7, "/balance")?.unwrap();
        assert!(bal.contains("确认余额：120 U"), "{bal}");
        let (pos, _) = tap(&bot, &mut c, 2, 7, "/positions")?.unwrap();
        assert!(pos.contains("当前持仓"), "{pos}");
        let (pnl, _) = tap(&bot, &mut c, 3, 7, "/pnl")?.unwrap();
        assert!(pnl.contains("收益与胜率概览"), "{pnl}");
        let (rk, _) = tap(&bot, &mut c, 4, 7, "/risk")?.unwrap();
        assert!(rk.contains("单笔精确跳档还原：关（严格模式）"), "{rk}");
        let (lat, _) = tap(&bot, &mut c, 5, 7, "/latency")?.unwrap();
        assert!(lat.contains("延迟诊断"), "{lat}");
        let (daily, _) = tap(&bot, &mut c, 6, 7, "/daily")?.unwrap();
        assert!(daily.contains("复盘"), "{daily}");

        // `/tickfix` refused in group chat, requires explicit confirmation in private chat.
        let (grp_tf, _) = tap(&bot, &mut c, 7, 7, "/tickfix on")?.unwrap();
        assert!(grp_tf.contains("私信"), "{grp_tf}");
        let (p_tf, k_tf) = dm(&bot, &mut c, 8, 7, "/tickfix on")?.unwrap();
        assert!(p_tf.contains("单笔精确跳档还原"), "{p_tf}");
        assert_eq!(k_tf, ["确认修改风控 #8", "取消"]);
        assert!(!Risk::load(&c, &cfg)?.exact_tick_recovery);
        dm(&bot, &mut c, 9, 7, "确认修改风控 #8")?.unwrap();
        assert!(Risk::load(&c, &cfg)?.exact_tick_recovery);

        // In live mode, `/requote on` clearly warns it runs in read-only shadow mode only.
        let (p_rq, _) = dm(&bot, &mut c, 10, 7, "/requote on")?.unwrap();
        assert!(p_rq.contains("影子"), "{p_rq}");
        Ok(())
    }

    /// E90–E93 & E95: `/ratio 5% 50 net`, `/tracking`, `/gaps`, `/catchup on|off`, and group guards.
    #[test]
    fn telegram_net_position_commands_and_group_guards() -> Result<()> {
        let mut c = db::memory()?;
        let (mut bot, cfg, w) = follow_bot(&c)?;
        risk::adopt(&c, &cfg, now())?;
        bot.chats.push(42);
        bot.install(&c)?;
        let wa = w.accounts[0].address.clone();

        // Seed a pre-existing target position so switching via `/ratio 5% 50 net` auto-seeds `waiting_new_round`.
        db::put(
            &c,
            &format!("target:5399200:{wa}"),
            &json!({"up": "1000", "down": "0"}),
        )?;

        // E95: Group chat must refuse write commands `/ratio 5% 50 net` & `/catchup on`,
        // while allowing read-only `/tracking` and `/gaps`.
        let (grp_r, _) = tap(&bot, &mut c, 1, 7, "/ratio 5% 50 net")?.unwrap();
        assert!(grp_r.contains("私信"), "{grp_r}");
        let (grp_c, _) = tap(&bot, &mut c, 2, 7, "/catchup on 45 20")?.unwrap();
        assert!(grp_c.contains("私信"), "{grp_c}");
        let (grp_tr, _) = tap(&bot, &mut c, 3, 7, "/tracking")?.unwrap();
        assert!(grp_tr.contains("净持仓比例跟踪"), "{grp_tr}");
        let (grp_gp, _) = tap(&bot, &mut c, 4, 7, "/gaps")?.unwrap();
        assert!(grp_gp.contains("漏单补齐队列"), "{grp_gp}");

        // E90: `/ratio 5% 8 net` in DM previews & confirms via bound button, switching to TargetNetPosition!
        let (p_net, k_net) = dm(&bot, &mut c, 5, 7, "/ratio 5% 8 net")?.unwrap();
        assert!(
            p_net.contains("按目标实时净持仓") && p_net.contains("5%"),
            "{p_net}"
        );
        assert_eq!(k_net, ["确认修改风控 #5", "取消"]);
        dm(&bot, &mut c, 6, 7, "确认修改风控 #5")?.unwrap();
        let r1 = Risk::load(&c, &cfg)?;
        assert_eq!(r1.sizing_mode, risk::SizingMode::TargetNetPosition);
        assert_eq!(r1.ratio, "0.05".parse()?);
        assert_eq!(r1.max_order, "8".parse()?);

        // Pre-existing target was proactively isolated into `waiting_new_round`!
        let st_seeded =
            crate::net_pos::NetTrackState::load(&c, "5399200", &wa, crate::protocol::Direction::U)?
                .expect("waiting_new_round seeded on /ratio net confirm");
        assert!(st_seeded.waiting_new_round);

        // E91: `/tracking` and `/tracking 5399200` surface live waiting state cleanly.
        let (tr_all, _) = dm(&bot, &mut c, 7, 7, "/tracking")?.unwrap();
        assert!(
            tr_all.contains("5399200") && tr_all.contains("等待新轮"),
            "{tr_all}"
        );
        let (tr_filt, _) = dm(&bot, &mut c, 8, 7, "/tracking 5399200")?.unwrap();
        assert!(tr_filt.contains("5399200"), "{tr_filt}");

        // E92: `/gaps` renders pending GapLots with historical limit & remaining shares.
        let mut st_gap = st_seeded;
        st_gap.waiting_new_round = false;
        st_gap.push_gap(crate::net_pos::GapLot {
            source_fill_id: "tg-gap-1".into(),
            created_ms: now(),
            max_price: "0.51".parse()?,
            remaining_shares: "25".parse()?,
            round_id: 1,
            reason: "盘口高于限价".into(),
            target_qty_at_miss: "1000".parse()?,
            signal: None,
            orders: Vec::new(),
        });
        st_gap.save(&c)?;
        let (gp_txt, _) = dm(&bot, &mut c, 9, 7, "/gaps")?.unwrap();
        assert!(
            gp_txt.contains("5399200") && gp_txt.contains("25") && gp_txt.contains("0.51"),
            "{gp_txt}"
        );

        // E93: `/catchup on 45 5` and `/catchup off` preview + confirm via bound buttons!
        let (p_cu, k_cu) = dm(&bot, &mut c, 10, 7, "/catchup on 45 5")?.unwrap();
        assert!(p_cu.contains("45") && p_cu.contains("5"), "{p_cu}");
        assert_eq!(k_cu, ["确认修改风控 #10", "取消"]);
        dm(&bot, &mut c, 11, 7, "确认修改风控 #10")?.unwrap();
        let r2 = Risk::load(&c, &cfg)?;
        assert!(r2.catchup_enabled);
        assert_eq!(r2.catchup_max_age_ms, 45_000);
        assert_eq!(r2.catchup_max_order, "5".parse()?);

        let (p_off, k_off) = dm(&bot, &mut c, 12, 7, "/catchup off")?.unwrap();
        assert!(p_off.contains("关闭"), "{p_off}");
        assert_eq!(k_off, ["确认修改风控 #12", "取消"]);
        dm(&bot, &mut c, 13, 7, "确认修改风控 #12")?.unwrap();
        assert!(!Risk::load(&c, &cfg)?.catchup_enabled);

        // P1-5: `/catchup on 400` (> 300s) must be refused cleanly without a confirm button.
        let (bad_cu, bad_k) = dm(&bot, &mut c, 14, 7, "/catchup on 400")?.unwrap();
        assert!(bad_cu.contains("300"), "{bad_cu}");
        assert!(!bad_k.iter().any(|b| b.contains("确认")), "{bad_k:?}");

        // P0-2: Rolling back from TargetNetPosition via `/ratio off` and `/fixed 5` both succeed!
        let (p_roff, k_roff) = dm(&bot, &mut c, 15, 7, "/ratio off")?.unwrap();
        assert!(p_roff.contains("关闭按比例跟单"), "{p_roff}");
        assert_eq!(k_roff, ["确认修改风控 #15", "取消"]);
        dm(&bot, &mut c, 16, 7, "确认修改风控 #15")?.unwrap();
        let r3 = Risk::load(&c, &cfg)?;
        assert_eq!(r3.ratio, ZERO);
        assert_eq!(r3.sizing_mode, risk::SizingMode::TargetCash);

        // Re-enable TargetNetPosition and verify `/fixed 5` also rolls back cleanly.
        let (_, k_re) = dm(&bot, &mut c, 17, 7, "/ratio 5% 8 net")?.unwrap();
        assert_eq!(k_re, ["确认修改风控 #17", "取消"]);
        dm(&bot, &mut c, 18, 7, "确认修改风控 #17")?.unwrap();
        assert_eq!(
            Risk::load(&c, &cfg)?.sizing_mode,
            risk::SizingMode::TargetNetPosition
        );
        let (_, k_fx) = dm(&bot, &mut c, 19, 7, "/fixed 5")?.unwrap();
        assert_eq!(k_fx, ["确认修改风控 #19", "取消"]);
        dm(&bot, &mut c, 20, 7, "确认修改风控 #19")?.unwrap();
        let r4 = Risk::load(&c, &cfg)?;
        assert_eq!(r4.ratio, ZERO);
        assert_eq!(r4.fixed, "5".parse()?);
        assert_eq!(r4.sizing_mode, risk::SizingMode::TargetCash);

        Ok(())
    }

    /// E94: Multi-page partial-delivery retry cursor (`tg_page_cursor:{alert}:{chat}`)
    /// resumes cleanly from Page 2 when Page 1 succeeded and Page 2 failed with HTTP 500,
    /// NEVER sending Page 1 a second time!
    #[tokio::test]
    async fn telegram_multipage_partial_delivery_resumes_without_duplicating_page_one() -> Result<()>
    {
        let mut c = db::memory()?;
        let mut bot = test_bot()?;
        bot.chats = vec![42];
        let lines = (1..=90_u32)
            .map(|n| format!("账户{n:02} 0x{n:040x} · 最近投注 09:00"))
            .collect::<Vec<_>>()
            .join("\n");
        let pages = split_pages(&lines);
        assert_eq!(pages.len(), 2);

        let ok = (200, json!({"ok":true,"result":{"message_id":101}}));
        let fail500 = (
            500,
            json!({"ok":false,"description":"temporary gateway error"}),
        );
        let ok2 = (200, json!({"ok":true,"result":{"message_id":102}}));
        // Attempt 1: Page 1 -> 200 OK, Page 2 -> 500 Fail.
        // Attempt 2: Resumes directly at Page 2 -> 200 OK (ONLY 3 total HTTP requests, NOT 4!).
        let (base, task) = server(vec![ok, fail500, ok2]).await?;
        bot.base = base;
        bot.install(&c)?;
        let alert_id = format!("{}:42:99", bot.scope);
        db::emit(&c, &alert_id, "机器人状态", 0, &lines)?;

        // First deliver attempt catches the transient 500 on Page 2, schedules retry, and persists cursor = 1.
        assert!(bot.deliver(&mut c).await?);
        let cursor_key = format!("tg_page_cursor:{alert_id}:42");
        assert_eq!(db::get::<usize>(&c, &cursor_key)?, Some(1));

        // Reset due_ms to 0 so retry runs immediately.
        c.execute(
            "UPDATE delivery SET due_ms=0 WHERE alert=? AND chat=42",
            params![alert_id],
        )?;
        assert!(bot.deliver(&mut c).await?);
        assert_eq!(db::get::<usize>(&c, &cursor_key)?, None);

        let sent = task.await?;
        assert_eq!(
            sent.len(),
            3,
            "must send Page1(ok), Page2(500), Page2(ok) — NEVER duplicate Page1!"
        );
        assert!(sent[0]["text"].as_str().unwrap().contains("（第 1/2 页）"));
        assert!(sent[1]["text"].as_str().unwrap().contains("（第 2/2 页）"));
        assert!(sent[2]["text"].as_str().unwrap().contains("（第 2/2 页）"));
        Ok(())
    }

    /// Scenarios 110, 111, 112, 113, 115:
    /// `/wratios`, `/wratio <target>` (group + DM read-only), `/wratio <target> 10%` (DM confirmed),
    /// `/wratio <target> default` preserving other independent rules, duplicate username refusal
    /// listing full EIP-55 candidate addresses, mixed-case address normalization, group write block,
    /// and concurrent Web ↔ Telegram stale-revision conflict rejection!
    #[test]
    fn telegram_wallet_ratio_commands_and_disambiguation_scenarios_110_115() -> Result<()> {
        let mut c = db::memory()?;
        let mut cfg = Config::load("config.json")?;
        cfg.cash = "1000".parse()?;
        cfg.fixed = "50".parse()?;
        cfg.ratio = "0.05".parse()?;
        cfg.max_order = "100".parse()?;
        cfg.max_market = "200".parse()?;
        cfg.loss = "500".parse()?;
        let wa = "0x1111111111111111111111111111111111111111".to_owned();
        let wa_eip55 = crate::units::checksum_address(&wa)?;
        let wb = "0x2222222222222222222222222222222222222222".to_owned();
        let wc = "0x3333333333333333333333333333333333333333".to_owned();
        let mut w = Watchlist::load("watchlist.json")?;
        w.accounts = vec![
            crate::config::Account {
                address: wa.clone(),
                name: "UniqueAlpha".into(),
                group: "original9".into(),
                paper_signal: true,
            },
            crate::config::Account {
                address: wb.clone(),
                name: "DupTrader".into(),
                group: "original9".into(),
                paper_signal: true,
            },
            crate::config::Account {
                address: wc.clone(),
                name: "DupTrader".into(),
                group: "original9".into(),
                paper_signal: true,
            },
        ];
        let mut r = Risk::of(&cfg);
        r.ratio = "0.05".parse()?;
        r.sizing_mode = risk::SizingMode::TargetNetPosition;
        db::put(&c, "risk", &r)?;
        crate::monitor::Graph::new(&w.accounts).save(&c)?;
        risk::set_wallet_rule(
            &c,
            &wa,
            Some(risk::WalletRule {
                max_price: Some("0.75".parse()?),
                daily_loss: Some("80".parse()?),
                ..Default::default()
            }),
            now(),
        )?;

        let mut bot = test_bot()?;
        bot.chats = vec![7, -100];
        bot.users = vec![7];
        bot.poll = true;
        bot.settings = Some(Arc::new((cfg.clone(), w.clone())));
        bot.install(&c)?;

        // Group read-only `/wratios` and `/wratio UniqueAlpha` succeed, while group write is refused!
        let grp_list = json!({"update_id":1,"message":{"chat":{"id":-100,"type":"supergroup"},"message_id":1,"from":{"id":7},"text":"/wratios"}});
        assert!(bot.handle(&mut c, &grp_list)?);
        let grp1_key = format!("{}:-100:1", bot.scope);
        let reply_list: String = c.query_row(
            "SELECT body FROM alerts WHERE id=?1 OR substr(id,1,length(?1)+1)=?1||':'",
            [&grp1_key],
            |row| row.get(0),
        )?;
        assert!(
            reply_list.contains("UniqueAlpha") && reply_list.contains("5%（全局）"),
            "{reply_list}"
        );

        let grp_write = json!({"update_id":2,"message":{"chat":{"id":-100,"type":"supergroup"},"message_id":2,"from":{"id":7},"text":"/wratio UniqueAlpha 10%"}});
        assert!(bot.handle(&mut c, &grp_write)?);
        let grp2_key = format!("{}:-100:2", bot.scope);
        let reply_gw: String = c.query_row(
            "SELECT body FROM alerts WHERE id=?1 OR substr(id,1,length(?1)+1)=?1||':'",
            [&grp2_key],
            |row| row.get(0),
        )?;
        assert!(reply_gw.contains("私信"), "{reply_gw}");

        // Scenario 112: Duplicate username `DupTrader` MUST be refused listing both full candidate addresses!
        let (dup_txt, dup_kb) = dm(&bot, &mut c, 10, 7, "/wratio DupTrader 10%")?.unwrap();
        assert!(
            dup_txt.contains("同名")
                && dup_txt.contains(&crate::units::checksum_address(&wb)?)
                && dup_txt.contains(&crate::units::checksum_address(&wc)?),
            "{dup_txt}"
        );
        assert!(!dup_kb.iter().any(|b| b.contains("确认")), "{dup_kb:?}");

        // Scenario 99: `ratio = 0` refused cleanly without confirm button.
        let (zero_txt, zero_kb) = dm(&bot, &mut c, 11, 7, "/wratio UniqueAlpha 0%")?.unwrap();
        assert!(zero_txt.contains("不能为 0"), "{zero_txt}");
        assert!(!zero_kb.iter().any(|b| b.contains("确认")), "{zero_kb:?}");

        // Scenario 110 + 113: DM `/wratio <mixed-case EIP-55> 10%` previews & confirms cleanly, preserving max_price/daily_loss!
        let (pv_txt, pv_kb) = dm(&bot, &mut c, 12, 7, &format!("/wratio {wa_eip55} 10%"))?.unwrap();
        assert!(pv_txt.contains("5%（全局） → 10%（独立）"), "{pv_txt}");
        assert_eq!(pv_kb, ["确认修改单钱包比例 #12", "取消"]);
        let (ok_txt, _) = dm(&bot, &mut c, 13, 7, "确认修改单钱包比例 #12")?.unwrap();
        assert!(ok_txt.contains("已保存"), "{ok_txt}");
        let rules_after = risk::wallet_rules(&c)?;
        assert_eq!(
            rules_after.len(),
            1,
            "must normalize to canonical lowercase key"
        );
        let ra = rules_after.get(&wa).unwrap();
        assert_eq!(ra.ratio, Some("0.1".parse()?));
        assert_eq!(ra.max_price, Some("0.75".parse()?));
        assert_eq!(ra.daily_loss, Some("80".parse()?));

        // Scenario 111: Concurrent Web edit between Telegram preview and Telegram confirm MUST reject stale confirm!
        let (_, k_stale) = dm(&bot, &mut c, 14, 7, "/wratio UniqueAlpha 3%")?.unwrap();
        assert_eq!(k_stale, ["确认修改单钱包比例 #14", "取消"]);
        // Simulate Web Console saving 8% concurrently while Telegram awaits confirmation.
        let cur_rev = risk::wallet_ratio_revision(&c, &cfg)?;
        risk::set_wallet_ratio_checked(
            &c,
            &cfg,
            &wa,
            Some("0.08".parse()?),
            "next_trade",
            &cur_rev,
            "网页控制台",
            now(),
        )?;
        let (conflict_txt, _) = dm(&bot, &mut c, 15, 7, "确认修改单钱包比例 #14")?.unwrap();
        assert!(
            conflict_txt.contains("没有保存") && conflict_txt.contains("其他窗口或设备修改"),
            "{conflict_txt}"
        );
        assert_eq!(
            risk::wallet_rules(&c)?.get(&wa).unwrap().ratio,
            Some("0.08".parse()?),
            "Web's 8% must NOT be overwritten by stale Telegram confirm"
        );

        // Scenario 101 via Telegram: `/wratio UniqueAlpha default` clears ONLY `ratio`, keeping `max_price=0.75` and `daily_loss=80`!
        let (rst_pv, rst_kb) = dm(&bot, &mut c, 16, 7, "/wratio UniqueAlpha default")?.unwrap();
        assert!(rst_pv.contains("8%（独立） → 5%（全局）"), "{rst_pv}");
        assert_eq!(rst_kb, ["确认修改单钱包比例 #16", "取消"]);
        let (rst_ok, _) = dm(&bot, &mut c, 17, 7, "确认修改单钱包比例 #16")?.unwrap();
        assert!(rst_ok.contains("已保存"), "{rst_ok}");
        let ra2 = risk::wallet_rules(&c)?.get(&wa).cloned().unwrap();
        assert_eq!(ra2.ratio, None);
        assert_eq!(ra2.max_price, Some("0.75".parse()?));
        assert_eq!(ra2.daily_loss, Some("80".parse()?));

        // Read-only `/wratio UniqueAlpha` shows inherited global 5%.
        let (detail_txt, _) = dm(&bot, &mut c, 18, 7, "/wratio UniqueAlpha")?.unwrap();
        assert!(
            detail_txt.contains("5%（全局）") && detail_txt.contains("0.75"),
            "{detail_txt}"
        );

        Ok(())
    }

    /// A fixed amount follows no ratio. What a ratio would be a ratio of is not named with it,
    /// in the list, for the wallet alone, or where a change of it is asked to be confirmed.
    #[test]
    fn a_fixed_amount_is_shown_without_what_a_ratio_is_of() -> Result<()> {
        let mut c = db::memory()?;
        let cfg = Config::load("config.json")?;
        let fixed = "0x1111111111111111111111111111111111111111".to_owned();
        let follows = "0x2222222222222222222222222222222222222222".to_owned();
        let mut w = Watchlist::load("watchlist.json")?;
        w.accounts = [(&fixed, "FixedOne"), (&follows, "RatioOne")]
            .map(|(address, name)| crate::config::Account {
                address: address.clone(),
                name: name.into(),
                group: "original9".into(),
                paper_signal: true,
            })
            .to_vec();
        let mut r = Risk::of(&cfg);
        r.ratio = "0.05".parse()?;
        r.sizing_mode = risk::SizingMode::TargetNetPosition;
        db::put(&c, "risk", &r)?;
        crate::monitor::Graph::new(&w.accounts).save(&c)?;
        let own = risk::WalletRule {
            fixed: Some("40".parse()?),
            ..Default::default()
        };
        risk::set_wallet_rule(&c, &fixed, Some(own), now())?;
        let by = "（按目标实时净持仓比例）";

        let list = wallet_ratios_page(&c, &cfg, &w, now())?;
        assert!(
            list.contains(&format!("全局默认：5%（全局）{by}\n")),
            "{list}"
        );
        assert!(list.contains("生效：固定 40 U（单钱包固定） · "), "{list}");
        assert!(list.contains(&format!("生效：5%（全局）{by}\n")), "{list}");
        let alone = wallet_ratio_detail_page(&c, &cfg, &w, "FixedOne", now())?;
        assert!(
            alone.contains("当前生效：固定 40 U（单钱包固定）\n全局默认：5%（全局）\n"),
            "{alone}"
        );
        let other = wallet_ratio_detail_page(&c, &cfg, &w, "RatioOne", now())?;
        assert!(
            other.contains(&format!("当前生效：5%（全局）{by}\n")),
            "{other}"
        );

        // With the global amount fixed as well, nothing follows a ratio.
        r.ratio = ZERO;
        r.sizing_mode = risk::SizingMode::TargetCash;
        db::put(&c, "risk", &r)?;
        let list = wallet_ratios_page(&c, &cfg, &w, now())?;
        assert!(list.contains("全局默认：固定 5 U（全局固定）\n"), "{list}");
        assert!(!list.contains("比例）"), "{list}");

        // A ratio in place of the fixed amount: the change names what the ratio is of. Back
        // to the global fixed amount it names none.
        let mut bot = test_bot()?;
        bot.chats = vec![7];
        bot.users = vec![7];
        bot.poll = true;
        bot.settings = Some(Arc::new((cfg.clone(), w.clone())));
        bot.install(&c)?;
        let (asked, _) = dm(&bot, &mut c, 1, 7, "/wratio FixedOne 5%")?.unwrap();
        assert!(
            asked.contains(
                "跟单比例：固定 40 U（单钱包固定） → 5%（独立）\n计算口径：按目标金额比例\n"
            ),
            "{asked}"
        );
        let (saved, _) = dm(&bot, &mut c, 2, 7, "确认修改单钱包比例 #1")?.unwrap();
        assert!(saved.contains("已保存"), "{saved}");
        let (back, _) = dm(&bot, &mut c, 3, 7, "/wratio FixedOne default")?.unwrap();
        assert!(
            back.contains(
                "跟单比例：5%（独立） → 固定 5 U（全局固定）\n计算口径：固定金额，不按比例\n"
            ),
            "{back}"
        );
        Ok(())
    }

    #[test]
    fn switches_menu_and_toggles_cover_all_four_switches_with_confirmation_and_group_guards()
    -> Result<()> {
        let mut c = db::memory()?;
        let cfg = Config::load("config.json")?;
        let w = Watchlist::load("watchlist.json")?;
        risk::adopt(&c, &cfg, now())?;
        let mut bot = test_bot()?.with_settings(cfg.clone(), w);
        bot.chats = vec![42, 7];
        bot.users = vec![7];
        bot.install(&c)?;

        let submenu = [
            "开关：漏单补齐",
            "开关：补齐按当前价",
            "开关：确认后自动补单",
            "开关：跟被动挂单",
            "开关：多地址独立跟单",
            "返回主菜单",
        ];

        // 1. Group chat: `/switches` shows read-only status (no submenu keyboard), and ALL write
        // commands / buttons are refused in group chats.
        let (grp_panel, grp_keys) = tap(&bot, &mut c, 1, 7, "/switches")?.unwrap();
        assert!(
            grp_panel.contains("跟单开关面板") && grp_panel.contains("私信"),
            "{grp_panel}"
        );
        assert!(grp_keys.contains(&"跟单开关".to_owned()), "{grp_keys:?}");
        for (id, cmd) in [
            (2, "/catchup_price on"),
            (3, "/autosync off"),
            (4, "/maker on"),
            (5, "开关：漏单补齐"),
            (6, "开关：补齐按当前价"),
            (7, "开关：确认后自动补单"),
            (8, "开关：跟被动挂单"),
            (9, "开关：多地址独立跟单"),
        ] {
            let (reply, _) = tap(&bot, &mut c, id, 7, cmd)?.unwrap();
            assert!(reply.contains("私信"), "{cmd}: {reply}");
        }
        let r0 = Risk::load(&c, &cfg)?;
        assert!(!r0.catchup_enabled);
        assert!(!r0.catchup_use_current_limit);
        assert!(r0.auto_sync_in_flight);
        assert!(!r0.follow_maker_buys);
        assert_eq!(r0.copy_mode, risk::CopyMode::SingleLeader);

        // 2. Private chat: tapping `跟单开关` opens the live status panel + 6-button submenu keyboard.
        let (panel0, kb0) = dm(&bot, &mut c, 10, 7, "跟单开关")?.unwrap();
        assert!(
            panel0.contains("漏单补齐（/catchup）：⚪ 已关闭")
                && panel0.contains("补齐按当前价（/catchup_price）：⚪ 已关闭")
                && panel0.contains("确认后自动补单（/autosync）：🟢 已开启")
                && panel0.contains("跟被动挂单（/maker）：⚪ 已关闭")
                && panel0.contains("多地址独立跟单（/mode）：⚪ 已关闭"),
            "{panel0}"
        );
        assert_eq!(kb0, submenu);

        // 3. One-tap toggle all 5 switches via submenu buttons + bound 60s confirmation!
        let (p1, k1) = dm(&bot, &mut c, 11, 7, "开关：漏单补齐")?.unwrap();
        assert!(p1.contains("净持仓漏单补齐"), "{p1}");
        assert_eq!(k1, ["确认修改风控 #11", "取消"]);
        dm(&bot, &mut c, 12, 7, "确认修改风控 #11")?.unwrap();
        assert!(Risk::load(&c, &cfg)?.catchup_enabled);

        let (p2, k2) = dm(&bot, &mut c, 13, 7, "开关：补齐按当前价")?.unwrap();
        assert!(p2.contains("漏单补齐按当前价上限"), "{p2}");
        assert_eq!(k2, ["确认修改风控 #13", "取消"]);
        dm(&bot, &mut c, 14, 7, "确认修改风控 #13")?.unwrap();
        assert!(Risk::load(&c, &cfg)?.catchup_use_current_limit);

        let (p3, k3) = dm(&bot, &mut c, 15, 7, "开关：确认后自动补单")?.unwrap();
        assert!(p3.contains("确认后自动补在途漏单"), "{p3}");
        assert_eq!(k3, ["确认修改风控 #15", "取消"]);
        dm(&bot, &mut c, 16, 7, "确认修改风控 #15")?.unwrap();
        assert!(!Risk::load(&c, &cfg)?.auto_sync_in_flight);

        let (p4, k4) = dm(&bot, &mut c, 17, 7, "开关：跟被动挂单")?.unwrap();
        assert!(p4.contains("跟随被动挂单买入"), "{p4}");
        assert_eq!(k4, ["确认修改风控 #17", "取消"]);
        dm(&bot, &mut c, 18, 7, "确认修改风控 #17")?.unwrap();
        assert!(Risk::load(&c, &cfg)?.follow_maker_buys);

        let (p5, k5) = dm(&bot, &mut c, 19, 7, "开关：多地址独立跟单")?.unwrap();
        assert!(p5.contains("多地址独立（各买各卖）"), "{p5}");
        assert_eq!(k5, ["确认修改风控 #19", "取消"]);
        dm(&bot, &mut c, 20, 7, "确认修改风控 #19")?.unwrap();
        assert_eq!(Risk::load(&c, &cfg)?.copy_mode, risk::CopyMode::Independent);

        // 4. `/switches` now reflects all 5 toggled states, and `返回主菜单` restores main keyboard.
        let (panel1, kb1) = dm(&bot, &mut c, 21, 7, "/switches")?.unwrap();
        assert!(
            panel1.contains("漏单补齐（/catchup）：🟢 已开启")
                && panel1.contains("补齐按当前价（/catchup_price）：🟢 已开启")
                && panel1.contains("确认后自动补单（/autosync）：⚪ 已关闭")
                && panel1.contains("跟被动挂单（/maker）：🟢 已开启")
                && panel1.contains("多地址独立跟单（/mode）：🟢 已开启"),
            "{panel1}"
        );
        assert_eq!(kb1, submenu);

        // Tapping `开关：多地址独立跟单` again switches back to SingleLeader cleanly.
        let (p5_off, k5_off) = dm(&bot, &mut c, 22, 7, "开关：多地址独立跟单")?.unwrap();
        assert!(p5_off.contains("单地址优先（先到先跟）"), "{p5_off}");
        assert_eq!(k5_off, ["确认修改风控 #22", "取消"]);
        dm(&bot, &mut c, 23, 7, "确认修改风控 #22")?.unwrap();
        assert_eq!(
            Risk::load(&c, &cfg)?.copy_mode,
            risk::CopyMode::SingleLeader
        );

        let (back_txt, back_kb) = dm(&bot, &mut c, 24, 7, "返回主菜单")?.unwrap();
        assert!(back_txt.contains("已返回主菜单"), "{back_txt}");
        assert!(back_kb.contains(&"跟单开关".to_owned()), "{back_kb:?}");

        // 5. Direct slash commands (`/catchup_price off`, `/autosync on`, `/maker off`) + no-op guard.
        let (noop, noop_kb) = dm(&bot, &mut c, 25, 7, "/maker on")?.unwrap();
        assert!(noop.contains("已经是开启状态"), "{noop}");
        assert!(!noop_kb.iter().any(|b| b.contains("确认")));

        let (_, k_off1) = dm(&bot, &mut c, 26, 7, "/catchup_price off")?.unwrap();
        assert_eq!(k_off1, ["确认修改风控 #26", "取消"]);
        dm(&bot, &mut c, 27, 7, "确认修改风控 #26")?.unwrap();

        let (_, k_on2) = dm(&bot, &mut c, 28, 7, "/autosync on")?.unwrap();
        assert_eq!(k_on2, ["确认修改风控 #28", "取消"]);
        dm(&bot, &mut c, 29, 7, "确认修改风控 #28")?.unwrap();

        let (_, k_off3) = dm(&bot, &mut c, 30, 7, "/maker off")?.unwrap();
        assert_eq!(k_off3, ["确认修改风控 #30", "取消"]);
        dm(&bot, &mut c, 31, 7, "确认修改风控 #30")?.unwrap();

        let r_end = Risk::load(&c, &cfg)?;
        assert!(!r_end.catchup_use_current_limit);
        assert!(r_end.auto_sync_in_flight);
        assert!(!r_end.follow_maker_buys);
        Ok(())
    }

    /// `/ioc on` writes out what changes and what does not before anything is saved, and
    /// only the button saves it. A group chat changes nothing, like every other setting.
    #[test]
    fn ioc_buys_are_turned_on_and_off_in_a_private_chat_after_a_confirmation() -> Result<()> {
        let mut c = db::memory()?;
        let cfg = Config::load("config.json")?;
        let w = Watchlist::load("watchlist.json")?;
        risk::adopt(&c, &cfg, now())?;
        let mut bot = test_bot()?.with_settings(cfg.clone(), w);
        bot.chats = vec![42, 7];
        bot.users = vec![7];
        bot.install(&c)?;
        assert!(
            !Risk::load(&c, &cfg)?.ioc_buys,
            "all or nothing unless asked for"
        );
        let (refused, _) = tap(&bot, &mut c, 1, 7, "/ioc on")?.unwrap();
        assert!(refused.contains("私信"), "{refused}");
        assert!(!Risk::load(&c, &cfg)?.ioc_buys);
        // Nothing to change, and no button for it. Nor for a word it does not know.
        let (same, keys) = dm(&bot, &mut c, 2, 7, "/ioc off")?.unwrap();
        assert!(same.contains("已经是 FOK"), "{same}");
        assert!(!keys.iter().any(|b| b.contains("确认")), "{keys:?}");
        let (unknown, keys) = dm(&bot, &mut c, 3, 7, "/ioc maybe")?.unwrap();
        assert!(unknown.contains("无法识别：maybe"), "{unknown}");
        assert!(!keys.iter().any(|b| b.contains("确认")), "{keys:?}");
        let (panel, _) = dm(&bot, &mut c, 4, 7, "/switches")?.unwrap();
        assert!(
            panel.contains("买单部分成交（/ioc）：⚪ 已关闭（默认，FOK：整单成交或整单取消）"),
            "{panel}"
        );
        let (preview, keys) = dm(&bot, &mut c, 5, 7, "/ioc on")?.unwrap();
        for part in [
            "实盘买单改用 IOC（可部分成交）前的核对：",
            "实盘买单的订单类型：FOK（不能全部成交就整单取消） → IOC（能成交多少算多少，剩下的取消）",
            "每一份的成交价仍不超过这一单签名的限价",
            "卖单仍是整单成交或整单取消",
            "没买到的部分不会自己补上",
            "开着漏单补齐（/catchup）时",
            "同一场之后的买入算同向加仓",
            "部分成交是正常结果，不再因此暂停开仓",
            "模拟盘不受影响",
        ] {
            assert!(preview.contains(part), "{part}: {preview}");
        }
        assert_eq!(keys, ["确认修改风控 #5", "取消"]);
        assert!(
            !Risk::load(&c, &cfg)?.ioc_buys,
            "nothing is saved before the button"
        );
        dm(&bot, &mut c, 6, 7, "确认修改风控 #5")?.unwrap();
        assert!(Risk::load(&c, &cfg)?.ioc_buys);
        let (panel, _) = dm(&bot, &mut c, 7, 7, "/switches")?.unwrap();
        assert!(
            panel.contains("买单部分成交（/ioc）：🟢 已开启（IOC：能成交多少算多少）"),
            "{panel}"
        );
        let (same, keys) = dm(&bot, &mut c, 8, 7, "/ioc on")?.unwrap();
        assert!(same.contains("已经是 IOC"), "{same}");
        assert!(!keys.iter().any(|b| b.contains("确认")), "{keys:?}");
        // Alone it turns to the other type, here back to the default.
        let (back, keys) = dm(&bot, &mut c, 9, 7, "/ioc")?.unwrap();
        assert!(
            back.contains(
                "实盘买单的订单类型：IOC（能成交多少算多少，剩下的取消） → FOK（不能全部成交就整单取消）"
            ) && back.contains("部分成交重新按异常处理"),
            "{back}"
        );
        assert_eq!(keys, ["确认修改风控 #9", "取消"]);
        dm(&bot, &mut c, 10, 7, "确认修改风控 #9")?.unwrap();
        assert!(!Risk::load(&c, &cfg)?.ioc_buys);
        Ok(())
    }

    /// `/final on` writes out what changes, what stays and what the worst case is before
    /// anything is saved, and only the button saves it. A group chat changes nothing. Where
    /// the configured depth is the least there is already, there is nothing to turn on.
    #[test]
    fn a_final_block_counts_sooner_only_after_a_confirmation_in_a_private_chat() -> Result<()> {
        let mut c = db::memory()?;
        let cfg = Config::load("config.json")?;
        assert_eq!(cfg.blocks, 3);
        let w = Watchlist::load("watchlist.json")?;
        risk::adopt(&c, &cfg, now())?;
        let mut bot = test_bot()?.with_settings(cfg.clone(), w.clone());
        bot.chats = vec![42, 7];
        bot.users = vec![7];
        bot.install(&c)?;
        assert!(!Risk::load(&c, &cfg)?.final_sooner, "off unless asked for");
        let (refused, _) = tap(&bot, &mut c, 1, 7, "/final on")?.unwrap();
        assert!(refused.contains("私信"), "{refused}");
        assert!(!Risk::load(&c, &cfg)?.final_sooner);
        // Nothing to change, and no button for it. Nor for a word it does not know.
        let (same, keys) = dm(&bot, &mut c, 2, 7, "/final off")?.unwrap();
        assert!(same.contains("已经按固定的确认区块数算"), "{same}");
        assert!(!keys.iter().any(|b| b.contains("确认修改")), "{keys:?}");
        let (unknown, keys) = dm(&bot, &mut c, 3, 7, "/final maybe")?.unwrap();
        assert!(unknown.contains("无法识别：maybe"), "{unknown}");
        assert!(!keys.iter().any(|b| b.contains("确认修改")), "{keys:?}");
        let (panel, _) = dm(&bot, &mut c, 4, 7, "/switches")?.unwrap();
        assert!(
            panel.contains("确认加快（/final）：⚪ 已关闭（默认，固定等 3 个确认区块）"),
            "{panel}"
        );
        let (preview, keys) = dm(&bot, &mut c, 5, 7, "/final on")?.unwrap();
        for part in [
            "开启确认加快（按链上最终确认）前的核对：",
            "自己订单和执行钱包的确认方式：按固定的确认区块数 → 按链上最终确认（至少低于最新区块 2 个）",
            "并且至少低于最新区块 2 个；现在是固定等 3 个区块",
            "通常早 1 个区块",
            "跟单对象的成交记录、余额与资金监控、启动前检查仍按固定的 3 个确认区块",
            "节点正在限流时，照旧按 3 个区块算",
            "只在订单刚发出、或成交后等钱包核对的时候，每次核对多问节点 1 次，平时不多问",
            "相当于只等 2 个区块，也就是实盘本来允许的最低确认数",
            "模拟盘不受影响",
        ] {
            assert!(preview.contains(part), "{part}: {preview}");
        }
        assert_eq!(keys, ["确认修改风控 #5", "取消"]);
        assert!(
            !Risk::load(&c, &cfg)?.final_sooner,
            "nothing is saved before the button"
        );
        dm(&bot, &mut c, 6, 7, "确认修改风控 #5")?.unwrap();
        assert!(Risk::load(&c, &cfg)?.final_sooner);
        assert!(Risk::final_counts_sooner(&c)?);
        let (panel, _) = dm(&bot, &mut c, 7, 7, "/switches")?.unwrap();
        assert!(
            panel
                .contains("确认加快（/final）：🟢 已开启（按链上最终确认，至少低于最新区块 2 个）"),
            "{panel}"
        );
        let (settings, _) = dm(&bot, &mut c, 8, 7, "/settings")?.unwrap();
        assert!(
            settings.contains("确认加快开（按链上最终确认）"),
            "{settings}"
        );
        let (same, keys) = dm(&bot, &mut c, 9, 7, "/final on")?.unwrap();
        assert!(same.contains("已经按链上最终确认算"), "{same}");
        assert!(!keys.iter().any(|b| b.contains("确认修改")), "{keys:?}");
        // Alone it turns to the other way, here back to the default.
        let (back, keys) = dm(&bot, &mut c, 10, 7, "/final")?.unwrap();
        assert!(
            back.contains(
                "自己订单和执行钱包的确认方式：按链上最终确认（至少低于最新区块 2 个） → 按固定的确认区块数"
            ) && back.contains("恢复按固定的 3 个确认区块算，不再多问节点"),
            "{back}"
        );
        assert_eq!(keys, ["确认修改风控 #10", "取消"]);
        dm(&bot, &mut c, 11, 7, "确认修改风控 #10")?.unwrap();
        assert!(!Risk::load(&c, &cfg)?.final_sooner);
        assert!(!Risk::final_counts_sooner(&c)?);
        // Two blocks are the least a block may stand below the tip either way.
        let mut least = cfg.clone();
        least.blocks = 2;
        let mut c = db::memory()?;
        risk::adopt(&c, &least, now())?;
        let mut bot = test_bot()?.with_settings(least.clone(), w);
        bot.chats = vec![7];
        bot.users = vec![7];
        bot.install(&c)?;
        let (no_use, keys) = dm(&bot, &mut c, 1, 7, "/final on")?.unwrap();
        assert!(
            no_use.contains("现在的确认区块数已经是 2 个") && no_use.contains("不用打开"),
            "{no_use}"
        );
        assert!(!keys.iter().any(|b| b.contains("确认修改")), "{keys:?}");
        assert!(!Risk::load(&c, &least)?.final_sooner);
        Ok(())
    }

    /// `/ahead on` says what it costs before anything is saved, and only the button saves
    /// it. A group chat changes nothing but may read the page. `/ahead` alone, or with a
    /// day, is the page and never a switch.
    #[test]
    fn what_is_pushed_ahead_is_recorded_only_after_a_confirmation_in_a_private_chat() -> Result<()>
    {
        let mut c = db::memory()?;
        let cfg = Config::load("config.json")?;
        let w = Watchlist::load("watchlist.json")?;
        risk::adopt(&c, &cfg, now())?;
        let mut bot = test_bot()?.with_settings(cfg.clone(), w);
        bot.chats = vec![42, 7];
        bot.users = vec![7];
        bot.install(&c)?;
        assert!(!Risk::watches_ahead(&c)?, "off unless asked for");
        let (refused, _) = tap(&bot, &mut c, 1, 7, "/ahead on")?.unwrap();
        assert!(refused.contains("私信"), "{refused}");
        assert!(!Risk::watches_ahead(&c)?);
        // The page can be read anywhere and changes nothing.
        let (page, keys) = tap(&bot, &mut c, 2, 7, "/ahead")?.unwrap();
        assert!(
            page.contains("提前看 · 今天") && page.contains("【开关】关。发 /ahead on 打开"),
            "{page}"
        );
        assert!(!keys.iter().any(|b| b.contains("确认修改")), "{keys:?}");
        let (old, _) = dm(&bot, &mut c, 3, 7, "/ahead 昨天")?.unwrap();
        assert!(old.contains("提前看 · 昨天"), "{old}");
        let (unknown, keys) = dm(&bot, &mut c, 4, 7, "/ahead maybe")?.unwrap();
        assert!(unknown.contains("看不懂这个日期"), "{unknown}");
        assert!(!keys.iter().any(|b| b.contains("确认修改")), "{keys:?}");
        // Nothing to change, and no button for it.
        let (same, keys) = dm(&bot, &mut c, 5, 7, "/ahead off")?.unwrap();
        assert!(same.contains("提前看已经关着"), "{same}");
        assert!(!keys.iter().any(|b| b.contains("确认修改")), "{keys:?}");
        let nodes = ["node.example", "other.example"];
        db::put(&c, crate::ahead::NODES, &nodes)?;
        let (panel, _) = dm(&bot, &mut c, 6, 7, "/switches")?.unwrap();
        assert!(
            panel.contains("8. 提前看（/ahead）：⚪ 已关闭（默认）\n"),
            "{panel}"
        );
        let (preview, keys) = dm(&bot, &mut c, 7, 7, "/ahead on")?.unwrap();
        for part in [
            "开启提前看（只记录，不下单）前的核对：",
            "提前看（记录节点提前推送的平台结算交易）：关闭 → 开启（只记录，不下单）",
            "只记录，不下单，不改变任何一笔跟单",
            "机器人连到专门为它配置的节点（AHEAD_WSS：node.example、other.example）",
            "BSC_WSS 里的节点不会被用来做这件事",
            "每个节点一天一千多万条、约 30 GB 入站流量",
            "只用免费的、或者包月不限量的节点",
            "不是每个节点都推送",
            "记录保留 7 天",
        ] {
            assert!(preview.contains(part), "{part}: {preview}");
        }
        // It loosens nothing, so it is not asked about twice.
        assert_eq!(keys, ["确认修改风控 #7", "取消"]);
        assert!(
            !Risk::watches_ahead(&c)?,
            "nothing is saved before the button"
        );
        dm(&bot, &mut c, 8, 7, "确认修改风控 #7")?.unwrap();
        assert!(Risk::watches_ahead(&c)?);
        let (panel, _) = dm(&bot, &mut c, 9, 7, "/switches")?.unwrap();
        assert!(
            panel.contains("8. 提前看（/ahead）：🟢 已开启（只记录，不下单）"),
            "{panel}"
        );
        let (settings, _) = dm(&bot, &mut c, 10, 7, "/settings")?.unwrap();
        assert!(settings.contains("提前看开（只记录）"), "{settings}");
        // On, but the bot that records is not running here.
        let (page, _) = dm(&bot, &mut c, 11, 7, "/ahead")?.unwrap();
        assert!(page.contains("【开关】开，但记录没有在运行"), "{page}");
        let (same, keys) = dm(&bot, &mut c, 12, 7, "/ahead on")?.unwrap();
        assert!(same.contains("提前看已经开着"), "{same}");
        assert!(!keys.iter().any(|b| b.contains("确认修改")), "{keys:?}");
        let (back, keys) = dm(&bot, &mut c, 13, 7, "/ahead off")?.unwrap();
        assert!(
            back.contains(
                "提前看（记录节点提前推送的平台结算交易）：开启（只记录，不下单） → 关闭"
            ) && back.contains("已有的记录保留到满 7 天"),
            "{back}"
        );
        assert_eq!(keys, ["确认修改风控 #13", "取消"]);
        dm(&bot, &mut c, 14, 7, "确认修改风控 #13")?.unwrap();
        assert!(!Risk::watches_ahead(&c)?);
        Ok(())
    }

    /// The watch takes in every pending transaction of the chain and every fill of the
    /// venue. A node that bills each message would be used up within a day, so it never
    /// falls back on those that the bot works with. Without nodes of its own neither switch
    /// can be turned on, and where an older ledger has one on, every page says that nothing
    /// runs.
    #[test]
    fn neither_switch_of_the_watch_is_turned_on_without_nodes_of_its_own() -> Result<()> {
        let mut c = db::memory()?;
        let cfg = Config::load("config.json")?;
        let w = Watchlist::load("watchlist.json")?;
        risk::adopt(&c, &cfg, now())?;
        let mut bot = test_bot()?.with_settings(cfg.clone(), w);
        bot.chats = vec![42, 7];
        bot.users = vec![7];
        bot.install(&c)?;
        let (panel, _) = dm(&bot, &mut c, 1, 7, "/switches")?.unwrap();
        assert!(
            panel.contains("8. 提前看（/ahead）：⚪ 已关闭（默认；打开前要先配置 AHEAD_WSS）"),
            "{panel}"
        );
        let refused = |text: &str, keys: &[String]| {
            for part in [
                "不能打开：没有配置 AHEAD_WSS",
                "不会自动改用 BSC_WSS，免得耗尽按量计费的额度",
                "sudo bash live.sh ahead-nodes",
                "只用免费的、或者包月不限量的节点",
            ] {
                assert!(text.contains(part), "{part}: {text}");
            }
            assert!(!keys.iter().any(|b| b.contains("确认修改")), "{keys:?}");
        };
        for (id, ask) in [(2, "/ahead on"), (3, "/aheadbuy on"), (4, "/aheadbuy")] {
            let (text, keys) = dm(&bot, &mut c, id, 7, ask)?.unwrap();
            refused(&text, &keys);
        }
        // A button from before the program was started without them does nothing either.
        db::put(&c, crate::ahead::NODES, &["node.example"])?;
        for (id, ask) in [(5, "/ahead on"), (6, "/aheadbuy on")] {
            let (_, keys) = dm(&bot, &mut c, id, 7, ask)?.unwrap();
            assert_eq!(keys[0], format!("确认修改风控 #{id}"));
            db::put(&c, crate::ahead::NODES, &Vec::<String>::new())?;
            let press = format!("确认修改风控 #{id}");
            let (text, _) = dm(&bot, &mut c, id + 10, 7, &press)?.unwrap();
            assert!(text.contains("没有配置 AHEAD_WSS"), "{text}");
            assert!(!Risk::watches_ahead(&c)? && !Risk::buys_ahead(&c)?);
            db::put(&c, crate::ahead::NODES, &["node.example"])?;
        }
        // Both were turned on by an older version, which used the nodes of BSC_WSS.
        c.execute("DELETE FROM kv WHERE key=?", [crate::ahead::NODES])?;
        let mut old = Risk::load(&c, &cfg)?;
        (old.ahead_watch, old.ahead_buys) = (true, true);
        db::put(&c, "risk", &old)?;
        let (panel, _) = dm(&bot, &mut c, 20, 7, "/switches")?.unwrap();
        for part in [
            "8. 提前看（/ahead）：🟡 开着，但没配置 AHEAD_WSS（提前看专用的节点），没有在记录",
            "9. 提前下单（/aheadbuy）：🟡 开着，但没配置 AHEAD_WSS，不会提前下单",
        ] {
            assert!(panel.contains(part), "{part}: {panel}");
        }
        let (settings, _) = dm(&bot, &mut c, 21, 7, "/settings")?.unwrap();
        assert!(
            settings.contains("提前下单开（买入没上链就跟），但没配置 AHEAD_WSS，没有在运行"),
            "{settings}"
        );
        for (id, ask) in [(22, "/ahead on"), (23, "/aheadbuy on")] {
            let (text, keys) = dm(&bot, &mut c, id, 7, ask)?.unwrap();
            assert!(
                text.contains("开关已经开着，但没有配置 AHEAD_WSS"),
                "{text}"
            );
            assert!(!keys.iter().any(|b| b.contains("确认修改")), "{keys:?}");
        }
        // They can be turned off all the same.
        let (_, keys) = dm(&bot, &mut c, 24, 7, "/ahead off")?.unwrap();
        assert_eq!(keys[0], "确认修改风控 #24");
        dm(&bot, &mut c, 25, 7, "确认修改风控 #24")?.unwrap();
        assert!(!Risk::watches_ahead(&c)? && !Risk::buys_ahead(&c)?);
        Ok(())
    }

    /// `/aheadbuy on` says what it risks before anything is saved, and only the button saves
    /// it. It turns the record on with it, which its results are read from. `/aheadbuy off`
    /// turns the buying off and leaves the record, `/ahead off` turns both off.
    #[test]
    fn buying_ahead_is_turned_on_only_after_a_confirmation_in_a_private_chat() -> Result<()> {
        let mut c = db::memory()?;
        let cfg = Config::load("config.json")?;
        let w = Watchlist::load("watchlist.json")?;
        risk::adopt(&c, &cfg, now())?;
        let mut bot = test_bot()?.with_settings(cfg.clone(), w);
        bot.chats = vec![42, 7];
        bot.users = vec![7];
        bot.install(&c)?;
        let state = |c: &Connection| -> Result<(bool, bool)> {
            let risk = Risk::load(c, &cfg)?;
            assert_eq!(Risk::buys_ahead(c)?, risk.ahead_buys);
            assert_eq!(Risk::watches_ahead(c)?, risk.ahead_watch || risk.ahead_buys);
            Ok((risk.ahead_watch, risk.ahead_buys))
        };
        let (watch, buy) = (
            "提前看（记录节点提前推送的平台结算交易）：",
            "提前下单（按节点提前推送的平台结算交易）：",
        );
        db::put(&c, crate::ahead::NODES, &["node.example"])?;
        assert_eq!(state(&c)?, (false, false), "off unless asked for");
        let (refused, _) = tap(&bot, &mut c, 1, 7, "/aheadbuy on")?.unwrap();
        assert!(refused.contains("私信"), "{refused}");
        assert_eq!(state(&c)?, (false, false));
        // Nothing to change, and no button for it. Nor for a word it does not know.
        let (same, keys) = dm(&bot, &mut c, 2, 7, "/aheadbuy off")?.unwrap();
        assert!(same.contains("提前下单已经关着（默认）"), "{same}");
        assert!(!keys.iter().any(|b| b.contains("确认修改")), "{keys:?}");
        let (unknown, keys) = dm(&bot, &mut c, 3, 7, "/aheadbuy maybe")?.unwrap();
        assert!(
            unknown.contains("用法：/aheadbuy on 打开提前下单"),
            "{unknown}"
        );
        assert!(!keys.iter().any(|b| b.contains("确认修改")), "{keys:?}");
        let (panel, _) = dm(&bot, &mut c, 4, 7, "/switches")?.unwrap();
        assert!(
            panel.contains("9. 提前下单（/aheadbuy）：⚪ 已关闭（默认，等成交上链再下单）"),
            "{panel}"
        );
        let (preview, keys) = dm(&bot, &mut c, 5, 7, "/aheadbuy on")?.unwrap();
        let (watch_on, buy_on) = (
            format!("{watch}关闭 → 开启（只记录，不下单）"),
            format!("{buy}关闭（等成交上链再下单） → 开启（对方的买入还没上链就跟着下单）"),
        );
        for part in [
            "开启提前下单（对方的买入没上链就跟）前的核对：",
            watch_on.as_str(),
            buy_on.as_str(),
            "不等这笔成交上链就按它下单，用的规则和限额与正常跟单完全一样",
            "这个账号按净持仓比例跟；开着即时跟单；不需要多个账号同向确认；是平台的老合约市场；当时没有别的订单在等结果",
            // As the file has it, nothing is followed by its share and at once.
            "现在的设置下它不会下单：即时跟单没开（发 /instant on）；没有按净持仓比例跟的账号（发 /ratio 5% 这样设置）。可以先打开，条件满足后自动生效。",
            "卖出仍然等成交上链才跟",
            "等这笔成交真的上链时不会再买一次",
            "同时会打开“提前看”，用的是专门为它配置的节点（AHEAD_WSS：node.example），不用 BSC_WSS 里的",
            "上一笔提前下的单还没见到对方的成交上链时，不再提前下第二笔，所以一次最多错一笔",
            "它可能最后没有上链，那时我们已经买了而对方并没有买，已买的不会自动卖出",
            "跟单对象也可以故意让这类交易失败来诱导跟单",
            "当天有 2 笔这样没上链的就自动关掉这个开关并提醒你",
            "它没成交的话，真正上链的那笔只能之后补",
            "这个功能没有在真实平台上试过",
        ] {
            assert!(preview.contains(part), "{part}: {preview}");
        }
        assert!(!preview.contains("实盘提醒"), "{preview}");
        assert_eq!(keys, ["确认修改风控 #5", "取消"]);
        assert_eq!(
            state(&c)?,
            (false, false),
            "nothing is saved before the button"
        );
        dm(&bot, &mut c, 6, 7, "确认修改风控 #5")?.unwrap();
        assert_eq!(state(&c)?, (true, true));
        let (panel, _) = dm(&bot, &mut c, 7, 7, "/switches")?.unwrap();
        assert!(
            panel.contains("8. 提前看（/ahead）：🟢 已开启（记录照常；下不下单看第 9 项）")
                && !panel.contains("已开启（只记录，不下单）")
                && panel.contains("9. 提前下单（/aheadbuy）：🟢 已开启（对方的买入没上链就下单）"),
            "{panel}"
        );
        let (settings, _) = dm(&bot, &mut c, 8, 7, "/settings")?.unwrap();
        assert!(
            settings.contains("提前下单开（买入没上链就跟）") && !settings.contains("提前看开"),
            "{settings}"
        );
        for (id, ask, said) in [
            (9, "/aheadbuy on", "提前下单已经开着"),
            (10, "/ahead on", "提前看已经开着"),
        ] {
            let (same, keys) = dm(&bot, &mut c, id, 7, ask)?.unwrap();
            assert!(same.contains(said), "{same}");
            assert!(!keys.iter().any(|b| b.contains("确认修改")), "{keys:?}");
        }
        // Off, and the record stays.
        let buy_off =
            format!("{buy}开启（对方的买入还没上链就跟着下单） → 关闭（等成交上链再下单）");
        let (off, keys) = dm(&bot, &mut c, 11, 7, "/aheadbuy off")?.unwrap();
        assert!(
            off.contains("关闭提前下单前的核对：")
                && off.contains(&buy_off)
                && off.contains("已经下的模拟单照常出结果。")
                && off.contains("“提前看”的记录不受影响，要一起关掉请发 /ahead off")
                && !off.contains(watch),
            "{off}"
        );
        assert_eq!(keys, ["确认修改风控 #11", "取消"]);
        dm(&bot, &mut c, 12, 7, "确认修改风控 #11")?.unwrap();
        assert_eq!(state(&c)?, (true, false));
        let (settings, _) = dm(&bot, &mut c, 13, 7, "/settings")?.unwrap();
        assert!(settings.contains("提前看开（只记录）"), "{settings}");
        // Alone it turns to the other way: on again, and the record is on already.
        let (on, keys) = dm(&bot, &mut c, 14, 7, "/aheadbuy")?.unwrap();
        assert!(on.contains(&buy_on) && !on.contains(watch), "{on}");
        assert_eq!(keys, ["确认修改风控 #14", "取消"]);
        dm(&bot, &mut c, 15, 7, "确认修改风控 #14")?.unwrap();
        assert_eq!(state(&c)?, (true, true));
        // The buying needs the record: turning the record off turns both off.
        let (both, keys) = dm(&bot, &mut c, 16, 7, "/ahead off")?.unwrap();
        assert!(
            both.contains("关闭提前看和提前下单前的核对：")
                && both.contains(&format!("{watch}开启（只记录，不下单） → 关闭"))
                && both.contains(&buy_off),
            "{both}"
        );
        assert_eq!(keys, ["确认修改风控 #16", "取消"]);
        dm(&bot, &mut c, 17, 7, "确认修改风控 #16")?.unwrap();
        assert_eq!(state(&c)?, (false, false));
        // Where the settings let it buy, that is said. Real money is warned of once more.
        let mut by_share = Risk::load(&c, &cfg)?;
        by_share.sizing_mode = risk::SizingMode::TargetNetPosition;
        by_share.ratio = "0.02".parse()?;
        by_share.instant_follow = true;
        db::put(&c, "risk", &by_share)?;
        db::put(&c, "live", &true)?;
        let (preview, keys) = dm(&bot, &mut c, 18, 7, "/aheadbuy on")?.unwrap();
        assert!(
            preview.contains("当时没有别的订单在等结果。现在的设置满足这些条件。")
                && !preview.contains("现在的设置下它不会下单")
                && preview.contains("⚠️ 实盘提醒"),
            "{preview}"
        );
        assert_eq!(keys, ["确认修改风控 #18", "取消"]);
        // Turned off with orders that have no result: what becomes of them is said, and
        // how many are not sent yet.
        let mut buying = by_share.clone();
        (buying.ahead_watch, buying.ahead_buys) = (true, true);
        db::put(&c, "risk", &buying)?;
        let order = |c: &Connection, hash: &str, status: &str, source: &str, sent| -> Result<()> {
            c.execute(
                "INSERT INTO intents(id,hash,market,status,source,data) VALUES(?1,?1,?1,?2,?3,'{}')",
                params![hash, status, source],
            )?;
            if sent {
                db::put(c, &format!("transmit:{hash}"), &now())?;
            }
            Ok(())
        };
        for (n, ask) in ["/aheadbuy off", "/ahead off"].into_iter().enumerate() {
            let (off, _) = dm(&bot, &mut c, 30 + n as i64, 7, ask)?.unwrap();
            assert!(
                off.contains("已经判断好、还没发给平台的提前单会作废，不花钱；已经发给平台的收不回来，照常等结果、记账。现在没有这样的单。"),
                "{off}"
            );
        }
        order(&c, "waits", "PENDING", "ahead:0xaa:0xbb:U", false)?;
        order(&c, "sent", "PENDING", "ahead:0xab:0xbb:U", true)?;
        order(&c, "unclear", "UNKNOWN", "ahead:0xac:0xbb:U", true)?;
        // One with its result, and one that was made for a fill on the chain.
        order(&c, "done", "FILLED", "ahead:0xad:0xbb:U", true)?;
        order(&c, "usual", "PENDING", "56:0xae:1", false)?;
        for (n, ask) in ["/aheadbuy off", "/ahead off"].into_iter().enumerate() {
            let (off, _) = dm(&bot, &mut c, 32 + n as i64, 7, ask)?.unwrap();
            assert!(
                off.contains("现在还没发出的 1 笔，已经发出、在等结果的 2 笔。"),
                "{off}"
            );
        }
        // Several accounts have to agree: then one account's buy is not bought with.
        by_share.copy_mode = risk::CopyMode::Quorum;
        db::put(&c, "risk", &by_share)?;
        let (preview, _) = dm(&bot, &mut c, 19, 7, "/aheadbuy on")?.unwrap();
        assert!(
            preview.contains("现在的设置下它不会下单：现在要多个账号同向确认才跟。"),
            "{preview}"
        );
        assert_eq!(state(&c)?, (false, false));
        Ok(())
    }

    /// Sizes by a share of the leader's position, which is what a wallet's own ratio is of.
    fn by_share(c: &Connection, cfg: &Config) -> Result<()> {
        let mut r = Risk::of(cfg);
        r.ratio = "0.02".parse()?;
        r.sizing_mode = risk::SizingMode::TargetNetPosition;
        r.max_order = "50".parse()?;
        r.max_market = "200".parse()?;
        db::put(c, "risk", &r)
    }
    fn own_ratio(c: &Connection, wallet: &str) -> Result<Option<Amount>> {
        Ok(risk::wallet_rules(c)?
            .get(wallet)
            .and_then(|rule| rule.ratio))
    }
    fn unconfirmed(keys: &[String]) -> bool {
        !keys.iter().any(|key| key.starts_with("确认"))
    }
    fn one(address: &str, follow: bool) -> Item {
        Item {
            address: address.into(),
            follow,
            name: String::new(),
        }
    }
    use crate::poly;

    #[test]
    fn the_clear_button_checks_then_empties_the_follow_list() -> Result<()> {
        let mut c = db::memory()?;
        let (bot, cfg, w) = follow_bot(&c)?;
        let before = follow::list(&c, &cfg, &w)?;
        assert!(before.len() > 1);
        // Checked first: everybody is named, nothing is saved.
        let (reply, keys) = dm(&bot, &mut c, 1, 7, "清空跟单")?.unwrap();
        assert!(
            reply.contains(&format!(
                "\n清空跟单名单前的核对：\n这 {} 个账号全部取消跟单，继续观察：\n",
                before.len()
            )),
            "{reply}"
        );
        for a in &before {
            assert!(reply.contains(a.as_str()), "{a} {reply}");
        }
        assert!(
            reply.ends_with(
                "\n保存后跟单 0 个账号。取消跟单的账号不再开新仓，已有持仓仍跟随它减仓。它们继续观察，各自的比例和风控设置保留，重新跟单时照旧生效。\n60 秒内点“确认清空跟单 #1”保存，点“取消”放弃。"
            ),
            "{reply}"
        );
        assert_eq!(keys, ["确认清空跟单 #1", "取消"]);
        assert_eq!(follow::list(&c, &cfg, &w)?, before);
        assert!(changes(&c)?.is_empty());
        // Its button saves it. The accounts stay in the graph, watched.
        let (reply, _) = dm(&bot, &mut c, 2, 7, &keys[0])?.unwrap();
        assert!(
            reply.ends_with(
                "已保存，下一笔决策起生效。现在跟单 0 个账号。\n要重新跟单：点“添加跟单”，或发 /follow 地址 5%。"
            ),
            "{reply}"
        );
        assert!(follow::list(&c, &cfg, &w)?.is_empty());
        let g = crate::monitor::Graph::load(&c, &w)?;
        for a in &before {
            assert!(g.accounts.contains_key(a), "{a}");
            assert_eq!(follow::has(&c, a)?, Some(false));
        }
        let alert = changes(&c)?;
        assert_eq!(alert.len(), 1);
        assert!(
            alert[0].contains("\n来自 Telegram 私信，下一笔决策起生效")
                && alert[0].contains("取消跟单的账号不再开新仓，已有持仓仍跟随它减仓"),
            "{}",
            alert[0]
        );
        for a in &before {
            assert!(alert[0].contains(a.as_str()), "{a} {}", alert[0]);
        }
        // The button again has nothing waiting, and there is nothing left to empty.
        let (reply, _) = dm(&bot, &mut c, 3, 7, &keys[0])?.unwrap();
        assert!(
            reply.ends_with(
                "没有保存：要先点“清空跟单”或发送 /clear，再在 60 秒内点最新核对消息里的“确认清空跟单”按钮。需要的话请重新发送。"
            ),
            "{reply}"
        );
        let (reply, keys) = dm(&bot, &mut c, 4, 7, "/clear")?.unwrap();
        assert!(
            reply.ends_with(
                "\n清空跟单名单前的核对：\n跟单名单现在是空的。\n没有需要保存的改动：现在没有在跟单的账号。"
            ),
            "{reply}"
        );
        assert!(unconfirmed(&keys), "{keys:?}");
        // The next start keeps it empty: the configuration did not change.
        let configured = follow::configured(&cfg, &w, false);
        follow::adopt(&c, &cfg, &w, &configured, now())?;
        assert!(follow::list(&c, &cfg, &w)?.is_empty());
        Ok(())
    }

    #[test]
    fn an_account_that_cannot_be_taken_off_stays_and_is_named() -> Result<()> {
        let mut c = db::memory()?;
        let (bot, cfg, w) = follow_bot(&c)?;
        let before = follow::list(&c, &cfg, &w)?;
        let stuck = before.iter().next().unwrap().clone();
        // The list was made before this address became the bot's own wallet.
        db::put(&c, "executor", &stuck)?;
        let (reply, keys) = dm(&bot, &mut c, 1, 7, "/clear")?.unwrap();
        assert!(
            reply.contains(&format!(
                "\n这 {} 个账号全部取消跟单，继续观察：\n",
                before.len() - 1
            )),
            "{reply}"
        );
        assert!(
            reply.contains("\n不能取消跟单：")
                && reply.contains(&format!(
                    "{stuck}，这是本机器人自己的钱包\n保存后跟单 1 个账号。"
                )),
            "{reply}"
        );
        let (reply, _) = dm(&bot, &mut c, 2, 7, &keys[0])?.unwrap();
        assert!(
            reply.ends_with("已保存，下一笔决策起生效。现在跟单 1 个账号。"),
            "{reply}"
        );
        let list = follow::list(&c, &cfg, &w)?;
        assert_eq!(list.iter().collect::<Vec<_>>(), [&stuck]);
        Ok(())
    }

    #[test]
    fn a_full_list_is_named_whole_and_emptied_in_one_change() -> Result<()> {
        let mut c = db::memory()?;
        let (bot, cfg, w) = follow_bot(&c)?;
        let room = follow::MOST - follow::list(&c, &cfg, &w)?.len();
        let more = (0..room)
            .map(|n| Item {
                address: format!("0x{:040x}", 0xa000 + n),
                follow: true,
                name: format!("账号名字写得比较长的第{n:03}个"),
            })
            .collect::<Vec<_>>();
        let revision = follow::revision(&c, &cfg, &w)?;
        follow::change_checked(&c, &cfg, &w, &more, By::Web, now(), &revision)?;
        let before = follow::list(&c, &cfg, &w)?;
        assert_eq!(before.len(), follow::MOST);
        // More than one message holds: it is sent in pages, with nobody left out.
        let (reply, keys) = dm(&bot, &mut c, 1, 7, "清空跟单")?.unwrap();
        assert!(reply.encode_utf16().count() > MESSAGE_UNITS);
        let pages = split_pages(&reply);
        assert!(
            pages.len() > 1 && pages.len() < MAX_PAGES,
            "{}",
            pages.len()
        );
        for a in &before {
            assert_eq!(
                pages
                    .iter()
                    .filter(|page| page.contains(a.as_str()))
                    .count(),
                1
            );
        }
        assert!(
            pages
                .last()
                .unwrap()
                .contains("\n60 秒内点“确认清空跟单 #1”保存，点“取消”放弃。"),
            "{}",
            pages.last().unwrap()
        );
        assert_eq!(keys, ["确认清空跟单 #1", "取消"]);
        let (reply, _) = dm(&bot, &mut c, 2, 7, &keys[0])?.unwrap();
        assert!(
            reply.contains("已保存，下一笔决策起生效。现在跟单 0 个账号。"),
            "{reply}"
        );
        assert!(follow::list(&c, &cfg, &w)?.is_empty());
        Ok(())
    }

    #[test]
    fn emptying_the_list_takes_its_own_fresh_check_in_a_private_chat() -> Result<()> {
        let mut c = db::memory()?;
        let (bot, cfg, w) = follow_bot(&c)?;
        let before = follow::list(&c, &cfg, &w)?;
        let _ = bot.name.set("Predict_Bot".into());
        let new = "0x00000000000000000000000000000000000000ab";
        // In the group nothing of it works, not even the check.
        for (id, text) in [
            (1, "/clear".to_owned()),
            (2, "清空跟单".to_owned()),
            (3, format!("/only {new} 5%")),
            (4, "确认清空跟单 #1".to_owned()),
            (5, "确认只跟这一个 #3".to_owned()),
            (6, "/unfollow all".to_owned()),
        ] {
            let (reply, _) = tap(&bot, &mut c, id, 7, &text)?.unwrap();
            assert!(
                reply.ends_with("跟单名单只能在和机器人的私信里修改，请私信机器人。"),
                "{text} {reply}"
            );
        }
        // Each of these asks for the whole list.
        for (id, text) in [
            (11, "/clear"),
            (12, "/clear all"),
            (13, "/unfollow all"),
            (14, "/unfollow 全部"),
            (15, "/clear@Predict_Bot"),
            (16, " 清空跟单 "),
        ] {
            let (reply, keys) = dm(&bot, &mut c, id, 7, text)?.unwrap();
            assert!(
                reply.contains("\n清空跟单名单前的核对：\n"),
                "{text} {reply}"
            );
            assert_eq!(keys, [format!("确认清空跟单 #{id}"), "取消".to_owned()]);
        }
        // An address after /clear is not a request to empty the list, and ends the wait.
        let (reply, keys) = dm(&bot, &mut c, 17, 7, &format!("/clear {new}"))?.unwrap();
        assert!(
            reply.contains("清空整个跟单名单发 /clear，后面不用写地址。")
                && reply.ends_with("没有保存任何改动。"),
            "{reply}"
        );
        assert!(unconfirmed(&keys), "{keys:?}");
        let refused = |reply: &str| {
            assert!(
                reply.ends_with(
                    "没有保存：要先点“清空跟单”或发送 /clear，再在 60 秒内点最新核对消息里的“确认清空跟单”按钮。需要的话请重新发送。"
                ),
                "{reply}"
            );
        };
        let (reply, _) = dm(&bot, &mut c, 18, 7, "确认清空跟单 #16")?.unwrap();
        refused(&reply);
        // Only the newest check's button saves.
        dm(&bot, &mut c, 21, 7, "/clear")?.unwrap();
        dm(&bot, &mut c, 22, 7, "/clear")?.unwrap();
        let (reply, _) = dm(&bot, &mut c, 23, 7, "确认清空跟单 #21")?.unwrap();
        refused(&reply);
        // A wait older than a minute is over.
        let (_, keys) = dm(&bot, &mut c, 24, 7, "/clear")?.unwrap();
        let key = format!("{}:confirm:7:7", bot.scope);
        let (tag, at) = db::get::<(String, i64)>(&c, &key)?.unwrap();
        assert_eq!(tag, "confirm_clear:24");
        db::put(&c, &key, &(tag, at - CONFIRM_MS - 1))?;
        let (reply, _) = dm(&bot, &mut c, 25, 7, &keys[0])?.unwrap();
        refused(&reply);
        // The button of another change does not save this one, nor the bare words.
        dm(&bot, &mut c, 26, 7, "/clear")?.unwrap();
        let (reply, _) = dm(&bot, &mut c, 27, 7, "确认只跟这一个 #26")?.unwrap();
        assert!(reply.contains("没有保存：要先发送 /only 和地址"), "{reply}");
        dm(&bot, &mut c, 28, 7, "/clear")?.unwrap();
        let (reply, _) = dm(&bot, &mut c, 29, 7, "确认跟单 #28")?.unwrap();
        assert!(reply.contains("没有保存"), "{reply}");
        dm(&bot, &mut c, 30, 7, "/clear")?.unwrap();
        let (reply, _) = dm(&bot, &mut c, 31, 7, "确认清空跟单")?.unwrap();
        refused(&reply);
        // Cancelled, its button is worth nothing.
        dm(&bot, &mut c, 32, 7, "/clear")?.unwrap();
        dm(&bot, &mut c, 33, 7, "取消")?.unwrap();
        let (reply, _) = dm(&bot, &mut c, 34, 7, "确认清空跟单 #32")?.unwrap();
        refused(&reply);
        // Another person's check is not this person's to confirm.
        let mut shared = test_bot()?.with_settings(cfg.clone(), w.clone());
        shared.users.push(8);
        shared.chats.extend([7, 8]);
        shared.install(&c)?;
        dm(&shared, &mut c, 35, 7, "/clear")?.unwrap();
        let (reply, _) = dm(&shared, &mut c, 36, 8, "确认清空跟单 #35")?.unwrap();
        refused(&reply);
        assert_eq!(follow::list(&c, &cfg, &w)?, before);
        assert!(changes(&c)?.is_empty());
        // A process without the settings cannot change the list.
        let mut bare = test_bot()?;
        bare.chats.push(7);
        bare.install(&c)?;
        let (reply, _) = dm(&bare, &mut c, 41, 7, "/clear")?.unwrap();
        assert!(
            reply.ends_with("跟单名单只能由常驻进程修改，请在运行机器人的服务器上操作。"),
            "{reply}"
        );
        Ok(())
    }

    #[test]
    fn emptying_the_list_stops_the_other_ways_it_would_fill() -> Result<()> {
        let mut c = db::memory()?;
        let (bot, cfg, w) = follow_bot(&c)?;
        let time = now();
        let (copied, seen) = (
            "0x00000000000000000000000000000000000b0b01",
            "0x00000000000000000000000000000000000b0b02",
        );
        let items = [one(copied, true), one(seen, false)];
        let p = poly::preview(&c, &cfg, &items, false, time)?;
        poly::change(&c, &cfg, &items, false, By::Web, time, &p.revision)?;
        assert_eq!(poly::followed(&c)?.len(), 1);
        follow::set_auto(&c, true, time)?;
        let (reply, keys) = dm(&bot, &mut c, 1, 7, "/clear")?.unwrap();
        assert!(
            reply.contains("\nPoly 名单里跟单的账号：\n改为只观察："),
            "{reply}"
        );
        assert!(
            reply.contains(
                "\n新关联账号自动跟单现在开着，保存后一并关闭，不然新发现的账号会自己加进名单。要重新打开，在网页控制台“集群”页操作。\n保存后跟单 0 个账号。"
            ),
            "{reply}"
        );
        let (reply, _) = dm(&bot, &mut c, 2, 7, &keys[0])?.unwrap();
        assert!(
            reply.ends_with(
                "已保存，下一笔决策起生效。现在跟单 0 个账号。\nPoly 名单里跟单的 1 个账号已改为只观察。\n新关联账号自动跟单已一并关闭。\n要重新跟单：点“添加跟单”，或发 /follow 地址 5%。"
            ),
            "{reply}"
        );
        assert!(follow::list(&c, &cfg, &w)?.is_empty());
        // Both accounts on Polymarket are still listed, watched.
        assert!(poly::followed(&c)?.is_empty());
        assert_eq!(poly::accounts(&c)?.len(), 2);
        assert!(!follow::auto(&c)?);
        // The switch is alerted with who turned it off and why, and audited.
        let alert = changes(&c)?;
        assert!(
            alert.iter().any(|body| body.contains(
                "来自 Telegram 私信：新关联账号自动跟单已关闭\n清空跟单名单或只留一个账号时一并关闭，新发现的账号只观察。要重新打开，在网页控制台“集群”页操作"
            )),
            "{alert:?}"
        );
        let audit: String = c.query_row(
            "SELECT data FROM audit WHERE kind='follow_auto' ORDER BY id DESC LIMIT 1",
            [],
            |r| r.get(0),
        )?;
        let audit: Value = serde_json::from_str(&audit)?;
        assert_eq!(
            (
                audit["by"].as_str(),
                audit["user"].as_i64(),
                audit["on"].as_bool()
            ),
            (Some("telegram"), Some(7), Some(false))
        );
        // With only the switch back on there is that to save, and nothing else.
        follow::set_auto(&c, true, now())?;
        let (reply, keys) = dm(&bot, &mut c, 3, 7, "清空跟单")?.unwrap();
        assert!(
            reply.contains("\n跟单名单现在是空的。\n新关联账号自动跟单现在开着"),
            "{reply}"
        );
        assert!(!reply.contains("Poly"), "{reply}");
        assert_eq!(keys, ["确认清空跟单 #3", "取消"]);
        let (reply, _) = dm(&bot, &mut c, 4, 7, &keys[0])?.unwrap();
        assert!(
            reply.ends_with(
                "已保存，下一笔决策起生效。现在跟单 0 个账号。\n新关联账号自动跟单已一并关闭。\n要重新跟单：点“添加跟单”，或发 /follow 地址 5%。"
            ),
            "{reply}"
        );
        assert!(!follow::auto(&c)?);
        Ok(())
    }

    #[test]
    fn a_checked_change_of_several_parts_is_saved_whole_or_not_at_all() -> Result<()> {
        let mut c = db::memory()?;
        let (bot, cfg, w) = follow_bot(&c)?;
        by_share(&c, &cfg)?;
        let time = now();
        let copied = "0x00000000000000000000000000000000000b0b01";
        let p = poly::preview(&c, &cfg, &[one(copied, true)], false, time)?;
        poly::change(
            &c,
            &cfg,
            &[one(copied, true)],
            false,
            By::Web,
            time,
            &p.revision,
        )?;
        follow::set_auto(&c, true, time)?;
        let before = follow::list(&c, &cfg, &w)?;
        let told = changes(&c)?.len();
        let by_chat = |c: &Connection| -> Result<i64> {
            Ok(c.query_row(
                "SELECT COUNT(*) FROM audit WHERE data LIKE '%telegram%'",
                [],
                |r| r.get(0),
            )?)
        };
        // The Poly list changes after the check. The follow list is saved first, and is
        // put back: nothing of the change stays, not its alert either.
        let (_, keys) = dm(&bot, &mut c, 1, 7, "/clear")?.unwrap();
        let other = "0x00000000000000000000000000000000000b0b02";
        let p = poly::preview(&c, &cfg, &[one(other, false)], false, now())?;
        poly::change(
            &c,
            &cfg,
            &[one(other, false)],
            false,
            By::Web,
            now(),
            &p.revision,
        )?;
        let (reply, _) = dm(&bot, &mut c, 2, 7, &keys[0])?.unwrap();
        assert!(
            reply.ends_with("没有保存：Poly 名单刚被改过，请重新发送"),
            "{reply}"
        );
        assert_eq!(follow::list(&c, &cfg, &w)?, before);
        assert_eq!(poly::followed(&c)?.len(), 1);
        assert!(follow::auto(&c)?);
        assert_eq!(changes(&c)?.len(), told);
        assert_eq!(by_chat(&c)?, 0);
        // The switch of automatic following changes after the check said how it was.
        let (_, keys) = dm(&bot, &mut c, 41, 7, "/clear")?.unwrap();
        follow::set_auto(&c, false, now())?;
        let (reply, _) = dm(&bot, &mut c, 42, 7, &keys[0])?.unwrap();
        assert!(
            reply.ends_with("没有保存：自动跟单的开关刚被改过，核对时说的已经不对，请重新发送"),
            "{reply}"
        );
        assert_eq!(follow::list(&c, &cfg, &w)?, before);
        assert_eq!(poly::followed(&c)?.len(), 1);
        assert_eq!(by_chat(&c)?, 0);
        follow::set_auto(&c, true, now())?;
        // The follow list changes on another device after the check.
        let new = "0x00000000000000000000000000000000000000ab";
        let (_, keys) = dm(&bot, &mut c, 3, 7, "/clear")?.unwrap();
        let revision = follow::revision(&c, &cfg, &w)?;
        follow::change_checked(&c, &cfg, &w, &[one(new, true)], By::Web, now(), &revision)?;
        let (reply, _) = dm(&bot, &mut c, 4, 7, &keys[0])?.unwrap();
        assert!(reply.contains("没有保存：跟单名单"), "{reply}");
        assert_eq!(follow::list(&c, &cfg, &w)?.len(), before.len() + 1);
        assert_eq!(poly::followed(&c)?.len(), 1);
        assert!(follow::auto(&c)?);
        // The sizing changes after a ratio was checked against it: the list stays as well.
        let before = follow::list(&c, &cfg, &w)?;
        let kept = "0x00000000000000000000000000000000000000cd";
        let (_, keys) = dm(&bot, &mut c, 5, 7, &format!("/only {kept} 5%"))?.unwrap();
        assert_eq!(keys, ["确认只跟这一个 #5", "取消"]);
        let mut r = Risk::load(&c, &cfg)?;
        r.max_order = "40".parse()?;
        db::put(&c, "risk", &r)?;
        let (reply, _) = dm(&bot, &mut c, 6, 7, &keys[0])?.unwrap();
        assert!(
            reply.ends_with("没有保存：跟单比例或风控设置刚被改过，请重新发送"),
            "{reply}"
        );
        assert_eq!(follow::list(&c, &cfg, &w)?, before);
        assert_eq!(own_ratio(&c, kept)?, None);
        // The same for a ratio written after an address to follow.
        let (_, keys) = dm(&bot, &mut c, 7, 7, &format!("/follow {kept} 5%"))?.unwrap();
        assert_eq!(keys, ["确认跟单 #7", "取消"]);
        r.max_order = "30".parse()?;
        db::put(&c, "risk", &r)?;
        let (reply, _) = dm(&bot, &mut c, 8, 7, &keys[0])?.unwrap();
        assert!(
            reply.ends_with("没有保存：跟单比例或风控设置刚被改过，请重新发送"),
            "{reply}"
        );
        assert_eq!(follow::list(&c, &cfg, &w)?, before);
        assert_eq!(own_ratio(&c, kept)?, None);
        // A ratio alone still counts on the list as it was checked.
        let (_, keys) = dm(&bot, &mut c, 9, 7, &format!("/follow {new} 5%"))?.unwrap();
        assert_eq!(keys, ["确认跟单 #9", "取消"]);
        let revision = follow::revision(&c, &cfg, &w)?;
        follow::change_checked(&c, &cfg, &w, &[one(new, false)], By::Web, now(), &revision)?;
        let (reply, _) = dm(&bot, &mut c, 10, 7, &keys[0])?.unwrap();
        assert!(
            reply.ends_with("没有保存：跟单名单刚才已在其他窗口或设备修改，请重新发送"),
            "{reply}"
        );
        assert_eq!(own_ratio(&c, new)?, None);
        assert_eq!(by_chat(&c)?, 0);
        // Checked again with nothing changed in between, it is saved.
        let (_, keys) = dm(&bot, &mut c, 11, 7, "/clear")?.unwrap();
        let (reply, _) = dm(&bot, &mut c, 12, 7, &keys[0])?.unwrap();
        assert!(
            reply.contains("已保存，下一笔决策起生效。现在跟单 0 个账号。"),
            "{reply}"
        );
        assert!(follow::list(&c, &cfg, &w)?.is_empty());
        assert!(poly::followed(&c)?.is_empty());
        assert!(!follow::auto(&c)?);
        // An account on Polymarket is followed after a check that found none to take off.
        let revision = follow::revision(&c, &cfg, &w)?;
        follow::change_checked(&c, &cfg, &w, &[one(new, true)], By::Web, now(), &revision)?;
        let (reply, keys) = dm(&bot, &mut c, 13, 7, "/clear")?.unwrap();
        assert!(!reply.contains("Poly"), "{reply}");
        let p = poly::preview(&c, &cfg, &[one(copied, true)], false, now())?;
        poly::change(
            &c,
            &cfg,
            &[one(copied, true)],
            false,
            By::Web,
            now(),
            &p.revision,
        )?;
        let (reply, _) = dm(&bot, &mut c, 14, 7, &keys[0])?.unwrap();
        assert!(
            reply.ends_with("没有保存：Poly 名单刚被改过，请重新发送"),
            "{reply}"
        );
        assert_eq!(follow::list(&c, &cfg, &w)?.len(), 1);
        assert_eq!(poly::followed(&c)?.len(), 1);
        Ok(())
    }

    #[test]
    fn only_follows_one_account_and_sets_its_ratio_in_one_message() -> Result<()> {
        let mut c = db::memory()?;
        let (bot, cfg, w) = follow_bot(&c)?;
        by_share(&c, &cfg)?;
        let before = follow::list(&c, &cfg, &w)?;
        let new = "0x00000000000000000000000000000000000000Cd";
        let lower = new.to_ascii_lowercase();
        let (reply, keys) = dm(&bot, &mut c, 1, 7, &format!("/only {new} 带单 5%"))?.unwrap();
        assert!(
            reply.contains(&format!(
                "\n只跟一个账号前的核对：\n新增并加入跟单：带单 {lower}\n跟单比例（带单）：2%（全局） → 5%（独立），按目标实时净持仓比例，单笔最多 50 U，单场最多 200 U。比原来高，之后每笔买得更多\n其余 {} 个账号取消跟单，继续观察：\n",
                before.len()
            )),
            "{reply}"
        );
        for a in &before {
            assert!(reply.contains(a.as_str()), "{a} {reply}");
        }
        assert!(
            reply.ends_with(
                "\n保存后跟单 1 个账号。取消跟单的账号不再开新仓，已有持仓仍跟随它减仓。\n60 秒内点“确认只跟这一个 #1”保存，点“取消”放弃。"
            ),
            "{reply}"
        );
        assert_eq!(keys, ["确认只跟这一个 #1", "取消"]);
        assert_eq!(follow::list(&c, &cfg, &w)?, before);
        assert_eq!(own_ratio(&c, &lower)?, None);
        // One button saves the list and the ratio.
        let (reply, _) = dm(&bot, &mut c, 2, 7, &keys[0])?.unwrap();
        assert!(
            reply.ends_with(
                "已保存，下一笔决策起生效。现在跟单 1 个账号。\n跟单比例（带单）：5%（独立），按目标实时净持仓比例"
            ),
            "{reply}"
        );
        let list = follow::list(&c, &cfg, &w)?;
        assert_eq!(list.iter().collect::<Vec<_>>(), [&lower]);
        assert_eq!(own_ratio(&c, &lower)?, Some("0.05".parse()?));
        let g = crate::monitor::Graph::load(&c, &w)?;
        for a in &before {
            assert!(g.accounts.contains_key(a), "{a}");
        }
        let audit: String = c.query_row(
            "SELECT data FROM audit WHERE kind='wallet_ratio' ORDER BY id DESC LIMIT 1",
            [],
            |r| r.get(0),
        )?;
        assert!(audit.contains("Telegram 用户 7"), "{audit}");
        // Asked again, there is nothing to save.
        let (reply, keys) = dm(&bot, &mut c, 3, 7, &format!("/only {new} 5%"))?.unwrap();
        assert!(
            reply.ends_with(&format!(
                "\n只跟一个账号前的核对：\n已在跟单，没有改动：带单 {lower}\n跟单比例（带单）：已是 5%（独立），没有改动\n没有需要保存的改动：现在已经只跟它一个。"
            )),
            "{reply}"
        );
        assert!(unconfirmed(&keys), "{keys:?}");
        // Without a ratio the one in force is told.
        let (reply, keys) = dm(&bot, &mut c, 4, 7, &format!("/only {new}"))?.unwrap();
        assert!(
            reply.contains(
                "\n它的跟单比例：5%（独立）（按目标实时净持仓比例）。要单独设，在地址后面写上，如 /only 地址 5%\n"
            ),
            "{reply}"
        );
        assert!(unconfirmed(&keys), "{keys:?}");
        // Another ratio alone is a change, lower or higher.
        let (reply, keys) = dm(&bot, &mut c, 5, 7, &format!("/only {new} 3 %"))?.unwrap();
        assert!(
            reply.contains(
                "\n跟单比例（带单）：5%（独立） → 3%（独立），按目标实时净持仓比例，单笔最多 50 U，单场最多 200 U\n保存后跟单 1 个账号。"
            ),
            "{reply}"
        );
        let (reply, _) = dm(&bot, &mut c, 6, 7, &keys[0])?.unwrap();
        assert!(
            reply.ends_with(
                "已保存，下一笔决策起生效。现在跟单 1 个账号。\n跟单比例（带单）：3%（独立），按目标实时净持仓比例"
            ),
            "{reply}"
        );
        assert_eq!(own_ratio(&c, &lower)?, Some("0.03".parse()?));
        // The link of an account's page names it, and the one followed before goes.
        let other = "0x00000000000000000000000000000000000000ef";
        let link = format!("https://predict.fun/zh-cn/portfolio/{other}");
        db::put(&c, "live", &true)?;
        let (reply, keys) = dm(&bot, &mut c, 7, 7, &format!("/only {link}"))?.unwrap();
        assert!(
            reply.contains(&format!(
                "\n只跟一个账号前的核对：\n新增并加入跟单：{other}\n它的跟单比例：2%（全局）（按目标实时净持仓比例）。要单独设，在地址后面写上，如 /only 地址 5%\n其余 1 个账号取消跟单，继续观察：\n带单 {lower}\n保存后跟单 1 个账号，满足跟单条件时用执行钱包的真钱下单。取消跟单的账号不再开新仓，已有持仓仍跟随它减仓。\n"
            )),
            "{reply}"
        );
        let (reply, _) = dm(&bot, &mut c, 8, 7, &keys[0])?.unwrap();
        assert!(
            reply.ends_with("已保存，下一笔决策起生效。现在跟单 1 个账号。"),
            "{reply}"
        );
        let list = follow::list(&c, &cfg, &w)?;
        assert_eq!(list.iter().collect::<Vec<_>>(), [other]);
        // The one taken off keeps its own ratio for when it is followed again.
        assert_eq!(own_ratio(&c, &lower)?, Some("0.03".parse()?));
        assert_eq!(own_ratio(&c, other)?, None);
        // The link with a ratio after it, in one message.
        let (reply, keys) = dm(&bot, &mut c, 9, 7, &format!("/only {link} 5%"))?.unwrap();
        assert!(
            reply.contains(&format!(
                "\n只跟一个账号前的核对：\n已在跟单，没有改动：{other}\n跟单比例（0x00000000…）：2%（全局） → 5%（独立），"
            )),
            "{reply}"
        );
        assert_eq!(keys, ["确认只跟这一个 #9", "取消"]);
        dm(&bot, &mut c, 10, 7, &keys[0])?.unwrap();
        assert_eq!(own_ratio(&c, other)?, Some("0.05".parse()?));
        assert_eq!(follow::list(&c, &cfg, &w)?.len(), 1);
        Ok(())
    }

    #[test]
    fn only_takes_one_address_that_can_be_followed() -> Result<()> {
        let mut c = db::memory()?;
        let (bot, cfg, w) = follow_bot(&c)?;
        by_share(&c, &cfg)?;
        let before = follow::list(&c, &cfg, &w)?;
        let (a, b) = (
            "0x00000000000000000000000000000000000000ab",
            "0x00000000000000000000000000000000000000ac",
        );
        let own = "0x00000000000000000000000000000000000000aa";
        for (id, text, told) in [
            (1, "/only".to_owned(), ONLY_USAGE.to_owned()),
            (2, format!("/only {a} {b}"), ONLY_USAGE.to_owned()),
            (3, "/only 鲸鱼".to_owned(), ONLY_USAGE.to_owned()),
            (4, format!("/only {a}\n{b} 5%"), ONLY_USAGE.to_owned()),
            (5, format!("/only {a} 鲸鱼 0x12345"), ONLY_USAGE.to_owned()),
            (
                6,
                format!("/only {a} 0%"),
                "跟单比例不能为 0。不想跟它，就不要加入跟单，或发 /watch 只观察。\n没有保存任何改动。"
                    .to_owned(),
            ),
            (
                7,
                format!("/only {a} 150%"),
                "比例最多 100%（即目标买入额的 1 倍）\n没有保存任何改动。".to_owned(),
            ),
            (
                8,
                format!("/only {a} 5% 8%"),
                format!("一行只能写一个比例，这一行写了 2 个：{a} 5% 8%\n没有保存任何改动。"),
            ),
            (
                9,
                "/only 5%".to_owned(),
                "比例要和地址写在同一行，这一行没有完整的地址：5%\n没有保存任何改动。".to_owned(),
            ),
            (
                10,
                format!("/only https://polymarket.com/profile/{a} 5%"),
                "/only 只管 Predict 的账号，Polymarket 的账号用 /poly 跟单。没有保存任何改动。"
                    .to_owned(),
            ),
        ] {
            let (reply, keys) = dm(&bot, &mut c, id, 7, &text)?.unwrap();
            assert!(reply.ends_with(&told), "{text} {reply}");
            assert!(unconfirmed(&keys), "{text} {keys:?}");
        }
        // The bot's own wallet cannot be followed, so the others are not taken off for it.
        db::put(&c, "executor", &own)?;
        let (reply, keys) = dm(&bot, &mut c, 11, 7, &format!("/only {own} 5%"))?.unwrap();
        assert!(
            reply.contains(&format!("\n不能加入：{own}，这是本机器人自己的钱包\n")),
            "{reply}"
        );
        assert!(
            reply.ends_with("\n不能保存：要留下的地址不能加入跟单"),
            "{reply}"
        );
        assert!(!reply.contains("跟单比例（"), "{reply}");
        assert!(unconfirmed(&keys), "{keys:?}");
        let (reply, _) = dm(&bot, &mut c, 12, 7, "确认只跟这一个 #11")?.unwrap();
        assert!(
            reply.ends_with(
                "没有保存：要先发送 /only 和地址，再在 60 秒内点最新核对消息里的“确认只跟这一个”按钮。需要的话请重新发送。"
            ),
            "{reply}"
        );
        assert_eq!(follow::list(&c, &cfg, &w)?, before);
        assert!(changes(&c)?.is_empty());
        assert!(risk::wallet_rules(&c)?.is_empty());
        Ok(())
    }

    #[test]
    fn a_ratio_written_after_an_address_is_saved_with_the_follow() -> Result<()> {
        let mut c = db::memory()?;
        let (bot, cfg, w) = follow_bot(&c)?;
        by_share(&c, &cfg)?;
        let before = follow::list(&c, &cfg, &w)?.len();
        let (first, second, third) = (
            "0x00000000000000000000000000000000000000a1",
            "0x00000000000000000000000000000000000000a2",
            "0x00000000000000000000000000000000000000a3",
        );
        // One message: two with a ratio of their own, one without.
        let text = format!("/follow {first} 鲸鱼甲 5%\n{second} 0.5 ％\n{third} 鲸鱼丙");
        let (reply, keys) = dm(&bot, &mut c, 1, 7, &text)?.unwrap();
        assert!(
            reply.contains(&format!(
                "\n加入跟单前的核对：\n新增并加入跟单：鲸鱼甲 {first}\n新增并加入跟单：{second}\n新增并加入跟单：鲸鱼丙 {third}\n跟单比例（鲸鱼甲）：2%（全局） → 5%（独立），按目标实时净持仓比例，单笔最多 50 U，单场最多 200 U。比原来高，之后每笔买得更多\n跟单比例（0x00000000…）：2%（全局） → 0.5%（独立），按目标实时净持仓比例，单笔最多 50 U，单场最多 200 U\n保存后跟单 {} 个账号。\n60 秒内点“确认跟单 #1”保存",
                before + 3
            )),
            "{reply}"
        );
        assert_eq!(keys, ["确认跟单 #1", "取消"]);
        assert!(risk::wallet_rules(&c)?.is_empty());
        assert_eq!(follow::has(&c, first)?, Some(false));
        let (reply, _) = dm(&bot, &mut c, 2, 7, &keys[0])?.unwrap();
        assert!(
            reply.ends_with(&format!(
                "已保存，下一笔决策起生效。现在跟单 {} 个账号。\n跟单比例（鲸鱼甲）：5%（独立），按目标实时净持仓比例\n跟单比例（0x00000000…）：0.5%（独立），按目标实时净持仓比例",
                before + 3
            )),
            "{reply}"
        );
        for a in [first, second, third] {
            assert_eq!(follow::has(&c, a)?, Some(true));
        }
        assert_eq!(own_ratio(&c, first)?, Some("0.05".parse()?));
        assert_eq!(own_ratio(&c, second)?, Some("0.005".parse()?));
        assert_eq!(own_ratio(&c, third)?, None);
        // The reply box says how, and takes a ratio the same way.
        let fourth = "0x00000000000000000000000000000000000000a4";
        let (prompt, _) = dm(&bot, &mut c, 3, 7, "添加跟单")?.unwrap();
        assert!(
            prompt.contains(
                "\n想单独设某个账号的跟单比例，在它那一行最后写上，如：0x地址 备注 5%。不写就按全局比例。"
            ),
            "{prompt}"
        );
        let (reply, keys) = dm_reply(
            &bot,
            &mut c,
            4,
            7,
            &format!("{fourth} 鲸鱼丁 3%"),
            Some(&prompt),
        )?
        .unwrap();
        assert!(
            reply.contains(&format!(
                "\n新增并加入跟单：鲸鱼丁 {fourth}\n跟单比例（鲸鱼丁）：2%（全局） → 3%（独立），"
            )),
            "{reply}"
        );
        dm(&bot, &mut c, 5, 7, &keys[0])?.unwrap();
        assert_eq!(own_ratio(&c, fourth)?, Some("0.03".parse()?));
        // So does an address pasted alone.
        let fifth = "0x00000000000000000000000000000000000000a5";
        let (reply, keys) = dm(&bot, &mut c, 6, 7, &format!("{fifth} 4%"))?.unwrap();
        assert!(
            reply.contains(&format!(
                "\n新增并加入跟单：{fifth}\n跟单比例（0x00000000…）：2%（全局） → 4%（独立），"
            )),
            "{reply}"
        );
        dm(&bot, &mut c, 7, 7, &keys[0])?.unwrap();
        assert_eq!(own_ratio(&c, fifth)?, Some("0.04".parse()?));
        // A ratio alone changes an account that is followed already.
        let (reply, keys) = dm(&bot, &mut c, 8, 7, &format!("/follow {first} 8%"))?.unwrap();
        assert!(
            reply.contains(&format!(
                "\n已在跟单，没有改动：鲸鱼甲 {first}\n跟单比例（鲸鱼甲）：5%（独立） → 8%（独立），按目标实时净持仓比例，单笔最多 50 U，单场最多 200 U。比原来高，之后每笔买得更多\n保存后跟单 {} 个账号。",
                before + 5
            )),
            "{reply}"
        );
        assert_eq!(keys, ["确认跟单 #8", "取消"]);
        let (reply, _) = dm(&bot, &mut c, 9, 7, &keys[0])?.unwrap();
        assert!(
            reply.ends_with(&format!(
                "已保存，下一笔决策起生效。现在跟单 {} 个账号。\n跟单比例（鲸鱼甲）：8%（独立），按目标实时净持仓比例",
                before + 5
            )),
            "{reply}"
        );
        assert_eq!(own_ratio(&c, first)?, Some("0.08".parse()?));
        // The list itself was not saved again.
        assert_eq!(changes(&c)?.len(), 3);
        // The same once more is nothing to save.
        let (reply, keys) = dm(&bot, &mut c, 10, 7, &format!("/follow {first} 8%"))?.unwrap();
        assert!(
            reply.ends_with(&format!(
                "\n已在跟单，没有改动：鲸鱼甲 {first}\n跟单比例（鲸鱼甲）：已是 8%（独立），没有改动\n没有需要保存的改动。"
            )),
            "{reply}"
        );
        assert!(unconfirmed(&keys), "{keys:?}");
        // An account that is there already keeps its name, whatever is written after the
        // address. The check goes by the name that it keeps.
        let (reply, keys) = dm(&bot, &mut c, 101, 7, &format!("/follow {first} 改名 9%"))?.unwrap();
        assert!(
            reply.contains("\n跟单比例（鲸鱼甲）：8%（独立） → 9%（独立），"),
            "{reply}"
        );
        assert!(!reply.contains("跟单比例（改名）"), "{reply}");
        let (reply, _) = dm(&bot, &mut c, 102, 7, &keys[0])?.unwrap();
        assert!(
            reply.contains("\n跟单比例（鲸鱼甲）：9%（独立）"),
            "{reply}"
        );
        let (reply, _) = dm(&bot, &mut c, 103, 7, &format!("/only {first} 改名 3%"))?.unwrap();
        assert!(
            reply.contains("\n跟单比例（鲸鱼甲）：9%（独立） → 3%（独立），"),
            "{reply}"
        );
        assert!(!reply.contains("改名"), "{reply}");
        dm(&bot, &mut c, 104, 7, "取消")?;
        // Watching takes no ratio: there the word is the account's note, as before.
        let sixth = "0x00000000000000000000000000000000000000a6";
        let (reply, _) = dm(&bot, &mut c, 11, 7, &format!("/watch {sixth} 5%"))?.unwrap();
        assert!(reply.contains(&format!("5% {sixth}")), "{reply}");
        assert!(!reply.contains("跟单比例（"), "{reply}");
        // The link of an account's page, as copied from the site, takes a ratio as well.
        let seventh = "0x00000000000000000000000000000000000000B7";
        let lower = seventh.to_ascii_lowercase();
        let link = format!("https://predict.fun/zh-cn/portfolio/{seventh}");
        let (reply, keys) = dm(&bot, &mut c, 12, 7, &format!("/follow {link} 6%"))?.unwrap();
        assert!(
            reply.contains(&format!(
                "\n新增并加入跟单：{lower}\n跟单比例（0x00000000…）：2%（全局） → 6%（独立），"
            )),
            "{reply}"
        );
        dm(&bot, &mut c, 13, 7, &keys[0])?.unwrap();
        assert_eq!(follow::has(&c, &lower)?, Some(true));
        assert_eq!(own_ratio(&c, &lower)?, Some("0.06".parse()?));
        Ok(())
    }

    /// Fifty accounts that are followed already, each with a new ratio: the check of them does
    /// not fit into a message. It is told how many were sent, and not that there are none.
    #[test]
    fn a_check_that_is_too_long_says_how_many_addresses_were_sent() -> Result<()> {
        let mut c = db::memory()?;
        let (bot, cfg, _) = follow_bot(&c)?;
        by_share(&c, &cfg)?;
        let lines = |ratio: &str| -> Vec<String> {
            let line = |n| format!("0x{n:040x} {}{n:02}{ratio}", "长备注".repeat(8));
            (1..=50).map(line).collect()
        };
        for (n, some) in lines("").chunks(10).enumerate() {
            let id = 2 * n as i64 + 1;
            let text = format!("/follow {}", some.join("\n"));
            let (reply, keys) = dm(&bot, &mut c, id, 7, &text)?.unwrap();
            assert_eq!(keys[0], format!("确认跟单 #{id}"), "{reply}");
            dm(&bot, &mut c, id + 1, 7, &keys[0])?.unwrap();
        }
        let text = format!("/follow {}", lines(" 7%").join("\n"));
        let (reply, keys) = dm(&bot, &mut c, 20, 7, &text)?.unwrap();
        assert!(
            reply.contains("这次待核对的 50 个地址清单超过 Telegram 单条消息上限"),
            "{reply}"
        );
        assert!(unconfirmed(&keys), "{keys:?}");
        assert!(risk::wallet_rules(&c)?.is_empty());
        Ok(())
    }

    #[test]
    fn a_ratio_that_cannot_be_used_saves_nothing() -> Result<()> {
        let mut c = db::memory()?;
        let (bot, cfg, w) = follow_bot(&c)?;
        by_share(&c, &cfg)?;
        let before = follow::list(&c, &cfg, &w)?;
        let (a, b) = (
            "0x00000000000000000000000000000000000000ab",
            "0x00000000000000000000000000000000000000ac",
        );
        for (id, text, told) in [
            (
                1,
                format!("/follow {a} 0%"),
                "跟单比例不能为 0。不想跟它，就不要加入跟单，或发 /watch 只观察。".to_owned(),
            ),
            (
                2,
                format!("/follow {a} 150%"),
                "比例最多 100%（即目标买入额的 1 倍）".to_owned(),
            ),
            (
                3,
                format!("/follow {a} 5% 8%"),
                format!("一行只能写一个比例，这一行写了 2 个：{a} 5% 8%"),
            ),
            (
                4,
                format!("/follow {a} {b} 5%"),
                "带比例的一行只能写一个地址，这一行有 2 个。请一行一个地址，各写各的比例。"
                    .to_owned(),
            ),
            (
                5,
                format!("/follow {a}\n5%"),
                "比例要和地址写在同一行，这一行没有完整的地址：5%".to_owned(),
            ),
            (
                6,
                format!("/follow {a} 5%\n{a} 8%"),
                format!("{a} 写了两个不同的比例，请只留一个。"),
            ),
            // With a sign it is a slip. It used to be kept as the note, without a word, and
            // the account was followed by the ratio for all.
            (
                7,
                format!("/follow {a} -5%"),
                "跟单比例不能带正负号：-5%。请写成百分比，如 5%".to_owned(),
            ),
            (
                8,
                format!("/follow {a} 鲸鱼 −0.5％"),
                "跟单比例不能带正负号：−0.5％。请写成百分比，如 5%".to_owned(),
            ),
            (
                9,
                format!("/follow {a} +3 %"),
                "跟单比例不能带正负号：+3%。请写成百分比，如 5%".to_owned(),
            ),
        ] {
            let (reply, keys) = dm(&bot, &mut c, id, 7, &text)?.unwrap();
            assert!(
                reply.ends_with(&format!("{told}\n没有保存任何改动。")),
                "{text} {reply}"
            );
            assert!(unconfirmed(&keys), "{text} {keys:?}");
        }
        // A ratio for an address that cannot be followed is not saved alone.
        let own = "0x00000000000000000000000000000000000000aa";
        db::put(&c, "executor", &own)?;
        let (reply, keys) = dm(&bot, &mut c, 11, 7, &format!("/follow {own} 5%"))?.unwrap();
        assert!(
            reply.ends_with(&format!(
                "\n不能加入：{own}，这是本机器人自己的钱包\n没有需要保存的改动。"
            )),
            "{reply}"
        );
        assert!(unconfirmed(&keys), "{keys:?}");
        // A note that merely ends in a percent sign stays a note.
        let (reply, keys) = dm(&bot, &mut c, 12, 7, &format!("/follow {a} 稳50%"))?.unwrap();
        assert!(
            reply.contains(&format!("\n新增并加入跟单：稳50% {a}\n保存后跟单")),
            "{reply}"
        );
        assert_eq!(keys, ["确认跟单 #12", "取消"]);
        // A number without the percent sign is the note, as before. The check says so.
        let hint = format!(
            "\n注意：{a} 后面的“5”被当作备注，不是跟单比例。要把它的比例设成 5%，请写成 5%。\n"
        );
        let (reply, keys) = dm(&bot, &mut c, 14, 7, &format!("/follow {a} 5"))?.unwrap();
        assert!(
            reply.contains(&format!("\n新增并加入跟单：5 {a}{hint}保存后跟单")),
            "{reply}"
        );
        assert!(!reply.contains("跟单比例（"), "{reply}");
        assert_eq!(keys, ["确认跟单 #14", "取消"]);
        let (reply, _) = dm(&bot, &mut c, 15, 7, &format!("/only {a} 5"))?.unwrap();
        assert!(reply.contains(&hint), "{reply}");
        assert!(reply.contains("\n它的跟单比例：2%（全局）"), "{reply}");
        // Not where the number cannot be a ratio, where one is written, or for watching.
        for (id, text) in [
            (16, format!("/follow {a} 888")),
            (17, format!("/follow {a} 0")),
            (18, format!("/follow {a} 鲸鱼5")),
            (19, format!("/follow {a} 8 5%")),
            (20, format!("/watch {a} 5")),
            (21, format!("/only {a} 8 5%")),
        ] {
            let (reply, _) = dm(&bot, &mut c, id, 7, &text)?.unwrap();
            assert!(!reply.contains("被当作备注"), "{text} {reply}");
        }
        // Sized by a fixed amount, a ratio of its own still makes that wallet sized by
        // ratio: the check says from what to what.
        db::put(&c, "risk", &Risk::of(&cfg))?;
        let (reply, keys) = dm(&bot, &mut c, 13, 7, &format!("/follow {a} 5%"))?.unwrap();
        assert!(reply.contains("\n跟单比例（0x00000000…）："), "{reply}");
        assert!(reply.contains(" → 5%（独立）"), "{reply}");
        assert_eq!(keys, ["确认跟单 #13", "取消"]);
        assert_eq!(follow::list(&c, &cfg, &w)?, before);
        assert!(risk::wallet_rules(&c)?.is_empty());
        Ok(())
    }
}
