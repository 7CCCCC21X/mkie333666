//! What a person can send the bot: its commands, its buttons and the ways a change is asked
//! for, read from the text of one message.
use super::*;

/// The command in a message, without the `@botname` that clients add in groups.
/// Anything else, such as arguments or a malformed name, is not a command. A command
/// addressed to `@botname` is only accepted once our own username `me` is known and matches,
/// preventing accidental execution of another bot's group command before `getMe` completes (UX-04).
pub(super) fn command<'a>(text: &'a str, me: Option<&str>) -> Option<&'a str> {
    parse_command_inner(text, me, false)
}

/// Like `command`, used only by `chat_summary` to inspect candidate chat IDs from `/start`
/// or `/status` updates without executing any command.
pub(super) fn command_any_bot(text: &str) -> Option<&str> {
    parse_command_inner(text, None, true)
}

pub(super) fn parse_command_inner<'a>(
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
pub(super) const STATUS_BUTTON: &str = "状态";
pub(super) const CANCEL_BUTTON: &str = "取消";
/// Opens a reply box for addresses to follow, like /follow sent alone.
pub(super) const ADD_BUTTON: &str = "添加跟单";
/// Shows current copy-sizing and trigger settings with quick commands.
pub(super) const SETTINGS_BUTTON: &str = "跟单设置";
/// One-tap toggle check for instant-follow mode (copy on any active buy without 3s/500U threshold).
pub(super) const INSTANT_BUTTON: &str = "即时跟单";
/// Opens the list of accounts, each with a button for its card, like /manage.
pub(super) const MANAGE_BUTTON: &str = "钱包管理";
/// Opens the interactive copy-trading switch panel (catchup, catchup price, auto-sync, maker buys).
pub(super) const SWITCHES_BUTTON: &str = "跟单开关";
pub(super) const SWITCHES_MENU_TAG: &str = "switches_menu";
pub(super) const SW_CATCHUP_BUTTON: &str = "开关：漏单补齐";
pub(super) const SW_CATCHUP_PRICE_BUTTON: &str = "开关：补齐按当前价";
pub(super) const SW_AUTOSYNC_BUTTON: &str = "开关：确认后自动补单";
pub(super) const SW_MAKER_BUTTON: &str = "开关：跟被动挂单";
pub(super) const SW_INDEPENDENT_BUTTON: &str = "开关：多地址独立跟单";
pub(super) const BACK_MENU_BUTTON: &str = "返回主菜单";
/// Confirmation button prefix for risk/sizing/trigger changes in private chat.
pub(super) const RISK_CONFIRM_BUTTON: &str = "确认修改风控";
pub(super) const RISK_CONFIRM_TAG: &str = "confirm_risk";
/// Confirmation button prefix for per-wallet ratio changes in private chat.
pub(super) const WALLET_RATIO_CONFIRM_BUTTON: &str = "确认修改单钱包比例";
pub(super) const WALLET_RATIO_CONFIRM_TAG: &str = "confirm_wratio";
/// Takes every account off the follow list at once, like /clear. It asks first.
pub(super) const CLEAR_BUTTON: &str = "清空跟单";
pub(super) const CLEAR_CONFIRM_BUTTON: &str = "确认清空跟单";
pub(super) const CLEAR_CONFIRM_TAG: &str = "confirm_clear";
/// Confirms /only: one account followed alone, everybody else off the list.
pub(super) const ONLY_CONFIRM_BUTTON: &str = "确认只跟这一个";
pub(super) const ONLY_CONFIRM_TAG: &str = "confirm_only";
/// A confirmation counts only this soon after the tap that asked for it.
pub(super) const CONFIRM_MS: i64 = 60_000;
/// The list behind Telegram's menu button, the ones used most first. Picking one sends it at
/// once, like typing it.
pub(super) const MENU: [(&str, &str); 58] = [
    ("status", "查看数据源、暂停状态和持仓"),
    (
        "check",
        "全面检查：运行、数据源、市场、资金、持仓、信号、延迟和提醒",
    ),
    (
        "manage",
        "钱包管理：全部账号的状态、比例和盈亏，点一个就能改（群里只读）",
    ),
    (
        "switches",
        "总控台：跟单开关、资金与上限、抢跑与监控，改好一次确认",
    ),
    (
        "missed",
        "未跟排查：支持日期、用户名、原因筛选与翻页（如 /missed 2、/missed 余额）",
    ),
    (
        "review",
        "复盘：问题速览、盈亏胜率与未跟原因，支持 /review 昨天 或日期",
    ),
    (
        "positions",
        "当前持仓：按买一估算浮盈、双边反向持仓与未决订单",
    ),
    (
        "balance",
        "资金余额：确认余额、在途预占、真实可用、持仓成本与风险提醒",
    ),
    ("orders", "订单持仓：现金、当前持仓和最近订单的结果"),
    ("decisions", "最近决策：目标的每笔成交跟了没有，没跟的原因"),
    (
        "shares",
        "份额核对：对方买入的份额和我们买上的份额，支持 /shares 昨天 或日期",
    ),
    (
        "race",
        "谁跟得快：我们和其他观察账号比对方晚几个区块，支持 /race 3天",
    ),
    (
        "pnl",
        "收益胜率：今日/累计盈亏、胜率、盈亏比、最大回撤与钱包排行",
    ),
    (
        "follow",
        "加入跟单：发地址弹出配置卡片，地址后可写备注和比例，如 5%",
    ),
    (
        "poly",
        "Poly 账号：看名单，或发地址弹出配置卡片，地址后可写备注和比例",
    ),
    (
        "wallet",
        "单钱包详情：/wallet 用户名或地址，看盈亏和最近投注，可直接调比例、停跟",
    ),
    ("list", "跟单名单：按最近投注排的账号，点一个就能改"),
    (
        "tracking",
        "净持仓跟踪：目标和我方的净持仓、偏离，等待新轮的可以手动接管",
    ),
    ("gaps", "漏单待补队列：查看历史漏买记录、限价与剩余有效期"),
    ("rank", "钱包排行：我跟各地址在 24h、7 天和全部的胜率与盈亏"),
    (
        "quality",
        "跟单质量：目标原始 vs 我方盈亏、滑点、手续费及亏钱归因",
    ),
    ("risk", "风控开关：查看全部资金限额、执行实验开关与连亏冷却"),
    (
        "settings",
        "总控台的资金与上限：比例、单笔、单场、亏损上限等",
    ),
    (
        "monitor",
        "监控资源与四级分层统计（重点/正常/低频/休眠与唤醒）",
    ),
    (
        "latency",
        "延迟诊断：出块、推送、决策与下单 P50/P95/P99/最大耗时",
    ),
    ("deleted", "已删除的账号：查看，私信里可以恢复为只观察"),
    ("pause", "暂停开仓，仍会跟随减仓（立即执行）"),
    ("emergency", "紧急停止全部自动交易，包括减仓（立即执行）"),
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
    ("polywatch", "只观察 Poly 账号"),
    ("unpoly", "移除 Poly 账号"),
    (
        "fund",
        "资金钱包：盯它转出的 Gas 和 USDT，发送后直接回复地址，核对后确认才保存",
    ),
    (
        "unfund",
        "移除资金钱包：发送后直接回复地址，核对后确认才保存",
    ),
    (
        "wratios",
        "有独立规则的账号：各自的比例和风控，点一个就能改",
    ),
    (
        "wratio",
        "单钱包比例：/wratio 地址或名称 [5%|default]（查或私信修改）",
    ),
    (
        "ratio",
        "设置全局跟单比例：如 /ratio 5% 50 net（按目标实时净持仓 5%，上限 50 U；也支持 cash|shares|balance）",
    ),
    ("fixed", "设置每单固定金额：如 /fixed 20（或 /fixed 20 50）"),
    (
        "chase",
        "固定追价：如 /chase 0.05（最多比对方均价贵 0.05；单发看现在的）",
    ),
    (
        "mode",
        "跟单模式：/mode single|independent|quorum [N]（单地址/多地址独立/同向确认）",
    ),
    (
        "instant",
        "即时跟单开关：/instant on|off（开启后一有主动买入就自动跟）",
    ),
    (
        "maker",
        "跟被动挂单开关：/maker on|off（是否跟随目标挂单被吃的被动买入，默认关闭）",
    ),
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
        "tickfix",
        "精确跳档还原开关：/tickfix on|off（仅还原可证明的单笔 1-wei 截断，默认关闭）",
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
        "daily",
        "每日复盘：等同 /review，支持 /daily 昨天 或 YYYY-MM-DD",
    ),
    ("menu", "显示按钮"),
];
pub(super) const MENU_TEXT: &str = "按钮在输入框下方：
状态：查看数据源、暂停状态和持仓
全面检查：运行、版本、数据源、市场、资金、持仓、信号、延迟和提醒，有问题的排在最前
未跟排查：快速看今天谁下单没跟上、未跟上卖出、历史补录原因和 0 跟单钱包（支持 /missed 2 翻页、/missed 昨天、/missed 余额 或 /missed 用户名）
份额核对（/shares）：按跟单对象看对方买了多少份、我们买上多少份、其余的份额被哪条规则挡下（支持 /shares 昨天 或 /shares 2026-12-18）
谁跟得快（/race）：对方第一笔主动买入之后，我们和其他观察账号各晚几个区块买、贵多少，没下单的机会也算（支持 /race 12小时 或 /race 3天）
提前看（/ahead）：跟单对象的成交有多少能在上链前从节点提前看到、早多久、两个时刻的盘口差多少；只记录不下单，默认关闭，私信发 /ahead on 打开（支持 /ahead 昨天 或日期）
提前下单（/aheadbuy）：节点提前推送了跟单对象的买入，就不等它上链直接下单；那笔交易可能不上链，默认关闭，私信发 /aheadbuy on 打开，下了几笔、没下的原因在 /ahead 里看
最近决策：目标钱包最近 10 笔实时成交，跟了没有，没跟的原因
订单持仓：现金、当前持仓和最近 8 笔订单的结果
复盘（/review、/daily）：顶部问题速览 + 每一期盈亏胜率 + 未跟原因（支持 /review 昨天 或 /review 2026-12-18）
资金与快捷查询：/balance（资金余额明细）、/positions（当前持仓与浮盈）、/tracking（净持仓比例跟踪）、/gaps（漏单待补队列）、/wratios（单钱包跟单比例列表）、/pnl（收益与盈亏比）、/risk（风控开关与冷却）、/latency（延迟分布）
钱包排行：按近 24 小时、7 天、全部统计我跟各钱包的胜率、ROI 与净盈亏（/wallet 用户名或地址 看单钱包详情）
跟单质量（/quality）：对比目标原始盈亏与我方实盘盈亏、滑点、手续费及“目标赢但我方亏”归因
钱包管理（/manage）：全部账号的状态、比例、盈亏和最近投注，可换名单、排序、翻页；私信里点一个账号就能改它（/list、/poly、/wratios 也在这一页）
已删除的账号（/deleted）：私信里点一个可以恢复为只观察
监控分层（/monitor、/active、/sleeping）：查看四级监控统计、活跃/低频/休眠钱包与今日唤醒
添加跟单：弹出回复框，回复地址后弹出配置卡片，点“确认保存”才生效
清空跟单：一次取消全部跟单，账号改为只观察（先核对，再点确认）
跟单设置（/settings）：私信里打开总控台的“资金与上限”，比例、单笔、单场、追价、亏损上限等都在这里改
即时跟单：一键核对并切换“一有主动买入就自动跟”（开启后不再要求 3 秒内买满 500 U）
跟单开关（/switches）：私信里打开总控台的“执行开关”。三页的改动攒在一起，点“确认应用”一次生效
暂停开仓：不再开新仓，仍会跟随减仓
紧急停止：冻结全部自动交易，包括减仓
暂停开仓和紧急停止要在 60 秒内再点一次确认。解除只能在服务器上操作。
输入框旁的“菜单”里也有这些指令，选中后立即执行，不再确认。
私信机器人：
• 最快的办法：直接粘贴地址，或 predict.fun、polymarket.com 的主页链接，后面可以写备注和比例，如 0x地址 鲸鱼 3%。弹出的卡片上可以改平台、比例、单笔上限、追价和其他单钱包风控，也能屏蔽、删除。一次发多行就是批量。
• 改跟单名单：点“添加跟单”或发 /follow 打开卡片；/watch、/unfollow 核对后 60 秒内点确认保存。
• 清空与只跟一个：点“清空跟单”或发 /clear，取消全部跟单（账号改为只观察，自动跟单一并关闭）。发 /only 地址 5% 只跟这一个，其余全部取消。
• 盯资金钱包：发 /fund 地址 备注 添加，/unfund 地址 移除，单发 /fund 看现在盯的。它给新地址转 Gas 或 USDT 会提醒，并继续盯收款地址转出的 USDT。
• Poly 账号：发 /poly 地址 备注 5% 打开卡片，/polywatch 只观察，/unpoly 移除，单发 /poly 看名单。它们在 Polymarket 的 BTC 涨跌场下注后，满足跟单条件就在 Predict 同一场买同方向。
• 唤醒与刷新：发 /wake 地址或名称 手动唤醒，/refresh 地址或名称 立即核验（不改跟单授权）。
• 切跟单模式：发 /mode independent（多地址独立跟单）、/mode single（单地址先到先跟）或 /mode quorum 2（多钱包同向确认）。
• 设全局跟单比例/固定金额：发 /ratio 5% 50 net（按目标实时净持仓 5%，上限 50 U）、/ratio 10% 50 或 /fixed 20。
• 设单钱包独立比例：发 /wratio 地址或名称 10%（修改独立比例）、/wratio 地址或名称 default（仅恢复全局比例，保留其余风控）、/wratio 地址或名称（查看详情）或 /wratios（列表）。
• 改追价：发 /chase 0.05，最多比对方均价贵 0.05（单发 /chase 看现在的），/chasepct off 关掉相对追价上限。
• 单个开关也可以直接发指令：/catchup on 30、/catchup_price on|off、/autosync on|off、/maker on|off、/ioc on|off、/final on|off、/ahead on|off、/aheadbuy on|off、/instant on|off、/tickfix on|off、/shrink on 40%、/wait 250、/add 2 或 /requote on|off。";

/// The two risk-reducing actions a chat can take.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Act {
    Pause,
    Emergency,
}
impl Act {
    pub(super) const ALL: [Self; 2] = [Self::Pause, Self::Emergency];
    pub(super) fn control(self) -> Control {
        match self {
            Self::Pause => Control::Pause,
            Self::Emergency => Control::Emergency,
        }
    }
    pub(super) fn button(self) -> &'static str {
        match self {
            Self::Pause => "暂停开仓",
            Self::Emergency => "紧急停止",
        }
    }
    pub(super) fn confirm_button(self) -> &'static str {
        match self {
            Self::Pause => "确认暂停开仓",
            Self::Emergency => "确认紧急停止",
        }
    }
    /// Ends the id of the reply that asks for a confirmation, and names the request.
    pub(super) fn tag(self) -> &'static str {
        match self {
            Self::Pause => "confirm_pause",
            Self::Emergency => "confirm_emergency",
        }
    }
    pub(super) fn question(self) -> &'static str {
        match self {
            Self::Pause => {
                "确认暂停开仓？暂停后不再开新仓，仍会跟随减仓。解除只能在服务器上操作。\n60 秒内点“确认暂停开仓”执行，点“取消”放弃。"
            }
            Self::Emergency => {
                "确认紧急停止？这会冻结全部自动交易，包括减仓，持仓会一直保留到你在服务器上解除。\n60 秒内点“确认紧急停止”执行，点“取消”放弃。"
            }
        }
    }
    pub(super) fn done(self) -> &'static str {
        match self {
            Self::Pause => "已暂停新开仓，仍可按策略减仓。解除只能在服务器上操作",
            Self::Emergency => "紧急停止，已冻结全部自动动作。解除只能在服务器上操作",
        }
    }
}
/// A change of the follow list, of the funding wallets or of the accounts on Polymarket,
/// asked for with addresses in a private chat.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Mode {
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
    pub(super) const ALL: [Self; 8] = [
        Self::Follow,
        Self::Watch,
        Self::Unfollow,
        Self::Fund,
        Self::Unfund,
        Self::Poly,
        Self::PolyWatch,
        Self::Unpoly,
    ];
    pub(super) fn command(self) -> &'static str {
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
    pub(super) fn title(self) -> &'static str {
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
    pub(super) fn confirm_button(self) -> &'static str {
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
    pub(super) fn tag(self) -> &'static str {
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
    pub(super) fn ask_tag(self) -> &'static str {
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
    pub(super) fn prompt(self) -> &'static str {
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
    pub(super) fn placeholder(self) -> &'static str {
        if self.removes() {
            "0x 地址，一行一个"
        } else {
            "0x 地址 备注，一行一个"
        }
    }
    /// Whether the change is one of the funding wallets.
    pub(super) fn funding(self) -> bool {
        matches!(self, Self::Fund | Self::Unfund)
    }
    /// Whether the change is one of the accounts on Polymarket.
    pub(super) fn polymarket(self) -> bool {
        matches!(self, Self::Poly | Self::PolyWatch | Self::Unpoly)
    }
    /// The most addresses in one message: no more than its list can hold.
    pub(super) fn most(self) -> usize {
        if self.funding() {
            crate::monitor::MOST_FUNDERS
        } else if self.polymarket() {
            crate::poly::MOST
        } else {
            follow::MOST_ITEMS
        }
    }
    /// Whether it takes addresses off its list.
    pub(super) fn removes(self) -> bool {
        matches!(self, Self::Unfollow | Self::Unfund | Self::Unpoly)
    }
    /// What the change is made to, as a chat names it.
    pub(super) fn list(self) -> &'static str {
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
pub(super) enum Ask {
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
    /// `/race [time]`: how many blocks after the accounts we and others buy.
    Race(String),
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
    /// `/manage` or `钱包管理`: the accounts with a button for the card of each.
    Manage,
    /// `/deleted`: the deleted accounts, each with a way back.
    Deleted,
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
pub(super) const CONFIRM_HEADER_MARGIN: usize = 80;

pub(super) fn parse_apply(text: &str) -> Option<(Mode, Option<i64>)> {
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
pub(super) fn parse_apply_risk(text: &str) -> Option<Option<i64>> {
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
pub(super) fn parse_apply_wallet_ratio(text: &str) -> Option<Option<i64>> {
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
pub(super) fn parse_confirm(text: &str, label: &str) -> Option<Option<i64>> {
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
pub(super) fn parse_apply_clear(text: &str) -> Option<(bool, Option<i64>)> {
    parse_confirm(text, CLEAR_CONFIRM_BUTTON)
        .map(|code| (false, code))
        .or_else(|| parse_confirm(text, ONLY_CONFIRM_BUTTON).map(|code| (true, code)))
}
/// Whether the text after a command asks for every account rather than naming some.
pub(super) fn everybody(arg: &str) -> bool {
    matches!(
        arg.trim().to_ascii_lowercase().as_str(),
        "all" | "全部" | "所有" | "全部账号"
    )
}
/// The text after a change command, or all of it without one.
pub(super) fn addresses(text: &str) -> &str {
    let text = text.trim();
    match text.split_whitespace().next() {
        Some(first) if first.starts_with('/') => &text[first.len()..],
        _ => text,
    }
}
/// `replied` is the change a prompt asked for, when the text replies to that prompt.
pub(super) fn ask(text: &str, me: Option<&str>, replied: Option<Mode>) -> Option<Ask> {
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
        if name == "/race" {
            return Some(Ask::Race(addresses(text).trim().to_owned()));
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
        Some("/manage") => Ask::Manage,
        Some("/deleted") => Ask::Deleted,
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
            MANAGE_BUTTON => Ask::Manage,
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
pub(super) fn buttons(rows: &[&[&str]]) -> Value {
    rows.iter()
        .map(|row| Value::Array(row.iter().map(|text| json!({ "text": text })).collect()))
        .collect()
}

pub(super) fn parse_usdt(raw: &str) -> Option<Amount> {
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
pub(super) fn parse_ratio(raw: &str) -> std::result::Result<Amount, String> {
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

/// Reads the chase the way the pages show it, as a price: `0.05` or `+0.05`. A percentage and
/// a number of cents are what it is easily taken for, so those are told what to send.
pub(super) fn parse_chase(raw: &str) -> std::result::Result<Amount, String> {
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
/// What `on`, `off` and the words that mean the same say. `None` for anything else.
pub(super) fn on_or_off(arg: &str) -> Option<bool> {
    match arg.trim().to_ascii_lowercase().as_str() {
        "on" | "1" | "true" | "open" | "开" | "开启" => Some(true),
        "off" | "0" | "false" | "close" | "关" | "关闭" => Some(false),
        _ => None,
    }
}
