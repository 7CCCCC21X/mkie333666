//! The settings a card can change, one entry each: what it is called, how a person writes and
//! reads its value, which values have a button, and where it is kept. The rules of a single
//! wallet, the limits for everybody and the schedule of the watching are listed here alike.
use super::*;
use crate::{
    risk::{CopyMode, SizingMode, WalletRule},
    tier::TierConfig,
};

/// A value of a setting.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Val {
    Amount(Amount),
    Count(u64),
    On(bool),
    Sizing(SizingMode),
    Copy(CopyMode),
}
impl Val {
    fn amount(self) -> Amount {
        match self {
            Self::Amount(a) => a,
            _ => ZERO,
        }
    }
    fn count(self) -> u64 {
        match self {
            Self::Count(n) => n,
            _ => 0,
        }
    }
    fn small(self) -> u32 {
        u32::try_from(self.count()).unwrap_or(u32::MAX)
    }
    pub(super) fn on(self) -> bool {
        self == Self::On(true)
    }
    fn is_zero(self) -> bool {
        matches!(self, Self::Amount(ZERO) | Self::Count(0))
    }
}
/// How a value is written.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Kind {
    /// USDT.
    Cash,
    /// A price of a share, or a step of it: 0 to 1.
    Price,
    /// A percentage.
    Share,
    /// A whole number, with what it counts.
    Count(&'static str),
    Switch,
    Sizing,
    Copy,
}
impl Kind {
    /// Reads what a person typed or a button carries. The error is meant for that person.
    pub(super) fn read(self, text: &str) -> std::result::Result<Val, String> {
        let s = text.trim();
        match self {
            Self::Cash => parse_usdt(s)
                .map(Val::Amount)
                .ok_or_else(|| format!("金额格式不对：{}。请填数字，如 50", said(s))),
            Self::Price => {
                if s.ends_with(['%', '％']) {
                    return Err("这一项填价格，不填百分比，如 0.05".into());
                }
                let number = s.trim_start_matches(['+', '＋']).parse::<Amount>();
                match number {
                    Ok(v) if v <= ONE => Ok(Val::Amount(v)),
                    Ok(_) => Err("价格在 0 到 1 之间，如 0.05".into()),
                    Err(_) => Err(format!("价格格式不对：{}。请填数字，如 0.05", said(s))),
                }
            }
            Self::Share => parse_ratio(s).map(Val::Amount),
            Self::Count(unit) => {
                let digits = s.strip_suffix(unit).unwrap_or(s).trim();
                digits
                    .parse::<u32>()
                    .map(|n| Val::Count(u64::from(n)))
                    .map_err(|_| format!("格式不对：{}。请填整数，单位是{unit}", said(s)))
            }
            Self::Switch => on_or_off(s)
                .map(Val::On)
                .ok_or_else(|| "请回复 开 或 关".to_owned()),
            Self::Sizing => SizingMode::parse(s)
                .map(Val::Sizing)
                .ok_or_else(|| "没有这种下单方式".to_owned()),
            Self::Copy => CopyMode::parse(s)
                .map(Val::Copy)
                .ok_or_else(|| "没有这种跟单模式".to_owned()),
        }
    }
    /// The value as the card shows it.
    pub(super) fn show(self, v: Val) -> String {
        match (self, v) {
            (Self::Price, Val::Amount(a)) => a.to_string(),
            (Self::Share, Val::Amount(a)) => risk::format_pct(a),
            (_, Val::Amount(a)) => format!("{} U", short(a)),
            (Self::Count(unit), Val::Count(n)) => format!("{n} {unit}"),
            (_, Val::Count(n)) => n.to_string(),
            (_, Val::On(on)) => if on { "开" } else { "关" }.to_owned(),
            (_, Val::Sizing(m)) => sizing_word(m).to_owned(),
            (_, Val::Copy(m)) => copy_word(m).to_owned(),
        }
    }
    /// How a person is asked to write it.
    pub(super) fn example(self) -> &'static str {
        match self {
            Self::Cash => "金额，单位 U，如 50",
            Self::Price => "价格，0 到 1 之间，如 0.05",
            Self::Share => "百分比，要带 %，如 2.5%",
            Self::Count(_) => "整数",
            _ => "开 或 关",
        }
    }
}
/// What was typed, short enough to be told back.
fn said(s: &str) -> String {
    crate::units::clip(s, 20)
}
/// The ways to size an order, in words that fit on a button.
pub(super) fn sizing_word(m: SizingMode) -> &'static str {
    match m {
        SizingMode::TargetNetPosition => "净持仓",
        SizingMode::TargetCash => "金额",
        SizingMode::TargetShares => "份额",
        SizingMode::Balance => "余额",
    }
}

/// The same for how several accounts go together in one market.
pub(super) fn copy_word(m: CopyMode) -> &'static str {
    match m {
        CopyMode::SingleLeader => "单地址优先",
        CopyMode::Independent => "多地址独立",
        CopyMode::Quorum => "同向确认",
    }
}

/// One setting of a `T`.
pub(super) struct Field<T: 'static> {
    /// Names it in the code of a button.
    pub(super) code: &'static str,
    pub(super) name: &'static str,
    pub(super) kind: Kind,
    /// The values that have a button, written as a person would write them.
    pub(super) quick: &'static [&'static str],
    /// What 0 is called where it stands for something else than nothing.
    pub(super) zero: &'static str,
    get: fn(&T, &Config) -> Option<Val>,
    set: fn(&mut T, Option<Val>),
    /// What it does, in a line.
    pub(super) about: &'static str,
}
impl<T> Field<T> {
    pub(super) fn get(&self, of: &T, cfg: &Config) -> Option<Val> {
        (self.get)(of, cfg)
    }
    /// What `text` stands for. The error is meant for the person who wrote it.
    fn value(&self, text: &str) -> std::result::Result<Val, String> {
        // A word that says “off” is the 0 of a setting that can be switched off by it.
        if !self.zero.is_empty() && on_or_off(text) == Some(false) {
            return Ok(match self.kind {
                Kind::Count(_) => Val::Count(0),
                _ => Val::Amount(ZERO),
            });
        }
        self.kind.read(text)
    }
    /// The same where it can be one of its values at all.
    pub(super) fn read(&self, text: &str) -> Option<Val> {
        self.value(text).ok()
    }
    /// Sets it to what `text` says. None takes the value of a single wallet away again.
    pub(super) fn set(&self, of: &mut T, text: Option<&str>) -> std::result::Result<(), String> {
        let value = text.map(|text| self.value(text)).transpose()?;
        (self.set)(of, value);
        Ok(())
    }
    pub(super) fn show(&self, v: Val) -> String {
        if v.is_zero() && !self.zero.is_empty() {
            return self.zero.to_owned();
        }
        self.kind.show(v)
    }
    /// What is set, for a `T` that always has a value.
    pub(super) fn shown(&self, of: &T, cfg: &Config) -> String {
        self.get(of, cfg).map_or_else(String::new, |v| self.show(v))
    }
}
pub(super) fn field<'a, T>(all: &'a [Field<T>], code: &str) -> Option<&'a Field<T>> {
    all.iter().find(|f| f.code == code)
}

fn amount(v: Option<Amount>) -> Option<Val> {
    v.map(Val::Amount)
}
fn count(v: Option<u32>) -> Option<Val> {
    v.map(|n| Val::Count(u64::from(n)))
}

/// What a single wallet can have of its own. Without a value of its own the one for
/// everybody holds.
pub(super) const RULES: [Field<WalletRule>; 21] = [
    Field {
        code: "ra",
        name: "跟单比例",
        kind: Kind::Share,
        quick: &["1%", "2%", "3%", "5%", "10%"],
        zero: "",
        get: |r, _| amount(r.ratio),
        set: |r, v| {
            r.ratio = v.map(Val::amount);
            // A wallet has a ratio or a fixed amount, never both.
            r.fixed = None;
        },
        about: "只用在这个账号上的跟单比例",
    },
    Field {
        code: "fx",
        name: "固定金额",
        kind: Kind::Cash,
        quick: &["5", "10", "20", "50"],
        zero: "",
        get: |r, _| amount(r.fixed),
        set: |r, v| {
            r.fixed = v.map(Val::amount);
            if r.fixed.is_some() {
                r.ratio = None;
                if r.sizing_mode == Some(SizingMode::TargetNetPosition) {
                    r.sizing_mode = None;
                }
            }
        },
        about: "每单固定花这么多，和比例二选一",
    },
    Field {
        code: "md",
        name: "下单方式",
        kind: Kind::Sizing,
        quick: &["net", "cash", "shares", "balance"],
        zero: "",
        get: |r, _| r.sizing_mode.map(Val::Sizing),
        set: |r, v| {
            r.sizing_mode = match v {
                Some(Val::Sizing(m)) => Some(m),
                _ => None,
            };
            if r.sizing_mode == Some(SizingMode::TargetNetPosition) {
                r.fixed = None;
            }
        },
        about: "比例按什么算：净持仓（跟到对方持仓的几成）、金额（对方每次买入额的几成）、份额（对方每次买入份数的几成）、余额（自己可用余额的几成）",
    },
    Field {
        code: "mo",
        name: "单笔上限",
        kind: Kind::Cash,
        quick: &["20", "50", "100"],
        zero: "",
        get: |r, _| amount(r.max_order),
        set: |r, v| r.max_order = v.map(Val::amount),
        about: "跟它的每一单最多花多少",
    },
    Field {
        code: "ch",
        name: "追价",
        kind: Kind::Price,
        quick: &["0.01", "0.02", "0.05"],
        zero: "不追价",
        get: |r, _| amount(r.chase),
        set: |r, v| r.chase = v.map(Val::amount),
        about: "最多比对方均价贵多少",
    },
    Field {
        code: "mm",
        name: "单场上限",
        kind: Kind::Cash,
        quick: &["50", "100", "200", "500"],
        zero: "",
        get: |r, _| amount(r.max_market),
        set: |r, v| r.max_market = v.map(Val::amount),
        about: "跟它在同一场里总共最多买多少",
    },
    Field {
        code: "mp",
        name: "最高买价",
        kind: Kind::Price,
        quick: &["0.6", "0.7", "0.8", "0.9"],
        zero: "",
        get: |r, _| amount(r.max_price),
        set: |r, v| r.max_price = v.map(Val::amount),
        about: "一份贵过这个价就不买",
    },
    Field {
        code: "cp",
        name: "相对追价上限",
        kind: Kind::Share,
        quick: &["5%", "10%", "20%"],
        zero: "",
        get: |r, _| amount(r.max_chase_pct),
        set: |r, v| r.max_chase_pct = v.map(Val::amount),
        about: "最多比对方均价贵百分之几，和追价取更紧的一个",
    },
    Field {
        code: "bp",
        name: "余额占比上限",
        kind: Kind::Share,
        quick: &["5%", "10%", "20%"],
        zero: "",
        get: |r, _| amount(r.max_balance_pct),
        set: |r, v| r.max_balance_pct = v.map(Val::amount),
        about: "每一单最多用可用余额的几成",
    },
    Field {
        code: "oc",
        name: "最大持仓成本",
        kind: Kind::Cash,
        quick: &["50", "100", "200", "500"],
        zero: "",
        get: |r, _| amount(r.max_open_cost),
        set: |r, v| r.max_open_cost = v.map(Val::amount),
        about: "跟它买的、还没结算的持仓总共最多花多少",
    },
    Field {
        code: "dl",
        name: "日亏上限",
        kind: Kind::Cash,
        quick: &["20", "50", "100"],
        zero: "",
        get: |r, _| amount(r.daily_loss),
        set: |r, v| r.daily_loss = v.map(Val::amount),
        about: "今天跟它亏到这么多就不再开新仓",
    },
    Field {
        code: "ls",
        name: "连亏停跟",
        kind: Kind::Count("期"),
        quick: &["关", "3", "5", "10"],
        zero: "关",
        get: |r, _| count(r.loss_streak),
        set: |r, v| r.loss_streak = v.map(Val::small),
        about: "连着亏这么多期就先停跟一段时间",
    },
    Field {
        code: "cd",
        name: "冷却时间",
        kind: Kind::Count("分钟"),
        quick: &["30", "60", "120"],
        zero: "",
        get: |r, _| count(r.cooldown_mins),
        set: |r, v| r.cooldown_mins = v.map(Val::small),
        about: "连亏停跟之后停多久",
    },
    Field {
        code: "fs",
        name: "跟随卖出",
        kind: Kind::Switch,
        quick: &["开", "关"],
        zero: "",
        get: |r, _| r.follow_sell.map(Val::On),
        set: |r, v| r.follow_sell = v.map(Val::on),
        about: "对方卖出时是否跟着卖，关掉就持有到结算",
    },
    Field {
        code: "rv",
        name: "允许反手",
        kind: Kind::Switch,
        quick: &["开", "关"],
        zero: "",
        get: |r, _| r.allow_reversal.map(Val::On),
        set: |r, v| r.allow_reversal = v.map(Val::on),
        about: "对方在同一场里改买另一边时是否跟",
    },
    Field {
        code: "ad",
        name: "加仓次数",
        kind: Kind::Count("次"),
        quick: &["0", "2", "5"],
        zero: "不加仓",
        get: |r, _| count(r.max_adds),
        set: |r, v| r.max_adds = v.map(Val::small),
        about: "同一场同方向最多再加几次",
    },
    Field {
        code: "ao",
        name: "单次加仓上限",
        kind: Kind::Cash,
        quick: &["10", "20", "50"],
        zero: "",
        get: |r, _| amount(r.add_max_order),
        set: |r, v| r.add_max_order = v.map(Val::amount),
        about: "每次加仓最多花多少",
    },
    Field {
        code: "ai",
        name: "加仓间隔",
        kind: Kind::Count("毫秒"),
        quick: &["1000", "3000", "10000"],
        zero: "不限",
        get: |r, _| count(r.add_min_interval_ms),
        set: |r, v| r.add_min_interval_ms = v.map(Val::small),
        about: "两次加仓至少隔多久",
    },
    Field {
        code: "cu",
        name: "漏单补齐",
        kind: Kind::Switch,
        quick: &["开", "关"],
        zero: "",
        get: |r, _| r.catchup_enabled.map(Val::On),
        set: |r, v| r.catchup_enabled = v.map(Val::on),
        about: "对方下次买入时，是否把前面漏掉的一起补上",
    },
    Field {
        code: "sa",
        name: "小额累计",
        kind: Kind::Switch,
        quick: &["开", "关"],
        zero: "",
        get: |r, _| r.small_fill_accumulate.map(Val::On),
        set: |r, v| r.small_fill_accumulate = v.map(Val::on),
        about: "对方的零碎买入是否攒到够一单再跟",
    },
    Field {
        code: PREDICT_ONLY,
        name: "买入合并等待",
        kind: Kind::Count("毫秒"),
        quick: &["0", "10", "30"],
        zero: "不等",
        get: |r, _| count(r.buy_quiet_ms),
        set: |r, v| r.buy_quiet_ms = v.map(Val::small),
        about: "收到它的一笔买入后，再等多久看有没有紧跟着的下一笔，好合成一单。不等会快一点，但它分几笔买的会拆开跟。发 /race 看它有多少是一笔买完的",
    },
];
/// The setting that says nothing for an account of Polymarket.
pub(super) const PREDICT_ONLY: &str = "bq";
/// Those on the first page of the card of an account. The others have a page of their own.
pub(super) const FIRST: [&str; 5] = ["ra", "fx", "md", "mo", "ch"];

/// What holds for a wallet that has no value of its own, in words.
pub(super) fn for_all(f: &Field<WalletRule>, r: &Risk, cfg: &Config) -> String {
    let none = || "不限".to_owned();
    let off = |on: bool| if on { "开" } else { "关" }.to_owned();
    let share = |a: Amount| {
        if a > ZERO {
            risk::format_pct(a)
        } else {
            none()
        }
    };
    match f.code {
        "ra" => match r.ratio > ZERO {
            true => risk::format_pct(r.ratio),
            false => "没设比例".to_owned(),
        },
        "fx" => match r.ratio > ZERO {
            true => "按比例".to_owned(),
            false => format!("{} U", short(r.fixed.min(r.max_order))),
        },
        "md" => match r.ratio > ZERO {
            true => sizing_word(r.sizing_mode).to_owned(),
            false => "固定金额".to_owned(),
        },
        "mo" => format!("{} U", short(r.max_order)),
        "ch" => r.fixed_chase(cfg).to_string(),
        "mm" => format!("{} U", short(r.max_market)),
        "mp" => r.effective_max_price(cfg).to_string(),
        "cp" => share(r.max_chase_pct),
        "bp" => share(r.max_balance_pct),
        "oc" => none(),
        "dl" => format!("全部账号共 {} U", short(r.loss)),
        "ls" => match r.wallet_loss_streak {
            0 => "关".to_owned(),
            n => format!("{n} 期"),
        },
        "cd" => format!("{} 分钟", cooldown(r)),
        "fs" => off(true),
        "rv" => off(cfg.reversals > 0),
        "ad" => match r.add_limit(None) {
            risk::AddLimit::Disabled => "不加仓".to_owned(),
            risk::AddLimit::Max(n) => format!("{n} 次"),
            risk::AddLimit::Unlimited => "不限次数".to_owned(),
        },
        "ao" => match r.add_max_order > ZERO {
            true => format!("{} U", short(r.add_max_order)),
            false => "同单笔上限".to_owned(),
        },
        "ai" => match r.add_min_interval_ms {
            0 => none(),
            n => format!("{n} 毫秒"),
        },
        "cu" => off(r.catchup_enabled),
        "sa" => off(r.small_fill_accumulate),
        PREDICT_ONLY => format!("{} 毫秒", cfg.buy_quiet()),
        _ => String::new(),
    }
}
/// The minutes a wallet rests after its losses in a row, where it has no number of its own.
fn cooldown(r: &Risk) -> u32 {
    match r.wallet_cooldown_mins {
        0 => risk::DEFAULT_COOLDOWN_MINS,
        n => n,
    }
}

/// The switches for everybody that say how an entry is made.
pub(super) const SWITCHES: [Field<Risk>; 12] = [
    Field {
        code: "in",
        name: "即时跟单",
        kind: Kind::Switch,
        quick: &[],
        zero: "",
        get: |r, _| Some(Val::On(r.instant_follow)),
        set: |r, v| r.instant_follow = v.is_some_and(Val::on),
        about: "一有主动买入就跟，不等触发门槛",
    },
    Field {
        code: "cu",
        name: "漏单补齐",
        kind: Kind::Switch,
        quick: &[],
        zero: "",
        get: |r, _| Some(Val::On(r.catchup_enabled)),
        set: |r, v| {
            r.catchup_enabled = v.is_some_and(Val::on);
            if r.catchup_enabled && r.catchup_max_age_ms == 0 {
                r.catchup_max_age_ms = crate::net_pos::DEFAULT_CATCHUP_MAX_AGE_MS;
            }
        },
        about: "对方下次买入时，把有效期内漏掉的一起补上（净持仓比例）",
    },
    Field {
        code: "cc",
        name: "补齐按当前价",
        kind: Kind::Switch,
        quick: &[],
        zero: "",
        get: |r, _| Some(Val::On(r.catchup_use_current_limit)),
        set: |r, v| r.catchup_use_current_limit = v.is_some_and(Val::on),
        about: "补齐时不再卡在漏掉那笔的老限价，仍受追价和最高买价限制",
    },
    Field {
        code: "as",
        name: "确认后自动补单",
        kind: Kind::Switch,
        quick: &[],
        zero: "",
        get: |r, _| Some(Val::On(r.auto_sync_in_flight)),
        set: |r, v| r.auto_sync_in_flight = v.is_some_and(Val::on),
        about: "上一单确认后，补上等确认时对方加的仓",
    },
    Field {
        code: "mk",
        name: "跟被动挂单",
        kind: Kind::Switch,
        quick: &[],
        zero: "",
        get: |r, _| Some(Val::On(r.follow_maker_buys)),
        set: |r, v| r.follow_maker_buys = v.is_some_and(Val::on),
        about: "对方挂的买单被别人吃掉也算买入",
    },
    Field {
        code: "ic",
        name: "买单部分成交",
        kind: Kind::Switch,
        quick: &[],
        zero: "",
        get: |r, _| Some(Val::On(r.ioc_buys)),
        set: |r, v| r.ioc_buys = v.is_some_and(Val::on),
        about: "实盘买单能成交多少算多少，不再整单作废",
    },
    Field {
        code: "fi",
        name: "确认加快",
        kind: Kind::Switch,
        quick: &[],
        zero: "",
        get: |r, _| Some(Val::On(r.final_sooner)),
        set: |r, v| r.final_sooner = v.is_some_and(Val::on),
        about: "自己订单的结果按链上最终确认算，通常早 1 个区块",
    },
    Field {
        code: "tf",
        name: "精确跳档还原",
        kind: Kind::Switch,
        quick: &[],
        zero: "",
        get: |r, _| Some(Val::On(r.exact_tick_recovery)),
        set: |r, v| r.exact_tick_recovery = v.is_some_and(Val::on),
        about: "只还原能证明是取整造成的那一点价差",
    },
    Field {
        code: "ds",
        name: "盘口不足缩量",
        kind: Kind::Switch,
        quick: &[],
        zero: "",
        get: |r, _| Some(Val::On(r.dynamic_shrink)),
        set: |r, v| r.dynamic_shrink = v.is_some_and(Val::on),
        about: "限价内的卖盘不够时，少买一点而不是不买",
    },
    Field {
        code: "rq",
        name: "限价等待重报",
        kind: Kind::Switch,
        quick: &[],
        zero: "",
        get: |r, _| Some(Val::On(r.requote_on_zero_fill)),
        set: |r, v| r.requote_on_zero_fill = v.is_some_and(Val::on),
        about: "一份没买到时重报一次；实盘只记录、不重发",
    },
    Field {
        code: "aw",
        name: "提前看",
        kind: Kind::Switch,
        quick: &[],
        zero: "",
        get: |r, _| Some(Val::On(r.ahead_watch)),
        set: |r, v| {
            r.ahead_watch = v.is_some_and(Val::on);
            // The buying needs the watch.
            r.ahead_buys &= r.ahead_watch;
        },
        about: "记下对方的成交能比上链早多久看到，只记录不下单",
    },
    Field {
        code: "ab",
        name: "提前下单",
        kind: Kind::Switch,
        quick: &[],
        zero: "",
        get: |r, _| Some(Val::On(r.ahead_buys)),
        set: |r, v| {
            r.ahead_buys = v.is_some_and(Val::on);
            r.ahead_watch |= r.ahead_buys;
        },
        about: "对方的买入还没上链就跟着下单",
    },
];
/// The two of them that are on the page of what is done ahead of the chain.
pub(super) const AHEAD: [&str; 2] = ["aw", "ab"];

fn cents(v: Amount) -> Option<Val> {
    Some(Val::Amount(v))
}
fn number(v: u32) -> Option<Val> {
    Some(Val::Count(u64::from(v)))
}
fn paid(v: Option<Val>) -> Amount {
    v.map_or(ZERO, Val::amount)
}
fn whole(v: Option<Val>) -> u32 {
    v.map_or(0, Val::small)
}

/// The limits for everybody, and how an order is sized.
pub(super) const LIMITS: [Field<Risk>; 17] = [
    Field {
        code: "cm",
        name: "跟单模式",
        kind: Kind::Copy,
        quick: &["single", "independent", "quorum"],
        zero: "",
        get: |r, _| Some(Val::Copy(r.copy_mode)),
        set: |r, v| {
            let Some(Val::Copy(mode)) = v else {
                return;
            };
            r.copy_mode = mode;
            r.confirmations = match mode {
                CopyMode::SingleLeader => Some(1),
                CopyMode::Independent => None,
                CopyMode::Quorum => Some(r.confirmations.unwrap_or(2).max(2)),
            };
        },
        about: "单地址：同一场只跟先到的；独立：每个账号各买各卖；同向确认：几个账号买同一边才跟",
    },
    Field {
        code: "qn",
        name: "同向确认个数",
        kind: Kind::Count("个"),
        quick: &["2", "3", "4"],
        zero: "",
        get: |r, cfg| Some(Val::Count(r.effective_confirmations(cfg) as u64)),
        set: |r, v| r.confirmations = Some(whole(v) as usize),
        about: "至少几个账号买同一边才跟",
    },
    Field {
        code: "md",
        name: "下单方式",
        kind: Kind::Sizing,
        quick: &["net", "cash", "shares", "balance"],
        zero: "",
        get: |r, _| Some(Val::Sizing(r.sizing_mode)),
        set: |r, v| {
            if let Some(Val::Sizing(mode)) = v {
                r.sizing_mode = mode;
            }
        },
        about: "比例按什么算：净持仓（跟到对方持仓的几成）、金额（对方每次买入额的几成）、份额（对方每次买入份数的几成）、余额（自己可用余额的几成）",
    },
    Field {
        code: "ra",
        name: "跟单比例",
        kind: Kind::Share,
        quick: &["1%", "2%", "3%", "5%", "10%"],
        zero: "没设，按固定金额",
        get: |r, _| cents(r.ratio),
        set: |r, v| {
            r.ratio = paid(v);
            by_fixed_amount(r);
        },
        about: "没有单独比例的账号都按它跟",
    },
    Field {
        code: "fx",
        name: "固定金额",
        kind: Kind::Cash,
        quick: &["5", "10", "20", "50"],
        zero: "",
        get: |r, _| cents(r.fixed),
        set: |r, v| {
            r.fixed = paid(v);
            r.ratio = ZERO;
            by_fixed_amount(r);
        },
        about: "每单固定花这么多。选了它，就不再按比例跟",
    },
    Field {
        code: "mo",
        name: "单笔上限",
        kind: Kind::Cash,
        quick: &["20", "50", "100", "200"],
        zero: "",
        get: |r, _| cents(r.max_order),
        set: |r, v| r.max_order = paid(v),
        about: "每一单最多花多少",
    },
    Field {
        code: "mm",
        name: "单场上限",
        kind: Kind::Cash,
        quick: &["100", "200", "500", "1000"],
        zero: "",
        get: |r, _| cents(r.max_market),
        set: |r, v| r.max_market = paid(v),
        about: "同一场里总共最多买多少",
    },
    Field {
        code: "mn",
        name: "同时持仓市场",
        kind: Kind::Count("个"),
        quick: &["1", "2", "3", "5"],
        zero: "",
        get: |r, _| Some(Val::Count(r.max_markets as u64)),
        set: |r, v| r.max_markets = whole(v) as usize,
        about: "同时最多在几场里有持仓",
    },
    Field {
        code: "mp",
        name: "最高买价",
        kind: Kind::Price,
        quick: &["0.7", "0.8", "0.85", "0.9"],
        zero: "",
        get: |r, cfg| cents(r.effective_max_price(cfg)),
        set: |r, v| r.max_price = Some(paid(v)),
        about: "一份贵过这个价就不买",
    },
    Field {
        code: "ch",
        name: "固定追价",
        kind: Kind::Price,
        quick: &["0", "0.01", "0.02", "0.05"],
        zero: "不追价",
        get: |r, cfg| cents(r.fixed_chase(cfg)),
        set: |r, v| r.chase = Some(paid(v)),
        about: "最多比对方均价贵多少",
    },
    Field {
        code: "cp",
        name: "相对追价上限",
        kind: Kind::Share,
        quick: &["关", "5%", "10%", "20%"],
        zero: "关",
        get: |r, _| cents(r.max_chase_pct),
        set: |r, v| r.max_chase_pct = paid(v),
        about: "最多比对方均价贵百分之几，和固定追价取更紧的一个",
    },
    Field {
        code: "lo",
        name: "今日亏损上限",
        kind: Kind::Cash,
        quick: &["50", "100", "200", "500"],
        zero: "",
        get: |r, _| cents(r.loss),
        set: |r, v| r.loss = paid(v),
        about: "今天亏的、持仓成本和下一单加起来不超过它",
    },
    Field {
        code: "tl",
        name: "累计总止损",
        kind: Kind::Cash,
        quick: &["关", "100", "200", "500"],
        zero: "关",
        get: |r, _| cents(r.total_loss),
        set: |r, v| r.total_loss = paid(v),
        about: "从设上那天起累计亏到它，就自动暂停开仓",
    },
    Field {
        code: "tr",
        name: "触发门槛",
        kind: Kind::Cash,
        quick: &["100", "200", "500"],
        zero: "",
        get: |r, cfg| cents(r.effective_trigger(cfg)),
        set: |r, v| r.trigger = Some(paid(v)),
        about: "即时跟单关着时，对方在触发窗口里买满这么多才跟",
    },
    Field {
        code: "wi",
        name: "触发窗口",
        kind: Kind::Count("秒"),
        quick: &["1", "3", "5", "10"],
        zero: "",
        get: |r, cfg| {
            let secs = r.effective_window_ms(cfg) / 1000;
            Some(Val::Count(u64::try_from(secs).unwrap_or(0)))
        },
        set: |r, v| r.window_ms = Some(i64::from(whole(v)) * 1000),
        about: "触发门槛算多长时间里的买入",
    },
    Field {
        code: "gl",
        name: "连亏停开",
        kind: Kind::Count("期"),
        quick: &["关", "3", "5", "10"],
        zero: "关",
        get: |r, _| number(r.max_loss_streak),
        set: |r, v| r.max_loss_streak = whole(v),
        about: "全部账号连着亏这么多期就暂停开仓",
    },
    Field {
        code: "wl",
        name: "单钱包连亏停跟",
        kind: Kind::Count("期"),
        quick: &["关", "3", "5", "10"],
        zero: "关",
        get: |r, _| number(r.wallet_loss_streak),
        set: |r, v| r.wallet_loss_streak = whole(v),
        about: "跟某个账号连着亏这么多期，就先停跟它",
    },
];
/// Without a ratio there is nothing to take of a net position, and the amount is the same
/// for every order.
fn by_fixed_amount(r: &mut Risk) {
    if r.ratio == ZERO && r.sizing_mode == SizingMode::TargetNetPosition {
        r.sizing_mode = SizingMode::TargetCash;
    }
}
/// The capital. A live ledger spends from the wallet and has none.
pub(super) const PAPER_ONLY: &str = "cx";
/// The less used of them, on a page behind the limits.
pub(super) const FINER: [Field<Risk>; 20] = [
    Field {
        code: PAPER_ONLY,
        name: "策略本金",
        kind: Kind::Cash,
        quick: &["100", "500", "1000", "5000"],
        zero: "",
        get: |r, _| cents(r.capital),
        set: |r, v| r.capital = paid(v),
        about: "模拟盘有多少钱可以用",
    },
    Field {
        code: "wc",
        name: "冷却时间",
        kind: Kind::Count("分钟"),
        quick: &["30", "60", "120"],
        zero: "",
        get: |r, _| number(cooldown(r)),
        set: |r, v| r.wallet_cooldown_mins = whole(v),
        about: "单钱包连亏停跟之后停多久",
    },
    Field {
        code: "bp",
        name: "余额占比上限",
        kind: Kind::Share,
        quick: &["关", "5%", "10%", "20%"],
        zero: "关",
        get: |r, _| cents(r.max_balance_pct),
        set: |r, v| r.max_balance_pct = paid(v),
        about: "每一单最多用可用余额的几成",
    },
    Field {
        code: "ca",
        name: "净持仓连续加仓",
        kind: Kind::Switch,
        quick: &["开", "关"],
        zero: "",
        get: |r, _| Some(Val::On(r.net_continuous_add)),
        set: |r, v| r.net_continuous_add = v.is_some_and(Val::on),
        about: "按净持仓比例跟时，对方加仓是否跟着加",
    },
    Field {
        code: "ad",
        name: "同向加仓次数",
        kind: Kind::Count("次"),
        quick: &["0", "2", "5", "10"],
        zero: "0（净持仓跟单时不限次数，其他方式不加仓）",
        get: |r, _| number(r.max_adds),
        set: |r, v| r.max_adds = whole(v),
        about: "同一场同方向最多再加几次",
    },
    Field {
        code: "ao",
        name: "加仓单笔上限",
        kind: Kind::Cash,
        quick: &["关", "20", "50", "100"],
        zero: "同单笔上限",
        get: |r, _| cents(r.add_max_order),
        set: |r, v| r.add_max_order = paid(v),
        about: "每次加仓最多花多少",
    },
    Field {
        code: "ai",
        name: "加仓最小间隔",
        kind: Kind::Count("毫秒"),
        quick: &["关", "1000", "3000", "10000"],
        zero: "不限",
        get: |r, _| number(r.add_min_interval_ms),
        set: |r, v| r.add_min_interval_ms = whole(v),
        about: "两次加仓至少隔多久",
    },
    Field {
        code: "nr",
        name: "不拉高均价",
        kind: Kind::Switch,
        quick: &["开", "关"],
        zero: "",
        get: |r, _| Some(Val::On(r.add_no_raise_avg_cost)),
        set: |r, v| r.add_no_raise_avg_cost = v.is_some_and(Val::on),
        about: "开着时，比持仓均价贵就不加仓",
    },
    Field {
        code: "ac",
        name: "收盘前停止加仓",
        kind: Kind::Count("毫秒"),
        quick: &["关", "30000", "60000"],
        zero: "同开仓收盘线",
        get: |r, _| number(r.add_cutoff_ms),
        set: |r, v| r.add_cutoff_ms = whole(v),
        about: "离收盘多久就不再加仓",
    },
    Field {
        code: "pr",
        name: "盘前开仓",
        kind: Kind::Switch,
        quick: &["开", "关"],
        zero: "",
        get: |r, _| Some(Val::On(r.allow_pre_round)),
        set: |r, v| r.allow_pre_round = v.is_some_and(Val::on),
        about: "这一场还没开始时是否跟买",
    },
    Field {
        code: "pw",
        name: "盘前窗口",
        kind: Kind::Count("秒"),
        quick: &["关", "60", "300", "600"],
        zero: "不限",
        get: |r, _| number(r.pre_round_secs),
        set: |r, v| r.pre_round_secs = whole(v),
        about: "最早离开始多久可以买",
    },
    Field {
        code: "po",
        name: "盘前单笔上限",
        kind: Kind::Cash,
        quick: &["关", "10", "20", "50"],
        zero: "同单笔上限",
        get: |r, _| cents(r.pre_round_max_order),
        set: |r, v| r.pre_round_max_order = paid(v),
        about: "这一场开始前每一单最多花多少",
    },
    Field {
        code: "pa",
        name: "盘前加仓",
        kind: Kind::Switch,
        quick: &["开", "关"],
        zero: "",
        get: |r, _| Some(Val::On(r.pre_round_allow_add)),
        set: |r, v| r.pre_round_allow_add = v.is_some_and(Val::on),
        about: "这一场开始前是否加仓",
    },
    Field {
        code: "ct",
        name: "补齐有效期",
        kind: Kind::Count("秒"),
        quick: &["15", "30", "60"],
        zero: "",
        get: |r, _| number(crate::net_pos::effective_catchup_age_ms(r) / 1000),
        set: |r, v| r.catchup_max_age_ms = whole(v).saturating_mul(1000),
        about: "漏掉的买入多久之内还能补",
    },
    Field {
        code: "co",
        name: "补齐单次上限",
        kind: Kind::Cash,
        quick: &["关", "10", "20", "50"],
        zero: "同单笔上限",
        get: |r, _| cents(r.catchup_max_order),
        set: |r, v| r.catchup_max_order = paid(v),
        about: "每次补齐最多花多少",
    },
    Field {
        code: "sa",
        name: "小额累计",
        kind: Kind::Switch,
        quick: &["开", "关"],
        zero: "",
        get: |r, _| Some(Val::On(r.small_fill_accumulate)),
        set: |r, v| r.small_fill_accumulate = v.is_some_and(Val::on),
        about: "对方的零碎买入攒到够一单再跟（净持仓比例）",
    },
    Field {
        code: "mf",
        name: "缩量最低比例",
        kind: Kind::Share,
        quick: &["40%", "60%", "80%", "95%"],
        zero: "",
        get: |r, _| cents(r.effective_min_fill_ratio()),
        set: |r, v| r.min_fill_ratio = paid(v),
        about: "盘口不足缩量开着时，至少凑齐计划的几成才买",
    },
    Field {
        code: "lw",
        name: "限价回落等待",
        kind: Kind::Count("毫秒"),
        quick: &["关", "250", "500", "1000"],
        zero: "关",
        get: |r, _| number(r.limit_wait_ms),
        set: |r, v| r.limit_wait_ms = whole(v),
        about: "盘口比限价贵时，最多等多久看它回落",
    },
    Field {
        code: "tk",
        name: "允许手动接管",
        kind: Kind::Switch,
        quick: &["开", "关"],
        zero: "",
        get: |r, _| Some(Val::On(r.allow_manual_takeover)),
        set: |r, v| r.allow_manual_takeover = v.is_some_and(Val::on),
        about: "开着时，/tracking 里等待新轮的持仓可以手动接管",
    },
    Field {
        code: "dv",
        name: "偏离提醒",
        kind: Kind::Share,
        quick: &["关", "10%", "20%", "50%"],
        zero: "关",
        get: |r, _| {
            cents(Amount(
                u128::from(r.net_deviation_alert_bps) * (ONE.0 / 10_000),
            ))
        },
        set: |r, v| {
            let bps = paid(v).0 / (ONE.0 / 10_000);
            r.net_deviation_alert_bps = u32::try_from(bps).unwrap_or(u32::MAX);
        },
        about: "我们的持仓和该有的差这么多就提醒",
    },
];

/// How often the accounts are looked at that have been quiet for long.
pub(super) const TIERS: [Field<TierConfig>; 9] = [
    Field {
        code: "en",
        name: "智能降频",
        kind: Kind::Switch,
        quick: &[],
        zero: "",
        get: |t, _| Some(Val::On(t.enabled)),
        set: |t, v| t.enabled = v.is_some_and(Val::on),
        about: "没余额又没动静的账号少查几次；关掉就全部完整监控",
    },
    Field {
        code: "lh",
        name: "低频空闲",
        kind: Kind::Count("小时"),
        quick: &["6", "12", "24", "48"],
        zero: "",
        get: |t, _| number(t.low_idle_hours),
        set: |t, v| t.low_idle_hours = whole(v),
        about: "空闲多久转为低频",
    },
    Field {
        code: "dd",
        name: "休眠空闲",
        kind: Kind::Count("天"),
        quick: &["3", "7", "14", "30"],
        zero: "",
        get: |t, _| number(t.dormant_idle_days),
        set: |t, v| t.dormant_idle_days = whole(v),
        about: "只观察的账号空闲多久转为休眠",
    },
    Field {
        code: "np",
        name: "正常补查",
        kind: Kind::Count("秒"),
        quick: &["15", "30", "60", "120"],
        zero: "",
        get: |t, _| Some(Val::Count(t.normal_poll_secs)),
        set: |t, v| t.normal_poll_secs = u64::from(whole(v)),
        about: "正常账号多久补查一次成交",
    },
    Field {
        code: "lp",
        name: "低频补查",
        kind: Kind::Count("分钟"),
        quick: &["5", "10", "30", "60"],
        zero: "",
        get: |t, _| Some(Val::Count(t.low_poll_mins)),
        set: |t, v| t.low_poll_mins = u64::from(whole(v)),
        about: "低频账号多久补查一次成交",
    },
    Field {
        code: "dp",
        name: "休眠补查",
        kind: Kind::Count("小时"),
        quick: &["1", "6", "12", "24"],
        zero: "",
        get: |t, _| Some(Val::Count(t.dormant_poll_hours)),
        set: |t, v| t.dormant_poll_hours = u64::from(whole(v)),
        about: "休眠账号多久补查一次成交",
    },
    Field {
        code: "lb",
        name: "低频余额核对",
        kind: Kind::Count("分钟"),
        quick: &["5", "10", "30"],
        zero: "",
        get: |t, _| Some(Val::Count(t.low_balance_mins)),
        set: |t, v| t.low_balance_mins = u64::from(whole(v)),
        about: "低频账号多久核对一次余额",
    },
    Field {
        code: "db",
        name: "休眠余额核对",
        kind: Kind::Count("分钟"),
        quick: &["30", "60", "120"],
        zero: "",
        get: |t, _| Some(Val::Count(t.dormant_balance_mins)),
        set: |t, v| t.dormant_balance_mins = u64::from(whole(v)),
        about: "休眠账号多久核对一次余额",
    },
    Field {
        code: "sc",
        name: "后台并发",
        kind: Kind::Count("个"),
        quick: &["1", "2", "3", "4"],
        zero: "",
        get: |t, _| Some(Val::Count(t.signer_concurrency as u64)),
        set: |t, v| t.signer_concurrency = whole(v) as usize,
        about: "同时查几个账号",
    },
];
