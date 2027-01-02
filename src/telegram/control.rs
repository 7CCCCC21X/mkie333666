//! The card with the settings for everybody, on three pages: the switches, the money and its
//! limits, and what is done ahead of the chain together with how often quiet accounts are
//! looked at. Whatever is picked on any of them is saved at once, or not at all.
use super::*;
use crate::{risk::CopyMode, tier::TierConfig};
use serde::{Deserialize, Serialize};

/// The draft of everything that holds for all accounts.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct ControlCard {
    /// What was in force when the card was opened.
    base: Risk,
    next: Risk,
    base_auto: bool,
    auto: bool,
    base_tier: TierConfig,
    tier: TierConfig,
    /// The page to return to from the value of one setting.
    tab: String,
}
const TABS: [(&str, &str); 3] = [
    ("1", "🎛 执行开关"),
    ("2", "💰 资金与上限"),
    ("3", "⚡ 抢跑与监控"),
];
/// A setting of the card. The letter in front of its code says which table has it.
enum Which {
    Switch(&'static Field<Risk>),
    Limit(&'static Field<Risk>),
    Tier(&'static Field<TierConfig>),
}
static SWITCH_TABLE: [Field<Risk>; 12] = SWITCHES;
static LIMIT_TABLE: [Field<Risk>; 17] = LIMITS;
static FINER_TABLE: [Field<Risk>; 20] = FINER;
static TIER_TABLE: [Field<TierConfig>; 9] = TIERS;
fn which(code: &str) -> Option<Which> {
    let (table, code) = code.split_once('-')?;
    match table {
        "s" => field(&SWITCH_TABLE, code).map(Which::Switch),
        "l" => field(&LIMIT_TABLE, code).map(Which::Limit),
        "n" => field(&FINER_TABLE, code).map(Which::Limit),
        "t" => field(&TIER_TABLE, code).map(Which::Tier),
        _ => None,
    }
}
fn lamp(on: bool) -> &'static str {
    if on { "🟢" } else { "⚪" }
}

impl ControlCard {
    pub(super) fn open(desk: &Desk, tab: &str) -> Result<Self> {
        let base = Risk::load(desk.c, desk.cfg)?;
        let auto = follow::auto(desk.c)?;
        let tier = TierConfig::load(desk.c)?;
        Ok(Self {
            next: base.clone(),
            base,
            base_auto: auto,
            auto,
            base_tier: tier.clone(),
            tier,
            tab: tab.to_string(),
        })
    }
    /// The page to open again.
    pub(super) fn tab(&self) -> &str {
        &self.tab
    }
    pub(super) fn rebase(&mut self, desk: &Desk) -> Result<()> {
        let now = Self::open(desk, "1")?;
        self.next = merged(&self.base, &self.next, &now.base)?;
        self.tier = merged(&self.base_tier, &self.tier, &now.base_tier)?;
        if self.auto == self.base_auto {
            self.auto = now.base_auto;
        }
        (self.base, self.base_auto, self.base_tier) = (now.base, now.base_auto, now.base_tier);
        Ok(())
    }

    /// The limits before and after, as the ledger has them: what a save does not keep, such
    /// as the part of a switch that is off, is no change, whatever was picked for it.
    fn kept(&self, cfg: &Config) -> (Risk, Risk) {
        (self.base.as_stored(cfg), self.next.as_stored(cfg))
    }
    /// One line for everything the draft changes, old → new.
    fn changes(&self, desk: &Desk) -> Result<Vec<String>> {
        let cfg = desk.cfg;
        let mut lines = vec![];
        let (base, next) = self.kept(cfg);
        if !base.same_for(&next, cfg, desk.live()?) {
            for f in SWITCH_TABLE.iter().chain(&LIMIT_TABLE).chain(&FINER_TABLE) {
                let (old, new) = (f.shown(&base, cfg), f.shown(&next, cfg));
                // How many have to agree is only a question where they have to.
                let moot = f.code == "qn" && next.copy_mode != CopyMode::Quorum;
                if old != new && !moot {
                    lines.push(format!("{}：{old} → {new}", f.name));
                }
            }
        }
        if self.auto != self.base_auto {
            let word = |on: bool| if on { "开" } else { "关" };
            lines.push(format!(
                "新关联账号自动跟单：{} → {}",
                word(self.base_auto),
                word(self.auto)
            ));
        }
        for f in &TIER_TABLE {
            let (old, new) = (f.shown(&self.base_tier, cfg), f.shown(&self.tier, cfg));
            if old != new {
                lines.push(format!("{}：{old} → {new}", f.name));
            }
        }
        Ok(lines)
    }
    /// What to know before it is saved.
    fn notes(&self, desk: &Desk) -> Result<Vec<String>> {
        let (c, cfg, live) = (desk.c, desk.cfg, desk.live()?);
        let (old, new) = (&self.base, &self.next);
        let on = |was: bool, is: bool| is && !was;
        let mut notes = vec![];
        if on(old.ahead_buys, new.ahead_buys) {
            notes.push(format!(
                "提前下单的风险：依据的是还没上链的交易，对方那笔可能最终不上链。那时我们已经买了而对方没买，已买的不会自动卖出。一次最多错一笔，当天有 {} 笔没上链就自动关掉。只对按净持仓比例跟、开着即时跟单的账号生效",
                crate::ahead::UNSETTLED_MOST
            ));
        }
        if on(old.ahead_watch, new.ahead_watch) {
            notes.push("提前看用 AHEAD_WSS 里的节点，流量很大，不要用按量计费的节点".into());
        }
        if on(old.follow_maker_buys, new.follow_maker_buys) {
            notes.push("跟被动挂单：对方的低价挂单被砸穿时，盘口可能正在急跌".into());
        }
        if on(old.ioc_buys, new.ioc_buys) {
            notes.push("买单部分成交：会出现比计划小的仓位，小到卖不掉的会持有到结算".into());
        }
        if on(old.instant_follow, new.instant_follow) {
            notes.push("即时跟单：对方每一笔主动买入都可能触发下单，不再等触发门槛".into());
        }
        if on(self.base_auto, self.auto) {
            notes.push(format!(
                "自动跟单：机器人核实的新关联账号会自己加入跟单{}",
                if live {
                    "，用执行钱包的真钱"
                } else {
                    ""
                }
            ));
        }
        if old.total_loss != new.total_loss {
            notes.push(match (old.total_loss > ZERO, new.total_loss > ZERO) {
                (_, false) => "已累计的亏损会清掉，以后再设上时从 0 开始".into(),
                (false, true) => "累计亏损从保存这一刻起算，之前已经亏的不算在内".into(),
                (true, true) => match TotalLoss::load(c, old)? {
                    Some(t) => format!("接着原来的数算：{}", t.line(new)),
                    None => String::new(),
                },
            });
        }
        if on(
            old.sizing_mode == risk::SizingMode::TargetNetPosition && old.ratio > ZERO,
            new.sizing_mode == risk::SizingMode::TargetNetPosition && new.ratio > ZERO,
        ) {
            notes.push("换成净持仓比例后，对方已有的旧仓先不跟，等它清仓后从新一轮开始".into());
        }
        notes.extend(risk::chase_notes(c, cfg, old, new)?);
        for (wallet, what) in old.wallet_rule_impacts(new, &risk::wallet_rules(c)?) {
            let who = crate::monitor::display_name(c, &wallet)?;
            notes.push(format!("影响单独设过的账号 {who}：{what}"));
        }
        if live && old.raises_with(new, cfg, live) {
            notes.push("这次修改会放宽限额或让下单变多，请仔细核对".into());
        }
        notes.retain(|note| !note.is_empty());
        Ok(notes)
    }
    /// Why the draft cannot be saved.
    fn problems(&self, desk: &Desk) -> Result<Vec<String>> {
        let mut all = self.next.problems_for(desk.live()?);
        if let Err(e) = self.tier.validate() {
            all.push(e.to_string());
        }
        if !risk::editable(desk.c)? {
            all.push("机器人还在用旧版本，改了也不会生效。请先在服务器上重启换上新版本".into());
        }
        Ok(all)
    }

    pub(super) fn screen(&self, desk: &Desk, head: &Head) -> Result<Screen> {
        if let Some(code) = head.page.strip_prefix("f-")
            && let Some(which) = which(code)
        {
            return match which {
                Which::Switch(f) | Which::Limit(f) => self.choose(desk, head, code, f, &self.next),
                Which::Tier(f) => self.choose(desk, head, code, f, &self.tier),
            };
        }
        let (text, mut rows) = match self.tab.as_str() {
            "2" => self.limits(desk, head)?,
            "2b" => self.finer(desk, head)?,
            "3" => self.ahead(desk, head)?,
            _ => self.switches(desk, head)?,
        };
        let changes = self.changes(desk)?;
        let problems = self.problems(desk)?;
        let mut s = format!("{}\n{}\n\n{text}", desk.head("总控台")?, standing(desk)?);
        if changes.is_empty() {
            s.push_str("\n\n没有待应用的改动。点按钮只改草稿，确认后才生效。");
        } else {
            s.push_str(&format!(
                "\n\n待应用改动（{} 项，还没生效）：",
                changes.len()
            ));
            for line in &changes {
                s.push_str(&format!("\n• {line}"));
            }
            for note in self.notes(desk)? {
                s.push_str(&format!("\n⚠️ {note}"));
            }
        }
        // What is wrong with the settings in force keeps nobody from looking at them.
        if !changes.is_empty() && !problems.is_empty() {
            s.push_str(&format!("\n⛔ 现在不能保存：{}", problems.join("；")));
        }
        let tabs = TABS
            .iter()
            .map(|(page, label)| {
                key(
                    picked(label, self.tab.starts_with(page)),
                    head.code(&format!("tab.{page}")),
                )
            })
            .collect();
        rows.insert(0, tabs);
        let mut screen = Screen { text: s, rows };
        if !changes.is_empty() {
            if problems.is_empty() && screen.fits(head) {
                let label = format!("✅ 确认应用（{} 项改动）", changes.len());
                screen.rows.push(vec![head.confirm(&label, "ok")]);
            } else if !screen.fits(head) {
                screen.text = format!(
                    "{}\n这次的改动太多，一条消息显示不全，所以不能一起确认。请点“重置草稿”，分几次改。",
                    desk.head("总控台")?
                );
            }
            screen.rows.push(vec![
                key("↩️ 重置草稿", head.code("reset")),
                key("❌ 关闭", head.code("x")),
            ]);
        } else {
            screen.rows.push(vec![key("❌ 关闭", head.code("x"))]);
        }
        Ok(screen)
    }
    /// The button of a switch, which turns it in the draft.
    fn turn<T>(&self, desk: &Desk, head: &Head, code: &str, f: &Field<T>, of: (&T, &T)) -> Button {
        let is = |of: &T| f.get(of, desk.cfg).is_some_and(Val::on);
        let (was, on) = (is(of.0), is(of.1));
        toggle(head, code, f.name, was, on)
    }
    fn switches(&self, desk: &Desk, head: &Head) -> Result<(String, Vec<Vec<Button>>)> {
        let (old, new) = (&self.base, &self.next);
        let mut s = String::from("跟单执行开关");
        let mut buttons = vec![];
        for f in SWITCH_TABLE.iter().filter(|f| !AHEAD.contains(&f.code)) {
            let on = f.get(new, desk.cfg).is_some_and(Val::on);
            s.push_str(&format!("\n{} {}：{}", lamp(on), f.name, f.about));
            let code = format!("s-{}", f.code);
            buttons.push(self.turn(desk, head, &code, f, (old, new)));
        }
        let apart = |r: &Risk| r.copy_mode == CopyMode::Independent;
        s.push_str(&format!(
            "\n{} 多地址独立：每个账号各买各卖，不抢名额（现在：{}）",
            lamp(apart(new)),
            new.copy_mode.cn()
        ));
        buttons.push(toggle(head, "apart", "多地址独立", apart(old), apart(new)));
        s.push_str(&format!(
            "\n{} 新关联账号自动跟单：核实的新关联账号自己加入跟单",
            lamp(self.auto)
        ));
        let (was, on) = (self.base_auto, self.auto);
        buttons.push(toggle(head, "auto", "新号自动跟单", was, on));
        Ok((s, in_rows(buttons, 2)))
    }
    fn limits(&self, desk: &Desk, head: &Head) -> Result<(String, Vec<Vec<Button>>)> {
        let quorum = self.next.copy_mode == CopyMode::Quorum;
        let shown: Vec<&Field<Risk>> = LIMIT_TABLE
            .iter()
            .filter(|f| f.code != "qn" || quorum)
            .collect();
        let mut s = String::from("资金与风控上限（对全部账号）");
        let (_, next) = self.kept(desk.cfg);
        for f in &shown {
            s.push_str(&format!("\n{}：{}", f.name, f.shown(&next, desk.cfg)));
        }
        let t = TotalLoss::load(desk.c, &self.base)?;
        if let Some(t) = t.filter(|_| self.next.total_loss > ZERO) {
            s.push_str(&format!("\n{}", t.line(&self.base)));
        }
        let mut rows = in_rows(self.values(desk, head, "l", &shown, true), 2);
        rows.push(vec![key("➕ 更多参数", head.code("tab.2b"))]);
        Ok((s, rows))
    }
    fn finer(&self, desk: &Desk, head: &Head) -> Result<(String, Vec<Vec<Button>>)> {
        let live = desk.live()?;
        let shown: Vec<&Field<Risk>> = FINER_TABLE
            .iter()
            .filter(|f| f.code != PAPER_ONLY || !live)
            .collect();
        let mut s = String::from("更多参数（对全部账号）");
        let (_, next) = self.kept(desk.cfg);
        for f in &shown {
            s.push_str(&format!("\n{}：{}", f.name, f.shown(&next, desk.cfg)));
        }
        let mut rows = in_rows(self.values(desk, head, "n", &shown, false), 2);
        rows.push(vec![key("⬅️ 返回资金与上限", head.code("tab.2"))]);
        Ok((s, rows))
    }
    /// The buttons that lead to the values of these settings.
    fn values(
        &self,
        desk: &Desk,
        head: &Head,
        table: &str,
        fields: &[&Field<Risk>],
        with_value: bool,
    ) -> Vec<Button> {
        let (base, next) = self.kept(desk.cfg);
        fields
            .iter()
            .map(|f| {
                let value = f.shown(&next, desk.cfg);
                let changed = value != f.shown(&base, desk.cfg);
                let mark = if changed { "✏️ " } else { "" };
                let label = match with_value {
                    true => format!("{mark}{} {value}", f.name),
                    false => format!("{mark}{}", f.name),
                };
                head.turn(label, &format!("f-{table}-{}", f.code))
            })
            .collect()
    }
    fn ahead(&self, desk: &Desk, head: &Head) -> Result<(String, Vec<Vec<Button>>)> {
        let (old, new) = (&self.base, &self.next);
        let mut s = String::from("抢跑（默认都关着）");
        let mut buttons = vec![];
        for f in SWITCH_TABLE.iter().filter(|f| AHEAD.contains(&f.code)) {
            let on = f.get(new, desk.cfg).is_some_and(Val::on);
            s.push_str(&format!("\n{} {}：{}", lamp(on), f.name, f.about));
            let code = format!("s-{}", f.code);
            buttons.push(self.turn(desk, head, &code, f, (old, new)));
        }
        if new.ahead_buys {
            s.push_str("\n⚠️ 提前下单开着时，跟的是还没上链的交易，它可能最终不上链。");
        }
        let nodes = crate::ahead::nodes(desk.c)?;
        s.push_str(&match nodes.is_empty() {
            true => "\n提前看的节点：还没配置 AHEAD_WSS，这两项打不开".to_owned(),
            false => format!("\n提前看的节点：{}", nodes.join("、")),
        });
        s.push_str("\n\n智能监控分层");
        let mut values = vec![];
        for f in &TIER_TABLE {
            let code = format!("t-{}", f.code);
            if f.kind == Kind::Switch {
                let on = f.get(&self.tier, desk.cfg).is_some_and(Val::on);
                s.push_str(&format!("\n{} {}：{}", lamp(on), f.name, f.about));
                let of = (&self.base_tier, &self.tier);
                buttons.push(self.turn(desk, head, &code, f, of));
                continue;
            }
            let value = f.shown(&self.tier, desk.cfg);
            s.push_str(&format!("\n{}：{value}（{}）", f.name, f.about));
            let changed = value != f.shown(&self.base_tier, desk.cfg);
            let mark = if changed { "✏️ " } else { "" };
            values.push(head.turn(format!("{mark}{} {value}", f.name), &format!("f-{code}")));
        }
        let mut rows = in_rows(buttons, 3);
        rows.extend(in_rows(values, 2));
        Ok((s, rows))
    }
    /// The page where the value of one setting is picked.
    fn choose<T>(
        &self,
        desk: &Desk,
        head: &Head,
        code: &str,
        f: &Field<T>,
        of: &T,
    ) -> Result<Screen> {
        let set = |text: &str| head.code(&format!("set.{code}={text}"));
        let mut rows = in_rows(offered(f, f.get(of, desk.cfg), set), 3);
        if !matches!(f.kind, Kind::Switch | Kind::Sizing | Kind::Copy) {
            rows.push(vec![key("✏️ 自定义", head.code(&format!("ask.{code}")))]);
        }
        rows.push(vec![head.turn("⬅️ 返回", "")]);
        Ok(Screen {
            text: format!(
                "{}\n{}：{}\n{}\n\n选好后回到总控台，点“确认应用”才生效。",
                desk.head("总控台")?,
                f.name,
                f.shown(of, desk.cfg),
                f.about
            ),
            rows,
        })
    }

    pub(super) fn tap(
        &mut self,
        desk: &Desk,
        head: &mut Head,
        what: &str,
        with: &str,
    ) -> Result<Step> {
        Ok(match what {
            "ok" => Step::Save {
                what: "ok",
                picture: with.parse().unwrap_or(0),
            },
            "tab" if matches!(with, "1" | "2" | "2b" | "3") => {
                self.tab = with.to_owned();
                head.page = String::new();
                Step::Show
            }
            "reset" => {
                self.next = self.base.clone();
                self.auto = self.base_auto;
                self.tier = self.base_tier.clone();
                head.page = String::new();
                Step::Show
            }
            "set" => {
                let (code, text) = with.split_once('=').unwrap_or((with, ""));
                match self.put(desk, code, text)? {
                    Ok(()) => {
                        head.page = String::new();
                        Step::Show
                    }
                    Err(why) => Step::Refuse(why),
                }
            }
            "ask" => match self.question(desk, with)? {
                Some(question) => Step::Ask(question),
                None => Step::Refuse("这个按钮已经失效了".into()),
            },
            _ => Step::Refuse("这个按钮已经失效了".into()),
        })
    }
    /// Puts a value into the draft. The error says why it cannot be.
    fn put(
        &mut self,
        desk: &Desk,
        code: &str,
        text: &str,
    ) -> Result<std::result::Result<(), String>> {
        let on = text == "on";
        match code {
            "auto" => {
                self.auto = on;
                return Ok(Ok(()));
            }
            "apart" => {
                let mode = if on { "independent" } else { "single" };
                let done = field(&LIMIT_TABLE, "cm").map(|f| f.set(&mut self.next, Some(mode)));
                return Ok(done.unwrap_or_else(|| Err(GONE_FIELD.into())));
            }
            _ => {}
        }
        let Some(which) = which(code) else {
            return Ok(Err(GONE_FIELD.into()));
        };
        Ok(match which {
            Which::Tier(f) => f.set(&mut self.tier, Some(text)),
            Which::Switch(f) | Which::Limit(f) => {
                if let Some(why) = self.barred(desk, f.code, on)? {
                    return Ok(Err(why));
                }
                f.set(&mut self.next, Some(text))
            }
        })
    }
    /// Why a setting would do nothing, or cannot be switched on here.
    fn barred(&self, desk: &Desk, code: &str, on: bool) -> Result<Option<String>> {
        Ok(match code {
            "aw" | "ab" if on && crate::ahead::nodes(desk.c)?.is_empty() => {
                Some(crate::ahead::UNSET.to_owned())
            }
            "fi" if on && desk.cfg.blocks <= risk::FINAL_DEPTH => Some(format!(
                "确认区块数已经是 {} 个，按链上最终确认也不会更早，不用打开",
                desk.cfg.blocks
            )),
            "mf" if !self.next.dynamic_shrink => {
                Some("先在“执行开关”里打开“盘口不足缩量”，再改它的最低比例".into())
            }
            "ct" if !self.next.catchup_enabled => {
                Some("先在“执行开关”里打开“漏单补齐”，再改它的有效期".into())
            }
            _ => None,
        })
    }
    pub(super) fn question(&self, desk: &Desk, code: &str) -> Result<Option<Question>> {
        let Some(which) = which(code) else {
            return Ok(None);
        };
        let (name, kind, zero, now) = match which {
            Which::Switch(f) | Which::Limit(f) => {
                (f.name, f.kind, f.zero, f.shown(&self.next, desk.cfg))
            }
            Which::Tier(f) => (f.name, f.kind, f.zero, f.shown(&self.tier, desk.cfg)),
        };
        let off = match zero {
            "" => String::new(),
            zero => format!("\n回复 0 就是：{zero}。"),
        };
        Ok(Some(Question {
            field: code.to_owned(),
            text: format!("回复“{name}”：{}。现在是 {now}。{off}", kind.example()),
            hint: kind.example().to_owned(),
        }))
    }
    pub(super) fn typed(
        &mut self,
        desk: &Desk,
        head: &mut Head,
        code: &str,
        text: &str,
    ) -> std::result::Result<(), String> {
        self.put(desk, code, text).map_err(|e| format!("{e:#}"))??;
        head.page = String::new();
        Ok(())
    }

    pub(super) fn commit(&self, desk: &Desk) -> Result<Screen> {
        let (c, cfg, user, time) = (desk.c, desk.cfg, desk.user, desk.time);
        let live = desk.live()?;
        // The limits check themselves against `base`. These two have nothing of the kind.
        if follow::auto(c)? != self.base_auto || TierConfig::load(c)? != self.base_tier {
            bail!(Refused("自动跟单或监控分层刚才在别处改过".into()));
        }
        if !Risk::load(c, cfg)?.same_for(&self.base, cfg, live) {
            bail!(Refused("全局风控刚才在别处改过".into()));
        }
        let lines = self.changes(desk)?;
        if lines.is_empty() {
            bail!(Refused("没有需要保存的改动".into()));
        }
        let problems = self.problems(desk)?;
        if !problems.is_empty() {
            bail!(Refused(problems.join("；")));
        }
        if !self.base.same_for(&self.next, cfg, live) {
            risk::change_from_telegram(c, cfg, &self.base, &self.next, user, time)?;
        }
        if self.auto != self.base_auto {
            follow::set_auto_by(c, self.auto, By::Telegram(user), false, time)?;
        }
        if self.tier != self.base_tier {
            self.tier.save(c, "telegram")?;
        }
        noted(desk, "control", "", &lines)?;
        let mut s = format!(
            "{}\n✅ 已生效，{} 项改动，下一笔决策起按新的来。\n",
            desk.head("总控台")?,
            lines.len()
        );
        for line in &lines {
            s.push_str(&format!("\n• {line}"));
        }
        let now = Self::open(desk, "1")?;
        s.push_str(&format!(
            "\n\n现在：{}\n{}，单笔最多 {} U，单场最多 {} U，今日亏损上限 {} U",
            standing(desk)?,
            each_order(&now.base),
            short(now.base.max_order),
            short(now.base.max_market),
            short(now.base.loss),
        ));
        Ok(Screen {
            text: s,
            rows: vec![vec![key("🎛 继续修改", format!("i:{}", self.tab()))]],
        })
    }
}
/// The button of a switch. It names the state it leads to, so that a second tap on the same
/// picture does not turn it back.
fn toggle(head: &Head, code: &str, name: &str, was: bool, on: bool) -> Button {
    let mark = if was == on { "" } else { "✏️ " };
    let next = if on { "off" } else { "on" };
    key(
        format!("{mark}{} {name}", lamp(on)),
        head.code(&format!("set.{code}={next}")),
    )
}
/// Whether the bot opens positions now. Only the server can make it go on.
fn standing(desk: &Desk) -> Result<String> {
    let (c, live) = (desk.c, desk.live()?);
    let how = crate::check::resume_command(live);
    Ok(if db::flag(c, "emergency")? {
        format!("🛑 紧急停止中。解除要在服务器上执行 {how}")
    } else if db::flag(c, "pause")? {
        let why = crate::check::pause_reason(c, desk.time)?;
        format!("⏸ 已暂停开仓：{why}。解除要在服务器上执行 {how}")
    } else {
        "▶️ 开仓正常".to_owned()
    })
}
