//! The cards that say whom the bot follows and how: one account with everything it can have
//! of its own, many at once, and one brought back from the deleted ones.
use super::*;
use crate::{
    monitor::Graph,
    risk::{SizingMode, WalletRule},
};
use serde::{Deserialize, Serialize};

/// What the person wants done with an account.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) enum Wish {
    Follow,
    Watch,
    /// Follow it, and nobody else.
    Only,
    /// Leave it on its list as it is, and change its settings.
    Keep,
    /// Take it off the follow list, and one on Polymarket off its list altogether.
    Stop,
}
/// What an account is to the bot.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) enum Standing {
    New,
    /// Found by the bot and waiting for a person, with the reason.
    Waiting(String),
    Watched,
    Followed,
    Muted,
    Deleted,
}
impl Standing {
    /// On the list of its site, which it then keeps.
    fn listed(&self) -> bool {
        matches!(self, Self::Watched | Self::Followed | Self::Muted)
    }
    fn words(&self, poly: bool, live: bool) -> String {
        match self {
            Self::New => "新账号".into(),
            Self::Waiting(why) => format!("待复核的关联地址（{why}）"),
            Self::Watched => "仅观察".into(),
            Self::Followed if poly => "Poly 跟单中".into(),
            Self::Followed if live => "实盘跟单中".into(),
            Self::Followed => "模拟跟单中".into(),
            Self::Muted => "已屏蔽".into(),
            Self::Deleted => "在已删除列表里".into(),
        }
    }
    /// The wish that stands for `wish` with an account like this.
    fn fitting(&self, poly: bool, wish: Wish) -> Wish {
        match (self, wish) {
            (Self::Muted, _) | (Self::Followed, Wish::Follow) => Wish::Keep,
            (Self::Followed, wish) => wish,
            (Self::Watched, Wish::Stop) if poly => Wish::Stop,
            (_, Wish::Only) if poly => Wish::Follow,
            (_, Wish::Keep | Wish::Stop) => Wish::Watch,
            (_, wish) => wish,
        }
    }
}
/// What the ledger has of an account.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct Known {
    pub(super) standing: Standing,
    /// Its note.
    name: String,
    /// What messages call it.
    called: String,
    rule: WalletRule,
    /// Names the list as it is, so that a change is saved to no other.
    list: String,
    /// The same for what "only this one" changes besides: see `beside`.
    #[serde(default)]
    beside: String,
    /// The same for the settings of single wallets and the limits for everybody.
    rules: String,
    /// Its money, its last bet and how following it went.
    facts: Vec<String>,
}
/// The id an account has in the ledger, on either site.
pub(super) fn wallet_id(poly: bool, address: &str) -> String {
    match poly {
        true => crate::poly::id(address),
        false => address.to_owned(),
    }
}
impl Known {
    /// Reads it. `facts` that were read before are taken over: they take the longest.
    fn read(desk: &Desk, poly: bool, address: &str, facts: Option<Vec<String>>) -> Result<Self> {
        let (c, cfg, w) = (desk.c, desk.cfg, desk.w);
        let id = wallet_id(poly, address);
        let rule = risk::wallet_rules(c)?.remove(&id).unwrap_or_default();
        let rules = risk::wallet_ratio_revision(c, cfg)?;
        let (standing, name, called, list, cash) = if poly {
            let all = crate::poly::accounts(c)?;
            let standing = match all.get(address) {
                Some(x) if x.follow => Standing::Followed,
                Some(_) => Standing::Watched,
                None => Standing::New,
            };
            let name = all.get(address).map(|x| x.name.trim().to_owned());
            let called = crate::poly::called(c)?.remove(address);
            (
                standing,
                name.unwrap_or_default(),
                called.unwrap_or_default(),
                crate::poly::revision(&all)?,
                crate::poly::cash(c, address)?,
            )
        } else {
            let g = Graph::load(c, w)?;
            let account = g.accounts.get(address);
            let standing = if follow::list(c, cfg, w)?.contains(address) {
                Standing::Followed
            } else if account.is_some() && follow::is_muted(c, address)? {
                Standing::Muted
            } else if account.is_some() {
                Standing::Watched
            } else if let Some(x) = g.candidates.get(address) {
                Standing::Waiting(crate::units::clip(&x.reason, 64))
            } else if g.deleted_names.contains_key(address) {
                Standing::Deleted
            } else {
                Standing::New
            };
            let name = account
                .map(|x| x.name.clone())
                .or_else(|| g.deleted_names.get(address).cloned());
            let name = crate::units::clip(name.unwrap_or_default().trim(), follow::NAME);
            (
                standing,
                name.clone(),
                name,
                follow::revision(c, cfg, w)?,
                g.balances.get(address).copied(),
            )
        };
        let facts = match facts {
            Some(facts) => facts,
            None => facts_of(desk, &id, cash)?,
        };
        Ok(Self {
            standing,
            name,
            called,
            rule,
            list,
            beside: beside(desk)?,
            rules,
            facts,
        })
    }
}
/// Names the list of Polymarket and the switch of automatic following as they are. "Only
/// this one" takes everybody off the one and turns the other off.
fn beside(desk: &Desk) -> Result<String> {
    let list = crate::poly::revision(&crate::poly::accounts(desk.c)?)?;
    Ok(format!("{list}:{}", follow::auto(desk.c)?))
}
/// What is known of an account from its past.
fn facts_of(desk: &Desk, id: &str, cash: Option<Amount>) -> Result<Vec<String>> {
    let (c, time) = (desk.c, desk.time);
    let mut facts = vec![];
    let bet = follow::last_bets_at(c, time)?.remove(id);
    if cash.is_some() || bet.is_some() {
        let status = follow::activity_statuses(c)?.remove(id);
        facts.push(format!(
            "最近确认现金 {} · 最近投注 {}",
            cash.map_or_else(|| "未知".to_owned(), |n| format!("{} U", short(n))),
            follow::format_bet_time(time, bet.as_ref(), status.as_ref())
        ));
    }
    let perf = crate::review::wallet_perf_map(c, time)?;
    if let Some(p) = perf.get(id).filter(|p| p.all.rounds > 0) {
        facts.push(format!("我跟它：{}", p.compact_line()));
    }
    let until = risk::StreakState::load(c, time)?;
    if let Some(until) = until.wallet_cooldown.get(id).filter(|&&until| until > time) {
        facts.push(format!(
            "冷却中：连亏停跟，到 {} 为止",
            crate::units::clock(*until)
        ));
    }
    Ok(facts)
}

/// What saving a draft does to the lists.
enum Listing {
    Nothing,
    Save(Vec<Item>),
    /// Take it off the list of Polymarket.
    Remove(Vec<Item>),
    /// Everybody else off: what `list_saved` makes of it.
    Alone(Value),
}
/// What saving a draft would do, worked out against the ledger.
struct Effect {
    /// One line per change.
    lines: Vec<String>,
    /// What to know before, and what to be careful about.
    facts: Vec<String>,
    notes: Vec<String>,
    /// Why it cannot be saved.
    problems: Vec<String>,
    listing: Listing,
    rename: bool,
}

/// The card of one account.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct AccountCard {
    pub(super) poly: bool,
    /// Spelled as the ledger has it, on either site.
    pub(super) address: String,
    /// What the draft started from.
    pub(super) was: Known,
    wish: Wish,
    name: String,
    rule: WalletRule,
    /// Words of the message that were no address.
    skipped: Vec<String>,
}
impl AccountCard {
    /// The card of an account. `wish` is what was asked for, else what fits it best.
    pub(super) fn open(desk: &Desk, poly: bool, address: &str, wish: Option<Wish>) -> Result<Self> {
        let was = Known::read(desk, poly, address, None)?;
        let wish = was.standing.fitting(
            poly,
            wish.unwrap_or(match was.standing {
                Standing::Watched => Wish::Watch,
                _ => Wish::Follow,
            }),
        );
        Ok(Self {
            poly,
            address: address.to_owned(),
            wish,
            name: was.name.clone(),
            rule: was.rule.clone(),
            was,
            skipped: vec![],
        })
    }
    /// The same with what was written after the address.
    pub(super) fn written(mut self, note: &str, ratio: Option<Amount>, bad: Vec<String>) -> Self {
        let note = crate::units::clip(note.trim(), follow::NAME);
        if !note.is_empty() {
            self.name = note;
        }
        if let Some(ratio) = ratio {
            self.rule.ratio = Some(ratio);
            self.rule.fixed = None;
        }
        self.skipped = bad;
        self
    }
    fn id(&self) -> String {
        wallet_id(self.poly, &self.address)
    }
    pub(super) fn rebase(&mut self, desk: &Desk) -> Result<()> {
        let facts = std::mem::take(&mut self.was.facts);
        let now = Known::read(desk, self.poly, &self.address, Some(facts))?;
        self.start_from(now)
    }
    /// Goes on from `now`, with what the person changed.
    fn start_from(&mut self, now: Known) -> Result<()> {
        self.rule = merged(&self.was.rule, &self.rule, &now.rule)?;
        if self.name == self.was.name {
            self.name = now.name.clone();
        }
        self.wish = now.standing.fitting(self.poly, self.wish);
        self.was = now;
        Ok(())
    }
    /// Whether it can be muted: only a watched account of Predict can, that is not yet.
    pub(super) fn can_mute(&self) -> bool {
        !self.poly && matches!(self.was.standing, Standing::Watched | Standing::Followed)
    }
    /// The draft as the change of a list wants it.
    fn item(&self, follow: bool) -> Item {
        Item {
            address: self.address.clone(),
            follow,
            name: self.name.clone(),
        }
    }

    fn effect(&self, desk: &Desk) -> Result<Effect> {
        let (c, cfg) = (desk.c, desk.cfg);
        let risk = Risk::load(c, cfg)?;
        let mut e = Effect {
            lines: vec![],
            facts: vec![],
            notes: vec![],
            problems: vec![],
            listing: Listing::Nothing,
            rename: false,
        };
        let renamed = self.name != self.was.name;
        if self.poly {
            self.poly_listing(desk, renamed, &mut e)?;
        } else {
            self.listing(desk, &mut e)?;
            e.rename = renamed && self.was.standing.listed();
        }
        if renamed && !matches!(e.listing, Listing::Remove(_)) {
            e.lines.push(match self.was.name.as_str() {
                "" => format!("备注：{}", self.name),
                old => format!("备注：{old} → {}", self.name),
            });
        }
        let gone = matches!(e.listing, Listing::Remove(_));
        if gone && !self.was.rule.is_empty() {
            e.lines.push("它的单独设置一并清掉".into());
        }
        if !gone && self.rule != self.was.rule {
            for f in &RULES {
                let (old, new) = (f.get(&self.was.rule, cfg), f.get(&self.rule, cfg));
                if old != new {
                    let say = |v: Option<Val>| match v {
                        Some(v) => f.show(v),
                        None => format!("全局（{}）", for_all(f, &risk, cfg)),
                    };
                    e.lines
                        .push(format!("{}：{} → {}", f.name, say(old), say(new)));
                }
            }
            e.problems.extend(self.rule.problems_with_risk(&risk));
            if !crate::orders::Portfolio::load(c, cfg, desk.time)?
                .positions
                .values()
                .all(|p| p.leader != self.id() || p.qty < crate::protocol::MIN_SHARES)
            {
                e.facts
                    .push("已有持仓不会因此自动买卖，下一笔合格交易起按新设置。".into());
            }
        }
        if !gone {
            e.notes.extend(self.rule.overruled(&risk, cfg));
        }
        // The preview of the follow list says so by itself.
        if !follow::editable(c)? && !e.problems.iter().any(|why| why.contains("旧版本")) {
            e.problems.push(OLD_VERSION.into());
        }
        let buys = matches!(self.wish, Wish::Follow | Wish::Only);
        if buys && self.poly {
            e.notes
                .push(crate::poly::terms(cfg, desk.live()?, true, false));
        } else if buys && desk.live()? {
            e.notes.push("满足跟单条件时用执行钱包的真钱下单".into());
        }
        Ok(e)
    }
    /// What becomes of the follow list.
    fn listing(&self, desk: &Desk, e: &mut Effect) -> Result<()> {
        let (c, cfg, w) = (desk.c, desk.cfg, desk.w);
        let standing = &self.was.standing;
        if self.wish == Wish::Only {
            let keep = self.item(true);
            let all = follow::preview_emptied(c, cfg, w, Some(&keep))?;
            let along = along(c, cfg, desk.time)?;
            if all.save.is_empty() && along.poly.is_empty() && !along.auto {
                e.facts.push("现在已经只跟它一个。".into());
                return Ok(());
            }
            if *standing != Standing::Followed {
                e.lines.push("加入跟单".into());
            }
            e.problems.extend(all.problems);
            if let (None, Some(why)) = (&all.kept_address, &all.kept) {
                e.problems.push(why.clone());
            }
            if !all.off.is_empty() {
                let names: Vec<String> = all.off.iter().map(|who| brief(who)).collect();
                e.lines.push(format!(
                    "其余 {} 个账号取消跟单，继续观察：{}",
                    names.len(),
                    names.join("、")
                ));
            }
            for why in &all.stay {
                e.notes.push(format!("不能取消跟单：{why}"));
            }
            e.lines.extend(along.lines);
            e.facts
                .push("取消跟单的账号不再开新仓，已有持仓仍跟随它减仓。".into());
            e.listing = Listing::Alone(json!({
                "items": all.save,
                "revision": all.revision,
                "poly": along.poly,
                "poly_revision": along.revision,
                "auto": along.auto,
            }));
            return Ok(());
        }
        let follow = match self.wish {
            Wish::Follow => true,
            Wish::Watch | Wish::Stop if *standing != Standing::Watched => false,
            _ => return Ok(()),
        };
        let items = vec![self.item(follow)];
        let p = follow::preview(c, cfg, w, &items, false)?;
        e.problems.extend(p.problems);
        if p.save.is_empty() {
            // Refused, and the line says why: nothing else leaves it out here.
            e.problems.extend(p.lines);
            return Ok(());
        }
        e.lines.push(
            match (standing, self.wish) {
                (Standing::Followed, Wish::Stop) => {
                    "取消跟单：不再开新仓，已有持仓仍跟随它减仓。账号还留在观察名单里"
                }
                (Standing::Followed, _) => "改为只观察：不再开新仓，已有持仓仍跟随它减仓",
                (Standing::Waiting(_), Wish::Follow) => "确认为关联账号，并加入跟单",
                (Standing::Waiting(_), _) => "确认为关联账号，只观察",
                (Standing::Deleted, Wish::Follow) => "从已删除列表恢复，并加入跟单",
                (Standing::Deleted, _) => "从已删除列表恢复，只观察",
                (Standing::New, Wish::Follow) => "新增账号，并加入跟单",
                (Standing::New, _) => "新增账号，只观察",
                _ => "加入跟单（原来只观察）",
            }
            .into(),
        );
        e.facts.push(format!("保存后跟单 {} 个账号。", p.count));
        e.listing = Listing::Save(p.save);
        Ok(())
    }
    /// What becomes of the list of accounts on Polymarket.
    fn poly_listing(&self, desk: &Desk, renamed: bool, e: &mut Effect) -> Result<()> {
        let remove = self.wish == Wish::Stop;
        let follow = match self.wish {
            Wish::Follow | Wish::Only => true,
            Wish::Keep => self.was.standing == Standing::Followed,
            Wish::Watch | Wish::Stop => false,
        };
        let same = match self.was.standing {
            Standing::Followed => follow,
            Standing::Watched => !follow,
            _ => false,
        };
        if same && !renamed && !remove {
            return Ok(());
        }
        let items = vec![self.item(follow)];
        let p = crate::poly::preview(desk.c, desk.cfg, &items, remove, desk.time)?;
        e.problems.extend(p.problems);
        if p.save.is_empty() {
            e.problems.extend(p.lines);
            return Ok(());
        }
        if remove {
            e.lines
                .push("从 Poly 名单移除：不再跟单，也不再看它的成交".into());
            e.listing = Listing::Remove(p.save);
            return Ok(());
        }
        if !same {
            e.lines.push(
                match (&self.was.standing, follow) {
                    (Standing::Followed, _) => "改为只观察：不再开新仓，已有持仓仍跟随它减仓",
                    (Standing::Watched, _) => "加入跟单（原来只观察）",
                    (_, true) => "新增 Poly 账号，并加入跟单",
                    (_, false) => "新增 Poly 账号，只观察",
                }
                .into(),
            );
            e.facts
                .push(format!("保存后跟单 {} 个 Poly 账号。", p.count));
        }
        e.listing = Listing::Save(p.save);
        Ok(())
    }

    /// Who the card is about, as its first lines.
    fn who(&self, desk: &Desk) -> Result<String> {
        let site = if self.poly { "Polymarket" } else { "Predict" };
        let called = match self.was.called.trim() {
            "" => String::new(),
            name => format!("{name}\n"),
        };
        let mut s = format!(
            "{called}{}\n{site} · {}",
            crate::poly::shown(&self.address),
            self.was.standing.words(self.poly, desk.live()?)
        );
        for fact in &self.was.facts {
            s.push('\n');
            s.push_str(fact);
        }
        Ok(s)
    }
    /// What the draft calls the account.
    fn named(&self) -> &str {
        [&self.name, &self.was.called]
            .into_iter()
            .map(|name| name.trim())
            .find(|name| !name.is_empty())
            .unwrap_or("（没有备注）")
    }
    /// What the settings of the draft come to, with an example.
    fn outcome(&self, desk: &Desk) -> Result<String> {
        let (cfg, rule) = (desk.cfg, &self.rule);
        let risk = Risk::load(desk.c, cfg)?;
        let most = risk.effective_max_order_for(Some(rule));
        let info = risk.effective_ratio_info(Some(rule));
        let own = |is: bool| if is { "单独" } else { "全局" };
        // One of its own that is looser than the one for everybody does not count.
        let tighter = |mine: Option<Amount>, all: Amount| own(mine.is_some_and(|v| v <= all));
        let chase = risk.fixed_chase(cfg);
        let thousand = |n: u128| Amount(n * 1000 * ONE.0);
        let (how, example) = match info.effective_ratio {
            None => {
                let amount = info.fixed_amount.unwrap_or(ZERO).min(most);
                (
                    format!(
                        "每单固定 {} U（{}）",
                        short(amount),
                        own(rule.fixed.is_some())
                    ),
                    String::new(),
                )
            }
            Some(ratio) => {
                let share = risk::format_pct(ratio);
                let example = match info.sizing_mode {
                    SizingMode::TargetNetPosition => format!(
                        "例：对方持 10000 份时，理想持仓 {} 份",
                        short(crate::net_pos::desired_net_shares(thousand(10), ratio)?)
                    ),
                    SizingMode::TargetCash => format!(
                        "例：对方买 1000 U，我们买 {} U",
                        short(thousand(1).cost(ratio)?.min(most))
                    ),
                    SizingMode::TargetShares => format!(
                        "例：对方买 10000 份，我们买 {} 份，最多花 {} U",
                        short(thousand(10).cost(ratio)?),
                        short(most)
                    ),
                    SizingMode::Balance => format!("例：每单用可用余额的 {share}"),
                };
                (
                    format!(
                        "{} · 比例 {share}（{}）",
                        info.sizing_mode.cn(),
                        own(rule.ratio.is_some())
                    ),
                    format!("\n{example}"),
                )
            }
        };
        Ok(format!(
            "{how}\n单笔最多 {} U（{}） · 追价 +{}（{}）{example}",
            short(most),
            tighter(rule.max_order, risk.max_order),
            risk.fixed_chase_for(cfg, Some(rule)),
            tighter(rule.chase, chase),
        ))
    }

    pub(super) fn screen(&self, desk: &Desk, head: &Head) -> Result<Screen> {
        match head.page.as_str() {
            "more" => self.more(desk, head),
            "mute" => self.muting(desk, head),
            "del" => self.deleting(desk, head),
            page => match page.strip_prefix("f-").and_then(|code| field(&RULES, code)) {
                Some(f) => self.choose(desk, head, f),
                None => self.main(desk, head),
            },
        }
    }
    fn main(&self, desk: &Desk, head: &Head) -> Result<Screen> {
        let e = self.effect(desk)?;
        let risk = Risk::load(desk.c, desk.cfg)?;
        let mut s = format!("{}\n{}", desk.head("跟单配置")?, self.who(desk)?);
        if !matches!(e.listing, Listing::Remove(_)) {
            let when = match (self.wish, &self.was.standing) {
                (Wish::Watch | Wish::Stop, _) => "跟单时会这样下单：",
                _ => "照这样下单：",
            };
            s.push_str(&format!("\n\n{when}\n{}", self.outcome(desk)?));
        }
        s.push_str(&told(&e));
        if !self.skipped.is_empty() {
            s.push_str(&format!(
                "\n不是完整的地址，已跳过：{}",
                self.skipped.join("、")
            ));
        }
        let mut rows = vec![];
        if !self.was.standing.listed() {
            let (to, label) = match self.poly {
                true => ("site.a", "平台：Poly ⇄ 换成 Predict"),
                false => ("site.p", "平台：Predict ⇄ 换成 Poly"),
            };
            rows.push(vec![key(label, head.code(to))]);
        }
        rows.extend(self.wishes(head));
        if !matches!(e.listing, Listing::Remove(_)) {
            rows.extend(self.sizes(desk, head, &risk));
        }
        if !self.poly && self.was.standing.listed() {
            let mute = match self.was.standing {
                Standing::Muted => "🔊 取消屏蔽",
                _ => "🔇 屏蔽",
            };
            rows.push(vec![
                head.turn(mute, "mute"),
                head.turn("🗑 删除账号", "del"),
            ]);
        }
        let mut last = vec![head.close()];
        let mut screen = Screen { text: s, rows };
        if !e.lines.is_empty() && e.problems.is_empty() {
            if screen.fits(head) {
                last.insert(0, head.confirm("✅ 确认保存", "ok"));
            } else {
                screen.text = format!(
                    "{}\n这次的改动太长，一条消息显示不全，所以不能在这里确认。请改用网页控制台的“集群”页。",
                    desk.head("跟单配置")?
                );
            }
        }
        screen.rows.push(last);
        Ok(screen)
    }
    /// The buttons that say what to do with the account.
    fn wishes(&self, head: &Head) -> Vec<Vec<Button>> {
        let button = |wish: Wish, label: &str, code: &str| {
            key(picked(label, self.wish == wish), head.code(code))
        };
        let all = match (&self.was.standing, self.poly) {
            (Standing::Muted, _) => vec![],
            (Standing::Followed, _) => vec![
                Some(button(Wish::Keep, "✏️ 改参数", "act.k")),
                Some(button(Wish::Watch, "👀 改只观察", "act.w")),
                (!self.poly).then(|| button(Wish::Only, "🎯 只跟它", "act.o")),
                Some(button(Wish::Stop, "🔴 取消跟单", "act.s")),
            ],
            (Standing::Watched, true) => vec![
                Some(button(Wish::Follow, "🟢 跟单", "act.f")),
                Some(button(Wish::Watch, "👀 只观察", "act.w")),
                Some(button(Wish::Stop, "🔴 移除", "act.s")),
            ],
            _ => vec![
                Some(button(Wish::Follow, "🟢 跟单", "act.f")),
                Some(button(Wish::Watch, "👀 只观察", "act.w")),
                (!self.poly).then(|| button(Wish::Only, "🎯 只跟它", "act.o")),
            ],
        };
        let all: Vec<Button> = all.into_iter().flatten().collect();
        let each = if all.len() == 4 { 2 } else { 3 };
        in_rows(all, each)
    }
    /// The buttons for the settings that are changed most.
    fn sizes(&self, desk: &Desk, head: &Head, risk: &Risk) -> Vec<Vec<Button>> {
        let cfg = desk.cfg;
        let ratio = self.rule.ratio;
        let fixed = self.rule.fixed;
        let all = match risk.ratio > ZERO {
            true => risk::format_pct(risk.ratio),
            false => format!("{} U", short(risk.fixed.min(risk.max_order))),
        };
        let quick = field(&RULES, "ra").map_or(&[][..], |f| f.quick);
        let is = |text: &str| parse_ratio(text).is_ok_and(|v| ratio == Some(v));
        let mut ratios = vec![key(
            picked(&format!("全局({all})"), ratio.is_none() && fixed.is_none()),
            head.code("set.ra=-"),
        )];
        ratios.extend(
            quick
                .iter()
                .map(|text| key(picked(text, is(text)), head.code(&format!("set.ra={text}")))),
        );
        let mut rows = in_rows(ratios, 3);
        let other = ratio.filter(|_| !quick.iter().any(|text| is(text)));
        let value = |code: &str| {
            field(&RULES, code).map_or(String::new(), |f| match f.get(&self.rule, cfg) {
                Some(v) => f.show(v),
                None => format!("全局 {}", for_all(f, risk, cfg)),
            })
        };
        rows.push(vec![
            key(
                match other {
                    Some(v) => format!("✓ ✏️ {}", risk::format_pct(v)),
                    None => "✏️ 自定义比例".into(),
                },
                head.code("ask.ra"),
            ),
            head.turn(
                match fixed {
                    Some(v) => format!("✓ 💵 每单 {} U", short(v)),
                    None => "💵 固定金额".into(),
                },
                "f-fx",
            ),
        ]);
        rows.push(vec![head.turn(format!("📐 方式：{}", value("md")), "f-md")]);
        rows.push(vec![
            head.turn(format!("单笔上限：{}", value("mo")), "f-mo"),
            head.turn(format!("追价：{}", value("ch")), "f-ch"),
        ]);
        let more = RULES
            .iter()
            .filter(|f| !FIRST.contains(&f.code) && f.get(&self.rule, cfg).is_some())
            .count();
        rows.push(vec![
            head.turn(
                match more {
                    0 => "⚙️ 更多单钱包风控".into(),
                    n => format!("⚙️ 更多风控（已设 {n} 项）"),
                },
                "more",
            ),
            key("📝 改备注", head.code("ask.nm")),
        ]);
        rows
    }
    /// The page with everything else a single wallet can have of its own.
    fn more(&self, desk: &Desk, head: &Head) -> Result<Screen> {
        let (cfg, risk) = (desk.cfg, Risk::load(desk.c, desk.cfg)?);
        let mut s = format!(
            "{}\n{}\n{}\n没单独设的沿用全局。金额和价格类的上限只会比全局更紧，填得更高时按全局生效。\n",
            desk.head("更多单钱包风控")?,
            self.named(),
            crate::poly::shown(&self.address),
        );
        let mut buttons = vec![];
        let here = |f: &&Field<WalletRule>| {
            !(FIRST.contains(&f.code) || self.poly && f.code == PREDICT_ONLY)
        };
        for f in RULES.iter().filter(here) {
            let own = f.get(&self.rule, cfg);
            let (shown, word) = match own {
                Some(v) => (format!("{}（单独）", f.show(v)), f.show(v)),
                None => (
                    format!("{}（全局）", for_all(f, &risk, cfg)),
                    "全局".to_owned(),
                ),
            };
            s.push_str(&format!("\n{}：{shown}", f.name));
            let label = picked(&format!("{}：{word}", f.name), own.is_some());
            buttons.push(match (f.kind, own) {
                // A switch goes round in place: on, off, as for everybody.
                (Kind::Switch, None) => key(label, head.code(&format!("set.{}=on", f.code))),
                (Kind::Switch, Some(v)) if v.on() => {
                    key(label, head.code(&format!("set.{}=off", f.code)))
                }
                (Kind::Switch, Some(_)) => key(label, head.code(&format!("set.{}=-", f.code))),
                _ => head.turn(label, &format!("f-{}", f.code)),
            });
        }
        let over = self.rule.overruled(&risk, cfg);
        for line in &over {
            s.push_str(&format!("\n⚠️ {line}"));
        }
        s.push_str("\n\n改完返回主卡片，点“确认保存”才生效。");
        let mut rows = in_rows(buttons, 2);
        rows.push(vec![
            key("♻️ 恢复全部全局默认", head.code("clear")),
            head.turn("⬅️ 返回主卡片", ""),
        ]);
        Ok(Screen { text: s, rows })
    }
    /// The page where the value of one setting is picked.
    fn choose(&self, desk: &Desk, head: &Head, f: &Field<WalletRule>) -> Result<Screen> {
        let (cfg, risk) = (desk.cfg, Risk::load(desk.c, desk.cfg)?);
        let own = f.get(&self.rule, cfg);
        let all = for_all(f, &risk, cfg);
        let s = format!(
            "{}\n{}\n\n{}：{}\n{}",
            desk.head(f.name)?,
            self.named(),
            f.name,
            match own {
                Some(v) => format!("{}（单独）", f.show(v)),
                None => format!("{all}（全局）"),
            },
            f.about
        );
        let code = |text: &str| head.code(&format!("set.{}={text}", f.code));
        let rows = in_rows(offered(f, own, code), 3)
            .into_iter()
            .chain([
                vec![key(
                    picked(&format!("沿用全局（{all}）"), own.is_none()),
                    code("-"),
                )],
                match f.kind {
                    Kind::Sizing | Kind::Switch => vec![],
                    _ => vec![key("✏️ 自定义", head.code(&format!("ask.{}", f.code)))],
                },
                vec![head.turn("⬅️ 返回", parent(f.code))],
            ])
            .filter(|row| !row.is_empty())
            .collect();
        Ok(Screen { text: s, rows })
    }
    fn muting(&self, desk: &Desk, head: &Head) -> Result<Screen> {
        let (title, text, button) = match self.was.standing {
            Standing::Muted => (
                "取消屏蔽",
                "取消屏蔽后恢复为只观察，要跟单再另外加入。",
                head.confirm("✅ 确认取消屏蔽", "loud"),
            ),
            _ => (
                "屏蔽账号",
                "屏蔽后不再跟单，也不再提醒它的余额和首单，名单里默认不显示。已有持仓仍跟随它减仓，自动关联照常查。随时可以取消屏蔽。",
                head.confirm("✅ 确认屏蔽", "quiet"),
            ),
        };
        Ok(Screen {
            text: format!("{}\n{}\n\n{text}", desk.head(title)?, self.who(desk)?),
            rows: vec![vec![button, head.turn("⬅️ 返回", "")]],
        })
    }
    fn deleting(&self, desk: &Desk, head: &Head) -> Result<Screen> {
        let rule = match self.was.rule.is_empty() {
            true => String::new(),
            false => format!("它的单独设置一并清掉：{}。", self.was.rule.describe()),
        };
        Ok(Screen {
            text: format!(
                "{}\n{}\n\n删除后不再观察，也不再跟单。{rule}历史订单、复盘和盈亏记录都保留，以后可以在 /deleted 里恢复。\n还有没平仓的持仓、没完成的订单或排队的卖出时不能删除。",
                desk.head("删除账号")?,
                self.who(desk)?
            ),
            rows: vec![vec![
                head.confirm("🗑 确认删除", "del"),
                head.turn("⬅️ 返回", ""),
            ]],
        })
    }

    pub(super) fn tap(
        &mut self,
        desk: &Desk,
        head: &mut Head,
        what: &str,
        with: &str,
    ) -> Result<Step> {
        let save = |what: &'static str| Step::Save {
            what,
            picture: with.parse().unwrap_or(0),
        };
        Ok(match what {
            "ok" => save("ok"),
            "quiet" => save("quiet"),
            "loud" => save("loud"),
            "del" => save("del"),
            "site" if !self.was.standing.listed() => {
                let poly = with == "p";
                if poly != self.poly {
                    let now = Known::read(desk, poly, &self.address, None)?;
                    self.poly = poly;
                    self.start_from(now)?;
                }
                Step::Show
            }
            "act" => {
                let wish = match with {
                    "f" => Wish::Follow,
                    "w" => Wish::Watch,
                    "o" => Wish::Only,
                    "k" => Wish::Keep,
                    "s" => Wish::Stop,
                    _ => return Ok(unknown()),
                };
                self.wish = self.was.standing.fitting(self.poly, wish);
                Step::Show
            }
            "clear" => {
                self.rule = WalletRule::default();
                Step::Show
            }
            "set" => {
                let (code, text) = with.split_once('=').unwrap_or((with, ""));
                let Some(f) = field(&RULES, code) else {
                    return Ok(unknown());
                };
                if let Err(why) = f.set(&mut self.rule, (text != "-").then_some(text)) {
                    return Ok(Step::Refuse(why));
                }
                head.page = parent(code).to_owned();
                Step::Show
            }
            "ask" => match self.question(desk, with)? {
                Some(question) => Step::Ask(question),
                None => unknown(),
            },
            _ => unknown(),
        })
    }
    pub(super) fn question(&self, desk: &Desk, code: &str) -> Result<Option<Question>> {
        if code == NOTE {
            return Ok(Some(Question {
                field: NOTE.into(),
                text: format!("回复新的备注，最多 {} 个字。", follow::NAME),
                hint: "新的备注".into(),
            }));
        }
        let Some(f) = field(&RULES, code) else {
            return Ok(None);
        };
        let all = for_all(f, &Risk::load(desk.c, desk.cfg)?, desk.cfg);
        Ok(Some(Question {
            field: code.to_owned(),
            text: format!(
                "回复“{}”：{}。\n回复 default 沿用全局（{all}）。",
                f.name,
                f.kind.example()
            ),
            hint: f.kind.example().to_owned(),
        }))
    }
    pub(super) fn typed(
        &mut self,
        _desk: &Desk,
        head: &mut Head,
        code: &str,
        text: &str,
    ) -> Result<std::result::Result<(), String>> {
        if code == NOTE {
            let note = crate::units::clip(text.trim(), follow::NAME);
            if note.is_empty() || crate::units::extract_wallet_address(text).is_some() {
                return Ok(Err("备注要有字，也不能是地址。".into()));
            }
            self.name = note;
            head.page = String::new();
            return Ok(Ok(()));
        }
        let Some(f) = field(&RULES, code) else {
            return Ok(Err(GONE_FIELD.into()));
        };
        let value = (!says_default(text)).then_some(text);
        // By itself, a value out of range is told at once. How it goes with the other
        // settings is told on the card, where they can be changed as well.
        let mut alone = WalletRule::default();
        if let Err(why) = f.set(&mut alone, value) {
            return Ok(Err(why));
        }
        if let Some(why) = alone.problems().into_iter().next() {
            return Ok(Err(why));
        }
        if let Err(why) = f.set(&mut self.rule, value) {
            return Ok(Err(why));
        }
        head.page = parent(code).to_owned();
        Ok(Ok(()))
    }

    /// Refuses when the lists or the settings are not what the person was shown.
    fn unchanged(&self, desk: &Desk) -> Result<()> {
        let (c, cfg) = (desk.c, desk.cfg);
        let list = match self.poly {
            true => crate::poly::revision(&crate::poly::accounts(c)?)?,
            false => follow::revision(c, cfg, desk.w)?,
        };
        if list != self.was.list {
            bail!(Refused("名单刚才在别处改过".into()));
        }
        if self.wish == Wish::Only && beside(desk)? != self.was.beside {
            bail!(Refused("Poly 名单或自动跟单刚才在别处改过".into()));
        }
        if risk::wallet_ratio_revision(c, cfg)? != self.was.rules {
            bail!(Refused("风控或单钱包设置刚才在别处改过".into()));
        }
        Ok(())
    }
    pub(super) fn commit(&self, desk: &Desk, what: &str) -> Result<Screen> {
        self.unchanged(desk)?;
        let (c, cfg, w, time) = (desk.c, desk.cfg, desk.w, desk.time);
        let by = By::Telegram(desk.user);
        let one = [self.address.clone()];
        let lines = match what {
            "quiet" | "loud" => follow::set_muted_checked(
                c,
                cfg,
                w,
                &one,
                what == "quiet",
                by,
                time,
                &self.was.list,
            )?,
            "del" => {
                let rules = self.was.rules.split(':').next();
                follow::delete_accounts_checked_with_rules(
                    c,
                    cfg,
                    w,
                    &one,
                    by,
                    time,
                    &self.was.list,
                    rules,
                )?
            }
            _ => self.commit_draft(desk)?,
        };
        noted(desk, "account", &self.id(), &lines)?;
        self.receipt(desk, &lines)
    }
    fn commit_draft(&self, desk: &Desk) -> Result<Vec<String>> {
        let (c, cfg, w, time) = (desk.c, desk.cfg, desk.w, desk.time);
        let by = By::Telegram(desk.user);
        let e = self.effect(desk)?;
        if !e.problems.is_empty() {
            bail!(Refused(e.problems.join("；")));
        }
        if e.lines.is_empty() {
            bail!(Refused("没有需要保存的改动".into()));
        }
        let list = &self.was.list;
        let mut gone = false;
        match &e.listing {
            Listing::Nothing => {}
            Listing::Save(items) if self.poly => {
                crate::poly::change(c, cfg, items, false, by, time, list)?;
            }
            Listing::Save(items) => {
                follow::change_checked(c, cfg, w, items, by, time, list)?;
            }
            Listing::Remove(items) => {
                crate::poly::change(c, cfg, items, true, by, time, list)?;
                gone = true;
            }
            Listing::Alone(plan) => {
                list_saved(c, cfg, w, plan, true, (desk.user, time))?;
            }
        }
        if e.rename {
            // A note is not among what names the state of the list.
            let g = Graph::load(c, w)?;
            let noted = g.accounts.get(&self.address);
            let noted = noted.map(|x| crate::units::clip(x.name.trim(), follow::NAME));
            if noted.as_deref() != Some(self.was.name.as_str()) {
                bail!(Refused("备注刚才在别处改过".into()));
            }
            // The list may just have changed in this very write.
            let now = follow::revision(c, cfg, w)?;
            follow::rename_checked(c, cfg, w, &self.address, &self.name, by, time, &now)?;
        }
        if !gone && self.rule != self.was.rule {
            let now = risk::wallet_ratio_revision(c, cfg)?;
            let rule = (!self.rule.is_empty()).then(|| self.rule.clone());
            risk::set_wallet_rule_checked_with_risk(c, cfg, &self.id(), rule, &now, time)?;
        }
        Ok(e.lines)
    }
    /// What the card shows once it is saved: what changed, and what is in force now.
    fn receipt(&self, desk: &Desk, lines: &[String]) -> Result<Screen> {
        let now = Self::open(desk, self.poly, &self.address, None)?;
        let mut s = format!(
            "{}\n✅ 已保存生效，下一笔决策起按新的来。\n\n{}\n\n改动：",
            desk.head("跟单配置")?,
            now.who(desk)?
        );
        for line in lines {
            s.push_str(&format!("\n• {line}"));
        }
        let listed = now.was.standing.listed();
        if listed {
            let (when, risk) = (
                match now.was.standing {
                    Standing::Followed => "现在这样跟：",
                    _ => "加入跟单后会这样跟：",
                },
                Risk::load(desk.c, desk.cfg)?,
            );
            s.push_str(&format!("\n\n{when}\n{}", now.outcome(desk)?));
            for line in now.rule.overruled(&risk, desk.cfg) {
                s.push_str(&format!("\n⚠️ {line}"));
            }
        }
        let mut rows = vec![];
        let again = account_code("e", self.poly, &self.address, None);
        rows.push(vec![
            key(
                if listed {
                    "✏️ 继续修改"
                } else {
                    "✏️ 重新配置"
                },
                again,
            ),
            key("📋 钱包管理", "v:l:pn:1"),
        ]);
        rows.push(vec![home(self.poly, &self.address)]);
        Ok(Screen { text: s, rows })
    }
}
/// The setting of the card of an account that is its note.
const NOTE: &str = "nm";
/// Why nothing can be changed while an older version of the bot runs.
pub(super) const OLD_VERSION: &str =
    "机器人还在用旧版本，改了也不会生效。请先在服务器上重启换上新版本";

fn unknown() -> Step {
    Step::Refuse("这个按钮已经失效了".into())
}
/// The page that the setting of a wallet is on.
fn parent(code: &str) -> &'static str {
    match FIRST.contains(&code) {
        true => "",
        false => "more",
    }
}
/// "name 0x1234…" for an entry that has the whole address.
fn brief(who: &str) -> String {
    match who.rsplit_once("0x") {
        Some((name, hex)) if hex.len() == 40 => {
            let name = name.trim();
            match name.is_empty() {
                true => format!("0x{}…", &hex[..8]),
                false => name.to_owned(),
            }
        }
        _ => who.to_owned(),
    }
}
/// The page of an account on the site it trades on.
pub(super) fn home(poly: bool, address: &str) -> Button {
    let url = match poly {
        true => crate::poly::profile_url(&crate::poly::id(address)),
        false => crate::units::predict_portfolio_url(address),
    };
    link("🌐 打开主页", url.unwrap_or_default())
}
/// The values of a setting that have a button.
pub(super) fn offered<T>(
    f: &Field<T>,
    now: Option<Val>,
    code: impl Fn(&str) -> String,
) -> Vec<Button> {
    f.quick
        .iter()
        .map(|text| {
            let value = f.read(text);
            let label = value.map_or_else(|| (*text).to_owned(), |v| f.show(v));
            key(picked(&label, value.is_some() && value == now), code(text))
        })
        .collect()
}
/// The changes of a draft with what there is to say about them, for the end of its text.
fn told(e: &Effect) -> String {
    let mut s = String::new();
    if e.lines.is_empty() {
        s.push_str("\n\n还没有改动。");
    } else {
        s.push_str("\n\n改动（点“确认保存”才生效）：");
        for line in &e.lines {
            s.push_str(&format!("\n• {line}"));
        }
    }
    for fact in &e.facts {
        s.push_str(&format!("\n{fact}"));
    }
    for note in &e.notes {
        s.push_str(&format!("\n⚠️ {note}"));
    }
    if !e.problems.is_empty() {
        s.push_str(&format!("\n⛔ 现在不能保存：{}", e.problems.join("；")));
    }
    s
}
/// Notes who saved what from a card, next to what each part of the change notes itself.
pub(super) fn noted(desk: &Desk, card: &str, about: &str, lines: &[String]) -> Result<()> {
    db::audit(
        desk.c,
        "telegram_card",
        json!({"user": desk.user, "card": card, "about": about, "changes": lines}),
    )
}
