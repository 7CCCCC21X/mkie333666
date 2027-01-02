//! Pages with buttons: the accounts with a way to the card of each, the deleted ones, one
//! account, what is tracked, and the pages that are only read. Turning a page changes
//! nothing, so everybody on the list of users may do it, in a group as well.
use super::*;
use crate::{monitor::Graph, net_pos::NetTrackState, protocol::Direction};
use serde::{Deserialize, Serialize};

/// Accounts on one page of a list.
const EACH: usize = 7;

/// The part of a list that is on page `page` of it, from 1, and how many pages there are.
fn cut<T>(all: &[T], page: usize, each: usize) -> (&[T], usize, usize) {
    let pages = all.len().div_ceil(each).max(1);
    let page = page.clamp(1, pages);
    let from = (page - 1) * each;
    (
        &all[from.min(all.len())..(from + each).min(all.len())],
        page,
        pages,
    )
}
/// The buttons that turn the pages of a view. The one in the middle shows it anew.
fn turning(view: impl Fn(usize) -> String, page: usize, pages: usize) -> Vec<Button> {
    let mut row = vec![];
    if page > 1 {
        row.push(key("◀️ 上一页", view(page - 1)));
    }
    row.push(key(format!("🔄 {page}/{pages} 页"), view(page)));
    if page < pages {
        row.push(key("下一页 ▶️", view(page + 1)));
    }
    row
}
/// "0x1234…abcd", enough to tell accounts apart in a list.
fn clipped(address: &str) -> String {
    let shown = crate::poly::shown(address);
    match (shown.get(..6), shown.get(shown.len().saturating_sub(4)..)) {
        (Some(a), Some(b)) => format!("{a}…{b}"),
        _ => shown,
    }
}

/// Which accounts a list shows.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Tab {
    Predict,
    Poly,
    /// Those with settings of their own.
    Ruled,
    Muted,
}
impl Tab {
    const ALL: [Self; 4] = [Self::Predict, Self::Poly, Self::Ruled, Self::Muted];
    fn code(self) -> char {
        match self {
            Self::Predict => 'p',
            Self::Poly => 'o',
            Self::Ruled => 'r',
            Self::Muted => 'm',
        }
    }
    fn label(self) -> &'static str {
        match self {
            Self::Predict => "Predict",
            Self::Poly => "Poly",
            Self::Ruled => "独立规则",
            Self::Muted => "已屏蔽",
        }
    }
}
/// One account in the list.
struct Entry {
    id: String,
    name: String,
    followed: bool,
    muted: bool,
    ratio: String,
    rule: String,
    result: Option<(i128, String)>,
    last: Option<i64>,
    last_words: String,
    resting: bool,
}
/// The accounts of a tab, those that are followed first.
fn entries(desk: &Desk, tab: Tab, by_result: bool) -> Result<Vec<Entry>> {
    let (c, cfg, w, time) = (desk.c, desk.cfg, desk.w, desk.time);
    let g = Graph::load(c, w)?;
    let followed = follow::copied(c, cfg, w)?;
    let muted = follow::muted(c)?;
    let (risk, rules) = (Risk::load(c, cfg)?, risk::wallet_rules(c)?);
    let perf = crate::review::wallet_perf_map(c, time)?;
    let bets = follow::last_bets_at(c, time)?;
    let statuses = follow::activity_statuses(c)?;
    let streaks = risk::StreakState::load(c, time)?;
    let called = crate::poly::called(c)?;
    let here = g
        .accounts
        .keys()
        .chain(followed.iter().filter(|a| !g.accounts.contains_key(*a)));
    let ids: BTreeSet<String> = match tab {
        Tab::Predict => here
            .filter(|a| !muted.contains(*a) && !crate::poly::is(a))
            .cloned()
            .collect(),
        Tab::Muted => here.filter(|a| muted.contains(*a)).cloned().collect(),
        Tab::Poly => g.poly.keys().map(|a| crate::poly::id(a)).collect(),
        Tab::Ruled => rules.keys().cloned().collect(),
    };
    let mut all: Vec<Entry> = ids
        .into_iter()
        .map(|id| {
            let name = match crate::poly::address_of(&id) {
                Some(a) => called.get(a).cloned(),
                None => g.accounts.get(&id).map(|x| x.name.clone()),
            };
            let rule = rules.get(&id);
            let bet = bets.get(&id);
            let mut rest = rule.cloned().unwrap_or_default();
            rest.ratio = None;
            let rest = match rest.is_empty() {
                true => String::new(),
                false => rest.describe(),
            };
            Entry {
                name: crate::units::clip(name.unwrap_or_default().trim(), 16),
                followed: followed.contains(&id),
                muted: muted.contains(&id),
                ratio: risk.effective_ratio_info(rule).display_cn(),
                rule: rest,
                result: perf
                    .get(&id)
                    .filter(|p| p.all.rounds > 0)
                    .map(|p| (p.all.pnl, p.short_line())),
                last: bet.and_then(follow::LastBet::latest).map(|(ms, _)| ms),
                last_words: follow::format_bet_time(time, bet, statuses.get(&id)),
                resting: streaks.wallet_cooldown.get(&id).is_some_and(|&t| t > time),
                id,
            }
        })
        .collect();
    all.sort_by(|a, b| {
        let result = |e: &Entry| e.result.as_ref().map(|(pnl, _)| *pnl);
        let first = b.followed.cmp(&a.followed);
        let order = match by_result {
            true => result(b).cmp(&result(a)).then(b.last.cmp(&a.last)),
            false => b.last.cmp(&a.last).then(result(b).cmp(&result(a))),
        };
        first.then(order).then(a.id.cmp(&b.id))
    });
    Ok(all)
}
/// What everybody's orders are sized by, in a few words.
pub(super) fn each_order(risk: &Risk) -> String {
    match risk.ratio > ZERO {
        true => format!("{} {}", risk.sizing_mode.cn(), risk::format_pct(risk.ratio)),
        false => format!("每单固定 {} U", short(risk.fixed.min(risk.max_order))),
    }
}
/// `/manage`, `/list`, `/poly` and `/wratios`: the accounts, with a button for the card of
/// each. `code` is the tab, the order and the page, as in `pn:1`.
fn list_page(desk: &Desk, code: &str) -> Result<Screen> {
    let (c, cfg, w) = (desk.c, desk.cfg, desk.w);
    let (what, page) = code.split_once(':').unwrap_or((code, "1"));
    let mut what = what.chars();
    let asked = what.next();
    let tab = Tab::ALL
        .into_iter()
        .find(|t| Some(t.code()) == asked)
        .unwrap_or(Tab::Predict);
    let by_result = what.next() != Some('a');
    let order = if by_result { 'n' } else { 'a' };
    let view = |tab: Tab, order: char, page: usize| format!("v:l:{}{order}:{page}", tab.code());
    let all = entries(desk, tab, by_result)?;
    let (shown, page, pages) = cut(&all, page.parse().unwrap_or(1), EACH);
    let (risk, g) = (Risk::load(c, cfg)?, Graph::load(c, w)?);
    let muted = follow::muted(c)?;
    let on_polymarket = g.poly.values().filter(|x| x.follow).count();
    let mut s = format!(
        "{}\nPredict 跟单 {} 个（最多 {} 个），Poly 跟单 {on_polymarket} 个，已屏蔽 {} 个\n全局：{}，单笔最多 {} U\n新关联账号自动跟单：{}\n\n{}：{} 个",
        desk.head("钱包管理")?,
        follow::list(c, cfg, w)?.len(),
        follow::MOST,
        g.accounts.keys().filter(|a| muted.contains(*a)).count(),
        each_order(&risk),
        short(risk.max_order),
        if follow::auto(c)? { "开" } else { "关" },
        tab.label(),
        all.len(),
    );
    let mut rows = vec![
        Tab::ALL
            .into_iter()
            .map(|t| key(picked(t.label(), t == tab), view(t, order, 1)))
            .collect(),
        vec![
            key(picked("按盈亏", by_result), view(tab, 'n', 1)),
            key(picked("按活跃", !by_result), view(tab, 'a', 1)),
        ],
    ];
    let back = format!("l:{}{order}:{page}", tab.code());
    let mut open = vec![];
    for (n, e) in shown.iter().enumerate() {
        let n = (page - 1) * EACH + n + 1;
        let address = crate::poly::address_of(&e.id);
        let (poly, address) = (address.is_some(), address.unwrap_or(&e.id));
        let (mark, state) = match (e.followed, e.muted) {
            (_, true) => ("🔇", "已屏蔽"),
            (true, _) => ("🟢", "跟单中"),
            _ => ("👀", "仅观察"),
        };
        let site = if poly { " · Poly" } else { "" };
        let name = match e.name.as_str() {
            "" => clipped(address),
            name => format!("{name} {}", clipped(address)),
        };
        s.push_str(&format!(
            "\n\n{n}. {mark} {name}{site}\n{state} · {}",
            e.ratio
        ));
        if e.resting {
            s.push_str(" · 冷却中");
        }
        if !e.rule.is_empty() {
            s.push_str(&format!(" · {}", e.rule));
        }
        if let Some((_, line)) = &e.result {
            s.push_str(&format!("\n我跟它 {line}"));
        }
        s.push_str(&format!("\n最近投注 {}", e.last_words));
        let label = match e.name.as_str() {
            "" => clipped(address),
            name => crate::units::clip(name, 10),
        };
        let share = e.ratio.split('（').next().unwrap_or_default();
        open.push(key(
            format!("{n}. {label} ({share})"),
            account_code("e", poly, address, Some(&back)),
        ));
    }
    if all.is_empty() {
        s.push_str(match tab {
            Tab::Predict => "\n\n还没有账号。点“添加跟单”，或直接把地址发给我。",
            Tab::Poly => "\n\n还没有 Poly 账号。发 polymarket.com 的主页链接就能添加。",
            Tab::Ruled => "\n\n没有账号有单独的设置，全部沿用全局。",
            Tab::Muted => "\n\n没有屏蔽的账号。",
        });
    }
    rows.extend(in_rows(open, 2));
    rows.push(turning(|page| view(tab, order, page), page, pages));
    rows.push(vec![
        match tab {
            Tab::Poly => key("➕ 添加 Poly 账号", "o:b"),
            _ => key("➕ 添加跟单", "o:a"),
        },
        key("🗑 已删除的账号", "v:d:1"),
    ]);
    Ok(Screen { text: s, rows })
}
/// `/deleted`: the accounts that were deleted, each with a way back.
fn deleted_page(desk: &Desk, page: &str) -> Result<Screen> {
    let mut all: Vec<(String, follow::DeletedAccount)> =
        follow::deleted(desk.c)?.into_iter().collect();
    all.sort_by(|a, b| b.1.deleted_ms.cmp(&a.1.deleted_ms).then(a.0.cmp(&b.0)));
    let (shown, page, pages) = cut(&all, page.parse().unwrap_or(1), EACH);
    let mut s = format!(
        "{}\n已删除 {} 个观察账号。点一个可以恢复，恢复后只观察，不会自己跟单。",
        desk.head("已删除的账号")?,
        all.len()
    );
    let mut open = vec![];
    for (n, (address, was)) in shown.iter().enumerate() {
        let n = (page - 1) * EACH + n + 1;
        let name = crate::units::clip(was.name.trim(), 16);
        let who = match name.as_str() {
            "" => clipped(address),
            name => format!("{name} {}", clipped(address)),
        };
        let at = match was.deleted_ms {
            0 => "时间不详".to_owned(),
            ms => crate::units::format_activity_bjt(desk.time, ms),
        };
        s.push_str(&format!("\n\n{n}. {who}\n{at} 删除"));
        let label = match name.as_str() {
            "" => clipped(address),
            name => crate::units::clip(name, 10),
        };
        open.push(key(
            format!("{n}. ♻️ {label}"),
            account_code("r", false, address, Some(&format!("d:{page}"))),
        ));
    }
    if all.is_empty() {
        s.push_str("\n\n现在没有已删除的账号。");
    }
    let mut rows = in_rows(open, 2);
    rows.push(turning(|page| format!("v:d:{page}"), page, pages));
    rows.push(vec![key("📋 钱包管理", "v:l:pn:1")]);
    Ok(Screen { text: s, rows })
}
/// `/wallet`: everything about one account, with what can be done with it.
fn wallet_page(desk: &Desk, id: &str, page: usize) -> Result<Screen> {
    let text = crate::review::wallet_page(desk.c, desk.cfg, desk.w, id, desk.time)?;
    let address = crate::poly::address_of(id);
    let (poly, address) = (address.is_some(), address.unwrap_or(id));
    let hex = address.trim_start_matches("0x");
    let site = if poly { 'W' } else { 'w' };
    let (mut screen, pages) = paged(desk, "钱包详情", &text, page)?;
    let back = Some("w");
    let following = follow::copied(desk.c, desk.cfg, desk.w)?.contains(id);
    let mut rows = vec![vec![
        key("⚙️ 配置 / 调比例", account_code("e", poly, address, back)),
        match following {
            true => key("🔴 停跟", account_code("S", poly, address, back)),
            false => key("🟢 开启跟单", account_code("F", poly, address, back)),
        },
    ]];
    if !poly && Graph::load(desk.c, desk.w)?.accounts.contains_key(address) {
        rows.push(vec![
            key("🔄 立即核验", account_code("v", poly, address, None)),
            key("⏰ 唤醒", account_code("k", poly, address, None)),
        ]);
    }
    rows.push(vec![home(poly, address)]);
    if pages > 1 {
        rows.push(turning(
            |page| format!("v:{site}:{hex}:{page}"),
            page.clamp(1, pages),
            pages,
        ));
    }
    screen.rows = rows;
    Ok(screen)
}
/// A page of a text that may be too long for one message.
pub(super) fn paged(desk: &Desk, title: &str, text: &str, page: usize) -> Result<(Screen, usize)> {
    let head = desk.head(title)?;
    // Every page begins with the head, which the cut leaves room for.
    let room = MESSAGE_UNITS - head.encode_utf16().count() - 1;
    let parts = split_within(text, room);
    let pages = parts.len();
    let text = parts.into_iter().nth(page.clamp(1, pages) - 1);
    let text = format!("{head}\n{}", text.unwrap_or_default());
    Ok((Screen { text, rows: vec![] }, pages))
}
/// `/tracking`: what is followed by net position, and a way to take over what waits.
fn tracking_screen(desk: &Desk, page: usize, filter: &str) -> Result<Screen> {
    let asked = format!("{filter} p{page}");
    let p = crate::net_pos::tracking_page(desk.c, desk.cfg, &asked, false, desk.time)?;
    let code = |page: usize| match filter {
        "" => format!("v:t:{page}"),
        _ => format!("v:t:{page}:{filter}"),
    };
    let mut rows = vec![];
    for st in p.shown.iter().filter(|st| st.waiting_new_round) {
        let who = crate::monitor::display_name(desk.c, &st.wallet)?;
        rows.push(vec![key(
            format!(
                "✋ 预览手动接管：{} {}",
                crate::units::clip(&who, 14),
                st.dir.cn()
            ),
            format!("i:t:{}:{}", waiting_key(st), p.page),
        )]);
    }
    // A filter that is too long for a button only loses the turning of pages.
    if code(p.pages).len() <= CODE_BYTES {
        rows.push(turning(code, p.page, p.pages));
    }
    Ok(Screen {
        text: format!("{}\n{}", desk.head("净持仓跟踪")?, p.text),
        rows,
    })
}
/// Names one tracked holding in the code of a button.
fn waiting_key(st: &NetTrackState) -> String {
    let all = format!("{}|{}|{}", st.market, st.wallet, st.dir);
    crate::protocol::keccak(all)[2..18].to_owned()
}

impl Bot {
    /// The page with this code. It never fails: an error becomes the page.
    pub(super) fn view(&self, db: &mut Connection, code: &str, private: bool) -> Screen {
        let (what, rest) = code.split_once(':').unwrap_or((code, ""));
        let (page, more) = rest.split_once(':').unwrap_or((rest, ""));
        let page = page.parse::<usize>().unwrap_or(1).max(1);
        let Some(settings) = self.settings.clone() else {
            return Screen {
                text: "这一页只能在常驻进程里使用".into(),
                rows: vec![],
            };
        };
        let (cfg, w) = settings.as_ref();
        // This one comes from the process itself.
        let missed = (what == "x").then(|| self.page(db, Page::Missed));
        let built = catch_up(|| {
            read(db, |c| {
                let desk = self.desk(c, 0, now())?;
                let text = |title: &str, text: String| -> Result<Screen> {
                    let (mut screen, pages) = paged(&desk, title, &text, page)?;
                    screen.rows.push(turning(
                        |page| format!("v:{what}:{page}"),
                        page.clamp(1, pages),
                        pages,
                    ));
                    Ok(screen)
                };
                match what {
                    "l" => list_page(&desk, rest),
                    "d" => deleted_page(&desk, rest),
                    "w" | "W" => {
                        let (hex, page) = rest.split_once(':').unwrap_or((rest, "1"));
                        let address = crate::units::address(&format!("0x{hex}"))?;
                        let id = wallet_id(what == "W", &address);
                        wallet_page(&desk, &id, page.parse().unwrap_or(1))
                    }
                    "t" => tracking_screen(&desk, page, more),
                    "g" => {
                        let asked = format!("p{page}");
                        let p = crate::net_pos::gaps_page(c, cfg, &asked, false, desk.time)?;
                        let turn = turning(|page| format!("v:g:{page}"), p.page, p.pages);
                        Ok(Screen {
                            text: format!("{}\n{}", desk.head("漏单待补")?, p.text),
                            rows: vec![turn],
                        })
                    }
                    "p" => text(
                        "当前持仓",
                        crate::check::positions_page(c, cfg, w, desk.time)?,
                    ),
                    "m" => {
                        let shown = crate::tier::monitor_page(c, cfg, w, desk.time)?;
                        let mut screen = text("监控分层", shown)?;
                        screen.rows.push(vec![key("⚙️ 改监控分层", "o:3")]);
                        Ok(screen)
                    }
                    "r" => {
                        let shown = crate::check::risk_page(c, cfg, w, desk.time)?;
                        let mut screen = text("风控开关", shown)?;
                        screen.rows.push(vec![
                            key("⚙️ 改资金与上限", "o:2"),
                            key("🎛 改执行开关", "o:1"),
                        ]);
                        Ok(screen)
                    }
                    "x" => text("今日未跟排查", missed.unwrap_or_default()),
                    _ => Ok(Screen {
                        text: "这一页已经没有了，请重新打开。".into(),
                        rows: vec![],
                    }),
                }
            })
        });
        let screen = built.unwrap_or_else(|e| {
            // A filter can be longer than the code of a button.
            let again = format!("{PAGE}{code}");
            let again = (again.len() <= CODE_BYTES).then(|| key("🔄 再试一次", again));
            Screen {
                text: format!("这一页没有读出来：{e:#}"),
                rows: again.into_iter().map(|again| vec![again]).collect(),
            }
        });
        match private {
            true => screen,
            false => screen.read_only(),
        }
    }

    /// What answers a message with a card or with a page that has buttons. None for
    /// everything that `handle` answers in plain words.
    pub(super) fn shown_for(
        &self,
        db: &mut Connection,
        m: &Heard,
        asked: Ask,
        time: i64,
    ) -> Result<Option<Vec<Call>>> {
        let private = m.private;
        let view = match &asked {
            Ask::Paste(mode) | Ask::Reply(mode) | Ask::Change(mode)
                if private && matches!(mode, Mode::Follow | Mode::Poly) =>
            {
                return self.card_for(db, m, *mode == Mode::Poly, time);
            }
            Ask::Switches if private => return self.control_for(db, m, "1", time).map(Some),
            Ask::Settings if private => return self.control_for(db, m, "2", time).map(Some),
            Ask::Prompt(Mode::Poly) if private => {
                let screen = self.view(db, "l:oa:1", private);
                let calls = vec![self.page_call(m, screen), prompt_call(m.chat, Mode::Poly)];
                return self.answered(db, m, calls).map(Some);
            }
            Ask::Wallet(query) if !query.trim().is_empty() => {
                let Some(settings) = self.settings.clone() else {
                    return Ok(None);
                };
                let found = read(db, |c| crate::review::wallets_named(c, &settings.1, query))?;
                match found.as_slice() {
                    // None or several: the answer in words says how to go on.
                    [id] => wallet_view(id),
                    _ => return Ok(None),
                }
            }
            Ask::Manage => "l:pn:1".to_owned(),
            Ask::Page(Page::List) if private => "l:pa:1".to_owned(),
            Ask::WalletRatios if private => "l:rn:1".to_owned(),
            Ask::Deleted => "d:1".to_owned(),
            Ask::Tracking(filter) => {
                let (filter, page) = crate::net_pos::parse_filter_and_page(filter);
                match filter.as_str() {
                    "" => format!("t:{page}"),
                    filter => format!("t:{page}:{filter}"),
                }
            }
            Ask::Gaps(arg) => {
                format!("g:{}", crate::net_pos::parse_filter_and_page(arg).1)
            }
            Ask::Positions => "p:1".to_owned(),
            Ask::Monitor => "m:1".to_owned(),
            Ask::RiskView => "r:1".to_owned(),
            _ => return Ok(None),
        };
        let screen = self.view(db, &view, private);
        let calls = vec![self.page_call(m, screen)];
        self.answered(db, m, calls).map(Some)
    }

    /// The card for the accounts in a message: one of them, or several at once. None when it
    /// has no whole address, or is wrong in a way that words explain better.
    fn card_for(
        &self,
        db: &mut Connection,
        m: &Heard,
        poly: bool,
        time: i64,
    ) -> Result<Option<Vec<Call>>> {
        let Some(read_in) = accounts_in(addresses(m.text), poly) else {
            return Ok(None);
        };
        let opened = read(db, |c| {
            let desk = self.desk(c, m.user, time)?;
            let Written {
                poly,
                mut rows,
                skipped,
            } = read_in;
            let card = match rows.len() {
                1 => {
                    let row = rows.remove(0);
                    let card = AccountCard::open(&desk, poly, &row.address, Some(Wish::Follow))?;
                    Card::Account(Box::new(card.written(&row.name, row.ratio, skipped)))
                }
                _ => Card::Batch(Box::new(BatchCard::open(&desk, poly, rows, skipped)?)),
            };
            let mut s = Session::new(&desk, card, m.chat, 0)?;
            let screen = s.draw(&desk)?;
            Ok((s, screen))
        })?;
        let (s, screen) = opened;
        self.opened(db, s, &screen, None, time, |c| self.first_and_last(c, m))
            .map(Some)
    }
    /// The card with the settings for everybody, on the page `tab`.
    fn control_for(
        &self,
        db: &mut Connection,
        m: &Heard,
        tab: &str,
        time: i64,
    ) -> Result<Vec<Call>> {
        let (s, screen) = self.control(db, m.chat, m.user, tab, time)?;
        self.opened(db, s, &screen, None, time, |c| self.first_and_last(c, m))
    }
    fn control(
        &self,
        db: &mut Connection,
        chat: i64,
        user: i64,
        tab: &str,
        time: i64,
    ) -> Result<(Session, Screen)> {
        read(db, |c| {
            let desk = self.desk(c, user, time)?;
            let card = Card::Control(Box::new(ControlCard::open(&desk, tab)?));
            let mut s = Session::new(&desk, card, chat, 0)?;
            let screen = s.draw(&desk)?;
            Ok((s, screen))
        })
    }

    /// A button that names an account: under an alert, in a list or on a receipt. `rest` is
    /// what to do, the address, and where to return to.
    pub(super) fn account_tapped(
        &self,
        db: &mut Connection,
        tap: &Tap,
        poly: bool,
        rest: &str,
    ) -> Result<Vec<Call>> {
        let (_, w) = self.settings.as_deref().context("缺少设置")?;
        let mut parts = rest.splitn(3, ':');
        let (what, hex) = (
            parts.next().unwrap_or_default(),
            parts.next().unwrap_or_default(),
        );
        let back = parts.next();
        let gone = || Ok(vec![answer(tap.id, "这个按钮已经失效了", true)]);
        let Ok(address) = crate::units::address(&format!("0x{hex}")) else {
            return gone();
        };
        let id = wallet_id(poly, &address);
        // Out of an alert a new message opens, so that the alert stays as it was told.
        let (wish, page, over) = match what {
            "e" => (None, "", true),
            "F" => (Some(Wish::Follow), "", true),
            "S" => (Some(Wish::Stop), "", true),
            "f" => (Some(Wish::Follow), "", false),
            "w" => (Some(Wish::Watch), "", false),
            "c" => (None, "", false),
            "m" => (None, "mute", false),
            "d" => {
                let screen = self.view(db, &wallet_view(&id), true);
                return Ok(vec![answer(tap.id, "", false), send(tap.chat, &screen)]);
            }
            "r" => return self.restore_tapped(db, tap, &address, back),
            "k" | "v" if !poly => {
                return self.done_by_tap(db, tap, |c| {
                    awake(c, w, &address, what == "k", tap.user, tap.time)
                });
            }
            _ => return gone(),
        };
        let opened = read(db, |c| {
            let desk = self.desk(c, tap.user, tap.time)?;
            let card = AccountCard::open(&desk, poly, &address, wish)?;
            // Only an account that is watched here can be muted.
            let mute = page == "mute" && card.can_mute();
            let mut s = Session::new(&desk, Card::Account(Box::new(card)), tap.chat, 0)?;
            if mute {
                s.head.page = page.to_owned();
            }
            s.head.back = match back {
                Some("w") => Some(wallet_view(&id)),
                Some(view) => Some(view.to_owned()),
                None => None,
            };
            let screen = s.draw(&desk)?;
            Ok((s, screen))
        })?;
        self.opened_by_tap(db, tap, opened.0, &opened.1, over)
    }
    /// The card that brings a deleted account back.
    fn restore_tapped(
        &self,
        db: &mut Connection,
        tap: &Tap,
        address: &str,
        back: Option<&str>,
    ) -> Result<Vec<Call>> {
        let opened = read(db, |c| {
            let desk = self.desk(c, tap.user, tap.time)?;
            let Some(card) = RestoreCard::open(&desk, address)? else {
                return Ok(None);
            };
            let mut s = Session::new(&desk, Card::Restore(card), tap.chat, 0)?;
            s.head.back = Some(back.unwrap_or("d:1").to_owned());
            let screen = s.draw(&desk)?;
            Ok(Some((s, screen)))
        })?;
        match opened {
            Some((s, screen)) => self.opened_by_tap(db, tap, s, &screen, true),
            None => Ok(vec![answer(
                tap.id,
                "它已经不在已删除列表里了，可能在别处恢复了",
                true,
            )]),
        }
    }
    /// A button that opens something that is about no single account. `over` shows it in the
    /// place of the message with the button.
    pub(super) fn opener_tapped(
        &self,
        db: &mut Connection,
        tap: &Tap,
        over: bool,
        what: &str,
    ) -> Result<Vec<Call>> {
        match what {
            "1" | "2" | "2b" | "3" => {
                let (s, screen) = self.control(db, tap.chat, tap.user, what, tap.time)?;
                self.opened_by_tap(db, tap, s, &screen, over)
            }
            "x" => {
                let screen = self.view(db, "x:1", true);
                Ok(vec![answer(tap.id, "", false), send(tap.chat, &screen)])
            }
            "a" => Ok(vec![
                answer(tap.id, "", false),
                prompt_call(tap.chat, Mode::Follow),
            ]),
            "b" => Ok(vec![
                answer(tap.id, "", false),
                prompt_call(tap.chat, Mode::Poly),
            ]),
            _ => match what.strip_prefix("t:") {
                Some(rest) => self.takeover_tapped(db, tap, rest),
                None => Ok(vec![answer(tap.id, "这个按钮已经失效了", true)]),
            },
        }
    }
    /// The card that takes over a holding that waits for its next round.
    fn takeover_tapped(&self, db: &mut Connection, tap: &Tap, rest: &str) -> Result<Vec<Call>> {
        let (name, page) = rest.split_once(':').unwrap_or((rest, "1"));
        let opened = read(db, |c| {
            let desk = self.desk(c, tap.user, tap.time)?;
            let all = crate::net_pos::list_active(c)?;
            let Some(st) = all
                .iter()
                .find(|st| st.waiting_new_round && waiting_key(st) == name)
            else {
                return Ok(Err("它已经不在等待新轮了，不用接管".to_owned()));
            };
            let card = TakeoverCard::new(st);
            let mut s = Session::new(&desk, Card::Takeover(card), tap.chat, tap.message)?;
            s.head.back = Some(format!("t:{page}"));
            // The preview belongs to this card alone, whose token is only known now.
            if let Err(why) = refused(s.rebase(&desk))? {
                return Ok(Err(why));
            }
            let screen = s.draw(&desk)?;
            Ok(Ok((s, screen)))
        })?;
        match opened {
            Ok((s, screen)) => self.opened_by_tap(db, tap, s, &screen, true),
            Err(why) => Ok(vec![answer(tap.id, &why, true)]),
        }
    }
}
/// The view of one account.
fn wallet_view(id: &str) -> String {
    let address = crate::poly::address_of(id);
    let site = if address.is_some() { 'W' } else { 'w' };
    let hex = address.unwrap_or(id).trim_start_matches("0x");
    format!("{site}:{hex}")
}
/// Runs a reading, with a bug in it turned into an error.
fn catch_up<T>(f: impl FnOnce() -> Result<T>) -> Result<T> {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(f))
        .unwrap_or_else(|_| Err(anyhow::anyhow!("程序出错")))
}
/// Puts an account in front of the queue of what is looked at, as /wake and /refresh do.
fn awake(
    c: &Connection,
    w: &Watchlist,
    address: &str,
    wake: bool,
    user: i64,
    time: i64,
) -> Result<String> {
    if !Graph::load(c, w)?.accounts.contains_key(address) {
        return Ok("它不在观察名单里".into());
    }
    if wake {
        let why = format!("Telegram 手动唤醒（用户 {user}）");
        crate::tier::wake_wallet(c, address, &why, "manual", time, false)?;
        Ok("已唤醒，马上重新核对余额、持仓和最近成交".into())
    } else {
        crate::tier::request_refresh(c, address, &format!("telegram:{user}"), time)?;
        Ok("已排到最前面，马上核对余额、持仓和最近成交".into())
    }
}
/// The short question for addresses whose reply box opens by itself.
fn prompt_call(chat: i64, mode: Mode) -> Call {
    let what = match mode {
        Mode::Poly => {
            "填账号的交易地址，就是 polymarket.com/profile/ 后面那个，也可以直接发主页链接。"
        }
        _ => "也可以直接发 Predict 或 Polymarket 的主页链接。",
    };
    let screen = Screen {
        text: format!(
            "{}。\n一行一个，后面可以写备注和比例，如：0x地址 备注 3%。\n{what}\n发来后会弹出卡片，确认才保存。",
            mode.prompt()
        ),
        rows: vec![],
    };
    let mut call = send(chat, &screen);
    call.body["reply_markup"] = json!({
        "force_reply": true,
        "input_field_placeholder": "0x 地址 备注 3%",
    });
    call.after = After::Prompt(mode);
    call
}
/// The accounts in a text, with what is written next to each.
struct Written {
    poly: bool,
    rows: Vec<Row>,
    skipped: Vec<String>,
}
/// Reads them. A link to polymarket.com says which site they are on, else `poly` does. None
/// without a whole address, or with a ratio that cannot be read: words explain that better.
fn accounts_in(text: &str, poly: bool) -> Option<Written> {
    let poly = poly || crate::poly::has_link(text);
    let (body, ratios) = split_ratios_by(text, address_on(poly)).ok()?;
    let (items, skipped) = match poly {
        true => crate::poly::parse(&body, true),
        false => follow::parse(&body, true),
    };
    if items.is_empty() {
        return None;
    }
    let rows = items
        .into_iter()
        .map(|item| {
            let ratio = ratios.iter().find(|(a, _)| *a == item.address);
            Row {
                ratio: ratio.map(|(_, ratio)| *ratio),
                address: item.address,
                name: item.name,
            }
        })
        .collect();
    Some(Written {
        poly,
        rows,
        skipped,
    })
}

/// Pasted accounts of which some are no whole addresses. Text that only happens to have an
/// address in it asks for nothing.
pub(super) fn pasted(text: &str) -> Option<Ask> {
    if text.trim_start().starts_with('/') {
        return None;
    }
    let found = accounts_in(text, false)?;
    let like_one = |word: &String| word.starts_with("0x") || word.contains("://");
    let mode = match found.poly {
        true => Mode::Poly,
        false => Mode::Follow,
    };
    found
        .skipped
        .iter()
        .all(like_one)
        .then_some(Ask::Paste(mode))
}

/// The card that takes over a holding that the account had before it was followed.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct TakeoverCard {
    market: String,
    wallet: String,
    dir: Direction,
    /// How, as `manual_takeover_checked` names it.
    mode: String,
    /// Its preview, which the save is held to.
    preview: Value,
}
impl TakeoverCard {
    fn new(st: &NetTrackState) -> Self {
        Self {
            market: st.market.clone(),
            wallet: st.wallet.clone(),
            dir: st.dir,
            mode: "future_only".into(),
            preview: Value::Null,
        }
    }
    /// Ties a preview to this person, this chat and this card.
    fn session(head: &Head) -> String {
        crate::protocol::keccak(format!("tg:{}:{}:{}", head.chat, head.user, head.token))
    }
    pub(super) fn rebase(&mut self, desk: &Desk, head: &Head) -> Result<()> {
        self.preview = crate::net_pos::manual_takeover_checked(
            desk.c,
            desk.cfg,
            &self.market,
            &self.wallet,
            self.dir,
            &self.mode,
            true,
            &Self::session(head),
            None,
            desk.time,
        )?;
        Ok(())
    }
    pub(super) fn screen(&self, desk: &Desk, head: &Head) -> Result<Screen> {
        let pv = &self.preview;
        let shares = |key: &str| {
            serde_json::from_value::<Amount>(pv[key].clone()).map_or_else(|_| "—".to_owned(), short)
        };
        let allowed = pv["allow_manual_takeover"] == true;
        let full = self.mode == "full_sync";
        let mut s = format!(
            "{}\n{}\n市场 {} · {} · 比例 {}\n\n目标净持仓 {} 份，我方策略持仓 {} 份\n按比例该持有 {} 份\n\n接管方式：{}",
            desk.head("手动接管")?,
            pv["name"].as_str().unwrap_or(&self.wallet),
            self.market,
            self.dir.cn(),
            pv["ratio_pct"].as_str().unwrap_or("—"),
            shares("target_qty"),
            shares("our_qty"),
            shares("full_target_desired_qty"),
            pv["mode_cn"].as_str().unwrap_or(&self.mode),
        );
        for line in pv["warnings"].as_array().into_iter().flatten() {
            s.push_str(&format!("\n⚠️ {}", line.as_str().unwrap_or_default()));
        }
        let mut rows = vec![vec![
            key(picked("只跟后续新增", !full), head.code("set.future_only")),
            key(picked("补齐到完整差额", full), head.code("set.full_sync")),
        ]];
        if !allowed {
            rows.push(vec![key("⚙️ 去打开“允许手动接管”", "o:2b")]);
        }
        rows.push(vec![key("🔄 重新预览", head.code("again"))]);
        rows.push(match allowed {
            true => vec![head.confirm("✅ 确认接管", "ok"), head.close()],
            false => vec![head.close()],
        });
        Ok(Screen { text: s, rows })
    }
    pub(super) fn tap(&mut self, what: &str, with: &str) -> Result<Step> {
        // A preview holds for a minute and for one way of doing it, so each is a new one.
        Ok(match (what, with) {
            ("ok", picture) => Step::Save {
                what: "ok",
                picture: picture.parse().unwrap_or(0),
            },
            ("set", mode @ ("future_only" | "full_sync")) => {
                self.mode = mode.to_owned();
                Step::Anew
            }
            ("again", _) => Step::Anew,
            _ => Step::Refuse("这个按钮已经失效了".into()),
        })
    }
    pub(super) fn commit(&self, desk: &Desk, head: &Head) -> Result<Screen> {
        let pv = &self.preview;
        let part = |key: &str| serde_json::from_value::<Amount>(pv[key].clone()).ok();
        let snapshot = crate::net_pos::TakeoverSnapshot {
            snapshot_token: pv["snapshot_token"].as_str().unwrap_or_default().to_owned(),
            session_hash: Self::session(head),
            round_id: pv["round_id"].as_u64().and_then(|n| u32::try_from(n).ok()),
            preview_ms: pv["preview_ms"].as_i64(),
            expires_ms: pv["expires_ms"].as_i64(),
            target_qty: part("target_qty"),
            our_qty: part("our_qty"),
            ratio: part("ratio"),
            risk_version: pv["risk_version"].as_u64(),
        };
        let done = crate::net_pos::manual_takeover_checked(
            desk.c,
            desk.cfg,
            &self.market,
            &self.wallet,
            self.dir,
            &self.mode,
            false,
            &Self::session(head),
            Some(&snapshot),
            desk.time,
        )?;
        let how = done["mode_cn"].as_str().unwrap_or(&self.mode).to_owned();
        let about = format!("{}:{}:{}", self.market, self.wallet, self.dir);
        noted(desk, "takeover", &about, std::slice::from_ref(&how))?;
        Ok(Screen {
            text: format!(
                "{}\n✅ 已接管：{}，市场 {} · {}\n方式：{how}\n\n不会马上下单，等对方下一次合格的主动买入，按全部风控执行。",
                desk.head("手动接管")?,
                done["name"].as_str().unwrap_or(&self.wallet),
                self.market,
                self.dir.cn(),
            ),
            rows: vec![vec![key("📊 净持仓跟踪", "v:t:1")]],
        })
    }
}
