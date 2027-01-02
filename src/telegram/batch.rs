//! The card for several accounts pasted at once, and the one that brings a deleted account
//! back.
use super::*;
use serde::{Deserialize, Serialize};

/// The ratios that a batch gives its accounts.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) enum Ratios {
    /// The one written on the line of each, and whatever it has now without one.
    Written,
    /// The one for everybody: no account of the batch keeps one of its own.
    Global,
    All(Amount),
}
/// One account of a batch.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct Row {
    pub(super) address: String,
    pub(super) name: String,
    /// Written on its line.
    pub(super) ratio: Option<Amount>,
}
/// Several accounts, treated alike.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct BatchCard {
    pub(super) poly: bool,
    follow: bool,
    pub(super) rows: Vec<Row>,
    /// Words of the message that were no address.
    skipped: Vec<String>,
    ratios: Ratios,
    /// What the draft was worked out against, see `Known`.
    list: String,
    rules: String,
}
/// What saving a batch would do.
struct Effect {
    lines: Vec<String>,
    problems: Vec<String>,
    /// The accounts that change a list.
    save: Vec<Item>,
    /// The ratio each gets, by its id. None takes its own away.
    ratios: Vec<(String, Option<Amount>)>,
    /// Accounts of this site followed afterwards.
    count: usize,
}
const QUICK: [&str; 5] = ["1%", "2%", "3%", "5%", "10%"];

impl BatchCard {
    pub(super) fn open(desk: &Desk, poly: bool, rows: Vec<Row>, bad: Vec<String>) -> Result<Self> {
        let (list, rules) = revisions(desk, poly)?;
        Ok(Self {
            poly,
            follow: true,
            rows,
            skipped: bad,
            ratios: Ratios::Written,
            list,
            rules,
        })
    }
    pub(super) fn rebase(&mut self, desk: &Desk) -> Result<()> {
        (self.list, self.rules) = revisions(desk, self.poly)?;
        Ok(())
    }
    fn most(&self) -> usize {
        match self.poly {
            true => crate::poly::MOST,
            false => follow::MOST_ITEMS,
        }
    }
    fn items(&self) -> Vec<Item> {
        let item = |row: &Row| Item {
            address: row.address.clone(),
            follow: self.follow,
            name: row.name.clone(),
        };
        self.rows.iter().map(item).collect()
    }
    /// The ratio the batch gives this account: None leaves it as it is.
    fn ratio(&self, row: &Row) -> Option<Option<Amount>> {
        match self.ratios {
            _ if !self.follow => None,
            Ratios::Written => row.ratio.map(Some),
            Ratios::Global => Some(None),
            Ratios::All(ratio) => Some(Some(ratio)),
        }
    }
    fn effect(&self, desk: &Desk) -> Result<Effect> {
        let (c, cfg, w, time) = (desk.c, desk.cfg, desk.w, desk.time);
        let items = self.items();
        let p = match self.poly {
            true => crate::poly::preview(c, cfg, &items, false, time)?,
            false => follow::preview(c, cfg, w, &items, false)?,
        };
        let mut e = Effect {
            lines: p.lines,
            problems: p.problems,
            save: p.save,
            ratios: vec![],
            count: p.count,
        };
        if self.rows.len() > self.most() {
            e.problems.push(format!(
                "一次最多 {} 个地址，这次有 {} 个，请分几次发送",
                self.most(),
                self.rows.len()
            ));
            return Ok(e);
        }
        // The preview of the follow list says so by itself.
        if self.poly && !follow::editable(c)? {
            e.problems.push(OLD_VERSION.into());
        }
        // Only an account that can be saved gets a ratio.
        let able: BTreeSet<String> = match self.poly {
            true => poly_savable(c, &e.save)?.into_keys().collect(),
            false => follow::savable(c, cfg, w, &items)?.into_keys().collect(),
        };
        for (n, row) in self.rows.iter().enumerate() {
            let Some(ratio) = self.ratio(row).filter(|_| able.contains(&row.address)) else {
                continue;
            };
            let id = wallet_id(self.poly, &row.address);
            let pv = risk::preview_wallet_ratio_change(c, cfg, &id, ratio, "next_trade", time);
            let said = match pv {
                Ok(pv) if pv["unchanged"].as_bool() == Some(true) => continue,
                Ok(pv) => {
                    e.ratios.push((id, ratio));
                    format!(
                        "比例 {} → {}",
                        pv["old_ratio_cn"].as_str().unwrap_or("—"),
                        pv["new_ratio_cn"].as_str().unwrap_or("—")
                    )
                }
                Err(err) => match err.downcast_ref::<Refused>() {
                    Some(why) => {
                        e.problems
                            .push(format!("{} 的比例：{}", row.address, why.0));
                        continue;
                    }
                    None => return Err(err),
                },
            };
            if let Some(line) = e.lines.get_mut(n) {
                // Its place on the list stays, and its ratio does not.
                *line = format!("{}（{said}）", line.replace("，没有改动", ""));
            }
        }
        Ok(e)
    }

    pub(super) fn screen(&self, desk: &Desk, head: &Head) -> Result<Screen> {
        let e = self.effect(desk)?;
        let site = if self.poly { "Polymarket" } else { "Predict" };
        let changed = self
            .rows
            .iter()
            .filter(|row| {
                let id = wallet_id(self.poly, &row.address);
                e.save.iter().any(|item| item.address == row.address)
                    || e.ratios.iter().any(|(known, _)| *known == id)
            })
            .count();
        let risk = Risk::load(desk.c, desk.cfg)?;
        let all = risk.effective_ratio_info(None).display_cn();
        let ratios = match self.ratios {
            _ if !self.follow => "只观察的账号不下单，不用比例".to_owned(),
            Ratios::Written => match self.rows.iter().filter(|r| r.ratio.is_some()).count() {
                0 => format!("新账号用 {all}，已经有单独比例的不变"),
                n => format!("{n} 个按各行写的，其余用 {all} 或它现在的单独比例"),
            },
            Ratios::Global => format!("全部用 {all}，原来有单独比例的取消"),
            Ratios::All(ratio) => format!("全部单独设成 {}", risk::format_pct(ratio)),
        };
        let mut s = format!(
            "{}\n{site} · {} 个地址，{changed} 个有改动\n动作：{}\n比例：{ratios}\n",
            desk.head("批量配置")?,
            self.rows.len(),
            if self.follow { "跟单" } else { "只观察" },
        );
        for (n, line) in e.lines.iter().enumerate() {
            s.push_str(&format!("\n{}. {line}", n + 1));
        }
        if !self.skipped.is_empty() {
            s.push_str(&format!(
                "\n\n不是完整的地址，已跳过 {} 处：{}",
                self.skipped.len(),
                self.skipped.join("、")
            ));
        }
        if !e.problems.is_empty() {
            s.push_str(&format!("\n\n⛔ 现在不能保存：{}", e.problems.join("；")));
        } else if e.save.is_empty() && e.ratios.is_empty() {
            s.push_str("\n\n没有需要保存的改动。");
        } else {
            s.push_str(&format!("\n\n保存后跟单 {} 个账号", e.count));
            s.push_str(match (self.follow, desk.live()?) {
                (true, true) => "，满足跟单条件时用执行钱包的真钱下单。",
                _ => "。",
            });
            if self.poly && self.follow {
                s.push_str(&format!(
                    "\n⚠️ {}",
                    crate::poly::terms(desk.cfg, desk.live()?, true, false)
                ));
            }
        }
        let can = e.problems.is_empty() && !(e.save.is_empty() && e.ratios.is_empty());
        let mut screen = Screen {
            text: s,
            rows: self.buttons(head),
        };
        let mut last = vec![head.close()];
        // Never let a person confirm addresses that Telegram would cut off.
        if !screen.fits(head) {
            screen.text = format!(
                "{}\n这次有 {} 个地址，清单超过一条消息的长度，显示不全，所以不能确认，也没有保存任何改动。请分批发送，建议每次 20 个以内。",
                desk.head("批量配置")?,
                self.rows.len()
            );
            screen.rows.clear();
        } else if can {
            last.insert(0, head.confirm("✅ 确认批量保存", "ok"));
        }
        screen.rows.push(last);
        Ok(screen)
    }
    fn buttons(&self, head: &Head) -> Vec<Vec<Button>> {
        let mut rows = vec![
            vec![
                key(picked("Predict", !self.poly), head.code("site.a")),
                key(picked("Poly", self.poly), head.code("site.p")),
            ],
            vec![
                key(picked("🟢 批量跟单", self.follow), head.code("act.f")),
                key(picked("👀 批量只观察", !self.follow), head.code("act.w")),
            ],
        ];
        if self.follow {
            let is = |ratios: Ratios| self.ratios == ratios;
            rows.push(vec![
                key(
                    picked("按各行写的", is(Ratios::Written)),
                    head.code("set.own"),
                ),
                key(
                    picked("全部用全局", is(Ratios::Global)),
                    head.code("set.all"),
                ),
            ]);
            let mut each: Vec<Button> = QUICK
                .iter()
                .map(|text| {
                    let on = parse_ratio(text).is_ok_and(|v| is(Ratios::All(v)));
                    key(picked(text, on), head.code(&format!("set.{text}")))
                })
                .collect();
            let other = match self.ratios {
                Ratios::All(v) if !QUICK.iter().any(|t| parse_ratio(t) == Ok(v)) => {
                    format!("✓ ✏️ {}", risk::format_pct(v))
                }
                _ => "✏️ 自定义".into(),
            };
            each.push(key(other, head.code("ask.ra")));
            rows.extend(in_rows(each, 3));
        }
        rows
    }
    pub(super) fn tap(&mut self, desk: &Desk, what: &str, with: &str) -> Result<Step> {
        Ok(match (what, with) {
            ("ok", picture) => Step::Save {
                what: "ok",
                picture: picture.parse().unwrap_or(0),
            },
            ("site", site) => {
                self.poly = site == "p";
                self.rebase(desk)?;
                Step::Show
            }
            ("act", act) => {
                self.follow = act == "f";
                Step::Show
            }
            ("set", "own") => {
                self.ratios = Ratios::Written;
                Step::Show
            }
            ("set", "all") => {
                self.ratios = Ratios::Global;
                Step::Show
            }
            ("set", text) => match parse_ratio(text) {
                Ok(ratio) if ratio > ZERO => {
                    self.ratios = Ratios::All(ratio);
                    Step::Show
                }
                _ => Step::Refuse("这个按钮已经失效了".into()),
            },
            ("ask", field) => match self.question(field) {
                Some(question) => Step::Ask(question),
                None => Step::Refuse("这个按钮已经失效了".into()),
            },
            _ => Step::Refuse("这个按钮已经失效了".into()),
        })
    }
    pub(super) fn question(&self, field: &str) -> Option<Question> {
        (field == "ra").then(|| Question {
            field: field.to_owned(),
            text: "回复这一批账号统一用的跟单比例，要带 %，如 2.5%。".into(),
            hint: "如 2.5%".into(),
        })
    }
    pub(super) fn typed(
        &mut self,
        field: &str,
        text: &str,
    ) -> Result<std::result::Result<(), String>> {
        if field != "ra" {
            return Ok(Err(GONE_FIELD.into()));
        }
        if says_default(text) {
            self.ratios = Ratios::Global;
            return Ok(Ok(()));
        }
        Ok(match parse_ratio(text) {
            Ok(ratio) if ratio > ZERO => {
                self.ratios = Ratios::All(ratio);
                Ok(())
            }
            Ok(_) => Err("跟单比例不能为 0。不想跟它们，就选“批量只观察”。".into()),
            Err(why) => Err(why),
        })
    }
    pub(super) fn commit(&self, desk: &Desk) -> Result<Screen> {
        let (c, cfg, w, time) = (desk.c, desk.cfg, desk.w, desk.time);
        if revisions(desk, self.poly)? != (self.list.clone(), self.rules.clone()) {
            bail!(Refused("名单或风控刚才在别处改过".into()));
        }
        let e = self.effect(desk)?;
        if !e.problems.is_empty() {
            bail!(Refused(e.problems.join("；")));
        }
        if e.save.is_empty() && e.ratios.is_empty() {
            bail!(Refused("没有需要保存的改动".into()));
        }
        let by = By::Telegram(desk.user);
        if !e.save.is_empty() {
            if self.poly {
                crate::poly::change(c, cfg, &e.save, false, by, time, &self.list)?;
            } else {
                follow::change_checked(c, cfg, w, &e.save, by, time, &self.list)?;
            }
        }
        for (id, ratio) in &e.ratios {
            // Each save moves the revision. The one the person saw was checked above.
            let now = risk::wallet_ratio_revision(c, cfg)?;
            let who = format!("Telegram 用户 {}", desk.user);
            risk::set_wallet_ratio_checked(c, cfg, id, *ratio, "next_trade", &now, &who, time)?;
        }
        let site = if self.poly { "Polymarket" } else { "Predict" };
        noted(desk, "batch", site, &e.lines)?;
        let mut s = format!(
            "{}\n✅ 已保存生效，下一笔决策起按新的来。\n{site} · 现在跟单 {} 个账号\n",
            desk.head("批量配置")?,
            e.count
        );
        for (n, line) in e.lines.iter().enumerate() {
            s.push_str(&format!("\n{}. {line}", n + 1));
        }
        let tab = if self.poly { "v:l:on:1" } else { "v:l:pn:1" };
        Ok(Screen {
            text: s,
            rows: vec![vec![key("📋 钱包管理", tab)]],
        })
    }
}
/// Names the lists and the settings as they are, so that a change is saved to no others.
fn revisions(desk: &Desk, poly: bool) -> Result<(String, String)> {
    let (c, cfg) = (desk.c, desk.cfg);
    let list = match poly {
        true => crate::poly::revision(&crate::poly::accounts(c)?)?,
        false => follow::revision(c, cfg, desk.w)?,
    };
    Ok((list, risk::wallet_ratio_revision(c, cfg)?))
}

/// The card of one deleted account.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct RestoreCard {
    pub(super) address: String,
    name: String,
    deleted_ms: i64,
    list: String,
}
impl RestoreCard {
    /// None when the account is not among the deleted ones any more.
    pub(super) fn open(desk: &Desk, address: &str) -> Result<Option<Self>> {
        let Some(was) = follow::deleted(desk.c)?.remove(address) else {
            return Ok(None);
        };
        Ok(Some(Self {
            address: address.to_owned(),
            name: crate::units::clip(was.name.trim(), follow::NAME),
            deleted_ms: was.deleted_ms,
            list: follow::revision(desk.c, desk.cfg, desk.w)?,
        }))
    }
    pub(super) fn rebase(&mut self, desk: &Desk) -> Result<()> {
        let Some(now) = Self::open(desk, &self.address)? else {
            bail!(Refused("它已经不在已删除列表里了".into()));
        };
        *self = now;
        Ok(())
    }
    pub(super) fn screen(&self, desk: &Desk, head: &Head) -> Result<Screen> {
        let deleted = match self.deleted_ms {
            0 => "时间不详".to_owned(),
            ms => crate::units::format_activity_bjt(desk.time, ms),
        };
        Ok(Screen {
            text: format!(
                "{}\n{}{}\n{deleted} 删除\n\n恢复后只观察，不会自己跟单。它以前的单独设置在删除时已经清掉。要跟单，恢复后再配置。",
                desk.head("恢复账号")?,
                match self.name.as_str() {
                    "" => String::new(),
                    name => format!("{name}\n"),
                },
                crate::poly::shown(&self.address),
            ),
            rows: vec![vec![head.confirm("♻️ 恢复为只观察", "ok"), head.close()]],
        })
    }
    pub(super) fn tap(&mut self, what: &str, with: &str) -> Result<Step> {
        Ok(match what {
            "ok" => Step::Save {
                what: "ok",
                picture: with.parse().unwrap_or(0),
            },
            _ => Step::Refuse("这个按钮已经失效了".into()),
        })
    }
    pub(super) fn commit(&self, desk: &Desk) -> Result<Screen> {
        let one = [self.address.clone()];
        let by = By::Telegram(desk.user);
        let (c, cfg, w) = (desk.c, desk.cfg, desk.w);
        let lines = follow::restore_deleted_checked(c, cfg, w, &one, by, desk.time, &self.list)?;
        noted(desk, "restore", &self.address, &lines)?;
        Ok(Screen {
            text: format!("{}\n✅ {}", desk.head("恢复账号")?, lines.join("\n")),
            rows: vec![
                vec![
                    key(
                        "⚙️ 配置 / 跟单",
                        account_code("e", false, &self.address, None),
                    ),
                    key("🗑 已删除列表", "v:d:1"),
                ],
                vec![home(false, &self.address)],
            ],
        })
    }
}
