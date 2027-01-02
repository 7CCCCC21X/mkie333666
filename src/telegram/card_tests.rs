//! The cards and the pages with buttons, as the person in the chat sees them: a ledger in
//! memory, and a chat that takes the calls of the bot in the place of Telegram.
use super::{
    tests::{answered, api_server, asked, dm, follow_bot, own_ratio, test_bot},
    *,
};
use crate::{
    engine::Engine,
    net_pos::NetTrackState,
    orders::{Portfolio, Position},
    protocol::{Direction, Side},
    risk::{CopyMode, SizingMode, WalletRule},
    tier::TierConfig,
};
use std::collections::BTreeMap;

const ONE_ADDRESS: &str = "0x00000000000000000000000000000000000000ab";
const PERSON: i64 = 7;
const GROUP: i64 = -17;

/// What the chat shows of one message.
#[derive(Clone, Debug, Default)]
struct Shown {
    text: String,
    /// Each button as its label and its code, or its address.
    rows: Vec<Vec<(String, String)>>,
    reply_box: bool,
}
/// A chat with the bot.
struct Chat {
    bot: Bot,
    c: Connection,
    cfg: Config,
    w: Watchlist,
    /// The chat and who writes in it.
    chat: i64,
    user: i64,
    next: i64,
    shown: BTreeMap<i64, Shown>,
    /// What the last tap was answered with, and whether it has to be closed.
    said: Option<(String, bool)>,
    thumbs: usize,
}
impl Chat {
    fn new() -> Result<Self> {
        let c = db::memory()?;
        let (bot, cfg, w) = follow_bot(&c)?;
        risk::adopt(&c, &cfg, now())?;
        // Everybody is followed with 2 % of their net position.
        let risk = Risk {
            ratio: "0.02".parse()?,
            sizing_mode: SizingMode::TargetNetPosition,
            max_order: "50".parse()?,
            max_market: "200".parse()?,
            loss: "300".parse()?,
            capital: "1000".parse()?,
            ..Risk::of(&cfg)
        };
        db::put(&c, "risk", &risk)?;
        bot.name.set("Predict_Bot".into()).unwrap();
        Ok(Self {
            bot,
            c,
            cfg,
            w,
            chat: PERSON,
            user: PERSON,
            next: 100,
            shown: BTreeMap::new(),
            said: None,
            thumbs: 0,
        })
    }
    /// Does with the calls what Telegram does, and looks at each as strictly.
    fn take(&mut self, calls: Vec<Call>) -> Result<Vec<i64>> {
        let mut new = vec![];
        for call in calls {
            let body = &call.body;
            if call.answers() {
                assert!(self.said.is_none(), "answered twice");
                let text = body["text"].as_str().unwrap_or_default();
                assert!(text.chars().count() <= 200, "{text}");
                self.said = Some((text.to_owned(), body["show_alert"] == true));
                continue;
            }
            assert_eq!(body["chat_id"], self.chat);
            let rows: Vec<Vec<(String, String)>> = body["reply_markup"]["inline_keyboard"]
                .as_array()
                .into_iter()
                .flatten()
                .map(|row| {
                    row.as_array()
                        .unwrap()
                        .iter()
                        .map(|b| {
                            let label = b["text"].as_str().unwrap().to_owned();
                            assert!(!label.is_empty());
                            let to = match b["callback_data"].as_str() {
                                Some(code) => {
                                    let most = if code.starts_with("c:") { 32 } else { 64 };
                                    assert!((1..=most).contains(&code.len()), "{code}");
                                    code
                                }
                                None => {
                                    let url = b["url"].as_str().unwrap();
                                    assert!(url.starts_with("https://"), "{url}");
                                    url
                                }
                            };
                            (label, to.to_owned())
                        })
                        .collect()
                })
                .collect();
            let text = body["text"].as_str().unwrap_or_default().to_owned();
            assert!(text.encode_utf16().count() <= 4096);
            let shown = Shown {
                text,
                rows,
                reply_box: body["reply_markup"]["force_reply"] == true,
            };
            match call.method {
                "sendMessage" => {
                    assert!(!shown.text.is_empty());
                    self.next += 1;
                    let id = self.next;
                    self.shown.insert(id, shown);
                    match call.after {
                        After::Card(token) => self.bot.note(&self.c, Noted::Card(token, id))?,
                        After::Prompt(mode) => {
                            self.bot.note(&self.c, Noted::Prompt(mode, self.chat, id))?;
                        }
                        After::Nothing | After::Told(_) => {}
                    }
                    new.push(id);
                }
                "editMessageText" => {
                    if let After::Told(alerts) = call.after {
                        self.bot.note(&self.c, Noted::Told(self.chat, alerts))?;
                    }
                    assert!(!shown.text.is_empty());
                    let id = body["message_id"].as_i64().unwrap();
                    assert!(self.shown.insert(id, shown).is_some(), "no message {id}");
                }
                "editMessageReplyMarkup" => {
                    let id = body["message_id"].as_i64().unwrap();
                    self.shown.get_mut(&id).unwrap().rows = shown.rows;
                }
                "setMessageReaction" => self.thumbs += 1,
                other => panic!("unexpected method {other}"),
            }
        }
        Ok(new)
    }
    fn place(&self) -> Value {
        match self.chat == self.user {
            true => json!({"id": self.chat, "type": "private"}),
            false => json!({"id": self.chat, "type": "supergroup"}),
        }
    }
    /// Writes `text`, and returns the messages that answer it.
    fn say_all(&mut self, text: &str, to: Option<i64>) -> Result<Vec<i64>> {
        self.next += 1;
        let id = self.next;
        let mut update = json!({"update_id": id, "message": {
            "message_id": id, "chat": self.place(), "from": {"id": self.user}, "text": text}});
        if let Some(to) = to {
            update["message"]["reply_to_message"] = json!({
                "message_id": to,
                "chat": self.place(),
                "from": {"id": 1, "is_bot": true, "username": "Predict_Bot"},
                "text": self.shown[&to].text,
            });
        }
        let calls = self.bot.react(&mut self.c, &update)?;
        self.take(calls)
    }
    /// Writes `text`, which is answered with one message.
    fn say(&mut self, text: &str) -> Result<i64> {
        let new = self.say_all(text, None)?;
        assert_eq!(new.len(), 1, "{text}");
        Ok(new[0])
    }
    /// Taps with this code under a message, and returns what was said over the chat.
    fn press(&mut self, message: i64, code: &str) -> Result<(String, Vec<i64>)> {
        self.next += 1;
        let id = self.next;
        self.press_as(&format!("tap-{id}"), message, code)
    }
    fn press_as(&mut self, tap: &str, message: i64, code: &str) -> Result<(String, Vec<i64>)> {
        let update = json!({"update_id": self.next, "callback_query": {
            "id": tap, "from": {"id": self.user}, "data": code,
            "message": {"message_id": message, "chat": self.place(),
                "from": {"id": 1, "is_bot": true}, "date": 1, "text": "…"}}});
        self.said = None;
        // As the polling loop does.
        let mut calls: Vec<Call> = self.bot.quick(&update).into_iter().collect();
        calls.extend(self.bot.react(&mut self.c, &update)?);
        let new = self.take(calls)?;
        let (text, _) = self.said.clone().unwrap_or_default();
        Ok((text, new))
    }
    fn code(&self, message: i64, label: &str) -> String {
        let shown = &self.shown[&message];
        let all: Vec<&(String, String)> = shown.rows.iter().flatten().collect();
        let found: Vec<_> = all.iter().filter(|(l, _)| l == label).collect();
        let found = match found.is_empty() {
            true => all.iter().filter(|(l, _)| l.contains(label)).collect(),
            false => found,
        };
        assert_eq!(found.len(), 1, "“{label}” in {:?}", self.labels(message));
        found[0].1.clone()
    }
    /// Taps the button with this label, or the only one that has it in its label.
    fn tap(&mut self, message: i64, label: &str) -> Result<String> {
        let code = self.code(message, label);
        Ok(self.press(message, &code)?.0)
    }
    /// The same where a new message opens.
    fn tap_new(&mut self, message: i64, label: &str) -> Result<i64> {
        let code = self.code(message, label);
        let (_, new) = self.press(message, &code)?;
        assert_eq!(new.len(), 1, "{label}");
        Ok(new[0])
    }
    fn text(&self, message: i64) -> &str {
        &self.shown[&message].text
    }
    fn labels(&self, message: i64) -> Vec<&str> {
        let rows = &self.shown[&message].rows;
        rows.iter().flatten().map(|(l, _)| l.as_str()).collect()
    }
    fn has(&self, message: i64, label: &str) -> bool {
        self.labels(message).iter().any(|l| l.contains(label))
    }
    fn follows(&self, address: &str) -> Result<bool> {
        Ok(follow::list(&self.c, &self.cfg, &self.w)?.contains(address))
    }
    fn rule(&self, id: &str) -> Result<WalletRule> {
        Ok(risk::wallet_rules(&self.c)?.remove(id).unwrap_or_default())
    }
}

const SECOND: &str = "0x00000000000000000000000000000000000000ac";
const THIRD: &str = "0x00000000000000000000000000000000000000ad";
/// An address as people are shown it.
fn shown(address: &str) -> String {
    crate::units::checksum_address(address).unwrap()
}
fn amount(text: &str) -> Amount {
    text.parse().unwrap()
}
impl Chat {
    /// Everything that a confirmation could change, to tell that nothing has.
    fn state(&self) -> Result<Vec<(String, String)>> {
        let keys = "'follow','follow_auto','muted_accounts','deleted_accounts','account_notes',
            'wallet_rules','risk','risk_version','poly_accounts','tier_config','pause','emergency'";
        let mut q = self.c.prepare(&format!(
            "SELECT key,value FROM kv WHERE key IN ({keys}) OR key LIKE 'net_track:%' ORDER BY key"
        ))?;
        let rows = q.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }
    fn risk(&self) -> Result<Risk> {
        Risk::load(&self.c, &self.cfg)
    }
    fn audits(&self, kind: &str) -> Result<Vec<Value>> {
        let mut q = self
            .c
            .prepare("SELECT data FROM audit WHERE kind=? ORDER BY rowid")?;
        let rows = q.query_map([kind], |r| r.get::<_, String>(0))?;
        rows.map(|row| Ok(serde_json::from_str(&row?)?)).collect()
    }
    /// The card that is in this message.
    fn session(&self, message: i64) -> Result<Session> {
        let mut q = self
            .c
            .prepare("SELECT value FROM kv WHERE key>'tg_card:' AND key<'tg_card;'")?;
        let rows = q.query_map([], |r| r.get::<_, String>(0))?;
        let all: Vec<Session> = rows
            .map(|row| Ok(serde_json::from_str(&row?)?))
            .collect::<Result<_>>()?;
        let here = all.into_iter().filter(|s| s.head.message == message);
        here.max_by_key(|s| (s.head.state == State::Open, s.head.touched_ms))
            .context("no card")
    }
    /// A position that was copied from the account with this id.
    fn hold(&self, id: &str) -> Result<()> {
        let mut all = Portfolio::load(&self.c, &self.cfg, now())?;
        let held: Position = serde_json::from_value(json!({
            "leader": id, "dir": "U", "qty": "20", "basis": "10", "spent": "10", "opens": 1,
            "sold": false, "seq": 1, "leg_cost": "10", "leg_proceeds": "0",
        }))?;
        all.positions.insert("5000001".into(), held);
        all.save(&self.c)
    }
    /// What `id` holds from before it was followed.
    fn waiting(&self, id: &str) -> Result<()> {
        let t = now();
        Engine::verify_target(&self.c, "5000002", id, 1000, [amount("1000"), ZERO], t)?;
        let mut st = NetTrackState::new("5000002", id, Direction::U, t);
        st.waiting_new_round = true;
        st.last_target_qty = amount("1000");
        st.save(&self.c)
    }
}

// ---------------------------------------------------------------- the card of one account

#[test]
fn a_pasted_account_opens_a_card_that_knows_its_site_note_and_ratio() -> Result<()> {
    let mut chat = Chat::new()?;
    let before = chat.state()?;
    let predict = format!("https://predict.fun/zh-cn/portfolio/{}", shown(ONE_ADDRESS));
    let polymarket = format!("https://polymarket.com/profile/{ONE_ADDRESS}?tab=activity");
    for (text, site, share, note) in [
        (format!("{ONE_ADDRESS} 鲸鱼A 3%"), "Predict", "3%", "鲸鱼A"),
        (predict.clone(), "Predict", "", ""),
        (
            format!("/follow {predict} 乙 1.5 %"),
            "Predict",
            "1.5%",
            "乙",
        ),
        (polymarket.clone(), "Polymarket", "", ""),
        (format!("{polymarket} 丙 4%"), "Polymarket", "4%", "丙"),
        // The ratio after an address of Polymarket, which only the other list took before.
        (
            format!("/poly {ONE_ADDRESS} 丁 5%"),
            "Polymarket",
            "5%",
            "丁",
        ),
        // A link to the other site says more than the command.
        (format!("/follow {polymarket}"), "Polymarket", "", ""),
    ] {
        let card = chat.say(&text)?;
        let said = chat.text(card).to_owned();
        assert!(
            said.contains(&format!("\n{}\n", shown(ONE_ADDRESS))),
            "{said}"
        );
        assert!(said.contains(&format!("\n{site} · 新账号\n")), "{said}");
        match share {
            "" => assert!(said.contains(" · 比例 2%（全局）"), "{said}"),
            share => {
                assert!(said.contains(&format!(" · 比例 {share}（单独）")), "{said}");
                assert!(
                    said.contains(&format!("\n• 跟单比例：全局（2%） → {share}")),
                    "{said}"
                );
            }
        }
        assert_eq!(said.contains("\n• 备注："), !note.is_empty(), "{said}");
        assert!(
            note.is_empty() || said.contains(&format!("\n• 备注：{note}")),
            "{said}"
        );
        assert!(chat.has(card, "✅ 确认保存") && chat.has(card, "✓ 🟢 跟单"));
        // Only on Predict can everybody else be dropped for it.
        assert_eq!(chat.has(card, "只跟它"), site == "Predict");
        assert!(!chat.has(card, "屏蔽") && !chat.has(card, "删除"));
    }
    // The example follows the draft.
    let card = chat.say(&format!("{ONE_ADDRESS} 3%"))?;
    assert!(
        chat.text(card)
            .contains("\n例：对方持 10000 份时，理想持仓 300 份"),
        "{}",
        chat.text(card)
    );
    for (button, example) in [
        ("5%", "例：对方持 10000 份时，理想持仓 500 份"),
        ("全局(2%)", "例：对方持 10000 份时，理想持仓 200 份"),
    ] {
        chat.tap(card, button)?;
        assert!(chat.text(card).contains(example), "{}", chat.text(card));
    }
    // The site of a new account can be switched, and the draft goes along.
    chat.tap(card, "10%")?;
    chat.tap(card, "平台")?;
    assert!(chat.text(card).contains("\nPolymarket · 新账号\n"));
    assert!(chat.text(card).contains("比例 10%（单独）") && chat.has(card, "✓ 10%"));
    chat.tap(card, "平台")?;
    assert!(chat.text(card).contains("\nPredict · 新账号\n") && chat.has(card, "✓ 10%"));
    // Words with no address ask for nothing, and nothing at all was saved.
    for text in ["早上好", "3%", "0x1234", "看看这个\n0x1234"] {
        assert!(chat.say_all(text, None)?.is_empty(), "{text}");
    }
    assert_eq!(chat.state()?, before);
    Ok(())
}

#[test]
fn the_buttons_and_commands_that_ask_for_addresses_lead_to_the_card() -> Result<()> {
    let mut chat = Chat::new()?;
    // The button asks in words, as it always did, and the reply opens the card.
    assert!(chat.say_all("添加跟单", None)?.is_empty());
    let (id, body): (String, String) = chat.c.query_row(
        "SELECT id,body FROM alerts WHERE id LIKE '%:ask_follow'",
        [],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    assert!(
        body.contains("回复这条消息，发送要跟单的钱包地址"),
        "{body}"
    );
    assert!(id.starts_with("tg_cmd:local:7:"));
    chat.shown.insert(
        50,
        Shown {
            text: body,
            ..Default::default()
        },
    );
    let new = chat.say_all(&format!("{ONE_ADDRESS} 鲸鱼A"), Some(50))?;
    assert!(chat.text(new[0]).contains("\nPredict · 新账号\n"));
    // `/poly` by itself shows the list, and asks for more with a reply box.
    let new = chat.say_all("/poly", None)?;
    assert!(
        chat.text(new[0]).contains("Poly：0 个"),
        "{}",
        chat.text(new[0])
    );
    assert!(chat.shown[&new[1]].reply_box);
    let card = chat.say_all(&format!("{ONE_ADDRESS} 波利 3%"), Some(new[1]))?;
    assert!(chat.text(card[0]).contains("\nPolymarket · 新账号\n"));
    // So do the buttons of the list.
    for (label, site) in [("添加 Poly 账号", "Polymarket"), ("添加跟单", "Predict")] {
        let ask = chat.tap_new(new[0], label)?;
        assert!(chat.shown[&ask].reply_box);
        let card = chat.say_all(ONE_ADDRESS, Some(ask))?;
        assert!(chat.text(card[0]).contains(&format!("\n{site} · 新账号\n")));
        chat.tap(new[0], "Predict")?;
    }
    Ok(())
}

/// The way in words takes a ratio after an account on Polymarket as well.
#[test]
fn the_words_for_a_poly_account_save_the_ratio_after_it() -> Result<()> {
    let mut chat = Chat::new()?;
    let id = crate::poly::id(ONE_ADDRESS);
    let text = format!("/poly {ONE_ADDRESS} 波利 5%");
    let (reply, keys) = dm(&chat.bot, &mut chat.c, 1, PERSON, &text)?.unwrap();
    assert!(
        reply.contains("\n跟单比例（波利）：2%（全局） → 5%（独立），按目标实时净持仓比例"),
        "{reply}"
    );
    assert_eq!(keys, ["确认跟单 Poly #1", "取消"]);
    assert_eq!(own_ratio(&chat.c, &id)?, None);
    let (reply, _) = dm(&chat.bot, &mut chat.c, 2, PERSON, "确认跟单 Poly #1")?.unwrap();
    assert!(
        reply.contains(
            "已保存。现在跟单 1 个 Poly 账号，只观察 0 个。\n跟单比例（波利（Poly））：5%（独立）"
        ),
        "{reply}"
    );
    assert_eq!(own_ratio(&chat.c, &id)?, Some(amount("0.05")));
    assert_eq!(crate::poly::accounts(&chat.c)?[ONE_ADDRESS].name, "波利");
    // A change of the settings in between is refused, and the list is then not saved either.
    let text = format!("/poly {SECOND} 5%");
    dm(&chat.bot, &mut chat.c, 3, PERSON, &text)?.unwrap();
    let other = Risk {
        max_order: amount("40"),
        ..chat.risk()?
    };
    db::put(&chat.c, "risk", &other)?;
    let (reply, _) = dm(&chat.bot, &mut chat.c, 4, PERSON, "确认跟单 Poly #3")?.unwrap();
    assert!(
        reply.contains("没有保存：跟单比例或风控设置刚被改过"),
        "{reply}"
    );
    assert!(!crate::poly::accounts(&chat.c)?.contains_key(SECOND));
    Ok(())
}

#[test]
fn a_card_goes_from_draft_to_receipt_in_one_save() -> Result<()> {
    let mut chat = Chat::new()?;
    let before = chat.state()?;
    let version = risk::risk_version(&chat.c)?;
    let card = chat.say(ONE_ADDRESS)?;
    // To the other site and back, then everything the card has. What is there for accounts
    // of this site alone is not offered on the other.
    chat.tap(card, "平台")?;
    chat.tap(card, "更多单钱包风控")?;
    assert!(chat.has(card, "漏单补齐") && !chat.has(card, "买入合并等待"));
    assert!(!chat.text(card).contains("买入合并等待"));
    chat.tap(card, "返回主卡片")?;
    chat.tap(card, "平台")?;
    chat.tap(card, "3%")?;
    chat.tap(card, "单笔上限")?;
    chat.tap(card, "20 U")?;
    chat.tap(card, "更多单钱包风控")?;
    chat.tap(card, "单场上限")?;
    chat.tap(card, "100 U")?;
    // A value leads back to the page it was picked from.
    assert!(chat.has(card, "✓ 单场上限：100 U"));
    chat.tap(card, "相对追价上限")?;
    chat.tap(card, "10%")?;
    // Switches go round in place: on, off, as for everybody.
    for (label, next) in [
        ("跟随卖出：全局", "✓ 跟随卖出：开"),
        ("✓ 跟随卖出：开", "✓ 跟随卖出：关"),
        ("✓ 跟随卖出：关", "跟随卖出：全局"),
        ("跟随卖出：全局", "✓ 跟随卖出：开"),
        ("✓ 跟随卖出：开", "✓ 跟随卖出：关"),
        ("漏单补齐：全局", "✓ 漏单补齐：开"),
        ("漏单补齐：开", "✓ 漏单补齐：关"),
    ] {
        chat.tap(card, label)?;
        assert!(chat.labels(card).contains(&next), "{next}");
    }
    chat.tap(card, "买入合并等待：全局")?;
    assert!(chat.has(card, "沿用全局（30 毫秒）"));
    chat.tap(card, "不等")?;
    assert!(chat.has(card, "✓ 买入合并等待：不等"));
    chat.tap(card, "返回主卡片")?;
    assert!(chat.has(card, "更多风控（已设 5 项）"));
    // A note, which is typed, leaves the rest of the draft alone.
    let ask = chat.tap_new(card, "改备注")?;
    assert!(chat.shown[&ask].reply_box && chat.text(ask).contains("最多 32 个字"));
    assert!(chat.say_all("大鲸鱼", Some(ask))?.is_empty());
    assert_eq!(chat.thumbs, 1);
    let changes = [
        "新增账号，并加入跟单",
        "备注：大鲸鱼",
        "跟单比例：全局（2%） → 3%",
        "单笔上限：全局（50 U） → 20 U",
        "单场上限：全局（200 U） → 100 U",
        "相对追价上限：全局（不限） → 10%",
        "跟随卖出：全局（开） → 关",
        "漏单补齐：全局（关） → 关",
        "买入合并等待：全局（30 毫秒） → 不等",
    ];
    let listed = |text: &str| -> Vec<String> {
        text.lines()
            .filter_map(|line| line.strip_prefix("• "))
            .map(str::to_owned)
            .collect()
    };
    assert_eq!(listed(chat.text(card)), changes);
    // Nothing of it is in force before the confirmation.
    assert_eq!(chat.state()?, before);
    assert_eq!(chat.tap(card, "确认保存")?, "已保存生效");
    assert!(chat.follows(ONE_ADDRESS)?);
    let rule = WalletRule {
        ratio: Some(amount("0.03")),
        max_order: Some(amount("20")),
        max_market: Some(amount("100")),
        max_chase_pct: Some(amount("0.1")),
        follow_sell: Some(false),
        catchup_enabled: Some(false),
        buy_quiet_ms: Some(0),
        ..Default::default()
    };
    assert_eq!(chat.rule(ONE_ADDRESS)?, rule);
    assert!(risk::risk_version(&chat.c)? > version);
    assert_eq!(
        crate::monitor::display_name(&chat.c, ONE_ADDRESS)?,
        "大鲸鱼"
    );
    // The same message says what was saved, and cannot save it once more.
    let said = chat.text(card);
    assert!(said.contains("\n✅ 已保存生效"), "{said}");
    assert!(
        said.contains("\n大鲸鱼\n") && said.contains(" · 模拟跟单中\n"),
        "{said}"
    );
    assert!(
        said.contains("\n现在这样跟：\n按目标实时净持仓比例 · 比例 3%（单独）"),
        "{said}"
    );
    assert_eq!(listed(said), changes);
    assert_eq!(
        chat.labels(card),
        ["✏️ 继续修改", "📋 钱包管理", "🌐 打开主页"]
    );
    // Each part of the change is noted the way the console has it, and who made it here.
    assert_eq!(chat.audits("follow")?.last().unwrap()["user"], PERSON);
    assert_eq!(chat.audits("wallet_rule")?.len(), 1);
    let noted = chat.audits("telegram_card")?;
    assert_eq!(noted.len(), 1);
    assert_eq!(
        noted[0],
        json!({"user": PERSON, "card": "account", "about": ONE_ADDRESS, "changes": changes})
    );
    // And goes on from there in the same place.
    chat.tap(card, "继续修改")?;
    let said = chat.text(card);
    assert!(
        said.contains("\n还没有改动。") && !said.contains("平台"),
        "{said}"
    );
    assert!(chat.has(card, "✓ ✏️ 改参数") && chat.has(card, "🔴 取消跟单"));
    assert!(!chat.has(card, "确认保存") && !chat.has(card, "平台"));
    Ok(())
}

#[test]
fn a_followed_account_is_changed_watched_or_dropped_on_its_card() -> Result<()> {
    let mut chat = Chat::new()?;
    let listed = follow::list(&chat.c, &chat.cfg, &chat.w)?;
    let a = listed.first().unwrap().clone();
    let name = crate::monitor::Graph::load(&chat.c, &chat.w)?.accounts[&a]
        .name
        .clone();
    let card = chat.say(&a)?;
    assert!(
        chat.text(card)
            .contains(&format!("\n{name}\n{}\n", shown(&a)))
    );
    assert!(chat.text(card).contains("Predict · 模拟跟单中"));
    // Only its settings, and the list stays as it is.
    chat.tap(card, "固定金额")?;
    chat.tap(card, "20 U")?;
    assert!(
        chat.text(card)
            .contains("\n照这样下单：\n每单固定 20 U（单独）\n")
    );
    assert!(!chat.text(card).contains("例："));
    chat.tap(card, "确认保存")?;
    assert_eq!(chat.rule(&a)?.fixed, Some(amount("20")));
    assert!(chat.follows(&a)?);
    // A ratio takes the place of the amount.
    chat.tap(card, "继续修改")?;
    chat.tap(card, "5%")?;
    chat.tap(card, "确认保存")?;
    let rule = chat.rule(&a)?;
    assert_eq!((rule.fixed, rule.ratio), (None, Some(amount("0.05"))));
    // Off the list it stays watched, with its settings.
    chat.tap(card, "继续修改")?;
    chat.tap(card, "取消跟单")?;
    let said = chat.text(card);
    assert!(
        said.contains("\n• 取消跟单：不再开新仓，已有持仓仍跟随它减仓。账号还留在观察名单里"),
        "{said}"
    );
    chat.tap(card, "确认保存")?;
    assert!(!chat.follows(&a)?);
    assert_eq!(chat.rule(&a)?.ratio, Some(amount("0.05")));
    assert!(chat.text(card).contains("Predict · 仅观察"));
    // The note of an account of the file can be changed, and lasts.
    chat.tap(card, "继续修改")?;
    assert!(chat.has(card, "✓ 👀 只观察"));
    let ask = chat.tap_new(card, "改备注")?;
    chat.say_all("新名字", Some(ask))?;
    assert!(
        chat.text(card)
            .contains(&format!("\n• 备注：{name} → 新名字"))
    );
    chat.tap(card, "确认保存")?;
    let g = crate::monitor::Graph::load(&chat.c, &chat.w)?;
    assert_eq!(g.accounts[&a].name, "新名字");
    g.save(&chat.c)?;
    assert_eq!(crate::monitor::display_name(&chat.c, &a)?, "新名字");
    assert_eq!(chat.audits("rename")?[0]["from"], json!(name));
    // Two cards change the note: the second sees what the first made of it before it saves.
    let other = chat.say(&a)?;
    chat.tap(other, "👀 只观察")?;
    chat.tap(card, "继续修改")?;
    for (id, note) in [(card, "一"), (other, "二")] {
        let ask = chat.tap_new(id, "改备注")?;
        chat.say_all(note, Some(ask))?;
    }
    chat.tap(card, "确认保存")?;
    assert_eq!(chat.tap(other, "确认保存")?, "没有保存：备注刚才在别处改过");
    assert!(chat.text(other).contains("\n• 备注：一 → 二"));
    assert_eq!(chat.tap(other, "确认保存")?, "已保存生效");
    assert_eq!(crate::monitor::display_name(&chat.c, &a)?, "二");
    // And back on it.
    chat.tap(card, "继续修改")?;
    chat.tap(card, "🟢 跟单")?;
    assert!(chat.text(card).contains("\n• 加入跟单（原来只观察）"));
    chat.tap(card, "确认保存")?;
    assert!(chat.follows(&a)?);
    Ok(())
}

#[test]
fn an_account_on_polymarket_has_the_same_card() -> Result<()> {
    let mut chat = Chat::new()?;
    let id = crate::poly::id(ONE_ADDRESS);
    let card = chat.say(&format!("/poly {ONE_ADDRESS} 波利 5%"))?;
    assert!(
        chat.text(card).contains("5 分钟场实测"),
        "{}",
        chat.text(card)
    );
    // What was written and picked goes along to the other site and back.
    for site in ["Predict", "Polymarket"] {
        chat.tap(card, "平台")?;
        let said = chat.text(card);
        for part in [
            &format!("\n{site} · 新账号\n"),
            "\n• 备注：波利",
            "比例 5%（单独）",
        ] {
            assert!(said.contains(part), "{part}: {said}");
        }
    }
    chat.tap(card, "单笔上限")?;
    chat.tap(card, "20 U")?;
    chat.tap(card, "确认保存")?;
    let listed = crate::poly::accounts(&chat.c)?;
    assert!(listed[ONE_ADDRESS].follow && listed[ONE_ADDRESS].name == "波利");
    let rule = chat.rule(&id)?;
    assert_eq!(
        (rule.ratio, rule.max_order),
        (Some(amount("0.05")), Some(amount("20")))
    );
    // Nothing of it went to the account with this address on Predict.
    assert!(!chat.follows(ONE_ADDRESS)? && chat.rule(ONE_ADDRESS)?.is_empty());
    assert!(chat.text(card).contains("Polymarket · Poly 跟单中"));
    // Its site is fixed now, and it cannot be muted or deleted like one of Predict.
    chat.tap(card, "继续修改")?;
    for gone in ["平台", "屏蔽", "删除", "只跟它"] {
        assert!(!chat.has(card, gone), "{gone}");
    }
    let code = chat.session(card)?.head.code("site.r");
    assert_eq!(chat.press(card, &code)?.0, "这个按钮已经失效了");
    assert!(chat.text(card).contains("Polymarket · Poly 跟单中"));
    chat.tap(card, "改只观察")?;
    chat.tap(card, "确认保存")?;
    assert!(!crate::poly::accounts(&chat.c)?[ONE_ADDRESS].follow);
    // Taken off its list, its settings go as well, and the card says so before.
    chat.tap(card, "继续修改")?;
    chat.tap(card, "移除")?;
    let said = chat.text(card);
    assert!(said.contains("\n• 从 Poly 名单移除") && said.contains("\n• 它的单独设置一并清掉"));
    assert!(!chat.has(card, "单笔上限"));
    chat.tap(card, "确认保存")?;
    assert!(crate::poly::accounts(&chat.c)?.is_empty() && chat.rule(&id)?.is_empty());
    Ok(())
}

#[test]
fn only_it_takes_everybody_else_off_the_list() -> Result<()> {
    let mut chat = Chat::new()?;
    follow::set_auto(&chat.c, true, now())?;
    let card = chat.say(&format!("/poly {SECOND} 波利"))?;
    chat.tap(card, "确认保存")?;
    let others = follow::list(&chat.c, &chat.cfg, &chat.w)?;
    let card = chat.say(&format!("{ONE_ADDRESS} 鲸鱼A 5%"))?;
    chat.tap(card, "只跟它")?;
    let said = chat.text(card).to_owned();
    assert!(said.contains(&format!(
        "\n• 其余 {} 个账号取消跟单，继续观察：",
        others.len()
    )));
    assert!(said.contains("Poly 名单里跟单的账号") && said.contains("自动跟单现在开着"));
    chat.tap(card, "确认保存")?;
    let now_on: Vec<String> = follow::list(&chat.c, &chat.cfg, &chat.w)?
        .into_iter()
        .collect();
    assert_eq!(now_on, [ONE_ADDRESS]);
    assert_eq!(chat.rule(ONE_ADDRESS)?.ratio, Some(amount("0.05")));
    assert!(!crate::poly::accounts(&chat.c)?[SECOND].follow);
    assert!(!follow::auto(&chat.c)?);
    Ok(())
}

#[test]
fn a_value_that_cannot_be_read_is_asked_for_again_and_the_draft_stays() -> Result<()> {
    let mut chat = Chat::new()?;
    let card = chat.say(&format!("{ONE_ADDRESS} 鲸鱼A 3%"))?;
    chat.tap(card, "单笔上限")?;
    chat.tap(card, "20 U")?;
    let draft = chat.text(card).to_owned();
    let same = |chat: &Chat| {
        let tail = |text: &str| text.split_once('\n').unwrap().1.to_owned();
        assert_eq!(tail(chat.text(card)), tail(&draft));
    };
    let mut ask = chat.tap_new(card, "自定义比例")?;
    assert!(
        chat.text(ask).contains("如 2.5%")
            && chat.text(ask).contains("回复 default 沿用全局（2%）")
    );
    for (text, why) in [
        ("很多", "比例格式不对：很多"),
        ("2.5", "比例要带百分号"),
        ("0%", "单钱包跟单比例不能为 0"),
        ("250%", "比例最多 100%"),
    ] {
        let again = chat.say_all(text, Some(ask))?;
        assert_eq!(again.len(), 1, "{text}");
        ask = again[0];
        assert!(chat.text(ask).starts_with(why), "{}", chat.text(ask));
        assert!(chat.shown[&ask].reply_box);
        same(&chat);
    }
    // Commands and buttons keep their meaning while the box is open.
    assert!(chat.say_all("/status", Some(ask))?.is_empty());
    assert!(chat.say_all("状态", Some(ask))?.is_empty());
    same(&chat);
    // A value may also come without the reply box.
    assert!(chat.say_all("2.5%", None)?.is_empty());
    assert!(chat.has(card, "✓ ✏️ 2.5%"));
    assert!(chat.text(card).contains("• 单笔上限：全局（50 U） → 20 U"));
    // Once taken, the next word is a word again. The box still takes another value.
    assert!(chat.say_all("4%", None)?.is_empty());
    assert!(chat.has(card, "✓ ✏️ 2.5%"));
    chat.say_all("4.5%", Some(ask))?;
    assert!(chat.has(card, "✓ ✏️ 4.5%"));
    // The one for everybody, and giving up.
    chat.say_all("default", Some(ask))?;
    assert!(chat.has(card, "✓ 全局(2%)"));
    let ask = chat.tap_new(card, "自定义比例")?;
    let told = chat.say_all("取消", Some(ask))?;
    assert!(chat.text(told[0]).contains("已放弃这次输入"));
    assert!(chat.say_all("7%", None)?.is_empty());
    assert!(chat.has(card, "✓ 全局(2%)") && chat.text(card).contains("鲸鱼A"));
    Ok(())
}

#[test]
fn a_limit_looser_than_the_one_for_everybody_is_marked_at_once() -> Result<()> {
    let mut chat = Chat::new()?;
    let card = chat.say(ONE_ADDRESS)?;
    chat.tap(card, "单笔上限")?;
    chat.tap(card, "100 U")?;
    let said = chat.text(card);
    assert!(
        said.contains("\n⚠️ 单笔上限填的 100 U 高于全局的 50 U，按 50 U 生效"),
        "{said}"
    );
    assert!(said.contains("\n单笔最多 50 U（全局）"), "{said}");
    // What does not go together is told on the card, which can then not be confirmed.
    chat.tap(card, "更多")?;
    chat.tap(card, "单场上限")?;
    chat.tap(card, "50 U")?;
    chat.tap(card, "返回主卡片")?;
    let said = chat.text(card);
    assert!(
        said.contains("\n⛔ 现在不能保存：单钱包单笔上限不能超过单钱包单场累计上限"),
        "{said}"
    );
    assert!(!chat.has(card, "确认保存"));
    // All of it can be taken back at once.
    chat.tap(card, "更多")?;
    chat.tap(card, "恢复全部全局默认")?;
    chat.tap(card, "返回主卡片")?;
    assert!(chat.has(card, "确认保存") && !chat.text(card).contains("单笔上限：全局"));
    Ok(())
}

// ------------------------------------------------- several at once, and the life of an account

#[test]
fn several_accounts_are_saved_together_or_not_at_all() -> Result<()> {
    let mut chat = Chat::new()?;
    let text = format!("{ONE_ADDRESS} 甲 3%\n{SECOND} 乙\n0x12ab\n{THIRD}");
    let card = chat.say(&text)?;
    let said = chat.text(card).to_owned();
    assert!(
        said.contains("\nPredict · 3 个地址，3 个有改动\n动作：跟单\n"),
        "{said}"
    );
    assert!(said.contains(&format!(
        "\n1. 新增并加入跟单：甲 {ONE_ADDRESS}（比例 2%（全局） → 3%（独立））"
    )));
    assert!(said.contains(&format!("\n2. 新增并加入跟单：乙 {SECOND}\n")));
    assert!(said.contains("\n不是完整的地址，已跳过 1 处：0x12ab"));
    // Words on a line of their own make it a message about accounts, not a list of them.
    assert!(
        chat.say_all(&format!("这两个怎么样？\n{ONE_ADDRESS}\n{SECOND}"), None)?
            .is_empty()
    );
    // The ratio of every account: as written, the one for everybody, or one for all.
    let ratios = |chat: &Chat| -> Vec<Option<Amount>> {
        [ONE_ADDRESS, SECOND, THIRD]
            .iter()
            .map(|a| own_ratio(&chat.c, a).unwrap())
            .collect()
    };
    chat.tap(card, "全部用全局")?;
    assert!(!chat.text(card).contains("3%（独立）"));
    let ask = chat.tap_new(card, "自定义")?;
    chat.say_all("2.5%", Some(ask))?;
    assert!(chat.has(card, "✓ ✏️ 2.5%") && chat.text(card).contains("全部单独设成 2.5%"));
    chat.tap(card, "批量只观察")?;
    let said = chat.text(card);
    assert!(said.contains("动作：只观察") && !chat.has(card, "5%"));
    assert!(!said.contains("（比例"), "{said}");
    chat.tap(card, "批量跟单")?;
    chat.tap(card, "5%")?;
    let before = chat.state()?;
    assert_eq!(ratios(&chat), [None, None, None]);
    assert_eq!(chat.tap(card, "确认批量保存")?, "已保存生效");
    assert_ne!(chat.state()?, before);
    for a in [ONE_ADDRESS, SECOND, THIRD] {
        assert!(chat.follows(a)?);
    }
    let five = Some(amount("0.05"));
    assert_eq!(ratios(&chat), [five, five, five]);
    assert!(chat.text(card).contains("\n✅ 已保存生效"));
    // Accounts that are followed keep their place, and their ratio changes.
    let card = chat.say(&format!("{ONE_ADDRESS}\n{SECOND}"))?;
    assert!(chat.text(card).contains("没有需要保存的改动。") && !chat.has(card, "确认"));
    chat.tap(card, "全部用全局")?;
    let said = chat.text(card);
    assert!(
        said.contains(&format!(
            "1. 已在跟单：甲 {ONE_ADDRESS}（比例 5%（独立） → 2%（全局））"
        )),
        "{said}"
    );
    chat.tap(card, "确认批量保存")?;
    assert_eq!(ratios(&chat), [None, None, five]);
    // One that cannot be followed is named, and the others are saved.
    db::put(
        &chat.c,
        "executor",
        "0x00000000000000000000000000000000000000ee",
    )?;
    let other = "0x00000000000000000000000000000000000000ef";
    let text = format!("{other} 5%\n0x00000000000000000000000000000000000000ee");
    let card = chat.say(&text)?;
    assert!(chat.text(card).contains("2. 不能加入：") && chat.text(card).contains("1 个有改动"));
    chat.tap(card, "确认批量保存")?;
    assert!(chat.follows(other)?, "{}", chat.text(card));
    assert!(!chat.follows("0x00000000000000000000000000000000000000ee")?);
    Ok(())
}

#[test]
fn a_batch_on_polymarket_keeps_to_the_room_of_its_list() -> Result<()> {
    let mut chat = Chat::new()?;
    let lines: Vec<String> = (0..21)
        .map(|n| format!("https://polymarket.com/profile/0x{n:040x} 号{n} 3%"))
        .collect();
    let card = chat.say(&lines[1..4].join("\n"))?;
    assert!(
        chat.text(card)
            .contains("\nPolymarket · 3 个地址，3 个有改动\n")
    );
    chat.tap(card, "确认批量保存")?;
    let listed = crate::poly::accounts(&chat.c)?;
    assert_eq!(listed.len(), 3);
    for a in listed.keys() {
        assert_eq!(
            own_ratio(&chat.c, &crate::poly::id(a))?,
            Some(amount("0.03"))
        );
    }
    // The other site is one tap away, with its own list, and the first confirmation saves.
    let card = chat.say(&lines[1..3].join("\n"))?;
    chat.tap(card, "Predict")?;
    assert!(
        chat.text(card)
            .contains("\nPredict · 2 个地址，2 个有改动\n")
    );
    assert_eq!(chat.tap(card, "确认批量保存")?, "已保存生效");
    let on_predict = format!("0x{:040x}", 1);
    assert!(chat.follows(&on_predict)?);
    assert_eq!(own_ratio(&chat.c, &on_predict)?, Some(amount("0.03")));
    // More than fit cannot be confirmed.
    let card = chat.say(&lines.join("\n"))?;
    assert!(
        chat.text(card).contains("一次最多 20 个地址，这次有 21 个"),
        "{}",
        chat.text(card)
    );
    assert!(!chat.has(card, "确认"));
    Ok(())
}

#[test]
fn a_list_too_long_for_one_message_is_never_confirmed() -> Result<()> {
    let mut chat = Chat::new()?;
    let lines = |n: usize| -> String {
        (1..=n)
            .map(|n| format!("0x{n:040x} {}", "长".repeat(32)))
            .collect::<Vec<_>>()
            .join("\n")
    };
    let card = chat.say(&lines(20))?;
    assert!(chat.has(card, "确认批量保存"));
    let card = chat.say(&lines(50))?;
    let said = chat.text(card);
    assert!(
        said.contains("这次有 50 个地址，清单超过一条消息的长度"),
        "{said}"
    );
    assert!(said.contains("请分批发送"));
    assert_eq!(chat.labels(card), ["❌ 取消"]);
    // Not by a code that was guessed either.
    let before = chat.state()?;
    let s = chat.session(card)?;
    let code = s.head.code(&format!("ok.{}", s.head.picture));
    let (said, _) = chat.press(card, &code)?;
    assert!(said.contains("请看一眼再点确认"), "{said}");
    assert_eq!(chat.state()?, before);
    Ok(())
}

/// Whatever goes wrong half-way through a save, the ledger is as it was before, and the
/// person hears of it. The process, which also trades, goes on.
#[test]
fn a_save_that_breaks_half_way_leaves_nothing_behind() -> Result<()> {
    let mut chat = Chat::new()?;
    chat.c.execute_batch(
        "CREATE TRIGGER broken BEFORE INSERT ON audit WHEN NEW.kind='telegram_card'
         BEGIN SELECT RAISE(ABORT,'broken'); END",
    )?;
    let card = chat.say(&format!("{ONE_ADDRESS} 5%"))?;
    let many = chat.say(&format!("{ONE_ADDRESS} 5%\n{SECOND} 3%"))?;
    let control = chat.say("/switches")?;
    chat.tap(control, "漏单补齐")?;
    chat.tap(control, "新号自动跟单")?;
    chat.tap(control, "抢跑")?;
    chat.tap(control, "智能降频")?;
    let before = chat.state()?;
    let alerts = |chat: &Chat| -> Result<i64> {
        Ok(chat
            .c
            .query_row("SELECT count(*) FROM alerts", [], |r| r.get(0))?)
    };
    let told = alerts(&chat)?;
    for (id, label) in [
        (card, "确认保存"),
        (many, "确认批量保存"),
        (control, "确认应用"),
    ] {
        let said = chat.tap(id, label)?;
        assert!(said.starts_with("出错了，没有保存任何改动"), "{said}");
        assert_eq!(chat.state()?, before, "{label}");
        assert_eq!(alerts(&chat)?, told, "{label}");
    }
    // Once it is mended, the same button saves.
    chat.c.execute_batch("DROP TRIGGER broken")?;
    assert_eq!(chat.tap(control, "确认应用")?, "已保存生效");
    assert!(follow::auto(&chat.c)? && !TierConfig::load(&chat.c)?.enabled);
    assert!(chat.risk()?.catchup_enabled);
    Ok(())
}

#[test]
fn an_account_is_muted_heard_again_deleted_and_brought_back() -> Result<()> {
    let mut chat = Chat::new()?;
    let a = follow::list(&chat.c, &chat.cfg, &chat.w)?
        .first()
        .unwrap()
        .clone();
    let card = chat.say(&a)?;
    chat.tap(card, "3%")?;
    chat.tap(card, "确认保存")?;
    chat.tap(card, "继续修改")?;
    // Muting asks first, and takes it off the follow list.
    chat.tap(card, "屏蔽")?;
    assert!(chat.text(card).contains("屏蔽后不再跟单"));
    assert!(!follow::is_muted(&chat.c, &a)?);
    chat.tap(card, "确认屏蔽")?;
    assert!(follow::is_muted(&chat.c, &a)? && !chat.follows(&a)?);
    assert!(chat.text(card).contains("Predict · 已屏蔽"));
    assert_eq!(chat.audits("mute")?[0]["by"], "telegram");
    // The button of an old alert opens the card, which only offers to hear it again.
    let old = chat.say("/manage")?;
    let (_, new) = chat.press(old, &format!("a:f:{}", &a[2..]))?;
    let said = chat.text(new[0]);
    assert!(said.contains("· 已屏蔽") && !said.contains("⛔"), "{said}");
    assert!(chat.has(new[0], "取消屏蔽") && !chat.has(new[0], "确认保存"));
    // While it is muted it cannot be followed from here.
    chat.tap(card, "继续修改")?;
    for gone in ["🟢 跟单", "只跟它"] {
        assert!(!chat.has(card, gone), "{gone}");
    }
    chat.press(card, &chat.session(card)?.head.code("act.f"))?;
    assert!(!chat.has(card, "确认保存"));
    chat.tap(card, "取消屏蔽")?;
    chat.tap(card, "确认取消屏蔽")?;
    assert!(!follow::is_muted(&chat.c, &a)? && !chat.follows(&a)?);
    // An open position, an order or a queued sale keeps it from being deleted.
    chat.tap(card, "继续修改")?;
    chat.hold(&a)?;
    chat.tap(card, "删除账号")?;
    assert!(chat.text(card).contains("它的单独设置一并清掉：比例 3%"));
    let before = chat.state()?;
    let said = chat.tap(card, "确认删除")?;
    assert!(said.contains("当前仍有未平仓策略持仓"), "{said}");
    assert!(
        chat.text(card).contains("⚠️ 没有保存："),
        "{}",
        chat.text(card)
    );
    assert_eq!(chat.state()?, before);
    chat.c.execute("DELETE FROM kv WHERE key='portfolio'", [])?;
    chat.tap(card, "确认删除")?;
    assert!(follow::is_deleted(&chat.c, &a)? && chat.rule(&a)?.is_empty());
    assert!(chat.text(card).contains("已清除") || chat.text(card).contains("已删除"));
    // `/deleted` lists it, and brings it back to be watched.
    let list = chat.say("/deleted")?;
    assert!(chat.text(list).contains("已删除 1 个观察账号"));
    chat.tap(list, "1. ♻️")?;
    assert!(chat.text(list).contains("恢复后只观察"));
    assert!(follow::is_deleted(&chat.c, &a)?);
    chat.tap(list, "恢复为只观察")?;
    assert!(!follow::is_deleted(&chat.c, &a)? && !chat.follows(&a)?);
    assert_eq!(chat.audits("restore_account")?[0]["user"], PERSON);
    chat.tap(list, "已删除列表")?;
    assert!(chat.text(list).contains("现在没有已删除的账号"));
    // Two cards for the same account: the second has nothing left to bring back, and ends.
    let card = chat.say(&a)?;
    chat.tap(card, "删除账号")?;
    chat.tap(card, "确认删除")?;
    let (one, two) = (chat.say("/deleted")?, chat.say("/deleted")?);
    for id in [one, two] {
        chat.tap(id, "1. ♻️")?;
    }
    let code = chat.code(two, "恢复为只观察");
    chat.tap(one, "恢复为只观察")?;
    let before = chat.state()?;
    assert!(chat.press(two, &code)?.0.starts_with("没有保存："));
    assert!(chat.text(two).ends_with("\n它已经不在已删除列表里了"));
    assert!(chat.labels(two).is_empty());
    assert_eq!(chat.press(two, &code)?.0, "这张卡片已经关掉了");
    assert_eq!(chat.state()?, before);
    Ok(())
}

// --------------------------------------------------------------- the settings and their values

/// The names under which a `T` keeps what it has.
fn keys_of<T: serde::Serialize>(of: &T) -> BTreeSet<String> {
    match serde_json::to_value(of).unwrap() {
        Value::Object(map) => map.into_iter().map(|(key, _)| key).collect(),
        _ => panic!("no object"),
    }
}
/// What is different between the two.
fn changed_keys<T: serde::Serialize>(a: &T, b: &T) -> BTreeSet<String> {
    let (x, y) = (
        serde_json::to_value(a).unwrap(),
        serde_json::to_value(b).unwrap(),
    );
    keys_of(a)
        .union(&keys_of(b))
        .filter(|key| x.get(key.as_str()) != y.get(key.as_str()))
        .cloned()
        .collect()
}
/// Values that say nothing by accident: none of them is what a setting starts with.
fn another(kind: Kind) -> &'static str {
    match kind {
        Kind::Cash => "37",
        Kind::Price => "0.37",
        Kind::Share => "37%",
        Kind::Count(_) => "7",
        Kind::Switch => "on",
        Kind::Sizing => "shares",
        Kind::Copy => "quorum",
    }
}

/// Every setting a single wallet can have is on its card, and each button writes the one it
/// says: a new one that is forgotten here shows at once.
#[test]
fn the_card_has_every_setting_of_a_wallet() -> Result<()> {
    let cfg = Config::load("config.json")?;
    let risk = Risk::of(&cfg);
    let mut all = BTreeSet::new();
    for f in &RULES {
        for text in f.quick.iter().chain([&another(f.kind)]) {
            let mut rule = WalletRule::default();
            f.set(&mut rule, Some(text)).unwrap();
            let changed = keys_of(&rule);
            assert_eq!(changed.len(), 1, "{}: {changed:?}", f.name);
            assert_eq!(f.get(&rule, &cfg), f.read(text), "{} {text}", f.name);
            all.extend(changed);
            f.set(&mut rule, None).unwrap();
            assert!(
                rule.is_empty() && f.get(&rule, &cfg).is_none(),
                "{}",
                f.name
            );
        }
        assert!(!for_all(f, &risk, &cfg).is_empty(), "{}", f.name);
        assert!(!f.about.is_empty());
    }
    // As many as the rule of a wallet has, and every name only once.
    let one = Some(ONE);
    // Named one by one, so that a new one has to be put here, and then on the card.
    let full = WalletRule {
        fixed: one,
        ratio: one,
        sizing_mode: Some(SizingMode::TargetShares),
        max_order: one,
        max_balance_pct: one,
        max_market: one,
        max_open_cost: one,
        chase: one,
        max_chase_pct: one,
        max_price: one,
        daily_loss: one,
        loss_streak: Some(1),
        cooldown_mins: Some(1),
        follow_sell: Some(true),
        allow_reversal: Some(true),
        max_adds: Some(1),
        add_max_order: one,
        add_min_interval_ms: Some(1),
        catchup_enabled: Some(true),
        small_fill_accumulate: Some(true),
        buy_quiet_ms: Some(1),
    };
    assert_eq!(all, keys_of(&full));
    assert_eq!(all.len(), RULES.len());
    let codes: BTreeSet<&str> = RULES.iter().map(|f| f.code).collect();
    assert_eq!(codes.len(), RULES.len());
    // A ratio and a fixed amount take each other's place.
    let mut rule = WalletRule::default();
    let set = |rule: &mut WalletRule, code: &str, text: &str| {
        field(&RULES, code).unwrap().set(rule, Some(text)).unwrap();
    };
    set(&mut rule, "md", "net");
    set(&mut rule, "ra", "5%");
    set(&mut rule, "fx", "20");
    assert_eq!((rule.ratio, rule.sizing_mode), (None, None));
    set(&mut rule, "md", "net");
    assert_eq!(rule.fixed, None);
    Ok(())
}

/// The same for the settings that hold for everybody, and for the schedule.
#[test]
fn the_control_card_has_every_setting_for_everybody() -> Result<()> {
    let cfg = Config::load("config.json")?;
    let base = Risk {
        // What another setting takes along is there already.
        confirmations: Some(3),
        copy_mode: CopyMode::Quorum,
        ratio: amount("0.1"),
        ..Risk::of(&cfg)
    };
    let mut all = BTreeSet::new();
    for f in SWITCHES.iter().chain(&LIMITS).chain(&FINER) {
        for text in f.quick.iter().chain([&another(f.kind)]) {
            let mut risk = base.clone();
            f.set(&mut risk, Some(text)).unwrap();
            assert_eq!(f.get(&risk, &cfg), f.read(text), "{} {text}", f.name);
            all.extend(changed_keys(&base, &risk));
        }
        let mut risk = base.clone();
        if f.kind == Kind::Switch {
            for text in ["on", "off"] {
                f.set(&mut risk, Some(text)).unwrap();
                all.extend(changed_keys(&base, &risk));
            }
        }
    }
    // Named one by one, so that a new one has to be put here, and then on the card.
    let full = Risk {
        capital: ONE,
        fixed: ONE,
        ratio: ONE,
        max_order: ONE,
        max_market: ONE,
        max_markets: 1,
        loss: ONE,
        total_loss: ONE,
        instant_follow: true,
        trigger: Some(ONE),
        window_ms: Some(1),
        max_price: Some(ONE),
        chase: Some(ONE),
        max_loss_streak: 1,
        wallet_loss_streak: 1,
        wallet_cooldown_mins: 1,
        sizing_mode: SizingMode::TargetShares,
        max_balance_pct: ONE,
        max_chase_pct: ONE,
        dynamic_shrink: true,
        min_fill_ratio: ONE,
        limit_wait_ms: 1,
        copy_mode: CopyMode::Quorum,
        confirmations: Some(2),
        max_adds: 1,
        requote_on_zero_fill: true,
        exact_tick_recovery: true,
        add_min_interval_ms: 1,
        add_max_order: ONE,
        add_no_raise_avg_cost: true,
        add_cutoff_ms: 1,
        allow_pre_round: false,
        pre_round_secs: 1,
        pre_round_max_order: ONE,
        pre_round_allow_add: false,
        catchup_enabled: true,
        catchup_max_age_ms: 1,
        catchup_max_order: ONE,
        net_continuous_add: false,
        small_fill_accumulate: true,
        allow_manual_takeover: true,
        net_deviation_alert_bps: 1,
        catchup_use_current_limit: true,
        auto_sync_in_flight: false,
        follow_maker_buys: true,
        ioc_buys: true,
        final_sooner: true,
        ahead_watch: true,
        ahead_buys: true,
    };
    assert_eq!(all, keys_of(&full));
    let base = TierConfig::default();
    let mut all = BTreeSet::new();
    for f in &TIERS {
        for text in f.quick.iter().chain([&another(f.kind)]) {
            let mut tier = base.clone();
            f.set(&mut tier, Some(text)).unwrap();
            assert_eq!(f.get(&tier, &cfg), f.read(text), "{} {text}", f.name);
            all.extend(changed_keys(&base, &tier));
        }
        let mut tier = base.clone();
        if f.kind == Kind::Switch {
            f.set(&mut tier, Some("off")).unwrap();
            all.extend(changed_keys(&base, &tier));
        }
    }
    assert_eq!(all, keys_of(&base));
    // What one setting takes along: the watch goes with the orders made ahead of it.
    let risk_of = |risk: &Risk, code: &str, text: &str| {
        let mut risk = risk.clone();
        let all = SWITCHES.iter().chain(&LIMITS);
        let f = all.into_iter().find(|f| f.code == code).unwrap();
        f.set(&mut risk, Some(text)).unwrap();
        risk
    };
    let on = risk_of(&Risk::of(&cfg), "ab", "on");
    assert!(on.ahead_buys && on.ahead_watch);
    let off = risk_of(&on, "aw", "off");
    assert!(!off.ahead_buys && !off.ahead_watch);
    let only = risk_of(&on, "ab", "off");
    assert!(!only.ahead_buys && only.ahead_watch);
    Ok(())
}

/// Two people change the same settings: what the one picked goes on top of what the other
/// has saved, and nothing else of it.
#[test]
fn a_draft_goes_on_top_of_what_somebody_else_has_saved() -> Result<()> {
    let rule = |ratio: Option<&str>, order: Option<&str>, sell: Option<bool>| WalletRule {
        ratio: ratio.map(amount),
        max_order: order.map(amount),
        follow_sell: sell,
        ..Default::default()
    };
    let old = rule(Some("0.1"), Some("50"), None);
    let mine = rule(Some("0.2"), None, None);
    let theirs = rule(Some("0.3"), Some("20"), Some(false));
    assert_eq!(
        merged(&old, &mine, &theirs)?,
        rule(Some("0.2"), None, Some(false))
    );
    assert_eq!(merged(&old, &old, &theirs)?, theirs);
    assert_eq!(merged(&old, &mine, &old)?, mine);
    Ok(())
}

#[test]
fn old_cards_are_found_and_swept() -> Result<()> {
    let mut chat = Chat::new()?;
    let card = chat.say(ONE_ADDRESS)?;
    assert!(!dusty(&chat.c, now())?);
    assert_eq!(sweep(&chat.c, now())?, 0);
    for off in [-KEPT_MS - 1_000, KEPT_MS + 1_000] {
        let mut s = chat.session(card)?;
        s.head.touched_ms = now() + off;
        s.save(&chat.c)?;
        assert!(dusty(&chat.c, now())?, "{off}");
    }
    assert_eq!(sweep(&chat.c, now())?, 1);
    assert!(!dusty(&chat.c, now())?);
    // A card that an older version kept in another way is no card, and goes with the rest.
    db::put(&chat.c, "tg_card:0000abcd", &json!({"something": "else"}))?;
    assert!(Session::load(&chat.c, "0000abcd")?.is_none());
    assert!(dusty(&chat.c, now())?);
    Ok(())
}

// ------------------------------------------------------------------------ the pages

#[test]
fn lists_turn_their_pages_and_lead_to_the_card_of_an_account() -> Result<()> {
    let mut chat = Chat::new()?;
    let followed = follow::list(&chat.c, &chat.cfg, &chat.w)?;
    let list = chat.say("/manage")?;
    let first = chat.text(list).to_owned();
    assert!(first.contains(&format!(
        "Predict 跟单 {} 个（最多 100 个）",
        followed.len()
    )));
    assert!(first.contains("\n全局：按目标实时净持仓比例 2%，单笔最多 50 U\n"));
    assert!(chat.has(list, "🔄 1/2 页") && !chat.has(list, "上一页"));
    chat.tap(list, "下一页")?;
    assert!(chat.text(list).contains("\n8. ") && !chat.text(list).contains("\n1. "));
    assert!(!chat.has(list, "下一页"));
    chat.tap(list, "上一页")?;
    assert!(chat.text(list).contains("\n1. "));
    // Every account of a page has its button, which opens its card in the same place.
    chat.tap(list, "下一页")?;
    chat.tap(list, "8. ")?;
    assert!(chat.text(list).contains("· 模拟跟单中") && chat.has(list, "✏️ 改参数"));
    // And back to the page it came from.
    chat.tap(list, "返回列表")?;
    assert!(chat.text(list).contains("\n8. ") && chat.has(list, "🔄 2/2 页"));
    // Followed ones first. By result the best is on top, by activity who bet last.
    let sold = |leader: &str, market: &str, got: &str, ago: i64| -> Result<()> {
        let end = now() - ago;
        let meta = json!({"id": market, "start": end - 300_000, "end": end});
        db::put(&chat.c, &format!("market_meta:{market}"), &meta)?;
        for (seq, side, cash, at) in [
            (1, Side::Buy, "10", end - 200_000),
            (2, Side::Sell, got, end - 100_000),
        ] {
            crate::review::tests::order(
                &chat.c,
                market,
                seq,
                leader,
                (side, Direction::U),
                "FILLED",
                (cash, "20", "0"),
                at,
            )?;
        }
        db::put(&chat.c, &format!("last_bet_tracked:{leader}"), &end)
    };
    let (best, latest) = (
        followed.iter().nth(5).unwrap().clone(),
        followed.iter().nth(6).unwrap().clone(),
    );
    sold(&best, "6000001", "16", 7_200_000)?;
    sold(&latest, "6000002", "4", 3_600_000)?;
    let tops = |chat: &Chat, id: i64| -> Vec<String> {
        let lines = chat.text(id).lines();
        let of = lines.filter(|l| {
            l.split_once(". ")
                .is_some_and(|(n, _)| n.parse::<u32>().is_ok())
        });
        of.map(str::to_owned).collect()
    };
    let is = |line: &str, a: &str| line.contains(&shown(a)[..6]);
    let other = chat.say("/manage")?;
    assert!(is(&tops(&chat, other)[0], &best), "{}", chat.text(other));
    assert!(chat.text(other).contains("我跟它"));
    chat.tap(other, "按活跃")?;
    assert!(is(&tops(&chat, other)[0], &latest), "{}", chat.text(other));
    let watched = chat.say(&format!("{THIRD} 只看"))?;
    chat.tap(watched, "👀 只观察")?;
    chat.tap(watched, "确认保存")?;
    db::put(&chat.c, &format!("last_bet_tracked:{THIRD}"), &now())?;
    chat.tap(other, "按活跃")?;
    assert!(!chat.text(other).contains("只看"), "{}", chat.text(other));
    chat.tap(other, "下一页")?;
    let rest = tops(&chat, other);
    let first = rest.iter().find(|line| line.contains("👀")).unwrap();
    assert!(first.contains("👀 只看"), "{rest:?}");
    assert!(rest[0].contains("🟢"), "{rest:?}");
    // The order and the other lists.
    let second = followed.iter().nth(3).unwrap().clone();
    db::put(
        &chat.c,
        &format!("last_bet_tracked:{second}"),
        &(now() - 60_000),
    )?;
    chat.tap(list, "按活跃")?;
    assert!(chat.has(list, "✓ 按活跃"));
    let top = chat.text(list).split("\n1. ").nth(1).unwrap().to_owned();
    assert!(top.contains(&shown(&second)[..6]), "{top}");
    let card = chat.say(&format!("{ONE_ADDRESS} 鲸鱼A 3%"))?;
    chat.tap(card, "确认保存")?;
    chat.tap(list, "独立规则")?;
    assert!(chat.text(list).contains("独立规则：1 个") && chat.has(list, "1. 鲸鱼A (3%)"));
    chat.tap(list, "已屏蔽")?;
    assert!(chat.text(list).contains("没有屏蔽的账号"));
    chat.tap(list, "Poly")?;
    assert!(chat.text(list).contains("还没有 Poly 账号"));
    // The commands lead to the same page.
    for (text, tab) in [
        ("钱包管理", "✓ Predict"),
        ("/list", "✓ Predict"),
        ("跟单名单", "✓ Predict"),
        ("/wratios", "✓ 独立规则"),
    ] {
        let id = chat.say(text)?;
        assert!(chat.has(id, tab), "{text}");
    }
    Ok(())
}

#[test]
fn the_page_of_one_account_leads_to_its_card_and_can_wake_it() -> Result<()> {
    let mut chat = Chat::new()?;
    let a = follow::list(&chat.c, &chat.cfg, &chat.w)?
        .first()
        .unwrap()
        .clone();
    let page = chat.say(&format!("/wallet {a}"))?;
    assert!(chat.text(page).contains("钱包详情"));
    assert_eq!(
        chat.labels(page),
        [
            "⚙️ 配置 / 调比例",
            "🔴 停跟",
            "🔄 立即核验",
            "⏰ 唤醒",
            "🌐 打开主页"
        ]
    );
    assert!(chat.tap(page, "唤醒")?.contains("已唤醒"));
    assert!(chat.tap(page, "立即核验")?.contains("马上核对"));
    assert_eq!(chat.audits("wallet_refresh")?.len(), 1);
    chat.tap(page, "停跟")?;
    assert!(chat.has(page, "✓ 🔴 取消跟单") && chat.follows(&a)?);
    chat.tap(page, "返回列表")?;
    assert!(chat.text(page).contains("钱包详情"));
    chat.tap(page, "停跟")?;
    chat.tap(page, "确认保存")?;
    assert!(!chat.follows(&a)?);
    let page = chat.say(&format!("/wallet {a}"))?;
    chat.tap(page, "开启跟单")?;
    assert!(chat.has(page, "✓ 🟢 跟单"));
    // A name that fits several accounts is asked about in words, as before.
    assert!(chat.say_all("/wallet 0x", None)?.is_empty());
    Ok(())
}

#[test]
fn what_waits_for_a_new_round_is_taken_over_only_as_it_was_shown() -> Result<()> {
    let mut chat = Chat::new()?;
    let a = follow::list(&chat.c, &chat.cfg, &chat.w)?
        .first()
        .unwrap()
        .clone();
    chat.waiting(&a)?;
    let state = |chat: &Chat| -> Result<NetTrackState> {
        Ok(NetTrackState::load(&chat.c, "5000002", &a, Direction::U)?.unwrap())
    };
    let page = chat.say("/tracking")?;
    assert!(chat.text(page).contains("市场 5000002"));
    chat.tap(page, "预览手动接管")?;
    let said = chat.text(page);
    assert!(
        said.contains("目标净持仓 1000 份，我方策略持仓 0 份"),
        "{said}"
    );
    assert!(said.contains("按比例该持有 20 份"), "{said}");
    // The switch for it is off: the card leads there and cannot be confirmed.
    assert!(!chat.has(page, "确认接管") && chat.has(page, "去打开"));
    let on = Risk {
        allow_manual_takeover: true,
        ..chat.risk()?
    };
    db::put(&chat.c, "risk", &on)?;
    chat.tap(page, "重新预览")?;
    chat.tap(page, "补齐到完整差额")?;
    assert!(chat.has(page, "✓ 补齐到完整差额"));
    chat.tap(page, "只跟后续新增")?;
    // The holding moves after the preview: refused, and shown anew.
    Engine::verify_target(&chat.c, "5000002", &a, 1001, [amount("1500"), ZERO], now())?;
    let said = chat.tap(page, "确认接管")?;
    assert!(said.contains("目标持仓份额在预览后已变动"), "{said}");
    assert!(chat.text(page).contains("目标净持仓 1500 份"));
    assert!(state(&chat)?.waiting_new_round);
    // A preview holds for a minute, whatever the card does.
    let mut s = chat.session(page)?;
    let Card::Takeover(card) = &mut s.card else {
        panic!()
    };
    let mut kept = serde_json::to_value(&*card)?;
    let old = kept["preview"]["preview_ms"].as_i64().unwrap() - 61_000;
    kept["preview"]["preview_ms"] = json!(old);
    kept["preview"]["expires_ms"] = json!(old + 60_000);
    *card = serde_json::from_value(kept)?;
    s.save(&chat.c)?;
    let said = chat.tap(page, "确认接管")?;
    assert!(said.contains("已过期"), "{said}");
    // One that was made for another card, or altered, is worth nothing.
    for (key, value) in [
        ("snapshot_token", json!("0x00")),
        ("our_qty", json!("5")),
        ("ratio", json!("0.5")),
    ] {
        let mut s = chat.session(page)?;
        let Card::Takeover(card) = &mut s.card else {
            panic!()
        };
        let mut kept = serde_json::to_value(&*card)?;
        kept["preview"][key] = value;
        *card = serde_json::from_value(kept)?;
        s.save(&chat.c)?;
        let said = chat.tap(page, "确认接管")?;
        assert!(said.contains("没有保存"), "{key}: {said}");
        assert!(state(&chat)?.waiting_new_round);
    }
    chat.tap(page, "确认接管")?;
    let after = state(&chat)?;
    assert!(after.taken_over && !after.waiting_new_round);
    assert_eq!(after.takeover_mode.as_deref(), Some("future_only"));
    assert!(chat.text(page).contains("\n✅ 已接管"));
    chat.tap(page, "净持仓跟踪")?;
    assert!(!chat.has(page, "预览手动接管"));
    // The other way has a preview of its own, which the first confirmation is held to.
    let b = follow::list(&chat.c, &chat.cfg, &chat.w)?
        .iter()
        .nth(1)
        .unwrap()
        .clone();
    chat.waiting(&b)?;
    let page = chat.say("/tracking")?;
    chat.tap(page, "预览手动接管")?;
    chat.tap(page, "补齐到完整差额")?;
    assert!(
        chat.tap(page, "确认接管")?.starts_with("已"),
        "{}",
        chat.text(page)
    );
    let after = NetTrackState::load(&chat.c, "5000002", &b, Direction::U)?.unwrap();
    assert!(after.taken_over);
    assert_ne!(after.takeover_mode.as_deref(), Some("future_only"));
    Ok(())
}

// ------------------------------------------------------------------ the settings for everybody

#[test]
fn the_control_card_saves_all_three_pages_at_once() -> Result<()> {
    let mut chat = Chat::new()?;
    db::put(&chat.c, crate::ahead::NODES, &["node.example"])?;
    let before = chat.state()?;
    let card = chat.say("/switches")?;
    assert!(chat.text(card).contains("▶️ 开仓正常\n\n跟单执行开关\n"));
    assert!(!chat.has(card, "确认应用") && chat.text(card).contains("没有待应用的改动"));
    // Every switch the page is to have.
    for name in [
        "即时跟单",
        "漏单补齐",
        "补齐按当前价",
        "确认后自动补单",
        "跟被动挂单",
        "多地址独立",
        "买单部分成交",
        "确认加快",
        "精确跳档还原",
        "盘口不足缩量",
        "限价等待重报",
        "新号自动跟单",
    ] {
        assert!(chat.has(card, name), "{name}");
    }
    chat.tap(card, "即时跟单")?;
    chat.tap(card, "新号自动跟单")?;
    assert!(chat.has(card, "✏️ 🟢 即时跟单") && chat.has(card, "确认应用（2 项改动）"));
    // The limits, each with its value.
    chat.tap(card, "资金与上限")?;
    for name in [
        "跟单模式",
        "下单方式",
        "跟单比例",
        "固定金额",
        "单笔上限",
        "单场上限",
        "同时持仓市场",
        "最高买价",
        "固定追价",
        "相对追价上限",
        "今日亏损上限",
        "累计总止损",
        "触发门槛",
        "触发窗口",
        "连亏停开",
        "单钱包连亏停跟",
    ] {
        assert!(chat.has(card, name), "{name}");
    }
    for (name, value) in [
        ("单场上限", "500 U"),
        ("同时持仓市场", "3 个"),
        ("最高买价", "0.9"),
        ("今日亏损上限", "500 U"),
        ("累计总止损", "500 U"),
        ("单钱包连亏停跟", "5 期"),
    ] {
        chat.tap(card, name)?;
        chat.tap(card, value)?;
        assert!(chat.has(card, &format!("✏️ {name} {value}")), "{name}");
    }
    // A value that has no button is typed, and the other pages keep what was picked there.
    chat.tap(card, "单笔上限")?;
    let ask = chat.tap_new(card, "自定义")?;
    chat.say_all("35", Some(ask))?;
    assert!(chat.has(card, "✏️ 单笔上限 35 U"));
    chat.tap(card, "更多参数")?;
    chat.tap(card, "允许手动接管")?;
    chat.tap(card, "开")?;
    chat.tap(card, "抢跑与监控")?;
    chat.tap(card, "⚪ 提前下单")?;
    let risky = "⚠️ 提前下单的风险：依据的是还没上链的交易，对方那笔可能最终不上链";
    assert!(chat.text(card).contains(risky), "{}", chat.text(card));
    assert!(chat.has(card, "🟢 提前看") && chat.has(card, "🟢 提前下单"));
    chat.tap(card, "低频空闲")?;
    chat.tap(card, "48 小时")?;
    chat.tap(card, "后台并发")?;
    chat.tap(card, "1 个")?;
    assert_eq!(chat.state()?, before, "a draft is no change");
    let lines: Vec<String> = chat
        .text(card)
        .lines()
        .filter(|line| line.starts_with("• "))
        .map(str::to_owned)
        .collect();
    assert_eq!(lines.len(), 14, "{lines:#?}");
    assert!(chat.has(card, "确认应用（14 项改动）"));
    assert_eq!(chat.tap(card, "确认应用")?, "已保存生效");
    let now = chat.risk()?;
    assert!(now.instant_follow && now.ahead_watch && now.ahead_buys && now.allow_manual_takeover);
    assert_eq!(
        (now.max_order, now.max_market, now.max_markets, now.loss),
        (amount("35"), amount("500"), 3, amount("500"))
    );
    assert_eq!(
        (now.max_price, now.total_loss, now.wallet_loss_streak),
        (Some(amount("0.9")), amount("500"), 5)
    );
    assert!(follow::auto(&chat.c)?);
    let tier = TierConfig::load(&chat.c)?;
    assert_eq!((tier.low_idle_hours, tier.signer_concurrency), (48, 1));
    // One save, noted by each part and by who made it.
    assert_eq!(chat.audits("risk")?.last().unwrap()["by"], "tg:7");
    assert_eq!(chat.audits("follow_auto")?[0]["user"], PERSON);
    assert_eq!(chat.audits("monitor_tier_cfg")?[0]["by"], "telegram");
    assert_eq!(
        chat.audits("telegram_card")?[0]["changes"]
            .as_array()
            .unwrap()
            .len(),
        14
    );
    let said = chat.text(card);
    assert!(
        said.contains("✅ 已生效，14 项改动") && said.contains("单笔最多 35 U"),
        "{said}"
    );
    assert_eq!(chat.labels(card), ["🎛 继续修改"]);
    chat.tap(card, "继续修改")?;
    assert!(chat.has(card, "✓ ⚡ 抢跑与监控") && !chat.has(card, "确认应用"));
    Ok(())
}

#[test]
fn a_draft_of_the_settings_can_be_taken_back_and_never_breaks_a_rule() -> Result<()> {
    let mut chat = Chat::new()?;
    let before = chat.state()?;
    let card = chat.say("/settings")?;
    assert!(chat.has(card, "✓ 💰 资金与上限"));
    // What does not go together is told, and there is nothing to confirm.
    chat.tap(card, "单场上限")?;
    let ask = chat.tap_new(card, "自定义")?;
    chat.say_all("10", Some(ask))?;
    let said = chat.text(card);
    assert!(
        said.contains("⛔ 现在不能保存：单笔上限 50 U 超过每期累计买入 10 U"),
        "{said}"
    );
    assert!(!chat.has(card, "确认应用"));
    chat.tap(card, "重置草稿")?;
    assert!(chat.text(card).contains("没有待应用的改动"));
    // A fixed amount ends following by ratio, and says so.
    chat.tap(card, "固定金额")?;
    chat.tap(card, "20 U")?;
    let said = chat.text(card);
    for line in [
        "• 下单方式：净持仓 → 金额",
        "• 跟单比例：2% → 没设，按固定金额",
        "• 固定金额：5 U → 20 U",
    ] {
        assert!(said.contains(line), "{said}");
    }
    chat.tap(card, "重置草稿")?;
    // How several accounts go together, by the switch and by the list of ways.
    chat.tap(card, "跟单模式")?;
    chat.tap(card, "同向确认")?;
    assert!(chat.has(card, "✏️ 同向确认个数 2 个"));
    chat.tap(card, "执行开关")?;
    chat.tap(card, "多地址独立")?;
    assert!(
        chat.text(card)
            .contains("• 跟单模式：单地址优先 → 多地址独立")
    );
    chat.tap(card, "多地址独立")?;
    assert!(chat.text(card).contains("没有待应用的改动"));
    // What is done ahead of the chain needs nodes of its own.
    chat.tap(card, "抢跑与监控")?;
    for name in ["⚪ 提前看", "⚪ 提前下单"] {
        let said = chat.tap(card, name)?;
        assert!(said.contains("没有配置 AHEAD_WSS"), "{said}");
        assert!(chat.text(card).contains("没有待应用的改动"));
    }
    // A schedule that makes no sense cannot be confirmed either.
    chat.tap(card, "休眠空闲")?;
    let ask = chat.tap_new(card, "自定义")?;
    chat.say_all("200", Some(ask))?;
    assert!(
        chat.text(card)
            .contains("⛔ 现在不能保存：休眠空闲阈值须在 1 到 90 天之间")
    );
    chat.tap(card, "关闭")?;
    assert!(chat.text(card).contains("没有保存任何改动") && chat.labels(card).is_empty());
    assert_eq!(chat.state()?, before);
    Ok(())
}

#[test]
fn a_change_made_elsewhere_is_never_saved_over() -> Result<()> {
    let mut chat = Chat::new()?;
    let control = chat.say("/settings")?;
    chat.tap(control, "单场上限")?;
    chat.tap(control, "500 U")?;
    let card = chat.say(&format!("{ONE_ADDRESS} 鲸鱼A 5%"))?;
    chat.tap(card, "单笔上限")?;
    chat.tap(card, "20 U")?;
    // Somebody lowers a limit on the console meanwhile.
    let base = chat.risk()?;
    let other = Risk {
        max_order: amount("30"),
        ..base.clone()
    };
    risk::change(&chat.c, &chat.cfg, &base, &other, now())?;
    let elsewhere = chat.state()?;
    for (id, label, kept) in [
        (control, "确认应用", "• 单场上限：200 U → 500 U"),
        (card, "确认保存", "• 单笔上限：全局（30 U） → 20 U"),
    ] {
        let said = chat.tap(id, label)?;
        assert!(
            said.starts_with("没有保存：") && said.contains("别处改过"),
            "{said}"
        );
        assert_eq!(chat.state()?, elsewhere, "{label}");
        // The card goes on from what is in force now, with what was picked on it.
        let text = chat.text(id);
        assert!(
            text.contains("下面已换成最新的情况") && text.contains(kept),
            "{text}"
        );
    }
    chat.tap(control, "确认应用")?;
    let now_on = chat.risk()?;
    assert_eq!(
        (now_on.max_order, now_on.max_market),
        (amount("30"), amount("500")),
        "the other change stays"
    );
    // The same with the list, and with the settings of this very account.
    chat.tap(card, "确认保存")?;
    chat.tap(card, "确认保存")?;
    assert!(chat.follows(ONE_ADDRESS)?);
    chat.tap(card, "继续修改")?;
    chat.tap(card, "10%")?;
    let rules = risk::wallet_ratio_revision(&chat.c, &chat.cfg)?;
    let theirs = WalletRule {
        ratio: Some(amount("0.05")),
        max_order: Some(amount("15")),
        ..Default::default()
    };
    risk::set_wallet_rule_checked_with_risk(
        &chat.c,
        &chat.cfg,
        ONE_ADDRESS,
        Some(theirs),
        &rules,
        now(),
    )?;
    chat.tap(card, "确认保存")?;
    assert_eq!(chat.rule(ONE_ADDRESS)?.ratio, Some(amount("0.05")));
    chat.tap(card, "确认保存")?;
    let rule = chat.rule(ONE_ADDRESS)?;
    assert_eq!(
        (rule.ratio, rule.max_order),
        (Some(amount("0.1")), Some(amount("15")))
    );
    // Dropped elsewhere, it is not followed again by a card that only changes its settings.
    chat.tap(card, "继续修改")?;
    chat.tap(card, "1%")?;
    let items = [Item {
        address: ONE_ADDRESS.into(),
        follow: false,
        name: String::new(),
    }];
    follow::change(&chat.c, &chat.cfg, &chat.w, &items, By::Web, now())?;
    chat.tap(card, "确认保存")?;
    chat.tap(card, "确认保存")?;
    assert!(!chat.follows(ONE_ADDRESS)?);
    assert_eq!(chat.rule(ONE_ADDRESS)?.ratio, Some(amount("0.01")));
    // Several at once: what somebody else has set for one of them meanwhile stays.
    let both = format!("{ONE_ADDRESS} 5%\n{SECOND} 5%");
    let batch = chat.say(&both)?;
    let rules = risk::wallet_ratio_revision(&chat.c, &chat.cfg)?;
    let theirs = WalletRule {
        ratio: Some(amount("0.07")),
        ..Default::default()
    };
    risk::set_wallet_rule_checked_with_risk(
        &chat.c,
        &chat.cfg,
        ONE_ADDRESS,
        Some(theirs),
        &rules,
        now(),
    )?;
    let before = chat.state()?;
    let said = chat.tap(batch, "确认批量保存")?;
    assert!(said.contains("别处改过"), "{said}");
    assert_eq!(chat.state()?, before);
    assert!(
        chat.text(batch)
            .contains("（比例 7%（独立） → 5%（独立））")
    );
    assert_eq!(chat.tap(batch, "确认批量保存")?, "已保存生效");
    assert_eq!(chat.rule(ONE_ADDRESS)?.ratio, Some(amount("0.05")));
    // A bot of an older version would not read what is saved.
    let card = chat.say(ONE_ADDRESS)?;
    chat.tap(card, "2%")?;
    let kept: Value = db::get(&chat.c, "follow_config")?.unwrap();
    chat.c
        .execute("DELETE FROM kv WHERE key='follow_config'", [])?;
    let before = chat.state()?;
    let said = chat.tap(card, "确认保存")?;
    assert!(said.contains("旧版本"), "{said}");
    assert_eq!(chat.state()?, before);
    db::put(&chat.c, "follow_config", &kept)?;
    // The switch and the schedule, which have no revision of their own.
    for other in ["auto", "tier"] {
        let control = chat.say("/switches")?;
        chat.tap(control, "漏单补齐")?;
        match other {
            "auto" => follow::set_auto(&chat.c, true, now())?,
            _ => TierConfig {
                low_poll_mins: 7,
                ..TierConfig::load(&chat.c)?
            }
            .save(&chat.c, "web")?,
        }
        let before = chat.state()?;
        let said = chat.tap(control, "确认应用")?;
        assert!(
            said.contains("自动跟单或监控分层刚才在别处改过"),
            "{other}: {said}"
        );
        assert_eq!(chat.state()?, before);
    }
    Ok(())
}

// ------------------------------------------------------------------- the buttons under alerts

/// An alert as the queue hands it to the sender.
fn alert(c: &mut Connection, bot: &Bot, chat: i64, id: &str) -> Result<Delivery> {
    c.execute(
        "UPDATE delivery SET due_ms=0,lease_until=0,state='queued'",
        [],
    )?;
    while let Some(job) = bot.claim(c, now())? {
        if job.id == id && job.chat == chat {
            return Ok(job);
        }
    }
    bail!("no such alert: {id}")
}

#[test]
fn alerts_carry_buttons_only_where_they_lead_somewhere() -> Result<()> {
    let mut chat = Chat::new()?;
    let plain = "0x00000000000000000000000000000000000000cd";
    let home = crate::units::predict_portfolio_url(plain)?;
    let poly = crate::poly::id(plain);
    let poly_home = crate::poly::profile_url(&poly)?;
    let hash = format!("0x{}", "7".repeat(64));
    let funder = "0x00000000000000000000000000000000000000f1";
    let about = [
        "🟢 配置跟单",
        "👀 只观察",
        "🔇 屏蔽",
        "📊 详情",
        "🌐 打开主页",
    ];
    let about_poly = ["🟢 配置跟单", "👀 只观察", "📊 详情", "🌐 打开主页"];
    // As the bot names what an account did there.
    let bet = crate::poly::Trade {
        account: plain.into(),
        tx: hash.clone(),
        slug: "btc-updown-5m-1800000000".into(),
        side: Side::Buy,
        outcome: Some(Direction::U),
        qty: ONE,
        cash: ONE,
        taker: Some(true),
        time: 1,
        name: String::new(),
    };
    let missed = ["⚙️ 调整该钱包参数", "📋 今日未跟排查"];
    for (id, kind, text, buttons, site) in [
        (
            format!("discovered:{plain}"),
            "新关联账号",
            format!("仅观察\n{plain}\n{home}"),
            &about[..],
            "a",
        ),
        (
            format!("cross:{plain}:snapshot:1"),
            "余额超线",
            format!("甲  ·  仅观察\n{plain}\n{home}"),
            &about[..],
            "a",
        ),
        (
            format!("cross:{poly}:1"),
            "余额超线",
            format!("乙\n{plain}\n{poly_home}"),
            &about_poly[..],
            "p",
        ),
        // The account that was paid comes first, the wallet that paid after it.
        (
            format!("paid-in:{hash}:3"),
            "资金钱包动向",
            format!("甲  ·  仅观察\n{plain}\n收到 5 U，来自资金钱包\n{funder}"),
            &about[..],
            "a",
        ),
        (
            format!("decision:{hash}:1"),
            "首笔观察",
            format!("甲 {plain}\n市场 1 · 目标买入涨\n仅观察\n{home}"),
            &about[..],
            "a",
        ),
        (
            format!("first:{plain}"),
            "首笔观察",
            format!("甲 {plain}\n{home}"),
            &about[..],
            "a",
        ),
        (
            format!("decision:{}", bet.key()),
            "首笔观察",
            format!("乙（Poly） {plain}\n仅观察\n{poly_home}"),
            &about_poly[..],
            "p",
        ),
        (
            format!("missed:5000001:{plain}:U:盘口深度不够或超限价"),
            "未买上",
            "未买上".to_owned(),
            &missed[..],
            "a",
        ),
        (
            format!("missed:5000001:{poly}:D:盘口深度不够或超限价"),
            "未买上",
            "未买上".to_owned(),
            &missed[..],
            "p",
        ),
        // Orders are many, and there is nothing to decide about them.
        (
            format!("decision:{hash}:4"),
            "实盘意图",
            format!("甲 {plain}\n{home}"),
            &[],
            "",
        ),
        (
            format!("decision:{hash}:5"),
            "模拟跟单",
            format!("甲 {plain}\n{home}"),
            &[],
            "",
        ),
        (
            format!("decision:{hash}:6"),
            "跳过",
            format!("甲 {plain}\n{home}"),
            &[],
            "",
        ),
        (
            "follow:1".to_owned(),
            "跟单名单已修改",
            format!("加入跟单：{plain}"),
            &[],
            "",
        ),
        (
            format!("gas:{hash}"),
            "资金钱包动向",
            format!("转出 Gas\n{plain}"),
            &[],
            "",
        ),
    ] {
        db::emit(&chat.c, &id, kind, now(), &text)?;
        let bot = chat.bot.clone();
        let job = alert(&mut chat.c, &bot, PERSON, &id)?;
        let screen = bot.alert_buttons(&job);
        let labels: Vec<String> = screen
            .iter()
            .flat_map(|s| s.rows.iter().flatten())
            .map(|b| b.label.clone())
            .collect();
        assert_eq!(labels, buttons, "{id}");
        let codes: Vec<String> = screen
            .iter()
            .flat_map(|s| s.rows.iter().flatten())
            .filter_map(|b| match &b.to {
                To::Code(code) => Some(code.clone()),
                To::Page(_) => None,
            })
            .collect();
        assert!(codes.iter().all(|code| code.len() <= 64));
        if let Some(first) = codes.first() {
            assert!(first.starts_with(&format!("{site}:")), "{id}: {first}");
            assert!(first.ends_with(&plain[2..]), "{id}: {first}");
        }
        // Where others read along there is nothing to tap, and neither for a stranger.
        let group = alert(&mut chat.c, &bot, GROUP, &id)?;
        assert!(bot.alert_buttons(&group).is_none(), "{id}");
        let stranger = alert(&mut chat.c, &bot, 42, &id)?;
        assert!(bot.alert_buttons(&stranger).is_none(), "{id}");
    }
    Ok(())
}

#[test]
fn a_button_under_an_old_alert_opens_a_card_and_saves_nothing_itself() -> Result<()> {
    let mut chat = Chat::new()?;
    let a = follow::list(&chat.c, &chat.cfg, &chat.w)?
        .first()
        .unwrap()
        .clone();
    let items = [Item {
        address: a.clone(),
        follow: false,
        name: String::new(),
    }];
    follow::change(&chat.c, &chat.cfg, &chat.w, &items, By::Web, now())?;
    let id = format!("discovered:{a}");
    db::emit(&chat.c, &id, "新关联账号", now(), &a)?;
    let bot = chat.bot.clone();
    let job = alert(&mut chat.c, &bot, PERSON, &id)?;
    let screen = bot.alert_buttons(&job).unwrap();
    chat.shown.insert(
        10,
        Shown {
            text: "新关联账号".into(),
            rows: screen
                .rows
                .iter()
                .map(|row| {
                    row.iter()
                        .map(|b| match &b.to {
                            To::Code(to) | To::Page(to) => (b.label.clone(), to.clone()),
                        })
                        .collect()
                })
                .collect(),
            reply_box: false,
        },
    );
    let before = chat.state()?;
    // Each opens a message of its own, so that the alert stays what it was. There is no
    // session behind these buttons that could have run out.
    let card = chat.tap_new(10, "配置跟单")?;
    assert!(chat.has(card, "✓ 🟢 跟单") && chat.has(card, "确认保存"));
    let watch = chat.tap_new(10, "只观察")?;
    assert!(chat.has(watch, "✓ 👀 只观察") && !chat.has(watch, "确认保存"));
    let mute = chat.tap_new(10, "屏蔽")?;
    assert!(chat.text(mute).contains("屏蔽后不再跟单") && chat.has(mute, "确认屏蔽"));
    let more = chat.tap_new(10, "详情")?;
    assert!(chat.text(more).contains("钱包详情"));
    assert_eq!(chat.state()?, before);
    assert_eq!(chat.text(10), "新关联账号");
    chat.tap(card, "确认保存")?;
    assert!(chat.follows(&a)?);
    // The card that was opened before that is out of date, and says so.
    let said = chat.tap(mute, "确认屏蔽")?;
    assert!(said.contains("名单刚才在别处改过"), "{said}");
    assert!(!follow::is_muted(&chat.c, &a)?);
    chat.tap(mute, "确认屏蔽")?;
    assert!(follow::is_muted(&chat.c, &a)?);
    // And what was missed leads to the settings of that account.
    let hex = &a[2..];
    let (_, new) = chat.press(10, &format!("a:c:{hex}"))?;
    assert!(chat.text(new[0]).contains("已屏蔽"));
    let (_, new) = chat.press(10, "o:x")?;
    assert!(chat.text(new[0]).contains("今日未跟排查"));
    Ok(())
}

/// One save is told once in the chat it was made in, by the receipt. Everybody else hears of
/// it as ever, and so does this chat when the receipt does not get there.
#[test]
fn a_receipt_takes_the_place_of_the_alerts_in_its_own_chat() -> Result<()> {
    let mut chat = Chat::new()?;
    let waiting = |chat: &Chat, to: i64, at: i64| -> Result<Vec<String>> {
        let mut q = chat.c.prepare(
            "SELECT a.kind FROM delivery d JOIN alerts a ON a.id=d.alert
             WHERE d.chat=? AND d.state='queued' AND d.due_ms<=? ORDER BY a.rowid",
        )?;
        let kinds = q.query_map(params![to, at], |r| r.get(0))?;
        Ok(kinds.collect::<rusqlite::Result<_>>()?)
    };
    let card = chat.say(&format!("{ONE_ADDRESS} 5%"))?;
    chat.tap(card, "确认保存")?;
    let later = now() + 3_600_000;
    assert_eq!(
        waiting(&chat, GROUP, now())?,
        [follow::CHANGED, risk::CHANGED]
    );
    assert!(waiting(&chat, PERSON, later)?.is_empty());
    // The receipt is lost on the way: the alerts wait a little, and then go out.
    let card = chat.say(&format!("{SECOND} 5%"))?;
    let code = chat.code(card, "确认保存");
    let update = json!({"callback_query": {"id": "lost", "from": {"id": PERSON}, "data": code,
        "message": {"message_id": card, "chat": {"id": PERSON, "type": "private"}}}});
    let bot = chat.bot.clone();
    assert_eq!(bot.react(&mut chat.c, &update)?.len(), 2);
    assert!(waiting(&chat, PERSON, now())?.is_empty());
    assert_eq!(
        waiting(&chat, PERSON, later)?,
        [follow::CHANGED, risk::CHANGED]
    );
    // What comes of a change beyond the change itself is never held back: here the limit is
    // used up the moment it is set.
    let control = chat.say("/settings")?;
    chat.tap(control, "累计总止损")?;
    chat.tap(control, "100 U")?;
    chat.tap(control, "确认应用")?;
    let count = json!({"since": now(), "net_wei": -150 * 10_i128.pow(18), "stopped": false});
    db::put(&chat.c, "total_loss", &count)?;
    chat.tap(control, "继续修改")?;
    chat.tap(control, "累计总止损")?;
    let ask = chat.tap_new(control, "自定义")?;
    chat.say_all("120", Some(ask))?;
    chat.tap(control, "确认应用")?;
    assert!(db::flag(&chat.c, "pause")?);
    assert_eq!(waiting(&chat, PERSON, now())?, ["暂停新开仓"]);
    Ok(())
}

// --------------------------------------------------------------------------- who may do what

#[test]
fn in_a_group_everything_can_be_read_and_nothing_changed() -> Result<()> {
    let mut chat = Chat::new()?;
    let a = follow::list(&chat.c, &chat.cfg, &chat.w)?
        .first()
        .unwrap()
        .clone();
    chat.waiting(&a)?;
    let card = chat.say(ONE_ADDRESS)?;
    let code = chat.code(card, "确认保存");
    let before = chat.state()?;
    chat.chat = GROUP;
    // An address in a group is talk.
    for text in [
        ONE_ADDRESS.to_owned(),
        format!("{ONE_ADDRESS} 3%"),
        format!("{ONE_ADDRESS}\n{SECOND}"),
    ] {
        assert!(chat.say_all(&text, None)?.is_empty(), "{text}");
    }
    assert_eq!(db::notifications(&chat.c)?, json!({}));
    // The commands that change something are answered in words, as before.
    for text in [
        "/follow 0x00000000000000000000000000000000000000ab",
        "/poly",
        "/switches",
        "/settings",
    ] {
        assert!(chat.say_all(text, None)?.is_empty(), "{text}");
    }
    // Pages have only what turns them or opens a page on the web.
    for text in [
        "/manage",
        "/deleted",
        "/tracking",
        "/positions",
        "/gaps",
        "/monitor",
        "/risk",
        &format!("/wallet {a}"),
    ] {
        let id = chat.say(text)?;
        let codes: Vec<String> = chat.shown[&id]
            .rows
            .iter()
            .flatten()
            .map(|(_, to)| to.clone())
            .collect();
        assert!(!codes.is_empty(), "{text}");
        for code in &codes {
            assert!(
                code.starts_with("v:") || code.starts_with("https://"),
                "{text}: {code}"
            );
        }
        // And they turn.
        if let Some(code) = codes.iter().find(|code| code.starts_with("v:")) {
            chat.press(id, code)?;
            assert!(!chat.text(id).is_empty());
        }
    }
    // Codes that change something do nothing here, wherever they come from.
    let list = chat.say("/manage")?;
    let hex = &a[2..];
    for code in [
        code.as_str(),
        "o:1",
        "i:1",
        "o:a",
        "o:x",
        &format!("a:e:{hex}"),
        &format!("a:f:{hex}"),
        &format!("a:m:{hex}"),
        &format!("a:k:{hex}"),
        &format!("a:v:{hex}"),
        &format!("a:r:{hex}"),
        &format!("p:f:{hex}"),
        "i:t:0011223344556677:1",
    ] {
        let (said, new) = chat.press(list, code)?;
        assert_eq!(said, "群里只能看。要改设置，请私信机器人", "{code}");
        assert!(new.is_empty());
    }
    assert_eq!(chat.state()?, before);
    Ok(())
}

#[test]
fn a_stranger_gets_nothing_and_another_user_no_card_of_somebody_else() -> Result<()> {
    let mut chat = Chat::new()?;
    let card = chat.say(ONE_ADDRESS)?;
    let code = chat.code(card, "确认保存");
    let before = chat.state()?;
    let picture = chat.text(card).to_owned();
    let ask = chat.tap_new(card, "自定义比例")?;
    // In a chat of the bot, but not on the list of users.
    chat.user = 77;
    chat.chat = GROUP;
    for code in [code.as_str(), "v:l:pn:1", "o:1"] {
        let (said, _) = chat.press(card, code)?;
        assert_eq!(said, "你不在这个机器人的用户名单里，不能操作", "{code}");
    }
    // In a chat the bot does not know: not even an answer.
    chat.chat = 77;
    for code in [code.as_str(), "v:l:pn:1", "o:1"] {
        let (said, new) = chat.press(card, code)?;
        assert!(said.is_empty() && new.is_empty());
        assert!(chat.said.is_none(), "{code}");
    }
    // Somebody else who may use the bot, in the private chat with it.
    chat.bot.users.push(8);
    chat.bot.chats.push(8);
    (chat.chat, chat.user) = (8, 8);
    chat.shown.insert(card, Shown::default());
    let (said, _) = chat.press(card, &code)?;
    assert_eq!(said, "这张卡片不是你在这里打开的，没有生效");
    // Nor does a value count that is written under the words of somebody else's question.
    let drafted = |chat: &Chat| -> Result<Vec<String>> {
        let mut q = chat
            .c
            .prepare("SELECT value FROM kv WHERE key>'tg_card:' AND key<'tg_card;'")?;
        let rows = q.query_map([], |r| r.get(0))?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    };
    let cards = drafted(&chat)?;
    for id in chat.say_all("7%", Some(ask))? {
        assert!(!chat.text(id).contains("跟单配置"));
    }
    assert_eq!(drafted(&chat)?, cards);
    // Somebody else in the chat of the person, which Telegram never delivers.
    chat.chat = PERSON;
    for code in [
        code.as_str(),
        "o:1",
        "a:f:00000000000000000000000000000000000000ab",
    ] {
        let forged = json!({"callback_query": {"id": "forged", "from": {"id": 8}, "data": code,
            "message": {"message_id": card, "chat": {"id": PERSON, "type": "private"}}}});
        let bot = chat.bot.clone();
        let calls = bot.react(&mut chat.c, &forged)?;
        assert_eq!(calls.len(), 1, "{code}");
        assert!(calls[0].answers() && calls[0].body["show_alert"] == true);
    }
    // The right person, under another message.
    (chat.chat, chat.user) = (PERSON, PERSON);
    chat.shown.insert(9_999, Shown::default());
    let (said, _) = chat.press(9_999, &code)?;
    assert_eq!(said, "这张卡片不是你在这里打开的，没有生效");
    assert_eq!(chat.state()?, before);
    // It is still there for who opened it.
    chat.press(card, &code)?;
    assert!(chat.follows(ONE_ADDRESS)?);
    assert_ne!(chat.text(card), picture);
    Ok(())
}

#[test]
fn a_card_runs_out_after_five_minutes_without_a_tap() -> Result<()> {
    let mut chat = Chat::new()?;
    let before = chat.state()?;
    let late = |chat: &Chat, card: i64, ms: i64| -> Result<()> {
        let mut s = chat.session(card)?;
        s.head.touched_ms = now() - ms;
        s.save(&chat.c)
    };
    let card = chat.say(&format!("{ONE_ADDRESS} 3%"))?;
    // Each tap gives it five more.
    late(&chat, card, CARD_MS - 5_000)?;
    chat.tap(card, "5%")?;
    assert!(now() - chat.session(card)?.head.touched_ms < 5_000);
    late(&chat, card, CARD_MS + 1_000)?;
    let said = chat.tap(card, "确认保存")?;
    assert!(said.contains("已经过期，没有保存任何改动"), "{said}");
    assert!(chat.text(card).contains("已经过期"));
    assert_eq!(chat.labels(card), ["🔄 重新打开"]);
    assert_eq!(chat.state()?, before);
    // The old button does not bring it back, and a new card starts anew.
    let old = chat.session(card)?.head.code("ok.2");
    let (said, _) = chat.press(card, &old)?;
    assert!(said.contains("已经关掉"), "{said}");
    assert!(chat.labels(card).is_empty());
    let card = chat.say(&format!("{ONE_ADDRESS} 3%"))?;
    late(&chat, card, CARD_MS + 1_000)?;
    chat.tap(card, "5%")?;
    chat.tap(card, "重新打开")?;
    assert!(chat.has(card, "✓ 全局(2%)") && chat.has(card, "确认保存"));
    // A value that comes too late changes nothing either.
    let ask = chat.tap_new(card, "自定义比例")?;
    late(&chat, card, CARD_MS + 1_000)?;
    let told = chat.say_all("4%", Some(ask))?;
    assert!(chat.text(told[0]).contains("已经过期"));
    assert!(chat.text(card).contains("已经过期") && !chat.has(card, "确认保存"));
    assert_eq!(chat.state()?, before);
    // Cards nobody has used for an hour leave the ledger.
    let kept = |chat: &Chat| -> Result<i64> {
        let sql = "SELECT count(*) FROM kv WHERE key LIKE 'tg_card:%'";
        Ok(chat.c.query_row(sql, [], |r| r.get(0))?)
    };
    assert!(kept(&chat)? >= 3);
    for (key, raw) in chat
        .c
        .prepare("SELECT key,value FROM kv WHERE key LIKE 'tg_card:%'")?
        .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?
        .collect::<rusqlite::Result<Vec<_>>>()?
    {
        let mut s: Session = serde_json::from_str(&raw)?;
        s.head.touched_ms = now() - KEPT_MS - 1_000;
        db::put(&chat.c, &key, &s)?;
    }
    let stale = chat.code(card, "重新打开");
    let card = chat.say(ONE_ADDRESS)?;
    assert_eq!(kept(&chat)?, 1);
    assert_eq!(chat.session(card)?.head.state, State::Open);
    assert!(stale.starts_with("a:e:"), "works without the card: {stale}");
    Ok(())
}

#[test]
fn a_confirmation_counts_once_and_only_for_the_picture_it_is_on() -> Result<()> {
    let mut chat = Chat::new()?;
    let card = chat.say(&format!("{ONE_ADDRESS} 3%"))?;
    let first = chat.code(card, "确认保存");
    chat.tap(card, "5%")?;
    // A tap on the picture before this one: nobody has seen what it would save now.
    let (said, _) = chat.press(card, &first)?;
    assert_eq!(said, "卡片刚刚更新过，请看一眼再点确认");
    assert!(!chat.follows(ONE_ADDRESS)?);
    // A value can be tapped twice and is the same value.
    let twice = chat.code(card, "10%");
    chat.press(card, &twice)?;
    chat.press(card, &twice)?;
    assert!(chat.has(card, "✓ 10%"));
    // The same tap delivered again, and a second tap, save nothing more.
    let confirm = chat.code(card, "确认保存");
    chat.press_as("one-tap", card, &confirm)?;
    assert!(chat.follows(ONE_ADDRESS)?);
    let (state, receipt) = (chat.state()?, chat.text(card).to_owned());
    let count = |chat: &Chat| -> Result<i64> {
        Ok(chat
            .c
            .query_row("SELECT count(*) FROM audit", [], |r| r.get(0))?)
    };
    let audits = count(&chat)?;
    for tap in ["one-tap", "one-tap", "another-tap"] {
        let (said, new) = chat.press_as(tap, card, &confirm)?;
        assert!(said.contains("已经保存过了") && new.is_empty(), "{said}");
        // What was lost on the way is shown again.
        assert_eq!(chat.text(card), receipt);
    }
    assert_eq!((chat.state()?, count(&chat)?), (state, audits));
    // A change that needs no card runs once for one tap as well.
    let page = chat.say(&format!("/wallet {ONE_ADDRESS}"))?;
    let code = chat.code(page, "立即核验");
    chat.press_as("check-now", page, &code)?;
    chat.press_as("check-now", page, &code)?;
    assert_eq!(chat.audits("wallet_refresh")?.len(), 1);
    // A message that is delivered twice opens one card.
    let text = json!({"update_id": 1, "message": {"message_id": 7_000,
        "chat": {"id": PERSON, "type": "private"}, "from": {"id": PERSON}, "text": SECOND}});
    let bot = chat.bot.clone();
    assert_eq!(bot.react(&mut chat.c, &text)?.len(), 1);
    assert!(bot.react(&mut chat.c, &text)?.is_empty());
    Ok(())
}

#[test]
fn no_button_and_no_code_makes_a_stopped_bot_go_on() -> Result<()> {
    let mut chat = Chat::new()?;
    db::put(&chat.c, "live", &true)?;
    db::control(&chat.c, Control::Emergency)?;
    let stopped = |chat: &Chat| -> Result<()> {
        assert!(db::flag(&chat.c, "pause")? && db::flag(&chat.c, "emergency")?);
        Ok(())
    };
    let control = chat.say("/switches")?;
    let said = chat.text(control);
    assert!(
        said.contains("【实盘 · 总控台】") && said.contains("🛑 紧急停止中。解除要在服务器上执行")
    );
    assert!(said.contains("live.sh resume"), "{said}");
    // Everything that can be tapped, page by page.
    let mut seen = BTreeSet::new();
    let list = chat.say("/manage")?;
    let card = chat.say(ONE_ADDRESS)?;
    let token = chat.session(control)?.head.token;
    for start in [control, list, card] {
        for _ in 0..60 {
            let next = chat.shown[&start]
                .rows
                .iter()
                .flatten()
                .map(|(_, code)| code.clone())
                .find(|code| {
                    !code.starts_with("https://") && !seen.contains(&(start, code.clone()))
                });
            let Some(code) = next else { break };
            seen.insert((start, code.clone()));
            chat.press(start, &code)?;
            stopped(&chat)?;
        }
    }
    assert!(seen.len() > 60, "{}", seen.len());
    // And what somebody might make up.
    for code in [
        "resume",
        "o:resume",
        "i:resume",
        "v:resume",
        "a:resume",
        "x:1",
        "",
        "c:",
        "c:::",
        "a:e:zz",
        &format!("c:{token}:resume"),
        &format!("c:{token}:resume.1"),
        &format!("c:{token}:set.s-pause=off"),
        &format!("c:{token}:set.pause=off"),
        &format!("c:{token}:set.emergency=off"),
        &format!("c:{token}:ask.pause"),
        &format!("c:{token}:tab.9"),
        &format!("c:{token}:pg.f-s-pause"),
    ] {
        chat.press(control, code)?;
        stopped(&chat)?;
    }
    for text in ["/resume", "恢复开仓", "解除暂停", "解除紧急停止"] {
        chat.say_all(text, None)?;
        stopped(&chat)?;
    }
    Ok(())
}

// ------------------------------------------------------------------------- over the network

fn done(result: Value) -> (u16, Value) {
    (200, json!({"ok": true, "result": result}))
}
/// A Bot API that answers by what it is asked. It ends with the program that runs it.
async fn api_like(
    mut answer: impl FnMut(&str, &Value) -> (u16, Value) + Send + 'static,
) -> Result<String> {
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0)).await?;
    let url = format!("http://{}/local", listener.local_addr()?);
    tokio::spawn(async move {
        loop {
            let (mut stream, _) = listener.accept().await.unwrap();
            let (method, body) = asked(&mut stream).await;
            let (code, said) = answer(&method, &body);
            // An empty answer to a long poll comes after a while.
            if method == "getupdates" && said["result"] == json!([]) {
                sleep(Duration::from_millis(10)).await;
            }
            answered(&mut stream, code, &said).await;
        }
    });
    Ok(url)
}
/// A ledger in a file, and a bot that runs against `url`.
fn on_disk(path: &Path, url: String) -> Result<Bot> {
    let c = db::open(path)?;
    let (mut bot, cfg, _) = follow_bot(&c)?;
    risk::adopt(&c, &cfg, now())?;
    bot.base = url;
    bot.chats = vec![PERSON];
    bot.install(&c)?;
    Ok(bot)
}
/// What the stand-in has been asked, as (method, body), with when.
type Log = Arc<std::sync::Mutex<Vec<(String, Value, Instant)>>>;
/// Waits until `f` finds what it looks for.
async fn until<T>(mut f: impl FnMut() -> Option<T>) -> Result<T> {
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            if let Some(found) = f() {
                return found;
            }
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .context("nothing came")
}

/// From a pasted address to the receipt, over the network: the taps are answered and the card
/// changes in place without the queue, whose messages are a second apart.
#[tokio::test]
async fn a_card_is_worked_on_in_place_while_the_bot_polls() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let path = tmp.path().join("cards.sqlite");
    let log: Log = Arc::default();
    let heard = log.clone();
    let mut asked_for = 0;
    let url = api_like(move |method, body| {
        let mut log = heard.lock().unwrap();
        log.push((method.to_owned(), body.clone(), Instant::now()));
        let code_of = |method: &str, label: &str| {
            let (_, body, _) = log.iter().rev().find(|(m, ..)| m == method)?;
            let rows = body["reply_markup"]["inline_keyboard"].as_array()?.clone();
            let found = rows.iter().flat_map(|row| row.as_array().unwrap().clone());
            let mut found = found.filter(|b| b["text"].as_str().unwrap().contains(label));
            Some(found.next()?["callback_data"].clone())
        };
        let tap = |id: &str, code: Value| {
            done(json!([{"update_id": 9, "callback_query": {"id": id, "from": {"id": PERSON},
                "data": code, "message": {"message_id": 500, "date": 1,
                "chat": {"id": PERSON, "type": "private"}}}}]))
        };
        match method {
            "getme" => done(json!({"id": 1, "username": "Predict_Bot"})),
            "sendmessage" => done(json!({"message_id": 500})),
            // The last picture is there already: no error, and nothing to send again.
            "editmessagetext" if body["text"].as_str().unwrap().contains("已保存生效") => (
                400,
                json!({"ok": false, "error_code": 400, "description":
                    "Bad Request: message is not modified: specified new message content and reply markup are exactly the same"}),
            ),
            "getupdates" => {
                let next = match asked_for {
                    0 => Some(done(json!([{"update_id": 8, "message": {"message_id": 1,
                        "chat": {"id": PERSON, "type": "private"}, "from": {"id": PERSON},
                        "text": format!("{ONE_ADDRESS} 鲸鱼A 3%")}}]))),
                    1 => code_of("sendmessage", "5%").map(|code| tap("first", code)),
                    2 => code_of("editmessagetext", "确认保存").map(|code| tap("second", code)),
                    _ => None,
                };
                asked_for += i32::from(next.is_some());
                next.unwrap_or_else(|| done(json!([])))
            }
            _ => done(json!(true)),
        }
    })
    .await?;
    let bot = on_disk(&path, url)?;
    let running = tokio::spawn({
        let (bot, path) = (bot.clone(), path.clone());
        async move { bot.run_commands(&path).await }
    });
    let of = |method: &str| -> Vec<(Value, Instant)> {
        let log = log.lock().unwrap();
        let found = log.iter().filter(|(m, ..)| m == method);
        found.map(|(_, body, at)| (body.clone(), *at)).collect()
    };
    until(|| {
        (of("editmessagetext").len() == 2 && of("answercallbackquery").len() == 2).then_some(())
    })
    .await?;
    // Nothing more comes: what was not modified is not sent again, nor said in another way.
    sleep(Duration::from_millis(300)).await;
    running.abort();
    assert_eq!(of("sendmessage").len(), 1);
    assert_eq!(of("editmessagetext").len(), 2);
    for (ask, _) in of("getupdates") {
        assert_eq!(ask["allowed_updates"], json!(["message", "callback_query"]));
    }
    let answers = of("answercallbackquery");
    assert_eq!(answers[0].0, json!({"callback_query_id": "first"}));
    assert_eq!(answers[1].0["text"], "已保存生效");
    for (edit, _) in of("editmessagetext") {
        assert_eq!(
            (&edit["chat_id"], &edit["message_id"]),
            (&json!(PERSON), &json!(500))
        );
    }
    let c = db::open(&path)?;
    assert_eq!(own_ratio(&c, ONE_ADDRESS)?, Some(amount("0.05")));
    // The card knew its message from the answer of Telegram.
    let kept: String = c.query_row("SELECT value FROM kv WHERE key LIKE 'tg_card:%'", [], |r| {
        r.get(0)
    })?;
    let s: Session = serde_json::from_str(&kept)?;
    assert_eq!((s.head.message, s.head.state), (500, State::Saved));
    assert_eq!(
        db::get::<bool>(&c, POLL_HEALTH)?,
        None,
        "nothing was wrong with polling"
    );
    Ok(())
}

/// A page turns without words, and its answer does not wait for the page.
#[tokio::test]
async fn a_tap_that_turns_a_page_is_answered_once() -> Result<()> {
    let bot = test_bot()?;
    let tap = |chat: i64, user: i64, code: &str| {
        json!({"callback_query": {"id": "t", "from": {"id": user}, "data": code,
            "message": {"message_id": 5, "chat": {"id": chat, "type": "private"}}}})
    };
    assert!(bot.quick(&tap(42, 7, "v:l:pn:2")).is_some());
    for (chat, user, code) in [(42, 77, "v:l:pn:2"), (43, 7, "v:l:pn:2"), (42, 7, "o:1")] {
        assert!(bot.quick(&tap(chat, user, code)).is_none());
    }
    assert!(
        bot.quick(&json!({"message": {"text": "v:l:pn:2"}}))
            .is_none()
    );
    Ok(())
}

#[tokio::test]
async fn a_call_that_does_not_get_through_is_tried_again_and_then_told() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let path = tmp.path().join("cards.sqlite");
    let log: Log = Arc::default();
    let heard = log.clone();
    let mut edits = 0;
    let url = api_like(move |method, body| {
        let mut log = heard.lock().unwrap();
        log.push((method.to_owned(), body.clone(), Instant::now()));
        match method {
            "sendmessage" if body["text"] == "一张卡片" => (502, json!({"ok": false})),
            "sendmessage" => done(json!({"message_id": 9})),
            "editmessagetext" => {
                edits += 1;
                match edits {
                    1 => (
                        429,
                        json!({"ok": false, "error_code": 429, "parameters": {"retry_after": 1}}),
                    ),
                    // A mark it cannot place.
                    2 => (
                        400,
                        json!({"ok": false, "error_code": 400, "description": "entity"}),
                    ),
                    _ => done(json!({"message_id": 5})),
                }
            }
            other => panic!("{other}"),
        }
    })
    .await?;
    let bot = on_disk(&path, url)?;
    let db = Arc::new(std::sync::Mutex::new(db::open(&path)?));
    let (outbox, inbox) = mpsc::unbounded_channel();
    let worker = tokio::spawn(bot.clone().run_calls(inbox, db.clone()));
    let screen = |text: &str| Screen {
        text: text.into(),
        rows: vec![vec![key("一", "v:l:pn:1")]],
    };
    let long = screen(&format!("第 1 版 {ONE_ADDRESS}"));
    let card = Call {
        after: After::Card("00000000".into()),
        otherwise: Some("tg_cmd:local:7:card:00000000".into()),
        ..send(PERSON, &screen("一张卡片"))
    };
    outbox.send(vec![edit(PERSON, 5, &long)]).unwrap();
    let asked = until(|| (!log.lock().unwrap().is_empty()).then_some(())).await;
    asked?;
    // While it waits for its second try, newer pictures of the same message come in. Only the
    // last one is worth showing, and another message is none of its business.
    outbox
        .send(vec![
            edit(PERSON, 5, &screen("第 2 版")),
            edit(PERSON, 6, &screen("另一条")),
            edit(PERSON, 5, &screen("第 3 版")),
        ])
        .unwrap();
    outbox.send(vec![card]).unwrap();
    drop(outbox);
    tokio::time::timeout(Duration::from_secs(20), worker).await??;
    let log = log.lock().unwrap();
    let texts: Vec<&str> = log
        .iter()
        .map(|(_, body, _)| body["text"].as_str().unwrap())
        .collect();
    let first = format!("第 1 版 {ONE_ADDRESS}");
    assert_eq!(
        texts,
        [
            &first,
            &first,
            &first,
            "另一条",
            "第 3 版",
            "一张卡片",
            "一张卡片",
            "一张卡片"
        ]
    );
    assert!(log[1].1.get("entities").is_some() && log[2].1.get("entities").is_none());
    assert!(log[1].2.duration_since(log[0].2) >= Duration::from_secs(1));
    // The person hears of a card that never came, through the queue and nobody else.
    let c = db.lock().unwrap();
    let told: Vec<(i64, String)> = c
        .prepare("SELECT d.chat,a.body FROM delivery d JOIN alerts a ON a.id=d.alert")?
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
        .collect::<rusqlite::Result<_>>()?;
    assert_eq!(told.len(), 1);
    assert_eq!(told[0].0, PERSON);
    assert!(
        told[0]
            .1
            .ends_with("\n卡片没有发出去，没有保存任何改动。请重新发送一次。")
    );
    Ok(())
}

#[tokio::test]
async fn an_alert_goes_out_with_its_buttons_in_a_private_chat_only() -> Result<()> {
    let mut c = db::memory()?;
    let (mut bot, ..) = follow_bot(&c)?;
    bot.chats = vec![GROUP, PERSON];
    bot.install(&c)?;
    let ok = || {
        (
            "sendmessage",
            200,
            json!({"ok": true, "result": {"message_id": 1}}),
        )
    };
    let (base, task) = api_server(vec![ok(), ok(), ok()]).await?;
    bot.base = base;
    let id = format!("discovered:{ONE_ADDRESS}");
    db::emit(&c, &id, "新关联账号", now(), ONE_ADDRESS)?;
    assert!(bot.deliver(&mut c).await? && bot.deliver(&mut c).await?);
    // A command is answered with the keyboard, as ever.
    let text = json!({"message": {"message_id": 1, "chat": {"id": PERSON, "type": "private"},
        "from": {"id": PERSON}, "text": "/status"}});
    assert!(bot.react(&mut c, &text)?.is_empty());
    assert!(bot.deliver(&mut c).await?);
    let sent = task.await?;
    let markup = |chat: i64, n: usize| {
        let mine = sent.iter().filter(|(_, body)| body["chat_id"] == chat);
        mine.map(|(_, body)| body["reply_markup"].clone())
            .nth(n)
            .unwrap()
    };
    assert_eq!(markup(GROUP, 0), Value::Null);
    let row = &markup(PERSON, 0)["inline_keyboard"][0];
    assert_eq!(row[0]["text"], "🟢 配置跟单");
    assert_eq!(
        row[0]["callback_data"],
        format!("a:f:{}", &ONE_ADDRESS[2..])
    );
    assert!(markup(PERSON, 1)["keyboard"].is_array());
    Ok(())
}

/// The message that asks for addresses is known by its number, which a reply names.
#[tokio::test]
async fn a_prompt_that_a_button_opened_is_known_when_it_is_replied_to() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let path = tmp.path().join("cards.sqlite");
    let url = api_like(|method, _| match method {
        "sendmessage" => done(json!({"message_id": 640})),
        _ => done(json!(true)),
    })
    .await?;
    let bot = on_disk(&path, url)?;
    let mut c = db::open(&path)?;
    let tap = |code: &str| {
        json!({"callback_query": {"id": code, "from": {"id": PERSON}, "data": code,
            "message": {"message_id": 5, "chat": {"id": PERSON, "type": "private"}}}})
    };
    let calls = bot.react(&mut c, &tap("o:b"))?;
    assert_eq!(calls.len(), 2);
    let (send, inbox) = mpsc::unbounded_channel();
    send.send(calls)?;
    drop(send);
    let db = Arc::new(std::sync::Mutex::new(db::open(&path)?));
    bot.clone().run_calls(inbox, db).await;
    // Only the number is left of it: as with a page of a long prompt.
    let text = format!("{ONE_ADDRESS} 5%");
    let reply = json!({"message": {"message_id": 641, "chat": {"id": PERSON, "type": "private"},
        "from": {"id": PERSON}, "text": text, "reply_to_message": {"message_id": 640,
        "from": {"id": 1, "is_bot": true, "username": "Predict_Bot"}, "text": "…"}}});
    let heard = bot.heard(&reply).unwrap();
    assert_eq!(bot.replied(&c, &heard), Some(Mode::Poly));
    Ok(())
}

/// A reply in the queue does not wait for the next look at it.
#[tokio::test]
async fn a_reply_wakes_the_sender() -> Result<()> {
    let bot = test_bot()?;
    let other = bot.clone();
    let mut soonest = Duration::MAX;
    for _ in 0..5 {
        let start = Instant::now();
        other.wake.notify_one();
        bot.idle().await;
        soonest = soonest.min(start.elapsed());
    }
    assert!(soonest < Duration::from_millis(100), "{soonest:?}");
    let start = Instant::now();
    bot.idle().await;
    assert!(
        start.elapsed() >= Duration::from_millis(200),
        "looks by itself as well"
    );
    Ok(())
}

// ------------------------------------------------------------------- found by a later review

/// A value is only waited for as long as the person does nothing else with the cards. A word
/// that was written later for somebody or something else is no value for an old draft.
#[test]
fn a_question_ends_with_whatever_the_person_does_next() -> Result<()> {
    type Next = fn(&mut Chat, i64) -> Result<()>;
    let nexts: [(&str, Next); 6] = [
        ("another value", |chat, card| chat.tap(card, "5%").map(drop)),
        ("saved", |chat, card| chat.tap(card, "确认保存").map(drop)),
        ("closed", |chat, card| chat.tap(card, "取消").map(drop)),
        ("another card", |chat, _| chat.say(SECOND).map(drop)),
        ("a page", |chat, _| chat.say("/manage").map(drop)),
        ("a page turned", |chat, _| {
            let list = chat.say("/manage")?;
            chat.tap(list, "下一页").map(drop)
        }),
    ];
    for (what, next) in nexts {
        let mut chat = Chat::new()?;
        let card = chat.say(&format!("{ONE_ADDRESS} 鲸鱼A 3%"))?;
        chat.tap_new(card, "自定义比例")?;
        next(&mut chat, card)?;
        let before = (chat.state()?, chat.session(card)?.card);
        let heard = chat.say_all("7%", None)?;
        assert!(heard.is_empty(), "{what}: {}", chat.text(heard[0]));
        let now = (chat.state()?, chat.session(card)?.card);
        assert_eq!(
            serde_json::to_value(&now.1)?,
            serde_json::to_value(&before.1)?,
            "{what}"
        );
        assert_eq!(now.0, before.0, "{what}");
    }
    // The reply box itself still leads to the card, as long as that is open.
    let mut chat = Chat::new()?;
    let card = chat.say(ONE_ADDRESS)?;
    let ask = chat.tap_new(card, "自定义比例")?;
    chat.tap(card, "5%")?;
    assert!(chat.say_all("7%", Some(ask))?.is_empty());
    assert!(chat.has(card, "✓ ✏️ 7%"));
    Ok(())
}

/// "Only this one" takes accounts on Polymarket off as well, and turns automatic following
/// off. What has changed there since the card was drawn has not been seen by anybody.
#[test]
fn only_it_takes_nobody_off_whom_the_card_did_not_show() -> Result<()> {
    for auto in [false, true] {
        let mut chat = Chat::new()?;
        let card = chat.say(&format!("{ONE_ADDRESS} 鲸鱼A"))?;
        chat.tap(card, "只跟它")?;
        assert!(!chat.text(card).contains("Poly 名单里"));
        if auto {
            follow::set_auto(&chat.c, true, now())?;
        } else {
            let items = [Item {
                address: SECOND.into(),
                follow: true,
                name: "波利".into(),
            }];
            crate::poly::change(
                &chat.c,
                &chat.cfg,
                &items,
                false,
                By::Web,
                now(),
                &crate::poly::revision(&crate::poly::accounts(&chat.c)?)?,
            )?;
        }
        let before = chat.state()?;
        let said = chat.tap(card, "确认保存")?;
        assert!(said.starts_with("没有保存："), "{auto}: {said}");
        assert_eq!(chat.state()?, before, "{auto}");
        // Now it says so, and a second confirmation does it.
        let shown = match auto {
            true => "自动跟单现在开着",
            false => "Poly 名单里跟单的账号",
        };
        assert!(chat.text(card).contains(shown), "{}", chat.text(card));
        assert_eq!(chat.tap(card, "确认保存")?, "已保存生效");
        assert!(!follow::auto(&chat.c)?);
        assert!(crate::poly::accounts(&chat.c)?.values().all(|x| !x.follow));
    }
    // Every other change of the account has nothing to do with these two.
    let mut chat = Chat::new()?;
    let card = chat.say(&format!("{ONE_ADDRESS} 鲸鱼A"))?;
    follow::set_auto(&chat.c, true, now())?;
    assert_eq!(chat.tap(card, "确认保存")?, "已保存生效");
    Ok(())
}

/// What is said over a card takes room as well. Nothing that Telegram would cut off can be
/// confirmed, with or without it.
#[test]
fn a_list_that_only_fits_without_the_note_over_it_is_not_confirmed() -> Result<()> {
    // Notes that are `more` units long in all.
    let list = |more: usize| -> String {
        let of = |n: usize| more / 46 + usize::from(n <= more % 46);
        let line = |n: usize| format!("0x{n:040x} {}", "长".repeat(of(n)));
        (1..=46).map(line).collect::<Vec<_>>().join("\n")
    };
    let units = |chat: &Chat, card: i64| chat.text(card).encode_utf16().count();
    let mut chat = Chat::new()?;
    let card = chat.say(&list(92))?;
    let most = 92 + MESSAGE_UNITS - units(&chat, card);
    let mut seen = [false; 2];
    for less in (0..160).step_by(20) {
        let mut chat = Chat::new()?;
        let card = chat.say(&list(most - less))?;
        assert_eq!(units(&chat, card), MESSAGE_UNITS - less);
        assert!(chat.has(card, "确认批量保存"), "{less}");
        let other = [Item {
            address: THIRD.into(),
            follow: true,
            name: String::new(),
        }];
        follow::change(&chat.c, &chat.cfg, &chat.w, &other, By::Web, now())?;
        assert!(chat.tap(card, "确认批量保存")?.starts_with("没有保存："));
        let text = chat.text(card);
        assert!(text.starts_with("⚠️ 没有保存："), "{text}");
        let whole = text.contains(&format!("0x{:040x}", 46)) && !text.contains("已截断");
        let can = chat.has(card, "确认批量保存");
        assert!(whole || !can, "{less}: a cut list can be confirmed");
        seen[usize::from(can)] = true;
    }
    assert_eq!(seen, [true, true], "both sides of the limit are tried");
    Ok(())
}

/// The ledger keeps some values in another form than they were picked in: the part of a
/// switch that is off is none, and a value that says the same as the one in force is no
/// change. The card says what will really be kept.
#[test]
fn the_control_card_tells_what_is_really_kept() -> Result<()> {
    let mut chat = Chat::new()?;
    let card = chat.say("/switches")?;
    for (switch, part, value) in [
        ("盘口不足缩量", "缩量最低比例", "80%"),
        ("漏单补齐", "补齐有效期", "60 秒"),
    ] {
        chat.tap(card, "执行开关")?;
        chat.tap(card, switch)?;
        chat.tap(card, "资金与上限")?;
        chat.tap(card, "更多参数")?;
        chat.tap(card, part)?;
        chat.tap(card, value)?;
        assert!(chat.text(card).contains(&format!("\n• {part}：")), "{part}");
        chat.tap(card, "执行开关")?;
        chat.tap(card, switch)?;
        assert!(
            !chat.text(card).contains(&format!("\n• {part}：")),
            "{part}"
        );
    }
    assert!(
        chat.text(card).contains("没有待应用的改动"),
        "{}",
        chat.text(card)
    );
    chat.tap(card, "资金与上限")?;
    chat.tap(card, "单笔上限")?;
    chat.tap(card, "20 U")?;
    chat.tap(card, "确认应用")?;
    let said = chat.text(card);
    assert!(
        said.contains("1 项改动") && !said.contains("最低比例") && !said.contains("有效期"),
        "{said}"
    );
    let risk = chat.risk()?;
    assert_eq!((risk.min_fill_ratio, risk.catchup_max_age_ms), (ZERO, 0));
    // Half an hour is what the cool-down is without being set.
    chat.tap(card, "继续修改")?;
    chat.tap(card, "更多参数")?;
    chat.tap(card, "冷却时间")?;
    chat.tap(card, "30 分钟")?;
    assert!(chat.text(card).contains("没有待应用的改动"));
    chat.tap(card, "返回资金与上限")?;
    chat.tap(card, "单笔上限")?;
    chat.tap(card, "50 U")?;
    chat.tap(card, "确认应用")?;
    assert!(chat.text(card).contains("1 项改动"), "{}", chat.text(card));
    assert_eq!(chat.risk()?.wallet_cooldown_mins, 0);
    chat.tap(card, "继续修改")?;
    chat.tap(card, "执行开关")?;
    chat.tap(card, "新号自动跟单")?;
    let (version, audits) = (risk::risk_version(&chat.c)?, chat.audits("risk")?.len());
    chat.tap(card, "确认应用")?;
    assert!(follow::auto(&chat.c)?);
    assert_eq!(risk::risk_version(&chat.c)?, version);
    assert_eq!(
        chat.audits("risk")?.len(),
        audits,
        "no change of the limits"
    );
    Ok(())
}

/// A note lasts for every account that can have one.
#[test]
fn a_note_lasts_on_an_account_of_the_file_and_on_one_with_a_long_name() -> Result<()> {
    let mut chat = Chat::new()?;
    let a = chat.w.accounts[0].address.clone();
    let card = chat.say(&a)?;
    chat.tap(card, "删除账号")?;
    chat.tap(card, "确认删除")?;
    let card = chat.say(&format!("{a} 新名字"))?;
    chat.tap(card, "确认保存")?;
    let name = |chat: &Chat, a: &str| -> Result<String> {
        Ok(crate::monitor::Graph::load(&chat.c, &chat.w)?.accounts[a]
            .name
            .clone())
    };
    assert_eq!(name(&chat, &a)?, "新名字");
    assert!(
        chat.text(card).contains("\n新名字\n"),
        "{}",
        chat.text(card)
    );
    // Deleted and added again without a name, it is called as the last time.
    let card = chat.say(&a)?;
    chat.tap(card, "删除账号")?;
    chat.tap(card, "确认删除")?;
    let card = chat.say(&a)?;
    chat.tap(card, "确认保存")?;
    assert_eq!(name(&chat, &a)?, "新名字");
    // A name longer than a note can be, as the site gives some.
    let mut g = crate::monitor::Graph::load(&chat.c, &chat.w)?;
    let long = format!("{}\u{7}", "很长的名字".repeat(9));
    let mut other = g.accounts[&a].clone();
    (other.address, other.name) = (SECOND.into(), long);
    g.accounts.insert(SECOND.into(), other);
    g.save(&chat.c)?;
    let card = chat.say(SECOND)?;
    chat.tap(card, "👀 只观察")?;
    let ask = chat.tap_new(card, "改备注")?;
    chat.say_all("短", Some(ask))?;
    assert_eq!(chat.tap(card, "确认保存")?, "已保存生效");
    assert_eq!(name(&chat, SECOND)?, "短");
    Ok(())
}

/// Small ones: a filter longer than a button can carry, a code without a page, the way to
/// the switch of the takeover, and a way of taking over that cannot be previewed any more.
#[test]
fn what_cannot_be_shown_is_said_and_the_rest_stays_as_it_was() -> Result<()> {
    let mut chat = Chat::new()?;
    let long = format!("/tracking {}", "很长的筛选".repeat(12));
    let page = chat.say(&long)?;
    assert!(!chat.text(page).is_empty());
    // With a row of the ledger that cannot be read, the page says so. It is tried again by
    // a button where that can carry what was asked for.
    let risk = db::get::<Value>(&chat.c, "risk")?;
    db::put(&chat.c, "risk", "nothing of the kind")?;
    for (text, again) in [("/tracking 短", true), (long.as_str(), false)] {
        let page = chat.say(text)?;
        assert!(chat.text(page).starts_with("这一页没有读出来"), "{text}");
        assert_eq!(chat.has(page, "再试一次"), again, "{text}");
    }
    match risk {
        Some(risk) => db::put(&chat.c, "risk", &risk)?,
        None => drop(chat.c.execute("DELETE FROM kv WHERE key='risk'", [])?),
    }
    let list = chat.say("/manage")?;
    for code in ["v", "v:", "v:?"] {
        chat.press(list, code)?;
        assert!(chat.said.is_some(), "{code:?} leaves the button waiting");
    }
    let a = follow::list(&chat.c, &chat.cfg, &chat.w)?
        .first()
        .unwrap()
        .clone();
    chat.waiting(&a)?;
    let page = chat.say("/tracking")?;
    chat.tap(page, "预览手动接管")?;
    let way = chat.code(page, "去打开");
    let (_, new) = chat.press(page, &way)?;
    let at = new.first().copied().unwrap_or(page);
    assert!(chat.has(at, "允许手动接管"), "{:?}", chat.labels(at));
    // It is gone when the other way is picked: the card stays with what it has shown.
    let page = chat.say("/tracking")?;
    chat.tap(page, "预览手动接管")?;
    let shown = chat.text(page).to_owned();
    assert!(chat.has(page, "✓ 只跟后续新增"));
    chat.c
        .execute("DELETE FROM kv WHERE key LIKE 'net_track:%'", [])?;
    let said = chat.tap(page, "补齐到完整差额")?;
    assert!(!said.is_empty());
    assert!(chat.has(page, "✓ 只跟后续新增"), "{:?}", chat.labels(page));
    assert_eq!(chat.text(page).lines().nth(3), shown.lines().nth(3));
    Ok(())
}

/// A long report is cut between its lines, with the head on every page and the foot whole.
#[test]
fn the_pages_of_a_long_report_are_whole() -> Result<()> {
    let chat = Chat::new()?;
    let desk = chat.bot.desk(&chat.c, PERSON, now())?;
    let lines: Vec<String> = (0..700)
        .map(|n| format!("第 {n} 行，{}", "字".repeat(n % 23)))
        .collect();
    let (_, pages) = paged(&desk, "报告", &lines.join("\n"), 1)?;
    assert!(pages > 2);
    let mut all = vec![];
    for page in 1..=pages {
        let (screen, _) = paged(&desk, "报告", &lines.join("\n"), page)?;
        assert!(screen.text.starts_with("【"), "{page}");
        assert!(
            screen.text.encode_utf16().count() <= MESSAGE_UNITS,
            "{page}"
        );
        assert!(
            screen.text.ends_with(&format!("（第 {page}/{pages} 页）")),
            "{page}"
        );
        all.extend(
            screen
                .text
                .lines()
                .filter(|l: &&str| l.starts_with("第 "))
                .map(str::to_owned),
        );
    }
    assert_eq!(all, lines);
    Ok(())
}

/// Two taps on the same confirmation in a row: the second shows the receipt again, and the
/// first, which is not shown any more, has still kept the alerts of its change back.
#[tokio::test]
async fn a_second_tap_does_not_bring_back_the_alerts_of_the_change() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let path = tmp.path().join("cards.sqlite");
    let url = api_like(|method, _| match method {
        "sendmessage" => done(json!({"message_id": 500})),
        _ => done(json!(true)),
    })
    .await?;
    let bot = on_disk(&path, url)?;
    let mut c = db::open(&path)?;
    let person = |id: i64, text: &str| {
        json!({"message": {"message_id": id, "chat": {"id": PERSON, "type": "private"},
            "from": {"id": PERSON}, "text": text}})
    };
    let opened = bot.react(&mut c, &person(1, &format!("{ONE_ADDRESS} 鲸鱼A 3%")))?;
    let code = opened[0].body["reply_markup"]["inline_keyboard"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|row| row.as_array().unwrap())
        .find(|b| b["text"].as_str().unwrap().contains("确认保存"))
        .unwrap()["callback_data"]
        .clone();
    let tap = |id: &str| {
        json!({"callback_query": {"id": id, "from": {"id": PERSON}, "data": code,
            "message": {"message_id": 500, "chat": {"id": PERSON, "type": "private"}}}})
    };
    let (first, second) = (bot.react(&mut c, &tap("a"))?, bot.react(&mut c, &tap("b"))?);
    // Both are there before the sender comes to them.
    let (send, inbox) = mpsc::unbounded_channel();
    send.send(first)?;
    send.send(second)?;
    drop(send);
    let db = Arc::new(std::sync::Mutex::new(db::open(&path)?));
    bot.clone().run_calls(inbox, db).await;
    let left: i64 = c.query_row(
        "SELECT count(*) FROM delivery WHERE state='queued' AND chat=?",
        [PERSON],
        |r| r.get(0),
    )?;
    assert_eq!(left, 0, "the receipt says it already");
    Ok(())
}
