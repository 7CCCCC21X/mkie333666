//! Taps on buttons, and the messages that a card or a page with buttons answers: who may ask
//! for what, and the calls to the Bot API that show it. These go out at once, not through the
//! queue of the alerts.
use super::*;
use std::{
    collections::VecDeque,
    panic::{AssertUnwindSafe, catch_unwind},
    sync::Mutex,
};
use tokio::sync::mpsc;

const ANSWER: &str = "answerCallbackQuery";
pub(super) const SEND: &str = "sendMessage";
pub(super) const EDIT: &str = "editMessageText";
const EDIT_BUTTONS: &str = "editMessageReplyMarkup";
const REACT: &str = "setMessageReaction";
/// Taps already handled, kept to skip one that Telegram delivers again.
const SEEN_TAPS: usize = 500;
/// A call that did not get through is tried this often in all.
const TRIES: u32 = 3;
/// And not sooner or later than this many seconds after the last try, whatever Telegram asks.
const WAIT: (u64, u64) = (1, 30);

/// One call to the Bot API.
#[derive(Clone, Debug)]
pub(super) struct Call {
    pub(super) method: &'static str,
    pub(super) body: Value,
    pub(super) after: After,
    /// The key of the plain reply that goes through the queue instead when Telegram never
    /// took this one.
    pub(super) otherwise: Option<String>,
}
/// What is noted once a call has got through.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum After {
    Nothing,
    /// It is the receipt of a save, which tells this chat what these alerts would.
    Told(Vec<String>),
    /// It shows the card with this token.
    Card(String),
    /// A reply to it holds the addresses for this change.
    Prompt(Mode),
}
impl After {
    /// Adds what was to be done after another call, which is not made.
    fn take_in(&mut self, other: Self) {
        match (&mut *self, other) {
            (Self::Told(all), Self::Told(more)) => all.extend(more),
            (Self::Nothing, other) => *self = other,
            _ => {}
        }
    }
}
impl Call {
    fn plain(method: &'static str, body: Value) -> Self {
        Self {
            method,
            body,
            after: After::Nothing,
            otherwise: None,
        }
    }
    /// Whether it ends the wait that a button shows.
    pub(super) fn answers(&self) -> bool {
        self.method == ANSWER
    }
    /// Whether it changes the same message as `other`, which then need not be shown.
    fn replaces(&self, other: &Self) -> bool {
        self.method == EDIT
            && other.method == EDIT
            && self.body["chat_id"] == other.body["chat_id"]
            && self.body["message_id"] == other.body["message_id"]
    }
}
/// The alerts of a change that somebody has made. The receipt on the card says the same to
/// the chat it is in. All others that come with a change, such as a limit that is used up,
/// are told as ever.
const OF_A_CHANGE: [&str; 9] = [
    risk::CHANGED,
    risk::RATIO_CHANGED,
    follow::CHANGED,
    follow::ADDED,
    follow::MUTED_ALERT,
    follow::DELETED_ALERT,
    follow::RESTORED_ALERT,
    crate::poly::CHANGED,
    crate::net_pos::TAKEN_OVER,
];
/// How long they are held back for it. Without a receipt by then, they go out after all.
const HELD_MS: i64 = 15_000;

/// Ends the wait the button shows, with a word for the person if there is one. `alert` shows
/// it in a box that has to be closed.
pub(super) fn answer(tap: &str, text: &str, alert: bool) -> Call {
    let mut body = json!({"callback_query_id": tap});
    if !text.is_empty() {
        // Telegram takes up to 200 characters.
        body["text"] = json!(crate::units::clip(text, 190));
        body["show_alert"] = json!(alert);
    }
    Call::plain(ANSWER, body)
}
/// Shows `screen` in the place of a message of this bot.
pub(super) fn edit(chat: i64, message: i64, screen: &Screen) -> Call {
    let mut body = screen.body(chat);
    body["message_id"] = json!(message);
    Call::plain(EDIT, body)
}
/// Takes the buttons of a message away.
fn bare(chat: i64, message: i64) -> Call {
    let none = json!({"inline_keyboard": []});
    Call::plain(
        EDIT_BUTTONS,
        json!({"chat_id": chat, "message_id": message, "reply_markup": none}),
    )
}
/// Shows `screen` in a message of its own.
pub(super) fn send(chat: i64, screen: &Screen) -> Call {
    Call::plain(SEND, screen.body(chat))
}

/// A tap on a button, by somebody who may use this bot.
pub(super) struct Tap<'a> {
    /// Telegram's name for it, which it has to be answered by.
    pub(super) id: &'a str,
    pub(super) chat: i64,
    pub(super) user: i64,
    /// The message the button is under.
    pub(super) message: i64,
    /// In the chat of that person with the bot, where settings can be changed.
    pub(super) private: bool,
    pub(super) code: &'a str,
    pub(super) time: i64,
}
/// A message that may ask something of the bot, from somebody who may use it.
pub(super) struct Heard<'a> {
    pub(super) chat: i64,
    pub(super) message: i64,
    pub(super) user: i64,
    pub(super) text: &'a str,
    pub(super) private: bool,
    /// The message of this bot that it replies to.
    pub(super) quoted: Option<&'a Value>,
}

/// Starts the line by which a question for a value names its card and its setting.
const ASKED: &str = "（卡片 #";
/// The card and the setting that the quoted question of this bot asked for.
fn asked_by(quoted: &Value) -> Option<(&str, &str)> {
    let (_, rest) = quoted["text"].as_str()?.rsplit_once(ASKED)?;
    let (token, rest) = rest.split_once('.')?;
    let (field, _) = rest.split_once('）')?;
    Some((token, field))
}
/// Words that take the value of a single wallet away, so that the one for everybody holds.
pub(super) fn says_default(text: &str) -> bool {
    matches!(
        text.trim().to_ascii_lowercase().as_str(),
        "default" | "默认" | "全局" | "沿用全局"
    )
}

/// What becomes of a card once a tap has been worked out.
enum Then {
    /// These calls, and nothing to keep.
    Calls(Vec<Call>),
    /// The card as it is now, and the calls that show it.
    Keep(Box<Session>, Vec<Call>),
    /// Save the draft.
    Save(Box<Session>, &'static str),
    /// It asks for a value of this setting.
    Ask(Box<Session>, Question),
}

/// Splits a refusal, which is meant for the person, from a real error.
pub(super) fn refused<T>(done: Result<T>) -> Result<std::result::Result<T, String>> {
    match done {
        Ok(done) => Ok(Ok(done)),
        Err(e) => match e.downcast_ref::<Refused>() {
            Some(why) => Ok(Err(why.0.clone())),
            None => Err(e),
        },
    }
}
/// Reads the ledger at one moment, without holding up anybody who writes.
pub(super) fn read<T>(db: &mut Connection, f: impl FnOnce(&Connection) -> Result<T>) -> Result<T> {
    let tx = db.transaction()?;
    f(&tx)
}
/// Whether trying again can help: the ledger was busy, or the disk did not take a write.
fn may_pass(e: &anyhow::Error) -> bool {
    use rusqlite::ErrorCode::{DatabaseBusy, DatabaseLocked, DiskFull, SystemIoFailure};
    let code = |cause: &(dyn std::error::Error + 'static)| {
        let e = cause.downcast_ref::<rusqlite::Error>()?;
        e.sqlite_error_code()
    };
    e.chain().filter_map(code).any(|code| {
        matches!(
            code,
            DatabaseBusy | DatabaseLocked | DiskFull | SystemIoFailure
        )
    })
}

impl Bot {
    /// What the cards work with while `c` is read or written.
    pub(super) fn desk<'a>(&'a self, c: &'a Connection, user: i64, time: i64) -> Result<Desk<'a>> {
        let (cfg, w) = self.settings.as_deref().context("缺少设置")?;
        Ok(Desk {
            c,
            cfg,
            w,
            user,
            time,
        })
    }
    /// Who wrote a message and what it says, if this bot listens to them.
    pub(super) fn heard<'a>(&self, update: &'a Value) -> Option<Heard<'a>> {
        let m = &update["message"];
        let (chat, message, user, text) = (
            m["chat"]["id"].as_i64()?,
            m["message_id"].as_i64()?,
            m["from"]["id"].as_i64()?,
            m["text"].as_str()?,
        );
        if !self.poll
            || !self.chats.contains(&chat)
            || !self.users.contains(&user)
            || m["from"]["is_bot"] == true
            || m.get("sender_chat").is_some()
            || m.get("forward_origin").is_some()
        {
            return None;
        }
        let me = self.name.get();
        let to = &m["reply_to_message"];
        let from_me = to["from"]["is_bot"] == true
            && me.is_none_or(|me| {
                to["from"]["username"]
                    .as_str()
                    .is_some_and(|name| name.eq_ignore_ascii_case(me))
            });
        Some(Heard {
            chat,
            message,
            user,
            text,
            // Telegram gives a private chat the id of the person in it.
            private: m["chat"]["type"] == "private" && chat == user,
            quoted: from_me.then_some(to),
        })
    }
    /// The change that a prompt of this bot asked addresses for, when the message replies to
    /// it. The noted id of the prompt counts first: it holds for every page of a long one.
    pub(super) fn replied(&self, db: &Connection, m: &Heard) -> Option<Mode> {
        let to = m.quoted?;
        let noted = || {
            let id = to["message_id"].as_i64()?;
            let key = format!("{}:prompts:{}", self.scope, m.chat);
            let list = db::get::<Vec<(i64, String)>>(db, &key).ok().flatten()?;
            let (_, tag) = list.into_iter().rev().find(|(known, _)| *known == id)?;
            Mode::ALL.into_iter().find(|mode| mode.ask_tag() == tag)
        };
        noted().or_else(|| {
            let text = to["text"].as_str()?;
            Mode::ALL
                .into_iter()
                .find(|mode| text.contains(mode.prompt()))
        })
    }
    /// Notes a message as answered. False for one that was answered before: a repeat delivery
    /// is recognised by the message, whose id never repeats within a chat.
    pub(super) fn first_time(&self, c: &Connection, chat: i64, message: i64) -> Result<bool> {
        let key = format!("{}:seen", self.scope);
        let mut seen = db::get::<Vec<(i64, i64)>>(c, &key)?.unwrap_or_default();
        if seen.contains(&(chat, message)) {
            return Ok(false);
        }
        seen.push((chat, message));
        let extra = seen.len().saturating_sub(SEEN_COMMANDS);
        seen.drain(..extra);
        db::put(c, &key, &seen)?;
        Ok(true)
    }
    /// The same for a tap, by the name Telegram gives it.
    fn first_tap(&self, c: &Connection, tap: &str) -> Result<bool> {
        let key = format!("{}:taps", self.scope);
        let mut seen = db::get::<Vec<String>>(c, &key)?.unwrap_or_default();
        if seen.iter().any(|known| known == tap) {
            return Ok(false);
        }
        seen.push(tap.to_owned());
        let extra = seen.len().saturating_sub(SEEN_TAPS);
        seen.drain(..extra);
        db::put(c, &key, &seen)?;
        Ok(true)
    }
    /// Where the value is noted that a card last asked this person for.
    fn asking_key(&self, chat: i64, user: i64) -> String {
        format!("{}:asking:{chat}:{user}", self.scope)
    }
    /// A card or a page ends whatever was waited for before it: a confirmation, as in
    /// `handle`, and the value that another card had asked for.
    fn end_waits(&self, c: &Connection, m: &Heard) -> Result<()> {
        let (chat, user) = (m.chat, m.user);
        for what in ["confirm", "plan", "asking"] {
            let key = format!("{}:{what}:{chat}:{user}", self.scope);
            c.execute("DELETE FROM kv WHERE key=?", [key])?;
        }
        Ok(())
    }

    /// Everything one update asks for, as the calls that answer it. What goes through the
    /// queue of the alerts instead is left there by `handle`.
    ///
    /// A fault in a card or a page ends with plain words or with a word about it, and never
    /// with the process, which also trades. A ledger that is busy is tried again, as with
    /// every other command.
    pub(super) fn react(&self, db: &mut Connection, update: &Value) -> Result<Vec<Call>> {
        let why = match catch_unwind(AssertUnwindSafe(|| self.shown(db, update))) {
            Ok(Ok(Some(calls))) => return Ok(calls),
            Ok(Ok(None)) => String::new(),
            Ok(Err(e)) if may_pass(&e) => return Err(e),
            Ok(Err(e)) => format!("{e:#}"),
            Err(_) => "程序出错".to_owned(),
        };
        let tap = update["callback_query"]["id"].as_str();
        if why.is_empty() {
            self.handle(db, update)?;
            return Ok(vec![]);
        }
        eprintln!("Telegram 卡片或页面没有处理成功：{why}");
        let text = format!("出错了，没有保存任何改动：{why}");
        if let Some(id) = tap {
            return Ok(vec![answer(id, &text, true)]);
        }
        if self.handle(db, update)? {
            return Ok(vec![]);
        }
        Ok(self.heard(update).map_or(vec![], |m| {
            let screen = Screen { text, rows: vec![] };
            vec![send(m.chat, &screen)]
        }))
    }
    /// Forgets the value that a card waits for, if one does. The reply box stays, and a reply
    /// to it still finds its card.
    fn stop_asking(&self, db: &mut Connection, chat: i64, user: i64) -> Result<()> {
        let key = self.asking_key(chat, user);
        if db::get::<Value>(db, &key)?.is_some() {
            db::write(db, |c| {
                c.execute("DELETE FROM kv WHERE key=?", [&key])?;
                Ok(())
            })?;
        }
        Ok(())
    }
    /// What an update asks of the cards and of the pages with buttons.
    fn shown(&self, db: &mut Connection, update: &Value) -> Result<Option<Vec<Call>>> {
        match update.get("callback_query") {
            Some(q) => self.tapped(db, q).map(Some),
            None => self.said(db, update),
        }
    }
    /// Ends the wait a button shows, without waiting for it here. Should it fail, the wait
    /// ends by itself after a while.
    pub(super) fn answer_now(&self, call: Call) {
        let bot = self.clone();
        tokio::spawn(async move { bot.call(call.method, call.body).await.ok() });
    }

    /// Who tapped, if this bot listens to that chat at all, and whether they may.
    fn tap_of<'a>(&self, q: &'a Value) -> Option<(Tap<'a>, bool)> {
        let m = &q["message"];
        let (id, user) = (q["id"].as_str()?, q["from"]["id"].as_i64()?);
        let (chat, message) = (m["chat"]["id"].as_i64()?, m["message_id"].as_i64()?);
        if !self.poll || !self.chats.contains(&chat) {
            return None;
        }
        let may = self.users.contains(&user) && q["from"]["is_bot"] != true;
        let tap = Tap {
            id,
            chat,
            user,
            message,
            private: m["chat"]["type"] == "private" && chat == user,
            code: q["data"].as_str().unwrap_or_default(),
            time: now(),
        };
        Some((tap, may))
    }
    /// The answer to a tap that only asks for a page. It needs no words, so it goes out
    /// before the page is built, which takes longer than the rest.
    pub(super) fn quick(&self, update: &Value) -> Option<Call> {
        let (tap, may) = self.tap_of(&update["callback_query"])?;
        (may && tap.code.starts_with(PAGE)).then(|| answer(tap.id, "", false))
    }
    /// What a tap comes to. Pages can be turned by everybody on the list, in every chat of
    /// this bot. Everything else takes the private chat of the person who taps.
    pub(super) fn tapped(&self, db: &mut Connection, q: &Value) -> Result<Vec<Call>> {
        let Some((tap, may)) = self.tap_of(q) else {
            return Ok(vec![]);
        };
        if !may {
            return Ok(vec![answer(
                tap.id,
                "你不在这个机器人的用户名单里，不能操作",
                true,
            )]);
        }
        let (family, rest) = tap.code.split_once(':').unwrap_or((tap.code, ""));
        if tap.private {
            // Who taps something else does not answer what a card has asked for.
            self.stop_asking(db, tap.chat, tap.user)?;
        }
        if family == "v" {
            let screen = self.view(db, rest, tap.private);
            let shown = edit(tap.chat, tap.message, &screen);
            // A page is answered before it is built, except under a name that is none.
            let answered = tap.code.starts_with(PAGE);
            let calls = (!answered).then(|| answer(tap.id, "", false));
            return Ok(calls.into_iter().chain([shown]).collect());
        }
        if !tap.private {
            let why = "群里只能看。要改设置，请私信机器人";
            return Ok(vec![answer(tap.id, why, true)]);
        }
        if self.settings.is_none() {
            let why = "只能由常驻进程处理，请在运行机器人的服务器上操作";
            return Ok(vec![answer(tap.id, why, true)]);
        }
        match family {
            "c" => self.card_tapped(db, &tap, rest),
            "a" | "p" => self.account_tapped(db, &tap, family == "p", rest),
            "o" | "i" => self.opener_tapped(db, &tap, family == "i", rest),
            _ => Ok(vec![answer(tap.id, "这个按钮已经失效了", true)]),
        }
    }

    /// A tap on a card. What it does to the draft is worked out on a snapshot of the ledger,
    /// since a fill must not wait for that. Only the result is written, and a save is checked
    /// again in the write that makes it.
    fn card_tapped(&self, db: &mut Connection, tap: &Tap, rest: &str) -> Result<Vec<Call>> {
        let (token, code) = rest.split_once(':').unwrap_or((rest, ""));
        let (id, chat, message) = (tap.id, tap.chat, tap.message);
        let then = read(db, |c| {
            let desk = self.desk(c, tap.user, tap.time)?;
            let Some(mut s) = Session::load(c, token)? else {
                return Ok(Then::Calls(vec![
                    answer(id, "这张卡片已经失效，没有保存任何改动。请重新打开", true),
                    bare(chat, message),
                ]));
            };
            if (s.head.chat, s.head.user) != (chat, tap.user)
                || s.head.message != 0 && s.head.message != message
            {
                let why = "这张卡片不是你在这里打开的，没有生效";
                return Ok(Then::Calls(vec![answer(id, why, true)]));
            }
            s.head.message = message;
            match s.head.state {
                State::Saved => {
                    let shown = s.receipt.clone().unwrap_or_default();
                    return Ok(Then::Calls(vec![
                        answer(id, "这张卡片已经保存过了，没有重复保存", false),
                        edit(chat, message, &shown),
                    ]));
                }
                State::Closed => {
                    return Ok(Then::Calls(vec![
                        answer(id, "这张卡片已经关掉了", false),
                        bare(chat, message),
                    ]));
                }
                State::Open if s.late(tap.time) => {
                    let gone = expired(&desk, &s)?;
                    s.head.state = State::Closed;
                    let calls = vec![answer(id, LATE, true), edit(chat, message, &gone)];
                    return Ok(Then::Keep(Box::new(s), calls));
                }
                State::Open => {}
            }
            let before = s.card.clone();
            let why = match s.tap(&desk, code)? {
                Step::Show => None,
                // Without a new reading the card stays as it was shown.
                Step::Anew => refused(s.rebase(&desk))?.err().inspect(|_| s.card = before),
                Step::Refuse(why) => Some(why),
                Step::Ask(question) => {
                    s.head.touched_ms = tap.time;
                    return Ok(Then::Ask(Box::new(s), question));
                }
                Step::Save { what, picture }
                    if picture == s.head.picture && s.head.offers.iter().any(|x| x == what) =>
                {
                    return Ok(Then::Save(Box::new(s), what));
                }
                // A tap that was on its way while the card changed.
                Step::Save { .. } => Some("卡片刚刚更新过，请看一眼再点确认".to_owned()),
                Step::Close => {
                    s.head.state = State::Closed;
                    let shown = match &s.head.back {
                        // Built below, after this reading.
                        Some(_) => None,
                        None => Some(Screen {
                            text: format!(
                                "{}\n已取消，没有保存任何改动。",
                                desk.head("卡片已关闭")?
                            ),
                            rows: vec![],
                        }),
                    };
                    let mut calls = vec![answer(id, "已取消，没有保存任何改动", false)];
                    calls.extend(shown.map(|x| edit(chat, message, &x)));
                    return Ok(Then::Keep(Box::new(s), calls));
                }
            };
            let screen = s.draw(&desk)?;
            let calls = vec![
                answer(id, why.as_deref().unwrap_or_default(), why.is_some()),
                edit(chat, message, &screen),
            ];
            Ok(Then::Keep(Box::new(s), calls))
        })?;
        let back = match &then {
            Then::Keep(s, _) if s.head.state == State::Closed => s.head.back.clone(),
            _ => None,
        };
        let asking = self.asking_key(chat, tap.user);
        let mut calls = db::write(db, |c| {
            let first = self.first_tap(c, id)?;
            // Delivered again, a confirmation does not save a second time. The rest only
            // shows what the card is now, which the person may not have seen.
            if !first && matches!(then, Then::Save(..)) {
                return Ok(vec![answer(id, "", false)]);
            }
            let desk = self.desk(c, tap.user, tap.time)?;
            match then {
                Then::Calls(calls) => Ok(calls),
                Then::Keep(s, calls) => {
                    s.save(c)?;
                    Ok(calls)
                }
                Then::Ask(s, question) => {
                    db::put(c, &asking, &(token, &question.field, tap.time))?;
                    s.save(c)?;
                    Ok(vec![
                        answer(id, "", false),
                        ask_for(chat, token, &question, None),
                    ])
                }
                Then::Save(mut s, what) => match saved_quietly(&desk, &s, what) {
                    Ok((shown, alerts)) => {
                        s.head.state = State::Saved;
                        s.head.touched_ms = tap.time;
                        s.receipt = Some(shown.clone());
                        s.save(c)?;
                        Ok(vec![
                            answer(id, "已保存生效", false),
                            Call {
                                after: After::Told(alerts),
                                ..edit(chat, message, &shown)
                            },
                        ])
                    }
                    Err(e) => {
                        let Some(why) = e.downcast_ref::<Refused>() else {
                            return Err(e);
                        };
                        let why = format!("没有保存：{}", why.0);
                        let screen = match refused(s.rebase(&desk))? {
                            Ok(()) => {
                                s.head.note = Some(format!(
                                    "{why}\n下面已换成最新的情况，你改的都还在。请再核对一遍。"
                                ));
                                s.draw(&desk)?
                            }
                            // There is nothing left that the card could change.
                            Err(gone) => {
                                s.head.state = State::Closed;
                                Screen {
                                    text: format!("{}\n{gone}", desk.head("没有保存")?),
                                    rows: vec![],
                                }
                            }
                        };
                        s.save(c)?;
                        Ok(vec![answer(id, &why, true), edit(chat, message, &screen)])
                    }
                },
            }
        })?;
        if let Some(view) = back {
            let screen = self.view(db, &view, true);
            calls.push(edit(chat, message, &screen));
        }
        Ok(calls)
    }

    /// Keeps a new card and shows it: in the place of the message `over`, or in its own.
    /// `first` marks what asked for it as answered, and says whether it was not before.
    pub(super) fn opened(
        &self,
        db: &mut Connection,
        mut s: Session,
        screen: &Screen,
        over: Option<i64>,
        time: i64,
        first: impl FnOnce(&Connection) -> Result<bool>,
    ) -> Result<Vec<Call>> {
        let chat = s.head.chat;
        s.head.message = over.unwrap_or(0);
        db::write(db, |c| {
            if !first(c)? {
                return Ok(vec![]);
            }
            sweep(c, time)?;
            s.save(c)?;
            Ok(vec![match over {
                Some(message) => edit(chat, message, screen),
                None => Call {
                    after: After::Card(s.head.token.clone()),
                    otherwise: Some(format!("{}:{chat}:card:{}", self.scope, s.head.token)),
                    ..send(chat, screen)
                },
            }])
        })
    }
    /// The same for a tap, which is answered as well.
    pub(super) fn opened_by_tap(
        &self,
        db: &mut Connection,
        tap: &Tap,
        s: Session,
        screen: &Screen,
        over: bool,
    ) -> Result<Vec<Call>> {
        let over = over.then_some(tap.message);
        let calls = self.opened(db, s, screen, over, tap.time, |c| self.first_tap(c, tap.id))?;
        Ok([answer(tap.id, "", false)]
            .into_iter()
            .chain(calls)
            .collect())
    }
    /// A change that needs no card, made by one tap: what it says is shown over the chat.
    pub(super) fn done_by_tap(
        &self,
        db: &mut Connection,
        tap: &Tap,
        change: impl FnOnce(&Connection) -> Result<String>,
    ) -> Result<Vec<Call>> {
        db::write(db, |c| {
            if !self.first_tap(c, tap.id)? {
                return Ok(vec![answer(tap.id, "", false)]);
            }
            Ok(vec![answer(tap.id, &change(c)?, true)])
        })
    }

    /// What a message asks of the cards and of the pages with buttons. None leaves it to
    /// `handle`, which answers through the queue.
    fn said(&self, db: &mut Connection, update: &Value) -> Result<Option<Vec<Call>>> {
        if self.settings.is_none() {
            return Ok(None);
        }
        let Some(m) = self.heard(update) else {
            return Ok(None);
        };
        let me = self.name.get().map(String::as_str);
        let time = now();
        if m.private {
            // A value that a card asked for. Commands and buttons keep their meaning while
            // the reply box is open.
            let plain = ask(m.text, me, None);
            let free = matches!(plain, None | Some(Ask::Paste(_) | Ask::Cancel));
            if free && let Some((token, field)) = m.quoted.and_then(asked_by) {
                return self.value_typed(db, &m, token, field, time).map(Some);
            }
            // The same without the reply box, as long as a card waits for it.
            if matches!(plain, None | Some(Ask::Cancel))
                && self.replied(db, &m).is_none()
                && let Some((token, field, asked)) =
                    db::get::<(String, String, i64)>(db, &self.asking_key(m.chat, m.user))?
                && (0..=CARD_MS).contains(&(time - asked))
            {
                return self.value_typed(db, &m, &token, &field, time).map(Some);
            }
        }
        // Accounts pasted with a slip among them are shown with what was left out.
        let asked = ask(m.text, me, self.replied(db, &m))
            .or_else(|| m.private.then(|| pasted(m.text)).flatten());
        match asked {
            Some(asked) => self.shown_for(db, &m, asked, time),
            None => Ok(None),
        }
    }

    /// A value that was typed for a card: into the draft, and the card is shown anew in its
    /// place. One that cannot be read is asked for again, and the draft stays as it was.
    fn value_typed(
        &self,
        db: &mut Connection,
        m: &Heard,
        token: &str,
        field: &str,
        time: i64,
    ) -> Result<Vec<Call>> {
        let (chat, user) = (m.chat, m.user);
        let plain = |text: String| Screen { text, rows: vec![] };
        let (kept, calls, waits) = read(db, |c| {
            let desk = self.desk(c, user, time)?;
            let found =
                Session::load(c, token)?.filter(|s| (s.head.chat, s.head.user) == (chat, user));
            let Some(mut s) = found else {
                let gone = plain("这张卡片已经失效，没有保存任何改动。请重新打开。".into());
                return Ok((None, vec![send(chat, &gone)], false));
            };
            if s.head.state != State::Open {
                let gone = plain("这张卡片已经保存或关掉了，这个值没有用上。".into());
                return Ok((None, vec![send(chat, &gone)], false));
            }
            if s.late(time) {
                let gone = expired(&desk, &s)?;
                let mut calls = vec![send(chat, &gone)];
                if s.head.message != 0 {
                    calls.push(edit(chat, s.head.message, &gone));
                }
                s.head.state = State::Closed;
                return Ok((Some(s), calls, false));
            }
            s.head.touched_ms = time;
            if matches!(m.text.trim(), CANCEL_BUTTON | "cancel") {
                let text = "已放弃这次输入。卡片还在，其他设置都没动。";
                return Ok((Some(s), vec![send(chat, &plain(text.into()))], false));
            }
            if let Err(why) = s.typed(&desk, field, m.text)? {
                let again = s.question(&desk, field)?;
                let call = match again {
                    Some(question) => ask_for(chat, token, &question, Some(&why)),
                    None => send(chat, &plain(why)),
                };
                return Ok((Some(s), vec![call], true));
            }
            let screen = s.draw(&desk)?;
            let mut calls = vec![taken(chat, m.message)];
            if s.head.message != 0 {
                calls.push(edit(chat, s.head.message, &screen));
            }
            Ok((Some(s), calls, false))
        })?;
        let asking = self.asking_key(chat, user);
        db::write(db, |c| {
            if !self.first_time(c, chat, m.message)? {
                return Ok(vec![]);
            }
            self.end_waits(c, m)?;
            if let Some(s) = &kept {
                s.save(c)?;
            }
            if waits {
                db::put(c, &asking, &(token, field, time))?;
            }
            Ok(calls)
        })
    }
    /// Answers a message with a page that has buttons, as `calls` show it.
    pub(super) fn answered(
        &self,
        db: &mut Connection,
        m: &Heard,
        calls: Vec<Call>,
    ) -> Result<Vec<Call>> {
        db::write(db, |c| {
            if !self.first_time(c, m.chat, m.message)? {
                return Ok(vec![]);
            }
            self.end_waits(c, m)?;
            Ok(calls)
        })
    }
    /// A page with buttons for a chat. Should it not get through, the queue has its text.
    pub(super) fn page_call(&self, m: &Heard, screen: Screen) -> Call {
        let screen = match m.private {
            true => screen,
            false => screen.read_only(),
        };
        Call {
            otherwise: Some(format!("{}:{}:{}", self.scope, m.chat, m.message)),
            ..send(m.chat, &screen)
        }
    }
    /// Ends every wait for a confirmation once a card is opened by a message.
    pub(super) fn first_and_last(&self, c: &Connection, m: &Heard) -> Result<bool> {
        if !self.first_time(c, m.chat, m.message)? {
            return Ok(false);
        }
        self.end_waits(c, m)?;
        Ok(true)
    }

    /// Sends the calls that answer people, one after the other and apart from the polling,
    /// which must not wait for them. Ends with the process that hands them over.
    pub(super) async fn run_calls(
        self,
        mut inbox: mpsc::UnboundedReceiver<Vec<Call>>,
        db: Arc<Mutex<Connection>>,
    ) {
        let mut queue: VecDeque<Call> = VecDeque::new();
        loop {
            if queue.is_empty() {
                match inbox.recv().await {
                    Some(calls) => queue.extend(calls),
                    None => return,
                }
            }
            while let Ok(calls) = inbox.try_recv() {
                queue.extend(calls);
            }
            let Some(call) = queue.pop_front() else {
                continue;
            };
            // With a later picture of the same message waiting, this one is already old. What
            // is to be noted once it is there is then noted with the later one.
            if let Some(later) = queue.iter_mut().find(|later| later.replaces(&call)) {
                later.after.take_in(call.after);
                continue;
            }
            self.place(call, &db).await;
        }
    }
    /// Makes one call, and notes what comes of it.
    async fn place(&self, mut call: Call, db: &Arc<Mutex<Connection>>) {
        let mut tries = 1;
        let sent = loop {
            match self.call(call.method, call.body.clone()).await {
                // Telegram refuses the whole message over a mark it cannot place. The text
                // matters more than the marks, so it goes again without them.
                Err(SendResult::Rejected(400)) if call.body.get("entities").is_some() => {
                    call.body.as_object_mut().map(|b| b.remove("entities"));
                }
                Err(SendResult::Retry(wait, _)) if tries < TRIES && call.method != REACT => {
                    tries += 1;
                    sleep(Duration::from_secs(wait.clamp(WAIT.0, WAIT.1))).await;
                }
                sent => break sent,
            }
        };
        let (chat, bot, db) = (call.body["chat_id"].as_i64(), self.clone(), db.clone());
        let noted = match (sent, call.after, call.otherwise, chat) {
            (Ok(v), After::Card(token), _, _) => {
                v["message_id"].as_i64().map(|id| Noted::Card(token, id))
            }
            (Ok(v), After::Prompt(mode), _, Some(chat)) => v["message_id"]
                .as_i64()
                .map(|id| Noted::Prompt(mode, chat, id)),
            (Ok(_), After::Told(alerts), _, Some(chat)) => {
                (!alerts.is_empty()).then_some(Noted::Told(chat, alerts))
            }
            (Ok(_), ..) => None,
            (Err(e), after, otherwise, chat) => {
                if call.method != REACT {
                    let code = match e {
                        SendResult::Retry(_, code) | SendResult::Rejected(code) => code,
                        SendResult::Sent => 0,
                    };
                    eprintln!("Telegram 卡片或按钮没有送达，状态码 {code}");
                }
                let text = match after {
                    After::Card(_) => "卡片没有发出去，没有保存任何改动。请重新发送一次。",
                    _ => call.body["text"].as_str().unwrap_or_default(),
                };
                // The head of a page names the chat's mode and time, as an alert's does.
                let text = match text.starts_with('【') {
                    true => text.split_once('\n').map_or("", |(_, rest)| rest),
                    false => text,
                };
                match (otherwise, chat) {
                    (Some(key), Some(chat)) => Some(Noted::Instead(key, chat, text.to_owned())),
                    _ => None,
                }
            }
        };
        let Some(noted) = noted else {
            return;
        };
        let saved = tokio::task::spawn_blocking(move || {
            let mut c = db
                .lock()
                .map_err(|_| anyhow::anyhow!("Telegram 指令数据库连接锁异常"))?;
            db::write(&mut c, |c| bot.note(c, noted))
        })
        .await;
        match saved {
            Ok(Ok(())) => self.wake.notify_one(),
            // The first tap on a card binds it just as well.
            _ => eprintln!("Telegram 卡片的编号没有记下来，不影响使用"),
        }
    }
    pub(super) fn note(&self, c: &Connection, noted: Noted) -> Result<()> {
        match noted {
            Noted::Card(token, id) => {
                if let Some(mut s) = Session::load(c, &token)?
                    && s.head.message == 0
                {
                    s.head.message = id;
                    s.save(c)?;
                }
                Ok(())
            }
            Noted::Prompt(mode, chat, id) => self.remember_prompts(c, chat, mode, &[id]),
            Noted::Told(chat, alerts) => {
                for alert in alerts {
                    c.execute(
                        "UPDATE delivery SET state='sent',last_status=200,sent_ms=?
                         WHERE alert=? AND chat=? AND state='queued' AND lease_until=0",
                        params![now(), alert, chat],
                    )?;
                }
                Ok(())
            }
            Noted::Instead(key, chat, text) => {
                if db::emit(c, &key, "机器人状态", now(), &text)? {
                    c.execute(
                        "DELETE FROM delivery WHERE alert=? AND chat!=?",
                        params![key, chat],
                    )?;
                }
                Ok(())
            }
        }
    }
}
/// What is written down after a call.
pub(super) enum Noted {
    /// The card with this token is in the message with this id.
    Card(String, i64),
    /// A prompt for addresses, in this chat.
    Prompt(Mode, i64, i64),
    /// This chat has read on a receipt what these alerts say.
    Told(i64, Vec<String>),
    /// This text goes through the queue instead, under this key.
    Instead(String, i64, String),
}

/// Saves the draft of a card, and holds back what its receipt makes superfluous in the same
/// chat. Returns the receipt and those alerts. Every other chat gets them as ever.
fn saved_quietly(desk: &Desk, s: &Session, what: &str) -> Result<(Screen, Vec<String>)> {
    let c = desk.c;
    let last: i64 = c.query_row("SELECT coalesce(max(rowid),0) FROM alerts", [], |r| {
        r.get(0)
    })?;
    let shown = s.commit(desk, what)?;
    let mut alerts = vec![];
    let mut q = c.prepare_cached("SELECT id,kind FROM alerts WHERE rowid>?")?;
    for row in q.query_map([last], |r| {
        Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
    })? {
        let (id, kind) = row?;
        if OF_A_CHANGE.contains(&kind.as_str()) {
            c.execute(
                "UPDATE delivery SET due_ms=? WHERE alert=? AND chat=?",
                params![desk.time + HELD_MS, id, s.head.chat],
            )?;
            alerts.push(id);
        }
    }
    Ok((shown, alerts))
}
/// What a card shows that is out of time: nothing was saved, and how to open it again.
fn expired(desk: &Desk, s: &Session) -> Result<Screen> {
    let again = s.again().map(|code| vec![key("🔄 重新打开", code)]);
    Ok(Screen {
        text: format!("{}\n{LATE}", desk.head("卡片已过期")?),
        rows: again.into_iter().collect(),
    })
}
/// The message that asks for a value, whose reply box opens by itself. `why` says what was
/// wrong with the last one.
fn ask_for(chat: i64, token: &str, q: &Question, why: Option<&str>) -> Call {
    let why = why.map_or(String::new(), |why| format!("{why}\n\n"));
    let screen = Screen {
        text: format!(
            "{why}{}\n回复“取消”放弃。{ASKED}{token}.{}）",
            q.text, q.field
        ),
        rows: vec![],
    };
    let mut call = send(chat, &screen);
    call.body["reply_markup"] = json!({
        "force_reply": true,
        "input_field_placeholder": crate::units::clip(&q.hint, 60),
    });
    call
}
/// A thumb up on a message whose value was taken: the card that shows it may be out of sight.
fn taken(chat: i64, message: i64) -> Call {
    Call::plain(
        REACT,
        json!({
            "chat_id": chat,
            "message_id": message,
            "reaction": [{"type": "emoji", "emoji": "👍"}],
        }),
    )
}
