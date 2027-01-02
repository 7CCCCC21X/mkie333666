//! Cards: messages whose buttons change what they show in place. What a person picks on one
//! waits in the ledger as a draft, bound to that person, the chat and the message. Nothing of
//! it is in force before they confirm the very picture they have in front of them.
use super::*;
use serde::{Deserialize, Serialize};

/// Starts the code of a button that only shows a page. The name of the page follows.
pub(super) const PAGE: &str = "v:";
/// Telegram takes no longer code than this with a button.
pub(super) const CODE_BYTES: usize = 64;
/// A card takes nothing more this long after the last thing its person did with it.
pub(super) const CARD_MS: i64 = 300_000;
/// And leaves the ledger this long after it.
pub(super) const KEPT_MS: i64 = 3_600_000;
/// Starts the key of a card in the ledger. Its token follows.
pub(super) const CARD: &str = "tg_card:";
/// Said when a card is used that is out of time. Nothing of it is saved then.
pub(super) const LATE: &str =
    "这张卡片超过 5 分钟没有操作，已经过期，没有保存任何改动。需要的话请重新打开。";

/// What a message shows: its text and the buttons under it.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Screen {
    pub(super) text: String,
    pub(super) rows: Vec<Vec<Button>>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Button {
    pub(super) label: String,
    pub(super) to: To,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) enum To {
    /// Comes back to the bot when it is tapped.
    Code(String),
    /// Opens a page in the person's browser.
    Page(String),
}
/// A button that sends `code` back.
pub(super) fn key(label: impl Into<String>, code: impl Into<String>) -> Button {
    Button {
        label: label.into(),
        to: To::Code(code.into()),
    }
}
/// A button that opens a page.
pub(super) fn link(label: impl Into<String>, url: impl Into<String>) -> Button {
    Button {
        label: label.into(),
        to: To::Page(url.into()),
    }
}
/// Marks the one that is picked among buttons that exclude each other.
pub(super) fn picked(label: &str, on: bool) -> String {
    match on {
        true => format!("✓ {label}"),
        false => label.to_owned(),
    }
}
/// `buttons` in rows of at most `each`.
pub(super) fn in_rows(buttons: Vec<Button>, each: usize) -> Vec<Vec<Button>> {
    let mut rows: Vec<Vec<Button>> = vec![];
    for button in buttons {
        match rows.last_mut() {
            Some(row) if row.len() < each => row.push(button),
            _ => rows.push(vec![button]),
        }
    }
    rows
}
impl Screen {
    /// The same without the buttons that could change anything, for a chat that others read.
    pub(super) fn read_only(mut self) -> Self {
        for row in &mut self.rows {
            row.retain(|b| match &b.to {
                To::Code(code) => code.starts_with(PAGE),
                To::Page(_) => true,
            });
        }
        self.rows.retain(|row| !row.is_empty());
        self
    }
    /// The buttons as the Bot API takes them. One with a code that is too long would have
    /// the whole message refused, so it is left out.
    pub(super) fn keyboard(&self) -> Value {
        let button = |b: &Button| match &b.to {
            To::Code(code) if code.is_empty() || code.len() > CODE_BYTES => {
                debug_assert!(false, "按钮编码不合格：{code}");
                None
            }
            To::Code(code) => Some(json!({"text": b.label, "callback_data": code})),
            To::Page(url) => Some(json!({"text": b.label, "url": url})),
        };
        let rows: Vec<Vec<Value>> = self
            .rows
            .iter()
            .map(|row| row.iter().filter_map(button).collect::<Vec<_>>())
            .filter(|row| !row.is_empty())
            .collect();
        json!({ "inline_keyboard": rows })
    }
    /// Whether the text fits in one message, so that nothing a person confirms is cut off.
    /// With the note that will stand over it, if there is one.
    pub(super) fn fits(&self, head: &Head) -> bool {
        let units = |text: &str| text.encode_utf16().count();
        let over = head
            .note
            .as_deref()
            .map_or(0, |note| units(&noted_over(note)));
        over + units(&self.text) <= MESSAGE_UNITS
    }
    /// The message that shows it, in `chat`.
    pub(super) fn body(&self, chat: i64) -> Value {
        let text = fit(&self.text);
        let marks = codes(&text);
        let mut body = json!({
            "chat_id": chat,
            "text": text,
            "link_preview_options": {"is_disabled": true},
            "reply_markup": self.keyboard(),
        });
        if !marks.is_empty() {
            body["entities"] = json!(marks);
        }
        body
    }
}

/// What the cards work with: one reading of the ledger, or the write that saves, and the
/// settings a change is checked against.
pub(super) struct Desk<'a> {
    pub(super) c: &'a Connection,
    pub(super) cfg: &'a Config,
    pub(super) w: &'a Watchlist,
    pub(super) user: i64,
    pub(super) time: i64,
}
impl Desk<'_> {
    pub(super) fn live(&self) -> Result<bool> {
        db::flag(self.c, "live")
    }
    /// The first line of a card or a page with buttons, as the alerts start.
    pub(super) fn head(&self, title: &str) -> Result<String> {
        let mode = if self.live()? { "实盘" } else { "模拟" };
        let full = crate::units::bjt(self.time);
        let at = full.get(5..).unwrap_or(&full);
        Ok(format!("【{mode} · {title}】{at} 北京时间"))
    }
}

/// Where a card stands.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) enum State {
    Open,
    Saved,
    Closed,
}
/// What every card has, whatever it is about.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct Head {
    pub(super) token: String,
    pub(super) chat: i64,
    pub(super) user: i64,
    /// The message that shows the card: 0 until Telegram has said which one it is.
    pub(super) message: i64,
    /// When its person last did something with it.
    pub(super) touched_ms: i64,
    /// Goes up with every picture of the card. A confirmation names the one it is on.
    pub(super) picture: u32,
    /// What that picture has a button to confirm. Nothing else can be.
    pub(super) offers: Vec<String>,
    pub(super) state: State,
    /// Which of its pages is open, "" for the first.
    pub(super) page: String,
    /// The view it was opened from, if any: closing it leads back there.
    pub(super) back: Option<String>,
    /// Told once, above the buttons.
    pub(super) note: Option<String>,
}
impl Head {
    /// The code of a button on this card.
    pub(super) fn code(&self, what: &str) -> String {
        format!("c:{}:{what}", self.token)
    }
    /// The button that confirms what this picture shows, and no other.
    pub(super) fn confirm(&self, label: &str, what: &str) -> Button {
        key(label, self.code(&format!("{what}.{}", self.picture)))
    }
    /// The button that closes the card without saving.
    pub(super) fn close(&self) -> Button {
        let label = match self.back {
            Some(_) => "⬅️ 返回列表",
            None => "❌ 取消",
        };
        key(label, self.code("x"))
    }
    /// The button that leads to a page of the card.
    pub(super) fn turn(&self, label: impl Into<String>, page: &str) -> Button {
        key(label, self.code(&format!("pg.{page}")))
    }
}
/// What a card is about, with the draft.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) enum Card {
    Account(Box<AccountCard>),
    Batch(Box<BatchCard>),
    Restore(RestoreCard),
    Takeover(TakeoverCard),
    Control(Box<ControlCard>),
}
/// A card as the ledger keeps it.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct Session {
    pub(super) head: Head,
    pub(super) card: Card,
    /// What it shows once it is saved.
    pub(super) receipt: Option<Screen>,
}
/// What a tap on a card, or a value typed for it, comes to.
pub(super) enum Step {
    /// The card shows the draft as it is now.
    Show,
    /// The same on what the ledger has now.
    Anew,
    /// The same, and why the tap did nothing.
    Refuse(String),
    /// A value is asked for, in a message of its own.
    Ask(Question),
    /// The draft is to be saved, if the picture that was confirmed is the one on the card.
    Save { what: &'static str, picture: u32 },
    /// The card is done with. Nothing is saved.
    Close,
}
/// A value a card asks for.
pub(super) struct Question {
    /// The setting it is for.
    pub(super) field: String,
    pub(super) text: String,
    /// Shown in the empty reply box. Telegram allows 64 characters.
    pub(super) hint: String,
}
/// How a note stands over the text of a card.
fn noted_over(note: &str) -> String {
    format!("⚠️ {note}\n\n")
}
/// The words of a button's code: what to do, and with what.
pub(super) fn words(code: &str) -> (&str, &str) {
    code.split_once('.').unwrap_or((code, ""))
}
impl Session {
    /// A new card for this person, in the message with this id, or in one still to be sent.
    pub(super) fn new(desk: &Desk, card: Card, chat: i64, message: i64) -> Result<Self> {
        Ok(Self {
            head: Head {
                token: free_token(desk.c, chat, desk.user, desk.time)?,
                chat,
                user: desk.user,
                message,
                touched_ms: desk.time,
                picture: 0,
                offers: vec![],
                state: State::Open,
                page: String::new(),
                back: None,
                note: None,
            },
            card,
            receipt: None,
        })
    }
    /// The card with this token. None when it is gone, or was written by a version that kept
    /// cards in another way.
    pub(super) fn load(c: &Connection, token: &str) -> Result<Option<Self>> {
        let kept = db::get::<Value>(c, &format!("{CARD}{token}"))?;
        Ok(kept.and_then(|v| serde_json::from_value(v).ok()))
    }
    pub(super) fn save(&self, c: &Connection) -> Result<()> {
        db::put(c, &format!("{CARD}{}", self.head.token), self)
    }
    pub(super) fn late(&self, time: i64) -> bool {
        !(0..=CARD_MS).contains(&(time - self.head.touched_ms))
    }
    /// The next picture of the card.
    pub(super) fn draw(&mut self, desk: &Desk) -> Result<Screen> {
        self.head.picture += 1;
        self.head.touched_ms = desk.time;
        let mut screen = match &self.card {
            Card::Account(card) => card.screen(desk, &self.head)?,
            Card::Batch(card) => card.screen(desk, &self.head)?,
            Card::Restore(card) => card.screen(desk, &self.head)?,
            Card::Takeover(card) => card.screen(desk, &self.head)?,
            Card::Control(card) => card.screen(desk, &self.head)?,
        };
        if let Some(note) = self.head.note.take() {
            screen.text = noted_over(&note) + &screen.text;
        }
        let (start, end) = (self.head.code(""), format!(".{}", self.head.picture));
        let offered = |b: &Button| match &b.to {
            To::Code(code) => code
                .strip_prefix(&start)?
                .strip_suffix(&end)
                .map(str::to_owned),
            To::Page(_) => None,
        };
        self.head.offers = screen.rows.iter().flatten().filter_map(offered).collect();
        Ok(screen)
    }
    /// What the button with this code does to the draft.
    pub(super) fn tap(&mut self, desk: &Desk, code: &str) -> Result<Step> {
        let (what, with) = words(code);
        if what == "x" {
            return Ok(Step::Close);
        }
        if what == "pg" {
            self.head.page = with.to_owned();
            return Ok(Step::Show);
        }
        let head = &mut self.head;
        match &mut self.card {
            Card::Account(card) => card.tap(desk, head, what, with),
            Card::Batch(card) => card.tap(desk, what, with),
            Card::Restore(card) => card.tap(what, with),
            Card::Takeover(card) => card.tap(what, with),
            Card::Control(card) => card.tap(desk, head, what, with),
        }
    }
    /// Takes a value that was typed for the setting `field`. The error says what is wrong
    /// with it, and the draft is then as it was.
    pub(super) fn typed(
        &mut self,
        desk: &Desk,
        field: &str,
        text: &str,
    ) -> Result<std::result::Result<(), String>> {
        let head = &mut self.head;
        match &mut self.card {
            Card::Account(card) => card.typed(desk, head, field, text),
            Card::Batch(card) => card.typed(field, text),
            Card::Control(card) => Ok(card.typed(desk, head, field, text)),
            Card::Restore(_) | Card::Takeover(_) => Ok(Err(GONE_FIELD.into())),
        }
    }
    /// The question for the value of `field` once more, after one that could not be read.
    pub(super) fn question(&self, desk: &Desk, field: &str) -> Result<Option<Question>> {
        match &self.card {
            Card::Account(card) => card.question(desk, field),
            Card::Batch(card) => Ok(card.question(field)),
            Card::Control(card) => card.question(desk, field),
            Card::Restore(_) | Card::Takeover(_) => Ok(None),
        }
    }
    /// Saves the draft, and returns what the card shows then. A refusal comes back as such
    /// and leaves nothing saved. Run it in the write that also keeps the card.
    pub(super) fn commit(&self, desk: &Desk, what: &str) -> Result<Screen> {
        all_or_nothing(desk.c, || match &self.card {
            Card::Account(card) => card.commit(desk, what),
            Card::Batch(card) => card.commit(desk),
            Card::Restore(card) => card.commit(desk),
            Card::Takeover(card) => card.commit(desk, &self.head),
            Card::Control(card) => card.commit(desk),
        })
    }
    /// Takes the ledger as it is now for what the draft starts from, and keeps what the
    /// person changed.
    pub(super) fn rebase(&mut self, desk: &Desk) -> Result<()> {
        match &mut self.card {
            Card::Account(card) => card.rebase(desk),
            Card::Batch(card) => card.rebase(desk),
            Card::Restore(card) => card.rebase(desk),
            Card::Takeover(card) => card.rebase(desk, &self.head),
            Card::Control(card) => card.rebase(desk),
        }
    }
    /// The code that opens the same card anew, for one that is out of time.
    pub(super) fn again(&self) -> Option<String> {
        match &self.card {
            Card::Account(card) => Some(account_code("e", card.poly, &card.address, None)),
            Card::Control(card) => Some(format!("i:{}", card.tab())),
            Card::Restore(card) => Some(account_code("r", false, &card.address, None)),
            Card::Batch(_) | Card::Takeover(_) => None,
        }
    }
}
/// Said where a value comes for something the card does not ask for.
pub(super) const GONE_FIELD: &str = "这张卡片不收这一项，请在卡片上重新点";

/// The code of a button that works on one account, whenever it is tapped: `what` is a letter,
/// and `back` the view to return to.
pub(super) fn account_code(what: &str, poly: bool, address: &str, back: Option<&str>) -> String {
    let site = if poly { "p" } else { "a" };
    let hex = address.trim_start_matches("0x");
    match back {
        Some(back) => format!("{site}:{what}:{hex}:{back}"),
        None => format!("{site}:{what}:{hex}"),
    }
}

/// A token that no card in the ledger has.
fn free_token(c: &Connection, chat: i64, user: i64, time: i64) -> Result<String> {
    for n in 0..100 {
        let hash = crate::protocol::keccak(format!("{chat}:{user}:{time}:{n}"));
        let token = hash[2..10].to_owned();
        if db::get::<Value>(c, &format!("{CARD}{token}"))?.is_none() {
            return Ok(token);
        }
    }
    bail!("没有空的卡片编号")
}
/// Whether there is anything for `sweep`. Asked without holding up anybody who writes.
pub(super) fn dusty(c: &Connection, time: i64) -> Result<bool> {
    Ok(c.prepare_cached(
        "SELECT EXISTS(SELECT 1 FROM kv WHERE key>'tg_card:' AND key<'tg_card;'
             AND coalesce(json_extract(value,'$.head.touched_ms'),0) NOT BETWEEN ?1 AND ?2)",
    )?
    .query_row(
        params![time.saturating_sub(KEPT_MS), time.saturating_add(KEPT_MS)],
        |r| r.get(0),
    )?)
}
/// Deletes the cards nobody has used for long.
pub(super) fn sweep(c: &Connection, time: i64) -> Result<usize> {
    Ok(c.prepare_cached(
        "DELETE FROM kv WHERE key>'tg_card:' AND key<'tg_card;'
             AND coalesce(json_extract(value,'$.head.touched_ms'),0) NOT BETWEEN ?1 AND ?2",
    )?
    .execute(params![
        time.saturating_sub(KEPT_MS),
        time.saturating_add(KEPT_MS)
    ])?)
}

/// What the draft changes of `old`, set into `new`: where somebody else has changed the same
/// settings meanwhile, the person's own changes stay and everything else is as it is now.
pub(super) fn merged<T: Serialize + serde::de::DeserializeOwned>(
    old: &T,
    draft: &T,
    new: &T,
) -> Result<T> {
    let parts = |v: &T| -> Result<serde_json::Map<String, Value>> {
        match serde_json::to_value(v)? {
            Value::Object(map) => Ok(map),
            _ => bail!("设置的格式不对"),
        }
    };
    let (old, draft, mut out) = (parts(old)?, parts(draft)?, parts(new)?);
    let names: BTreeSet<&String> = old.keys().chain(draft.keys()).collect();
    for name in names {
        if old.get(name) == draft.get(name) {
            continue;
        }
        match draft.get(name) {
            Some(value) => out.insert(name.clone(), value.clone()),
            None => out.remove(name),
        };
    }
    Ok(serde_json::from_value(Value::Object(out))?)
}
