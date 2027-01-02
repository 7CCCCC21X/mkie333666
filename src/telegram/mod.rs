//! Telegram outbox, read-only and risk-reducing control commands, and changes of the follow
//! list, of single wallets and of the settings from a private chat, each saved only once
//! confirmed. A live bot can be stopped here, and never made to go on.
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
use tokio::{
    sync::{Notify, mpsc},
    time::sleep,
};

mod accounts;
mod alerts;
mod batch;
mod callbacks;
mod cards;
mod commands;
mod control;
mod fields;
mod manage;
mod previews;
mod text;
mod views;
use accounts::*;
use batch::*;
use callbacks::*;
use cards::*;
use commands::*;
use control::*;
use fields::*;
use manage::*;
use previews::*;
use text::*;
use views::*;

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
    /// Told when a reply has been put in the queue, which then need not wait for the next
    /// look at it.
    wake: Arc<Notify>,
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

/// How often the cards nobody uses any more are looked for. Opening one does it as well.
const SWEEP_EVERY: Duration = Duration::from_secs(600);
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
            wake: Arc::new(Notify::new()),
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
        // The message already shows what it was to show. That is no error.
        if code == 400
            && method.starts_with("editMessage")
            && data["description"]
                .as_str()
                .is_some_and(|why| why.contains("message is not modified"))
        {
            return Ok(Value::Null);
        }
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
                    MANAGE_BUTTON,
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
        let keyboard = self
            .keyboard(&job.id)
            .or_else(|| self.alert_buttons(job).map(|screen| screen.keyboard()));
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
    /// Between two looks at an empty queue. A reply that somebody waits for ends it at once.
    async fn idle(&self) {
        tokio::select! {
            () = sleep(Duration::from_millis(250)) => {}
            () = self.wake.notified() => {}
        }
    }
    pub async fn run_sender(&self, path: &Path) -> Result<()> {
        let db = Arc::new(std::sync::Mutex::new(db::open(path)?));
        let mut retry = db::Retry::new("Telegram 发送队列");
        loop {
            let pause = match retry.step(self.deliver_offloaded(&db).await)? {
                Some(true) if self.enabled() => 1100,
                Some(true) => 5,
                Some(false) => {
                    self.idle().await;
                    continue;
                }
                None => 1000,
            };
            sleep(Duration::from_millis(pause)).await
        }
    }
    pub fn handle(&self, db: &mut Connection, update: &Value) -> Result<bool> {
        let Some(m) = self.heard(update) else {
            return Ok(false);
        };
        let me = self.name.get().map(String::as_str);
        // A reply to this bot's prompt for addresses carries the change the prompt asked for.
        let Some(asked) = ask(m.text, me, self.replied(db, &m)) else {
            return Ok(false);
        };
        let Heard {
            chat,
            message,
            user,
            text,
            private,
            ..
        } = m;
        // The follow list changes only in a private chat. An address pasted in a group is
        // talk, not a request.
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
            Ask::Race(arg) => Some(self.race_view(db, arg)),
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
            // Update ids may restart lower after a quiet week, so the message counts.
            if !self.first_time(c, chat, message)? {
                return Ok(false);
            }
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
                | Ask::Race(_)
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
                // Pages with buttons, which the resident process answers itself.
                Ask::Manage | Ask::Deleted => {
                    "钱包管理只能在常驻进程里使用，请在运行机器人的服务器上操作。".to_owned()
                }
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
                                all_or_nothing(c, || {
                                    poly_saved(c, cfg, &plan, mode.removes(), (user, time))
                                })
                                .map(Ok)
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
        // What answers a tap or opens a card goes out at once, in order, and apart too.
        let (outbox, inbox) = mpsc::unbounded_channel();
        tokio::spawn(self.clone().run_calls(inbox, db.clone()));
        // An offset confirms every update below it, and Telegram then deletes them. Kept
        // between batches, it would also delete an update whose id restarted below it.
        // So it is sent once, to confirm the batch just handled, and then dropped.
        let mut confirm: Option<i64> = None;
        let mut unhealthy = false;
        let mut fail_streak: u32 = 0;
        let mut retry = db::Retry::new("Telegram 指令");
        let mut named: Option<Instant> = None;
        let mut swept = Instant::now();
        let poll_why = "why:Telegram 指令";
        loop {
            if swept.elapsed() >= SWEEP_EVERY {
                swept = Instant::now();
                let db = db.clone();
                let res = tokio::task::spawn_blocking(move || {
                    let mut c = db
                        .lock()
                        .map_err(|_| anyhow::anyhow!("Telegram 指令数据库连接锁异常"))?;
                    match dusty(&c, now())? {
                        true => db::write(&mut c, |c| sweep(c, now())),
                        false => Ok(0),
                    }
                })
                .await
                .context("Telegram 卡片清理任务异常")?;
                retry.step(res)?;
            }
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
            let mut ask = json!({"timeout":8,"allowed_updates":["message","callback_query"]});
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
                        if let Some(call) = self.quick(update) {
                            self.answer_now(call);
                        }
                        let (bot, db, upd) = (self.clone(), db.clone(), update.clone());
                        let res = tokio::task::spawn_blocking(move || {
                            let mut c = db
                                .lock()
                                .map_err(|_| anyhow::anyhow!("Telegram 指令数据库连接锁异常"))?;
                            bot.react(&mut c, &upd)
                        })
                        .await
                        .context("Telegram 指令处理任务异常")?;
                        let Some(calls) = retry.step(res)? else {
                            handled = false;
                            break;
                        };
                        // A reply may be in the queue, and the alerts of a change.
                        self.wake.notify_one();
                        let (now, later): (Vec<Call>, Vec<Call>) =
                            calls.into_iter().partition(Call::answers);
                        for call in now {
                            self.answer_now(call);
                        }
                        // It fails only when the other end is gone, and the process with it.
                        outbox.send(later).ok();
                    }
                    // Confirm a batch only once all of it was handled. Otherwise Telegram
                    // sends it again, and `handle` knows the commands it already ran.
                    if handled {
                        confirm = items
                            .iter()
                            .filter_map(|u| u["update_id"].as_i64())
                            .max()
                            .map(|id| id.saturating_add(1));
                        // Somebody is at it: the next tap may already be waiting.
                        if !items.is_empty() {
                            continue;
                        }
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
mod card_tests;
#[cfg(test)]
mod tests;
