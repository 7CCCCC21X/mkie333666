//! Telegram outbox and read-only / risk-reducing control commands.
//! The Bot API puts credentials in the URL. Never propagate request errors or response bodies.
use crate::{
    config::Config,
    db::{self, Control},
    units::now,
};
use anyhow::{Context, Result, bail, ensure};
use reqwest::Client;
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};
use std::{collections::BTreeSet, env, fs, io::Read, path::Path, time::Duration};
use tokio::time::sleep;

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
}
#[derive(Debug)]
pub struct Delivery {
    id: String,
    chat: i64,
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

/// The command in a message, without the `@botname` that clients add in groups.
/// Anything else, such as arguments or a malformed name, is not a command.
fn command(text: &str) -> Option<&str> {
    let text = text.trim();
    let name = match text.split_once('@') {
        Some((name, bot))
            if !bot.is_empty() && bot.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_') =>
        {
            name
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
                m["text"].as_str().and_then(command),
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
        db::write(db, |c| {
            // Polled four times a second while holding the write lock. Keep it prepared.
            let mut statement=c.prepare_cached("SELECT d.alert,d.chat,a.body,d.attempts FROM delivery d JOIN alerts a ON a.id=d.alert
                WHERE d.state='queued' AND d.due_ms<=? AND d.lease_until<=?
                AND d.chat IN (SELECT value FROM json_each(?)) ORDER BY CASE
                    WHEN a.kind IN ('紧急停止','暂停新开仓','市场已冻结','机器人状态') THEN 0
                    WHEN a.kind IN ('余额超线','新关联账号','数据源状态') THEN 1
                    ELSE 2 END,d.rowid LIMIT 1")?;
            let mut routes = self.chats.clone();
            routes.push(0);
            let job = statement
                .query_row(params![time, time, serde_json::to_string(&routes)?], |r| {
                    Ok(Delivery {
                        id: r.get(0)?,
                        chat: r.get(1)?,
                        text: r.get(2)?,
                        attempts: r.get(3)?,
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
    pub async fn send(&self, job: &Delivery) -> SendResult {
        if job.chat == 0 {
            println!("Telegram 预览\n{}", job.text);
            return SendResult::Sent;
        }
        if !self.chats.contains(&job.chat) {
            return SendResult::Rejected(403);
        }
        let text: String = job.text.chars().take(2000).collect();
        match self
            .call(
                "sendMessage",
                json!({"chat_id":job.chat,"text":text,"link_preview_options":{"is_disabled":true}}),
            )
            .await
        {
            Ok(v) if v["message_id"].is_i64() => SendResult::Sent,
            Ok(_) => SendResult::Retry(0, 200),
            Err(e) => e,
        }
    }
    pub fn finish(
        &self,
        db: &Connection,
        job: &Delivery,
        result: SendResult,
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
        if state == "failed" {
            eprintln!("Telegram 投递失败，状态码 {code}，请检查收件人和本地配置")
        }
        Ok(())
    }
    pub async fn deliver(&self, db: &mut Connection) -> Result<bool> {
        let Some(job) = self.claim(db, now())? else {
            return Ok(false);
        };
        let result = self.send(&job).await;
        self.finish(db, &job, result, now())?;
        Ok(true)
    }
    pub async fn run_sender(&self, path: &Path) -> Result<()> {
        let mut db = db::open(path)?;
        loop {
            let sent = self.deliver(&mut db).await?;
            sleep(Duration::from_millis(if sent && self.enabled() {
                1100
            } else if sent {
                5
            } else {
                250
            }))
            .await
        }
    }
    pub fn handle(&self, db: &mut Connection, update: &Value) -> Result<bool> {
        let m = &update["message"];
        let (Some(chat), Some(message), Some(user), Some(text)) = (
            m["chat"]["id"].as_i64(),
            m["message_id"].as_i64(),
            m["from"]["id"].as_i64(),
            m["text"].as_str(),
        ) else {
            return Ok(false);
        };
        if !self.poll
            || !self.chats.contains(&chat)
            || !self.users.contains(&user)
            || m["from"]["is_bot"] == true
            || m.get("sender_chat").is_some()
            || m.get("forward_origin").is_some()
        {
            return Ok(false);
        }
        let action = match command(text) {
            Some("/status") => None,
            Some("/pause" | "/stop_open") => Some((Control::Pause, "已暂停新开仓，仍可按策略减仓")),
            Some("/emergency") => Some((Control::Emergency, "紧急停止，已冻结全部自动动作")),
            _ => return Ok(false),
        };
        db::write(db, |c| {
            // A repeat delivery is recognised by the message, whose id never repeats
            // within a chat. Update ids may restart lower after a quiet week.
            let seen_key = format!("{}:seen", self.scope);
            let mut seen = db::get::<Vec<(i64, i64)>>(c, &seen_key)?.unwrap_or_default();
            if seen.contains(&(chat, message)) {
                return Ok(false);
            }
            seen.push((chat, message));
            let extra = seen.len().saturating_sub(SEEN_COMMANDS);
            seen.drain(..extra);
            db::put(c, &seen_key, &seen)?;
            let reply = match action {
                None => "当前状态",
                Some((control, reply)) => {
                    db::control(c, control)?;
                    reply
                }
            };
            let summary =
                db::get::<String>(c, "portfolio_summary")?.unwrap_or_else(|| "暂无策略持仓".into());
            let feed = db::get::<String>(c, "feed")?.unwrap_or_else(|| "offline".to_owned());
            let height = db::get::<Value>(c, "head")?
                .and_then(|v| v["height"].as_u64())
                .map_or_else(|| "未知".to_owned(), |n| n.to_string());
            let report = format!(
                "{reply}\n数据源 {feed}，已确认区块 {height}\n暂停开仓 {}，紧急停止 {}\n{summary}",
                db::flag(c, "pause")?,
                db::flag(c, "emergency")?
            );
            let key = format!("{}:{chat}:{message}", self.scope);
            // Reply only to the chat issuing the command.
            if db::emit(c, &key, "机器人状态", now(), &report)? {
                c.execute(
                    "DELETE FROM delivery WHERE alert=? AND chat!=?",
                    params![key, chat],
                )?;
            }
            Ok(true)
        })
    }
    pub async fn run_commands(&self, path: &Path) -> Result<()> {
        ensure!(self.poll, "Telegram 指令没有启用");
        let mut c = db::open(path)?;
        // An offset confirms every update below it, and Telegram then deletes them. Kept
        // between batches, it would also delete an update whose id restarted below it.
        // So it is sent once, to confirm the batch just handled, and then dropped.
        let mut confirm: Option<i64> = None;
        let mut conflict = false;
        loop {
            let mut ask = json!({"timeout":8,"allowed_updates":["message"]});
            if let Some(offset) = confirm {
                ask["offset"] = json!(offset);
            }
            match self.call("getUpdates", ask).await {
                Ok(Value::Array(items)) => {
                    if conflict {
                        conflict = false;
                        db::write(&mut c, |c| db::put(c, POLL_HEALTH, &true))?;
                    }
                    confirm = items
                        .iter()
                        .filter_map(|u| u["update_id"].as_i64())
                        .max()
                        .map(|id| id.saturating_add(1));
                    for update in items {
                        self.handle(&mut c, &update)?;
                    }
                }
                Err(SendResult::Retry(delay, _)) => sleep(Duration::from_secs(delay.max(3))).await,
                Err(SendResult::Rejected(409)) => {
                    // Another program polls this token, or a webhook is set. A /pause or
                    // /emergency can then reach that program instead of this one.
                    conflict = true;
                    db::write(&mut c, |c| {
                        db::put(c, POLL_HEALTH, &false)?;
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
                    })?;
                    sleep(Duration::from_secs(3)).await
                }
                _ => {
                    eprintln!("Telegram 指令轮询失败，请检查 Bot 配置");
                    sleep(Duration::from_secs(30)).await
                }
            }
            sleep(Duration::from_millis(200)).await
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
    };

    #[test]
    fn secret_files_are_read_whole_up_to_a_limit() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("token");
        fs::write(&path, format!("  {}\n", "a".repeat(4000)))?;
        assert_eq!(secret_file(&path, "T")?.trim(), "a".repeat(4000));
        fs::write(&path, "a".repeat(4097))?;
        let err = secret_file(&path, "T").unwrap_err();
        assert_eq!(err.to_string(), "T_FILE 超过 4096 字节");
        for unreadable in [dir.path().join("missing"), dir.path().to_path_buf()] {
            let err = secret_file(&unreadable, "T").unwrap_err();
            assert_eq!(err.to_string(), "T_FILE 不可读");
        }
        // An endless device stops at the limit.
        #[cfg(target_os = "linux")]
        assert!(secret_file(Path::new("/dev/zero"), "T").is_err());
        Ok(())
    }
    #[test]
    fn chat_setup_reveals_only_ids_without_authorizing_or_echoing_text() {
        let update = json!({"message":{"chat":{"id":-10,"title":"secret"},"from":{"id":15},"text":"/start","date":50}});
        let other = json!({"message":{"chat":{"id":3},"from":{"id":4},"text":"irrelevant"}});
        let result = Bot::chat_summary(&json!([update, other, update]));
        assert_eq!(
            result,
            json!({"candidates":[{"chat_id":-10,"user_id":15,"time_utc_seconds":50}],"auto_authorized":false})
        );
    }
    #[test]
    fn risk_and_deposit_alerts_preempt_split_fill_backlog() -> Result<()> {
        let mut c = db::memory()?;
        let bot = test_bot()?;
        for (id, kind) in [("1", "模拟跟单"), ("2", "余额超线"), ("3", "紧急停止")] {
            db::emit(&c, id, kind, 0, kind)?;
        }
        for id in ["3", "2", "1"] {
            let job = bot.claim(&mut c, 0)?.unwrap();
            assert_eq!(job.id, id);
            bot.finish(&c, &job, SendResult::Sent, 1)?;
        }
        Ok(())
    }
    fn test_bot() -> Result<Bot> {
        let mut bot = Bot::preview(&Config::load("config.json")?)?;
        bot.users = vec![7];
        bot.chats = vec![-17, 42];
        bot.poll = true;
        bot.scope = "tg_cmd:local".into();
        Ok(bot)
    }
    async fn server(
        responses: Vec<(u16, Value)>,
    ) -> Result<(String, tokio::task::JoinHandle<Vec<Value>>)> {
        api_server("sendmessage", responses).await
    }
    async fn api_server(
        method: &'static str,
        responses: Vec<(u16, Value)>,
    ) -> Result<(String, tokio::task::JoinHandle<Vec<Value>>)> {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await?;
        let url = format!("http://{}/local", listener.local_addr()?);
        let task = tokio::spawn(async move {
            let mut requests = Vec::new();
            for (code, body) in responses {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut data = vec![];
                loop {
                    let mut buf = [0; 2048];
                    let len = stream.read(&mut buf).await.unwrap();
                    assert!(len > 0);
                    data.extend_from_slice(&buf[..len]);
                    if let Some(end) = data.windows(4).position(|x| x == b"\r\n\r\n") {
                        let headers = std::str::from_utf8(&data[..end])
                            .unwrap()
                            .to_ascii_lowercase();
                        assert!(headers.starts_with(&format!("post /local/{method} ")));
                        let n: usize = headers
                            .lines()
                            .find_map(|h| h.strip_prefix("content-length: "))
                            .unwrap()
                            .parse()
                            .unwrap();
                        if data.len() >= end + 4 + n {
                            requests.push(serde_json::from_slice(&data[end + 4..]).unwrap());
                            break;
                        }
                    }
                }
                let body = body.to_string();
                stream.write_all(format!("HTTP/1.1 {code} test\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",body.len()).as_bytes()).await.unwrap();
            }
            requests
        });
        Ok((url, task))
    }
    #[tokio::test]
    async fn bot_api_retries_only_undelivered_recipient_after_restart() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let path = tmp.path().join("alerts.sqlite");
        let mut c = db::open(&path)?;
        let mut bot = test_bot()?;
        let ok = json!({"ok":true,"result":{"message_id":78}});
        let (base, task) = server(vec![
            (429, json!({"ok":false,"parameters":{"retry_after":12}})),
            (200, ok.clone()),
            (200, ok),
        ])
        .await?;
        bot.base = base;
        bot.install(&c)?;
        db::write(&mut c, |c| {
            assert!(db::emit(c, "notice", "余额", 0, "充值超过 1000 U")?);
            assert!(!db::emit(c, "notice", "余额", 0, "重复")?);
            Ok(())
        })?;
        let j = bot.claim(&mut c, 0)?.unwrap();
        let res = bot.send(&j).await;
        assert_eq!(res, SendResult::Retry(12, 429));
        bot.finish(&c, &j, res, 1)?;
        let j2 = bot.claim(&mut c, 2)?.unwrap();
        assert_ne!(j.chat, j2.chat);
        bot.finish(&c, &j2, bot.send(&j2).await, 3)?;
        drop(c);
        let mut c = db::open(&path)?;
        assert!(bot.claim(&mut c, 12000)?.is_none());
        let third = bot.claim(&mut c, 12001)?.unwrap();
        assert_eq!(third.chat, j.chat);
        assert!(bot.claim(&mut db::open(&path)?, 12002)?.is_none());
        bot.finish(&c, &third, bot.send(&third).await, 12003)?;
        assert_eq!(db::notifications(&c)?, json!({"sent":2}));
        let messages = task.await?;
        assert_eq!(messages.len(), 3);
        assert_eq!(messages[0], messages[2]);
        assert_eq!(messages[1]["chat_id"], 42);
        assert!(messages[0]["text"].as_str().unwrap().contains("北京时间"));
        Ok(())
    }
    #[tokio::test]
    async fn preview_is_never_sent_and_permanent_failure_is_terminal() -> Result<()> {
        let mut c = db::memory()?;
        let mut bot = test_bot()?;
        db::emit(&c, "preview", "告警", 0, "本地")?;
        bot.chats = vec![42];
        let (base, task) = server(vec![(403, json!({"ok":false,"error_code":403}))]).await?;
        bot.base = base;
        bot.install(&c)?;
        db::emit(&c, "error", "测试", 0, "测试")?;
        assert!(bot.deliver(&mut c).await?);
        assert!(bot.deliver(&mut c).await?);
        assert!(!bot.deliver(&mut c).await?);
        assert_eq!(task.await?.len(), 1);
        assert_eq!(db::notifications(&c)?, json!({"failed":1,"preview":1}));
        Ok(())
    }
    #[test]
    fn command_authorization_and_repeat_check_are_atomic() -> Result<()> {
        let mut c = db::memory()?;
        let bot = test_bot()?;
        bot.install(&c)?;
        let msg = |id: i64, user: i64, chat: i64, text: &str| json!({"update_id":id,"message":{"message_id":id,"chat":{"id":chat},"from":{"id":user},"text":text}});
        assert!(!bot.handle(&mut c, &msg(1, 7, 123, "/emergency"))?);
        assert!(!bot.handle(&mut c, &msg(2, 77, 42, "/emergency"))?);
        assert!(!bot.handle(&mut c, &msg(3, 7, 42, "/live"))?);
        assert!(!db::flag(&c, "pause")?);
        assert!(bot.handle(&mut c, &msg(4, 7, 42, "/pause"))?);
        assert!(db::flag(&c, "pause")?);
        assert!(!bot.handle(&mut c, &msg(4, 7, 42, "/emergency"))?);
        assert!(!db::flag(&c, "emergency")?);
        assert!(bot.handle(&mut c, &msg(5, 7, 42, "/emergency"))?);
        assert!(db::flag(&c, "emergency")?);
        assert!(!bot.handle(&mut c, &msg(6, 7, 42, "/resume"))?);
        assert!(bot.handle(&mut c, &msg(7, 7, 42, "/status"))?);
        assert_eq!(db::notifications(&c)?, json!({"queued":3}));
        assert_eq!(
            c.query_row("SELECT count(*) FROM delivery WHERE chat!=42", [], |r| r
                .get::<_, i64>(0))?,
            0
        );
        Ok(())
    }
    #[test]
    fn commands_survive_an_update_id_restart_and_accept_the_bot_name() -> Result<()> {
        let mut c = db::memory()?;
        let bot = test_bot()?;
        bot.install(&c)?;
        let msg = |update: i64, message: i64, text: &str| json!({"update_id":update,"message":{"message_id":message,"chat":{"id":42},"from":{"id":7},"text":text}});
        assert!(bot.handle(&mut c, &msg(900_000_000, 10, "/status"))?);
        // A week without updates: Telegram restarts update ids at a random lower number.
        assert!(bot.handle(&mut c, &msg(5, 11, "/pause@Predict_Bot"))?);
        assert!(db::flag(&c, "pause")?);
        // The same message delivered again after a restart is not run twice.
        assert!(!bot.handle(&mut c, &msg(900_000_000, 10, "/status"))?);
        assert!(!bot.handle(&mut c, &msg(6, 11, "/pause@Predict_Bot"))?);
        for text in [
            "/emergency now",
            "/emergency@",
            "/emergency@bad-name",
            "/Emergency",
            "emergency",
        ] {
            assert!(!bot.handle(&mut c, &msg(7, 12, text))?, "{text}");
        }
        assert!(!db::flag(&c, "emergency")?);
        assert!(bot.handle(&mut c, &msg(8, 13, " /emergency@Predict_Bot "))?);
        assert!(db::flag(&c, "emergency")?);
        assert_eq!(db::notifications(&c)?, json!({"queued":3}));
        let found = Bot::chat_summary(&json!([
            {"update_id":1,"message":{"message_id":1,"chat":{"id":42},"from":{"id":7},"text":"/start@Predict_Bot","date":1}}
        ]));
        assert_eq!(found["candidates"][0]["chat_id"], 42);
        Ok(())
    }
    #[tokio::test]
    async fn a_second_program_polling_the_same_bot_raises_an_alert() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let path = tmp.path().join("commands.sqlite");
        let mut bot = test_bot()?;
        let conflict = (
            409,
            json!({"ok":false,"error_code":409,"description":"Conflict"}),
        );
        let empty = (200, json!({"ok":true,"result":[]}));
        let (base, task) = api_server(
            "getupdates",
            vec![conflict.clone(), conflict, empty.clone(), empty],
        )
        .await?;
        bot.base = base;
        bot.install(&db::open(&path)?)?;
        let polling = tokio::spawn(async move { bot.run_commands(&path).await });
        tokio::time::timeout(Duration::from_secs(20), task).await??;
        polling.abort();
        let c = db::open(tmp.path().join("commands.sqlite"))?;
        // Two conflicts within the hour raise one alert, and polling recovers after.
        let alerts: Vec<String> = c
            .prepare("SELECT body FROM alerts WHERE id LIKE 'tg_conflict:%'")?
            .query_map([], |r| r.get(0))?
            .collect::<rusqlite::Result<_>>()?;
        assert_eq!(alerts.len(), 1);
        assert!(alerts[0].contains("指令冲突"));
        assert_eq!(db::get::<bool>(&c, POLL_HEALTH)?, Some(true));
        Ok(())
    }
    #[tokio::test]
    async fn polling_confirms_each_batch_once_and_then_drops_the_offset() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let path = tmp.path().join("commands.sqlite");
        let mut bot = test_bot()?;
        let update = |update: i64, message: i64, text: &str| json!({"update_id":update,"message":{"message_id":message,"chat":{"id":42},"from":{"id":7},"text":text}});
        let batch = |items: Vec<Value>| (200, json!({"ok":true,"result":items}));
        let (base, task) = api_server(
            "getupdates",
            vec![
                batch(vec![update(50, 1, "/status"), update(51, 2, "/status")]),
                batch(vec![]),
                // After a quiet week the next update id is random and may be lower.
                batch(vec![update(3, 3, "/pause")]),
                batch(vec![]),
            ],
        )
        .await?;
        bot.base = base;
        bot.install(&db::open(&path)?)?;
        let polling = tokio::spawn(async move { bot.run_commands(&path).await });
        let asked = tokio::time::timeout(Duration::from_secs(20), task).await??;
        polling.abort();
        let offsets: Vec<Value> = asked.iter().map(|a| a["offset"].clone()).collect();
        assert_eq!(offsets, [Value::Null, json!(52), Value::Null, json!(4)]);
        assert!(
            asked
                .iter()
                .all(|a| a["allowed_updates"] == json!(["message"]))
        );
        let c = db::open(tmp.path().join("commands.sqlite"))?;
        assert!(db::flag(&c, "pause")?);
        assert_eq!(db::notifications(&c)?, json!({"queued":3}));
        Ok(())
    }
}
