use super::*;
use std::collections::{BTreeMap, VecDeque};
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
    for (id, kind) in [
        ("1", "模拟跟单"),
        ("2", "余额超线"),
        ("3", "紧急停止"),
        ("4", crate::check::STILL_PAUSED),
        // Shares that cannot be queued for sale and a fee that is out of line: both
        // come with a pause and wait for a person.
        ("5", "退出队列已满"),
        ("6", "异常手续费告警"),
        ("7", "持仓比例偏离提醒"),
        // A position the person took over, and accounts that are no longer watched.
        ("8", "手动接管已有持仓"),
        ("9", "监控覆盖异常"),
        // Whom the bot follows on Polymarket was changed, with real money maybe, and an
        // address that is no account there.
        ("10", "Poly 名单已修改"),
        ("11", "Poly 地址待核对"),
    ] {
        db::emit(&c, id, kind, 0, kind)?;
    }
    for id in ["3", "4", "5", "6", "8", "10", "2", "7", "9", "11", "1"] {
        let job = bot.claim(&mut c, 0)?.unwrap();
        assert_eq!(job.id, id);
        bot.finish(&c, &job, SendResult::Sent, 1)?;
    }
    Ok(())
}
pub(super) fn test_bot() -> Result<Bot> {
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
    let (url, task) = api_server(
        responses
            .into_iter()
            .map(|(code, body)| ("sendmessage", code, body))
            .collect(),
    )
    .await?;
    let bodies = tokio::spawn(async move {
        let requests = task.await.unwrap();
        requests.into_iter().map(|(_, body)| body).collect()
    });
    Ok((url, bodies))
}
/// A stand-in for the Bot API. Each method answers from its own queue, in order.
/// A request for a method whose queue has run out waits unanswered, so calls made
/// side by side may arrive in any order. Any other method fails the test. Returns
/// the answered requests, as (method, body) in arrival order, once all are answered.
pub(super) async fn api_server(
    responses: Vec<(&'static str, u16, Value)>,
) -> Result<(String, tokio::task::JoinHandle<Vec<(String, Value)>>)> {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await?;
    let url = format!("http://{}/local", listener.local_addr()?);
    let mut queues: BTreeMap<String, VecDeque<(u16, Value)>> = BTreeMap::new();
    for (method, code, body) in responses {
        queues
            .entry(method.into())
            .or_default()
            .push_back((code, body));
    }
    let task = tokio::spawn(async move {
        let mut requests = Vec::new();
        let mut unanswered = Vec::new();
        while queues.values().any(|queue| !queue.is_empty()) {
            let (mut stream, _) = listener.accept().await.unwrap();
            let (method, body) = asked(&mut stream).await;
            let queue = queues.get_mut(&method).expect("unexpected Bot API method");
            let Some((code, answer)) = queue.pop_front() else {
                unanswered.push(stream);
                continue;
            };
            requests.push((method, body));
            answered(&mut stream, code, &answer).await;
        }
        requests
    });
    Ok((url, task))
}
/// One request to the stand-in: the method, in lower case, and its body.
pub(super) async fn asked(stream: &mut tokio::net::TcpStream) -> (String, Value) {
    let mut data = vec![];
    loop {
        let mut buf = [0; 2048];
        let len = stream.read(&mut buf).await.unwrap();
        assert!(len > 0);
        data.extend_from_slice(&buf[..len]);
        let Some(end) = data.windows(4).position(|x| x == b"\r\n\r\n") else {
            continue;
        };
        let headers = std::str::from_utf8(&data[..end])
            .unwrap()
            .to_ascii_lowercase();
        let n: usize = headers
            .lines()
            .find_map(|h| h.strip_prefix("content-length: "))
            .unwrap()
            .parse()
            .unwrap();
        if data.len() >= end + 4 + n {
            let method = headers
                .strip_prefix("post /local/")
                .and_then(|rest| rest.split_once(' '))
                .unwrap()
                .0
                .to_owned();
            return (method, serde_json::from_slice(&data[end + 4..]).unwrap());
        }
    }
}
/// And its answer.
pub(super) async fn answered(stream: &mut tokio::net::TcpStream, code: u16, answer: &Value) {
    let answer = answer.to_string();
    stream.write_all(format!("HTTP/1.1 {code} test\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{answer}",answer.len()).as_bytes()).await.unwrap();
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
    // Before `getMe` fills the bot username, bare commands work but `@OtherBot` mentions are ignored (UX-04).
    assert!(bot.handle(&mut c, &msg(900_000_000, 10, "/status"))?);
    assert!(!bot.handle(&mut c, &msg(4, 109, "/pause@OtherBot"))?);
    assert!(!db::flag(&c, "pause")?);
    let _ = bot.name.set("Predict_Bot".into());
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
        "/emergency@OtherBot",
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
/// Sends `text` from `user` in chat 42 as message `id`. Returns the reply and the
/// labels of the buttons it carries, or None when the bot ignores the message.
fn tap(
    bot: &Bot,
    c: &mut Connection,
    id: i64,
    user: i64,
    text: &str,
) -> Result<Option<(String, Vec<String>)>> {
    let update = json!({"update_id":id,"message":{"message_id":id,"chat":{"id":42},"from":{"id":user},"text":text}});
    if !bot.handle(c, &update)? {
        return Ok(None);
    }
    let reply = format!("{}:42:{id}", bot.scope);
    let (alert, body): (String, String) = c.query_row(
        "SELECT id,body FROM alerts WHERE id=?1 OR substr(id,1,length(?1)+1)=?1||':'",
        [&reply],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    let keyboard = bot.keyboard(&alert).context("命令回复应带按钮")?;
    let labels = keyboard["keyboard"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|row| row.as_array().unwrap())
        .map(|button| button["text"].as_str().unwrap().to_owned())
        .collect();
    Ok(Some((body, labels)))
}
#[test]
fn menu_buttons_ask_once_more_before_stopping() -> Result<()> {
    let mut c = db::memory()?;
    let mut bot = test_bot()?;
    let _ = bot.name.set("Predict_Bot".into());
    bot.users = vec![7, 8];
    bot.install(&c)?;
    let main = [
        "状态",
        "全面检查",
        "未跟排查",
        "最近决策",
        "订单持仓",
        "复盘",
        "钱包管理",
        "钱包排行",
        "添加跟单",
        "清空跟单",
        "跟单设置",
        "即时跟单",
        "跟单开关",
        "暂停开仓",
        "紧急停止",
    ];
    let stopped = |c: &Connection| -> Result<(bool, bool)> {
        Ok((db::flag(c, "pause")?, db::flag(c, "emergency")?))
    };
    for (id, text) in [(1, "/menu"), (2, "/start@Predict_Bot")] {
        let (reply, keys) = tap(&bot, &mut c, id, 7, text)?.unwrap();
        assert!(reply.contains("按钮在输入框下方"), "{text}");
        assert_eq!(keys, main);
    }
    let (reply, keys) = tap(&bot, &mut c, 3, 7, " 状态 ")?.unwrap();
    assert!(reply.contains("当前状态") && reply.contains("暂停开仓：否，紧急停止：否"));
    assert_eq!(keys, main);
    // A button only asks.
    let (reply, keys) = tap(&bot, &mut c, 4, 7, "暂停开仓")?.unwrap();
    assert!(reply.starts_with("【模拟 · 机器人状态】") && reply.contains("确认暂停开仓？"));
    assert_eq!(keys, ["确认暂停开仓", "取消"]);
    assert_eq!(stopped(&c)?, (false, false));
    let (reply, keys) = tap(&bot, &mut c, 5, 7, "取消")?.unwrap();
    assert!(reply.contains("已取消"));
    assert_eq!(keys, main);
    // Nothing waits after a cancel, and a confirmation needs its own button first.
    let (reply, _) = tap(&bot, &mut c, 6, 7, "确认暂停开仓")?.unwrap();
    assert!(reply.contains("没有执行"));
    tap(&bot, &mut c, 7, 7, "暂停开仓")?.unwrap();
    let (reply, _) = tap(&bot, &mut c, 8, 7, "确认紧急停止")?.unwrap();
    assert!(reply.contains("没有执行"));
    // That wrong confirmation also ended the wait.
    let (reply, _) = tap(&bot, &mut c, 9, 7, "确认暂停开仓")?.unwrap();
    assert!(reply.contains("没有执行"));
    assert_eq!(stopped(&c)?, (false, false));
    // A confirmation after 60 seconds is too late.
    tap(&bot, &mut c, 10, 7, "暂停开仓")?.unwrap();
    let waiting = "tg_cmd:local:confirm:42:7";
    let (tag, at) = db::get::<(String, i64)>(&c, waiting)?.unwrap();
    assert_eq!(tag, "confirm_pause");
    db::put(&c, waiting, &(tag, at - CONFIRM_MS - 1))?;
    let (reply, _) = tap(&bot, &mut c, 11, 7, "确认暂停开仓")?.unwrap();
    assert!(reply.contains("没有执行"));
    assert_eq!(stopped(&c)?, (false, false));
    tap(&bot, &mut c, 12, 7, "暂停开仓")?.unwrap();
    let (reply, keys) = tap(&bot, &mut c, 13, 7, "确认暂停开仓")?.unwrap();
    assert!(reply.contains("已暂停新开仓"), "{reply}");
    // The status names who paused it and when.
    assert!(
        reply.contains("暂停开仓：是（手动暂停，") && reply.contains("），紧急停止：否"),
        "{reply}"
    );
    assert_eq!(keys, main);
    assert_eq!(stopped(&c)?, (true, false));
    // A confirmation counts only from the person who asked.
    let (_, keys) = tap(&bot, &mut c, 14, 7, "紧急停止")?.unwrap();
    assert_eq!(keys, ["确认紧急停止", "取消"]);
    let (reply, _) = tap(&bot, &mut c, 15, 8, "确认紧急停止")?.unwrap();
    assert!(reply.contains("没有执行"));
    assert!(tap(&bot, &mut c, 16, 77, "确认紧急停止")?.is_none());
    // Other text is not a button and leaves the wait alone.
    assert!(tap(&bot, &mut c, 17, 7, "紧急")?.is_none());
    assert_eq!(stopped(&c)?, (true, false));
    let (reply, keys) = tap(&bot, &mut c, 18, 7, "确认紧急停止")?.unwrap();
    assert!(reply.contains("已冻结全部自动动作") && reply.contains("紧急停止：是"));
    assert_eq!(keys, main);
    assert_eq!(stopped(&c)?, (true, true));
    // A repeat delivery runs nothing twice, and nothing is left waiting.
    assert!(tap(&bot, &mut c, 18, 7, "确认紧急停止")?.is_none());
    assert!(db::get::<(String, i64)>(&c, waiting)?.is_none());
    // `/help` used to get no answer at all.
    let (reply, keys) = tap(&bot, &mut c, 19, 7, "/help")?.unwrap();
    assert!(reply.contains("按钮在输入框下方"), "{reply}");
    assert_eq!(keys, main);
    assert_eq!(
        c.query_row("SELECT count(*) FROM delivery WHERE chat!=42", [], |r| r
            .get::<_, i64>(0))?,
        0
    );
    Ok(())
}
#[test]
fn status_names_the_sources_that_are_down_and_why() -> Result<()> {
    let mut c = db::memory()?;
    let bot = test_bot()?;
    bot.install(&c)?;
    let (reply, _) = tap(&bot, &mut c, 1, 7, "/status")?.unwrap();
    assert!(!reply.contains("异常数据源"), "{reply}");
    db::put(&c, "health:BSC RPC", &true)?;
    db::put(&c, "health:Predict WS", &false)?;
    db::put(&c, "health:市场发现", &false)?;
    db::put(&c, "why:市场发现", "没有找到当前 BTC 5 分钟场次")?;
    let (reply, _) = tap(&bot, &mut c, 2, 7, "/status")?.unwrap();
    assert!(
        reply.contains("\n异常数据源：Predict WS；市场发现（没有找到当前 BTC 5 分钟场次）\n"),
        "{reply}"
    );
    assert!(!reply.contains("短暂中断"), "{reply}");
    // Short outages of today are listed, older days are not.
    let today = beijing_day(now());
    db::put(&c, "brief:BSC WS", &json!({"day": today, "count": 3}))?;
    db::put(&c, "brief:BSC RPC", &json!({"day": today - 1, "count": 9}))?;
    let (reply, _) = tap(&bot, &mut c, 3, 7, "/status")?.unwrap();
    assert!(
        reply.contains("\n今日短暂中断（已自动恢复）：BSC WS 3 次\n"),
        "{reply}"
    );
    Ok(())
}
#[tokio::test]
async fn only_replies_to_commands_carry_buttons() -> Result<()> {
    let mut c = db::memory()?;
    let mut bot = test_bot()?;
    bot.chats = vec![42];
    let ok = (200, json!({"ok":true,"result":{"message_id":1}}));
    let (base, task) = server(vec![ok.clone(), ok.clone(), ok]).await?;
    bot.base = base;
    bot.install(&c)?;
    db::emit(&c, "notice", "余额超线", 0, "充值超过 1000 U")?;
    let msg = |id: i64, text: &str| json!({"update_id":id,"message":{"message_id":id,"chat":{"id":42},"from":{"id":7},"text":text}});
    assert!(bot.handle(&mut c, &msg(1, "/menu"))?);
    assert!(bot.handle(&mut c, &msg(2, "紧急停止"))?);
    while bot.deliver(&mut c).await? {}
    let sent = task.await?;
    let find = |needle: &str| {
        sent.iter()
            .find(|m| m["text"].as_str().unwrap().contains(needle))
            .unwrap()
    };
    // An alert leaves the chat's keyboard as it is.
    assert!(find("充值超过").get("reply_markup").is_none());
    let menu = &find("按钮在输入框下方")["reply_markup"];
    assert_eq!(
        menu["keyboard"],
        json!([
            [{"text":"状态"},{"text":"全面检查"},{"text":"未跟排查"}],
            [{"text":"最近决策"},{"text":"订单持仓"},{"text":"复盘"}],
            [{"text":"钱包管理"},{"text":"钱包排行"},{"text":"添加跟单"},{"text":"清空跟单"}],
            [{"text":"跟单设置"},{"text":"即时跟单"},{"text":"跟单开关"}],
            [{"text":"暂停开仓"},{"text":"紧急停止"}]
        ])
    );
    assert_eq!(menu["is_persistent"], true);
    let confirm = &find("确认紧急停止？")["reply_markup"];
    assert_eq!(
        confirm["keyboard"],
        json!([[{"text":"确认紧急停止"}],[{"text":"取消"}]])
    );
    assert_eq!(confirm["one_time_keyboard"], true);
    assert_eq!(sent.len(), 3);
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
    let menu = ("setmycommands", 200, json!({"ok":true,"result":true}));
    let mut answers: Vec<_> = [conflict.clone(), conflict, empty.clone(), empty]
        .into_iter()
        .map(|(code, body)| ("getupdates", code, body))
        .collect();
    answers.extend([menu.clone(), menu, me()]);
    let (base, task) = api_server(answers).await?;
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
    let batch = |items: Vec<Value>| ("getupdates", 200, json!({"ok":true,"result":items}));
    let menu = ("setmycommands", 200, json!({"ok":true,"result":true}));
    let (base, task) = api_server(vec![
        batch(vec![update(50, 1, "/status"), update(51, 2, "/status")]),
        batch(vec![]),
        // After a quiet week the next update id is random and may be lower.
        // A command for another bot in the group is not for this one.
        batch(vec![
            update(3, 3, "/pause"),
            update(4, 4, "/emergency@Other_Bot"),
        ]),
        batch(vec![]),
        menu.clone(),
        menu,
        me(),
    ])
    .await?;
    bot.base = base;
    bot.install(&db::open(&path)?)?;
    let polling = tokio::spawn(async move { bot.run_commands(&path).await });
    let requests = tokio::time::timeout(Duration::from_secs(20), task).await??;
    polling.abort();
    let sent = |method: &str| -> Vec<Value> {
        requests
            .iter()
            .filter(|(m, _)| m == method)
            .map(|(_, body)| body.clone())
            .collect()
    };
    // The menu button lists the commands, in each allowed chat only.
    let lists = sent("setmycommands");
    let chats: Vec<&Value> = lists.iter().map(|l| &l["scope"]["chat_id"]).collect();
    assert_eq!(chats, [&json!(-17), &json!(42)]);
    for list in &lists {
        assert_eq!(list["scope"]["type"], "chat");
        let names: Vec<&str> = list["commands"]
            .as_array()
            .unwrap()
            .iter()
            .map(|c| c["command"].as_str().unwrap())
            .collect();
        assert_eq!(
            names,
            [
                "status",
                "check",
                "manage",
                "switches",
                "missed",
                "review",
                "positions",
                "balance",
                "orders",
                "decisions",
                "shares",
                "race",
                "pnl",
                "follow",
                "poly",
                "wallet",
                "list",
                "tracking",
                "gaps",
                "rank",
                "quality",
                "risk",
                "settings",
                "monitor",
                "latency",
                "deleted",
                "pause",
                "emergency",
                "unfollow",
                "clear",
                "only",
                "watch",
                "polywatch",
                "unpoly",
                "fund",
                "unfund",
                "wratios",
                "wratio",
                "ratio",
                "fixed",
                "chase",
                "mode",
                "instant",
                "maker",
                "catchup",
                "catchup_price",
                "autosync",
                "ioc",
                "final",
                "ahead",
                "aheadbuy",
                "tickfix",
                "active",
                "sleeping",
                "wake",
                "refresh",
                "daily",
                "menu"
            ]
        );
        // Each listed command is one the bot answers.
        assert!(
            names
                .iter()
                .all(|name| ask(&format!("/{name}"), Some("Predict_Bot"), None).is_some())
        );
    }
    let asked = sent("getupdates");
    let offsets: Vec<Value> = asked.iter().map(|a| a["offset"].clone()).collect();
    assert_eq!(offsets, [Value::Null, json!(52), Value::Null, json!(5)]);
    // The bot asked for its own name before the first poll.
    let position = |method: &str| requests.iter().position(|(m, _)| m == method).unwrap();
    assert!(position("getme") < position("getupdates"));
    assert!(
        asked
            .iter()
            .all(|a| a["allowed_updates"] == json!(["message", "callback_query"]))
    );
    let c = db::open(tmp.path().join("commands.sqlite"))?;
    assert!(db::flag(&c, "pause")?);
    assert!(!db::flag(&c, "emergency")?);
    assert_eq!(db::notifications(&c)?, json!({"queued":3}));
    Ok(())
}
pub(super) fn me() -> (&'static str, u16, Value) {
    let bot = json!({"id":1,"is_bot":true,"first_name":"Predict","username":"Predict_Bot"});
    ("getme", 200, json!({"ok":true,"result":bot}))
}
#[test]
fn a_command_for_another_bot_in_the_group_is_ignored() -> Result<()> {
    let mut c = db::memory()?;
    let bot = test_bot()?;
    bot.install(&c)?;
    bot.name.set("Predict_Bot".into()).unwrap();
    let msg = |message: i64, text: &str| json!({"update_id":message,"message":{"message_id":message,"chat":{"id":-17},"from":{"id":7},"text":text}});
    assert!(!bot.handle(&mut c, &msg(1, "/emergency@Other_Bot"))?);
    assert!(!bot.handle(&mut c, &msg(2, "/pause@Predict_Bot_2"))?);
    assert!(!db::flag(&c, "emergency")? && !db::flag(&c, "pause")?);
    // Telegram usernames ignore letter case.
    assert!(bot.handle(&mut c, &msg(3, "/pause@predict_bot"))?);
    assert!(bot.handle(&mut c, &msg(4, "/status"))?);
    assert!(db::flag(&c, "pause")?);
    Ok(())
}
#[test]
fn an_empty_queue_never_waits_for_the_write_lock() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let path = tmp.path().join("queue.sqlite");
    let mut c = db::open(&path)?;
    let mut bot = test_bot()?;
    bot.chats = vec![42];
    bot.install(&c)?;
    db::emit(&c, "later", "告警", 0, "稍后")?;
    let time = now();
    c.execute("UPDATE delivery SET due_ms=?", [time + 60_000])?;
    c.busy_timeout(Duration::ZERO)?;
    // Another connection, such as the decision writer, holds the write lock.
    let other = db::open(&path)?;
    other.execute_batch("BEGIN IMMEDIATE")?;
    assert!(bot.claim(&mut c, time)?.is_none());
    // Due work still needs the lock, and waits for it.
    assert!(bot.claim(&mut c, time + 60_000).is_err());
    other.execute_batch("ROLLBACK")?;
    assert_eq!(
        bot.claim(&mut c, time + 60_000)?.map(|d| d.id),
        Some("later".into())
    );
    Ok(())
}
#[tokio::test]
async fn a_batch_that_could_not_be_handled_is_asked_for_again() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let path = tmp.path().join("commands.sqlite");
    let mut bot = test_bot()?;
    let pause = json!({"ok":true,"result":[{"update_id":50,"message":{"message_id":1,"chat":{"id":42},"from":{"id":7},"text":"/pause"}}]});
    let menu = ("setmycommands", 200, json!({"ok":true,"result":true}));
    let (base, task) = api_server(vec![
        ("getupdates", 200, pause.clone()),
        ("getupdates", 200, pause),
        menu.clone(),
        menu,
        me(),
    ])
    .await?;
    bot.base = base;
    let c = db::open(&path)?;
    bot.install(&c)?;
    c.busy_timeout(Duration::ZERO)?;
    // The ledger stays locked by another connection for the whole test.
    let other = db::open(&path)?;
    other.execute_batch("BEGIN IMMEDIATE")?;
    let polling = tokio::spawn(async move { bot.poll_commands(c).await });
    let requests = tokio::time::timeout(Duration::from_secs(20), task).await??;
    // A failed command does not stop polling, and its batch is never confirmed.
    assert!(!polling.is_finished());
    polling.abort();
    let offsets: Vec<&Value> = requests
        .iter()
        .filter(|(m, _)| m == "getupdates")
        .map(|(_, body)| &body["offset"])
        .collect();
    assert_eq!(offsets, [&Value::Null, &Value::Null]);
    other.execute_batch("ROLLBACK")?;
    assert!(!db::flag(&db::open(&path)?, "pause")?);
    Ok(())
}

#[test]
fn pages_answer_even_when_they_cannot_finish() -> Result<()> {
    let mut c = db::memory()?;
    let main = [
        "状态",
        "全面检查",
        "未跟排查",
        "最近决策",
        "订单持仓",
        "复盘",
        "钱包管理",
        "钱包排行",
        "添加跟单",
        "清空跟单",
        "跟单设置",
        "即时跟单",
        "跟单开关",
        "暂停开仓",
        "紧急停止",
    ];
    // Without pages, as in a one-off command, each says where it works.
    let bot = test_bot()?;
    bot.install(&c)?;
    let (reply, keys) = tap(&bot, &mut c, 1, 7, "/check")?.unwrap();
    assert!(reply.ends_with("\n全面检查只能在常驻进程里使用"), "{reply}");
    assert_eq!(keys, main);
    // Each command and button opens its own page, on its own snapshot of the
    // ledger: what a page writes is not kept.
    let pages: Pages = Arc::new(|c: &Connection, page: Page| {
        db::put(c, "scratch", &true)?;
        Ok(format!(
            "{}（暂停：{}）",
            page.title(),
            db::flag(c, "pause")?
        ))
    });
    let bot = test_bot()?.with_pages(pages);
    let _ = bot.name.set("Predict_Bot".into());
    for (id, text, title) in [
        (2, "全面检查", "全面检查"),
        (3, " /check ", "全面检查"),
        (4, "/check@Predict_Bot", "全面检查"),
        (5, "最近决策", "最近决策"),
        (6, "/decisions", "最近决策"),
        (7, "订单持仓", "订单持仓"),
        (8, "/orders@predict_bot", "订单持仓"),
    ] {
        let (reply, keys) = tap(&bot, &mut c, id, 7, text)?.unwrap();
        assert!(reply.starts_with("【模拟 · 机器人状态】"), "{reply}");
        assert!(
            reply.ends_with(&format!("\n{title}（暂停：false）")),
            "{text}: {reply}"
        );
        assert_eq!(keys, main);
    }
    assert!(!db::flag(&c, "scratch")?);
    // Close is not enough.
    for (id, text) in [(9, "/order"), (10, "最近决策 "), (11, "/decisions now")] {
        let answered = tap(&bot, &mut c, id, 7, text)?;
        assert_eq!(answered.is_some(), text == "最近决策 ", "{text}");
    }
    // An error or a bug in a page becomes the reply. The command is answered
    // once, so a restart does not fetch it again.
    let failing: Pages = Arc::new(|_: &Connection, _| Err(anyhow::anyhow!("账本读取失败")));
    let bot = test_bot()?.with_pages(failing);
    let (reply, _) = tap(&bot, &mut c, 12, 7, "/orders")?.unwrap();
    assert!(
        reply.ends_with("\n订单持仓没有完成：账本读取失败"),
        "{reply}"
    );
    let broken: Pages =
        Arc::new(|_: &Connection, _| -> Result<String> { panic!("报告里的错误") });
    let bot = test_bot()?.with_pages(broken);
    let (reply, keys) = tap(&bot, &mut c, 13, 7, "全面检查")?.unwrap();
    assert!(
        reply.ends_with("\n全面检查没有完成：检查程序出错"),
        "{reply}"
    );
    assert_eq!(keys, main);
    assert!(!bot.handle(&mut c, &json!({"update_id":13,"message":{"message_id":13,"chat":{"id":42},"from":{"id":7},"text":"全面检查"}}))?);
    // Only the people allowed to command the bot get a page.
    assert!(tap(&bot, &mut c, 14, 8, "/check")?.is_none());
    assert!(tap(&bot, &mut c, 15, 8, "订单持仓")?.is_none());
    Ok(())
}

/// Sends `text` from `user` in their private chat with the bot, as message `id`.
/// Returns the reply and its buttons, or None when the bot ignores the message.
/// A reply that opens the reply box has one label: “回复：” and its placeholder.
pub(super) fn dm(
    bot: &Bot,
    c: &mut Connection,
    id: i64,
    user: i64,
    text: &str,
) -> Result<Option<(String, Vec<String>)>> {
    dm_reply(bot, c, id, user, text, None)
}
/// Like `dm`, replying to an earlier message of the bot with this text.
fn dm_reply(
    bot: &Bot,
    c: &mut Connection,
    id: i64,
    user: i64,
    text: &str,
    to: Option<&str>,
) -> Result<Option<(String, Vec<String>)>> {
    let mut update = json!({"update_id":id,"message":{"message_id":id,"chat":{"id":user,"type":"private"},"from":{"id":user},"text":text}});
    if let Some(to) = to {
        update["message"]["reply_to_message"] = json!({"message_id":id - 1,"chat":{"id":user,"type":"private"},
            "from":{"id":1,"is_bot":true,"first_name":"Predict","username":"Predict_Bot"},"text":to});
    }
    if !bot.handle(c, &update)? {
        return Ok(None);
    }
    let reply = format!("{}:{user}:{id}", bot.scope);
    let (alert, body): (String, String) = c.query_row(
        "SELECT id,body FROM alerts WHERE id=?1 OR substr(id,1,length(?1)+1)=?1||':'",
        [&reply],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    // A reply goes only to the chat that asked.
    let chats: Vec<i64> = c
        .prepare("SELECT chat FROM delivery WHERE alert=?")?
        .query_map([&alert], |r| r.get(0))?
        .collect::<rusqlite::Result<_>>()?;
    assert_eq!(chats, [user]);
    let keyboard = bot.keyboard(&alert).context("命令回复应带按钮")?;
    if keyboard["force_reply"] == true {
        let placeholder = keyboard["input_field_placeholder"].as_str().unwrap();
        return Ok(Some((body, vec![format!("回复：{placeholder}")])));
    }
    let labels = keyboard["keyboard"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|row| row.as_array().unwrap())
        .map(|button| button["text"].as_str().unwrap().to_owned())
        .collect();
    Ok(Some((body, labels)))
}
/// A bot with the public settings, a list in force, and person 7 allowed in a private chat.
pub(super) fn follow_bot(c: &Connection) -> Result<(Bot, Config, Watchlist)> {
    let cfg = Config::load("config.json")?;
    let w = Watchlist::load("watchlist.json")?;
    let configured = follow::configured(&cfg, &w, false);
    follow::adopt(c, &cfg, &w, &configured, now())?;
    let mut bot = test_bot()?.with_settings(cfg.clone(), w.clone());
    bot.chats.push(7);
    bot.install(c)?;
    Ok((bot, cfg, w))
}
fn changes(c: &Connection) -> Result<Vec<String>> {
    let mut q = c.prepare("SELECT body FROM alerts WHERE kind='跟单名单已修改' ORDER BY rowid")?;
    let rows = q.query_map([], |r| r.get(0))?;
    Ok(rows.collect::<rusqlite::Result<_>>()?)
}

#[test]
fn a_private_chat_checks_then_saves_a_follow_on_its_button() -> Result<()> {
    let mut c = db::memory()?;
    let (bot, cfg, w) = follow_bot(&c)?;
    let new = "0x00000000000000000000000000000000000000AB";
    let lower = new.to_ascii_lowercase();
    let before = follow::list(&c, &cfg, &w)?.len();
    // A command alone opens the reply box under a prompt.
    let (reply, keys) = dm(&bot, &mut c, 1, 7, "/follow")?.unwrap();
    assert!(
        reply.contains("\n回复这条消息，发送要跟单的钱包地址。\n"),
        "{reply}"
    );
    assert_eq!(keys, ["回复：0x 地址 备注，一行一个"]);
    // Checked first, nothing saved.
    let (reply, keys) = dm(&bot, &mut c, 2, 7, &format!("/follow {new} 鲸鱼乙"))?.unwrap();
    assert!(
        reply.contains("\n加入跟单前的核对：\n新增并加入跟单：鲸鱼乙 0x0000"),
        "{reply}"
    );
    assert!(
        reply.contains(&format!(
            "\n保存后跟单 {} 个账号。\n60 秒内点“确认跟单 #2”保存",
            before + 1
        )),
        "{reply}"
    );
    assert_eq!(keys, ["确认跟单 #2", "取消"]);
    assert_eq!(follow::has(&c, &lower)?, Some(false));
    // Its button saves it, and the change is alerted with who asked.
    let (reply, _) = dm(&bot, &mut c, 3, 7, &keys[0])?.unwrap();
    assert!(
        reply.ends_with(&format!(
            "已保存，下一笔决策起生效。现在跟单 {} 个账号。",
            before + 1
        )),
        "{reply}"
    );
    assert_eq!(follow::has(&c, &lower)?, Some(true));
    let alert = changes(&c)?;
    assert_eq!(alert.len(), 1);
    assert!(
        alert[0].contains("\n来自 Telegram 私信，下一笔决策起生效"),
        "{}",
        alert[0]
    );
    let audit: String = c.query_row(
        "SELECT data FROM audit WHERE kind='follow' ORDER BY id DESC LIMIT 1",
        [],
        |r| r.get(0),
    )?;
    let audit: Value = serde_json::from_str(&audit)?;
    assert_eq!(
        (audit["by"].as_str(), audit["user"].as_i64()),
        (Some("telegram"), Some(7))
    );
    // The button again has nothing waiting.
    let (reply, _) = dm(&bot, &mut c, 4, 7, &keys[0])?.unwrap();
    assert!(
        reply.ends_with(
            "没有保存：要先发送 /follow 和地址，再在 60 秒内点最新核对消息里的“确认跟单”按钮。需要的话请重新发送。"
        ),
        "{reply}"
    );
    // /list shows it with its name.
    let bot = bot.with_pages(Arc::new(move |c: &Connection, page: Page| match page {
        Page::List => crate::follow::text(c, &cfg, &w),
        _ => Ok(String::new()),
    }));
    let (reply, _) = dm(&bot, &mut c, 5, 7, "跟单名单")?.unwrap();
    assert!(
        reply.contains(&format!("\n鲸鱼乙 {lower} · 最近投注 等待首次查询\n")),
        "{reply}"
    );
    Ok(())
}

#[test]
fn a_private_chat_changes_the_list_of_poly_accounts_on_its_buttons() -> Result<()> {
    use crate::poly;
    let mut c = db::memory()?;
    let (bot, cfg, w) = follow_bot(&c)?;
    let _ = bot.name.set("Predict_Bot".into());
    let first = "0x00000000000000000000000000000000000B0b01";
    let second = "0x00000000000000000000000000000000000b0b02";
    let lower = first.to_ascii_lowercase();
    let link = format!("https://polymarket.com/profile/{first}?tab=activity");
    let list = |c: &Connection| -> Result<Vec<(String, bool, String)>> {
        let list = poly::accounts(c)?.into_iter();
        Ok(list.map(|(a, x)| (a, x.follow, x.name)).collect())
    };
    // The command alone says which address is meant, and opens the reply box.
    let (reply, keys) = dm(&bot, &mut c, 1, 7, "/poly")?.unwrap();
    for part in [
        "\n回复这条消息，发送要跟单的 Poly 账号地址。\n",
        "满足跟单条件就在 Predict 同一场买同方向",
        "不是登录用的钱包地址",
        "\nPoly 账号：跟单 0 个，只观察 0 个（最多 20 个）\n还没有添加",
    ] {
        assert!(reply.contains(part), "{part}: {reply}");
    }
    assert_eq!(keys.len(), 1);
    assert!(keys[0].starts_with("回复："), "{keys:?}");
    // A link to the page of the account does as an answer. Nothing is saved yet.
    let answer = format!("{link} 甲");
    let (reply, keys) = dm_reply(&bot, &mut c, 2, 7, &answer, Some(&reply))?.unwrap();
    for part in [
        &format!("前的核对：\n添加，跟单：甲 {lower}\n保存后跟单 1 个 Poly 账号。") as &str,
        "它们在 Polymarket 的 BTC 5 分钟场下注后，满足跟单条件就在 Predict 同一场买同方向。",
        "两边结算规则不同：5 分钟场实测 864 场里 104 场（12%）结果相反，多在涨跌很小时，对方赢了我们也可能输。",
        "\n60 秒内点“确认跟单 Poly #2”保存，点“取消”放弃。",
    ] {
        assert!(reply.contains(part), "{part}: {reply}");
    }
    assert!(!reply.contains("真钱"), "{reply}");
    assert_eq!(keys, ["确认跟单 Poly #2", "取消"]);
    assert!(list(&c)?.is_empty());
    // The button of another list saves nothing.
    let (reply, _) = dm(&bot, &mut c, 3, 7, "确认跟单 #2")?.unwrap();
    assert!(reply.contains("没有保存"), "{reply}");
    assert!(list(&c)?.is_empty() && follow::has(&c, &lower)? == Some(false));
    // Its own does. Real money is named where the ledger is one with real money.
    db::put(&c, "live", &true)?;
    let (reply, keys) = dm(&bot, &mut c, 4, 7, &format!("/poly {first} 甲"))?.unwrap();
    assert!(
        reply.contains("就用执行钱包的真钱在 Predict 同一场买同方向"),
        "{reply}"
    );
    let (reply, _) = dm(&bot, &mut c, 5, 7, &keys[0])?.unwrap();
    assert!(
        reply.ends_with("已保存。现在跟单 1 个 Poly 账号，只观察 0 个。"),
        "{reply}"
    );
    db::put(&c, "live", &false)?;
    assert_eq!(list(&c)?, [(lower.clone(), true, "甲".to_owned())]);
    let audit: String = c.query_row(
        "SELECT data FROM audit WHERE kind='poly_accounts' ORDER BY id DESC LIMIT 1",
        [],
        |r| r.get(0),
    )?;
    let audit: Value = serde_json::from_str(&audit)?;
    assert_eq!(
        (audit["by"].as_str(), audit["user"].as_i64()),
        (Some("telegram"), Some(7))
    );
    // The list of Predict is as it was.
    assert_eq!(follow::has(&c, &lower)?, Some(false));
    // Links sent without a command ask for this list.
    let text = format!("https://polymarket.com/profile/{second}");
    let (reply, keys) = dm(&bot, &mut c, 6, 7, &text)?.unwrap();
    assert!(
        reply.contains(&format!("\n添加，跟单：{second}\n")),
        "{reply}"
    );
    assert_eq!(keys, ["确认跟单 Poly #6", "取消"]);
    // As links in a command for wallets of Predict are not taken for one of those.
    let (reply, keys) = dm(&bot, &mut c, 7, 7, &format!("/follow {text}"))?.unwrap();
    assert!(
        reply.contains("Polymarket 的账号用 /poly 跟单，用 /polywatch 只观察。"),
        "{reply}"
    );
    assert!(!keys.iter().any(|k| k.starts_with("确认")), "{keys:?}");
    // One that is only watched.
    let (reply, keys) = dm(&bot, &mut c, 8, 7, &format!("/polywatch {second}"))?.unwrap();
    assert!(
        reply.contains(&format!(
            "\n添加，只观察：{second}\n保存后跟单 1 个 Poly 账号。只观察的账号不跟单"
        )),
        "{reply}"
    );
    let (reply, _) = dm(&bot, &mut c, 9, 7, &keys[0])?.unwrap();
    assert!(
        reply.ends_with("已保存。现在跟单 1 个 Poly 账号，只观察 1 个。"),
        "{reply}"
    );
    // A share of its own is set by the page, the address or the name.
    let shown = crate::units::checksum_address(first)?;
    for (id, who) in [(10, link.as_str()), (11, first), (12, "甲")] {
        let (reply, _) = dm(&bot, &mut c, id, 7, &format!("/wratio {who} 3%"))?.unwrap();
        let asked = format!("\n钱包：甲（Poly）（{shown}）\n");
        assert!(reply.contains(&asked), "{who}: {reply}");
    }
    let missing = format!("https://polymarket.com/profile/0x{:040x}", 9);
    let (reply, _) = dm(&bot, &mut c, 13, 7, &format!("/wratio {missing} 3%"))?.unwrap();
    assert!(reply.contains("未在 Poly 名单中找到"), "{reply}");
    let page = wallet_ratio_detail_page(&c, &cfg, &w, first, now())?;
    assert!(page.contains(&format!("• /wratio {shown} 10%")), "{page}");
    let page = wallet_ratios_page(&c, &cfg, &w, now())?;
    assert!(page.contains(&format!("• 甲（Poly） ({shown})")), "{page}");
    // /list has both lists.
    let pages: Pages = Arc::new(move |c: &Connection, page: Page| match page {
        Page::List => crate::follow::text(c, &cfg, &w),
        _ => Ok(String::new()),
    });
    let bot = bot.with_pages(pages);
    let (reply, _) = dm(&bot, &mut c, 14, 7, "/list")?.unwrap();
    for part in [
        "\nPoly 账号：跟单 1 个，只观察 1 个（最多 20 个）".to_owned(),
        format!("\n{lower} 甲 · 跟单 · 还没有看到下注"),
        format!("\n{second} · 只观察 · 还没有看到下注"),
    ] {
        assert!(reply.contains(&part), "{part}: {reply}");
    }
    // Removing shows who is there, checks, and saves on its own button.
    let (reply, keys) = dm(&bot, &mut c, 15, 7, "/unpoly")?.unwrap();
    assert!(
        reply.contains("发送要移除的 Poly 账号地址") && reply.contains(&format!("\n{lower} 甲")),
        "{reply}"
    );
    assert!(keys[0].starts_with("回复："), "{keys:?}");
    let (reply, keys) = dm(&bot, &mut c, 16, 7, &format!("/unpoly {first}"))?.unwrap();
    assert!(
        reply.contains("\n移除：甲") && reply.contains("保存后跟单 0 个 Poly 账号。"),
        "{reply}"
    );
    assert_eq!(keys, ["确认移除 Poly #16", "取消"]);
    dm(&bot, &mut c, 17, 7, &keys[0])?;
    assert_eq!(list(&c)?, [(second.to_owned(), false, String::new())]);
    // Outside a private chat the list cannot be changed.
    let group = json!({"update_id":18,"message":{"message_id":18,"chat":{"id":-100,"type":"supergroup"},
        "from":{"id":7},"text":format!("/poly@Predict_Bot {first}")}});
    let mut shared = bot.clone();
    shared.chats.push(-100);
    shared.install(&c)?;
    assert!(shared.handle(&mut c, &group)?);
    let told: String = c.query_row(
        "SELECT body FROM alerts WHERE kind='机器人状态' ORDER BY rowid DESC LIMIT 1",
        [],
        |r| r.get(0),
    )?;
    assert!(told.contains("只能在和机器人的私信里修改"), "{told}");
    assert_eq!(list(&c)?.len(), 1);
    Ok(())
}
/// One address can be a wallet on Predict and an account on Polymarket. By itself it
/// means the first. What the bot prints to be sent back means what it is printed for.
#[test]
fn an_address_on_both_lists_is_told_apart_in_what_can_be_copied() -> Result<()> {
    use crate::poly;
    let mut c = db::memory()?;
    let (bot, cfg, w) = follow_bot(&c)?;
    let named = |(a, x): (&String, &crate::config::Account)| {
        (!x.name.is_empty()).then(|| (a.clone(), x.name.clone()))
    };
    let g = crate::monitor::Graph::load(&c, &w)?;
    g.save(&c)?;
    let (both, name) = g.accounts.iter().find_map(named).unwrap();
    let shown = crate::units::checksum_address(&both)?;
    let id = format!("poly-{shown}");
    let other = "0x00000000000000000000000000000000000b0b02";
    let other_shown = crate::units::checksum_address(other)?;
    let time = now();
    let item = |a: &str, name: &str| follow::Item {
        address: a.into(),
        follow: true,
        name: name.into(),
    };
    let items = [item(&both, &name), item(other, "")];
    let p = poly::preview(&c, &cfg, &items, false, time)?;
    poly::change(&c, &cfg, &items, false, By::Web, time, &p.revision)?;
    poly::learn_name(&c, other, "Learned Name")?;
    let label = poly::label(&both, &name);
    assert_ne!(label, name);

    // The wallet on Predict, and what to send for the other one.
    let (reply, _) = dm(&bot, &mut c, 1, 7, &format!("/wratio {both} 3%"))?.unwrap();
    assert!(
        reply.contains(&format!("\n钱包：{name}（{shown}）\n")),
        "{reply}"
    );
    let twin =
        format!("\n注意：Poly 名单里也有这个地址，这里是 Predict 上的账号。Poly 账号请用 {id}\n");
    assert!(reply.contains(&twin), "{reply}");
    let page = wallet_ratio_detail_page(&c, &cfg, &w, &both, time)?;
    assert!(page.contains(&twin), "{page}");
    assert!(
        page.contains(&format!("• /wratio {shown} default")),
        "{page}"
    );
    // Sent back, the id means the account on Polymarket, and so does what that prints.
    let (reply, _) = dm(&bot, &mut c, 2, 7, &format!("/wratio {id} 3%"))?.unwrap();
    assert!(
        reply.contains(&format!("\n钱包：{label}（{shown}）\n")),
        "{reply}"
    );
    assert!(!reply.contains("Poly 名单里也有这个地址"), "{reply}");
    let page = wallet_ratio_detail_page(&c, &cfg, &w, &id, time)?;
    assert!(page.contains(&format!("• /wratio {id} 10%")), "{page}");
    assert!(page.contains(&format!("{label} ({shown})")), "{page}");
    let (reply, _) = dm(&bot, &mut c, 3, 7, &format!("/wratio {id} 太多"))?.unwrap();
    assert!(
        reply.contains(&format!("示例：/wratio {id} 10%")),
        "{reply}"
    );
    // The two go by one name. They are listed as what has to be sent for each.
    let (reply, keys) = dm(&bot, &mut c, 4, 7, &format!("/wratio {name} 3%"))?.unwrap();
    for line in [format!("• {name}：{shown}\n"), format!("• {label}：{id}")] {
        assert!(reply.contains(&line), "{line}: {reply}");
    }
    assert!(!keys.iter().any(|k| k.starts_with("确认")), "{keys:?}");
    // As messages call it, it is the one on Polymarket.
    let (reply, _) = dm(&bot, &mut c, 5, 7, &format!("/wratio {label} 3%"))?.unwrap();
    assert!(reply.contains(&format!("\n钱包：{label}（")), "{reply}");

    let page = wallet_ratios_page(&c, &cfg, &w, time)?;
    for line in [
        format!("• {name} ({shown})\n"),
        format!("• {label} ({id})\n"),
    ] {
        assert!(page.contains(&line), "{line}: {page}");
    }

    // An address on that list alone needs no more than itself, and the name it goes by
    // there finds it like a note does.
    let page = wallet_ratio_detail_page(&c, &cfg, &w, other, time)?;
    assert!(
        page.contains(&format!("• /wratio {other_shown} 10%")),
        "{page}"
    );
    let named = poly::label(other, "Learned Name");
    for who in ["Learned Name", "learned", &named] {
        let page = wallet_ratio_detail_page(&c, &cfg, &w, who, time)?;
        assert!(
            page.contains(&format!("{named} ({other_shown})")),
            "{who}: {page}"
        );
    }
    // The pages about one account list the same choices for the name, and take an address
    // the same way.
    for (page, asked) in [
        (
            crate::review::wallet_page(&c, &cfg, &w, &name, time)?,
            "/wallet",
        ),
        (
            crate::review::missed_page(&c, &cfg, &w, &name, time)?,
            "/missed",
        ),
    ] {
        for line in [format!("\n{name} {shown}"), format!("\n{label} {id}")] {
            assert!(page.contains(&line), "{asked} {line}: {page}");
        }
    }
    for (who, called) in [(&both, &name), (&shown, &name), (&id, &label)] {
        let page = crate::review::wallet_page(&c, &cfg, &w, who, time)?;
        let first = format!("钱包详情：{called}\n{both}\n");
        assert!(page.starts_with(&first), "{who}: {page}");
        let page = crate::review::missed_page(&c, &cfg, &w, who, time)?;
        let told = format!("\n钱包：{both}\n状态：跟单中\n");
        assert!(
            page.contains(&told) && page.contains(called),
            "{who}: {page}"
        );
    }
    Ok(())
}
/// A message holds no more addresses than the list it changes.
#[test]
fn a_message_takes_as_many_addresses_as_its_list_can_hold() -> Result<()> {
    let mut c = db::memory()?;
    let (bot, ..) = follow_bot(&c)?;
    let _ = bot.name.set("Predict_Bot".into());
    let many = |n: usize| -> String {
        (0..n)
            .map(|i| format!("0x{:040x}\n", 0xb0b00 + i))
            .collect()
    };
    for (at, (command, most)) in [
        ("/follow", follow::MOST_ITEMS),
        ("/poly", crate::poly::MOST),
        ("/fund", crate::monitor::MOST_FUNDERS),
    ]
    .into_iter()
    .enumerate()
    {
        let id = 10 * at as i64;
        let (reply, _) = dm(&bot, &mut c, id + 1, 7, command)?.unwrap();
        assert!(reply.contains(&format!("一次最多 {most} 个")), "{reply}");
        let text = format!("{command} {}", many(most + 1));
        let (reply, keys) = dm(&bot, &mut c, id + 2, 7, &text)?.unwrap();
        let told = format!("一次最多 {most} 个地址，这次有 {} 个", most + 1);
        assert!(reply.contains(&told), "{reply}");
        assert!(!keys.iter().any(|k| k.starts_with("确认")), "{keys:?}");
        let text = format!("{command} {}", many(most));
        let (reply, keys) = dm(&bot, &mut c, id + 3, 7, &text)?.unwrap();
        assert!(keys[0].starts_with("确认"), "{command}: {reply}");
    }
    Ok(())
}
#[test]
fn a_private_chat_adds_and_removes_funding_wallets_on_their_buttons() -> Result<()> {
    let mut c = db::memory()?;
    let (bot, _, w) = follow_bot(&c)?;
    let _ = bot.name.set("Predict_Bot".into());
    let new = "0x00000000000000000000000000000000000000Fd";
    let lower = new.to_ascii_lowercase();
    let changes = |c: &Connection| -> Result<Vec<String>> {
        let mut q =
            c.prepare("SELECT body FROM alerts WHERE kind='资金钱包已修改' ORDER BY rowid")?;
        let rows = q.query_map([], |r| r.get(0))?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    };
    // The command alone says what a funding wallet is, names those there are, and
    // opens the reply box.
    let (reply, keys) = dm(&bot, &mut c, 1, 7, "/fund")?.unwrap();
    assert!(
        reply.contains("\n回复这条消息，发送要盯的资金钱包地址。\n"),
        "{reply}"
    );
    assert!(
        reply.contains(&format!(
            "\n资金钱包：你添加的 0 个（最多 20 个），内置 {} 个\n",
            w.funding_and_relay.len()
        )),
        "{reply}"
    );
    assert_eq!(keys, ["回复：0x 地址 备注，一行一个"]);
    // A reply to it is checked first. Nothing is saved.
    let (reply, keys) =
        dm_reply(&bot, &mut c, 2, 7, &format!("{new} 金主"), Some(&reply))?.unwrap();
    assert!(
        reply.contains(&format!(
            "\n添加资金钱包前的核对：\n添加：{lower}，备注 金主\n保存后盯 1 个你添加的资金钱包。从保存起"
        )),
        "{reply}"
    );
    assert!(
        reply.ends_with("60 秒内点“确认添加资金钱包 #2”保存，点“取消”放弃。"),
        "{reply}"
    );
    assert_eq!(keys, ["确认添加资金钱包 #2", "取消"]);
    assert!(crate::monitor::funders(&c)?.is_empty());
    // The button of another change saves nothing.
    let (reply, _) = dm(&bot, &mut c, 3, 7, "确认跟单 #2")?.unwrap();
    assert!(reply.contains("没有保存"), "{reply}");
    assert!(crate::monitor::funders(&c)?.is_empty());
    // Checked again, its own button saves it, and the change is alerted with who asked.
    let (_, keys) = dm(&bot, &mut c, 4, 7, &format!("/fund {new} 金主"))?.unwrap();
    let (reply, _) = dm(&bot, &mut c, 5, 7, &keys[0])?.unwrap();
    assert!(
        reply.ends_with("已保存。现在盯 1 个你添加的资金钱包（最多 20 个）。"),
        "{reply}"
    );
    assert_eq!(crate::monitor::funders(&c)?[&lower].name, "金主");
    let alert = changes(&c)?;
    assert_eq!(alert.len(), 1);
    assert!(
        alert[0].contains(&format!(
            "\n来自 Telegram 私信：资金钱包已修改\n添加：{lower}，备注 金主\n现在盯 1 个资金钱包"
        )),
        "{}",
        alert[0]
    );
    let audit: String = c.query_row(
        "SELECT data FROM audit WHERE kind='funders' ORDER BY id DESC LIMIT 1",
        [],
        |r| r.get(0),
    )?;
    let audit: Value = serde_json::from_str(&audit)?;
    assert_eq!(
        (audit["by"].as_str(), audit["user"].as_i64()),
        (Some("telegram"), Some(7))
    );
    // The follow list is as it was: a funding wallet is not followed.
    assert_eq!(follow::has(&c, &lower)?, Some(false));
    // What cannot be one is named with the reason, and has no button to save it.
    let account = &w.accounts[0].address;
    let (reply, keys) = dm(&bot, &mut c, 6, 7, &format!("/fund {account}"))?.unwrap();
    assert!(
        reply.contains("不能添加：") && reply.contains("没有需要保存的改动"),
        "{reply}"
    );
    assert!(!keys.iter().any(|k| k.starts_with("确认")), "{keys:?}");
    // Removing names the wallets there are, checks, and saves on its own button.
    let (reply, keys) = dm(&bot, &mut c, 7, 7, "/unfund")?.unwrap();
    assert!(
        reply.contains("\n回复这条消息，发送要移除的资金钱包地址。\n")
            && reply.contains(&format!("\n{lower} 金主")),
        "{reply}"
    );
    assert_eq!(keys, ["回复：0x 地址，一行一个"]);
    let (reply, keys) = dm(&bot, &mut c, 8, 7, &format!("/unfund {new}"))?.unwrap();
    assert!(
        reply.contains(
            "\n移除资金钱包前的核对：\n移除：金主（0x00000000…）\n保存后盯 0 个你添加的资金钱包。"
        ) && reply.contains("因它而在复核的地址会一并移除"),
        "{reply}"
    );
    assert_eq!(keys, ["确认移除资金钱包 #8", "取消"]);
    let (reply, _) = dm(&bot, &mut c, 9, 7, &keys[0])?.unwrap();
    assert!(
        reply.ends_with("已保存。现在盯 0 个你添加的资金钱包（最多 20 个）。"),
        "{reply}"
    );
    assert!(crate::monitor::funders(&c)?.is_empty());
    assert_eq!(changes(&c)?.len(), 2);
    // Outside a private chat the list cannot be changed.
    let group = json!({"update_id":10,"message":{"message_id":10,"chat":{"id":-100,"type":"supergroup"},
        "from":{"id":7},"text":format!("/fund@Predict_Bot {new}")}});
    let mut shared = bot.clone();
    shared.chats.push(-100);
    shared.install(&c)?;
    assert!(shared.handle(&mut c, &group)?);
    let told: String = c.query_row(
        "SELECT body FROM alerts WHERE kind='机器人状态' ORDER BY rowid DESC LIMIT 1",
        [],
        |r| r.get(0),
    )?;
    assert!(
        told.ends_with("资金钱包只能在和机器人的私信里修改，请私信机器人。"),
        "{told}"
    );
    assert!(crate::monitor::funders(&c)?.is_empty());
    Ok(())
}

/// The check of a funding wallet says whether what it leads to is followed without
/// asking. A button of a check made before that was switched saves nothing.
#[test]
fn a_funding_wallet_checked_before_automatic_following_changed_is_not_saved() -> Result<()> {
    let mut c = db::memory()?;
    let (bot, _, _) = follow_bot(&c)?;
    let new = "0x00000000000000000000000000000000000000Fd";
    let lower = new.to_ascii_lowercase();
    let asks = "\n自动跟单关着：这样发现的新号只提醒，不会自己跟单。\n60 秒内点";
    let follows = "\n自动跟单开着：这样发现的新号核实后会自动加入跟单，因 Gas 关联的先按单笔 5 U。\n60 秒内点";
    let stale = "没有保存：自动跟单的开关刚被改过，核对时说的已经不对，请重新发送";
    for (id, on, told) in [(1, true, asks), (3, false, follows)] {
        let (reply, keys) = dm(&bot, &mut c, id, 7, &format!("/fund {new} 金主"))?.unwrap();
        assert!(reply.contains(told), "{reply}");
        follow::set_auto(&c, on, now())?;
        let (reply, _) = dm(&bot, &mut c, id + 1, 7, &keys[0])?.unwrap();
        assert!(reply.ends_with(stale), "{reply}");
        assert!(crate::monitor::funders(&c)?.is_empty());
    }
    // Checked with the switch as it is, it is saved.
    let (reply, keys) = dm(&bot, &mut c, 5, 7, &format!("/fund {new} 金主"))?.unwrap();
    assert!(reply.contains(asks), "{reply}");
    let (reply, _) = dm(&bot, &mut c, 6, 7, &keys[0])?.unwrap();
    assert!(reply.contains("已保存。现在盯 1 个"), "{reply}");
    assert!(crate::monitor::funders(&c)?.contains_key(&lower));
    // Taking one off the list says nothing of the switch, and is saved whatever that is.
    let (reply, keys) = dm(&bot, &mut c, 7, 7, &format!("/unfund {new}"))?.unwrap();
    assert!(!reply.contains("自动跟单"), "{reply}");
    follow::set_auto(&c, true, now())?;
    let (reply, _) = dm(&bot, &mut c, 8, 7, &keys[0])?.unwrap();
    assert!(reply.contains("已保存。现在盯 0 个"), "{reply}");
    assert!(crate::monitor::funders(&c)?.is_empty());
    Ok(())
}

#[test]
fn watch_unfollow_and_pasted_addresses_in_a_private_chat() -> Result<()> {
    let mut c = db::memory()?;
    let (bot, cfg, w) = follow_bot(&c)?;
    let _ = bot.name.set("Predict_Bot".into());
    let followed = w.signals().into_iter().next().unwrap();
    let other = "0x00000000000000000000000000000000000000cd";
    // A slash command addressed to another bot must never fall through to pasted-address follow.
    assert!(dm(&bot, &mut c, 99, 7, &format!("/unfollow@OtherBot {other}"))?.is_none());
    assert_eq!(follow::has(&c, other)?, Some(false));
    // An address pasted alone asks to follow it.
    let (reply, keys) = dm(&bot, &mut c, 1, 7, other)?.unwrap();
    assert!(
        reply.contains("\n加入跟单前的核对：\n新增并加入跟单："),
        "{reply}"
    );
    assert_eq!(keys, ["确认跟单 #1", "取消"]);
    // Anything else sent in between ends the wait.
    let (reply, _) = dm(&bot, &mut c, 2, 7, "/status")?.unwrap();
    assert!(reply.contains("当前状态"));
    let (reply, _) = dm(&bot, &mut c, 3, 7, &keys[0])?.unwrap();
    assert!(reply.contains("没有保存：要先发送 /follow"), "{reply}");
    assert_eq!(follow::has(&c, other)?, Some(false));
    // Watching only.
    let (reply, keys) = dm(&bot, &mut c, 4, 7, &format!("/watch {other} 观察丙"))?.unwrap();
    assert!(
        reply.contains("\n新增观察：观察丙 ") && reply.contains("只观察的账号不跟单"),
        "{reply}"
    );
    assert_eq!(keys, ["确认只观察 #4", "取消"]);
    // The other change's button does not save this one.
    let (reply, _) = dm(&bot, &mut c, 5, 7, "确认跟单 #4")?.unwrap();
    assert!(reply.contains("没有保存"), "{reply}");
    let (_, watch_keys) = dm(&bot, &mut c, 6, 7, &format!("/watch {other}"))?.unwrap();
    assert_eq!(watch_keys, ["确认只观察 #6", "取消"]);
    let (reply, _) = dm(&bot, &mut c, 7, 7, &watch_keys[0])?.unwrap();
    assert!(reply.contains("已保存"), "{reply}");
    assert_eq!(follow::has(&c, other)?, Some(false));
    assert!(
        crate::monitor::Graph::load(&c, &w)?
            .accounts
            .contains_key(other)
    );
    // Unfollowing what is not followed changes nothing and offers no button.
    let (reply, keys) = dm(&bot, &mut c, 8, 7, &format!("/unfollow {other}"))?.unwrap();
    assert!(
        reply.contains("不在跟单名单里，没有改动：") && reply.ends_with("没有需要保存的改动。"),
        "{reply}"
    );
    assert!(keys.contains(&"复盘".to_owned()));
    // Unfollowing a followed account.
    let (reply, keys) = dm(
        &bot,
        &mut c,
        9,
        7,
        &format!("/unfollow@Predict_Bot {followed}"),
    )?
    .unwrap();
    assert!(
        reply.contains("取消跟单，继续观察：") && reply.contains("已有持仓仍跟随它减仓"),
        "{reply}"
    );
    assert_eq!(keys, ["确认取消跟单 #9", "取消"]);
    dm(&bot, &mut c, 10, 7, &keys[0])?.unwrap();
    assert_eq!(follow::has(&c, &followed)?, Some(false));
    assert_eq!(follow::list(&c, &cfg, &w)?.len(), w.signals().len() - 1);
    // Cancel drops a checked change.
    let (_, follow_keys) = dm(&bot, &mut c, 11, 7, &format!("/follow {followed}"))?.unwrap();
    let (reply, _) = dm(&bot, &mut c, 12, 7, "取消")?.unwrap();
    assert!(reply.contains("已取消"));
    let (reply, _) = dm(&bot, &mut c, 13, 7, &follow_keys[0])?.unwrap();
    assert!(reply.contains("没有保存"));
    assert_eq!(follow::has(&c, &followed)?, Some(false));
    Ok(())
}

#[test]
fn a_reply_to_the_prompt_is_the_change_it_asked_for() -> Result<()> {
    let mut c = db::memory()?;
    let (bot, cfg, w) = follow_bot(&c)?;
    let new = "0x00000000000000000000000000000000000000ab";
    let other = "0x00000000000000000000000000000000000000cd";
    let followed = w.signals().into_iter().next().unwrap();
    let before = follow::list(&c, &cfg, &w)?.len();
    // The button opens the reply box under a prompt for addresses to follow.
    let (prompt, keys) = dm(&bot, &mut c, 1, 7, "添加跟单")?.unwrap();
    assert!(
        prompt.contains("发送后先核对，再点“确认跟单”才保存。"),
        "{prompt}"
    );
    assert_eq!(keys, ["回复：0x 地址 备注，一行一个"]);
    // A reply with an address and a name is /follow with them.
    let (reply, keys) =
        dm_reply(&bot, &mut c, 2, 7, &format!("{new} 鲸鱼丁"), Some(&prompt))?.unwrap();
    assert!(
        reply.contains("\n加入跟单前的核对：\n新增并加入跟单：鲸鱼丁 "),
        "{reply}"
    );
    assert_eq!(keys, ["确认跟单 #2", "取消"]);
    let (reply, _) = dm(&bot, &mut c, 3, 7, &keys[0])?.unwrap();
    assert!(reply.contains("已保存"), "{reply}");
    assert_eq!(follow::has(&c, new)?, Some(true));
    // A reply that holds no address says so and saves nothing.
    let (reply, keys) = dm_reply(&bot, &mut c, 4, 7, "鲸鱼戊", Some(&prompt))?.unwrap();
    assert!(
        reply.contains("不是完整的地址，已跳过：鲸鱼戊") && reply.ends_with("没有需要保存的改动。"),
        "{reply}"
    );
    assert!(keys.contains(&"添加跟单".to_owned()));
    // Buttons keep their meaning while the reply box is open.
    let (reply, _) = dm_reply(&bot, &mut c, 5, 7, "状态", Some(&prompt))?.unwrap();
    assert!(reply.contains("当前状态"), "{reply}");
    // /watch alone asks for addresses to watch, and a reply to it watches.
    let (watch, keys) = dm(&bot, &mut c, 6, 7, "/watch")?.unwrap();
    assert!(watch.contains("只观察的账号不跟单"), "{watch}");
    assert_eq!(keys, ["回复：0x 地址 备注，一行一个"]);
    let (reply, keys) = dm_reply(&bot, &mut c, 7, 7, other, Some(&watch))?.unwrap();
    assert!(reply.contains("\n新增观察："), "{reply}");
    assert_eq!(keys, ["确认只观察 #7", "取消"]);
    // /unfollow alone lists the accounts to pick from.
    let (leave, keys) = dm(&bot, &mut c, 8, 7, "/unfollow")?.unwrap();
    assert!(
        leave.contains(&format!("\n现在跟单 {} 个账号：\n", before + 1))
            && leave.contains(&format!("\n鲸鱼丁 {new}")),
        "{leave}"
    );
    assert_eq!(keys, ["回复：0x 地址，一行一个"]);
    let (reply, keys) = dm_reply(&bot, &mut c, 9, 7, &followed, Some(&leave))?.unwrap();
    assert!(reply.contains("取消跟单，继续观察："), "{reply}");
    assert_eq!(keys, ["确认取消跟单 #9", "取消"]);
    dm(&bot, &mut c, 10, 7, &keys[0])?.unwrap();
    assert_eq!(follow::has(&c, &followed)?, Some(false));
    // A reply to another message of the bot is an address pasted alone: it follows.
    let (reply, _) = dm_reply(&bot, &mut c, 11, 7, other, Some("当前状态\n暂停开仓：否"))?.unwrap();
    assert!(reply.contains("加入跟单前的核对"), "{reply}");
    // Once the bot knows its name, a prompt quoted by another bot is not its own.
    bot.name.set("Predict_Bot".into()).unwrap();
    let mut update = json!({"update_id":12,"message":{"message_id":12,"chat":{"id":7,"type":"private"},"from":{"id":7},"text":"鲸鱼己",
        "reply_to_message":{"message_id":11,"from":{"id":2,"is_bot":true,"username":"Other_Bot"},"text":watch}}});
    assert!(!bot.handle(&mut c, &update)?);
    update["update_id"] = json!(13);
    update["message"]["message_id"] = json!(13);
    update["message"]["reply_to_message"]["from"]["username"] = json!("predict_bot");
    assert!(bot.handle(&mut c, &update)?);
    Ok(())
}

#[test]
fn the_follow_list_changes_only_where_it_should() -> Result<()> {
    let mut c = db::memory()?;
    let (bot, cfg, w) = follow_bot(&c)?;
    let other = "0x00000000000000000000000000000000000000ef";
    // In the group: a command is refused, a pasted address is talk.
    let (reply, _) = tap(&bot, &mut c, 1, 7, &format!("/follow {other}"))?.unwrap();
    assert!(
        reply.ends_with("跟单名单只能在和机器人的私信里修改，请私信机器人。"),
        "{reply}"
    );
    assert!(tap(&bot, &mut c, 2, 7, other)?.is_none());
    // Nor does the group get a reply box, and a reply there is talk too.
    for (id, text) in [(31, "/follow"), (32, "添加跟单")] {
        let (reply, keys) = tap(&bot, &mut c, id, 7, text)?.unwrap();
        assert!(reply.ends_with("请私信机器人。"), "{reply}");
        assert!(keys.contains(&"添加跟单".to_owned()));
    }
    let replied = json!({"update_id":33,"message":{"message_id":33,"chat":{"id":42,"type":"group"},"from":{"id":7},"text":other,
        "reply_to_message":{"message_id":30,"from":{"id":1,"is_bot":true,"username":"Predict_Bot"},"text":Mode::Follow.prompt()}}});
    assert!(!bot.handle(&mut c, &replied)?);
    // A person not on the list, even in their own private chat.
    let update = json!({"update_id":3,"message":{"message_id":3,"chat":{"id":9,"type":"private"},"from":{"id":9},"text":format!("/follow {other}")}});
    assert!(!bot.handle(&mut c, &update)?);
    // Neither an own wallet nor a malformed address is saved.
    db::put(
        &c,
        "executor",
        &"0x00000000000000000000000000000000000000aa",
    )?;
    let (reply, keys) = dm(
        &bot,
        &mut c,
        4,
        7,
        "/follow 0x00000000000000000000000000000000000000AA",
    )?
    .unwrap();
    assert!(
        reply.contains(
            "不能加入：0x00000000000000000000000000000000000000aa，这是本机器人自己的钱包"
        ),
        "{reply}"
    );
    assert!(!keys.iter().any(|k| k.starts_with("确认跟单")));
    let (reply, _) = dm(&bot, &mut c, 5, 7, &format!("/follow 0x12345 {other}"))?.unwrap();
    assert!(reply.contains("不是完整的地址，已跳过：0x12345"), "{reply}");
    // A wait older than a minute is over.
    let (_, expired_keys) = dm(&bot, &mut c, 6, 7, &format!("/follow {other}"))?.unwrap();
    let key = format!("{}:confirm:7:7", bot.scope);
    let (tag, at) = db::get::<(String, i64)>(&c, &key)?.unwrap();
    db::put(&c, &key, &(tag, at - CONFIRM_MS - 1))?;
    let (reply, _) = dm(&bot, &mut c, 7, 7, &expired_keys[0])?.unwrap();
    assert!(reply.contains("没有保存"), "{reply}");
    assert_eq!(follow::has(&c, other)?, Some(false));
    // Live, the check says real money is at stake.
    db::put(&c, "live", &true)?;
    let (reply, _) = dm(&bot, &mut c, 8, 7, &format!("/follow {other}"))?.unwrap();
    assert!(
        reply.contains("满足跟单条件时用执行钱包的真钱下单"),
        "{reply}"
    );
    // More than one request's worth.
    let many = (0..51)
        .map(|n| format!("0x{n:040x}"))
        .collect::<Vec<_>>()
        .join("\n");
    let (reply, _) = dm(&bot, &mut c, 9, 7, &format!("/follow {many}"))?.unwrap();
    assert!(
        reply.ends_with("一次最多 50 个地址，这次有 51 个，请分几次发送。没有保存任何改动。"),
        "{reply}"
    );
    // A one-off command process cannot change it.
    let one_off = test_bot()?;
    let mut d = db::memory()?;
    follow::adopt(&d, &cfg, &w, &follow::configured(&cfg, &w, false), now())?;
    let mut one_off = one_off;
    one_off.chats.push(7);
    one_off.install(&d)?;
    let (reply, _) = dm(&one_off, &mut d, 1, 7, &format!("/follow {other}"))?.unwrap();
    assert!(
        reply.ends_with("加入跟单只能由常驻进程处理，请在运行机器人的服务器上操作。"),
        "{reply}"
    );
    Ok(())
}

#[test]
fn the_real_pages_fit_one_message() -> Result<()> {
    let mut c = db::memory()?;
    let cfg = Config::load("config.json")?;
    let w = crate::config::Watchlist::load("watchlist.json")?;
    let (cfg_p, w_p) = (cfg.clone(), w.clone());
    let pages: Pages = Arc::new(move |c: &Connection, page: Page| match page {
        Page::Check => crate::check::text(c, &cfg_p, &w_p, now()),
        Page::Decisions => crate::check::decisions(c, &cfg_p, &w_p, now()),
        Page::Orders => crate::check::orders(c, &cfg_p, &w_p, now()),
        Page::Review => crate::review::page(c, &cfg_p, &w_p, now()),
        Page::Missed => crate::review::missed_page(c, &cfg_p, &w_p, "", now()),
        Page::Rank => crate::review::rank_page(c, &w_p, now()),
        Page::Quality => crate::review::quality_page(c, &cfg_p, &w_p, now()),
        Page::List => crate::follow::text(c, &cfg_p, &w_p),
    });
    let bot = test_bot()?.with_settings(cfg, w).with_pages(pages);
    bot.install(&c)?;
    let (reply, _) = tap(&bot, &mut c, 1, 7, "/check")?.unwrap();
    assert!(reply.contains("\n全面检查\n结论："), "{reply}");
    assert!(
        reply.contains("\n【运行】\n") && reply.contains("\n【提醒】"),
        "{reply}"
    );
    assert!(fit(&reply) == reply);
    let (reply, _) = tap(&bot, &mut c, 2, 7, "/decisions")?.unwrap();
    assert!(reply.contains("\n最近决策（新的在上）\n"), "{reply}");
    let (reply, _) = tap(&bot, &mut c, 3, 7, "/orders")?.unwrap();
    assert!(reply.contains("\n订单持仓\n策略现金 "), "{reply}");
    // Before the first start of this version, the list is the configured one.
    let (reply, _) = tap(&bot, &mut c, 4, 7, "/list")?.unwrap();
    assert!(
        reply.contains("\n跟单名单：12 个账号，模拟跟单\n"),
        "{reply}"
    );
    assert!(reply.contains("新关联账号自动跟单：已关闭") && reply.contains("/follow 地址 备注"));
    assert!(fit(&reply) == reply);
    let (reply, _) = tap(&bot, &mut c, 5, 7, "/review")?.unwrap();
    assert!(reply.contains("\n复盘 · 今天 "), "{reply}");
    assert!(reply.contains("\n【现在】开仓正常\n"), "{reply}");
    assert!(reply.contains("【今天】还没有下单的场次") && reply.contains("【昨天】没有下单的场次"));
    assert!(fit(&reply) == reply);
    let (reply, _) = tap(&bot, &mut c, 6, 7, "/rank")?.unwrap();
    assert!(reply.contains("\n钱包表现排行"), "{reply}");
    assert!(fit(&reply) == reply);
    let (reply, _) = tap(&bot, &mut c, 7, 7, "/wallet")?.unwrap();
    assert!(reply.contains("用法：/wallet"), "{reply}");
    let (reply, _) = tap(&bot, &mut c, 8, 7, "未跟排查")?.unwrap();
    assert!(reply.contains("\n未跟排查 · 今天 "), "{reply}");
    assert!(fit(&reply) == reply);
    let (reply, _) = tap(&bot, &mut c, 9, 7, "/missed 昨天")?.unwrap();
    assert!(reply.contains("\n未跟排查 · 20"), "{reply}");
    let (reply, _) = tap(&bot, &mut c, 12, 7, "/shares")?.unwrap();
    assert!(reply.contains("\n份额核对 · 今天 "), "{reply}");
    assert!(
        reply.contains("\n这一天没有看到名单里的账号买入。\n"),
        "{reply}"
    );
    assert!(fit(&reply) == reply);
    let (reply, _) = tap(&bot, &mut c, 13, 7, "/shares 昨天")?.unwrap();
    assert!(reply.contains("\n份额核对 · 20"), "{reply}");
    let (reply, _) = tap(&bot, &mut c, 14, 7, "/shares x")?.unwrap();
    assert!(reply.contains("\n用法：/shares"), "{reply}");
    let (reply, _) = tap(&bot, &mut c, 10, 7, "/review 昨天")?.unwrap();
    assert!(reply.contains("\n复盘 · 20"), "{reply}");
    let (reply, _) = tap(&bot, &mut c, 11, 7, "/quality")?.unwrap();
    assert!(reply.contains("\n跟单质量与盈亏归因\n"), "{reply}");
    assert!(fit(&reply) == reply);
    Ok(())
}

#[test]
fn routine_alerts_arrive_without_a_sound() {
    let head = |kind: &str| format!("【实盘 · {kind}】2026-12-16 22:31:34 北京时间\n");
    for (kind, body, silent) in [
        ("跳过", "0xabc 未首次跨线", true),
        ("未买上", "0xabc 未买上：盘口深度不够", true),
        ("首笔观察", "0xabc 首次成交", true),
        ("模拟跟单", "模拟成交 5 份", true),
        (
            "未卖出",
            "还有 0.01 份没卖出。只剩零头，不用处理，没有因此暂停开仓",
            true,
        ),
        (
            "未卖出",
            "还有 5 份没卖出。目标只是减仓，没有暂停开仓",
            false,
        ),
        ("数据源状态", "BSC RPC 已恢复，中断 1 分 15 秒", true),
        ("数据源状态", "BSC RPC 已恢复", true),
        ("数据源状态", "BSC RPC 不可用，等待退避重试", false),
        ("数据源状态", "BSC WS 反复中断，1 分钟内 4 次", false),
        ("每日巡检", "全面检查\n结论：正常，没有需要处理的问题", true),
        ("每日巡检", "全面检查\n结论：有 2 项需要注意", false),
        ("实盘意图", "实盘下单 5 U", false),
        ("紧急停止", "已冻结全部自动动作", false),
        ("暂停新开仓", "卖出信号过期", false),
        // The bot buys again by itself: that is told as loudly as the pause was.
        (
            db::LIFTED,
            "市场 1 · 跟随 0xabc… · 买涨\n这笔订单之前结果不明，现在已确认：全部成交\n没有别的暂停原因，已自动恢复开仓",
            false,
        ),
        // Opening stands still for a reason nobody chose: it rings.
        (
            "开仓仍在暂停",
            "开仓从 21:02 起暂停，已经 1 小时 30 分钟。\n原因：退出没有全部成交\n刚才这笔买入没跟：0xabc… 买涨，市场 1。",
            false,
        ),
        // A person asked for this pause and knows.
        (
            "开仓仍在暂停",
            "开仓从 21:02 起暂停，已经 1 小时 30 分钟。\n原因：手动暂停\n刚才这笔买入没跟：0xabc… 买涨，市场 1。",
            true,
        ),
        ("市场已冻结", "持仓核对不一致", false),
        ("新关联账号", "0xabc", false),
        ("余额超线", "充值超过 1000 U", false),
        ("机器人状态", "当前状态", false),
        ("提醒测试", "测试", false),
    ] {
        assert_eq!(quiet(kind, &(head(kind) + body)), silent, "{kind} {body}");
    }
    // Only what follows the header counts.
    assert!(!quiet("数据源状态", "BSC RPC 已恢复"));
    // A round's review rings for real money only.
    let review = "市场 1，胜方涨\n本期盈亏 +4.6 U，赢";
    let kind = crate::orders::REVIEW;
    assert!(!quiet(kind, &(head(kind) + review)));
    assert!(quiet(
        kind,
        &format!("【模拟 · {kind}】2026-12-16 22:31:34 北京时间\n{review}")
    ));
    // So does the reminder of a pause.
    let kind = crate::check::STILL_PAUSED;
    assert_eq!(kind, "开仓仍在暂停");
    let paused = "开仓暂停中。\n原因：退出没有全部成交";
    assert!(!quiet(kind, &(head(kind) + paused)));
    assert!(quiet(
        kind,
        &format!("【模拟 · {kind}】2026-12-16 22:31:34 北京时间\n{paused}")
    ));
}

#[tokio::test]
async fn quiet_alerts_are_sent_with_notifications_off() -> Result<()> {
    let mut c = db::memory()?;
    let mut bot = test_bot()?;
    bot.chats = vec![42];
    let ok = (200, json!({"ok":true,"result":{"message_id":1}}));
    let (base, task) = server(vec![ok.clone(), ok]).await?;
    bot.base = base;
    bot.install(&c)?;
    db::emit(&c, "a", "跳过", 0, "0xabc 未首次跨线")?;
    db::emit(&c, "b", "数据源状态", 1, "BSC RPC 不可用，等待退避重试")?;
    while bot.deliver(&mut c).await? {}
    let sent = task.await?;
    let quiet: Vec<_> = sent
        .iter()
        .map(|m| {
            (
                m["text"].as_str().unwrap().contains("跳过"),
                m.get("disable_notification").cloned(),
            )
        })
        .collect();
    assert_eq!(quiet.len(), 2);
    assert!(quiet.contains(&(true, Some(json!(true)))));
    assert!(quiet.contains(&(false, None)));
    Ok(())
}

#[test]
fn whole_addresses_are_marked_to_copy_with_one_tap() {
    let a = "0x00000000000000000000000000000000000000Ab";
    let b = "0x00000000000000000000000000000000000000cd";
    let at = |marks: Vec<Value>| -> Vec<u64> {
        marks
            .iter()
            .inspect(|m| assert_eq!((&m["type"], &m["length"]), (&json!("code"), &json!(42))))
            .map(|m| m["offset"].as_u64().unwrap())
            .collect()
    };
    // Chinese counts one unit a character, an emoji two.
    assert_eq!(at(codes(&format!("钱包 {a} 和 {b}"))), [3, 48]);
    assert_eq!(at(codes(&format!("🐳{a}\n{b}。"))), [2, 45]);
    assert_eq!(at(codes(&format!("{a}，鲸鱼"))), [0]);
    // Not a transaction hash, nor part of a longer word, nor a short one.
    let hash = format!("0x{}", "ab".repeat(32));
    let short = &a[..41];
    for text in [
        hash.as_str(),
        &format!("x{a}"),
        &format!("{a}9"),
        &format!("{a}_"),
        short,
        "0x",
        "",
    ] {
        assert!(codes(text).is_empty(), "{text}");
    }
    // An address in a link stays plain. A mark there would cut the link short.
    let link = crate::units::predict_portfolio_url(a).unwrap();
    assert!(link.starts_with("https://predict.fun/zh-cn/portfolio/"));
    assert!(codes(&link).is_empty());
    assert!(codes(&format!("资料页：{link}")).is_empty());
    assert_eq!(
        at(codes(&format!("{a}\n{link}\n{b}"))),
        [0, (43 + link.len() + 1) as u64]
    );
    // Telegram takes at most 100 marks.
    let many = (0..150).map(|n| format!("0x{n:040x}")).collect::<Vec<_>>();
    let marks = codes(&many.join("\n"));
    assert_eq!(marks.len(), MOST_CODES);
    assert_eq!(marks[99]["offset"], 99 * 43);
}
#[tokio::test]
async fn a_message_whose_marks_are_refused_goes_again_without_them() -> Result<()> {
    let mut c = db::memory()?;
    let mut bot = test_bot()?;
    bot.chats = vec![42];
    let refused = (
        400,
        json!({"ok":false,"error_code":400,"description":"Bad Request: can't parse entities"}),
    );
    let ok = (200, json!({"ok":true,"result":{"message_id":1}}));
    let (base, task) = server(vec![ok.clone(), refused, ok]).await?;
    bot.base = base;
    bot.install(&c)?;
    let a = "0x00000000000000000000000000000000000000ab";
    db::emit(&c, "plain", "余额超线", 0, "充值超过 1000 U")?;
    db::emit(&c, "marked", "新关联账号", 1, &format!("新号 {a}"))?;
    while bot.deliver(&mut c).await? {}
    // The stand-in waits for all three requests.
    let sent = tokio::time::timeout(Duration::from_secs(5), task).await??;
    // A message without an address carries no marks.
    assert!(sent[0].get("entities").is_none());
    let offset = format!(
        "【模拟 · 新关联账号】{} 北京时间\n新号 ",
        crate::units::bjt(1)
    )
    .encode_utf16()
    .count();
    assert_eq!(
        sent[1]["entities"],
        json!([{"type":"code","offset":offset,"length":42}])
    );
    assert_eq!(sent[2]["text"], sent[1]["text"]);
    assert!(sent[2].get("entities").is_none());
    let states: Vec<String> = c
        .prepare("SELECT state FROM delivery ORDER BY alert")?
        .query_map([], |r| r.get(0))?
        .collect::<rusqlite::Result<_>>()?;
    assert_eq!(states, ["sent", "sent"]);
    Ok(())
}
#[test]
fn long_messages_are_cut_at_telegram_units_and_say_so() {
    let units = |s: &str| s.encode_utf16().count();
    // A message that fits is left whole, up to the last unit.
    assert_eq!(fit(&"中".repeat(4000)), "中".repeat(4000));
    assert_eq!(fit(""), "");
    let room = MESSAGE_UNITS - units(CUT);
    // Chinese counts one unit, an emoji two, and a cut never splits a character.
    for (text, kept) in [
        ("中".repeat(4001), "中".repeat(room)),
        ("😀".repeat(2001), "😀".repeat(room / 2)),
        (format!("{}😀", "a".repeat(3999)), "a".repeat(room)),
        // An emoji that would straddle the end is left out whole.
        (
            format!("{}😀{}", "a".repeat(room - 1), "b".repeat(100)),
            "a".repeat(room - 1),
        ),
    ] {
        let cut = fit(&text);
        assert_eq!(cut, format!("{kept}{CUT}"));
        assert!(units(&cut) <= MESSAGE_UNITS);
    }
    assert!(CUT.contains("已截断"));
}

#[test]
fn batch_follow_refuses_when_confirmation_text_would_be_truncated() -> Result<()> {
    let mut c = db::memory()?;
    let (bot, cfg, w) = follow_bot(&c)?;
    let before = follow::list(&c, &cfg, &w)?.len();
    // 50 addresses each with a 32-character note exceeds Telegram's 4000-unit message limit.
    let note = "备".repeat(32);
    let batch = (1..=50_u32)
        .map(|n| format!("0x{n:040x} {note}"))
        .collect::<Vec<_>>()
        .join("\n");
    let (reply, keys) = dm(&bot, &mut c, 1, 7, &format!("/follow {batch}"))?.unwrap();
    assert!(
        reply.contains("超过 Telegram 单条消息上限") && reply.contains("没有保存任何改动"),
        "{reply}"
    );
    // Must not enter confirmation state or offer a confirm button.
    assert!(!keys.iter().any(|k| k.starts_with("确认跟单")));
    let waiting = format!("{}:confirm:7:7", bot.scope);
    assert!(db::get::<(String, i64)>(&c, &waiting)?.is_none());
    assert_eq!(follow::list(&c, &cfg, &w)?.len(), before);
    Ok(())
}

#[test]
fn follow_confirmation_buttons_cannot_cross_confirm_or_overwrite_concurrent_edits() -> Result<()> {
    let mut c = db::memory()?;
    let (bot, cfg, w) = follow_bot(&c)?;
    let a = "0x00000000000000000000000000000000000000a1";
    let b = "0x00000000000000000000000000000000000000b2";
    // User submits request A (msg #2), then before confirming submits request B (msg #3).
    let (_, keys_a) = dm(&bot, &mut c, 2, 7, &format!("/follow {a}"))?.unwrap();
    assert_eq!(keys_a, ["确认跟单 #2", "取消"]);
    let (_, keys_b) = dm(&bot, &mut c, 3, 7, &format!("/follow {b}"))?.unwrap();
    assert_eq!(keys_b, ["确认跟单 #3", "取消"]);
    // Tapping A's stale button must NOT confirm B!
    let (reply, _) = dm(&bot, &mut c, 4, 7, &keys_a[0])?.unwrap();
    assert!(reply.contains("没有保存"), "{reply}");
    assert_eq!(follow::has(&c, a)?, Some(false));
    assert_eq!(follow::has(&c, b)?, Some(false));

    // Bare "确认跟单" without the unique request code also refuses.
    let (_, keys_b2) = dm(&bot, &mut c, 5, 7, &format!("/follow {b}"))?.unwrap();
    assert_eq!(keys_b2, ["确认跟单 #5", "取消"]);
    let (reply, _) = dm(&bot, &mut c, 6, 7, "确认跟单")?.unwrap();
    assert!(reply.contains("没有保存"), "{reply}");
    assert_eq!(follow::has(&c, b)?, Some(false));

    // Concurrent edit via web console between Telegram check and confirm is refused.
    let (_, keys_c) = dm(&bot, &mut c, 7, 7, &format!("/follow {a}"))?.unwrap();
    let existing = w.signals().into_iter().next().unwrap();
    follow::change(
        &c,
        &cfg,
        &w,
        &[Item {
            address: existing.clone(),
            follow: false,
            name: String::new(),
        }],
        By::Web,
        now(),
    )?;
    let (reply, _) = dm(&bot, &mut c, 8, 7, &keys_c[0])?.unwrap();
    assert!(
        reply.contains("没有保存：") && reply.contains("其他窗口或设备修改"),
        "{reply}"
    );
    assert_eq!(follow::has(&c, a)?, Some(false));
    assert_eq!(follow::has(&c, &existing)?, Some(false));

    // Fresh check + matching unique button succeeds cleanly.
    let (_, keys_ok) = dm(&bot, &mut c, 9, 7, &format!("/follow {b}"))?.unwrap();
    let (reply, _) = dm(&bot, &mut c, 10, 7, &keys_ok[0])?.unwrap();
    assert!(reply.contains("已保存"), "{reply}");
    assert_eq!(follow::has(&c, b)?, Some(true));
    Ok(())
}

#[tokio::test]
async fn long_read_only_messages_are_split_into_complete_pages() -> Result<()> {
    let mut c = db::memory()?;
    let mut bot = test_bot()?;
    bot.chats = vec![42];
    // Build a long `/list`-style reply (90 addresses * ~55 chars > 4000 UTF-16 units).
    let lines = (1..=90_u32)
        .map(|n| format!("用户{n:02} 0x{n:040x} · 最近投注 08:15"))
        .collect::<Vec<_>>()
        .join("\n");
    let pages = split_pages(&lines);
    assert_eq!(pages.len(), 2);
    assert!(
        pages
            .iter()
            .all(|p| p.encode_utf16().count() <= MESSAGE_UNITS)
    );
    assert!(pages[0].ends_with("\n（第 1/2 页）"));
    assert!(pages[1].ends_with("\n（第 2/2 页）"));
    // Every single line from 01 to 90 survives across the pages.
    let combined = pages.join("\n");
    for n in 1..=90_u32 {
        assert!(combined.contains(&format!("0x{n:040x}")), "missing {n}");
    }

    // Sending via bot.send delivers both pages and attaches the keyboard only to the last page.
    let ok = (200, json!({"ok":true,"result":{"message_id":1}}));
    let (base, task) = server(vec![ok.clone(), ok]).await?;
    bot.base = base;
    bot.install(&c)?;
    let alert_id = format!("{}:42:10", bot.scope);
    db::emit(&c, &alert_id, "机器人状态", 0, &lines)?;
    assert!(bot.deliver(&mut c).await?);
    let sent = task.await?;
    assert_eq!(sent.len(), 2);
    assert!(sent[0].get("reply_markup").is_none());
    assert!(sent[1].get("reply_markup").is_some());
    assert!(sent[0]["text"].as_str().unwrap().contains("（第 1/2 页）"));
    assert!(sent[1]["text"].as_str().unwrap().contains("（第 2/2 页）"));
    Ok(())
}

#[test]
fn wallet_command_returns_single_wallet_details() -> Result<()> {
    let mut c = db::memory()?;
    let (bot, _cfg, w) = follow_bot(&c)?;
    let leader = w.signals().into_iter().next().unwrap();
    let (reply, _) = dm(&bot, &mut c, 1, 7, &format!("/wallet {}", &leader[..10]))?.unwrap();
    assert!(
        reply.contains("钱包详情：") && reply.contains(&leader) && reply.contains("【战绩】"),
        "{reply}"
    );
    let (usage, _) = dm(&bot, &mut c, 2, 7, "/wallet")?.unwrap();
    assert!(usage.contains("用法：/wallet"), "{usage}");
    Ok(())
}

#[tokio::test]
async fn paginated_unfollow_prompt_never_reverses_to_follow() -> Result<()> {
    let mut c = db::memory()?;
    let (mut bot, cfg, w) = follow_bot(&c)?;
    bot.chats = vec![7];
    bot.install(&c)?;
    // Populate 95 followed accounts so `/unfollow` overflows a single Telegram message.
    let mut g = crate::monitor::Graph::load(&c, &w)?;
    let mut followed = follow::list(&c, &cfg, &w)?;
    let mut added = vec![];
    for n in 1..=85_u32 {
        let a = format!("0x{n:040x}");
        g.accounts.insert(
            a.clone(),
            crate::config::Account {
                address: a.clone(),
                group: "manual".into(),
                name: format!("账号{n:02}"),
                paper_signal: false,
            },
        );
        followed.insert(a.clone());
        added.push(a);
    }
    g.save(&c)?;
    db::put(&c, follow::IN_FORCE, &followed)?;

    let (prompt_body, _) = dm(&bot, &mut c, 1, 7, "/unfollow")?.unwrap();
    assert!(
        prompt_body.encode_utf16().count() > MESSAGE_UNITS,
        "95 accounts should exceed one Telegram message"
    );
    // Deliver the paginated `/unfollow` prompt through the mock Telegram API.
    let expected_pages = split_pages(&prompt_body).len() + 1; // list pages + dedicated prompt page
    let replies: Vec<_> = (101..101 + expected_pages as i64)
        .map(|id| (200, json!({"ok": true, "result": {"message_id": id}})))
        .collect();
    let (base, task) = server(replies).await?;
    bot.base = base;
    assert!(bot.deliver(&mut c).await?);
    let sent = task.await?;
    assert_eq!(sent.len(), expected_pages);
    // Final message carries force_reply AND the unfollow prompt text.
    let last_msg = sent.last().unwrap();
    assert_eq!(last_msg["reply_markup"]["force_reply"], true);
    assert!(
        last_msg["text"]
            .as_str()
            .unwrap()
            .contains(Mode::Unfollow.prompt())
    );
    let middle_page_id = 102_i64;
    let final_prompt_id = 100 + expected_pages as i64;
    let middle_text = sent[1]["text"].as_str().unwrap();
    assert!(
        !middle_text.contains(Mode::Unfollow.prompt()),
        "page 2 holds only addresses, testing message_id fallback"
    );

    // 1. Replying to the dedicated final prompt with a followed address -> unfollow confirm!
    let target = &added[0];
    let u1 = json!({
        "update_id": 2,
        "message": {
            "message_id": 2,
            "chat": {"id": 7, "type": "private"},
            "from": {"id": 7},
            "text": target,
            "reply_to_message": {
                "message_id": final_prompt_id,
                "from": {"id": 1, "is_bot": true, "username": "Predict_Bot"},
                "text": last_msg["text"].as_str().unwrap()
            }
        }
    });
    assert!(bot.handle(&mut c, &u1)?);
    let body1: String = c.query_row(
        "SELECT body FROM alerts WHERE id LIKE ?1",
        [format!("{}:7:2:%", bot.scope)],
        |r| r.get(0),
    )?;
    assert!(
        body1.contains("取消跟单前的核对：") && body1.contains("确认取消跟单 #2"),
        "{body1}"
    );

    // 2. Replying to page 2 (which has NO prompt text!) with an unknown address STILL stays
    // in Mode::Unfollow (never reverses to "确认跟单"!).
    let stranger = "0x0000000000000000000000000000000000009999";
    let u2 = json!({
        "update_id": 3,
        "message": {
            "message_id": 3,
            "chat": {"id": 7, "type": "private"},
            "from": {"id": 7},
            "text": stranger,
            "reply_to_message": {
                "message_id": middle_page_id,
                "from": {"id": 1, "is_bot": true, "username": "Predict_Bot"},
                "text": middle_text
            }
        }
    });
    assert!(bot.handle(&mut c, &u2)?);
    let body2: String = c.query_row(
        "SELECT body FROM alerts WHERE id=?1 OR id LIKE ?2",
        params![format!("{}:7:3", bot.scope), format!("{}:7:3:%", bot.scope)],
        |r| r.get(0),
    )?;
    assert!(
        body2.contains("不在跟单名单里，没有改动") && !body2.contains("确认跟单"),
        "{body2}"
    );
    Ok(())
}

#[test]
fn missed_and_dated_review_commands_diagnose_problems() -> Result<()> {
    let mut c = db::memory()?;
    let (bot, cfg, w) = follow_bot(&c)?;
    let leader = w.signals().into_iter().next().unwrap();
    // Never before the last midnight in Beijing: the pages are about today.
    let t = now();
    let midnight = t - (t + 28_800_000) % 86_400_000;
    let ago = |ms: i64| (t - ms).max(midnight);
    // Record a freeze alert (db::lock_with format) + a frozen BUY skip + a passive BUY skip today.
    db::emit(
        &c,
        "freeze:9901",
        "市场已冻结",
        ago(60_000),
        "市场 9901\n链上份额与目标成交账本不符，需先核对",
    )?;
    c.execute(
        "INSERT INTO decisions VALUES('tg-miss-1','9901',?,'BUY','U',?,?,?,0,'冻结',40,NULL,NULL,NULL)",
        params![leader, ago(30_200), ago(30_000), ago(30_000)],
    )?;
    c.execute(
        "INSERT INTO decisions VALUES('tg-miss-2','9901',?,'BUY','U',?,?,?,0,'被动买入',40,NULL,NULL,NULL)",
        params![leader, ago(20_200), ago(20_000), ago(20_000)],
    )?;
    let (cfg_p, w_p) = (cfg.clone(), w.clone());
    let bot = bot.with_pages(Arc::new(move |c: &Connection, page: Page| match page {
        Page::Review => crate::review::page(c, &cfg_p, &w_p, now()),
        Page::Missed => crate::review::missed_page(c, &cfg_p, &w_p, "", now()),
        _ => Ok(String::new()),
    }));
    let (rev, _) = dm(&bot, &mut c, 1, 7, "/review")?.unwrap();
    assert!(
        rev.contains("【问题速览】")
            && rev.contains("未买上 1 处")
            && rev.contains("市场已冻结：链上份额与目标成交账本不符，需先核对"),
        "{rev}"
    );
    let (missed, _) = dm(&bot, &mut c, 2, 7, "未跟排查")?.unwrap();
    assert!(
        missed.contains("未跟排查 · 今天 ")
            && missed.contains("市场已冻结：链上份额与目标成交账本不符，需先核对"),
        "{missed}"
    );
    let (missed_w, _) = dm(&bot, &mut c, 3, 7, &format!("/missed {}", &leader[..10]))?.unwrap();
    assert!(
        missed_w.contains(&leader) && missed_w.contains("挂单被吃（只跟主动买） 1 笔"),
        "{missed_w}"
    );
    let (rev_y, _) = dm(&bot, &mut c, 4, 7, "/review 昨天")?.unwrap();
    assert!(rev_y.contains("复盘 · 20"), "{rev_y}");
    let (rev_bad, _) = dm(&bot, &mut c, 5, 7, "/review 明天")?.unwrap();
    assert!(rev_bad.contains("用法：/review"), "{rev_bad}");
    Ok(())
}

#[test]
fn telegram_shows_the_total_loss_limit_and_its_changes_keep_the_count() -> Result<()> {
    let mut c = db::memory()?;
    let (mut bot, cfg, _) = follow_bot(&c)?;
    risk::adopt(&c, &cfg, now())?;
    bot.chats.push(42);
    bot.install(&c)?;
    for (id, page) in [(1, "/settings"), (2, "/status")] {
        let (off, _) = dm(&bot, &mut c, id, 7, page)?.unwrap();
        assert!(!off.contains("累计亏损"), "{off}");
    }
    let base = Risk::load(&c, &cfg)?;
    let new = Risk {
        total_loss: "200".parse()?,
        ..base.clone()
    };
    risk::change(&c, &cfg, &base, &new, now())?;
    let net = -50 * 10_i128.pow(18);
    let count = json!({"since": 1_797_431_548_000_i64, "net_wei": net, "stopped": false});
    db::put(&c, "total_loss", &count)?;
    let line = "累计亏损 50 / 200 U（12-16 22:32 起算）";
    let (settings, _) = dm(&bot, &mut c, 3, 7, "/settings")?.unwrap();
    assert!(settings.contains(&format!(" U · {line}\n")), "{settings}");
    let (status, _) = tap(&bot, &mut c, 4, 7, "/status")?.unwrap();
    assert!(status.ends_with(&format!("\n{line}")), "{status}");
    // Another setting changed here leaves the limit and what it has counted alone.
    dm(&bot, &mut c, 5, 7, "/fixed 4")?.unwrap();
    dm(&bot, &mut c, 6, 7, "确认修改风控 #5")?.unwrap();
    let after = Risk::load(&c, &cfg)?;
    assert_eq!(
        (after.fixed, after.total_loss),
        ("4".parse()?, "200".parse()?)
    );
    assert_eq!(db::get::<Value>(&c, "total_loss")?, Some(count));
    Ok(())
}
#[test]
fn telegram_settings_ratio_fixed_and_instant_follow_commands() -> Result<()> {
    let mut c = db::memory()?;
    let (mut bot, cfg, w) = follow_bot(&c)?;
    risk::adopt(&c, &cfg, now())?;
    bot.chats.push(42);
    bot.install(&c)?;

    // 1. `/settings` shows current sizing & trigger status cleanly.
    let (s0, _) = dm(&bot, &mut c, 1, 7, "/settings")?.unwrap();
    assert!(
        s0.contains("跟单设置")
            && s0.contains("固定金额：每单 5 U")
            && s0.contains("即时跟单已关闭")
            && s0.contains("/ratio 10% 50")
            && s0.contains("/instant on"),
        "{s0}"
    );

    // 2. Group chat cannot modify ratio or instant-follow.
    let (grp, _) = tap(&bot, &mut c, 2, 7, "/ratio 10% 8")?.unwrap();
    assert!(grp.contains("只能在和机器人的私信里修改"), "{grp}");
    let (grp_i, _) = tap(&bot, &mut c, 3, 7, "/instant on")?.unwrap();
    assert!(grp_i.contains("只能在和机器人的私信里修改"), "{grp_i}");

    // 3. A number without `%` is not guessed at: the console takes 1 for 1%.
    for (update, typed, one, other) in [
        (4, "/ratio 10", "10%", "就写"),
        (5, "/ratio 1", "1%", "100%"),
        (6, "/ratio 0.05 8 net", "0.05%", "5%"),
        (7, "/cap 0.1", "0.1%", "10%"),
        (8, "/chasepct 0.2", "0.2%", "20%"),
        (9, "/shrink on 0.4", "0.4%", "40%"),
    ] {
        let (hint, keys) = dm(&bot, &mut c, update, 7, typed)?.unwrap();
        assert!(hint.contains("比例要带百分号"), "{typed}: {hint}");
        assert!(hint.contains(one) && hint.contains(other), "{hint}");
        assert!(
            !keys.iter().any(|k| k.contains("确认")),
            "{typed}: {keys:?}"
        );
    }

    // 4. `/ratio 10% 8` previews diff + examples + bound confirmation button.
    let (p_ratio, keys_ratio) = dm(&bot, &mut c, 10, 7, "/ratio 10% 8")?.unwrap();
    assert!(
        p_ratio.contains("修改跟单比例前的核对")
            && p_ratio.contains("目标买入额 × 10%")
            && p_ratio.contains("目标 100 U → 我跟 8 U")
            && p_ratio.contains("确认修改风控 #10"),
        "{p_ratio}"
    );
    assert_eq!(keys_ratio, ["确认修改风控 #10", "取消"]);

    // 5. Cross-confirm guard: issuing `/instant on` (#11) supersedes #10, so #10 cannot apply #11.
    let (p_inst, keys_inst) = dm(&bot, &mut c, 11, 7, "/instant on")?.unwrap();
    assert!(p_inst.contains("开启即时跟单前的核对"), "{p_inst}");
    assert_eq!(keys_inst, ["确认修改风控 #11", "取消"]);
    let (stale_confirm, _) = dm(&bot, &mut c, 12, 7, "确认修改风控 #10")?.unwrap();
    assert!(stale_confirm.contains("没有保存"), "{stale_confirm}");
    assert!(!Risk::load(&c, &cfg)?.instant_follow);

    // 6. Tapping `即时跟单` button toggles instant_follow with confirmation.
    let (p_btn, keys_btn) = dm(&bot, &mut c, 13, 7, "即时跟单")?.unwrap();
    assert!(p_btn.contains("开启即时跟单前的核对"), "{p_btn}");
    assert_eq!(keys_btn, ["确认修改风控 #13", "取消"]);
    let (saved_inst, _) = dm(&bot, &mut c, 14, 7, "确认修改风控 #13")?.unwrap();
    assert!(
        saved_inst.contains("已保存，下一笔决策起生效") && saved_inst.contains("即时跟单"),
        "{saved_inst}"
    );
    assert!(Risk::load(&c, &cfg)?.instant_follow);
    let chk = crate::check::text(&c, &cfg, &w, now())?;
    assert!(chk.contains("跟单条件：即时跟单"), "{chk}");

    // 7. Apply `/ratio 10% 8` cleanly and verify `/settings` reflects both changes.
    let (_, _) = dm(&bot, &mut c, 15, 7, "/ratio 10% 8")?.unwrap();
    let (saved_ratio, _) = dm(&bot, &mut c, 16, 7, "确认修改风控 #15")?.unwrap();
    assert!(
        saved_ratio.contains("已保存，下一笔决策起生效"),
        "{saved_ratio}"
    );
    let r = Risk::load(&c, &cfg)?;
    assert_eq!(r.ratio, "0.1".parse()?);
    assert_eq!(r.max_order, "8".parse()?);
    assert!(r.instant_follow);
    let (s1, _) = dm(&bot, &mut c, 17, 7, "跟单设置")?.unwrap();
    assert!(
        s1.contains("按比例：目标买入额 × 10%，单笔上限 8 U") && s1.contains("即时跟单（已开启）"),
        "{s1}"
    );

    // 8. Switch back to fixed amount via `/fixed 6` (keeping instant_follow on).
    let (p_fix, keys_fix) = dm(&bot, &mut c, 18, 7, "/fixed 6")?.unwrap();
    assert!(p_fix.contains("修改每单固定金额前的核对"), "{p_fix}");
    assert_eq!(keys_fix, ["确认修改风控 #18", "取消"]);
    let (saved_fix, _) = dm(&bot, &mut c, 19, 7, "确认修改风控 #18")?.unwrap();
    assert!(
        saved_fix.contains("已保存，下一笔决策起生效"),
        "{saved_fix}"
    );
    let r2 = Risk::load(&c, &cfg)?;
    assert_eq!(r2.ratio, ZERO);
    assert_eq!(r2.fixed, "6".parse()?);
    assert!(r2.instant_follow);

    // 9. Turn instant_follow back off via `/instant off`.
    let (p_off, _) = dm(&bot, &mut c, 20, 7, "/instant off")?.unwrap();
    assert!(p_off.contains("关闭即时跟单前的核对"), "{p_off}");
    let (saved_off, _) = dm(&bot, &mut c, 21, 7, "确认修改风控 #20")?.unwrap();
    assert!(
        saved_off.contains("已保存，下一笔决策起生效"),
        "{saved_off}"
    );
    assert!(!Risk::load(&c, &cfg)?.instant_follow);
    Ok(())
}

#[test]
fn telegram_monitor_active_sleeping_wake_and_refresh_commands() -> Result<()> {
    let mut c = db::memory()?;
    let (mut bot, cfg, w) = follow_bot(&c)?;
    bot.chats.push(42);
    bot.install(&c)?;
    let now_ms = now();
    let ten_days_ago = now_ms - 10 * 86_400_000;
    let sleeper = w.accounts[0].address.clone();

    // Make `sleeper` watch-only with 10-day confirmed zero balance so it enters Dormant.
    let mut list = follow::list(&c, &cfg, &w)?;
    list.remove(&sleeper);
    db::put(&c, follow::IN_FORCE, &list)?;
    let mut g = crate::monitor::Graph::load(&c, &w)?;
    g.snapshot(
        &c,
        &cfg,
        &crate::monitor::Balances::from([(sleeper.clone(), ZERO)]),
        100,
        ten_days_ago,
    )?;
    g.snapshot(
        &c,
        &cfg,
        &crate::monitor::Balances::from([(sleeper.clone(), ZERO)]),
        200,
        now_ms - 60_000,
    )?;
    g.save(&c)?;
    let mut st = crate::tier::WalletMonitor::load_one(&c, &sleeper)?;
    st.zero_since_ms = Some(ten_days_ago);
    st.balance_checked_ms = now_ms - 60_000;
    st.save_one(&c, &sleeper)?;
    db::put(
        &c,
        &format!("activity_status:{sleeper}"),
        &follow::WalletActivityStatus {
            last_checked_ms: now_ms - 60_000,
            last_ok_ms: Some(now_ms - 60_000),
            v1_ok: Some(true),
            v2_ok: Some(true),
            consecutive_failures: 0,
            last_error: None,
        },
    )?;

    // 1. Read-only `/monitor`, `/active`, `/sleeping` work in both DM and group chats.
    let (mon, _) = dm(&bot, &mut c, 1, 7, "/monitor")?.unwrap();
    assert!(
        mon.contains("钱包监控资源与分层状态")
            && mon.contains("⚪ 长期休眠：1")
            && mon.contains("/ 100"),
        "{mon}"
    );
    let (act, _) = tap(&bot, &mut c, 2, 7, "/active")?.unwrap();
    assert!(act.contains("活跃监控钱包"), "{act}");
    let (slp, _) = dm(&bot, &mut c, 3, 7, "/sleeping")?.unwrap();
    assert!(
        slp.contains("低频与休眠钱包") && slp.contains(&sleeper),
        "{slp}"
    );

    // 2. Group chat cannot invoke `/wake` or `/refresh`.
    let (gw, _) = tap(&bot, &mut c, 4, 7, &format!("/wake {sleeper}"))?.unwrap();
    assert!(gw.contains("只能在和机器人的私信里"), "{gw}");
    let (gr, _) = tap(&bot, &mut c, 5, 7, &format!("/refresh {sleeper}"))?.unwrap();
    assert!(gr.contains("只能在和机器人的私信里"), "{gr}");

    // 3. Private chat `/wake` wakes `sleeper` to Priority without enabling follow.
    let (woke, _) = dm(&bot, &mut c, 6, 7, &format!("/wake {}", &sleeper[..10]))?.unwrap();
    assert!(
        woke.contains("已唤醒并加入优先核验队列") && woke.contains(&sleeper),
        "{woke}"
    );
    assert_eq!(follow::has(&c, &sleeper)?, Some(false));
    assert_eq!(
        crate::tier::evaluate_all(&c, &cfg, &w, now_ms)?.wallets[&sleeper].tier,
        crate::tier::Tier::Priority
    );

    // 4. Private chat `/refresh` schedules immediate re-verification cleanly.
    let (refr, _) = dm(&bot, &mut c, 7, 7, &format!("/refresh {}", &sleeper[..10]))?.unwrap();
    assert!(
        refr.contains("已排入立即核验队列") && refr.contains(&sleeper),
        "{refr}"
    );
    assert_eq!(follow::has(&c, &sleeper)?, Some(false));

    // 5. `/wallet` detail view includes monitoring tier and reason.
    let (wd, _) = dm(&bot, &mut c, 8, 7, &format!("/wallet {}", &sleeper[..10]))?.unwrap();
    assert!(wd.contains("监控分层：") && wd.contains("重点监控"), "{wd}");
    Ok(())
}

#[tokio::test]
async fn telegram_normalizes_legacy_queued_links_and_accepts_pasted_urls() -> Result<()> {
    let mut c = db::memory()?;
    let mut bot = test_bot()?;
    bot.chats = vec![42];
    let ok = (200, json!({"ok":true,"result":{"message_id":1}}));
    let (base, task) = server(vec![ok.clone(), ok.clone(), ok.clone(), ok]).await?;
    bot.base = base;
    bot.install(&c)?;

    let lower = "0x02d202e2ff628c84f3458575dc49a7ce1bb74137";
    let expected_url =
        "https://predict.fun/zh-cn/portfolio/0x02d202e2fF628C84f3458575dC49a7CE1bB74137";
    let legacy1 = format!(
        "【实盘 · 余额超线】2026-12-19 08:00:00 北京时间\n🎯 目标钱包 {lower}\nhttps://predict.fun/profile/{lower}\n另一行"
    );
    let legacy2 = format!(
        "【实盘 · 模拟跟单】2026-12-19 08:01:00 北京时间\n中文和Emoji🚀 {lower}\nhttps://predict.fun/zh-cn/profile/{lower}"
    );
    // Exceed MESSAGE_UNITS (4000 UTF-16 code units) so `split_pages` genuinely emits 2 pages.
    let filler = "历史回放明细行，包含中文和表情🔥，验证分页与实体偏移。\n".repeat(145);
    let legacy_long = format!(
        "【实盘 · 新关联账号】2026-12-19 08:02:00 北京时间\n{filler}末尾钱包 {lower}\nhttps://predict.fun/profile/{lower}"
    );
    for (id, body, attempts) in [("legacy-q1", &legacy1, 0i64), ("legacy-q2", &legacy2, 2i64)] {
        c.execute(
            "INSERT INTO alerts(id,kind,created_ms,body) VALUES(?,'余额超线',1000,?)",
            params![id, body],
        )?;
        c.execute(
            "INSERT INTO delivery(alert,chat,state,attempts,due_ms,lease_until) VALUES(?,42,'queued',?,0,0)",
            params![id, attempts],
        )?;
    }
    // Deliver both queued & retried legacy alerts.
    let mut delivered = 0;
    while bot.deliver(&mut c).await? {
        delivered += 1;
    }
    assert_eq!(delivered, 2);

    // Also test multi-page paginated legacy message via direct send.
    let _ = bot
        .send(&Delivery {
            id: "legacy-paged".into(),
            chat: 42,
            kind: "新关联账号".into(),
            text: legacy_long,
            attempts: 0,
            lease: 0,
        })
        .await;

    let sent = tokio::time::timeout(Duration::from_secs(5), task).await??;
    assert_eq!(sent.len(), 4);
    let assert_marked_only_lower = |idx: usize, msg: &Value| -> Result<()> {
        let txt = msg["text"].as_str().unwrap();
        assert!(!txt.contains("/profile/"), "msg {idx}: {txt}");
        assert!(txt.contains(expected_url), "msg {idx}: {txt}");
        let ents = msg["entities"].as_array().unwrap();
        assert_eq!(ents.len(), 1, "msg {idx}: {ents:?}");
        let off = ents[0]["offset"].as_u64().unwrap() as usize;
        let len = ents[0]["length"].as_u64().unwrap() as usize;
        let utf16: Vec<u16> = txt.encode_utf16().collect();
        let marked = String::from_utf16(&utf16[off..off + len])?;
        assert_eq!(marked, lower);
        Ok(())
    };
    assert_marked_only_lower(0, &sent[0])?;
    assert_marked_only_lower(1, &sent[1])?;
    let page1 = sent[2]["text"].as_str().unwrap();
    assert!(page1.ends_with("（第 1/2 页）"), "{page1}");
    assert!(!page1.contains("/profile/"));
    let page2 = sent[3]["text"].as_str().unwrap();
    assert!(page2.ends_with("（第 2/2 页）"), "{page2}");
    assert_marked_only_lower(3, &sent[3])?;
    // Stored SQLite rows MUST remain untouched!
    let stored1: String = c.query_row("SELECT body FROM alerts WHERE id='legacy-q1'", [], |r| {
        r.get(0)
    })?;
    assert_eq!(stored1, legacy1);

    // Pasting a Predict portfolio URL alone in DM triggers follow preview (Ask::Paste),
    // while a BscScan tx URL is NOT misrecognized as a wallet address.
    assert_eq!(
        ask(expected_url, Some("Bot"), None),
        Some(Ask::Paste(Mode::Follow))
    );
    let tx_url = format!("https://bscscan.com/tx/{}", crate::protocol::keccak("tx1"));
    assert_eq!(ask(&tx_url, Some("Bot"), None), None);
    Ok(())
}

#[test]
fn telegram_execution_enhancement_commands_work_end_to_end() -> Result<()> {
    let mut c = db::memory()?;
    let (mut bot, cfg, w) = follow_bot(&c)?;
    risk::adopt(&c, &cfg, now())?;
    bot.chats.push(42);
    bot.install(&c)?;

    // Group chats must be refused for all new execution commands.
    for (idx, cmd) in ["/cap 10%", "/shrink on 90%", "/wait 250", "/chasepct 20%"]
        .iter()
        .enumerate()
    {
        let (grp, _) = tap(&bot, &mut c, 2 + idx as i64, 7, cmd)?.unwrap();
        assert!(grp.contains("私信"), "{cmd}: {grp}");
    }

    // 1. `/ratio 10% 8 shares` -> TargetShares mode.
    let (p1, k1) = dm(&bot, &mut c, 10, 7, "/ratio 10% 8 shares")?.unwrap();
    assert!(p1.contains("目标买入份额 × 10%"), "{p1}");
    assert_eq!(k1, ["确认修改风控 #10", "取消"]);
    let (s1, _) = dm(&bot, &mut c, 11, 7, "确认修改风控 #10")?.unwrap();
    assert!(s1.contains("已保存"), "{s1}");
    assert_eq!(
        Risk::load(&c, &cfg)?.sizing_mode,
        risk::SizingMode::TargetShares
    );

    // 2. `/cap 10%` -> max_balance_pct = 0.1.
    let (p2, _) = dm(&bot, &mut c, 12, 7, "/cap 10%")?.unwrap();
    assert!(p2.contains("不超过可用余额 10%"), "{p2}");
    dm(&bot, &mut c, 13, 7, "确认修改风控 #12")?.unwrap();
    assert_eq!(Risk::load(&c, &cfg)?.max_balance_pct, "0.1".parse()?);

    // 3. `/shrink on 90%` -> dynamic_shrink = true, min_fill_ratio = 0.9.
    let (p3, _) = dm(&bot, &mut c, 14, 7, "/shrink on 90%")?.unwrap();
    assert!(p3.contains("开启（最低凑齐 90%）"), "{p3}");
    dm(&bot, &mut c, 15, 7, "确认修改风控 #14")?.unwrap();
    let r3 = Risk::load(&c, &cfg)?;
    assert!(r3.dynamic_shrink && r3.min_fill_ratio == "0.9".parse()?);

    // 4. `/wait 250` -> limit_wait_ms = 250.
    let (p4, _) = dm(&bot, &mut c, 16, 7, "/wait 250")?.unwrap();
    assert!(p4.contains("开启（最长等 250 毫秒）"), "{p4}");
    dm(&bot, &mut c, 17, 7, "确认修改风控 #16")?.unwrap();
    assert_eq!(Risk::load(&c, &cfg)?.limit_wait_ms, 250);

    // 5. `/chasepct 20%` -> max_chase_pct = 0.2.
    let (p5, _) = dm(&bot, &mut c, 18, 7, "/chasepct 20%")?.unwrap();
    assert!(p5.contains("不超过目标均价 +20%"), "{p5}");
    dm(&bot, &mut c, 19, 7, "确认修改风控 #18")?.unwrap();
    assert_eq!(Risk::load(&c, &cfg)?.max_chase_pct, "0.2".parse()?);

    // 6. `/settings` & `/check` surface all enabled protections cleanly.
    let (st, _) = dm(&bot, &mut c, 20, 7, "/settings")?.unwrap();
    assert!(
        st.contains("目标买入份额 × 10%")
            && st.contains("余额占比 ≤ 10%")
            && st.contains("相对追价上限 +20%")
            && st.contains("动态缩单 ≥ 90%")
            && st.contains("限价短等 250 ms"),
        "{st}"
    );
    let chk = crate::check::text(&c, &cfg, &w, now())?;
    assert!(
        chk.contains("目标买入份额")
            && chk.contains("且不超过余额 10%")
            && chk.contains("相对追价上限 +20%")
            && chk.contains("动态缩单 ≥ 90%")
            && chk.contains("限价短等 250 ms"),
        "{chk}"
    );
    // 7. `/shrink on 0%` must be refused, and `/shrink off` clears `min_fill_ratio` to ZERO.
    let (bad_s, _) = dm(&bot, &mut c, 21, 7, "/shrink on 0%")?.unwrap();
    assert!(bad_s.contains("不能填 0%"), "{bad_s}");
    let (off_s, _) = dm(&bot, &mut c, 22, 7, "/shrink off")?.unwrap();
    assert!(off_s.contains("关闭（必须全额凑齐）"), "{off_s}");
    dm(&bot, &mut c, 23, 7, "确认修改风控 #22")?.unwrap();
    let r_off = Risk::load(&c, &cfg)?;
    assert!(!r_off.dynamic_shrink && r_off.min_fill_ratio == ZERO);
    Ok(())
}

#[test]
fn the_fixed_chase_is_changed_in_a_private_chat() -> Result<()> {
    let mut c = db::memory()?;
    let (mut bot, mut cfg, w) = follow_bot(&c)?;
    cfg.chase = "0.01".parse()?;
    cfg.max_price = "0.95".parse()?;
    bot = bot.with_settings(cfg.clone(), w.clone());
    risk::adopt(&c, &cfg, now())?;
    bot.chats.push(42);
    bot.install(&c)?;
    let chase = |c: &Connection| -> Result<Option<Amount>> { Ok(Risk::load(c, &cfg)?.chase) };
    let asks = |keys: &[String]| keys.iter().any(|k| k.contains("确认"));

    let (group, _) = tap(&bot, &mut c, 1, 7, "/chase 0.2")?.unwrap();
    assert!(group.contains("只能在和机器人的私信里修改"), "{group}");

    // Alone it says what is in force and what that comes to.
    let (shown, keys) = dm(&bot, &mut c, 2, 7, "/chase")?.unwrap();
    assert!(
        shown.contains("当前：最多比对方均价贵 0.01；最高买价 0.95")
            && shown.contains("0.2 → 0.21，0.5 → 0.51，0.7 → 0.71")
            && shown.contains("用法：/chase 0.05"),
        "{shown}"
    );
    assert!(!asks(&keys), "{keys:?}");

    // What is easily typed by mistake is explained and changes nothing.
    for (n, (typed, hint)) in [
        ("off", "发 /chase 0）"),
        ("关闭", "/chasepct off"),
        ("20%", "发 /chasepct 20%"),
        ("20％", "填价格，不填百分比"),
        ("1", "必须小于 1"),
        ("20", "必须小于 1"),
        ("-0.2", "格式不对"),
        ("0.2 0.7", "格式不对"),
        ("两毛", "格式不对"),
    ]
    .into_iter()
    .enumerate()
    {
        let typed = format!("/chase {typed}");
        let (said, keys) = dm(&bot, &mut c, 10 + n as i64, 7, &typed)?.unwrap();
        assert!(said.contains(hint), "{typed}: {said}");
        assert!(!asks(&keys), "{typed}: {keys:?}");
    }
    assert_eq!(chase(&c)?, None);

    // The check before saving, with what it comes to. Nothing is saved without the button.
    db::put(&c, "live", &true)?;
    let (check, keys) = dm(&bot, &mut c, 30, 7, "/chase 0.2")?.unwrap();
    assert!(
        check.contains("修改固定追价前的核对：\n固定追价：0.01 → 0.2\n最多出到")
            && check.contains("0.5 → 0.7")
            && check.contains("胜率要超过 70% 才不亏")
            && check.contains("⚠️ 实盘提醒"),
        "{check}"
    );
    assert!(!check.contains("相对追价上限"), "{check}");
    assert_eq!(keys, ["确认修改风控 #30", "取消"]);
    assert_eq!(chase(&c)?, None);
    let (saved, _) = dm(&bot, &mut c, 31, 7, "确认修改风控 #30")?.unwrap();
    assert!(saved.contains("已保存"), "{saved}");
    assert_eq!(chase(&c)?, Some("0.2".parse()?));
    let (page, _) = dm(&bot, &mut c, 32, 7, "/settings")?.unwrap();
    assert!(page.contains("固定追价 +0.2 · 最高买价 0.95"), "{page}");
    let page = crate::check::text(&c, &cfg, &w, now())?;
    assert!(page.contains("，固定追价 +0.2"), "{page}");

    // Written the way the pages show it. A smaller one is no risk to warn of.
    for (n, typed, want) in [(40, "+0.15", "0.15"), (42, "＋0.1", "0.1")] {
        let (check, keys) = dm(&bot, &mut c, n, 7, &format!("/chase {typed}"))?.unwrap();
        assert!(
            !check.contains("实盘提醒") && !check.contains("胜率"),
            "{check}"
        );
        assert!(asks(&keys), "{typed}: {keys:?}");
        dm(&bot, &mut c, n + 1, 7, &format!("确认修改风控 #{n}"))?.unwrap();
        assert_eq!(chase(&c)?, Some(want.parse()?), "{typed}");
    }

    // With a tighter cap in percent a larger chase changes nothing, and the check says so.
    dm(&bot, &mut c, 50, 7, "/chasepct 5%")?.unwrap();
    dm(&bot, &mut c, 51, 7, "确认修改风控 #50")?.unwrap();
    let (shown, _) = dm(&bot, &mut c, 52, 7, "/chase")?.unwrap();
    assert!(
        shown.contains("最多比对方均价贵 0.1，并且不超过均价的 +5%")
            && shown.contains("0.5 → 0.525"),
        "{shown}"
    );
    let (check, _) = dm(&bot, &mut c, 53, 7, "/chase 0.3")?.unwrap();
    assert!(
        check.contains("0.5 → 0.525")
            && check.contains("相对追价上限 +5% 比固定追价 0.3 更紧，先按它算"),
        "{check}"
    );
    dm(&bot, &mut c, 54, 7, "取消")?.unwrap();
    let (check, _) = dm(&bot, &mut c, 55, 7, "/chasepct off")?.unwrap();
    assert!(check.contains("0.5 → 0.6，0.7 → 0.8"), "{check}");
    dm(&bot, &mut c, 56, 7, "确认修改风控 #55")?.unwrap();

    // Back at the file's own value there is nothing of it left in the ledger.
    dm(&bot, &mut c, 60, 7, "/chase 0.01")?.unwrap();
    dm(&bot, &mut c, 61, 7, "确认修改风控 #60")?.unwrap();
    assert_eq!(chase(&c)?, None);
    let (same, keys) = dm(&bot, &mut c, 62, 7, "/chase 0.01")?.unwrap();
    assert!(same.contains("没有改动") && !asks(&keys), "{same}");
    Ok(())
}

#[test]
fn telegram_copy_mode_command_switches_all_three_modes_safely() -> Result<()> {
    let mut c = db::memory()?;
    let (mut bot, cfg, _) = follow_bot(&c)?;
    risk::adopt(&c, &cfg, now())?;
    bot.chats.push(42);
    bot.install(&c)?;

    // Group chat must refuse /mode changes.
    let (grp, _) = tap(&bot, &mut c, 1, 7, "/mode independent")?.unwrap();
    assert!(grp.contains("私信"), "{grp}");

    // Bare `/mode` displays current mode and options without modifying state.
    let (help, _) = dm(&bot, &mut c, 2, 7, "/mode")?.unwrap();
    assert!(
        help.contains("当前跟单模式：单地址优先（先到先跟）")
            && help.contains("/mode independent")
            && help.contains("/mode quorum 2"),
        "{help}"
    );

    // Switch to independent mode with bound confirmation.
    let (p1, k1) = dm(&bot, &mut c, 10, 7, "/mode independent")?.unwrap();
    assert!(p1.contains("多地址独立"), "{p1}");
    assert_eq!(k1, ["确认修改风控 #10", "取消"]);
    let (s1, _) = dm(&bot, &mut c, 11, 7, "确认修改风控 #10")?.unwrap();
    assert!(s1.contains("已保存"), "{s1}");
    assert_eq!(Risk::load(&c, &cfg)?.copy_mode, risk::CopyMode::Independent);
    let (st1, _) = dm(&bot, &mut c, 12, 7, "/settings")?.unwrap();
    assert!(st1.contains("跟单模式：多地址独立（各买各卖）"), "{st1}");

    // Invalid quorum count (< 2) rejected.
    let (bad_q, _) = dm(&bot, &mut c, 13, 7, "/mode quorum 1")?.unwrap();
    assert!(bad_q.contains("2 到 10"), "{bad_q}");

    // Switch to quorum 3.
    let (p2, k2) = dm(&bot, &mut c, 14, 7, "/mode quorum 3")?.unwrap();
    assert!(p2.contains("多地址同向确认") && p2.contains("3 个"), "{p2}");
    assert_eq!(k2, ["确认修改风控 #14", "取消"]);
    dm(&bot, &mut c, 15, 7, "确认修改风控 #14")?.unwrap();
    let r2 = Risk::load(&c, &cfg)?;
    assert_eq!(r2.copy_mode, risk::CopyMode::Quorum);
    assert_eq!(r2.effective_confirmations(&cfg), 3);
    let (st2, _) = dm(&bot, &mut c, 16, 7, "/settings")?.unwrap();
    assert!(st2.contains("多地址同向确认（需 3 个账号同向）"), "{st2}");

    // Switch back to single_leader.
    let (p3, _) = dm(&bot, &mut c, 17, 7, "/mode single")?.unwrap();
    assert!(p3.contains("单地址优先"), "{p3}");
    dm(&bot, &mut c, 18, 7, "确认修改风控 #17")?.unwrap();
    let r3 = Risk::load(&c, &cfg)?;
    assert_eq!(r3.copy_mode, risk::CopyMode::SingleLeader);
    assert_eq!(r3.effective_confirmations(&cfg), 1);
    Ok(())
}

#[test]
fn telegram_shrink_40pct_add_and_requote_commands_work_safely() -> Result<()> {
    let mut c = db::memory()?;
    let (mut bot, cfg, _) = follow_bot(&c)?;
    risk::adopt(&c, &cfg, now())?;
    bot.chats.push(42);
    bot.install(&c)?;

    // Group chat must refuse /add and /requote.
    let (grp_add, _) = tap(&bot, &mut c, 1, 7, "/add 2")?.unwrap();
    assert!(grp_add.contains("私信"), "{grp_add}");
    let (grp_rq, _) = tap(&bot, &mut c, 2, 7, "/requote on")?.unwrap();
    assert!(grp_rq.contains("私信"), "{grp_rq}");

    // `/shrink on 40%` now passes validation (10%–100%), while `/shrink on 5%` is rejected.
    let (bad_s, _) = dm(&bot, &mut c, 3, 7, "/shrink on 5%")?.unwrap();
    assert!(bad_s.contains("0.1 到 1"), "{bad_s}");
    let (p_s, k_s) = dm(&bot, &mut c, 4, 7, "/shrink on 40%")?.unwrap();
    assert!(p_s.contains("40%"), "{p_s}");
    assert_eq!(k_s, ["确认修改风控 #4", "取消"]);
    dm(&bot, &mut c, 5, 7, "确认修改风控 #4")?.unwrap();
    let r1 = Risk::load(&c, &cfg)?;
    assert!(r1.dynamic_shrink);
    assert_eq!(r1.effective_min_fill_ratio(), "0.4".parse()?);

    // `/add 2` enables consecutive add-ons up to 2, `/add 15` is rejected.
    let (bad_a, _) = dm(&bot, &mut c, 6, 7, "/add 15")?.unwrap();
    assert!(bad_a.contains("最多 10"), "{bad_a}");
    let (p_a, k_a) = dm(&bot, &mut c, 7, 7, "/add 2")?.unwrap();
    assert!(p_a.contains("最多加仓 2 次"), "{p_a}");
    assert_eq!(k_a, ["确认修改风控 #7", "取消"]);
    dm(&bot, &mut c, 8, 7, "确认修改风控 #7")?.unwrap();
    assert_eq!(Risk::load(&c, &cfg)?.max_adds, 2);

    // `/requote on` reminds user to enable /wait when limit_wait_ms == 0, and saves on confirm.
    let (p_rq, k_rq) = dm(&bot, &mut c, 9, 7, "/requote on")?.unwrap();
    assert!(
        p_rq.contains("零成交作废安全重报") && p_rq.contains("/wait"),
        "{p_rq}"
    );
    assert_eq!(k_rq, ["确认修改风控 #9", "取消"]);
    dm(&bot, &mut c, 10, 7, "确认修改风控 #9")?.unwrap();
    assert!(Risk::load(&c, &cfg)?.requote_on_zero_fill);

    // `/settings` surfaces all new controls clearly.
    let (st, _) = dm(&bot, &mut c, 11, 7, "/settings")?.unwrap();
    assert!(
        st.contains("动态缩单 ≥ 40%")
            && st.contains("同向加仓 ≤ 2 次")
            && st.contains("零成交安全重报开"),
        "{st}"
    );
    Ok(())
}

#[test]
fn add_off_stops_adding_in_every_sizing_mode() -> Result<()> {
    use crate::risk::{AddLimit, SizingMode, WalletRule};
    // For a wallet without settings of its own, and for one that is followed by net
    // position whatever the others are.
    let limits = |r: &Risk| {
        let own = WalletRule {
            sizing_mode: Some(SizingMode::TargetNetPosition),
            ratio: Some("0.05".parse().unwrap()),
            ..Default::default()
        };
        [None, Some(&own)].map(|rule| {
            let net = crate::net_pos::is_net_position_mode(r, rule).is_some();
            r.effective_add_limit(net, rule)
        })
    };
    // However "none" is written. "0次" used to be taken for a count, and a count of 0 is
    // no limit to a wallet that is followed by net position.
    let none = ["/add off", "/add 0", "/add 0次", "/add 0 次", "/add 00"];
    let modes = [SizingMode::TargetNetPosition, SizingMode::TargetCash];
    for (mode, off) in modes.into_iter().flat_map(|m| none.map(|off| (m, off))) {
        let mut c = db::memory()?;
        let (mut bot, cfg, _) = follow_bot(&c)?;
        risk::adopt(&c, &cfg, now())?;
        bot.chats.push(42);
        bot.install(&c)?;
        let mut r = Risk::load(&c, &cfg)?;
        r.sizing_mode = mode;
        r.ratio = "0.05".parse()?;
        r.max_adds = 2;
        db::put(&c, "risk", &r)?;
        assert_eq!(limits(&r), [AddLimit::Max(2); 2]);
        let mut n = 0;
        let mut send = |c: &mut Connection, text: &str| -> Result<String> {
            n += 1;
            Ok(dm(&bot, c, n, 7, text)?.unwrap().0)
        };

        let p = send(&mut c, off)?;
        assert!(p.contains("最多加仓 2 次 → 禁止同向加仓"), "{off}：{p}");
        assert!(!p.contains("不限"), "{off}：{p}");
        send(&mut c, "确认修改风控 #1")?;
        let r = Risk::load(&c, &cfg)?;
        assert_eq!(limits(&r), [AddLimit::Disabled; 2], "{mode:?} {off}");
        let now = send(&mut c, "/add")?;
        assert!(now.contains("当前：禁止同向加仓"), "{now}");
        let st = send(&mut c, "/settings")?;
        assert!(st.contains("同向加仓关闭"), "{st}");
        assert!(send(&mut c, "/add off")?.contains("没有改动"));

        // Back on, and really on.
        let p = send(&mut c, "/add 3")?;
        assert!(p.contains("禁止同向加仓 → 最多加仓 3 次"), "{p}");
        send(&mut c, "确认修改风控 #6")?;
        assert_eq!(limits(&Risk::load(&c, &cfg)?), [AddLimit::Max(3); 2]);
    }
    Ok(())
}

/// The trader buys 1,000 shares at 0.50 five times in one round, and 5 % of the position
/// is followed: what the bot buys once a limit was confirmed in the chat.
#[test]
fn the_add_command_sets_how_often_one_round_is_bought() -> Result<()> {
    use crate::protocol::{Book, Direction, Fill, Side};
    let mut m = crate::config::read_json::<crate::replay::Simulation>("simulation.json")?
        .market(std::path::Path::new("fixtures"))?;
    (m.valid_until, m.fee_rate_bps) = (m.end, 0);
    let cases = [
        ("/add 2", 3, "75"),
        ("/add 2次", 3, "75"),
        ("/add off", 1, "25"),
        ("/add 0次", 1, "25"),
    ];
    for (command, buys, cost) in cases {
        let mut c = db::memory()?;
        let (bot, cfg, w) = follow_bot(&c)?;
        risk::adopt(&c, &cfg, now())?;
        let mut r = Risk::load(&c, &cfg)?;
        (r.sizing_mode, r.ratio) = (risk::SizingMode::TargetNetPosition, "0.05".parse()?);
        (r.capital, r.loss) = ("1000".parse()?, "1000".parse()?);
        (r.max_order, r.max_market) = ("100".parse()?, "500".parse()?);
        (r.max_adds, r.instant_follow) = (5, true);
        db::put(&c, "risk", &r)?;
        db::put(&c, "capital", &r.capital)?;
        dm(&bot, &mut c, 1, 7, command)?.unwrap();
        dm(&bot, &mut c, 2, 7, "确认修改风控 #1")?.unwrap();

        let e = crate::engine::Engine::new(&cfg, &w);
        for n in 1..=5 {
            let t = m.start + 20_000 + 10_000 * n as i64;
            let tx = crate::protocol::keccak(format!("add:{n}"));
            let fill = Fill {
                id: format!("56:{tx}:{n}"),
                hash: crate::protocol::keccak(format!("order:{n}")),
                tx,
                block: 1_000 + n,
                index: n,
                time: t,
                market: m.id.clone(),
                wallet: w.accounts[0].address.clone(),
                dir: Direction::U,
                side: Side::Buy,
                taker: true,
                qty: "1000".parse()?,
                cash: "500".parse()?,
                fee: ZERO,
                fee_in_cash: false,
            };
            let level = |p: &str| Ok::<_, anyhow::Error>((p.parse()?, "5000".parse()?));
            let book = Book {
                time: t,
                asks: vec![level("0.5")?],
                bids: vec![level("0.49")?],
            };
            let seen = crate::engine::Observation {
                fill: &fill,
                market: &m,
                book: Some(&book),
                observed: t,
                now: t,
                history: false,
            };
            db::write(&mut c, |c| e.ingest(c, seen, &json!({})))?;
        }
        let held = crate::orders::Portfolio::load(&c, &cfg, m.start + 80_000)?;
        let p = held.positions.values().next().unwrap();
        assert_eq!((1 + p.adds, p.spent), (buys, cost.parse()?), "{command}");
    }
    Ok(())
}

#[test]
fn adding_without_a_limit_is_named_and_warned_about() -> Result<()> {
    use crate::risk::{AddLimit, SizingMode, WalletRule};
    let mut c = db::memory()?;
    let (mut bot, cfg, w) = follow_bot(&c)?;
    risk::adopt(&c, &cfg, now())?;
    bot.chats.push(42);
    bot.install(&c)?;
    db::put(&c, "live", &true)?;
    let mut r = Risk::load(&c, &cfg)?;
    r.sizing_mode = SizingMode::TargetNetPosition;
    r.ratio = "0.05".parse()?;
    r.max_adds = 2;
    db::put(&c, "risk", &r)?;

    let (p, _) = dm(&bot, &mut c, 1, 7, "/add on")?.unwrap();
    assert!(p.contains("最多加仓 2 次 → 不限次数"), "{p}");
    assert!(p.contains("实盘提醒"), "{p}");
    dm(&bot, &mut c, 2, 7, "确认修改风控 #1")?.unwrap();
    let r = Risk::load(&c, &cfg)?;
    assert_eq!(r.effective_add_limit(true, None), AddLimit::Unlimited);
    let (now_, _) = dm(&bot, &mut c, 3, 7, "/add")?.unwrap();
    assert!(now_.contains("当前：同向加仓不限次数"), "{now_}");
    let (st, _) = dm(&bot, &mut c, 4, 7, "/settings")?.unwrap();
    assert!(st.contains("同向加仓不限次数"), "{st}");

    // Fewer adds than without a limit is no step up.
    let (p, _) = dm(&bot, &mut c, 5, 7, "/add 2")?.unwrap();
    assert!(p.contains("不限次数 → 最多加仓 2 次"), "{p}");
    assert!(!p.contains("实盘提醒"), "{p}");

    // By the cash of each buy there is always a limit. A wallet that is followed by net
    // position on its own still has none, and that is said.
    let mut r = Risk::load(&c, &cfg)?;
    r.sizing_mode = SizingMode::TargetCash;
    db::put(&c, "risk", &r)?;
    let (no, k) = dm(&bot, &mut c, 6, 7, "/add on")?.unwrap();
    assert!(no.contains("只有按净持仓跟单"), "{no}");
    assert!(!k.iter().any(|b| b.contains("确认")), "{k:?}");
    let who = w.accounts[0].address.clone();
    let own = WalletRule {
        sizing_mode: Some(SizingMode::TargetNetPosition),
        ratio: Some("0.05".parse()?),
        ..Default::default()
    };
    db::write(&mut c, |c| risk::set_wallet_rule(c, &who, Some(own), now()))?;
    for (id, ask) in [(7, "/add"), (8, "/settings")] {
        let (s, _) = dm(&bot, &mut c, id, 7, ask)?.unwrap();
        assert!(s.contains("1 个单独按净持仓跟的钱包不限次数"), "{ask}：{s}");
    }
    // The same for a change that lifts the limit of that wallet alone.
    let mut r = Risk::load(&c, &cfg)?;
    r.max_adds = 2;
    db::put(&c, "risk", &r)?;
    let mut next = r.clone();
    next.max_adds = 0;
    let hit = r.wallet_rule_impacts(&next, &risk::wallet_rules(&c)?);
    assert_eq!(hit.len(), 1, "{hit:?}");
    assert!(hit[0].1.contains("最多加仓 2 次 → 不限次数"), "{hit:?}");
    Ok(())
}

#[test]
fn new_readonly_aliases_and_tickfix_confirmed_flow() -> Result<()> {
    let mut c = db::memory()?;
    let (mut bot, cfg, _) = follow_bot(&c)?;
    risk::adopt(&c, &cfg, now())?;
    bot.chats.push(42);
    bot.install(&c)?;
    db::put(&c, "live", &true)?;
    db::put(&c, "execution_cash", &"120")?;

    // Read-only aliases work in both group and private chat and match canonical helpers.
    let (bal, _) = tap(&bot, &mut c, 1, 7, "/balance")?.unwrap();
    assert!(bal.contains("确认余额：120 U"), "{bal}");
    let (pos, _) = tap(&bot, &mut c, 2, 7, "/positions")?.unwrap();
    assert!(pos.contains("当前持仓"), "{pos}");
    let (pnl, _) = tap(&bot, &mut c, 3, 7, "/pnl")?.unwrap();
    assert!(pnl.contains("收益与胜率概览"), "{pnl}");
    let (rk, _) = tap(&bot, &mut c, 4, 7, "/risk")?.unwrap();
    assert!(rk.contains("单笔精确跳档还原：关（严格模式）"), "{rk}");
    let (lat, _) = tap(&bot, &mut c, 5, 7, "/latency")?.unwrap();
    assert!(lat.contains("延迟诊断"), "{lat}");
    let (daily, _) = tap(&bot, &mut c, 6, 7, "/daily")?.unwrap();
    assert!(daily.contains("复盘"), "{daily}");

    // `/tickfix` refused in group chat, requires explicit confirmation in private chat.
    let (grp_tf, _) = tap(&bot, &mut c, 7, 7, "/tickfix on")?.unwrap();
    assert!(grp_tf.contains("私信"), "{grp_tf}");
    let (p_tf, k_tf) = dm(&bot, &mut c, 8, 7, "/tickfix on")?.unwrap();
    assert!(p_tf.contains("单笔精确跳档还原"), "{p_tf}");
    assert_eq!(k_tf, ["确认修改风控 #8", "取消"]);
    assert!(!Risk::load(&c, &cfg)?.exact_tick_recovery);
    dm(&bot, &mut c, 9, 7, "确认修改风控 #8")?.unwrap();
    assert!(Risk::load(&c, &cfg)?.exact_tick_recovery);

    // In live mode, `/requote on` clearly warns it runs in read-only shadow mode only.
    let (p_rq, _) = dm(&bot, &mut c, 10, 7, "/requote on")?.unwrap();
    assert!(p_rq.contains("影子"), "{p_rq}");
    Ok(())
}

/// E90–E93 & E95: `/ratio 5% 50 net`, `/tracking`, `/gaps`, `/catchup on|off`, and group guards.
#[test]
fn telegram_net_position_commands_and_group_guards() -> Result<()> {
    let mut c = db::memory()?;
    let (mut bot, cfg, w) = follow_bot(&c)?;
    risk::adopt(&c, &cfg, now())?;
    bot.chats.push(42);
    bot.install(&c)?;
    let wa = w.accounts[0].address.clone();

    // Seed a pre-existing target position so switching via `/ratio 5% 50 net` auto-seeds `waiting_new_round`.
    db::put(
        &c,
        &format!("target:5399200:{wa}"),
        &json!({"up": "1000", "down": "0"}),
    )?;

    // E95: Group chat must refuse write commands `/ratio 5% 50 net` & `/catchup on`,
    // while allowing read-only `/tracking` and `/gaps`.
    let (grp_r, _) = tap(&bot, &mut c, 1, 7, "/ratio 5% 50 net")?.unwrap();
    assert!(grp_r.contains("私信"), "{grp_r}");
    let (grp_c, _) = tap(&bot, &mut c, 2, 7, "/catchup on 45 20")?.unwrap();
    assert!(grp_c.contains("私信"), "{grp_c}");
    let (grp_tr, _) = tap(&bot, &mut c, 3, 7, "/tracking")?.unwrap();
    assert!(grp_tr.contains("净持仓比例跟踪"), "{grp_tr}");
    let (grp_gp, _) = tap(&bot, &mut c, 4, 7, "/gaps")?.unwrap();
    assert!(grp_gp.contains("漏单补齐队列"), "{grp_gp}");

    // E90: `/ratio 5% 8 net` in DM previews & confirms via bound button, switching to TargetNetPosition!
    let (p_net, k_net) = dm(&bot, &mut c, 5, 7, "/ratio 5% 8 net")?.unwrap();
    assert!(
        p_net.contains("按目标实时净持仓") && p_net.contains("5%"),
        "{p_net}"
    );
    assert_eq!(k_net, ["确认修改风控 #5", "取消"]);
    dm(&bot, &mut c, 6, 7, "确认修改风控 #5")?.unwrap();
    let r1 = Risk::load(&c, &cfg)?;
    assert_eq!(r1.sizing_mode, risk::SizingMode::TargetNetPosition);
    assert_eq!(r1.ratio, "0.05".parse()?);
    assert_eq!(r1.max_order, "8".parse()?);

    // Pre-existing target was proactively isolated into `waiting_new_round`!
    let st_seeded =
        crate::net_pos::NetTrackState::load(&c, "5399200", &wa, crate::protocol::Direction::U)?
            .expect("waiting_new_round seeded on /ratio net confirm");
    assert!(st_seeded.waiting_new_round);

    // E91: `/tracking` and `/tracking 5399200` surface live waiting state cleanly.
    let (tr_all, _) = dm(&bot, &mut c, 7, 7, "/tracking")?.unwrap();
    assert!(
        tr_all.contains("5399200") && tr_all.contains("等待新轮"),
        "{tr_all}"
    );
    let (tr_filt, _) = dm(&bot, &mut c, 8, 7, "/tracking 5399200")?.unwrap();
    assert!(tr_filt.contains("5399200"), "{tr_filt}");

    // E92: `/gaps` renders pending GapLots with historical limit & remaining shares.
    let mut st_gap = st_seeded;
    st_gap.waiting_new_round = false;
    st_gap.push_gap(crate::net_pos::GapLot {
        source_fill_id: "tg-gap-1".into(),
        created_ms: now(),
        max_price: "0.51".parse()?,
        remaining_shares: "25".parse()?,
        round_id: 1,
        reason: "盘口高于限价".into(),
        target_qty_at_miss: "1000".parse()?,
        signal: None,
        orders: Vec::new(),
    });
    st_gap.save(&c)?;
    let (gp_txt, _) = dm(&bot, &mut c, 9, 7, "/gaps")?.unwrap();
    assert!(
        gp_txt.contains("5399200") && gp_txt.contains("25") && gp_txt.contains("0.51"),
        "{gp_txt}"
    );

    // E93: `/catchup on 45 5` and `/catchup off` preview + confirm via bound buttons!
    let (p_cu, k_cu) = dm(&bot, &mut c, 10, 7, "/catchup on 45 5")?.unwrap();
    assert!(p_cu.contains("45") && p_cu.contains("5"), "{p_cu}");
    assert_eq!(k_cu, ["确认修改风控 #10", "取消"]);
    dm(&bot, &mut c, 11, 7, "确认修改风控 #10")?.unwrap();
    let r2 = Risk::load(&c, &cfg)?;
    assert!(r2.catchup_enabled);
    assert_eq!(r2.catchup_max_age_ms, 45_000);
    assert_eq!(r2.catchup_max_order, "5".parse()?);

    let (p_off, k_off) = dm(&bot, &mut c, 12, 7, "/catchup off")?.unwrap();
    assert!(p_off.contains("关闭"), "{p_off}");
    assert_eq!(k_off, ["确认修改风控 #12", "取消"]);
    dm(&bot, &mut c, 13, 7, "确认修改风控 #12")?.unwrap();
    assert!(!Risk::load(&c, &cfg)?.catchup_enabled);

    // P1-5: `/catchup on 400` (> 300s) must be refused cleanly without a confirm button.
    let (bad_cu, bad_k) = dm(&bot, &mut c, 14, 7, "/catchup on 400")?.unwrap();
    assert!(bad_cu.contains("300"), "{bad_cu}");
    assert!(!bad_k.iter().any(|b| b.contains("确认")), "{bad_k:?}");

    // P0-2: Rolling back from TargetNetPosition via `/ratio off` and `/fixed 5` both succeed!
    let (p_roff, k_roff) = dm(&bot, &mut c, 15, 7, "/ratio off")?.unwrap();
    assert!(p_roff.contains("关闭按比例跟单"), "{p_roff}");
    assert_eq!(k_roff, ["确认修改风控 #15", "取消"]);
    dm(&bot, &mut c, 16, 7, "确认修改风控 #15")?.unwrap();
    let r3 = Risk::load(&c, &cfg)?;
    assert_eq!(r3.ratio, ZERO);
    assert_eq!(r3.sizing_mode, risk::SizingMode::TargetCash);

    // Re-enable TargetNetPosition and verify `/fixed 5` also rolls back cleanly.
    let (_, k_re) = dm(&bot, &mut c, 17, 7, "/ratio 5% 8 net")?.unwrap();
    assert_eq!(k_re, ["确认修改风控 #17", "取消"]);
    dm(&bot, &mut c, 18, 7, "确认修改风控 #17")?.unwrap();
    assert_eq!(
        Risk::load(&c, &cfg)?.sizing_mode,
        risk::SizingMode::TargetNetPosition
    );
    let (_, k_fx) = dm(&bot, &mut c, 19, 7, "/fixed 5")?.unwrap();
    assert_eq!(k_fx, ["确认修改风控 #19", "取消"]);
    dm(&bot, &mut c, 20, 7, "确认修改风控 #19")?.unwrap();
    let r4 = Risk::load(&c, &cfg)?;
    assert_eq!(r4.ratio, ZERO);
    assert_eq!(r4.fixed, "5".parse()?);
    assert_eq!(r4.sizing_mode, risk::SizingMode::TargetCash);

    Ok(())
}

/// E94: Multi-page partial-delivery retry cursor (`tg_page_cursor:{alert}:{chat}`)
/// resumes cleanly from Page 2 when Page 1 succeeded and Page 2 failed with HTTP 500,
/// NEVER sending Page 1 a second time!
#[tokio::test]
async fn telegram_multipage_partial_delivery_resumes_without_duplicating_page_one() -> Result<()> {
    let mut c = db::memory()?;
    let mut bot = test_bot()?;
    bot.chats = vec![42];
    let lines = (1..=90_u32)
        .map(|n| format!("账户{n:02} 0x{n:040x} · 最近投注 09:00"))
        .collect::<Vec<_>>()
        .join("\n");
    let pages = split_pages(&lines);
    assert_eq!(pages.len(), 2);

    let ok = (200, json!({"ok":true,"result":{"message_id":101}}));
    let fail500 = (
        500,
        json!({"ok":false,"description":"temporary gateway error"}),
    );
    let ok2 = (200, json!({"ok":true,"result":{"message_id":102}}));
    // Attempt 1: Page 1 -> 200 OK, Page 2 -> 500 Fail.
    // Attempt 2: Resumes directly at Page 2 -> 200 OK (ONLY 3 total HTTP requests, NOT 4!).
    let (base, task) = server(vec![ok, fail500, ok2]).await?;
    bot.base = base;
    bot.install(&c)?;
    let alert_id = format!("{}:42:99", bot.scope);
    db::emit(&c, &alert_id, "机器人状态", 0, &lines)?;

    // First deliver attempt catches the transient 500 on Page 2, schedules retry, and persists cursor = 1.
    assert!(bot.deliver(&mut c).await?);
    let cursor_key = format!("tg_page_cursor:{alert_id}:42");
    assert_eq!(db::get::<usize>(&c, &cursor_key)?, Some(1));

    // Reset due_ms to 0 so retry runs immediately.
    c.execute(
        "UPDATE delivery SET due_ms=0 WHERE alert=? AND chat=42",
        params![alert_id],
    )?;
    assert!(bot.deliver(&mut c).await?);
    assert_eq!(db::get::<usize>(&c, &cursor_key)?, None);

    let sent = task.await?;
    assert_eq!(
        sent.len(),
        3,
        "must send Page1(ok), Page2(500), Page2(ok) — NEVER duplicate Page1!"
    );
    assert!(sent[0]["text"].as_str().unwrap().contains("（第 1/2 页）"));
    assert!(sent[1]["text"].as_str().unwrap().contains("（第 2/2 页）"));
    assert!(sent[2]["text"].as_str().unwrap().contains("（第 2/2 页）"));
    Ok(())
}

/// Scenarios 110, 111, 112, 113, 115:
/// `/wratios`, `/wratio <target>` (group + DM read-only), `/wratio <target> 10%` (DM confirmed),
/// `/wratio <target> default` preserving other independent rules, duplicate username refusal
/// listing full EIP-55 candidate addresses, mixed-case address normalization, group write block,
/// and concurrent Web ↔ Telegram stale-revision conflict rejection!
#[test]
fn telegram_wallet_ratio_commands_and_disambiguation_scenarios_110_115() -> Result<()> {
    let mut c = db::memory()?;
    let mut cfg = Config::load("config.json")?;
    cfg.cash = "1000".parse()?;
    cfg.fixed = "50".parse()?;
    cfg.ratio = "0.05".parse()?;
    cfg.max_order = "100".parse()?;
    cfg.max_market = "200".parse()?;
    cfg.loss = "500".parse()?;
    let wa = "0x1111111111111111111111111111111111111111".to_owned();
    let wa_eip55 = crate::units::checksum_address(&wa)?;
    let wb = "0x2222222222222222222222222222222222222222".to_owned();
    let wc = "0x3333333333333333333333333333333333333333".to_owned();
    let mut w = Watchlist::load("watchlist.json")?;
    w.accounts = vec![
        crate::config::Account {
            address: wa.clone(),
            name: "UniqueAlpha".into(),
            group: "original9".into(),
            paper_signal: true,
        },
        crate::config::Account {
            address: wb.clone(),
            name: "DupTrader".into(),
            group: "original9".into(),
            paper_signal: true,
        },
        crate::config::Account {
            address: wc.clone(),
            name: "DupTrader".into(),
            group: "original9".into(),
            paper_signal: true,
        },
    ];
    let mut r = Risk::of(&cfg);
    r.ratio = "0.05".parse()?;
    r.sizing_mode = risk::SizingMode::TargetNetPosition;
    db::put(&c, "risk", &r)?;
    crate::monitor::Graph::new(&w.accounts).save(&c)?;
    risk::set_wallet_rule(
        &c,
        &wa,
        Some(risk::WalletRule {
            max_price: Some("0.75".parse()?),
            daily_loss: Some("80".parse()?),
            ..Default::default()
        }),
        now(),
    )?;

    let mut bot = test_bot()?;
    bot.chats = vec![7, -100];
    bot.users = vec![7];
    bot.poll = true;
    bot.settings = Some(Arc::new((cfg.clone(), w.clone())));
    bot.install(&c)?;

    // Group read-only `/wratios` and `/wratio UniqueAlpha` succeed, while group write is refused!
    let grp_list = json!({"update_id":1,"message":{"chat":{"id":-100,"type":"supergroup"},"message_id":1,"from":{"id":7},"text":"/wratios"}});
    assert!(bot.handle(&mut c, &grp_list)?);
    let grp1_key = format!("{}:-100:1", bot.scope);
    let reply_list: String = c.query_row(
        "SELECT body FROM alerts WHERE id=?1 OR substr(id,1,length(?1)+1)=?1||':'",
        [&grp1_key],
        |row| row.get(0),
    )?;
    assert!(
        reply_list.contains("UniqueAlpha") && reply_list.contains("5%（全局）"),
        "{reply_list}"
    );

    let grp_write = json!({"update_id":2,"message":{"chat":{"id":-100,"type":"supergroup"},"message_id":2,"from":{"id":7},"text":"/wratio UniqueAlpha 10%"}});
    assert!(bot.handle(&mut c, &grp_write)?);
    let grp2_key = format!("{}:-100:2", bot.scope);
    let reply_gw: String = c.query_row(
        "SELECT body FROM alerts WHERE id=?1 OR substr(id,1,length(?1)+1)=?1||':'",
        [&grp2_key],
        |row| row.get(0),
    )?;
    assert!(reply_gw.contains("私信"), "{reply_gw}");

    // Scenario 112: Duplicate username `DupTrader` MUST be refused listing both full candidate addresses!
    let (dup_txt, dup_kb) = dm(&bot, &mut c, 10, 7, "/wratio DupTrader 10%")?.unwrap();
    assert!(
        dup_txt.contains("同名")
            && dup_txt.contains(&crate::units::checksum_address(&wb)?)
            && dup_txt.contains(&crate::units::checksum_address(&wc)?),
        "{dup_txt}"
    );
    assert!(!dup_kb.iter().any(|b| b.contains("确认")), "{dup_kb:?}");

    // Scenario 99: `ratio = 0` refused cleanly without confirm button.
    let (zero_txt, zero_kb) = dm(&bot, &mut c, 11, 7, "/wratio UniqueAlpha 0%")?.unwrap();
    assert!(zero_txt.contains("不能为 0"), "{zero_txt}");
    assert!(!zero_kb.iter().any(|b| b.contains("确认")), "{zero_kb:?}");

    // Scenario 110 + 113: DM `/wratio <mixed-case EIP-55> 10%` previews & confirms cleanly, preserving max_price/daily_loss!
    let (pv_txt, pv_kb) = dm(&bot, &mut c, 12, 7, &format!("/wratio {wa_eip55} 10%"))?.unwrap();
    assert!(pv_txt.contains("5%（全局） → 10%（独立）"), "{pv_txt}");
    assert_eq!(pv_kb, ["确认修改单钱包比例 #12", "取消"]);
    let (ok_txt, _) = dm(&bot, &mut c, 13, 7, "确认修改单钱包比例 #12")?.unwrap();
    assert!(ok_txt.contains("已保存"), "{ok_txt}");
    let rules_after = risk::wallet_rules(&c)?;
    assert_eq!(
        rules_after.len(),
        1,
        "must normalize to canonical lowercase key"
    );
    let ra = rules_after.get(&wa).unwrap();
    assert_eq!(ra.ratio, Some("0.1".parse()?));
    assert_eq!(ra.max_price, Some("0.75".parse()?));
    assert_eq!(ra.daily_loss, Some("80".parse()?));

    // Scenario 111: Concurrent Web edit between Telegram preview and Telegram confirm MUST reject stale confirm!
    let (_, k_stale) = dm(&bot, &mut c, 14, 7, "/wratio UniqueAlpha 3%")?.unwrap();
    assert_eq!(k_stale, ["确认修改单钱包比例 #14", "取消"]);
    // Simulate Web Console saving 8% concurrently while Telegram awaits confirmation.
    let cur_rev = risk::wallet_ratio_revision(&c, &cfg)?;
    risk::set_wallet_ratio_checked(
        &c,
        &cfg,
        &wa,
        Some("0.08".parse()?),
        "next_trade",
        &cur_rev,
        "网页控制台",
        now(),
    )?;
    let (conflict_txt, _) = dm(&bot, &mut c, 15, 7, "确认修改单钱包比例 #14")?.unwrap();
    assert!(
        conflict_txt.contains("没有保存") && conflict_txt.contains("其他窗口或设备修改"),
        "{conflict_txt}"
    );
    assert_eq!(
        risk::wallet_rules(&c)?.get(&wa).unwrap().ratio,
        Some("0.08".parse()?),
        "Web's 8% must NOT be overwritten by stale Telegram confirm"
    );

    // Scenario 101 via Telegram: `/wratio UniqueAlpha default` clears ONLY `ratio`, keeping `max_price=0.75` and `daily_loss=80`!
    let (rst_pv, rst_kb) = dm(&bot, &mut c, 16, 7, "/wratio UniqueAlpha default")?.unwrap();
    assert!(rst_pv.contains("8%（独立） → 5%（全局）"), "{rst_pv}");
    assert_eq!(rst_kb, ["确认修改单钱包比例 #16", "取消"]);
    let (rst_ok, _) = dm(&bot, &mut c, 17, 7, "确认修改单钱包比例 #16")?.unwrap();
    assert!(rst_ok.contains("已保存"), "{rst_ok}");
    let ra2 = risk::wallet_rules(&c)?.get(&wa).cloned().unwrap();
    assert_eq!(ra2.ratio, None);
    assert_eq!(ra2.max_price, Some("0.75".parse()?));
    assert_eq!(ra2.daily_loss, Some("80".parse()?));

    // Read-only `/wratio UniqueAlpha` shows inherited global 5%.
    let (detail_txt, _) = dm(&bot, &mut c, 18, 7, "/wratio UniqueAlpha")?.unwrap();
    assert!(
        detail_txt.contains("5%（全局）") && detail_txt.contains("0.75"),
        "{detail_txt}"
    );

    Ok(())
}

/// A fixed amount follows no ratio. What a ratio would be a ratio of is not named with it,
/// in the list, for the wallet alone, or where a change of it is asked to be confirmed.
#[test]
fn a_fixed_amount_is_shown_without_what_a_ratio_is_of() -> Result<()> {
    let mut c = db::memory()?;
    let cfg = Config::load("config.json")?;
    let fixed = "0x1111111111111111111111111111111111111111".to_owned();
    let follows = "0x2222222222222222222222222222222222222222".to_owned();
    let mut w = Watchlist::load("watchlist.json")?;
    w.accounts = [(&fixed, "FixedOne"), (&follows, "RatioOne")]
        .map(|(address, name)| crate::config::Account {
            address: address.clone(),
            name: name.into(),
            group: "original9".into(),
            paper_signal: true,
        })
        .to_vec();
    let mut r = Risk::of(&cfg);
    r.ratio = "0.05".parse()?;
    r.sizing_mode = risk::SizingMode::TargetNetPosition;
    db::put(&c, "risk", &r)?;
    crate::monitor::Graph::new(&w.accounts).save(&c)?;
    let own = risk::WalletRule {
        fixed: Some("40".parse()?),
        ..Default::default()
    };
    risk::set_wallet_rule(&c, &fixed, Some(own), now())?;
    let by = "（按目标实时净持仓比例）";

    let list = wallet_ratios_page(&c, &cfg, &w, now())?;
    assert!(
        list.contains(&format!("全局默认：5%（全局）{by}\n")),
        "{list}"
    );
    assert!(list.contains("生效：固定 40 U（单钱包固定） · "), "{list}");
    assert!(list.contains(&format!("生效：5%（全局）{by}\n")), "{list}");
    let alone = wallet_ratio_detail_page(&c, &cfg, &w, "FixedOne", now())?;
    assert!(
        alone.contains("当前生效：固定 40 U（单钱包固定）\n全局默认：5%（全局）\n"),
        "{alone}"
    );
    let other = wallet_ratio_detail_page(&c, &cfg, &w, "RatioOne", now())?;
    assert!(
        other.contains(&format!("当前生效：5%（全局）{by}\n")),
        "{other}"
    );

    // With the global amount fixed as well, nothing follows a ratio.
    r.ratio = ZERO;
    r.sizing_mode = risk::SizingMode::TargetCash;
    db::put(&c, "risk", &r)?;
    let list = wallet_ratios_page(&c, &cfg, &w, now())?;
    assert!(list.contains("全局默认：固定 5 U（全局固定）\n"), "{list}");
    assert!(!list.contains("比例）"), "{list}");

    // A ratio in place of the fixed amount: the change names what the ratio is of. Back
    // to the global fixed amount it names none.
    let mut bot = test_bot()?;
    bot.chats = vec![7];
    bot.users = vec![7];
    bot.poll = true;
    bot.settings = Some(Arc::new((cfg.clone(), w.clone())));
    bot.install(&c)?;
    let (asked, _) = dm(&bot, &mut c, 1, 7, "/wratio FixedOne 5%")?.unwrap();
    assert!(
        asked
            .contains("跟单比例：固定 40 U（单钱包固定） → 5%（独立）\n计算口径：按目标金额比例\n"),
        "{asked}"
    );
    let (saved, _) = dm(&bot, &mut c, 2, 7, "确认修改单钱包比例 #1")?.unwrap();
    assert!(saved.contains("已保存"), "{saved}");
    let (back, _) = dm(&bot, &mut c, 3, 7, "/wratio FixedOne default")?.unwrap();
    assert!(
        back.contains(
            "跟单比例：5%（独立） → 固定 5 U（全局固定）\n计算口径：固定金额，不按比例\n"
        ),
        "{back}"
    );
    Ok(())
}

#[test]
fn switches_menu_and_toggles_cover_all_four_switches_with_confirmation_and_group_guards()
-> Result<()> {
    let mut c = db::memory()?;
    let cfg = Config::load("config.json")?;
    let w = Watchlist::load("watchlist.json")?;
    risk::adopt(&c, &cfg, now())?;
    let mut bot = test_bot()?.with_settings(cfg.clone(), w);
    bot.chats = vec![42, 7];
    bot.users = vec![7];
    bot.install(&c)?;

    let submenu = [
        "开关：漏单补齐",
        "开关：补齐按当前价",
        "开关：确认后自动补单",
        "开关：跟被动挂单",
        "开关：多地址独立跟单",
        "返回主菜单",
    ];

    // 1. Group chat: `/switches` shows read-only status (no submenu keyboard), and ALL write
    // commands / buttons are refused in group chats.
    let (grp_panel, grp_keys) = tap(&bot, &mut c, 1, 7, "/switches")?.unwrap();
    assert!(
        grp_panel.contains("跟单开关面板") && grp_panel.contains("私信"),
        "{grp_panel}"
    );
    assert!(grp_keys.contains(&"跟单开关".to_owned()), "{grp_keys:?}");
    for (id, cmd) in [
        (2, "/catchup_price on"),
        (3, "/autosync off"),
        (4, "/maker on"),
        (5, "开关：漏单补齐"),
        (6, "开关：补齐按当前价"),
        (7, "开关：确认后自动补单"),
        (8, "开关：跟被动挂单"),
        (9, "开关：多地址独立跟单"),
    ] {
        let (reply, _) = tap(&bot, &mut c, id, 7, cmd)?.unwrap();
        assert!(reply.contains("私信"), "{cmd}: {reply}");
    }
    let r0 = Risk::load(&c, &cfg)?;
    assert!(!r0.catchup_enabled);
    assert!(!r0.catchup_use_current_limit);
    assert!(r0.auto_sync_in_flight);
    assert!(!r0.follow_maker_buys);
    assert_eq!(r0.copy_mode, risk::CopyMode::SingleLeader);

    // 2. Private chat: tapping `跟单开关` opens the live status panel + 6-button submenu keyboard.
    let (panel0, kb0) = dm(&bot, &mut c, 10, 7, "跟单开关")?.unwrap();
    assert!(
        panel0.contains("漏单补齐（/catchup）：⚪ 已关闭")
            && panel0.contains("补齐按当前价（/catchup_price）：⚪ 已关闭")
            && panel0.contains("确认后自动补单（/autosync）：🟢 已开启")
            && panel0.contains("跟被动挂单（/maker）：⚪ 已关闭")
            && panel0.contains("多地址独立跟单（/mode）：⚪ 已关闭"),
        "{panel0}"
    );
    assert_eq!(kb0, submenu);

    // 3. One-tap toggle all 5 switches via submenu buttons + bound 60s confirmation!
    let (p1, k1) = dm(&bot, &mut c, 11, 7, "开关：漏单补齐")?.unwrap();
    assert!(p1.contains("净持仓漏单补齐"), "{p1}");
    assert_eq!(k1, ["确认修改风控 #11", "取消"]);
    dm(&bot, &mut c, 12, 7, "确认修改风控 #11")?.unwrap();
    assert!(Risk::load(&c, &cfg)?.catchup_enabled);

    let (p2, k2) = dm(&bot, &mut c, 13, 7, "开关：补齐按当前价")?.unwrap();
    assert!(p2.contains("漏单补齐按当前价上限"), "{p2}");
    assert_eq!(k2, ["确认修改风控 #13", "取消"]);
    dm(&bot, &mut c, 14, 7, "确认修改风控 #13")?.unwrap();
    assert!(Risk::load(&c, &cfg)?.catchup_use_current_limit);

    let (p3, k3) = dm(&bot, &mut c, 15, 7, "开关：确认后自动补单")?.unwrap();
    assert!(p3.contains("确认后自动补在途漏单"), "{p3}");
    assert_eq!(k3, ["确认修改风控 #15", "取消"]);
    dm(&bot, &mut c, 16, 7, "确认修改风控 #15")?.unwrap();
    assert!(!Risk::load(&c, &cfg)?.auto_sync_in_flight);

    let (p4, k4) = dm(&bot, &mut c, 17, 7, "开关：跟被动挂单")?.unwrap();
    assert!(p4.contains("跟随被动挂单买入"), "{p4}");
    assert_eq!(k4, ["确认修改风控 #17", "取消"]);
    dm(&bot, &mut c, 18, 7, "确认修改风控 #17")?.unwrap();
    assert!(Risk::load(&c, &cfg)?.follow_maker_buys);

    let (p5, k5) = dm(&bot, &mut c, 19, 7, "开关：多地址独立跟单")?.unwrap();
    assert!(p5.contains("多地址独立（各买各卖）"), "{p5}");
    assert_eq!(k5, ["确认修改风控 #19", "取消"]);
    dm(&bot, &mut c, 20, 7, "确认修改风控 #19")?.unwrap();
    assert_eq!(Risk::load(&c, &cfg)?.copy_mode, risk::CopyMode::Independent);

    // 4. `/switches` now reflects all 5 toggled states, and `返回主菜单` restores main keyboard.
    let (panel1, kb1) = dm(&bot, &mut c, 21, 7, "/switches")?.unwrap();
    assert!(
        panel1.contains("漏单补齐（/catchup）：🟢 已开启")
            && panel1.contains("补齐按当前价（/catchup_price）：🟢 已开启")
            && panel1.contains("确认后自动补单（/autosync）：⚪ 已关闭")
            && panel1.contains("跟被动挂单（/maker）：🟢 已开启")
            && panel1.contains("多地址独立跟单（/mode）：🟢 已开启"),
        "{panel1}"
    );
    assert_eq!(kb1, submenu);

    // Tapping `开关：多地址独立跟单` again switches back to SingleLeader cleanly.
    let (p5_off, k5_off) = dm(&bot, &mut c, 22, 7, "开关：多地址独立跟单")?.unwrap();
    assert!(p5_off.contains("单地址优先（先到先跟）"), "{p5_off}");
    assert_eq!(k5_off, ["确认修改风控 #22", "取消"]);
    dm(&bot, &mut c, 23, 7, "确认修改风控 #22")?.unwrap();
    assert_eq!(
        Risk::load(&c, &cfg)?.copy_mode,
        risk::CopyMode::SingleLeader
    );

    let (back_txt, back_kb) = dm(&bot, &mut c, 24, 7, "返回主菜单")?.unwrap();
    assert!(back_txt.contains("已返回主菜单"), "{back_txt}");
    assert!(back_kb.contains(&"跟单开关".to_owned()), "{back_kb:?}");

    // 5. Direct slash commands (`/catchup_price off`, `/autosync on`, `/maker off`) + no-op guard.
    let (noop, noop_kb) = dm(&bot, &mut c, 25, 7, "/maker on")?.unwrap();
    assert!(noop.contains("已经是开启状态"), "{noop}");
    assert!(!noop_kb.iter().any(|b| b.contains("确认")));

    let (_, k_off1) = dm(&bot, &mut c, 26, 7, "/catchup_price off")?.unwrap();
    assert_eq!(k_off1, ["确认修改风控 #26", "取消"]);
    dm(&bot, &mut c, 27, 7, "确认修改风控 #26")?.unwrap();

    let (_, k_on2) = dm(&bot, &mut c, 28, 7, "/autosync on")?.unwrap();
    assert_eq!(k_on2, ["确认修改风控 #28", "取消"]);
    dm(&bot, &mut c, 29, 7, "确认修改风控 #28")?.unwrap();

    let (_, k_off3) = dm(&bot, &mut c, 30, 7, "/maker off")?.unwrap();
    assert_eq!(k_off3, ["确认修改风控 #30", "取消"]);
    dm(&bot, &mut c, 31, 7, "确认修改风控 #30")?.unwrap();

    let r_end = Risk::load(&c, &cfg)?;
    assert!(!r_end.catchup_use_current_limit);
    assert!(r_end.auto_sync_in_flight);
    assert!(!r_end.follow_maker_buys);
    Ok(())
}

/// `/ioc on` writes out what changes and what does not before anything is saved, and
/// only the button saves it. A group chat changes nothing, like every other setting.
#[test]
fn ioc_buys_are_turned_on_and_off_in_a_private_chat_after_a_confirmation() -> Result<()> {
    let mut c = db::memory()?;
    let cfg = Config::load("config.json")?;
    let w = Watchlist::load("watchlist.json")?;
    risk::adopt(&c, &cfg, now())?;
    let mut bot = test_bot()?.with_settings(cfg.clone(), w);
    bot.chats = vec![42, 7];
    bot.users = vec![7];
    bot.install(&c)?;
    assert!(
        !Risk::load(&c, &cfg)?.ioc_buys,
        "all or nothing unless asked for"
    );
    let (refused, _) = tap(&bot, &mut c, 1, 7, "/ioc on")?.unwrap();
    assert!(refused.contains("私信"), "{refused}");
    assert!(!Risk::load(&c, &cfg)?.ioc_buys);
    // Nothing to change, and no button for it. Nor for a word it does not know.
    let (same, keys) = dm(&bot, &mut c, 2, 7, "/ioc off")?.unwrap();
    assert!(same.contains("已经是 FOK"), "{same}");
    assert!(!keys.iter().any(|b| b.contains("确认")), "{keys:?}");
    let (unknown, keys) = dm(&bot, &mut c, 3, 7, "/ioc maybe")?.unwrap();
    assert!(unknown.contains("无法识别：maybe"), "{unknown}");
    assert!(!keys.iter().any(|b| b.contains("确认")), "{keys:?}");
    let (panel, _) = dm(&bot, &mut c, 4, 7, "/switches")?.unwrap();
    assert!(
        panel.contains("买单部分成交（/ioc）：⚪ 已关闭（默认，FOK：整单成交或整单取消）"),
        "{panel}"
    );
    let (preview, keys) = dm(&bot, &mut c, 5, 7, "/ioc on")?.unwrap();
    for part in [
        "实盘买单改用 IOC（可部分成交）前的核对：",
        "实盘买单的订单类型：FOK（不能全部成交就整单取消） → IOC（能成交多少算多少，剩下的取消）",
        "每一份的成交价仍不超过这一单签名的限价",
        "卖单仍是整单成交或整单取消",
        "没买到的部分不会自己补上",
        "开着漏单补齐（/catchup）时",
        "同一场之后的买入算同向加仓",
        "部分成交是正常结果，不再因此暂停开仓",
        "模拟盘不受影响",
    ] {
        assert!(preview.contains(part), "{part}: {preview}");
    }
    assert_eq!(keys, ["确认修改风控 #5", "取消"]);
    assert!(
        !Risk::load(&c, &cfg)?.ioc_buys,
        "nothing is saved before the button"
    );
    dm(&bot, &mut c, 6, 7, "确认修改风控 #5")?.unwrap();
    assert!(Risk::load(&c, &cfg)?.ioc_buys);
    let (panel, _) = dm(&bot, &mut c, 7, 7, "/switches")?.unwrap();
    assert!(
        panel.contains("买单部分成交（/ioc）：🟢 已开启（IOC：能成交多少算多少）"),
        "{panel}"
    );
    let (same, keys) = dm(&bot, &mut c, 8, 7, "/ioc on")?.unwrap();
    assert!(same.contains("已经是 IOC"), "{same}");
    assert!(!keys.iter().any(|b| b.contains("确认")), "{keys:?}");
    // Alone it turns to the other type, here back to the default.
    let (back, keys) = dm(&bot, &mut c, 9, 7, "/ioc")?.unwrap();
    assert!(
        back.contains(
            "实盘买单的订单类型：IOC（能成交多少算多少，剩下的取消） → FOK（不能全部成交就整单取消）"
        ) && back.contains("部分成交重新按异常处理"),
        "{back}"
    );
    assert_eq!(keys, ["确认修改风控 #9", "取消"]);
    dm(&bot, &mut c, 10, 7, "确认修改风控 #9")?.unwrap();
    assert!(!Risk::load(&c, &cfg)?.ioc_buys);
    Ok(())
}

/// `/final on` writes out what changes, what stays and what the worst case is before
/// anything is saved, and only the button saves it. A group chat changes nothing. Where
/// the configured depth is the least there is already, there is nothing to turn on.
#[test]
fn a_final_block_counts_sooner_only_after_a_confirmation_in_a_private_chat() -> Result<()> {
    let mut c = db::memory()?;
    let cfg = Config::load("config.json")?;
    assert_eq!(cfg.blocks, 3);
    let w = Watchlist::load("watchlist.json")?;
    risk::adopt(&c, &cfg, now())?;
    let mut bot = test_bot()?.with_settings(cfg.clone(), w.clone());
    bot.chats = vec![42, 7];
    bot.users = vec![7];
    bot.install(&c)?;
    assert!(!Risk::load(&c, &cfg)?.final_sooner, "off unless asked for");
    let (refused, _) = tap(&bot, &mut c, 1, 7, "/final on")?.unwrap();
    assert!(refused.contains("私信"), "{refused}");
    assert!(!Risk::load(&c, &cfg)?.final_sooner);
    // Nothing to change, and no button for it. Nor for a word it does not know.
    let (same, keys) = dm(&bot, &mut c, 2, 7, "/final off")?.unwrap();
    assert!(same.contains("已经按固定的确认区块数算"), "{same}");
    assert!(!keys.iter().any(|b| b.contains("确认修改")), "{keys:?}");
    let (unknown, keys) = dm(&bot, &mut c, 3, 7, "/final maybe")?.unwrap();
    assert!(unknown.contains("无法识别：maybe"), "{unknown}");
    assert!(!keys.iter().any(|b| b.contains("确认修改")), "{keys:?}");
    let (panel, _) = dm(&bot, &mut c, 4, 7, "/switches")?.unwrap();
    assert!(
        panel.contains("确认加快（/final）：⚪ 已关闭（默认，固定等 3 个确认区块）"),
        "{panel}"
    );
    let (preview, keys) = dm(&bot, &mut c, 5, 7, "/final on")?.unwrap();
    for part in [
        "开启确认加快（按链上最终确认）前的核对：",
        "自己订单和执行钱包的确认方式：按固定的确认区块数 → 按链上最终确认（至少低于最新区块 2 个）",
        "并且至少低于最新区块 2 个；现在是固定等 3 个区块",
        "通常早 1 个区块",
        "跟单对象的成交记录、余额与资金监控、启动前检查仍按固定的 3 个确认区块",
        "节点正在限流时，照旧按 3 个区块算",
        "只在订单刚发出、或成交后等钱包核对的时候，每次核对多问节点 1 次，平时不多问",
        "相当于只等 2 个区块，也就是实盘本来允许的最低确认数",
        "模拟盘不受影响",
    ] {
        assert!(preview.contains(part), "{part}: {preview}");
    }
    assert_eq!(keys, ["确认修改风控 #5", "取消"]);
    assert!(
        !Risk::load(&c, &cfg)?.final_sooner,
        "nothing is saved before the button"
    );
    dm(&bot, &mut c, 6, 7, "确认修改风控 #5")?.unwrap();
    assert!(Risk::load(&c, &cfg)?.final_sooner);
    assert!(Risk::final_counts_sooner(&c)?);
    let (panel, _) = dm(&bot, &mut c, 7, 7, "/switches")?.unwrap();
    assert!(
        panel.contains("确认加快（/final）：🟢 已开启（按链上最终确认，至少低于最新区块 2 个）"),
        "{panel}"
    );
    let (settings, _) = dm(&bot, &mut c, 8, 7, "/settings")?.unwrap();
    assert!(
        settings.contains("确认加快开（按链上最终确认）"),
        "{settings}"
    );
    let (same, keys) = dm(&bot, &mut c, 9, 7, "/final on")?.unwrap();
    assert!(same.contains("已经按链上最终确认算"), "{same}");
    assert!(!keys.iter().any(|b| b.contains("确认修改")), "{keys:?}");
    // Alone it turns to the other way, here back to the default.
    let (back, keys) = dm(&bot, &mut c, 10, 7, "/final")?.unwrap();
    assert!(
        back.contains(
            "自己订单和执行钱包的确认方式：按链上最终确认（至少低于最新区块 2 个） → 按固定的确认区块数"
        ) && back.contains("恢复按固定的 3 个确认区块算，不再多问节点"),
        "{back}"
    );
    assert_eq!(keys, ["确认修改风控 #10", "取消"]);
    dm(&bot, &mut c, 11, 7, "确认修改风控 #10")?.unwrap();
    assert!(!Risk::load(&c, &cfg)?.final_sooner);
    assert!(!Risk::final_counts_sooner(&c)?);
    // Two blocks are the least a block may stand below the tip either way.
    let mut least = cfg.clone();
    least.blocks = 2;
    let mut c = db::memory()?;
    risk::adopt(&c, &least, now())?;
    let mut bot = test_bot()?.with_settings(least.clone(), w);
    bot.chats = vec![7];
    bot.users = vec![7];
    bot.install(&c)?;
    let (no_use, keys) = dm(&bot, &mut c, 1, 7, "/final on")?.unwrap();
    assert!(
        no_use.contains("现在的确认区块数已经是 2 个") && no_use.contains("不用打开"),
        "{no_use}"
    );
    assert!(!keys.iter().any(|b| b.contains("确认修改")), "{keys:?}");
    assert!(!Risk::load(&c, &least)?.final_sooner);
    Ok(())
}

/// `/ahead on` says what it costs before anything is saved, and only the button saves
/// it. A group chat changes nothing but may read the page. `/ahead` alone, or with a
/// day, is the page and never a switch.
#[test]
fn what_is_pushed_ahead_is_recorded_only_after_a_confirmation_in_a_private_chat() -> Result<()> {
    let mut c = db::memory()?;
    let cfg = Config::load("config.json")?;
    let w = Watchlist::load("watchlist.json")?;
    risk::adopt(&c, &cfg, now())?;
    let mut bot = test_bot()?.with_settings(cfg.clone(), w);
    bot.chats = vec![42, 7];
    bot.users = vec![7];
    bot.install(&c)?;
    assert!(!Risk::watches_ahead(&c)?, "off unless asked for");
    let (refused, _) = tap(&bot, &mut c, 1, 7, "/ahead on")?.unwrap();
    assert!(refused.contains("私信"), "{refused}");
    assert!(!Risk::watches_ahead(&c)?);
    // The page can be read anywhere and changes nothing.
    let (page, keys) = tap(&bot, &mut c, 2, 7, "/ahead")?.unwrap();
    assert!(
        page.contains("提前看 · 今天") && page.contains("【开关】关。发 /ahead on 打开"),
        "{page}"
    );
    assert!(!keys.iter().any(|b| b.contains("确认修改")), "{keys:?}");
    let (old, _) = dm(&bot, &mut c, 3, 7, "/ahead 昨天")?.unwrap();
    assert!(old.contains("提前看 · 昨天"), "{old}");
    let (unknown, keys) = dm(&bot, &mut c, 4, 7, "/ahead maybe")?.unwrap();
    assert!(unknown.contains("看不懂这个日期"), "{unknown}");
    assert!(!keys.iter().any(|b| b.contains("确认修改")), "{keys:?}");
    // Nothing to change, and no button for it.
    let (same, keys) = dm(&bot, &mut c, 5, 7, "/ahead off")?.unwrap();
    assert!(same.contains("提前看已经关着"), "{same}");
    assert!(!keys.iter().any(|b| b.contains("确认修改")), "{keys:?}");
    let nodes = ["node.example", "other.example"];
    db::put(&c, crate::ahead::NODES, &nodes)?;
    let (panel, _) = dm(&bot, &mut c, 6, 7, "/switches")?.unwrap();
    assert!(
        panel.contains("8. 提前看（/ahead）：⚪ 已关闭（默认）\n"),
        "{panel}"
    );
    let (preview, keys) = dm(&bot, &mut c, 7, 7, "/ahead on")?.unwrap();
    for part in [
        "开启提前看（只记录，不下单）前的核对：",
        "提前看（记录节点提前推送的平台结算交易）：关闭 → 开启（只记录，不下单）",
        "只记录，不下单，不改变任何一笔跟单",
        "机器人连到专门为它配置的节点（AHEAD_WSS：node.example、other.example）",
        "BSC_WSS 里的节点不会被用来做这件事",
        "每个节点一天一千多万条、约 30 GB 入站流量",
        "只用免费的、或者包月不限量的节点",
        "不是每个节点都推送",
        "记录保留 7 天",
    ] {
        assert!(preview.contains(part), "{part}: {preview}");
    }
    // It loosens nothing, so it is not asked about twice.
    assert_eq!(keys, ["确认修改风控 #7", "取消"]);
    assert!(
        !Risk::watches_ahead(&c)?,
        "nothing is saved before the button"
    );
    dm(&bot, &mut c, 8, 7, "确认修改风控 #7")?.unwrap();
    assert!(Risk::watches_ahead(&c)?);
    let (panel, _) = dm(&bot, &mut c, 9, 7, "/switches")?.unwrap();
    assert!(
        panel.contains("8. 提前看（/ahead）：🟢 已开启（只记录，不下单）"),
        "{panel}"
    );
    let (settings, _) = dm(&bot, &mut c, 10, 7, "/settings")?.unwrap();
    assert!(settings.contains("提前看开（只记录）"), "{settings}");
    // On, but the bot that records is not running here.
    let (page, _) = dm(&bot, &mut c, 11, 7, "/ahead")?.unwrap();
    assert!(page.contains("【开关】开，但记录没有在运行"), "{page}");
    let (same, keys) = dm(&bot, &mut c, 12, 7, "/ahead on")?.unwrap();
    assert!(same.contains("提前看已经开着"), "{same}");
    assert!(!keys.iter().any(|b| b.contains("确认修改")), "{keys:?}");
    let (back, keys) = dm(&bot, &mut c, 13, 7, "/ahead off")?.unwrap();
    assert!(
        back.contains("提前看（记录节点提前推送的平台结算交易）：开启（只记录，不下单） → 关闭")
            && back.contains("已有的记录保留到满 7 天"),
        "{back}"
    );
    assert_eq!(keys, ["确认修改风控 #13", "取消"]);
    dm(&bot, &mut c, 14, 7, "确认修改风控 #13")?.unwrap();
    assert!(!Risk::watches_ahead(&c)?);
    Ok(())
}

/// The watch takes in every pending transaction of the chain and every fill of the
/// venue. A node that bills each message would be used up within a day, so it never
/// falls back on those that the bot works with. Without nodes of its own neither switch
/// can be turned on, and where an older ledger has one on, every page says that nothing
/// runs.
#[test]
fn neither_switch_of_the_watch_is_turned_on_without_nodes_of_its_own() -> Result<()> {
    let mut c = db::memory()?;
    let cfg = Config::load("config.json")?;
    let w = Watchlist::load("watchlist.json")?;
    risk::adopt(&c, &cfg, now())?;
    let mut bot = test_bot()?.with_settings(cfg.clone(), w);
    bot.chats = vec![42, 7];
    bot.users = vec![7];
    bot.install(&c)?;
    let (panel, _) = dm(&bot, &mut c, 1, 7, "/switches")?.unwrap();
    assert!(
        panel.contains("8. 提前看（/ahead）：⚪ 已关闭（默认；打开前要先配置 AHEAD_WSS）"),
        "{panel}"
    );
    let refused = |text: &str, keys: &[String]| {
        for part in [
            "不能打开：没有配置 AHEAD_WSS",
            "不会自动改用 BSC_WSS，免得耗尽按量计费的额度",
            "sudo bash live.sh ahead-nodes",
            "只用免费的、或者包月不限量的节点",
        ] {
            assert!(text.contains(part), "{part}: {text}");
        }
        assert!(!keys.iter().any(|b| b.contains("确认修改")), "{keys:?}");
    };
    for (id, ask) in [(2, "/ahead on"), (3, "/aheadbuy on"), (4, "/aheadbuy")] {
        let (text, keys) = dm(&bot, &mut c, id, 7, ask)?.unwrap();
        refused(&text, &keys);
    }
    // A button from before the program was started without them does nothing either.
    db::put(&c, crate::ahead::NODES, &["node.example"])?;
    for (id, ask) in [(5, "/ahead on"), (6, "/aheadbuy on")] {
        let (_, keys) = dm(&bot, &mut c, id, 7, ask)?.unwrap();
        assert_eq!(keys[0], format!("确认修改风控 #{id}"));
        db::put(&c, crate::ahead::NODES, &Vec::<String>::new())?;
        let press = format!("确认修改风控 #{id}");
        let (text, _) = dm(&bot, &mut c, id + 10, 7, &press)?.unwrap();
        assert!(text.contains("没有配置 AHEAD_WSS"), "{text}");
        assert!(!Risk::watches_ahead(&c)? && !Risk::buys_ahead(&c)?);
        db::put(&c, crate::ahead::NODES, &["node.example"])?;
    }
    // Both were turned on by an older version, which used the nodes of BSC_WSS.
    c.execute("DELETE FROM kv WHERE key=?", [crate::ahead::NODES])?;
    let mut old = Risk::load(&c, &cfg)?;
    (old.ahead_watch, old.ahead_buys) = (true, true);
    db::put(&c, "risk", &old)?;
    let (panel, _) = dm(&bot, &mut c, 20, 7, "/switches")?.unwrap();
    for part in [
        "8. 提前看（/ahead）：🟡 开着，但没配置 AHEAD_WSS（提前看专用的节点），没有在记录",
        "9. 提前下单（/aheadbuy）：🟡 开着，但没配置 AHEAD_WSS，不会提前下单",
    ] {
        assert!(panel.contains(part), "{part}: {panel}");
    }
    let (settings, _) = dm(&bot, &mut c, 21, 7, "/settings")?.unwrap();
    assert!(
        settings.contains("提前下单开（买入没上链就跟），但没配置 AHEAD_WSS，没有在运行"),
        "{settings}"
    );
    for (id, ask) in [(22, "/ahead on"), (23, "/aheadbuy on")] {
        let (text, keys) = dm(&bot, &mut c, id, 7, ask)?.unwrap();
        assert!(
            text.contains("开关已经开着，但没有配置 AHEAD_WSS"),
            "{text}"
        );
        assert!(!keys.iter().any(|b| b.contains("确认修改")), "{keys:?}");
    }
    // They can be turned off all the same.
    let (_, keys) = dm(&bot, &mut c, 24, 7, "/ahead off")?.unwrap();
    assert_eq!(keys[0], "确认修改风控 #24");
    dm(&bot, &mut c, 25, 7, "确认修改风控 #24")?.unwrap();
    assert!(!Risk::watches_ahead(&c)? && !Risk::buys_ahead(&c)?);
    Ok(())
}

/// `/aheadbuy on` says what it risks before anything is saved, and only the button saves
/// it. It turns the record on with it, which its results are read from. `/aheadbuy off`
/// turns the buying off and leaves the record, `/ahead off` turns both off.
#[test]
fn buying_ahead_is_turned_on_only_after_a_confirmation_in_a_private_chat() -> Result<()> {
    let mut c = db::memory()?;
    let cfg = Config::load("config.json")?;
    let w = Watchlist::load("watchlist.json")?;
    risk::adopt(&c, &cfg, now())?;
    let mut bot = test_bot()?.with_settings(cfg.clone(), w);
    bot.chats = vec![42, 7];
    bot.users = vec![7];
    bot.install(&c)?;
    let state = |c: &Connection| -> Result<(bool, bool)> {
        let risk = Risk::load(c, &cfg)?;
        assert_eq!(Risk::buys_ahead(c)?, risk.ahead_buys);
        assert_eq!(Risk::watches_ahead(c)?, risk.ahead_watch || risk.ahead_buys);
        Ok((risk.ahead_watch, risk.ahead_buys))
    };
    let (watch, buy) = (
        "提前看（记录节点提前推送的平台结算交易）：",
        "提前下单（按节点提前推送的平台结算交易）：",
    );
    db::put(&c, crate::ahead::NODES, &["node.example"])?;
    assert_eq!(state(&c)?, (false, false), "off unless asked for");
    let (refused, _) = tap(&bot, &mut c, 1, 7, "/aheadbuy on")?.unwrap();
    assert!(refused.contains("私信"), "{refused}");
    assert_eq!(state(&c)?, (false, false));
    // Nothing to change, and no button for it. Nor for a word it does not know.
    let (same, keys) = dm(&bot, &mut c, 2, 7, "/aheadbuy off")?.unwrap();
    assert!(same.contains("提前下单已经关着（默认）"), "{same}");
    assert!(!keys.iter().any(|b| b.contains("确认修改")), "{keys:?}");
    let (unknown, keys) = dm(&bot, &mut c, 3, 7, "/aheadbuy maybe")?.unwrap();
    assert!(
        unknown.contains("用法：/aheadbuy on 打开提前下单"),
        "{unknown}"
    );
    assert!(!keys.iter().any(|b| b.contains("确认修改")), "{keys:?}");
    let (panel, _) = dm(&bot, &mut c, 4, 7, "/switches")?.unwrap();
    assert!(
        panel.contains("9. 提前下单（/aheadbuy）：⚪ 已关闭（默认，等成交上链再下单）"),
        "{panel}"
    );
    let (preview, keys) = dm(&bot, &mut c, 5, 7, "/aheadbuy on")?.unwrap();
    let (watch_on, buy_on) = (
        format!("{watch}关闭 → 开启（只记录，不下单）"),
        format!("{buy}关闭（等成交上链再下单） → 开启（对方的买入还没上链就跟着下单）"),
    );
    for part in [
        "开启提前下单（对方的买入没上链就跟）前的核对：",
        watch_on.as_str(),
        buy_on.as_str(),
        "不等这笔成交上链就按它下单，用的规则和限额与正常跟单完全一样",
        "这个账号按净持仓比例跟；开着即时跟单；不需要多个账号同向确认；是平台的老合约市场；当时没有别的订单在等结果",
        // As the file has it, nothing is followed by its share and at once.
        "现在的设置下它不会下单：即时跟单没开（发 /instant on）；没有按净持仓比例跟的账号（发 /ratio 5% 这样设置）。可以先打开，条件满足后自动生效。",
        "卖出仍然等成交上链才跟",
        "等这笔成交真的上链时不会再买一次",
        "同时会打开“提前看”，用的是专门为它配置的节点（AHEAD_WSS：node.example），不用 BSC_WSS 里的",
        "上一笔提前下的单还没见到对方的成交上链时，不再提前下第二笔，所以一次最多错一笔",
        "它可能最后没有上链，那时我们已经买了而对方并没有买，已买的不会自动卖出",
        "跟单对象也可以故意让这类交易失败来诱导跟单",
        "当天有 2 笔这样没上链的就自动关掉这个开关并提醒你",
        "它没成交的话，真正上链的那笔只能之后补",
        "这个功能没有在真实平台上试过",
    ] {
        assert!(preview.contains(part), "{part}: {preview}");
    }
    assert!(!preview.contains("实盘提醒"), "{preview}");
    assert_eq!(keys, ["确认修改风控 #5", "取消"]);
    assert_eq!(
        state(&c)?,
        (false, false),
        "nothing is saved before the button"
    );
    dm(&bot, &mut c, 6, 7, "确认修改风控 #5")?.unwrap();
    assert_eq!(state(&c)?, (true, true));
    let (panel, _) = dm(&bot, &mut c, 7, 7, "/switches")?.unwrap();
    assert!(
        panel.contains("8. 提前看（/ahead）：🟢 已开启（记录照常；下不下单看第 9 项）")
            && !panel.contains("已开启（只记录，不下单）")
            && panel.contains("9. 提前下单（/aheadbuy）：🟢 已开启（对方的买入没上链就下单）"),
        "{panel}"
    );
    let (settings, _) = dm(&bot, &mut c, 8, 7, "/settings")?.unwrap();
    assert!(
        settings.contains("提前下单开（买入没上链就跟）") && !settings.contains("提前看开"),
        "{settings}"
    );
    for (id, ask, said) in [
        (9, "/aheadbuy on", "提前下单已经开着"),
        (10, "/ahead on", "提前看已经开着"),
    ] {
        let (same, keys) = dm(&bot, &mut c, id, 7, ask)?.unwrap();
        assert!(same.contains(said), "{same}");
        assert!(!keys.iter().any(|b| b.contains("确认修改")), "{keys:?}");
    }
    // Off, and the record stays.
    let buy_off = format!("{buy}开启（对方的买入还没上链就跟着下单） → 关闭（等成交上链再下单）");
    let (off, keys) = dm(&bot, &mut c, 11, 7, "/aheadbuy off")?.unwrap();
    assert!(
        off.contains("关闭提前下单前的核对：")
            && off.contains(&buy_off)
            && off.contains("已经下的模拟单照常出结果。")
            && off.contains("“提前看”的记录不受影响，要一起关掉请发 /ahead off")
            && !off.contains(watch),
        "{off}"
    );
    assert_eq!(keys, ["确认修改风控 #11", "取消"]);
    dm(&bot, &mut c, 12, 7, "确认修改风控 #11")?.unwrap();
    assert_eq!(state(&c)?, (true, false));
    let (settings, _) = dm(&bot, &mut c, 13, 7, "/settings")?.unwrap();
    assert!(settings.contains("提前看开（只记录）"), "{settings}");
    // Alone it turns to the other way: on again, and the record is on already.
    let (on, keys) = dm(&bot, &mut c, 14, 7, "/aheadbuy")?.unwrap();
    assert!(on.contains(&buy_on) && !on.contains(watch), "{on}");
    assert_eq!(keys, ["确认修改风控 #14", "取消"]);
    dm(&bot, &mut c, 15, 7, "确认修改风控 #14")?.unwrap();
    assert_eq!(state(&c)?, (true, true));
    // The buying needs the record: turning the record off turns both off.
    let (both, keys) = dm(&bot, &mut c, 16, 7, "/ahead off")?.unwrap();
    assert!(
        both.contains("关闭提前看和提前下单前的核对：")
            && both.contains(&format!("{watch}开启（只记录，不下单） → 关闭"))
            && both.contains(&buy_off),
        "{both}"
    );
    assert_eq!(keys, ["确认修改风控 #16", "取消"]);
    dm(&bot, &mut c, 17, 7, "确认修改风控 #16")?.unwrap();
    assert_eq!(state(&c)?, (false, false));
    // Where the settings let it buy, that is said. Real money is warned of once more.
    let mut by_share = Risk::load(&c, &cfg)?;
    by_share.sizing_mode = risk::SizingMode::TargetNetPosition;
    by_share.ratio = "0.02".parse()?;
    by_share.instant_follow = true;
    db::put(&c, "risk", &by_share)?;
    db::put(&c, "live", &true)?;
    let (preview, keys) = dm(&bot, &mut c, 18, 7, "/aheadbuy on")?.unwrap();
    assert!(
        preview.contains("当时没有别的订单在等结果。现在的设置满足这些条件。")
            && !preview.contains("现在的设置下它不会下单")
            && preview.contains("⚠️ 实盘提醒"),
        "{preview}"
    );
    assert_eq!(keys, ["确认修改风控 #18", "取消"]);
    // Turned off with orders that have no result: what becomes of them is said, and
    // how many are not sent yet.
    let mut buying = by_share.clone();
    (buying.ahead_watch, buying.ahead_buys) = (true, true);
    db::put(&c, "risk", &buying)?;
    let order = |c: &Connection, hash: &str, status: &str, source: &str, sent| -> Result<()> {
        c.execute(
            "INSERT INTO intents(id,hash,market,status,source,data) VALUES(?1,?1,?1,?2,?3,'{}')",
            params![hash, status, source],
        )?;
        if sent {
            db::put(c, &format!("transmit:{hash}"), &now())?;
        }
        Ok(())
    };
    for (n, ask) in ["/aheadbuy off", "/ahead off"].into_iter().enumerate() {
        let (off, _) = dm(&bot, &mut c, 30 + n as i64, 7, ask)?.unwrap();
        assert!(
            off.contains("已经判断好、还没发给平台的提前单会作废，不花钱；已经发给平台的收不回来，照常等结果、记账。现在没有这样的单。"),
            "{off}"
        );
    }
    order(&c, "waits", "PENDING", "ahead:0xaa:0xbb:U", false)?;
    order(&c, "sent", "PENDING", "ahead:0xab:0xbb:U", true)?;
    order(&c, "unclear", "UNKNOWN", "ahead:0xac:0xbb:U", true)?;
    // One with its result, and one that was made for a fill on the chain.
    order(&c, "done", "FILLED", "ahead:0xad:0xbb:U", true)?;
    order(&c, "usual", "PENDING", "56:0xae:1", false)?;
    for (n, ask) in ["/aheadbuy off", "/ahead off"].into_iter().enumerate() {
        let (off, _) = dm(&bot, &mut c, 32 + n as i64, 7, ask)?.unwrap();
        assert!(
            off.contains("现在还没发出的 1 笔，已经发出、在等结果的 2 笔。"),
            "{off}"
        );
    }
    // Several accounts have to agree: then one account's buy is not bought with.
    by_share.copy_mode = risk::CopyMode::Quorum;
    db::put(&c, "risk", &by_share)?;
    let (preview, _) = dm(&bot, &mut c, 19, 7, "/aheadbuy on")?.unwrap();
    assert!(
        preview.contains("现在的设置下它不会下单：现在要多个账号同向确认才跟。"),
        "{preview}"
    );
    assert_eq!(state(&c)?, (false, false));
    Ok(())
}

/// Sizes by a share of the leader's position, which is what a wallet's own ratio is of.
fn by_share(c: &Connection, cfg: &Config) -> Result<()> {
    let mut r = Risk::of(cfg);
    r.ratio = "0.02".parse()?;
    r.sizing_mode = risk::SizingMode::TargetNetPosition;
    r.max_order = "50".parse()?;
    r.max_market = "200".parse()?;
    db::put(c, "risk", &r)
}
pub(super) fn own_ratio(c: &Connection, wallet: &str) -> Result<Option<Amount>> {
    Ok(risk::wallet_rules(c)?
        .get(wallet)
        .and_then(|rule| rule.ratio))
}
fn unconfirmed(keys: &[String]) -> bool {
    !keys.iter().any(|key| key.starts_with("确认"))
}
fn one(address: &str, follow: bool) -> Item {
    Item {
        address: address.into(),
        follow,
        name: String::new(),
    }
}
use crate::poly;

#[test]
fn the_clear_button_checks_then_empties_the_follow_list() -> Result<()> {
    let mut c = db::memory()?;
    let (bot, cfg, w) = follow_bot(&c)?;
    let before = follow::list(&c, &cfg, &w)?;
    assert!(before.len() > 1);
    // Checked first: everybody is named, nothing is saved.
    let (reply, keys) = dm(&bot, &mut c, 1, 7, "清空跟单")?.unwrap();
    assert!(
        reply.contains(&format!(
            "\n清空跟单名单前的核对：\n这 {} 个账号全部取消跟单，继续观察：\n",
            before.len()
        )),
        "{reply}"
    );
    for a in &before {
        assert!(reply.contains(a.as_str()), "{a} {reply}");
    }
    assert!(
        reply.ends_with(
            "\n保存后跟单 0 个账号。取消跟单的账号不再开新仓，已有持仓仍跟随它减仓。它们继续观察，各自的比例和风控设置保留，重新跟单时照旧生效。\n60 秒内点“确认清空跟单 #1”保存，点“取消”放弃。"
        ),
        "{reply}"
    );
    assert_eq!(keys, ["确认清空跟单 #1", "取消"]);
    assert_eq!(follow::list(&c, &cfg, &w)?, before);
    assert!(changes(&c)?.is_empty());
    // Its button saves it. The accounts stay in the graph, watched.
    let (reply, _) = dm(&bot, &mut c, 2, 7, &keys[0])?.unwrap();
    assert!(
        reply.ends_with(
            "已保存，下一笔决策起生效。现在跟单 0 个账号。\n要重新跟单：点“添加跟单”，或发 /follow 地址 5%。"
        ),
        "{reply}"
    );
    assert!(follow::list(&c, &cfg, &w)?.is_empty());
    let g = crate::monitor::Graph::load(&c, &w)?;
    for a in &before {
        assert!(g.accounts.contains_key(a), "{a}");
        assert_eq!(follow::has(&c, a)?, Some(false));
    }
    let alert = changes(&c)?;
    assert_eq!(alert.len(), 1);
    assert!(
        alert[0].contains("\n来自 Telegram 私信，下一笔决策起生效")
            && alert[0].contains("取消跟单的账号不再开新仓，已有持仓仍跟随它减仓"),
        "{}",
        alert[0]
    );
    for a in &before {
        assert!(alert[0].contains(a.as_str()), "{a} {}", alert[0]);
    }
    // The button again has nothing waiting, and there is nothing left to empty.
    let (reply, _) = dm(&bot, &mut c, 3, 7, &keys[0])?.unwrap();
    assert!(
        reply.ends_with(
            "没有保存：要先点“清空跟单”或发送 /clear，再在 60 秒内点最新核对消息里的“确认清空跟单”按钮。需要的话请重新发送。"
        ),
        "{reply}"
    );
    let (reply, keys) = dm(&bot, &mut c, 4, 7, "/clear")?.unwrap();
    assert!(
        reply.ends_with(
            "\n清空跟单名单前的核对：\n跟单名单现在是空的。\n没有需要保存的改动：现在没有在跟单的账号。"
        ),
        "{reply}"
    );
    assert!(unconfirmed(&keys), "{keys:?}");
    // The next start keeps it empty: the configuration did not change.
    let configured = follow::configured(&cfg, &w, false);
    follow::adopt(&c, &cfg, &w, &configured, now())?;
    assert!(follow::list(&c, &cfg, &w)?.is_empty());
    Ok(())
}

#[test]
fn an_account_that_cannot_be_taken_off_stays_and_is_named() -> Result<()> {
    let mut c = db::memory()?;
    let (bot, cfg, w) = follow_bot(&c)?;
    let before = follow::list(&c, &cfg, &w)?;
    let stuck = before.iter().next().unwrap().clone();
    // The list was made before this address became the bot's own wallet.
    db::put(&c, "executor", &stuck)?;
    let (reply, keys) = dm(&bot, &mut c, 1, 7, "/clear")?.unwrap();
    assert!(
        reply.contains(&format!(
            "\n这 {} 个账号全部取消跟单，继续观察：\n",
            before.len() - 1
        )),
        "{reply}"
    );
    assert!(
        reply.contains("\n不能取消跟单：")
            && reply.contains(&format!(
                "{stuck}，这是本机器人自己的钱包\n保存后跟单 1 个账号。"
            )),
        "{reply}"
    );
    let (reply, _) = dm(&bot, &mut c, 2, 7, &keys[0])?.unwrap();
    assert!(
        reply.ends_with("已保存，下一笔决策起生效。现在跟单 1 个账号。"),
        "{reply}"
    );
    let list = follow::list(&c, &cfg, &w)?;
    assert_eq!(list.iter().collect::<Vec<_>>(), [&stuck]);
    Ok(())
}

#[test]
fn a_full_list_is_named_whole_and_emptied_in_one_change() -> Result<()> {
    let mut c = db::memory()?;
    let (bot, cfg, w) = follow_bot(&c)?;
    let room = follow::MOST - follow::list(&c, &cfg, &w)?.len();
    let more = (0..room)
        .map(|n| Item {
            address: format!("0x{:040x}", 0xa000 + n),
            follow: true,
            name: format!("账号名字写得比较长的第{n:03}个"),
        })
        .collect::<Vec<_>>();
    let revision = follow::revision(&c, &cfg, &w)?;
    follow::change_checked(&c, &cfg, &w, &more, By::Web, now(), &revision)?;
    let before = follow::list(&c, &cfg, &w)?;
    assert_eq!(before.len(), follow::MOST);
    // More than one message holds: it is sent in pages, with nobody left out.
    let (reply, keys) = dm(&bot, &mut c, 1, 7, "清空跟单")?.unwrap();
    assert!(reply.encode_utf16().count() > MESSAGE_UNITS);
    let pages = split_pages(&reply);
    assert!(
        pages.len() > 1 && pages.len() < MAX_PAGES,
        "{}",
        pages.len()
    );
    for a in &before {
        assert_eq!(
            pages
                .iter()
                .filter(|page| page.contains(a.as_str()))
                .count(),
            1
        );
    }
    assert!(
        pages
            .last()
            .unwrap()
            .contains("\n60 秒内点“确认清空跟单 #1”保存，点“取消”放弃。"),
        "{}",
        pages.last().unwrap()
    );
    assert_eq!(keys, ["确认清空跟单 #1", "取消"]);
    let (reply, _) = dm(&bot, &mut c, 2, 7, &keys[0])?.unwrap();
    assert!(
        reply.contains("已保存，下一笔决策起生效。现在跟单 0 个账号。"),
        "{reply}"
    );
    assert!(follow::list(&c, &cfg, &w)?.is_empty());
    Ok(())
}

#[test]
fn emptying_the_list_takes_its_own_fresh_check_in_a_private_chat() -> Result<()> {
    let mut c = db::memory()?;
    let (bot, cfg, w) = follow_bot(&c)?;
    let before = follow::list(&c, &cfg, &w)?;
    let _ = bot.name.set("Predict_Bot".into());
    let new = "0x00000000000000000000000000000000000000ab";
    // In the group nothing of it works, not even the check.
    for (id, text) in [
        (1, "/clear".to_owned()),
        (2, "清空跟单".to_owned()),
        (3, format!("/only {new} 5%")),
        (4, "确认清空跟单 #1".to_owned()),
        (5, "确认只跟这一个 #3".to_owned()),
        (6, "/unfollow all".to_owned()),
    ] {
        let (reply, _) = tap(&bot, &mut c, id, 7, &text)?.unwrap();
        assert!(
            reply.ends_with("跟单名单只能在和机器人的私信里修改，请私信机器人。"),
            "{text} {reply}"
        );
    }
    // Each of these asks for the whole list.
    for (id, text) in [
        (11, "/clear"),
        (12, "/clear all"),
        (13, "/unfollow all"),
        (14, "/unfollow 全部"),
        (15, "/clear@Predict_Bot"),
        (16, " 清空跟单 "),
    ] {
        let (reply, keys) = dm(&bot, &mut c, id, 7, text)?.unwrap();
        assert!(
            reply.contains("\n清空跟单名单前的核对：\n"),
            "{text} {reply}"
        );
        assert_eq!(keys, [format!("确认清空跟单 #{id}"), "取消".to_owned()]);
    }
    // An address after /clear is not a request to empty the list, and ends the wait.
    let (reply, keys) = dm(&bot, &mut c, 17, 7, &format!("/clear {new}"))?.unwrap();
    assert!(
        reply.contains("清空整个跟单名单发 /clear，后面不用写地址。")
            && reply.ends_with("没有保存任何改动。"),
        "{reply}"
    );
    assert!(unconfirmed(&keys), "{keys:?}");
    let refused = |reply: &str| {
        assert!(
            reply.ends_with(
                "没有保存：要先点“清空跟单”或发送 /clear，再在 60 秒内点最新核对消息里的“确认清空跟单”按钮。需要的话请重新发送。"
            ),
            "{reply}"
        );
    };
    let (reply, _) = dm(&bot, &mut c, 18, 7, "确认清空跟单 #16")?.unwrap();
    refused(&reply);
    // Only the newest check's button saves.
    dm(&bot, &mut c, 21, 7, "/clear")?.unwrap();
    dm(&bot, &mut c, 22, 7, "/clear")?.unwrap();
    let (reply, _) = dm(&bot, &mut c, 23, 7, "确认清空跟单 #21")?.unwrap();
    refused(&reply);
    // A wait older than a minute is over.
    let (_, keys) = dm(&bot, &mut c, 24, 7, "/clear")?.unwrap();
    let key = format!("{}:confirm:7:7", bot.scope);
    let (tag, at) = db::get::<(String, i64)>(&c, &key)?.unwrap();
    assert_eq!(tag, "confirm_clear:24");
    db::put(&c, &key, &(tag, at - CONFIRM_MS - 1))?;
    let (reply, _) = dm(&bot, &mut c, 25, 7, &keys[0])?.unwrap();
    refused(&reply);
    // The button of another change does not save this one, nor the bare words.
    dm(&bot, &mut c, 26, 7, "/clear")?.unwrap();
    let (reply, _) = dm(&bot, &mut c, 27, 7, "确认只跟这一个 #26")?.unwrap();
    assert!(reply.contains("没有保存：要先发送 /only 和地址"), "{reply}");
    dm(&bot, &mut c, 28, 7, "/clear")?.unwrap();
    let (reply, _) = dm(&bot, &mut c, 29, 7, "确认跟单 #28")?.unwrap();
    assert!(reply.contains("没有保存"), "{reply}");
    dm(&bot, &mut c, 30, 7, "/clear")?.unwrap();
    let (reply, _) = dm(&bot, &mut c, 31, 7, "确认清空跟单")?.unwrap();
    refused(&reply);
    // Cancelled, its button is worth nothing.
    dm(&bot, &mut c, 32, 7, "/clear")?.unwrap();
    dm(&bot, &mut c, 33, 7, "取消")?.unwrap();
    let (reply, _) = dm(&bot, &mut c, 34, 7, "确认清空跟单 #32")?.unwrap();
    refused(&reply);
    // Another person's check is not this person's to confirm.
    let mut shared = test_bot()?.with_settings(cfg.clone(), w.clone());
    shared.users.push(8);
    shared.chats.extend([7, 8]);
    shared.install(&c)?;
    dm(&shared, &mut c, 35, 7, "/clear")?.unwrap();
    let (reply, _) = dm(&shared, &mut c, 36, 8, "确认清空跟单 #35")?.unwrap();
    refused(&reply);
    assert_eq!(follow::list(&c, &cfg, &w)?, before);
    assert!(changes(&c)?.is_empty());
    // A process without the settings cannot change the list.
    let mut bare = test_bot()?;
    bare.chats.push(7);
    bare.install(&c)?;
    let (reply, _) = dm(&bare, &mut c, 41, 7, "/clear")?.unwrap();
    assert!(
        reply.ends_with("跟单名单只能由常驻进程修改，请在运行机器人的服务器上操作。"),
        "{reply}"
    );
    Ok(())
}

#[test]
fn emptying_the_list_stops_the_other_ways_it_would_fill() -> Result<()> {
    let mut c = db::memory()?;
    let (bot, cfg, w) = follow_bot(&c)?;
    let time = now();
    let (copied, seen) = (
        "0x00000000000000000000000000000000000b0b01",
        "0x00000000000000000000000000000000000b0b02",
    );
    let items = [one(copied, true), one(seen, false)];
    let p = poly::preview(&c, &cfg, &items, false, time)?;
    poly::change(&c, &cfg, &items, false, By::Web, time, &p.revision)?;
    assert_eq!(poly::followed(&c)?.len(), 1);
    follow::set_auto(&c, true, time)?;
    let (reply, keys) = dm(&bot, &mut c, 1, 7, "/clear")?.unwrap();
    assert!(
        reply.contains("\nPoly 名单里跟单的账号：\n改为只观察："),
        "{reply}"
    );
    assert!(
        reply.contains(
            "\n新关联账号自动跟单现在开着，保存后一并关闭，不然新发现的账号会自己加进名单。要重新打开，用总控台（/switches）或网页控制台“集群”页。\n保存后跟单 0 个账号。"
        ),
        "{reply}"
    );
    let (reply, _) = dm(&bot, &mut c, 2, 7, &keys[0])?.unwrap();
    assert!(
        reply.ends_with(
            "已保存，下一笔决策起生效。现在跟单 0 个账号。\nPoly 名单里跟单的 1 个账号已改为只观察。\n新关联账号自动跟单已一并关闭。\n要重新跟单：点“添加跟单”，或发 /follow 地址 5%。"
        ),
        "{reply}"
    );
    assert!(follow::list(&c, &cfg, &w)?.is_empty());
    // Both accounts on Polymarket are still listed, watched.
    assert!(poly::followed(&c)?.is_empty());
    assert_eq!(poly::accounts(&c)?.len(), 2);
    assert!(!follow::auto(&c)?);
    // The switch is alerted with who turned it off and why, and audited.
    let alert = changes(&c)?;
    assert!(
        alert.iter().any(|body| body.contains(
            "来自 Telegram 私信：新关联账号自动跟单已关闭\n清空跟单名单或只留一个账号时一并关闭，新发现的账号只观察。要重新打开，用总控台（/switches）或网页控制台“集群”页"
        )),
        "{alert:?}"
    );
    let audit: String = c.query_row(
        "SELECT data FROM audit WHERE kind='follow_auto' ORDER BY id DESC LIMIT 1",
        [],
        |r| r.get(0),
    )?;
    let audit: Value = serde_json::from_str(&audit)?;
    assert_eq!(
        (
            audit["by"].as_str(),
            audit["user"].as_i64(),
            audit["on"].as_bool()
        ),
        (Some("telegram"), Some(7), Some(false))
    );
    // With only the switch back on there is that to save, and nothing else.
    follow::set_auto(&c, true, now())?;
    let (reply, keys) = dm(&bot, &mut c, 3, 7, "清空跟单")?.unwrap();
    assert!(
        reply.contains("\n跟单名单现在是空的。\n新关联账号自动跟单现在开着"),
        "{reply}"
    );
    assert!(!reply.contains("Poly"), "{reply}");
    assert_eq!(keys, ["确认清空跟单 #3", "取消"]);
    let (reply, _) = dm(&bot, &mut c, 4, 7, &keys[0])?.unwrap();
    assert!(
        reply.ends_with(
            "已保存，下一笔决策起生效。现在跟单 0 个账号。\n新关联账号自动跟单已一并关闭。\n要重新跟单：点“添加跟单”，或发 /follow 地址 5%。"
        ),
        "{reply}"
    );
    assert!(!follow::auto(&c)?);
    Ok(())
}

#[test]
fn a_checked_change_of_several_parts_is_saved_whole_or_not_at_all() -> Result<()> {
    let mut c = db::memory()?;
    let (bot, cfg, w) = follow_bot(&c)?;
    by_share(&c, &cfg)?;
    let time = now();
    let copied = "0x00000000000000000000000000000000000b0b01";
    let p = poly::preview(&c, &cfg, &[one(copied, true)], false, time)?;
    poly::change(
        &c,
        &cfg,
        &[one(copied, true)],
        false,
        By::Web,
        time,
        &p.revision,
    )?;
    follow::set_auto(&c, true, time)?;
    let before = follow::list(&c, &cfg, &w)?;
    let told = changes(&c)?.len();
    let by_chat = |c: &Connection| -> Result<i64> {
        Ok(c.query_row(
            "SELECT COUNT(*) FROM audit WHERE data LIKE '%telegram%'",
            [],
            |r| r.get(0),
        )?)
    };
    // The Poly list changes after the check. The follow list is saved first, and is
    // put back: nothing of the change stays, not its alert either.
    let (_, keys) = dm(&bot, &mut c, 1, 7, "/clear")?.unwrap();
    let other = "0x00000000000000000000000000000000000b0b02";
    let p = poly::preview(&c, &cfg, &[one(other, false)], false, now())?;
    poly::change(
        &c,
        &cfg,
        &[one(other, false)],
        false,
        By::Web,
        now(),
        &p.revision,
    )?;
    let (reply, _) = dm(&bot, &mut c, 2, 7, &keys[0])?.unwrap();
    assert!(
        reply.ends_with("没有保存：Poly 名单刚被改过，请重新发送"),
        "{reply}"
    );
    assert_eq!(follow::list(&c, &cfg, &w)?, before);
    assert_eq!(poly::followed(&c)?.len(), 1);
    assert!(follow::auto(&c)?);
    assert_eq!(changes(&c)?.len(), told);
    assert_eq!(by_chat(&c)?, 0);
    // The switch of automatic following changes after the check said how it was.
    let (_, keys) = dm(&bot, &mut c, 41, 7, "/clear")?.unwrap();
    follow::set_auto(&c, false, now())?;
    let (reply, _) = dm(&bot, &mut c, 42, 7, &keys[0])?.unwrap();
    assert!(
        reply.ends_with("没有保存：自动跟单的开关刚被改过，核对时说的已经不对，请重新发送"),
        "{reply}"
    );
    assert_eq!(follow::list(&c, &cfg, &w)?, before);
    assert_eq!(poly::followed(&c)?.len(), 1);
    assert_eq!(by_chat(&c)?, 0);
    follow::set_auto(&c, true, now())?;
    // The follow list changes on another device after the check.
    let new = "0x00000000000000000000000000000000000000ab";
    let (_, keys) = dm(&bot, &mut c, 3, 7, "/clear")?.unwrap();
    let revision = follow::revision(&c, &cfg, &w)?;
    follow::change_checked(&c, &cfg, &w, &[one(new, true)], By::Web, now(), &revision)?;
    let (reply, _) = dm(&bot, &mut c, 4, 7, &keys[0])?.unwrap();
    assert!(reply.contains("没有保存：跟单名单"), "{reply}");
    assert_eq!(follow::list(&c, &cfg, &w)?.len(), before.len() + 1);
    assert_eq!(poly::followed(&c)?.len(), 1);
    assert!(follow::auto(&c)?);
    // The sizing changes after a ratio was checked against it: the list stays as well.
    let before = follow::list(&c, &cfg, &w)?;
    let kept = "0x00000000000000000000000000000000000000cd";
    let (_, keys) = dm(&bot, &mut c, 5, 7, &format!("/only {kept} 5%"))?.unwrap();
    assert_eq!(keys, ["确认只跟这一个 #5", "取消"]);
    let mut r = Risk::load(&c, &cfg)?;
    r.max_order = "40".parse()?;
    db::put(&c, "risk", &r)?;
    let (reply, _) = dm(&bot, &mut c, 6, 7, &keys[0])?.unwrap();
    assert!(
        reply.ends_with("没有保存：跟单比例或风控设置刚被改过，请重新发送"),
        "{reply}"
    );
    assert_eq!(follow::list(&c, &cfg, &w)?, before);
    assert_eq!(own_ratio(&c, kept)?, None);
    // The same for a ratio written after an address to follow.
    let (_, keys) = dm(&bot, &mut c, 7, 7, &format!("/follow {kept} 5%"))?.unwrap();
    assert_eq!(keys, ["确认跟单 #7", "取消"]);
    r.max_order = "30".parse()?;
    db::put(&c, "risk", &r)?;
    let (reply, _) = dm(&bot, &mut c, 8, 7, &keys[0])?.unwrap();
    assert!(
        reply.ends_with("没有保存：跟单比例或风控设置刚被改过，请重新发送"),
        "{reply}"
    );
    assert_eq!(follow::list(&c, &cfg, &w)?, before);
    assert_eq!(own_ratio(&c, kept)?, None);
    // A ratio alone still counts on the list as it was checked.
    let (_, keys) = dm(&bot, &mut c, 9, 7, &format!("/follow {new} 5%"))?.unwrap();
    assert_eq!(keys, ["确认跟单 #9", "取消"]);
    let revision = follow::revision(&c, &cfg, &w)?;
    follow::change_checked(&c, &cfg, &w, &[one(new, false)], By::Web, now(), &revision)?;
    let (reply, _) = dm(&bot, &mut c, 10, 7, &keys[0])?.unwrap();
    assert!(
        reply.ends_with("没有保存：跟单名单刚才已在其他窗口或设备修改，请重新发送"),
        "{reply}"
    );
    assert_eq!(own_ratio(&c, new)?, None);
    assert_eq!(by_chat(&c)?, 0);
    // Checked again with nothing changed in between, it is saved.
    let (_, keys) = dm(&bot, &mut c, 11, 7, "/clear")?.unwrap();
    let (reply, _) = dm(&bot, &mut c, 12, 7, &keys[0])?.unwrap();
    assert!(
        reply.contains("已保存，下一笔决策起生效。现在跟单 0 个账号。"),
        "{reply}"
    );
    assert!(follow::list(&c, &cfg, &w)?.is_empty());
    assert!(poly::followed(&c)?.is_empty());
    assert!(!follow::auto(&c)?);
    // An account on Polymarket is followed after a check that found none to take off.
    let revision = follow::revision(&c, &cfg, &w)?;
    follow::change_checked(&c, &cfg, &w, &[one(new, true)], By::Web, now(), &revision)?;
    let (reply, keys) = dm(&bot, &mut c, 13, 7, "/clear")?.unwrap();
    assert!(!reply.contains("Poly"), "{reply}");
    let p = poly::preview(&c, &cfg, &[one(copied, true)], false, now())?;
    poly::change(
        &c,
        &cfg,
        &[one(copied, true)],
        false,
        By::Web,
        now(),
        &p.revision,
    )?;
    let (reply, _) = dm(&bot, &mut c, 14, 7, &keys[0])?.unwrap();
    assert!(
        reply.ends_with("没有保存：Poly 名单刚被改过，请重新发送"),
        "{reply}"
    );
    assert_eq!(follow::list(&c, &cfg, &w)?.len(), 1);
    assert_eq!(poly::followed(&c)?.len(), 1);
    Ok(())
}

#[test]
fn only_follows_one_account_and_sets_its_ratio_in_one_message() -> Result<()> {
    let mut c = db::memory()?;
    let (bot, cfg, w) = follow_bot(&c)?;
    by_share(&c, &cfg)?;
    let before = follow::list(&c, &cfg, &w)?;
    let new = "0x00000000000000000000000000000000000000Cd";
    let lower = new.to_ascii_lowercase();
    let (reply, keys) = dm(&bot, &mut c, 1, 7, &format!("/only {new} 带单 5%"))?.unwrap();
    assert!(
        reply.contains(&format!(
            "\n只跟一个账号前的核对：\n新增并加入跟单：带单 {lower}\n跟单比例（带单）：2%（全局） → 5%（独立），按目标实时净持仓比例，单笔最多 50 U，单场最多 200 U。比原来高，之后每笔买得更多\n其余 {} 个账号取消跟单，继续观察：\n",
            before.len()
        )),
        "{reply}"
    );
    for a in &before {
        assert!(reply.contains(a.as_str()), "{a} {reply}");
    }
    assert!(
        reply.ends_with(
            "\n保存后跟单 1 个账号。取消跟单的账号不再开新仓，已有持仓仍跟随它减仓。\n60 秒内点“确认只跟这一个 #1”保存，点“取消”放弃。"
        ),
        "{reply}"
    );
    assert_eq!(keys, ["确认只跟这一个 #1", "取消"]);
    assert_eq!(follow::list(&c, &cfg, &w)?, before);
    assert_eq!(own_ratio(&c, &lower)?, None);
    // One button saves the list and the ratio.
    let (reply, _) = dm(&bot, &mut c, 2, 7, &keys[0])?.unwrap();
    assert!(
        reply.ends_with(
            "已保存，下一笔决策起生效。现在跟单 1 个账号。\n跟单比例（带单）：5%（独立），按目标实时净持仓比例"
        ),
        "{reply}"
    );
    let list = follow::list(&c, &cfg, &w)?;
    assert_eq!(list.iter().collect::<Vec<_>>(), [&lower]);
    assert_eq!(own_ratio(&c, &lower)?, Some("0.05".parse()?));
    let g = crate::monitor::Graph::load(&c, &w)?;
    for a in &before {
        assert!(g.accounts.contains_key(a), "{a}");
    }
    let audit: String = c.query_row(
        "SELECT data FROM audit WHERE kind='wallet_ratio' ORDER BY id DESC LIMIT 1",
        [],
        |r| r.get(0),
    )?;
    assert!(audit.contains("Telegram 用户 7"), "{audit}");
    // Asked again, there is nothing to save.
    let (reply, keys) = dm(&bot, &mut c, 3, 7, &format!("/only {new} 5%"))?.unwrap();
    assert!(
        reply.ends_with(&format!(
            "\n只跟一个账号前的核对：\n已在跟单，没有改动：带单 {lower}\n跟单比例（带单）：已是 5%（独立），没有改动\n没有需要保存的改动：现在已经只跟它一个。"
        )),
        "{reply}"
    );
    assert!(unconfirmed(&keys), "{keys:?}");
    // Without a ratio the one in force is told.
    let (reply, keys) = dm(&bot, &mut c, 4, 7, &format!("/only {new}"))?.unwrap();
    assert!(
        reply.contains(
            "\n它的跟单比例：5%（独立）（按目标实时净持仓比例）。要单独设，在地址后面写上，如 /only 地址 5%\n"
        ),
        "{reply}"
    );
    assert!(unconfirmed(&keys), "{keys:?}");
    // Another ratio alone is a change, lower or higher.
    let (reply, keys) = dm(&bot, &mut c, 5, 7, &format!("/only {new} 3 %"))?.unwrap();
    assert!(
        reply.contains(
            "\n跟单比例（带单）：5%（独立） → 3%（独立），按目标实时净持仓比例，单笔最多 50 U，单场最多 200 U\n保存后跟单 1 个账号。"
        ),
        "{reply}"
    );
    let (reply, _) = dm(&bot, &mut c, 6, 7, &keys[0])?.unwrap();
    assert!(
        reply.ends_with(
            "已保存，下一笔决策起生效。现在跟单 1 个账号。\n跟单比例（带单）：3%（独立），按目标实时净持仓比例"
        ),
        "{reply}"
    );
    assert_eq!(own_ratio(&c, &lower)?, Some("0.03".parse()?));
    // The link of an account's page names it, and the one followed before goes.
    let other = "0x00000000000000000000000000000000000000ef";
    let link = format!("https://predict.fun/zh-cn/portfolio/{other}");
    db::put(&c, "live", &true)?;
    let (reply, keys) = dm(&bot, &mut c, 7, 7, &format!("/only {link}"))?.unwrap();
    assert!(
        reply.contains(&format!(
            "\n只跟一个账号前的核对：\n新增并加入跟单：{other}\n它的跟单比例：2%（全局）（按目标实时净持仓比例）。要单独设，在地址后面写上，如 /only 地址 5%\n其余 1 个账号取消跟单，继续观察：\n带单 {lower}\n保存后跟单 1 个账号，满足跟单条件时用执行钱包的真钱下单。取消跟单的账号不再开新仓，已有持仓仍跟随它减仓。\n"
        )),
        "{reply}"
    );
    let (reply, _) = dm(&bot, &mut c, 8, 7, &keys[0])?.unwrap();
    assert!(
        reply.ends_with("已保存，下一笔决策起生效。现在跟单 1 个账号。"),
        "{reply}"
    );
    let list = follow::list(&c, &cfg, &w)?;
    assert_eq!(list.iter().collect::<Vec<_>>(), [other]);
    // The one taken off keeps its own ratio for when it is followed again.
    assert_eq!(own_ratio(&c, &lower)?, Some("0.03".parse()?));
    assert_eq!(own_ratio(&c, other)?, None);
    // The link with a ratio after it, in one message.
    let (reply, keys) = dm(&bot, &mut c, 9, 7, &format!("/only {link} 5%"))?.unwrap();
    assert!(
        reply.contains(&format!(
            "\n只跟一个账号前的核对：\n已在跟单，没有改动：{other}\n跟单比例（0x00000000…）：2%（全局） → 5%（独立），"
        )),
        "{reply}"
    );
    assert_eq!(keys, ["确认只跟这一个 #9", "取消"]);
    dm(&bot, &mut c, 10, 7, &keys[0])?.unwrap();
    assert_eq!(own_ratio(&c, other)?, Some("0.05".parse()?));
    assert_eq!(follow::list(&c, &cfg, &w)?.len(), 1);
    Ok(())
}

#[test]
fn only_takes_one_address_that_can_be_followed() -> Result<()> {
    let mut c = db::memory()?;
    let (bot, cfg, w) = follow_bot(&c)?;
    by_share(&c, &cfg)?;
    let before = follow::list(&c, &cfg, &w)?;
    let (a, b) = (
        "0x00000000000000000000000000000000000000ab",
        "0x00000000000000000000000000000000000000ac",
    );
    let own = "0x00000000000000000000000000000000000000aa";
    for (id, text, told) in [
        (1, "/only".to_owned(), ONLY_USAGE.to_owned()),
        (2, format!("/only {a} {b}"), ONLY_USAGE.to_owned()),
        (3, "/only 鲸鱼".to_owned(), ONLY_USAGE.to_owned()),
        (4, format!("/only {a}\n{b} 5%"), ONLY_USAGE.to_owned()),
        (5, format!("/only {a} 鲸鱼 0x12345"), ONLY_USAGE.to_owned()),
        (
            6,
            format!("/only {a} 0%"),
            "跟单比例不能为 0。不想跟它，就不要加入跟单，或发 /watch 只观察。\n没有保存任何改动。"
                .to_owned(),
        ),
        (
            7,
            format!("/only {a} 150%"),
            "比例最多 100%（即目标买入额的 1 倍）\n没有保存任何改动。".to_owned(),
        ),
        (
            8,
            format!("/only {a} 5% 8%"),
            format!("一行只能写一个比例，这一行写了 2 个：{a} 5% 8%\n没有保存任何改动。"),
        ),
        (
            9,
            "/only 5%".to_owned(),
            "比例要和地址写在同一行，这一行没有完整的地址：5%\n没有保存任何改动。".to_owned(),
        ),
        (
            10,
            format!("/only https://polymarket.com/profile/{a} 5%"),
            "/only 只管 Predict 的账号，Polymarket 的账号用 /poly 跟单。没有保存任何改动。"
                .to_owned(),
        ),
    ] {
        let (reply, keys) = dm(&bot, &mut c, id, 7, &text)?.unwrap();
        assert!(reply.ends_with(&told), "{text} {reply}");
        assert!(unconfirmed(&keys), "{text} {keys:?}");
    }
    // The bot's own wallet cannot be followed, so the others are not taken off for it.
    db::put(&c, "executor", &own)?;
    let (reply, keys) = dm(&bot, &mut c, 11, 7, &format!("/only {own} 5%"))?.unwrap();
    assert!(
        reply.contains(&format!("\n不能加入：{own}，这是本机器人自己的钱包\n")),
        "{reply}"
    );
    assert!(
        reply.ends_with("\n不能保存：要留下的地址不能加入跟单"),
        "{reply}"
    );
    assert!(!reply.contains("跟单比例（"), "{reply}");
    assert!(unconfirmed(&keys), "{keys:?}");
    let (reply, _) = dm(&bot, &mut c, 12, 7, "确认只跟这一个 #11")?.unwrap();
    assert!(
        reply.ends_with(
            "没有保存：要先发送 /only 和地址，再在 60 秒内点最新核对消息里的“确认只跟这一个”按钮。需要的话请重新发送。"
        ),
        "{reply}"
    );
    assert_eq!(follow::list(&c, &cfg, &w)?, before);
    assert!(changes(&c)?.is_empty());
    assert!(risk::wallet_rules(&c)?.is_empty());
    Ok(())
}

#[test]
fn a_ratio_written_after_an_address_is_saved_with_the_follow() -> Result<()> {
    let mut c = db::memory()?;
    let (bot, cfg, w) = follow_bot(&c)?;
    by_share(&c, &cfg)?;
    let before = follow::list(&c, &cfg, &w)?.len();
    let (first, second, third) = (
        "0x00000000000000000000000000000000000000a1",
        "0x00000000000000000000000000000000000000a2",
        "0x00000000000000000000000000000000000000a3",
    );
    // One message: two with a ratio of their own, one without.
    let text = format!("/follow {first} 鲸鱼甲 5%\n{second} 0.5 ％\n{third} 鲸鱼丙");
    let (reply, keys) = dm(&bot, &mut c, 1, 7, &text)?.unwrap();
    assert!(
        reply.contains(&format!(
            "\n加入跟单前的核对：\n新增并加入跟单：鲸鱼甲 {first}\n新增并加入跟单：{second}\n新增并加入跟单：鲸鱼丙 {third}\n跟单比例（鲸鱼甲）：2%（全局） → 5%（独立），按目标实时净持仓比例，单笔最多 50 U，单场最多 200 U。比原来高，之后每笔买得更多\n跟单比例（0x00000000…）：2%（全局） → 0.5%（独立），按目标实时净持仓比例，单笔最多 50 U，单场最多 200 U\n保存后跟单 {} 个账号。\n60 秒内点“确认跟单 #1”保存",
            before + 3
        )),
        "{reply}"
    );
    assert_eq!(keys, ["确认跟单 #1", "取消"]);
    assert!(risk::wallet_rules(&c)?.is_empty());
    assert_eq!(follow::has(&c, first)?, Some(false));
    let (reply, _) = dm(&bot, &mut c, 2, 7, &keys[0])?.unwrap();
    assert!(
        reply.ends_with(&format!(
            "已保存，下一笔决策起生效。现在跟单 {} 个账号。\n跟单比例（鲸鱼甲）：5%（独立），按目标实时净持仓比例\n跟单比例（0x00000000…）：0.5%（独立），按目标实时净持仓比例",
            before + 3
        )),
        "{reply}"
    );
    for a in [first, second, third] {
        assert_eq!(follow::has(&c, a)?, Some(true));
    }
    assert_eq!(own_ratio(&c, first)?, Some("0.05".parse()?));
    assert_eq!(own_ratio(&c, second)?, Some("0.005".parse()?));
    assert_eq!(own_ratio(&c, third)?, None);
    // The reply box says how, and takes a ratio the same way.
    let fourth = "0x00000000000000000000000000000000000000a4";
    let (prompt, _) = dm(&bot, &mut c, 3, 7, "添加跟单")?.unwrap();
    assert!(
        prompt.contains(
            "\n想单独设某个账号的跟单比例，在它那一行最后写上，如：0x地址 备注 5%。不写就按全局比例。"
        ),
        "{prompt}"
    );
    let (reply, keys) = dm_reply(
        &bot,
        &mut c,
        4,
        7,
        &format!("{fourth} 鲸鱼丁 3%"),
        Some(&prompt),
    )?
    .unwrap();
    assert!(
        reply.contains(&format!(
            "\n新增并加入跟单：鲸鱼丁 {fourth}\n跟单比例（鲸鱼丁）：2%（全局） → 3%（独立），"
        )),
        "{reply}"
    );
    dm(&bot, &mut c, 5, 7, &keys[0])?.unwrap();
    assert_eq!(own_ratio(&c, fourth)?, Some("0.03".parse()?));
    // So does an address pasted alone.
    let fifth = "0x00000000000000000000000000000000000000a5";
    let (reply, keys) = dm(&bot, &mut c, 6, 7, &format!("{fifth} 4%"))?.unwrap();
    assert!(
        reply.contains(&format!(
            "\n新增并加入跟单：{fifth}\n跟单比例（0x00000000…）：2%（全局） → 4%（独立），"
        )),
        "{reply}"
    );
    dm(&bot, &mut c, 7, 7, &keys[0])?.unwrap();
    assert_eq!(own_ratio(&c, fifth)?, Some("0.04".parse()?));
    // A ratio alone changes an account that is followed already.
    let (reply, keys) = dm(&bot, &mut c, 8, 7, &format!("/follow {first} 8%"))?.unwrap();
    assert!(
        reply.contains(&format!(
            "\n已在跟单，没有改动：鲸鱼甲 {first}\n跟单比例（鲸鱼甲）：5%（独立） → 8%（独立），按目标实时净持仓比例，单笔最多 50 U，单场最多 200 U。比原来高，之后每笔买得更多\n保存后跟单 {} 个账号。",
            before + 5
        )),
        "{reply}"
    );
    assert_eq!(keys, ["确认跟单 #8", "取消"]);
    let (reply, _) = dm(&bot, &mut c, 9, 7, &keys[0])?.unwrap();
    assert!(
        reply.ends_with(&format!(
            "已保存，下一笔决策起生效。现在跟单 {} 个账号。\n跟单比例（鲸鱼甲）：8%（独立），按目标实时净持仓比例",
            before + 5
        )),
        "{reply}"
    );
    assert_eq!(own_ratio(&c, first)?, Some("0.08".parse()?));
    // The list itself was not saved again.
    assert_eq!(changes(&c)?.len(), 3);
    // The same once more is nothing to save.
    let (reply, keys) = dm(&bot, &mut c, 10, 7, &format!("/follow {first} 8%"))?.unwrap();
    assert!(
        reply.ends_with(&format!(
            "\n已在跟单，没有改动：鲸鱼甲 {first}\n跟单比例（鲸鱼甲）：已是 8%（独立），没有改动\n没有需要保存的改动。"
        )),
        "{reply}"
    );
    assert!(unconfirmed(&keys), "{keys:?}");
    // An account that is there already keeps its name, whatever is written after the
    // address. The check goes by the name that it keeps.
    let (reply, keys) = dm(&bot, &mut c, 101, 7, &format!("/follow {first} 改名 9%"))?.unwrap();
    assert!(
        reply.contains("\n跟单比例（鲸鱼甲）：8%（独立） → 9%（独立），"),
        "{reply}"
    );
    assert!(!reply.contains("跟单比例（改名）"), "{reply}");
    let (reply, _) = dm(&bot, &mut c, 102, 7, &keys[0])?.unwrap();
    assert!(
        reply.contains("\n跟单比例（鲸鱼甲）：9%（独立）"),
        "{reply}"
    );
    let (reply, _) = dm(&bot, &mut c, 103, 7, &format!("/only {first} 改名 3%"))?.unwrap();
    assert!(
        reply.contains("\n跟单比例（鲸鱼甲）：9%（独立） → 3%（独立），"),
        "{reply}"
    );
    assert!(!reply.contains("改名"), "{reply}");
    dm(&bot, &mut c, 104, 7, "取消")?;
    // Watching takes no ratio: there the word is the account's note, as before.
    let sixth = "0x00000000000000000000000000000000000000a6";
    let (reply, _) = dm(&bot, &mut c, 11, 7, &format!("/watch {sixth} 5%"))?.unwrap();
    assert!(reply.contains(&format!("5% {sixth}")), "{reply}");
    assert!(!reply.contains("跟单比例（"), "{reply}");
    // The link of an account's page, as copied from the site, takes a ratio as well.
    let seventh = "0x00000000000000000000000000000000000000B7";
    let lower = seventh.to_ascii_lowercase();
    let link = format!("https://predict.fun/zh-cn/portfolio/{seventh}");
    let (reply, keys) = dm(&bot, &mut c, 12, 7, &format!("/follow {link} 6%"))?.unwrap();
    assert!(
        reply.contains(&format!(
            "\n新增并加入跟单：{lower}\n跟单比例（0x00000000…）：2%（全局） → 6%（独立），"
        )),
        "{reply}"
    );
    dm(&bot, &mut c, 13, 7, &keys[0])?.unwrap();
    assert_eq!(follow::has(&c, &lower)?, Some(true));
    assert_eq!(own_ratio(&c, &lower)?, Some("0.06".parse()?));
    Ok(())
}

/// Fifty accounts that are followed already, each with a new ratio: the check of them does
/// not fit into a message. It is told how many were sent, and not that there are none.
#[test]
fn a_check_that_is_too_long_says_how_many_addresses_were_sent() -> Result<()> {
    let mut c = db::memory()?;
    let (bot, cfg, _) = follow_bot(&c)?;
    by_share(&c, &cfg)?;
    let lines = |ratio: &str| -> Vec<String> {
        let line = |n| format!("0x{n:040x} {}{n:02}{ratio}", "长备注".repeat(8));
        (1..=50).map(line).collect()
    };
    for (n, some) in lines("").chunks(10).enumerate() {
        let id = 2 * n as i64 + 1;
        let text = format!("/follow {}", some.join("\n"));
        let (reply, keys) = dm(&bot, &mut c, id, 7, &text)?.unwrap();
        assert_eq!(keys[0], format!("确认跟单 #{id}"), "{reply}");
        dm(&bot, &mut c, id + 1, 7, &keys[0])?.unwrap();
    }
    let text = format!("/follow {}", lines(" 7%").join("\n"));
    let (reply, keys) = dm(&bot, &mut c, 20, 7, &text)?.unwrap();
    assert!(
        reply.contains("这次待核对的 50 个地址清单超过 Telegram 单条消息上限"),
        "{reply}"
    );
    assert!(unconfirmed(&keys), "{keys:?}");
    assert!(risk::wallet_rules(&c)?.is_empty());
    Ok(())
}

#[test]
fn a_ratio_that_cannot_be_used_saves_nothing() -> Result<()> {
    let mut c = db::memory()?;
    let (bot, cfg, w) = follow_bot(&c)?;
    by_share(&c, &cfg)?;
    let before = follow::list(&c, &cfg, &w)?;
    let (a, b) = (
        "0x00000000000000000000000000000000000000ab",
        "0x00000000000000000000000000000000000000ac",
    );
    for (id, text, told) in [
        (
            1,
            format!("/follow {a} 0%"),
            "跟单比例不能为 0。不想跟它，就不要加入跟单，或发 /watch 只观察。".to_owned(),
        ),
        (
            2,
            format!("/follow {a} 150%"),
            "比例最多 100%（即目标买入额的 1 倍）".to_owned(),
        ),
        (
            3,
            format!("/follow {a} 5% 8%"),
            format!("一行只能写一个比例，这一行写了 2 个：{a} 5% 8%"),
        ),
        (
            4,
            format!("/follow {a} {b} 5%"),
            "带比例的一行只能写一个地址，这一行有 2 个。请一行一个地址，各写各的比例。".to_owned(),
        ),
        (
            5,
            format!("/follow {a}\n5%"),
            "比例要和地址写在同一行，这一行没有完整的地址：5%".to_owned(),
        ),
        (
            6,
            format!("/follow {a} 5%\n{a} 8%"),
            format!("{a} 写了两个不同的比例，请只留一个。"),
        ),
        // With a sign it is a slip. It used to be kept as the note, without a word, and
        // the account was followed by the ratio for all.
        (
            7,
            format!("/follow {a} -5%"),
            "跟单比例不能带正负号：-5%。请写成百分比，如 5%".to_owned(),
        ),
        (
            8,
            format!("/follow {a} 鲸鱼 −0.5％"),
            "跟单比例不能带正负号：−0.5％。请写成百分比，如 5%".to_owned(),
        ),
        (
            9,
            format!("/follow {a} +3 %"),
            "跟单比例不能带正负号：+3%。请写成百分比，如 5%".to_owned(),
        ),
    ] {
        let (reply, keys) = dm(&bot, &mut c, id, 7, &text)?.unwrap();
        assert!(
            reply.ends_with(&format!("{told}\n没有保存任何改动。")),
            "{text} {reply}"
        );
        assert!(unconfirmed(&keys), "{text} {keys:?}");
    }
    // A ratio for an address that cannot be followed is not saved alone.
    let own = "0x00000000000000000000000000000000000000aa";
    db::put(&c, "executor", &own)?;
    let (reply, keys) = dm(&bot, &mut c, 11, 7, &format!("/follow {own} 5%"))?.unwrap();
    assert!(
        reply.ends_with(&format!(
            "\n不能加入：{own}，这是本机器人自己的钱包\n没有需要保存的改动。"
        )),
        "{reply}"
    );
    assert!(unconfirmed(&keys), "{keys:?}");
    // A note that merely ends in a percent sign stays a note.
    let (reply, keys) = dm(&bot, &mut c, 12, 7, &format!("/follow {a} 稳50%"))?.unwrap();
    assert!(
        reply.contains(&format!("\n新增并加入跟单：稳50% {a}\n保存后跟单")),
        "{reply}"
    );
    assert_eq!(keys, ["确认跟单 #12", "取消"]);
    // A number without the percent sign is the note, as before. The check says so.
    let hint = format!(
        "\n注意：{a} 后面的“5”被当作备注，不是跟单比例。要把它的比例设成 5%，请写成 5%。\n"
    );
    let (reply, keys) = dm(&bot, &mut c, 14, 7, &format!("/follow {a} 5"))?.unwrap();
    assert!(
        reply.contains(&format!("\n新增并加入跟单：5 {a}{hint}保存后跟单")),
        "{reply}"
    );
    assert!(!reply.contains("跟单比例（"), "{reply}");
    assert_eq!(keys, ["确认跟单 #14", "取消"]);
    let (reply, _) = dm(&bot, &mut c, 15, 7, &format!("/only {a} 5"))?.unwrap();
    assert!(reply.contains(&hint), "{reply}");
    assert!(reply.contains("\n它的跟单比例：2%（全局）"), "{reply}");
    // Not where the number cannot be a ratio, where one is written, or for watching.
    for (id, text) in [
        (16, format!("/follow {a} 888")),
        (17, format!("/follow {a} 0")),
        (18, format!("/follow {a} 鲸鱼5")),
        (19, format!("/follow {a} 8 5%")),
        (20, format!("/watch {a} 5")),
        (21, format!("/only {a} 8 5%")),
    ] {
        let (reply, _) = dm(&bot, &mut c, id, 7, &text)?.unwrap();
        assert!(!reply.contains("被当作备注"), "{text} {reply}");
    }
    // Sized by a fixed amount, a ratio of its own still makes that wallet sized by
    // ratio: the check says from what to what.
    db::put(&c, "risk", &Risk::of(&cfg))?;
    let (reply, keys) = dm(&bot, &mut c, 13, 7, &format!("/follow {a} 5%"))?.unwrap();
    assert!(reply.contains("\n跟单比例（0x00000000…）："), "{reply}");
    assert!(reply.contains(" → 5%（独立）"), "{reply}");
    assert_eq!(keys, ["确认跟单 #13", "取消"]);
    assert_eq!(follow::list(&c, &cfg, &w)?, before);
    assert!(risk::wallet_rules(&c)?.is_empty());
    Ok(())
}
