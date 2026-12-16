//! 全面检查: the one-page report behind Telegram's /check and `predict-cluster report`.
//! It only reads the ledger. What needs a person comes first, then one section per
//! area, each readable on its own. Nothing here may panic: a chat command that fails
//! would be asked for again after every restart.
use crate::{
    config::{Config, Watchlist},
    db,
    monitor::Graph,
    orders::Portfolio,
    protocol::MIN_SHARES,
    report,
    units::{Amount, SCALE, ZERO, beijing_day, bjt, clip},
};
use anyhow::Result;
use rusqlite::{Connection, OptionalExtension};
use serde_json::Value;
use std::{collections::BTreeMap, fmt::Write};

/// The commit the binary was built from, when the build passed one in.
pub fn version() -> &'static str {
    match option_env!("BUILD_COMMIT").map(str::trim) {
        Some(v) if !v.is_empty() => v,
        _ => "未记录",
    }
}

/// A head older than this, while the feed runs, means the chain feed has stalled.
const HEAD_STALE_MS: i64 = 120_000;
/// More queued alerts than this means Telegram is not keeping up.
const BACKLOG: i64 = 20;

/// How long ago, the way people say it. A time after `t` reads as now.
fn ago(t: i64, then: i64) -> String {
    let s = t.saturating_sub(then) / 1000;
    match s {
        ..=0 => "刚刚".into(),
        1..=59 => format!("{s} 秒前"),
        60..=3599 => format!("{} 分钟前", s / 60),
        3600..=86_399 => format!("{} 小时前", s / 3600),
        _ => format!("{} 天前", s / 86_400),
    }
}
/// A length of time such as "2 小时 5 分钟".
fn span(ms: i64) -> String {
    let m = ms.max(0) / 60_000;
    match m {
        0 => "不到 1 分钟".into(),
        1..=59 => format!("{m} 分钟"),
        60..=1439 => format!("{} 小时 {} 分钟", m / 60, m % 60),
        _ => format!("{} 天 {} 小时", m / 1440, m % 1440 / 60),
    }
}
/// Beijing time: "22:31" on the day of `t`, "12-15 22:31" on another day.
fn when(t: i64, ms: i64) -> String {
    let full = bjt(ms);
    let part = if beijing_day(ms) == beijing_day(t) {
        full.get(11..16)
    } else {
        full.get(5..16)
    }
    .map(str::to_owned);
    part.unwrap_or(full)
}
/// "22:31" in Beijing time.
fn clock(ms: i64) -> String {
    let full = bjt(ms);
    let part = full.get(11..16).map(str::to_owned);
    part.unwrap_or(full)
}
/// At most two decimals, as people read money and shares: "150.06", "50", "0.5".
fn short(a: Amount) -> String {
    let cents = a.0 / (SCALE / 100);
    let (whole, frac) = (cents / 100, cents % 100);
    match frac {
        0 => format!("{whole}"),
        _ if frac % 10 == 0 => format!("{whole}.{}", frac / 10),
        _ => format!("{whole}.{frac:02}"),
    }
}
fn yes(flag: bool) -> &'static str {
    if flag { "是" } else { "否" }
}
/// Milliseconds as people read them: whole above 10, finer below.
fn ms(v: &Value) -> String {
    match v.as_f64() {
        None => "-".into(),
        Some(x) if x >= 10.0 => format!("{x:.0}"),
        Some(x) if x >= 1.0 => format!("{x:.1}"),
        Some(x) => format!("{x:.2}"),
    }
}
/// The text of an alert without its header line, on one line and clipped.
fn gist(body: &str, n: usize) -> String {
    let text = body.split_once('\n').map_or(body, |(_, rest)| rest);
    clip(&text.replace('\n', "；"), n)
}

/// The report for `t`, in plain text.
pub fn text(c: &Connection, cfg: &Config, w: &Watchlist, t: i64) -> Result<String> {
    let live = db::flag(c, "live")?;
    let g = Graph::load(c, w)?;
    let names: BTreeMap<&str, String> = g
        .accounts
        .iter()
        .map(|(a, x)| (a.as_str(), clip(&x.name, 20)))
        .collect();
    let name = |a: &str| {
        names.get(a).cloned().unwrap_or_else(|| {
            a.get(..10)
                .map_or_else(|| a.to_owned(), |s| format!("{s}…"))
        })
    };
    let pf = Portfolio::load(c, cfg, t)?;
    let open: Vec<_> = pf
        .positions
        .iter()
        .filter(|(_, x)| x.qty >= MIN_SHARES)
        .collect();
    let today = beijing_day(t)
        .saturating_mul(86_400_000)
        .saturating_sub(28_800_000);
    let mut p: Vec<String> = vec![];
    let mut s = String::new();
    // What stops the next entry, whatever its market or signal.
    let mut blocked: Vec<String> = vec![];

    // Running, version, and whether new positions may open.
    s.push_str("\n【运行】\n");
    let beat = db::get::<i64>(c, "heartbeat")?.unwrap_or(0);
    let running = db::running(c, t)?;
    if running {
        write!(s, "程序：运行中，心跳 {}", ago(t, beat))?;
        if let Some(started) = db::get::<i64>(c, "started")?.filter(|x| *x > 0) {
            write!(
                s,
                "，已运行 {}（{} 启动）",
                span(t.saturating_sub(started)),
                when(t, started)
            )?;
        }
        s.push('\n');
    } else if beat > 0 {
        writeln!(s, "程序：心跳停在 {}", ago(t, beat))?;
        p.push(format!("程序心跳停在 {}，可能卡住或已退出", ago(t, beat)));
    } else {
        s.push_str("程序：没有运行\n");
        p.push("程序没有运行".into());
    }
    writeln!(s, "版本：{}", version())?;
    let resume = if live {
        "sudo bash live.sh resume"
    } else {
        "predict-cluster resume"
    };
    if db::flag(c, "emergency")? {
        s.push_str("开仓：紧急停止中，全部自动交易已冻结\n");
        p.push(format!(
            "紧急停止中，全部自动交易已冻结。核对持仓后在服务器上执行 {resume} 解除"
        ));
        blocked.push("紧急停止中".to_owned());
    } else if db::flag(c, "pause")? {
        let why = pause_reason(c, t)?;
        writeln!(s, "开仓：已暂停（{why}），仍会跟随减仓")?;
        p.push(format!(
            "已暂停开仓：{why}。核对后在服务器上执行 {resume} 解除"
        ));
        blocked.push("已暂停开仓".to_owned());
    } else {
        s.push_str("开仓：允许\n");
    }
    if db::flag(c, "reorg")? {
        s.push_str("链重组：已冻结，等待人工复核\n");
        p.push("检测到链重组，自动交易已冻结，需要人工复核".into());
        blocked.push("链重组冻结中".to_owned());
    }

    // Data sources, short outages today, the chain head and the nodes in use.
    let mut up = 0;
    let mut down = vec![];
    let mut q = c.prepare_cached(
        "SELECT substr(key,8),value FROM kv WHERE key>'health:' AND key<'health;' ORDER BY key",
    )?;
    for row in q.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))? {
        let (source, value) = row?;
        if value == "true" {
            up += 1;
        } else {
            down.push(source);
        }
    }
    write!(s, "\n【数据源】{up} 项正常")?;
    if !down.is_empty() {
        write!(s, "，{} 项异常", down.len())?;
    }
    s.push('\n');
    for source in &down {
        let d = match db::get::<String>(c, &format!("why:{source}"))? {
            Some(why) => format!("{source}（{}）", clip(&why, 80)),
            None => source.clone(),
        };
        writeln!(s, "异常：{d}")?;
        p.push(format!("数据源异常：{d}"));
    }
    let mut brief = vec![];
    let mut q = c.prepare_cached(
        "SELECT substr(key,7),value FROM kv WHERE key>'brief:' AND key<'brief;' ORDER BY key",
    )?;
    for row in q.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))? {
        let (source, value) = row?;
        let v: Value = serde_json::from_str(&value).unwrap_or_default();
        if v["day"].as_i64() == Some(beijing_day(t))
            && let Some(n) = v["count"].as_u64()
        {
            brief.push(format!("{source} {n} 次"));
        }
    }
    if !brief.is_empty() {
        writeln!(s, "今日短暂中断（已自动恢复）：{}", brief.join("；"))?;
    }
    let network = db::get::<String>(c, "feed")?.as_deref() == Some("network");
    match db::get::<Value>(c, "head")? {
        Some(h) => {
            let height = h["height"]
                .as_u64()
                .map_or_else(|| "未知".to_owned(), |n| n.to_string());
            match h["time"].as_i64() {
                Some(time) => {
                    writeln!(s, "最新区块 {height}，{}", ago(t, time))?;
                    if running && network && t.saturating_sub(time) > HEAD_STALE_MS {
                        p.push(format!("最新区块停在 {}，链上数据可能中断", ago(t, time)));
                    }
                }
                None => writeln!(s, "最新区块 {height}")?,
            }
        }
        None => s.push_str("最新区块：还没有\n"),
    }
    if let Some(n) = db::get::<Value>(c, "nodes")? {
        let list = |k: &str| clip(n[k].as_str().unwrap_or("未知"), 120);
        writeln!(
            s,
            "节点（先用第一个，出错换下一个）：HTTPS {}；WSS {}",
            list("rpc"),
            list("wss")
        )?;
    }

    // Markets: the round under way and the next one, and frozen markets.
    if cfg.seconds % 60 == 0 {
        writeln!(
            s,
            "\n【市场】{} {} 分钟",
            clip(&cfg.asset, 12),
            cfg.seconds / 60
        )?;
    } else {
        writeln!(s, "\n【市场】{} {} 秒", clip(&cfg.asset, 12), cfg.seconds)?;
    }
    // Market IDs grow with time, so the longest and then largest keys are the newest.
    let mut q = c.prepare_cached(
        "SELECT value FROM kv WHERE key>'market_meta:' AND key<'market_meta;'
         ORDER BY length(key) DESC,key DESC LIMIT 8",
    )?;
    let mut rounds = vec![];
    for value in q.query_map([], |r| r.get::<_, String>(0))? {
        let v: Value = serde_json::from_str(&value?).unwrap_or_default();
        if let (Some(id), Some(start), Some(end)) =
            (v["id"].as_str(), v["start"].as_i64(), v["end"].as_i64())
            && end > t
        {
            rounds.push((id.to_owned(), start, end));
        }
    }
    rounds.sort_by_key(|r| r.1);
    let current = rounds.iter().find(|r| r.1 <= t);
    let next = rounds.iter().find(|r| r.1 > t);
    match current {
        Some((id, start, end)) => {
            let book: Option<i64> = c
                .prepare_cached(
                    "SELECT observed_ms FROM books WHERE market=? ORDER BY time_ms DESC LIMIT 1",
                )?
                .query_row([id], |r| r.get(0))
                .optional()?;
            let book =
                book.map_or_else(|| "暂无盘口".to_owned(), |b| format!("盘口 {}", ago(t, b)));
            writeln!(s, "当前：{id}（{}–{}），{book}", clock(*start), clock(*end))?;
        }
        None => s.push_str("当前：无\n"),
    }
    if let Some((id, start, end)) = next {
        writeln!(s, "下一期：{id}（{}–{}）", clock(*start), clock(*end))?;
    }
    if current.is_none() && next.is_none() {
        p.push("没有找到当前或下一期市场，暂时不会跟单".into());
    }
    let mut locked = vec![];
    let mut q = c.prepare_cached(
        "SELECT substr(key,6) FROM kv WHERE key>'lock:' AND key<'lock;' AND value='true'",
    )?;
    for id in q.query_map([], |r| r.get::<_, String>(0))? {
        locked.push(id?);
    }
    let mut old = 0;
    for id in &locked {
        let matters = rounds.iter().any(|r| r.0 == *id) || open.iter().any(|(m, _)| *m == id);
        if !matters {
            old += 1;
            continue;
        }
        // db::lock files the reason in the alert id: "lock:{market}:{why}".
        let prefix = format!("lock:{id}:");
        let alert: Option<String> = c
            .prepare_cached(
                "SELECT id FROM alerts WHERE id>?1 AND id<?2 ORDER BY rowid DESC LIMIT 1",
            )?
            .query_row([prefix.clone(), format!("lock:{id};")], |r| r.get(0))
            .optional()?;
        let why = alert
            .as_deref()
            .and_then(|a| a.strip_prefix(&prefix))
            .filter(|w| !w.is_empty())
            .map_or_else(|| "原因未记录".to_owned(), |w| clip(w, 60));
        writeln!(s, "冻结：{id}（{why}）")?;
        p.push(format!("市场 {id} 已冻结：{why}"));
    }
    if old > 0 {
        writeln!(s, "已结束市场的冻结 {old} 个，不影响新市场")?;
    }

    // Money and limits, and whether the next entry fits them.
    s.push_str("\n【资金与风控】\n");
    let basis = open.iter().try_fold(ZERO, |n, (_, x)| n.plus(x.basis))?;
    let budget = (cfg.ratio == ZERO).then(|| cfg.fixed.min(cfg.max_order));
    if live {
        let cash = db::get::<Value>(c, "execution_cash")?
            .and_then(|v| v.as_str().and_then(|x| x.parse::<Amount>().ok()));
        let (funds, wallet) = (db::flag(c, "funds_ready")?, db::flag(c, "wallet_ready")?);
        writeln!(
            s,
            "执行钱包：{}；资金就绪 {}；钱包连接 {}",
            cash.map_or_else(|| "余额未知".to_owned(), |x| format!("{} U", short(x))),
            yes(funds),
            yes(wallet)
        )?;
        // Either flag stops every order, exits included. A source already listed as
        // down explains it, so only what is not yet said becomes a problem.
        let listed = |source: &str| down.iter().any(|d| d == source);
        if !funds {
            // The wallet check of the current and next market, the newest first.
            let mut latest: Option<(i64, bool)> = None;
            for (id, ..) in &rounds {
                if let Some(v) = db::get::<Value>(c, &format!("funds:{id}"))?
                    && let (Some(at), Some(clear)) =
                        (v["time"].as_i64(), v["orders_clear"].as_bool())
                    && latest.is_none_or(|(old, _)| at > old)
                {
                    latest = Some((at, clear));
                }
            }
            if latest.is_some_and(|(_, clear)| !clear) {
                p.push(
                    "Predict 账户里有未成交的挂单（网页上手动挂的也算），撤掉或成交前机器人不会下单"
                        .into(),
                );
            } else if !listed("执行钱包核对") {
                p.push(
                    "执行钱包资金未就绪，期间不会下单。刚成交后几秒内属正常，一直这样请查看日志"
                        .into(),
                );
            }
        }
        if !wallet && !listed("执行钱包 WS") {
            p.push("执行钱包连接未就绪，期间不会下单".into());
        }
        if !funds || !wallet {
            blocked.push("执行钱包未就绪".to_owned());
        }
        if let (Some(cash), Some(b)) = (cash, budget)
            && cash < b
        {
            blocked.push(format!("执行钱包只有 {} U", short(cash)));
            p.push(format!(
                "执行钱包只有 {} U，不够一单 {} U",
                short(cash),
                short(b)
            ));
        }
    }
    writeln!(
        s,
        "策略本金 {} U，现金 {} U，持仓成本 {} U",
        short(cfg.cash),
        short(pf.cash),
        short(basis)
    )?;
    writeln!(
        s,
        "今日已实现亏损 {} / {} U",
        short(pf.loss),
        short(cfg.loss)
    )?;
    match budget {
        Some(b) => write!(s, "每单固定 {} U", short(b))?,
        None => write!(
            s,
            "每单为目标买入额 × {}，最多 {} U",
            cfg.ratio,
            short(cfg.max_order)
        )?,
    }
    writeln!(
        s,
        "；单个市场最多 {} U，同时最多 {} 个市场",
        short(cfg.max_market),
        cfg.max_markets
    )?;
    writeln!(
        s,
        "跟单条件：{} 秒内主动买入满 {} U，{} 个钱包同向",
        cfg.window_ms / 1000,
        short(cfg.trigger),
        cfg.confirmations
    )?;
    // The part of Portfolio::can_open that does not depend on the market or the signal.
    let room = cfg.loss.saturating_sub(pf.loss.plus(basis)?);
    if pf.loss >= cfg.loss {
        blocked.push("今日亏损已达上限".into());
        p.push(format!(
            "今日已实现亏损 {} U 已达上限 {} U，今天不再开新仓",
            short(pf.loss),
            short(cfg.loss)
        ));
    } else if let Some(b) = budget {
        if b > pf.cash {
            blocked.push(format!("策略现金只有 {} U", short(pf.cash)));
            p.push(format!(
                "策略现金 {} U 不够一单 {} U",
                short(pf.cash),
                short(b)
            ));
        }
        if b > room {
            blocked.push(format!("亏损额度只剩 {} U", short(room)));
            p.push(format!(
                "今日亏损额度只剩 {} U，不够一单 {} U",
                short(room),
                short(b)
            ));
        }
    }
    if open.len() >= cfg.max_markets {
        blocked.push(format!("已在 {} 个市场持仓，名额已满", open.len()));
    }
    if blocked.is_empty() {
        writeln!(
            s,
            "下一单：额度够，可以开（亏损额度还剩 {} U）",
            short(room)
        )?;
    } else {
        writeln!(s, "下一单：暂时开不了（{}）", blocked.join("；"))?;
    }

    // Positions and orders.
    s.push_str("\n【持仓与订单】\n");
    if open.is_empty() {
        s.push_str("持仓：无\n");
    }
    for (id, x) in open.iter().take(5) {
        writeln!(
            s,
            "持仓：市场 {id} {} {} 份，成本 {} U，跟随 {}",
            x.dir.cn(),
            short(x.qty),
            short(x.basis),
            name(&x.leader)
        )?;
    }
    if open.len() > 5 {
        writeln!(s, "另有 {} 个持仓", open.len() - 5)?;
    }
    let (total, filled, failed, pending, unknown): (i64, i64, i64, i64, i64) = c.query_row(
        "SELECT count(*),count(*) FILTER(WHERE status='FILLED'),count(*) FILTER(WHERE status='FAILED'),
           count(*) FILTER(WHERE status IN ('UNKNOWN','PENDING')),count(*) FILTER(WHERE status='UNKNOWN')
         FROM intents",
        [],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
    )?;
    let ordered_today: i64 = c
        .prepare_cached(
            "SELECT count(*) FROM decisions WHERE observed_ms>=? AND intent IS NOT NULL",
        )?
        .query_row([today], |r| r.get(0))?;
    writeln!(
        s,
        "订单：今日 {ordered_today} 笔，累计 {total} 笔（全部成交 {filled}，失败 {failed}）"
    )?;
    if pending > 0 {
        writeln!(s, "未完成订单 {pending} 笔")?;
    }
    if unknown > 0 {
        p.push(format!(
            "有 {unknown} 笔订单状态未知，正在核对，期间那个市场不再下单"
        ));
    }

    // What the accounts we watch have been doing.
    s.push_str("\n【信号】\n");
    let signals = if live {
        w.live_allowlist.len()
    } else {
        w.signals().len()
    };
    writeln!(
        s,
        "跟随 {signals} 个钱包；关联账号 {} 个，候选复核 {} 个",
        g.accounts.len(),
        g.candidates.len()
    )?;
    let mut seen = 0i64;
    let mut late = 0i64;
    let mut reasons = vec![];
    let mut q = c.prepare_cached(
        "SELECT reason,count(*),sum(history) FROM decisions WHERE observed_ms>=?
         GROUP BY reason ORDER BY count(*) DESC,reason",
    )?;
    for row in q.query_map([today], |r| {
        Ok((
            r.get::<_, String>(0)?,
            r.get::<_, i64>(1)?,
            r.get::<_, i64>(2)?,
        ))
    })? {
        let (reason, n, history) = row?;
        seen = seen.saturating_add(n);
        late = late.saturating_add(history);
        if reasons.len() < 4 {
            reasons.push(format!("{} {n} 笔", clip(&reason, 16)));
        }
    }
    if seen == 0 {
        s.push_str("今日跟踪市场里的成交：0 笔\n");
    } else {
        write!(s, "今日跟踪市场里的成交 {seen} 笔")?;
        if late > 0 {
            write!(s, "（其中补账 {late} 笔）")?;
        }
        writeln!(s, "：{}", reasons.join("，"))?;
    }
    let last: Option<(String, String, String, String, i64, String)> = c
        .query_row(
            "SELECT market,wallet,side,outcome,observed_ms,reason FROM decisions ORDER BY rowid DESC LIMIT 1",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?, r.get(5)?)),
        )
        .optional()?;
    match last {
        Some((market, wallet, side, dir, at, reason)) => {
            let side = match side.as_str() {
                "BUY" => "买",
                "SELL" => "卖",
                _ => "成交",
            };
            let dir = match dir.as_str() {
                "U" => "涨",
                "D" => "跌",
                _ => "",
            };
            writeln!(
                s,
                "最近一笔：{} {} {side}{dir}（市场 {market}）→ {}",
                when(t, at),
                name(&wallet),
                clip(&reason, 20)
            )?;
        }
        None => s.push_str("最近一笔：还没有记录\n"),
    }
    if let Some(v) = db::get::<Value>(c, "elsewhere")? {
        let count = if v["day"].as_i64() == Some(beijing_day(t)) {
            v["count"].as_u64().unwrap_or(0)
        } else {
            0
        };
        write!(s, "其他市场：今日 {count} 笔")?;
        if let (Some(at), Some(wallet)) = (v["last"].as_i64(), v["wallet"].as_str()) {
            write!(s, "，最近 {} {}", when(t, at), name(wallet))?;
        }
        s.push('\n');
    }

    // Latency of real signals, and the last latency test.
    s.push_str("\n【延迟】\n");
    let timing = report::latency(c, w, 1, 0)?;
    let stages = &timing["signals"]["stages"];
    match stages["total"]["n"].as_u64() {
        Some(n) if n > 0 => {
            let p50 = |k: &str| ms(&stages[k]["p50"]);
            write!(
                s,
                "实时成交 {n} 笔的中位数：推送 {} ms，区块头 {} ms，决策 {} ms",
                p50("push"),
                p50("header"),
                p50("decision")
            )?;
            if stages["order"]["n"].as_u64().is_some_and(|n| n > 0) {
                write!(s, "，下单 {} ms", p50("order"))?;
            }
            writeln!(s, "，从出块算起共 {} ms", p50("total"))?;
        }
        _ => s.push_str("实时成交：还没有样本\n"),
    }
    if let Some(run) = timing["runs"].get(0) {
        let est = if live {
            &run["estimates"]["live_sent"]
        } else {
            &run["estimates"]["paper_buy"]
        };
        let at = run["started_ms"]
            .as_i64()
            .map_or_else(|| "时间未知".to_owned(), |x| when(t, x));
        writeln!(
            s,
            "最近测速：{at}，出块到{}中位数 {} ms",
            if live { "发出订单" } else { "模拟成交" },
            ms(&est["p50"])
        )?;
    } else {
        s.push_str("最近测速：没有\n");
    }

    // Telegram delivery and the latest alerts, without the replies to commands.
    let (sent, queued, undelivered): (i64, i64, i64) = c
        .prepare_cached(
            "SELECT count(*) FILTER(WHERE state='sent' AND sent_ms>=?1),
               count(*) FILTER(WHERE state='queued'),count(*) FILTER(WHERE state='failed')
             FROM delivery",
        )?
        .query_row([today], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?;
    let routes = db::get::<Vec<i64>>(c, "routes")?.is_some_and(|v| !v.is_empty());
    if routes {
        writeln!(
            s,
            "\n【提醒】今日已发 {sent} 条，排队 {queued} 条，发送失败 {undelivered} 条"
        )?;
    } else {
        s.push_str("\n【提醒】Telegram 仅预览，没有发送\n");
    }
    if queued > BACKLOG {
        p.push(format!("有 {queued} 条提醒排队未发"));
    }
    let mut latest = vec![];
    let mut q = c.prepare_cached(
        "SELECT kind,created_ms FROM alerts WHERE id NOT LIKE 'tg\\_cmd:%' ESCAPE '\\'
         ORDER BY rowid DESC LIMIT 3",
    )?;
    for row in q.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?)))? {
        let (kind, at) = row?;
        latest.push(format!("{} {}", when(t, at), clip(&kind, 12)));
    }
    if !latest.is_empty() {
        writeln!(s, "最近提醒：{}", latest.join("；"))?;
    }

    let mut out = String::from("全面检查\n");
    if p.is_empty() {
        out.push_str("结论：正常，没有需要处理的问题\n");
    } else {
        writeln!(out, "结论：有 {} 项需要注意", p.len())?;
        for x in &p {
            writeln!(out, "⚠️ {x}")?;
        }
    }
    out.push_str(&s);
    Ok(out.trim_end().to_owned())
}

/// Why opening is paused: a person, or the newest automatic pause, whichever came last.
fn pause_reason(c: &Connection, t: i64) -> Result<String> {
    let auto: Option<(i64, String)> = c
        .query_row(
            "SELECT created_ms,body FROM alerts WHERE kind='暂停新开仓' ORDER BY rowid DESC LIMIT 1",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    // Pause and emergency stop from a chat, the console or the command line.
    let manual: Option<i64> = c
        .query_row(
            "SELECT time_ms FROM audit WHERE kind='control' AND data IN ('\"Pause\"','\"Emergency\"')
             ORDER BY id DESC LIMIT 1",
            [],
            |r| r.get(0),
        )
        .optional()?;
    Ok(match (auto, manual) {
        (Some((at, body)), by) if by.is_none_or(|by| by < at) => {
            format!("{}，{}", gist(&body, 60), when(t, at))
        }
        (_, Some(at)) => format!("手动暂停，{}", when(t, at)),
        _ => "原因未记录".into(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{db::Control, orders::Position, protocol::Direction};
    use serde_json::json;

    /// 2026-12-16 22:32:28 in Beijing.
    const T: i64 = 1_797_431_548_000;
    const LEADER: &str = "0x5b19aae91267d7536a66479b276f5fdac0d0b72a";

    fn a(text: &str) -> Amount {
        text.parse().unwrap()
    }
    /// The public config and watchlist, with the limits this test reads pinned.
    fn ledger(live: bool) -> Result<(Connection, Config, Watchlist)> {
        let c = db::memory()?;
        let mut cfg = Config::load("config.json")?;
        (cfg.cash, cfg.loss, cfg.fixed, cfg.ratio) = (a("100"), a("20"), a("5"), ZERO);
        (cfg.max_order, cfg.max_market, cfg.max_markets) = (a("5"), a("10"), 1);
        (cfg.trigger, cfg.window_ms, cfg.confirmations) = (a("500"), 3000, 1);
        (cfg.asset, cfg.seconds) = ("BTC".into(), 300);
        db::put(&c, "live", &live)?;
        Ok((c, cfg, Watchlist::load("watchlist.json")?))
    }
    /// A live bot three hours in, between 5-minute rounds, with nothing wrong.
    fn healthy(c: &Connection) -> Result<()> {
        let today = beijing_day(T);
        for (key, value) in [
            ("heartbeat", json!(T - 2000)),
            ("started", json!(T - 3 * 3_600_000)),
            ("feed", json!("network")),
            ("health:BSC RPC", json!(true)),
            ("health:BSC WS", json!(true)),
            ("health:执行钱包核对", json!(true)),
            ("brief:BSC RPC", json!({"day": today, "count": 4})),
            ("brief:BSC WS", json!({"day": today - 1, "count": 9})),
            (
                "head",
                json!({"height": 139_697_856, "hash": "0xf2", "time": T - 1000}),
            ),
            (
                "nodes",
                json!({"rpc": "bsc-rpc.publicnode.com、rpc-bsc.48.club", "wss": "bsc-rpc.publicnode.com", "api": "api.predict.fun"}),
            ),
            // The round that ended, the one under way and the next.
            (
                "market_meta:5263336",
                json!({"id": "5263336", "start": T - 448_000, "end": T - 148_000}),
            ),
            (
                "market_meta:5263346",
                json!({"id": "5263346", "start": T - 148_000, "end": T + 152_000}),
            ),
            (
                "market_meta:5263356",
                json!({"id": "5263356", "start": T + 152_000, "end": T + 452_000}),
            ),
            ("funds_ready", json!(true)),
            ("wallet_ready", json!(true)),
            ("execution_cash", json!("150.06260576170212766")),
            (
                "funds:5263346",
                json!({"time": T - 2500, "orders_clear": true}),
            ),
            ("routes", json!([42])),
        ] {
            db::put(c, key, &value)?;
        }
        c.execute(
            "INSERT INTO books VALUES('5263346',?,?,'{}')",
            [T - 1500, T - 1400],
        )?;
        db::emit(c, "source:1", "数据源状态", T - 600_000, "BSC RPC 已恢复")?;
        c.execute("UPDATE delivery SET state='sent',sent_ms=?", [T - 599_000])?;
        Ok(())
    }

    #[test]
    fn a_healthy_ledger_reads_normal_section_by_section() -> Result<()> {
        assert_eq!(bjt(T), "2026-12-16 22:32:28");
        let (c, cfg, w) = ledger(true)?;
        healthy(&c)?;
        let accounts = Graph::load(&c, &w)?.accounts.len();
        let expected = format!(
            "全面检查
结论：正常，没有需要处理的问题

【运行】
程序：运行中，心跳 2 秒前，已运行 3 小时 0 分钟（19:32 启动）
版本：{}
开仓：允许

【数据源】3 项正常
今日短暂中断（已自动恢复）：BSC RPC 4 次
最新区块 139697856，1 秒前
节点（先用第一个，出错换下一个）：HTTPS bsc-rpc.publicnode.com、rpc-bsc.48.club；WSS bsc-rpc.publicnode.com

【市场】BTC 5 分钟
当前：5263346（22:30–22:35），盘口 1 秒前
下一期：5263356（22:35–22:40）

【资金与风控】
执行钱包：150.06 U；资金就绪 是；钱包连接 是
策略本金 100 U，现金 100 U，持仓成本 0 U
今日已实现亏损 0 / 20 U
每单固定 5 U；单个市场最多 10 U，同时最多 1 个市场
跟单条件：3 秒内主动买入满 500 U，1 个钱包同向
下一单：额度够，可以开（亏损额度还剩 20 U）

【持仓与订单】
持仓：无
订单：今日 0 笔，累计 0 笔（全部成交 0，失败 0）

【信号】
跟随 {} 个钱包；关联账号 {accounts} 个，候选复核 0 个
今日跟踪市场里的成交：0 笔
最近一笔：还没有记录

【延迟】
实时成交：还没有样本
最近测速：没有

【提醒】今日已发 1 条，排队 0 条，发送失败 0 条
最近提醒：22:22 数据源状态",
            version(),
            w.live_allowlist.len()
        );
        assert_eq!(text(&c, &cfg, &w, T)?, expected);
        Ok(())
    }

    #[test]
    fn problems_come_first_and_each_says_what_it_stops() -> Result<()> {
        let (c, cfg, w) = ledger(true)?;
        healthy(&c)?;
        // A person paused two hours ago; the strategy paused again a minute ago.
        c.execute(
            "INSERT INTO audit(time_ms,kind,data) VALUES(?,'control','\"Pause\"')",
            [T - 7_200_000],
        )?;
        db::put(&c, "pause", &true)?;
        db::emit(
            &c,
            "risk:x",
            "暂停新开仓",
            T - 60_000,
            "市场冻结或订单未决，已错过减仓，请核对实际持仓",
        )?;
        db::put(&c, "reorg", &true)?;
        db::put(&c, "health:BSC WS", &false)?;
        db::put(&c, "why:BSC WS", &"连接被对方重置")?;
        db::put(
            &c,
            "head",
            &json!({"height": 139_697_000, "time": T - 300_000}),
        )?;
        // An order left open on the website stops every order of the bot.
        db::put(&c, "funds_ready", &false)?;
        db::put(
            &c,
            "funds:5263346",
            &json!({"time": T - 2000, "orders_clear": false}),
        )?;
        db::put(
            &c,
            "funds:5263356",
            &json!({"time": T - 9000, "orders_clear": true}),
        )?;
        // Today's loss is at the limit.
        let mut pf = Portfolio::load(&c, &cfg, T)?;
        pf.loss = cfg.loss;
        pf.save(&c)?;
        // The current market is frozen. A frozen market that has ended does not matter.
        db::lock(&c, "5263346", "本人可卖份额低于策略净持仓")?;
        db::lock(&c, "5263300", "同键成交信息冲突，无法归并")?;
        c.execute(
            "INSERT INTO intents VALUES('i','h','5263346','UNKNOWN','chain','{}')",
            [],
        )?;
        for i in 0..19 {
            db::emit(&c, &format!("q{i}"), "数据源状态", T, "BSC WS 不可用")?;
        }
        let report = text(&c, &cfg, &w, T)?;
        let problems = [
            "已暂停开仓：市场冻结或订单未决，已错过减仓，请核对实际持仓，22:31。核对后在服务器上执行 sudo bash live.sh resume 解除",
            "检测到链重组，自动交易已冻结，需要人工复核",
            "数据源异常：BSC WS（连接被对方重置）",
            "最新区块停在 5 分钟前，链上数据可能中断",
            "市场 5263346 已冻结：本人可卖份额低于策略净持仓",
            "Predict 账户里有未成交的挂单（网页上手动挂的也算），撤掉或成交前机器人不会下单",
            "今日已实现亏损 20 U 已达上限 20 U，今天不再开新仓",
            "有 1 笔订单状态未知，正在核对，期间那个市场不再下单",
            // Two freezes and the pause also wait for Telegram.
            "有 22 条提醒排队未发",
        ];
        let mut lines = report.lines();
        assert_eq!(lines.next(), Some("全面检查"));
        assert_eq!(
            lines.next(),
            Some(format!("结论：有 {} 项需要注意", problems.len()).as_str())
        );
        for problem in problems {
            assert_eq!(lines.next(), Some(format!("⚠️ {problem}").as_str()));
        }
        assert_eq!(lines.next(), Some(""));
        assert_eq!(lines.next(), Some("【运行】"));
        for line in [
            "开仓：已暂停（市场冻结或订单未决，已错过减仓，请核对实际持仓，22:31），仍会跟随减仓",
            "链重组：已冻结，等待人工复核",
            "【数据源】2 项正常，1 项异常",
            "异常：BSC WS（连接被对方重置）",
            "最新区块 139697000，5 分钟前",
            "冻结：5263346（本人可卖份额低于策略净持仓）",
            "已结束市场的冻结 1 个，不影响新市场",
            "执行钱包：150.06 U；资金就绪 否；钱包连接 是",
            "下一单：暂时开不了（已暂停开仓；链重组冻结中；执行钱包未就绪；今日亏损已达上限）",
            "未完成订单 1 笔",
        ] {
            assert!(report.lines().any(|l| l == line), "{line}\n{report}");
        }
        // Stays inside one Telegram message.
        assert!(report.encode_utf16().count() <= 4000);
        Ok(())
    }

    #[test]
    fn a_wallet_that_is_not_ready_is_said_once() -> Result<()> {
        let (c, cfg, w) = ledger(true)?;
        healthy(&c)?;
        db::put(&c, "funds_ready", &false)?;
        db::put(&c, "wallet_ready", &false)?;
        let report = text(&c, &cfg, &w, T)?;
        for line in [
            "结论：有 2 项需要注意",
            "⚠️ 执行钱包资金未就绪，期间不会下单。刚成交后几秒内属正常，一直这样请查看日志",
            "⚠️ 执行钱包连接未就绪，期间不会下单",
            "执行钱包：150.06 U；资金就绪 否；钱包连接 否",
            "下一单：暂时开不了（执行钱包未就绪）",
        ] {
            assert!(report.lines().any(|l| l == line), "{line}\n{report}");
        }
        // A source that is down already says why. Too little money is said as well.
        db::put(&c, "health:执行钱包核对", &false)?;
        db::put(&c, "health:执行钱包 WS", &false)?;
        db::put(&c, "execution_cash", &"3.5")?;
        let report = text(&c, &cfg, &w, T)?;
        for line in [
            "结论：有 3 项需要注意",
            "⚠️ 数据源异常：执行钱包 WS",
            "⚠️ 数据源异常：执行钱包核对",
            "⚠️ 执行钱包只有 3.5 U，不够一单 5 U",
            "下一单：暂时开不了（执行钱包未就绪；执行钱包只有 3.5 U）",
        ] {
            assert!(report.lines().any(|l| l == line), "{line}\n{report}");
        }
        Ok(())
    }

    #[test]
    fn a_stopped_bot_paper_mode_and_an_empty_ledger() -> Result<()> {
        let (c, cfg, w) = ledger(false)?;
        let report = text(&c, &cfg, &w, T)?;
        for line in [
            "⚠️ 程序没有运行",
            "⚠️ 没有找到当前或下一期市场，暂时不会跟单",
            "程序：没有运行",
            "【数据源】0 项正常",
            "最新区块：还没有",
            "当前：无",
            "【提醒】Telegram 仅预览，没有发送",
        ] {
            assert!(report.lines().any(|l| l == line), "{line}\n{report}");
        }
        assert!(!report.contains("执行钱包"), "{report}");
        // Paper mode follows the paper signals and resumes from the command line.
        let signals = format!("跟随 {} 个钱包；", w.signals().len());
        assert!(report.contains(&signals), "{report}");
        db::put(&c, "heartbeat", &(T - 60_000))?;
        db::put(&c, "head", &json!({"height": 1, "time": T - 600_000}))?;
        db::put(&c, "feed", &"network")?;
        db::control(&c, Control::Emergency)?;
        let report = text(&c, &cfg, &w, T)?;
        for line in [
            "⚠️ 程序心跳停在 1 分钟前，可能卡住或已退出",
            "⚠️ 紧急停止中，全部自动交易已冻结。核对持仓后在服务器上执行 predict-cluster resume 解除",
            "程序：心跳停在 1 分钟前",
            "开仓：紧急停止中，全部自动交易已冻结",
        ] {
            assert!(report.lines().any(|l| l == line), "{line}\n{report}");
        }
        // A stopped feed is the program, not the chain.
        assert!(!report.contains("链上数据可能中断"), "{report}");
        Ok(())
    }

    #[test]
    fn positions_signals_and_latency_are_shown_from_the_ledger() -> Result<()> {
        let (c, cfg, w) = ledger(true)?;
        healthy(&c)?;
        let mut pf = Portfolio::load(&c, &cfg, T)?;
        pf.cash = a("95");
        pf.positions.insert(
            "5263346".into(),
            Position {
                leader: LEADER.into(),
                dir: Direction::U,
                qty: a("9.615384"),
                basis: a("5"),
                spent: a("5"),
                opens: 1,
                sold: false,
                seq: 1,
            },
        );
        // A leftover under the smallest order is not an open position.
        pf.positions.insert(
            "5263336".into(),
            Position {
                leader: "0x00000000000000000000000000000000000000aa".into(),
                dir: Direction::D,
                qty: a("0.004"),
                basis: ZERO,
                spent: a("5"),
                opens: 1,
                sold: true,
                seq: 1,
            },
        );
        pf.save(&c)?;
        // Yesterday's fill, a late one from history, our live buy, and two skips.
        let decisions = [
            (
                "1",
                T - 90_000_000,
                T - 90_000_000,
                0,
                "BUY",
                "U",
                "未首次跨线",
                None,
            ),
            (
                "2",
                T - 50_000,
                T - 50_000,
                1,
                "BUY",
                "U",
                "未首次跨线",
                None,
            ),
            (
                "3",
                T - 40_000,
                T - 39_940,
                0,
                "BUY",
                "U",
                "BUY",
                Some("h1"),
            ),
            (
                "4",
                T - 30_000,
                T - 30_000,
                0,
                "SELL",
                "U",
                "无对应策略仓位",
                None,
            ),
            (
                "5",
                T - 20_000,
                T - 20_000,
                0,
                "BUY",
                "D",
                "未首次跨线",
                None,
            ),
        ];
        for (id, observed, decided, history, side, dir, reason, intent) in decisions {
            c.execute(
                "INSERT INTO decisions VALUES(?1,'5263346',?2,?3,?4,?5,?5,?6,?7,?8,40,10,NULL,?9)",
                rusqlite::params![
                    id, LEADER, side, dir, observed, decided, history, reason, intent
                ],
            )?;
        }
        // The buy's block came 300 ms before its log, the header was checked 50 ms
        // after the log, and the request left 100 ms after the decision began.
        c.execute(
            "INSERT INTO timings VALUES('3',?,?,?)",
            [T - 40_300, T - 39_950, T - 39_945],
        )?;
        c.execute(
            "INSERT INTO intents VALUES('i','h1','5263346','FILLED','chain','{}')",
            [],
        )?;
        db::put(&c, "transmit:h1", &(T - 39_840))?;
        db::put(
            &c,
            "elsewhere",
            &json!({"day": beijing_day(T), "count": 3, "last": T - 120_000, "wallet": "0x00000000000000000000000000000000000000bb"}),
        )?;
        c.execute(
            "INSERT INTO latency_runs(started_ms,report) VALUES(?,?)",
            rusqlite::params![
                T - 86_400_000,
                json!({"started_ms": T - 86_400_000, "estimates": {"live_sent": {"p50": 812.3}, "paper_buy": {"p50": 640.0}}}).to_string()
            ],
        )?;
        let report = text(&c, &cfg, &w, T)?;
        let name = Graph::load(&c, &w)?.accounts[LEADER].name.clone();
        for line in [
            "策略本金 100 U，现金 95 U，持仓成本 5 U".to_owned(),
            "下一单：暂时开不了（已在 1 个市场持仓，名额已满）".to_owned(),
            format!("持仓：市场 5263346 涨 9.61 份，成本 5 U，跟随 {name}"),
            "订单：今日 1 笔，累计 1 笔（全部成交 1，失败 0）".to_owned(),
            "今日跟踪市场里的成交 4 笔（其中补账 1 笔）：未首次跨线 2 笔，BUY 1 笔，无对应策略仓位 1 笔"
                .to_owned(),
            format!("最近一笔：22:32 {name} 买跌（市场 5263346）→ 未首次跨线"),
            "其他市场：今日 3 笔，最近 22:30 0x00000000…".to_owned(),
            "实时成交 1 笔的中位数：推送 300 ms，区块头 50 ms，决策 0.04 ms，下单 100 ms，从出块算起共 460 ms"
                .to_owned(),
            "最近测速：12-15 22:32，出块到发出订单中位数 812 ms".to_owned(),
        ] {
            assert!(report.lines().any(|l| l == line), "{line}\n{report}");
        }
        // Filling the open market's slot is not a problem by itself.
        assert!(report.contains("结论：正常"), "{report}");
        Ok(())
    }

    #[test]
    fn the_pause_reason_is_whichever_came_last() -> Result<()> {
        let (c, _, _) = ledger(true)?;
        db::put(&c, "pause", &true)?;
        assert_eq!(pause_reason(&c, T)?, "原因未记录");
        let manual = |at: i64, what: &str| {
            c.execute(
                "INSERT INTO audit(time_ms,kind,data) VALUES(?,'control',?)",
                rusqlite::params![at, format!("\"{what}\"")],
            )
        };
        manual(T - 3_600_000, "Pause")?;
        assert_eq!(pause_reason(&c, T)?, "手动暂停，21:32");
        db::emit(
            &c,
            "risk:a",
            "暂停新开仓",
            T - 60_000,
            "退出没有全部成交\n请核对剩余持仓",
        )?;
        assert_eq!(
            pause_reason(&c, T)?,
            "退出没有全部成交；请核对剩余持仓，22:31"
        );
        // A resume is not a pause, and an emergency stop by a person is.
        manual(T - 30_000, "Resume")?;
        assert_eq!(
            pause_reason(&c, T)?,
            "退出没有全部成交；请核对剩余持仓，22:31"
        );
        manual(T - 10_000, "Emergency")?;
        assert_eq!(pause_reason(&c, T)?, "手动暂停，22:32");
        Ok(())
    }

    #[test]
    fn times_and_amounts_read_the_way_people_say_them() {
        for (then, said) in [
            (T + 5000, "刚刚"),
            (T, "刚刚"),
            (T - 999, "刚刚"),
            (T - 1000, "1 秒前"),
            (T - 59_999, "59 秒前"),
            (T - 60_000, "1 分钟前"),
            (T - 3_599_999, "59 分钟前"),
            (T - 3_600_000, "1 小时前"),
            (T - 86_399_999, "23 小时前"),
            (T - 86_400_000, "1 天前"),
            (i64::MIN, "106751991167 天前"),
        ] {
            assert_eq!(ago(T, then), said, "{then}");
        }
        for (ms, said) in [
            (-5, "不到 1 分钟"),
            (59_999, "不到 1 分钟"),
            (60_000, "1 分钟"),
            (3_599_999, "59 分钟"),
            (3_600_000, "1 小时 0 分钟"),
            (5 * 3_600_000 + 5 * 60_000, "5 小时 5 分钟"),
            (86_400_000 + 7_200_000, "1 天 2 小时"),
        ] {
            assert_eq!(span(ms), said, "{ms}");
        }
        assert!(span(i64::MAX).ends_with("小时"));
        // Five minutes past midnight: the minutes before it belong to the day before.
        let midnight = T + 5_252_000;
        assert_eq!(bjt(midnight), "2026-12-17 00:00:00");
        assert_eq!(when(midnight + 300_000, midnight), "00:00");
        assert_eq!(when(midnight + 300_000, midnight - 1), "12-16 23:59");
        assert_eq!(when(T, T - 60_000), "22:31");
        assert_eq!(clock(T), "22:32");
        assert_eq!(when(T, i64::MAX), "时间未知");
        assert_eq!(clock(i64::MIN), "时间未知");
        for (text, said) in [
            ("150.06260576170212766", "150.06"),
            ("50", "50"),
            ("0.5", "0.5"),
            ("1.10", "1.1"),
            ("1.05", "1.05"),
            ("12.999", "12.99"),
            ("0.009", "0"),
            ("0", "0"),
        ] {
            assert_eq!(short(a(text)), said, "{text}");
        }
        assert_eq!(short(Amount(u128::MAX)), "340282366920938463463.37");
        for (value, said) in [
            (json!(null), "-"),
            (json!(812.3), "812"),
            (json!(9.94), "9.9"),
            (json!(0.456), "0.46"),
        ] {
            assert_eq!(ms(&value), said);
        }
        assert_eq!(
            gist(
                "【实盘 · 暂停新开仓】2026-12-16 22:31:34 北京时间\n第一行\n第二行",
                60
            ),
            "第一行；第二行"
        );
        assert_eq!(gist("没有标题", 2), "没有");
    }
}
