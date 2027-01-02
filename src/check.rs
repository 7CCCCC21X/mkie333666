//! Read-only reports for people: 全面检查 (Telegram /check, `predict-cluster report`
//! and the daily report), 最近决策 and 订单持仓. They only read the ledger. Nothing
//! here may fail a chat command: one that failed would be asked for again after every
//! restart, so `snapshot` turns an error or a panic into the reply.
pub(crate) use crate::units::{clock, price, short};
use crate::{
    config::{Config, Watchlist, daily_minute},
    db,
    engine::exit_limit_ms,
    follow,
    monitor::Graph,
    net::predict::period,
    orders::{self, Intent, Portfolio},
    protocol::{MIN_SHARES, Side},
    report, review,
    risk::{AddLimit, Risk, TotalLoss},
    units::{Amount, ONE, ZERO, beijing_day, bjt, clip},
};
use anyhow::{Result, bail};
use rusqlite::{Connection, OptionalExtension};
use serde_json::Value;
use std::{collections::BTreeMap, env, fmt::Write};

/// What `version` says of a build that was not given its commit.
const NO_COMMIT: &str = "未记录";
/// The build of the resident process that last started on this ledger.
const RESIDENT_BUILD: &str = "resident_build";

/// The commit the binary was built from, when the build passed one in.
pub fn version() -> &'static str {
    match option_env!("BUILD_COMMIT").map(str::trim) {
        Some(v) if !v.is_empty() => v,
        _ => NO_COMMIT,
    }
}

/// Records which build the resident process is. Called once, at its start.
pub fn record_build(c: &Connection) -> Result<()> {
    db::put(c, RESIDENT_BUILD, version())
}

/// Whether the resident process that last started on this ledger is the build `mine`.
/// After an update the console can be newer than the bot that is still running, and that
/// bot may not read a setting the console writes, or may ignore it. A build without a
/// recorded commit, on either side, cannot be told apart and counts as the same.
pub fn same_build(c: &Connection, mine: &str) -> Result<bool> {
    if mine == NO_COMMIT {
        return Ok(true);
    }
    Ok(db::get::<String>(c, RESIDENT_BUILD)?.is_some_and(|its| its == NO_COMMIT || its == mine))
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
/// The text of an alert without its header line, up to an empty line, on one line and clipped.
pub(crate) fn gist(body: &str, n: usize) -> String {
    let text = body.split_once('\n').map_or(body, |(_, rest)| rest);
    let first = text.split("\n\n").next().unwrap_or(text);
    clip(&first.replace('\n', "；"), n)
}
/// Beijing time to the second: "22:31:05" on the day of `t`, "12-15 22:31:05" before.
fn stamp(t: i64, ms: i64) -> String {
    let full = bjt(ms);
    let part = if beijing_day(ms) == beijing_day(t) {
        full.get(11..)
    } else {
        full.get(5..)
    }
    .map(str::to_owned);
    part.unwrap_or(full)
}
/// When the Beijing day of `t` began.
fn day_start(t: i64) -> i64 {
    beijing_day(t)
        .saturating_mul(86_400_000)
        .saturating_sub(28_800_000)
}
/// Minutes since midnight in Beijing.
fn beijing_minute(t: i64) -> i64 {
    t.saturating_add(28_800_000).rem_euclid(86_400_000) / 60_000
}

/// The command that lifts a pause or an emergency stop, run on the server.
/// What one order costs at least, and how to name it. A fixed amount is known ahead. By
/// ratio the cost follows the trader's buy, and is never under the venue's smallest order.
pub(crate) fn least_order(cfg: &Config) -> (Amount, String) {
    if cfg.ratio == ZERO {
        let one = cfg.fixed.min(cfg.max_order);
        (one, format!("一单 {} U", short(one)))
    } else {
        let one = crate::net::predict::MIN_BUY;
        (one, format!("最小的一单 {} U", short(one)))
    }
}
pub(crate) fn resume_command(live: bool) -> &'static str {
    if live {
        "sudo bash live.sh resume"
    } else {
        "predict-cluster resume"
    }
}
/// The command that lifts a reorganisation stop, run on the server before `resume_command`.
pub(crate) fn recover_command(live: bool) -> &'static str {
    if live {
        "sudo bash live.sh recover"
    } else {
        "predict-cluster recover"
    }
}
/// The command that closes an order without a result by hand. Only a live ledger has any.
pub(crate) const SETTLE: &str = "sudo bash live.sh settle";

/// Account names by address, for the people reading a report.
pub(crate) struct Names(BTreeMap<String, String>);
impl Names {
    pub(crate) fn new(g: &Graph) -> Self {
        let mut map: BTreeMap<String, String> = g
            .deleted_names
            .iter()
            .filter(|(_, name)| !name.trim().is_empty())
            .map(|(a, name)| (a.clone(), clip(name, 20)))
            .collect();
        for (a, x) in &g.accounts {
            if !x.name.trim().is_empty() {
                map.insert(a.clone(), clip(&x.name, 20));
            }
        }
        map.extend(g.poly_labels.clone());
        Self(map)
    }
    /// The name, or the start of the address for an account the graph does not know.
    pub(crate) fn of(&self, a: &str) -> String {
        if let Some(name) = self.0.get(a) {
            return name.clone();
        }
        if let Some(address) = crate::poly::address_of(a) {
            return crate::poly::label(address, "");
        }
        a.get(..10)
            .map_or_else(|| a.to_owned(), |s| format!("{s}…"))
    }
}

/// Runs a report on one snapshot of the ledger. An error, or a bug that panics,
/// comes back as an error, never as a panic of the caller.
pub fn snapshot(
    db: &mut rusqlite::Connection,
    report: impl FnOnce(&Connection) -> Result<String>,
) -> Result<String> {
    let tx = db.transaction()?;
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| report(&tx)))
        .unwrap_or_else(|_| Err(anyhow::anyhow!("检查程序出错")))
}

/// The report for `t`, in plain text.
pub fn text(c: &Connection, cfg: &Config, w: &Watchlist, t: i64) -> Result<String> {
    // The money limits in force, which the web console can change.
    let cfg = &Risk::config(c, cfg)?;
    let live = db::flag(c, "live")?;
    let g = Graph::load(c, w)?;
    let names = Names::new(&g);
    let name = |a: &str| names.of(a);
    let pf = Portfolio::load(c, cfg, t)?;
    let open: Vec<_> = pf
        .positions
        .iter()
        .filter(|(_, x)| x.qty >= MIN_SHARES)
        .collect();
    let today = day_start(t);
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
    let resume = resume_command(live);
    if db::flag(c, "emergency")? {
        s.push_str("开仓：紧急停止中，全部自动交易已冻结\n");
        p.push(emergency_line(resume));
        blocked.push("紧急停止中".to_owned());
    } else if db::flag(c, "pause")? {
        let paused = Paused::load(c)?;
        writeln!(s, "开仓：已暂停（{}），仍会跟随减仓", paused.told(t))?;
        p.push(paused.line(c, t, resume)?);
        blocked.push("已暂停开仓".to_owned());
    } else {
        s.push_str("开仓：允许\n");
    }
    if db::flag(c, "reorg")? {
        s.push_str("链重组：停机中，等待人工解除\n");
        p.push(reorg_line(live, resume));
        blocked.push("链重组冻结中".to_owned());
    }
    if db::flag(c, "reconcile_only")? {
        s.push_str("运行模式：仅对账只读（不发实盘或模拟买单/卖单）\n");
        blocked.push("仅对账只读模式".to_owned());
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
    if let Some(degraded) = db::get::<BTreeMap<String, String>>(c, "ws_degraded")?
        && !degraded.is_empty()
    {
        let items = degraded
            .iter()
            .map(|(h, w)| format!("{h}（{}）", clip(w, 60)))
            .collect::<Vec<_>>()
            .join("；");
        writeln!(s, "降级 WSS 节点（其余节点仍在运行）：{items}")?;
        p.push(format!("部分 BSC WSS 节点异常：{items}"));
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
                    // The program says the same of its record, with more of the reason.
                    let told = down.iter().any(|d| d == crate::net::chain::RECORD);
                    if running && network && !told && t.saturating_sub(time) > HEAD_STALE_MS {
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
        let wss = list("wss");
        if wss.contains('、') {
            writeln!(
                s,
                "节点：HTTPS {}（出错换下一个）；WSS {wss}（多节点并行竞速）",
                list("rpc")
            )?;
        } else {
            writeln!(
                s,
                "节点（先用第一个，出错换下一个）：HTTPS {}；WSS {wss}",
                list("rpc")
            )?;
        }
    }

    // Markets: the round under way and the next one, and frozen markets.
    writeln!(s, "\n【市场】{}", period(cfg))?;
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
    let mut pending_markets: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
    let mut pq = c.prepare_cached(
        "SELECT DISTINCT market FROM intents WHERE status IN ('UNKNOWN','PENDING')",
    )?;
    for mid in pq.query_map([], |r| r.get::<_, String>(0))? {
        pending_markets.insert(mid?);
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
        let matters = rounds.iter().any(|r| r.0 == *id)
            || open
                .iter()
                .any(|(k, _)| crate::orders::pos_market(k) == id.as_str())
            || pending_markets.contains(id);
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
    let risk = Risk::load(c, cfg)?;
    let total = TotalLoss::load(c, &risk)?;
    let basis = open.iter().try_fold(ZERO, |n, (_, x)| n.plus(x.basis))?;
    let budget = (cfg.ratio == ZERO).then(|| cfg.fixed.min(cfg.max_order));
    let (least, one) = least_order(cfg);
    let mut live_unred = ZERO;
    if live {
        let cash = db::get::<Value>(c, "execution_cash")?
            .and_then(|v| v.as_str().and_then(|x| x.parse::<Amount>().ok()));
        let cash_dirty = db::flag(c, "cash_dirty")?;
        let (funds, wallet) = (db::flag(c, "funds_ready")?, db::flag(c, "wallet_ready")?);
        let wallet_desc = match cash {
            Some(x) if cash_dirty => {
                format!(
                    "链上快照 {} U，可用 {} U（成交同步中）",
                    short(x),
                    short(pf.cash)
                )
            }
            Some(x) => format!("{} U", short(x)),
            None => "余额未知".to_owned(),
        };
        writeln!(
            s,
            "执行钱包：{wallet_desc}；资金就绪 {}；钱包连接 {}",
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
        if let Some(cash) = cash {
            let avail = if cash_dirty { pf.cash } else { cash };
            live_unred = crate::orders::live_unredeemed(c, avail)?;
            if avail < least {
                blocked.push(format!("执行钱包只有 {} U", short(avail)));
                p.push(format!("执行钱包只有 {} U，不够{one}", short(avail)));
            } else if avail > ZERO {
                // Flag live risk limits that no longer protect the real wallet balance.
                if cfg.loss > avail {
                    p.push(format!(
                        "今日亏损上限 {} U 超过执行钱包余额 {} U，建议调低以起到日止损保护",
                        short(cfg.loss),
                        short(avail)
                    ));
                }
                if let Some(t) = &total {
                    let money = avail.plus(basis)?.plus(live_unred)?;
                    p.extend(t.too_high(&risk, money));
                }
                if let Some(b) = budget
                    && b > ZERO
                    && b.0.saturating_mul(5) > avail.0
                {
                    let pct = (b.0 as f64 / avail.0 as f64 * 100.0).round() as u64;
                    let survive = (avail.0 / b.0) as u64;
                    p.push(format!(
                        "单笔 {} U 占执行钱包余额 {} U 的 {pct}%（高风险，当前余额最多连续亏 {survive} 单）",
                        short(b),
                        short(avail)
                    ));
                }
            }
        }
    }
    let (pending_principal, pending_fee) = crate::orders::pending_buy_breakdown(c)?;
    let pending_hold = pending_principal.plus(pending_fee)?;
    if live {
        if live_unred > ZERO {
            writeln!(
                s,
                "可用余额：执行钱包全部可用（持仓成本 {} U，待兑付赢单约 {} U）",
                short(basis),
                short(live_unred)
            )?;
        } else {
            writeln!(
                s,
                "可用余额：执行钱包全部可用（持仓成本 {} U）",
                short(basis)
            )?;
        }
    } else {
        writeln!(
            s,
            "策略本金 {} U，现金 {} U，持仓成本 {} U",
            short(cfg.cash),
            short(pf.cash),
            short(basis)
        )?;
    }
    if pending_hold > ZERO {
        if pending_fee > ZERO {
            writeln!(
                s,
                "在途买入预占：{} U（本金 {} U + 最大费率预占 {} U）",
                short(pending_hold),
                short(pending_principal),
                short(pending_fee)
            )?;
        } else {
            writeln!(s, "在途买入预占：{} U", short(pending_hold))?;
        }
    }
    writeln!(
        s,
        "今日已实现亏损 {} / {} U",
        short(pf.loss),
        short(cfg.loss)
    )?;
    if let Some(t) = &total {
        writeln!(s, "{}", t.line(&risk))?;
    }
    match budget {
        Some(b) => write!(s, "每单固定 {} U", short(b))?,
        None => {
            let mode_basis = match risk.sizing_mode {
                crate::risk::SizingMode::TargetCash => "目标买入额",
                crate::risk::SizingMode::TargetShares => "目标买入份额",
                crate::risk::SizingMode::Balance => "可用余额",
                crate::risk::SizingMode::TargetNetPosition => "目标实时净持仓",
            };
            write!(
                s,
                "每单为{mode_basis} × {}，最多 {} U",
                crate::risk::format_pct(cfg.ratio),
                short(cfg.max_order)
            )?;
        }
    }
    if risk.max_balance_pct > ZERO {
        write!(
            s,
            "，且不超过余额 {}",
            crate::risk::format_pct(risk.max_balance_pct)
        )?;
    }
    writeln!(
        s,
        "；单个市场最多 {} U，同时最多 {} 个市场",
        short(cfg.max_market),
        cfg.max_markets
    )?;
    if !risk.copy_mode.is_default() {
        writeln!(s, "跟单模式：{}", risk.copy_mode.cn())?;
    }
    if risk.sizing_mode == crate::risk::SizingMode::TargetNetPosition {
        writeln!(
            s,
            "净持仓跟单：连续加仓 {} · 漏单补齐 {} · 补齐按当前价 {} · 确认后自动补单 {} · 小额合并 {} · 允许手动接管 {}",
            if risk.net_continuous_add {
                "开"
            } else {
                "关"
            },
            if risk.catchup_enabled {
                format!(
                    "开（有效期 {} 秒{}）",
                    crate::net_pos::effective_catchup_age_ms(&risk) / 1000,
                    if risk.catchup_max_order > ZERO {
                        format!("，上限 {} U", short(risk.catchup_max_order))
                    } else {
                        String::new()
                    }
                )
            } else {
                "关".to_owned()
            },
            if risk.catchup_use_current_limit {
                "开"
            } else {
                "关"
            },
            if risk.auto_sync_in_flight {
                "开"
            } else {
                "关"
            },
            if risk.small_fill_accumulate {
                "开"
            } else {
                "关"
            },
            if risk.allow_manual_takeover {
                "开"
            } else {
                "关"
            },
        )?;
    }
    let buy_flow = if risk.follow_maker_buys {
        "主动买入或被动挂单"
    } else {
        "主动买入"
    };
    if risk.instant_follow {
        write!(
            s,
            "跟单条件：即时跟单（一有{buy_flow}就自动跟，已关闭 {} 秒满 {} U 门槛），{} 个钱包同向",
            cfg.window_ms / 1000,
            short(cfg.trigger),
            cfg.confirmations
        )?;
    } else {
        write!(
            s,
            "跟单条件：{} 秒内{buy_flow}满 {} U，{} 个钱包同向",
            cfg.window_ms / 1000,
            short(cfg.trigger),
            cfg.confirmations
        )?;
    }
    write!(s, "，固定追价 +{}", price(cfg.chase))?;
    if risk.max_price.is_some() {
        write!(s, "，最高买价 {}", price(cfg.max_price))?;
    }
    if risk.max_chase_pct > ZERO {
        write!(
            s,
            "，相对追价上限 +{}",
            crate::risk::format_pct(risk.max_chase_pct)
        )?;
    }
    if risk.exact_tick_recovery {
        s.push_str("，单笔精确跳档还原开");
    }
    if risk.dynamic_shrink {
        write!(
            s,
            "，动态缩单 ≥ {}",
            crate::risk::format_pct(risk.effective_min_fill_ratio())
        )?;
    }
    if risk.limit_wait_ms > 0 {
        write!(s, "，限价短等 {} ms", risk.limit_wait_ms)?;
    }
    if risk.ioc_buys {
        s.push_str("，实盘买单 IOC（可部分成交）");
    }
    if risk.final_sooner {
        s.push_str("，确认加快开（按链上最终确认）");
    }
    if risk.ahead_buys {
        s.push_str("，提前下单开（买入没上链就跟）");
    } else if risk.ahead_watch {
        s.push_str("，提前看开（只记录）");
    }
    if risk.ahead_buys || risk.ahead_watch {
        s.push_str(crate::ahead::lacks_nodes(c)?);
    }
    match risk.add_limit(None) {
        AddLimit::Disabled => {}
        AddLimit::Max(n) => write!(s, "，同地址最多加仓 {n} 次")?,
        AddLimit::Unlimited => s.push_str("，同地址加仓不限次数"),
    }
    s.push_str(&risk.unlimited_note(&crate::risk::wallet_rules(c)?));
    if risk.requote_on_zero_fill {
        if live {
            s.push_str("，零成交影子重报实验开（只读不发实盘单）");
        } else {
            s.push_str("，零成交模拟重报开");
        }
    }
    if !risk.allow_pre_round {
        s.push_str("，盘前开仓关闭");
    } else if risk.pre_round_secs > 0
        || risk.pre_round_max_order > ZERO
        || !risk.pre_round_allow_add
    {
        s.push_str("，盘前开仓有限制");
    }
    s.push('\n');
    let streaks = crate::risk::StreakState::load(c, t)?;
    let cooling: Vec<String> = streaks
        .wallet_cooldown
        .iter()
        .filter(|(_, until)| **until > t)
        .map(|(a, until)| format!("{}（至 {}）", name(a), clock(*until)))
        .collect();
    if risk.max_loss_streak > 0
        || risk.wallet_loss_streak > 0
        || streaks.global_losses > 0
        || !cooling.is_empty()
    {
        let mut parts = vec![];
        if risk.max_loss_streak > 0 {
            parts.push(format!(
                "全局连亏 {} / {} 期暂停",
                streaks.global_losses, risk.max_loss_streak
            ));
        } else if streaks.global_losses > 0 {
            parts.push(format!("当前全局连亏 {} 期", streaks.global_losses));
        }
        if risk.wallet_loss_streak > 0 {
            let mins = if risk.wallet_cooldown_mins > 0 {
                risk.wallet_cooldown_mins
            } else {
                30
            };
            parts.push(format!(
                "单钱包连亏 {} 期冷却 {} 分钟",
                risk.wallet_loss_streak, mins
            ));
        }
        if !cooling.is_empty() {
            parts.push(format!("冷却中：{}", cooling.join("、")));
        }
        writeln!(s, "连亏保护：{}", parts.join("；"))?;
    }
    // The part of Portfolio::can_open that does not depend on the market or the signal.
    let held = basis.plus(pending_hold)?;
    let mut room = cfg.loss.saturating_sub(pf.loss.plus(held)?);
    if pf.loss >= cfg.loss {
        blocked.push("今日亏损已达上限".into());
        p.push(format!(
            "今日已实现亏损 {} U 已达上限 {} U，今天不再开新仓",
            short(pf.loss),
            short(cfg.loss)
        ));
    } else {
        if !live && least > pf.cash {
            blocked.push(format!("策略现金只有 {} U", short(pf.cash)));
            p.push(format!("策略现金 {} U 不够{one}", short(pf.cash)));
        }
        if least > room {
            blocked.push(format!("亏损额度只剩 {} U", short(room)));
            p.push(format!("今日亏损额度只剩 {} U，不够{one}", short(room)));
        }
    }
    if let Some(t) = &total {
        let left = t.room(&risk, held)?;
        if least > left {
            blocked.push(format!("累计亏损额度只剩 {} U", short(left)));
            // Once it has paused opening, the pause names it.
            if !t.stopped {
                p.push(if budget.is_none() && left == ZERO {
                    "累计亏损额度已用完".to_owned()
                } else {
                    format!("累计亏损额度只剩 {} U，不够{one}", short(left))
                });
            }
        }
        room = room.min(left);
    }
    let distinct_open_markets: std::collections::BTreeSet<&str> = open
        .iter()
        .map(|(k, _)| crate::orders::pos_market(k))
        .collect();
    if distinct_open_markets.len() >= cfg.max_markets {
        blocked.push(format!(
            "已在 {} 个市场持仓，名额已满",
            distinct_open_markets.len()
        ));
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
        let market = crate::orders::pos_market(id);
        writeln!(
            s,
            "持仓：市场 {market} {} {} 份，成本 {} U，跟随 {}",
            x.dir.cn(),
            short(x.qty),
            short(x.basis),
            name(&x.leader)
        )?;
    }
    if open.len() > 5 {
        writeln!(s, "另有 {} 个持仓", open.len() - 5)?;
    }
    for h in pf.hedges() {
        let up_pnl = review::money(h.if_up_wins_wei);
        let down_pnl = review::money(h.if_down_wins_wei);
        let tag = if h.guaranteed_loss {
            " ⚠️ 双边结算均预计亏损"
        } else {
            "（仅提醒）"
        };
        writeln!(
            s,
            "反向持仓：市场 {} 买涨 {} 份({} U) + 买跌 {} 份({} U)，配对 {} 份，合计 {} U｜若涨胜 {up_pnl} U，若跌胜 {down_pnl} U{tag}",
            h.market,
            short(h.up_qty),
            short(h.up_cost),
            short(h.down_qty),
            short(h.down_cost),
            short(h.paired_qty),
            short(h.total_cost),
        )?;
        if h.guaranteed_loss {
            p.push(format!(
                "市场 {} 存在反向持仓且双边结算均预计亏损（若涨胜 {up_pnl} U｜若跌胜 {down_pnl} U，仅供参考，不自动干预）",
                h.market
            ));
        }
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
    writeln!(s, "复盘：{}", review::today(c, t)?)?;
    if pending > 0 {
        writeln!(s, "未完成订单 {pending} 笔")?;
    }
    if unknown > 0 {
        // The oldest one has waited longest.
        let oldest: String = c.query_row(
            "SELECT hash FROM intents WHERE status IN ('UNKNOWN','PENDING') AND status='UNKNOWN'
             ORDER BY +rowid LIMIT 1",
            [],
            |r| r.get(0),
        )?;
        let why = db::get::<String>(c, &orders::unsettled_key(&oldest))?
            .map_or(String::new(), |why| format!("，原因：{why}"));
        p.push(format!(
            "有 {unknown} 笔订单状态未知，正在核对，期间那个市场不再下单{why}。订单签名 5 分钟后过期，过期后按链上成交自动了结。超过 10 分钟还没有结果，在服务器上执行 {SETTLE} 查看并人工了结"
        ));
    }

    // What the accounts we watch have been doing.
    s.push_str("\n【信号】\n");
    let signals = follow::list(c, cfg, w)?.len();
    writeln!(
        s,
        "跟随 {signals} 个钱包；关联账号 {} 个，候选复核 {} 个",
        g.accounts.len(),
        g.candidates.len()
    )?;
    if let Some(line) = crate::poly::check_line(c)? {
        writeln!(s, "{line}")?;
    }
    if follow::auto(c)? {
        s.push_str("新关联账号自动跟单：已打开，可在总控台（/switches）或网页控制台“集群”页关闭\n");
    }
    let mon = crate::tier::evaluate_all(c, cfg, w, t)?;
    let has_mon_rows = !crate::tier::WalletMonitor::load_all(c)?.is_empty();
    if has_mon_rows || !mon.config.enabled || mon.summary.error_count > 0 {
        let sm = &mon.summary;
        let mode_note = if mon.config.enabled {
            "智能降频已开"
        } else {
            "智能降频已关（完整监控）"
        };
        writeln!(
            s,
            "监控分层：🟢重点 {} · 🔵正常 {} · 🟡低频 {} · ⚪休眠 {}（跟单 {}/{}，今日唤醒 {}，异常 {}；{mode_note}）",
            sm.priority,
            sm.normal,
            sm.low,
            sm.dormant,
            sm.follow_count,
            sm.follow_limit,
            sm.woken_today,
            sm.error_count,
        )?;
    }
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
    if with_poly(c, &timing)? {
        speed(&mut s, "Predict 成交", &timing["signals"]["stages"])?;
        speed(&mut s, "Poly 成交", &timing["poly"]["stages"])?;
    } else {
        speed(&mut s, "实时成交", &timing["signals"]["stages"])?;
    }
    ahead_speed(&mut s, &timing["ahead"]["stages"])?;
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
    if let Ok(h) = db::health_stats(c, t) {
        let size_bytes = h["size_bytes"].as_i64().unwrap_or(0);
        let tb = &h["tables"];
        let dec = tb["decisions"].as_i64().unwrap_or(0);
        let ord = tb["intents"].as_i64().unwrap_or(0);
        let bk = tb["books"].as_i64().unwrap_or(0);
        let pruned_at = h["last_prune"]["time_ms"].as_i64().filter(|ms| *ms > 0);
        if pruned_at.is_some() || dec > 0 || ord > 0 || size_bytes >= 10 * 1024 * 1024 {
            let mb = size_bytes as f64 / (1024.0 * 1024.0);
            let prune_str = pruned_at.map_or_else(|| "尚未触发".to_owned(), |ms| when(t, ms));
            writeln!(
                s,
                "\n【数据库】占用 {mb:.2} MB（决策 {dec} / 订单 {ord} / 盘口 {bk} 行），最近清理：{prune_str}"
            )?;
            if size_bytes >= HEAVY {
                let free = h["free_bytes"].as_i64().unwrap_or(0);
                writeln!(s, "{}", heavy(&db::weights(c)?, size_bytes, free))?;
            }
        }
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

/// From what size on it is said what takes the room in the ledger.
const HEAVY: i64 = 500 * 1024 * 1024;
/// What takes the most room in a ledger of `size` bytes, of which `free` wait for new rows.
fn heavy(all: &[(&'static str, i64, i64)], size: i64, free: i64) -> String {
    let counts = |bytes: i64| bytes >= size / 50;
    let most: Vec<String> = all
        .iter()
        .filter(|(_, _, bytes)| counts(*bytes))
        .take(3)
        .map(|(what, rows, bytes)| format!("{what}约 {}（{rows} 行）", db::size_cn(*bytes)))
        .collect();
    let mut s = match most.is_empty() {
        true => "没有特别占地方的记录".to_owned(),
        false => format!("最占地方：{}", most.join("、")),
    };
    if counts(free) {
        let free = db::size_cn(free);
        write!(s, "；另有 {free} 是清理后空出来的，新记录会先用它").ok();
    }
    s
}

/// How many decisions 最近决策 lists, and how many orders 订单持仓 lists.
const RECENT_DECISIONS: i64 = 10;
const RECENT_ORDERS: i64 = 8;
/// How much is shown of the check that stopped an order before it was sent. The longest
/// that the bot writes itself fits.
const HELD_BACK: usize = 64;

/// What a recorded decision means, in plain words with this strategy's settings.
pub(crate) fn explain(reason: &str, cfg: &Config) -> String {
    let plain = match reason {
        "BUY" => "跟单买入",
        "SELL" => "跟随卖出",
        "未首次跨线" => {
            return format!(
                "没跟：{} 秒内主动买入不到 {} U，或这一波已经处理过",
                cfg.window_ms / 1000,
                short(cfg.trigger)
            );
        }
        "本波已触发过" => {
            return format!(
                "没跟：这一波 {} 秒内已触发过跟单，不再重复追单",
                cfg.window_ms / 1000
            );
        }
        "等待同向确认" => {
            return format!("没跟：要 {} 个钱包同向，还在等", cfg.confirmations);
        }
        "暂停、过期或临近结束" => {
            return format!(
                "没跟：已暂停开仓、有未完成订单、信号太旧或{}",
                near_close(cfg)
            );
        }
        "已暂停开仓" => "没跟：已暂停开仓，只跟减仓",
        "有未完成订单" => "没跟：还有订单在等结果，先不开新仓",
        "买入信号过期" => {
            return format!(
                "没跟：信号太旧，超过 {} 秒才收到",
                (cfg.expiry / 1000).max(1)
            );
        }
        crate::engine::POLY_LATE => {
            return format!(
                "没跟：在 Polymarket 下注后超过 {} 秒才收到，信号太旧",
                (cfg.poly_buy_ms / 1000).max(1)
            );
        }
        crate::engine::POLY_EARLY => {
            "没跟：对方在 Polymarket 提前下注，那时 Predict 的这一场还没开放交易"
        }
        crate::engine::POLY_AFTER => "没跟卖：场次结束后才看到对方在 Polymarket 卖出，持有到结算",
        "临近收盘" => return format!("没跟：{}", near_close(cfg)),
        "被动买入" => "没跟：目标的挂单被别人吃掉，只跟目标主动买入",
        "仅观察" => "没跟：这个钱包只观察，不在跟随名单",
        "市场不符或不可交易" => "没跟：市场不对、不在交易时段、信息过期或已结算",
        "冻结" => "没跟：紧急停止、链重组、市场冻结或这一场有未完成订单",
        "目标双边持仓" => "没跟：目标同时持有涨和跌",
        "等待期间目标已减仓" => "没跟：等待限价回落期间目标已卖出减仓",
        "等待退出排队" => {
            return format!(
                "已排队跟卖：现在还卖不了，{} 秒内自动重试",
                exit_limit_ms(cfg) / 1000
            );
        }
        "已并入后一笔跟卖" => "目标又卖了一次，和后一笔一起跟卖",
        "目标已买回" => "没跟卖：排队时目标又买回来了，仓位继续跟着",
        "等待限价回落" => "等待中：盘口卖价略高或深度略少，短暂等待回落至限价内",
        "等待零成交重报" => "等待中：原单确认零成交，等待新盘口评估安全重报",
        "实盘禁止自动零成交重发" => {
            "没跟：实盘模式禁止自动重发零成交作废订单（仅记录只读影子实验）"
        }
        "集群去重或反手次数已满" => {
            "没跟：这一场已有持仓（跟的别人或同一方向），或反手次数已满"
        }
        "旧仓未确认平仓" => "没跟：这一场的旧仓还没确认卖完",
        "资金或风控限额" => "没跟：资金或风控额度不够（单笔、单场、持仓场数或当日亏损）",
        "钱包余额不足" => "没跟：执行钱包余额不足",
        "策略现金不足" => "没跟：策略现金不足",
        "单笔金额超限" => "没跟：计算出的下单金额超过单笔上限",
        "单场累计已满" => "没跟：这一场累计买入已达单场上限",
        "同时持仓已满" => "没跟：同时持仓市场数已满",
        "当日亏损额度不足" => "没跟：今日剩余亏损额度不够开这一单",
        orders::TOTAL_LOSS_SPENT => "没跟：累计亏损上限剩下的不够开这一单",
        "下单金额为 0" => "没跟：计算出的下单金额为 0",
        "钱包连亏冷却中" => "没跟：该钱包连续亏损，正在冷却期暂停跟单",
        "单钱包日亏损已满" => "没跟：该钱包今日亏损已达单钱包独立上限",
        "单钱包单场累计已满" => "没跟：该钱包在这一场的累计买入已达单钱包独立上限",
        orders::WALLET_OPEN_FULL => "没跟：该钱包的持仓成本已达单钱包独立上限",
        "该钱包已关闭跟卖" => "没跟卖：单钱包独立风控已关闭跟随卖出，持有至结算",
        "无对应策略仓位" => "没跟：我们没有跟这个钱包这一方向的仓位",
        "卖出信号过期" => {
            return format!(
                "没跟卖：信号太旧，或排队 {} 秒还卖不了，已暂停开仓，请核对持仓",
                exit_limit_ms(cfg) / 1000
            );
        }
        "盘口过期" => "没跟：盘口数据太旧",
        "深度、限价或起订量" => "没跟：盘口深度不够、价格超过限价或不到起订量",
        "执行钱包未就绪或签名保护不满足" => "没跟：执行钱包未就绪或下单保护没通过",
        "意图已被占用" => "没跟：同一笔已经记录过",
        "历史补账" => "补账：不是实时收到的成交，只记账不跟单",
        "仓位未知" => "目标仓位或成交顺序对不上，市场已冻结待核对",
        "等待目标新轮开仓" => {
            "没跟：目标此前已有旧持仓，默认等待其清仓后从新轮开始（可在 /tracking 或控制台确认手动接管）"
        }
        "已达目标净持仓比例" => {
            "没跟：我方策略净持仓已达到或超过目标比例（不会自动反向卖出）"
        }
        crate::engine::AHEAD_BOUGHT => "已跟：这笔买入上链前已经按它下过单，不重复下单",
        "小额暂存待合并" => {
            "暂存：按净持仓比例计算低于起订额，已暂存等待后续同向小额成交合并（不强行凑单）"
        }
        "无在途漏单可补" => "没跟：确认完成后当前盘口限价内没有可自动补齐的在途漏单",
        "在途漏单低于起订额" => "没跟：在途确认期漏单份额低于交易所起订额，不强行凑单",
        "仅对账模式" => "没跟：当前处于 --reconcile-only 只读对账模式，只核对不下单",
        // Not recorded today, as a repeat leaves no row. Named in case one ever is.
        "重复" | "空批次" => "没跟：同一笔成交已经处理过",
        other => return clip(other, 30),
    };
    plain.to_owned()
}
/// "离收盘不到 20 秒", or "临近收盘" with a cutoff under a second.
fn near_close(cfg: &Config) -> String {
    match cfg.cutoff / 1000 {
        0 => "临近收盘".to_owned(),
        n => format!("离收盘不到 {n} 秒"),
    }
}
/// An order's state as people say it.
fn order_state(status: &str) -> &'static str {
    match status {
        "FILLED" => "已成交",
        "PARTIAL_CANCELLED" => "部分成交，其余已撤",
        "PENDING" => "已提交，等待成交",
        "UNKNOWN" => "状态未知，正在核对",
        "CANCELLED" => "未成交，已作废",
        "FAILED" => "失败",
        _ => "状态不明",
    }
}
fn side_dir(side: &str, dir: &str) -> String {
    let side = match side {
        "BUY" => "买",
        "SELL" => "卖",
        _ => "成交",
    };
    let dir = match dir {
        "U" => "涨",
        "D" => "跌",
        _ => "",
    };
    format!("{side}{dir}")
}

/// 最近决策: the newest fills of followed accounts in the tracked markets, newest
/// first, and whether each was followed or why not. Fills caught up after a gap are
/// only counted: a restart can add hundreds of them at once.
pub fn decisions(c: &Connection, cfg: &Config, w: &Watchlist, t: i64) -> Result<String> {
    // The money limits in force, which the web console can change.
    let cfg = &Risk::config(c, cfg)?;
    let names = Names::new(&Graph::load(c, w)?);
    let mut s = String::from("最近决策（新的在上）\n");
    let mut q = c.prepare_cached(
        "SELECT d.market,d.wallet,d.side,d.outcome,d.observed_ms,d.reason,i.status,n.detail,i.data
         FROM decisions d
         LEFT JOIN intents i ON i.hash=d.intent
         LEFT JOIN decision_notes n ON n.id=d.id
         WHERE d.history=0
         ORDER BY d.rowid DESC LIMIT ?",
    )?;
    let mut rows = q.query([RECENT_DECISIONS])?;
    let mut shown = 0;
    while let Some(r) = rows.next()? {
        let (market, wallet, side, dir): (String, String, String, String) =
            (r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?);
        let (at, reason, status, detail, intent_data): (
            i64,
            String,
            Option<String>,
            Option<String>,
            Option<String>,
        ) = (r.get(4)?, r.get(5)?, r.get(6)?, r.get(7)?, r.get(8)?);
        let parsed_intent = intent_data
            .as_deref()
            .and_then(|raw| serde_json::from_str::<Intent>(raw).ok());
        write!(
            s,
            "\n{} {} {} · {}\n→ {}",
            stamp(t, at),
            names.of(&wallet),
            side_dir(&side, &dir),
            clip(&market, 20),
            explain(&reason, cfg)
        )?;
        if let Some(detail) = detail.filter(|x| !x.is_empty()) {
            write!(s, "（{detail}）")?;
        }
        if let Some(status) = status {
            let i = parsed_intent.as_ref();
            let state = match i.filter(|i| i.terminal_reason.is_some()) {
                Some(i) => crate::orders::terminal_reason_cn(
                    i.terminal_reason.as_deref(),
                    i.status,
                    i.side == Side::Buy,
                ),
                None => format!("订单{}", order_state(&status)),
            };
            write!(s, "，{state}")?;
            let why = i.and_then(Intent::held_back_by);
            if let Some(why) = why.filter(|why| !state.contains(why)) {
                write!(s, "：{}", clip(why, HELD_BACK))?;
            }
        }
        s.push('\n');
        shown += 1;
    }
    if shown == 0 {
        writeln!(
            s,
            "\n还没有记录。跟随的钱包在 {}市场成交后才会有。",
            period(cfg)
        )?;
    }
    let (seen, followed, caught_up): (i64, i64, i64) = c
        .prepare_cached(
            "SELECT count(*) FILTER(WHERE history=0),count(intent),count(*) FILTER(WHERE history<>0)
             FROM decisions WHERE observed_ms>=?",
        )?
        .query_row([day_start(t)], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?;
    write!(s, "\n今日实时成交 {seen} 笔，跟单 {followed} 笔")?;
    if caught_up > 0 {
        write!(
            s,
            "；补账 {caught_up} 笔（断线或重启期间的成交，只记账不跟单）"
        )?;
    }
    if let Some(v) = db::get::<Value>(c, "elsewhere")?
        && v["day"].as_i64() == Some(beijing_day(t))
        && let Some(n) = v["count"].as_u64()
    {
        write!(s, "；其他市场 {n} 笔，不跟")?;
    }
    Ok(s)
}

/// 订单持仓: money, open positions and the newest orders with their results.
pub fn orders(c: &Connection, cfg: &Config, w: &Watchlist, t: i64) -> Result<String> {
    // The money limits in force, which the web console can change.
    let cfg = &Risk::config(c, cfg)?;
    let live = db::flag(c, "live")?;
    let names = Names::new(&Graph::load(c, w)?);
    let pf = Portfolio::load(c, cfg, t)?;
    let open: Vec<_> = pf
        .positions
        .iter()
        .filter(|(_, x)| x.qty >= MIN_SHARES)
        .collect();
    let basis = open.iter().try_fold(ZERO, |n, (_, x)| n.plus(x.basis))?;
    let mut s = String::from("订单持仓\n");
    if live {
        let cash_text = match crate::orders::live_cash(c)? {
            Some(_) => format!("{} U", short(pf.cash)),
            None => "未知".to_owned(),
        };
        writeln!(
            s,
            "钱包余额 {cash_text}，持仓成本 {} U，今日已实现亏损 {} / {} U",
            short(basis),
            short(pf.loss),
            short(cfg.loss)
        )?;
    } else {
        writeln!(
            s,
            "策略现金 {} U，持仓成本 {} U，今日已实现亏损 {} / {} U",
            short(pf.cash),
            short(basis),
            short(pf.loss),
            short(cfg.loss)
        )?;
    }
    writeln!(s, "\n【持仓】{} 个", open.len())?;
    for (id, x) in &open {
        let market = crate::orders::pos_market(id);
        write!(
            s,
            "市场 {} {} {} 份，成本 {} U，跟随 {}",
            clip(market, 20),
            x.dir.cn(),
            short(x.qty),
            short(x.basis),
            names.of(&x.leader)
        )?;
        let end =
            db::get::<Value>(c, &format!("market_meta:{market}"))?.and_then(|v| v["end"].as_i64());
        match end {
            Some(end) if end > t => write!(s, "，{} 收盘", clock(end))?,
            Some(_) => s.push_str("，已收盘，等待结算"),
            None => {}
        }
        if db::flag(c, &format!("lock:{market}"))? {
            s.push_str("，已冻结");
        }
        s.push('\n');
    }
    let hedges = pf.hedges();
    if !hedges.is_empty() {
        s.push_str("\n【反向持仓成本提醒】（仅提醒，不干预各钱包独立跟单）\n");
        for h in hedges {
            let up_pnl = review::money(h.if_up_wins_wei);
            let down_pnl = review::money(h.if_down_wins_wei);
            let warn = if h.guaranteed_loss {
                " ⚠️ 双边结算均预计亏损"
            } else {
                ""
            };
            writeln!(
                s,
                "市场 {}：涨 {} 份({} U) + 跌 {} 份({} U)，配对 {} 份，总成本 {} U｜若涨胜 {up_pnl} U，若跌胜 {down_pnl} U{warn}",
                h.market,
                short(h.up_qty),
                short(h.up_cost),
                short(h.down_qty),
                short(h.down_cost),
                short(h.paired_qty),
                short(h.total_cost),
            )?;
        }
    }
    s.push_str("\n【最近订单】");
    // An order's source is the fill it followed, whose decision holds the time.
    let mut q = c.prepare_cached(
        "SELECT i.status,i.data,d.decided_ms FROM intents i LEFT JOIN decisions d ON d.id=i.source
         ORDER BY i.rowid DESC LIMIT ?",
    )?;
    let mut rows = q.query([RECENT_ORDERS])?;
    let mut shown = 0;
    while let Some(r) = rows.next()? {
        let (status, data, at): (String, String, Option<i64>) = (r.get(0)?, r.get(1)?, r.get(2)?);
        shown += 1;
        let Ok(i) = serde_json::from_str::<Intent>(&data) else {
            write!(s, "\n订单记录无法读取，{}\n", order_state(&status))?;
            continue;
        };
        let buy = i.side == Side::Buy;
        let at = at.map_or_else(|| "时间未知".to_owned(), |x| stamp(t, x));
        let state_label = if i.terminal_reason.is_some() {
            crate::orders::terminal_reason_cn(i.terminal_reason.as_deref(), i.status, buy)
        } else {
            order_state(&status).to_owned()
        };
        write!(
            s,
            "\n{at} {}{} · {}，跟随 {}\n→ {state_label}",
            i.side.cn(),
            i.dir.cn(),
            clip(&i.market, 20),
            names.of(&i.leader),
        )?;
        if let Some(why) = i.held_back_by() {
            if !state_label.contains(why) {
                write!(s, "：{}", clip(why, HELD_BACK))?;
            }
        } else if let Some(ref code) = i.error_code {
            if let Some(ref msg) = i.error_message {
                write!(s, "（{code}: {}）", clip(msg, 48))?;
            } else {
                write!(s, "（{code}）")?;
            }
        }
        if i.filled.qty > ZERO {
            let avg = i.filled.cash.ratio(ONE, i.filled.qty)?;
            write!(
                s,
                " {} 份，均价 {}，{} {} U",
                short(i.filled.qty),
                price(avg),
                if buy { "花费" } else { "收回" },
                short(i.filled.cash)
            )?;
        } else if matches!(status.as_str(), "PENDING" | "UNKNOWN") {
            if buy {
                write!(s, "，下单 {} U", short(i.requested))?;
            } else {
                write!(s, "，卖出 {} 份", short(i.requested))?;
            }
        }
        if let Some(why) = orders::unsettled(c, &i)? {
            write!(s, "\n没有结果的原因：{why}")?;
        }
        s.push('\n');
    }
    if shown == 0 {
        s.push_str("\n还没有订单\n");
    }
    let (pending, unknown): (i64, i64) = c.query_row(
        "SELECT count(*),count(*) FILTER(WHERE status='UNKNOWN') FROM intents
         WHERE status IN ('UNKNOWN','PENDING')",
        [],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    if pending > 0 {
        write!(s, "\n未完成订单 {pending} 笔")?;
        if unknown > 0 {
            write!(s, "，其中状态未知 {unknown} 笔，那一场核对完前不再下单")?;
        }
    }
    Ok(s.trim_end().to_owned())
}

/// Telegram `/balance`: unified capital breakdown matching Web Console Overview.
pub fn balance_page(c: &Connection, cfg: &Config, w: &Watchlist, t: i64) -> Result<String> {
    let live = db::flag(c, "live")?;
    let perf = review::overview_summary(c, cfg, w, t)?;
    let cap = report::capital_breakdown_for(c, cfg, Some(w), t, Some(&perf))?;
    let val = |k: &str| {
        cap[k]
            .as_str()
            .and_then(|s| s.parse::<Amount>().ok())
            .map(short)
            .unwrap_or_else(|| "0".to_owned())
    };
    let mut s = format!("资金与余额详情（{}）\n", if live { "实盘" } else { "模拟" });
    writeln!(s, "确认余额：{} U", val("confirmed_cash"))?;
    let hold_str = val("pending_buy_hold");
    if hold_str != "0" {
        writeln!(
            s,
            "在途买入预占：{} U（本金 {} U + 最大费率预占 {} U）",
            hold_str,
            val("pending_buy_principal"),
            val("max_fee_hold")
        )?;
    } else {
        writeln!(s, "在途买入预占：0 U")?;
    }
    writeln!(
        s,
        "真实可用余额：{} U{}",
        val("available_cash"),
        if cap["cash_dirty"].as_bool() == Some(true) {
            "（成交同步中）"
        } else {
            ""
        }
    )?;
    writeln!(s, "当前持仓成本：{} U", val("open_position_cost"))?;
    let unred = val("unredeemed_payout");
    if unred != "0" {
        writeln!(s, "待兑付赢单：约 {unred} U")?;
    }
    if let Some(delta) = cap["unexplained_cash_delta"].as_str()
        && delta != "0"
    {
        writeln!(s, "未归因余额变动（非赢单兑付）：{delta} U")?;
    }
    if let Some(unattr) = cap["unattributed_shares_count"].as_i64()
        && unattr > 0
    {
        writeln!(s, "未归因链上多余份额：{unattr} 个持仓（不计入策略仓位）")?;
    }
    match cap["unrealized_pnl"].as_str() {
        Some(u) => {
            let stale = if cap["unrealized_stale"].as_bool() == Some(true) {
                "（盘口超 60 秒）"
            } else {
                ""
            };
            writeln!(s, "未实现盈亏：{u} U{stale}")?;
        }
        None => {
            let note = cap["unrealized_note"]
                .as_str()
                .unwrap_or("缺少最新报价，暂不估算");
            writeln!(s, "未实现盈亏：—（{note}）")?;
        }
    }
    if let Some(partial) = cap["partial_realized_pnl"].as_str()
        && partial != "0"
    {
        writeln!(s, "其中部分平仓已实现：{partial} U")?;
    }
    if let Some(today_pnl) = cap["realized_pnl_today"].as_str() {
        writeln!(s, "今日已实现盈亏：{today_pnl} U")?;
    }
    if let Some(total_pnl) = cap["realized_pnl_total"].as_str() {
        writeln!(s, "累计已实现盈亏：{total_pnl} U")?;
    }
    writeln!(
        s,
        "今日风险额度：已占 {} / {} U（已实现亏损 {} + 持仓成本 {} + 在途预占 {}，剩余 {} U）",
        val("daily_risk_used"),
        val("daily_loss_cap"),
        val("daily_loss_realized"),
        val("open_position_cost"),
        hold_str,
        val("daily_loss_room")
    )?;
    let total = TotalLoss::below(c);
    if !total.is_empty() {
        writeln!(s, "{}", total.trim_start())?;
    }
    let next_max = val("next_executable_buy");
    let next_global = val("global_next_executable_buy");
    if next_max != next_global {
        writeln!(
            s,
            "下一单最高可执行：{next_max} U（全局默认 {next_global} U，含单钱包规则）"
        )?;
    } else {
        writeln!(s, "下一单最高可执行：{next_max} U")?;
    }
    if let Some(warns) = cap["risk_warnings"].as_array()
        && !warns.is_empty()
    {
        s.push_str("\n【风险提醒】");
        for w_msg in warns {
            if let Some(txt) = w_msg.as_str() {
                writeln!(s, "\n⚠️ {txt}")?;
            }
        }
    }
    Ok(s.trim_end().to_owned())
}

/// Telegram `/positions`: open positions with mark-to-market, hedges, exit gaps, and pending orders.
pub fn positions_page(c: &Connection, cfg: &Config, w: &Watchlist, t: i64) -> Result<String> {
    let cfg = &Risk::config(c, cfg)?;
    let names = Names::new(&Graph::load(c, w)?);
    let pf = Portfolio::load(c, cfg, t)?;
    let open: Vec<_> = pf
        .positions
        .iter()
        .filter(|(_, x)| x.qty >= MIN_SHARES)
        .collect();
    let basis = open.iter().try_fold(ZERO, |n, (_, x)| n.plus(x.basis))?;
    let mut s = format!("当前持仓（{} 个，总成本 {} U）\n", open.len(), short(basis));
    if open.is_empty() {
        s.push_str("\n当前无持仓。");
    } else {
        let mut book_q = c.prepare_cached(
            "SELECT snapshot, observed_ms FROM books WHERE market=? ORDER BY time_ms DESC LIMIT 1",
        )?;
        for (key, x) in &open {
            let market = crate::orders::pos_market(key);
            let avg = x.basis.ratio(ONE, x.qty).ok().map(price);
            let mut line = format!(
                "\n市场 {} {} {} 份 · 成本 {} U",
                clip(market, 20),
                x.dir.cn(),
                short(x.qty),
                short(x.basis)
            );
            if let Some(a) = avg {
                write!(line, "（均价 {a}）")?;
            }
            write!(line, " · 跟随 {}", names.of(&x.leader))?;
            if x.adds > 0 {
                write!(line, " · 加仓 {} 次", x.adds)?;
            }
            if let Ok(Some((snap, _))) = book_q
                .query_row([market], |r| {
                    Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?))
                })
                .optional()
                && let Some(book) = crate::protocol::Book::from_snapshot_json(&snap)
                && let Ok(lvls) = book.levels(x.dir, Side::Sell)
                && let Some((bid, _)) = lvls.first().copied()
                && let Ok(mv) = x.qty.cost(bid)
            {
                let mv_i = i128::try_from(mv.0).unwrap_or(0);
                let bs_i = i128::try_from(x.basis.0).unwrap_or(0);
                write!(
                    line,
                    "\n  买一 {}｜估算浮盈 {} U",
                    price(bid),
                    review::money(mv_i.saturating_sub(bs_i))
                )?;
            }
            s.push_str(&line);
        }
    }
    let hedges = pf.hedges();
    if !hedges.is_empty() {
        s.push_str("\n\n【双边反向持仓】");
        for h in hedges {
            writeln!(
                s,
                "\n市场 {}：涨 {} 份 + 跌 {} 份｜若涨胜 {} U，若跌胜 {} U{}",
                h.market,
                short(h.up_qty),
                short(h.down_qty),
                review::money(h.if_up_wins_wei),
                review::money(h.if_down_wins_wei),
                if h.guaranteed_loss {
                    " ⚠️双边预计亏损"
                } else {
                    ""
                }
            )?;
        }
    }
    let pending: i64 = c.query_row(
        "SELECT count(*) FROM intents WHERE status IN ('UNKNOWN','PENDING')",
        [],
        |r| r.get(0),
    )?;
    if pending > 0 {
        writeln!(s, "\n\n未完成订单：{pending} 笔（发 /orders 查看明细）")?;
    }
    Ok(s.trim_end().to_owned())
}

/// Telegram `/risk`: concise view of active risk parameters, guardrails, cooldowns, and warnings.
pub fn risk_page(c: &Connection, cfg: &Config, w: &Watchlist, t: i64) -> Result<String> {
    let live = db::flag(c, "live")?;
    let risk = Risk::load(c, cfg)?;
    let eff = Risk::config(c, cfg)?;
    let cap = report::capital_breakdown_for(c, cfg, Some(w), t, None)?;
    let names = Names::new(&Graph::load(c, w)?);
    let streaks = crate::risk::StreakState::load(c, t)?;
    let mut s = String::from("当前风控与策略开关\n");
    let mode_desc = if risk.ratio > ZERO {
        let basis = match risk.sizing_mode {
            crate::risk::SizingMode::TargetCash => "目标买入额",
            crate::risk::SizingMode::TargetShares => {
                "目标买入份额（按盘口预算；撮合改善时份额可能略高）"
            }
            crate::risk::SizingMode::Balance => "可用余额",
            crate::risk::SizingMode::TargetNetPosition => {
                "目标实时净持仓（净持仓差额同步，FOK 价格改善时实际份额可能略高）"
            }
        };
        format!(
            "按{basis} × {}（单笔上限 {} U）",
            crate::risk::format_pct(risk.ratio),
            short(risk.max_order)
        )
    } else {
        format!(
            "固定 {} U（单笔上限 {} U）",
            short(risk.fixed),
            short(risk.max_order)
        )
    };
    writeln!(s, "\n【金额与仓位】\n下单方式：{mode_desc}")?;
    writeln!(
        s,
        "单场累计上限：{} U · 同时持仓市场：{} 个 · 日亏上限：{} U",
        short(risk.max_market),
        risk.max_markets,
        short(risk.loss)
    )?;
    match TotalLoss::load(c, &risk)? {
        Some(t) => writeln!(s, "{}", t.line(&risk))?,
        None => writeln!(s, "累计亏损上限：未设置（发 /settings 或在网页控制台设置）")?,
    }
    if risk.max_balance_pct > ZERO {
        writeln!(
            s,
            "单笔余额占比上限：{}",
            crate::risk::format_pct(risk.max_balance_pct)
        )?;
    }
    writeln!(
        s,
        "跟单模式：{} · 即时跟单：{} · 同向确认：{} 个钱包",
        risk.copy_mode.cn(),
        if risk.instant_follow { "开" } else { "关" },
        eff.confirmations
    )?;
    writeln!(
        s,
        "固定追价：+{} · 最高买价：{} · 收盘前停开：{} 秒",
        price(eff.chase),
        price(eff.max_price),
        eff.cutoff / 1000
    )?;
    writeln!(
        s,
        "盘前开仓：{}",
        if !risk.allow_pre_round {
            "关闭（禁止盘前买入）".to_owned()
        } else if risk.pre_round_secs > 0
            || risk.pre_round_max_order > ZERO
            || !risk.pre_round_allow_add
        {
            format!(
                "开启（最早提前 {}，盘前上限 {}，盘前加仓 {}）",
                if risk.pre_round_secs > 0 {
                    format!("{} 秒", risk.pre_round_secs)
                } else {
                    "不限".to_owned()
                },
                if risk.pre_round_max_order > ZERO {
                    format!("{} U", short(risk.pre_round_max_order))
                } else {
                    "沿用单笔".to_owned()
                },
                if risk.pre_round_allow_add {
                    "允许"
                } else {
                    "禁止"
                }
            )
        } else {
            "开启（不限制）".to_owned()
        }
    )?;
    writeln!(s, "\n【执行与实验开关（默认关闭）】")?;
    writeln!(
        s,
        "单笔精确跳档还原：{}（/tickfix on|off）",
        if risk.exact_tick_recovery {
            "开"
        } else {
            "关（严格模式）"
        }
    )?;
    writeln!(
        s,
        "动态缩单：{}",
        if risk.dynamic_shrink {
            format!(
                "开（最低覆盖 {}）",
                crate::risk::format_pct(risk.effective_min_fill_ratio())
            )
        } else {
            "关".to_owned()
        }
    )?;
    writeln!(
        s,
        "限价短等：{}",
        if risk.limit_wait_ms > 0 {
            format!("{} ms", risk.limit_wait_ms)
        } else {
            "关".to_owned()
        }
    )?;
    writeln!(
        s,
        "同向加仓：{}{}",
        match risk.add_limit(None) {
            AddLimit::Disabled => "关".to_owned(),
            limit => format!(
                "{limit}（间隔 ≥ {} ms，单次上限 {}，不抬高成本：{}，收盘前 {} 秒禁加）",
                risk.add_min_interval_ms,
                if risk.add_max_order > ZERO {
                    format!("{} U", short(risk.add_max_order))
                } else {
                    "沿用单笔".to_owned()
                },
                if risk.add_no_raise_avg_cost {
                    "开"
                } else {
                    "关"
                },
                risk.add_cutoff_ms / 1000
            ),
        },
        risk.unlimited_note(&crate::risk::wallet_rules(c)?)
    )?;
    writeln!(
        s,
        "零成交重报：{}",
        if risk.requote_on_zero_fill {
            if live {
                "开（实盘仅只读影子实验，不自动重发订单）"
            } else {
                "开（模拟重报）"
            }
        } else {
            "关"
        }
    )?;
    writeln!(
        s,
        "净持仓跟单选项：连续加仓 {} · 漏单补齐 {} · 补齐按当前价 {} · 确认后自动补单 {} · 小额合并 {} · 手动接管 {} · 偏离提醒 {}",
        if risk.net_continuous_add {
            "开"
        } else {
            "关"
        },
        if risk.catchup_enabled {
            format!(
                "开（{}秒）",
                crate::net_pos::effective_catchup_age_ms(&risk) / 1000
            )
        } else {
            "关（/catchup on 可开）".to_owned()
        },
        if risk.catchup_use_current_limit {
            "开"
        } else {
            "关"
        },
        if risk.auto_sync_in_flight {
            "开"
        } else {
            "关"
        },
        if risk.small_fill_accumulate {
            "开"
        } else {
            "关"
        },
        if risk.allow_manual_takeover {
            "开"
        } else {
            "关"
        },
        if risk.net_deviation_alert_bps > 0 {
            crate::net_pos::format_signed_bps(i64::from(risk.net_deviation_alert_bps))
        } else {
            "关".to_owned()
        },
    )?;
    writeln!(
        s,
        "被动挂单买入（maker）：{}（发 /switches 或 /maker on|off 可切换）",
        if risk.follow_maker_buys {
            "开（主动买入与被动挂单成交均跟）"
        } else {
            "关（仅跟主动买入）"
        },
    )?;
    if risk.ioc_buys {
        writeln!(
            s,
            "实盘买单的订单类型：IOC（能成交多少算多少，其余取消；发 /ioc off 改回整单成交或取消）"
        )?;
    }
    if risk.final_sooner {
        writeln!(
            s,
            "自己订单和执行钱包的确认：按链上最终确认（至少低于最新区块 {} 个；发 /final off 改回固定的 {} 个确认区块）",
            crate::risk::FINAL_DEPTH,
            cfg.blocks
        )?;
    }
    if risk.ahead_buys {
        writeln!(
            s,
            "提前看：开（记录节点提前推送的平台结算交易，提前下单靠它；发 /ahead 看记录，/ahead off 会连提前下单一起关掉）"
        )?;
    } else if risk.ahead_watch {
        writeln!(
            s,
            "提前看：开（只记录节点提前推送的平台结算交易，不下单；发 /ahead 看记录，/ahead off 关掉）"
        )?;
    }
    if risk.ahead_buys {
        writeln!(
            s,
            "提前下单：开（跟单对象的买入还没上链就下单，那笔交易可能不上链；发 /ahead 看下了几笔，/aheadbuy off 关掉）"
        )?;
    }
    if (risk.ahead_buys || risk.ahead_watch) && crate::ahead::nodes(c)?.is_empty() {
        writeln!(s, "⚠️ {}", crate::ahead::UNSET)?;
    }
    let cooling: Vec<String> = streaks
        .wallet_cooldown
        .iter()
        .filter(|(_, until)| **until > t)
        .map(|(a, until)| format!("{}（至 {}）", names.of(a), clock(*until)))
        .collect();
    writeln!(
        s,
        "\n【连亏保护】全局连亏 {}/{} · 单钱包连亏 {} 期冷却 {} 分钟",
        streaks.global_losses,
        risk.max_loss_streak,
        risk.wallet_loss_streak,
        if risk.wallet_cooldown_mins > 0 {
            risk.wallet_cooldown_mins
        } else {
            30
        }
    )?;
    if !cooling.is_empty() {
        writeln!(s, "当前冷却中：{}", cooling.join("、"))?;
    }
    if let Some(warns) = cap["risk_warnings"].as_array()
        && !warns.is_empty()
    {
        s.push_str("\n【风险警告】");
        for w_msg in warns {
            if let Some(txt) = w_msg.as_str() {
                writeln!(s, "\n⚠️ {txt}")?;
            }
        }
    }
    Ok(s.trim_end().to_owned())
}

/// Whether the times of bets on Polymarket are of interest: there are some, or accounts there.
fn with_poly(c: &Connection, timing: &Value) -> Result<bool> {
    let some = timing["poly"]["stages"]["total"]["n"].as_u64();
    Ok(some.is_some_and(|n| n > 0) || !crate::poly::accounts(c)?.is_empty())
}
/// How long the latest signals of one site took: the middle of each stage, and the slowest.
fn speed(s: &mut String, what: &str, stages: &Value) -> Result<()> {
    let n = |k: &str| stages[k]["n"].as_u64().unwrap_or(0);
    if n("total") == 0 {
        writeln!(s, "{what}：还没有样本")?;
        return Ok(());
    }
    write!(s, "{what} {} 笔的中位数：", n("total"))?;
    for (label, key) in [
        ("推送", "push"),
        ("区块头", "header"),
        ("合并等待", "wait"),
        ("决策", "decision"),
        ("下单", "order"),
    ] {
        if n(key) > 0 {
            write!(s, "{label} {} ms，", ms(&stages[key]["p50"]))?;
        }
    }
    writeln!(s, "从出块算起共 {} ms", ms(&stages["total"]["p50"]))?;
    if n("total") >= 2 {
        write!(
            s,
            "长尾延迟（出块到完成）：P95 {} ms，P99 {} ms，最大 {} ms",
            ms(&stages["total"]["p95"]),
            ms(&stages["total"]["p99"]),
            ms(&stages["total"]["max"])
        )?;
        if n("order") >= 2 {
            write!(
                s,
                "；下单 P95 {} ms，P99 {} ms",
                ms(&stages["order"]["p95"]),
                ms(&stages["order"]["p99"])
            )?;
        }
        s.push('\n');
    }
    Ok(())
}

/// The same of the orders that were made before a block held the buy, if there are any. Their
/// times begin when a node pushed it.
fn ahead_speed(s: &mut String, stages: &Value) -> Result<()> {
    let n = stages["total"]["n"].as_u64().unwrap_or(0);
    if n == 0 {
        return Ok(());
    }
    write!(s, "上链前下的单 {n} 笔的中位数，从节点推送算起：")?;
    for (label, key) in AHEAD_STAGES {
        if stages[key]["n"].as_u64().unwrap_or(0) > 0 {
            write!(s, "{label} {} ms，", ms(&stages[key]["p50"]))?;
        }
    }
    write!(s, "共 {} ms", ms(&stages["total"]["p50"]))?;
    if stages["lead"]["n"].as_u64().unwrap_or(0) > 0 {
        write!(s, "；{}", lead(&stages["lead"]))?;
    }
    s.push('\n');
    Ok(())
}
const AHEAD_STAGES: [(&str, &str); 4] = [
    ("验签", "header"),
    ("等写入", "wait"),
    ("决策", "decision"),
    ("下单", "order"),
];
/// How long before the block of the buy the requests of the orders started.
fn lead(of: &Value) -> String {
    let mid = of["p50"].as_f64().unwrap_or_default();
    match mid >= 0.0 {
        true => format!("请求开始时离对方成交的区块出块还有 {} ms", ms(&of["p50"])),
        false => format!(
            "请求开始时对方成交的区块已经出块 {} ms",
            ms(&Value::from(-mid))
        ),
    }
}

/// Telegram `/latency`: full P50/P95/P99/Max signal and order latency breakdown.
pub fn latency_page(c: &Connection, w: &Watchlist, t: i64) -> Result<String> {
    let live = db::flag(c, "live")?;
    let timing = report::latency(c, w, 5, 0)?;
    let mut s = String::from("延迟诊断（出块 → 推送 → 决策 → 下单）\n");
    let mut parts = vec![("实时样本", "signals")];
    if with_poly(c, &timing)? {
        parts = vec![("Predict 成交", "signals"), ("Poly 成交", "poly")];
    }
    for (what, site) in parts {
        let stages = &timing[site]["stages"];
        let n = stages["total"]["n"].as_u64().unwrap_or(0);
        if n == 0 {
            writeln!(s, "\n{what}：还没有样本")?;
            continue;
        }
        writeln!(s, "\n{what}：{n} 笔（单位：ms）")?;
        for (label, key) in [
            ("链上推送", "push"),
            ("区块头校验", "header"),
            ("合并等待", "wait"),
            ("本地决策", "decision"),
            ("下单往返", "order"),
            ("端到端总计", "total"),
        ] {
            let st = &stages[key];
            if st["n"].as_u64().unwrap_or(0) > 0 {
                writeln!(
                    s,
                    "{label}：P50 {}｜P95 {}｜P99 {}｜最大 {}",
                    ms(&st["p50"]),
                    ms(&st["p95"]),
                    ms(&st["p99"]),
                    ms(&st["max"]),
                )?;
            }
        }
    }
    let spreads = |s: &mut String, of: &Value, stages: &[(&str, &str)]| -> Result<()> {
        for (label, key) in stages {
            let st = &of[key];
            if st["n"].as_u64().unwrap_or(0) > 0 {
                writeln!(
                    s,
                    "{label}：P50 {}｜P95 {}｜P99 {}｜最大 {}",
                    ms(&st["p50"]),
                    ms(&st["p95"]),
                    ms(&st["p99"]),
                    ms(&st["max"]),
                )?;
            }
        }
        Ok(())
    };
    let early = &timing["ahead"]["stages"];
    if let Some(n) = early["total"]["n"].as_u64() {
        writeln!(s, "\n上链前下的单：{n} 笔（单位：ms，从节点推送算起）")?;
        spreads(&mut s, early, &AHEAD_STAGES)?;
        spreads(&mut s, early, &[("端到端总计", "total")])?;
        if early["lead"]["n"].as_u64().unwrap_or(0) > 0 {
            writeln!(s, "{}（中位数）", lead(&early["lead"]))?;
        }
    }
    let own = &timing["execution"];
    if let Some(n) = own["leave"]["n"].as_u64() {
        writeln!(
            s,
            "\n订单自己的耗时，请求已经开始的最近 {n} 笔（单位：ms，后三行从请求开始算起）"
        )?;
        let stages = [
            ("决策到防重发标记落盘", "prepare"),
            ("签名", "sign"),
            ("决策到请求开始", "leave"),
            ("到平台答复", "submit"),
            ("到平台给出结果", "venue"),
            ("到链上核对完", "confirm"),
        ];
        spreads(&mut s, own, &stages)?;
    }
    if let Some(said) = fates(&own["orders"]) {
        writeln!(s, "\n{said}")?;
    }
    if live {
        let landed = crate::landing::landings(c, 0, i64::MAX, report::ORDERS)?;
        let mut heard = false;
        for (what, of) in [("买单", &landed.followed), ("上链前下的单", &landed.ahead)] {
            if let (Some(said), Some(line)) = (of.said(), of.line()) {
                let gap = if heard { "" } else { "\n" };
                writeln!(s, "{gap}最近的{what}跟上对方 {said}：{line}")?;
                heard = true;
            }
        }
        if heard {
            s.push_str("跟上：排在对方后面的同一区块，或下一个区块。没下单的机会见 /race\n");
        } else {
            s.push_str("\n跟单买单比对方晚几个区块：还没有样本\n");
        }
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
            "\n最近测速（{at}）：出块到{} P50 {} ms｜P95 {} ms",
            if live { "发出订单" } else { "模拟成交" },
            ms(&est["p50"]),
            ms(&est["p95"])
        )?;
    } else {
        s.push_str("\n最近测速：暂无（可在控制台“测速”页运行一次）");
    }
    Ok(s.trim_end().to_owned())
}

/// What became of the newest live orders, of [`report::latency`]: how far those got whose
/// request started, why the others were not sent, and the results. None without an order.
fn fates(of: &Value) -> Option<String> {
    let n = |key: &str| of[key].as_u64().unwrap_or(0);
    let list = |key: &str| {
        let all = of[key].as_array().into_iter().flatten();
        let all: Vec<String> = all
            .filter_map(|x| Some(format!("{} {}", x["name"].as_str()?, x["n"])))
            .collect();
        all.join("、")
    };
    if n("n") == 0 {
        return None;
    }
    let mut s = format!("最近 {} 笔实盘订单：请求发出 {} 笔", n("n"), n("sent"));
    if n("sent") > 0 {
        write!(s, "（{}）", list("outcomes")).ok();
    }
    if n("unsent") > 0 {
        write!(s, "；没有发出 {} 笔（{}）", n("unsent"), list("reasons")).ok();
    }
    if n("timed") < n("sent") {
        let old = n("sent") - n("timed");
        write!(
            s,
            "。其中 {old} 笔是旧版本发的，没有记请求开始的时间，不算在耗时里"
        )
        .ok();
    }
    if n("unanswered") > 0 {
        let lost = n("unanswered");
        write!(s, "。{lost} 笔的请求没等到平台答复，结果按链上记录核对").ok();
    }
    Some(s)
}

/// The kind of the daily report.
pub const DAILY: &str = "每日巡检";

/// When the daily report goes out, in minutes after midnight Beijing time, or None
/// when it is off. TELEGRAM_DAILY_REPORT, when set, wins over the config.
pub fn daily_at(cfg: &Config) -> Result<Option<i64>> {
    daily_setting(&env::var("TELEGRAM_DAILY_REPORT").unwrap_or_default(), cfg)
}
fn daily_setting(set: &str, cfg: &Config) -> Result<Option<i64>> {
    let text = match set.trim() {
        "" => cfg.telegram_daily_report.as_deref(),
        "no" | "off" => None,
        at => Some(at),
    };
    match text.map(daily_minute) {
        None => Ok(None),
        Some(Some(minute)) => Ok(Some(minute)),
        Some(None) => bail!("TELEGRAM_DAILY_REPORT 应为北京时间 HH:MM，或 no 关闭"),
    }
}
/// Adds to the live pre-check a setting the bot only reads when it starts and would
/// refuse. Found there, it stops live.sh start before a running bot is replaced.
pub fn refuse_settings(report: &mut Value, settings: Result<()>) {
    let Err(e) = settings else {
        return;
    };
    let problem = Value::String(format!("{e:#}"));
    match report["problems"].as_array_mut() {
        Some(problems) => problems.push(problem),
        None => report["problems"] = Value::Array(vec![problem]),
    }
    report["ready"] = Value::Bool(false);
}
/// How long the bot runs before a daily report: just started, it has not connected
/// yet, and its report would only list that.
const DAILY_WARMUP_MS: i64 = 120_000;
/// Queues the daily report: the full check, once a Beijing day, at `at` or as soon
/// after it as the bot has been up a while. It never queues a missed day. Returns
/// whether it queued.
pub fn daily(
    db: &mut rusqlite::Connection,
    cfg: &Config,
    w: &Watchlist,
    t: i64,
    at: i64,
) -> Result<bool> {
    let started = db::get::<i64>(db, "started")?.unwrap_or_default();
    if beijing_minute(t) < at || t.saturating_sub(started) < DAILY_WARMUP_MS {
        return Ok(false);
    }
    let id = format!("daily:{}", beijing_day(t));
    let sent = |c: &Connection| -> Result<bool> {
        Ok(
            c.prepare_cached("SELECT EXISTS(SELECT 1 FROM alerts WHERE id=?)")?
                .query_row([&id], |r| r.get(0))?,
        )
    };
    if sent(db)? {
        return Ok(false);
    }
    // Like a chat command, the report itself cannot fail: an error becomes its text.
    let report =
        snapshot(db, |c| text(c, cfg, w, t)).unwrap_or_else(|e| format!("全面检查没有完成：{e:#}"));
    let extra_summary =
        snapshot(db, |c| crate::review::daily_auto_summary(c, cfg, w, t)).unwrap_or_default();
    let body = format!(
        "{report}{extra_summary}\n\n（每天 {:02}:{:02} 自动发送，可在 .env 用 TELEGRAM_DAILY_REPORT 改时间或关闭）",
        at / 60,
        at % 60
    );
    db::write(db, |c| Ok(!sent(c)? && db::emit(c, &id, DAILY, t, &body)?))
}

/// What a pause by a person is called, as the cause of a pause.
pub const BY_HAND: &str = "手动暂停";

/// The pause in force: when it began, and its newest cause.
pub(crate) struct Paused {
    /// When opening stopped: the first cause since a person last resumed, as far as the
    /// ledger still tells.
    pub since: Option<i64>,
    /// When the newest cause came.
    at: Option<i64>,
    /// The newest cause in a few words, without its time. `BY_HAND` for a person.
    pub why: String,
}
impl Paused {
    /// A person, or the newest automatic pause, whichever came last.
    pub(crate) fn load(c: &Connection) -> Result<Self> {
        // A pause from the command line or the console is told under the same kind, a
        // moment after it is recorded. That alert carries the positions and no cause.
        const AUTO: &str = "kind='暂停新开仓' AND id NOT LIKE 'control:%'";
        // Pause and emergency stop from a chat, the console or the command line.
        const MANUAL: &str = r#"kind='control' AND data IN ('"Pause"','"Emergency"')"#;
        // Where the ledger knows the pauses in force, one that is over is no cause.
        let (known, in_force) = match db::pauses_in_force(c)? {
            Some(all) => (true, serde_json::to_string(&all)?),
            None => (false, "[]".to_owned()),
        };
        let auto: Option<(i64, String)> = c
            .query_row(
                &format!(
                    "SELECT created_ms,body FROM alerts WHERE {AUTO}
                     AND (NOT ?1 OR id IN (SELECT value FROM json_each(?2)))
                     ORDER BY rowid DESC LIMIT 1"
                ),
                rusqlite::params![known, in_force],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        let manual: Option<i64> = c
            .query_row(
                &format!("SELECT time_ms FROM audit WHERE {MANUAL} ORDER BY id DESC LIMIT 1"),
                [],
                |r| r.get(0),
            )
            .optional()?;
        // A person has looked at everything from before their last resume. A pause that
        // ended by itself is over as well.
        let (resume, resumed_ms): (i64, i64) = c.query_row(
            r#"SELECT ifnull(max(id),0),ifnull(max(time_ms),0) FROM audit
               WHERE kind='control' AND data IN ('"Resume"','"Lift"')"#,
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        let first_auto: Option<i64> = c.query_row(
            &format!("SELECT min(created_ms) FROM alerts WHERE {AUTO} AND created_ms>=?"),
            [resumed_ms],
            |r| r.get(0),
        )?;
        let first_manual: Option<i64> = c.query_row(
            &format!("SELECT min(time_ms) FROM audit WHERE {MANUAL} AND id>?"),
            [resume],
            |r| r.get(0),
        )?;
        let since = [first_auto, first_manual].into_iter().flatten().min();
        Ok(match (auto, manual) {
            (Some((at, body)), by) if by.is_none_or(|by| by < at) => Self {
                since,
                at: Some(at),
                why: gist(&body, 60),
            },
            (_, Some(at)) => Self {
                since,
                at: Some(at),
                why: BY_HAND.into(),
            },
            _ => Self {
                since,
                at: None,
                why: "原因未记录".into(),
            },
        })
    }
    /// The cause and when it came, the way the status names a pause.
    pub(crate) fn told(&self, t: i64) -> String {
        match self.at {
            Some(at) => format!("{}，{}", self.why, when(t, at)),
            None => self.why.clone(),
        }
    }
    /// The buys that went by because of it: how many, and in how many markets.
    pub(crate) fn missed(&self, c: &Connection) -> Result<(i64, i64)> {
        let Some(since) = self.since else {
            return Ok((0, 0));
        };
        Ok(c.query_row(
            "SELECT count(*),count(DISTINCT market) FROM decisions
             WHERE observed_ms>=?1 AND history=0 AND side='BUY' AND reason=?2",
            rusqlite::params![since, crate::engine::PAUSED],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?)
    }
    /// The line about it for the full check and after a start: the cause, what it has
    /// cost so far, and the way out.
    fn line(&self, c: &Connection, t: i64, resume: &str) -> Result<String> {
        let mut s = format!("已暂停开仓：{}。", self.told(t));
        let (n, _) = self.missed(c)?;
        if let Some(since) = self.since.filter(|_| n > 0) {
            write!(
                s,
                "已经停了 {}，这段时间有 {n} 笔买入没跟。",
                span(t - since)
            )?;
        }
        match ends_by_itself(c, resume)? {
            Some(way) => s.push_str(&way),
            None => write!(s, "核对后在服务器上执行 {resume} 解除")?,
        }
        Ok(s)
    }
}
/// How the pause in force ends, if it can end without a person: it is for orders that
/// still have no result. None for a pause that waits for a person.
pub(crate) fn ends_by_itself(c: &Connection, resume: &str) -> Result<Option<String>> {
    if !db::may_end_by_itself(c)? {
        return Ok(None);
    }
    // An order that still showed as open when it should have matched: without a fill it
    // ends the pause only if the venue cancelled it, not if it rested and was removed.
    let well = if db::paused_for_shown_open(c)? {
        "全部成交，或者平台自己取消、没有成交"
    } else {
        "全部成交或没有成交"
    };
    Ok(Some(format!(
        "订单结果确认后，如果是{well}，会自动恢复开仓。超过 10 分钟还没有结果，在服务器上执行 {SETTLE} 查看，再执行 {resume}"
    )))
}
/// Why opening is paused: a person, or the newest automatic pause, whichever came last.
pub(crate) fn pause_reason(c: &Connection, t: i64) -> Result<String> {
    Ok(Paused::load(c)?.told(t))
}
fn emergency_line(resume: &str) -> String {
    format!("紧急停止中，全部自动交易已冻结。核对持仓后在服务器上执行 {resume} 解除")
}
fn reorg_line(live: bool, resume: &str) -> String {
    format!(
        "链重组停机中，自动交易已冻结。核对持仓后在服务器上先执行 {}，再执行 {resume}",
        recover_command(live)
    )
}
/// What keeps the bot from trading by itself right now, each with the way out. A restart
/// ends none of them. Only a pause for orders without a result can end by itself.
pub fn stops(c: &Connection, t: i64) -> Result<Vec<String>> {
    let live = db::flag(c, "live")?;
    let resume = resume_command(live);
    let mut lines = vec![];
    if db::flag(c, "emergency")? {
        lines.push(emergency_line(resume));
    } else if db::flag(c, "pause")? {
        lines.push(Paused::load(c)?.line(c, t, resume)?);
    }
    if db::flag(c, "reorg")? {
        lines.push(reorg_line(live, resume));
    }
    Ok(lines)
}
/// `stops` for a person who has just started or restarted the bot: nothing when it trades.
pub fn stops_text(c: &Connection, t: i64) -> Result<String> {
    let lines = stops(c, t)?;
    if lines.is_empty() {
        return Ok(String::new());
    }
    let mut s = "注意：机器人现在不会开新仓，重启也不会自己恢复。\n".to_owned();
    for line in lines {
        writeln!(s, "· {line}")?;
    }
    Ok(s)
}

/// What the reminder is called that opening is still paused while buys go by.
pub const STILL_PAUSED: &str = "开仓仍在暂停";
/// After one reminder the next waits this long.
pub const REMIND_EVERY_MS: i64 = 4 * 3_600_000;

/// Whether a reminder tells of a pause that a person asked for.
pub fn reminds_of_own_pause(text: &str) -> bool {
    text.lines()
        .any(|line| line.strip_prefix("原因：") == Some(BY_HAND))
}

/// Tells that opening is still paused when a buy has just gone by for that reason: the
/// first time, and then at most every `REMIND_EVERY_MS`. It takes the place of an alert
/// for every market, which said neither since when nor how to go on.
pub(crate) fn remind_paused(c: &Connection, f: &crate::protocol::Fill, t: i64) -> Result<bool> {
    let episode = db::resumed(c)?.epoch;
    let last = db::get::<(u64, i64)>(c, db::REMINDED_KEY)?;
    // A time before the last reminder means the clock was set back. Then it is due.
    if last.is_some_and(|(of, at)| of == episode && (0..REMIND_EVERY_MS).contains(&(t - at))) {
        return Ok(false);
    }
    let p = Paused::load(c)?;
    let mut s = match p.since {
        // Within the first minute the time says it all.
        Some(since) if t - since < 60_000 => format!("开仓从 {} 起暂停。\n", when(t, since)),
        Some(since) => format!(
            "开仓从 {} 起暂停，已经 {}。\n",
            when(t, since),
            span(t - since)
        ),
        None => "开仓暂停中。\n".to_owned(),
    };
    writeln!(s, "原因：{}", p.why)?;
    let who = crate::monitor::display_name(c, &f.wallet)?;
    let latest = format!("{who} 买{}，市场 {}", f.dir.cn(), f.market);
    match p.missed(c)? {
        (n, markets) if n > 1 => writeln!(
            s,
            "这段时间有 {n} 笔买入没跟（{markets} 场），最近一笔：{latest}。"
        )?,
        _ => writeln!(s, "刚才这笔买入没跟：{latest}。")?,
    }
    s.push_str("已有持仓仍会跟随减仓。\n");
    let resume = resume_command(db::flag(c, "live")?);
    match ends_by_itself(c, resume)? {
        Some(way) => writeln!(s, "{way}。")?,
        None => writeln!(s, "核对持仓后在服务器上执行 {resume} 解除。")?,
    }
    write!(
        s,
        "解除之前，再有买入没跟时每 {} 小时提醒一次。",
        REMIND_EVERY_MS / 3_600_000
    )?;
    db::put(c, db::REMINDED_KEY, &(episode, t))?;
    db::emit(
        c,
        &format!("still_paused:{episode}:{t}"),
        STILL_PAUSED,
        t,
        &s,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    /// In a large ledger the full check names what takes the most room, and how much of the
    /// file is free already. Small change is left out.
    #[test]
    fn a_large_ledger_names_what_takes_the_room() {
        let (gb, mb) = (1_i64 << 30, 1_i64 << 20);
        let all = [
            ("甲", 7_000, 2 * gb),
            ("乙", 300, 400 * mb),
            ("丙", 50, 100 * mb),
            ("丁", 40, 90 * mb),
            ("戊", 9, mb),
        ];
        assert_eq!(
            heavy(&all, 3 * gb, 200 * mb),
            "最占地方：甲约 2.0 GB（7000 行）、乙约 400 MB（300 行）、丙约 100 MB（50 行）；另有 200 MB 是清理后空出来的，新记录会先用它"
        );
        assert_eq!(heavy(&all[4..], 3 * gb, mb), "没有特别占地方的记录");
    }
    use crate::{
        db::Control,
        orders::{Position, Quote, Receipt, Status},
        protocol::Direction,
    };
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
            ("execution_cash", json!("120.34567890123456789")),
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
执行钱包：120.34 U；资金就绪 是；钱包连接 是
可用余额：执行钱包全部可用（持仓成本 0 U）
今日已实现亏损 0 / 20 U
每单固定 5 U；单个市场最多 10 U，同时最多 1 个市场
跟单条件：3 秒内主动买入满 500 U，1 个钱包同向，固定追价 +0.01
下一单：额度够，可以开（亏损额度还剩 20 U）

【持仓与订单】
持仓：无
订单：今日 0 笔，累计 0 笔（全部成交 0，失败 0）
复盘：今天还没有下单的场次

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
    fn the_pages_show_the_limits_in_force() -> Result<()> {
        let (mut c, cfg, w) = ledger(true)?;
        healthy(&c)?;
        db::write(&mut c, |c| {
            crate::risk::adopt(c, &cfg, T)?;
            let base = Risk::of(&cfg);
            let new = Risk {
                fixed: a("8"),
                max_order: a("8"),
                max_market: a("16"),
                max_markets: 2,
                loss: a("30"),
                chase: Some(a("0.035")),
                ..base.clone()
            };
            crate::risk::change(c, &cfg, &base, &new, T)
        })?;
        let page = risk_page(&c, &cfg, &w, T)?;
        assert!(page.contains("\n固定追价：+0.035 · 最高买价："), "{page}");
        let report = text(&c, &cfg, &w, T)?;
        for line in [
            "，固定追价 +0.035\n",
            "\n可用余额：执行钱包全部可用（持仓成本 0 U）\n",
            "\n今日已实现亏损 0 / 30 U\n",
            "\n每单固定 8 U；单个市场最多 16 U，同时最多 2 个市场\n",
            "\n下一单：额度够，可以开（亏损额度还剩 30 U）\n",
        ] {
            assert!(report.contains(line), "{line}\n{report}");
        }
        assert!(
            orders(&c, &cfg, &w, T)?.starts_with(
                "订单持仓\n钱包余额 120.34 U，持仓成本 0 U，今日已实现亏损 0 / 30 U\n"
            )
        );
        Ok(())
    }

    /// The order type of live buys is named where it is not the usual one, and only there.
    #[test]
    fn the_pages_name_the_order_type_of_buys_when_it_is_ioc() -> Result<()> {
        let (mut c, cfg, w) = ledger(true)?;
        healthy(&c)?;
        db::write(&mut c, |c| crate::risk::adopt(c, &cfg, T))?;
        let (check, risks) = (text(&c, &cfg, &w, T)?, risk_page(&c, &cfg, &w, T)?);
        assert!(!check.contains("IOC"), "{check}");
        assert!(!risks.contains("IOC"), "{risks}");
        db::write(&mut c, |c| {
            let base = Risk::load(c, &cfg)?;
            let new = Risk {
                ioc_buys: true,
                ..base.clone()
            };
            crate::risk::change(c, &cfg, &base, &new, T)
        })?;
        let (check, risks) = (text(&c, &cfg, &w, T)?, risk_page(&c, &cfg, &w, T)?);
        assert!(check.contains("，实盘买单 IOC（可部分成交）"), "{check}");
        assert!(
            risks.contains(
                "\n实盘买单的订单类型：IOC（能成交多少算多少，其余取消；发 /ioc off 改回整单成交或取消）\n"
            ),
            "{risks}"
        );
        Ok(())
    }

    /// How the bot's own orders and wallet count as confirmed is named where it is not the
    /// usual way, and only there.
    #[test]
    fn the_pages_say_when_a_final_block_counts_sooner() -> Result<()> {
        let (mut c, cfg, w) = ledger(true)?;
        healthy(&c)?;
        db::write(&mut c, |c| crate::risk::adopt(c, &cfg, T))?;
        let (check, risks) = (text(&c, &cfg, &w, T)?, risk_page(&c, &cfg, &w, T)?);
        assert!(!check.contains("最终确认"), "{check}");
        assert!(!risks.contains("最终确认"), "{risks}");
        db::write(&mut c, |c| {
            let base = Risk::load(c, &cfg)?;
            let new = Risk {
                final_sooner: true,
                ..base.clone()
            };
            crate::risk::change(c, &cfg, &base, &new, T)
        })?;
        let (check, risks) = (text(&c, &cfg, &w, T)?, risk_page(&c, &cfg, &w, T)?);
        assert!(check.contains("，确认加快开（按链上最终确认）"), "{check}");
        let line = format!(
            "\n自己订单和执行钱包的确认：按链上最终确认（至少低于最新区块 2 个；发 /final off 改回固定的 {} 个确认区块）\n",
            cfg.blocks
        );
        assert!(risks.contains(&line), "{risks}");
        Ok(())
    }

    /// That what nodes push ahead of the chain is recorded is named where it is on, and
    /// only there.
    #[test]
    fn the_pages_say_when_what_is_pushed_ahead_is_recorded() -> Result<()> {
        let (mut c, cfg, w) = ledger(true)?;
        healthy(&c)?;
        db::write(&mut c, |c| crate::risk::adopt(c, &cfg, T))?;
        let (check, risks) = (text(&c, &cfg, &w, T)?, risk_page(&c, &cfg, &w, T)?);
        assert!(!check.contains("提前看"), "{check}");
        assert!(!risks.contains("提前看"), "{risks}");
        // Without nodes of its own it does not run, and both pages say so.
        db::write(&mut c, |c| {
            let base = Risk::load(c, &cfg)?;
            db::put(
                c,
                "risk",
                &Risk {
                    ahead_watch: true,
                    ..base.clone()
                },
            )?;
            Ok(())
        })?;
        let (check, risks) = (text(&c, &cfg, &w, T)?, risk_page(&c, &cfg, &w, T)?);
        let idle = "，提前看开（只记录），但没配置 AHEAD_WSS，没有在运行";
        assert!(check.contains(idle), "{check}");
        assert!(risks.contains("\n⚠️ 没有配置 AHEAD_WSS"), "{risks}");
        db::write(&mut c, |c| {
            db::put(c, crate::ahead::NODES, &["node.example"])?;
            let base = Risk::load(c, &cfg)?;
            db::put(
                c,
                "risk",
                &Risk {
                    ahead_watch: false,
                    ..base.clone()
                },
            )
        })?;
        db::write(&mut c, |c| {
            let base = Risk::load(c, &cfg)?;
            let new = Risk {
                ahead_watch: true,
                ..base.clone()
            };
            crate::risk::change(c, &cfg, &base, &new, T)
        })?;
        let (check, risks) = (text(&c, &cfg, &w, T)?, risk_page(&c, &cfg, &w, T)?);
        assert!(check.contains("，提前看开（只记录）"), "{check}");
        for page in [&check, &risks] {
            assert!(!page.contains("AHEAD_WSS"), "{page}");
        }
        let recorded = "\n提前看：开（只记录节点提前推送的平台结算交易，不下单；发 /ahead 看记录，/ahead off 关掉）\n";
        assert!(risks.contains(recorded), "{risks}");
        assert!(!check.contains("提前下单"), "{check}");
        assert!(!risks.contains("提前下单"), "{risks}");
        // Buying with it is named as that, with the record it needs: also where only the
        // buying was turned on.
        for ahead_watch in [true, false] {
            db::write(&mut c, |c| {
                let base = Risk::load(c, &cfg)?;
                let new = Risk {
                    ahead_watch,
                    ahead_buys: true,
                    ..base.clone()
                };
                crate::risk::change(c, &cfg, &base, &new, T)
            })?;
            let (check, risks) = (text(&c, &cfg, &w, T)?, risk_page(&c, &cfg, &w, T)?);
            assert!(
                check.contains("，提前下单开（买入没上链就跟）") && !check.contains("提前看开"),
                "{check}"
            );
            // The record's line no longer says that nothing is ordered.
            assert!(
                !risks.contains(recorded)
                    && risks.contains(
                        "\n提前看：开（记录节点提前推送的平台结算交易，提前下单靠它；发 /ahead 看记录，/ahead off 会连提前下单一起关掉）\n\
                         提前下单：开（跟单对象的买入还没上链就下单，那笔交易可能不上链；发 /ahead 看下了几笔，/aheadbuy off 关掉）\n"
                    ),
                "{risks}"
            );
        }
        Ok(())
    }

    #[test]
    fn the_pages_show_the_total_loss_limit_and_what_is_left_of_it() -> Result<()> {
        let (mut c, cfg, w) = ledger(true)?;
        healthy(&c)?;
        let pages = |c: &Connection| -> Result<(String, String, String)> {
            Ok((
                text(c, &cfg, &w, T)?,
                balance_page(c, &cfg, &w, T)?,
                risk_page(c, &cfg, &w, T)?,
            ))
        };
        // Off: the pages stay as they were, and only the page of the limits names it.
        let (check, balance, risks) = pages(&c)?;
        assert!(!check.contains("累计亏损"), "{check}");
        assert!(!balance.contains("累计亏损"), "{balance}");
        assert!(
            risks.contains("\n累计亏损上限：未设置（发 /settings 或在网页控制台设置）\n"),
            "{risks}"
        );
        db::write(&mut c, |c| {
            crate::risk::adopt(c, &cfg, T)?;
            let base = Risk::of(&cfg);
            let new = Risk {
                total_loss: a("200"),
                ..base.clone()
            };
            crate::risk::change(c, &cfg, &base, &new, T)
        })?;
        // The wallet has 120.34 U: it would be empty before 200 U are lost.
        let (check, balance, risks) = pages(&c)?;
        let line = "\n累计亏损 0 / 200 U（12-16 22:32 起算）\n";
        for page in [&check, &balance, &risks] {
            assert!(page.contains(line), "{page}");
        }
        let above = "累计亏损上限还能再亏 200 U，比全部资金 120.34 U（余额、持仓成本和待兑付）还多，起不到保护作用，建议调低";
        assert!(check.contains(&format!("\n⚠️ {above}\n")), "{check}");
        assert!(balance.contains(above), "{balance}");
        // What is left of it bounds the next order like the daily limit does.
        let count = |net: &str, stopped: bool| -> Result<()> {
            let net_wei: i128 = net.parse()?;
            db::put(
                &c,
                "total_loss",
                &json!({"since": T, "net_wei": net_wei, "stopped": stopped}),
            )
        };
        count("-183780000000000000000", false)?;
        let (check, balance, _) = pages(&c)?;
        for line in [
            "结论：正常，没有需要处理的问题",
            "今日已实现亏损 0 / 20 U",
            "累计亏损 183.78 / 200 U（12-16 22:32 起算）",
            "下一单：额度够，可以开（亏损额度还剩 16.22 U）",
        ] {
            assert!(check.lines().any(|l| l == line), "{line}\n{check}");
        }
        assert!(balance.contains("\n下一单最高可执行：5 U"), "{balance}");
        count("-198000000000000000000", false)?;
        let (check, balance, _) = pages(&c)?;
        for line in [
            "结论：有 1 项需要注意",
            "⚠️ 累计亏损额度只剩 2 U，不够一单 5 U",
            "下一单：暂时开不了（累计亏损额度只剩 2 U）",
        ] {
            assert!(check.lines().any(|l| l == line), "{line}\n{check}");
        }
        assert!(balance.contains("\n下一单最高可执行：2 U"), "{balance}");
        let review = crate::review::page(&c, &cfg, &w, T)?;
        assert!(
            review.contains("【现在】累计亏损额度只剩 2 U，不够一单 5 U\n"),
            "{review}"
        );
        // Once it has paused opening, the pause says so and nothing repeats it.
        count("-199500000000000000000", true)?;
        db::put(&c, "pause", &true)?;
        db::emit(
            &c,
            "risk:total-loss@0",
            "暂停新开仓",
            T,
            "累计亏损 199.5 U，上限 200 U",
        )?;
        let (check, ..) = pages(&c)?;
        assert!(
            check.starts_with(
                "全面检查\n结论：有 1 项需要注意\n⚠️ 已暂停开仓：累计亏损 199.5 U，上限 200 U，22:32。"
            ),
            "{check}"
        );
        let review = crate::review::page(&c, &cfg, &w, T)?;
        assert!(!review.contains("累计亏损额度"), "{review}");
        // Ahead since it was set.
        db::put(&c, "pause", &false)?;
        count("12500000000000000000", false)?;
        let (check, ..) = pages(&c)?;
        assert!(
            check.contains("\n累计亏损 0 / 200 U（12-16 22:32 起算，目前净赚 12.5 U）\n")
                && check.contains("还能再亏 212.5 U，比全部资金 120.34 U"),
            "{check}"
        );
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
        db::put(&c, &orders::unsettled_key("h"), &"交易所查不到这笔订单")?;
        for i in 0..19 {
            db::emit(&c, &format!("q{i}"), "数据源状态", T, "BSC WS 不可用")?;
        }
        let report = text(&c, &cfg, &w, T)?;
        let problems = [
            "已暂停开仓：市场冻结或订单未决，已错过减仓，请核对实际持仓，22:31。核对后在服务器上执行 sudo bash live.sh resume 解除",
            "链重组停机中，自动交易已冻结。核对持仓后在服务器上先执行 sudo bash live.sh recover，再执行 sudo bash live.sh resume",
            "数据源异常：BSC WS（连接被对方重置）",
            "最新区块停在 5 分钟前，链上数据可能中断",
            "市场 5263346 已冻结：本人可卖份额低于策略净持仓",
            "Predict 账户里有未成交的挂单（网页上手动挂的也算），撤掉或成交前机器人不会下单",
            "今日已实现亏损 20 U 已达上限 20 U，今天不再开新仓",
            "有 1 笔订单状态未知，正在核对，期间那个市场不再下单，原因：交易所查不到这笔订单。订单签名 5 分钟后过期，过期后按链上成交自动了结。超过 10 分钟还没有结果，在服务器上执行 sudo bash live.sh settle 查看并人工了结",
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
            "链重组：停机中，等待人工解除",
            "【数据源】2 项正常，1 项异常",
            "异常：BSC WS（连接被对方重置）",
            "最新区块 139697000，5 分钟前",
            "冻结：5263346（本人可卖份额低于策略净持仓）",
            "已结束市场的冻结 1 个，不影响新市场",
            "执行钱包：120.34 U；资金就绪 否；钱包连接 是",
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
            "执行钱包：120.34 U；资金就绪 否；钱包连接 否",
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

    /// By ratio an order has no set size, and whatever was left used to pass for enough. The
    /// venue takes no order under 1 U, so less than that is not enough for any.
    #[test]
    fn by_ratio_less_than_the_smallest_order_is_not_enough() -> Result<()> {
        let (mut c, mut cfg, w) = ledger(true)?;
        cfg.ratio = a("0.05");
        healthy(&c)?;
        // What the check says, and the review under "now".
        let said = |c: &Connection, line: &str, next: &str| -> Result<(bool, bool, bool)> {
            let check = text(c, &cfg, &w, T)?;
            let review = crate::review::page(c, &cfg, &w, T)?;
            let warned = check.lines().any(|l| l == format!("⚠️ {line}"));
            let blocked = check
                .lines()
                .any(|l| l == format!("下一单：暂时开不了（{next}）"));
            Ok((warned, blocked, review.contains(line)))
        };
        let all = |yes: bool| (yes, yes, yes);

        // The wallet.
        for (cash, enough) in [("80", true), ("1", true), ("0.99", false), ("0", false)] {
            db::put(&c, "execution_cash", &cash)?;
            let line = format!("执行钱包只有 {cash} U，不够最小的一单 1 U");
            let next = format!("执行钱包只有 {cash} U");
            assert_eq!(said(&c, &line, &next)?, all(!enough), "{cash}");
        }
        db::put(&c, "execution_cash", &"80")?;

        // What is left of today's loss limit of 20 U.
        for (lost, left, enough) in [("19", "1", true), ("19.5", "0.5", false)] {
            let mut pf = Portfolio::load(&c, &cfg, T)?;
            pf.loss = a(lost);
            pf.save(&c)?;
            let line = format!("今日亏损额度只剩 {left} U，不够最小的一单 1 U");
            let next = format!("亏损额度只剩 {left} U");
            assert_eq!(said(&c, &line, &next)?, all(!enough), "{lost}");
        }
        let mut pf = Portfolio::load(&c, &cfg, T)?;
        pf.loss = ZERO;
        pf.save(&c)?;

        // And of the total loss limit.
        db::write(&mut c, |c| {
            crate::risk::adopt(c, &cfg, T)?;
            let base = Risk::of(&cfg);
            let new = Risk {
                total_loss: a("200"),
                ..base.clone()
            };
            crate::risk::change(c, &cfg, &base, &new, T)
        })?;
        for (net, left, enough) in [
            ("-199000000000000000000", "1", true),
            ("-199600000000000000000", "0.4", false),
        ] {
            let net_wei: i128 = net.parse()?;
            db::put(
                &c,
                "total_loss",
                &json!({"since": T, "net_wei": net_wei, "stopped": false}),
            )?;
            let line = format!("累计亏损额度只剩 {left} U，不够最小的一单 1 U");
            let next = format!("累计亏损额度只剩 {left} U");
            assert_eq!(said(&c, &line, &next)?, all(!enough), "{net}");
        }
        // Nothing left is said as before.
        db::put(
            &c,
            "total_loss",
            &json!({"since": T, "net_wei": -200_000_000_000_000_000_000i128, "stopped": false}),
        )?;
        let used_up = said(&c, "累计亏损额度已用完", "累计亏损额度只剩 0 U")?;
        assert_eq!(used_up, all(true));

        // A fixed order is named by its size, as it was.
        let (c, cfg, w) = ledger(true)?;
        healthy(&c)?;
        db::put(&c, "execution_cash", &"3.5")?;
        let check = text(&c, &cfg, &w, T)?;
        let line = "⚠️ 执行钱包只有 3.5 U，不够一单 5 U";
        assert!(check.lines().any(|l| l == line), "{check}");

        // Paper money is held to the same.
        let (c, mut cfg, w) = ledger(false)?;
        cfg.ratio = a("0.05");
        for (cash, enough) in [("1", true), ("0.5", false)] {
            let mut pf = Portfolio::load(&c, &cfg, T)?;
            pf.cash = a(cash);
            pf.save(&c)?;
            let check = text(&c, &cfg, &w, T)?;
            let line = format!("⚠️ 策略现金 {cash} U 不够最小的一单 1 U");
            assert_eq!(check.lines().any(|l| l == line), !enough, "{check}");
            let review = crate::review::page(&c, &cfg, &w, T)?;
            let line = format!("策略现金只有 {cash} U，不够最小的一单 1 U");
            assert_eq!(review.contains(&line), !enough, "{review}");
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
        // Automatic following is named only while it is on.
        let auto = "新关联账号自动跟单：已打开，可在总控台（/switches）或网页控制台“集群”页关闭";
        assert!(!report.contains("自动跟单"), "{report}");
        db::put(&c, "follow_auto", &true)?;
        let on = text(&c, &cfg, &w, T)?;
        assert!(on.lines().any(|l| l == auto), "{on}");
        db::put(&c, "follow_auto", &false)?;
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

    /// The program tells of a record that is behind as a source of its own, with more of
    /// the reason. The check does not count the same thing twice then.
    #[test]
    fn a_record_that_is_behind_is_one_thing_to_look_at() -> Result<()> {
        let (c, cfg, w) = ledger(true)?;
        healthy(&c)?;
        db::put(&c, "head", &json!({"height": 7, "time": T - 300_000}))?;
        let stale = "最新区块停在 5 分钟前，链上数据可能中断";
        let report = text(&c, &cfg, &w, T)?;
        assert!(
            report.contains(stale),
            "an older program says nothing: {report}"
        );
        db::put(&c, "health:链上记录", &false)?;
        db::put(
            &c,
            "why:链上记录",
            &"落后 5 分 0 秒，最新确认的区块是 22:26:00 的（区块 7），没有在前进",
        )?;
        let report = text(&c, &cfg, &w, T)?;
        let told = "⚠️ 数据源异常：链上记录（落后 5 分 0 秒，最新确认的区块是 22:26:00 的（区块 7），没有在前进）";
        assert!(report.lines().any(|l| l == told), "{report}");
        assert!(!report.contains(stale), "{report}");
        assert!(
            report.lines().any(|l| l == "最新区块 7，5 分钟前"),
            "{report}"
        );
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
                adds: 0,
                last_buy_ms: 0,
                buy_order_hashes: Vec::new(),
                sold: false,
                seq: 1,
                leg_cost: a("5"),
                leg_proceeds: ZERO,
                buy_fee_shares: ZERO,
                rebate_shares: ZERO,
                buy_proof_height: 0,
                rebate_checked_height: 0,
                pre_buy_shares: ZERO,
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
                adds: 0,
                last_buy_ms: 0,
                buy_order_hashes: Vec::new(),
                sold: true,
                seq: 1,
                leg_cost: ZERO,
                leg_proceeds: ZERO,
                buy_fee_shares: ZERO,
                rebate_shares: ZERO,
                buy_proof_height: 0,
                rebate_checked_height: 0,
                pre_buy_shares: ZERO,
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
        let intent = json!({
            "id": "i", "hash": "h1", "market": "5263346", "source": "3", "leader": LEADER,
            "dir": "U", "side": "BUY", "seq": 1, "target_qty": "0", "requested": "5",
            "limit": "0.53", "vwap": "0.5", "slippage": "", "status": "FILLED",
            "expected": {"qty": "0", "cash": "0", "fee": "0", "fee_in_received_asset": "0",
                "avg": "0", "worst": "0", "impact": "", "full": true},
            "filled": {"cash": "5", "qty": "9.7", "fee_asset": "0.09"},
        });
        c.execute(
            "INSERT INTO intents VALUES('i','h1','5263346','FILLED','3',?)",
            [intent.to_string()],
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
            "可用余额：执行钱包全部可用（持仓成本 5 U）".to_owned(),
            "下一单：暂时开不了（已在 1 个市场持仓，名额已满）".to_owned(),
            format!("持仓：市场 5263346 涨 9.61 份，成本 5 U，跟随 {name}"),
            "订单：今日 1 笔，累计 1 笔（全部成交 1，失败 0）".to_owned(),
            "复盘：今天 1 期，1 期还没有结果".to_owned(),
            "今日跟踪市场里的成交 4 笔（其中补账 1 笔）：未首次跨线 2 笔，BUY 1 笔，无对应策略仓位 1 笔"
                .to_owned(),
            format!("最近一笔：22:32 {name} 买跌（市场 5263346）→ 未首次跨线"),
            "其他市场：今日 3 笔，最近 22:30 0x00000000…".to_owned(),
            "实时成交 1 笔的中位数：推送 300 ms，区块头 50 ms，合并等待 5.0 ms，决策 0.04 ms，下单 100 ms，从出块算起共 460 ms"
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

    /// The command line and the console tell a pause under the same kind as an automatic
    /// one, a moment after recording it. That alert lists positions and is no cause.
    #[test]
    fn a_pause_by_a_person_reads_so_even_though_it_is_told_like_an_automatic_one() -> Result<()> {
        let (c, _, _) = ledger(true)?;
        db::put(&c, "pause", &true)?;
        c.execute(
            "INSERT INTO audit(time_ms,kind,data) VALUES(?,'control','\"Pause\"')",
            [T - 3_600_000],
        )?;
        db::emit(
            &c,
            &format!("control:Pause:{}", T - 3_599_999),
            "暂停新开仓",
            T - 3_599_999,
            "现金 100 U\n暂无策略持仓",
        )?;
        assert_eq!(pause_reason(&c, T)?, "手动暂停，21:32");
        let p = Paused::load(&c)?;
        assert_eq!((p.since, p.why.as_str()), (Some(T - 3_600_000), BY_HAND));
        // An automatic pause after it is the newer cause. The pause began with the person.
        db::emit(&c, "risk:a@0", "暂停新开仓", T - 60_000, "退出没有全部成交")?;
        let p = Paused::load(&c)?;
        assert_eq!(p.since, Some(T - 3_600_000));
        assert_eq!(p.told(T), "退出没有全部成交，22:31");
        Ok(())
    }

    /// A buy decided the way the engine records it, in a market of its own choosing.
    fn went_by(c: &Connection, id: &str, market: &str, at: i64, reason: &str) -> Result<()> {
        c.execute(
            "INSERT INTO decisions VALUES(?1,?2,?3,'BUY','U',?4,?4,?4,0,?5,40,NULL,NULL,NULL)",
            rusqlite::params![id, market, LEADER, at, reason],
        )?;
        Ok(())
    }
    fn bought(market: &str) -> crate::protocol::Fill {
        crate::protocol::Fill {
            id: format!("fill:{market}"),
            tx: String::new(),
            hash: String::new(),
            wallet: LEADER.into(),
            block: 1,
            index: 0,
            time: T,
            market: market.into(),
            side: Side::Buy,
            dir: Direction::D,
            taker: true,
            qty: a("10"),
            cash: a("5"),
            fee: ZERO,
            fee_in_cash: false,
        }
    }
    /// The reminders sent so far, oldest first.
    fn reminders(c: &Connection) -> Result<Vec<String>> {
        let mut q = c.prepare("SELECT body FROM alerts WHERE kind=?1 ORDER BY rowid")?;
        let rows = q
            .query_map([STILL_PAUSED], |r| r.get(0))?
            .collect::<rusqlite::Result<Vec<String>>>()?;
        Ok(rows)
    }
    const HOUR: i64 = 3_600_000;

    /// A pause for an order without a result says that it can end by itself. Once another
    /// cause is there it says what a person has to do, and of two causes the one that is
    /// over is not the one named.
    #[test]
    fn the_pause_line_names_a_cause_in_force_and_how_it_ends() -> Result<()> {
        let (c, _, _) = ledger(true)?;
        let t = crate::units::now();
        let order = "INSERT INTO intents VALUES(?1,?1,?1,'UNKNOWN','s','{}')";
        c.execute(order, ["0xa"])?;
        let unknown =
            "订单结果不明：交易所说成交 10 份，链上确认 0 份\n市场 m，策略订单 0xa，禁止重复提交";
        db::pause(&c, "unsettled:0xa", unknown)?;
        let by_itself = "订单结果确认后，如果是全部成交或没有成交，会自动恢复开仓。\
            超过 10 分钟还没有结果，在服务器上执行 sudo bash live.sh settle 查看，\
            再执行 sudo bash live.sh resume";
        let line = stops(&c, t)?.remove(0);
        assert!(
            line.starts_with("已暂停开仓：订单结果不明：交易所说成交 10 份，链上确认 0 份；市场 m")
                && line.ends_with(by_itself),
            "{line}"
        );
        went_by(&c, "1", "m", t, crate::engine::PAUSED)?;
        assert!(remind_paused(&c, &bought("m"), t)?);
        let reminder = reminders(&c)?.remove(0);
        assert!(
            reminder.contains(&format!("\n已有持仓仍会跟随减仓。\n{by_itself}。\n")),
            "{reminder}"
        );
        // A second cause that waits for a person, the older of the two alerts.
        let (c, _, _) = ledger(true)?;
        db::pause(&c, "exit", "退出没有全部成交")?;
        c.execute(order, ["0xa"])?;
        db::pause(&c, "unsettled:0xa", unknown)?;
        let by_hand = "核对后在服务器上执行 sudo bash live.sh resume 解除";
        let line = stops(&c, t)?.remove(0);
        assert!(
            line.starts_with("已暂停开仓：订单结果不明：") && line.ends_with(by_hand),
            "{line}"
        );
        // The order filled. Its pause is over, and the other one is the cause now.
        c.execute("UPDATE intents SET status='FILLED'", [])?;
        assert!(!db::unpause(&c, "unsettled:0xa", "订单 0xa 全部成交")?);
        let line = stops(&c, t)?.remove(0);
        assert!(
            line.starts_with("已暂停开仓：退出没有全部成交，") && line.ends_with(by_hand),
            "{line}"
        );
        // A person's pause after it is the newest, as before.
        db::control(&c, db::Control::Pause)?;
        assert!(pause_reason(&c, t + 1)?.starts_with(BY_HAND));
        Ok(())
    }

    /// A pause that ended by itself is over like one that a person ended: the next pause
    /// counts from its own beginning, and the first buy that goes by it is told at once.
    #[test]
    fn a_pause_after_one_that_ended_by_itself_counts_from_zero_and_is_told_at_once() -> Result<()> {
        let (c, _, _) = ledger(true)?;
        c.execute(
            "INSERT INTO intents VALUES(?1,?1,?1,'UNKNOWN','s','{}')",
            ["0xa"],
        )?;
        db::pause(
            &c,
            "unsettled:0xa",
            "订单结果不明\n市场 m，策略订单 0xa，禁止重复提交",
        )?;
        c.execute("UPDATE alerts SET created_ms=?", [T - 3 * HOUR])?;
        went_by(&c, "1", "m1", T - 2 * HOUR, crate::engine::PAUSED)?;
        assert!(remind_paused(&c, &bought("m1"), T - 2 * HOUR)?);
        // The order is filled after all, and opening went on an hour ago.
        c.execute("UPDATE intents SET status='FILLED'", [])?;
        assert!(db::unpause(&c, "unsettled:0xa", "订单 0xa 全部成交")?);
        c.execute(
            r#"UPDATE audit SET time_ms=? WHERE kind='control' AND data='"Lift"'"#,
            [T - HOUR],
        )?;
        assert!(stops(&c, T)?.is_empty());
        // Half an hour ago it paused for another reason, and a buy went by since.
        db::pause(&c, "exit", "退出没有全部成交")?;
        c.execute(
            "UPDATE alerts SET created_ms=? WHERE id LIKE 'risk:exit@%'",
            [T - HOUR / 2],
        )?;
        went_by(&c, "2", "m2", T - HOUR / 3, crate::engine::PAUSED)?;
        assert_eq!(
            stops(&c, T)?,
            [
                "已暂停开仓：退出没有全部成交，22:02。已经停了 30 分钟，这段时间有 1 笔买入没跟。\
              核对后在服务器上执行 sudo bash live.sh resume 解除"
            ]
        );
        // Less than four hours after the reminder of the pause before it.
        assert!(remind_paused(&c, &bought("m2"), T)?);
        let told = reminders(&c)?;
        assert_eq!(told.len(), 2);
        assert!(
            told[1].contains(
                "\n开仓从 22:02 起暂停，已经 30 分钟。\n原因：退出没有全部成交\n刚才这笔买入没跟："
            ),
            "{}",
            told[1]
        );
        Ok(())
    }

    #[test]
    fn a_pause_counts_from_its_first_cause_after_the_last_resume() -> Result<()> {
        let (c, _, _) = ledger(true)?;
        // Nothing recorded: no beginning, and nothing to count.
        db::put(&c, "pause", &true)?;
        went_by(&c, "old", "m0", T - 30 * HOUR, crate::engine::PAUSED)?;
        let p = Paused::load(&c)?;
        assert_eq!((p.since, p.missed(&c)?), (None, (0, 0)));
        assert_eq!(
            stops(&c, T)?,
            ["已暂停开仓：原因未记录。核对后在服务器上执行 sudo bash live.sh resume 解除"]
        );
        // An earlier pause that a person has resumed from is over, however it began.
        c.execute(
            "INSERT INTO audit(time_ms,kind,data) VALUES(?,'control','\"Pause\"')",
            [T - 25 * HOUR],
        )?;
        db::emit(&c, "risk:a@0", "暂停新开仓", T - 20 * HOUR, "盘口过期")?;
        went_by(&c, "then", "m1", T - 19 * HOUR, crate::engine::PAUSED)?;
        c.execute(
            "INSERT INTO audit(time_ms,kind,data) VALUES(?,'control','\"Resume\"')",
            [T - 12 * HOUR],
        )?;
        // This one began eight hours ago, and a second cause came on top of it.
        db::emit(
            &c,
            "risk:b@1",
            "暂停新开仓",
            T - 8 * HOUR,
            "退出没有全部成交",
        )?;
        db::emit(&c, "risk:c@1", "暂停新开仓", T - HOUR, "卖出信号过期")?;
        let p = Paused::load(&c)?;
        assert_eq!(p.since, Some(T - 8 * HOUR));
        assert_eq!(p.told(T), "卖出信号过期，21:32");
        // No buy has gone by yet: the line is the one it always was.
        assert_eq!(
            stops(&c, T)?,
            ["已暂停开仓：卖出信号过期，21:32。核对后在服务器上执行 sudo bash live.sh resume 解除"]
        );
        // Three buys in two markets went by. What was not a buy held back by the pause,
        // what was replayed from history and what came before it are not among them.
        went_by(&c, "1", "m2", T - 8 * HOUR, crate::engine::PAUSED)?;
        went_by(&c, "2", "m2", T - 7 * HOUR, crate::engine::PAUSED)?;
        went_by(&c, "3", "m3", T - 60_000, crate::engine::PAUSED)?;
        went_by(&c, "4", "m3", T - 50_000, "未首次跨线")?;
        went_by(&c, "5", "m4", T - 8 * HOUR - 1, crate::engine::PAUSED)?;
        c.execute(
            "INSERT INTO decisions VALUES('6','m5',?1,'SELL','U',?2,?2,?2,0,?3,40,NULL,NULL,NULL)",
            rusqlite::params![LEADER, T - 40_000, crate::engine::PAUSED],
        )?;
        c.execute(
            "INSERT INTO decisions VALUES('7','m6',?1,'BUY','U',?2,?2,?2,1,?3,40,NULL,NULL,NULL)",
            rusqlite::params![LEADER, T - 30_000, crate::engine::PAUSED],
        )?;
        assert_eq!(Paused::load(&c)?.missed(&c)?, (3, 2));
        assert_eq!(
            stops(&c, T)?,
            [
                "已暂停开仓：卖出信号过期，21:32。已经停了 8 小时 0 分钟，这段时间有 3 笔买入没跟。\
              核对后在服务器上执行 sudo bash live.sh resume 解除"
            ]
        );
        // The full check says the same, and the status line keeps its few words.
        let (_, cfg, w) = ledger(true)?;
        let check = text(&c, &cfg, &w, T)?;
        assert!(
            check.contains(
                "\n⚠️ 已暂停开仓：卖出信号过期，21:32。已经停了 8 小时 0 分钟，这段时间有 3 笔买入没跟。\
                 核对后在服务器上执行 sudo bash live.sh resume 解除\n"
            ) && check.contains("\n开仓：已暂停（卖出信号过期，21:32），仍会跟随减仓\n"),
            "{check}"
        );
        // A person pausing on top of it changes the cause, not the beginning.
        c.execute(
            "INSERT INTO audit(time_ms,kind,data) VALUES(?,'control','\"Pause\"')",
            [T - 1000],
        )?;
        let p = Paused::load(&c)?;
        assert_eq!((p.since, p.why.as_str()), (Some(T - 8 * HOUR), BY_HAND));
        Ok(())
    }

    #[test]
    fn the_notice_after_a_start_names_every_stop_and_the_way_out() -> Result<()> {
        for live in [true, false] {
            let (c, _, _) = ledger(live)?;
            let (resume, recover) = if live {
                ("sudo bash live.sh resume", "sudo bash live.sh recover")
            } else {
                ("predict-cluster resume", "predict-cluster recover")
            };
            // Trading: not a word.
            assert_eq!(stops_text(&c, T)?, "");
            db::put(&c, "pause", &true)?;
            db::emit(
                &c,
                "risk:a@0",
                "暂停新开仓",
                T - 2 * HOUR,
                "退出没有全部成交",
            )?;
            went_by(&c, "1", "m1", T - HOUR, crate::engine::PAUSED)?;
            assert_eq!(
                stops_text(&c, T)?,
                format!(
                    "注意：机器人现在不会开新仓，重启也不会自己恢复。\n\
                     · 已暂停开仓：退出没有全部成交，20:32。已经停了 2 小时 0 分钟，这段时间有 1 笔买入没跟。\
                     核对后在服务器上执行 {resume} 解除\n"
                )
            );
            // An emergency stop is the stronger of the two and is named alone.
            db::put(&c, "emergency", &true)?;
            assert_eq!(
                stops_text(&c, T)?,
                format!(
                    "注意：机器人现在不会开新仓，重启也不会自己恢复。\n\
                     · 紧急停止中，全部自动交易已冻结。核对持仓后在服务器上执行 {resume} 解除\n"
                )
            );
            // A reorganisation stop takes its own command first.
            db::put(&c, "reorg", &true)?;
            let told = stops(&c, T)?;
            assert_eq!(told.len(), 2, "{told:?}");
            assert_eq!(
                told[1],
                format!(
                    "链重组停机中，自动交易已冻结。核对持仓后在服务器上先执行 {recover}，再执行 {resume}"
                )
            );
            // The full check words all three the same.
            let (_, cfg, w) = ledger(live)?;
            let check = text(&c, &cfg, &w, T)?;
            for line in &told {
                assert!(check.contains(&format!("\n⚠️ {line}\n")), "{line}: {check}");
            }
        }
        Ok(())
    }

    #[test]
    fn the_reminder_comes_with_the_first_buy_that_goes_by_and_then_every_four_hours() -> Result<()>
    {
        let (c, _, _) = ledger(true)?;
        db::put(&c, "pause", &true)?;
        db::emit(
            &c,
            "risk:a@0",
            "暂停新开仓",
            T - 90 * 60_000,
            "目标已经平仓，排队退出未能成交",
        )?;
        went_by(&c, "1", "5263346", T, crate::engine::PAUSED)?;
        assert!(remind_paused(&c, &bought("5263346"), T)?);
        assert_eq!(
            reminders(&c)?,
            ["【实盘 · 开仓仍在暂停】2026-12-16 22:32:28 北京时间\n\
              开仓从 21:02 起暂停，已经 1 小时 30 分钟。\n\
              原因：目标已经平仓，排队退出未能成交\n\
              刚才这笔买入没跟：0x5b19aae9… 买跌，市场 5263346。\n\
              已有持仓仍会跟随减仓。\n\
              核对持仓后在服务器上执行 sudo bash live.sh resume 解除。\n\
              解除之前，再有买入没跟时每 4 小时提醒一次。"]
        );
        // The buys of the next hours add nothing, up to the last millisecond.
        for (i, later) in [1, 60_000, HOUR, 3 * HOUR, REMIND_EVERY_MS - 1]
            .into_iter()
            .enumerate()
        {
            went_by(
                &c,
                &format!("q{i}"),
                &format!("m{i}"),
                T + later,
                crate::engine::PAUSED,
            )?;
            assert!(!remind_paused(&c, &bought("m"), T + later)?, "{later}");
        }
        assert_eq!(reminders(&c)?.len(), 1);
        // Four hours on, the next one that goes by is told, with all of them counted and
        // the wallet under the name it goes by.
        db::put(&c, &format!("context:{LEADER}"), &"鲸鱼甲 · 胜率 60%")?;
        let t = T + REMIND_EVERY_MS;
        went_by(&c, "7", "5263999", t, crate::engine::PAUSED)?;
        assert!(remind_paused(&c, &bought("5263999"), t)?);
        let told = reminders(&c)?;
        assert_eq!(told.len(), 2);
        assert_eq!(
            told[1],
            "【实盘 · 开仓仍在暂停】2026-12-17 02:32:28 北京时间\n\
             开仓从 12-16 21:02 起暂停，已经 5 小时 30 分钟。\n\
             原因：目标已经平仓，排队退出未能成交\n\
             这段时间有 7 笔买入没跟（7 场），最近一笔：鲸鱼甲 买跌，市场 5263999。\n\
             已有持仓仍会跟随减仓。\n\
             核对持仓后在服务器上执行 sudo bash live.sh resume 解除。\n\
             解除之前，再有买入没跟时每 4 小时提醒一次。"
        );
        // Without a buy nothing is sent, however long the pause lasts: this is only
        // ever called for one. A clock set back does not silence it for good.
        assert!(remind_paused(&c, &bought("5263999"), t - 1)?);
        assert!(!remind_paused(&c, &bought("5263999"), t)?);
        assert_eq!(reminders(&c)?.len(), 3);
        Ok(())
    }

    #[test]
    fn a_pause_after_a_resume_is_reminded_of_at_once_and_counts_from_zero() -> Result<()> {
        let (c, _, _) = ledger(false)?;
        db::put(&c, "pause", &true)?;
        db::emit(&c, "risk:a@0", "暂停新开仓", T - HOUR, "盘口过期")?;
        went_by(&c, "1", "m1", T, crate::engine::PAUSED)?;
        assert!(remind_paused(&c, &bought("m1"), T)?);
        // A person resumed a minute later, and it paused again a minute after that.
        c.execute(
            "INSERT INTO audit(time_ms,kind,data) VALUES(?,'control','\"Resume\"')",
            [T + 60_000],
        )?;
        db::put(&c, "resumed", &db::Resumed { epoch: 3, order: 0 })?;
        db::emit(&c, "risk:a@3", "暂停新开仓", T + 120_000, "盘口过期")?;
        went_by(&c, "2", "m2", T + 180_000, crate::engine::PAUSED)?;
        assert!(remind_paused(&c, &bought("m2"), T + 180_000)?);
        let told = reminders(&c)?;
        assert_eq!(told.len(), 2);
        assert_eq!(
            told[1],
            "【模拟 · 开仓仍在暂停】2026-12-16 22:35:28 北京时间\n\
             开仓从 22:34 起暂停，已经 1 分钟。\n\
             原因：盘口过期\n\
             刚才这笔买入没跟：0x5b19aae9… 买跌，市场 m2。\n\
             已有持仓仍会跟随减仓。\n\
             核对持仓后在服务器上执行 predict-cluster resume 解除。\n\
             解除之前，再有买入没跟时每 4 小时提醒一次。"
        );
        assert!(!remind_paused(&c, &bought("m2"), T + 200_000)?);
        // Under a minute old, the time it began says enough.
        let (c, _, _) = ledger(true)?;
        db::put(&c, "pause", &true)?;
        db::emit(&c, "risk:a@0", "暂停新开仓", T - 59_999, "盘口过期")?;
        assert!(remind_paused(&c, &bought("m2"), T)?);
        assert!(
            reminders(&c)?[0].contains("北京时间\n开仓从 22:31 起暂停。\n原因：盘口过期\n"),
            "{:?}",
            reminders(&c)?
        );
        // Nothing recorded about its beginning: said without one, and still with the way out.
        let (c, _, _) = ledger(true)?;
        db::put(&c, "pause", &true)?;
        assert!(remind_paused(&c, &bought("m3"), T)?);
        let told = reminders(&c)?;
        assert!(
            told[0].contains("\n开仓暂停中。\n原因：原因未记录\n刚才这笔买入没跟：")
                && told[0].contains("执行 sudo bash live.sh resume 解除"),
            "{}",
            told[0]
        );
        Ok(())
    }

    #[test]
    fn a_reminder_says_whether_a_person_asked_for_the_pause() -> Result<()> {
        let (c, _, _) = ledger(true)?;
        db::put(&c, "pause", &true)?;
        c.execute(
            "INSERT INTO audit(time_ms,kind,data) VALUES(?,'control','\"Pause\"')",
            [T - HOUR],
        )?;
        assert!(remind_paused(&c, &bought("m1"), T)?);
        let own = reminders(&c)?.remove(0);
        assert!(own.contains("\n原因：手动暂停\n"), "{own}");
        assert!(reminds_of_own_pause(&own));
        // A cause that only mentions a person's pause is not one.
        for other in [
            "开仓从 21:32 起暂停，已经 1 小时 0 分钟。\n原因：退出没有全部成交",
            "原因：手动暂停之后又自动暂停",
            "说明 原因：手动暂停",
            "",
        ] {
            assert!(!reminds_of_own_pause(other), "{other}");
        }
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
            ("120.34567890123456789", "120.34"),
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
                "【实盘 · 暂停新开仓】2026-12-16 22:31:34 北京时间\n第一行\n第二行\n\n怎么继续",
                60
            ),
            "第一行；第二行"
        );
        assert_eq!(gist("没有标题", 2), "没有");
    }

    /// A decision row as the engine writes it, all in market 5263346.
    fn decide(
        c: &Connection,
        id: &str,
        wallet: &str,
        (side, dir): (&str, &str),
        (observed, history): (i64, bool),
        reason: &str,
        intent: Option<&str>,
    ) -> Result<()> {
        c.execute(
            "INSERT INTO decisions VALUES(?1,'5263346',?2,?3,?4,?5,?5,?5,?6,?7,40,NULL,NULL,?8)",
            rusqlite::params![id, wallet, side, dir, observed, history, reason, intent],
        )?;
        Ok(())
    }
    fn order(
        c: &Connection,
        (hash, source, market): (&str, &str, &str),
        (side, dir, leader): (Side, Direction, &str),
        requested: &str,
        status: Status,
        (cash, qty): (&str, &str),
    ) -> Result<()> {
        let i = Intent {
            id: format!("id-{hash}"),
            hash: hash.into(),
            market: market.into(),
            source: source.into(),
            leader: leader.into(),
            dir,
            side,
            seq: 1,
            target_qty: ZERO,
            requested: a(requested),
            limit: a("0.6"),
            vwap: a("0.5"),
            slippage: "0".into(),
            expected: Quote::default(),
            shares: None,
            fee_in_cash: side == Side::Sell,
            fee_hold: ZERO,
            sizing: None,
            target_cash: None,
            shrunk: false,
            waited_ms: None,
            pre_buy_shares: ZERO,
            is_add: false,
            requote_attempt: 0,
            part_by_design: false,
            written_off: None,
            terminal_reason: None,
            submit_book: None,
            exec_timing: None,
            source_order_hash: None,
            raw_venue_status: None,
            error_code: None,
            error_message: None,
            cancel_source: None,
            same_order_partial: false,
            net_desired_qty: None,
            net_planned_delta: None,
            net_catchup_shares: ZERO,
            net_catchup_lots: Vec::new(),
            chase_refs: Vec::new(),
            ioc: false,
            net_clears_small_accum: false,
            global_ratio: None,
            wallet_ratio: None,
            effective_ratio: None,
            ratio_source: None,
            risk_version_used: 0,
            net_target_before: None,
            net_target_after: None,
            net_our_before: None,
            net_limit_reason: None,
            net_round_id: None,
            signal_time_ms: 0,
            signal: None,
            status,
            filled: Receipt {
                cash: a(cash),
                qty: a(qty),
                fee_asset: ZERO,
            },
        };
        c.execute(
            "INSERT INTO intents VALUES(?,?,?,?,?,?)",
            rusqlite::params![
                i.id,
                i.hash,
                i.market,
                serde_json::to_value(status)?.as_str(),
                i.source,
                serde_json::to_string(&i)?
            ],
        )?;
        Ok(())
    }
    const STRANGER: &str = "0x00000000000000000000000000000000000000aa";

    #[test]
    fn recent_decisions_say_in_plain_words_whether_each_fill_was_followed() -> Result<()> {
        let (c, cfg, w) = ledger(true)?;
        healthy(&c)?;
        let name = Graph::load(&c, &w)?.accounts[LEADER].name.clone();
        // Nothing yet: the page says when there will be something.
        assert_eq!(
            decisions(&c, &cfg, &w, T)?,
            "最近决策（新的在上）\n\n还没有记录。跟随的钱包在 BTC 5 分钟市场成交后才会有。\n\n今日实时成交 0 笔，跟单 0 笔"
        );
        let buy = ("BUY", "U");
        decide(
            &c,
            "1",
            LEADER,
            buy,
            (T - 90_000_000, false),
            "未首次跨线",
            None,
        )?;
        // Caught up after a gap: counted, not listed.
        decide(&c, "2", LEADER, buy, (T - 50_000, true), "历史补账", None)?;
        decide(&c, "3", LEADER, buy, (T - 40_000, false), "BUY", Some("h1"))?;
        order(
            &c,
            ("h1", "3", "5263346"),
            (Side::Buy, Direction::U, LEADER),
            "5",
            Status::Filled,
            ("5", "9.615384"),
        )?;
        decide(
            &c,
            "4",
            LEADER,
            ("SELL", "U"),
            (T - 30_000, false),
            "无对应策略仓位",
            None,
        )?;
        decide(
            &c,
            "5",
            STRANGER,
            ("BUY", "D"),
            (T - 20_000, false),
            "被动买入",
            None,
        )?;
        decide(
            &c,
            "6",
            LEADER,
            buy,
            (T - 10_000, false),
            "暂停、过期或临近结束",
            None,
        )?;
        // A reason this page does not know yet is shown as recorded.
        decide(
            &c,
            "7",
            LEADER,
            buy,
            (T - 5_000, false),
            "以后新增的原因",
            None,
        )?;
        db::put(
            &c,
            "elsewhere",
            &json!({"day": beijing_day(T), "count": 3, "last": T - 120_000, "wallet": STRANGER}),
        )?;
        let expected = format!(
            "最近决策（新的在上）

22:32:23 {name} 买涨 · 5263346
→ 以后新增的原因

22:32:18 {name} 买涨 · 5263346
→ 没跟：已暂停开仓、有未完成订单、信号太旧或离收盘不到 20 秒

22:32:08 0x00000000… 买跌 · 5263346
→ 没跟：目标的挂单被别人吃掉，只跟目标主动买入

22:31:58 {name} 卖涨 · 5263346
→ 没跟：我们没有跟这个钱包这一方向的仓位

22:31:48 {name} 买涨 · 5263346
→ 跟单买入，订单已成交

12-15 21:32:28 {name} 买涨 · 5263346
→ 没跟：3 秒内主动买入不到 500 U，或这一波已经处理过

今日实时成交 5 笔，跟单 1 笔；补账 1 笔（断线或重启期间的成交，只记账不跟单）；其他市场 3 笔，不跟"
        );
        assert_eq!(decisions(&c, &cfg, &w, T)?, expected);
        // Only the newest ten are listed.
        for n in 0..12 {
            decide(
                &c,
                &format!("n{n}"),
                LEADER,
                buy,
                (T - 1000, false),
                "等待同向确认",
                None,
            )?;
        }
        let page = decisions(&c, &cfg, &w, T)?;
        assert_eq!(page.matches("\n→ ").count(), 10, "{page}");
        assert_eq!(page.matches("没跟：要 1 个钱包同向，还在等").count(), 10);
        assert!(page.ends_with("今日实时成交 17 笔，跟单 1 笔；补账 1 笔（断线或重启期间的成交，只记账不跟单）；其他市场 3 笔，不跟"), "{page}");
        Ok(())
    }

    #[test]
    fn every_reason_the_engine_records_has_plain_words() -> Result<()> {
        let (_, cfg, _) = ledger(true)?;
        let engine = include_str!("engine.rs");
        let mut checked = 0;
        // Every reason the engine can record is a literal passed to Decision::skip or skip_note.
        for pat in ["Decision::skip(\"", "Decision::skip_note(\""] {
            for part in engine.split(pat).skip(1) {
                let reason = part.split('"').next().unwrap_or_default();
                let plain = explain(reason, &cfg);
                assert!(
                    plain != clip(reason, 30) && plain.chars().count() > 4,
                    "{reason}"
                );
                checked += 1;
            }
        }
        for reason in [
            "未首次跨线",
            "本波已触发过",
            "钱包余额不足",
            "策略现金不足",
            "单笔金额超限",
            "单场累计已满",
            "同时持仓已满",
            "当日亏损额度不足",
            orders::TOTAL_LOSS_SPENT,
            crate::engine::PAUSED,
            "下单金额为 0",
            "钱包连亏冷却中",
            "单钱包日亏损已满",
            orders::WALLET_MARKET_FULL,
            orders::WALLET_OPEN_FULL,
            // Those a follow-sell that waited can end with.
            "等待退出排队",
            "已并入后一笔跟卖",
            "目标已买回",
            "卖出信号过期",
            "深度、限价或起订量",
            "市场不符或不可交易",
            "该钱包已关闭跟卖",
            "无对应策略仓位",
            "意图已被占用",
            "盘口过期",
            "冻结",
            "执行钱包未就绪或签名保护不满足",
        ] {
            let plain = explain(reason, &cfg);
            assert!(
                plain != clip(reason, 30) && plain.chars().count() > 4,
                "{reason}"
            );
            checked += 1;
        }
        assert!(checked >= 25, "{checked}");
        assert_eq!(explain("BUY", &cfg), "跟单买入");
        assert_eq!(explain("SELL", &cfg), "跟随卖出");
        assert_eq!(
            explain("等待退出排队", &cfg),
            "已排队跟卖：现在还卖不了，20 秒内自动重试"
        );
        let mut cfg = cfg;
        cfg.cutoff = 0;
        assert_eq!(
            explain("暂停、过期或临近结束", &cfg),
            "没跟：已暂停开仓、有未完成订单、信号太旧或临近收盘"
        );
        Ok(())
    }

    #[test]
    fn orders_show_money_positions_and_the_latest_results() -> Result<()> {
        let (c, cfg, w) = ledger(true)?;
        healthy(&c)?;
        let name = Graph::load(&c, &w)?.accounts[LEADER].name.clone();
        assert_eq!(
            orders(&c, &cfg, &w, T)?,
            "订单持仓\n钱包余额 120.34 U，持仓成本 0 U，今日已实现亏损 0 / 20 U\n\n【持仓】0 个\n\n【最近订单】\n还没有订单"
        );
        let mut pf = Portfolio::load(&c, &cfg, T)?;
        (pf.cash, pf.loss) = (a("88.5"), a("1.5"));
        let position = |leader: &str, dir, qty: &str, basis: &str| Position {
            leader: leader.into(),
            dir,
            qty: a(qty),
            basis: a(basis),
            spent: a(basis),
            opens: 1,
            adds: 0,
            last_buy_ms: 0,
            buy_order_hashes: Vec::new(),
            sold: false,
            seq: 1,
            leg_cost: a(basis),
            leg_proceeds: ZERO,
            buy_fee_shares: ZERO,
            rebate_shares: ZERO,
            buy_proof_height: 0,
            rebate_checked_height: 0,
            pre_buy_shares: ZERO,
        };
        pf.positions.insert(
            "5263346".into(),
            position(LEADER, Direction::U, "9.615384", "5"),
        );
        pf.positions.insert(
            "5263336".into(),
            position(STRANGER, Direction::D, "4", "1.5"),
        );
        // A leftover under the smallest order is not shown.
        pf.positions.insert(
            "5263326".into(),
            position(LEADER, Direction::D, "0.004", "0"),
        );
        pf.save(&c)?;
        db::lock(&c, "5263336", "持仓核对不一致")?;
        decide(
            &c,
            "3",
            LEADER,
            ("BUY", "U"),
            (T - 40_000, false),
            "BUY",
            Some("h1"),
        )?;
        decide(
            &c,
            "8",
            STRANGER,
            ("SELL", "D"),
            (T - 600_000, false),
            "SELL",
            Some("h2"),
        )?;
        decide(
            &c,
            "0",
            LEADER,
            ("BUY", "U"),
            (T - 90_000_000, false),
            "BUY",
            Some("h5"),
        )?;
        let (buy, sell) = (Side::Buy, Side::Sell);
        let filled = ("5", "9.615384");
        order(
            &c,
            ("h5", "0", "5263000"),
            (buy, Direction::U, LEADER),
            "5",
            Status::Cancelled,
            ("0", "0"),
        )?;
        order(
            &c,
            ("h1", "3", "5263346"),
            (buy, Direction::U, LEADER),
            "5",
            Status::Filled,
            filled,
        )?;
        order(
            &c,
            ("h2", "8", "5263336"),
            (sell, Direction::D, STRANGER),
            "10",
            Status::PartialCancelled,
            ("2.4", "6"),
        )?;
        // No decision behind it: its time is unknown.
        order(
            &c,
            ("h3", "9", "5263356"),
            (buy, Direction::U, LEADER),
            "5",
            Status::Pending,
            ("0", "0"),
        )?;
        order(
            &c,
            ("h4", "3", "5263346"),
            (sell, Direction::U, LEADER),
            "3.2",
            Status::Unknown,
            ("0", "0"),
        )?;
        order(
            &c,
            ("h6", "3", "5263310"),
            (buy, Direction::U, LEADER),
            "5",
            Status::Failed,
            ("0", "0"),
        )?;
        c.execute(
            "INSERT INTO intents VALUES('x','h7','5263300','FAILED','7','not json')",
            [],
        )?;
        // Why an open order waits is shown. A result makes the reason moot.
        db::put(&c, &orders::unsettled_key("h4"), &"交易所显示还在挂单")?;
        db::put(&c, &orders::unsettled_key("h6"), &"旧原因")?;
        let expected = format!(
            "订单持仓
钱包余额 88.5 U，持仓成本 6.5 U，今日已实现亏损 1.5 / 20 U

【持仓】2 个
市场 5263336 跌 4 份，成本 1.5 U，跟随 0x00000000…，已收盘，等待结算，已冻结
市场 5263346 涨 9.61 份，成本 5 U，跟随 {name}，22:35 收盘

【最近订单】
订单记录无法读取，失败

22:31:48 买涨 · 5263310，跟随 {name}
→ 失败

22:31:48 卖涨 · 5263346，跟随 {name}
→ 状态未知，正在核对，卖出 3.2 份
没有结果的原因：交易所显示还在挂单

时间未知 买涨 · 5263356，跟随 {name}
→ 已提交，等待成交，下单 5 U

22:22:28 卖跌 · 5263336，跟随 0x00000000…
→ 部分成交，其余已撤 6 份，均价 0.4，收回 2.4 U

22:31:48 买涨 · 5263346，跟随 {name}
→ 已成交 9.61 份，均价 0.52，花费 5 U

12-15 21:32:28 买涨 · 5263000，跟随 {name}
→ 未成交，已作废

未完成订单 2 笔，其中状态未知 1 笔，那一场核对完前不再下单"
        );
        assert_eq!(orders(&c, &cfg, &w, T)?, expected);
        // Paper has no execution wallet.
        db::put(&c, "live", &false)?;
        assert!(!orders(&c, &cfg, &w, T)?.contains("执行钱包"));
        Ok(())
    }

    /// An order that the bot stopped itself shows which check stopped it, once, and
    /// without the sentence around it that its state has said already. One written by a
    /// version that named no check reads as it did.
    #[test]
    fn an_order_the_bot_held_back_shows_the_check_that_stopped_it() -> Result<()> {
        let (c, cfg, w) = ledger(true)?;
        healthy(&c)?;
        let name = Graph::load(&c, &w)?.accounts[LEADER].name.clone();
        let held = |n: u8, why: &str| -> Result<()> {
            let (hash, id) = (format!("h{n}"), n.to_string());
            let at = T - 60_000 * i64::from(n);
            decide(
                &c,
                &id,
                LEADER,
                ("BUY", "U"),
                (at, false),
                "BUY",
                Some(&hash),
            )?;
            order(
                &c,
                (&hash, &id, "5263346"),
                (Side::Buy, Direction::U, LEADER),
                "5",
                Status::Cancelled,
                ("0", "0"),
            )?;
            Intent::update_meta(&c, &hash, Some("VOID_BEFORE_SEND".into()), None, None)?;
            let source = Some("PREFLIGHT".to_owned());
            Intent::update_lifecycle(&c, &hash, None, None, Some(why.to_owned()), source)
        };
        let (before, after) = orders::UNSIGNED;
        held(
            1,
            &format!("{before}盘口已 1200 毫秒没有更新，最多 1000 毫秒{after}"),
        )?;
        held(2, &format!("已暂停开仓{}", orders::UNTAKEN))?;
        held(3, "签名前保护检查未通过，未提交订单")?;
        let long = "很".repeat(70);
        held(4, &format!("{before}{long}{after}"))?;
        // What the venue answered about an order it cancelled is not a check of the bot's.
        decide(
            &c,
            "5",
            LEADER,
            ("BUY", "U"),
            (T - 300_000, false),
            "BUY",
            Some("h5"),
        )?;
        order(
            &c,
            ("h5", "5", "5263346"),
            (Side::Buy, Direction::U, LEADER),
            "5",
            Status::Cancelled,
            ("0", "0"),
        )?;
        let (code, said) = (Some("E42".to_owned()), Some("平台说不行".to_owned()));
        Intent::update_lifecycle(&c, "h5", None, code, said, Some("EXCHANGE".to_owned()))?;
        let state = "未买上（提交前保护检查未通过，已作废）";
        let causes = [
            "盘口已 1200 毫秒没有更新，最多 1000 毫秒".to_owned(),
            "已暂停开仓".to_owned(),
            "签名前保护检查未通过，未提交订单".to_owned(),
            "很".repeat(HELD_BACK),
        ];
        let listed = orders(&c, &cfg, &w, T)?;
        let decided = decisions(&c, &cfg, &w, T)?;
        for cause in &causes {
            let line = format!("→ {state}：{cause}");
            assert!(listed.lines().any(|l| l == line), "{listed}");
            let line = format!("→ 跟单买入，{state}：{cause}");
            assert!(decided.lines().any(|l| l == line), "{decided}");
        }
        assert_eq!(
            listed
                .matches(&format!("，跟随 {name}\n→ {state}："))
                .count(),
            4
        );
        assert!(
            listed.contains("\n→ 未成交，已作废（E42: 平台说不行）"),
            "{listed}"
        );
        assert!(
            decided
                .lines()
                .any(|l| l == "→ 跟单买入，订单未成交，已作废"),
            "{decided}"
        );
        for page in [&listed, &decided] {
            assert!(!page.contains("：平台说不行"), "{page}");
            assert!(
                !page.contains("未提交订单）") && !page.contains("PREFLIGHT"),
                "{page}"
            );
            assert_eq!(page.matches("提交前已作废").count(), 0, "{page}");
        }
        Ok(())
    }

    #[test]
    fn the_daily_report_goes_out_once_a_day_from_its_time() -> Result<()> {
        let (mut c, cfg, w) = ledger(true)?;
        healthy(&c)?;
        let at = 23 * 60 + 55;
        let minute = 60_000;
        let reports = |c: &Connection| -> Result<Vec<(String, String)>> {
            let mut q = c.prepare("SELECT id,body FROM alerts WHERE kind=? ORDER BY rowid")?;
            let rows = q.query_map([DAILY], |r| Ok((r.get(0)?, r.get(1)?)))?;
            Ok(rows.collect::<rusqlite::Result<_>>()?)
        };
        // 22:32 is before 23:55.
        assert!(!daily(&mut c, &cfg, &w, T, at)?);
        assert!(reports(&c)?.is_empty());
        // 23:55 sends it, once.
        let due = T + 83 * minute;
        assert!(daily(&mut c, &cfg, &w, due, at)?);
        assert!(!daily(&mut c, &cfg, &w, due + minute, at)?);
        let sent = reports(&c)?;
        assert_eq!(sent.len(), 1);
        let (id, body) = &sent[0];
        assert_eq!(id, &format!("daily:{}", beijing_day(T)));
        assert!(
            body.starts_with("【实盘 · 每日巡检】2026-12-16 23:55:28 北京时间\n全面检查\n结论："),
            "{body}"
        );
        // Built at its own time: an hour on, the beat of 22:32 counts as stopped.
        assert!(body.contains("\n⚠️ 程序心跳停在 1 小时前"), "{body}");
        assert!(
            body.ends_with(
                "\n\n（每天 23:55 自动发送，可在 .env 用 TELEGRAM_DAILY_REPORT 改时间或关闭）"
            ),
            "{body}"
        );
        // It goes to the chats like any alert.
        let queued: i64 =
            c.query_row("SELECT count(*) FROM delivery WHERE alert=?", [id], |r| {
                r.get(0)
            })?;
        assert_eq!(queued, 1);
        // Past midnight it waits for 23:55 again; a day it missed is not sent later.
        assert!(!daily(&mut c, &cfg, &w, T + 98 * minute, at)?);
        // A bot started after 23:55 sends it once it has run two minutes, not before:
        // just started, it has not connected yet.
        let late = T + 86_400_000 + 84 * minute;
        db::put(&c, "started", &late)?;
        assert!(!daily(&mut c, &cfg, &w, late + 2 * minute - 1, at)?);
        assert!(daily(&mut c, &cfg, &w, late + 2 * minute, at)?);
        assert_eq!(reports(&c)?.len(), 2);
        // A report that cannot be built still goes out, saying so.
        db::put(&c, "portfolio", &"损坏")?;
        assert!(daily(
            &mut c,
            &cfg,
            &w,
            T + 2 * 86_400_000 + 83 * minute,
            at
        )?);
        let broken = reports(&c)?.pop().unwrap().1;
        assert!(broken.contains("\n全面检查没有完成："), "{broken}");
        Ok(())
    }

    #[test]
    fn a_setting_the_bot_would_refuse_fails_the_live_pre_check() -> Result<()> {
        let (_, cfg, _) = ledger(true)?;
        let mut report = json!({"ready": true, "problems": [], "signer": "0x1"});
        refuse_settings(&mut report, Ok(()));
        assert_eq!(
            report,
            json!({"ready": true, "problems": [], "signer": "0x1"})
        );
        refuse_settings(&mut report, daily_setting("25:00", &cfg).map(drop));
        assert_eq!(
            report,
            json!({"ready": false, "problems": ["TELEGRAM_DAILY_REPORT 应为北京时间 HH:MM，或 no 关闭"], "signer": "0x1"})
        );
        // After the problems the check found itself.
        let mut report = json!({"ready": false, "problems": ["USDT 余额 1 低于单笔上限 5"]});
        refuse_settings(
            &mut report,
            Err(anyhow::anyhow!("TELEGRAM_POLL 只接受 yes 或 no")),
        );
        assert_eq!(
            report["problems"],
            json!([
                "USDT 余额 1 低于单笔上限 5",
                "TELEGRAM_POLL 只接受 yes 或 no"
            ])
        );
        let mut report = json!({"ready": true});
        refuse_settings(&mut report, Err(anyhow::anyhow!("设置无效")));
        assert_eq!(report, json!({"ready": false, "problems": ["设置无效"]}));
        Ok(())
    }

    #[test]
    fn the_daily_report_time_reads_like_a_clock() -> Result<()> {
        let (_, mut cfg, _) = ledger(true)?;
        assert_eq!(cfg.telegram_daily_report.as_deref(), Some("23:55"));
        for (set, minute) in [
            ("", Some(23 * 60 + 55)),
            (" 08:00 ", Some(8 * 60)),
            ("8:05", Some(8 * 60 + 5)),
            ("00:00", Some(0)),
            ("23:59", Some(23 * 60 + 59)),
            ("no", None),
            ("off", None),
        ] {
            assert_eq!(daily_setting(set, &cfg)?, minute, "{set:?}");
        }
        for set in [
            "24:00", "12:60", "12:5", "123:00", "8", "8点", "-1:00", "yes",
        ] {
            assert!(daily_setting(set, &cfg).is_err(), "{set:?}");
        }
        cfg.telegram_daily_report = None;
        assert_eq!(daily_setting("", &cfg)?, None);
        assert_eq!(daily_setting("07:30", &cfg)?, Some(450));
        Ok(())
    }

    #[test]
    fn an_account_without_a_note_goes_by_its_address() -> Result<()> {
        let mut accounts = Watchlist::load("watchlist.json")?.accounts;
        accounts[0].name = " ".into();
        let names = Names::new(&Graph::new(&accounts));
        let (a, b) = (&accounts[0], &accounts[1]);
        assert_eq!(names.of(&a.address), format!("{}…", &a.address[..10]));
        assert_eq!(names.of(&b.address), b.name);
        Ok(())
    }
}
