//! A latency test of the path from a fill on chain to our order: block time, WebSocket
//! push, block header, decision, ledger commit and the Predict API. It listens to every
//! Predict fill, not only the watched accounts, so any minute gives a steady sample.
//! Each run is kept in the ledger for later review.
use super::{
    chain::{ANNOUNCED_RETRY_MS, Announced, parse_header},
    http::{ReadClients, host},
    socket,
};
use crate::{
    config::{Config, EXCHANGES},
    db,
    protocol::{FILLED, Log, scalar},
    report::spread as stats,
    units::{hex_height, now},
};
use anyhow::{Context, Result, ensure};
use rusqlite::{Connection, params};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    fmt::Write,
    path::{Path, PathBuf},
    time::{Duration, Instant},
};
use tokio::{
    task::JoinSet,
    time::{sleep, timeout, timeout_at},
};

/// Round trips to the Predict API. The first one also opens the connection.
const API_ASKS: usize = 11;
const API_GAP: Duration = Duration::from_millis(300);
/// Commits timed in a scratch database next to the ledger.
const COMMITS: usize = 40;
/// Reconnects allowed before the test gives up on the WebSocket node.
const RECONNECTS: u32 = 5;

/// What the WebSocket delivered. Each block's header is also fetched over HTTPS, in a
/// task of its own, so a slow answer for one block never delays the arrival times of
/// the next.
#[derive(Default)]
struct Chain {
    logs: u64,
    removed: u64,
    reconnects: u32,
    /// Blocks already asked about, and when their other logs arrived.
    blocks: BTreeSet<u64>,
    later: BTreeMap<u64, Vec<i64>>,
    /// The first push of each header, by height and hash: when it came and the block
    /// time to the millisecond.
    pushed: BTreeMap<(u64, String), (i64, i64)>,
}
/// Where the header the bot decides on came from, for one block.
enum Header {
    /// Pushed before the block's first fill.
    PushedFirst,
    /// Pushed after the fill, before any HTTPS node answered.
    PushedAfter,
    /// An HTTPS node answered first.
    Https,
}
/// A block's number, the arrival of its first log, the block hash that log named, and
/// what the bot's own header check gave.
type Lookup = (u64, i64, Option<String>, Result<Announced>);

fn round(x: f64) -> f64 {
    (x * 100.0).round() / 100.0
}
fn p50(v: &Value) -> Option<f64> {
    v["p50"].as_f64()
}

async fn listen(
    http: &ReadClients,
    until: tokio::time::Instant,
    s: &mut Chain,
    lookups: &mut JoinSet<Lookup>,
) -> Result<()> {
    loop {
        match timeout_at(until, session(http, s, lookups)).await {
            Err(_) => return Ok(()),
            Ok(Err(e)) if s.reconnects >= RECONNECTS => {
                return Err(e.context("BSC WSS 反复断开，测速中止"));
            }
            Ok(_) => {
                s.reconnects += 1;
                sleep(Duration::from_secs(1)).await;
            }
        }
    }
}

/// The bot's own steps: connect, check the chain, subscribe, and check the header of each
/// new block before anything can be decided.
async fn session(http: &ReadClients, s: &mut Chain, lookups: &mut JoinSet<Lookup>) -> Result<()> {
    // The first node of the list. The bot itself listens to all of them at once and takes each
    // fill from the one that pushes it first: see `text`.
    let mut ws = socket::connect(http.bsc_ws[0].clone(), false, None).await?;
    socket::send(
        &mut ws,
        json!({"id":1,"method":"eth_chainId","params":[],"jsonrpc":"2.0"}),
    )
    .await?;
    let identity = socket::next(&mut ws).await?;
    ensure!(
        identity["id"] == 1 && hex_height(&scalar(&identity["result"])?)? == 56,
        "WSS 链 ID 不符"
    );
    socket::send(
        &mut ws,
        json!({"id":2,"method":"eth_subscribe","params":["logs",{"address":EXCHANGES,"topics":[*FILLED]}],"jsonrpc":"2.0"}),
    )
    .await?;
    socket::send(
        &mut ws,
        json!({"id":3,"method":"eth_subscribe","params":["newHeads"],"jsonrpc":"2.0"}),
    )
    .await?;
    let (mut subscription, mut heads) = (None, None);
    while subscription.is_none() || heads.is_none() {
        let v = socket::next(&mut ws).await?;
        match v["id"].as_u64() {
            Some(2) => subscription = Some(scalar(&v["result"])?),
            Some(3) => heads = Some(scalar(&v["result"])?),
            _ => {}
        }
    }
    let (subscription, heads) = (subscription.unwrap_or_default(), heads.unwrap_or_default());
    loop {
        let message = socket::next(&mut ws).await?;
        let seen = now();
        if message["method"] != "eth_subscription" {
            continue;
        }
        if message["params"]["subscription"] == heads.as_str() {
            let (head, block_ms) = parse_header(&message["params"]["result"])
                .map_err(|_| anyhow::anyhow!("订阅推送的区块头无效"))?;
            s.pushed
                .entry((head.height, head.hash))
                .or_insert((seen, block_ms));
            continue;
        }
        if message["params"]["subscription"] != subscription.as_str() {
            continue;
        }
        let log = serde_json::from_value::<Log>(message["params"]["result"].clone())
            .map_err(|_| anyhow::anyhow!("订阅推送的日志无效"))?;
        s.logs += 1;
        if log.removed {
            s.removed += 1;
            continue;
        }
        let (n, _) = log.order()?;
        if !s.blocks.insert(n) {
            s.later.entry(n).or_default().push(seen);
            continue;
        }
        let http = http.clone();
        let hash = log.block_hash.clone();
        lookups.spawn(async move { (n, seen, hash, http.announced(n).await) });
    }
}

/// Times commits in a scratch database next to the ledger: those that wait for the disk, as
/// the marker of an order about to be sent does, and those that do not, as the decision on a
/// fresh fill does.
fn commits(dir: &Path) -> Result<(Vec<f64>, Vec<f64>)> {
    let path = dir.join(format!(".latency-test-{}.sqlite", std::process::id()));
    let _scratch = Scratch(path.clone());
    let c = Connection::open(&path)?;
    c.execute_batch(
        "PRAGMA journal_mode=WAL;
         CREATE TABLE t(k INTEGER PRIMARY KEY, v BLOB NOT NULL);",
    )?;
    let row = vec![0u8; 1024];
    let timed = |level: &str, from: usize| -> Result<Vec<f64>> {
        c.pragma_update(None, "synchronous", level)?;
        (from..from + COMMITS)
            .map(|i| {
                let started = Instant::now();
                c.execute_batch("BEGIN IMMEDIATE")?;
                c.execute("INSERT INTO t VALUES(?,?)", params![i as i64, row])?;
                c.execute_batch("COMMIT")?;
                Ok(started.elapsed().as_secs_f64() * 1000.0)
            })
            .collect()
    };
    Ok((timed("FULL", 0)?, timed("NORMAL", COMMITS)?))
}
struct Scratch(PathBuf);
impl Drop for Scratch {
    fn drop(&mut self) {
        for suffix in ["", "-wal", "-shm", "-journal"] {
            let mut path = self.0.clone().into_os_string();
            path.push(suffix);
            let _ = std::fs::remove_file(path);
        }
    }
}

/// Decision and paper order times of the recent realtime decisions in this ledger.
fn decisions(c: &Connection) -> Result<(Vec<f64>, Vec<f64>)> {
    let live = db::flag(c, "live")?;
    let mut q = c.prepare(
        "SELECT decision_us,submit_us FROM decisions WHERE history=0 ORDER BY rowid DESC LIMIT 1000",
    )?;
    let rows = q
        .query_map([], |r| {
            Ok((r.get::<_, i64>(0)?, r.get::<_, Option<i64>>(1)?))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let decided = rows.iter().map(|(d, _)| *d as f64 / 1000.0).collect();
    // A live ledger keeps the order request there instead. The API test stands for it.
    let ordered = if live {
        vec![]
    } else {
        rows.iter()
            .filter_map(|(_, s)| s.map(|s| s as f64 / 1000.0))
            .collect()
    };
    Ok((decided, ordered))
}

pub async fn run(
    c: &mut Connection,
    dir: &Path,
    cfg: &Config,
    http: &ReadClients,
    seconds: u64,
) -> Result<Value> {
    let started = now();
    http.check_chain().await?;
    let mut chain = Chain::default();
    let mut lookups = JoinSet::new();
    let until = tokio::time::Instant::now() + Duration::from_secs(seconds);
    listen(http, until, &mut chain, &mut lookups).await?;
    // Lookups still under way finish within the waits and one request timeout.
    let mut done = vec![];
    let _ = timeout(Duration::from_secs(15), async {
        while let Some(lookup) = lookups.join_next().await {
            done.extend(lookup.ok());
        }
    })
    .await;
    lookups.abort_all();
    let (mut push, mut header, mut https, mut ready, mut sell_ready, mut later) =
        (vec![], vec![], vec![], vec![], vec![], vec![]);
    let mut buy_ready = vec![];
    let (mut misses, mut late, mut mismatched) = (0u64, 0u64, 0u64);
    let (mut pushed_first, mut pushed_after, mut https_first) = (0u64, 0u64, 0u64);
    let budget = ANNOUNCED_RETRY_MS.iter().sum::<u64>() as i64;
    let mut times = BTreeMap::new();
    for (n, seen, hash, result) in done {
        let hash = hash.map(|h| h.to_ascii_lowercase());
        let pushed = hash
            .as_ref()
            .and_then(|h| chain.pushed.get(&(n, h.clone())).copied());
        let answered = result.as_ref().ok();
        if let Some(b) = answered {
            misses += u64::from(b.misses);
            if hash.as_deref() == Some(b.head.hash.as_str()) {
                // The HTTPS check alone, as the bot did before it used pushed headers.
                https.push((b.ready_ms.max(seen) - seen) as f64);
            }
        }
        // As the bot decides: a header pushed first, otherwise the first of the push and
        // the HTTPS nodes. A failed HTTPS ask leaves the push the rest of the wait.
        let chosen = match (pushed, answered) {
            (Some((at, ms)), _) if at <= seen => Some((seen, ms, Header::PushedFirst)),
            (Some((at, ms)), Some(b)) if at <= b.ready_ms => Some((at, ms, Header::PushedAfter)),
            (Some((at, ms)), None) if at <= seen + budget => Some((at, ms, Header::PushedAfter)),
            (_, Some(b)) if hash.as_deref() == Some(b.head.hash.as_str()) => {
                Some((b.ready_ms.max(seen), b.block_ms, Header::Https))
            }
            (_, Some(_)) => {
                // Another block at that height: the bot stops for a review.
                mismatched += 1;
                continue;
            }
            _ => None,
        };
        let Some((checked, block_ms, source)) = chosen else {
            late += 1;
            continue;
        };
        match source {
            Header::PushedFirst => pushed_first += 1,
            Header::PushedAfter => pushed_after += 1,
            Header::Https => https_first += 1,
        }
        // A sell's collection window opens on arrival and runs alongside the header wait.
        let sold = checked.max(seen + cfg.sell_batch_ms as i64);
        // So does a taker buy's wait for further fills of the same sweep. One order
        // alone is decided once the quiet gap has passed.
        let bought = checked.max(seen + cfg.buy_quiet() as i64);
        push.push((seen - block_ms) as f64);
        header.push((checked - seen) as f64);
        ready.push((checked - block_ms) as f64);
        sell_ready.push((sold - block_ms) as f64);
        buy_ready.push((bought - block_ms) as f64);
        times.insert(n, block_ms);
    }
    for (n, arrivals) in &chain.later {
        if let Some(block) = times.get(n) {
            later.extend(arrivals.iter().map(|a| (a - block) as f64));
        }
    }
    ensure!(!ready.is_empty(), "测速期间没有收到可核对的成交日志");
    let (mut api, mut api_first, mut api_status, mut api_failures) = (vec![], None, None, 0);
    for i in 0..API_ASKS {
        match http.api_round_trip().await {
            Ok((status, elapsed)) => {
                let ms = elapsed.as_secs_f64() * 1000.0;
                if i == 0 {
                    api_first = Some(round(ms));
                } else {
                    api.push(ms);
                }
                api_status = Some(status);
            }
            Err(_) => api_failures += 1,
        }
        sleep(API_GAP).await;
    }
    let (waits, goes_on) = commits(dir)?;
    let (commit, commit_soft) = (stats(waits), stats(goes_on));
    let (decided, ordered) = decisions(c)?;
    let (decision, order, api) = (stats(decided), stats(ordered), stats(api));
    // Each block's own path, plus the median of the steps that take microseconds to milliseconds.
    let write = p50(&commit).context("落盘测试没有结果")?;
    // The decision on a fresh fill is written without waiting for the disk.
    let soft = p50(&commit_soft).context("落盘测试没有结果")?;
    let local = p50(&decision).unwrap_or(0.0) + p50(&order).unwrap_or(0.0) + soft;
    let shift = |v: &[f64], by: f64| stats(v.iter().map(|x| x + by).collect());
    // A live order commits its send marker, with the last checks, before the request leaves.
    // That one waits for the disk, and with it the decision does.
    let sent = local + write;
    let estimates = json!({
        "paper_buy":shift(&buy_ready,local),
        "paper_sell":shift(&sell_ready,local),
        "live_sent":shift(&buy_ready,sent),
        "live_ack":p50(&api).map(|rtt|shift(&buy_ready,sent+rtt)),
    });
    // Only the first WebSocket node is measured. How many there are is kept, for the note
    // that the bot listens to all of them.
    let mut nodes = http.hosts();
    nodes["wss"] = json!(host(&http.bsc_ws[0]));
    nodes["wss_nodes"] = json!(http.bsc_ws.len());
    let mut report = json!({
        "version":3,"started_ms":started,"seconds":seconds,"nodes":nodes,
        "api_key":http.has_api(),
        "settings":{"sell_batch_ms":cfg.sell_batch_ms,"buy_batch_ms":cfg.buy_batch_ms,"buy_quiet_ms":cfg.buy_quiet(),
            "header_wait_ms":ANNOUNCED_RETRY_MS.iter().sum::<u64>()},
        "counts":{"logs":chain.logs,"blocks":ready.len(),"header_misses":misses,"header_late":late,
            "hash_mismatch":mismatched,"removed":chain.removed,"reconnects":chain.reconnects,"api_failures":api_failures,
            "header_pushed_first":pushed_first,"header_pushed_after":pushed_after,"header_https_first":https_first,
            "heads":chain.pushed.len()},
        "stages":{"push":stats(push),"header":stats(header),"header_https":stats(https),"ready":stats(ready),"later":stats(later),
            "decision":decision,"order":order,"commit":commit,"commit_soft":commit_soft,
            "api":api,"api_first":api_first,"api_status":api_status},
        "estimates":estimates,
    });
    let id = db::write(c, |c| {
        c.execute(
            "INSERT INTO latency_runs(started_ms,report) VALUES(?,?)",
            params![started, report.to_string()],
        )?;
        Ok(c.last_insert_rowid())
    })?;
    report["id"] = json!(id);
    Ok(report)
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
fn line(out: &mut String, s: &Value, label: &str) {
    let n = s["n"].as_u64().map_or("-".into(), |n| n.to_string());
    let _ = writeln!(
        out,
        "{:>7}{:>8}{:>8}{:>8}{:>8}  {label}",
        ms(&s["p50"]),
        ms(&s["p90"]),
        ms(&s["p99"]),
        ms(&s["max"]),
        n
    );
}
/// Column titles. Each Chinese character takes two columns in a terminal.
fn titles(out: &mut String, what: &str) {
    let _ = writeln!(
        out,
        "{:>7}{:>8}{:>8}{:>6}{:>6}  {what}",
        "P50", "P90", "P99", "最大", "样本"
    );
}

/// The report for a terminal. Numbers come first so the columns line up in any font.
pub fn text(r: &Value) -> String {
    let (n, s, e, k) = (&r["nodes"], &r["stages"], &r["estimates"], &r["counts"]);
    let batch = &r["settings"]["sell_batch_ms"];
    // Runs from before buys waited for the rest of a sweep have no such setting.
    let quiet = r["settings"]["buy_quiet_ms"].as_u64().filter(|q| *q > 0);
    let mut out = String::new();
    let _ = writeln!(
        out,
        "测速 {} 秒 · BSC HTTPS {} · BSC WSS {} · Predict 接口 {}",
        r["seconds"],
        n["rpc"].as_str().unwrap_or("-"),
        n["wss"].as_str().unwrap_or("-"),
        n["api"].as_str().unwrap_or("-")
    );
    let _ = writeln!(
        out,
        "收到 {} 条 Predict 成交日志，来自 {} 个区块。时间单位：毫秒\n",
        k["logs"], k["blocks"]
    );
    titles(&mut out, "各阶段");
    line(
        &mut out,
        &s["push"],
        "出块 → 收到推送，每个区块的第一条日志",
    );
    line(&mut out, &s["header"], "收到推送 → 区块头就绪");
    line(&mut out, &s["ready"], "出块 → 可以决策");
    line(&mut out, &s["later"], "出块 → 收到推送，同一区块的其余日志");
    line(&mut out, &s["decision"], "决策，本账本最近的实时决策");
    line(&mut out, &s["order"], "模拟下单：预留并记账");
    line(&mut out, &s["commit"], "落盘一次，数据目录所在磁盘");
    // Runs from before the decision stopped waiting for the disk have no such line.
    if !s["commit_soft"].is_null() {
        line(&mut out, &s["commit_soft"], "记账一次，不等磁盘确认");
    }
    line(&mut out, &s["api"], "Predict 接口往返");
    line(
        &mut out,
        &s["header_https"],
        "对照：收到推送 → HTTPS 节点答复区块头",
    );
    let _ = writeln!(out);
    titles(&mut out, "预估：出块 → 下单");
    let buy = match quiet {
        Some(quiet) => format!("模拟买入，含 {quiet} 毫秒静默等待"),
        None => "模拟买入".into(),
    };
    line(&mut out, &e["paper_buy"], &buy);
    line(
        &mut out,
        &e["paper_sell"],
        &format!("模拟卖出，含 {batch} 毫秒合并等待"),
    );
    line(&mut out, &e["live_sent"], "实盘：订单请求发出");
    line(&mut out, &e["live_ack"], "实盘：收到接口回复");
    let _ = writeln!(out);
    let mut notes = vec![];
    if let Some(quiet) = quiet {
        notes.push(format!(
            "主动买入收到后先等同一钱包的后续成交：{quiet} 毫秒内没有新的就决策，最多等 {} 毫秒。实盘两行也含这段等待。",
            r["settings"]["buy_batch_ms"]
        ));
        notes.push(format!(
            "买入的静默等待和卖出的 {batch} 毫秒合并等待都从收到推送时开始计，与等区块头同时进行。"
        ));
    } else {
        notes.push(format!(
            "卖出的 {batch} 毫秒合并等待从收到推送时开始计，与等区块头同时进行。"
        ));
    }
    if let Some(all) = n["wss_nodes"].as_u64().filter(|all| *all > 1) {
        notes.push(format!(
            "配置了 {all} 个 BSC WSS 节点，本次只测了第一个。常驻进程同时连着全部节点，每笔成交取最先推送的那个，实际收到推送只会和这里一样快或更快。"
        ));
    }
    if s["decision"].is_null() {
        notes.push("本账本还没有实时决策，决策和模拟下单按 0 计，平时只有几十微秒。".into());
    }
    if k["heads"].is_null() {
        // Runs from before pushed headers checked every header over HTTPS.
        notes.push(format!(
            "区块头第一次没查到 {} 次；等满 {} 毫秒仍未核对成功 {} 个区块，常驻进程遇到这种区块会断开重连，其中的成交来不及跟单；区块哈希不一致 {} 次；WebSocket 重连 {} 次。",
            k["header_misses"],
            r["settings"]["header_wait_ms"],
            k["header_late"],
            k["hash_mismatch"],
            k["reconnects"]
        ));
    } else {
        notes.push(format!(
            "区块头用 WSS 节点推送的：{} 个区块在第一条成交日志之前就推送到了，{} 个在之后由推送补上，{} 个由 HTTPS 节点先答。",
            k["header_pushed_first"], k["header_pushed_after"], k["header_https_first"]
        ));
        notes.push(format!(
            "推送和 HTTPS 等满 {} 毫秒都没拿到区块头的 {} 个，常驻进程遇到这种区块会断开重连，其中的成交来不及跟单；HTTPS 节点先答了另一个区块 {} 次，常驻进程遇到会停下等复核；WebSocket 重连 {} 次。",
            r["settings"]["header_wait_ms"],
            k["header_late"],
            k["hash_mismatch"],
            k["reconnects"]
        ));
    }
    let mut api = String::new();
    if let Some(first) = s["api_first"].as_f64() {
        let _ = write!(
            api,
            "首次连接 Predict 接口 {} 毫秒，含建立连接。",
            ms(&json!(first))
        );
    }
    if r["api_key"] != true {
        let _ = write!(
            api,
            "未配置 PREDICT_API_KEY，接口回复 HTTP {}，只测了网络往返。",
            s["api_status"]
        );
    }
    if k["api_failures"].as_u64().unwrap_or(0) > 0 {
        let _ = write!(api, "接口请求失败 {} 次。", k["api_failures"]);
    }
    if !api.is_empty() {
        notes.push(api);
    }
    notes.push("实盘两行用接口往返估算，测速不会真的下单。".into());
    notes.push(format!(
        "结果已保存为第 {} 次测速，网页控制台“测速”页可查看历史。",
        r["id"]
    ));
    for note in notes {
        let _ = writeln!(out, "{note}");
    }
    out
}
