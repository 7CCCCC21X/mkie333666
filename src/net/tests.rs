//! Loopback-only protocol tests. Every endpoint is bound to an ephemeral port on 127.0.0.1.
use super::*;
use crate::{
    config::{EXCHANGES, MULTICALL, USDT},
    monitor::Balances,
    net::chain::{ANNOUNCED_RETRY_MS, Head, Patience, recorded, request_recovery},
    net::http::Limited,
    protocol::{Direction, FILLED, TRANSFER, keccak, topic_address},
    replay::Simulation,
    units::{Amount, ONE, ZERO, beijing_day, hex_height},
};
use anyhow::Context;
use futures_util::SinkExt;
use serde_json::{Value, json};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    task::JoinHandle,
    time::timeout,
};
use url::Url;
use yawc::{Frame, Options, Role, WebSocket};

pub(super) struct Mock {
    pub(super) url: Url,
    task: JoinHandle<()>,
}
impl Drop for Mock {
    fn drop(&mut self) {
        self.task.abort()
    }
}
async fn request(s: &mut TcpStream) -> Result<(String, Value)> {
    let mut bytes = vec![];
    loop {
        let mut buf = [0u8; 4096];
        let n = s.read(&mut buf).await?;
        ensure!(n > 0, "socket closed");
        bytes.extend_from_slice(&buf[..n]);
        if let Some(end) = bytes.windows(4).position(|x| x == b"\r\n\r\n") {
            let headers = std::str::from_utf8(&bytes[..end])?;
            let len = headers
                .lines()
                .find_map(|x| x.strip_prefix("content-length: "))
                .unwrap_or("0")
                .parse::<usize>()?;
            if bytes.len() >= end + 4 + len {
                return Ok((
                    headers.to_owned(),
                    if len == 0 {
                        Value::Null
                    } else {
                        serde_json::from_slice(&bytes[end + 4..end + 4 + len])?
                    },
                ));
            }
        }
    }
}
impl Mock {
    pub(super) async fn start(
        f: impl Fn(&str, &Value) -> (u16, Value) + Send + Sync + 'static,
    ) -> Result<Self> {
        Self::start_with_headers(move |line, body| {
            let (code, body) = f(line, body);
            (code, body, "")
        })
        .await
    }
    /// Like `start`. The answer also gives extra header lines, each ending in CRLF.
    pub(super) async fn start_with_headers(
        f: impl Fn(&str, &Value) -> (u16, Value, &'static str) + Send + Sync + 'static,
    ) -> Result<Self> {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await?;
        let url = Url::parse(&format!("http://{}/", listener.local_addr()?))?;
        let task = tokio::spawn(async move {
            while let Ok((mut s, _)) = listener.accept().await {
                if let Ok((h, b)) = request(&mut s).await {
                    let (code, body, extra) = f(h.lines().next().unwrap_or_default(), &b);
                    let body = body.to_string();
                    let _=s.write_all(format!("HTTP/1.1 {code} test\r\nContent-Length: {}\r\nContent-Type: application/json\r\n{extra}Connection: close\r\n\r\n{body}",body.len()).as_bytes()).await;
                }
            }
        });
        Ok(Self { url, task })
    }
}
pub(super) async fn local_ws() -> Result<(TcpListener, Url)> {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await?;
    let url = Url::parse(&format!("ws://{}/ws", listener.local_addr()?))?;
    Ok((listener, url))
}
pub(super) async fn upgrade(
    listener: &TcpListener,
    compressed: bool,
) -> Result<WebSocket<TcpStream>> {
    Ok(upgrade_seen(listener, compressed).await?.0)
}
/// Like `upgrade`, and also gives the client's handshake headers, names in lower case.
pub(super) async fn upgrade_seen(
    listener: &TcpListener,
    compressed: bool,
) -> Result<(WebSocket<TcpStream>, String)> {
    let (mut s, _) = listener.accept().await?;
    let (h, _) = request(&mut s).await?;
    let key = h
        .lines()
        .find_map(|l| l.strip_prefix("sec-websocket-key: "))
        .context("握手缺少 key")?;
    assert!(h.contains("permessage-deflate"));
    let extension = compressed
        .then_some("permessage-deflate; client_no_context_takeover; server_no_context_takeover");
    let options = Options::default()
        .with_balanced_compression()
        .with_compression_threshold(0);
    let ext = extension
        .map(|v| format!("Sec-WebSocket-Extensions: {v}\r\n"))
        .unwrap_or_default();
    s.write_all(format!("HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Accept: {}\r\n{ext}\r\n",socket::accept(key)).as_bytes()).await?;
    let ws = WebSocket::from_stream_with_extensions(s, Role::Server, extension, options)?;
    Ok((ws, h))
}
pub(super) fn settings() -> Result<(Config, Watchlist)> {
    Ok((
        Config::load("config.json")?,
        Watchlist::load("watchlist.json")?,
    ))
}
pub(super) fn market() -> Result<Market> {
    let mut m = read_json::<Simulation>("simulation.json")?.market(Path::new("fixtures"))?;
    m.id = "77".into();
    m.start = now() - 60_000;
    m.end = m.start + 300000;
    m.valid_until = m.end;
    Ok(m)
}
pub(super) fn amount(v: &str) -> Amount {
    v.parse().unwrap()
}
/// A header as BSC serves it since BEP-520, with the milliseconds of `t` in mixHash.
pub(super) fn block(n: u64, t: i64) -> Value {
    json!({"number":format!("0x{n:x}"),"hash":keccak(n.to_string()),"timestamp":format!("0x{:x}",t/1000),
        "mixHash":format!("0x{:064x}",t%1000)})
}
pub(super) fn rpc(v: Value) -> (u16, Value) {
    (200, json!({"jsonrpc":"2.0","id":1,"result":v}))
}
fn transfer_log(n: u64, index: u64, from: &str, to: &str) -> Value {
    json!({"blockNumber":format!("0x{n:x}"),"blockHash":keccak(n.to_string()),"logIndex":format!("0x{index:x}"),
        "transactionHash":keccak(format!("tx{index}")),"address":USDT,"topics":[*TRANSFER,topic_address(from),topic_address(to)],
        "data":format!("0x{:064x}",amount("1200").0)})
}
fn filter_logs(query: &Value, rows: &[Value]) -> Value {
    let from = hex_height(query["fromBlock"].as_str().unwrap()).unwrap();
    let to = hex_height(query["toBlock"].as_str().unwrap()).unwrap();
    let out = rows
        .iter()
        .filter(|r| {
            let n = hex_height(r["blockNumber"].as_str().unwrap()).unwrap();
            n >= from
                && n <= to
                && query["topics"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .enumerate()
                    .all(|(i, x)| {
                        x.is_null()
                            || x == &r["topics"][i]
                            || x.as_array()
                                .is_some_and(|set| set.contains(&r["topics"][i]))
                    })
        })
        .collect::<Vec<_>>();
    json!(out)
}
#[tokio::test]
async fn confirmed_range_finds_forwarded_funds_retries_404_and_reports_transient_crossing()
-> Result<()> {
    let (cfg, w) = settings()?;
    let root = w.funding_and_relay[0].clone();
    let known = w.accounts[0].address.clone();
    let relay = format!("0x{:040x}", 51);
    let candidate = format!("0x{:040x}", 52);
    let rows = vec![
        transfer_log(11, 1, &root, &relay),
        transfer_log(11, 2, &relay, &candidate),
        transfer_log(12, 3, &root, &known),
        transfer_log(13, 4, &known, &root),
    ];
    let n = Arc::new(AtomicU64::new(13));
    let height = n.clone();
    let exists = Arc::new(AtomicBool::new(false));
    let online = exists.clone();
    let changed = Arc::new(AtomicBool::new(false));
    let reorg = changed.clone();
    let a = candidate.clone();
    // Recent blocks: candidates are only checked for a week after their funding.
    let base = now() - 600_000;
    let mock = Mock::start(move |path, v| {
        if path.contains("/v1/account/") {
            return if path.contains(&a) && online.load(SeqCst) {
                (
                    200,
                    json!({"data":{"address":a,"username":"new","signer":root}}),
                )
            } else {
                (404, Value::Null)
            };
        }
        let p = &v["params"];
        match v["method"].as_str().unwrap() {
            "eth_blockNumber" => rpc(json!(format!("0x{:x}", height.load(SeqCst)))),
            "eth_getBlockByNumber" => {
                let num = hex_height(p[0].as_str().unwrap()).unwrap();
                let mut header = block(num, base + 1000 * num as i64);
                if reorg.load(SeqCst) {
                    header["hash"] = json!(keccak("replacement"))
                }
                rpc(header)
            }
            "eth_getLogs" => rpc(filter_logs(&p[0], &rows)),
            "eth_call" => {
                let data = p[0]["data"].as_str().unwrap();
                let cash = if data.ends_with(&root[2..]) {
                    "10000"
                } else if data.ends_with(&a[2..]) {
                    "1200"
                } else {
                    "0"
                };
                rpc(json!(format!("0x{:064x}", amount(cash).0)))
            }
            "eth_getCode" => rpc(json!("0x")),
            _ => panic!("unexpected RPC method"),
        }
    })
    .await?;
    let tmp = tempfile::tempdir()?;
    let path = tmp.path().join("test.sqlite");
    let net = Network::new(
        &path,
        cfg,
        w.clone(),
        ReadClients::local(mock.url.clone(), local_ws().await?.1)?,
        vec![],
    )?;
    let c = db::open(&path)?;
    assert!(!net.sync_once(10).await?);
    assert_eq!(Graph::load(&c, &w)?.balances.len(), 56);
    // A brief gap fits in one call. A transient crossing must still be reported.
    n.store(16, SeqCst);
    assert!(!net.sync_once(10).await?);
    assert_eq!(db::get::<Head>(&c, "head")?.unwrap().height, 13);
    let g = Graph::load(&c, &w)?;
    assert_eq!(g.candidates[&candidate].path.len(), 2);
    assert_eq!(g.balances[&known], amount("0"));
    let body: String = c.query_row(
        "SELECT body FROM alerts WHERE kind='余额超线'",
        [],
        |r| r.get(0),
    )?;
    assert!(body.contains("断线补报") && body.contains("0 U"));
    net.review_once().await?;
    let mut g = Graph::load(&c, &w)?;
    assert_eq!(g.candidates[&candidate].attempts, 1);
    g.candidates.get_mut(&candidate).unwrap().next_ms = 0;
    let fresh = g.candidates[&candidate].clone();
    // Still no Predict account a week after its funding: dropped, with an audit entry.
    let funding = g.candidates.get_mut(&candidate).unwrap().path.last_mut();
    funding.unwrap().time -= crate::monitor::CANDIDATE_TTL_MS;
    g.save(&c)?;
    net.review_once().await?;
    let mut g = Graph::load(&c, &w)?;
    assert!(!g.candidates.contains_key(&candidate));
    let audit: String = c.query_row("SELECT data FROM audit WHERE kind='expired'", [], |r| {
        r.get(0)
    })?;
    assert!(audit.contains(&candidate));
    // Funded again, it is a candidate again.
    g.candidates.insert(candidate.clone(), fresh);
    g.save(&c)?;
    // With automatic following on, the account the review confirms is followed at once.
    let (cfg, _) = settings()?;
    crate::follow::adopt(
        &c,
        &cfg,
        &w,
        &crate::follow::configured(&cfg, &w, false),
        now(),
    )?;
    crate::follow::set_auto(&c, true, now())?;
    assert_eq!(crate::follow::has(&c, &candidate)?, Some(false));
    exists.store(true, SeqCst);
    net.review_once().await?;
    let g = Graph::load(&c, &w)?;
    assert_eq!(g.accounts[&candidate].name, "new");
    assert!(!g.accounts[&candidate].paper_signal);
    assert_eq!(g.balances[&candidate], amount("1200"));
    assert_eq!(crate::follow::has(&c, &candidate)?, Some(true));
    // Tracked live from the next WebSocket refresh.
    assert!(net.cache.read().await.targets.contains(&candidate));
    let found: String = c.query_row(
        "SELECT body FROM alerts WHERE kind='新关联账号'",
        [],
        |r| r.get(0),
    )?;
    assert!(
        found.contains("模拟跟单") && found.contains("自动加入跟单"),
        "{found}"
    );
    assert!(!net.sync_once(10).await?);
    assert!(!net.sync_once(10).await?);
    // The crossing, the new account and turning automatic following on.
    assert_eq!(db::notifications(&c)?["queued"], 3);
    // A wait of an account of its own holds from the next round on, whether or not that
    // round finds a new block, and is over in the same way.
    for own in [Some(10), None] {
        let rule = own.map(|ms| crate::risk::WalletRule {
            buy_quiet_ms: Some(ms),
            ..Default::default()
        });
        crate::risk::set_wallet_rule(&c, &known, rule, now())?;
        assert_ne!(net.cache.read().await.waits.get(&known).copied(), own);
        assert!(!net.sync_once(10).await?);
        assert_eq!(net.cache.read().await.waits.get(&known).copied(), own);
    }
    // The checkpoint's block is another one now: nothing is read, and the scan says why.
    changed.store(true, SeqCst);
    let e = net.sync_once(10).await.unwrap_err().to_string();
    assert_eq!(e, "记录到的区块 13 已不在链上");
    assert!(!db::flag(&c, "reorg")? && !db::flag(&c, "emergency")? && !db::flag(&c, "pause")?);
    Ok(())
}
#[tokio::test]
async fn a_balance_too_low_for_a_transfer_never_holds_the_confirmed_scan() -> Result<()> {
    let (cfg, w) = settings()?;
    let root = w.funding_and_relay[0].clone();
    let (known, short) = (w.accounts[0].address.clone(), w.accounts[1].address.clone());
    let dropped = format!("0x{:040x}", 77);
    let rows = vec![
        transfer_log(11, 1, &dropped, &known),
        transfer_log(12, 2, &short, &root),
    ];
    let height = Arc::new(AtomicU64::new(13));
    let tip = height.clone();
    let base = now() - 600_000;
    let mock = Mock::start(move |_, v| {
        let p = &v["params"];
        match v["method"].as_str().unwrap() {
            "eth_blockNumber" => rpc(json!(format!("0x{:x}", tip.load(SeqCst)))),
            "eth_getBlockByNumber" => {
                let num = hex_height(p[0].as_str().unwrap()).unwrap();
                rpc(block(num, base + 1000 * num as i64))
            }
            "eth_getLogs" => rpc(filter_logs(&p[0], &rows)),
            "eth_call" => rpc(json!(format!("0x{:064x}", amount("7").0))),
            "eth_getCode" => rpc(json!("0x")),
            _ => panic!("unexpected RPC method"),
        }
    })
    .await?;
    let tmp = tempfile::tempdir()?;
    let path = tmp.path().join("test.sqlite");
    let clients = ReadClients::local(mock.url.clone(), local_ws().await?.1)?;
    let net = Network::new(&path, cfg, w.clone(), clients, vec![])?;
    let c = db::open(&path)?;
    assert!(!net.sync_once(10).await?);
    // What a version that kept a dropped candidate's balance left in the ledger.
    let mut g = Graph::load(&c, &w)?;
    g.balances.insert(dropped.clone(), amount("100"));
    g.save(&c)?;
    // Both senders pay out 1200 U, more than the ledger has for them.
    height.store(15, SeqCst);
    assert!(!net.sync_once(10).await?);
    assert_eq!(db::get::<Head>(&c, "head")?.unwrap().height, 12);
    let g = Graph::load(&c, &w)?;
    assert_eq!(g.balances[&known], amount("1207"));
    assert!(!g.balances.contains_key(&dropped) && !g.balances.contains_key(&short));
    // The next round reads them again instead of waiting for the hundredth block.
    height.store(16, SeqCst);
    assert!(!net.sync_once(10).await?);
    let g = Graph::load(&c, &w)?;
    assert_eq!(g.balances[&short], amount("7"));
    assert_eq!(g.last_snapshot, Some(13));
    Ok(())
}
fn patience(refused: u64, replaced: u64) -> Patience {
    let [refused, replaced] = [refused, replaced].map(Duration::from_secs);
    Patience {
        refused,
        replaced,
        stalled: Duration::from_secs(60),
    }
}
/// A node at block `tip` that serves headers of any age, state of the newest 128 blocks and
/// logs of the newest `logs_kept`, as the public nodes do.
async fn pruned_node(
    tip: Arc<AtomicU64>,
    logs_kept: u64,
    base: i64,
    rows: Vec<Value>,
) -> Result<Mock> {
    Mock::start(move |_, v| {
        let p = &v["params"];
        let tip = tip.load(SeqCst);
        let at = |v: &Value| hex_height(v.as_str().unwrap()).unwrap();
        let error = |why: &str| (200, json!({"jsonrpc":"2.0","id":1,"error":{"message":why}}));
        match v["method"].as_str().unwrap() {
            "eth_blockNumber" => rpc(json!(format!("0x{tip:x}"))),
            "eth_getBlockByNumber" => rpc(block(at(&p[0]), base + 450 * at(&p[0]) as i64)),
            "eth_call" | "eth_getCode" if at(&p[1]) + 128 < tip => error("missing trie node"),
            "eth_call" => rpc(json!(format!("0x{:064x}", amount("5000").0))),
            "eth_getCode" => rpc(json!("0x")),
            "eth_getLogs" if at(&p[0]["fromBlock"]) + logs_kept < tip => error("archive"),
            "eth_getLogs" => rpc(filter_logs(&p[0], &rows)),
            _ => panic!("unexpected RPC method"),
        }
    })
    .await
}
/// A ledger whose scan stopped at `height`, with every balance read there.
async fn stopped_at(
    net: &Network,
    c: &rusqlite::Connection,
    w: &Watchlist,
    height: u64,
) -> Result<()> {
    assert!(!net.sync_once(10).await?);
    assert_eq!(db::get::<Head>(c, "head")?.unwrap().height, height);
    let g = Graph::load(c, w)?;
    assert_eq!((g.balances.len(), g.last_snapshot), (56, Some(height)));
    Ok(())
}
/// A trade event this version cannot read pauses opening. The pause is told each time, also
/// when the same thing has happened before.
#[tokio::test]
async fn every_pause_over_an_unknown_trade_event_is_told() -> Result<()> {
    let (mut cfg, w) = settings()?;
    cfg.max_block_range = 100;
    let account = w.accounts[0].address.clone();
    // One word more than the event has now.
    let odd = |n: u64| {
        json!({"blockNumber":format!("0x{n:x}"),"blockHash":keccak(n.to_string()),"logIndex":"0x1",
            "transactionHash":keccak(format!("odd{n}")),"address":EXCHANGES[0],
            "topics":[*FILLED,keccak(format!("order{n}")),topic_address(&account),topic_address(EXCHANGES[0])],
            "data":format!("0x{}", "0".repeat(64 * 6))})
    };
    let rows = [1_050, 1_150, 1_250].map(odd).to_vec();
    let tip = Arc::new(AtomicU64::new(1_003));
    let mock = pruned_node(tip.clone(), 100_000, now() - 3_600_000, rows).await?;
    let tmp = tempfile::tempdir()?;
    let path = tmp.path().join("test.sqlite");
    let clients = ReadClients::local(mock.url.clone(), local_ws().await?.1)?;
    let net = Network::new(&path, cfg, w.clone(), clients, vec![])?;
    let c = db::open(&path)?;
    stopped_at(&net, &c, &w, 1_000).await?;
    let told = "SELECT count(*) FROM alerts WHERE kind='暂停新开仓' AND body LIKE '%未知成交事件%'";
    for (tip_at, resume, n) in [(1_103, false, 1), (1_203, true, 2), (1_303, false, 2)] {
        if resume {
            db::control(&c, db::Control::Resume)?;
        }
        tip.store(tip_at, SeqCst);
        assert!(!net.sync_once(100).await?);
        assert_eq!(db::get::<Head>(&c, "head")?.unwrap().height, tip_at - 3);
        assert!(db::flag(&c, "pause")?);
        assert_eq!(
            c.query_row(told, [], |r| r.get::<_, i64>(0))?,
            n,
            "{tip_at}"
        );
    }
    Ok(())
}
#[tokio::test]
async fn a_long_catch_up_never_asks_for_state_the_nodes_no_longer_have() -> Result<()> {
    let (mut cfg, w) = settings()?;
    cfg.max_block_range = 100;
    let root = w.funding_and_relay[0].clone();
    let known = w.accounts[0].address.clone();
    let relay = format!("0x{:040x}", 51);
    // The forwarding address makes the scan ask whether it is a contract.
    let rows = vec![
        transfer_log(1_100, 1, &root, &relay),
        transfer_log(1_100, 2, &relay, &known),
    ];
    let tip = Arc::new(AtomicU64::new(1_003));
    let mock = pruned_node(tip.clone(), 100_000, now() - 3_600_000, rows).await?;
    let tmp = tempfile::tempdir()?;
    let path = tmp.path().join("test.sqlite");
    let clients = ReadClients::local(mock.url.clone(), local_ws().await?.1)?;
    let net = Network::new(&path, cfg, w.clone(), clients, vec![])?;
    let c = db::open(&path)?;
    stopped_at(&net, &c, &w, 1_000).await?;
    tip.store(2_003, SeqCst);
    for height in (1_100..2_000).step_by(100) {
        assert!(net.sync_once(100).await?, "more blocks after {height}");
        assert_eq!(db::get::<Head>(&c, "head")?.unwrap().height, height);
    }
    // No audit on the way: the balances are those of the start and the transfers since.
    let g = Graph::load(&c, &w)?;
    assert_eq!(g.last_snapshot, Some(1_000));
    assert_eq!(g.balances[&known], amount("6200"));
    assert!(g.candidates.contains_key(&relay));
    // Caught up, the audit follows.
    assert!(!net.sync_once(100).await?);
    let g = Graph::load(&c, &w)?;
    assert_eq!(g.last_snapshot, Some(2_000));
    assert_eq!(g.balances[&known], amount("5000"));
    assert_eq!(g.balances[&relay], amount("5000"));
    Ok(())
}
#[tokio::test]
async fn blocks_no_node_serves_any_more_are_left_out_and_the_scan_goes_on() -> Result<()> {
    let (cfg, w) = settings()?;
    let known = w.accounts[0].address.clone();
    let tip = Arc::new(AtomicU64::new(1_003));
    let base = now() - 20_003 * 450;
    let mock = pruned_node(tip.clone(), 10_000, base, vec![]).await?;
    let tmp = tempfile::tempdir()?;
    let path = tmp.path().join("test.sqlite");
    let clients = ReadClients::local(mock.url.clone(), local_ws().await?.1)?;
    let net = Network::new(&path, cfg, w.clone(), clients, vec![])?;
    let c = db::open(&path)?;
    stopped_at(&net, &c, &w, 1_000).await?;
    let mut g = Graph::load(&c, &w)?;
    g.save(&c)?;
    c.execute(
        "INSERT INTO provisional VALUES('early',1001,'0x01'),('late',20001,'0x02')",
        [],
    )?;
    // A block that is still served, or one too close to call, is no reason to give up on.
    for height in [1_200, 11_000] {
        tip.store(height, SeqCst);
        assert_eq!(net.next_block_refused().await, Some(false), "{height}");
    }
    tip.store(20_003, SeqCst);
    assert_eq!(net.next_block_refused().await, Some(true));
    // Not before the nodes have refused for as long as it takes.
    let patient = net.scan_loop(patience(60, 60));
    assert!(timeout(Duration::from_secs(1), patient).await.is_err());
    assert_eq!(db::get::<Head>(&c, "head")?.unwrap().height, 1_000);
    assert_eq!(db::get::<bool>(&c, "health:BSC RPC")?, Some(false));
    let scan = net.scan_loop(patience(0, 60));
    assert!(timeout(Duration::from_secs(2), scan).await.is_err());
    let at = |n: i64| (base + 450 * n) / 1000 * 1000;
    assert_eq!(db::get::<Head>(&c, "head")?.unwrap().height, 20_000);
    assert_eq!(db::get::<bool>(&c, "health:BSC RPC")?, Some(true));
    {
        let cache = net.cache.read().await;
        assert_eq!(
            (cache.checkpoint, cache.recorded_since),
            (20_000, at(20_000))
        );
    }
    // Every balance is read again, and nothing that relied on the blocks left out remains.
    g = Graph::load(&c, &w)?;
    assert_eq!((g.balances.len(), g.last_snapshot), (56, Some(20_000)));
    let waiting: Vec<String> = c
        .prepare("SELECT id FROM provisional")?
        .query_map([], |r| r.get(0))?
        .collect::<rusqlite::Result<_>>()?;
    assert_eq!(waiting, ["late"]);
    let since = db::get::<i64>(&c, &format!("{}{known}", crate::monitor::TRACKED))?;
    assert_eq!(since, Some(at(20_000)));
    let alert: String = c.query_row(
        "SELECT body FROM alerts WHERE kind='链上记录'",
        [],
        |r| r.get(0),
    )?;
    assert!(alert.contains("1001 到 20000"), "{alert}");
    // A round is complete before the gap and after it, never across it.
    db::put(
        &c,
        "head",
        &json!({"height":30_000,"hash":"0x","time":at(30_000)}),
    )?;
    for (start, end, complete) in [
        (900, 950, false),
        (1_010, 1_020, false),
        (19_990, 20_010, false),
        (20_000, 20_600, false),
        (20_010, 20_600, true),
        (29_990, 30_010, false),
    ] {
        assert_eq!(recorded(&c, at(start), at(end))?, complete, "{start}");
    }
    db::put(&c, "first_snapshot", &at(100))?;
    assert!(recorded(&c, at(900), at(950))?);
    assert!(!recorded(&c, at(990), at(1_010))?);
    // The next start reads the same.
    let clients = ReadClients::local(mock.url.clone(), local_ws().await?.1)?;
    let again = Network::new(&path, settings()?.0, w, clients, vec![])?;
    assert_eq!(again.cache.read().await.recorded_since, at(20_000));
    Ok(())
}
/// Blocks are left out only if the nodes no longer serve them. A node that fails once, or
/// that is asked too often, looked like one that serves the newest block and not the old
/// one, because the second question waited for the limit to end.
#[tokio::test]
async fn an_error_that_passes_does_not_say_that_blocks_are_no_longer_served() -> Result<()> {
    const FAILS: (u16, Value, &str) = (500, Value::Null, "");
    let tip = Arc::new(AtomicU64::new(1_003));
    // What the node answers to requests for logs, in turn. It gives them after that.
    let turns = Arc::new(Mutex::new(VecDeque::new()));
    let (next, asked) = (turns.clone(), Arc::new(Mutex::new(vec![])));
    let blocks = asked.clone();
    let mock = log_node(tip.clone(), now() - 3_600_000, move |from, to, _| {
        blocks.lock().unwrap().push((from, to));
        next.lock().unwrap().pop_front().unwrap_or_else(no_logs)
    })
    .await?;
    let (cfg, w) = settings()?;
    let tmp = tempfile::tempdir()?;
    let path = tmp.path().join("test.sqlite");
    let clients = ReadClients::local(mock.url.clone(), local_ws().await?.1)?;
    let net = Network::new(&path, cfg, w.clone(), clients, vec![])?;
    stopped_at(&net, &db::open(&path)?, &w, 1_000).await?;
    tip.store(5_003, SeqCst);
    let old = || logs_refused(-32602);
    let (one, new) = ((1_001, 1_001), (5_000, 5_000));
    for (answers, refused, order) in [
        (vec![], Some(false), vec![one]),
        (
            vec![old(), no_logs(), old()],
            Some(true),
            vec![one, new, one],
        ),
        // The node fails, or refuses, only once.
        (vec![FAILS], Some(false), vec![one, new, one]),
        (vec![TOO_OFTEN], Some(false), vec![one, new, one]),
        // It is asked too often each time it is asked for the old block.
        (
            vec![TOO_OFTEN, no_logs(), TOO_OFTEN],
            None,
            vec![one, new, one],
        ),
        // It serves nothing at all.
        (vec![old(), old()], None, vec![one, new]),
    ] {
        let case = format!("{answers:?}");
        turns.lock().unwrap().extend(answers);
        assert_eq!(net.next_block_refused().await, refused, "{case}");
        let asked = std::mem::take(&mut *asked.lock().unwrap());
        assert_eq!(asked, order, "{case}");
        assert!(turns.lock().unwrap().is_empty(), "{case}");
    }
    Ok(())
}
/// What is asked to find that out waits for its turn, like the scan it is asked for.
#[tokio::test]
async fn the_questions_about_old_blocks_go_out_one_after_the_other() -> Result<()> {
    let came = Arc::new(Mutex::new(vec![]));
    let (times, limited) = (came.clone(), AtomicBool::new(true));
    let (tip, base) = (AtomicU64::new(5_003), now() - 3_600_000);
    let mock = Mock::start_with_headers(move |_, v| {
        // Before it gives logs, it is asked for the last block of them at once.
        if v["method"] != "eth_getBlockByNumber" {
            times.lock().unwrap().push(std::time::Instant::now());
        }
        if limited.swap(false, SeqCst) {
            return TOO_OFTEN;
        }
        if v["method"] == "eth_getLogs" {
            return match asked_range(v) {
                (1_001, _) => logs_refused(-32602),
                _ => no_logs(),
            };
        }
        let (code, body) = plain_read(&tip, base, v);
        (code, body, "")
    })
    .await?;
    let (cfg, w) = settings()?;
    let tmp = tempfile::tempdir()?;
    let path = tmp.path().join("test.sqlite");
    let clients = ReadClients::local(mock.url.clone(), local_ws().await?.1)?;
    let net = Network::new(&path, cfg, w.clone(), clients, vec![])?;
    let head = Head {
        height: 1_000,
        hash: keccak("1000"),
        time: base,
    };
    db::put(&db::open(&path)?, "head", &head)?;
    assert!(net.later.tip().await.is_err());
    assert_eq!(net.later.tip().await?, 5_003);
    assert_eq!(net.next_block_refused().await, Some(true));
    let came = came.lock().unwrap();
    // The one refused and the one that waited for that, then the newest block, and logs three
    // times.
    assert_eq!(came.len(), 6);
    for pair in came[1..].windows(2) {
        let apart = pair[1].duration_since(pair[0]);
        assert!(apart >= Duration::from_millis(150), "{apart:?}");
    }
    Ok(())
}
/// Runs the scan until it has either stopped everything over a reorganisation or read on
/// from block `from`. Returns which of the two, and the block the record has reached.
async fn settled(
    net: &Network,
    c: &rusqlite::Connection,
    patience: Patience,
    from: u64,
) -> Result<(bool, u64)> {
    let outcome = async {
        loop {
            let height = db::get::<Head>(c, "head")?.unwrap().height;
            let stopped = db::flag(c, "reorg")?;
            if stopped || height > from {
                return anyhow::Ok((stopped, height));
            }
            sleep(Duration::from_millis(20)).await;
        }
    };
    tokio::select! {
        ended = net.scan_loop(patience) => Err(ended.err().context("the scan ended")?),
        outcome = timeout(Duration::from_secs(60), outcome) => outcome?,
    }
}
/// How the round goes that comes between two that find the checkpoint's block replaced.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Between {
    /// It fails before it looks at the block: the node is behind the ledger.
    Blind,
    /// It finds the block on the node, and fails on the logs after it.
    Fails,
    /// It finds the block on the node, and there is nothing new to read.
    Passes,
}
/// A node for a ledger at block 1000. `step` says how far the scan has got, and every step
/// ends with the request that shows it, so that no round depends on how long another took:
/// 0 the ledger's own chain, for the baseline. 1 and 2, the first round: another block 1000.
/// 3, the round `between`, if it finds the block. 4 and 5, the third round: another block
/// 1000 again. 6: the ledger's own chain from then on. 7, only in a round `between` that is
/// blind: the node is asked for its newest block once more, with the others there may be,
/// and is behind the ledger still.
async fn replaced_twice(step: Arc<AtomicU64>, base: i64, between: Between) -> Result<Mock> {
    Mock::start(move |_, v| {
        let p = &v["params"];
        let at = step.load(SeqCst);
        match v["method"].as_str().unwrap() {
            "eth_blockNumber" => {
                let (next, tip) = match (at, between) {
                    (0, _) => (0, 1_003),
                    (2, Between::Blind) => (7, 1_001),
                    (7, _) => (4, 1_001),
                    (2, Between::Fails) => (3, 1_010),
                    (2, Between::Passes) => (3, 1_003),
                    (5, _) => (6, 1_010),
                    _ => (at, 1_010),
                };
                step.store(next, SeqCst);
                rpc(json!(format!("0x{tip:x}")))
            }
            "eth_getBlockByNumber" => {
                let n = hex_height(p[0].as_str().unwrap()).unwrap();
                let mut header = block(n, base + 450 * n as i64);
                if [1, 2, 4, 5].contains(&at) && n >= 990 {
                    header["hash"] = json!(keccak(format!("fork-{n}")));
                }
                if n == 1_000 {
                    match (at, between) {
                        (1, _) => step.store(2, SeqCst),
                        (3, Between::Passes) => step.store(4, SeqCst),
                        (4, _) => step.store(5, SeqCst),
                        _ => {}
                    }
                }
                rpc(header)
            }
            "eth_call" => rpc(json!(format!("0x{:064x}", amount("5000").0))),
            "eth_getLogs" if at == 3 => {
                step.store(4, SeqCst);
                (
                    200,
                    json!({"jsonrpc":"2.0","id":1,"error":{"message":"busy"}}),
                )
            }
            "eth_getLogs" => rpc(json!([])),
            method => panic!("unexpected read {method}"),
        }
    })
    .await
}
/// Whether everything was stopped when the checkpoint's block was found replaced a second
/// time, more than the second of patience after the first, with a round `between`.
async fn stopped_the_second_time(between: Between) -> Result<bool> {
    let (cfg, w) = settings()?;
    let step = Arc::new(AtomicU64::new(0));
    let mock = replaced_twice(step.clone(), now() - 1_003 * 450, between).await?;
    let tmp = tempfile::tempdir()?;
    let path = tmp.path().join("test.sqlite");
    let clients = ReadClients::local(mock.url.clone(), local_ws().await?.1)?;
    let net = Network::new(&path, cfg, w.clone(), clients, vec![])?;
    let c = db::open(&path)?;
    stopped_at(&net, &c, &w, 1_000).await?;
    step.store(1, SeqCst);
    let (stopped, height) = settled(&net, &c, patience(60, 1), 1_000).await?;
    assert_eq!(stopped, height == 1_000, "{between:?}");
    Ok(stopped)
}
/// The wait before a reorganisation stop runs from the first round that finds the
/// checkpoint's block on no node. A round that fails before it has looked says nothing
/// against that, and the wait goes on: with two public nodes such rounds are common, and
/// each of them used to start the wait over, so that the stop could fail to come at all. A
/// round that finds the block on a node again does start it over, whether it then goes
/// through or fails on something else.
#[tokio::test]
async fn the_wait_for_a_replaced_checkpoint_starts_over_only_when_a_node_has_it_again() -> Result<()>
{
    let (blind, fails, passes) = tokio::try_join!(
        stopped_the_second_time(Between::Blind),
        stopped_the_second_time(Between::Fails),
        stopped_the_second_time(Between::Passes),
    )?;
    assert_eq!((blind, fails, passes), (true, false, false));
    Ok(())
}
/// How the round goes that comes between two that find the blocks after the checkpoint
/// refused.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Meanwhile {
    /// The node does not say what its newest block is.
    Silent,
    /// The node shows another block in the checkpoint's place.
    Replaced,
    /// The node gives the logs of the next block, and the round fails over something else.
    Given,
    /// The node serves every block, and the round goes through.
    Served,
}
/// Whether the scan left blocks out when it found those after block 1000 refused a second
/// time, more than the 300 ms of patience after the first, with a round `between`.
async fn left_out_the_second_time(between: Meanwhile) -> Result<bool> {
    let (cfg, w) = settings()?;
    let tip = Arc::new(AtomicU64::new(1_003));
    let (height, base) = (tip.clone(), now() - 20_003 * 450);
    // 1 and 3: logs older than the newest 10,000 blocks are refused. The round ends when the
    // scan has seen that those of the newest block are not, and has asked for the old ones
    // once more. 2, the round between: it ends with the second question for the newest
    // block, which is the first of the round after it, or the scan's own when it looks at
    // what was refused. When it is given that, it ends there. 4, as 0: every block is served.
    let step = Arc::new(AtomicU64::new(0));
    let (script, asked) = (step.clone(), AtomicU64::new(0));
    let newest = AtomicBool::new(false);
    let mock = Mock::start(move |_, v| {
        let p = &v["params"];
        let tip = height.load(SeqCst);
        let at = script.load(SeqCst);
        let number = |v: &Value| hex_height(v.as_str().unwrap()).unwrap();
        let error = |why: &str| (200, json!({"jsonrpc":"2.0","id":1,"error":{"message":why}}));
        match v["method"].as_str().unwrap() {
            "eth_blockNumber" => {
                let given = between == Meanwhile::Given;
                if at == 2 && !given && asked.fetch_add(1, SeqCst) == 1 {
                    script.store(3, SeqCst);
                }
                if at == 2 && between == Meanwhile::Silent {
                    return error("busy");
                }
                rpc(json!(format!("0x{tip:x}")))
            }
            "eth_getBlockByNumber" => {
                let n = number(&p[0]);
                let mut header = block(n, base + 450 * n as i64);
                if at == 2 && between == Meanwhile::Replaced && n >= 990 {
                    header["hash"] = json!(keccak(format!("fork-{n}")));
                }
                rpc(header)
            }
            "eth_call" => rpc(json!(format!("0x{:064x}", amount("5000").0))),
            "eth_getLogs" if [1, 3].contains(&at) => {
                if number(&p[0]["fromBlock"]) + 10_000 < tip {
                    if newest.swap(false, SeqCst) {
                        script.store(at + 1, SeqCst);
                    }
                    return error("archive");
                }
                newest.store(true, SeqCst);
                rpc(json!([]))
            }
            "eth_getLogs" if at == 2 && between == Meanwhile::Given => {
                // A round asks for several blocks.
                if p[0]["fromBlock"] != p[0]["toBlock"] {
                    return error("busy");
                }
                script.store(3, SeqCst);
                rpc(json!([]))
            }
            "eth_getLogs" => rpc(json!([])),
            method => panic!("unexpected read {method}"),
        }
    })
    .await?;
    let tmp = tempfile::tempdir()?;
    let path = tmp.path().join("test.sqlite");
    let clients = ReadClients::local(mock.url.clone(), local_ws().await?.1)?;
    let net = Network::new(&path, cfg, w.clone(), clients, vec![])?;
    let c = db::open(&path)?;
    stopped_at(&net, &c, &w, 1_000).await?;
    tip.store(20_003, SeqCst);
    step.store(1, SeqCst);
    let patience = Patience {
        refused: Duration::from_millis(300),
        replaced: Duration::from_secs(60),
        stalled: Duration::from_secs(60),
    };
    // The round that goes through reads half the usual range, after one failure: to 1006.
    let (stopped, height) = settled(&net, &c, patience, 1_006).await?;
    let told = "SELECT body FROM alerts WHERE kind='链上记录'";
    let told: Vec<String> = c
        .prepare(told)?
        .query_map([], |r| r.get(0))?
        .collect::<rusqlite::Result<_>>()?;
    let told = told.first();
    assert!(!stopped, "{between:?}");
    assert_eq!(height == 20_000, told.is_some(), "{between:?} {height}");
    if let Some(told) = told {
        assert!(told.contains("1001 到 20000"), "{told}");
    }
    Ok(told.is_some())
}
/// The same for blocks the nodes no longer serve. A round in which the node cannot be asked,
/// or shows another block in the checkpoint's place, does not start the wait over, and the
/// scan leaves the refused blocks out as it says it does. A round that goes through has read
/// the blocks after the checkpoint, and a node that gives the logs of the next one serves
/// them: whatever is refused after that is waited for from the start.
#[tokio::test]
async fn the_wait_for_refused_blocks_starts_over_only_when_they_are_served() -> Result<()> {
    let (silent, replaced, given, served) = tokio::try_join!(
        left_out_the_second_time(Meanwhile::Silent),
        left_out_the_second_time(Meanwhile::Replaced),
        left_out_the_second_time(Meanwhile::Given),
        left_out_the_second_time(Meanwhile::Served),
    )?;
    assert_eq!((silent, replaced), (true, true));
    assert_eq!((given, served), (false, false));
    Ok(())
}
/// A node at block `tip` without any logs. From block `fork` on, unless that is 0, its blocks
/// are others than those of a node without one.
async fn forked_node(tip: Arc<AtomicU64>, fork: Arc<AtomicU64>, base: i64) -> Result<Mock> {
    Mock::start(move |_, v| {
        let p = &v["params"];
        match v["method"].as_str().unwrap() {
            "eth_chainId" => rpc(json!("0x38")),
            "eth_blockNumber" => rpc(json!(format!("0x{:x}", tip.load(SeqCst)))),
            "eth_getBlockByNumber" => {
                let n = hex_height(p[0].as_str().unwrap()).unwrap();
                let mut header = block(n, base + 450 * n as i64);
                if (1..=n).contains(&fork.load(SeqCst)) {
                    header["hash"] = json!(keccak(format!("fork-{n}")));
                }
                rpc(header)
            }
            "eth_call" => rpc(json!(format!("0x{:064x}", amount("5000").0))),
            "eth_getLogs" => rpc(json!([])),
            method => panic!("unexpected read {method}"),
        }
    })
    .await
}
/// A ledger whose scan has confirmed block 1000, and the two nodes it reads.
struct Forked {
    net: Network,
    c: rusqlite::Connection,
    w: Watchlist,
    tip: Arc<AtomicU64>,
    forks: [Arc<AtomicU64>; 2],
    base: i64,
    _held: ([Mock; 2], tempfile::TempDir),
}
impl Forked {
    async fn new() -> Result<Self> {
        let tip = Arc::new(AtomicU64::new(1_003));
        Self::with([tip.clone(), tip], settings()?.0).await
    }
    /// With a newest block for each node. `tip` is that of the first.
    async fn with(tips: [Arc<AtomicU64>; 2], cfg: Config) -> Result<Self> {
        Self::aged(tips, cfg, 0).await
    }
    /// The same on a chain whose blocks are `age` milliseconds older than the clock says
    /// they should be: every node is behind.
    async fn aged(tips: [Arc<AtomicU64>; 2], cfg: Config, age: i64) -> Result<Self> {
        let forks = [Arc::new(AtomicU64::new(0)), Arc::new(AtomicU64::new(0))];
        let base = now() - 1_003 * 450 - age;
        let nodes = [
            forked_node(tips[0].clone(), forks[0].clone(), base).await?,
            forked_node(tips[1].clone(), forks[1].clone(), base).await?,
        ];
        Self::over(nodes, tips[0].clone(), forks, base, cfg).await
    }
    /// The same over nodes of the test's own. Block `n` was made at `base + 450 * n`.
    async fn over(
        nodes: [Mock; 2],
        tip: Arc<AtomicU64>,
        forks: [Arc<AtomicU64>; 2],
        base: i64,
        cfg: Config,
    ) -> Result<Self> {
        let w = settings()?.1;
        let clients = ReadClients::local_nodes(
            nodes.iter().map(|n| n.url.clone()).collect(),
            vec![local_ws().await?.1],
        )?;
        let tmp = tempfile::tempdir()?;
        let path = tmp.path().join("test.sqlite");
        let net = Network::new(&path, cfg, w.clone(), clients, vec![])?;
        let c = db::open(&path)?;
        stopped_at(&net, &c, &w, 1_000).await?;
        Ok(Self {
            net,
            c,
            w,
            tip,
            forks,
            base,
            _held: (nodes, tmp),
        })
    }
    /// Runs the scan for as long as it takes to do what it is about to do.
    async fn scan(&self, patience: Patience) {
        let scan = self.net.scan_loop(patience);
        assert!(timeout(Duration::from_secs(1), scan).await.is_err());
    }
    /// Whether everything is stopped, and by what: reorganisation, emergency stop, pause.
    fn flags(&self) -> Result<[bool; 3]> {
        Ok([
            db::flag(&self.c, "reorg")?,
            db::flag(&self.c, "emergency")?,
            db::flag(&self.c, "pause")?,
        ])
    }
    fn height(&self) -> Result<u64> {
        Ok(db::get::<Head>(&self.c, "head")?.unwrap().height)
    }
    /// The newest alert of a kind.
    fn alert(&self, kind: &str) -> Result<String> {
        let body = "SELECT body FROM alerts WHERE kind=? ORDER BY rowid DESC LIMIT 1";
        Ok(self.c.query_row(body, [kind], |r| r.get(0))?)
    }
    fn state(&self) -> Result<BTreeMap<String, String>> {
        let mut q = self.c.prepare("SELECT key,value FROM kv")?;
        let rows = q.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }
}

/// Public nodes disagree on the newest blocks now and then. As long as one of them has the
/// last confirmed block, the record goes on with that one.
#[tokio::test]
async fn a_node_on_other_blocks_neither_stops_the_bot_nor_holds_the_scan() -> Result<()> {
    let f = Forked::new().await?;
    assert_eq!(f.net.http.leader(), 0);
    f.forks[0].store(990, SeqCst);
    f.tip.store(1_010, SeqCst);
    assert!(!f.net.sync_once(100).await?);
    assert_eq!((f.height()?, f.net.http.leader()), (1_007, 1));
    // The other way round as well.
    f.forks[0].store(0, SeqCst);
    f.forks[1].store(990, SeqCst);
    f.tip.store(1_020, SeqCst);
    assert!(!f.net.sync_once(100).await?);
    assert_eq!((f.height()?, f.net.http.leader()), (1_017, 0));
    assert_eq!(f.flags()?, [false; 3]);
    Ok(())
}

/// Goes on with a scan until `seen` has something to tell, and tells it. It is asked every
/// few milliseconds, so what it tells is of the moment the scan got there. No time is set
/// for the scan to keep: a busy machine only makes this take longer.
async fn until<T>(
    scan: &mut (impl Future<Output = Result<()>> + Unpin),
    mut seen: impl FnMut() -> Result<Option<T>>,
) -> Result<T> {
    let waits = async {
        loop {
            if let Some(told) = seen()? {
                return anyhow::Ok(told);
            }
            sleep(Duration::from_millis(5)).await;
        }
    };
    let waits = timeout(Duration::from_secs(20), waits);
    tokio::select! {
        over = scan => anyhow::bail!("the scan is over: {over:?}"),
        told = waits => told.context("the scan did not get there")?,
    }
}

/// A node can go on answering while it takes in no more blocks. The record used to stand
/// still with it for as long as it was the node asked first, and nothing said so.
#[tokio::test]
async fn a_node_that_stands_still_is_left_for_one_that_goes_on() -> Result<()> {
    let tips = [1_003, 1_003].map(|n| Arc::new(AtomicU64::new(n)));
    let mut cfg = settings()?.0;
    cfg.poll_ms = 40;
    let f = Forked::with(tips.clone(), cfg).await?;
    let stalled = |ms| Patience {
        stalled: Duration::from_millis(ms),
        ..patience(60, 60)
    };
    let health = || db::get::<bool>(&f.c, "health:BSC RPC");
    let at = || anyhow::Ok((f.height()?, f.net.http.leader()));
    // Whether the feed is healthy at the moment the record is at a block with a node.
    let healthy_at = |block, node| {
        move || {
            anyhow::Ok(if at()? == (block, node) {
                Some(health()?)
            } else {
                None
            })
        }
    };
    tips[1].store(1_020, SeqCst);
    f.scan(stalled(60_000)).await;
    assert_eq!(at()?, (1_000, 0), "not at once");
    assert_eq!(health()?, Some(true));
    // One scan from here on, as the program has one: it knows since when the record has
    // stood. The other node is found, and that alone is nothing to tell of.
    let scan = f.net.scan_loop(stalled(300));
    tokio::pin!(scan);
    assert_eq!(until(&mut scan, healthy_at(1_017, 1)).await?, Some(true));
    // Now every node stands still. The record is not going on, and the feed says so.
    until(&mut scan, || Ok((health()? == Some(false)).then_some(()))).await?;
    assert_eq!(at()?, (1_017, 1));
    let why = db::get::<String>(&f.c, "why:BSC RPC")?.unwrap();
    assert!(why.contains("没有增长（区块 1020）"), "{why}");
    // It goes on by itself once a node does, whichever it is.
    tips[0].store(1_030, SeqCst);
    assert_eq!(until(&mut scan, healthy_at(1_027, 0)).await?, Some(true));
    assert_eq!(f.flags()?, [false; 3]);
    Ok(())
}

/// The record is read from the node that is furthest. When another one comes to be asked
/// first, it may not have got as far as the record. Every round used to fail then for as
/// long as that node stayed behind: only an error of the node made the scan try another.
#[tokio::test]
async fn a_node_behind_the_record_is_left_for_one_that_has_reached_it() -> Result<()> {
    let tips = [1_003, 1_003].map(|n| Arc::new(AtomicU64::new(n)));
    let f = Forked::with(tips.clone(), settings()?.0).await?;
    let at = || anyhow::Ok((f.height()?, f.net.http.leader()));
    assert_eq!(at()?, (1_000, 0));
    // The node asked first is behind the record now. The other has gone on.
    tips[0].store(1_001, SeqCst);
    tips[1].store(1_010, SeqCst);
    assert!(!f.net.sync_once(100).await?);
    assert_eq!(at()?, (1_007, 1));
    // A node that has just reached the record will do: there is nothing new to read yet.
    tips[0].store(1_010, SeqCst);
    tips[1].store(1_005, SeqCst);
    assert!(!f.net.sync_once(100).await?);
    assert_eq!(at()?, (1_007, 0));
    // No node has got as far as the record. That is the error it was, and no node is left.
    tips[0].store(1_004, SeqCst);
    let failed = f.net.sync_once(100).await.unwrap_err();
    assert_eq!(format!("{failed:#}"), "当前节点落后于账本");
    assert_eq!(at()?, (1_007, 0));
    // Nor when none answers but the one that is behind.
    f.forks[1].store(1, SeqCst);
    let failed = f.net.sync_once(100).await.unwrap_err();
    assert_eq!(format!("{failed:#}"), "当前节点落后于账本");
    assert_eq!(at()?, (1_007, 0));
    assert_eq!(f.flags()?, [false; 3]);
    Ok(())
}

/// A node can fall behind the chain and still take in blocks, more slowly than they are
/// made. The record then never stands still for long. It used to fall behind with the node
/// for as long as that one was asked first, and nothing said so.
#[tokio::test]
async fn a_node_that_falls_behind_while_it_goes_on_is_left_for_one_that_is_further() -> Result<()> {
    let tips = [1_003, 1_003].map(|n| Arc::new(AtomicU64::new(n)));
    let mut cfg = settings()?.0;
    (cfg.poll_ms, cfg.max_block_range) = (20, 1_000);
    // Every block of this chain is ten minutes old when a node has it.
    let f = Forked::aged(tips.clone(), cfg, 600_000).await?;
    let patience = Patience {
        stalled: Duration::from_millis(300),
        ..patience(60, 60)
    };
    let health = || db::get::<bool>(&f.c, "health:BSC RPC");
    let at = || anyhow::Ok((f.height()?, f.net.http.leader()));
    // The node asked first takes in a block every 40 ms, so the record never stands for
    // as long as the scan waits before it asks whether a node stands still.
    let slow = tips[0].clone();
    let going = tokio::spawn(async move {
        loop {
            sleep(Duration::from_millis(40)).await;
            slow.fetch_add(1, SeqCst);
        }
    });
    let scan = f.net.scan_loop(patience);
    tokio::pin!(scan);
    // The other node is no further. Old blocks alone are nothing to act on or to tell of:
    // they may be old by this machine's clock only.
    until(&mut scan, || Ok((f.height()? >= 1_015).then_some(()))).await?;
    assert_eq!((f.net.http.leader(), health()?), (0, Some(true)));
    // Now it is far ahead. The record goes on with it, although the first node never stood.
    tips[1].store(1_500, SeqCst);
    until(&mut scan, || Ok((at()? == (1_497, 1)).then_some(()))).await?;
    assert_eq!(health()?, Some(true));
    going.abort();
    assert_eq!(f.flags()?, [false; 3]);
    Ok(())
}

/// The nodes' answers come a block or two apart when all is well. The node asked first is
/// only left for one that is clearly further: by more blocks than the scan stays behind
/// the newest one.
#[tokio::test]
async fn a_node_is_not_left_for_one_that_is_a_few_blocks_further() -> Result<()> {
    let tips = [1_003, 1_006].map(|n| Arc::new(AtomicU64::new(n)));
    let f = Forked::aged(tips.clone(), settings()?.0, 600_000).await?;
    assert_eq!((f.height()?, f.net.cfg.blocks), (1_000, 3));
    assert!(!f.net.further(1_000).await, "three blocks are not enough");
    assert_eq!(f.net.http.leader(), 0);
    tips[1].store(1_007, SeqCst);
    assert!(f.net.further(1_000).await);
    assert_eq!(f.net.http.leader(), 1);
    // The one asked first is the furthest itself and has blocks to read: nothing changes.
    tips[1].store(1_500, SeqCst);
    tips[0].store(1_400, SeqCst);
    assert!(f.net.further(1_000).await);
    assert_eq!(f.net.http.leader(), 1);
    Ok(())
}

/// What a node at block `tip` answers to everything but a request for logs. Block `n` was
/// made at `base + 450 * n`.
fn plain_read(tip: &AtomicU64, base: i64, v: &Value) -> (u16, Value) {
    match v["method"].as_str().unwrap() {
        "eth_chainId" => rpc(json!("0x38")),
        "eth_blockNumber" => rpc(json!(format!("0x{:x}", tip.load(SeqCst)))),
        "eth_getBlockByNumber" => {
            let n = hex_height(v["params"][0].as_str().unwrap()).unwrap();
            rpc(block(n, base + 450 * n as i64))
        }
        "eth_call" => rpc(json!(format!("0x{:064x}", amount("5000").0))),
        method => panic!("unexpected read {method}"),
    }
}
/// The blocks a request for logs is about, first and last.
fn asked_range(v: &Value) -> (u64, u64) {
    let height = |key: &str| hex_height(v["params"][0][key].as_str().unwrap()).unwrap();
    (height("fromBlock"), height("toBlock"))
}

/// A node for the block range tests: block `n` was made at `base + 450 * n`, and `logs`
/// says what a request for the logs of the blocks from the first to the second gets.
async fn log_node(
    tip: Arc<AtomicU64>,
    base: i64,
    logs: impl Fn(u64, u64, &Value) -> (u16, Value, &'static str) + Send + Sync + 'static,
) -> Result<Mock> {
    Mock::start_with_headers(move |_, v| {
        if v["method"] == "eth_getLogs" {
            let (from, to) = asked_range(v);
            return logs(from, to, v);
        }
        let (code, body) = plain_read(&tip, base, v);
        (code, body, "")
    })
    .await
}
fn no_logs() -> (u16, Value, &'static str) {
    (200, json!({"jsonrpc":"2.0","id":1,"result":[]}), "")
}
fn logs_refused(code: i64) -> (u16, Value, &'static str) {
    let e = json!({"code":code,"message":"not so many"});
    (200, json!({"jsonrpc":"2.0","id":1,"error":e}), "")
}
const TOO_OFTEN: (u16, Value, &str) = (429, Value::Null, "Retry-After: 1\r\n");
/// The scan at block 1000 of a chain whose blocks are an hour old when a node has them, and
/// that has got as far as `tip`. The first node answers requests for logs as `logs` says.
/// The second has the logs of its newest blocks only, and none this far back.
async fn behind(
    tip: u64,
    cfg: Config,
    logs: impl Fn(u64, u64, &Value) -> (u16, Value, &'static str) + Send + Sync + 'static,
) -> Result<Forked> {
    let at = Arc::new(AtomicU64::new(1_003));
    let base = now() - 1_003 * 450 - 3_600_000;
    let nodes = [
        log_node(at.clone(), base, logs).await?,
        log_node(at.clone(), base, |_, _, _| logs_refused(-32602)).await?,
    ];
    let forks = [Arc::new(AtomicU64::new(0)), Arc::new(AtomicU64::new(0))];
    let f = Forked::over(nodes, at, forks, base, cfg).await?;
    f.tip.store(tip, SeqCst);
    Ok(f)
}
/// How many blocks each of these requests is for, as long as it is the same several in a
/// row said once: a round asks for several kinds of logs of the same blocks.
fn steps(ranges: &[(u64, u64)]) -> Vec<u64> {
    let mut ranges = ranges.to_vec();
    ranges.dedup();
    ranges.iter().map(|(from, to)| to - from + 1).collect()
}

/// The questions in a call of [`MULTICALL`], as that contract reads them: each a contract and
/// what it is asked. Every offset counts the bytes from the beginning of the list it is in.
pub(super) fn questions(data: &str) -> Vec<(String, String)> {
    let data = data.strip_prefix("0x252dba42").unwrap();
    let word = |at: usize| usize::from_str_radix(&data[2 * at..2 * at + 64], 16).unwrap();
    let list = word(0);
    let entries = list + 32;
    let one = |i: usize| {
        let entry = entries + word(entries + 32 * i);
        let contract = &data[2 * entry..2 * entry + 64];
        assert_eq!(&contract[..24], "0".repeat(24));
        let question = entry + word(entry + 32);
        let (from, digits) = (2 * (question + 32), 2 * word(question));
        (
            format!("0x{}", &contract[24..]),
            format!("0x{}", &data[from..from + digits]),
        )
    };
    (0..word(list)).map(one).collect()
}
/// What that contract returns at `block` when the questions have these answers.
pub(super) fn answered(block: u64, answers: &[String]) -> String {
    let (mut offsets, mut list) = (String::new(), String::new());
    for answer in answers {
        let answer = answer.strip_prefix("0x").unwrap();
        offsets += &format!("{:064x}", 32 * answers.len() + list.len() / 2);
        list += &format!("{:064x}{answer}", answer.len() / 2);
        while list.len() % 64 != 0 {
            list.push('0');
        }
    }
    format!(
        "0x{block:064x}{:064x}{:064x}{offsets}{list}",
        64,
        answers.len()
    )
}

/// What a wallet holds on the nodes of the balance tests, for each one another amount.
fn holds(wallet: &str) -> Amount {
    Amount(1 + u128::from_str_radix(&wallet[wallet.len() - 8..], 16).unwrap())
}
/// A request for balances as a node reads it.
struct Asked {
    wallets: Vec<String>,
    block: u64,
    /// One call asks for all of them.
    at_once: bool,
}
impl Asked {
    fn read(v: &Value) -> Self {
        let p = &v["params"];
        let (to, data) = (p[0]["to"].as_str(), p[0]["data"].as_str().unwrap());
        let block = hex_height(p[1].as_str().unwrap()).unwrap();
        let wallet = |question: &str| {
            assert_eq!(&question[..8], "70a08231");
            assert_eq!(question.len(), 72);
            format!("0x{}", &question[32..])
        };
        if to == Some(USDT) {
            let wallets = vec![wallet(&data[2..])];
            return Self {
                wallets,
                block,
                at_once: false,
            };
        }
        assert_eq!(to, Some(MULTICALL));
        let one = |(contract, question): &(String, String)| {
            assert_eq!(contract, USDT);
            wallet(&question[2..])
        };
        Self {
            wallets: questions(data).iter().map(one).collect(),
            block,
            at_once: true,
        }
    }
    /// What the node returns, as words.
    fn words(&self) -> Vec<u128> {
        if !self.at_once {
            return vec![holds(&self.wallets[0]).0];
        }
        let count = self.wallets.len();
        let mut words = vec![u128::from(self.block), 64, count as u128];
        words.extend((0..count).map(|i| (32 * count + 64 * i) as u128));
        words.extend(self.wallets.iter().flat_map(|w| [32, holds(w).0]));
        words
    }
}
fn told(words: &[u128]) -> (u16, Value, &'static str) {
    let data = words.iter().map(|w| format!("{w:064x}"));
    let (code, body) = rpc(json!(format!("0x{}", data.collect::<String>())));
    (code, body, "")
}
/// A ledger over a node at block 1003 that answers requests for balances as `read` says.
struct Purse {
    net: Network,
    /// How many wallets each request that was answered was for, and of which block.
    asked: Arc<Mutex<Vec<(bool, usize, u64)>>>,
    _mock: Mock,
    dir: tempfile::TempDir,
}
impl Purse {
    async fn over(
        read: impl Fn(&Asked) -> (u16, Value, &'static str) + Send + Sync + 'static,
    ) -> Result<Self> {
        let (tip, base) = (AtomicU64::new(1_003), now() - 1_003 * 450);
        let asked = Arc::new(Mutex::new(vec![]));
        let seen = asked.clone();
        let _mock = Mock::start_with_headers(move |_, v| {
            if v["method"] != "eth_call" {
                let (code, body) = plain_read(&tip, base, v);
                return (code, body, "");
            }
            let ask = Asked::read(v);
            let answer = read(&ask);
            if answer.0 == 200 {
                let one = (ask.at_once, ask.wallets.len(), ask.block);
                seen.lock().unwrap().push(one);
            }
            answer
        })
        .await?;
        let dir = tempfile::tempdir()?;
        let (cfg, w) = settings()?;
        let http = ReadClients::local(_mock.url.clone(), local_ws().await?.1)?;
        let net = Network::new(&dir.path().join("purse.sqlite"), cfg, w, http, vec![])?;
        Ok(Self {
            net,
            asked,
            _mock,
            dir,
        })
    }
    fn asked(&self) -> Vec<(bool, usize, u64)> {
        std::mem::take(&mut *self.asked.lock().unwrap())
    }
}
/// The first `n` wallets, and what they hold.
fn wallets(n: u64) -> (BTreeSet<String>, Balances) {
    let all = (1..=n)
        .map(|i| format!("0x{i:040x}"))
        .collect::<BTreeSet<_>>();
    let cash = all.iter().map(|w| (w.clone(), holds(w))).collect();
    (all, cash)
}

/// A check of the balances reads those of all watched wallets. That takes one request, not
/// one for each of them.
#[tokio::test]
async fn one_request_reads_the_balances_of_a_whole_check() -> Result<()> {
    let p = Purse::over(|ask| told(&ask.words())).await?;
    assert!(!p.net.sync_once(12).await?);
    assert_eq!(p.asked(), [(true, 56, 1_000)]);
    let c = db::open(p.dir.path().join("purse.sqlite"))?;
    let g = Graph::load(&c, &p.net.watch)?;
    assert_eq!(g.balances.len(), 56);
    for (wallet, cash) in &g.balances {
        assert_eq!(*cash, holds(wallet), "{wallet}");
    }
    // Very many go out in several requests, each no longer than a node takes.
    let (all, cash) = wallets(250);
    assert_eq!(p.net.balances(&all, 990).await?, cash);
    assert_eq!(
        p.asked(),
        [(true, 100, 990), (true, 100, 990), (true, 50, 990)]
    );
    assert_eq!(p.net.balances(&wallets(0).0, 990).await?, Balances::new());
    assert_eq!(p.asked(), []);
    Ok(())
}

/// A node that does not carry out such a call, or whose answer to it does not add up, is
/// asked for one wallet after the other.
#[tokio::test]
async fn balances_are_read_one_by_one_when_they_cannot_be_read_at_once() -> Result<()> {
    let kind = Arc::new(AtomicU64::new(0));
    let k = kind.clone();
    let p = Purse::over(move |ask| {
        let mut words = ask.words();
        if ask.at_once {
            match k.load(SeqCst) {
                0 => return logs_refused(-32000),
                // No contract at that address.
                1 => words.clear(),
                // The state of the block after it.
                2 => words[0] += 1,
                3 => {
                    words.pop();
                }
                4 => words.push(0),
                5 => words[1] = 96,
                6 => words[2] += 1,
                7 => words[4] = words[3],
                _ => words[8] = 64,
            }
        }
        told(&words)
    })
    .await?;
    let (all, cash) = wallets(3);
    for k in 0..9 {
        kind.store(k, SeqCst);
        assert_eq!(p.net.balances(&all, 990).await?, cash, "{k}");
        let asked = p.asked();
        assert_eq!(asked.first(), Some(&(true, 3, 990)), "{k}");
        assert_eq!(asked[1..], [(false, 1, 990); 3], "{k}");
    }
    Ok(())
}

/// However few requests a node allows, the balances get read: what it refused is asked for
/// again when its limit ends, and only that. A long limit ends the round at once.
#[tokio::test]
async fn a_check_of_the_balances_gets_through_a_rate_limit() -> Result<()> {
    // The node refuses every third request. `kind` 1 cannot read many balances at once, 2
    // refuses to every time, and 3 says to come back in a minute.
    let (count, kind) = (Arc::new(AtomicU64::new(2)), Arc::new(AtomicU64::new(0)));
    let (n, k) = (count.clone(), kind.clone());
    let p = Purse::over(move |ask| {
        let kind = k.load(SeqCst);
        if n.fetch_add(1, SeqCst) % 3 == 2 {
            let long = (429, Value::Null, "Retry-After: 60\r\n");
            return if kind == 3 { long } else { TOO_OFTEN };
        }
        if ask.at_once && kind == 2 {
            return TOO_OFTEN;
        }
        if ask.at_once && kind == 1 {
            return logs_refused(-32000);
        }
        told(&ask.words())
    })
    .await?;
    let (all, cash) = wallets(56);
    assert_eq!(p.net.balances(&all, 990).await?, cash);
    assert_eq!(p.asked(), [(true, 56, 990)]);
    assert_eq!(count.load(SeqCst), 4, "refused once, then answered");
    kind.store(1, SeqCst);
    let (all, cash) = wallets(5);
    assert_eq!(p.net.balances(&all, 990).await?, cash);
    let mut asked = vec![(false, 1, 990); 5];
    asked.insert(0, (true, 5, 990));
    assert_eq!(p.asked(), asked, "no balance is read twice");
    // A node that keeps saying so is not asked for each of them on top.
    kind.store(2, SeqCst);
    count.store(0, SeqCst);
    let e = p.net.balances(&all, 990).await.unwrap_err().to_string();
    assert_eq!(e, "只读请求 HTTP 429");
    assert_eq!((count.load(SeqCst), p.asked()), (4, vec![]));
    sleep(Duration::from_millis(1100)).await;
    kind.store(3, SeqCst);
    count.store(2, SeqCst);
    let started = std::time::Instant::now();
    let e = p.net.balances(&all, 990).await.unwrap_err().to_string();
    assert!(e.contains("限流中"), "{e}");
    // Only until it was the turn of the second request, which is a second at most.
    assert!(started.elapsed() < Duration::from_secs(5));
    assert_eq!(count.load(SeqCst), 3, "a node that is to be left alone is");
    assert_eq!(p.asked(), []);
    Ok(())
}

/// How many blocks a round asks for: `maxBlockRange` while the record keeps up, twice as
/// many with each round while it is behind, and carefully once a node has refused that.
#[test]
fn a_round_asks_for_more_while_the_record_is_behind_and_for_less_when_refused() -> Result<()> {
    let mut cfg = settings()?.0;
    assert_eq!((cfg.max_block_range, cfg.catch_up_block_range), (12, 500));
    let sizes = |reach: &mut chain::Reach, rounds: usize| -> Vec<u64> {
        let went = |_| {
            reach.went(false, true);
            reach.size
        };
        (0..rounds).map(went).collect()
    };
    let mut reach = chain::Reach::new(&cfg);
    assert_eq!(reach.size, 12);
    assert_eq!(sizes(&mut reach, 3), [24, 48, 96]);
    // A round that a connection held up says nothing about the nodes.
    reach.went(false, false);
    assert_eq!(reach.size, 96);
    assert_eq!(sizes(&mut reach, 4), [192, 384, 500, 500]);
    // Once the record keeps up, a round asks for what the setting says at most.
    reach.went(true, false);
    assert_eq!(reach.size, 12);
    // A node that refuses so many is asked for half, and from then on for one more with
    // each round: doubling would have every second round refused.
    assert_eq!(sizes(&mut reach, 4), [24, 48, 96, 192]);
    reach.refused();
    assert_eq!(reach.size, 96);
    assert_eq!(sizes(&mut reach, 3), [97, 98, 99]);
    reach.refused();
    assert_eq!(reach.size, 49);
    // Not for less than a node is taken to give, while it was asked for more than that.
    reach.refused();
    reach.refused();
    assert_eq!(reach.size, 12);
    assert_eq!(sizes(&mut reach, 1), [13]);
    reach.refused();
    assert_eq!(reach.size, 12);
    // It is asked for less than that once it refuses that as well, as ever.
    for less in [6, 3, 1, 1] {
        reach.refused();
        assert_eq!(reach.size, less);
    }
    assert_eq!(sizes(&mut reach, 12), (2..=13).collect::<Vec<_>>());
    // The next time the record falls behind, the node has a new chance.
    reach.went(true, false);
    assert_eq!(sizes(&mut reach, 2), [24, 48]);
    // An outage that made the rounds small does not keep them from growing afterwards.
    let mut reach = chain::Reach::new(&cfg);
    for _ in 0..4 {
        reach.refused();
    }
    assert_eq!(reach.size, 1);
    assert_eq!(
        sizes(&mut reach, 13),
        [2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 24, 48]
    );
    // No more than usual can be asked for, but not less.
    cfg.catch_up_block_range = 1;
    let mut reach = chain::Reach::new(&cfg);
    assert_eq!(sizes(&mut reach, 2), [12, 12]);
    Ok(())
}

/// The setting may be left out, as the file that comes with the bot does.
#[test]
fn the_catch_up_range_is_optional_and_checked() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let path = tmp.path().join("config.json");
    let shipped: Value = serde_json::from_str(&std::fs::read_to_string("config.json")?)?;
    assert!(shipped.get("catchUpBlockRange").is_none());
    let with = |n: Value| {
        let mut c = shipped.clone();
        c["catchUpBlockRange"] = n;
        std::fs::write(&path, c.to_string())?;
        Config::load(&path)
    };
    for n in [1, 12, 1_000] {
        assert_eq!(with(json!(n))?.catch_up_block_range, n);
    }
    for n in [0, 1_001] {
        assert!(with(json!(n)).is_err(), "{n}");
    }
    Ok(())
}

/// The scan read `maxBlockRange` blocks a round however far the record was behind, and a
/// round takes about as many requests for twelve blocks as for hundreds. A public node that
/// allows two requests a second then let the scan read no more than the chain makes.
#[tokio::test]
async fn a_record_far_behind_is_read_in_steps_that_grow() -> Result<()> {
    let ranges = Arc::new(Mutex::new(vec![]));
    let asked = ranges.clone();
    let f = behind(4_003, settings()?.0, move |from, to, _| {
        asked.lock().unwrap().push((from, to));
        no_logs()
    })
    .await?;
    let scan = f.net.scan_loop(patience(60, 60));
    tokio::pin!(scan);
    until(&mut scan, || Ok((f.height()? == 4_000).then_some(()))).await?;
    let read = std::mem::take(&mut *ranges.lock().unwrap());
    assert_eq!(
        steps(&read),
        [12, 24, 48, 96, 192, 384, 500, 500, 500, 500, 244]
    );
    assert!(read.len() <= 33, "{} requests for logs", read.len());
    // Each block was read, and none twice.
    let mut last = 1_000;
    for (from, to) in read.iter().copied().collect::<BTreeSet<_>>() {
        assert_eq!(from, last + 1);
        last = to;
    }
    // The record keeps up now. The next blocks are read as ever.
    until(&mut scan, || {
        let up = db::get::<bool>(&f.c, "health:BSC RPC")? == Some(true);
        Ok(up.then_some(()))
    })
    .await?;
    f.tip.store(4_023, SeqCst);
    f.net.wake.notify_one();
    until(&mut scan, || Ok((f.height()? == 4_020).then_some(()))).await?;
    assert_eq!(steps(&ranges.lock().unwrap()), [12, 8]);
    assert_eq!(f.flags()?, [false; 3]);
    Ok(())
}

/// A node may give the logs of fewer blocks at once than the scan would like. It says so by
/// refusing, and nothing else. A round that is refused fails, and nothing is bought until
/// the next one has gone through, so a node must not be asked for too much again and again.
#[tokio::test]
async fn a_node_that_gives_fewer_blocks_at_once_is_seldom_asked_for_too_many() -> Result<()> {
    let (ranges, refused) = (Arc::new(Mutex::new(vec![])), Arc::new(AtomicU64::new(0)));
    let (asked, no) = (ranges.clone(), refused.clone());
    let f = behind(3_003, settings()?.0, move |from, to, _| {
        if to - from >= 100 {
            no.fetch_add(1, SeqCst);
            return logs_refused(-32602);
        }
        // Once a round has failed, the scan asks for a single block to find out why.
        if to > from {
            asked.lock().unwrap().push((from, to));
        }
        no_logs()
    })
    .await?;
    let scan = f.net.scan_loop(patience(60, 60));
    tokio::pin!(scan);
    until(&mut scan, || Ok((f.height()? == 3_000).then_some(()))).await?;
    let steps = steps(&ranges.lock().unwrap());
    // Twelve blocks, then twice as many a round up to 96. Asked for 192, the node refuses.
    // The rounds after that grow by a block until it refuses once more.
    let first = [12, 24, 48, 96, 96, 97, 98, 99, 100, 50, 51, 52];
    assert_eq!(steps[..first.len()], first, "{steps:?}");
    assert_eq!(refused.load(SeqCst), 2);
    assert_eq!(f.flags()?, [false; 3]);
    Ok(())
}

/// A public node that is asked too often says so and is left alone for a second or two. The
/// scan used to give up the round, and the next one asked again for all that this one had
/// read: with a limit every few seconds, most of what the node allows went to that. Now the
/// round waits and goes on from there. Nothing is bought meanwhile, as after a round that
/// failed: whether to buy is decided by whether the source is up.
#[tokio::test]
async fn a_round_waits_out_a_short_rate_limit_and_asks_for_nothing_twice() -> Result<()> {
    let answered = Arc::new(Mutex::new(vec![]));
    // Which request for logs is answered with a limit, counted from one.
    let limited_at = Arc::new(AtomicU64::new(0));
    let (seen, at, count) = (answered.clone(), limited_at.clone(), AtomicU64::new(0));
    let f = behind(1_103, settings()?.0, move |from, to, v| {
        if count.fetch_add(1, SeqCst) + 1 == at.load(SeqCst) {
            return TOO_OFTEN;
        }
        let topics = v["params"][0]["topics"].to_string();
        seen.lock().unwrap().push((from, to, topics));
        no_logs()
    })
    .await?;
    let health = || db::get::<bool>(&f.c, "health:BSC RPC");
    // The second of the round. None was made up to block 1000, where the ledger starts.
    assert_eq!(answered.lock().unwrap().len(), 0);
    limited_at.store(2, SeqCst);
    assert_ne!(health()?, Some(false));
    let started = std::time::Instant::now();
    let round = f.net.sync_once(12);
    tokio::pin!(round);
    // It is told while the round waits, not only after it.
    let told = async {
        while db::get::<bool>(&f.c, "health:BSC RPC")? != Some(false) {
            sleep(Duration::from_millis(5)).await;
        }
        anyhow::Ok(started.elapsed())
    };
    let told = tokio::select! {
        over = &mut round => anyhow::bail!("the round did not wait: {over:?}"),
        told = timeout(Duration::from_secs(5), told) => told??,
    };
    assert!(round.await?, "there is more to scan");
    let took = started.elapsed();
    assert!(
        told + Duration::from_millis(500) < took,
        "{told:?} {took:?}"
    );
    assert_eq!(f.height()?, 1_012);
    let read = std::mem::take(&mut *answered.lock().unwrap());
    assert_eq!(read.len(), 3, "{read:?}");
    assert_eq!(read.iter().collect::<BTreeSet<_>>().len(), 3, "{read:?}");
    // The source is up again with the end of a round, as the loop has it.
    assert_eq!(health()?, Some(false));
    let scan = f.net.scan_loop(patience(60, 60));
    tokio::pin!(scan);
    until(&mut scan, || Ok((health()? == Some(true)).then_some(()))).await?;
    Ok(())
}

/// A node that wants to be left alone for a minute is not waited for: the round fails at
/// once and is told, as it always was.
#[tokio::test]
async fn a_round_does_not_wait_out_a_long_rate_limit() -> Result<()> {
    let long = Arc::new(AtomicBool::new(false));
    let on = long.clone();
    let f = behind(1_103, settings()?.0, move |_, _, _| {
        if on.load(SeqCst) {
            return (429, Value::Null, "Retry-After: 60\r\n");
        }
        no_logs()
    })
    .await?;
    long.store(true, SeqCst);
    let started = std::time::Instant::now();
    let e = format!("{:#}", f.net.sync_once(12).await.unwrap_err());
    assert!(started.elapsed() < Duration::from_secs(5), "{e}");
    assert_eq!(f.height()?, 1_000);
    assert_eq!(db::get::<bool>(&f.c, "health:BSC RPC")?, Some(false));
    Ok(())
}

/// A node says that it is asked too often with the HTTP status, with the same number as the
/// code of an RPC error, or in words. The other code for a limit is also what a node says of
/// an answer that would be too large, so that one must not keep a round from asking for less.
#[tokio::test]
async fn only_a_clear_word_counts_as_being_asked_too_often() -> Result<()> {
    let answer = Arc::new(Mutex::new((200, json!({}))));
    let a = answer.clone();
    let mock = Mock::start(move |_, _| a.lock().unwrap().clone()).await?;
    let error = |code: i64, message: &str| {
        let e = json!({"code":code,"message":message});
        (200, json!({"jsonrpc":"2.0","id":1,"error":e}))
    };
    for (says, told) in [
        ((429, json!({})), 1),
        ((500, json!({})), 0),
        (error(429, "no"), 1),
        (error(-32602, "no"), 0),
        (error(-32005, "limit exceeded"), 0),
        (error(-32005, "query returned more than 10000 results"), 0),
        (
            error(-32005, "requested too many blocks, maximum is 500"),
            0,
        ),
        (
            error(-32005, "daily count exceeded, Request Rate Limited"),
            1,
        ),
        (error(-32007, "50/second request limit reached"), 1),
        (error(15, "Too many request, try again later"), 1),
    ] {
        // A client of its own each time, so that none waits for a pause of the last one.
        let http = ReadClients::local(mock.url.clone(), local_ws().await?.1)?;
        *answer.lock().unwrap() = says.clone();
        assert!(http.rpc("eth_blockNumber", json!([])).await.is_err());
        assert_eq!(http.limits_told(), told, "{says:?}");
    }
    Ok(())
}

/// A round gives up when a node says again and again that it is asked too often. That is
/// not about how many blocks it was asked for. The scan used to ask for half as many after
/// it, and it adds only one back with each round: that took several times the requests for
/// the same stretch, so the limits came sooner, and a record that was behind fell further
/// back.
#[tokio::test]
async fn a_round_that_rate_limits_fail_asks_for_as_many_blocks_again() -> Result<()> {
    let mut cfg = settings()?.0;
    cfg.catch_up_block_range = 12;
    let ranges = Arc::new(Mutex::new(vec![]));
    let limits = Arc::new(AtomicU64::new(0));
    let (asked, told, count) = (ranges.clone(), limits.clone(), AtomicU64::new(0));
    let f = behind(1_063, cfg, move |from, to, _| {
        // Four in a row, in the middle of the third round.
        if (7..11).contains(&count.fetch_add(1, SeqCst)) {
            told.fetch_add(1, SeqCst);
            return TOO_OFTEN;
        }
        asked.lock().unwrap().push((from, to));
        no_logs()
    })
    .await?;
    let scan = f.net.scan_loop(patience(60, 60));
    tokio::pin!(scan);
    until(&mut scan, || Ok((f.height()? == 1_060).then_some(()))).await?;
    assert_eq!(limits.load(SeqCst), 4);
    let ranges = ranges.lock().unwrap().clone();
    assert_eq!(steps(&ranges), [12; 5]);
    // The round that failed was made again: it had read one kind of logs by then.
    let third = ranges.iter().filter(|r| **r == (1_025, 1_036)).count();
    assert_eq!((third, ranges.len()), (4, 16));
    assert_eq!(f.flags()?, [false; 3]);
    Ok(())
}

/// A round can fail before it has asked for any logs: a node that is out for a moment
/// answers nothing at all. That says nothing about how many blocks it gives at once. The
/// rounds used to end up at one block after a short outage, and to catch up from there.
#[tokio::test]
async fn a_round_that_fails_before_it_asks_for_logs_asks_for_as_many_afterwards() -> Result<()> {
    let mut cfg = settings()?.0;
    cfg.catch_up_block_range = 12;
    let tip = Arc::new(AtomicU64::new(1_003));
    let out = Arc::new(AtomicBool::new(false));
    let base = now() - 1_003 * 450 - 3_600_000;
    let ranges = Arc::new(Mutex::new(vec![]));
    let node = || {
        let (tip, out, ranges) = (tip.clone(), out.clone(), ranges.clone());
        Mock::start(move |_, v| {
            if out.load(SeqCst) {
                return (500, json!({}));
            }
            if v["method"] != "eth_getLogs" {
                return plain_read(&tip, base, v);
            }
            ranges.lock().unwrap().push(asked_range(v));
            rpc(json!([]))
        })
    };
    let nodes = [node().await?, node().await?];
    let forks = [Arc::new(AtomicU64::new(0)), Arc::new(AtomicU64::new(0))];
    let f = Forked::over(nodes, tip.clone(), forks, base, cfg).await?;
    tip.store(1_063, SeqCst);
    out.store(true, SeqCst);
    let scan = f.net.scan_loop(patience(60, 60));
    tokio::pin!(scan);
    let health = || db::get::<bool>(&f.c, "health:BSC RPC");
    until(&mut scan, || Ok((health()? == Some(false)).then_some(()))).await?;
    out.store(false, SeqCst);
    until(&mut scan, || Ok((f.height()? == 1_060).then_some(()))).await?;
    assert_eq!(steps(&ranges.lock().unwrap()), [12; 5]);
    Ok(())
}

/// A node that cannot give the logs of so many blocks at once has an error for that, and
/// some nodes use the same one when they are asked too often. Then nothing says which it
/// was, and the scan asks for fewer blocks as before: it would not get on otherwise.
#[tokio::test]
async fn a_round_that_may_have_asked_for_too_much_asks_for_fewer_blocks() -> Result<()> {
    let tip = Arc::new(AtomicU64::new(1_003));
    let mut cfg = settings()?.0;
    cfg.max_block_range = 12;
    let base = now() - 1_003 * 450 - 600_000;
    // Both nodes give the logs of six blocks at most.
    let ranges = Arc::new(Mutex::new(vec![]));
    let node = || {
        let (tip, ranges) = (tip.clone(), ranges.clone());
        Mock::start(move |_, v| {
            if v["method"] != "eth_getLogs" {
                return plain_read(&tip, base, v);
            }
            let (from, to) = asked_range(v);
            if to - from >= 6 {
                let refused = json!({"code":-32005,"message":"query returned too many results"});
                return (200, json!({"jsonrpc":"2.0","id":1,"error":refused}));
            }
            ranges.lock().unwrap().push((from, to));
            rpc(json!([]))
        })
    };
    let nodes = [node().await?, node().await?];
    let forks = [Arc::new(AtomicU64::new(0)), Arc::new(AtomicU64::new(0))];
    let f = Forked::over(nodes, tip, forks, base, cfg).await?;
    f.tip.store(1_123, SeqCst);
    let scan = f.net.scan_loop(patience(60, 60));
    tokio::pin!(scan);
    until(&mut scan, || Ok((f.height()? > 1_000).then_some(()))).await?;
    assert_eq!(f.height()?, 1_006);
    assert_eq!(ranges.lock().unwrap().first(), Some(&(1_001, 1_006)));
    assert_eq!(f.flags()?, [false; 3]);
    Ok(())
}

/// How the watch reads the record: behind once its newest block is a minute old, current
/// again when that is a few seconds old, and in between what it was. While it is behind,
/// the words say how far, where it is and how it gets on.
#[test]
fn the_record_is_behind_by_the_age_of_its_newest_block() {
    let head = |height, time| Head {
        height,
        hash: String::new(),
        time,
    };
    // 01:00:00 Beijing time, today.
    let t = beijing_day(now()) * 86_400_000 - 28_800_000 + 3_600_000;
    let told = |watch: &mut chain::RecordWatch, height, made, level, at| {
        let look = watch.look(&head(height, t + made), t + level, t + at);
        (look.state.err().unwrap_or_default(), look.went)
    };
    let never = -t;
    let mut watch = chain::RecordWatch::default();
    // A confirmed block is a few seconds old.
    assert_eq!(
        told(&mut watch, 1_000, -4_000, never, 0),
        (String::new(), None)
    );
    // The first time, the record is compared with what it was after 20 seconds. After
    // that every minute.
    assert_eq!(
        told(&mut watch, 1_000, -4_000, never, 19_999),
        (String::new(), None)
    );
    assert_eq!(
        told(&mut watch, 1_000, -4_000, never, 20_000),
        (String::new(), Some((0, 20_000)))
    );
    // A minute is the limit, and one over is behind.
    assert_eq!(
        told(&mut watch, 1_000, -4_000, never, 56_000),
        (String::new(), None)
    );
    // How it got on while it kept up is not told of it now. It is compared anew from
    // here, after 20 seconds again, so that an alert, which waits half a minute, can say
    // how it gets on.
    assert_eq!(
        told(&mut watch, 1_000, -4_000, never, 57_000),
        (
            "落后 1 分 1 秒，最新确认的区块是 00:59:56 的（区块 1000）".into(),
            None
        )
    );
    assert_eq!(
        told(&mut watch, 1_000, -4_000, never, 76_999),
        (
            "落后 1 分 20 秒，最新确认的区块是 00:59:56 的（区块 1000）".into(),
            None
        )
    );
    assert_eq!(
        told(&mut watch, 1_000, -4_000, never, 77_000),
        (
            "落后 1 分 21 秒，最新确认的区块是 00:59:56 的（区块 1000），没有在前进".into(),
            Some((0, 20_000))
        )
    );
    // It goes on by 40 blocks, 18 seconds of the chain, in a minute.
    assert_eq!(
        told(&mut watch, 1_040, 14_000, never, 137_000),
        (
            "落后 2 分 3 秒，最新确认的区块是 01:00:14 的（区块 1040），在前进，但比出块慢".into(),
            Some((40, 60_000))
        )
    );
    // Then by more of the chain than the clock went on.
    assert_eq!(
        told(&mut watch, 1_440, 167_000, never, 197_000),
        (
            "落后 30 秒，最新确认的区块是 01:02:47 的（区块 1440），正在追赶".into(),
            Some((400, 60_000))
        )
    );
    // It keeps up again once its newest block is 20 seconds old, not before.
    assert_eq!(
        told(&mut watch, 1_480, 184_999, never, 205_000).0,
        "落后 20 秒，最新确认的区块是 01:03:04 的（区块 1480），正在追赶"
    );
    assert_eq!(told(&mut watch, 1_480, 185_000, never, 205_000).0, "");
    // And is not behind again at 21 seconds, only after a minute. It caught up before
    // it stopped: that is not told of it now either.
    assert_eq!(told(&mut watch, 1_480, 185_000, never, 245_000).0, "");
    assert_eq!(
        told(&mut watch, 1_480, 185_000, never, 245_001),
        (
            "落后 1 分 0 秒，最新确认的区块是 01:03:05 的（区块 1480）".into(),
            None
        )
    );
    assert_eq!(
        told(&mut watch, 1_480, 185_000, never, 265_001),
        (
            "落后 1 分 20 秒，最新确认的区块是 01:03:05 的（区块 1480），没有在前进".into(),
            Some((0, 20_000))
        )
    );
    // A round has just found the record at the newest block of the node asked first: the
    // record is not what is behind. Ten seconds later that says nothing any more.
    let mut watch = chain::RecordWatch::default();
    assert_eq!(
        told(&mut watch, 1_000, -90_000, -2_000, 0).0,
        "落后 1 分 30 秒，最新确认的区块是 00:58:30 的（区块 1000），节点自己也只到这里：节点落后，或本机时间不准"
    );
    assert_eq!(
        told(&mut watch, 1_000, -90_000, -2_000, 8_001).0,
        "落后 1 分 38 秒，最新确认的区块是 00:58:30 的（区块 1000）"
    );
}

/// A record that is behind is a data source that is down. The status lists it, the alert
/// says how far behind it is at that moment and what that means, and nothing is said
/// while a reorganisation stop keeps the record where it is.
#[tokio::test]
async fn a_record_that_is_behind_is_alerted_with_what_it_means() -> Result<()> {
    let f = Forked::new().await?;
    let grace = f.net.cfg.health_alert_ms;
    let head = db::get::<Head>(&f.c, "head")?.unwrap();
    let made = crate::units::clock_seconds(head.time);
    let (mut watch, mut behind) = (chain::RecordWatch::default(), None);
    let health = || db::get::<bool>(&f.c, "health:链上记录");
    let why = || db::get::<String>(&f.c, "why:链上记录");
    // The level of the scan's own round is of the real clock. The looks here are later.
    let t = now() + 60_000;
    assert_eq!(health()?, None);
    f.net
        .record_once(&mut watch, &mut behind, head.time + 4_000)
        .await?;
    assert_eq!((health()?, why()?), (Some(true), None));
    db::put(&f.c, "reorg", &true)?;
    f.net
        .record_once(&mut watch, &mut behind, t + 600_000)
        .await?;
    assert_eq!(health()?, Some(true), "the stop says so itself");
    db::put(&f.c, "reorg", &false)?;
    // Behind: down at once in the status, with the reason. How it gets on is not known
    // yet.
    f.net
        .record_once(&mut watch, &mut behind, t + 61_000)
        .await?;
    let lag = |ms: i64| lasted(t + ms - head.time);
    let first = format!(
        "落后 {}，最新确认的区块是 {made} 的（区块 1000）",
        lag(61_000)
    );
    assert_eq!((health()?, why()?), (Some(false), Some(first)));
    assert!(source_alerts(&f.c)?.is_empty());
    // The alert comes when it has lasted, and tells how far behind the record is by then.
    assert_eq!(overdue_outages(&f.c, grace, t + 61_000 + grace - 1)?, 0);
    f.net
        .record_once(&mut watch, &mut behind, t + 90_000)
        .await?;
    assert_eq!(overdue_outages(&f.c, grace, t + 61_000 + grace)?, 1);
    let alert = format!(
        "链上记录落后 {}，最新确认的区块是 {made} 的（区块 1000），没有在前进。\
         追上之前，新的买入可能跟不上，场次也可能被冻结",
        lag(90_000)
    );
    assert_eq!(source_alerts(&f.c)?, [alert]);
    // The record catches up: up again, and that is told once it has stayed so.
    let caught = Head {
        height: 1_300,
        hash: head.hash.clone(),
        time: t + 117_000,
    };
    db::put(&f.c, "head", &caught)?;
    f.net
        .record_once(&mut watch, &mut behind, t + 120_000)
        .await?;
    assert_eq!((health()?, why()?), (Some(true), None));
    assert_eq!(overdue_outages(&f.c, grace, t + 120_000 + grace)?, 1);
    assert_eq!(source_alerts(&f.c)?[1], "链上记录 已恢复，中断 59 秒");
    // A stop that comes while the record is behind keeps it there. What is shown says that,
    // and no longer how far behind it was when the stop came.
    let mut look = async |at: i64| f.net.record_once(&mut watch, &mut behind, t + at).await;
    look(240_000).await?;
    assert_eq!(health()?, Some(false));
    db::put(&f.c, "reorg", &true)?;
    look(270_000).await?;
    let stopped = "停在区块 1300，链重组停机期间不会前进";
    assert_eq!((health()?, why()?.as_deref()), (Some(false), Some(stopped)));
    // Once it is lifted, the record is not said to stand still for the time of the stop: how
    // it gets on is looked at anew.
    look(900_000).await?;
    db::put(&f.c, "reorg", &false)?;
    look(901_000).await?;
    let told = why()?.unwrap_or_default();
    assert!(
        told.starts_with("落后 ") && !told.contains("没有在前进"),
        "{told}"
    );
    look(935_000).await?;
    let told = why()?.unwrap_or_default();
    assert!(told.ends_with("没有在前进"), "{told}");
    Ok(())
}

/// The totals of the two sources are compared half a minute after a fill. When the record
/// is far behind by then, the chain's side cannot be complete, and the freeze says that
/// instead of naming a difference nobody can find.
#[test]
fn a_freeze_over_the_two_sources_says_when_the_record_is_behind() -> Result<()> {
    let c = db::memory()?;
    let t = now();
    let due = |market: &str, key: &str| {
        c.execute(
            "INSERT INTO totals(id,market,chain_qty,rest_qty,due_ms,checked) VALUES(?,?,'0','5',?,0)",
            rusqlite::params![key, market, t],
        )
    };
    // What the alert of a round's freeze says under the round.
    let why = |market: &str| -> Result<String> {
        let body: String = c.query_row(
            "SELECT body FROM alerts WHERE kind='市场已冻结' AND id LIKE 'lock:' || ? || ':%'",
            [market],
            |r| r.get(0),
        )?;
        Ok(body.lines().nth(2).unwrap_or_default().to_owned())
    };
    // No record yet, as in a ledger that has never read the chain.
    due("71", "0xa1:0xw1:o1:71:U:Buy")?;
    assert_eq!(crate::matches::check_due(&c, t)?, 1);
    assert_eq!(why("71")?, "双源数量不一致，请核对");
    // The record keeps up: the two sources do differ.
    db::put(
        &c,
        "head",
        &json!({"height": 1, "hash": "0x1", "time": t - 60_000}),
    )?;
    due("72", "0xa2:0xw1:o2:72:U:Buy")?;
    assert_eq!(crate::matches::check_due(&c, t)?, 1);
    assert_eq!(why("72")?, "双源数量不一致，请核对");
    // It is behind: the round is frozen all the same, and for what is really wrong.
    db::put(
        &c,
        "head",
        &json!({"height": 1, "hash": "0x1", "time": t - 60_001}),
    )?;
    due("73", "0xa3:0xw1:o3:73:U:Buy")?;
    assert_eq!(crate::matches::check_due(&c, t)?, 1);
    assert_eq!(why("73")?, "链上记录落后，这一场的成交无法核对");
    assert!(db::flag(&c, "lock:73")?);
    Ok(())
}

/// The node asked first is left for one that is further, not for one that is as far. Its
/// record may have stood still for another reason, and the nodes' answers come a block apart.
#[test]
fn a_node_is_not_left_for_one_that_is_only_as_far() {
    use chain::furthest;
    assert_eq!(furthest(&[(0, 1_020), (1, 1_020)], 0), Some((0, 1_020)));
    assert_eq!(furthest(&[(0, 1_020), (1, 1_020)], 1), Some((1, 1_020)));
    assert_eq!(
        furthest(&[(0, 1_020), (1, 1_020), (2, 1_020)], 1),
        Some((1, 1_020))
    );
    assert_eq!(furthest(&[(0, 1_003), (1, 1_020)], 0), Some((1, 1_020)));
    assert_eq!(furthest(&[(0, 1_021), (1, 1_020)], 1), Some((0, 1_021)));
    // The node asked first did not answer.
    assert_eq!(
        furthest(&[(1, 1_020), (2, 1_020)], 0).map(|x| x.1),
        Some(1_020)
    );
    assert_eq!(furthest(&[], 0), None);
}

/// Only when no node has the last confirmed block, and that for a while, everything stops.
/// The operator's `recover` lets the scan look again. The block is on the chain after all,
/// so the record goes on from it.
#[tokio::test]
async fn a_stop_after_a_false_reorganisation_is_lifted_without_a_gap() -> Result<()> {
    let mut f = Forked::new().await?;
    for fork in &f.forks {
        fork.store(990, SeqCst);
    }
    f.tip.store(1_010, SeqCst);
    let e = f.net.sync_once(100).await.unwrap_err().to_string();
    assert_eq!(e, "记录到的区块 1000 已不在链上");
    f.scan(patience(60, 60)).await;
    assert_eq!(f.flags()?, [false; 3], "not at once");
    assert_eq!(db::get::<bool>(&f.c, "health:BSC RPC")?, Some(false));
    f.scan(patience(60, 0)).await;
    assert_eq!(f.flags()?, [true; 3]);
    let alert = f.alert("暂停新开仓")?;
    assert!(alert.contains("predict-cluster recover"), "{alert}");
    let why = db::get::<String>(&f.c, "why:BSC RPC")?.unwrap();
    assert_eq!(why, "链重组停机中，等待人工解除");
    // Without the operator nothing moves, not even once the nodes agree again.
    f.forks[1].store(0, SeqCst);
    f.scan(patience(60, 0)).await;
    assert_eq!((f.height()?, f.flags()?), (1_000, [true; 3]));
    let refused = db::control(&f.c, db::Control::Resume).unwrap_err();
    assert!(refused.to_string().contains("recover"), "{refused}");
    // Asked without `yes`, the command only says what it would do.
    let told = db::write(&mut f.c, |c| request_recovery(c, false))?;
    assert!(told.contains("predict-cluster recover yes"), "{told}");
    f.scan(patience(60, 0)).await;
    assert_eq!((f.height()?, f.flags()?), (1_000, [true; 3]));
    db::write(&mut f.c, |c| request_recovery(c, true))?;
    f.scan(patience(60, 0)).await;
    // The scan goes on from where it was. Trading waits for the operator to resume it.
    assert_eq!((f.height()?, f.flags()?), (1_007, [false, true, true]));
    assert_eq!(db::get::<bool>(&f.c, "health:BSC RPC")?, Some(true));
    let alert = f.alert("链上记录")?;
    assert!(
        alert.contains("没有中断") && alert.contains("resume"),
        "{alert}"
    );
    let first = db::get::<i64>(&f.c, "first_snapshot")?.unwrap();
    assert_eq!(first, (f.base + 450 * 1_000) / 1000 * 1000);
    assert!(recorded(&f.c, first + 1, first + 1000)?);
    db::control(&f.c, db::Control::Resume)?;
    assert_eq!(f.flags()?, [false; 3]);
    assert!(db::write(&mut f.c, |c| request_recovery(c, true)).is_err());
    Ok(())
}

/// The last confirmed block is gone for good. `recover` starts the record again from the
/// newest confirmed block and keeps every setting.
#[tokio::test]
async fn a_stop_after_a_real_reorganisation_is_lifted_with_a_new_baseline() -> Result<()> {
    let mut f = Forked::new().await?;
    let (cfg, w, wallet) = (settings()?.0, f.w.clone(), f.w.accounts[0].address.clone());
    db::write(&mut f.c, |c| {
        let list = crate::follow::configured(&cfg, &w, false);
        crate::follow::adopt(c, &cfg, &w, &list, now())?;
        crate::follow::set_auto(c, true, now())?;
        c.execute("INSERT INTO provisional VALUES('early',1005,'0x01')", [])?;
        // A request made for an earlier stop does not lift this one: `reorg` clears it.
        db::put(c, "recover", &true)?;
        db::put(c, "proof:0xaa", &json!({"kept": true}))
    })?;
    for fork in &f.forks {
        fork.store(990, SeqCst);
    }
    f.tip.store(1_010, SeqCst);
    f.scan(patience(60, 0)).await;
    assert_eq!(f.flags()?, [true; 3]);
    let before = f.state()?;
    let accounts = Graph::load(&f.c, &f.w)?.accounts;
    assert!(!before.contains_key("recover"));
    f.tip.store(1_020, SeqCst);
    db::write(&mut f.c, |c| request_recovery(c, true))?;
    f.scan(patience(60, 0)).await;
    assert_eq!((f.height()?, f.flags()?), (1_017, [false, true, true]));
    let head = db::get::<Head>(&f.c, "head")?.unwrap();
    assert_eq!(head.hash, keccak("fork-1017"));
    let alert = f.alert("链上记录")?;
    for text in ["链重组停机已解除", "1001 到 1017", "resume"] {
        assert!(alert.contains(text), "{text}: {alert}");
    }
    // The fills and balances of the replaced blocks are gone, and rounds that were open
    // then are not traded.
    let waiting = "SELECT count(*) FROM provisional";
    assert_eq!(f.c.query_row(waiting, [], |r| r.get::<_, i64>(0))?, 0);
    assert_eq!(Graph::load(&f.c, &f.w)?.last_snapshot, Some(1_017));
    assert_eq!(f.net.cache.read().await.recorded_since, head.time);
    let tracked = format!("{}{wallet}", crate::monitor::TRACKED);
    assert_eq!(db::get::<i64>(&f.c, &tracked)?, Some(head.time));
    assert_eq!(Graph::load(&f.c, &f.w)?.accounts, accounts);
    // Nothing else has changed: the follow list, the settings and the orders are kept.
    let after = f.state()?;
    let changed = |key: &String| {
        ["head", "watch_graph", "reorg", "recover"].contains(&key.as_str())
            || [
                "health:",
                "why:",
                "outage:",
                "tracked:",
                "scan_gap:",
                "wallet_mon:",
            ]
            .iter()
            .any(|kind| key.starts_with(kind))
    };
    for key in before
        .keys()
        .chain(after.keys())
        .filter(|key| !changed(key))
    {
        assert_eq!(before.get(key), after.get(key), "{key}");
    }
    assert!(before.contains_key(crate::follow::IN_FORCE));
    // The operator resumes, and the scan goes on from there.
    db::control(&f.c, db::Control::Resume)?;
    f.tip.store(1_030, SeqCst);
    assert!(!f.net.sync_once(100).await?);
    assert_eq!((f.height()?, f.flags()?), (1_027, [false; 3]));
    Ok(())
}
#[tokio::test]
async fn compressed_reconnect_heartbeat_and_resubscribe() -> Result<()> {
    let (cfg, w) = settings()?;
    let tmp = tempfile::tempdir()?;
    let path = tmp.path().join("test.sqlite");
    let (listener, ws) = local_ws().await?;
    let net = Network::new(
        &path,
        cfg,
        w,
        ReadClients::local("http://127.0.0.1/".parse()?, ws.clone())?,
        vec![market()?],
    )?;
    let srv = tokio::spawn(async move {
        drop(upgrade(&listener, false).await?);
        for i in 0..2 {
            let mut server = upgrade(&listener, true).await?;
            let sub = server.next_frame().await?;
            let json: Value = serde_json::from_slice(sub.payload())?;
            assert_eq!(json["params"], json!(["predictOrderbook/77"]));
            server
                .send(Frame::text(
                    json!({"topic":"heartbeat","data":123}).to_string(),
                ))
                .await?;
            let heartbeat = server.next_frame().await?;
            assert_eq!(
                serde_json::from_slice::<Value>(heartbeat.payload())?,
                json!({"method":"heartbeat","data":123})
            );
            let data = json!({"marketId":77,"updateTimestampMs":now(),"asks":[[0.51,200]],"bids":[[0.49,100+i]]});
            server
                .send(Frame::text(
                    json!({"topic":"predictOrderbook/77","data":data}).to_string(),
                ))
                .await?;
            sleep(Duration::from_millis(30)).await;
        }
        Ok::<_, anyhow::Error>(())
    });
    assert!(socket::connect(ws, true, None).await.is_err());
    let client = net.clone();
    let handle = tokio::spawn(async move { client.book_loop().await });
    timeout(Duration::from_secs(8), srv).await???;
    handle.abort();
    net.flush_books().await?;
    let conn = db::open(&path)?;
    assert_eq!(
        conn.query_row("SELECT count(*) FROM books", [], |r| r.get::<_, i64>(0))?,
        2
    );
    Ok(())
}
/// The docs ask for the API key in the handshake, and the server reads only the first
/// topic of a subscribe, so every market needs a subscribe of its own.
#[tokio::test]
async fn book_feed_sends_the_key_and_subscribes_each_market_alone() -> Result<()> {
    let (cfg, w) = settings()?;
    let tmp = tempfile::tempdir()?;
    let (listener, ws) = local_ws().await?;
    let live = market()?;
    let mut next = live.clone();
    next.id = "78".into();
    (next.start, next.end) = (live.end, live.end + 300_000);
    next.tokens = [("781", Direction::U), ("782", Direction::D)]
        .into_iter()
        .map(|(token, d)| (token.to_owned(), d))
        .collect();
    let net = Network::new(
        &tmp.path().join("test.sqlite"),
        cfg,
        w,
        ReadClients::local("http://127.0.0.1/".parse()?, ws)?,
        vec![live, next],
    )?;
    let srv = tokio::spawn(async move {
        let (mut server, handshake) = upgrade_seen(&listener, true).await?;
        assert!(
            handshake.lines().any(|l| l == "x-api-key: local-only"),
            "{handshake}"
        );
        let mut subscribed = vec![];
        for _ in 0..2 {
            let frame = server.next_frame().await?;
            let sub: Value = serde_json::from_slice(frame.payload())?;
            assert_eq!(sub["method"], "subscribe");
            subscribed.push((sub["requestId"].clone(), sub["params"].clone()));
        }
        assert_eq!(
            subscribed,
            [
                (json!(1), json!(["predictOrderbook/77"])),
                (json!(2), json!(["predictOrderbook/78"]))
            ]
        );
        let data = json!({"marketId":78,"updateTimestampMs":now(),"asks":[[0.51,200]],"bids":[[0.49,100]]});
        for msg in [
            json!({"type":"M","topic":"predictOrderbook/78","data":data}),
            // A refused subscribe ends the session.
            json!({"type":"R","requestId":2,"success":false,"error":{"code":"invalid_topic"}}),
        ] {
            server.send(Frame::text(msg.to_string())).await?;
        }
        Ok::<_, anyhow::Error>(server)
    });
    let ids = BTreeSet::from(["77".to_owned(), "78".to_owned()]);
    let ended = timeout(Duration::from_secs(8), net.book_session(&ids)).await?;
    assert!(format!("{:#}", ended.unwrap_err()).contains("订阅被拒绝"));
    let _server = timeout(Duration::from_secs(8), srv).await???;
    assert!(net.cache.read().await.books.contains_key("78"));
    Ok(())
}
/// Markets roll over every period. The connection stays open: the new market is
/// subscribed, the one that ended is left, and the book of the market that stays is kept.
#[tokio::test]
async fn a_rollover_changes_the_subscriptions_on_the_open_connection() -> Result<()> {
    let (cfg, w) = settings()?;
    let tmp = tempfile::tempdir()?;
    let (listener, ws) = local_ws().await?;
    let live = market()?;
    let mut next = live.clone();
    next.id = "78".into();
    (next.start, next.end) = (live.end, live.end + 300_000);
    let tokens = |id: &str| {
        [("1", Direction::U), ("2", Direction::D)]
            .into_iter()
            .map(|(n, d)| (format!("{id}{n}"), d))
            .collect()
    };
    next.tokens = tokens("78");
    let mut after = next.clone();
    after.id = "79".into();
    after.tokens = tokens("79");
    let net = Network::new(
        &tmp.path().join("test.sqlite"),
        cfg,
        w,
        ReadClients::local("http://127.0.0.1/".parse()?, ws)?,
        vec![live, next],
    )?;
    let book = |id: u32| {
        let data = json!({"marketId":id,"updateTimestampMs":now(),"asks":[[0.51,200]],"bids":[[0.49,100]]});
        Frame::text(json!({"topic":format!("predictOrderbook/{id}"),"data":data}).to_string())
    };
    let srv = tokio::spawn(async move {
        let mut server = upgrade(&listener, true).await?;
        let mut requests = vec![];
        for _ in 0..4 {
            if requests.len() == 2 {
                for id in [77, 78] {
                    server.send(book(id)).await?;
                }
            }
            let frame = server.next_frame().await?;
            let sub: Value = serde_json::from_slice(frame.payload())?;
            requests.push((
                sub["method"].clone(),
                sub["requestId"].clone(),
                sub["params"].clone(),
            ));
        }
        assert_eq!(
            requests,
            [
                (json!("subscribe"), json!(1), json!(["predictOrderbook/77"])),
                (json!("subscribe"), json!(2), json!(["predictOrderbook/78"])),
                (json!("subscribe"), json!(3), json!(["predictOrderbook/79"])),
                (
                    json!("unsubscribe"),
                    json!(4),
                    json!(["predictOrderbook/77"])
                ),
            ]
        );
        // An update for the market just left can still be on its way.
        for id in [77, 79] {
            server.send(book(id)).await?;
        }
        // The client never came back on another connection.
        assert!(
            timeout(Duration::from_millis(300), listener.accept())
                .await
                .is_err()
        );
        Ok::<_, anyhow::Error>(server)
    });
    let client = net.clone();
    let handle = tokio::spawn(async move { client.book_loop().await });
    books_held(&net, &["77", "78"]).await?;
    let kept = net.cache.read().await.books["78"].time;
    {
        let mut cache = net.cache.write().await;
        cache.markets.get_mut("77").context("市场")?.end = now() - 1;
        cache.markets.insert(after.id.clone(), after);
    }
    books_held(&net, &["78", "79"]).await?;
    let _server = timeout(Duration::from_secs(8), srv).await???;
    handle.abort();
    let cache = net.cache.read().await;
    assert!(!cache.books.contains_key("77"));
    assert_eq!(cache.books["78"].time, kept);
    Ok(())
}
async fn books_held(net: &Network, ids: &[&str]) -> Result<()> {
    timeout(Duration::from_secs(8), async {
        loop {
            if ids.iter().all(|id| {
                net.cache
                    .try_read()
                    .is_ok_and(|c| c.books.contains_key(*id))
            }) {
                return;
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await?;
    Ok(())
}
#[tokio::test]
async fn book_archive_shares_commits_and_bounds_its_queue() -> Result<()> {
    let (cfg, w) = settings()?;
    let tmp = tempfile::tempdir()?;
    let path = tmp.path().join("test.sqlite");
    let net = Network::new(
        &path,
        cfg,
        w,
        ReadClients::local("http://127.0.0.1/".parse()?, local_ws().await?.1)?,
        vec![market()?],
    )?;
    let conn = db::open(&path)?;
    let rows = |c: &rusqlite::Connection| -> Result<Vec<(i64, String)>> {
        let mut q = c.prepare("SELECT time_ms,snapshot FROM books ORDER BY rowid")?;
        let out = q
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(out)
    };
    let start = now() - 60_000;
    let book = |i: usize| -> Result<Book> {
        Book::parse(&json!({"updateTimestampMs":start + i as i64,
            "asks":[[0.51,200]],"bids":[[0.49,100+i]]}))
    };
    // Updates reach memory at once and the table only with the next commit.
    for i in 0..3 {
        net.snapshot_book("77", book(i)?).await?;
    }
    assert_eq!(net.cache.read().await.books["77"].time, start + 2);
    assert!(rows(&conn)?.is_empty());
    // An unchanged book is still not stored twice.
    net.snapshot_book("77", book(2)?).await?;
    net.flush_books().await?;
    let stored = rows(&conn)?;
    assert_eq!(
        stored.iter().map(|r| r.0).collect::<Vec<_>>(),
        [start, start + 1, start + 2]
    );
    assert_eq!(stored[1].1, serde_json::to_string(&book(1)?)?);
    // The loop commits on its own after a short wait.
    let archiver = net.clone();
    let task = tokio::spawn(async move { archiver.archive_loop().await });
    net.snapshot_book("77", book(3)?).await?;
    timeout(Duration::from_secs(5), async {
        while rows(&conn)?.len() < 4 {
            sleep(Duration::from_millis(10)).await;
        }
        Ok::<_, anyhow::Error>(())
    })
    .await??;
    task.abort();
    assert!(task.await.is_err_and(|e| e.is_cancelled()));
    // A writer that falls behind makes the feed wait instead of queueing without bound.
    for i in 4..4 + predict::ARCHIVE_BACKLOG {
        net.snapshot_book("77", book(i)?).await?;
    }
    assert_eq!(rows(&conn)?.len(), 4 + predict::ARCHIVE_BACKLOG);
    assert!(net.archive.take().is_empty());
    Ok(())
}

#[tokio::test]
async fn compact_book_archive_mode_keeps_latest_snapshot_per_market() -> Result<()> {
    let (cfg, w) = settings()?;
    let tmp = tempfile::tempdir()?;
    let path = tmp.path().join("compact_books.sqlite");
    let net = Network::new(
        &path,
        cfg,
        w,
        ReadClients::local("http://127.0.0.1/".parse()?, local_ws().await?.1)?,
        vec![market()?],
    )?;
    net.set_full_book_archive(false);
    let conn = db::open(&path)?;
    let start = now() - 60_000;
    let mk_book = |i: usize| -> Result<Book> {
        Book::parse(&json!({
            "updateTimestampMs": start + i as i64,
            "asks": [[0.51, 200]],
            "bids": [[0.49, 100 + i]]
        }))
    };

    // 20 rapid updates within <2s on market "77" + 5 on "78":
    // Memory cache gets EVERY tick immediately; SQLite keeps at most 1 row per market.
    for i in 0..20 {
        net.snapshot_book("77", mk_book(i)?).await?;
    }
    for i in 0..5 {
        net.snapshot_book("78", mk_book(i)?).await?;
    }
    assert_eq!(net.cache.read().await.books["77"].time, start + 19);
    assert_eq!(net.cache.read().await.books["78"].time, start + 4);
    net.flush_books().await?;
    let c77: i64 = conn.query_row("SELECT count(*) FROM books WHERE market='77'", [], |r| {
        r.get(0)
    })?;
    let c78: i64 = conn.query_row("SELECT count(*) FROM books WHERE market='78'", [], |r| {
        r.get(0)
    })?;
    assert_eq!(
        c77, 1,
        "compact mode must keep only 1 snapshot for market 77"
    );
    assert_eq!(
        c78, 1,
        "compact mode must keep only 1 snapshot for market 78"
    );

    // Simulate a later tick after the 2s sample window: replaces market 77's single row cleanly!
    net.archive
        .last_sampled
        .lock()
        .unwrap()
        .insert("77".into(), 0);
    net.snapshot_book("77", mk_book(25)?).await?;
    net.flush_books().await?;
    let (cnt_after, latest_ts): (i64, i64) = conn.query_row(
        "SELECT count(*), max(time_ms) FROM books WHERE market='77'",
        [],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    assert_eq!(
        cnt_after, 1,
        "later snapshot must replace rather than append"
    );
    assert_eq!(latest_ts, start + 25);
    Ok(())
}

#[tokio::test]
async fn rest_overlap_same_millisecond_late_pages_and_dynamic_market_metadata() -> Result<()> {
    let (cfg, w) = settings()?;
    let m = market()?;
    let up = m
        .tokens
        .iter()
        .find(|(_, d)| **d == Direction::U)
        .unwrap()
        .0;
    let down = m
        .tokens
        .iter()
        .find(|(_, d)| **d == Direction::D)
        .unwrap()
        .0;
    let info = json!({"id":77,"asset":"BTC","startTime":m.start,"endTime":m.end,
        "outcomes":[{"name":"Up","onChainId":up,"indexSet":1},{"name":"Down","onChainId":down,"indexSet":2}],
        "decimalPrecision":2,"feeRateBps":110,"feeExponent":1,"minOrderSize":"0.1","minOrderValue":"1",
        "status":"OPEN","isNegRisk":false,"isYieldBearing":false});
    assert_eq!(predict::discover(&info, &cfg, now())?.fee_rate_bps, 110);
    let mut wrong = info.clone();
    wrong["asset"] = json!("WBTC");
    assert!(predict::discover(&wrong, &cfg, now()).is_err());
    wrong["asset"] = json!("BTC");
    wrong["endTime"] = json!(m.end + 1);
    assert!(predict::discover(&wrong, &cfg, now()).is_err());
    let key = w.accounts[0].address.clone();
    let trader = key.clone();
    let time = now();
    let seen = Arc::new(AtomicU64::new(0));
    let requests = seen.clone();
    let mock=Mock::start(move|path,_|{
        if path.starts_with("GET /v2/orders/matches"){return (200,json!({"data":[]}))}
        assert!(path.starts_with("GET /v1/"));
        if path.contains("orderbook"){return (200,json!({"data":{"marketId":77,"updateTimestampMs":now(),"bids":[["0.44",1]],"asks":[["0.48",1]]}}))}
        if path.contains("markets/77"){return (200,json!({"data":info}))}
        assert!(path.contains("marketId=77")||path.contains("signerAddress="));
        let row=|id:u64,t:i64|json!({"marketId":77,"id":id,"createdAt":t,"transactionHash":keccak("tx"),
            "taker":{"signer":trader,"quoteType":"Bid","outcome":"Up","amount":"100","hash":keccak("o"),"price":"0.57","fee":"0"},"makers":[]});
        let n=requests.fetch_add(1,SeqCst);
        if path.contains("after=next"){
            if n==1{return (200,json!({"data":[row(2,time)]}))}
            return (200,json!({"data":[row(2,time),row(3,time-1000)]}))
        }
        (200,json!({"cursor":"next","data":[row(1,time)]}))
    }).await?;
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("state");
    let net = Network::new(
        &path,
        cfg,
        w,
        ReadClients::local(mock.url.clone(), local_ws().await?.1)?,
        vec![m.clone()],
    )?;
    net.refresh_one(m.clone()).await?;
    assert_eq!(net.cache.read().await.books["77"].bids[0].0, amount("0.44"));
    assert_eq!(net.cache.read().await.markets["77"].fee_rate_bps, 110);
    net.scan(Some(&m), None).await?;
    net.scan(Some(&m), None).await?;
    net.scan(None, Some(&key)).await?;
    assert_eq!(seen.load(SeqCst), 6);
    let db = db::open(&path)?;
    assert_eq!(
        db.query_row("SELECT rest_qty FROM totals", [], |r| r.get::<_, String>(0))?,
        "300"
    );
    assert_eq!(
        db.query_row("SELECT count(*) FROM raw WHERE source='signer'", [], |r| {
            r.get::<_, i64>(0)
        })?,
        3
    );
    assert_eq!(
        db.query_row("SELECT count(*) FROM intents", [], |r| r.get::<_, i64>(0))?,
        0
    );
    assert_eq!(crate::matches::check_due(&db, time + 90_000)?, 1);
    assert!(db::flag(&db, "lock:77")?);
    Ok(())
}

/// The first time an account is asked for, its last trade is wanted however old it is. From
/// then on only what is newer is asked for, page by page, and a market always. Until both
/// lists of an account have been read, nothing is left out. What comes is stored without the
/// rest of the row. A service that does not take the filter is asked without it.
#[tokio::test]
async fn an_account_that_was_read_is_asked_only_for_what_is_new() -> Result<()> {
    let (cfg, w) = settings()?;
    let m = market()?;
    let who = w.accounts[0].address.clone();
    let asked = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
    let trades = Arc::new(std::sync::Mutex::new(vec![now() - 86_400_000]));
    // Whether the newer service is down, and whether the filter is refused.
    let (down, refuses) = (
        Arc::new(AtomicBool::new(true)),
        Arc::new(AtomicBool::new(false)),
    );
    let (heard, have, v2, strict) = (asked.clone(), trades.clone(), down.clone(), refuses.clone());
    let signer = who.clone();
    let quotes = AtomicU64::new(0);
    let mock = Mock::start(move |line, _| {
        let path = line.split_whitespace().nth(1).unwrap_or_default().to_owned();
        let of = |key: &str| {
            let (_, query) = path.split_once('?')?;
            let all = query.split('&').filter_map(|kv| kv.split_once('='));
            all.filter(|(k, _)| *k == key).map(|(_, v)| v.to_owned()).next()
        };
        heard.lock().unwrap().push(path.clone());
        if path.starts_with("/v2/") {
            return if v2.load(SeqCst) { (500, json!({})) } else { (200, json!({"data": []})) };
        }
        let newer = of("executedAfter").map(|t| t.parse::<i64>().unwrap());
        if strict.load(SeqCst) && newer.is_some() {
            return (400, json!({"success": false}));
        }
        // A row has the best offers of the moment, so that no two readings of it are the same.
        let best = json!({"price": "0.5", "size": quotes.fetch_add(1, SeqCst)});
        let outcome = json!({"name": "Up", "indexSet": 1, "bestBid": best});
        let row = |t: i64| json!({"market": {"id": 77, "description": "x".repeat(3_000)}, "executedAt": t,
            "transactionHash": keccak(format!("tx{t}")), "amountFilled": "100", "priceExecuted": "0.5",
            "taker": {"signer": signer, "quoteType": "Bid", "outcome": outcome, "amount": "100",
                "hash": keccak(format!("o{t}")), "price": "0.57", "fee": "0"},
            "makers": [{"signer": format!("0x{:040x}", 5), "pad": "y".repeat(3_000)}]});
        // The newest first, two to a page.
        let mut all = have.lock().unwrap().clone();
        all.sort_by_key(|t| std::cmp::Reverse(*t));
        all.retain(|t| newer.is_none_or(|from| *t > from));
        let from: usize = of("after").map_or(0, |n| n.parse().unwrap());
        let page: Vec<Value> = all.iter().skip(from).take(2).map(|t| row(*t)).collect();
        let next = (all.len() > from + 2).then(|| (from + 2).to_string());
        (200, json!({"data": page, "cursor": next}))
    })
    .await?;
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("state");
    let clients = ReadClients::local(mock.url.clone(), local_ws().await?.1)?;
    let net = Network::new(&path, cfg.clone(), w, clients, vec![m.clone()])?;
    let c = db::open(&path)?;
    let last = |key: &str| db::get::<i64>(&c, &format!("{key}:{who}"));
    // The requests since the last look, and the time that each asked for something after.
    let since = || -> Vec<(bool, Option<i64>, bool)> {
        let all = std::mem::take(&mut *asked.lock().unwrap());
        all.iter()
            .map(|p| {
                let time = p.split("executedAfter=").nth(1);
                let time = time.map(|t| t.split('&').next().unwrap().parse().unwrap());
                (p.starts_with("/v2/"), time, p.contains("&after="))
            })
            .collect()
    };
    let old = trades.lock().unwrap()[0];

    // The other service fails: the account has not been read to the end.
    assert!(net.scan(None, Some(&who)).await.is_err());
    assert_eq!(since(), [(false, None, false), (true, None, false)]);
    assert_eq!(
        (last("last_bet_api")?, last("bet_backfilled")?),
        (Some(old), None)
    );
    down.store(false, SeqCst);
    net.scan(None, Some(&who)).await?;
    assert_eq!(since(), [(false, None, false), (true, None, false)]);
    assert!(last("bet_backfilled")?.is_some());

    // Nothing has happened since: both are asked for what is newer than the last reading,
    // less the time in which a trade can come late.
    let read = now();
    net.scan(None, Some(&who)).await?;
    let calls = since();
    assert_eq!(calls.iter().map(|x| x.0).collect::<Vec<_>>(), [false, true]);
    for (_, time, _) in &calls {
        let late = read - time.context("no filter")?;
        assert!(
            (cfg.overlap_ms..cfg.overlap_ms + 8_000).contains(&late),
            "{late}"
        );
    }
    assert_eq!(last("last_bet_api")?, Some(old));

    // Three new trades on two pages. The filter stays on the second.
    let t = now();
    trades.lock().unwrap().extend([t - 3, t - 2, t - 1]);
    net.scan(None, Some(&who)).await?;
    let calls = since();
    assert_eq!(
        calls.iter().map(|x| (x.0, x.2)).collect::<Vec<_>>(),
        [(false, false), (false, true), (true, false)]
    );
    assert!(calls[0].1.is_some() && calls[0].1 == calls[1].1);
    assert_eq!(last("last_bet_api")?, Some(t - 1));
    // Each is stored once, however often it is read within the overlap, and is short.
    for _ in 0..2 {
        let (n, longest): (i64, i64) = c.query_row(
            "SELECT count(*),max(length(payload)) FROM raw WHERE source='signer'",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        assert!(n == 3 && longest < 700, "{n} {longest}");
        net.scan(None, Some(&who)).await?;
        assert_eq!(since().len(), 3);
    }

    // A market is asked for in that way from the first time on.
    net.scan(Some(&m), None).await?;
    let calls = since();
    let from = m.start.min(read) - cfg.overlap_ms - 1;
    assert!(
        calls
            .iter()
            .all(|x| x.1.is_some_and(|t| (from..from + 8_000).contains(&t))),
        "{calls:?}"
    );
    let legs = || -> Result<i64> {
        Ok(
            c.query_row("SELECT count(*) FROM raw WHERE source='rest'", [], |r| {
                r.get(0)
            })?,
        )
    };
    assert_eq!(legs()?, 3);

    // The filter is not taken. The list is read all the same, and nothing is stored twice.
    refuses.store(true, SeqCst);
    net.scan(Some(&m), None).await?;
    let calls = since();
    assert!(
        calls[0].1.is_some() && calls[1..].iter().all(|x| x.1.is_none()),
        "{calls:?}"
    );
    assert_eq!(calls.len(), 3);
    assert_eq!(legs()?, 3);
    assert!(!db::flag(&c, "lock:77")?);
    Ok(())
}

/// How 2026-12-19 went: an address is added in Telegram while a market runs. The next REST
/// scan of the market lists its fill from 20 s before, which the chain sync never fetched:
/// the market stays open. A later fill that only REST shows still freezes it.
#[tokio::test]
async fn an_address_added_mid_market_leaves_the_market_open() -> Result<()> {
    let (cfg, w) = settings()?;
    let m = market()?;
    let added = format!("0x{:040x}", 0xadd);
    let time = now();
    let later = Arc::new(AtomicBool::new(false));
    let (late, signer) = (later.clone(), added.clone());
    let mock = Mock::start(move |path, _| {
        assert!(path.contains("marketId=77"), "{path}");
        let row = |id: u64, t: i64| json!({"marketId":77,"id":id,"executedAt":t,"transactionHash":keccak(format!("tx{id}")),
            "taker":{"signer":signer,"quoteType":"Bid","outcome":"Up","amount":"100","hash":keccak(format!("o{id}")),"price":"0.57","fee":"0"},"makers":[]});
        let mut rows = vec![row(1, time - 20_000)];
        if late.load(SeqCst) {
            rows.push(row(2, time + 15_000));
        }
        (200, json!({"data":rows}))
    })
    .await?;
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("state");
    let net = Network::new(
        &path,
        cfg.clone(),
        w.clone(),
        ReadClients::local(mock.url.clone(), local_ws().await?.1)?,
        vec![m.clone()],
    )?;
    let mut c = db::open(&path)?;
    db::write(&mut c, |c| {
        // A running bot: the list is in the ledger and the chain sync has saved its graph.
        crate::follow::adopt(
            c,
            &cfg,
            &w,
            &crate::follow::configured(&cfg, &w, true),
            time,
        )?;
        Graph::load(c, &w)?.save(c)?;
        let item = crate::follow::Item {
            address: added.clone(),
            follow: true,
            name: String::new(),
        };
        crate::follow::change(c, &cfg, &w, &[item], crate::follow::By::Telegram(1), now())
    })?;
    // The next sync or review hands the feeds the new wallet.
    net.cache.write().await.wallets(&w, &Graph::load(&c, &w)?);
    net.scan(Some(&m), None).await?;
    assert_eq!(crate::matches::check_due(&c, now() + 90_000)?, 0);
    assert!(!db::flag(&c, "lock:77")?);
    later.store(true, SeqCst);
    net.scan(Some(&m), None).await?;
    assert_eq!(crate::matches::check_due(&c, now() + 90_000)?, 1);
    assert!(db::flag(&c, "lock:77")?);
    Ok(())
}

/// A deleted wallet's fills are read by neither side, and each side stops at another fill.
/// Deleting it, or restoring it while the market runs, must not freeze that market: the
/// totals of the time it was away say nothing about a missed log.
#[tokio::test]
async fn deleting_and_restoring_a_wallet_mid_market_leaves_the_market_open() -> Result<()> {
    let (cfg, w) = settings()?;
    let m = market()?;
    let wallet = w.accounts[0].address.clone();
    let time = now();
    let later = Arc::new(AtomicBool::new(false));
    let (late, signer) = (later.clone(), wallet.clone());
    let mock = Mock::start(move |path, _| {
        assert!(path.contains("marketId=77"), "{path}");
        let row = |id: u64, t: i64| json!({"marketId":77,"id":id,"executedAt":t,"transactionHash":keccak(format!("tx{id}")),
            "taker":{"signer":signer,"quoteType":"Bid","outcome":"Up","amount":"100","hash":keccak(format!("o{id}")),"price":"0.57","fee":"0"},"makers":[]});
        // The first fill was made while the wallet was deleted.
        let mut rows = vec![row(1, time - 20_000)];
        if late.load(SeqCst) {
            rows.push(row(2, time + 15_000));
        }
        (200, json!({"data":rows}))
    })
    .await?;
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("state");
    let net = Network::new(
        &path,
        cfg.clone(),
        w.clone(),
        ReadClients::local(mock.url.clone(), local_ws().await?.1)?,
        vec![m.clone()],
    )?;
    let mut c = db::open(&path)?;
    let by = crate::follow::By::Web;
    db::write(&mut c, |c| {
        crate::follow::adopt(
            c,
            &cfg,
            &w,
            &crate::follow::configured(&cfg, &w, false),
            time,
        )?;
        // Watched for an hour already.
        Graph::load(c, &w)?.save(c)?;
        db::put(
            c,
            &format!("{}{wallet}", crate::monitor::TRACKED),
            &(time - 3_600_000),
        )?;
        // The chain side took a fill of the wallet just before the owner deleted it. REST
        // will never add its half: the wallet is no target any more when that scan runs.
        let mut seen = crate::protocol::Fill {
            id: format!("56:{}:1", keccak("before")),
            block: 11,
            index: 1,
            tx: keccak("before"),
            time: time - 40_000,
            market: m.id.clone(),
            wallet: wallet.clone(),
            hash: keccak("order-before"),
            dir: Direction::U,
            side: crate::protocol::Side::Buy,
            taker: true,
            cash: amount("57"),
            qty: amount("100"),
            fee: ZERO,
            fee_in_cash: false,
        };
        crate::matches::chain(c, &seen, time - 10_000)?;
        let revision = crate::follow::revision(c, &cfg, &w)?;
        crate::follow::delete_accounts_checked(
            c,
            &cfg,
            &w,
            std::slice::from_ref(&wallet),
            by,
            time - 30_000,
            &revision,
        )?;
        assert_eq!(crate::matches::check_due(c, time)?, 0);
        // The same difference of a wallet that is still watched does freeze the market.
        seen.wallet = w.accounts[1].address.clone();
        crate::matches::chain(c, &seen, time - 10_000)?;
        assert_eq!(crate::matches::check_due(c, time)?, 1);
        c.execute("DELETE FROM kv WHERE key='lock:77'", [])?;
        // Restored, the wallet is tracked from now.
        let revision = crate::follow::revision(c, &cfg, &w)?;
        crate::follow::restore_deleted_checked(
            c,
            &cfg,
            &w,
            std::slice::from_ref(&wallet),
            by,
            time,
            &revision,
        )?;
        Ok(())
    })?;
    assert!(!db::flag(&c, "lock:77")?);
    net.cache.write().await.wallets(&w, &Graph::load(&c, &w)?);
    // REST lists the fill it made while deleted. The chain side has none of it.
    net.scan(Some(&m), None).await?;
    assert_eq!(crate::matches::check_due(&c, now() + 90_000)?, 0);
    assert!(!db::flag(&c, "lock:77")?);
    // A fill after the restore that only REST shows still freezes the market.
    later.store(true, SeqCst);
    net.scan(Some(&m), None).await?;
    assert_eq!(crate::matches::check_due(&c, now() + 90_000)?, 1);
    assert!(db::flag(&c, "lock:77")?);
    Ok(())
}

/// A page of matches is written in one commit. A row that cannot be recorded stops the
/// scan there: rows before it are kept, it leaves only its archive and the market lock.
#[tokio::test]
async fn a_rest_page_keeps_the_rows_before_an_unmappable_one() -> Result<()> {
    let (cfg, w) = settings()?;
    let m = market()?;
    let trader = w.accounts[0].address.clone();
    let time = now();
    let mock = Mock::start(move |path, _| {
        assert!(path.contains("marketId=77"), "{path}");
        let row = |id: u64, tx: u64, amount: &str| json!({"marketId":77,"id":id,"createdAt":time,"transactionHash":keccak(format!("tx{tx}")),
            "taker":{"signer":trader,"quoteType":"Bid","outcome":"Up","amount":amount,"hash":keccak(format!("o{tx}")),"price":"0.57","fee":"0"},"makers":[]});
        // The third row repeats the order of the second. Its leg is archived before the
        // total overflows, and must not stay behind.
        let page = [row(1, 1, "100"), row(2, 2, "100"), row(3, 2, &u128::MAX.to_string()), row(4, 4, "100")];
        (200, json!({"data":page}))
    })
    .await?;
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("state");
    let net = Network::new(
        &path,
        cfg,
        w,
        ReadClients::local(mock.url.clone(), local_ws().await?.1)?,
        vec![m.clone()],
    )?;
    let e = net.scan(Some(&m), None).await.unwrap_err();
    assert_eq!(e.to_string(), "成交腿字段不可验证");
    let db = db::open(&path)?;
    let count = |source: &str| {
        db.query_row("SELECT count(*) FROM raw WHERE source=?", [source], |r| {
            r.get::<_, i64>(0)
        })
    };
    assert_eq!((count("rest")?, count("unverified")?), (2, 1));
    let totals: Vec<String> = db
        .prepare("SELECT rest_qty FROM totals ORDER BY rest_qty")?
        .query_map([], |r| r.get(0))?
        .collect::<rusqlite::Result<_>>()?;
    assert_eq!(totals, ["100", "100"]);
    assert!(db::flag(&db, "lock:77")?);
    assert_eq!(db::get::<i64>(&db, "cursor:marketId:77")?, None);
    Ok(())
}

#[tokio::test]
async fn wss_fill_followed_by_confirmed_logs_executes_once_and_a_revoked_one_freezes_its_round()
-> Result<()> {
    let (mut cfg, w) = settings()?;
    cfg.expiry = 30_000;
    cfg.book_age = 30_000;
    let m = market()?;
    let t = now();
    let up = m
        .tokens
        .iter()
        .find(|(_, d)| **d == Direction::U)
        .unwrap()
        .0
        .parse::<ethnum::U256>()?;
    let log = |n: u64| {
        json!({
            "blockNumber":format!("0x{n:x}"),"logIndex":"0x1","address":EXCHANGES[0],"blockHash":keccak(n.to_string()),"transactionHash":keccak(format!("trade-{n}")),
            "topics":[*FILLED,keccak("o"),topic_address(&w.accounts[0].address),topic_address(EXCHANGES[0])],
            "data":format!("0x{:064x}{:064x}{:064x}{:064x}{:064x}",0,up,amount("500").0,amount("1000").0,0)
        })
    };
    let trade = log(11);
    let later = log(12);
    let sale = |index: u64| {
        let mut row = trade.clone();
        row["logIndex"] = json!(format!("0x{index:x}"));
        row["transactionHash"] = json!(keccak(format!("sale-{index}")));
        row["topics"][1] = json!(keccak("same-sell-order"));
        row["data"] = json!(format!(
            "0x{up:064x}{:064x}{:064x}{:064x}{:064x}",
            0,
            amount("200").0,
            amount("100").0,
            0
        ));
        row
    };
    let part_a = sale(2);
    let part_b = sale(3);
    let rows = vec![trade.clone(), part_a.clone(), part_b.clone()];
    let n = Arc::new(AtomicU64::new(10));
    let height = n.clone();
    let asked = Arc::new(AtomicU64::new(0));
    let lagging = asked.clone();
    let replaced = Arc::new(AtomicBool::new(false));
    let other = replaced.clone();
    let mock = Mock::start(move |_, v| {
        let p = &v["params"];
        match v["method"].as_str().unwrap() {
            "eth_blockNumber" => rpc(json!(format!("0x{:x}", height.load(SeqCst)))),
            "eth_getBlockByNumber" => {
                let number = hex_height(p[0].as_str().unwrap()).unwrap();
                // The HTTPS node learns of block 11 a moment after the WebSocket announces it.
                if number == 11 && lagging.fetch_add(1, SeqCst) < 2 {
                    return rpc(Value::Null);
                }
                let mut header = block(number, t);
                if number == 12 && other.load(SeqCst) {
                    header["hash"] = json!(keccak("replacement"));
                }
                rpc(header)
            }
            "eth_getLogs" => rpc(filter_logs(&p[0], &rows)),
            "eth_call" if p[0]["data"].as_str().unwrap().starts_with("0x4e1273f4") => {
                assert_eq!(p[1], "0xa");
                rpc(json!(format!(
                    "0x{:064x}{:064x}{}",
                    32,
                    26,
                    "0".repeat(26 * 64)
                )))
            }
            "eth_call" => rpc(json!(format!("0x{:064x}", 0))),
            _ => panic!("unexpected read"),
        }
    })
    .await?;
    let (listener, ws) = local_ws().await?;
    let tmp = tempfile::tempdir()?;
    let path = tmp.path().join("test.sqlite");
    let net = Network::new(
        &path,
        cfg,
        w,
        ReadClients::local(mock.url.clone(), ws)?,
        vec![m.clone()],
    )?;
    let initial = Head {
        height: 10,
        hash: keccak("10"),
        time: t - 120_000,
    };
    let c = db::open(&path)?;
    db::put(&c, "head", &initial)?;
    db::put(&c, "cursor:marketId:77", &t)?;
    net.positions_once().await?;
    net.mark_once().await?;
    let report = db::get::<Value>(&c, "balance_report")?.unwrap();
    let entry = report
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["address"] == net.watch.accounts[0].address)
        .unwrap();
    assert_eq!(entry["markets"][0]["block"], 10);
    assert_eq!(entry["tracked_position_value"], "0");
    db::put(&c, "health:BSC RPC", &true)?;
    {
        let mut cache = net.cache.write().await;
        cache.checkpoint = 10;
        cache.recorded_since = initial.time;
        cache.book(
            "77",
            crate::protocol::Book {
                time: t,
                bids: vec![(amount("0.49"), amount("20"))],
                asks: vec![(amount("0.51"), amount("20"))],
            },
        );
    }
    let srv = tokio::spawn(async move {
        let mut s = upgrade(&listener, false).await?;
        for i in 1..=5 {
            let req: Value = serde_json::from_slice(s.next_frame().await?.payload())?;
            assert_eq!(req["id"], i);
            let result = if i == 1 {
                assert_eq!(req["method"], "eth_chainId");
                "0x38".into()
            } else {
                assert_eq!(req["method"], "eth_subscribe");
                format!("sub{i}")
            };
            s.send(Frame::text(json!({"id":i,"result":result}).to_string()))
                .await?;
        }
        for row in [&trade, &trade, &part_a, &part_a, &part_b, &later] {
            s.send(Frame::text(
                json!({"method":"eth_subscription","params":{"subscription":"sub2","result":row}})
                    .to_string(),
            ))
            .await?;
        }
        sleep(Duration::from_millis(100)).await;
        Ok::<_, anyhow::Error>(())
    });
    assert!(
        timeout(Duration::from_secs(8), net.chain_session(0))
            .await?
            .is_err()
    );
    srv.await??;
    assert_eq!(asked.load(SeqCst), 3);
    let count = || c.query_row("SELECT count(*) FROM intents", [], |r| r.get::<_, i64>(0));
    assert_eq!(count()?, 2);
    assert_eq!(
        c.query_row("SELECT count(*) FROM raw WHERE source='chain'", [], |r| r
            .get::<_, i64>(
            0
        ))?,
        4
    );
    assert_eq!(
        c.query_row(
            "SELECT count(*) FROM decisions WHERE reason='SELL'",
            [],
            |r| r.get::<_, i64>(0)
        )?,
        1
    );
    // Each realtime fill keeps its stages for review: the block time to the millisecond,
    // the header check and the hand-off to the decision, in that order.
    let mut q = c.prepare(
        "SELECT d.observed_ms,d.decided_ms,t.block_ms,t.header_ms,t.flush_ms
         FROM decisions d JOIN timings t ON t.id=d.id WHERE d.history=0",
    )?;
    let stages = q
        .query_map([], |r| {
            Ok([r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?])
        })?
        .collect::<rusqlite::Result<Vec<[i64; 5]>>>()?;
    // The buy, the sell made of two fills, and the later fill in block 12.
    assert_eq!(stages.len(), 3);
    for [observed, decided, block, header, flushed] in stages {
        assert_eq!(block, t);
        assert!(observed <= header && header <= flushed && flushed <= decided);
    }
    // The two fills of one sell share the stages of the first, whichever id the decision took.
    let parts = [
        format!("56:{}:2", keccak("sale-2")),
        format!("56:{}:3", keccak("sale-3")),
    ];
    let mut q = c.prepare("SELECT block_ms,header_ms,flush_ms FROM timings WHERE id=?")?;
    let shared = parts
        .iter()
        .map(|id| q.query_row([id], |r| Ok([r.get(0)?, r.get(1)?, r.get(2)?])))
        .collect::<rusqlite::Result<Vec<[i64; 3]>>>()?;
    assert_eq!(shared[0], shared[1]);
    assert_eq!(
        c.query_row("SELECT count(*) FROM timings", [], |r| r.get::<_, i64>(0))?,
        4
    );
    n.store(14, SeqCst);
    net.sync_once(1).await?;
    assert_eq!(count()?, 2);
    assert_eq!(db::get::<Head>(&c, "head")?.unwrap().height, 11);
    // Block 12 was replaced before it was confirmed, and the new one does not have its fill.
    // The round of that fill is frozen. Everything else goes on, the scan included.
    assert!(!db::flag(&c, "lock:77")?);
    replaced.store(true, SeqCst);
    n.store(15, SeqCst);
    assert!(net.sync_once(1).await?, "the range is read again");
    assert_eq!(db::get::<Head>(&c, "head")?.unwrap().height, 11);
    assert!(!net.sync_once(1).await?);
    assert_eq!(db::get::<Head>(&c, "head")?.unwrap().height, 12);
    let why: String = c.query_row(
        "SELECT body FROM alerts WHERE kind='市场已冻结'",
        [],
        |r| r.get(0),
    )?;
    assert!(
        why.contains("已被链撤销") && why.contains("区块 12"),
        "{why}"
    );
    assert!(db::flag(&c, "lock:77")?);
    assert!(!db::flag(&c, "reorg")? && !db::flag(&c, "emergency")? && !db::flag(&c, "pause")?);
    Ok(())
}

/// The confirmed range asks only for the wallets watched now. A wallet deleted between its
/// realtime fill and the scan of that block is no longer among them, and its fill is still
/// on the chain. So is one whose block was replaced by another that holds it too.
#[tokio::test]
async fn a_fill_of_a_wallet_deleted_before_its_block_is_confirmed_is_no_reorg() -> Result<()> {
    let (cfg, w) = settings()?;
    let m = market()?;
    let t = now();
    let wallet = w.accounts[0].address.clone();
    let up = m
        .tokens
        .iter()
        .find(|(_, d)| **d == Direction::U)
        .unwrap()
        .0
        .parse::<ethnum::U256>()?;
    let fill = |n: u64| {
        json!({
            "blockNumber":format!("0x{n:x}"),"logIndex":"0x1","address":EXCHANGES[0],"blockHash":keccak(n.to_string()),"transactionHash":keccak(format!("trade-{n}")),
            "topics":[*FILLED,keccak("o"),topic_address(&wallet),topic_address(EXCHANGES[0])],
            "data":format!("0x{:064x}{:064x}{:064x}{:064x}{:064x}",0,up,amount("500").0,amount("1000").0,0)
        })
    };
    let rows = vec![fill(11), fill(12)];
    let n = Arc::new(AtomicU64::new(14));
    let height = n.clone();
    let mock = Mock::start(move |_, v| {
        let p = &v["params"];
        match v["method"].as_str().unwrap() {
            "eth_blockNumber" => rpc(json!(format!("0x{:x}", height.load(SeqCst)))),
            "eth_getBlockByNumber" => rpc(block(hex_height(p[0].as_str().unwrap()).unwrap(), t)),
            "eth_getLogs" => rpc(filter_logs(&p[0], &rows)),
            "eth_call" => rpc(json!(format!("0x{:064x}", 0))),
            "eth_getCode" => rpc(json!("0x")),
            _ => panic!("unexpected read"),
        }
    })
    .await?;
    let tmp = tempfile::tempdir()?;
    let path = tmp.path().join("test.sqlite");
    let net = Network::new(
        &path,
        cfg.clone(),
        w.clone(),
        ReadClients::local(mock.url.clone(), local_ws().await?.1)?,
        vec![m],
    )?;
    let mut c = db::open(&path)?;
    db::put(
        &c,
        "head",
        &Head {
            height: 10,
            hash: keccak("10"),
            time: t - 120_000,
        },
    )?;
    let unconfirmed = |c: &rusqlite::Connection| {
        c.query_row("SELECT count(*) FROM provisional", [], |r| {
            r.get::<_, i64>(0)
        })
    };
    let frozen = |c: &rusqlite::Connection| {
        c.query_row(
            "SELECT count(*) FROM alerts WHERE kind='市场已冻结'",
            [],
            |r| r.get::<_, i64>(0),
        )
    };
    // The realtime feed acted on both fills of the wallet, and then the owner deleted it.
    // It had the second one from another block than the one that is on the chain now.
    let acted = |c: &rusqlite::Connection, n: u64, block: &str| -> Result<()> {
        let id = format!("56:{}:1", keccak(format!("trade-{n}")));
        db::raw(c, "chain", &id, t, &fill(n))?;
        c.execute(
            "INSERT INTO provisional VALUES(?,?,?)",
            rusqlite::params![id, n as i64, keccak(block)],
        )?;
        Ok(())
    };
    acted(&c, 11, "11")?;
    db::write(&mut c, |c| {
        crate::follow::adopt(c, &cfg, &w, &crate::follow::configured(&cfg, &w, false), t)?;
        let revision = crate::follow::revision(c, &cfg, &w)?;
        crate::follow::delete_accounts_checked(
            c,
            &cfg,
            &w,
            std::slice::from_ref(&wallet),
            crate::follow::By::Web,
            t,
            &revision,
        )?;
        Ok(())
    })?;
    assert!(!Graph::load(&c, &w)?.accounts.contains_key(&wallet));
    // The fill is found in its block, and the range is read again without it.
    assert!(net.sync_once(1).await?);
    assert_eq!(unconfirmed(&c)?, 0);
    assert!(!net.sync_once(1).await?);
    assert_eq!(db::get::<Head>(&c, "head")?.unwrap().height, 11);
    assert!(!db::flag(&c, "reorg")? && !db::flag(&c, "emergency")? && !db::flag(&c, "pause")?);
    acted(&c, 12, "replaced-12")?;
    n.store(15, SeqCst);
    assert!(net.sync_once(1).await?);
    assert!(!net.sync_once(1).await?);
    assert_eq!(unconfirmed(&c)?, 0);
    assert_eq!(db::get::<Head>(&c, "head")?.unwrap().height, 12);
    assert_eq!(frozen(&c)?, 0);
    assert!(!db::flag(&c, "reorg")? && !db::flag(&c, "emergency")? && !db::flag(&c, "pause")?);
    Ok(())
}

/// A node at block `tip`, with the block named `twelve` at height 12. Without `rows` it
/// fails when asked for logs.
async fn node_with(
    tip: u64,
    t: i64,
    twelve: &'static str,
    rows: Option<Vec<Value>>,
) -> Result<Mock> {
    Mock::start(move |_, v| {
        let p = &v["params"];
        match v["method"].as_str().unwrap() {
            "eth_chainId" => rpc(json!("0x38")),
            "eth_blockNumber" => rpc(json!(format!("0x{tip:x}"))),
            "eth_getBlockByNumber" => {
                let n = hex_height(p[0].as_str().unwrap()).unwrap();
                if n > tip {
                    return rpc(Value::Null);
                }
                let mut header = block(n, t);
                if n == 12 {
                    header["hash"] = json!(keccak(twelve));
                }
                rpc(header)
            }
            "eth_getLogs" => match &rows {
                Some(rows) => rpc(filter_logs(&p[0], rows)),
                None => (
                    200,
                    json!({"jsonrpc":"2.0","id":1,"error":{"message":"busy"}}),
                ),
            },
            "eth_call" => rpc(json!(format!("0x{:064x}", 0))),
            "eth_getCode" => rpc(json!("0x")),
            method => panic!("unexpected read {method}"),
        }
    })
    .await
}
/// One fill of the first followed wallet, in block `n`.
fn fill_in(n: u64) -> Result<Value> {
    let (w, m) = (settings()?.1, market()?);
    let (up, _) = m.tokens.iter().find(|(_, d)| **d == Direction::U).unwrap();
    let up = up.parse::<ethnum::U256>()?;
    Ok(json!({
        "blockNumber":format!("0x{n:x}"),"logIndex":"0x1","address":EXCHANGES[0],"blockHash":keccak(n.to_string()),"transactionHash":keccak(format!("trade-{n}")),
        "topics":[*FILLED,keccak("o"),topic_address(&w.accounts[0].address),topic_address(EXCHANGES[0])],
        "data":format!("0x{:064x}{:064x}{:064x}{:064x}{:064x}",0,up,amount("500").0,amount("1000").0,0)
    }))
}
/// What `fill_in` is known as.
fn fill_id(n: u64) -> String {
    format!("56:{}:1", keccak(format!("trade-{n}")))
}
/// The word of a node counts for the chain a round records only if the node has the block
/// that round ends in. Of two nodes, the first has a new block 12 and the second still the
/// old one, with a fill in it.
#[tokio::test]
async fn a_fill_is_looked_up_on_the_nodes_that_have_the_block_the_round_ends_in() -> Result<()> {
    let t = now();
    let (eleven, twelve) = (fill_in(11)?, fill_in(12)?);
    let net_of = async |nodes: [Mock; 2]| -> Result<_> {
        let tmp = tempfile::tempdir()?;
        let clients = ReadClients::local_nodes(
            nodes.iter().map(|n| n.url.clone()).collect(),
            vec![local_ws().await?.1],
        )?;
        let (cfg, w) = settings()?;
        let net = Network::new(&tmp.path().join("test.sqlite"), cfg, w, clients, vec![])?;
        Ok((net, nodes, tmp))
    };
    let behind = || node_with(12, t, "12", Some(vec![eleven.clone(), twelve.clone()]));
    // Whether the fill of block `n`, which the feed had from the block named `block`, stands
    // for a round that ends in the block 12 named `round`.
    let stands = async |net: &Network, n: u64, block: &str, round: &str| {
        let end = Head {
            height: 12,
            hash: keccak(round),
            time: t,
        };
        net.fill_stands(&fill_id(n), &keccak(block), n, &end).await
    };
    let ahead = node_with(15, t, "replacement", Some(vec![eleven.clone()]));
    let (net, _nodes, _tmp) = net_of([ahead.await?, behind().await?]).await?;
    for (n, block, round, expected) in [
        // Only the node on the old block has the fill of block 12, by its block ...
        (12, "12", "replacement", false),
        // ... and by its logs, when the fill came from yet another block.
        (12, "other", "replacement", false),
        // A round that records the old block goes by the node that has it.
        (12, "12", "12", true),
        // The first node has block 11 as the fill names it.
        (11, "11", "replacement", true),
        // The fill came from another block 11 than the one on the chain, which holds the
        // same log: it counts once.
        (11, "other", "replacement", true),
    ] {
        let found = stands(&net, n, block, round).await?;
        assert_eq!(found, expected, "{n} {block} {round}");
    }
    // No node has the block the round ends in: nothing can be said, and nothing is.
    let why = stands(&net, 12, "12", "gone").await.unwrap_err();
    assert_eq!(why.to_string(), "没有与本轮区块一致的节点可核对实时成交");
    // The node that has it does not answer for the logs. Its block 11 is the one the fill
    // names, and that is enough. For block 12 the other node is not taken instead.
    let silent = node_with(15, t, "replacement", None);
    let (net, _nodes, _tmp) = net_of([silent.await?, behind().await?]).await?;
    assert!(stands(&net, 11, "11", "replacement").await?);
    let why = stands(&net, 12, "12", "replacement").await.unwrap_err();
    assert_eq!(why.to_string(), "没有与本轮区块一致的节点可核对实时成交");
    // Both nodes have the block the round ends in, and the first leaves the log out: the
    // second one's word counts as much.
    let (without, with) = (
        node_with(15, t, "replacement", Some(vec![])),
        node_with(15, t, "replacement", Some(vec![eleven.clone()])),
    );
    let (net, _nodes, _tmp) = net_of([without.await?, with.await?]).await?;
    assert!(stands(&net, 11, "other", "replacement").await?);
    assert!(!stands(&net, 12, "12", "replacement").await?);
    Ok(())
}
/// A reorganisation replaced block 12 by one without the fill the realtime feed had acted
/// on. The node the scan reads has the new block. A second node lags behind and still names
/// the old one, with the fill in it. That is no word for the chain this round records: the
/// fill is revoked and its round frozen, as it is with one node.
#[tokio::test]
async fn a_fill_only_a_node_on_another_block_still_has_is_revoked() -> Result<()> {
    let (cfg, w) = settings()?;
    let m = market()?;
    let t = now();
    let nodes = [
        node_with(15, t, "replacement", Some(vec![fill_in(11)?])).await?,
        node_with(12, t, "12", Some(vec![fill_in(11)?, fill_in(12)?])).await?,
    ];
    let tmp = tempfile::tempdir()?;
    let path = tmp.path().join("test.sqlite");
    let clients = ReadClients::local_nodes(
        nodes.iter().map(|n| n.url.clone()).collect(),
        vec![local_ws().await?.1],
    )?;
    let net = Network::new(&path, cfg, w, clients, vec![m])?;
    let c = db::open(&path)?;
    db::put(
        &c,
        "head",
        &Head {
            height: 10,
            hash: keccak("10"),
            time: t - 120_000,
        },
    )?;
    for n in [11, 12] {
        db::raw(&c, "chain", &fill_id(n), t, &fill_in(n)?)?;
        c.execute(
            "INSERT INTO provisional VALUES(?,?,?)",
            rusqlite::params![fill_id(n), n as i64, keccak(n.to_string())],
        )?;
    }
    assert!(net.sync_once(1).await?);
    assert_eq!(db::get::<Head>(&c, "head")?.unwrap().height, 11);
    assert!(!db::flag(&c, "lock:77")?);
    assert!(net.sync_once(1).await?, "the range is read again");
    assert!(!net.sync_once(1).await?);
    let head = db::get::<Head>(&c, "head")?.unwrap();
    assert_eq!((head.height, head.hash), (12, keccak("replacement")));
    let audited = |kind: &str| {
        c.query_row("SELECT count(*) FROM audit WHERE kind=?", [kind], |r| {
            r.get::<_, i64>(0)
        })
    };
    assert_eq!(
        (
            audited("fill_revoked")?,
            audited("provisional_confirmed_by_block")?
        ),
        (1, 0)
    );
    let why: String = c.query_row(
        "SELECT body FROM alerts WHERE kind='市场已冻结'",
        [],
        |r| r.get(0),
    )?;
    assert!(
        why.contains("已被链撤销") && why.contains("区块 12"),
        "{why}"
    );
    assert!(db::flag(&c, "lock:77")?);
    assert!(!db::flag(&c, "reorg")? && !db::flag(&c, "emergency")? && !db::flag(&c, "pause")?);
    assert_eq!(net.http.leader(), 0);
    Ok(())
}

/// One sale may share a decision only with fills of the same order, owner, role and
/// token. `ingest_burst` rejects a burst that mixes taker and maker legs.
#[test]
fn a_sale_groups_one_order_in_one_role() -> Result<()> {
    let (_, w) = settings()?;
    let m = market()?;
    let token = |d: Direction| -> Result<ethnum::U256> {
        let (id, _) = m.tokens.iter().find(|(_, x)| **x == d).unwrap();
        Ok(id.parse()?)
    };
    let (up, down) = (token(Direction::U)?, token(Direction::D)?);
    let owner = w.accounts[0].address.as_str();
    let others = [
        w.accounts[1].address.as_str(),
        w.accounts[2].address.as_str(),
    ];
    let leg = |order: &str,
               owner: &str,
               taker: &str,
               token: ethnum::U256|
     -> Result<crate::protocol::Log> {
        Ok(serde_json::from_value(json!({
            "blockNumber":"0xb","logIndex":"0x1","address":EXCHANGES[0],"blockHash":keccak("11"),
            "blockTimestamp":"0x6553f100","transactionHash":keccak("t"),
            "topics":[*FILLED,keccak(order),topic_address(owner),topic_address(taker)],
            "data":format!("0x{token:064x}{:064x}{:064x}{:064x}{:064x}",0,amount("200").0,amount("100").0,0)
        }))?)
    };
    let taken = leg("sell", owner, EXCHANGES[0], up)?;
    let rested = leg("sell", owner, others[0], up)?;
    assert!(taken.taker_leg() && !rested.taker_leg());
    // The decoded fill agrees with the grouping on the role.
    assert!(taken.decode(&m)?.taker && !rested.decode(&m)?.taker);
    assert!(taken.same_sale(&leg("sell", owner, EXCHANGES[0], up)?));
    // A resting order filled by two traders is still one sale.
    assert!(rested.same_sale(&leg("sell", owner, others[1], up)?));
    // An order that took liquidity and then rested is two sales.
    assert!(!taken.same_sale(&rested) && !rested.same_sale(&taken));
    assert!(!taken.same_sale(&leg("another", owner, EXCHANGES[0], up)?));
    assert!(!taken.same_sale(&leg("sell", others[0], EXCHANGES[0], up)?));
    assert!(!taken.same_sale(&leg("sell", owner, EXCHANGES[0], down)?));
    // Hex digits may come in either case.
    let upper = |h: &str| format!("0x{}", h[2..].to_ascii_uppercase());
    let mut shouted = taken.clone();
    shouted.address = upper(&shouted.address);
    for topic in &mut shouted.topics {
        *topic = upper(topic);
    }
    assert!(shouted.taker_leg() && taken.same_sale(&shouted) && shouted.same_sale(&taken));
    let mut short = taken.clone();
    short.topics.pop();
    assert!(!short.taker_leg() && !short.same_sale(&taken) && !taken.same_sale(&short));
    Ok(())
}

#[tokio::test]
async fn a_session_that_ends_hands_on_the_waiting_sale_in_its_roles() -> Result<()> {
    let (mut cfg, w) = settings()?;
    cfg.expiry = 30_000;
    cfg.book_age = 30_000;
    // Longer than the test. Only the end of the session can hand on the last sale.
    cfg.sell_batch_ms = 60_000;
    let m = market()?;
    let t = now();
    let up = m
        .tokens
        .iter()
        .find(|(_, d)| **d == Direction::U)
        .unwrap()
        .0
        .parse::<ethnum::U256>()?;
    let owner = w.accounts[0].address.clone();
    let row = |index: u64, order: &str, taker: &str, data: String| {
        json!({
            "blockNumber":"0xb","logIndex":format!("0x{index:x}"),"address":EXCHANGES[0],"blockHash":keccak("11"),
            "transactionHash":keccak(format!("tx-{index}")),
            "topics":[*FILLED,keccak(order),topic_address(&owner),topic_address(taker)],"data":data
        })
    };
    let words = |a: ethnum::U256, b: ethnum::U256, c: &str, d: &str| {
        format!(
            "0x{a:064x}{b:064x}{:064x}{:064x}{:064x}",
            amount(c).0,
            amount(d).0,
            0
        )
    };
    let zero = ethnum::U256::ZERO;
    let trade = row(1, "buy", EXCHANGES[0], words(zero, up, "500", "1000"));
    // One sell order: first it takes liquidity, then the rest of it is taken by another trader.
    let taken = row(2, "sell", EXCHANGES[0], words(up, zero, "200", "100"));
    let rested = row(
        3,
        "sell",
        &w.accounts[1].address,
        words(up, zero, "200", "100"),
    );
    // A fill in a market nobody follows, in a later block. It is archived from confirmed
    // blocks and must neither cost a header now nor end the waiting sale.
    let mut elsewhere = row(
        4,
        "elsewhere",
        EXCHANGES[0],
        words(zero, 99u8.into(), "5", "10"),
    );
    elsewhere["blockNumber"] = json!("0xc");
    elsewhere["blockHash"] = json!(keccak("12"));
    let headers = Arc::new(Mutex::new(vec![]));
    let asked = headers.clone();
    let mock = Mock::start(move |_, v| {
        let p = &v["params"];
        match v["method"].as_str().unwrap() {
            "eth_blockNumber" => rpc(json!("0xa")),
            "eth_getBlockByNumber" => {
                let number = hex_height(p[0].as_str().unwrap()).unwrap();
                asked.lock().unwrap().push(number);
                rpc(block(number, t))
            }
            "eth_getLogs" => rpc(json!([])),
            "eth_call" if p[0]["data"].as_str().unwrap().starts_with("0x4e1273f4") => rpc(json!(
                format!("0x{:064x}{:064x}{}", 32, 26, "0".repeat(26 * 64))
            )),
            "eth_call" => rpc(json!(format!("0x{:064x}", 0))),
            _ => panic!("unexpected read"),
        }
    })
    .await?;
    let (listener, ws) = local_ws().await?;
    let tmp = tempfile::tempdir()?;
    let path = tmp.path().join("test.sqlite");
    let net = Network::new(
        &path,
        cfg,
        w,
        ReadClients::local(mock.url.clone(), ws)?,
        vec![m.clone()],
    )?;
    let initial = Head {
        height: 10,
        hash: keccak("10"),
        time: t - 120_000,
    };
    let c = db::open(&path)?;
    db::put(&c, "head", &initial)?;
    db::put(&c, "cursor:marketId:77", &t)?;
    net.positions_once().await?;
    net.mark_once().await?;
    db::put(&c, "health:BSC RPC", &true)?;
    {
        let mut cache = net.cache.write().await;
        cache.checkpoint = 10;
        cache.recorded_since = initial.time;
        cache.book(
            "77",
            crate::protocol::Book {
                time: t,
                bids: vec![(amount("0.49"), amount("20"))],
                asks: vec![(amount("0.51"), amount("20"))],
            },
        );
    }
    let srv = tokio::spawn(async move {
        let mut s = upgrade(&listener, false).await?;
        for i in 1..=5 {
            let req: Value = serde_json::from_slice(s.next_frame().await?.payload())?;
            let result = if i == 1 {
                "0x38".into()
            } else {
                format!("sub{i}")
            };
            s.send(Frame::text(
                json!({"id":req["id"],"result":result}).to_string(),
            ))
            .await?;
        }
        for row in [&trade, &taken, &rested, &elsewhere] {
            s.send(Frame::text(
                json!({"method":"eth_subscription","params":{"subscription":"sub2","result":row}})
                    .to_string(),
            ))
            .await?;
        }
        // The connection drops while the last sale waits for more of its fills.
        Ok::<_, anyhow::Error>(())
    });
    let ended = timeout(Duration::from_secs(8), net.chain_session(0)).await?;
    srv.await??;
    let e = ended.expect_err("the dropped connection ends the session");
    assert!(e.downcast_ref::<chain::WsFault>().is_some(), "{e:#}");
    let decided = |index: u64| {
        c.query_row(
            "SELECT reason FROM decisions WHERE id=?",
            [format!("56:{}:{index}", keccak(format!("tx-{index}")))],
            |r| r.get::<_, String>(0),
        )
    };
    assert_eq!(decided(1)?, "BUY");
    assert_eq!(decided(2)?, "SELL");
    // Decided on its own, and before the session ended.
    assert_eq!(decided(3)?, "SELL");
    assert!(!db::flag(&c, "pause")?);
    let header_reads = headers.lock().unwrap().clone();
    assert_eq!(
        header_reads.iter().filter(|n| **n == 12).count(),
        0,
        "{header_reads:?}"
    );
    assert!(decided(4).is_err());
    Ok(())
}

#[tokio::test]
async fn a_waiting_sale_is_decided_while_the_next_block_header_is_fetched() -> Result<()> {
    let (mut cfg, w) = settings()?;
    cfg.expiry = 30_000;
    cfg.book_age = 30_000;
    // Longer than the test: only the next fill can end the waiting sale.
    cfg.sell_batch_ms = 60_000;
    let m = market()?;
    let t = now();
    let up = m
        .tokens
        .iter()
        .find(|(_, d)| **d == Direction::U)
        .unwrap()
        .0
        .parse::<ethnum::U256>()?;
    let owner = w.accounts[0].address.clone();
    let row = |index: u64, block: u64, order: &str, data: String| {
        json!({
            "blockNumber":format!("0x{block:x}"),"logIndex":format!("0x{index:x}"),
            "address":EXCHANGES[0],"blockHash":keccak(block.to_string()),
            "transactionHash":keccak(format!("tx-{index}")),
            "topics":[*FILLED,keccak(order),topic_address(&owner),topic_address(EXCHANGES[0])],
            "data":data
        })
    };
    let words = |a: ethnum::U256, b: ethnum::U256, c: &str, d: &str| {
        format!(
            "0x{a:064x}{b:064x}{:064x}{:064x}{:064x}",
            amount(c).0,
            amount(d).0,
            0
        )
    };
    let zero = ethnum::U256::ZERO;
    let trade = row(1, 11, "buy", words(zero, up, "500", "1000"));
    let sale = row(2, 11, "sell", words(up, zero, "200", "100"));
    // A buy in block 12, whose header the HTTPS node never gets to see.
    let next = row(3, 12, "again", words(zero, up, "500", "1000"));
    let asked = Arc::new(Mutex::new(vec![]));
    let log = asked.clone();
    let mock = Mock::start(move |_, v| {
        let p = &v["params"];
        match v["method"].as_str().unwrap() {
            "eth_blockNumber" => rpc(json!("0xa")),
            "eth_getBlockByNumber" => {
                let number = hex_height(p[0].as_str().unwrap()).unwrap();
                if number == 12 {
                    log.lock().unwrap().push(now());
                    return rpc(Value::Null);
                }
                rpc(block(number, t))
            }
            "eth_getLogs" => rpc(json!([])),
            "eth_call" if p[0]["data"].as_str().unwrap().starts_with("0x4e1273f4") => rpc(json!(
                format!("0x{:064x}{:064x}{}", 32, 26, "0".repeat(26 * 64))
            )),
            "eth_call" => rpc(json!(format!("0x{:064x}", 0))),
            _ => panic!("unexpected read"),
        }
    })
    .await?;
    let (listener, ws) = local_ws().await?;
    let tmp = tempfile::tempdir()?;
    let path = tmp.path().join("test.sqlite");
    let net = Network::new(
        &path,
        cfg,
        w,
        ReadClients::local(mock.url.clone(), ws)?,
        vec![m.clone()],
    )?;
    let initial = Head {
        height: 10,
        hash: keccak("10"),
        time: t - 120_000,
    };
    let c = db::open(&path)?;
    db::put(&c, "head", &initial)?;
    db::put(&c, "cursor:marketId:77", &t)?;
    net.positions_once().await?;
    net.mark_once().await?;
    db::put(&c, "health:BSC RPC", &true)?;
    {
        let mut cache = net.cache.write().await;
        cache.checkpoint = 10;
        cache.recorded_since = initial.time;
        cache.book(
            "77",
            crate::protocol::Book {
                time: t,
                bids: vec![(amount("0.49"), amount("20"))],
                asks: vec![(amount("0.51"), amount("20"))],
            },
        );
    }
    let srv = tokio::spawn(async move {
        let mut s = upgrade(&listener, false).await?;
        for i in 1..=5 {
            let req: Value = serde_json::from_slice(s.next_frame().await?.payload())?;
            let result = if i == 1 {
                "0x38".into()
            } else {
                format!("sub{i}")
            };
            s.send(Frame::text(
                json!({"id":req["id"],"result":result}).to_string(),
            ))
            .await?;
        }
        for row in [&trade, &sale, &next] {
            s.send(Frame::text(
                json!({"method":"eth_subscription","params":{"subscription":"sub2","result":row}})
                    .to_string(),
            ))
            .await?;
        }
        sleep(Duration::from_secs(2)).await;
        Ok::<_, anyhow::Error>(())
    });
    // The header of block 12 never comes, which ends the session.
    let ended = timeout(Duration::from_secs(8), net.chain_session(0)).await?;
    srv.await??;
    assert!(ended.is_err());
    let decided = |index: u64| {
        c.query_row(
            "SELECT reason,decided_ms FROM decisions WHERE id=?",
            [format!("56:{}:{index}", keccak(format!("tx-{index}")))],
            |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?)),
        )
    };
    assert_eq!(decided(1)?.0, "BUY");
    let (reason, at) = decided(2)?;
    assert_eq!(reason, "SELL");
    // The sale was decided while the node was still asked for the header, not after.
    let asks = asked.lock().unwrap().clone();
    assert_eq!(asks.len(), ANNOUNCED_RETRY_MS.len() + 1);
    assert!(
        at < asks[asks.len() - 1],
        "decided {at}, header asks {asks:?}"
    );
    assert!(decided(3).is_err());
    Ok(())
}

#[test]
fn a_buy_sweep_waits_for_its_quiet_gap_and_never_beyond_its_window() -> Result<()> {
    use super::chain::burst_due;
    // A sale waits out its window whatever arrives meanwhile.
    assert_eq!(burst_due(1_000, 1_000, 50, None), 1_050);
    assert_eq!(burst_due(1_000, 1_040, 50, None), 1_050);
    // One large buy is decided after the gap, not after the whole window.
    assert_eq!(burst_due(1_000, 1_000, 80, Some(30)), 1_030);
    // A further fill restarts the gap, until the window that opened with the first ends.
    assert_eq!(burst_due(1_000, 1_020, 80, Some(30)), 1_050);
    assert_eq!(burst_due(1_000, 1_070, 80, Some(30)), 1_080);
    assert_eq!(
        burst_due(i64::MAX - 5, i64::MAX - 5, 80, Some(30)),
        i64::MAX
    );
    let (mut cfg, _) = settings()?;
    assert_eq!(
        (cfg.buy_batch_ms, cfg.buy_quiet_ms, cfg.buy_quiet()),
        (80, 30, 30)
    );
    // The gap never outlasts the window, and 0 asks for the whole window.
    cfg.buy_quiet_ms = 200;
    assert_eq!(cfg.buy_quiet(), 80);
    cfg.buy_quiet_ms = 0;
    assert_eq!(cfg.buy_quiet(), 80);
    // One wallet can have a time of its own, in the same window. Its 0 waits for nothing.
    cfg.buy_quiet_ms = 30;
    let own = [None, Some(0), Some(10), Some(80), Some(250)];
    assert_eq!(own.map(|ms| cfg.buy_quiet_for(ms)), [30, 0, 10, 80, 80]);
    cfg.buy_batch_ms = 0;
    assert_eq!(cfg.buy_quiet(), 0);
    assert_eq!(own.map(|ms| cfg.buy_quiet_for(ms)), [0; 5]);
    Ok(())
}

#[tokio::test]
async fn a_buy_sweep_is_decided_after_its_quiet_gap_while_the_window_is_still_open() -> Result<()> {
    // That another account is not waited for is nothing to this one.
    sweep(1_000, 1, 0).await
}
/// For everybody the wait outlasts the test. The one account is not waited for: each of its
/// fills is decided on as it comes.
#[tokio::test]
async fn an_account_that_is_not_waited_for_is_decided_on_at_once() -> Result<()> {
    sweep(60_000, 0, 0).await
}
/// The same for a wait of its own that is shorter than that for everybody.
#[tokio::test]
async fn an_account_with_a_wait_of_its_own_is_decided_on_after_that() -> Result<()> {
    sweep(60_000, 0, 100).await
}
/// A connection pushes two orders of one sweep of the first account, and a third later. The
/// fills of everybody are waited for `quiet`, those of the account with the number `which`
/// for `own`. Where that is nothing, the second order comes once the first is decided on.
/// Where it is another's, the second comes after a moment.
async fn sweep(quiet: u64, which: usize, own: u32) -> Result<()> {
    let (mut cfg, w) = settings()?;
    cfg.expiry = 30_000;
    cfg.book_age = 30_000;
    // The window outlasts the test: only the quiet gap can hand the sweep on in time.
    cfg.buy_batch_ms = 60_000;
    cfg.buy_quiet_ms = quiet;
    let apart = which == 0 && own == 0;
    let m = market()?;
    let t = now();
    let up = m
        .tokens
        .iter()
        .find(|(_, d)| **d == Direction::U)
        .unwrap()
        .0
        .parse::<ethnum::U256>()?;
    let owner = w.accounts[0].address.clone();
    let row = |index: u64, order: &str, cash: &str, qty: &str| {
        json!({
            "blockNumber":"0xb","logIndex":format!("0x{index:x}"),"address":EXCHANGES[0],"blockHash":keccak("11"),
            "transactionHash":keccak(format!("tx-{index}")),
            "topics":[*FILLED,keccak(order),topic_address(&owner),topic_address(EXCHANGES[0])],
            "data":format!("0x{:064x}{up:064x}{:064x}{:064x}{:064x}", 0, amount(cash).0, amount(qty).0, 0)
        })
    };
    // Two orders of one sweep. Neither reaches the 500 U trigger alone.
    let (first, second) = (row(1, "one", "250", "500"), row(2, "two", "250", "500"));
    // A later order of the same wallet, after the sweep was handed on.
    let later = row(3, "three", "100", "200");
    let mock = Mock::start(move |_, v| {
        let p = &v["params"];
        match v["method"].as_str().unwrap() {
            "eth_blockNumber" => rpc(json!("0xa")),
            "eth_getBlockByNumber" => rpc(block(hex_height(p[0].as_str().unwrap()).unwrap(), t)),
            "eth_getLogs" => rpc(json!([])),
            "eth_call" if p[0]["data"].as_str().unwrap().starts_with("0x4e1273f4") => rpc(json!(
                format!("0x{:064x}{:064x}{}", 32, 26, "0".repeat(26 * 64))
            )),
            "eth_call" => rpc(json!(format!("0x{:064x}", 0))),
            _ => panic!("unexpected read"),
        }
    })
    .await?;
    let (listener, ws) = local_ws().await?;
    let tmp = tempfile::tempdir()?;
    let path = tmp.path().join("test.sqlite");
    let rule = crate::risk::WalletRule {
        buy_quiet_ms: Some(own),
        ..Default::default()
    };
    let whose = &w.accounts[which].address;
    crate::risk::set_wallet_rule(&db::open(&path)?, whose, Some(rule), t)?;
    let net = Network::new(
        &path,
        cfg,
        w,
        ReadClients::local(mock.url.clone(), ws)?,
        vec![m.clone()],
    )?;
    let initial = Head {
        height: 10,
        hash: keccak("10"),
        time: t - 120_000,
    };
    let c = db::open(&path)?;
    db::put(&c, "head", &initial)?;
    db::put(&c, "cursor:marketId:77", &t)?;
    net.positions_once().await?;
    net.mark_once().await?;
    db::put(&c, "health:BSC RPC", &true)?;
    {
        let mut cache = net.cache.write().await;
        cache.checkpoint = 10;
        cache.recorded_since = initial.time;
        cache.book(
            "77",
            crate::protocol::Book {
                time: t,
                bids: vec![(amount("0.49"), amount("20"))],
                asks: vec![(amount("0.51"), amount("20"))],
            },
        );
    }
    let (release, released) = tokio::sync::oneshot::channel::<()>();
    let (go_on, second_due) = tokio::sync::oneshot::channel::<()>();
    let srv = tokio::spawn(async move {
        let mut s = upgrade(&listener, false).await?;
        for i in 1..=5 {
            let req: Value = serde_json::from_slice(s.next_frame().await?.payload())?;
            let result = if i == 1 {
                "0x38".into()
            } else {
                format!("sub{i}")
            };
            s.send(Frame::text(
                json!({"id":req["id"],"result":result}).to_string(),
            ))
            .await?;
        }
        let push = |row: &Value| {
            Frame::text(
                json!({"method":"eth_subscription","params":{"subscription":"sub2","result":row}})
                    .to_string(),
            )
        };
        s.send(push(&first)).await?;
        if apart {
            let _ = second_due.await;
        } else if which != 0 {
            sleep(Duration::from_millis(300)).await;
        }
        s.send(push(&second)).await?;
        // The connection stays open and silent until the test has seen the decision.
        let _ = released.await;
        s.send(push(&later)).await?;
        Ok::<_, anyhow::Error>(())
    });
    let id = |index: u64| format!("56:{}:{index}", keccak(format!("tx-{index}")));
    let reason = |index: u64| {
        c.query_row(
            "SELECT reason FROM decisions WHERE id=?",
            [id(index)],
            |r| r.get::<_, String>(0),
        )
    };
    let session = net.chain_session(0);
    tokio::pin!(session);
    let mut go_on = Some(go_on);
    let decided_in_time = async {
        for _ in 0..200 {
            if apart && reason(1).is_ok() {
                go_on.take().map(|go_on| go_on.send(()));
            }
            if reason(2).is_ok() {
                return true;
            }
            sleep(Duration::from_millis(25)).await;
        }
        false
    };
    let in_time = tokio::select! {
        ended = &mut session => panic!("the session ended before the sweep was decided: {ended:?}"),
        found = decided_in_time => found,
    };
    assert!(in_time, "the sweep waited for the end of its window");
    assert_eq!(reason(2)?, "BUY");
    let parts = db::get::<Vec<String>>(&c, &format!("components:{}", id(2)))?;
    if apart {
        // The first was not enough by itself, and counts with the second.
        assert_eq!(reason(1)?, "未首次跨线");
        assert_eq!(parts, None);
    } else {
        // Both orders went into one decision, which takes the id of the last fill.
        assert!(reason(1).is_err());
        assert_eq!(parts, Some(vec![id(1), id(2)]));
    }
    // What comes after the gap is a sweep of its own, handed on when the session ends.
    release.send(()).unwrap();
    let ended = timeout(Duration::from_secs(8), &mut session).await?;
    srv.await??;
    assert!(ended.is_err());
    assert!(reason(3).is_ok());
    assert!(!db::flag(&c, "pause")?);
    Ok(())
}

#[tokio::test]
async fn announced_block_waits_briefly_for_a_lagging_https_node() -> Result<()> {
    let (cfg, w) = settings()?;
    let asked = Arc::new(AtomicU64::new(0));
    let unseen = Arc::new(AtomicU64::new(2));
    let (calls, lag) = (asked.clone(), unseen.clone());
    let mock = Mock::start(move |_, v| {
        assert_eq!(v["method"], "eth_getBlockByNumber");
        let number = hex_height(v["params"][0].as_str().unwrap()).unwrap();
        if calls.fetch_add(1, SeqCst) < lag.load(SeqCst) {
            return rpc(Value::Null);
        }
        rpc(block(number, 7_250))
    })
    .await?;
    let tmp = tempfile::tempdir()?;
    let net = Network::new(
        &tmp.path().join("test.sqlite"),
        cfg,
        w,
        ReadClients::local(mock.url.clone(), local_ws().await?.1)?,
        vec![],
    )?;
    let before = now();
    let block = net.http.announced(21).await?;
    assert_eq!((block.head.height, block.head.time), (21, 7_000));
    assert_eq!((block.block_ms, block.misses), (7_250, 2));
    assert!(block.ready_ms >= before + 60, "two waits of 20 and 40 ms");
    assert_eq!(asked.load(SeqCst), 3);
    // A node that never sees the block still ends the session, after 620 ms of waits.
    asked.store(0, SeqCst);
    unseen.store(u64::MAX, SeqCst);
    let started = std::time::Instant::now();
    let err = net.http.announced(22).await.unwrap_err();
    assert!(err.to_string().contains("返回空或不匹配"), "{err:#}");
    assert_eq!(asked.load(SeqCst), 6);
    assert!(started.elapsed() >= Duration::from_millis(620));
    Ok(())
}

/// A network for chain session tests: a baseline at block 10, a fresh REST cursor and
/// book for market 77, and healthy reads, as a live session needs them to decide.
#[tokio::test]
async fn shares_are_compared_with_the_fills_only_in_blocks_before_the_end() -> Result<()> {
    let (cfg, w) = settings()?;
    let m = market()?;
    let reads = Arc::new(AtomicU64::new(0));
    let counted = reads.clone();
    let mock = Mock::start(move |_, v| {
        let p = &v["params"];
        match v["method"].as_str().unwrap() {
            "eth_getBlockByNumber" => {
                rpc(block(hex_height(p[0].as_str().unwrap()).unwrap(), now()))
            }
            "eth_call" if p[0]["data"].as_str().unwrap().starts_with("0x4e1273f4") => {
                counted.fetch_add(1, SeqCst);
                let data = p[0]["data"].as_str().unwrap();
                let len = usize::from_str_radix(&data[10 + 128..10 + 192], 16).unwrap();
                // Every account holds 5 shares of each side that no fill explains.
                let word = format!("{:064x}", amount("5").0);
                rpc(json!(format!(
                    "0x{:064x}{len:064x}{}",
                    32,
                    word.repeat(len)
                )))
            }
            _ => panic!("unexpected read"),
        }
    })
    .await?;
    let (_listener, ws) = local_ws().await?;
    let tmp = tempfile::tempdir()?;
    let path = tmp.path().join("test.sqlite");
    let net = Network::new(
        &path,
        cfg,
        w,
        ReadClients::local(mock.url.clone(), ws)?,
        vec![m.clone()],
    )?;
    let c = db::open(&path)?;
    let accounts = net.cache.read().await.targets.clone();
    assert!(!accounts.is_empty());
    for a in &accounts {
        crate::engine::Engine::verify_target(&c, "77", a, 1, [ZERO, ZERO], now())?;
    }
    let head = |time| Head {
        height: 10,
        hash: keccak("10"),
        time,
    };
    // Seconds after the end the venue pays out the winning shares of every holder without
    // a trade. Blocks from the end on are never compared with the fills.
    for time in [m.end, m.end + 60_000] {
        db::put(&c, "head", &head(time))?;
        net.positions_once().await?;
    }
    assert_eq!(reads.load(SeqCst), 0);
    assert!(!db::flag(&c, "lock:77")?);
    // A block before the end still is. Shares the fills do not explain, such as the fee
    // the venue pays back, set the ledger to the chain.
    db::put(&c, "head", &head(m.end - 1))?;
    net.positions_once().await?;
    assert_eq!(reads.load(SeqCst), 1);
    assert!(!db::flag(&c, "lock:77")?);
    for a in &accounts {
        assert_eq!(
            crate::engine::Engine::target_qty(&c, "77", a, Direction::D)?,
            Some(amount("5"))
        );
    }
    // Fewer shares than the fills, on the side a position of ours follows, freeze the
    // market and say by how much.
    let first = accounts.iter().next().unwrap();
    c.execute("DELETE FROM kv WHERE key=?", [format!("target:77:{first}")])?;
    crate::engine::Engine::verify_target(&c, "77", first, 1, [amount("6"), ZERO], now())?;
    let mut p = crate::orders::Portfolio::load(&c, &net.cfg, now())?;
    p.positions.insert(
        "77".into(),
        crate::orders::Position {
            leader: first.clone(),
            dir: Direction::U,
            qty: ONE,
            basis: ONE,
            spent: ONE,
            opens: 1,
            adds: 0,
            last_buy_ms: 0,
            buy_order_hashes: Vec::new(),
            sold: false,
            seq: 1,
            leg_cost: ONE,
            leg_proceeds: ZERO,
            buy_fee_shares: ZERO,
            rebate_shares: ZERO,
            buy_proof_height: 0,
            rebate_checked_height: 0,
            pre_buy_shares: ZERO,
        },
    );
    p.save(&c)?;
    net.positions_once().await?;
    assert_eq!(reads.load(SeqCst), 2);
    assert!(db::flag(&c, "lock:77")?);
    // Below the alert's header line.
    let bodies = c
        .prepare("SELECT body FROM alerts WHERE kind='市场已冻结'")?
        .query_map([], |r| r.get::<_, String>(0))?
        .map(|b| Ok(b?.split_once('\n').context("no header")?.1.to_owned()))
        .collect::<Result<Vec<_>>>()?;
    assert_eq!(
        bodies,
        [format!(
            "市场 77\n链上份额与目标成交账本不符，需先核对\n{first}\n按成交记录：涨 6 份，跌 0 份\n链上（区块 10）：涨 5 份，跌 5 份"
        )]
    );
    Ok(())
}
async fn session_network(
    cfg: Config,
    w: Watchlist,
    m: &Market,
    rpc_url: Url,
    ws: Url,
    t: i64,
) -> Result<(Network, rusqlite::Connection, tempfile::TempDir)> {
    network_on(cfg, w, m, ReadClients::local(rpc_url, ws)?, t).await
}
/// Like `session_network`, with any number of nodes.
async fn network_on(
    cfg: Config,
    w: Watchlist,
    m: &Market,
    http: ReadClients,
    t: i64,
) -> Result<(Network, rusqlite::Connection, tempfile::TempDir)> {
    let tmp = tempfile::tempdir()?;
    let path = tmp.path().join("test.sqlite");
    let net = Network::new(&path, cfg, w, http, vec![m.clone()])?;
    let initial = Head {
        height: 10,
        hash: keccak("10"),
        time: t - 120_000,
    };
    let c = db::open(&path)?;
    db::put(&c, "head", &initial)?;
    db::put(&c, "cursor:marketId:77", &t)?;
    net.positions_once().await?;
    net.mark_once().await?;
    db::put(&c, "health:BSC RPC", &true)?;
    {
        let mut cache = net.cache.write().await;
        cache.checkpoint = 10;
        cache.recorded_since = initial.time;
        cache.book(
            "77",
            crate::protocol::Book {
                time: t,
                bids: vec![(amount("0.49"), amount("20"))],
                asks: vec![(amount("0.51"), amount("20"))],
            },
        );
    }
    Ok((net, c, tmp))
}
/// What the node answers in the chain session tests, besides headers.
fn chain_reads(v: &Value) -> (u16, Value) {
    let p = &v["params"];
    match v["method"].as_str().unwrap() {
        "eth_blockNumber" => rpc(json!("0xa")),
        "eth_getLogs" => rpc(json!([])),
        "eth_call" if p[0]["data"].as_str().unwrap().starts_with("0x4e1273f4") => rpc(json!(
            format!("0x{:064x}{:064x}{}", 32, 26, "0".repeat(26 * 64))
        )),
        "eth_call" => rpc(json!(format!("0x{:064x}", 0))),
        method => panic!("unexpected read {method}"),
    }
}
/// Confirms the chain ID and the subscriptions as a node does: the logs as sub2 to
/// sub4, then the headers as sub5.
async fn subscribed(s: &mut WebSocket<TcpStream>) -> Result<()> {
    for i in 1..=5 {
        let req: Value = serde_json::from_slice(s.next_frame().await?.payload())?;
        assert_eq!(req["id"], i);
        let result = match i {
            1 => {
                assert_eq!(req["method"], "eth_chainId");
                "0x38".to_string()
            }
            5 => {
                assert_eq!(req["params"], json!(["newHeads"]));
                "sub5".to_string()
            }
            _ => {
                assert_eq!(req["params"][0], "logs");
                format!("sub{i}")
            }
        };
        s.send(Frame::text(json!({"id":i,"result":result}).to_string()))
            .await?;
    }
    Ok(())
}
async fn push(s: &mut WebSocket<TcpStream>, sub: &str, result: &Value) -> Result<()> {
    s.send(Frame::text(
        json!({"method":"eth_subscription","params":{"subscription":sub,"result":result}})
            .to_string(),
    ))
    .await?;
    Ok(())
}
/// A taker buy of 1000 Up shares for 500 USDT by `owner`, in block `block`.
fn bought(m: &Market, owner: &str, index: u64, block: u64) -> Result<Value> {
    let up = m
        .tokens
        .iter()
        .find(|(_, d)| **d == Direction::U)
        .context("Up")?
        .0
        .parse::<ethnum::U256>()?;
    Ok(json!({
        "blockNumber":format!("0x{block:x}"),"logIndex":format!("0x{index:x}"),
        "address":EXCHANGES[0],"blockHash":keccak(block.to_string()),
        "transactionHash":keccak(format!("tx-{index}")),
        "topics":[*FILLED,keccak(format!("order-{index}")),topic_address(owner),topic_address(EXCHANGES[0])],
        "data":format!("0x{:064x}{up:064x}{:064x}{:064x}{:064x}",0,amount("500").0,amount("1000").0,0)
    }))
}
/// The same account sells these shares again, for the same price.
fn sold(m: &Market, owner: &str, index: u64, block: u64) -> Result<Value> {
    let mut row = bought(m, owner, index, block)?;
    let data = row["data"].as_str().context("data")?.to_owned();
    let word = |n: usize| &data[2 + n * 64..2 + (n + 1) * 64];
    // The two assets change places, and so do their amounts.
    row["data"] = json!(format!(
        "0x{}{}{}{}{}",
        word(1),
        word(0),
        word(3),
        word(2),
        word(4)
    ));
    Ok(row)
}
/// The reason, arrival and header time of the decision on fill `index`.
fn decided_with(c: &rusqlite::Connection, index: u64) -> rusqlite::Result<(String, i64, i64)> {
    c.query_row(
        "SELECT d.reason,d.observed_ms,t.header_ms FROM decisions d JOIN timings t ON t.id=d.id WHERE d.id=?",
        [format!("56:{}:{index}", keccak(format!("tx-{index}")))],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
    )
}

#[tokio::test]
async fn a_fill_whose_header_was_pushed_first_asks_no_https_node() -> Result<()> {
    let (mut cfg, w) = settings()?;
    cfg.expiry = 30_000;
    cfg.book_age = 30_000;
    let m = market()?;
    let t = now();
    let trade = bought(&m, &w.accounts[0].address, 1, 11)?;
    let asked = Arc::new(AtomicU64::new(0));
    let headers = asked.clone();
    let mock = Mock::start(move |_, v| {
        if v["method"] == "eth_getBlockByNumber" {
            let n = hex_height(v["params"][0].as_str().unwrap()).unwrap();
            if n == 11 {
                headers.fetch_add(1, SeqCst);
            }
            return rpc(block(n, t));
        }
        chain_reads(v)
    })
    .await?;
    let (listener, ws) = local_ws().await?;
    let (net, c, _tmp) = session_network(cfg, w, &m, mock.url.clone(), ws, t).await?;
    let srv = tokio::spawn(async move {
        let mut s = upgrade(&listener, false).await?;
        subscribed(&mut s).await?;
        push(&mut s, "sub5", &block(11, t)).await?;
        push(&mut s, "sub2", &trade).await?;
        sleep(Duration::from_millis(300)).await;
        Ok::<_, anyhow::Error>(())
    });
    // The node hangs up at the end.
    let ended = timeout(Duration::from_secs(8), net.chain_session(0)).await?;
    srv.await??;
    assert!(ended.is_err());
    let (reason, observed, header) = decided_with(&c, 1)?;
    assert_eq!(reason, "BUY");
    // The header was in hand when the fill came: no wait, and no HTTPS ask at all.
    assert_eq!(header, observed);
    assert_eq!(asked.load(SeqCst), 0);
    Ok(())
}

/// One bad answer of an HTTPS node marks the node list as faulty until the next good one. A
/// sale that comes in between waits for that. Shares of the trader that have not been
/// checked on chain for too long are another matter: what to sell is not certain then.
#[tokio::test]
async fn a_sale_waits_out_a_node_fault_but_not_an_unchecked_holding() -> Result<()> {
    for node_fault in [true, false] {
        let (mut cfg, w) = settings()?;
        cfg.expiry = 30_000;
        cfg.book_age = 30_000;
        let m = market()?;
        let t = now();
        let owner = w.accounts[0].address.clone();
        let (buy, sale) = (bought(&m, &owner, 1, 11)?, sold(&m, &owner, 2, 11)?);
        let mock = Mock::start(move |_, v| {
            if v["method"] == "eth_getBlockByNumber" {
                let n = hex_height(v["params"][0].as_str().unwrap()).unwrap();
                return rpc(block(n, t));
            }
            chain_reads(v)
        })
        .await?;
        let (listener, ws) = local_ws().await?;
        let (net, c, tmp) = session_network(cfg, w, &m, mock.url.clone(), ws, t).await?;
        let path = tmp.path().join("test.sqlite");
        let srv = tokio::spawn(async move {
            let mut s = upgrade(&listener, false).await?;
            subscribed(&mut s).await?;
            push(&mut s, "sub5", &block(11, t)).await?;
            push(&mut s, "sub2", &buy).await?;
            let db = db::open(&path)?;
            while decided_with(&db, 1).is_err() {
                sleep(Duration::from_millis(10)).await;
            }
            if node_fault {
                db::put(&db, "health:BSC RPC", &false)?;
            } else {
                db::put(&db, &format!("verified:77:{owner}"), &(t - 3_600_000))?;
            }
            push(&mut s, "sub2", &sale).await?;
            sleep(Duration::from_millis(400)).await;
            Ok::<_, anyhow::Error>(())
        });
        let ended = timeout(Duration::from_secs(8), net.chain_session(0)).await?;
        srv.await??;
        assert!(ended.is_err());
        assert_eq!(decided_with(&c, 1)?.0, "BUY");
        let queue = crate::engine::load_pending_exits(&c)?;
        let (reason, history): (String, bool) = c.query_row(
            "SELECT reason,history FROM decisions WHERE side='SELL'",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        if node_fault {
            assert_eq!((reason.as_str(), history), ("等待退出排队", false));
            assert!(queue.len() == 1 && queue[0].detail == "RPC节点异常");
        } else {
            assert_eq!((reason.as_str(), history), ("历史补账", true));
            assert!(queue.is_empty());
        }
        assert_eq!(db::flag(&c, "pause")?, !node_fault);
    }
    Ok(())
}

/// A node takes back a fill it has pushed. What the ledger holds of that account's shares in
/// the round is wrong then, so that round is frozen. Nothing else stops, and the feed goes on.
#[tokio::test]
async fn one_node_revoking_a_fill_freezes_its_round_and_nothing_else() -> Result<()> {
    let (mut cfg, w) = settings()?;
    cfg.expiry = 30_000;
    cfg.book_age = 30_000;
    let m = market()?;
    let t = now();
    let mock = Mock::start(move |_, v| match v["method"].as_str().unwrap() {
        "eth_getBlockByNumber" => {
            let n = hex_height(v["params"][0].as_str().unwrap()).unwrap();
            rpc(block(n, t))
        }
        _ => chain_reads(v),
    })
    .await?;
    let owner = &w.accounts[0].address;
    let (kept, unseen) = (bought(&m, owner, 1, 11)?, bought(&m, owner, 9, 11)?);
    let gone = |fill: &Value| {
        let mut fill = fill.clone();
        fill["removed"] = json!(true);
        fill
    };
    let (listener, ws) = local_ws().await?;
    let (net, c, _tmp) = session_network(cfg, w.clone(), &m, mock.url.clone(), ws, t).await?;
    let ledger = c.path().unwrap().to_owned();
    let frozen = |c: &rusqlite::Connection| db::flag(c, "lock:77");
    let srv = tokio::spawn(async move {
        let mut s = upgrade(&listener, false).await?;
        subscribed(&mut s).await?;
        let c = db::open(&ledger)?;
        // One the bot never acted on says nothing about the round.
        push(&mut s, "sub2", &gone(&unseen)).await?;
        push(&mut s, "sub2", &kept).await?;
        while decided_with(&c, 1).is_err() {
            sleep(Duration::from_millis(5)).await;
        }
        assert!(!frozen(&c)?);
        push(&mut s, "sub2", &gone(&kept)).await?;
        while !frozen(&c)? {
            sleep(Duration::from_millis(5)).await;
        }
        push(&mut s, "sub2", &unseen).await?;
        while decided_with(&c, 9).is_err() {
            sleep(Duration::from_millis(5)).await;
        }
        Ok::<_, anyhow::Error>(())
    });
    let session = timeout(Duration::from_secs(8), net.chain_session(0)).await?;
    // It is the node that hung up at the end, not the session.
    timeout(Duration::from_secs(2), srv).await???;
    assert!(session.unwrap_err().is::<super::chain::WsFault>());
    assert_eq!(decided_with(&c, 1)?.0, "BUY");
    assert_eq!(decided_with(&c, 9)?.0, "冻结");
    for flag in ["reorg", "emergency", "pause"] {
        assert!(!db::flag(&c, flag)?, "{flag}");
    }
    let audit: String = c.query_row(
        "SELECT group_concat(data) FROM audit WHERE kind='fill_revoked'",
        [],
        |r| r.get(0),
    )?;
    let audit: Value = serde_json::from_str(&audit)?;
    assert_eq!(
        (&audit["block"], &audit["markets"]),
        (&json!(11), &json!(["77"]))
    );
    Ok(())
}
/// The WebSocket node pushes a fill of a block that the HTTPS node knows as another one.
/// The bot does not act on it, takes a new connection, and leaves it to the confirmed scan.
#[tokio::test]
async fn a_fill_whose_block_the_https_node_disputes_only_ends_the_session() -> Result<()> {
    let (cfg, w) = settings()?;
    let m = market()?;
    let t = now();
    let mock = Mock::start(move |_, v| match v["method"].as_str().unwrap() {
        "eth_getBlockByNumber" => {
            let n = hex_height(v["params"][0].as_str().unwrap()).unwrap();
            let mut header = block(n, t);
            if n > 10 {
                header["hash"] = json!(keccak(format!("fork-{n}")));
            }
            rpc(header)
        }
        _ => chain_reads(v),
    })
    .await?;
    let fill = bought(&m, &w.accounts[0].address, 1, 11)?;
    let (listener, ws) = local_ws().await?;
    let (net, c, _tmp) = session_network(cfg, w, &m, mock.url.clone(), ws, t).await?;
    let srv = tokio::spawn(async move {
        let mut s = upgrade(&listener, false).await?;
        subscribed(&mut s).await?;
        push(&mut s, "sub2", &fill).await?;
        let _ = s.next_frame().await;
        Ok::<_, anyhow::Error>(())
    });
    let session = timeout(Duration::from_secs(8), net.chain_session(0)).await?;
    let e = session.unwrap_err();
    assert!(
        e.is::<super::chain::WsFault>() && e.to_string().contains("区块不一致"),
        "{e:#}"
    );
    srv.await??;
    assert!(decided_with(&c, 1).is_err());
    for flag in ["reorg", "emergency", "pause", "lock:77"] {
        assert!(!db::flag(&c, flag)?, "{flag}");
    }
    Ok(())
}

#[tokio::test]
async fn a_fill_before_its_header_takes_the_push_when_https_has_not_seen_the_block() -> Result<()> {
    let (mut cfg, w) = settings()?;
    cfg.expiry = 30_000;
    cfg.book_age = 30_000;
    let m = market()?;
    let t = now();
    let trade = bought(&m, &w.accounts[0].address, 1, 11)?;
    let asked = Arc::new(AtomicU64::new(0));
    let headers = asked.clone();
    let mock = Mock::start(move |_, v| {
        if v["method"] == "eth_getBlockByNumber" {
            let n = hex_height(v["params"][0].as_str().unwrap()).unwrap();
            if n == 11 {
                // The HTTPS node never sees block 11.
                headers.fetch_add(1, SeqCst);
                return rpc(Value::Null);
            }
            return rpc(block(n, t));
        }
        chain_reads(v)
    })
    .await?;
    let (listener, ws) = local_ws().await?;
    let (net, c, _tmp) = session_network(cfg, w, &m, mock.url.clone(), ws, t).await?;
    let srv = tokio::spawn(async move {
        let mut s = upgrade(&listener, false).await?;
        subscribed(&mut s).await?;
        // Pushed once the session listens, so that the read times are the push times.
        sleep(Duration::from_millis(300)).await;
        push(&mut s, "sub2", &trade).await?;
        sleep(Duration::from_millis(40)).await;
        // First a competing block at the same height, which the fill does not name.
        let mut other = block(11, t);
        other["hash"] = json!(keccak("another 11"));
        push(&mut s, "sub5", &other).await?;
        push(&mut s, "sub5", &block(11, t)).await?;
        sleep(Duration::from_millis(300)).await;
        Ok::<_, anyhow::Error>(())
    });
    let ended = timeout(Duration::from_secs(8), net.chain_session(0)).await?;
    srv.await??;
    assert!(ended.is_err());
    let (reason, observed, header) = decided_with(&c, 1)?;
    assert_eq!(reason, "BUY");
    // Decided on the push, long before the HTTPS node would have given up after 620 ms.
    let waited = header - observed;
    assert!((30..400).contains(&waited), "waited {waited} ms");
    let asks = asked.load(SeqCst);
    assert!((1..5).contains(&asks), "{asks} asks");
    Ok(())
}

#[tokio::test]
async fn a_failed_https_ask_leaves_the_push_the_rest_of_its_time() -> Result<()> {
    let (mut cfg, w) = settings()?;
    cfg.expiry = 30_000;
    cfg.book_age = 30_000;
    let m = market()?;
    let t = now();
    let owner = w.accounts[0].address.clone();
    let (trade, next) = (bought(&m, &owner, 1, 11)?, bought(&m, &owner, 2, 12)?);
    let mock = Mock::start(move |_, v| {
        if v["method"] == "eth_getBlockByNumber" {
            let n = hex_height(v["params"][0].as_str().unwrap()).unwrap();
            if n >= 11 {
                return (500, json!({}));
            }
            return rpc(block(n, t));
        }
        chain_reads(v)
    })
    .await?;
    let (listener, ws) = local_ws().await?;
    let (net, c, _tmp) = session_network(cfg, w, &m, mock.url.clone(), ws, t).await?;
    let pushed = Arc::new(Mutex::new(None));
    let last = pushed.clone();
    let srv = tokio::spawn(async move {
        let mut s = upgrade(&listener, false).await?;
        subscribed(&mut s).await?;
        sleep(Duration::from_millis(300)).await;
        push(&mut s, "sub2", &trade).await?;
        sleep(Duration::from_millis(100)).await;
        push(&mut s, "sub5", &block(11, t)).await?;
        // Block 12 is never pushed, and the HTTPS node still fails.
        push(&mut s, "sub2", &next).await?;
        *last.lock().unwrap() = Some(std::time::Instant::now());
        sleep(Duration::from_secs(3)).await;
        Ok::<_, anyhow::Error>(())
    });
    let ended = timeout(Duration::from_secs(8), net.chain_session(0)).await?;
    let gone = std::time::Instant::now();
    srv.abort();
    let e = ended.expect_err("block 12 has no header from either source");
    // The HTTPS error ends it, not the WebSocket node, and only once the push had its time.
    assert!(e.downcast_ref::<chain::WsFault>().is_none(), "{e:#}");
    let since = gone - pushed.lock().unwrap().context("block 12 was announced")?;
    let budget = Duration::from_millis(ANNOUNCED_RETRY_MS.iter().sum());
    assert!(
        since >= budget - Duration::from_millis(20) && since < Duration::from_secs(2),
        "{since:?}"
    );
    assert_eq!(decided_with(&c, 1)?.0, "BUY");
    assert!(decided_with(&c, 2).is_err());
    Ok(())
}

#[tokio::test]
async fn an_unreadable_header_push_ends_the_session_as_a_node_fault() -> Result<()> {
    let (cfg, w) = settings()?;
    let m = market()?;
    let t = now();
    let mock = Mock::start(move |_, v| {
        if v["method"] == "eth_getBlockByNumber" {
            let n = hex_height(v["params"][0].as_str().unwrap()).unwrap();
            return rpc(block(n, t));
        }
        chain_reads(v)
    })
    .await?;
    let (listener, ws) = local_ws().await?;
    let (net, _c, _tmp) = session_network(cfg, w, &m, mock.url.clone(), ws, t).await?;
    let srv = tokio::spawn(async move {
        let mut s = upgrade(&listener, false).await?;
        subscribed(&mut s).await?;
        // PublicNode pushes an empty result when it drops a subscription.
        push(&mut s, "sub5", &json!({})).await?;
        sleep(Duration::from_millis(300)).await;
        Ok::<_, anyhow::Error>(())
    });
    let ended = timeout(Duration::from_secs(8), net.chain_session(0)).await?;
    srv.await??;
    let e = ended.expect_err("an empty header push ends the session");
    assert!(e.downcast_ref::<chain::WsFault>().is_some(), "{e:#}");
    assert!(e.to_string().contains("区块头无效"), "{e:#}");
    Ok(())
}

#[test]
fn block_time_takes_milliseconds_from_mix_hash_only_when_they_fit() {
    let header = |mix: Value| json!({"timestamp":"0x6b2c4f3a","mixHash":mix});
    let seconds = 0x6b2c4f3a_u64;
    let base = seconds as i64 * 1000;
    assert_eq!(
        chain::block_ms(&header(json!(format!("0x{:064x}", 900))), seconds),
        base + 900
    );
    assert_eq!(
        chain::block_ms(&header(json!(format!("0x{:064x}", 0))), seconds),
        base
    );
    assert_eq!(
        chain::block_ms(&header(json!(format!("0x{:064x}", 999))), seconds),
        base + 999
    );
    // Before BEP-520 mixHash was a hash. Anything that is not a millisecond count is ignored.
    for other in [
        json!(format!("0x{:064x}", 1000)),
        json!(format!("0x{:064x}", 1u128 << 64)),
        json!(keccak("random")),
        json!("0x384"),
        json!(format!("0X{:064x}", 900)),
        json!(900),
        Value::Null,
    ] {
        assert_eq!(
            chain::block_ms(&header(other.clone()), seconds),
            base,
            "{other}"
        );
    }
}

/// The series list as `GET /v1/series` sends it: ours is the BTC five-minute one.
pub(super) fn series_list() -> Value {
    json!({"success":true,"data":[
        {"slug":"btc-updown-15m","symbol":"BTC","marketVariant":"CRYPTO_UP_DOWN","intervalSeconds":900},
        {"slug":"eth-updown-5m","symbol":"ETH","marketVariant":"CRYPTO_UP_DOWN","intervalSeconds":300},
        {"slug":"btc-updown-5m","symbol":"BTC","marketVariant":"CRYPTO_UP_DOWN","intervalSeconds":300}]})
}
/// A round as `GET /v1/series/{slug}/rounds` sends it, with the fields the bot reads and
/// some it must ignore. Like the real API, its market has no times and no order minimums,
/// and both `positionId` and the deprecated `onChainId` name each outcome.
pub(super) fn round(start: i64, id: u64) -> Value {
    let iso = |t: i64| {
        chrono::DateTime::from_timestamp_millis(t)
            .unwrap()
            .to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
    };
    let outcome = |name: &str, index: u64| {
        json!({"name":name,"indexSet":index,"onChainId":format!("{id}{index}"),
            "positionId":format!("{id}{index}"),"status":null,"bestBid":null,"bestAsk":null})
    };
    json!({"id":9000 + id,"slug":format!("btc-updown-5m-{start}"),"title":"BTC Up or Down",
        "seriesSlug":"btc-updown-5m","protocol":"LEGACY","isNegRisk":false,"isYieldBearing":false,
        "marketVariant":"CRYPTO_UP_DOWN","variantData":{"type":"CRYPTO_UP_DOWN",
            "priceFeedProvider":"BINANCE","priceFeedSymbol":"BTCUSDT","startPrice":null,"endPrice":null},
        "startsAt":iso(start),"endsAt":iso(start + 300_000),"status":"OPEN","isVisible":true,
        "markets":[{"id":id,"title":"BTC Up or Down","question":"?","tradingStatus":"OPEN",
            "status":"REGISTERED","isVisible":true,"isNegRisk":false,"isYieldBearing":false,
            "feeRateBps":200,"makerFeeBps":0,"feeExponent":1,"decimalPrecision":2,
            "marketVariant":"CRYPTO_UP_DOWN","variantData":null,"seriesSlug":"btc-updown-5m",
            "categorySlug":format!("btc-updown-5m-{start}"),"resolvedAt":null,
            "speedBump":{"delayMs":500,"liveDelayMs":null,"liveFrom":null,"isRemovalLocked":true},
            "outcomes":[outcome("Up", 1), outcome("Down", 2)]}]})
}

#[test]
fn series_rounds_give_the_live_and_next_markets_from_official_fields() -> Result<()> {
    let (cfg, _) = settings()?;
    let t = now();
    let start = t - t % 300_000;
    assert_eq!(
        predict::matching_series(&series_list(), &cfg)?,
        ["btc-updown-5m"]
    );
    // A slug goes into a request path, so anything but lowercase, digits and hyphens is refused.
    let mut odd = series_list();
    odd["data"][2]["slug"] = json!("../markets");
    assert!(predict::matching_series(&odd, &cfg).is_err());
    odd["data"].as_array_mut().unwrap().truncate(2);
    let none = predict::matching_series(&odd, &cfg).unwrap_err();
    assert_eq!(none.to_string(), "Predict 没有 BTC 5 分钟涨跌系列");

    let slug = "btc-updown-5m";
    let live = predict::round_markets(&round(start, 77), slug, &cfg, t)?;
    assert_eq!(live.len(), 1);
    let (m, delay) = &live[0];
    assert_eq!(
        (m.id.as_str(), m.start, m.end, *delay),
        ("77", start, start + 300_000, Some(500))
    );
    assert_eq!(
        (m.tokens["771"], m.tokens["772"]),
        (Direction::U, Direction::D)
    );
    // The API's own minimums, since markets carry none.
    assert_eq!(
        (m.min_qty, m.min_value, m.fee_rate_bps, m.precision),
        (amount("0.01"), amount("1"), 200, 2)
    );
    assert_eq!((m.exchange.as_str(), m.valid_until), (EXCHANGES[0], 0));
    // The next round is listed too. Later rounds and ended rounds give nothing.
    assert_eq!(
        predict::round_markets(&round(start + 300_000, 78), slug, &cfg, t)?.len(),
        1
    );
    for later in [start + 600_000, start - 300_000] {
        assert!(predict::round_markets(&round(later, 79), slug, &cfg, t)?.is_empty());
    }
    // Feed symbols as Binance and Pyth spell them pass. Another base or quote does not.
    for (symbol, ok) in [
        ("BTC_USD", true),
        ("Crypto.BTC/USD", true),
        ("btcusdt", true),
        ("BTC-USDC", true),
        ("WBTCUSDT", false),
        ("BTCDOMUSDT", false),
        ("BTC_EUR", false),
        ("ETHUSDT", false),
    ] {
        let mut r = round(start, 77);
        r["variantData"]["priceFeedSymbol"] = json!(symbol);
        assert_eq!(
            predict::round_markets(&r, slug, &cfg, t).is_ok(),
            ok,
            "{symbol}"
        );
    }
    // Any contradiction rejects the round.
    let rejected = |edit: &dyn Fn(&mut Value)| {
        let mut r = round(start, 77);
        edit(&mut r);
        predict::round_markets(&r, slug, &cfg, t).is_err()
    };
    assert!(!rejected(&|_| ()));
    assert!(rejected(&|r| r["seriesSlug"] = json!("eth-updown-5m")));
    assert!(rejected(
        &|r| r["markets"][0]["seriesSlug"] = json!("btc-updown-15m")
    ));
    assert!(rejected(&|r| r["endsAt"] = Value::Null));
    assert!(rejected(&|r| r["marketVariant"] = json!("DEFAULT")));
    assert!(rejected(
        &|r| r["markets"][0]["startsAt"] = json!(start + 1000)
    ));
    assert!(rejected(
        &|r| r["markets"][0]["marketVariant"] = json!("DEFAULT")
    ));
    assert!(rejected(&|r| r["markets"][0]["variantData"] =
        json!({"type":"CRYPTO_UP_DOWN","priceFeedSymbol":"ETHUSDT"})));
    assert!(rejected(
        &|r| r["markets"][0]["outcomes"][0]["positionId"] = json!("999")
    ));
    assert!(rejected(
        &|r| r["markets"][0]["outcomes"][0]["name"] = json!("Yes")
    ));
    assert!(rejected(&|r| r["markets"][0]["feeExponent"] = Value::Null));
    assert!(rejected(&|r| r["markets"][0]["asset"] = json!("ETH")));
    assert!(rejected(&|r| r["markets"] = json!([])));
    // `positionId` alone is enough. `onChainId` is deprecated.
    let mut r = round(start, 77);
    for o in r["markets"][0]["outcomes"].as_array_mut().unwrap() {
        o.as_object_mut().unwrap().remove("onChainId");
    }
    let only = predict::round_markets(&r, slug, &cfg, t)?;
    assert_eq!(only[0].0.tokens["771"], Direction::U);
    Ok(())
}

#[tokio::test]
async fn discovery_follows_the_series_and_says_why_nothing_is_live() -> Result<()> {
    let (cfg, w) = settings()?;
    assert!(cfg.auto_markets);
    let t = now();
    let start = t - t % 300_000;
    let rounds = Arc::new(Mutex::new(vec![
        round(start, 77),
        round(start + 300_000, 78),
    ]));
    let seen = Arc::new(Mutex::new(Vec::<String>::new()));
    let (listed, log) = (rounds.clone(), seen.clone());
    let mock = Mock::start(move |line, _| {
        let path = line
            .split_whitespace()
            .nth(1)
            .unwrap_or_default()
            .to_owned();
        log.lock().unwrap().push(path.clone());
        match path.as_str() {
            "/v1/series?marketVariant=CRYPTO_UP_DOWN" => (200, series_list()),
            "/v1/series/btc-updown-5m/rounds?first=4" => {
                (200, json!({"success":true,"data":*listed.lock().unwrap()}))
            }
            other => panic!("unexpected request {other}"),
        }
    })
    .await?;
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("state");
    let net = Network::new(
        &path,
        cfg,
        w,
        ReadClients::local(mock.url.clone(), local_ws().await?.1)?,
        vec![],
    )?;
    net.auto_markets(t).await?;
    {
        let cache = net.cache.read().await;
        assert_eq!(cache.markets.keys().collect::<Vec<_>>(), ["77", "78"]);
        assert_eq!(cache.tokens["781"], "78");
    }
    // The series list is read once and kept.
    net.auto_markets(t).await?;
    let reads = |p: &str| {
        seen.lock()
            .unwrap()
            .iter()
            .filter(|x| x.as_str() == p)
            .count()
    };
    assert_eq!(reads("/v1/series?marketVariant=CRYPTO_UP_DOWN"), 1);
    assert_eq!(reads("/v1/series/btc-updown-5m/rounds?first=4"), 2);
    // A live round that fails its checks gives the reason, and the list is read again.
    {
        let mut r = rounds.lock().unwrap();
        r[0]["markets"][0]["feeExponent"] = Value::Null;
        r[0]["markets"][0]["id"] = json!(80);
    }
    let why = net.auto_markets(t).await.unwrap_err();
    assert_eq!(
        format!("{why:#}"),
        "当前 BTC 5 分钟场次未通过校验: 字段应为字符串或整数"
    );
    rounds.lock().unwrap().clear();
    let why = net.auto_markets(t).await.unwrap_err();
    assert_eq!(format!("{why:#}"), "没有找到当前 BTC 5 分钟场次");
    assert_eq!(reads("/v1/series?marketVariant=CRYPTO_UP_DOWN"), 2);
    Ok(())
}

#[tokio::test]
async fn health_reasons_are_kept_shown_and_cleared() -> Result<()> {
    let (mut cfg, w) = settings()?;
    // Zero alerts every outage at once, as before the grace period existed.
    cfg.health_alert_ms = 0;
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("state");
    let net = Network::new(
        &path,
        cfg.clone(),
        w.clone(),
        ReadClients::local("http://127.0.0.1/".parse()?, local_ws().await?.1)?,
        vec![],
    )?;
    let conn = db::open(&path)?;
    let alerts = |c: &rusqlite::Connection| -> Result<Vec<String>> {
        let mut q = c.prepare("SELECT body FROM alerts WHERE kind='数据源状态' ORDER BY rowid")?;
        Ok(q.query_map([], |r| r.get(0))?
            .collect::<rusqlite::Result<_>>()?)
    };
    net.health_of("市场发现", Err("没有找到当前 BTC 5 分钟场次".into()))
        .await?;
    // A new reason while the source stays down is kept, without a second alert.
    net.health_of("市场发现", Err("系列列表不可用\u{202e}\n".into()))
        .await?;
    let status = crate::report::status(&conn, &cfg, &w)?;
    assert_eq!(status["sources"]["health:市场发现"], false);
    assert_eq!(status["sources"]["why:市场发现"], "系列列表不可用");
    let body = &alerts(&conn)?[0];
    assert!(
        body.contains("市场发现 不可用：没有找到当前 BTC 5 分钟场次。等待退避重试"),
        "{body}"
    );
    assert_eq!(alerts(&conn)?.len(), 1);
    net.health("市场发现", true).await?;
    let status = crate::report::status(&conn, &cfg, &w)?;
    assert_eq!(status["sources"]["health:市场发现"], true);
    assert!(status["sources"].get("why:市场发现").is_none());
    let all = alerts(&conn)?;
    assert_eq!(all.len(), 2);
    assert!(all[1].contains("市场发现 已恢复"), "{all:?}");
    Ok(())
}

/// The alerts about data sources, oldest first, without their heading line.
fn source_alerts(c: &rusqlite::Connection) -> Result<Vec<String>> {
    let mut q = c.prepare("SELECT body FROM alerts WHERE kind='数据源状态' ORDER BY rowid")?;
    let bodies = q
        .query_map([], |r| r.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(bodies
        .into_iter()
        .map(|b| {
            b.split_once('\n')
                .map_or(b.clone(), |(_, text)| text.to_owned())
        })
        .collect())
}

#[test]
fn short_outages_are_counted_and_long_ones_alerted_once() -> Result<()> {
    let (cfg, w) = settings()?;
    let grace = cfg.health_alert_ms;
    assert_eq!(grace, 30_000, "the default, with no key in config.json");
    let c = db::memory()?;
    let health = |ok: bool, why: &str, t: i64| {
        let state = if ok { Ok(()) } else { Err(why.to_owned()) };
        record_health(&c, "BSC WS", state, grace, t)
    };
    let brief = || -> Result<Value> {
        Ok(crate::report::status(&c, &cfg, &w)?["sources"]["brief:BSC WS"].clone())
    };
    // The status counts short outages of the current Beijing day, by the clock. Start
    // early in that day, so that the minutes simulated here never cross midnight.
    let t = beijing_day(now()) * 86_400_000 - 28_800_000 + 60_000;
    health(true, "", t)?;
    // Down and back within the grace period: nothing is sent. The outage is watched
    // until the source has stayed up for the grace period, then counted as short.
    health(false, "Connection is closed", t + 1_000)?;
    let status = crate::report::status(&c, &cfg, &w)?;
    assert_eq!(status["sources"]["health:BSC WS"], false);
    assert_eq!(status["sources"]["why:BSC WS"], "Connection is closed");
    health(true, "", t + 3_000)?;
    assert_eq!(overdue_outages(&c, grace, t + 3_000 + grace - 1)?, 0);
    assert!(db::get::<Value>(&c, "outage:BSC WS")?.is_some());
    assert_eq!(brief()?, Value::Null);
    assert_eq!(overdue_outages(&c, grace, t + 3_000 + grace)?, 0);
    assert!(db::get::<Value>(&c, "outage:BSC WS")?.is_none());
    assert!(source_alerts(&c)?.is_empty());
    assert_eq!(brief()?, 1);
    // Down long enough: one alert when the grace period is over, and one once the
    // source has stayed up for the grace period again.
    let t = t + 100_000;
    health(false, "invalid type: null", t)?;
    assert_eq!(overdue_outages(&c, grace, t + grace - 1)?, 0);
    assert_eq!(overdue_outages(&c, grace, t + grace)?, 1);
    assert_eq!(overdue_outages(&c, grace, t + grace * 2)?, 0);
    let all = source_alerts(&c)?;
    assert_eq!(
        all,
        ["BSC WS 不可用：invalid type: null。已持续 30 秒，等待退避重试"]
    );
    health(true, "", t + 75_000)?;
    assert_eq!(overdue_outages(&c, grace, t + 75_000 + grace - 1)?, 0);
    assert_eq!(overdue_outages(&c, grace, t + 75_000 + grace)?, 1);
    assert_eq!(source_alerts(&c)?[1], "BSC WS 已恢复，中断 1 分 15 秒");
    assert_eq!(brief()?, 1, "an alerted outage is not short");
    // A source that keeps dropping is not working, even when no drop lasts the grace
    // period: drops within the grace period of the last recovery are one outage, and
    // it is alerted once their downtime adds up to the grace period.
    let t = t + 200_000;
    for k in 0..3 {
        health(false, "订阅推送的日志无效", t + k * 20_000)?;
        health(true, "", t + k * 20_000 + 9_000)?;
        assert_eq!(overdue_outages(&c, grace, t + k * 20_000 + 9_500)?, 0);
    }
    health(false, "WebSocket 连接断开", t + 60_000)?;
    assert_eq!(overdue_outages(&c, grace, t + 62_000)?, 0, "27 + 2 seconds");
    assert_eq!(overdue_outages(&c, grace, t + 64_000)?, 1);
    assert_eq!(
        source_alerts(&c)?[2],
        "BSC WS 反复中断：1 分 4 秒内断开 4 次，累计不可用 31 秒。最近原因：WebSocket 连接断开"
    );
    health(true, "", t + 66_000)?;
    assert_eq!(overdue_outages(&c, grace, t + 66_000 + grace)?, 1);
    assert_eq!(
        source_alerts(&c)?[3],
        "BSC WS 已恢复，1 分 6 秒内断开 4 次，累计不可用 33 秒"
    );
    // The same drops spread wider are separate short outages.
    let t = t + 200_000;
    for k in 0..3 {
        health(false, "Connection is closed", t + k * 40_000)?;
        health(true, "", t + k * 40_000 + 9_000)?;
        overdue_outages(&c, grace, t + k * 40_000 + 39_000)?;
    }
    assert_eq!(source_alerts(&c)?.len(), 4);
    assert_eq!(brief()?, 4);
    // Short drops in a row that end before the downtime adds up are counted one by one.
    let t = t + 200_000;
    health(false, "Connection is closed", t)?;
    health(true, "", t + 1_000)?;
    health(false, "Connection is closed", t + 5_000)?;
    health(true, "", t + 6_000)?;
    assert_eq!(overdue_outages(&c, grace, t + 6_000 + grace)?, 0);
    assert_eq!(brief()?, 6);
    assert_eq!(source_alerts(&c)?.len(), 4);
    // Drops whose downtime adds up while the source is back are alerted at the next check.
    let t = t + 200_000;
    health(false, "Connection is closed", t)?;
    health(true, "", t + 20_000)?;
    health(false, "Connection is closed", t + 21_000)?;
    health(true, "", t + 32_000)?;
    assert_eq!(overdue_outages(&c, grace, t + 33_000)?, 1);
    assert_eq!(
        source_alerts(&c)?[4],
        "BSC WS 反复中断：32 秒内断开 2 次，累计不可用 31 秒"
    );
    assert_eq!(overdue_outages(&c, grace, t + 61_000)?, 0);
    assert_eq!(overdue_outages(&c, grace, t + 62_000)?, 1);
    assert_eq!(
        source_alerts(&c)?[5],
        "BSC WS 已恢复，32 秒内断开 2 次，累计不可用 31 秒"
    );
    // A record that a source left behind while up, and one that cannot be read, are
    // dropped and never alerted.
    db::put(
        &c,
        "outage:持仓核对",
        &json!({"since": 0, "alerted": false}),
    )?;
    db::put(&c, "health:持仓核对", &true)?;
    db::put(&c, "outage:市场参数", &json!("garbage"))?;
    db::put(&c, "health:市场参数", &false)?;
    assert_eq!(overdue_outages(&c, grace, now() + grace * 10)?, 0);
    assert!(db::get::<Value>(&c, "outage:持仓核对")?.is_none());
    assert!(db::get::<Value>(&c, "outage:市场参数")?.is_none());
    // A source that starts out down is alerted after the grace period too.
    let t = now();
    record_health(&c, "Predict 只读凭证", Err(String::new()), grace, t)?;
    assert_eq!(overdue_outages(&c, grace, t + grace)?, 1);
    assert_eq!(
        source_alerts(&c)?[6],
        "Predict 只读凭证 不可用，已持续 30 秒，等待退避重试"
    );
    // A missing setting is not retried, and the alert does not say it is.
    let t = now();
    let why = format!("未配置 PREDICT_API_KEY{SETUP_NEEDED}");
    record_health(&c, "Predict 接口", Err(why.clone()), 0, t)?;
    assert_eq!(
        source_alerts(&c)?[7],
        "Predict 接口 不可用：未配置 PREDICT_API_KEY，配置后重启生效"
    );
    record_health(&c, "Predict 设置", Err(why), grace, t)?;
    assert_eq!(overdue_outages(&c, grace, t + grace)?, 1);
    assert_eq!(
        source_alerts(&c)?[8],
        "Predict 设置 不可用：未配置 PREDICT_API_KEY，配置后重启生效。已持续 30 秒"
    );
    Ok(())
}

/// The chain check runs before anything else. Its outage is alerted like any other.
#[tokio::test]
async fn an_outage_at_startup_is_alerted() -> Result<()> {
    let (mut cfg, w) = settings()?;
    cfg.health_alert_ms = 1;
    let mock = Mock::start(|_, _| (500, json!({}))).await?;
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("state");
    let net = Arc::new(Network::new(
        &path,
        cfg,
        w,
        ReadClients::local(mock.url.clone(), local_ws().await?.1)?,
        vec![],
    )?);
    let running = net.clone();
    let task = tokio::spawn(async move { running.run().await });
    let conn = db::open(&path)?;
    let mut alerts = vec![];
    for _ in 0..50 {
        sleep(Duration::from_millis(100)).await;
        alerts = source_alerts(&conn)?;
        if !alerts.is_empty() {
            break;
        }
    }
    task.abort();
    assert_eq!(alerts.len(), 1, "{alerts:?}");
    assert!(
        alerts[0].starts_with("BSC 链校验 不可用：只读请求 HTTP 500。已持续 "),
        "{alerts:?}"
    );
    Ok(())
}

/// A node for the failover tests: answers as `mode` says and counts what it was asked.
/// Modes: 0 current, 1 lagging (null headers, logs beyond its head), 2 HTTP 500, 3 rate
/// limited, 4 another chain, 5 rate limited for 1 s, 6 current but its chain ID answer
/// asks to wait 5 s, 7 rate limited for 60 s, 8 lagging and cutting log ranges short
/// to its head without a word, as some nodes do, 9 rate limited for an hour.
async fn node(mode: Arc<AtomicU64>, asked: Arc<Mutex<Vec<String>>>) -> Result<Mock> {
    Mock::start_with_headers(move |_, v| {
        let method = v["method"].as_str().unwrap_or_default().to_owned();
        asked.lock().unwrap().push(method.clone());
        let mode = mode.load(SeqCst);
        let (code, body) = match (mode, method.as_str()) {
            (2, _) => (500, json!({})),
            (3, _) => (429, json!({})),
            (5, _) => return (429, json!({}), "Retry-After: 1\r\n"),
            (7, _) => return (429, json!({}), "Retry-After: 60\r\n"),
            (9, _) => return (429, json!({}), "Retry-After: 3600\r\n"),
            (4, "eth_chainId") => rpc(json!("0x61")),
            (6, "eth_chainId") => return (200, rpc(json!("0x38")).1, "Retry-After: 5\r\n"),
            (_, "eth_chainId") => rpc(json!("0x38")),
            (1 | 8, "eth_blockNumber") => rpc(json!("0x64")),
            (_, "eth_blockNumber") => rpc(json!("0x80")),
            (1 | 8, "eth_getBlockByNumber") => rpc(Value::Null),
            (_, "eth_getBlockByNumber") => rpc(block(0x7f, 7_000)),
            (1, "eth_getLogs") => (
                200,
                json!({"jsonrpc":"2.0","id":1,"error":{"code":-32602,"message":"block range extends beyond current head block"}}),
            ),
            (_, "eth_getLogs") => rpc(json!([])),
            _ => (400, json!({})),
        };
        (code, body, "")
    })
    .await
}
/// Two nodes for the failover tests, with their modes and what each was asked.
type Nodes = ([Arc<AtomicU64>; 2], [Arc<Mutex<Vec<String>>>; 2], [Mock; 2]);
async fn two_nodes(a: u64, b: u64) -> Result<(ReadClients, Nodes)> {
    let modes = [Arc::new(AtomicU64::new(a)), Arc::new(AtomicU64::new(b))];
    let asked = [Arc::new(Mutex::new(vec![])), Arc::new(Mutex::new(vec![]))];
    let mocks = [
        node(modes[0].clone(), asked[0].clone()).await?,
        node(modes[1].clone(), asked[1].clone()).await?,
    ];
    let http = ReadClients::local_nodes(
        vec![mocks[0].url.clone(), mocks[1].url.clone()],
        vec![local_ws().await?.1],
    )?;
    Ok((http, (modes, asked, mocks)))
}

#[tokio::test]
async fn several_rpc_nodes_hand_over_lagging_failing_and_rate_limited_requests() -> Result<()> {
    let modes = [Arc::new(AtomicU64::new(1)), Arc::new(AtomicU64::new(0))];
    let asked = [Arc::new(Mutex::new(vec![])), Arc::new(Mutex::new(vec![]))];
    let a = node(modes[0].clone(), asked[0].clone()).await?;
    let b = node(modes[1].clone(), asked[1].clone()).await?;
    let http = ReadClients::local_nodes(
        vec![a.url.clone(), b.url.clone()],
        vec![local_ws().await?.1],
    )?;
    let take = |i: usize| std::mem::take(&mut *asked[i].lock().unwrap());
    let logs = json!([{"fromBlock":"0x70","toBlock":"0x7d"}]);
    // The first node lags: it does not have the last block of the range, and hands the
    // request to the second, which then leads.
    assert_eq!(http.rpc("eth_getLogs", logs.clone()).await?, json!([]));
    assert_eq!(take(0), ["eth_chainId", "eth_getBlockByNumber"]);
    assert_eq!(
        take(1),
        ["eth_chainId", "eth_getBlockByNumber", "eth_getLogs"]
    );
    assert_eq!(http.rpc("eth_blockNumber", json!([])).await?, "0x80");
    assert!(take(0).is_empty(), "the node that answered is asked first");
    assert_eq!(take(1), ["eth_blockNumber"]);
    // A header that only one node has seen yet comes from that node.
    modes[1].store(1, SeqCst);
    modes[0].store(0, SeqCst);
    assert!(
        http.rpc_opt("eth_getBlockByNumber", json!(["0x7f", false]))
            .await?
            .is_some()
    );
    assert_eq!(take(1), ["eth_getBlockByNumber"]);
    assert_eq!(take(0), ["eth_getBlockByNumber"]);
    // Neither has it: no data, no error, and the leader stays.
    modes[0].store(1, SeqCst);
    assert!(
        http.rpc_opt("eth_getBlockByNumber", json!(["0x81", false]))
            .await?
            .is_none()
    );
    assert_eq!(take(0), ["eth_getBlockByNumber"]);
    assert_eq!(take(1), ["eth_getBlockByNumber"]);
    // Both fail: the error is the first node's, with its host name and no address.
    modes[0].store(2, SeqCst);
    modes[1].store(2, SeqCst);
    let e = format!(
        "{:#}",
        http.rpc("eth_blockNumber", json!([])).await.unwrap_err()
    );
    assert_eq!(e, "只读请求 HTTP 500（127.0.0.1）");
    // A rate limited node is passed over at once while the other answers.
    modes[0].store(5, SeqCst);
    modes[1].store(0, SeqCst);
    take(0);
    take(1);
    assert_eq!(http.rpc("eth_blockNumber", json!([])).await?, "0x80");
    assert_eq!(take(0).len(), 1);
    assert_eq!(take(1).len(), 1);
    // When the other node fails, the request waits for the limit to end, which a single
    // node does too, and asks the limited node once more.
    modes[0].store(0, SeqCst);
    modes[1].store(2, SeqCst);
    let started = std::time::Instant::now();
    assert_eq!(http.rpc("eth_blockNumber", json!([])).await?, "0x80");
    assert!(started.elapsed() < Duration::from_secs(3));
    assert_eq!(take(0), ["eth_blockNumber"]);
    assert_eq!(take(1), ["eth_blockNumber"]);
    Ok(())
}

/// A node that answers each request after `delay`, each on its own connection, and
/// counts the answers it has finished. `has` says whether it has seen the block yet.
async fn slow_node(
    delay: Duration,
    has: Arc<AtomicBool>,
    done: Arc<AtomicU64>,
) -> Result<(Url, JoinHandle<()>)> {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await?;
    let url = Url::parse(&format!("http://{}/", listener.local_addr()?))?;
    let task = tokio::spawn(async move {
        while let Ok((mut s, _)) = listener.accept().await {
            let (has, done) = (has.clone(), done.clone());
            tokio::spawn(async move {
                let Ok((_, b)) = request(&mut s).await else {
                    return;
                };
                let (_, body) = match b["method"].as_str() {
                    Some("eth_chainId") => rpc(json!("0x38")),
                    _ => {
                        sleep(delay).await;
                        if has.load(SeqCst) {
                            let n = hex_height(b["params"][0].as_str().unwrap()).unwrap();
                            rpc(block(n, 7_250))
                        } else {
                            rpc(Value::Null)
                        }
                    }
                };
                let body = body.to_string();
                let head = format!(
                    "HTTP/1.1 200 test\r\nContent-Length: {}\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                if s.write_all(format!("{head}{body}").as_bytes())
                    .await
                    .is_ok()
                {
                    done.fetch_add(1, SeqCst);
                }
            });
        }
    });
    Ok((url, task))
}

#[tokio::test]
async fn an_announced_header_comes_from_whichever_node_answers_first() -> Result<()> {
    let (has, done) = (Arc::new(AtomicBool::new(true)), Arc::new(AtomicU64::new(0)));
    let (slow, task) = slow_node(Duration::from_millis(800), has.clone(), done.clone()).await?;
    let mode = Arc::new(AtomicU64::new(0));
    let asked = Arc::new(Mutex::new(vec![]));
    let fast = node(mode.clone(), asked.clone()).await?;
    // The slow node leads.
    let http = ReadClients::local_nodes(vec![slow, fast.url.clone()], vec![local_ws().await?.1])?;
    let race = || http.header_race(json!(["0x7f", false]));
    let started = std::time::Instant::now();
    let header = race().await?.context("a header")?;
    assert!(
        started.elapsed() < Duration::from_millis(600),
        "{:?}",
        started.elapsed()
    );
    assert_eq!(header["number"], "0x7f");
    assert_eq!(http.leader(), 0, "a race moves no lead");
    // The slow node still finishes its answer, and its connection is not cut.
    sleep(Duration::from_millis(1000)).await;
    assert_eq!(done.load(SeqCst), 2, "chain ID and the header");
    // The fast node has not seen the block: the slow node's header is waited for.
    mode.store(1, SeqCst);
    let started = std::time::Instant::now();
    assert!(race().await?.is_some());
    assert!(started.elapsed() >= Duration::from_millis(800));
    // Neither has it: no data, and no error.
    has.store(false, SeqCst);
    assert!(race().await?.is_none());
    // With one node a race is the usual request.
    let one = ReadClients::local(fast.url.clone(), local_ws().await?.1)?;
    mode.store(0, SeqCst);
    assert!(one.header_race(json!(["0x7f", false])).await?.is_some());
    task.abort();
    Ok(())
}

/// What can wait goes apart once no node takes a request, and not when another node takes what
/// one refuses. What cannot wait is never held up, but counts.
#[tokio::test]
async fn what_can_wait_goes_apart_once_no_node_takes_a_request() -> Result<()> {
    let (http, (modes, _asked, _mocks)) = two_nodes(0, 0).await?;
    let later = http.queued(queue::Place::After);
    for i in 0..5 {
        assert_eq!(later.rpc("eth_blockNumber", json!([])).await?, "0x80");
        // From the second time on the first node is limited, and the other one answers.
        modes[0].store(7, SeqCst);
        assert!(later.gap().is_zero(), "{i}");
    }
    assert!(http.limits_told() > 0);
    // Now the other one is limited as well, for a minute.
    modes[1].store(7, SeqCst);
    assert!(http.rpc("eth_blockNumber", json!([])).await.is_err());
    assert!(later.gap().is_zero(), "nobody has waited yet");
    assert!(later.rpc("eth_blockNumber", json!([])).await.is_err());
    assert!(later.gap() >= Duration::from_millis(200));
    // The next one that can wait does, and one that cannot does not.
    let started = std::time::Instant::now();
    for _ in 0..20 {
        assert!(http.rpc("eth_blockNumber", json!([])).await.is_err());
    }
    assert!(started.elapsed() < Duration::from_millis(100));
    assert!(later.rpc("eth_blockNumber", json!([])).await.is_err());
    assert!(started.elapsed() >= Duration::from_millis(150));
    // None of them was sent, as both nodes were known to be limited. They count all the same,
    // or the gap would have become shorter by now.
    assert_eq!(later.gap(), Duration::from_millis(200));
    // But they are no reason for a longer one, however long it goes on: the nodes have said
    // nothing new.
    sleep(Duration::from_millis(2_000)).await;
    for _ in 0..3 {
        assert!(later.rpc("eth_blockNumber", json!([])).await.is_err());
        assert_eq!(later.gap(), Duration::from_millis(200));
    }
    Ok(())
}

/// Several requests can wait for the same limit to end. They used to go out all at once then,
/// which is what brings the next limit.
#[tokio::test]
async fn those_that_waited_for_the_same_limit_go_out_one_after_the_other() -> Result<()> {
    let came = Arc::new(Mutex::new(vec![]));
    // Until when the node refuses what it is asked, and says so.
    let (times, limited) = (came.clone(), Arc::new(AtomicBool::new(true)));
    let on = limited.clone();
    let mock = Mock::start_with_headers(move |_, _| {
        times.lock().unwrap().push(std::time::Instant::now());
        if on.swap(false, SeqCst) {
            return TOO_OFTEN;
        }
        let (code, body) = rpc(json!("0x80"));
        (code, body, "")
    })
    .await?;
    let http = ReadClients::local(mock.url.clone(), local_ws().await?.1)?;
    let (check, later) = (
        http.queued(queue::Place::First),
        http.queued(queue::Place::After),
    );
    let ask = |of: &ReadClients| {
        let of = of.clone();
        async move { of.rpc("eth_blockNumber", json!([])).await }
    };
    assert!(ask(&later).await.is_err());
    let started = std::time::Instant::now();
    let all = tokio::join!(ask(&later), ask(&later), ask(&later), ask(&check));
    for one in [all.0, all.1, all.2, all.3] {
        assert_eq!(one?, "0x80");
    }
    assert!(started.elapsed() < Duration::from_secs(4));
    let came = came.lock().unwrap();
    assert_eq!(came.len(), 5);
    for pair in came[1..].windows(2) {
        let apart = pair[1].duration_since(pair[0]);
        assert!(apart >= Duration::from_millis(150), "{apart:?}");
    }
    Ok(())
}

/// A limit that is told to one that has waited for the limit before widens the gap as well,
/// also if nobody asks again before it has ended.
#[tokio::test]
async fn a_limit_right_after_another_widens_the_gap_too() -> Result<()> {
    let came = Arc::new(Mutex::new(vec![]));
    let times = came.clone();
    let mock = Mock::start_with_headers(move |_, _| {
        let mut times = times.lock().unwrap();
        times.push(std::time::Instant::now());
        if times.len() <= 2 {
            return TOO_OFTEN;
        }
        let (code, body) = rpc(json!("0x80"));
        (code, body, "")
    })
    .await?;
    let http = ReadClients::local(mock.url.clone(), local_ws().await?.1)?;
    let later = http.queued(queue::Place::After);
    let ask = || later.rpc("eth_blockNumber", json!([]));
    assert!(ask().await.is_err());
    // This one waits for the first limit to end, and gets the second.
    assert!(ask().await.is_err());
    // The gap has just grown for the first, and does not grow twice at once.
    sleep(Duration::from_millis(2_100)).await;
    let (one, other) = tokio::join!(ask(), ask());
    assert_eq!((one?, other?), (json!("0x80"), json!("0x80")));
    let came = came.lock().unwrap();
    assert_eq!(came.len(), 4);
    let apart = came[3].duration_since(came[2]);
    assert!(apart >= Duration::from_millis(250), "{apart:?}");
    Ok(())
}

/// Who reads logs has read the last block of them before. Another node can take the lead in
/// between. One that is behind gives the logs that it has, and leaves out the rest without a
/// word: a fill would be missing from the record, or from the result of an order.
#[tokio::test]
async fn a_node_that_took_the_lead_shows_the_last_block_before_it_gives_logs() -> Result<()> {
    let (http, (modes, asked, _mocks)) = two_nodes(0, 8).await?;
    let take = |i: usize| std::mem::take(&mut *asked[i].lock().unwrap());
    let logs = |to: &str| json!([{"fromBlock":"0x70","toBlock":to}]);
    let header = json!(["0x7f", false]);
    assert!(http.rpc("eth_getBlockByNumber", header).await.is_ok());
    // The leader has shown it, and is asked for nothing twice.
    assert_eq!(http.rpc("eth_getLogs", logs("0x7f")).await?, json!([]));
    assert_eq!(
        take(0),
        ["eth_chainId", "eth_getBlockByNumber", "eth_getLogs"]
    );
    http.prefer(1, "test");
    assert_eq!(http.rpc("eth_getLogs", logs("0x7f")).await?, json!([]));
    assert_eq!(take(1), ["eth_chainId", "eth_getBlockByNumber"]);
    assert_eq!(take(0), ["eth_getBlockByNumber", "eth_getLogs"]);
    assert_eq!(http.leader(), 0);
    // What it has shown does not count for a block after that.
    assert_eq!(http.rpc("eth_getLogs", logs("0x80")).await?, json!([]));
    assert_eq!(take(0), ["eth_getBlockByNumber", "eth_getLogs"]);
    // Nor does it for one that has the lead and has fallen behind what others have shown.
    modes[0].store(8, SeqCst);
    modes[1].store(0, SeqCst);
    assert_eq!(http.rpc("eth_getLogs", logs("0x80")).await?, json!([]));
    assert_eq!(take(0), ["eth_getBlockByNumber"]);
    assert_eq!(take(1), ["eth_getBlockByNumber", "eth_getLogs"]);
    Ok(())
}

#[tokio::test]
async fn nodes_that_wait_out_a_rate_limit_are_waited_for_unless_it_is_long() -> Result<()> {
    let (http, (modes, asked, _mocks)) = two_nodes(5, 5).await?;
    let take = |i: usize| std::mem::take(&mut *asked[i].lock().unwrap());
    assert_eq!(http.limits_told(), 0);
    // Both answer that they are rate limited for a second.
    let e = format!(
        "{:#}",
        http.rpc("eth_blockNumber", json!([])).await.unwrap_err()
    );
    assert_eq!(e, "只读请求 HTTP 429（127.0.0.1）");
    assert_eq!(http.limits_told(), 2, "each node has said so once");
    // Both wait out their limit now. The request waits for the one free first, which
    // a single node always did, rather than fail at once and end a WebSocket session.
    modes[0].store(0, SeqCst);
    modes[1].store(0, SeqCst);
    take(0);
    take(1);
    let started = std::time::Instant::now();
    assert_eq!(http.rpc("eth_blockNumber", json!([])).await?, "0x80");
    let waited = started.elapsed();
    assert!(
        waited > Duration::from_millis(500) && waited < Duration::from_secs(3),
        "{waited:?}"
    );
    // The chain ID check that the limit cut short comes first.
    assert_eq!(take(0), ["eth_chainId", "eth_blockNumber"]);
    assert!(take(1).is_empty());
    // A limit of a minute is not waited for: the caller hears of it at once, retries
    // later, and the outage can be reported. Neither node is asked meanwhile.
    modes[0].store(7, SeqCst);
    modes[1].store(7, SeqCst);
    assert!(http.rpc("eth_blockNumber", json!([])).await.is_err());
    assert!(http.limits_told() >= 3, "a long limit is told as well");
    take(0);
    take(1);
    let started = std::time::Instant::now();
    let e = format!(
        "{:#}",
        http.rpc("eth_blockNumber", json!([])).await.unwrap_err()
    );
    assert!(started.elapsed() < Duration::from_secs(1));
    assert_eq!(e, "节点限流中，约 60 秒后可再请求（127.0.0.1）");
    assert!(take(0).is_empty() && take(1).is_empty());
    // A single node waits for a short limit too.
    let mode = Arc::new(AtomicU64::new(5));
    let one = node(mode.clone(), Arc::new(Mutex::new(vec![]))).await?;
    let http = ReadClients::local(one.url.clone(), local_ws().await?.1)?;
    let e = format!(
        "{:#}",
        http.rpc("eth_blockNumber", json!([])).await.unwrap_err()
    );
    assert_eq!(e, "只读请求 HTTP 429");
    mode.store(0, SeqCst);
    let started = std::time::Instant::now();
    assert_eq!(http.rpc("eth_blockNumber", json!([])).await?, "0x80");
    assert!(started.elapsed() > Duration::from_millis(500));
    // A node is left alone for as long as it asks, up to an hour.
    mode.store(9, SeqCst);
    assert!(http.rpc("eth_blockNumber", json!([])).await.is_err());
    let e = http.rpc("eth_blockNumber", json!([])).await.unwrap_err();
    let e = format!("{e:#}");
    assert_eq!(e, "节点限流中，约 3600 秒后可再请求");
    Ok(())
}

/// The fill of a tracked wallet as the chain side counts it, and the row the venue lists
/// for it.
fn both_sides(m: &Market, wallet: &str, n: u64) -> (crate::protocol::Fill, Value) {
    let (tx, order) = (keccak(format!("tx{n}")), keccak(format!("o{n}")));
    let fill = crate::protocol::Fill {
        id: format!("56:{tx}:1"),
        tx: tx.clone(),
        hash: order.clone(),
        wallet: wallet.to_owned(),
        block: 11,
        index: 1,
        time: now() - 40_000,
        market: m.id.clone(),
        side: crate::protocol::Side::Buy,
        dir: Direction::U,
        taker: true,
        qty: amount("100"),
        cash: amount("57"),
        fee: ZERO,
        fee_in_cash: false,
    };
    let row = json!({"marketId":77,"id":n,"executedAt":fill.time,"transactionHash":tx,
        "taker":{"signer":wallet,"quoteType":"Bid","outcome":"Up","amount":fill.qty.0.to_string(),"hash":order,"price":"0.57","fee":"0"},"makers":[]});
    (fill, row)
}
/// Has `address` wait to be checked as an account that may belong to the first one watched.
fn waits_for_a_check(c: &rusqlite::Connection, w: &Watchlist, address: &str) -> Result<()> {
    let head = Head {
        height: 100,
        hash: keccak("100"),
        time: now(),
    };
    db::put(c, "head", &head)?;
    let mut graph = Graph::load(c, w)?;
    let entry = crate::monitor::Candidate {
        path: vec![crate::protocol::Transfer {
            token: crate::config::USDT.into(),
            from: w.accounts[0].address.clone(),
            to: address.to_owned(),
            amount: amount("2500"),
            block: 99,
            index: 0,
            tx: keccak("paid"),
            time: now(),
        }],
        next_ms: 0,
        attempts: 0,
        reason: "直接资金关联".into(),
    };
    graph.candidates.insert(address.to_owned(), entry);
    graph.save(c)
}
/// Waits for the loops under test, for 10 seconds at most.
async fn becomes(what: impl Fn() -> Result<bool>) -> Result<()> {
    timeout(Duration::from_secs(10), async {
        while !what()? {
            sleep(Duration::from_millis(5)).await;
        }
        Ok(())
    })
    .await
    .context("it never happened")?
}

/// Predict counts the requests of each minute and says when the next one begins, in the
/// headers of dev.predict.fun/resources/rate-limits. The bot used to wait for that inside
/// the request, for up to an hour if the header said so, and nobody heard of it.
#[tokio::test]
async fn a_predict_limit_is_waited_out_unless_it_is_long() -> Result<()> {
    let mode = Arc::new(AtomicU64::new(0));
    let asked = Arc::new(AtomicU64::new(0));
    let (says, count) = (mode.clone(), asked.clone());
    let mock = Mock::start_with_headers(move |_, _| {
        count.fetch_add(1, SeqCst);
        let refused = json!({"success":false,"code":429,"error":"too_many_requests"});
        let answer = json!({"success":true,"data":[]});
        match says.load(SeqCst) {
            0 => (200, answer, ""),
            1 => (
                200,
                answer,
                "RateLimit-Limit: 240\r\nRateLimit-Remaining: 0\r\nRateLimit-Reset: 1\r\n",
            ),
            2 => (
                429,
                refused,
                "RateLimit-Limit: 240\r\nRateLimit-Remaining: 0\r\nRateLimit-Reset: 40\r\n",
            ),
            3 => (429, refused, "RateLimit-Reset: 3600\r\n"),
            _ => (429, refused, "Retry-After: 3600\r\n"),
        }
    })
    .await?;
    let http = ReadClients::local(mock.url.clone(), local_ws().await?.1)?;
    let ask = || http.get("series", &[]);
    // The last request of this minute goes through. The next one waits for the next minute.
    mode.store(1, SeqCst);
    assert!(ask().await?.is_some());
    mode.store(0, SeqCst);
    let started = std::time::Instant::now();
    assert!(ask().await?.is_some());
    let waited = started.elapsed();
    assert!(
        waited > Duration::from_millis(900) && waited < Duration::from_secs(5),
        "{waited:?}"
    );
    // 40 seconds are not waited for. The request that ran into the limit says so, and so
    // does every one after it, without asking.
    mode.store(2, SeqCst);
    let t = now();
    let e = ask().await.unwrap_err();
    let until = Limited::until(&e).context("not a limit")?;
    assert!((t + 40_000..=now() + 40_000).contains(&until), "{until}");
    let clock = crate::units::clock_seconds(until);
    assert_eq!(
        format!("{e:#}"),
        format!("Predict 接口限流中，{clock} 后再请求")
    );
    mode.store(0, SeqCst);
    asked.store(0, SeqCst);
    let started = std::time::Instant::now();
    assert_eq!(Limited::until(&ask().await.unwrap_err()), Some(until));
    let probe = http.api_round_trip().await.unwrap_err();
    assert_eq!(Limited::until(&probe), Some(until));
    assert!(started.elapsed() < Duration::from_secs(1));
    assert_eq!(asked.load(SeqCst), 0);
    // Whatever the header says, the API is asked again after a minute.
    for far in [3, 4] {
        http.pause_api(0);
        mode.store(far, SeqCst);
        let t = now();
        let until = Limited::until(&ask().await.unwrap_err()).context("not a limit")?;
        assert!((t + 60_000..=now() + 60_000).contains(&until), "{until}");
    }
    // Any other refusal is a failure of that request alone.
    http.pause_api(0);
    let nothing = ReadClients::local("http://127.0.0.1:1/".parse()?, local_ws().await?.1)?;
    let e = nothing.get("series", &[]).await.unwrap_err();
    assert_eq!(Limited::until(&e), None);
    Ok(())
}

/// A limit stops every loop that asks the Predict API. It is told as one outage with one
/// reason: the sources those loops report have not failed, and the terms read before keep
/// the few seconds they are good for. When it ends the loops go on by themselves. A bot
/// that starts during one knows no round yet, so a trade from before the restart waits to
/// be compared until its list has been read.
#[tokio::test]
async fn a_predict_limit_is_one_outage_of_its_own() -> Result<()> {
    let (mut cfg, w) = settings()?;
    (cfg.rest_ms, cfg.refresh_ms, cfg.review_ms) = (30, 30, 30);
    let grace = cfg.health_alert_ms;
    let start = now() - now() % 300_000;
    let mut known = market()?;
    (known.start, known.end) = (start, start + 300_000);
    let (before, listed) = both_sides(&known, &w.accounts[0].address, 1);
    let limited = Arc::new(AtomicBool::new(true));
    let asked = Arc::new(AtomicU64::new(0));
    let lists = Arc::new(AtomicU64::new(0));
    let (on, count, read) = (limited.clone(), asked.clone(), lists.clone());
    let mock = Mock::start_with_headers(move |line, body| {
        if body["method"] == "eth_getCode" {
            return (200, json!({"jsonrpc":"2.0","id":1,"result":"0x"}), "");
        }
        count.fetch_add(1, SeqCst);
        if on.load(SeqCst) {
            let refused = json!({"success":false,"code":429});
            return (
                429,
                refused,
                "RateLimit-Remaining: 0\r\nRateLimit-Reset: 40\r\n",
            );
        }
        let path = line.split_whitespace().nth(1).unwrap_or_default();
        let details = |n: u64| round(start + (n as i64 - 77) * 300_000, n)["markets"][0].clone();
        let data = match path {
            "/v1/series?marketVariant=CRYPTO_UP_DOWN" => {
                read.fetch_add(1, SeqCst);
                series_list()["data"].clone()
            }
            "/v1/series/btc-updown-5m/rounds?first=4" => {
                json!([round(start, 77), round(start + 300_000, 78)])
            }
            "/v1/markets/77" => details(77),
            "/v1/markets/78" => details(78),
            p if p.ends_with("/orderbook") => {
                json!({"updateTimestampMs":now(),"bids":[["0.44",1]],"asks":[["0.48",1]]})
            }
            p if p.contains("/orders/matches?marketId=77&") => json!([listed]),
            p if p.contains("/orders/matches?") => json!([]),
            _ => return (404, Value::Null, ""),
        };
        (200, json!({"success":true,"data":data}), "")
    })
    .await?;
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("state");
    let net = Network::new(
        &path,
        cfg,
        w,
        ReadClients::local(mock.url.clone(), local_ws().await?.1)?,
        vec![],
    )?;
    let c = db::open(&path)?;
    crate::matches::chain(&c, &before, now() - 1)?;
    // An address that waits to be checked with the API.
    waits_for_a_check(&c, &net.watch, &format!("0x{:040x}", 0xc0de))?;
    let health = |source: &str| db::get::<bool>(&c, &format!("health:{source}"));
    let quota = "Predict 接口额度";
    let others = ["市场发现", "市场参数", "成交对账", "按地址补账", "账号复核"];
    let loops = net.clone();
    let task = tokio::spawn(async move {
        tokio::try_join!(
            loops.market_loop(),
            loops.matches_loop(),
            loops.signer_loop(),
            loops.review_loop()
        )
    });
    becomes(|| Ok(health(quota)? == Some(false))).await?;
    sleep(Duration::from_millis(200)).await;
    for source in ["市场发现", "市场参数", "按地址补账", "账号复核"] {
        assert_eq!(health(source)?, None, "{source}");
    }
    assert!(!db::flag(&c, "lock:77")?);
    net.http.pause_api(0);
    limited.store(false, SeqCst);
    becomes(|| {
        let up = |source: &&str| Ok::<_, anyhow::Error>(health(source)? == Some(true));
        Ok(up(&quota)?
            && others
                .iter()
                .map(up)
                .collect::<Result<Vec<_>>>()?
                .iter()
                .all(|x| *x))
    })
    .await?;
    let same = "SELECT chain_qty=rest_qty FROM totals WHERE market='77'";
    becomes(|| Ok(c.query_row(same, [], |r| r.get(0))?)).await?;
    assert!(!db::flag(&c, "lock:77")?);
    // Later it runs into a limit in the middle of its work.
    let good = |c: &Cache| c.markets["77"].valid_until;
    limited.store(true, SeqCst);
    becomes(|| Ok(health(quota)? == Some(false))).await?;
    let (until, refused) = (good(&*net.cache.read().await), asked.load(SeqCst));
    assert!(until > 0);
    sleep(Duration::from_millis(300)).await;
    assert_eq!(good(&*net.cache.read().await), until);
    for source in others {
        assert_eq!(health(source)?, Some(true), "{source}");
    }
    // Requests on their way when the first one was refused are refused as well. After that
    // none goes out.
    assert!(asked.load(SeqCst) - refused <= 4);
    let why = db::get::<String>(&c, &format!("why:{quota}"))?.context("no reason")?;
    assert!(
        why.starts_with("请求过多被限流，") && why.ends_with(" 后再请求，期间不会下单"),
        "{why}"
    );
    assert_eq!(overdue_outages(&c, grace, now() + grace)?, 1);
    // Both limits so far, one message.
    let told = source_alerts(&c)?;
    assert_eq!(told.len(), 1, "{told:?}");
    assert!(
        told[0].starts_with(&format!("{quota} 反复中断：")) && told[0].contains(&why),
        "{told:?}"
    );
    net.http.pause_api(0);
    limited.store(false, SeqCst);
    becomes(|| Ok(health(quota)? == Some(true))).await?;
    becomes(|| Ok(asked.load(SeqCst) > refused + 20)).await?;
    for source in others {
        assert_eq!(health(source)?, Some(true), "{source}");
    }
    // The series list was read once and kept: a limit says nothing about it.
    assert_eq!(lists.load(SeqCst), 1);
    task.abort();
    Ok(())
}

/// A trade is compared with the venue's list 30 seconds after the chain showed it. While
/// the list cannot be read it only looks as if it were missing there: the market stays
/// open. The list is read once the limit ends, even if the round is long over by then.
#[tokio::test]
async fn a_trade_list_that_was_not_read_freezes_no_market() -> Result<()> {
    let (mut cfg, w) = settings()?;
    cfg.rest_ms = 20;
    let m = market()?;
    let trader = w.accounts[0].address.clone();
    let (listed, row) = both_sides(&m, &trader, 1);
    let (missing, _) = both_sides(&m, &trader, 2);
    let mock = Mock::start(move |path, _| {
        assert!(path.contains("marketId=77"), "{path}");
        (200, json!({"data":[row]}))
    })
    .await?;
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("state");
    let net = Network::new(
        &path,
        cfg,
        w,
        ReadClients::local(mock.url.clone(), local_ws().await?.1)?,
        vec![m],
    )?;
    let c = db::open(&path)?;
    let health = || db::get::<bool>(&c, "health:成交对账");
    net.http.pause_api(now() + 60_000);
    crate::matches::chain(&c, &listed, now() - 1)?;
    let loops = net.clone();
    let task = tokio::spawn(async move { loops.matches_loop().await });
    sleep(Duration::from_millis(200)).await;
    assert!(!db::flag(&c, "lock:77")? && health()?.is_none());
    // The round ends meanwhile and drops out of the ones the loop looks at.
    net.cache.write().await.markets.clear();
    sleep(Duration::from_millis(100)).await;
    net.http.pause_api(0);
    becomes(|| Ok(health()? == Some(true))).await?;
    let checked = || -> Result<Vec<(String, String, i64)>> {
        let mut q = c.prepare("SELECT chain_qty,rest_qty,checked FROM totals ORDER BY rowid")?;
        let rows = q.query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    };
    let both = amount("100").0.to_string();
    becomes(|| Ok(checked()?.len() == 1)).await?;
    assert_eq!(checked()?[0].1, both, "the list was read after the limit");
    assert!(!db::flag(&c, "lock:77")?);
    // A trade that a list does not have although it was read still freezes its market.
    crate::matches::chain(&c, &missing, now() - 1)?;
    becomes(|| db::flag(&c, "lock:77")).await?;
    task.abort();
    Ok(())
}

/// A wallet that could not be looked up because of a limit has not failed. Three failures
/// in a row are told, several wallets failing at once too, and a name that failed is left
/// alone for a quarter of an hour.
#[tokio::test]
async fn a_predict_limit_is_no_failure_of_a_wallet() -> Result<()> {
    let (cfg, mut w) = settings()?;
    w.accounts[0].name = String::new();
    let wallet = w.accounts[0].address.clone();
    // Which of the two lists of a wallet is refused.
    let refused = Arc::new(AtomicU64::new(0));
    let which = refused.clone();
    let mock = Mock::start_with_headers(move |line, _| {
        let answer = json!({"success":false,"code":429});
        match which.load(SeqCst) {
            1 if line.contains("/v1/orders/") => return (429, answer, "RateLimit-Reset: 1\r\n"),
            2 if line.contains("/v2/orders/") => return (429, answer, "RateLimit-Reset: 40\r\n"),
            _ => {}
        }
        if line.contains("/account/") {
            return (404, Value::Null, "");
        }
        (200, json!({"data":[]}), "")
    })
    .await?;
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("state");
    let net = Network::new(
        &path,
        cfg,
        w,
        ReadClients::local(mock.url.clone(), local_ws().await?.1)?,
        vec![],
    )?;
    let c = db::open(&path)?;
    let noted = || -> Result<i64> {
        let sql =
            "SELECT count(*) FROM kv WHERE key LIKE 'activity_status:%' OR key LIKE 'name_failed:%'
            OR key LIKE 'name_checked:%' OR key LIKE 'predict_checked:%' OR key LIKE 'tier:%'";
        Ok(c.query_row(sql, [], |r| r.get(0))?)
    };
    let before = noted()?;
    // A limit so short that the second list could be read after the first was refused.
    refused.store(1, SeqCst);
    let e = net.scan(None, Some(&wallet)).await.unwrap_err();
    assert!(Limited::until(&e).is_some(), "{e:#}");
    net.http.pause_api(0);
    // The limit begins in the middle of the wallet's scan, then before it.
    refused.store(2, SeqCst);
    for _ in 0..2 {
        let e = net.scan(None, Some(&wallet)).await.unwrap_err();
        assert!(Limited::until(&e).is_some(), "{e:#}");
    }
    net.probe_predict_account(&wallet).await?;
    net.review_once().await?;
    assert_eq!(noted()?, before);
    // Afterwards the same calls do leave their marks.
    net.http.pause_api(0);
    refused.store(0, SeqCst);
    net.scan(None, Some(&wallet)).await?;
    net.probe_predict_account(&wallet).await?;
    net.review_once().await?;
    assert!(noted()? > before);
    let key = format!("activity_status:{wallet}");
    let status = db::get::<crate::follow::WalletActivityStatus>(&c, &key)?.context("no status")?;
    assert_eq!(status.consecutive_failures, 0);
    Ok(())
}

/// A long list goes on where the limit stopped it. From its start again it could use up
/// the requests of every minute without ever reaching its end.
#[tokio::test]
async fn a_limit_in_the_middle_of_a_list_does_not_start_it_again() -> Result<()> {
    let (cfg, w) = settings()?;
    let m = market()?;
    let trader = w.accounts[0].address.clone();
    let ((_, first), (_, second)) = (both_sides(&m, &trader, 1), both_sides(&m, &trader, 2));
    let asked = Arc::new(Mutex::new(Vec::<bool>::new()));
    let log = asked.clone();
    let mock = Mock::start_with_headers(move |path, _| {
        let next = path.contains("after=next");
        let mut log = log.lock().unwrap();
        log.push(next);
        if !next {
            return (200, json!({"cursor":"next","data":[first]}), "");
        }
        if log.len() == 2 {
            let refused = json!({"success":false,"code":429});
            return (
                429,
                refused,
                "RateLimit-Remaining: 0\r\nRateLimit-Reset: 1\r\n",
            );
        }
        (200, json!({"data":[second]}), "")
    })
    .await?;
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("state");
    let net = Network::new(
        &path,
        cfg,
        w,
        ReadClients::local(mock.url.clone(), local_ws().await?.1)?,
        vec![m.clone()],
    )?;
    net.scan(Some(&m), None).await?;
    assert_eq!(*asked.lock().unwrap(), [false, true, true]);
    let c = db::open(&path)?;
    let rows: i64 = c.query_row("SELECT count(*) FROM totals", [], |r| r.get(0))?;
    assert_eq!(rows, 2);
    assert!(db::get::<i64>(&c, "cursor:marketId:77")?.is_some());
    Ok(())
}

#[tokio::test]
async fn a_rate_limit_from_the_chain_check_hands_the_request_on() -> Result<()> {
    let (http, (_, asked, _mocks)) = two_nodes(6, 0).await?;
    let started = std::time::Instant::now();
    assert_eq!(http.rpc("eth_blockNumber", json!([])).await?, "0x80");
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "the request did not wait 5 s for the node that asked"
    );
    assert_eq!(*asked[0].lock().unwrap(), ["eth_chainId"]);
    assert_eq!(
        *asked[1].lock().unwrap(),
        ["eth_chainId", "eth_blockNumber"]
    );
    Ok(())
}

#[tokio::test]
async fn a_node_behind_the_range_never_gives_the_logs() -> Result<()> {
    let (http, (modes, asked, _mocks)) = two_nodes(2, 8).await?;
    let take = |i: usize| std::mem::take(&mut *asked[i].lock().unwrap());
    let logs = json!([{"fromBlock":"0x70","toBlock":"0x7d"}]);
    // The second node would answer with the logs up to its head, as if that were all.
    // It is asked for the last block of the range first, and has not seen it.
    let e = format!(
        "{:#}",
        http.rpc("eth_getLogs", logs.clone()).await.unwrap_err()
    );
    assert_eq!(e, "只读请求 HTTP 500（127.0.0.1）");
    assert_eq!(take(1), ["eth_chainId", "eth_getBlockByNumber"]);
    // Once it has the block, its logs are used and it leads.
    modes[1].store(0, SeqCst);
    assert_eq!(http.rpc("eth_getLogs", logs.clone()).await?, json!([]));
    assert_eq!(take(1), ["eth_getBlockByNumber", "eth_getLogs"]);
    // The leader answered the latest height, so it is not asked first.
    take(0);
    assert_eq!(http.rpc("eth_getLogs", logs).await?, json!([]));
    assert_eq!(take(1), ["eth_getLogs"]);
    assert!(take(0).is_empty());
    Ok(())
}

#[tokio::test]
async fn a_node_on_another_chain_is_never_used() -> Result<()> {
    let modes = [Arc::new(AtomicU64::new(4)), Arc::new(AtomicU64::new(0))];
    let asked = [Arc::new(Mutex::new(vec![])), Arc::new(Mutex::new(vec![]))];
    let a = node(modes[0].clone(), asked[0].clone()).await?;
    let b = node(modes[1].clone(), asked[1].clone()).await?;
    let http = ReadClients::local_nodes(
        vec![a.url.clone(), b.url.clone()],
        vec![local_ws().await?.1],
    )?;
    let header = http
        .rpc("eth_getBlockByNumber", json!(["0x7f", false]))
        .await?;
    assert_eq!(header["number"], "0x7f");
    assert_eq!(
        *asked[0].lock().unwrap(),
        ["eth_chainId"],
        "its data is never asked for"
    );
    // Once found out, it is not even asked again.
    modes[1].store(2, SeqCst);
    let e = format!(
        "{:#}",
        http.rpc("eth_blockNumber", json!([])).await.unwrap_err()
    );
    assert!(e.starts_with("只读请求 HTTP 500"), "{e}");
    assert_eq!(asked[0].lock().unwrap().len(), 1);
    // The startup check fails over to a mainnet node too.
    modes[1].store(0, SeqCst);
    http.check_chain().await?;
    Ok(())
}

#[test]
fn node_lists_are_parsed_in_order_and_errors_never_show_an_address() -> Result<()> {
    use super::http::parse_endpoints;
    let urls = parse_endpoints(
        "BSC_RPC",
        "https",
        " https://a.example/key-one , https://b.example/key-two,",
    )?;
    assert_eq!(
        urls.iter().map(|u| u.as_str()).collect::<Vec<_>>(),
        ["https://a.example/key-one", "https://b.example/key-two"]
    );
    // A Chinese input method types a full-width comma. It separates nodes just the same.
    let urls = parse_endpoints("BSC_WSS", "wss", "wss://a.example/ws，wss://b.example/ws/")?;
    assert_eq!(
        urls.iter().map(|u| u.as_str()).collect::<Vec<_>>(),
        ["wss://a.example/ws", "wss://b.example/ws/"]
    );
    for (text, error) in [
        ("", "须填 1 至 4 个地址"),
        (" , ", "须填 1 至 4 个地址"),
        (
            "https://a.example/key-one,https://a.example/key-one",
            "有重复的地址",
        ),
        (
            "https://a.example/key-one,http://b.example/key-two",
            "须使用 https",
        ),
        (
            "https://a.example/key-one,not a url key-two",
            "第 2 个地址无效",
        ),
        ("https://user:key-two@b.example/", "不能含 URL 用户名"),
        (
            "https://a.example/key-1,https://b.example/key-2,https://c.example/key-3,https://d.example/key-4,https://e.example/key-5",
            "须填 1 至 4 个地址",
        ),
    ] {
        let e = format!(
            "{:#}",
            parse_endpoints("BSC_RPC", "https", text).unwrap_err()
        );
        assert!(e.contains(error), "{text}: {e}");
        assert!(!e.contains("key-") && !e.contains(".example"), "{e}");
    }
    assert_eq!(
        parse_endpoints("BSC_WSS", "wss", "wss://a.example/ws")?.len(),
        1
    );
    // The nodes of the watch go by the same rules, and its errors name the setting.
    let watch = |text: &str| parse_endpoints(super::http::AHEAD_WSS, "wss", text);
    assert_eq!(watch("wss://a.example/ws，wss://b.example/")?.len(), 2);
    let five = (1..=5).map(|n| format!("wss://{n}.example/key-{n}"));
    let five = five.collect::<Vec<_>>().join(",");
    for (text, error) in [
        ("ws://a.example/key-one", "AHEAD_WSS 须使用 wss"),
        (&*five, "AHEAD_WSS 须填 1 至 4 个地址"),
    ] {
        let e = format!("{:#}", watch(text).unwrap_err());
        assert!(e.contains(error) && !e.contains("key-"), "{e}");
    }
    Ok(())
}

#[tokio::test]
async fn a_failed_websocket_session_hands_over_to_the_next_node() -> Result<()> {
    let (cfg, w) = settings()?;
    // Nothing listens on the first node's port any more.
    let closed = TcpListener::bind(("127.0.0.1", 0)).await?;
    let dead = Url::parse(&format!("ws://{}/ws", closed.local_addr()?))?;
    drop(closed);
    let (listener, live) = local_ws().await?;
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("state");
    let net = Arc::new(Network::new(
        &path,
        cfg,
        w,
        ReadClients::local_nodes(vec!["http://127.0.0.1/".parse()?], vec![dead, live])?,
        vec![],
    )?);
    let running = net.clone();
    let task = tokio::spawn(async move { running.chain_loop().await });
    let accepted = timeout(Duration::from_secs(5), listener.accept()).await;
    task.abort();
    accepted??;
    let conn = db::open(&path)?;
    assert_eq!(db::get::<bool>(&conn, "health:BSC WS")?, Some(false));
    let why = db::get::<String>(&conn, "why:BSC WS")?.unwrap();
    assert!(why.ends_with("（127.0.0.1）"), "{why}");
    Ok(())
}

#[test]
fn only_a_websocket_node_that_failed_before_settling_is_left() {
    use super::chain::next_ws_node;
    assert_eq!(next_ws_node(0, 2, true, false), 1);
    assert_eq!(next_ws_node(1, 2, true, false), 0);
    assert_eq!(next_ws_node(2, 3, true, false), 0);
    // A session that worked for a while and dropped starts again where it was.
    assert_eq!(next_ws_node(1, 2, true, true), 1);
    // So does one that an HTTPS or processing error ended.
    assert_eq!(next_ws_node(0, 2, false, false), 0);
    assert_eq!(next_ws_node(0, 1, true, false), 0);
}

/// Answers the chain ID and every subscription. Once the client is quiet, sends `push`
/// if there is one. Returns when the client goes away.
async fn serve_subscriptions(listener: &TcpListener, mut push: Option<Value>) -> Result<()> {
    let mut s = upgrade(listener, false).await?;
    loop {
        let frame = match timeout(Duration::from_millis(300), s.next_frame()).await {
            Ok(Ok(frame)) => frame,
            Ok(Err(_)) => return Ok(()),
            Err(_) => {
                if let Some(message) = push.take() {
                    s.send(Frame::text(message.to_string())).await?;
                }
                continue;
            }
        };
        let req: Value = serde_json::from_slice(frame.payload())?;
        let result = match req["method"].as_str() {
            Some("eth_chainId") => json!("0x38"),
            _ => json!(format!("sub{}", req["id"])),
        };
        s.send(Frame::text(
            json!({"id":req["id"],"result":result}).to_string(),
        ))
        .await?;
    }
}

#[tokio::test]
async fn an_https_error_in_a_session_keeps_the_websocket_node() -> Result<()> {
    let (cfg, w) = settings()?;
    let (first, first_url) = local_ws().await?;
    let (second, second_url) = local_ws().await?;
    let rpc = Mock::start(|_, _| (500, json!({}))).await?;
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("state");
    let net = Arc::new(Network::new(
        &path,
        cfg,
        w,
        ReadClients::local_nodes(vec![rpc.url.clone()], vec![first_url, second_url])?,
        vec![],
    )?);
    let running = net.clone();
    let task = tokio::spawn(async move { running.chain_loop().await });
    // The session subscribes, then cannot read the height over HTTPS. It is the HTTPS
    // node that failed, so the same WebSocket node is used again.
    let served = timeout(Duration::from_secs(5), async {
        serve_subscriptions(&first, None).await?;
        serve_subscriptions(&first, None).await
    })
    .await;
    let second_asked = timeout(Duration::from_millis(300), second.accept()).await;
    task.abort();
    served??;
    assert!(second_asked.is_err(), "the second node was never asked");
    let conn = db::open(&path)?;
    assert_eq!(db::get::<bool>(&conn, "health:BSC WS")?, Some(false));
    let why = db::get::<String>(&conn, "why:BSC WS")?.unwrap();
    assert_eq!(why, "只读请求 HTTP 500", "names no WebSocket node");
    Ok(())
}

#[tokio::test]
async fn a_websocket_node_that_drops_its_subscription_at_once_is_left() -> Result<()> {
    let (cfg, w) = settings()?;
    let (first, first_url) = local_ws().await?;
    let (second, second_url) = local_ws().await?;
    let rpc = Mock::start(|_, v| match v["method"].as_str() {
        Some("eth_blockNumber") => rpc(json!("0x10")),
        _ => (500, json!({})),
    })
    .await?;
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("state");
    let net = Arc::new(Network::new(
        &path,
        cfg,
        w,
        ReadClients::local_nodes(vec![rpc.url.clone()], vec![first_url, second_url])?,
        vec![],
    )?);
    let running = net.clone();
    let task = tokio::spawn(async move { running.chain_loop().await });
    // PublicNode pushes an empty result when it drops a subscription. The node failed
    // itself, seconds after connecting, so the next node is used.
    let dropped = json!({"jsonrpc":"2.0","method":"eth_subscription","params":{"subscription":"sub2","result":null}});
    let served = timeout(
        Duration::from_secs(5),
        serve_subscriptions(&first, Some(dropped)),
    )
    .await;
    let second_asked = timeout(Duration::from_secs(5), second.accept()).await;
    task.abort();
    served??;
    second_asked??;
    let conn = db::open(&path)?;
    let why = db::get::<String>(&conn, "why:BSC WS")?.unwrap();
    assert_eq!(why, "订阅推送的日志无效（127.0.0.1）");
    Ok(())
}

#[test]
fn short_outage_counts_start_again_each_day_and_durations_read_well() -> Result<()> {
    let c = db::memory()?;
    let day = 20_803 * 86_400_000 - 8 * 3_600_000;
    assert_eq!(brief_outage(&c, "BSC WS", day, 1)?, 1);
    assert_eq!(brief_outage(&c, "BSC WS", day + 86_399_999, 3)?, 4);
    assert_eq!(brief_outage(&c, "BSC RPC", day, 1)?, 1);
    assert_eq!(brief_outage(&c, "BSC WS", day + 86_400_000, 1)?, 1);
    assert_eq!(lasted(-5), "0.0 秒");
    assert_eq!(lasted(1_234), "1.2 秒");
    assert_eq!(lasted(30_000), "30 秒");
    assert_eq!(lasted(125_000), "2 分 5 秒");
    Ok(())
}

#[test]
fn nested_market_fee_and_wei_price_reject_contradictory_legs() -> Result<()> {
    use crate::{config::QuantityUnit, matches::legs};
    let (_, w) = settings()?;
    let m = market()?;
    let id = m
        .tokens
        .iter()
        .find(|(_, d)| **d == Direction::U)
        .unwrap()
        .0;
    let mut row = json!({"market":{"id":77},"taker":{"signer":w.accounts[0].address,
      "price":"550000000000000000","amount":"1234567890123456789","quoteType":"Bid","hash":keccak("target"),
      "outcome":{"name":"Up","onChainId":id,"indexSet":1},
      "fee":{"type":"SHARES","amount":"12345"}},"makers":[]});
    let parse = |v: &Value| legs(&m, v, &w.signals(), QuantityUnit::Wei);
    let rows = parse(&row)?;
    assert_eq!(rows[0].fee, "12345");
    assert_eq!(rows[0].fee_type.as_deref(), Some("SHARES"));
    assert_eq!(rows[0].price, amount("0.55"));
    assert_eq!(rows[0].qty, amount("1.234567890123456789"));
    row["taker"]["outcome"]["name"] = json!("Down");
    assert!(parse(&row).is_err());
    row["taker"]["outcome"]["name"] = json!("Up");
    row["market"]["id"] = json!(777);
    assert!(parse(&row).is_err());
    row["market"]["id"] = json!(77);
    row["taker"]["fee"]["type"] = json!("UNKNOWN");
    assert!(parse(&row).is_err());
    row["taker"]["fee"]["type"] = json!("COLLATERAL");
    row["taker"].as_object_mut().unwrap().remove("hash");
    assert!(parse(&row).is_err());
    Ok(())
}

#[tokio::test]
async fn latency_test_times_each_block_alone_and_saves_hosts_only() -> Result<()> {
    let (cfg, _) = settings()?;
    let base = now();
    // Over HTTPS, block 100 is served at once, 101 after one empty answer, 102 under
    // another hash than its log names, 103 never and 105 at once. The node pushes the
    // header of 100 before its first log, those of 101 and 102 just after, and none
    // for 103 and 105. So the bot takes 100 and 101 from the push and 105 from HTTPS,
    // stops at 102 and would have dropped its session at 103.
    let time = move |n: u64| base - 1000 + (n as i64 - 100) * 100;
    let asked = Arc::new(AtomicU64::new(0));
    let lag = asked.clone();
    let mock = Mock::start(move |line, v| {
        if line.starts_with("GET ") {
            assert!(line.contains("/v1/markets?first=1 "), "{line}");
            return (200, json!({"success":true,"data":[]}));
        }
        match v["method"].as_str().unwrap() {
            "eth_chainId" => rpc(json!("0x38")),
            "eth_getBlockByNumber" => {
                let n = hex_height(v["params"][0].as_str().unwrap()).unwrap();
                match n {
                    101 if lag.fetch_add(1, SeqCst) == 0 => rpc(Value::Null),
                    103 => rpc(Value::Null),
                    _ => rpc(block(n, time(n))),
                }
            }
            other => panic!("unexpected {other}"),
        }
    })
    .await?;
    let (listener, ws) = local_ws().await?;
    // A node URL can carry an access key. Only host names may reach the ledger.
    let rpc_url = mock.url.join("secret-path-key/")?;
    let mut ws_url = ws.clone();
    ws_url.set_query(Some("apikey=secret-query-key"));
    let http = ReadClients::local(rpc_url, ws_url)?;
    let fill = |n: u64, index: u64, hash: String| {
        json!({"blockNumber":format!("0x{n:x}"),"logIndex":format!("0x{index:x}"),"address":EXCHANGES[0],
            "blockHash":hash,"transactionHash":keccak(format!("t{n}-{index}")),"topics":[*FILLED],"data":"0x"})
    };
    let mut removed = fill(104, 1, keccak("104"));
    removed["removed"] = json!(true);
    // With a pause before each push, in milliseconds. The client catches up before the
    // log of 101, so that it reads each push as it comes. The header of 101 follows its
    // log, well before the HTTPS node's second answer at 20 ms.
    let pushes = [
        ("heads", block(100, time(100)), 0),
        ("sub", fill(100, 1, keccak("100")), 0),
        ("sub", fill(100, 2, keccak("100")), 0),
        ("other", fill(100, 3, keccak("100")), 0),
        ("sub", fill(101, 1, keccak("101")), 100),
        ("heads", block(101, time(101)), 5),
        ("sub", fill(102, 1, keccak("not 102")), 0),
        ("heads", block(102, time(102)), 0),
        ("sub", fill(103, 1, keccak("103")), 0),
        ("sub", fill(103, 2, keccak("103")), 0),
        ("sub", removed, 0),
        ("sub", fill(105, 1, keccak("105")), 0),
    ];
    let server = tokio::spawn(async move {
        let mut s = upgrade(&listener, false).await?;
        for (id, result) in [(1, json!("0x38")), (2, json!("sub")), (3, json!("heads"))] {
            let req: Value = serde_json::from_slice(s.next_frame().await?.payload())?;
            assert_eq!(req["id"], id);
            if id == 2 {
                assert_eq!(req["params"][1]["topics"], json!([*FILLED]));
            }
            if id == 3 {
                assert_eq!(req["params"], json!(["newHeads"]));
            }
            s.send(Frame::text(json!({"id":id,"result":result}).to_string()))
                .await?;
        }
        for (sub, row, pause) in pushes {
            sleep(Duration::from_millis(pause)).await;
            let note =
                json!({"method":"eth_subscription","params":{"subscription":sub,"result":row}});
            s.send(Frame::text(note.to_string())).await?;
        }
        // Stay open past the end of the test. The client leaves when its time is up.
        sleep(Duration::from_secs(5)).await;
        Ok::<_, anyhow::Error>(())
    });
    let tmp = tempfile::tempdir()?;
    let mut c = db::open(tmp.path().join("ledger.sqlite"))?;
    // Two realtime decisions count. A history decision does not.
    for (id, history, us) in [("a", false, 40), ("b", false, 40), ("c", true, 999_999)] {
        c.execute(
            "INSERT INTO decisions VALUES(?,'77','w','BUY','UP',0,0,0,?,'BUY',?,10,NULL,NULL)",
            rusqlite::params![id, history, us],
        )?;
    }
    let report = latency::run(&mut c, tmp.path(), &cfg, &http, 2).await?;
    server.abort();
    let k = &report["counts"];
    assert_eq!(k["logs"], 8, "{report:#}");
    assert_eq!(k["blocks"], 3);
    assert_eq!(
        (
            &k["header_pushed_first"],
            &k["header_pushed_after"],
            &k["header_https_first"]
        ),
        (&json!(1), &json!(1), &json!(1))
    );
    assert_eq!(k["heads"], 3);
    assert_eq!(k["header_misses"], 1);
    assert_eq!(k["header_late"], 1);
    assert_eq!(k["hash_mismatch"], 1);
    assert_eq!(k["removed"], 1);
    assert_eq!(k["reconnects"], 0);
    let s = &report["stages"];
    // Blocks 100, 101 and 105 were 1000, 900 and 500 ms old when their first logs came.
    let push = s["push"]["p50"].as_f64().unwrap();
    assert!((900.0..3000.0).contains(&push), "{push}");
    assert!(s["push"]["max"].as_f64().unwrap() >= 1000.0);
    assert_eq!(s["header"]["n"], 3);
    // The pushed headers cost nothing and about 5 ms. Even the one HTTPS answer was
    // quicker than the node that had to be asked twice.
    assert!(s["header"]["max"].as_f64().unwrap() < 20.0, "{s:#}");
    // The HTTPS answers that named the right block, for comparison: 100, 101 and 105.
    assert_eq!(s["header_https"]["n"], 3);
    assert!(s["header_https"]["max"].as_f64().unwrap() >= 20.0, "{s:#}");
    // Only the second log of block 100 counts. Block 103 never got a time.
    assert_eq!(s["later"]["n"], 1);
    assert_eq!(
        (s["decision"]["n"].clone(), s["decision"]["p50"].clone()),
        (json!(2), json!(0.04))
    );
    assert_eq!(
        (s["order"]["n"].clone(), s["order"]["p50"].clone()),
        (json!(2), json!(0.01))
    );
    assert_eq!(
        (&s["commit"]["n"], &s["commit_soft"]["n"]),
        (&json!(40), &json!(40))
    );
    assert_eq!(
        (s["api"]["n"].clone(), s["api_status"].clone()),
        (json!(10), json!(200))
    );
    assert!(s["api_first"].as_f64().is_some());
    let e = &report["estimates"];
    let p50 = |v: &Value| v["p50"].as_f64().unwrap();
    // The decision is written without waiting for the disk, and the marker of an order that
    // is about to be sent waits for it: once on the way to a live order, not twice.
    let local = p50(&s["decision"]) + p50(&s["order"]) + p50(&s["commit_soft"]);
    // A taker buy is decided once its sweep has been silent for 30 ms. Every header
    // here came sooner, so each block's buy counts from arrival plus the gap.
    assert_eq!(report["settings"]["buy_quiet_ms"], 30);
    assert_eq!(report["settings"]["buy_batch_ms"], 80);
    assert!((p50(&e["paper_buy"]) - p50(&s["push"]) - 30.0 - local).abs() < 0.02);
    assert!(p50(&e["paper_buy"]) > p50(&s["ready"]) + local + 10.0);
    assert!(p50(&e["paper_sell"]) >= p50(&e["paper_buy"]));
    assert!((p50(&e["live_sent"]) - p50(&e["paper_buy"]) - p50(&s["commit"])).abs() < 0.02);
    assert!(p50(&e["live_ack"]) > p50(&e["live_sent"]));
    // Saved for review, with host names and nothing of the paths or queries.
    let (id, stored): (i64, String) =
        c.query_row("SELECT id,report FROM latency_runs", [], |r| {
            Ok((r.get(0)?, r.get(1)?))
        })?;
    assert_eq!((report["id"].as_i64(), id), (Some(1), 1));
    assert!(!stored.contains("secret"), "{stored}");
    assert_eq!(report["nodes"]["rpc"], "127.0.0.1");
    assert_eq!(report["nodes"]["wss"], "127.0.0.1");
    // The scratch database for the commit test is gone.
    let mut left = std::fs::read_dir(tmp.path())?
        .map(|e| Ok(e?.file_name().to_string_lossy().into_owned()))
        .collect::<Result<Vec<_>>>()?;
    left.sort();
    assert_eq!(
        left,
        ["ledger.sqlite", "ledger.sqlite-shm", "ledger.sqlite-wal"]
    );
    let text = latency::text(&report);
    for part in [
        "出块 → 可以决策",
        "对照：收到推送 → HTTPS 节点答复区块头",
        "1 个区块在第一条成交日志之前就推送到了，1 个在之后由推送补上，1 个由 HTTPS 节点先答",
        "等满 620 毫秒都没拿到区块头的 1 个",
        "第 1 次测速",
        "  模拟买入，含 30 毫秒静默等待\n",
        "30 毫秒内没有新的就决策，最多等 80 毫秒",
    ] {
        assert!(text.contains(part), "{part}\n{text}");
    }
    // One node here, so nothing is said of others. With several, only the first was measured
    // while the bot listens to all of them.
    assert_eq!(report["nodes"]["wss_nodes"], 1);
    assert!(!text.contains("只测了第一个"), "{text}");
    let mut several = report.clone();
    several["nodes"]["wss_nodes"] = json!(3);
    let text = latency::text(&several);
    assert!(
        text.contains("配置了 3 个 BSC WSS 节点，本次只测了第一个"),
        "{text}"
    );
    // A run saved before buys waited prints as it did.
    let mut old = report.clone();
    let settings = old["settings"].as_object_mut().unwrap();
    settings.remove("buy_quiet_ms");
    settings.remove("buy_batch_ms");
    let text = latency::text(&old);
    assert!(
        text.contains("  模拟买入\n") && !text.contains("静默"),
        "{text}"
    );
    Ok(())
}

#[tokio::test]
async fn review_once_backfills_predict_usernames_without_overwriting_notes() -> Result<()> {
    let (cfg, w) = settings()?;
    let unnamed = format!("0x{:040x}", 0x94c2u32);
    let noted = format!("0x{:040x}", 0x871eu32);
    let missing = format!("0x{:040x}", 0x4040u32);
    let hits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let count = hits.clone();
    let u = unnamed.clone();
    let n = noted.clone();
    let mock = Mock::start(move |path, _| {
        if path.contains("/v1/account/") {
            count.fetch_add(1, SeqCst);
            if path.contains(&u) {
                return (
                    200,
                    json!({"data":{"address":u,"username":"whale_94c2\u{202e}"}}),
                );
            }
            if path.contains(&n) {
                return (
                    200,
                    json!({"data":{"address":n,"username":"should_not_overwrite"}}),
                );
            }
            return (404, Value::Null);
        }
        (404, Value::Null)
    })
    .await?;
    let tmp = tempfile::tempdir()?;
    let path = tmp.path().join("names.sqlite");
    let net = Network::new(
        &path,
        cfg.clone(),
        w.clone(),
        ReadClients::local(mock.url.clone(), local_ws().await?.1)?,
        vec![],
    )?;
    let c = db::open(&path)?;
    crate::follow::adopt(
        &c,
        &cfg,
        &w,
        &crate::follow::configured(&cfg, &w, false),
        now(),
    )?;
    crate::follow::change(
        &c,
        &cfg,
        &w,
        &[
            crate::follow::Item {
                address: unnamed.clone(),
                follow: true,
                name: String::new(),
            },
            crate::follow::Item {
                address: noted.clone(),
                follow: true,
                name: "手动备注".into(),
            },
            crate::follow::Item {
                address: missing.clone(),
                follow: false,
                name: String::new(),
            },
        ],
        crate::follow::By::Web,
        now(),
    )?;
    // Works even before a chain head is recorded.
    net.review_once().await?;
    let g = Graph::load(&c, &w)?;
    assert_eq!(g.accounts[&unnamed].name, "whale_94c2");
    assert_eq!(g.accounts[&noted].name, "手动备注");
    assert_eq!(g.accounts[&missing].name, "");
    assert_eq!(
        crate::monitor::context_name(&c, &unnamed)?.as_deref(),
        Some("whale_94c2")
    );
    assert_eq!(hits.load(SeqCst), 2);
    // Second tick skips the recently 404'd account until cooldown expires.
    net.review_once().await?;
    assert_eq!(hits.load(SeqCst), 2);
    Ok(())
}

#[tokio::test]
async fn username_lookup_failure_does_not_block_candidate_review_or_other_names() -> Result<()> {
    let (cfg, w) = settings()?;
    let bad_acct = format!("0x{:040x}", 0x1111_u64);
    let good_acct = format!("0x{:040x}", 0x2222_u64);
    let candidate = format!("0x{:040x}", 0x3333_u64);
    let leader = w.accounts[0].address.clone();
    let bad_hits = Arc::new(AtomicU64::new(0));
    let (b, g_addr, cand, bh) = (
        bad_acct.clone(),
        good_acct.clone(),
        candidate.clone(),
        bad_hits.clone(),
    );
    let mock = Mock::start(move |line, v| {
        if line.starts_with("GET ") {
            let path = line.split_whitespace().nth(1).unwrap_or_default();
            if path.contains(&b) {
                bh.fetch_add(1, SeqCst);
                return (503, json!({"error": "upstream unavailable"}));
            }
            if path.contains(&g_addr) {
                return (
                    200,
                    json!({"data": {"address": g_addr, "username": "whale_ok"}}),
                );
            }
            if path.contains(&cand) {
                return (
                    200,
                    json!({"data": {"address": cand, "username": "new_alt"}}),
                );
            }
            return (404, Value::Null);
        }
        match v["method"].as_str().unwrap_or_default() {
            "eth_call" => rpc(json!(format!("0x{:064x}", amount("2500").0))),
            _ => rpc(json!("0x38")),
        }
    })
    .await?;
    let tmp = tempfile::tempdir()?;
    let path = tmp.path().join("review_iso.sqlite");
    let net = Network::new(
        &path,
        cfg.clone(),
        w.clone(),
        ReadClients::local(mock.url.clone(), local_ws().await?.1)?,
        vec![],
    )?;
    let c = db::open(&path)?;
    crate::follow::adopt(
        &c,
        &cfg,
        &w,
        &crate::follow::configured(&cfg, &w, false),
        now(),
    )?;
    db::put(
        &c,
        "head",
        &Head {
            height: 100,
            hash: keccak("100"),
            time: now(),
        },
    )?;
    crate::follow::change(
        &c,
        &cfg,
        &w,
        &[
            crate::follow::Item {
                address: bad_acct.clone(),
                follow: true,
                name: String::new(),
            },
            crate::follow::Item {
                address: good_acct.clone(),
                follow: true,
                name: String::new(),
            },
        ],
        crate::follow::By::Web,
        now(),
    )?;
    let mut graph = Graph::load(&c, &w)?;
    graph.candidates.insert(
        candidate.clone(),
        crate::monitor::Candidate {
            path: vec![crate::protocol::Transfer {
                token: crate::config::USDT.into(),
                from: leader,
                to: candidate.clone(),
                amount: amount("2500"),
                block: 99,
                index: 0,
                tx: keccak("tx-cand"),
                time: now(),
            }],
            next_ms: now() - 1,
            attempts: 0,
            reason: "直接资金关联".into(),
        },
    );
    graph.save(&c)?;

    // First review tick: bad_acct returns 503, yet review_once succeeds, candidate is confirmed,
    // and good_acct still receives its Predict username!
    net.review_once().await?;
    let g = Graph::load(&c, &w)?;
    assert!(
        g.accounts.contains_key(&candidate) && !g.candidates.contains_key(&candidate),
        "candidate must be promoted despite bad_acct 503"
    );
    assert_eq!(g.accounts[&candidate].name, "new_alt");
    assert_eq!(g.accounts[&good_acct].name, "whale_ok");
    assert_eq!(bad_hits.load(SeqCst), 1);

    // Second review tick immediately skips bad_acct due to failure backoff.
    net.review_once().await?;
    assert_eq!(bad_hits.load(SeqCst), 1);
    Ok(())
}

/// P0 Live Outage Fix: when a BSC WebSocket node silently drops its `logs` subscription
/// (keeping the TCP socket and `newHeads` alive without pushing `OrderFilled` logs),
/// `sync_once` detects the missed confirmed fill and forces `chain_session` to reconnect
/// immediately instead of sitting deaf for hours.
#[tokio::test]
async fn sync_once_detects_silent_ws_logs_drop_and_forces_reconnect() -> Result<()> {
    let (mut cfg, w) = settings()?;
    cfg.blocks = 0;
    let m = market()?;
    let t = now();
    let up = m
        .tokens
        .iter()
        .find(|(_, d)| **d == Direction::U)
        .unwrap()
        .0
        .parse::<ethnum::U256>()?;
    let owner = w.accounts[0].address.clone();
    let confirmed_trade = json!({
        "blockNumber": "0xb",
        "logIndex": "0x1",
        "address": EXCHANGES[0],
        "blockHash": keccak("11"),
        "transactionHash": keccak("zombie-miss-11"),
        "topics": [*FILLED, keccak("zombie-order"), topic_address(&owner), topic_address(EXCHANGES[0])],
        "data": format!("0x{:064x}{:064x}{:064x}{:064x}{:064x}", 0, up, amount("500").0, amount("1000").0, 0)
    });
    let height = Arc::new(AtomicU64::new(10));
    let h_ref = height.clone();
    let rows = vec![confirmed_trade];
    let mock = Mock::start(move |_, v| {
        let p = &v["params"];
        match v["method"].as_str().unwrap() {
            "eth_blockNumber" => rpc(json!(format!("0x{:x}", h_ref.load(SeqCst)))),
            "eth_getBlockByNumber" => {
                let n = hex_height(p[0].as_str().unwrap()).unwrap();
                rpc(block(n, t))
            }
            "eth_getLogs" => rpc(filter_logs(&p[0], &rows)),
            "eth_call" => rpc(json!(format!("0x{:064x}", 0))),
            _ => panic!("unexpected rpc {}", v["method"]),
        }
    })
    .await?;
    let (listener, ws_url) = local_ws().await?;
    let tmp = tempfile::tempdir()?;
    let path = tmp.path().join("zombie.sqlite");
    let net = Arc::new(Network::new(
        &path,
        cfg,
        w,
        ReadClients::local(mock.url.clone(), ws_url)?,
        vec![m],
    )?);
    let c = db::open(&path)?;
    db::put(
        &c,
        "head",
        &Head {
            height: 10,
            hash: keccak("10"),
            time: t - 120_000,
        },
    )?;
    net.cache.write().await.checkpoint = 10;

    // Mock WSS accepts subscriptions and stays open indefinitely without ever pushing the fill!
    let ws_srv = tokio::spawn(async move { serve_subscriptions(&listener, None).await });
    let net_ws = net.clone();
    let session = tokio::spawn(async move { net_ws.chain_session(0).await });

    // Wait until node 0 finishes subscribing and marks BSC WS healthy.
    timeout(Duration::from_secs(5), async {
        while db::get::<bool>(&c, "health:BSC WS").ok().flatten() != Some(true) {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await?;

    // Advance chain tip to block 11 and run sync_once: confirmed logs contain a fill that
    // active WS node 0 never pushed -> watchdog must wake chain_session immediately!
    height.store(11, SeqCst);
    net.sync_once(2).await?;

    let ended = timeout(Duration::from_secs(5), session).await??;
    let err = ended.expect_err("zombie WS session must exit with forced reconnect error");
    assert!(
        err.to_string().contains("WS 订阅静默漏推成交，已强制重连"),
        "{err:#}"
    );
    ws_srv.abort();
    Ok(())
}

/// P0 Multi-Node WSS Racing: two concurrent WSS nodes push the exact same realtime buy fill;
/// the fastest node processes it once and the slower node's duplicate is dropped in O(1).
#[tokio::test]
async fn multi_node_wss_racing_deduplicates_realtime_fills() -> Result<()> {
    let (mut cfg, w) = settings()?;
    cfg.expiry = 30_000;
    cfg.book_age = 30_000;
    let m = market()?;
    let t = now();
    let up = m
        .tokens
        .iter()
        .find(|(_, d)| **d == Direction::U)
        .unwrap()
        .0
        .parse::<ethnum::U256>()?;
    let owner = w.accounts[0].address.clone();
    let trade = json!({
        "blockNumber": "0xb",
        "logIndex": "0x1",
        "address": EXCHANGES[0],
        "blockHash": keccak("11"),
        "transactionHash": keccak("race-buy-11"),
        "topics": [*FILLED, keccak("race-order"), topic_address(&owner), topic_address(EXCHANGES[0])],
        "data": format!("0x{:064x}{:064x}{:064x}{:064x}{:064x}", 0, up, amount("500").0, amount("1000").0, 0)
    });
    let mock = Mock::start(move |_, v| {
        let p = &v["params"];
        match v["method"].as_str().unwrap() {
            "eth_blockNumber" => rpc(json!("0xa")),
            "eth_getBlockByNumber" => {
                let n = hex_height(p[0].as_str().unwrap()).unwrap();
                rpc(block(n, t))
            }
            "eth_getLogs" => rpc(json!([])),
            "eth_call" if p[0]["data"].as_str().unwrap().starts_with("0x4e1273f4") => rpc(json!(
                format!("0x{:064x}{:064x}{}", 32, 26, "0".repeat(26 * 64))
            )),
            "eth_call" => rpc(json!(format!("0x{:064x}", 0))),
            _ => panic!("unexpected rpc {}", v["method"]),
        }
    })
    .await?;
    let (l1, ws1) = local_ws().await?;
    let (l2, ws2) = local_ws().await?;
    let tmp = tempfile::tempdir()?;
    let path = tmp.path().join("race.sqlite");
    let net = Arc::new(Network::new(
        &path,
        cfg,
        w,
        ReadClients::local_nodes(vec![mock.url.clone()], vec![ws1, ws2])?,
        vec![m],
    )?);
    let initial = Head {
        height: 10,
        hash: keccak("10"),
        time: t - 120_000,
    };
    let c = db::open(&path)?;
    db::put(&c, "head", &initial)?;
    db::put(&c, "cursor:marketId:77", &t)?;
    net.positions_once().await?;
    net.mark_once().await?;
    db::put(&c, "health:BSC RPC", &true)?;
    {
        let mut cache = net.cache.write().await;
        cache.checkpoint = 10;
        cache.recorded_since = initial.time;
        cache.book(
            "77",
            crate::protocol::Book {
                time: t,
                bids: vec![(amount("0.49"), amount("20"))],
                asks: vec![(amount("0.51"), amount("20"))],
            },
        );
    }
    let push_msg = json!({"jsonrpc":"2.0","method":"eth_subscription","params":{"subscription":"sub2","result":trade}});
    let s1 = tokio::spawn({
        let msg = push_msg.clone();
        async move { serve_subscriptions(&l1, Some(msg)).await }
    });
    let s2 = tokio::spawn(async move { serve_subscriptions(&l2, Some(push_msg)).await });
    let race = tokio::spawn({
        let net = net.clone();
        async move { net.chain_race_loop().await }
    });

    timeout(Duration::from_secs(5), async {
        loop {
            let n: i64 = c
                .query_row("SELECT count(*) FROM intents", [], |r| r.get(0))
                .unwrap_or(0);
            if n >= 1 {
                break;
            }
            sleep(Duration::from_millis(25)).await;
        }
    })
    .await?;
    // Give the second WSS node time to deliver its duplicate message too.
    sleep(Duration::from_millis(250)).await;
    race.abort();
    s1.abort();
    s2.abort();

    let intents: i64 = c.query_row("SELECT count(*) FROM intents", [], |r| r.get(0))?;
    let decisions: i64 = c.query_row(
        "SELECT count(*) FROM decisions WHERE reason='BUY'",
        [],
        |r| r.get(0),
    )?;
    assert_eq!(intents, 1, "dual WSS nodes must produce exactly 1 intent");
    assert_eq!(
        decisions, 1,
        "dual WSS nodes must produce exactly 1 BUY decision"
    );
    Ok(())
}

#[tokio::test]
async fn historical_last_bet_backfill_and_predict_absence_probe() -> Result<()> {
    let (cfg, w) = settings()?;
    let active_wallet = w.accounts[0].address.clone();
    let missing_named = format!("0x{:040x}", 0xdead_beefu64);
    let muted_wallet = format!("0x{:040x}", 0x5555_6666u64);
    let old_trade_ms = now() - 3 * 86_400_000;
    let active_clone = active_wallet.clone();
    let missing_clone = missing_named.clone();
    let muted_clone = muted_wallet.clone();
    let muted_hits = Arc::new(AtomicU64::new(0));
    let mh = muted_hits.clone();
    let mock = Mock::start(move |line, _| {
        let path = line.split_whitespace().nth(1).unwrap_or_default();
        if path.contains(&muted_clone) {
            mh.fetch_add(1, SeqCst);
            return (404, Value::Null);
        }
        if path.contains("/v1/orders/matches") && path.contains(&active_clone) {
            // Historical match 3 days older than `from` (`now() - overlap_ms`).
            return (
                200,
                json!({
                    "data": [{
                        "id": 991,
                        "marketId": 42,
                        "executedAt": old_trade_ms,
                        "transactionHash": keccak("hist-tx-1"),
                        "taker": {
                            "signer": active_clone,
                            "quoteType": "Bid",
                            "outcome": "Up",
                            "amount": "100",
                            "hash": keccak("hist-ord-1"),
                            "price": "0.55",
                            "fee": "0"
                        },
                        "makers": []
                    }]
                }),
            );
        }
        if path.contains("/v1/orders/matches") && path.contains(&missing_clone) {
            // Predict returns 404 or empty data for non-Predict address.
            return (404, Value::Null);
        }
        if path.contains("/v1/account/") && path.contains(&missing_clone) {
            return (404, Value::Null);
        }
        (404, Value::Null)
    })
    .await?;

    let tmp = tempfile::tempdir()?;
    let path = tmp.path().join("backfill.sqlite");
    let net = Network::new(
        &path,
        cfg.clone(),
        w.clone(),
        ReadClients::local(mock.url.clone(), local_ws().await?.1)?,
        vec![],
    )?;
    let c = db::open(&path)?;
    crate::follow::adopt(
        &c,
        &cfg,
        &w,
        &crate::follow::configured(&cfg, &w, false),
        now(),
    )?;
    crate::follow::change(
        &c,
        &cfg,
        &w,
        &[
            crate::follow::Item {
                address: missing_named.clone(),
                follow: false,
                name: "外部热钱包".into(),
            },
            crate::follow::Item {
                address: muted_wallet.clone(),
                follow: false,
                name: String::new(),
            },
        ],
        crate::follow::By::Web,
        now(),
    )?;
    let rev = crate::follow::revision(&c, &cfg, &w)?;
    crate::follow::set_muted_checked(
        &c,
        &cfg,
        &w,
        std::slice::from_ref(&muted_wallet),
        true,
        crate::follow::By::Web,
        now(),
        &rev,
    )?;

    // 1. Historical match older than `from` still populates `last_bet_api` and `predict_exists=true`
    //    without polluting `raw(source='signer')`.
    net.scan(None, Some(&active_wallet)).await?;
    assert_eq!(
        db::get::<i64>(&c, &format!("last_bet_api:{active_wallet}"))?,
        Some(old_trade_ms)
    );
    assert_eq!(
        db::get::<bool>(&c, &format!("predict_exists:{active_wallet}"))?,
        Some(true)
    );
    assert!(db::get::<i64>(&c, &format!("bet_backfilled:{active_wallet}"))?.is_some());
    assert_eq!(
        c.query_row("SELECT count(*) FROM raw WHERE source='signer'", [], |r| {
            r.get::<_, i64>(0)
        })?,
        0
    );

    // 2. Non-Predict address returning 404 on signer scan succeeds without health error,
    //    and `probe_predict_account` flags `predict_exists=false`.
    net.scan(None, Some(&missing_named)).await?;
    net.probe_predict_account(&missing_named).await?;
    assert_eq!(
        db::get::<bool>(&c, &format!("predict_exists:{missing_named}"))?,
        Some(false)
    );
    let view = crate::report::watch(&c, &cfg, &w)?;
    assert_eq!(view["missing_predict_count"], json!(1));
    assert_eq!(view["muted_count"], json!(1));

    // 3. Muted addresses are skipped by both `review_once` (`refresh_names`) and `probe_predict_account`.
    net.review_once().await?;
    net.probe_predict_account(&muted_wallet).await?;
    assert_eq!(muted_hits.load(SeqCst), 0);
    Ok(())
}

#[tokio::test]
async fn upcoming_open_round_is_verified_and_reconciled_three_minutes_before_start() -> Result<()> {
    let (cfg, w) = settings()?;
    let mut m = market()?;
    let t = now();
    // Exact reproduction of an upcoming 5-minute round whose orderbook Predict already opened
    // 3 minutes before its official `start` (e.g., 20:52 trading the 20:55-21:00 round).
    m.start = t + 180_000;
    m.end = m.start + 300_000;
    m.valid_until = t + 30_000;
    let trader = w.accounts[0].address.clone();
    let trader_clone = trader.clone();
    let eth_calls = Arc::new(AtomicU64::new(0));
    let calls = eth_calls.clone();
    let mock = Mock::start(move |line, v| {
        if line.starts_with("GET ") && line.contains("/v1/orders/matches") {
            return (
                200,
                json!({
                    "data": [{
                        "id": 7701,
                        "marketId": 77,
                        "executedAt": t - 2_000,
                        "transactionHash": keccak("pre-round-tx"),
                        "taker": {
                            "signer": trader_clone,
                            "quoteType": "Bid",
                            "outcome": "Down",
                            "amount": "100",
                            "hash": keccak("pre-round-ord"),
                            "price": "0.50",
                            "fee": "0"
                        },
                        "makers": []
                    }]
                }),
            );
        }
        match v["method"].as_str().unwrap_or_default() {
            "eth_call" => {
                calls.fetch_add(1, SeqCst);
                let n = 13 * 2;
                rpc(json!(format!(
                    "0x{:064x}{:064x}{}",
                    32,
                    n,
                    "0".repeat(n * 64)
                )))
            }
            "eth_getBlockByNumber" => rpc(block(10, t)),
            _ => rpc(json!("0x38")),
        }
    })
    .await?;

    let tmp = tempfile::tempdir()?;
    let path = tmp.path().join("preround.sqlite");
    let net = Network::new(
        &path,
        cfg,
        w,
        ReadClients::local(mock.url.clone(), local_ws().await?.1)?,
        vec![m.clone()],
    )?;
    let c = db::open(&path)?;
    db::put(
        &c,
        "head",
        &Head {
            height: 10,
            hash: keccak("10"),
            time: t,
        },
    )?;

    // 1. `positions_once` verifies target share balances 3 minutes before `m.start`.
    net.positions_once().await?;
    assert_eq!(eth_calls.load(SeqCst), 1);
    assert!(
        db::get::<i64>(&c, &format!("verified:77:{trader}"))?.is_some(),
        "upcoming open round must be verified 3 minutes before start"
    );

    // 2. `scan(Some(&m), None)` reconciles pre-start REST matches (executed before `m.start`)
    //    and populates `cursor:marketId:77`.
    net.scan(Some(&m), None).await?;
    assert!(db::get::<i64>(&c, "cursor:marketId:77")?.is_some());
    assert_eq!(
        c.query_row("SELECT rest_qty FROM totals WHERE market='77'", [], |r| {
            r.get::<_, String>(0)
        })?,
        "100"
    );
    Ok(())
}

#[tokio::test]
async fn activity_a01_a02_a05_v1_v2_independent_and_status_transitions() -> Result<()> {
    use std::sync::atomic::AtomicU8;
    let (cfg, w) = settings()?;
    let wallet_a = w.accounts[0].address.clone();
    let wallet_empty = w.accounts[1].address.clone();
    let t = now();
    let old_v1_ts = t - 2 * 3_600_000;
    let v2_ts = t - 900_000;
    // Phase 0: V1 returns old trade (>60s ago), V2 returns empty (even with NO V2 market cached!).
    // Phase 1: V1 returns 503, V2 returns newer trade -> V2 still runs & persists (partial_fail).
    // Phase 2: V1 returns 200 empty, V2 returns 503 -> V1 still runs & preserves last good ts.
    // Phase 3: Both V1 and V2 return 503 -> preserves last good ts, consecutive_failures increments.
    // Phase 4: Both return 200 -> recovers cleanly to ok / empty.
    let phase = Arc::new(AtomicU8::new(0));
    let v2_hits = Arc::new(AtomicU64::new(0));
    let phase_s = phase.clone();
    let v2_hits_s = v2_hits.clone();
    let wa = wallet_a.clone();
    let mock = Mock::start(move |path, _| {
        let p = phase_s.load(SeqCst);
        let is_v2 = path.starts_with("GET /v2/");
        if is_v2 {
            v2_hits_s.fetch_add(1, SeqCst);
        }
        let is_a = path.contains(&wa);
        match (p, is_v2, is_a) {
            (0, false, true) => (
                200,
                json!({"data":[{"id":"v1-old","executedAt":old_v1_ts,"transactionHash":keccak("a01-v1"),
                    "taker":{"maker":wa,"signer":wa,"quoteType":"BID","outcome":"UP","amount":"100","hash":keccak("o1"),"price":"0.5"},"makers":[]}]}),
            ),
            (0, true, true) => (200, json!({"data":[]})),
            (0, _, false) => (200, json!({"data":[]})),
            (1, false, true) => (503, json!({"error":"v1 down"})),
            (1, true, true) => (
                200,
                json!({"data":[{"id":"v2-new","executedAt":v2_ts,"transactionHash":keccak("a02-v2"),
                    "taker":{"maker":wa,"signer":wa,"side":"BUY","positionId":"111","amount":"100","hash":keccak("o2"),"price":"0.6"},"makers":[]}]}),
            ),
            (2, false, true) => (200, json!({"data":[]})),
            (2, true, true) => (503, json!({"error":"v2 down"})),
            (3, _, true) => (503, json!({"error":"both down"})),
            _ => (200, json!({"data":[]})),
        }
    })
    .await?;

    let tmp = tempfile::tempdir()?;
    let path = tmp.path().join("activity.sqlite");
    // Pass EMPTY market list so `cache.has_predict() == false`: V2 signer query must STILL run!
    let net = Network::new(
        &path,
        cfg.clone(),
        w.clone(),
        ReadClients::local(mock.url.clone(), local_ws().await?.1)?,
        vec![],
    )?;
    let c = db::open(&path)?;
    // Pre-populate legacy V1 cursor simulating an upgraded 35d9e8b database whose cursor
    // already moved past `old_v1_ts` (A01 upgrade recovery).
    db::put(&c, &format!("cursor:signerAddress:{wallet_a}"), &t)?;

    // Phase 0: recovers historical old_v1_ts without creating any intents, and queries V2 despite no V2 market.
    net.scan(None, Some(&wallet_a)).await?;
    assert!(
        v2_hits.load(SeqCst) >= 1,
        "V2 must be polled even without cached V2 markets"
    );
    assert_eq!(
        db::get::<i64>(&c, &format!("last_bet_api_v1:{wallet_a}"))?,
        Some(old_v1_ts)
    );
    assert_eq!(
        c.query_row("SELECT count(*) FROM intents", [], |r| r.get::<_, i64>(0))?,
        0
    );
    // Wallet with 0 trades transitions from "pending" -> "empty" ("已查未见成交").
    let before_watch = crate::report::watch(&c, &cfg, &w)?;
    let find_acc = |view: &Value, addr: &str| {
        view["accounts"]
            .as_array()
            .unwrap()
            .iter()
            .find(|x| x["address"] == addr)
            .unwrap()
            .clone()
    };
    assert_eq!(
        find_acc(&before_watch, &wallet_empty)["activity_state"],
        json!("pending")
    );
    net.scan(None, Some(&wallet_empty)).await?;
    let after_empty = crate::report::watch(&c, &cfg, &w)?;
    assert_eq!(
        find_acc(&after_empty, &wallet_empty)["activity_state"],
        json!("empty")
    );
    let tg_list = crate::follow::text(&c, &cfg, &w)?;
    let empty_line = tg_list.lines().find(|l| l.contains(&wallet_empty)).unwrap();
    assert!(
        empty_line.ends_with("最近投注 已查未见成交"),
        "{empty_line}"
    );

    // Phase 1: V1 fails (503) while V2 succeeds with newer `v2_ts`.
    phase.store(1, SeqCst);
    let old_v1_cursor = db::get::<i64>(&c, &format!("cursor:signerAddress:{wallet_a}"))?;
    let err = net.scan(None, Some(&wallet_a)).await.unwrap_err();
    assert!(format!("{err:#}").contains("V1"), "{err:#}");
    assert_eq!(
        db::get::<i64>(&c, &format!("cursor:signerAddress:{wallet_a}"))?,
        old_v1_cursor,
        "V1 cursor must not advance on V1 failure"
    );
    assert_eq!(
        db::get::<i64>(&c, &format!("last_bet_api_v2:{wallet_a}"))?,
        Some(v2_ts),
        "V2 must still run and persist activity even when V1 fails"
    );
    let view1 = crate::report::watch(&c, &cfg, &w)?;
    let acc1 = find_acc(&view1, &wallet_a);
    assert_eq!(acc1["activity_state"], json!("partial_fail"));
    assert_eq!(acc1["last_bet_ms"], json!(v2_ts));
    assert_eq!(acc1["last_bet_source"], json!("rest_v2"));
    assert_eq!(acc1["activity_status"]["v1_ok"], json!(false));
    assert_eq!(acc1["activity_status"]["v2_ok"], json!(true));

    // Phase 2: V1 succeeds, V2 fails -> partial_fail, last good v2_ts preserved.
    phase.store(2, SeqCst);
    let err = net.scan(None, Some(&wallet_a)).await.unwrap_err();
    assert!(format!("{err:#}").contains("V2"), "{err:#}");
    let view2 = crate::report::watch(&c, &cfg, &w)?;
    let acc2 = find_acc(&view2, &wallet_a);
    assert_eq!(acc2["activity_state"], json!("partial_fail"));
    assert_eq!(acc2["last_bet_ms"], json!(v2_ts));
    assert_eq!(acc2["activity_status"]["consecutive_failures"], json!(2));

    // Phase 3: Both V1 and V2 fail -> fail state, last good timestamp still preserved, TG detail shows error.
    phase.store(3, SeqCst);
    assert!(net.scan(None, Some(&wallet_a)).await.is_err());
    let view3 = crate::report::watch(&c, &cfg, &w)?;
    let acc3 = find_acc(&view3, &wallet_a);
    assert_eq!(acc3["activity_state"], json!("fail"));
    assert_eq!(acc3["last_bet_ms"], json!(v2_ts));
    assert_eq!(acc3["activity_status"]["consecutive_failures"], json!(3));
    let detail = crate::review::wallet_page(&c, &cfg, &w, &wallet_a, now())?;
    assert!(
        detail.contains("（查询失败）") && detail.contains("V1 失败 · V2 失败 · 连续失败 3 次"),
        "{detail}"
    );

    // Fair scheduling check (A05): never-checked wallets come before already-checked failing wallet.
    let mut targets = BTreeSet::new();
    targets.insert(wallet_a.clone());
    targets.insert(wallet_empty.clone());
    let wallet_unchecked = w.accounts[2].address.clone();
    targets.insert(wallet_unchecked.clone());
    let picked = predict::pick_signer_target(&c, &cfg, &w, &targets)?;
    assert_eq!(picked, Some((wallet_unchecked.clone(), true)));

    // Phase 4: Recovery clears consecutive_failures and restores "ok".
    phase.store(4, SeqCst);
    net.scan(None, Some(&wallet_a)).await?;
    let view4 = crate::report::watch(&c, &cfg, &w)?;
    let acc4 = find_acc(&view4, &wallet_a);
    assert_eq!(acc4["activity_state"], json!("ok"));
    assert_eq!(acc4["activity_status"]["consecutive_failures"], json!(0));
    assert_eq!(acc4["last_bet_ms"], json!(v2_ts));
    Ok(())
}

#[tokio::test]
async fn activity_a06_a07_a10_a13_signer_maker_cursor_and_timestamp_guards() -> Result<()> {
    use crate::{config::QuantityUnit, matches};
    let (cfg, w) = settings()?;
    let mut m = market()?;
    let t = now();
    m.start = t - 60_000;
    m.end = t + 240_000;
    let smart_wallet = w.accounts[0].address.clone();
    let eoa_signer = w.accounts[1].address.clone();
    let valid_ts = t - 120_000;
    let future_ts = t + 3_600_000;
    let page2_ts = t - 30_000;
    let page3_ts = t - 15_000;

    // A06: `matches::legs` handles null signer + valid maker, EOA signer + smart wallet maker,
    // and emits at most ONE leg per fill when both maker and signer are watched (zero double-counting).
    let up_tok = m
        .tokens
        .iter()
        .find(|(_, d)| **d == Direction::U)
        .unwrap()
        .0
        .clone();
    let targets_smart = BTreeSet::from([smart_wallet.clone()]);
    let row_null_signer = json!({
        "marketId": m.id, "id": "leg1", "executedAt": valid_ts, "transactionHash": keccak("a06-1"),
        "taker": {"signer": null, "maker": smart_wallet, "quoteType": "BID", "outcome": {"onChainId": up_tok, "name": "Up"},
                  "amount": "100", "hash": keccak("o-a06-1"), "price": "0.5", "fee": "0"},
        "makers": []
    });
    let parsed1 = matches::legs(&m, &row_null_signer, &targets_smart, QuantityUnit::Wei)?;
    assert_eq!(parsed1.len(), 1);
    assert_eq!(parsed1[0].wallet, smart_wallet);

    let targets_both = BTreeSet::from([smart_wallet.clone(), eoa_signer.clone()]);
    let row_both = json!({
        "marketId": m.id, "id": "leg2", "executedAt": valid_ts, "transactionHash": keccak("a06-2"),
        "taker": {"signer": eoa_signer, "maker": smart_wallet, "quoteType": "BID", "outcome": {"onChainId": up_tok, "name": "Up"},
                  "amount": "200", "hash": keccak("o-a06-2"), "price": "0.5", "fee": "0"},
        "makers": []
    });
    let parsed2 = matches::legs(&m, &row_both, &targets_both, QuantityUnit::Wei)?;
    assert_eq!(
        parsed2.len(),
        1,
        "same fill leg must never be counted twice"
    );
    assert_eq!(
        parsed2[0].wallet, smart_wallet,
        "maker takes canonical precedence over signer"
    );

    // A10: Market REST dedup still restores `last_bet_rest:{wallet}` without double-counting `totals`.
    let mem = db::memory()?;
    assert_eq!(
        matches::record(
            &mem,
            &m,
            &row_null_signer,
            &targets_smart,
            QuantityUnit::Wei,
            t,
            1000
        )?,
        1
    );
    assert_eq!(
        db::get::<i64>(&mem, &format!("last_bet_rest:{smart_wallet}"))?,
        Some(valid_ts)
    );
    mem.execute(
        "DELETE FROM kv WHERE key=?",
        [format!("last_bet_rest:{smart_wallet}")],
    )?;
    // Replay the exact same verified REST row: `stored == 0`, `totals.rest_qty` stays "100",
    // AND `last_bet_rest` is recovered.
    assert_eq!(
        matches::record(
            &mem,
            &m,
            &row_null_signer,
            &targets_smart,
            QuantityUnit::Wei,
            t,
            1000
        )?,
        0
    );
    assert_eq!(
        mem.query_row("SELECT rest_qty FROM totals", [], |r| r.get::<_, String>(0))?,
        "100"
    );
    assert_eq!(
        db::get::<i64>(&mem, &format!("last_bet_rest:{smart_wallet}"))?,
        Some(valid_ts)
    );

    // A13 + A06 + A07: cursor fallback (`cursor: null -> nextCursor`, `cursor: "" -> pageInfo.endCursor`,
    // `hasNextPage: false` stops) + future timestamp rejection & self-healing of corrupted stored ts.
    let pages = Arc::new(AtomicU64::new(0));
    let pages_s = pages.clone();
    let sw = smart_wallet.clone();
    let eoa = eoa_signer.clone();
    let mock = Mock::start(move |path, _| {
        if path.starts_with("GET /v2/") {
            return (200, json!({"data": []}));
        }
        pages_s.fetch_add(1, SeqCst);
        if path.contains("after=p3") {
            // Page 3: `hasNextPage: false` must terminate pagination even with non-empty `endCursor`.
            (
                200,
                json!({
                    "pageInfo": {"hasNextPage": false, "endCursor": "must-not-fetch"},
                    "data": [{
                        "id": "p3", "executedAt": page3_ts, "transactionHash": keccak("a13-p3"),
                        "taker": {"signer": eoa, "maker": sw, "quoteType": "BID", "outcome": "UP", "amount": "100", "hash": keccak("op3"), "price": "0.5"},
                        "makers": []
                    }]
                }),
            )
        } else if path.contains("after=p2") {
            // Page 2: blank `cursor: ""` must fall through to `pageInfo.endCursor`.
            (
                200,
                json!({
                    "cursor": "",
                    "pageInfo": {"hasNextPage": true, "endCursor": "p3"},
                    "data": [{
                        "id": "p2", "executedAt": page2_ts, "transactionHash": keccak("a13-p2"),
                        "taker": {"signer": null, "maker": sw, "quoteType": "BID", "outcome": "UP", "amount": "100", "hash": keccak("op2"), "price": "0.5"},
                        "makers": []
                    }]
                }),
            )
        } else {
            // Page 1: `cursor: null` must fall through to `nextCursor`; row 0 has an anomalous
            // future timestamp that must be rejected in favor of valid timestamps.
            (
                200,
                json!({
                    "cursor": null,
                    "nextCursor": "p2",
                    "data": [
                        {
                            "id": "bad-future", "executedAt": future_ts, "transactionHash": keccak("a07-fut"),
                            "taker": {"signer": sw, "quoteType": "BID", "outcome": "UP", "amount": "100", "hash": keccak("ofut"), "price": "0.5"},
                            "makers": []
                        },
                        {
                            "id": "p1", "executedAt": valid_ts, "transactionHash": keccak("a13-p1"),
                            "taker": {"signer": sw, "quoteType": "BID", "outcome": "UP", "amount": "100", "hash": keccak("op1"), "price": "0.5"},
                            "makers": []
                        }
                    ]
                }),
            )
        }
    })
    .await?;

    let tmp = tempfile::tempdir()?;
    let path = tmp.path().join("guards.sqlite");
    let net = Network::new(
        &path,
        cfg.clone(),
        w.clone(),
        ReadClients::local(mock.url.clone(), local_ws().await?.1)?,
        vec![],
    )?;
    let c = db::open(&path)?;
    // Pre-seed a corrupted future timestamp in DB; scan must reject future_ts AND self-heal it.
    db::put(&c, &format!("last_bet_api:{smart_wallet}"), &future_ts)?;
    db::put(&c, &format!("last_bet_api_v1:{smart_wallet}"), &future_ts)?;

    net.scan(None, Some(&smart_wallet)).await?;
    assert_eq!(
        pages.load(SeqCst),
        3,
        "must paginate p1 -> p2 -> p3 and stop on hasNextPage=false"
    );
    assert_eq!(
        db::get::<i64>(&c, &format!("last_bet_api_v1:{smart_wallet}"))?,
        Some(page3_ts),
        "corrupted future timestamp must be self-healed to the newest valid fill (page3_ts)"
    );
    assert_eq!(
        db::get::<i64>(&c, &format!("last_bet_api:{smart_wallet}"))?,
        Some(page3_ts)
    );
    Ok(())
}

/// B15: Compact `books` mode flushes trailing-edge price drops inside the 2s throttle window
/// AND materializes/preserves pinned `kv["book_ev:{market}"]` decision/miss evidence across
/// compact pruning.
#[tokio::test]
async fn b15_compact_trailing_edge_and_pinned_decision_book_evidence() -> Result<()> {
    let (cfg, w) = settings()?;
    let tmp = tempfile::tempdir()?;
    let path = tmp.path().join("compact_b15.sqlite");
    let mock = Mock::start(|_, _| (200, json!({}))).await?;
    let net = Network::new(
        &path,
        cfg,
        w,
        ReadClients::local(mock.url.clone(), local_ws().await?.1)?,
        vec![],
    )?;
    // Enable compact mode (same as live runtime).
    net.archive.set_full(false);
    let t0 = now();
    let pinned_snap = serde_json::to_string(&Book {
        time: t0 - 5_000,
        bids: vec![(amount("0.48"), amount("500"))],
        asks: vec![(amount("0.49"), amount("500"))],
    })?;
    // Seed a pinned decision evidence record in `kv["book_ev:77"]`.
    net.db
        .atomic(move |c| {
            db::put(
                c,
                "book_ev:77",
                &json!({
                    "pinned_times": [t0 - 5_000],
                    "pinned_rows": [{
                        "time": t0 - 5_000,
                        "observed": t0 - 5_000,
                        "snapshot": pinned_snap,
                    }],
                    "updated_ms": t0 - 5_000,
                }),
            )
        })
        .await?;

    // Leading tick at 0.49 is queued immediately in compact mode.
    let b1 = Book {
        time: t0,
        bids: vec![(amount("0.48"), amount("500"))],
        asks: vec![(amount("0.49"), amount("500"))],
    };
    net.snapshot_book("77", b1).await?;
    // Sudden price crash 100ms later (inside 2s throttle window) -> buffered in trailing-edge slot!
    let b_crash = Book {
        time: t0 + 100,
        bids: vec![(amount("0.04"), amount("500"))],
        asks: vec![(amount("0.05"), amount("500"))],
    };
    net.snapshot_book("77", b_crash).await?;
    net.flush_books().await?;
    // Force trailing-edge flush (as on timer expiry or graceful shutdown).
    net.flush_books_force().await?;

    let c = db::open_readonly(&path)?;
    let mut times = Vec::new();
    let mut asks = Vec::new();
    let mut q =
        c.prepare("SELECT time_ms, snapshot FROM books WHERE market='77' ORDER BY time_ms ASC")?;
    for row in q.query_map([], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?)))? {
        let (ts, snap) = row?;
        let bk: Book = serde_json::from_str(&snap)?;
        times.push(ts);
        asks.push(bk.asks[0].0);
    }
    assert!(
        times.contains(&(t0 - 5_000)),
        "B15: pinned decision evidence must survive compact pruning: {times:?}"
    );
    assert!(
        asks.contains(&amount("0.05")),
        "B15: trailing-edge crash price 0.05 inside 2s throttle must not be dropped: {asks:?}"
    );

    // The books of decisions are in the table by now, and only their times are listed.
    net.db
        .atomic(move |c| {
            for n in 1..=3 {
                c.execute(
                    "INSERT INTO books VALUES('78',?1,?1,'{}')",
                    [t0 - 10_000 * n],
                )?;
            }
            let listed = json!({"pinned_times": [t0 - 30_000, t0 - 20_000], "updated_ms": t0});
            db::put(c, "book_ev:78", &listed)
        })
        .await?;
    let latest = Book {
        time: t0,
        bids: vec![(amount("0.48"), amount("500"))],
        asks: vec![(amount("0.49"), amount("500"))],
    };
    net.snapshot_book("78", latest).await?;
    net.flush_books_force().await?;
    let mut q = c.prepare("SELECT time_ms FROM books WHERE market='78' ORDER BY time_ms")?;
    let left: Vec<i64> = q
        .query_map([], |r| r.get(0))?
        .collect::<rusqlite::Result<_>>()?;
    assert_eq!(left, [t0 - 30_000, t0 - 20_000, t0]);
    Ok(())
}

mod gas;
mod reconnect;
