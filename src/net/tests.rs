//! Loopback-only protocol tests. Every endpoint is bound to an ephemeral port on 127.0.0.1.
use super::*;
use crate::{
    config::{EXCHANGES, USDT},
    net::chain::Head,
    protocol::{Direction, FILLED, TRANSFER, keccak, topic_address},
    replay::Simulation,
    units::{Amount, hex_height},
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
        let listener = TcpListener::bind(("127.0.0.1", 0)).await?;
        let url = Url::parse(&format!("http://{}/", listener.local_addr()?))?;
        let task = tokio::spawn(async move {
            while let Ok((mut s, _)) = listener.accept().await {
                if let Ok((h, b)) = request(&mut s).await {
                    let (code, body) = f(h.lines().next().unwrap_or_default(), &b);
                    let body = body.to_string();
                    let _=s.write_all(format!("HTTP/1.1 {code} test\r\nContent-Length: {}\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n{body}",body.len()).as_bytes()).await;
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
    Ok(WebSocket::from_stream_with_extensions(
        s,
        Role::Server,
        extension,
        options,
    )?)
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
                let mut header = block(num, 1000 * num as i64);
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
    g.save(&c)?;
    exists.store(true, SeqCst);
    net.review_once().await?;
    let g = Graph::load(&c, &w)?;
    assert_eq!(g.accounts[&candidate].name, "new");
    assert!(!g.accounts[&candidate].paper_signal);
    assert_eq!(g.balances[&candidate], amount("1200"));
    assert!(!net.sync_once(10).await?);
    assert!(!net.sync_once(10).await?);
    assert_eq!(db::notifications(&c)?["queued"], 2);
    changed.store(true, SeqCst);
    assert!(net.sync_once(10).await.is_err());
    assert!(db::flag(&c, "reorg")? && db::flag(&c, "emergency")?);
    assert!(db::control(&c, db::Control::Resume).is_err());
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
    assert!(socket::connect(ws, true).await.is_err());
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

#[tokio::test]
async fn wss_fill_followed_by_confirmed_logs_executes_once_and_detects_reorg() -> Result<()> {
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
    let removed = log(12);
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
                rpc(block(number, t))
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
        cache.first_snapshot = initial.time;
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
        for i in 1..=4 {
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
        for row in [&trade, &trade, &part_a, &part_a, &part_b, &removed] {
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
        timeout(Duration::from_secs(8), net.chain_session())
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
    n.store(15, SeqCst);
    assert!(net.sync_once(1).await.is_err());
    assert!(db::flag(&c, "reorg")?);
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

#[test]
fn crypto_categories_verify_exact_symbol_interval_and_direction() -> Result<()> {
    let (cfg, _) = settings()?;
    let t = now();
    let mut category = json!({
        "marketVariant":"CRYPTO_UP_DOWN", "variantData":{"type":"CRYPTO_UP_DOWN","priceFeedSymbol":"BTCUSDT"},
        "startsAt":t-5000, "endsAt":t+295000, "isVisible":true,
        "markets":[{"id":77,"isNegRisk":false,"isYieldBearing":false,"feeRateBps":100,
           "feeExponent":1,"decimalPrecision":2,"minOrderSize":"0.01","minOrderValue":"1",
           "outcomes":[{"name":"Up","indexSet":1,"onChainId":"100"},{"name":"Down","indexSet":2,"onChainId":"200"}]}]});
    let ms = predict::category_markets(&category, &cfg, t)?;
    assert_eq!(ms.len(), 1);
    assert_eq!(ms[0].tokens["100"], Direction::U);
    assert_eq!(ms[0].valid_until, 0);
    category["variantData"]["priceFeedSymbol"] = json!("WBTCUSDT");
    assert!(predict::category_markets(&category, &cfg, t).is_err());
    category["variantData"]["priceFeedSymbol"] = json!("BTC_USD");
    category["markets"][0]["startTime"] = json!(t - 1000);
    assert!(predict::category_markets(&category, &cfg, t).is_err());
    category["markets"][0]["startTime"] = json!(t - 5000);
    category["markets"][0]["feeExponent"] = Value::Null;
    assert!(predict::category_markets(&category, &cfg, t)?.is_empty());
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
    // Block 100 is served at once, 101 after one empty answer, 102 under another hash,
    // and 103 never: the bot would have dropped its session for that one.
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
    let pushes = [
        ("sub", fill(100, 1, keccak("100"))),
        ("sub", fill(100, 2, keccak("100"))),
        ("other", fill(100, 3, keccak("100"))),
        ("sub", fill(101, 1, keccak("101"))),
        ("sub", fill(102, 1, keccak("not 102"))),
        ("sub", fill(103, 1, keccak("103"))),
        ("sub", fill(103, 2, keccak("103"))),
        ("sub", removed),
    ];
    let server = tokio::spawn(async move {
        let mut s = upgrade(&listener, false).await?;
        for (id, result) in [(1, json!("0x38")), (2, json!("sub"))] {
            let req: Value = serde_json::from_slice(s.next_frame().await?.payload())?;
            assert_eq!(req["id"], id);
            if id == 2 {
                assert_eq!(req["params"][1]["topics"], json!([*FILLED]));
            }
            s.send(Frame::text(json!({"id":id,"result":result}).to_string()))
                .await?;
        }
        for (sub, row) in pushes {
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
    assert_eq!(k["logs"], 7, "{report:#}");
    assert_eq!(k["blocks"], 3);
    assert_eq!(k["header_misses"], 1);
    assert_eq!(k["header_late"], 1);
    assert_eq!(k["hash_mismatch"], 1);
    assert_eq!(k["removed"], 1);
    assert_eq!(k["reconnects"], 0);
    let s = &report["stages"];
    // Blocks 100 to 102 were 1000, 900 and 800 ms old when their first logs arrived.
    let push = s["push"]["p50"].as_f64().unwrap();
    assert!((900.0..3000.0).contains(&push), "{push}");
    assert!(s["push"]["max"].as_f64().unwrap() >= 1000.0);
    assert_eq!(s["header"]["n"], 3);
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
    assert_eq!(s["commit"]["n"], 40);
    assert_eq!(
        (s["api"]["n"].clone(), s["api_status"].clone()),
        (json!(10), json!(200))
    );
    assert!(s["api_first"].as_f64().is_some());
    let e = &report["estimates"];
    let p50 = |v: &Value| v["p50"].as_f64().unwrap();
    let local = p50(&s["decision"]) + p50(&s["order"]) + p50(&s["commit"]);
    assert!((p50(&e["paper_buy"]) - p50(&s["ready"]) - local).abs() < 0.02);
    assert!(p50(&e["paper_sell"]) >= p50(&e["paper_buy"]));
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
        "等满 620 毫秒仍未核对成功 1 个区块",
        "第 1 次测速",
    ] {
        assert!(text.contains(part), "{part}\n{text}");
    }
    Ok(())
}
