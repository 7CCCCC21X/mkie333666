//! All HTTP calls terminate on loopback. No mainnet SDK provider, wallets or user tokens.
use super::*;
use crate::{
    config::{MULTICALL, USDT},
    engine::{
        AHEAD_BOUGHT, Ahead, Early, Engine, ExitWait, Observation, PendingExit, load_pending_exits,
    },
    net::{
        exchange::{State, signing::Signer, venue::Venue},
        http::ReadClients,
        tests::{
            Mock, amount, answered, block, local_ws, market, questions, rpc, settings, upgrade,
        },
    },
    net_pos::NetTrackState,
    protocol::TRANSFER,
    protocol::{Book, Direction, Fill, keccak},
};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use serde_json::json;
use std::sync::{
    Mutex,
    atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst},
};
use tokio::sync::Notify;
use url::Url;

#[derive(Default)]
struct Calls {
    submits: AtomicUsize,
    auth: AtomicUsize,
    cancels: AtomicUsize,
    order: Mutex<Value>,
    status: Mutex<String>,
    owner: Mutex<Option<String>>,
    open: AtomicBool,
    /// Order lookups answer 404, as for an order the venue never recorded.
    missing: AtomicBool,
    /// Fields that replace those of the venue's answer about an order. `Null` replaces the
    /// whole answer.
    answer: Mutex<Option<Value>>,
    /// The fee in shares the chain shows for a buy, if not the usual one.
    fee: Mutex<Option<Amount>>,
    /// Added to every block time, to move the chain past an order's expiration.
    clock: std::sync::atomic::AtomicI64,
    /// The book moved within the slippage: a buy gets 9.9 shares for its cost, not 10.
    fewer: AtomicBool,
    /// The book got cheaper and the venue filled the whole cost: a buy gets 12.5 shares.
    more: AtomicBool,
    slippage: Mutex<Value>,
    /// The market's speed bump in milliseconds: the venue answers a new order with the
    /// time before which it cannot be removed, as it does on up/down markets.
    locked: std::sync::atomic::AtomicI64,
    /// The block with the order's fill. Block 51 unless set.
    fill_block: std::sync::atomic::AtomicU64,
    /// When true, `/v1/orders/remove-by-hash` fails with HTTP 503 to test cancel retry.
    fail_cancel: AtomicBool,
    /// The list of the venue's answer that names the order it was asked to remove:
    /// `removed` unless set to `noop`, `pending` or `rejected`. Or the HTTP status that it
    /// answers with instead.
    removal: Mutex<String>,
    /// When true, an `OPEN` order already has 5 partially filled shares on-chain and at the venue.
    partial_open: AtomicBool,
    /// Winning shares the wallet holds, by token id. A token set to `None` cannot be read,
    /// and one that is not listed is not expected to be asked for.
    winning: Mutex<std::collections::BTreeMap<String, Option<Amount>>>,
    /// Reads of one token's share balance so far.
    share_reads: AtomicUsize,
    /// The node does not carry out a call that puts many questions.
    one_by_one: AtomicBool,
    /// The methods the node was asked for, in order.
    asked: Mutex<Vec<String>>,
    /// How many more requests the node refuses because it is asked too often.
    busy: AtomicUsize,
    /// The most blocks the node gives the logs of at once, if it has such a limit.
    narrow: std::sync::atomic::AtomicU64,
    /// The block of this height is replaced once the node has been asked for logs.
    replaced: std::sync::atomic::AtomicU64,
    /// What an order with the status `CANCELLED` had filled, if anything.
    cut: Mutex<Option<Amount>>,
    /// Buys are to come as IOC orders, which take what the book has. All or nothing if not.
    ioc: AtomicBool,
    /// The HTTP status every new order is refused with. 0 takes them.
    refuse: AtomicUsize,
    /// New orders arrive at the venue, but its answer never does.
    lost: AtomicBool,
    /// The node takes this many milliseconds to say where the tip is.
    slow: std::sync::atomic::AtomicU64,
    /// Blocks this node is behind: its tip is that much lower, it has nothing later, and its
    /// blocks are as old as that many take to be made.
    behind: std::sync::atomic::AtomicU64,
    /// The node names the tip of the others although it is behind.
    boasts: AtomicBool,
    /// How far below its tip the block stands that the node calls final. At 0 it does not
    /// know the word and says so.
    final_below: std::sync::atomic::AtomicU64,
    /// How far below the tip the wallet is read: three blocks, unless a test says otherwise.
    reads_below: std::sync::atomic::AtomicU64,
    /// What addresses hold as code, where it is not what the bot's own wallet holds.
    codes: Mutex<std::collections::BTreeMap<String, String>>,
    /// USDT that came into the bot's wallet: who sent it, the block, and how much.
    paid_in: Mutex<Vec<(String, u64, Amount)>>,
}
impl Calls {
    /// What a contract answers to a question about the bot's wallet.
    fn view(&self, asked: &str) -> Option<String> {
        let told = |n: u128| Some(format!("0x{n:064x}"));
        let selector = &asked[..10];
        if selector == &keccak("balanceOfBatch(address[],uint256[])")[..10] {
            let (up, down) = (amount("1.01").0, amount("2.02").0);
            return Some(format!("0x{:064x}{:064x}{up:064x}{down:064x}", 32, 2));
        }
        if selector == &keccak("balanceOf(address,uint256)")[..10] {
            let token = ethnum::U256::from_str_radix(&asked[74..138], 16).unwrap();
            self.share_reads.fetch_add(1, SeqCst);
            let held = self.winning.lock().unwrap();
            let held = held.get(&token.to_string()).expect("unexpected share read");
            return held.and_then(|held| told(held.0));
        }
        told(match selector {
            "0x70a08231" => amount("12.34").0,
            "0xdd62ed3e" => amount("5.1").0,
            "0xe985e9c5" => 1,
            s if s == &keccak("nonces(address)")[..10] => 55,
            _ => panic!("unexpected view call"),
        })
    }
}
async fn server(timeout: bool, calls: Arc<Calls>) -> Result<Mock> {
    Mock::start(move|line,b|{
        if let Some(method)=b["method"].as_str() {
            calls.asked.lock().unwrap().push(method.to_owned());
            if calls.busy.fetch_update(SeqCst,SeqCst,|n|n.checked_sub(1)).is_ok() {return (429,json!({}))}
        }
        let ok=|data:Value|(200,json!({"success":true,"data":data}));
        match line.split_whitespace().nth(1).unwrap_or_default(){
            "/v1/auth/message"=>ok(json!({"message":"loopback challenge"})),
            "/v1/auth"=>{
                assert!(b["message"]=="loopback challenge" && b["signature"].is_string());
                calls.auth.fetch_add(1,SeqCst);
                let payload=URL_SAFE_NO_PAD.encode(json!({"exp":now()/1000+1500}).to_string());
                ok(json!({"token":format!("local.{payload}.only")}))
            },
            "/v1/orders?status=OPEN&first=1"=>ok(if calls.open.load(SeqCst) { json!([{"id":"manual"}]) } else { json!([]) }),
            "/v1/orders"=>{
                // A sell is all or nothing, and so is a buy unless buys were set to IOC.
                let whole=b["data"]["order"]["side"]==1 || !calls.ioc.load(SeqCst);
                assert!(b["data"]["isFillOrKill"]==whole && b["data"]["selfTradePrevention"]=="CANCEL_TAKER");
                let refused=calls.refuse.load(SeqCst);
                if refused!=0{return(refused as u16,json!({"success":false}))}
                calls.submits.fetch_add(1,SeqCst);
                *calls.slippage.lock().unwrap()=b["data"]["slippageBps"].clone();
                let mut order=b["data"]["order"].clone();
                order.as_object_mut().unwrap().remove("signature");
                *calls.order.lock().unwrap()=order.clone();
                let mut placed=json!({"orderId":"local","orderHash":order["hash"]});
                let locked=calls.locked.load(SeqCst);
                if locked>0{
                    placed["removalLockedUntil"]=json!(chrono::DateTime::from_timestamp_millis(now()+locked).unwrap()
                        .to_rfc3339_opts(chrono::SecondsFormat::Millis,true));
                }
                if timeout||calls.lost.load(SeqCst){(408,json!({}))}else{ok(placed)}
            },
            "/v1/orders/remove-by-hash"=>{
                let hash = calls.order.lock().unwrap()["hash"].clone();
                assert!(b["data"]["hashes"]==json!([hash]));
                calls.cancels.fetch_add(1,SeqCst);
                if calls.fail_cancel.load(SeqCst) {
                    (503, json!({"success": false}))
                } else {
                    let mut answer = json!({"success": true, "removed": [], "noop": []});
                    let list = calls.removal.lock().unwrap().clone();
                    if let Ok(code)=list.parse::<u16>() {return (code,json!({"success":false}))}
                    answer[if list.is_empty() { "removed" } else { list.as_str() }] = json!([hash]);
                    (200, answer)
                }
            },
            s if s.starts_with("/v1/orders/0x") && calls.missing.load(SeqCst)=>(404,json!({})),
            s if s.starts_with("/v1/orders/0x")=>{
                let order=calls.order.lock().unwrap().clone();
                let status=calls.status.lock().unwrap().clone();
                let filled_str: String = match status.as_str() {
                    "FILLED" if order["side"] == 1 => order["makerAmount"]
                        .as_str()
                        .unwrap_or("10000000000000000000")
                        .to_owned(),
                    "FILLED" if calls.fewer.load(SeqCst) => "9900000000000000000".to_owned(),
                    "FILLED" if calls.more.load(SeqCst) => "12500000000000000000".to_owned(),
                    "FILLED" => "10000000000000000000".to_owned(),
                    "OPEN" if calls.partial_open.load(SeqCst) => "5000000000000000000".to_owned(),
                    "CANCELLED" => calls.cut.lock().unwrap().map_or(0, |qty| qty.0).to_string(),
                    _ => "0".to_owned(),
                };
                let mut data=json!({"marketId":77,"strategy":"MARKET","order":order,"status":status,
                  "amountFilled":filled_str});
                match &*calls.answer.lock().unwrap(){
                    None=>{},
                    Some(Value::Object(fields))=>for (k,v) in fields{data[k]=v.clone()},
                    Some(other)=>data=other.clone(),
                }
                ok(data)
            },
            "/" if b["method"]=="eth_getBlockByNumber" && b["params"][0]=="finalized"=>{
                let below=calls.final_below.load(SeqCst);
                if below==0 {
                    return (200,json!({"jsonrpc":"2.0","id":1,"error":{"code":-32602,"message":"invalid argument 0"}}));
                }
                rpc(block(0x36-calls.behind.load(SeqCst)-below,now()+calls.clock.load(SeqCst)))
            },
            "/" if b["method"]=="eth_getBlockByNumber"=>{
                let n=hex_height(&scalar(&b["params"][0]).unwrap()).unwrap();
                let behind=calls.behind.load(SeqCst);
                if behind>0 && n>0x36-behind {return rpc(Value::Null)}
                let mut header=block(n,now()+calls.clock.load(SeqCst)-450*behind as i64);
                if n==calls.replaced.load(SeqCst) && calls.asked.lock().unwrap().iter().any(|m|m=="eth_getLogs") {
                    header["hash"]=json!(keccak("another block"));
                }
                rpc(header)
            },
            "/" if b["method"]=="eth_chainId"=>rpc(json!("0x38")),
            "/" if b["method"]=="eth_blockNumber"=>{
                std::thread::sleep(Duration::from_millis(calls.slow.load(SeqCst)));
                let behind=if calls.boasts.load(SeqCst){0}else{calls.behind.load(SeqCst)};
                rpc(json!(format!("0x{:x}",0x36-behind)))
            },
            "/" if b["method"]=="eth_getCode"=>{
                let of=b["params"][0].as_str().unwrap().to_ascii_lowercase();
                if let Some(code)=calls.codes.lock().unwrap().get(&of) {return rpc(json!(code))}
                rpc(json!(if calls.owner.lock().unwrap().is_some(){"0x6012"}else{"0x"}))
            },
            "/" if b["method"]=="eth_call"=>{
                let behind=calls.behind.load(SeqCst);
                if behind>0 && hex_height(b["params"][1].as_str().unwrap()).unwrap()>0x36-behind {
                    return (200,json!({"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"header not found"}}));
                }
                let selector=&b["params"][0]["data"].as_str().unwrap()[..10];
                if selector==&keccak("ecdsaValidatorStorage(address)")[..10] {
                    assert_eq!(b["params"][0]["to"],crate::net::exchange::signing::VALIDATOR);
                    return rpc(json!(topic_address(calls.owner.lock().unwrap().as_ref().unwrap())));
                }
                let at=0x36-behind-match calls.reads_below.load(SeqCst){0=>3,below=>below};
                assert_eq!(b["params"][1],format!("0x{at:x}"));
                let (to,data)=(b["params"][0]["to"].as_str().unwrap(),b["params"][0]["data"].as_str().unwrap());
                let answer=if to!=MULTICALL {
                    calls.view(data)
                } else if calls.one_by_one.load(SeqCst) {
                    None
                } else {
                    // One question without an answer leaves all of them without.
                    let found:Option<Vec<_>>=questions(data).iter().map(|(_,asked)|calls.view(asked)).collect();
                    found.map(|found|answered(at,&found))
                };
                match answer {
                    Some(data)=>rpc(json!(data)),
                    None=>(200,json!({"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"execution reverted"}})),
                }
            },
            "/" if b["method"]=="eth_getLogs" && b["params"][0]["topics"][0]==json!(*TRANSFER)=>{
                // What came into the wallet, as the wallet check asks for it.
                let filter=&b["params"][0];
                assert!(filter["address"]==USDT && filter["topics"][1].is_null());
                let asked=|k:&str|hex_height(filter[k].as_str().unwrap()).unwrap();
                let paid=calls.paid_in.lock().unwrap();
                let logs:Vec<Value>=paid.iter().enumerate()
                    .filter(|(_,(_,n,_))|(asked("fromBlock")..=asked("toBlock")).contains(n))
                    .map(|(i,(from,n,amount))|json!({
                        "address":USDT,"blockNumber":format!("0x{n:x}"),"blockHash":keccak(n.to_string()),
                        "blockTimestamp":format!("0x{:x}",now()/1000),"logIndex":format!("0x{i:x}"),
                        "transactionHash":keccak(format!("paid in {i}")),"removed":false,
                        "topics":[*TRANSFER,topic_address(from),filter["topics"][2]],
                        "data":format!("0x{:064x}",amount.0),
                    })).collect();
                rpc(json!(logs))
            },
            "/" if b["method"]=="eth_getLogs"=>{
                let o=calls.order.lock().unwrap();
                let filter=&b["params"][0];
                // It has nothing of any other order.
                if filter["topics"][1]!=o["hash"] {return rpc(json!([]))}
                let status = calls.status.lock().unwrap().clone();
                let partial = status == "OPEN" && calls.partial_open.load(SeqCst);
                let cut = calls.cut.lock().unwrap().filter(|_| status == "CANCELLED");
                if status != "FILLED" && !partial && cut.is_none() {return rpc(json!([]))}
                let n=match calls.fill_block.load(SeqCst){0=>51,n=>n};
                let asked=|k:&str|hex_height(filter[k].as_str().unwrap()).unwrap();
                let most=calls.narrow.load(SeqCst);
                if most>0 && asked("toBlock")-asked("fromBlock")>=most {
                    return (200,json!({"jsonrpc":"2.0","id":1,"error":{"code":-32602,"message":"block range too large"}}));
                }
                // A node that is behind leaves out what it has not seen, without a word.
                let behind=calls.behind.load(SeqCst);
                if behind>0 && n>0x36-behind {return rpc(json!([]))}
                if !(asked("fromBlock")..=asked("toBlock")).contains(&n) {return rpc(json!([]))}
                let token=o["tokenId"].as_str().unwrap().parse::<ethnum::U256>().unwrap();
                let is_sell = o["side"] == 1;
                let data = if is_sell {
                    let shares: u128 = o["makerAmount"]
                        .as_str()
                        .and_then(|s| s.parse().ok())
                        .unwrap_or(amount("10").0);
                    let shares = cut.map_or(shares, |qty| qty.0);
                    let proceeds = shares / 100 * 48; // exact 0.48 bid fill
                    let fee = amount("0.01").0;
                    format!("0x{token:064x}{:064x}{shares:064x}{proceeds:064x}{fee:064x}", 0u8)
                } else {
                    let (cost, shares, fee) = if partial {
                        (amount("2.5").0, amount("5").0, amount("0.015").0)
                    } else if let Some(qty) = cut {
                        // At the book's 0.5 a share, and the same part of them as the fee.
                        (qty.0 / 2, qty.0, qty.0 * 3 / 1000)
                    } else {
                        let shares=if calls.fewer.load(SeqCst){"9.9"}else if calls.more.load(SeqCst){"12.5"}else{"10"};
                        (amount("5").0, amount(shares).0, amount("0.03").0)
                    };
                    let fee = calls.fee.lock().unwrap().map_or(fee, |fee| fee.0);
                    format!("0x{:064x}{token:064x}{cost:064x}{shares:064x}{fee:064x}", 0u8)
                };
                let log=json!({"address":filter["address"],"transactionHash":keccak(if is_sell { "own-sell-fill" } else { "own-fill" }),"blockHash":keccak(n.to_string()),
                   "blockNumber":format!("0x{n:x}"),"logIndex":if is_sell { "0x7" } else { "0x6" },"topics":[*FILLED,o["hash"],filter["topics"][2],topic_address(filter["address"].as_str().unwrap())],
                   "data":data});
                rpc(json!([log,log]))
            },
            _=>(404,json!({}))
        }
    }).await
}

/// Runs the cases at the same time, each on a thread of its own. Their ledgers are written
/// where the case stands: with all of them on one thread, a slow disk held up the loopback
/// answers of the others until one of their requests gave up. `name` is what a case that
/// fails is called.
fn side_by_side<T, F>(cases: &[T], name: fn(&T) -> String, case: fn(T) -> F) -> Result<()>
where
    T: Copy + Send + 'static,
    F: Future<Output = Result<()>> + 'static,
{
    let run = |&one: &T| {
        std::thread::spawn(move || {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()?
                .block_on(case(one))
        })
    };
    let threads = cases.iter().map(run).collect::<Vec<_>>();
    for (one, thread) in cases.iter().zip(threads) {
        match thread.join() {
            Ok(r) => r.with_context(|| name(one))?,
            Err(panic) => std::panic::resume_unwind(panic),
        }
    }
    Ok(())
}

struct TestRun {
    _server: Mock,
    _area: tempfile::TempDir,
    calls: Arc<Calls>,
    net: Network,
    x: Arc<Exchange>,
    path: std::path::PathBuf,
}
impl TestRun {
    async fn init(timeout: bool) -> Result<Self> {
        Self::init_after(timeout, None).await
    }
    /// Like `init`. The node `first`, if there is one, is asked before the usual one.
    async fn init_after(timeout: bool, first: Option<Url>) -> Result<Self> {
        let calls = Arc::new(Calls::default());
        *calls.status.lock().unwrap() = "FILLED".to_owned();
        let srv = server(timeout, calls.clone()).await?;
        let signer = Signer::ephemeral(false)?;
        let x = Arc::new(Exchange {
            api: Venue::local(signer, srv.url.join("v1/")?)?,
            wake: Notify::new(),
            recheck: Notify::new(),
            to_send: AtomicBool::new(false),
            sends: Default::default(),
            news: AtomicBool::new(false),
            lease_id: None,
            reconcile_only: false,
        });
        let (mut cfg, mut w) = settings()?;
        cfg.book_age = 15000;
        cfg.expiry = 15000;
        w.live_allowlist = vec![w.accounts[0].address.clone()];
        let area = tempfile::tempdir()?;
        let path = area.path().join("isolated.sqlite");
        let c = db::open(&path)?;
        for flag in ["live", "funds_ready", "wallet_ready"] {
            db::put(&c, flag, &true)?;
        }
        db::put(&c, "executor", &x.api.signer.wallet)?;
        db::put(&c, follow::IN_FORCE, &w.live_allowlist)?;
        db::put(
            &c,
            "head",
            &Head {
                height: 51,
                hash: keccak("51"),
                time: now(),
            },
        )?;
        let nodes = first.into_iter().chain([srv.url.clone()]).collect();
        let rpc = ReadClients::local_nodes(nodes, vec![Url::parse("ws://127.0.0.1:1/")?])?;
        let mut net = Network::new(&path, cfg.clone(), w.clone(), rpc, vec![])?;
        net.engine = Arc::new(Engine::execution(&cfg, &w, x.clone()));
        Ok(Self {
            _server: srv,
            _area: area,
            calls,
            net,
            x,
            path,
        })
    }
    fn plan(&self, limit: Amount) -> Result<Option<String>> {
        self.buy(0, limit)
    }
    /// The account's buy number `n`, from 0, as a wave of its own. Our order for it has all
    /// it needs.
    fn buy(&self, n: u64, limit: Amount) -> Result<Option<String>> {
        let listed = self.net.cache.try_read()?.markets.get("77").cloned();
        self.buy_in(listed.map_or_else(market, Ok)?, n, limit)
    }
    /// The same in the market `m`.
    fn buy_in(&self, mut m: Market, n: u64, limit: Amount) -> Result<Option<String>> {
        let mut c = db::open(&self.path)?;
        m.valid_until = m.end;
        let t = now();
        let mut tag = String::new();
        if n > 0 {
            tag = format!(":{n}");
            c.execute("DELETE FROM kv WHERE key LIKE 'win:%'", [])?;
            for flag in ["funds_ready", "wallet_ready"] {
                db::put(&c, flag, &true)?;
            }
        }
        let f = Fill {
            id: format!("own:test{tag}"),
            wallet: self.net.watch.accounts[0].address.clone(),
            side: Side::Buy,
            qty: amount("1000"),
            market: m.id.clone(),
            block: 45,
            index: 3 + n,
            time: t,
            fee: ZERO,
            fee_in_cash: false,
            taker: true,
            tx: keccak(format!("trade{tag}")),
            hash: keccak(format!("source{tag}")),
            dir: Direction::U,
            cash: amount("500"),
        };
        let b = Book {
            time: t,
            asks: vec![(amount("0.5"), amount("50"))],
            bids: vec![(amount("0.48"), amount("50"))],
        };
        {
            let mut cache = self.net.cache.try_write()?;
            cache.install(m.clone())?;
            cache.book(&m.id, b.clone());
        }
        let ob = Observation {
            fill: &f,
            market: &m,
            book: Some(&b),
            observed: t,
            now: t,
            history: false,
        };
        let state = State {
            time: t,
            height: 50,
            cash: amount("50"),
            allowance: limit,
            can_sell: true,
            up: ZERO,
            down: ZERO,
            nonce: "0".into(),
            orders_clear: true,
        };
        db::put(&c, &format!("funds:{}", m.id), &state)?;
        db::put(&c, "execution_cash", &state.cash)?;
        db::write(&mut c, |c| Ok(self.net.engine.ingest(c, ob, &f)?.intent))
    }
    /// The next confirmed block lies past the expiration of an order signed now, plus the
    /// margin.
    fn pass_expiration(&self, c: &Connection) -> Result<()> {
        self.calls.clock.store(PAST, SeqCst);
        let next = Head {
            height: 52,
            hash: keccak("52"),
            time: now(),
        };
        db::put(c, "head", &next)
    }
    /// A sent order that the venue shows as open and that waits for a result for longer
    /// than a pending answer may take. 5 of its 10 shares are filled on chain if `partly`.
    async fn waiting(&self, partly: bool) -> Result<(Connection, String)> {
        *self.calls.status.lock().unwrap() = "OPEN".to_owned();
        self.calls.partial_open.store(partly, SeqCst);
        let h = self.plan(amount("10"))?.unwrap();
        self.x.dispatch(&self.net, &self.take()?.unwrap()).await?;
        let c = db::open(&self.path)?;
        age(&c, &h, self.net.cfg.reconcile_ms + 1)?;
        Ok((c, h))
    }
    fn take(&self) -> Result<Option<Job>> {
        // As the order loop does before it looks for orders.
        self.x.to_send.store(false, SeqCst);
        // New connection mimics a new process observing a durable dispatch marker.
        let mut f = db::open(&self.path)?;
        db::write(&mut f, |c| claim(c, &self.net.cfg, now()))
    }
}
/// Milliseconds after which the signature of an order signed now has expired, with the margin.
const PAST: i64 = 1000 * (300 + EXPIRY_MARGIN_S + 5);
/// Lets `ms` pass for a sent order: its send time and speed bump end move into the past.
fn age(c: &Connection, hash: &str, ms: i64) -> Result<()> {
    let k = format!("job:{hash}");
    let mut sub = db::get::<Submission>(c, &k)?.context("no order")?;
    sub.attempted = sub.attempted.map(|t| t - ms);
    sub.locked_until = sub.locked_until.map(|t| t - ms);
    db::put(c, &k, &sub)
}
#[tokio::test]
async fn timeout_then_confirmed_on_chain_never_resubmits_after_restart() -> Result<()> {
    let t = TestRun::init(true).await?;
    let hash = t.plan(amount("50"))?.unwrap();
    let j = t.take()?.unwrap();
    assert!(j.send);
    // Claiming writes nothing. The send marker is committed with the last checks.
    let copy = t.take()?.unwrap();
    assert!(copy.send && copy.submission.attempted.is_none());
    assert!(t.x.dispatch(&t.net, &j).await.is_err());
    // A copy claimed before the request went out cannot send it again.
    t.x.dispatch(&t.net, &copy).await?;
    assert_eq!(t.calls.submits.load(SeqCst), 1);
    let c = db::open(&t.path)?;
    assert_eq!(Intent::by_hash(&c, &hash)?.unwrap().status, Status::Unknown);
    assert!(db::pending(&c, None)? && db::flag(&c, "pause")?);
    let j = t.take()?.unwrap();
    assert!(!j.send);
    t.x.poll(&t.net, &j).await?;
    assert!(t.take()?.is_none());
    assert_eq!(Intent::by_hash(&c, &hash)?.unwrap().status, Status::Filled);
    // The wallet check runs again at once, and knows how far our fills are confirmed.
    let woken = tokio::time::timeout(Duration::from_millis(50), t.x.recheck.notified());
    assert!(woken.await.is_ok());
    assert_eq!(db::get::<u64>(&c, "proof_height:77")?, Some(51));
    assert_eq!(
        Portfolio::load(&c, &t.net.cfg, now())?.positions["77"].qty,
        amount("9.97")
    );
    assert_eq!(t.calls.submits.load(SeqCst), 1);
    assert_eq!(t.calls.auth.load(SeqCst), 1);
    assert_eq!(
        c.query_row("SELECT count(*) FROM raw WHERE source='own'", [], |r| r
            .get::<_, i64>(0))?,
        1
    );
    assert_eq!(
        c.query_row(
            "SELECT count(*) FROM kv WHERE value LIKE '%signature%'",
            [],
            |r| r.get::<_, i64>(0)
        )?,
        0
    );
    Ok(())
}
/// A fill of ours was read up to a block that is not on the chain any more. While the
/// confirmed scan still relies on replaced blocks too, the order waits. Once the scan stands
/// on the chain again, the fills of that order are read anew from where it was signed, and
/// nothing else is touched.
#[tokio::test]
async fn a_replaced_block_makes_the_fills_of_its_order_read_again() -> Result<()> {
    let t = TestRun::init(false).await?;
    *t.calls.status.lock().unwrap() = "OPEN".to_owned();
    t.calls.partial_open.store(true, SeqCst);
    let hash = t.plan(amount("10"))?.unwrap();
    t.x.dispatch(&t.net, &t.take()?.unwrap()).await?;
    t.x.poll(&t.net, &t.take()?.unwrap()).await?;
    let c = db::open(&t.path)?;
    let credited = || Ok::<_, anyhow::Error>(Intent::by_hash(&c, &hash)?.unwrap().filled.qty);
    assert_eq!(credited()?, amount("5"));
    let key = format!("proof:{hash}");
    let proof = || Ok::<_, anyhow::Error>(db::get::<Evidence>(&c, &key)?.unwrap());
    let own = || {
        let rows = "SELECT id FROM raw WHERE source='own' ORDER BY id";
        c.prepare(rows)?
            .query_map([], |r| r.get::<_, String>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()
    };
    let (read, before) = (proof()?, own()?);
    assert_eq!((read.receipt.qty, before.len()), (amount("5"), 1));
    // A fill of another order, whose id sorts next to these.
    db::raw(&c, "own", &format!("{hash}x:other"), now(), &json!({}))?;
    let replaced = Head {
        height: 51,
        hash: keccak("replaced"),
        time: now(),
    };
    let put_proof = |checkpoint: &Head| {
        let checkpoint = Some(checkpoint.clone());
        let receipt = read.receipt.clone();
        db::put(
            &c,
            &key,
            &Evidence {
                checkpoint,
                receipt,
            },
        )
    };
    // The scan has not noticed yet: its last block is the replaced one as well.
    let head = db::get::<Head>(&c, "head")?.unwrap();
    put_proof(&replaced)?;
    db::put(&c, "head", &replaced)?;
    let e = t.x.poll(&t.net, &t.take()?.unwrap()).await.unwrap_err();
    assert!(e.to_string().contains("区块头变化"), "{e}");
    assert_eq!(proof()?.checkpoint.unwrap().hash, replaced.hash);
    assert_eq!(own()?.len(), 2);
    // It has started again from a block that stands.
    db::put(&c, "head", &head)?;
    t.x.poll(&t.net, &t.take()?.unwrap()).await?;
    let read = proof()?;
    assert_eq!(read.checkpoint.unwrap().hash, keccak("51"));
    assert_eq!((read.receipt.qty, credited()?), (amount("5"), amount("5")));
    let mut rows = before;
    rows.push(format!("{hash}x:other"));
    rows.sort();
    assert_eq!(own()?, rows);
    let restarts = "SELECT count(*) FROM audit WHERE kind='proof_restarted'";
    assert_eq!(c.query_row(restarts, [], |r| r.get::<_, i64>(0))?, 1);
    for flag in ["reorg", "emergency", "pause", "lock:77"] {
        assert!(!db::flag(&c, flag)?, "{flag}");
    }
    Ok(())
}
/// The leader paid 0.5, so the limit is 0.51 and the order may take up to 196 basis
/// points of slippage. The book moved before it matched: the same 5 USDT bought 9.9
/// shares instead of 10, still above the signed minimum. That is a fill.
#[tokio::test]
async fn a_buy_that_got_fewer_shares_within_its_slippage_is_filled() -> Result<()> {
    let t = TestRun::init(false).await?;
    t.calls.fewer.store(true, SeqCst);
    let hash = t.plan(amount("50"))?.unwrap();
    let j = t.take()?.unwrap();
    t.x.dispatch(&t.net, &j).await?;
    assert_eq!(*t.calls.slippage.lock().unwrap(), "196");
    assert_eq!(
        t.calls.order.lock().unwrap()["takerAmount"],
        amount("9.804").0.to_string()
    );
    let j = t.take()?.unwrap();
    t.x.poll(&t.net, &j).await?;
    let c = db::open(&t.path)?;
    assert_eq!(Intent::by_hash(&c, &hash)?.unwrap().status, Status::Filled);
    assert_eq!(
        Portfolio::load(&c, &t.net.cfg, now())?.positions["77"].qty,
        amount("9.87")
    );
    assert!(!db::pending(&c, None)? && !db::flag(&c, "pause")?);
    Ok(())
}
/// The interface description has the venue buy the number of shares planned, for less when
/// the book got cheaper. Should it spend the whole cost at the better price instead, the
/// order is a fill all the same, booked as the chain has it, and its result says how many
/// shares more than planned it brought. A fill as planned, or one of fewer shares, does not.
#[tokio::test]
async fn a_buy_that_got_more_shares_than_planned_says_so_with_its_result() -> Result<()> {
    for (more, fewer) in [(true, false), (false, false), (false, true)] {
        let t = TestRun::init(false).await?;
        t.calls.more.store(more, SeqCst);
        t.calls.fewer.store(fewer, SeqCst);
        let hash = t.plan(amount("50"))?.unwrap();
        t.x.dispatch(&t.net, &t.take()?.unwrap()).await?;
        t.x.poll(&t.net, &t.take()?.unwrap()).await?;
        let c = db::open(&t.path)?;
        let i = Intent::by_hash(&c, &hash)?.unwrap();
        assert_eq!(i.status, Status::Filled);
        // The cost is the 5 USDT that were signed, whatever number of shares it bought.
        assert_eq!(i.filled.cash, amount("5"));
        let text = told(&c, RESULT)?;
        assert_eq!(text.len(), 1, "{text:?}");
        let line = "\n⚠️ 成交 12.5 份，比下单时计划的 10 份多 2.5 份：\
                    成交价比下单时的盘口低。花的钱没有超过本单金额";
        assert_eq!(text[0].contains(line), more, "{more} {fewer}: {text:?}");
        assert_eq!(text[0].contains("比下单时计划的"), more, "{text:?}");
        if more {
            let held = Portfolio::load(&c, &t.net.cfg, now())?.positions["77"].qty;
            assert_eq!(held, amount("12.47"));
            assert!(!db::pending(&c, None)? && !db::flag(&c, "pause")?);
        }
    }
    Ok(())
}
/// What is no more than rounding is not told, nor is anything about a sale.
#[test]
fn shares_within_rounding_of_the_plan_are_not_told_as_more() -> Result<()> {
    let buy: Plan = serde_json::from_value(json!({
        "wallet": "", "token": "1", "exchange": "", "salt": 1, "maker": "5", "taker": "9.8",
        "amount": "10", "price": "0.5", "expiration": 0, "nonce": "0", "fee_rate_bps": 0,
        "buy": true,
    }))?;
    assert_eq!(buy.most(), amount("10"));
    for (got, told) in [
        ("9.9", false),
        ("10", false),
        ("10.000000000000000003", false),
        // Half a percent of the 10 planned is not told. A hair above it is.
        ("10.05", false),
        ("10.050000000000000001", true),
        ("12.5", true),
    ] {
        assert_eq!(
            !more_than_planned(&buy, amount(got)).is_empty(),
            told,
            "{got}"
        );
    }
    // A small order: 0.01 share is not told even where it is more than half a percent.
    let small = Plan {
        maker: amount("0.5"),
        amount: ONE,
        ..buy.clone()
    };
    assert_eq!(small.most(), ONE);
    assert_eq!(more_than_planned(&small, amount("1.009")), "");
    assert_ne!(more_than_planned(&small, amount("1.01")), "");
    let sale = Plan { buy: false, ..buy };
    assert_eq!(more_than_planned(&sale, amount("12.5")), "");
    Ok(())
}
#[tokio::test]
async fn acceptance_is_not_a_fill_cancel_only_bot_hash_even_when_stopped() -> Result<()> {
    let t = TestRun::init(false).await?;
    *t.calls.status.lock().unwrap() = "OPEN".to_owned();
    let hash = t.plan(amount("10"))?.unwrap();
    let j = t.take()?.unwrap();
    t.x.dispatch(&t.net, &j).await?;
    let c = db::open(&t.path)?;
    assert_eq!(Intent::by_hash(&c, &hash)?.unwrap().status, Status::Pending);
    assert!(Portfolio::load(&c, &t.net.cfg, now())?.positions.is_empty());
    db::control(&c, db::Control::Emergency)?;
    // Just sent, an open order may still be on its way to the book.
    t.x.poll(&t.net, &t.take()?.unwrap()).await?;
    assert_eq!(t.calls.cancels.load(SeqCst), 0);
    // Still open once it had its time: it rests on the book. Removed once.
    age(&c, &hash, OPEN_GRACE_MS)?;
    for _ in 0..2 {
        t.x.poll(&t.net, &t.take()?.unwrap()).await?;
    }
    assert_eq!(t.calls.cancels.load(SeqCst), 1);
    *t.calls.status.lock().unwrap() = "CANCELLED".to_owned();
    t.x.poll(&t.net, &t.take()?.unwrap()).await?;
    assert!(db::pending(&c, None)?);
    t.x.poll(&t.net, &t.take()?.unwrap()).await?;
    assert!(db::pending(&c, None)?, "没有更新确认区块时不能释放预算");
    // Advance the mock block clock relative to the first cancellation observation.
    let key = format!("terminal:{hash}");
    let (state, qty, _) = db::get::<(String, Amount, i64)>(&c, &key)?.unwrap();
    db::put(&c, &key, &(state, qty, now() - 10_000))?;
    t.x.poll(&t.net, &t.take()?.unwrap()).await?;
    assert_eq!(
        Intent::by_hash(&c, &hash)?.unwrap().status,
        Status::Cancelled
    );
    assert!(t.take()?.is_none());
    assert!(db::flag(&c, "emergency")?);
    Ok(())
}
/// Up/down markets hold a new order before it can match: here 5 s. Meanwhile, and for a
/// moment after, the venue shows it as open. That is no resting order to remove, and no
/// reason to stop opening. It was one on 2026-12-18: the first lookup came within the
/// 150 ms the venue held the order, and opening stayed paused after it filled.
#[tokio::test]
async fn an_order_held_by_the_speed_bump_shows_open_without_a_pause() -> Result<()> {
    let t = TestRun::init(false).await?;
    t.calls.locked.store(5000, SeqCst);
    *t.calls.status.lock().unwrap() = "OPEN".to_owned();
    let hash = t.plan(amount("10"))?.unwrap();
    let j = t.take()?.unwrap();
    let before = now();
    t.x.dispatch(&t.net, &j).await?;
    let c = db::open(&t.path)?;
    let sub = db::get::<Submission>(&c, &format!("job:{hash}"))?.unwrap();
    let (sent, until) = (sub.attempted.unwrap(), sub.locked_until.unwrap());
    assert!(sent >= before && (sent + 5000..=now() + 5000).contains(&until));
    // Held, then just reached the book.
    let mut aged = 0;
    for total in [0, 4000, 7000] {
        age(&c, &hash, total - aged)?;
        aged = total;
        t.x.poll(&t.net, &t.take()?.unwrap()).await?;
        assert_eq!(t.calls.cancels.load(SeqCst), 0, "{total}");
        assert!(!db::flag(&c, "pause")?, "{total}");
        assert_eq!(Intent::by_hash(&c, &hash)?.unwrap().status, Status::Pending);
    }
    // It matched in the next block.
    *t.calls.status.lock().unwrap() = "FILLED".to_owned();
    t.calls.fill_block.store(52, SeqCst);
    db::put(
        &c,
        "head",
        &Head {
            height: 52,
            hash: keccak("52"),
            time: now(),
        },
    )?;
    t.x.poll(&t.net, &t.take()?.unwrap()).await?;
    assert_eq!(Intent::by_hash(&c, &hash)?.unwrap().status, Status::Filled);
    assert!(!db::flag(&c, "pause")? && t.calls.cancels.load(SeqCst) == 0);
    // Still open 3 s after the hold ended, an order rests: removed once, opening paused.
    let t = TestRun::init(false).await?;
    t.calls.locked.store(5000, SeqCst);
    *t.calls.status.lock().unwrap() = "OPEN".to_owned();
    let hash = t.plan(amount("10"))?.unwrap();
    t.x.dispatch(&t.net, &t.take()?.unwrap()).await?;
    let c = db::open(&t.path)?;
    age(&c, &hash, 5000 + OPEN_GRACE_MS + 500)?;
    for _ in 0..2 {
        t.x.poll(&t.net, &t.take()?.unwrap()).await?;
    }
    assert_eq!(t.calls.cancels.load(SeqCst), 1);
    assert!(db::flag(&c, "pause")?);
    Ok(())
}
#[test]
fn an_open_order_rests_only_after_its_hold_and_a_grace() {
    let sent = 1_000_000;
    // No hold: open 3 s after sending.
    assert!(!rests(sent, None, sent + OPEN_GRACE_MS - 1));
    assert!(rests(sent, None, sent + OPEN_GRACE_MS));
    // A hold of 150 ms, as on up/down markets.
    let held = sent + 150;
    assert!(!rests(sent, Some(held), held + OPEN_GRACE_MS - 1));
    assert!(rests(sent, Some(held), held + OPEN_GRACE_MS));
    // A venue clock behind ours: the hold ended before we sent.
    assert!(!rests(sent, Some(sent - 5000), sent + OPEN_GRACE_MS - 1));
    assert!(rests(sent, Some(sent - 5000), sent + OPEN_GRACE_MS));
    // A hold far ahead counts for 10 s at most.
    for far in [sent + 3_600_000, i64::MAX] {
        assert!(!rests(
            sent,
            Some(far),
            sent + HOLD_MAX_MS + OPEN_GRACE_MS - 1
        ));
        assert!(rests(sent, Some(far), sent + HOLD_MAX_MS + OPEN_GRACE_MS));
    }
}
#[tokio::test]
async fn no_allowance_no_signature_and_stop_before_dispatch_voids_intent() -> Result<()> {
    let t = TestRun::init(false).await?;
    assert!(t.plan(ZERO)?.is_none());
    assert!(t.take()?.is_none());
    assert_eq!(t.calls.auth.load(SeqCst), 0);
    let t = TestRun::init(false).await?;
    let h = t.plan(amount("5"))?.unwrap();
    let c = db::open(&t.path)?;
    db::control(&c, db::Control::Emergency)?;
    assert!(t.take()?.is_none());
    assert_eq!(Intent::by_hash(&c, &h)?.unwrap().status, Status::Cancelled);
    assert_eq!(t.calls.submits.load(SeqCst), 0);
    Ok(())
}

#[tokio::test]
async fn changes_after_reservation_abort_before_post_and_repeat_dispatch_is_inert() -> Result<()> {
    for reason in ["emergency", "market", "book", "account", "none"] {
        let t = TestRun::init(false).await?;
        let h = t.plan(amount("10"))?.unwrap();
        let j = t.take()?.unwrap();
        let c = db::open(&t.path)?;
        match reason {
            "emergency" => db::control(&c, db::Control::Emergency)?,
            "market" => {
                t.net
                    .cache
                    .write()
                    .await
                    .markets
                    .get_mut("77")
                    .unwrap()
                    .fee_rate_bps += 1
            }
            "book" => t.net.cache.write().await.books.clear(),
            "account" => db::put(&c, "funds_ready", &false)?,
            _ => {}
        }
        t.x.dispatch(&t.net, &j).await?;
        t.x.dispatch(&t.net, &j).await?;
        let status = Intent::by_hash(&c, &h)?.unwrap().status;
        if reason == "none" {
            assert_eq!(status, Status::Pending);
            assert_eq!(t.calls.submits.load(SeqCst), 1);
        } else {
            assert_eq!(status, Status::Cancelled);
            assert_eq!(t.calls.submits.load(SeqCst), 0);
            assert_eq!(db::flag(&c, "pause")?, reason == "emergency", "{reason}");
        }
    }
    Ok(())
}

#[tokio::test]
async fn a_book_stamped_up_to_a_second_ahead_still_passes_the_check_before_signing() -> Result<()> {
    // The venue's clock may run ahead of ours.
    for (ahead, sent) in [(CLOCK_SKEW_MS - 100, 1), (CLOCK_SKEW_MS + 500, 0)] {
        let t = TestRun::init(false).await?;
        let h = t.plan(amount("10"))?.unwrap();
        {
            let mut cache = t.net.cache.write().await;
            let mut b = cache.books["77"].clone();
            b.time = now() + ahead;
            assert!(cache.book("77", b));
        }
        let j = t.take()?.unwrap();
        t.x.dispatch(&t.net, &j).await?;
        assert_eq!(t.calls.submits.load(SeqCst), sent, "{ahead} ms");
        let c = db::open(&t.path)?;
        let status = Intent::by_hash(&c, &h)?.unwrap().status;
        assert_eq!(status == Status::Cancelled, sent == 0, "{ahead} ms");
    }
    Ok(())
}

#[tokio::test]
async fn wallet_owner_collateral_and_manual_orders_are_checked_read_only() -> Result<()> {
    let t = TestRun::init(false).await?;
    let c = db::open(&t.path)?;
    t.x.verify_owner(&t.net.http).await?;
    t.x.snapshot(&t.net, vec![market()?]).await?;
    let state = db::get::<State>(&c, "funds:77")?.unwrap();
    assert!(db::flag(&c, "funds_ready")? && state.can_sell && state.orders_clear);
    assert_eq!(state.height, 51);
    assert_eq!(state.allowance, amount("5.1"));
    assert_eq!(state.cash, amount("12.34"));
    assert_eq!(state.up, amount("1.01"));
    assert_eq!(state.down, amount("2.02"));
    assert_eq!(state.nonce, "55");
    t.calls.open.store(true, SeqCst);
    t.x.snapshot(&t.net, vec![market()?]).await?;
    assert!(!db::flag(&c, "funds_ready")?);
    let signer = Signer::ephemeral(true)?;
    *t.calls.owner.lock().unwrap() = Some(signer.owner.clone());
    assert!(t.x.verify_owner(&t.net.http).await.is_err());
    let smart = Exchange {
        api: Venue::local(signer, t._server.url.join("v1/")?)?,
        wake: Notify::new(),
        recheck: Notify::new(),
        to_send: AtomicBool::new(false),
        sends: Default::default(),
        news: AtomicBool::new(false),
        lease_id: None,
        reconcile_only: false,
    };
    smart.verify_owner(&t.net.http).await?;
    *t.calls.owner.lock().unwrap() = Some(t.x.api.signer.owner.clone());
    assert!(smart.verify_owner(&t.net.http).await.is_err());
    assert_eq!(t.calls.submits.load(SeqCst), 0);
    assert_eq!(t.calls.cancels.load(SeqCst), 0);
    // A plain wallet that lets a contract act in its name is none to trade from: that
    // contract could move what it holds.
    *t.calls.owner.lock().unwrap() = None;
    t.x.verify_owner(&t.net.http).await?;
    let lent = format!("0xef0100{:040x}", 7702);
    let wallet = t.x.api.signer.wallet.to_ascii_lowercase();
    t.calls.codes.lock().unwrap().insert(wallet, lent);
    let refused = t.x.verify_owner(&t.net.http).await.unwrap_err();
    assert!(format!("{refused:#}").contains("钱包类型与链上状态不符"));
    Ok(())
}

#[tokio::test]
async fn money_from_a_wallet_that_lends_its_name_is_a_deposit_and_no_payout() -> Result<()> {
    let t = TestRun::init(false).await?;
    let c = db::open(&t.path)?;
    let baseline = || db::get::<String>(&c, "live_cash_baseline");
    // A round is won and not yet claimed.
    db::put(&c, "live_cash_baseline", &amount("5").0.to_string())?;
    db::put(&c, "unredeemed_lots", &vec![amount("7")])?;
    crate::orders::write_unredeemed_lot_meta(&c, &[payout_lot(9001, 101, "7")])?;
    let held = Some(amount("7"));
    t.calls.winning.lock().unwrap().insert("101".into(), held);
    // The wallet as it stood two blocks ago.
    t.calls.behind.store(2, SeqCst);
    t.x.snapshot(&t.net, vec![market()?]).await?;
    assert_eq!(db::get::<u64>(&c, "execution_cash_height")?, Some(49));
    assert_eq!(baseline()?, Some(amount("5").0.to_string()));
    // Since then three have paid in: a plain wallet, a wallet that lets a contract act in
    // its name, and a contract. What a person sends is a deposit. What a contract pays may
    // be the payout of the round, and is left for the lot to explain.
    let address = |i: u32| format!("0x{i:040x}");
    let (plain, lent, contract) = (address(0xb1), address(0xb2), address(0xb3));
    {
        let mut codes = t.calls.codes.lock().unwrap();
        codes.insert(plain.clone(), "0x".into());
        codes.insert(lent.clone(), format!("0xEF0100{:040x}", 7702));
        codes.insert(contract.clone(), "0x60806040".into());
        let mut paid = t.calls.paid_in.lock().unwrap();
        paid.push((plain, 50, amount("1")));
        paid.push((lent, 51, amount("2")));
        paid.push((contract, 51, amount("4")));
    }
    t.calls.behind.store(0, SeqCst);
    t.x.snapshot(&t.net, vec![market()?]).await?;
    assert_eq!(db::get::<u64>(&c, "execution_cash_height")?, Some(51));
    assert_eq!(baseline()?, Some(amount("8").0.to_string()));
    Ok(())
}

/// The same round as `market()` under another number and with other tokens.
fn another_market() -> Result<Market> {
    let mut m = market()?;
    m.id = "78".to_owned();
    let next = |(token, dir): (String, Direction)| {
        let token = token.parse::<ethnum::U256>().unwrap() + 1000;
        (token.to_string(), dir)
    };
    m.tokens = m.tokens.into_iter().map(next).collect();
    Ok(m)
}
/// A wallet check asks a node for its newest block, for one header, for all it wants to know
/// of the wallet at once, and for that header again, however many markets there are. From a
/// node that takes one question at a time it learns the same.
#[tokio::test]
async fn a_wallet_check_asks_for_all_of_the_wallet_at_once() -> Result<()> {
    let t = TestRun::init(false).await?;
    let c = db::open(&t.path)?;
    let markets = || Ok::<_, anyhow::Error>(vec![market()?, another_market()?]);
    let found = || {
        let of = |id: &str| -> Result<Value> {
            let mut state = db::get::<Value>(&c, &format!("funds:{id}"))?.context("no state")?;
            assert!(state["time"].take().as_i64().is_some());
            c.execute("DELETE FROM kv WHERE key=?", [format!("funds:{id}")])?;
            Ok(state)
        };
        Ok::<_, anyhow::Error>([of("77")?, of("78")?])
    };
    let asked = || std::mem::take(&mut *t.calls.asked.lock().unwrap());
    t.x.snapshot(&t.net, markets()?).await?;
    let (tip, header, call) = ("eth_blockNumber", "eth_getBlockByNumber", "eth_call");
    assert_eq!(asked(), [tip, header, call, header]);
    let at_once = found()?;
    for state in &at_once {
        assert_eq!(state["cash"], "12.34");
        assert_eq!(state["allowance"], "5.1");
        assert_eq!(
            (&state["up"], &state["down"]),
            (&json!("1.01"), &json!("2.02"))
        );
        assert_eq!(
            (&state["nonce"], &state["height"]),
            (&json!("55"), &json!(51))
        );
        assert_eq!(state["can_sell"], true);
    }
    t.calls.one_by_one.store(true, SeqCst);
    t.x.snapshot(&t.net, markets()?).await?;
    // The money of the wallet, and four questions for each market, after the one for all.
    let singles = asked();
    assert_eq!(singles.iter().filter(|m| *m == call).count(), 1 + 1 + 2 * 4);
    assert_eq!(found()?, at_once);
    Ok(())
}
/// Once the nodes refuse requests, a wallet check goes before what else waits, however long
/// that has waited: without a new check nothing is bought.
#[tokio::test]
async fn a_wallet_check_goes_before_the_scan_when_nodes_refuse_requests() -> Result<()> {
    let t = TestRun::init(false).await?;
    t.net.http.refused();
    let header = || {
        t.net
            .later
            .rpc("eth_getBlockByNumber", json!(["0x33", false]))
    };
    let scan = futures_util::future::join_all((0..8).map(|_| header()));
    let check = async {
        sleep(Duration::from_millis(50)).await;
        t.x.snapshot(&t.net, vec![market()?]).await
    };
    tokio::select! {
        checked = check => checked?,
        _ = scan => bail!("the scan went first"),
    }
    // One request of the scan had gone before the check came.
    let (tip, header, call) = ("eth_blockNumber", "eth_getBlockByNumber", "eth_call");
    let asked = std::mem::take(&mut *t.calls.asked.lock().unwrap());
    assert_eq!(asked, [header, tip, header, call, header]);
    Ok(())
}
/// Why a wallet check failed.
async fn refused(t: &TestRun) -> Result<String> {
    let failed = t.x.snapshot(&t.net, vec![market()?]).await;
    Ok(format!(
        "{:#}",
        failed.expect_err("the wallet check went through")
    ))
}
const BEHIND: &str = "执行钱包所在节点落后";

#[tokio::test]
async fn a_node_that_answers_late_is_not_taken_for_one_that_is_behind() -> Result<()> {
    let t = TestRun::init(false).await?;
    let c = db::open(&t.path)?;
    // The node needs longer to say where the tip is than a block may be ahead of the clock,
    // whichever way its time is rounded to a second. The block it then names was made after
    // the check began, and is as new as can be.
    let late = 2 * CLOCK_SKEW_MS + 100;
    t.calls.slow.store(late as u64, SeqCst);
    let began = now();
    t.x.snapshot(&t.net, vec![market()?]).await?;
    let state = db::get::<State>(&c, "funds:77")?.unwrap();
    assert_eq!((state.height, state.cash), (51, amount("12.34")));
    // What the check found counts from when it began: it is good for that much less.
    assert!(state.time - began < late, "{}", state.time - began);
    assert!(now() - state.time >= late);
    Ok(())
}

#[tokio::test]
async fn a_wallet_check_takes_no_block_that_is_too_old_or_later_than_the_clock() -> Result<()> {
    let t = TestRun::init(false).await?;
    let c = db::open(&t.path)?;
    let limit = t.net.cfg.reconcile_ms.min(10_000);
    // The node's tip is twenty seconds old, and no other node is there to ask.
    t.calls.behind.store(45, SeqCst);
    assert_eq!(refused(&t).await?, BEHIND);
    t.calls.behind.store(0, SeqCst);
    // A block a second past the limit is too old, one a second within it is not.
    t.calls.clock.store(-limit - 1000, SeqCst);
    assert_eq!(refused(&t).await?, BEHIND);
    assert!(db::get::<State>(&c, "funds:77")?.is_none());
    t.calls.clock.store(1000 - limit, SeqCst);
    t.x.snapshot(&t.net, vec![market()?]).await?;
    assert!(db::get::<State>(&c, "funds:77")?.is_some());
    // A block may be ahead of the clock by what clocks differ, and no more: then the clock
    // of this machine is behind, and nothing it calls new can be trusted to be.
    t.calls.clock.store(CLOCK_SKEW_MS / 2, SeqCst);
    t.x.snapshot(&t.net, vec![market()?]).await?;
    t.calls.clock.store(3 * CLOCK_SKEW_MS, SeqCst);
    let why = refused(&t).await?;
    assert!(why.contains("服务器时间") && !why.contains("落后"), "{why}");
    Ok(())
}

#[tokio::test]
async fn a_node_that_is_behind_hands_the_wallet_check_to_one_that_is_further() -> Result<()> {
    // Twenty seconds behind, and asked first.
    let lagging = Arc::new(Calls::default());
    lagging.behind.store(45, SeqCst);
    let behind = server(false, lagging.clone()).await?;
    let t = TestRun::init_after(false, Some(behind.url.clone())).await?;
    let c = db::open(&t.path)?;
    assert_eq!(t.net.http.leader(), 0);
    t.x.snapshot(&t.net, vec![market()?]).await?;
    let state = db::get::<State>(&c, "funds:77")?.unwrap();
    assert_eq!((state.height, state.cash), (51, amount("12.34")));
    // The node that is further along is asked first from then on.
    assert_eq!(t.net.http.leader(), 1);
    t.x.snapshot(&t.net, vec![market()?]).await?;
    assert_eq!(t.net.http.leader(), 1);
    // Once that one is as far behind, no node has a block that is new enough.
    t.calls.behind.store(45, SeqCst);
    assert_eq!(refused(&t).await?, BEHIND);
    assert_eq!(t.net.http.leader(), 1);
    // A node that only says it is further along has no block to show for it, and the check
    // stays with the node it has.
    lagging.boasts.store(true, SeqCst);
    assert_eq!(refused(&t).await?, BEHIND);
    assert_eq!(t.net.http.leader(), 1);
    Ok(())
}

#[tokio::test]
async fn a_node_that_is_further_along_may_answer_late_as_well() -> Result<()> {
    let lagging = Arc::new(Calls::default());
    lagging.behind.store(45, SeqCst);
    let behind = server(false, lagging).await?;
    let t = TestRun::init_after(false, Some(behind.url.clone())).await?;
    let c = db::open(&t.path)?;
    // The block of the node that is further along was made while that node took its time
    // to say where it stands: after the node that is behind had answered.
    t.calls.slow.store(2 * CLOCK_SKEW_MS as u64 + 100, SeqCst);
    t.x.snapshot(&t.net, vec![market()?]).await?;
    assert_eq!(db::get::<State>(&c, "funds:77")?.unwrap().height, 51);
    assert_eq!(t.net.http.leader(), 1);
    Ok(())
}

/// A payout lot the ledger waits for, on the standard conditional tokens.
fn payout_lot(market: u32, token: u32, qty: &str) -> crate::orders::UnredeemedLot {
    crate::orders::UnredeemedLot {
        market: market.to_string(),
        token_contract: "0x22da1810b194ca018378464a58f6ac2b10c9d244".into(),
        token_id: token.to_string(),
        qty: amount(qty),
    }
}
fn pending_payouts(c: &Connection) -> Result<(Vec<Amount>, Vec<String>)> {
    Ok((
        db::get::<Vec<Amount>>(c, "unredeemed_lots")?.unwrap_or_default(),
        crate::orders::read_unredeemed_lot_meta(c)?
            .into_iter()
            .map(|lot| lot.market)
            .collect(),
    ))
}

#[tokio::test]
async fn a_wallet_check_settles_a_payout_lot_once_its_winning_shares_are_gone() -> Result<()> {
    let t = TestRun::init(false).await?;
    let c = db::open(&t.path)?;
    // Three rounds won. The wallet holds 12.34 U, which equals no lot and no sum of lots,
    // as after claims that came together with a deposit or a buy.
    db::put(&c, "live_cash_baseline", &amount("5").0.to_string())?;
    db::put(
        &c,
        "unredeemed_lots",
        &vec![amount("7"), amount("9"), amount("11")],
    )?;
    crate::orders::write_unredeemed_lot_meta(
        &c,
        &[
            payout_lot(9001, 101, "7"),
            payout_lot(9002, 102, "9"),
            payout_lot(9003, 103, "11"),
        ],
    )?;
    let holds = |token: &str, shares: Option<&str>| {
        let held = shares.map(amount);
        t.calls
            .winning
            .lock()
            .unwrap()
            .insert(token.to_owned(), held);
    };
    // The first is unclaimed, the second claimed, and the node fails to read the third.
    holds("101", Some("7"));
    holds("102", Some("0"));
    holds("103", None);
    t.x.snapshot(&t.net, vec![market()?]).await?;
    assert_eq!(
        pending_payouts(&c)?,
        (
            vec![amount("7"), amount("11")],
            vec!["9001".to_owned(), "9003".to_owned()]
        )
    );
    assert_eq!(
        crate::orders::live_unredeemed(&c, amount("12.34"))?,
        amount("18")
    );
    // A read that fails holds its lot back, not the wallet check.
    assert!(db::flag(&c, "funds_ready")?);
    // What a claim leaves below the smallest share counts as gone.
    holds("103", Some("0.009"));
    t.x.snapshot(&t.net, vec![market()?]).await?;
    assert_eq!(pending_payouts(&c)?.1, vec!["9001".to_owned()]);
    holds("101", Some("0"));
    t.x.snapshot(&t.net, vec![market()?]).await?;
    assert_eq!(pending_payouts(&c)?, (vec![], vec![]));
    assert_eq!(crate::orders::live_unredeemed(&c, amount("12.34"))?, ZERO);
    assert_eq!(
        crate::orders::unexplained_cash_delta(&c, amount("12.34"))?,
        0
    );
    // One read a pending lot a check. In the first check the request for everything came to
    // nothing for the third lot, and each was read once more on its own.
    assert_eq!(t.calls.share_reads.load(SeqCst), (3 + 3) + 2 + 1);
    Ok(())
}

/// All questions of a wallet check go out as one request. One that cannot be put holds its
/// lot back, and not the check: nothing would be bought as long as the lot is there.
#[tokio::test]
async fn a_payout_lot_without_a_usable_contract_or_token_holds_up_no_wallet_check() -> Result<()> {
    let t = TestRun::init(false).await?;
    let c = db::open(&t.path)?;
    db::put(&c, "live_cash_baseline", &amount("5").0.to_string())?;
    let mut lots = [
        payout_lot(9001, 101, "7"),
        payout_lot(9002, 102, "9"),
        payout_lot(9003, 103, "11"),
    ];
    lots[0].token_contract = "0x22da".into();
    lots[1].token_id = "none".into();
    db::put(&c, "unredeemed_lots", &lots.each_ref().map(|lot| lot.qty))?;
    crate::orders::write_unredeemed_lot_meta(&c, &lots)?;
    let gone = ("103".to_owned(), Some(ZERO));
    t.calls.winning.lock().unwrap().extend([gone]);
    t.x.snapshot(&t.net, vec![market()?]).await?;
    assert!(db::flag(&c, "funds_ready")?);
    assert_eq!(pending_payouts(&c)?.1, ["9001", "9002"]);
    Ok(())
}

#[tokio::test]
async fn many_pending_payout_lots_cost_a_wallet_check_a_bounded_number_of_reads() -> Result<()> {
    let t = TestRun::init(false).await?;
    let c = db::open(&t.path)?;
    // Twenty rounds won and since claimed in a way no amount explains.
    db::put(&c, "live_cash_baseline", &amount("5").0.to_string())?;
    let lots: Vec<_> = (1..=20u32)
        .map(|i| payout_lot(9000 + i, 100 + i, &i.to_string()))
        .collect();
    db::put(
        &c,
        "unredeemed_lots",
        &lots.iter().map(|lot| lot.qty).collect::<Vec<_>>(),
    )?;
    crate::orders::write_unredeemed_lot_meta(&c, &lots)?;
    for lot in &lots {
        let mut winning = t.calls.winning.lock().unwrap();
        winning.insert(lot.token_id.clone(), Some(ZERO));
    }
    // Each check reads a few of them, and three checks have been through all twenty.
    for turn in 0..3 {
        let before = t.calls.share_reads.load(SeqCst);
        t.x.snapshot_turn(&t.net, vec![market()?], turn).await?;
        let reads = t.calls.share_reads.load(SeqCst) - before;
        assert!((1..=8).contains(&reads), "{reads} reads in check {turn}");
        assert!(db::flag(&c, "funds_ready")?);
    }
    assert_eq!(pending_payouts(&c)?, (vec![], vec![]));
    assert_eq!(t.calls.share_reads.load(SeqCst), 20);
    Ok(())
}

#[tokio::test]
async fn compressed_authenticated_wallet_updates_only_wake_reconciliation() -> Result<()> {
    use futures_util::SinkExt;
    use yawc::Frame;
    let mut t = TestRun::init(false).await?;
    let c = db::open(&t.path)?;
    db::put(&c, "wallet_ready", &false)?;
    let (listener, url) = local_ws().await?;
    t.net.http.predict_ws = url;
    let net = t.net.clone();
    let x = t.x.clone();
    let client = tokio::spawn(async move { x.events(&net).await });
    let check = async {
        let mut server = upgrade(&listener, true).await?;
        let msg: Value = serde_json::from_slice(server.next_frame().await?.payload())?;
        let topic = scalar(&msg["params"][0])?;
        assert!(
            topic.starts_with("predictWalletEvents/local.")
                && msg["params"].as_array().unwrap().len() == 1
        );
        assert!(!db::flag(&c, "wallet_ready")?);
        server
            .send(Frame::text(
                json!({"requestId":1,"success":true}).to_string(),
            ))
            .await?;
        t.x.wake.notified().await;
        assert!(db::flag(&c, "wallet_ready")?);
        server
            .send(Frame::text(
                json!({"topic":topic,"data":{"status":"FILLED","amount":"999"}}).to_string(),
            ))
            .await?;
        t.x.wake.notified().await;
        assert!(Portfolio::load(&c, &t.net.cfg, now())?.positions.is_empty());
        assert!(!db::pending(&c, None)?);
        drop(server);
        while db::flag(&c, "wallet_ready")? {
            tokio::task::yield_now().await;
        }
        assert_eq!(
            c.query_row(
                "SELECT count(*) FROM kv WHERE value LIKE '%predictWalletEvents/%'",
                [],
                |r| r.get::<_, i64>(0)
            )?,
            0
        );
        Ok::<_, anyhow::Error>(())
    };
    let outcome = tokio::time::timeout(Duration::from_secs(6), check).await;
    client.abort();
    outcome??;
    assert_eq!(t.calls.submits.load(SeqCst), 0);
    Ok(())
}

/// The alerts of one kind, the oldest first.
fn told(c: &Connection, kind: &str) -> Result<Vec<String>> {
    let mut q = c.prepare("SELECT body FROM alerts WHERE kind=? ORDER BY rowid")?;
    let rows = q.query_map([kind], |r| r.get(0))?;
    Ok(rows.collect::<rusqlite::Result<_>>()?)
}
const RESULT: &str = "本人订单核对";
const PAUSED: &str = "暂停新开仓";

/// A buy that never left cost nothing, whatever stopped it. It is over, one message says
/// why, and the next buy goes out. It used to pause opening until a person came.
#[test]
fn a_buy_that_never_left_is_told_and_opening_goes_on() -> Result<()> {
    async fn case((fault, why): (&str, &str)) -> Result<()> {
        let t = TestRun::init(false).await?;
        let c = db::open(&t.path)?;
        let h = t.plan(amount("50"))?.context("no order")?;
        // Stopped when the loop takes the order, before its last checks.
        let early = matches!(fault, "wallet check" | "restart");
        match fault {
            "wallet check" => db::put(&c, "funds_ready", &false)?,
            "restart" => {
                let k = format!("job:{h}");
                let mut sub = db::get::<Submission>(&c, &k)?.unwrap();
                sub.expires = 0;
                db::put(&c, &k, &sub)?;
            }
            "book" => t.net.cache.write().await.books.clear(),
            "terms" => {
                let mut cache = t.net.cache.write().await;
                cache.markets.get_mut("77").unwrap().valid_until = 0;
            }
            "login" => t.x.api.back_off_until(now() + 60_000),
            "rate limit" => {
                t.x.api.jwt().await?;
                t.x.api.back_off_until(now() + 60_000);
            }
            status => t.calls.refuse.store(status.parse()?, SeqCst),
        }
        let health = "health:本人订单检查";
        let over = async {
            loop {
                let i = Intent::by_hash(&c, &h)?.unwrap();
                if !i.status.open() && (early || db::get::<bool>(&c, health)?.is_some()) {
                    return Ok::<_, anyhow::Error>(i);
                }
                sleep(Duration::from_millis(5)).await;
            }
        };
        let i = tokio::select! {
            r = t.x.orders(&t.net) => { r?; bail!("the order loop ended") },
            i = tokio::time::timeout(Duration::from_secs(5), over) => i??,
        };
        assert_eq!((i.status, i.filled.qty), (Status::Cancelled, ZERO));
        assert!(!orders::intent_submitted_to_venue(&i));
        // Only what the venue refused was sent, and has the time of a request.
        let refused = fault.parse::<u16>().is_ok();
        let fate = match fault {
            "rate limit" => orders::Fate::Unreached,
            _ if refused => orders::Fate::Rejected,
            _ => orders::Fate::HeldBack,
        };
        assert_eq!(orders::Fate::of(&i), fate);
        assert_eq!((i.sent_ms().is_some(), fate.sent()), (refused, refused));
        let took = "SELECT submit_us IS NOT NULL FROM decisions WHERE intent=?";
        let took: bool = c.query_row(took, [&h], |r| r.get(0))?;
        assert_eq!(took, refused);
        let text = told(&c, RESULT)?;
        assert_eq!(text.len(), 1, "{text:?}");
        let end = format!(
            " · 买涨 · 未买上，{why}\n没有花钱，也没有暂停开仓（连续第 1 笔，满 3 笔才暂停）"
        );
        assert!(text[0].ends_with(&end), "{text:?}");
        assert!(!db::flag(&c, "pause")? && told(&c, PAUSED)?.is_empty());
        // The order is over, so no check of an order fails any more.
        assert_ne!(db::get::<bool>(&c, health)?, Some(false));
        assert_eq!(db::get::<String>(&c, "why:本人订单检查")?, None);
        assert_eq!(t.calls.submits.load(SeqCst), 0);

        // The fault is over. The next buy goes out, and only that one.
        t.calls.refuse.store(0, SeqCst);
        t.x.api.back_off_until(0);
        let next = t.buy(1, amount("50"))?.context("no second order")?;
        t.x.dispatch(&t.net, &t.take()?.unwrap()).await?;
        t.x.poll(&t.net, &t.take()?.unwrap()).await?;
        assert_eq!(Intent::by_hash(&c, &next)?.unwrap().status, Status::Filled);
        assert_eq!(t.calls.submits.load(SeqCst), 1);
        assert!(t.take()?.is_none());
        assert!(!db::flag(&c, "pause")? && told(&c, PAUSED)?.is_empty());
        Ok(())
    }
    let faults = [
        (
            "wallet check",
            "上一笔订单刚发出或钱包核对刚失败，执行钱包还没重新核对好，提交前已作废",
        ),
        ("restart", "程序重启前没发出的订单不再补发，提交前已作废"),
        (
            "book",
            "签名前保护检查未通过（这一场当时没有盘口数据），未提交订单",
        ),
        (
            "terms",
            "签名前保护检查未通过（这一场的市场信息没有刷新成功，或平台显示还不能交易），未提交订单",
        ),
        ("login", "登录交易所失败（交易接口退避中），未提交订单"),
        ("rate limit", "订单未发出（交易接口退避中），已作废"),
        // With what the venue answered.
        (
            "400",
            "订单未发出（交易所拒绝订单参数 [HTTP_400: {\"success\":false}]），已作废",
        ),
        (
            "401",
            "订单未发出（交易所鉴权被拒 [HTTP_401: {\"success\":false}]），已作废",
        ),
        (
            "429",
            "订单未发出（交易所触发限频 [HTTP_429: {\"success\":false}]），已作废",
        ),
    ];
    side_by_side(&faults, |fault| fault.0.to_owned(), case)
}

/// What is known of an order on its way out: each step that was reached has its time, and one
/// that was not has none. The request counts as started once there is a connection that may
/// have carried it. Nothing that goes wrong before that is a time of sending.
#[test]
fn each_step_of_sending_is_timed_as_far_as_it_was_reached() -> Result<()> {
    async fn case((fault, why): (&str, &str)) -> Result<()> {
        let t = TestRun::init(false).await?;
        t.plan(amount("50"))?.context("no order")?;
        let mut plan = t.take()?.context("no job")?.submission.plan;
        let mut session = t.x.api.jwt().await?;
        let mut until = now() + 60_000;
        let mut elsewhere = None;
        // Takes connections and never answers on them.
        let silent = std::net::TcpListener::bind("127.0.0.1:0")?;
        match fault {
            "session" => session.expires = now() + 1_000,
            "hash" => plan.token = "no token".into(),
            "signature" => plan.wallet = format!("0x{}", "77".repeat(20)),
            "late" => until = now() - 1,
            "limited" => t.x.api.back_off_until(now() + 60_000),
            "closed" | "silent" => {
                let mut address = silent.local_addr()?;
                if fault == "closed" {
                    address = std::net::TcpListener::bind("127.0.0.1:0")?.local_addr()?;
                }
                let base = format!("http://{address}/v1/").parse()?;
                let venue = Venue::local(Signer::ephemeral(false)?, base)?;
                plan.wallet = venue.signer.wallet.clone();
                elsewhere = Some(venue);
            }
            "taken" => {}
            status => t.calls.refuse.store(status.parse()?, SeqCst),
        }
        let venue = elsewhere.as_ref().unwrap_or(&t.x.api);
        let mut at = orders::Sending::default();
        let before = now();
        let sent = venue.submit(&plan, until, &session, &mut at).await;
        let after = now();
        let said = sent.as_ref().err().map(|e| format!("{e:#}"));
        assert_eq!(said.as_deref().unwrap_or_default(), why);
        // How many of the steps were reached, and whether the venue took the order.
        let (reached, taken) = match fault {
            "session" => (0, false),
            "hash" | "signature" => (1, false),
            "late" | "limited" | "closed" => (2, false),
            "silent" => (3, false),
            "taken" => (4, true),
            _ => (4, false),
        };
        let steps = [at.signing_ms, at.signed_ms, at.sent_ms, at.answered_ms];
        let times: Vec<i64> = steps.iter().map_while(|ms| *ms).collect();
        assert_eq!(times.len(), reached, "{at:?}");
        assert_eq!(steps.iter().flatten().count(), reached, "{at:?}");
        assert!(times.is_sorted(), "{at:?}");
        assert!(
            times.iter().all(|ms| (before..=after).contains(ms)),
            "{at:?}"
        );
        assert_eq!((at.accepted, at.marked_ms), (taken, None));
        // It went out once, or not at all.
        assert_eq!(t.calls.submits.load(SeqCst), usize::from(taken));
        Ok(())
    }
    let faults = [
        ("session", orders::SESSION_ENDS),
        ("hash", orders::HASH_FAILED),
        ("signature", orders::SIGNING_FAILED),
        ("late", orders::TOO_LATE),
        ("limited", "交易接口退避中"),
        ("closed", "交易接口无法连接"),
        ("silent", "交易请求未确认"),
        ("400", "交易所拒绝订单参数"),
        ("429", "交易所触发限频"),
        ("500", "交易接口拒绝或未确认，HTTP 500"),
        ("taken", ""),
    ];
    side_by_side(&faults, |fault| fault.0.to_owned(), case)
}

/// An order that was marked as sent and then could not be signed has not been sent. The
/// marker stays, so that it never will be, but no figure takes its time for that of a
/// request: not the order, nor its decision, nor the speed page.
#[tokio::test]
async fn an_order_that_could_not_be_signed_has_no_time_of_sending() -> Result<()> {
    let t = TestRun::init(false).await?;
    let c = db::open(&t.path)?;
    let h = t.plan(amount("50"))?.context("no order")?;
    let mut j = t.take()?.context("no job")?;
    j.submission.plan.wallet = format!("0x{}", "77".repeat(20));
    t.x.dispatch(&t.net, &j).await?;

    let marker = format!("transmit:{h}");
    let marked = db::get::<i64>(&c, &marker)?.context("no marker")?;
    let i = Intent::by_hash(&c, &h)?.unwrap();
    assert_eq!((i.status, i.filled.qty), (Status::Cancelled, ZERO));
    assert_eq!(i.terminal_reason.as_deref(), Some("NOT_SENT:订单签名失败"));
    assert_eq!(orders::Fate::of(&i), orders::Fate::SigningFailed);
    let timing = i.exec_timing.clone().unwrap();
    let at = timing.sending.unwrap();
    assert!(at.marked_ms >= Some(marked) && at.signing_ms >= at.marked_ms);
    assert_eq!(
        (at.signed_ms, at.sent_ms, at.answered_ms),
        (None, None, None)
    );
    assert_eq!((timing.submit_ms, i.sent_ms()), (None, None));
    let took: Option<i64> = c.query_row(
        "SELECT submit_us FROM decisions WHERE intent=?",
        [&h],
        |r| r.get(0),
    )?;
    assert_eq!(took, None);
    let page = crate::report::latency(&c, &t.net.watch, 10, 10)?;
    let orders = &page["execution"]["orders"];
    assert_eq!(
        (&orders["n"], &orders["sent"], &orders["unsent"]),
        (&json!(1), &json!(0), &json!(1))
    );
    assert_eq!(orders["reasons"][0]["name"], "签名失败");
    assert!(
        page["execution"]["leave"].is_null(),
        "{}",
        page["execution"]
    );
    assert!(page["signals"]["stages"]["order"].is_null());

    // Nobody sends it again, with or without a program that starts anew.
    j.submission.plan.wallet = t.x.api.signer.wallet.clone();
    t.x.dispatch(&t.net, &j).await?;
    assert!(t.take()?.is_none());
    assert_eq!(db::get::<i64>(&c, &marker)?, Some(marked));
    assert_eq!(t.calls.submits.load(SeqCst), 0);
    Ok(())
}

/// The times of an order that was sent start with its request, wherever the marker is. Of an
/// order that an older version sent, the marker is all there is, and the page says so.
#[tokio::test]
async fn the_times_of_a_sent_order_start_with_its_request() -> Result<()> {
    for noted in [true, false] {
        let t = TestRun::init(false).await?;
        let c = db::open(&t.path)?;
        let h = t.plan(amount("50"))?.context("no order")?;
        t.x.dispatch(&t.net, &t.take()?.unwrap()).await?;
        let i = Intent::by_hash(&c, &h)?.unwrap();
        let timing = i.exec_timing.unwrap();
        let at = timing.sending.unwrap();
        let (sent, answered) = (at.sent_ms.unwrap(), at.answered_ms.unwrap());
        assert!(at.accepted && at.marked_ms <= at.signing_ms && at.signed_ms <= at.sent_ms);
        assert_eq!(timing.submit_ms, Some(answered - sent));
        // The marker of a disk that took five seconds.
        db::put(&c, &format!("transmit:{h}"), &(sent - 5_000))?;
        if !noted {
            c.execute(
                "UPDATE intents SET data=json_remove(data,'$.exec_timing.sending')",
                [],
            )?;
        }
        t.x.poll(&t.net, &t.take()?.unwrap()).await?;
        let i = Intent::by_hash(&c, &h)?.unwrap();
        assert_eq!(orders::Fate::of(&i), orders::Fate::Filled);
        let timing = i.exec_timing.unwrap();
        let (venue, chain) = (
            timing.venue_terminal_ms.unwrap(),
            timing.confirm_ms.unwrap(),
        );
        assert!(venue <= chain, "{venue} {chain}");
        assert_eq!(
            (venue < 5_000, chain < 5_000),
            (noted, noted),
            "{venue} {chain}"
        );
        let page = crate::report::latency(&c, &t.net.watch, 10, 10)?;
        let orders = &page["execution"]["orders"];
        assert_eq!(
            (&orders["sent"], &orders["timed"], &orders["accepted"]),
            (&json!(1), &json!(u8::from(noted)), &json!(u8::from(noted)))
        );
        assert_eq!(page["execution"]["leave"].is_null(), !noted);
        assert_eq!(orders["outcomes"][0]["name"], "全部成交");
    }
    Ok(())
}

/// A buy that is stopped right before it is signed says which check stopped it. One
/// sentence used to stand for all of them, so that nobody could tell a book that had gone
/// stale from a wallet that had not been checked again. What is stopped is as before.
#[test]
fn a_buy_stopped_before_it_was_signed_names_the_check_that_stopped_it() -> Result<()> {
    async fn case(what: &'static str) -> Result<()> {
        let t = TestRun::init(false).await?;
        let c = db::open(&t.path)?;
        let h = t.plan(amount("50"))?.context("no order")?;
        let wa = t.net.watch.accounts[0].address.clone();
        let mut j = t.take()?.context("no job")?;
        let limit = j.intent.limit;
        let needs = short(j.submission.plan.maker.plus(j.intent.fee_hold)?);
        let asks = |levels: &[(&str, &str)]| Book {
            time: now(),
            asks: levels.iter().map(|l| (amount(l.0), amount(l.1))).collect(),
            bids: vec![(amount("0.48"), amount("50"))],
        };
        let wallet = |change: &dyn Fn(&mut State)| {
            let mut state = db::get::<State>(&c, "funds:77")?.context("no wallet state")?;
            change(&mut state);
            db::put(&c, "funds:77", &state)
        };
        let mut process = None;
        // What is told, and what follows a number in it that depends on the clock.
        let (head, tail): (String, &str) = match what {
            // The market and its book, which only this process knows.
            "untracked" => {
                t.net.cache.write().await.markets.remove("77");
                ("这一场已经不在跟踪的市场里".into(), "")
            }
            "fee" => {
                let mut cache = t.net.cache.write().await;
                cache.markets.get_mut("77").unwrap().fee_rate_bps += 1;
                ("这一场的手续费在决策后变了".into(), "")
            }
            "tick and smallest order" => {
                let mut cache = t.net.cache.write().await;
                let m = cache.markets.get_mut("77").unwrap();
                m.precision += 1;
                m.min_value = m.min_value.plus(ONE)?;
                ("这一场的价格精度、最小下单量在决策后变了".into(), "")
            }
            "times" | "tokens" | "contract" | "asset" => {
                let mut cache = t.net.cache.write().await;
                let m = cache.markets.get_mut("77").unwrap();
                let which = match what {
                    "times" => {
                        (m.start, m.end) = (m.start - 1000, m.end - 1000);
                        "时间"
                    }
                    "tokens" => {
                        for dir in m.tokens.values_mut() {
                            *dir = match *dir {
                                Direction::U => Direction::D,
                                Direction::D => Direction::U,
                            };
                        }
                        "涨跌代币"
                    }
                    "contract" => {
                        m.is_neg_risk = !m.is_neg_risk;
                        "交易合约"
                    }
                    // In none of the groups that have a name.
                    _ => {
                        m.asset.push('x');
                        "参数"
                    }
                };
                (format!("这一场的{which}在决策后变了"), "")
            }
            "not open" => {
                let mut cache = t.net.cache.write().await;
                cache.markets.get_mut("77").unwrap().valid_until = 0;
                (
                    "这一场的市场信息没有刷新成功，或平台显示还不能交易".into(),
                    "",
                )
            }
            "old terms" => {
                let mut cache = t.net.cache.write().await;
                cache.markets.get_mut("77").unwrap().valid_until = now() - 5;
                ("这一场的市场信息过期了 ".into(), " 毫秒")
            }
            "closed" | "not yet" => {
                let mut cache = t.net.cache.write().await;
                let m = cache.markets.get_mut("77").unwrap();
                // The same market for both, moved as a whole, so that only the time differs.
                let by = if what == "closed" {
                    -(m.end - now() + 1000)
                } else {
                    m.seconds * 3000
                };
                for m in [m, &mut j.submission.market] {
                    (m.start, m.end) = (m.start + by, m.end + by);
                }
                let which = if what == "closed" {
                    "这一场已经收盘"
                } else {
                    "这一场还没到能交易的时间"
                };
                (which.into(), "")
            }
            "no book" => {
                t.net.cache.write().await.books.clear();
                ("这一场当时没有盘口数据".into(), "")
            }
            "old book" => {
                let mut cache = t.net.cache.write().await;
                cache.books.get_mut("77").unwrap().time = now() - 20_000;
                ("盘口已 ".into(), " 毫秒没有更新，最多 15000 毫秒")
            }
            "book ahead" => {
                let mut cache = t.net.cache.write().await;
                cache.books.get_mut("77").unwrap().time = now() + 5000;
                ("盘口时间比本机时间晚 ".into(), " 毫秒")
            }
            "ask above" => {
                let book = asks(&[("0.9", "50")]);
                t.net.cache.write().await.books.insert("77".into(), book);
                (format!("卖一 0.9 已高于限价 {limit}"), "")
            }
            "thin" => {
                let book = asks(&[("0.5", "0.01"), ("0.9", "50")]);
                t.net.cache.write().await.books.insert("77".into(), book);
                (format!("限价 {limit} 以内的卖单不够买本单"), "")
            }
            "no asks" => {
                let book = asks(&[]);
                t.net.cache.write().await.books.insert("77".into(), book);
                ("盘口没有卖单".into(), "")
            }
            "off tick" => {
                let book = asks(&[("0.5000001", "50")]);
                t.net.cache.write().await.books.insert("77".into(), book);
                ("盘口价 0.5000001 不在最小价位上".into(), "")
            }
            // The ledger's switches and lists.
            "lease of the order" | "lease of the process" => {
                if what == "lease of the order" {
                    j.submission.lease_id = Some("gone".into());
                } else {
                    process = Some(Exchange {
                        api: Venue::local(Signer::ephemeral(false)?, t._server.url.join("v1/")?)?,
                        wake: Notify::new(),
                        recheck: Notify::new(),
                        to_send: AtomicBool::new(false),
                        sends: Default::default(),
                        news: AtomicBool::new(false),
                        lease_id: Some("gone".into()),
                        reconcile_only: false,
                    });
                }
                ("本进程已不是当前的下单进程".into(), "")
            }
            "restart" => {
                j.submission.expires = 0;
                ("程序重启前没发出的订单不再补发".into(), "")
            }
            "late" => {
                let made = now() - 20_000;
                (j.submission.created, j.submission.expires) = (made, made + 15_000);
                ("决策后 ".into(), " 毫秒才轮到发出，有效期只有 15000 毫秒")
            }
            "clock went back" => {
                let made = now() + 60_000;
                (j.submission.created, j.submission.expires) = (made, made + 15_000);
                ("本机时间比决策时还早".into(), "")
            }
            "not live" => {
                db::put(&c, "live", &false)?;
                ("账本不在实盘状态".into(), "")
            }
            "reconcile only" => {
                db::put(&c, "reconcile_only", &true)?;
                ("当前只对账不下单".into(), "")
            }
            "emergency" => {
                db::put(&c, "emergency", &true)?;
                ("已紧急停止".into(), "")
            }
            "reorg" => {
                db::put(&c, "reorg", &true)?;
                ("链重组停机中".into(), "")
            }
            "frozen" => {
                db::put(&c, "lock:77", &true)?;
                ("这一场已被冻结".into(), "")
            }
            "wallet feed" => {
                db::put(&c, "wallet_ready", &false)?;
                ("执行钱包的订单推送没连上".into(), "")
            }
            "unlisted" => {
                db::put(&c, follow::IN_FORCE, &Vec::<String>::new())?;
                ("对方已不在跟单名单里".into(), "")
            }
            "paused" => {
                db::put(&c, "pause", &true)?;
                ("已暂停开仓".into(), "")
            }
            "muted" => {
                db::put(&c, follow::MUTED, &vec![wa.clone()])?;
                ("对方已被屏蔽".into(), "")
            }
            "both sides" => {
                let both = json!({"up": amount("1000"), "down": amount("1000"),
                    "last": [45u64, 3u64], "last_sub": 0u64});
                db::put(&c, &format!("target:77:{wa}"), &both)?;
                ("对方现在同时持有另一个方向".into(), "")
            }
            // The last check of the execution wallet.
            "no wallet check" => {
                c.execute("DELETE FROM kv WHERE key='funds:77'", [])?;
                ("这一场还没有执行钱包的核对结果".into(), "")
            }
            "old wallet check" => {
                wallet(&|s| s.time = now() - 20_000)?;
                ("执行钱包已 ".into(), " 毫秒没有核对成功，最多 10000 毫秒")
            }
            "wallet check ahead" => {
                wallet(&|s| s.time = now() + 5000)?;
                ("执行钱包的核对结果比本机时间还新".into(), "")
            }
            "no sale approval" => {
                wallet(&|s| s.can_sell = false)?;
                ("执行钱包没有给交易合约卖出授权".into(), "")
            }
            "nonce" => {
                wallet(&|s| s.nonce = "7".into())?;
                ("执行钱包的订单序号变了".into(), "")
            }
            "wallet not checked again" => {
                db::put(&c, "funds_ready", &false)?;
                (
                    "上一笔订单刚发出或钱包核对刚失败，执行钱包还没重新核对好".into(),
                    "",
                )
            }
            "open orders" => {
                wallet(&|s| s.orders_clear = false)?;
                ("执行钱包在平台上还有别的挂单".into(), "")
            }
            "cash" => {
                wallet(&|s| s.cash = amount("1.5"))?;
                (format!("执行钱包现金 1.5 U 不够，本单要 {needs} U"), "")
            }
            "allowance" => {
                wallet(&|s| s.allowance = amount("2"))?;
                (
                    format!("执行钱包给交易合约的 USDT 授权只有 2 U，本单要 {needs} U"),
                    "",
                )
            }
            other => bail!("no such case: {other}"),
        };
        match &process {
            Some(other) => other.dispatch(&t.net, &j).await?,
            None => t.x.dispatch(&t.net, &j).await?,
        }
        let i = Intent::by_hash(&c, &h)?.unwrap();
        assert_eq!((i.status, i.filled.qty), (Status::Cancelled, ZERO));
        assert!(!orders::intent_submitted_to_venue(&i));
        assert_eq!(t.calls.submits.load(SeqCst), 0);
        let why = i.held_back().context("no reason is kept")?;
        let start = format!("签名前保护检查未通过（{head}");
        let end = format!("{tail}），未提交订单");
        assert!(why.starts_with(&start) && why.ends_with(&end), "{why}");
        // Nothing else stands between them than the number, if there is one.
        let between = &why[start.len()..why.len() - end.len()];
        assert_eq!(between.is_empty(), tail.is_empty(), "{why}");
        assert!(between.bytes().all(|b| b.is_ascii_digit()), "{why}");
        // The message says the same, and so does a second look at the order.
        let text = told(&c, RESULT)?;
        let line = format!(" · 买涨 · 未买上，{why}\n没有花钱");
        assert!(text.len() == 1 && text[0].contains(&line), "{text:?}");
        assert!(t.take()?.is_none());
        Ok(())
    }
    let all = [
        "untracked",
        "fee",
        "tick and smallest order",
        "times",
        "tokens",
        "contract",
        "asset",
        "not open",
        "old terms",
        "closed",
        "not yet",
        "no book",
        "old book",
        "book ahead",
        "ask above",
        "thin",
        "no asks",
        "off tick",
        "lease of the order",
        "lease of the process",
        "restart",
        "late",
        "clock went back",
        "not live",
        "reconcile only",
        "emergency",
        "reorg",
        "frozen",
        "wallet feed",
        "unlisted",
        "paused",
        "muted",
        "both sides",
        "no wallet check",
        "old wallet check",
        "wallet check ahead",
        "no sale approval",
        "nonce",
        "wallet not checked again",
        "open orders",
        "cash",
        "allowance",
    ];
    // A few at a time: each has a venue and a node of its own.
    all.chunks(8)
        .try_for_each(|some| side_by_side(some, |what| (*what).to_owned(), case))
}

/// A sale that is stopped right before it is signed names the check as well, in the words
/// of a sale: bids where a buy has asks, and shares where a buy has cash.
#[test]
fn a_follow_sell_stopped_before_it_was_signed_names_the_check_that_stopped_it() -> Result<()> {
    async fn case(what: &'static str) -> Result<()> {
        let mut s = Exit::new().await?;
        let d = s.sells(1, "1000").await?;
        assert_eq!(d.reason, "SELL");
        let first = d.intent.expect("order");
        let mut j = s.t.take()?.context("no job")?;
        let limit = j.intent.limit;
        let book = |levels: &[(&str, &str)]| Book {
            time: now(),
            asks: vec![(amount("0.50"), amount("50"))],
            bids: levels.iter().map(|l| (amount(l.0), amount(l.1))).collect(),
        };
        let why = match what {
            "no bids" => {
                let mut cache = s.t.net.cache.write().await;
                cache.books.insert("77".into(), book(&[]));
                "盘口没有买单".to_owned()
            }
            "bid below" => {
                let mut cache = s.t.net.cache.write().await;
                cache.books.insert("77".into(), book(&[("0.01", "50")]));
                format!("买一 0.01 已低于限价 {limit}")
            }
            "thin" => {
                let mut cache = s.t.net.cache.write().await;
                let few = book(&[("0.48", "0.01"), ("0.01", "50")]);
                cache.books.insert("77".into(), few);
                format!("限价 {limit} 以上的买单不够卖本单")
            }
            "off tick" => {
                let mut cache = s.t.net.cache.write().await;
                cache
                    .books
                    .insert("77".into(), book(&[("0.4800001", "50")]));
                "盘口价 0.4800001 不在最小价位上".to_owned()
            }
            "less than its least" => {
                // The order was signed for more than these bids pay.
                j.submission.plan.taker = amount("1000");
                "按现在的买单卖出，到手不到本单的最低金额".to_owned()
            }
            "shares" => {
                wallet_check(&s.c, amount("1"), now())?;
                format!("执行钱包链上可卖 1 份，不够要卖的 {} 份", short(s.held))
            }
            other => bail!("no such case: {other}"),
        };
        s.t.x.dispatch(&s.t.net, &j).await?;
        let order = Intent::by_hash(&s.c, &first)?.unwrap();
        assert_eq!((order.status, order.filled.qty), (Status::Cancelled, ZERO));
        assert_eq!((s.sent(), s.holds()?), (0, s.held));
        let told = format!("签名前保护检查未通过（{why}），未提交订单");
        assert_eq!(order.held_back(), Some(told.as_str()));
        assert_eq!(order.held_back_by(), Some(why.as_str()));
        Ok(())
    }
    let all = [
        "no bids",
        "bid below",
        "thin",
        "off tick",
        "less than its least",
        "shares",
    ];
    side_by_side(&all, |what| (*what).to_owned(), case)
}

/// Two amounts that differ are never shown as the same number: with two decimals where
/// that tells them apart, and in full where it does not.
#[test]
fn amounts_that_differ_are_shown_apart() {
    let both = |a: &str, b: &str| apart(amount(a), amount(b));
    let text = |a: &str, b: &str| (a.to_owned(), b.to_owned());
    assert_eq!(both("1.5", "4.981"), text("1.5", "4.98"));
    assert_eq!(both("4.9805", "4.981"), text("4.9805", "4.981"));
    assert_eq!(
        both("0", "0.000000000000000001"),
        text("0", "0.000000000000000001")
    );
}

/// The venue's address takes the connection and never answers on it. No buy can have
/// arrived, so it is over and told like any other that never left. It used to look as if
/// the buy might have arrived: opening stopped at once, until a person came, and the order
/// was only given up about five minutes later.
#[tokio::test]
async fn a_buy_whose_connection_hangs_has_not_been_sent() -> Result<()> {
    let mut t = TestRun::init(false).await?;
    let silent = std::net::TcpListener::bind("127.0.0.1:0")?;
    let base = format!("https://{}/v1/", silent.local_addr()?).parse()?;
    let hangs = Arc::new(Exchange {
        api: Venue::local(Signer::ephemeral(false)?, base)?,
        wake: Notify::new(),
        recheck: Notify::new(),
        to_send: AtomicBool::new(false),
        sends: Default::default(),
        news: AtomicBool::new(false),
        lease_id: None,
        reconcile_only: false,
    });
    hangs.api.logged_in_until(now() + 600_000);
    let c = db::open(&t.path)?;
    db::put(&c, "executor", &hangs.api.signer.wallet)?;
    t.net.engine = Arc::new(Engine::execution(&t.net.cfg, &t.net.watch, hangs.clone()));
    let h = t.plan(amount("50"))?.context("no order")?;
    let over = async {
        loop {
            let i = Intent::by_hash(&c, &h)?.unwrap();
            if !i.status.open() || i.status == Status::Unknown && db::flag(&c, "pause")? {
                return Ok::<_, anyhow::Error>(i);
            }
            sleep(Duration::from_millis(5)).await;
        }
    };
    let i = tokio::select! {
        r = hangs.orders(&t.net) => { r?; bail!("the order loop ended") },
        i = tokio::time::timeout(Duration::from_secs(8), over) => i??,
    };
    assert_eq!((i.status, i.filled.qty), (Status::Cancelled, ZERO));
    assert!(!orders::intent_submitted_to_venue(&i));
    let text = told(&c, RESULT)?;
    assert!(
        text.len() == 1 && text[0].contains("未买上，订单未发出（交易接口无法连接），已作废\n"),
        "{text:?}"
    );
    assert!(!db::flag(&c, "pause")? && told(&c, PAUSED)?.is_empty());
    Ok(())
}

/// A buy that was right not to go says nothing about the others: it does not count towards
/// the pause, and the faults before and after it still make one row.
#[tokio::test]
async fn a_buy_that_was_overtaken_does_not_count_as_a_fault() -> Result<()> {
    let t = TestRun::init(false).await?;
    let mut c = db::open(&t.path)?;
    let engine = &t.net.engine;
    t.x.api.jwt().await?;
    let mut faults = 0;
    for (n, what) in [
        "fault", "sale", "limit", "sale", "limit", "fault", "sale", "fault",
    ]
    .into_iter()
    .enumerate()
    {
        // The sales come between the buys.
        let n = 2 * n as u64 + 1;
        let mut risk = crate::risk::Risk::of(&t.net.cfg);
        db::put(&c, "risk", &risk)?;
        t.x.api.back_off_until(0);
        t.buy(n, amount("50"))?
            .with_context(|| format!("no order {n}"))?;
        let j = t.take()?.unwrap();
        match what {
            "sale" => {
                let i = &j.intent;
                let place = (45, 4 + n);
                engine.notify_target_sell_seen(&i.market, &i.leader, i.dir, place, now());
            }
            "limit" => {
                risk.max_order = ONE;
                db::put(&c, "risk", &risk)?;
            }
            _ => t.x.api.back_off_until(now() + 60_000),
        }
        faults += usize::from(what == "fault");
        t.x.dispatch(&t.net, &j).await?;
        assert_eq!(db::flag(&c, "pause")?, faults == 3, "{n}");
        if faults < 3 {
            let text = told(&c, RESULT)?.pop().unwrap();
            let end = match what {
                "fault" => format!("（连续第 {faults} 笔，满 3 笔才暂停）"),
                _ => "\n没有花钱，也没有暂停开仓".to_owned(),
            };
            assert!(text.ends_with(&end), "{n}: {text}");
        }
        if what == "sale" {
            // The ledger has it a moment later.
            let mut sale = leader_sale(&j.intent.leader, now());
            (sale.id, sale.block, sale.index) = (format!("sale:{n}"), 45, 4 + n);
            let m = market()?;
            let ob = Observation {
                fill: &sale,
                market: &m,
                book: None,
                observed: sale.time,
                now: sale.time,
                history: false,
            };
            db::write(&mut c, |c| engine.ingest(c, ob, &sale))?;
        }
    }
    assert_eq!(t.calls.submits.load(SeqCst), 0);
    // A reader gets the reason, and not the code that only the program needs.
    let (cfg, w) = (&t.net.cfg, &t.net.watch);
    let pages = [
        crate::check::orders(&c, cfg, w, now())?,
        crate::check::decisions(&c, cfg, w, now())?,
        crate::review::page(&c, cfg, w, now())?,
    ];
    for page in pages {
        assert!(
            !page.contains("OVERTAKEN") && !page.contains("PREFLIGHT"),
            "{page}"
        );
        assert!(!page.contains("VOID_BEFORE_SEND"), "{page}");
        // What its state says is not said again after it.
        let why = "交易接口退避中";
        assert!(page.contains(why), "{page}");
        assert!(page.lines().all(|l| l.matches(why).count() < 2), "{page}");
    }
    let page = crate::check::orders(&c, cfg, w, now())?;
    let sent = "→ 未买上（提交前保护检查未通过，已作废）：";
    assert!(page.contains(&format!("{sent}{SELLS_ALREADY}\n")), "{page}");
    let page = crate::check::decisions(&c, cfg, w, now())?;
    let sent = "→ 跟单买入，未买上（提交前保护检查未通过，已作废）：";
    assert!(page.contains(&format!("{sent}{SELLS_ALREADY}\n")), "{page}");
    Ok(())
}

/// Several buys in a row that never left mean that none gets through. A buy that the venue
/// took starts the row again, with or without a fill, and so does a person's resume.
#[tokio::test]
async fn only_buys_in_a_row_that_never_left_pause_opening() -> Result<()> {
    let t = TestRun::init(false).await?;
    let c = db::open(&t.path)?;
    t.x.api.jwt().await?;
    // The venue takes an order, and the book has moved away from it.
    *t.calls.status.lock().unwrap() = "EXPIRED".to_owned();
    let mut n = 0;
    let mut row = 0;
    let mut last = String::new();
    // Refused, taken, or a resume between two buys.
    for (step, what) in ["-", "-", "+", "-", "-", "resume", "-", "-", "-"]
        .into_iter()
        .enumerate()
    {
        if what == "resume" {
            db::control(&c, db::Control::Resume)?;
            row = 0;
            continue;
        }
        n += 1;
        let until = if what == "-" { now() + 60_000 } else { 0 };
        let h = t.buy(n, amount("50"))?.context("no order")?;
        t.x.api.back_off_until(until);
        t.x.dispatch(&t.net, &t.take()?.unwrap()).await?;
        if what == "+" {
            t.x.poll(&t.net, &t.take()?.unwrap()).await?;
            let k = format!("terminal:{h}");
            let (state, qty, _) = db::get::<(String, Amount, i64)>(&c, &k)?.unwrap();
            db::put(&c, &k, &(state, qty, now() - 10_000))?;
            t.x.poll(&t.net, &t.take()?.unwrap()).await?;
            row = 0;
        } else {
            row += 1;
        }
        let i = Intent::by_hash(&c, &h)?.unwrap();
        assert_eq!((i.status, i.filled.qty), (Status::Cancelled, ZERO));
        assert_eq!(db::flag(&c, "pause")?, row == 3, "step {step}");
        let newest = told(&c, RESULT)?.pop().unwrap();
        if row == 3 {
            // One message, the pause, and not another about the order.
            assert_eq!(newest, last);
        } else {
            assert_eq!(newest.contains("没有花钱"), what == "-", "{newest}");
            let nth = format!("（连续第 {row} 笔，满 3 笔才暂停）");
            assert_eq!(newest.ends_with(&nth), what == "-", "{newest}");
        }
        last = newest;
    }
    assert_eq!(t.calls.submits.load(SeqCst), 1);
    let why = told(&c, PAUSED)?;
    assert_eq!(why.len(), 1, "{why:?}");
    assert!(
        why[0].contains(
            "\n连续 3 笔买单没有发出，没有花钱。最近一笔：订单未发出（交易接口退避中），已作废\n市场 77 · 跟随 "
        ) && why[0].ends_with(" · 买涨"),
        "{why:?}"
    );
    let shown = crate::check::pause_reason(&c, now())?;
    assert!(shown.contains("订单未发出（交易接口退避中）"), "{shown}");

    // Nothing opens until a person has looked, and then the count starts again.
    assert!(t.buy(20, amount("50"))?.is_none());
    db::control(&c, db::Control::Resume)?;
    for n in 21..24 {
        assert!(!db::flag(&c, "pause")?, "{n}");
        t.x.api.back_off_until(0);
        t.buy(n, amount("50"))?.context("no order")?;
        t.x.api.back_off_until(now() + 60_000);
        t.x.dispatch(&t.net, &t.take()?.unwrap()).await?;
    }
    assert!(db::flag(&c, "pause")?);
    assert_eq!(told(&c, PAUSED)?.len(), 2);
    Ok(())
}

/// What stands between two buys that never left: a sale says nothing about buys, and a
/// record that cannot be read ends the row but never holds an order up.
#[tokio::test]
async fn other_orders_between_unsent_buys_neither_count_nor_block() -> Result<()> {
    for (between, paused) in [("sale", true), ("unreadable", false)] {
        let t = TestRun::init(false).await?;
        let c = db::open(&t.path)?;
        t.x.api.jwt().await?;
        for n in 1..4 {
            let h = t.buy(n, amount("50"))?.context("no order")?;
            t.x.api.back_off_until(now() + 60_000);
            t.x.dispatch(&t.net, &t.take()?.unwrap()).await?;
            t.x.api.back_off_until(0);
            assert_eq!(Intent::by_hash(&c, &h)?.unwrap().status, Status::Cancelled);
            assert_eq!(db::flag(&c, "pause")?, paused && n == 3, "{between} {n}");
            if n == 1 {
                let mut i = Intent::by_hash(&c, &h)?.unwrap();
                i.side = Side::Sell;
                i.status = Status::Filled;
                (i.terminal_reason, i.cancel_source) = (None, None);
                assert!(orders::intent_submitted_to_venue(&i));
                let data = match between {
                    "sale" => serde_json::to_string(&i)?,
                    _ => "{}".to_owned(),
                };
                c.execute(
                    "INSERT INTO intents VALUES('other','other','77','FILLED','other',?)",
                    [data],
                )?;
            }
        }
        assert_eq!(told(&c, RESULT)?.len(), 3 - usize::from(paused));
    }
    Ok(())
}

/// A person stopped opening while a buy was on its way: the buy is voided over that. It is
/// their pause, not one of ours, and nothing says that opening goes on.
#[tokio::test]
async fn a_buy_voided_by_a_persons_stop_leaves_it_theirs() -> Result<()> {
    for (stop, action) in [
        ("pause", db::Control::Pause),
        ("emergency", db::Control::Emergency),
    ] {
        for claimed in [false, true] {
            let t = TestRun::init(false).await?;
            let c = db::open(&t.path)?;
            let h = t.plan(amount("50"))?.context("no order")?;
            let j = if claimed { t.take()? } else { None };
            db::control(&c, action)?;
            match j {
                Some(j) => t.x.dispatch(&t.net, &j).await?,
                None => assert!(t.take()?.is_none()),
            }
            assert_eq!(Intent::by_hash(&c, &h)?.unwrap().status, Status::Cancelled);
            assert_eq!(t.calls.submits.load(SeqCst), 0);
            let text = told(&c, RESULT)?;
            assert_eq!(text.len(), 1, "{stop} {claimed}: {text:?}");
            assert!(text[0].ends_with("\n没有花钱"), "{text:?}");
            assert!(told(&c, PAUSED)?.is_empty() && db::flag(&c, "pause")?);
            let why = crate::check::pause_reason(&c, now())?;
            assert!(why.starts_with("手动暂停"), "{stop} {claimed}: {why}");
        }
    }
    Ok(())
}

/// A money limit becomes tighter while a buy of 5 U is on its way. The buy was made under the
/// old one and must not go out any more. What still leaves room for it does not stop it.
#[test]
fn a_limit_tightened_before_a_buy_is_sent_stops_it() -> Result<()> {
    use crate::risk::{Risk, WalletRule};
    type Change = fn(&mut Risk, &mut WalletRule);
    async fn case((name, room, tight, why): (&str, Change, Change, &str)) -> Result<()> {
        // Looked at when the loop takes the order, and again right before it is sent.
        for (goes, claimed) in [(false, false), (false, true), (true, false), (true, true)] {
            let case = format!("{name}, claimed {claimed}, room {goes}");
            let t = TestRun::init(false).await?;
            let c = db::open(&t.path)?;
            let mut risk = Risk::of(&t.net.cfg);
            risk.total_loss = amount("20");
            db::put(&c, "risk", &risk)?;
            // 3 U are lost already, today and since the total loss limit was set.
            db::put(
                &c,
                "total_loss",
                &json!({"since": now() - 60_000, "net_wei": -3_000_000_000_000_000_000_i64}),
            )?;
            let mut portfolio = Portfolio::load(&c, &t.net.cfg, now())?;
            portfolio.loss = amount("3");
            portfolio.save(&c)?;
            let h = t.plan(amount("50"))?.context("no order")?;
            let j = if claimed { t.take()? } else { None };
            let text = told(&c, RESULT)?;
            assert_eq!(j.is_some(), claimed, "{case}: {text:?}");
            let mut rule = WalletRule::default();
            if goes {
                room(&mut risk, &mut rule);
            } else {
                tight(&mut risk, &mut rule);
            }
            db::put(&c, "risk", &risk)?;
            let leader = t.net.watch.accounts[0].address.clone();
            crate::risk::set_wallet_rule(&c, &leader, Some(rule), now())?;
            let j = match claimed {
                true => j,
                false => t.take()?,
            };
            let text = told(&c, RESULT)?;
            assert_eq!(j.is_some(), claimed || goes, "{case}: {text:?}");
            if let Some(j) = j {
                t.x.dispatch(&t.net, &j).await?;
            }
            assert_eq!(t.calls.submits.load(SeqCst), usize::from(goes), "{case}");
            if goes {
                continue;
            }
            assert_eq!(
                Intent::by_hash(&c, &h)?.unwrap().status,
                Status::Cancelled,
                "{case}"
            );
            let text = told(&c, RESULT)?;
            assert_eq!(text.len(), 1, "{case}: {text:?}");
            assert!(
                text[0].contains(&format!("未买上，发出前复核没有通过：{why}")),
                "{case}: {text:?}"
            );
        }
        Ok(())
    }
    let cases: [(&str, Change, Change, &str); 19] = [
        (
            "one order",
            |r, _| r.max_order = amount("6"),
            |r, _| r.max_order = ONE,
            "单笔金额超限",
        ),
        (
            "one market",
            |r, _| r.max_market = amount("6"),
            |r, _| r.max_market = ONE,
            "单场累计已满",
        ),
        (
            "the day's loss",
            |r, _| r.loss = amount("9"),
            |r, _| r.loss = amount("6"),
            "当日亏损额度不足",
        ),
        (
            "the total loss",
            |r, _| r.total_loss = amount("9"),
            |r, _| r.total_loss = amount("6"),
            "累计亏损额度不足",
        ),
        (
            "share of the balance",
            |r, _| r.max_balance_pct = amount("0.5"),
            |r, _| r.max_balance_pct = amount("0.02"),
            "单笔余额占比超限",
        ),
        (
            "the wallet's order",
            |_, w| w.max_order = Some(amount("6")),
            |_, w| w.max_order = Some(ONE),
            "单笔金额超限",
        ),
        (
            "the wallet's market",
            |_, w| w.max_market = Some(amount("6")),
            |_, w| w.max_market = Some(ONE),
            "单钱包单场累计已满",
        ),
        (
            "the wallet's open cost",
            |_, w| w.max_open_cost = Some(amount("6")),
            |_, w| w.max_open_cost = Some(ONE),
            "单钱包最大持仓成本已满",
        ),
        (
            "the wallet's day",
            |_, w| w.daily_loss = Some(amount("6")),
            |_, w| w.daily_loss = Some(ONE),
            "单钱包日亏损已满",
        ),
        (
            "the wallet's share of the balance",
            |_, w| w.max_balance_pct = Some(amount("0.5")),
            |_, w| w.max_balance_pct = Some(amount("0.02")),
            "单笔余额占比超限",
        ),
        (
            "the price",
            |r, _| r.max_price = Some(amount("0.6")),
            |r, _| r.max_price = Some(amount("0.3")),
            "超过最高买价",
        ),
        // The book stands at 0.5 and the order may be filled up to its limit of 0.51. A highest
        // price between the two is above what was planned and below what was signed.
        (
            "the signed price",
            |r, _| r.max_price = Some(amount("0.51")),
            |r, _| r.max_price = Some(amount("0.505")),
            "超过最高买价（本单最高可成交到 0.51，最高买价 0.505）",
        ),
        (
            "the wallet's signed price",
            |_, w| w.max_price = Some(amount("0.51")),
            |_, w| w.max_price = Some(amount("0.505")),
            "超过最高买价（本单最高可成交到 0.51，最高买价 0.505）",
        ),
        // The trader paid 0.5 and the order may be filled up to 0.51, which is 0.5 and the
        // chase of 0.01. A chase made smaller leaves the highest price alone and has to hold
        // for what was signed all the same.
        (
            "the chase in percent",
            |r, _| r.max_chase_pct = amount("0.02"),
            |r, _| r.max_chase_pct = amount("0.01"),
            "超过追价上限（本单最高可成交到 0.51，对方均价 0.5，按现在的追价最高 0.505）",
        ),
        (
            "the fixed chase",
            |r, _| r.chase = Some(amount("0.01")),
            |r, _| r.chase = Some(amount("0.004")),
            "超过追价上限（本单最高可成交到 0.51，对方均价 0.5，按现在的追价最高 0.504）",
        ),
        // One of the wallet's own is no way round a smaller one for all.
        (
            "the fixed chase below the wallet's",
            |r, w| (r.chase, w.chase) = (Some(amount("0.2")), Some(amount("0.01"))),
            |r, w| (r.chase, w.chase) = (Some(ZERO), Some(amount("0.01"))),
            "超过追价上限（本单最高可成交到 0.51，对方均价 0.5，按现在的追价最高 0.5）",
        ),
        (
            "the wallet's chase",
            |_, w| w.chase = Some(amount("0.01")),
            |_, w| w.chase = Some(ZERO),
            "超过追价上限（本单最高可成交到 0.51，对方均价 0.5，按现在的追价最高 0.5）",
        ),
        (
            "the wallet's chase by a hair",
            |_, w| w.chase = Some(amount("0.02")),
            |_, w| w.chase = Some(amount("0.0099")),
            "超过追价上限（本单最高可成交到 0.51，对方均价 0.5，按现在的追价最高 0.5099）",
        ),
        (
            "the wallet's chase in percent",
            |_, w| w.max_chase_pct = Some(amount("0.02")),
            |_, w| w.max_chase_pct = Some(amount("0.01")),
            "超过追价上限（本单最高可成交到 0.51，对方均价 0.5，按现在的追价最高 0.505）",
        ),
    ];
    side_by_side(&cases, |one| one.0.to_owned(), case)
}

/// While nothing has changed the last check lets every buy go that was just made, whatever
/// the settings are. Then each limit in turn is set to exactly what the buy needs, which
/// lets it go, and to a hair less, which does not.
#[tokio::test]
async fn the_last_check_agrees_with_the_one_that_made_the_buy() -> Result<()> {
    use crate::orders::Position;
    use crate::risk::{CopyMode, Risk, SizingMode, StreakState, WalletRule};
    struct Dice(u64);
    impl Dice {
        fn of<T: Clone>(&mut self, faces: &[T]) -> T {
            self.0 = self.0.wrapping_mul(6_364_136_223_846_793_005);
            self.0 = self.0.wrapping_add(1_442_695_040_888_963_407);
            faces[(self.0 >> 33) as usize % faces.len()].clone()
        }
        fn u(&mut self, faces: &[&str]) -> Amount {
            amount(self.of(faces))
        }
        fn maybe(&mut self, faces: &[&str]) -> Option<Amount> {
            let on = self.of(&[true, false, false]);
            let u = self.u(faces);
            on.then_some(u)
        }
    }
    let (mut made, mut adds, mut fees, mut rules, mut parts, mut early) = (0, 0, 0, 0, 0, 0);
    let mut chased = 0;
    for seed in 0..240_u64 {
        let mut d = Dice(seed);
        let t = TestRun::init(false).await?;
        let cfg = &t.net.cfg;
        let c = db::open(&t.path)?;
        let leader = t.net.watch.accounts[0].address.clone();
        let mut m = market()?;
        if d.of(&[false, true]) {
            m.protocol = Protocol::Predict;
            m.exchange = PREDICT_EXCHANGE.to_owned();
        }
        // It started a minute ago, or starts in half a minute.
        let before = d.of(&[false, false, true]);
        if before {
            (m.start, m.end) = (m.start + 90_000, m.end + 90_000);
        }
        m.valid_until = m.end;
        t.net.cache.write().await.install(m)?;
        let mut r = Risk::of(cfg);
        (r.sizing_mode, r.ratio) = d.of(&[
            (SizingMode::TargetCash, ZERO),
            (SizingMode::TargetCash, amount("0.012")),
            (SizingMode::TargetShares, amount("0.0137")),
            (SizingMode::Balance, amount("0.13")),
            (SizingMode::TargetNetPosition, amount("0.0173")),
            (SizingMode::TargetNetPosition, amount("0.01")),
        ]);
        r.copy_mode = d.of(&[CopyMode::SingleLeader, CopyMode::Independent]);
        r.fixed = d.u(&["3.7", "5"]);
        r.max_order = d.u(&["4.1", "5", "8.8", "60"]);
        r.max_market = d.u(&["9.3", "14", "80"]);
        r.loss = d.u(&["13", "17.5", "90"]);
        r.total_loss = d.u(&["0", "0", "15", "70"]);
        r.max_balance_pct = d.u(&["0", "0", "0.09", "0.2"]);
        r.dynamic_shrink = d.of(&[false, true]);
        r.max_adds = d.of(&[0, 2, 3]);
        r.add_max_order = d.u(&["0", "0", "3.3"]);
        r.pre_round_max_order = d.u(&["0", "0", "3.6"]);
        r.pre_round_allow_add = d.of(&[true, true, false]);
        // Dice of their own, which leaves all the other settings of a seed as they were.
        let mut chase = Dice(seed ^ 0x9e37_79b9_7f4a_7c15);
        r.max_chase_pct = chase.u(&["0", "0", "0.012", "0.03"]);
        db::put(&c, "risk", &r)?;
        let rule = WalletRule {
            max_order: d.maybe(&["3.9", "6"]),
            max_market: d.maybe(&["9.7", "30"]),
            max_open_cost: d.maybe(&["9.1", "30"]),
            daily_loss: d.maybe(&["9.9", "30"]),
            max_balance_pct: d.maybe(&["0.08", "0.3"]),
            add_max_order: d.maybe(&["3.1", "7"]),
            chase: chase.maybe(&["0.004", "0.03"]),
            max_chase_pct: chase.maybe(&["0.009", "0.05"]),
            ..Default::default()
        };
        // Directly: what a person may enter does not matter here.
        db::put(&c, "wallet_rules", &json!({ &leader: &rule }))?;
        let mut streaks = StreakState::load(&c, now())?;
        streaks
            .wallet_daily_loss
            .insert(leader.clone(), d.u(&["0", "1.9"]));
        streaks.save(&c)?;
        let lost = d.u(&["0", "2.3"]);
        let since = json!({"since": now() - 60_000, "net_wei": -(lost.0 as i64)});
        db::put(&c, "total_loss", &since)?;
        // Another position of the same wallet, or a part of this one, bought before.
        let (held, basis) = (d.of(&["", "77", "78"]), d.u(&["1.1", "2.6"]));
        let mut folio = Portfolio::load(&c, cfg, now())?;
        folio.cash = amount("50");
        folio.loss = lost;
        if !held.is_empty() {
            folio.positions.insert(
                format!("{held}#{leader}"),
                Position {
                    leader: leader.clone(),
                    dir: Direction::U,
                    qty: basis.plus(basis)?,
                    basis,
                    spent: basis,
                    opens: 1,
                    adds: d.of(&[0, 1, 3]),
                    last_buy_ms: 0,
                    // The order that the next fill belongs to as well.
                    buy_order_hashes: d.of(&[vec![], vec![keccak("source")]]),
                    sold: false,
                    seq: 1,
                    leg_cost: basis,
                    leg_proceeds: ZERO,
                    buy_fee_shares: ZERO,
                    rebate_shares: ZERO,
                    buy_proof_height: 0,
                    rebate_checked_height: 0,
                    pre_buy_shares: ZERO,
                },
            );
        }
        folio.save(&c)?;
        let Some(h) = t.plan(amount("50"))? else {
            continue;
        };
        let i = Intent::by_hash(&c, &h)?.context("no order")?;
        let sub = db::get::<Submission>(&c, &format!("job:{h}"))?.context("no job")?;
        let at = sub.created;
        let what = format!("seed {seed}: {r:?} {rule:?} holds {held:?} at {basis}");
        let check = || over_limit(&c, cfg, &i, &sub, at);
        assert_eq!(check()?, None, "{what}");
        made += 1;
        adds += usize::from(i.is_add);
        fees += usize::from(i.fee_hold > ZERO);
        rules += usize::from(rule != WalletRule::default());
        parts += usize::from(i.same_order_partial && r.add_limit(Some(&rule)).most() <= 3);
        early += usize::from(before);

        // What it needs of each limit.
        let (order, cost) = (sub.plan.maker, sub.plan.maker.plus(i.fee_hold)?);
        let (all, here) = match held {
            "" => (ZERO, ZERO),
            "77" => (basis, basis),
            _ => (basis, ZERO),
        };
        let wallet_lost = streaks.wallet_daily_loss[&leader];
        // The lowest price that both the average planned and the ratio signed stay within.
        let signed = sub.plan.maker.ceil_ratio(ONE, sub.plan.taker)?;
        let price = sub.plan.price.max(signed);
        assert!(price <= i.limit, "{price} {}: {what}", i.limit);
        // And the chase that leaves the ratio signed within the trader's price and it.
        assert_eq!(i.chase_refs, [i.vwap], "{what}");
        let above = signed.saturating_sub(i.vwap);
        chased += usize::from(above > ZERO);
        type Set = fn(&mut Risk, &mut WalletRule, Amount);
        let limits: [(&str, Set, Amount); 14] = [
            ("超过最高买价", |r, _, x| r.max_price = Some(x), price),
            ("超过最高买价", |_, w, x| w.max_price = Some(x), price),
            ("超过追价上限", |r, _, x| r.chase = Some(x), above),
            ("超过追价上限", |_, w, x| w.chase = Some(x), above),
            ("单笔金额超限", |r, _, x| r.max_order = x, order),
            ("单笔金额超限", |_, w, x| w.max_order = Some(x), order),
            ("单场累计已满", |r, _, x| r.max_market = x, here.plus(cost)?),
            (
                "当日亏损额度不足",
                |r, _, x| r.loss = x,
                lost.plus(all)?.plus(cost)?,
            ),
            (
                "累计亏损额度不足",
                |r, _, x| r.total_loss = x,
                lost.plus(all)?.plus(cost)?,
            ),
            (
                "单钱包单场累计已满",
                |_, w, x| w.max_market = Some(x),
                here.plus(cost)?,
            ),
            (
                "单钱包最大持仓成本已满",
                |_, w, x| w.max_open_cost = Some(x),
                all.plus(cost)?,
            ),
            (
                "单钱包日亏损已满",
                |_, w, x| w.daily_loss = Some(x),
                wallet_lost.plus(all)?.plus(cost)?,
            ),
            (
                "单次加仓金额超限",
                |_, w, x| w.add_max_order = Some(x),
                order,
            ),
            (
                "盘前单笔金额超限",
                |r, _, x| r.pre_round_max_order = x,
                order,
            ),
        ];
        for (reason, set, needs) in limits {
            if reason == "单次加仓金额超限" && !i.is_add
                || reason == "盘前单笔金额超限" && !before
                || reason == "超过追价上限" && above == ZERO
            {
                continue;
            }
            for (cap, goes) in [(needs, true), (Amount(needs.0 - 1), false)] {
                let (mut r, mut w) = (r.clone(), rule.clone());
                set(&mut r, &mut w, cap);
                db::put(&c, "risk", &r)?;
                db::put(&c, "wallet_rules", &json!({ &leader: w }))?;
                match check()? {
                    None => assert!(goes, "{reason} {cap}: {what}"),
                    Some(why) => {
                        let expected = format!("发出前复核没有通过：{reason}（");
                        assert!(
                            !goes && why.starts_with(&expected),
                            "{reason} {cap}: {why}, {what}"
                        );
                    }
                }
            }
        }
    }
    eprintln!(
        "{made} buys, {adds} add to a position, {fees} hold a fee, {rules} with own rules, \
         {parts} belong to an order that was followed already, {early} come before the start, \
         {chased} signed above the trader's price"
    );
    assert!(
        made >= 80 && adds >= 40 && fees >= 40 && rules >= 70 && parts >= 5 && early >= 15,
        "{made} {adds} {fees} {rules} {parts} {early}"
    );
    assert!(chased >= 60, "{chased}");
    Ok(())
}

/// The switches for the time before a round starts hold for a buy on its way too.
#[tokio::test]
async fn a_buy_before_the_start_does_not_leave_once_that_is_off() -> Result<()> {
    use crate::risk::Risk;
    type Change = fn(&mut Risk);
    // Half a minute before the start.
    let cases: [(Change, bool, bool); 5] = [
        (|_| {}, true, true),
        (|r| r.pre_round_secs = 60, true, true),
        (|r| r.pre_round_secs = 10, false, false),
        (|r| r.allow_pre_round = false, false, false),
        (|r| r.pre_round_allow_add = false, true, false),
    ];
    for (n, (change, opens, adds)) in cases.into_iter().enumerate() {
        let t = TestRun::init(false).await?;
        let mut m = market()?;
        (m.start, m.end) = (m.start + 90_000, m.end + 90_000);
        t.net.cache.write().await.install(m)?;
        let h = t.plan(amount("50"))?.context("no order")?;
        let c = db::open(&t.path)?;
        let mut risk = Risk::of(&t.net.cfg);
        risk.max_adds = 1;
        change(&mut risk);
        db::put(&c, "risk", &risk)?;
        let mut i = Intent::by_hash(&c, &h)?.unwrap();
        let sub = db::get::<Submission>(&c, &format!("job:{h}"))?.unwrap();
        for (is_add, goes) in [(false, opens), (true, adds)] {
            i.is_add = is_add;
            let stop = over_limit(&c, &t.net.cfg, &i, &sub, sub.created)?;
            assert_eq!(stop.is_none(), goes, "{n} {is_add}: {stop:?}");
            assert!(stop.is_none_or(|why| why.contains("：盘前禁开（")));
        }
        // Once the round has started none of this matters.
        i.is_add = false;
        let started = over_limit(&c, &t.net.cfg, &i, &sub, sub.market.start)?;
        assert_eq!(started, None);
    }
    Ok(())
}

/// What a buy did not get may be bought along with the next one. That is asked by the signal
/// it came by, so the order has to carry it to the end.
#[tokio::test]
async fn what_a_buy_did_not_get_keeps_its_signal() -> Result<()> {
    use crate::net_pos::{BuySignal, NetTrackState};
    use crate::risk::{Risk, SizingMode};
    // Of 10 shares for 5 U.
    for (status, qty, cash) in [
        (Status::Cancelled, "0", "0"),
        (Status::PartialCancelled, "6", "3"),
        (Status::Filled, "9.9", "5"),
    ] {
        let t = TestRun::init(false).await?;
        let mut c = db::open(&t.path)?;
        let cfg = &t.net.cfg;
        let mut risk = Risk::of(cfg);
        (risk.sizing_mode, risk.ratio) = (SizingMode::TargetNetPosition, amount("0.01"));
        db::put(&c, "risk", &risk)?;
        let h = t.plan(amount("50"))?.context("no order")?;
        let i = Intent::by_hash(&c, &h)?.unwrap();
        let came = BuySignal {
            vwap: amount("0.5"),
            cash: amount("500"),
            window_ms: cfg.window_ms,
            votes: 1,
            voters: Vec::new(),
            passive: false,
        };
        assert_eq!(i.signal.as_ref(), Some(&came));
        let receipt = Receipt {
            cash: amount(cash),
            qty: amount(qty),
            fee_asset: ZERO,
        };
        db::write(&mut c, |c| {
            orders::reconcile(c, cfg, &h, status, receipt, now())
        })?;
        let left = NetTrackState::load(&c, "77", &i.leader, i.dir)?.unwrap();
        let left: Vec<_> = left.pending_gaps.into_iter().collect();
        assert_eq!(left.len(), 1, "{status:?}: {left:?}");
        assert_eq!(left[0].remaining_shares, amount("10").minus(amount(qty))?);
        assert_eq!(left[0].signal, Some(came), "{status:?}");
    }
    Ok(())
}

#[tokio::test]
async fn an_order_marked_unknown_before_it_was_sent_is_voided_not_stuck() -> Result<()> {
    let t = TestRun::init(false).await?;
    let h = t.plan(amount("10"))?.unwrap();
    // A step before the send marker failed, which marks the order unknown.
    let j = t.take()?.unwrap();
    t.x.unknown(&t.net, &j.hash, "发送前出错").await?;
    let c = db::open(&t.path)?;
    assert_eq!(Intent::by_hash(&c, &h)?.unwrap().status, Status::Unknown);
    assert!(db::flag(&c, "pause")?);
    // Nothing was sent, so the next claim voids it rather than fail on every poll.
    assert!(t.take()?.is_none());
    assert_eq!(Intent::by_hash(&c, &h)?.unwrap().status, Status::Cancelled);
    assert!(!db::pending(&c, None)?);
    assert_eq!(t.calls.submits.load(SeqCst), 0);
    // It paused as an order without a known result. Nothing left and nothing was bought,
    // so opening goes on without a person, and it counts like any buy that never left.
    assert_eq!(told(&c, PAUSED)?.len(), 1);
    assert!(!db::flag(&c, "pause")?);
    let lifted = told(&c, LIFTED)?;
    assert_eq!(lifted.len(), 1);
    assert!(
        lifted[0].contains("这笔订单之前结果不明，现在已确认：没有发出，没有成交\n"),
        "{lifted:?}"
    );
    let result = told(&c, RESULT)?;
    assert!(
        result[0].ends_with("提交前已作废\n没有花钱，也没有暂停开仓（连续第 1 笔，满 3 笔才暂停）"),
        "{result:?}"
    );
    Ok(())
}

/// The third buy in a row that never left pauses opening, also when an error had marked it
/// unknown first: the pause for its unknown result ends, and the one for the row stays.
#[tokio::test]
async fn a_row_of_unsent_buys_pauses_also_when_the_last_was_marked_unknown() -> Result<()> {
    let t = TestRun::init(false).await?;
    let c = db::open(&t.path)?;
    t.x.api.jwt().await?;
    for n in 1..3 {
        t.buy(n, amount("50"))?.context("no order")?;
        t.x.api.back_off_until(now() + 60_000);
        t.x.dispatch(&t.net, &t.take()?.unwrap()).await?;
        t.x.api.back_off_until(0);
    }
    assert!(!db::flag(&c, "pause")?);
    let h = t.buy(3, amount("50"))?.context("no order")?;
    let j = t.take()?.unwrap();
    t.x.unknown(&t.net, &j.hash, "发送前出错").await?;
    assert_eq!(Intent::by_hash(&c, &h)?.unwrap().status, Status::Unknown);
    assert!(db::flag(&c, "pause")? && db::may_end_by_itself(&c)?);
    assert!(t.take()?.is_none());
    assert_eq!(Intent::by_hash(&c, &h)?.unwrap().status, Status::Cancelled);
    assert!(db::flag(&c, "pause")? && !db::may_end_by_itself(&c)?);
    let why = told(&c, PAUSED)?;
    assert_eq!(why.len(), 2, "{why:?}");
    assert!(
        why[1].contains("\n连续 3 笔买单没有发出，没有花钱。"),
        "{why:?}"
    );
    let shown = crate::check::pause_reason(&c, now())?;
    assert!(shown.starts_with("连续 3 笔买单没有发出"), "{shown}");
    // Only a person ends that one.
    assert!(t.buy(4, amount("50"))?.is_none());
    db::control(&c, db::Control::Resume)?;
    assert!(!db::flag(&c, "pause")?);
    Ok(())
}

#[tokio::test]
async fn one_failed_check_of_a_sent_order_does_not_stop_opening() -> Result<()> {
    let t = TestRun::init(false).await?;
    t.plan(amount("10"))?.unwrap();
    let j = t.take()?.unwrap();
    // A failed send turns the order unknown at once.
    assert!(gives_up(&j, now(), t.net.cfg.reconcile_ms));
    t.x.dispatch(&t.net, &j).await?;
    let j = t.take()?.unwrap();
    let sent = j.submission.attempted.unwrap();
    assert!(!j.send);
    // A lookup that times out right after the send is retried at the next poll.
    let grace = t.net.cfg.reconcile_ms;
    assert!(!gives_up(&j, sent + 1000, grace));
    assert!(!gives_up(&j, sent + grace, grace));
    // Once the order has had the time a pending answer gets, it turns unknown.
    assert!(gives_up(&j, sent + grace + 1, grace));
    Ok(())
}

#[tokio::test]
async fn an_unanswered_order_is_voided_only_once_the_chain_passes_its_expiration() -> Result<()> {
    for filled in [false, true] {
        // The POST reached the venue and got no clear answer.
        let t = TestRun::init(true).await?;
        let h = t.plan(amount("50"))?.unwrap();
        let j = t.take()?.unwrap();
        assert!(t.x.dispatch(&t.net, &j).await.is_err());
        assert_eq!(t.calls.submits.load(SeqCst), 1);
        let c = db::open(&t.path)?;
        assert_eq!(Intent::by_hash(&c, &h)?.unwrap().status, Status::Unknown);
        // The venue has no record of it, and the chain shows a fill or none at all.
        t.calls.missing.store(true, SeqCst);
        if !filled {
            *t.calls.status.lock().unwrap() = "NONE".to_owned();
        }
        // Before the signed expiration the order could still fill: it stays unknown.
        let j = t.take()?.unwrap();
        assert!(t.x.poll(&t.net, &j).await.is_err());
        assert_eq!(Intent::by_hash(&c, &h)?.unwrap().status, Status::Unknown);
        t.pass_expiration(&c)?;
        let j = t.take()?.unwrap();
        t.x.poll(&t.net, &j).await?;
        let ended = Intent::by_hash(&c, &h)?.unwrap();
        assert!(!db::pending(&c, None)?);
        let alert: String = c.query_row(
            "SELECT body FROM alerts WHERE id LIKE 'receipt:%:expired'",
            [],
            |r| r.get(0),
        )?;
        if filled {
            // The chain shows a fill the venue does not know.
            assert_eq!(ended.status, Status::Filled);
            assert_eq!(ended.filled.qty, amount("10"));
            assert!(alert.contains("已成交\n"), "{alert}");
        } else {
            assert_eq!(ended.status, Status::Cancelled);
            assert!(alert.contains("签名过期且链上零成交"), "{alert}");
        }
        assert!(alert.contains("HTTP 404。签名已过期"), "{alert}");
        assert_eq!(t.calls.submits.load(SeqCst), 1);
        // The chain has all there is of it, a whole fill or nothing: opening goes on.
        assert!(!db::flag(&c, "pause")?, "{filled}");
        let lifted = told(&c, LIFTED)?;
        let how = if filled {
            "签名已过期，链上记录是全部成交"
        } else {
            "签名已过期，链上没有成交"
        };
        assert!(lifted.len() == 1 && lifted[0].contains(how), "{lifted:?}");
    }
    Ok(())
}

impl TestRun {
    /// A buy that was sent just now and that the venue calls filled, with the fill in block 51.
    async fn sent(&self) -> Result<(Connection, String)> {
        let h = self.plan(amount("10"))?.unwrap();
        self.x.dispatch(&self.net, &self.take()?.unwrap()).await?;
        self.calls.asked.lock().unwrap().clear();
        Ok((db::open(&self.path)?, h))
    }
    /// The requests to the node since the last look.
    fn asked(&self) -> Vec<String> {
        std::mem::take(&mut *self.calls.asked.lock().unwrap())
    }
}
fn status(c: &Connection, h: &str) -> Result<Status> {
    Ok(Intent::by_hash(c, h)?.unwrap().status)
}
/// The record of all watched wallets asks a node for much more than one order needs, and falls
/// behind when the node allows few requests. An order does not wait for it, or results come
/// too late one after the other, and opening stays paused. An order that was sent a while ago
/// waits for a record that keeps up. One that was just sent does not wait for the record's
/// next round either: until it has its result nothing can be bought. Both wait while a
/// reorganisation has stopped everything.
#[tokio::test]
async fn an_order_does_not_wait_for_a_record_that_has_fallen_behind() -> Result<()> {
    let long_ago = JUST_SENT_MS + 1;
    for (age, sent, stopped, end) in [
        (6_000, long_ago, false, Status::Filled),
        (1_000, long_ago, false, Status::Pending),
        (6_000, long_ago, true, Status::Pending),
        (1_000, 0, false, Status::Filled),
        (1_000, JUST_SENT_MS - 500, false, Status::Filled),
        (1_000, 0, true, Status::Pending),
    ] {
        let t = TestRun::init(false).await?;
        let (c, h) = t.sent().await?;
        self::age(&c, &h, sent)?;
        // The block with the fill is not in the record yet. The node has had it for a while.
        let head = Head {
            height: 50,
            hash: keccak("50"),
            time: now() - age,
        };
        db::put(&c, "head", &head)?;
        db::put(&c, "reorg", &stopped)?;
        t.check_once(&h).await?;
        assert_eq!(status(&c, &h)?, end, "{age} {sent} {stopped}");
        assert!(!db::flag(&c, "pause")?);
        let read = db::get::<Evidence>(&c, &format!("proof:{h}"))?;
        let read = read.and_then(|e| e.checkpoint).map(|b| b.height);
        assert_eq!(read, (end == Status::Filled).then_some(51));
    }
    Ok(())
}

/// With the setting on, the result of an order counts and the wallet is read after it at the
/// block two below the tip, once the node calls it final: a block sooner than the three that
/// are configured. Without the setting, and with a node that does not say what is final,
/// both stay where they were. The question for the final block is one request more, and it
/// is asked only while something waits for the answer: a wallet that is read every few
/// seconds for nothing in particular costs what it did.
#[tokio::test]
async fn a_final_block_brings_an_order_and_the_wallet_check_after_it_a_block_sooner() -> Result<()>
{
    let (tip, header, call) = ("eth_blockNumber", "eth_getBlockByNumber", "eth_call");
    // What is asked with and without the question for the final block.
    let costs = |asked: &[String], on: bool| {
        let headers = asked.iter().filter(|m| *m == header).count();
        (asked.len(), headers) == if on { (5, 3) } else { (4, 2) }
    };
    for (name, on, final_below, at) in [
        ("off, the node says", false, 1, 51),
        ("on, the node says", true, 1, 52),
        ("on, the node does not say", true, 0, 51),
    ] {
        let start = || async {
            let t = TestRun::init(false).await?;
            let c = db::open(&t.path)?;
            if on {
                let mut r = crate::risk::Risk::load(&c, &t.net.cfg)?;
                r.final_sooner = true;
                db::put(&c, "risk", &r)?;
            }
            t.calls.final_below.store(final_below, SeqCst);
            Ok::<_, anyhow::Error>((t, c))
        };
        let (t, c) = start().await?;
        let read_at = || {
            let read = db::get::<Value>(&c, "funds:77")?.context("no state")?;
            read["height"].as_u64().context("no height")
        };
        // Nothing waits for the wallet.
        t.asked();
        t.x.snapshot(&t.net, vec![market()?]).await?;
        assert_eq!(read_at()?, 51, "{name}");
        assert_eq!(t.asked(), [tip, header, call, header], "{name}");
        // Now something does, as after an order.
        db::put(&c, "funds_ready", &false)?;
        t.calls.reads_below.store(54 - at, SeqCst);
        t.x.snapshot(&t.net, vec![market()?]).await?;
        assert_eq!(read_at()?, at, "{name}");
        assert!(db::flag(&c, "funds_ready")?, "{name}");
        assert!(costs(&t.asked(), on), "{name}");
        // An order that fills in the block two below the tip. Nobody has asked this node
        // what is final, and the wallet has been read since the order went out: the order
        // waits for its result all the same.
        let (t, _) = start().await?;
        let (c, h) = t.sent().await?;
        db::put(&c, "funds_ready", &true)?;
        t.calls.fill_block.store(52, SeqCst);
        t.check_once(&h).await?;
        let end = if at == 52 {
            Status::Filled
        } else {
            Status::Pending
        };
        assert_eq!(status(&c, &h)?, end, "{name}");
        // How far the order has been read, with or without a fill.
        let proof = db::get::<Evidence>(&c, &format!("proof:{h}"))?;
        let proof = proof.and_then(|e| e.checkpoint).map(|b| b.height);
        assert_eq!(proof, Some(at), "{name}");
        assert_eq!(db::get::<u64>(&c, "proof_height:77")?, Some(at), "{name}");
        assert!(!db::flag(&c, "pause")?, "{name}");
        assert!(costs(&t.asked(), on), "{name}");
    }
    Ok(())
}

/// A result that counted by the final block two below the tip is not the last word. The
/// wallet check looks at that block once more when it is as deep as is configured. A node
/// that has another block there then may be wrong for a moment, so it is asked again. If it
/// still has, the market is locked and a person is told: the ledger has an order that the
/// chain may not have. Orders that waited for the full depth are not looked at again.
#[tokio::test]
async fn a_block_that_counted_early_is_looked_at_again_at_full_depth() -> Result<()> {
    for (name, on, gone) in [
        ("without the setting", false, 0),
        ("it stands", true, 0),
        ("gone for one look", true, 1),
        ("gone", true, 2),
    ] {
        let t = TestRun::init(false).await?;
        let c = db::open(&t.path)?;
        let mut r = crate::risk::Risk::load(&c, &t.net.cfg)?;
        r.final_sooner = on;
        r.ioc_buys = true;
        db::put(&c, "risk", &r)?;
        t.calls.ioc.store(true, SeqCst);
        t.calls.final_below.store(1, SeqCst);
        // With the setting the tip is a block lower to begin with, so that the order fills
        // two below it, and not three.
        t.calls.behind.store(u64::from(on), SeqCst);
        let at = 51;
        t.calls.fill_block.store(at, SeqCst);
        let (c, h) = t.sent().await?;
        // No more than the shares that the node says the wallet has.
        let end = t.cut_short(&c, &h, "1").await?;
        assert_eq!(end, Status::PartialCancelled, "{name}");
        let kept = || db::get::<(String, Head, bool)>(&c, &format!("{SOONER}{h}"));
        let block = kept()?.map(|(market, block, missed)| (market, block.height, missed));
        let counted = on.then(|| ("77".to_owned(), at, false));
        assert_eq!(block, counted, "{name}");

        // A wallet check that reads the same block: it is not deep enough to look again.
        let check = async |reads_below: u64| -> Result<()> {
            db::put(&c, "funds_ready", &false)?;
            t.calls.reads_below.store(reads_below, SeqCst);
            t.x.snapshot(&t.net, vec![market()?]).await
        };
        let soon = if on { 2 } else { 3 };
        check(soon).await?;
        assert_eq!(kept()?.is_some(), on, "{name}");
        // One block later it is.
        t.calls.behind.store(0, SeqCst);
        if gone > 0 {
            t.calls.replaced.store(at, SeqCst);
        }
        check(soon).await?;
        let missed = kept()?.map(|(_, _, missed)| missed);
        assert_eq!(missed, (gone > 0).then_some(true), "{name}");
        assert_eq!(told(&c, "市场已冻结")?, Vec::<String>::new(), "{name}");
        if gone == 1 {
            t.calls.replaced.store(0, SeqCst);
        }
        check(soon).await?;
        assert!(kept()?.is_none(), "{name}");
        assert_eq!(db::flag(&c, "lock:77")?, gone == 2, "{name}");
        let locked = told(&c, "市场已冻结")?;
        if gone == 2 {
            assert_eq!(locked.len(), 1, "{locked:?}");
            let order = format!("订单 {h}：买涨 1 份");
            for part in ["那个区块后来却被替换了", order.as_str()] {
                assert!(locked[0].contains(part), "{part}: {locked:?}");
            }
        } else {
            assert_eq!(locked, Vec::<String>::new(), "{name}");
        }
        // Once told, it is over.
        check(soon).await?;
        assert_eq!(told(&c, "市场已冻结")?.len(), locked.len(), "{name}");
    }
    Ok(())
}

/// Fills only count in blocks that stay. When the last block of a check is replaced while its
/// logs are read, or the record has another block of that height, the order is read again.
#[tokio::test]
async fn a_block_that_does_not_stay_gives_no_result() -> Result<()> {
    for of_the_record in [false, true] {
        let t = TestRun::init(false).await?;
        let (c, h) = t.sent().await?;
        let mut head = db::get::<Head>(&c, "head")?.context("no record")?;
        if of_the_record {
            head.hash = keccak("another block");
            db::put(&c, "head", &head)?;
        } else {
            t.calls.replaced.store(51, SeqCst);
        }
        let e = t.x.poll(&t.net, &t.take()?.unwrap()).await.unwrap_err();
        assert_eq!(e.to_string(), "核对执行记录期间区块头变化");
        assert!(t.asked().contains(&"eth_getLogs".to_owned()));
        assert_eq!(status(&c, &h)?, Status::Pending);
        assert!(db::get::<Evidence>(&c, &format!("proof:{h}"))?.is_none());
        t.calls.replaced.store(0, SeqCst);
        head.hash = keccak("51");
        db::put(&c, "head", &head)?;
        t.check_once(&h).await?;
        assert_eq!(status(&c, &h)?, Status::Filled);
    }
    Ok(())
}

/// A check whose node says that it is asked too often waits for that node and goes on from
/// where it was.
#[tokio::test]
async fn the_check_of_an_order_waits_for_a_node_that_is_asked_too_often() -> Result<()> {
    let t = TestRun::init(false).await?;
    let (c, h) = t.sent().await?;
    t.calls.busy.store(1, SeqCst);
    t.x.poll(&t.net, &t.take()?.unwrap()).await?;
    assert_eq!(status(&c, &h)?, Status::Filled);
    let (tip, header, logs) = ("eth_blockNumber", "eth_getBlockByNumber", "eth_getLogs");
    // An order that was just sent asks the node how far it is. The block it names is the
    // record's, so that one is not asked for again.
    assert_eq!(t.asked(), [tip, tip, header, logs, header]);
    Ok(())
}

/// One that was sent a while ago goes by the record, and asks the node for nothing more.
#[tokio::test]
async fn an_order_sent_a_while_ago_asks_the_node_for_no_more_than_before() -> Result<()> {
    let t = TestRun::init(false).await?;
    let (c, h) = t.sent().await?;
    age(&c, &h, JUST_SENT_MS + 1)?;
    t.x.poll(&t.net, &t.take()?.unwrap()).await?;
    assert_eq!(status(&c, &h)?, Status::Filled);
    let (header, logs) = ("eth_getBlockByNumber", "eth_getLogs");
    assert_eq!(t.asked(), [header, logs, header]);
    Ok(())
}

/// Every buy waits for the result of the one before. An order that was just sent is looked
/// at again after about a block, and later ones at the usual pace. While the venue takes no
/// request, only the chain could tell of it, which seldom has all of it so early: each look
/// would be half a dozen requests to a node for nothing.
#[tokio::test]
async fn an_order_that_was_just_sent_is_checked_again_soon() -> Result<()> {
    let t = TestRun::init(false).await?;
    let poll_ms = t.net.cfg.poll_ms;
    assert!(poll_ms > SOON_MS);
    let (c, h) = (db::open(&t.path)?, t.plan(amount("10"))?.unwrap());
    // About to be sent in this round.
    let job = t.take()?.unwrap();
    assert!(job.send && just_sent(&job, now()));
    assert_eq!(pause_ms(&job, now(), poll_ms, 0), SOON_MS);
    t.x.dispatch(&t.net, &job).await?;
    let sent = |c: &Connection| db::get::<Submission>(c, &format!("job:{h}"));
    let at = sent(&c)?.unwrap().attempted.unwrap();
    let job = t.take()?.unwrap();
    assert!(!job.send);
    for (later, soon) in [
        (0, true),
        (JUST_SENT_MS, true),
        (JUST_SENT_MS + 1, false),
        (60_000, false),
    ] {
        let pause = pause_ms(&job, at + later, poll_ms, 0);
        assert_eq!(pause, if soon { SOON_MS } else { poll_ms }, "{later}");
    }
    // A pace that is quicker already stays.
    assert_eq!(pause_ms(&job, at, 200, 0), 200);
    // The venue asked to be left alone until then, and is over it from then on.
    assert_eq!(pause_ms(&job, at, poll_ms, at + 1), poll_ms);
    assert_eq!(pause_ms(&job, at, poll_ms, at), SOON_MS);
    // It is due once that long has gone by since the last look, and at once without one. A
    // clock that was set back does not put it off for longer than that.
    for (last, left) in [
        (None, 0),
        (Some(at), SOON_MS),
        (Some(at - 100), SOON_MS - 100),
        (Some(at - SOON_MS as i64), 0),
        (Some(at - 60_000), 0),
        (Some(at + 60_000), SOON_MS),
    ] {
        assert_eq!(due_in(&job, last, at, poll_ms, 0), left, "{last:?}");
    }
    // One without a result in time has stopped opening. It is not hurried.
    t.x.unknown(&t.net, &h, "late").await?;
    let job = t.take()?.unwrap();
    assert_eq!(job.intent.status, Status::Unknown);
    assert_eq!(pause_ms(&job, at, poll_ms, 0), poll_ms);
    assert_eq!(
        due_in(&job, Some(at), at + 1_000, poll_ms, 0),
        poll_ms - 1_000
    );
    Ok(())
}

/// Waiting for a node does not put off the pause for an order without a result. An order that
/// has paused opening is waited for all the same, because its result ends the pause.
#[tokio::test]
async fn waiting_for_a_node_puts_off_no_pause() -> Result<()> {
    let t = TestRun::init(false).await?;
    let (c, h) = t.sent().await?;
    age(&c, &h, t.net.cfg.reconcile_ms + 1)?;
    t.calls.busy.store(1, SeqCst);
    let began = Instant::now();
    t.check_once(&h).await?;
    assert!(began.elapsed() < Duration::from_secs(1));
    assert_eq!(t.asked().len(), 1);
    assert_eq!(status(&c, &h)?, Status::Unknown);
    assert!(db::flag(&c, "pause")?);
    // The node is still left alone, and then refuses once more.
    t.calls.busy.store(1, SeqCst);
    t.check_once(&h).await?;
    assert_eq!(status(&c, &h)?, Status::Filled);
    assert!(!db::flag(&c, "pause")?);
    Ok(())
}

/// How long the check of an order waits: while opening goes on, until its result is due.
#[tokio::test]
async fn the_patience_of_a_check_ends_when_the_result_is_due() -> Result<()> {
    let t = TestRun::init(false).await?;
    t.sent().await?;
    let mut j = t.take()?.unwrap();
    let sent = j.submission.attempted.unwrap();
    for time in [sent, sent + 29_000, sent + 31_000] {
        assert_eq!(patience(&j, time, 30_000), sent + 30_000);
    }
    j.intent.status = Status::Unknown;
    assert_eq!(
        patience(&j, sent + 31_000, 30_000),
        sent + 31_000 + LATE_PATIENCE_MS
    );
    Ok(())
}

/// The order under check when a follow sell comes.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Checked {
    Known,
    /// The venue does not know it, so it is looked for on chain alone.
    Unheard,
    /// Its result falls due while a node is waited for.
    Due,
    /// It has no result in time, and opening is paused for it.
    Overdue,
}
/// The check of one order waits for a node that takes nothing. A follow sell in another round
/// leaves at once all the same, and the order under check is not given up for that, however
/// long it has waited: the check that gave way has found nothing out.
#[tokio::test]
async fn a_follow_sell_does_not_wait_for_the_check_of_another_order() -> Result<()> {
    use Checked::*;
    tokio::try_join!(
        sell_overtakes_a_check(Known),
        sell_overtakes_a_check(Unheard),
        sell_overtakes_a_check(Due),
        sell_overtakes_a_check(Overdue)
    )?;
    Ok(())
}
async fn sell_overtakes_a_check(checked: Checked) -> Result<()> {
    let mut s = Exit::with(|risk| risk.max_markets = 2).await?;
    let buy = s.t.buy_in(another_market()?, 1, amount("10"))?;
    let buy = buy.context("no buy")?;
    s.send().await?;
    s.before = s.t.calls.submits.load(SeqCst);
    let due = s.t.net.cfg.reconcile_ms;
    let why = "交易所说成交 10 份，链上确认 0 份";
    match checked {
        Checked::Known | Checked::Unheard => {}
        Checked::Due => age(&s.c, &buy, due - 300)?,
        Checked::Overdue => {
            age(&s.c, &buy, due + 1)?;
            s.t.x.unknown(&s.t.net, &buy, why).await?;
        }
    }
    let was = status(&s.c, &buy)?;
    // The check before this one has failed.
    let source = "health:本人订单检查";
    db::put(&s.c, source, &false)?;
    s.t.asked();
    let unheard = checked == Checked::Unheard;
    s.t.calls.missing.store(unheard, SeqCst);
    s.t.calls.busy.store(usize::MAX, SeqCst);
    let (x, net) = (s.t.x.clone(), s.t.net.clone());
    let orders = tokio::spawn(async move { x.orders(&net).await });
    while s.t.calls.asked.lock().unwrap().is_empty() {
        sleep(Duration::from_millis(5)).await;
    }
    // The node is left alone for two seconds from here on, and the check waits for that.
    sleep(Duration::from_millis(400)).await;
    let made = Instant::now();
    let sell = s.sells(1, "1000").await?.intent.context("no sell")?;
    while s.sent() == 0 {
        ensure!(made.elapsed() < Duration::from_secs(1), "the sell waits");
        sleep(Duration::from_millis(5)).await;
    }
    let i = Intent::by_hash(&s.c, &buy)?.unwrap();
    assert_eq!(i.status, was, "{checked:?}");
    let overdue = checked == Checked::Overdue;
    assert_eq!(was == Status::Unknown, overdue);
    assert_eq!(db::flag(&s.c, "pause")?, overdue, "{checked:?}");
    let kept = orders::unsettled(&s.c, &i)?;
    assert_eq!(kept.as_deref(), overdue.then_some(why), "{checked:?}");
    // To give way is no failure of the check, and does not show that it goes well again.
    assert_eq!(db::get::<bool>(&s.c, source)?, Some(false), "{checked:?}");
    let failed: i64 = s.c.query_row(
        "SELECT count(*) FROM audit WHERE kind='health' AND data->>'source'='本人订单检查'
         AND NOT data->>'ok'",
        [],
        |r| r.get(0),
    )?;
    assert_eq!(failed, 0, "{checked:?}");
    // Sending it is over, so the checks go on: the sell gets its own result once the node
    // answers again. This venue knows only the order it took last, and nothing of the buy.
    s.t.calls.missing.store(false, SeqCst);
    let head = Head {
        height: 53,
        hash: keccak("53"),
        time: now(),
    };
    db::put(&s.c, "head", &head)?;
    s.t.calls.busy.store(0, SeqCst);
    while status(&s.c, &sell)? == Status::Pending {
        ensure!(
            made.elapsed() < Duration::from_secs(10),
            "the sell has no result"
        );
        sleep(Duration::from_millis(20)).await;
    }
    orders.abort();
    assert_eq!(status(&s.c, &sell)?, Status::Filled);
    Ok(())
}

/// An order signed 41 blocks ago is read with one request for the logs. A node that gives
/// those of fewer blocks at once is asked for as many as a round of the scan.
#[tokio::test]
async fn the_blocks_since_an_order_are_read_with_few_requests() -> Result<()> {
    for (narrow, checks, requests) in [(0, 1, 1), (12, 4, 7)] {
        let t = TestRun::init(false).await?;
        let (c, h) = t.sent().await?;
        let k = format!("job:{h}");
        let mut sub = db::get::<Submission>(&c, &k)?.context("no order")?;
        sub.from = 10;
        db::put(&c, &k, &sub)?;
        t.calls.narrow.store(narrow, SeqCst);
        for check in 1..=checks {
            assert_eq!(status(&c, &h)?, Status::Pending, "{narrow} {check}");
            t.check_once(&h).await?;
        }
        assert_eq!(status(&c, &h)?, Status::Filled, "{narrow}");
        let logs = t.asked().iter().filter(|m| *m == "eth_getLogs").count();
        assert_eq!(logs, requests, "{narrow}");
    }
    Ok(())
}

/// The node that is asked first has not seen the block with the fill, and says nothing of
/// that when it is asked for logs. It is not believed that there are none.
#[tokio::test]
async fn a_node_that_is_behind_hides_no_fill() -> Result<()> {
    let lagging = Arc::new(Calls::default());
    *lagging.status.lock().unwrap() = "FILLED".to_owned();
    lagging.behind.store(5, SeqCst);
    let behind = server(false, lagging.clone()).await?;
    let t = TestRun::init_after(false, Some(behind.url.clone())).await?;
    let (c, h) = t.sent().await?;
    *lagging.order.lock().unwrap() = t.calls.order.lock().unwrap().clone();
    assert_eq!(t.net.http.leader(), 0);
    t.check_once(&h).await?;
    assert_eq!(status(&c, &h)?, Status::Filled);
    Ok(())
}

const LIFTED: &str = db::LIFTED;
/// How often opening went on by itself.
fn lifts(c: &Connection) -> Result<i64> {
    let n = r#"SELECT count(*) FROM audit WHERE kind='control' AND data='"Lift"'"#;
    Ok(c.query_row(n, [], |r| r.get(0))?)
}
/// What the venue comes to say about an order that waited too long for its result.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Late {
    /// All of it filled, and the next confirmed block shows the fill.
    Filled,
    /// Cancelled with nothing filled.
    Unfilled,
    /// Cancelled with half of it filled.
    Half,
    /// Refused by the venue's own checks, with nothing filled.
    Invalid,
}
impl TestRun {
    /// A sent order that the venue calls filled while the chain does not show all of it:
    /// nothing if not `partly`, else half. It waited for longer than a result may take, so
    /// it is unknown, and opening is paused for it alone.
    async fn unknown_order(&self, partly: bool) -> Result<(Connection, String)> {
        if partly {
            *self.calls.status.lock().unwrap() = "OPEN".to_owned();
            self.calls.partial_open.store(true, SeqCst);
            let all = json!({"status": "FILLED", "amountFilled": "10000000000000000000"});
            *self.calls.answer.lock().unwrap() = Some(all);
        } else {
            // The fill is in the block after the newest confirmed one.
            self.calls.fill_block.store(52, SeqCst);
        }
        let h = self.plan(amount("10"))?.unwrap();
        self.x.dispatch(&self.net, &self.take()?.unwrap()).await?;
        let c = db::open(&self.path)?;
        age(&c, &h, self.net.cfg.reconcile_ms + 1)?;
        self.check_once(&h).await?;
        let i = Intent::by_hash(&c, &h)?.unwrap();
        assert_eq!(i.status, Status::Unknown);
        let why = format!(
            "交易所说成交 10 份，链上确认 {} 份",
            if partly { "5" } else { "0" }
        );
        assert_eq!(orders::unsettled(&c, &i)?, Some(why));
        assert!(db::flag(&c, "pause")? && told(&c, LIFTED)?.is_empty());
        assert_eq!(told(&c, PAUSED)?.len(), 1);
        Ok((c, h))
    }
    /// One round of the order check for `h`, as the loop over open orders does it.
    async fn check_once(&self, h: &str) -> Result<()> {
        let Some(j) = self.take()? else {
            return Ok(());
        };
        if let Err(e) = self.x.poll(&self.net, &j).await
            && gives_up(&j, now(), self.net.cfg.reconcile_ms)
        {
            self.x.unknown(&self.net, h, &e.to_string()).await?;
        }
        Ok(())
    }
    /// The venue's answer for `h` turns into `late`, and the order check sees it until it
    /// counts.
    async fn comes(&self, c: &Connection, h: &str, late: Late) -> Result<Status> {
        if late == Late::Filled {
            // The block with the fill is confirmed.
            *self.calls.status.lock().unwrap() = "FILLED".to_owned();
            self.calls.fill_block.store(52, SeqCst);
            let next = Head {
                height: 52,
                hash: keccak("52"),
                time: now(),
            };
            db::put(c, "head", &next)?;
            self.check_once(h).await?;
            return Ok(Intent::by_hash(c, h)?.unwrap().status);
        }
        let answer = match late {
            Late::Half => json!({"status": "CANCELLED", "amountFilled": "5000000000000000000"}),
            Late::Invalid => json!({"status": "INVALIDATED", "amountFilled": "0"}),
            _ => json!({"status": "CANCELLED", "amountFilled": "0"}),
        };
        if late != Late::Half {
            *self.calls.status.lock().unwrap() = "NONE".to_owned();
        }
        *self.calls.answer.lock().unwrap() = Some(answer);
        // An end like this counts once it is seen twice, with the chain further on.
        self.check_once(h).await?;
        let i = Intent::by_hash(c, h)?.unwrap();
        assert_eq!(i.status, Status::Unknown);
        let why = "交易所已给出结果，等链上再次确认";
        assert_eq!(orders::unsettled(c, &i)?.as_deref(), Some(why));
        let key = format!("terminal:{h}");
        let (state, qty, _) = db::get::<(String, Amount, i64)>(c, &key)?.context("seen")?;
        db::put(c, &key, &(state, qty, now() - 10_000))?;
        self.check_once(h).await?;
        Ok(Intent::by_hash(c, h)?.unwrap().status)
    }
}

/// An order whose result did not come in time pauses opening, so that nothing is sent
/// twice. When the result then comes and is a whole fill or no fill at all, nothing is
/// left for a person to look at: opening goes on, and a message says so. On 2026-12-24 a
/// buy that had filled kept opening paused for hours, and 73 buys went by.
#[tokio::test]
async fn opening_goes_on_once_an_order_without_a_result_is_filled_or_not_at_all() -> Result<()> {
    for (late, ends, how) in [
        (Late::Filled, Status::Filled, "全部成交"),
        (Late::Unfilled, Status::Cancelled, "没有成交"),
    ] {
        let t = TestRun::init(false).await?;
        let (c, h) = t.unknown_order(false).await?;
        let paused = told(&c, PAUSED)?;
        let text = format!(
            "\n订单结果不明：交易所说成交 10 份，链上确认 0 份\n市场 77，策略订单 {h}，禁止重复提交\n结果确认后，如果是全部成交或没有成交，又没有别的暂停原因，会自动恢复开仓。否则核对剩余持仓后人工解除"
        );
        assert!(paused[0].ends_with(&text), "{paused:?}");
        assert!(db::may_end_by_itself(&c)?);
        let (epoch, resumed) = (db::control_epoch(&c)?, db::resumed(&c)?);
        assert_eq!(t.comes(&c, &h, late).await?, ends, "{late:?}");
        assert!(!db::flag(&c, "pause")?, "{late:?}");
        assert!(!db::pending(&c, None)?);
        let lifted = told(&c, LIFTED)?;
        assert_eq!((lifted.len(), lifts(&c)?), (1, 1), "{late:?}");
        let body = format!(
            "市场 77 · 跟随 {} · 买涨\n这笔订单之前结果不明，现在已确认：{how}\n订单 {h}\n没有别的暂停原因，已自动恢复开仓",
            crate::monitor::display_name(&c, &t.net.watch.accounts[0].address)?
        );
        assert!(lifted[0].ends_with(&body), "{lifted:?}");
        // What waited through the pause starts over, and nobody is taken to have looked.
        assert!(db::control_epoch(&c)? > epoch && db::resumed(&c)? == resumed);
        // The order is sent once, and its result is told as for any other.
        assert_eq!(t.calls.submits.load(SeqCst), 1);
        assert_eq!(
            Intent::by_hash(&c, &h)?.unwrap().filled.qty,
            amount(if late == Late::Filled { "10" } else { "0" })
        );
        // A later check of the same order changes nothing.
        t.check_once(&h).await?;
        assert_eq!((told(&c, LIFTED)?.len(), lifts(&c)?), (1, 1));
    }
    Ok(())
}

/// An end that leaves something to look at keeps opening paused: part of the order filled,
/// or the venue refused it.
#[tokio::test]
async fn opening_stays_paused_when_an_order_without_a_result_ends_in_part_or_refused() -> Result<()>
{
    for (late, ends) in [
        (Late::Half, Status::PartialCancelled),
        (Late::Invalid, Status::Failed),
    ] {
        let t = TestRun::init(false).await?;
        let (c, h) = t.unknown_order(late == Late::Half).await?;
        assert_eq!(t.comes(&c, &h, late).await?, ends, "{late:?}");
        assert!(db::flag(&c, "pause")?, "{late:?}");
        assert!(told(&c, LIFTED)?.is_empty() && lifts(&c)? == 0, "{late:?}");
        assert!(!db::may_end_by_itself(&c)?);
        db::control(&c, db::Control::Resume)?;
    }
    Ok(())
}

/// Whatever else paused opening keeps it paused when the order turns out well: another
/// automatic pause, a person's pause or emergency stop, a chain reorganisation stop, a
/// pause from before the ledger kept its causes, and a market order that the venue left
/// resting in its book.
#[tokio::test]
async fn an_order_that_turns_out_well_ends_no_pause_but_its_own() -> Result<()> {
    for other in ["exit", "pause", "emergency", "reorg", "before", "resting"] {
        let t = TestRun::init(false).await?;
        let (c, h) = if other == "resting" {
            // Shown as open for longer than a result may take: removed, and unknown.
            let (c, h) = t.waiting(false).await?;
            t.check_once(&h).await?;
            assert_eq!(Intent::by_hash(&c, &h)?.unwrap().status, Status::Unknown);
            assert_eq!(t.calls.cancels.load(SeqCst), 1);
            (c, h)
        } else {
            t.unknown_order(false).await?
        };
        match other {
            "exit" => db::pause(&c, "dust:0xother", "退出订单未全部成交，已暂停开仓")?,
            "pause" => db::control(&c, db::Control::Pause)?,
            "emergency" => db::control(&c, db::Control::Emergency)?,
            "reorg" => db::put(&c, "reorg", &true)?,
            // As a version without the list of causes left it.
            "before" => {
                c.execute("DELETE FROM kv WHERE key='pause_causes'", [])?;
                db::pause(&c, "later", "退出订单未全部成交，已暂停开仓")?;
            }
            _ => {}
        }
        assert!(!db::may_end_by_itself(&c)?, "{other}");
        assert_eq!(t.comes(&c, &h, Late::Filled).await?, Status::Filled);
        assert!(db::flag(&c, "pause")?, "{other}");
        assert!(told(&c, LIFTED)?.is_empty() && lifts(&c)? == 0, "{other}");
        // The cause that is left is the one a person reads.
        let why = crate::check::pause_reason(&c, now())?;
        match other {
            "exit" | "before" => assert!(why.starts_with("退出订单未全部成交"), "{why}"),
            "pause" | "emergency" => assert!(why.starts_with(crate::check::BY_HAND), "{why}"),
            "resting" => assert!(why.starts_with("市价单发出 "), "{why}"),
            _ => assert!(why.starts_with("订单结果不明："), "{why}"),
        }
        // A person ends it as before.
        if other == "reorg" {
            assert!(db::control(&c, db::Control::Resume).is_err());
            continue;
        }
        db::control(&c, db::Control::Resume)?;
        assert!(!db::flag(&c, "pause")? && !db::flag(&c, "emergency")?);
    }
    Ok(())
}

impl TestRun {
    /// A sent market order that the venue still shows as open when it should have matched
    /// or ended. Opening has paused for it, and the venue has answered the request to
    /// remove it in the list `removal` of its answer.
    async fn shown_open(&self, removal: &str) -> Result<(Connection, String)> {
        *self.calls.removal.lock().unwrap() = removal.to_owned();
        *self.calls.status.lock().unwrap() = "OPEN".to_owned();
        let h = self.plan(amount("10"))?.unwrap();
        self.x.dispatch(&self.net, &self.take()?.unwrap()).await?;
        let c = db::open(&self.path)?;
        age(&c, &h, OPEN_GRACE_MS + 400)?;
        self.check_once(&h).await?;
        assert_eq!(Intent::by_hash(&c, &h)?.unwrap().status, Status::Pending);
        assert_eq!(self.calls.cancels.load(SeqCst), 1);
        assert!(db::flag(&c, "pause")? && told(&c, LIFTED)?.is_empty());
        assert_eq!(told(&c, PAUSED)?.len(), 1);
        Ok((c, h))
    }
    /// The venue comes to give `answer` about the order `h`, which is not a whole fill.
    /// Such an end counts once it is seen twice, with the chain further on.
    async fn ends(&self, c: &Connection, h: &str, answer: Value) -> Result<Status> {
        if answer["amountFilled"] == "0" {
            *self.calls.status.lock().unwrap() = "NONE".to_owned();
        }
        *self.calls.answer.lock().unwrap() = Some(answer);
        self.check_once(h).await?;
        let key = format!("terminal:{h}");
        let (state, qty, _) = db::get::<(String, Amount, i64)>(c, &key)?.context("seen")?;
        db::put(c, &key, &(state, qty, now() - 10_000))?;
        self.check_once(h).await?;
        Ok(Intent::by_hash(c, h)?.unwrap().status)
    }
}
/// A cancelled order without a fill, as the venue tells of it, with its reason if any.
fn cancelled(why: Option<&str>) -> Value {
    let mut answer = json!({"status": "CANCELLED", "amountFilled": "0"});
    if let Some(why) = why {
        answer["statusReason"] = json!(why);
    }
    answer
}

/// A market order fills completely or is cancelled. It does not rest in the book. The
/// venue still shows one as open while its match waits to be settled on chain, and then
/// the bot pauses opening and asks for the order to be removed. Once the order has its
/// result and nothing says that it rested, nothing is left for a person to look at:
/// opening goes on, and a message says so. It used to stay paused whatever became of the
/// order: once for most of a day, after a single order.
#[tokio::test]
async fn opening_goes_on_once_an_order_shown_as_open_ends_without_having_rested() -> Result<()> {
    let own = "没有成交，是平台自己取消的";
    for (removal, end, how) in [
        // The book was not holding it, or the removal was never confirmed: it filled.
        ("noop", None, "全部成交"),
        ("pending", None, "全部成交"),
        ("rejected", None, "全部成交"),
        // The book was not holding it, and the venue cancelled it.
        ("noop", Some(cancelled(None)), own),
        // The venue gives a reason of its own.
        ("pending", Some(cancelled(Some("NO_MARKET_MATCH"))), own),
        ("rejected", Some(cancelled(Some("SETTLEMENT_FAILED"))), own),
        ("noop", Some(cancelled(Some("SYSTEM"))), own),
    ] {
        let name = format!("{removal} {end:?}");
        let t = TestRun::init(false).await?;
        let (c, h) = t.shown_open(removal).await?;
        let who = crate::monitor::display_name(&c, &t.net.watch.accounts[0].address)?;
        let paused = told(&c, PAUSED)?;
        let text = format!(
            " 秒后平台仍显示未完成，已请求移除并继续核对\n市场 77 · 跟随 {who} · 买涨，策略订单 {h}，禁止重复提交\n结果确认后，如果是全部成交，或者平台自己取消、没有成交，又没有别的暂停原因，会自动恢复开仓。否则（比如平台确认它挂在盘口并已移除）核对持仓后人工解除"
        );
        assert!(
            paused[0].contains("\n市价单发出 3.") && paused[0].ends_with(&text),
            "{paused:?}"
        );
        // The status names the order and tells on which results opening goes on.
        assert!(crate::check::pause_reason(&c, now())?.starts_with("市价单发出 3."));
        assert!(db::may_end_by_itself(&c)?, "{name}");
        let way = crate::check::ends_by_itself(&c, "RESUME")?.unwrap();
        assert!(
            way.starts_with(
                "订单结果确认后，如果是全部成交，或者平台自己取消、没有成交，会自动恢复开仓。"
            ),
            "{way}"
        );
        let (epoch, resumed) = (db::control_epoch(&c)?, db::resumed(&c)?);
        let filled = end.is_none();
        let ended = match end {
            None => t.comes(&c, &h, Late::Filled).await?,
            Some(answer) => t.ends(&c, &h, answer).await?,
        };
        let status = if filled {
            Status::Filled
        } else {
            Status::Cancelled
        };
        assert_eq!(ended, status, "{name}");
        assert!(!db::flag(&c, "pause")? && !db::pending(&c, None)?, "{name}");
        let lifted = told(&c, LIFTED)?;
        assert_eq!((lifted.len(), lifts(&c)?), (1, 1), "{name}");
        let body = format!(
            "市场 77 · 跟随 {who} · 买涨\n这笔订单之前显示未完成，现在已确认：{how}\n订单 {h}\n没有别的暂停原因，已自动恢复开仓"
        );
        assert!(lifted[0].ends_with(&body), "{lifted:?}");
        // What waited through the pause starts over, and nobody is taken to have looked.
        assert!(db::control_epoch(&c)? > epoch && db::resumed(&c)? == resumed);
        // Its result came too late: it counts as one of the pauses in a row.
        assert_eq!(db::get::<u32>(&c, "pause_lifts")?, Some(1), "{name}");
        // The order is sent once, and its result is told as for any other.
        assert_eq!(t.calls.submits.load(SeqCst), 1);
        let i = Intent::by_hash(&c, &h)?.unwrap();
        assert_eq!(i.filled.qty, amount(if filled { "10" } else { "0" }));
        if !filled {
            // The venue ended it. The bot's removal found nothing to remove.
            assert_eq!(i.terminal_reason.as_deref(), Some("CANCELLED"), "{name}");
            assert_eq!(i.cancel_source.as_deref(), Some("EXCHANGE"), "{name}");
            let result = told(&c, RESULT)?;
            assert!(
                result
                    .last()
                    .unwrap()
                    .contains("未买上（交易所取消 CANCELLED）"),
                "{result:?}"
            );
        }
        // A later check of the same order changes nothing.
        t.check_once(&h).await?;
        assert_eq!((told(&c, LIFTED)?.len(), lifts(&c)?), (1, 1));
    }
    Ok(())
}

/// Where the venue says that the order did rest in its book, where nothing says how it
/// ended, and where it ends in a way that leaves something to look at, opening stays
/// paused for a person, as it did before.
#[tokio::test]
async fn opening_stays_paused_when_an_order_shown_as_open_rested_or_left_something() -> Result<()> {
    let half = json!({"status": "CANCELLED", "amountFilled": "5000000000000000000"});
    for (name, removal, end, status, by) in [
        // The venue took it out of its book: it rested there, even if it then filled.
        ("removed and filled", "removed", None, Status::Filled, None),
        (
            "removed",
            "removed",
            Some(cancelled(None)),
            Status::Cancelled,
            Some(("BOT_CANCELLED", "BOT")),
        ),
        // Nothing says who ended it.
        (
            "no answer and no reason",
            "pending",
            Some(cancelled(None)),
            Status::Cancelled,
            Some(("CANCELLED", "EXCHANGE")),
        ),
        (
            "locked and no reason",
            "rejected",
            Some(cancelled(None)),
            Status::Cancelled,
            Some(("CANCELLED", "EXCHANGE")),
        ),
        // The venue names the owner's removal, through the API or on chain.
        (
            "by the owner",
            "pending",
            Some(cancelled(Some("USER"))),
            Status::Cancelled,
            Some(("CANCELLED", "EXCHANGE")),
        ),
        (
            "on chain",
            "rejected",
            Some(cancelled(Some("ONCHAIN"))),
            Status::Cancelled,
            Some(("CANCELLED", "EXCHANGE")),
        ),
        (
            "by the owner although the book was empty",
            "noop",
            Some(cancelled(Some("USER"))),
            Status::Cancelled,
            Some(("BOT_CANCELLED", "BOT")),
        ),
        // The venue removed it and gives a reason of its own: it rested all the same.
        (
            "removed for a reason of the venue",
            "removed",
            Some(cancelled(Some("NO_MARKET_MATCH"))),
            Status::Cancelled,
            Some(("CANCELLED", "EXCHANGE")),
        ),
        // Nor does a reason that is not on the venue's list, or one that says that it was
        // there until the market ended.
        (
            "for no reason that it names",
            "pending",
            Some(cancelled(Some(""))),
            Status::Cancelled,
            Some(("CANCELLED", "EXCHANGE")),
        ),
        (
            "for a new reason",
            "pending",
            Some(cancelled(Some("SOMETHING_NEW"))),
            Status::Cancelled,
            Some(("CANCELLED", "EXCHANGE")),
        ),
        (
            "with the market",
            "rejected",
            Some(cancelled(Some("MARKET_RESOLVED"))),
            Status::Cancelled,
            Some(("CANCELLED", "EXCHANGE")),
        ),
        (
            "by the owner, spelled otherwise",
            "noop",
            Some(cancelled(Some("user"))),
            Status::Cancelled,
            Some(("BOT_CANCELLED", "BOT")),
        ),
        // It lasted until its signature expired.
        (
            "expired",
            "noop",
            Some(json!({"status": "EXPIRED", "amountFilled": "0"})),
            Status::Cancelled,
            Some(("EXPIRED", "EXCHANGE")),
        ),
        // Part of it filled, or the venue refused it.
        (
            "half",
            "noop",
            Some(half.clone()),
            Status::PartialCancelled,
            None,
        ),
        (
            "invalid",
            "noop",
            Some(json!({"status": "INVALIDATED", "amountFilled": "0"})),
            Status::Failed,
            None,
        ),
    ] {
        let t = TestRun::init(false).await?;
        t.calls.partial_open.store(name == "half", SeqCst);
        let c = db::open(&t.path)?;
        db::put(&c, "pause_lifts", &(db::LIFTS_IN_A_ROW - 1))?;
        let (c, h) = t.shown_open(removal).await?;
        // Taken out of the book, it waits for a person from then on.
        assert_eq!(db::may_end_by_itself(&c)?, removal != "removed", "{name}");
        let ended = match end {
            None => t.comes(&c, &h, Late::Filled).await?,
            Some(answer) => t.ends(&c, &h, answer).await?,
        };
        assert_eq!(ended, status, "{name}");
        assert!(db::flag(&c, "pause")?, "{name}");
        assert!(told(&c, LIFTED)?.is_empty() && lifts(&c)? == 0, "{name}");
        assert!(!db::may_end_by_itself(&c)?, "{name}");
        // An order that keeps opening paused neither adds to the pauses in a row that
        // ended by themselves nor starts their count again.
        assert_eq!(
            db::get::<u32>(&c, "pause_lifts")?,
            Some(db::LIFTS_IN_A_ROW - 1),
            "{name}"
        );
        let i = Intent::by_hash(&c, &h)?.unwrap();
        if let Some((code, source)) = by {
            assert_eq!(i.terminal_reason.as_deref(), Some(code), "{name}");
            assert_eq!(i.cancel_source.as_deref(), Some(source), "{name}");
        }
        // The cause that is left is the one a person reads, unless the end itself paused.
        if !matches!(status, Status::PartialCancelled | Status::Failed) {
            let why = crate::check::pause_reason(&c, now())?;
            assert!(why.starts_with("市价单发出 3."), "{name}: {why}");
            assert_eq!(told(&c, PAUSED)?.len(), 1, "{name}");
        }
        assert!(crate::check::ends_by_itself(&c, "RESUME")?.is_none());
        // A person ends it as before.
        db::control(&c, db::Control::Resume)?;
        assert!(!db::flag(&c, "pause")? && db::lifts_left(&c)?);
    }
    Ok(())
}

/// A part is what an IOC buy was sent for. One that paused opening while its result was out
/// ends that pause with a part as with a whole fill, and the message says which it was.
/// What kept opening paused before still does: a venue that refused the order, and an
/// order that the venue took out of its book, where a market order should never rest. And
/// a part of a buy that was to fill whole or not at all ends nothing: what it paused
/// opening for is still in force, with the part as one more cause.
#[tokio::test]
async fn the_pause_for_an_ioc_buy_ends_when_the_buy_took_a_part() -> Result<()> {
    let half = json!({"status": "CANCELLED", "amountFilled": "5000000000000000000"});
    for (name, ends, goes_on, told_as) in [
        (
            "unknown, then half",
            Status::PartialCancelled,
            true,
            "这笔订单之前结果不明，现在已确认：部分成交\n",
        ),
        ("unknown, then refused", Status::Failed, false, ""),
        (
            "shown as open, then half",
            Status::PartialCancelled,
            true,
            "这笔订单之前显示未完成，现在已确认：部分成交，其余按 IOC 取消\n",
        ),
        (
            "taken out of the book, then half",
            Status::PartialCancelled,
            false,
            "",
        ),
        (
            "all or nothing: unknown, then half",
            Status::PartialCancelled,
            false,
            "",
        ),
    ] {
        let ioc = !name.starts_with("all or nothing");
        let t = TestRun::init(false).await?;
        if ioc {
            let c = db::open(&t.path)?;
            let mut r = crate::risk::Risk::load(&c, &t.net.cfg)?;
            r.ioc_buys = true;
            db::put(&c, "risk", &r)?;
            t.calls.ioc.store(true, SeqCst);
        }
        let (c, h, ended, says) = match name {
            "unknown, then half"
            | "unknown, then refused"
            | "all or nothing: unknown, then half" => {
                let partly = name.ends_with("half");
                let (c, h) = t.unknown_order(partly).await?;
                let late = if partly { Late::Half } else { Late::Invalid };
                let ended = t.comes(&c, &h, late).await?;
                let says = if ioc {
                    "如果是全部成交、部分成交（这是 IOC 买单，其余由平台正常取消）或没有成交"
                } else {
                    "如果是全部成交或没有成交，又没有别的暂停原因"
                };
                (c, h, ended, says)
            }
            _ => {
                t.calls.partial_open.store(true, SeqCst);
                let removal = if name.starts_with("taken") {
                    "removed"
                } else {
                    "noop"
                };
                let (c, h) = t.shown_open(removal).await?;
                let ended = t.ends(&c, &h, half.clone()).await?;
                let says = "或者平台自己取消了没成交的部分（这是 IOC 买单，能成交多少算多少）";
                (c, h, ended, says)
            }
        };
        assert_eq!(Intent::by_hash(&c, &h)?.unwrap().ioc, ioc, "{name}");
        // What an order paused opening for while it had no result stays in force unless
        // opening goes on: also after a part of a buy that was to fill whole.
        if name.contains("unknown") {
            assert_eq!(
                db::paused_for(&c, &orders::unsettled_key(&h))?,
                !goes_on,
                "{name}"
            );
        }
        // The pause said from the start how it would end.
        let paused = told(&c, PAUSED)?;
        assert!(paused[0].contains(says), "{name}: {paused:?}");
        assert_eq!(ended, ends, "{name}");
        assert_eq!(db::flag(&c, "pause")?, !goes_on, "{name}");
        let lifted = told(&c, LIFTED)?;
        assert_eq!(
            (lifted.len(), lifts(&c)?),
            (usize::from(goes_on), i64::from(goes_on)),
            "{name}: {lifted:?}"
        );
        // The part of an IOC buy is no new cause of its own, unless the bot had it taken out
        // of the book.
        let by_design = Intent::by_hash(&c, &h)?.unwrap().part_by_design;
        assert_eq!(by_design, goes_on, "{name}");
        assert_eq!(
            paused.len(),
            if goes_on { 1 } else { 2 },
            "{name}: {paused:?}"
        );
        if goes_on {
            assert!(lifted[0].contains(told_as), "{name}: {lifted:?}");
            assert_eq!(Intent::by_hash(&c, &h)?.unwrap().filled.qty, amount("5"));
        } else {
            db::control(&c, db::Control::Resume)?;
        }
        assert_eq!(t.calls.submits.load(SeqCst), 1, "{name}");
    }
    Ok(())
}

/// The venue may take an order out of its book and say so only later, or not at all. Asked
/// again, it then answers that its book is not holding the order. That is no sign that the
/// order never rested, unless the first request cannot have done anything.
#[tokio::test]
async fn an_empty_book_says_nothing_after_a_removal_without_a_clear_answer() -> Result<()> {
    // What the venue answers first, how the order ends, and whether opening goes on.
    for (first, end, goes_on) in [
        ("pending", Some(cancelled(None)), false),
        ("503", Some(cancelled(None)), false),
        // The bot stopped before the answer came.
        ("stopped", Some(cancelled(None)), false),
        ("rejected", Some(cancelled(None)), true),
        ("403", Some(cancelled(None)), true),
        // It filled, or the venue names a reason of its own.
        ("pending", None, true),
        ("503", Some(cancelled(Some("NO_MARKET_MATCH"))), true),
    ] {
        let name = format!("{first} {end:?}");
        let t = TestRun::init(false).await?;
        let sent = |c: &Connection, h: &str| -> Result<Submission> {
            db::get(c, &format!("job:{h}"))?.context("no order")
        };
        let (c, h) = if first == "stopped" {
            let (c, h) = t.shown_open("rejected").await?;
            let mut sub = sent(&c, &h)?;
            sub.removal_unclear = true;
            db::put(&c, &format!("job:{h}"), &sub)?;
            (c, h)
        } else {
            t.shown_open(first).await?
        };
        let unclear = !matches!(first, "rejected" | "403");
        let sub = sent(&c, &h)?;
        assert_eq!(
            (sub.cancel_requested, sub.not_held, sub.removal_unclear),
            (false, false, unclear),
            "{name}"
        );
        // A request that got no answer says nothing of the next one.
        *t.calls.removal.lock().unwrap() = "noop".to_owned();
        t.check_once(&h).await?;
        assert_eq!(t.calls.cancels.load(SeqCst), 2, "{name}");
        let sub = sent(&c, &h)?;
        assert_eq!(
            (sub.cancel_requested, sub.not_held, sub.removal_unclear),
            (true, !unclear, unclear),
            "{name}"
        );
        // It may still turn out to have filled.
        assert!(db::may_end_by_itself(&c)?, "{name}");
        let ended = match end {
            None => t.comes(&c, &h, Late::Filled).await?,
            Some(answer) => t.ends(&c, &h, answer).await?,
        };
        assert!(matches!(ended, Status::Filled | Status::Cancelled));
        assert_eq!(db::flag(&c, "pause")?, !goes_on, "{name}");
        assert_eq!(told(&c, LIFTED)?.len(), usize::from(goes_on), "{name}");
        assert_eq!(t.calls.cancels.load(SeqCst), 2, "{name}");
    }
    // Removed at the second request, it was there until then.
    let t = TestRun::init(false).await?;
    let (c, h) = t.shown_open("pending").await?;
    *t.calls.removal.lock().unwrap() = "removed".to_owned();
    t.check_once(&h).await?;
    assert!(!db::may_end_by_itself(&c)?);
    assert_eq!(t.comes(&c, &h, Late::Filled).await?, Status::Filled);
    assert!(db::flag(&c, "pause")?);
    Ok(())
}

/// A version that did not keep the venue's answer to the removal wrote only that it was
/// answered. Its order may have rested: opening stays paused for a person.
#[tokio::test]
async fn an_order_whose_removal_an_older_version_asked_for_keeps_opening_paused() -> Result<()> {
    for end in [None, Some(cancelled(None))] {
        let t = TestRun::init(false).await?;
        let (c, h) = t.shown_open("noop").await?;
        let key = format!("job:{h}");
        let mut sent = db::get::<Value>(&c, &key)?.unwrap();
        assert!(sent["cancel_requested"] == true && sent["not_held"] == true);
        sent.as_object_mut().unwrap().remove("not_held");
        db::put(&c, &key, &sent)?;
        assert!(!db::may_end_by_itself(&c)?);
        let ended = match end {
            None => t.comes(&c, &h, Late::Filled).await?,
            Some(answer) => t.ends(&c, &h, answer).await?,
        };
        assert!(matches!(ended, Status::Filled | Status::Cancelled));
        assert!(db::flag(&c, "pause")? && told(&c, LIFTED)?.is_empty() && lifts(&c)? == 0);
        // The removal is not asked for again.
        assert_eq!(t.calls.cancels.load(SeqCst), 1);
    }
    Ok(())
}

/// Shown as open for longer than a result may take, the order is one without a result
/// as well. When it turns out well, both pauses end, with one message.
#[tokio::test]
async fn an_order_shown_as_open_and_then_without_a_result_ends_both_pauses_at_once() -> Result<()> {
    for (removal, end) in [
        ("noop", None),
        ("pending", None),
        ("noop", Some(cancelled(None))),
    ] {
        let t = TestRun::init(false).await?;
        let (c, h) = t.shown_open(removal).await?;
        age(&c, &h, t.net.cfg.reconcile_ms)?;
        t.check_once(&h).await?;
        assert_eq!(Intent::by_hash(&c, &h)?.unwrap().status, Status::Unknown);
        assert_eq!(told(&c, PAUSED)?.len(), 2);
        // The removal is asked for again until the venue has answered it.
        let asked = if removal == "noop" { 1 } else { 2 };
        assert_eq!(t.calls.cancels.load(SeqCst), asked, "{removal}");
        assert!(db::may_end_by_itself(&c)?);
        let how = if end.is_none() {
            assert_eq!(t.comes(&c, &h, Late::Filled).await?, Status::Filled);
            "全部成交"
        } else {
            assert_eq!(t.comes(&c, &h, Late::Unfilled).await?, Status::Cancelled);
            "没有成交，是平台自己取消的"
        };
        assert!(!db::flag(&c, "pause")? && !db::pending(&c, None)?);
        let lifted = told(&c, LIFTED)?;
        assert_eq!((lifted.len(), lifts(&c)?), (1, 1), "{lifted:?}");
        let note = format!("\n这笔订单之前显示未完成，现在已确认：{how}\n");
        assert!(lifted[0].contains(&note), "{lifted:?}");
        assert_eq!(db::get::<u32>(&c, "pause_lifts")?, Some(1));
    }
    Ok(())
}

/// Whatever else paused opening keeps it paused when an order that was shown as open turns
/// out never to have rested.
#[tokio::test]
async fn an_order_shown_as_open_ends_no_pause_but_its_own() -> Result<()> {
    for other in ["exit", "pause", "emergency", "reorg", "before"] {
        let t = TestRun::init(false).await?;
        let (c, h) = t.shown_open("noop").await?;
        match other {
            "exit" => db::pause(&c, "dust:0xother", "退出订单未全部成交，已暂停开仓")?,
            "pause" => db::control(&c, db::Control::Pause)?,
            "emergency" => db::control(&c, db::Control::Emergency)?,
            "reorg" => db::put(&c, "reorg", &true)?,
            // As a version without the list of causes left it.
            _ => {
                c.execute("DELETE FROM kv WHERE key='pause_causes'", [])?;
                db::pause(&c, "later", "退出订单未全部成交，已暂停开仓")?;
            }
        }
        assert!(!db::may_end_by_itself(&c)?, "{other}");
        assert_eq!(t.comes(&c, &h, Late::Filled).await?, Status::Filled);
        assert!(db::flag(&c, "pause")?, "{other}");
        assert!(told(&c, LIFTED)?.is_empty() && lifts(&c)? == 0, "{other}");
        let why = crate::check::pause_reason(&c, now())?;
        match other {
            "exit" | "before" => assert!(why.starts_with("退出订单未全部成交"), "{why}"),
            "pause" | "emergency" => assert!(why.starts_with(crate::check::BY_HAND), "{why}"),
            // Under a stop for a chain reorganisation nothing is taken back.
            _ => assert!(why.starts_with("市价单发出 3."), "{why}"),
        }
    }
    Ok(())
}

/// An order that was shown as open got its result too late, like one without a result.
/// After three pauses in a row that ended by themselves the next one stays, and says so
/// from the start.
#[tokio::test]
async fn orders_shown_as_open_count_among_the_pauses_in_a_row_that_end_by_themselves() -> Result<()>
{
    let t = TestRun::init(false).await?;
    db::put(&db::open(&t.path)?, "pause_lifts", &db::LIFTS_IN_A_ROW)?;
    let (c, h) = t.shown_open("noop").await?;
    let paused = told(&c, PAUSED)?;
    let stays = "，禁止重复提交\n之前几笔订单的结果也确认得太慢，这次不会自动恢复。请检查网络、节点和 Predict 接口，核对持仓后人工解除";
    assert!(paused[0].ends_with(stays), "{paused:?}");
    assert!(!db::may_end_by_itself(&c)?);
    assert!(crate::check::ends_by_itself(&c, "RESUME")?.is_none());
    assert_eq!(t.comes(&c, &h, Late::Filled).await?, Status::Filled);
    assert!(db::flag(&c, "pause")? && told(&c, LIFTED)?.is_empty() && lifts(&c)? == 0);
    let paused = told(&c, PAUSED)?;
    assert_eq!(paused.len(), 2, "{paused:?}");
    assert!(
        paused[1].contains("\n连续 4 笔订单的结果确认得太慢，已自动恢复 3 次，这次保持暂停\n")
            && paused[1].contains("\n这笔订单之前显示未完成，现在已确认：全部成交\n"),
        "{paused:?}"
    );
    db::control(&c, db::Control::Resume)?;
    assert!(!db::flag(&c, "pause")? && db::lifts_left(&c)?);

    // The third in a row still ends by itself, and is the last that does.
    let t = TestRun::init(false).await?;
    db::put(
        &db::open(&t.path)?,
        "pause_lifts",
        &(db::LIFTS_IN_A_ROW - 1),
    )?;
    let (c, h) = t.shown_open("noop").await?;
    assert!(db::may_end_by_itself(&c)?);
    assert_eq!(t.comes(&c, &h, Late::Filled).await?, Status::Filled);
    assert!(!db::flag(&c, "pause")? && !db::lifts_left(&c)?);
    assert_eq!(db::get::<u32>(&c, "pause_lifts")?, Some(db::LIFTS_IN_A_ROW));
    Ok(())
}

/// Orders that keep getting their result too late point at something a person has to look
/// at. After three pauses in a row that ended by themselves the next one stays, and says
/// so from the start. A person's resume starts the count again, and so does an order that
/// gets its result in time.
#[tokio::test]
async fn opening_stays_paused_once_too_many_orders_in_a_row_had_no_result_in_time() -> Result<()> {
    let t = TestRun::init(false).await?;
    db::put(&db::open(&t.path)?, "pause_lifts", &db::LIFTS_IN_A_ROW)?;
    let (c, h) = t.unknown_order(false).await?;
    let paused = told(&c, PAUSED)?;
    let stays = "\n之前几笔订单的结果也确认得太慢，这次不会自动恢复。请检查网络、节点和 Predict 接口，核对持仓后人工解除";
    assert!(paused[0].ends_with(stays), "{paused:?}");
    assert!(!db::may_end_by_itself(&c)?);
    assert_eq!(t.comes(&c, &h, Late::Filled).await?, Status::Filled);
    assert!(db::flag(&c, "pause")? && told(&c, LIFTED)?.is_empty() && lifts(&c)? == 0);
    let paused = told(&c, PAUSED)?;
    assert_eq!(paused.len(), 2, "{paused:?}");
    assert!(
        paused[1].contains("\n连续 4 笔订单的结果确认得太慢，已自动恢复 3 次，这次保持暂停\n")
            && paused[1].contains("\n这笔订单之前结果不明，现在已确认：全部成交\n")
            && paused[1].ends_with(
                "\n请检查网络、节点和 Predict 接口，核对持仓后在服务器上执行 sudo bash live.sh resume 解除"
            ),
        "{paused:?}"
    );
    assert!(crate::check::pause_reason(&c, now())?.starts_with("连续 4 笔订单的结果确认得太慢"));
    db::control(&c, db::Control::Resume)?;
    assert!(!db::flag(&c, "pause")? && db::lifts_left(&c)?);

    // One short of that, an order with its result in time starts the count again.
    let t = TestRun::init(false).await?;
    let c = db::open(&t.path)?;
    db::put(&c, "pause_lifts", &(db::LIFTS_IN_A_ROW - 1))?;
    let h = t.plan(amount("50"))?.unwrap();
    t.x.dispatch(&t.net, &t.take()?.unwrap()).await?;
    t.x.poll(&t.net, &t.take()?.unwrap()).await?;
    assert_eq!(Intent::by_hash(&c, &h)?.unwrap().status, Status::Filled);
    assert_eq!(db::get::<u32>(&c, "pause_lifts")?, None);
    Ok(())
}

/// Two orders without a result: opening goes on with the second one's result, not the
/// first one's.
#[tokio::test]
async fn opening_waits_for_every_order_without_a_result() -> Result<()> {
    let t = TestRun::init(false).await?;
    let (c, h) = t.unknown_order(false).await?;
    // Another order of the same kind, in a market of its own, as the ledger keeps it.
    let mut other = Intent::by_hash(&c, &h)?.unwrap();
    other.hash = keccak("another order");
    other.id = keccak("another signal");
    other.market = "78".to_owned();
    other.status = Status::Pending;
    c.execute(
        "INSERT INTO intents VALUES (?,?,?,?,?,?)",
        rusqlite::params![
            other.id,
            other.hash,
            other.market,
            "PENDING",
            other.source,
            serde_json::to_string(&other)?
        ],
    )?;
    orders::reconcile(
        &c,
        &t.net.cfg,
        &other.hash,
        Status::Unknown,
        Receipt::default(),
        now(),
    )?;
    assert_eq!(told(&c, PAUSED)?.len(), 2);
    assert!(db::may_end_by_itself(&c)?);
    // The first one fills: the other still has no result.
    c.execute("UPDATE intents SET status='FILLED' WHERE hash=?", [&h])?;
    assert!(!settled_well(
        &c,
        &Intent::by_hash(&c, &h)?.unwrap(),
        "全部成交"
    )?);
    assert!(db::flag(&c, "pause")? && told(&c, LIFTED)?.is_empty());
    assert!(db::may_end_by_itself(&c)?);
    orders::reconcile(
        &c,
        &t.net.cfg,
        &other.hash,
        Status::Cancelled,
        Receipt::default(),
        now(),
    )?;
    assert!(settled_well(&c, &other, "没有成交")?);
    assert!(!db::flag(&c, "pause")? && told(&c, LIFTED)?.len() == 1);
    Ok(())
}

/// The venue answers, but its answer never settles the order. The order waits with the
/// reason until its signature has expired, and then ends with what the chain shows.
#[tokio::test]
async fn an_answer_that_never_fits_is_settled_from_the_chain_after_the_expiration() -> Result<()> {
    let ten = "10000000000000000000";
    for (answer, partly, code, why) in [
        (Value::Null, false, UNANSWERED, "交易所查不到这笔订单"),
        (Value::Null, true, UNANSWERED, "交易所查不到这笔订单"),
        (json!({}), false, UNUSABLE, "交易所显示还在挂单"),
        (json!({}), true, UNUSABLE, "交易所显示还在挂单"),
        (
            json!({"status": "PAUSED"}),
            false,
            UNUSABLE,
            "交易所给出的状态 PAUSED 对不上这笔订单",
        ),
        (
            json!({"marketId": 78}),
            true,
            UNUSABLE,
            "订单查询与签名意图不符",
        ),
        (
            json!({"status": "FILLED", "amountFilled": ten}),
            true,
            UNUSABLE,
            "交易所说成交 10 份，链上确认 5 份",
        ),
        (
            json!({"status": "CANCELLED", "amountFilled": "0"}),
            true,
            UNUSABLE,
            "交易所说成交 0 份，链上确认 5 份",
        ),
    ] {
        let t = TestRun::init(false).await?;
        let (c, h) = t.waiting(partly).await?;
        *t.calls.answer.lock().unwrap() = Some(answer);
        for _ in 0..2 {
            if let Err(e) = t.x.poll(&t.net, &t.take()?.unwrap()).await {
                t.x.unknown(&t.net, &h, &e.to_string()).await?;
            }
            let i = Intent::by_hash(&c, &h)?.unwrap();
            assert_eq!(i.status, Status::Unknown, "{why}");
            assert_eq!(orders::unsettled(&c, &i)?.as_deref(), Some(why));
        }
        // Told at once, with the pause.
        let paused = format!("risk:unsettled:{h}@0");
        let alert = |id: &str| {
            c.query_row("SELECT body FROM alerts WHERE id=?", [id], |r| {
                r.get::<_, String>(0)
            })
        };
        let told_why = alert(&paused)?;
        let start = format!("订单结果不明：{why}\n市场 77，策略订单 {h}，禁止重复提交\n");
        assert!(told_why.contains(&start), "{told_why}");

        t.pass_expiration(&c)?;
        t.x.poll(&t.net, &t.take()?.unwrap()).await?;
        let i = Intent::by_hash(&c, &h)?.unwrap();
        let (status, qty, code) = if partly {
            (Status::PartialCancelled, "5", None)
        } else {
            (Status::Cancelled, "0", Some(code))
        };
        assert_eq!((i.status, i.filled.qty), (status, amount(qty)), "{why}");
        assert_eq!(i.terminal_reason.as_deref(), code, "{why}");
        assert!(!db::pending(&c, None)?);
        let kept = db::get::<String>(&c, &orders::unsettled_key(&h))?;
        assert_eq!(kept, None, "the reason goes with the result");
        let ended = alert(&format!("receipt:{h}:expired"))?;
        assert!(ended.contains(&format!("\n{why}。签名已过期")), "{ended}");
        assert_eq!(
            ended.contains("请到平台核对"),
            why != "交易所查不到这笔订单",
            "{ended}"
        );
        // Nothing was sent again. Opening stays off until a person has looked, unless the
        // venue never knew the order and nothing of it was filled: there is nothing to see.
        assert_eq!(t.calls.submits.load(SeqCst), 1);
        let clean = code == Some(UNANSWERED);
        assert_eq!(db::flag(&c, "pause")?, !clean, "{why} {partly}");
        assert_eq!(
            told(&c, LIFTED)?.len(),
            usize::from(clean),
            "{why} {partly}"
        );
        db::control(&c, db::Control::Resume)?;
    }
    Ok(())
}

/// How much of itself an order may fill is no part of what is signed, and so not of its hash
/// either. The venue's record of it has to be the kind that was asked for: an order that it
/// keeps as the other kind gets no result from that. A kind it does not name is no reason to
/// wait. The same goes for what the ledger keeps of an order before it is sent.
#[tokio::test]
async fn an_order_of_the_other_kind_is_not_taken_for_ours() -> Result<()> {
    for ioc in [false, true] {
        for (answer, fits) in [
            (json!({}), true),
            (json!({"isFillOrKill": !ioc}), true),
            (json!({"isFillOrKill": ioc}), false),
            (json!({"isFillOrKill": "no"}), false),
        ] {
            let name = format!("IOC {ioc}, {answer}");
            let t = TestRun::init(false).await?;
            let c = db::open(&t.path)?;
            let mut r = crate::risk::Risk::load(&c, &t.net.cfg)?;
            r.ioc_buys = ioc;
            db::put(&c, "risk", &r)?;
            t.calls.ioc.store(ioc, SeqCst);
            *t.calls.status.lock().unwrap() = "FILLED".to_owned();
            *t.calls.answer.lock().unwrap() = Some(answer);
            let h = t.plan(amount("10"))?.context("no order")?;
            let job = t.take()?.context("nothing to send")?;
            assert_eq!(job.intent.ioc, ioc, "{name}");
            t.x.dispatch(&t.net, &job).await?;
            let looked = t.x.poll(&t.net, &t.take()?.context("no order")?).await;
            if fits {
                looked?;
                assert_eq!(status(&c, &h)?, Status::Filled, "{name}");
            } else {
                let why = looked.unwrap_err().to_string();
                assert_eq!(why, "订单查询与签名意图不符", "{name}");
                assert_eq!(status(&c, &h)?, Status::Pending, "{name}");
            }
        }
        // One whose record here says the other kind than its plan never leaves.
        let t = TestRun::init(false).await?;
        let c = db::open(&t.path)?;
        let h = t.plan(amount("10"))?.context("no order")?;
        let k = format!("job:{h}");
        let mut sub = db::get::<Submission>(&c, &k)?.context("no order")?;
        assert!(!sub.plan.ioc);
        sub.plan.ioc = true;
        assert_eq!(sub.plan.hash()?, h);
        db::put(&c, &k, &sub)?;
        let why = t.take().err().context("it was taken")?.to_string();
        assert_eq!(why, "持久化订单与授权不匹配");
        assert_eq!(t.calls.submits.load(SeqCst), 0);
    }
    Ok(())
}

/// A check that gives way to an order to be sent hears of that order the moment it is made.
/// It used to look every 50 ms.
#[tokio::test]
async fn a_check_hears_of_an_order_the_moment_it_is_made() -> Result<()> {
    use futures_util::FutureExt;
    let t = TestRun::init(false).await?;
    {
        let waits = t.x.order_to_send();
        tokio::pin!(waits);
        assert!(waits.as_mut().now_or_never().is_none(), "there is none yet");
        t.plan(amount("10"))?.context("no order")?;
        assert!(waits.as_mut().now_or_never().is_some(), "it still waits");
    }
    // One that was made before anybody waited is not missed.
    assert!(t.x.order_to_send().now_or_never().is_some());
    // The order loop has it now, and the next check waits again.
    t.take()?.context("nothing to send")?;
    assert!(t.x.order_to_send().now_or_never().is_none());
    Ok(())
}

/// A fee the ledger cannot take is told once and never booked, whatever the venue answers.
/// The order waits with that reason until a person closes it.
#[tokio::test]
async fn a_fee_the_ledger_cannot_take_leaves_the_order_to_a_person() -> Result<()> {
    for missing in [false, true] {
        let t = TestRun::init(false).await?;
        let (mut c, h) = t.waiting(true).await?;
        // As much as the shares it bought.
        *t.calls.fee.lock().unwrap() = Some(amount("5"));
        t.calls.missing.store(missing, SeqCst);
        for expired in [false, true] {
            if expired {
                t.pass_expiration(&c)?;
            }
            for _ in 0..3 {
                if let Err(e) = t.x.poll(&t.net, &t.take()?.unwrap()).await {
                    t.x.unknown(&t.net, &h, &e.to_string()).await?;
                }
            }
        }
        let i = Intent::by_hash(&c, &h)?.unwrap();
        assert_eq!((i.status, i.filled.qty), (Status::Unknown, ZERO));
        let why = orders::unsettled(&c, &i)?.unwrap();
        assert!(why.contains("异常手续费"), "{why}");
        let told = |sql: &str| c.query_row(sql, [], |r| r.get::<_, i64>(0));
        for sql in [
            "SELECT count(*) FROM audit WHERE kind='abnormal_fee'",
            "SELECT count(*) FROM alerts WHERE kind='异常手续费告警'",
        ] {
            assert_eq!(told(sql)?, 1, "{sql}");
        }
        assert!(db::flag(&c, "pause")? && db::flag(&c, "lock:77")?);
        let text = settle(&mut c, &t.net.cfg, true, now() + PAST)?;
        assert!(text.contains("链上的成交入不了账") && text.contains(&why));
        let i = Intent::by_hash(&c, &h)?.unwrap();
        assert_eq!((i.status, i.filled.qty), (Status::Cancelled, ZERO));
    }
    Ok(())
}

/// A final answer first seen after the expiration needs no second look: the chain's record
/// is complete, and the venue's own reason is kept.
#[tokio::test]
async fn a_final_answer_after_the_expiration_counts_at_once() -> Result<()> {
    let t = TestRun::init(false).await?;
    let (c, h) = t.waiting(false).await?;
    *t.calls.status.lock().unwrap() = "EXPIRED".to_owned();
    t.x.poll(&t.net, &t.take()?.unwrap()).await?;
    let i = Intent::by_hash(&c, &h)?.unwrap();
    assert_eq!(
        orders::unsettled(&c, &i)?.as_deref(),
        Some("交易所已给出结果，等链上再次确认")
    );
    c.execute("DELETE FROM kv WHERE key LIKE 'terminal:%'", [])?;
    t.pass_expiration(&c)?;
    t.x.poll(&t.net, &t.take()?.unwrap()).await?;
    let i = Intent::by_hash(&c, &h)?.unwrap();
    assert_eq!(i.status, Status::Cancelled);
    assert_eq!(i.terminal_reason.as_deref(), Some("EXPIRED"));
    Ok(())
}

/// The order loop keeps the reason for the order and for the health report.
#[tokio::test]
async fn the_order_loop_says_why_an_order_has_no_result() -> Result<()> {
    let t = TestRun::init(false).await?;
    let (c, h) = t.waiting(false).await?;
    *t.calls.answer.lock().unwrap() = Some(json!({"marketId": 78}));
    let told = async {
        loop {
            let why = db::get::<String>(&c, "why:本人订单检查")?;
            if why.is_some() {
                return Ok::<_, anyhow::Error>(why);
            }
            sleep(Duration::from_millis(5)).await;
        }
    };
    let why = tokio::select! {
        r = t.x.orders(&t.net) => { r?; None },
        v = tokio::time::timeout(Duration::from_secs(5), told) => v??,
    };
    assert_eq!(why.as_deref(), Some("订单查询与签名意图不符"));
    let i = Intent::by_hash(&c, &h)?.unwrap();
    assert_eq!(i.status, Status::Unknown);
    assert_eq!(orders::unsettled(&c, &i)?, why);
    Ok(())
}

/// The kept parts of a ledger that closing an order touches.
fn ledger(c: &Connection) -> Result<Vec<String>> {
    let mut all = vec![];
    for table in ["intents", "kv", "alerts", "audit", "delivery"] {
        let mut q = c.prepare(&format!("SELECT * FROM {table} ORDER BY 1"))?;
        let n = q.column_count();
        let mut rows = q.query([])?;
        while let Some(r) = rows.next()? {
            let row = (0..n).map(|k| r.get::<_, rusqlite::types::Value>(k));
            let row = row.collect::<rusqlite::Result<Vec<_>>>()?;
            all.push(format!("{table} {row:?}"));
        }
    }
    Ok(all)
}

/// Orders the bot cannot settle are explained to a person first, and closed only after a
/// yes and only once nothing more can fill them.
#[tokio::test]
async fn an_order_is_closed_by_hand_only_after_its_expiration_and_a_yes() -> Result<()> {
    let t = TestRun::init(false).await?;
    let cfg = &t.net.cfg;
    let mut c = db::open(&t.path)?;
    let none = "没有等结果的订单，不需要了结";
    assert_eq!(settle(&mut c, cfg, true, now())?, none);
    let (_, h) = t.waiting(false).await?;
    t.x.unknown(&t.net, &h, "节点不再提供这些区块").await?;
    // A yes changes nothing while the order can still fill.
    let before = ledger(&c)?;
    let early = settle(&mut c, cfg, true, now())?;
    assert!(early.contains("现在不能了结") && early.contains("节点不再提供这些区块"));
    assert!(!early.contains("yes") && !early.contains("已了结"));
    assert_eq!(ledger(&c)?, before);
    // Afterwards the text says what a yes would do, and does nothing of it.
    let later = now() + PAST;
    let text = settle(&mut c, cfg, false, later)?;
    for part in [
        "没有结果的原因：节点不再提供这些区块\n已入账 0 份，0 U\n了结后：0 份，0 U。链上记录一直没有读到",
        "机器人没有在运行",
        "sudo bash live.sh settle yes",
    ] {
        assert!(text.contains(part), "{part}: {text}");
    }
    assert_eq!(ledger(&c)?, before);
    // The yes does it, once.
    let text = settle(&mut c, cfg, true, later)?;
    assert!(text.contains("已了结：0 份") && text.contains("live.sh resume"));
    let i = Intent::by_hash(&c, &h)?.unwrap();
    assert_eq!(i.status, Status::Cancelled);
    assert_eq!(i.terminal_reason.as_deref(), Some(BY_HAND));
    assert!(db::flag(&c, "pause")? && !db::pending(&c, None)?);
    let audits = "SELECT count(*) FROM audit WHERE kind='order_settled_by_hand'";
    assert_eq!(c.query_row(audits, [], |r| r.get::<_, i64>(0))?, 1);
    assert_eq!(settle(&mut c, cfg, true, later)?, none);
    // Neither an order nor a cancellation went out for it.
    let sent = (&t.calls.submits, &t.calls.cancels);
    assert_eq!((sent.0.load(SeqCst), sent.1.load(SeqCst)), (1, 0));
    db::control(&c, db::Control::Resume)
}

/// What closing by hand books: the chain's record where the ledger can take it, and what
/// is booked already where it cannot.
#[tokio::test]
async fn closing_by_hand_books_only_what_the_ledger_can_take() -> Result<()> {
    let fills = |qty: &str, cash: &str, fee: &str| Receipt {
        qty: amount(qty),
        cash: amount(cash),
        fee_asset: amount(fee),
    };
    // Fills booked before, the chain's record, what the order ends with, and the note.
    for (partly, chain, ends, note) in [
        (false, fills("5", "2.5", "0.015"), "5", "链上记录只查到"),
        (true, fills("0", "0", "0"), "5", "比已入账的 5 份少"),
        (false, fills("5", "2.5", "5"), "0", "Legacy 买入异常手续费"),
        (false, fills("600", "2.5", "0"), "0", "累计成交超过委托份额"),
    ] {
        let t = TestRun::init(false).await?;
        let (mut c, h) = t.waiting(partly).await?;
        if partly {
            t.x.poll(&t.net, &t.take()?.unwrap()).await?;
        }
        let read = Evidence {
            checkpoint: Some(Head {
                height: 51,
                hash: keccak("51"),
                time: now(),
            }),
            receipt: chain,
        };
        db::put(&c, &format!("proof:{h}"), &read)?;
        let text = settle(&mut c, &t.net.cfg, true, now() + PAST)?;
        assert!(text.contains(note), "{note}: {text}");
        let i = Intent::by_hash(&c, &h)?.unwrap();
        assert_eq!(i.filled.qty, amount(ends), "{note}");
        let status = match ends {
            "0" => Status::Cancelled,
            _ => Status::PartialCancelled,
        };
        assert_eq!(i.status, status, "{note}");
        let held = Portfolio::load(&c, &t.net.cfg, now())?;
        let net = held.positions.get("77").map_or(ZERO, |p| p.qty);
        assert_eq!(net > ZERO, ends != "0", "{note}");
    }
    // An order whose signature record cannot be read is not stuck either.
    let t = TestRun::init(false).await?;
    let (mut c, h) = t.waiting(false).await?;
    db::put(&c, &format!("job:{h}"), &json!({"plan": "?"}))?;
    let hour = 3_600_000;
    let text = settle(&mut c, &t.net.cfg, true, now() + hour - 60_000)?;
    assert!(text.contains("现在不能了结"), "{text}");
    settle(&mut c, &t.net.cfg, true, now() + hour + 1000)?;
    assert!(!db::pending(&c, None)?);
    Ok(())
}

/// A check of an order that was under way while a person closed it changes nothing.
#[tokio::test]
async fn a_check_under_way_leaves_an_order_alone_that_a_person_closed() -> Result<()> {
    let t = TestRun::init(false).await?;
    let (mut c, h) = t.waiting(false).await?;
    let under_way = t.take()?.unwrap();
    settle(&mut c, &t.net.cfg, true, now() + PAST)?;
    let closed = |c: &Connection| -> Result<_> {
        let i = serde_json::to_value(Intent::by_hash(c, &h)?)?;
        let told = "SELECT count(*) FROM alerts WHERE kind='本人订单核对'";
        Ok((i, c.query_row(told, [], |r| r.get::<_, i64>(0))?))
    };
    let before = closed(&c)?;
    assert_eq!(before.1, 1);
    // The venue shows a fill now, or nothing at all.
    *t.calls.status.lock().unwrap() = "FILLED".to_owned();
    t.x.poll(&t.net, &under_way).await?;
    t.x.unknown(&t.net, &h, "迟到的错误").await?;
    t.pass_expiration(&c)?;
    t.calls.missing.store(true, SeqCst);
    t.x.poll(&t.net, &under_way).await?;
    assert_eq!(closed(&c)?, before);
    assert_eq!(db::get::<String>(&c, &orders::unsettled_key(&h))?, None);
    Ok(())
}

#[tokio::test]
async fn an_exit_needs_no_place_on_the_list_but_an_entry_does() -> Result<()> {
    let t = TestRun::init(false).await?;
    t.plan(amount("10"))?.unwrap();
    let j = t.take()?.unwrap();
    let c = db::open(&t.path)?;
    let time = now();
    assert!(allowed(&c, &j.intent, &j.submission, time)?);
    // The leader was taken off the list after the position was opened.
    db::put(&c, follow::IN_FORCE, &Vec::<String>::new())?;
    assert!(!allowed(&c, &j.intent, &j.submission, time)?);
    // A ledger without a follow list, never started by this version, sends no entry.
    c.execute("DELETE FROM kv WHERE key=?", [follow::IN_FORCE])?;
    assert!(!allowed(&c, &j.intent, &j.submission, time)?);
    let mut exit = j.submission.clone();
    exit.plan.buy = false;
    assert!(allowed(&c, &j.intent, &exit, time)?);
    // Every other guard still holds an exit back.
    db::control(&c, db::Control::Emergency)?;
    assert!(!allowed(&c, &j.intent, &exit, time)?);
    Ok(())
}

#[test]
fn rounding_a_sell_is_not_a_missed_exit_but_missing_depth_is() -> Result<()> {
    let held: Amount = "9.876543210987654321".parse()?;
    // The plan keeps five significant digits of the size.
    let step = size_step(held);
    let sent = Amount(held.0 / step * step);
    assert_eq!(sent, "9.8765".parse()?);
    assert!(!missed_exit(Status::Filled, held, sent));
    // Large positions round in bigger steps, still not an exit left undone.
    let big: Amount = "12345.678901".parse()?;
    let step = size_step(big);
    assert!(!missed_exit(
        Status::Filled,
        big,
        Amount(big.0 / step * step)
    ));
    // Less depth than the position, or no fill at all, is.
    assert!(missed_exit(Status::Filled, held, "5".parse()?));
    assert!(missed_exit(Status::Cancelled, held, sent));
    assert!(missed_exit(Status::PartialCancelled, held, sent));
    Ok(())
}

#[test]
fn a_filled_buy_may_get_fewer_shares_within_its_slippage_but_a_sell_sells_its_size() -> Result<()> {
    let size: Amount = "9.8765".parse()?;
    // The venue sizes a buy from its signed cost, a wei over the built size here.
    let most = Amount(size.0 + 1);
    let least: Amount = "9.6437046".parse()?;
    let fewer: Amount = "9.7".parse()?;
    for shares in [most, size, fewer, least] {
        assert_eq!(
            final_state("FILLED", shares, shares, most, least, false)?,
            Status::Filled
        );
    }
    // Under the signed minimum, or over what the cost buys, is never a fill.
    let under = Amount(least.0 - 1);
    assert!(final_state("FILLED", under, under, most, least, false).is_err());
    let over = Amount(most.0 + 1);
    assert!(final_state("FILLED", over, over, most, least, false).is_err());
    // Shares still awaiting confirmations keep the order open.
    assert_eq!(
        final_state("FILLED", fewer, least, most, least, false)?,
        Status::Pending
    );
    // A sell gives exactly its size.
    assert_eq!(
        final_state("FILLED", size, size, size, size, false)?,
        Status::Filled
    );
    assert!(final_state("FILLED", fewer, fewer, size, size, false).is_err());
    assert_eq!(
        final_state("CANCELLED", ZERO, ZERO, most, least, false)?,
        Status::Cancelled
    );
    assert_eq!(
        final_state("EXPIRED", fewer, fewer, most, least, false)?,
        Status::PartialCancelled
    );
    Ok(())
}

/// A buy goes out as IOC once that is turned on, and a sell never does. Others were quicker
/// and a part of the book was gone when the buy got there: the venue fills what is left and
/// cancels the rest. For an IOC buy that is the result it was sent for. The shares are
/// booked, one message tells it, and opening goes on. The same end of a FOK buy, which is
/// all or nothing, is nothing the venue should come to, and a person has to look.
#[tokio::test]
async fn a_part_of_an_ioc_buy_is_booked_and_opening_goes_on() -> Result<()> {
    for ioc in [false, true] {
        let t = TestRun::init(false).await?;
        let c = db::open(&t.path)?;
        if ioc {
            let mut r = crate::risk::Risk::load(&c, &t.net.cfg)?;
            r.ioc_buys = true;
            db::put(&c, "risk", &r)?;
            t.calls.ioc.store(true, SeqCst);
        }
        let h = t.plan(amount("10"))?.context("no order")?;
        assert_eq!(Intent::by_hash(&c, &h)?.unwrap().ioc, ioc);
        let j = t.take()?.context("nothing to send")?;
        assert_eq!(j.submission.plan.ioc, ioc);
        // The test venue takes a buy of the other type for no order at all.
        t.x.dispatch(&t.net, &j).await?;
        assert_eq!(t.calls.submits.load(SeqCst), 1, "{ioc}");
        // 4 of its 10 shares were still there.
        *t.calls.cut.lock().unwrap() = Some(amount("4"));
        *t.calls.status.lock().unwrap() = "CANCELLED".to_owned();
        t.check_once(&h).await?;
        assert_eq!(
            status(&c, &h)?,
            Status::Pending,
            "an end counts once seen twice"
        );
        let key = format!("terminal:{h}");
        let (state, qty, _) = db::get::<(String, Amount, i64)>(&c, &key)?.context("seen")?;
        db::put(&c, &key, &(state, qty, now() - 10_000))?;
        t.check_once(&h).await?;
        let i = Intent::by_hash(&c, &h)?.unwrap();
        assert_eq!(
            (i.status, i.filled.qty, i.filled.cash),
            (Status::PartialCancelled, amount("4"), amount("2")),
            "{ioc}"
        );
        // The shares are in the position either way, less the fee taken in shares.
        assert_eq!(
            Portfolio::load(&c, &t.net.cfg, now())?.positions["77"].qty,
            amount("3.988"),
            "{ioc}"
        );
        // The shares were told when the chain showed them, and now how the order ended.
        let results = told(&c, RESULT)?;
        let result = results.last().context("no result told")?;
        assert!(
            result.contains("部分成交，其余被交易所取消（CANCELLED）")
                && result.contains("累计 4 份，2 U"),
            "{result}"
        );
        assert_eq!(result.contains(" · IOC"), ioc, "{result}");
        // Nothing was sent again, and only the FOK buy stops opening.
        assert_eq!(t.calls.submits.load(SeqCst), 1);
        assert!(!db::pending(&c, None)?);
        assert_eq!(db::flag(&c, "pause")?, !ioc);
        let paused = told(&c, PAUSED)?;
        assert_eq!(paused.len(), usize::from(!ioc), "{paused:?}");
        if !ioc {
            assert!(
                paused[0].contains("PARTIAL_CANCELLED，市场 77")
                    && paused[0].contains("禁止重复提交，需核对剩余持仓"),
                "{paused:?}"
            );
        }
    }
    Ok(())
}

/// The venue's documents do not say what it calls an IOC order that took a part and is over.
/// Should it call that filled, the order is booked as the part it took, all the same. A FOK
/// buy called filled with less than it signed for is still nothing to go by.
#[tokio::test]
async fn a_part_of_an_ioc_buy_the_venue_calls_filled_is_booked_as_a_part() -> Result<()> {
    for ioc in [false, true] {
        let t = TestRun::init(false).await?;
        let c = db::open(&t.path)?;
        if ioc {
            let mut r = crate::risk::Risk::load(&c, &t.net.cfg)?;
            r.ioc_buys = true;
            db::put(&c, "risk", &r)?;
            t.calls.ioc.store(true, SeqCst);
        }
        let h = t.plan(amount("10"))?.context("no order")?;
        let j = t.take()?.context("nothing to send")?;
        t.x.dispatch(&t.net, &j).await?;
        // 4 of the 10 shares, on the chain and in the venue's answer, which says FILLED.
        *t.calls.cut.lock().unwrap() = Some(amount("4"));
        *t.calls.status.lock().unwrap() = "CANCELLED".to_owned();
        *t.calls.answer.lock().unwrap() = Some(json!({"status": "FILLED"}));
        t.check_once(&h).await?;
        assert_eq!(status(&c, &h)?, Status::Pending, "seen once so far");
        let key = format!("terminal:{h}");
        if !ioc {
            // The answer does not fit the order, and the check goes on asking.
            assert!(db::get::<(String, Amount, i64)>(&c, &key)?.is_none());
            t.check_once(&h).await?;
            assert_eq!(status(&c, &h)?, Status::Pending);
            assert!(db::pending(&c, None)?);
            continue;
        }
        let (state, qty, _) = db::get::<(String, Amount, i64)>(&c, &key)?.context("seen")?;
        assert_eq!((state.as_str(), qty), ("FILLED", amount("4")));
        db::put(&c, &key, &(state, qty, now() - 10_000))?;
        t.check_once(&h).await?;
        let i = Intent::by_hash(&c, &h)?.unwrap();
        assert_eq!(
            (i.status, i.filled.qty, i.filled.cash),
            (Status::PartialCancelled, amount("4"), amount("2"))
        );
        assert_eq!(
            Portfolio::load(&c, &t.net.cfg, now())?.positions["77"].qty,
            amount("3.988")
        );
        assert!(!db::pending(&c, None)?);
        assert!(!db::flag(&c, "pause")?);
        assert!(told(&c, PAUSED)?.is_empty());
        assert_eq!(t.calls.submits.load(SeqCst), 1);
    }
    Ok(())
}

/// The order type of a sell is not the buy's to change: it stays all or nothing with IOC
/// buys turned on.
#[tokio::test]
async fn a_sell_stays_all_or_nothing_with_ioc_buys_turned_on() -> Result<()> {
    let mut s = Exit::new().await?;
    let mut r = crate::risk::Risk::load(&s.c, &s.t.net.cfg)?;
    r.ioc_buys = true;
    db::put(&s.c, "risk", &r)?;
    s.t.calls.ioc.store(true, SeqCst);
    // The account sells all it has, and the bot follows with all of its own.
    let h = s.sells(1, "1000").await?.intent.context("no sell")?;
    let i = Intent::by_hash(&s.c, &h)?.unwrap();
    assert_eq!((i.side, i.ioc), (Side::Sell, false));
    let j = s.t.take()?.context("nothing to send")?;
    assert!(!j.submission.plan.buy && !j.submission.plan.ioc);
    // The test venue takes a sell that is not all or nothing for no order at all.
    s.t.x.dispatch(&s.t.net, &j).await?;
    assert_eq!(s.sent(), 1);
    Ok(())
}

/// What the venue cancels by itself is the regular rest of an IOC buy. The part is another
/// matter where the venue calls the order invalid, where the order was cancelled by its
/// owner or on chain, and where the venue never said what became of it and the chain's
/// record had to do. Somebody has to look at that as at the part of any other order: it
/// stops opening, and it ends no pause that the order had caused. Nor is it a result in
/// time, after which as many pauses may end by themselves again.
#[tokio::test]
async fn a_part_of_an_ioc_buy_that_was_cut_short_otherwise_stops_opening() -> Result<()> {
    let part = |state: &str, why: Option<&str>| {
        let mut answer = json!({"status": state, "amountFilled": "5000000000000000000"});
        if let Some(why) = why {
            answer["statusReason"] = json!(why);
        }
        Some(answer)
    };
    for (name, answer, regular) in [
        ("cancelled", part("CANCELLED", None), true),
        (
            "no match left",
            part("CANCELLED", Some("NO_MARKET_MATCH")),
            true,
        ),
        ("invalid", part("INVALIDATED", None), false),
        (
            "invalid, with a reason of the venue",
            part("INVALIDATED", Some("NO_MARKET_MATCH")),
            false,
        ),
        ("by the owner", part("CANCELLED", Some("USER")), false),
        ("on chain", part("CANCELLED", Some("ONCHAIN")), false),
        // It says something else than the chain until the signature has expired.
        ("never said", None, false),
    ] {
        // Its result comes in time, or so late that it has stopped opening before.
        for late in [false, true] {
            let name = format!("{name}, late: {late}");
            let t = TestRun::init(false).await?;
            let c = db::open(&t.path)?;
            let mut r = crate::risk::Risk::load(&c, &t.net.cfg)?;
            r.ioc_buys = true;
            db::put(&c, "risk", &r)?;
            t.calls.ioc.store(true, SeqCst);
            let h = if late {
                t.unknown_order(true).await?.1
            } else {
                *t.calls.status.lock().unwrap() = "OPEN".to_owned();
                t.calls.partial_open.store(true, SeqCst);
                let h = t.plan(amount("10"))?.context("no order")?;
                t.x.dispatch(&t.net, &t.take()?.context("nothing to send")?)
                    .await?;
                h
            };
            db::put(&c, "pause_lifts", &1u32)?;
            let ended = match answer.clone() {
                Some(answer) => t.ends(&c, &h, answer).await?,
                None => {
                    let never = json!({"status": "CANCELLED", "amountFilled": "0"});
                    *t.calls.answer.lock().unwrap() = Some(never);
                    t.pass_expiration(&c)?;
                    t.check_once(&h).await?;
                    status(&c, &h)?
                }
            };
            assert_eq!(ended, Status::PartialCancelled, "{name}");
            let i = Intent::by_hash(&c, &h)?.context("no order")?;
            assert_eq!(
                (i.ioc, i.filled.qty, i.part_by_design),
                (true, amount("5"), regular),
                "{name}"
            );
            // The shares are in the position whatever ended the order.
            let held = Portfolio::load(&c, &t.net.cfg, now())?.positions["77"].qty;
            assert_eq!(held, amount("4.985"), "{name}");
            assert_eq!(db::flag(&c, "pause")?, !regular, "{name}");
            let lifted = told(&c, LIFTED)?.len();
            assert_eq!(lifted, usize::from(regular && late), "{name}");
            let lifts = match (regular, late) {
                (true, true) => 2,
                (true, false) => 0,
                (false, _) => 1,
            };
            assert_eq!(
                crate::db::get::<i64>(&c, "pause_lifts")?.unwrap_or(0),
                lifts,
                "{name}"
            );
            let paused = told(&c, PAUSED)?;
            assert_eq!(
                paused.len(),
                usize::from(late) + usize::from(!regular),
                "{name}: {paused:?}"
            );
            if !regular {
                assert!(
                    paused
                        .iter()
                        .any(|p| p.contains("禁止重复提交，需核对剩余持仓")),
                    "{name}: {paused:?}"
                );
                // Nor does it end by itself later on.
                assert!(!db::may_end_by_itself(&c)?, "{name}");
                t.check_once(&h).await?;
                assert!(db::flag(&c, "pause")?, "{name}");
            }
            assert_eq!(t.calls.submits.load(SeqCst), 1, "{name}");
        }
    }
    Ok(())
}

/// An IOC buy can get next to nothing: a hundredth of a share, and less than that after
/// its fee. So little can never be sold. It is booked as the loss that it is, which the
/// result says, and not as a position: one that no sale could ever close kept the market
/// shut to the same side, to the other side and to everybody else the bot follows until
/// the market was over. All of them are followed there as before, and what was spent still
/// counts towards the market's limit.
#[tokio::test]
async fn an_ioc_buy_that_got_next_to_nothing_leaves_the_market_open() -> Result<()> {
    for (by_share, next) in [
        (false, "the same side"),
        (false, "the other side"),
        (false, "another account"),
        (true, "the same side"),
        (true, "the other side"),
        (true, "another account"),
    ] {
        // The chain showed the shares while the order was open still, as it mostly does, or
        // not before it was over.
        for at_once in [false, true] {
            let name = format!("{next}, by share: {by_share}, at once: {at_once}");
            let t = TestRun::init(false).await?;
            let c = db::open(&t.path)?;
            if by_share {
                follows_by_share(&c, &t.net.cfg)?;
            }
            let mut r = crate::risk::Risk::load(&c, &t.net.cfg)?;
            r.ioc_buys = true;
            r.total_loss = amount("90");
            db::put(&c, "risk", &r)?;
            t.calls.ioc.store(true, SeqCst);
            let who = &t.net.watch.accounts;
            let both = [who[0].address.clone(), who[1].address.clone()];
            db::put(&c, follow::IN_FORCE, &both)?;

            // A market that takes up to two hundredths of the shares as its fee.
            let mut m = market()?;
            m.fee_rate_bps = 200;
            t.net.cache.write().await.install(m)?;
            let h = t.buys(0, 0, Direction::U)?.intent.context("no order")?;
            t.x.dispatch(&t.net, &t.take()?.context("nothing to send")?)
                .await?;
            *t.calls.fee.lock().unwrap() = Some(amount("0.00013"));
            *t.calls.cut.lock().unwrap() = Some(amount("0.01"));
            *t.calls.status.lock().unwrap() = "CANCELLED".to_owned();
            let key = format!("terminal:{h}");
            if at_once {
                let seen = ("CANCELLED", amount("0.01"), now() - 10_000);
                db::put(&c, &key, &seen)?;
            } else {
                // While the order is open, what it has so far is its position.
                t.check_once(&h).await?;
                assert_eq!(status(&c, &h)?, Status::Pending, "{name}");
                let so_far = Portfolio::load(&c, &t.net.cfg, now())?;
                assert_eq!(so_far.positions["77"].qty, amount("0.00987"), "{name}");
                assert_eq!(so_far.loss, ZERO, "{name}");
                let seen = ("CANCELLED", amount("0.01"), now() - 10_000);
                db::put(&c, &key, &seen)?;
            }
            t.check_once(&h).await?;

            // Over, and booked as a loss of half a cent.
            let cost = amount("0.005");
            let i = Intent::by_hash(&c, &h)?.context("no order")?;
            assert_eq!(
                (i.status, i.filled.qty, i.net_shares(), i.written_off),
                (
                    Status::PartialCancelled,
                    amount("0.01"),
                    amount("0.00987"),
                    Some(cost)
                ),
                "{name}"
            );
            let p = Portfolio::load(&c, &t.net.cfg, now())?;
            let row = &p.positions["77"];
            assert!(row.unopened() && row.qty == ZERO, "{name}: {row:?}");
            assert_eq!((row.basis, row.spent), (ZERO, cost), "{name}");
            assert_eq!(p.find_open_for("77", &both[0]).map(|(k, _)| k), None);
            assert_eq!(p.market_spent(&c, "77")?, cost, "{name}");
            assert_eq!(p.loss, cost, "{name}");
            let total = db::get::<crate::risk::TotalLoss>(&c, "total_loss")?;
            assert_eq!(total.context("not kept")?.lost(), cost, "{name}");
            for left in ["goal:77%", "ideal_goal:77%", "exit_gap:77%"] {
                let n = "SELECT count(*) FROM kv WHERE key LIKE ?";
                let n: i64 = c.query_row(n, [left], |r| r.get(0))?;
                assert_eq!(n, 0, "{name}: {left}");
            }
            // It is an IOC buy's regular end, and the person is told what became of it.
            assert!(
                !db::flag(&c, "pause")? && !db::flag(&c, "lock:77")?,
                "{name}"
            );
            let result = told(&c, RESULT)?.pop().context("no result told")?;
            let line = "⚠️ 只买到 0.00987 份，不到 0.01 份以后卖不出去：按亏损记 0.005 U，不算持仓，这一场还能继续跟";
            assert!(result.contains(line), "{name}: {result}");
            // The wallet has those shares and the ledger has none, which locks nothing.
            t.x.snapshot(&t.net, vec![market()?]).await?;
            assert!(
                db::flag(&c, "funds_ready")? && !db::flag(&c, "lock:77")?,
                "{name}"
            );

            // The next buy there is followed, whoever makes it.
            *t.calls.fee.lock().unwrap() = None;
            *t.calls.cut.lock().unwrap() = None;
            let (by, dir) = match next {
                "the same side" => (0, Direction::U),
                "the other side" => (0, Direction::D),
                _ => (1, Direction::D),
            };
            if next == "the other side" {
                // It has sold first what it had.
                let d = t.trades(1, by, Side::Sell, Direction::U)?;
                assert!(d.intent.is_none(), "{name}: {d:?}");
            }
            let d = t.buys(2, by, dir)?;
            let more = d
                .intent
                .with_context(|| format!("{name}: {} {:?}", d.reason, d.note))?;
            let more = Intent::by_hash(&c, &more)?.context("no order")?;
            assert_eq!((more.dir, more.leader == both[0]), (dir, by == 0), "{name}");
            t.x.dispatch(&t.net, &t.take()?.context("nothing to send")?)
                .await?;
            t.cut_short(&c, &more.hash, "4").await?;
            let p = Portfolio::load(&c, &t.net.cfg, now())?;
            let (_, open) = p
                .find_open_for("77", &both[by])
                .with_context(|| format!("{name}: no position"))?;
            assert_eq!(
                (open.dir, open.opens, open.sold, open.qty),
                (dir, 1, false, amount("3.988")),
                "{name}"
            );
            assert_eq!(p.market_spent(&c, "77")?, amount("2.005"), "{name}");
            assert!(!db::flag(&c, "pause")?, "{name}");
        }
    }
    Ok(())
}

/// Opening waits for the wallet check after an order, and the node it asks can be a block
/// behind that order. Such a check is made again about a block later, and not after the
/// seconds that lie between others. Until one has seen the order, nothing that was missed
/// while it was open is made up for: what is known of the wallet is from before it.
#[tokio::test]
async fn a_wallet_check_that_was_behind_our_order_is_made_again_soon() -> Result<()> {
    let t = TestRun::init(false).await?;
    let c = db::open(&t.path)?;
    follows_by_share(&c, &t.net.cfg)?;
    let mut r = crate::risk::Risk::load(&c, &t.net.cfg)?;
    r.ioc_buys = true;
    db::put(&c, "risk", &r)?;
    t.calls.ioc.store(true, SeqCst);
    // Our order is at the venue when the account buys once more.
    let h = t.buys(0, 0, Direction::U)?.intent.context("no order")?;
    t.x.dispatch(&t.net, &t.take()?.context("nothing to send")?)
        .await?;
    let d = t.buys(1, 0, Direction::U)?;
    assert!(d.intent.is_none(), "{d:?}");
    // No more than the shares that the node says the wallet has.
    assert_eq!(t.cut_short(&c, &h, "1").await?, Status::PartialCancelled);
    assert_eq!(db::get::<u64>(&c, "proof_height:77")?, Some(51));
    assert!(!db::flag(&c, "funds_ready")?);
    let known = || db::get::<Value>(&c, "funds:77");
    let before = known()?;

    t.calls.behind.store(1, SeqCst);
    t.asked();
    let checks = || {
        let asked = t.calls.asked.lock().unwrap();
        asked.iter().filter(|m| *m == "eth_call").count()
    };
    let story = async {
        let began = Instant::now();
        while checks() < 4 {
            sleep(Duration::from_millis(20)).await;
        }
        let took = began.elapsed();
        // Three rests lie between four checks. The usual one is three seconds, and the
        // order's result has cut the first of those short.
        ensure!(took >= Duration::from_millis(1_250), "no rest: {took:?}");
        ensure!(took < Duration::from_secs(5), "the usual pace: {took:?}");
        sleep(Duration::from_millis(100)).await;
        ensure!(!db::flag(&c, "funds_ready")? && known()? == before);
        ensure!(orders_made(&c)? == 1, "an order on what was known before");
        // The node has the block with our order now.
        t.calls.behind.store(0, SeqCst);
        while orders_made(&c)? == 1 {
            ensure!(began.elapsed() < Duration::from_secs(20), "nothing made up");
            sleep(Duration::from_millis(20)).await;
        }
        ensure!(known()? != before, "the wallet was not read");
        Ok(())
    };
    tokio::select! {
        ended = t.x.balances(&t.net) => anyhow::bail!("the checks ended: {ended:?}"),
        told = story => told,
    }
}

/// An order that was made ahead and waits to be sent is not sent any more once that is
/// turned off, by a person or by the bot itself. It costs nothing, and opening goes on.
/// What the venue has got cannot be called back: its result comes and counts. Orders for
/// buys that are on the chain have nothing to do with the switch.
#[tokio::test]
async fn orders_made_ahead_that_have_not_left_are_void_when_that_is_turned_off() -> Result<()> {
    for (case, by_bot) in [
        ("waits", false),
        ("waits", true),
        ("sent", false),
        ("usual", false),
    ] {
        let name = format!("{case}, turned off by the bot: {by_bot}");
        let t = TestRun::init(false).await?;
        let c = db::open(&t.path)?;
        follows_by_share(&c, &t.net.cfg)?;
        let hash = if case == "usual" {
            t.buys(0, 0, Direction::U)?.intent.context("no order")?
        } else {
            match t.pushed_buy(&keccak("its tx"), &keccak("its order"), "1000")? {
                Early::Bought(d) => d.intent.context("no order")?,
                Early::Left(why) => bail!("{name}: {why}"),
            }
        };
        let off = || -> Result<()> {
            if by_bot {
                crate::risk::stop_ahead_buys(&c, &t.net.cfg, "试一下", now())?;
            } else {
                let mut r = crate::risk::Risk::load(&c, &t.net.cfg)?;
                r.ahead_buys = false;
                db::put(&c, "risk", &r)?;
            }
            assert!(!crate::risk::Risk::buys_ahead(&c)?);
            Ok(())
        };
        if case == "sent" {
            let job = t.take()?.context("nothing to send")?;
            t.x.dispatch(&t.net, &job).await?;
            assert_eq!(crate::ahead::open_orders(&c)?, (0, 1), "{name}");
            off()?;
        } else {
            let waits = i64::from(case == "waits");
            assert_eq!(crate::ahead::open_orders(&c)?, (waits, 0), "{name}");
            off()?;
            if let Some(job) = t.take()? {
                t.x.dispatch(&t.net, &job).await?;
            }
        }
        t.check_once(&hash).await?;
        t.check_once(&hash).await?;
        assert_eq!(crate::ahead::open_orders(&c)?, (0, 0), "{name}");
        assert!(!db::flag(&c, "pause")?, "{name}");
        if case == "waits" {
            assert_eq!(t.calls.submits.load(SeqCst), 0, "{name}");
            let i = Intent::by_hash(&c, &hash)?.context("no order")?;
            assert_eq!(
                (i.status, i.filled.qty),
                (Status::Cancelled, ZERO),
                "{name}"
            );
            assert_eq!(i.error_code.as_deref(), Some(OVERTAKEN), "{name}");
            let said = told(&c, RESULT)?;
            assert_eq!(said.len(), 1, "{name}: {said:?}");
            assert!(
                said[0].contains(&format!("未买上，{AHEAD_OFF}\n没有花钱，也没有暂停开仓")),
                "{name}: {said:?}"
            );
        } else {
            assert_eq!(t.calls.submits.load(SeqCst), 1, "{name}");
            assert_eq!(status(&c, &hash)?, Status::Filled, "{name}");
        }
    }
    Ok(())
}

/// What was written off is lost once. The end of the market books nothing more of it,
/// whichever side wins, and owes nothing for it. It is no round that the account lost
/// either, so that it adds to no losing streak, and the pages count none.
#[tokio::test]
async fn what_an_ioc_buy_wrote_off_is_lost_once_and_is_no_round() -> Result<()> {
    for winner in [Direction::U, Direction::D] {
        let t = TestRun::init(false).await?;
        let c = db::open(&t.path)?;
        let mut r = crate::risk::Risk::load(&c, &t.net.cfg)?;
        r.ioc_buys = true;
        r.total_loss = amount("90");
        db::put(&c, "risk", &r)?;
        t.calls.ioc.store(true, SeqCst);
        let h = t.buys(0, 0, Direction::U)?.intent.context("no order")?;
        t.x.dispatch(&t.net, &t.take()?.context("nothing to send")?)
            .await?;
        // The usual fee of three thousandths leaves less than can be sold as well.
        assert_eq!(t.cut_short(&c, &h, "0.01").await?, Status::PartialCancelled);
        let i = Intent::by_hash(&c, &h)?.context("no order")?;
        let cost = amount("0.005");
        assert_eq!(
            (i.net_shares(), i.written_off),
            (amount("0.00997"), Some(cost))
        );
        let leader = &t.net.watch.accounts[0].address;
        let losses = || -> Result<_> {
            let p = Portfolio::load(&c, &t.net.cfg, now())?;
            let total = db::get::<crate::risk::TotalLoss>(&c, "total_loss")?;
            let days = crate::risk::StreakState::load(&c, now())?;
            let day = days.wallet_daily_loss.get(leader).copied();
            let in_a_row = days.wallet_losses.get(leader).copied().unwrap_or(0);
            let total = total.context("not kept")?.lost();
            Ok((p.loss, total, day, in_a_row, days.global_losses))
        };
        let once = (cost, cost, Some(cost), 0, 0);
        assert_eq!(losses()?, once, "{winner:?}");
        let mut m = market()?;
        m.end = now() - 1;
        orders::settle(&c, &t.net.cfg, &m, winner, now())?;
        assert_eq!(losses()?, once, "{winner:?}");
        let owed = db::get::<Vec<Amount>>(&c, "unredeemed_lots")?;
        assert!(owed.is_none_or(|lots| lots.is_empty()), "{winner:?}");
        assert!(crate::review::rounds(&c, None)?.is_empty(), "{winner:?}");
        assert!(!db::flag(&c, "pause")?, "{winner:?}");
    }
    Ok(())
}

/// It counts at once towards the loss that stops opening, as the loss of a sale does, and
/// not only with the next one that is booked.
#[tokio::test]
async fn what_an_ioc_buy_wrote_off_can_be_what_reaches_the_total_loss() -> Result<()> {
    for (before, stops) in [("88.995", false), ("88.9951", true)] {
        let t = TestRun::init(false).await?;
        let c = db::open(&t.path)?;
        let mut r = crate::risk::Risk::load(&c, &t.net.cfg)?;
        r.ioc_buys = true;
        r.total_loss = amount("90");
        db::put(&c, "risk", &r)?;
        t.calls.ioc.store(true, SeqCst);
        let h = t.buys(0, 0, Direction::U)?.intent.context("no order")?;
        t.x.dispatch(&t.net, &t.take()?.context("nothing to send")?)
            .await?;
        // Another market was lost while the order was on its way.
        let lost = crate::risk::TotalLoss {
            since: now(),
            net_wei: -i128::try_from(amount(before).0)?,
            stopped: false,
        };
        db::put(&c, "total_loss", &lost)?;
        assert_eq!(t.cut_short(&c, &h, "0.01").await?, Status::PartialCancelled);
        // Half a cent more. Less than one dollar is left of the limit then, or just that.
        let total = db::get::<crate::risk::TotalLoss>(&c, "total_loss")?;
        let total = total.context("not kept")?;
        let want = amount(before).plus(amount("0.005"))?;
        assert_eq!((total.lost(), total.stopped), (want, stops), "{before}");
        assert_eq!(db::flag(&c, "pause")?, stops, "{before}");
        let paused = told(&c, PAUSED)?;
        assert_eq!(paused.len(), usize::from(stops), "{before}: {paused:?}");
        assert!(
            paused
                .iter()
                .all(|p| p.contains("累计亏损 89 U，上限 90 U")),
            "{paused:?}"
        );
    }
    Ok(())
}

/// An IOC buy takes what the book has within its price. That is less than it signed for
/// when others were quicker, and it is over then, whatever the venue calls it.
#[test]
fn an_ioc_buy_is_over_with_the_part_it_took() -> Result<()> {
    let size: Amount = "9.8765".parse()?;
    let most = Amount(size.0 + 1);
    let least: Amount = "9.6437046".parse()?;
    let part: Amount = "3.2".parse()?;
    for state in ["FILLED", "CANCELLED", "EXPIRED", "INVALIDATED"] {
        assert_eq!(
            final_state(state, part, part, most, least, true)?,
            Status::PartialCancelled,
            "{state}"
        );
    }
    // All of it is a fill like any other, and none of it a cancelled order.
    assert_eq!(
        final_state("FILLED", size, size, most, least, true)?,
        Status::Filled
    );
    assert_eq!(
        final_state("CANCELLED", ZERO, ZERO, most, least, true)?,
        Status::Cancelled
    );
    // The venue has to give a part, and the chain the same part, before it counts.
    assert!(final_state("FILLED", ZERO, ZERO, most, least, true).is_err());
    assert_eq!(
        final_state("CANCELLED", part, ZERO, most, least, true)?,
        Status::Pending
    );
    let over = Amount(most.0 + 1);
    assert!(final_state("FILLED", over, over, most, least, true).is_err());
    // A FOK order that the venue calls filled with less than it signed for stays an error.
    assert!(final_state("FILLED", part, part, most, least, false).is_err());
    Ok(())
}

#[tokio::test]
async fn order_receipt_alert_includes_leader_username_and_chinese_status() -> Result<()> {
    let t = TestRun::init(false).await?;
    let c = db::open(&t.path)?;
    let leader = t.net.watch.accounts[0].address.clone();
    db::put(
        &c,
        &format!("context:{leader}"),
        "whale_live · 实盘跟单 · 最近确认现金 1000 U",
    )?;
    let h = t.plan(amount("50"))?.unwrap();
    let j = t.take()?.unwrap();
    t.x.dispatch(&t.net, &j).await?;
    let j = t.take()?.unwrap();
    t.x.poll(&t.net, &j).await?;
    let body: String = c.query_row(
        "SELECT body FROM alerts WHERE kind='本人订单核对' ORDER BY rowid DESC LIMIT 1",
        [],
        |r| r.get(0),
    )?;
    assert!(
        body.contains("跟随 whale_live · 买涨 · 已成交") && body.contains(&h),
        "{body}"
    );
    Ok(())
}

#[tokio::test]
async fn cancel_failure_keeps_cancel_requested_false_and_retries_on_next_poll() -> Result<()> {
    let t = TestRun::init(false).await?;
    *t.calls.status.lock().unwrap() = "OPEN".to_owned();
    t.calls.fail_cancel.store(true, SeqCst);
    t.calls.partial_open.store(true, SeqCst);
    let hash = t.plan(amount("10"))?.unwrap();
    t.x.dispatch(&t.net, &t.take()?.unwrap()).await?;
    let c = db::open(&t.path)?;
    age(&c, &hash, OPEN_GRACE_MS + 100)?;

    // First poll sees resting OPEN order with 5 partial on-chain shares: pauses opening, attempts
    // cancel (503), keeps cancel_requested=false, AND still reconciles the 5 shares immediately!
    assert!(t.x.poll(&t.net, &t.take()?.unwrap()).await.is_err());
    assert_eq!(t.calls.cancels.load(SeqCst), 1);
    assert!(db::flag(&c, "pause")?);
    let sub = db::get::<Submission>(&c, &format!("job:{hash}"))?.unwrap();
    assert!(
        !sub.cancel_requested,
        "cancel_requested must remain false after a failed cancel so the next poll retries"
    );
    assert_eq!(Intent::by_hash(&c, &hash)?.unwrap().filled.qty, amount("5"));
    assert_eq!(
        Portfolio::load(&c, &t.net.cfg, now())?.positions["77"].qty,
        amount("4.985")
    );

    // Venue recovers: next poll retries cancel, succeeds, sets cancel_requested=true without double-booking.
    t.calls.fail_cancel.store(false, SeqCst);
    t.x.poll(&t.net, &t.take()?.unwrap()).await?;
    assert_eq!(t.calls.cancels.load(SeqCst), 2);
    let sub = db::get::<Submission>(&c, &format!("job:{hash}"))?.unwrap();
    assert!(sub.cancel_requested);
    assert_eq!(Intent::by_hash(&c, &hash)?.unwrap().filled.qty, amount("5"));
    assert_eq!(
        Portfolio::load(&c, &t.net.cfg, now())?.positions["77"].qty,
        amount("4.985")
    );

    // Subsequent poll while still OPEN does not send duplicate cancel requests.
    t.x.poll(&t.net, &t.take()?.unwrap()).await?;
    assert_eq!(t.calls.cancels.load(SeqCst), 2);
    Ok(())
}

#[tokio::test]
async fn claim_all_prioritizes_unsent_protective_sell_ahead_of_stale_unknown_order() -> Result<()> {
    let t = TestRun::init(true).await?;
    let buy_hash = t.plan(amount("50"))?.unwrap();
    // Dispatch Market 77 BUY -> times out -> becomes UNKNOWN (already attempted).
    let j = t.take()?.unwrap();
    assert!(t.x.dispatch(&t.net, &j).await.is_err());

    let mut c = db::open(&t.path)?;
    assert_eq!(
        Intent::by_hash(&c, &buy_hash)?.unwrap().status,
        Status::Unknown
    );

    // Prepare a second market (78) where the bot holds 10 shares and needs an urgent protective SELL,
    // even while global `funds_ready = false` and Market 77's BUY is stuck UNKNOWN.
    let mut m78 = market()?;
    m78.id = "78".into();
    m78.tokens.clear();
    m78.tokens.insert("781".into(), Direction::U);
    m78.tokens.insert("782".into(), Direction::D);
    let now_ms = now();
    let sell_plan = crate::net::exchange::signing::Plan {
        wallet: t.x.api.signer.wallet.clone(),
        exchange: m78.exchange.clone(),
        token: "781".into(),
        buy: false,
        protocol: m78.protocol,
        price: amount("0.5"),
        amount: amount("10"),
        maker: amount("10"),
        taker: amount("4.8"),
        salt: 42,
        nonce: "0".into(),
        fee_rate_bps: m78.fee_rate_bps,
        expiration: now_ms / 1000 + 60,
        slippage_bps: 400,
        ioc: false,
    };
    let sell_hash = sell_plan.hash()?;
    let sell_intent = Intent {
        id: "cluster:78:2".into(),
        hash: sell_hash.clone(),
        market: "78".into(),
        source: "sell:78:1".into(),
        leader: t.net.watch.accounts[0].address.clone(),
        dir: Direction::U,
        side: Side::Sell,
        seq: 2,
        target_qty: amount("100"),
        requested: amount("10"),
        limit: amount("0.48"),
        vwap: amount("0.5"),
        slippage: "0".into(),
        expected: crate::orders::Quote {
            qty: amount("10"),
            cash: amount("5"),
            fee: amount("0.01"),
            fee_in_received_asset: amount("0.01"),
            avg: amount("0.5"),
            worst: amount("0.5"),
            impact: "0".into(),
            full: true,
        },
        status: Status::Pending,
        filled: Receipt::default(),
        shares: None,
        fee_in_cash: true,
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
    };
    let sell_sub = Submission {
        plan: sell_plan,
        market: m78,
        from: 50,
        created: now_ms - 1000,
        expires: now_ms + 15_000,
        attempted: None,
        cancel_requested: false,
        locked_until: None,
        not_held: false,
        removal_unclear: false,
        requote: None,
        lease_id: None,
        target_qty_at_reserve: None,
        exit: None,
    };
    c.execute(
        "INSERT INTO intents VALUES(?,?,?,?,?,?)",
        params![
            sell_intent.id,
            sell_intent.hash,
            sell_intent.market,
            "PENDING",
            sell_intent.source,
            serde_json::to_string(&sell_intent)?
        ],
    )?;
    db::put(&c, &format!("job:{sell_hash}"), &sell_sub)?;
    db::put(&c, "funds_ready", &false)?;

    // Fresh snapshot with sufficient UP shares approves the protective SELL even when funds_ready=false.
    let fresh_state = State {
        time: now_ms,
        height: 51,
        cash: amount("50"),
        allowance: amount("50"),
        can_sell: true,
        up: amount("10"),
        down: ZERO,
        nonce: "0".into(),
        orders_clear: false,
    };
    db::put(&c, "funds:78", &fresh_state)?;
    assert!(funds_ok_for(
        &c,
        &t.net.cfg,
        &sell_intent,
        &sell_sub,
        now_ms
    )?);

    // Stale snapshot (> 10s old) or insufficient share balance must be rejected by funds_ok_for.
    let mut stale_state = fresh_state.clone();
    stale_state.time = now_ms - 20_000;
    db::put(&c, "funds:78", &stale_state)?;
    assert!(!funds_ok_for(
        &c,
        &t.net.cfg,
        &sell_intent,
        &sell_sub,
        now_ms
    )?);
    let mut low_shares = fresh_state.clone();
    low_shares.up = amount("5");
    db::put(&c, "funds:78", &low_shares)?;
    assert!(!funds_ok_for(
        &c,
        &t.net.cfg,
        &sell_intent,
        &sell_sub,
        now_ms
    )?);

    // Restore fresh snapshot and verify `claim_all` returns BOTH jobs with protective SELL first!
    db::put(&c, "funds:78", &fresh_state)?;
    let jobs = db::write(&mut c, |tx| claim_all(tx, &t.net.cfg, now_ms))?;
    assert_eq!(jobs.len(), 2);
    assert_eq!(jobs[0].hash, sell_hash);
    assert!(jobs[0].send && !jobs[0].submission.plan.buy);
    assert_eq!(jobs[1].hash, buy_hash);
    assert!(!jobs[1].send);
    Ok(())
}

#[tokio::test]
async fn ambiguous_remove_by_hash_response_keeps_cancel_pending_for_retry() -> Result<()> {
    // R06/ORD-06: If `/v1/orders/remove-by-hash` returns `{success:true}` without placing the
    // hash into `removed` or `noop`, `cancel_owned` must return `Pending` (not `Removed`).
    let mock = Mock::start(
        |line, _| match line.split_whitespace().nth(1).unwrap_or_default() {
            "/v1/auth/message" => (200, json!({"success": true, "data": {"message": "chal"}})),
            "/v1/auth" => {
                let payload =
                    URL_SAFE_NO_PAD.encode(json!({"exp": now() / 1000 + 1500}).to_string());
                (
                    200,
                    json!({"success": true, "data": {"token": format!("local.{payload}.only")}}),
                )
            }
            "/v1/orders/remove-by-hash" => (200, json!({"success": true})),
            _ => (404, json!({})),
        },
    )
    .await?;
    let signer = Signer::ephemeral(false)?;
    let wallet = signer.wallet.clone();
    let venue = Venue::local(signer, mock.url.join("v1/")?)?;
    let plan = crate::net::exchange::signing::Plan {
        wallet,
        exchange: market()?.exchange,
        token: "11".into(),
        buy: true,
        protocol: Protocol::Legacy,
        price: amount("0.5"),
        amount: amount("10"),
        maker: amount("5"),
        taker: amount("10"),
        salt: 99,
        nonce: "0".into(),
        fee_rate_bps: 0,
        expiration: now() / 1000 + 60,
        slippage_bps: 200,
        ioc: false,
    };
    let outcome = venue.cancel_owned(&plan).await?;
    assert_eq!(outcome, CancelOutcome::Pending);
    Ok(())
}

#[tokio::test]
async fn predict_v2_malformed_evidence_log_errors_without_advancing_checkpoint() -> Result<()> {
    // R06/ORD-07: Malformed Predict v2 `OrdersMatched` logs returned during `evidence()` must
    // fail explicitly instead of being silently dropped and advancing `proof:{hash}.checkpoint`.
    let mock = Mock::start(|_, b| match b["method"].as_str().unwrap_or_default() {
        "eth_chainId" => rpc(json!("0x38")),
        "eth_blockNumber" => rpc(json!("0x36")),
        "eth_getBlockByNumber" => {
            let n = hex_height(&scalar(&b["params"][0]).unwrap()).unwrap();
            rpc(block(n, now()))
        }
        "eth_getLogs" => rpc(json!([{
            "address": crate::config::PREDICT_EXCHANGE,
            "transactionHash": keccak("bad-v2-ev"),
            "blockHash": keccak("51"),
            "blockNumber": "0x33",
            "logIndex": "0x1",
            "topics": [*crate::protocol::ORDERS_MATCHED],
            // Truncated/malformed ABI payload (only 1 word instead of >= 10 words).
            "data": "0x0000000000000000000000000000000000000000000000000000000000000001"
        }])),
        _ => (404, json!({})),
    })
    .await?;
    let (cfg, w) = settings()?;
    let tmp = tempfile::tempdir()?;
    let path = tmp.path().join("v2_ev.sqlite");
    let c = db::open(&path)?;
    db::put(
        &c,
        "head",
        &Head {
            height: 51,
            hash: keccak("51"),
            time: now(),
        },
    )?;
    let signer = Signer::ephemeral(false)?;
    let wallet = signer.wallet.clone();
    let x = Arc::new(Exchange {
        api: Venue::local(signer, mock.url.join("v1/")?)?,
        wake: Notify::new(),
        recheck: Notify::new(),
        to_send: AtomicBool::new(false),
        sends: Default::default(),
        news: AtomicBool::new(false),
        lease_id: None,
        reconcile_only: false,
    });
    let rpc_clients = ReadClients::local(mock.url.clone(), Url::parse("ws://127.0.0.1:1/")?)?;
    let net = Network::new(&path, cfg, w, rpc_clients, vec![])?;

    let mut m = market()?;
    m.protocol = Protocol::Predict;
    m.exchange = crate::config::PREDICT_EXCHANGE.to_owned();
    let plan = crate::net::exchange::signing::Plan {
        wallet,
        exchange: m.exchange.clone(),
        token: "11".into(),
        buy: true,
        protocol: Protocol::Predict,
        price: amount("0.5"),
        amount: amount("10"),
        maker: amount("5"),
        taker: amount("10"),
        salt: 7,
        nonce: "0".into(),
        fee_rate_bps: 200,
        expiration: now() / 1000 + 60,
        slippage_bps: 200,
        ioc: false,
    };
    let hash = plan.hash()?;
    let job = Job {
        hash: hash.clone(),
        intent: Intent {
            id: "cluster:77:1".into(),
            hash: hash.clone(),
            market: m.id.clone(),
            source: "56:src:1".into(),
            leader: net.watch.accounts[0].address.clone(),
            dir: Direction::U,
            side: Side::Buy,
            seq: 1,
            target_qty: amount("1000"),
            requested: amount("5"),
            limit: amount("0.52"),
            vwap: amount("0.5"),
            slippage: "0".into(),
            expected: crate::orders::Quote {
                qty: amount("10"),
                cash: amount("5"),
                fee: amount("0.05"),
                fee_in_received_asset: amount("0.05"),
                avg: amount("0.5"),
                worst: amount("0.5"),
                impact: "0".into(),
                full: true,
            },
            status: Status::Unknown,
            filled: Receipt::default(),
            shares: None,
            fee_in_cash: true,
            fee_hold: amount("0.05"),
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
        },
        submission: Submission {
            plan,
            market: m,
            from: 50,
            created: now() - 1000,
            expires: now() + 15_000,
            attempted: Some(now() - 500),
            cancel_requested: false,
            locked_until: None,
            not_held: false,
            removal_unclear: false,
            requote: None,
            lease_id: None,
            target_qty_at_reserve: None,
            exit: None,
        },
        send: false,
    };
    assert!(x.evidence(&net, &job).await.is_err());
    // Checkpoint must NOT have advanced over the malformed block 51!
    assert!(db::get::<Evidence>(&c, &format!("proof:{hash}"))?.is_none());
    Ok(())
}

#[tokio::test]
async fn funds_ok_for_enforces_fresh_market_snapshot_and_nonce_even_when_global_ready() -> Result<()>
{
    // R09/ORD-04: Global `funds_ready=true` is not sufficient; BUY must verify fresh
    // `funds:{market}`, matching nonce, `orders_clear`, cash, and allowance.
    let t = TestRun::init(false).await?;
    let _hash = t.plan(amount("50"))?.unwrap();
    let j = t.take()?.unwrap();
    let c = db::open(&t.path)?;
    let ts = now();
    assert!(db::flag(&c, "funds_ready")?);
    assert!(funds_ok_for(&c, &t.net.cfg, &j.intent, &j.submission, ts)?);

    let base: State = db::get(&c, "funds:77")?.unwrap();
    // 1. Stale snapshot (> 10s old) is rejected even while global `funds_ready=true`.
    let mut stale = base.clone();
    stale.time = ts - 15_000;
    db::put(&c, "funds:77", &stale)?;
    assert!(!funds_ok_for(&c, &t.net.cfg, &j.intent, &j.submission, ts)?);

    // 2. Nonce drift is rejected.
    let mut bad_nonce = base.clone();
    bad_nonce.time = ts;
    bad_nonce.nonce = "999".into();
    db::put(&c, "funds:77", &bad_nonce)?;
    assert!(!funds_ok_for(&c, &t.net.cfg, &j.intent, &j.submission, ts)?);

    // 3. Unrelated open orders (`orders_clear = false`) is rejected for BUY.
    let mut dirty_orders = base.clone();
    dirty_orders.time = ts;
    dirty_orders.orders_clear = false;
    db::put(&c, "funds:77", &dirty_orders)?;
    assert!(!funds_ok_for(&c, &t.net.cfg, &j.intent, &j.submission, ts)?);

    // 4. Insufficient allowance for required cash is rejected.
    let mut low_allow = base.clone();
    low_allow.time = ts;
    low_allow.allowance = amount("1");
    db::put(&c, "funds:77", &low_allow)?;
    assert!(!funds_ok_for(&c, &t.net.cfg, &j.intent, &j.submission, ts)?);
    Ok(())
}

#[tokio::test]
async fn startup_network_recovery_retains_expired_market_with_unresolved_intent() -> Result<()> {
    // R10/NET-02: On restart, an already-expired market that still has an `UNKNOWN` or `PENDING`
    // intent MUST be restored from `market_meta:{id}` into `Network.cache.markets`.
    let (cfg, w) = settings()?;
    let tmp = tempfile::tempdir()?;
    let path = tmp.path().join("recover_expired.sqlite");
    let c = db::open(&path)?;
    let mut expired = market()?;
    expired.id = "987654".into();
    expired.end = now() - cfg.overlap_ms - 600_000;
    expired.start = expired.end - 300_000;
    expired.valid_until = expired.end;
    db::put(&c, &format!("market_meta:{}", expired.id), &expired)?;
    c.execute(
        "INSERT INTO intents VALUES('cluster:987654:1','0x1111','987654','UNKNOWN','56:tx:1','{}')",
        [],
    )?;
    drop(c);

    let rpc_clients = ReadClients::local(
        Url::parse("http://127.0.0.1:1/")?,
        Url::parse("ws://127.0.0.1:1/")?,
    )?;
    let net = Network::new(&path, cfg, w, rpc_clients, vec![])?;
    let cache = net.cache.read().await;
    assert!(
        cache.markets.contains_key("987654"),
        "expired market with UNKNOWN intent must be recovered into cache on startup"
    );
    Ok(())
}

#[tokio::test]
async fn zero_fill_expired_records_terminal_reason_timing_and_enqueues_bounded_requote()
-> Result<()> {
    // End-to-end live reconcile test:
    // 1. Enable `limit_wait_ms = 500` + `requote_on_zero_fill = true`.
    // 2. Plan & dispatch a BUY order; venue responds `EXPIRED` with 0 fills.
    // 3. After block stability, `poll` marks Intent `CANCELLED` with `terminal_reason = "EXPIRED"`,
    //    captures `SubmitBook` + `ExecTiming` (`submit_ms`, `venue_terminal_ms`, `confirm_ms`),
    //    emits an alert naming `FOK 未撮合过期`, and enqueues exactly 1 bounded zero-fill requote.
    let t = TestRun::init(false).await?;
    {
        let c = db::open(&t.path)?;
        let mut r = crate::risk::Risk::load(&c, &t.net.cfg)?;
        r.limit_wait_ms = 500;
        r.requote_on_zero_fill = true;
        db::put(&c, "risk", &r)?;
    }
    let hash = t.plan(amount("50"))?.expect("planned live buy");
    *t.calls.status.lock().unwrap() = "EXPIRED".to_owned();
    let j = t.take()?.expect("claimed buy job");
    assert!(j.send);
    assert!(
        j.submission.requote.is_some(),
        "primary buy carries requote context"
    );
    t.x.dispatch(&t.net, &j).await?;

    // First poll sees EXPIRED and records `first_terminal_ms`; advance mock block clock relative
    // to the first terminal observation so second poll finalizes `CANCELLED` + enqueues requote.
    let j1 = t.take()?.expect("pending job for poll 1");
    t.x.poll(&t.net, &j1).await?;
    {
        let c = db::open(&t.path)?;
        let key = format!("terminal:{hash}");
        let (state, qty, _) = db::get::<(String, Amount, i64)>(&c, &key)?.unwrap();
        db::put(&c, &key, &(state, qty, now() - 10_000))?;
    }
    let j2 = t.take()?.expect("pending job for poll 2");
    t.x.poll(&t.net, &j2).await?;

    let c = db::open(&t.path)?;
    let intent = Intent::by_hash(&c, &hash)?.expect("finalized intent");
    assert_eq!(intent.status, Status::Cancelled);
    assert_eq!(intent.filled.qty, ZERO);
    assert_eq!(intent.terminal_reason.as_deref(), Some("EXPIRED"));
    assert_eq!(intent.raw_venue_status.as_deref(), Some("EXPIRED"));
    assert_eq!(intent.cancel_source.as_deref(), Some("EXCHANGE"));
    let sb = intent.submit_book.expect("pre-submit book snapshot stored");
    assert!(sb.best_price > ZERO && sb.depth_cash > ZERO);
    let et = intent.exec_timing.expect("stage timing stored");
    assert!(et.submit_ms.is_some());
    assert!(et.venue_terminal_ms.is_some());
    assert!(et.confirm_ms.is_some());

    // Alert distinguishes FOK expiry and notes shadow-only experiment.
    let body: String = c.query_row(
        "SELECT body FROM alerts WHERE kind='本人订单核对' ORDER BY rowid DESC LIMIT 1",
        [],
        |r| r.get(0),
    )?;
    assert!(body.contains("FOK/IOC 未匹配过期 EXPIRED"), "{body}");
    assert!(body.contains("提交前盘口"), "{body}");
    assert!(body.contains("耗时分解"), "{body}");
    assert!(body.contains("零成交影子重报实验"), "{body}");

    // Strict P0 Item 11 check: live mode NEVER creates real pending waits or `#rq1` orders!
    assert!(
        !t.net.engine.has_waits(),
        "live mode must NOT queue real live requote wait"
    );
    assert!(t.net.engine.has_shadow_requotes());
    let rq_intents: i64 = c.query_row(
        "SELECT count(*) FROM intents WHERE source LIKE '%#rq1'",
        [],
        |r| r.get(0),
    )?;
    assert_eq!(
        rq_intents, 0,
        "live mode must NEVER create real #rq1 intents"
    );
    let shadows = crate::engine::load_shadow_requotes(&c)?;
    assert_eq!(shadows.len(), 1);
    assert_eq!(shadows[0].orig_hash, hash);
    assert_eq!(shadows[0].final_status, "WATCHING");
    Ok(())
}

/// BUG 10: Pre-submit SELL balance verification checks combined on-chain shares across ALL open
/// Independent sub-positions on `(market, dir)`, rejecting & locking if `available < total_open`
/// even when `available >= single_wallet_sell_qty`.
#[tokio::test]
async fn bug10_independent_sell_funds_check_requires_combined_subposition_balance() -> Result<()> {
    let t = TestRun::init(false).await?;
    let c = db::open(&t.path)?;
    let now_ms = now();
    let wa = t.net.watch.accounts[0].address.clone();
    let wb = t.net.watch.accounts[1].address.clone();

    // Two Independent sub-positions on market "77" Direction::U: 10 shares each = 20 shares total.
    let mut pf = Portfolio::load(&c, &t.net.cfg, now_ms)?;
    for wal in [&wa, &wb] {
        pf.positions.insert(
            format!("77#{wal}"),
            crate::orders::Position {
                leader: wal.clone(),
                dir: Direction::U,
                qty: amount("10"),
                basis: amount("5"),
                spent: amount("5"),
                opens: 1,
                sold: false,
                seq: 1,
                leg_cost: amount("5"),
                leg_proceeds: ZERO,
                buy_fee_shares: ZERO,
                rebate_shares: ZERO,
                buy_proof_height: 50,
                rebate_checked_height: 0,
                pre_buy_shares: ZERO,
                adds: 0,
                last_buy_ms: now_ms - 5_000,
                buy_order_hashes: vec![],
            },
        );
    }
    pf.save(&c)?;

    // On-chain snapshot reports only 15 Up shares (>= Wallet A's 10, < combined 20)!
    db::put(
        &c,
        "funds:77",
        &State {
            time: now_ms,
            height: 51,
            cash: amount("100"),
            allowance: amount("100"),
            can_sell: true,
            up: amount("15"),
            down: ZERO,
            nonce: "55".into(),
            orders_clear: true,
        },
    )?;

    let m = market()?;
    let fill = Fill {
        id: "bug10:sell".into(),
        wallet: wa,
        market: "77".into(),
        dir: Direction::U,
        side: Side::Sell,
        taker: true,
        qty: amount("10"),
        cash: amount("5"),
        fee: ZERO,
        fee_in_cash: false,
        tx: keccak("bug10:tx"),
        block: 52,
        index: 1,
        time: now_ms,
        hash: keccak("bug10:ord"),
    };
    let intent = Intent::plan(
        &fill,
        1,
        amount("10"),
        amount("0.48"),
        amount("0.50"),
        crate::orders::Quote {
            qty: amount("10"),
            cash: amount("5"),
            fee: ZERO,
            avg: amount("0.50"),
            worst: amount("0.50"),
            full: true,
            ..Default::default()
        },
    );
    let b_sell = Book {
        time: now_ms,
        bids: vec![(amount("0.50"), amount("100"))],
        asks: vec![(amount("0.51"), amount("100"))],
    };
    let plan = super::super::signing::Plan::create(
        &intent,
        &m,
        &b_sell,
        &t.x.api.signer.wallet,
        "55",
        now_ms,
    )?;
    let sub = Submission {
        plan,
        market: m,
        from: 51,
        created: now_ms,
        expires: now_ms + 10_000,
        attempted: None,
        cancel_requested: false,
        locked_until: None,
        not_held: false,
        removal_unclear: false,
        requote: None,
        lease_id: None,
        target_qty_at_reserve: None,
        exit: None,
    };
    // Second-pass Finding 3: When a confirmed fill exists at a newer block (`proof_height > state.height`),
    // `funds_ok_for` MUST still return `false` (wait for fresher snapshot) WITHOUT locking the market.
    db::put(&c, "proof_height:77", &52u64)?;
    assert!(
        !funds_ok_for(&c, &t.net.cfg, &intent, &sub, now_ms)?,
        "stale pre-fill snapshot must defer SELL"
    );
    assert!(
        !db::flag(&c, "lock:77")?,
        "stale pre-fill snapshot (proof_height > state.height) must NOT lock market 77"
    );

    // Once snapshot height catches up (`state.height >= proof_height`), a real shortfall locks market 77.
    db::put(&c, "proof_height:77", &51u64)?;
    assert!(
        !funds_ok_for(&c, &t.net.cfg, &intent, &sub, now_ms)?,
        "BUG 10: SELL must be refused when on-chain shares (15) < combined open sub-positions (20)"
    );
    assert!(
        db::flag(&c, "lock:77")?,
        "BUG 10: market 77 must be locked when combined open strategy shares exceed on-chain balance"
    );
    Ok(())
}

/// BUG 20: Live add-on BUY (`intent.is_add == true`) enforces `risk.add_cutoff_ms` on `sub.expires`
/// when `add_cutoff_ms > cfg.cutoff`.
#[tokio::test]
async fn bug20_live_addon_buy_applies_add_cutoff_ms_to_expiration() -> Result<()> {
    let t = TestRun::init(false).await?;
    let mut c = db::open(&t.path)?;
    let mut m = market()?;
    let now_ms = now();
    m.start = now_ms - 230_000;
    m.end = now_ms + 70_000; // 300s duration; cfg.cutoff = 20s, add_cutoff_ms = 65s -> only 5s left!
    m.valid_until = m.end + 60_000;

    let mut r = crate::risk::Risk::load(&c, &t.net.cfg)?;
    r.max_adds = 1;
    r.add_cutoff_ms = 65_000; // > cfg.cutoff (20_000) -> expires must clamp to m.end - 65_000 = now_ms + 5_000!
    db::put(&c, "risk", &r)?;
    db::put(&c, "execution_cash", &"100")?;
    db::put(
        &c,
        "funds:77",
        &State {
            time: now_ms,
            height: 51,
            cash: amount("100"),
            allowance: amount("100"),
            can_sell: true,
            up: ZERO,
            down: ZERO,
            nonce: "55".into(),
            orders_clear: true,
        },
    )?;

    let wa = t.net.watch.accounts[0].address.clone();
    let fill = Fill {
        id: "bug20:add".into(),
        wallet: wa,
        market: "77".into(),
        dir: Direction::U,
        side: Side::Buy,
        taker: true,
        qty: amount("100"),
        cash: amount("50"),
        fee: ZERO,
        fee_in_cash: false,
        tx: keccak("bug20:tx"),
        block: 52,
        index: 1,
        time: now_ms,
        hash: keccak("bug20:ord"),
    };
    let mut intent = Intent::plan(
        &fill,
        2,
        amount("5"),
        amount("0.51"),
        amount("0.50"),
        crate::orders::Quote {
            qty: amount("10"),
            cash: amount("5"),
            fee: ZERO,
            avg: amount("0.50"),
            worst: amount("0.50"),
            full: true,
            ..Default::default()
        },
    );
    intent.is_add = true;
    let b = Book {
        time: now_ms,
        bids: vec![(amount("0.49"), amount("100"))],
        asks: vec![(amount("0.50"), amount("100"))],
    };
    let ob = Observation {
        fill: &fill,
        market: &m,
        book: Some(&b),
        observed: now_ms,
        now: now_ms,
        history: false,
    };
    let reserved = db::write(&mut c, |tx| t.x.reserve(tx, &t.net.cfg, &ob, &mut intent))?;
    assert!(reserved, "add-on BUY should reserve cleanly before cutoff");
    let sub: Submission = db::get(&c, &format!("job:{}", intent.hash))?.expect("job saved");
    let max_allowed_expires = m.end - 65_000;
    assert!(
        sub.expires <= max_allowed_expires,
        "BUG 20: add-on BUY sub.expires ({}) must respect add_cutoff_ms cap ({})",
        sub.expires,
        max_allowed_expires
    );
    Ok(())
}

/// A trader's own order rounding leaves a rest on the side it sold out of. The engine does
/// not count such a rest as a second side, so it reserves the buy. The check before sending
/// has to agree, or the buy is voided and opening pauses over nothing.
#[tokio::test]
async fn a_leftover_on_the_other_side_does_not_void_a_buy_before_it_is_sent() -> Result<()> {
    let t = TestRun::init(false).await?;
    let mut c = db::open(&t.path)?;
    let now_ms = now();
    let wa = t.net.watch.accounts[0].address.clone();
    let configured = crate::follow::configured(&t.net.cfg, &t.net.watch, true);
    db::write(&mut c, |tx| {
        crate::follow::adopt(tx, &t.net.cfg, &t.net.watch, &configured, now_ms)
    })?;
    let _hash = t.plan(amount("50"))?.expect("reserved live BUY intent");
    let mut j = t.take()?.expect("claimed live BUY job");
    let at = j.submission.created;
    // The venue's smallest buy is worth 1 USDT in every market. The fixture's is smaller.
    j.submission.market.min_value = ONE;
    let rest = j.submission.market.leftover();
    assert!(rest > crate::protocol::MIN_SHARES, "{rest}");
    let mut held = |other: Amount| -> Result<bool> {
        db::write(&mut c, |tx| {
            db::put(
                tx,
                &format!("target:77:{wa}"),
                &json!({"up": amount("1000"), "down": other, "last": [52u64, 1u64], "last_sub": 0u64}),
            )?;
            allowed(tx, &j.intent, &j.submission, at)
        })
    };
    assert!(held(ZERO)?);
    // The smallest order the venue takes, and just under the smallest position.
    assert!(held(crate::protocol::MIN_SHARES)?);
    assert!(held(Amount(rest.0 - 1))?);
    // A real second side still stops the buy.
    assert!(!held(rest)?);
    assert!(!held(amount("1000"))?);
    Ok(())
}

/// A03 & C03: Pre-send `allowed` aborts when leader is muted, target sells/reduces
/// balance, or `exec_lease` is lost; `reconcile_only` blocks dispatch and skips venue cancels.
#[tokio::test]
async fn a03_c03_pre_send_recheck_reconcile_only_and_exec_lease_guards() -> Result<()> {
    let t = TestRun::init(false).await?;
    let mut c = db::open(&t.path)?;
    let now_ms = now();
    let wa = t.net.watch.accounts[0].address.clone();
    let configured = crate::follow::configured(&t.net.cfg, &t.net.watch, true);
    db::write(&mut c, |tx| {
        crate::follow::adopt(tx, &t.net.cfg, &t.net.watch, &configured, now_ms)?;
        db::acquire_exec_lease(tx, "inst-owner", "live", false, now_ms)?;
        Ok(())
    })?;
    let _hash = t.plan(amount("50"))?.expect("reserved live BUY intent");
    let mut j = t.take()?.expect("claimed live BUY job");
    let check_ms = j.submission.created;
    j.submission.lease_id = Some("inst-owner".into());
    j.submission.target_qty_at_reserve = Some(amount("1000"));

    // Baseline: allowed when unmuted, target still >= 1000, and lease held.
    assert!(allowed(&c, &j.intent, &j.submission, check_ms)?);

    // A03 (1): Target sells down below `target_qty_at_reserve` -> abort pre-send!
    db::write(&mut c, |tx| {
        db::put(
            tx,
            &format!("target:77:{wa}"),
            &json!({"up": amount("500"), "down": ZERO, "last": [52u64, 1u64], "last_sub": 0u64}),
        )
    })?;
    assert!(
        !allowed(&c, &j.intent, &j.submission, check_ms + 10)?,
        "A03: decreased target balance must abort pre-send"
    );

    // Restore target balance; check A03 (2): muted leader -> abort pre-send!
    db::write(&mut c, |tx| {
        db::put(
            tx,
            &format!("target:77:{wa}"),
            &json!({"up": amount("1000"), "down": ZERO, "last": [53u64, 1u64], "last_sub": 0u64}),
        )?;
        let rev = crate::follow::revision(tx, &t.net.cfg, &t.net.watch)?;
        crate::follow::set_muted_checked(
            tx,
            &t.net.cfg,
            &t.net.watch,
            std::slice::from_ref(&wa),
            true,
            crate::follow::By::Web,
            check_ms + 20,
            &rev,
        )?;
        Ok(())
    })?;
    assert!(
        !allowed(&c, &j.intent, &j.submission, check_ms + 20)?,
        "A03: muted leader must abort pre-send"
    );

    // C03 (1): Lost `exec_lease` (taken by inst-other) -> abort pre-send!
    db::write(&mut c, |tx| {
        let rev = crate::follow::revision(tx, &t.net.cfg, &t.net.watch)?;
        crate::follow::set_muted_checked(
            tx,
            &t.net.cfg,
            &t.net.watch,
            std::slice::from_ref(&wa),
            false,
            crate::follow::By::Web,
            check_ms + 30,
            &rev,
        )?;
        db::release_exec_lease(tx, "inst-owner")?;
        db::acquire_exec_lease(tx, "inst-other", "live", false, check_ms + 30)?;
        Ok(())
    })?;
    assert!(
        !allowed(&c, &j.intent, &j.submission, check_ms + 30)?,
        "C03: lost exec_lease must abort pre-send"
    );

    // C03 (2): `reconcile_only = true` blocks pre-send `allowed` and `dispatch`
    // without calling venue submit or cancel endpoints.
    db::write(&mut c, |tx| {
        db::release_exec_lease(tx, "inst-other")?;
        db::acquire_exec_lease(tx, "inst-owner", "live", true, check_ms + 40)?;
        db::put(tx, "reconcile_only", &true)?;
        Ok(())
    })?;
    assert!(
        !allowed(&c, &j.intent, &j.submission, check_ms + 40)?,
        "C03: reconcile_only flag must block pre-send"
    );
    let ro_x = Exchange {
        api: Venue::local(Signer::ephemeral(false)?, t._server.url.join("v1/")?)?,
        wake: Notify::new(),
        recheck: Notify::new(),
        to_send: AtomicBool::new(false),
        sends: Default::default(),
        news: AtomicBool::new(false),
        lease_id: Some("inst-owner".into()),
        reconcile_only: true,
    };
    j.send = true;
    ro_x.dispatch(&t.net, &j).await?;
    assert_eq!(
        t.calls.submits.load(SeqCst),
        0,
        "C03: reconcile_only dispatch must never submit orders"
    );
    assert_eq!(
        t.calls.cancels.load(SeqCst),
        0,
        "C03: reconcile_only must never cancel orders on venue"
    );
    Ok(())
}

/// Real-world live regression (market 5440230):
/// - TargetNetPosition BUY receipt displays true cumulative net holding ratio (`占目标净持仓`)
///   instead of distorted gross-fill / single-trigger ratio (`占目标份额`).
/// - SELL receipt displays target vs our sell average price comparison (`目标均价 ...，我方卖价 ...`).
#[tokio::test]
async fn net_position_buy_receipt_shows_cumulative_ratio_and_sell_receipt_shows_price_gap()
-> Result<()> {
    let t = TestRun::init(false).await?;
    let mut c = db::open(&t.path)?;
    let leader = t.net.watch.accounts[0].address.clone();
    let mut r = crate::risk::Risk::of(&t.net.cfg);
    r.sizing_mode = crate::risk::SizingMode::TargetNetPosition;
    r.ratio = amount("0.01");
    r.instant_follow = true;
    r.net_continuous_add = true;
    r.small_fill_accumulate = true;
    r.max_order = amount("50");
    r.max_market = amount("100");
    r.loss = amount("100");
    db::put(&c, "risk", &r)?;

    // 1. Plan & execute a TargetNetPosition 1% BUY on market "77" (target 1000 @ 0.50 -> ~10 shares).
    let buy_hash = t.plan(amount("50"))?.expect("net-position buy intent");
    t.x.dispatch(&t.net, &t.take()?.unwrap()).await?;
    t.x.poll(&t.net, &t.take()?.unwrap()).await?;
    let buy_body: String = c.query_row(
        "SELECT body FROM alerts WHERE kind='本人订单核对' ORDER BY rowid DESC LIMIT 1",
        [],
        |r| r.get(0),
    )?;
    assert!(
        buy_body.contains("占目标净持仓"),
        "TargetNetPosition BUY receipt must show 占目标净持仓:\n{buy_body}"
    );
    assert!(
        !buy_body.contains("占目标份额"),
        "TargetNetPosition BUY receipt must not show single-fill 占目标份额:\n{buy_body}"
    );
    let buy_intent = Intent::by_hash(&c, &buy_hash)?.unwrap();
    let held_qty = buy_intent
        .filled
        .qty
        .saturating_sub(buy_intent.filled.fee_asset);
    assert!(held_qty > ZERO, "expected positive net holding after BUY");

    // 2. Refresh on-chain wallet funds and execute a follow-SELL (target sells 1000 @ 0.45 while
    //    our book bid fills @ 0.48 -> 目标均价 0.45，我方卖价 0.48（高卖 0.03）).
    let now_ms = now();
    let m = t.net.cache.read().await.markets.get("77").cloned().unwrap();
    let b = Book {
        time: now_ms,
        asks: vec![(amount("0.50"), amount("50"))],
        bids: vec![(amount("0.48"), amount("50"))],
    };
    {
        let mut cache = t.net.cache.write().await;
        cache.book(&m.id, b.clone());
    }
    let state = State {
        time: now_ms,
        height: 50,
        cash: amount("50"),
        allowance: amount("50"),
        can_sell: true,
        up: held_qty,
        down: ZERO,
        nonce: "0".into(),
        orders_clear: true,
    };
    db::put(&c, "funds:77", &state)?;
    db::put(&c, "wallet_ready", &true)?;
    db::put(&c, "funds_ready", &true)?;
    let f_sell = Fill {
        id: "sell:77:1".into(),
        block: 46,
        index: 1,
        tx: "0x".to_owned() + &"2".repeat(64),
        time: now_ms,
        market: m.id.clone(),
        wallet: leader,
        hash: "0x".to_owned() + &"3".repeat(64),
        dir: Direction::U,
        side: Side::Sell,
        taker: true,
        fee: ZERO,
        fee_in_cash: true,
        qty: amount("1000"),
        cash: amount("450"),
    };
    let sell_ob = Observation {
        fill: &f_sell,
        market: &m,
        book: Some(&b),
        observed: now_ms,
        now: now_ms,
        history: false,
    };
    let sell_hash = db::write(&mut c, |tx| {
        Ok(t.net.engine.ingest(tx, sell_ob, &f_sell)?.intent)
    })?
    .expect("follow-sell intent");
    assert!(!sell_hash.is_empty());
    t.x.dispatch(&t.net, &t.take()?.unwrap()).await?;
    t.x.poll(&t.net, &t.take()?.unwrap()).await?;
    let sell_body: String = c.query_row(
        "SELECT body FROM alerts WHERE kind='本人订单核对' ORDER BY rowid DESC LIMIT 1",
        [],
        |r| r.get(0),
    )?;
    assert!(
        sell_body.contains("目标均价 0.45，我方卖价 0.48（高卖 0.03）"),
        "SELL receipt must display target vs our sell price comparison:\n{sell_body}"
    );
    Ok(())
}

/// A trader's sale of the whole position, as the realtime feed hands it to the engine.
fn leader_sale(leader: &str, at: i64) -> Fill {
    Fill {
        id: "sale:77:1".into(),
        block: 46,
        index: 1,
        tx: keccak("sale-tx"),
        time: at,
        market: "77".into(),
        wallet: leader.to_owned(),
        hash: keccak("sale-order"),
        dir: Direction::U,
        side: Side::Sell,
        taker: true,
        fee: ZERO,
        fee_in_cash: true,
        qty: amount("1000"),
        cash: amount("480"),
    }
}

/// The wallet check on file is the one taken for `shares` of the rising side, at `at`.
fn wallet_check(c: &Connection, shares: Amount, at: i64) -> Result<()> {
    let state = State {
        time: at,
        height: 50,
        cash: amount("50"),
        allowance: amount("50"),
        can_sell: true,
        up: shares,
        down: ZERO,
        nonce: "0".into(),
        orders_clear: true,
    };
    db::put(c, "funds:77", &state)
}

/// Our buy has filled and is in the ledger. The wallet check on file was taken before it
/// and shows no shares yet; the next one is a moment away. A sale the trader makes in
/// between must wait for that check and then go out, not be dropped with a pause.
#[tokio::test]
async fn a_follow_sell_ahead_of_the_wallet_check_waits_for_it_and_then_sells() -> Result<()> {
    let t = TestRun::init(false).await?;
    let mut c = db::open(&t.path)?;
    let leader = t.net.watch.accounts[0].address.clone();
    let buy = t.plan(amount("50"))?.expect("buy intent");
    t.x.dispatch(&t.net, &t.take()?.unwrap()).await?;
    t.x.poll(&t.net, &t.take()?.unwrap()).await?;
    assert_eq!(Intent::by_hash(&c, &buy)?.unwrap().status, Status::Filled);
    let at = now();
    let held = Portfolio::load(&c, &t.net.cfg, at)?
        .find_open_for("77", &leader)
        .map(|(_, p)| p.qty)
        .expect("position");
    assert!(held > ZERO);

    let m = t.net.cache.read().await.markets.get("77").cloned().unwrap();
    let b = Book {
        time: at,
        asks: vec![(amount("0.50"), amount("50"))],
        bids: vec![(amount("0.48"), amount("50"))],
    };
    t.net.cache.write().await.book(&m.id, b.clone());
    db::put(&c, "wallet_ready", &true)?;
    // Still the check from before the buy.
    wallet_check(&c, ZERO, at)?;
    let sale = leader_sale(&leader, at);
    let ob = Observation {
        fill: &sale,
        market: &m,
        book: Some(&b),
        observed: at,
        now: at,
        history: false,
    };
    let decided = db::write(&mut c, |tx| t.net.engine.ingest(tx, ob, &sale))?;
    assert_eq!(decided.reason, "等待退出排队", "{:?}", decided.note);
    assert!(decided.intent.is_none());
    assert!(
        !db::flag(&c, "pause")?,
        "a sale that only has to wait must not pause"
    );
    assert_eq!(crate::engine::load_pending_exits(&c)?.len(), 1);
    assert!(t.take()?.is_none(), "nothing may be sent before the check");

    // A book update before the check has caught up changes nothing.
    let early = db::write(&mut c, |tx| {
        t.net.engine.drain_pending_exits(tx, &m, Some(&b), now())
    })?;
    assert!(early.is_empty());
    assert_eq!(crate::engine::load_pending_exits(&c)?.len(), 1);
    assert!(!db::flag(&c, "pause")?);

    // The next check sees the shares. The sale goes out and closes the position.
    wallet_check(&c, held, now())?;
    let sold = db::write(&mut c, |tx| {
        t.net.engine.drain_pending_exits(tx, &m, Some(&b), now())
    })?;
    assert_eq!(sold.len(), 1);
    assert_eq!(sold[0].reason, "SELL");
    assert!(crate::engine::load_pending_exits(&c)?.is_empty());
    t.x.dispatch(&t.net, &t.take()?.unwrap()).await?;
    t.x.poll(&t.net, &t.take()?.unwrap()).await?;
    let left = Portfolio::load(&c, &t.net.cfg, now())?;
    assert!(left.find_open_for("77", &leader).is_none());
    assert!(!db::flag(&c, "pause")?);
    Ok(())
}

/// Our filled buy, then the trader's sale while the wallet check on file still shows no
/// shares: the sale waits in the exit queue. Returns the ledger, the trader and when.
async fn a_sale_waiting_for_the_wallet_check(t: &TestRun) -> Result<(Connection, String, i64)> {
    let (c, leader, at, reason) = a_sale_ahead_of_the_wallet_check(t, 0).await?;
    assert_eq!(reason, "等待退出排队");
    assert_eq!(crate::engine::load_pending_exits(&c)?.len(), 1);
    // It asked for a wallet check now, not at the next turn of the loop.
    assert!(wallet_check_asked_for(t).await);
    Ok((c, leader, at))
}

/// Whether a wallet check has been asked for and not yet taken.
async fn wallet_check_asked_for(t: &TestRun) -> bool {
    tokio::time::timeout(Duration::from_millis(1), t.x.recheck.notified())
        .await
        .is_ok()
}

/// The same, with `waiting` exits of other markets already in the queue. Returns what
/// the engine decided for the sale as well.
async fn a_sale_ahead_of_the_wallet_check(
    t: &TestRun,
    waiting: usize,
) -> Result<(Connection, String, i64, &'static str)> {
    let mut c = db::open(&t.path)?;
    let leader = t.net.watch.accounts[0].address.clone();
    t.plan(amount("50"))?.expect("buy intent");
    t.x.dispatch(&t.net, &t.take()?.unwrap()).await?;
    t.x.poll(&t.net, &t.take()?.unwrap()).await?;
    let at = now();
    let others = (0..waiting)
        .map(|n| crate::engine::PendingExit {
            fill: Fill {
                market: format!("other{n}"),
                ..leader_sale(&leader, at)
            },
            market_id: format!("other{n}"),
            target_before: amount("1000"),
            target_after: ZERO,
            observed_ms: at,
            queued_ms: at,
            attempts: 0,
            deferred_for_pending_buy: false,
            ours: None,
            retry_ms: 0,
            waiting: crate::engine::ExitWait::Order,
            detail: String::new(),
            sources: false,
            rest: false,
            book_from: 0,
        })
        .collect::<Vec<_>>();
    if !others.is_empty() {
        db::put(&c, crate::engine::PENDING_EXITS_KEY, &others)?;
    }
    let m = t.net.cache.read().await.markets.get("77").cloned().unwrap();
    let b = Book {
        time: at,
        asks: vec![(amount("0.50"), amount("50"))],
        bids: vec![(amount("0.48"), amount("50"))],
    };
    db::put(&c, "wallet_ready", &true)?;
    wallet_check(&c, ZERO, at)?;
    // The settled buy asked for a wallet check of its own. Take it, so that one asked
    // for by the sale can be told apart.
    wallet_check_asked_for(t).await;
    let sale = leader_sale(&leader, at);
    let ob = Observation {
        fill: &sale,
        market: &m,
        book: Some(&b),
        observed: at,
        now: at,
        history: false,
    };
    let decided = db::write(&mut c, |tx| t.net.engine.ingest(tx, ob, &sale))?;
    Ok((c, leader, at, decided.reason))
}

/// With no room left in the queue the sale cannot wait. It is reported at once, as
/// before: the unsold shares on record and opening paused.
#[tokio::test]
async fn a_follow_sell_that_cannot_wait_because_the_queue_is_full_is_reported_at_once() -> Result<()>
{
    let t = TestRun::init(false).await?;
    let full = crate::follow::MOST * 2;
    let (c, leader, at, reason) = a_sale_ahead_of_the_wallet_check(&t, full).await?;
    assert_eq!(reason, "执行钱包未就绪或签名保护不满足");
    assert_eq!(crate::engine::load_pending_exits(&c)?.len(), full);
    assert!(db::flag(&c, "pause")?);
    // Nothing waits for a wallet check, so none is asked for.
    assert!(!wallet_check_asked_for(&t).await);
    let held = Portfolio::load(&c, &t.net.cfg, at)?
        .find_open_for("77", &leader)
        .map(|(_, p)| p.qty)
        .expect("position");
    let gap = db::get::<crate::engine::ExitGap>(&c, "exit_gap:77")?.expect("gap on record");
    assert_eq!((gap.actual_qty, gap.gap_qty), (held, held));
    // One place less taken and the same sale waits.
    let t = TestRun::init(false).await?;
    let (c, _, _, reason) = a_sale_ahead_of_the_wallet_check(&t, full - 1).await?;
    assert_eq!(reason, "等待退出排队");
    assert_eq!(crate::engine::load_pending_exits(&c)?.len(), full);
    assert!(!db::flag(&c, "pause")?);
    Ok(())
}

/// A queued sale nothing ever sends is given up when its time is over, with the unsold
/// shares on record and opening paused. No book update and no order of its market has
/// to come for that: after the market has closed neither does.
#[tokio::test]
async fn a_queued_follow_sell_is_given_up_when_its_time_is_over_whatever_its_market() -> Result<()>
{
    let t = TestRun::init(false).await?;
    let (mut c, leader, at) = a_sale_waiting_for_the_wallet_check(&t).await?;
    let held = Portfolio::load(&c, &t.net.cfg, at)?
        .find_open_for("77", &leader)
        .map(|(_, p)| p.qty)
        .expect("position");
    let limit = crate::engine::QUEUED_EXIT_TTL_MS.max(t.net.cfg.expiry);

    // Within its time it stays, however often the queue is looked at.
    for wait in [0, 1_000, limit] {
        let gone = db::write(&mut c, |tx| {
            t.net.engine.expire_pending_exits(tx, at + wait)
        })?;
        assert_eq!(gone, 0, "after {wait} ms");
    }
    assert_eq!(crate::engine::load_pending_exits(&c)?.len(), 1);
    assert!(!db::flag(&c, "pause")?);

    let gone = db::write(&mut c, |tx| {
        t.net.engine.expire_pending_exits(tx, at + limit + 1)
    })?;
    assert_eq!(gone, 1);
    assert!(crate::engine::load_pending_exits(&c)?.is_empty());
    assert!(!t.net.engine.has_pending_exits());
    assert!(db::flag(&c, "pause")?);
    let gap = db::get::<crate::engine::ExitGap>(&c, "exit_gap:77")?.expect("gap on record");
    assert_eq!(
        (gap.actual_qty, gap.ideal_qty, gap.gap_qty),
        (held, ZERO, held)
    );
    assert_eq!(gap.leader, leader);
    let (reason, note): (String, String) = c.query_row(
        "SELECT d.reason,n.detail FROM decisions d JOIN decision_notes n ON n.id=d.id WHERE d.id='sale:77:1'",
        [],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    assert_eq!(reason, "卖出信号过期");
    assert!(note.contains("到期"), "{note}");
    // Nothing is given up twice.
    let again = db::write(&mut c, |tx| {
        t.net.engine.expire_pending_exits(tx, at + limit + 5_000)
    })?;
    assert_eq!(again, 0);
    Ok(())
}

/// Once the position is settled or closed there is nothing left to report: the entry
/// just leaves the queue, and with it the bar on deleting its trader.
#[tokio::test]
async fn a_queued_follow_sell_whose_position_is_gone_leaves_the_queue_quietly() -> Result<()> {
    let t = TestRun::init(false).await?;
    let (mut c, leader, at) = a_sale_waiting_for_the_wallet_check(&t).await?;
    let limit = crate::engine::QUEUED_EXIT_TTL_MS.max(t.net.cfg.expiry);
    let mut portfolio = Portfolio::load(&c, &t.net.cfg, at)?;
    let (key, _) = portfolio.find_open_for("77", &leader).expect("position");
    portfolio.positions.remove(&key);
    portfolio.save(&c)?;

    let gone = db::write(&mut c, |tx| {
        t.net.engine.expire_pending_exits(tx, at + limit + 1)
    })?;
    assert_eq!(gone, 1);
    assert!(crate::engine::load_pending_exits(&c)?.is_empty());
    assert!(!db::flag(&c, "pause")?);
    assert!(db::get::<crate::engine::ExitGap>(&c, "exit_gap:77")?.is_none());
    Ok(())
}

/// The bot holds shares after the first account's buy, and that account then sells.
struct Exit {
    t: TestRun,
    c: Connection,
    leader: String,
    /// Our shares.
    held: Amount,
    /// Orders the venue had taken before the sale.
    before: usize,
    /// The newest confirmed block.
    height: u64,
}
impl Exit {
    async fn new() -> Result<Self> {
        Self::with(|_| {}).await
    }
    /// With these settings.
    async fn with(set: fn(&mut crate::risk::Risk)) -> Result<Self> {
        let t = TestRun::init(false).await?;
        let c = db::open(&t.path)?;
        let mut risk = crate::risk::Risk::of(&t.net.cfg);
        set(&mut risk);
        db::put(&c, "risk", &risk)?;
        t.plan(amount("50"))?.expect("buy intent");
        t.x.dispatch(&t.net, &t.take()?.unwrap()).await?;
        t.x.poll(&t.net, &t.take()?.unwrap()).await?;
        let leader = t.net.watch.accounts[0].address.clone();
        let mut s = Self {
            before: t.calls.submits.load(SeqCst),
            held: ZERO,
            height: 52,
            t,
            c,
            leader,
        };
        s.held = s.holds()?;
        assert!(s.held > amount("9"));
        s.ready("50").await?;
        Ok(s)
    }
    fn holds(&self) -> Result<Amount> {
        Ok(Portfolio::load(&self.c, &self.t.net.cfg, now())?
            .find_open_for("77", &self.leader)
            .map_or(ZERO, |(_, p)| p.qty))
    }
    /// Everything a sale needs, as of now: the wallet link, a wallet check that shows our
    /// shares, the market's terms, and bids for `shares` at 0.48.
    async fn ready(&self, shares: &str) -> Result<()> {
        self.ready_at(shares, now()).await
    }
    async fn ready_at(&self, shares: &str, time: i64) -> Result<()> {
        db::put(&self.c, "wallet_ready", &true)?;
        wallet_check(&self.c, self.holds()?, time)?;
        let mut cache = self.t.net.cache.write().await;
        let m = cache.markets.get_mut("77").unwrap();
        m.valid_until = m.end;
        cache.book("77", bids(shares, time));
        Ok(())
    }
    /// The smallest buy is 1 USDT, as on the venue, and the ledger knows the market. The one
    /// of the tests has smaller sizes.
    async fn venue_sizes(&self) -> Result<()> {
        let mut cache = self.t.net.cache.write().await;
        let m = cache.markets.get_mut("77").unwrap();
        m.min_value = ONE;
        db::put(&self.c, "market_meta:77", m)
    }
    /// The account sells `qty` of its 1000 shares, and the engine decides on it.
    async fn sells(&mut self, n: u64, qty: &str) -> Result<crate::engine::Decision> {
        let at = now();
        let mut sale = leader_sale(&self.leader, at);
        sale.id = format!("sale:77:{n}");
        sale.index = n;
        (sale.tx, sale.hash) = (keccak(format!("tx{n}")), keccak(format!("order{n}")));
        sale.qty = amount(qty);
        sale.cash = sale.qty.cost(amount("0.48"))?;
        let (m, b) = {
            let cache = self.t.net.cache.read().await;
            (cache.markets["77"].clone(), cache.books.get("77").cloned())
        };
        let ob = Observation {
            fill: &sale,
            market: &m,
            book: b.as_ref(),
            observed: at,
            now: at,
            history: false,
        };
        db::write(&mut self.c, |c| self.t.net.engine.ingest(c, ob, &sale))
    }
    /// The account buys `qty` shares of the side again.
    async fn buys_back(&mut self, qty: &str) -> Result<()> {
        if amount(qty) > ZERO {
            self.buys(qty, None).await?;
        }
        Ok(())
    }
    async fn buys(&mut self, qty: &str, book: Option<&Book>) -> Result<crate::engine::Decision> {
        let at = now();
        let mut f = leader_sale(&self.leader, at);
        f.qty = amount(qty);
        (f.id, f.side, f.block) = ("back:77".into(), Side::Buy, 48);
        (f.tx, f.hash) = (keccak("back"), keccak("back order"));
        f.cash = f.qty.cost(amount("0.5"))?;
        let m = self.t.net.cache.read().await.markets["77"].clone();
        let ob = Observation {
            fill: &f,
            market: &m,
            book,
            observed: at,
            now: at,
            history: false,
        };
        db::write(&mut self.c, |c| self.t.net.engine.ingest(c, ob, &f))
    }
    /// One turn of the order loop: takes the next order and sends it.
    async fn send(&self) -> Result<()> {
        if let Some(j) = self.t.take()? {
            assert!(j.send);
            if let Err(e) = self.t.x.dispatch(&self.t.net, &j).await {
                self.t
                    .x
                    .unknown(&self.t.net, &j.hash, &e.to_string())
                    .await?;
            }
        }
        Ok(())
    }
    /// The open order gets its result, from a chain that has gone on since it was sent.
    async fn check(&mut self) -> Result<()> {
        self.height += 1;
        let head = Head {
            height: self.height,
            hash: keccak(self.height.to_string()),
            time: now(),
        };
        db::put(&self.c, "head", &head)?;
        let j = self.t.take()?.context("no open order")?;
        assert!(!j.send);
        self.t.x.poll(&self.t.net, &j).await
    }
    /// What a book update does for the exits that wait. Returns the orders made.
    async fn retry(&mut self) -> Result<usize> {
        self.retry_at(now()).await
    }
    async fn retry_at(&mut self, time: i64) -> Result<usize> {
        let (m, b) = {
            let cache = self.t.net.cache.read().await;
            (cache.markets["77"].clone(), cache.books["77"].clone())
        };
        let engine = &self.t.net.engine;
        engine.mark_exits_dirty();
        let made = db::write(&mut self.c, |c| engine.on_book_update(c, &m, &b, time))?;
        Ok(made.iter().filter(|d| d.intent.is_some()).count())
    }
    fn queue(&self) -> Result<Vec<PendingExit>> {
        load_pending_exits(&self.c)
    }
    /// The reason and the order of the decision on the account's sale number `n`.
    fn decision(&self, n: u64) -> Result<(String, Option<String>)> {
        Ok(self.c.query_row(
            "SELECT reason,intent FROM decisions WHERE id=?",
            [format!("sale:77:{n}")],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?)
    }
    fn gap(&self) -> Result<Option<crate::engine::ExitGap>> {
        db::get(&self.c, "exit_gap:77")
    }
    /// The orders the venue took since the sale.
    fn sent(&self) -> usize {
        self.t.calls.submits.load(SeqCst) - self.before
    }
    fn untroubled(&self) -> Result<()> {
        let told = self
            .c
            .prepare("SELECT body FROM alerts WHERE kind='暂停新开仓'")?
            .query_map([], |r| r.get::<_, String>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        assert!(!db::flag(&self.c, "pause")?, "{told:?}");
        assert!(self.gap()?.is_none());
        Ok(())
    }
}
fn bids(shares: &str, time: i64) -> Book {
    Book {
        time,
        asks: vec![(amount("0.50"), amount("50"))],
        bids: vec![(amount("0.48"), amount(shares))],
    }
}
async fn until(time: i64) {
    tokio::time::sleep(Duration::from_millis((time - now()).max(0) as u64 + 1)).await;
}

/// Nothing was sold when the order never left for the venue, so the exit waits a moment
/// and goes again. It used to be given up with a pause, however short the fault was.
#[test]
fn a_follow_sell_that_never_left_is_made_again_and_sent_once() -> Result<()> {
    async fn case(fault: &str) -> Result<()> {
        let mut s = Exit::new().await?;
        let d = s.sells(1, "1000").await?;
        assert_eq!(d.reason, "SELL");
        let first = d.intent.expect("order");
        // Between the decision and the request something fails.
        match fault {
            "book" => s.t.net.cache.write().await.books.clear(),
            "terms" => {
                let mut cache = s.t.net.cache.write().await;
                cache.markets.get_mut("77").unwrap().valid_until = now() - 1;
            }
            "wallet link" => db::put(&s.c, "wallet_ready", &false)?,
            "wallet check" => wallet_check(&s.c, s.held, now() - 11_000)?,
            "rate limit" => s.t.x.api.back_off_until(now() + 400),
            "order refused" => s.t.calls.refuse.store(400, SeqCst),
            "token refused" => s.t.calls.refuse.store(401, SeqCst),
            _ => unreachable!(),
        }
        let at = now();
        s.send().await?;
        let order = Intent::by_hash(&s.c, &first)?.unwrap();
        assert_eq!((order.status, order.filled.qty), (Status::Cancelled, ZERO));
        s.untroubled()?;
        assert_eq!((s.sent(), s.holds()?), (0, s.held));
        let queue = s.queue()?;
        assert_eq!((queue.len(), queue[0].attempts), (1, 1));
        let waiting = match fault {
            "terms" => ExitWait::Terms,
            _ => ExitWait::Unsent,
        };
        let from = queue[0].retry_ms;
        assert!(from >= at + 250 && from >= s.t.x.api.wait_until());
        // The queue is read again as soon as that order is closed. On a machine that is
        // busy the pause can be over by then, and the exit waits for a newer book.
        let waits = &queue[0].waiting;
        let late = now() >= from && *waits == ExitWait::Book;
        assert!(*waits == waiting || late, "{fault}: {waits:?}");
        // The decision waits as if that order had never been made.
        assert_eq!(s.decision(1)?, ("等待退出排队".to_owned(), None));

        // All is well again, but the pause is not over yet.
        s.t.calls.refuse.store(0, SeqCst);
        s.ready_at("50", from - 1).await?;
        assert_eq!(s.retry_at(from - 1).await?, 0);
        assert!(s.t.take()?.is_none());
        until(from).await;
        s.ready("50").await?;
        assert_eq!(s.retry().await?, 1);
        assert!(s.queue()?.is_empty());
        s.send().await?;
        s.check().await?;
        assert_eq!((s.sent(), s.holds()?), (1, ZERO));
        let (reason, second) = s.decision(1)?;
        assert_eq!(reason, "SELL");
        let second = Intent::by_hash(&s.c, &second.unwrap())?.unwrap();
        assert!(second.hash != first && second.status == Status::Filled);
        assert_eq!(second.filled.qty, s.held);
        s.untroubled()?;
        // Nothing is left that could sell once more.
        s.ready("50").await?;
        assert_eq!(s.retry().await?, 0);
        assert!(s.t.take()?.is_none());
        Ok(())
    }
    let faults = [
        "book",
        "terms",
        "wallet link",
        "wallet check",
        "rate limit",
        "order refused",
        "token refused",
    ];
    side_by_side(&faults, |fault| (*fault).to_owned(), case)
}

/// A sale that did not leave is made again when its time has come, by the timer. It used to
/// wait for the book to move or for the next look at the wallet, whichever came first.
#[tokio::test]
async fn the_timer_makes_an_unsent_follow_sell_again_without_a_book_tick() -> Result<()> {
    let mut s = Exit::new().await?;
    let first = s.sells(1, "1000").await?.intent.expect("order");
    s.t.calls.refuse.store(400, SeqCst);
    s.send().await?;
    s.t.calls.refuse.store(0, SeqCst);
    let queue = s.queue()?;
    assert_eq!((queue.len(), queue[0].waiting), (1, ExitWait::Unsent));
    let from = queue[0].retry_ms;
    assert!(from > now());
    // The timer is told that moment, and not only the end of the exit's 20 seconds.
    let engine = Arc::clone(&s.t.net.engine);
    assert_eq!(engine.next_wait_deadline(), Some(from));
    assert_eq!(engine.exit_markets(), ["77"]);

    // Before it nothing is made, however often the timer looks.
    s.ready("50").await?;
    s.t.net.retry_exits().await;
    assert!(s.t.take()?.is_none());
    assert_eq!(s.queue()?[0].retry_ms, from);

    until(from).await;
    s.ready("50").await?;
    s.t.net.retry_exits().await;
    assert!(s.queue()?.is_empty());
    s.send().await?;
    s.check().await?;
    assert_eq!((s.sent(), s.holds()?), (1, ZERO));
    let (reason, second) = s.decision(1)?;
    assert_eq!(reason, "SELL");
    assert_ne!(second.context("no second order")?, first);
    // With nothing left in the queue the timer has nothing to look at.
    assert!(engine.exit_markets().is_empty());
    s.t.net.retry_exits().await;
    assert!(s.t.take()?.is_none());
    s.untroubled()
}

/// A look at the waiting sales that fails is not repeated at once. Each failure sends the
/// timer round again, and without a pause it would keep itself and the ledger's fast lane
/// busy for as long as the fault lasts.
#[tokio::test]
async fn the_timer_waits_before_it_looks_again_at_exits_it_could_not_read() -> Result<()> {
    let mut s = Exit::new().await?;
    s.sells(1, "1000").await?.intent.expect("order");
    s.t.calls.refuse.store(400, SeqCst);
    s.send().await?;
    s.t.calls.refuse.store(0, SeqCst);
    let from = s.queue()?[0].retry_ms;
    // The queue cannot be read for now.
    let read = "SELECT value FROM kv WHERE key='pending_exits'";
    let stored: String = s.c.query_row(read, [], |r| r.get(0))?;
    s.c.execute("UPDATE kv SET value='[' WHERE key='pending_exits'", [])?;
    let began = std::time::Instant::now();
    s.t.net.retry_exits().await;
    let took = began.elapsed();
    assert!(took >= Duration::from_secs(1), "{took:?}");
    assert!(s.t.take()?.is_none());
    // Once it can, the sale is made as it would have been.
    s.c.execute("UPDATE kv SET value=? WHERE key='pending_exits'", [&stored])?;
    until(from).await;
    s.ready("50").await?;
    s.t.net.retry_exits().await;
    assert!(s.queue()?.is_empty());
    s.send().await?;
    s.check().await?;
    assert_eq!((s.sent(), s.holds()?), (1, ZERO));
    s.untroubled()
}

/// Adding to a position is turned off, or its number is used up, while an add is on its way.
#[tokio::test]
async fn an_add_does_not_leave_once_adding_is_over() -> Result<()> {
    use crate::risk::{Risk, WalletRule};
    type Change = fn(&mut Risk, &mut WalletRule);
    let cases: [(Option<&str>, Change); 5] = [
        (Some("禁止同向加仓"), |r, _| {
            (r.net_continuous_add, r.max_adds) = (false, 0);
        }),
        (Some("禁止同向加仓"), |_, w| w.max_adds = Some(0)),
        // The one on its way is the first.
        (None, |r, _| r.max_adds = 1),
        (None, |_, w| w.max_adds = Some(1)),
        (None, |_, _| {}),
    ];
    for (n, (now_is, change)) in cases.into_iter().enumerate() {
        let mut s = Exit::with(|r| {
            r.sizing_mode = crate::risk::SizingMode::TargetNetPosition;
            r.ratio = amount("0.01");
            (r.instant_follow, r.auto_sync_in_flight) = (true, false);
        })
        .await?;
        s.venue_sizes().await?;
        db::put(&s.c, "funds_ready", &true)?;
        let book = Book {
            time: now(),
            asks: vec![(amount("0.5"), amount("50"))],
            bids: vec![(amount("0.48"), amount("50"))],
        };
        let d = s.buys("600", Some(&book)).await?;
        let j = s.t.take()?.with_context(|| format!("{d:?}"))?;
        assert!(j.intent.is_add);
        let mut risk = Risk::load(&s.c, &s.t.net.cfg)?;
        let mut rule = WalletRule::default();
        change(&mut risk, &mut rule);
        db::put(&s.c, "risk", &risk)?;
        crate::risk::set_wallet_rule(&s.c, &s.leader, Some(rule), now())?;
        s.t.x.dispatch(&s.t.net, &j).await?;
        assert_eq!(s.sent(), usize::from(now_is.is_none()), "{n}");
        if let Some(now_is) = now_is {
            let text = told(&s.c, RESULT)?.pop().unwrap();
            let why = format!(
                "未买上，发出前复核没有通过：同向加仓次数已满（已加仓 0 次，现在{now_is}）\n没有花钱，也没有暂停开仓"
            );
            assert!(text.ends_with(&why), "{n}: {text}");
        }
        s.untroubled()?;
    }
    Ok(())
}

/// A buy that was cut down to what the book has is held against the budget it was cut from.
/// For an add that budget ends at the wallet's own limit for adds, as it did in the decision,
/// and not only at the general one.
#[tokio::test]
async fn a_shrunk_add_is_held_against_the_wallets_own_add_limit() -> Result<()> {
    use crate::risk::{Risk, WalletRule};
    // The book has 2.5 U at the price, and at least 80% of the budget has to be bought.
    // Of 3 U that is enough, of 3.5 U it is not.
    for (general, own, goes) in [("0", "3", true), ("4", "3", true), ("0", "3.5", false)] {
        let what = format!("general {general}, own {own}");
        let mut s = Exit::with(|r| {
            (r.instant_follow, r.max_adds) = (true, 2);
            (r.dynamic_shrink, r.min_fill_ratio) = (true, amount("0.8"));
        })
        .await?;
        s.venue_sizes().await?;
        db::put(&s.c, "funds_ready", &true)?;
        let mut risk = Risk::load(&s.c, &s.t.net.cfg)?;
        risk.add_max_order = amount(general);
        db::put(&s.c, "risk", &risk)?;
        let rule = WalletRule {
            add_max_order: Some(amount(own)),
            ..Default::default()
        };
        crate::risk::set_wallet_rule(&s.c, &s.leader, Some(rule), now())?;
        let book = Book {
            time: now(),
            asks: vec![(amount("0.5"), amount("5"))],
            bids: vec![(amount("0.48"), amount("50"))],
        };
        let d = s.buys("600", Some(&book)).await?;
        let j = s.t.take()?;
        assert_eq!(j.is_some(), goes, "{what}: {d:?}");
        let Some(j) = j else {
            continue;
        };
        assert!(j.intent.is_add && j.intent.shrunk, "{what}");
        assert_eq!(j.submission.plan.maker, amount("2.5"), "{what}");
    }
    Ok(())
}

/// The limits are for buying. However tight they are by now, a sale goes out.
#[tokio::test]
async fn no_limit_keeps_a_follow_sell_from_leaving() -> Result<()> {
    let mut s = Exit::new().await?;
    s.sells(1, "1000").await?.intent.expect("order");
    let least = Amount(1);
    let mut risk = crate::risk::Risk::load(&s.c, &s.t.net.cfg)?;
    (risk.max_order, risk.max_market, risk.loss) = (least, least, least);
    risk.max_balance_pct = least;
    (risk.max_price, risk.max_markets) = (Some(least), 0);
    db::put(&s.c, "risk", &risk)?;
    let rule = crate::risk::WalletRule {
        max_order: Some(least),
        max_market: Some(least),
        max_open_cost: Some(least),
        max_price: Some(least),
        max_balance_pct: Some(least),
        daily_loss: Some(least),
        add_max_order: Some(least),
        max_adds: Some(0),
        ..Default::default()
    };
    let rules = std::collections::BTreeMap::from([(s.leader.clone(), rule)]);
    db::put(&s.c, "wallet_rules", &rules)?;
    s.send().await?;
    s.check().await?;
    assert_eq!((s.sent(), s.holds()?), (1, ZERO));
    s.untroubled()
}

/// The trader buys back after their sale, while our order for it has not left yet. Shares
/// they hold again are not sold: the order is voided, and what is still due goes at once.
#[test]
fn a_follow_sell_does_not_leave_with_shares_the_trader_has_bought_back() -> Result<()> {
    /// How much they sell of their 1000 shares, how much they buy back, and what we sell of
    /// every 1000 of ours in the end.
    async fn case((sold, back, ours): (&str, &str, u128)) -> Result<()> {
        let mut s = Exit::new().await?;
        let d = s.sells(1, sold).await?;
        assert_eq!(d.reason, "SELL");
        let first = d.intent.expect("order");
        let asked = Intent::by_hash(&s.c, &first)?.unwrap().expected.qty;
        s.buys_back(back).await?;
        s.send().await?;
        let order = Intent::by_hash(&s.c, &first)?.unwrap();
        let due = Amount(s.held.0 * ours / 1000);
        let (reason, now_for) = s.decision(1)?;
        if due == asked {
            assert_eq!((s.sent(), reason.as_str()), (1, "SELL"));
            assert_eq!(now_for.as_ref(), Some(&first));
        } else {
            assert_eq!((order.status, order.filled.qty), (Status::Cancelled, ZERO));
            assert!(!orders::intent_submitted_to_venue(&order));
            assert_eq!(s.sent(), 0);
        }
        if due == ZERO {
            // It is over. The person was told of the sale, so they are told that it is off.
            assert_eq!((reason.as_str(), now_for), ("目标已买回", None));
            assert!(s.queue()?.is_empty());
            let text = told(&s.c, RESULT)?.pop().unwrap();
            assert!(text.contains(" · 卖涨 · 不用卖了，目标又买回到 "), "{text}");
        } else {
            if due != asked {
                // The next order is there already, for what is due now.
                assert_eq!(reason, "SELL");
                let next = Intent::by_hash(&s.c, &now_for.unwrap())?.unwrap();
                assert!(next.hash != first && next.status == Status::Pending);
                assert_eq!(next.requested, due);
                s.send().await?;
            }
            s.check().await?;
        }
        assert_eq!(s.sent(), usize::from(due > ZERO));
        assert_eq!(s.holds()?, s.held.minus(due)?);
        s.untroubled()?;
        // Nothing is left that could sell once more.
        s.ready("50").await?;
        assert_eq!(s.retry().await?, 0);
        assert!(s.t.take()?.is_none());
        Ok(())
    }
    let cases = [
        // All of it, and more.
        ("500", "500", 0),
        ("1000", "1300", 0),
        // A part of it.
        ("1000", "500", 500),
        ("500", "250", 250),
        // Too little to keep a rest open for, as a fee refund is, or nothing.
        ("1000", "5", 1000),
        ("1000", "0", 1000),
    ];
    side_by_side(&cases, |what| format!("{what:?}"), case)
}

/// The same with the trader's net position followed. Their purchase came while our order was
/// open, so it is noted to be made up for. With that order off, only what they have bought
/// beyond their old holding is.
#[tokio::test]
async fn a_follow_sell_that_is_off_is_not_bought_back_either() -> Result<()> {
    for (back, bought) in [("500", "0"), ("700", "2")] {
        let mut s = Exit::with(|r| {
            r.sizing_mode = crate::risk::SizingMode::TargetNetPosition;
            r.ratio = amount("0.01");
            r.instant_follow = true;
            r.catchup_enabled = true;
        })
        .await?;
        // What the first buy fell short of its plan is too little to buy, as on the venue.
        s.venue_sizes().await?;
        let first = s.sells(1, "500").await?.intent.expect("order");
        s.buys_back(back).await?;
        let st = crate::net_pos::NetTrackState::load(&s.c, "77", &s.leader, Direction::U)?;
        let gaps = st.context("no state")?.pending_gaps;
        assert!(
            gaps.iter().any(|g| g.source_fill_id == "back:77"),
            "{gaps:?}"
        );
        s.send().await?;
        let order = Intent::by_hash(&s.c, &first)?.unwrap();
        assert_eq!((order.status, s.sent()), (Status::Cancelled, 0));
        s.ready("50").await?;
        db::put(&s.c, "funds_ready", &true)?;
        let made = s.retry().await?;
        assert_eq!(made, usize::from(bought != "0"), "{back}");
        if let Some(j) = s.t.take()? {
            // Now it comes with the rest.
            let more = j.intent.expected.qty.minus(amount(bought))?;
            assert!(j.submission.plan.buy && more < amount("0.05"), "{more}");
        }
        assert_eq!((s.sent(), s.holds()?), (0, s.held));
        s.untroubled()?;
    }
    Ok(())
}

/// Following the sales of a wallet is turned off while an order for one is on its way.
#[tokio::test]
async fn a_follow_sell_does_not_leave_once_sales_are_no_longer_followed() -> Result<()> {
    let mut s = Exit::new().await?;
    let first = s.sells(1, "1000").await?.intent.expect("order");
    let rule = crate::risk::WalletRule {
        follow_sell: Some(false),
        ..Default::default()
    };
    crate::risk::set_wallet_rule(&s.c, &s.leader, Some(rule), now())?;
    s.send().await?;
    let order = Intent::by_hash(&s.c, &first)?.unwrap();
    assert_eq!((order.status, s.sent()), (Status::Cancelled, 0));
    assert_eq!(s.decision(1)?, ("该钱包已关闭跟卖".to_owned(), None));
    assert_eq!(s.holds()?, s.held);
    assert!(s.queue()?.is_empty());
    s.untroubled()
}

/// The trader sells while our buy after them is on its way. The ledger only has the sale
/// after its block's header and the merge window, and the buy must not go out meanwhile: it
/// would hold shares they no longer do, and opening would pause over it.
#[tokio::test]
async fn a_buy_does_not_leave_once_a_sale_of_the_trader_has_come() -> Result<()> {
    let place = |n: u64| (45, 3 + n);
    for (what, goes) in [
        ("sale", false),
        ("sale before the order was made", false),
        ("sale in the ledger", false),
        ("sale of another wallet", true),
        ("sale of the other side", true),
        ("sale in another round", true),
        ("sale that a slower node repeats", true),
        ("sale whose block was dropped", true),
        ("nothing", true),
    ] {
        let t = TestRun::init(false).await?;
        let mut c = db::open(&t.path)?;
        let (engine, leader) = (
            t.net.engine.clone(),
            t.net.watch.accounts[0].address.clone(),
        );
        let comes = |place, at| {
            engine.notify_target_sell_seen("77", &leader, Direction::U, place, at);
        };
        match what {
            "sale before the order was made" => comes(place(1), now() - 40),
            "sale whose block was dropped" => comes(place(1), now() - 11_000),
            "sale that a slower node repeats" => {
                // It is in the ledger, and they have bought since.
                comes((44, 9), now() - 700);
                let mut sale = leader_sale(&leader, now() - 600);
                (sale.block, sale.index) = (44, 9);
                let m = market()?;
                let ob = Observation {
                    fill: &sale,
                    market: &m,
                    book: None,
                    observed: now() - 600,
                    now: now() - 600,
                    history: false,
                };
                db::write(&mut c, |c| engine.ingest(c, ob, &sale))?;
                // The ledger does not know what they held before that sale.
                db::put(&c, "lock:77", &false)?;
                c.execute("DELETE FROM kv WHERE key LIKE 'target:%'", [])?;
            }
            _ => {}
        }
        let h = t
            .plan(amount("50"))?
            .with_context(|| format!("no order: {what}"))?;
        let j = t.take()?.unwrap();
        let other = &t.net.watch.accounts[1].address;
        match what {
            "sale" => comes(place(1), now()),
            "sale that a slower node repeats" => comes((44, 9), now()),
            "sale of another wallet" => {
                engine.notify_target_sell_seen("77", other, Direction::U, place(1), now());
            }
            "sale of the other side" => {
                engine.notify_target_sell_seen("77", &leader, Direction::D, place(1), now());
            }
            "sale in another round" => {
                engine.notify_target_sell_seen("78", &leader, Direction::U, place(1), now());
            }
            "sale in the ledger" => {
                let sale = leader_sale(&leader, now());
                let m = t.net.cache.read().await.markets["77"].clone();
                let ob = Observation {
                    fill: &sale,
                    market: &m,
                    book: None,
                    observed: now(),
                    now: now(),
                    history: false,
                };
                db::write(&mut c, |c| engine.ingest(c, ob, &sale))?;
            }
            _ => {}
        }
        t.x.dispatch(&t.net, &j).await?;
        assert_eq!(t.calls.submits.load(SeqCst), usize::from(goes), "{what}");
        if goes {
            continue;
        }
        let i = Intent::by_hash(&c, &h)?.unwrap();
        assert_eq!((i.status, i.filled.qty), (Status::Cancelled, ZERO));
        assert!(!orders::intent_submitted_to_venue(&i));
        // Nothing has failed, so it does not count towards the pause either.
        let text = told(&c, RESULT)?;
        let end = " · 买涨 · 未买上，对方已经开始卖出，本单没有发送\n没有花钱，也没有暂停开仓";
        assert!(
            text.len() == 1 && text[0].ends_with(end),
            "{what}: {text:?}"
        );
        assert!(
            !db::flag(&c, "pause")? && told(&c, PAUSED)?.is_empty(),
            "{what}"
        );
    }
    Ok(())
}

/// The pause before the next order doubles, and a rate limit holds the exit for as long as
/// the venue asks for. After 20 seconds the exit is over, and only then a person is told.
#[tokio::test]
async fn a_lasting_fault_makes_a_handful_of_orders_and_then_a_report() -> Result<()> {
    let mut s = Exit::new().await?;
    assert_eq!(s.sells(1, "1000").await?.reason, "SELL");
    let limit = crate::engine::QUEUED_EXIT_TTL_MS.max(s.t.net.cfg.expiry);
    let (cfg, engine) = (s.t.net.cfg.clone(), s.t.net.engine.clone());
    let m = s.t.net.cache.read().await.markets["77"].clone();
    let mut made = vec![0];
    // The wallet link drops between every decision and its request.
    let fails = |c: &mut Connection, time: i64| -> Result<()> {
        db::put(c, "wallet_ready", &false)?;
        assert!(db::write(c, |tx| claim(tx, &cfg, time))?.is_none());
        db::put(c, "wallet_ready", &true)
    };
    // The pauses run from the first failure and the exit ends by the time of the sale, a
    // moment earlier. The steps count from the failure, or a busy machine moves the first.
    let first = now();
    fails(&mut s.c, first)?;
    let at = s.queue()?[0].queued_ms;
    for ms in (50..=limit - (first - at)).step_by(50) {
        let time = first + ms;
        wallet_check(&s.c, s.held, time)?;
        engine.mark_exits_dirty();
        let b = bids("50", time);
        if !db::write(&mut s.c, |c| engine.on_book_update(c, &m, &b, time))?.is_empty() {
            made.push(ms);
            fails(&mut s.c, time)?;
        }
        s.untroubled()?;
    }
    assert!((5..=8).contains(&made.len()), "{made:?}");
    for w in made.windows(3) {
        assert!(w[2] - w[1] > w[1] - w[0], "{made:?}");
    }
    let over = db::write(&mut s.c, |c| {
        engine.expire_pending_exits(c, at + limit + 1_000)
    })?;
    assert_eq!(over, 1);
    assert_eq!((s.sent(), s.holds()?), (0, s.held));
    assert!(db::flag(&s.c, "pause")? && s.queue()?.is_empty());
    assert_eq!(s.gap()?.expect("gap").gap_qty, s.held);
    assert_eq!(s.decision(1)?, ("卖出信号过期".to_owned(), None));
    let alert: String = s.c.query_row(
        "SELECT body FROM alerts WHERE kind='暂停新开仓' ORDER BY rowid DESC LIMIT 1",
        [],
        |r| r.get(0),
    )?;
    assert!(alert.contains("排队 20 秒到期：订单没有发出去"), "{alert}");

    // A venue that asks for more time than the exit has gets no further order.
    let mut s = Exit::new().await?;
    s.sells(1, "1000").await?;
    s.t.x.api.back_off_until(now() + 60_000);
    s.send().await?;
    assert!(s.queue()?[0].retry_ms >= s.t.x.api.wait_until());
    // The same when the login is what the venue puts off.
    let mut s = Exit::new().await?;
    s.sells(1, "1000").await?;
    s.t.calls.refuse.store(401, SeqCst);
    s.send().await?;
    until(s.queue()?[0].retry_ms).await;
    s.ready("50").await?;
    assert_eq!(s.retry().await?, 1);
    s.t.x.api.back_off_until(now() + 60_000);
    s.send().await?;
    let queue = s.queue()?;
    assert_eq!(queue[0].attempts, 2);
    assert!(queue[0].retry_ms >= s.t.x.api.wait_until());
    Ok(())
}

/// An order that may have reached the venue is never followed by a second one for the same
/// sale: not while its result is unknown, and not when it ends without a fill.
#[tokio::test]
async fn a_follow_sell_that_was_sent_is_never_made_again() -> Result<()> {
    for ends in ["unknown", "expired", "killed"] {
        let mut s = Exit::new().await?;
        s.t.calls.lost.store(ends != "killed", SeqCst);
        let hash = s.sells(1, "1000").await?.intent.expect("order");
        s.send().await?;
        assert_eq!(s.sent(), 1);
        let status =
            |s: &Exit| Ok::<_, anyhow::Error>(Intent::by_hash(&s.c, &hash)?.unwrap().status);
        assert!(s.queue()?.is_empty());
        match ends {
            "unknown" => assert_eq!(status(&s)?, Status::Unknown),
            // The venue never recorded it, and the chain shows no fill until its end.
            "expired" => {
                s.t.calls.missing.store(true, SeqCst);
                *s.t.calls.status.lock().unwrap() = "NONE".to_owned();
                s.t.pass_expiration(&s.c)?;
                s.check().await?;
                assert_eq!(status(&s)?, Status::Cancelled);
            }
            // The venue took it and found no bids for it. That counts once it is stable.
            _ => {
                *s.t.calls.status.lock().unwrap() = "CANCELLED".to_owned();
                s.check().await?;
                let key = format!("terminal:{hash}");
                let (state, qty, _) = db::get::<(String, Amount, i64)>(&s.c, &key)?.unwrap();
                db::put(&s.c, &key, &(state, qty, now() - 10_000))?;
                s.check().await?;
                assert_eq!(status(&s)?, Status::Cancelled);
            }
        }
        for _ in 0..3 {
            s.ready("50").await?;
            assert_eq!(s.retry().await?, 0, "{ends}");
        }
        assert!(s.queue()?.is_empty() && s.t.take()?.is_none_or(|j| !j.send));
        assert_eq!((s.sent(), s.holds()?), (1, s.held), "{ends}");
        // As before, a person has to look.
        assert!(db::flag(&s.c, "pause")?, "{ends}");
        assert_eq!(s.gap()?.is_some(), ends != "unknown", "{ends}");
    }
    Ok(())
}

/// A stop that a person has to look at, a lost right to trade, a restart, or the end of the
/// exit's time between the decision and the request: the exit is not made again, and is
/// reported at once.
#[tokio::test]
async fn a_follow_sell_stopped_before_it_was_sent_is_reported_at_once() -> Result<()> {
    for stop in [
        "emergency",
        "reorg",
        "lock:77",
        "reconcile_only",
        "lease",
        "restart",
        "time",
    ] {
        let mut s = Exit::new().await?;
        let hash = s.sells(1, "1000").await?.intent.expect("order");
        let k = format!("job:{hash}");
        let mut sub = db::get::<Submission>(&s.c, &k)?.context("no order")?;
        match stop {
            // Another program holds the right to trade by now.
            "lease" => sub.lease_id = Some("lost".to_owned()),
            // What the start does with an order it finds unsent.
            "restart" => sub.expires = 0,
            "time" => {
                let over = crate::engine::QUEUED_EXIT_TTL_MS + 1;
                sub.exit.as_mut().context("no exit")?.queued_ms -= over;
                s.t.calls.refuse.store(400, SeqCst);
            }
            _ => db::put(&s.c, stop, &true)?,
        }
        db::put(&s.c, &k, &sub)?;
        s.send().await?;
        let status = Intent::by_hash(&s.c, &hash)?.unwrap().status;
        assert_eq!(status, Status::Cancelled, "{stop}");
        assert!(s.queue()?.is_empty(), "{stop}");
        assert!(db::flag(&s.c, "pause")?, "{stop}");
        assert_eq!(s.gap()?.expect("gap").gap_qty, s.held, "{stop}");
        assert_eq!((s.sent(), s.holds()?), (0, s.held), "{stop}");
        assert_eq!(s.decision(1)?.1.as_ref(), Some(&hash), "{stop}");
    }
    Ok(())
}

/// The order takes what the book has. The rest goes when there are bids again.
#[tokio::test]
async fn the_rest_of_a_follow_sell_goes_when_there_are_bids_again() -> Result<()> {
    let mut s = Exit::new().await?;
    s.ready("4").await?;
    let first = s.sells(1, "1000").await?.intent.expect("order");
    s.send().await?;
    s.check().await?;
    let part = Intent::by_hash(&s.c, &first)?.unwrap();
    assert_eq!(
        (part.status, part.filled.qty),
        (Status::Filled, amount("4"))
    );
    s.untroubled()?;
    assert_eq!(s.holds()?, s.held.minus(amount("4"))?);
    // The book on file still shows the bids that order took. Only a newer one counts.
    let queue = s.queue()?;
    assert!(queue.len() == 1 && queue[0].rest && queue[0].waiting == ExitWait::Book);
    assert_eq!(s.retry().await?, 0);
    until(queue[0].book_from).await;
    s.ready("50").await?;
    assert_eq!(s.retry().await?, 1);
    s.send().await?;
    s.check().await?;
    assert_eq!((s.sent(), s.holds()?), (2, ZERO));
    s.untroubled()?;
    assert!(s.queue()?.is_empty());
    // The decision names the first order; the second belongs to the same sale.
    assert_eq!(s.decision(1)?, ("SELL".to_owned(), Some(first)));
    let of_sale: i64 = s.c.query_row(
        "SELECT count(*) FROM intents WHERE source='sale:77:1' AND status='FILLED'",
        [],
        |r| r.get(0),
    )?;
    assert_eq!(of_sale, 2);

    // Without bids for 20 seconds the rest is reported. Opening pauses, unless all but a
    // trifle was sold.
    for (bids, pauses) in [("4", true), ("8.9", true), ("9", false), ("9.95", false)] {
        let mut s = Exit::new().await?;
        s.venue_sizes().await?;
        s.ready(bids).await?;
        s.sells(1, "1000").await?;
        s.send().await?;
        s.check().await?;
        s.untroubled()?;
        let queue = s.queue()?;
        assert!(queue.len() == 1 && queue[0].rest, "{bids}: {queue:?}");
        let over = queue[0].deadline(&s.t.net.cfg) + 1;
        let engine = s.t.net.engine.clone();
        let gone = db::write(&mut s.c, |c| engine.expire_pending_exits(c, over))?;
        assert_eq!(gone, 1);
        let rest = s.held.minus(amount(bids))?;
        assert_eq!((s.holds()?, rest < ONE), (rest, !pauses), "{bids}");
        assert_eq!(db::flag(&s.c, "pause")?, pauses, "{bids}");
        assert_eq!(s.gap()?.expect("gap").gap_qty, rest);
    }
    Ok(())
}

/// Less than one share that could not be sold is worth less than the smallest buy: it is
/// told, and opening goes on. With more, opening pauses. That holds for every way an order
/// can end, except that one the venue calls invalid pauses in any case.
#[tokio::test]
async fn a_follow_sell_that_leaves_next_to_nothing_does_not_stop_opening() -> Result<()> {
    /// The account sells `first` of its 1000 shares and we our part. Then it sells the
    /// others, and our order for them ends as `how` says.
    async fn case(how: &str, first: &str, pauses: bool) -> Result<()> {
        let case = format!("{how} {first}");
        let mut s = Exit::new().await?;
        s.venue_sizes().await?;
        s.sells(1, first).await?.intent.expect("first order");
        s.send().await?;
        s.check().await?;
        s.untroubled()?;
        let held = s.holds()?;
        s.ready("50").await?;
        let others = amount("1000").minus(amount(first))?.to_string();
        let hash = s.sells(2, &others).await?.intent.expect("second order");
        let ends = |s: &Exit, change: &dyn Fn(&mut Submission)| -> Result<()> {
            let k = format!("job:{hash}");
            let mut sub = db::get::<Submission>(&s.c, &k)?.context("no order")?;
            change(&mut sub);
            db::put(&s.c, &k, &sub)
        };
        // The queue takes nothing back whose time is over.
        let over = |sub: &mut Submission| {
            sub.exit.as_mut().expect("exit").queued_ms -= crate::engine::QUEUED_EXIT_TTL_MS + 1;
        };
        let sold = match how {
            // What a start does with an order that it finds unsent.
            "unsent" => {
                ends(&s, &|sub| sub.expires = 0)?;
                assert!(s.t.take()?.is_none(), "{case}");
                ZERO
            }
            // The book is gone when the order is about to be signed.
            "unsigned" => {
                ends(&s, &over)?;
                let j = s.t.take()?.context("no order")?;
                s.t.net.cache.write().await.books.clear();
                s.t.x.dispatch(&s.t.net, &j).await?;
                ZERO
            }
            "refused" => {
                ends(&s, &over)?;
                s.t.calls.refuse.store(400, SeqCst);
                s.send().await?;
                ZERO
            }
            // The venue has no record of it, and its signature has run out.
            "unknown to the venue" => {
                s.send().await?;
                s.t.calls.missing.store(true, SeqCst);
                *s.t.calls.status.lock().unwrap() = "NONE".to_owned();
                s.t.calls.clock.store(PAST, SeqCst);
                s.check().await?;
                ZERO
            }
            // The venue took it. Its end counts once it is stable.
            _ => {
                s.send().await?;
                let cut = (how == "cut").then(|| amount("4"));
                *s.t.calls.cut.lock().unwrap() = cut;
                let status = if how == "invalid" {
                    "INVALIDATED"
                } else {
                    "CANCELLED"
                };
                *s.t.calls.status.lock().unwrap() = status.to_owned();
                s.check().await?;
                let key = format!("terminal:{hash}");
                let (state, qty, _) = db::get::<(String, Amount, i64)>(&s.c, &key)?.unwrap();
                db::put(&s.c, &key, &(state, qty, now() - 10_000))?;
                s.check().await?;
                cut.unwrap_or(ZERO)
            }
        };
        let status = Intent::by_hash(&s.c, &hash)?.unwrap().status;
        let ended = match how {
            "cut" => Status::PartialCancelled,
            "invalid" => Status::Failed,
            _ => Status::Cancelled,
        };
        assert_eq!(status, ended, "{case}");
        let rest = held.minus(sold)?;
        assert!(s.queue()?.is_empty(), "{case}");
        assert_eq!(s.holds()?, rest, "{case}");
        assert_eq!(rest < ONE, !pauses || how == "invalid", "{case}: {rest}");
        assert_eq!(s.gap()?.expect("gap").gap_qty, rest, "{case}");
        assert_eq!(db::flag(&s.c, "pause")?, pauses, "{case}");
        let told = |kind: &str| -> Result<Vec<String>> {
            Ok(s.c
                .prepare("SELECT body FROM alerts WHERE kind=?")?
                .query_map([kind], |r| r.get(0))?
                .collect::<rusqlite::Result<_>>()?)
        };
        let soft = told("未卖出")?;
        assert_eq!(told("暂停新开仓")?.is_empty(), !pauses, "{case}");
        assert_eq!(soft.len(), usize::from(!pauses), "{case}: {soft:?}");
        for text in soft {
            let left = format!("还有 {} 份没卖出，", short(rest));
            assert!(
                text.contains(&left) && text.ends_with(crate::engine::LEFT_ALONE),
                "{case}: {text}"
            );
        }
        Ok(())
    }
    for how in [
        "unsent",
        "unsigned",
        "refused",
        "unknown to the venue",
        "cancelled",
    ] {
        case(how, "950", false).await?;
        case(how, "850", true).await?;
    }
    // 4 shares are sold of about 4.5, and of about 5.5.
    case("cut", "550", false).await?;
    case("cut", "450", true).await?;
    case("invalid", "950", true).await
}

/// The trader sells again while our order for the first part is open. When that order
/// never left, one order sells for both. When it filled, the second sells the rest.
#[tokio::test]
async fn a_sale_behind_an_open_order_takes_over_what_that_order_left() -> Result<()> {
    for refused in [true, false] {
        let mut s = Exit::new().await?;
        s.sells(1, "400").await?.intent.expect("order");
        assert_eq!(s.sells(2, "600").await?.reason, "等待退出排队");
        assert_eq!(s.queue()?[0].waiting, ExitWait::Order);
        if refused {
            s.t.calls.refuse.store(400, SeqCst);
            s.send().await?;
            s.t.calls.refuse.store(0, SeqCst);
            let queue = s.queue()?;
            assert_eq!((queue.len(), queue[0].attempts), (1, 1));
            assert_eq!(queue[0].fill.id, "sale:77:2");
            assert_eq!(queue[0].target_before, amount("1000"));
            assert_eq!(s.decision(1)?, ("已并入后一笔跟卖".to_owned(), None));
            until(queue[0].retry_ms).await;
        } else {
            s.send().await?;
            // One order at a time in a market.
            assert_eq!(s.retry().await?, 0);
            assert_eq!(s.queue()?[0].waiting, ExitWait::Order);
            s.check().await?;
            assert_eq!(s.decision(1)?.0, "SELL");
            // Not at the bids that order took.
            assert_eq!(s.retry().await?, 0);
            until(s.queue()?[0].book_from).await;
        }
        s.untroubled()?;
        s.ready("50").await?;
        assert_eq!(s.retry().await?, 1);
        s.send().await?;
        s.check().await?;
        assert_eq!(s.holds()?, ZERO);
        assert_eq!(s.sent(), if refused { 1 } else { 2 });
        assert_eq!(s.decision(2)?.0, "SELL");
        s.untroubled()?;
    }
    Ok(())
}

/// Bids that an order of ours took may still show in the book on file. Only the exits that
/// would sell to the same bids have to wait for a newer one.
#[tokio::test]
async fn our_own_order_only_ages_the_book_for_the_side_whose_bids_it_took() -> Result<()> {
    let mut s = Exit::new().await?;
    s.t.net.cache.write().await.books.clear();
    s.sells(1, "1000").await?;
    let up = s.queue()?.remove(0);
    let mut down = up.clone();
    down.fill.dir = Direction::D;
    let hash: String =
        s.c.query_row("SELECT hash FROM intents", [], |r| r.get(0))?;
    let mut ours = Intent::by_hash(&s.c, &hash)?.unwrap();
    for (side, dir, from) in [
        (Side::Sell, Direction::U, (9, 0)),
        (Side::Buy, Direction::D, (9, 0)),
        (Side::Sell, Direction::D, (0, 9)),
        (Side::Buy, Direction::U, (0, 9)),
    ] {
        let mut elsewhere = up.clone();
        elsewhere.market_id = "78".to_owned();
        let exits = [&up, &down, &elsewhere];
        db::put(&s.c, crate::engine::PENDING_EXITS_KEY, &exits)?;
        (ours.side, ours.dir) = (side, dir);
        crate::engine::bids_taken(&s.c, &ours, 9)?;
        // An earlier match changes nothing any more.
        crate::engine::bids_taken(&s.c, &ours, 5)?;
        let queue = s.queue()?;
        assert_eq!((queue[0].book_from, queue[1].book_from), from);
        assert_eq!(queue[2].book_from, 0);
    }
    Ok(())
}

/// The book is gone for good. Nothing touches the exit then but the timer.
#[tokio::test]
async fn the_timer_reports_an_exit_that_no_book_comes_for() -> Result<()> {
    let mut s = Exit::new().await?;
    s.t.net.cache.write().await.books.clear();
    s.sells(1, "1000").await?;
    let mut queue = s.queue()?;
    assert_eq!(queue[0].waiting, ExitWait::Book);
    // Half a second of its time is left.
    queue[0].queued_ms = now() - crate::engine::QUEUED_EXIT_TTL_MS + 500;
    db::put(&s.c, crate::engine::PENDING_EXITS_KEY, &queue)?;
    let start = now();
    let reported = async {
        while !db::flag(&s.c, "pause")? {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        Ok::<_, anyhow::Error>(now() - start)
    };
    // As after a start: the timer reads the queue first.
    s.t.net.engine.mark_exits_dirty();
    let took = tokio::select! {
        done = reported => done?,
        ended = s.t.net.wait_expiry_loop() => anyhow::bail!("timer ended: {ended:?}"),
        () = tokio::time::sleep(Duration::from_secs(10)) => anyhow::bail!("not reported"),
    };
    assert!((450..3_000).contains(&took), "{took}");
    assert!(s.queue()?.is_empty());
    assert_eq!(s.gap()?.expect("gap").gap_qty, s.held);
    assert_eq!(s.decision(1)?.0, "卖出信号过期");
    Ok(())
}

/// The loops as they run: the order loop, the timer, and a book that ticks. The venue
/// refuses everything for a second and the book is gone for a part of it.
#[tokio::test]
async fn a_short_outage_only_delays_a_follow_sell() -> Result<()> {
    let mut s = Exit::new().await?;
    s.t.calls.refuse.store(400, SeqCst);
    s.sells(1, "1000").await?;
    let (net, x, calls) = (&s.t.net, &s.t.x, &s.t.calls);
    let start = now();
    let world = async {
        loop {
            tokio::time::sleep(Duration::from_millis(20)).await;
            let ran = now() - start;
            calls
                .refuse
                .store(if ran < 1_000 { 400 } else { 0 }, SeqCst);
            // The wallet check goes on as well: it knows the shares until they are sold.
            net.db
                .atomic(|c| {
                    let p = Portfolio::load(c, &Config::load("config.json")?, now())?;
                    let shares = p.market_dir_totals("77").0;
                    wallet_check(c, shares, now())
                })
                .await?;
            if (200..700).contains(&ran) {
                net.cache.write().await.books.clear();
            } else {
                net.snapshot_book("77", bids("50", now())).await?;
            }
            if !db::pending(&s.c, None)? && s.holds()? == ZERO {
                return Ok::<_, anyhow::Error>(ran);
            }
        }
    };
    let took = tokio::select! {
        done = world => done?,
        ended = x.orders(net) => anyhow::bail!("order loop ended: {ended:?}"),
        ended = net.wait_expiry_loop() => anyhow::bail!("timer ended: {ended:?}"),
        () = tokio::time::sleep(Duration::from_secs(15)) => anyhow::bail!("not sold: {:?}", s.queue()?),
    };
    assert!((1_000..6_000).contains(&took), "{took}");
    assert_eq!(s.sent(), 1);
    assert_eq!(s.decision(1)?.0, "SELL");
    assert!(s.queue()?.is_empty());
    s.untroubled()
}

/// A bet that an account makes on Polymarket is bought here, and its sale sold, by orders
/// that pass every check of the others. The time they have is counted from the bet there,
/// by the limits for such bets.
#[tokio::test]
async fn a_bet_on_polymarket_is_copied_with_real_orders_within_their_own_time() -> Result<()> {
    let t = TestRun::init(false).await?;
    let mut c = db::open(&t.path)?;
    let account = "0x00000000000000000000000000000000000b0b01";
    let leader = crate::poly::id(account);
    let cfg = t.net.cfg.clone();
    let limits = (cfg.expiry, cfg.poly_buy_ms, cfg.poly_sell_ms);
    assert_eq!(limits, (15_000, 10_000, 60_000));
    db::put(&c, "execution_cash", &amount("50"))?;
    let list = |c: &mut Connection, follow: bool| -> Result<()> {
        let items = crate::poly::parse(&format!("{account} 甲"), follow).0;
        db::write(c, |c| {
            let seen = crate::poly::preview(c, &cfg, &items, false, now())?.revision;
            crate::poly::change(c, &cfg, &items, false, follow::By::Web, now(), &seen).map(|_| ())
        })
    };
    list(&mut c, true)?;
    let m = market()?;
    // What the account did in a transaction of its own, `ago` milliseconds before now. It
    // took an offer with it.
    let bet = |side: &str, qty: u32, ago: i64| {
        crate::poly::trade(&json!({
            "proxy_wallet": account, "transaction_hash": keccak(format!("{side} {qty} {ago}")),
            "slug": format!("btc-updown-5m-{}", m.start / 1000), "side": side, "outcome": "Up",
            "size": qty, "price": 0.5, "timestamp": (now() - ago) / 1000,
        }))
        .map(|t| crate::poly::Trade {
            taker: Some(true),
            ..t
        })
    };
    // The wallet as it is now, a book of now, and what the engine makes of the bet.
    let comes = |c: &mut Connection, bet: &crate::poly::Trade, held: Amount| {
        let mut m = m.clone();
        m.valid_until = m.end;
        let b = Book {
            time: now(),
            asks: vec![(amount("0.5"), amount("50"))],
            bids: vec![(amount("0.48"), amount("50"))],
        };
        let mut cache = t.net.cache.try_write()?;
        cache.install(m.clone())?;
        cache.book(&m.id, b.clone());
        db::put(c, "wallet_ready", &true)?;
        wallet_check(c, held, now())?;
        let mut total = crate::poly::Total::default();
        total.add(bet)?;
        db::write(c, |c| {
            let fill = crate::poly::fresh(c, bet, total, &m)?.context("nothing new")?;
            let ob = Observation {
                fill: &fill,
                market: &m,
                book: Some(&b),
                observed: now(),
                now: now(),
                history: false,
            };
            t.net.engine.ingest_poly(c, ob, None)
        })
    };
    let holds = |c: &Connection| -> Result<Amount> {
        let p = Portfolio::load(c, &cfg, now())?;
        Ok(p.find_open_for("77", &leader).map_or(ZERO, |(_, p)| p.qty))
    };

    // Older than such a bet may be, though a trader here would still be followed.
    let d = comes(&mut c, &bet("BUY", 1000, 12_000)?, ZERO)?;
    assert_eq!((d.reason, d.intent), ("Poly 信号过期", None));
    // An offer of the account that somebody took is not copied unless that is turned on.
    let mut offered = bet("BUY", 1000, 4_000)?;
    offered.taker = Some(false);
    let d = comes(&mut c, &offered, ZERO)?;
    assert_eq!((d.reason, d.intent), ("被动买入", None));
    let buy = bet("BUY", 1000, 5_000)?;
    let d = comes(&mut c, &buy, ZERO)?;
    let hash = d.intent.context(d.reason)?;
    let sub = db::get::<Submission>(&c, &format!("job:{hash}"))?.context("no order")?;
    assert_eq!(sub.expires, buy.time + 10_000);
    t.x.dispatch(&t.net, &t.take()?.unwrap()).await?;
    t.x.poll(&t.net, &t.take()?.unwrap()).await?;
    assert_eq!(t.calls.submits.load(SeqCst), 1);
    let held = holds(&c)?;
    assert!(held > amount("9"), "{held}");

    // A sale there half a minute ago is still followed. It is all that the account has of the
    // three bets.
    let sale = bet("SELL", 3000, 30_000)?;
    let d = comes(&mut c, &sale, held)?;
    let hash = d.intent.context(d.reason)?;
    let sub = db::get::<Submission>(&c, &format!("job:{hash}"))?.context("no order")?;
    assert!((now()..=sale.time + 60_000).contains(&sub.expires));
    t.x.dispatch(&t.net, &t.take()?.unwrap()).await?;
    let head = Head {
        height: 53,
        hash: keccak("53"),
        time: now(),
    };
    db::put(&c, "head", &head)?;
    t.x.poll(&t.net, &t.take()?.unwrap()).await?;
    assert_eq!((t.calls.submits.load(SeqCst), holds(&c)?), (2, ZERO));
    assert!(!db::flag(&c, "pause")? && !db::flag(&c, "lock:77")?);
    let results = told(&c, "本人订单核对")?;
    assert_eq!(results.len(), 2, "{results:?}");
    for text in &results {
        let named = text.contains("跟随 甲（Poly）") && !text.contains("poly-");
        assert!(named, "{text}");
    }

    // An order that has not left yet does not, once the account is only watched.
    let t = TestRun::init(false).await?;
    let mut c = db::open(&t.path)?;
    list(&mut c, true)?;
    let mut total = crate::poly::Total::default();
    let buy = bet("BUY", 1000, 1_000)?;
    total.add(&buy)?;
    // Everything else an order needs, from a buy that is not made.
    assert!(t.plan(ZERO)?.is_none());
    let (m, b) = {
        let cache = t.net.cache.try_read()?;
        (cache.markets["77"].clone(), cache.books["77"].clone())
    };
    wallet_check(&c, ZERO, now())?;
    let d = db::write(&mut c, |c| {
        let fill = crate::poly::fresh(c, &buy, total, &m)?.context("nothing new")?;
        let ob = Observation {
            fill: &fill,
            market: &m,
            book: Some(&b),
            observed: now(),
            now: now(),
            history: false,
        };
        t.net.engine.ingest_poly(c, ob, None)
    })?;
    let hash = d.intent.context(d.reason)?;
    list(&mut c, false)?;
    assert!(t.take()?.is_none());
    let i = Intent::by_hash(&c, &hash)?.unwrap();
    assert_eq!(i.status, Status::Cancelled);
    let why = told(&c, RESULT)?;
    assert!(
        why.len() == 1 && why[0].contains("甲（Poly）") && why[0].contains("不在跟单名单里"),
        "{why:?}"
    );
    Ok(())
}

/// What several transactions of one block fill of a bet on Polymarket is bought with one real
/// order. One after the other, the first part would have it on its way, and the rest would
/// have to wait for its result.
#[tokio::test]
async fn the_parts_of_a_bet_on_polymarket_are_bought_with_one_order() -> Result<()> {
    use crate::{
        net_pos::NetTrackState,
        risk::{Risk, SizingMode},
    };
    for together in [true, false] {
        let t = TestRun::init(false).await?;
        let mut c = db::open(&t.path)?;
        let cfg = &t.net.cfg;
        let account = "0x00000000000000000000000000000000000b0b01";
        let leader = crate::poly::id(account);
        let items = crate::poly::parse(&format!("{account} 甲"), true).0;
        let (m, b, _) = t.scene()?;
        // Followed since before the round began.
        let before = m.start - 60_000;
        db::write(&mut c, |c| {
            let seen = crate::poly::preview(c, cfg, &items, false, before)?.revision;
            crate::poly::change(c, cfg, &items, false, follow::By::Web, before, &seen)
        })?;
        db::put(&c, "execution_cash", &amount("50"))?;
        let mut risk = Risk::of(cfg);
        (risk.sizing_mode, risk.ratio) = (SizingMode::TargetNetPosition, amount("0.01"));
        (risk.max_order, risk.max_market) = (amount("20"), amount("40"));
        risk.instant_follow = true;
        db::put(&c, "risk", &risk)?;
        // Of two orders, in three transactions of a block a second ago.
        let (made, came) = ((now() / 1000 - 1) * 1000, now());
        let parts = [(300, "0xa1"), (500, "0xa1"), (400, "0xb2")].map(|(qty, order)| {
            let bet = crate::poly::trade(&json!({
                "proxy_wallet": account, "transaction_hash": keccak(format!("{qty}")),
                "slug": format!("btc-updown-5m-{}", m.start / 1000), "side": "BUY",
                "outcome": "Up", "size": qty, "price": 0.5, "timestamp": made / 1000,
            }))?;
            let mut total = crate::poly::Total::default();
            total.add(&bet)?;
            let mut f = crate::poly::fresh(&c, &bet, total, &m)?.context("nothing new")?;
            (f.hash, f.taker) = (order.to_owned(), true);
            Ok((f, came))
        });
        let parts = parts.into_iter().collect::<Result<Vec<_>>>()?;
        let reasons = db::write(&mut c, |c| {
            let rule = t.net.engine.one_bet(c, &parts[0].0, now())?;
            assert!(parts.iter().all(|(f, _)| rule.joins(&parts[0].0, f)));
            let bets = parts.chunks(if together { 3 } else { 1 });
            bets.map(|bet| {
                let ob = Observation {
                    fill: &bet[0].0,
                    market: &m,
                    book: Some(&b),
                    observed: came,
                    now: now(),
                    history: false,
                };
                Ok(t.net.engine.ingest_poly_bet(c, bet, ob, None)?.reason)
            })
            .collect::<Result<Vec<_>>>()
        })?;
        let of_them = |c: &Connection| -> Result<(Amount, usize)> {
            let left = NetTrackState::load(c, &m.id, &leader, crate::protocol::Direction::U)?;
            Ok(left.map_or((ZERO, 0), |st| (st.last_target_qty, st.pending_gaps.len())))
        };
        let job = t.take()?.context("no order")?;
        // The fee comes out of the shares there.
        let order = Intent::by_hash(&c, &job.hash)?.unwrap().expected;
        let wanted = order.qty.minus(order.fee_in_received_asset)?;
        if together {
            assert_eq!(reasons, ["BUY"]);
            assert_eq!(of_them(&c)?, (amount("1200"), 0));
            assert!(
                wanted > amount("11.9") && wanted <= amount("12"),
                "{wanted}"
            );
        } else {
            // What it used to be: the rest is noted, to be made up for later if that works.
            assert_eq!(reasons, ["BUY", "冻结", "冻结"]);
            assert_eq!(of_them(&c)?.1, 1);
            assert!(wanted > amount("2.9") && wanted <= amount("3"), "{wanted}");
        }
        t.x.dispatch(&t.net, &job).await?;
        assert_eq!(t.calls.submits.load(SeqCst), 1);
    }
    Ok(())
}

impl TestRun {
    /// Market 77 with a fresh book of 50 shares at 0.5, and the wallet checked with 50 U.
    /// A buy is worth at least 1 U there, as in every market that is read from the venue.
    fn scene(&self) -> Result<(Market, Book, i64)> {
        let listed = self.net.cache.try_read()?.markets.get("77").cloned();
        let mut m = listed.map_or_else(market, Ok)?;
        m.valid_until = m.end;
        m.min_value = ONE;
        let t = now();
        let b = Book {
            time: t,
            asks: vec![(amount("0.5"), amount("50"))],
            bids: vec![(amount("0.48"), amount("50"))],
        };
        {
            let mut cache = self.net.cache.try_write()?;
            cache.install(m.clone())?;
            cache.book(&m.id, b.clone());
        }
        let c = db::open(&self.path)?;
        let held = Portfolio::load(&c, &self.net.cfg, t)?;
        let state = State {
            time: t,
            height: 50,
            cash: amount("50"),
            allowance: amount("50"),
            can_sell: true,
            up: held.positions.get(&m.id).map_or(ZERO, |p| p.qty),
            down: ZERO,
            nonce: "0".into(),
            orders_clear: true,
        };
        db::put(&c, &format!("funds:{}", m.id), &state)?;
        db::put(&c, "execution_cash", &state.cash)?;
        for flag in ["funds_ready", "wallet_ready"] {
            db::put(&c, flag, &true)?;
        }
        Ok((m, b, t))
    }
    /// The account's buy of `qty` shares at 0.5 in the transaction `tx`, by the order
    /// `order`, as a node pushes it before any block holds it.
    fn pushed_buy(&self, tx: &str, order: &str, qty: &str) -> Result<Early> {
        self.pushed_buy_in(&self.scene()?, tx, order, qty)
    }
    /// The same in a scene that was set before, and may have been changed since.
    fn pushed_buy_in(
        &self,
        (m, b, t): &(Market, Book, i64),
        tx: &str,
        order: &str,
        qty: &str,
    ) -> Result<Early> {
        let mut c = db::open(&self.path)?;
        let orders = [order.to_owned()];
        let seen = Ahead {
            tx,
            wallet: &self.net.watch.accounts[0].address,
            dir: Direction::U,
            taker: true,
            qty: amount(qty),
            cash: amount(qty).cost(amount("0.5"))?,
            orders: &orders,
        };
        db::write(&mut c, |c| {
            self.net.engine.ingest_ahead(c, &seen, m, Some(b), *t, *t)
        })
    }
    /// The log of that buy, once a block holds it: block 45, or the block `later` after it.
    fn its_log_in(
        &self,
        tx: &str,
        order: &str,
        qty: &str,
        later: u64,
    ) -> Result<crate::engine::Decision> {
        let (m, b, t) = self.scene()?;
        let mut c = db::open(&self.path)?;
        let f = Fill {
            id: format!("56:{tx}:3"),
            wallet: self.net.watch.accounts[0].address.clone(),
            side: Side::Buy,
            qty: amount(qty),
            market: m.id.clone(),
            block: 45 + later,
            index: 3,
            time: t,
            fee: ZERO,
            fee_in_cash: false,
            taker: true,
            tx: tx.to_owned(),
            hash: order.to_owned(),
            dir: Direction::U,
            cash: amount(qty).cost(amount("0.5"))?,
        };
        let ob = Observation {
            fill: &f,
            market: &m,
            book: Some(&b),
            observed: t,
            now: t,
            history: false,
        };
        db::write(&mut c, |c| self.net.engine.ingest(c, ob, &f))
    }
    fn its_log(&self, tx: &str, order: &str, qty: &str) -> Result<crate::engine::Decision> {
        self.its_log_in(tx, order, qty, 0)
    }
    /// Buy number `n` of an account, 1000 shares of the side `dir` at the book's price, as a
    /// wave of its own, and what is decided on it.
    fn buys(&self, n: u64, account: usize, dir: Direction) -> Result<crate::engine::Decision> {
        self.trades(n, account, Side::Buy, dir)
    }
    /// The same for a purchase or a sale.
    fn trades(
        &self,
        n: u64,
        account: usize,
        side: Side,
        dir: Direction,
    ) -> Result<crate::engine::Decision> {
        let (m, b, t) = self.scene()?;
        // What the book asks for each side.
        let price = match dir {
            Direction::U => "0.5",
            Direction::D => "0.52",
        };
        let mut c = db::open(&self.path)?;
        c.execute("DELETE FROM kv WHERE key LIKE 'win:%'", [])?;
        let f = Fill {
            id: format!("56:{}:3", keccak(format!("buy {n}"))),
            wallet: self.net.watch.accounts[account].address.clone(),
            side,
            qty: amount("1000"),
            market: m.id.clone(),
            block: 45 + n,
            index: 3,
            time: t,
            fee: ZERO,
            fee_in_cash: false,
            taker: true,
            tx: keccak(format!("buy {n}")),
            hash: keccak(format!("order {n}")),
            dir,
            cash: amount("1000").cost(amount(price))?,
        };
        let ob = Observation {
            fill: &f,
            market: &m,
            book: Some(&b),
            observed: t,
            now: t,
            history: false,
        };
        db::write(&mut c, |c| self.net.engine.ingest(c, ob, &f))
    }
    /// The logs of one block that the account's order `order` settled in, each in another
    /// transaction, decided on as the one buy that they are.
    fn its_logs(&self, order: &str, parts: &[(String, &str)]) -> Result<crate::engine::Decision> {
        let (m, b, t) = self.scene()?;
        let mut c = db::open(&self.path)?;
        let mut rows = Vec::new();
        for (n, (tx, qty)) in (3..).zip(parts) {
            let f = Fill {
                id: format!("56:{tx}:{n}"),
                wallet: self.net.watch.accounts[0].address.clone(),
                side: Side::Buy,
                qty: amount(qty),
                market: m.id.clone(),
                block: 45,
                index: n,
                time: t,
                fee: ZERO,
                fee_in_cash: false,
                taker: true,
                tx: tx.clone(),
                hash: order.to_owned(),
                dir: Direction::U,
                cash: amount(qty).cost(amount("0.5"))?,
            };
            rows.push((f, (), t));
        }
        db::write(&mut c, |c| {
            let engine = &self.net.engine;
            engine.ingest_burst(c, &m, Some(&b), &rows, t, false)
        })
    }
    /// What is kept of the account's side `U` in net position mode.
    fn track(&self, c: &Connection) -> Result<NetTrackState> {
        let leader = &self.net.watch.accounts[0].address;
        NetTrackState::load(c, "77", leader, Direction::U)?.context("no state")
    }
    /// The venue cancels the order `h` after `got` shares of it, which the chain shows. Such
    /// an end counts once it is seen twice, with the chain further on.
    async fn cut_short(&self, c: &Connection, h: &str, got: &str) -> Result<Status> {
        *self.calls.cut.lock().unwrap() = Some(amount(got)).filter(|got| *got > ZERO);
        *self.calls.status.lock().unwrap() = "CANCELLED".to_owned();
        self.check_once(h).await?;
        let key = format!("terminal:{h}");
        let (state, qty, _) = db::get::<(String, Amount, i64)>(c, &key)?.context("not seen")?;
        db::put(c, &key, &(state, qty, now() - 10_000))?;
        self.check_once(h).await?;
        *self.calls.status.lock().unwrap() = "FILLED".to_owned();
        *self.calls.cut.lock().unwrap() = None;
        status(c, h)
    }
    /// Has the buys that an order on its way held up made up for, and sends the order made
    /// for them, if any.
    async fn made_up(&self, c: &Connection) -> Result<Option<Intent>> {
        self.scene()?;
        let before = orders_made(c)?;
        self.x.try_drain_in_flight_buys(&self.net, "77").await;
        let Some(job) = self.take()? else {
            return Ok(None);
        };
        assert_eq!(orders_made(c)?, before + 1);
        self.x.dispatch(&self.net, &job).await?;
        Intent::by_hash(c, &job.hash)
    }
}
/// A hundredth of what the account holds is bought, each of its buys at once, and a buy
/// that a node pushes before its block.
fn follows_by_share(c: &Connection, cfg: &Config) -> Result<()> {
    let mut r = crate::risk::Risk::of(cfg);
    r.sizing_mode = crate::risk::SizingMode::TargetNetPosition;
    r.ratio = amount("0.01");
    r.instant_follow = true;
    r.net_continuous_add = true;
    r.max_order = amount("50");
    r.max_market = amount("100");
    r.loss = amount("100");
    r.ahead_watch = true;
    r.ahead_buys = true;
    db::put(c, "risk", &r)
}
/// Why no order is made ahead while the last one of its kind stands on nothing so far.
const UNPROVEN: &str = "上一笔提前下的单还没见到对方的成交上链";

fn orders_made(c: &Connection) -> Result<i64> {
    Ok(c.query_row("SELECT count(*) FROM intents", [], |r| r.get(0))?)
}

/// A buy that was bought with before its block is one buy to the live ledger too. Its log
/// can come while our order for it has not left, while it is at the venue, or once it has
/// its shares. It makes no second order then, it is told as bought already and not as a
/// buy that was missed, and nothing is made up for afterwards: the share of what the
/// account holds is there. The account's next buy is followed as always.
#[tokio::test]
async fn the_log_of_a_buy_that_was_bought_with_ahead_makes_no_second_order() -> Result<()> {
    for stage in 0..3 {
        let t = TestRun::init(false).await?;
        let c = db::open(&t.path)?;
        follows_by_share(&c, &t.net.cfg)?;
        let (tx, order) = (keccak("pushed"), keccak("its order"));
        let early = t.pushed_buy(&tx, &order, "1000")?;
        let Early::Bought(made) = early else {
            panic!("{stage}: {early:?}");
        };
        let hash = made.intent.context("no order")?;
        assert_eq!(status(&c, &hash)?, Status::Pending);
        // The same transaction from another node, or again: no second order either.
        let again = t.pushed_buy(&tx, &order, "1000")?;
        assert!(
            matches!(again, Early::Left("还有订单在等结果")),
            "{stage}: {again:?}"
        );
        if stage >= 1 {
            t.x.dispatch(&t.net, &t.take()?.context("nothing to send")?)
                .await?;
        }
        if stage >= 2 {
            t.x.poll(&t.net, &t.take()?.context("nothing to look up")?)
                .await?;
            assert_eq!(status(&c, &hash)?, Status::Filled);
            // Our order is over, and the account's buy is in no block so far.
            let again = t.pushed_buy(&tx, &order, "1000")?;
            assert!(matches!(again, Early::Left(UNPROVEN)), "{again:?}");
        }
        let d = t.its_log(&tx, &order, "1000")?;
        assert_eq!(
            (d.reason, &d.intent),
            (AHEAD_BOUGHT, &None),
            "{stage}: {:?}",
            d.note
        );
        let note = d.note.context("no note")?;
        assert!(note.contains("上链前已经按它下过单"), "{stage}: {note}");
        if stage < 1 {
            t.x.dispatch(&t.net, &t.take()?.context("nothing to send")?)
                .await?;
        }
        if stage < 2 {
            t.x.poll(&t.net, &t.take()?.context("nothing to look up")?)
                .await?;
        }
        let i = Intent::by_hash(&c, &hash)?.unwrap();
        assert_eq!(
            (i.status, i.filled.qty),
            (Status::Filled, amount("10")),
            "{stage}"
        );
        // What came while the order was on its way is looked at once more when it is over.
        t.scene()?;
        t.x.try_drain_in_flight_buys(&t.net, "77").await;
        assert!(t.take()?.is_none(), "{stage}");
        assert_eq!(orders_made(&c)?, 1, "{stage}");
        assert_eq!(t.calls.submits.load(SeqCst), 1, "{stage}");
        assert_eq!(
            Portfolio::load(&c, &t.net.cfg, now())?.positions["77"].qty,
            amount("9.97"),
            "{stage}"
        );
        assert_eq!(told(&c, "未买上")?, Vec::<String>::new(), "{stage}");
        assert!(!db::flag(&c, "pause")?, "{stage}");
        // Twice the holding: our share of the second thousand is bought, and what the
        // first order paid in shares as its fee with it.
        let next = t.its_log_in(&keccak("next"), &keccak("next order"), "1000", 1)?;
        let second = next.intent.context(next.reason)?;
        assert_ne!(second, hash);
        t.x.dispatch(&t.net, &t.take()?.context("nothing to send")?)
            .await?;
        t.x.poll(&t.net, &t.take()?.context("nothing to look up")?)
            .await?;
        let i = Intent::by_hash(&c, &second)?.unwrap();
        assert_eq!(
            (i.status, i.filled.qty),
            (Status::Filled, amount("10")),
            "{stage}"
        );
        assert_eq!(t.calls.submits.load(SeqCst), 2, "{stage}");
        assert_eq!(orders_made(&c)?, 2, "{stage}");
    }
    Ok(())
}

/// An order made ahead that ended without a share is no buy. Where the log of the
/// account's buy comes after that, it is decided on as any other: it is not told as bought
/// already, and our share of it is bought with the book as it is then. Where the log came
/// while the order was at the venue, it was told as bought with, which the order's own
/// result then corrects, and the buy is made up for as every buy that comes while an order
/// is on its way: once, when that order is over, and by what is short of our share.
#[tokio::test]
async fn a_buy_ahead_that_got_nothing_leaves_the_buy_to_be_followed_as_always() -> Result<()> {
    for log_first in [false, true] {
        let t = TestRun::init(false).await?;
        let c = db::open(&t.path)?;
        follows_by_share(&c, &t.net.cfg)?;
        let (tx, order) = (keccak("pushed"), keccak("its order"));
        let early = t.pushed_buy(&tx, &order, "1000")?;
        let Early::Bought(made) = early else {
            panic!("{early:?}");
        };
        let hash = made.intent.context("no order")?;
        t.x.dispatch(&t.net, &t.take()?.context("nothing to send")?)
            .await?;
        if log_first {
            let d = t.its_log(&tx, &order, "1000")?;
            assert_eq!((d.reason, &d.intent), (AHEAD_BOUGHT, &None));
        }
        // Somebody else took the offer first: the venue ends the order with nothing.
        *t.calls.status.lock().unwrap() = "CANCELLED".to_owned();
        t.check_once(&hash).await?;
        let key = format!("terminal:{hash}");
        let (state, qty, _) = db::get::<(String, Amount, i64)>(&c, &key)?.context("not seen")?;
        db::put(&c, &key, &(state, qty, now() - 10_000))?;
        t.check_once(&hash).await?;
        let i = Intent::by_hash(&c, &hash)?.unwrap();
        assert_eq!((i.status, i.filled.qty), (Status::Cancelled, ZERO));
        assert!(!db::flag(&c, "pause")?);
        // Told as every order that got nothing.
        let results = told(&c, RESULT)?;
        assert!(
            results.len() == 1 && results[0].contains("未买上（交易所取消 CANCELLED）"),
            "{results:?}"
        );
        // The order is over, and the same push makes no second one.
        let again = t.pushed_buy(&tx, &order, "1000")?;
        let why = if log_first {
            "这笔成交已经上链"
        } else {
            UNPROVEN
        };
        assert!(
            matches!(again, Early::Left(said) if said == why),
            "{again:?}"
        );
        assert_eq!(orders_made(&c)?, 1);

        *t.calls.status.lock().unwrap() = "FILLED".to_owned();
        let second = if log_first {
            t.scene()?;
            t.x.try_drain_in_flight_buys(&t.net, "77").await;
            let mut q = c.prepare("SELECT intent FROM decisions WHERE id LIKE 'sync:%'")?;
            let made = q
                .query_map([], |r| r.get::<_, Option<String>>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            assert_eq!(made.len(), 1, "{made:?}");
            made[0].clone().context("nothing made up for")?
        } else {
            let d = t.its_log(&tx, &order, "1000")?;
            assert_ne!(d.reason, AHEAD_BOUGHT);
            assert_eq!(d.note.as_deref().filter(|n| n.contains("下过单")), None);
            d.intent.context(d.reason)?
        };
        assert_ne!(second, hash);
        t.x.dispatch(&t.net, &t.take()?.context("nothing to send")?)
            .await?;
        t.x.poll(&t.net, &t.take()?.context("nothing to look up")?)
            .await?;
        let i = Intent::by_hash(&c, &second)?.unwrap();
        assert_eq!((i.status, i.filled.qty), (Status::Filled, amount("10")));
        assert_eq!((orders_made(&c)?, t.calls.submits.load(SeqCst)), (2, 2));
        // And once only.
        t.scene()?;
        t.x.try_drain_in_flight_buys(&t.net, "77").await;
        assert!(t.take()?.is_none(), "{log_first}");
        assert_eq!(orders_made(&c)?, 2, "{log_first}");
    }
    Ok(())
}

/// The account's holding is checked against the confirmed chain all the time. Such a check
/// can come while our order is at the venue that was made ahead of the account's buy, and
/// the chain has nothing of that buy then. It ends no round: our order stays one of the
/// round it was made in, so that what it does not get is still known to be missing and is
/// bought once it is over. And it is on record once, and only from then on: not as missed
/// while the order may still get it.
#[tokio::test]
async fn what_an_order_made_ahead_does_not_get_is_noted_once_and_made_up_for() -> Result<()> {
    // What the order gets of the ten shares it is made for, and whether the account's buy
    // shows on the chain while it is on its way or after it.
    for (got, log_first) in [
        ("10", true),
        ("4", true),
        ("0", true),
        ("10", false),
        ("4", false),
        ("0", false),
    ] {
        let name = format!("{got} {log_first}");
        let t = TestRun::init(false).await?;
        let c = db::open(&t.path)?;
        follows_by_share(&c, &t.net.cfg)?;
        let mut r = crate::risk::Risk::load(&c, &t.net.cfg)?;
        r.ioc_buys = true;
        db::put(&c, "risk", &r)?;
        t.calls.ioc.store(true, SeqCst);
        // No fee is taken in shares here: what is short is what the order did not get.
        *t.calls.fee.lock().unwrap() = Some(ZERO);
        let (tx, order) = (keccak("pushed"), keccak("its order"));
        let early = t.pushed_buy(&tx, &order, "1000")?;
        let Early::Bought(made) = early else {
            panic!("{name}: {early:?}");
        };
        let hash = made.intent.context("no order")?;
        t.x.dispatch(&t.net, &t.take()?.context("nothing to send")?)
            .await?;
        // The chain has nothing of the account's yet, as often as it is asked.
        let leader = t.net.watch.accounts[0].address.clone();
        let seen = |c: &Connection| -> Result<i64> {
            let sql = "SELECT count(*) FROM kv WHERE key LIKE 'ord_track:%'";
            Ok(c.query_row(sql, [], |r| r.get(0))?)
        };
        assert_eq!(seen(&c)?, 1, "{name}");
        for height in [41, 42] {
            Engine::verify_target(&c, "77", &leader, height, [ZERO, ZERO], now())?;
            let st = t.track(&c)?;
            assert_eq!((st.round_id, st.waiting_new_round), (1, false), "{name}");
            assert_eq!(seen(&c)?, 1, "{name}");
        }
        let id = format!("{}{tx}:{leader}:U", crate::engine::AHEAD_ID);
        if log_first {
            let d = t.its_log(&tx, &order, "1000")?;
            assert_eq!((d.reason, &d.intent), (AHEAD_BOUGHT, &None), "{name}");
            // Nothing is missing so far. What the order does not get, it will say.
            let st = t.track(&c)?;
            assert_eq!(st.pending_gaps, [], "{name}");
            assert_eq!(st.waits_for, std::slice::from_ref(&id), "{name}");
        }
        let ended = match got {
            "10" => {
                t.check_once(&hash).await?;
                status(&c, &hash)?
            }
            _ => t.cut_short(&c, &hash, got).await?,
        };
        let whole = match got {
            "10" => Status::Filled,
            "4" => Status::PartialCancelled,
            _ => Status::Cancelled,
        };
        assert_eq!(ended, whole, "{name}");
        assert!(!db::flag(&c, "pause")?, "{name}");
        let held = Portfolio::load(&c, &t.net.cfg, now())?;
        let held = held.positions.get("77").map_or(ZERO, |p| p.qty);
        assert_eq!(held, amount(got), "{name}");
        let short = amount("10").saturating_sub(held);
        let st = t.track(&c)?;
        assert_eq!((st.round_id, st.waits_for.len()), (1, 0), "{name}");
        let missing: Vec<_> = st
            .pending_gaps
            .iter()
            .map(|lot| (lot.source_fill_id.as_str(), lot.remaining_shares))
            .collect();
        match got {
            "10" => assert_eq!(missing, [], "{name}"),
            _ => assert_eq!(missing, [(id.as_str(), short)], "{name}"),
        }
        if !log_first {
            // Nothing is made up for on the word of a node alone. The log is a buy to be
            // followed like any other, as far as our share is not there.
            assert!(t.made_up(&c).await?.is_none(), "{name}");
            let d = t.its_log(&tx, &order, "1000")?;
            let rest = match d.intent {
                None => {
                    assert_eq!((got, d.reason), ("10", AHEAD_BOUGHT), "{name}");
                    continue;
                }
                Some(rest) => Intent::by_hash(&c, &rest)?.context("no order")?,
            };
            assert_ne!(got, "10", "{name}");
            assert_eq!(rest.net_planned_delta, Some(short), "{name}");
            // What the first one did not get is this one's to get, and no longer missing.
            assert_eq!(t.track(&c)?.pending_gaps, [], "{name}");
            t.x.dispatch(&t.net, &t.take()?.context("nothing to send")?)
                .await?;
            t.cut_short(&c, &rest.hash, &short.to_string()).await?;
        } else {
            let Some(rest) = t.made_up(&c).await? else {
                assert_eq!(got, "10", "{name}");
                continue;
            };
            assert_ne!(got, "10", "{name}");
            // The part is one more of the same order of theirs, and no further addition.
            assert_eq!(rest.source_order_hash.as_deref(), Some(order.as_str()));
            assert_eq!(rest.net_planned_delta, Some(short), "{name}");
            t.cut_short(&c, &rest.hash, &short.to_string()).await?;
        }
        // All of our share is there now, and no third order is made.
        let held = Portfolio::load(&c, &t.net.cfg, now())?.positions["77"].qty;
        assert_eq!(held, amount("10"), "{name}");
        assert!(t.made_up(&c).await?.is_none(), "{name}");
        assert_eq!(orders_made(&c)?, 2, "{name}");
    }
    Ok(())
}

/// A wait for the account's next round, or a takeover of what it held, ends when the chain
/// shows that it holds nothing. Not so while an order is open that was made ahead of a buy
/// of its own: that buy is one of the round that goes on, and the order would belong to one
/// that is over. Once the order has its result, the check does what it always does.
#[tokio::test]
async fn a_takeover_is_not_lifted_under_an_order_made_ahead() -> Result<()> {
    let t = TestRun::init(false).await?;
    let c = db::open(&t.path)?;
    follows_by_share(&c, &t.net.cfg)?;
    let early = t.pushed_buy(&keccak("pushed"), &keccak("its order"), "1000")?;
    let Early::Bought(made) = early else {
        panic!("{early:?}");
    };
    let hash = made.intent.context("no order")?;
    let mut st = t.track(&c)?;
    st.taken_over = true;
    st.baseline_target_qty = amount("500");
    st.save(&c)?;
    let leader = t.net.watch.accounts[0].address.clone();
    let before = t.track(&c)?;
    Engine::verify_target(&c, "77", &leader, 41, [ZERO, ZERO], now())?;
    assert_eq!(t.track(&c)?, before);
    t.x.dispatch(&t.net, &t.take()?.context("nothing to send")?)
        .await?;
    t.cut_short(&c, &hash, "0").await?;
    Engine::verify_target(&c, "77", &leader, 42, [ZERO, ZERO], now())?;
    let st = t.track(&c)?;
    assert_eq!((st.round_id, st.taken_over), (2, false), "{st:?}");
    assert_eq!(st.baseline_target_qty, ZERO);
    Ok(())
}

/// Such a check can also come when a block holds the buy and its log is not here yet. The
/// account has less then than it was expected to have, for the fee is taken out of the
/// shares. That is no sale of the difference.
#[tokio::test]
async fn a_buy_that_comes_to_less_than_was_expected_is_no_sale() -> Result<()> {
    let t = TestRun::init(false).await?;
    let c = db::open(&t.path)?;
    follows_by_share(&c, &t.net.cfg)?;
    let early = t.pushed_buy(&keccak("pushed"), &keccak("its order"), "1000")?;
    assert!(matches!(early, Early::Bought(_)), "{early:?}");
    let before = t.track(&c)?;
    assert_eq!(before.last_target_qty, amount("1000"));
    let leader = t.net.watch.accounts[0].address.clone();
    Engine::verify_target(&c, "77", &leader, 41, [amount("990"), ZERO], now())?;
    let st = t.track(&c)?;
    assert_eq!(st.last_target_qty, amount("990"));
    assert_eq!(st.last_desired_qty, amount("9.9"));
    assert_eq!((st.round_id, &st.last_action), (1, &before.last_action));
    Ok(())
}

/// The account's order settles in three transactions of one block, and ours was made for
/// the one that a node pushed first, whichever that was. The logs come while ours is at the
/// venue. They are told as one buy that was bought with already, which says that the other
/// two have no order of their own yet, and only those two are on record as missing. They
/// are bought when our order is over.
#[tokio::test]
async fn the_parts_of_a_buy_that_no_order_was_made_for_are_bought_when_ours_is_over() -> Result<()>
{
    for first in [true, false] {
        let t = TestRun::init(false).await?;
        let c = db::open(&t.path)?;
        follows_by_share(&c, &t.net.cfg)?;
        let order = keccak("its order");
        let sizes = if first {
            ["1000", "600", "400"]
        } else {
            ["600", "400", "1000"]
        };
        let parts: Vec<_> = (0..)
            .zip(sizes)
            .map(|(n, qty)| (keccak(format!("part {n}")), qty))
            .collect();
        let pushed = &parts[if first { 0 } else { 2 }];
        let early = t.pushed_buy(&pushed.0, &order, pushed.1)?;
        let Early::Bought(made) = early else {
            panic!("{first}: {early:?}");
        };
        let hash = made.intent.context("no order")?;
        t.x.dispatch(&t.net, &t.take()?.context("nothing to send")?)
            .await?;
        let d = t.its_logs(&order, &parts)?;
        assert_eq!((d.reason, &d.intent), (AHEAD_BOUGHT, &None), "{first}");
        let note = d.note.context("no note")?;
        assert!(
            note.contains("上链前已经按它下过单")
                && note.contains("这批买入另外 1000 份没有单独下单"),
            "{first}: {note}"
        );
        let missing = |st: NetTrackState| -> Vec<Amount> {
            let lots = st.pending_gaps.iter();
            // What a whole fill is short of is the fee, which is taken in shares here.
            let lots = lots.filter(|lot| lot.reason != "买单成交份额低于计划");
            lots.map(|lot| lot.remaining_shares).collect()
        };
        assert_eq!(missing(t.track(&c)?), [amount("10")], "{first}");
        t.check_once(&hash).await?;
        assert_eq!(status(&c, &hash)?, Status::Filled, "{first}");
        assert_eq!(missing(t.track(&c)?), [amount("10")], "{first}");
        let rest = t.made_up(&c).await?.context("nothing made up for")?;
        t.check_once(&rest.hash).await?;
        assert_eq!(status(&c, &rest.hash)?, Status::Filled, "{first}");
        // Ten and ten, each less its fee.
        let held = Portfolio::load(&c, &t.net.cfg, now())?.positions["77"].qty;
        assert_eq!(held, amount("19.94"), "{first}");
        assert!(t.made_up(&c).await?.is_none(), "{first}");
        assert_eq!(orders_made(&c)?, 2, "{first}");
        assert_eq!(told(&c, "未买上")?, Vec::<String>::new(), "{first}");
    }
    Ok(())
}

/// Real money is not put on a pushed buy while the execution wallet's cash or holdings
/// have not been checked against the chain. Once they have, the same buy is bought with.
#[tokio::test]
async fn no_order_is_made_ahead_while_the_wallet_is_not_checked() -> Result<()> {
    let t = TestRun::init(false).await?;
    let scene = t.scene()?;
    let c = db::open(&t.path)?;
    follows_by_share(&c, &t.net.cfg)?;
    let (tx, order) = (keccak("pushed"), keccak("its order"));
    for flag in ["funds_ready", "wallet_ready"] {
        db::put(&c, flag, &false)?;
        let early = t.pushed_buy_in(&scene, &tx, &order, "1000")?;
        assert!(
            matches!(early, Early::Left("执行钱包还没核对好")),
            "{flag}: {early:?}"
        );
        assert_eq!(orders_made(&c)?, 0, "{flag}");
        db::put(&c, flag, &true)?;
    }
    let early = t.pushed_buy_in(&scene, &tx, &order, "1000")?;
    assert!(matches!(early, Early::Bought(_)), "{early:?}");
    assert_eq!(orders_made(&c)?, 1);
    Ok(())
}

/// A buy whose order ahead got nothing, and which is held back when its log comes, is
/// told as held back. It was missed: the pages on missed buys have to list it.
#[tokio::test]
async fn a_buy_ahead_that_got_nothing_is_told_as_missed_if_its_log_is_held_back() -> Result<()> {
    let t = TestRun::init(false).await?;
    let c = db::open(&t.path)?;
    follows_by_share(&c, &t.net.cfg)?;
    let (tx, order) = (keccak("pushed"), keccak("its order"));
    let early = t.pushed_buy(&tx, &order, "1000")?;
    let Early::Bought(made) = early else {
        panic!("{early:?}");
    };
    let hash = made.intent.context("no order")?;
    t.x.dispatch(&t.net, &t.take()?.context("nothing to send")?)
        .await?;
    *t.calls.status.lock().unwrap() = "CANCELLED".to_owned();
    t.check_once(&hash).await?;
    let key = format!("terminal:{hash}");
    let (state, qty, _) = db::get::<(String, Amount, i64)>(&c, &key)?.context("not seen")?;
    db::put(&c, &key, &(state, qty, now() - 10_000))?;
    t.check_once(&hash).await?;
    let i = Intent::by_hash(&c, &hash)?.unwrap();
    assert_eq!((i.status, i.filled.qty), (Status::Cancelled, ZERO));
    // Opening is paused by the time the log comes.
    db::put(&c, "pause", &true)?;
    let d = t.its_log(&tx, &order, "1000")?;
    assert!(d.reason.starts_with("已暂停开仓"), "{}", d.reason);
    assert_eq!(d.intent, None);
    assert_eq!(d.note.as_deref().filter(|n| n.contains("下过单")), None);
    assert_eq!(orders_made(&c)?, 1);
    Ok(())
}
