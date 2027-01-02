use super::queue::{Place, Queue};
use crate::{
    telegram::secret,
    units::{clock_seconds, now},
};
use anyhow::{Context, Result, bail, ensure};
use futures_util::future::join_all;
use reqwest::{
    Client, Response,
    header::{HeaderValue, RETRY_AFTER},
};
use serde_json::{Value, json};
use std::{
    collections::BTreeSet,
    sync::{
        Arc,
        atomic::{AtomicI64, AtomicU8, AtomicU64, AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::{
    sync::Mutex,
    time::{Instant, sleep, sleep_until, timeout},
};
use url::Url;

/// At most this many nodes in each of the settings that name some.
pub const MAX_NODES: usize = 4;
/// The setting that names the nodes of the watch for transactions no block holds yet.
pub(crate) const AHEAD_WSS: &str = "AHEAD_WSS";
/// When no node can answer at once, or the Predict API has us pause, the longest a request
/// waits for a rate limit to end. A longer limit fails the request at once: its caller
/// retries later and reports the outage, rather than stalling without a word.
const RATE_WAIT_MS: i64 = 10_000;
/// The longest a node is left alone, whatever its header says.
const NODE_PAUSE_MS: i64 = 3_600_000;
/// The same for the Predict API. It counts the requests of each minute
/// (dev.predict.fun/resources/rate-limits), so no limit of its own lasts longer.
pub(crate) const API_PAUSE_MS: i64 = 60_000;
/// The Predict API takes no request before this time. That says nothing about the market
/// or the account that was asked for, and must not count as a failure of either.
#[derive(Debug)]
pub(crate) struct Limited(i64);
impl Limited {
    /// When the API can be asked again, if `e` is only that it cannot be asked now.
    pub(crate) fn until(e: &anyhow::Error) -> Option<i64> {
        e.downcast_ref::<Self>().map(|limit| limit.0)
    }
}
impl std::fmt::Display for Limited {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Predict 接口限流中，{} 后再请求", clock_seconds(self.0))
    }
}
impl std::error::Error for Limited {}
/// A read was answered with this HTTP status, which is no success.
#[derive(Debug)]
pub(crate) struct Status(u16);
impl Status {
    /// Whether `e` says that the request itself was not to the other side's liking.
    pub(crate) fn bad_request(e: &anyhow::Error) -> bool {
        e.downcast_ref::<Self>()
            .is_some_and(|status| matches!(status.0, 400 | 422))
    }
}
impl std::fmt::Display for Status {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "只读请求 HTTP {}", self.0)
    }
}
impl std::error::Error for Status {}
/// What one node made of one request.
enum Answer {
    Data(Value),
    /// A null result, as for a block that the node has not seen yet.
    Empty,
    /// The node waits out a rate limit until this time and was not asked.
    Busy(i64),
}
/// A BSC HTTPS node, when it may be asked again after a rate limit, and whether it has
/// shown that it serves BSC mainnet: 0 not yet, 1 yes, 2 another chain.
struct Node {
    url: Url,
    next: AtomicI64,
    /// How often the node has said that it is asked too often. `next` is also set by an
    /// answer that only may mean that, like one that was too large.
    told: AtomicU64,
    /// How often an answer has set `next`, whatever it meant.
    paused: AtomicU64,
    /// The newest block it has given the header of.
    seen: AtomicU64,
    chain: AtomicU8,
}
#[derive(Clone)]
pub struct ReadClients {
    client: Client,
    /// Asked in turn from `rpc_in_use`. A public endpoint balances requests across
    /// backends that can be many blocks apart, so a node that fails, or has not seen a
    /// block yet, hands the request to the next node. The node that answered is asked
    /// first from then on.
    rpc: Arc<[Node]>,
    rpc_in_use: Arc<AtomicUsize>,
    /// The highest block that a node has called final: see `made_final`.
    #[cfg(feature = "exchange")]
    made_final: Arc<AtomicU64>,
    /// Where this client's requests to the nodes wait when those are asked too often. They go
    /// at once when it has no place there.
    queue: Arc<Queue>,
    place: Option<Place>,
    api: Url,
    api_v2: Url,
    /// Tried in turn: a WebSocket session that fails moves on to the next node.
    pub(crate) bsc_ws: Arc<[Url]>,
    /// The nodes that `net::ahead` has push the transactions no block holds yet, and every
    /// fill of the venue: `AHEAD_WSS`, and none without it. That is millions of messages a
    /// day, which a node that counts them bills. So it never falls back on `bsc_ws`.
    pub(crate) ahead_ws: Arc<[Url]>,
    pub(crate) predict_ws: Url,
    key: Option<HeaderValue>,
    next_rest: Arc<AtomicI64>,
    /// Polymarket: the service that has the trades of every account, and the one that lists
    /// the markets. Neither wants a login.
    poly_trades: Public,
    poly_markets: Public,
    /// Nodes of Polygon, where it settles: `POLY_RPC` for the cash of the accounts, and
    /// `POLY_WSS`, each of which is listened to all the time. Public ones without them.
    polygon: Arc<[Url]>,
    pub(crate) polygon_ws: Arc<[Url]>,
}
/// Between the starts of two requests to a service of Polymarket. It allows far more than
/// that (docs.polymarket.com/api-reference/rate-limits), but counts them by the address they
/// come from, which others may share.
const APART: Duration = Duration::from_millis(500);
/// The longest one of them may take from its start.
const PUBLIC_ANSWER: Duration = Duration::from_secs(8);
#[cfg(test)]
pub(crate) const QUICK_APART: Duration = Duration::from_millis(20);
/// A service that anybody can ask.
#[derive(Clone)]
struct Public {
    url: Url,
    /// After it has refused a request for coming too soon: when it can be asked again.
    next: Arc<AtomicI64>,
    /// When the next request may start, and how long after it the one that follows.
    turn: Arc<Mutex<Instant>>,
    apart: Duration,
    /// The longest it may take to answer one.
    answer: Duration,
}
impl Public {
    fn new(url: Url) -> Self {
        Self {
            url,
            next: Arc::default(),
            turn: Arc::new(Mutex::new(Instant::now())),
            apart: APART,
            answer: PUBLIC_ANSWER,
        }
    }
}
/// A node's host name, the only part of its address that is ever shown.
pub(crate) fn host(u: &Url) -> String {
    u.host_str().unwrap_or_default().to_owned()
}
fn builder() -> reqwest::ClientBuilder {
    Client::builder()
        .retry(reqwest::retry::never())
        .pool_idle_timeout(Duration::from_secs(75))
        .tcp_nodelay(true)
        .redirect(reqwest::redirect::Policy::none())
        .connect_timeout(Duration::from_secs(5))
        .timeout(Duration::from_secs(10))
}
pub fn client() -> Result<Client> {
    Ok(builder().http1_only().build()?)
}
/// Shared HTTP/1.1 client for WebSocket upgrades so reconnects reuse the TLS root store
/// and DNS/session cache instead of rebuilding a fresh reqwest::Client every time.
pub fn ws_client() -> Result<Client> {
    static WS_CLIENT: std::sync::OnceLock<Client> = std::sync::OnceLock::new();
    if let Some(c) = WS_CLIENT.get() {
        return Ok(c.clone());
    }
    let built = client()?;
    Ok(WS_CLIENT.get_or_init(|| built).clone())
}
/// The client for the trading API: HTTP/2 when the server offers it over TLS. Then one
/// connection carries an order next to the wallet checks that keep it open, and an
/// order never waits for a new connection because a check holds the only one. Pings
/// keep it open between orders. Plain HTTP, as in the loopback tests, stays HTTP/1.1.
///
/// A connection that does not come about is given up well before the 4 seconds of a
/// request are over. It is certain then that no order went out, while a request that
/// runs out of time leaves its order unknown and stops opening.
pub fn venue_client() -> Result<Client> {
    Ok(builder()
        .connect_timeout(Duration::from_secs(2))
        .http2_keep_alive_interval(Duration::from_secs(20))
        .http2_keep_alive_timeout(Duration::from_secs(5))
        .http2_keep_alive_while_idle(true)
        .build()?)
}
/// One node, or several separated by commas, the first preferred. Errors never repeat
/// an address: it can carry an access key.
fn endpoints(key: &str, scheme: &str) -> Result<Vec<Url>> {
    let text = secret(key)?.with_context(|| format!("请配置 {key}"))?;
    parse_endpoints(key, scheme, &text)
}
/// The same for nodes that the program does without: none where nothing is set.
fn optional_endpoints(key: &str, scheme: &str) -> Result<Vec<Url>> {
    match secret(key)? {
        Some(text) => parse_endpoints(key, scheme, &text),
        None => Ok(vec![]),
    }
}
pub(crate) fn parse_endpoints(key: &str, scheme: &str, text: &str) -> Result<Vec<Url>> {
    let mut urls = vec![];
    // A full-width comma, as Chinese input methods type it, separates nodes as well.
    for (i, part) in text
        .split([',', '，'])
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .enumerate()
    {
        let url = Url::parse(part).map_err(|_| anyhow::anyhow!("{key} 第 {} 个地址无效", i + 1))?;
        ensure!(
            url.scheme() == scheme
                && url.host_str().is_some()
                && url.username().is_empty()
                && url.password().is_none()
                && url.fragment().is_none(),
            "{key} 须使用 {scheme} 且不能含 URL 用户名、密码或片段"
        );
        urls.push(url);
    }
    ensure!(
        (1..=MAX_NODES).contains(&urls.len()),
        "{key} 须填 1 至 {MAX_NODES} 个地址，用英文逗号分隔"
    );
    ensure!(
        urls.iter().collect::<BTreeSet<_>>().len() == urls.len(),
        "{key} 有重复的地址"
    );
    Ok(urls)
}
/// Sets when to ask again if the answer calls for a pause, at most `most` milliseconds
/// from now. Returns whether it does.
fn backoff(res: &Response, next: &AtomicI64, most: i64) -> bool {
    let num = |name: &str| res.headers().get(name)?.to_str().ok()?.parse::<i64>().ok();
    let remaining_zero =
        num("x-ratelimit-remaining") == Some(0) || num("ratelimit-remaining") == Some(0);
    let pause =
        res.status().as_u16() == 429 || remaining_zero || res.headers().contains_key(RETRY_AFTER);
    if pause {
        let delay = num("retry-after").unwrap_or(2).clamp(1, 3600) * 1000;
        let time = now();
        let reset_val = num("x-ratelimit-reset").or_else(|| num("ratelimit-reset"));
        let reset = match reset_val {
            Some(n) if n > 1_000_000_000_000 => n,
            Some(n) if n > 1_000_000_000 => n.saturating_mul(1000),
            Some(n) => time.saturating_add(n.saturating_mul(1000)),
            None => 0,
        };
        let until = (time + delay).max(reset).min(time + most);
        next.fetch_max(until, Ordering::Relaxed);
    }
    pause
}
/// Whether an error of a node says that it is asked too often. Its code can say so, or its
/// words can, whatever the code is. The code for limits, -32005, does not: it is also what a
/// node says of an answer that would be too large.
fn too_often(error: &Value) -> bool {
    const WORDS: [&str; 6] = [
        "rate limit",
        "rate exceeded",
        "too many request",
        "request limit reached",
        "per second",
        "rps limit",
    ];
    let words = error["message"].as_str().unwrap_or_default();
    let words = words.to_ascii_lowercase();
    error["code"] == 429 || WORDS.iter().any(|w| words.contains(w))
}
/// Why a node was not asked: it waits out a rate limit for `ms` more.
fn limited(ms: i64) -> anyhow::Error {
    anyhow::anyhow!("节点限流中，约 {} 秒后可再请求", (ms.max(0) + 999) / 1000)
}
async fn payload(mut res: Response) -> Result<Value> {
    if !res.status().is_success() {
        return Err(Status(res.status().as_u16()).into());
    }
    let mut body = Vec::new();
    while let Some(b) = res
        .chunk()
        .await
        .map_err(|_| anyhow::anyhow!("响应读取失败"))?
    {
        ensure!(
            body.len() + b.len() <= 32 * 1024 * 1024,
            "响应过大，请缩小区块范围"
        );
        body.extend_from_slice(&b);
    }
    serde_json::from_slice(&body).map_err(|_| anyhow::anyhow!("响应不是有效 JSON"))
}
impl ReadClients {
    pub fn load() -> Result<Self> {
        let key = secret("PREDICT_API_KEY")?
            .map(|k| HeaderValue::from_str(&k))
            .transpose()
            .map_err(|_| anyhow::anyhow!("Predict API Key 格式无效"))?;
        let mut clients = Self::new(
            endpoints("BSC_RPC", "https")?,
            endpoints("BSC_WSS", "wss")?,
            key,
        )?;
        if let Some(k) = &mut clients.key {
            k.set_sensitive(true)
        }
        clients.ahead_ws = optional_endpoints(AHEAD_WSS, "wss")?.into();
        clients.use_polygon(
            optional_endpoints("POLY_RPC", "https")?,
            optional_endpoints("POLY_WSS", "wss")?,
        );
        Ok(clients)
    }
    fn new(rpc: Vec<Url>, bsc_ws: Vec<Url>, key: Option<HeaderValue>) -> Result<Self> {
        ensure!(!rpc.is_empty() && !bsc_ws.is_empty(), "缺少 BSC 节点");
        Ok(Self {
            client: client()?,
            rpc: rpc
                .into_iter()
                .map(|url| Node {
                    url,
                    next: AtomicI64::new(0),
                    told: AtomicU64::new(0),
                    paused: AtomicU64::new(0),
                    seen: AtomicU64::new(0),
                    chain: AtomicU8::new(0),
                })
                .collect(),
            rpc_in_use: Arc::default(),
            #[cfg(feature = "exchange")]
            made_final: Arc::default(),
            queue: Arc::default(),
            place: None,
            api: "https://api.predict.fun/v1/".parse()?,
            api_v2: "https://api.predict.fun/v2/".parse()?,
            bsc_ws: bsc_ws.into(),
            ahead_ws: [].into(),
            predict_ws: "wss://ws.predict.fun/ws".parse()?,
            key,
            next_rest: Arc::new(AtomicI64::new(0)),
            poly_trades: Public::new("https://data-api.polymarket.com/".parse()?),
            poly_markets: Public::new("https://gamma-api.polymarket.com/".parse()?),
            polygon: [
                "https://polygon-bor-rpc.publicnode.com/".parse()?,
                "https://polygon.drpc.org/".parse()?,
            ]
            .into(),
            polygon_ws: [
                "wss://polygon-bor-rpc.publicnode.com/".parse()?,
                "wss://polygon.drpc.org/".parse()?,
            ]
            .into(),
        })
    }
    /// Has these nodes of Polygon asked instead of the public ones, and listened to. Where
    /// none is given the public ones stay.
    fn use_polygon(&mut self, rpc: Vec<Url>, ws: Vec<Url>) {
        for (nodes, named) in [(&mut self.polygon, rpc), (&mut self.polygon_ws, ws)] {
            if !named.is_empty() {
                *nodes = named.into();
            }
        }
    }
    #[cfg(test)]
    pub(crate) fn local(url: Url, ws: Url) -> Result<Self> {
        Self::local_nodes(vec![url], vec![ws])
    }
    /// Several loopback nodes, for the failover tests.
    #[cfg(test)]
    pub(crate) fn local_nodes(rpc: Vec<Url>, ws: Vec<Url>) -> Result<Self> {
        ensure!(
            !rpc.is_empty()
                && !ws.is_empty()
                && rpc
                    .iter()
                    .chain(&ws)
                    .all(|u| u.host_str() == Some("127.0.0.1")),
            "仅限回环测试"
        );
        let api = rpc[0].join("v1/")?;
        let api_v2 = rpc[0].join("v2/")?;
        let predict_ws = ws[0].clone();
        let poly = |path: &str| {
            let mut service = Public::new(rpc[0].join(path)?);
            service.apart = QUICK_APART;
            anyhow::Ok(service)
        };
        let (trades, markets) = (poly("poly/")?, poly("gamma/")?);
        let (polygon, polygon_ws) = (vec![rpc[0].join("polygon/")?], ws.clone());
        let mut c = Self::new(rpc, ws, Some(HeaderValue::from_static("local-only")))?;
        c.api = api;
        c.api_v2 = api_v2;
        c.predict_ws = predict_ws;
        (c.poly_trades, c.poly_markets) = (trades, markets);
        c.use_polygon(polygon, polygon_ws);
        Ok(c)
    }
    pub fn has_api(&self) -> bool {
        self.key.is_some()
    }
    /// Predict's WebSocket, with the API key in the handshake as the docs ask.
    pub(crate) async fn predict_socket(&self) -> Result<super::socket::Socket> {
        super::socket::connect(self.predict_ws.clone(), true, self.key.as_ref()).await
    }
    /// Host names only. A node URL can carry an access key in its path or query.
    /// Several nodes are listed in order.
    pub fn hosts(&self) -> Value {
        let rpc = self.rpc.iter().map(|n| host(&n.url)).collect::<Vec<_>>();
        let wss = self.bsc_ws.iter().map(host).collect::<Vec<_>>();
        json!({"rpc":rpc.join("、"),"wss":wss.join("、"),"api":host(&self.api)})
    }
    /// The hosts of the nodes that `net::ahead` has, and no more of their addresses either.
    pub fn ahead_hosts(&self) -> Vec<String> {
        self.ahead_ws.iter().map(host).collect()
    }
    /// Waits for a pause of the Predict API to end, but not for a long one.
    async fn throttle(&self) -> std::result::Result<(), Limited> {
        let latest = now() + RATE_WAIT_MS;
        loop {
            let until = self.next_rest.load(Ordering::Relaxed);
            let ms = until - now();
            if ms <= 0 {
                return Ok(());
            }
            if until > latest {
                return Err(Limited(until));
            }
            sleep(Duration::from_millis(ms as u64)).await;
        }
    }
    /// As if no node had taken a request.
    #[cfg(test)]
    pub(crate) fn refused(&self) {
        self.queue.refused(self.pauses() + 1);
    }
    /// How far apart requests that can wait go now.
    #[cfg(test)]
    pub(crate) fn gap(&self) -> Duration {
        self.queue.gap()
    }
    /// Sets how far apart the requests for trades are and how long one may take, for the tests.
    #[cfg(test)]
    pub(crate) fn pace_poly(&mut self, apart: Duration, answer: Duration) {
        (self.poly_trades.apart, self.poly_trades.answer) = (apart, answer);
    }
    /// Has the Predict API pause until then, for the tests.
    #[cfg(test)]
    pub(crate) fn pause_api(&self, until: i64) {
        self.next_rest.store(until, Ordering::Relaxed);
    }
    /// One HTTPS round trip to the Predict API, for the latency test. Any HTTP answer
    /// counts. Without a key the API answers 401 over the same network path.
    pub(crate) async fn api_round_trip(&self) -> Result<(u16, Duration)> {
        self.throttle().await?;
        let mut ask = self
            .client
            .get(self.api.join("markets")?)
            .query(&[("first", "1")]);
        if let Some(key) = &self.key {
            ask = ask.header("x-api-key", key.clone());
        }
        let started = std::time::Instant::now();
        let mut res = ask
            .send()
            .await
            .map_err(|_| anyhow::anyhow!("Predict 接口请求失败"))?;
        backoff(&res, &self.next_rest, API_PAUSE_MS);
        // The answer has to arrive in full, as an order acknowledgement would.
        let mut size = 0;
        while let Some(b) = res
            .chunk()
            .await
            .map_err(|_| anyhow::anyhow!("响应读取失败"))?
        {
            size += b.len();
            ensure!(size <= 1024 * 1024, "响应过大");
        }
        Ok((res.status().as_u16(), started.elapsed()))
    }
    /// The same client for requests to the nodes that can wait: see `queue`.
    pub(crate) fn queued(&self, place: Place) -> Self {
        Self {
            place: Some(place),
            ..self.clone()
        }
    }
    pub async fn rpc(&self, method: &str, params: Value) -> Result<Value> {
        self.rpc_opt(method, params)
            .await?
            .with_context(|| format!("RPC {method} 返回空或不匹配的结果"))
    }
    /// Like `rpc`, but a null result is `None`, as for a block the node has not seen yet.
    /// With several nodes, a node that fails or answers null passes the request on, and
    /// one that waits out a rate limit is passed over. `None` means no node had the data
    /// and at least one answered. When no node can answer now, the request waits for the
    /// rate limit that ends first, as a single node does, if it ends within `RATE_WAIT_MS`.
    /// Otherwise the first node's error is returned, with its host name.
    pub async fn rpc_opt(&self, method: &str, params: Value) -> Result<Option<Value>> {
        ensure!(
            matches!(
                method,
                "eth_chainId"
                    | "eth_getBlockByNumber"
                    | "eth_blockNumber"
                    | "eth_getLogs"
                    | "eth_call"
                    | "eth_getCode"
                    | "eth_getTransactionCount"
                    | "eth_getTransactionReceipt"
            ),
            "不支持的 RPC 方法"
        );
        if let Some(place) = self.place {
            self.queue.turn(place).await;
        }
        let body = json!({"jsonrpc":"2.0","id":1,"method":method,"params":params});
        let count = self.rpc.len();
        let first = self.rpc_in_use.load(Ordering::Relaxed) % count;
        let told = self.limits_told();
        let (mut empty, mut failure) = (false, None::<anyhow::Error>);
        // What became of the leader, for the log line when another node takes over.
        let mut leader = String::new();
        // The node whose rate limit ends first.
        let mut soonest = None::<(i64, usize)>;
        for step in 0..count {
            let i = (first + step) % count;
            match self.answer(i, first, method, &body).await {
                Ok(Answer::Data(v)) => {
                    self.lead(i, first, &leader);
                    return Ok(Some(v));
                }
                Ok(Answer::Empty) => {
                    empty = true;
                    if step == 0 {
                        leader = format!("{} 未见数据", host(&self.rpc[i].url));
                    }
                }
                Ok(Answer::Busy(until)) => {
                    if soonest.is_none_or(|(t, _)| until < t) {
                        soonest = Some((until, i));
                    }
                    if step == 0 {
                        leader = format!("{} 限流中", host(&self.rpc[i].url));
                    }
                }
                Err(e) => {
                    if step == 0 {
                        leader = format!("{e:#}");
                    }
                    failure.get_or_insert(e);
                }
            }
        }
        if empty {
            return Ok(None);
        }
        if soonest.is_some() || self.limits_told() != told {
            self.queue.refused(self.pauses());
        }
        let Some((until, i)) = soonest else {
            return Err(failure.unwrap_or_else(|| anyhow::anyhow!("BSC 节点请求失败")));
        };
        let wait = until - now();
        if wait > RATE_WAIT_MS {
            return Err(failure.unwrap_or_else(|| self.named(i, limited(wait))));
        }
        sleep(Duration::from_millis(wait.max(0) as u64)).await;
        // More requests may have waited for the same limit. If all of them went now, that
        // would bring the next one.
        if let Some(place) = self.place {
            self.queue.turn(place).await;
        }
        let told = self.limits_told();
        let (busy, e) = match self.answer(i, first, method, &body).await {
            Ok(Answer::Data(v)) => {
                self.lead(i, first, &leader);
                return Ok(Some(v));
            }
            Ok(Answer::Empty) => return Ok(None),
            Ok(Answer::Busy(until)) => (true, self.named(i, limited(until - now()))),
            Err(e) => (false, e),
        };
        if busy || self.limits_told() != told {
            self.queue.refused(self.pauses());
        }
        Err(failure.unwrap_or(e))
    }
    /// What the node that is asked first says to a question that not every node answers,
    /// and no other node: none is asked in its place and none takes its place, since a node
    /// that does not answer this is no worse a node. The caller can do without the answer,
    /// so nothing is asked while the nodes limit how often they are asked. `None` without
    /// an answer, whatever the reason.
    #[cfg(feature = "exchange")]
    pub(crate) async fn spare(&self, method: &str, params: Value) -> Option<Value> {
        if method != "eth_getBlockByNumber" || self.queue.held() {
            return None;
        }
        let body = json!({"jsonrpc":"2.0","id":1,"method":method,"params":params});
        let first = self.leader();
        let told = self.limits_told();
        let answer = self.answer(first, first, method, &body).await;
        // What the queue is for goes on at another node. Only when none can take a request
        // now do those that wait have to slow down.
        if self.limits_told() != told && !self.one_ready() {
            self.queue.refused(self.pauses());
        }
        match answer {
            Ok(Answer::Data(said)) => Some(said),
            _ => None,
        }
    }
    /// The highest block that a node has called final so far, or `heard` if that one is
    /// higher. What the chain has made final stays final, so a block that a node named
    /// before still counts when none says anything this time.
    #[cfg(feature = "exchange")]
    pub(crate) fn made_final(&self, heard: Option<u64>) -> u64 {
        let heard = heard.unwrap_or(0);
        let before = self.made_final.fetch_max(heard, Ordering::Relaxed);
        before.max(heard)
    }
    /// Like `rpc_opt` for the header of a block a WebSocket log has just announced, but
    /// every node is asked at once and the first answer with the header wins. The
    /// slowest node, or one that has not seen the block yet, no longer sets the pace.
    /// The requests that lose still finish in the background, so that their connections
    /// stay open for the next block. The leader does not change. With one node, or when
    /// no node had the header and none answered empty, this is `rpc_opt`.
    pub(crate) async fn header_race(&self, params: Value) -> Result<Option<Value>> {
        const METHOD: &str = "eth_getBlockByNumber";
        let count = self.rpc.len();
        if count < 2 {
            return self.rpc_opt(METHOD, params).await;
        }
        let body = json!({"jsonrpc":"2.0","id":1,"method":METHOD,"params":params});
        let first = self.rpc_in_use.load(Ordering::Relaxed) % count;
        let (tx, mut rx) = tokio::sync::mpsc::channel(count);
        for i in 0..count {
            let (this, body, tx) = (self.clone(), body.clone(), tx.clone());
            tokio::spawn(async move {
                let answer = this.answer(i, first, METHOD, &body).await;
                let _ = tx.send(answer).await;
            });
        }
        drop(tx);
        let mut empty = false;
        while let Some(answer) = rx.recv().await {
            match answer {
                Ok(Answer::Data(v)) => return Ok(Some(v)),
                Ok(Answer::Empty) => empty = true,
                Ok(Answer::Busy(_)) | Err(_) => {}
            }
        }
        if empty {
            return Ok(None);
        }
        // Every node failed or waits out a rate limit: the usual way reports or waits.
        self.rpc_opt(METHOD, params).await
    }
    /// Asks every node at once and returns the answers that hold data, each with the number
    /// of its node. A node that fails, waits out a rate limit or has no data is left out.
    /// An error when none is left.
    pub(crate) async fn every(&self, method: &str, params: Value) -> Result<Vec<(usize, Value)>> {
        let body = json!({"jsonrpc":"2.0","id":1,"method":method,"params":params});
        let count = self.rpc.len();
        let first = self.rpc_in_use.load(Ordering::Relaxed) % count;
        let asked = (0..count).map(|i| self.answer(i, first, method, &body));
        let (mut found, mut failure) = (vec![], None::<anyhow::Error>);
        for (i, answer) in join_all(asked).await.into_iter().enumerate() {
            match answer {
                Ok(Answer::Data(v)) => found.push((i, v)),
                Ok(Answer::Empty | Answer::Busy(_)) => {}
                Err(e) => {
                    failure.get_or_insert(e);
                }
            }
        }
        if found.is_empty() {
            return Err(failure.unwrap_or_else(|| anyhow::anyhow!("没有节点能回答 RPC {method}")));
        }
        Ok(found)
    }
    /// Asks node `i` first from now on.
    pub(crate) fn prefer(&self, i: usize, why: &str) {
        self.lead(
            i,
            self.rpc_in_use.load(Ordering::Relaxed) % self.rpc.len(),
            why,
        );
    }
    /// The node asked first.
    pub(crate) fn leader(&self) -> usize {
        self.rpc_in_use.load(Ordering::Relaxed) % self.rpc.len()
    }
    /// Node `i` answered for `first`: it is asked first from now on.
    fn lead(&self, i: usize, first: usize, why: &str) {
        if i != first {
            self.rpc_in_use.store(i, Ordering::Relaxed);
            eprintln!("BSC RPC 改用 {}：{why}", host(&self.rpc[i].url));
        }
    }
    /// How often the nodes have said, to any request, that they are asked too often. When
    /// that grows while something is read, the read failed for how often the node is asked,
    /// not for what it was asked.
    pub(crate) fn limits_told(&self) -> u64 {
        let told = |node: &Node| node.told.load(Ordering::Relaxed);
        self.rpc.iter().map(told).sum()
    }
    /// Whether some node of the right chain is not waiting out a limit.
    #[cfg(feature = "exchange")]
    fn one_ready(&self) -> bool {
        let t = now();
        self.rpc.iter().any(|node| {
            node.chain.load(Ordering::Relaxed) != 2 && node.next.load(Ordering::Relaxed) <= t
        })
    }
    /// How many limits the nodes have told of, in whatever way.
    fn pauses(&self) -> u64 {
        let paused = |node: &Node| node.paused.load(Ordering::Relaxed);
        self.rpc.iter().map(paused).sum()
    }
    /// With several nodes, an error names the node it came from.
    fn named(&self, i: usize, e: anyhow::Error) -> anyhow::Error {
        if self.rpc.len() > 1 {
            anyhow::anyhow!("{e:#}（{}）", host(&self.rpc[i].url))
        } else {
            e
        }
    }
    /// Asks node `i` once and never waits for its rate limit. A node gives logs only once it
    /// has the last block of the range: a node that is behind can answer with the logs it has
    /// seen so far and leave out the rest. The leader `first` is asked for that block only
    /// if it has not given one as new yet. Who reads logs has read their last block before,
    /// but the lead can have changed since.
    async fn answer(&self, i: usize, first: usize, method: &str, body: &Value) -> Result<Answer> {
        let node = &self.rpc[i];
        let has = |to: &str| {
            let to = crate::units::hex_height(to).unwrap_or(u64::MAX);
            i == first && node.seen.load(Ordering::Relaxed) >= to
        };
        let to = body["params"][0]["toBlock"].as_str();
        let checked = match to.filter(|to| !has(to)) {
            Some(to) if method == "eth_getLogs" => {
                let head = json!({"jsonrpc":"2.0","id":1,"method":"eth_getBlockByNumber","params":[to,false]});
                match self.ask(node, "eth_getBlockByNumber", &head).await {
                    Ok(Answer::Data(_)) => None,
                    Ok(Answer::Empty) => Some(Err(anyhow::anyhow!("节点尚未同步到所查区块"))),
                    other => Some(other),
                }
            }
            _ => None,
        };
        let answer = match checked {
            Some(answer) => answer,
            None => self.ask(node, method, body).await,
        };
        answer.map_err(|e| self.named(i, e))
    }
    /// One JSON-RPC call to one node, unless it waits out a rate limit. With several nodes,
    /// a node answers nothing else until it has shown that it serves BSC mainnet: data
    /// from another chain must never mix with the others. A single node is checked once
    /// at startup by `check_chain`.
    async fn ask(&self, node: &Node, method: &str, body: &Value) -> Result<Answer> {
        let busy = || {
            let until = node.next.load(Ordering::Relaxed);
            (until > now()).then_some(Answer::Busy(until))
        };
        if let Some(busy) = busy() {
            return Ok(busy);
        }
        let several = self.rpc.len() > 1;
        if several {
            match node.chain.load(Ordering::Relaxed) {
                1 => {}
                2 => bail!("节点不是 BSC 主网，已停用"),
                _ if method == "eth_chainId" => {}
                _ => {
                    let id = json!({"jsonrpc":"2.0","id":1,"method":"eth_chainId","params":[]});
                    let chain = self
                        .send(node, "eth_chainId", &id)
                        .await?
                        .context("RPC eth_chainId 返回空或不匹配的结果")?;
                    self.settle_chain(node, &chain)?;
                    // The check itself can bring a rate limit. It is not waited for here.
                    if let Some(busy) = busy() {
                        return Ok(busy);
                    }
                }
            }
        }
        let result = self.send(node, method, body).await?;
        if several
            && method == "eth_chainId"
            && let Some(chain) = &result
        {
            self.settle_chain(node, chain)?;
        }
        Ok(result.map_or(Answer::Empty, Answer::Data))
    }
    fn settle_chain(&self, node: &Node, chain: &Value) -> Result<()> {
        let id = crate::protocol::scalar(chain)
            .ok()
            .and_then(|s| crate::units::hex_height(&s).ok());
        match id {
            Some(56) => {
                node.chain.store(1, Ordering::Relaxed);
                Ok(())
            }
            Some(_) => {
                node.chain.store(2, Ordering::Relaxed);
                eprintln!("BSC RPC 节点 {} 不是 BSC 主网，已停用", host(&node.url));
                bail!("节点不是 BSC 主网，已停用")
            }
            None => bail!("RPC eth_chainId 返回空或不匹配的结果"),
        }
    }
    /// Sends at once. `ask` keeps a node that waits out a rate limit from being asked.
    async fn send(&self, node: &Node, method: &str, body: &Value) -> Result<Option<Value>> {
        let res = self
            .client
            .post(node.url.clone())
            .json(body)
            .send()
            .await
            .map_err(|_| anyhow::anyhow!("BSC 节点请求失败"))?;
        if res.status().as_u16() == 429 {
            node.told.fetch_add(1, Ordering::Relaxed);
        }
        if backoff(&res, &node.next, NODE_PAUSE_MS) {
            node.paused.fetch_add(1, Ordering::Relaxed);
        }
        let mut data = payload(res).await?;
        if let Some(code) = data["error"]["code"].as_i64() {
            let often = too_often(&data["error"]);
            if often || code == -32005 {
                node.next.fetch_max(now() + 3000, Ordering::Relaxed);
                node.paused.fetch_add(1, Ordering::Relaxed);
            }
            if often {
                node.told.fetch_add(1, Ordering::Relaxed);
            }
            bail!("RPC {method} 错误 {code}")
        }
        ensure!(data["id"] == 1, "RPC {method} 返回空或不匹配的结果");
        let result = data["result"].take();
        if method == "eth_getBlockByNumber"
            && let Some(number) = result["number"].as_str()
            && let Ok(number) = crate::units::hex_height(number)
        {
            node.seen.fetch_max(number, Ordering::Relaxed);
        }
        Ok((!result.is_null()).then_some(result))
    }
    pub async fn get(&self, path: &str, params: &[(&str, String)]) -> Result<Option<Value>> {
        self.get_from(&self.api, path, params).await
    }
    pub async fn get_v2(&self, path: &str, params: &[(&str, String)]) -> Result<Option<Value>> {
        self.get_from(&self.api_v2, path, params).await
    }
    async fn get_from(
        &self,
        base: &Url,
        path: &str,
        params: &[(&str, String)],
    ) -> Result<Option<Value>> {
        // Series slugs have hyphens. No dots, so a path cannot climb out of the API root.
        ensure!(
            path.bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'/' || b == b'-')
                && !path.starts_with('/'),
            "只读路径无效"
        );
        let key = self.key.as_ref().context("未配置 Predict 只读凭证")?;
        self.throttle().await?;
        let res = self
            .client
            .get(base.join(path)?)
            .query(params)
            .header("x-api-key", key.clone())
            .send()
            .await
            .map_err(|_| anyhow::anyhow!("Predict GET 失败"))?;
        backoff(&res, &self.next_rest, API_PAUSE_MS);
        match res.status().as_u16() {
            404 => return Ok(None),
            429 => return Err(Limited(self.next_rest.load(Ordering::Relaxed)).into()),
            _ => {}
        }
        let data = payload(res).await?;
        ensure!(data["success"] != false, "Predict GET 返回失败");
        Ok(Some(data))
    }
    /// Whether the service that has the trades takes requests, as far as it has said.
    pub(crate) fn poly_open(&self) -> bool {
        self.poly_trades.next.load(Ordering::Relaxed) <= now()
    }
    /// Asks Polymarket for trades.
    pub(crate) async fn poly_get(&self, path: &str, params: &[(&str, String)]) -> Result<Value> {
        self.public(&self.poly_trades, path, params).await
    }
    /// Asks Polymarket about markets.
    pub(crate) async fn poly_list(&self, path: &str, params: &[(&str, String)]) -> Result<Value> {
        self.public(&self.poly_markets, path, params).await
    }
    /// Requests to one service go out one after the other. A limit of its own fails them
    /// until it is over.
    async fn public(&self, of: &Public, path: &str, params: &[(&str, String)]) -> Result<Value> {
        {
            let mut turn = of.turn.lock().await;
            sleep_until(*turn).await;
            *turn = Instant::now() + of.apart;
        }
        let ms = of.next.load(Ordering::Relaxed) - now();
        ensure!(ms <= 0, "接口限流中，约 {} 秒后再请求", (ms + 999) / 1000);
        let asked = async {
            let sent = self.client.get(of.url.join(path)?).query(params).send();
            let res = sent.await.map_err(|_| anyhow::anyhow!("接口连接失败"))?;
            backoff(&res, &of.next, API_PAUSE_MS);
            payload(res).await
        };
        timeout(of.answer, asked)
            .await
            .map_err(|_| anyhow::anyhow!("接口没有及时回答"))?
    }
    /// What the contract `to` on Polygon answers to `data`, as of the newest block of the
    /// first node that answers.
    pub(crate) async fn polygon_call(&self, to: &str, data: &str) -> Result<String> {
        let params = json!([{"to": to, "data": data}, "latest"]);
        let body = json!({"jsonrpc":"2.0","id":1,"method":"eth_call","params":params});
        let mut why = anyhow::anyhow!("没有 Polygon 节点");
        for url in self.polygon.iter() {
            let asked = async {
                let res = self.client.post(url.clone()).json(&body).send().await;
                let answer = payload(res.map_err(|_| anyhow::anyhow!("连接失败"))?).await?;
                let result = answer["result"].as_str().map(str::to_owned);
                result.with_context(|| format!("返回错误 {}", answer["error"]["code"]))
            };
            match asked.await {
                Ok(data) => return Ok(data),
                Err(e) => why = e.context(format!("Polygon 节点 {}", host(url))),
            }
        }
        Err(why)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A node of Polygon that is named comes in place of the public ones, of its kind only.
    #[test]
    fn the_public_nodes_of_polygon_are_asked_unless_others_are_named() -> Result<()> {
        let nodes = |url: &str| anyhow::Ok(vec![url.parse::<Url>()?]);
        let (https, wss) = (nodes("https://127.0.0.1:1/")?, nodes("wss://127.0.0.1:1/")?);
        let mut c = ReadClients::new(https.clone(), wss.clone(), None)?;
        let (asked, heard) = (c.polygon.clone(), c.polygon_ws.clone());
        let public = |all: &[Url], scheme: &str| {
            all.len() == 2 && all.iter().all(|url| url.scheme() == scheme)
        };
        assert!(public(&asked, "https") && public(&heard, "wss"));
        c.use_polygon(vec![], vec![]);
        assert_eq!((&c.polygon, &c.polygon_ws), (&asked, &heard));
        c.use_polygon(vec![], wss.clone());
        assert_eq!((&c.polygon[..], &c.polygon_ws[..]), (&asked[..], &wss[..]));
        c.use_polygon(https.clone(), vec![]);
        assert_eq!((&c.polygon[..], &c.polygon_ws[..]), (&https[..], &wss[..]));
        Ok(())
    }
}
