use crate::{telegram::secret, units::now};
use anyhow::{Context, Result, bail, ensure};
use reqwest::{
    Client, Response,
    header::{HeaderValue, RETRY_AFTER},
};
use serde_json::{Value, json};
use std::{
    sync::{
        Arc,
        atomic::{AtomicI64, Ordering},
    },
    time::Duration,
};
use tokio::time::sleep;
use url::Url;

#[derive(Clone)]
pub struct ReadClients {
    client: Client,
    rpc: Url,
    api: Url,
    pub(crate) bsc_ws: Url,
    pub(crate) predict_ws: Url,
    key: Option<HeaderValue>,
    next_rest: Arc<AtomicI64>,
    next_rpc: Arc<AtomicI64>,
}
pub fn client() -> Result<Client> {
    Ok(Client::builder()
        .http1_only()
        .retry(reqwest::retry::never())
        .pool_idle_timeout(Duration::from_secs(75))
        .tcp_nodelay(true)
        .redirect(reqwest::redirect::Policy::none())
        .connect_timeout(Duration::from_secs(5))
        .timeout(Duration::from_secs(10))
        .build()?)
}
fn endpoint(key: &str, scheme: &str) -> Result<Url> {
    let text = secret(key)?.with_context(|| format!("请配置 {key}"))?;
    let url = Url::parse(&text).map_err(|_| anyhow::anyhow!("{key} 地址无效"))?;
    ensure!(
        url.scheme() == scheme
            && url.host_str().is_some()
            && url.username().is_empty()
            && url.password().is_none()
            && url.fragment().is_none(),
        "{key} 须使用 {scheme} 且不能含 URL 用户名、密码或片段"
    );
    Ok(url)
}
async fn throttle(next: &AtomicI64) {
    loop {
        let ms = next.load(Ordering::Relaxed) - now();
        if ms <= 0 {
            break;
        }
        sleep(Duration::from_millis(ms as u64)).await;
    }
}
fn backoff(res: &Response, next: &AtomicI64) {
    let num = |name: &str| res.headers().get(name)?.to_str().ok()?.parse::<i64>().ok();
    if res.status().as_u16() == 429
        || num("x-ratelimit-remaining") == Some(0)
        || res.headers().contains_key(RETRY_AFTER)
    {
        let delay = num("retry-after").unwrap_or(2).clamp(1, 3600) * 1000;
        let time = now();
        let reset = match num("x-ratelimit-reset") {
            Some(n) if n > 1_000_000_000_000 => n,
            Some(n) if n > 1_000_000_000 => n.saturating_mul(1000),
            Some(n) => time.saturating_add(n.saturating_mul(1000)),
            None => 0,
        };
        next.fetch_max(
            (time + delay).max(reset.min(time + 3_600_000)),
            Ordering::Relaxed,
        );
    }
}
async fn payload(mut res: Response) -> Result<Value> {
    ensure!(
        res.status().is_success(),
        "只读请求 HTTP {}",
        res.status().as_u16()
    );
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
            endpoint("BSC_RPC", "https")?,
            endpoint("BSC_WSS", "wss")?,
            key,
        )?;
        if let Some(k) = &mut clients.key {
            k.set_sensitive(true)
        }
        Ok(clients)
    }
    fn new(rpc: Url, bsc_ws: Url, key: Option<HeaderValue>) -> Result<Self> {
        Ok(Self {
            client: client()?,
            rpc,
            api: "https://api.predict.fun/v1/".parse()?,
            bsc_ws,
            predict_ws: "wss://ws.predict.fun/ws".parse()?,
            key,
            next_rest: Arc::new(AtomicI64::new(0)),
            next_rpc: Arc::new(AtomicI64::new(0)),
        })
    }
    #[cfg(test)]
    pub(crate) fn local(url: Url, ws: Url) -> Result<Self> {
        ensure!(
            url.host_str() == Some("127.0.0.1") && ws.host_str() == Some("127.0.0.1"),
            "仅限回环测试"
        );
        let mut c = Self::new(
            url.clone(),
            ws.clone(),
            Some(HeaderValue::from_static("local-only")),
        )?;
        c.api = url.join("v1/")?;
        c.predict_ws = ws;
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
    pub(crate) fn hosts(&self) -> Value {
        let host = |u: &Url| u.host_str().unwrap_or_default().to_owned();
        json!({"rpc":host(&self.rpc),"wss":host(&self.bsc_ws),"api":host(&self.api)})
    }
    /// One HTTPS round trip to the Predict API, for the latency test. Any HTTP answer
    /// counts. Without a key the API answers 401 over the same network path.
    pub(crate) async fn api_round_trip(&self) -> Result<(u16, Duration)> {
        throttle(&self.next_rest).await;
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
        backoff(&res, &self.next_rest);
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
    pub async fn rpc(&self, method: &str, params: Value) -> Result<Value> {
        self.rpc_opt(method, params)
            .await?
            .with_context(|| format!("RPC {method} 返回空或不匹配的结果"))
    }
    /// Like `rpc`, but a null result is `None`, as for a block the node has not seen yet.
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
            ),
            "不支持的 RPC 方法"
        );
        throttle(&self.next_rpc).await;
        let res = self
            .client
            .post(self.rpc.clone())
            .json(&json!({"jsonrpc":"2.0","id":1,"method":method,"params":params}))
            .send()
            .await
            .map_err(|_| anyhow::anyhow!("BSC 节点请求失败"))?;
        backoff(&res, &self.next_rpc);
        let mut data = payload(res).await?;
        if let Some(code) = data["error"]["code"].as_i64() {
            if matches!(code, 429 | -32005) {
                self.next_rpc.fetch_max(now() + 3000, Ordering::Relaxed);
            }
            bail!("RPC {method} 错误 {code}")
        }
        ensure!(data["id"] == 1, "RPC {method} 返回空或不匹配的结果");
        let result = data["result"].take();
        Ok((!result.is_null()).then_some(result))
    }
    pub async fn get(&self, path: &str, params: &[(&str, String)]) -> Result<Option<Value>> {
        // Series slugs have hyphens. No dots, so a path cannot climb out of the API root.
        ensure!(
            path.bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'/' || b == b'-')
                && !path.starts_with('/'),
            "只读路径无效"
        );
        let key = self.key.as_ref().context("未配置 Predict 只读凭证")?;
        throttle(&self.next_rest).await;
        let res = self
            .client
            .get(self.api.join(path)?)
            .query(params)
            .header("x-api-key", key.clone())
            .send()
            .await
            .map_err(|_| anyhow::anyhow!("Predict GET 失败"))?;
        backoff(&res, &self.next_rest);
        if res.status().as_u16() == 404 {
            return Ok(None);
        }
        let data = payload(res).await?;
        ensure!(data["success"] != false, "Predict GET 返回失败");
        Ok(Some(data))
    }
}
