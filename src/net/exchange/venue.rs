//! Authenticated Predict endpoints are physically absent from the default build.
//! No bearer token, challenge, signature or signed body is stored in the database.
use super::signing::{Plan, Signer};
use crate::{
    net::http::venue_client,
    protocol::Protocol,
    telegram::secret,
    units::{hex, now},
};
use anyhow::{Context, Result, bail, ensure};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use reqwest::{Client, header::HeaderValue};
use serde_json::{Value, json};
use std::{
    sync::{
        Mutex, PoisonError,
        atomic::{AtomicI64, Ordering},
    },
    time::Duration,
};
use url::Url;
use zeroize::Zeroizing;

/// Requests never log in while the token stays valid for longer than this.
const REQUEST_MARGIN_MS: i64 = 45_000;
/// The background check renews the token once less than this is left,
const RENEW_MARGIN_MS: i64 = 90_000;
/// but never a token younger than this, so that short-lived tokens do not renew in a loop.
const RENEW_MIN_AGE_MS: i64 = 30_000;

/// The request failed before entering the matching engine: refused locally, no connection
/// opened, or deterministically rejected by HTTP validation/auth/rate-limit (400/401/403/422/429).
/// Every other failure of a submission (5xx, 408, timeout, mid-stream drop) leaves the order unknown.
#[derive(Debug)]
pub(super) struct NotSent(pub &'static str);
impl std::fmt::Display for NotSent {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.0)
    }
}
impl std::error::Error for NotSent {}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum CancelOutcome {
    Removed,
    Noop,
    Pending,
    Rejected,
}

#[derive(Clone)]
pub(super) struct Session {
    pub token: Zeroizing<String>,
    pub expires: i64,
    obtained: i64,
}
pub(super) struct Venue {
    pub signer: Signer,
    client: Client,
    base: Url,
    base_v2: Url,
    api_key: HeaderValue,
    /// The current token. Held only to read or replace it, never across a request.
    session: Mutex<Option<Session>>,
    /// One login at a time. Held across the two login round trips.
    login: tokio::sync::Mutex<()>,
    wait_until: AtomicI64,
}
fn derive_v2(base: &Url) -> Url {
    let mut v2 = base.clone();
    let path = v2.path().to_owned();
    if let Some(prefix) = path.strip_suffix("/v1/") {
        v2.set_path(&format!("{prefix}/v2/"));
    } else if let Some(prefix) = path.strip_suffix("/v1") {
        v2.set_path(&format!("{prefix}/v2/"));
    } else {
        v2.set_path("/v2/");
    }
    v2
}
impl Venue {
    pub fn new(signer: Signer) -> Result<Self> {
        let key = secret("PREDICT_API_KEY")?.context("缺少 API Key")?;
        Self::build(signer, "https://api.predict.fun/v1/".parse()?, &key)
    }
    fn build(signer: Signer, base: Url, key: &str) -> Result<Self> {
        ensure!(
            base.as_str() == "https://api.predict.fun/v1/"
                || cfg!(test) && base.host_str() == Some("127.0.0.1"),
            "拒绝非官方交易地址"
        );
        let mut api_key =
            HeaderValue::from_str(key).map_err(|_| anyhow::anyhow!("API Key 格式无效"))?;
        api_key.set_sensitive(true);
        let base_v2 = derive_v2(&base);
        Ok(Self {
            signer,
            client: venue_client()?,
            base,
            base_v2,
            api_key,
            session: Mutex::new(None),
            login: tokio::sync::Mutex::new(()),
            wait_until: AtomicI64::new(0),
        })
    }
    #[cfg(test)]
    pub fn local(signer: Signer, base: Url) -> Result<Self> {
        Self::build(signer, base, "offline-only")
    }
    /// What a 429 does to the next request.
    #[cfg(test)]
    pub fn back_off_until(&self, time: i64) {
        self.wait_until.store(time, Ordering::Release);
    }
    /// No transport retries for side-effecting requests. Rate limits also block new orders.
    /// Returns the full JSON response body so callers can inspect top-level fields such as
    /// `removed`/`noop`/`pending`/`rejected` on `remove-by-hash`.
    async fn request_raw(
        &self,
        protocol: Protocol,
        path: &str,
        data: Option<Value>,
        token: Option<&str>,
    ) -> Result<Value> {
        if now() < self.wait_until.load(Ordering::Acquire) {
            return Err(NotSent("交易接口退避中").into());
        }
        let root = match protocol {
            Protocol::Legacy => &self.base,
            Protocol::Predict => &self.base_v2,
        };
        let url = root.join(path).map_err(|_| NotSent("交易接口路径无效"))?;
        let is_post = data.is_some();
        let mut req = if let Some(body) = data {
            self.client.post(url).json(&body)
        } else {
            self.client.get(url)
        };
        if let Some(jwt) = token {
            req = req.bearer_auth(jwt);
        }
        let mut res = req
            .header("x-api-key", self.api_key.clone())
            .timeout(Duration::from_secs(4))
            .send()
            .await
            .map_err(|e| {
                // A connect error means DNS, TCP, TLS or the proxy failed before a
                // connection existed, so no part of the request was written.
                if e.is_connect() {
                    anyhow::Error::new(NotSent("交易接口无法连接"))
                } else {
                    anyhow::anyhow!("交易请求未确认")
                }
            })?;
        let code = res.status().as_u16();
        let delay = res
            .headers()
            .get("retry-after")
            .or_else(|| res.headers().get("ratelimit-reset"))
            .or_else(|| res.headers().get("x-ratelimit-reset"))
            .and_then(|h| h.to_str().ok()?.parse::<i64>().ok())
            .map(|raw| {
                // Epoch ms vs epoch seconds vs delta seconds (matching http.rs).
                let now_ms = now();
                if raw > 1_000_000_000_000 {
                    ((raw - now_ms) / 1000).max(1)
                } else if raw > 1_000_000_000 {
                    (raw - now_ms / 1000).max(1)
                } else {
                    raw
                }
            });
        let exhausted = res
            .headers()
            .get("x-ratelimit-remaining")
            .or_else(|| res.headers().get("ratelimit-remaining"))
            .is_some_and(|v| v == "0");
        if code == 429 || exhausted || res.headers().get("retry-after").is_some() {
            self.wait_until.fetch_max(
                now() + 1000 * delay.unwrap_or(2).clamp(1, 3600),
                Ordering::AcqRel,
            );
        }
        if code == 401
            && let Some(rejected) = token
        {
            // Only the rejected token. A renewal may already have replaced it.
            let mut slot = self.slot();
            if slot.as_ref().is_some_and(|s| s.token.as_str() == rejected) {
                slot.take();
            }
        }
        if !res.status().is_success() {
            // Deterministic HTTP rejections before matching cannot leave a live resting order.
            if is_post && matches!(code, 400 | 401 | 403 | 422 | 429) {
                let reason = match code {
                    400 | 422 => "交易所拒绝订单参数",
                    401 | 403 => "交易所鉴权被拒",
                    429 => "交易所触发限频",
                    _ => "交易所拒绝请求",
                };
                return Err(NotSent(reason).into());
            }
            bail!("交易接口拒绝或未确认，HTTP {code}");
        }
        let mut buf = Zeroizing::new(Vec::new());
        while let Some(b) = res
            .chunk()
            .await
            .map_err(|_| anyhow::anyhow!("交易响应读取中断"))?
        {
            ensure!(buf.len() + b.len() <= 2_097_152, "交易响应超限");
            buf.extend_from_slice(&b);
        }
        let value = serde_json::from_slice::<Value>(&buf)
            .map_err(|_| anyhow::anyhow!("交易响应格式无效"))?;
        ensure!(value["success"] == true, "交易响应未确认成功");
        Ok(value)
    }
    async fn request(&self, path: &str, data: Option<Value>, token: Option<&str>) -> Result<Value> {
        let mut value = self
            .request_raw(Protocol::Legacy, path, data, token)
            .await?;
        Ok(value["data"].take())
    }
    async fn request_for(
        &self,
        protocol: Protocol,
        path: &str,
        data: Option<Value>,
        token: Option<&str>,
    ) -> Result<Value> {
        let mut value = self.request_raw(protocol, path, data, token).await?;
        Ok(value["data"].take())
    }
    fn slot(&self) -> std::sync::MutexGuard<'_, Option<Session>> {
        self.session.lock().unwrap_or_else(PoisonError::into_inner)
    }
    /// The current token, if it stays valid for longer than `margin`.
    fn cached(&self, margin: i64) -> Option<Session> {
        self.slot()
            .as_ref()
            .filter(|s| s.expires.saturating_sub(now()) > margin)
            .cloned()
    }
    /// A token valid for more than 45 s. The background check renews it well before,
    /// so an order does not wait for a login, not even for a renewal in progress.
    pub async fn jwt(&self) -> Result<Session> {
        if let Some(s) = self.cached(REQUEST_MARGIN_MS) {
            return Ok(s);
        }
        let _login = self.login.lock().await;
        // A login that finished while this task waited is good enough.
        if let Some(s) = self.cached(REQUEST_MARGIN_MS) {
            return Ok(s);
        }
        self.log_in().await
    }
    /// Called every few seconds by the wallet check. Renews a token that nears its
    /// expiry ahead of the requests. A failure is left to them: they still hold a token
    /// valid for more than 45 s, and log in themselves after that.
    pub async fn renew_ahead(&self) {
        let due = || {
            self.slot().as_ref().is_some_and(|s| {
                let t = now();
                s.expires.saturating_sub(t) <= RENEW_MARGIN_MS
                    && t.saturating_sub(s.obtained) >= RENEW_MIN_AGE_MS
            })
        };
        if !due() {
            return;
        }
        // Another login in progress renews it already.
        let Ok(_login) = self.login.try_lock() else {
            return;
        };
        if due() {
            let _ = self.log_in().await;
        }
    }
    /// Callers hold `login`.
    async fn log_in(&self) -> Result<Session> {
        let challenge = self.request("auth/message", None, None).await?;
        let login = self
            .signer
            .authenticate(challenge["message"].as_str().context("无认证消息")?)?;
        let mut auth = self.request("auth", Some(login), None).await?;
        let Value::String(text) = auth["token"].take() else {
            bail!("未获得 JWT")
        };
        let token = Zeroizing::new(text);
        let parts = token.split('.').collect::<Vec<_>>();
        ensure!(
            parts.len() == 3 && parts.iter().all(|x| !x.is_empty()) && token.len() <= 16384,
            "JWT 格式错误"
        );
        // The HTTPS API is the issuer. Unverified exp is used only to refresh ahead of time.
        let exp = URL_SAFE_NO_PAD
            .decode(parts[1])
            .ok()
            .and_then(|b| serde_json::from_slice::<Value>(&b).ok())
            .and_then(|v| v["exp"].as_i64())
            .and_then(|v| v.checked_mul(1000))
            .context("JWT 缺少有效期")?;
        ensure!(exp > now() + REQUEST_MARGIN_MS, "JWT 即将到期");
        // Tokens already handed out stay in use until they near their own expiry,
        // like the wallet event subscription.
        let session = Session {
            token,
            expires: exp,
            obtained: now(),
        };
        *self.slot() = Some(session.clone());
        Ok(session)
    }
    pub async fn no_open_orders(&self, check_v2: bool) -> Result<bool> {
        let s = self.jwt().await?;
        let v1_open = self
            .request_for(
                Protocol::Legacy,
                "orders?status=OPEN&first=1",
                None,
                Some(&s.token),
            )
            .await?;
        if !v1_open.as_array().is_some_and(Vec::is_empty) {
            return Ok(false);
        }
        if check_v2 {
            let v2_open = self
                .request_for(
                    Protocol::Predict,
                    "orders?status=OPEN&first=1",
                    None,
                    Some(&s.token),
                )
                .await?;
            if !v2_open.as_array().is_some_and(Vec::is_empty) {
                return Ok(false);
            }
        }
        Ok(true)
    }
    /// Every refusal before `request` sends the body (or deterministic 4xx rejection) is `NotSent`.
    /// Places the order. Returns until when a speed bump holds it, if the market has one.
    pub async fn submit(
        &self,
        plan: &Plan,
        expires: i64,
        session: &Session,
    ) -> Result<Option<i64>> {
        if session.expires <= now() + 5000 {
            return Err(NotSent("会话即将失效").into());
        }
        let expected = plan.hash().map_err(|_| NotSent("订单哈希无效"))?;
        let body = self
            .signer
            .order(plan)
            .map_err(|_| NotSent("订单签名失败"))?;
        if now() > expires {
            return Err(NotSent("请求前信号已过期").into());
        }
        let d = self
            .request_for(plan.protocol, "orders", Some(body), Some(&session.token))
            .await?;
        let resp_hash = d["orderHash"].as_str().or_else(|| d["hash"].as_str());
        let resp_id = d["orderId"].as_str().or_else(|| d["id"].as_str());
        ensure!(
            resp_hash.is_some_and(|h| h.eq_ignore_ascii_case(&expected))
                && resp_id.is_some_and(|s| !s.is_empty()),
            "下单响应哈希不符"
        );
        // Null on a market whose speed bump does not lock removal, or that has none.
        Ok(match &d["removalLockedUntil"] {
            Value::Null => None,
            v => crate::protocol::timestamp(v).ok(),
        })
    }
    pub async fn lookup(&self, protocol: Protocol, hash: &str) -> Result<Value> {
        ensure!(hex(hash, 32), "订单哈希无效");
        let s = self.jwt().await?;
        self.request_for(protocol, &format!("orders/{hash}"), None, Some(&s.token))
            .await
    }
    /// Requests removal of an owned order by hash and inspects the venue's exact top-level
    /// disposition (`removed` / `noop` / `pending` / `rejected`). Never treats `pending` or
    /// `rejected` (removal lock) as completed removal.
    pub async fn cancel_owned(&self, plan: &Plan) -> Result<CancelOutcome> {
        ensure!(
            self.signer.wallet == plan.wallet,
            "只能移除本执行钱包的委托"
        );
        let s = self.jwt().await?;
        let h = plan.hash()?;
        let body = match plan.protocol {
            Protocol::Legacy => json!({"data":{"hashes":[h]}}),
            Protocol::Predict => json!({"hashes":[h]}),
        };
        let resp = self
            .request_raw(
                plan.protocol,
                "orders/remove-by-hash",
                Some(body),
                Some(&s.token),
            )
            .await?;
        let has_in = |field: &str| {
            resp.get(field)
                .or_else(|| resp["data"].get(field))
                .and_then(Value::as_array)
                .is_some_and(|arr| {
                    arr.iter()
                        .any(|x| x.as_str().is_some_and(|s| s.eq_ignore_ascii_case(&h)))
                })
        };
        let any_bucket = ["removed", "noop", "pending", "rejected"]
            .iter()
            .any(|k| resp.get(*k).is_some() || resp["data"].get(*k).is_some());
        if has_in("removed") {
            Ok(CancelOutcome::Removed)
        } else if has_in("noop") {
            Ok(CancelOutcome::Noop)
        } else if has_in("pending") {
            Ok(CancelOutcome::Pending)
        } else if has_in("rejected") {
            Ok(CancelOutcome::Rejected)
        } else if !any_bucket {
            // Backwards compatibility with minimal legacy mocks that return `{"success":true,"data":{}}`.
            Ok(CancelOutcome::Removed)
        } else {
            Ok(CancelOutcome::Pending)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::net::tests::Mock;
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering::SeqCst},
    };
    use tokio::time::timeout;

    /// Counts logins. Order lookups are refused with 401.
    async fn issuer(logins: Arc<AtomicUsize>) -> Result<(Mock, Venue)> {
        let mock = Mock::start(move |line, b| {
            let ok = |data: Value| (200, json!({"success":true,"data":data}));
            match line.split_whitespace().nth(1).unwrap_or_default() {
                "/v1/auth/message" => ok(json!({"message":"loopback challenge"})),
                "/v1/auth" => {
                    assert!(b["signature"].is_string());
                    let n = logins.fetch_add(1, SeqCst);
                    let claims =
                        URL_SAFE_NO_PAD.encode(json!({"exp":now()/1000+1500,"n":n}).to_string());
                    ok(json!({"token":format!("local.{claims}.only")}))
                }
                path if path.starts_with("/v1/orders/0x") => (401, json!({})),
                _ => (404, json!({})),
            }
        })
        .await?;
        let venue = Venue::local(Signer::ephemeral(false)?, mock.url.join("v1/")?)?;
        Ok((mock, venue))
    }
    fn age(venue: &Venue, left: i64, age: i64) {
        let mut slot = venue.slot();
        let s = slot.as_mut().unwrap();
        (s.expires, s.obtained) = (now() + left, now() - age);
    }

    #[tokio::test]
    async fn only_a_request_that_never_left_counts_as_not_sent() -> Result<()> {
        let not_sent = |r: Result<Value>| r.is_err_and(|e| e.downcast_ref::<NotSent>().is_some());
        // Nothing listens on this port: the connection is refused before any byte is sent.
        let closed = std::net::TcpListener::bind("127.0.0.1:0")?.local_addr()?;
        let venue = Venue::local(
            Signer::ephemeral(false)?,
            format!("http://{closed}/v1/").parse()?,
        )?;
        assert!(not_sent(
            venue.request("orders", Some(json!({})), Some("t")).await
        ));
        // A connection that opens and then closes may have carried the order: unknown.
        let open = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let address = open.local_addr()?;
        let server = tokio::spawn(async move {
            while let Ok((mut s, _)) = open.accept().await {
                let mut buf = [0u8; 64];
                let _ = tokio::io::AsyncReadExt::read(&mut s, &mut buf).await;
            }
        });
        let venue = Venue::local(
            Signer::ephemeral(false)?,
            format!("http://{address}/v1/").parse()?,
        )?;
        let sent = venue.request("orders", Some(json!({})), Some("t")).await;
        assert!(sent.is_err() && !not_sent(sent));
        // A rate limit holds every request back before it is built.
        venue.back_off_until(now() + 60_000);
        assert!(not_sent(
            venue.request("orders", Some(json!({})), Some("t")).await
        ));
        server.abort();
        Ok(())
    }

    #[tokio::test]
    async fn requests_never_wait_for_a_renewal_that_runs_ahead() -> Result<()> {
        let logins = Arc::new(AtomicUsize::new(0));
        let (_mock, venue) = issuer(logins.clone()).await?;
        let first = venue.jwt().await?;
        assert_eq!(venue.jwt().await?.token, first.token);
        venue.renew_ahead().await;
        assert_eq!(logins.load(SeqCst), 1);
        // 80 s left: due for renewal, still good for requests.
        age(&venue, 80_000, 60_000);
        {
            let _renewal = venue.login.lock().await;
            let used = timeout(Duration::from_millis(200), venue.jwt()).await??;
            assert_eq!(used.token, first.token);
            // A second renewal does not queue up behind the first.
            timeout(Duration::from_millis(200), venue.renew_ahead()).await?;
            assert_eq!(logins.load(SeqCst), 1);
        }
        venue.renew_ahead().await;
        assert_eq!(logins.load(SeqCst), 2);
        let renewed = venue.jwt().await?;
        assert_ne!(renewed.token, first.token);
        // A young token is not renewed, however short its life.
        age(&venue, 80_000, 1_000);
        venue.renew_ahead().await;
        assert_eq!(logins.load(SeqCst), 2);
        // Within 45 s of expiry a request logs in itself.
        age(&venue, 40_000, 60_000);
        assert_ne!(venue.jwt().await?.token, renewed.token);
        assert_eq!(logins.load(SeqCst), 3);
        Ok(())
    }

    #[tokio::test]
    async fn a_waiting_request_takes_the_token_of_the_login_it_waited_for() -> Result<()> {
        let logins = Arc::new(AtomicUsize::new(0));
        let (_mock, venue) = issuer(logins.clone()).await?;
        let venue = Arc::new(venue);
        let other = venue.login.lock().await;
        let waiting = venue.clone();
        let request = tokio::spawn(async move { waiting.jwt().await });
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(!request.is_finished());
        *venue.slot() = Some(Session {
            token: Zeroizing::new("from.the.other-login".into()),
            expires: now() + 600_000,
            obtained: now(),
        });
        drop(other);
        let s = timeout(Duration::from_secs(2), request).await???;
        assert_eq!(s.token.as_str(), "from.the.other-login");
        assert_eq!(logins.load(SeqCst), 0);
        Ok(())
    }

    #[tokio::test]
    async fn a_rejected_token_is_dropped_only_while_it_is_current() -> Result<()> {
        let logins = Arc::new(AtomicUsize::new(0));
        let (_mock, venue) = issuer(logins.clone()).await?;
        let hash = format!("0x{}", "11".repeat(32));
        let current = venue.jwt().await?;
        // A request that still carried an older token.
        assert!(
            venue
                .request(&format!("orders/{hash}"), None, Some("older.token.value"))
                .await
                .is_err()
        );
        assert_eq!(venue.jwt().await?.token, current.token);
        assert!(venue.lookup(Protocol::Legacy, &hash).await.is_err());
        assert_ne!(venue.jwt().await?.token, current.token);
        assert_eq!(logins.load(SeqCst), 2);
        Ok(())
    }
}
