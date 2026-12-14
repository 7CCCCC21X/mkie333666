//! Authenticated Predict endpoints are physically absent from the default build.
//! No bearer token, challenge, signature or signed body is stored in the database.
use super::signing::{Plan, Signer};
use crate::{
    net::http::client,
    telegram::secret,
    units::{hex, now},
};
use anyhow::{Context, Result, bail, ensure};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use reqwest::{Client, header::HeaderValue};
use serde_json::{Value, json};
use std::{
    sync::atomic::{AtomicI64, Ordering},
    time::Duration,
};
use tokio::sync::Mutex;
use url::Url;
use zeroize::Zeroizing;

pub(super) struct Session {
    pub token: Zeroizing<String>,
    pub expires: i64,
}
pub(super) struct Venue {
    pub signer: Signer,
    client: Client,
    base: Url,
    api_key: HeaderValue,
    session: Mutex<Option<Session>>,
    wait_until: AtomicI64,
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
        Ok(Self {
            signer,
            client: client()?,
            base,
            api_key,
            session: Mutex::new(None),
            wait_until: AtomicI64::new(0),
        })
    }
    #[cfg(test)]
    pub fn local(signer: Signer, base: Url) -> Result<Self> {
        Self::build(signer, base, "offline-only")
    }
    /// No transport retries for side-effecting requests. Rate limits also block new orders.
    async fn request(&self, path: &str, data: Option<Value>, token: Option<&str>) -> Result<Value> {
        ensure!(
            now() >= self.wait_until.load(Ordering::Acquire),
            "交易接口退避中"
        );
        let url = self.base.join(path)?;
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
            .map_err(|_| anyhow::anyhow!("交易请求未确认"))?;
        let code = res.status().as_u16();
        let delay = res
            .headers()
            .get("retry-after")
            .and_then(|h| h.to_str().ok()?.parse::<i64>().ok());
        if code == 429
            || delay.is_some()
            || res
                .headers()
                .get("x-ratelimit-remaining")
                .is_some_and(|v| v == "0")
        {
            self.wait_until.fetch_max(
                now() + 1000 * delay.unwrap_or(2).clamp(1, 3600),
                Ordering::AcqRel,
            );
        }
        if code == 401 && token.is_some() {
            self.session.lock().await.take();
        }
        ensure!(
            res.status().is_success(),
            "交易接口拒绝或未确认，HTTP {code}"
        );
        let mut buf = Zeroizing::new(Vec::new());
        while let Some(b) = res
            .chunk()
            .await
            .map_err(|_| anyhow::anyhow!("交易响应读取中断"))?
        {
            ensure!(buf.len() + b.len() <= 2_097_152, "交易响应超限");
            buf.extend_from_slice(&b);
        }
        let mut value = serde_json::from_slice::<Value>(&buf)
            .map_err(|_| anyhow::anyhow!("交易响应格式无效"))?;
        ensure!(value["success"] == true, "交易响应未确认成功");
        Ok(value["data"].take())
    }
    pub async fn jwt(&self) -> Result<Session> {
        let mut guard = self.session.lock().await;
        if guard
            .as_ref()
            .is_none_or(|s| s.expires.saturating_sub(now()) <= 45000)
        {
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
            ensure!(exp > now() + 45000, "JWT 即将到期");
            *guard = Some(Session {
                token,
                expires: exp,
            });
        }
        let s = guard.as_ref().unwrap();
        Ok(Session {
            token: s.token.clone(),
            expires: s.expires,
        })
    }
    pub async fn no_open_orders(&self) -> Result<bool> {
        let s = self.jwt().await?;
        let open = self
            .request("orders?status=OPEN&first=1", None, Some(&s.token))
            .await?;
        Ok(open.as_array().is_some_and(Vec::is_empty))
    }
    pub async fn submit(&self, plan: &Plan, expires: i64, session: &Session) -> Result<()> {
        ensure!(session.expires > now() + 5000, "会话即将失效");
        let expected = plan.hash()?;
        let body = self.signer.order(plan)?;
        ensure!(now() <= expires, "请求前信号已过期");
        let d = self
            .request("orders", Some(body), Some(&session.token))
            .await?;
        ensure!(
            d["orderHash"]
                .as_str()
                .is_some_and(|h| h.eq_ignore_ascii_case(&expected))
                && d["orderId"].as_str().is_some_and(|s| !s.is_empty()),
            "下单响应哈希不符"
        );
        Ok(())
    }
    pub async fn lookup(&self, hash: &str) -> Result<Value> {
        ensure!(hex(hash, 32), "订单哈希无效");
        let s = self.jwt().await?;
        self.request(&format!("orders/{hash}"), None, Some(&s.token))
            .await
    }
    pub async fn cancel_owned(&self, plan: &Plan) -> Result<()> {
        ensure!(
            self.signer.wallet == plan.wallet,
            "只能移除本执行钱包的委托"
        );
        let s = self.jwt().await?;
        self.request(
            "orders/remove-by-hash",
            Some(json!({"data":{"hashes":[plan.hash()?]}})),
            Some(&s.token),
        )
        .await?;
        Ok(())
    }
}
