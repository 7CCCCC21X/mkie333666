//! HTTP/1.1 upgrade with explicit RFC 6455 and RFC 7692 checks. yawc owns frame decoding.
use super::http::ws_client;
use anyhow::{Context, Result, ensure};
use base64::{Engine, engine::general_purpose::STANDARD};
use futures_util::SinkExt;
use reqwest::{Upgraded, header::*};
use serde_json::{Value, json};
use sha1::{Digest, Sha1};
use std::time::Duration;
use tokio::time::timeout;
use url::Url;
use yawc::{Frame, OpCode, Options, Role, WebSocket};

pub type Socket = WebSocket<Upgraded>;
pub(super) fn accept(key: &str) -> String {
    STANDARD.encode(Sha1::digest(format!(
        "{key}258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
    )))
}
fn valid_deflate_param(param: &str) -> bool {
    let p = param.trim();
    if matches!(
        p,
        "server_no_context_takeover" | "client_no_context_takeover" | "client_max_window_bits"
    ) {
        return true;
    }
    if let Some((k, v)) = p.split_once('=') {
        let k = k.trim();
        let v = v.trim().trim_matches('"');
        return matches!(k, "server_max_window_bits" | "client_max_window_bits")
            && v.parse::<u8>().is_ok_and(|bits| (8..=15).contains(&bits));
    }
    false
}
/// `api_key` goes in the `x-api-key` handshake header. Predict checks it there, once.
pub async fn connect(
    mut url: Url,
    compression_required: bool,
    api_key: Option<&HeaderValue>,
) -> Result<Socket> {
    let scheme = match url.scheme() {
        "wss" => "https",
        "ws" if cfg!(test) && url.host_str() == Some("127.0.0.1") => "http",
        _ => anyhow::bail!("WebSocket 必须使用 TLS"),
    };
    url.set_scheme(scheme)
        .map_err(|_| anyhow::anyhow!("WebSocket 协议无效"))?;
    let mut nonce = [0u8; 16];
    getrandom::getrandom(&mut nonce).map_err(|_| anyhow::anyhow!("握手随机数不可用"))?;
    let key = STANDARD.encode(nonce);
    let mut req = ws_client()?.get(url);
    if let Some(api_key) = api_key {
        req = req.header("x-api-key", api_key.clone());
    }
    let res = req
        .header(CONNECTION, "Upgrade")
        .header(UPGRADE, "websocket")
        .header(SEC_WEBSOCKET_KEY, &key)
        .header(SEC_WEBSOCKET_VERSION, "13")
        .header(
            SEC_WEBSOCKET_EXTENSIONS,
            "permessage-deflate; client_no_context_takeover; server_no_context_takeover",
        )
        .send()
        .await
        .map_err(|_| anyhow::anyhow!("WebSocket 握手失败"))?;
    let header = |k: HeaderName| {
        res.headers()
            .get(k)
            .and_then(|x| x.to_str().ok())
            .unwrap_or_default()
    };
    ensure!(
        res.status().as_u16() == 101
            && header(UPGRADE).eq_ignore_ascii_case("websocket")
            && header(CONNECTION)
                .split(',')
                .any(|s| s.trim().eq_ignore_ascii_case("upgrade"))
            && header(SEC_WEBSOCKET_ACCEPT) == accept(&key),
        "WebSocket 握手未通过核验"
    );
    let ext = header(SEC_WEBSOCKET_EXTENSIONS).to_string();
    let compressed = ext
        .split(';')
        .next()
        .is_some_and(|s| s.trim() == "permessage-deflate");
    ensure!(
        !compression_required || compressed,
        "Predict WS 未协商 permessage-deflate"
    );
    ensure!(
        ext.is_empty() || compressed && ext.split(';').skip(1).all(valid_deflate_param),
        "拒绝未知 WebSocket 扩展"
    );
    let io = res
        .upgrade()
        .await
        .map_err(|_| anyhow::anyhow!("连接升级失败"))?;
    let opts = Options::default()
        .with_balanced_compression()
        .with_limits(8 * 1024 * 1024, 16 * 1024 * 1024);
    Ok(WebSocket::from_stream_with_extensions(
        io,
        Role::Client,
        compressed.then_some(ext.as_str()),
        opts,
    )?)
}
// Library errors are English and can carry links. The reason shown to people says
// what happened in Chinese. The caller adds which node it was.
pub async fn send(ws: &mut Socket, v: Value) -> Result<()> {
    timeout(Duration::from_secs(5), ws.send(Frame::text(v.to_string())))
        .await
        .map_err(|_| anyhow::anyhow!("WebSocket 发送超时"))?
        .map_err(|_| anyhow::anyhow!("WebSocket 连接断开"))?;
    Ok(())
}
pub async fn next(ws: &mut Socket) -> Result<Value> {
    match next_or(ws, std::future::pending::<std::convert::Infallible>()).await? {
        Next::Message(v) => Ok(v),
        Next::Woken(never) => match never {},
    }
}
/// A message, or the output of the future that finished first.
pub enum Next<T> {
    Message(Value),
    Woken(T),
}
/// Reads like `next` until `wake` finishes. Only the wait for a frame gives way, never a
/// reply on its way out, so the connection stays usable afterwards. A heartbeat left
/// unanswered gets it closed by the server.
pub async fn next_or<T>(ws: &mut Socket, wake: impl Future<Output = T>) -> Result<Next<T>> {
    read(ws, wake, false).await
}
/// Like `next_or`, and an answer that refuses a request is a message like any other.
/// For a caller that asks for something a node may not offer, and can do without it: it
/// tells by the answer's id what was refused.
pub async fn next_any<T>(ws: &mut Socket, wake: impl Future<Output = T>) -> Result<Next<T>> {
    read(ws, wake, true).await
}
async fn read<T>(
    ws: &mut Socket,
    wake: impl Future<Output = T>,
    refusals: bool,
) -> Result<Next<T>> {
    tokio::pin!(wake);
    let mut pinged = false;
    loop {
        let read = tokio::select! {
            read = timeout(Duration::from_secs(15), ws.next_frame()) => read,
            woken = &mut wake => return Ok(Next::Woken(woken)),
        };
        let frame = match read {
            Ok(f) => f.map_err(|_| anyhow::anyhow!("WebSocket 连接断开"))?,
            Err(_) if !pinged => {
                pinged = true;
                timeout(Duration::from_secs(5), ws.send(Frame::ping(Vec::new())))
                    .await
                    .map_err(|_| anyhow::anyhow!("WebSocket 心跳超时"))?
                    .map_err(|_| anyhow::anyhow!("WebSocket 连接断开"))?;
                continue;
            }
            Err(_) => anyhow::bail!("WebSocket 心跳超时"),
        };
        pinged = false;
        match frame.opcode() {
            OpCode::Text | OpCode::Binary => {
                let msg: Value =
                    serde_json::from_slice(frame.payload()).context("WebSocket 消息格式无效")?;
                if msg["topic"] == "heartbeat" {
                    send(ws, json!({"method":"heartbeat","data":msg["data"]})).await?;
                    continue;
                }
                if msg["topic"] == "reconnect" || msg["type"] == "reconnect" {
                    anyhow::bail!("服务端通知即将断开重连");
                }
                ensure!(
                    refusals
                        || msg.get("error").is_none_or(Value::is_null) && msg["success"] != false,
                    "订阅被拒绝"
                );
                return Ok(Next::Message(msg));
            }
            OpCode::Close => anyhow::bail!("WebSocket 关闭"),
            _ => {}
        }
    }
}
