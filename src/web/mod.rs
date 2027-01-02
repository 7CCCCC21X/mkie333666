//! Web console: a dashboard of the ledger, the review of each day's rounds, pause and
//! emergency stop, the money limits, the follow list and the watched accounts, and resume
//! for a paper ledger only.
//!
//! It runs as its own process next to `run` and reads the same SQLite file, so a page can
//! never delay a fill decision and a fault here cannot stop the bot. Every API call needs the
//! access token. A request must name an allowed host, which defeats DNS rebinding, and a
//! control request must come from the console's own page as JSON. A change of the limits or
//! of whom the bot follows applies from the bot's next decision and is alerted on Telegram.
//! The token can therefore make the live bot follow any address: keep it like a key.
use crate::{
    config::{Config, Watchlist},
    db::{self, Control},
    follow::{self, Item},
    orders::{self, Portfolio},
    report, review,
    risk::{self, Refused, Risk, TotalLoss},
    telegram,
    units::{Amount, clip, now},
};
use anyhow::{Context, Result, ensure};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use http_body_util::{BodyExt, Full, Limited};
use hyper::{
    Method, Request, Response, StatusCode,
    body::{Bytes, Incoming},
    header::{self, HeaderMap, HeaderName, HeaderValue},
    http::uri::Authority,
    server::conn::http1,
    service::service_fn,
};
use hyper_util::rt::{TokioIo, TokioTimer};
use rusqlite::{Connection, TransactionBehavior};
use serde::Deserialize;
use serde_json::{Map, Value, json};
use sha3::{Digest, Sha3_256};
use std::{
    convert::Infallible,
    fs,
    future::Future,
    io::{ErrorKind, Read, Write},
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex, PoisonError,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::{
    net::TcpListener,
    sync::Semaphore,
    time::{sleep, timeout},
};

#[cfg(test)]
mod tests;

const INDEX: &str = include_str!("index.html");
const SCRIPT: &str = include_str!("app.js");
const STYLE: &str = include_str!("app.css");

/// A generated token is kept in the data directory under this name.
pub const TOKEN_FILE: &str = "web-token";
const TOKEN_LEN: std::ops::RangeInclusive<usize> = 16..=256;
const TOKEN_FILE_LIMIT: u64 = 4096;
/// Further connections are closed at once rather than queued.
const CONNECTIONS: usize = 32;
/// Also how long an idle kept-alive connection stays open.
const HEADER_TIMEOUT: Duration = Duration::from_secs(20);
const BODY_TIMEOUT: Duration = Duration::from_secs(10);
const BODY_LIMIT: usize = 1024;
/// Risk updates send both `base` and `limits` snapshots with optional execution settings.
const LIMITS_BODY_LIMIT: usize = 8192;
/// A follow change lists up to `follow::MOST_ITEMS` addresses, each with a name.
const FOLLOW_LIMIT: usize = 16 * 1024;
/// A connection is asked to close after this long. Longer than 2m avoids churn under Cloud Shell's proxy.
const LIFETIME: Duration = Duration::from_secs(300);
const DRAIN: Duration = Duration::from_secs(5);
/// A wrong token waits this long for its answer, which slows down guessing.
const DENIED: Duration = Duration::from_secs(1);
const DECISIONS: usize = 200;
const ALERTS: usize = 100;
/// Saved latency tests shown on the console.
const LATENCY_RUNS: usize = 30;
const CSP: &str = "default-src 'none'; script-src 'self'; style-src 'self'; img-src 'self' data:; connect-src 'self'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'";
const LOOPBACK: [&str; 3] = ["127.0.0.1", "localhost", "[::1]"];
/// Cloud Shell's web preview serves a port under a per-user name in this domain. Only Google
/// assigns those names, so allowing the whole domain cannot open the door to DNS rebinding.
/// It is the one domain `WEB_HOSTS` accepts as a whole, written with its leading dot.
pub const CLOUD_SHELL: &str = ".cloudshell.dev";

/// The refusal of a settings change while the bot is another build than this console.
const OTHER_BUILD: &str = "机器人运行的版本和控制台不一致（更新后还没有重启，或还没有启动过）。请先重启机器人换上同一版本（实盘：sudo bash live.sh start），再在这里修改。暂停和紧急停止不受影响";

/// Deterministic build + frontend asset version used to detect stale open browser tabs.
pub fn console_version() -> &'static str {
    static VER: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    VER.get_or_init(|| {
        let mut hasher = Sha3_256::new();
        hasher.update(env!("CARGO_PKG_VERSION").as_bytes());
        hasher.update(b":");
        hasher.update(crate::check::version().as_bytes());
        hasher.update(b":");
        hasher.update(INDEX.as_bytes());
        hasher.update(b":");
        hasher.update(SCRIPT.as_bytes());
        hasher.update(b":");
        hasher.update(STYLE.as_bytes());
        let sum = hasher.finalize();
        let hex: String = sum.iter().take(6).map(|b| format!("{b:02x}")).collect();
        format!("{}-{hex}", env!("CARGO_PKG_VERSION"))
    })
}

/// The access token, from WEB_TOKEN or WEB_TOKEN_FILE when either is set. Otherwise a random
/// token kept in the data directory, readable by the bot's account only. The path is returned
/// for a token that lives in that file.
pub fn token(dir: &Path) -> Result<(String, Option<PathBuf>)> {
    token_from(telegram::secret("WEB_TOKEN")?, dir)
}
fn token_from(given: Option<String>, dir: &Path) -> Result<(String, Option<PathBuf>)> {
    if let Some(token) = given {
        check_token(&token, "WEB_TOKEN")?;
        return Ok((token, None));
    }
    let path = dir.join(TOKEN_FILE);
    if path.exists() {
        let token = read_token(&path)?;
        check_token(&token, &path.display().to_string())
            .map_err(|e| e.context("删除该文件后重新启动会生成新令牌"))?;
        return Ok((token, Some(path)));
    }
    let mut seed = [0u8; 32];
    getrandom::getrandom(&mut seed).map_err(|_| anyhow::anyhow!("安全随机源不可用"))?;
    let token = URL_SAFE_NO_PAD.encode(seed);
    let mut nonce = [0u8; 8];
    getrandom::getrandom(&mut nonce).map_err(|_| anyhow::anyhow!("安全随机源不可用"))?;
    // Write to a 0600 temp file with an independent random suffix, fsync, and publish atomically
    // with `hard_link` so a crash never leaves a partial `web-token` and concurrent starts never overwrite.
    let tmp = dir.join(format!(
        ".{TOKEN_FILE}.tmp.{}.{}",
        std::process::id(),
        URL_SAFE_NO_PAD.encode(nonce)
    ));
    let mut options = fs::File::options();
    options.write(true).create_new(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    let write_res = (|| -> Result<()> {
        let mut file = options
            .open(&tmp)
            .with_context(|| format!("无法创建 {}", path.display()))?;
        file.write_all(format!("{token}\n").as_bytes())?;
        file.sync_all()?;
        Ok(())
    })();
    if let Err(e) = write_res {
        let _ = fs::remove_file(&tmp);
        return Err(e);
    }
    let link_res = fs::hard_link(&tmp, &path);
    let _ = fs::remove_file(&tmp);
    match link_res {
        Ok(()) => Ok((token, Some(path))),
        Err(e) if e.kind() == ErrorKind::AlreadyExists => {
            let token = read_token(&path)?;
            check_token(&token, &path.display().to_string())
                .map_err(|e| e.context("删除该文件后重新启动会生成新令牌"))?;
            Ok((token, Some(path)))
        }
        Err(e) => Err(e).with_context(|| format!("无法创建 {}", path.display())),
    }
}
/// Like the execution key: a link is refused, and every check applies to the file that was
/// opened, so a path swapped for another file after the first look is refused too.
fn read_token(path: &Path) -> Result<String> {
    let shown = path.display();
    let named = fs::symlink_metadata(path)?;
    ensure!(named.file_type().is_file(), "{shown} 不是普通文件");
    let opened = fs::File::open(path).with_context(|| format!("{shown} 不可读"))?;
    let meta = opened.metadata()?;
    ensure!(meta.is_file(), "{shown} 不是普通文件");
    #[cfg(unix)]
    {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};
        ensure!(
            (meta.dev(), meta.ino()) == (named.dev(), named.ino()),
            "{shown} 在读取时被替换"
        );
        ensure!(
            meta.permissions().mode() & 0o077 == 0,
            "{shown} 权限过宽，请执行 chmod 600 {shown}"
        );
    }
    let mut text = String::new();
    opened
        .take(TOKEN_FILE_LIMIT + 1)
        .read_to_string(&mut text)
        .with_context(|| format!("{shown} 不可读"))?;
    ensure!(
        text.len() as u64 <= TOKEN_FILE_LIMIT,
        "{shown} 超过 {TOKEN_FILE_LIMIT} 字节"
    );
    Ok(text.trim().to_owned())
}
fn check_token(token: &str, source: &str) -> Result<()> {
    ensure!(
        TOKEN_LEN.contains(&token.len()) && token.bytes().all(|b| b.is_ascii_graphic()),
        "{source} 须为 16 至 256 个可见 ASCII 字符"
    );
    Ok(())
}

/// Host names besides the loopback ones under which the console may be reached, such as the
/// name of a reverse proxy. Comma-separated, without a port. `.cloudshell.dev` allows every
/// name in that domain, for Cloud Shell's web preview.
pub fn extra_hosts(text: &str) -> Result<Vec<String>> {
    text.split(',')
        .map(str::trim)
        .filter(|h| !h.is_empty())
        .map(|h| {
            let host = h.to_ascii_lowercase();
            if host.starts_with('.') {
                ensure!(
                    host == CLOUD_SHELL,
                    "WEB_HOSTS 里整个域名只接受 {CLOUD_SHELL}"
                );
                return Ok(host);
            }
            ensure!(
                host.bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"-.:[]".contains(&b))
                    && host.parse::<Authority>().is_ok_and(|a| a.host() == host),
                "WEB_HOSTS 只接受逗号分隔的主机名或 IP，不带端口"
            );
            Ok(host)
        })
        .collect()
}
/// The address to show for a listener. A wildcard listener is shown as the loopback address.
pub fn shown(addr: SocketAddr) -> SocketAddr {
    match addr.ip() {
        IpAddr::V4(ip) if ip.is_unspecified() => (Ipv4Addr::LOCALHOST, addr.port()).into(),
        IpAddr::V6(ip) if ip.is_unspecified() => (Ipv6Addr::LOCALHOST, addr.port()).into(),
        _ => addr,
    }
}

/// Only a digest of the token is kept. Comparing digests in full says nothing about the token.
struct Token([u8; 32]);
impl Token {
    fn new(token: &str) -> Self {
        Self(Sha3_256::digest(token.as_bytes()).into())
    }
    fn accepts(&self, given: &[u8]) -> bool {
        let digest: [u8; 32] = Sha3_256::digest(given).into();
        digest
            .iter()
            .zip(&self.0)
            .fold(0, |acc, (a, b)| acc | (a ^ b))
            == 0
    }
}

#[derive(Clone, Copy)]
enum View {
    Overview,
    Positions,
    Decisions {
        limit: usize,
        before: Option<i64>,
    },
    Alerts,
    Watch,
    Latency,
    Quality,
    /// A Beijing day, today when none is given.
    Review(Option<i64>),
    Shares(Option<i64>),
    /// The last so many hours.
    Race(i64),
}
type Reply = Response<Full<Bytes>>;

/// Parses `/api/decisions?before=<rowid>&limit=<1..=500>`.
fn decisions_query(query: Option<&str>) -> Result<(usize, Option<i64>), Reply> {
    let mut limit = DECISIONS;
    let mut before = None;
    let Some(query) = query.filter(|q| !q.is_empty()) else {
        return Ok((limit, before));
    };
    for part in query.split('&') {
        if part.is_empty() {
            continue;
        }
        let Some((k, v)) = part.split_once('=') else {
            return Err(error(StatusCode::BAD_REQUEST, "决策分页查询参数无效"));
        };
        match k {
            "before" => {
                let id = v
                    .parse::<i64>()
                    .ok()
                    .filter(|&n| n > 0)
                    .ok_or_else(|| error(StatusCode::BAD_REQUEST, "before 参数须为正整数"))?;
                before = Some(id);
            }
            "limit" => {
                let n = v
                    .parse::<usize>()
                    .ok()
                    .filter(|&n| (1..=500).contains(&n))
                    .ok_or_else(|| {
                        error(StatusCode::BAD_REQUEST, "limit 参数须在 1 到 500 之间")
                    })?;
                limit = n;
            }
            _ => return Err(error(StatusCode::BAD_REQUEST, "不支持的分页查询参数")),
        }
    }
    Ok((limit, before))
}

/// The day `/api/review?day=2026-12-18` asks for. No query means today.
fn review_day(query: Option<&str>) -> Result<Option<i64>, Reply> {
    let Some(query) = query.filter(|q| !q.is_empty()) else {
        return Ok(None);
    };
    query
        .strip_prefix("day=")
        .and_then(review::parse_day)
        .map(Some)
        .ok_or_else(|| error(StatusCode::BAD_REQUEST, "日期格式应为 2026-12-18"))
}

/// `hours=24`: how far back 谁跟得快 looks. A day without it.
fn race_hours(query: Option<&str>) -> Result<i64, Reply> {
    let Some(query) = query.filter(|q| !q.is_empty()) else {
        return Ok(24);
    };
    query
        .strip_prefix("hours=")
        .and_then(|n| n.parse().ok())
        .filter(|n| (1..=crate::race::MOST_HOURS).contains(n))
        .ok_or_else(|| error(StatusCode::BAD_REQUEST, "小时数应为 1 到 168"))
}

/// A change of the money limits. `base` is what the page showed when the form opened.
/// With `check`, nothing is saved: the reply lists what would change.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct LimitsChange {
    base: Risk,
    limits: Risk,
    #[serde(default)]
    check: bool,
}

/// Turns automatic following of new associated accounts on or off.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AutoChange {
    on: bool,
}

/// A change of the follow list and the watched accounts from the cluster page. With `check`,
/// nothing is saved: the reply says what saving would do to each address.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FollowChange {
    items: Vec<Item>,
    #[serde(default)]
    check: bool,
    #[serde(default)]
    revision: Option<String>,
}

/// Adds funding wallets, or with `remove` takes them off the list. With `check`, nothing is
/// saved: the reply says what saving would do to each address.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FundersChange {
    items: Vec<FunderItem>,
    #[serde(default)]
    remove: bool,
    #[serde(default)]
    check: bool,
    #[serde(default)]
    revision: Option<String>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FunderItem {
    address: String,
    #[serde(default)]
    name: String,
}

/// Adds accounts on Polymarket or changes how they are followed, or with `remove` takes them
/// off the list. They come as the text the person typed: addresses or links to their page,
/// each with a name if there is one. With `check`, nothing is saved: the reply says what
/// saving would do to each.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PolyChange {
    text: String,
    #[serde(default)]
    follow: bool,
    #[serde(default)]
    remove: bool,
    #[serde(default)]
    check: bool,
    #[serde(default)]
    revision: Option<String>,
}

/// Sets or clears independent risk overrides for one watched wallet.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WalletRuleChange {
    wallet: String,
    #[serde(default)]
    rule: Option<risk::WalletRule>,
    #[serde(default)]
    revision: Option<String>,
    #[serde(default)]
    global_risk_revision: Option<String>,
}

/// What a change to one wallet's settings was decided on: the rules of single wallets, and the
/// limits that apply wherever a wallet has none. A page that leaves one out is too old.
fn decided_on(rules: Option<&str>, limits: Option<&str>) -> std::result::Result<String, Reply> {
    let [rules, limits] = [rules, limits].map(|r| r.unwrap_or("").trim());
    if rules.contains(':') {
        return Ok(rules.to_owned());
    }
    if rules.is_empty() || limits.is_empty() {
        return Err(error(
            StatusCode::CONFLICT,
            "缺少风控版本号，页面可能来自旧版本，请刷新页面后再保存",
        ));
    }
    Ok(format!("{rules}:{limits}"))
}

/// Previews (`check: true`) or saves (`check: false`) a ratio-only change for one watched wallet,
/// preserving all other independent `WalletRule` overrides and NEVER placing automatic orders.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WalletRatioChange {
    wallet: String,
    #[serde(default)]
    ratio: Option<crate::units::Amount>,
    #[serde(default)]
    clear_ratio: bool,
    #[serde(default)]
    effective_mode: Option<String>,
    #[serde(default)]
    check: bool,
    #[serde(default)]
    revision: Option<String>,
    #[serde(default)]
    global_risk_revision: Option<String>,
}

/// Mutes or unmutes watched accounts while keeping automatic cluster discovery active.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct MuteChange {
    addresses: Vec<String>,
    mute: bool,
    #[serde(default)]
    revision: Option<String>,
}

/// Deletes or restores watched accounts with optimistic concurrency verification.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AccountAddressesChange {
    addresses: Vec<String>,
    #[serde(default)]
    revision: Option<String>,
    #[serde(default)]
    wallet_rules_revision: Option<String>,
}

/// Manually wakes or refreshes a watched wallet into Priority verification without touching
/// follow permissions or risk limits.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WakeChange {
    address: String,
    #[serde(default)]
    refresh: bool,
}

/// Updates smart-dormancy monitoring parameters (or toggles the master switch off to restore
/// full legacy monitoring across all wallets).
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TierConfigChange {
    config: crate::tier::TierConfig,
}

/// Opt-in manual takeover for a `waiting_new_round` TargetNetPosition entry.
/// `check: true` returns a read-only preview without mutating DB; `check: false` commits
/// only when the preview snapshot token, session, round, risk version, and TTL match (A07).
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TakeoverChange {
    market: String,
    wallet: String,
    dir: crate::protocol::Direction,
    #[serde(default = "default_takeover_mode")]
    mode: String,
    #[serde(default)]
    check: bool,
    #[serde(default)]
    snapshot_token: Option<String>,
    #[serde(default)]
    round_id: Option<u32>,
    #[serde(default)]
    preview_ms: Option<i64>,
    #[serde(default)]
    expires_ms: Option<i64>,
    #[serde(default)]
    target_qty: Option<crate::units::Amount>,
    #[serde(default)]
    our_qty: Option<crate::units::Amount>,
    #[serde(default)]
    ratio: Option<crate::units::Amount>,
    #[serde(default)]
    risk_version: Option<u64>,
}

fn default_takeover_mode() -> String {
    "future_only".to_owned()
}

struct ReviewCache {
    day: Option<i64>,
    today: i64,
    running: bool,
    minute_bucket: i64,
    stamp: review::StatsStamp,
    value: Value,
}
struct PerfCache {
    today: i64,
    minute_bucket: i64,
    stamp: review::StatsStamp,
    value: Value,
}
struct QualityCache {
    today: i64,
    bucket: i64,
    stamp: review::QualityStamp,
    value: Value,
}
/// 份额核对 of a day reads every fill of it again, and each new one changes what it says.
/// It is worked out at most once a minute, whatever fills come in between. A change that a
/// person made shows at once, from wherever it was made.
struct SharesCache {
    day: Option<i64>,
    minute_bucket: i64,
    settings: review::SettingsStamp,
    value: Value,
}
/// The same for 谁跟得快, which reads the fills of all watched accounts.
struct RaceCache {
    hours: i64,
    minute_bucket: i64,
    settings: review::SettingsStamp,
    value: Value,
}
/// Sliding-window metrics (24h/7d rankings and active market-lock expiry) refresh at most once
/// per minute when no trading/control/settlement data changed, avoiding cache churn on the
/// daemon's 4-second heartbeat writes.
const WINDOW_BUCKET_MS: i64 = 60_000;
/// DB health telemetry & `/api/quality` time-window bucket (5 minutes) so heavy aggregates
/// stay warm and never stall interactive tabs.
const HEALTH_BUCKET_MS: i64 = 300_000;
const READER_POOL_SIZE: usize = 3;

fn open_console_reader(path: &Path) -> Result<Connection> {
    let reader = db::open(path)?;
    reader.pragma_update(None, "query_only", true)?;
    let _ = reader.execute_batch("PRAGMA cache_size=-32768;");
    Ok(reader)
}

pub struct App {
    cfg: Config,
    w: Watchlist,
    live: bool,
    /// The commit this console was built from, to compare with the bot's.
    build: &'static str,
    token: Token,
    hosts: Vec<String>,
    /// Fast read pool (`query_only=ON`) so concurrent tabs and overview polling never serialize
    /// behind one mutex.
    readers: Vec<Mutex<Connection>>,
    next_reader: AtomicUsize,
    /// Dedicated read connection for `/api/quality` and `/api/shares` so heavy historical
    /// attribution never blocks `/api/overview`, `/api/review`, `/api/positions`, or `/api/watch`.
    quality_reader: Mutex<Connection>,
    writer: Mutex<Connection>,
    review_cache: Mutex<Option<ReviewCache>>,
    review_build: Mutex<()>,
    perf_cache: Mutex<Option<PerfCache>>,
    quality_cache: Mutex<Option<QualityCache>>,
    shares_cache: Mutex<Option<SharesCache>>,
    race_cache: Mutex<Option<RaceCache>>,
    raw_pnl_cache: Mutex<Option<review::RawTargetPnlCache>>,
    db_health_cache: Mutex<Option<(i64, Value)>>,
}
impl App {
    pub fn new(
        path: &Path,
        cfg: Config,
        w: Watchlist,
        live: bool,
        token: &str,
        bind: SocketAddr,
        extra: Vec<String>,
    ) -> Result<Arc<Self>> {
        check_token(token, "令牌")?;
        let mut readers = Vec::with_capacity(READER_POOL_SIZE);
        for _ in 0..READER_POOL_SIZE {
            readers.push(Mutex::new(open_console_reader(path)?));
        }
        let quality_reader = open_console_reader(path)?;
        let writer = db::open(path)?;
        let mut hosts = LOOPBACK.map(String::from).to_vec();
        // A bound address typed as an IP is safe to allow. Rebinding needs a domain name.
        let ip = bind.ip();
        if !ip.is_unspecified() && !ip.is_loopback() {
            hosts.push(match ip {
                IpAddr::V4(ip) => ip.to_string(),
                IpAddr::V6(ip) => format!("[{ip}]"),
            });
        }
        hosts.extend(extra);
        Ok(Arc::new(Self {
            cfg,
            w,
            live,
            build: crate::check::version(),
            token: Token::new(token),
            hosts,
            readers,
            next_reader: AtomicUsize::new(0),
            quality_reader: Mutex::new(quality_reader),
            writer: Mutex::new(writer),
            review_cache: Mutex::new(None),
            review_build: Mutex::new(()),
            perf_cache: Mutex::new(None),
            quality_cache: Mutex::new(None),
            shares_cache: Mutex::new(None),
            race_cache: Mutex::new(None),
            raw_pnl_cache: Mutex::new(None),
            db_health_cache: Mutex::new(None),
        }))
    }
    fn same_build(&self) -> Result<bool> {
        crate::check::same_build(&self.lock_reader(), self.build)
    }
    fn lock_reader(&self) -> std::sync::MutexGuard<'_, Connection> {
        let start = self.next_reader.fetch_add(1, Ordering::Relaxed) % self.readers.len();
        for offset in 0..self.readers.len() {
            let idx = (start + offset) % self.readers.len();
            match self.readers[idx].try_lock() {
                Ok(g) => return g,
                Err(std::sync::TryLockError::Poisoned(p)) => return p.into_inner(),
                Err(std::sync::TryLockError::WouldBlock) => continue,
            }
        }
        self.readers[start]
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }
    fn clear_caches(&self) {
        *self
            .review_cache
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = None;
        *self
            .perf_cache
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = None;
        *self
            .quality_cache
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = None;
        *self
            .shares_cache
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = None;
        *self
            .race_cache
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = None;
        *self
            .db_health_cache
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = None;
    }
    fn host_allowed(&self, value: &str) -> bool {
        !value.contains('@')
            && value.parse::<Authority>().is_ok_and(|a| {
                let host = a.host().to_ascii_lowercase();
                self.hosts.iter().any(|allowed| {
                    *allowed == host
                        || (allowed == CLOUD_SHELL
                            && host
                                .strip_suffix(CLOUD_SHELL)
                                .is_some_and(|name| !name.is_empty() && !name.ends_with('.')))
                })
            })
    }
    /// The page sends the token in a header of its own, which a proxy in front, such as
    /// Cloud Shell's web preview, has no reason to read or replace. Without that header,
    /// `Authorization: Bearer` is accepted, for scripts.
    fn authorized(&self, h: &HeaderMap) -> bool {
        match single(h, &HeaderName::from_static("x-console-token")) {
            Ok(Some(token)) => self.token.accepts(token.as_bytes()),
            Ok(None) => match single(h, &header::AUTHORIZATION) {
                Ok(Some(value)) => value.split_once(' ').is_some_and(|(scheme, token)| {
                    scheme.eq_ignore_ascii_case("bearer") && self.token.accepts(token.as_bytes())
                }),
                _ => false,
            },
            Err(()) => false,
        }
    }
    /// Checks that apply to every request. `None` lets the request through.
    fn screen(&self, req: &Request<Incoming>) -> Option<Reply> {
        if !matches!(*req.method(), Method::GET | Method::POST) {
            return Some(not_allowed("GET, POST"));
        }
        let uri = req.uri();
        if uri.scheme().is_some() || uri.authority().is_some() || !uri.path().starts_with('/') {
            return Some(error(StatusCode::BAD_REQUEST, "请求格式无效"));
        }
        let h = req.headers();
        if !matches!(single(h, &header::HOST), Ok(Some(host)) if self.host_allowed(host)) {
            return Some(error(StatusCode::MISDIRECTED_REQUEST, "主机名不在允许范围"));
        }
        if h.contains_key(header::TRANSFER_ENCODING) {
            return Some(error(StatusCode::BAD_REQUEST, "不接受分块请求体"));
        }
        match single(h, &header::CONTENT_LENGTH).map(|v| v.map(str::parse::<u64>)) {
            Ok(None) => None,
            Ok(Some(Ok(n))) if n <= limit(uri.path()) as u64 => None,
            Ok(Some(Ok(_))) => Some(error(StatusCode::PAYLOAD_TOO_LARGE, "请求体过大")),
            _ => Some(error(StatusCode::BAD_REQUEST, "请求格式无效")),
        }
    }
    async fn handle(self: Arc<Self>, req: Request<Incoming>) -> Result<Reply, Infallible> {
        let mut reply = match self.route(req).await {
            Ok(reply) => reply,
            Err(e) => {
                // Details stay in the server log. They can name local files.
                eprintln!("网页控制台请求失败：{e:#}");
                error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "服务器内部错误，详情见服务端日志",
                )
            }
        };
        let h = reply.headers_mut();
        for (name, value) in [
            ("content-security-policy", CSP),
            ("x-content-type-options", "nosniff"),
            ("x-frame-options", "DENY"),
            ("referrer-policy", "no-referrer"),
            ("cache-control", "no-store"),
            ("cross-origin-opener-policy", "same-origin"),
            ("cross-origin-resource-policy", "same-origin"),
        ] {
            h.insert(
                HeaderName::from_static(name),
                HeaderValue::from_static(value),
            );
        }
        if let Ok(v) = HeaderValue::from_str(console_version()) {
            h.insert(HeaderName::from_static("x-console-version"), v);
        }
        Ok(reply)
    }
    async fn route(self: Arc<Self>, req: Request<Incoming>) -> Result<Reply> {
        if let Some(reply) = self.screen(&req) {
            return Ok(reply);
        }
        let get = req.method() == Method::GET;
        let path = req.uri().path().to_owned();
        if !path.starts_with("/api/") {
            return Ok(match path.as_str() {
                "/" if !get => not_allowed("GET"),
                "/" => {
                    let rendered = INDEX.replace("__CONSOLE_VERSION__", console_version());
                    reply(StatusCode::OK, "text/html; charset=utf-8", rendered.into())
                }
                "/app.js" if !get => not_allowed("GET"),
                "/app.js" => reply(
                    StatusCode::OK,
                    "text/javascript; charset=utf-8",
                    Bytes::from_static(SCRIPT.as_bytes()),
                ),
                "/app.css" if !get => not_allowed("GET"),
                "/app.css" => reply(
                    StatusCode::OK,
                    "text/css; charset=utf-8",
                    Bytes::from_static(STYLE.as_bytes()),
                ),
                _ => error(StatusCode::NOT_FOUND, "页面不存在"),
            });
        }
        if !self.authorized(req.headers()) {
            sleep(DENIED).await;
            return Ok(error(StatusCode::UNAUTHORIZED, "令牌无效或缺失"));
        }
        // Reject stale browser tabs on write endpoints if they declare an older X-Console-Version,
        // and reject duplicate X-Console-Version headers (400) so proxies cannot smuggle mismatches.
        // Pause and emergency stop carry no settings and can only stop trading, so a page
        // left open across an update must still be able to send them.
        let stops = matches!(
            path.as_str(),
            "/api/control/pause" | "/api/control/emergency"
        );
        if !get {
            match single(req.headers(), &HeaderName::from_static("x-console-version")) {
                Ok(Some(client_ver))
                    if !stops && !client_ver.is_empty() && client_ver != console_version() =>
                {
                    return Ok(error(
                        StatusCode::CONFLICT,
                        "控制台已更新，请刷新页面后再保存（当前页面版本已过期）",
                    ));
                }
                Err(()) => {
                    return Ok(error(
                        StatusCode::BAD_REQUEST,
                        "请求包含重复的 X-Console-Version 头",
                    ));
                }
                _ => {}
            }
        }
        // The bot that last started on this ledger may be another build, most often because
        // the images were updated and only the console restarted. Stopping is the one request
        // every build understands.
        if !get && !stops {
            let app = self.clone();
            if !tokio::task::spawn_blocking(move || app.same_build()).await?? {
                return Ok(error(StatusCode::CONFLICT, OTHER_BUILD));
            }
        }
        let view = match path.as_str() {
            "/api/overview" => View::Overview,
            "/api/positions" => View::Positions,
            "/api/decisions" => match decisions_query(req.uri().query()) {
                Ok((limit, before)) => View::Decisions { limit, before },
                Err(reply) => return Ok(reply),
            },
            "/api/alerts" => View::Alerts,
            "/api/watch" => View::Watch,
            "/api/latency" => View::Latency,
            "/api/quality" => View::Quality,
            "/api/review" => match review_day(req.uri().query()) {
                Ok(day) => View::Review(day),
                Err(reply) => return Ok(reply),
            },
            "/api/race" => match race_hours(req.uri().query()) {
                Ok(hours) => View::Race(hours),
                Err(reply) => return Ok(reply),
            },
            "/api/shares" => match review_day(req.uri().query()) {
                Ok(day) => View::Shares(day),
                Err(reply) => return Ok(reply),
            },
            "/api/limits" => {
                if get {
                    return Ok(not_allowed("POST"));
                }
                return self.limits(req).await;
            }
            "/api/follow" => {
                if get {
                    return Ok(not_allowed("POST"));
                }
                return self.follow(req).await;
            }
            "/api/follow-auto" => {
                if get {
                    return Ok(not_allowed("POST"));
                }
                return self.follow_auto(req).await;
            }
            "/api/funders" => {
                if get {
                    return Ok(not_allowed("POST"));
                }
                return self.funders(req).await;
            }
            "/api/poly" => {
                if get {
                    return Ok(not_allowed("POST"));
                }
                return self.poly(req).await;
            }
            "/api/wallet-rule" => {
                if get {
                    return Ok(not_allowed("POST"));
                }
                return self.wallet_rule(req).await;
            }
            "/api/wallet-ratio" => {
                if get {
                    return Ok(not_allowed("POST"));
                }
                return self.wallet_ratio(req).await;
            }
            "/api/mute" => {
                if get {
                    return Ok(not_allowed("POST"));
                }
                return self.mute(req).await;
            }
            "/api/delete-accounts" => {
                if get {
                    return Ok(not_allowed("POST"));
                }
                return self.delete_accounts(req).await;
            }
            "/api/restore-accounts" => {
                if get {
                    return Ok(not_allowed("POST"));
                }
                return self.restore_accounts(req).await;
            }
            "/api/wake" => {
                if get {
                    return Ok(not_allowed("POST"));
                }
                return self.wake(req).await;
            }
            "/api/monitor-tier" => {
                if get {
                    return Ok(not_allowed("POST"));
                }
                return self.monitor_tier(req).await;
            }
            "/api/takeover" => {
                if get {
                    return Ok(not_allowed("POST"));
                }
                return self.takeover(req).await;
            }
            _ => {
                let action = match path.as_str() {
                    "/api/control/pause" => Control::Pause,
                    "/api/control/emergency" => Control::Emergency,
                    "/api/control/resume" => Control::Resume,
                    _ => return Ok(error(StatusCode::NOT_FOUND, "接口不存在")),
                };
                if get {
                    return Ok(not_allowed("POST"));
                }
                return self.control(req, action).await;
            }
        };
        if !get {
            return Ok(not_allowed("GET"));
        }
        let if_none_match = req
            .headers()
            .get(header::IF_NONE_MATCH)
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned);
        let app = self.clone();
        let (value, page_meta) = tokio::task::spawn_blocking(move || {
            let mut conn = if matches!(view, View::Quality | View::Shares(_) | View::Race(_)) {
                app.quality_reader
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
            } else {
                app.lock_reader()
            };
            let c = conn.transaction_with_behavior(TransactionBehavior::Deferred)?;
            let mut meta: Option<(i64, bool, Option<i64>)> = None;
            let val = match view {
                View::Overview => {
                    let t = now();
                    let today = crate::units::beijing_day(t);
                    let bucket = t.div_euclid(WINDOW_BUCKET_MS);
                    let health_bucket = t.div_euclid(HEALTH_BUCKET_MS);
                    let stamp = review::StatsStamp::load(&c)?;
                    let cached = {
                        let guard = app
                            .perf_cache
                            .lock()
                            .unwrap_or_else(PoisonError::into_inner);
                        guard
                            .as_ref()
                            .filter(|hit| {
                                hit.today == today
                                    && hit.minute_bucket == bucket
                                    && hit.stamp == stamp
                            })
                            .map(|hit| hit.value.clone())
                    };
                    let perf = match cached {
                        Some(v) => v,
                        None => {
                            let computed = review::overview_summary(&c, &app.cfg, &app.w, t)?;
                            *app.perf_cache
                                .lock()
                                .unwrap_or_else(PoisonError::into_inner) = Some(PerfCache {
                                today,
                                minute_bucket: bucket,
                                stamp,
                                value: computed.clone(),
                            });
                            computed
                        }
                    };
                    let db_health = {
                        let guard = app
                            .db_health_cache
                            .lock()
                            .unwrap_or_else(PoisonError::into_inner);
                        guard
                            .as_ref()
                            .filter(|(b, _)| *b == health_bucket)
                            .map(|(_, v)| v.clone())
                    };
                    let db_health = match db_health {
                        Some(v) => v,
                        None => {
                            let computed = db::health_stats(&c, t)?;
                            *app.db_health_cache
                                .lock()
                                .unwrap_or_else(PoisonError::into_inner) =
                                Some((health_bucket, computed.clone()));
                            computed
                        }
                    };
                    report::overview_with_cached(&c, &app.cfg, &app.w, Some(perf), Some(db_health))?
                }
                View::Positions => report::positions(&c, &app.cfg, &app.w)?,
                View::Decisions { limit, before } => {
                    let (rows, total, has_more, next_before) =
                        report::decisions_page(&c, &app.w, limit, before)?;
                    meta = Some((total, has_more, next_before));
                    rows
                }
                View::Alerts => report::alerts(&c, ALERTS)?,
                View::Watch => report::watch(&c, &app.cfg, &app.w)?,
                View::Latency => report::latency(&c, &app.w, LATENCY_RUNS, DECISIONS)?,
                View::Quality => {
                    let t = now();
                    let today = crate::units::beijing_day(t);
                    let bucket = t.div_euclid(HEALTH_BUCKET_MS);
                    let stamp = review::QualityStamp::load(&c)?;
                    let cached = {
                        let guard = app
                            .quality_cache
                            .lock()
                            .unwrap_or_else(PoisonError::into_inner);
                        guard
                            .as_ref()
                            .filter(|hit| {
                                hit.today == today && hit.bucket == bucket && hit.stamp == stamp
                            })
                            .map(|hit| hit.value.clone())
                    };
                    match cached {
                        Some(v) => v,
                        None => {
                            let mut raw_slot = app
                                .raw_pnl_cache
                                .lock()
                                .unwrap_or_else(PoisonError::into_inner);
                            let computed = review::quality_report_cached(
                                &c,
                                &app.cfg,
                                &app.w,
                                t,
                                Some(&mut *raw_slot),
                            )?;
                            drop(raw_slot);
                            *app.quality_cache
                                .lock()
                                .unwrap_or_else(PoisonError::into_inner) = Some(QualityCache {
                                today,
                                bucket,
                                stamp,
                                value: computed.clone(),
                            });
                            computed
                        }
                    }
                }
                View::Shares(day) => {
                    let t = now();
                    let minute_bucket = t.div_euclid(WINDOW_BUCKET_MS);
                    let settings = review::SettingsStamp::load(&c)?;
                    let mut slot = app
                        .shares_cache
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner);
                    match slot.as_ref().filter(|hit| {
                        hit.day == day
                            && hit.minute_bucket == minute_bucket
                            && hit.settings == settings
                    }) {
                        Some(hit) => hit.value.clone(),
                        None => {
                            let value = review::shares_view(&c, &app.cfg, &app.w, day, t)?;
                            *slot = Some(SharesCache {
                                day,
                                minute_bucket,
                                settings,
                                value: value.clone(),
                            });
                            value
                        }
                    }
                }
                View::Race(hours) => {
                    let t = now();
                    let minute_bucket = t.div_euclid(WINDOW_BUCKET_MS);
                    let settings = review::SettingsStamp::load(&c)?;
                    let mut slot = app
                        .race_cache
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner);
                    match slot.as_ref().filter(|hit| {
                        hit.hours == hours
                            && hit.minute_bucket == minute_bucket
                            && hit.settings == settings
                    }) {
                        Some(hit) => hit.value.clone(),
                        None => {
                            let value = crate::race::view(&c, &app.cfg, &app.w, hours, t)?;
                            *slot = Some(RaceCache {
                                hours,
                                minute_bucket,
                                settings,
                                value: value.clone(),
                            });
                            value
                        }
                    }
                }
                View::Review(day) => {
                    let t = now();
                    let today = crate::units::beijing_day(t);
                    let running = db::running(&c, t)?;
                    let bucket = t.div_euclid(WINDOW_BUCKET_MS);
                    let stamp = review::StatsStamp::load(&c)?;
                    let lookup = || {
                        let guard = app
                            .review_cache
                            .lock()
                            .unwrap_or_else(PoisonError::into_inner);
                        guard
                            .as_ref()
                            .filter(|hit| {
                                hit.day == day
                                    && hit.today == today
                                    && hit.running == running
                                    && hit.stamp == stamp
                                    && (day.is_some_and(|d| d != today)
                                        || hit.minute_bucket == bucket)
                            })
                            .map(|hit| hit.value.clone())
                    };
                    if let Some(v) = lookup() {
                        v
                    } else {
                        let _singleflight = app
                            .review_build
                            .lock()
                            .unwrap_or_else(PoisonError::into_inner);
                        if let Some(v) = lookup() {
                            v
                        } else {
                            let computed = review::view(&c, &app.cfg, &app.w, day, t)?;
                            *app.review_cache
                                .lock()
                                .unwrap_or_else(PoisonError::into_inner) = Some(ReviewCache {
                                day,
                                today,
                                running,
                                minute_bucket: bucket,
                                stamp,
                                value: computed.clone(),
                            });
                            computed
                        }
                    }
                }
            };
            Ok::<_, anyhow::Error>((val, meta))
        })
        .await??;
        let body = serde_json::to_vec(&value).unwrap_or_else(|_| b"{}".to_vec());
        let mut hasher = Sha3_256::new();
        hasher.update(&body);
        if let Some((total, has_more, next_before)) = page_meta {
            hasher.update(total.to_le_bytes());
            hasher.update([u8::from(has_more)]);
            if let Some(nb) = next_before {
                hasher.update(nb.to_le_bytes());
            }
        }
        let sum = hasher.finalize();
        let hex: String = sum.iter().take(8).map(|b| format!("{b:02x}")).collect();
        let etag = format!("\"{hex}\"");
        let not_modified = if_none_match.as_deref().is_some_and(|inm| {
            inm.split(',')
                .map(|part| part.trim().trim_start_matches("W/"))
                .any(|tag| tag == etag || tag == "*")
        });
        let mut resp = if not_modified {
            let mut r = Response::new(Full::new(Bytes::new()));
            *r.status_mut() = StatusCode::NOT_MODIFIED;
            r
        } else {
            reply(
                StatusCode::OK,
                "application/json; charset=utf-8",
                body.into(),
            )
        };
        if let Ok(v) = HeaderValue::from_str(&etag) {
            resp.headers_mut().insert(header::ETAG, v);
        }
        if let Some((total, has_more, next_before)) = page_meta {
            let h = resp.headers_mut();
            if let Ok(v) = HeaderValue::from_str(&total.to_string()) {
                h.insert(HeaderName::from_static("x-decisions-total"), v);
            }
            h.insert(
                HeaderName::from_static("x-decisions-has-more"),
                HeaderValue::from_static(if has_more { "true" } else { "false" }),
            );
            if let Some(nb) = next_before
                && let Ok(v) = HeaderValue::from_str(&nb.to_string())
            {
                h.insert(HeaderName::from_static("x-decisions-next-before"), v);
            }
        }
        Ok(resp)
    }
    async fn control(self: Arc<Self>, req: Request<Incoming>, action: Control) -> Result<Reply> {
        let body = match body(req, BODY_LIMIT).await {
            Ok(body) => body,
            Err(reply) => return Ok(reply),
        };
        if !body.is_empty() && serde_json::from_slice::<Map<String, Value>>(&body).is_err() {
            return Ok(error(StatusCode::BAD_REQUEST, "请求体须为 JSON 对象"));
        }
        // Like Telegram, the web can only lower the risk of real orders.
        if action == Control::Resume && self.live {
            return Ok(error(
                StatusCode::FORBIDDEN,
                "实盘账本不能在网页上解除暂停，请在服务器上执行 resume",
            ));
        }
        let app = self.clone();
        Ok(
            match tokio::task::spawn_blocking(move || app.apply(action)).await?? {
                Ok(view) => json_reply(StatusCode::OK, &view),
                Err(why) => error(StatusCode::CONFLICT, &why),
            },
        )
    }
    /// Raises or lowers the money limits. A refusal says why, for the page to show.
    async fn limits(self: Arc<Self>, req: Request<Incoming>) -> Result<Reply> {
        let body = match body(req, limit("/api/limits")).await {
            Ok(body) => body,
            Err(reply) => return Ok(reply),
        };
        let Ok(change) = serde_json::from_slice::<LimitsChange>(&body) else {
            return Ok(error(StatusCode::BAD_REQUEST, "风控数值的格式不对"));
        };
        let app = self.clone();
        match tokio::task::spawn_blocking(move || app.change_limits(&change)).await? {
            Ok(view) => Ok(json_reply(StatusCode::OK, &view)),
            Err(e) => match e.downcast_ref::<Refused>() {
                Some(refused) => Ok(error(StatusCode::CONFLICT, &refused.0)),
                None => Err(e),
            },
        }
    }
    /// Adds addresses as watched accounts, follows them or stops following them.
    async fn follow(self: Arc<Self>, req: Request<Incoming>) -> Result<Reply> {
        let body = match body(req, limit("/api/follow")).await {
            Ok(body) => body,
            Err(reply) => return Ok(reply),
        };
        let Ok(change) = serde_json::from_slice::<FollowChange>(&body) else {
            return Ok(error(StatusCode::BAD_REQUEST, "地址列表的格式不对"));
        };
        if change.items.is_empty() || change.items.len() > follow::MOST_ITEMS {
            return Ok(error(
                StatusCode::BAD_REQUEST,
                &format!("一次填 1 到 {} 个地址", follow::MOST_ITEMS),
            ));
        }
        let app = self.clone();
        match tokio::task::spawn_blocking(move || app.change_follow(&change)).await? {
            Ok(view) => Ok(json_reply(StatusCode::OK, &view)),
            Err(e) => match e.downcast_ref::<Refused>() {
                Some(refused) => Ok(error(StatusCode::CONFLICT, &refused.0)),
                None => Err(e),
            },
        }
    }
    /// Adds or removes funding wallets: the wallets whose gas and USDT going out are watched.
    async fn funders(self: Arc<Self>, req: Request<Incoming>) -> Result<Reply> {
        let body = match body(req, limit("/api/funders")).await {
            Ok(body) => body,
            Err(reply) => return Ok(reply),
        };
        let Ok(change) = serde_json::from_slice::<FundersChange>(&body) else {
            return Ok(error(StatusCode::BAD_REQUEST, "资金钱包的格式不对"));
        };
        let most = crate::monitor::MOST_FUNDERS;
        if change.items.is_empty() || change.items.len() > most {
            return Ok(error(
                StatusCode::BAD_REQUEST,
                &format!("一次填 1 到 {most} 个地址"),
            ));
        }
        let mut items = vec![];
        for item in &change.items {
            let Ok(address) = crate::units::address(&item.address) else {
                return Ok(error(StatusCode::BAD_REQUEST, "钱包地址格式错误"));
            };
            items.push(Item {
                address,
                follow: false,
                name: clip(&item.name, follow::NAME),
            });
        }
        let app = self.clone();
        let saved =
            tokio::task::spawn_blocking(move || app.change_funders(&items, &change)).await?;
        match saved {
            Ok(view) => Ok(json_reply(StatusCode::OK, &view)),
            Err(e) => match e.downcast_ref::<Refused>() {
                Some(refused) => Ok(error(StatusCode::CONFLICT, &refused.0)),
                None => Err(e),
            },
        }
    }
    /// Adds, changes or removes accounts on Polymarket.
    async fn poly(self: Arc<Self>, req: Request<Incoming>) -> Result<Reply> {
        let body = match body(req, limit("/api/poly")).await {
            Ok(body) => body,
            Err(reply) => return Ok(reply),
        };
        let Ok(change) = serde_json::from_slice::<PolyChange>(&body) else {
            return Ok(error(StatusCode::BAD_REQUEST, "Poly 账号的格式不对"));
        };
        let (items, bad) = crate::poly::parse(&change.text, change.follow);
        if !bad.is_empty() {
            let more = if bad.len() > 3 {
                format!(" 等 {} 处", bad.len())
            } else {
                String::new()
            };
            let shown = bad.iter().take(3).map(String::as_str).collect::<Vec<_>>();
            return Ok(error(
                StatusCode::BAD_REQUEST,
                &format!(
                    "不是有效的账号地址：{}{more}。要填 0x 加 40 位十六进制的交易地址，或 polymarket.com/profile/0x… 链接",
                    shown.join("、")
                ),
            ));
        }
        let most = crate::poly::MOST;
        if items.is_empty() || items.len() > most {
            return Ok(error(
                StatusCode::BAD_REQUEST,
                &format!("一次填 1 到 {most} 个地址"),
            ));
        }
        let app = self.clone();
        let saved = tokio::task::spawn_blocking(move || app.change_poly(&items, &change)).await?;
        match saved {
            Ok(view) => Ok(json_reply(StatusCode::OK, &view)),
            Err(e) => match e.downcast_ref::<Refused>() {
                Some(refused) => Ok(error(StatusCode::CONFLICT, &refused.0)),
                None => Err(e),
            },
        }
    }
    /// Turns automatic following on or off. The reply is the cluster page.
    async fn follow_auto(self: Arc<Self>, req: Request<Incoming>) -> Result<Reply> {
        let body = match body(req, limit("/api/follow-auto")).await {
            Ok(body) => body,
            Err(reply) => return Ok(reply),
        };
        let Ok(change) = serde_json::from_slice::<AutoChange>(&body) else {
            return Ok(error(StatusCode::BAD_REQUEST, "开关的格式不对"));
        };
        let app = self.clone();
        let saved = tokio::task::spawn_blocking(move || {
            {
                let mut c = app.writer.lock().unwrap_or_else(PoisonError::into_inner);
                let tx = c.transaction_with_behavior(TransactionBehavior::Immediate)?;
                follow::set_auto(&tx, change.on, now())?;
                tx.commit()?;
            }
            app.clear_caches();
            let mut r = app.lock_reader();
            let tx = r.transaction_with_behavior(TransactionBehavior::Deferred)?;
            report::watch(&tx, &app.cfg, &app.w)
        });
        match saved.await? {
            Ok(view) => Ok(json_reply(StatusCode::OK, &view)),
            Err(e) => match e.downcast_ref::<Refused>() {
                Some(refused) => Ok(error(StatusCode::CONFLICT, &refused.0)),
                None => Err(e),
            },
        }
    }
    /// Sets or clears independent per-wallet risk overrides. Returns the updated cluster page.
    async fn wallet_rule(self: Arc<Self>, req: Request<Incoming>) -> Result<Reply> {
        let body = match body(req, limit("/api/wallet-rule")).await {
            Ok(body) => body,
            Err(reply) => return Ok(reply),
        };
        let Ok(change) = serde_json::from_slice::<WalletRuleChange>(&body) else {
            return Ok(error(StatusCode::BAD_REQUEST, "单钱包风控的格式不对"));
        };
        let Ok(wallet) = crate::poly::wallet(&change.wallet) else {
            return Ok(error(StatusCode::BAD_REQUEST, "钱包地址格式错误"));
        };
        let revision = match decided_on(
            change.revision.as_deref(),
            change.global_risk_revision.as_deref(),
        ) {
            Ok(revision) => revision,
            Err(reply) => return Ok(reply),
        };
        let app = self.clone();
        let saved = tokio::task::spawn_blocking(move || {
            let overruled = {
                let mut c = app.writer.lock().unwrap_or_else(PoisonError::into_inner);
                let tx = c.transaction_with_behavior(TransactionBehavior::Immediate)?;
                let risk = Risk::load(&tx, &app.cfg)?;
                let lines = change.rule.as_ref().map(|r| r.overruled(&risk, &app.cfg));
                risk::set_wallet_rule_checked_with_risk(
                    &tx,
                    &app.cfg,
                    &wallet,
                    change.rule,
                    &revision,
                    now(),
                )?;
                tx.commit()?;
                lines.unwrap_or_default()
            };
            app.clear_caches();
            let mut r = app.lock_reader();
            let tx = r.transaction_with_behavior(TransactionBehavior::Deferred)?;
            let mut view = report::watch(&tx, &app.cfg, &app.w)?;
            view["overruled"] = json!(overruled);
            anyhow::Ok(view)
        });
        match saved.await? {
            Ok(view) => Ok(json_reply(StatusCode::OK, &view)),
            Err(e) => match e.downcast_ref::<Refused>() {
                Some(refused) => Ok(error(StatusCode::CONFLICT, &refused.0)),
                None => Err(e),
            },
        }
    }
    /// Previews (`check: true`) or applies (`check: false`) a ratio-only change for one watched
    /// wallet, preserving all other independent `WalletRule` overrides and never auto-trading.
    async fn wallet_ratio(self: Arc<Self>, req: Request<Incoming>) -> Result<Reply> {
        let body = match body(req, limit("/api/wallet-ratio")).await {
            Ok(body) => body,
            Err(reply) => return Ok(reply),
        };
        let Ok(change) = serde_json::from_slice::<WalletRatioChange>(&body) else {
            return Ok(error(StatusCode::BAD_REQUEST, "单钱包比例请求的格式不对"));
        };
        let Ok(wallet) = crate::poly::wallet(&change.wallet) else {
            return Ok(error(StatusCode::BAD_REQUEST, "钱包地址格式错误"));
        };
        if change.clear_ratio && change.ratio.is_some() {
            return Ok(error(
                StatusCode::BAD_REQUEST,
                "恢复全局比例时不能同时指定独立比例",
            ));
        }
        let next_ratio = if change.clear_ratio {
            None
        } else {
            change.ratio
        };
        let eff_mode = change
            .effective_mode
            .unwrap_or_else(|| "next_trade".to_owned());
        let app = self.clone();
        if change.check {
            let checked = tokio::task::spawn_blocking(move || {
                let mut r = app.lock_reader();
                let tx = r.transaction_with_behavior(TransactionBehavior::Deferred)?;
                risk::preview_wallet_ratio_change(
                    &tx,
                    &app.cfg,
                    &wallet,
                    next_ratio,
                    &eff_mode,
                    now(),
                )
            });
            return match checked.await? {
                Ok(preview) => Ok(json_reply(StatusCode::OK, &preview)),
                Err(e) => match e.downcast_ref::<Refused>() {
                    Some(refused) => Ok(error(StatusCode::CONFLICT, &refused.0)),
                    None => Err(e),
                },
            };
        }
        let expected_rev = match decided_on(
            change.revision.as_deref(),
            change.global_risk_revision.as_deref(),
        ) {
            Ok(revision) => revision,
            Err(reply) => return Ok(reply),
        };
        let saved = tokio::task::spawn_blocking(move || {
            let (summary, preview) = {
                let mut c = app.writer.lock().unwrap_or_else(PoisonError::into_inner);
                let tx = c.transaction_with_behavior(TransactionBehavior::Immediate)?;
                let out = risk::set_wallet_ratio_checked(
                    &tx,
                    &app.cfg,
                    &wallet,
                    next_ratio,
                    &eff_mode,
                    &expected_rev,
                    "网页控制台",
                    now(),
                )?;
                tx.commit()?;
                out
            };
            app.clear_caches();
            let mut r = app.lock_reader();
            let tx = r.transaction_with_behavior(TransactionBehavior::Deferred)?;
            let mut view = report::watch(&tx, &app.cfg, &app.w)?;
            view["summary"] = json!(summary);
            view["preview"] = preview;
            Ok::<_, anyhow::Error>(view)
        });
        match saved.await? {
            Ok(view) => Ok(json_reply(StatusCode::OK, &view)),
            Err(e) => match e.downcast_ref::<Refused>() {
                Some(refused) => Ok(error(StatusCode::CONFLICT, &refused.0)),
                None => Err(e),
            },
        }
    }
    /// Mutes or unmutes watched accounts while keeping automatic cluster discovery active.
    async fn mute(self: Arc<Self>, req: Request<Incoming>) -> Result<Reply> {
        let body = match body(req, limit("/api/mute")).await {
            Ok(body) => body,
            Err(reply) => return Ok(reply),
        };
        let Ok(change) = serde_json::from_slice::<MuteChange>(&body) else {
            return Ok(error(StatusCode::BAD_REQUEST, "屏蔽请求的格式不对"));
        };
        if change.addresses.is_empty() || change.addresses.len() > follow::MOST {
            return Ok(error(
                StatusCode::BAD_REQUEST,
                &format!("一次最多处理 1 到 {} 个地址", follow::MOST),
            ));
        }
        let app = self.clone();
        let saved = tokio::task::spawn_blocking(move || {
            let lines = {
                let mut c = app.writer.lock().unwrap_or_else(PoisonError::into_inner);
                let tx = c.transaction_with_behavior(TransactionBehavior::Immediate)?;
                let lines = follow::set_muted_checked(
                    &tx,
                    &app.cfg,
                    &app.w,
                    &change.addresses,
                    change.mute,
                    follow::By::Web,
                    now(),
                    change.revision.as_deref().unwrap_or(""),
                )?;
                tx.commit()?;
                lines
            };
            app.clear_caches();
            let mut r = app.lock_reader();
            let tx = r.transaction_with_behavior(TransactionBehavior::Deferred)?;
            let mut view = report::watch(&tx, &app.cfg, &app.w)?;
            view["changes"] = json!(lines);
            Ok::<_, anyhow::Error>(view)
        });
        match saved.await? {
            Ok(view) => Ok(json_reply(StatusCode::OK, &view)),
            Err(e) => match e.downcast_ref::<Refused>() {
                Some(refused) => Ok(error(StatusCode::CONFLICT, &refused.0)),
                None => Err(e),
            },
        }
    }
    /// Removes one or more watched accounts after verifying optimistic revision and open-position guards.
    async fn delete_accounts(self: Arc<Self>, req: Request<Incoming>) -> Result<Reply> {
        let body = match body(req, limit("/api/delete-accounts")).await {
            Ok(body) => body,
            Err(reply) => return Ok(reply),
        };
        let Ok(change) = serde_json::from_slice::<AccountAddressesChange>(&body) else {
            return Ok(error(StatusCode::BAD_REQUEST, "删除请求的格式不对"));
        };
        if change.addresses.is_empty() || change.addresses.len() > follow::MOST {
            return Ok(error(
                StatusCode::BAD_REQUEST,
                &format!("一次最多删除 1 到 {} 个地址", follow::MOST),
            ));
        }
        let app = self.clone();
        let saved = tokio::task::spawn_blocking(move || {
            let lines = {
                let mut c = app.writer.lock().unwrap_or_else(PoisonError::into_inner);
                let tx = c.transaction_with_behavior(TransactionBehavior::Immediate)?;
                let lines = follow::delete_accounts_checked_with_rules(
                    &tx,
                    &app.cfg,
                    &app.w,
                    &change.addresses,
                    follow::By::Web,
                    now(),
                    change.revision.as_deref().unwrap_or(""),
                    change.wallet_rules_revision.as_deref(),
                )?;
                tx.commit()?;
                lines
            };
            app.clear_caches();
            let mut r = app.lock_reader();
            let tx = r.transaction_with_behavior(TransactionBehavior::Deferred)?;
            let mut view = report::watch(&tx, &app.cfg, &app.w)?;
            view["changes"] = json!(lines);
            Ok::<_, anyhow::Error>(view)
        });
        match saved.await? {
            Ok(view) => Ok(json_reply(StatusCode::OK, &view)),
            Err(e) => match e.downcast_ref::<Refused>() {
                Some(refused) => Ok(error(StatusCode::CONFLICT, &refused.0)),
                None => Err(e),
            },
        }
    }
    /// Restores one or more previously deleted accounts back as watch-only.
    async fn restore_accounts(self: Arc<Self>, req: Request<Incoming>) -> Result<Reply> {
        let body = match body(req, limit("/api/restore-accounts")).await {
            Ok(body) => body,
            Err(reply) => return Ok(reply),
        };
        let Ok(change) = serde_json::from_slice::<AccountAddressesChange>(&body) else {
            return Ok(error(StatusCode::BAD_REQUEST, "恢复请求的格式不对"));
        };
        if change.addresses.is_empty() || change.addresses.len() > follow::MOST {
            return Ok(error(
                StatusCode::BAD_REQUEST,
                &format!("一次最多恢复 1 到 {} 个地址", follow::MOST),
            ));
        }
        let app = self.clone();
        let saved = tokio::task::spawn_blocking(move || {
            let lines = {
                let mut c = app.writer.lock().unwrap_or_else(PoisonError::into_inner);
                let tx = c.transaction_with_behavior(TransactionBehavior::Immediate)?;
                let lines = follow::restore_deleted_checked(
                    &tx,
                    &app.cfg,
                    &app.w,
                    &change.addresses,
                    follow::By::Web,
                    now(),
                    change.revision.as_deref().unwrap_or(""),
                )?;
                tx.commit()?;
                lines
            };
            app.clear_caches();
            let mut r = app.lock_reader();
            let tx = r.transaction_with_behavior(TransactionBehavior::Deferred)?;
            let mut view = report::watch(&tx, &app.cfg, &app.w)?;
            view["changes"] = json!(lines);
            Ok::<_, anyhow::Error>(view)
        });
        match saved.await? {
            Ok(view) => Ok(json_reply(StatusCode::OK, &view)),
            Err(e) => match e.downcast_ref::<Refused>() {
                Some(refused) => Ok(error(StatusCode::CONFLICT, &refused.0)),
                None => Err(e),
            },
        }
    }
    /// Manually wakes or refreshes a watched wallet into Priority verification without changing
    /// follow permissions or risk limits.
    async fn wake(self: Arc<Self>, req: Request<Incoming>) -> Result<Reply> {
        let body = match body(req, limit("/api/wake")).await {
            Ok(body) => body,
            Err(reply) => return Ok(reply),
        };
        let Ok(change) = serde_json::from_slice::<WakeChange>(&body) else {
            return Ok(error(StatusCode::BAD_REQUEST, "唤醒请求的格式不对"));
        };
        let Ok(addr) = crate::units::address(&change.address) else {
            return Ok(error(StatusCode::BAD_REQUEST, "钱包地址格式错误"));
        };
        let app = self.clone();
        let saved = tokio::task::spawn_blocking(move || {
            {
                let mut c = app.writer.lock().unwrap_or_else(PoisonError::into_inner);
                let tx = c.transaction_with_behavior(TransactionBehavior::Immediate)?;
                let g = crate::monitor::Graph::load(&tx, &app.w)?;
                if !g.accounts.contains_key(&addr) {
                    anyhow::bail!(Refused("观察名单里没有这个地址".into()));
                }
                if change.refresh {
                    crate::tier::request_refresh(&tx, &addr, "web", now())?;
                } else {
                    crate::tier::wake_wallet(
                        &tx,
                        &addr,
                        "网页控制台手动唤醒",
                        "manual",
                        now(),
                        false,
                    )?;
                }
                tx.commit()?;
            }
            app.clear_caches();
            let mut r = app.lock_reader();
            let tx = r.transaction_with_behavior(TransactionBehavior::Deferred)?;
            report::watch(&tx, &app.cfg, &app.w)
        });
        match saved.await? {
            Ok(view) => Ok(json_reply(StatusCode::OK, &view)),
            Err(e) => match e.downcast_ref::<Refused>() {
                Some(refused) => Ok(error(StatusCode::CONFLICT, &refused.0)),
                None => Err(e),
            },
        }
    }
    /// Updates smart-dormancy monitoring parameters or toggles the master switch on/off.
    async fn monitor_tier(self: Arc<Self>, req: Request<Incoming>) -> Result<Reply> {
        let body = match body(req, limit("/api/monitor-tier")).await {
            Ok(body) => body,
            Err(reply) => return Ok(reply),
        };
        let Ok(change) = serde_json::from_slice::<TierConfigChange>(&body) else {
            return Ok(error(StatusCode::BAD_REQUEST, "监控分层配置的格式不对"));
        };
        let app = self.clone();
        let saved = tokio::task::spawn_blocking(move || {
            {
                let mut c = app.writer.lock().unwrap_or_else(PoisonError::into_inner);
                let tx = c.transaction_with_behavior(TransactionBehavior::Immediate)?;
                change.config.save(&tx, "web")?;
                tx.commit()?;
            }
            app.clear_caches();
            let mut r = app.lock_reader();
            let tx = r.transaction_with_behavior(TransactionBehavior::Deferred)?;
            report::watch(&tx, &app.cfg, &app.w)
        });
        match saved.await? {
            Ok(view) => Ok(json_reply(StatusCode::OK, &view)),
            Err(e) => match e.downcast_ref::<Refused>() {
                Some(refused) => Ok(error(StatusCode::CONFLICT, &refused.0)),
                None => Err(e),
            },
        }
    }
    /// Preview or commit opt-in manual takeover for a `waiting_new_round` TargetNetPosition entry.
    /// Commits strictly require a non-expired, session-bound `snapshot_token` matching live state (A07).
    async fn takeover(self: Arc<Self>, req: Request<Incoming>) -> Result<Reply> {
        let auth_hdr = req
            .headers()
            .get(header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_owned();
        let session_hash = crate::protocol::keccak(auth_hdr);
        let body = match body(req, limit("/api/takeover")).await {
            Ok(body) => body,
            Err(reply) => return Ok(reply),
        };
        let Ok(change) = serde_json::from_slice::<TakeoverChange>(&body) else {
            return Ok(error(StatusCode::BAD_REQUEST, "手动接管请求的格式不对"));
        };
        if change.market.trim().is_empty() {
            return Ok(error(StatusCode::BAD_REQUEST, "缺少市场 ID"));
        }
        let app = self.clone();
        let res = tokio::task::spawn_blocking(move || {
            let t = now();
            if change.check {
                let mut r = app.lock_reader();
                let tx = r.transaction_with_behavior(TransactionBehavior::Deferred)?;
                return crate::net_pos::manual_takeover_checked(
                    &tx,
                    &app.cfg,
                    &change.market,
                    &change.wallet,
                    change.dir,
                    &change.mode,
                    true,
                    &session_hash,
                    None,
                    t,
                );
            }
            let snap = crate::net_pos::TakeoverSnapshot {
                snapshot_token: change.snapshot_token.unwrap_or_default(),
                session_hash: session_hash.clone(),
                round_id: change.round_id,
                preview_ms: change.preview_ms,
                expires_ms: change.expires_ms,
                target_qty: change.target_qty,
                our_qty: change.our_qty,
                ratio: change.ratio,
                risk_version: change.risk_version,
            };
            let preview = {
                let mut c = app.writer.lock().unwrap_or_else(PoisonError::into_inner);
                let tx = c.transaction_with_behavior(TransactionBehavior::Immediate)?;
                let preview = crate::net_pos::manual_takeover_checked(
                    &tx,
                    &app.cfg,
                    &change.market,
                    &change.wallet,
                    change.dir,
                    &change.mode,
                    false,
                    &session_hash,
                    Some(&snap),
                    t,
                )?;
                tx.commit()?;
                preview
            };
            app.clear_caches();
            let mut r = app.lock_reader();
            let tx = r.transaction_with_behavior(TransactionBehavior::Deferred)?;
            let mut view = report::positions(&tx, &app.cfg, &app.w)?;
            view["takeover"] = preview;
            Ok::<_, anyhow::Error>(view)
        });
        match res.await? {
            Ok(view) => Ok(json_reply(StatusCode::OK, &view)),
            Err(e) => match e.downcast_ref::<Refused>() {
                Some(refused) => Ok(error(StatusCode::CONFLICT, &refused.0)),
                None => Err(e),
            },
        }
    }
    /// A check reads one snapshot and saves nothing. A change is checked again in the
    /// transaction that saves it, and the reply is the cluster page with the change.
    fn change_follow(&self, change: &FollowChange) -> Result<Value> {
        if change.check {
            let mut c = self.lock_reader();
            let tx = c.transaction()?;
            return follow::check(&tx, &self.cfg, &self.w, &change.items);
        }
        let lines = {
            let mut c = self.writer.lock().unwrap_or_else(PoisonError::into_inner);
            let tx = c.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let lines = follow::change_checked(
                &tx,
                &self.cfg,
                &self.w,
                &change.items,
                follow::By::Web,
                now(),
                change.revision.as_deref().unwrap_or(""),
            )?;
            tx.commit()?;
            lines
        };
        self.clear_caches();
        let mut r = self.lock_reader();
        let tx = r.transaction_with_behavior(TransactionBehavior::Deferred)?;
        let mut view = report::watch(&tx, &self.cfg, &self.w)?;
        view["changes"] = json!(lines);
        Ok(view)
    }
    /// A check reads one snapshot and saves nothing. A change is checked again in the
    /// transaction that saves it, against the list the check saw, and the reply is the
    /// cluster page with the change.
    fn change_funders(&self, items: &[Item], change: &FundersChange) -> Result<Value> {
        use crate::monitor::{funders_change, funders_preview};
        if change.check {
            let mut c = self.lock_reader();
            let tx = c.transaction()?;
            let p = funders_preview(&tx, &self.cfg, &self.w, items, change.remove)?;
            // The switch as the check saw it: the page says what follows from it, and the
            // revision holds the save to it.
            return Ok(json!({
                "lines": p.lines, "save": p.save.len(), "count": p.count,
                "problems": p.problems, "revision": p.revision,
                "follow_auto": follow::auto(&tx)?,
            }));
        }
        let told = {
            let mut c = self.writer.lock().unwrap_or_else(PoisonError::into_inner);
            let tx = c.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let told = funders_change(
                &tx,
                &self.cfg,
                &self.w,
                items,
                change.remove,
                follow::By::Web,
                now(),
                change.revision.as_deref().unwrap_or(""),
            )?;
            tx.commit()?;
            told
        };
        self.clear_caches();
        let mut r = self.lock_reader();
        let tx = r.transaction_with_behavior(TransactionBehavior::Deferred)?;
        let mut view = report::watch(&tx, &self.cfg, &self.w)?;
        // Without the line that says where the change came from.
        view["changes"] = json!(told.lines().skip(1).collect::<Vec<_>>());
        Ok(view)
    }
    /// A check reads one snapshot and saves nothing. A change is checked again in the
    /// transaction that saves it, against the list the check saw, and the reply is the
    /// cluster page with the change.
    fn change_poly(&self, items: &[Item], change: &PolyChange) -> Result<Value> {
        if change.check {
            let mut c = self.lock_reader();
            let tx = c.transaction()?;
            let p = crate::poly::preview(&tx, &self.cfg, items, change.remove, now())?;
            return Ok(json!({
                "lines": p.lines, "save": p.save.len(), "count": p.count,
                "problems": p.problems, "revision": p.revision,
                "terms": crate::poly::terms(&self.cfg, self.live, change.follow, change.remove),
            }));
        }
        let told = {
            let mut c = self.writer.lock().unwrap_or_else(PoisonError::into_inner);
            let tx = c.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let told = crate::poly::change(
                &tx,
                &self.cfg,
                items,
                change.remove,
                follow::By::Web,
                now(),
                change.revision.as_deref().unwrap_or(""),
            )?;
            tx.commit()?;
            told
        };
        self.clear_caches();
        let mut r = self.lock_reader();
        let tx = r.transaction_with_behavior(TransactionBehavior::Deferred)?;
        let mut view = report::watch(&tx, &self.cfg, &self.w)?;
        // Without the line that says where the change came from.
        view["changes"] = json!(told.lines().skip(1).collect::<Vec<_>>());
        Ok(view)
    }
    /// A check runs the change in a transaction that is rolled back, so that it refuses and
    /// lists exactly what saving would.
    fn change_limits(&self, change: &LimitsChange) -> Result<Value> {
        let committed = {
            let mut c = self.writer.lock().unwrap_or_else(PoisonError::into_inner);
            let tx = c.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let old = Risk::load(&tx, &self.cfg)?;
            let lines = risk::change(&tx, &self.cfg, &change.base, &change.limits, now())?;
            if !change.check {
                tx.commit()?;
                None
            } else {
                let mut notes = TotalLoss::notes(&tx, &old, &change.limits)?;
                notes.extend(risk::chase_notes(&tx, &self.cfg, &old, &change.limits)?);
                let cash_dirty = db::flag(&tx, "cash_dirty")?;
                let pf = Portfolio::load(&tx, &self.cfg, now())?;
                let wallet = db::get::<Value>(&tx, "execution_cash")?
                    .and_then(|v| v.as_str().and_then(|x| x.parse::<Amount>().ok()));
                let available = if self.live {
                    if cash_dirty { Some(pf.cash) } else { wallet }
                } else {
                    Some(pf.cash)
                };
                let rules = risk::wallet_rules(&tx)?;
                let impacts = old.wallet_rule_impacts(&change.limits, &rules);
                for (addr, msg) in &impacts {
                    let who = crate::monitor::display_name(&tx, addr)?;
                    notes.push(format!("影响单钱包规则（{who}）：{msg}"));
                }
                let unit = rules
                    .values()
                    .map(|r| {
                        change
                            .limits
                            .max_order_for_wallet(Some(r), available.unwrap_or(crate::units::ZERO))
                    })
                    .fold(change.limits.largest(), Amount::max);
                if self.live
                    && let Some(cash) = available
                {
                    if cash < unit {
                        notes.push(format!(
                            "执行钱包现在有 {cash} U 现金，不够一单 {unit} U。钱包现金不够一单时不会下单"
                        ));
                    }
                    if change.limits.loss > cash {
                        notes.push(format!(
                            "今日亏损上限 {} U 超过当前执行钱包余额 {cash} U，建议调低以起到日止损保护",
                            change.limits.loss
                        ));
                    }
                    let held = pf
                        .positions
                        .values()
                        .try_fold(cash, |n, p| n.plus(p.basis))?;
                    let money = held.plus(orders::live_unredeemed(&tx, cash)?)?;
                    if let Some(t) = TotalLoss::load(&tx, &change.limits)? {
                        notes.extend(t.too_high(&change.limits, money));
                    }
                }
                if change.limits.requote_on_zero_fill {
                    if self.live {
                        notes.push(
                            "实盘模式下零成交重报仅作为只读影子实验记录（不会自动提交实盘订单或占用资金）"
                                .into(),
                        );
                    } else if change.limits.limit_wait_ms == 0 {
                        notes.push(
                            "模拟模式下零成交重报需要同时开启“限价回落短等”（例如 250–1000 毫秒）才会实际触发"
                                .into(),
                        );
                    }
                }
                let cash_losses = available
                    .filter(|_| unit > crate::units::ZERO)
                    .map(|c_amt| (c_amt.0 / unit.0) as u64);
                let cap_losses =
                    (unit > crate::units::ZERO).then(|| (change.limits.loss.0 / unit.0) as u64);
                Some(json!({
                    "changes": lines,
                    "raises": old.raises_with(&change.limits, &self.cfg, self.live) || !impacts.is_empty(),
                    "notes": notes,
                    "preview": {
                        "effective_order": crate::units::short(unit),
                        "ratio_mode": change.limits.ratio > crate::units::ZERO,
                        "available_cash": available.map(crate::units::short),
                        "cash_losses": cash_losses,
                        "cap_losses": cap_losses,
                        "streak_pause": change.limits.max_loss_streak,
                    }
                }))
            }
        };
        if let Some(preview) = committed {
            return Ok(preview);
        }
        let cached_health = self
            .db_health_cache
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
            .map(|(_, v)| v.clone());
        self.clear_caches();
        let mut r = self.lock_reader();
        let tx = r.transaction_with_behavior(TransactionBehavior::Deferred)?;
        report::overview_with_cached(&tx, &self.cfg, &self.w, None, cached_health)
    }
    /// The same change and alert as the command line, marked as coming from the web, or why
    /// trading may not be resumed yet.
    /// Commits first and immediately releases the writer lock so emergency/pause actions
    /// are never delayed or turned into 500 errors by slow overview aggregation (UX-09).
    fn apply(&self, action: Control) -> Result<std::result::Result<Value, String>> {
        let state = {
            let mut c = self.writer.lock().unwrap_or_else(PoisonError::into_inner);
            let refused = db::write(&mut c, |c| {
                if action == Control::Resume
                    && let Some(why) = db::resume_refused(c)?
                {
                    return Ok(Some(why));
                }
                db::control(c, action)?;
                let time = now();
                let kind = action.title();
                // A stop is recorded whether or not the positions for its alert can be read,
                // as on the command line. A resume has no business going ahead without them.
                let summary = match Portfolio::load(c, &self.cfg, time) {
                    Ok(p) => p.summary(),
                    Err(_) if action != Control::Resume => {
                        "持仓数据当前无法读取，本条提醒不含持仓摘要。".to_owned()
                    }
                    Err(e) => return Err(e),
                };
                db::emit(
                    c,
                    &format!("control:{action:?}:{time}"),
                    kind,
                    time,
                    &format!("来自网页控制台\n{summary}{}", TotalLoss::below(c)),
                )?;
                Ok(None)
            })?;
            if let Some(why) = refused {
                return Ok(Err(why));
            }
            (db::flag(&c, "pause")?, db::flag(&c, "emergency")?)
        };
        // Only review_cache depends on control flags; perf_cache holds settled round PnL.
        *self
            .review_cache
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = None;
        let cached_perf = self
            .perf_cache
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
            .map(|hit| hit.value.clone());
        let cached_health = self
            .db_health_cache
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
            .map(|(_, v)| v.clone());
        let view = (|| -> Result<Value> {
            let mut r = self.lock_reader();
            let tx = r.transaction_with_behavior(TransactionBehavior::Deferred)?;
            report::overview_with_cached(&tx, &self.cfg, &self.w, cached_perf, cached_health)
        })();
        Ok(Ok(match view {
            Ok(v) => v,
            Err(_) => json!({
                "committed": true,
                "live": self.live,
                "paused": state.0,
                "emergency": state.1,
            }),
        }))
    }
}

/// The largest body a path takes.
fn limit(path: &str) -> usize {
    if matches!(
        path,
        "/api/follow"
            | "/api/funders"
            | "/api/poly"
            | "/api/mute"
            | "/api/delete-accounts"
            | "/api/restore-accounts"
    ) {
        FOLLOW_LIMIT
    } else if matches!(
        path,
        "/api/limits" | "/api/wallet-rule" | "/api/wallet-ratio"
    ) {
        LIMITS_BODY_LIMIT
    } else {
        BODY_LIMIT
    }
}
/// The body of a control request, which must come from the console page as JSON.
async fn body(req: Request<Incoming>, limit: usize) -> Result<Bytes, Reply> {
    if let Some(reply) = foreign(req.headers()) {
        return Err(reply);
    }
    match timeout(BODY_TIMEOUT, Limited::new(req.into_body(), limit).collect()).await {
        Ok(Ok(body)) => Ok(body.to_bytes()),
        Ok(Err(_)) => Err(error(StatusCode::BAD_REQUEST, "请求体无效")),
        Err(_) => Err(error(StatusCode::REQUEST_TIMEOUT, "请求超时")),
    }
}
/// A control request must come from the console page itself, as JSON. Current browsers send
/// Sec-Fetch-Site, which no page can set, and "same-origin" means the page that sent the
/// request has the console's own address. A proxy in front may pass on another Host than
/// the one in the address bar (Cloud Shell's web preview does), so Origin is compared with
/// Host only for older browsers without Sec-Fetch-Site. Scripts send neither and still need
/// the token.
fn foreign(h: &HeaderMap) -> Option<Reply> {
    let site = single(h, &HeaderName::from_static("sec-fetch-site"));
    let origin = single(h, &header::ORIGIN);
    let host = single(h, &header::HOST).ok().flatten().unwrap_or_default();
    let refused = match (site, origin) {
        // A repeated header could have been read differently by a proxy in front.
        (Err(()), _) | (_, Err(())) => Some("请求头重复".to_owned()),
        (Ok(Some(s)), _) => (!matches!(s, "same-origin" | "none"))
            .then(|| format!("浏览器标明请求来自其他网页：{}", clip(s, 32))),
        (Ok(None), Ok(Some(o))) => {
            (o != format!("http://{host}") && o != format!("https://{host}")).then(|| {
                format!(
                    "来源 {} 与访问地址 {} 不一致",
                    clip(o, 120),
                    clip(host, 120)
                )
            })
        }
        (Ok(None), Ok(None)) => None,
    };
    if let Some(why) = refused {
        eprintln!("网页控制台拒绝了一个操作请求：{why}");
        return Some(error(
            StatusCode::FORBIDDEN,
            &format!("只接受来自本控制台页面的操作（{why}）"),
        ));
    }
    let json = matches!(single(h, &header::CONTENT_TYPE), Ok(Some(t))
        if t.split(';').next().is_some_and(|m| m.trim().eq_ignore_ascii_case("application/json")));
    (!json).then(|| error(StatusCode::UNSUPPORTED_MEDIA_TYPE, "请求须为 JSON"))
}
/// The value of a header that may appear at most once. A repeated header is an error,
/// since a proxy in front could have read the other copy.
fn single<'a>(h: &'a HeaderMap, name: &HeaderName) -> Result<Option<&'a str>, ()> {
    let mut all = h.get_all(name).iter();
    match (all.next(), all.next()) {
        (None, _) => Ok(None),
        (Some(v), None) => v.to_str().map(Some).map_err(|_| ()),
        _ => Err(()),
    }
}
fn reply(status: StatusCode, kind: &'static str, body: Bytes) -> Reply {
    let mut r = Response::new(Full::new(body));
    *r.status_mut() = status;
    r.headers_mut()
        .insert(header::CONTENT_TYPE, HeaderValue::from_static(kind));
    r
}
fn json_reply(status: StatusCode, value: &Value) -> Reply {
    let body = serde_json::to_vec(value).unwrap_or_else(|_| b"{}".to_vec());
    reply(status, "application/json; charset=utf-8", body.into())
}
fn error(status: StatusCode, message: &str) -> Reply {
    json_reply(status, &json!({ "error": message }))
}
fn not_allowed(allow: &'static str) -> Reply {
    let mut r = error(StatusCode::METHOD_NOT_ALLOWED, "不支持该请求方法");
    r.headers_mut()
        .insert(header::ALLOW, HeaderValue::from_static(allow));
    r
}

/// Serves until `stop` finishes. Connections still open then are dropped with the runtime.
pub async fn serve(
    listener: TcpListener,
    app: Arc<App>,
    stop: impl Future<Output = Result<()>>,
) -> Result<()> {
    let slots = Arc::new(Semaphore::new(CONNECTIONS));
    let mut http = http1::Builder::new();
    http.timer(TokioTimer::new())
        .header_read_timeout(HEADER_TIMEOUT)
        .max_buf_size(64 * 1024)
        .max_headers(96);
    tokio::pin!(stop);
    loop {
        let stream = tokio::select! {
            done = &mut stop => return done,
            accepted = listener.accept() => match accepted {
                Ok((stream, _)) => stream,
                Err(e) => {
                    // Usually out of file descriptors for a moment. Keep serving.
                    eprintln!("网页控制台无法接受连接：{e}");
                    sleep(Duration::from_millis(200)).await;
                    continue;
                }
            },
        };
        let Ok(slot) = slots.clone().try_acquire_owned() else {
            continue;
        };
        let app = app.clone();
        let http = http.clone();
        tokio::spawn(async move {
            let _slot = slot;
            let service = service_fn(move |req| app.clone().handle(req));
            let conn = http.serve_connection(TokioIo::new(stream), service);
            tokio::pin!(conn);
            tokio::select! {
                _ = conn.as_mut() => {}
                () = sleep(LIFETIME) => {
                    conn.as_mut().graceful_shutdown();
                    let _ = timeout(DRAIN, conn).await;
                }
            }
        });
    }
}
