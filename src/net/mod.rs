//! Read-only BSC and Predict feeds. An opt-in feature adds a separate authenticated client.
#[cfg(feature = "exchange")]
pub mod exchange;
pub mod http;
pub mod latency;
pub mod socket;

use self::http::ReadClients;
use crate::{
    config::{Config, Watchlist, read_json},
    db::{self, Writer},
    engine::Engine,
    monitor::Graph,
    protocol::{Book, Market},
    units::{clip, now},
};
use anyhow::{Result, ensure};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
    sync::{Arc, Mutex, PoisonError},
    time::Duration,
};
use tokio::sync::{Notify, RwLock};
use tokio::time::sleep;

#[derive(Default)]
struct Cache {
    markets: BTreeMap<String, Market>,
    books: BTreeMap<String, Book>,
    tokens: BTreeMap<String, String>,
    targets: BTreeSet<String>,
    addresses: BTreeSet<String>,
    checkpoint: u64,
    first_snapshot: i64,
    /// Slugs of the up/down series that are the configured market, and when they were read.
    series: Vec<String>,
    series_at: i64,
}
impl Cache {
    fn install(&mut self, m: Market) -> Result<()> {
        m.validate()?;
        ensure!(
            m.id.parse::<u64>()
                .is_ok_and(|n| n > 0 && n.to_string() == m.id),
            "网络市场 ID 必须是正整数"
        );
        if let Some(prev) = self.markets.get(&m.id) {
            ensure!(
                prev.tokens == m.tokens
                    && prev.exchange == m.exchange
                    && prev.start == m.start
                    && prev.end == m.end
                    && prev.asset == m.asset,
                "场次映射冲突"
            );
        }
        for t in m.tokens.keys() {
            ensure!(
                self.tokens.get(t).is_none_or(|v| v == &m.id),
                "同一 token 被分配到多个市场"
            );
        }
        for t in m.tokens.keys() {
            self.tokens.insert(t.clone(), m.id.clone());
        }
        self.markets.insert(m.id.clone(), m);
        Ok(())
    }
    fn wallets(&mut self, w: &Watchlist, g: &Graph) {
        self.targets = g.accounts.keys().cloned().collect();
        self.addresses = g.addresses(w);
    }
    fn book(&mut self, id: &str, b: Book) -> bool {
        if self.books.get(id).is_some_and(|old| {
            old.time > b.time || old.time == b.time && old.asks == b.asks && old.bids == b.bids
        }) {
            return false;
        }
        self.books.insert(id.to_owned(), b);
        true
    }
}
/// Book snapshots on their way to the `books` table, which only `compare` reads.
/// Decisions use the books in memory, so the feed never waits for the disk.
#[derive(Default)]
struct Archive {
    rows: Mutex<Vec<(String, i64, i64, String)>>,
    ready: Notify,
}
impl Archive {
    /// Queues one row and returns how many are waiting.
    fn push(&self, row: (String, i64, i64, String)) -> usize {
        let mut rows = self.rows.lock().unwrap_or_else(PoisonError::into_inner);
        rows.push(row);
        rows.len()
    }
    fn take(&self) -> Vec<(String, i64, i64, String)> {
        std::mem::take(&mut *self.rows.lock().unwrap_or_else(PoisonError::into_inner))
    }
}
#[derive(Clone)]
pub struct Network {
    http: ReadClients,
    db: Writer,
    engine: Arc<Engine>,
    cfg: Arc<Config>,
    watch: Arc<Watchlist>,
    cache: Arc<RwLock<Cache>>,
    wake: Arc<Notify>,
    archive: Arc<Archive>,
}
pub fn load_markets(path: &Path) -> Result<Vec<Market>> {
    let ms: Vec<Market> = read_json(path)?;
    let mut cache = Cache::default();
    for m in &ms {
        ensure!(!cache.markets.contains_key(&m.id), "重复市场 ID");
        cache.install(m.clone())?;
    }
    Ok(ms)
}
impl Network {
    pub fn new(
        path: &Path,
        cfg: Config,
        watch: Watchlist,
        http: ReadClients,
        ms: Vec<Market>,
    ) -> Result<Self> {
        let conn = db::open(path)?;
        let mut cache = Cache::default();
        for m in ms {
            cache.install(m)?;
        }
        // Recover open or recently expired markets before scanning gaps after a restart.
        let positions = crate::orders::Portfolio::load(&conn, &cfg, now())?.positions;
        let mut q = conn.prepare("SELECT value FROM kv WHERE key LIKE 'market_meta:%'")?;
        for row in q.query_map([], |r| r.get::<_, String>(0))? {
            let m: Market = serde_json::from_str(&row?)?;
            if m.end >= now() - cfg.overlap_ms
                || positions
                    .get(&m.id)
                    .is_some_and(|p| p.qty > crate::units::ZERO)
            {
                cache.install(m)?;
            }
        }
        cache.wallets(&watch, &Graph::load(&conn, &watch)?);
        cache.first_snapshot = db::get(&conn, "first_snapshot")?.unwrap_or(i64::MAX);
        Ok(Self {
            http,
            db: Writer::start(path)?,
            engine: Arc::new(Engine::new(&cfg, &watch)),
            cfg: Arc::new(cfg),
            watch: Arc::new(watch),
            cache: Arc::new(RwLock::new(cache)),
            wake: Arc::new(Notify::new()),
            archive: Arc::default(),
        })
    }
    async fn health(&self, source: &'static str, ok: bool) -> Result<()> {
        self.health_of(source, if ok { Ok(()) } else { Err(String::new()) })
            .await
    }
    /// Records whether a source works and, when it does not, why: `Err` holds the reason,
    /// empty when there is none. A change of state is logged and alerted. A new reason
    /// while the source stays down replaces the stored one and is logged, not alerted.
    async fn health_of(
        &self,
        source: &'static str,
        state: std::result::Result<(), String>,
    ) -> Result<()> {
        let ok = state.is_ok();
        let reason = state.err().map(|e| clip(&e, 160)).filter(|w| !w.is_empty());
        self.db
            .atomic(move |c| {
                let key = format!("health:{source}");
                let why_key = format!("why:{source}");
                let previous = db::get::<bool>(c, &key)?;
                if let Some(w) = &reason {
                    if db::get::<String>(c, &why_key)?.as_ref() != Some(w) {
                        db::put(c, &why_key, w)?;
                        if previous == Some(false) {
                            eprintln!("{source} 仍不可用：{w}");
                        }
                    }
                } else if previous != Some(true) {
                    c.execute("DELETE FROM kv WHERE key=?", [&why_key])?;
                }
                if previous == Some(ok) {
                    return Ok(());
                }
                let t = now();
                db::put(c, &key, &ok)?;
                db::audit(
                    c,
                    "health",
                    serde_json::json!({"source":source,"ok":ok,"why":reason}),
                )?;
                if !ok || previous == Some(false) {
                    let note = match &reason {
                        _ if ok => "已恢复".to_owned(),
                        Some(w) => format!("不可用：{w}。等待退避重试"),
                        None => "不可用，等待退避重试".to_owned(),
                    };
                    eprintln!("{source} {note}");
                    db::emit(
                        c,
                        &format!("health:{source}:{t}"),
                        "数据源状态",
                        t,
                        &format!("{source} {note}"),
                    )?;
                }
                Ok(())
            })
            .await
    }
}
async fn backoff(failures: &mut u32) {
    let delay = 500u64 << (*failures).min(7);
    *failures = failures.saturating_add(1);
    sleep(Duration::from_millis(delay.min(60_000))).await;
}
pub mod chain;
mod positions;
pub mod predict;
impl Network {
    async fn predict_loop(&self) -> Result<()> {
        if !self.http.has_api() {
            self.health("Predict 只读凭证", false).await?;
            return std::future::pending().await;
        }
        self.health("Predict 只读凭证", true).await?;
        tokio::try_join!(
            self.review_loop(),
            self.market_loop(),
            self.book_loop(),
            self.archive_loop(),
            self.matches_loop(),
            self.signer_loop()
        )?;
        Ok(())
    }
    pub async fn run(&self) -> Result<()> {
        let mut failures = 0;
        while self.http.check_chain().await.is_err() {
            self.health("BSC 链校验", false).await?;
            backoff(&mut failures).await;
        }
        self.health("BSC 链校验", true).await?;
        #[cfg(feature = "exchange")]
        if self.engine.exchange.is_some() {
            tokio::try_join!(self.venue_loop(), self.read_loop())?;
            return Ok(());
        }
        self.read_loop().await
    }
    async fn read_loop(&self) -> Result<()> {
        tokio::try_join!(
            self.sync_loop(),
            self.chain_loop(),
            self.mark_loop(),
            self.positions_loop(),
            self.predict_loop()
        )?;
        Ok(())
    }
}
#[cfg(test)]
mod tests;
