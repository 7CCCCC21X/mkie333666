use crate::units::{bjt, now};
use anyhow::{Result, ensure};
use rusqlite::{Connection, TransactionBehavior, params};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use std::{
    path::Path,
    time::{Duration, Instant},
};

pub const DATABASE: &str = "predict-rust-paper.sqlite";

pub fn open(path: impl AsRef<Path>) -> Result<Connection> {
    let path = path.as_ref();
    if path != Path::new(":memory:") {
        create_private(path)?;
    }
    let con = Connection::open(path)?;
    con.busy_timeout(Duration::from_secs(5))?;
    // One fill touches more distinct statements than rusqlite's default of 16 keeps prepared.
    con.set_prepared_statement_cache_capacity(64);
    let version: i64 = con.pragma_query_value(None, "user_version", |r| r.get(0))?;
    ensure!(version <= 1, "数据库来自更新版本，请先备份并检查迁移");
    con.execute_batch(include_str!("../migration.sql"))?;
    Ok(con)
}
/// A new ledger is readable by its owner only, and SQLite gives its `-wal` and `-shm`
/// files the same mode. An existing file keeps its mode.
fn create_private(path: &Path) -> Result<()> {
    let mut options = std::fs::File::options();
    options.write(true).create_new(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    match options.open(path) {
        Err(e) if e.kind() != std::io::ErrorKind::AlreadyExists => Err(e.into()),
        _ => Ok(()),
    }
}
pub fn memory() -> Result<Connection> {
    open(":memory:")
}
pub fn write<T>(db: &mut Connection, f: impl FnOnce(&Connection) -> Result<T>) -> Result<T> {
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let value = f(&tx)?;
    tx.commit()?;
    Ok(value)
}
pub fn get<T: DeserializeOwned>(db: &Connection, key: &str) -> Result<Option<T>> {
    let mut statement = db.prepare_cached("SELECT value FROM kv WHERE key=?")?;
    let mut rows = statement.query([key])?;
    let Some(row) = rows.next()? else {
        return Ok(None);
    };
    // Decode from SQLite's own buffer. The graph and portfolio rows are large.
    Ok(Some(serde_json::from_str(row.get_ref(0)?.as_str()?)?))
}
pub fn put<T: Serialize + ?Sized>(db: &Connection, key: &str, value: &T) -> Result<()> {
    db.prepare_cached(
        "INSERT INTO kv VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value WHERE value!=excluded.value",
    )?
    .execute(params![key, serde_json::to_string(value)?])?;
    Ok(())
}
pub fn flag(db: &Connection, key: &str) -> Result<bool> {
    Ok(get(db, key)?.unwrap_or(false))
}
/// The running service writes `heartbeat` every 4 seconds, and 0 when it stops.
const HEARTBEAT_STALE_MS: i64 = 15_000;
/// A time sync may step the clock back a little between two beats.
const HEARTBEAT_AHEAD_MS: i64 = 5_000;
pub fn running(db: &Connection, time: i64) -> Result<bool> {
    Ok(get::<i64>(db, "heartbeat")?
        .is_some_and(|t| t > 0 && (-HEARTBEAT_AHEAD_MS..HEARTBEAT_STALE_MS).contains(&(time - t))))
}
/// How a background loop of the service treats its own failed steps. A step that fails
/// once, such as a write that waited out the busy timeout, is tried again. Failures
/// without a success for `GIVE_UP` end the loop, and with it the service, so that it
/// restarts and the failure shows.
pub struct Retry {
    what: &'static str,
    since: Option<Instant>,
    logged: Option<Instant>,
}
const GIVE_UP: Duration = Duration::from_secs(60);
const LOG_EVERY: Duration = Duration::from_secs(10);
impl Retry {
    pub fn new(what: &'static str) -> Self {
        Self {
            what,
            since: None,
            logged: None,
        }
    }
    /// The step's value, or `None` after a failure that may still pass.
    pub fn step<T>(&mut self, result: Result<T>) -> Result<Option<T>> {
        self.step_at(result, Instant::now())
    }
    fn step_at<T>(&mut self, result: Result<T>, at: Instant) -> Result<Option<T>> {
        let e = match result {
            Ok(value) => {
                if self.since.take().is_some() {
                    eprintln!("{}已恢复", self.what);
                }
                self.logged = None;
                return Ok(Some(value));
            }
            Err(e) => e,
        };
        let since = *self.since.get_or_insert(at);
        if at.duration_since(since) >= GIVE_UP {
            return Err(e.context(format!("{}持续失败", self.what)));
        }
        if self
            .logged
            .is_none_or(|t| at.duration_since(t) >= LOG_EVERY)
        {
            self.logged = Some(at);
            eprintln!("{}暂时失败，稍后重试：{e:#}", self.what);
        }
        Ok(None)
    }
}
pub fn raw<T: Serialize + ?Sized>(
    db: &Connection,
    source: &str,
    id: &str,
    ms: i64,
    payload: &T,
) -> Result<bool> {
    Ok(db
        .prepare_cached("INSERT INTO raw VALUES(?,?,?,?) ON CONFLICT DO NOTHING")?
        .execute(params![source, id, ms, serde_json::to_string(payload)?])?
        == 1)
}
pub fn audit(db: &Connection, kind: &str, v: impl Serialize) -> Result<()> {
    db.prepare_cached("INSERT INTO audit(time_ms,kind,data) VALUES(?,?,?)")?
        .execute(params![now(), kind, serde_json::to_string(&v)?])?;
    Ok(())
}
pub fn emit(db: &Connection, id: &str, kind: &str, time: i64, body: &str) -> Result<bool> {
    let mode = if flag(db, "live")? {
        "实盘"
    } else {
        "模拟"
    };
    let text = format!("【{mode} · {kind}】{} 北京时间\n{body}", bjt(time));
    if db
        .prepare_cached("INSERT INTO alerts VALUES(?,?,?,?) ON CONFLICT DO NOTHING")?
        .execute(params![id, kind, time, text])?
        == 0
    {
        return Ok(false);
    }
    // Freeze recipients at enqueue time. Preview messages (chat=0) never become real sends.
    let mut chats: Vec<i64> = get(db, "routes")?.unwrap_or_default();
    if chats.is_empty() {
        chats.push(0)
    }
    for chat in chats {
        db.prepare_cached("INSERT OR IGNORE INTO delivery(alert,chat) VALUES(?,?)")?
            .execute(params![id, chat])?;
    }
    Ok(true)
}
pub fn pause(db: &Connection, id: &str, message: &str) -> Result<()> {
    put(db, "pause", &true)?;
    emit(db, &format!("risk:{id}"), "暂停新开仓", now(), message)?;
    Ok(())
}
pub fn lock(db: &Connection, id: &str, why: &str) -> Result<()> {
    lock_with(db, id, why, "")
}
/// Like `lock`, with details under the reason. The alert is keyed by the reason alone.
pub fn lock_with(db: &Connection, id: &str, why: &str, detail: &str) -> Result<()> {
    put(db, &format!("lock:{id}"), &true)?;
    let body = format!("市场 {id}\n{why}\n{detail}");
    emit(
        db,
        &format!("lock:{id}:{why}"),
        "市场已冻结",
        now(),
        body.trim_end(),
    )?;
    Ok(())
}
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub enum Control {
    Pause,
    Emergency,
    Resume,
}
pub fn control(db: &Connection, action: Control) -> Result<()> {
    if action == Control::Resume {
        ensure!(
            !flag(db, "reorg")? && !pending(db, None)?,
            "链重组或订单未知，需先核对"
        );
        put(db, "emergency", &false)?;
    }
    put(db, "pause", &(action != Control::Resume))?;
    if action == Control::Emergency {
        put(db, "emergency", &true)?;
    }
    audit(db, "control", action)
}
/// The status list is spelled exactly like the partial index `unresolved`. SQLite
/// only uses that index for an identical expression and scans all intents otherwise.
pub fn pending(db: &Connection, market: Option<&str>) -> Result<bool> {
    Ok(db
        .prepare_cached("SELECT EXISTS(SELECT 1 FROM intents WHERE status IN ('UNKNOWN','PENDING') AND (?1 IS NULL OR market=?1))")?
        .query_row([market], |r| r.get(0))?)
}
pub fn notifications(db: &Connection) -> Result<Value> {
    let mut counts = serde_json::Map::new();
    let mut q = db.prepare("SELECT state,count(*) FROM delivery GROUP BY state")?;
    for row in q.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?)))? {
        let (state, count) = row?;
        counts.insert(state, json!(count));
    }
    Ok(Value::Object(counts))
}
pub fn metrics(db: &Connection, synthetic: bool) -> Result<Value> {
    let mut lag = vec![];
    let mut decisions = vec![];
    let mut submit = vec![];
    let mut confirm = vec![];
    let mut counts = std::collections::BTreeMap::<String, u64>::new();
    let mut q=db.prepare("SELECT source_ms,observed_ms,history,decision_us,submit_us,fill_us,reason FROM decisions ORDER BY rowid DESC LIMIT 10000")?;
    let mut rows = q.query([])?;
    while let Some(r) = rows.next()? {
        let block: i64 = r.get(0)?;
        let seen: i64 = r.get(1)?;
        if !synthetic && !r.get::<_, bool>(2)? && seen >= block {
            lag.push((seen - block + 999) / 1000)
        }
        decisions.push(r.get::<_, i64>(3)?);
        if let Some(v) = r.get::<_, Option<i64>>(4)? {
            submit.push(v)
        }
        if let Some(v) = r.get::<_, Option<i64>>(5)? {
            confirm.push(v)
        }
        *counts.entry(r.get(6)?).or_default() += 1;
    }
    fn percentile(mut v: Vec<i64>) -> Option<[i64; 3]> {
        if v.is_empty() {
            return None;
        }
        v.sort_unstable();
        Some([50, 95, 99].map(|p| v[(p * v.len()).div_ceil(100) - 1]))
    }
    let (total,failed,incomplete):(i64,i64,i64)=db.query_row("SELECT count(*),count(*) FILTER(WHERE status='FAILED'),count(*) FILTER(WHERE status!='FILLED') FROM intents",[],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?)))?;
    let live = flag(db, "live")?;
    let submission = if live {
        "venue_submit_us"
    } else {
        "paper_submit_us"
    };
    let fill = if live {
        "venue_confirmation_us"
    } else {
        "paper_confirmation_us"
    };
    Ok(
        json!({"samples":decisions.len(),"percentiles":[50,95,99],"source_seconds_upper":percentile(lag),"decision_us":percentile(decisions),(submission):percentile(submit),(fill):percentile(confirm),"reasons":counts,"orders":total,"incomplete":incomplete,"failed":failed,"failure_rate_ppm":(failed*1_000_000).checked_div(total)}),
    )
}

/// A dedicated writer keeps SQLite/fsync off asynchronous network tasks. The reply only
/// returns after COMMIT. Callers can safely retry an interrupted job by its stable event ID.
type Job = Box<dyn FnOnce(&mut Connection) + Send>;
type Lane = tokio::sync::mpsc::Sender<Job>;
#[derive(Clone)]
pub struct Writer {
    queue: Lane,
    /// Taken before anything waiting in `queue`: see `urgent`.
    first: Lane,
}
impl Writer {
    pub fn start(path: &Path) -> Result<Self> {
        let mut con = open(path)?;
        let (queue, mut queued) = tokio::sync::mpsc::channel::<Job>(1024);
        let (first, mut firsts) = tokio::sync::mpsc::channel::<Job>(64);
        // Only waits on the two lanes. The jobs themselves block this thread alone.
        let lanes = tokio::runtime::Builder::new_current_thread().build()?;
        std::thread::Builder::new()
            .name("paper-sqlite".into())
            .spawn(move || {
                lanes.block_on(async {
                    loop {
                        let job = tokio::select! {
                            biased;
                            Some(job) = firsts.recv() => job,
                            Some(job) = queued.recv() => job,
                            else => break,
                        };
                        job(&mut con)
                    }
                })
            })?;
        Ok(Self { queue, first })
    }
    async fn send<T: Send + 'static>(
        lane: &Lane,
        f: impl FnOnce(&mut Connection) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        lane.send(Box::new(move |c| {
            let _ = tx.send(f(c));
        }))
        .await
        .map_err(|_| anyhow::anyhow!("数据库线程不可用"))?;
        rx.await?
    }
    pub async fn run<T: Send + 'static>(
        &self,
        f: impl FnOnce(&mut Connection) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        Self::send(&self.queue, f).await
    }
    pub async fn atomic<T: Send + 'static>(
        &self,
        f: impl FnOnce(&Connection) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        self.run(move |c| write(c, f)).await
    }
    /// Like `atomic`, but ahead of every job waiting in the queue, behind only the one
    /// being written. For the decision on a fresh fill and the steps of a live order,
    /// which should not wait for book archives, scans and status writes.
    pub async fn urgent<T: Send + 'static>(
        &self,
        f: impl FnOnce(&Connection) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        Self::send(&self.first, move |c| write(c, f)).await
    }
    /// Runs on the priority lane without opening a write transaction until the caller needs one.
    pub async fn urgent_run<T: Send + 'static>(
        &self,
        f: impl FnOnce(&mut Connection) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        Self::send(&self.first, f).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::time::timeout;

    #[test]
    fn a_loop_retries_a_failed_step_and_gives_up_after_a_minute_of_failures() {
        let start = Instant::now();
        let at = |s: u64| start + Duration::from_secs(s);
        let fail = || Err::<(), _>(anyhow::anyhow!("database is locked"));
        let mut r = Retry::new("测试循环");
        assert_eq!(r.step_at(fail(), at(0)).unwrap(), None);
        assert_eq!(r.step_at(fail(), at(59)).unwrap(), None);
        // A success ends the spell, so the next failure starts a new minute.
        assert_eq!(r.step_at(Ok(1), at(59)).unwrap(), Some(1));
        assert_eq!(r.step_at(fail(), at(100)).unwrap(), None);
        assert_eq!(r.step_at(fail(), at(159)).unwrap(), None);
        let e = r.step_at(fail(), at(160)).unwrap_err();
        assert_eq!(format!("{e:#}"), "测试循环持续失败: database is locked");
    }
    #[test]
    fn the_heartbeat_allows_a_small_step_back_of_the_clock() -> Result<()> {
        let c = memory()?;
        assert!(!running(&c, 1_000_000)?);
        put(&c, "heartbeat", &1_000_000)?;
        for (time, alive) in [
            (1_000_000, true),
            (1_014_999, true),
            (1_015_000, false),
            // The clock went back a little after the last beat.
            (999_000, true),
            (995_000, true),
            (994_999, false),
        ] {
            assert_eq!(running(&c, time)?, alive, "{time}");
        }
        put(&c, "heartbeat", &0)?;
        assert!(!running(&c, 1_000_000)?);
        Ok(())
    }

    #[tokio::test]
    async fn a_job_that_panics_fails_queued_and_later_calls_instead_of_hanging() -> Result<()> {
        let writer = Writer::start(Path::new(":memory:"))?;
        let (release, held) = std::sync::mpsc::channel::<()>();
        let w = writer.clone();
        let failing = tokio::spawn(async move {
            w.run(move |_| -> Result<()> {
                held.recv()?;
                panic!("job failed on the writer thread")
            })
            .await
        });
        let queued = (0..3i64)
            .map(|i| {
                let w = writer.clone();
                tokio::spawn(async move {
                    w.run(move |c| Ok(c.query_row("SELECT ?", [i], |r| r.get::<_, i64>(0))?))
                        .await
                })
            })
            .collect::<Vec<_>>();
        // Three jobs wait in the queue behind the one that runs.
        timeout(Duration::from_secs(5), async {
            while writer.queue.capacity() > writer.queue.max_capacity() - 3 {
                tokio::task::yield_now().await;
            }
        })
        .await?;
        release.send(())?;
        assert!(timeout(Duration::from_secs(5), failing).await??.is_err());
        for job in queued {
            assert!(timeout(Duration::from_secs(5), job).await??.is_err());
        }
        let after = writer.run(|_| Ok(())).await.unwrap_err();
        assert_eq!(after.to_string(), "数据库线程不可用");
        let urgent = writer.urgent(|_| Ok(())).await.unwrap_err();
        assert_eq!(urgent.to_string(), "数据库线程不可用");
        Ok(())
    }

    #[tokio::test]
    async fn an_urgent_job_waits_only_for_the_one_being_written() -> Result<()> {
        let writer = Writer::start(Path::new(":memory:"))?;
        let done = std::sync::Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let (release, held) = std::sync::mpsc::channel::<()>();
        let (started, running_now) = tokio::sync::oneshot::channel::<()>();
        let log = done.clone();
        let w = writer.clone();
        let running = tokio::spawn(async move {
            w.run(move |_| {
                let _ = started.send(());
                held.recv()?;
                log.lock().unwrap().push("running".into());
                Ok(())
            })
            .await
        });
        timeout(Duration::from_secs(5), running_now).await??;
        let job = |name: String, urgent: bool| {
            let (w, log) = (writer.clone(), done.clone());
            tokio::spawn(async move {
                let write = move |_: &Connection| {
                    log.lock().unwrap().push(name);
                    Ok(())
                };
                if urgent {
                    w.urgent(write).await
                } else {
                    w.atomic(write).await
                }
            })
        };
        let queued = (0..3)
            .map(|i| job(format!("queued {i}"), false))
            .collect::<Vec<_>>();
        timeout(Duration::from_secs(5), async {
            while writer.queue.capacity() > writer.queue.max_capacity() - 3 {
                tokio::task::yield_now().await;
            }
        })
        .await?;
        // A decision on a fresh fill arrives behind three queued writes.
        let urgent = job("urgent".into(), true);
        timeout(Duration::from_secs(5), async {
            while writer.first.capacity() == writer.first.max_capacity() {
                tokio::task::yield_now().await;
            }
        })
        .await?;
        release.send(())?;
        timeout(Duration::from_secs(5), running).await???;
        timeout(Duration::from_secs(5), urgent).await???;
        for q in queued {
            timeout(Duration::from_secs(5), q).await???;
        }
        assert_eq!(
            *done.lock().unwrap(),
            ["running", "urgent", "queued 0", "queued 1", "queued 2"]
        );
        Ok(())
    }
}
