use crate::units::{bjt, now};
use anyhow::{Result, bail, ensure};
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
    con.set_prepared_statement_cache_capacity(128);
    // Keep durability at FULL while bounding WAL size and avoiding disk spills for temp sorts.
    con.execute_batch(
        "PRAGMA foreign_keys=ON;
         PRAGMA synchronous=FULL;
         PRAGMA temp_store=MEMORY;
         PRAGMA cache_size=-16384;
         PRAGMA wal_autocheckpoint=1000;
         PRAGMA journal_size_limit=67108864;",
    )?;
    let version: i64 = con.pragma_query_value(None, "user_version", |r| r.get(0))?;
    ensure!(version <= 1, "数据库来自更新版本，请先备份并检查迁移");
    // Skip re-running `BEGIN IMMEDIATE` + DDL on every open once the current schema and
    // newest index are already present; avoids unnecessary write-lock stalls on read opens.
    let migrated = version == 1
        && con
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='index' AND name='market_frames_observed')",
                [],
                |r| r.get::<_, bool>(0),
            )
            .unwrap_or(false);
    if !migrated {
        con.execute_batch(include_str!("../migration.sql"))?;
    }
    Ok(con)
}
/// Opens an existing ledger strictly read-only without running DDL migrations or acquiring write
/// locks, suitable for preflight inspection (`live-check`) alongside a running daemon (OPS-02).
pub fn open_readonly(path: impl AsRef<Path>) -> Result<Connection> {
    let flags =
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX;
    let con = Connection::open_with_flags(path.as_ref(), flags)?;
    con.busy_timeout(Duration::from_secs(5))?;
    con.pragma_update(None, "query_only", true)?;
    let version: i64 = con.pragma_query_value(None, "user_version", |r| r.get(0))?;
    ensure!(version <= 1, "数据库来自更新版本，请先备份并检查迁移");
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
/// Like `write`, without waiting for the disk at the end: see `Writer::urgent_unsynced`.
fn unsynced<T>(db: &mut Connection, f: impl FnOnce(&Connection) -> Result<T>) -> Result<T> {
    db.pragma_update(None, "synchronous", "NORMAL")?;
    let done = write(db, f);
    let waits = db
        .pragma_update(None, "synchronous", "FULL")
        .and_then(|()| db.pragma_query_value(None, "synchronous", |r| r.get::<_, i64>(0)));
    if !matches!(waits, Ok(SYNCHRONOUS_FULL)) {
        // Every write after this one would be taken for safe on disk when it is not, the
        // marker of an order about to be sent among them. Better not to go on at all.
        eprintln!("账本无法恢复等待磁盘的写入方式，进程退出：{waits:?}");
        std::process::abort();
    }
    done
}
/// What `PRAGMA synchronous` reads as when every commit waits for the disk.
const SYNCHRONOUS_FULL: i64 = 2;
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
/// The markets that ended within the last hour or have not ended, by id, with their end.
/// Every market ever seen keeps its `market_meta:` row, so reading all of them to find the
/// two or three that are current costs more each day the bot runs.
const RECENT_MARKETS: &str = "markets_recent";
pub(crate) const RECENT_MARKETS_MS: i64 = 3_600_000;
#[derive(Serialize, Deserialize)]
struct RecentMarkets {
    /// Every market that ends after this is in `ends`.
    since: i64,
    ends: std::collections::BTreeMap<String, i64>,
}
/// The stored markets that end after `after_ms`, read from every `market_meta:` row.
fn market_ends(db: &Connection, after_ms: i64) -> Result<std::collections::BTreeMap<String, i64>> {
    let mut ends = std::collections::BTreeMap::new();
    let mut q = db.prepare_cached(
        "SELECT substr(key,13),value FROM kv WHERE key>'market_meta:' AND key<'market_meta;'",
    )?;
    let mut rows = q.query([])?;
    while let Some(r) = rows.next()? {
        if let Ok(v) = serde_json::from_str::<Value>(r.get_ref(1)?.as_str()?)
            && let Some(end) = v["end"].as_i64()
            && end > after_ms
        {
            ends.insert(r.get(0)?, end);
        }
    }
    Ok(ends)
}
/// Stores a market's parameters. Nothing else may write a `market_meta:` row: the list of
/// recent markets is kept in step here.
pub fn put_market(db: &Connection, m: &crate::protocol::Market, now_ms: i64) -> Result<()> {
    put(db, &format!("market_meta:{}", m.id), m)?;
    let floor = now_ms.saturating_sub(RECENT_MARKETS_MS);
    let (mut recent, mut changed) = match get::<RecentMarkets>(db, RECENT_MARKETS)? {
        Some(recent) => (recent, false),
        // The first market stored by this version lists the ones stored before it.
        None => (
            RecentMarkets {
                since: floor,
                ends: market_ends(db, floor)?,
            },
            true,
        ),
    };
    if m.end <= recent.since {
        changed |= recent.ends.remove(&m.id).is_some();
    } else if recent.ends.get(&m.id) != Some(&m.end) {
        recent.ends.insert(m.id.clone(), m.end);
        changed = true;
    }
    if recent.ends.values().any(|end| *end <= floor) {
        recent.ends.retain(|_, end| *end > floor);
        recent.since = floor;
        changed = true;
    }
    if changed {
        put(db, RECENT_MARKETS, &recent)?;
    }
    Ok(())
}
/// The ids of the stored markets that end after `after_ms`.
pub fn markets_ending_after(
    db: &Connection,
    after_ms: i64,
) -> Result<std::collections::BTreeSet<String>> {
    if let Some(recent) = get::<RecentMarkets>(db, RECENT_MARKETS)?
        && after_ms >= recent.since
    {
        return Ok(recent
            .ends
            .into_iter()
            .filter(|(_, end)| *end > after_ms)
            .map(|(id, _)| id)
            .collect());
    }
    // A ledger no market was stored in by this version, or a time before the list starts.
    Ok(market_ends(db, after_ms)?.into_keys().collect())
}
/// Whether any market's parameters are stored.
pub fn any_market(db: &Connection) -> Result<bool> {
    Ok(db
        .prepare_cached(
            "SELECT EXISTS(SELECT 1 FROM kv WHERE key>'market_meta:' AND key<'market_meta;')",
        )?
        .query_row([], |r| r.get(0))?)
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
pub const CONTROL_EPOCH_KEY: &str = "control_epoch";

/// Monotonic epoch bumped on every pause, emergency stop, or resume so in-flight waits and
/// stale catch-up gaps can never execute across control state transitions (B02).
pub fn control_epoch(db: &Connection) -> Result<u64> {
    Ok(get::<u64>(db, CONTROL_EPOCH_KEY)?.unwrap_or(0))
}

pub fn bump_control_epoch(db: &Connection) -> Result<u64> {
    let next = control_epoch(db)?.saturating_add(1);
    put(db, CONTROL_EPOCH_KEY, &next)?;
    Ok(next)
}

fn invalidate_waits_on_pause(db: &Connection) -> Result<()> {
    let _ = bump_control_epoch(db)?;
    // Clear persisted short-wait book queue and shadow requotes so paused/resumed trading never
    // replays pre-pause waits or requotes.
    db.prepare_cached("DELETE FROM kv WHERE key='pending_waits' OR (key>'shadow_requote:' AND key<'shadow_requote;')")?
        .execute([])?;
    Ok(())
}

fn invalidate_pending_on_control(db: &Connection, reason: &str, time: i64) -> Result<()> {
    invalidate_waits_on_pause(db)?;
    let _ = crate::net_pos::clear_all_active_gaps(db, reason, time)?;
    Ok(())
}

/// What a person's last resume leaves behind. They have looked at everything from before
/// it: a reason to pause that comes back is news again, and orders from before it no
/// longer count as failures in a row.
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default)]
pub struct Resumed {
    /// The `control_epoch` it started. No other resume has the same.
    pub epoch: u64,
    /// The newest order made before it, as a row of `intents`.
    pub order: i64,
}
const RESUMED_KEY: &str = "resumed";
pub fn resumed(db: &Connection) -> Result<Resumed> {
    Ok(get(db, RESUMED_KEY)?.unwrap_or_default())
}

/// The pauses in force: the alert each was told with, or one of the words below for a
/// cause without an alert of its own. A person's resume ends them all.
const CAUSES_KEY: &str = "pause_causes";
/// A person's pause or emergency stop, as a cause.
const BY_HAND: &str = "control";
/// Whatever paused opening before causes were kept.
const UNTOLD: &str = "untold";
/// How many pauses in a row may end by themselves. More than that means something keeps
/// orders from getting their result in time, and a person has to look.
pub const LIFTS_IN_A_ROW: u32 = 3;
/// How many have, since a person resumed or an order got its result in time.
const LIFTS_KEY: &str = "pause_lifts";
/// What the message is called that opening goes on by itself.
pub const LIFTED: &str = "自动恢复开仓";
/// How the end of a pause without a person is kept with the other changes of control.
pub const LIFT: &str = "Lift";
/// The last reminder that opening is still paused, with the resume it came after and its
/// time: see `check::remind_paused`.
pub(crate) const REMINDED_KEY: &str = "pause_reminded";

/// The alert that tells of the pause `id`. A person's resume makes it another.
fn pause_alert(db: &Connection, id: &str) -> Result<String> {
    Ok(format!("risk:{id}@{}", resumed(db)?.epoch))
}
/// Adds `cause` to the pauses in force. Call it before the pause itself is kept.
fn caused(db: &Connection, cause: &str) -> Result<()> {
    let paused = flag(db, "pause")?;
    let mut all: Vec<String> = match get(db, CAUSES_KEY)? {
        Some(kept) if paused => kept,
        // Paused by a version that kept no causes. Whatever it was still stands.
        None if paused => vec![UNTOLD.to_owned()],
        _ => vec![],
    };
    if !all.iter().any(|kept| kept == cause) {
        all.push(cause.to_owned());
        put(db, CAUSES_KEY, &all)?;
    }
    Ok(())
}
/// The alerts of the pauses in force, where the ledger knows them all.
pub(crate) fn pauses_in_force(db: &Connection) -> Result<Option<Vec<String>>> {
    let all = get::<Vec<String>>(db, CAUSES_KEY)?;
    Ok(all.filter(|all| !all.iter().any(|cause| cause == UNTOLD)))
}

/// Pauses opening and says why. The same `id` is told once until a person resumes, and
/// again when it pauses after that. A person ends it, or [`unpause`] for this `id`.
pub fn pause(db: &Connection, id: &str, message: &str) -> Result<()> {
    let t = now();
    let alert = pause_alert(db, id)?;
    caused(db, &alert)?;
    put(db, "pause", &true)?;
    // Automatic pauses (e.g. PartialCancelled / Unknown) immediately cancel all pending waits
    // and bump `control_epoch`, while leaving diagnostic `pending_gaps` inspectable until
    // `Control::Resume` clears all pre-pause gaps before reopening.
    invalidate_waits_on_pause(db)?;
    emit(db, &alert, "暂停新开仓", t, message)?;
    Ok(())
}
/// Whether a pause that ends by itself may still do so: not after `LIFTS_IN_A_ROW` of them.
pub fn lifts_left(db: &Connection) -> Result<bool> {
    Ok(get::<u32>(db, LIFTS_KEY)?.unwrap_or(0) < LIFTS_IN_A_ROW)
}
/// Whether the pause `id` is one of those in force.
pub fn paused_for(db: &Connection, id: &str) -> Result<bool> {
    if !flag(db, "pause")? {
        return Ok(false);
    }
    let cause = pause_alert(db, id)?;
    Ok(get::<Vec<String>>(db, CAUSES_KEY)?.is_some_and(|all| all.contains(&cause)))
}
/// Whether one of the pauses in force is for an order that still showed as open when it
/// should have matched or ended. Such a pause ends by itself on fewer results than one for
/// an order without a result: see `ends_by_itself` in `check`.
pub fn paused_for_shown_open(db: &Connection) -> Result<bool> {
    let shown = format!("risk:{}", crate::orders::shown_open_key(""));
    Ok(flag(db, "pause")?
        && get::<Vec<String>>(db, CAUSES_KEY)?
            .is_some_and(|all| all.iter().any(|cause| cause.starts_with(&shown))))
}
/// Whether the pause in force can end without a person: each of its causes is an order
/// that still has no result, or one that still shows as open when it should have matched
/// and that the venue has not taken out of its book, and nothing else stops trading.
pub fn may_end_by_itself(db: &Connection) -> Result<bool> {
    if !flag(db, "pause")? || flag(db, "emergency")? || flag(db, "reorg")? || !lifts_left(db)? {
        return Ok(false);
    }
    let Some(all) = get::<Vec<String>>(db, CAUSES_KEY)?.filter(|all| !all.is_empty()) else {
        return Ok(false);
    };
    // Spelled like the partial index `unresolved`: see `pending`.
    let mut q =
        db.prepare_cached("SELECT hash,status FROM intents WHERE status IN ('UNKNOWN','PENDING')")?;
    let open = q
        .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let mut ending = vec![];
    for (hash, status) in open {
        if status == "UNKNOWN" {
            ending.push(pause_alert(db, &crate::orders::unsettled_key(&hash))?);
        }
        // An order the venue took out of its book had rested there. That waits for a
        // person, and so does one whose removal a version answered that did not keep how.
        let shown = crate::orders::shown_open_key(&hash);
        if get::<Value>(db, &shown)?.is_some_and(|sent| {
            sent["cancel_requested"] != true
                || sent["not_held"] == true
                || sent["removal_unclear"] == true
        }) {
            ending.push(pause_alert(db, &shown)?);
        }
    }
    Ok(all.iter().all(|cause| ending.contains(cause)))
}
/// Takes back the pause `id`: what it stood for has turned out well, as `note` tells. If
/// nothing else keeps opening paused, opening goes on, and what the pause left over is
/// dropped as after a person's resume. It does not go on under an emergency or
/// reorganisation stop, nor when `LIFTS_IN_A_ROW` pauses before this one ended this way:
/// then a person has to resume. Returns whether opening goes on.
pub fn unpause(db: &Connection, id: &str, note: &str) -> Result<bool> {
    if !flag(db, "pause")? || flag(db, "emergency")? || flag(db, "reorg")? {
        return Ok(false);
    }
    let Some(mut all) = get::<Vec<String>>(db, CAUSES_KEY)? else {
        return Ok(false);
    };
    let cause = pause_alert(db, id)?;
    let Some(at) = all.iter().position(|kept| *kept == cause) else {
        return Ok(false);
    };
    all.remove(at);
    if !all.is_empty() {
        put(db, CAUSES_KEY, &all)?;
        return Ok(false);
    }
    let t = now();
    let lifts = get::<u32>(db, LIFTS_KEY)?.unwrap_or(0);
    if lifts >= LIFTS_IN_A_ROW {
        let stays = pause_alert(db, "lifts")?;
        put(db, CAUSES_KEY, &[&stays])?;
        let resume = crate::check::resume_command(flag(db, "live")?);
        let body = format!(
            "连续 {} 笔订单的结果确认得太慢，已自动恢复 {lifts} 次，这次保持暂停\n{note}\n请检查网络、节点和 Predict 接口，核对持仓后在服务器上执行 {resume} 解除",
            lifts + 1
        );
        emit(db, &stays, "暂停新开仓", t, &body)?;
        return Ok(false);
    }
    put(db, "pause", &false)?;
    put(db, LIFTS_KEY, &(lifts + 1))?;
    db.prepare_cached("DELETE FROM kv WHERE key IN (?,?)")?
        .execute([CAUSES_KEY, REMINDED_KEY])?;
    let why = "订单结果已确认，自动恢复开仓，清理暂停期间旧待补漏单";
    invalidate_pending_on_control(db, why, t)?;
    audit(db, "control", LIFT)?;
    let body = format!("{note}\n没有别的暂停原因，已自动恢复开仓");
    emit(db, &format!("lift:{cause}"), LIFTED, t, &body)?;
    Ok(true)
}
/// An order got its result in time. A pause for one that does not may end by itself again.
pub fn settled_in_time(db: &Connection) -> Result<()> {
    db.prepare_cached("DELETE FROM kv WHERE key=?")?
        .execute([LIFTS_KEY])?;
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
impl Control {
    /// What it is called, on the message about it as well.
    pub fn title(self) -> &'static str {
        match self {
            Self::Pause => "暂停新开仓",
            Self::Emergency => "紧急停止",
            Self::Resume => "本地恢复",
        }
    }
}
/// Why trading may not be resumed now, for the person who asks for it.
pub fn resume_refused(db: &Connection) -> Result<Option<String>> {
    if flag(db, "reorg")? {
        let recover = crate::check::recover_command(flag(db, "live")?);
        return Ok(Some(format!("链重组停机中，先在服务器上执行 {recover}")));
    }
    let waiting = pending(db, None)?;
    Ok(waiting.then(|| {
        format!(
            "有订单还没有结果，核对完才能恢复。超过 10 分钟还没有结果，执行 {} 查看并人工了结",
            crate::check::SETTLE
        )
    }))
}
pub fn control(db: &Connection, action: Control) -> Result<()> {
    if action == Control::Resume {
        if let Some(why) = resume_refused(db)? {
            bail!(why);
        }
        put(db, "emergency", &false)?;
        db.prepare_cached("DELETE FROM kv WHERE key IN (?,?)")?
            .execute([CAUSES_KEY, LIFTS_KEY])?;
    } else {
        caused(db, BY_HAND)?;
    }
    put(db, "pause", &(action != Control::Resume))?;
    if action == Control::Emergency {
        put(db, "emergency", &true)?;
    }
    let why = match action {
        Control::Pause => "已暂停新开仓，作废此前待补漏单",
        Control::Emergency => "已触发紧急停止，作废此前待补漏单",
        Control::Resume => "恢复开仓，清理停机前旧待补漏单",
    };
    invalidate_pending_on_control(db, why, now())?;
    if action == Control::Resume {
        let order = db.query_row("SELECT ifnull(max(rowid),0) FROM intents", [], |r| r.get(0))?;
        let epoch = control_epoch(db)?;
        put(db, RESUMED_KEY, &Resumed { epoch, order })?;
        crate::risk::TotalLoss::resumed(db, now())?;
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
/// Whether an order other than `own` is open.
pub fn pending_but(db: &Connection, own: Option<&str>) -> Result<bool> {
    Ok(db
        .prepare_cached("SELECT EXISTS(SELECT 1 FROM intents WHERE status IN ('UNKNOWN','PENDING') AND (?1 IS NULL OR hash<>?1))")?
        .query_row([own], |r| r.get(0))?)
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
    // How late a fill is seen tells how the chain feed does. Bets on Polymarket come by
    // another way, `report::latency` has them.
    let mut q=db.prepare("SELECT source_ms,observed_ms,history OR (id>'poly:' AND id<'poly;'),decision_us,submit_us,fill_us,reason FROM decisions ORDER BY rowid DESC LIMIT 10000")?;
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
    let (total, failed, incomplete, pending_orders, cancelled_orders): (i64, i64, i64, i64, i64) =
        db.query_row(
            "SELECT count(*),
                    count(*) FILTER(WHERE status='FAILED'),
                    count(*) FILTER(WHERE status!='FILLED'),
                    count(*) FILTER(WHERE status IN ('PENDING','UNKNOWN')),
                    count(*) FILTER(WHERE status IN ('CANCELLED','PARTIAL_CANCELLED'))
             FROM intents",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
        )?;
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
    Ok(json!({
        "samples": decisions.len(),
        "percentiles": [50, 95, 99],
        "source_seconds_upper": percentile(lag),
        "decision_us": percentile(decisions),
        (submission): percentile(submit),
        (fill): percentile(confirm),
        "reasons": counts,
        "orders": total,
        "incomplete": incomplete,
        "pending_orders": pending_orders,
        "cancelled_orders": cancelled_orders,
        "failed": failed,
        "failure_rate_ppm": (failed * 1_000_000).checked_div(total)
    }))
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
    /// Like `atomic`, but the reply comes before the disk has confirmed the write, as with
    /// `urgent_unsynced`. For notes that are of no consequence to anything the bot does and
    /// come often, so that no decision waits behind a disk that is busy with them.
    pub async fn aside<T: Send + 'static>(
        &self,
        f: impl FnOnce(&Connection) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        self.run(move |c| unsynced(c, f)).await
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
    /// Like `urgent`, but the reply comes once the transaction is in the ledger's log, before
    /// the disk has confirmed it. For the decision on a fresh fill, which used to wait for the
    /// disk twice before an order left: once here and once for the send marker.
    ///
    /// Nothing is lost when the process ends, since the system has the write. After a power
    /// cut the ledger can lack the last of these, and then it lacks everything written after
    /// them as well: the log is kept whole up to a point. So the ledger is always a state the
    /// bot was in. What must not go back on anything outside, such as the marker of an order
    /// about to be sent, a stop, or a message handed to Telegram, is written with `urgent`,
    /// `atomic` or `run`, which wait for the disk and with that for all that came before.
    pub async fn urgent_unsynced<T: Send + 'static>(
        &self,
        f: impl FnOnce(&Connection) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        Self::send(&self.first, move |c| unsynced(c, f)).await
    }
    /// Runs on the priority lane without opening a write transaction until the caller needs one.
    pub async fn urgent_run<T: Send + 'static>(
        &self,
        f: impl FnOnce(&mut Connection) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        Self::send(&self.first, f).await
    }
}

/// Retention window for high-volume non-ledger tables (`books`, `market_frames`, and
/// non-chain `raw` noise). Trade ledgers (`intents`, `decisions`, `alerts`, `audit`,
/// `raw` chain/rest fills, `winner:*`, `market_meta:*`) are never pruned.
pub const PRUNE_RETENTION_MS: i64 = 7 * 86_400_000;
const PRUNE_BATCH: i64 = 5_000;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PruneStats {
    pub books: usize,
    pub market_frames: usize,
    pub raw_noise: usize,
}

/// One stretch of a walk through all rows of `kv` under a prefix, for those that can go.
/// The next one starts where it stopped, and at the front again after the last row, so that
/// no number of rows that have to stay can keep it from the ones behind them.
struct Walk {
    cursor: &'static str,
    /// The last row looked at. None: that was the end.
    stopped: Option<String>,
    found: Vec<(String, String)>,
}
impl Walk {
    fn next(
        c: &Connection,
        prefix: &str,
        cursor: &'static str,
        goes: impl Fn(&str, &Value) -> Result<bool>,
    ) -> Result<Self> {
        let from = get::<String>(c, cursor)?.filter(|k| k.starts_with(prefix));
        // The character after the colon that ends the prefix.
        let end = format!("{};", prefix.trim_end_matches(':'));
        let most = PRUNE_BATCH * 4;
        let mut q = c.prepare_cached(
            "SELECT key,value FROM kv WHERE key>?1 AND key<?2 ORDER BY key LIMIT ?3",
        )?;
        let mut rows = q.query(params![from.as_deref().unwrap_or(prefix), end, most])?;
        let (mut looked_at, mut last, mut found) = (0, None, vec![]);
        while found.len() < PRUNE_BATCH as usize
            && let Some(row) = rows.next()?
        {
            let (key, raw): (String, String) = (row.get(0)?, row.get(1)?);
            looked_at += 1;
            if let Ok(value) = serde_json::from_str(&raw)
                && goes(&key[prefix.len()..], &value)?
            {
                found.push((key.clone(), raw));
            }
            last = Some(key);
        }
        let more = looked_at == most || found.len() == PRUNE_BATCH as usize;
        Ok(Self {
            cursor,
            stopped: last.filter(|_| more),
            found,
        })
    }
}

/// Deletes expired rows from high-volume non-ledger tables in bounded batches while
/// strictly preserving all open/unresolved markets and all trade/decision/review history,
/// followed by a non-blocking passive WAL checkpoint.
pub fn prune(c: &mut Connection, now_ms: i64) -> Result<PruneStats> {
    let cutoff = now_ms.saturating_sub(PRUNE_RETENTION_MS);
    if cutoff <= 0 {
        return Ok(PruneStats::default());
    }
    // These rows are looked through before the write lock is taken, some at a time (C05).
    let before = |v: &Value, key: &str| v[key].as_i64().is_some_and(|ms| ms > 0 && ms < cutoff);
    let diags = Walk::next(c, "diag:", "prune_diag_cursor", |_, v| {
        Ok(before(v, "recorded_ms"))
    })?;
    let closed_tracks = Walk::next(c, "net_track_closed:", "prune_net_closed_cursor", |_, v| {
        Ok(before(v, "last_updated_ms"))
    })?;
    // Tracking of a market that is settled, left behind by an older version.
    let old_tracks = Walk::next(c, "net_track:", "prune_net_cursor", |rest, _| {
        let market = rest.split(':').next().unwrap_or("");
        Ok(get::<Value>(c, &format!("winner:{market}"))?.is_some())
    })?;
    // The book a decision saw, by the time `pin_book_evidence` last wrote it.
    let book_evidence = Walk::next(c, "book_ev:", "prune_book_ev_cursor", |_, v| {
        Ok(before(v, "updated_ms"))
    })?;
    // What was sold of a side of a round on Polymarket, by when the last of it was.
    let poly_sales = Walk::next(c, "poly_sold:", "prune_poly_sold_cursor", |_, v| {
        Ok(before(v, "at"))
    })?;
    let stats = write(c, |tx| {
        let mut protected = std::collections::BTreeSet::<String>::new();
        // Never prune snapshots for markets with unresolved orders.
        {
            let mut q = tx.prepare_cached(
                "SELECT DISTINCT market FROM intents WHERE status IN ('UNKNOWN','PENDING')",
            )?;
            for row in q.query_map([], |r| r.get::<_, String>(0))? {
                protected.insert(row?);
            }
        }
        // Never prune snapshots for markets with an open strategy position.
        if let Some(portfolio) = get::<Value>(tx, "portfolio")?
            && let Some(positions) = portfolio.get("positions").and_then(Value::as_object)
        {
            for (market, pos) in positions {
                let qty = pos.get("qty").and_then(Value::as_str).unwrap_or("0");
                if qty != "0" && qty != "0.0" {
                    protected.insert(crate::orders::pos_market(market).to_owned());
                }
            }
        }
        let protected_list: Vec<String> = protected.iter().cloned().collect();
        let not_in = if protected_list.is_empty() {
            String::new()
        } else {
            let placeholders = (0..protected_list.len())
                .map(|i| format!("?{}", i + 3))
                .collect::<Vec<_>>()
                .join(",");
            format!(" AND market NOT IN ({placeholders})")
        };
        let mut bind_params: Vec<rusqlite::types::Value> =
            Vec::with_capacity(2 + protected_list.len());
        bind_params.push(rusqlite::types::Value::Integer(cutoff));
        bind_params.push(rusqlite::types::Value::Integer(PRUNE_BATCH));
        for m in &protected_list {
            bind_params.push(rusqlite::types::Value::Text(m.clone()));
        }
        // 1. Old orderbook snapshots (uses `books_observed` index; skips protected markets in SQL).
        let mut book_ids = Vec::<i64>::new();
        {
            let sql = format!(
                "SELECT rowid FROM books WHERE observed_ms<?1{not_in} ORDER BY observed_ms ASC LIMIT ?2"
            );
            let mut q = tx.prepare(&sql)?;
            for row in q.query_map(rusqlite::params_from_iter(bind_params.iter()), |r| {
                r.get::<_, i64>(0)
            })? {
                book_ids.push(row?);
            }
        }
        let mut del_book = tx.prepare_cached("DELETE FROM books WHERE rowid=?1")?;
        for rowid in &book_ids {
            del_book.execute([rowid])?;
        }
        // 2. Old market parameter frames (uses `market_frames_observed` index; skips protected markets in SQL).
        let mut frame_keys = Vec::<(String, i64)>::new();
        {
            let sql = format!(
                "SELECT market,observed_ms FROM market_frames WHERE observed_ms<?1{not_in} ORDER BY observed_ms ASC LIMIT ?2"
            );
            let mut q = tx.prepare(&sql)?;
            for row in q.query_map(rusqlite::params_from_iter(bind_params.iter()), |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?))
            })? {
                frame_keys.push(row?);
            }
        }
        let mut del_frame =
            tx.prepare_cached("DELETE FROM market_frames WHERE market=?1 AND observed_ms=?2")?;
        for (market, obs) in &frame_keys {
            del_frame.execute(params![market, obs])?;
        }
        // 3. Non-ledger raw chatter (`unmapped` market fills, own `signer` transfers, and what
        //    `crate::ahead` saw pushed). Never touches `source='chain'` or `source='rest'`
        //    trade evidence.
        let mut raw_keys = Vec::<(String, String)>::new();
        {
            let mut q = tx.prepare_cached(
                "SELECT source,id FROM raw WHERE source IN ('unmapped','signer','ahead') AND observed_ms<?1 ORDER BY observed_ms ASC LIMIT ?2",
            )?;
            for row in q.query_map(params![cutoff, PRUNE_BATCH], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
            })? {
                raw_keys.push(row?);
            }
        }
        let mut del_raw = tx.prepare_cached("DELETE FROM raw WHERE source=?1 AND id=?2")?;
        for (source, id) in &raw_keys {
            del_raw.execute(params![source, id])?;
        }
        // 4. The rows found above. Tracking of a settled market is kept with the closed ones
        //    until it is old enough as well.
        for (key, raw) in &old_tracks.found {
            if let Some(rest) = key.strip_prefix("net_track:") {
                tx.prepare_cached("INSERT OR REPLACE INTO kv VALUES(?,?)")?
                    .execute(params![format!("net_track_closed:{rest}"), raw])?;
            }
        }
        let mut del_kv = tx.prepare_cached("DELETE FROM kv WHERE key=?1")?;
        for walk in [
            &diags,
            &closed_tracks,
            &old_tracks,
            &book_evidence,
            &poly_sales,
        ] {
            for (key, _) in &walk.found {
                // Kept as long as the snapshots of its market are.
                let market = key.strip_prefix("book_ev:");
                if market.is_some_and(|m| protected.contains(m)) {
                    continue;
                }
                del_kv.execute([key])?;
            }
            match &walk.stopped {
                Some(key) => put(tx, walk.cursor, key)?,
                None => _ = del_kv.execute([walk.cursor])?,
            }
        }
        Ok(PruneStats {
            books: book_ids.len(),
            market_frames: frame_keys.len(),
            raw_noise: raw_keys.len(),
        })
    })?;
    // Non-blocking passive checkpoint keeps the WAL file from growing unboundedly over 7x24 runs.
    let _ = c.execute_batch("PRAGMA wal_checkpoint(PASSIVE);");
    Ok(stats)
}

/// How much of a page a row of `bytes` takes in a table. What is too long for the tree goes
/// into pages of its own, and a table without a rowid keeps little in the tree: the numbers
/// are those of SQLite's file format, for pages of 4096 bytes.
fn on_disk(bytes: i64, rowid: bool) -> i64 {
    const PAGE: i64 = 4096;
    const LEAST: i64 = (PAGE - 12) * 32 / 255 - 23;
    let most = match rowid {
        true => PAGE - 35,
        false => (PAGE - 12) * 64 / 255 - 23,
    };
    if bytes <= most {
        return bytes;
    }
    let even = LEAST + (bytes - LEAST) % (PAGE - 4);
    let kept = if even <= most { even } else { LEAST };
    kept + (bytes - kept + PAGE - 5) / (PAGE - 4) * PAGE
}
/// What takes the most room in the ledger: what it is, how many rows, and about how many
/// bytes. Rows are counted along an index, and few of them are measured, so a ledger of
/// gigabytes is not read for it.
pub fn weights(c: &Connection) -> Result<Vec<(&'static str, i64, i64)>> {
    let mut forms =
        c.prepare_cached("SELECT sql FROM sqlite_master WHERE type='table' AND name=?")?;
    let mut rowid = |table: &str| -> Result<bool> {
        let made: String = forms.query_row([table], |r| r.get(0))?;
        Ok(!made.to_ascii_uppercase().contains("WITHOUT ROWID"))
    };
    let (raw, kv, frames) = (rowid("raw")?, rowid("kv")?, rowid("market_frames")?);
    let mut all = vec![];
    for (what, source) in [
        ("平台接口的成交记录", "rest"),
        ("按账号补账的成交记录", "signer"),
        ("链上成交", "chain"),
        ("其他市场的成交", "unmapped"),
        ("提前看的记录", "ahead"),
    ] {
        let (rows, bytes) = raw_weight(c, source, raw)?;
        all.push((what, rows, bytes));
    }
    let mut add = |what, rows: &str, sizes: &str, rowid| -> Result<()> {
        let rows: i64 = c.query_row(rows, [], |r| r.get(0))?;
        let each = mean(&mut c.prepare(sizes)?, [], rowid)?;
        all.push((what, rows, each * rows));
        Ok(())
    };
    // Of these, as many from either end: one end can be of an older version.
    for (what, prefix) in [
        ("决策用到的盘口（旧格式）", "book_ev"),
        ("决策明细", "diag"),
    ] {
        let of = format!("FROM kv WHERE key>'{prefix}:' AND key<'{prefix};'");
        let some = |way| {
            format!(
                "SELECT * FROM (SELECT length(key)+octet_length(value) {of} ORDER BY key {way} LIMIT 50)"
            )
        };
        let sizes = format!("{} UNION ALL {}", some("ASC"), some("DESC"));
        add(what, &format!("SELECT count(*) {of}"), &sizes, kv)?;
    }
    add(
        "盘口快照",
        "SELECT count(*) FROM (SELECT 1 FROM books WHERE observed_ms>=0 LIMIT 1000000)",
        "SELECT length(market)+octet_length(snapshot)+12 FROM books ORDER BY observed_ms DESC LIMIT 100",
        true,
    )?;
    add(
        "市场信息",
        "SELECT count(*) FROM market_frames",
        "SELECT length(market)+octet_length(metadata)+18 FROM market_frames LIMIT 100",
        frames,
    )?;
    all.retain(|(_, rows, _)| *rows > 0);
    all.sort_by_key(|(_, _, bytes)| std::cmp::Reverse(*bytes));
    Ok(all)
}
/// The mean room that rows of these lengths take. The head of a row and its place in the page
/// are a few bytes more.
fn mean(q: &mut rusqlite::Statement, of: impl rusqlite::Params, rowid: bool) -> Result<i64> {
    let sizes: Vec<i64> = q
        .query_map(of, |r| r.get(0))?
        .collect::<rusqlite::Result<_>>()?;
    let sum: i64 = sizes.iter().map(|n| on_disk(n + 10, rowid)).sum();
    Ok(sum / (sizes.len() as i64).max(1))
}
/// How many raw rows of this source there are, and about how many bytes. Older versions kept
/// more of a trade than this one: so some are measured from every part of the time they are of.
fn raw_weight(c: &Connection, source: &str, rowid: bool) -> Result<(i64, i64)> {
    const PARTS: i64 = 20;
    let ends = c.query_row(
        "SELECT (SELECT min(observed_ms) FROM raw WHERE source=?1),
                (SELECT max(observed_ms) FROM raw WHERE source=?1)",
        [source],
        |r| Ok((r.get::<_, Option<i64>>(0)?, r.get::<_, Option<i64>>(1)?)),
    )?;
    let (Some(from), Some(to)) = ends else {
        return Ok((0, 0));
    };
    let step = (to - from) / PARTS + 1;
    let mut count = c.prepare_cached(
        "SELECT count(*) FROM raw WHERE source=? AND observed_ms>=? AND observed_ms<?",
    )?;
    let mut sizes = c.prepare_cached(
        "SELECT length(source)+length(id)+octet_length(payload)+6 FROM raw
         WHERE source=? AND observed_ms>=? AND observed_ms<? ORDER BY observed_ms LIMIT 10",
    )?;
    let (mut rows, mut bytes) = (0, 0);
    for part in 0..PARTS {
        let of = params![source, from + part * step, from + (part + 1) * step];
        let n: i64 = count.query_row(of, |r| r.get(0))?;
        rows += n;
        bytes += n * mean(&mut sizes, of, rowid)?;
    }
    Ok((rows, bytes))
}
/// "1.9 GB", or "47 MB".
pub fn size_cn(bytes: i64) -> String {
    let mb = bytes as f64 / (1024.0 * 1024.0);
    match mb >= 1024.0 {
        true => format!("{:.1} GB", mb / 1024.0),
        false => format!("{mb:.0} MB"),
    }
}

/// Bounded scan cap for `health_stats` on high-volume snapshot tables so a bloated 20 GB
/// SQLite file never stalls the web console or evicts the SQLite page cache.
const HEALTH_SCAN_CAP: i64 = 20_000;

/// Read-only SQLite health & capacity telemetry: page/free bytes, table row counts,
/// recent 1h/24h/7d growth on high-volume snapshot tables, and the last prune record.
/// Uses O(log N) rowid bounds and capped index scans so even a 20 GB DB responds in milliseconds.
pub fn health_stats(c: &Connection, now_ms: i64) -> Result<Value> {
    let page_count: i64 = c.query_row("PRAGMA page_count", [], |r| r.get(0))?;
    let page_size: i64 = c.query_row("PRAGMA page_size", [], |r| r.get(0))?;
    let freelist_count: i64 = c.query_row("PRAGMA freelist_count", [], |r| r.get(0))?;
    let journal_mode: String = c
        .query_row("PRAGMA journal_mode", [], |r| r.get(0))
        .unwrap_or_else(|_| "unknown".into());
    let size_bytes = page_count.saturating_mul(page_size);
    let free_bytes = freelist_count.saturating_mul(page_size);

    let count_of =
        |sql: &str| -> Result<i64> { Ok(c.prepare_cached(sql)?.query_row([], |r| r.get(0))?) };
    let count_since_capped = |sql: &str, since: i64| -> Result<(i64, bool)> {
        let n: i64 = c
            .prepare_cached(sql)?
            .query_row(params![since, HEALTH_SCAN_CAP + 1], |r| r.get(0))?;
        Ok((n.min(HEALTH_SCAN_CAP), n > HEALTH_SCAN_CAP))
    };
    let h1 = now_ms.saturating_sub(3_600_000);
    let h24 = now_ms.saturating_sub(86_400_000);
    let d7 = now_ms.saturating_sub(7 * 86_400_000);

    // Fast O(log N) estimate for `books` when rowid span exceeds HEALTH_SCAN_CAP (avoids
    // multi-second full index scans across millions of snapshots on pre-compaction 20 GB DBs).
    let (books_min, books_max): (i64, i64) = c
        .prepare_cached("SELECT coalesce(min(rowid),0), coalesce(max(rowid),0) FROM books")?
        .query_row([], |r| Ok((r.get(0)?, r.get(1)?)))?;
    let (books_count, books_approx) = if books_max == 0 {
        (0, false)
    } else if books_max.saturating_sub(books_min) <= HEALTH_SCAN_CAP {
        (count_of("SELECT count(*) FROM books")?, false)
    } else {
        (books_max.saturating_sub(books_min).saturating_add(1), true)
    };

    let (books_1h, books_1h_capped) = count_since_capped(
        "SELECT count(*) FROM (SELECT 1 FROM books WHERE observed_ms>=?1 LIMIT ?2)",
        h1,
    )?;
    let (books_24h, books_24h_capped) = count_since_capped(
        "SELECT count(*) FROM (SELECT 1 FROM books WHERE observed_ms>=?1 LIMIT ?2)",
        h24,
    )?;
    let (books_7d, books_7d_capped) = if books_24h_capped {
        (books_24h, true)
    } else {
        count_since_capped(
            "SELECT count(*) FROM (SELECT 1 FROM books WHERE observed_ms>=?1 LIMIT ?2)",
            d7,
        )?
    };
    let (raw_count, raw_capped) = {
        let n: i64 = c
            .prepare_cached(
                "SELECT count(*) FROM (SELECT 1 FROM raw WHERE source IN ('chain','poly','rest','unmapped','signer') AND observed_ms>=0 LIMIT ?1)",
            )?
            .query_row([HEALTH_SCAN_CAP * 5 + 1], |r| r.get(0))?;
        (n.min(HEALTH_SCAN_CAP * 5), n > HEALTH_SCAN_CAP * 5)
    };
    let (kv_count, kv_capped) = {
        let n: i64 = c
            .prepare_cached("SELECT count(*) FROM (SELECT 1 FROM kv LIMIT ?1)")?
            .query_row([HEALTH_SCAN_CAP + 1], |r| r.get(0))?;
        (n.min(HEALTH_SCAN_CAP), n > HEALTH_SCAN_CAP)
    };
    let diag_count: i64 = c
        .prepare_cached(
            "SELECT count(*) FROM (SELECT 1 FROM kv WHERE key>'diag:' AND key<'diag;' LIMIT ?1)",
        )?
        .query_row([HEALTH_SCAN_CAP + 1], |r| r.get::<_, i64>(0))?
        .min(HEALTH_SCAN_CAP);
    let last_prune = get::<Value>(c, "last_prune")?;

    Ok(json!({
        "size_bytes": size_bytes,
        "free_bytes": free_bytes,
        "page_count": page_count,
        "page_size": page_size,
        "freelist_count": freelist_count,
        "journal_mode": journal_mode,
        "retention_days": PRUNE_RETENTION_MS / 86_400_000,
        "books_approx": books_approx,
        "books_growth_capped": books_1h_capped || books_24h_capped || books_7d_capped,
        "tables": {
            "decisions": count_of("SELECT count(*) FROM decisions")?,
            "intents": count_of("SELECT count(*) FROM intents")?,
            "books": books_count,
            "market_frames": count_of("SELECT count(*) FROM (SELECT 1 FROM market_frames WHERE observed_ms>=0 LIMIT 50001)")?.min(50_000),
            "raw": raw_count,
            "raw_capped": raw_capped,
            "alerts": count_of("SELECT count(*) FROM alerts")?,
            "delivery": count_of("SELECT count(*) FROM delivery")?,
            "audit": count_of("SELECT count(*) FROM audit")?,
            "kv": kv_count,
            "kv_capped": kv_capped,
            "diag_kv": diag_count,
        },
        "growth": {
            "books_1h": books_1h,
            "books_24h": books_24h,
            "books_7d": books_7d,
            "decisions_1h": count_since_capped("SELECT count(*) FROM (SELECT 1 FROM decisions WHERE observed_ms>=?1 LIMIT ?2)", h1)?.0,
            "decisions_24h": count_since_capped("SELECT count(*) FROM (SELECT 1 FROM decisions WHERE observed_ms>=?1 LIMIT ?2)", h24)?.0,
            "decisions_7d": count_since_capped("SELECT count(*) FROM (SELECT 1 FROM decisions WHERE observed_ms>=?1 LIMIT ?2)", d7)?.0,
            "frames_24h": count_since_capped("SELECT count(*) FROM (SELECT 1 FROM market_frames WHERE observed_ms>=?1 LIMIT ?2)", h24)?.0,
        },
        "last_prune": last_prune,
    }))
}

/// Cryptographically random lowercase hex string (`bytes * 2` chars) for unique lease IDs
/// and collision-free compaction sidecar files even when container PID is always 1.
pub fn random_hex(bytes: usize) -> Result<String> {
    let mut buf = vec![0u8; bytes.max(1)];
    getrandom::getrandom(&mut buf).map_err(|e| anyhow::anyhow!("随机数生成失败：{e}"))?;
    let mut out = String::with_capacity(buf.len() * 2);
    for b in buf {
        use std::fmt::Write as _;
        let _ = write!(&mut out, "{b:02x}");
    }
    Ok(out)
}

/// Canonical maintenance/inode lock file path shared by `compact` and everything else (A14).
/// - `run`, `web` and every other command hold a SHARED lock here so they can run side-by-side.
/// - `compact` holds an EXCLUSIVE lock here so it can never swap the SQLite inode while
///   any of them has open file handles.
pub fn lock_path(path: &Path) -> std::path::PathBuf {
    path.with_extension("lock")
}

/// Exclusive daemon lock file path held only by `run` so two bot daemons can never
/// run concurrently on the same ledger while still allowing `web` consoles to attach.
pub fn runner_lock_path(path: &Path) -> std::path::PathBuf {
    path.with_extension("run.lock")
}

/// Guard holding both the shared maintenance lock (`.lock`) and the exclusive daemon lock
/// (`.run.lock`) for the lifetime of `predict-cluster run`.
pub struct RunnerLocks {
    _maint: std::fs::File,
    _runner: std::fs::File,
}

fn open_lock(path: &Path) -> Result<std::fs::File> {
    let mut opts = std::fs::File::options();
    opts.read(true).write(true).create(true).truncate(false);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut opts, 0o600);
    Ok(opts.open(path)?)
}

/// Acquires an exclusive non-blocking OS flock on the ledger maintenance lock file (`compact`).
pub fn lock_exclusive(path: &Path) -> Result<std::fs::File> {
    lock_exclusive_within(path, Duration::ZERO)
}
/// The same, but a command that is just running gets this long to finish.
fn lock_exclusive_within(path: &Path, wait: Duration) -> Result<std::fs::File> {
    let lp = lock_path(path);
    let file = open_lock(&lp)?;
    let start = std::time::Instant::now();
    while file.try_lock().is_err() {
        ensure!(
            start.elapsed() < wait,
            "账本锁 {} 已被其他进程持有（常驻进程或网页控制台仍在运行），请先停止所有访问进程后再操作",
            lp.display()
        );
        std::thread::sleep(Duration::from_millis(50));
    }
    Ok(file)
}

/// Acquires a shared non-blocking OS flock on the ledger maintenance lock file (everything but
/// `compact`) so offline maintenance cannot swap the underlying inode out from under it (A14).
pub fn lock_shared(path: &Path) -> Result<std::fs::File> {
    let lp = lock_path(path);
    let file = open_lock(&lp)?;
    file.try_lock_shared().map_err(|_| {
        anyhow::anyhow!(
            "账本锁 {} 正在被独占维护任务占用（例如数据库压缩），请稍后再试",
            lp.display()
        )
    })?;
    Ok(file)
}
/// The same, but waits for the maintenance to end. The lock goes with the process that holds
/// it, so this does not wait for one that has died.
pub fn wait_shared(path: &Path) -> Result<std::fs::File> {
    let file = open_lock(&lock_path(path))?;
    file.lock_shared()?;
    Ok(file)
}

/// Where a stop waits that came while the ledger was being compacted. Each kind has its own
/// file, so that one never replaces the other.
fn stop_path(path: &Path, stop: Control) -> std::path::PathBuf {
    path.with_extension(match stop {
        Control::Pause => "pause",
        _ => "emergency",
    })
}
/// Keeps a stop beside the ledger. What goes into the ledger itself is lost while a
/// compaction makes the file that replaces it.
pub fn leave_stop(path: &Path, stop: Control) -> Result<()> {
    open_lock(&stop_path(path, stop))?.sync_all()?;
    sync_parent_dir(path)
}
/// Puts the stops that wait beside the ledger into it, for whoever opens it next, and says
/// so. The caller sees to `own` and tells of it.
pub fn take_stops(c: &mut Connection, path: &Path, own: Option<Control>, time: i64) -> Result<()> {
    for stop in [Control::Pause, Control::Emergency] {
        let left = stop_path(path, stop);
        if !left.try_exists()? {
            continue;
        }
        write(c, |c| {
            control(c, stop)?;
            if own != Some(stop) {
                let id = format!("control:{stop:?}:{time}");
                let why = "压缩数据库期间收到，压缩完成后写入账本";
                emit(c, &id, stop.title(), time, why)?;
            }
            Ok(())
        })?;
        // Only now, so that it is never in neither of the two.
        match std::fs::remove_file(&left) {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(e.into()),
            _ => sync_parent_dir(path)?,
        }
    }
    Ok(())
}

/// Acquires the two-tier OS flock for `predict-cluster run`:
/// 1. Shared lock on `.lock` (coexists with `web`, blocks/blocked by `compact`).
/// 2. Exclusive lock on `.run.lock` (blocks any second `run` daemon on the same ledger).
pub fn lock_runner(path: &Path) -> Result<RunnerLocks> {
    let maint = lock_shared(path)?;
    let rp = runner_lock_path(path);
    let runner = open_lock(&rp)?;
    runner.try_lock().map_err(|_| {
        anyhow::anyhow!(
            "运行实例锁 {} 已被另一常驻进程持有，拒绝双实例并发运行",
            rp.display()
        )
    })?;
    Ok(RunnerLocks {
        _maint: maint,
        _runner: runner,
    })
}

/// SQLite `kv` key for the single-active-executor lease (defense-in-depth alongside OS flock
/// so two containers or hosts sharing one volume can never execute concurrent orders).
pub const EXEC_LEASE_KEY: &str = "exec_lease";
/// Default execution lease TTL (ms); renewed every 4 seconds by the heartbeat loop.
pub const EXEC_LEASE_TTL_MS: i64 = 20_000;

/// Builds a globally unique execution lease identifier with CSPRNG nonce so container PID=1
/// restarts can never collide with a prior instance's lease ID (C03).
pub fn new_instance_id() -> String {
    let nonce = random_hex(8).unwrap_or_else(|_| "0000000000000000".into());
    format!("inst:{}:{}:{nonce}", std::process::id(), now())
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct ExecLease {
    pub instance_id: String,
    pub pid: u32,
    pub mode: String,
    pub reconcile_only: bool,
    pub acquired_ms: i64,
    pub renewed_ms: i64,
    pub expires_ms: i64,
}

/// Acquires the single-executor lease inside the caller's write transaction.
/// Refuses startup if another live instance holds an unexpired lease.
pub fn acquire_exec_lease(
    c: &Connection,
    instance_id: &str,
    mode: &str,
    reconcile_only: bool,
    time: i64,
) -> Result<ExecLease> {
    if let Some(existing) = get::<ExecLease>(c, EXEC_LEASE_KEY)?
        && existing.instance_id != instance_id
        && existing.expires_ms > time
    {
        anyhow::bail!(
            "账本已被另一运行中的执行实例持有（instance={}，pid={}，模式={}，租约剩余 {} 秒），拒绝双实例并发运行",
            existing.instance_id,
            existing.pid,
            existing.mode,
            (existing.expires_ms.saturating_sub(time).saturating_add(999)) / 1000
        );
    }
    let lease = ExecLease {
        instance_id: instance_id.to_owned(),
        pid: std::process::id(),
        mode: mode.to_owned(),
        reconcile_only,
        acquired_ms: time,
        renewed_ms: time,
        expires_ms: time.saturating_add(EXEC_LEASE_TTL_MS),
    };
    put(c, EXEC_LEASE_KEY, &lease)?;
    Ok(lease)
}

/// Typed fatal error emitted when this instance loses ownership of `exec_lease`.
/// Must NEVER be swallowed by `db::Retry` — the resident process must stop immediately.
#[derive(Debug, Clone)]
pub struct ExecLeaseLost(pub String);
impl std::fmt::Display for ExecLeaseLost {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for ExecLeaseLost {}

/// Renews an already-held execution lease; returns `Err(ExecLeaseLost)` if another instance stole or cleared it.
pub fn renew_exec_lease(c: &Connection, instance_id: &str, time: i64) -> Result<ExecLease> {
    let Some(mut lease) = get::<ExecLease>(c, EXEC_LEASE_KEY)? else {
        return Err(anyhow::Error::new(ExecLeaseLost(
            "执行租约已丢失，拒绝继续持锁运行".to_owned(),
        )));
    };
    if lease.instance_id != instance_id {
        return Err(anyhow::Error::new(ExecLeaseLost(format!(
            "执行租约归属已变更（当前归属 {}，本实例 {}）",
            lease.instance_id, instance_id
        ))));
    }
    lease.renewed_ms = time;
    lease.expires_ms = time.saturating_add(EXEC_LEASE_TTL_MS);
    put(c, EXEC_LEASE_KEY, &lease)?;
    Ok(lease)
}

/// Verifies without mutating that `instance_id` currently owns an unexpired execution lease (C03/A03).
pub fn verify_exec_lease(c: &Connection, instance_id: &str, time: i64) -> Result<bool> {
    Ok(get::<ExecLease>(c, EXEC_LEASE_KEY)?
        .is_some_and(|l| l.instance_id == instance_id && l.expires_ms > time))
}

/// Releases the execution lease cleanly if still owned by `instance_id`.
pub fn release_exec_lease(c: &Connection, instance_id: &str) -> Result<()> {
    if let Some(lease) = get::<ExecLease>(c, EXEC_LEASE_KEY)?
        && lease.instance_id == instance_id
    {
        c.prepare_cached("DELETE FROM kv WHERE key=?")?
            .execute([EXEC_LEASE_KEY])?;
    }
    Ok(())
}

/// Returns the currently active unexpired execution lease, if any.
pub fn active_exec_lease(c: &Connection, time: i64) -> Result<Option<ExecLease>> {
    Ok(get::<ExecLease>(c, EXEC_LEASE_KEY)?.filter(|l| l.expires_ms > time))
}

fn sqlite_sidecar(path: &Path, suffix: &str) -> std::path::PathBuf {
    let mut os = path.as_os_str().to_os_string();
    os.push(suffix);
    std::path::PathBuf::from(os)
}

fn sqlite_total_bytes(path: &Path) -> u64 {
    let main = std::fs::metadata(path).map_or(0, |m| m.len());
    let wal = std::fs::metadata(sqlite_sidecar(path, "-wal")).map_or(0, |m| m.len());
    let shm = std::fs::metadata(sqlite_sidecar(path, "-shm")).map_or(0, |m| m.len());
    main.saturating_add(wal).saturating_add(shm)
}

fn quote_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

fn sync_parent_dir(path: &Path) -> Result<()> {
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
        && let Ok(dir) = std::fs::File::open(parent)
    {
        dir.sync_all()?;
    }
    Ok(())
}

struct CompactTempGuard {
    path: std::path::PathBuf,
    armed: bool,
}
impl Drop for CompactTempGuard {
    fn drop(&mut self) {
        if self.armed {
            let _ = std::fs::remove_file(&self.path);
            let _ = std::fs::remove_file(sqlite_sidecar(&self.path, "-wal"));
            let _ = std::fs::remove_file(sqlite_sidecar(&self.path, "-shm"));
        }
    }
}

/// Safely rebuilds a SQLite ledger into a fresh sibling file omitting historical `books`
/// snapshots (or keeping only the last `keep_books_hours` hours), preserving every other
/// table, exact `rowid`s, custom indexes/views/triggers, foreign keys, `user_version`, and
/// `0600` permissions.
///
/// Safety guarantees (A14/A15):
/// - Acquires an exclusive OS flock on `lock_path(path)` before reading or swapping so neither
///   the daemon, the web console nor another command can hold an unlinked inode open.
/// - Gives up if the source was written into meanwhile all the same.
/// - Uses CSPRNG-unique sibling temp/backup names (never PID-only `.bak.1`) and refuses to
///   overwrite any pre-existing backup file.
/// - Flushes `tmp_path` via `sync_all()`, anchors the backup via `hard_link(path, backup_path)`,
///   and swaps `tmp_path -> path` in ONE atomic `rename()` (zero missing-DB crash window).
/// - Verifies `integrity_check` and ALL non-`books` table counts before and after swap, and
///   surfaces explicit recovery diagnostics if rollback ever fails.
pub fn compact_without_books(path: &Path, keep_books_hours: u32, time: i64) -> Result<Value> {
    compact(path, keep_books_hours, time, Duration::ZERO)
}
/// Copies the raw rows into the compacted file, in their order. What an older version stored
/// whole of the venue's trade list is cut down to what is kept of new rows.
fn copy_raw(tx: &Connection) -> Result<()> {
    let mut store = tx.prepare("INSERT INTO main.raw VALUES(?,?,?,?)")?;
    let mut read =
        tx.prepare("SELECT source,id,observed_ms,payload FROM src_compact.raw ORDER BY source,id")?;
    let mut rows = read.query([])?;
    while let Some(r) = rows.next()? {
        let (source, payload) = (r.get_ref(0)?.as_str()?, r.get_ref(3)?.as_str()?);
        let cut = match source {
            "rest" | "signer" => crate::matches::cut_down(payload),
            _ => None,
        };
        store.execute(params![
            source,
            r.get_ref(1)?.as_str()?,
            r.get::<_, i64>(2)?,
            cut.as_deref().unwrap_or(payload)
        ])?;
    }
    Ok(())
}
/// The same, but a command that is just running gets `wait` to finish.
pub fn compact(path: &Path, keep_books_hours: u32, time: i64, wait: Duration) -> Result<Value> {
    ensure!(path.is_file(), "数据库文件不存在：{}", path.display());
    // A14: Hold exclusive OS maintenance lock across the entire compaction + swap lifecycle.
    let _maint_lock = lock_exclusive_within(path, wait)?;
    let before_bytes = sqlite_total_bytes(path);

    // Phase 1: Validate inactive daemon, flush source WAL cleanly, and inventory every table & schema object.
    let src = open(path)?;
    // SQLite changes this number when another connection has written.
    let written = || src.pragma_query_value(None, "data_version", |r| r.get::<_, i64>(0));
    let written_before = written()?;
    let (src_version, books_before, tables, extra_objects, expected_counts) = {
        ensure!(
            !running(&src, time)?,
            "常驻进程仍在运行，请先停止后再压缩（实盘可直接执行 sudo bash live.sh compact）"
        );
        ensure!(
            active_exec_lease(&src, time)?.is_none(),
            "检测到未过期的执行租约，请先停止常驻进程后再压缩"
        );
        let (busy, _, _): (i64, i64, i64) =
            src.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?))
            })?;
        ensure!(
            busy == 0,
            "数据库仍有其他活跃连接（例如网页控制台），请先停止 live 与 live-web 后再压缩"
        );
        let version: i64 = src.pragma_query_value(None, "user_version", |r| r.get(0))?;
        let books_cnt: i64 = src.query_row("SELECT count(*) FROM books", [], |r| r.get(0))?;
        let mut tables = Vec::<(String, String)>::new();
        {
            let mut q = src.prepare(
                "SELECT name, sql FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name",
            )?;
            for row in q.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))? {
                tables.push(row?);
            }
        }
        let mut extra_objects = Vec::<(String, String, String)>::new();
        {
            let mut q = src.prepare(
                "SELECT type, name, sql FROM sqlite_master \
                 WHERE type IN ('index','view','trigger') \
                   AND sql IS NOT NULL \
                   AND name NOT LIKE 'sqlite_%' \
                 ORDER BY CASE type WHEN 'index' THEN 0 WHEN 'view' THEN 1 ELSE 2 END, name",
            )?;
            for row in q.query_map([], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                ))
            })? {
                extra_objects.push(row?);
            }
        }
        let mut counts = std::collections::BTreeMap::<String, i64>::new();
        for (name, _) in &tables {
            if name == "books" {
                continue;
            }
            let cnt: i64 = src.query_row(
                &format!("SELECT count(*) FROM {}", quote_ident(name)),
                [],
                |r| r.get(0),
            )?;
            counts.insert(name.clone(), cnt);
        }
        (version, books_cnt, tables, extra_objects, counts)
    };

    // Phase 2: Build the compacted sibling DB cleanly with CSPRNG-unique names (A15).
    let pid = std::process::id();
    let nonce = random_hex(8)?;
    let tmp_path = sqlite_sidecar(path, &format!(".compact.{time}.{pid}.{nonce}.tmp"));
    let backup_path = sqlite_sidecar(path, &format!(".bak.{time}.{pid}.{nonce}"));
    ensure!(
        !tmp_path.exists() && !backup_path.exists(),
        "临时压缩路径冲突，请重试（{} / {}）",
        tmp_path.display(),
        backup_path.display()
    );
    let mut guard = CompactTempGuard {
        path: tmp_path.clone(),
        armed: true,
    };

    let src_str = path
        .to_str()
        .ok_or_else(|| anyhow::anyhow!("数据库路径包含非 UTF-8 字符"))?;
    let books_after: i64 = {
        let mut dst = open(&tmp_path)?;
        dst.execute("ATTACH DATABASE ?1 AS src_compact", [src_str])?;
        dst.execute_batch("PRAGMA foreign_keys=OFF;")?;

        write(&mut dst, |tx| {
            for (name, create_sql) in &tables {
                if name == "books" {
                    if keep_books_hours > 0 {
                        let cutoff = time
                            .saturating_sub(i64::from(keep_books_hours).saturating_mul(3_600_000));
                        tx.execute(
                            "INSERT INTO main.books (market, time_ms, observed_ms, snapshot) \
                             SELECT market, time_ms, observed_ms, snapshot \
                             FROM src_compact.books WHERE observed_ms >= ?1 ORDER BY observed_ms ASC",
                            [cutoff],
                        )?;
                    }
                    continue;
                }
                let exists: bool = tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM main.sqlite_master WHERE type='table' AND name=?1)",
                    [name],
                    |r| r.get(0),
                )?;
                if !exists {
                    tx.execute_batch(create_sql)?;
                }
                let qt = quote_ident(name);
                let mut cols = Vec::<(String, String, i64)>::new();
                {
                    let mut iq = tx.prepare(&format!("PRAGMA src_compact.table_info({qt})"))?;
                    for row in iq.query_map([], |r| {
                        Ok((
                            r.get::<_, String>(1)?,
                            r.get::<_, String>(2)?,
                            r.get::<_, i64>(5)?,
                        ))
                    })? {
                        cols.push(row?);
                    }
                }
                if cols.is_empty() {
                    continue;
                }
                let names: Vec<&str> = cols.iter().map(|(c, _, _)| c.as_str()).collect();
                if name == "raw" && names == ["source", "id", "observed_ms", "payload"] {
                    copy_raw(tx)?;
                    continue;
                }
                let col_list = cols
                    .iter()
                    .map(|(c, _, _)| quote_ident(c))
                    .collect::<Vec<_>>()
                    .join(", ");
                let without_rowid = create_sql.to_ascii_uppercase().contains("WITHOUT ROWID");
                let pk_cols: Vec<&(String, String, i64)> =
                    cols.iter().filter(|(_, _, pk)| *pk > 0).collect();
                let single_int_pk =
                    pk_cols.len() == 1 && pk_cols[0].1.trim().eq_ignore_ascii_case("INTEGER");
                let has_rowid_col_conflict = cols
                    .iter()
                    .any(|(c, _, _)| c.eq_ignore_ascii_case("_rowid_"));
                let copy_sql = if without_rowid || has_rowid_col_conflict {
                    format!(
                        "INSERT INTO main.{qt} ({col_list}) SELECT {col_list} FROM src_compact.{qt}"
                    )
                } else if single_int_pk {
                    let pk_q = quote_ident(&pk_cols[0].0);
                    format!(
                        "INSERT INTO main.{qt} ({col_list}) SELECT {col_list} FROM src_compact.{qt} ORDER BY {pk_q} ASC"
                    )
                } else {
                    format!(
                        "INSERT INTO main.{qt} (_rowid_, {col_list}) SELECT _rowid_, {col_list} FROM src_compact.{qt} ORDER BY _rowid_ ASC"
                    )
                };
                tx.execute(&copy_sql, [])?;
            }
            // Preserve custom/extra indexes, views, and triggers from source DB (A15).
            for (obj_type, obj_name, obj_sql) in &extra_objects {
                let exists: bool = tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM main.sqlite_master WHERE type=?1 AND name=?2)",
                    params![obj_type, obj_name],
                    |r| r.get(0),
                )?;
                if !exists {
                    tx.execute_batch(obj_sql)?;
                }
            }
            Ok(())
        })?;

        // Detach the (potentially multi-GB) source DB BEFORE running integrity/FK checks so
        // SQLite verifies ONLY the freshly compacted `main` file (seconds instead of ~1 hour).
        dst.execute_batch("DETACH DATABASE src_compact;")?;

        // Phase 3: Mandatory verification before touching the source file.
        dst.execute_batch("PRAGMA foreign_keys=ON;")?;
        let fk_errors: Vec<String> = {
            let mut q = dst.prepare("PRAGMA main.foreign_key_check")?;
            q.query_map([], |r| r.get::<_, String>(0))?
                .collect::<rusqlite::Result<_>>()?
        };
        ensure!(
            fk_errors.is_empty(),
            "压缩库外键校验失败：{fk_errors:?}（原数据库未改动）"
        );
        let integrity: Vec<String> = {
            let mut q = dst.prepare("PRAGMA main.integrity_check")?;
            q.query_map([], |r| r.get::<_, String>(0))?
                .collect::<rusqlite::Result<_>>()?
        };
        ensure!(
            integrity.len() == 1 && integrity[0] == "ok",
            "压缩库完整性校验失败：{integrity:?}（原数据库未改动）"
        );
        let dst_version: i64 = dst.pragma_query_value(None, "user_version", |r| r.get(0))?;
        ensure!(
            dst_version == src_version,
            "压缩库版本号不匹配（{dst_version} != {src_version}），原数据库未改动"
        );
        for (name, expected) in &expected_counts {
            let actual: i64 = dst.query_row(
                &format!("SELECT count(*) FROM main.{}", quote_ident(name)),
                [],
                |r| r.get(0),
            )?;
            ensure!(
                actual == *expected,
                "表 {name} 行数校验不匹配（预期 {expected}，实际 {actual}），原数据库未改动"
            );
        }
        let b_after: i64 = dst.query_row("SELECT count(*) FROM main.books", [], |r| r.get(0))?;
        dst.execute_batch("PRAGMA wal_checkpoint(TRUNCATE);")?;
        b_after
    };
    ensure!(
        written()? == written_before,
        "压缩期间有别的程序写过账本，已放弃这次压缩，原数据库未改动，请重试"
    );
    drop(src);

    // Phase 4: Crash-safe single-rename swap (ZERO missing-DB window, A15).
    // 1) Remove empty temp WAL/SHM and fsync the finished compacted file to stable storage.
    let _ = std::fs::remove_file(sqlite_sidecar(&tmp_path, "-wal"));
    let _ = std::fs::remove_file(sqlite_sidecar(&tmp_path, "-shm"));
    std::fs::File::open(&tmp_path)?.sync_all()?;

    // 2) Anchor backup via hard link (keeps `path` continuously live!).
    //    If a filesystem does not support hard_link, copy backup first (never unlink `path`).
    if let Err(_hl_err) = std::fs::hard_link(path, &backup_path) {
        std::fs::copy(path, &backup_path)?;
        std::fs::File::open(&backup_path)?.sync_all()?;
    }
    sync_parent_dir(path)?;

    // 3) Remove source sidecars (already truncated cleanly in Phase 1 while holding exclusive flock)
    //    and replace `path` with `tmp_path` in ONE atomic POSIX rename.
    let _ = std::fs::remove_file(sqlite_sidecar(path, "-wal"));
    let _ = std::fs::remove_file(sqlite_sidecar(path, "-shm"));
    if let Err(e) = std::fs::rename(&tmp_path, path) {
        let _ = std::fs::remove_file(&backup_path);
        return Err(e.into());
    }
    guard.armed = false;
    sync_parent_dir(path)?;

    // 4) Final read-only verification across EVERY non-`books` table before releasing backup.
    let final_check: Result<()> = (|| {
        let ro = open_readonly(path)?;
        let integrity: Vec<String> = {
            let mut q = ro.prepare("PRAGMA integrity_check")?;
            q.query_map([], |r| r.get::<_, String>(0))?
                .collect::<rusqlite::Result<_>>()?
        };
        ensure!(
            integrity.len() == 1 && integrity[0] == "ok",
            "替换后完整性校验失败：{integrity:?}"
        );
        for (name, &expected) in &expected_counts {
            let actual: i64 = ro.query_row(
                &format!("SELECT count(*) FROM {}", quote_ident(name)),
                [],
                |r| r.get(0),
            )?;
            ensure!(
                actual == expected,
                "替换后表 {name} 行数不符（预期 {expected}，实际 {actual}）"
            );
        }
        Ok(())
    })();
    if let Err(e) = final_check {
        // Atomic single-rename rollback (`backup_path -> path`) with explicit error reporting.
        if let Err(rb_err) = std::fs::rename(&backup_path, path) {
            anyhow::bail!(
                "替换后校验失败（{e:#}）且自动回滚失败（{rb_err:#}）！请立即手动检查备份文件：{}",
                backup_path.display()
            );
        }
        let _ = sync_parent_dir(path);
        return Err(e.context("替换后校验失败，已自动回滚至原数据库"));
    }

    // Reclaim disk space from the old bloated database file only after final verification passed.
    std::fs::remove_file(&backup_path)?;
    let _ = sync_parent_dir(path);
    let after_bytes = sqlite_total_bytes(path);
    let saved_bytes = before_bytes.saturating_sub(after_bytes);
    Ok(json!({
        "path": path.display().to_string(),
        "before_bytes": before_bytes,
        "after_bytes": after_bytes,
        "saved_bytes": saved_bytes,
        "before_mb": format!("{:.2}", before_bytes as f64 / 1_048_576.0),
        "after_mb": format!("{:.2}", after_bytes as f64 / 1_048_576.0),
        "saved_mb": format!("{:.2}", saved_bytes as f64 / 1_048_576.0),
        "books_before": books_before,
        "books_after": books_after,
        "books_removed": books_before.saturating_sub(books_after),
        "keep_books_hours": keep_books_hours,
        "tables_verified": expected_counts,
        "extra_objects_preserved": extra_objects.len(),
        "integrity_check": "ok",
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::time::timeout;

    /// Some reasons to pause always have the same id. Opening stops each time, so a person
    /// hears of it each time, but only once while it stays paused.
    #[test]
    fn a_reason_to_pause_that_comes_back_after_a_resume_is_told_again() -> Result<()> {
        let c = memory()?;
        let told = || -> Result<i64> {
            let n = "SELECT count(*) FROM alerts WHERE kind='暂停新开仓'";
            Ok(c.query_row(n, [], |r| r.get(0))?)
        };
        let unknown = || pause(&c, "event-version", "未知成交事件，暂停新开仓");
        // An older version told it under the plain id, once and for all.
        emit(&c, "risk:event-version", "暂停新开仓", 1, "未知成交事件")?;
        for n in 2..5 {
            for _ in 0..3 {
                unknown()?;
                assert!(flag(&c, "pause")?);
                assert_eq!(told()?, n);
            }
            control(&c, Control::Resume)?;
            assert!(!flag(&c, "pause")? && told()? == n);
        }
        // Another reason is news at any time.
        unknown()?;
        pause(&c, "decode", "成交无法安全解析，等待核对")?;
        assert_eq!(told()?, 6);
        // Whoever paused last is the one the status names, also when the reason is not new.
        control(&c, Control::Resume)?;
        control(&c, Control::Pause)?;
        let why = || crate::check::pause_reason(&c, now());
        assert!(why()?.starts_with("手动暂停"), "{}", why()?);
        control(&c, Control::Resume)?;
        // `pause_reason` compares times.
        std::thread::sleep(Duration::from_millis(2));
        unknown()?;
        assert!(why()?.starts_with("未知成交事件"), "{}", why()?);
        // A person had paused already. A new reason still has to reach them.
        control(&c, Control::Resume)?;
        control(&c, Control::Pause)?;
        unknown()?;
        unknown()?;
        assert_eq!(told()?, 8);
        Ok(())
    }

    /// A resume remembers the newest order. A stop leaves that as it is, and so does a
    /// resume that is refused.
    #[test]
    fn a_resume_marks_what_came_before_it() -> Result<()> {
        let c = memory()?;
        let order = |n: i64, status: &str| {
            c.execute(
                "INSERT INTO intents VALUES(?1,?1,?2,?3,'s','{}')",
                params![format!("o{n}"), n, status],
            )
        };
        assert_eq!(resumed(&c)?, Resumed::default());
        order(1, "CANCELLED")?;
        control(&c, Control::Pause)?;
        control(&c, Control::Emergency)?;
        assert_eq!(resumed(&c)?, Resumed::default());
        control(&c, Control::Resume)?;
        let first = resumed(&c)?;
        assert_eq!((first.epoch, first.order), (control_epoch(&c)?, 1));
        order(2, "PENDING")?;
        assert!(control(&c, Control::Resume).is_err());
        assert_eq!(resumed(&c)?, first);
        c.execute("UPDATE intents SET status='CANCELLED'", [])?;
        control(&c, Control::Resume)?;
        let second = resumed(&c)?;
        assert!(second.epoch > first.epoch && second.order == 2);
        Ok(())
    }

    /// The alerts of one kind, the oldest first.
    fn told(c: &Connection, kind: &str) -> Result<Vec<String>> {
        let mut q = c.prepare("SELECT body FROM alerts WHERE kind=? ORDER BY rowid")?;
        let rows = q.query_map([kind], |r| r.get(0))?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }
    fn lifts(c: &Connection) -> Result<i64> {
        let n = r#"SELECT count(*) FROM audit WHERE kind='control' AND data='"Lift"'"#;
        Ok(c.query_row(n, [], |r| r.get(0))?)
    }

    /// A pause that is taken back ends when it was the only one, and what the pause left
    /// over goes as after a person's resume. Any other cause keeps opening paused.
    #[test]
    fn a_pause_that_is_taken_back_ends_only_when_nothing_else_keeps_it() -> Result<()> {
        let c = memory()?;
        put(&c, "live", &true)?;
        // Not paused: nothing to take back.
        assert!(!unpause(&c, "a", "订单 a 全部成交")?);
        assert!(told(&c, LIFTED)?.is_empty());

        pause(&c, "a", "订单 a 结果不明")?;
        put(&c, "pending_waits", &json!([1]))?;
        put(&c, REMINDED_KEY, &(0u64, 5i64))?;
        let (epoch, before) = (control_epoch(&c)?, resumed(&c)?);
        assert_eq!(pauses_in_force(&c)?, Some(vec!["risk:a@0".to_owned()]));
        // Another pause's name takes nothing back.
        assert!(!unpause(&c, "b", "订单 b 全部成交")? && flag(&c, "pause")?);
        assert!(unpause(&c, "a", "订单 a 全部成交")?);
        assert!(!flag(&c, "pause")?);
        let lifted = told(&c, LIFTED)?;
        assert_eq!(lifted.len(), 1);
        assert!(
            lifted[0].ends_with("订单 a 全部成交\n没有别的暂停原因，已自动恢复开仓"),
            "{lifted:?}"
        );
        // Waits from before are gone and new ones start over, as after a resume. The
        // person's own resume is left as it was: nobody has looked.
        assert!(control_epoch(&c)? > epoch && resumed(&c)? == before);
        assert_eq!(get::<Value>(&c, "pending_waits")?, None);
        assert_eq!(get::<Value>(&c, REMINDED_KEY)?, None);
        assert_eq!((lifts(&c)?, pauses_in_force(&c)?), (1, None));
        // Taken back twice: nothing happens.
        assert!(!unpause(&c, "a", "订单 a 全部成交")?);
        assert_eq!(told(&c, LIFTED)?.len(), 1);

        // Whatever else pauses keeps it, in either order, until a person resumes.
        for other_first in [false, true] {
            let c = memory()?;
            if other_first {
                pause(&c, "exit", "退出没有全部成交")?;
            }
            pause(&c, "a", "订单 a 结果不明")?;
            if !other_first {
                pause(&c, "exit", "退出没有全部成交")?;
            }
            assert!(!unpause(&c, "a", "订单 a 全部成交")?);
            assert!(flag(&c, "pause")? && told(&c, LIFTED)?.is_empty());
            assert_eq!(pauses_in_force(&c)?, Some(vec!["risk:exit@0".to_owned()]));
            assert!(!may_end_by_itself(&c)?);
            control(&c, Control::Resume)?;
            assert!(!flag(&c, "pause")? && pauses_in_force(&c)?.is_none());
        }
        // A person's pause or emergency stop, before or after.
        for (by_hand, first) in [
            (Control::Pause, false),
            (Control::Pause, true),
            (Control::Emergency, false),
            (Control::Emergency, true),
        ] {
            let c = memory()?;
            if first {
                control(&c, by_hand)?;
            }
            pause(&c, "a", "订单 a 结果不明")?;
            if !first {
                control(&c, by_hand)?;
            }
            assert!(!unpause(&c, "a", "订单 a 全部成交")?, "{by_hand:?} {first}");
            assert!(flag(&c, "pause")? && told(&c, LIFTED)?.is_empty());
            assert_eq!(flag(&c, "emergency")?, by_hand == Control::Emergency);
            control(&c, Control::Resume)?;
            assert!(!flag(&c, "pause")? && !flag(&c, "emergency")?);
            // The next pause starts with nothing left of the last.
            pause(&c, "b", "订单 b 结果不明")?;
            assert!(unpause(&c, "b", "订单 b 没有成交")?);
        }
        // A chain reorganisation stop, or an emergency stop that left no cause of its own.
        for stop in ["reorg", "emergency"] {
            let c = memory()?;
            pause(&c, "a", "订单 a 结果不明")?;
            put(&c, stop, &true)?;
            let lifted = unpause(&c, "a", "订单 a 全部成交")?;
            assert!(!lifted && flag(&c, "pause")?, "{stop}");
        }
        // Paused by a version that kept no causes: whatever it was still stands.
        let c = memory()?;
        put(&c, "pause", &true)?;
        pause(&c, "a", "订单 a 结果不明")?;
        assert_eq!(pauses_in_force(&c)?, None);
        assert!(!unpause(&c, "a", "订单 a 全部成交")? && flag(&c, "pause")?);
        assert!(told(&c, LIFTED)?.is_empty() && lifts(&c)? == 0);
        // A list left over from a pause that a person ended in an older version does not
        // count for the next one.
        let c = memory()?;
        put(&c, CAUSES_KEY, &["risk:old@0"])?;
        pause(&c, "a", "订单 a 结果不明")?;
        assert!(unpause(&c, "a", "订单 a 全部成交")?);
        Ok(())
    }

    /// Three pauses in a row may end by themselves. The fourth stays, with the reason,
    /// until a person resumes. An order that got its result in time starts the count anew.
    #[test]
    fn only_so_many_pauses_in_a_row_end_by_themselves() -> Result<()> {
        let c = memory()?;
        put(&c, "live", &true)?;
        let round = |n: u32| -> Result<bool> {
            pause(&c, &format!("o{n}"), "订单结果不明")?;
            unpause(&c, &format!("o{n}"), &format!("订单 o{n} 全部成交"))
        };
        for n in 0..LIFTS_IN_A_ROW {
            assert!(lifts_left(&c)?);
            assert!(round(n)?, "{n}");
        }
        assert!(!lifts_left(&c)?);
        assert!(!round(9)?);
        assert!(flag(&c, "pause")?);
        assert_eq!(told(&c, LIFTED)?.len(), LIFTS_IN_A_ROW as usize);
        let stays = told(&c, "暂停新开仓")?;
        let last = stays.last().unwrap();
        assert!(
            last.contains(
                "连续 4 笔订单的结果确认得太慢，已自动恢复 3 次，这次保持暂停\n订单 o9 全部成交\n"
            ) && last.ends_with("在服务器上执行 sudo bash live.sh resume 解除"),
            "{last}"
        );
        assert_eq!(pauses_in_force(&c)?, Some(vec!["risk:lifts@0".to_owned()]));
        // Nothing takes that back but a person.
        assert!(!unpause(&c, "o9", "订单 o9 全部成交")? && !unpause(&c, "lifts", "")?);
        assert!(!may_end_by_itself(&c)?);
        control(&c, Control::Resume)?;
        assert!(lifts_left(&c)? && round(10)?);
        // It is told again when it happens after that resume.
        for n in 11..13 {
            assert!(round(n)?);
        }
        assert!(!round(13)?);
        assert_eq!(
            told(&c, "暂停新开仓")?
                .iter()
                .filter(|body| body.contains("这次保持暂停"))
                .count(),
            2
        );
        control(&c, Control::Resume)?;
        // An order in time between them: the count starts anew.
        for n in 20..22 {
            assert!(round(n)?);
        }
        settled_in_time(&c)?;
        for n in 22..25 {
            assert!(round(n)?, "{n}");
        }
        assert!(!round(25)?);
        Ok(())
    }

    /// The pause can end by itself while each of its causes is an order without a result.
    #[test]
    fn a_pause_may_end_by_itself_only_for_orders_without_a_result() -> Result<()> {
        let c = memory()?;
        let order = |hash: &str, status: &str| {
            c.execute(
                "INSERT INTO intents VALUES(?1,?1,?1,?2,'s','{}')",
                params![hash, status],
            )
        };
        assert!(!may_end_by_itself(&c)?);
        order("0xa", "UNKNOWN")?;
        order("0xb", "PENDING")?;
        pause(&c, "unsettled:0xa", "订单结果不明")?;
        assert!(may_end_by_itself(&c)?);
        // Anything else stops trading as well.
        for stop in ["emergency", "reorg"] {
            put(&c, stop, &true)?;
            assert!(!may_end_by_itself(&c)?, "{stop}");
            put(&c, stop, &false)?;
        }
        // The count of pauses that ended by themselves is used up.
        put(&c, LIFTS_KEY, &LIFTS_IN_A_ROW)?;
        assert!(!may_end_by_itself(&c)?);
        put(&c, LIFTS_KEY, &0u32)?;
        assert!(may_end_by_itself(&c)?);
        // The order ended in a way that a person has to look at: the pause under its name
        // waits for them.
        c.execute(
            "UPDATE intents SET status='PARTIAL_CANCELLED' WHERE hash='0xa'",
            [],
        )?;
        assert!(!may_end_by_itself(&c)?);
        c.execute("UPDATE intents SET status='UNKNOWN' WHERE hash='0xa'", [])?;
        assert!(may_end_by_itself(&c)?);
        // What became of an order pauses under the order's own name, and so do buys that
        // never left. Those wait for a person, and taking back the order's pause for
        // having no result leaves them.
        pause(&c, "0xa", "连续 3 笔买单没有发出")?;
        assert!(!may_end_by_itself(&c)?);
        assert!(!unpause(
            &c,
            "unsettled:0xa",
            "订单 0xa 没有发出，没有成交"
        )?);
        assert!(flag(&c, "pause")?);
        assert_eq!(pauses_in_force(&c)?, Some(vec!["risk:0xa@0".to_owned()]));
        // So is a ledger that was paused before causes were kept.
        let c = memory()?;
        put(&c, "pause", &true)?;
        assert!(!may_end_by_itself(&c)?);
        Ok(())
    }

    /// A pause for an order that still showed as open when it should have matched can end
    /// by itself while the order is open, unless the venue took the order out of its book.
    #[test]
    fn a_pause_for_an_order_shown_as_open_may_end_by_itself_unless_it_rested() -> Result<()> {
        let c = memory()?;
        let order = |hash: &str, status: &str| {
            c.execute(
                "INSERT INTO intents VALUES(?1,?1,?1,?2,'s','{}')",
                params![hash, status],
            )
        };
        let shown = crate::orders::shown_open_key("0xa");
        assert_eq!(shown, "job:0xa");
        assert!(!paused_for(&c, &shown)? && !paused_for_shown_open(&c)?);
        order("0xa", "PENDING")?;
        // What was sent for the order is kept under the name of its pause.
        put(&c, &shown, &json!({"cancel_requested": false}))?;
        pause(&c, &shown, "市价单发出 3.4 秒后平台仍显示未完成")?;
        assert!(paused_for(&c, &shown)? && paused_for_shown_open(&c)?);
        assert!(!paused_for(&c, "job:0xb")? && !paused_for(&c, "unsettled:0xa")?);
        assert!(may_end_by_itself(&c)?);
        // The venue answered the removal. It ends by itself only where the venue said
        // that its book was not holding the order.
        put(&c, &shown, &json!({"cancel_requested": true}))?;
        assert!(!may_end_by_itself(&c)?);
        let empty = json!({"cancel_requested": true, "not_held": false});
        put(&c, &shown, &empty)?;
        assert!(!may_end_by_itself(&c)?);
        // Or where nobody knows, but it may still turn out to have filled.
        for how in ["not_held", "removal_unclear"] {
            put(&c, &shown, &json!({"cancel_requested": true, how: true}))?;
            assert!(may_end_by_itself(&c)?, "{how}");
        }
        // Without a result as well, it has two pauses, and both can end by themselves.
        c.execute("UPDATE intents SET status='UNKNOWN' WHERE hash='0xa'", [])?;
        pause(&c, "unsettled:0xa", "订单结果不明")?;
        assert!(may_end_by_itself(&c)?);
        // Taking back one leaves the other, in either order.
        assert!(!unpause(&c, "unsettled:0xa", "全部成交")?);
        assert!(paused_for(&c, &shown)? && !paused_for(&c, "unsettled:0xa")?);
        // Once the order has ended, what is left of the pause waits for a person.
        c.execute("UPDATE intents SET status='FILLED' WHERE hash='0xa'", [])?;
        assert!(!may_end_by_itself(&c)? && paused_for_shown_open(&c)?);
        assert!(unpause(&c, &shown, "全部成交")?);
        assert!(!flag(&c, "pause")? && !paused_for(&c, &shown)?);
        assert!(!paused_for_shown_open(&c)?);
        // A person's resume ends it too, and a pause after that is another.
        order("0xb", "PENDING")?;
        let other = crate::orders::shown_open_key("0xb");
        put(&c, &other, &json!({"cancel_requested": false}))?;
        pause(&c, &other, "市价单发出 3.4 秒后平台仍显示未完成")?;
        c.execute("UPDATE intents SET status='FILLED' WHERE hash='0xb'", [])?;
        control(&c, Control::Resume)?;
        assert!(!paused_for(&c, &other)? && !paused_for_shown_open(&c)?);
        control(&c, Control::Pause)?;
        assert!(!paused_for(&c, &other)? && !paused_for_shown_open(&c)?);
        // Causes that were left behind say nothing once opening is no longer paused.
        control(&c, Control::Resume)?;
        put(&c, CAUSES_KEY, &[pause_alert(&c, &other)?])?;
        assert!(!paused_for(&c, &other)? && !paused_for_shown_open(&c)?);
        Ok(())
    }

    /// The list of recent markets answers exactly like a read of every market's row, for
    /// any order of stores, moved ends, a clock that steps back, and rows stored before it.
    #[test]
    fn the_recent_market_list_agrees_with_a_read_of_every_market() -> Result<()> {
        let base = crate::config::read_json::<crate::replay::Simulation>("simulation.json")?
            .market(Path::new("fixtures"))?;
        let c = memory()?;
        let every = |c: &Connection, after: i64| -> Result<std::collections::BTreeSet<String>> {
            let mut q =
                c.prepare("SELECT substr(key,13),value FROM kv WHERE key LIKE 'market_meta:%'")?;
            let mut out = std::collections::BTreeSet::new();
            for row in q.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))? {
                let (id, raw) = row?;
                if serde_json::from_str::<Value>(&raw)?["end"]
                    .as_i64()
                    .unwrap()
                    > after
                {
                    out.insert(id);
                }
            }
            Ok(out)
        };
        let hour = 3_600_000i64;
        let mut clock = 1_800_000_000_000i64;
        // Rows of a version before the list, one of them still running.
        for (id, end) in [("old-1", clock - 5 * hour), ("old-2", clock + 60_000)] {
            let mut m = base.clone();
            (m.id, m.end) = (id.to_owned(), end);
            put(&c, &format!("market_meta:{id}"), &m)?;
        }
        assert!(any_market(&c)?);
        assert_eq!(markets_ending_after(&c, clock)?, every(&c, clock)?);
        assert!(get::<Value>(&c, RECENT_MARKETS)?.is_none());
        let mut seed = 7u64;
        let mut next = |n: u64| {
            seed = seed
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            (seed >> 33) % n
        };
        for step in 0..240 {
            // Mostly forward by up to twenty minutes, now and then back by up to ten.
            clock += if next(8) == 0 {
                -(next(600_000) as i64)
            } else {
                next(1_200_000) as i64
            };
            let mut m = base.clone();
            m.id = format!("m{}", next(60));
            // A market is stored again with another end, also one far in the past.
            m.end = clock + next(6 * hour as u64) as i64 - 3 * hour;
            put_market(&c, &m, clock)?;
            for after in [
                clock - 3 * hour,
                clock - hour - 1,
                clock - hour,
                clock - 60_000,
                clock,
                clock + next(3 * hour as u64) as i64,
                i64::MIN,
                i64::MAX,
            ] {
                assert_eq!(
                    markets_ending_after(&c, after)?,
                    every(&c, after)?,
                    "step {step}, after {after}"
                );
            }
            let recent = get::<RecentMarkets>(&c, RECENT_MARKETS)?.unwrap();
            // Nothing that ended before the list starts is kept in it.
            assert!(
                recent.ends.values().all(|end| *end > recent.since),
                "step {step}"
            );
        }
        // The list stays short however many markets were ever stored.
        let recent = get::<RecentMarkets>(&c, RECENT_MARKETS)?.unwrap();
        assert!(recent.ends.len() < every(&c, i64::MIN)?.len());
        Ok(())
    }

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

    /// The decision on a fresh fill does not wait for the disk: the marker of the order it
    /// makes does, and with it everything written before. Whatever becomes of such a write,
    /// the next one waits for the disk again.
    #[tokio::test]
    async fn a_write_that_does_not_wait_for_the_disk_leaves_the_next_one_waiting() -> Result<()> {
        let area = tempfile::tempdir()?;
        let path = area.path().join("ledger.sqlite");
        let writer = Writer::start(&path)?;
        fn level(c: &Connection) -> Result<i64> {
            Ok(c.pragma_query_value(None, "synchronous", |r| r.get(0))?)
        }
        let (normal, full) = (1, SYNCHRONOUS_FULL);
        assert_eq!(writer.run(|c| level(c)).await?, full);
        let inside = writer.urgent_unsynced(|c| {
            put(c, "kept", &1)?;
            level(c)
        });
        assert_eq!(inside.await?, normal);
        assert_eq!(writer.urgent(level).await?, full);
        // One that fails writes nothing, and changes nothing for those after it either.
        let failed = writer.urgent_unsynced(|c| {
            put(c, "kept", &2)?;
            anyhow::bail!("no");
            #[allow(unreachable_code)]
            Ok(())
        });
        assert_eq!(failed.await.unwrap_err().to_string(), "no");
        assert_eq!(writer.atomic(level).await?, full);
        // Another process reads it at once.
        assert_eq!(get::<i64>(&open(&path)?, "kept")?, Some(1));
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

    #[test]
    fn prune_removes_expired_non_ledger_snapshots_and_preserves_open_and_chain_data() -> Result<()>
    {
        let mut c = memory()?;
        let now_ms = 20 * 86_400_000;
        let old = now_ms - PRUNE_RETENTION_MS - 1_000;
        let fresh = now_ms - 1_000;
        // Closed/settled market "10" vs open position market "20" vs pending intent market "30".
        put(
            &c,
            "portfolio",
            &json!({"positions": {"20": {"qty": "5"}, "10": {"qty": "0"}}}),
        )?;
        c.execute(
            "INSERT INTO intents VALUES('i30','0x30','30','PENDING','s','{}')",
            [],
        )?;
        for (m, obs) in [("10", old), ("10", fresh), ("20", old), ("30", old)] {
            c.execute("INSERT INTO books VALUES(?1,?2,?2,'{}')", params![m, obs])?;
            c.execute(
                "INSERT INTO market_frames VALUES(?1,?2,?2,'{}')",
                params![m, obs],
            )?;
        }
        // Raw rows: old unmapped/signer should be pruned; old chain/rest and fresh unmapped stay.
        raw(&c, "unmapped", "u-old", old, &json!({}))?;
        raw(&c, "signer", "s-old", old, &json!({}))?;
        raw(&c, "unmapped", "u-fresh", fresh, &json!({}))?;
        raw(&c, "chain", "c-old", old, &json!({}))?;
        raw(&c, "rest", "r-old", old, &json!({}))?;
        // What was sold on Polymarket, by the last sale.
        for (key, at) in [
            ("poly_sold:1:poly-a:U", old),
            ("poly_sold:2:poly-a:U", fresh),
        ] {
            put(&c, key, &json!({"at": at, "over": []}))?;
        }
        let stats = prune(&mut c, now_ms)?;
        assert_eq!(
            stats,
            PruneStats {
                books: 1,
                market_frames: 1,
                raw_noise: 2,
            }
        );
        let books_left: i64 = c.query_row("SELECT count(*) FROM books", [], |r| r.get(0))?;
        let frames_left: i64 =
            c.query_row("SELECT count(*) FROM market_frames", [], |r| r.get(0))?;
        let raw_left: i64 = c.query_row("SELECT count(*) FROM raw", [], |r| r.get(0))?;
        assert_eq!(books_left, 3);
        assert_eq!(frames_left, 3);
        assert_eq!(raw_left, 3);
        let sales = "SELECT group_concat(key) FROM kv WHERE key LIKE 'poly_sold:%'";
        let sales: String = c.query_row(sales, [], |r| r.get(0))?;
        assert_eq!(sales, "poly_sold:2:poly-a:U");
        Ok(())
    }

    /// The two tables as they were made before.
    const OLD_FORM: &str =
        "CREATE TABLE kv(key TEXT PRIMARY KEY, value TEXT NOT NULL) WITHOUT ROWID;
        CREATE TABLE raw(source TEXT NOT NULL, id TEXT NOT NULL, observed_ms INTEGER NOT NULL,
            payload TEXT NOT NULL, PRIMARY KEY(source, id)) WITHOUT ROWID;";
    fn without_rowid(c: &Connection, table: &str) -> Result<bool> {
        let made: String =
            c.query_row("SELECT sql FROM sqlite_master WHERE name=?", [table], |r| {
                r.get(0)
            })?;
        Ok(made.contains("WITHOUT ROWID"))
    }

    /// Trades that an older version stored whole are cut down when the file is made anew. Each
    /// is still there, and so is every other row, as it was. The tables get the form of a new
    /// ledger, in which a row takes no more than its own length. Done once more, nothing
    /// changes, and the ledger goes on as before.
    #[test]
    fn a_compaction_cuts_stored_trades_down_to_what_is_kept() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("live.sqlite");
        let t = 1_800_000_000_000i64;
        let who = "0x00000000000000000000000000000000000000a1";
        let row = |n: i64| {
            let leg = |who: String| json!({"signer": who, "amount": n, "pad": "y".repeat(300)});
            let makers: Vec<Value> = (0..n % 9).map(|i| leg(format!("0x{i:040x}"))).collect();
            json!({"id": n, "market": {"id": 9, "description": "x".repeat(2_000)},
                "taker": leg(who.into()), "makers": makers})
        };
        let kept = |n: i64| json!({"id": n, "market": {"id": 9}, "makersTotal": n % 9});
        {
            let c = Connection::open(&path)?;
            c.execute_batch(OLD_FORM)?;
        }
        {
            // A ledger from before keeps its tables, and works with them.
            let mut c = open(&path)?;
            assert!(without_rowid(&c, "raw")? && without_rowid(&c, "kv")?);
            write(&mut c, |tx| {
                for n in 0..200 {
                    let leg = json!({"row": row(n), "target": {"wallet": who, "qty": n}});
                    assert!(raw(tx, "rest", &format!("r{n:03}"), t + n, &leg)?);
                    assert!(!raw(tx, "rest", &format!("r{n:03}"), t, &json!({}))?);
                    raw(tx, "signer", &format!("s{n:03}"), t + n, &row(n))?;
                    raw(
                        tx,
                        "chain",
                        &format!("c{n:03}"),
                        t + n,
                        &json!({"log": "z".repeat(1_000)}),
                    )?;
                    for value in ["first", "last"] {
                        put(
                            tx,
                            &format!("diag:{n:03}"),
                            &format!("{value} {}", "d".repeat(1_200)),
                        )?;
                    }
                }
                raw(tx, "rest", "unreadable", t, &json!({"row": 1}))?;
                raw(tx, "own", "x", t, &json!({"makers": [1, 2]}))
            })?;
        }
        let first = compact_without_books(&path, 0, t)?;
        assert_eq!(first["integrity_check"], "ok");
        let size = |out: &Value, when: &str| out[when].as_u64().unwrap();
        let (before, after) = (size(&first, "before_bytes"), size(&first, "after_bytes"));
        assert!(after * 4 < before, "{before} {after}");
        let second = compact_without_books(&path, 0, t)?;
        assert!(
            size(&second, "after_bytes").abs_diff(after) < 40_000,
            "{second}"
        );

        let mut c = open(&path)?;
        assert!(!without_rowid(&c, "raw")? && !without_rowid(&c, "kv")?);
        let read = |c: &Connection, id: &str| -> Result<(i64, Value)> {
            let sql = "SELECT observed_ms,payload FROM raw WHERE id=?";
            let (at, payload): (i64, String) =
                c.query_row(sql, [id], |r| Ok((r.get(0)?, r.get(1)?)))?;
            Ok((at, serde_json::from_str(&payload)?))
        };
        for n in 0..200 {
            let leg = json!({"row": kept(n), "target": {"wallet": who, "qty": n}});
            assert_eq!(read(&c, &format!("r{n:03}"))?, (t + n, leg));
            assert_eq!(read(&c, &format!("s{n:03}"))?, (t + n, kept(n)));
            let log = json!({"log": "z".repeat(1_000)});
            assert_eq!(read(&c, &format!("c{n:03}"))?, (t + n, log));
            let value: Option<String> = get(&c, &format!("diag:{n:03}"))?;
            assert!(value.is_some_and(|v| v.starts_with("last ") && v.len() == 1_205));
        }
        assert_eq!(read(&c, "unreadable")?, (t, json!({"row": 1})));
        assert_eq!(read(&c, "x")?, (t, json!({"makers": [1, 2]})));
        let rows: i64 = c.query_row("SELECT count(*) FROM raw", [], |r| r.get(0))?;
        assert_eq!(rows, 602);
        // What is there is not added again, and a value takes the place of the one before.
        write(&mut c, |tx| {
            assert!(!raw(tx, "rest", "r001", t, &json!({}))?);
            assert!(raw(tx, "rest", "r999", t, &json!({}))?);
            put(tx, "diag:001", "new")
        })?;
        assert_eq!(get::<String>(&c, "diag:001")?.as_deref(), Some("new"));
        Ok(())
    }

    /// The room that a row takes is told as the file has it, in both forms of a table. What is
    /// too long for the tree gets pages of its own, and there are more of those without a rowid.
    #[test]
    fn the_room_of_a_row_is_that_of_the_file() -> Result<()> {
        for (bytes, ordinary, without) in [
            (1_002, 1_002, 1_002),
            (1_003, 1_003, 4_585),
            (4_061, 4_061, 4_585),
            (4_062, 4_585, 4_585),
            (5_200, 5_204, 8_681),
        ] {
            assert_eq!(on_disk(bytes, true), ordinary, "{bytes}");
            assert_eq!(on_disk(bytes, false), without, "{bytes}");
        }
        // Against files: 400 rows of one length, and the room that is told for them.
        for old in [false, true] {
            for payload in [500, 1_300, 5_000, 12_000] {
                let dir = tempfile::tempdir()?;
                let path = dir.path().join("x.sqlite");
                if old {
                    Connection::open(&path)?.execute_batch(OLD_FORM)?;
                }
                let mut c = open(&path)?;
                c.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_| Ok(()))?;
                let before = std::fs::metadata(&path)?.len();
                write(&mut c, |tx| {
                    (0..400).try_for_each(|n| {
                        let id = crate::protocol::keccak(format!("{n}"));
                        raw(tx, "rest", &id, 1_000 + n, &"x".repeat(payload - 2)).map(drop)
                    })
                })?;
                let told = weights(&c)?;
                c.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_| Ok(()))?;
                let grown = (std::fs::metadata(&path)?.len() - before) as f64;
                // The tree is not full, and there are the indexes.
                let share = told[0].2 as f64 / grown;
                assert!((0.55..1.0).contains(&share), "{old} {payload}: {share}");
            }
        }
        Ok(())
    }

    /// What takes the room is told by the number of rows and the size of some of them, the
    /// heaviest first. Rows that an older version wrote are longer than those of today, and
    /// count with their own size. What is not there is not in it.
    #[test]
    fn the_heaviest_records_come_first() -> Result<()> {
        let c = memory()?;
        assert_eq!(weights(&c)?, []);
        // Two thirds are of before, 9 kB each, and the last of today, 1 kB each.
        for n in 0..300 {
            let pad = "x".repeat(if n < 200 { 8_990 } else { 990 });
            raw(
                &c,
                "rest",
                &format!("{n}"),
                1_000 + n * 7,
                &json!({"p": pad}),
            )?;
            // Of the markets with books in the old format, the newest have none.
            let pad = "b".repeat(if n < 200 { 3_000 } else { 100 });
            put(&c, &format!("book_ev:{:04}", 1_000 + n), &pad)?;
        }
        raw(&c, "chain", "a", 1, &json!({"pad": "z".repeat(5_000)}))?;
        for n in 0..40 {
            put(&c, &format!("diag:{n}"), &"d".repeat(2_000))?;
            c.execute(
                "INSERT INTO books VALUES('1',?1,?1,?2)",
                params![n, "b".repeat(4_000)],
            )?;
        }
        let all = weights(&c)?;
        let told: Vec<(&str, i64)> = all.iter().map(|x| (x.0, x.1)).collect();
        assert_eq!(
            told,
            [
                ("平台接口的成交记录", 300),
                ("决策用到的盘口（旧格式）", 300),
                ("盘口快照", 40),
                ("决策明细", 40),
                ("链上成交", 1),
            ]
        );
        // The first is 1.9 MB, and is told within a few per cent.
        let kb: Vec<i64> = all.iter().map(|x| x.2 / 1_000).collect();
        assert!((1_850..1_950).contains(&kb[0]), "{kb:?}");
        assert!((300..700).contains(&kb[1]), "{kb:?}");
        assert_eq!(kb[2..], [160, 80, 5]);
        // In a table of the old form, those of 1 kB take a page of their own as well.
        c.execute_batch("ALTER TABLE raw RENAME TO was; DROP INDEX raw_source_observed;")?;
        c.execute_batch(OLD_FORM.split_once(';').unwrap().1)?;
        c.execute_batch(
            "INSERT INTO raw SELECT * FROM was;
             CREATE INDEX raw_source_observed ON raw(source, observed_ms);",
        )?;
        assert!((2_200..2_350).contains(&(weights(&c)?[0].2 / 1_000)));
        let sizes = [
            (47 << 20, "47 MB"),
            (1 << 30, "1.0 GB"),
            (2_000 << 20, "2.0 GB"),
        ];
        assert!(sizes.iter().all(|(bytes, text)| size_cn(*bytes) == *text));
        Ok(())
    }

    #[test]
    fn compact_without_books_reclaims_space_preserves_all_ledgers_and_guards_running() -> Result<()>
    {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("live.sqlite");
        let t = 1_800_000_000_000i64;
        {
            let mut c = open(&path)?;
            write(&mut c, |tx| {
                put(tx, "live", &true)?;
                put(tx, "heartbeat", &t)?;
                put(tx, "portfolio", &json!({"cash": "162.69", "positions": {}}))?;
                tx.execute(
                    "INSERT INTO alerts VALUES('a1','提醒',?1,'hello')",
                    [t - 10_000],
                )?;
                tx.execute(
                    "INSERT INTO delivery(alert,chat,state,attempts,due_ms,lease_until) VALUES('a1',7,'sent',1,0,0)",
                    [],
                )?;
                // Insert non-contiguous rowids in `decisions` to verify exact rowid preservation.
                tx.execute(
                    "INSERT INTO decisions(_rowid_,id,market,wallet,side,outcome,source_ms,observed_ms,decided_ms,history,reason,decision_us,submit_us,fill_us,intent) \
                     VALUES(42,'d1','5398148','0x1111111111111111111111111111111111111111','BUY','U',?1,?1,?1,0,'BUY',120,500,900,'0xhash1')",
                    [t - 5_000],
                )?;
                tx.execute("INSERT INTO decision_notes VALUES('d1','detail-1')", [])?;
                tx.execute(
                    "INSERT INTO intents VALUES('i1','0xhash1','5398148','FILLED','d1','{\"id\":\"i1\"}')",
                    [],
                )?;
                tx.execute(
                    "INSERT INTO audit(id,time_ms,kind,data) VALUES(99,?1,'risk','{\"ok\":true}')",
                    [t - 4_000],
                )?;
                raw(tx, "chain", "r1", t - 3_000, &json!({"ok": 1}))?;
                // Insert 1,200 large book snapshots (~2.5 MB) spanning old (>2h) and recent (<10m).
                let big_snap = format!("{{\"pad\":\"{}\"}}", "x".repeat(2_000));
                let mut ins = tx.prepare("INSERT INTO books VALUES(?1,?2,?3,?4)")?;
                for i in 0..1_200i64 {
                    let obs = if i < 1_000 {
                        t - 3 * 3_600_000 + i
                    } else {
                        t - 300_000 + i
                    };
                    ins.execute(params!["5398148", obs, obs, &big_snap])?;
                }
                Ok(())
            })?;
        }

        // Guard 1: active heartbeat refuses compaction without modifying DB.
        assert!(compact_without_books(&path, 0, t).is_err());

        // Clear heartbeat but hold active execution lease -> still refused.
        {
            let mut c = open(&path)?;
            write(&mut c, |tx| {
                put(tx, "heartbeat", &0)?;
                let _ = acquire_exec_lease(tx, "inst-1", "live", false, t)?;
                Ok(())
            })?;
        }
        assert!(compact_without_books(&path, 0, t).is_err());

        // Release lease -> keep_books_hours=1 keeps strictly the 200 recent books!
        {
            let mut c = open(&path)?;
            write(&mut c, |tx| release_exec_lease(tx, "inst-1"))?;
        }
        let r1 = compact_without_books(&path, 1, t)?;
        assert_eq!(r1["books_before"], 1200);
        assert_eq!(r1["books_after"], 200);
        assert_eq!(r1["books_removed"], 1000);
        assert_eq!(r1["integrity_check"], "ok");
        assert!(r1["after_bytes"].as_u64().unwrap() < r1["before_bytes"].as_u64().unwrap());

        // Now full compact (`keep_books_hours = 0`): drops all remaining books and shrinks further.
        let r2 = compact_without_books(&path, 0, t)?;
        assert_eq!(r2["books_before"], 200);
        assert_eq!(r2["books_after"], 0);
        assert_eq!(r2["books_removed"], 200);
        assert_eq!(r2["integrity_check"], "ok");
        assert!(r2["after_bytes"].as_u64().unwrap() < r2["before_bytes"].as_u64().unwrap());

        // Verify ALL non-books data, exact rowids, audit IDs, and foreign keys survived bit-for-bit!
        let ro = open_readonly(&path)?;
        let dec_rowid: i64 =
            ro.query_row("SELECT rowid FROM decisions WHERE id='d1'", [], |r| {
                r.get(0)
            })?;
        assert_eq!(dec_rowid, 42);
        let audit_id: i64 =
            ro.query_row("SELECT id FROM audit WHERE kind='risk'", [], |r| r.get(0))?;
        assert_eq!(audit_id, 99);
        let intent_cnt: i64 = ro.query_row("SELECT count(*) FROM intents", [], |r| r.get(0))?;
        assert_eq!(intent_cnt, 1);
        let del_cnt: i64 =
            ro.query_row("SELECT count(*) FROM delivery WHERE alert='a1'", [], |r| {
                r.get(0)
            })?;
        assert_eq!(del_cnt, 1);
        assert_eq!(
            get::<Value>(&ro, "portfolio")?.unwrap()["cash"],
            json!("162.69")
        );
        Ok(())
    }

    /// Rows that have to stay come first in the ledger, more of them than are looked at in
    /// one go. The old ones behind them are reached all the same.
    #[test]
    fn rows_that_stay_do_not_keep_old_ones_from_being_removed() -> Result<()> {
        let mut c = memory()?;
        let now_ms = 100 * 86_400_000;
        let (fresh, old) = (now_ms - 1_000, now_ms - PRUNE_RETENTION_MS - 1_000);
        // What is left out of each kind of row: its key, and when it was last written.
        let kinds: [(&str, &str); 4] = [
            ("diag:", "recorded_ms"),
            ("net_track_closed:", "last_updated_ms"),
            ("book_ev:", "updated_ms"),
            // These go to the closed ones once their market has a winner.
            ("net_track:", "last_updated_ms"),
        ];
        write(&mut c, |c| {
            for (prefix, time) in kinds {
                for i in 0..4 * PRUNE_BATCH + 1 {
                    put(c, &format!("{prefix}m1:{i:06}"), &json!({ time: fresh }))?;
                }
                put(c, &format!("{prefix}m2:w"), &json!({ time: old }))?;
                put(c, &format!("{prefix}m3:w"), &json!({ time: fresh }))?;
            }
            put(c, "winner:m2", &"U")
        })?;
        let left = |c: &Connection, market: &str| -> Result<Vec<&str>> {
            let mut left = vec![];
            for (prefix, _) in kinds {
                if get::<Value>(c, &format!("{prefix}{market}:w"))?.is_some() {
                    left.push(prefix);
                }
            }
            Ok(left)
        };
        for _ in 0..3 {
            prune(&mut c, now_ms)?;
        }
        assert_eq!(left(&c, "m2")?, Vec::<&str>::new());
        assert_eq!(left(&c, "m3")?.len(), kinds.len());
        let rows: i64 =
            c.query_row("SELECT count(*) FROM kv WHERE key LIKE '%:m1:%'", [], |r| {
                r.get(0)
            })?;
        assert_eq!(rows, 4 * (4 * PRUNE_BATCH + 1));
        // It starts over: what has become old since is found as well.
        for (prefix, time) in kinds {
            put(&c, &format!("{prefix}m0:w"), &json!({ time: old }))?;
        }
        put(&c, "winner:m0", &"U")?;
        for _ in 0..3 {
            prune(&mut c, now_ms)?;
        }
        assert_eq!(left(&c, "m0")?, Vec::<&str>::new());
        Ok(())
    }
    /// Everything of this version that writes takes the lock. An older one, or a person with
    /// a database tool, does not: a compaction that somebody wrote into is given up.
    #[test]
    fn a_compaction_that_somebody_wrote_into_is_given_up() -> Result<()> {
        use std::sync::atomic::{AtomicBool, AtomicI64, Ordering::SeqCst};
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("live.sqlite");
        {
            let mut c = open(&path)?;
            put(&c, "n", &0)?;
            write(&mut c, |c| {
                for i in 0..3_000 {
                    audit(c, "test", json!({"i": i, "pad": "x".repeat(200)}))?;
                }
                Ok(())
            })?;
        }
        let (stop, written) = (AtomicBool::new(false), AtomicI64::new(0));
        let out = std::thread::scope(|s| {
            let writer = s.spawn(|| -> Result<()> {
                let c = open(&path)?;
                while !stop.load(SeqCst) {
                    put(&c, "n", &(written.load(SeqCst) + 1))?;
                    written.fetch_add(1, SeqCst);
                    std::thread::sleep(Duration::from_millis(1));
                }
                Ok(())
            });
            while written.load(SeqCst) < 3 {
                std::thread::yield_now();
            }
            let out = compact_without_books(&path, 0, now());
            stop.store(true, SeqCst);
            writer.join().expect("the writer").map(|()| out)
        })?;
        let why = format!("{:#}", out.expect_err("what was written is lost"));
        assert!(why.contains("压缩期间有别的程序写过账本"), "{why}");
        // Nothing has changed, and nothing is left behind.
        let c = open(&path)?;
        assert_eq!(get::<i64>(&c, "n")?, Some(written.load(SeqCst)));
        drop(c);
        let mut left: Vec<_> = std::fs::read_dir(dir.path())?
            .map(|f| Ok(f?.file_name().into_string().unwrap()))
            .collect::<Result<_>>()?;
        left.sort();
        assert_eq!(left, ["live.lock", "live.sqlite"]);
        // On its own it works.
        assert!(compact_without_books(&path, 0, now()).is_ok());
        Ok(())
    }

    #[test]
    fn lock_matrix_allows_run_and_web_together_while_blocking_duplicate_run_and_compact()
    -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("live.sqlite");
        let _ = open(&path)?;

        // 1. web starts first, then run starts -> MUST coexist; 2nd run and compact MUST fail.
        {
            let _web = lock_shared(&path)?;
            let _run = lock_runner(&path)?;
            assert!(lock_runner(&path).is_err(), "second run daemon must fail");
            assert!(
                lock_exclusive(&path).is_err(),
                "compact must fail while run+web hold shared maintenance lock"
            );
            // A second web reader also coexists cleanly.
            let _web2 = lock_shared(&path)?;
        }

        // 2. run starts first, then web starts -> MUST coexist; compact MUST fail.
        {
            let _run = lock_runner(&path)?;
            let _web = lock_shared(&path)?;
            assert!(lock_exclusive(&path).is_err());
        }

        // 3. compact holds exclusive lock -> BOTH run and web MUST fail until released.
        {
            let _compact = lock_exclusive(&path)?;
            assert!(lock_runner(&path).is_err());
            assert!(lock_shared(&path).is_err());
            let wait = Duration::from_millis(120);
            let start = std::time::Instant::now();
            assert!(lock_exclusive_within(&path, wait).is_err());
            assert!(start.elapsed() >= wait);
        }

        // 4. After compact releases, run + web succeed again.
        let _run = lock_runner(&path)?;
        let _web = lock_shared(&path)?;
        Ok(())
    }
}
