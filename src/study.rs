//! Counterfactual paper replay of one settled, confirmed market. The archive
//! stays read-only. Fees, parameters and books come from the original clock.
use crate::{
    config::{Config, Watchlist},
    db,
    engine::Engine,
    net::chain::Head,
    orders::{self, Intent, Portfolio},
    protocol::{Book, Direction, Fill, Log, Market},
    units::{CLOCK_SKEW_MS, ZERO, now},
};
use anyhow::{Context, Result, ensure};
use rusqlite::{Connection, OpenFlags, OptionalExtension, params};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
};

const DELAYS: [i64; 5] = [500, 1000, 2000, 3000, 5000];

pub(crate) fn save_terms(c: &Connection, m: &Market, t: i64) -> Result<()> {
    c.prepare_cached("INSERT INTO market_frames VALUES(?,?,?,?) ON CONFLICT(market,observed_ms) DO UPDATE SET valid_until=excluded.valid_until,metadata=excluded.metadata")?
        .execute(params![m.id,t,m.valid_until,serde_json::to_string(m)?])?;
    Ok(())
}

fn insufficient(market: Option<&str>, why: &str) -> Value {
    json!({"status":"insufficient","market":market,"reason":why,"extra_delays_ms":DELAYS,"confirmations":[1,2],"scenarios":[]})
}

struct Input {
    time: i64,
    rows: Vec<(Fill, Log, i64)>,
}
fn inputs(c: &Connection, m: &Market, w: &Watchlist) -> Result<Option<Vec<Input>>> {
    let targets = w.signals();
    let mut query = c.prepare(
        "SELECT id,decided_ms,history,wallet FROM decisions WHERE market=? ORDER BY rowid",
    )?;
    let mut data = query.query([&m.id])?;
    let mut result = Vec::new();
    let mut previous = None;
    let mut unique = BTreeSet::new();
    let mut statement =
        c.prepare_cached("SELECT payload,observed_ms FROM raw WHERE source='chain' AND id=?")?;
    while let Some(row) = data.next()? {
        let wallet: String = row.get(3)?;
        if !targets.contains(&wallet) {
            continue;
        }
        let time: i64 = row.get(1)?;
        if row.get::<_, bool>(2)? || previous.is_some_and(|t| time < t) {
            return Ok(None);
        }
        previous = Some(time);
        let id: String = row.get(0)?;
        let parts = db::get::<Vec<String>>(c, &format!("components:{id}"))?
            .unwrap_or_else(|| vec![id.clone()]);
        ensure!(parts.last() == Some(&id), "减仓来源不完整");
        let mut rows = Vec::with_capacity(parts.len());
        for component in parts {
            ensure!(unique.insert(component.clone()), "重复来源");
            let (payload, observed): (String, i64) =
                statement.query_row([&component], |r| Ok((r.get(0)?, r.get(1)?)))?;
            let log: Log = serde_json::from_str(&payload)?;
            let fill = log.decode(m)?;
            ensure!(
                fill.id == component
                    && fill.wallet == wallet
                    && fill.time <= observed + CLOCK_SKEW_MS
                    && observed <= time,
                "归档时间或成交来源异常"
            );
            rows.push((fill, log, observed));
        }
        result.push(Input { time, rows });
    }
    Ok(Some(result))
}

// The venue timestamp alone is insufficient. A late book published before a
// decision but received after it must never be used by that decision.
fn book_at(c: &Connection, id: &str, t: i64) -> Result<Option<Book>> {
    let raw:Option<String>=c.prepare_cached("SELECT snapshot FROM books WHERE market=?1 AND time_ms<=?2 AND observed_ms<=?2 ORDER BY time_ms DESC, observed_ms DESC LIMIT 1")?
        .query_row(params![id,t],|r|r.get(0)).optional()?;
    raw.map(|s| Ok(serde_json::from_str(&s)?)).transpose()
}
fn terms_at(c: &Connection, market: &Market, t: i64) -> Result<Option<Market>> {
    let raw:Option<(String,i64)>=c.prepare_cached("SELECT metadata,valid_until FROM market_frames WHERE market=?1 AND observed_ms<=?2 ORDER BY observed_ms DESC LIMIT 1")?
        .query_row(params![market.id,t],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
    let Some((s, valid_until)) = raw else {
        return Ok(None);
    };
    let mut m: Market = serde_json::from_str(&s)?;
    m.validate()?;
    ensure!(
        m.id == market.id
            && m.start == market.start
            && m.end == market.end
            && m.exchange == market.exchange
            && m.tokens == market.tokens
            && m.asset == market.asset,
        "历史场次映射冲突"
    );
    m.valid_until = valid_until;
    Ok(Some(m))
}
struct Study<'a> {
    source: &'a Connection,
    market: &'a Market,
    trades: Vec<Input>,
    winner: Direction,
}
impl Study<'_> {
    fn scenario(
        &self,
        cfg: &Config,
        w: &Watchlist,
        delay: i64,
        confirmations: usize,
    ) -> Result<Value> {
        let mut cfg = cfg.clone();
        cfg.confirmations = confirmations;
        // Do not re-group fills using a different window. Their original grouping
        // and full observed collection delay are already part of each Input.
        cfg.sell_batch_ms = 250;
        let engine = Engine::new(&cfg, w);
        let mut db = db::memory()?;
        let mut fees = ZERO;
        let mut gaps = 0;
        let mut reasons: BTreeMap<&str, u64> = BTreeMap::new();
        let mut orders = Vec::new();
        let mut last = self.market.end;
        for signal in &self.trades {
            let t = signal.time.checked_add(delay).context("延迟时间越界")?;
            last = last.max(t);
            if t >= self.market.end {
                *reasons.entry("已到期").or_default() += 1;
                continue;
            }
            let Some(m) = terms_at(self.source, self.market, t)? else {
                *reasons.entry("缺少当时的市场参数").or_default() += 1;
                gaps += 1;
                break;
            };
            if m.valid_until < t {
                *reasons.entry("当时市场暂停或参数过期").or_default() += 1;
                gaps += 1;
                break;
            }
            let book = book_at(self.source, &m.id, t)?;
            let d = db::write(&mut db, |c| {
                engine.ingest_burst(c, &m, book.as_ref(), &signal.rows, t, false)
            })?;
            *reasons.entry(d.reason).or_default() += 1;
            if d.reason == "盘口过期" || db::flag(&db, &format!("lock:{}", m.id))? {
                gaps += 1;
                break;
            }
            if let Some(hash) = d.intent {
                let i = Intent::by_hash(&db, &hash)?.context("模拟订单缺失")?;
                fees = fees.plus(i.expected.fee)?;
                orders.push(json!({"side":i.side,"outcome":i.dir,"gross_usdt":i.filled.cash,
                  "shares":i.filled.qty,"fee_usdt_equivalent":i.expected.fee,"average":i.expected.avg,
                  "slippage":i.slippage,"impact":i.expected.impact,"decision_ms":t}));
            }
        }
        let status = if gaps > 0 {
            "insufficient"
        } else if orders.is_empty() {
            "no_order"
        } else {
            "simulated"
        };
        let pnl = if status == "simulated" {
            // Settlement is intentionally unavailable during all decision steps.
            db::write(&mut db, |c| {
                orders::settle(c, &cfg, self.market, self.winner, last)
            })?;
            Some(Portfolio::load(&db, &cfg, last)?.cash.diff(cfg.cash))
        } else {
            None
        };
        Ok(
            json!({"extra_delay_ms":delay,"confirmations":confirmations,"status":status,
            "net_usdt_after_settlement":pnl,"estimated_fees_usdt":(gaps==0).then_some(fees),
            "reasons":reasons,"orders":if gaps>0 {vec![]}else{orders}}),
        )
    }
}

pub fn compare(path: &Path, cfg: &Config, w: &Watchlist, requested: Option<&str>) -> Result<Value> {
    if let Some(id) = requested {
        ensure!(
            id.parse::<u64>()
                .is_ok_and(|n| n != 0 && n.to_string() == id),
            "请使用真实数字市场 ID"
        );
    }
    if !path.is_file() {
        return Ok(insufficient(
            requested,
            "没有本地模拟账本。先在联网模拟模式采集完整场次。",
        ));
    }
    let mut archive = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    let c = archive.transaction()?;
    ensure!(!db::flag(&c, "live")?, "只分析模拟数据");
    let selected=match requested{
        Some(id)=>Some(id.to_owned()),
        None=>c.query_row("SELECT d.market FROM decisions d JOIN kv k ON k.key='winner:'||d.market ORDER BY d.rowid DESC LIMIT 1",[],|r|r.get(0)).optional()?
    };
    let Some(id) = selected.as_deref() else {
        return Ok(insufficient(
            None,
            "没有完整的已结算场次，历史样本缺真实盘口及到达时间。",
        ));
    };
    let gap = |reason: &str| Ok::<_, anyhow::Error>(insufficient(Some(id), reason));
    let Some(m) = db::get::<Market>(&c, &format!("market_meta:{id}"))? else {
        return gap("缺少历史场次参数。");
    };
    let Some(winner) = db::get::<Direction>(&c, &format!("winner:{id}"))? else {
        return gap("缺少已核验的结算结果。");
    };
    m.validate()?;
    if m.id != id || m.asset != cfg.asset || m.seconds != cfg.seconds || now() < m.end {
        return gap("标的、周期或结算时间不符合配置。");
    }
    if db::flag(&c, "reorg")?
        || db::flag(&c, &format!("lock:{id}"))?
        || db::pending(&c, Some(id))?
        || db::get::<Head>(&c, "head")?.is_none_or(|h| h.time < m.end)
        || db::get::<i64>(&c, "first_snapshot")?.is_none_or(|t| t >= m.start)
    {
        return gap("首个快照过晚、链上确认不全，或该市场仍有未决状态。");
    }
    let complete:bool=c.query_row("SELECT EXISTS(SELECT 1 FROM totals WHERE market=?1) AND NOT EXISTS(SELECT 1 FROM totals WHERE market=?1 AND (chain_qty!=rest_qty OR checked=0)) AND EXISTS(SELECT 1 FROM books WHERE market=?1) AND EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='market_frames')",[id],|r|r.get(0))?;
    if !complete {
        return gap("缺少真实盘口、当时市场参数或完整的双源数量核对。");
    }
    let Some(trades) = inputs(&c, &m, w)? else {
        return gap("有历史补漏或观察时钟回退，无法还原完整实时顺序。");
    };
    if trades.is_empty() {
        return gap("该场次没有目标成交。");
    }
    let study = Study {
        source: &c,
        market: &m,
        winner,
        trades,
    };
    let mut rows = Vec::new();
    for ms in DELAYS {
        for n in [1, 2] {
            rows.push(study.scenario(cfg, w, ms, n)?);
        }
    }
    let any = rows.iter().any(|r| r["status"] == "simulated");
    Ok(
        json!({"market":id,"status":if any{"simulated"}else{"insufficient"},
        "scope":"单场次离线估算，额外延迟从原决策时间开始。无跨场资金占用或排队撮合建模。",
        "decision_count":study.trades.len(),"scenarios":rows}),
    )
}

#[cfg(test)]
mod tests;
