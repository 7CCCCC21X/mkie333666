//! Read-only views of the ledger, shared by the command line and the web console.
use crate::{
    config::{Config, Watchlist},
    db,
    monitor::Graph,
    orders::Portfolio,
    units::{ZERO, bjt, clean, now},
};
use anyhow::Result;
use rusqlite::Connection;
use serde_json::{Map, Value, json};
use std::collections::{BTreeMap, BTreeSet};

pub fn status(c: &Connection, cfg: &Config, w: &Watchlist) -> Result<Value> {
    let g = Graph::load(c, w)?;
    let live = db::flag(c, "live")?;
    let beat = db::get::<i64>(c, "heartbeat")?;
    let mut health = serde_json::Map::new();
    let mut q =
        c.prepare("SELECT key,value FROM kv WHERE key LIKE 'health:%' OR key LIKE 'lock:%'")?;
    for row in q.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))? {
        let (key, v) = row?;
        health.insert(key, serde_json::from_str(&v)?);
    }
    Ok(json!({
        "mode":if live{"live"}else{"paper"},"live":live,
        "exchange_compiled":cfg!(feature="exchange"),
        "execution_cash":db::get::<Value>(c,"execution_cash")?,"funds_ready":db::flag(c,"funds_ready")?,
        "wallet_ready":db::flag(c,"wallet_ready")?,"feed":db::get::<String>(c,"feed")?,
        "running":beat.is_some_and(|t|t>0 && (0..15000).contains(&(now()-t))),
        "heartbeat":beat.filter(|t|*t>0).map(bjt),"head":db::get::<Value>(c,"head")?,
        "wallets":w.seeds().len(),"signals":if live{w.live_allowlist.len()}else{w.signals().len()},"accounts":g.accounts.len(),"candidates":g.candidates.len(),
        "paused":db::flag(c,"pause")?,"emergency":db::flag(c,"emergency")?,"reorg":db::flag(c,"reorg")?,
        "pending":db::pending(c,None)?,"portfolio":Portfolio::load(c,cfg,now())?,
        "telegram":if db::get::<Vec<i64>>(c,"routes")?.is_some_and(|v|!v.is_empty()){"enabled"}else{"preview"},
        "delivery":db::notifications(c)?,"metrics":db::metrics(c,false)?,"sources":health,
    }))
}

/// Names and alert text can come from other people's profiles. Bidirectional overrides and
/// control characters could make a page show a different address or amount than the data.
fn display(text: &str) -> String {
    text.chars()
        .filter(|c| *c == '\n' || !c.is_control())
        .filter(|c| !matches!(c, '\u{202a}'..='\u{202e}' | '\u{2066}'..='\u{2069}'))
        .collect()
}
fn names(g: &Graph) -> BTreeMap<&str, String> {
    g.accounts
        .iter()
        .map(|(a, account)| (a.as_str(), clean(&account.name)))
        .collect()
}
fn limits(cfg: &Config) -> Value {
    json!({
        "cash":cfg.cash,"fixed":cfg.fixed,"ratio":cfg.ratio,"max_order":cfg.max_order,
        "max_market":cfg.max_market,"max_markets":cfg.max_markets,"loss":cfg.loss,
        "trigger":cfg.trigger,"window_ms":cfg.window_ms,"confirmations":cfg.confirmations,
        "chase":cfg.chase,"max_price":cfg.max_price,"cutoff_ms":cfg.cutoff,
    })
}

/// The console header and overview in one read. The position list is summarized here:
/// closed positions stay in the ledger forever and have their own view.
pub fn overview(c: &Connection, cfg: &Config, w: &Watchlist) -> Result<Value> {
    let mut v = status(c, cfg, w)?;
    let p = Portfolio::load(c, cfg, now())?;
    let open = p.positions.values().filter(|x| x.qty > ZERO);
    let basis = open.clone().try_fold(ZERO, |n, x| n.plus(x.basis))?;
    let extra = json!({
        "now":now(),
        "heartbeat_ms":db::get::<i64>(c,"heartbeat")?.filter(|t|*t>0),
        "executor":db::get::<String>(c,"executor")?,
        "portfolio":{"cash":p.cash,"loss":p.loss,"day":p.day,"open":open.count(),"open_basis":basis,"closed":p.positions.values().filter(|x|x.qty==ZERO).count()},
        "limits":limits(cfg),
    });
    if let (Value::Object(all), Value::Object(more)) = (&mut v, extra) {
        all.extend(more);
    }
    Ok(v)
}

/// Strategy positions with the newest orders. Closed positions are capped, newest market first.
pub fn positions(c: &Connection, cfg: &Config, w: &Watchlist) -> Result<Value> {
    const CLOSED: usize = 100;
    let g = Graph::load(c, w)?;
    let names = names(&g);
    let p = Portfolio::load(c, cfg, now())?;
    let mut held = p.positions.iter().collect::<Vec<_>>();
    // Market IDs are numbers that grow with time. Open positions first, then newest first.
    held.sort_by(|(a, x), (b, y)| {
        (x.qty == ZERO)
            .cmp(&(y.qty == ZERO))
            .then_with(|| (b.len(), b.as_str()).cmp(&(a.len(), a.as_str())))
    });
    let closed = held.iter().filter(|(_, x)| x.qty == ZERO).count();
    let mut rows = vec![];
    for (id, x) in held
        .into_iter()
        .take(p.positions.len() - closed + CLOSED.min(closed))
    {
        rows.push(json!({
            "market":id,"leader":x.leader,"name":names.get(x.leader.as_str()),"dir":x.dir,
            "qty":x.qty,"basis":x.basis,"spent":x.spent,"opens":x.opens,"sold":x.sold,"open":x.qty>ZERO,
            "winner":db::get::<Value>(c,&format!("winner:{id}"))?,
            "locked":db::flag(c,&format!("lock:{id}"))?,
        }));
    }
    let mut q = c.prepare("SELECT data FROM intents ORDER BY rowid DESC LIMIT 100")?;
    let mut orders = vec![];
    for data in q.query_map([], |r| r.get::<_, String>(0))? {
        let mut order: Value = serde_json::from_str(&data?)?;
        if let Some(leader) = order["leader"].as_str() {
            order["name"] = json!(names.get(leader));
        }
        orders.push(order);
    }
    Ok(json!({
        "cash":p.cash,"loss":p.loss,"day":p.day,"positions":rows,
        "closed_total":closed,"closed_shown":CLOSED.min(closed),"orders":orders,
    }))
}

/// The newest fill decisions, with the account name for known wallets.
pub fn decisions(c: &Connection, w: &Watchlist, limit: usize) -> Result<Value> {
    let g = Graph::load(c, w)?;
    let names = names(&g);
    let mut q = c.prepare(
        "SELECT id,market,wallet,side,outcome,source_ms,observed_ms,decided_ms,history,reason,decision_us,submit_us,fill_us,intent FROM decisions ORDER BY rowid DESC LIMIT ?",
    )?;
    let mut rows = q.query([limit as i64])?;
    let mut list = vec![];
    while let Some(r) = rows.next()? {
        let wallet: String = r.get(2)?;
        list.push(json!({
            "id":r.get::<_,String>(0)?,"market":r.get::<_,String>(1)?,"name":names.get(wallet.as_str()),
            "wallet":wallet,"side":r.get::<_,String>(3)?,"dir":r.get::<_,String>(4)?,
            "source_ms":r.get::<_,i64>(5)?,"observed_ms":r.get::<_,i64>(6)?,"decided_ms":r.get::<_,i64>(7)?,
            "history":r.get::<_,bool>(8)?,"reason":r.get::<_,String>(9)?,"decision_us":r.get::<_,i64>(10)?,
            "submit_us":r.get::<_,Option<i64>>(11)?,"fill_us":r.get::<_,Option<i64>>(12)?,
            "intent":r.get::<_,Option<String>>(13)?,
        }));
    }
    Ok(json!(list))
}

/// The newest alerts and how far each one got through Telegram. Chat IDs stay out.
pub fn alerts(c: &Connection, limit: usize) -> Result<Value> {
    let mut q =
        c.prepare("SELECT id,kind,created_ms,body FROM alerts ORDER BY rowid DESC LIMIT ?")?;
    let mut rows = q.query([limit as i64])?;
    let mut list = vec![];
    let mut index = BTreeMap::new();
    while let Some(r) = rows.next()? {
        let id: String = r.get(0)?;
        index.insert(id.clone(), list.len());
        list.push(json!({
            "id":id,"kind":r.get::<_,String>(1)?,"time_ms":r.get::<_,i64>(2)?,
            "text":display(&r.get::<_,String>(3)?),"delivery":{},
        }));
    }
    let mut q = c.prepare(
        "SELECT alert,state,count(*) FROM delivery WHERE alert IN (SELECT id FROM alerts ORDER BY rowid DESC LIMIT ?) GROUP BY alert,state",
    )?;
    let mut rows = q.query([limit as i64])?;
    while let Some(r) = rows.next()? {
        let id: String = r.get(0)?;
        if let Some(i) = index.get(&id) {
            list[*i]["delivery"][r.get::<_, String>(1)?] = json!(r.get::<_, i64>(2)?);
        }
    }
    Ok(json!(list))
}

/// Watched accounts, candidates waiting for review and external balances above the threshold.
pub fn watch(c: &Connection, cfg: &Config, w: &Watchlist, live: bool) -> Result<Value> {
    let g = Graph::load(c, w)?;
    let signals: BTreeSet<String> = if live {
        w.live_allowlist.iter().cloned().collect()
    } else {
        w.signals()
    };
    let accounts = g
        .accounts
        .iter()
        .map(|(a, x)| {
            json!({
                "address":a,"name":clean(&x.name),"group":clean(&x.group),"signal":signals.contains(a),
                "cash":g.balances.get(a),"hops":g.paths.get(a).map(Vec::len),
            })
        })
        .collect::<Vec<_>>();
    let mut candidates = g.candidates.iter().collect::<Vec<_>>();
    candidates.sort_by_key(|(_, x)| x.next_ms);
    let candidates = candidates
        .into_iter()
        .map(|(a, x)| {
            let last = x.path.last();
            json!({
                "address":a,"reason":display(&x.reason),"attempts":x.attempts,"next_ms":x.next_ms,
                "hops":x.path.len(),"amount":last.map(|t|t.amount),"time_ms":last.map(|t|t.time),
                "from":last.map(|t|&t.from),
            })
        })
        .collect::<Vec<_>>();
    let mut external = Map::new();
    for (a, v) in g.external_above(cfg) {
        external.insert(a, json!(v));
    }
    Ok(json!({
        "accounts":accounts,"candidates":candidates,"external_above":external,
        "public":g.public.len(),"contracts":g.contracts.len(),"paths":g.paths.len(),
        "threshold":cfg.threshold,"head":db::get::<Value>(c,"head")?,
        "marks":db::get::<Value>(c,"balance_report")?,
    }))
}
