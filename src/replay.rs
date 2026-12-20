//! Deterministic offline sample verification. Never constructs an HTTP client or opens a user database.
use crate::{
    config::{Account, Config, USDT, Watchlist, read_json},
    db,
    engine::Engine,
    monitor::{Balances, Graph, Tracker},
    protocol::*,
    units::*,
};
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::File,
    io::{BufRead, BufReader},
    path::Path,
};

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct FixtureMarket {
    chain_id: u64,
    asset: String,
    duration_seconds: i64,
    start_time_unix_sec: i64,
    end_time_unix_sec: i64,
    sample_id: String,
    token_directions: BTreeMap<String, Direction>,
    exchange: String,
    topic0: String,
}
#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Simulation {
    synthetic: bool,
    yes_bid: Amount,
    yes_ask: Amount,
    depth: Amount,
    precision: u32,
    fee_rate_bps: u32,
    fee_exponent: u32,
    min_qty: Amount,
    min_value: Amount,
}
impl Simulation {
    pub fn market(&self, root: &Path) -> Result<Market> {
        let sample: FixtureMarket = read_json(root.join("market.json"))?;
        ensure!(
            self.synthetic
                && self.yes_bid > ZERO
                && self.yes_ask > self.yes_bid
                && self.yes_ask < ONE
                && self.depth > ZERO,
            "仅支持明确标记的合成盘口"
        );
        ensure!(
            sample.topic0 == *FILLED && sample.chain_id == 56,
            "样本 ABI 不符"
        );
        let m = Market {
            id: sample.sample_id,
            asset: sample.asset,
            seconds: sample.duration_seconds,
            start: sample.start_time_unix_sec * 1000,
            end: sample.end_time_unix_sec * 1000,
            tokens: sample.token_directions,
            exchange: sample.exchange,
            precision: self.precision,
            fee_rate_bps: self.fee_rate_bps,
            maker_fee_bps: 0,
            fee_exponent: self.fee_exponent,
            min_qty: self.min_qty,
            min_value: self.min_value,
            is_neg_risk: false,
            is_yield_bearing: false,
            protocol: crate::protocol::Protocol::Legacy,
            valid_until: sample.end_time_unix_sec * 1000,
        };
        m.validate()?;
        Ok(m)
    }
    pub fn yes_bid(&self) -> Amount {
        self.yes_bid
    }
    pub fn yes_ask(&self) -> Amount {
        self.yes_ask
    }
    pub fn depth(&self) -> Amount {
        self.depth
    }
    fn book(&self, time: i64) -> Book {
        Book {
            time,
            bids: vec![(self.yes_bid, self.depth)],
            asks: vec![(self.yes_ask, self.depth)],
        }
    }
}
#[derive(Deserialize, Serialize, Debug)]
struct Expected {
    address: String,
    name: String,
    action: Side,
    direction: Direction,
    first_bjt: String,
    last_bjt: String,
    fills: usize,
    distinct_orders: usize,
    gross_usdt: Amount,
    shares: Amount,
    first_tx: String,
}
fn verify(root: &Path, market: &Market, w: &Watchlist, fills: &[Fill]) -> Result<Vec<Expected>> {
    let mut groups = BTreeMap::new();
    let mut ids = BTreeSet::new();
    let mut orders = BTreeSet::new();
    for f in fills {
        ensure!(
            f.taker && (market.start..market.end).contains(&f.time) && ids.insert(f.id.clone()),
            "非主动成交、时间不符或重复日志"
        );
        orders.insert(f.hash.clone());
        groups
            .entry((f.wallet.clone(), f.side, f.dir))
            .or_insert_with(Vec::new)
            .push(f);
    }
    ensure!(
        ids.len() == 977 && orders.len() == 28 && groups.len() == 6,
        "样本总数异常"
    );
    let reader = csv::Reader::from_path(root.join("expected_actions.csv"))?;
    let mut output = vec![];
    for row in reader.into_deserialize::<Expected>() {
        let e = row?;
        let items = groups
            .remove(&(e.address.clone(), e.action, e.direction))
            .context("成交组缺失")?;
        let user = w
            .accounts
            .iter()
            .find(|a| a.address == e.address)
            .context("未知目标")?;
        ensure!(
            e.name == user.name && items.len() == e.fills && items[0].tx == e.first_tx,
            "账号、数量或首笔哈希不同"
        );
        ensure!(
            bjt(items[0].time) == e.first_bjt && bjt(items.last().unwrap().time) == e.last_bjt,
            "成交时间不符"
        );
        ensure!(
            items.iter().map(|f| &f.hash).collect::<BTreeSet<_>>().len() == e.distinct_orders,
            "订单数不同"
        );
        ensure!(
            items.iter().try_fold(ZERO, |v, x| v.plus(x.cash))? == e.gross_usdt
                && items.iter().try_fold(ZERO, |v, x| v.plus(x.qty))? == e.shares,
            "金额或份额不符"
        );
        output.push(e);
    }
    ensure!(groups.is_empty(), "未验证全部成交组");
    Ok(output)
}
#[derive(Deserialize)]
struct Discovery {
    initial_accounts: Vec<Account>,
    known_funding_addresses: Vec<String>,
    mock_account_lookup: BTreeMap<String, String>,
    expected_new_watch_only: Vec<String>,
    events: Vec<Flow>,
}
#[derive(Deserialize)]
struct Flow {
    time_bjt: String,
    from_address: String,
    to_address: String,
    usdt_display: Amount,
    #[serde(rename = "txHash")]
    tx: String,
    block: u64,
    #[serde(rename = "logIndex")]
    index: u64,
}
fn discover(root: &Path, cfg: &Config, seeds: &Watchlist) -> Result<Value> {
    let d: Discovery = read_json(root.join("discovery.json"))?;
    let mut db = db::memory()?;
    let mut w = seeds.clone();
    w.accounts = d.initial_accounts;
    w.funding_and_relay = d.known_funding_addresses;
    let mut g = Graph::new(&w.accounts);
    let tracker = Tracker::new(&w, cfg);
    for event in &d.events {
        let time = chrono::DateTime::parse_from_str(
            &format!("{} +0800", event.time_bjt),
            "%Y-%m-%d %H:%M:%S %z",
        )?
        .timestamp_millis();
        let h = Transfer {
            token: USDT.into(),
            from: event.from_address.clone(),
            to: event.to_address.clone(),
            amount: event.usdt_display,
            block: event.block,
            index: event.index,
            tx: event.tx.clone(),
            time,
        };
        db::write(&mut db, |c| {
            tracker.transaction(c, &mut g, std::slice::from_ref(&h), None)?;
            if let Some(name) = d.mock_account_lookup.get(&h.to) {
                g.confirm(c, cfg, &h.to, name, None, time)?;
            }
            g.save(c)
        })?;
    }
    let added = g
        .accounts
        .values()
        .filter(|a| a.group == "watch_only" && !a.paper_signal)
        .map(|a| a.name.clone())
        .collect::<BTreeSet<_>>();
    ensure!(
        d.events.len() == 8
            && added
                == d.expected_new_watch_only
                    .into_iter()
                    .collect::<BTreeSet<_>>()
            && w.live_allowlist.is_empty(),
        "资金发现回放结果不符"
    );
    Ok(
        json!({"transfers":d.events.len(),"new_watch_only":added,"live_permissions":w.live_allowlist.len()}),
    )
}
#[derive(Deserialize)]
struct Snapshot {
    block: u64,
    block_time: String,
    chain_id: u64,
    contract: String,
    decimals: u8,
    balances_wei: BTreeMap<String, String>,
}
fn balances(root: &Path, cfg: &Config, w: &Watchlist) -> Result<Value> {
    let data: Snapshot = read_json(root.join("balances.json"))?;
    ensure!(
        data.chain_id == 56 && data.contract == USDT && data.decimals == 18,
        "余额合约不符"
    );
    let values = data
        .balances_wei
        .into_iter()
        .map(|(a, v)| Ok((a, Amount::from_wei(&v)?)))
        .collect::<Result<Balances>>()?;
    ensure!(
        values.keys().cloned().collect::<BTreeSet<_>>() == w.seeds(),
        "快照缺少地址"
    );
    let time = chrono::DateTime::parse_from_rfc3339(&data.block_time)?.timestamp_millis();
    let db = db::memory()?;
    let mut g = Graph::new(&w.accounts);
    let alerts = g
        .snapshot(&db, cfg, &values, data.block, time)?
        .into_iter()
        .map(|a| json!({"name":g.accounts[&a].name,"cash":values[&a],"address":a}))
        .collect::<Vec<_>>();
    ensure!(
        g.snapshot(&db, cfg, &values, data.block, time)?.is_empty(),
        "快照重复提醒"
    );
    let sample: Option<String> = db
        .prepare("SELECT body FROM alerts ORDER BY rowid LIMIT 1")?
        .query_map([], |r| r.get(0))?
        .next()
        .transpose()?;
    Ok(
        json!({"predict_alerts":alerts,"external_above":g.external_above(cfg),"telegram_preview":sample}),
    )
}
pub fn run(root: &Path, sim: &Simulation, cfg: &Config, w: &Watchlist) -> Result<Value> {
    let market = sim.market(root)?;
    let input = BufReader::new(File::open(root.join("orderfilled.jsonl"))?);
    let mut entries = input
        .lines()
        .map(|line| {
            let raw: Log = serde_json::from_str(&line?)?;
            let fill = raw.decode(&market)?;
            let observed = fill.time;
            Ok((fill, raw, observed))
        })
        .collect::<Result<Vec<_>>>()?;
    entries.sort_by_key(|(f, _, _)| (f.block, f.index));
    let fills = entries
        .iter()
        .map(|(f, _, _)| f.clone())
        .collect::<Vec<_>>();
    let verified = verify(root, &market, w, &fills)?;
    let engine = Engine::new(cfg, w);
    let mut con = db::memory()?;
    let mut counts = vec![];
    for _ in 0..3 {
        let mut start = 0;
        while start < entries.len() {
            let (f, _, seen) = &entries[start];
            let mut end = start + 1;
            let delay = if f.side == Side::Sell {
                cfg.sell_batch_ms as i64
            } else {
                0
            };
            if delay > 0 {
                while let Some((next, _, stamp)) = entries.get(end) {
                    if next.side != Side::Sell
                        || next.hash != f.hash
                        || next.wallet != f.wallet
                        || next.taker != f.taker
                        || next.dir != f.dir
                        || stamp - seen > delay
                    {
                        break;
                    }
                    end += 1;
                }
            }
            // A subsequent order closes the collection window. No later book is used.
            let time = entries
                .get(end)
                .map_or(seen + delay, |r| (seen + delay).min(r.2));
            let book = sim.book(*seen);
            db::write(&mut con, |c| {
                engine.ingest_burst(c, &market, Some(&book), &entries[start..end], time, false)
            })?;
            start = end;
        }
        counts.push(con.query_row("SELECT count(*) FROM intents", [], |r| r.get::<_, i64>(0))?);
    }
    let buys: i64 = con.query_row(
        "SELECT count(*) FROM decisions WHERE reason='BUY'",
        [],
        |r| r.get(0),
    )?;
    ensure!(
        counts[0] == counts[1] && counts[1] == counts[2] && buys <= i64::from(cfg.reversals) + 1,
        "重复开仓或重复执行意图"
    );
    let chain_records: i64 =
        con.query_row("SELECT count(*) FROM raw WHERE source='chain'", [], |r| {
            r.get(0)
        })?;
    ensure!(chain_records == entries.len() as i64, "回放遗漏原始成交");
    Ok(json!({
        "wallets":w.seeds().len(),"paper_signals":w.signals().len(),
        "historical":{"logs":entries.len(),"order_hashes":fills.iter().map(|f|&f.hash).collect::<BTreeSet<_>>().len(),"verified":verified},
        "discovery":discover(root,cfg,w)?,"snapshot":balances(root,cfg,w)?,
        "simulation":{"book":sim,"clock":"synthetic_block_seconds","chain_records":chain_records,"sell_batch_ms":cfg.sell_batch_ms,"buys":buys,"sells":counts[0]-buys,"intents_per_pass":counts,"metrics":db::metrics(&con,true)?}
    }))
}

#[test]
fn historical_fixture_acceptance() -> Result<()> {
    let report = run(
        Path::new("fixtures"),
        &read_json("simulation.json")?,
        &Config::load("config.json")?,
        &Watchlist::load("watchlist.json")?,
    )?;
    assert_eq!(report["historical"]["logs"], 977);
    assert_eq!(report["historical"]["order_hashes"], 28);
    assert_eq!(
        report["discovery"]["new_watch_only"]
            .as_array()
            .unwrap()
            .len(),
        3
    );
    assert_eq!(
        report["snapshot"]["predict_alerts"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        report["snapshot"]["predict_alerts"][0]["name"],
        "mkie333666"
    );
    assert_eq!(
        report["snapshot"]["predict_alerts"][0]["cash"],
        "47623.712377568573610286"
    );
    assert_eq!(
        report["snapshot"]["external_above"]
            .as_object()
            .unwrap()
            .len(),
        7
    );
    assert_eq!(report["simulation"]["buys"], 1);
    assert_eq!(report["simulation"]["sells"], 1);
    assert_eq!(report["simulation"]["chain_records"], 977);
    assert_eq!(report["simulation"]["intents_per_pass"], json!([2, 2, 2]));
    Ok(())
}
