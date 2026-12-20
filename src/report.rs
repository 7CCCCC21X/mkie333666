//! Read-only views of the ledger, shared by the command line and the web console.
use crate::{
    config::{Config, Watchlist},
    db, follow,
    monitor::Graph,
    orders::Portfolio,
    risk::{self, Risk},
    units::{ZERO, beijing_day, bjt, clean, now},
};
use anyhow::Result;
use rusqlite::Connection;
use serde_json::{Map, Value, json};
use std::collections::BTreeMap;

fn load_exit_gaps(c: &Connection) -> Result<BTreeMap<String, crate::engine::ExitGap>> {
    let mut out = BTreeMap::new();
    let mut q = c.prepare_cached(
        "SELECT substr(key,10),value FROM kv WHERE key>'exit_gap:' AND key<'exit_gap;'",
    )?;
    for row in q.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))? {
        let (market, raw) = row?;
        if let Ok(gap) = serde_json::from_str::<crate::engine::ExitGap>(&raw) {
            out.insert(market, gap);
        }
    }
    Ok(out)
}

fn hedges_json(p: &Portfolio, names: &BTreeMap<&str, String>) -> Vec<Value> {
    let map_leaders = |list: &[String]| -> Vec<Value> {
        list.iter()
            .map(|a| {
                json!({
                    "address": a,
                    "name": names.get(a.as_str()),
                })
            })
            .collect()
    };
    p.hedges()
        .into_iter()
        .map(|h| {
            json!({
                "market": h.market,
                "up_qty": h.up_qty,
                "up_cost": h.up_cost,
                "up_leaders": map_leaders(&h.up_leaders),
                "down_qty": h.down_qty,
                "down_cost": h.down_cost,
                "down_leaders": map_leaders(&h.down_leaders),
                "paired_qty": h.paired_qty,
                "total_cost": h.total_cost,
                "if_up_wins": crate::review::money(h.if_up_wins_wei),
                "if_down_wins": crate::review::money(h.if_down_wins_wei),
                "if_up_wins_wei": h.if_up_wins_wei.to_string(),
                "if_down_wins_wei": h.if_down_wins_wei.to_string(),
                "guaranteed_loss": h.guaranteed_loss,
            })
        })
        .collect()
}

pub fn status(c: &Connection, cfg: &Config, w: &Watchlist) -> Result<Value> {
    let t = now();
    let g = Graph::load(c, w)?;
    let live = db::flag(c, "live")?;
    let beat = db::get::<i64>(c, "heartbeat")?;
    let p = Portfolio::load(c, cfg, t)?;
    let exit_gaps = load_exit_gaps(c)?;
    let pending_markets: std::collections::BTreeSet<String> = {
        let mut q = c.prepare_cached(
            "SELECT DISTINCT market FROM intents WHERE status IN ('UNKNOWN','PENDING')",
        )?;
        q.query_map([], |r| r.get::<_, String>(0))?
            .collect::<rusqlite::Result<_>>()?
    };
    let mut active_meta = std::collections::BTreeSet::<String>::new();
    let mut has_any_meta = false;
    {
        let mut q = c.prepare_cached(
            "SELECT substr(key,13),value FROM kv WHERE key>'market_meta:' AND key<'market_meta;'",
        )?;
        for row in q.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))? {
            let (id, raw) = row?;
            has_any_meta = true;
            if let Ok(v) = serde_json::from_str::<Value>(&raw)
                && v["end"].as_i64().is_some_and(|end| end > t)
            {
                active_meta.insert(id);
            }
        }
    }
    let mut health = serde_json::Map::new();
    for (lo, hi) in [("health:", "health;"), ("why:", "why;")] {
        let mut q = c.prepare_cached("SELECT key,value FROM kv WHERE key>?1 AND key<?2")?;
        for row in q.query_map([lo, hi], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
        })? {
            let (key, v) = row?;
            health.insert(key, serde_json::from_str(&v)?);
        }
    }
    // Keep active frozen markets (still running, open position, or unresolved order) in `sources`;
    // distinguish locks with open exposure (`held_locks`) from active running locks (`active_locks`)
    // and fold already-ended historical locks into `ended_locks` without auto-unlocking anything.
    let mut held_locks = Vec::<String>::new();
    let mut active_locks = Vec::<String>::new();
    let mut ended_locks = 0usize;
    {
        let mut q =
            c.prepare_cached("SELECT key,value FROM kv WHERE key>'lock:' AND key<'lock;'")?;
        for row in q.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))? {
            let (key, raw) = row?;
            let val: Value = serde_json::from_str(&raw)?;
            if val != Value::Bool(true) {
                continue;
            }
            let id = key.strip_prefix("lock:").unwrap_or_default();
            let has_open = p
                .positions
                .iter()
                .any(|(k, x)| crate::orders::pos_market(k) == id && x.qty > ZERO);
            let has_pending = pending_markets.contains(id);
            let has_winner = db::get::<Value>(c, &format!("winner:{id}"))?.is_some();
            let still_matters = has_open
                || has_pending
                || active_meta.contains(id)
                || (!has_any_meta && !has_winner);
            if still_matters {
                if has_open || has_pending {
                    held_locks.push(id.to_owned());
                } else {
                    active_locks.push(id.to_owned());
                }
                health.insert(key, val);
            } else {
                ended_locks += 1;
            }
        }
    }
    // Outages that ended before they were alerted, counted for today only.
    let today = beijing_day(t);
    let mut q = c.prepare_cached("SELECT key,value FROM kv WHERE key>'brief:' AND key<'brief;'")?;
    for row in q.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))? {
        let (key, v) = row?;
        let brief: Value = serde_json::from_str(&v)?;
        if brief["day"].as_i64() == Some(today) {
            health.insert(key, brief["count"].clone());
        }
    }
    let cash_dirty = db::flag(c, "cash_dirty")?;
    let exec_cash_val = db::get::<Value>(c, "execution_cash")?;
    let available_cash = if live {
        if cash_dirty {
            p.cash
        } else {
            crate::orders::live_cash(c)?.unwrap_or(p.cash)
        }
    } else {
        p.cash
    };
    Ok(json!({
        "mode":if live{"live"}else{"paper"},"live":live,"version":crate::check::version(),
        "exchange_compiled":cfg!(feature="exchange"),
        "execution_cash":exec_cash_val,"available_cash":available_cash,"cash_dirty":cash_dirty,
        "funds_ready":db::flag(c,"funds_ready")?,
        "wallet_ready":db::flag(c,"wallet_ready")?,"feed":db::get::<String>(c,"feed")?,
        "running":db::running(c,t)?,
        "heartbeat":beat.filter(|t|*t>0).map(bjt),"head":db::get::<Value>(c,"head")?,
        "wallets":w.seeds().len(),"signals":follow::list(c,cfg,w)?.len(),"follow_auto":follow::auto(c)?,"accounts":g.accounts.len(),"candidates":g.candidates.len(),
        "paused":db::flag(c,"pause")?,"emergency":db::flag(c,"emergency")?,"reorg":db::flag(c,"reorg")?,
        "pending":db::pending(c,None)?,"portfolio":p,"exit_gaps":exit_gaps,
        "telegram":if db::get::<Vec<i64>>(c,"routes")?.is_some_and(|v|!v.is_empty()){"enabled"}else{"preview"},
        "delivery":db::notifications(c)?,"metrics":db::metrics(c,false)?,"sources":health,
        "held_locks":held_locks,"active_locks":active_locks,"ended_locks":ended_locks,
        "ws_degraded":db::get::<Value>(c,"ws_degraded")?,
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
/// The money limits are those in force, which the console can change. `risk` holds them as
/// the console sends them back, `configured` as the config or risk file set them.
fn limits(c: &Connection, cfg: &Config) -> Result<Value> {
    let risk = Risk::load(c, cfg)?;
    let streaks = risk::StreakState::load(c, now())?;
    Ok(json!({
        "cash":risk.capital,"fixed":risk.fixed,"ratio":risk.ratio,"max_order":risk.max_order,
        "max_market":risk.max_market,"max_markets":risk.max_markets,"loss":risk.loss,
        "copy_mode":risk.copy_mode.as_str(),
        "sizing_mode":risk.sizing_mode.as_str(),
        "max_balance_pct":risk.max_balance_pct,
        "max_chase_pct":risk.max_chase_pct,
        "dynamic_shrink":risk.dynamic_shrink,
        "min_fill_ratio":risk.effective_min_fill_ratio(),
        "limit_wait_ms":risk.limit_wait_ms,
        "max_adds":risk.max_adds,
        "requote_on_zero_fill":risk.requote_on_zero_fill,
        "instant_follow":risk.instant_follow,
        "trigger":risk.effective_trigger(cfg),"window_ms":risk.effective_window_ms(cfg),
        "confirmations":risk.effective_confirmations(cfg),
        "chase":cfg.chase,"max_price":risk.effective_max_price(cfg),"cutoff_ms":cfg.cutoff,
        "max_loss_streak":risk.max_loss_streak,
        "wallet_loss_streak":risk.wallet_loss_streak,
        "wallet_cooldown_mins":risk.wallet_cooldown_mins,
        "streaks":streaks,
        "risk":risk,"configured":risk::configured(c,cfg)?,"editable":risk::editable(c)?,
    }))
}

/// The console header and overview in one read. The position list is summarized here:
/// closed positions stay in the ledger forever and have their own view.
pub fn overview(c: &Connection, cfg: &Config, w: &Watchlist) -> Result<Value> {
    overview_with(c, cfg, w, None)
}

/// Like `overview`, reusing a precomputed `performance` summary when supplied by a cache.
pub fn overview_with(
    c: &Connection,
    cfg: &Config,
    w: &Watchlist,
    performance: Option<Value>,
) -> Result<Value> {
    let t = now();
    let g = Graph::load(c, w)?;
    let name_map = names(&g);
    let mut v = status(c, cfg, w)?;
    let p = Portfolio::load(c, cfg, t)?;
    let open = p.positions.iter().filter(|(_, x)| x.qty > ZERO);
    let basis = open.clone().try_fold(ZERO, |n, (_, x)| n.plus(x.basis))?;
    let open_markets = open
        .clone()
        .map(|(k, _)| crate::orders::pos_market(k))
        .collect::<std::collections::BTreeSet<_>>()
        .len();
    let hedges = hedges_json(&p, &name_map);
    let performance = match performance {
        Some(perf) => perf,
        None => crate::review::overview_summary(c, cfg, w, t)?,
    };
    let inline_closed = p.positions.values().filter(|x| x.qty == ZERO).count();
    let total_closed = crate::orders::closed_positions_count(c, inline_closed)?;
    let extra = json!({
        "now":t,
        "heartbeat_ms":db::get::<i64>(c,"heartbeat")?.filter(|t|*t>0),
        "executor":db::get::<String>(c,"executor")?,
        "portfolio":{"cash":p.cash,"loss":p.loss,"day":p.day,"open":open.count(),"open_markets":open_markets,"open_basis":basis,"closed":total_closed},
        "hedges":hedges,
        "limits":limits(c, cfg)?,
        "performance":performance,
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
    let exit_gaps = load_exit_gaps(c)?;
    let hedges = hedges_json(&p, &names);
    let inline_closed = p.positions.values().filter(|x| x.qty == ZERO).count();
    let total_closed = crate::orders::closed_positions_count(c, inline_closed)?;
    let skip: std::collections::HashSet<String> = p.positions.keys().cloned().collect();
    let mut held: Vec<(String, crate::orders::Position)> = p
        .positions
        .iter()
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    if inline_closed < CLOSED {
        held.extend(crate::orders::recent_archived_closed(
            c,
            &skip,
            CLOSED - inline_closed,
        )?);
    }
    // Market IDs are numbers that grow with time. Open positions first, then newest market first.
    held.sort_by(|(a, x), (b, y)| {
        let (ma, mb) = (crate::orders::pos_market(a), crate::orders::pos_market(b));
        (x.qty == ZERO)
            .cmp(&(y.qty == ZERO))
            .then_with(|| (mb.len(), mb).cmp(&(ma.len(), ma)))
            .then_with(|| a.cmp(b))
    });
    let open_count = held.iter().filter(|(_, x)| x.qty > ZERO).count();
    let closed_shown = CLOSED.min(total_closed);
    let mut rows = vec![];
    for (key, x) in held.into_iter().take(open_count + closed_shown) {
        let market = crate::orders::pos_market(&key);
        rows.push(json!({
            "market":market,"position_key":key,"leader":x.leader,"name":names.get(x.leader.as_str()),"dir":x.dir,
            "qty":x.qty,"basis":x.basis,"spent":x.spent,"opens":x.opens,"adds":x.adds,"sold":x.sold,"open":x.qty>ZERO,
            "winner":db::get::<Value>(c,&format!("winner:{market}"))?,
            "locked":db::flag(c,&format!("lock:{market}"))?,
            "exit_gap":exit_gaps.get(key.as_str()).or_else(|| (key == market).then(|| exit_gaps.get(market)).flatten()),
        }));
    }
    let mut q = c.prepare("SELECT data FROM intents ORDER BY rowid DESC LIMIT 100")?;
    let mut orders = vec![];
    for data in q.query_map([], |r| r.get::<_, String>(0))? {
        let raw = data?;
        let mut order: Value = serde_json::from_str(&raw)?;
        if let Ok(intent) = serde_json::from_str::<crate::orders::Intent>(&raw) {
            order["terminal_reason_cn"] = json!(crate::orders::terminal_reason_cn(
                intent.terminal_reason.as_deref(),
                intent.status,
                intent.side == crate::protocol::Side::Buy
            ));
        }
        if let Some(leader) = order["leader"].as_str() {
            order["name"] = json!(names.get(leader));
        }
        orders.push(order);
    }
    Ok(json!({
        "cash":p.cash,"loss":p.loss,"day":p.day,"positions":rows,"exit_gaps":exit_gaps,"hedges":hedges,
        "closed_total":total_closed,"closed_shown":closed_shown,"orders":orders,
    }))
}

/// The newest fill decisions, with the account name for known wallets and linked order terminal status.
pub fn decisions(c: &Connection, w: &Watchlist, limit: usize) -> Result<Value> {
    let g = Graph::load(c, w)?;
    let names = names(&g);
    let mut q = c.prepare(
        "SELECT d.id,d.market,d.wallet,d.side,d.outcome,d.source_ms,d.observed_ms,d.decided_ms,
                d.history,d.reason,d.decision_us,d.submit_us,d.fill_us,d.intent,n.detail,i.status,i.data
         FROM decisions d
         LEFT JOIN decision_notes n ON n.id=d.id
         LEFT JOIN intents i ON i.hash=d.intent
         ORDER BY d.rowid DESC LIMIT ?",
    )?;
    let mut rows = q.query([limit as i64])?;
    let mut list = vec![];
    while let Some(r) = rows.next()? {
        let wallet: String = r.get(2)?;
        let intent_status: Option<String> = r.get(15)?;
        let intent_data: Option<String> = r.get(16)?;
        let parsed = intent_data
            .as_deref()
            .and_then(|s| serde_json::from_str::<crate::orders::Intent>(s).ok());
        let term_cn = parsed.as_ref().map(|i| {
            crate::orders::terminal_reason_cn(
                i.terminal_reason.as_deref(),
                i.status,
                i.side == crate::protocol::Side::Buy,
            )
        });
        list.push(json!({
            "id":r.get::<_,String>(0)?,"market":r.get::<_,String>(1)?,"name":names.get(wallet.as_str()),
            "wallet":wallet,"side":r.get::<_,String>(3)?,"dir":r.get::<_,String>(4)?,
            "source_ms":r.get::<_,i64>(5)?,"observed_ms":r.get::<_,i64>(6)?,"decided_ms":r.get::<_,i64>(7)?,
            "history":r.get::<_,bool>(8)?,"reason":r.get::<_,String>(9)?,"decision_us":r.get::<_,i64>(10)?,
            "submit_us":r.get::<_,Option<i64>>(11)?,"fill_us":r.get::<_,Option<i64>>(12)?,
            "intent":r.get::<_,Option<String>>(13)?,"detail":r.get::<_,Option<String>>(14)?,
            "intent_status":intent_status,
            "terminal_reason":parsed.as_ref().and_then(|i| i.terminal_reason.as_deref()),
            "terminal_reason_cn":term_cn,
            "filled_qty":parsed.as_ref().map(|i| i.filled.qty),
            "filled_cash":parsed.as_ref().map(|i| i.filled.cash),
            "requested":parsed.as_ref().map(|i| i.requested),
            "is_add":parsed.as_ref().is_some_and(|i| i.is_add),
            "requote_attempt":parsed.as_ref().map_or(0, |i| i.requote_attempt),
            "submit_book":parsed.as_ref().and_then(|i| i.submit_book.as_ref()),
            "exec_timing":parsed.as_ref().and_then(|i| i.exec_timing.as_ref()),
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
            "text":crate::units::normalize_legacy_predict_links(&display(&r.get::<_,String>(3)?)),
            "delivery":{},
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

/// Watched accounts and whether the bot follows each, candidates waiting for review and
/// external balances above the threshold.
pub fn watch(c: &Connection, cfg: &Config, w: &Watchlist) -> Result<Value> {
    // The ledger says whose list this is, as in `status` and the follow-list check.
    let t = now();
    let live = db::flag(c, "live")?;
    let g = Graph::load(c, w)?;
    let followed = follow::list(c, cfg, w)?;
    let muted = follow::muted(c)?;
    let predict_statuses = follow::predict_statuses(c)?;
    let bets = follow::last_bets_at(c, t)?;
    let activity_statuses = follow::activity_statuses(c)?;
    let mon = crate::tier::evaluate_all(c, cfg, w, t)?;
    let historical_trimmed = follow::historical_trimmed_audit(c)?;
    let risk = Risk::load(c, cfg)?;
    let rules = risk::wallet_rules(c)?;
    let rules_rev = risk::wallet_rules_hash(&rules)?;
    let streaks = risk::StreakState::load(c, t)?;
    let pf = Portfolio::load(c, cfg, t)?;
    let (_, _, pending_by_wallet) = crate::orders::pending_buy_exposure_all(c)?;
    let mut open_risk_by_wallet: BTreeMap<&str, crate::units::Amount> = BTreeMap::new();
    for pos in pf.positions.values().filter(|p| p.qty > ZERO) {
        let e = open_risk_by_wallet
            .entry(pos.leader.as_str())
            .or_insert(ZERO);
        *e = e.plus(pos.worst_round_loss())?;
    }
    let perf_map = crate::review::wallet_perf_map(c, t)?;
    let mut muted_count = 0usize;
    let mut missing_predict_count = 0usize;
    let accounts = g
        .accounts
        .iter()
        .map(|(a, x)| {
            let bet = bets.get(a);
            let act_status = activity_statuses.get(a);
            let last = bet.and_then(follow::LastBet::latest_detail);
            let act_state = follow::activity_state(bet, act_status);
            let wmon = mon.wallets.get(a);
            let tier_val = wmon.map_or(crate::tier::Tier::Normal, |m| m.tier);
            let is_muted = muted.contains(a);
            let predict_exists = if last.is_some() {
                Some(true)
            } else {
                predict_statuses.get(a).copied()
            };
            if is_muted {
                muted_count += 1;
            } else if predict_exists == Some(false) {
                missing_predict_count += 1;
            }
            let rule = rules.get(a);
            let cooldown_until = streaks.wallet_cooldown.get(a).copied().filter(|&u| u > t);
            let daily_loss = streaks.wallet_daily_loss.get(a).copied().unwrap_or(ZERO);
            let open_risk = open_risk_by_wallet
                .get(a.as_str())
                .copied()
                .unwrap_or(ZERO)
                .plus(pending_by_wallet.get(a).copied().unwrap_or(ZERO))
                .unwrap_or(ZERO);
            let remaining_loss = rule
                .and_then(|r| r.daily_loss)
                .map(|cap| cap.saturating_sub(daily_loss.plus(open_risk).unwrap_or(cap)));
            let eff_max_order = rule
                .and_then(|r| r.max_order)
                .map_or(risk.max_order, |v| v.min(risk.max_order));
            let eff_max_market = rule
                .and_then(|r| r.max_market)
                .map_or(risk.max_market, |v| v.min(risk.max_market));
            let eff_ratio = rule.and_then(|r| r.ratio).filter(|&v| v > ZERO);
            let eff_fixed = rule.and_then(|r| r.fixed).map(|f| f.min(eff_max_order));
            let eff_chase = rule.and_then(|r| r.chase).unwrap_or(cfg.chase);
            let eff_max_price = rule
                .and_then(|r| r.max_price)
                .unwrap_or_else(|| risk.effective_max_price(cfg));
            let eff_streak = rule
                .and_then(|r| r.loss_streak)
                .unwrap_or(risk.wallet_loss_streak);
            let eff_cooldown = rule.and_then(|r| r.cooldown_mins).unwrap_or(
                if risk.wallet_cooldown_mins > 0 {
                    risk.wallet_cooldown_mins
                } else {
                    30
                },
            );
            let eff_follow_sell = rule.and_then(|r| r.follow_sell).unwrap_or(true);
            let eff_allow_reversal = rule
                .and_then(|r| r.allow_reversal)
                .unwrap_or(cfg.reversals > 0);
            let eff_max_adds = rule.and_then(|r| r.max_adds).unwrap_or(risk.max_adds);
            let mut row = json!({
                "address":a,"name":clean(&x.name),"group":clean(&x.group),"follow":followed.contains(a),
                "muted":is_muted,"predict_exists":predict_exists,
                "cash":g.balances.get(a),"hops":g.paths.get(a).map(Vec::len),
                "last_bet_ms":last.map(|(ms, _, _)| ms),
                "last_bet_tracked":last.and_then(|(_, _, tracked)| tracked),
                "last_bet_source":last.map(|(_, src, _)| src),
                "activity_state":act_state,
                "activity_status":act_status,
                "my_perf":perf_map.get(a).map(crate::review::WalletPerf::json),
                "rule":rule,
                "rule_text":rule.map(risk::WalletRule::describe),
                "cooldown_until":cooldown_until,
                "wallet_losses":streaks.wallet_losses.get(a).copied().unwrap_or(0),
                "wallet_daily_loss":streaks.wallet_daily_loss.get(a),
                "wallet_open_risk":open_risk,
                "wallet_remaining_loss":remaining_loss,
                "effective_rule":{
                    "fixed":eff_fixed,
                    "ratio":eff_ratio,
                    "ratio_mode":eff_ratio.is_some() || (eff_fixed.is_none() && risk.ratio > ZERO),
                    "global_fixed":risk.fixed.min(eff_max_order),
                    "max_order":eff_max_order,
                    "max_market":eff_max_market,
                    "chase":eff_chase,
                    "max_price":eff_max_price,
                    "daily_loss":rule.and_then(|r| r.daily_loss),
                    "loss_streak":eff_streak,
                    "cooldown_mins":eff_cooldown,
                    "follow_sell":eff_follow_sell,
                    "allow_reversal":eff_allow_reversal,
                    "max_adds":eff_max_adds,
                },
            });
            row["tier"] = json!(tier_val.code());
            row["tier_label"] = json!(tier_val.label());
            row["tier_icon"] = json!(tier_val.icon());
            row["tier_reason"] = json!(wmon.map(|m| m.reason.as_str()).unwrap_or(""));
            row["balance_checked_ms"] =
                json!(wmon.map(|m| m.state.balance_checked_ms).filter(|&v| v > 0));
            row["balance_block"] = json!(wmon.map(|m| m.state.balance_block).filter(|&v| v > 0));
            row["next_poll_ms"] = json!(wmon.map(|m| m.state.next_poll_ms).filter(|&v| v > 0));
            row["last_wake_ms"] = json!(wmon.and_then(|m| m.state.last_wake_ms));
            row["last_wake_day"] = json!(wmon.map(|m| m.state.last_wake_day).unwrap_or(0));
            row["wake_reason"] = json!(wmon.and_then(|m| m.state.wake_reason.as_deref()));
            row["has_open_position"] = json!(wmon.is_some_and(|m| m.has_our_position));
            row["has_target_position"] = json!(wmon.is_some_and(|m| m.has_target_position));
            row["has_pending_order"] = json!(wmon.is_some_and(|m| m.has_pending_order));
            row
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
        "live":live,"follow_count":followed.len(),"follow_limit":follow::MOST,
        "muted_count":muted_count,"missing_predict_count":missing_predict_count,
        "follow_editable":follow::editable(c)?,"follow_auto":follow::auto(c)?,"follow_revision":follow::revision(c, cfg, w)?,"wallet_rules_revision":rules_rev,"most_items":follow::MOST_ITEMS,"name_chars":follow::NAME,
        "monitor_summary":mon.summary,"tier_config":mon.config,"historical_trimmed":historical_trimmed,
        "today_bjt":beijing_day(t),
        "accounts":accounts,"candidates":candidates,"external_above":external,
        "public":g.public.len(),"contracts":g.contracts.len(),"paths":g.paths.len(),
        "threshold":cfg.threshold,"head":db::get::<Value>(c,"head")?,
        "marks":db::get::<Value>(c,"balance_report")?,
    }))
}

/// Nearest-rank percentiles, the rule the ledger metrics use. Null without samples.
pub fn spread(mut v: Vec<f64>) -> Value {
    if v.is_empty() {
        return Value::Null;
    }
    v.sort_by(f64::total_cmp);
    let round = |x: f64| (x * 100.0).round() / 100.0;
    let at = |p: usize| round(v[(p * v.len()).div_ceil(100) - 1]);
    json!({"n":v.len(),"p50":at(50),"p90":at(90),"p95":at(95),"p99":at(99),"max":round(v[v.len() - 1])})
}

/// Saved latency tests, newest first, and how long recent realtime signals spent in
/// each stage, from the block time to our order.
pub fn latency(c: &Connection, w: &Watchlist, runs: usize, recent: usize) -> Result<Value> {
    let mut q = c.prepare("SELECT id,report FROM latency_runs ORDER BY id DESC LIMIT ?")?;
    let mut rows = q.query([runs as i64])?;
    let mut saved = vec![];
    while let Some(r) = rows.next()? {
        let mut report: Value = serde_json::from_str(r.get_ref(1)?.as_str()?)?;
        report["id"] = json!(r.get::<_, i64>(0)?);
        saved.push(report);
    }
    let live = db::flag(c, "live")?;
    let g = Graph::load(c, w)?;
    let names = names(&g);
    let mut q = c.prepare(
        "SELECT d.id,d.market,d.wallet,d.side,d.outcome,d.reason,d.observed_ms,d.decided_ms,d.decision_us,
           d.submit_us,d.intent,t.block_ms,t.header_ms,t.flush_ms
         FROM decisions d JOIN timings t ON t.id=d.id WHERE d.history=0 ORDER BY d.rowid DESC LIMIT 1000",
    )?;
    let mut rows = q.query([])?;
    let mut list = vec![];
    let keys = [
        "push", "header", "wait", "queue", "decision", "order", "total",
    ];
    let mut all: BTreeMap<&str, Vec<f64>> = keys.iter().map(|k| (*k, vec![])).collect();
    let mut placed = vec![];
    while let Some(r) = rows.next()? {
        let (observed, decided, decision_us): (i64, i64, i64) = (r.get(6)?, r.get(7)?, r.get(8)?);
        let (submit_us, intent): (Option<i64>, Option<String>) = (r.get(9)?, r.get(10)?);
        let (block, header, flushed): (i64, i64, i64) = (r.get(11)?, r.get(12)?, r.get(13)?);
        let decision = decision_us as f64 / 1000.0;
        let done = decided as f64 + decision;
        // Paper: the reservation in the same commit. Live: from the decision until the
        // venue answered, through the commits before the request leaves.
        let order = match (&intent, submit_us) {
            (Some(_), Some(us)) if !live => Some(us as f64 / 1000.0),
            (Some(hash), Some(us)) => db::get::<i64>(c, &format!("transmit:{hash}"))?
                .map(|sent| sent as f64 + us as f64 / 1000.0 - done),
            _ => None,
        };
        let stages = [
            ("push", Some((observed - block) as f64)),
            ("header", Some((header - observed) as f64)),
            ("wait", Some((flushed - header) as f64)),
            ("queue", Some((decided - flushed) as f64)),
            ("decision", Some(decision)),
            ("order", order),
            ("total", Some(done + order.unwrap_or(0.0) - block as f64)),
        ];
        for (k, v) in stages {
            if let Some(v) = v {
                all.get_mut(k).expect("known stage").push(v);
            }
        }
        if order.is_some() {
            placed.push(done + order.unwrap_or(0.0) - block as f64);
        }
        if list.len() < recent {
            let wallet: String = r.get(2)?;
            let mut row = json!({
                "id":r.get::<_,String>(0)?,"market":r.get::<_,String>(1)?,"name":names.get(wallet.as_str()),
                "wallet":wallet,"side":r.get::<_,String>(3)?,"dir":r.get::<_,String>(4)?,
                "reason":r.get::<_,String>(5)?,"block_ms":block,"observed_ms":observed,"ordered":intent.is_some(),
            });
            for (k, v) in stages {
                row[k] = json!(v.map(|v| (v * 100.0).round() / 100.0));
            }
            list.push(row);
        }
    }
    let mut stages = Map::new();
    for (k, v) in all {
        stages.insert(k.to_owned(), spread(v));
    }
    Ok(json!({
        "runs":saved,"live":live,
        "signals":{"stages":stages,"orders":spread(placed),"recent":list},
    }))
}
