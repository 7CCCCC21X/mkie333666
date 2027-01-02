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
    let mut pending_counts: BTreeMap<String, usize> = BTreeMap::new();
    {
        let mut q = c.prepare_cached(
            "SELECT market, count(*) FROM intents WHERE status IN ('UNKNOWN','PENDING') GROUP BY market",
        )?;
        for row in q.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?)))? {
            let (m, n) = row?;
            pending_counts.insert(m, n.max(0) as usize);
        }
    }
    let active_meta = db::markets_ending_after(c, t)?;
    let has_any_meta = db::any_market(c)?;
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
    // Also build the 4-bucket `locked_markets` view for Console / Check / Telegram.
    let mut held_locks = Vec::<String>::new();
    let mut active_locks = Vec::<String>::new();
    let mut ended_locks = 0usize;
    let mut bucket_active = Vec::<Value>::new();
    let mut bucket_held = Vec::<Value>::new();
    let mut bucket_pending = Vec::<Value>::new();
    let mut bucket_ended = Vec::<(i64, String, Value)>::new();
    {
        let mut lock_alerts = std::collections::HashMap::<String, (String, i64)>::new();
        {
            let mut aq = c.prepare_cached(
                "SELECT id, created_ms FROM alerts WHERE kind='市场已冻结' ORDER BY rowid ASC",
            )?;
            for row in aq.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?)))? {
                let (aid, ms) = row?;
                if let Some(rest) = aid.strip_prefix("lock:")
                    && let Some((mid, _)) = rest.split_once(':')
                {
                    lock_alerts.insert(mid.to_owned(), (aid, ms));
                }
            }
        }
        let mut q =
            c.prepare_cached("SELECT key,value FROM kv WHERE key>'lock:' AND key<'lock;'")?;
        for row in q.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))? {
            let (key, raw) = row?;
            let val: Value = serde_json::from_str(&raw)?;
            if val != Value::Bool(true) {
                continue;
            }
            let id = key.strip_prefix("lock:").unwrap_or_default();
            let open_qty = p
                .positions
                .iter()
                .filter(|(k, x)| crate::orders::pos_market(k) == id && x.qty > ZERO)
                .try_fold(ZERO, |acc, (_, x)| acc.plus(x.qty))?;
            let has_open = open_qty > ZERO;
            let pending_count = pending_counts.get(id).copied().unwrap_or(0);
            let has_pending = pending_count > 0;
            let has_winner = db::get::<Value>(c, &format!("winner:{id}"))?.is_some();
            let is_active = active_meta.contains(id) || (!has_any_meta && !has_winner);
            let still_matters = has_open || has_pending || is_active;
            let prefix = format!("lock:{id}:");
            let alert = lock_alerts.get(id);
            let reason = alert
                .and_then(|(aid, _)| aid.strip_prefix(&prefix))
                .filter(|w| !w.is_empty())
                .unwrap_or("原因未记录")
                .to_owned();
            let locked_ms = alert.map(|(_, ms)| *ms);
            let (category, advice) = if has_pending {
                ("pending_orders", "存在未决订单，等待核对终态后再评估解锁")
            } else if has_open {
                (
                    "held_positions",
                    "存在未结清持仓，核对链上份额与账本后手动处理",
                )
            } else if is_active {
                (
                    "active_blocking",
                    "当前交易市场已冻结并拦截新单，核对异常后可人工解锁",
                )
            } else {
                (
                    "ended_historical",
                    "已结束历史市场，不影响当前与新市场跟单，保留审计记录",
                )
            };
            let detail = json!({
                "market": id,
                "category": category,
                "reason": reason,
                "locked_ms": locked_ms,
                "open_qty": open_qty,
                "pending_count": pending_count,
                "advice": advice,
            });
            if has_pending {
                bucket_pending.push(detail);
            } else if has_open {
                bucket_held.push(detail);
            } else if is_active {
                bucket_active.push(detail);
            } else {
                bucket_ended.push((locked_ms.unwrap_or(0), id.to_owned(), detail));
            }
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
    bucket_ended.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| b.1.cmp(&a.1)));
    let ended_shown: Vec<Value> = bucket_ended
        .into_iter()
        .take(50)
        .map(|(_, _, v)| v)
        .collect();
    let locked_markets = json!({
        "counts": {
            "active_blocking": bucket_active.len(),
            "held_positions": bucket_held.len(),
            "pending_orders": bucket_pending.len(),
            "ended_historical": ended_locks,
            "total": bucket_active.len() + bucket_held.len() + bucket_pending.len() + ended_locks,
        },
        "active_blocking": bucket_active,
        "held_positions": bucket_held,
        "pending_orders": bucket_pending,
        "ended_historical": ended_shown,
    });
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
    let confirmed_cash = if live {
        if cash_dirty {
            p.cash
        } else {
            crate::orders::live_cash(c)?.unwrap_or(p.cash)
        }
    } else {
        p.cash
    };
    let (pending_buy_principal, max_fee_hold) = crate::orders::pending_buy_breakdown(c)?;
    let pending_buy_hold = pending_buy_principal.plus(max_fee_hold)?;
    let available_cash = confirmed_cash.saturating_sub(pending_buy_hold);
    let shadow_requotes = crate::engine::load_shadow_requotes(c)?;
    let total_loss = total_loss(c, &Risk::load(c, cfg)?)?;
    let mut v = json!({
        "mode":if live{"live"}else{"paper"},"live":live,"version":crate::check::version(),
        "exchange_compiled":cfg!(feature="exchange"),
        "execution_cash":exec_cash_val,"confirmed_cash":confirmed_cash,
        "pending_buy_principal":pending_buy_principal,"max_fee_hold":max_fee_hold,"pending_buy_hold":pending_buy_hold,
        "available_cash":available_cash,"cash_dirty":cash_dirty,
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
        "locked_markets":locked_markets,
        "shadow_requotes":shadow_requotes,
        "ws_degraded":db::get::<Value>(c,"ws_degraded")?,
        "reconcile_only":db::flag(c,"reconcile_only")?,
        "exec_lease":db::active_exec_lease(c, t)?,
    });
    if let Value::Object(map) = &mut v {
        let copied = g.poly.values().filter(|x| x.follow).count();
        map.insert("poly_followed".into(), json!(copied));
        map.insert("poly_watched".into(), json!(g.poly.len() - copied));
        if let Some(total) = total_loss {
            map.insert("total_loss".into(), total);
        }
    }
    Ok(v)
}

/// The total loss limit and what it has counted, `None` while it is off.
fn total_loss(c: &Connection, risk: &Risk) -> Result<Option<Value>> {
    let Some(t) = risk::TotalLoss::load(c, risk)? else {
        return Ok(None);
    };
    Ok(Some(json!({
        "limit":risk.total_loss,"lost":t.lost(),"left":t.room(risk, ZERO)?,
        "net":crate::review::money(t.net_wei),"since":bjt(t.since),"stopped":t.stopped,
    })))
}

/// Computes unified capital & risk-ratio breakdown shared by Web Overview, `/balance`, and `/check`.
fn parse_signed_wei(s: &str) -> Option<i128> {
    let s = s.trim();
    let (neg, rest) = if let Some(r) = s.strip_prefix('-') {
        (true, r)
    } else if let Some(r) = s.strip_prefix('+') {
        (false, r)
    } else {
        (false, s)
    };
    let amt: crate::units::Amount = rest.parse().ok()?;
    let v = i128::try_from(amt.0).ok()?;
    Some(if neg { -v } else { v })
}

/// Unrealized PnL is computed strictly from latest archived best bids; when any open position lacks
/// a bid quote, `unrealized_pnl` is `null` (never fabricated).
pub fn capital_breakdown(
    c: &Connection,
    cfg: &Config,
    t: i64,
    performance: Option<&Value>,
) -> Result<Value> {
    capital_breakdown_for(c, cfg, None, t, performance)
}

/// Watchlist-aware capital breakdown reconciling partial-sell realized PnL (BUG 14), per-wallet
/// rule order ceilings & risk warnings (BUG 15), full daily risk utilization including open basis
/// and pending buy holds (BUG 16), and unexplained cash/share anomalies (BUG 01 / BUG 13).
pub fn capital_breakdown_for(
    c: &Connection,
    cfg: &Config,
    w: Option<&Watchlist>,
    t: i64,
    performance: Option<&Value>,
) -> Result<Value> {
    use rusqlite::OptionalExtension;
    let live = db::flag(c, "live")?;
    let risk = Risk::load(c, cfg)?;
    let p = Portfolio::load(c, cfg, t)?;
    let cash_dirty = db::flag(c, "cash_dirty")?;
    let confirmed_cash = if live {
        if cash_dirty {
            p.cash
        } else {
            crate::orders::live_cash(c)?.unwrap_or(p.cash)
        }
    } else {
        p.cash
    };
    let (pending_buy_principal, max_fee_hold) = crate::orders::pending_buy_breakdown(c)?;
    let pending_buy_hold = pending_buy_principal.plus(max_fee_hold)?;
    let available_cash = confirmed_cash.saturating_sub(pending_buy_hold);
    let open: Vec<_> = p
        .positions
        .iter()
        .filter(|(_, x)| x.qty >= crate::protocol::MIN_SHARES)
        .collect();
    let open_basis = open.iter().try_fold(ZERO, |n, (_, x)| n.plus(x.basis))?;
    // BUG 14: Include already-realized PnL from partial sells on open legs.
    let today_day = crate::units::beijing_day(t);
    let partial_realized_total_wei = open.iter().fold(0i128, |acc, (_, x)| {
        acc.saturating_add(x.partial_realized_wei())
    });
    let mut partial_realized_today_wei = 0i128;
    for (k, x) in &open {
        partial_realized_today_wei = partial_realized_today_wei.saturating_add(
            crate::orders::partial_realized_for_day_wei(c, k, x, today_day)?,
        );
    }
    let unredeemed = if live {
        crate::orders::live_unredeemed(c, confirmed_cash)?
    } else {
        ZERO
    };
    let unexplained_cash_wei = if live {
        crate::orders::unexplained_cash_delta(c, confirmed_cash)?
    } else {
        0
    };
    let unattributed_shares_count: i64 = c.query_row(
        "SELECT count(*) FROM kv WHERE key>'unattributed_shares:' AND key<'unattributed_shares;'",
        [],
        |r| r.get(0),
    )?;

    // Mark-to-market unrealized PnL using latest archived best bid per open position.
    let mut mark_wei: i128 = 0;
    let mut basis_wei: i128 = 0;
    let mut missing_quote = false;
    let mut oldest_age_ms: Option<i64> = None;
    let mut book_q = c.prepare_cached(
        "SELECT snapshot, observed_ms FROM books WHERE market=? ORDER BY time_ms DESC LIMIT 1",
    )?;
    for (k, x) in &open {
        let market = crate::orders::pos_market(k);
        let row: Option<(String, i64)> = book_q
            .query_row([market], |r| Ok((r.get(0)?, r.get(1)?)))
            .optional()?;
        let Some((snap, obs_ms)) = row else {
            missing_quote = true;
            continue;
        };
        let Some(book) = crate::protocol::Book::from_snapshot_json(&snap) else {
            missing_quote = true;
            continue;
        };
        let Ok(levels) = book.levels(x.dir, crate::protocol::Side::Sell) else {
            missing_quote = true;
            continue;
        };
        let Some((best_bid, _)) = levels.first().copied() else {
            missing_quote = true;
            continue;
        };
        let age = t.saturating_sub(obs_ms).max(0);
        oldest_age_ms = Some(oldest_age_ms.map_or(age, |old| old.max(age)));
        let mv = x.qty.cost(best_bid)?;
        mark_wei = mark_wei.saturating_add(i128::try_from(mv.0).unwrap_or(i128::MAX));
        basis_wei = basis_wei.saturating_add(i128::try_from(x.basis.0).unwrap_or(i128::MAX));
    }
    let (unrealized_pnl, unrealized_note) = if open.is_empty() {
        (Some("0".to_owned()), None)
    } else if missing_quote {
        (None, Some("部分持仓缺少最新买盘报价，暂不估算浮动盈亏"))
    } else {
        (
            Some(crate::review::money(mark_wei.saturating_sub(basis_wei))),
            None,
        )
    };
    let unrealized_stale = oldest_age_ms.is_some_and(|age| age > 60_000);

    // BUG 16: Daily risk utilization equals realized loss + open position cost + pending buy hold,
    // so `daily_risk_used + daily_loss_room == daily_loss_cap` whenever not over the cap.
    let daily_risk_used = p.loss.plus(open_basis)?.plus(pending_buy_hold)?;
    let loss_room = risk.loss.saturating_sub(daily_risk_used);
    // An order has to fit the daily and the total loss limit.
    let held = open_basis.plus(pending_buy_hold)?;
    let total = risk::TotalLoss::load(c, &risk)?;
    let total_room = total.as_ref().map(|t| t.room(&risk, held)).transpose()?;
    let order_room = total_room.map_or(loss_room, |room| room.min(loss_room));

    // BUG 15: Compute both global default ceiling and the effective max across active followed
    // wallets' per-wallet rules (including Balance sizing mode, per-wallet fixed/ratio/max_order).
    let rules = crate::risk::wallet_rules(c)?;
    let global_ref = risk.max_order_for_wallet(None, available_cash);
    let global_next_cap = global_ref.min(available_cash).min(order_room);
    let (max_wallet_ref, next_cap) = if let Some(watchlist) = w {
        let followed = crate::follow::copied(c, cfg, watchlist)?;
        if followed.is_empty() {
            (global_ref, global_next_cap)
        } else {
            let mut best_ref = ZERO;
            let mut best_cap = ZERO;
            for addr in &followed {
                let rule = rules.get(addr);
                let mut w_ref = risk.max_order_for_wallet(rule, available_cash);
                if let Some(wm) = rule.and_then(|r| r.max_market) {
                    w_ref = w_ref.min(wm);
                }
                best_ref = best_ref.max(w_ref);
                best_cap = best_cap.max(w_ref.min(available_cash).min(order_room));
            }
            (best_ref, best_cap)
        }
    } else {
        let mut best_ref = global_ref;
        let mut best_cap = global_next_cap;
        for rule in rules.values() {
            let mut w_ref = risk.max_order_for_wallet(Some(rule), available_cash);
            if let Some(wm) = rule.max_market {
                w_ref = w_ref.min(wm);
            }
            best_ref = best_ref.max(w_ref);
            best_cap = best_cap.max(w_ref.min(available_cash).min(order_room));
        }
        (best_ref, best_cap)
    };

    let daily_loss_to_cash_ratio = if available_cash > ZERO {
        Some(((risk.loss.0 as f64 / available_cash.0 as f64) * 100.0).round() / 100.0)
    } else {
        None
    };
    let mut risk_warnings = Vec::<String>::new();
    if available_cash > ZERO && risk.loss > available_cash {
        let ratio_str = daily_loss_to_cash_ratio
            .map(|r| format!("{r:.1} 倍"))
            .unwrap_or_default();
        risk_warnings.push(format!(
            "日亏损上限 {} U 超过真实可用余额 {} U（{ratio_str}），建议调低以起到日止损保护",
            crate::units::short(risk.loss),
            crate::units::short(available_cash),
        ));
    }
    if let Some(t) = &total
        && available_cash > ZERO
    {
        let money = confirmed_cash.plus(open_basis)?.plus(unredeemed)?;
        risk_warnings.extend(t.too_high(&risk, money));
    }
    let single_order_ref = max_wallet_ref;
    if available_cash > ZERO
        && single_order_ref > ZERO
        && single_order_ref.0.saturating_mul(5) > available_cash.0
    {
        let pct = (single_order_ref.0 as f64 / available_cash.0 as f64 * 100.0).round() as u64;
        let survive = (available_cash.0 / single_order_ref.0) as u64;
        risk_warnings.push(format!(
            "单笔上限 {} U 占可用余额 {} U 的 {pct}%（高风险，全亏最多连续承受 {survive} 单）",
            crate::units::short(single_order_ref),
            crate::units::short(available_cash),
        ));
    }
    let add_partial = |base: Option<&str>, partial: i128| -> Option<String> {
        match base {
            Some(s) if partial == 0 => Some(s.to_owned()),
            Some(s) => Some(
                parse_signed_wei(s)
                    .map(|v| crate::review::money(v.saturating_add(partial)))
                    .unwrap_or_else(|| s.to_owned()),
            ),
            None if partial != 0 => Some(crate::review::money(partial)),
            None => None,
        }
    };
    let realized_pnl_today = add_partial(
        performance.and_then(|v| v["today"]["pnl"].as_str()),
        partial_realized_today_wei,
    );
    let realized_pnl_total = add_partial(
        performance.and_then(|v| v["overall"]["pnl"].as_str()),
        partial_realized_total_wei,
    );

    Ok(json!({
        "confirmed_cash": confirmed_cash,
        "pending_buy_principal": pending_buy_principal,
        "max_fee_hold": max_fee_hold,
        "pending_buy_hold": pending_buy_hold,
        "available_cash": available_cash,
        "cash_dirty": cash_dirty,
        "open_position_cost": open_basis,
        "unredeemed_payout": unredeemed,
        "unexplained_cash_delta": crate::review::money(unexplained_cash_wei),
        "unattributed_shares_count": unattributed_shares_count,
        "partial_realized_pnl": crate::review::money(partial_realized_total_wei),
        "realized_pnl_today": realized_pnl_today,
        "realized_pnl_total": realized_pnl_total,
        "unrealized_pnl": unrealized_pnl,
        "unrealized_note": unrealized_note,
        "unrealized_stale": unrealized_stale,
        "unrealized_book_age_ms": oldest_age_ms,
        "next_executable_buy": next_cap,
        "global_next_executable_buy": global_next_cap,
        "daily_loss_realized": p.loss,
        "daily_risk_used": daily_risk_used,
        "daily_loss_used": daily_risk_used,
        "daily_loss_cap": risk.loss,
        "daily_loss_room": loss_room,
        "total_loss_room": total_room,
        "daily_loss_to_cash_ratio": daily_loss_to_cash_ratio,
        "risk_warnings": risk_warnings,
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
    let mut out: BTreeMap<&str, String> = g
        .deleted_names
        .iter()
        .filter(|(_, name)| !name.trim().is_empty())
        .map(|(a, name)| (a.as_str(), clean(name)))
        .collect();
    for (a, account) in &g.accounts {
        out.insert(a.as_str(), clean(&account.name));
    }
    for (id, name) in &g.poly_labels {
        out.insert(id.as_str(), name.clone());
    }
    out
}
/// The money limits are those in force, which the console can change. `risk` holds them as
/// the console sends them back, `configured` as the config or risk file set them.
fn limits(c: &Connection, cfg: &Config) -> Result<Value> {
    let risk = Risk::load(c, cfg)?;
    let streaks = risk::StreakState::load(c, now())?;
    let mut obj = json!({
        "cash":risk.capital,"fixed":risk.fixed,"ratio":risk.ratio,"max_order":risk.max_order,
        "max_market":risk.max_market,"max_markets":risk.max_markets,"loss":risk.loss,
        "copy_mode":risk.copy_mode.as_str(),
        "sizing_mode":risk.sizing_mode.as_str(),
        "max_balance_pct":risk.max_balance_pct,
        "max_chase_pct":risk.max_chase_pct,
        "exact_tick_recovery":risk.exact_tick_recovery,
        "dynamic_shrink":risk.dynamic_shrink,
        "min_fill_ratio":risk.effective_min_fill_ratio(),
        "limit_wait_ms":risk.limit_wait_ms,
        "max_adds":risk.max_adds,
        "add_min_interval_ms":risk.add_min_interval_ms,
        "add_max_order":risk.add_max_order,
        "add_no_raise_avg_cost":risk.add_no_raise_avg_cost,
        "add_cutoff_ms":risk.add_cutoff_ms,
        "allow_pre_round":risk.allow_pre_round,
        "pre_round_secs":risk.pre_round_secs,
        "pre_round_max_order":risk.pre_round_max_order,
        "pre_round_allow_add":risk.pre_round_allow_add,
        "requote_on_zero_fill":risk.requote_on_zero_fill,
        "instant_follow":risk.instant_follow,
        "trigger":risk.effective_trigger(cfg),"window_ms":risk.effective_window_ms(cfg),
        "confirmations":risk.effective_confirmations(cfg),
        "chase":risk.fixed_chase(cfg),
        "max_price":risk.effective_max_price(cfg),"cutoff_ms":cfg.cutoff,
        "max_loss_streak":risk.max_loss_streak,
        "wallet_loss_streak":risk.wallet_loss_streak,
        "wallet_cooldown_mins":risk.wallet_cooldown_mins,
        "streaks":streaks,
        "risk":risk,"configured":risk::configured(c,cfg)?,"editable":risk::editable(c)?,
    });
    if let Value::Object(map) = &mut obj {
        map.insert("catchup_enabled".into(), json!(risk.catchup_enabled));
        map.insert(
            "catchup_max_age_ms".into(),
            json!(crate::net_pos::effective_catchup_age_ms(&risk)),
        );
        map.insert("catchup_max_order".into(), json!(risk.catchup_max_order));
        map.insert("net_continuous_add".into(), json!(risk.net_continuous_add));
        let adds = match risk.add_limit(None) {
            risk::AddLimit::Disabled => "off",
            risk::AddLimit::Max(_) => "limited",
            risk::AddLimit::Unlimited => "unlimited",
        };
        map.insert("adds".into(), json!(adds));
        let note = risk.unlimited_note(&risk::wallet_rules(c)?);
        map.insert("adds_note".into(), json!(note));
        map.insert(
            "small_fill_accumulate".into(),
            json!(risk.small_fill_accumulate),
        );
        map.insert(
            "allow_manual_takeover".into(),
            json!(risk.allow_manual_takeover),
        );
        map.insert(
            "net_deviation_alert_bps".into(),
            json!(risk.net_deviation_alert_bps),
        );
        map.insert(
            "catchup_use_current_limit".into(),
            json!(risk.catchup_use_current_limit),
        );
        map.insert(
            "auto_sync_in_flight".into(),
            json!(risk.auto_sync_in_flight),
        );
        map.insert("follow_maker_buys".into(), json!(risk.follow_maker_buys));
        map.insert("ioc_buys".into(), json!(risk.ioc_buys));
        map.insert("final_sooner".into(), json!(risk.final_sooner));
        map.insert("ahead_watch".into(), json!(risk.ahead_watch));
        map.insert("ahead_buys".into(), json!(risk.ahead_buys));
        map.insert("ahead_nodes".into(), json!(crate::ahead::nodes(c)?.len()));
        map.insert("total_loss".into(), json!(total_loss(c, &risk)?));
    }
    Ok(obj)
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
    overview_with_cached(c, cfg, w, performance, None)
}

pub fn overview_with_cached(
    c: &Connection,
    cfg: &Config,
    w: &Watchlist,
    performance: Option<Value>,
    cached_db_health: Option<Value>,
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
    let cap_breakdown = capital_breakdown_for(c, cfg, Some(w), t, Some(&performance))?;
    let db_health = match cached_db_health {
        Some(h) => h,
        None => db::health_stats(c, t)?,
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
        "capital_breakdown":cap_breakdown,
        "db_health":db_health,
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
            order["ioc"] = json!(intent.ioc);
            order["part_by_design"] = json!(intent.part_by_design);
            order["submitted_to_venue"] = json!(crate::orders::intent_submitted_to_venue(&intent));
            order["unsettled"] = json!(crate::orders::unsettled(c, &intent)?);
        }
        if let Some(leader) = order["leader"].as_str() {
            order["name"] = json!(names.get(leader));
        }
        orders.push(order);
    }
    let t_now = now();
    let names_owned: BTreeMap<String, String> = names
        .iter()
        .map(|(k, v)| ((*k).to_owned(), v.clone()))
        .collect();
    let net_tracking = crate::net_pos::report_tracking(c, cfg, &names_owned, t_now)?;
    Ok(json!({
        "cash":p.cash,"loss":p.loss,"day":p.day,"positions":rows,"exit_gaps":exit_gaps,"hedges":hedges,
        "closed_total":total_closed,"closed_shown":closed_shown,"orders":orders,
        "net_tracking":net_tracking,
    }))
}

/// The newest fill decisions, with the account name for known wallets, linked order terminal status,
/// raw venue error details, and granular `DecisionDiag` diagnostics.
pub fn decisions(c: &Connection, w: &Watchlist, limit: usize) -> Result<Value> {
    let (rows, _, _, _) = decisions_page(c, w, limit, None)?;
    Ok(rows)
}

/// Paginated decisions query supporting cursor (`before_rowid`) for viewing history beyond 200 rows.
/// Returns `(rows_json_array, total_count, has_more, next_before_rowid)`.
pub fn decisions_page(
    c: &Connection,
    w: &Watchlist,
    limit: usize,
    before_rowid: Option<i64>,
) -> Result<(Value, i64, bool, Option<i64>)> {
    use rusqlite::OptionalExtension;
    let limit = limit.clamp(1, 500);
    let fetch = (limit + 1) as i64;
    let total: i64 = c.query_row("SELECT count(*) FROM decisions", [], |r| r.get(0))?;
    let live = db::flag(c, "live")?;
    let g = Graph::load(c, w)?;
    let names = names(&g);
    let mut diag_q = c.prepare_cached("SELECT value FROM kv WHERE key=?1")?;
    let mut q_all = c.prepare(
        "SELECT d.rowid,d.id,d.market,d.wallet,d.side,d.outcome,d.source_ms,d.observed_ms,d.decided_ms,
                d.history,d.reason,d.decision_us,d.submit_us,d.fill_us,d.intent,n.detail,i.status,i.data
         FROM decisions d
         LEFT JOIN decision_notes n ON n.id=d.id
         LEFT JOIN intents i ON i.hash=d.intent
         ORDER BY d.rowid DESC LIMIT ?",
    )?;
    let mut q_before = c.prepare(
        "SELECT d.rowid,d.id,d.market,d.wallet,d.side,d.outcome,d.source_ms,d.observed_ms,d.decided_ms,
                d.history,d.reason,d.decision_us,d.submit_us,d.fill_us,d.intent,n.detail,i.status,i.data
         FROM decisions d
         LEFT JOIN decision_notes n ON n.id=d.id
         LEFT JOIN intents i ON i.hash=d.intent
         WHERE d.rowid < ?1
         ORDER BY d.rowid DESC LIMIT ?2",
    )?;
    let mut rows = match before_rowid {
        Some(before) => q_before.query(rusqlite::params![before, fetch])?,
        None => q_all.query([fetch])?,
    };
    let mut list = vec![];
    let mut has_more = false;
    let mut last_rowid: Option<i64> = None;
    while let Some(r) = rows.next()? {
        if list.len() == limit {
            has_more = true;
            break;
        }
        let rowid: i64 = r.get(0)?;
        last_rowid = Some(rowid);
        let id: String = r.get(1)?;
        let wallet: String = r.get(3)?;
        let intent_hash: Option<String> = r.get(14)?;
        let intent_status: Option<String> = r.get(16)?;
        let intent_data: Option<String> = r.get(17)?;
        let parsed = intent_data
            .as_deref()
            .and_then(|s| serde_json::from_str::<crate::orders::Intent>(s).ok());
        let diag_raw: Option<String> = diag_q
            .query_row([format!("diag:{id}")], |dr| dr.get(0))
            .optional()?;
        let diag = diag_raw
            .as_deref()
            .and_then(|s| serde_json::from_str::<crate::engine::DecisionDiag>(s).ok());
        let transmit_recorded = match intent_hash.as_deref() {
            Some(h) => diag_q
                .query_row([format!("transmit:{h}")], |dr| dr.get::<_, String>(0))
                .optional()?
                .is_some(),
            None => false,
        };
        let submitted_to_venue = parsed.as_ref().is_some_and(|i| {
            if !crate::orders::intent_submitted_to_venue(i) {
                return false;
            }
            if live
                && matches!(
                    i.status,
                    crate::orders::Status::Failed | crate::orders::Status::Cancelled
                )
                && i.filled.qty == ZERO
                && i.raw_venue_status.is_none()
                && i.exec_timing
                    .as_ref()
                    .is_none_or(|et| et.submit_ms.is_none() && et.venue_terminal_ms.is_none())
                && !transmit_recorded
            {
                return false;
            }
            true
        });
        let term_cn = parsed.as_ref().map(|i| {
            crate::orders::terminal_reason_cn(
                i.terminal_reason.as_deref(),
                i.status,
                i.side == crate::protocol::Side::Buy,
            )
        });
        let unsettled = match &parsed {
            Some(i) => crate::orders::unsettled(c, i)?,
            None => None,
        };
        let mut row = json!({
            "rowid":rowid,"id":id,"market":r.get::<_,String>(2)?,"name":names.get(wallet.as_str()),
            "wallet":wallet,"side":r.get::<_,String>(4)?,"dir":r.get::<_,String>(5)?,
            "source_ms":r.get::<_,i64>(6)?,"observed_ms":r.get::<_,i64>(7)?,"decided_ms":r.get::<_,i64>(8)?,
            "history":r.get::<_,bool>(9)?,"reason":r.get::<_,String>(10)?,"decision_us":r.get::<_,i64>(11)?,
            "submit_us":r.get::<_,Option<i64>>(12)?,"fill_us":r.get::<_,Option<i64>>(13)?,
            "intent":intent_hash,"detail":r.get::<_,Option<String>>(15)?,
            "submitted_to_venue":submitted_to_venue,
            "intent_status":intent_status,
            "terminal_reason":parsed.as_ref().and_then(|i| i.terminal_reason.as_deref()),
            "terminal_reason_cn":term_cn,
            "raw_venue_status":parsed.as_ref().and_then(|i| i.raw_venue_status.as_deref()),
            "error_code":parsed.as_ref().and_then(|i| i.error_code.as_deref()),
            "error_message":parsed.as_ref().and_then(|i| i.error_message.as_deref()),
            "cancel_source":parsed.as_ref().and_then(|i| i.cancel_source.as_deref()),
            "unsettled":unsettled,
        });
        if let Some(obj) = row.as_object_mut() {
            let extra = json!({
                "filled_qty":parsed.as_ref().map(|i| i.filled.qty),
                "filled_cash":parsed.as_ref().map(|i| i.filled.cash),
                "filled_fee":parsed.as_ref().map(|i| i.filled.fee_asset),
                "requested":parsed.as_ref().map(|i| i.requested),
                "sizing":parsed.as_ref().and_then(|i| i.sizing.as_deref()),
                "global_ratio":parsed.as_ref().and_then(|i| i.global_ratio),
                "wallet_ratio":parsed.as_ref().and_then(|i| i.wallet_ratio),
                "effective_ratio":parsed.as_ref().and_then(|i| i.effective_ratio),
                "ratio_source":parsed.as_ref().and_then(|i| i.ratio_source.as_deref()),
                "risk_version_used":parsed.as_ref().map(|i| i.risk_version_used).filter(|&v| v > 0),
                "net_target_before":parsed.as_ref().and_then(|i| i.net_target_before),
                "net_target_after":parsed.as_ref().and_then(|i| i.net_target_after),
                "net_our_before":parsed.as_ref().and_then(|i| i.net_our_before),
                "net_desired_qty":parsed.as_ref().and_then(|i| i.net_desired_qty),
                "net_planned_delta":parsed.as_ref().and_then(|i| i.net_planned_delta),
                "net_catchup_shares":parsed.as_ref().map(|i| i.net_catchup_shares).filter(|&v| v > ZERO),
                "net_limit_reason":parsed.as_ref().and_then(|i| i.net_limit_reason.as_deref()),
                "is_add":parsed.as_ref().is_some_and(|i| i.is_add),
                "ioc":parsed.as_ref().is_some_and(|i| i.ioc),
                "part_by_design":parsed.as_ref().is_some_and(|i| i.part_by_design),
                "requote_attempt":parsed.as_ref().map_or(0, |i| i.requote_attempt),
                "submit_book":parsed.as_ref().and_then(|i| i.submit_book.as_ref()),
                "exec_timing":parsed.as_ref().and_then(|i| i.exec_timing.as_ref()),
                "cause_code":diag.as_ref().map(|d| d.cause_code.as_str()),
                "cause_cn":diag.as_ref().map(|d| d.cause_cn.as_str()),
                "diag":diag,
            });
            if let Value::Object(map) = extra {
                obj.extend(map);
            }
        }
        list.push(row);
    }
    let next_before = if has_more { last_rowid } else { None };
    Ok((json!(list), total, has_more, next_before))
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
    let deleted_map = follow::deleted(c)?;
    let predict_statuses = follow::predict_statuses(c)?;
    let bets = follow::last_bets_at(c, t)?;
    let activity_statuses = follow::activity_statuses(c)?;
    let mon = crate::tier::evaluate_all(c, cfg, w, t)?;
    let historical_trimmed = follow::historical_trimmed_audit(c)?;
    let risk = Risk::load(c, cfg)?;
    let global_risk_rev = risk::global_risk_hash(&risk)?;
    let rules = risk::wallet_rules(c)?;
    let rules_rev = risk::wallet_rules_hash(&rules)?;
    let streaks = risk::StreakState::load(c, t)?;
    let pf = Portfolio::load(c, cfg, t)?;
    let today_day = beijing_day(t);
    let (_, _, pending_by_wallet) = crate::orders::pending_buy_exposure_all(c)?;
    let mut open_pos_leaders = std::collections::BTreeSet::new();
    let mut open_risk_by_wallet: BTreeMap<&str, crate::units::Amount> = BTreeMap::new();
    let mut open_cost_by_wallet: BTreeMap<&str, crate::units::Amount> = BTreeMap::new();
    for (pk, pos) in pf.positions.iter().filter(|(_, p)| p.qty > ZERO) {
        open_pos_leaders.insert(pos.leader.as_str());
        let e = open_risk_by_wallet
            .entry(pos.leader.as_str())
            .or_insert(ZERO);
        *e = e.plus(crate::orders::wallet_open_risk_for_day(
            c, pk, pos, today_day,
        )?)?;
        let cb = open_cost_by_wallet
            .entry(pos.leader.as_str())
            .or_insert(ZERO);
        *cb = cb.plus(pos.basis)?;
    }
    // Aggregate live active target vs our shares per wallet using the same `evaluate_live`
    // calculation as Positions (`net_tracking`) and Telegram `/tracking` (`B05`, `C02`, `C04`).
    // Rows in `waiting_new_round` are excluded from actual-ratio / deviation totals so pre-existing
    // uncopied positions never distort live sync ratios.
    let mut net_track_totals: BTreeMap<
        String,
        (
            crate::units::Amount,
            crate::units::Amount,
            usize,
            Option<i64>,
            bool,
        ),
    > = BTreeMap::new();
    for st in crate::net_pos::list_active(c)? {
        if db::get::<crate::protocol::Direction>(c, &format!("winner:{}", st.market))?.is_some() {
            continue;
        }
        let live_row = st.evaluate_live(c, &risk, &rules, &pf, t)?;
        let entry = net_track_totals
            .entry(st.wallet.clone())
            .or_insert((ZERO, ZERO, 0, None, false));
        entry.2 += 1;
        if !st.waiting_new_round {
            if live_row.eff_target_qty > ZERO {
                entry.0 = entry.0.plus(live_row.eff_target_qty)?;
                entry.1 = entry.1.plus(live_row.our_qty)?;
            }
            if entry
                .3
                .is_none_or(|prev| live_row.deviation_bps.unsigned_abs() > prev.unsigned_abs())
            {
                entry.3 = Some(live_row.deviation_bps);
            }
            if live_row.price_improved_overbuy {
                entry.4 = true;
            }
        }
    }
    let mut open_intent_leaders = std::collections::BTreeSet::new();
    {
        let mut q =
            c.prepare_cached("SELECT data FROM intents WHERE status IN ('UNKNOWN','PENDING')")?;
        for row in q.query_map([], |r| r.get::<_, String>(0))? {
            if let Ok(intent) = serde_json::from_str::<crate::orders::Intent>(&row?) {
                open_intent_leaders.insert(intent.leader);
            }
        }
    }
    let pending_exit_leaders: std::collections::BTreeSet<String> =
        crate::engine::load_pending_exits(c)?
            .into_iter()
            .map(|e| e.fill.wallet)
            .collect();
    let perf_map = crate::review::wallet_perf_map(c, t)?;
    let mut muted_count = 0usize;
    let mut missing_predict_count = 0usize;
    // An account on Polymarket has the settings and the results of one here. They come last.
    let everybody = g
        .accounts
        .iter()
        .map(|(a, x)| (a.clone(), &x.name, x.group.as_str(), followed.contains(a)))
        .chain(g.poly.iter().map(|(a, x)| {
            let id = crate::poly::id(a);
            let name = g.poly_labels.get(&id).unwrap_or(&x.name);
            (id, name, "poly", x.follow)
        }))
        .collect::<Vec<_>>();
    let mut accounts = everybody
        .iter()
        .map(|(a, name, group, copied)| {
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
            let ratio_info = risk.effective_ratio_info(rule);
            let cooldown_until = streaks.wallet_cooldown.get(a).copied().filter(|&u| u > t);
            let daily_loss = streaks.wallet_daily_loss.get(a).copied().unwrap_or(ZERO);
            let open_risk = open_risk_by_wallet
                .get(a.as_str())
                .copied()
                .unwrap_or(ZERO)
                .plus(pending_by_wallet.get(a).copied().unwrap_or(ZERO))
                .unwrap_or(ZERO);
            let open_cost = open_cost_by_wallet.get(a.as_str()).copied().unwrap_or(ZERO);
            let remaining_loss = rule
                .and_then(|r| r.daily_loss)
                .map(|cap| cap.saturating_sub(daily_loss.plus(open_risk).unwrap_or(cap)));
            let eff_max_order = rule
                .and_then(|r| r.max_order)
                .map_or(risk.max_order, |v| v.min(risk.max_order));
            let eff_max_market = rule
                .and_then(|r| r.max_market)
                .map_or(risk.max_market, |v| v.min(risk.max_market));
            let eff_max_balance_pct = risk.effective_max_balance_pct_for(rule);
            let eff_max_chase_pct = risk.effective_max_chase_pct_for(rule);
            let eff_add_max_order = risk.effective_add_max_order_for(rule);
            let eff_add_min_interval_ms = risk.effective_add_min_interval_ms_for(rule);
            let eff_ratio = rule.and_then(|r| r.ratio).filter(|&v| v > ZERO);
            let eff_fixed = rule.and_then(|r| r.fixed).map(|f| f.min(eff_max_order));
            let eff_chase = risk.fixed_chase_for(cfg, rule);
            let eff_max_price = risk.effective_max_price_for(cfg, rule);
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
            let eff_max_adds = risk.effective_max_adds_for(rule);
            let add_limit_text = match risk.add_limit(rule) {
                risk::AddLimit::Disabled => "禁加仓".to_owned(),
                risk::AddLimit::Max(n) => format!("最多加仓 {n} 次"),
                risk::AddLimit::Unlimited => "连续加仓（不限次，受单场/单笔/余额上限约束）".to_owned(),
            };
            let (actual_ratio_pct, net_dev_bps, net_tracking_count, has_overbuy) =
                match net_track_totals.get(a.as_str()) {
                    Some(&(t_sum, h_sum, cnt, worst_dev, overbuy)) => (
                        crate::net_pos::format_actual_ratio_pct(h_sum, t_sum),
                        worst_dev,
                        cnt,
                        overbuy,
                    ),
                    None => (None, None, 0, false),
                };
            let delete_block_reason: Option<&'static str> = if open_pos_leaders.contains(a.as_str())
            {
                Some("当前有未平仓策略持仓，请等待平仓或结算后再删除")
            } else if open_intent_leaders.contains(a) {
                Some("当前有未完成订单，请等订单确认完结后再删除")
            } else if pending_exit_leaders.contains(a) {
                Some("当前有排队待执行的退出单，请等退出完成后再删除")
            } else {
                None
            };
            let perf = perf_map.get(a);
            let mut eff_rule = json!({
                "fixed":eff_fixed,
                "ratio":eff_ratio,
                "effective_ratio":ratio_info.effective_ratio,
                "ratio_source":ratio_info.ratio_source,
                "ratio_source_cn":ratio_info.ratio_source_cn,
                "sizing_mode":ratio_info.sizing_mode.as_str(),
                "sizing_mode_cn":ratio_info.sizing_mode.cn(),
                "ratio_mode":ratio_info.effective_ratio.is_some(),
                "global_fixed":risk.fixed.min(eff_max_order),
                "max_order":eff_max_order,
                "max_balance_pct":(eff_max_balance_pct > ZERO).then_some(eff_max_balance_pct),
                "max_market":eff_max_market,
                "max_open_cost":rule.and_then(|r| r.max_open_cost),
            });
            if let Some(eo) = eff_rule.as_object_mut() {
                let extra = json!({
                    "chase":eff_chase,
                    "max_chase_pct":(eff_max_chase_pct > ZERO).then_some(eff_max_chase_pct),
                    "max_price":eff_max_price,
                    "daily_loss":rule.and_then(|r| r.daily_loss),
                    "loss_streak":eff_streak,
                    "cooldown_mins":eff_cooldown,
                    "follow_sell":eff_follow_sell,
                    "allow_reversal":eff_allow_reversal,
                    "max_adds":eff_max_adds,
                    "add_limit_text":add_limit_text,
                    "add_max_order":(eff_add_max_order > ZERO).then_some(eff_add_max_order),
                    "add_min_interval_ms":(eff_add_min_interval_ms > 0).then_some(eff_add_min_interval_ms),
                    "catchup_enabled":crate::net_pos::effective_catchup(&risk, rule),
                    "small_fill_accumulate":crate::net_pos::effective_small_accum(&risk, rule),
                    "buy_quiet_ms":(!crate::poly::is(a))
                        .then(|| cfg.buy_quiet_for(rule.and_then(|r| r.buy_quiet_ms))),
                });
                if let Value::Object(map) = extra {
                    eo.extend(map);
                }
            }
            let perf_json = perf.map(crate::review::WalletPerf::json);
            let today_pnl = perf
                .filter(|p| p.today.settled > 0)
                .and_then(|_| perf_json.as_ref().and_then(|j| j.get("today_pnl").cloned()));
            let mut row = json!({
                "address":a,"name":clean(name),"group":clean(group),"follow":copied,
                "muted":is_muted,"predict_exists":predict_exists,
                "can_delete":delete_block_reason.is_none(),
                "delete_block_reason":delete_block_reason,
                "cash":g.balances.get(a),"hops":g.paths.get(a).map(Vec::len),
                "last_bet_ms":last.map(|(ms, _, _)| ms),
                "last_bet_tracked":last.and_then(|(_, _, tracked)| tracked),
                "last_bet_source":last.map(|(_, src, _)| src),
                "activity_state":act_state,
                "activity_status":act_status,
                "my_perf":perf_json,
                "today_pnl":today_pnl,
            });
            if let Some(ro) = row.as_object_mut() {
                let extra = json!({
                    "open_cost":open_cost,
                    "actual_ratio_pct":actual_ratio_pct,
                    "net_deviation_bps":net_dev_bps,
                    "net_deviation_pct":net_dev_bps.map(crate::net_pos::format_signed_bps),
                    "net_tracking_count":net_tracking_count,
                    "price_improved_overbuy":has_overbuy,
                    "ratio_info":ratio_info.json(),
                    "rule":rule,
                    "rule_text":rule.map(risk::WalletRule::describe),
                    "cooldown_until":cooldown_until,
                    "wallet_losses":streaks.wallet_losses.get(a).copied().unwrap_or(0),
                    "wallet_daily_loss":streaks.wallet_daily_loss.get(a),
                    "wallet_open_risk":open_risk,
                    "wallet_remaining_loss":remaining_loss,
                    "effective_rule":eff_rule,
                });
                if let Value::Object(map) = extra {
                    ro.extend(map);
                }
            }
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
            // The monitor above knows nothing of the accounts on Polymarket.
            row["has_open_position"] = json!(open_pos_leaders.contains(a.as_str()));
            row["has_target_position"] = json!(wmon.is_some_and(|m| m.has_target_position));
            row["has_pending_order"] = json!(open_intent_leaders.contains(a));
            row
        })
        .collect::<Vec<_>>();
    let mut poly = accounts.split_off(g.accounts.len());
    for (row, (a, x)) in poly.iter_mut().zip(&g.poly) {
        row["added_ms"] = json!(x.added_ms);
        row["cash"] = json!(crate::poly::cash(c, a)?);
    }
    let mut deleted_accounts: Vec<Value> = deleted_map
        .iter()
        .map(|(a, meta)| {
            json!({
                "address": a,
                "name": clean(&meta.name),
                "group": clean(&meta.group),
                "deleted_ms": meta.deleted_ms,
            })
        })
        .collect();
    deleted_accounts.sort_by(|a, b| {
        b["deleted_ms"]
            .as_i64()
            .unwrap_or(0)
            .cmp(&a["deleted_ms"].as_i64().unwrap_or(0))
            .then_with(|| {
                a["address"]
                    .as_str()
                    .unwrap_or("")
                    .cmp(b["address"].as_str().unwrap_or(""))
            })
    });
    let mut candidates = g.candidates.iter().collect::<Vec<_>>();
    candidates.sort_by_key(|(_, x)| x.next_ms);
    let candidates = candidates
        .into_iter()
        .map(|(a, x)| {
            let last = x.path.last();
            // A hop of gas is an amount of BNB, every other one of USDT.
            let gas = |t: &crate::protocol::Transfer| t.token == crate::monitor::BNB;
            json!({
                "address":a,"reason":display(&x.reason),"attempts":x.attempts,"next_ms":x.next_ms,
                "hops":x.path.len(),"amount":last.map(|t|t.amount),"time_ms":last.map(|t|t.time),
                "from":last.map(|t|&t.from),"bnb":last.is_some_and(gas),
                "by_gas":x.path.iter().any(gas),
            })
        })
        .collect::<Vec<_>>();
    let funders = g
        .funders
        .iter()
        .map(|(a, f)| {
            let state = if g.public.contains(a) {
                "public"
            } else if g.contracts.contains(a) {
                "contract"
            } else {
                "ok"
            };
            json!({"address":a,"name":clean(&f.name),"added_ms":f.added_ms,"state":state})
        })
        .collect::<Vec<_>>();
    let mut external = Map::new();
    for (a, v) in g.external_above(cfg) {
        external.insert(a, json!(v));
    }
    Ok(json!({
        "live":live,"follow_count":followed.len(),"follow_limit":follow::MOST,
        "muted_count":muted_count,"missing_predict_count":missing_predict_count,
        "deleted_count":deleted_accounts.len(),"deleted_accounts":deleted_accounts,
        "follow_editable":follow::editable(c)?,"follow_auto":follow::auto(c)?,"follow_revision":follow::revision(c, cfg, w)?,"wallet_rules_revision":rules_rev,"global_risk_revision":global_risk_rev,"most_items":follow::MOST_ITEMS,"name_chars":follow::NAME,
        "global_risk":{
            "ratio":risk.ratio,
            "ratio_pct":(risk.ratio > ZERO).then(|| crate::risk::format_pct(risk.ratio)),
            "fixed":risk.fixed,
            "sizing_mode":risk.sizing_mode.as_str(),
            "sizing_mode_cn":risk.sizing_mode.cn(),
            "copy_mode":risk.copy_mode.as_str(),
            "copy_mode_cn":risk.copy_mode.cn(),
            "max_order":risk.max_order,
            "max_market":risk.max_market,
            "loss":risk.loss,
        },
        "monitor_summary":mon.summary,"tier_config":mon.config,"historical_trimmed":historical_trimmed,
        "today_bjt":today_day,
        "accounts":accounts,"candidates":candidates,"external_above":external,
        "funders":funders,"funders_revision":crate::monitor::funders_revision(&g.funders)?,
        "funders_limit":crate::monitor::MOST_FUNDERS,"builtin_funders":w.funding_and_relay.len(),
        "poly":poly,"poly_limit":crate::poly::MOST,"poly_rounds":crate::poly::rounds(cfg),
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

/// Where a signal came from.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Site {
    /// The fills that the chain showed.
    Chain,
    /// Bets on Polymarket.
    Poly,
    /// Buys that a node pushed before a block held them: see `Engine::ingest_ahead`.
    Ahead,
}
/// Of how many of the newest orders it is counted where they landed and how long they took.
pub(crate) const ORDERS: usize = 300;

/// Saved latency tests, newest first, and how long recent realtime signals spent in
/// each stage, from the block time to our order. Those from Polymarket come by another chain
/// and other nodes, and those that a node pushed early have no block yet, and so both have
/// figures of their own. Also how long our own orders took once they were made, and how many
/// blocks after the fill that they followed they landed.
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
    let signals = |site| signals(c, &names, live, site, recent);
    Ok(json!({
        "runs":saved,"live":live,
        "signals":signals(Site::Chain)?,"poly":signals(Site::Poly)?,"ahead":signals(Site::Ahead)?,
        "execution":execution(c, live)?,
        "landing":crate::landing::landings(c, 0, i64::MAX, ORDERS)?.json(),
    }))
}
/// How long the newest live orders took: from the decision to the marker that is written
/// before an order is sent, to sign it, and until its request started, and from there to the
/// venue's answer, to its word on what became of the order, and to the record of the chain.
/// Only an order whose request started is timed. One that an older version sent is not
/// either: that noted the marker alone, which an order has that never left. All of them are
/// counted by what became of them.
fn execution(c: &Connection, live: bool) -> Result<Value> {
    use crate::orders::{Fate, Intent};
    let mut all: BTreeMap<&str, Vec<f64>> = BTreeMap::new();
    let mut fates: BTreeMap<Fate, usize> = BTreeMap::new();
    let (mut timed, mut accepted, mut unanswered) = (0usize, 0usize, 0usize);
    if live {
        let mut q = c.prepare_cached("SELECT data FROM intents ORDER BY rowid DESC LIMIT ?")?;
        let mut rows = q.query([ORDERS as i64])?;
        while let Some(r) = rows.next()? {
            let Ok(order) = serde_json::from_str::<Intent>(r.get_ref(0)?.as_str()?) else {
                continue;
            };
            *fates.entry(Fate::of(&order)).or_default() += 1;
            let Some((times, at)) = order.exec_timing.and_then(|t| t.sending.map(|at| (t, at)))
            else {
                continue;
            };
            let Some(sent) = at.sent_ms else {
                continue;
            };
            timed += 1;
            accepted += usize::from(at.accepted);
            unanswered += usize::from(at.answered_ms.is_none());
            let from = |from: Option<i64>, to: Option<i64>| from.zip(to).map(|(a, b)| b - a);
            for (stage, ms) in [
                ("prepare", from(times.reserved_ms, at.marked_ms)),
                ("sign", from(at.signing_ms, at.signed_ms)),
                ("leave", from(times.reserved_ms, Some(sent))),
                ("submit", from(Some(sent), at.answered_ms)),
                ("venue", times.venue_terminal_ms),
                ("confirm", times.confirm_ms),
            ] {
                all.entry(stage).or_default().extend(ms.map(|ms| ms as f64));
            }
        }
    }
    let mut out: Map<String, Value> = all
        .into_iter()
        .map(|(stage, v)| (stage.to_owned(), spread(v)))
        .collect();
    if !fates.is_empty() {
        let list = |sent: bool| -> Value {
            let of = fates.iter().filter(|(fate, _)| fate.sent() == sent);
            of.map(|(fate, n)| json!({"fate": fate, "name": fate.cn(), "n": n}))
                .collect()
        };
        let count = |sent: bool| -> usize {
            let of = fates.iter().filter(|(fate, _)| fate.sent() == sent);
            of.map(|(_, n)| n).sum()
        };
        let orders = json!({
            "n": count(true) + count(false), "sent": count(true), "unsent": count(false),
            "timed": timed, "accepted": accepted, "unanswered": unanswered,
            "outcomes": list(true), "reasons": list(false),
        });
        out.insert("orders".into(), orders);
    }
    Ok(Value::Object(out))
}
/// How long the newest realtime signals of one site spent in each stage.
fn signals(
    c: &Connection,
    names: &BTreeMap<&str, String>,
    live: bool,
    site: Site,
    recent: usize,
) -> Result<Value> {
    // There can be few bets from Polymarket among many fills, and fewer orders that were made
    // early, so those are looked up by id.
    let of = match site {
        Site::Chain => {
            "decisions d JOIN timings t ON t.id=d.id WHERE NOT (d.id>'poly:' AND d.id<'poly;')
             AND NOT (d.id>'ahead:' AND d.id<'ahead;')"
        }
        Site::Poly => "timings t JOIN decisions d ON d.id=t.id WHERE t.id>'poly:' AND t.id<'poly;'",
        Site::Ahead => {
            "timings t JOIN decisions d ON d.id=t.id WHERE t.id>'ahead:' AND t.id<'ahead;'"
        }
    };
    let early = site == Site::Ahead;
    // What is known of the sending of an order is kept with the order.
    let step = |name: &str| {
        format!(
            "(SELECT json_extract(i.data,'$.exec_timing.sending{name}') FROM intents i WHERE i.hash=d.intent)"
        )
    };
    let mut q = c.prepare_cached(&format!(
        "SELECT d.id,d.market,d.wallet,d.side,d.outcome,d.reason,d.observed_ms,d.decided_ms,d.decision_us,
           d.submit_us,d.intent,t.block_ms,t.header_ms,t.flush_ms,{} IS NOT NULL,{},{}
         FROM {of} AND d.history=0 ORDER BY d.rowid DESC LIMIT 1000",
        step(""),
        step(".sent_ms"),
        step(".answered_ms"),
    ))?;
    let mut rows = q.query([])?;
    let mut list = vec![];
    let keys = [
        "push", "header", "wait", "queue", "decision", "order", "total", "lead",
    ];
    let mut all: BTreeMap<&str, Vec<f64>> = keys.iter().map(|k| (*k, vec![])).collect();
    let mut placed = vec![];
    while let Some(r) = rows.next()? {
        let (observed, decided, decision_us): (i64, i64, i64) = (r.get(6)?, r.get(7)?, r.get(8)?);
        let (submit_us, intent): (Option<i64>, Option<String>) = (r.get(9)?, r.get(10)?);
        let (block, header, flushed): (i64, i64, i64) = (r.get(11)?, r.get(12)?, r.get(13)?);
        let decision = decision_us as f64 / 1000.0;
        let done = decided as f64 + decision;
        let (timed, sent, answered): (bool, Option<i64>, Option<i64>) =
            (r.get(14)?, r.get(15)?, r.get(16)?);
        // Paper: the reservation in the same commit. Live: from the decision until the
        // venue answered, through the commits before the request leaves. An older version
        // noted only the marker that it wrote before, and how long it took from there, the
        // wait for the disk left out. An order that never left has no answer, and no time.
        let order = match (&intent, submit_us) {
            (Some(_), Some(us)) if !live => Some(us as f64 / 1000.0),
            (Some(_), _) if timed => answered.map(|at| at as f64 - done),
            (Some(hash), Some(us)) if left(c, hash)? => {
                db::get::<i64>(c, &format!("transmit:{hash}"))?
                    .map(|marked| marked as f64 + us as f64 / 1000.0 - done)
            }
            _ => None,
        };
        // How long before the time of the block that came to hold the fill the request of the
        // order started. That was not noted by an older version, and is not made up here.
        let mut lead = None;
        if early && intent.is_some() {
            let sent = match live {
                true => sent.map(|sent| sent as f64),
                false => Some(done + order.unwrap_or(0.0)),
            };
            let held = held_ms(c, r.get_ref(0)?.as_str()?)?;
            lead = held.zip(sent).map(|(held, sent)| held as f64 - sent);
        }
        let stages = [
            // No block held it when it was pushed, and the count begins there.
            ("push", (!early).then_some((observed - block) as f64)),
            // There is none to wait for on Polygon. Where it was pushed early, this is the
            // check of its signature.
            (
                "header",
                (site != Site::Poly).then_some((header - observed) as f64),
            ),
            ("wait", Some((flushed - header) as f64)),
            ("queue", (!early).then_some((decided - flushed) as f64)),
            ("decision", Some(decision)),
            ("order", order),
            ("total", Some(done + order.unwrap_or(0.0) - block as f64)),
            ("lead", lead),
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
                "ahead":early,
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
    Ok(json!({"stages":stages,"orders":spread(placed),"recent":list}))
}
/// Whether an order of an older version got as far as the venue.
fn left(c: &Connection, hash: &str) -> Result<bool> {
    let order = crate::orders::Intent::by_hash(c, hash)?;
    Ok(order.is_some_and(|i| crate::orders::Fate::of(&i).sent()))
}
/// The time of the block that came to hold the fill for which the order of the decision `id`
/// was made early, if the bot had that fill as it happened.
fn held_ms(c: &Connection, id: &str) -> Result<Option<i64>> {
    let tx = id.split(':').nth(1).unwrap_or_default();
    Ok(
        c.prepare_cached("SELECT min(block_ms) FROM timings WHERE id>?1||':' AND id<?1||';'")?
            .query_row([format!("{}{tx}", crate::protocol::FILL_ID)], |r| r.get(0))?,
    )
}
