use crate::{
    config::{Config, Watchlist},
    db, follow, matches,
    orders::{self, Intent, Portfolio, Status},
    protocol::{Book, Direction, Fill, Log, MIN_SHARES, Market, Side},
    risk::Risk,
    units::*,
};
use anyhow::{Result, ensure};
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    time::Instant,
};

/// Fills of watched accounts in markets nobody follows, today, for the full check.
#[derive(Serialize, Deserialize)]
struct Elsewhere {
    day: i64,
    count: u64,
    last: i64,
    wallet: String,
}
#[derive(Debug, Default, Serialize, Deserialize)]
struct Target {
    up: Amount,
    down: Amount,
    last: Option<(u64, u64)>,
    #[serde(default)]
    last_sub: u64,
}
impl Target {
    fn get(&self, d: Direction) -> Amount {
        if d == Direction::U {
            self.up
        } else {
            self.down
        }
    }
    /// Applies one fill in chain order; false for a fill not after the last one applied.
    /// A sale of more shares than the ledger holds empties that side. The venue also
    /// pays shares that no fill reports (see `verify_target`), so a trader can sell more
    /// than its fills add up to.
    fn update(&mut self, f: &Fill) -> Result<bool> {
        let sub = f.sub_index();
        let order = (f.block, f.index, sub);
        if self
            .last
            .is_some_and(|(lb, li)| (lb, li, self.last_sub) >= order)
        {
            return Ok(false);
        }
        let current = if f.dir == Direction::U {
            &mut self.up
        } else {
            &mut self.down
        };
        *current = if f.side == Side::Buy {
            current.plus(f.net_buy_shares()?)?
        } else {
            current.saturating_sub(f.qty)
        };
        self.last = Some((f.block, f.index));
        self.last_sub = sub;
        Ok(true)
    }
}
/// The latest time a target's ledger was set to its shares on chain, for a later look.
#[derive(Serialize, Deserialize)]
struct Rebased {
    count: u64,
    height: u64,
    ledger: [Amount; 2],
    chain: [Amount; 2],
}
#[derive(Serialize, Deserialize)]
struct Point {
    time: i64,
    qty: Amount,
    cash: Amount,
}
pub struct Engine {
    pub cfg: Config,
    /// Followed while the ledger keeps no follow list, as before the first start of this
    /// version. The list in force decides otherwise.
    configured: BTreeSet<String>,
    #[cfg(feature = "exchange")]
    pub(crate) exchange: Option<std::sync::Arc<crate::net::exchange::Exchange>>,
}
pub struct Observation<'a> {
    pub fill: &'a Fill,
    pub market: &'a Market,
    pub book: Option<&'a Book>,
    pub observed: i64,
    pub now: i64,
    pub history: bool,
}
#[derive(Debug)]
pub struct Decision {
    pub reason: &'static str,
    pub intent: Option<String>,
    pub submit_us: Option<i64>,
    pub fill_us: Option<i64>,
    pub note: Option<String>,
}
impl Decision {
    fn skip(reason: &'static str) -> Self {
        Self {
            reason,
            intent: None,
            submit_us: None,
            fill_us: None,
            note: None,
        }
    }
    fn skip_note(reason: &'static str, note: String) -> Self {
        Self {
            reason,
            intent: None,
            submit_us: None,
            fill_us: None,
            note: Some(note),
        }
    }
}
impl Engine {
    pub fn new(cfg: &Config, w: &Watchlist) -> Self {
        Self {
            cfg: cfg.clone(),
            #[cfg(feature = "exchange")]
            exchange: None,
            configured: follow::configured(cfg, w, false),
        }
    }
    #[cfg(feature = "exchange")]
    pub(crate) fn execution(
        cfg: &Config,
        w: &Watchlist,
        exchange: std::sync::Arc<crate::net::exchange::Exchange>,
    ) -> Self {
        Self {
            cfg: cfg.clone(),
            configured: follow::configured(cfg, w, true),
            exchange: Some(exchange),
        }
    }
    /// Never overwrite a fresher provisional position with an older confirmed snapshot.
    /// Compares a target's ledger with its shares on chain at a confirmed height.
    ///
    /// Shares also arrive without a fill. In the same transaction as a match the venue
    /// refunds a maker's fee in shares, passes makers part of the taker's fee, and refunds
    /// some takers a tenth of theirs. Splits and transfers move shares too, and a merge
    /// takes them out. So the chain is the measure: a ledger that differs is set to it.
    /// Only fewer shares than the fills leave, on the side our position or unresolved
    /// order follows this wallet on, freeze the market. That can be a sale we did not
    /// see, and our exit would follow the wrong amount.
    pub fn verify_target(
        c: &Connection,
        id: &str,
        wallet: &str,
        height: u64,
        pair: [Amount; 2],
        observed: i64,
    ) -> Result<()> {
        let key = format!("target:{id}:{wallet}");
        if let Some(mut p) = db::get::<Target>(c, &key)? {
            if let Some((block, _)) = p.last
                && block > height
            {
                // Target has unconfirmed WS fills slightly ahead of confirmed `head.height`.
                // Never compare or overwrite `p` against an older block, yet keep an already-
                // established verification fresh while chain sync lag is healthy (<= 16 blocks)
                // so continuous rapid trading cannot expire `verified:{id}:{wallet}`.
                let vkey = format!("verified:{id}:{wallet}");
                if block.saturating_sub(height) <= 16 && db::get::<i64>(c, &vkey)?.is_some() {
                    db::put(c, &vkey, &observed)?;
                }
                return Ok(());
            }
            if [p.up, p.down] != pair {
                let fewer = |d: Direction| {
                    if d == Direction::U {
                        pair[0] < p.up
                    } else {
                        pair[1] < p.down
                    }
                };
                if Self::followed_side(c, id, wallet)?.is_some_and(fewer) {
                    // The reason stays the same, so a market alerts once however the numbers move.
                    db::lock_with(
                        c,
                        id,
                        "链上份额与目标成交账本不符，需先核对",
                        &format!(
                            "{wallet}\n按成交记录：涨 {} 份，跌 {} 份\n链上（区块 {height}）：涨 {} 份，跌 {} 份",
                            p.up, p.down, pair[0], pair[1]
                        ),
                    )?;
                    return Ok(());
                }
                let note = format!("rebased:{id}:{wallet}");
                let count = db::get::<Rebased>(c, &note)?.map_or(0, |r| r.count);
                db::put(
                    c,
                    &note,
                    &Rebased {
                        count: count + 1,
                        height,
                        ledger: [p.up, p.down],
                        chain: pair,
                    },
                )?;
                [p.up, p.down] = pair;
                db::put(c, &key, &p)?;
            }
        } else {
            db::put(
                c,
                &key,
                &Target {
                    up: pair[0],
                    down: pair[1],
                    last: None,
                    last_sub: 0,
                },
            )?;
        }
        // A wallet whose confirmed on-chain share balance on a side is cleared can no longer
        // confirm another wallet's entry on that side.
        for (dir, qty) in [(Direction::U, pair[0]), (Direction::D, pair[1])] {
            if qty < MIN_SHARES {
                let vote_key = format!("votes:{id}:{dir}");
                if let Some(mut votes) = db::get::<BTreeMap<String, i64>>(c, &vote_key)?
                    && votes.remove(wallet).is_some()
                {
                    db::put(c, &vote_key, &votes)?;
                }
            }
        }
        db::put(c, &format!("verified:{id}:{wallet}"), &observed)
    }
    /// The side on which our trading in a market follows this wallet: a position of ours
    /// opened after it, or an order after it whose result is not known yet.
    fn followed_side(c: &Connection, market: &str, wallet: &str) -> Result<Option<Direction>> {
        if let Some(p) = db::get::<Portfolio>(c, "portfolio")?
            .and_then(|mut p| p.positions.remove(market))
            .filter(|p| p.leader == wallet && p.qty >= MIN_SHARES)
        {
            return Ok(Some(p.dir));
        }
        let mut q = c.prepare_cached(
            "SELECT data FROM intents WHERE market=? AND status IN ('UNKNOWN','PENDING')",
        )?;
        let open = q.query_map([market], |r| r.get::<_, String>(0))?;
        for data in open {
            let i: Intent = serde_json::from_str(&data?)?;
            if i.leader == wallet {
                return Ok(Some(i.dir));
            }
        }
        Ok(None)
    }
    pub fn target_qty(
        c: &Connection,
        market: &str,
        wallet: &str,
        d: Direction,
    ) -> Result<Option<Amount>> {
        if db::flag(c, &format!("lock:{market}"))? {
            return Ok(None);
        }
        Ok(db::get::<Target>(c, &format!("target:{market}:{wallet}"))?.map(|p| p.get(d)))
    }
}

/// Persisted difference between actual held shares and ideal continuous-ratio target shares
/// when a target sell was missed, backfilled, blocked, or partially filled (R05/Q04).
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct ExitGap {
    pub market: String,
    pub leader: String,
    pub dir: Direction,
    pub actual_qty: Amount,
    pub ideal_qty: Amount,
    pub gap_qty: Amount,
    pub target_before: Amount,
    pub target_after: Amount,
    pub reason: String,
    pub fill_id: String,
    pub time: i64,
}

/// Per-day, per-wallet summary of fills observed in unmapped (other) markets,
/// keyed by `other_day:{beijing_day}:{wallet}` so cross-day activity never overwrites
/// yesterday's review attribution (A11).
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct OtherDayActivity {
    #[serde(default)]
    pub buy_count: u64,
    #[serde(default)]
    pub sell_count: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_buy_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_sell_ms: Option<i64>,
}

impl Engine {
    /// Retain logs for other markets, but never infer a direction or place an order.
    /// Supports both legacy `OrderFilled` and Predict v2 `Exchange__OrdersMatched`.
    pub fn unmapped(&self, c: &Connection, log: &Log, observed: i64) -> Result<()> {
        let empty = BTreeSet::new();
        self.unmapped_excluding(c, log, observed, &empty)
    }
    /// Same as `unmapped`, additionally excluding any fill legs whose `pos_id` belongs to
    /// a currently tracked market so mixed-market V2 `OrdersMatched` logs never misclassify
    /// tracked fills as other-market activity (A04).
    pub fn unmapped_excluding(
        &self,
        c: &Connection,
        log: &Log,
        observed: i64,
        mapped_tokens: &BTreeSet<String>,
    ) -> Result<()> {
        if !db::raw(c, "unmapped", &log.id()?, observed, log)? {
            return Ok(());
        }
        let entries: Vec<(String, String, Side)> = if log.is_orders_matched() {
            let raw_fills = log.raw_orders_matched()?;
            // Collect tracked account set from ledger `watch_graph` (A03) + `follow` + configured
            // seeds so dynamically discovered watch-only accounts are recognized while unrelated
            // counterparties in the same v2 match event never pollute `elsewhere`.
            let mut known = BTreeSet::<String>::new();
            if let Ok(Some(gval)) = db::get::<serde_json::Value>(c, "watch_graph")
                && let Some(obj) = gval.get("accounts").and_then(|v| v.as_object())
            {
                for addr in obj.keys() {
                    known.insert(addr.clone());
                }
            }
            known.extend(self.configured.iter().cloned());
            if let Ok(Some(list)) = db::get::<Vec<String>>(c, crate::follow::IN_FORCE) {
                known.extend(list);
            }
            let mut matched = Vec::new();
            let mut seen_leg = BTreeSet::new();
            for (_, maker, pos_id, side, ..) in &raw_fills {
                if mapped_tokens.contains(pos_id) {
                    continue;
                }
                if known.contains(maker) && seen_leg.insert((maker.clone(), pos_id.clone(), *side))
                {
                    matched.push((maker.clone(), pos_id.clone(), *side));
                }
            }
            // Only record tracked wallets; never pollute `elsewhere` or emit `首笔观察`
            // alerts for unrelated strangers in Predict v2 `OrdersMatched` logs.
            matched
        } else {
            let wallet = log.owner()?;
            let (asset, side) = log.asset().unwrap_or_else(|_| (String::new(), Side::Buy));
            if mapped_tokens.contains(&asset) {
                Vec::new()
            } else {
                vec![(wallet, asset, side)]
            }
        };
        if entries.is_empty() {
            return Ok(());
        }
        // Only record activity timestamps from a valid on-chain block timestamp; never
        // fabricate a trade time from `observed` or allow corrupt future timestamps (A07).
        let ceiling = observed.max(now());
        let valid_at = log.time().ok().filter(|&ms| valid_activity_ts(ms, ceiling));
        let mut seen = valid_at.map(|at| {
            let day = beijing_day(at);
            let mut s = db::get::<Elsewhere>(c, "elsewhere")
                .ok()
                .flatten()
                .unwrap_or(Elsewhere {
                    day,
                    count: 0,
                    last: 0,
                    wallet: String::new(),
                });
            if !valid_activity_ts(s.last, ceiling) {
                s.last = 0;
            }
            if day > s.day {
                s.day = day;
                s.count = 0;
            }
            if day == s.day {
                s.count = s.count.saturating_add(entries.len() as u64);
            }
            (at, day, s)
        });
        for (wallet, asset, side) in entries {
            if let Some((at, day, ref mut s)) = seen {
                if at >= s.last {
                    s.last = at;
                    s.wallet.clone_from(&wallet);
                }
                follow::record_activity_ts(c, &format!("last_bet_other:{wallet}"), at, ceiling)?;
                let day_key = format!("other_day:{day}:{wallet}");
                let mut act = db::get::<OtherDayActivity>(c, &day_key)
                    .ok()
                    .flatten()
                    .unwrap_or_default();
                match side {
                    Side::Buy => {
                        act.buy_count = act.buy_count.saturating_add(1);
                        if act.last_buy_ms.is_none_or(|old| at > old) {
                            act.last_buy_ms = Some(at);
                        }
                    }
                    Side::Sell => {
                        act.sell_count = act.sell_count.saturating_add(1);
                        if act.last_sell_ms.is_none_or(|old| at > old) {
                            act.last_sell_ms = Some(at);
                        }
                    }
                }
                db::put(c, &day_key, &act)?;
            }
            let _ = crate::tier::on_chain_activity(
                c,
                &wallet,
                &format!("其他市场发现链上{}成交", side.cn()),
                "fill",
                observed,
            )?;
            let first = format!("first:{wallet}");
            if self.cfg.telegram_notify_first_fill
                && !self.cfg.own.contains(&wallet)
                && !self.cfg.blocked.contains(&wallet)
                && !follow::is_muted(c, &wallet)?
                && !db::flag(c, &first)?
            {
                let info = db::get::<String>(c, &format!("context:{wallet}"))?.unwrap_or_default();
                let who = match crate::monitor::context_name(c, &wallet)? {
                    Some(name) => format!("{name} {wallet}"),
                    None => wallet.clone(),
                };
                let detail = info.trim_start_matches('·').trim_start();
                let portfolio = predict_portfolio_url(&wallet)?;
                let tx_url = bscscan_transaction_url(&log.transaction_hash)
                    .unwrap_or_else(|_| format!("https://bscscan.com/tx/{}", log.transaction_hash));
                db::emit(
                    c,
                    &first,
                    "首笔观察",
                    observed,
                    &format!(
                        "{who}\n{detail}\n目标{}单，方向未映射，仅归档\nToken {asset}\n{portfolio}\n{tx_url}",
                        side.cn()
                    ),
                )?;
                db::put(c, &first, &true)?;
            }
        }
        if let Some((_, _, s)) = seen {
            db::put(c, "elsewhere", &s)?;
        }
        Ok(())
    }
    /// Caller holds an IMMEDIATE transaction covering raw evidence, position, intent and outbox.
    pub fn ingest(
        &self,
        c: &Connection,
        o: Observation<'_>,
        raw: &impl Serialize,
    ) -> Result<Decision> {
        let why = o.history.then_some("确认日志补录");
        self.ingest_with_note(c, o, raw, why)
    }

    pub fn ingest_with_note(
        &self,
        c: &Connection,
        o: Observation<'_>,
        raw: &impl Serialize,
        history_why: Option<&str>,
    ) -> Result<Decision> {
        let start = Instant::now();
        let f = o.fill;
        if !db::raw(c, "chain", &f.id, o.observed, raw)? {
            return Ok(Decision::skip("重复"));
        }
        matches::chain(c, f, o.now + self.cfg.reconcile_ms)?;
        self.evaluate(c, o, start, history_why)
    }

    /// Consume one contiguous burst of a sell order, or a single immediate buy.
    /// Each tx/log still has its own durable raw record and REST reconciliation key.
    /// The strategy sees only price and volume of previously unconsumed increments.
    pub fn ingest_burst<T: Serialize>(
        &self,
        c: &Connection,
        market: &Market,
        book: Option<&Book>,
        rows: &[(Fill, T, i64)],
        time: i64,
        history: bool,
    ) -> Result<Decision> {
        let why = history.then_some("确认日志补录");
        self.ingest_burst_reason(c, market, book, rows, time, history, why)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn ingest_burst_reason<T: Serialize>(
        &self,
        c: &Connection,
        market: &Market,
        book: Option<&Book>,
        rows: &[(Fill, T, i64)],
        time: i64,
        history: bool,
        history_why: Option<&str>,
    ) -> Result<Decision> {
        let [(first, raw, observed), ..] = rows else {
            return Ok(Decision::skip("空批次"));
        };
        if rows.len() == 1 {
            return self.ingest_with_note(
                c,
                Observation {
                    fill: first,
                    market,
                    book,
                    observed: *observed,
                    now: time,
                    history,
                },
                raw,
                history_why,
            );
        }
        let start = Instant::now();
        let mut merged: Option<Fill> = None;
        let mut latest_time = 0i64;
        let mut ids = Vec::new();
        let mut first_seen = None;
        let mut ordered = true;
        let existing = db::get::<Target>(c, &format!("target:{}:{}", market.id, first.wallet))?;
        let mut last = existing.and_then(|v| v.last.map(|(b, i)| (b, i, v.last_sub)));
        for (f, raw, seen) in rows {
            ensure!(
                f.side == Side::Sell
                    && f.market == market.id
                    && f.dir == first.dir
                    && f.wallet == first.wallet
                    && f.hash == first.hash
                    && f.taker == first.taker
                    && f.qty > ZERO
                    && f.cash > ZERO
                    && *seen <= time + CLOCK_SKEW_MS
                    && (0..=self.cfg.sell_batch_ms as i64).contains(&(seen - observed)),
                "非同一减仓窗口的成交"
            );
            if !db::raw(c, "chain", &f.id, *seen, raw)? {
                continue;
            }
            matches::chain(c, f, time + self.cfg.reconcile_ms)?;
            let index = (f.block, f.index, f.sub_index());
            ordered &= last.is_none_or(|l| l < index);
            last = Some(index);
            ids.push(&f.id);
            first_seen.get_or_insert(*seen);
            latest_time = latest_time.max(f.time);
            if let Some(sum) = &mut merged {
                sum.qty = sum.qty.plus(f.qty)?;
                sum.cash = sum.cash.plus(f.cash)?;
                sum.fee = sum.fee.plus(f.fee)?;
                sum.time = sum.time.min(f.time);
                sum.id.clone_from(&f.id);
                sum.tx.clone_from(&f.tx);
                sum.block = f.block;
                sum.index = f.index;
            } else {
                merged = Some(f.clone());
            }
        }
        let Some(f) = merged else {
            return Ok(Decision::skip("重复"));
        };
        // Keep earliest `sum.time` on `f` for strategy/latency accounting while recording the
        // burst's true latest fill timestamp for recent activity display (A09).
        follow::record_activity_ts(
            c,
            &format!("last_bet_tracked:{}", f.wallet),
            latest_time,
            time,
        )?;
        db::put(c, &format!("components:{}", f.id), &ids)?;
        if !ordered {
            db::lock(c, &market.id, "同一卖单成交顺序异常，等待持仓核对")?;
            return Ok(Decision::skip("仓位未知"));
        }
        self.evaluate(
            c,
            Observation {
                fill: &f,
                market,
                book,
                observed: first_seen.unwrap_or(*observed),
                now: time,
                history,
            },
            start,
            history_why,
        )
    }
    fn evaluate(
        &self,
        c: &Connection,
        o: Observation<'_>,
        start: Instant,
        history_why: Option<&str>,
    ) -> Result<Decision> {
        let f = o.fill;
        #[cfg(feature = "exchange")]
        let live = self.exchange.is_some();
        #[cfg(not(feature = "exchange"))]
        let live = false;
        ensure!(live == db::flag(c, "live")?, "执行器与账本命名空间不符");
        ensure!(
            f.market == o.market.id && f.qty > ZERO && f.cash > ZERO,
            "成交或市场 ID 无效"
        );
        let decision = self.decide(c, &o, history_why)?;
        let elapsed = start.elapsed().as_micros() as i64;
        let decision_us =
            elapsed - decision.submit_us.unwrap_or_default() - decision.fill_us.unwrap_or_default();
        c.prepare_cached("INSERT INTO decisions VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)")?
            .execute(params![
                f.id,
                f.market,
                f.wallet,
                f.side.to_string(),
                f.dir.to_string(),
                f.time,
                o.observed,
                o.now,
                o.history,
                decision.reason,
                decision_us,
                decision.submit_us,
                decision.fill_us,
                decision.intent
            ])?;
        if let Some(ref detail) = decision.note {
            c.prepare_cached("INSERT OR REPLACE INTO decision_notes VALUES(?,?)")?
                .execute(params![f.id, detail])?;
        }
        let _ = crate::tier::on_chain_activity(
            c,
            &f.wallet,
            &format!("市场 {} 发现链上{}成交", f.market, f.side.cn()),
            "fill",
            o.now,
        )?;
        if !o.history && !self.cfg.own.contains(&f.wallet) && !self.cfg.blocked.contains(&f.wallet)
        {
            let muted = follow::is_muted(c, &f.wallet)?;
            let first = format!("first:{}", f.wallet);
            let is_first = !muted && self.cfg.telegram_notify_first_fill && !db::flag(c, &first)?;
            if is_first {
                db::put(c, &first, &true)?;
            }
            let trade = decision.intent.is_some() && self.cfg.telegram_notify_trades;
            let missed = !muted
                && decision.intent.is_none()
                && f.side == Side::Buy
                && self.cfg.telegram_notify_trades
                && is_missed_buy_trigger(decision.reason);
            let skip = !muted
                && decision.intent.is_none()
                && self.cfg.telegram_notify_skips
                && !matches!(
                    decision.reason,
                    "未首次跨线" | "本波已触发过" | "被动买入" | "仅观察"
                );
            if is_first || trade || missed || skip {
                let context =
                    db::get::<String>(c, &format!("context:{}", f.wallet))?.unwrap_or_default();
                let who = match crate::monitor::context_name(c, &f.wallet)? {
                    Some(name) => format!("{name} {}", f.wallet),
                    None => f.wallet.clone(),
                };
                let detail = context.trim_start_matches('·').trim_start();
                let extra = if let Some(ref hash) = decision.intent {
                    let i = Intent::by_hash(c, hash)?.expect("reserved and reconciled");
                    if live {
                        format!("实盘意图已记录，尚未确认成交\n订单 {}", i.hash)
                    } else {
                        format!(
                            "模拟成交 {} 份，均价 {}，费用 {} U\n{}",
                            i.filled.qty,
                            i.expected.avg,
                            i.expected.fee,
                            Portfolio::load(c, &self.cfg, o.now)?.summary()
                        )
                    }
                } else {
                    String::new()
                };
                let (alert_id, kind) = if is_first {
                    (format!("decision:{}", f.id), "首笔观察")
                } else if trade {
                    (
                        format!("decision:{}", f.id),
                        if live { "实盘意图" } else { "模拟跟单" },
                    )
                } else if missed {
                    // At most one quiet missed-buy alert per (market, wallet, dir, reason).
                    (
                        format!(
                            "missed:{}:{}:{}:{}",
                            f.market, f.wallet, f.dir, decision.reason
                        ),
                        "未买上",
                    )
                } else {
                    (format!("decision:{}", f.id), "跳过")
                };
                let outcome = if decision.intent.is_none() && missed {
                    let eff_cfg = Risk::config(c, &self.cfg).unwrap_or_else(|_| self.cfg.clone());
                    let plain = crate::check::explain(decision.reason, &eff_cfg);
                    match &decision.note {
                        Some(note) if !note.is_empty() => {
                            format!("未买上：{}（{note}）", plain.trim_start_matches("没跟："))
                        }
                        _ => format!("未买上：{}", plain.trim_start_matches("没跟：")),
                    }
                } else if extra.is_empty() {
                    decision.reason.to_owned()
                } else {
                    format!("{} {extra}", decision.reason)
                };
                let portfolio = predict_portfolio_url(&f.wallet)?;
                let tx_url = bscscan_transaction_url(&f.tx)
                    .unwrap_or_else(|_| format!("https://bscscan.com/tx/{}", f.tx));
                db::emit(
                    c,
                    &alert_id,
                    kind,
                    o.now,
                    &format!(
                        "{who}\n{detail}\n市场 {} · 目标{}{}，{} U / {} 份\n{outcome}\n{portfolio}\n{tx_url}",
                        f.market,
                        f.side.cn(),
                        f.dir.cn(),
                        f.cash,
                        f.qty
                    ),
                )?;
            }
        }
        Ok(decision)
    }
    fn decide(
        &self,
        c: &Connection,
        o: &Observation<'_>,
        history_why: Option<&str>,
    ) -> Result<Decision> {
        let cfg = &self.cfg;
        let (f, m, time) = (o.fill, o.market, o.now);
        let key = format!("target:{}:{}", m.id, f.wallet);
        let stored_target = db::get::<Target>(c, &key)?;
        let target_missing = stored_target.is_none();
        let mut target = stored_target.unwrap_or_default();
        let before = target.get(f.dir);
        if !target.update(f)? {
            db::lock(c, &m.id, "目标仓位或顺序未知，等待核对")?;
            return Ok(Decision::skip("仓位未知"));
        }
        if f.side == Side::Sell && f.qty > before {
            db::audit(
                c,
                "oversold",
                serde_json::json!({"market":m.id,"wallet":f.wallet,"fill":f.id,"ledger":before,"sold":f.qty}),
            )?;
        }
        db::put(c, &key, &target)?;
        let buy = f.side == Side::Buy;
        // A target that has left a side no longer confirms entries on it.
        if !buy && cfg.confirmations > 1 && target.get(f.dir) < m.leftover() {
            let vote_key = format!("votes:{}:{}", f.market, f.dir);
            if let Some(mut votes) = db::get::<BTreeMap<String, i64>>(c, &vote_key)?
                && votes.remove(&f.wallet).is_some()
            {
                db::put(c, &vote_key, &votes)?;
            }
        }
        // Only a sell has to know up front whether it exits our own position. A buy
        // reads the positions after crossing the trigger, which few fills ever do.
        let ours = if buy {
            None
        } else {
            Some(Portfolio::load(c, cfg, time)?)
        };
        let held = ours.as_ref().and_then(|p| p.positions.get(&m.id));
        let unresolved = if buy {
            None
        } else {
            Some(db::pending(c, Some(&m.id))?)
        };
        // A sell can race our own first fill. It must stop an unsent entry and
        // request a position review even before the first receipt credits shares.
        let pending_entry = if unresolved == Some(true) {
            let mut q = c.prepare_cached(
                "SELECT data FROM intents WHERE market=? AND status IN ('UNKNOWN','PENDING')",
            )?;
            let mut found = false;
            for row in q.query_map([&m.id], |r| r.get::<_, String>(0))? {
                let i: Intent = serde_json::from_str(&row?)?;
                if i.side == Side::Buy && i.leader == f.wallet && i.dir == f.dir {
                    found = true;
                    break;
                }
            }
            found
        } else {
            false
        };
        let follows = pending_entry
            || held.is_some_and(|p| p.leader == f.wallet && p.dir == f.dir && p.qty >= MIN_SHARES);
        // The list in force decides whom to follow into a position. Also captured for
        // historical backfill records so later `/unfollow` never erases past backfill stats.
        let listed = match follow::has(c, &f.wallet)? {
            Some(listed) => listed,
            None => self.configured.contains(&f.wallet),
        } && !follow::is_muted(c, &f.wallet)?
            && !cfg.own.contains(&f.wallet)
            && !cfg.blocked.contains(&f.wallet);
        // Track ideal continuous-ratio target shares for any followed position whenever the
        // target sells (whether realtime or backfilled) so any missed/blocked exit records a
        // concrete, auditable `ExitGap` without auto-submitting unauthorized catch-up sells.
        let held_qty = held.map_or(ZERO, |p| p.qty);
        let sell_ideal = if f.side == Side::Sell && follows && held_qty >= MIN_SHARES {
            let ideal_key = format!("ideal_goal:{}:{}", m.id, f.dir);
            let prev_ideal = db::get::<Amount>(c, &ideal_key)?
                .unwrap_or(held_qty)
                .min(held_qty);
            let left = target.get(f.dir);
            let next_ideal = if before == ZERO {
                prev_ideal
            } else if left < m.leftover() {
                ZERO
            } else {
                let raw = prev_ideal.ratio(left, before)?;
                if raw < m.min_qty { ZERO } else { raw }
            };
            db::put(c, &ideal_key, &next_ideal)?;
            Some(next_ideal)
        } else {
            None
        };
        let save_exit_gap = |c: &Connection, actual: Amount, reason: &str| -> Result<()> {
            if let Some(ideal) = sell_ideal {
                if actual > ideal {
                    let gap = ExitGap {
                        market: m.id.clone(),
                        leader: f.wallet.clone(),
                        dir: f.dir,
                        actual_qty: actual,
                        ideal_qty: ideal,
                        gap_qty: actual.minus(ideal)?,
                        target_before: before,
                        target_after: target.get(f.dir),
                        reason: reason.to_owned(),
                        fill_id: f.id.clone(),
                        time,
                    };
                    db::put(c, &format!("exit_gap:{}", m.id), &gap)?;
                } else {
                    c.execute("DELETE FROM kv WHERE key=?", [format!("exit_gap:{}", m.id)])?;
                }
            }
            Ok(())
        };
        if o.history {
            let cause = history_why.unwrap_or("历史补账");
            let role = if listed { "跟单中" } else { "仅观察" };
            let flow = match (f.side, f.taker) {
                (Side::Buy, true) => "主动买",
                (Side::Sell, true) => "主动卖",
                (_, false) => "被动挂单",
            };
            if f.side == Side::Sell && follows {
                save_exit_gap(c, held_qty, cause)?;
                let gap_note = if let Some(ideal) = sell_ideal
                    && held_qty > ideal
                {
                    format!(
                        "（理想余仓 {} 份，实际 {} 份，差额 {} 份）",
                        short(ideal),
                        short(held_qty),
                        short(held_qty.saturating_sub(ideal))
                    )
                } else {
                    String::new()
                };
                db::pause(
                    c,
                    &f.id,
                    &format!("补漏发现卖出，需核对市场 {} 的退出{gap_note}", m.id),
                )?;
                return Ok(Decision::skip_note(
                    "历史补账",
                    format!(
                        "{cause}｜{role}｜{flow} {} U｜需核对退出{gap_note}",
                        short(f.cash)
                    ),
                ));
            }
            return Ok(Decision::skip_note(
                "历史补账",
                format!("{cause}｜{role}｜{flow} {} U", short(f.cash)),
            ));
        }
        let exits_ours = f.side == Side::Sell && follows;
        if !(listed || exits_ours) {
            return Ok(Decision::skip("仅观察"));
        }
        // Sells on a market where we have no followed position have no exit obligation:
        // classify them cleanly before market/freeze checks so they never pollute missed-sell alerts.
        if f.side == Side::Sell && !follows {
            return Ok(Decision::skip("无对应策略仓位"));
        }
        let open_from = m.trade_open();
        if m.asset != cfg.asset
            || m.seconds != cfg.seconds
            || m.end.checked_sub(m.start) != Some(cfg.seconds * 1000)
            || f.time < open_from
            || f.time >= m.end
            || time < open_from
            || time >= m.end
            || m.valid_until < time
            || db::get::<Direction>(c, &format!("winner:{}", m.id))?.is_some()
        {
            if follows && f.side == Side::Sell {
                save_exit_gap(c, held_qty, "市场不符或不可交易")?;
                db::pause(c, &f.id, "市场状态未知，退出需人工核对")?;
            }
            return Ok(Decision::skip("市场不符或不可交易"));
        }
        if db::flag(c, "emergency")?
            || db::flag(c, "reorg")?
            || db::flag(c, &format!("lock:{}", m.id))?
            || match unresolved {
                Some(known) => known,
                None => db::pending(c, Some(&m.id))?,
            }
        {
            if follows && f.side == Side::Sell {
                save_exit_gap(c, held_qty, "市场冻结或订单未决")?;
                db::pause(c, &f.id, "市场冻结或订单未决，已错过减仓，请核对实际持仓")?;
            }
            return Ok(Decision::skip("冻结"));
        }
        let (pos_seq, budget, limit, vwap, buy_fee_ctx, sell_desired) = if buy {
            if !f.taker {
                return Ok(Decision::skip("被动买入"));
            }
            // Live-editable risk parameters (including instant_follow, trigger, window, maxPrice, streaks).
            let risk = Risk::load(c, cfg)?;
            let eff_trigger = risk.effective_trigger(cfg);
            let eff_window_ms = risk.effective_window_ms(cfg);
            let eff_max_price = risk.effective_max_price(cfg);

            let (total, vwap) = if risk.instant_follow {
                // Instant-follow switch enabled: copy immediately on any active buy fill
                // without waiting to accumulate `eff_trigger` U within `eff_window_ms`.
                let vwap = f.cash.ratio(ONE, f.qty)?;
                (f.cash, vwap)
            } else {
                let wk = format!("win:{key}:{}", f.dir);
                let mut win = db::get::<Vec<Point>>(c, &wk)?.unwrap_or_default();
                win.retain(|x| x.time > f.time - eff_window_ms && x.time <= f.time);
                let previous = win.iter().try_fold(ZERO, |n, r| n.plus(r.cash))?;
                let total = previous.plus(f.cash)?;
                // One order arrives as many logs and block times only have whole seconds.
                // Points expire by timestamp alone, so adding up equal timestamps keeps
                // every total while the stored window stays a few points long.
                if let Some(point) = win.iter_mut().find(|x| x.time == f.time) {
                    point.qty = point.qty.plus(f.qty)?;
                    point.cash = point.cash.plus(f.cash)?;
                } else {
                    win.push(Point {
                        time: f.time,
                        qty: f.qty,
                        cash: f.cash,
                    });
                }
                db::put(c, &wk, &win)?;
                if previous >= eff_trigger {
                    return Ok(Decision::skip_note(
                        "本波已触发过",
                        format!(
                            "{} 秒累计 {} U，本波已触发过",
                            eff_window_ms / 1000,
                            short(total)
                        ),
                    ));
                }
                if total < eff_trigger {
                    return Ok(Decision::skip_note(
                        "未首次跨线",
                        format!(
                            "{} 秒累计主动买 {} / {} U",
                            eff_window_ms / 1000,
                            short(total),
                            short(eff_trigger)
                        ),
                    ));
                }
                let qty = win.iter().try_fold(ZERO, |n, r| n.plus(r.qty))?;
                let vwap = total.ratio(ONE, qty)?;
                (total, vwap)
            };
            // Each its own reason, so that a review can say which one held an entry back.
            // Rows written before this kept them as one: 暂停、过期或临近结束.
            if db::flag(c, "pause")? {
                return Ok(Decision::skip("已暂停开仓"));
            }
            if db::pending(c, None)? {
                return Ok(Decision::skip("有未完成订单"));
            }
            if f.time > time + CLOCK_SKEW_MS || time - f.time > cfg.expiry {
                return Ok(Decision::skip("买入信号过期"));
            }
            if m.end - time < cfg.cutoff {
                return Ok(Decision::skip("临近收盘"));
            }
            if target.get(f.dir.opposite()) >= m.leftover() {
                return Ok(Decision::skip("目标双边持仓"));
            }
            // Per-wallet streak cooldown and independent wallet risk limits.
            // Checked BEFORE recording confirmation votes so a cooling wallet cannot vote.
            let rules = crate::risk::wallet_rules(c)?;
            let rule = rules.get(&f.wallet);
            let streaks = crate::risk::StreakState::load(c, time)?;
            if let Some(&until) = streaks.wallet_cooldown.get(&f.wallet)
                && until > time
            {
                let cnt = streaks.wallet_losses.get(&f.wallet).copied().unwrap_or(0);
                return Ok(Decision::skip_note(
                    "钱包连亏冷却中",
                    format!("连亏 {cnt} 期，冷却至 {}", clock(until)),
                ));
            }
            // Skip `votes` DB read/write completely when `confirmations == 1` (fast path).
            if cfg.confirmations > 1 {
                let vote_key = format!("votes:{}:{}", f.market, f.dir);
                let old_votes = db::get::<BTreeMap<String, i64>>(c, &vote_key)?.unwrap_or_default();
                let mut votes = BTreeMap::new();
                for (voter, ts) in old_votes {
                    if ts <= f.time && f.time - ts <= cfg.confirm_ms {
                        // Re-verify follow-list eligibility, single-sided holding, and cooldown
                        // for every prior voter so unfollowed or dual-side wallets cannot vote (Q05).
                        let voter_listed = voter == f.wallet
                            || (match follow::has(c, &voter)? {
                                Some(v) => v,
                                None => self.configured.contains(&voter),
                            } && !cfg.own.contains(&voter)
                                && !cfg.blocked.contains(&voter));
                        let still_valid_pos = voter == f.wallet
                            || db::get::<Target>(c, &format!("target:{}:{voter}", f.market))?
                                .is_some_and(|t| {
                                    t.get(f.dir) >= m.leftover()
                                        && t.get(f.dir.opposite()) < m.leftover()
                                });
                        let cooling = streaks
                            .wallet_cooldown
                            .get(&voter)
                            .is_some_and(|&u| u > time);
                        if voter_listed && still_valid_pos && !cooling {
                            votes.insert(voter, ts);
                        }
                    }
                }
                votes.insert(f.wallet.clone(), f.time);
                if votes.len() < cfg.confirmations {
                    db::put(c, &vote_key, &votes)?;
                    return Ok(Decision::skip("等待同向确认"));
                }
                // Quorum reached: clear consumed votes so stale votes cannot re-trigger later.
                c.prepare_cached("DELETE FROM kv WHERE key=?")?
                    .execute([&vote_key])?;
            }
            let portfolio = Portfolio::load(c, cfg, time)?;
            let pos_seq = if let Some(p) = portfolio.position_in(c, &m.id)? {
                if p.leader != f.wallet || p.dir == f.dir || p.opens > cfg.reversals {
                    return Ok(Decision::skip("集群去重或反手次数已满"));
                }
                if !p.sold || p.qty >= MIN_SHARES {
                    return Ok(Decision::skip("旧仓未确认平仓"));
                }
                p.seq
            } else {
                0
            };
            let budget = match rule.and_then(|r| r.fixed) {
                Some(fixed) => fixed.min(risk.max_order),
                None => risk.budget(total)?,
            };
            let wallet_daily_cap = if let Some(cap) = rule.and_then(|r| r.daily_loss) {
                let today_loss = streaks
                    .wallet_daily_loss
                    .get(&f.wallet)
                    .copied()
                    .unwrap_or(ZERO);
                let (_, _, pending_by_wallet) = orders::pending_buy_exposure_all(c)?;
                let pending_w = pending_by_wallet.get(&f.wallet).copied().unwrap_or(ZERO);
                // Count worst-case loss across open rounds (including partial-sell realized loss
                // not yet booked into `wallet_daily_loss`) plus pending BUY exposure (R04/Q02).
                let wallet_open_risk = portfolio
                    .positions
                    .values()
                    .filter(|p| p.qty >= MIN_SHARES && p.leader == f.wallet)
                    .try_fold(ZERO, |acc, p| acc.plus(p.worst_round_loss()))?
                    .plus(pending_w)?;
                if today_loss.plus(wallet_open_risk)?.plus(budget)? > cap {
                    let detail = if wallet_open_risk > ZERO {
                        format!(
                            "该钱包今日已亏 {} U + 在途风险 {} U + 本单 {} U 超过独立上限 {} U",
                            short(today_loss),
                            short(wallet_open_risk),
                            short(budget),
                            short(cap)
                        )
                    } else {
                        format!(
                            "该钱包今日已亏 {} U + {} U 超过独立上限 {} U",
                            short(today_loss),
                            short(budget),
                            short(cap)
                        )
                    };
                    return Ok(Decision::skip_note("单钱包日亏损已满", detail));
                }
                Some((cap, today_loss, wallet_open_risk))
            } else {
                None
            };
            if let Some((reason, detail)) = portfolio.check_open_in(c, &risk, &m.id, budget)? {
                return Ok(Decision::skip_note(reason, detail));
            }
            let wallet_max_price = rule.and_then(|r| r.max_price).unwrap_or(eff_max_price);
            let limit = wallet_max_price.min(vwap.plus(cfg.chase)?);
            (
                pos_seq,
                budget,
                limit,
                vwap,
                Some((risk, portfolio, wallet_daily_cap)),
                None,
            )
        } else {
            let Some(p) = held.filter(|_| follows) else {
                return Ok(Decision::skip("无对应策略仓位"));
            };
            // Never assume a target cleared its position when we have zero prior target ledger
            // data for this side: freeze & pause for on-chain reconciliation instead.
            if target_missing || before == ZERO {
                save_exit_gap(c, held_qty, "目标持仓数据缺失")?;
                db::lock(c, &m.id, "目标持仓数据缺失，暂停自动退出，请先对账")?;
                db::pause(
                    c,
                    &f.id,
                    &format!(
                        "市场 {} 目标卖出但缺少目标持仓记录，无法计算减仓比例，请先核对",
                        m.id
                    ),
                )?;
                return Ok(Decision::skip("仓位未知"));
            }
            if f.time > time + CLOCK_SKEW_MS || time - f.time > cfg.expiry {
                save_exit_gap(c, held_qty, "卖出信号过期")?;
                db::pause(c, &f.id, "卖出信号过期，先核对实际仓位")?;
                return Ok(Decision::skip("卖出信号过期"));
            }
            let reference = f.cash.ratio(ONE, f.qty)?;
            let floor = reference
                .saturating_sub(cfg.sell_slip)
                .max(Amount(m.tick()));
            // Track the desired remaining size even when one individual reduction is below the venue minimum.
            let goal_key = format!("goal:{}:{}", m.id, f.dir);
            let old_goal = db::get::<Amount>(c, &goal_key)?.unwrap_or(p.qty).min(p.qty);
            let left = target.get(f.dir);
            let desired = if left < m.leftover() {
                ZERO
            } else {
                old_goal.ratio(left, before)?
            };
            // A rest under the size minimum could never be sold later. Sell it now.
            let desired = if desired < m.min_qty { ZERO } else { desired };
            db::put(c, &goal_key, &desired)?;
            (
                p.seq,
                p.qty.minus(desired)?,
                floor,
                reference,
                None,
                Some(desired),
            )
        };
        let Some(book) = o
            .book
            .filter(|b| b.time <= time + CLOCK_SKEW_MS && time - b.time <= cfg.book_age)
        else {
            if !buy {
                save_exit_gap(c, held_qty, "退出时盘口过期")?;
                db::pause(c, &f.id, "退出时盘口过期，请核对持仓")?;
            }
            return Ok(Decision::skip("盘口过期"));
        };
        let q = orders::quote(m, book, f.dir, f.side, budget, limit)?;
        let fee_exceeds = if m.protocol == crate::protocol::Protocol::Predict {
            !buy && q.fee_in_received_asset >= q.cash
        } else {
            q.fee_in_received_asset >= if buy { q.qty } else { q.cash }
        };
        // The venue's value minimum is for buys. A sell only has to reach the size minimum,
        // so a position that has lost most of its value can still be closed.
        if (buy && !q.full) || q.qty < m.min_qty || (buy && q.cash < m.min_value) || fee_exceeds {
            if !buy {
                save_exit_gap(c, held_qty, "卖出深度或底价不足")?;
                if target.get(f.dir) < m.leftover() {
                    db::pause(c, &f.id, "目标已经平仓，本策略未能退出")?;
                }
            }
            let note = if buy {
                if q.qty == ZERO {
                    format!("限价 {}，目标均价 {}", price(limit), price(vwap))
                } else {
                    format!(
                        "限价 {} 下仅凑齐 {} / {} U",
                        price(limit),
                        short(q.cash),
                        short(budget)
                    )
                }
            } else {
                format!("卖出底价 {}，可卖 {} 份", price(limit), short(q.qty))
            };
            return Ok(Decision::skip_note("深度、限价或起订量", note));
        }
        // Predict v2 buys charge the taker fee in USDT on top of `budget`. Re-verify cash,
        // market cap, global daily loss, and per-wallet daily loss with `budget + q.fee`.
        if buy
            && m.protocol == crate::protocol::Protocol::Predict
            && q.fee > ZERO
            && let Some((risk, portfolio, wallet_daily_cap)) = &buy_fee_ctx
        {
            if let Some((cap, today_loss, wallet_open_risk)) = wallet_daily_cap {
                let total_out = budget.plus(q.fee)?;
                if today_loss.plus(*wallet_open_risk)?.plus(total_out)? > *cap {
                    let detail = if *wallet_open_risk > ZERO {
                        format!(
                            "该钱包今日已亏 {} U + 在途风险 {} U + 本单含费 {} U 超过独立上限 {} U",
                            short(*today_loss),
                            short(*wallet_open_risk),
                            short(total_out),
                            short(*cap)
                        )
                    } else {
                        format!(
                            "该钱包今日已亏 {} U + 本单含费 {} U 超过独立上限 {} U",
                            short(*today_loss),
                            short(total_out),
                            short(*cap)
                        )
                    };
                    return Ok(Decision::skip_note("单钱包日亏损已满", detail));
                }
            }
            if let Some((reason, detail)) =
                portfolio.check_open_with_fee(c, risk, &m.id, budget, q.fee)?
            {
                return Ok(Decision::skip_note(reason, detail));
            }
        }
        // Allocate a strictly monotonic per-market attempt number (R01) so a zero-fill
        // cancelled/failed order can never block the next independent exit or entry signal.
        let seq = orders::next_attempt_seq(c, &m.id, pos_seq)?;
        let mut intent = Intent::plan(f, seq, budget, limit, vwap, q);
        intent.fee_in_cash = m.protocol == crate::protocol::Protocol::Predict || !buy;
        #[cfg(feature = "exchange")]
        if let Some(exchange) = &self.exchange {
            let mut i = intent;
            if !exchange.reserve(c, cfg, o, &mut i)? {
                if !buy {
                    save_exit_gap(c, held_qty, "实盘退出保护或资金核对未通过")?;
                    db::pause(c, &f.id, "实盘退出保护或资金核对未通过，请复核剩余持仓")?;
                }
                return Ok(Decision::skip("执行钱包未就绪或签名保护不满足"));
            }
            if let Some(des) = sell_desired {
                save_exit_gap(c, des, "历史漏卖后仍有余仓差额，请人工核对")?;
            }
            return Ok(Decision {
                reason: if buy { "BUY" } else { "SELL" },
                intent: Some(i.hash),
                submit_us: None,
                fill_us: None,
                note: None,
            });
        }
        let started = Instant::now();
        if !intent.reserve(c)? {
            if !buy {
                save_exit_gap(c, held_qty, "意图已被占用")?;
            }
            return Ok(Decision::skip("意图已被占用"));
        }
        let submission = started.elapsed().as_micros() as i64;
        let confirm = Instant::now();
        let status = if intent.expected.full {
            Status::Filled
        } else {
            Status::PartialCancelled
        };
        orders::reconcile(c, cfg, &intent.hash, status, intent.receipt(), time)?;
        if let Some(des) = sell_desired {
            let rem_after = Portfolio::load(c, cfg, time)?
                .positions
                .get(&m.id)
                .map_or(ZERO, |p| p.qty)
                .max(des);
            save_exit_gap(c, rem_after, "历史漏卖后仍有余仓差额，请人工核对")?;
        }
        Ok(Decision {
            reason: if buy { "BUY" } else { "SELL" },
            intent: Some(intent.hash),
            submit_us: Some(submission),
            fill_us: Some(confirm.elapsed().as_micros() as i64),
            note: None,
        })
    }
}

/// Realtime BUY skip reasons after crossing the entry trigger: real followable signals that
/// failed to open a position, unlike routine noise (passive fills, below trigger, watch-only)
/// or pre-trigger market-wide blocks (frozen/untradable) that can repeat on every fill.
fn is_missed_buy_trigger(reason: &str) -> bool {
    matches!(
        reason,
        "深度、限价或起订量"
            | "资金或风控限额"
            | "钱包余额不足"
            | "策略现金不足"
            | "单笔金额超限"
            | "单场累计已满"
            | "同时持仓已满"
            | "当日亏损额度不足"
            | "下单金额为 0"
            | "钱包连亏冷却中"
            | "单钱包日亏损已满"
            | "执行钱包未就绪或签名保护不满足"
            | "盘口过期"
            | "已暂停开仓"
            | "有未完成订单"
            | "买入信号过期"
            | "临近收盘"
            | "目标双边持仓"
            | "集群去重或反手次数已满"
            | "旧仓未确认平仓"
            | "意图已被占用"
    )
}
