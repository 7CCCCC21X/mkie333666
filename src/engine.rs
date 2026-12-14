use crate::{
    config::{Config, Watchlist},
    db, matches,
    orders::{self, Intent, Portfolio, Status},
    protocol::{Book, Direction, Fill, Log, Market, Side},
    units::*,
};
use anyhow::{Result, ensure};
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    time::Instant,
};

#[derive(Debug, Default, Serialize, Deserialize)]
struct Target {
    up: Amount,
    down: Amount,
    last: Option<(u64, u64)>,
}
impl Target {
    fn get(&self, d: Direction) -> Amount {
        if d == Direction::U {
            self.up
        } else {
            self.down
        }
    }
    fn update(&mut self, f: &Fill) -> Result<bool> {
        let current = if f.dir == Direction::U {
            &mut self.up
        } else {
            &mut self.down
        };
        if f.side == Side::Buy {
            *current = current.plus(f.qty.minus(f.fee)?)?;
        } else if *current >= f.qty {
            *current = current.minus(f.qty)?;
        } else {
            return Ok(false);
        }
        let order = (f.block, f.index);
        if self.last.is_some_and(|l| l >= order) {
            return Ok(false);
        }
        self.last = Some(order);
        Ok(true)
    }
}
#[derive(Serialize, Deserialize)]
struct Point {
    time: i64,
    qty: Amount,
    cash: Amount,
}
pub struct Engine {
    pub cfg: Config,
    allowed: BTreeSet<String>,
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
}
impl Decision {
    fn skip(reason: &'static str) -> Self {
        Self {
            reason,
            intent: None,
            submit_us: None,
            fill_us: None,
        }
    }
}
impl Engine {
    pub fn new(cfg: &Config, w: &Watchlist) -> Self {
        Self {
            cfg: cfg.clone(),
            allowed: w
                .signals()
                .into_iter()
                .filter(|a| !cfg.own.contains(a) && !cfg.blocked.contains(a))
                .collect(),
        }
    }
    /// Never overwrite a fresher provisional position with an older confirmed snapshot.
    pub fn verify_target(
        c: &Connection,
        id: &str,
        wallet: &str,
        height: u64,
        pair: [Amount; 2],
        observed: i64,
    ) -> Result<()> {
        let key = format!("target:{id}:{wallet}");
        if let Some(p) = db::get::<Target>(c, &key)? {
            if p.last.is_some_and(|(block, _)| block > height) {
                return Ok(());
            }
            if [p.up, p.down] != pair {
                db::lock(c, id, "链上份额与目标成交账本不符，需先核对")?;
                return Ok(());
            }
        } else {
            db::put(
                c,
                &key,
                &Target {
                    up: pair[0],
                    down: pair[1],
                    last: None,
                },
            )?;
        }
        db::put(c, &format!("verified:{id}:{wallet}"), &observed)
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
    /// Retain logs for other markets, but never infer a direction or place an order.
    pub fn unmapped(&self, c: &Connection, log: &Log, observed: i64) -> Result<()> {
        if !db::raw(c, "unmapped", &log.id()?, observed, log)? {
            return Ok(());
        }
        let wallet = log.owner()?;
        let first = format!("first:{wallet}");
        if self.cfg.telegram_notify_first_fill
            && !self.cfg.own.contains(&wallet)
            && !self.cfg.blocked.contains(&wallet)
            && !db::flag(c, &first)?
        {
            let (asset, side) = log.asset()?;
            let info = db::get::<String>(c, &format!("context:{wallet}"))?.unwrap_or_default();
            db::emit(
                c,
                &first,
                "首笔观察",
                observed,
                &format!(
                    "{wallet}\n{info}\n目标{}单，方向未映射，仅归档\nToken {asset}\nhttps://predict.fun/profile/{wallet}\nhttps://bscscan.com/tx/{}",
                    side.cn(),
                    log.transaction_hash
                ),
            )?;
            db::put(c, &first, &true)?;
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
        let start = Instant::now();
        let f = o.fill;
        ensure!(
            f.market == o.market.id && f.qty > ZERO && f.cash > ZERO,
            "成交或市场 ID 无效"
        );
        if !db::raw(c, "chain", &f.id, o.observed, raw)? {
            return Ok(Decision::skip("重复"));
        }
        matches::chain(c, f, o.now + self.cfg.reconcile_ms)?;
        let decision = self.decide(c, &o)?;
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
        if !o.history && !self.cfg.own.contains(&f.wallet) && !self.cfg.blocked.contains(&f.wallet)
        {
            let first = format!("first:{}", f.wallet);
            let is_first = self.cfg.telegram_notify_first_fill && !db::flag(c, &first)?;
            if is_first {
                db::put(c, &first, &true)?;
            }
            let trade = decision.intent.is_some() && self.cfg.telegram_notify_trades;
            let skip = decision.intent.is_none()
                && self.cfg.telegram_notify_skips
                && !matches!(decision.reason, "未首次跨线" | "被动买入" | "仅观察");
            if is_first || trade || skip {
                let context =
                    db::get::<String>(c, &format!("context:{}", f.wallet))?.unwrap_or_default();
                let extra = if let Some(ref hash) = decision.intent {
                    let i = Intent::by_hash(c, hash)?.expect("reserved and reconciled");
                    format!(
                        "模拟成交 {} 份，均价 {}，费用 {} U\n{}",
                        i.filled.qty,
                        i.expected.avg,
                        i.expected.fee,
                        Portfolio::load(c, &self.cfg, o.now)?.summary()
                    )
                } else {
                    String::new()
                };
                db::emit(
                    c,
                    &format!("decision:{}", f.id),
                    if is_first {
                        "首笔观察"
                    } else if trade {
                        "模拟跟单"
                    } else {
                        "跳过"
                    },
                    o.now,
                    &format!(
                        "{}\n{context}\n市场 {} · 目标{}{}，{} U / {} 份\n{} {extra}\nhttps://predict.fun/profile/{}\nhttps://bscscan.com/tx/{}",
                        f.wallet,
                        f.market,
                        f.side.cn(),
                        f.dir.cn(),
                        f.cash,
                        f.qty,
                        decision.reason,
                        f.wallet,
                        f.tx
                    ),
                )?;
            }
        }
        Ok(decision)
    }
    fn decide(&self, c: &Connection, o: &Observation<'_>) -> Result<Decision> {
        let cfg = &self.cfg;
        let (f, m, time) = (o.fill, o.market, o.now);
        let key = format!("target:{}:{}", m.id, f.wallet);
        let mut target = db::get::<Target>(c, &key)?.unwrap_or_default();
        let before = target.get(f.dir);
        if !target.update(f)? {
            db::lock(c, &m.id, "目标仓位或顺序未知，等待核对")?;
            return Ok(Decision::skip("仓位未知"));
        }
        db::put(c, &key, &target)?;
        let portfolio = Portfolio::load(c, cfg, time)?;
        let existing = portfolio.positions.get(&m.id);
        let follows =
            existing.is_some_and(|p| p.leader == f.wallet && p.dir == f.dir && p.qty > ZERO);
        if o.history {
            if f.side == Side::Sell && follows {
                db::pause(
                    c,
                    &f.id,
                    &format!("补漏发现卖出，需核对市场 {} 的退出", m.id),
                )?;
            }
            return Ok(Decision::skip("历史补账"));
        }
        if !self.allowed.contains(&f.wallet) {
            return Ok(Decision::skip("仅观察"));
        }
        if m.asset != cfg.asset
            || m.seconds != cfg.seconds
            || m.end.checked_sub(m.start) != Some(cfg.seconds * 1000)
            || f.time < m.start
            || f.time >= m.end
            || time < m.start
            || time >= m.end
            || m.valid_until < time
            || db::get::<Direction>(c, &format!("winner:{}", m.id))?.is_some()
        {
            if follows && f.side == Side::Sell {
                db::pause(c, &f.id, "市场状态未知，退出需人工核对")?;
            }
            return Ok(Decision::skip("市场不符或不可交易"));
        }
        if db::flag(c, "emergency")?
            || db::flag(c, "reorg")?
            || db::flag(c, &format!("lock:{}", m.id))?
            || db::pending(c, Some(&m.id))?
        {
            return Ok(Decision::skip("冻结"));
        }
        let buy = f.side == Side::Buy;
        let (budget, limit, vwap) = if buy {
            if !f.taker {
                return Ok(Decision::skip("被动买入"));
            }
            let wk = format!("win:{key}:{}", f.dir);
            let mut win = db::get::<Vec<Point>>(c, &wk)?.unwrap_or_default();
            win.retain(|x| x.time > f.time - cfg.window_ms && x.time <= f.time);
            let previous = win.iter().try_fold(ZERO, |n, r| n.plus(r.cash))?;
            let total = previous.plus(f.cash)?;
            win.push(Point {
                time: f.time,
                qty: f.qty,
                cash: f.cash,
            });
            db::put(c, &wk, &win)?;
            if total < cfg.trigger || previous >= cfg.trigger {
                return Ok(Decision::skip("未首次跨线"));
            }
            let qty = win.iter().try_fold(ZERO, |n, r| n.plus(r.qty))?;
            let vwap = total.ratio(ONE, qty)?;
            if db::flag(c, "pause")?
                || db::pending(c, None)?
                || time < f.time
                || time - f.time > cfg.expiry
                || m.end - time < cfg.cutoff
            {
                return Ok(Decision::skip("暂停、过期或临近结束"));
            }
            if target.get(f.dir.opposite()) > ZERO {
                return Ok(Decision::skip("目标双边持仓"));
            }
            let vote_key = format!("votes:{}:{}", f.market, f.dir);
            let mut votes = db::get::<BTreeMap<String, i64>>(c, &vote_key)?.unwrap_or_default();
            votes.retain(|_, t| *t <= f.time && f.time - *t <= cfg.confirm_ms);
            votes.insert(f.wallet.clone(), f.time);
            db::put(c, &vote_key, &votes)?;
            if votes.len() < cfg.confirmations {
                return Ok(Decision::skip("等待同向确认"));
            }
            if let Some(p) = existing {
                if p.leader != f.wallet || p.dir == f.dir || p.opens > cfg.reversals {
                    return Ok(Decision::skip("集群去重或反手次数已满"));
                }
                if !p.sold || p.qty > ZERO {
                    return Ok(Decision::skip("旧仓未确认平仓"));
                }
            }
            let budget = if cfg.ratio > ZERO {
                total.cost(cfg.ratio)?
            } else {
                cfg.fixed
            }
            .min(cfg.max_order);
            if !portfolio.can_open(cfg, &m.id, budget)? {
                return Ok(Decision::skip("资金或风控限额"));
            }
            (budget, cfg.max_price.min(vwap.plus(cfg.chase)?), vwap)
        } else {
            let Some(p) = existing.filter(|_| follows) else {
                return Ok(Decision::skip("无对应策略仓位"));
            };
            if time < f.time || time - f.time > cfg.expiry {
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
            let desired = old_goal.ratio(target.get(f.dir), before)?;
            db::put(c, &goal_key, &desired)?;
            (p.qty.minus(desired)?, floor, reference)
        };
        let Some(book) = o
            .book
            .filter(|b| b.time <= time && time - b.time <= cfg.book_age)
        else {
            if !buy {
                db::pause(c, &f.id, "退出时盘口过期，请核对持仓")?;
            }
            return Ok(Decision::skip("盘口过期"));
        };
        let q = orders::quote(m, book, f.dir, f.side, budget, limit)?;
        if (buy && !q.full)
            || q.qty < m.min_qty
            || q.cash < m.min_value
            || q.fee_in_received_asset >= if buy { q.qty } else { q.cash }
        {
            if !buy && target.get(f.dir) == ZERO {
                db::pause(c, &f.id, "目标已经平仓，本策略未能退出")?;
            }
            return Ok(Decision::skip("深度、限价或起订量"));
        }
        let seq = existing.map_or(1, |p| p.seq + 1);
        let intent = Intent::plan(f, seq, budget, limit, vwap, q);
        let started = Instant::now();
        if !intent.reserve(c)? {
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
        if buy {
            db::put(
                c,
                &format!("goal:{}:{}", m.id, f.dir),
                &intent
                    .expected
                    .qty
                    .minus(intent.expected.fee_in_received_asset)?,
            )?;
        }
        Ok(Decision {
            reason: if buy { "BUY" } else { "SELL" },
            intent: Some(intent.hash),
            submit_us: Some(submission),
            fill_us: Some(confirm.elapsed().as_micros() as i64),
        })
    }
}
