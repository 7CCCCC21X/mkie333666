//! Durable dispatch and hash-based reconciliation. A successful POST is never a fill.
use super::{Exchange, Submission, signing::size_step, venue::NotSent};
use crate::{
    config::Config,
    db, follow,
    net::{Network, chain::Head},
    orders::{self, Intent, Portfolio, Receipt, Status},
    protocol::{FILLED, Log, Side, scalar, topic_address},
    units::*,
};
use anyhow::{Context, Result, bail, ensure};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::time::sleep;

/// A block whose time equals the signed expiration can still fill the order. Settling
/// an unanswered order waits for a checkpoint this many seconds past it.
const EXPIRY_MARGIN_S: i64 = 30;
/// A market order is matched or killed as soon as it reaches the book. It may still show
/// as open this long after that, while the venue updates the order.
const OPEN_GRACE_MS: i64 = 3000;
/// The longest hold taken from the venue's answer. Its clock is not ours, and a hold far
/// ahead would keep a resting order from being removed.
const HOLD_MAX_MS: i64 = 10_000;

/// Whether an order that shows as open has had its time to reach the book and match. Until
/// then, open is how the venue shows an order waiting out the market's speed bump.
fn rests(sent: i64, locked_until: Option<i64>, t: i64) -> bool {
    let reached = locked_until
        .unwrap_or(sent)
        .clamp(sent, sent.saturating_add(HOLD_MAX_MS));
    t >= reached.saturating_add(OPEN_GRACE_MS)
}

#[derive(Serialize, Deserialize, Default)]
struct Evidence {
    checkpoint: Option<Head>,
    receipt: Receipt,
}
struct Job {
    hash: String,
    submission: Submission,
    intent: Intent,
    send: bool,
}
fn status_cn(status: Status, buy: bool) -> &'static str {
    match status {
        Status::Filled => "已成交",
        Status::PartialCancelled => "部分成交，其余已撤",
        Status::Cancelled if buy => "未买上（已作废）",
        Status::Cancelled => "未成交（已作废）",
        Status::Failed if buy => "未买上（失败）",
        Status::Failed => "失败",
        Status::Pending => "待成交",
        Status::Unknown => "状态未知",
    }
}

fn allowed(c: &Connection, i: &Intent, sub: &Submission, t: i64) -> Result<bool> {
    // The list in force when the order goes out. Every live start stores one.
    let listed = follow::has(c, &i.leader)?.unwrap_or(false);
    Ok((sub.created..=sub.expires).contains(&t)
        && db::flag(c, "live")?
        && !db::flag(c, "emergency")?
        && !db::flag(c, "reorg")?
        && !db::flag(c, &format!("lock:{}", i.market))?
        && db::flag(c, "wallet_ready")?
        // An exit only reduces a position the engine opened after an allowed account.
        && (listed || !sub.plan.buy)
        && (!sub.plan.buy || !db::flag(c, "pause")?))
}

fn claim(c: &Connection, cfg: &Config, time: i64) -> Result<Option<Job>> {
    // Polled every few seconds. A plain `ORDER BY rowid` makes SQLite walk the whole
    // table in that order. The plus sign lets it read the partial index, which holds
    // only the few unresolved orders, and sort those. The oldest one still wins.
    let Some(hash) = c
        .prepare_cached(
            "SELECT hash FROM intents WHERE status IN ('UNKNOWN','PENDING') ORDER BY +rowid LIMIT 1",
        )?
        .query_row([], |r| r.get::<_, String>(0))
        .optional()?
    else {
        return Ok(None);
    };
    let intent = Intent::by_hash(c, &hash)?.context("订单不存在")?;
    let sub = db::get::<Submission>(c, &format!("job:{hash}"))?.context("缺少订单意图")?;
    sub.market.validate()?;
    let p = &sub.plan;
    let protected = if p.buy {
        p.taker <= p.amount
            && p.maker <= p.taker.cost(intent.limit)?
            && p.maker >= sub.market.min_value
    } else {
        // A sell has no value minimum, only the size minimum checked below.
        p.maker == p.amount && p.taker >= p.maker.ceil_ratio(intent.limit, ONE)?
    };
    ensure!(
        protected
            && p.price == intent.expected.avg
            && p.price > ZERO
            && p.price <= ONE
            && p.amount >= sub.market.min_qty
            && p.maker > ZERO
            && p.taker > ZERO
            && sub.plan.hash()? == hash
            && sub.market.id == intent.market
            && sub.market.exchange == sub.plan.exchange
            && sub.market.tokens.get(&sub.plan.token) == Some(&intent.dir)
            && sub.plan.buy == (intent.side == Side::Buy)
            && sub.plan.amount == intent.expected.qty
            && sub.plan.maker <= intent.requested
            && sub.plan.fee_rate_bps == sub.market.fee_rate_bps
            && db::get::<String>(c, "executor")?.as_deref() == Some(&sub.plan.wallet),
        "持久化订单与授权不匹配"
    );
    // The send marker is committed right before the request leaves, in the transaction
    // that makes the last checks. An order without it was never sent, even if an error
    // marked it unknown, so it can be voided. Claiming it writes nothing.
    let send = sub.attempted.is_none();
    if send
        && (intent.status != Status::Pending
            || !allowed(c, &intent, &sub, time)?
            || !db::flag(c, "funds_ready")?)
    {
        orders::reconcile(c, cfg, &hash, Status::Cancelled, Receipt::default(), time)?;
        let leader = crate::monitor::display_name(c, &intent.leader)?;
        let action = if p.buy { "未买上，" } else { "" };
        db::pause(
            c,
            &hash,
            &format!(
                "市场 {} · 跟随 {leader} · {}{} · {action}保护状态变化或信号已过期，提交前已作废",
                intent.market,
                intent.side.cn(),
                intent.dir.cn()
            ),
        )?;
        return Ok(None);
    }
    Ok(Some(Job {
        hash,
        submission: sub,
        intent,
        send,
    }))
}

/// Whether a failed step makes the order unknown, which stops opening until a person
/// checks it. A failed send does at once. A failed check of a sent order, such as one
/// lookup that timed out, does once the order has had the time a pending answer gets.
fn gives_up(job: &Job, time: i64, reconcile_ms: i64) -> bool {
    job.send
        || job
            .submission
            .attempted
            .is_none_or(|sent| time - sent > reconcile_ms)
}

fn verify_lookup(status: &Value, job: &Job) -> Result<(String, Amount)> {
    let d = &status["order"];
    let p = &job.submission.plan;
    ensure!(
        scalar(&d["hash"])?.eq_ignore_ascii_case(&job.hash)
            && address(&scalar(&d["maker"])?)? == p.wallet
            && address(&scalar(&d["signer"])?)? == p.wallet
            && scalar(&d["tokenId"])? == p.token
            && scalar(&status["marketId"])? == job.intent.market
            && scalar(&d["makerAmount"])? == p.maker.0.to_string()
            && scalar(&d["takerAmount"])? == p.taker.0.to_string()
            && d["side"] == u8::from(!p.buy)
            && status["strategy"] == "MARKET",
        "订单查询与签名意图不符"
    );
    let qty = Amount::from_wei(&scalar(&status["amountFilled"])?)?;
    ensure!(qty <= p.most(), "查询份额大于签名目标");
    Ok((scalar(&status["status"])?, qty))
}
fn fold(log: &Log, job: &Job, r: &mut Receipt) -> Result<()> {
    let fill = log.decode(&job.submission.market)?;
    ensure!(
        fill.hash == job.hash
            && fill.wallet == job.submission.plan.wallet
            && fill.side == job.intent.side
            && fill.dir == job.intent.dir
            && fill.taker,
        "本人成交证据不一致"
    );
    r.qty = r.qty.plus(fill.qty)?;
    r.cash = r.cash.plus(fill.cash)?;
    r.fee_asset = r.fee_asset.plus(fill.fee)?;
    let plan = &job.submission.plan;
    // Bound both cumulative spending and exchange rate by the signed integers.
    if plan.buy {
        ensure!(
            r.cash <= plan.maker && r.cash <= r.qty.ceil_ratio(plan.maker, plan.taker)?,
            "回执超过签名买入边界"
        );
    } else {
        ensure!(
            r.qty <= plan.maker && r.cash >= r.qty.ratio(plan.taker, plan.maker)?,
            "回执超过签名卖出边界"
        );
    }
    Ok(())
}
/// A finished sell that left shares the strategy meant to sell. Rounding the size to five
/// significant digits does not count: that rest stays in the position, or is written off
/// under 0.01 share. An order that did not fill, or a size cut by the book's depth, does.
fn missed_exit(status: Status, requested: Amount, sent: Amount) -> bool {
    status != Status::Filled || requested.saturating_sub(sent).0 >= size_step(requested)
}
/// `expected` is the most the order may fill and `least` the signed minimum. A sell gives
/// exactly its size. A buy spends its signed cost: the venue sizes it from that cost, a few
/// wei over the built size, and when the book moved within the slippage it gets fewer
/// shares, never fewer than the signed minimum. Either way it ends FILLED.
fn final_state(
    status: &str,
    remote: Amount,
    chain: Amount,
    expected: Amount,
    least: Amount,
) -> Result<Status> {
    ensure!(chain <= remote && remote <= expected, "回报与确认份额冲突");
    if chain != remote {
        return Ok(Status::Pending);
    }
    Ok(match status {
        "FILLED" if chain >= least && chain > ZERO => Status::Filled,
        "EXPIRED" | "INVALIDATED" | "CANCELLED" if chain > ZERO => Status::PartialCancelled,
        "EXPIRED" | "CANCELLED" => Status::Cancelled,
        "INVALIDATED" => Status::Failed,
        "OPEN" => Status::Pending,
        _ => bail!("未确认的订单状态"),
    })
}
impl Exchange {
    async fn evidence(&self, net: &Network, job: &Job) -> Result<Receipt> {
        let k = format!("proof:{}", job.hash);
        let key = k.clone();
        let mut e = net
            .db
            .run(move |c| Ok(db::get::<Evidence>(c, &key)?.unwrap_or_default()))
            .await?;
        let from = e
            .checkpoint
            .as_ref()
            .map_or(job.submission.from, |prev| prev.height);
        let Some(head) = net.db.run(|c| db::get::<Head>(c, "head")).await? else {
            bail!("尚无确认快照")
        };
        if let Some(prev) = &e.checkpoint
            && net.http.header(prev.height).await?.hash != prev.hash
        {
            net.reorg().await?;
            bail!("执行钱包确认高度重组")
        }
        if from >= head.height {
            return Ok(e.receipt);
        }
        let end = head.height.min(from + net.cfg.max_block_range);
        let last = net.http.header(end).await?;
        let rows = net
            .http
            .logs(
                from + 1,
                end,
                serde_json::json!(job.submission.plan.exchange),
                serde_json::json!([
                    *FILLED,
                    job.hash,
                    topic_address(&job.submission.plan.wallet)
                ]),
            )
            .await?;
        let mut logs = vec![];
        for mut l in rows {
            let (n, _) = l.order()?;
            ensure!(n > from && n <= end && !l.removed, "执行日志区块异常");
            let h = net.http.header(n).await?;
            if !l
                .block_hash
                .as_ref()
                .is_some_and(|s| s.eq_ignore_ascii_case(&h.hash))
            {
                net.reorg().await?;
                bail!("执行日志重组")
            }
            l.block_timestamp = Some(format!("0x{:x}", h.time / 1000));
            logs.push(l);
        }
        if net.http.header(end).await?.hash != last.hash
            || (end == head.height && head.hash != last.hash)
        {
            net.reorg().await?;
            bail!("执行确认高度变化")
        }
        let sub = job.submission.clone();
        let hash = job.hash.clone();
        let intent = job.intent.clone();
        net.db
            .atomic(move |c| {
                let j = Job {
                    hash,
                    submission: sub,
                    intent,
                    send: false,
                };
                for row in logs {
                    if db::raw(c, "own", &row.id()?, now(), &row)? {
                        fold(&row, &j, &mut e.receipt)?;
                    }
                }
                let height = last.height;
                e.checkpoint = Some(last);
                db::put(c, &k, &e)?;
                // The wallet check reads shares at one block. A fill credited from a
                // later block is not in that reading yet: see `store_snapshot`.
                let mark = format!("proof_height:{}", j.intent.market);
                if db::get::<u64>(c, &mark)?.is_none_or(|n| n < height) {
                    db::put(c, &mark, &height)?;
                }
                Ok(e.receipt)
            })
            .await
    }
    async fn unknown(&self, net: &Network, h: &str) -> Result<()> {
        let key = h.to_owned();
        let cfg = net.cfg.clone();
        net.db
            .atomic(move |c| {
                let i = Intent::by_hash(c, &key)?.context("缺少未决订单")?;
                if i.status == Status::Pending {
                    orders::reconcile(c, &cfg, &key, Status::Unknown, i.filled, now())?;
                }
                Ok(())
            })
            .await
    }
    async fn current_market(net: &Network, j: &Job) -> bool {
        let t = now();
        let cache = net.cache.read().await;
        let Some(m) = cache.markets.get(&j.intent.market) else {
            return false;
        };
        let mut terms = j.submission.market.clone();
        // valid_until is not serialized. Only fresh venue state may extend it.
        terms.valid_until = m.valid_until;
        if m != &terms || t > m.valid_until || !(m.start..m.end).contains(&t) {
            return false;
        }
        let Some(book) = cache.books.get(&m.id) else {
            return false;
        };
        if !(-CLOCK_SKEW_MS..=net.cfg.book_age).contains(&(t - book.time)) {
            return false;
        }
        let p = &j.submission.plan;
        let Ok(levels) = book.levels(j.intent.dir, j.intent.side) else {
            return false;
        };
        let mut left = p.amount;
        for (price, size) in levels {
            if !price.0.is_multiple_of(m.tick()) {
                return false;
            }
            let within = if p.buy {
                p.taker.cost(price).is_ok_and(|n| n <= p.maker) && price <= j.intent.limit
            } else {
                p.maker.ceil_ratio(price, ONE).is_ok_and(|n| n >= p.taker)
                    && price >= j.intent.limit
            };
            if !within {
                return false;
            }
            left = left.saturating_sub(size);
            if left == ZERO {
                return true;
            }
        }
        false
    }
    async fn dispatch(&self, net: &Network, j: &Job) -> Result<()> {
        ensure!(j.send, "无发送资格");
        // Authentication can involve two network round trips. Recheck controls, book,
        // market terms and the durable reservation *after* authentication and before signing.
        let session = self.api.jwt().await;
        let fresh = session.is_ok() && Self::current_market(net, j).await;
        let hash = j.hash.clone();
        let sub = j.submission.clone();
        let cfg = net.cfg.clone();
        let transmit = net
            .db
            .urgent(move |c| {
                let t = now();
                let intent = Intent::by_hash(c, &hash)?.context("缺少发送记录")?;
                let key = format!("transmit:{hash}");
                if intent.status != Status::Pending || db::get::<i64>(c, &key)?.is_some() {
                    return Ok(false);
                }
                if !fresh || !allowed(c, &intent, &sub, t)? || !db::flag(c, "funds_ready")? {
                    orders::reconcile(c, &cfg, &hash, Status::Cancelled, Receipt::default(), t)?;
                    db::pause(c, &hash, "签名前保护检查未通过，未提交订单")?;
                    return Ok(false);
                }
                // Commit the once-only send marker *before* the request. A crashed
                // worker leaves an unknown order to investigate, never one to send again.
                let k = format!("job:{hash}");
                let mut stored = db::get::<Submission>(c, &k)?.context("缺少订单意图")?;
                stored.attempted = Some(t);
                db::put(c, &k, &stored)?;
                db::put(c, &key, &t)?;
                db::put(c, "funds_ready", &false)?;
                Ok(true)
            })
            .await?;
        if !transmit {
            return Ok(());
        }
        let hash = j.hash.clone();
        let started = Instant::now();
        let result = self
            .api
            .submit(&j.submission.plan, j.submission.expires, &session?)
            .await;
        let elapsed = started.elapsed().as_micros() as i64;
        let locked = result.as_ref().ok().copied().flatten();
        net.db
            .atomic(move |c| {
                c.execute(
                    "UPDATE decisions SET submit_us=? WHERE intent=?",
                    params![elapsed, hash],
                )?;
                let k = format!("job:{hash}");
                if let Some(until) = locked
                    && let Some(mut sub) = db::get::<Submission>(c, &k)?
                {
                    sub.locked_until = Some(until);
                    db::put(c, &k, &sub)?;
                }
                Ok(())
            })
            .await?;
        if let Err(e) = &result {
            match e.downcast_ref::<NotSent>() {
                Some(why) => self.not_sent(net, &j.hash, why.0).await?,
                None => self.unknown(net, &j.hash).await?,
            }
        }
        result.map(|_| ())
    }
    /// Nothing of the order left this process, so the venue cannot hold or fill it.
    async fn not_sent(&self, net: &Network, h: &str, why: &'static str) -> Result<()> {
        let key = h.to_owned();
        let cfg = net.cfg.clone();
        net.db
            .atomic(move |c| {
                let i = Intent::by_hash(c, &key)?.context("缺少未决订单")?;
                if i.status == Status::Pending {
                    let t = now();
                    orders::reconcile(c, &cfg, &key, Status::Cancelled, Receipt::default(), t)?;
                    let leader = crate::monitor::display_name(c, &i.leader)?;
                    let action = if i.side == Side::Buy {
                        "未买上，"
                    } else {
                        ""
                    };
                    db::pause(
                        c,
                        &key,
                        &format!(
                            "市场 {} · 跟随 {leader} · {}{} · {action}订单未发出（{why}），已作废",
                            i.market,
                            i.side.cn(),
                            i.dir.cn()
                        ),
                    )?;
                }
                Ok(())
            })
            .await?;
        self.recheck.notify_one();
        Ok(())
    }
    /// The venue gives no answer for this order: it never received it, dropped it without
    /// a record, or is down. The signed expiration bounds every fill on chain, so once the
    /// canonical checkpoint lies past it, the chain logs are the complete receipt. Only an
    /// order without any fill is settled this way. Anything else stays unknown.
    async fn unanswered(&self, net: &Network, job: &Job, error: anyhow::Error) -> Result<()> {
        let r = self.evidence(net, job).await?;
        let hash = job.hash.clone();
        let expiration = job.submission.plan.expiration;
        let cfg = net.cfg.clone();
        let settled = net
            .db
            .atomic(move |c| {
                let proof = db::get::<Evidence>(c, &format!("proof:{hash}"))?;
                let past = proof
                    .and_then(|e| e.checkpoint)
                    .is_some_and(|h| h.time / 1000 > expiration + EXPIRY_MARGIN_S);
                let current = Intent::by_hash(c, &hash)?.context("订单丢失")?;
                if !past
                    || r != Receipt::default()
                    || !matches!(current.status, Status::Pending | Status::Unknown)
                {
                    return Ok(false);
                }
                let t = now();
                orders::reconcile(c, &cfg, &hash, Status::Cancelled, r, t)?;
                db::put(c, "funds_ready", &false)?;
                if current.side == Side::Sell {
                    db::pause(
                        c,
                        &format!("dust:{hash}"),
                        "退出订单未成交，已暂停开仓，请核对剩余持仓",
                    )?;
                }
                let portfolio = Portfolio::load(c, &cfg, t)?;
                let leader = crate::monitor::display_name(c, &current.leader)?;
                let action = if current.side == Side::Buy {
                    "未买上，"
                } else {
                    ""
                };
                db::emit(
                    c,
                    &format!("receipt:{hash}:expired"),
                    "本人订单核对",
                    t,
                    &format!(
                        "市场 {} · 跟随 {leader} · {}{} · {action}交易所查不到此订单，签名已过期且链上没有成交，已作废\n订单 {hash}\n{}",
                        current.market,
                        current.side.cn(),
                        current.dir.cn(),
                        portfolio.summary()
                    ),
                )?;
                Ok(true)
            })
            .await?;
        if !settled {
            return Err(error);
        }
        self.recheck.notify_one();
        Ok(())
    }
    async fn poll(&self, net: &Network, job: &Job) -> Result<()> {
        let lookup = match self.api.lookup(&job.hash).await {
            Ok(v) => v,
            Err(e) => return self.unanswered(net, job, e).await,
        };
        let (state, remote) = verify_lookup(&lookup, job)?;
        let hash = job.hash.clone();
        let cfg = net.cfg.clone();
        let attempted = job.submission.attempted.context("未调度订单")?;
        let mut cancel_err = None;
        if state == "OPEN"
            && !job.submission.cancel_requested
            && rests(attempted, job.submission.locked_until, now())
        {
            // A resting MARKET is unexpected even while running. Never cancel unrelated orders.
            // Pause opening before attempting cancel, and only record cancel_requested once the
            // venue accepts the cancel so a network error is retried on the next poll.
            let key = format!("job:{hash}");
            let need_cancel = net
                .db
                .atomic(move |c| {
                    let sub = db::get::<Submission>(c, &key)?.context("无原始意图")?;
                    if sub.cancel_requested {
                        return Ok(false);
                    }
                    db::pause(c, &key, "保护性市价单仍在挂单，已请求移除并继续核对")?;
                    Ok(true)
                })
                .await?;
            if need_cancel {
                match self.api.cancel_owned(&job.submission.plan).await {
                    Ok(()) => {
                        let key = format!("job:{hash}");
                        net.db
                            .atomic(move |c| {
                                let mut sub =
                                    db::get::<Submission>(c, &key)?.context("无原始意图")?;
                                if !sub.cancel_requested {
                                    sub.cancel_requested = true;
                                    db::put(c, &key, &sub)?;
                                }
                                Ok(())
                            })
                            .await?;
                    }
                    Err(e) => {
                        // Keep cancel_requested false so the next poll retries cancellation,
                        // while still reconciling on-chain fills into the ledger right now.
                        cancel_err = Some(e);
                    }
                }
            }
        }
        let r = self.evidence(net, job).await?;
        let p = &job.submission.plan;
        let least = if p.buy { p.taker } else { p.amount };
        let mut result = final_state(&state, remote, r.qty, p.most(), least)?;
        let t = now();
        // A terminal response may arrive while the last fills are still awaiting
        // confirmations. Require the same status and quantity on a subsequent
        // lookup, plus a canonical checkpoint newer than the first observation.
        let key = format!("terminal:{hash}");
        if matches!(
            result,
            Status::Cancelled | Status::Failed | Status::PartialCancelled
        ) {
            let proof = format!("proof:{hash}");
            let stable = net
                .db
                .atomic(move |c| {
                    if let Some((old, qty, first)) = db::get::<(String, Amount, i64)>(c, &key)?
                        && old == state
                        && qty == remote
                    {
                        let evidence = db::get::<Evidence>(c, &proof)?.unwrap_or_default();
                        return Ok(evidence.checkpoint.is_some_and(|h| h.time > first));
                    }
                    db::put(c, &key, &(state, remote, t))?;
                    Ok(false)
                })
                .await?;
            if !stable {
                result = Status::Pending;
            }
        } else {
            net.db
                .atomic(move |c| {
                    c.execute("DELETE FROM kv WHERE key=?", [key])?;
                    Ok(())
                })
                .await?;
        }
        if result == Status::Pending && t - attempted > cfg.reconcile_ms {
            self.unknown(net, &hash).await?;
        }
        let expected = job.submission.plan.clone();
        let terminal = net.db.atomic(move |c|{
            let current=Intent::by_hash(c,&hash)?.context("订单丢失")?;
            let status=if current.status==Status::Unknown && result==Status::Pending{Status::Unknown}else{result};
            if status==current.status && r==current.filled{return Ok(false)}
            let delta=orders::reconcile(c,&cfg,&hash,status,r.clone(),t)?;
            if !matches!(status,Status::Pending|Status::Unknown){
                let sent = db::get::<i64>(c, &format!("transmit:{hash}"))?.unwrap_or(attempted);
                c.execute("UPDATE decisions SET fill_us=max(0,?-coalesce(submit_us,0)) WHERE intent=?",params![(t-sent).max(0)*1000,hash])?;
                db::put(c,"funds_ready",&false)?;
                if current.side==Side::Sell && missed_exit(status,current.requested,expected.amount){
                    db::pause(c,&format!("dust:{hash}"),"退出没有全部成交，已暂停开仓，请核对剩余持仓")?;
                }
            }
            let portfolio=Portfolio::load(c,&cfg,t)?;
            let leader = crate::monitor::display_name(c, &current.leader)?;
            let label = status_cn(status, expected.buy);
            db::emit(c,&format!("receipt:{hash}:{status:?}:{}",r.qty.0),"本人订单核对",t,
                &format!("市场 {} · 跟随 {leader} · {}{} · {label}\n订单 {hash}\n本次 {delta} 份，累计 {} 份，{} U，费用 {} {}\n{}",
                    current.market,current.side.cn(),current.dir.cn(),r.qty,r.cash,r.fee_asset,if expected.buy{"份"}else{"U"},portfolio.summary()))?;
            Ok(!matches!(status,Status::Pending|Status::Unknown))
        }).await?;
        if terminal {
            // Opening waits for a wallet check after every order. Check now, not in 3 s.
            self.recheck.notify_one();
        } else if let Some(e) = cancel_err {
            return Err(e);
        }
        Ok(())
    }
    pub(super) async fn orders(&self, net: &Network) -> Result<()> {
        loop {
            let cfg = Arc::clone(&net.cfg);
            // Most 2s ticks find nothing open. Check the partial index read-only before taking
            // an IMMEDIATE write lock on the priority lane.
            let job = net
                .db
                .urgent_run(move |c| {
                    let has_open: bool = c
                        .prepare_cached(
                            "SELECT EXISTS(SELECT 1 FROM intents WHERE status IN ('UNKNOWN','PENDING'))",
                        )?
                        .query_row([], |r| r.get(0))?;
                    if !has_open {
                        return Ok(None);
                    }
                    db::write(c, |tx| claim(tx, &cfg, now()))
                })
                .await?;
            if let Some(j) = job {
                let result = if j.send {
                    self.dispatch(net, &j).await
                } else {
                    self.poll(net, &j).await
                };
                if result.is_err() && gives_up(&j, now(), net.cfg.reconcile_ms) {
                    self.unknown(net, &j.hash).await?;
                }
                net.health("本人订单检查", result.is_ok()).await?;
                tokio::select! {_=self.wake.notified()=>{},_=sleep(Duration::from_millis(net.cfg.poll_ms))=>{}}
            } else {
                tokio::select! {_=self.wake.notified()=>{},_=sleep(Duration::from_secs(2))=>{}}
            }
        }
    }
}

#[cfg(test)]
mod tests;
