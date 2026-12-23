//! Optional execution module. Neither compilation nor authentication enables it by itself.
//! Only market orders with signed protection. No allowance grants, chain writes or transfers.
mod preflight;
mod reconcile;
mod signing;
mod venue;

use super::{Network, backoff, socket};
use crate::{
    config::{Config, Watchlist, read_json},
    db,
    engine::{Engine, Observation, PendingExit},
    orders::{Intent, Portfolio},
    protocol::Market,
    risk::Risk,
    units::{Amount, CLOCK_SKEW_MS, ONE, ZERO, address, now},
};
use anyhow::{Context, Result, bail, ensure};
use rusqlite::Connection;
use serde::{Deserialize, Serialize};
use serde_json::json;
use signing::{Plan, Signer};
use std::{env, path::PathBuf, sync::Arc, time::Duration};
use tokio::{sync::Notify, time::timeout};
use venue::Venue;

/// Independent file, no serde defaults and no fallback to paper allocations.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Limits {
    /// Kept optional for backwards compatibility with existing risk.json files;
    /// live trading spends directly from the execution wallet's on-chain USDT balance.
    #[serde(default)]
    capital: Amount,
    max_order: Amount,
    max_market: Amount,
    max_markets: usize,
    loss: Amount,
    trigger: Amount,
    fixed: Amount,
    ratio: Amount,
    chase: Amount,
    max_price: Amount,
    sell_slip: Amount,
    expiry: i64,
    book_age: i64,
    cutoff: i64,
    reversals: u32,
    window_ms: i64,
    sell_batch_ms: u64,
    confirmations: usize,
    confirm_ms: i64,
}
impl Limits {
    fn apply(self, c: &mut Config) -> Result<()> {
        ensure!(
            self.trigger > ZERO
                && self.max_order > ZERO
                && self.max_market > ZERO
                && self.max_markets > 0
                && self.loss > ZERO
                && self.max_price > ZERO
                && self.max_price <= ONE
                && self.chase < ONE
                && self.sell_slip < ONE
                && self.ratio <= ONE
                && (self.fixed > ZERO || self.ratio > ZERO)
                && (self.ratio > ZERO || self.fixed <= self.max_order)
                && (1..=12).contains(&self.confirmations)
                && [self.expiry, self.book_age, self.window_ms, self.confirm_ms]
                    .into_iter()
                    .all(|n| (1..c.seconds * 1000).contains(&n))
                && self.sell_batch_ms <= 250
                && (self.sell_batch_ms as i64) < self.expiry
                && (0..c.seconds * 1000).contains(&self.cutoff),
            "独立实盘风控参数无效"
        );
        c.cash = self.capital;
        c.max_order = self.max_order;
        c.max_market = self.max_market;
        c.max_markets = self.max_markets;
        c.loss = self.loss;
        c.trigger = self.trigger;
        c.fixed = self.fixed;
        c.ratio = self.ratio;
        c.chase = self.chase;
        c.max_price = self.max_price;
        c.sell_slip = self.sell_slip;
        c.expiry = self.expiry;
        c.book_age = self.book_age;
        c.cutoff = self.cutoff;
        c.reversals = self.reversals;
        c.window_ms = self.window_ms;
        c.sell_batch_ms = self.sell_batch_ms;
        c.confirmations = self.confirmations;
        c.confirm_ms = self.confirm_ms;
        Ok(())
    }
}
/// The signer for `wallet`: EXECUTION_KIND names the wallet type and EXECUTION_KEY_FILE
/// the protected key file.
fn signer(wallet: &str) -> Result<Signer> {
    let smart = match env::var("EXECUTION_KIND").as_deref() {
        Ok("eoa") => false,
        Ok("predict") => true,
        _ => bail!("须明确指定 eoa 或 predict"),
    };
    let path = env::var_os("EXECUTION_KEY_FILE").context("仅支持本地受保护的执行密钥文件")?;
    Signer::load(&PathBuf::from(path), wallet, smart)
}
pub use preflight::PreflightContext;
pub use reconcile::settle;

/// `live-check`: what the resident process checks before trading, once, as a report.
pub async fn check(cfg: &Config, w: &Watchlist, wallet: &str) -> Result<serde_json::Value> {
    check_with_context(cfg, w, wallet, PreflightContext::default()).await
}
pub async fn check_with(
    cfg: &Config,
    w: &Watchlist,
    wallet: &str,
    has_open_positions: bool,
) -> Result<serde_json::Value> {
    check_with_context(
        cfg,
        w,
        wallet,
        PreflightContext {
            has_open_positions,
            ..Default::default()
        },
    )
    .await
}
pub async fn check_with_context(
    cfg: &Config,
    w: &Watchlist,
    wallet: &str,
    ctx: PreflightContext,
) -> Result<serde_json::Value> {
    let signer = signer(wallet)?;
    ensure!(
        !w.seeds().contains(&signer.owner),
        "不能使用目标账号作为签名者"
    );
    preflight::check_with_context(cfg, signer, ctx).await
}
pub fn configure(c: &mut Config, w: &Watchlist) -> Result<String> {
    ensure!(
        env::var("MODE").as_deref() == Ok("live") && env::var("FEED").as_deref() == Ok("network"),
        "实盘不接受离线输入"
    );
    let wallet = address(&env::var("EXECUTION_ADDRESS").context("未指定执行地址")?)?;
    ensure!(
        env::var("LIVE_CONFIRM").ok() == Some(format!("I_ACCEPT_REAL_ORDERS_FOR_{wallet}")),
        "缺少与本人钱包绑定的本地二次确认"
    );
    ensure!(
        !w.live_allowlist.is_empty()
            && !w.seeds().contains(&wallet)
            && !c.blocked.contains(&wallet)
            && !crate::config::EXCLUDED.contains(&wallet.as_str())
            && !crate::config::EXCHANGES.contains(&wallet.as_str())
            && w.live_allowlist
                .iter()
                .all(|a| !c.own.contains(a) && !c.blocked.contains(a)),
        "执行地址、观察名单或排除名单冲突"
    );
    // These come from the shared config.json, which updates pull in without review.
    ensure!(
        c.blocks >= 2 && c.reconcile_ms <= 120_000,
        "实盘要求至少 2 个确认区块，订单核对时限不超过 120 秒"
    );
    let limits: Limits = read_json(env::var("LIVE_RISK_FILE").context("缺少独立实盘风控文件")?)?;
    limits.apply(c)?;
    c.own.push(wallet.clone());
    Ok(wallet)
}

#[derive(Clone, Serialize, Deserialize)]
struct State {
    time: i64,
    height: u64,
    cash: Amount,
    allowance: Amount,
    can_sell: bool,
    up: Amount,
    down: Amount,
    nonce: String,
    orders_clear: bool,
}
#[derive(Clone, Serialize, Deserialize)]
struct RequoteContext {
    fill: crate::protocol::Fill,
    total_cash: Amount,
    total_qty: Amount,
    vwap: Amount,
    observed_ms: i64,
}
#[derive(Clone, Serialize, Deserialize)]
struct Submission {
    plan: Plan,
    market: Market,
    from: u64,
    created: i64,
    expires: i64,
    attempted: Option<i64>,
    cancel_requested: bool,
    /// The venue's `removalLockedUntil` for the order. On a market with a speed bump a new
    /// order waits until then before it can match, and shows as open meanwhile.
    #[serde(default)]
    locked_until: Option<i64>,
    /// Original signal context for bounded safe re-quote when a primary BUY ends strictly zero-fill EXPIRED/CANCELLED.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    requote: Option<RequoteContext>,
    /// Execution lease owner ID at reservation time; re-verified before signing/sending (C03/A03).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    lease_id: Option<String>,
    /// Target wallet's net shares in `(market, leader, dir)` at reservation time so pre-send
    /// recheck can abort BUY if the target sold or went flat while awaiting JWT/submit (A03).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    target_qty_at_reserve: Option<Amount>,
    /// The exit a sale is for. It goes back into the queue when the order never left.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    exit: Option<PendingExit>,
}
pub(crate) struct Exchange {
    api: Venue,
    wake: Notify,
    /// Asks the wallet check to run now, after an order has settled.
    recheck: Notify,
    /// Execution lease owner ID for pre-send / pre-cancel verification (C03).
    lease_id: Option<String>,
    /// True in `--reconcile-only` mode: skips all order submission AND `cancel_owned` mutations (C03).
    reconcile_only: bool,
}
impl Exchange {
    /// This runs in the same SQLite transaction as consuming the signal.
    /// The signer stays outside the transaction. Only unsigned fields and a real hash are durable.
    pub(crate) fn reserve(
        &self,
        c: &Connection,
        cfg: &Config,
        ob: &Observation<'_>,
        i: &mut Intent,
    ) -> Result<bool> {
        self.reserve_inner(c, cfg, ob, i, None)
    }

    /// Asks for a wallet check now instead of at the next turn. For an exit that waits
    /// for one.
    pub(crate) fn recheck_wallet(&self) {
        self.recheck.notify_one();
    }

    /// `reserve` for a sale that belongs to the exit `pe`. `deadline` is the end of the
    /// exit's time when it has waited: its signal is then older than one that is followed
    /// at once may be.
    pub(crate) fn reserve_exit(
        &self,
        c: &Connection,
        cfg: &Config,
        ob: &Observation<'_>,
        i: &mut Intent,
        pe: &PendingExit,
        deadline: Option<i64>,
    ) -> Result<bool> {
        self.reserve_inner(c, cfg, ob, i, Some((pe, deadline)))
    }

    fn reserve_inner(
        &self,
        c: &Connection,
        cfg: &Config,
        ob: &Observation<'_>,
        i: &mut Intent,
        exit: Option<(&PendingExit, Option<i64>)>,
    ) -> Result<bool> {
        let market = ob.market;
        let buy = i.side == crate::protocol::Side::Buy;
        let Some(state) = db::get::<State>(c, &format!("funds:{}", i.market))? else {
            return Ok(false);
        };
        let lease_ok = match self.lease_id.as_deref() {
            Some(lid) => db::verify_exec_lease(c, lid, ob.now)?,
            None => true,
        };
        let can_act = !self.reconcile_only
            && lease_ok
            && db::flag(c, "live")?
            && !db::flag(c, "reconcile_only")?
            && db::flag(c, "wallet_ready")?
            && !db::flag(c, "reorg")?
            && (-CLOCK_SKEW_MS..=cfg.reconcile_ms.min(10000)).contains(&(ob.now - state.time))
            && if buy {
                db::flag(c, "funds_ready")? && !db::pending(c, None)? && state.orders_clear
            } else {
                // Protective exits must not be blocked by an unrelated manual order or another market's order.
                !db::pending(c, Some(&i.market))?
            };
        if !can_act {
            return Ok(false);
        }
        let plan = match Plan::create(
            i,
            market,
            ob.book.context("盘口缺失")?,
            &self.api.signer.wallet,
            &state.nonce,
            ob.now,
        ) {
            Ok(v) => v,
            Err(_) => return Ok(false),
        };
        let risk = Risk::load(c, cfg)?;
        let portfolio = Portfolio::load(c, cfg, ob.now)?;
        if plan.buy {
            if i.shrunk && risk.dynamic_shrink {
                let min_fill = risk.effective_min_fill_ratio();
                let rules_now = crate::risk::wallet_rules(c)?;
                let (pending_total, _, _) = crate::orders::pending_buy_exposure_all(c)?;
                let free_cash = portfolio.cash.saturating_sub(pending_total);
                let (mut orig_budget, share_cap, _) = risk.budget_for_wallet(
                    i.target_cash.unwrap_or(ob.fill.cash),
                    i.target_qty,
                    i.limit,
                    free_cash,
                    rules_now.get(&i.leader),
                )?;
                if i.is_add && risk.add_max_order > ZERO {
                    orig_budget = orig_budget.min(risk.add_max_order);
                }
                if ob.now < market.start && risk.pre_round_max_order > ZERO {
                    orig_budget = orig_budget.min(risk.pre_round_max_order);
                }
                let eff_share_cap = i.net_planned_delta.or(share_cap);
                let min_cash = orig_budget.cost(min_fill)?;
                let ratio_ok = match eff_share_cap {
                    Some(cap) if cap > ZERO => {
                        plan.amount >= cap.cost(min_fill)? || plan.maker >= min_cash
                    }
                    _ => plan.maker >= min_cash,
                };
                if !ratio_ok || plan.maker < market.min_value || plan.amount < market.min_qty {
                    return Ok(false);
                }
            }
            // Predict v2 holds `makerAmount + getPredictMaxFee(...)` on BUY creation.
            let max_fee = if market.protocol == crate::protocol::Protocol::Predict {
                crate::protocol::predict_max_fee(market, plan.maker, plan.taker)?
            } else {
                ZERO
            };
            let required_cash = plan.maker.plus(max_fee)?;
            if state.cash < required_cash
                || state.allowance < required_cash
                || !state.can_sell
                || portfolio
                    .check_open_with_fee(c, &risk, &i.market, i.requested, max_fee)?
                    .is_some()
            {
                return Ok(false);
            }
            // Enforce per-wallet max_market, max_open_cost, and daily_loss caps with the exact
            // same `max_fee` hold so Predict v2 fee reserves can never push exposure over cap (A09/R07).
            let rules = crate::risk::wallet_rules(c)?;
            if let Some(rule) = rules.get(&i.leader) {
                let mut cached_pending_w: Option<Amount> = None;
                let mut get_pending_w = || -> Result<Amount> {
                    if let Some(v) = cached_pending_w {
                        return Ok(v);
                    }
                    let (_, _, pending_by_wallet) = crate::orders::pending_buy_exposure_all(c)?;
                    let v = pending_by_wallet.get(&i.leader).copied().unwrap_or(ZERO);
                    cached_pending_w = Some(v);
                    Ok(v)
                };
                let reserved_cost = required_cash.max(i.requested.plus(max_fee)?);
                if let Some(cap) = rule.max_market {
                    let spent = portfolio
                        .position_for(c, &i.market, &i.leader)?
                        .map_or(ZERO, |(_, p)| p.spent);
                    let pending_mw = crate::orders::pending_buy_exposure_for_market_wallet(
                        c, &i.market, &i.leader,
                    )?;
                    if spent.plus(pending_mw)?.plus(reserved_cost)? > cap {
                        return Ok(false);
                    }
                }
                if let Some(cap) = rule.max_open_cost {
                    let open_basis = portfolio
                        .positions
                        .values()
                        .filter(|p| p.qty >= crate::protocol::MIN_SHARES && p.leader == i.leader)
                        .try_fold(ZERO, |acc, p| acc.plus(p.basis))?;
                    let pending_w = get_pending_w()?;
                    if open_basis.plus(pending_w)?.plus(reserved_cost)? > cap {
                        return Ok(false);
                    }
                }
                if let Some(cap) = rule.daily_loss {
                    let streaks = crate::risk::StreakState::load(c, ob.now)?;
                    let today_loss = streaks
                        .wallet_daily_loss
                        .get(&i.leader)
                        .copied()
                        .unwrap_or(ZERO);
                    let pending_w = get_pending_w()?;
                    let today_day = crate::units::beijing_day(ob.now);
                    let wallet_open_risk = portfolio
                        .positions
                        .iter()
                        .filter(|(_, p)| {
                            p.qty >= crate::protocol::MIN_SHARES && p.leader == i.leader
                        })
                        .try_fold(ZERO, |acc, (pk, p)| {
                            acc.plus(crate::orders::wallet_open_risk_for_day(
                                c, pk, p, today_day,
                            )?)
                        })?
                        .plus(pending_w)?;
                    if today_loss.plus(wallet_open_risk)?.plus(reserved_cost)? > cap {
                        return Ok(false);
                    }
                }
            }
            i.fee_hold = max_fee;
            i.pre_buy_shares = if i.dir == crate::protocol::Direction::U {
                state.up
            } else {
                state.down
            };
        } else {
            let available = if i.dir == crate::protocol::Direction::U {
                state.up
            } else {
                state.down
            };
            let Some((_, pos)) = portfolio.find_open_for(&i.market, &i.leader) else {
                return Ok(false);
            };
            let (tot_u, tot_d) = portfolio.market_dir_totals(&i.market);
            let need_all = if i.dir == crate::protocol::Direction::U {
                tot_u
            } else {
                tot_d
            };
            if !state.can_sell
                || available < need_all
                || pos.qty < plan.amount
                || pos.dir != i.dir
                || pos.leader != i.leader
            {
                return Ok(false);
            }
        }
        let eff_cutoff = if plan.buy {
            if i.is_add && risk.add_cutoff_ms > 0 {
                cfg.cutoff.max(i64::from(risk.add_cutoff_ms))
            } else {
                cfg.cutoff
            }
        } else {
            0
        };
        let signal_expiry = match exit {
            Some((_, Some(deadline))) if !plan.buy => {
                ob.now.saturating_add(cfg.expiry).min(deadline)
            }
            _ => ob.fill.time.saturating_add(cfg.expiry),
        };
        let expiry = signal_expiry
            .min(market.valid_until)
            .min(market.end - 1 - eff_cutoff)
            .min(ob.book.unwrap().time + cfg.book_age);
        if expiry < ob.now {
            return Ok(false);
        }
        i.hash = plan.hash()?;
        i.expected.qty = plan.amount;
        i.expected.avg = plan.price;
        i.fee_in_cash = market.protocol == crate::protocol::Protocol::Predict || !plan.buy;
        i.shares = plan
            .buy
            .then(|| (plan.taker, plan.max_shares(market.tick())));
        i.slippage = plan.price.diff(i.vwap);
        if !i.reserve(c)? {
            return Ok(false);
        }
        let target_qty_at_reserve = if plan.buy {
            Some(
                db::get::<crate::engine::Target>(c, &format!("target:{}:{}", i.market, i.leader))?
                    .unwrap_or_default()
                    .get(i.dir),
            )
        } else {
            None
        };
        let requote = (plan.buy && i.requote_attempt == 0).then(|| RequoteContext {
            fill: ob.fill.clone(),
            total_cash: i.target_cash.unwrap_or(ob.fill.cash),
            total_qty: i.target_qty,
            vwap: i.vwap,
            observed_ms: ob.observed,
        });
        let job = Submission {
            plan,
            market: market.clone(),
            from: state.height,
            created: ob.now,
            expires: expiry,
            attempted: None,
            cancel_requested: false,
            locked_until: None,
            requote,
            lease_id: self.lease_id.clone(),
            target_qty_at_reserve,
            exit: exit.map(|(pe, _)| pe.clone()),
        };
        db::put(c, &format!("job:{}", i.hash), &job)?;
        self.wake.notify_one();
        Ok(true)
    }
    async fn event_session(&self, net: &Network) -> Result<()> {
        let s = self.api.jwt().await?;
        let mut ws = net.http.predict_socket().await?;
        let topic = format!("predictWalletEvents/{}", s.token.as_str());
        socket::send(
            &mut ws,
            json!({"method":"subscribe","requestId":1,"params":[topic]}),
        )
        .await?;
        let ack = timeout(Duration::from_secs(8), socket::next(&mut ws)).await??;
        ensure!(
            (ack["requestId"] == 1 && ack["success"] == true) || ack["topic"] == topic,
            "钱包订阅未确认"
        );
        net.db.atomic(|c| db::put(c, "wallet_ready", &true)).await?;
        net.health("执行钱包 WS", true).await?;
        self.wake.notify_one();
        loop {
            let remaining = s.expires - now() - 44000;
            if remaining <= 0 {
                return Ok(());
            }
            let end = Duration::from_millis(remaining.min(86_400_000) as u64);
            match timeout(end, socket::next(&mut ws)).await {
                Ok(v) => {
                    let event = v?;
                    if event["topic"] == topic {
                        // Wallet updates only wake the reconciler. Confirmations require canonical chain evidence.
                        self.wake.notify_one();
                    }
                }
                Err(_) => return Ok(()),
            }
        }
    }
    async fn events(&self, net: &Network) -> Result<()> {
        let mut n = 0;
        loop {
            match self.event_session(net).await {
                Ok(()) => {
                    // Planned token rotation (44 s before expiry): reconnect seamlessly without
                    // dropping `wallet_ready` unless the reconnect itself fails.
                    n = 0;
                }
                Err(e) => {
                    net.db
                        .atomic(|c| db::put(c, "wallet_ready", &false))
                        .await?;
                    net.health_of("执行钱包 WS", Err(format!("{e:#}"))).await?;
                    backoff(&mut n).await;
                }
            }
        }
    }
    async fn run(&self, net: &Network) -> Result<()> {
        self.verify_owner(&net.http).await?;
        let wallet = self.api.signer.wallet.clone();
        let owner = self.api.signer.owner.clone();
        net.db
            .atomic(move |c| {
                ensure!(
                    db::get::<String>(c, "executor")?.is_none_or(|x| x == wallet),
                    "实盘数据库绑定了其他执行地址"
                );
                db::put(c, "executor", &wallet)?;
                db::put(c, "signer_owner", &owner)?;
                db::put(c, "funds_ready", &false)?;
                db::put(c, "wallet_ready", &false)?;
                db::put(c, "live", &true)?;
                // A process cannot have sent an intent for which no dispatch marker was committed.
                // Never dispatch an old signal, even if its timestamp still looks fresh.
                let mut q =
                    c.prepare("SELECT hash FROM intents WHERE status IN ('UNKNOWN','PENDING')")?;
                let pending = q
                    .query_map([], |r| r.get::<_, String>(0))?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                for h in pending {
                    let k = format!("job:{h}");
                    let mut j = db::get::<Submission>(c, &k)?.context("未决订单缺少签名参数")?;
                    if j.attempted.is_none() {
                        j.expires = 0;
                        db::put(c, &k, &j)?;
                    }
                }
                Ok(())
            })
            .await?;
        tokio::try_join!(self.events(net), self.balances(net), self.orders(net))?;
        Ok(())
    }
}

impl Network {
    pub fn attach_exchange(&mut self, wallet: &str) -> Result<()> {
        self.attach_exchange_with_lease(wallet, None, false)
    }
    pub fn attach_exchange_with_lease(
        &mut self,
        wallet: &str,
        lease_id: Option<String>,
        reconcile_only: bool,
    ) -> Result<()> {
        ensure!(
            self.http.has_api() && !self.watch.live_allowlist.is_empty(),
            "未配置认证或实盘白名单"
        );
        let signer = signer(wallet)?;
        ensure!(
            !self.watch.seeds().contains(&signer.owner),
            "不能使用目标账号作为签名者"
        );
        let mut cfg = self.cfg.as_ref().clone();
        cfg.own.push(signer.owner.clone());
        self.cfg = Arc::new(cfg);
        let exchange = Arc::new(Exchange {
            api: Venue::new(signer)?,
            wake: Notify::new(),
            recheck: Notify::new(),
            lease_id,
            reconcile_only,
        });
        self.engine = Arc::new(Engine::execution(&self.cfg, &self.watch, exchange));
        Ok(())
    }
    pub(super) async fn venue_loop(&self) -> Result<()> {
        if let Some(exchange) = &self.engine.exchange {
            exchange.run(self).await
        } else {
            std::future::pending().await
        }
    }
}

#[cfg(test)]
mod limits {
    use super::*;

    /// `live.sh setup` copies this file when no risk file exists yet.
    #[test]
    fn the_starting_risk_file_is_valid_and_small() -> Result<()> {
        let mut cfg = Config::load("config.json")?;
        let limits: Limits = read_json("deploy/live/risk.json")?;
        limits.apply(&mut cfg)?;
        let usd = |v: &str| v.parse::<Amount>().unwrap();
        assert!(cfg.cash <= usd("50") && cfg.loss <= usd("10") && cfg.max_order <= usd("5"));
        assert!(cfg.max_market <= usd("10") && cfg.max_markets == 1);
        // Every field is required: one missing is refused, not filled in.
        let text = std::fs::read_to_string("deploy/live/risk.json")?;
        let mut value: serde_json::Value = serde_json::from_str(&text)?;
        value.as_object_mut().unwrap().remove("loss");
        assert!(serde_json::from_value::<Limits>(value).is_err());
        Ok(())
    }
}
