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
    engine::{Engine, Observation},
    orders::{Intent, Portfolio},
    protocol::Market,
    units::{Amount, ONE, ZERO, address, now},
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
            self.capital > ZERO
                && self.trigger > ZERO
                && self.max_order > ZERO
                && self.max_market > ZERO
                && self.max_markets > 0
                && self.loss > ZERO
                && self.max_price > ZERO
                && self.max_price <= ONE
                && self.chase < ONE
                && self.sell_slip < ONE
                && (self.fixed > ZERO || self.ratio > ZERO)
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
struct Submission {
    plan: Plan,
    market: Market,
    from: u64,
    created: i64,
    expires: i64,
    attempted: Option<i64>,
    cancel_requested: bool,
}
pub(crate) struct Exchange {
    api: Venue,
    wake: Notify,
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
        let market = ob.market;
        let Some(state) = db::get::<State>(c, &format!("funds:{}", i.market))? else {
            return Ok(false);
        };
        let can_act = db::flag(c, "live")?
            && db::flag(c, "wallet_ready")?
            && db::flag(c, "funds_ready")?
            && !db::flag(c, "reorg")?
            && !db::pending(c, None)?
            && state.orders_clear
            && (0..=cfg.reconcile_ms.min(10000)).contains(&(ob.now - state.time));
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
        let portfolio = Portfolio::load(c, cfg, ob.now)?;
        if plan.buy {
            if state.cash < plan.maker
                || state.allowance < plan.maker
                || !state.can_sell
                || !portfolio.can_open(cfg, &i.market, i.requested)?
            {
                return Ok(false);
            }
        } else {
            let available = if i.dir == crate::protocol::Direction::U {
                state.up
            } else {
                state.down
            };
            let Some(pos) = portfolio.positions.get(&i.market) else {
                return Ok(false);
            };
            if !state.can_sell
                || available < pos.qty
                || pos.qty < plan.amount
                || pos.dir != i.dir
                || pos.leader != i.leader
            {
                return Ok(false);
            }
        }
        let expiry = (ob.fill.time + cfg.expiry)
            .min(market.valid_until)
            .min(market.end - 1 - if plan.buy { cfg.cutoff } else { 0 })
            .min(ob.book.unwrap().time + cfg.book_age);
        if expiry < ob.now {
            return Ok(false);
        }
        i.hash = plan.hash()?;
        i.expected.qty = plan.amount;
        i.expected.avg = plan.price;
        i.slippage = plan.price.diff(i.vwap);
        if !i.reserve(c)? {
            return Ok(false);
        }
        let job = Submission {
            plan,
            market: market.clone(),
            from: state.height,
            created: ob.now,
            expires: expiry,
            attempted: None,
            cancel_requested: false,
        };
        db::put(c, &format!("job:{}", i.hash), &job)?;
        self.wake.notify_one();
        Ok(true)
    }
    async fn event_session(&self, net: &Network) -> Result<()> {
        let s = self.api.jwt().await?;
        let mut ws = socket::connect(net.http.predict_ws.clone(), true).await?;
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
            let result = self.event_session(net).await;
            net.db
                .atomic(|c| db::put(c, "wallet_ready", &false))
                .await?;
            if result.is_err() {
                net.health("执行钱包 WS", false).await?;
                backoff(&mut n).await;
            } else {
                n = 0
            }
        }
    }
    async fn run(&self, net: &Network) -> Result<()> {
        self.verify_owner(&net.http).await?;
        let wallet = self.api.signer.wallet.clone();
        let allowed = net.watch.live_allowlist.clone();
        net.db
            .atomic(move |c| {
                ensure!(
                    db::get::<String>(c, "executor")?.is_none_or(|x| x == wallet),
                    "实盘数据库绑定了其他执行地址"
                );
                db::put(c, "executor", &wallet)?;
                db::put(c, "live_allowlist", &allowed)?;
                db::put(c, "funds_ready", &false)?;
                db::put(c, "wallet_ready", &false)?;
                db::put(c, "live", &true)?;
                // A process cannot have sent an intent for which no dispatch marker was committed.
                // Never dispatch an old signal, even if its timestamp still looks fresh.
                let mut q =
                    c.prepare("SELECT hash FROM intents WHERE status IN ('PENDING','UNKNOWN')")?;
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
        ensure!(
            self.http.has_api() && !self.watch.live_allowlist.is_empty(),
            "未配置认证或实盘白名单"
        );
        let smart = match env::var("EXECUTION_KIND").as_deref() {
            Ok("eoa") => false,
            Ok("predict") => true,
            _ => bail!("须明确指定 eoa 或 predict"),
        };
        let path = env::var_os("EXECUTION_KEY_FILE").context("仅支持本地受保护的执行密钥文件")?;
        let signer = Signer::load(&PathBuf::from(path), wallet, smart)?;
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
