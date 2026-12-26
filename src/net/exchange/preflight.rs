//! Only view calls. In particular, an absent allowance is reported, never changed.
use super::{
    Exchange, State,
    signing::{Signer, VALIDATOR},
    venue::Venue,
};
use crate::{
    config::{Config, EXCHANGES, PREDICT_EXCHANGE, USDT},
    db,
    net::{
        Network,
        chain::Head,
        http::ReadClients,
        positions::{conditional_tokens, tokens_for},
        predict::{find_rounds, find_series, period},
    },
    protocol::{Market, Protocol, TRANSFER, keccak, scalar, topic_address},
    units::*,
};
use anyhow::{Context, Result, ensure};
use ethnum::U256;
use futures_util::future::{join_all, try_join_all};
use serde_json::{Value, json};
use std::{collections::BTreeSet, time::Duration};
use tokio::time::sleep;

/// Market types in the order of [`EXCHANGES`].
const KINDS: [&str; 4] = [
    "普通市场",
    "NegRisk 市场",
    "收益型市场",
    "收益型 NegRisk 市场",
];

/// Local ledger context passed into preflight (`B14`) so low-cash startup still allows
/// recovery/exit/proportional trading when open positions, unresolved orders, or per-wallet
/// ratio rules exist.
#[derive(Clone, Copy, Debug, Default)]
pub struct PreflightContext {
    pub has_open_positions: bool,
    pub has_unresolved_orders: bool,
    pub has_wallet_ratio_rule: bool,
}

/// `live-check`: the checks made before trading, run once and reported together.
/// View calls, one market list and a venue login only. Nothing is signed for the
/// chain, no allowance is changed and no order is sent.
pub(super) async fn check_with_context(
    cfg: &Config,
    signer: Signer,
    ctx: PreflightContext,
) -> Result<Value> {
    let http = ReadClients::load()?;
    ensure!(http.has_api(), "缺少 PREDICT_API_KEY");
    inspect(cfg, &http, Venue::new(signer)?, ctx).await
}
async fn inspect(
    cfg: &Config,
    http: &ReadClients,
    venue: Venue,
    ctx: PreflightContext,
) -> Result<Value> {
    let signer = &venue.signer;
    let wallet = signer.wallet.as_str();
    let mut problems: Vec<String> = vec![];
    let mut notes: Vec<String> = vec![];
    http.check_chain().await?;
    // The confirmed height the resident process reads balances at, found as it finds it.
    let (began, limit) = (now(), cfg.reconcile_ms.min(10000));
    let (h, head, seen) = confirmed(http, cfg.blocks, began - limit).await?;
    let lag = began - head.time;
    if lag > limit {
        problems.push(format!("BSC 节点落后约 {} 秒，请换节点", lag / 1000));
    }
    if head.time > seen + CLOCK_SKEW_MS {
        problems.push(AHEAD_OF_CLOCK.to_owned());
    }
    // A wallet of the bot's own that lets a contract act in its name is no plain wallet:
    // others could move what it holds.
    if http.has_code(wallet, h).await? != signer.smart {
        problems.push(if signer.smart {
            "执行地址在链上不是合约钱包：Predict 账户请核对地址，普通钱包请改用 EXECUTION_KIND=eoa"
        } else {
            "执行地址在链上是合约钱包：Predict 账户请改用 EXECUTION_KIND=predict"
        }
        .to_owned());
    } else if signer.smart {
        let owner = view(
            http,
            VALIDATOR,
            "ecdsaValidatorStorage(address)",
            &[wallet],
            h,
        )
        .await?;
        if owner != U256::from_str_radix(&signer.owner[2..], 16)? {
            problems.push("私钥不是这个 Predict 账户的签名人".to_owned());
        }
    }
    let cash = http.balance(wallet, h).await?;
    if cash < cfg.max_order {
        if cfg.ratio > ZERO
            || ctx.has_open_positions
            || ctx.has_unresolved_orders
            || ctx.has_wallet_ratio_rule
        {
            let mut why = Vec::new();
            if cfg.ratio > ZERO {
                why.push("全局按比例跟单");
            }
            if ctx.has_wallet_ratio_rule {
                why.push("存在单钱包按比例规则");
            }
            if ctx.has_open_positions {
                why.push("存在未平仓位");
            }
            if ctx.has_unresolved_orders {
                why.push("存在未完结订单");
            }
            notes.push(format!(
                "USDT 余额 {cash} 低于单笔上限 {}：当前{}，允许启动以继续核对订单、监控和跟随减仓，开新仓仍严格受实际可用余额约束",
                cfg.max_order,
                why.join("、")
            ));
        } else {
            problems.push(format!("USDT 余额 {cash} 低于单笔上限 {}", cfg.max_order));
        }
    }
    // The rounds the resident process trades: the live one and the next. If none can be
    // read, all four exchanges count. Not finding one is reported, but does not block a
    // start: the process keeps looking, and it must run to manage what it holds.
    let t = now();
    let mut listed = BTreeSet::new();
    let mut has_predict = false;
    let mut max_predict_fee_bps: u32 = 0;
    let mut markets = vec![];
    let found = match find_series(http, cfg).await {
        Ok(slugs) => find_rounds(http, cfg, &slugs, t).await,
        Err(e) => Err(e),
    };
    match found {
        Ok(rounds) => {
            for (m, delay) in &rounds.markets {
                listed.insert(m.exchange.clone());
                if m.protocol == Protocol::Predict {
                    has_predict = true;
                    max_predict_fee_bps = max_predict_fee_bps.max(m.fee_rate_bps);
                }
                let kind_label = if m.protocol == Protocol::Predict {
                    Some("Predict v2 市场")
                } else {
                    EXCHANGES
                        .iter()
                        .position(|e| *e == m.exchange)
                        .map(|i| KINDS[i])
                };
                markets.push(json!({
                    "id": m.id,
                    "protocol": m.protocol,
                    "live": m.start <= t && m.end > t,
                    "start": bjt(m.start),
                    "end": bjt(m.end),
                    "markets": kind_label,
                    "order_delay_ms": delay,
                }));
            }
            if let Some(e) = rounds.missing(cfg, t) {
                notes.push(format!("{e:#}"));
            }
        }
        Err(e) => notes.push(format!("找不到 {}市场：{e:#}", period(cfg))),
    }
    let mut approvals = vec![];
    for (slot, exchange) in EXCHANGES.into_iter().enumerate() {
        let spenders = [wallet, exchange];
        let (allowance, shares) = tokio::try_join!(
            view(http, USDT, "allowance(address,address)", &spenders, h),
            view(
                http,
                tokens_for(slot >= 2, slot % 2 == 1),
                "isApprovedForAll(address,address)",
                &spenders,
                h
            ),
        )?;
        let usdt = allowance >= U256::from(cfg.max_order.0);
        let shares = shares == U256::ONE;
        let used = listed.is_empty() || listed.contains(exchange);
        let missing = [(!usdt, "USDT 额度"), (!shares, "份额授权")]
            .into_iter()
            .filter_map(|(gap, name)| gap.then_some(name))
            .collect::<Vec<_>>();
        if used && !missing.is_empty() {
            problems.push(format!(
                "{}缺少{}：请用这个钱包在 Predict 网页完成一次交易授权",
                KINDS[slot],
                missing.join("和")
            ));
        }
        approvals.push(json!({
            "markets": KINDS[slot],
            "exchange": exchange,
            "usdt_allowance": usdt,
            "shares_approved": shares,
            "listed_now": used,
        }));
    }
    if has_predict {
        let spenders = [wallet, PREDICT_EXCHANGE];
        let allowance = view(http, USDT, "allowance(address,address)", &spenders, h).await?;
        // Predict v2 holds makerAmount + max taker fee on BUY creation (ORD-16).
        let fee_headroom = Amount(
            cfg.max_order
                .0
                .saturating_mul(u128::from(max_predict_fee_bps))
                .div_ceil(10_000),
        );
        let v2_need = cfg.max_order.plus(fee_headroom)?;
        let usdt = allowance >= U256::from(v2_need.0);
        if !usdt {
            problems.push(format!(
                "Predict v2 市场 USDT 额度不足（需覆盖单笔上限与手续费预占共 {} U）：请用这个钱包在 Predict 网页完成一次交易授权",
                v2_need
            ));
        }
        if cash >= cfg.max_order && cash < v2_need {
            notes.push(format!(
                "Predict v2 买入需额外预占手续费：当前余额 {cash} U 略低于单笔含费预占 {v2_need} U，建议多留手续费余量"
            ));
        }
        approvals.push(json!({
            "markets": "Predict v2 市场",
            "exchange": PREDICT_EXCHANGE,
            "usdt_allowance": usdt,
            "shares_approved": true,
            "listed_now": true,
        }));
    }
    let login = venue.jwt().await;
    let open_orders = match &login {
        Ok(_) => match venue.no_open_orders(has_predict).await {
            Ok(clear) => Some(!clear),
            Err(e) => {
                problems.push(format!("无法查询交易所挂单：{e:#}"));
                None
            }
        },
        Err(e) => {
            problems.push(format!(
                "交易所登录失败，请核对 PREDICT_API_KEY 和私钥：{e:#}"
            ));
            None
        }
    };
    if open_orders == Some(true) {
        problems.push(
            "交易所还有未成交挂单。实盘只在没有挂单时下单，请先在 Predict 网页撤单".to_owned(),
        );
    }
    Ok(json!({
        "wallet": wallet,
        "kind": if signer.smart { "predict" } else { "eoa" },
        "signer": signer.owner,
        "usdt": cash,
        "approvals": approvals,
        "venue_login": login.is_ok(),
        "open_orders": open_orders,
        "markets": markets,
        "notes": notes,
        "ready": problems.is_empty(),
        "problems": problems,
    }))
}
async fn view(
    http: &ReadClients,
    contract: &str,
    method: &str,
    args: &[&str],
    height: u64,
) -> Result<U256> {
    let mut calldata = keccak(method)[..10].to_owned();
    for arg in args {
        calldata.push_str(&topic_address(&address(arg)?)[2..]);
    }
    let res = http
        .rpc(
            "eth_call",
            json!([{"to":contract,"data":calldata},format!("0x{height:x}")]),
        )
        .await?;
    let text = scalar(&res)?;
    ensure!(hex(&text, 32), "链上查询返回错误");
    Ok(U256::from_str_radix(&text[2..], 16)?)
}
/// Pending payout lots one wallet check looks at.
const BURN_CHECKS: usize = 8;
/// Which of `n` pending lots check number `turn` looks at: all of a few, else a window that
/// moves on by its own length, so every lot is looked at again within n / BURN_CHECKS checks.
fn burn_checks(n: usize, turn: usize) -> Vec<usize> {
    if n <= BURN_CHECKS {
        return (0..n).collect();
    }
    let start = (turn % n) * BURN_CHECKS % n;
    (0..BURN_CHECKS).map(|k| (start + k) % n).collect()
}
/// The transfers among `logs` that pay USDT into `account` from elsewhere: who paid, and how
/// much. The time of a log is not needed for that, and not every node sends one.
fn paid_in(logs: Vec<crate::protocol::Log>, account: &str) -> Vec<(String, Amount)> {
    logs.into_iter()
        .filter_map(|mut raw| {
            raw.block_timestamp.get_or_insert_with(|| "0x0".into());
            let paid = raw.transfer().ok()?;
            (paid.to == account && paid.from != account).then_some((paid.from, paid.amount))
        })
        .collect()
}
/// What a wallet check says of a block made later than this machine's clock shows.
const AHEAD_OF_CLOCK: &str = "区块时间比服务器时钟还晚，请检查服务器时间";

/// The block the wallet is read at, `depth` below the tip: its height, its header, and this
/// machine's clock when a node said that the chain had come that far.
///
/// Any node can say where it stands, so a node that is behind answers for the tip like the
/// others, and nothing hands that question on. When the block was made before `oldest`,
/// every node is asked where it stands, and the block is read at the height of the node
/// that is furthest along: a node that has it answers, and is asked first from then on.
/// Whether the block is new enough is for the caller to say.
async fn confirmed(http: &ReadClients, depth: u64, oldest: i64) -> Result<(u64, Head, i64)> {
    let below = |tip: u64| tip.checked_sub(depth).context("尚无确认高度");
    let tip = http.tip().await?;
    let seen = now();
    let h = below(tip)?;
    let head = http.header(h).await?;
    if head.time >= oldest {
        return Ok((h, head, seen));
    }
    // Whatever goes wrong from here on leaves the caller the block that is too old.
    let Ok(tips) = http.every("eth_blockNumber", json!([])).await else {
        return Ok((h, head, seen));
    };
    let later = now();
    let stands = |tip: &Value| hex_height(&scalar(tip).ok()?).ok();
    let furthest = tips.iter().filter_map(|(_, tip)| stands(tip)).max();
    let Some(ahead) = furthest.filter(|furthest| *furthest > tip) else {
        return Ok((h, head, seen));
    };
    let ahead = below(ahead)?;
    match http.header_opt(ahead).await {
        Ok(Some(newer)) => Ok((ahead, newer, later)),
        _ => Ok((h, head, seen)),
    }
}
async fn erc1155_balance_of(
    http: &ReadClients,
    contract: &str,
    owner: &str,
    token_id: &str,
    height: u64,
) -> Result<U256> {
    let tid = if let Some(h) = token_id
        .strip_prefix("0x")
        .or_else(|| token_id.strip_prefix("0X"))
    {
        U256::from_str_radix(h, 16)?
    } else {
        token_id.parse::<U256>()?
    };
    let mut calldata = keccak("balanceOf(address,uint256)")[..10].to_owned();
    calldata.push_str(&topic_address(&address(owner)?)[2..]);
    calldata.push_str(&format!("{tid:064x}"));
    let res = http
        .rpc(
            "eth_call",
            json!([{"to":contract,"data":calldata},format!("0x{height:x}")]),
        )
        .await?;
    let text = scalar(&res)?;
    ensure!(hex(&text, 32), "链上 ERC-1155 持仓查询返回错误");
    Ok(U256::from_str_radix(&text[2..], 16)?)
}

impl Exchange {
    pub(super) async fn verify_owner(&self, http: &ReadClients) -> Result<()> {
        http.check_chain().await?;
        let height = http.tip().await?;
        let signer = &self.api.signer;
        ensure!(
            http.has_code(&signer.wallet, height).await? == signer.smart,
            "钱包类型与链上状态不符"
        );
        if signer.smart {
            let owner = view(
                http,
                VALIDATOR,
                "ecdsaValidatorStorage(address)",
                &[&signer.wallet],
                height,
            )
            .await?;
            ensure!(
                owner == U256::from_str_radix(&signer.owner[2..], 16)?,
                "未确认 Predict Account 签名人"
            );
        }
        Ok(())
    }
    #[cfg(test)]
    pub(super) async fn snapshot(&self, net: &Network, ms: Vec<Market>) -> Result<()> {
        self.snapshot_turn(net, ms, 0).await
    }
    /// One wallet check. `turn` counts the caller's checks: with many payout lots pending,
    /// each check looks at the next few of them.
    pub(super) async fn snapshot_turn(
        &self,
        net: &Network,
        ms: Vec<Market>,
        turn: usize,
    ) -> Result<()> {
        let t = now();
        let account = &self.api.signer.wallet;
        let limit = net.cfg.reconcile_ms.min(10000);
        let (h, head, seen) = confirmed(&net.http, net.cfg.blocks, t - limit).await?;
        ensure!(t - head.time <= limit, "执行钱包所在节点落后");
        // A node that answers late names a block made after `t`, and that says nothing. A
        // block made after a node said the chain had come that far says that this machine's
        // clock is behind, and then nothing here that counts as new can be trusted to be.
        ensure!(head.time <= seen + CLOCK_SKEW_MS, AHEAD_OF_CLOCK);
        let has_predict = ms.iter().any(|m| m.protocol == Protocol::Predict);
        let (cash, orders_clear) = tokio::try_join!(
            net.http.balance(account, h),
            self.api.no_open_orders(has_predict)
        )?;
        let states = try_join_all(ms.iter().map(|m| {
            let head = &head;
            async move {
                let accounts = std::slice::from_ref(account);
                let spenders = [account.as_str(), m.exchange.as_str()];
                let (allowance, can_sell, nonce, shares) = if m.protocol == Protocol::Predict {
                    // Predict v2 sells need no ERC-1155 approval and orders carry no nonce.
                    let (allowance, shares) = tokio::try_join!(
                        view(&net.http, USDT, "allowance(address,address)", &spenders, h),
                        net.http.holdings(m, accounts, head)
                    )?;
                    (allowance, true, "0".to_owned(), shares)
                } else {
                    let owner = [account.as_str()];
                    let (allowance, approved, nonce, shares) = tokio::try_join!(
                        view(&net.http, USDT, "allowance(address,address)", &spenders, h),
                        view(
                            &net.http,
                            conditional_tokens(m),
                            "isApprovedForAll(address,address)",
                            &spenders,
                            h
                        ),
                        view(&net.http, &m.exchange, "nonces(address)", &owner, h),
                        net.http.holdings(m, accounts, head)
                    )?;
                    (allowance, approved == U256::ONE, nonce.to_string(), shares)
                };
                let [up, down] = *shares.entries.get(account).context("本人持仓不全")?;
                Ok::<_, anyhow::Error>((
                    m.id.clone(),
                    State {
                        time: t,
                        height: h,
                        cash,
                        allowance: Amount(u128::try_from(allowance).unwrap_or(u128::MAX)),
                        can_sell,
                        up,
                        down,
                        nonce,
                        orders_clear,
                    },
                ))
            }
        }))
        .await?;
        // B12: When pending settled winning lots exist, verify on-chain ERC-1155 winning token
        // burn AND check incoming USDT Transfer provenance so an exact-amount external deposit
        // can never falsely retire an unredeemed winning lot.
        let (prev_cash_height, unredeemed_meta, has_unredeemed_lots) = net
            .db
            .run(|c| {
                let live = db::flag(c, "live")?;
                if !live {
                    return Ok((None, Vec::new(), false));
                }
                let prev_h = db::get::<u64>(c, "execution_cash_height")?;
                let meta = crate::orders::read_unredeemed_lot_meta(c)?;
                let has_lots = !meta.is_empty()
                    || db::get::<Vec<Amount>>(c, "unredeemed_lots")?.is_some_and(|v| !v.is_empty());
                Ok((prev_h, meta, has_lots))
            })
            .await?;
        // The queries go out together, and only for a few lots a check: a wallet state must be
        // no older when it is stored however many payouts are pending.
        let looked_at = burn_checks(unredeemed_meta.len(), turn);
        let balances = join_all(looked_at.iter().map(|&i| {
            let lot = &unredeemed_meta[i];
            erc1155_balance_of(&net.http, &lot.token_contract, account, &lot.token_id, h)
        }))
        .await;
        let mut gone = vec![false; unredeemed_meta.len()];
        for (&i, balance) in looked_at.iter().zip(&balances) {
            gone[i] = matches!(balance, Ok(b) if *b < U256::from(crate::protocol::MIN_SHARES.0));
        }
        let mut unburned_markets = BTreeSet::new();
        let mut burned = BTreeSet::new();
        for (lot, gone) in unredeemed_meta.iter().zip(gone) {
            if gone {
                // The winning shares are gone, and their payout came in the same transaction.
                burned.insert((lot.market.clone(), lot.token_id.clone()));
            } else {
                // Still holding winning shares, the read failed, or it is not this lot's turn:
                // refuse to treat any cash inflow as redemption of this market.
                unburned_markets.insert(lot.market.clone());
            }
        }
        let mut external_inflow_wei: i128 = 0;
        if has_unredeemed_lots
            && let Some(prev_h) = prev_cash_height
            && h > prev_h
        {
            let from_h = (prev_h + 1).max(h.saturating_sub(200));
            if let Ok(logs) = net
                .http
                .logs(
                    from_h,
                    h,
                    json!(USDT),
                    json!([*TRANSFER, Value::Null, topic_address(account)]),
                )
                .await
            {
                for (from, amount) in paid_in(logs, account) {
                    if matches!(net.http.contract(&from, h).await, Ok(false)) {
                        external_inflow_wei = external_inflow_wei
                            .saturating_add(i128::try_from(amount.0).unwrap_or(i128::MAX));
                    }
                }
            }
        }
        // Whether that block is still on the chain is for the confirmed scan to decide.
        ensure!(
            net.http.header(h).await?.hash == head.hash,
            "钱包核对期间区块头变化"
        );
        let refreshed_ids: Vec<String> = states.iter().map(|(id, _)| id.clone()).collect();
        let cfg = net.cfg.clone();
        net.db
            .atomic(move |c| {
                store_snapshot_checked(
                    c,
                    &cfg,
                    t,
                    h,
                    cash,
                    orders_clear,
                    states,
                    &unburned_markets,
                    &burned,
                    external_inflow_wei,
                )
            })
            .await?;
        for mid in &refreshed_ids {
            self.try_drain_exits(net, mid).await;
        }
        for mid in &refreshed_ids {
            self.try_drain_in_flight_buys(net, mid).await;
        }
        Ok(())
    }
    pub(super) async fn balances(&self, net: &Network) -> Result<()> {
        let mut checks = 0usize;
        loop {
            // Keep logins off the order path.
            self.api.renew_ahead().await;
            let t = now();
            let ms = net
                .relevant(t)
                .await
                .into_iter()
                .filter(|m| m.end > t)
                .collect::<Vec<_>>();
            let market_ids: Vec<String> = ms.iter().map(|m| m.id.clone()).collect();
            let state = self
                .snapshot_turn(net, ms, checks)
                .await
                .map_err(|e| format!("{e:#}"));
            checks = checks.wrapping_add(1);
            let ok = state.is_ok();
            if !ok {
                net.db.atomic(|c| db::put(c, "funds_ready", &false)).await?
            }
            net.health_of("执行钱包核对", state).await?;
            if ok {
                for id in &market_ids {
                    self.try_drain_exits(net, id).await;
                }
                for id in &market_ids {
                    self.try_drain_in_flight_buys(net, id).await;
                }
            }
            let wait = Duration::from_millis(net.cfg.review_ms.min(3000));
            tokio::select! {_=self.recheck.notified()=>{},_=sleep(wait)=>{}}
        }
    }
}

/// Stores one wallet check (default wrapper without external-inflow / burn-check overrides).
#[cfg(test)]
fn store_snapshot(
    c: &rusqlite::Connection,
    cfg: &crate::config::Config,
    t: i64,
    height: u64,
    cash: Amount,
    orders_clear: bool,
    states: Vec<(String, State)>,
) -> Result<()> {
    store_snapshot_checked(
        c,
        cfg,
        t,
        height,
        cash,
        orders_clear,
        states,
        &BTreeSet::new(),
        &BTreeSet::new(),
        0,
    )
}

/// Stores one wallet check. A position the wallet's shares do not cover locks its market,
/// unless the ledger already holds a fill of ours confirmed after the block the shares
/// were read at. Opening then waits for the next check, which reads a later block.
#[allow(clippy::too_many_arguments)]
fn store_snapshot_checked(
    c: &rusqlite::Connection,
    cfg: &crate::config::Config,
    t: i64,
    height: u64,
    cash: Amount,
    orders_clear: bool,
    states: Vec<(String, State)>,
    unburned_markets: &BTreeSet<String>,
    burned: &BTreeSet<(String, String)>,
    external_inflow_wei: i128,
) -> Result<()> {
    ensure!(!db::flag(c, "reorg")?, "链重组停机中");
    let mut p = crate::orders::Portfolio::load(c, cfg, t)?;
    let mut ok = orders_clear;
    for (id, s) in states {
        let mut need_lock = false;
        let mut check_rebates: Vec<(crate::protocol::Direction, Amount)> = Vec::new();
        let (need_u, need_d) = p.market_dir_totals(&id);
        if (need_u > ZERO || need_d > ZERO) && !db::pending(c, Some(&id))? {
            if s.up < need_u || s.down < need_d {
                let newer =
                    db::get::<u64>(c, &format!("proof_height:{id}"))?.is_some_and(|n| n > s.height);
                if !newer {
                    need_lock = true;
                }
                ok = false;
            } else {
                for (dir, actual) in [
                    (crate::protocol::Direction::U, s.up),
                    (crate::protocol::Direction::D, s.down),
                ] {
                    let has_unchecked = p.positions.iter().any(|(k, pos)| {
                        crate::orders::pos_market(k) == id
                            && pos.dir == dir
                            && !pos.sold
                            && pos.qty >= crate::protocol::MIN_SHARES
                            && pos.buy_proof_height > 0
                            && pos.rebate_checked_height < pos.buy_proof_height
                    });
                    if has_unchecked {
                        check_rebates.push((dir, actual));
                    }
                }
            }
        }
        if need_lock {
            db::lock(c, &id, "本人可卖份额低于策略净持仓")?;
        }
        for (dir, actual) in check_rebates {
            let has_proof = db::flag(c, &format!("rebate_proof:{id}:{dir}:{}", s.height))?;
            crate::orders::reconcile_fee_rebate_verified(
                c, &mut p, &id, dir, actual, s.height, t, has_proof,
            )?;
        }
        db::put(c, &format!("funds:{id}"), &s)?;
    }
    let newer_fill: bool = c.prepare_cached(
        "SELECT EXISTS(SELECT 1 FROM kv WHERE key>'proof_height:' AND key<'proof_height;' AND CAST(value AS INTEGER)>?)",
    )?
    .query_row([height as i64], |r| r.get(0))?;
    let pending = db::pending(c, None)?;
    db::put(c, "funds_ready", &ok)?;
    // Never overwrite `execution_cash` while an order is pending or a newer confirmed fill
    // has not yet appeared in this block's snapshot: otherwise `orders::reconcile` could read
    // an already-deducted on-chain balance and deduct the fill cost a second time.
    if !newer_fill && !pending {
        db::put(c, "execution_cash", &cash)?;
        db::put(c, "execution_cash_height", &height)?;
        db::put(c, "cash_dirty", &false)?;
        if db::flag(c, "live")? {
            if external_inflow_wei > 0 {
                crate::orders::record_external_cash_flow(c, external_inflow_wei)?;
            }
            let has_open = p
                .positions
                .values()
                .any(|pos| pos.qty >= crate::protocol::MIN_SHARES);
            crate::orders::reconcile_unredeemed_burned(
                c,
                cash,
                has_open,
                unburned_markets,
                burned,
            )?;
            p.cash = cash;
            p.save(c)?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    //! Loopback only: a fake node and venue. Nothing leaves the machine.
    use super::*;
    use crate::net::tests::{Mock, amount, block, round, rpc, series_list, settings};
    use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
    use std::sync::{Arc, Mutex};
    use url::Url;

    /// Money a person pays into the wallet is told from a payout by its transfer log. A node
    /// that sends no time with a log used to have every such log dropped, and the deposit
    /// taken for a payout.
    #[test]
    fn a_deposit_is_seen_in_a_log_that_has_no_time() -> Result<()> {
        let me = "0x00000000000000000000000000000000000000aa";
        let other = "0x00000000000000000000000000000000000000bb";
        let log = |from: &str, to: &str, time: Option<&str>| -> Result<crate::protocol::Log> {
            let mut log = json!({
                "blockNumber": "0xb", "logIndex": "0x1", "address": USDT,
                "blockHash": keccak("11"), "transactionHash": keccak("t"),
                "topics": [*TRANSFER, topic_address(from), topic_address(to)],
                "data": format!("0x{:064x}", amount("25").0),
            });
            if let Some(time) = time {
                log["blockTimestamp"] = json!(time);
            }
            Ok(serde_json::from_value(log)?)
        };
        let paid = vec![(other.to_owned(), amount("25"))];
        for time in [Some("0x6553f100"), None] {
            assert_eq!(paid_in(vec![log(other, me, time)?], me), paid, "{time:?}");
            // What the wallet pays out, or pays itself, is no deposit.
            assert!(paid_in(vec![log(me, other, time)?], me).is_empty());
            assert!(paid_in(vec![log(me, me, time)?], me).is_empty());
        }
        // Nor is a log of another token, or one that was taken back.
        let mut wrong = log(other, me, None)?;
        wrong.address = EXCHANGES[0].into();
        let mut removed = log(other, me, None)?;
        removed.removed = true;
        assert!(paid_in(vec![wrong, removed], me).is_empty());
        Ok(())
    }

    #[test]
    fn a_wallet_check_looks_at_a_few_pending_lots_and_reaches_every_one() {
        assert!(burn_checks(0, 5).is_empty());
        assert_eq!(burn_checks(3, 7), vec![0, 1, 2]);
        assert_eq!(burn_checks(BURN_CHECKS, 1).len(), BURN_CHECKS);
        for n in [9usize, 16, 20, 49, 100] {
            // Wherever the count stands, also where it passes a multiple of the lot count.
            for first in [0, 1, n - 2, n - 1, 3 * n + 5, usize::MAX - 2] {
                let mut seen = BTreeSet::new();
                for step in 0..n.div_ceil(BURN_CHECKS) {
                    let window = burn_checks(n, first.wrapping_add(step));
                    assert_eq!(window.len(), BURN_CHECKS, "{n} lots");
                    assert_eq!(window.iter().collect::<BTreeSet<_>>().len(), BURN_CHECKS);
                    assert!(window.iter().all(|i| *i < n));
                    seen.extend(window);
                }
                if first <= usize::MAX - n {
                    assert_eq!(seen.len(), n, "{n} lots from check {first}");
                }
            }
        }
    }

    #[derive(Default)]
    struct Chain {
        code: bool,
        /// The wallet lets a contract act in its name (EIP-7702) and holds the mark of that.
        lent: bool,
        owner: Option<String>,
        cash: u128,
        listed: Vec<Value>,
        open: bool,
        requests: Vec<String>,
        /// Blocks this node is behind: its tip is that much lower, it has nothing later, and
        /// its blocks are as old as that many take to be made.
        behind: u64,
        /// Added to every block time.
        clock: i64,
    }
    /// ABI argument `i` of a call, as an address.
    fn argument(data: &str, i: usize) -> String {
        format!("0x{}", &data[10 + 64 * i + 24..10 + 64 * (i + 1)])
    }
    /// The live round of the BTC five-minute series, as the API lists it.
    fn listing(t: i64) -> Value {
        round(t - t % 300_000, 77)
    }
    async fn server(state: Arc<Mutex<Chain>>) -> Result<Mock> {
        Mock::start(move |line, b| {
            let mut s = state.lock().unwrap();
            let method = b["method"].as_str().unwrap_or_default();
            s.requests.push(format!("{line} {method}"));
            let ok = |data: Value| (200, json!({"success":true,"data":data}));
            match line.split_whitespace().nth(1).unwrap_or_default() {
                "/v1/auth/message" => ok(json!({"message":"loopback challenge"})),
                "/v1/auth" => {
                    let exp = json!({"exp": now() / 1000 + 1500}).to_string();
                    ok(json!({"token": format!("local.{}.only", URL_SAFE_NO_PAD.encode(exp))}))
                }
                "/v1/orders?status=OPEN&first=1" => ok(if s.open {
                    json!([{"id":"manual"}])
                } else {
                    json!([])
                }),
                "/v1/series?marketVariant=CRYPTO_UP_DOWN" => (200, series_list()),
                "/v1/series/btc-updown-5m/rounds?first=4" => ok(json!(s.listed)),
                "/" => match method {
                    "eth_chainId" => rpc(json!("0x38")),
                    "eth_blockNumber" => rpc(json!(format!("0x{:x}", 0x36 - s.behind))),
                    "eth_getBlockByNumber" => {
                        let n = hex_height(&scalar(&b["params"][0]).unwrap()).unwrap();
                        if n > 0x36 - s.behind {
                            return rpc(Value::Null);
                        }
                        rpc(block(n, now() + s.clock - 450 * s.behind as i64))
                    }
                    "eth_getCode" if s.lent => rpc(json!(format!("0xef0100{:040x}", 7702))),
                    "eth_getCode" => rpc(json!(if s.code { "0x6012" } else { "0x" })),
                    "eth_call" => {
                        // Reads at the confirmed height, three blocks below the tip.
                        assert_eq!(b["params"][1], format!("0x{:x}", 0x33 - s.behind));
                        let to = b["params"][0]["to"].as_str().unwrap();
                        let data = b["params"][0]["data"].as_str().unwrap();
                        let standard = || argument(data, 1) == EXCHANGES[0];
                        let value = match &data[..10] {
                            selector
                                if selector == &keccak("ecdsaValidatorStorage(address)")[..10] =>
                            {
                                return rpc(json!(topic_address(s.owner.as_deref().unwrap())));
                            }
                            "0x70a08231" => s.cash,
                            "0xdd62ed3e" => u128::from(standard()) * amount("100").0,
                            "0xe985e9c5" => {
                                u128::from(standard() && to == tokens_for(false, false))
                            }
                            other => panic!("unexpected view call {other}"),
                        };
                        rpc(json!(format!("0x{value:064x}")))
                    }
                    other => panic!("unexpected node call {other}"),
                },
                _ => (404, json!({})),
            }
        })
        .await
    }
    async fn run(cfg: &Config, srv: &Mock, signer: Signer) -> Result<Value> {
        run_with(cfg, srv, signer, false).await
    }
    async fn run_with(
        cfg: &Config,
        srv: &Mock,
        signer: Signer,
        has_open_positions: bool,
    ) -> Result<Value> {
        run_with_ctx(
            cfg,
            srv,
            signer,
            PreflightContext {
                has_open_positions,
                ..Default::default()
            },
        )
        .await
    }
    async fn run_with_ctx(
        cfg: &Config,
        srv: &Mock,
        signer: Signer,
        ctx: PreflightContext,
    ) -> Result<Value> {
        let http = ReadClients::local(srv.url.clone(), Url::parse("ws://127.0.0.1:1/")?)?;
        inspect(cfg, &http, Venue::local(signer, srv.url.join("v1/")?)?, ctx).await
    }

    #[test]
    fn a_fill_confirmed_after_the_shares_were_read_waits_for_the_next_check() -> Result<()> {
        let (cfg, _) = settings()?;
        let c = db::memory()?;
        let mut p = crate::orders::Portfolio::load(&c, &cfg, now())?;
        p.positions.insert(
            "77".into(),
            crate::orders::Position {
                leader: "0x0000000000000000000000000000000000000001".into(),
                dir: crate::protocol::Direction::U,
                qty: amount("9.97"),
                basis: amount("5"),
                spent: amount("5"),
                opens: 1,
                adds: 0,
                last_buy_ms: 0,
                buy_order_hashes: Vec::new(),
                sold: false,
                seq: 1,
                leg_cost: amount("5"),
                leg_proceeds: ZERO,
                buy_fee_shares: ZERO,
                rebate_shares: ZERO,
                buy_proof_height: 0,
                rebate_checked_height: 0,
                pre_buy_shares: ZERO,
            },
        );
        p.save(&c)?;
        let check = |height: u64, up: &str| -> Result<()> {
            let s = State {
                time: now(),
                height,
                cash: amount("45"),
                allowance: amount("100"),
                can_sell: true,
                up: amount(up),
                down: ZERO,
                nonce: "0".into(),
                orders_clear: true,
            };
            store_snapshot(
                &c,
                &cfg,
                now(),
                height,
                s.cash,
                true,
                vec![("77".into(), s)],
            )
        };
        // Our buy was confirmed through block 52. Shares read at block 50 miss it.
        db::put(&c, "proof_height:77", &52u64)?;
        check(50, "0")?;
        assert!(!db::flag(&c, "funds_ready")? && !db::flag(&c, "lock:77")?);
        // The next check reads a block that has the fill.
        check(53, "9.97")?;
        assert!(db::flag(&c, "funds_ready")? && !db::flag(&c, "lock:77")?);
        // Shares missing at a block after every fill of ours lock the market.
        check(54, "5")?;
        assert!(!db::flag(&c, "funds_ready")? && db::flag(&c, "lock:77")?);
        Ok(())
    }

    #[test]
    fn live_wallet_cash_syncs_directly_without_strategy_capital_cap() -> Result<()> {
        let (cfg, _) = settings()?;
        let c = db::memory()?;
        db::put(&c, "live", &true)?;
        // Simulate an existing live ledger with a tiny old capital (10 U) and low virtual cash (36.73 U).
        db::put(&c, "capital", &amount("10"))?;
        let mut p = crate::orders::Portfolio::load(&c, &cfg, now())?;
        p.cash = amount("36.73");
        p.save(&c)?;

        // On-chain wallet snapshot reads 337.21 U -> Portfolio.cash and summary sync immediately.
        store_snapshot(&c, &cfg, now(), 100, amount("337.21"), true, vec![])?;
        let synced = crate::orders::Portfolio::load(&c, &cfg, now())?;
        assert_eq!(synced.cash, amount("337.21"));
        assert!(
            db::get::<String>(&c, "portfolio_summary")?
                .unwrap_or_default()
                .starts_with("钱包余额 337.21 U")
        );
        let risk = crate::risk::Risk {
            capital: amount("10"),
            fixed: amount("50"),
            ratio: ZERO,
            max_order: amount("50"),
            max_market: amount("100"),
            max_markets: 2,
            loss: amount("300"),
            ..crate::risk::Risk::of(&cfg)
        };
        assert!(risk.problems_for(true).is_empty());
        assert!(synced.can_open(&risk, "88", amount("50"))?);

        // Stale snapshot older than a confirmed fill must NOT overwrite a post-fill cash balance.
        db::put(&c, "proof_height:88", &105u64)?;
        db::put(&c, "cash_dirty", &true)?;
        let mut after_buy = synced;
        after_buy.cash = amount("287.21");
        after_buy.save(&c)?;
        store_snapshot(&c, &cfg, now(), 104, amount("337.21"), true, vec![])?;
        assert_eq!(
            crate::orders::Portfolio::load(&c, &cfg, now())?.cash,
            amount("287.21")
        );
        // Once the wallet check reaches block 105+, cash syncs and clears cash_dirty.
        store_snapshot(&c, &cfg, now(), 105, amount("500"), true, vec![])?;
        assert_eq!(
            crate::orders::Portfolio::load(&c, &cfg, now())?.cash,
            amount("500")
        );
        assert!(!db::flag(&c, "cash_dirty")?);

        // P0 Bug 1 regression: wallet starts at 17.34 U, places a 5 U PENDING buy, and on-chain
        // USDT drops to 12.34 U BEFORE orders::reconcile runs. Cash must end at 12.34 U, never 7.34 U.
        let c2 = db::memory()?;
        db::put(&c2, "live", &true)?;
        store_snapshot(&c2, &cfg, now(), 200, amount("17.34"), true, vec![])?;
        let fill = crate::protocol::Fill {
            id: "buy:99:1".into(),
            tx: "0x1".into(),
            hash: "0x01".into(),
            block: 200,
            index: 1,
            time: now(),
            market: "99".into(),
            wallet: "0x00000000000000000000000000000000000000aa".into(),
            side: crate::protocol::Side::Buy,
            dir: crate::protocol::Direction::U,
            taker: true,
            qty: amount("10"),
            cash: amount("5"),
            fee: ZERO,
            fee_in_cash: false,
        };
        let q = crate::orders::Quote {
            qty: amount("10"),
            cash: amount("5"),
            avg: amount("0.5"),
            worst: amount("0.5"),
            full: true,
            ..crate::orders::Quote::default()
        };
        let mut intent = crate::orders::Intent::plan(
            &fill,
            1,
            amount("5"),
            amount("0.55"),
            amount("0.5"),
            q.clone(),
        );
        intent.status = crate::orders::Status::Pending;
        assert!(intent.reserve(&c2)?);
        // Wallet snapshot arrives while order is still PENDING: must not overwrite pre-reconcile cash.
        store_snapshot(&c2, &cfg, now(), 201, amount("12.34"), true, vec![])?;
        assert_eq!(
            crate::orders::live_cash(&c2)?,
            Some(amount("17.34")),
            "snapshot must not overwrite execution_cash while an order is PENDING"
        );
        // Reconcile deducts 5 U exactly once -> 12.34 U.
        crate::orders::reconcile(
            &c2,
            &cfg,
            &intent.hash,
            crate::orders::Status::Filled,
            crate::orders::Receipt {
                cash: amount("5"),
                qty: amount("10"),
                fee_asset: ZERO,
            },
            now(),
        )?;
        assert_eq!(
            crate::orders::Portfolio::load(&c2, &cfg, now())?.cash,
            amount("12.34")
        );
        // Second defense: even if execution_cash was already updated at height >= proof_height,
        // reconciling the fill must not deduct the buy cost a second time.
        let mut intent2 = crate::orders::Intent::plan(
            &crate::protocol::Fill {
                id: "buy:100:1".into(),
                market: "100".into(),
                ..fill
            },
            1,
            amount("5"),
            amount("0.55"),
            amount("0.5"),
            q,
        );
        intent2.status = crate::orders::Status::Pending;
        assert!(intent2.reserve(&c2)?);
        db::put(&c2, "execution_cash", &"7.34")?;
        db::put(&c2, "execution_cash_height", &205u64)?;
        db::put(&c2, "cash_dirty", &false)?;
        db::put(&c2, "proof_height:100", &205u64)?;
        crate::orders::reconcile(
            &c2,
            &cfg,
            &intent2.hash,
            crate::orders::Status::Filled,
            crate::orders::Receipt {
                cash: amount("5"),
                qty: amount("10"),
                fee_asset: ZERO,
            },
            now(),
        )?;
        assert_eq!(
            crate::orders::Portfolio::load(&c2, &cfg, now())?.cash,
            amount("7.34"),
            "already-included on-chain fill must not be deducted a second time"
        );
        Ok(())
    }

    #[tokio::test]
    async fn live_check_reads_where_the_resident_process_would() -> Result<()> {
        let (cfg, _) = settings()?;
        let funded = || Chain {
            cash: amount("12.34").0,
            listed: vec![listing(now())],
            ..Chain::default()
        };
        // The node asked first is twenty seconds behind, the other one is not.
        let lagging = Arc::new(Mutex::new(Chain {
            behind: 45,
            ..funded()
        }));
        let state = Arc::new(Mutex::new(funded()));
        let (behind, srv) = (server(lagging).await?, server(state.clone()).await?);
        let nodes = vec![behind.url.clone(), srv.url.clone()];
        let http = ReadClients::local_nodes(nodes, vec![Url::parse("ws://127.0.0.1:1/")?])?;
        let venue = Venue::local(Signer::ephemeral(false)?, srv.url.join("v1/")?)?;
        let r = inspect(&cfg, &http, venue, PreflightContext::default()).await?;
        assert_eq!((&r["problems"], &r["ready"]), (&json!([]), &json!(true)));
        assert_eq!(r["usdt"], "12.34");
        assert_eq!(http.leader(), 1);
        // With no other node to ask, the node that is behind is one to replace.
        let r = run(&cfg, &behind, Signer::ephemeral(false)?).await?;
        let problems = r["problems"].as_array().unwrap();
        let why = problems[0].as_str().unwrap();
        // A block time is in whole seconds.
        assert!(
            problems.len() == 1
                && ["20", "21"]
                    .map(|s| format!("BSC 节点落后约 {s} 秒，请换节点"))
                    .contains(&why.to_owned()),
            "{problems:?}"
        );
        assert_eq!(r["ready"], false);
        // A block later than the clock: nothing is wrong with the node.
        state.lock().unwrap().clock = 3 * CLOCK_SKEW_MS;
        let r = run(&cfg, &srv, Signer::ephemeral(false)?).await?;
        assert_eq!(r["problems"], json!([AHEAD_OF_CLOCK]));
        state.lock().unwrap().clock = CLOCK_SKEW_MS / 2;
        let r = run(&cfg, &srv, Signer::ephemeral(false)?).await?;
        assert_eq!(r["problems"], json!([]));
        Ok(())
    }

    #[tokio::test]
    async fn live_check_lists_every_gap_and_never_trades() -> Result<()> {
        let (cfg, _) = settings()?;
        let state = Arc::new(Mutex::new(Chain {
            cash: amount("12.34").0,
            listed: vec![listing(now())],
            ..Chain::default()
        }));
        let srv = server(state.clone()).await?;
        // A plain wallet, funded and approved for the one market type listed now.
        let signer = Signer::ephemeral(false)?;
        let wallet = signer.wallet.clone();
        let r = run(&cfg, &srv, signer).await?;
        assert_eq!(r["problems"], json!([]));
        assert_eq!(r["ready"], true);
        assert_eq!(
            (&r["kind"], &r["wallet"], &r["signer"]),
            (&json!("eoa"), &json!(wallet), &json!(wallet))
        );
        assert_eq!(r["usdt"], "12.34");
        assert_eq!(
            (&r["venue_login"], &r["open_orders"]),
            (&json!(true), &json!(false))
        );
        let listed: Vec<_> = r["approvals"]
            .as_array()
            .unwrap()
            .iter()
            .map(|a| a["listed_now"].clone())
            .collect();
        assert_eq!(listed, [true, false, false, false]);
        assert_eq!(r["approvals"][0]["usdt_allowance"], true);
        assert_eq!(r["approvals"][0]["shares_approved"], true);
        assert_eq!(r["approvals"][3]["shares_approved"], false);
        // The live round, found the way the resident process finds it.
        assert_eq!(r["notes"], json!([]));
        assert_eq!(r["markets"].as_array().unwrap().len(), 1);
        assert_eq!(
            (&r["markets"][0]["id"], &r["markets"][0]["live"]),
            (&json!("77"), &json!(true))
        );
        assert_eq!(
            (
                &r["markets"][0]["markets"],
                &r["markets"][0]["order_delay_ms"]
            ),
            (&json!("普通市场"), &json!(500))
        );

        // A wallet that lets a contract act in its name is no plain wallet to trade from:
        // that contract could move what it holds.
        state.lock().unwrap().lent = true;
        let r = run(&cfg, &srv, Signer::ephemeral(false)?).await?;
        assert_eq!(r["ready"], false);
        let problems = r["problems"].as_array().unwrap();
        assert!(
            problems.len() == 1 && problems[0].as_str().unwrap().contains("是合约钱包"),
            "{problems:?}"
        );
        state.lock().unwrap().lent = false;

        // Short of funds, a manual order open, and no market list: all four types count.
        {
            let mut s = state.lock().unwrap();
            (s.cash, s.open, s.listed) = (amount("1").0, true, vec![]);
        }
        let r = run(&cfg, &srv, Signer::ephemeral(false)?).await?;
        assert_eq!(r["ready"], false);
        let problems = r["problems"].as_array().unwrap();
        assert_eq!(problems.len(), 5, "{problems:?}");
        assert!(problems[0].as_str().unwrap().contains("低于单笔上限"));
        for (i, kind) in [
            (1, "NegRisk 市场"),
            (2, "收益型市场"),
            (3, "收益型 NegRisk 市场"),
        ] {
            assert!(
                problems[i].as_str().unwrap().starts_with(kind),
                "{problems:?}"
            );
        }
        assert!(problems[4].as_str().unwrap().contains("挂单"));
        // No live round is a note, not a problem: the process keeps looking once started.
        assert_eq!(r["markets"], json!([]));
        assert_eq!(r["notes"], json!(["没有找到当前 BTC 5 分钟场次"]));

        // A Predict Account: the wallet has to be a contract and the key its signer.
        {
            let mut s = state.lock().unwrap();
            (s.cash, s.open, s.listed) = (amount("12.34").0, false, vec![listing(now())]);
        }
        let r = run(&cfg, &srv, Signer::ephemeral(true)?).await?;
        assert_eq!(r["problems"].as_array().unwrap().len(), 1);
        assert!(r["problems"][0].as_str().unwrap().contains("不是合约钱包"));
        state.lock().unwrap().code = true;
        state.lock().unwrap().owner = Some(Signer::ephemeral(false)?.wallet);
        let r = run(&cfg, &srv, Signer::ephemeral(true)?).await?;
        assert_eq!(r["problems"], json!(["私钥不是这个 Predict 账户的签名人"]));
        let signer = Signer::ephemeral(true)?;
        state.lock().unwrap().owner = Some(signer.owner.clone());
        let r = run(&cfg, &srv, signer).await?;
        assert_eq!((&r["ready"], &r["kind"]), (&json!(true), &json!("predict")));

        // Only reads and a login: no order, cancel or transaction was ever sent.
        let requests = state.lock().unwrap().requests.clone();
        assert!(requests.iter().any(|r| r.starts_with("POST /v1/auth ")));
        for r in &requests {
            assert!(
                !r.contains("/v1/orders ") && !r.contains("remove") && !r.contains("eth_send"),
                "{r}"
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn live_check_allows_low_cash_with_warning_in_ratio_mode_or_open_positions() -> Result<()>
    {
        let (mut cfg, _) = settings()?;
        cfg.max_order = amount("5");
        let state = Arc::new(Mutex::new(Chain {
            cash: amount("0.69").0,
            listed: vec![listing(now())],
            ..Chain::default()
        }));
        let srv = server(state.clone()).await?;

        // Fixed mode (ratio=0) with no open positions: low balance still blocks startup.
        cfg.ratio = ZERO;
        let r_fixed = run_with(&cfg, &srv, Signer::ephemeral(false)?, false).await?;
        assert_eq!(r_fixed["ready"], false);
        assert!(
            r_fixed["problems"]
                .as_array()
                .unwrap()
                .iter()
                .any(|v| v.as_str().unwrap_or("").contains("低于单笔上限"))
        );

        // Ratio mode (ratio=0.05) with low balance: allowed to start with an explicit warning note.
        cfg.ratio = amount("0.05");
        let r_ratio = run_with(&cfg, &srv, Signer::ephemeral(false)?, false).await?;
        assert_eq!(r_ratio["ready"], true, "{r_ratio}");
        assert_eq!(r_ratio["problems"], json!([]));
        assert!(
            r_ratio["notes"]
                .as_array()
                .unwrap()
                .iter()
                .any(|v| v.as_str().unwrap_or("").contains("低于单笔上限")),
            "{r_ratio}"
        );

        // Fixed mode with open positions: allowed to start to manage & follow-sell open positions.
        cfg.ratio = ZERO;
        let r_open = run_with(&cfg, &srv, Signer::ephemeral(false)?, true).await?;
        assert_eq!(r_open["ready"], true, "{r_open}");
        assert_eq!(r_open["problems"], json!([]));
        assert!(
            r_open["notes"]
                .as_array()
                .unwrap()
                .iter()
                .any(|v| v.as_str().unwrap_or("").contains("低于单笔上限")),
            "{r_open}"
        );

        // B14: Fixed global mode with per-wallet ratio rule: allowed to start with explicit note.
        let r_wratio = run_with_ctx(
            &cfg,
            &srv,
            Signer::ephemeral(false)?,
            PreflightContext {
                has_wallet_ratio_rule: true,
                ..Default::default()
            },
        )
        .await?;
        assert_eq!(r_wratio["ready"], true, "{r_wratio}");
        assert!(
            r_wratio["notes"]
                .as_array()
                .unwrap()
                .iter()
                .any(|v| v.as_str().unwrap_or("").contains("单钱包按比例规则")),
            "{r_wratio}"
        );

        // B14: Fixed global mode with unresolved orders: allowed to start so recovery can finish.
        let r_pend = run_with_ctx(
            &cfg,
            &srv,
            Signer::ephemeral(false)?,
            PreflightContext {
                has_unresolved_orders: true,
                ..Default::default()
            },
        )
        .await?;
        assert_eq!(r_pend["ready"], true, "{r_pend}");
        assert!(
            r_pend["notes"]
                .as_array()
                .unwrap()
                .iter()
                .any(|v| v.as_str().unwrap_or("").contains("未完结订单")),
            "{r_pend}"
        );
        Ok(())
    }
}
