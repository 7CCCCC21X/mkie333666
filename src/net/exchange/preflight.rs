//! Only view calls. In particular, an absent allowance is reported, never changed.
use super::{
    Exchange, State,
    signing::{Signer, VALIDATOR},
    venue::Venue,
};
use crate::{
    config::{Config, EXCHANGES, USDT},
    db,
    net::{
        Network,
        http::ReadClients,
        positions::{conditional_tokens, tokens_for},
        predict::discover,
    },
    protocol::{Market, keccak, scalar, topic_address},
    units::*,
};
use anyhow::{Context, Result, ensure};
use ethnum::U256;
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

/// `live-check`: the checks made before trading, run once and reported together.
/// View calls, one market list and a venue login only. Nothing is signed for the
/// chain, no allowance is changed and no order is sent.
pub(super) async fn check(cfg: &Config, signer: Signer) -> Result<Value> {
    let http = ReadClients::load()?;
    ensure!(http.has_api(), "缺少 PREDICT_API_KEY");
    inspect(cfg, &http, Venue::new(signer)?).await
}
async fn inspect(cfg: &Config, http: &ReadClients, venue: Venue) -> Result<Value> {
    let signer = &venue.signer;
    let wallet = signer.wallet.as_str();
    let mut problems: Vec<String> = vec![];
    http.check_chain().await?;
    // The confirmed height the resident process reads balances at.
    let h = http
        .tip()
        .await?
        .checked_sub(cfg.blocks)
        .context("尚无确认高度")?;
    let lag = now() - http.header(h).await?.time;
    if lag > cfg.reconcile_ms.min(10000) {
        problems.push(format!("BSC 节点落后约 {} 秒，请换节点", lag / 1000));
    }
    if http.contract(wallet, h).await? != signer.smart {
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
        problems.push(format!("USDT 余额 {cash} 低于单笔上限 {}", cfg.max_order));
    }
    // Exchanges of the markets listed now. If none can be read, all four count.
    let query = [
        ("first", "100".to_owned()),
        ("marketVariant", "CRYPTO_UP_DOWN".to_owned()),
    ];
    let mut listed = BTreeSet::new();
    if let Ok(Some(page)) = http.get("markets", &query).await {
        for info in page["data"].as_array().into_iter().flatten() {
            if let Ok(m) = discover(info, cfg, now()) {
                listed.insert(m.exchange);
            }
        }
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
    let login = venue.jwt().await;
    let open_orders = match &login {
        Ok(_) => match venue.no_open_orders().await {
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
impl Exchange {
    pub(super) async fn verify_owner(&self, http: &ReadClients) -> Result<()> {
        http.check_chain().await?;
        let height = http.tip().await?;
        let signer = &self.api.signer;
        ensure!(
            http.contract(&signer.wallet, height).await? == signer.smart,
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
    pub(super) async fn snapshot(&self, net: &Network, ms: Vec<Market>) -> Result<()> {
        let t = now();
        let account = &self.api.signer.wallet;
        let h = net
            .http
            .tip()
            .await?
            .checked_sub(net.cfg.blocks)
            .context("尚无确认高度")?;
        let head = net.http.header(h).await?;
        ensure!(
            (0..=net.cfg.reconcile_ms.min(10000)).contains(&(t - head.time)),
            "执行钱包所在节点落后"
        );
        let (cash, orders_clear) =
            tokio::try_join!(net.http.balance(account, h), self.api.no_open_orders())?;
        let mut states = vec![];
        for m in &ms {
            let accounts = std::slice::from_ref(account);
            let spenders = [account.as_str(), m.exchange.as_str()];
            let owner = [account.as_str()];
            let (allowance, can_sell, nonce, shares) = tokio::try_join!(
                view(&net.http, USDT, "allowance(address,address)", &spenders, h),
                view(
                    &net.http,
                    conditional_tokens(m),
                    "isApprovedForAll(address,address)",
                    &spenders,
                    h
                ),
                view(&net.http, &m.exchange, "nonces(address)", &owner, h),
                net.http.holdings(m, accounts, &head)
            )?;
            let [up, down] = *shares.entries.get(account).context("本人持仓不全")?;
            states.push((
                m.id.clone(),
                State {
                    time: t,
                    height: h,
                    cash,
                    allowance: Amount(u128::try_from(allowance).unwrap_or(u128::MAX)),
                    can_sell: can_sell == U256::ONE,
                    up,
                    down,
                    nonce: nonce.to_string(),
                    orders_clear,
                },
            ));
        }
        if net.http.header(h).await?.hash != head.hash {
            net.reorg().await?;
            anyhow::bail!("钱包核对时出现重组")
        }
        let cfg = net.cfg.clone();
        net.db
            .atomic(move |c| {
                ensure!(!db::flag(c, "reorg")?, "链重组停机中");
                let p = crate::orders::Portfolio::load(c, &cfg, t)?;
                let mut ok = orders_clear;
                for (id, s) in states {
                    if let Some(pos) = p.positions.get(&id) {
                        let actual = if pos.dir == crate::protocol::Direction::U {
                            s.up
                        } else {
                            s.down
                        };
                        if actual < pos.qty && !db::pending(c, Some(&id))? {
                            db::lock(c, &id, "本人可卖份额低于策略净持仓")?;
                            ok = false;
                        }
                    }
                    db::put(c, &format!("funds:{id}"), &s)?;
                }
                db::put(c, "funds_ready", &ok)?;
                db::put(c, "execution_cash", &cash)?;
                Ok(())
            })
            .await
    }
    pub(super) async fn balances(&self, net: &Network) -> Result<()> {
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
            let ok = self.snapshot(net, ms).await.is_ok();
            if !ok {
                net.db.atomic(|c| db::put(c, "funds_ready", &false)).await?
            }
            net.health("执行钱包核对", ok).await?;
            sleep(Duration::from_millis(net.cfg.review_ms.min(3000))).await
        }
    }
}

#[cfg(test)]
mod tests {
    //! Loopback only: a fake node and venue. Nothing leaves the machine.
    use super::*;
    use crate::net::tests::{Mock, amount, block, rpc, settings};
    use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
    use std::sync::{Arc, Mutex};
    use url::Url;

    #[derive(Default)]
    struct Chain {
        code: bool,
        owner: Option<String>,
        cash: u128,
        listed: Vec<Value>,
        open: bool,
        requests: Vec<String>,
    }
    /// ABI argument `i` of a call, as an address.
    fn argument(data: &str, i: usize) -> String {
        format!("0x{}", &data[10 + 64 * i + 24..10 + 64 * (i + 1)])
    }
    fn listing(t: i64) -> Value {
        json!({"id":77,"marketVariant":"CRYPTO_UP_DOWN",
            "variantData":{"type":"CRYPTO_UP_DOWN","priceFeedSymbol":"BTCUSDT"},
            "startsAt":t-5000,"endsAt":t+295000,"isNegRisk":false,"isYieldBearing":false,
            "feeRateBps":100,"feeExponent":1,"decimalPrecision":2,"minOrderSize":"0.01",
            "minOrderValue":"1","status":"OPEN",
            "outcomes":[{"name":"Up","indexSet":1,"onChainId":"100"},
                        {"name":"Down","indexSet":2,"onChainId":"200"}]})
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
                p if p.starts_with("/v1/markets?") => ok(json!(s.listed)),
                "/" => match method {
                    "eth_chainId" => rpc(json!("0x38")),
                    "eth_blockNumber" => rpc(json!("0x36")),
                    "eth_getBlockByNumber" => {
                        let n = hex_height(&scalar(&b["params"][0]).unwrap()).unwrap();
                        rpc(block(n, now()))
                    }
                    "eth_getCode" => rpc(json!(if s.code { "0x6012" } else { "0x" })),
                    "eth_call" => {
                        // Reads at the confirmed height, three blocks below the tip.
                        assert_eq!(b["params"][1], "0x33");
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
        let http = ReadClients::local(srv.url.clone(), Url::parse("ws://127.0.0.1:1/")?)?;
        inspect(cfg, &http, Venue::local(signer, srv.url.join("v1/")?)?).await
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
}
