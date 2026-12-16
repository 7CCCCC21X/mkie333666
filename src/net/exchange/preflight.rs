//! Only view calls. In particular, an absent allowance is reported, never changed.
use super::{Exchange, State, signing::VALIDATOR};
use crate::{
    config::USDT,
    db,
    net::{Network, http::ReadClients, positions::conditional_tokens},
    protocol::{Market, keccak, scalar, topic_address},
    units::*,
};
use anyhow::{Context, Result, ensure};
use ethnum::U256;
use serde_json::json;
use std::time::Duration;
use tokio::time::sleep;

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
