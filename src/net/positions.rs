//! ERC-1155 conditional token balances at one confirmed height. The view is kept
//! separate from both wallet cash and the strategy's paper inventory.
use super::{Network, chain::Head, http::ReadClients};
use crate::{
    db,
    engine::Engine,
    protocol::{Direction, Market, keccak, scalar, topic_address},
    units::*,
};
use anyhow::{Context, Result, ensure};
use ethnum::U256;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::{collections::BTreeMap, time::Duration};
use tokio::time::sleep;

pub(super) fn conditional_tokens(m: &Market) -> &'static str {
    if m.protocol == crate::protocol::Protocol::Predict {
        return crate::config::PREDICT_POSITION;
    }
    tokens_for(m.is_yield_bearing, m.is_neg_risk)
}
/// The conditional token contract of a legacy CTF market type.
pub(super) fn tokens_for(yield_bearing: bool, neg_risk: bool) -> &'static str {
    match (yield_bearing, neg_risk) {
        (false, _) => "0x22da1810b194ca018378464a58f6ac2b10c9d244",
        (true, false) => "0x9400f8ad57e9e0f352345935d6d3175975eb1d9f",
        (true, true) => "0xf64b0b318aaf83bd9071110af24d24445719a07f",
    }
}
/// Dynamic arrays in ABI calldata use byte offsets relative to the first argument.
pub(super) fn encode(m: &Market, wallets: &[String]) -> Result<String> {
    let selector = keccak("balanceOfBatch(address[],uint256[])");
    let len = wallets.len() * 2;
    let mut data = format!(
        "{}{:064x}{:064x}{:064x}",
        &selector[..10],
        64,
        96 + 32 * len,
        len
    );
    for wallet in wallets {
        let w = topic_address(&address(wallet)?);
        data.push_str(&w[2..]);
        data.push_str(&w[2..]);
    }
    data.push_str(&format!("{len:064x}"));
    let mut pair = String::new();
    for side in [Direction::U, Direction::D] {
        let token = m
            .tokens
            .iter()
            .find(|(_, d)| **d == side)
            .context("缺少结果代币")?
            .0
            .parse::<U256>()?;
        pair.push_str(&format!("{token:064x}"));
    }
    data.push_str(&pair.repeat(wallets.len()));
    Ok(data)
}
pub(super) fn decode(values: &str, wallets: &[String]) -> Result<BTreeMap<String, [Amount; 2]>> {
    let len = wallets.len() * 2;
    ensure!(hex(values, (len + 2) * 32), "balanceOfBatch 返回数量异常");
    let word = |i: usize| &values[2 + 64 * i..2 + 64 * (i + 1)];
    ensure!(
        Amount::from_hex(word(0))?.0 == 32 && Amount::from_hex(word(1))?.0 == len as u128,
        "balanceOfBatch 返回偏移错误"
    );
    wallets
        .iter()
        .enumerate()
        .map(|(i, w)| {
            Ok((
                w.clone(),
                [
                    Amount::from_hex(word(i * 2 + 2))?,
                    Amount::from_hex(word(i * 2 + 3))?,
                ],
            ))
        })
        .collect()
}
#[derive(Debug, Serialize, Deserialize)]
pub(super) struct Holdings {
    pub block: u64,
    pub observed: i64,
    pub entries: BTreeMap<String, [Amount; 2]>,
}
impl ReadClients {
    pub(super) async fn holdings(
        &self,
        m: &Market,
        wallets: &[String],
        head: &Head,
    ) -> Result<Holdings> {
        let mut entries = BTreeMap::new();
        for chunk in wallets.chunks(48) {
            let data = encode(m, chunk)?;
            let result = self
                .rpc(
                    "eth_call",
                    json!([{"to":conditional_tokens(m),"data":data},format!("0x{:x}",head.height)]),
                )
                .await?;
            entries.extend(decode(&scalar(&result)?, chunk)?);
        }
        Ok(Holdings {
            block: head.height,
            observed: now(),
            entries,
        })
    }
}
impl Network {
    pub(super) async fn positions_once(&self) -> Result<()> {
        let Some(head) = self.db.run(|c| db::get::<Head>(c, "head")).await? else {
            return Ok(());
        };
        let t = now();
        let cache = self.cache.read().await;
        let all_targets = cache.targets.clone();
        // Verify target share balances as soon as Predict opens the upcoming round's orderbook
        // (matching `Network::relevant`) so pre-round trades never fall back to `目标持仓待核验`.
        // Only blocks before a market's end: after end, winning shares settle out without fills.
        let markets = cache
            .markets
            .values()
            .filter(|m| m.trade_open() <= t && m.end > head.time)
            .cloned()
            .collect::<Vec<_>>();
        drop(cache);
        if markets.is_empty() {
            return Ok(());
        }
        let mut snapshots = vec![];
        for m in markets {
            let cfg_sel = self.cfg.clone();
            let w_sel = self.watch.clone();
            let targets_sel = all_targets.clone();
            let mid = m.id.clone();
            let accounts = self
                .db
                .run(move |c| {
                    crate::tier::select_position_targets(c, &cfg_sel, &w_sel, &targets_sel, &mid, t)
                })
                .await?;
            if accounts.is_empty() {
                continue;
            }
            snapshots.push((
                m.id.clone(),
                self.later.holdings(&m, &accounts, &head).await?,
            ));
        }
        if snapshots.is_empty() {
            return Ok(());
        }
        // Whether that block is still on the chain is for the confirmed scan to decide.
        ensure!(
            self.later.header(head.height).await?.hash == head.hash,
            "持仓核对期间区块头变化"
        );
        let woke_any = self
            .db
            .atomic(move |c| {
                if db::flag(c, "reorg")? {
                    return Ok(false);
                }
                let mut woke = false;
                for (id, holdings) in snapshots {
                    for (a, values) in &holdings.entries {
                        Engine::verify_target(
                            c,
                            &id,
                            a,
                            holdings.block,
                            *values,
                            holdings.observed,
                        )?;
                        if values[0] > ZERO || values[1] > ZERO {
                            woke |= crate::tier::on_chain_activity(
                                c,
                                a,
                                &format!("市场 {id} 检测到目标持仓份额"),
                                "shares",
                                holdings.observed,
                            )?;
                        }
                    }
                    let key = format!("holdings:{id}");
                    let mut merged = db::get::<Holdings>(c, &key)?.unwrap_or_else(|| Holdings {
                        block: holdings.block,
                        observed: holdings.observed,
                        entries: BTreeMap::new(),
                    });
                    merged.block = holdings.block;
                    merged.observed = holdings.observed;
                    merged.entries.extend(holdings.entries);
                    db::put(c, &key, &merged)?;
                }
                Ok(woke)
            })
            .await?;
        if woke_any {
            self.signer_wake.notify_one();
        }
        Ok(())
    }
    pub(super) async fn positions_loop(&self) -> Result<()> {
        let mut failures = 0u32;
        loop {
            match self.positions_once().await {
                Ok(()) => {
                    failures = 0;
                    self.health("持仓核对", true).await?;
                    tokio::select! {
                        _ = self.market_wake.notified() => {}
                        _ = sleep(Duration::from_millis(self.cfg.review_ms)) => {}
                    }
                }
                Err(e) => {
                    self.health_of("持仓核对", Err(format!("{e:#}"))).await?;
                    super::backoff(&mut failures).await;
                }
            }
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn batch_decodes_in_wallet_then_up_down_order() -> Result<()> {
        let wallets = vec![format!("0x{:040x}", 1), format!("0x{:040x}", 2)];
        let mut result = "0x".to_owned();
        for n in [32, 4, 10, 20, 30, 40] {
            result.push_str(&format!("{n:064x}"));
        }
        let holdings = decode(&result, &wallets)?;
        assert_eq!(holdings[&wallets[1]], [Amount(30), Amount(40)]);
        assert!(decode(&result, &wallets[..1]).is_err());
        let m = crate::config::read_json::<crate::replay::Simulation>("simulation.json")?
            .market(std::path::Path::new("fixtures"))?;
        let data = encode(&m, &wallets)?;
        assert!(data.starts_with("0x4e1273f4"));
        assert_eq!(data.len(), 10 + 12 * 64);
        assert_eq!(Amount::from_hex(&data[74..138])?.0, 224);
        Ok(())
    }
}
