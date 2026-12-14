//! Independent REST evidence. The chain drives paper intents; REST can only reconcile or freeze.
use crate::{
    config::QuantityUnit,
    db,
    protocol::{Direction, Fill, Market, Side, keccak, scalar},
    units::*,
};
use anyhow::{Context, Result, bail, ensure};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeSet;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Leg {
    pub wallet: String,
    pub order: String,
    pub side: Side,
    pub dir: Direction,
    pub taker: bool,
    pub qty: Amount,
    pub price: Amount,
    pub fee: String,
}
pub fn direction(m: &Market, outcome: &Value) -> Result<Direction> {
    let id = outcome
        .get("onChainId")
        .or_else(|| outcome.get("tokenId"))
        .unwrap_or(outcome);
    if let Ok(token) = scalar(id)
        && let Some(d) = m.tokens.get(&token)
    {
        return Ok(*d);
    }
    match outcome
        .get("name")
        .unwrap_or(outcome)
        .as_str()
        .map(str::to_ascii_uppercase)
        .as_deref()
    {
        Some("UP") => Ok(Direction::U),
        Some("DOWN") => Ok(Direction::D),
        _ => bail!("未知成交结果映射"),
    }
}
pub fn legs(
    m: &Market,
    row: &Value,
    targets: &BTreeSet<String>,
    unit: QuantityUnit,
) -> Result<Vec<Leg>> {
    let mut result = vec![];
    let makers = row["makers"].as_array().context("成交缺少 makers")?;
    for (index, x) in std::iter::once(&row["taker"]).chain(makers).enumerate() {
        let wallet = address(x["signer"].as_str().context("未知成交腿 signer")?)?;
        if !targets.contains(&wallet) {
            continue;
        }
        let order = scalar(&x["hash"])?.to_ascii_lowercase();
        ensure!(hex(&order, 32), "订单哈希无效");
        let side = match x["quoteType"]
            .as_str()
            .map(str::to_ascii_uppercase)
            .as_deref()
        {
            Some("BID") => Side::Buy,
            Some("ASK") => Side::Sell,
            _ => bail!("未知 quoteType"),
        };
        let dir = direction(m, &x["outcome"])?;
        let amount = scalar(&x["amount"])?;
        let qty = match unit {
            QuantityUnit::Wei => Amount::from_wei(&amount)?,
            QuantityUnit::Shares => amount.parse()?,
        };
        let price: Amount = scalar(&x["price"])?.parse()?;
        ensure!(
            qty > ZERO && price > ZERO && price <= ONE,
            "REST 成交数量或价格无效"
        );
        let fee = scalar(&x["fee"])?;
        result.push(Leg {
            wallet,
            order,
            side,
            dir,
            taker: index == 0,
            qty,
            price,
            fee,
        });
    }
    Ok(result)
}
#[derive(Clone, Copy, PartialEq)]
enum Source {
    Rest,
    Chain,
}
fn add(c: &Connection, k: &str, m: &str, qty: Amount, source: Source, due: i64) -> Result<()> {
    let old = c
        .query_row(
            "SELECT chain_qty,rest_qty FROM totals WHERE id=?",
            [k],
            |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)),
        )
        .optional()?;
    let (mut chain, mut rest) = if let Some((a, b)) = old {
        (Amount::from_wei(&a)?, Amount::from_wei(&b)?)
    } else {
        (ZERO, ZERO)
    };
    match source {
        Source::Rest => rest = rest.plus(qty)?,
        Source::Chain => chain = chain.plus(qty)?,
    }
    c.prepare_cached("INSERT INTO totals VALUES(?,?,?,?,?,0) ON CONFLICT(id) DO UPDATE SET chain_qty=excluded.chain_qty,rest_qty=excluded.rest_qty,due_ms=excluded.due_ms,checked=0")?
        .execute(params![k,m,chain.0.to_string(),rest.0.to_string(),due])?;
    Ok(())
}
pub fn chain(c: &Connection, f: &Fill, due: i64) -> Result<()> {
    add(c, &f.match_key(), &f.market, f.qty, Source::Chain, due)
}
pub fn record(
    c: &Connection,
    m: &Market,
    row: &Value,
    targets: &BTreeSet<String>,
    unit: QuantityUnit,
    observed: i64,
    grace: i64,
) -> Result<usize> {
    let entries = legs(m, row, targets, unit)?;
    if entries.is_empty() {
        return Ok(0);
    }
    let tx = scalar(row.get("transactionHash").unwrap_or(&row["txHash"]))?.to_ascii_lowercase();
    ensure!(hex(&tx, 32), "REST 交易哈希无效");
    let event = row
        .get("id")
        .map(scalar)
        .transpose()?
        .unwrap_or_else(|| tx.clone());
    let mut stored = 0;
    for (i, leg) in entries.iter().enumerate() {
        let key = format!(
            "{tx}:{}:{}:{}:{}:{}",
            leg.wallet, leg.order, m.id, leg.dir, leg.side
        );
        // Different increments of the same order may share a tx. Never deduplicate by hash alone.
        let occurrence = entries[..i]
            .iter()
            .filter(|x| {
                x.wallet == leg.wallet
                    && x.order == leg.order
                    && x.side == leg.side
                    && x.dir == leg.dir
            })
            .count();
        let id = keccak(format!("{key}:{event}:{occurrence}"));
        let payload = serde_json::json!({"row":row,"target":leg});
        if !db::raw(c, "rest", &id, observed, &payload)? {
            let prev: String = c.query_row(
                "SELECT payload FROM raw WHERE source='rest' AND id=?",
                [&id],
                |r| r.get(0),
            )?;
            if serde_json::from_str::<Value>(&prev)?["target"] != payload["target"] {
                db::lock(c, &m.id, "同键成交信息冲突，无法归并")?;
                db::audit(c, "conflict", &payload)?;
            }
            continue;
        }
        add(c, &key, &m.id, leg.qty, Source::Rest, observed + grace)?;
        stored += 1;
    }
    Ok(stored)
}
pub fn check_due(c: &Connection, time: i64) -> Result<usize> {
    let mut q = c.prepare(
        "SELECT id,market,chain_qty,rest_qty FROM totals WHERE due_ms<=? AND checked=0 LIMIT 2000",
    )?;
    let due = q
        .query_map([time], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let mut bad = 0;
    for (k, m, chain, rest) in due {
        if chain != rest {
            db::lock(c, &m, "双源数量不一致，请核对")?;
            db::audit(
                c,
                "mismatch",
                serde_json::json!({"key":k,"chain":chain,"rest":rest}),
            )?;
            bad += 1;
        }
        c.execute("UPDATE totals SET checked=1,due_ms=NULL WHERE id=?", [k])?;
    }
    Ok(bad)
}
