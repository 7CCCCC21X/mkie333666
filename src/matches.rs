//! Independent REST evidence. The chain drives paper intents; REST can only reconcile or freeze.
use crate::{
    config::QuantityUnit,
    db,
    protocol::{Direction, Fill, Market, Side, keccak, outcome_id, scalar, timestamp},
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fee_type: Option<String>,
}
pub fn direction(m: &Market, outcome: &Value) -> Result<Direction> {
    let by_token = if let Some(id) = outcome_id(outcome)? {
        Some(*m.tokens.get(&id).context("成交 token 不属于该市场")?)
    } else if !outcome.is_object() {
        scalar(outcome)
            .ok()
            .and_then(|id| m.tokens.get(&id).copied())
    } else {
        None
    };
    let by_name = match outcome
        .get("name")
        .unwrap_or(outcome)
        .as_str()
        .map(str::to_ascii_uppercase)
        .as_deref()
    {
        Some("UP") => Some(Direction::U),
        Some("DOWN") => Some(Direction::D),
        _ => None,
    };
    let d = by_token.or(by_name).context("未知成交结果映射")?;
    ensure!(by_name.is_none_or(|n| n == d), "成交方向与 token ID 冲突");
    if let Some(index) = outcome.get("indexSet") {
        ensure!(
            scalar(index)? == if d == Direction::U { "1" } else { "2" },
            "成交结果序号冲突"
        );
    }
    Ok(d)
}
fn leg_candidates(x: &Value) -> Vec<&str> {
    fn pick<'a>(obj: &'a Value, key: &str) -> Option<&'a str> {
        obj.get(key)
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
    }
    let mut out = Vec::with_capacity(4);
    for cand in [
        pick(x, "maker"),
        pick(x, "signer"),
        x.get("order").and_then(|o| pick(o, "maker")),
        x.get("order").and_then(|o| pick(o, "signer")),
    ]
    .into_iter()
    .flatten()
    {
        if !out
            .iter()
            .any(|prev: &&str| prev.eq_ignore_ascii_case(cand))
        {
            out.push(cand);
        }
    }
    out
}
pub fn legs(
    m: &Market,
    row: &Value,
    targets: &BTreeSet<String>,
    unit: QuantityUnit,
) -> Result<Vec<Leg>> {
    for mid in [row.get("marketId"), row["market"].get("id")]
        .into_iter()
        .flatten()
    {
        ensure!(scalar(mid)? == m.id, "成交市场不符");
    }
    let mut result = vec![];
    let makers = row["makers"].as_array().context("成交缺少 makers")?;
    for (index, x) in std::iter::once(&row["taker"]).chain(makers).enumerate() {
        if x.is_null() {
            continue;
        }
        let cands = leg_candidates(x);
        ensure!(!cands.is_empty(), "未知成交腿 signer/maker");
        // Resolve one canonical address per fill leg: prefer a non-null `maker` (asset holder)
        // matching `targets`, then `signer`, never emitting two legs for the same fill (A06).
        let mut parsed = Vec::with_capacity(cands.len());
        for raw in cands {
            parsed.push(address(raw)?);
        }
        let Some(wallet) = parsed.into_iter().find(|w| targets.contains(w)) else {
            continue;
        };
        let order = scalar(&x["hash"])?.to_ascii_lowercase();
        ensure!(hex(&order, 32), "订单哈希无效");
        // v1 sends `quoteType: "BID"|"ASK"`, v2 sends `side: "BID"|"ASK"` (or "BUY"|"SELL").
        let raw_side = x
            .get("quoteType")
            .or_else(|| x.get("side"))
            .and_then(Value::as_str)
            .map(str::to_ascii_uppercase);
        let side = match raw_side.as_deref() {
            Some("BID" | "BUY") => Side::Buy,
            Some("ASK" | "SELL") => Side::Sell,
            _ => bail!("未知 quoteType/side"),
        };
        // v1 sends `outcome` object/string; v2 sends `positionId` directly on the leg.
        let dir = if let Some(outcome) = x.get("outcome").filter(|v| !v.is_null()) {
            direction(m, outcome)?
        } else if let Some(pid) = outcome_id(x)? {
            *m.tokens.get(&pid).context("成交 positionId 不属于该市场")?
        } else {
            bail!("缺少成交方向或 positionId");
        };
        let amount = scalar(&x["amount"])?;
        let qty = match unit {
            QuantityUnit::Wei => Amount::from_wei(&amount)?,
            QuantityUnit::Shares => amount.parse()?,
        };
        let text = scalar(&x["price"])?;
        // The unit interval makes a price in integer wei unambiguous above 1.
        let price: Amount = if text.contains('.') || text == "1" {
            text.parse()?
        } else {
            Amount::from_wei(&text)?
        };
        ensure!(
            qty > ZERO && price > ZERO && price <= ONE,
            "REST 成交数量或价格无效"
        );
        let (fee, fee_type) = if x["fee"].is_object() {
            let t = scalar(&x["fee"]["type"])?;
            ensure!(
                matches!(t.as_str(), "COLLATERAL" | "SHARES"),
                "未知手续费单位"
            );
            let raw = scalar(&x["fee"]["amount"])?;
            Amount::from_wei(&raw)?;
            (raw, Some(t))
        } else if let Some(v) = x.get("fee").filter(|v| !v.is_null()) {
            let raw = scalar(v)?;
            if raw.contains('.') || raw == "0" || raw == "1" {
                raw.parse::<Amount>()?;
            } else {
                Amount::from_wei(&raw)?;
            }
            (
                raw,
                (m.protocol == crate::protocol::Protocol::Predict).then(|| "COLLATERAL".to_owned()),
            )
        } else {
            (
                "0".to_owned(),
                (m.protocol == crate::protocol::Protocol::Predict).then(|| "COLLATERAL".to_owned()),
            )
        };
        result.push(Leg {
            wallet,
            order,
            side,
            dir,
            taker: index == 0,
            qty,
            price,
            fee,
            fee_type,
        });
    }
    Ok(result)
}
/// The accounts that a leg of a row names.
fn named<'a>(leg: &'a Value, who: &str) -> Option<&'a str> {
    leg_candidates(leg)
        .into_iter()
        .find(|a| a.eq_ignore_ascii_case(who))
}
/// What is kept of a row that the venue's interface listed: what names the trade and says how
/// much it was, the id of its market, how many offers it took, and the legs of `who`. Each row
/// repeats all there is to say of its market, which is the larger half of a short one, and has
/// everybody in it, with the outcome spelled out for each. Stored whole, and once more for
/// each account, such rows were most of what a ledger grew by. Short ones also matter for the
/// form of the table: see `migration.sql`.
pub fn kept(row: &Value, who: Option<&str>) -> Value {
    let Some(all) = row.as_object() else {
        return row.clone();
    };
    let mut out = serde_json::Map::new();
    let mut legs = vec![];
    for (key, value) in all {
        match (key.as_str(), value) {
            ("market", Value::Object(_)) => {
                out.insert(key.clone(), serde_json::json!({"id": value["id"]}));
            }
            ("makers", Value::Array(makers)) => {
                out.insert("makersTotal".into(), makers.len().into());
                legs.extend(makers.iter().map(|leg| (key, leg)));
            }
            ("taker", Value::Object(_)) => legs.push((key, value)),
            (_, Value::Object(_) | Value::Array(_) | Value::Null) => {}
            _ => {
                out.insert(key.clone(), value.clone());
            }
        }
    }
    let Some(who) = who else {
        return Value::Object(out);
    };
    let own = legs
        .into_iter()
        .filter(|(_, leg)| named(leg, who).is_some())
        .map(|(role, leg)| {
            let plain = |(_, v): &(&String, &Value)| !(v.is_object() || v.is_array());
            let fields = leg.as_object().into_iter().flatten().filter(plain);
            let mut own: serde_json::Map<_, _> =
                fields.map(|(k, v)| (k.clone(), v.clone())).collect();
            own.insert("role".into(), role.as_str().into());
            for (of, name) in [
                ("outcome", "name"),
                ("outcome", "indexSet"),
                ("fee", "amount"),
                ("fee", "type"),
            ] {
                if leg[of][name] != Value::Null {
                    own.insert(format!("{of}.{name}"), leg[of][name].clone());
                }
            }
            Value::Object(own)
        });
    out.insert("own".into(), own.collect());
    Value::Object(out)
}
/// The same for a row that an older version stored whole: a leg with its row, or the row by
/// itself. None if there is nothing to cut, or it cannot be read.
pub fn cut_down(stored: &str) -> Option<String> {
    let mut all = serde_json::from_str::<Value>(stored).ok()?;
    let row = match all.get("target") {
        Some(_) => all.get_mut("row")?,
        None => &mut all,
    };
    if !row["makers"].is_array() {
        return None;
    }
    *row = kept(row, None);
    Some(all.to_string())
}
/// Key prefix: a REST leg of a wallet from before the chain side fetched that wallet's fills.
const UNTRACKED: &str = "untracked:";
/// How much later than the block that settled it a REST fill may be stamped, clocks included.
const SETTLE_MS: i64 = 10_000;
#[derive(Clone, Copy, PartialEq)]
enum Source {
    Rest,
    Chain,
}
fn add(c: &Connection, k: &str, m: &str, qty: Amount, source: Source, due: i64) -> Result<()> {
    let old = c
        .prepare_cached("SELECT chain_qty,rest_qty FROM totals WHERE id=?")?
        .query_row([k], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
        })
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
    let executed = ["executedAt", "createdAt", "timestamp"]
        .iter()
        .find_map(|k| row.get(*k).filter(|v| !v.is_null()))
        .and_then(|v| timestamp(v).ok());
    let ceiling = observed.max(now());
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
        // BUG 24: Canonical wallet-independent key for this exact REST fill leg. If this leg was
        // previously ingested under `signer` and later `maker` is added to `targets` (so `legs()`
        // now resolves `maker`), never insert a duplicate `raw` row or double-count `totals`.
        let canon_occ = entries[..i]
            .iter()
            .filter(|x| x.order == leg.order && x.side == leg.side && x.dir == leg.dir)
            .count();
        let canon_kv = format!(
            "rest_leg:{}",
            keccak(format!(
                "{tx}:{}:{}:{}:{}:{event}:{canon_occ}",
                leg.order, m.id, leg.dir, leg.side
            ))
        );
        if let Some(prev_wallet) = db::get::<String>(c, &canon_kv)?
            && prev_wallet != leg.wallet
        {
            if let Some(t) = executed {
                crate::follow::record_activity_ts(
                    c,
                    &format!("last_bet_rest:{}", leg.wallet),
                    t,
                    ceiling,
                )?;
            }
            continue;
        }
        let id = keccak(format!("{key}:{event}:{occurrence}"));
        // The leg itself has what the row says of the account.
        let payload = serde_json::json!({"row":kept(row, None),"target":leg});
        if !db::raw(c, "rest", &id, observed, &payload)? {
            let prev: String = c
                .prepare_cached("SELECT payload FROM raw WHERE source='rest' AND id=?")?
                .query_row([&id], |r| r.get(0))?;
            if serde_json::from_str::<Value>(&prev)?["target"] != payload["target"] {
                db::lock(c, &m.id, "同键成交信息冲突，无法归并")?;
                db::audit(c, "conflict", &payload)?;
            } else if let Some(t) = executed {
                // Already-archived verified market REST fill still updates the display
                // activity index without double-counting `totals` or funds (A10).
                crate::follow::record_activity_ts(
                    c,
                    &format!("last_bet_rest:{}", leg.wallet),
                    t,
                    ceiling,
                )?;
            }
            continue;
        }
        db::put(c, &canon_kv, &leg.wallet)?;
        add(c, &key, &m.id, leg.qty, Source::Rest, observed + grace)?;
        if let Some(t) = executed {
            crate::follow::record_activity_ts(
                c,
                &format!("last_bet_rest:{}", leg.wallet),
                t,
                ceiling,
            )?;
        }
        // A wallet added while the market runs: REST lists its earlier fills as well, and the
        // chain side has none of them. Such a leg alone is no sign of a missed log.
        let since = db::get::<i64>(c, &format!("{}{}", crate::monitor::TRACKED, leg.wallet))?;
        if let (Some(t), Some(since)) = (executed, since)
            && t < since + SETTLE_MS
        {
            db::put(c, &format!("{UNTRACKED}{key}"), &true)?;
        }
        stored += 1;
    }
    Ok(stored)
}
/// Why a round is frozen over the totals of the two sources. When the confirmed record is
/// far behind at `time`, the chain's side cannot be complete, and the reason says that
/// instead: nothing then tells that the sources disagree. The round is frozen all the
/// same, since its fills cannot be checked.
fn difference(c: &Connection, time: i64) -> Result<&'static str> {
    let recorded = db::get::<Value>(c, "head")?.and_then(|head| head["time"].as_i64());
    Ok(match recorded {
        Some(made) if time.saturating_sub(made) > crate::net::chain::RECORD_LATE_MS => {
            RECORD_BEHIND
        }
        _ => "双源数量不一致，请核对",
    })
}
/// See [`difference`].
pub const RECORD_BEHIND: &str = "链上记录落后，这一场的成交无法核对";
pub fn check_due(c: &Connection, time: i64) -> Result<usize> {
    let mut q = c.prepare_cached(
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
    // Read at the first difference only.
    let mut deleted = None;
    for (k, m, chain, rest) in due {
        let untracked = format!("{UNTRACKED}{k}");
        let before = db::flag(c, &untracked)?;
        let mut left = false;
        if chain != rest && !(before && chain == "0") {
            // The key names the wallet after the transaction hash.
            let wallet = k.split(':').nth(1).unwrap_or_default();
            if deleted.is_none() {
                deleted = Some(crate::follow::deleted(c)?);
            }
            left = deleted.as_ref().is_some_and(|d| d.contains_key(wallet));
        }
        if chain != rest && before && chain == "0" {
            db::audit(
                c,
                "untracked",
                serde_json::json!({"key":k,"chain":chain,"rest":rest}),
            )?;
        } else if chain != rest && left {
            // A wallet deleted since. Each side stops reading its fills when it learns of
            // that, not at the same fill, so their totals say nothing about a missed log.
            db::audit(
                c,
                "deleted_wallet",
                serde_json::json!({"key":k,"chain":chain,"rest":rest}),
            )?;
        } else if chain != rest {
            db::lock(c, &m, difference(c, time)?)?;
            db::audit(
                c,
                "mismatch",
                serde_json::json!({"key":k,"chain":chain,"rest":rest}),
            )?;
            bad += 1;
        }
        if before {
            c.prepare_cached("DELETE FROM kv WHERE key=?")?
                .execute([&untracked])?;
        }
        c.prepare_cached("UPDATE totals SET checked=1,due_ms=NULL WHERE id=?")?
            .execute([k])?;
    }
    Ok(bad)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const WHO: &str = "0x00000000000000000000000000000000000000a1";
    /// A trade as the interface lists it: everybody in it, and all there is of its market.
    fn row(amount: &str) -> Value {
        let leg = |who: &str, name: &str| {
            json!({"signer": who, "quoteType": "Ask", "amount": amount, "price": "0.5",
                "hash": keccak(name), "outcome": {"name": "Up", "indexSet": 1, "status": null},
                "fee": {"amount": "1", "type": "SHARES"}})
        };
        let other = |n: u64| leg(&format!("0x{n:040x}"), &format!("o{n}"));
        json!({
            "market": {"id": 77, "title": "BTC", "description": "x".repeat(2_000)},
            "taker": {"signer": format!("0x{:040x}", 7), "quoteType": "Bid", "amount": "30",
                "price": "0.5", "hash": keccak("t"), "outcome": {"name": "Up", "indexSet": 1}},
            "makers": [other(1), leg(&WHO.to_uppercase().replace("0X", "0x"), "his"), other(2)],
            "amountFilled": "30", "priceExecuted": "0.5", "settlementId": "s1",
            "transactionHash": keccak("tx"), "executedAt": "2027-01-02T15:53:04.000Z",
        })
    }
    fn market() -> Result<Market> {
        let mut m = crate::config::read_json::<crate::replay::Simulation>("simulation.json")?
            .market(std::path::Path::new("fixtures"))?;
        m.id = "77".into();
        Ok(m)
    }

    /// A trade is stored by what names it and the leg of the account, without the others in it
    /// and the description of its market. Listed again, it is the same trade: nothing is
    /// added. With another amount it still stops the market, also where an older version
    /// stored the whole row.
    #[test]
    fn a_listed_trade_is_stored_without_its_market_and_the_others_in_it() -> Result<()> {
        let whole = row("10");
        let trade = json!({
            "market": {"id": 77}, "makersTotal": 3, "amountFilled": "30",
            "priceExecuted": "0.5", "settlementId": "s1", "transactionHash": keccak("tx"),
            "executedAt": "2027-01-02T15:53:04.000Z",
        });
        assert_eq!(kept(&whole, None), trade);
        // For an account, also what it did itself.
        let of = |who: &str| kept(&whole, Some(who));
        let own = json!([{
            "role": "makers", "signer": whole["makers"][1]["signer"], "hash": keccak("his"),
            "quoteType": "Ask", "amount": "10", "price": "0.5", "outcome.name": "Up",
            "outcome.indexSet": 1, "fee.amount": "1", "fee.type": "SHARES",
        }]);
        let mut with = trade.clone();
        with["own"] = own;
        assert_eq!(of(WHO), with);
        let taker = of(whole["taker"]["signer"].as_str().unwrap());
        assert_eq!(taker["own"][0]["role"], "taker");
        assert_eq!(taker["own"][0]["hash"], keccak("t"));
        assert_eq!(of("0x0")["own"], json!([]));
        // What is no row of the kind is left as it is.
        assert_eq!(kept(&json!({"a": 1}), None), json!({"a": 1}));
        assert_eq!(kept(&json!([1]), Some(WHO)), json!([1]));
        // Each fits into a quarter of a page, with the longest numbers.
        assert!(of(WHO).to_string().len() < 800, "{}", of(WHO));

        let m = market()?;
        let targets = BTreeSet::from([WHO.to_owned()]);
        let read = |c: &Connection, row: &Value| {
            record(c, &m, row, &targets, QuantityUnit::Shares, 1_000, 30_000)
        };
        for older in [false, true] {
            let c = db::memory()?;
            assert_eq!(read(&c, &whole)?, 1);
            let stored = || -> Result<String> {
                Ok(
                    c.query_row("SELECT payload FROM raw WHERE source='rest'", [], |r| {
                        r.get(0)
                    })?,
                )
            };
            let leg: Value = serde_json::from_str(&stored()?)?;
            assert_eq!(leg["row"], trade);
            assert!(stored()?.len() < 800, "{leg}");
            if older {
                let whole = json!({"row": whole, "target": leg["target"]}).to_string();
                c.execute("UPDATE raw SET payload=? WHERE source='rest'", [&whole])?;
                // The same is left of it as of a new one. That is not cut a second time.
                let short = cut_down(&whole).context("nothing was cut")?;
                assert_eq!(serde_json::from_str::<Value>(&short)?, leg);
                assert_eq!(cut_down(&short), None);
            }
            assert_eq!(read(&c, &whole)?, 0);
            assert!(!db::flag(&c, "lock:77")?);
            let sum: String = c.query_row("SELECT rest_qty FROM totals", [], |r| r.get(0))?;
            assert_eq!(sum, "10000000000000000000");
            assert_eq!(read(&c, &row("11"))?, 0);
            assert!(db::flag(&c, "lock:77")?, "older {older}");
        }
        // A row that was stored by itself, for an account.
        let by_itself = cut_down(&whole.to_string()).context("nothing was cut")?;
        assert_eq!(serde_json::from_str::<Value>(&by_itself)?, trade);
        assert_eq!(cut_down(&by_itself), None);
        for other in ["", "{}", "[1]", r#"{"row":{},"target":{"wallet":"0x1"}}"#] {
            assert_eq!(cut_down(other), None, "{other}");
        }
        Ok(())
    }
}
