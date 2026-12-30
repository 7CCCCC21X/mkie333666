//! What an account does on Polymarket: reading its trades, the round each belongs to, and
//! what of them the ledger does not have yet.
use super::id;
use crate::{
    config::Config,
    db,
    protocol::{Direction, Fill, MIN_SHARES, Market, Side, scalar, timestamp},
    units::{Amount, ZERO, address, clip, hex},
};
use anyhow::{Context, Result, ensure};
use rusqlite::Connection;
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Where the fills taken in from Polymarket are kept in `raw`.
pub const SOURCE: &str = "poly";
/// How the id of every one of them begins.
pub const FILL_ID: &str = "poly:";

/// One trade, or one piece of an order, of an account on Polymarket.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Trade {
    /// The address of the account.
    pub account: String,
    pub tx: String,
    /// The market by its name in links, such as `btc-updown-5m-1767139200`.
    pub slug: String,
    pub side: Side,
    /// None in a market that is not about up or down.
    pub outcome: Option<Direction>,
    pub qty: Amount,
    pub price: Amount,
    /// In milliseconds. The service gives whole seconds.
    pub time: i64,
    /// The name the account goes by there. Empty when it has chosen none.
    pub name: String,
}

/// The first field of these names that is there. The data service and the live feed spell
/// them differently.
fn field<'a>(v: &'a Value, names: &[&str]) -> Option<&'a Value> {
    names.iter().find_map(|n| v.get(n).filter(|x| !x.is_null()))
}
fn text(v: &Value, names: &[&str]) -> Result<String> {
    scalar(field(v, names).with_context(|| format!("Poly 成交缺少 {}", names[0]))?)
}
/// A size or a price. Both come as numbers that a computer has rounded, 0.52 as
/// 0.5200000000000001 for one. Six decimals are what the money there has.
fn number(v: &Value, names: &[&str]) -> Result<Amount> {
    let raw = text(v, names)?;
    let x: f64 = raw.trim().parse().context("Poly 成交的数值无法识别")?;
    ensure!((0.0..1e12).contains(&x), "Poly 成交的数值超出范围");
    format!("{x:.6}").parse()
}
/// Reads one trade as the data service (`/v2/trades`) or the live feed gives it.
pub fn trade(v: &Value) -> Result<Trade> {
    let tx = text(v, &["transaction_hash", "transactionHash"])?.to_ascii_lowercase();
    ensure!(hex(&tx, 32), "Poly 成交没有交易哈希");
    let side = match text(v, &["side"])?.to_ascii_uppercase().as_str() {
        "BUY" => Side::Buy,
        "SELL" => Side::Sell,
        other => anyhow::bail!("Poly 成交方向无法识别：{}", clip(other, 16)),
    };
    let outcome = field(v, &["outcome"])
        .and_then(Value::as_str)
        .and_then(|o| match o.trim().to_ascii_uppercase().as_str() {
            "UP" => Some(Direction::U),
            "DOWN" => Some(Direction::D),
            _ => None,
        });
    let (qty, price) = (number(v, &["size"])?, number(v, &["price"])?);
    ensure!(
        qty > ZERO && price > ZERO && price < crate::units::ONE,
        "Poly 成交的数量或价格无效"
    );
    // An account without a name of its own is called by its address and a number.
    let name = field(v, &["name"])
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|n| !n.to_ascii_lowercase().starts_with("0x"))
        .map(|n| clip(&crate::units::clean(n), 32))
        .unwrap_or_default();
    Ok(Trade {
        account: address(&text(v, &["proxy_wallet", "proxyWallet"])?)?,
        tx,
        slug: field(v, &["slug"])
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_ascii_lowercase(),
        side,
        outcome,
        qty,
        price,
        time: timestamp(field(v, &["timestamp"]).context("Poly 成交缺少时间")?)?,
        name,
    })
}
impl Trade {
    /// Names what the account did on one side of one market in one transaction. An order
    /// that is filled in pieces has several rows with the same key.
    pub fn key(&self) -> String {
        let dir = self
            .outcome
            .map_or_else(|| "-".to_owned(), |d| d.to_string());
        format!(
            "{FILL_ID}{}:{}:{}:{dir}:{}",
            self.tx, self.account, self.slug, self.side
        )
    }
}

/// How the names of the rounds we trade begin on Polymarket. None for a length of round that
/// it names in another way.
pub fn series(cfg: &Config) -> Option<String> {
    matches!(cfg.seconds, 300 | 900).then(|| {
        format!(
            "{}-updown-{}m-",
            cfg.asset.to_ascii_lowercase(),
            cfg.seconds / 60
        )
    })
}
/// When the round of this name starts, in milliseconds. None for any other market.
pub fn round_start(series: &str, slug: &str) -> Option<i64> {
    let digits = slug.strip_prefix(series)?;
    (digits.len() == 10 && digits.bytes().all(|b| b.is_ascii_digit()))
        .then(|| digits.parse::<i64>().ok()?.checked_mul(1000))
        .flatten()
}
/// The name of the round that starts at `start`, in milliseconds.
pub fn round_name(series: &str, start: i64) -> String {
    format!("{series}{}", start / 1000)
}

/// All that one source has told of the rows with one key.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Total {
    pub qty: Amount,
    pub cash: Amount,
}
impl Total {
    pub fn add(&mut self, t: &Trade) -> Result<()> {
        self.qty = self.qty.plus(t.qty)?;
        self.cash = self.cash.plus(t.qty.cost(t.price)?)?;
        Ok(())
    }
}

/// What the ledger does not have yet of the trades with the key of `t`, of which `total` is
/// known now, as a fill in the round `m`. None when it has them all. The live feed and the
/// data service tell of the same trades, each at its own time and either of them perhaps
/// not of every piece, so what counts is how much there is of them and not how often.
pub fn fresh(c: &Connection, t: &Trade, total: Total, m: &Market) -> Result<Option<Fill>> {
    let dir = t.outcome.context("Poly 成交没有涨跌方向")?;
    let key = t.key();
    let (mut had, mut rows) = (Total::default(), 0);
    let mut q = c.prepare_cached(
        "SELECT payload FROM raw WHERE source='poly' AND id>?1||':' AND id<?1||';'",
    )?;
    for payload in q.query_map([&key], |r| r.get::<_, String>(0))? {
        let f: Fill = serde_json::from_str(&payload?)?;
        had.qty = had.qty.plus(f.qty)?;
        had.cash = had.cash.plus(f.cash)?;
        rows += 1;
    }
    let qty = total.qty.saturating_sub(had.qty);
    // The two round a size each in its own way.
    if qty < MIN_SHARES {
        return Ok(None);
    }
    let cash = match total.cash.saturating_sub(had.cash) {
        cash if cash > ZERO && cash < qty => cash,
        _ => qty.cost(t.price)?,
    };
    Ok(Some(Fill {
        id: format!("{key}:{rows}"),
        tx: t.tx.clone(),
        hash: String::new(),
        wallet: id(&t.account),
        // Its place among the account's fills is given when it goes into the ledger.
        block: 0,
        index: 0,
        time: t.time,
        market: m.id.clone(),
        side: t.side,
        dir,
        // Neither source says whether the account took an offer or had one taken.
        taker: true,
        qty,
        cash,
        fee: ZERO,
        fee_in_cash: true,
    }))
}

/// The sales the ledger has of an account on one side of a round.
#[derive(Debug, Default, Serialize, Deserialize)]
struct Sold {
    /// When the newest of them was made.
    at: i64,
    /// Those of more shares than the ledger had: when, and how many too many.
    over: Vec<(i64, Amount)>,
}
/// Notes the sale `f`, of which the ledger had `before` shares, and corrects a buy that
/// comes after a sale made later than it. Returns whether `f` is such a buy: it is not
/// copied, and of its shares only those still count that no later sale has used up.
pub(crate) fn settle_order(c: &Connection, f: &mut Fill, before: Amount) -> Result<bool> {
    let key = format!("poly_sold:{}:{}:{}", f.market, f.wallet, f.dir);
    let mut sold = db::get::<Sold>(c, &key)?.unwrap_or_default();
    if f.side == Side::Sell {
        sold.at = sold.at.max(f.time);
        let over = f.qty.saturating_sub(before);
        if over > ZERO {
            sold.over.push((f.time, over));
        }
        db::put(c, &key, &sold)?;
        return Ok(false);
    }
    // Times are whole seconds. Of two in the same second the one that comes later may still
    // be the earlier one.
    if f.time > sold.at {
        return Ok(false);
    }
    let mut left = f.qty;
    for (at, over) in &mut sold.over {
        if *at >= f.time {
            let used = left.min(*over);
            (left, *over) = (left.minus(used)?, over.minus(used)?);
        }
    }
    if left < f.qty {
        (f.cash, f.qty) = (f.cash.ratio(left, f.qty)?, left);
        sold.over.retain(|(_, over)| *over > ZERO);
        db::put(c, &key, &sold)?;
    }
    Ok(true)
}

/// Whether the decision with this id is about a fill of a trader, on either site. The others
/// are orders that the bot makes up for shares it is short of.
pub fn is_fill(id: &str) -> bool {
    id.starts_with(crate::protocol::FILL_ID) || id.starts_with(FILL_ID)
}

/// How long it takes from a bet there until the bot knows of it: the middle one of the latest,
/// and how many those are.
pub fn delay(c: &Connection) -> Result<Option<(i64, usize)>> {
    let mut q = c.prepare_cached(
        "SELECT observed_ms-source_ms FROM (
             SELECT id,source_ms,observed_ms,history FROM decisions ORDER BY rowid DESC LIMIT 5000
         ) WHERE history=0 AND id>'poly:' AND id<'poly;' LIMIT 200",
    )?;
    let mut all = q
        .query_map([], |r| r.get::<_, i64>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    all.sort_unstable();
    Ok(all.get(all.len() / 2).map(|ms| (*ms, all.len())))
}
