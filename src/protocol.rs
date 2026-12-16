//! Wire types and exact ABI decoding. Never infer a trader from an order book update.
use crate::{
    config::{EXCHANGES, USDT},
    units::*,
};
use anyhow::{Context, Result, bail, ensure};
use ethnum::U256;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha3::{Digest, Keccak256};
use std::{collections::BTreeMap, fmt, sync::LazyLock};

pub fn keccak(data: impl AsRef<[u8]>) -> String {
    format!("0x{:x}", Keccak256::digest(data))
}
pub static FILLED: LazyLock<String> = LazyLock::new(|| {
    keccak("OrderFilled(bytes32,address,address,uint256,uint256,uint256,uint256,uint256)")
});
pub static TRANSFER: LazyLock<String> =
    LazyLock::new(|| keccak("Transfer(address,address,uint256)"));
pub fn topic_address(a: &str) -> String {
    format!("0x{:0>64}", a.trim_start_matches("0x"))
}
fn indexed(w: &str) -> Result<String> {
    ensure!(
        hex(w, 32) && w[2..26].bytes().all(|b| b == b'0'),
        "非标准 ABI 地址"
    );
    address(&format!("0x{}", &w[26..]))
}
pub fn scalar(v: &Value) -> Result<String> {
    match v {
        Value::String(s) => Ok(s.clone()),
        Value::Number(n) => Ok(n.to_string()),
        _ => bail!("字段应为字符串或整数"),
    }
}
/// An outcome's on-chain token id. The API names it `positionId` and still sends the
/// deprecated `onChainId` beside it; fills may say `tokenId`. Every name present has
/// to give the same id.
pub fn outcome_id(row: &Value) -> Result<Option<String>> {
    let mut id: Option<String> = None;
    for name in ["positionId", "onChainId", "tokenId"] {
        let Some(v) = row.get(name).filter(|v| !v.is_null()) else {
            continue;
        };
        let v = scalar(v)?;
        match &id {
            Some(seen) => ensure!(*seen == v, "结果 ID 不一致"),
            None => id = Some(v),
        }
    }
    Ok(id)
}
/// Same result as `scalar(v)?.parse()`, read in place. A book has hundreds of these.
fn decimal(v: &Value) -> Result<Amount> {
    match v {
        Value::String(s) => s.parse(),
        Value::Number(n) => n.as_str().parse(),
        _ => bail!("字段应为字符串或整数"),
    }
}
pub fn timestamp(v: &Value) -> Result<i64> {
    let s = scalar(v)?;
    if let Ok(t) = s.parse::<i64>() {
        match s.len() {
            10 => return Ok(t * 1000),
            13 => return Ok(t),
            _ => bail!("时间精度未知"),
        }
    }
    Ok(chrono::DateTime::parse_from_rfc3339(&s)?.timestamp_millis())
}
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
pub enum Direction {
    U,
    D,
}
impl Direction {
    pub fn opposite(self) -> Self {
        match self {
            Self::U => Self::D,
            Self::D => Self::U,
        }
    }
    pub fn cn(self) -> &'static str {
        match self {
            Self::U => "涨",
            Self::D => "跌",
        }
    }
}
impl fmt::Display for Direction {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{self:?}")
    }
}
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "UPPERCASE")]
pub enum Side {
    Buy,
    Sell,
}
impl Side {
    pub fn cn(self) -> &'static str {
        match self {
            Self::Buy => "买",
            Self::Sell => "卖",
        }
    }
}
impl fmt::Display for Side {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(match self {
            Self::Buy => "BUY",
            Self::Sell => "SELL",
        })
    }
}

/// The smallest order the venue and its SDK take, 0.01 share. Fewer shares can never be sold.
pub const MIN_SHARES: Amount = Amount(SCALE / 100);

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct Market {
    pub id: String,
    pub asset: String,
    pub seconds: i64,
    pub start: i64,
    pub end: i64,
    pub tokens: BTreeMap<String, Direction>,
    pub exchange: String,
    pub precision: u32,
    pub fee_rate_bps: u32,
    pub fee_exponent: u32,
    /// The smallest order in shares, on either side.
    pub min_qty: Amount,
    /// The smallest buy in USDT. Sells have no value minimum.
    pub min_value: Amount,
    pub is_neg_risk: bool,
    pub is_yield_bearing: bool,
    #[serde(skip)]
    pub valid_until: i64,
}
impl Market {
    pub fn validate(&self) -> Result<()> {
        ensure!(
            !self.id.is_empty()
                && self.id.len() <= 80
                && self
                    .id
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-'),
            "场次 ID 错误"
        );
        ensure!(
            self.start >= 0
                && (1..=86400).contains(&self.seconds)
                && self.end.checked_sub(self.start) == Some(self.seconds * 1000),
            "市场时间无效"
        );
        ensure!(
            self.exchange
                == EXCHANGES[self.is_yield_bearing as usize * 2 + self.is_neg_risk as usize],
            "交易合约不匹配"
        );
        ensure!(
            self.precision <= 18
                && self.fee_exponent <= 18
                && self.min_qty > ZERO
                && self.min_value > ZERO,
            "费率、精度或门槛无效"
        );
        ensure!(
            self.tokens.len() == 2
                && self.tokens.values().any(|d| *d == Direction::U)
                && self.tokens.values().any(|d| *d == Direction::D),
            "涨跌映射不完整"
        );
        for token in self.tokens.keys() {
            let n = token.parse::<U256>()?;
            ensure!(n != U256::ZERO && n.to_string() == *token, "token ID 无效");
        }
        Ok(())
    }
    pub fn tick(&self) -> u128 {
        10u128.pow(18 - self.precision)
    }
    /// Fewer shares than this on one side are worth less than the smallest buy the venue
    /// takes, even at the top price of 1. A trader's own order rounding leaves such rests.
    /// They are not a position: not an exit to wait for and not a second side.
    pub fn leftover(&self) -> Amount {
        self.min_value
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Fill {
    pub id: String,
    pub tx: String,
    pub hash: String,
    pub wallet: String,
    pub block: u64,
    pub index: u64,
    pub time: i64,
    pub market: String,
    pub side: Side,
    pub dir: Direction,
    pub taker: bool,
    pub qty: Amount,
    pub cash: Amount,
    pub fee: Amount,
}
impl Fill {
    pub fn match_key(&self) -> String {
        format!(
            "{}:{}:{}:{}:{}:{}",
            self.tx, self.wallet, self.hash, self.market, self.dir, self.side
        )
    }
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Transfer {
    pub token: String,
    pub from: String,
    pub to: String,
    pub amount: Amount,
    pub block: u64,
    pub index: u64,
    pub tx: String,
    pub time: i64,
}
impl Transfer {
    pub fn id(&self) -> String {
        format!("56:{}:{}", self.tx, self.index)
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Log {
    pub address: String,
    pub transaction_hash: String,
    pub block_number: String,
    pub log_index: String,
    #[serde(default)]
    pub block_timestamp: Option<String>,
    #[serde(default)]
    pub block_hash: Option<String>,
    #[serde(default)]
    pub removed: bool,
    pub topics: Vec<String>,
    pub data: String,
}
impl Log {
    pub fn order(&self) -> Result<(u64, u64)> {
        Ok((
            hex_height(&self.block_number)?,
            hex_height(&self.log_index)?,
        ))
    }
    pub fn id(&self) -> Result<String> {
        ensure!(hex(&self.transaction_hash, 32), "交易哈希错误");
        Ok(format!(
            "56:{}:{}",
            self.transaction_hash.to_ascii_lowercase(),
            hex_height(&self.log_index)?
        ))
    }
    pub fn time(&self) -> Result<i64> {
        let seconds = hex_height(self.block_timestamp.as_deref().context("缺少区块时间")?)?;
        ensure!(seconds < 100_000_000_000, "区块时间超限");
        Ok((seconds * 1000) as i64)
    }
    pub fn owner(&self) -> Result<String> {
        indexed(self.topics.get(2).context("缺少交易者地址")?)
    }
    /// The aggregate leg of a taker: the exchange itself is the counterparty. `decode`
    /// sets `Fill::taker` by the same comparison.
    pub fn taker_leg(&self) -> bool {
        self.topics
            .get(3)
            .and_then(|t| indexed(t).ok())
            .is_some_and(|t| t.eq_ignore_ascii_case(&self.address))
    }
    /// Fragments of one sale that may share a decision: the same order and owner, in the
    /// same role. An order that took liquidity first can rest and be filled as a maker,
    /// by other traders, a moment later.
    pub fn same_sale(&self, other: &Self) -> bool {
        self.topics.len() == 4
            && other.topics.len() == 4
            && self.topics[1].eq_ignore_ascii_case(&other.topics[1])
            && self.topics[2].eq_ignore_ascii_case(&other.topics[2])
            && self.address.eq_ignore_ascii_case(&other.address)
            && self.taker_leg() == other.taker_leg()
            && self
                .asset()
                .is_ok_and(|a| other.asset().is_ok_and(|b| a == b))
    }
    pub fn transfer(&self) -> Result<Transfer> {
        ensure!(
            !self.removed
                && self.address.eq_ignore_ascii_case(USDT)
                && self.topics.len() == 3
                && self.topics[0].eq_ignore_ascii_case(&TRANSFER)
                && hex(&self.data, 32),
            "非标准 BSC USDT Transfer"
        );
        self.id()?;
        let (block, index) = self.order()?;
        Ok(Transfer {
            block,
            index,
            token: USDT.into(),
            from: indexed(&self.topics[1])?,
            to: indexed(&self.topics[2])?,
            amount: Amount::from_hex(&self.data)?,
            tx: self.transaction_hash.to_ascii_lowercase(),
            time: self.time()?,
        })
    }
    fn word(&self, n: usize) -> &str {
        &self.data[2 + n * 64..2 + (n + 1) * 64]
    }
    pub fn asset(&self) -> Result<(String, Side)> {
        ensure!(
            !self.removed
                && EXCHANGES.contains(&self.address.to_ascii_lowercase().as_str())
                && self.topics.len() == 4
                && self.topics[0].eq_ignore_ascii_case(&FILLED)
                && hex(&self.topics[1], 32)
                && hex(&self.data, 160),
            "合约或 OrderFilled 版本未知"
        );
        let a = U256::from_str_radix(self.word(0), 16)?;
        let b = U256::from_str_radix(self.word(1), 16)?;
        ensure!(
            (a == U256::ZERO) ^ (b == U256::ZERO),
            "无法区分抵押品与份额"
        );
        Ok(if a == U256::ZERO {
            (b.to_string(), Side::Buy)
        } else {
            (a.to_string(), Side::Sell)
        })
    }
    pub fn decode(&self, m: &Market) -> Result<Fill> {
        let (asset, side) = self.asset()?;
        ensure!(
            self.address.eq_ignore_ascii_case(&m.exchange),
            "市场交易合约错误"
        );
        let dir = *m.tokens.get(&asset).context("交易结果映射未知")?;
        let (block, index) = self.order()?;
        let c = Amount::from_hex(self.word(2))?;
        let d = Amount::from_hex(self.word(3))?;
        let fee = Amount::from_hex(self.word(4))?;
        let (qty, cash) = if side == Side::Buy { (d, c) } else { (c, d) };
        ensure!(cash > ZERO && qty >= cash && fee <= d, "成交数量或费用无效");
        // The exchange itself is the counterparty of a taker's aggregate leg.
        // For a split counterparty leg only the indexed maker owns these amounts.
        let taker = indexed(&self.topics[3])? == m.exchange;
        Ok(Fill {
            id: self.id()?,
            tx: self.transaction_hash.to_ascii_lowercase(),
            hash: self.topics[1].to_ascii_lowercase(),
            wallet: self.owner()?,
            block,
            index,
            time: self.time()?,
            market: m.id.clone(),
            side,
            dir,
            taker,
            qty,
            cash,
            fee,
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Book {
    pub time: i64,
    pub bids: Vec<(Amount, Amount)>,
    pub asks: Vec<(Amount, Amount)>,
}
impl Book {
    pub fn parse(v: &Value) -> Result<Self> {
        fn parse_rows(rows: &Value) -> Result<Vec<(Amount, Amount)>> {
            rows.as_array()
                .context("缺少盘口")?
                .iter()
                .map(|r| {
                    let price = decimal(&r[0])?;
                    let qty = decimal(&r[1])?;
                    ensure!(price > ZERO && price < ONE && qty > ZERO, "盘口档位无效");
                    Ok((price, qty))
                })
                .collect()
        }
        let mut book = Self {
            time: timestamp(&v["updateTimestampMs"])?,
            bids: parse_rows(&v["bids"])?,
            asks: parse_rows(&v["asks"])?,
        };
        book.bids.sort_unstable_by(|a, b| b.0.cmp(&a.0));
        book.asks.sort_unstable_by_key(|x| x.0);
        if let (Some(b), Some(a)) = (book.bids.first(), book.asks.first()) {
            ensure!(b.0 < a.0, "盘口交叉");
        }
        Ok(book)
    }
    pub fn levels(&self, d: Direction, side: Side) -> Result<Vec<(Amount, Amount)>> {
        let mut levels = if (d == Direction::U) == (side == Side::Buy) {
            self.asks.clone()
        } else {
            self.bids.clone()
        };
        for (price, size) in &mut levels {
            ensure!(*price > ZERO && *price < ONE && *size > ZERO, "盘口无效");
            if d == Direction::D {
                *price = ONE.minus(*price)?;
            }
        }
        levels.sort_unstable_by_key(|x| x.0);
        if side == Side::Sell {
            levels.reverse();
        }
        Ok(levels)
    }
}
pub fn mark(
    qty: Amount,
    d: Direction,
    book: Option<&Book>,
    winner: Option<Direction>,
) -> Result<Option<Amount>> {
    if qty == ZERO {
        return Ok(Some(ZERO));
    }
    if let Some(w) = winner {
        return Ok(Some(if d == w { qty } else { ZERO }));
    }
    let Some(b) = book else { return Ok(None) };
    let mut left = qty;
    let mut total = ZERO;
    for (price, size) in b.levels(d, Side::Sell)? {
        let take = left.min(size);
        total = total.plus(take.cost(price)?)?;
        left = left.minus(take)?;
        if left == ZERO {
            return Ok(Some(total));
        }
    }
    Ok(None)
}
