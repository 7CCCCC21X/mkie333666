//! Wire types and exact ABI decoding. Never infer a trader from an order book update.
use crate::{
    config::{EXCHANGES, PREDICT_EXCHANGE, USDT},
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
/// Predict protocol (v2) exchange match event:
/// `Exchange__OrdersMatched(FillLog takerFill, FillLog[] makerFills)`.
pub static ORDERS_MATCHED: LazyLock<String> = LazyLock::new(|| {
    keccak(
        "Exchange__OrdersMatched((bytes32,bytes32,address,uint256,uint8,uint256,uint256,uint256),(bytes32,bytes32,address,uint256,uint8,uint256,uint256,uint256)[])",
    )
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
/// Parses a decimal string (including optional scientific notation like `1e-6` or `2.5E-4`)
/// into exact 18-decimal integer `Amount` without floating-point rounding.
fn parse_decimal_exact(raw: &str) -> Result<Amount> {
    let s = raw.trim();
    if let Some(pos) = s.find(['e', 'E']) {
        let mantissa = &s[..pos];
        let exp: i32 = s[pos + 1..].parse().context("科学计数法指数无效")?;
        ensure!(
            !mantissa.is_empty() && !mantissa.starts_with('-') && (-36..=36).contains(&exp),
            "科学计数法数值超限"
        );
        let mantissa = mantissa.strip_prefix('+').unwrap_or(mantissa);
        let (whole, frac) = mantissa.split_once('.').unwrap_or((mantissa, ""));
        ensure!(
            (!whole.is_empty() || !frac.is_empty())
                && whole.bytes().all(|b| b.is_ascii_digit())
                && frac.bytes().all(|b| b.is_ascii_digit()),
            "科学计数法尾数无效"
        );
        let digits = format!("{whole}{frac}");
        let scale_exp = exp - frac.len() as i32 + 18;
        if scale_exp < 0 {
            let cut = (-scale_exp) as usize;
            if cut >= digits.len() {
                return Ok(ZERO);
            }
            let kept = &digits[..digits.len() - cut];
            let trimmed = kept.trim_start_matches('0');
            if trimmed.is_empty() {
                return Ok(ZERO);
            }
            return Ok(Amount(trimmed.parse::<u128>().context("数值溢出")?));
        }
        let mut out = digits.trim_start_matches('0').to_owned();
        if out.is_empty() {
            return Ok(ZERO);
        }
        ensure!(out.len() + scale_exp as usize <= 38, "数值溢出");
        for _ in 0..scale_exp {
            out.push('0');
        }
        return Ok(Amount(out.parse::<u128>().context("数值溢出")?));
    }
    s.parse()
}

/// Same result as `scalar(v)?.parse()`, read in place. A book has hundreds of these.
fn decimal(v: &Value) -> Result<Amount> {
    match v {
        Value::String(s) => parse_decimal_exact(s),
        Value::Number(n) => parse_decimal_exact(n.as_str()),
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
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "UPPERCASE")]
pub enum Protocol {
    #[default]
    Legacy,
    Predict,
}
impl Protocol {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Legacy => "LEGACY",
            Self::Predict => "PREDICT",
        }
    }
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

/// How the id of every fill read from the chain begins: BNB Chain's number. A decision
/// with another id follows no fill of a trader, such as an order the bot makes up for
/// shares it is short of.
pub const FILL_ID: &str = "56:";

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
    #[serde(default)]
    pub maker_fee_bps: u32,
    pub fee_exponent: u32,
    /// The smallest order in shares, on either side.
    pub min_qty: Amount,
    /// The smallest buy in USDT. Sells have no value minimum.
    pub min_value: Amount,
    pub is_neg_risk: bool,
    pub is_yield_bearing: bool,
    /// Category trading protocol: LEGACY (CTF exchanges, /v1/orders) or PREDICT (v2 exchange, /v2/orders).
    #[serde(default)]
    pub protocol: Protocol,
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
        let expected_exchange = match self.protocol {
            Protocol::Legacy => {
                EXCHANGES[self.is_yield_bearing as usize * 2 + self.is_neg_risk as usize]
            }
            Protocol::Predict => PREDICT_EXCHANGE,
        };
        ensure!(
            self.exchange.eq_ignore_ascii_case(expected_exchange),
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
    /// They are not a position: not an exit to wait for and not a second side. A rest of our
    /// own that cannot be sold is told and stays, but is no reason to stop opening.
    pub fn leftover(&self) -> Amount {
        self.min_value
    }
    /// Earliest timestamp at which Predict.fun opens the next round's orderbook for pre-round
    /// trading (one round period before `start`, matching `discover` and `Network::relevant`).
    pub fn trade_open(&self) -> i64 {
        self.start.saturating_sub(self.seconds * 1000)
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
    /// True when `fee` is charged in USDT collateral (PREDICT buys and all sells),
    /// false when `fee` is deducted from received shares (LEGACY buys).
    #[serde(default)]
    pub fee_in_cash: bool,
}
impl Fill {
    pub fn match_key(&self) -> String {
        format!(
            "{}:{}:{}:{}:{}:{}",
            self.tx, self.wallet, self.hash, self.market, self.dir, self.side
        )
    }
    /// Monotonic sub-fill index within one chain log (`0` for legacy fills and the taker leg of
    /// Predict v2 `OrdersMatched`; `1, 2, ...` for maker legs `:m0`, `:m1`, ...).
    pub fn sub_index(&self) -> u64 {
        self.id
            .rsplit_once(":m")
            .and_then(|(_, n)| n.parse::<u64>().ok())
            .map_or(0, |n| n.saturating_add(1))
    }
    /// Net share delta credited on a buy fill (on PREDICT, buy fees are paid in USDT on top,
    /// so received shares equal full `qty`; on LEGACY, buy fees are deducted from shares).
    pub fn net_buy_shares(&self) -> Result<Amount> {
        if self.fee_in_cash {
            Ok(self.qty)
        } else {
            self.qty.minus(self.fee)
        }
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

/// Decoded tuple from Predict v2 `Exchange__OrdersMatched`:
/// `(orderHash, maker, positionId, side, spentAmount, grossReceivedAmount, feeAmount, is_taker)`.
pub type RawMatchedFill = (String, String, String, Side, Amount, Amount, Amount, bool);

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
            "{FILL_ID}{}:{}",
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
    /// Contiguous taker BUY fills from the same owner on the same outcome token that may be
    /// coalesced within `buy_batch_ms` so a single whale sweep split across multiple fills in
    /// one block is copied in one full-size order instead of locking the market on the first small fill.
    pub fn same_buy_burst(&self, other: &Self) -> bool {
        self.topics.len() == 4
            && other.topics.len() == 4
            && self.taker_leg()
            && other.taker_leg()
            && self.topics[2].eq_ignore_ascii_case(&other.topics[2])
            && self.address.eq_ignore_ascii_case(&other.address)
            && self
                .asset()
                .is_ok_and(|a| a.1 == Side::Buy && other.asset().is_ok_and(|b| b == a))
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
    fn word_count(&self) -> Result<usize> {
        let raw = self.data.strip_prefix("0x").context("日志 data 缺少 0x")?;
        ensure!(
            raw.len().is_multiple_of(64) && raw.bytes().all(|b| b.is_ascii_hexdigit()),
            "日志 ABI 长度或十六进制无效"
        );
        Ok(raw.len() / 64)
    }
    pub fn is_orders_matched(&self) -> bool {
        !self.removed
            && self.address.eq_ignore_ascii_case(PREDICT_EXCHANGE)
            && self.topics.len() == 1
            && self.topics[0].eq_ignore_ascii_case(&ORDERS_MATCHED)
    }
    /// Decodes raw `(orderHash, maker, positionId, side, spentAmount, grossReceivedAmount, feeAmount, is_taker)`
    /// tuples from a Predict protocol v2 `Exchange__OrdersMatched` event.
    pub fn raw_orders_matched(&self) -> Result<Vec<RawMatchedFill>> {
        ensure!(self.is_orders_matched(), "非 Predict v2 OrdersMatched 事件");
        let words = self.word_count()?;
        // 8 words for takerFill + 1 word for makerFills offset + 1 word for makerFills.length = min 10 words
        ensure!(words >= 10, "OrdersMatched 数据长度不足");
        let decode_fill_log = |base: usize, taker: bool| -> Result<RawMatchedFill> {
            ensure!(base + 8 <= words, "OrdersMatched FillLog 越界");
            let order_hash = format!("0x{}", self.word(base).to_ascii_lowercase());
            ensure!(hex(&order_hash, 32), "OrdersMatched orderHash 无效");
            let maker_word = format!("0x{}", self.word(base + 2));
            let maker = indexed(&maker_word)?;
            let position_id = U256::from_str_radix(self.word(base + 3), 16)?.to_string();
            let side_val = U256::from_str_radix(self.word(base + 4), 16)?;
            let side = if side_val == U256::ZERO {
                Side::Buy
            } else if side_val == U256::ONE {
                Side::Sell
            } else {
                bail!("OrdersMatched side 枚举无效");
            };
            let spent = Amount::from_hex(self.word(base + 5))?;
            let gross_received = Amount::from_hex(self.word(base + 6))?;
            let fee = Amount::from_hex(self.word(base + 7))?;
            Ok((
                order_hash,
                maker,
                position_id,
                side,
                spent,
                gross_received,
                fee,
                taker,
            ))
        };
        let mut out = vec![decode_fill_log(0, true)?];
        let offset_bytes = usize::try_from(U256::from_str_radix(self.word(8), 16)?)
            .context("OrdersMatched offset 溢出")?;
        ensure!(
            offset_bytes.is_multiple_of(32),
            "OrdersMatched offset 未对齐"
        );
        let arr_word = offset_bytes / 32;
        ensure!(
            arr_word >= 9 && arr_word < words,
            "OrdersMatched offset 越界或指向固定头部"
        );
        let count = usize::try_from(U256::from_str_radix(self.word(arr_word), 16)?)
            .context("OrdersMatched makerFills 长度溢出")?;
        ensure!(count <= 256, "OrdersMatched makerFills 数量超限");
        let first_maker = arr_word + 1;
        ensure!(
            first_maker + count * 8 == words,
            "OrdersMatched makerFills 截断或含多余尾部数据"
        );
        for i in 0..count {
            out.push(decode_fill_log(first_maker + i * 8, false)?);
        }
        Ok(out)
    }
    /// All distinct trader addresses participating in this fill log (1 for LEGACY, 1+ for PREDICT).
    pub fn all_owners(&self) -> Result<Vec<String>> {
        if self.is_orders_matched() {
            let raw = self.raw_orders_matched()?;
            let mut seen = Vec::with_capacity(raw.len());
            if raw.len() <= 8 {
                for (_, maker, ..) in raw {
                    if !seen.contains(&maker) {
                        seen.push(maker);
                    }
                }
            } else {
                let mut set = std::collections::HashSet::with_capacity(raw.len());
                for (_, maker, ..) in raw {
                    if set.insert(maker.clone()) {
                        seen.push(maker);
                    }
                }
            }
            return Ok(seen);
        }
        Ok(vec![self.owner()?])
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
    /// What a LEGACY `OrderFilled` log moved, whatever is known of its block: the token,
    /// the side, the shares and the cash.
    pub fn moved(&self) -> Result<(String, Side, Amount, Amount)> {
        let (asset, side) = self.asset()?;
        let c = Amount::from_hex(self.word(2))?;
        let d = Amount::from_hex(self.word(3))?;
        let (qty, cash) = if side == Side::Buy { (d, c) } else { (c, d) };
        ensure!(cash > ZERO && qty >= cash, "成交数量无效");
        Ok((asset, side, qty, cash))
    }
    /// Decodes a LEGACY `OrderFilled` log into a single `Fill`.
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
            fee_in_cash: side == Side::Sell,
        })
    }
    /// Decodes either a LEGACY `OrderFilled` log (1 fill) or a PREDICT v2 `Exchange__OrdersMatched`
    /// log (all fills matching `m.tokens`, each with a deterministic unique ID).
    pub fn decode_all(&self, m: &Market) -> Result<Vec<Fill>> {
        if !self.is_orders_matched() {
            return Ok(vec![self.decode(m)?]);
        }
        ensure!(
            m.protocol == Protocol::Predict && self.address.eq_ignore_ascii_case(&m.exchange),
            "市场协议或交易合约错误"
        );
        let base_id = self.id()?;
        let tx = self.transaction_hash.to_ascii_lowercase();
        let (block, index) = self.order()?;
        let time = self.time()?;
        let raw_fills = self.raw_orders_matched()?;
        let mut out = Vec::new();
        for (idx, (hash, wallet, pos_id, side, spent, gross_received, fee, taker)) in
            raw_fills.into_iter().enumerate()
        {
            let Some(&dir) = m.tokens.get(&pos_id) else {
                continue;
            };
            let (qty, cash) = if side == Side::Buy {
                (gross_received, spent)
            } else {
                (spent, gross_received)
            };
            ensure!(cash > ZERO && qty >= cash, "Predict v2 成交数量或金额无效");
            if side == Side::Sell {
                ensure!(fee <= cash, "Predict v2 卖出手续费超过毛收入");
            }
            let id = if idx == 0 {
                base_id.clone()
            } else {
                format!("{base_id}:m{}", idx - 1)
            };
            out.push(Fill {
                id,
                tx: tx.clone(),
                hash,
                wallet,
                block,
                index,
                time,
                market: m.id.clone(),
                side,
                dir,
                taker,
                qty,
                cash,
                fee,
                // On PREDICT protocol, both buyer and seller fees are denominated in USDT.
                fee_in_cash: true,
            });
        }
        Ok(out)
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
            let mut out = Vec::new();
            for r in rows.as_array().context("缺少盘口")? {
                let price = decimal(&r[0])?;
                let qty = decimal(&r[1])?;
                if qty == ZERO {
                    continue;
                }
                ensure!(price > ZERO && price < ONE, "盘口档位无效");
                out.push((price, qty));
            }
            Ok(out)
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
    /// Decodes a `books.snapshot` row stored by production archiving (`serde_json::to_string(&Book)`),
    /// falling back to raw wire JSON (`Book::parse`) for legacy fixtures, and skipping empty tombstones.
    pub fn from_snapshot_json(raw: &str) -> Option<Self> {
        let book = serde_json::from_str::<Self>(raw).ok().or_else(|| {
            let v: Value = serde_json::from_str(raw).ok()?;
            Self::parse(&v).ok()
        })?;
        if book.bids.is_empty() && book.asks.is_empty() {
            return None;
        }
        Some(book)
    }
    /// Returns validated price levels ordered best-first (ascending for Buy, descending for Sell).
    /// Takes advantage of `Book::parse`'s sorted invariant (`asks` ascending, `bids` descending)
    /// to avoid O(N log N) sorting on the hot path while falling back to sorting if unsorted.
    pub fn levels(&self, d: Direction, side: Side) -> Result<Vec<(Amount, Amount)>> {
        let src = if (d == Direction::U) == (side == Side::Buy) {
            &self.asks
        } else {
            &self.bids
        };
        let mut levels = Vec::with_capacity(src.len());
        let mut sorted = true;
        let mut prev_price: Option<Amount> = None;
        for &(raw_price, size) in src {
            ensure!(
                raw_price > ZERO && raw_price < ONE && size > ZERO,
                "盘口无效"
            );
            let price = if d == Direction::D {
                ONE.minus(raw_price)?
            } else {
                raw_price
            };
            if let Some(prev) = prev_price {
                let ok = if side == Side::Buy {
                    prev <= price
                } else {
                    prev >= price
                };
                if !ok {
                    sorted = false;
                }
            }
            prev_price = Some(price);
            levels.push((price, size));
        }
        if !sorted {
            if side == Side::Buy {
                levels.sort_unstable_by_key(|x| x.0);
            } else {
                levels.sort_unstable_by(|a, b| b.0.cmp(&a.0));
            }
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

const PREDICT_PRICE_SLACK: u128 = 990_000_000_000_000_000;
const PREDICT_BPS: u128 = 10_000;

fn mul_div_u256(a: U256, b: U256, denom: U256, ceil: bool) -> U256 {
    let prod = a * b;
    if ceil {
        (prod + denom - U256::ONE) / denom
    } else {
        prod / denom
    }
}

fn predict_fee_multiplier(price_wei: U256, exponent: u32, ceil: bool) -> U256 {
    let one = U256::from(SCALE);
    let base = mul_div_u256(price_wei, one - price_wei, one, ceil);
    let mut mult = one;
    for _ in 0..exponent {
        mult = mul_div_u256(mult, base, one, ceil);
    }
    mult
}

/// Official Predict v2 per-fill fee in USDT wei (`Fees.ts::getPredictFillFee`):
/// `floor(fee_rate_bps * (p * (1 - p))^fee_exponent * shares / (10_000 * 1e18))`.
/// A buyer pays it on top of `makerAmount`; a seller has it deducted from USDT proceeds.
pub fn predict_fill_fee(
    fee_rate_bps: u32,
    fee_exponent: u32,
    price: Amount,
    shares: Amount,
) -> Result<Amount> {
    if fee_rate_bps == 0 || price == ZERO || price > ONE || shares == ZERO {
        return Ok(ZERO);
    }
    let mult = predict_fee_multiplier(U256::from(price.0), fee_exponent, false);
    let num = U256::from(fee_rate_bps) * mult * U256::from(shares.0);
    let denom = U256::from(PREDICT_BPS) * U256::from(SCALE);
    Ok(Amount(u128::try_from(num / denom)?))
}

/// Official Predict v2 maximum taker fee held on top of `makerAmount` when creating a market
/// (IOC/FOK) buy order (`Fees.ts::getPredictMaxFee` with `canTake=true, canRest=false`).
pub fn predict_max_fee(m: &Market, maker_amount: Amount, taker_amount: Amount) -> Result<Amount> {
    if m.fee_rate_bps == 0 || maker_amount == ZERO || taker_amount == ZERO {
        return Ok(ZERO);
    }
    let one = U256::from(SCALE);
    let maker = U256::from(maker_amount.0);
    let taker = U256::from(taker_amount.0);
    let signed_price = (maker * one) / taker;
    let places = m.precision.min(18);
    let tick = U256::from(SCALE / 10u128.pow(places));
    let floor_price = (tick * U256::from(PREDICT_PRICE_SLACK)) / one;
    let exp = u64::from(m.fee_exponent);
    let peak = if exp <= 1 {
        U256::ZERO
    } else {
        (U256::from(exp - 1) * one) / U256::from(2 * exp - 1)
    };
    let price_wei = peak.max(floor_price).min(signed_price);
    if price_wei == U256::ZERO || price_wei > one {
        return Ok(ZERO);
    }
    let shares_wei = mul_div_u256(maker, one, price_wei, true);
    let mult = predict_fee_multiplier(price_wei, m.fee_exponent, true);
    let fee = mul_div_u256(
        U256::from(m.fee_rate_bps) * mult,
        shares_wei,
        U256::from(PREDICT_BPS) * one,
        true,
    );
    Ok(Amount(u128::try_from(fee)?))
}
