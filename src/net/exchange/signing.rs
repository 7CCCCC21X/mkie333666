//! Dual-protocol Predict order signing: LEGACY CTF Exchange (SDK 1.8.x) and PREDICT Exchange v2.
//! Retains the strategy price cap in the signed integer ratio even after SDK-compatible truncation.
use crate::{
    config::{EXCHANGES, PREDICT_EXCHANGE},
    orders::Intent,
    protocol::{Book, Market, Protocol, Side},
    units::{Amount, ONE, SCALE, ZERO, address},
};
use anyhow::{Context, Result, ensure};
use ethnum::U256;
use k256::ecdsa::SigningKey;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha3::{Digest, Keccak256};
use std::{fs, io::Read, path::Path, sync::LazyLock};
use zeroize::Zeroizing;

pub(super) const VALIDATOR: &str = "0x845adb2c711129d4f3966735ed98a9f09fc4ce57";
const NO_TAKER: &str = "0x0000000000000000000000000000000000000000";
const ZERO_BYTES32: &str = "0x0000000000000000000000000000000000000000000000000000000000000000";
const DOMAIN: &str =
    "EIP712Domain(string name,string version,uint256 chainId,address verifyingContract)";
const ORDER: &str = "Order(uint256 salt,address maker,address signer,address taker,uint256 tokenId,uint256 makerAmount,uint256 takerAmount,uint256 expiration,uint256 nonce,uint256 feeRateBps,uint8 side,uint8 signatureType)";
const PREDICT_ORDER: &str = "Order(uint256 salt,address maker,uint256 positionId,uint256 makerAmount,uint256 takerAmount,uint8 side,uint256 expiration,bytes32 builder)";

type Hash = [u8; 32];

static DOMAIN_TYPE_HASH: LazyLock<Hash> = LazyLock::new(|| digest(DOMAIN));
static LEGACY_ORDER_TYPE_HASH: LazyLock<Hash> = LazyLock::new(|| digest(ORDER));
static PREDICT_ORDER_TYPE_HASH: LazyLock<Hash> = LazyLock::new(|| digest(PREDICT_ORDER));
static KERNEL_TYPE_HASH: LazyLock<Hash> = LazyLock::new(|| digest("Kernel(bytes32 hash)"));
static LEGACY_NAME_HASH: LazyLock<Hash> = LazyLock::new(|| digest("predict.fun CTF Exchange"));
static PREDICT_NAME_HASH: LazyLock<Hash> = LazyLock::new(|| digest("predict.fun Exchange"));
static KERNEL_NAME_HASH: LazyLock<Hash> = LazyLock::new(|| digest("Kernel"));
static VERSION_1_HASH: LazyLock<Hash> = LazyLock::new(|| digest("1"));
static KERNEL_VERSION_HASH: LazyLock<Hash> = LazyLock::new(|| digest("0.3.1"));

fn digest(input: impl AsRef<[u8]>) -> Hash {
    Keccak256::digest(input).into()
}
fn word(value: impl Into<U256>) -> Hash {
    value.into().to_be_bytes()
}
fn account(a: &str) -> Result<Hash> {
    let mut out = [0u8; 32];
    hex::decode_to_slice(&address(a)?[2..], &mut out[12..])?;
    Ok(out)
}
fn checksum(a: &str) -> Result<String> {
    let s = address(a)?;
    let hash = hex::encode(digest(&s[2..]));
    let mut text = String::from("0x");
    for (c, n) in s[2..].chars().zip(hash.bytes()) {
        text.push(if n >= b'8' { c.to_ascii_uppercase() } else { c });
    }
    Ok(text)
}
fn typed_hashed(
    name_hash: Hash,
    version_hash: Hash,
    contract: &str,
    payload: Hash,
) -> Result<Hash> {
    let mut h = Keccak256::new();
    h.update(*DOMAIN_TYPE_HASH);
    h.update(name_hash);
    h.update(version_hash);
    h.update(word(56u64));
    h.update(account(contract)?);
    let domain: Hash = h.finalize().into();
    let mut outer = Keccak256::new();
    outer.update([0x19, 0x01]);
    outer.update(domain);
    outer.update(payload);
    Ok(outer.finalize().into())
}
fn personal(text: &[u8]) -> Hash {
    let mut h = Keccak256::new();
    h.update(b"\x19Ethereum Signed Message:\n");
    let mut len_buf = [0u8; 20];
    let len_str = format_usize(text.len(), &mut len_buf);
    h.update(len_str);
    h.update(text);
    h.finalize().into()
}
fn format_usize(mut n: usize, buf: &mut [u8; 20]) -> &[u8] {
    if n == 0 {
        buf[19] = b'0';
        return &buf[19..];
    }
    let mut i = 20;
    while n > 0 {
        i -= 1;
        buf[i] = b'0' + (n % 10) as u8;
        n /= 10;
    }
    &buf[i..]
}
fn kernel(wallet: &str, hash: Hash) -> Result<Hash> {
    let mut h = Keccak256::new();
    h.update(*KERNEL_TYPE_HASH);
    h.update(hash);
    let data: Hash = h.finalize().into();
    Ok(personal(&typed_hashed(
        *KERNEL_NAME_HASH,
        *KERNEL_VERSION_HASH,
        wallet,
        data,
    )?))
}

/// Never serialize or implement Debug for credentials or signed requests.
pub(super) struct Signer {
    key: SigningKey,
    pub wallet: String,
    pub owner: String,
    pub smart: bool,
}
/// Longest key file accepted: 64 hex digits with prefix, spaces and line ends.
const KEY_FILE_LIMIT: u64 = 128;
fn read_key(file: &Path) -> Result<Zeroizing<String>> {
    let unavailable = || anyhow::anyhow!("执行密钥文件不可用");
    // Refuse a link or a pipe before opening anything.
    let named = fs::symlink_metadata(file).map_err(|_| unavailable())?;
    ensure!(
        named.is_file() && named.len() <= KEY_FILE_LIMIT,
        "请使用受保护的本地密钥文件"
    );
    let opened = fs::File::open(file).map_err(|_| unavailable())?;
    read_opened(&named, opened)
}
/// Every check applies to the file that was opened, and the key is read from it.
/// A path swapped for another file after the first look is refused.
fn read_opened(named: &fs::Metadata, opened: fs::File) -> Result<Zeroizing<String>> {
    let meta = opened
        .metadata()
        .map_err(|_| anyhow::anyhow!("执行密钥文件不可用"))?;
    ensure!(
        meta.is_file() && meta.len() <= KEY_FILE_LIMIT,
        "请使用受保护的本地密钥文件"
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};
        ensure!(
            (meta.dev(), meta.ino()) == (named.dev(), named.ino()),
            "请使用受保护的本地密钥文件"
        );
        ensure!(
            meta.permissions().mode() & 0o077 == 0,
            "执行密钥文件仅可由所有者读取"
        );
    }
    #[cfg(not(unix))]
    let _ = named;
    // Sized up front so no partial copy of the key is left behind by a reallocation.
    let mut raw = Zeroizing::new(String::with_capacity(KEY_FILE_LIMIT as usize + 1));
    opened
        .take(KEY_FILE_LIMIT + 1)
        .read_to_string(&mut raw)
        .map_err(|_| anyhow::anyhow!("执行密钥不可读"))?;
    // A file that grew after the check.
    ensure!(
        raw.len() as u64 <= KEY_FILE_LIMIT,
        "请使用受保护的本地密钥文件"
    );
    Ok(raw)
}
impl Signer {
    pub fn load(file: &Path, wallet: &str, smart: bool) -> Result<Self> {
        let raw = read_key(file)?;
        let mut bytes = Zeroizing::new([0u8; 32]);
        hex::decode_to_slice(raw.trim().trim_start_matches("0x"), bytes.as_mut())
            .map_err(|_| anyhow::anyhow!("执行密钥格式无效"))?;
        let key =
            SigningKey::from_slice(bytes.as_ref()).map_err(|_| anyhow::anyhow!("执行密钥无效"))?;
        Self::new(key, wallet, smart)
    }
    fn new(key: SigningKey, wallet: &str, smart: bool) -> Result<Self> {
        let pubkey = key.verifying_key().to_sec1_point(false);
        let owner = format!("0x{}", hex::encode(&digest(&pubkey.as_bytes()[1..])[12..]));
        let wallet = address(wallet)?;
        ensure!(
            wallet != NO_TAKER && (wallet != owner) == smart,
            "签名者与执行钱包类型不匹配"
        );
        Ok(Self {
            key,
            owner,
            wallet,
            smart,
        })
    }
    fn sign(&self, hash: Hash) -> Result<String> {
        let value = if self.smart {
            kernel(&self.wallet, hash)?
        } else {
            hash
        };
        let (sig, id) = self.key.sign_prehash_recoverable(&value);
        ensure!(id.to_byte() <= 1, "不支持的恢复编号");
        let prefix = if self.smart {
            format!("01{}", &VALIDATOR[2..])
        } else {
            String::new()
        };
        Ok(format!(
            "0x{prefix}{}{:02x}",
            hex::encode(sig.to_bytes()),
            id.to_byte() + 27
        ))
    }
    pub fn authenticate(&self, message: &str) -> Result<Value> {
        ensure!(
            !message.trim().is_empty() && message.len() <= 2048 && !message.contains('\0'),
            "认证消息不合规"
        );
        Ok(
            json!({"signer":checksum(&self.wallet)?,"message":message,"signature":self.sign(personal(message.as_bytes()))?}),
        )
    }
    pub fn order(&self, p: &Plan) -> Result<Value> {
        ensure!(p.wallet == self.wallet, "执行钱包与订单不符");
        let h = p.digest()?;
        let hash_hex = format!("0x{}", hex::encode(h));
        let wallet = checksum(&self.wallet)?;
        let signature = self.sign(h)?;
        match p.protocol {
            Protocol::Legacy => Ok(json!({"data":{
                "strategy":"MARKET","pricePerShare":p.price.0.to_string(),
                "slippageBps":p.slippage_bps.to_string(),"isMinAmountOut":p.buy,"isFillOrKill":!p.ioc,
                "selfTradePrevention":"CANCEL_TAKER","reservedBalancePolicy":"REJECT_MARKET_ORDER",
                "order":{"salt":p.salt.to_string(),"maker":wallet,"signer":wallet,"taker":NO_TAKER,
                    "tokenId":p.token,"makerAmount":p.maker.0.to_string(),"takerAmount":p.taker.0.to_string(),
                    "expiration":p.expiration,"nonce":p.nonce,"feeRateBps":p.fee_rate_bps.to_string(),
                    "side":u8::from(!p.buy),"signatureType":0,"hash":hash_hex,
                    "signature":signature}
            }})),
            Protocol::Predict => Ok(json!({
                "order": {
                    "salt": p.salt.to_string(),
                    "maker": wallet,
                    "positionId": p.token,
                    "makerAmount": p.maker.0.to_string(),
                    "takerAmount": p.taker.0.to_string(),
                    "side": u8::from(!p.buy),
                    "expiration": p.expiration,
                    "signature": signature,
                    "builder": ZERO_BYTES32,
                    "hash": hash_hex,
                },
                "price": p.price.0.to_string(),
                "timeInForce": if p.ioc { "IOC" } else { "FOK" },
                "slippageBps": p.slippage_bps,
                "isMinAmountOut": p.buy,
                "reservedBalancePolicy": "REJECT_MARKET_ORDER",
                "selfTradePrevention": "CANCEL_TAKER"
            })),
        }
    }
    #[cfg(test)]
    pub fn ephemeral(smart: bool) -> Result<Self> {
        let mut bytes = Zeroizing::new([0u8; 32]);
        getrandom::getrandom(bytes.as_mut()).unwrap();
        let key = SigningKey::from_slice(bytes.as_ref()).unwrap();
        let pubkey = key.verifying_key().to_sec1_point(false);
        let owner = format!("0x{}", hex::encode(&digest(&pubkey.as_bytes()[1..])[12..]));
        Self::new(
            key,
            if smart {
                "0x0000000000000000000000000000000000000001"
            } else {
                &owner
            },
            smart,
        )
    }
}

/// Order sizes keep five significant digits, as the venue's SDK does. A size rounded down
/// to them falls short of `qty` by less than this step.
pub(super) fn size_step(qty: Amount) -> u128 {
    10u128.pow(qty.0.max(1).ilog10().saturating_sub(4))
}

#[derive(Clone, Serialize, Deserialize)]
pub(super) struct Plan {
    pub wallet: String,
    pub token: String,
    pub exchange: String,
    pub salt: u32,
    pub maker: Amount,
    pub taker: Amount,
    pub amount: Amount,
    pub price: Amount,
    pub expiration: i64,
    pub nonce: String,
    pub fee_rate_bps: u32,
    pub buy: bool,
    /// The room the strategy's limit leaves beyond the book's worst level, in basis
    /// points. The venue cancels the order only when the book moves further than this.
    #[serde(default)]
    pub slippage_bps: u32,
    #[serde(default)]
    pub protocol: Protocol,
    /// Sent as IOC: what the book does not fill within the signed price is cancelled and the
    /// rest stands. Otherwise FOK, all or nothing. Not part of what is signed.
    #[serde(default)]
    pub ioc: bool,
}
/// The widest whole basis points the venue may move a market order by while the signed
/// ratio stays within the strategy's limit: a buy's highest price, a sell's lowest.
fn room(buy: bool, worst: Amount, limit: Amount) -> u32 {
    let (far, near) = if buy { (limit, worst) } else { (worst, limit) };
    if far <= near {
        return 0;
    }
    // At most 9999: both prices lie between 0 and 1, so the share of `far` is below one.
    let bps = (far.0 - near.0).saturating_mul(10_000) / far.0;
    u32::try_from(bps).unwrap_or(0).min(9_999)
}
/// The SDK's slippage: the signed minimum to receive drops by `bps` basis points.
fn deflate(n: Amount, bps: u32) -> Result<Amount> {
    let kept =
        n.0.checked_mul(u128::from(10_000 - bps))
            .context("金额溢出")?;
    Ok(Amount(kept / 10_000))
}
impl Plan {
    /// Planned share bound at the quoted average price.
    pub fn most(&self) -> Amount {
        if !self.buy || self.price == ZERO {
            return self.amount;
        }
        let derived = U256::from(self.maker.0) * U256::from(SCALE) / U256::from(self.price.0);
        u128::try_from(derived)
            .map(Amount)
            .unwrap_or(self.amount)
            .max(self.amount)
    }
    /// True upper bound on filled shares including favorable BUY price improvement down to
    /// the market's minimum tick. A sell can never exceed `self.amount`; a buy spends at most
    /// `self.maker` USDT (enforced on-chain in `fold`), so favorable price improvement can
    /// legitimately yield more shares than `self.most()`.
    pub fn max_shares(&self, tick: u128) -> Amount {
        if !self.buy || tick == 0 {
            return self.most();
        }
        let derived = U256::from(self.maker.0) * U256::from(SCALE) / U256::from(tick);
        u128::try_from(derived)
            .map(Amount)
            .unwrap_or_else(|_| self.most())
            .max(self.most())
    }
    pub fn create(
        i: &Intent,
        m: &Market,
        book: &Book,
        wallet: &str,
        nonce: &str,
        time: i64,
    ) -> Result<Self> {
        m.validate()?;
        ensure!(
            m.id == i.market && m.valid_until >= time && (m.trade_open()..m.end).contains(&time),
            "场次无效"
        );
        let token = m
            .tokens
            .iter()
            .find(|(_, d)| **d == i.dir)
            .context("未匹配代币")?
            .0
            .clone();
        let buy = i.side == Side::Buy;
        let raw = i.expected.qty.0;
        ensure!(raw > 0, "订单份额为零");
        let step = size_step(i.expected.qty);
        let amount = Amount(raw / step * step);
        // Additional SDK validation. The market's own limits still apply.
        ensure!(
            amount >= m.min_qty && amount.0 >= SCALE / 100,
            "低于市场或 SDK 份额门槛"
        );
        let mut total = U256::ZERO;
        let mut left = amount;
        let mut worst = ZERO;
        for (p, q) in book.levels(i.dir, i.side)? {
            if left == ZERO {
                break;
            }
            ensure!(p.0.is_multiple_of(m.tick()), "盘口精度无效");
            let take = q.min(left);
            total += U256::from(p.0) * U256::from(take.0);
            left = left.minus(take)?;
            worst = p;
        }
        ensure!(
            left == ZERO && worst > ZERO && i.limit > ZERO && i.limit <= ONE,
            "深度不足或限价无效"
        );
        let price = Amount(u128::try_from(total / U256::from(amount.0))?);
        // As the SDK computes them: a buy spends the book's cost and receives at least
        // that cost at the worst level; a sell gives its shares for at least the worst level.
        let (maker, at_worst) = if buy {
            (
                Amount(u128::try_from(total / U256::from(SCALE))?),
                Amount(u128::try_from(total / U256::from(worst.0))?),
            )
        } else {
            (amount, amount.cost(worst)?)
        };
        // Only a buy has a value minimum (1 USDT). A market sell needs 0.01 share.
        let allowed = |taker: Amount| -> Result<bool> {
            Ok(if buy {
                maker >= m.min_value && worst <= i.limit && maker <= taker.cost(i.limit)?
            } else {
                worst >= i.limit && taker >= maker.ceil_ratio(i.limit, ONE)?
            })
        };
        // The order waits out the market's speed bump before it reaches the book. Give the
        // venue the room up to the strategy's limit, the way the SDK applies slippage, so a
        // move inside the limit does not cancel it. Rounding can cost a basis point.
        let mut slippage_bps = room(buy, worst, i.limit);
        let mut taker = deflate(at_worst, slippage_bps)?;
        for _ in 0..3 {
            if slippage_bps == 0 || allowed(taker)? {
                break;
            }
            slippage_bps -= 1;
            taker = deflate(at_worst, slippage_bps)?;
        }
        if !allowed(taker)? {
            slippage_bps = 0;
            taker = at_worst;
        }
        ensure!(
            maker > ZERO && taker > ZERO && maker <= i.requested,
            "签名支出超出上限"
        );
        ensure!(allowed(taker)?, "签名整数比无法保证价格和起订门槛");
        let mut seed = [0u8; 4];
        getrandom::getrandom(&mut seed).map_err(|_| anyhow::anyhow!("安全随机源不可用"))?;
        Ok(Self {
            wallet: address(wallet)?,
            token,
            exchange: m.exchange.clone(),
            salt: u32::from_be_bytes(seed) & 0x7fff_ffff,
            maker,
            taker,
            amount,
            price,
            expiration: time / 1000 + 300,
            nonce: if m.protocol == Protocol::Predict {
                "0".into()
            } else {
                nonce.parse::<U256>()?.to_string()
            },
            fee_rate_bps: m.fee_rate_bps,
            buy,
            slippage_bps,
            protocol: m.protocol,
            ioc: false,
        })
    }
    fn digest_predict_for(&self, contract: &str) -> Result<Hash> {
        let mut h = Keccak256::new();
        h.update(*PREDICT_ORDER_TYPE_HASH);
        h.update(word(self.salt));
        h.update(account(&self.wallet)?);
        h.update(word(self.token.parse::<U256>()?));
        h.update(word(self.maker.0));
        h.update(word(self.taker.0));
        h.update(word(u8::from(!self.buy)));
        h.update(word(u64::try_from(self.expiration)?));
        h.update([0u8; 32]); // builder = bytes32(0)
        let payload: Hash = h.finalize().into();
        typed_hashed(*PREDICT_NAME_HASH, *VERSION_1_HASH, contract, payload)
    }
    fn digest(&self) -> Result<Hash> {
        match self.protocol {
            Protocol::Legacy => {
                ensure!(EXCHANGES.contains(&self.exchange.as_str()), "未知交易合约");
                let a = account(&self.wallet)?;
                let mut h = Keccak256::new();
                h.update(*LEGACY_ORDER_TYPE_HASH);
                h.update(word(self.salt));
                h.update(a);
                h.update(a);
                h.update([0u8; 32]);
                h.update(word(self.token.parse::<U256>()?));
                h.update(word(self.maker.0));
                h.update(word(self.taker.0));
                h.update(word(u64::try_from(self.expiration)?));
                h.update(word(self.nonce.parse::<U256>()?));
                h.update(word(self.fee_rate_bps));
                h.update(word(u8::from(!self.buy)));
                h.update([0u8; 32]);
                let payload: Hash = h.finalize().into();
                typed_hashed(*LEGACY_NAME_HASH, *VERSION_1_HASH, &self.exchange, payload)
            }
            Protocol::Predict => {
                ensure!(
                    self.exchange.eq_ignore_ascii_case(PREDICT_EXCHANGE),
                    "未知 Predict 交易合约"
                );
                self.digest_predict_for(&self.exchange)
            }
        }
    }
    pub fn hash(&self) -> Result<String> {
        Ok(format!("0x{}", hex::encode(self.digest()?)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        orders::Quote,
        protocol::{Direction, Fill},
    };
    use k256::ecdsa::{RecoveryId, Signature, VerifyingKey};
    fn amt(text: &str) -> Amount {
        text.parse().unwrap()
    }
    fn vector(buy: bool) -> Result<(Intent, Market, Book)> {
        let start = 1_800_000_000_000i64;
        let m = Market {
            id: "1".into(),
            asset: "BTC".into(),
            seconds: 300,
            start,
            end: start + 300000,
            tokens: [
                ("42".to_owned(), Direction::U),
                ("43".to_owned(), Direction::D),
            ]
            .into_iter()
            .collect(),
            exchange: EXCHANGES[0].to_owned(),
            precision: 2,
            fee_rate_bps: 130,
            maker_fee_bps: 0,
            fee_exponent: 1,
            min_qty: amt("0.01"),
            min_value: amt("1"),
            is_neg_risk: false,
            is_yield_bearing: false,
            protocol: crate::protocol::Protocol::Legacy,
            valid_until: start + 5000,
        };
        let b = Book {
            time: start,
            asks: vec![(amt("0.49"), amt("2")), (amt("0.5"), amt("53"))],
            bids: vec![(amt("0.48"), ONE), (amt("0.47"), amt("11"))],
        };
        let qty = amt("9.876543210111223344");
        let fill = Fill {
            id: "signal".into(),
            wallet: "leader".into(),
            market: m.id.clone(),
            block: 1,
            index: 1,
            time: start,
            hash: "source".into(),
            tx: "tx".into(),
            qty,
            cash: ONE,
            fee: ZERO,
            fee_in_cash: !buy,
            taker: true,
            dir: Direction::U,
            side: if buy { Side::Buy } else { Side::Sell },
        };
        Ok((
            Intent::plan(
                &fill,
                1,
                if buy { amt("5") } else { qty },
                if buy { amt("0.51") } else { amt("0.46") },
                amt("0.5"),
                Quote {
                    qty,
                    ..Default::default()
                },
            ),
            m,
            b,
        ))
    }
    #[test]
    fn sdk_1_3_8_market_amounts_typed_hash_and_kernel_domain() -> Result<()> {
        // Values generated offline with the official TS OrderBuilder, not a Rust round trip.
        let wallet = "0x0000000000000000000000000000000000000001";
        for (buy, maker, taker, price, order, kernel_hash) in [
            (
                true,
                4918250000000000000,
                9836500000000000000,
                497974991140586240,
                "0xb6c68363339d0d71dcef3e836aaab1fbc4755088c2af898d479fce6441abafe6",
                "ec8647b18eff74525fd1b9129ac4c91c2a56c0b16dc5d284753659cefd992a03",
            ),
            (
                false,
                9876500000000000000,
                4641955000000000000,
                471012504429706879,
                "0xeb9917e5fc5753b33fc9e23f4050c4d8e4d9851b49ecdb599c6d14c28098083b",
                "c821840ea7980fd1f621777b96a1230d1c2fe433f2f341d4a857e3eb6e4d9f07",
            ),
        ] {
            let (mut i, m, b) = vector(buy)?;
            // A limit at the book's worst level leaves no slippage, as these vectors had.
            i.limit = if buy { amt("0.5") } else { amt("0.47") };
            let mut p = Plan::create(&i, &m, &b, wallet, "3", m.start)?;
            p.salt = 26841;
            assert_eq!(p.slippage_bps, 0);
            assert_eq!((p.maker.0, p.taker.0, p.price.0), (maker, taker, price));
            assert_eq!(p.hash()?, order);
            assert_eq!(hex::encode(kernel(wallet, p.digest()?)?), kernel_hash);
            i.limit = if buy { amt("0.4999") } else { amt("0.470001") };
            assert!(Plan::create(&i, &m, &b, wallet, "3", m.start).is_err());
        }
        Ok(())
    }
    /// The amounts follow `getMarketOrderAmountsByQuantity` of SDK 1.8.8, worked out in
    /// exact integers: a buy's signed minimum shares, or a sell's minimum USDT, drop by the
    /// slippage. The slippage is the room from the book's worst level to the strategy's limit.
    #[test]
    fn the_room_to_the_limit_is_signed_as_the_sdks_slippage() -> Result<()> {
        let signer = Signer::ephemeral(false)?;
        // Worst levels 0.5 to buy and 0.47 to sell; limits 0.51 and 0.46.
        for (buy, bps, maker, taker, most) in [
            (
                true,
                196,
                4918250000000000000u128,
                9643704600000000000u128,
                9876500000000000001u128,
            ),
            (
                false,
                212,
                9876500000000000000,
                4543545554000000000,
                9876500000000000000,
            ),
        ] {
            let (i, m, b) = vector(buy)?;
            let p = Plan::create(&i, &m, &b, &signer.wallet, "3", m.start)?;
            assert_eq!(
                (p.slippage_bps, p.maker.0, p.taker.0, p.most().0),
                (bps, maker, taker, most)
            );
            // The price sent is still the book's average, and the signed ratio stays
            // within the limit.
            assert_eq!(
                p.price.0,
                if buy {
                    497974991140586240
                } else {
                    471012504429706879
                }
            );
            if buy {
                assert!(p.maker <= p.taker.cost(i.limit)?);
            } else {
                assert!(p.taker >= p.maker.ceil_ratio(i.limit, ONE)?);
            }
            let body = signer.order(&p)?;
            assert_eq!(body["data"]["slippageBps"], bps.to_string());
            assert_eq!(body["data"]["isMinAmountOut"], buy);
            assert_eq!(body["data"]["isFillOrKill"], true);
            assert_eq!(body["data"]["order"]["takerAmount"], taker.to_string());
            // A plan stored by an older version has no slippage and still loads.
            let mut stored = serde_json::to_value(&p)?;
            stored.as_object_mut().unwrap().remove("slippage_bps");
            assert_eq!(serde_json::from_value::<Plan>(stored)?.slippage_bps, 0);
        }
        // No room when the book's worst level is at the limit, or past it.
        assert_eq!(room(true, amt("0.5"), amt("0.5")), 0);
        assert_eq!(room(true, amt("0.52"), amt("0.51")), 0);
        assert_eq!(room(false, amt("0.45"), amt("0.46")), 0);
        // 0.01 below a 0.99 limit, and a sell allowed 0.03 under 0.05.
        assert_eq!(room(true, amt("0.98"), amt("0.99")), 101);
        assert_eq!(room(false, amt("0.05"), amt("0.02")), 6000);
        assert_eq!(deflate(Amount(10_000), 196)?, Amount(9_804));
        assert_eq!(deflate(Amount(9_999), 1)?, Amount(9_998));
        Ok(())
    }
    #[test]
    fn challenge_and_order_signatures_recover_ephemeral_owner_only() -> Result<()> {
        let (i, m, b) = vector(true)?;
        for smart in [false, true] {
            let signer = Signer::ephemeral(smart)?;
            let p = Plan::create(&i, &m, &b, &signer.wallet, "0", m.start)?;
            let body = signer.order(&p)?;
            assert_eq!(body["data"]["selfTradePrevention"], "CANCEL_TAKER");
            assert_eq!(body["data"]["isFillOrKill"], true);
            assert_eq!(body["data"]["isMinAmountOut"], true);
            assert_eq!(body["data"]["reservedBalancePolicy"], "REJECT_MARKET_ORDER");
            let auth = signer.authenticate("Test challenge, only loopback")?;
            for (sig, h) in [
                (&body["data"]["order"]["signature"], p.digest()?),
                (
                    &auth["signature"],
                    personal(b"Test challenge, only loopback"),
                ),
            ] {
                let bytes = hex::decode(&sig.as_str().unwrap()[2..])?;
                let raw = if smart {
                    assert_eq!(hex::encode(&bytes[1..21]), &VALIDATOR[2..]);
                    &bytes[21..]
                } else {
                    &bytes[..]
                };
                let hash = if smart { kernel(&signer.wallet, h)? } else { h };
                let key = VerifyingKey::recover_from_prehash(
                    &hash,
                    &Signature::from_slice(&raw[..64]).unwrap(),
                    RecoveryId::from_byte(raw[64] - 27).unwrap(),
                )
                .unwrap();
                assert!(key == *signer.key.verifying_key());
            }
        }
        Ok(())
    }
    #[test]
    fn fixed_key_signatures_match_an_independent_implementation() -> Result<()> {
        // RFC 6979 makes a signature a pure function of key and digest. The expected bytes
        // come from a separate pure-Python secp256k1 implementation, so a change of the
        // signing library cannot alter them unnoticed. The key is a dummy without funds.
        let owner = "0x4a62316623ad457f02cdc5d997ded67a383ec569";
        for (wallet, smart, expected) in [
            (
                owner,
                false,
                "0x429263d1d0d3c690ce5320dae48e6dbd76c5aec99750ea4dda9e779dab03743c0b3ab4c64a4f6861790164cbbdbeb640813e40e7939c8006074bb568254f60af1b",
            ),
            (
                "0x0000000000000000000000000000000000000001",
                true,
                "0x01845adb2c711129d4f3966735ed98a9f09fc4ce575ae3d0e1e626395e997a092ae44b974314b3a6f057aceca48f35eeb4f1ac8b671301209219546155eafae574df7e00bc8fe8e8f55825513e5d0f45c103cba5f81c",
            ),
        ] {
            let key = SigningKey::from_slice(&[7u8; 32]).unwrap();
            let signer = Signer::new(key, wallet, smart)?;
            assert_eq!(signer.owner, owner);
            let auth = signer.authenticate("Known answer, never a real challenge")?;
            assert_eq!(auth["signature"], expected);
        }
        Ok(())
    }
    #[cfg(unix)]
    #[test]
    fn key_file_checks_apply_to_the_file_that_is_read() -> Result<()> {
        use std::os::unix::fs::{PermissionsExt, symlink};
        let dir = tempfile::tempdir()?;
        let owner = "0x4a62316623ad457f02cdc5d997ded67a383ec569";
        let write = |name: &str, text: &str, mode: u32| -> Result<std::path::PathBuf> {
            let path = dir.path().join(name);
            fs::write(&path, text)?;
            fs::set_permissions(&path, fs::Permissions::from_mode(mode))?;
            Ok(path)
        };
        let key = format!("0x{}\n", "07".repeat(32));
        let good = write("good", &key, 0o600)?;
        assert_eq!(Signer::load(&good, owner, false)?.owner, owner);
        let refused = |path: &Path| match Signer::load(path, owner, false) {
            Ok(_) => panic!("{path:?} loaded"),
            Err(e) => e.to_string(),
        };
        let shared = write("shared", &key, 0o640)?;
        assert_eq!(refused(&shared), "执行密钥文件仅可由所有者读取");
        let long = write("long", &format!("{key}{}", " ".repeat(64)), 0o600)?;
        assert_eq!(refused(&long), "请使用受保护的本地密钥文件");
        let link = dir.path().join("link");
        symlink(&good, &link)?;
        assert_eq!(refused(&link), "请使用受保护的本地密钥文件");
        assert_eq!(refused(dir.path()), "请使用受保护的本地密钥文件");
        assert_eq!(refused(&dir.path().join("missing")), "执行密钥文件不可用");
        // The path now names another file than the one that was checked.
        let other = write("other", &format!("0x{}", "09".repeat(32)), 0o600)?;
        let checked = fs::symlink_metadata(&good)?;
        let swapped = read_opened(&checked, fs::File::open(&other)?).unwrap_err();
        assert_eq!(swapped.to_string(), "请使用受保护的本地密钥文件");
        assert_eq!(read_opened(&checked, fs::File::open(&good)?)?.as_str(), key);
        Ok(())
    }

    #[test]
    fn predict_v2_typed_hash_matches_official_sdk_vectors() -> Result<()> {
        // Vectors from PredictDotFun/sdk src/predict/PredictOrderBuilder.test.ts (Dec 2026).
        let contract = "0x1000000000000000000000000000000000000001";
        let maker = "0x00000000000000000000000000000000000000aa";
        for (buy, expected_hash) in [
            (
                true,
                "0x74b35f36f42ec3a56888d82b3508ba41ef58a5e4d6b2714dbda6ca100873cc7c",
            ),
            (
                false,
                "0x2b5fc06456fd5cf1082b891191dc128ef00e0275802f612349ac5e4e3ce9bab2",
            ),
        ] {
            let p = Plan {
                wallet: maker.into(),
                token: "12345".into(),
                exchange: PREDICT_EXCHANGE.into(),
                salt: 7,
                maker: Amount(1000),
                taker: Amount(2000),
                amount: Amount(2000),
                price: Amount(500_000_000_000_000_000),
                expiration: 0,
                nonce: "0".into(),
                fee_rate_bps: 0,
                buy,
                slippage_bps: 0,
                ioc: false,
                protocol: Protocol::Predict,
            };
            let h = format!("0x{}", hex::encode(p.digest_predict_for(contract)?));
            assert_eq!(h, expected_hash, "buy={buy}");
        }
        // Verify Predict v2 order body format (unwrapped, timeInForce=FOK, builder=0x0..0).
        let signer = Signer::ephemeral(false)?;
        let (i, mut m, b) = vector(true)?;
        m.protocol = Protocol::Predict;
        m.exchange = PREDICT_EXCHANGE.into();
        let p = Plan::create(&i, &m, &b, &signer.wallet, "0", m.start)?;
        assert_eq!(p.protocol, Protocol::Predict);
        let body = signer.order(&p)?;
        assert!(body.get("data").is_none(), "v2 body must be unwrapped");
        assert_eq!(body["timeInForce"], "FOK");
        assert_eq!(body["order"]["positionId"], "42");
        assert_eq!(body["order"]["builder"], ZERO_BYTES32);
        assert_eq!(body["order"]["hash"], p.hash()?);
        Ok(())
    }
    /// An IOC order takes what the book has and a FOK order all or nothing. Both are signed
    /// the same, for the same amounts and the same price: the difference is one field of the
    /// request, in either protocol.
    #[test]
    fn an_ioc_order_is_signed_like_a_fok_order_and_sent_with_another_type() -> Result<()> {
        let signer = Signer::ephemeral(false)?;
        for protocol in [Protocol::Legacy, Protocol::Predict] {
            let (i, mut m, b) = vector(true)?;
            if protocol == Protocol::Predict {
                m.protocol = Protocol::Predict;
                m.exchange = PREDICT_EXCHANGE.into();
            }
            let fok = Plan::create(&i, &m, &b, &signer.wallet, "0", m.start)?;
            assert!(!fok.ioc, "all or nothing unless it is asked for");
            let mut ioc = fok.clone();
            ioc.ioc = true;
            assert_eq!(ioc.hash()?, fok.hash()?);
            let (whole, mut part) = (signer.order(&fok)?, signer.order(&ioc)?);
            if protocol == Protocol::Predict {
                assert_eq!(whole["timeInForce"], "FOK");
                assert_eq!(part["timeInForce"], "IOC");
                part["timeInForce"] = json!("FOK");
            } else {
                assert_eq!(whole["data"]["isFillOrKill"], true);
                assert_eq!(part["data"]["isFillOrKill"], false);
                // Still a market order that must not cost more than it signed for.
                assert_eq!(part["data"]["strategy"], "MARKET");
                part["data"]["isFillOrKill"] = json!(true);
            }
            // Nothing else differs: the signature, the amounts, the price, the slippage.
            assert_eq!(part, whole, "{protocol:?}");
            // A plan stored by an older version has no such field and is all or nothing.
            let mut stored = serde_json::to_value(&ioc)?;
            stored.as_object_mut().unwrap().remove("ioc");
            assert!(!serde_json::from_value::<Plan>(stored)?.ioc);
        }
        Ok(())
    }
}
