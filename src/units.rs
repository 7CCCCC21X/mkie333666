//! 18-decimal unsigned values. Never deserialize a price as a binary float.
use anyhow::{Result, ensure};
use chrono::{DateTime, FixedOffset, Utc};
use ethnum::U256;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::{fmt, str::FromStr};
pub const SCALE: u128 = 1_000_000_000_000_000_000;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub struct Amount(pub u128);
pub const ZERO: Amount = Amount(0);
pub const ONE: Amount = Amount(SCALE);

impl Amount {
    pub fn from_wei(s: &str) -> Result<Self> {
        ensure!(
            !s.is_empty() && s.bytes().all(|c| c.is_ascii_digit()),
            "wei 格式无效"
        );
        Ok(Self(s.parse()?))
    }
    pub fn from_hex(s: &str) -> Result<Self> {
        Ok(Self(u128::try_from(U256::from_str_radix(
            s.trim_start_matches("0x"),
            16,
        )?)?))
    }
    pub fn plus(self, rhs: Self) -> Result<Self> {
        Ok(Self(
            self.0
                .checked_add(rhs.0)
                .ok_or_else(|| anyhow::anyhow!("金额溢出"))?,
        ))
    }
    pub fn minus(self, rhs: Self) -> Result<Self> {
        Ok(Self(
            self.0
                .checked_sub(rhs.0)
                .ok_or_else(|| anyhow::anyhow!("余额或持仓不足"))?,
        ))
    }
    pub fn ratio(self, n: Self, d: Self) -> Result<Self> {
        self.scale(n, d, false)
    }
    pub fn ceil_ratio(self, n: Self, d: Self) -> Result<Self> {
        self.scale(n, d, true)
    }
    fn scale(self, n: Self, d: Self, ceil: bool) -> Result<Self> {
        ensure!(d > ZERO, "数量不能为零");
        let prod = U256::from(self.0) * U256::from(n.0);
        let div = U256::from(d.0);
        let result = if ceil {
            (prod + div - U256::ONE) / div
        } else {
            prod / div
        };
        Ok(Self(u128::try_from(result)?))
    }
    pub fn cost(self, price: Self) -> Result<Self> {
        self.ratio(price, ONE)
    }
    pub fn saturating_sub(self, n: Self) -> Self {
        Self(self.0.saturating_sub(n.0))
    }
    pub fn diff(self, rhs: Self) -> String {
        let sign = if self < rhs { "-" } else { "" };
        format!("{sign}{}", Amount(self.0.abs_diff(rhs.0)))
    }
}
impl FromStr for Amount {
    type Err = anyhow::Error;
    fn from_str(s: &str) -> Result<Self> {
        let (whole, frac) = s.split_once('.').unwrap_or((s, ""));
        ensure!(
            !whole.is_empty()
                && whole.len() <= 39
                && frac.len() <= 18
                && whole
                    .bytes()
                    .chain(frac.bytes())
                    .all(|c| c.is_ascii_digit()),
            "要求非负十进制字符串，最多 18 位小数"
        );
        Self::from_wei(&format!("{whole}{frac:0<18}"))
    }
}
impl fmt::Display for Amount {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0 / SCALE)?;
        if !self.0.is_multiple_of(SCALE) {
            write!(
                f,
                ".{}",
                format!("{:018}", self.0 % SCALE).trim_end_matches('0')
            )?;
        }
        Ok(())
    }
}
impl Serialize for Amount {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.collect_str(self)
    }
}
impl<'de> Deserialize<'de> for Amount {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let s = String::deserialize(d)?;
        s.parse().map_err(serde::de::Error::custom)
    }
}
pub fn now() -> i64 {
    Utc::now().timestamp_millis()
}
pub fn bjt(ms: i64) -> String {
    DateTime::<Utc>::from_timestamp_millis(ms)
        .map(|t| {
            t.with_timezone(&FixedOffset::east_opt(8 * 3600).unwrap())
                .format("%Y-%m-%d %H:%M:%S")
                .to_string()
        })
        .unwrap_or_else(|| "时间未知".into())
}
pub fn beijing_day(ms: i64) -> i64 {
    (ms + 28_800_000).div_euclid(86_400_000)
}
pub fn hex(s: &str, bytes: usize) -> bool {
    s.len() == 2 + bytes * 2 && s.starts_with("0x") && s[2..].bytes().all(|b| b.is_ascii_hexdigit())
}
pub fn address(a: &str) -> Result<String> {
    ensure!(hex(a, 20), "钱包地址格式错误");
    Ok(a.to_ascii_lowercase())
}
pub fn hex_height(s: &str) -> Result<u64> {
    ensure!(s.starts_with("0x"), "无效区块高度");
    Ok(u64::from_str_radix(&s[2..], 16)?)
}
pub fn clean(s: &str) -> String {
    s.chars()
        .filter(|c| !c.is_control() && !matches!(c,'\u{202a}'..='\u{202e}'|'\u{2066}'..='\u{2069}'))
        .take(64)
        .collect()
}
