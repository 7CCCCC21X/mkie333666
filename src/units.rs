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
        // Every book level and stored balance is parsed here. Up to 19 integer
        // digits fit a u64 and cannot overflow once scaled, so no buffer is needed.
        if whole.len() > 19 {
            return Self::from_wei(&format!("{whole}{frac:0<18}"));
        }
        let digits = |text: &str| text.bytes().fold(0u64, |n, c| n * 10 + u64::from(c - b'0'));
        let scaled = digits(frac) * 10u64.pow(18 - frac.len() as u32);
        Ok(Self(u128::from(digits(whole)) * SCALE + u128::from(scaled)))
    }
}
impl fmt::Display for Amount {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let whole = self.0 / SCALE;
        let mut frac = (self.0 % SCALE) as u64;
        if frac == 0 {
            return write!(f, "{whole}");
        }
        let mut width = 18;
        while frac.is_multiple_of(10) {
            frac /= 10;
            width -= 1;
        }
        write!(f, "{whole}.{frac:0width$}")
    }
}
impl Serialize for Amount {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.collect_str(self)
    }
}
impl<'de> Deserialize<'de> for Amount {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        // Parse straight from the input text. Numbers are still rejected.
        struct Text;
        impl serde::de::Visitor<'_> for Text {
            type Value = Amount;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a string")
            }
            fn visit_str<E: serde::de::Error>(self, s: &str) -> Result<Amount, E> {
                s.parse().map_err(E::custom)
            }
        }
        d.deserialize_str(Text)
    }
}
pub fn now() -> i64 {
    Utc::now().timestamp_millis()
}
/// How far ahead of our clock a timestamp may be and still count as now. The venue's
/// clock, the block proposer's clock and ours never agree exactly, and a time sync can
/// step ours back. A timestamp up to this far ahead is current, one further is refused.
pub const CLOCK_SKEW_MS: i64 = 1000;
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
    ms.saturating_add(28_800_000).div_euclid(86_400_000)
}
/// "22:31" in Beijing time.
pub fn clock(ms: i64) -> String {
    let full = bjt(ms);
    let part = full.get(11..16).map(str::to_owned);
    part.unwrap_or(full)
}
/// Earliest plausible Predict activity timestamp (2020-01-01T00:00:00Z).
pub const MIN_ACTIVITY_MS: i64 = 1_577_836_800_000;
/// Validates an activity timestamp: plausible epoch ms and not ahead of wall clock beyond skew.
pub fn valid_activity_ts(ms: i64, now_ms: i64) -> bool {
    ms >= MIN_ACTIVITY_MS && ms <= now_ms.saturating_add(CLOCK_SKEW_MS)
}
/// Unified Beijing time formatting for recent activity across Web and Telegram:
/// same day `HH:MM:SS`, same year `MM-DD HH:MM:SS`, cross-year `YYYY-MM-DD HH:MM:SS`.
pub fn format_activity_bjt(now_ms: i64, ms: i64) -> String {
    let full = bjt(ms);
    let now_full = bjt(now_ms);
    if beijing_day(ms) == beijing_day(now_ms) {
        full.get(11..19).unwrap_or(&full).to_owned()
    } else if full.get(..4) == now_full.get(..4) {
        full.get(5..19).unwrap_or(&full).to_owned()
    } else {
        full
    }
}
/// At most two decimals, as people read money and shares: "150.06", "50", "0.5".
pub fn short(a: Amount) -> String {
    let cents = a.0 / (SCALE / 100);
    let (whole, frac) = (cents / 100, cents % 100);
    match frac {
        0 => format!("{whole}"),
        _ if frac % 10 == 0 => format!("{whole}.{}", frac / 10),
        _ => format!("{whole}.{frac:02}"),
    }
}
/// A price to three decimals, as the venue ticks: "0.52", "0.515".
pub fn price(a: Amount) -> String {
    let milli = a.0 / (SCALE / 1000);
    let text = format!("{}.{:03}", milli / 1000, milli % 1000);
    text.trim_end_matches('0').trim_end_matches('.').to_owned()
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
    clip(s, 64)
}
/// At most `n` characters on one line, without control, line separator or bidirectional
/// override characters. Names end up in alerts, where a line break could fake a line.
pub fn clip(s: &str, n: usize) -> String {
    s.chars()
        .filter(|c| {
            !c.is_control()
                && !matches!(c, '\u{2028}' | '\u{2029}' | '\u{202a}'..='\u{202e}' | '\u{2066}'..='\u{2069}')
        })
        .take(n)
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The definition the parser has to keep: pad to 18 decimals and read the digits as wei.
    fn padded(text: &str) -> Result<Amount> {
        let (whole, frac) = text.split_once('.').unwrap_or((text, ""));
        Amount::from_wei(&format!("{whole}{frac:0<18}"))
    }

    #[test]
    fn clipped_text_stays_on_one_line() {
        let text = "小号A\n\r\u{85}\u{2028}\u{2029}\u{202e}\u{2066}（已撤销）";
        assert_eq!(clip(text, 32), "小号A（已撤销）");
        assert_eq!(clip("小号A（已撤销）", 3), "小号A");
    }

    #[test]
    fn decimal_text_is_exact_at_every_length_boundary() -> Result<()> {
        for text in [
            "0",
            "0.51",
            "1.",
            "007.50",
            "47623.712377568573610286",
            "0.999999999999999999",
            // 19 integer digits are the longest text read without a buffer.
            "9999999999999999999.999999999999999999",
            "10000000000000000000",
            "18446744073709551616.5",
        ] {
            let value: Amount = text.parse()?;
            assert_eq!(value, padded(text)?, "{text}");
            let shown = value.to_string();
            assert_eq!(shown.parse::<Amount>()?, value, "{text}");
            assert_eq!(serde_json::to_string(&value)?, format!("\"{shown}\""));
            assert_eq!(
                serde_json::from_str::<Amount>(&format!("\"{text}\""))?,
                value
            );
        }
        for (wei, text) in [
            (0, "0"),
            (1, "0.000000000000000001"),
            (10, "0.00000000000000001"),
            (SCALE / 2, "0.5"),
            (SCALE, "1"),
            (SCALE + 1, "1.000000000000000001"),
            (u128::MAX, "340282366920938463463.374607431768211455"),
        ] {
            assert_eq!(Amount(wei).to_string(), text);
            assert_eq!(text.parse::<Amount>()?, Amount(wei));
        }
        let too_long = "9".repeat(40);
        for text in [
            "",
            ".",
            ".5",
            "-1",
            "+1",
            "1e3",
            " 1",
            "1.2.3",
            "1,5",
            "٣",
            "0.0000000000000000001",
            "340282366920938463463.374607431768211456",
            too_long.as_str(),
        ] {
            assert!(text.parse::<Amount>().is_err(), "{text:?}");
        }
        // A JSON number never becomes an amount.
        assert!(serde_json::from_str::<Amount>("1").is_err());
        assert!(serde_json::from_str::<Amount>("0.5").is_err());
        Ok(())
    }
}
