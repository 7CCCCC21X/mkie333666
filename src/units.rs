//! 18-decimal unsigned values. Never deserialize a price as a binary float.
use anyhow::{Result, ensure};
use chrono::{DateTime, FixedOffset, Utc};
use ethnum::U256;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use sha3::{Digest, Keccak256};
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

/// Computes `(raw_vwap, recovered_tick_vwap)` where `raw_vwap = floor(cash * SCALE / qty)`.
///
/// Recovers the immediately adjacent market tick `p_next = ((p_raw / tick) + 1) * tick`
/// ONLY when ALL strict single-fill integer-truncation invariants hold:
/// 1. `fill_count == 1`: multi-fill aggregates may span mixed ticks and NEVER round up.
/// 2. `tick > 0`, `p_raw` is not already an exact multiple of `tick`, and `p_next <= ONE`.
/// 3. `p_next - p_raw <= (tick / 1_000_000).max(1)` (<= 0.0001% of one tick), so genuine
///    sub-tick averages (e.g. `0.51999`, `0.482797...`) never round up.
/// 4. Exact cross-multiplied deficit `qty * p_next - cash * SCALE <= SCALE + p_next`
///    (at most 1 wei of USDT + 1 wei of shares from on-chain integer truncation).
pub fn check_exact_tick_recovery(
    cash: Amount,
    qty: Amount,
    tick: u128,
    fill_count: u32,
) -> Result<(Amount, Option<Amount>)> {
    let raw = cash.ratio(ONE, qty)?;
    if fill_count != 1 || tick == 0 || raw.0.is_multiple_of(tick) {
        return Ok((raw, None));
    }
    let Some(next_raw) = (raw.0 / tick)
        .checked_add(1)
        .and_then(|k| k.checked_mul(tick))
    else {
        return Ok((raw, None));
    };
    if next_raw > ONE.0 {
        return Ok((raw, None));
    }
    let max_price_eps = (tick / 1_000_000).max(1);
    if next_raw - raw.0 > max_price_eps {
        return Ok((raw, None));
    }
    let lhs = U256::from(qty.0) * U256::from(next_raw);
    let rhs = U256::from(cash.0) * U256::from(SCALE);
    if lhs <= rhs {
        return Ok((raw, Some(Amount(next_raw))));
    }
    let deficit = lhs - rhs;
    let max_deficit = U256::from(SCALE) + U256::from(next_raw);
    if deficit <= max_deficit {
        Ok((raw, Some(Amount(next_raw))))
    } else {
        Ok((raw, None))
    }
}

/// Convenience wrapper returning the recovered single-fill exact tick VWAP when strictly proved,
/// otherwise the exact floored `cash / qty`.
pub fn exact_tick_vwap(cash: Amount, qty: Amount, tick: u128, fill_count: u32) -> Result<Amount> {
    let (raw, recovered) = check_exact_tick_recovery(cash, qty, tick, fill_count)?;
    Ok(recovered.unwrap_or(raw))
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
/// "22:31:05" in Beijing time.
pub fn clock_seconds(ms: i64) -> String {
    let full = bjt(ms);
    let part = full.get(11..).map(str::to_owned);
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
/// Rounds an 18-decimal price half-up to the nearest thousandth (0.001) without overflow.
pub fn round_milli(a: Amount) -> u128 {
    let step = SCALE / 1000;
    (a.0 / step).saturating_add(u128::from(a.0 % step >= step / 2))
}
/// Formats a rounded thousandths value as a trimmed decimal string: "0.52", "0.515", "0.03".
pub fn format_milli(milli: u128) -> String {
    let text = format!("{}.{:03}", milli / 1000, milli % 1000);
    text.trim_end_matches('0').trim_end_matches('.').to_owned()
}
/// A price rounded half-up to three decimals, as the venue ticks: "0.52", "0.515", "0.03".
pub fn price(a: Amount) -> String {
    format_milli(round_milli(a))
}
pub fn hex(s: &str, bytes: usize) -> bool {
    s.len() == 2 + bytes * 2 && s.starts_with("0x") && s[2..].bytes().all(|b| b.is_ascii_hexdigit())
}
pub fn address(a: &str) -> Result<String> {
    ensure!(hex(a, 20), "钱包地址格式错误");
    Ok(a.to_ascii_lowercase())
}
/// Validates a 20-byte EVM wallet address (lowercase, uppercase, or mixed-case EIP-55)
/// and returns its canonical lowercase form for internal storage and matching.
pub fn validate_wallet_address(a: &str) -> Result<String> {
    address(a)
}
/// Computes the canonical EIP-55 mixed-case checksummed address using Keccak-256.
/// Available in both default and `exchange` builds without altering signing paths.
pub fn checksum_address(a: &str) -> Result<String> {
    let lower = address(a)?;
    let digest = Keccak256::digest(&lower.as_bytes()[2..]);
    let mut out = String::with_capacity(42);
    out.push_str("0x");
    for (i, b) in lower.as_bytes()[2..].iter().copied().enumerate() {
        let nibble = if i % 2 == 0 {
            digest[i / 2] >> 4
        } else {
            digest[i / 2] & 0x0f
        };
        let ch = if b.is_ascii_alphabetic() && nibble >= 8 {
            b.to_ascii_uppercase()
        } else {
            b
        };
        out.push(ch as char);
    }
    Ok(out)
}
/// Canonical Predict.fun Chinese portfolio URL using an EIP-55 checksummed wallet address.
pub fn predict_portfolio_url(a: &str) -> Result<String> {
    Ok(format!(
        "https://predict.fun/zh-cn/portfolio/{}",
        checksum_address(a)?
    ))
}
/// Canonical BscScan wallet address URL using an EIP-55 checksummed wallet address.
pub fn bscscan_address_url(a: &str) -> Result<String> {
    Ok(format!(
        "https://bscscan.com/address/{}",
        checksum_address(a)?
    ))
}
/// Canonical BscScan transaction URL for a validated 32-byte transaction hash.
pub fn bscscan_transaction_url(tx: &str) -> Result<String> {
    ensure!(hex(tx, 32), "交易哈希格式错误");
    Ok(format!(
        "https://bscscan.com/tx/{}",
        tx.to_ascii_lowercase()
    ))
}
/// Strictly extracts a normalized lowercase 20-byte wallet address from either:
/// - a bare 20-byte `0x...` address (any valid hex casing),
/// - an HTTPS Predict.fun wallet URL (`portfolio` or legacy `profile`, optional `/zh-cn/` or `/en/`),
/// - an HTTPS BscScan address URL (`https://bscscan.com/address/0x...`).
///
/// Rejects transaction URLs (`/tx/`), 32-byte hashes, non-HTTPS schemes, and untrusted hosts.
pub fn extract_wallet_address(raw: &str) -> Option<String> {
    let token = raw.trim().trim_matches(|c: char| {
        matches!(
            c,
            '<' | '>' | '(' | ')' | '[' | ']' | '（' | '）' | '"' | '\'' | '`'
        )
    });
    if token.is_empty() {
        return None;
    }
    if token.get(..2).is_some_and(|p| p.eq_ignore_ascii_case("0x")) {
        return address(&token.to_ascii_lowercase()).ok();
    }
    let rest = token.strip_prefix("https://")?;
    let (host, path) = rest.split_once('/')?;
    let host_lc = host.to_ascii_lowercase();
    let path_clean = path.split(['?', '#']).next().unwrap_or("");
    let segs: Vec<&str> = path_clean.split('/').filter(|s| !s.is_empty()).collect();
    let candidate = if host_lc == "predict.fun" {
        match segs.as_slice() {
            [kind, addr]
                if kind.eq_ignore_ascii_case("portfolio")
                    || kind.eq_ignore_ascii_case("profile") =>
            {
                Some(*addr)
            }
            [lang, kind, addr]
                if (lang.eq_ignore_ascii_case("zh-cn") || lang.eq_ignore_ascii_case("en"))
                    && (kind.eq_ignore_ascii_case("portfolio")
                        || kind.eq_ignore_ascii_case("profile")) =>
            {
                Some(*addr)
            }
            _ => None,
        }
    } else if host_lc == "bscscan.com" {
        match segs.as_slice() {
            [kind, addr] if kind.eq_ignore_ascii_case("address") => Some(*addr),
            _ => None,
        }
    } else {
        None
    }?;
    address(&candidate.to_ascii_lowercase()).ok()
}
/// Safely normalizes legacy Predict wallet URLs (`/profile/` and `/zh-cn/profile/`, plus
/// non-localized or non-checksummed `/portfolio/` URLs) inside stored or queued alert text
/// into `https://predict.fun/zh-cn/portfolio/{EIP55}` at display/send time without mutating
/// the underlying SQLite records. Idempotent on already-correct URLs.
pub fn normalize_legacy_predict_links(text: &str) -> String {
    const PREFIXES: [&str; 4] = [
        "https://predict.fun/zh-cn/profile/",
        "https://predict.fun/profile/",
        "https://predict.fun/zh-cn/portfolio/",
        "https://predict.fun/portfolio/",
    ];
    if !text.contains("https://predict.fun/") {
        return text.to_owned();
    }
    let bytes = text.as_bytes();
    let mut out = String::with_capacity(text.len() + 32);
    let mut pos = 0usize;
    while let Some(rel) = text[pos..].find("https://predict.fun/") {
        let start = pos + rel;
        out.push_str(&text[pos..start]);
        let tail = &text[start..];
        let matched = PREFIXES.iter().find_map(|prefix| {
            let after = tail.strip_prefix(prefix)?;
            let raw_addr = after.get(..42)?;
            // Must be strictly 42 chars (0x + 40 hex) and NOT followed by hex/word chars (e.g. tx hash).
            let next_byte = bytes.get(start + prefix.len() + 42).copied();
            let boundary_ok = next_byte.is_none_or(|b| !b.is_ascii_alphanumeric() && b != b'_');
            if boundary_ok && let Ok(canonical) = predict_portfolio_url(raw_addr) {
                Some((prefix.len() + 42, canonical))
            } else {
                None
            }
        });
        if let Some((consumed, canonical)) = matched {
            out.push_str(&canonical);
            pos = start + consumed;
        } else {
            let step = "https://predict.fun/".len();
            out.push_str(&text[start..start + step]);
            pos = start + step;
        }
    }
    out.push_str(&text[pos..]);
    out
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

    #[test]
    fn exact_tick_vwap_recovers_only_wei_truncation() -> Result<()> {
        let tick = SCALE / 100; // 0.01
        // Sample A (22:26:29): 893.412881355932085264 / 1718.101694915254010124 -> 0.519999... -> 0.52.
        let ca: Amount = "893.412881355932085264".parse()?;
        let qa: Amount = "1718.101694915254010124".parse()?;
        assert_eq!(ca.ratio(ONE, qa)?, "0.519999999999999999".parse()?);
        assert_eq!(exact_tick_vwap(ca, qa, tick, 1)?, "0.52".parse()?);
        // Multi-fill aggregate (fill_count > 1) MUST NEVER recover upward (mixed-tick safety).
        assert_eq!(
            check_exact_tick_recovery(ca, qa, tick, 2)?,
            ("0.519999999999999999".parse()?, None)
        );

        // Sample B (22:35:19, 5366076): 481.48148148148148148 / 925.925925925925925924 -> exact 0.52.
        let cb: Amount = "481.48148148148148148".parse()?;
        let qb: Amount = "925.925925925925925924".parse()?;
        assert_eq!(cb.ratio(ONE, qb)?, "0.519999999999999999".parse()?);
        assert_eq!(exact_tick_vwap(cb, qb, tick, 1)?, "0.52".parse()?);

        // Sample C (22:40:12, 5366161): 499.999999999999999999 / 1111.11111111111111111 -> exact 0.45.
        let cc: Amount = "499.999999999999999999".parse()?;
        let qc: Amount = "1111.11111111111111111".parse()?;
        assert_eq!(cc.ratio(ONE, qc)?, "0.449999999999999999".parse()?);
        assert_eq!(exact_tick_vwap(cc, qc, tick, 1)?, "0.45".parse()?);

        // Sample D (22:43:47, 5366161): 835.725382906594972093 / 1731.005487564479534884 -> MUST NOT round up!
        let cd: Amount = "835.725382906594972093".parse()?;
        let qd: Amount = "1731.005487564479534884".parse()?;
        let raw_d = cd.ratio(ONE, qd)?;
        assert_eq!(check_exact_tick_recovery(cd, qd, tick, 1)?, (raw_d, None));
        assert_eq!(exact_tick_vwap(cd, qd, tick, 1)?, raw_d);

        // Real live trade 5364604 (0.03): cash/qty floored to 0.029999999999999999 -> exact 0.03.
        let c2: Amount = "85.714285714285714285".parse()?;
        let q2: Amount = "2857.142857142857142856".parse()?;
        assert_eq!(c2.ratio(ONE, q2)?, "0.029999999999999999".parse()?);
        assert_eq!(exact_tick_vwap(c2, q2, tick, 1)?, "0.03".parse()?);

        // Genuine sub-tick averages MUST NOT be rounded up to the next tick!
        for (cash_s, qty_s) in [
            ("51.9", "100"),
            ("51.99", "100"),
            ("51.999", "100"),
            ("51.999999", "100"),
            ("51.999999999", "100"),
        ] {
            let c: Amount = cash_s.parse()?;
            let q: Amount = qty_s.parse()?;
            let raw = c.ratio(ONE, q)?;
            assert_eq!(
                exact_tick_vwap(c, q, tick, 1)?,
                raw,
                "genuine sub-tick {cash_s}/{qty_s} must not round up"
            );
        }
        Ok(())
    }
}
