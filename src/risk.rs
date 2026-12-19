//! The money limits: the strategy's capital, the size of each entry and the caps on
//! exposure and loss. They come from the config, in live mode from the risk file, and the
//! web console can change them while the bot runs. The limits in force are kept in the
//! ledger, so the resident process, the console, Telegram and every command read the same
//! values, and a change applies from the next decision.
//!
//! At start, limits configured differently from the last start replace the ones in force,
//! console changes included. When the configuration is unchanged, the console's changes stay.
use crate::{
    config::Config,
    db,
    orders::Portfolio,
    units::{Amount, ONE, ZERO},
};
use anyhow::{Result, bail};
use rusqlite::Connection;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::fmt;

/// The limits in force.
const IN_FORCE: &str = "risk";
/// The configured limits at the last start.
const CONFIGURED: &str = "risk_file";
/// The capital the strategy's cash was last set to.
const CAPITAL: &str = "capital";
/// Typing errors stop here. A real allotment is far smaller.
const MOST: u128 = 1_000_000;
const MOST_MARKETS: usize = 100;
/// The alert kind of every change.
pub const CHANGED: &str = "风控已修改";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Risk {
    /// The strategy's allotment. Its cash starts here and moves by the difference when it changes.
    pub capital: Amount,
    /// The amount of every entry while `ratio` is zero.
    pub fixed: Amount,
    /// Otherwise every entry is this share of the leader's buy.
    pub ratio: Amount,
    pub max_order: Amount,
    /// Bought in one market in total.
    pub max_market: Amount,
    pub max_markets: usize,
    /// Today's realized loss, the cost of open positions and a new entry stay within this.
    pub loss: Amount,
}

/// A change the limits do not allow. The text is meant for the person who asked.
#[derive(Debug)]
pub struct Refused(pub String);
impl fmt::Display for Refused {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for Refused {}

impl Risk {
    pub fn of(cfg: &Config) -> Self {
        Self {
            capital: cfg.cash,
            fixed: cfg.fixed,
            ratio: cfg.ratio,
            max_order: cfg.max_order,
            max_market: cfg.max_market,
            max_markets: cfg.max_markets,
            loss: cfg.loss,
        }
    }
    pub fn apply(&self, cfg: &mut Config) {
        cfg.cash = self.capital;
        cfg.fixed = self.fixed;
        cfg.ratio = self.ratio;
        cfg.max_order = self.max_order;
        cfg.max_market = self.max_market;
        cfg.max_markets = self.max_markets;
        cfg.loss = self.loss;
    }
    /// The limits in force: those in the ledger, else the configured ones.
    pub fn load(c: &Connection, cfg: &Config) -> Result<Self> {
        Ok(db::get(c, IN_FORCE)?.unwrap_or_else(|| Self::of(cfg)))
    }
    /// `cfg` with the limits in force, for the pages that show them.
    pub fn config(c: &Connection, cfg: &Config) -> Result<Config> {
        let mut cfg = cfg.clone();
        Self::load(c, &cfg)?.apply(&mut cfg);
        Ok(cfg)
    }
    /// The entry for a leader's buy of `total`.
    pub fn budget(&self, total: Amount) -> Result<Amount> {
        Ok(if self.ratio > ZERO {
            total.cost(self.ratio)?
        } else {
            self.fixed
        }
        .min(self.max_order))
    }
    /// The largest entry these limits can make.
    pub fn largest(&self) -> Amount {
        if self.ratio > ZERO {
            self.max_order
        } else {
            self.fixed.min(self.max_order)
        }
    }
    /// Why the console may not set these limits, one reason each. Limits that could never
    /// open an entry are refused too: they would look like a working setting.
    pub fn problems(&self) -> Vec<String> {
        self.problems_for(false)
    }
    pub fn problems_for(&self, live: bool) -> Vec<String> {
        let most = Amount(MOST * ONE.0);
        let mut p = vec![];
        let zero_bad = if live {
            [self.max_order, self.max_market, self.loss].contains(&ZERO) || self.max_markets == 0
        } else {
            [self.capital, self.max_order, self.max_market, self.loss].contains(&ZERO)
                || self.max_markets == 0
        };
        if zero_bad {
            p.push(
                if live {
                    "单笔上限、每期累计买入和亏损上限都要大于 0，同时持仓市场至少 1 个"
                } else {
                    "策略本金、单笔上限、每期累计买入和亏损上限都要大于 0，同时持仓市场至少 1 个"
                }
                .to_owned(),
            );
        }
        let over_most = if live {
            [self.fixed, self.max_order, self.max_market, self.loss]
                .iter()
                .any(|a| *a > most)
        } else {
            [
                self.capital,
                self.fixed,
                self.max_order,
                self.max_market,
                self.loss,
            ]
            .iter()
            .any(|a| *a > most)
        };
        if over_most || self.max_markets > MOST_MARKETS {
            p.push(format!(
                "金额最多 {MOST} U，同时持仓市场最多 {MOST_MARKETS} 个"
            ));
        }
        if self.ratio > ONE {
            p.push("比例最多 1，即目标买入额的 100%".to_owned());
        }
        if self.ratio == ZERO {
            if self.fixed == ZERO {
                p.push("每单金额要大于 0".to_owned());
            } else if self.fixed > self.max_order {
                p.push(format!(
                    "每单金额 {} U 超过单笔上限 {} U，实际只会下 {} U。请一起调高单笔上限",
                    self.fixed, self.max_order, self.max_order
                ));
            }
        }
        let top = self.largest();
        if top > ZERO {
            let what = if self.ratio > ZERO {
                format!("单笔上限 {top} U")
            } else {
                format!("每单金额 {top} U")
            };
            let caps: &[(&str, Amount)] = if live {
                &[("每期累计买入", self.max_market), ("亏损上限", self.loss)]
            } else {
                &[
                    ("每期累计买入", self.max_market),
                    ("亏损上限", self.loss),
                    ("策略本金", self.capital),
                ]
            };
            for &(name, cap) in caps {
                if cap > ZERO && top > cap {
                    p.push(format!("{what} 超过{name} {cap} U，这样的一单开不出来"));
                }
            }
        }
        p
    }
    /// Whether `new` allows more money at risk anywhere.
    pub fn raises(&self, new: &Self) -> bool {
        self.raises_for(new, false)
    }
    pub fn raises_for(&self, new: &Self, live: bool) -> bool {
        (!live && new.capital > self.capital)
            || new.largest() > self.largest()
            || new.max_order > self.max_order
            || new.max_market > self.max_market
            || new.max_markets > self.max_markets
            || new.loss > self.loss
            || (new.ratio > ZERO) != (self.ratio > ZERO)
            || new.ratio > self.ratio
    }
    /// One line per change, old → new.
    pub fn changes(&self, new: &Self) -> Vec<String> {
        self.changes_for(new, false)
    }
    pub fn changes_for(&self, new: &Self, live: bool) -> Vec<String> {
        fn amount(lines: &mut Vec<String>, name: &str, old: Amount, new: Amount) {
            if old != new {
                lines.push(format!("{name}：{old} → {new} U"));
            }
        }
        let size = |r: &Self| {
            if r.ratio > ZERO {
                format!("目标买入额 × {}", r.ratio)
            } else {
                format!("{} U", r.fixed)
            }
        };
        let mut lines = vec![];
        if !live {
            amount(&mut lines, "策略本金", self.capital, new.capital);
        }
        let (from, to) = (size(self), size(new));
        if from != to {
            lines.push(format!("每单金额：{from} → {to}"));
        } else if self.fixed != new.fixed {
            amount(
                &mut lines,
                "固定金额（按比例下单时不用）",
                self.fixed,
                new.fixed,
            );
        }
        amount(&mut lines, "单笔上限", self.max_order, new.max_order);
        amount(&mut lines, "每期累计买入", self.max_market, new.max_market);
        if self.max_markets != new.max_markets {
            lines.push(format!(
                "同时持仓市场：{} → {} 个",
                self.max_markets, new.max_markets
            ));
        }
        amount(&mut lines, "亏损上限", self.loss, new.loss);
        lines
    }
}

/// The configured limits as of the last start, else those of `cfg`.
pub fn configured(c: &Connection, cfg: &Config) -> Result<Risk> {
    Ok(db::get(c, CONFIGURED)?.unwrap_or_else(|| Risk::of(cfg)))
}
/// The limits a start with `cfg` puts in force: the configured ones on a first start and
/// whenever they differ from those of the last start, otherwise those in force.
pub fn next_start(c: &Connection, cfg: &Config) -> Result<Risk> {
    let configured = Risk::of(cfg);
    Ok(
        match (
            db::get::<Risk>(c, CONFIGURED)?,
            db::get::<Risk>(c, IN_FORCE)?,
        ) {
            (Some(last), Some(current)) if last == configured => current,
            _ => configured,
        },
    )
}
/// Only a resident process of this version adopts the limits at start and reads them from
/// the ledger. An older one would ignore a change.
pub fn editable(c: &Connection) -> Result<bool> {
    Ok(db::get::<Risk>(c, CONFIGURED)?.is_some())
}

/// At start, puts `next_start` in force. Returns what changed, for an alert.
pub fn adopt(c: &Connection, cfg: &Config, time: i64) -> Result<Option<String>> {
    let new = next_start(c, cfg)?;
    let lines = put_in_force(c, cfg, &new, time)?;
    db::put(c, CONFIGURED, &Risk::of(cfg))?;
    if lines.is_empty() {
        return Ok(None);
    }
    // Spaced the way Chinese text sets a Latin word.
    let source = if db::flag(c, "live")? {
        "风控文件"
    } else {
        "config.json "
    };
    let text = format!("{source}有改动，启动时按其生效：\n{}", lines.join("\n"));
    db::audit(c, "risk", json!({"by": "start", "to": new}))?;
    db::emit(c, &alert_id(c), CHANGED, time, &text)?;
    Ok(Some(text))
}

/// A change from the web console. `base` is what the page showed, so that a change made
/// meanwhile is not overwritten. Alerts and audits the change in the same transaction and
/// returns one line per change.
pub fn change(
    c: &Connection,
    cfg: &Config,
    base: &Risk,
    new: &Risk,
    time: i64,
) -> Result<Vec<String>> {
    if !editable(c)? {
        bail!(Refused(
            "机器人还在用旧版本，改了也不会生效。请先重启换上新版本（实盘：sudo bash live.sh start），再在这里修改"
                .into()
        ));
    }
    let live = db::flag(c, "live")?;
    let current = Risk::load(c, cfg)?;
    if current != *base {
        bail!(Refused(
            "风控刚被修改过，页面上的数值已过期。请刷新后重新修改".into()
        ));
    }
    let mut new = new.clone();
    if live {
        // Live mode spends directly from the execution wallet; keep capital unchanged.
        new.capital = current.capital;
    }
    let problems = new.problems_for(live);
    if !problems.is_empty() {
        bail!(Refused(problems.join("；")));
    }
    if current == new {
        bail!(Refused("没有改动".into()));
    }
    let lines = put_in_force(c, cfg, &new, time)?;
    db::audit(c, "risk", json!({"by": "web", "from": current, "to": new}))?;
    db::emit(
        c,
        &alert_id(c),
        CHANGED,
        time,
        &format!(
            "来自网页控制台，下一笔决策起生效\n{}\n{}",
            lines.join("\n"),
            Portfolio::load(c, cfg, time)?.summary()
        ),
    )?;
    Ok(lines)
}

/// Named after the audit row just written, which no other change shares, even within
/// the same millisecond.
fn alert_id(c: &Connection) -> String {
    format!("limits:{}", c.last_insert_rowid())
}
/// Puts `new` in force. In paper mode a new capital moves the strategy's cash by the
/// difference; in live mode cash always tracks the execution wallet directly.
fn put_in_force(c: &Connection, cfg: &Config, new: &Risk, time: i64) -> Result<Vec<String>> {
    let live = db::flag(c, "live")?;
    let capital = db::get::<Amount>(c, CAPITAL)?;
    let old = match db::get::<Risk>(c, IN_FORCE)? {
        Some(old) => old,
        // Older versions kept only the capital and used the configured rest.
        None => Risk {
            capital: capital.unwrap_or(new.capital),
            ..Risk::of(cfg)
        },
    };
    let mut lines = old.changes_for(new, live);
    if !live
        && let Some(from) = capital
        && from != new.capital
    {
        let mut p = Portfolio::load(c, cfg, time)?;
        let Ok(cash) = p.cash.plus(new.capital)?.minus(from) else {
            bail!(Refused(format!(
                "策略本金不能从 {from} U 降到 {} U：持仓还占用着这部分资金，请等持仓结算后再调低",
                new.capital
            )));
        };
        lines.push(format!("策略现金：{} → {cash} U", p.cash));
        p.cash = cash;
        p.save(c)?;
    }
    db::put(c, CAPITAL, &new.capital)?;
    db::put(c, IN_FORCE, new)?;
    Ok(lines)
}
