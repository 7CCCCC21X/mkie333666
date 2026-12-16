//! Paper execution against visible depth. No wallet, signer, allowance change or order API.
use crate::{
    config::Config,
    db,
    protocol::{Book, Direction, Fill, MIN_SHARES, Market, Side, keccak},
    units::{Amount, ONE, ZERO, beijing_day, now},
};
use anyhow::{Context, Result, ensure};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::json;

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct Quote {
    pub qty: Amount,
    pub cash: Amount,
    pub fee: Amount,
    pub fee_in_received_asset: Amount,
    pub avg: Amount,
    pub worst: Amount,
    pub impact: String,
    pub full: bool,
}
/// For a buy, budget is cash. For a sell, it is strategy-owned net shares.
/// All fee estimates are rounded against the strategy independently at each level.
pub fn quote(
    m: &Market,
    b: &Book,
    dir: Direction,
    side: Side,
    budget: Amount,
    limit: Amount,
) -> Result<Quote> {
    let levels = b.levels(dir, side)?;
    let mut q = Quote::default();
    let best = levels.first().map(|r| r.0).unwrap_or(ZERO);
    for (price, size) in levels {
        ensure!(price.0.is_multiple_of(m.tick()), "报价不符合市场精度");
        let buy = side == Side::Buy;
        if (buy && price > limit) || (!buy && price < limit) {
            break;
        }
        let take = if buy {
            budget.minus(q.cash)?.ratio(ONE, price)?
        } else {
            budget.minus(q.qty)?
        }
        .min(size);
        if take == ZERO {
            break;
        }
        let gross = if buy {
            take.ceil_ratio(price, ONE)?
        } else {
            take.cost(price)?
        };
        if gross == ZERO {
            break;
        }
        let mut rate = ONE.ratio(Amount(m.fee_rate_bps as u128), Amount(10000))?;
        for _ in 0..m.fee_exponent {
            rate = rate
                .ceil_ratio(price, ONE)?
                .ceil_ratio(ONE.minus(price)?, ONE)?;
        }
        let fee = take.ceil_ratio(rate, ONE)?;
        let received_fee = if buy {
            fee.ceil_ratio(ONE, price)?
        } else {
            fee
        };
        q.qty = q.qty.plus(take)?;
        q.cash = q.cash.plus(gross)?;
        q.fee = q.fee.plus(fee)?;
        q.fee_in_received_asset = q.fee_in_received_asset.plus(received_fee)?;
        q.worst = price;
    }
    if q.qty > ZERO {
        q.avg = q.cash.ratio(ONE, q.qty)?;
        q.impact = q.avg.diff(best);
        q.full = if side == Side::Buy {
            q.cash == budget
        } else {
            q.qty == budget
        };
    }
    Ok(q)
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Position {
    pub leader: String,
    pub dir: Direction,
    pub qty: Amount,
    pub basis: Amount,
    pub spent: Amount,
    pub opens: u32,
    pub sold: bool,
    pub seq: u32,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Portfolio {
    pub cash: Amount,
    pub day: i64,
    pub loss: Amount,
    pub positions: std::collections::BTreeMap<String, Position>,
}
impl Portfolio {
    pub fn load(c: &Connection, cfg: &Config, time: i64) -> Result<Self> {
        let day = beijing_day(time);
        let mut p = db::get::<Self>(c, "portfolio")?.unwrap_or_else(|| Self {
            cash: cfg.cash,
            loss: ZERO,
            day,
            positions: Default::default(),
        });
        if day > p.day {
            p.day = day;
            p.loss = ZERO;
        }
        Ok(p)
    }
    pub fn summary(&self) -> String {
        let mut text = format!("策略现金 {} U，今日已实现亏损 {} U", self.cash, self.loss);
        for (id, pos) in self.positions.iter().filter(|(_, p)| p.qty > ZERO) {
            text.push_str(&format!(
                "\n市场 {id}  {} {} 份，成本 {} U",
                pos.dir.cn(),
                pos.qty,
                pos.basis
            ));
        }
        text
    }
    pub fn save(&self, c: &Connection) -> Result<()> {
        db::put(c, "portfolio", self)?;
        db::put(c, "portfolio_summary", &self.summary())
    }
    /// The capital setting is the strategy's allotment, and the ledger starts with it as
    /// cash. A later change moves the cash by the difference, so that a lower setting
    /// does take effect. One below the money already in positions is refused.
    pub fn adopt_capital(c: &Connection, cfg: &Config, time: i64) -> Result<Option<String>> {
        let Some(old) = db::get::<Amount>(c, "capital")? else {
            db::put(c, "capital", &cfg.cash)?;
            return Ok(None);
        };
        if old == cfg.cash {
            return Ok(None);
        }
        let mut p = Self::load(c, cfg, time)?;
        if db::get::<Self>(c, "portfolio")?.is_some() {
            p.cash = p
                .cash
                .plus(cfg.cash)?
                .minus(old)
                .ok()
                .with_context(|| {
                    format!(
                        "本金上限不能从 {old} U 降到 {} U：持仓还占用着这部分资金，请等持仓结算后再调低",
                        cfg.cash
                    )
                })?;
            p.save(c)?;
        }
        db::put(c, "capital", &cfg.cash)?;
        Ok(Some(format!(
            "本金上限由 {old} U 改为 {} U，策略现金现为 {} U",
            cfg.cash, p.cash
        )))
    }
    pub fn can_open(&self, cfg: &Config, id: &str, budget: Amount) -> Result<bool> {
        let open = self.positions.values().filter(|p| p.qty >= MIN_SHARES);
        let active = open.clone().count();
        let worst = open
            .clone()
            .try_fold(self.loss, |acc, p| acc.plus(p.basis))?
            .plus(budget)?;
        let spent = self.positions.get(id).map_or(ZERO, |p| p.spent);
        Ok(budget > ZERO
            && budget <= self.cash
            && budget <= cfg.max_order
            && spent.plus(budget)? <= cfg.max_market
            && active < cfg.max_markets
            && worst <= cfg.loss)
    }
    fn realize(&mut self, cost: Amount, credit: Amount) -> Result<()> {
        self.cash = self.cash.plus(credit)?;
        self.loss = self.loss.plus(cost)?.saturating_sub(credit);
        Ok(())
    }
    /// A live sell keeps five significant digits, so selling a whole position leaves a
    /// rest behind. Under 0.01 share it can never be sold. It is booked as lost, so that
    /// the position closes and a reversal or the next market need not wait for settlement.
    fn write_off_leftover(&mut self, market: &str) -> Result<()> {
        if let Some(p) = self.positions.get_mut(market)
            && p.qty > ZERO
            && p.qty < MIN_SHARES
        {
            let basis = p.basis;
            p.qty = ZERO;
            p.basis = ZERO;
            self.realize(basis, ZERO)?;
        }
        Ok(())
    }
}
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum Status {
    Unknown,
    Pending,
    Filled,
    PartialCancelled,
    Cancelled,
    Failed,
}
impl Status {
    fn name(self) -> &'static str {
        match self {
            Self::Unknown => "UNKNOWN",
            Self::Pending => "PENDING",
            Self::Filled => "FILLED",
            Self::PartialCancelled => "PARTIAL_CANCELLED",
            Self::Cancelled => "CANCELLED",
            Self::Failed => "FAILED",
        }
    }
    fn open(self) -> bool {
        matches!(self, Self::Unknown | Self::Pending)
    }
}
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct Receipt {
    pub cash: Amount,
    pub qty: Amount,
    pub fee_asset: Amount,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Intent {
    pub id: String,
    pub hash: String,
    pub market: String,
    pub source: String,
    pub leader: String,
    pub dir: Direction,
    pub side: Side,
    pub seq: u32,
    pub target_qty: Amount,
    pub requested: Amount,
    pub limit: Amount,
    pub vwap: Amount,
    pub slippage: String,
    pub expected: Quote,
    pub status: Status,
    pub filled: Receipt,
}
impl Intent {
    pub fn plan(
        f: &Fill,
        seq: u32,
        requested: Amount,
        limit: Amount,
        vwap: Amount,
        q: Quote,
    ) -> Self {
        let id = format!("cluster:{}:{seq}", f.market);
        let hash = keccak(format!("paper:{id}:{}", f.id));
        Self {
            id,
            hash,
            market: f.market.clone(),
            source: f.id.clone(),
            leader: f.wallet.clone(),
            dir: f.dir,
            side: f.side,
            seq,
            target_qty: f.qty,
            requested,
            limit,
            vwap,
            slippage: q.avg.diff(vwap),
            expected: q,
            status: Status::Pending,
            filled: Receipt::default(),
        }
    }
    pub fn receipt(&self) -> Receipt {
        Receipt {
            cash: self.expected.cash,
            qty: self.expected.qty,
            fee_asset: self.expected.fee_in_received_asset,
        }
    }
    pub fn reserve(&self, c: &Connection) -> Result<bool> {
        if db::flag(c, "emergency")?
            || db::pending(c, Some(&self.market))?
            || self.side == Side::Buy && (db::flag(c, "pause")? || db::pending(c, None)?)
        {
            return Ok(false);
        }
        let inserted = c
            .prepare_cached("INSERT INTO intents VALUES (?,?,?,?,?,?) ON CONFLICT DO NOTHING")?
            .execute(params![
                self.id,
                self.hash,
                self.market,
                self.status.name(),
                self.source,
                serde_json::to_string(self)?
            ])?;
        Ok(inserted == 1)
    }
    pub fn by_hash(c: &Connection, hash: &str) -> Result<Option<Self>> {
        let data = c
            .prepare_cached("SELECT data FROM intents WHERE hash=?")?
            .query_row([hash], |r| r.get::<_, String>(0))
            .optional()?;
        data.map(|s| Ok(serde_json::from_str(&s)?)).transpose()
    }
}

/// Apply *cumulative* callbacks in a write transaction. A stale callback cannot manufacture a fill.
pub fn reconcile(
    c: &Connection,
    cfg: &Config,
    hash: &str,
    status: Status,
    r: Receipt,
    time: i64,
) -> Result<Amount> {
    let mut intent = Intent::by_hash(c, hash)?.context("不属于本策略的订单")?;
    if !intent.status.open() {
        return Ok(ZERO);
    }
    let prev = &intent.filled;
    let delta = r.qty.minus(prev.qty)?;
    let cash = r.cash.minus(prev.cash)?;
    let fee = r.fee_asset.minus(prev.fee_asset)?;
    ensure!(r.qty <= intent.expected.qty, "累计成交超过委托份额");
    ensure!(
        status != Status::Filled || r.qty == intent.expected.qty,
        "不完整的成交回报"
    );
    ensure!(
        !matches!(status, Status::Failed | Status::Cancelled) || r.qty == ZERO,
        "已成交部分不能直接标记为失败或未成交撤单"
    );
    ensure!(
        (delta > ZERO && cash > ZERO) || (delta == ZERO && cash == ZERO && fee == ZERO),
        "回报缺少相应的成交增量"
    );
    let mut portfolio = Portfolio::load(c, cfg, time)?;
    if delta > ZERO {
        match intent.side {
            Side::Buy => {
                if prev.qty == ZERO {
                    // A ledger from before leftovers were written off can still hold one.
                    portfolio.write_off_leftover(&intent.market)?;
                }
                ensure!(
                    r.cash <= intent.requested
                        && r.cash <= r.qty.ceil_ratio(intent.limit, ONE)?
                        && delta > fee,
                    "买入超限"
                );
                let p = portfolio
                    .positions
                    .entry(intent.market.clone())
                    .or_insert_with(|| Position {
                        leader: intent.leader.clone(),
                        dir: intent.dir,
                        qty: ZERO,
                        basis: ZERO,
                        spent: ZERO,
                        opens: 0,
                        sold: false,
                        seq: 0,
                    });
                ensure!(p.leader == intent.leader, "跟随账号不匹配");
                if prev.qty == ZERO {
                    ensure!(p.qty == ZERO, "已有策略敞口");
                    p.opens += 1;
                    p.dir = intent.dir;
                    p.sold = false;
                }
                ensure!(p.dir == intent.dir, "不能混合不同方向的持仓");
                p.qty = p.qty.plus(delta.minus(fee)?)?;
                p.basis = p.basis.plus(cash)?;
                p.spent = p.spent.plus(cash)?;
                p.seq = intent.seq;
                portfolio.cash = portfolio.cash.minus(cash)?;
            }
            Side::Sell => {
                ensure!(
                    r.qty <= intent.requested && r.cash >= r.qty.cost(intent.limit)? && fee < cash,
                    "卖出超限"
                );
                let p = portfolio
                    .positions
                    .get_mut(&intent.market)
                    .context("无策略持仓")?;
                ensure!(
                    p.leader == intent.leader && p.dir == intent.dir && p.qty >= delta,
                    "不能卖出非策略净份额"
                );
                let cost = p.basis.ratio(delta, p.qty)?;
                p.qty = p.qty.minus(delta)?;
                p.basis = p.basis.minus(cost)?;
                p.sold = true;
                p.seq = intent.seq;
                portfolio.realize(cost, cash.minus(fee)?)?;
                portfolio.write_off_leftover(&intent.market)?;
            }
        }
    }
    if intent.side == Side::Buy && delta > ZERO {
        let key = format!("goal:{}:{}", intent.market, intent.dir);
        db::put(c, &key, &portfolio.positions[&intent.market].qty)?;
    }
    portfolio.save(c)?;
    if r.qty > ZERO {
        intent.slippage = r.cash.ratio(ONE, r.qty)?.diff(intent.vwap);
    }
    intent.status = status;
    intent.filled = r;
    c.prepare_cached("UPDATE intents SET status=?,data=? WHERE hash=?")?
        .execute(params![
            status.name(),
            serde_json::to_string(&intent)?,
            hash
        ])?;
    // A sell cut short by no more than a rest that was written off has nothing left to check.
    let exited = intent.side == Side::Sell
        && status == Status::PartialCancelled
        && portfolio
            .positions
            .get(&intent.market)
            .is_some_and(|p| p.qty == ZERO);
    if matches!(
        status,
        Status::Unknown | Status::Failed | Status::PartialCancelled
    ) && !exited
    {
        db::pause(
            c,
            hash,
            &format!(
                "{}，市场 {}，策略订单 {}，禁止重复提交，需核对剩余持仓",
                status.name(),
                intent.market,
                hash
            ),
        )?;
    }
    Ok(delta)
}
pub fn settle(
    c: &Connection,
    cfg: &Config,
    m: &Market,
    winner: Direction,
    time: i64,
) -> Result<()> {
    ensure!(
        time >= m.end && !db::pending(c, Some(&m.id))?,
        "不能结算未到期或在途的市场"
    );
    let key = format!("winner:{}", m.id);
    if let Some(existing) = db::get::<Direction>(c, &key)? {
        ensure!(existing == winner, "结算方向冲突");
        return Ok(());
    }
    let mut p = Portfolio::load(c, cfg, time)?;
    if let Some(pos) = p.positions.get_mut(&m.id) {
        let paid = if pos.dir == winner { pos.qty } else { ZERO };
        let basis = pos.basis;
        pos.qty = ZERO;
        pos.basis = ZERO;
        p.realize(basis, paid)?;
        p.save(c)?;
        db::emit(
            c,
            &key,
            if db::flag(c, "live")? {
                "已结算估值"
            } else {
                "模拟结算"
            },
            time,
            &format!("市场 {}，胜方{}，可兑付估值 {} U", m.id, winner.cn(), paid),
        )?;
    }
    db::put(c, &key, &winner)?;
    db::audit(
        c,
        "settled",
        json!({"market":m.id,"winner":winner,"reported":now()}),
    )
}
