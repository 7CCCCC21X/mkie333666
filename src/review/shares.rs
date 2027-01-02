//! 份额核对: what the accounts bought in a day, set against what we bought after them, and
//! where the rest of their shares went. All of it is worked out from the ledger: the day's
//! decisions, the chain fills stored behind them and our orders. Nothing new is stored, so
//! the days before this version are covered too.
//!
//! A decision says whether a buy was followed and why not, and has no amounts. The amounts
//! are in the fill itself, which the bot keeps as it arrived. Counting buys alone hides
//! where the volume is: a thousand small fills of a resting order and one large buy that
//! was a cent too dear are the same line in a list of reasons.
use super::*;
use crate::protocol::{Fill, Log, Market};
use crate::risk::{EffectiveRatioInfo, Risk, WalletRule};

/// How many accounts each part of the page lists.
const SHOWN_FOLLOWED: usize = 12;
const SHOWN_WATCHED: usize = 5;
/// How many ways their shares went are listed for one account, and for all of them.
const SHOWN_WAYS: usize = 4;
const SHOWN_WAYS_ALL: usize = 8;
/// What the review page lists of it.
const SHOWN_IN_REVIEW: usize = 6;

/// A buy of theirs that an order of ours followed, by what became of the order.
const FOLLOWED: &str = "已跟单成交";
const WAITING: &str = "已下单，还没有结果";
const UNFILLED: &str = "下了单没成交";
/// A buy that the bot decided to follow and that no order is kept for.
const NO_ORDER: &str = "决定跟单但没有订单记录";

/// The reason of a buy that went by because of the book: the price, the depth within
/// the price, or the smallest order.
const BOOK: &str = "深度、限价或起订量";
/// What the book was like for such a buy when it was decided, in the order listed: how
/// far the best ask stood above our limit, or what else was wrong. The limit is their
/// average price with the chase on top, so the distance says how much more chase it
/// would have taken to reach the first ask.
const GAPS: [&str; 8] = [
    "高 0.01 以内",
    "高 0.01 到 0.03",
    "高 0.03 到 0.05",
    "高 0.05 以上",
    "高过最高买价",
    "没超限价，但限价内数量不够或不到起订额",
    "盘口没有卖单",
    "没有留下当时的盘口",
];
/// The distances that end the first three of `GAPS`, in hundredths, and where the lines
/// stand that are not a distance.
const STEPS: [u128; 3] = [1, 3, 5];
const PAST_MOST: usize = 4;
const TOO_FEW: usize = 5;
const NO_ASKS: usize = 6;
const NOT_KEPT: usize = 7;

/// One account's day.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(super) struct Shares {
    pub wallet: String,
    /// Whether its buys are followed now, or only watched.
    pub follow: bool,
    /// Its buys seen as they happened. A burst of fills of one order is one buy.
    pub buys: usize,
    /// The shares they bought and what they paid.
    pub qty: Amount,
    pub cash: Amount,
    /// The shares it sold.
    pub sold: Amount,
    /// Our buy orders after its buys that got shares, those shares and their cost.
    pub orders: usize,
    pub our_qty: Amount,
    pub our_cash: Amount,
    /// Our buy orders after its buys that have no result yet. They may still buy.
    pub waiting: usize,
    /// Where its shares went, the most first: what the bot did about a buy, how many of
    /// the account's shares that was, and in how many buys.
    pub went: Vec<(String, Amount, usize)>,
    /// Buys whose stored fill cannot be read back. They are in no sum.
    pub unread: usize,
    /// Buys first seen after a reconnect, too late to follow. They are in no sum either.
    pub late: usize,
    /// Its buys that went by because of the book, by `GAPS`: their shares, and how many.
    pub gaps: [(Amount, usize); GAPS.len()],
}
impl Shares {
    /// Whether the account belongs with those we buy after: it is followed now, or an
    /// order of ours followed it that day.
    fn ours(&self) -> bool {
        self.follow || self.orders + self.waiting > 0
    }
}

/// What an order of ours got, by the fill it followed.
#[derive(Default)]
struct Ours {
    qty: Amount,
    open: bool,
}

/// The fills behind one decision: one fill, or every fill of a burst.
fn fills_of(
    c: &Connection,
    id: &str,
    market: Option<&Market>,
    wallet: &str,
) -> Result<Option<Vec<Fill>>> {
    let parts =
        db::get::<Vec<String>>(c, &format!("components:{id}"))?.unwrap_or_else(|| vec![id.into()]);
    if crate::poly::is(wallet) {
        let mut read = c.prepare_cached("SELECT payload FROM raw WHERE source='poly' AND id=?")?;
        let mut out = Vec::with_capacity(parts.len());
        for part in parts {
            let mut rows = read.query([&part])?;
            let Some(row) = rows.next()? else {
                return Ok(None);
            };
            match serde_json::from_str::<Fill>(row.get_ref(0)?.as_str()?) {
                Ok(f) if f.wallet == wallet => out.push(f),
                _ => return Ok(None),
            }
        }
        return Ok(Some(out));
    }
    let Some(m) = market else {
        return Ok(None);
    };
    let mut read = c.prepare_cached("SELECT payload FROM raw WHERE source='chain' AND id=?")?;
    let mut out = Vec::with_capacity(parts.len());
    for part in parts {
        let mut rows = read.query([&part])?;
        let Some(row) = rows.next()? else {
            return Ok(None);
        };
        let Ok(log) = serde_json::from_str::<Log>(row.get_ref(0)?.as_str()?) else {
            return Ok(None);
        };
        let fill = log
            .decode_all(m)
            .ok()
            .and_then(|all| all.into_iter().find(|f| f.id == part));
        match fill {
            Some(f) if f.wallet == wallet => out.push(f),
            _ => return Ok(None),
        }
    }
    Ok(Some(out))
}

/// Which of `GAPS` the buy behind decision `id` belongs to. The bot keeps what it saw of
/// the book with such a decision, for a week. A record that reads as something else,
/// as one of another version may, is as good as none.
fn gap_of(c: &Connection, id: &str) -> Result<usize> {
    let kept = db::get::<serde_json::Value>(c, &format!("diag:{id}"))?
        .and_then(|v| serde_json::from_value::<crate::engine::DecisionDiag>(v).ok());
    let Some(d) = kept else {
        return Ok(NOT_KEPT);
    };
    Ok(match (d.best_ask, d.strict_limit) {
        (None, Some(_)) if d.cause_code == "EMPTY_BOOK" => NO_ASKS,
        (Some(ask), Some(limit)) if ask <= limit => TOO_FEW,
        // No chase reaches past the highest price a buy may have. The bot names that price
        // as the cause only where it stopped the buy before the chase did.
        (Some(ask), Some(_))
            if d.cause_code == "BEST_ASK_OVER_MAX_PRICE"
                || d.max_price.is_some_and(|m| ask > m) =>
        {
            PAST_MOST
        }
        (Some(ask), Some(limit)) => {
            let above = ask.0 - limit.0;
            STEPS
                .iter()
                .position(|step| above <= step * ONE.0 / 100)
                .unwrap_or(STEPS.len())
        }
        // An order of ours that would be too small is turned down with the asks within
        // the limit, and the prices are not written down for it.
        _ if matches!(d.cause_code.as_str(), "BELOW_MIN_VALUE" | "BELOW_MIN_QTY") => TOO_FEW,
        _ => NOT_KEPT,
    })
}

/// Every account with a buy or a sale between `from` and `to`: the followed ones first,
/// each by the shares bought.
pub(super) fn shares(
    c: &Connection,
    cfg: &Config,
    followed: &std::collections::BTreeSet<String>,
    from: i64,
    to: i64,
) -> Result<Vec<Shares>> {
    let mut by_wallet: BTreeMap<String, Shares> = BTreeMap::new();
    let mut went: HashMap<String, BTreeMap<String, (Amount, usize)>> = HashMap::new();
    // Our orders, by the fill each followed. The few orders are read first and the
    // decision of each is looked up, not the other way round.
    let mut ours: HashMap<String, Ours> = HashMap::new();
    // Those made before the block of the buy they followed, by the trader's order.
    let mut foreseen: HashMap<[String; 4], String> = HashMap::new();
    {
        let mut q = c.prepare_cached(
            "SELECT i.source,i.status,i.data FROM intents i CROSS JOIN decisions d
             ON d.id=i.source WHERE d.observed_ms>=?1 AND d.observed_ms<?2",
        )?;
        let mut rows = q.query([from, to])?;
        while let Some(r) = rows.next()? {
            let i: Intent = serde_json::from_str(r.get_ref(2)?.as_str()?)?;
            if i.side != Side::Buy {
                continue;
            }
            let status = r.get_ref(1)?.as_str()?;
            if i.source.starts_with(crate::engine::AHEAD_ID)
                && let Some(order) = &i.source_order_hash
            {
                let order = part_of(&i.leader, &i.market, i.dir, order);
                foreseen.insert(order, i.source.clone());
            }
            let o = ours.entry(r.get(0)?).or_default();
            let open = matches!(status, "PENDING" | "UNKNOWN");
            o.open |= open;
            if open {
                by_wallet.entry(i.leader.clone()).or_default().waiting += 1;
            }
            let f = &i.filled;
            if f.qty == ZERO {
                continue;
            }
            o.qty = o.qty.plus(f.qty)?;
            let x = by_wallet.entry(i.leader.clone()).or_default();
            x.orders += 1;
            x.our_qty = x.our_qty.plus(f.qty)?;
            x.our_cash = x.our_cash.plus(f.cash)?;
            // A fee in USDT comes on top of the price; one in shares is in the shares.
            if i.fee_in_cash {
                x.our_cash = x.our_cash.plus(f.fee_asset)?;
            }
        }
    }
    let mut markets: HashMap<String, Option<Market>> = HashMap::new();
    let mut q = c.prepare_cached(
        "SELECT id,market,wallet,side,history,reason FROM decisions
         WHERE observed_ms>=?1 AND observed_ms<?2",
    )?;
    let mut rows = q.query([from, to])?;
    while let Some(r) = rows.next()? {
        let (id, market, wallet): (String, String, String) = (r.get(0)?, r.get(1)?, r.get(2)?);
        let buy = r.get_ref(3)?.as_str()? == "BUY";
        let (history, reason): (bool, String) = (r.get(4)?, r.get(5)?);
        // An order that the bot made up for shares it was short of follows no fill of
        // theirs: the buys it makes up for are counted where they were seen.
        if !crate::poly::is_fill(&id) {
            continue;
        }
        let x = by_wallet.entry(wallet.clone()).or_default();
        if history {
            x.late += usize::from(buy);
            continue;
        }
        if !markets.contains_key(&market) {
            let m = db::get::<Market>(c, &format!("market_meta:{market}")).unwrap_or(None);
            markets.insert(market.clone(), m);
        }
        let Some(fills) = fills_of(c, &id, markets[&market].as_ref(), &wallet)? else {
            x.unread += usize::from(buy);
            continue;
        };
        let mut qty = ZERO;
        for f in &fills {
            qty = qty.plus(f.qty)?;
            if buy {
                x.cash = x.cash.plus(f.cash)?;
                if f.fee_in_cash {
                    x.cash = x.cash.plus(f.fee)?;
                }
            }
        }
        if !buy {
            x.sold = x.sold.plus(qty)?;
            continue;
        }
        x.buys += 1;
        x.qty = x.qty.plus(qty)?;
        // An order says more than the reason does: a buy that waited for the price to
        // come back is followed by the order made then.
        // A buy that was bought with before its block is followed by the order made then. One
        // decision is on all the settlements of a large order that came together, and ours
        // was made for the one that a node pushed first, or for an earlier part still.
        let early = || {
            let by_tx = |f: &Fill| {
                let head = crate::engine::AHEAD_ID;
                ours.get(&format!("{head}{}:{wallet}:{}", f.tx, f.dir))
            };
            let by_order =
                |f: &Fill| ours.get(foreseen.get(&part_of(&wallet, &market, f.dir, &f.hash))?);
            let told = reason == crate::engine::AHEAD_BOUGHT;
            let fills = fills.iter().filter(|_| told);
            let found = fills.clone().find_map(by_tx);
            found.or_else(|| fills.clone().find_map(by_order))
        };
        let way = match ours.get(&id).or_else(early) {
            Some(o) if o.qty > ZERO => FOLLOWED.to_owned(),
            Some(o) if o.open => WAITING.to_owned(),
            Some(_) => UNFILLED.to_owned(),
            None if reason == "BUY" => NO_ORDER.to_owned(),
            None => {
                if reason == BOOK {
                    let gap = &mut x.gaps[gap_of(c, &id)?];
                    *gap = (gap.0.plus(qty)?, gap.1 + 1);
                }
                short_skip_reason(&reason, cfg)
            }
        };
        let e = went.entry(wallet).or_default().entry(way).or_default();
        *e = (e.0.plus(qty)?, e.1 + 1);
    }
    let mut out = Vec::with_capacity(by_wallet.len());
    for (wallet, mut x) in by_wallet {
        if x.buys + x.orders + x.unread + x.late == 0 && x.sold == ZERO {
            continue;
        }
        x.follow = followed.contains(&wallet);
        x.went = ranked(went.remove(&wallet).unwrap_or_default());
        x.wallet = wallet;
        out.push(x);
    }
    out.sort_by(|a, b| (b.ours(), b.qty, &a.wallet).cmp(&(a.ours(), a.qty, &b.wallet)));
    Ok(out)
}

/// What an order of a trader's goes by, however many settlements it takes.
fn part_of(wallet: &str, market: &str, dir: Direction, order: &str) -> [String; 4] {
    [wallet, market, &dir.to_string(), order].map(str::to_owned)
}

/// The most shares first, and the same order every time for equal ones.
fn ranked(ways: BTreeMap<String, (Amount, usize)>) -> Vec<(String, Amount, usize)> {
    let mut list: Vec<_> = ways.into_iter().map(|(w, (q, n))| (w, q, n)).collect();
    list.sort_by(|a, b| (b.1, &a.0).cmp(&(a.1, &b.0)));
    list
}

/// `part` of `whole` as a percentage, the way a person reads it.
fn pct(part: Amount, whole: Amount) -> String {
    if whole == ZERO {
        return "—".into();
    }
    let hundredths = (part.0.saturating_mul(10_000) + whole.0 / 2) / whole.0;
    match hundredths {
        0 if part > ZERO => "不到 0.01%".into(),
        n if n % 100 == 0 => format!("{}%", n / 100),
        n => format!("{}.{:02}%", n / 100, n % 100),
    }
}

/// The ways `list` went, the first `most` by name and the rest as one.
fn ways(list: &[(String, Amount, usize)], most: usize, whole: Amount, share: bool) -> String {
    let mut parts: Vec<String> = list
        .iter()
        .take(most)
        .map(|(way, qty, n)| {
            if share {
                format!("{way} {} 份（{}，{n} 笔）", short(*qty), pct(*qty, whole))
            } else {
                format!("{way} {} 份", short(*qty))
            }
        })
        .collect();
    if list.len() > most {
        let rest = list[most..]
            .iter()
            .fold(ZERO, |sum, x| sum.plus(x.1).unwrap_or(sum));
        parts.push(format!("其他 {} 份", short(rest)));
    }
    parts.join(if share { "\n" } else { "、" })
}

/// Our side of one account's line. An order without a result may still have bought, so
/// the line does not say that nothing was bought while one is open.
fn ours_line(x: &Shares) -> String {
    let waits = format!("{} 笔订单已发出、还没有结果", x.waiting);
    if x.our_qty == ZERO {
        return match x.waiting {
            0 => "我们没有买上".into(),
            _ => format!("我们还没有买上：{waits}"),
        };
    }
    let mut line = format!(
        "我们买上 {} 份（{} U，{} 笔）",
        short(x.our_qty),
        short(x.our_cash),
        x.orders
    );
    if x.qty > ZERO {
        write!(line, "，是对方买入的 {}", pct(x.our_qty, x.qty)).ok();
    }
    if x.waiting > 0 {
        write!(line, "，另有 {waits}").ok();
    }
    line
}

/// Their side of it.
fn theirs_line(x: &Shares) -> String {
    if x.buys == 0 {
        return "这一天没有实时看到对方买入".into();
    }
    let mut line = format!(
        "对方买 {} 份（{} U，{} 笔）",
        short(x.qty),
        short(x.cash),
        x.buys
    );
    if x.sold > ZERO {
        write!(line, "，卖 {} 份", short(x.sold)).ok();
    }
    line
}

/// A day's `Shares`, parted and added up.
struct Day {
    /// The accounts we buy after, and those that are only watched.
    mine: Vec<Shares>,
    watched: Vec<Shares>,
    /// All of `mine` as one account.
    all: Shares,
    /// What the ratios come to for all of them, while every one of them has a ratio.
    all_at: Option<Amount>,
    /// `late` and `unread` of every account.
    late: usize,
    unread: usize,
}
impl Day {
    fn new(rows: Vec<Shares>, risk: &Risk, rules: &BTreeMap<String, WalletRule>) -> Result<Self> {
        let late = rows.iter().map(|x| x.late).sum();
        let unread = rows.iter().map(|x| x.unread).sum();
        let (mine, watched): (Vec<Shares>, Vec<Shares>) = rows
            .into_iter()
            .filter(|x| x.buys + x.orders > 0)
            .partition(|x| x.ours());
        let mut all = Shares::default();
        let mut went: BTreeMap<String, (Amount, usize)> = BTreeMap::new();
        let mut all_at = Some(ZERO);
        for x in &mine {
            let set = risk.effective_ratio_info(rules.get(&x.wallet));
            all_at = match (all_at, at_ratio(x, &set)?) {
                (Some(sum), Some(at)) => Some(sum.plus(at)?),
                _ => None,
            };
            all.buys += x.buys;
            all.qty = all.qty.plus(x.qty)?;
            all.cash = all.cash.plus(x.cash)?;
            all.sold = all.sold.plus(x.sold)?;
            all.orders += x.orders;
            all.waiting += x.waiting;
            all.our_qty = all.our_qty.plus(x.our_qty)?;
            all.our_cash = all.our_cash.plus(x.our_cash)?;
            for (way, qty, n) in &x.went {
                let e = went.entry(way.clone()).or_default();
                *e = (e.0.plus(*qty)?, e.1 + n);
            }
            for (sum, gap) in all.gaps.iter_mut().zip(&x.gaps) {
                *sum = (sum.0.plus(gap.0)?, sum.1 + gap.1);
            }
        }
        all.went = ranked(went);
        Ok(Self {
            mine,
            watched,
            all,
            all_at,
            late,
            unread,
        })
    }
}

/// What the ratio set for an account makes of the shares it bought. Nothing for a fixed
/// amount, or for a ratio of our own balance: neither goes by the size of their buys.
fn at_ratio(x: &Shares, set: &EffectiveRatioInfo) -> Result<Option<Amount>> {
    match set.effective_ratio {
        Some(ratio) if set.sizing_mode != crate::risk::SizingMode::Balance => {
            Ok(Some(x.qty.cost(ratio)?))
        }
        _ => Ok(None),
    }
}

/// The size set for an account, and what a ratio is a ratio of where that is not what the
/// settings for all of them say.
fn set_for(set: &EffectiveRatioInfo, risk: &Risk) -> String {
    let mut s = set.display_cn();
    if set.sizing_mode != risk.sizing_mode {
        write!(s, "，{}", set.sizing_mode.cn()).ok();
    }
    s
}

/// About how many shares, without calling a few thousandths none.
fn about(qty: Amount) -> String {
    match short(qty).as_str() {
        "0" if qty > ZERO => "不到 0.01 份".into(),
        shown => format!("约 {shown} 份"),
    }
}

/// The buys that went by because of the book, all of them: their shares, and how many.
/// None without such a buy, or when the book of not one of them is kept any more.
fn gaps_whole(all: &Shares) -> Result<Option<(Amount, usize)>> {
    let mut whole = (ZERO, 0);
    for gap in &all.gaps {
        whole = (whole.0.plus(gap.0)?, whole.1 + gap.1);
    }
    Ok(Some(whole).filter(|w| w.1 > all.gaps[NOT_KEPT].1))
}

/// How far off the book was for the buys that went by because of it.
fn gaps(all: &Shares, cfg: &Config, risk: &Risk) -> Result<String> {
    let Some(whole) = gaps_whole(all)? else {
        return Ok(String::new());
    };
    let mut s = format!(
        "\n\n【“{}”差多少】\n{} 笔（{} 份），当时最便宜的卖单（卖一）和我们的限价比：",
        short_skip_reason(BOOK, cfg),
        whole.1,
        short(whole.0)
    );
    for (name, (qty, n)) in GAPS.iter().zip(&all.gaps) {
        if *n > 0 {
            write!(
                s,
                "\n{name}：{} 份（{}，{n} 笔）",
                short(*qty),
                pct(*qty, whole.0)
            )?;
        }
    }
    // Half a cent is a chase as well.
    let mut chase = format!("现在最多加 {}", crate::units::price(cfg.chase));
    if risk.max_chase_pct > ZERO {
        write!(
            chase,
            "，且不超过均价的 {}",
            crate::risk::format_pct(risk.max_chase_pct)
        )?;
    }
    write!(
        s,
        "\n限价是对方均价加追价（{chase}）。差得不多的，短等（/wait）有机会等到；差得多的，是价格已经被买上去了。卖一够得着，也不等于整笔都能买到。"
    )?;
    Ok(s)
}

/// The lines of the review page: who bought how much, and how much of it we got.
pub(super) fn review_lines(rows: &[Shares], names: &Names) -> Vec<String> {
    let mine: Vec<&Shares> = rows
        .iter()
        .filter(|x| x.ours() && x.buys + x.orders > 0)
        .collect();
    let mut out: Vec<String> = mine
        .iter()
        .take(SHOWN_IN_REVIEW)
        .map(|x| {
            let ours = if x.our_qty == ZERO && x.waiting > 0 {
                format!("我们 0 份（{} 笔订单还没有结果）", x.waiting)
            } else if x.our_qty == ZERO {
                "我们 0 份".to_owned()
            } else if x.qty == ZERO {
                format!("我们 {} 份", short(x.our_qty))
            } else {
                format!("我们 {} 份（{}）", short(x.our_qty), pct(x.our_qty, x.qty))
            };
            format!("{}：对方 {} 份 → {ours}", names.of(&x.wallet), short(x.qty))
        })
        .collect();
    if mine.len() > SHOWN_IN_REVIEW {
        out.push(format!(
            "… 还有 {} 个跟单对象",
            mine.len() - SHOWN_IN_REVIEW
        ));
    }
    out
}

/// What the orders are sized by, in the words of the settings.
pub(super) fn sizing(cfg: &Config, risk: &Risk) -> String {
    let size = if cfg.ratio == ZERO {
        format!("每单固定 {} U", short(cfg.fixed.min(cfg.max_order)))
    } else {
        format!(
            "{} {}，每单最多 {} U",
            risk.sizing_mode.cn(),
            crate::risk::format_pct(cfg.ratio),
            short(cfg.max_order)
        )
    };
    format!("{size}，单个市场最多 {} U", short(cfg.max_market))
}

/// When `day` begins, and ends or has come to at `t`.
fn span(day: i64, t: i64) -> (i64, i64) {
    let from = day_start(day);
    (from, day_start(day + 1).min(t.saturating_add(1)).max(from))
}

/// 份额核对 of a day for the console: the page below as numbers, with every account.
pub fn shares_view(
    c: &Connection,
    cfg: &Config,
    w: &Watchlist,
    day: Option<i64>,
    t: i64,
) -> Result<Value> {
    let today = beijing_day(t);
    let day = day.unwrap_or(today);
    let risk = Risk::load(c, cfg)?;
    let rules = crate::risk::wallet_rules(c)?;
    let cfg = &Risk::config(c, cfg)?;
    let (from, to) = span(day, t);
    let names = Names::new(&Graph::load(c, w)?);
    let followed = crate::follow::copied(c, cfg, w)?;
    let d = Day::new(shares(c, cfg, &followed, from, to)?, &risk, &rules)?;
    let part = |of: Amount, whole: Amount| (whole > ZERO).then(|| pct(of, whole));
    let json = |x: &Shares, at: Option<Amount>| {
        json!({
            "buys": x.buys, "qty": x.qty, "cash": x.cash, "sold": x.sold,
            "orders": x.orders, "our_qty": x.our_qty, "our_cash": x.our_cash,
            "waiting": x.waiting, "part": part(x.our_qty, x.qty),
            "at_ratio": at.filter(|_| x.qty > ZERO),
            "went": x.went.iter().map(|(way, qty, n)| {
                json!({"way": way, "qty": qty, "buys": n, "part": part(*qty, x.qty)})
            }).collect::<Vec<_>>(),
        })
    };
    let one = |x: &Shares| -> Result<Value> {
        let set = risk.effective_ratio_info(rules.get(&x.wallet));
        let mut v = json(x, at_ratio(x, &set)?);
        v["leader"] = json!(x.wallet);
        v["name"] = json!(names.of(&x.wallet));
        v["set"] = json!(set_for(&set, &risk));
        Ok(v)
    };
    let gaps = match gaps_whole(&d.all)? {
        Some(whole) => GAPS
            .iter()
            .zip(&d.all.gaps)
            .filter(|(_, gap)| gap.1 > 0)
            .map(|(name, (qty, n))| {
                json!({"gap": name, "qty": qty, "buys": n, "part": part(*qty, whole.0)})
            })
            .collect(),
        None => vec![],
    };
    Ok(json!({
        "day": date(day), "today": date(today),
        "followed": d.mine.iter().map(one).collect::<Result<Vec<_>>>()?,
        "watched": d.watched.iter().map(one).collect::<Result<Vec<_>>>()?,
        "all": json(&d.all, d.all_at),
        "gaps": gaps, "late": d.late, "unread": d.unread,
        "sizing": sizing(cfg, &risk),
    }))
}

/// 份额核对 for the day that `arg` names: today without one.
pub fn shares_page(
    c: &Connection,
    cfg: &Config,
    w: &Watchlist,
    arg: &str,
    t: i64,
) -> Result<String> {
    let today = beijing_day(t);
    let Some(day) = parse_day_arg(arg, today) else {
        return Ok("用法：/shares、/shares 昨天 或 /shares 2026-12-18".into());
    };
    let risk = Risk::load(c, cfg)?;
    let rules = crate::risk::wallet_rules(c)?;
    let cfg = &Risk::config(c, cfg)?;
    let (from, to) = span(day, t);
    let names = Names::new(&Graph::load(c, w)?);
    let followed = crate::follow::copied(c, cfg, w)?;
    let Day {
        mine,
        watched,
        all,
        all_at,
        late,
        unread,
    } = Day::new(shares(c, cfg, &followed, from, to)?, &risk, &rules)?;
    let mut s = if day == today {
        format!(
            "份额核对 · 今天 {}",
            date(today).get(5..).unwrap_or_default()
        )
    } else {
        format!("份额核对 · {}", date(day))
    };
    s.push_str("\n对方买入的份额，和我们跟着买上的份额。只算当时实时看到的成交。");
    if mine.is_empty() && watched.is_empty() {
        s.push_str("\n\n这一天没有看到名单里的账号买入。");
    }
    if !mine.is_empty() {
        s.push_str("\n\n【跟单中】");
        for x in mine.iter().take(SHOWN_FOLLOWED) {
            // The ratio set for this account, which may be its own.
            let set = risk.effective_ratio_info(rules.get(&x.wallet));
            let mut ours = ours_line(x);
            write!(ours, "；设置 {}", set_for(&set, &risk))?;
            if let Some(at) = at_ratio(x, &set)?.filter(|_| x.qty > ZERO) {
                write!(ours, "，照这个比例{}", about(at))?;
            }
            write!(s, "\n{}：{}\n→ {ours}", names.of(&x.wallet), theirs_line(x))?;
            if !x.went.is_empty() {
                write!(
                    s,
                    "\n对方的份额去向：{}",
                    ways(&x.went, SHOWN_WAYS, x.qty, false)
                )?;
            }
            s.push('\n');
        }
        if mine.len() > SHOWN_FOLLOWED {
            writeln!(s, "\n… 还有 {} 个跟单对象", mine.len() - SHOWN_FOLLOWED)?;
        }
        write!(
            s,
            "\n【合计】{} 个跟单对象：{}\n→ {}",
            mine.len(),
            theirs_line(&all),
            ours_line(&all)
        )?;
        if let Some(at) = all_at.filter(|_| all.qty > ZERO) {
            write!(s, "；照各自的比例{}", about(at))?;
        }
        if all.buys > 0 {
            write!(
                s,
                "\n\n【对方的份额去了哪】\n{}",
                ways(&all.went, SHOWN_WAYS_ALL, all.qty, true)
            )?;
        }
        s.push_str(&gaps(&all, cfg, &risk)?);
    }
    if !watched.is_empty() {
        s.push_str("\n\n【仅观察】没有加入跟单，所以不买");
        for x in watched.iter().take(SHOWN_WATCHED) {
            write!(s, "\n{}：{}", names.of(&x.wallet), theirs_line(x))?;
        }
        if watched.len() > SHOWN_WATCHED {
            write!(s, "\n… 还有 {} 个", watched.len() - SHOWN_WATCHED)?;
        }
    }
    let mut set = sizing(cfg, &risk);
    if risk.follow_maker_buys {
        set.push_str("；对方的挂单成交也跟");
        // A buy is only passed over as a resting one while that is off.
        let resting = short_skip_reason("被动买入", cfg);
        if (mine.iter().chain(&watched)).any(|x| x.went.iter().any(|way| way.0 == resting)) {
            write!(set, "（上面“{resting}”的是开启之前的）")?;
        }
    }
    let mut notes = vec![format!("当前设置：{set}。")];
    if late > 0 {
        notes.push(format!(
            "另有 {late} 笔买入是断线重连后才补看到的，来不及跟，没有算在上面。"
        ));
    }
    if unread > 0 {
        notes.push(format!(
            "另有 {unread} 笔买入的成交记录读不出来，没有算在上面。"
        ));
    }
    write!(
        s,
        "\n\n{}\n发 /missed 看每一笔没跟的原因，/shares 昨天 或 /shares YYYY-MM-DD 看别的日子。",
        notes.join("\n")
    )?;
    Ok(s)
}
