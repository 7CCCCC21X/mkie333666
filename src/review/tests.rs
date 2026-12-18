use super::*;
use crate::{
    orders::{Quote, Receipt},
    protocol::Direction::{D, U},
};
use rusqlite::params;

/// 2026-12-16 22:32:28 in Beijing.
const T: i64 = 1_797_431_548_000;
const LEADER: &str = "0x5b19aae91267d7536a66479b276f5fdac0d0b72a";
const OTHER: &str = "0x00000000000000000000000000000000000000aa";

fn a(text: &str) -> Amount {
    text.parse().unwrap()
}
fn ledger() -> Result<(Connection, Config, Watchlist)> {
    Ok((
        db::memory()?,
        Config::load("config.json")?,
        Watchlist::load("watchlist.json")?,
    ))
}
/// A 5-minute market that ended `ago` before T.
fn market(c: &Connection, id: &str, ago: i64) -> Result<()> {
    let end = T - ago;
    db::put(
        c,
        &format!("market_meta:{id}"),
        &json!({"id": id, "start": end - 300_000, "end": end}),
    )
}
/// An order of ours and the fill it followed, decided at `decided`.
#[allow(clippy::too_many_arguments)]
fn order(
    c: &Connection,
    market: &str,
    seq: u32,
    leader: &str,
    (side, dir): (Side, Direction),
    status: &str,
    (cash, qty, fee): (&str, &str, &str),
    decided: i64,
) -> Result<()> {
    let source = format!("fill:{market}:{seq}");
    let i = Intent {
        id: format!("cluster:{market}:{seq}"),
        hash: format!("hash:{market}:{seq}"),
        market: market.into(),
        source: source.clone(),
        leader: leader.into(),
        dir,
        side,
        seq,
        target_qty: ZERO,
        requested: a(cash),
        limit: ONE,
        vwap: a("0.5"),
        slippage: String::new(),
        expected: Quote::default(),
        shares: None,
        status: serde_json::from_value(json!(status))?,
        filled: Receipt {
            cash: a(cash),
            qty: a(qty),
            fee_asset: a(fee),
        },
    };
    c.execute(
        "INSERT INTO intents VALUES(?,?,?,?,?,?)",
        params![
            i.id,
            i.hash,
            i.market,
            status,
            i.source,
            serde_json::to_string(&i)?
        ],
    )?;
    let reason = if side == Side::Buy { "BUY" } else { "SELL" };
    c.execute(
        "INSERT INTO decisions VALUES(?,?,?,?,?,?,?,?,0,?,40,100000,NULL,?)",
        params![
            source,
            market,
            leader,
            "BUY",
            "U",
            decided - 300,
            decided - 100,
            decided,
            reason,
            i.hash
        ],
    )?;
    c.execute(
        "INSERT INTO timings VALUES(?,?,?,?)",
        params![source, decided - 300, decided - 60, decided - 60],
    )?;
    Ok(())
}
/// A followed account's fill that the bot did not follow.
fn skipped(c: &Connection, n: u32, reason: &str, observed: i64) -> Result<()> {
    c.execute(
        "INSERT INTO decisions VALUES(?,'5263346',?,'BUY','U',?,?,?,0,?,40,NULL,NULL,NULL)",
        params![
            format!("skip:{n}"),
            LEADER,
            observed - 200,
            observed,
            observed,
            reason
        ],
    )?;
    Ok(())
}

#[test]
fn money_keeps_its_sign() {
    assert_eq!(money(0), "0");
    assert_eq!(money(wei(a("4.6"))), "+4.6");
    assert_eq!(money(-wei(a("5"))), "-5");
    assert_eq!(money(-wei(a("0.004"))), "-0.00");
    assert_eq!(money(wei(a("12.345"))), "+12.34");
}

#[test]
fn a_day_is_read_as_beijing_time() {
    assert_eq!(parse_day("2026-12-16"), Some(beijing_day(T)));
    assert_eq!(date(beijing_day(T)), "2026-12-16");
    assert_eq!(
        day_start(beijing_day(T)),
        T - (22 * 3600 + 32 * 60 + 28) * 1000
    );
    for bad in [
        "",
        "2026-12-32",
        "2026-1-5",
        "+2026-12-16",
        "16/12/2026",
        "2026-12-16x",
        "x",
    ] {
        assert_eq!(parse_day(bad), None, "{bad}");
    }
}

#[test]
fn delay_counts_from_the_block_to_the_order() -> Result<()> {
    let (c, ..) = ledger()?;
    market(&c, "1", 60_000)?;
    order(
        &c,
        "1",
        1,
        LEADER,
        (Side::Buy, U),
        "FILLED",
        ("5", "10", "0"),
        T - 400_000,
    )?;
    // Paper: the block 300 ms before the decision, 40 us deciding and 100 ms reserving.
    assert_eq!(rounds(&c, None)?[0].delay_ms, Some(400));
    // Live: from the block to the venue's answer, 100 ms after the request left.
    db::put(&c, "live", &true)?;
    assert_eq!(rounds(&c, None)?[0].delay_ms, None);
    db::put(&c, "transmit:hash:1:1", &(T - 400_000 + 50))?;
    assert_eq!(rounds(&c, None)?[0].delay_ms, Some(450));
    Ok(())
}

#[test]
fn rounds_count_on_the_day_their_market_closed() -> Result<()> {
    let (c, cfg, w) = ledger()?;
    // Entered before midnight, closed after it: yesterday's entry is today's round.
    let midnight = day_start(beijing_day(T));
    db::put(
        &c,
        "market_meta:2",
        &json!({"id": "2", "start": midnight - 120_000, "end": midnight + 180_000}),
    )?;
    order(
        &c,
        "2",
        1,
        LEADER,
        (Side::Buy, U),
        "FILLED",
        ("5", "10", "0"),
        midnight - 60_000,
    )?;
    db::put(&c, "winner:2", &U)?;
    // A market whose parameters were never saved counts on the day of its entry.
    order(
        &c,
        "3",
        1,
        LEADER,
        (Side::Buy, D),
        "FILLED",
        ("5", "10", "0"),
        midnight - 7_200_000,
    )?;
    db::put(&c, "winner:3", &U)?;
    let all = rounds(&c, None)?;
    assert_eq!(
        all.iter().map(Round::day).collect::<Vec<_>>(),
        [Some(beijing_day(T)), Some(beijing_day(T) - 1)]
    );
    assert_eq!(all[1].window(), "22:00");
    assert_eq!(today(&c, T)?, "今天 1 期，赢 1 输 0，胜率 100%，盈亏 +5 U");
    let v = view(&c, &cfg, &w, None, T)?;
    assert_eq!(v["days"], json!(["2026-12-16", "2026-12-15"]));
    let v = view(&c, &cfg, &w, Some(beijing_day(T) - 1), T)?;
    assert_eq!(v["day"], "2026-12-15");
    assert_eq!(v["summary"]["pnl"], "-5");
    assert_eq!(v["rounds"][0]["state"], "输");
    Ok(())
}

#[test]
fn an_order_still_waiting_keeps_the_round_open() -> Result<()> {
    let (c, cfg, w) = ledger()?;
    market(&c, "4", -100_000)?;
    order(
        &c,
        "4",
        1,
        LEADER,
        (Side::Buy, U),
        "PENDING",
        ("5", "0", "0"),
        T - 10_000,
    )?;
    let x = &rounds(&c, None)?[0];
    assert!(x.open && x.payout.is_none() && x.price.is_none());
    assert_eq!(x.state(), "订单待核对");
    assert_eq!(today(&c, T)?, "今天 1 期，1 期还没有结果");
    // Nor does a winner close it while the order is open.
    db::put(&c, "winner:4", &U)?;
    assert_eq!(rounds(&c, None)?[0].pnl(), None);
    let v = view(&c, &cfg, &w, None, T)?;
    assert_eq!(
        (
            v["summary"]["waiting"].as_u64(),
            v["rounds"][0]["pnl"].clone()
        ),
        (Some(1), Value::Null)
    );
    // A failed entry with nothing filled is no round at all.
    let (c, ..) = ledger()?;
    order(
        &c,
        "5",
        1,
        LEADER,
        (Side::Buy, U),
        "FAILED",
        ("5", "0", "0"),
        T - 10_000,
    )?;
    assert!(rounds(&c, None)?.is_empty());
    Ok(())
}

#[test]
fn a_rest_under_the_smallest_order_is_written_off() -> Result<()> {
    let (c, ..) = ledger()?;
    market(&c, "6", -100_000)?;
    // Ten shares bought for 5 U with 0.1 share of fee; all but 0.005 sold for 4.9 U less 0.1 U.
    order(
        &c,
        "6",
        1,
        LEADER,
        (Side::Buy, U),
        "FILLED",
        ("5", "10", "0.1"),
        T - 20_000,
    )?;
    order(
        &c,
        "6",
        2,
        LEADER,
        (Side::Sell, U),
        "PARTIAL_CANCELLED",
        ("4.9", "9.895", "0.1"),
        T - 10_000,
    )?;
    let x = &rounds(&c, None)?[0];
    assert_eq!(
        (x.buys, x.sells, x.payout, x.winner),
        (1, 1, Some(ZERO), None)
    );
    assert_eq!(x.pnl(), Some(wei(a("4.8")) - wei(a("5"))));
    assert_eq!(x.state(), "已全部卖出");
    assert_eq!(x.price, Some(a("0.5")));
    // A gap under a tenth of a cent is not shown, a larger one is.
    let mut y = x.clone();
    y.leader_price = a("0.4996");
    assert!(text(&y, "甲").contains("对方均价 0.499，我们 0.5，出块"));
    y.leader_price = a("0.498");
    assert!(text(&y, "甲").contains("对方均价 0.498，我们 0.5，贵 0.002，出块"));
    y.leader_price = a("0.53");
    assert!(text(&y, "甲").contains("我们 0.5，便宜 0.03，出块"));
    // Selling the winner's shares and settling pays only what is left.
    let (c, ..) = ledger()?;
    market(&c, "7", 60_000)?;
    order(
        &c,
        "7",
        1,
        LEADER,
        (Side::Buy, U),
        "FILLED",
        ("5", "10", "0"),
        T - 400_000,
    )?;
    order(
        &c,
        "7",
        2,
        LEADER,
        (Side::Sell, U),
        "FILLED",
        ("2", "4", "0"),
        T - 390_000,
    )?;
    db::put(&c, "winner:7", &U)?;
    let x = &rounds(&c, None)?[0];
    assert_eq!((x.payout, x.pnl()), (Some(a("6")), Some(wei(a("3")))));
    let shown = text(x, "甲");
    assert!(shown.starts_with("市场 7（22:26–22:31），胜方涨\n跟随 甲 买涨，对方均价 0.5，我们 0.5，出块到下单 400 毫秒\n"), "{shown}");
    assert!(
        shown.ends_with(
            "\n买入 10 份，花 5 U；卖出 4 份，得 2 U；结算可兑付 6 U\n本期盈亏 +3 U，赢"
        ),
        "{shown}"
    );
    Ok(())
}

#[test]
fn the_page_sums_the_day_by_account_and_lists_why_fills_were_not_followed() -> Result<()> {
    let (c, cfg, w) = ledger()?;
    // Two rounds won and one lost today, one yesterday.
    for (id, ago, who, dir, winner) in [
        ("11", 1_800_000, LEADER, U, U),
        ("12", 1_200_000, LEADER, D, U),
        ("13", 600_000, OTHER, U, U),
        ("10", 86_400_000, OTHER, U, D),
    ] {
        market(&c, id, ago)?;
        order(
            &c,
            id,
            1,
            who,
            (Side::Buy, dir),
            "FILLED",
            ("5", "10", "0"),
            T - ago - 200_000,
        )?;
        db::put(&c, &format!("winner:{id}"), &winner)?;
    }
    for n in 0..5 {
        skipped(&c, n, "未首次跨线", T - 1000 * i64::from(n))?;
    }
    skipped(&c, 9, "仅观察", T - 50_000)?;
    let s = page(&c, &cfg, &w, T)?;
    let name = Names::new(&Graph::load(&c, &w)?).of(LEADER);
    for line in [
        "复盘".to_owned(),
        "【今天 12-16】3 期，赢 2 输 1，胜率 67%，盈亏 +5 U，共花 15 U".to_owned(),
        "出块到下单，中位数 400 毫秒".to_owned(),
        "按跟单对象：".to_owned(),
        "0x00000000…：1 期，赢 1 输 0，胜率 100%，盈亏 +5 U".to_owned(),
        format!("{name}：2 期，赢 1 输 1，胜率 50%，盈亏 0 U"),
        "每一期，新的在上：".to_owned(),
        "本期盈亏 -5 U，输".to_owned(),
        "今天跟踪市场里的实时成交 9 笔，跟单 3 笔。没跟的原因：".to_owned(),
        "5 笔，3 秒内主动买入不到 500 U，或这一波已经处理过".to_owned(),
        "1 笔，这个钱包只观察，不在跟随名单".to_owned(),
        "【昨天】1 期，赢 0 输 1，胜率 0%，盈亏 -5 U".to_owned(),
        "【全部】4 期，赢 2 输 2，胜率 50%，盈亏 0 U".to_owned(),
    ] {
        assert!(s.lines().any(|l| l == line), "{line}\n{s}");
    }
    // The newest round comes first.
    assert!(
        s.find("市场 13（").unwrap() < s.find("市场 11（").unwrap(),
        "{s}"
    );
    // An empty ledger still answers.
    let (c, ..) = ledger()?;
    let s = page(&c, &cfg, &w, T)?;
    assert!(
        s.starts_with("复盘\n【今天 12-16】还没有下单的场次\n\n【昨天】没有下单的场次\n\n"),
        "{s}"
    );
    Ok(())
}

#[test]
fn the_console_view_lists_days_rounds_and_accounts() -> Result<()> {
    let (c, cfg, w) = ledger()?;
    for (id, ago, who) in [("21", 1_800_000, LEADER), ("22", 600_000, OTHER)] {
        market(&c, id, ago)?;
        order(
            &c,
            id,
            1,
            who,
            (Side::Buy, U),
            "FILLED",
            ("5", "10", "0"),
            T - ago - 200_000,
        )?;
        db::put(&c, &format!("winner:{id}"), &U)?;
    }
    skipped(&c, 1, "未首次跨线", T - 1000)?;
    let v = view(&c, &cfg, &w, None, T)?;
    assert_eq!(
        (v["day"].as_str(), v["today"].as_str()),
        (Some("2026-12-16"), Some("2026-12-16"))
    );
    assert_eq!(v["days"], json!(["2026-12-16"]));
    assert_eq!(v["summary"]["rounds"], 2);
    assert_eq!(v["summary"]["wins"], 2);
    assert_eq!(v["summary"]["win_rate"], 100);
    assert_eq!(v["summary"]["pnl"], "+10");
    assert_eq!(v["summary"]["cost"], "10");
    assert_eq!(v["delay_ms"], 400);
    let first = &v["rounds"][0];
    assert_eq!(first["market"], "22");
    assert_eq!(first["window"], "22:17–22:22");
    assert_eq!(first["pnl"], "+5");
    assert_eq!(first["price"], "0.5");
    assert_eq!(first["payout"], "10");
    assert_eq!(first["state"], "赢");
    assert_eq!(v["leaders"].as_array().map(Vec::len), Some(2));
    assert_eq!(v["overall"]["rounds"], 2);
    assert_eq!(
        (v["fills"].as_i64(), v["followed"].as_i64()),
        (Some(3), Some(2))
    );
    assert_eq!(v["reasons"][0]["count"], 1);
    // A day without rounds still lists the days that have some, and itself for the picker.
    let v = view(&c, &cfg, &w, Some(beijing_day(T) - 3), T)?;
    assert_eq!(v["day"], "2026-12-13");
    assert_eq!(v["rounds"], json!([]));
    assert_eq!(v["summary"]["win_rate"], Value::Null);
    assert_eq!(v["days"], json!(["2026-12-16", "2026-12-13"]));
    Ok(())
}

#[test]
fn the_settlement_review_names_the_account_from_its_context() -> Result<()> {
    let (c, ..) = ledger()?;
    market(&c, "31", 60_000)?;
    order(
        &c,
        "31",
        1,
        LEADER,
        (Side::Buy, U),
        "FILLED",
        ("5", "10", "0"),
        T - 400_000,
    )?;
    db::put(&c, "winner:31", &D)?;
    let body = settled(&c, "31")?.unwrap();
    assert!(body.contains("\n跟随 0x5b19aae9… 买涨"), "{body}");
    assert!(body.ends_with("\n本期盈亏 -5 U，输"), "{body}");
    db::put(
        &c,
        &format!("context:{LEADER}"),
        "鲸鱼甲 · 跟单 · 最近确认现金 10 U\n路径",
    )?;
    assert!(settled(&c, "31")?.unwrap().contains("\n跟随 鲸鱼甲 买涨"));
    assert_eq!(settled(&c, "32")?, None);
    Ok(())
}
