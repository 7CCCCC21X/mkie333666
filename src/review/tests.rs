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
pub(crate) fn order(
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
        fee_in_cash: side == Side::Sell,
        fee_hold: ZERO,
        sizing: None,
        target_cash: None,
        shrunk: false,
        waited_ms: None,
        pre_buy_shares: ZERO,
        is_add: false,
        requote_attempt: 0,
        part_by_design: false,
        written_off: None,
        terminal_reason: None,
        submit_book: None,
        exec_timing: None,
        source_order_hash: None,
        raw_venue_status: None,
        error_code: None,
        error_message: None,
        cancel_source: None,
        same_order_partial: false,
        net_desired_qty: None,
        net_planned_delta: None,
        net_catchup_shares: ZERO,
        net_catchup_lots: Vec::new(),
        chase_refs: Vec::new(),
        ioc: false,
        net_clears_small_accum: false,
        global_ratio: None,
        wallet_ratio: None,
        effective_ratio: None,
        ratio_source: None,
        risk_version_used: 0,
        net_target_before: None,
        net_target_after: None,
        net_our_before: None,
        net_limit_reason: None,
        net_round_id: None,
        signal_time_ms: 0,
        signal: None,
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

/// A bet on Polymarket comes another way than a fill of our chain, so one figure for both would
/// say how many there were of each rather than how fast it went.
#[test]
fn bets_on_polymarket_have_a_delay_of_their_own() -> Result<()> {
    let (c, cfg, w) = ledger()?;
    let theirs = "poly-0x00000000000000000000000000000000000000bb";
    let day = |days: i64| beijing_day(T) - days;
    let both = |days: i64| -> Result<(String, Value)> {
        Ok((
            page_for(&c, &cfg, &w, &bjt(day_start(day(days)))[..10], T)?,
            view(&c, &cfg, &w, Some(day(days)), T)?,
        ))
    };
    // One of the bets alone the day before, and one account of each kind today. The bets were
    // made 900 and 700 ms before they were decided on.
    for (id, ago, who, made) in [
        ("1", 86_400_000, theirs, Some(700)),
        ("2", 1_800_000, theirs, Some(900)),
        ("3", 900_000, LEADER, None),
    ] {
        market(&c, id, ago)?;
        let decided = T - ago - 200_000;
        let of = (Side::Buy, U);
        order(&c, id, 1, who, of, "FILLED", ("5", "10", "0"), decided)?;
        db::put(&c, &format!("winner:{id}"), &U)?;
        if let Some(ago) = made {
            c.execute(
                "UPDATE timings SET block_ms=? WHERE id=?",
                params![decided - ago, format!("fill:{id}:1")],
            )?;
        }
    }
    let (page, v) = both(0)?;
    assert!(
        page.contains("\n出块到下单，中位数：Predict 账号 400 毫秒，Poly 账号 1000 毫秒\n"),
        "{page}"
    );
    assert_eq!(
        (&v["delay_ms"], &v["poly_delay_ms"]),
        (&json!(400), &json!(1000))
    );
    let (page, v) = both(1)?;
    assert!(page.contains("\n出块到下单，中位数 800 毫秒\n"), "{page}");
    assert_eq!(
        (&v["delay_ms"], &v["poly_delay_ms"]),
        (&Value::Null, &json!(800))
    );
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
    assert!(text(&y, "甲").contains("对方均价 0.5，我们 0.5，出块"));
    y.leader_price = a("0.498");
    assert!(text(&y, "甲").contains("对方均价 0.498，我们 0.5，贵 0.002，出块"));
    y.leader_price = a("0.53");
    assert!(text(&y, "甲").contains("我们 0.5，便宜 0.03，出块"));
    // Market 5364604 repeating-decimal avg price rounds half-up cleanly (0.03 vs 0.02, diff 0.01).
    let mut z = x.clone();
    z.leader_price = a("0.029999999999999999");
    z.price = Some(a("0.02"));
    assert!(text(&z, "甲").contains("对方均价 0.03，我们 0.02，便宜 0.01，出块"));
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
        "复盘 · 今天 12-16".to_owned(),
        "【现在】开仓正常".to_owned(),
        "【今天】3 期，赢 2 输 1，胜率 67%，盈亏 +5 U，共花 15 U".to_owned(),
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
        s.starts_with(
            "复盘 · 今天 12-16\n【现在】开仓正常\n\n【今天】还没有下单的场次\n\n【昨天】没有下单的场次\n\n"
        ),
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
    let cfg = Config::load("config.json")?;
    let body = settled(&c, &cfg, "31")?.unwrap();
    assert!(body.contains("\n跟随 0x5b19aae9… 买涨"), "{body}");
    assert!(body.ends_with("\n本期盈亏 -5 U，输"), "{body}");
    db::put(
        &c,
        &format!("context:{LEADER}"),
        "鲸鱼甲 · 跟单 · 最近确认现金 10 U\n路径",
    )?;
    assert!(
        settled(&c, &cfg, "31")?
            .unwrap()
            .contains("\n跟随 鲸鱼甲 买涨")
    );
    // An account saved without a name goes by its address, not by its group.
    db::put(
        &c,
        &format!("context:{LEADER}"),
        "· 实盘跟单 · 最近确认现金 10 U",
    )?;
    let body = settled(&c, &cfg, "31")?.unwrap();
    assert!(body.contains("\n跟随 0x5b19aae9… 买涨"), "{body}");
    // The account's sells after our entry, followed or not, end the review.
    sold(&c, "31", 1, "SELL", T - 350_000)?;
    sold(&c, "31", 2, "冻结", T - 340_000)?;
    sold(&c, "31", 3, "冻结", T - 330_000)?;
    // A sell before our entry is no exit of ours.
    sold(&c, "31", 4, "冻结", T - 500_000)?;
    let body = settled(&c, &cfg, "31")?.unwrap();
    assert!(
        body.ends_with(
            "\n本期盈亏 -5 U，输\n对方之后卖出 3 笔：跟卖 1 笔；2 笔，没跟：紧急停止、链重组、市场冻结或这一场有未完成订单"
        ),
        "{body}"
    );
    assert_eq!(settled(&c, &cfg, "32")?, None);
    Ok(())
}

/// The quality figures had a shorter list of their own of what is no miss. Three sales of
/// the trader that one order of ours followed read as two sales missed of three.
#[test]
fn a_sale_that_went_with_the_next_one_is_no_missed_sale() -> Result<()> {
    let (c, cfg, w) = ledger()?;
    market(&c, "41", 60_000)?;
    let at = T - 100_000;
    sold(&c, "41", 1, "已并入后一笔跟卖", at)?;
    sold(&c, "41", 2, "已并入后一笔跟卖", at + 10)?;
    c.execute(
        "INSERT INTO decisions VALUES('sold:41:3','41',?,'SELL','U',?,?,?,0,'SELL',40,100000,NULL,'hash:41:3')",
        params![LEADER, at, at + 20, at + 20],
    )?;
    // A small sale kept until it is worth an order and one that the trader bought back are
    // no miss either.
    let kept = ["微额卖出累计", "等待合并", "目标已买回"];
    for (n, reason) in (4..).zip(kept) {
        sold(&c, "41", n, reason, at + 30)?;
    }
    let rates = |c: &Connection| -> Result<(Value, Value)> {
        let q = quality_report(c, &cfg, &w, T)?;
        let wallets = q["by_wallet"].as_array().unwrap();
        let of = wallets.iter().find(|x| x["wallet"] == LEADER).unwrap();
        Ok((
            q["summary"]["sell_miss_rate_pct"].clone(),
            of["sell_miss_rate_pct"].clone(),
        ))
    };
    assert_eq!(rates(&c)?, (json!(0.0), json!(0.0)));
    // 未跟排查 lists none of them, so the two say the same.
    let missed = |c: &Connection| missed_page(c, &cfg, &w, "卖", T);
    assert!(!missed(&c)?.contains("市场 41"), "{}", missed(&c)?);
    // A sale in the queue has no result yet. 未跟排查 shows that it waits; it is no miss
    // before it is given up.
    sold(&c, "41", 7, "等待退出排队", at + 35)?;
    assert_eq!(rates(&c)?, (json!(0.0), json!(0.0)));
    assert!(missed(&c)?.contains("已排队跟卖"), "{}", missed(&c)?);
    // One that could not be sold is a miss in both.
    sold(&c, "41", 8, "盘口不满足", at + 40)?;
    assert_eq!(rates(&c)?, (json!(50.0), json!(50.0)));
    assert!(missed(&c)?.contains("共 2 处"), "{}", missed(&c)?);
    Ok(())
}

/// The same for buys. One below the trigger, one kept until it is worth an order and one that
/// the position has no room for are no buys we missed, here as in 未跟排查.
#[test]
fn a_buy_that_the_rules_leave_out_is_no_missed_buy() -> Result<()> {
    let (c, cfg, w) = ledger()?;
    market(&c, "5263346", 60_000)?;
    let at = T - 100_000;
    c.execute(
        "INSERT INTO decisions VALUES('bought:1','5263346',?,'BUY','U',?,?,?,0,'BUY',40,100000,NULL,'hash:5263346:1')",
        params![LEADER, at, at, at],
    )?;
    let left_out = [
        "未首次跨线",
        "本波已触发过",
        "被动买入",
        "等待同向确认",
        "小额暂存待合并",
        "已达目标净持仓比例",
        "仅观察",
    ];
    for (n, reason) in (1..).zip(left_out) {
        skipped(&c, n, reason, at + 10 * i64::from(n))?;
    }
    let rates = |c: &Connection| -> Result<(Value, Value)> {
        let q = quality_report(c, &cfg, &w, T)?;
        let wallets = q["by_wallet"].as_array().unwrap();
        let of = wallets.iter().find(|x| x["wallet"] == LEADER).unwrap();
        Ok((
            q["summary"]["miss_rate_pct"].clone(),
            of["miss_rate_pct"].clone(),
        ))
    };
    assert_eq!(rates(&c)?, (json!(0.0), json!(0.0)));
    let missed = |c: &Connection| missed_page(c, &cfg, &w, "", T);
    assert!(!missed(&c)?.contains("市场 5263346"), "{}", missed(&c)?);
    // One that the book had no room for is a miss in both.
    skipped(&c, 9, "盘口不满足", at + 200)?;
    assert_eq!(rates(&c)?, (json!(50.0), json!(50.0)));
    assert!(missed(&c)?.contains("市场 5263346"), "{}", missed(&c)?);
    Ok(())
}

/// A sell of the followed account in `market`, observed at `observed`.
fn sold(c: &Connection, market: &str, n: u32, reason: &str, observed: i64) -> Result<()> {
    c.execute(
        "INSERT INTO decisions VALUES(?,?,?,'SELL','U',?,?,?,0,?,40,NULL,NULL,NULL)",
        params![
            format!("sold:{market}:{n}"),
            market,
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
fn the_page_says_what_holds_opening_back_and_what_happened_today() -> Result<()> {
    let (c, cfg, w) = ledger()?;
    db::put(&c, "live", &true)?;
    // A round today whose buy paid 0.2 shares of fee.
    market(&c, "21", 600_000)?;
    order(
        &c,
        "21",
        1,
        LEADER,
        (Side::Buy, U),
        "FILLED",
        ("5", "10", "0.2"),
        T - 800_000,
    )?;
    db::put(&c, "winner:21", &U)?;
    // Entries held back, each by its own reason now.
    for n in 0..3 {
        skipped(&c, n, "已暂停开仓", T - 1000 * i64::from(n))?;
    }
    skipped(&c, 3, "临近收盘", T - 5000)?;
    skipped(&c, 4, "有未完成订单", T - 6000)?;
    // Paused at 22:20 by the bot, and resumed and paused again by hand. One market is
    // frozen while it still trades, two ended ones were frozen for another reason.
    db::emit(
        &c,
        "risk:a",
        "暂停新开仓",
        T - 720_000,
        "市场冻结或订单未决，已错过减仓，请核对实际持仓",
    )?;
    for (ago, what) in [(600_000, "Resume"), (300_000, "Pause")] {
        c.execute(
            "INSERT INTO audit(time_ms,kind,data) VALUES(?,'control',?)",
            params![T - ago, format!("\"{what}\"")],
        )?;
    }
    db::put(&c, "pause", &true)?;
    db::put(
        &c,
        "market_meta:41",
        &json!({"id":"41","start":T - 60_000,"end":T + 240_000}),
    )?;
    db::put(&c, "lock:41", &true)?;
    let why = "链上份额与目标成交账本不符，需先核对";
    for (id, ago) in [("41", 30_000), ("39", 400_000), ("38", 700_000)] {
        db::emit(
            &c,
            &format!("lock:{id}:{why}"),
            "市场已冻结",
            T - ago,
            &format!("市场 {id}\n{why}\n{LEADER}\n按成交记录：涨 1 份，跌 0 份"),
        )?;
    }
    // Yesterday's freeze is not today's.
    db::emit(
        &c,
        "lock:30:x",
        "市场已冻结",
        T - 86_400_000,
        "市场 30\n别的原因",
    )?;
    let s = page(&c, &cfg, &w, T)?;
    for line in [
        "【现在】开仓已暂停：手动暂停，22:27。仍会跟随减仓，核对持仓后在服务器上执行 sudo bash live.sh resume 解除",
        "市场 41（22:31–22:36）已冻结：链上份额与目标成交账本不符，需先核对",
        "买入 10 份，花 5 U，手续费 0.2 份；结算可兑付 9.8 U",
        "3 笔，已暂停开仓，只跟减仓",
        "1 笔，离收盘不到 20 秒",
        "1 笔，还有订单在等结果，先不开新仓",
        "今天暂停和恢复 3 次：",
        "22:20 暂停开仓：市场冻结或订单未决，已错过减仓，请核对实际持仓",
        "22:22 恢复开仓",
        "22:27 手动暂停开仓",
        "今天冻结市场 3 次：",
        "链上份额与目标成交账本不符，需先核对：3 次，最近 22:31 市场 41",
    ] {
        assert!(s.lines().any(|l| l == line), "{line}\n{s}");
    }
    assert!(!s.contains("别的原因"), "{s}");
    // Nothing else holds it back once it is resumed and the market has ended.
    db::put(&c, "pause", &false)?;
    let s = page(&c, &cfg, &w, T + 300_000)?;
    assert!(s.contains("\n【现在】开仓正常\n"), "{s}");
    Ok(())
}

/// Sets the price of the buy that an order followed.
fn followed_at(c: &Connection, market: &str, seq: u32, vwap: &str) -> Result<()> {
    let hash = format!("hash:{market}:{seq}");
    let mut i = Intent::by_hash(c, &hash)?.unwrap();
    i.vwap = a(vwap);
    c.execute(
        "UPDATE intents SET data=? WHERE hash=?",
        params![serde_json::to_string(&i)?, hash],
    )?;
    Ok(())
}

/// A round's price of theirs is an average over the same shares as ours: every order
/// followed a buy at a price of its own. It was the price of the first buy alone, set
/// against our average over all of them, which made a round of several orders look
/// bought far above them or far below.
#[test]
fn a_round_of_several_orders_compares_both_prices_over_the_same_shares() -> Result<()> {
    let (c, _, _) = ledger()?;
    let buy = (Side::Buy, U);
    for id in ["7", "8", "9"] {
        market(&c, id, 60_000)?;
    }
    // 10 shares at 0.5 after a buy of theirs at 0.49, 30 at 0.6 after one at 0.59, and an
    // order after one at 0.9 that got nothing.
    order(
        &c,
        "7",
        1,
        LEADER,
        buy,
        "FILLED",
        ("5", "10", "0"),
        T - 200_000,
    )?;
    order(
        &c,
        "7",
        2,
        LEADER,
        buy,
        "FILLED",
        ("18", "30", "0"),
        T - 150_000,
    )?;
    order(
        &c,
        "7",
        3,
        LEADER,
        buy,
        "CANCELLED",
        ("0", "0", "0"),
        T - 140_000,
    )?;
    for (seq, at) in [(1, "0.49"), (2, "0.59"), (3, "0.9")] {
        followed_at(&c, "7", seq, at)?;
    }
    // Nothing filled yet: the price of the buy that the waiting order follows.
    order(
        &c,
        "8",
        1,
        LEADER,
        buy,
        "PENDING",
        ("0", "0", "0"),
        T - 130_000,
    )?;
    followed_at(&c, "8", 1, "0.44")?;
    // An order that recorded no price of theirs says nothing about it.
    order(
        &c,
        "9",
        1,
        LEADER,
        buy,
        "FILLED",
        ("5", "10", "0"),
        T - 120_000,
    )?;
    order(
        &c,
        "9",
        2,
        LEADER,
        buy,
        "FILLED",
        ("6", "10", "0"),
        T - 110_000,
    )?;
    followed_at(&c, "9", 2, "0")?;
    let all = rounds(&c, None)?;
    let of = |id: &str| all.iter().find(|x| x.market == id).unwrap();
    // Ours: 23 / 40. Theirs for the same shares: (10 × 0.49 + 30 × 0.59) / 40.
    let x = of("7");
    assert_eq!((x.buys, x.price), (2, Some(a("0.575"))));
    assert_eq!(x.leader_price, a("0.565"));
    let shown = text(x, "甲");
    assert!(
        shown.contains("对方均价 0.565，我们 0.575，贵 0.01，"),
        "{shown}"
    );
    let x = of("8");
    assert_eq!((x.buys, x.price, x.leader_price), (0, None, a("0.44")));
    let x = of("9");
    assert_eq!((x.buys, x.price), (2, Some(a("0.55"))));
    assert_eq!(x.leader_price, a("0.5"));
    // One order alone reads as it did.
    assert_eq!(rounds(&c, Some("9"))?[0].leader_price, a("0.5"));
    Ok(())
}

/// A market's line among the missed buys counts the orders that filled there. It counted
/// the followed accounts, and so read "1 笔" for a market with several orders.
#[test]
fn a_market_among_the_missed_buys_counts_its_filled_orders() -> Result<()> {
    let (c, cfg, w) = ledger()?;
    db::put(
        &c,
        "market_meta:5263346",
        &json!({"id": "5263346", "start": T - 240_000, "end": T + 60_000}),
    )?;
    let buy = (Side::Buy, U);
    for seq in 1..=3 {
        let at = T - 200_000 + 1000 * i64::from(seq);
        order(
            &c,
            "5263346",
            seq,
            LEADER,
            buy,
            "FILLED",
            ("5", "10", "0"),
            at,
        )?;
    }
    order(
        &c,
        "5263346",
        4,
        LEADER,
        buy,
        "CANCELLED",
        ("0", "0", "0"),
        T - 100_000,
    )?;
    for n in 1..=2 {
        skipped(&c, n, "深度、限价或起订量", T - 10_000 * i64::from(n))?;
    }
    let page = missed_page(&c, &cfg, &w, "", T)?;
    let line = page
        .lines()
        .find(|l| l.starts_with("市场 5263346（") && l.contains("未买上"))
        .unwrap_or_else(|| panic!("{page}"));
    assert!(line.contains("）：已成交 3 笔，未买上 "), "{line}");
    // The console gets both: the accounts we followed there and the orders that were filled.
    let v = view(&c, &cfg, &w, None, T)?;
    let row = &v["missed_by_market"][0];
    assert_eq!(
        (&row["filled_rounds"], &row["filled_buys"]),
        (&json!(1), &json!(3)),
        "{row}"
    );
    Ok(())
}

/// A market stored the way the feed stores it, so that the fills kept for it can be read.
fn chain_market(c: &Connection, id: &str, ago: i64) -> Result<crate::protocol::Market> {
    let mut m = crate::config::read_json::<crate::replay::Simulation>("simulation.json")?
        .market(std::path::Path::new("fixtures"))?;
    m.id = id.into();
    m.end = T - ago;
    m.start = m.end - m.seconds * 1000;
    db::put(c, &format!("market_meta:{id}"), &m)?;
    Ok(m)
}
/// A fill of `wallet` as the chain feed keeps it: `qty` shares for `cash` USDT, bought
/// or sold, taken from the book or resting in it. Gives the fill's id.
fn chain_fill(
    c: &Connection,
    m: &crate::protocol::Market,
    n: u64,
    wallet: &str,
    (side, dir, taker): (Side, Direction, bool),
    (qty, cash): (&str, &str),
    at: i64,
) -> Result<String> {
    use crate::protocol::{FILLED, Log, keccak, topic_address};
    let word = |n: u128| format!("{n:064x}");
    let token = m.tokens.iter().find(|x| *x.1 == dir).unwrap().0;
    let token = format!("{:064x}", ethnum::U256::from_str_radix(token, 10)?);
    let (qty, cash) = (a(qty).0, a(cash).0);
    let words = match side {
        Side::Buy => [word(0), token, word(cash), word(qty)],
        Side::Sell => [token, word(0), word(qty), word(cash)],
    };
    let other = if taker {
        m.exchange.as_str()
    } else {
        "0x1111111111111111111111111111111111111111"
    };
    let log = Log {
        address: m.exchange.clone(),
        transaction_hash: keccak(format!("tx:{}:{n}", m.id)),
        block_number: format!("0x{:x}", 1000 + n),
        log_index: format!("0x{n:x}"),
        block_timestamp: Some(format!("0x{:x}", at / 1000)),
        block_hash: Some(keccak(format!("block:{n}"))),
        removed: false,
        topics: vec![
            FILLED.clone(),
            keccak(format!("order:{}:{n}", m.id)),
            topic_address(wallet),
            topic_address(other),
        ],
        data: format!("0x{}{}", words.concat(), word(0)),
    };
    let fill = log.decode(m)?;
    assert_eq!((fill.wallet.as_str(), fill.taker), (wallet, taker));
    assert!(db::raw(c, "chain", &fill.id, at, &log)?);
    Ok(fill.id)
}
/// A match on the newer exchange as the chain feed keeps it for an account that rested in
/// the book: someone sells into its bid. One log holds the taker and every maker, and the
/// maker's fill is named after its place in it. Gives that fill's id.
fn resting_buy(
    c: &Connection,
    m: &crate::protocol::Market,
    n: u64,
    maker: &str,
    (qty, cash, fee): (&str, &str, &str),
    at: i64,
) -> Result<String> {
    use crate::protocol::{Log, ORDERS_MATCHED, keccak};
    let token = m.tokens.iter().find(|x| *x.1 == U).unwrap().0;
    let token = format!("{:064x}", ethnum::U256::from_str_radix(token, 10)?);
    let word = |n: u128| format!("{n:064x}");
    let (qty, cash, fee) = (a(qty).0, a(cash).0, a(fee).0);
    // (order, nonce, account, token, side, spent, received, fee) for each of the two.
    let leg = |i: u64, who: &str, side: u128, spent: u128, got: u128| {
        [
            keccak(format!("order:{}:{n}:{i}", m.id))[2..].to_owned(),
            word(u128::from(i) + 1),
            format!("{:0>64}", who.trim_start_matches("0x")),
            token.clone(),
            word(side),
            word(spent),
            word(got),
            word(fee),
        ]
        .concat()
    };
    let log = Log {
        address: m.exchange.clone(),
        transaction_hash: keccak(format!("tx:{}:{n}", m.id)),
        block_number: format!("0x{:x}", 1000 + n),
        log_index: format!("0x{n:x}"),
        block_timestamp: Some(format!("0x{:x}", at / 1000)),
        block_hash: Some(keccak(format!("block:{n}"))),
        removed: false,
        topics: vec![ORDERS_MATCHED.clone()],
        data: format!(
            "0x{}{}{}{}",
            leg(0, OTHER, 1, qty, cash),
            word(288),
            word(1),
            leg(1, maker, 0, cash, qty)
        ),
    };
    let fills = log.decode_all(m)?;
    assert_eq!(fills.len(), 2);
    let f = &fills[1];
    assert_eq!(
        (f.wallet.as_str(), f.taker, f.side),
        (maker, false, Side::Buy)
    );
    assert!(f.id.ends_with(":m0") && f.fee_in_cash);
    assert!(db::raw(c, "chain", &f.id, at, &log)?);
    Ok(f.id.clone())
}
/// The decision about a fill, or about the fills of one order, the last of which names it.
fn decided(
    c: &Connection,
    m: &crate::protocol::Market,
    ids: &[String],
    wallet: &str,
    side: &str,
    (history, reason): (bool, &str),
    at: i64,
) -> Result<String> {
    let id = ids.last().unwrap().clone();
    if ids.len() > 1 {
        db::put(c, &format!("components:{id}"), &ids)?;
    }
    c.execute(
        "INSERT INTO decisions VALUES(?1,?2,?3,?4,'U',?5,?5,?5,?6,?7,40,NULL,NULL,NULL)",
        params![id, m.id, wallet, side, at, history, reason],
    )?;
    Ok(id)
}
/// An order of ours that followed the fill `source`.
fn ours(
    c: &Connection,
    m: &crate::protocol::Market,
    seq: u32,
    source: &str,
    status: &str,
    (cash, qty): (&str, &str),
) -> Result<()> {
    let buy = (Side::Buy, U);
    order(c, &m.id, seq, LEADER, buy, status, (cash, qty, "0"), T)?;
    // The helper keys the order by a fill of its own making.
    let made = format!("fill:{}:{seq}", m.id);
    c.execute("DELETE FROM decisions WHERE id=?", [&made])?;
    c.execute("UPDATE timings SET id=? WHERE id=?", [source, &made])?;
    let hash = format!("hash:{}:{seq}", m.id);
    let mut i = Intent::by_hash(c, &hash)?.unwrap();
    i.source = source.into();
    c.execute(
        "UPDATE intents SET source=?,data=? WHERE hash=?",
        params![source, serde_json::to_string(&i)?, hash],
    )?;
    Ok(())
}

/// A bet on Polymarket that several transactions have filled has one decision, and every part
/// of it counts.
#[test]
fn the_share_check_has_every_part_of_a_bet_on_polymarket() -> Result<()> {
    let (c, cfg, _) = ledger()?;
    let m = chain_market(&c, "9", 60_000)?;
    let (who, other) = (crate::poly::id(OTHER), crate::poly::id(LEADER));
    let at = T - 200_000;
    let part = |n: u64, wallet: &str, (qty, cash): (&str, &str)| -> Result<String> {
        let f = crate::protocol::Fill {
            id: format!("poly:{n}:0"),
            tx: format!("0x{n}"),
            hash: String::new(),
            wallet: wallet.to_owned(),
            block: n,
            index: 0,
            time: at,
            market: m.id.clone(),
            side: Side::Buy,
            dir: U,
            taker: true,
            qty: a(qty),
            cash: a(cash),
            fee: ZERO,
            fee_in_cash: true,
        };
        db::raw(&c, crate::poly::SOURCE, &f.id, at, &f)?;
        Ok(f.id)
    };
    let bet = [
        part(1, &who, ("100", "50"))?,
        part(2, &who, ("300", "153"))?,
        part(3, &who, ("50", "25"))?,
    ];
    let id = decided(&c, &m, &bet, &who, "BUY", (false, "BUY"), at)?;
    ours(&c, &m, 1, &id, "FILLED", ("2.3", "4.5"))?;
    let alone = part(4, &who, ("70", "35"))?;
    decided(&c, &m, &[alone], &who, "BUY", (false, "被动买入"), at)?;
    let list = crate::follow::List::from([who.clone()]);
    let day = (day_start(beijing_day(T)), T + 1);
    let of_them = || -> Result<shares::Shares> {
        let rows = shares::shares(&c, &cfg, &list, day.0, day.1)?;
        Ok(rows.into_iter().find(|x| x.wallet == who).unwrap())
    };
    let x = of_them()?;
    assert_eq!((x.buys, x.unread), (2, 0));
    assert_eq!((x.qty, x.cash), (a("520"), a("263")));
    let went = [
        ("已跟单成交", "450", 1),
        ("挂单被吃（只跟主动买）", "70", 1),
    ];
    assert_eq!(x.went, went.map(|x| (x.0.to_owned(), a(x.1), x.2)));
    // One that cannot be read back whole is in no sum.
    for strange in [part(5, &other, ("10", "5"))?, "poly:6:0".to_owned()] {
        let bet = [bet[0].clone(), strange, bet[2].clone()];
        db::put(&c, &format!("components:{id}"), &bet)?;
        let x = of_them()?;
        assert_eq!((x.buys, x.qty, x.unread), (1, a("70"), 1));
    }
    Ok(())
}

/// 份额核对 adds up the shares behind the day's decisions: what each account bought, what
/// we got after it, and what became of the rest. The decisions alone say how many buys
/// went by, not how large they were.
#[test]
fn the_share_check_sets_what_they_bought_against_what_we_got() -> Result<()> {
    let (c, cfg, w) = ledger()?;
    let m = chain_market(&c, "9", 60_000)?;
    let (buy, sell) = ((Side::Buy, U, true), (Side::Sell, U, true));
    let mut n = 0;
    let mut fill = |wallet: &str, how: (Side, Direction, bool), size: (&str, &str), at: i64| {
        n += 1;
        chain_fill(&c, &m, n, wallet, how, size, at)
    };
    let at = T - 200_000;
    // Followed, and our order got a share.
    let f = fill(LEADER, buy, ("100", "50"), at)?;
    let followed = decided(&c, &m, &[f], LEADER, "BUY", (false, "BUY"), at)?;
    ours(&c, &m, 1, &followed, "FILLED", ("0.5", "1"))?;
    // Two fills of one order, which went by because the account held both sides.
    let burst = [
        fill(LEADER, buy, ("30", "15"), at + 1000)?,
        fill(LEADER, buy, ("70", "35"), at + 1000)?,
    ];
    decided(
        &c,
        &m,
        &burst,
        LEADER,
        "BUY",
        (false, "目标双边持仓"),
        at + 1000,
    )?;
    // A resting order of theirs that others took.
    let f = fill(LEADER, (Side::Buy, U, false), ("400", "200"), at + 2000)?;
    decided(&c, &m, &[f], LEADER, "BUY", (false, "被动买入"), at + 2000)?;
    // Followed, and the order got nothing; followed, and the order still waits.
    let f = fill(LEADER, buy, ("50", "30"), at + 3000)?;
    let unfilled = decided(&c, &m, &[f], LEADER, "BUY", (false, "BUY"), at + 3000)?;
    ours(&c, &m, 2, &unfilled, "CANCELLED", ("0", "0"))?;
    let f = fill(LEADER, buy, ("20", "10"), at + 4000)?;
    let waiting = decided(&c, &m, &[f], LEADER, "BUY", (false, "BUY"), at + 4000)?;
    ours(&c, &m, 3, &waiting, "PENDING", ("0", "0"))?;
    // A sale, a buy seen only after a reconnect, and one whose fill is not kept.
    let f = fill(LEADER, sell, ("60", "33"), at + 5000)?;
    decided(
        &c,
        &m,
        &[f],
        LEADER,
        "SELL",
        (false, "无对应策略仓位"),
        at + 5000,
    )?;
    let f = fill(LEADER, buy, ("500", "250"), at + 6000)?;
    decided(&c, &m, &[f], LEADER, "BUY", (true, "历史补账"), at + 6000)?;
    let lost = format!("{}{}:7", crate::protocol::FILL_ID, "0".repeat(64));
    decided(
        &c,
        &m,
        &[lost],
        LEADER,
        "BUY",
        (false, "未首次跨线"),
        at + 7000,
    )?;
    // An order that the bot made up for shares it was short of follows no buy of theirs.
    let made_up = "sync:9:wallet:U:1".to_owned();
    decided(
        &c,
        &m,
        std::slice::from_ref(&made_up),
        LEADER,
        "BUY",
        (false, "BUY"),
        at + 8000,
    )?;
    ours(&c, &m, 4, &made_up, "FILLED", ("1", "2"))?;
    // The day before is another day.
    let before = day_start(beijing_day(T)) - 1000;
    let f = fill(LEADER, buy, ("900", "450"), before)?;
    decided(&c, &m, &[f], LEADER, "BUY", (false, "被动买入"), before)?;
    // An account that is only watched.
    let f = fill(OTHER, buy, ("1000", "500"), at)?;
    decided(&c, &m, &[f], OTHER, "BUY", (false, "仅观察"), at)?;
    // A market of the newer exchange, where a fee is paid in USDT on top of the price.
    let mut newer = chain_market(&c, "10", 30_000)?;
    newer.protocol = crate::protocol::Protocol::Predict;
    newer.exchange = crate::config::PREDICT_EXCHANGE.into();
    db::put(&c, "market_meta:10", &newer)?;
    let f = resting_buy(&c, &newer, 1, LEADER, ("80", "40", "0.4"), at + 9000)?;
    decided(
        &c,
        &newer,
        &[f],
        LEADER,
        "BUY",
        (false, "被动买入"),
        at + 9000,
    )?;

    let list = crate::follow::list(&c, &cfg, &w)?;
    assert!(list.contains(LEADER) && !list.contains(OTHER));
    let rows = shares::shares(&c, &cfg, &list, day_start(beijing_day(T)), T + 1)?;
    assert_eq!(rows.len(), 2);
    let went = |list: &[(&str, &str, usize)]| -> Vec<(String, Amount, usize)> {
        list.iter().map(|x| (x.0.to_owned(), a(x.1), x.2)).collect()
    };
    assert_eq!(
        rows[0],
        shares::Shares {
            wallet: LEADER.into(),
            follow: true,
            buys: 6,
            qty: a("750"),
            cash: a("380.4"),
            sold: a("60"),
            orders: 2,
            our_qty: a("3"),
            our_cash: a("1.5"),
            waiting: 1,
            went: went(&[
                ("挂单被吃（只跟主动买）", "480", 2),
                ("已跟单成交", "100", 1),
                ("目标同时持有涨和跌", "100", 1),
                ("下了单没成交", "50", 1),
                ("已下单，还没有结果", "20", 1),
            ]),
            unread: 1,
            late: 1,
            gaps: Default::default(),
        }
    );
    assert_eq!(
        (
            rows[1].wallet.as_str(),
            rows[1].follow,
            rows[1].qty,
            rows[1].our_qty
        ),
        (OTHER, false, a("1000"), ZERO)
    );
    let name = Names::new(&Graph::load(&c, &w)?).of(LEADER);
    let page = shares_page(&c, &cfg, &w, "", T)?;
    let expected = format!(
        "份额核对 · 今天 12-16
对方买入的份额，和我们跟着买上的份额。只算当时实时看到的成交。

【跟单中】
{name}：对方买 750 份（380.4 U，6 笔），卖 60 份
→ 我们买上 3 份（1.5 U，2 笔），是对方买入的 0.40%，另有 1 笔订单已发出、还没有结果；设置 固定 5 U（全局固定）
对方的份额去向：挂单被吃（只跟主动买） 480 份、已跟单成交 100 份、目标同时持有涨和跌 100 份、下了单没成交 50 份、其他 20 份

【合计】1 个跟单对象：对方买 750 份（380.4 U，6 笔），卖 60 份
→ 我们买上 3 份（1.5 U，2 笔），是对方买入的 0.40%，另有 1 笔订单已发出、还没有结果

【对方的份额去了哪】
挂单被吃（只跟主动买） 480 份（64%，2 笔）
已跟单成交 100 份（13.33%，1 笔）
目标同时持有涨和跌 100 份（13.33%，1 笔）
下了单没成交 50 份（6.67%，1 笔）
已下单，还没有结果 20 份（2.67%，1 笔）

【仅观察】没有加入跟单，所以不买
0x00000000…：对方买 1000 份（500 U，1 笔）

当前设置：每单固定 5 U，单个市场最多 10 U。
另有 1 笔买入是断线重连后才补看到的，来不及跟，没有算在上面。
另有 1 笔买入的成交记录读不出来，没有算在上面。
发 /missed 看每一笔没跟的原因，/shares 昨天 或 /shares YYYY-MM-DD 看别的日子。"
    );
    assert_eq!(page, expected);
    // The console gets the same as numbers, with every way the shares went.
    let v = shares_view(&c, &cfg, &w, None, T)?;
    let mut all = json!({
        "buys": 6, "qty": "750", "cash": "380.4", "sold": "60",
        "orders": 2, "our_qty": "3", "our_cash": "1.5", "waiting": 1,
        "part": "0.40%", "at_ratio": null,
        "went": [
            {"way": "挂单被吃（只跟主动买）", "qty": "480", "buys": 2, "part": "64%"},
            {"way": "已跟单成交", "qty": "100", "buys": 1, "part": "13.33%"},
            {"way": "目标同时持有涨和跌", "qty": "100", "buys": 1, "part": "13.33%"},
            {"way": "下了单没成交", "qty": "50", "buys": 1, "part": "6.67%"},
            {"way": "已下单，还没有结果", "qty": "20", "buys": 1, "part": "2.67%"},
        ],
    });
    assert_eq!(v["all"], all);
    all["leader"] = json!(LEADER);
    all["name"] = json!(name);
    all["set"] = json!("固定 5 U（全局固定）");
    assert_eq!(v["followed"], json!([all]));
    let watched = &v["watched"][0];
    assert_eq!(
        (&watched["leader"], &watched["qty"], &watched["part"]),
        (&json!(OTHER), &json!("1000"), &json!("0%"))
    );
    assert_eq!(v["watched"].as_array().map(Vec::len), Some(1));
    assert_eq!(
        [&v["day"], &v["today"], &v["late"], &v["unread"], &v["gaps"]],
        [
            &json!("2026-12-16"),
            &json!("2026-12-16"),
            &json!(1),
            &json!(1),
            &json!([])
        ]
    );
    assert_eq!(v["sizing"], json!("每单固定 5 U，单个市场最多 10 U"));
    let before = shares_view(&c, &cfg, &w, Some(beijing_day(T) - 1), T)?;
    assert_eq!(before["day"], json!("2026-12-15"));
    assert_eq!(before["followed"][0]["qty"], json!("900"));
    assert_eq!(before["watched"], json!([]));
    // A day that has not come yet has nothing.
    let after = shares_view(&c, &cfg, &w, Some(beijing_day(T) + 1), T)?;
    assert_eq!(after["followed"], json!([]));
    assert_eq!(
        (&after["all"]["qty"], &after["all"]["part"]),
        (&json!("0"), &Value::Null)
    );
    // The day before has the one buy, and nothing of ours.
    let page = shares_page(&c, &cfg, &w, "昨天", T)?;
    assert!(page.starts_with("份额核对 · 2026-12-15\n"), "{page}");
    assert!(
        page.contains(&format!(
            "\n{name}：对方买 900 份（450 U，1 笔）\n→ 我们没有买上；设置 固定 5 U（全局固定）\n"
        )),
        "{page}"
    );
    assert!(!page.contains("仅观察") && !page.contains("另有"), "{page}");
    let review = page_for(&c, &cfg, &w, "昨天", T)?;
    let block = format!(
        "没有下单的场次\n\n份额核对（对方买入 → 我们买上，发 /shares 看份额去了哪）：\n{name}：对方 900 份 → 我们 0 份\n"
    );
    assert!(review.contains(&block), "{review}");
    // A day without a buy, and a word that names no day.
    let page = shares_page(&c, &cfg, &w, "2026-12-01", T)?;
    assert!(page.contains("这一天没有看到名单里的账号买入。"), "{page}");
    assert!(shares_page(&c, &cfg, &w, "x", T)?.starts_with("用法：/shares"));
    // The review has the account's line, and says where the rest is.
    let review = page_for(&c, &cfg, &w, "", T)?;
    let block = format!(
        "\n\n份额核对（对方买入 → 我们买上，发 /shares 看份额去了哪）：\n{name}：对方 750 份 → 我们 3 份（0.40%）\n"
    );
    assert!(review.contains(&block), "{review}");
    // The ratio in force is said for each account, its own where it has one.
    let mut risk = crate::risk::Risk::of(&cfg);
    risk.ratio = a("0.01");
    risk.sizing_mode = crate::risk::SizingMode::TargetNetPosition;
    (risk.max_order, risk.max_market) = (a("100"), a("500"));
    db::put(&c, "risk", &risk)?;
    let page = shares_page(&c, &cfg, &w, "", T)?;
    // With it, what that ratio makes of the shares they bought: 1% of 750.
    assert!(
        page.contains("是对方买入的 0.40%，另有 1 笔订单已发出、还没有结果；设置 1%（全局），照这个比例约 7.5 份\n"),
        "{page}"
    );
    let all =
        "\n→ 我们买上 3 份（1.5 U，2 笔），是对方买入的 0.40%，另有 1 笔订单已发出、还没有结果";
    assert!(
        page.contains(&format!(
            "{all}；照各自的比例约 7.5 份\n\n【对方的份额去了哪】"
        )),
        "{page}"
    );
    assert!(
        page.contains(
            "\n当前设置：按目标实时净持仓比例 1%，每单最多 100 U，单个市场最多 500 U。\n"
        ),
        "{page}"
    );
    let own = crate::risk::WalletRule {
        ratio: Some(a("0.05")),
        sizing_mode: Some(crate::risk::SizingMode::TargetShares),
        ..Default::default()
    };
    db::put(&c, "wallet_rules", &BTreeMap::from([(LEADER, own)]))?;
    let page = shares_page(&c, &cfg, &w, "", T)?;
    assert!(
        page.contains(
            "是对方买入的 0.40%，另有 1 笔订单已发出、还没有结果；设置 5%（独立），按目标份额比例，照这个比例约 37.5 份\n"
        ),
        "{page}"
    );
    assert!(
        page.contains(&format!("{all}；照各自的比例约 37.5 份\n")),
        "{page}"
    );
    // A ratio of our own balance and a fixed amount do not go by what they bought, so
    // neither the account nor the sum has such a figure.
    let rule = |own: crate::risk::WalletRule| -> Result<String> {
        db::put(&c, "wallet_rules", &BTreeMap::from([(LEADER, own)]))?;
        shares_page(&c, &cfg, &w, "", T)
    };
    let page = rule(crate::risk::WalletRule {
        ratio: Some(a("0.05")),
        sizing_mode: Some(crate::risk::SizingMode::Balance),
        ..Default::default()
    })?;
    assert!(
        page.contains(
            "是对方买入的 0.40%，另有 1 笔订单已发出、还没有结果；设置 5%（独立），按可用余额比例\n"
        ),
        "{page}"
    );
    assert!(
        page.contains(&format!("{all}\n\n【对方的份额去了哪】")),
        "{page}"
    );
    let page = rule(crate::risk::WalletRule {
        fixed: Some(a("3")),
        ..Default::default()
    })?;
    assert!(
        page.contains(
            "是对方买入的 0.40%，另有 1 笔订单已发出、还没有结果；设置 固定 3 U（单钱包固定）\n"
        ),
        "{page}"
    );
    assert!(!page.contains("照"), "{page}");
    // A ratio so small that it comes to less than is shown.
    let page = rule(crate::risk::WalletRule {
        ratio: Some(a("0.00001")),
        ..Default::default()
    })?;
    assert!(
        page.contains("（独立），照这个比例不到 0.01 份\n"),
        "{page}"
    );
    assert!(
        page.contains(&format!("{all}；照各自的比例不到 0.01 份\n")),
        "{page}"
    );
    let page = rule(crate::risk::WalletRule::default())?;
    assert!(
        page.contains("设置 1%（全局），照这个比例约 7.5 份\n"),
        "{page}"
    );
    // An account that left the list stays with those we bought after.
    db::put(&c, crate::follow::IN_FORCE, &crate::follow::List::new())?;
    assert!(crate::follow::list(&c, &cfg, &w)?.is_empty());
    let page = shares_page(&c, &cfg, &w, "", T)?;
    assert!(
        page.contains(&format!("【跟单中】\n{name}：对方买 750 份")),
        "{page}"
    );
    Ok(())
}

/// An order without a result may still have bought. While it is open the line does not
/// say that nothing was bought, which read as the result.
#[test]
fn the_share_check_does_not_call_an_open_order_a_miss() -> Result<()> {
    let (c, cfg, w) = ledger()?;
    let m = chain_market(&c, "9", 60_000)?;
    let names = Names::new(&Graph::load(&c, &w)?);
    let at = T - 100_000;
    let f = chain_fill(&c, &m, 1, LEADER, (Side::Buy, U, true), ("40", "20"), at)?;
    let id = decided(&c, &m, &[f], LEADER, "BUY", (false, "BUY"), at)?;
    ours(&c, &m, 1, &id, "PENDING", ("0", "0"))?;
    let page = shares_page(&c, &cfg, &w, "", T)?;
    let open = "\n→ 我们还没有买上：1 笔订单已发出、还没有结果；设置 ";
    assert!(page.contains(open), "{page}");
    assert!(
        page.contains("\n【合计】1 个跟单对象：对方买 40 份（20 U，1 笔）\n→ 我们还没有买上：1 笔订单已发出、还没有结果"),
        "{page}"
    );
    assert!(!page.contains("我们没有买上"), "{page}");
    let list = crate::follow::list(&c, &cfg, &w)?;
    let day = (day_start(beijing_day(T)), T + 1);
    let rows = shares::shares(&c, &cfg, &list, day.0, day.1)?;
    assert_eq!(
        shares::review_lines(&rows, &names),
        [format!(
            "{}：对方 40 份 → 我们 0 份（1 笔订单还没有结果）",
            names.of(LEADER)
        )]
    );
    // With its result the line says what became of it.
    c.execute(
        "UPDATE intents SET status='CANCELLED' WHERE hash='hash:9:1'",
        [],
    )?;
    let page = shares_page(&c, &cfg, &w, "", T)?;
    assert!(page.contains("\n→ 我们没有买上；设置 "), "{page}");
    assert!(!page.contains("还没有结果"), "{page}");
    let rows = shares::shares(&c, &cfg, &list, day.0, day.1)?;
    assert_eq!(
        shares::review_lines(&rows, &names),
        [format!("{}：对方 40 份 → 我们 0 份", names.of(LEADER))]
    );
    Ok(())
}

/// A buy that was bought with before its block has two rows: the order's, made when a node
/// pushed the settlement, and the fill's, which says that it was bought with already. The
/// share check sets the fill's shares against that order, whatever became of it. The
/// missed buys hold the order that got nothing, once, and never the fill.
#[test]
fn a_buy_that_was_bought_with_ahead_is_told_by_the_order_made_then() -> Result<()> {
    let (c, cfg, w) = ledger()?;
    let m = chain_market(&c, "9", 60_000)?;
    let at = T - 200_000;
    // What they bought, and what the order made ahead came to. The last order was made
    // on another day, as far as this one's rows go.
    let cases = [
        (("100", "50"), Some(("FILLED", ("5", "10")))),
        (("50", "30"), Some(("CANCELLED", ("0", "0")))),
        (("20", "10"), Some(("PENDING", ("0", "0")))),
        (("30", "15"), None),
    ];
    for (n, (size, order)) in (1u32..).zip(cases) {
        let when = at + 1000 * i64::from(n);
        let how = (Side::Buy, U, true);
        let f = chain_fill(&c, &m, n.into(), LEADER, how, size, when)?;
        let said = (false, crate::engine::AHEAD_BOUGHT);
        decided(&c, &m, &[f], LEADER, "BUY", said, when)?;
        let Some((status, got)) = order else {
            continue;
        };
        let tx = crate::protocol::keccak(format!("tx:{}:{n}", m.id));
        let early = format!("{}{tx}:{LEADER}:U", crate::engine::AHEAD_ID);
        // Pushed half a second before its block.
        let pushed = std::slice::from_ref(&early);
        decided(&c, &m, pushed, LEADER, "BUY", (false, "BUY"), when - 500)?;
        ours(&c, &m, n, &early, status, got)?;
        c.execute(
            "UPDATE decisions SET intent=?1 WHERE id=?2",
            params![format!("hash:{}:{n}", m.id), early],
        )?;
    }
    let list = crate::follow::list(&c, &cfg, &w)?;
    let rows = shares::shares(&c, &cfg, &list, day_start(beijing_day(T)), T + 1)?;
    let went = |list: &[(&str, &str, usize)]| -> Vec<(String, Amount, usize)> {
        list.iter().map(|x| (x.0.to_owned(), a(x.1), x.2)).collect()
    };
    assert_eq!(
        rows,
        [shares::Shares {
            wallet: LEADER.into(),
            follow: true,
            // The orders' own rows are no buys of theirs.
            buys: 4,
            qty: a("200"),
            cash: a("105"),
            sold: ZERO,
            orders: 1,
            our_qty: a("10"),
            our_cash: a("5"),
            waiting: 1,
            went: went(&[
                ("已跟单成交", "100", 1),
                ("下了单没成交", "50", 1),
                ("上链前已下过单", "30", 1),
                ("已下单，还没有结果", "20", 1),
            ]),
            unread: 0,
            late: 0,
            gaps: Default::default(),
        }]
    );
    let page = missed_page(&c, &cfg, &w, "", T)?;
    for part in [
        "下单零成交 1 笔",
        // The order that was filled and the one that got nothing, each once.
        "：已成交 1 笔，未买上 1 次（已下单但未成交，已作废 1）\n",
        "\n【已下单未成交 / 跨线被拦截（共 1 处，新的在上）】\n",
    ] {
        assert!(page.contains(part), "{part}: {page}");
    }
    for never in [crate::engine::AHEAD_BOUGHT, "上链前已下过单"] {
        assert!(!page.contains(never), "{never}: {page}");
    }
    Ok(())
}

/// One order of theirs can settle in several transactions of a block. Their logs are one buy
/// to the bot, kept with all of its fills, and the order that was made ahead stands on one
/// of the transactions: on whichever was pushed first. The share check finds it by any of
/// them, and by their order if the one it stands on is not among them. An order that was
/// made for another one of theirs is not taken for it.
#[test]
fn a_buy_that_settles_in_parts_is_set_against_the_order_made_ahead_for_any_of_them() -> Result<()> {
    use crate::protocol::keccak;
    let how = (Side::Buy, U, true);
    for (name, stands_on, theirs, found) in [
        ("the first part", Some(1), 7, true),
        ("the one in between", Some(2), 7, true),
        ("the last part", Some(3), 7, true),
        ("a part that came on its own", None, 1, true),
        ("another order of theirs", None, 7, false),
    ] {
        let (c, cfg, w) = ledger()?;
        let m = chain_market(&c, "9", 60_000)?;
        let at = T - 200_000;
        let fills = (1..=3)
            .map(|n| chain_fill(&c, &m, n, LEADER, how, ("100", "50"), at))
            .collect::<Result<Vec<_>>>()?;
        let said = (false, crate::engine::AHEAD_BOUGHT);
        decided(&c, &m, &fills, LEADER, "BUY", said, at)?;
        let tx = match stands_on {
            Some(n) => format!("tx:{}:{n}", m.id),
            None => "a transaction that the record has apart from these".to_owned(),
        };
        let early = format!("{}{}:{LEADER}:U", crate::engine::AHEAD_ID, keccak(tx));
        let pushed = std::slice::from_ref(&early);
        decided(&c, &m, pushed, LEADER, "BUY", (false, "BUY"), at - 500)?;
        ours(&c, &m, 1, &early, "FILLED", ("1", "2"))?;
        // The order of theirs that it was made for.
        let hash = format!("hash:{}:1", m.id);
        let mut i = Intent::by_hash(&c, &hash)?.unwrap();
        i.source_order_hash = Some(keccak(format!("order:{}:{theirs}", m.id)));
        c.execute(
            "UPDATE intents SET data=?1 WHERE hash=?2",
            params![serde_json::to_string(&i)?, hash],
        )?;
        c.execute(
            "UPDATE decisions SET intent=?1 WHERE id=?2",
            params![hash, early],
        )?;
        let list = crate::follow::list(&c, &cfg, &w)?;
        let rows = shares::shares(&c, &cfg, &list, day_start(beijing_day(T)), T + 1)?;
        assert_eq!(rows.len(), 1, "{name}");
        let x = &rows[0];
        assert_eq!((x.buys, x.qty, x.cash), (1, a("300"), a("150")), "{name}");
        assert_eq!((x.orders, x.our_qty), (1, a("2")), "{name}");
        let went = if found {
            "已跟单成交"
        } else {
            "上链前已下过单"
        };
        assert_eq!(x.went, [(went.to_owned(), a("300"), 1)], "{name}");
    }
    Ok(())
}

/// How many blocks after the fill they followed our buys landed, worked out from the logs in
/// the ledger. Those that bought nothing are in the figure, and so are those that have no
/// result yet and those whose blocks the ledger cannot tell. Sales, and orders for a bet on
/// another chain, are not. What landed in front of the fill, or in its very transaction, is
/// apart from what came behind it. Those made before the block of the fill have a figure of
/// their own, and only they can land before it.
#[test]
fn how_many_blocks_after_theirs_our_buys_landed() -> Result<()> {
    use crate::landing::{Landings, Spot, Tally, landings};
    use crate::protocol::{FILL_ID, Log, keccak};
    let (c, cfg, w) = ledger()?;
    db::put(&c, "live", &true)?;
    let m = chain_market(&c, "9", 60_000)?;
    let at = T - 200_000;
    let how = (Side::Buy, U, true);
    // The log of ours in a block `after` blocks from that of fill `n`, 1000 + n, and as many
    // logs `behind` it. With none it is settled by the same transaction.
    let own = |n: u32, part: u32, (after, behind): (i64, i64)| -> Result<()> {
        let theirs: String = c.query_row(
            "SELECT payload FROM raw WHERE source='chain' ORDER BY id LIMIT 1",
            [],
            |r| r.get(0),
        )?;
        let mut log: Log = serde_json::from_str(&theirs)?;
        log.block_number = format!("0x{:x}", 1000 + i64::from(n) + after);
        log.log_index = format!("0x{:x}", i64::from(n) + behind);
        log.transaction_hash = match behind {
            0 => keccak(format!("tx:{}:{n}", m.id)),
            _ => keccak(format!("our tx {n} {part}")),
        };
        let id = format!("hash:{}:{n}:{}", m.id, log.id()?);
        assert!(db::raw(&c, "own", &id, at, &log)?);
        Ok(())
    };
    let none = ("0", "0");
    let some = ("5", "10");
    // Number, status, what it bought, and how far behind; none for no log of ours.
    for (n, status, got, after) in [
        (1, "FILLED", some, Some((0, 1))),
        (2, "FILLED", some, Some((1, -1))),
        (3, "PARTIAL_CANCELLED", some, Some((1, 1))),
        (4, "FILLED", some, Some((2, 1))),
        (5, "FILLED", some, Some((3, 1))),
        (6, "FILLED", some, Some((40, 1))),
        (19, "FILLED", some, Some((0, -1))),
        (20, "FILLED", some, Some((0, 0))),
        (7, "CANCELLED", none, None),
        (8, "FAILED", none, None),
        (9, "FILLED", some, None),
        // One that waits for its result.
        (10, "PENDING", none, None),
    ] {
        let f = chain_fill(&c, &m, n.into(), LEADER, how, ("100", "50"), at)?;
        let id = decided(
            &c,
            &m,
            &[f],
            LEADER,
            "BUY",
            (false, "BUY"),
            at + i64::from(n),
        )?;
        ours(&c, &m, n, &id, status, got)?;
        if let Some(after) = after {
            own(n, 0, after)?;
        }
    }
    // Another one, in a market of its own: there is one at a time in each.
    let m2 = chain_market(&c, "11", 60_000)?;
    let f = chain_fill(&c, &m2, 11, LEADER, how, ("100", "50"), at)?;
    let id = decided(&c, &m2, &[f], LEADER, "BUY", (false, "BUY"), at + 11)?;
    ours(&c, &m2, 11, &id, "UNKNOWN", none)?;
    // Fills of blocks 1012 to 1014 that came together, and an order that filled in two
    // transactions. The first of each counts.
    let burst = (12..=14)
        .map(|n| chain_fill(&c, &m, n, LEADER, how, ("100", "50"), at))
        .collect::<Result<Vec<_>>>()?;
    let id = decided(&c, &m, &burst, LEADER, "BUY", (false, "BUY"), at + 12)?;
    ours(&c, &m, 12, &id, "FILLED", some)?;
    own(12, 0, (5, 1))?;
    own(12, 1, (2, 1))?;
    // One of the fills it followed is not in the ledger.
    let mut lost = vec![format!("{FILL_ID}{}:9", "1".repeat(64))];
    lost.push(chain_fill(&c, &m, 15, LEADER, how, ("100", "50"), at)?);
    let id = decided(&c, &m, &lost, LEADER, "BUY", (false, "BUY"), at + 15)?;
    ours(&c, &m, 15, &id, "FILLED", some)?;
    own(15, 0, (1, 1))?;
    // A bet on Polymarket, and shares that were made up for later.
    for (n, id) in [(16, "poly:b:0"), (17, "catchup:9:1")] {
        let ids = [id.to_owned()];
        decided(
            &c,
            &m,
            &ids,
            LEADER,
            "BUY",
            (false, "BUY"),
            at + i64::from(n),
        )?;
        ours(&c, &m, n, id, "FILLED", some)?;
        own(n, 0, (1, 1))?;
    }
    // A sale of ours that followed a sale of theirs.
    let f = chain_fill(&c, &m, 18, LEADER, (Side::Sell, U, true), ("100", "50"), at)?;
    let id = decided(&c, &m, &[f], LEADER, "SELL", (false, "SELL"), at + 18)?;
    ours(&c, &m, 18, &id, "FILLED", some)?;
    c.execute(
        "UPDATE intents SET data=json_set(data,'$.side','SELL') WHERE hash='hash:9:18'",
        [],
    )?;
    own(18, 0, (1, 1))?;
    let of = |all: &[(Spot, usize)]| all.iter().copied().collect::<Tally>();
    let followed = of(&[
        (Spot::SameTx, 1),
        (Spot::SameBefore, 1),
        (Spot::SameAfter, 1),
        (Spot::Next, 2),
        (Spot::Two, 2),
        (Spot::More, 2),
        (Spot::None, 2),
        (Spot::Waiting, 2),
        (Spot::Unknown, 2),
    ]);
    let all = || landings(&c, 0, i64::MAX, usize::MAX);
    let ahead = Tally::default();
    let want = Landings {
        followed: followed.clone(),
        ahead: ahead.clone(),
    };
    assert_eq!(all()?, want);
    let line = "同一笔交易 1 笔、同块在前 1 笔、同块在后 1 笔、下一区块 2 笔、晚 2 块 2 笔、晚 3 块以上 2 笔、没买上 2 笔、等结果 2 笔、查不到区块 2 笔";
    // Of all 15, the three behind the fill in its block or the next have kept up.
    let said = "3/15（20.0%）";
    assert_eq!(
        (followed.said().as_deref(), followed.line().as_deref()),
        (Some(said), Some(line))
    );
    assert_eq!((ahead.said(), ahead.line()), (None, None));
    // The newest ones only: the burst with the lost fill, and the burst.
    let newest = landings(&c, 0, i64::MAX, 2)?.followed;
    assert_eq!(newest, of(&[(Spot::Two, 1), (Spot::Unknown, 1)]));
    // Those that were decided on in that time only.
    let some_time = landings(&c, at + 2, at + 4, usize::MAX)?.followed;
    assert_eq!(some_time, of(&[(Spot::Next, 2)]));

    // Orders that a pushed settlement was enough for. The last one's never came.
    for (n, status, got, after) in [
        (21, "FILLED", some, Some((-1, 1))),
        (22, "FILLED", some, Some((0, -1))),
        (23, "FILLED", some, Some((1, 1))),
        (24, "CANCELLED", none, None),
        (25, "FILLED", some, Some((0, 1))),
        (26, "FILLED", some, Some((0, 1))),
    ] {
        let tx = keccak(format!("tx:{}:{n}", m.id));
        if n != 25 {
            chain_fill(&c, &m, n.into(), LEADER, how, ("100", "50"), at)?;
        }
        let id = format!("{}{tx}:{LEADER}:U", crate::engine::AHEAD_ID);
        let pushed = std::slice::from_ref(&id);
        decided(
            &c,
            &m,
            pushed,
            LEADER,
            "BUY",
            (false, "BUY"),
            at + i64::from(n),
        )?;
        ours(&c, &m, n, &id, status, got)?;
        if let Some(after) = after {
            own(n, 0, after)?;
        }
    }
    let ahead = of(&[
        (Spot::Before, 1),
        (Spot::SameBefore, 1),
        (Spot::SameAfter, 1),
        (Spot::Next, 1),
        (Spot::None, 1),
        (Spot::Unknown, 1),
    ]);
    assert_eq!(all()?, Landings { followed, ahead });
    let early =
        "早于对方 1 笔、同块在前 1 笔、同块在后 1 笔、下一区块 1 笔、没买上 1 笔、查不到区块 1 笔";
    let page = page_for(&c, &cfg, &w, "", T)?;
    for line in [
        format!("\n买单跟上对方 {said}：{line}"),
        format!("\n上链前下的单跟上对方 2/6（33.3%）：{early}"),
    ] {
        assert!(page.contains(&line), "{line}: {page}");
    }
    // On paper no order is in a block.
    db::put(&c, "live", &false)?;
    assert_eq!(all()?, Landings::default());
    let page = page_for(&c, &cfg, &w, "", T)?;
    assert!(!page.contains("跟上对方"), "{page}");
    Ok(())
}

/// The cases at the edges of 份额核对: a buy that the bot meant to follow and has no order
/// for, a fill that is kept for another account or for a market the ledger does not know,
/// an order of ours on a day without a buy of theirs, and a fee paid in USDT.
#[test]
fn the_share_check_counts_only_what_the_ledger_bears_out() -> Result<()> {
    let (c, cfg, w) = ledger()?;
    let m = chain_market(&c, "9", 60_000)?;
    let list = crate::follow::list(&c, &cfg, &w)?;
    let day = (day_start(beijing_day(T)), T + 1);
    let buy = (Side::Buy, U, true);
    let at = T - 100_000;
    // Meant to follow, and no order is kept.
    let f = chain_fill(&c, &m, 1, LEADER, buy, ("10", "5"), at)?;
    decided(&c, &m, &[f], LEADER, "BUY", (false, "BUY"), at)?;
    // The fill kept under this id is another account's.
    let f = chain_fill(&c, &m, 2, OTHER, buy, ("70", "35"), at)?;
    decided(&c, &m, &[f], LEADER, "BUY", (false, "被动买入"), at)?;
    // The market of this one is not in the ledger.
    let gone = chain_market(&c, "11", 60_000)?;
    let f = chain_fill(&c, &gone, 3, LEADER, buy, ("90", "45"), at)?;
    decided(&c, &gone, &[f], LEADER, "BUY", (false, "被动买入"), at)?;
    c.execute("DELETE FROM kv WHERE key='market_meta:11'", [])?;
    // One fill of a burst is missing: the rest is not counted as if it were all.
    let f = chain_fill(&c, &m, 4, LEADER, buy, ("30", "15"), at)?;
    let lost = format!("{}{}:9", crate::protocol::FILL_ID, "1".repeat(64));
    decided(&c, &m, &[f, lost], LEADER, "BUY", (false, "被动买入"), at)?;
    let rows = shares::shares(&c, &cfg, &list, day.0, day.1)?;
    assert_eq!(rows.len(), 1);
    let x = &rows[0];
    assert_eq!((x.buys, x.qty, x.cash, x.unread), (1, a("10"), a("5"), 3));
    assert_eq!(x.went, [("决定跟单但没有订单记录".to_owned(), a("10"), 1)]);
    // A sale of ours is no buy, and a fee in USDT comes on top of what a buy cost.
    let f = chain_fill(&c, &m, 5, LEADER, buy, ("40", "20"), at)?;
    let id = decided(&c, &m, &[f], LEADER, "BUY", (false, "BUY"), at)?;
    ours(&c, &m, 1, &id, "FILLED", ("2", "4"))?;
    order(
        &c,
        "9",
        2,
        LEADER,
        (Side::Sell, U),
        "FILLED",
        ("9", "9", "0"),
        T,
    )?;
    let mut i = Intent::by_hash(&c, "hash:9:1")?.unwrap();
    (i.fee_in_cash, i.filled.fee_asset) = (true, a("0.25"));
    c.execute(
        "UPDATE intents SET data=? WHERE hash='hash:9:1'",
        [serde_json::to_string(&i)?],
    )?;
    // An order of the day before belongs to that day, and one of that day to it alone.
    let before = day.0 - 1000;
    let f = chain_fill(&c, &m, 6, LEADER, buy, ("60", "30"), before)?;
    let id = decided(&c, &m, &[f], LEADER, "BUY", (false, "BUY"), before)?;
    ours(&c, &m, 3, &id, "FILLED", ("3", "6"))?;
    let rows = shares::shares(&c, &cfg, &list, day.0, day.1)?;
    let x = &rows[0];
    assert_eq!((x.orders, x.our_qty, x.our_cash), (1, a("4"), a("2.25")));
    assert_eq!((x.buys, x.qty), (2, a("50")));
    let rows = shares::shares(&c, &cfg, &list, day.0 - 86_400_000, day.0)?;
    let x = &rows[0];
    assert_eq!((x.orders, x.our_qty, x.our_cash), (1, a("6"), a("3")));
    assert_eq!((x.buys, x.qty, x.unread), (1, a("60"), 0));
    assert_eq!(x.went, [("已跟单成交".to_owned(), a("60"), 1)]);
    // An order whose result is not known yet still waits, like one that has not left.
    let f = chain_fill(&c, &m, 7, LEADER, buy, ("8", "4"), at)?;
    let id = decided(&c, &m, &[f], LEADER, "BUY", (false, "BUY"), at)?;
    ours(&c, &m, 4, &id, "UNKNOWN", ("0", "0"))?;
    let rows = shares::shares(&c, &cfg, &list, day.0, day.1)?;
    let waits = ("已下单，还没有结果".to_owned(), a("8"), 1);
    assert!(rows[0].went.contains(&waits), "{:?}", rows[0].went);
    assert_eq!((rows[0].orders, rows[0].waiting), (1, 1));
    // An account that only sold, and one whose only buy came after a reconnect, are in
    // no list, followed or not: there is nothing to set against anything.
    let seller = "0xbb00000000000000000000000000000000000000";
    let late = "0xcc00000000000000000000000000000000000000";
    let f = chain_fill(&c, &m, 8, seller, (Side::Sell, U, true), ("5", "2"), at)?;
    decided(&c, &m, &[f], seller, "SELL", (false, "无对应策略仓位"), at)?;
    let f = chain_fill(&c, &m, 9, late, buy, ("6", "3"), at)?;
    decided(&c, &m, &[f], late, "BUY", (true, "历史补账"), at)?;
    let mut more = list.clone();
    more.extend([seller.to_owned(), late.to_owned()]);
    db::put(&c, crate::follow::IN_FORCE, &more)?;
    let rows = shares::shares(&c, &cfg, &more, day.0, day.1)?;
    assert_eq!(rows.len(), 3);
    assert!(rows.iter().all(|x| x.follow));
    let names = Names::new(&Graph::load(&c, &w)?);
    assert_eq!(shares::review_lines(&rows, &names).len(), 1);
    let page = shares_page(&c, &cfg, &w, "", T)?;
    assert!(page.contains("\n【合计】1 个跟单对象："), "{page}");
    assert!(
        !page.contains("0xbb000000…") && !page.contains("0xcc000000…"),
        "{page}"
    );
    assert!(
        page.contains("\n另有 1 笔买入是断线重连后才补看到的"),
        "{page}"
    );
    // A fixed size above the most an order may be is cut to that, as when orders are made.
    assert!(page.contains("\n当前设置：每单固定 5 U，"), "{page}");
    let mut capped = cfg.clone();
    capped.max_order = a("3");
    let page = shares_page(&c, &capped, &w, "", T)?;
    assert!(page.contains("\n当前设置：每单固定 3 U，"), "{page}");

    // A day on which we bought after an account that was not seen buying: the order
    // makes up for shares that an earlier day left us short of.
    let (c, cfg, w) = ledger()?;
    let m = chain_market(&c, "9", 60_000)?;
    let made_up = "sync:9:wallet:U:1".to_owned();
    decided(
        &c,
        &m,
        std::slice::from_ref(&made_up),
        LEADER,
        "BUY",
        (false, "BUY"),
        at,
    )?;
    ours(&c, &m, 1, &made_up, "FILLED", ("1", "2"))?;
    // A ratio has nothing to be a part of where no buy of theirs was seen.
    let mut risk = crate::risk::Risk::of(&cfg);
    risk.ratio = a("0.01");
    db::put(&c, "risk", &risk)?;
    let page = shares_page(&c, &cfg, &w, "", T)?;
    assert!(
        page.contains("→ 我们买上 2 份（1 U，1 笔）；设置 1%（全局）\n"),
        "{page}"
    );
    assert!(!page.contains("照"), "{page}");
    c.execute("DELETE FROM kv WHERE key='risk'", [])?;
    db::put(&c, crate::follow::IN_FORCE, &crate::follow::List::new())?;
    let name = Names::new(&Graph::load(&c, &w)?).of(LEADER);
    let page = shares_page(&c, &cfg, &w, "", T)?;
    let expected = format!(
        "【跟单中】\n{name}：这一天没有实时看到对方买入\n→ 我们买上 2 份（1 U，1 笔）；设置 固定 5 U（全局固定）\n\n【合计】1 个跟单对象：这一天没有实时看到对方买入\n→ 我们买上 2 份（1 U，1 笔）\n\n当前设置："
    );
    assert!(page.contains(&expected), "{page}");
    assert!(
        !page.contains("仅观察") && !page.contains("去了哪"),
        "{page}"
    );
    let rows = shares::shares(&c, &cfg, &crate::follow::List::new(), day.0, day.1)?;
    let lines = shares::review_lines(&rows, &Names::new(&Graph::load(&c, &w)?));
    assert_eq!(lines, [format!("{name}：对方 0 份 → 我们 2 份")]);
    Ok(())
}

/// A day with many accounts stays one message: the largest buyers are named and the rest
/// are counted, and the sums are over all of them.
#[test]
fn the_share_check_names_the_largest_and_counts_the_rest() -> Result<()> {
    let (c, cfg, w) = ledger()?;
    let m = chain_market(&c, "9", 60_000)?;
    let wallet = |n: u64| format!("0x{n:02x}{}", "0".repeat(38));
    let followed: crate::follow::List = (1..=14).map(wallet).collect();
    db::put(&c, crate::follow::IN_FORCE, &followed)?;
    let buy = (Side::Buy, U, true);
    let at = T - 100_000;
    // Each buys ten shares more than the one before, at half a USDT a share. The first
    // seven that are followed were held back for seven reasons, to have more than fit.
    let reasons = [
        "被动买入",
        "目标双边持仓",
        "仅观察",
        "未首次跨线",
        "等待同向确认",
        "资金或风控限额",
        "冻结",
    ];
    for n in 1..=21u64 {
        let qty = (n * 10).to_string();
        let cash = (n * 5).to_string();
        let f = chain_fill(&c, &m, n, &wallet(n), buy, (&qty, &cash), at)?;
        let reason = reasons[(n as usize - 1) % reasons.len()];
        decided(&c, &m, &[f], &wallet(n), "BUY", (false, reason), at)?;
    }
    let page = shares_page(&c, &cfg, &w, "", T)?;
    let part = |from: &str, to: &str| -> String {
        let start = page.find(from).unwrap();
        let end = start + page[start..].find(to).unwrap();
        page[start..end].to_owned()
    };
    // The largest of the followed first, twelve of them, and the two smallest counted.
    let mine = part("【跟单中】", "【合计】");
    let named: Vec<&str> = mine
        .lines()
        .filter_map(|l| l.split_once("：对方买 "))
        .map(|x| x.0)
        .collect();
    let expected: Vec<String> = (3..=14)
        .rev()
        .map(|n| format!("0x{n:02x}000000…"))
        .collect();
    assert_eq!(named, expected);
    assert!(mine.ends_with("\n\n… 还有 2 个跟单对象\n\n"), "{mine}");
    // 10 + 20 + … + 140 shares, at half a USDT each.
    assert!(
        page.contains("【合计】14 个跟单对象：对方买 1050 份（525 U，14 笔）\n→ 我们没有买上\n"),
        "{page}"
    );
    // Seven reasons, each on a line of its own: eight fit before the rest is summed.
    let went = part("【对方的份额去了哪】", "【仅观察】");
    assert_eq!(went.trim_end().lines().count(), 1 + 7, "{went}");
    assert!(!went.contains("其他"), "{went}");
    // Those only watched: five named, the largest first, and two counted.
    let watched = part("【仅观察】", "当前设置：");
    let named: Vec<&str> = watched
        .lines()
        .filter_map(|l| l.split_once("：对方买 "))
        .map(|x| x.0)
        .collect();
    let expected: Vec<String> = (17..=21)
        .rev()
        .map(|n| format!("0x{n:02x}000000…"))
        .collect();
    assert_eq!(named, expected);
    assert!(watched.ends_with("\n… 还有 2 个\n\n"), "{watched}");
    // The review names six and counts eight, and leaves out those only watched.
    let rows = shares::shares(&c, &cfg, &followed, day_start(beijing_day(T)), T + 1)?;
    assert_eq!(rows.len(), 21);
    let lines = shares::review_lines(&rows, &Names::new(&Graph::load(&c, &w)?));
    assert_eq!(lines.len(), 7);
    assert_eq!(lines[0], "0x0e000000…：对方 140 份 → 我们 0 份");
    assert_eq!(lines[5], "0x09000000…：对方 90 份 → 我们 0 份");
    assert_eq!(lines[6], "… 还有 8 个跟单对象");
    // What the ratios come to is summed over all fourteen, each at its own ratio, also
    // over the two that are not named: 1% of 910 shares and 10% of the 140 of the largest.
    let mut risk = crate::risk::Risk::of(&cfg);
    risk.ratio = a("0.01");
    db::put(&c, "risk", &risk)?;
    let sum = |rules: &[(u64, crate::risk::WalletRule)]| -> Result<String> {
        let rules: BTreeMap<String, _> = rules.iter().map(|x| (wallet(x.0), x.1.clone())).collect();
        db::put(&c, "wallet_rules", &rules)?;
        let page = shares_page(&c, &cfg, &w, "", T)?;
        let start = page.find("【合计】").unwrap();
        Ok(page[start..].lines().nth(1).unwrap().to_owned())
    };
    assert_eq!(sum(&[])?, "→ 我们没有买上；照各自的比例约 10.5 份");
    let tenth = crate::risk::WalletRule {
        ratio: Some(a("0.1")),
        ..Default::default()
    };
    assert_eq!(
        sum(&[(14, tenth.clone())])?,
        "→ 我们没有买上；照各自的比例约 23.1 份"
    );
    // One of them with a fixed amount, wherever it stands, and there is no such sum.
    let fixed = crate::risk::WalletRule {
        fixed: Some(a("3")),
        ..Default::default()
    };
    for n in [1, 7, 14] {
        assert_eq!(sum(&[(n, fixed.clone())])?, "→ 我们没有买上", "{n}");
    }
    assert_eq!(sum(&[(1, fixed.clone()), (14, tenth)])?, "→ 我们没有买上");
    // An account that is only watched has no part in it.
    assert_eq!(
        sum(&[(21, fixed)])?,
        "→ 我们没有买上；照各自的比例约 10.5 份"
    );
    // One account with more ways than are listed: the rest is one sum, in its own line
    // and in the list for all accounts.
    let (c, cfg, w) = ledger()?;
    let m = chain_market(&c, "9", 60_000)?;
    let more = ["已暂停开仓", "临近收盘", "买入信号过期"];
    for (n, reason) in reasons.iter().chain(&more).enumerate() {
        let qty = ((n + 1) * 10).to_string();
        let f = chain_fill(&c, &m, n as u64 + 1, LEADER, buy, (&qty, "1"), at)?;
        decided(&c, &m, &[f], LEADER, "BUY", (false, reason), at)?;
    }
    let page = shares_page(&c, &cfg, &w, "", T)?;
    let line = page
        .lines()
        .find(|l| l.starts_with("对方的份额去向："))
        .unwrap();
    // 100, 90, 80 and 70 shares are named, and 60 + 50 + 40 + 30 + 20 + 10 are the rest.
    assert_eq!(line.matches(" 份").count(), 5, "{line}");
    assert!(line.contains("买入信号过期 100 份、"), "{line}");
    assert!(line.ends_with("、其他 210 份"), "{line}");
    // Of all 550 shares, eight ways are named with their part, and 20 + 10 are the rest.
    let start = page.find("【对方的份额去了哪】").unwrap();
    let all: Vec<&str> = page[start..].lines().skip(1).take(9).collect();
    assert_eq!(all[0], "买入信号过期 100 份（18.18%，1 笔）", "{page}");
    assert!(all[7].ends_with(" 30 份（5.45%，1 笔）"), "{page}");
    assert_eq!(all[8], "其他 30 份", "{page}");
    assert_eq!(page[start..].lines().nth(10), Some(""), "{page}");
    Ok(())
}

/// Shares of a percentage read the way people say them.
#[test]
fn a_share_of_theirs_reads_as_a_percentage() -> Result<()> {
    let (c, cfg, w) = ledger()?;
    let m = chain_market(&c, "9", 60_000)?;
    let list = crate::follow::list(&c, &cfg, &w)?;
    let buy = (Side::Buy, U, true);
    let at = T - 100_000;
    // One share in a hundred thousand, then exactly one in a hundred, then all of them,
    // and two in three, which is rounded to the nearer hundredth.
    for (n, theirs, mine, shown) in [
        (1u64, "100000", "1", "不到 0.01%"),
        (2, "200", "2", "1%"),
        (3, "8", "8", "100%"),
        (4, "3", "2", "66.67%"),
    ] {
        c.execute_batch("DELETE FROM decisions; DELETE FROM intents; DELETE FROM timings;")?;
        let f = chain_fill(&c, &m, n, LEADER, buy, (theirs, "1"), at)?;
        let id = decided(&c, &m, &[f], LEADER, "BUY", (false, "BUY"), at)?;
        ours(&c, &m, 1, &id, "FILLED", ("1", mine))?;
        let rows = shares::shares(&c, &cfg, &list, day_start(beijing_day(T)), T + 1)?;
        let names = Names::new(&Graph::load(&c, &w)?);
        let lines = shares::review_lines(&rows, &names);
        assert_eq!(lines.len(), 1);
        assert!(
            lines[0].ends_with(&format!("→ 我们 {mine} 份（{shown}）")),
            "{lines:?}"
        );
    }
    Ok(())
}

/// What the bot saw of the book when a buy went by because of it, the way the engine
/// keeps it with the decision.
fn book_seen(
    c: &Connection,
    id: &str,
    code: &str,
    (ask, limit): (Option<&str>, Option<&str>),
) -> Result<()> {
    let seen = crate::engine::DecisionDiag {
        cause_code: code.into(),
        cause_cn: "盘口".into(),
        best_ask: ask.map(a),
        strict_limit: limit.map(a),
        recorded_ms: T,
        ..Default::default()
    };
    db::put(c, &format!("diag:{id}"), &seen)
}

/// An account on Polymarket that is only watched is on a list, like a wallet on Predict that
/// is. One that was taken off is of the past. Either is shown by its address.
#[test]
fn what_went_by_names_a_watched_account_on_polymarket_as_one() -> Result<()> {
    use crate::{follow::By, poly};
    let (c, cfg, w) = ledger()?;
    let who = "0x00000000000000000000000000000000000b0b01";
    let list = [crate::follow::Item {
        address: who.into(),
        follow: false,
        name: "Watched".into(),
    }];
    let saved = |remove: bool| {
        let p = poly::preview(&c, &cfg, &list, remove, T)?;
        poly::change(&c, &cfg, &list, remove, By::Web, T, &p.revision)
    };
    saved(false)?;
    // It stays known by a round that followed it once.
    market(&c, "9", 600_000)?;
    let (of, got) = ((Side::Buy, U), ("5", "10", "0"));
    order(&c, "9", 1, &poly::id(who), of, "FILLED", got, T - 800_000)?;
    for (role, remove) in [("仅观察", true), ("历史账号", false)] {
        let page = missed_page(&c, &cfg, &w, &poly::id(who), T)?;
        let line = format!("\n钱包：{who}\n状态：{role}（不在跟单名单）\n");
        assert!(page.contains(&line), "{line}: {page}");
        if remove {
            saved(true)?;
        }
    }
    Ok(())
}

/// Where the chase is the tighter limit, it gives its name to the reason of an ask that is
/// over the highest price as well. No wider chase reaches that one, so it is counted with
/// the asks over that price, and it is the highest price the account had then that counts.
#[test]
fn an_ask_past_the_highest_price_is_not_put_down_to_the_chase() -> Result<()> {
    let (c, mut cfg, w) = ledger()?;
    let m = chain_market(&c, "9", 60_000)?;
    let at = T - 200_000;
    // The shares, the first ask, and the highest price the engine wrote down.
    let cases = [
        ("1", "0.95", Some("0.95")),
        ("2", "0.950000000000000001", Some("0.95")),
        ("4", "0.95", Some("0.8")),
        // From before the engine wrote it down.
        ("8", "0.97", None),
    ];
    for (n, (qty, ask, most)) in cases.into_iter().enumerate() {
        let (n, at) = (n as u64 + 1, at + n as i64);
        let f = chain_fill(&c, &m, n, LEADER, (Side::Buy, U, true), (qty, "0.4"), at)?;
        let id = decided(
            &c,
            &m,
            &[f],
            LEADER,
            "BUY",
            (false, "深度、限价或起订量"),
            at,
        )?;
        let seen = crate::engine::DecisionDiag {
            cause_code: "BEST_ASK_OVER_CHASE_LIMIT".into(),
            best_ask: Some(a(ask)),
            strict_limit: Some(a("0.51")),
            max_price: most.map(a),
            recorded_ms: T,
            ..Default::default()
        };
        db::put(&c, &format!("diag:{id}"), &seen)?;
    }
    let list = crate::follow::list(&c, &cfg, &w)?;
    let rows = shares::shares(&c, &cfg, &list, day_start(beijing_day(T)), T + 1)?;
    let gaps = &rows[0].gaps;
    assert_eq!((gaps[3], gaps[4]), ((a("9"), 2), (a("6"), 2)));
    // A chase of half a cent is told as that, not as none.
    cfg.chase = a("0.005");
    let page = shares_page(&c, &cfg, &w, "", T)?;
    assert!(page.contains("追价（现在最多加 0.005）"), "{page}");
    // One that was set while running counts, not the file's.
    let set = crate::risk::Risk {
        chase: Some(a("0.15")),
        ..crate::risk::Risk::of(&cfg)
    };
    db::put(&c, "risk", &set)?;
    let page = shares_page(&c, &cfg, &w, "", T)?;
    assert!(page.contains("追价（现在最多加 0.15）"), "{page}");
    Ok(())
}

/// A buy that went by because of the book says little by its reason: an ask a tick above
/// our limit and an ask forty cents above it are the same line. 份额核对 sorts those buys
/// by how far the first ask stood above the limit, which is what a wider chase or a short
/// wait would have had to make up.
#[test]
fn the_share_check_says_how_far_the_book_was_from_our_limit() -> Result<()> {
    let (c, cfg, w) = ledger()?;
    let m = chain_market(&c, "9", 60_000)?;
    let at = T - 200_000;
    let n = std::cell::Cell::new(0u64);
    // A fill of `qty` shares at half a dollar, and the decision that let it go by.
    let went_by = |wallet: &str, side: Side, qty: &str, why: (bool, &str), at: i64| {
        n.set(n.get() + 1);
        let cash = a(qty).cost(a("0.5"))?.to_string();
        let f = chain_fill(&c, &m, n.get(), wallet, (side, U, true), (qty, &cash), at)?;
        let side = if side == Side::Buy { "BUY" } else { "SELL" };
        decided(&c, &m, &[f], wallet, side, why, at)
    };
    const BOOK: &str = "深度、限价或起订量";
    const OVER: &str = "BEST_ASK_OVER_CHASE_LIMIT";
    // The shares of a buy, what the bot noted of the book, and which line it belongs to.
    // The limit is 0.51 but for the one that the highest price stopped.
    let cases: [(&str, &str, Option<&str>, &str, usize); 14] = [
        ("100", OVER, Some("0.515"), "0.51", 0),
        // A cent above, to the last digit, is still within a cent.
        ("10", OVER, Some("0.52"), "0.51", 0),
        ("20", OVER, Some("0.520000000000000001"), "0.51", 1),
        ("30", OVER, Some("0.54"), "0.51", 1),
        ("40", OVER, Some("0.540000000000000001"), "0.51", 2),
        ("5", OVER, Some("0.56"), "0.51", 2),
        ("7", OVER, Some("0.560000000000000001"), "0.51", 3),
        ("1000", OVER, Some("0.91"), "0.51", 3),
        // The price they paid was cut by a digit: an ask a hair above the limit.
        (
            "3",
            "PRICE_PRECISION_BOUNDARY",
            Some("0.510000000000000001"),
            "0.51",
            0,
        ),
        // No chase reaches past the highest price a buy may have.
        ("60", "BEST_ASK_OVER_MAX_PRICE", Some("0.97"), "0.95", 4),
        // Asks within the limit that were too few, and an ask right at the limit.
        ("70", "INSUFFICIENT_DEPTH", Some("0.5"), "0.51", 5),
        ("8", "BELOW_MIN_VALUE", Some("0.51"), "0.51", 5),
        ("80", "EMPTY_BOOK", None, "0.51", 6),
        // No ask is noted, and the book was not empty: nothing can be said.
        ("2", "ZERO_FILLABLE_QTY", None, "0.51", 7),
    ];
    for (i, (qty, code, ask, limit, _)) in cases.iter().enumerate() {
        let id = went_by(LEADER, Side::Buy, qty, (false, BOOK), at + i as i64)?;
        book_seen(&c, &id, code, (*ask, Some(limit)))?;
    }
    // Nothing is kept of the book, what is kept cannot be read, or it names no limit.
    went_by(LEADER, Side::Buy, "90", (false, BOOK), at + 100)?;
    let id = went_by(LEADER, Side::Buy, "9", (false, BOOK), at + 101)?;
    db::put(&c, &format!("diag:{id}"), &json!({"best_ask": "0.9"}))?;
    let id = went_by(LEADER, Side::Buy, "4", (false, BOOK), at + 102)?;
    book_seen(&c, &id, OVER, (Some("0.9"), None))?;
    // An order of ours that would be too small is turned down with the asks within the
    // limit, and the engine writes no price down for it.
    for (i, (qty, code)) in [("6", "BELOW_MIN_VALUE"), ("11", "BELOW_MIN_QTY")]
        .iter()
        .enumerate()
    {
        let id = went_by(LEADER, Side::Buy, qty, (false, BOOK), at + 110 + i as i64)?;
        book_seen(&c, &id, code, (None, None))?;
    }
    // None of these is such a buy. The price came back while the bot waited and an order
    // followed, which got shares or got none;
    let id = went_by(LEADER, Side::Buy, "500", (false, BOOK), at + 200)?;
    book_seen(&c, &id, OVER, (Some("0.9"), Some("0.51")))?;
    ours(&c, &m, 1, &id, "FILLED", ("1", "2"))?;
    let id = went_by(LEADER, Side::Buy, "50", (false, BOOK), at + 201)?;
    book_seen(&c, &id, OVER, (Some("0.9"), Some("0.51")))?;
    ours(&c, &m, 2, &id, "CANCELLED", ("0", "0"))?;
    // a buy that went by for another reason, a sale, and a buy seen after a reconnect.
    let id = went_by(LEADER, Side::Buy, "600", (false, "被动买入"), at + 300)?;
    book_seen(&c, &id, OVER, (Some("0.9"), Some("0.51")))?;
    let id = went_by(LEADER, Side::Sell, "33", (false, BOOK), at + 301)?;
    book_seen(&c, &id, OVER, (Some("0.9"), Some("0.51")))?;
    let id = went_by(LEADER, Side::Buy, "44", (true, BOOK), at + 302)?;
    book_seen(&c, &id, OVER, (Some("0.9"), Some("0.51")))?;
    // A small buy that is kept to be put together with later ones has a short name.
    went_by(LEADER, Side::Buy, "12", (false, "小额暂存待合并"), at + 303)?;
    // An account that is only watched, and the day before.
    let id = went_by(OTHER, Side::Buy, "700", (false, BOOK), at + 400)?;
    book_seen(&c, &id, OVER, (Some("0.515"), Some("0.51")))?;
    let before = day_start(beijing_day(T)) - 1000;
    let id = went_by(LEADER, Side::Buy, "900", (false, BOOK), before)?;
    book_seen(&c, &id, OVER, (Some("0.53"), Some("0.51")))?;

    let list = crate::follow::list(&c, &cfg, &w)?;
    let rows = shares::shares(&c, &cfg, &list, day_start(beijing_day(T)), T + 1)?;
    assert_eq!(rows.len(), 2);
    let gaps = |list: [(&str, usize); 8]| list.map(|(qty, n)| (a(qty), n));
    assert_eq!((rows[0].wallet.as_str(), rows[0].follow), (LEADER, true));
    assert_eq!(
        rows[0].gaps,
        gaps([
            ("113", 3),
            ("50", 2),
            ("45", 2),
            ("1007", 2),
            ("60", 1),
            ("95", 4),
            ("80", 1),
            ("105", 4),
        ])
    );
    // They add up to the line of the reason itself.
    let book = rows[0].went.iter().find(|x| x.0 == "盘口深度不够或超限价");
    assert_eq!(book.map(|x| (x.1, x.2)), Some((a("1555"), 19)));
    assert!(
        rows[0]
            .went
            .contains(&("小额暂存（不到起订额，等合并）".to_owned(), a("12"), 1)),
        "{:?}",
        rows[0].went
    );
    assert_eq!((rows[1].wallet.as_str(), rows[1].follow), (OTHER, false));
    assert_eq!(rows[1].gaps[0], (a("700"), 1));
    assert_eq!(rows[1].gaps[1..], gaps([("0", 0); 8])[1..]);

    let page = shares_page(&c, &cfg, &w, "", T)?;
    let said = "限价是对方均价加追价（现在最多加 0.01）。差得不多的，短等（/wait）有机会等到；差得多的，是价格已经被买上去了。卖一够得着，也不等于整笔都能买到。";
    let block = format!(
        "
小额暂存（不到起订额，等合并） 12 份（0.44%，1 笔）

【“盘口深度不够或超限价”差多少】
19 笔（1555 份），当时最便宜的卖单（卖一）和我们的限价比：
高 0.01 以内：113 份（7.27%，3 笔）
高 0.01 到 0.03：50 份（3.22%，2 笔）
高 0.03 到 0.05：45 份（2.89%，2 笔）
高 0.05 以上：1007 份（64.76%，2 笔）
高过最高买价：60 份（3.86%，1 笔）
没超限价，但限价内数量不够或不到起订额：95 份（6.11%，4 笔）
盘口没有卖单：80 份（5.14%，1 笔）
没有留下当时的盘口：105 份（6.75%，4 笔）
{said}

【仅观察】没有加入跟单，所以不买
"
    );
    assert!(page.contains(&block), "{page}");
    assert!(
        page.contains("\n盘口深度不够或超限价 1555 份（57.23%，19 笔）\n"),
        "{page}"
    );
    // A chase that is also held to a part of their price says so.
    let mut risk = crate::risk::Risk::of(&cfg);
    risk.max_chase_pct = a("0.05");
    db::put(&c, "risk", &risk)?;
    let page = shares_page(&c, &cfg, &w, "", T)?;
    assert!(
        page.contains("\n限价是对方均价加追价（现在最多加 0.01，且不超过均价的 5%）。差得不多的，"),
        "{page}"
    );
    // Their resting buys are not followed, and the line of the settings leaves it at
    // the name of the reason. Once they are, it says so, and that the shares under that
    // reason are from before: the page would read as if the setting had not taken.
    let set = "\n当前设置：每单固定 5 U，单个市场最多 10 U";
    assert!(page.contains(&format!("{set}。\n")), "{page}");
    risk.follow_maker_buys = true;
    db::put(&c, "risk", &risk)?;
    let page = shares_page(&c, &cfg, &w, "", T)?;
    assert!(
        page.contains(&format!(
            "{set}；对方的挂单成交也跟（上面“挂单被吃（只跟主动买）”的是开启之前的）。\n"
        )),
        "{page}"
    );
    // The day before has no such buy, so there is nothing to put right.
    let page = shares_page(&c, &cfg, &w, "昨天", T)?;
    assert!(
        page.contains(&format!("{set}；对方的挂单成交也跟。\n")),
        "{page}"
    );
    c.execute("DELETE FROM kv WHERE key='risk'", [])?;
    // The day before has its one buy, two cents off.
    let page = shares_page(&c, &cfg, &w, "昨天", T)?;
    assert!(
        page.contains(&format!(
            "\n\n【“盘口深度不够或超限价”差多少】\n1 笔（900 份），当时最便宜的卖单（卖一）和我们的限价比：\n高 0.01 到 0.03：900 份（100%，1 笔）\n{said}\n\n当前设置："
        )),
        "{page}"
    );
    // A buy the book is kept for is enough for the lines to be there; with none kept, as
    // after a week, there is nothing to tell them apart by and nothing is said.
    c.execute(
        "DELETE FROM kv WHERE key>'diag:' AND key<'diag;' AND value NOT LIKE '%EMPTY_BOOK%'",
        [],
    )?;
    let page = shares_page(&c, &cfg, &w, "", T)?;
    assert!(
        page.contains(
            "\n19 笔（1555 份），当时最便宜的卖单（卖一）和我们的限价比：\n盘口没有卖单：80 份（5.14%，1 笔）\n没有留下当时的盘口：1475 份（94.86%，18 笔）\n限价是"
        ),
        "{page}"
    );
    c.execute("DELETE FROM kv WHERE key>'diag:' AND key<'diag;'", [])?;
    let page = shares_page(&c, &cfg, &w, "", T)?;
    assert!(
        !page.contains("差多少") && !page.contains("限价是"),
        "{page}"
    );
    assert!(
        page.contains("\n盘口深度不够或超限价 1555 份（57.23%，19 笔）\n"),
        "{page}"
    );
    // The page of missed buys names the small buy the same way.
    c.execute_batch("DELETE FROM decisions; DELETE FROM intents; DELETE FROM timings;")?;
    went_by(LEADER, Side::Buy, "12", (false, "小额暂存待合并"), at)?;
    let missed = missed_page(&c, &cfg, &w, "", T)?;
    assert!(
        missed.contains("1 笔买入 0 跟单（小额暂存（不到起订额，等合并） 1 笔）"),
        "{missed}"
    );
    Ok(())
}

#[test]
fn missed_buys_appear_in_review_page_and_console_view() -> Result<()> {
    let (c, cfg, w) = ledger()?;
    market(&c, "51", 120_000)?;
    market(&c, "52", 60_000)?;
    // Unfilled cancelled BUY order with reference price and limit.
    let source = "fill:51:1";
    let mut i = Intent {
        id: "cluster:51:1".into(),
        hash: "hash:51:1".into(),
        market: "51".into(),
        source: source.into(),
        leader: LEADER.into(),
        dir: U,
        side: Side::Buy,
        seq: 1,
        target_qty: ZERO,
        requested: a("50"),
        limit: a("0.73"),
        vwap: a("0.72"),
        slippage: String::new(),
        expected: Quote::default(),
        shares: None,
        fee_in_cash: false,
        fee_hold: ZERO,
        sizing: None,
        target_cash: None,
        shrunk: false,
        waited_ms: None,
        pre_buy_shares: ZERO,
        is_add: false,
        requote_attempt: 0,
        part_by_design: false,
        written_off: None,
        terminal_reason: None,
        submit_book: None,
        exec_timing: None,
        source_order_hash: None,
        raw_venue_status: None,
        error_code: None,
        error_message: None,
        cancel_source: None,
        same_order_partial: false,
        net_desired_qty: None,
        net_planned_delta: None,
        net_catchup_shares: ZERO,
        net_catchup_lots: Vec::new(),
        chase_refs: Vec::new(),
        ioc: false,
        net_clears_small_accum: false,
        global_ratio: None,
        wallet_ratio: None,
        effective_ratio: None,
        ratio_source: None,
        risk_version_used: 0,
        net_target_before: None,
        net_target_after: None,
        net_our_before: None,
        net_limit_reason: None,
        net_round_id: None,
        signal_time_ms: 0,
        signal: None,
        status: crate::orders::Status::Cancelled,
        filled: Receipt::default(),
    };
    c.execute(
        "INSERT INTO intents VALUES(?,?,?,?,?,?)",
        params![
            i.id,
            i.hash,
            i.market,
            "CANCELLED",
            i.source,
            serde_json::to_string(&i)?
        ],
    )?;
    c.execute(
        "INSERT INTO decisions VALUES(?,?,?,'BUY','U',?,?,?,0,'BUY',40,100000,NULL,?)",
        params![
            source,
            "51",
            LEADER,
            T - 100_000,
            T - 99_800,
            T - 99_700,
            i.hash
        ],
    )?;
    // Also a FAILED BUY intent in market 52.
    i.id = "cluster:52:1".into();
    i.hash = "hash:52:1".into();
    i.market = "52".into();
    i.source = "fill:52:1".into();
    i.leader = OTHER.into();
    i.dir = D;
    i.status = crate::orders::Status::Failed;
    c.execute(
        "INSERT INTO intents VALUES(?,?,?,?,?,?)",
        params![
            i.id,
            i.hash,
            i.market,
            "FAILED",
            i.source,
            serde_json::to_string(&i)?
        ],
    )?;
    c.execute(
        "INSERT INTO decisions VALUES(?,?,?,'BUY','D',?,?,?,0,'BUY',40,100000,NULL,?)",
        params![
            i.source,
            "52",
            OTHER,
            T - 50_000,
            T - 49_800,
            T - 49_700,
            i.hash
        ],
    )?;
    // Actionable skipped BUY signals (2 depth misses + 3 frozen fills) plus routine noise.
    skipped(&c, 1, "深度、限价或起订量", T - 30_000)?;
    skipped(&c, 2, "深度、限价或起订量", T - 20_000)?;
    for n in 3..6 {
        skipped(&c, n, "冻结", T - 10_000 + i64::from(n) * 100)?;
    }
    skipped(&c, 10, "未首次跨线", T - 5_000)?;
    skipped(&c, 11, "被动买入", T - 4_000)?;
    skipped(&c, 12, "仅观察", T - 3_000)?;
    // None of these filled, so PnL rounds stay empty.
    assert!(rounds(&c, None)?.is_empty());
    let name = Names::new(&Graph::load(&c, &w)?).of(LEADER);
    let s = page(&c, &cfg, &w, T)?;
    for expected in [
        "今天未买上（4 处，新的在上）：".to_owned(),
        format!("市场 51（22:25–22:30）· 跟随 {name} 买涨 → 已下单但未成交，已作废（对方均价 0.72，限价 0.73）"),
        "市场 52（22:26–22:31）· 跟随 0x00000000… 买跌 → 已下单但失败，未成交（对方均价 0.72，限价 0.73）".to_owned(),
        format!("跟随 {name} 买涨 → 盘口深度不够、价格超过限价或不到起订量（2 笔）"),
        format!("跟随 {name} 买涨 → 紧急停止、链重组、市场冻结或这一场有未完成订单（3 笔）"),
    ] {
        assert!(s.contains(&expected), "{expected}\n{s}");
    }
    // Routine skips appear in the aggregate summary, not in the missed-buy list.
    let missed_block = s
        .split("今天未买上")
        .nth(1)
        .unwrap()
        .split("今天跟踪市场里的实时成交")
        .next()
        .unwrap();
    assert!(!missed_block.contains("被动") && !missed_block.contains("不到 500 U"));
    let v = view(&c, &cfg, &w, None, T)?;
    assert_eq!(v["missed_total"], 4);
    let rows = v["missed"].as_array().unwrap();
    assert_eq!(rows.len(), 4);
    assert_eq!(rows[0]["kind"], "skip");
    assert_eq!(rows[0]["count"], 3);
    assert_eq!(rows[1]["count"], 2);
    assert_eq!(rows[2]["kind"], "order");
    assert_eq!(rows[2]["market"], "52");
    assert_eq!(rows[3]["kind"], "order");
    assert_eq!(rows[3]["leader_price"], "0.72");
    assert_eq!(rows[3]["limit"], "0.73");
    Ok(())
}

/// 未买上 names the check that held an order back: without the sentence around it, which
/// the order's state has said already, and without the code kept for the program.
/// A buy that one of the limits turned away counts as held back by them: by the wallet's
/// own limit on what its positions cost as well, and when the amount came out as nothing.
/// It does with the cause the engine keeps beside the decision, and without it.
#[test]
fn a_buy_that_a_limit_turned_away_counts_as_held_back_by_the_limits() -> Result<()> {
    let (c, cfg, w) = ledger()?;
    market(&c, "5263346", 120_000)?;
    let reasons = [
        ("单笔金额超限", "MAX_ORDER_CAP"),
        (crate::orders::WALLET_OPEN_FULL, "WALLET_MAX_OPEN_COST"),
        ("下单金额为 0", "ZERO_BUDGET"),
        ("被动买入", ""),
    ];
    for (n, (reason, _)) in reasons.iter().enumerate() {
        skipped(&c, n as u32, reason, T - 60_000 - n as i64)?;
    }
    let held = || -> Result<Value> {
        let v = view(&c, &cfg, &w, None, T)?;
        Ok(v["missed_summary_buckets"]["risk_blocked"].clone())
    };
    assert_eq!(held()?, 3);
    for (n, (_, code)) in reasons.iter().enumerate().filter(|x| !x.1.1.is_empty()) {
        let diag = crate::engine::DecisionDiag {
            cause_code: (*code).to_owned(),
            ..Default::default()
        };
        db::put(&c, &format!("diag:skip:{n}"), &diag)?;
    }
    assert_eq!(held()?, 3);
    Ok(())
}

#[test]
fn a_buy_the_bot_held_back_names_the_check_in_the_review() -> Result<()> {
    let (c, cfg, w) = ledger()?;
    market(&c, "51", 120_000)?;
    let buy = (Side::Buy, U);
    let none = ("0", "0", "0");
    let why = "卖一 0.62 已高于限价 0.58";
    let (before, after) = crate::orders::UNSIGNED;
    let held = |n: u32, text: String| -> Result<()> {
        order(&c, "51", n, LEADER, buy, "CANCELLED", none, T - 60_000)?;
        let hash = format!("hash:51:{n}");
        let void = Some("VOID_BEFORE_SEND".to_owned());
        Intent::update_meta(&c, &hash, void, None, None)?;
        let source = Some("PREFLIGHT".to_owned());
        Intent::update_lifecycle(&c, &hash, None, None, Some(text), source)
    };
    held(1, format!("{before}{why}{after}"))?;
    let s = page(&c, &cfg, &w, T)?;
    assert!(s.contains(&format!("没有发出：{why}")), "{s}");
    assert!(!s.contains("PREFLIGHT") && !s.contains("未提交订单"), "{s}");
    let v = view(&c, &cfg, &w, None, T)?;
    assert_eq!(v["missed"][0]["detail"], format!("没有发出：{why}"));
    // One that was stopped when the order loop took it reads the same way.
    c.execute_batch("DELETE FROM decisions; DELETE FROM intents; DELETE FROM timings;")?;
    held(2, format!("已暂停开仓{}", crate::orders::UNTAKEN))?;
    let s = page(&c, &cfg, &w, T)?;
    assert!(s.contains("没有发出：已暂停开仓"), "{s}");
    assert!(!s.contains("提交前已作废"), "{s}");
    // What the venue answered about an order it cancelled is not a check of the bot's.
    c.execute_batch("DELETE FROM decisions; DELETE FROM intents; DELETE FROM timings;")?;
    order(&c, "51", 3, LEADER, buy, "CANCELLED", none, T - 60_000)?;
    let (code, said) = (Some("E42".to_owned()), Some("平台说不行".to_owned()));
    let source = Some("EXCHANGE".to_owned());
    Intent::update_lifecycle(&c, "hash:51:3", None, code, said, source)?;
    let s = page(&c, &cfg, &w, T)?;
    assert!(s.contains("来源 EXCHANGE｜错误 E42：平台说不行"), "{s}");
    assert!(!s.contains("没有发出"), "{s}");
    Ok(())
}

#[test]
fn manual_pause_is_not_double_counted_and_stopped_bot_is_reported() -> Result<()> {
    let (c, cfg, w) = ledger()?;
    // Simulate four console control actions: Pause, Resume, Emergency, Resume.
    // The web console writes both a `control:Pause:...` alert and an `audit` control row.
    db::emit(
        &c,
        "control:Pause:1",
        "暂停新开仓",
        T - 400_000,
        "网页控制台手动暂停开仓",
    )?;
    for (ago, what) in [
        (400_000, "Pause"),
        (300_000, "Resume"),
        (200_000, "Emergency"),
        (100_000, "Resume"),
    ] {
        c.execute(
            "INSERT INTO audit(time_ms,kind,data) VALUES(?,'control',?)",
            params![T - ago, format!("\"{what}\"")],
        )?;
    }
    // An automatic bot pause (without `control:` prefix) still counts.
    let v = view(&c, &cfg, &w, None, T)?;
    assert_eq!(v["controls_total"], 4);
    let s = page(&c, &cfg, &w, T)?;
    assert!(s.contains("今天暂停和恢复 4 次："), "{s}");

    // Stopped daemon (`heartbeat = 0`) must NOT report "开仓正常".
    db::put(&c, "started", &(T - 500_000))?;
    db::put(&c, "heartbeat", &0_i64)?;
    let stopped = page(&c, &cfg, &w, T)?;
    assert!(stopped.contains("程序已停止运行"), "{stopped}");
    assert!(!stopped.contains("【现在】开仓正常"), "{stopped}");
    let v = view(&c, &cfg, &w, None, T)?;
    assert!(
        v["now"]
            .as_array()
            .unwrap()
            .iter()
            .any(|x| x.as_str().unwrap_or("").contains("程序已停止运行"))
    );

    // Stale heartbeat (process hung/crashed) also warns instead of reporting normal.
    db::put(&c, "heartbeat", &(T - 60_000))?;
    let stale = page(&c, &cfg, &w, T)?;
    assert!(stale.contains("程序心跳已中断"), "{stale}");
    assert!(!stale.contains("【现在】开仓正常"), "{stale}");

    // Fresh heartbeat restores "开仓正常".
    db::put(&c, "heartbeat", &(T - 2_000))?;
    let live = page(&c, &cfg, &w, T)?;
    assert!(live.contains("【现在】开仓正常"), "{live}");
    Ok(())
}

#[test]
fn a_pause_for_an_order_without_a_result_is_told_with_how_it_ends_and_that_it_ended() -> Result<()>
{
    let (c, cfg, w) = ledger()?;
    db::put(&c, "live", &true)?;
    let t = crate::units::now();
    order(
        &c,
        "71",
        1,
        LEADER,
        (Side::Buy, U),
        "UNKNOWN",
        ("0", "0", "0"),
        t - 60_000,
    )?;
    let pause = crate::orders::unsettled_key("hash:71:1");
    db::pause(
        &c,
        &pause,
        "订单结果不明：交易所说成交 10 份，链上确认 0 份\n市场 71，策略订单 hash:71:1，禁止重复提交",
    )?;
    let by_itself = "仍会跟随减仓，订单结果确认后，如果是全部成交或没有成交，会自动恢复开仓。";
    let s = page(&c, &cfg, &w, crate::units::now())?;
    assert!(
        s.lines()
            .any(|l| l.contains("开仓已暂停：订单结果不明：") && l.contains(by_itself)),
        "{s}"
    );
    // A second cause waits for a person, and so does the pause.
    db::pause(&c, "exit", "退出没有全部成交")?;
    let s = page(&c, &cfg, &w, crate::units::now())?;
    assert!(
        !s.contains(by_itself)
            && s.contains("仍会跟随减仓，核对持仓后在服务器上执行 sudo bash live.sh resume 解除"),
        "{s}"
    );
    // The order alone again: it is filled after all, and opening goes on by itself.
    let (c, cfg, w) = ledger()?;
    db::put(&c, "live", &true)?;
    order(
        &c,
        "71",
        1,
        LEADER,
        (Side::Buy, U),
        "UNKNOWN",
        ("0", "0", "0"),
        t - 60_000,
    )?;
    db::pause(
        &c,
        &pause,
        "订单结果不明\n市场 71，策略订单 hash:71:1，禁止重复提交",
    )?;
    c.execute(
        "UPDATE intents SET status='FILLED' WHERE hash='hash:71:1'",
        [],
    )?;
    assert!(db::unpause(
        &c,
        &pause,
        "市场 71\n这笔订单之前结果不明，现在已确认：全部成交"
    )?);
    let s = page(&c, &cfg, &w, crate::units::now())?;
    assert!(!s.contains("开仓已暂停"), "{s}");
    for end in [
        "暂停开仓：订单结果不明；市场 71，策略订单 hash:71:1，禁止重复提交",
        "自动恢复开仓（订单结果已确认）",
    ] {
        assert!(s.lines().any(|l| l.ends_with(end)), "{end}\n{s}");
    }
    assert!(s.contains("暂停和恢复 2 次："), "{s}");
    Ok(())
}

#[test]
fn curve_leaderboard_rank_and_wallet_pages_summarize_performance() -> Result<()> {
    let (c, cfg, w) = ledger()?;
    // Round 1 (yesterday): LEADER wins +5 U (cost 5, payout 10).
    market(&c, "61", 86_400_000)?;
    order(
        &c,
        "61",
        1,
        LEADER,
        (Side::Buy, U),
        "FILLED",
        ("5", "10", "0"),
        T - 86_400_000 - 10_000,
    )?;
    db::put(&c, "winner:61", &U)?;
    // Round 2 (today): LEADER loses -5 U.
    market(&c, "62", 300_000)?;
    order(
        &c,
        "62",
        1,
        LEADER,
        (Side::Buy, U),
        "FILLED",
        ("5", "10", "0"),
        T - 310_000,
    )?;
    db::put(&c, "winner:62", &D)?;
    // Round 3 (today): OTHER loses -4 U (max drawdown reaches 9 U, max loss streak 2).
    market(&c, "63", 120_000)?;
    order(
        &c,
        "63",
        1,
        OTHER,
        (Side::Buy, D),
        "FILLED",
        ("4", "8", "0"),
        T - 130_000,
    )?;
    db::put(&c, "winner:63", &U)?;

    let ov = overview_summary(&c, &cfg, &w, T)?;
    assert_eq!(ov["today"]["rounds"], 2);
    assert_eq!(ov["today"]["pnl"], "-9");
    assert_eq!(ov["overall"]["rounds"], 3);
    assert_eq!(ov["overall"]["pnl"], "-4");
    assert_eq!(ov["stats"]["max_drawdown"], "9");
    assert_eq!(ov["stats"]["max_win_streak"], 1);
    assert_eq!(ov["stats"]["max_loss_streak"], 2);
    assert_eq!(ov["stats"]["current_streak"], -2);
    assert_eq!(ov["stats"]["points"].as_array().unwrap().len(), 3);
    // 24h leaderboard has the 2 today rounds, all-time has both wallets with LEADER ahead (0 > -4).
    assert_eq!(ov["rankings"]["all"][0]["leader"], LEADER);
    assert_eq!(ov["rankings"]["all"][1]["leader"], OTHER);

    let rank = rank_page(&c, &w, T)?;
    assert!(
        rank.contains("钱包表现排行")
            && rank.contains("【近 24 小时】")
            && rank.contains("【近 7 天】")
            && rank.contains("【全部】"),
        "{rank}"
    );
    let usage = wallet_page(&c, &cfg, &w, "", T)?;
    assert!(usage.contains("用法：/wallet"), "{usage}");
    let detail = wallet_page(&c, &cfg, &w, &LEADER[..10], T)?;
    assert!(
        detail.contains("钱包详情：")
            && detail.contains(LEADER)
            && detail.contains("【战绩】")
            && detail.contains("市场 62"),
        "{detail}"
    );
    let none = wallet_page(&c, &cfg, &w, "does_not_exist_xyz", T)?;
    assert!(none.contains("没有找到匹配"), "{none}");
    Ok(())
}

#[test]
fn review_fixes_for_curve_count_missed_days_long_wallet_name_and_heartbeat_stamp() -> Result<()> {
    let (c, cfg, w) = ledger()?;
    // 1. Yesterday has ONLY a missed buy signal (zero rounds): yesterday must still appear in `days`.
    let yesterday_ms = T - 86_400_000;
    skipped(&c, 1, "深度、限价或起订量", yesterday_ms)?;
    let v = view(&c, &cfg, &w, None, T)?;
    let yday = date(beijing_day(yesterday_ms));
    let days: Vec<&str> = v["days"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(Value::as_str)
        .collect();
    assert!(days.contains(&yday.as_str()), "days={days:?}, want {yday}");

    // 2. Account with a 28-character valid remark matches verbatim in `/wallet <full_remark>`.
    let long_addr = "0x00000000000000000000000000000000000000fe";
    let long_name = "这是一个超过二十个字符的合法钱包备注名称测试一二三四";
    assert!(long_name.chars().count() > 20 && long_name.chars().count() <= crate::follow::NAME);
    let mut g = Graph::load(&c, &w)?;
    g.accounts.insert(
        long_addr.into(),
        crate::config::Account {
            address: long_addr.into(),
            group: "manual".into(),
            name: long_name.into(),
            paper_signal: false,
        },
    );
    g.save(&c)?;
    let detail = wallet_page(&c, &cfg, &w, long_name, T)?;
    assert!(
        detail.contains(long_addr) && detail.contains("钱包详情："),
        "{detail}"
    );

    // 3. 121 settled rounds: SVG curve downsamples to 120 points, while `settled_rounds` reports 121.
    for idx in 1..=121_u32 {
        let m = format!("m{idx}");
        let end_ago = i64::from(122 - idx) * 60_000;
        market(&c, &m, end_ago)?;
        order(
            &c,
            &m,
            1,
            LEADER,
            (Side::Buy, U),
            "FILLED",
            ("5", "10", "0"),
            T - end_ago - 10_000,
        )?;
        db::put(&c, &format!("winner:{m}"), &U)?;
    }
    let ov = overview_summary(&c, &cfg, &w, T)?;
    assert_eq!(ov["stats"]["points"].as_array().unwrap().len(), 120);
    assert_eq!(ov["stats"]["settled_rounds"], 121);

    // 4. StatsStamp ignores daemon heartbeat & head updates, but changes immediately on pause/settlement.
    let s1 = StatsStamp::load(&c)?;
    db::put(&c, "heartbeat", &(T + 4_000))?;
    db::put(
        &c,
        "head",
        &json!({"height": 999, "hash": "0x1", "time": T}),
    )?;
    let s2 = StatsStamp::load(&c)?;
    assert_eq!(s1, s2, "heartbeat/head writes must not bust StatsStamp");
    db::put(&c, "pause", &true)?;
    let s3 = StatsStamp::load(&c)?;
    assert_ne!(s2, s3, "pause change must invalidate StatsStamp");
    Ok(())
}

#[test]
fn review_and_missed_pages_diagnose_freeze_reason_missed_sell_backfill_and_zero_copy_wallets()
-> Result<()> {
    let (c, cfg, w) = ledger()?;
    let wallet_passive = "0x00000000000000000000000000000000000000b1";
    let wallet_watch = "0x00000000000000000000000000000000000000b2";
    let wallet_other = "0x00000000000000000000000000000000000000b3";

    let mut g = Graph::load(&c, &w)?;
    for (addr, name, signal) in [
        (LEADER, "鲸鱼主号", true),
        (wallet_passive, "被动大户", true),
        (wallet_watch, "观察大佬", false),
        (wallet_other, "其他盘玩家", true),
    ] {
        g.accounts.insert(
            addr.into(),
            crate::config::Account {
                address: addr.into(),
                group: "manual".into(),
                name: name.into(),
                paper_signal: signal,
            },
        );
    }
    g.save(&c)?;
    let mut followed = crate::follow::configured(&cfg, &w, false);
    followed.insert(LEADER.into());
    followed.insert(wallet_passive.into());
    followed.insert(wallet_other.into());
    followed.remove(wallet_watch);
    crate::follow::adopt(&c, &cfg, &w, &followed, T - 3_600_000)?;

    // Today's market 8801 had a freeze alert (db::lock_with format), a frozen BUY skip, and a missed SELL.
    market(&c, "8801", 60_000)?;
    market(&c, "8802", 180_000)?;
    db::emit(
        &c,
        "freeze:8801",
        "市场已冻结",
        T - 130_000,
        "市场 8801\n链上份额与目标成交账本不符，需先核对",
    )?;
    c.execute(
        "INSERT INTO decisions VALUES('f-buy','8801',?,'BUY','U',?,?,?,0,'冻结',40,NULL,NULL,NULL)",
        params![LEADER, T - 120_200, T - 120_000, T - 120_000],
    )?;
    c.execute(
        "INSERT INTO decisions VALUES('f-sell','8801',?,'SELL','U',?,?,?,0,'盘口不满足',40,NULL,NULL,NULL)",
        params![LEADER, T - 90_200, T - 90_000, T - 90_000],
    )?;
    // History-backfill missed buy for followed LEADER (history=1, reason='历史补账').
    c.execute(
        "INSERT INTO decisions VALUES('hist-1','8802',?,'BUY','D',?,?,?,1,'历史补账',40,NULL,NULL,NULL)",
        params![LEADER, T - 180_200, T - 180_000, T - 180_000],
    )?;

    // Zero-copy wallets today: passive + below-threshold, watch-only, and non-BTC-5m market.
    c.execute(
        "INSERT INTO decisions VALUES('p-1','8801',?,'BUY','U',?,?,?,0,'被动买入',40,NULL,NULL,NULL)",
        params![wallet_passive, T - 110_200, T - 110_000, T - 110_000],
    )?;
    c.execute(
        "INSERT INTO decisions VALUES('p-2','8801',?,'BUY','U',?,?,?,0,'被动买入',40,NULL,NULL,NULL)",
        params![wallet_passive, T - 105_200, T - 105_000, T - 105_000],
    )?;
    c.execute(
        "INSERT INTO decisions VALUES('p-3','8801',?,'BUY','U',?,?,?,0,'未首次跨线',40,NULL,NULL,NULL)",
        params![wallet_passive, T - 100_200, T - 100_000, T - 100_000],
    )?;
    c.execute(
        "INSERT INTO decisions VALUES('w-1','8801',?,'BUY','D',?,?,?,0,'仅观察',40,NULL,NULL,NULL)",
        params![wallet_watch, T - 95_200, T - 95_000, T - 95_000],
    )?;
    db::put(&c, &format!("last_bet_other:{wallet_other}"), &(T - 50_000))?;

    // Yesterday's missed buy for wallet_passive on market 8700.
    let yday_ms = T - 86_400_000;
    market(&c, "8700", 86_400_000)?;
    c.execute(
        "INSERT INTO decisions VALUES('y-1','8700',?,'BUY','U',?,?,?,0,'深度、限价或起订量',40,NULL,NULL,NULL)",
        params![wallet_passive, yday_ms - 200, yday_ms, yday_ms],
    )?;

    // 1. Default `/review` surfaces problems at the top with concrete causes.
    let rev = page(&c, &cfg, &w, T)?;
    assert!(
        rev.contains("【问题速览】")
            && rev.contains("⚠️ 未跟卖出 1 处")
            && rev.contains("未买上 1 处")
            && rev.contains("冻结市场 1 次")
            && rev.contains("断线补漏错过 1 笔跟单买单"),
        "{rev}"
    );
    assert!(
        rev.contains("市场已冻结：链上份额与目标成交账本不符，需先核对"),
        "{rev}"
    );
    assert!(
        rev.contains("⚠️ 今天未跟上卖出（1 处") && rev.contains("市场 8801"),
        "{rev}"
    );
    assert!(
        rev.contains("有下单但今天 0 跟单的钱包")
            && rev.contains("被动大户")
            && rev.contains("观察大佬")
            && rev.contains("仅观察（未加入跟单）")
            && rev.contains("其他盘玩家")
            && rev.contains("仅在其他非跟踪市场投注"),
        "{rev}"
    );
    assert!(
        rev.contains("断线补漏错过的跟单买入") && rev.contains("市场 8802"),
        "{rev}"
    );

    // 2. Dated `/review 昨天` and `/review 2026-12-15` show yesterday's missed buy cleanly.
    let y_rel = page_for(&c, &cfg, &w, "昨天", T)?;
    let y_abs = page_for(&c, &cfg, &w, "2026-12-15", T)?;
    assert!(
        y_rel.contains("复盘 · 2026-12-15")
            && y_rel.contains("市场 8700")
            && y_rel.contains("被动大户"),
        "{y_rel}"
    );
    assert_eq!(y_rel, y_abs);
    assert!(page_for(&c, &cfg, &w, "明天", T)?.contains("用法：/review"));

    // 3. Dedicated `/missed` page, wallet filter, and combined `<date> <wallet>` filter.
    let missed_all = missed_page(&c, &cfg, &w, "", T)?;
    assert!(
        missed_all.contains("未跟排查 · 今天 12-16")
            && missed_all.contains("⚠️ 未跟上卖出")
            && missed_all.contains("市场已冻结：链上份额与目标成交账本不符，需先核对")
            && missed_all.contains("被动大户")
            && missed_all.contains("观察大佬")
            && missed_all.contains("其他盘玩家")
            && missed_all.contains("断线补漏错过的买入"),
        "{missed_all}"
    );
    let missed_one = missed_page(&c, &cfg, &w, "被动大户", T)?;
    assert!(
        missed_one.contains("被动大户")
            && missed_one.contains("挂单被吃（只跟主动买） 2 笔")
            && missed_one.contains("3 秒内主动买不到 500 U 1 笔"),
        "{missed_one}"
    );
    let missed_yday_wallet = missed_page(&c, &cfg, &w, "昨天 被动大户", T)?;
    assert!(
        missed_yday_wallet.contains("未跟排查 · 被动大户（2026-12-15）")
            && missed_yday_wallet.contains("市场 8700"),
        "{missed_yday_wallet}"
    );

    // 4. `/wallet` detail includes today's skip-reason breakdown.
    let detail = wallet_page(&c, &cfg, &w, "被动大户", T)?;
    assert!(
        detail.contains("【今天没跟的原因】") && detail.contains("挂单被吃（只跟主动买） 2 笔"),
        "{detail}"
    );
    Ok(())
}

#[test]
fn live_return_pct_is_invariant_before_and_after_redemption_and_now_lines_check_wallet_readiness()
-> Result<()> {
    let (c, cfg, w) = ledger()?;
    db::put(&c, "live", &true)?;

    // P1 Bug 4: live ledger with heartbeat alive, cash=0, funds_ready=false, wallet_ready=false
    // must NEVER report "开仓正常".
    db::put(&c, "heartbeat", &(T - 2_000))?;
    db::put(&c, "execution_cash", &"0")?;
    db::put(&c, "funds_ready", &false)?;
    db::put(&c, "wallet_ready", &false)?;
    let blocked = page(&c, &cfg, &w, T)?;
    assert!(!blocked.contains("【现在】开仓正常"), "{blocked}");
    assert!(
        blocked.contains("执行钱包资金未就绪")
            && blocked.contains("执行钱包连接未就绪")
            && blocked.contains("执行钱包只有 0 U"),
        "{blocked}"
    );

    // Restoring wallet readiness and balance brings 【现在】 back to 开仓正常.
    db::put(&c, "funds_ready", &true)?;
    db::put(&c, "wallet_ready", &true)?;
    db::put(&c, "execution_cash", &"100")?;
    let ready = page(&c, &cfg, &w, T)?;
    assert!(ready.contains("【现在】开仓正常"), "{ready}");

    // P1 Bug 3: 100 U starting wallet -> buy 50 U (60 shares) -> settle WIN (60 U payout, +10 U).
    // return_pct must be 10.0% BOTH before redemption (cash=50 U) AND after redemption (cash=110 U).
    market(&c, "9100", 60_000)?;
    order(
        &c,
        "9100",
        1,
        LEADER,
        (Side::Buy, U),
        "FILLED",
        ("50", "60", "0"),
        T - 120_000,
    )?;
    let mut pf = crate::orders::Portfolio::load(&c, &cfg, T)?;
    pf.cash = a("50");
    pf.positions.insert(
        "9100".into(),
        crate::orders::Position {
            leader: LEADER.into(),
            dir: U,
            qty: a("60"),
            basis: a("50"),
            spent: a("50"),
            opens: 1,
            adds: 0,
            last_buy_ms: 0,
            buy_order_hashes: Vec::new(),
            sold: false,
            seq: 1,
            leg_cost: a("50"),
            leg_proceeds: ZERO,
            buy_fee_shares: ZERO,
            rebate_shares: ZERO,
            buy_proof_height: 0,
            rebate_checked_height: 0,
            pre_buy_shares: ZERO,
        },
    );
    pf.save(&c)?;
    db::put(&c, "execution_cash", &"50")?;
    db::put(&c, "cash_dirty", &false)?;
    let m9100 = crate::protocol::Market {
        id: "9100".into(),
        asset: "BTC".into(),
        seconds: 300,
        start: T - 360_000,
        end: T - 60_000,
        tokens: BTreeMap::new(),
        exchange: "0x0".into(),
        precision: 3,
        fee_rate_bps: 0,
        maker_fee_bps: 0,
        fee_exponent: 0,
        min_qty: MIN_SHARES,
        min_value: ONE,
        is_neg_risk: false,
        is_yield_bearing: false,
        protocol: crate::protocol::Protocol::Legacy,
        valid_until: T,
    };
    crate::orders::settle(&c, &cfg, &m9100, U, T)?;

    // Before on-chain redemption: wallet still shows 50 U, unredeemed winning payout is 60 U.
    let before = overview_summary(&c, &cfg, &w, T)?;
    assert_eq!(before["unredeemed"], json!("60"));
    assert_eq!(before["return_pct"], json!(10.0), "{before}");

    // After on-chain redemption: wallet increases to 110 U, unredeemed drops to 0.
    db::put(&c, "execution_cash", &"110")?;
    let after = overview_summary(&c, &cfg, &w, T)?;
    assert_eq!(after["unredeemed"], json!("0"));
    assert_eq!(after["return_pct"], json!(10.0), "{after}");
    Ok(())
}

#[test]
fn missed_pagination_reason_filter_backfill_unfollow_preservation_and_price_bands() -> Result<()> {
    let (c, cfg, w) = ledger()?;
    let dropped_wallet = "0x00000000000000000000000000000000000000d9";

    // 1. P1 Bug 5: 25 missed buys paginate across page 1 (1–20) and page 2 (21–25),
    // and support keyword reason filtering with decision_notes details.
    for idx in 1..=25_u32 {
        let m = format!("70{idx:02}");
        market(&c, &m, i64::from(30 - idx) * 60_000)?;
        let (reason, detail) = if idx <= 5 {
            ("钱包余额不足", format!("钱包余额 10 U，需要 {idx}0 U"))
        } else {
            ("冻结", String::new())
        };
        let id = format!("miss:{idx}");
        c.execute(
            "INSERT INTO decisions VALUES(?,?,?,'BUY','U',?,?,?,0,?,40,NULL,NULL,NULL)",
            params![
                id,
                m,
                LEADER,
                T - i64::from(idx) * 1000,
                T - i64::from(idx) * 1000,
                T - i64::from(idx) * 1000,
                reason
            ],
        )?;
        if !detail.is_empty() {
            c.execute(
                "INSERT INTO decision_notes VALUES(?,?)",
                params![id, detail],
            )?;
        }
    }
    let p1 = missed_page(&c, &cfg, &w, "", T)?;
    assert!(
        p1.contains("第 1/2 页") && p1.contains("发 /missed 2 看下一页"),
        "{p1}"
    );
    let p2 = missed_page(&c, &cfg, &w, "2", T)?;
    assert!(
        p2.contains("第 2/2 页") && p2.contains("第 21–25 条") && p2.contains("返回首页"),
        "{p2}"
    );
    let filtered = missed_page(&c, &cfg, &w, "余额", T)?;
    assert!(
        filtered.contains("筛选“余额”")
            && filtered.contains("共 5 处")
            && filtered.contains("钱包余额 10 U")
            && !filtered.contains("市场冻结"),
        "{filtered}"
    );

    // 2. Backfill records with `decision_notes` retain active/passive + cause breakdown even if
    // the wallet is later unfollowed.
    market(&c, "7901", 60_000)?;
    c.execute(
        "INSERT INTO decisions VALUES('bf-1','7901',?,'BUY','U',?,?,?,1,'历史补账',40,NULL,NULL,NULL)",
        params![dropped_wallet, T - 50_000, T - 50_000, T - 50_000],
    )?;
    c.execute(
        "INSERT INTO decision_notes VALUES('bf-1','目标持仓待核验｜跟单中｜主动买 600 U')",
        [],
    )?;
    c.execute(
        "INSERT INTO decisions VALUES('bf-2','7901',?,'BUY','U',?,?,?,1,'历史补账',40,NULL,NULL,NULL)",
        params![dropped_wallet, T - 49_000, T - 49_000, T - 49_000],
    )?;
    c.execute(
        "INSERT INTO decision_notes VALUES('bf-2','目标持仓待核验｜跟单中｜被动挂单 200 U')",
        [],
    )?;
    // `dropped_wallet` is NOT in `followed`, yet historical backfill stays intact.
    let rev = page(&c, &cfg, &w, T)?;
    assert!(
        rev.contains("历史补录 2 笔（主动买 1 笔，被动 1 笔）")
            && rev.contains("目标持仓待核验")
            && rev.contains("市场 7901"),
        "{rev}"
    );

    // 3. Price bands separate low-odds vs high-price entries cleanly.
    market(&c, "7951", 120_000)?;
    order(
        &c,
        "7951",
        1,
        LEADER,
        (Side::Buy, U),
        "FILLED",
        ("40", "100", "0"),
        T - 130_000,
    )?;
    db::put(&c, "winner:7951", &U)?;
    market(&c, "7952", 60_000)?;
    order(
        &c,
        "7952",
        1,
        LEADER,
        (Side::Buy, D),
        "FILLED",
        ("92", "100", "0"),
        T - 70_000,
    )?;
    db::put(&c, "winner:7952", &U)?;
    let ov = overview_summary(&c, &cfg, &w, T)?;
    let bands = ov["price_bands"].as_array().unwrap();
    assert_eq!(bands.len(), 2, "{bands:?}");
    assert_eq!(bands[0]["band"], "0.30–0.50");
    assert_eq!(bands[0]["pnl"], "+60");
    assert_eq!(bands[1]["band"], "0.85–0.95");
    assert_eq!(bands[1]["pnl"], "-92");
    let rev2 = page(&c, &cfg, &w, T)?;
    assert!(
        rev2.contains("按买入价格区间：")
            && rev2.contains("0.30–0.50：")
            && rev2.contains("0.85–0.95："),
        "{rev2}"
    );
    Ok(())
}

/// Med 6 + UX upgrades:
/// - Redemption arriving BEFORE `settle()` keeps `return_pct == 10.0%` (not 6.3%).
/// - Multi-market interleaved buy, sell, partial redeem, and settle preserve exact `return_pct`.
/// - `curve_and_stats` exposes `avg_win`, `avg_loss`, `payoff_ratio`, and `breakeven_pct`.
/// - `/missed 补录 2` paginates backfills independently, and `/wallet` shows effective rules.
#[test]
fn live_return_pct_handles_pre_settle_and_multi_market_redemptions_plus_missed_and_wallet_ux()
-> Result<()> {
    let (c, cfg, w) = ledger()?;
    db::put(&c, "live", &true)?;
    db::put(&c, "execution_cash", &"100")?;
    db::put(&c, "funds_ready", &true)?;
    db::put(&c, "wallet_ready", &true)?;
    db::put(&c, "cash_dirty", &false)?;

    let mk = |id: &str, end: i64| crate::protocol::Market {
        id: id.into(),
        asset: "BTC".into(),
        seconds: 300,
        start: end - 300_000,
        end,
        tokens: BTreeMap::new(),
        exchange: "0x0".into(),
        precision: 3,
        fee_rate_bps: 0,
        maker_fee_bps: 0,
        fee_exponent: 0,
        min_qty: MIN_SHARES,
        min_value: ONE,
        is_neg_risk: false,
        is_yield_bearing: false,
        protocol: crate::protocol::Protocol::Legacy,
        valid_until: end,
    };
    let book_buy = |id: &str, seq: u32, cost: &str, qty: &str, at: i64| -> Result<()> {
        let f = crate::protocol::Fill {
            id: format!("fill-{id}-{seq}"),
            hash: format!("0x{:064x}", seq),
            market: id.into(),
            wallet: LEADER.into(),
            side: Side::Buy,
            dir: U,
            cash: a(cost),
            qty: a(qty),
            fee: ZERO,
            fee_in_cash: false,
            taker: true,
            block: seq as u64,
            index: 0,
            tx: format!("0x{seq:064x}"),
            time: at,
        };
        let q = crate::orders::Quote {
            qty: a(qty),
            cash: a(cost),
            fee: ZERO,
            fee_in_received_asset: ZERO,
            avg: a("0.8"),
            worst: a("0.8"),
            impact: "0".into(),
            full: true,
        };
        let intent = crate::orders::Intent::plan(&f, seq, a(cost), ONE, a("0.8"), q);
        assert!(intent.reserve(&c)?);
        crate::orders::reconcile(
            &c,
            &cfg,
            &intent.hash,
            crate::orders::Status::Filled,
            crate::orders::Receipt {
                cash: a(cost),
                qty: a(qty),
                fee_asset: ZERO,
            },
            at,
        )?;
        Ok(())
    };

    // 1. Buy M1 (50 U -> 60 shares) from 100 U wallet.
    market(&c, "9201", 120_000)?;
    book_buy("9201", 1, "50", "60", T - 180_000)?;
    // On-chain wallet updates to 50 U, then user redeems M1 (+60 U -> 110 U) BEFORE settle()!
    db::put(&c, "execution_cash", &"110")?;
    db::put(&c, "cash_dirty", &false)?;
    crate::orders::settle(&c, &cfg, &mk("9201", T - 120_000), U, T - 100_000)?;
    let s1 = overview_summary(&c, &cfg, &w, T)?;
    assert_eq!(s1["unredeemed"], json!("0"), "{s1}");
    assert_eq!(s1["return_pct"], json!(10.0), "{s1}");

    // 2. Buy M2 (50 U -> 60 shares, cash=60), M2 settles WIN (60 U unredeemed -> pnl=+20, return=20%).
    market(&c, "9202", 90_000)?;
    book_buy("9202", 2, "50", "60", T - 95_000)?;
    db::put(&c, "execution_cash", &"60")?;
    db::put(&c, "cash_dirty", &false)?;
    crate::orders::settle(&c, &cfg, &mk("9202", T - 90_000), U, T - 85_000)?;
    let s2 = overview_summary(&c, &cfg, &w, T)?;
    assert_eq!(s2["unredeemed"], json!("60"), "{s2}");
    assert_eq!(s2["return_pct"], json!(20.0), "{s2}");

    // 3. Buy M3 (30 U -> 50 shares, cash=30), sell M3 for 35 U (cash=65, pnl=+25, return=25%)
    //    while M2's 60 U is STILL unredeemed! Selling M3 must NOT eat M2's unredeemed payout.
    market(&c, "9203", 60_000)?;
    book_buy("9203", 3, "30", "50", T - 70_000)?;
    db::put(&c, "execution_cash", &"30")?;
    db::put(&c, "cash_dirty", &false)?;
    let sell_f = crate::protocol::Fill {
        id: "fill-9203-sell".into(),
        hash: format!("0x{:064x}", 4),
        market: "9203".into(),
        wallet: LEADER.into(),
        side: Side::Sell,
        dir: U,
        cash: a("35"),
        qty: a("50"),
        fee: ZERO,
        fee_in_cash: true,
        taker: true,
        block: 4,
        index: 0,
        tx: format!("0x{:064x}", 4),
        time: T - 65_000,
    };
    let sell_q = crate::orders::Quote {
        qty: a("50"),
        cash: a("35"),
        fee: ZERO,
        fee_in_received_asset: ZERO,
        avg: a("0.7"),
        worst: a("0.7"),
        impact: "0".into(),
        full: true,
    };
    let sell_i = crate::orders::Intent::plan(&sell_f, 4, a("50"), a("0.65"), a("0.7"), sell_q);
    assert!(sell_i.reserve(&c)?);
    crate::orders::reconcile(
        &c,
        &cfg,
        &sell_i.hash,
        crate::orders::Status::Filled,
        crate::orders::Receipt {
            cash: a("35"),
            qty: a("50"),
            fee_asset: ZERO,
        },
        T - 65_000,
    )?;
    db::put(&c, "execution_cash", &"65")?;
    db::put(&c, "cash_dirty", &false)?;
    let s3 = overview_summary(&c, &cfg, &w, T)?;
    assert_eq!(s3["unredeemed"], json!("60"), "{s3}");
    assert_eq!(s3["return_pct"], json!(25.0), "{s3}");

    // 4. M2 finally redeems on-chain (cash 65 -> 125): unredeemed drops to 0, return stays 25.0%.
    db::put(&c, "execution_cash", &"125")?;
    let s4 = overview_summary(&c, &cfg, &w, T)?;
    assert_eq!(s4["unredeemed"], json!("0"), "{s4}");
    assert_eq!(s4["return_pct"], json!(25.0), "{s4}");

    // 5. Add one losing round so payoff_ratio & breakeven_pct are populated.
    market(&c, "9204", 30_000)?;
    book_buy("9204", 5, "25", "50", T - 40_000)?;
    db::put(&c, "execution_cash", &"100")?;
    db::put(&c, "cash_dirty", &false)?;
    crate::orders::settle(&c, &cfg, &mk("9204", T - 30_000), D, T - 25_000)?;
    let s5 = overview_summary(&c, &cfg, &w, T)?;
    assert!(s5["stats"]["avg_win"].is_string(), "{s5}");
    assert_eq!(s5["stats"]["avg_loss"], json!("25"), "{s5}");
    assert!(s5["stats"]["payoff_ratio"].as_f64().is_some(), "{s5}");
    assert!(s5["stats"]["breakeven_pct"].as_f64().is_some(), "{s5}");

    // 6. `/wallet` shows final effective risk rules & remaining daily loss.
    crate::risk::set_wallet_rule(
        &c,
        LEADER,
        Some(crate::risk::WalletRule {
            fixed: Some(a("8")),
            daily_loss: Some(a("40")),
            ..Default::default()
        }),
        T,
    )?;
    let wd = wallet_page(&c, &cfg, &w, LEADER, T)?;
    assert!(
        wd.contains("生效风控：每单 5 U（受全局单笔上限限制）")
            && wd.contains("单钱包日亏 25 / 40 U（剩 15 U）"),
        "{wd}"
    );
    // A highest price, a chase and a number of adds of its own count only as far as those
    // for everybody allow. The line of what is in force says that, not what was typed.
    let mut all = crate::risk::Risk::load(&c, &cfg)?;
    let before = all.clone();
    all.max_price = Some(a("0.6"));
    all.max_adds = 2;
    db::put(&c, "risk", &all)?;
    crate::risk::set_wallet_rule(
        &c,
        LEADER,
        Some(crate::risk::WalletRule {
            max_price: Some(a("0.9")),
            chase: Some(a("0.2")),
            max_adds: Some(5),
            ..Default::default()
        }),
        T,
    )?;
    let wd = wallet_page(&c, &cfg, &w, LEADER, T)?;
    let in_force = wd.lines().find(|l| l.starts_with("生效风控：")).unwrap();
    assert!(
        in_force.contains("最高买价 0.6 ·")
            && in_force.contains(&format!("追价 {}", price(all.fixed_chase(&cfg))))
            && in_force.contains("最多加仓 2 次"),
        "{wd}"
    );
    assert!(all.fixed_chase(&cfg) < a("0.2"), "{wd}");
    // Below them, its own are what counts.
    crate::risk::set_wallet_rule(
        &c,
        LEADER,
        Some(crate::risk::WalletRule {
            max_price: Some(a("0.55")),
            chase: Some(a("0.001")),
            max_adds: Some(1),
            ..Default::default()
        }),
        T,
    )?;
    let wd = wallet_page(&c, &cfg, &w, LEADER, T)?;
    let in_force = wd.lines().find(|l| l.starts_with("生效风控：")).unwrap();
    assert!(
        in_force.contains("最高买价 0.55 ·")
            && in_force.contains("追价 0.001")
            && in_force.contains("最多加仓 1 次"),
        "{wd}"
    );
    db::put(&c, "risk", &before)?;
    crate::risk::set_wallet_rule(&c, LEADER, None, T)?;

    // 7. `/missed 补录 2` paginates backfills across pages independently.
    for idx in 1..=25_u32 {
        let mid = format!("98{idx:02}");
        market(&c, &mid, i64::from(30 - idx) * 60_000)?;
        c.execute(
            "INSERT INTO decisions VALUES(?1,?2,?3,'BUY','U',?4,?4,?4,1,'历史补账',20,NULL,NULL,NULL)",
            params![format!("bfp-{idx}"), mid, LEADER, T - i64::from(idx) * 1000],
        )?;
        c.execute(
            "INSERT INTO decision_notes VALUES(?1,'确认日志补录｜跟单中｜主动买 600 U')",
            [format!("bfp-{idx}")],
        )?;
    }
    let bf_p2 = missed_page(&c, &cfg, &w, "补录 2", T)?;
    assert!(
        bf_p2.contains("历史补录") && bf_p2.contains("第 2/2 页") && bf_p2.contains("第 21–25 条"),
        "{bf_p2}"
    );
    Ok(())
}

#[test]
fn per_wallet_copied_pnl_winrate_roi_across_surfaces() -> Result<()> {
    use anyhow::Context;
    let (c, cfg, w) = ledger()?;
    // Follow LEADER and a silent wallet, while leaving OTHER unfollowed.
    let silent = w
        .signals()
        .into_iter()
        .find(|a| a != LEADER && a != OTHER)
        .context("silent signal")?;
    let mut active = std::collections::BTreeSet::new();
    active.insert(LEADER.to_owned());
    active.insert(silent.clone());
    crate::follow::adopt(&c, &cfg, &w, &active, T)?;

    // LEADER: 2 wins (+5 U each on 5 U cost), 1 loss (-4 U on 4 U cost) => net +6 U on 14 U settled cost (ROI +42.9%, 67%, payoff 1.25).
    market(&c, "7101", 86_400_000 + 300_000)?;
    order(
        &c,
        "7101",
        1,
        LEADER,
        (Side::Buy, U),
        "FILLED",
        ("5", "10", "0"),
        T - 86_400_000 - 310_000,
    )?;
    db::put(&c, "winner:7101", &U)?;

    market(&c, "7102", 600_000)?;
    order(
        &c,
        "7102",
        1,
        LEADER,
        (Side::Buy, U),
        "FILLED",
        ("5", "10", "0"),
        T - 610_000,
    )?;
    db::put(&c, "winner:7102", &U)?;

    market(&c, "7103", 300_000)?;
    order(
        &c,
        "7103",
        1,
        LEADER,
        (Side::Buy, U),
        "FILLED",
        ("4", "8", "0"),
        T - 310_000,
    )?;
    db::put(&c, "winner:7103", &D)?;

    // Plus 1 open/unsettled round (cost 10 U): must NOT dilute settled ROI (+42.9%).
    market(&c, "7104", -60_000)?;
    order(
        &c,
        "7104",
        1,
        LEADER,
        (Side::Buy, U),
        "FILLED",
        ("10", "20", "0"),
        T - 10_000,
    )?;

    // Unfollowed OTHER: 1 settled loss (-4 U on 4 U cost => ROI -100.0%).
    market(&c, "7105", 120_000)?;
    order(
        &c,
        "7105",
        1,
        OTHER,
        (Side::Buy, D),
        "FILLED",
        ("4", "8", "0"),
        T - 130_000,
    )?;
    db::put(&c, "winner:7105", &U)?;

    // 1. wallet_perf_map computes settled ROI without open-round dilution.
    let perf = wallet_perf_map(&c, T)?;
    let lp = perf.get(LEADER).context("leader perf")?;
    assert_eq!(
        (lp.all.rounds, lp.all.settled, lp.all.wins, lp.all.losses),
        (4, 3, 2, 1)
    );
    assert_eq!(lp.all.rate(), Some(67));
    assert_eq!(lp.all.roi(), Some(42.9));
    assert_eq!(lp.all.payoff_ratio(), Some(1.25));
    assert!(!perf.contains_key(&silent));

    // 2. `/rank` distinguishes followed vs unfollowed, includes ROI, and notes silent followed wallets.
    let rank = rank_page(&c, &w, T)?;
    assert!(
        rank.contains("[跟单中]")
            && rank.contains("[已停跟]")
            && rank.contains("ROI +42.9%")
            && rank.contains("ROI -100.0%")
            && rank.contains("当前跟单中还有 1 个地址暂未产生跟单场次"),
        "{rank}"
    );

    // 3. `/wallet` labels copied stats clearly and displays ROI, avg win/loss, and payoff ratio.
    let wd = wallet_page(&c, &cfg, &w, LEADER, T)?;
    assert!(
        wd.contains("【战绩】（我跟该钱包的盈亏与胜率）")
            && wd.contains("收益质量：ROI +42.9% · 均赢 5 U · 均亏 4 U · 盈亏比 1.25"),
        "{wd}"
    );

    // 4. Overview rankings & Review leader tables expose follow status and ROI.
    let ov = overview_summary(&c, &cfg, &w, T)?;
    let all_rank = ov["rankings"]["all"].as_array().context("rankings.all")?;
    let r_leader = all_rank
        .iter()
        .find(|x| x["leader"] == LEADER)
        .context("leader rank row")?;
    let r_other = all_rank
        .iter()
        .find(|x| x["leader"] == OTHER)
        .context("other rank row")?;
    assert_eq!(r_leader["follow"], json!(true));
    assert_eq!(r_leader["roi"], json!(42.9));
    assert_eq!(r_leader["payoff_ratio"], json!(1.25));
    assert_eq!(r_other["follow"], json!(false));
    assert_eq!(r_other["roi"], json!(-100.0));

    let rv = view(&c, &cfg, &w, None, T)?;
    let ol = rv["overall_leaders"]
        .as_array()
        .context("overall_leaders")?;
    assert_eq!(
        ol.iter().find(|x| x["leader"] == LEADER).unwrap()["follow"],
        json!(true)
    );
    assert_eq!(
        ol.iter().find(|x| x["leader"] == OTHER).unwrap()["follow"],
        json!(false)
    );

    // 5. Telegram `/list` & `/unfollow` lines + `/api/watch` expose per-wallet copied stats.
    let list_text = crate::follow::text(&c, &cfg, &w)?;
    assert!(
        list_text.contains("我的跟单汇总（1/2 个已有成交）：4 期，赢 2 输 1，胜率 67%，盈亏 +6 U，1 期还没有结果（ROI +42.9%）")
            && list_text.contains("  └ 我的跟单：4 期，赢 2 输 1，胜率 67%，盈亏 +6 U，1 期还没有结果（ROI +42.9%"),
        "{list_text}"
    );
    let flines = crate::follow::lines(&c, &cfg, &w)?;
    let l_entry = flines
        .iter()
        .find(|l| l.contains(LEADER))
        .context("leader line")?;
    let s_entry = flines
        .iter()
        .find(|l| l.contains(&silent))
        .context("silent line")?;
    assert!(
        l_entry.contains("· 我跟 4 期 胜率 67% 盈亏 +6 U"),
        "{l_entry}"
    );
    assert!(!s_entry.contains("· 我跟"), "{s_entry}");

    let watch = crate::report::watch(&c, &cfg, &w)?;
    let accounts = watch["accounts"].as_array().context("watch accounts")?;
    let w_leader = accounts
        .iter()
        .find(|x| x["address"] == LEADER)
        .context("watch leader")?;
    let w_silent = accounts
        .iter()
        .find(|x| x["address"] == silent)
        .context("watch silent")?;
    assert_eq!(w_leader["my_perf"]["rounds"], json!(4));
    assert_eq!(w_leader["my_perf"]["wins"], json!(2));
    assert_eq!(w_leader["my_perf"]["losses"], json!(1));
    assert_eq!(w_leader["my_perf"]["win_rate"], json!(67));
    assert_eq!(w_leader["my_perf"]["pnl"], json!("+6"));
    assert_eq!(w_leader["my_perf"]["roi"], json!(42.9));
    assert_eq!(w_leader["my_perf"]["payoff_ratio"], json!(1.25));
    assert!(w_silent["my_perf"].is_null(), "{}", w_silent["my_perf"]);
    Ok(())
}

/// A follow-sell that could not go out at once is one sale, however many orders were made
/// for it. The list of missed sales has it only if the shares stayed with us.
#[test]
fn a_sale_that_was_tried_again_is_missed_once_or_not_at_all() -> Result<()> {
    let (c, cfg, _) = ledger()?;
    let sold = (Side::Sell, Direction::U);
    let end = |id: &str, reason: &str, intent: Option<&str>| {
        c.execute(
            "UPDATE decisions SET side='SELL',reason=?,intent=? WHERE id=?",
            params![reason, intent, id],
        )
    };
    // The first order of the sale never left for the venue. A second one sold the shares.
    market(&c, "8801", 60_000)?;
    order(
        &c,
        "8801",
        1,
        LEADER,
        sold,
        "CANCELLED",
        ("0", "0", "0"),
        T - 90_000,
    )?;
    order(
        &c,
        "8801",
        2,
        LEADER,
        sold,
        "FILLED",
        ("5", "10", "0"),
        T - 89_000,
    )?;
    end("fill:8801:1", "SELL", Some("hash:8801:2"))?;
    // Here none left in 20 seconds.
    market(&c, "8802", 60_000)?;
    order(
        &c,
        "8802",
        1,
        LEADER,
        sold,
        "CANCELLED",
        ("0", "0", "0"),
        T - 90_000,
    )?;
    end("fill:8802:1", "卖出信号过期", None)?;
    // This one was sent, and the venue killed it. It is not tried again.
    market(&c, "8803", 60_000)?;
    order(
        &c,
        "8803",
        1,
        LEADER,
        sold,
        "CANCELLED",
        ("0", "0", "0"),
        T - 90_000,
    )?;
    end("fill:8803:1", "SELL", Some("hash:8803:1"))?;
    // One became part of a later sale, and one was no longer due.
    market(&c, "8804", 60_000)?;
    for (n, reason) in [(1, "已并入后一笔跟卖"), (2, "目标已买回")] {
        order(
            &c,
            "8804",
            n,
            LEADER,
            sold,
            "CANCELLED",
            ("0", "0", "0"),
            T - 90_000,
        )?;
        end(&format!("fill:8804:{n}"), reason, None)?;
    }

    let (from, to) = (T - 3_600_000, T);
    let (metas, freezes) = (load_metas(&c)?, HashMap::new());
    let mut missed: Vec<_> = missed_sells(&c, &cfg, beijing_day(T), from, to, &metas, &freezes)?
        .into_iter()
        .map(|x| (x.market, x.reason))
        .collect();
    missed.sort();
    let given_up = "没跟卖：信号太旧，或排队 20 秒还卖不了，已暂停开仓，请核对持仓";
    assert_eq!(missed.len(), 2, "{missed:?}");
    assert_eq!(missed[0], ("8802".to_owned(), given_up.to_owned()));
    assert_eq!(missed[1].0, "8803");
    Ok(())
}

/// The page asks for it with every refresh. It has to notice each new market and each
/// change of the last days, without counting through what is kept for every market.
#[test]
fn the_stamp_notices_a_new_market_and_a_change_of_the_last_days() -> Result<()> {
    let c = db::memory()?;
    let mut m = crate::config::read_json::<crate::replay::Simulation>("simulation.json")?
        .market(std::path::Path::new("fixtures"))?;
    let mut seen = StatsStamp::load(&c)?;
    let mut moved = |c: &Connection| -> Result<bool> {
        let now = StatsStamp::load(c)?;
        let moved = now != seen;
        seen = now;
        Ok(moved)
    };
    for id in ["7000001", "7000002", "7000003"] {
        m.id = id.into();
        m.start += 300_000;
        m.end += 300_000;
        db::put_market(&c, &m, m.start)?;
        assert!(moved(&c)?, "market {id}");
        db::put_market(&c, &m, m.start)?;
        assert!(!moved(&c)?, "market {id} again");
    }
    let day = |date: &str, wallet: u32, n: u32| {
        db::put(
            &c,
            &format!("other_day:{date}:0x{wallet:040x}"),
            &json!({"buy_count": n}),
        )
    };
    // A year of days with 60 wallets each, and one change today and one yesterday.
    for d in 0..365 {
        for wallet in 0..60 {
            day(
                &format!("2026-{:02}-{:02}", d / 31 + 1, d % 31 + 1),
                wallet,
                1,
            )?;
        }
    }
    moved(&c)?;
    for date in ["2026-12-24", "2026-12-23"] {
        day(date, 7, 2)?;
        assert!(moved(&c)?, "{date}");
    }
    // Who is on the list of Polymarket and what they go by there, which no other table tells.
    let mut quality = QualityStamp::load(&c)?;
    for key in ["poly_accounts", "poly_names"] {
        db::put(&c, key, &json!({"0x01": "a name"}))?;
        assert!(moved(&c)?, "{key}");
        let now = QualityStamp::load(&c)?;
        assert!(now != quality, "{key}");
        quality = now;
    }
    Ok(())
}
