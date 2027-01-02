//! Accounts on Polymarket whose bets are copied on Predict: the list of them, how their
//! trades are read, and what becomes of a bet once it is in the ledger. How the trades get
//! here is tested in `src/net/poly/tests.rs`. All addresses, names and amounts are made up.
use anyhow::{Context, Result};
use predict_cluster::{
    check,
    config::{Config, Watchlist, read_json},
    db,
    engine::{self, Decision, Engine, ExitGap, Hold, Observation},
    follow::{self, By, Item},
    net_pos::{NetTrackState, TakeoverSnapshot, manual_takeover_checked},
    orders::{self, Intent, Portfolio, Receipt, Status},
    poly::{self, Total},
    protocol::{
        Book,
        Direction::{self, D, U},
        Fill, Log, Market,
        Side::{self, Buy, Sell},
        keccak, topic_address,
    },
    replay::Simulation,
    review,
    risk::{self, Refused, Risk, SizingMode, WalletRule},
    units::{Amount, ZERO},
};
use rusqlite::Connection;
use serde_json::{Value, json};
use std::{collections::BTreeMap, path::Path};

const FIRST: &str = "0x00000000000000000000000000000000000b0b01";
const SECOND: &str = "0x00000000000000000000000000000000000b0b02";

fn a(v: &str) -> Amount {
    v.parse().unwrap()
}
fn refusal(e: anyhow::Error) -> String {
    e.downcast_ref::<Refused>()
        .map(|r| r.0.clone())
        .unwrap_or_else(|| panic!("not a refusal: {e:#}"))
}
fn item(address: &str, follow: bool, name: &str) -> Item {
    Item {
        address: address.to_owned(),
        follow,
        name: name.to_owned(),
    }
}

struct Sim {
    e: Engine,
    m: Market,
    c: Connection,
    b: Book,
    t: i64,
    n: u64,
}
impl Sim {
    /// Half a minute into a round, with nobody on the list.
    fn new() -> Result<Self> {
        let w = Watchlist::load("watchlist.json")?;
        let cfg = Config::load("config.json")?;
        let m = read_json::<Simulation>("simulation.json")?.market(Path::new("fixtures"))?;
        let t = m.start + 30_000;
        Ok(Self {
            e: Engine::new(&cfg, &w),
            m,
            c: db::memory()?,
            b: Book {
                time: t,
                bids: vec![(a("0.49"), a("1000"))],
                asks: vec![(a("0.51"), a("1000"))],
            },
            t,
            n: 0,
        })
    }
    /// The same with the first account on it, long before the round.
    fn copying() -> Result<Self> {
        let mut s = Self::new()?;
        s.change(&[item(FIRST, true, "甲")], false, s.m.start - 3_600_000)?;
        Ok(s)
    }
    fn change(&mut self, items: &[Item], remove: bool, time: i64) -> Result<String> {
        let cfg = self.e.cfg.clone();
        db::write(&mut self.c, |c| {
            let seen = poly::preview(c, &cfg, items, remove, time)?.revision;
            poly::change(c, &cfg, items, remove, By::Web, time, &seen)
        })
    }
    /// What an account did on Polymarket in a transaction of its own, `ago` milliseconds
    /// before now. It took an offer.
    fn trade(&mut self, side: Side, dir: Direction, qty: &str, price: &str, ago: i64) -> Bet {
        self.n += 1;
        let start = self.m.start / 1000;
        let row = json!({
            "proxy_wallet": FIRST,
            "transaction_hash": keccak(format!("bet {}", self.n)),
            "slug": format!("btc-updown-5m-{start}"),
            "side": side.to_string(),
            "outcome": if dir == U { "Up" } else { "Down" },
            "size": qty.parse::<f64>().unwrap(),
            "price": price.parse::<f64>().unwrap(),
            "timestamp": (self.t - ago).div_euclid(1000),
        });
        let mut trade = poly::trade(&row).unwrap();
        trade.taker = Some(true);
        Bet(trade)
    }
    /// Gives the ledger what it does not have of a bet. None when it has it all.
    fn give(&mut self, bet: &Bet, history: bool) -> Result<Option<Decision>> {
        let mut total = Total::default();
        total.add(&bet.0)?;
        self.give_total(bet, total, history)
    }
    fn give_total(&mut self, bet: &Bet, total: Total, history: bool) -> Result<Option<Decision>> {
        db::write(&mut self.c, |c| {
            let Some(fill) = poly::fresh(c, &bet.0, total, &self.m)? else {
                return Ok(None);
            };
            let o = Observation {
                fill: &fill,
                market: &self.m,
                book: Some(&self.b),
                observed: self.t,
                now: self.t,
                history,
            };
            let hold = Hold::from(history.then_some("机器人启动前的下注"));
            self.e.ingest_poly(c, o, hold).map(Some)
        })
    }
    /// What the ledger does not have of these, each of the order named.
    fn news(&self, parts: &[(Bet, &str)]) -> Result<Vec<(Fill, i64)>> {
        parts
            .iter()
            .map(|(bet, order)| {
                let mut total = Total::default();
                total.add(&bet.0)?;
                let fill = poly::fresh(&self.c, &bet.0, total, &self.m)?.context("nothing new")?;
                let hash = (*order).to_owned();
                Ok((Fill { hash, ..fill }, self.t))
            })
            .collect()
    }
    /// What becomes of the parts of a bet that come together.
    fn give_together(&mut self, parts: &[(Fill, i64)]) -> Result<Decision> {
        db::write(&mut self.c, |c| {
            let o = Observation {
                fill: &parts[0].0,
                market: &self.m,
                book: Some(&self.b),
                observed: self.t,
                now: self.t,
                history: false,
            };
            self.e.ingest_poly_bet(c, parts, o, None)
        })
    }
    /// Our position after the account.
    fn ours(&self) -> Result<orders::Position> {
        let p = Portfolio::load(&self.c, &self.e.cfg, self.t)?;
        let ours = p.find_open_for(&self.m.id, &poly::id(FIRST));
        Ok(ours.context("nothing is held")?.1.clone())
    }
    fn count(&self, table: &str) -> Result<i64> {
        let sql = format!("SELECT count(*) FROM {table}");
        Ok(self.c.query_row(&sql, [], |r| r.get(0))?)
    }
    /// Money limits other than those of the settings that come with the bot.
    fn risk(&self, set: impl FnOnce(&mut Risk)) -> Result<()> {
        let mut r = Risk::of(&self.e.cfg);
        db::put(&self.c, "risk_file", &r)?;
        set(&mut r);
        db::put(&self.c, "risk", &r)?;
        db::put(&self.c, "capital", &r.capital)
    }
    /// The best offer moves to this price. Returns what that has set off.
    fn offers(&mut self, ask: &str) -> Result<Vec<&'static str>> {
        self.b.asks = vec![(a(ask), a("1000"))];
        self.b.time = self.t;
        let done = db::write(&mut self.c, |c| {
            self.e.on_book_update(c, &self.m, &self.b, self.t)
        })?;
        Ok(done.into_iter().map(|d| d.reason).collect())
    }
    fn last_order(&self) -> Result<Intent> {
        let last = "SELECT data FROM intents ORDER BY rowid DESC LIMIT 1";
        let data: String = self.c.query_row(last, [], |r| r.get(0))?;
        Ok(serde_json::from_str(&data)?)
    }
    fn reason(&mut self, bet: &Bet) -> Result<&'static str> {
        Ok(self.give(bet, false)?.context("nothing new")?.reason)
    }
    fn advance(&mut self, ms: i64) {
        self.t += ms;
        self.b.time = self.t;
    }
    /// Shares we hold after the account, on either side.
    fn held(&self) -> Result<Amount> {
        let p = Portfolio::load(&self.c, &self.e.cfg, self.t)?;
        Ok(p.positions
            .values()
            .filter(|p| p.leader == poly::id(FIRST))
            .map(|p| p.qty)
            .fold(ZERO, |n, q| n.plus(q).unwrap()))
    }
    fn target(&self, dir: Direction) -> Result<Amount> {
        let wallet = poly::id(FIRST);
        Ok(Engine::target_qty(&self.c, &self.m.id, &wallet, dir)?.unwrap_or(ZERO))
    }
    fn paused(&self) -> Result<bool> {
        db::flag(&self.c, "pause")
    }
    fn locked(&self) -> Result<bool> {
        db::flag(&self.c, &format!("lock:{}", self.m.id))
    }
    fn alerts(&self, kind: &str) -> Result<Vec<String>> {
        let mut q = self
            .c
            .prepare("SELECT body FROM alerts WHERE kind=? ORDER BY rowid")?;
        let rows = q.query_map([kind], |r| r.get(0))?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }
    /// The messages about bets of the account, each with its kind.
    fn told(&self) -> Result<Vec<(String, String)>> {
        let mut q = self
            .c
            .prepare("SELECT kind,body FROM alerts WHERE kind<>? ORDER BY rowid")?;
        let rows = q.query_map([poly::CHANGED], |r| Ok((r.get(0)?, r.get(1)?)))?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }
}
#[derive(Clone)]
struct Bet(poly::Trade);

#[test]
fn addresses_links_and_ids_are_read_and_anything_else_is_named() {
    let upper = FIRST.to_uppercase().replace("0X", "0x");
    let text = format!(
        "{upper} 甲\n\
         https://polymarket.com/profile/{SECOND}?tab=activity，乙 二号\n\
         \n\
         poly-{FIRST} 又一次\n\
         0x00000000000000000000000000000000000b0b03 0x00000000000000000000000000000000000b0b04\n\
         https://polymarket.com/@0x00000000000000000000000000000000000b0b05\n\
         https://polymarket.com/zh/profile/0x00000000000000000000000000000000000b0b06/\n\
         0x1234 太短\n\
         https://polymarket.com/@somebody\n\
         https://polymarket.com.example/profile/0x00000000000000000000000000000000000b0b07\n\
         只有名字"
    );
    let (items, bad) = poly::parse(&text, true);
    let last = |n: u8| format!("0x00000000000000000000000000000000000b0b0{n}");
    let read = |items: &[Item]| -> Vec<(String, bool, String)> {
        let each = items.iter().cloned();
        each.map(|i| (i.address, i.follow, i.name)).collect()
    };
    let expected = [
        item(FIRST, true, "甲"),
        item(SECOND, true, "乙 二号"),
        item(&last(3), true, ""),
        item(&last(4), true, ""),
        item(&last(5), true, ""),
        item(&last(6), true, ""),
    ];
    assert_eq!(read(&items), read(&expected));
    assert_eq!(
        bad,
        [
            "0x1234",
            "https://polymarket.com/@somebody",
            // Clipped, as anything that long is.
            "https://polymarket.com.example/profile/0x00000000000000000000000",
            "只有名字",
        ]
    );
    assert!(!poly::parse(FIRST, false).0[0].follow);
    // Only what cannot be a wallet here is taken for an account there without being told.
    assert_eq!(
        poly::linked(&format!("POLY-{FIRST}")).as_deref(),
        Some(FIRST)
    );
    let page = format!("https://polymarket.com/profile/{SECOND}");
    assert_eq!(poly::linked(&page).as_deref(), Some(SECOND));
    assert_eq!(poly::linked(FIRST), None);
    assert!(poly::has_link(&page) && !poly::has_link(FIRST));
    assert_eq!(
        poly::wallet(&format!("Poly-{upper}")).unwrap(),
        poly::id(FIRST)
    );
    assert_eq!(poly::wallet(&upper).unwrap(), FIRST);
    assert!(poly::wallet("poly-0x12").is_err() && poly::wallet("poly").is_err());
}

#[test]
fn the_list_says_what_a_change_does_and_saves_it_only_as_checked() -> Result<()> {
    let mut s = Sim::new()?;
    let (t, cfg) = (s.t, s.e.cfg.clone());
    let both = [item(FIRST, true, "甲"), item(SECOND, false, "")];
    let p = poly::preview(&s.c, &cfg, &both, false, t)?;
    assert_eq!(
        p.lines,
        [
            format!("添加，跟单：甲 {FIRST}"),
            format!("添加，只观察：{SECOND}")
        ]
    );
    assert_eq!((p.count, p.save.len(), p.problems.len()), (1, 2, 0));
    // A look saves nothing.
    assert!(poly::accounts(&s.c)?.is_empty());

    let text = s.change(&both, false, t)?;
    assert!(
        text.starts_with("来自网页控制台：Poly 名单已修改\n"),
        "{text}"
    );
    assert!(text.contains("现在跟单 1 个 Poly 账号，只观察 1 个。它们在 Polymarket"));
    let told = s.alerts(poly::CHANGED)?;
    assert!(told.len() == 1 && told[0].ends_with(&text), "{told:?}");
    let list = poly::accounts(&s.c)?;
    assert_eq!((list[FIRST].follow, list[FIRST].added_ms), (true, t));
    assert!(!list[SECOND].follow);
    assert_eq!(
        poly::followed(&s.c)?.into_iter().collect::<Vec<_>>(),
        [poly::id(FIRST)]
    );
    assert!(poly::follows(&s.c, &poly::id(FIRST))?);
    // The same address as a wallet here is another trader.
    assert!(!poly::follows(&s.c, FIRST)? && !poly::follows(&s.c, &poly::id(SECOND))?);
    let labels = poly::labels(&s.c)?;
    assert_eq!(labels[&poly::id(FIRST)], "甲（Poly）");
    assert_eq!(labels[&poly::id(SECOND)], "Poly 0x000000…");

    // Checked against a list that has changed since.
    let e = db::write(&mut s.c, |c| {
        poly::change(c, &cfg, &both, true, By::Web, t, &p.revision)
    });
    assert_eq!(refusal(e.unwrap_err()), "Poly 名单刚被改过，请重新发送");

    // The name an account goes by there stands in for a missing note, never for one given.
    db::write(&mut s.c, |c| {
        poly::learn_name(c, SECOND, "alias")?;
        poly::learn_name(c, FIRST, "other")
    })?;
    let labels = poly::labels(&s.c)?;
    assert_eq!(labels[&poly::id(FIRST)], "甲（Poly）");
    assert_eq!(labels[&poly::id(SECOND)], "alias（Poly）");
    let context = |s: &Sim, a: &str| -> Result<Option<String>> {
        db::get(&s.c, &format!("context:{}", poly::id(a)))
    };
    assert_eq!(
        context(&s, SECOND)?.as_deref(),
        Some("alias（Poly） · 仅观察")
    );

    let again = [
        item(FIRST, true, ""),
        item(SECOND, true, "乙"),
        item("0x4bfb41d5b3570defd03c39a9a4d8de6bd8b8982e", true, ""),
        item("0x000000000000000000000000000000000000dead", true, ""),
    ];
    let p = poly::preview(&s.c, &cfg, &again, false, t)?;
    assert_eq!(p.lines[0], format!("已经是跟单，没有改动：甲 {FIRST}"));
    assert_eq!(p.lines[1], format!("改为跟单：乙 {SECOND}"));
    assert!(p.lines[2].starts_with("不能添加：0x4bfb"), "{:?}", p.lines);
    assert!(p.lines[3].starts_with("不能添加：0x0000"), "{:?}", p.lines);
    assert_eq!((p.count, p.save.len()), (2, 1));
    s.change(&again, false, t + 1000)?;
    let list = poly::accounts(&s.c)?;
    // It counts from the day it was added, also when it is copied later.
    assert_eq!(
        (list[SECOND].name.as_str(), list[SECOND].added_ms),
        ("乙", t)
    );
    assert_eq!(context(&s, SECOND)?.as_deref(), Some("乙（Poly） · 跟单中"));

    // Its own limits go with it. The name stays for the rounds it has been in.
    let rule = WalletRule {
        max_order: Some(a("2")),
        ..WalletRule::default()
    };
    let id = poly::id(SECOND);
    db::write(&mut s.c, |c| risk::set_wallet_rule(c, &id, Some(rule), t))?;
    assert!(risk::wallet_rules(&s.c)?.contains_key(&id));
    let track = |s: &Sim| NetTrackState::load(&s.c, &s.m.id, &id, U);
    db::put(
        &s.c,
        &NetTrackState::key(&s.m.id, &id, U),
        &NetTrackState::new(&s.m.id, &id, U, t),
    )?;
    assert!(track(&s)?.is_some());
    let gone = [
        item(SECOND, false, ""),
        item(&FIRST.replace("b01", "b0f"), false, ""),
    ];
    let p = poly::preview(&s.c, &cfg, &gone, true, t)?;
    assert_eq!(p.lines[0], format!("移除：乙 {SECOND}"));
    assert!(p.lines[1].starts_with("不在 Poly 名单里，没有改动"));
    s.change(&gone, true, t + 2000)?;
    assert_eq!(poly::accounts(&s.c)?.len(), 1);
    assert!(!risk::wallet_rules(&s.c)?.contains_key(&id) && track(&s)?.is_none());
    assert_eq!(poly::labels(&s.c)?[&id], "乙（Poly）");
    let nothing = s.change(&[item(SECOND, false, "")], true, t + 3000);
    assert_eq!(refusal(nothing.unwrap_err()), "没有需要保存的改动");
    Ok(())
}

#[test]
fn a_full_list_and_rounds_that_polymarket_names_otherwise_are_refused() -> Result<()> {
    let mut s = Sim::new()?;
    let t = s.t;
    let many = (0..=poly::MOST)
        .map(|i| item(&format!("0x{:040x}", 0xb0b_100 + i), false, ""))
        .collect::<Vec<_>>();
    let e = s.change(&many, false, t).unwrap_err();
    assert_eq!(refusal(e), "Poly 账号最多 20 个，保存后会有 21 个");
    s.change(&many[1..], false, t)?;
    assert_eq!(poly::accounts(&s.c)?.len(), poly::MOST);
    // Nobody is added to a full list, and one on it can still be changed or removed.
    assert!(s.change(&many[..1], false, t).is_err());
    let mut one = many[1].clone();
    one.follow = true;
    s.change(&[one.clone()], false, t)?;
    s.change(&[one.clone()], true, t)?;
    s.e.cfg.seconds = 3600;
    let e = s.change(&[one.clone()], false, t).unwrap_err();
    assert!(refusal(e).contains("60 分钟一场的市场"));
    s.change(&many[2..3], true, t)?;
    s.e.cfg.seconds = 900;
    assert_eq!(poly::series(&s.e.cfg).as_deref(), Some("btc-updown-15m-"));
    s.change(&[one], false, t)?;
    // One that is too long already, from a version that allowed more, can be shortened.
    let mut list = poly::accounts(&s.c)?;
    for i in 0..3 {
        list.insert(format!("0x{:040x}", 0xb0b_200 + i), Default::default());
    }
    db::put(&s.c, poly::ACCOUNTS, &list)?;
    assert!(list.len() > poly::MOST + 1);
    s.change(&many[3..4], true, t)?;
    assert!(s.change(&many[3..4], false, t).is_err());
    Ok(())
}

#[test]
fn a_trade_of_the_service_is_read_and_a_broken_one_is_refused() -> Result<()> {
    let tx = keccak("one");
    let service = json!({
        "proxy_wallet": FIRST.to_uppercase().replace("0X", "0x"), "side": "BUY",
        "token_id": "1", "condition_id": keccak("c"), "size": 12.5, "price": 0.5200000000000001,
        "timestamp": 1_800_000_123, "title": "Bitcoin Up or Down", "slug": "btc-updown-5m-1800000000",
        "outcome": "Up", "outcome_index": 0, "name": " alias ", "pseudonym": "Some-One",
        "transaction_hash": tx.to_uppercase().replace("0X", "0x"),
    });
    let x = poly::trade(&service)?;
    assert_eq!((x.account.as_str(), x.outcome), (FIRST, Some(U)));
    assert_eq!((x.qty, x.cash, x.side), (a("12.5"), a("6.5"), Buy));
    // It does not say whether the account took an offer.
    assert_eq!(x.taker, None);
    assert_eq!((x.time, x.name.as_str()), (1_800_000_123_000, "alias"));
    assert_eq!(
        x.key(),
        format!("poly:{tx}:{FIRST}:btc-updown-5m-1800000000:U:BUY")
    );
    assert_eq!(
        poly::round_start("btc-updown-5m-", &x.slug),
        Some(1_800_000_000_000)
    );
    assert_eq!(
        poly::round_name("btc-updown-5m-", 1_800_000_000_000),
        x.slug
    );
    for other in [
        "eth-updown-5m-1800000000",
        "btc-updown-5m-18000000000",
        "btc-updown-5m-18000000x0",
        "btc-updown-15m-1800000000",
        "btc-updown-5m-",
        "",
    ] {
        assert_eq!(poly::round_start("btc-updown-5m-", other), None, "{other}");
    }
    // A market about something else, and an account that has chosen no name.
    let mut v = service.clone();
    (v["outcome"], v["name"]) = (json!("Yes"), json!(format!("{FIRST}-1800000000000")));
    let x = poly::trade(&v)?;
    assert_eq!((x.outcome, x.name.as_str()), (None, ""));
    assert!(x.key().ends_with(":-:BUY"));
    for (field, wrong) in [
        ("transaction_hash", json!("")),
        ("transaction_hash", Value::Null),
        ("proxy_wallet", json!("0x12")),
        ("side", json!("HOLD")),
        ("size", json!(0)),
        ("size", json!(-1.5)),
        ("size", json!("NaN")),
        ("price", json!(1)),
        ("price", json!(0.0000001)),
        ("timestamp", Value::Null),
    ] {
        let mut v = service.clone();
        v[field] = wrong.clone();
        assert!(poly::trade(&v).is_err(), "{field} {wrong}");
    }
    Ok(())
}

/// What an exchange there logs of an order: 12.5 shares for 6.5 dollars, in millionths.
fn logged(sale: bool, taker: &str) -> Log {
    let mut paid = [6_500_000, 12_500_000];
    if sale {
        paid.reverse();
    }
    let words = [u64::from(sale), 77, paid[0], paid[1], 9, 0, 0];
    Log {
        address: poly::EXCHANGES[0].to_uppercase().replace("0X", "0x"),
        transaction_hash: keccak("one").to_uppercase().replace("0X", "0x"),
        block_number: "0x5".into(),
        log_index: "0x1".into(),
        block_timestamp: Some(format!("0x{:x}", 1_800_000_123)),
        block_hash: None,
        removed: false,
        topics: vec![
            poly::FILLED.clone(),
            keccak("order"),
            topic_address(FIRST),
            topic_address(taker),
        ],
        data: words
            .iter()
            .fold("0x".to_owned(), |s, w| s + &format!("{w:064x}")),
    }
}

#[test]
fn a_fill_is_read_from_the_log_of_an_exchange() -> Result<()> {
    // The hash of the event as both exchanges log it.
    assert_eq!(
        *poly::FILLED,
        "0xd543adfd945773f1a62f74f0ee55a5e3b9b1a28262980ba90b1a89f2ea84d8ee"
    );
    let x = poly::piece(&logged(false, poly::EXCHANGES[0]))?.unwrap();
    assert_eq!((x.order, x.token.as_str()), (keccak("order"), "77"));
    let mut t = x.trade;
    assert_eq!(
        (t.account.as_str(), t.tx.as_str()),
        (FIRST, &*keccak("one"))
    );
    assert_eq!((t.side, t.qty, t.cash), (Buy, a("12.5"), a("6.5")));
    assert_eq!((t.time, t.taker), (1_800_000_123_000, Some(true)));
    // Which market it is, the log does not say. With that it goes by the same key as the
    // trade that the service has.
    assert_eq!((t.slug.as_str(), t.outcome), ("", None));
    (t.slug, t.outcome) = ("btc-updown-5m-1800000000".into(), Some(U));
    let same = json!({
        "proxy_wallet": FIRST, "side": "BUY", "size": 12.5, "price": 0.52, "outcome": "Up",
        "timestamp": 1_800_000_123, "slug": t.slug, "transaction_hash": keccak("one"),
    });
    assert_eq!(t.key(), poly::trade(&same)?.key());

    let t = poly::piece(&logged(true, poly::EXCHANGES[0]))?
        .unwrap()
        .trade;
    assert_eq!((t.side, t.qty, t.cash), (Sell, a("12.5"), a("6.5")));
    // Somebody else took the offer of the account. The exchange that logs it counts: the
    // other one is somebody as well.
    for taker in [SECOND, poly::EXCHANGES[1]] {
        let t = poly::piece(&logged(false, taker))?.unwrap().trade;
        assert_eq!(t.taker, Some(false), "{taker}");
    }
    let mut older = logged(false, poly::EXCHANGES[1]);
    older.address = poly::EXCHANGES[1].to_owned();
    assert_eq!(poly::piece(&older)?.unwrap().trade.taker, Some(true));

    // A reorganisation has undone it.
    let mut undone = logged(false, SECOND);
    undone.removed = true;
    assert_eq!(poly::piece(&undone)?, None);
    type Spoil = fn(&mut Log);
    let wrong: [(&str, Spoil); 8] = [
        ("another contract", |l| l.address = FIRST.into()),
        ("another event", |l| l.topics[0] = keccak("other")),
        ("a topic too few", |l| drop(l.topics.pop())),
        ("a word too few", |l| l.data.truncate(2 + 6 * 64)),
        ("neither side", |l| {
            l.data.replace_range(65..66, "2");
        }),
        ("nothing paid", |l| {
            l.data
                .replace_range(2 + 2 * 64..2 + 3 * 64, &"0".repeat(64));
        }),
        // A dollar for a share, or more than any amount can be.
        ("no price", |l| {
            let paid = l.data[2 + 3 * 64..2 + 4 * 64].to_owned();
            l.data.replace_range(2 + 2 * 64..2 + 3 * 64, &paid);
        }),
        ("no time", |l| l.block_timestamp = None),
    ];
    for (what, spoil) in wrong {
        let mut l = logged(false, SECOND);
        spoil(&mut l);
        assert!(poly::piece(&l).is_err(), "{what}");
    }
    let mut l = logged(false, SECOND);
    l.data
        .replace_range(2 + 3 * 64..2 + 4 * 64, &"f".repeat(64));
    assert!(poly::piece(&l).is_err());
    Ok(())
}

#[test]
fn the_tokens_of_a_round_are_read_from_its_market() -> Result<()> {
    let market = json!({
        "slug": "btc-updown-5m-1800000000", "outcomes": "[\"Up\", \"Down\"]",
        "clobTokenIds": "[\"007\", \"11579208923731619542357098500868790785326998466564\"]",
    });
    let read = |v: &Value| poly::tokens("btc-updown-5m-", v);
    let start = 1_800_000_000_000;
    let long = "11579208923731619542357098500868790785326998466564";
    assert_eq!(
        read(&market)?,
        [("7".to_owned(), (start, U)), (long.to_owned(), (start, D))]
    );
    let with = |field: &str, v: Value| {
        let mut m = market.clone();
        m[field] = v;
        m
    };
    let turned = read(&with("outcomes", json!("[\"Down\", \"Up\"]")))?;
    assert_eq!((turned[0].1, turned[1].1), ((start, D), (start, U)));
    // Any other market is of no interest.
    for slug in [
        json!("btc-updown-15m-1800000000"),
        json!("rain"),
        Value::Null,
    ] {
        assert!(read(&with("slug", slug))?.is_empty());
    }
    for (field, wrong) in [
        ("outcomes", json!("[\"Yes\", \"No\"]")),
        ("outcomes", json!("[\"Up\", \"Up\"]")),
        ("outcomes", json!("[\"Up\"]")),
        ("outcomes", json!(["Up", "Down"])),
        ("clobTokenIds", json!("[\"7\", \"7\"]")),
        ("clobTokenIds", json!("[\"7\", \"x\"]")),
        ("clobTokenIds", json!("[]")),
        ("clobTokenIds", Value::Null),
    ] {
        let m = with(field, wrong.clone());
        assert!(read(&m).is_err(), "{field} {wrong}");
    }
    Ok(())
}

/// The switch for offers of a followed account that others take covers Polymarket as well.
#[test]
fn a_bet_by_an_offer_that_was_taken_is_copied_only_when_that_is_on() -> Result<()> {
    let mut s = Sim::copying()?;
    let offered = |s: &mut Sim, taker: Option<bool>| {
        let mut bet = s.trade(Buy, U, "1000", "0.5", 2000);
        bet.0.taker = taker;
        s.reason(&bet)
    };
    s.risk(|r| r.follow_maker_buys = false)?;
    // Without a word on it, it is not taken for the kind that is copied.
    for taker in [Some(false), None] {
        assert_eq!(offered(&mut s, taker)?, "被动买入");
    }
    // It counts as what the account holds all the same.
    assert_eq!((s.held()?, s.target(U)?), (ZERO, a("2000")));
    s.risk(|r| r.follow_maker_buys = true)?;
    assert_eq!(offered(&mut s, Some(false))?, "BUY");
    assert!(s.held()? > ZERO);
    Ok(())
}

#[test]
fn the_ledger_gets_only_what_it_does_not_have_of_an_order() -> Result<()> {
    let mut s = Sim::copying()?;
    let bet = s.trade(Buy, U, "1000", "0.5", 2000);
    let total = |qty: &str, cash: &str| Total {
        qty: a(qty),
        cash: a(cash),
    };
    let ids = |s: &Sim| -> Result<Vec<String>> {
        let mut q =
            s.c.prepare("SELECT id FROM raw WHERE source='poly' ORDER BY id")?;
        let rows = q.query_map([], |r| r.get(0))?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    };
    s.give_total(&bet, total("600", "300"), false)?.unwrap();
    assert_eq!(s.target(U)?, a("600"));
    // The other source tells of the same pieces, one of them rounded in its own way.
    assert!(s.give_total(&bet, total("600", "300"), false)?.is_none());
    assert!(
        s.give_total(&bet, total("600.009999", "300"), false)?
            .is_none()
    );
    assert_eq!(s.target(U)?, a("600"));
    // And later of a piece that nobody had told of.
    s.give_total(&bet, total("1000", "508"), false)?.unwrap();
    assert_eq!(s.target(U)?, a("1000"));
    let key = bet.0.key();
    assert_eq!(ids(&s)?, [format!("{key}:0"), format!("{key}:1")]);
    let last: String = s.c.query_row(
        "SELECT payload FROM raw WHERE id=?",
        [format!("{key}:1")],
        |r| r.get(0),
    )?;
    let last: Fill = serde_json::from_str(&last)?;
    assert_eq!((last.qty, last.cash), (a("400"), a("208")));
    // Given to it a second time, a piece is not taken again.
    let o = Observation {
        fill: &last,
        market: &s.m,
        book: Some(&s.b),
        observed: s.t,
        now: s.t,
        history: false,
    };
    let twice = db::write(&mut s.c, |c| s.e.ingest_poly(c, o, Hold::default()))?;
    assert_eq!((twice.reason, s.target(U)?), ("重复", a("1000")));
    // Less than before, from a source that does not have them all.
    assert!(s.give_total(&bet, total("50", "25"), false)?.is_none());
    // The other side of the round in the same transaction is another order.
    let mut other = bet.clone();
    other.0.outcome = Some(D);
    s.give_total(&other, total("10", "5"), false)?.unwrap();
    assert_eq!((s.target(U)?, s.target(D)?), (a("1000"), a("10")));
    Ok(())
}

#[test]
fn a_bet_there_buys_the_same_side_of_the_same_round_here_and_a_sale_sells_it() -> Result<()> {
    for dir in [U, D] {
        let mut s = Sim::copying()?;
        let bet = s.trade(Buy, dir, "1000", "0.5", 3000);
        assert_eq!(s.reason(&bet)?, "BUY");
        let held = s.held()?;
        assert!(held > ZERO);
        let p = Portfolio::load(&s.c, &s.e.cfg, s.t)?;
        assert!(p.positions.values().all(|p| p.dir == dir));
        // The message names the account and leads to its page and its transaction there.
        let told = s.told()?;
        assert_eq!((told.len(), told[0].0.as_str()), (1, "首笔观察"));
        for part in [
            "甲（Poly）",
            "跟单中",
            "https://polymarket.com/profile/0x",
            &format!("https://polygonscan.com/tx/{}", bet.0.tx),
        ] {
            assert!(told[0].1.contains(part), "{part}: {}", told[0].1);
        }
        assert!(!told[0].1.contains("poly-0x") && !told[0].1.contains("bscscan"));
        s.advance(4000);
        let sale = s.trade(Sell, dir, "250", "0.5", 3000);
        assert_eq!(s.reason(&sale)?, "SELL");
        assert_eq!(s.held()?, held.ratio(a("3"), a("4"))?);
        let sale = s.trade(Sell, dir, "750", "0.5", 1000);
        assert_eq!(s.reason(&sale)?, "SELL");
        assert_eq!(s.held()?, ZERO);
        assert!(!s.paused()? && !s.locked()?);
        let kinds = s.told()?.into_iter().map(|x| x.0).collect::<Vec<_>>();
        assert_eq!(kinds, ["首笔观察", "模拟跟单", "模拟跟单"]);
    }
    Ok(())
}

#[test]
fn we_hold_the_set_share_of_what_the_account_holds_there() -> Result<()> {
    let ratio = a("0.01");
    let copying = || -> Result<Sim> {
        let s = Sim::copying()?;
        s.risk(|r| {
            (r.sizing_mode, r.ratio) = (SizingMode::TargetNetPosition, ratio);
            (r.max_order, r.max_market) = (a("100"), a("500"));
            (r.capital, r.loss, r.instant_follow) = (a("1000"), a("1000"), true);
        })?;
        Ok(s)
    };
    // What we hold may be off by what the fee and the lot size of an order leave.
    let near = |s: &Sim, want: &str| -> Result<()> {
        let (held, want) = (s.held()?, a(want));
        let off = held.saturating_sub(want).max(want.saturating_sub(held));
        assert!(off <= a("0.02"), "{held} instead of {want}");
        Ok(())
    };
    let mut s = copying()?;
    let bet = s.trade(Buy, U, "2000", "0.5", 3000);
    assert_eq!(s.reason(&bet)?, "BUY");
    near(&s, "20")?;
    // Told of again by the other source, it is no second bet.
    assert!(s.give(&bet, false)?.is_none());
    near(&s, "20")?;
    s.advance(4000);
    let more = s.trade(Buy, U, "3000", "0.5", 3000);
    assert_eq!(s.reason(&more)?, "BUY");
    near(&s, "50")?;
    s.advance(4000);
    let sale = s.trade(Sell, U, "2500", "0.5", 3000);
    assert_eq!(s.reason(&sale)?, "SELL");
    near(&s, "25")?;
    s.advance(4000);
    let sale = s.trade(Sell, U, "2500", "0.5", 3000);
    assert_eq!(s.reason(&sale)?, "SELL");
    assert_eq!(s.held()?, ZERO);
    assert!(!s.paused()? && !s.locked()?);

    // Bets from before Predict opens the round are not copied, and what is bought later
    // does not make up for them.
    let mut s = copying()?;
    let ago = s.t - s.m.trade_open() + 60_000;
    let early = s.trade(Buy, U, "2000", "0.5", ago);
    assert_eq!(s.reason(&early)?, "Predict 还没开放这一场");
    let bet = s.trade(Buy, U, "3000", "0.5", 2000);
    assert_eq!(s.reason(&bet)?, "BUY");
    near(&s, "30")?;
    s.advance(4000);
    // A sale there takes the same part of ours.
    let sale = s.trade(Sell, U, "2500", "0.5", 2000);
    assert_eq!(s.reason(&sale)?, "SELL");
    near(&s, "15")?;

    // Held there before the bot could see it: as with an account on Predict, the next
    // position from nothing is the first one that is copied.
    let mut s = copying()?;
    let before = s.trade(Buy, U, "2000", "0.5", 5000);
    assert_eq!(s.give(&before, true)?.unwrap().reason, "历史补账");
    let bet = s.trade(Buy, U, "3000", "0.5", 2000);
    assert_eq!(s.reason(&bet)?, "等待目标新轮开仓");
    s.advance(4000);
    let sale = s.trade(Sell, U, "5000", "0.5", 2000);
    s.reason(&sale)?;
    s.advance(4000);
    let bet = s.trade(Buy, U, "1000", "0.5", 2000);
    assert_eq!(s.reason(&bet)?, "BUY");
    near(&s, "10")?;
    Ok(())
}

/// Following an account by share of its net position, 1 % of it.
fn by_share(r: &mut Risk) {
    (r.sizing_mode, r.ratio) = (SizingMode::TargetNetPosition, a("0.01"));
    (r.max_order, r.max_market) = (a("120"), a("600"));
    (r.capital, r.loss, r.instant_follow) = (a("2000"), a("2000"), true);
}

/// An order on Polymarket is often filled by several transactions of one block, and a bet
/// made with several orders. Decided on one after the other, the first part would get our
/// order, and the rest would wait for what becomes of that.
#[test]
fn the_parts_of_a_bet_that_come_together_get_one_order() -> Result<()> {
    let mut s = Sim::copying()?;
    s.risk(by_share)?;
    let parts = [
        (s.trade(Buy, U, "1000", "0.5", 3000), "0xa1"),
        (s.trade(Buy, U, "500", "0.52", 3000), "0xA1"),
        (s.trade(Buy, U, "1500", "0.5", 3000), "0xb2"),
    ];
    let mut news = s.news(&parts)?;
    // Each was seen at a time of its own, and the bet when the first of them was.
    for ((_, seen), ago) in news.iter_mut().zip([10, 30, 20]) {
        *seen -= ago;
    }
    let d = s.give_together(&news)?;
    assert_eq!(d.reason, "BUY");
    assert_eq!((s.count("decisions")?, s.count("intents")?), (1, 1));
    let sql = "SELECT (SELECT observed_ms FROM decisions),observed_ms FROM raw WHERE id=?";
    for (part, seen) in &news {
        let row =
            s.c.query_row(sql, [&part.id], |r| Ok((r.get(0)?, r.get(1)?)))?;
        assert_eq!(row, (s.t - 30, *seen));
    }
    assert_eq!(s.target(U)?, a("3000"));
    let held = s.held()?;
    assert!(held > a("29.9") && held <= a("30"), "{held}");
    // By the price that all of it has cost the account.
    let order = s.last_order()?;
    let (cost, all) = (a("1510"), a("3000"));
    assert_eq!(order.vwap, cost.ratio(a("1"), all)?);
    // The decision goes by the last part, and says which the others are.
    let ids = news.iter().map(|(f, _)| f.id.clone()).collect::<Vec<_>>();
    assert_eq!(order.source, ids[2]);
    let said = db::get::<Vec<String>>(&s.c, &format!("components:{}", ids[2]))?;
    assert_eq!(said, Some(ids));
    assert_eq!(s.count("raw WHERE source='poly'")?, 3);
    let ours = s.ours()?;
    assert_eq!(
        (&ours.buy_order_hashes[..], ours.adds),
        (&["0xa1", "0xb2"].map(String::from)[..], 0)
    );
    // None of it is news any more.
    for (bet, _) in &parts {
        assert!(s.give(bet, false)?.is_none());
    }

    // What comes later of these orders is no bet of its own, one at a time or together.
    s.advance(3000);
    let late = [
        (s.trade(Buy, U, "1000", "0.5", 2000), "0xB2"),
        (s.trade(Buy, U, "1000", "0.5", 2000), "0xa1"),
    ];
    let news = s.news(&late)?;
    assert_eq!(s.give_together(&news)?.reason, "BUY");
    assert_eq!(s.ours()?.adds, 0);
    // That of any other is.
    s.advance(3000);
    let other = [
        (s.trade(Buy, U, "1000", "0.5", 2000), "0xc3"),
        (s.trade(Buy, U, "1000", "0.5", 2000), "0xd4"),
    ];
    let news = s.news(&other)?;
    assert_eq!(s.give_together(&news)?.reason, "BUY");
    let ours = s.ours()?;
    assert_eq!((ours.adds, ours.buy_order_hashes.len()), (1, 4));
    assert!(ours.qty > a("69.7") && ours.qty <= a("70"), "{}", ours.qty);
    // So is one that is made of both.
    s.advance(3000);
    let both = [
        (s.trade(Buy, U, "1000", "0.5", 2000), "0xa1"),
        (s.trade(Buy, U, "1000", "0.5", 2000), "0xe5"),
    ];
    let news = s.news(&both)?;
    assert_eq!(s.give_together(&news)?.reason, "BUY");
    let ours = s.ours()?;
    assert_eq!((ours.adds, ours.buy_order_hashes.len()), (2, 5));
    assert!(!s.paused()? && !s.locked()?);
    Ok(())
}

/// A part that the ledger has already counts once, and a bet is of one side of one round.
#[test]
fn a_part_of_a_bet_counts_once_and_nothing_else_is_put_with_it() -> Result<()> {
    let mut s = Sim::copying()?;
    s.risk(by_share)?;
    let parts = [
        (s.trade(Buy, U, "1000", "0.5", 3000), "0xa1"),
        (s.trade(Buy, U, "2000", "0.5", 3000), "0xa1"),
    ];
    let news = s.news(&parts)?;
    assert_eq!(s.give_together(&news[..1])?.reason, "BUY");
    assert_eq!(s.give_together(&news[..1])?.reason, "重复");
    assert_eq!((s.target(U)?, s.count("decisions")?), (a("1000"), 1));
    assert_eq!(s.give_together(&news)?.reason, "BUY");
    assert_eq!((s.target(U)?, s.count("decisions")?), (a("3000"), 2));
    // One new part is a fill like any other.
    assert_eq!(s.count("kv WHERE key LIKE 'components:%'")?, 0);

    let (first, t) = (news[0].clone(), s.t);
    let other = |change: fn(&mut Fill)| {
        let mut f = first.0.clone();
        f.id += "x";
        change(&mut f);
        (f, t)
    };
    for other in [
        other(|f| f.dir = D),
        other(|f| f.side = Sell),
        other(|f| f.time += 1000),
        other(|f| f.taker = false),
        other(|f| f.market += "0"),
        other(|f| f.wallet = poly::id(SECOND)),
    ] {
        let e = s.give_together(&[news[0].clone(), other]).unwrap_err();
        assert!(e.to_string().contains("不是同一笔下注"), "{e:#}");
    }
    assert_eq!((s.target(U)?, s.count("decisions")?), (a("3000"), 2));
    Ok(())
}

#[test]
fn which_buys_are_of_one_bet_depends_on_how_the_account_is_followed() -> Result<()> {
    let mut s = Sim::copying()?;
    let parts = [
        (s.trade(Buy, U, "1000", "0.5", 3000), "0xa1"),
        (s.trade(Buy, U, "1000", "0.5", 3000), "0xA1"),
        (s.trade(Buy, U, "1000", "0.5", 3000), "0xb2"),
        (s.trade(Buy, U, "1000", "0.5", 3000), ""),
        (s.trade(Buy, U, "1000", "0.5", 3000), ""),
    ];
    let f = s.news(&parts)?.into_iter().map(|x| x.0).collect::<Vec<_>>();
    // By what an order cost the account, every one counts for itself.
    let rule = s.e.one_bet(&s.c, &f[0], s.t)?;
    assert!(rule.joins(&f[0], &f[1]));
    for (x, y) in [(0, 2), (0, 3), (3, 4)] {
        assert!(!rule.joins(&f[x], &f[y]), "{x} {y}");
    }
    // By share of what it holds, whatever it does on one side is one bet.
    s.risk(by_share)?;
    let rule = s.e.one_bet(&s.c, &f[0], s.t)?;
    for (x, y) in [(0, 1), (0, 2), (0, 3), (3, 4)] {
        assert!(rule.joins(&f[x], &f[y]), "{x} {y}");
    }
    // That is set for an account by itself as well.
    s.risk(|r| r.sizing_mode = SizingMode::TargetCash)?;
    assert!(!s.e.one_bet(&s.c, &f[0], s.t)?.joins(&f[0], &f[2]));
    let rules = BTreeMap::from([(
        poly::id(FIRST),
        WalletRule {
            sizing_mode: Some(SizingMode::TargetNetPosition),
            ratio: Some(a("0.01")),
            ..Default::default()
        },
    )]);
    db::put(&s.c, "wallet_rules", &rules)?;
    assert!(s.e.one_bet(&s.c, &f[0], s.t)?.joins(&f[0], &f[2]));
    s.c.execute("DELETE FROM kv WHERE key='wallet_rules'", [])?;
    // A bet that took an offer and one that waited for somebody are two: whether the second
    // kind is copied is set by itself. So are those of two blocks, or of two accounts.
    s.risk(by_share)?;
    let rule = s.e.one_bet(&s.c, &f[0], s.t)?;
    let but = |change: fn(&mut Fill)| {
        let mut f = f[1].clone();
        change(&mut f);
        f
    };
    for other in [
        but(|f| f.taker = false),
        but(|f| f.time += 1000),
        but(|f| f.dir = D),
        but(|f| f.side = Sell),
        but(|f| f.market += "0"),
        but(|f| f.wallet = poly::id(SECOND)),
    ] {
        assert!(!rule.joins(&f[0], &other), "{other:?}");
    }
    // What is new of an order we have bought with is no bet of its own, that of any other is
    // one. So they stay apart, or the first would take one of the adds that are left.
    let news = s.news(&parts[..1])?;
    assert_eq!(s.give_together(&news)?.reason, "BUY");
    let rule = s.e.one_bet(&s.c, &f[1], s.t)?;
    assert!(!rule.joins(&f[1], &f[2]) && !rule.joins(&f[2], &f[1]));
    assert!(rule.joins(&f[0], &f[1]) && rule.joins(&f[2], &f[3]));
    Ok(())
}

/// Parts that come when a later sale is known already are only taken in, as they are one by
/// one.
#[test]
fn a_bet_that_comes_after_a_later_sale_is_taken_in_part_by_part() -> Result<()> {
    let after = |together: bool| -> Result<_> {
        let mut s = Sim::copying()?;
        s.risk(by_share)?;
        let bet = s.trade(Buy, U, "1000", "0.5", 9000);
        assert_eq!(s.reason(&bet)?, "BUY");
        let sale = s.trade(Sell, U, "1200", "0.5", 3000);
        s.reason(&sale)?;
        let parts = [
            (s.trade(Buy, U, "150", "0.5", 5000), ""),
            (s.trade(Buy, U, "300", "0.5", 5000), ""),
            (s.trade(Buy, U, "100", "0.5", 5000), ""),
        ];
        if together {
            let news = s.news(&parts)?;
            s.give_together(&news)?;
        } else {
            for (bet, _) in &parts {
                s.reason(bet)?;
            }
        }
        let sql = "SELECT group_concat(reason||history,';') FROM decisions";
        let reasons = s.c.query_row(sql, [], |r| r.get::<_, String>(0))?;
        assert!(!s.paused()? && !s.locked()?);
        Ok((reasons, s.target(U)?, s.held()?, s.count("intents")?))
    };
    let (one, all) = (after(false)?, after(true)?);
    assert_eq!(one, all);
    // Of the 550 shares the sale had used up 200.
    assert_eq!(all.1, a("350"));
    Ok(())
}

#[test]
fn an_account_that_is_only_watched_is_told_of_and_not_copied() -> Result<()> {
    let mut s = Sim::new()?;
    s.change(&[item(FIRST, false, "")], false, s.m.start - 60_000)?;
    let bet = s.trade(Buy, U, "1000", "0.5", 2000);
    assert_eq!(s.reason(&bet)?, "仅观察");
    let first = s.alerts("首笔观察")?;
    assert_eq!(first.len(), 1);
    assert!(first[0].contains("Poly 0x000000…"), "{}", first[0]);
    let bet = s.trade(Buy, U, "10", "0.5", 1000);
    assert_eq!(s.reason(&bet)?, "仅观察");
    assert_eq!(s.alerts("首笔观察")?.len(), 1);
    assert_eq!((s.held()?, s.target(U)?), (ZERO, a("1010")));
    // Copied from now on.
    s.change(&[item(FIRST, true, "")], false, s.t)?;
    s.advance(5000);
    let bet = s.trade(Buy, U, "1000", "0.5", 1000);
    assert_eq!(s.reason(&bet)?, "BUY");
    Ok(())
}

/// What the bot knew of an account the last time it followed it says nothing about what the
/// account has done since. The same goes for one on Predict.
#[test]
fn an_account_followed_again_is_waited_for_until_it_starts_anew() -> Result<()> {
    let id = poly::id(FIRST);
    let mut s = Sim::copying()?;
    s.risk(|r| {
        (r.sizing_mode, r.ratio) = (SizingMode::TargetNetPosition, a("0.1"));
        (r.instant_follow, r.allow_manual_takeover) = (true, true);
    })?;
    let track = |s: &Sim| -> Result<NetTrackState> {
        NetTrackState::load(&s.c, &s.m.id, &id, U)?.context("nothing noted")
    };
    // Followed into a side and out of it.
    for (side, reason) in [(Buy, "BUY"), (Sell, "SELL")] {
        let bet = s.trade(side, U, "200", "0.5", 1000);
        assert_eq!(s.reason(&bet)?, reason);
        s.advance(5000);
    }
    assert!(!track(&s)?.waiting_new_round && s.held()? == ZERO);
    // A name is no change of whom to follow.
    let version = predict_cluster::risk::risk_version(&s.c)?;
    s.change(&[item(FIRST, true, "乙")], false, s.t)?;
    assert_eq!(predict_cluster::risk::risk_version(&s.c)?, version);
    // It buys again while it is only watched.
    s.change(&[item(FIRST, false, "")], false, s.t)?;
    let bet = s.trade(Buy, U, "1000", "0.5", 1000);
    assert_eq!(s.reason(&bet)?, "仅观察");
    s.advance(5000);
    s.change(&[item(FIRST, true, "")], false, s.t)?;
    assert!(predict_cluster::risk::risk_version(&s.c)? > version);
    assert!(track(&s)?.waiting_new_round);
    let bet = s.trade(Buy, U, "200", "0.5", 1000);
    assert_eq!(s.reason(&bet)?, "等待目标新轮开仓");

    // The user takes it over as it is. What was shown before the list changed does not count
    // any more, nor does the takeover once nobody follows the account.
    let cfg = s.e.cfg.clone();
    let take = |s: &mut Sim, shown: Option<&TakeoverSnapshot>| {
        let (market, check, t) = (s.m.id.clone(), shown.is_none(), s.t);
        db::write(&mut s.c, |c| {
            manual_takeover_checked(c, &cfg, &market, &id, U, "", check, "me", shown, t)
        })
    };
    let read = |mut shown: Value| {
        shown["session_hash"] = json!("me");
        serde_json::from_value::<TakeoverSnapshot>(shown)
    };
    let shown = read(take(&mut s, None)?)?;
    s.change(&[item(SECOND, true, "")], false, s.t)?;
    let why = take(&mut s, Some(&shown)).unwrap_err().to_string();
    assert!(why.contains("风控配置在预览后已变动"), "{why}");
    let shown = read(take(&mut s, None)?)?;
    take(&mut s, Some(&shown))?;
    assert!(track(&s)?.taken_over);
    s.change(&[item(FIRST, false, "")], false, s.t)?;
    assert!(!track(&s)?.taken_over);
    Ok(())
}

/// The two sites end some rounds differently, see docs/validation.md. What counts for a
/// copy is how the round ended here, so the result shown for an account goes by that.
#[test]
fn the_result_of_an_account_is_the_one_its_bets_would_have_had_here() -> Result<()> {
    // 506 dollars were paid for 1000 shares of one side and 10 of the other.
    for (winner, wins, pnl) in [(U, 1, "+494"), (D, 0, "-496")] {
        let mut s = Sim::new()?;
        s.change(&[item(FIRST, false, "甲")], false, s.m.start - 60_000)?;
        for (dir, qty, price) in [(U, "1000", "0.5"), (D, "10", "0.6")] {
            let bet = s.trade(Buy, dir, qty, price, 2000);
            assert_eq!(s.reason(&bet)?, "仅观察");
        }
        let (cfg, t) = (s.e.cfg.clone(), s.m.end + 60_000);
        let w = Watchlist::load("watchlist.json")?;
        let row = |c: &Connection| -> Result<Option<Value>> {
            let all = review::quality_report(c, &cfg, &w, t)?["by_wallet"].take();
            let mut rows = all.as_array().context("no rows")?.iter();
            Ok(rows.find(|x| x["wallet"] == poly::id(FIRST)).cloned())
        };
        // Nothing is counted before the round has ended here.
        assert_eq!(row(&s.c)?, None);
        db::write(&mut s.c, |c| orders::settle(c, &cfg, &s.m, winner, t))?;
        let x = row(&s.c)?.context("not listed")?;
        assert_eq!(
            [&x["target_rounds"], &x["target_wins"], &x["my_rounds"]],
            [&json!(1), &json!(wins), &json!(0)]
        );
        assert_eq!(x["follow"], json!(false));
        assert_eq!(
            (&x["name"], &x["target_pnl_u"]),
            (&json!("甲（Poly）"), &json!(pnl))
        );
    }
    Ok(())
}

#[test]
fn a_bet_has_its_own_limit_of_age() -> Result<()> {
    // Trades have whole seconds, as the clock of the simulation does.
    for (ago, reason) in [
        (4000, "BUY"),
        (10_000, "BUY"),
        (11_000, "Poly 信号过期"),
        (-9000, "Poly 信号过期"),
    ] {
        let mut s = Sim::copying()?;
        assert_eq!(s.e.cfg.expiry, 3000);
        let bet = s.trade(Buy, U, "1000", "0.5", ago);
        assert_eq!(s.reason(&bet)?, reason, "{ago}");
    }
    // The limit is a setting.
    let mut s = Sim::copying()?;
    s.e.cfg.poly_buy_ms = 5000;
    let bet = s.trade(Buy, U, "1000", "0.5", 6000);
    assert_eq!(s.reason(&bet)?, "Poly 信号过期");
    // Told of like any other bet that could not be copied.
    let bet = s.trade(Buy, D, "1000", "0.5", 6000);
    assert_eq!(s.reason(&bet)?, "Poly 信号过期");
    let missed = s.alerts("未买上")?;
    assert_eq!(missed.len(), 1, "{missed:?}");
    let why = "未买上：在 Polymarket 下注后超过 5 秒才收到，信号太旧";
    assert!(missed[0].contains(why), "{}", missed[0]);
    Ok(())
}

/// Both may be left out, as the file that comes with the bot does: a program from before
/// does not start with a setting it does not know.
#[test]
fn the_two_limits_of_age_are_optional_and_checked() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let path = tmp.path().join("config.json");
    let shipped: Value = serde_json::from_str(&std::fs::read_to_string("config.json")?)?;
    let with = |name: &str, ms: i64| {
        let mut c = shipped.clone();
        c[name] = json!(ms);
        std::fs::write(&path, c.to_string())?;
        Config::load(&path).map(|c| (c.poly_buy_ms, c.poly_sell_ms))
    };
    assert!(shipped.get("polyBuyMs").is_none() && shipped.get("polySellMs").is_none());
    let cfg = Config::load("config.json")?;
    assert_eq!((cfg.poly_buy_ms, cfg.poly_sell_ms), (10_000, 60_000));
    for (ms, good) in [(0, false), (1, true), (60_000, true), (60_001, false)] {
        let got = with("polyBuyMs", ms).ok();
        assert_eq!(got, good.then_some((ms, 60_000)), "{ms}");
    }
    for (ms, good) in [(0, false), (1, true), (120_000, true), (120_001, false)] {
        let got = with("polySellMs", ms).ok();
        assert_eq!(got, good.then_some((10_000, ms)), "{ms}");
    }
    Ok(())
}

/// A bet that comes in after four seconds would be too old for an account on Predict. The
/// wait for a better price and the second try of an order go by its own limit as well.
#[test]
fn a_wait_for_the_price_and_a_second_try_go_by_the_same_limit() -> Result<()> {
    let mut s = Sim::copying()?;
    s.risk(|r| r.limit_wait_ms = 500)?;
    s.offers("0.55")?;
    let bet = s.trade(Buy, U, "1000", "0.5", 4000);
    assert_eq!(s.reason(&bet)?, "等待限价回落");
    s.advance(200);
    assert_eq!(s.offers("0.51")?, ["BUY"]);
    assert!(s.held()? > ZERO);

    // An order got nothing, and its bet is still young enough.
    for (later, again) in [(1000, true), (6100, false)] {
        let mut s = Sim::copying()?;
        s.risk(|r| (r.limit_wait_ms, r.requote_on_zero_fill) = (500, true))?;
        let bet = s.trade(Buy, U, "1000", "0.5", 4000);
        let mut total = Total::default();
        total.add(&bet.0)?;
        let f = poly::fresh(&s.c, &bet.0, total, &s.m)?.context("nothing new")?;
        // The offers are gone when it is decided, so the order here is made by hand.
        s.b.time = s.t - 5000;
        assert_eq!(s.reason(&bet)?, "盘口过期");
        s.b.time = s.t;
        let q = orders::quote(&s.m, &s.b, U, Buy, a("5"), a("0.51"))?;
        let order = Intent::plan(&f, 91, a("5"), a("0.51"), a("0.5"), q);
        assert!(db::write(&mut s.c, |c| order.reserve(c))?);
        s.advance(later);
        let (cfg, m, t) = (s.e.cfg.clone(), s.m.clone(), s.t);
        let over = Status::Cancelled;
        db::write(&mut s.c, |c| {
            orders::reconcile(c, &cfg, &order.hash, over, Receipt::default(), t)
        })?;
        let queued = db::write(&mut s.c, |c| {
            let (cash, qty, price) = (f.cash, f.qty, a("0.5"));
            engine::enqueue_zero_fill_requote(c, &cfg, &m, &f, cash, qty, price, t, t, "EXPIRED")
        })?;
        assert_eq!(queued, again, "{later}");
        if again {
            s.advance(100);
            s.e.mark_waits_dirty();
            assert_eq!(s.offers("0.51")?, ["BUY"]);
            assert_eq!(s.last_order()?.requote_attempt, 1);
        }
    }
    Ok(())
}

#[test]
fn a_late_sale_is_followed_for_a_minute_and_ends_quietly_with_the_round() -> Result<()> {
    let sale_after = |ago: i64| -> Result<(Sim, &'static str)> {
        let mut s = Sim::copying()?;
        let bet = s.trade(Buy, U, "1000", "0.5", 1000);
        assert_eq!(s.reason(&bet)?, "BUY");
        s.advance(100_000);
        let sale = s.trade(Sell, U, "500", "0.5", ago);
        let reason = s.reason(&sale)?;
        Ok((s, reason))
    };
    let (s, reason) = sale_after(60_000)?;
    assert_eq!((reason, s.paused()?), ("SELL", false));
    let (s, reason) = sale_after(61_000)?;
    assert_eq!((reason, s.paused()?), ("卖出信号过期", true));

    // One that finds no book waits for it like any other, and goes out with the next one.
    let mut s = Sim::copying()?;
    let bet = s.trade(Buy, U, "1000", "0.5", 1000);
    assert_eq!(s.reason(&bet)?, "BUY");
    s.advance(100_000);
    s.b.time = s.t - 5000;
    let sale = s.trade(Sell, U, "1000", "0.5", 50_000);
    assert_eq!(s.reason(&sale)?, "等待退出排队");
    s.advance(1000);
    let sold = db::write(&mut s.c, |c| {
        s.e.drain_pending_exits(c, &s.m, Some(&s.b), s.t)
    })?;
    assert_eq!(sold.iter().map(|d| d.reason).collect::<Vec<_>>(), ["SELL"]);
    assert!(s.held()? == ZERO && !s.paused()?);

    // Seen when the round is over: nothing can be sold, and nobody has to look at it.
    let mut s = Sim::copying()?;
    let bet = s.trade(Buy, U, "1000", "0.5", 1000);
    assert_eq!(s.reason(&bet)?, "BUY");
    let held = s.held()?;
    s.advance(s.m.end - s.t + 2000);
    let sale = s.trade(Sell, U, "1000", "0.5", 3000);
    for history in [false, true] {
        let mut bet = sale.clone();
        bet.0.tx = keccak(format!("sale {history}"));
        let d = s.give(&bet, history)?.unwrap();
        // The second one sells what the ledger has no share of any more.
        let reason = if history {
            d.reason
        } else {
            "场次结束后才看到卖出"
        };
        assert_eq!(d.reason, reason);
        assert!(!s.paused()? && !s.locked()?, "{history}");
    }
    assert_eq!(s.held()?, held);
    let p = Portfolio::load(&s.c, &s.e.cfg, s.t)?;
    let key = p
        .find_key(&s.m.id, &poly::id(FIRST))
        .context("no position")?;
    let gap = db::get::<ExitGap>(&s.c, &format!("exit_gap:{key}"))?.context("no gap noted")?;
    assert_eq!(gap.reason, "场次结束后才看到卖出");
    Ok(())
}

#[test]
fn a_bet_from_before_predict_opens_the_round_is_not_copied() -> Result<()> {
    let mut s = Sim::copying()?;
    s.t = s.m.trade_open() + 2000;
    s.b.time = s.t;
    let early = s.trade(Buy, U, "1000", "0.5", 3000);
    assert_eq!(s.reason(&early)?, "Predict 还没开放这一场");
    assert_eq!((s.held()?, s.target(U)?), (ZERO, a("1000")));
    assert!(s.told()?[0].1.contains("那时 Predict 的这一场还没开放交易"));
    s.advance(5000);
    let bet = s.trade(Buy, U, "1000", "0.5", 1000);
    assert_eq!(s.reason(&bet)?, "BUY");
    Ok(())
}

#[test]
fn what_was_bet_before_is_taken_in_and_never_copied() -> Result<()> {
    let mut s = Sim::copying()?;
    let bet = s.trade(Buy, U, "1000", "0.5", 20_000);
    let d = s.give(&bet, true)?.unwrap();
    assert_eq!((d.reason, s.held()?), ("历史补账", ZERO));
    let row: (bool, String) = s.c.query_row(
        "SELECT history,(SELECT detail FROM decision_notes n WHERE n.id=d.id) FROM decisions d",
        [],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    assert!(row.0 && row.1.contains("机器人启动前的下注"), "{row:?}");
    // It counts for the share that a sale is of.
    assert_eq!(s.target(U)?, a("1000"));
    assert!(s.told()?.is_empty());
    // How soon bets are seen has nothing to do with the figure of the chain feed.
    for ago in [4000, 2000, 3000] {
        let bet = s.trade(Buy, U, "10", "0.5", ago);
        s.give(&bet, false)?.unwrap();
    }
    let all = db::metrics(&s.c, false)?;
    assert_eq!(all["samples"], 4);
    assert!(all["source_seconds_upper"].is_null(), "{all}");
    Ok(())
}

#[test]
fn a_buy_that_comes_after_a_later_sale_locks_nothing() -> Result<()> {
    let mut s = Sim::copying()?;
    let first = s.trade(Buy, U, "1000", "0.5", 9000);
    assert_eq!(s.reason(&first)?, "BUY");
    s.advance(1000);
    // Bought 400 more, then sold 1200. The sale is told of first.
    let buy = s.trade(Buy, U, "400", "0.5", 5000);
    let sale = s.trade(Sell, U, "1200", "0.5", 2000);
    assert_eq!(s.reason(&sale)?, "SELL");
    assert_eq!((s.held()?, s.target(U)?), (ZERO, ZERO));
    let d = s.give(&buy, false)?.unwrap();
    assert_eq!(d.reason, "历史补账");
    // 200 of the 400 are what the sale had sold too much.
    assert_eq!((s.held()?, s.target(U)?), (ZERO, a("200")));
    assert!(!s.paused()? && !s.locked()?);
    // One it had used up altogether leaves nothing.
    let buy = s.trade(Buy, U, "50", "0.5", 4000);
    let sale = s.trade(Sell, U, "250", "0.5", 1000);
    s.give(&sale, false)?.unwrap();
    assert_eq!(s.give(&buy, false)?.unwrap().reason, "重复");
    assert_eq!(s.target(U)?, ZERO);
    // A bet after the sale is one like any other.
    s.advance(5000);
    let next = s.trade(Buy, U, "1000", "0.5", 1000);
    assert_eq!(s.reason(&next)?, "集群去重或反手次数已满");
    assert_eq!(s.target(U)?, a("1000"));
    let next = s.trade(Buy, U, "1000", "0.5", 1000);
    s.give(&next, false)?;
    assert_eq!(s.target(U)?, a("2000"));

    // Bought and sold within the same second, and again the sale is told of first.
    let mut s = Sim::copying()?;
    let first = s.trade(Buy, U, "1000", "0.5", 9000);
    assert_eq!(s.reason(&first)?, "BUY");
    let buy = s.trade(Buy, U, "400", "0.5", 2000);
    let sale = s.trade(Sell, U, "1200", "0.5", 2000);
    assert_eq!(s.reason(&sale)?, "SELL");
    assert_eq!(s.give(&buy, false)?.unwrap().reason, "历史补账");
    assert_eq!((s.held()?, s.target(U)?), (ZERO, a("200")));
    Ok(())
}

/// What a sale had sold too much is taken off the buys that were made before it, whatever
/// has come in between.
#[test]
fn a_late_buy_is_set_against_the_sales_after_it_only() -> Result<()> {
    let mut s = Sim::copying()?;
    let first = s.trade(Buy, U, "1000", "0.5", 9000);
    s.give(&first, false)?.unwrap();
    let early = s.trade(Buy, U, "300", "0.5", 8000);
    let sale = s.trade(Sell, U, "1200", "0.5", 7000);
    s.give(&sale, false)?.unwrap();
    // The 200 too many are of no meaning for what was bought after that sale, neither for
    // what comes at once nor for what comes after yet another sale.
    let next = s.trade(Buy, U, "1000", "0.5", 6000);
    s.give(&next, false)?.unwrap();
    assert_eq!(s.target(U)?, a("1000"));
    let late = s.trade(Buy, U, "500", "0.5", 5000);
    let sale = s.trade(Sell, U, "100", "0.5", 4000);
    s.give(&sale, false)?.unwrap();
    assert_eq!(s.give(&late, false)?.unwrap().reason, "历史补账");
    assert_eq!(s.target(U)?, a("1400"));
    // They were bought with this one, of which 100 are left.
    assert_eq!(s.give(&early, false)?.unwrap().reason, "历史补账");
    assert_eq!(s.target(U)?, a("1500"));
    // Used up once, they are used up.
    let early = s.trade(Buy, U, "300", "0.5", 8000);
    s.give(&early, false)?.unwrap();
    assert_eq!(s.target(U)?, a("1800"));
    assert!(!s.paused()? && !s.locked()?);
    Ok(())
}

#[test]
fn an_account_stays_on_the_list_while_a_position_after_it_is_open() -> Result<()> {
    let mut s = Sim::copying()?;
    let bet = s.trade(Buy, U, "1000", "0.5", 1000);
    assert_eq!(s.reason(&bet)?, "BUY");
    let (t, gone) = (s.t, [item(FIRST, false, "")]);
    let p = poly::preview(&s.c, &s.e.cfg, &gone, true, t)?;
    assert!(p.lines[0].starts_with("不能移除"), "{:?}", p.lines);
    assert!(s.change(&gone, true, t).is_err());
    // To stop copying it is always possible, and its sale is still followed.
    s.change(&gone, false, t)?;
    s.advance(4000);
    let more = s.trade(Buy, U, "1000", "0.5", 1000);
    assert_eq!(s.reason(&more)?, "仅观察");
    let sale = s.trade(Sell, U, "2000", "0.5", 1000);
    assert_eq!(s.reason(&sale)?, "SELL");
    assert_eq!(s.held()?, ZERO);
    s.change(&gone, true, s.t)?;
    assert!(poly::accounts(&s.c)?.is_empty());

    // An order whose result is not known yet.
    let mut s = Sim::copying()?;
    let bet = s.trade(Buy, U, "1000", "0.5", 1000);
    let mut total = Total::default();
    total.add(&bet.0)?;
    let f = poly::fresh(&s.c, &bet.0, total, &s.m)?.context("nothing new")?;
    let q = orders::quote(&s.m, &s.b, U, Buy, a("5"), a("0.51"))?;
    let order = Intent::plan(&f, 91, a("5"), a("0.51"), a("0.5"), q);
    assert!(db::write(&mut s.c, |c| order.reserve(c))?);
    assert!(s.change(&gone, true, s.t).is_err());
    let (cfg, t) = (s.e.cfg.clone(), s.t);
    let (over, nothing) = (Status::Cancelled, Receipt::default());
    db::write(&mut s.c, |c| {
        orders::reconcile(c, &cfg, &order.hash, over, nothing, t)
    })?;
    s.change(&gone, true, s.t)?;

    // A sale that still waits in the queue, though its position has just been settled.
    let mut s = Sim::copying()?;
    let bet = s.trade(Buy, U, "1000", "0.5", 1000);
    assert_eq!(s.reason(&bet)?, "BUY");
    s.advance(4000);
    s.b.time = s.t - 5000;
    let sale = s.trade(Sell, U, "1000", "0.5", 1000);
    assert_eq!(s.reason(&sale)?, "等待退出排队");
    let (cfg, m, end) = (s.e.cfg.clone(), s.m.clone(), s.m.end + 1000);
    db::write(&mut s.c, |c| orders::settle(c, &cfg, &m, D, end))?;
    s.t = end;
    assert_eq!(s.held()?, ZERO);
    assert!(s.change(&gone, true, end).is_err());
    db::write(&mut s.c, |c| s.e.expire_pending_exits(c, end))?;
    s.change(&gone, true, end)?;
    Ok(())
}

#[test]
fn cash_that_rises_above_the_line_is_told_once_a_day() -> Result<()> {
    let mut s = Sim::copying()?;
    let (limit, mut t) = (a("1000"), s.t);
    let save = |s: &mut Sim, n: &str, t: i64| {
        // One that is not on the list any more is not kept.
        let found = BTreeMap::from([(FIRST.to_owned(), a(n)), (SECOND.to_owned(), a("99999"))]);
        db::write(&mut s.c, |c| poly::save_cash(c, &found, limit, t))
    };
    save(&mut s, "1000", t)?;
    assert!(s.alerts("余额超线")?.is_empty());
    save(&mut s, "1000.5", t + 1)?;
    let sent = s.alerts("余额超线")?;
    assert_eq!(sent.len(), 1);
    for part in [
        "甲（Poly） · 跟单中",
        FIRST,
        "Polymarket 账户现金 1000.5 U",
        "https://polymarket.com/profile/",
        "严格超过 1000 U",
    ] {
        assert!(sent[0].contains(part), "{part}: {}", sent[0]);
    }
    assert_eq!(poly::cash(&s.c, FIRST)?, Some(a("1000.5")));
    assert_eq!(poly::cash(&s.c, SECOND)?, None);
    // Again on the same day, and the next one.
    for n in ["20", "3000"] {
        t += 60_000;
        save(&mut s, n, t)?;
    }
    assert_eq!(s.alerts("余额超线")?.len(), 1);
    save(&mut s, "10", t + 1)?;
    save(&mut s, "3000", t + 86_400_000)?;
    assert_eq!(s.alerts("余额超线")?.len(), 2);
    assert!(poly::text(&s.c, &s.e.cfg, t)?.contains("现金 3000 U"));
    Ok(())
}

#[test]
fn an_address_without_any_trade_is_asked_about_once() -> Result<()> {
    let mut s = Sim::copying()?;
    let (t, added) = (s.t, poly::accounts(&s.c)?[FIRST].added_ms);
    let ask = |s: &mut Sim, a: &str, added: i64| {
        db::write(&mut s.c, |c| poly::never_traded(c, a, added, t))
    };
    assert!(ask(&mut s, FIRST, added)?);
    assert!(!ask(&mut s, FIRST, added)?);
    // Taken off the list, or taken off and put on it again since it was asked for.
    assert!(!ask(&mut s, SECOND, added)? && !ask(&mut s, FIRST, added + 1)?);
    let sent = s.alerts(poly::DOUBTFUL)?;
    assert_eq!(sent.len(), 1);
    assert!(sent[0].contains(FIRST) && sent[0].contains("不是签名用的钱包地址"));
    Ok(())
}

/// Inside, an account goes by its address with a word before it, so that it is never taken
/// for a wallet of our chain. Nobody is shown that.
#[test]
fn no_text_shows_the_id_that_is_only_used_inside() -> Result<()> {
    let mut s = Sim::copying()?;
    let cfg = s.e.cfg.clone();
    let w = Watchlist::load("watchlist.json")?;
    s.change(&[item(SECOND, true, "")], false, s.m.start - 3_600_000)?;
    let other = |mut bet: Bet| {
        bet.0.account = SECOND.to_owned();
        bet
    };
    // One bet that is copied, one too late, one of the account without a name, and a sale.
    let bet = s.trade(Buy, U, "1000", "0.5", 2000);
    assert_eq!(s.reason(&bet)?, "BUY");
    s.advance(1000);
    let late = s.trade(Buy, U, "1000", "0.5", 11_000);
    assert_eq!(s.reason(&late)?, "Poly 信号过期");
    let second = other(s.trade(Buy, D, "1000", "0.5", 1000));
    s.reason(&second)?;
    let late = other(s.trade(Buy, D, "1000", "0.5", 11_000));
    s.reason(&late)?;
    s.advance(1000);
    let sale = s.trade(Sell, U, "1000", "0.6", 1000);
    s.reason(&sale)?;
    // When each had come this far. They were made at half a second, which the bet leaves out.
    s.c.execute(
        "INSERT INTO timings SELECT id,source_ms+500,observed_ms,observed_ms+40 FROM decisions
         WHERE history=0 AND reason NOT LIKE '%过期'",
        [],
    )?;
    let t = s.t;
    let mut pages = vec![
        ("check", check::text(&s.c, &cfg, &w, t)?),
        ("decisions", check::decisions(&s.c, &cfg, &w, t)?),
        ("orders", check::orders(&s.c, &cfg, &w, t)?),
        ("positions", check::positions_page(&s.c, &cfg, &w, t)?),
        ("risk", check::risk_page(&s.c, &cfg, &w, t)?),
        ("latency", check::latency_page(&s.c, &w, t)?),
        ("list", follow::text(&s.c, &cfg, &w)?),
        ("missed", review::missed_page(&s.c, &cfg, &w, "", t)?),
        ("review", review::page(&s.c, &cfg, &w, t)?),
        ("shares", review::shares_page(&s.c, &cfg, &w, "", t)?),
    ];
    let (m, end) = (s.m.clone(), s.m.end + 1000);
    db::write(&mut s.c, |c| orders::settle(c, &cfg, &m, U, end))?;
    let day = predict_cluster::units::bjt(t)[..10].to_owned();
    for who in [
        "甲",
        FIRST,
        SECOND,
        &format!("https://polymarket.com/profile/{FIRST}"),
    ] {
        pages.push(("wallet", review::wallet_page(&s.c, &cfg, &w, who, end)?));
    }
    pages.extend([
        (
            "settled",
            review::settled(&s.c, &cfg, &m.id)?.context("no round")?,
        ),
        (
            "review of the day",
            review::page_for(&s.c, &cfg, &w, &day, end)?,
        ),
        ("rank", review::rank_page(&s.c, &w, end)?),
        ("quality", review::quality_page(&s.c, &cfg, &w, end)?),
        ("pnl", review::pnl_page(&s.c, &cfg, &w, end)?),
        ("summary", review::daily_auto_summary(&s.c, &cfg, &w, end)?),
    ]);
    pages.extend(s.told()?.into_iter().map(|(_, body)| ("alert", body)));
    for (name, text) in &pages {
        assert!(!text.contains("poly-"), "{name}: {text}");
    }
    // What the pages say of the two, each under the name it goes by.
    let page = |name: &str| {
        let texts = pages.iter().filter(|p| p.0 == name).map(|p| p.1.as_str());
        texts.collect::<Vec<_>>().join("\n")
    };
    for (name, part) in [
        ("check", "\nPoly 账号：跟单 2 个，只观察 0 个\n"),
        (
            "check",
            "\nPredict 成交：还没有样本\nPoly 成交 3 笔的中位数：推送 500 ms，合并等待 40 ms，决策 ",
        ),
        (
            "latency",
            "\n\nPredict 成交：还没有样本\n\nPoly 成交：3 笔（单位：ms）\n链上推送：P50 500｜",
        ),
        ("latency", "\n合并等待：P50 40｜"),
        ("check", "\n最近一笔：01:55 甲（Poly） 卖涨"),
        (
            "decisions",
            "甲（Poly） 买涨 · BTC5m-1797098100\n→ 跟单买入",
        ),
        (
            "missed",
            "跟随 Poly 0x000000… 买跌 → 在 Polymarket 下注后超过 10 秒才收到，信号太旧",
        ),
        (
            "shares",
            "\n甲（Poly）：对方买 2000 份（1000 U，2 笔），卖 1000 份\n→ 我们买上 9.8 份",
        ),
        (
            "review of the day",
            "\nPoly 0x000000…：对方 2000 份 → 我们 0 份",
        ),
        // As the bets would have ended by the result of Predict.
        (
            "quality",
            "\n甲（Poly）：目标 1 期(胜率 100%, +600 U) | 我方 1 期",
        ),
        (
            "quality",
            "\nPoly 0x000000…：目标 1 期(胜率 0%, -1000 U) | 我方 0 期",
        ),
    ] {
        assert!(
            page(name).contains(part),
            "{name} lacks {part}: {}",
            page(name)
        );
    }
    let found = page("wallet")
        .matches("Polymarket 主页：https://polymarket.com/")
        .count();
    assert_eq!(found, 4, "by name, by address and by link");
    Ok(())
}

/// What the messages call the rounds follows the ones that are configured.
#[test]
fn the_rounds_are_called_by_their_length() -> Result<()> {
    let mut cfg = Config::load("config.json")?;
    assert_eq!(poly::rounds(&cfg), "BTC 5 分钟场");
    cfg.seconds = 900;
    assert_eq!(poly::rounds(&cfg), "BTC 15 分钟场");
    let c = db::memory()?;
    let page = poly::text(&c, &cfg, 0)?;
    let terms = poly::terms(&cfg, false, true, false);
    for said in [&page, &terms] {
        assert!(said.contains("BTC 15 分钟场"), "{said}");
        // What was measured was measured in the shorter ones, and that is all of these.
        let rest = said
            .replace("BTC 15 分钟场", "")
            .replace("5 分钟场实测", "");
        assert!(!rest.contains("分钟场"), "{said}");
    }
    Ok(())
}
