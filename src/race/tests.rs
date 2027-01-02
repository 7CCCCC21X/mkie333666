use super::*;
use crate::{
    config::{PREDICT_EXCHANGE, read_json},
    protocol::{
        Direction::{D, U},
        FILLED, ORDERS_MATCHED, keccak, topic_address,
    },
    replay::Simulation,
    review::tests::order,
};
use rusqlite::params;

/// An hour that is long over, and the time of block 0.
const T: i64 = 1_797_431_548_000;
const ZEROTH: i64 = T - 3_600_000;
/// The account that is followed, and two that are only watched.
const A: &str = "0x00000000000000000000000000000000000000a1";
const B: &str = "0x00000000000000000000000000000000000000b2";
const C: &str = "0x00000000000000000000000000000000000000c3";
/// Our own wallet.
const OWN: &str = "0x00000000000000000000000000000000000000ee";

fn a(text: &str) -> Amount {
    text.parse().unwrap()
}
/// A place with a transaction of its own.
fn at(block: u64, index: u64) -> Place {
    let tx = keccak(format!("tx {block} {index}"));
    Place { block, index, tx }
}

struct Desk {
    c: Connection,
    cfg: Config,
    w: Watchlist,
}
impl Desk {
    fn new() -> Result<Self> {
        let desk = Self {
            c: db::memory()?,
            cfg: Config::load("config.json")?,
            w: Watchlist::load("watchlist.json")?,
        };
        db::put(&desk.c, "live", &true)?;
        db::put(&desk.c, follow::IN_FORCE, &[A])?;
        for (who, name) in [(A, "甲"), (B, "乙"), (C, "丙")] {
            db::put(&desk.c, &format!("context:{who}"), &name)?;
        }
        Ok(desk)
    }
    /// A round, settled by the newer contract or by the older one.
    fn round(&self, id: &str, newer: bool) -> Result<Market> {
        let mut m =
            read_json::<Simulation>("simulation.json")?.market(std::path::Path::new("fixtures"))?;
        m.id = id.into();
        if newer {
            m.protocol = Protocol::Predict;
            m.exchange = PREDICT_EXCHANGE.into();
        }
        db::put(&self.c, &format!("market_meta:{id}"), &m)?;
        Ok(m)
    }
    /// The log of a buy: who bought which side and where, how many shares for how much, and
    /// whether from the book or with an offer of their own.
    fn log(
        m: &Market,
        (who, dir, taker): (&str, Direction, bool),
        place: &Place,
        (qty, cash): (&str, &str),
        hash: &str,
    ) -> Log {
        let word = |n: u128| format!("{n:064x}");
        let token = m.tokens.iter().find(|x| *x.1 == dir).unwrap().0;
        let token = format!("{:064x}", ethnum::U256::from_str_radix(token, 10).unwrap());
        let (qty, cash) = (a(qty).0, a(cash).0);
        let (topics, data) = if m.protocol == Protocol::Predict {
            // (order, nonce, account, token, side, spent, received, fee), the taker first.
            let leg = |who: &str, hash: &str, buys: bool| {
                let (spent, got) = if buys { (cash, qty) } else { (qty, cash) };
                [
                    hash.trim_start_matches("0x").to_owned(),
                    word(1),
                    format!("{:0>64}", who.trim_start_matches("0x")),
                    token.clone(),
                    word(u128::from(!buys)),
                    word(spent),
                    word(got),
                    word(0),
                ]
                .concat()
            };
            let else_ = "0x0000000000000000000000000000000000000f0f";
            let (ours, theirs) = (leg(who, hash, true), leg(else_, &keccak("else"), false));
            let (first, second) = if taker {
                (ours, theirs)
            } else {
                (theirs, ours)
            };
            let data = format!("0x{first}{}{}{second}", word(288), word(1));
            (vec![ORDERS_MATCHED.clone()], data)
        } else {
            let other = if taker { m.exchange.as_str() } else { C };
            let topics = vec![
                FILLED.clone(),
                hash.to_owned(),
                topic_address(who),
                topic_address(other),
            ];
            let words = [word(0), token, word(cash), word(qty), word(0)];
            (topics, format!("0x{}", words.concat()))
        };
        Log {
            address: m.exchange.clone(),
            transaction_hash: place.tx.clone(),
            block_number: format!("0x{:x}", place.block),
            log_index: format!("0x{:x}", place.index),
            block_timestamp: Some(format!("0x{:x}", Self::time(place.block) / 1000)),
            block_hash: Some(keccak(format!("block {}", place.block))),
            removed: false,
            topics,
            data,
        }
    }
    /// Blocks are 450 ms apart, and their times are whole seconds.
    fn time(block: u64) -> i64 {
        (ZEROTH + 450 * block as i64) / 1000 * 1000
    }
    /// A buy as the chain feed keeps it. Gives the fill.
    fn buy(
        &self,
        m: &Market,
        who: (&str, Direction, bool),
        place: &Place,
        what: (&str, &str),
    ) -> Result<Fill> {
        let hash = keccak(format!("order {place:?} {}", who.0));
        let log = Self::log(m, who, place, what, &hash);
        let mut all = log.decode_all(m)?.into_iter();
        let f = all.find(|f| f.wallet == who.0).unwrap();
        assert_eq!((f.side, f.dir, f.taker), (Side::Buy, who.1, who.2));
        db::raw(&self.c, "chain", &f.id, f.time, &log)?;
        Ok(f)
    }
    /// The decision on a fill, or on several that came at once, kept under the last of them.
    fn decided(&self, fills: &[&Fill], reason: &str, intent: Option<&str>) -> Result<()> {
        let last = fills.last().unwrap();
        if fills.len() > 1 {
            let ids: Vec<&String> = fills.iter().map(|f| &f.id).collect();
            db::put(&self.c, &format!("components:{}", last.id), &ids)?;
        }
        self.c.execute(
            "INSERT INTO decisions VALUES(?1,?2,?3,'BUY',?4,?5,?6,?6,?7,?8,40,NULL,NULL,?9)",
            params![
                last.id,
                last.market,
                last.wallet,
                last.dir.to_string(),
                last.time,
                last.time + 300,
                reason == "历史补账",
                reason,
                intent
            ],
        )?;
        Ok(())
    }
    /// A buy of `who` from the book, 100 shares at a half, and what was done about it.
    fn seen(
        &self,
        m: &Market,
        (who, dir): (&str, Direction),
        place: &Place,
        reason: &str,
    ) -> Result<Fill> {
        let f = self.buy(m, (who, dir, true), place, ("100", "50"))?;
        let order = (reason == "BUY").then(|| format!("for {}", f.id));
        self.decided(&[&f], reason, order.as_deref())?;
        Ok(f)
    }
    /// An order of ours on that side. It is filled at `place`, 10 shares for `cash`.
    fn ours(
        &self,
        m: &Market,
        dir: Direction,
        source: &str,
        status: &str,
        filled: Option<(&Place, &str)>,
    ) -> Result<String> {
        let n: u32 = self
            .c
            .query_row("SELECT count(*) FROM intents", [], |r| r.get(0))?;
        let got = filled.map_or(("0", "0", "0"), |(_, cash)| (cash, "10", "0"));
        order(&self.c, &m.id, n, A, (Side::Buy, dir), status, got, T)?;
        self.c
            .execute("DELETE FROM decisions WHERE id LIKE 'fill:%'", [])?;
        let (old, hash) = (format!("hash:{}:{n}", m.id), keccak(format!("ours {n}")));
        self.c.execute(
            "UPDATE intents SET hash=?1,source=?2,
             data=json_set(data,'$.hash',?1,'$.source',?2) WHERE hash=?3",
            params![hash, source, old],
        )?;
        if let Some((place, cash)) = filled {
            let log = Self::log(m, (OWN, dir, true), place, ("10", cash), &hash);
            let id = format!("{hash}:{}", log.id()?);
            assert!(db::raw(&self.c, "own", &id, T, &log)?);
        }
        Ok(hash)
    }
    fn races(&self) -> Result<Vec<Race>> {
        races(&self.c, &self.cfg, &self.w, ZEROTH, T)
    }
    /// The one race there is.
    fn race(&self) -> Result<Race> {
        let mut all = self.races()?;
        assert_eq!(all.len(), 1);
        Ok(all.remove(0))
    }
    fn page(&self, arg: &str) -> Result<String> {
        page(&self.c, &self.cfg, &self.w, arg, T)
    }
}
fn tally(of: &[(Spot, usize)]) -> Tally {
    of.iter().copied().collect()
}

#[test]
fn a_buy_is_placed_by_its_block_then_its_log_and_never_by_a_shared_transaction() {
    let theirs = at(100, 7);
    for (buy, spot) in [
        (at(99, 9), Spot::Before),
        (at(100, 6), Spot::SameBefore),
        (at(100, 8), Spot::SameAfter),
        (at(101, 0), Spot::Next),
        (at(102, 0), Spot::Two),
        (at(103, 0), Spot::More),
        (at(900, 0), Spot::More),
    ] {
        assert_eq!(Spot::between(&theirs, &buy), spot, "{buy:?}");
        let kept_up = matches!(spot, Spot::SameAfter | Spot::Next);
        assert_eq!(spot.hit(), kept_up);
    }
    for index in [6, 7, 8] {
        let mut buy = at(100, index);
        buy.tx = theirs.tx.clone();
        assert_eq!(Spot::between(&theirs, &buy), Spot::SameTx);
    }
    assert!(!Spot::SameTx.hit() && !Spot::SameTx.after() && !Spot::SameBefore.after());
    assert!(Spot::More.after() && !Spot::Before.after());
}

/// Three chances: we were in front of the first in its block, in the block after the second,
/// and made no order for the third. That is one in three. It is not one in two, as of the
/// orders alone, and the first is none of those that kept up.
#[test]
fn a_chance_without_an_order_counts_and_one_in_front_is_no_hit() -> Result<()> {
    let d = Desk::new()?;
    let blocks = [100, 800, 1500];
    for (n, block) in blocks.into_iter().enumerate() {
        let m = d.round(&format!("{n}"), false)?;
        let reason = if n == 2 {
            "深度、限价或起订量"
        } else {
            "BUY"
        };
        let f = d.seen(&m, (A, U), &at(block, 7), reason)?;
        let ours = [Some(at(block, 6)), Some(at(block + 1, 2)), None];
        if let Some(place) = &ours[n] {
            d.ours(&m, U, &f.id, "FILLED", Some((place, "5.1")))?;
        }
    }
    let race = d.race()?;
    let us = race.us.as_ref().unwrap();
    assert_eq!(
        us.tally,
        tally(&[(Spot::SameBefore, 1), (Spot::Next, 1), (Spot::None, 1)])
    );
    assert_eq!((us.tally.hits(), us.tally.all()), (1, 3));
    assert_eq!(us.tally.said().as_deref(), Some("1/3（33.3%）"));
    assert_eq!(
        race.ordered,
        tally(&[(Spot::SameBefore, 1), (Spot::Next, 1)])
    );
    assert_eq!(race.skipped, [("盘口深度不够或超限价".to_owned(), 1)]);
    let places: Vec<_> = race.rows.iter().map(|r| (r.theirs.block, r.spot)).collect();
    assert_eq!(
        places,
        [
            (1500, Spot::None),
            (800, Spot::Next),
            (100, Spot::SameBefore)
        ]
    );
    let v = view(&d.c, &d.cfg, &d.w, 2, T)?;
    let of = &v["races"][0]["us"]["tally"];
    assert_eq!(
        (&of["rate"], &of["hits"], &of["all"]),
        (&json!("33.3"), &json!(1), &json!(3))
    );
    // Nothing to count is neither never nor always.
    let none = Tally::default();
    assert_eq!((none.rate(), none.said(), none.line()), (None, None, None));
    assert_eq!(none.json()["rate"], Value::Null);
    Ok(())
}

/// The first buy that took an offer is the chance of a side of a round: not one that rested,
/// not a later one, and not the one that a burst is kept under. The other side is another.
#[test]
fn a_side_of_a_round_has_one_chance_and_it_is_the_first() -> Result<()> {
    let d = Desk::new()?;
    let m = d.round("1", false)?;
    let price = ("100", "50");
    // An offer of its own is taken, then it takes some in two blocks at once, and some more.
    let rested = d.buy(&m, (A, U, false), &at(100, 1), price)?;
    d.decided(&[&rested], "被动买入", None)?;
    let single = d.buy(&m, (A, U, true), &at(106, 3), ("100", "60"))?;
    d.decided(&[&single], "历史补账", None)?;
    let first = d.buy(&m, (A, U, true), &at(105, 9), ("200", "90"))?;
    let second = d.buy(&m, (A, U, true), &at(108, 2), price)?;
    d.decided(&[&second, &first], "BUY", Some("x"))?;
    d.seen(&m, (A, U), &at(300, 1), "BUY")?;
    d.seen(&m, (A, D), &at(400, 4), "已暂停开仓")?;
    // Another piece of its first buy on the other side, in the same block.
    d.seen(&m, (A, D), &at(400, 9), "本波已触发过")?;
    let race = d.race()?;
    assert_eq!((race.chances(), race.legacy.0), (2, 2));
    // The first was alone in its block: what came with it at once was in another.
    assert_eq!(race.in_one, 1);
    assert_eq!(race.json()["in_one"], json!({"n": 1, "share": "50.0"}));
    assert_eq!(race.legacy.1, a("140"));
    let got: Vec<_> = race
        .rows
        .iter()
        .map(|r| (r.dir, r.theirs.clone(), r.price, r.ordered))
        .collect();
    assert_eq!(
        got,
        [
            (D, at(400, 4), a("0.5"), false),
            (U, at(105, 9), a("0.45"), true)
        ]
    );
    // One that rested and nothing else is no chance at all.
    let d = Desk::new()?;
    let m = d.round("1", false)?;
    let rested = d.buy(&m, (A, U, false), &at(100, 1), price)?;
    d.decided(&[&rested], "被动买入", None)?;
    assert!(d.races()?.is_empty());
    Ok(())
}

/// What became of our side of a chance, with the cases that say nothing yet. An account that
/// was only watched then gave us no chance, and one that was followed did, also where the bot
/// only read it later.
#[test]
fn our_side_of_a_chance_is_told_as_far_as_it_is_known() -> Result<()> {
    let d = Desk::new()?;
    /// How an order of ours ended, whether it bought, and whether its log is in the ledger.
    type Order = (&'static str, bool, bool);
    // What was done about it, our order, and the spot that comes of it.
    let cases: [(&str, Option<Order>, Option<Spot>); 9] = [
        ("BUY", Some(("FILLED", true, true)), Some(Spot::SameAfter)),
        ("BUY", Some(("PENDING", false, false)), Some(Spot::Waiting)),
        ("BUY", Some(("UNKNOWN", false, false)), Some(Spot::Waiting)),
        ("BUY", Some(("CANCELLED", false, false)), Some(Spot::None)),
        // It bought, and its log is not in the ledger.
        ("BUY", Some(("FILLED", true, false)), Some(Spot::Unknown)),
        (
            AHEAD_BOUGHT,
            Some(("FILLED", true, true)),
            Some(Spot::SameAfter),
        ),
        ("历史补账", None, Some(Spot::None)),
        ("已暂停开仓", None, Some(Spot::None)),
        ("仅观察", None, None),
    ];
    let mut want = Tally::default();
    for (n, (reason, order, spot)) in cases.into_iter().enumerate() {
        let m = d.round(&format!("{n}"), false)?;
        let block = 100 + 200 * n as u64;
        let f = d.seen(&m, (A, U), &at(block, 5), reason)?;
        if let Some((status, filled, logged)) = order {
            let place = at(block, 6);
            let got = filled.then_some((&place, "5"));
            let source = match reason {
                AHEAD_BOUGHT => format!("{AHEAD_ID}{}:{A}:U", f.tx),
                _ => f.id.clone(),
            };
            let hash = d.ours(&m, U, &source, status, got)?;
            if filled && !logged {
                let gone = "DELETE FROM raw WHERE source='own' AND id LIKE ?||'%'";
                assert_eq!(d.c.execute(gone, [hash])?, 1);
            }
        }
        if let Some(spot) = spot {
            want.add(spot);
        }
    }
    let race = d.race()?;
    assert_eq!(race.chances(), 9);
    assert_eq!(race.us.as_ref().unwrap().tally, want);
    let ordered = tally(&[
        (Spot::SameAfter, 2),
        (Spot::None, 1),
        (Spot::Waiting, 2),
        (Spot::Unknown, 1),
    ]);
    assert_eq!(race.ordered, ordered);
    assert_eq!(race.skipped.iter().map(|x| x.1).sum::<usize>(), 2);
    let ahead: Vec<_> = race.rows.iter().filter(|r| r.ahead).collect();
    assert_eq!((ahead.len(), ahead[0].reason.as_str()), (1, AHEAD_BOUGHT));
    // On paper there is no order of ours on the chain, and nothing is said of us.
    db::put(&d.c, "live", &false)?;
    let race = d.race()?;
    assert!(race.us.is_none() && race.rows.is_empty() && race.chances() == 9);
    Ok(())
}

/// Two others are set against the same chances, in the same way: how often each kept up, how
/// far behind it was and how much dearer it bought. One that is seen for the first time later
/// has not missed what was before, and one that is never behind has nothing to do with it.
#[test]
fn others_are_held_against_the_same_chances() -> Result<()> {
    let d = Desk::new()?;
    let rounds: Vec<Market> = (0..5)
        .map(|n| d.round(&format!("{n}"), false))
        .collect::<Result<_>>()?;
    let block = |n: usize| 100 + 300 * n as u64;
    for (n, m) in rounds.iter().enumerate() {
        d.seen(m, (A, U), &at(block(n), 5), "已暂停开仓")?;
    }
    let other = |n: usize, who: &str, place: &Place, taker: bool, cash: &str| -> Result<()> {
        let f = d.buy(&rounds[n], (who, U, taker), place, ("100", cash))?;
        d.decided(&[&f], "仅观察", None)
    };
    // Behind it in the block, a block later, ten later, and two misses, one of them with an
    // offer that somebody took.
    other(0, B, &at(block(0), 8), true, "50.8")?;
    other(1, B, &at(block(1) + 1, 1), true, "51")?;
    other(2, B, &at(block(2) + 10, 1), true, "49")?;
    other(3, B, &at(block(3) + 1, 1), false, "50")?;
    // Seen from the fourth round on: in front of it there, and two blocks behind in the last.
    other(3, C, &at(block(3), 4), true, "50")?;
    other(4, C, &at(block(4) + 2, 1), true, "49.7")?;
    let race = d.races()?.remove(0);
    assert_eq!(
        (race.name.as_str(), race.follow, race.chances()),
        ("甲", true, 5)
    );
    let names: Vec<_> = race.others.iter().map(|x| x.name.as_str()).collect();
    assert_eq!(names, ["乙", "丙"]);
    let b = &race.others[0];
    assert_eq!(
        b.tally,
        tally(&[
            (Spot::SameAfter, 1),
            (Spot::Next, 1),
            (Spot::More, 1),
            (Spot::Passive, 1),
            (Spot::None, 1)
        ])
    );
    assert_eq!(b.tally.said().as_deref(), Some("2/5（40.0%）"));
    assert_eq!(
        [50, 95, 100].map(|p| b.behind(p)),
        [Some(1), Some(10), Some(10)]
    );
    // 0.008, 0.01 and -0.01 dearer.
    assert_eq!(b.dearer().as_deref(), Some("0.003"));
    let c = &race.others[1];
    assert_eq!(c.tally, tally(&[(Spot::SameBefore, 1), (Spot::Two, 1)]));
    assert_eq!(
        (c.behind(50), c.dearer().as_deref()),
        (Some(2), Some("-0.003"))
    );
    // To the one that is always behind, the first is never that: it has no line there.
    let all = d.races()?;
    let of_b = all.iter().find(|x| x.wallet == B).unwrap();
    let names: Vec<_> = of_b.others.iter().map(|x| x.name.as_str()).collect();
    assert!(of_b.us.is_none() && names.is_empty(), "{names:?}");
    let page = d.page("2h")?;
    for line in [
        "【甲】5 次机会，100.0% 是一笔成交买完的\n本机器人：跟上 0/5（0.0%）：没买上 5 笔\n没下单的：已暂停开仓 5 次\n",
        "\n乙：跟上 2/5（40.0%）：同块在后 1 笔、下一区块 1 笔、晚 3 块以上 1 笔、只有挂单成交 1 笔、没买上 1 笔；中位晚 1 块，均价贵 0.003\n",
        "\n丙：跟上 0/2（0.0%）：同块在前 1 笔、晚 2 块 1 笔；中位晚 2 块，均价便宜 0.003\n",
    ] {
        assert!(page.contains(line), "{line}: {page}");
    }
    assert!(!page.contains("【乙】"), "{page}");
    Ok(())
}

/// A buy that is the first one since the stretch began, and not the first of its round, is no
/// chance. Neither is one of the last moments: nobody had the time to follow it. A round that
/// has not been read from its start on is not left out either, as long as its first buy counts.
#[test]
fn the_edges_of_a_stretch_make_no_chances_and_no_misses() -> Result<()> {
    let d = Desk::new()?;
    let old = d.round("1", false)?;
    d.seen(&old, (A, U), &at(100, 1), "BUY")?;
    d.seen(&old, (A, U), &at(900, 1), "BUY")?;
    let new = d.round("2", false)?;
    let chance = d.seen(&new, (A, U), &at(1000, 1), "BUY")?;
    let from = Desk::time(500);
    let count = |to: i64| -> Result<usize> {
        let all = races(&d.c, &d.cfg, &d.w, from, to)?;
        Ok(all.iter().map(Race::chances).sum())
    };
    assert_eq!(count(T)?, 1);
    assert_eq!(count(chance.time + GRACE_MS + 1)?, 1);
    assert_eq!(count(chance.time + GRACE_MS)?, 0);
    Ok(())
}

/// What is settled by the newer contract is told apart: it cannot be bought before a block
/// holds it. Its one log has both sides in it, and ours is found by the order.
#[test]
fn chances_on_the_newer_contract_are_told_apart() -> Result<()> {
    let d = Desk::new()?;
    for (id, newer, block) in [("1", false, 100), ("2", true, 800), ("3", true, 1500)] {
        let m = d.round(id, newer)?;
        let f = d.seen(&m, (A, U), &at(block, 7), "BUY")?;
        let place = at(block + 1, 3);
        d.ours(&m, U, &f.id, "FILLED", Some((&place, "5.2")))?;
    }
    let race = d.race()?;
    assert_eq!((race.legacy, race.v2), ((1, a("50")), (2, a("100"))));
    let us = race.us.as_ref().unwrap();
    assert_eq!(us.tally, tally(&[(Spot::Next, 3)]));
    assert_eq!(us.dearer().as_deref(), Some("0.02"));
    assert_eq!(race.json()["v2"]["share"], "66.7");
    let page = d.page("")?;
    let line = "【甲】3 次机会，2 次走新合约（不能提前下单），100.0% 是一笔成交买完的\n本机器人：跟上 3/3（100.0%）：下一区块 3 笔；中位晚 1 块，均价贵 0.02\n其中下过单的，跟上 3/3（100.0%）\n";
    assert!(page.contains(line), "{page}");
    Ok(())
}

#[test]
fn the_time_to_look_at_is_taken_in_hours_and_days() -> Result<()> {
    for (arg, hours) in [
        ("", Some(24)),
        ("12小时", Some(12)),
        (" 3 天 ", Some(72)),
        ("7D", Some(168)),
        ("1h", Some(1)),
        ("8天", None),
        ("0小时", None),
        ("3", None),
        ("昨天", None),
        ("99999999999999999999天", None),
    ] {
        assert_eq!(super::hours(arg), hours, "{arg}");
    }
    let d = Desk::new()?;
    assert!(d.page("昨天")?.starts_with("写法：/race"));
    let none = d.page("3天")?;
    assert_eq!(
        none,
        "谁跟得快 · 最近 3 天\n这段时间，跟单中的 Predict 账号没有主动买入过。"
    );
    Ok(())
}
