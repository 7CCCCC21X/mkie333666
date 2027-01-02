//! Made-up calls, logs and books. Every account, contract and amount here is invented.
use super::*;
use crate::protocol::{Direction::U, topic_address};
use ethnum::U256;
use serde_json::json;

/// 2026-12-16 22:32:28 in Beijing.
const T: i64 = 1_797_431_548_000;
const ALICE: &str = "0x00000000000000000000000000000000000a11ce";
const BOB: &str = "0x0000000000000000000000000000000000000b0b";
const VENUE: &str = "0x00000000000000000000000000000000005e771e";
const SENDER: &str = "0x00000000000000000000000000000000000fab01";
const OTHER: &str = "0x00000000000000000000000000000000000fab02";
const COPYCAT: &str = "0x0000000000000000000000000000000000c0ffee";
pub(crate) const SELECTOR: &str = "12345678";
/// The exchange that the made-up logs are of: a real one, since no other is ever believed.
const EXCHANGE: &str = crate::config::EXCHANGES[0];
const ELSEWHERE: &str = crate::config::EXCHANGES[1];

fn a(text: &str) -> Amount {
    text.parse().unwrap()
}
fn hash(n: u64) -> String {
    format!("0x{n:064x}")
}

/// An order as a settlement call carries it: what it gives and what it wants for it.
#[derive(Clone)]
pub(crate) struct Made {
    pub who: String,
    pub token: U256,
    pub buy: bool,
    pub give: Amount,
    pub want: Amount,
}
fn buys(who: &str, token: u64, cash: &str, shares: &str) -> Made {
    Made {
        who: who.into(),
        token: U256::from(token),
        buy: true,
        give: a(cash),
        want: a(shares),
    }
}
fn sells(who: &str, token: u64, shares: &str, cash: &str) -> Made {
    Made {
        who: who.into(),
        token: U256::from(token),
        buy: false,
        give: a(shares),
        want: a(cash),
    }
}
/// The words of an order: twelve fixed ones, where its signature starts, and a signature
/// of 65 bytes.
fn order_words(o: &Made) -> Vec<String> {
    let n = |v: u128| format!("{v:064x}");
    let mut words = vec![
        n(77),
        format!("{:0>64}", &o.who[2..]),
        format!("{:0>64}", &o.who[2..]),
        n(0),
        format!("{:064x}", o.token),
        n(o.give.0),
        n(o.want.0),
        n(0),
        n(0),
        n(0),
        n(!o.buy as u128),
        n(0),
        n(13 * 32),
        n(65),
    ];
    words.extend(["ab".repeat(32), "cd".repeat(32), format!("{:0<64}", "1b")]);
    words
}
/// A settlement call: the taker gives `gave` and gets `got`, and `part` of what each of
/// the others gives is used.
pub(crate) fn call(taker: &Made, gave: &str, got: &str, makers: &[(Made, &str)]) -> String {
    let n = |v: usize| format!("{v:064x}");
    let first = order_words(taker);
    let count = makers.len();
    let each = first.len();
    let at_makers = 5 + each;
    let at_parts = at_makers + 1 + count + count * each;
    let mut words = vec![
        n(5 * 32),
        n(at_makers * 32),
        format!("{:064x}", a(gave).0),
        format!("{:064x}", a(got).0),
        n(at_parts * 32),
    ];
    words.extend(first);
    words.push(n(count));
    words.extend((0..count).map(|j| n((count + j * each) * 32)));
    for (maker, _) in makers {
        words.extend(order_words(maker));
    }
    words.push(n(count));
    words.extend(makers.iter().map(|(_, part)| format!("{:064x}", a(part).0)));
    format!("0x{SELECTOR}{}", words.concat())
}
/// A fill as the exchange logs it, as log number `index` of its block: what the order
/// `order` gave and got. The order that took the others has the exchange itself for the
/// other side.
pub(crate) fn fill_log(exchange: &str, tx: &str, index: u64, leg: &Leg, order: &str) -> Value {
    let n = |v: u128| format!("{v:064x}");
    let token = format!("{:064x}", leg.token.parse::<U256>().unwrap());
    let other = if leg.taker { exchange } else { COPYCAT };
    let words = match leg.side {
        Side::Buy => [n(0), token, n(leg.cash.0), n(leg.qty.0), n(0)],
        Side::Sell => [token, n(0), n(leg.qty.0), n(leg.cash.0), n(0)],
    };
    json!({"blockNumber": "0xb", "logIndex": format!("0x{index:x}"), "address": exchange,
        "blockHash": hash(11),
        "blockTimestamp": format!("0x{:x}", crate::units::now() / 1000),
        "transactionHash": tx,
        "topics": [*FILLED, order, topic_address(&leg.who), topic_address(other)],
        "data": format!("0x{}", words.concat())})
}
/// The receipt of a settlement with the call `input`, as a node gives it that holds its
/// block: a log of `exchange` for each of its fills, behind one of something else.
pub(crate) fn receipt(tx: &str, from: &str, exchange: &str, input: &str) -> Value {
    let mut logs = vec![
        json!({"blockNumber": "0xb", "logIndex": "0x3", "address": COPYCAT,
        "blockHash": hash(11), "transactionHash": tx, "data": "0x",
        "topics": [topic_address(from)]}),
    ];
    let legs = legs(input).unwrap();
    for (n, leg) in legs.iter().enumerate() {
        let n = n as u64;
        logs.push(fill_log(exchange, tx, 4 + n, leg, &hash(900 + n)));
    }
    json!({"transactionHash": tx, "from": from, "to": VENUE, "status": "0x1", "logs": logs})
}
/// ALICE buys 50 shares of token 7 for 26: 30 from an offer of BOB at 0.5, and 20 from
/// somebody who buys the other outcome at 0.45.
fn alice_buys() -> String {
    call(
        &buys(ALICE, 7, "52", "100"),
        "26",
        "50",
        &[
            (sells(BOB, 7, "60", "30"), "30"),
            (buys(OTHER, 8, "45", "100"), "9"),
        ],
    )
}
/// The transaction as a node pushes it. Its number in its sender's count is that of its hash.
fn pushed(tx: u64, from: &str, input: &str) -> Value {
    json!({"hash": hash(tx), "from": from, "to": VENUE, "input": input, "type": "0x2",
        "nonce": format!("0x{tx:x}")})
}
/// The same, with its signature taken as looked at and found right: these are not signed.
/// What is done about one that is wrong, and about those that are signed, is tested apart.
fn told(tx: &Value) -> Heard<'_> {
    let heard = heard(tx).unwrap();
    let legs = legs(heard.input).unwrap();
    let mut heard = heard.prove(&legs);
    heard.proven = true;
    heard
}
/// The bot's own nodes confirm what the watch has put up by `t`. Says how many there were.
fn confirm(watch: &mut Watch, t: i64) -> usize {
    let mut held = 0;
    while let Some(claim) = watch.claim(t) {
        watch.confirmed(&claim);
        held += 1;
    }
    held
}
/// A route that settlements with fills of [`EXCHANGE`] were seen along, and senders that
/// settled there. None of their transactions has a number yet.
fn known_of(route: &str, senders: &[&str]) -> Known {
    let met = |with: &str| Met {
        times: 1,
        last: T,
        with: [with.to_owned()].into(),
        nonce: None,
    };
    Known {
        routes: [(route.to_owned(), met(EXCHANGE))].into(),
        senders: senders
            .iter()
            .map(|sender| (sender.to_string(), met(route)))
            .collect(),
    }
}
fn known_route(route: &str) -> Known {
    known_of(route, &[])
}
fn leg(who: &str, token: u64, side: Side, taker: bool, qty: &str, cash: &str) -> Leg {
    Leg {
        who: who.into(),
        token: token.to_string(),
        side,
        taker,
        qty: a(qty),
        cash: a(cash),
        expires: 0,
        order: [0; 32],
    }
}

/// `all` without the names of the orders: see `an_order_goes_by_the_name_its_exchange_gives_it`.
fn unnamed(mut all: Vec<Leg>) -> Vec<Leg> {
    all.iter_mut().for_each(|leg| leg.order = [0; 32]);
    all
}

#[test]
fn a_settlement_call_is_read_fill_by_fill() {
    let legs = unnamed(legs(&alice_buys()).unwrap());
    assert_eq!(
        legs,
        [
            leg(ALICE, 7, Side::Buy, true, "50", "26"),
            leg(BOB, 7, Side::Sell, false, "30", "15"),
            // 9 of its 45 buy a fifth of the 100 shares it wants.
            leg(OTHER, 8, Side::Buy, false, "20", "9"),
        ]
    );
    // The venue's calls end in a tag that fills no word. It changes nothing.
    let tagged = format!("{}{}", alice_buys(), "7b".repeat(31));
    assert_eq!(unnamed(super::legs(&tagged).unwrap()), legs);
    // A sale that takes one bid.
    let sale = call(
        &sells(ALICE, 7, "40", "16"),
        "40",
        "18",
        &[(buys(BOB, 7, "45", "100"), "18")],
    );
    assert_eq!(
        unnamed(super::legs(&sale).unwrap()),
        [
            leg(ALICE, 7, Side::Sell, true, "40", "18"),
            leg(BOB, 7, Side::Buy, false, "40", "18"),
        ]
    );
    // What an order buys at its own price is rounded down, as the exchange does.
    let odd = call(
        &buys(ALICE, 7, "1", "3"),
        "1",
        "3",
        &[(sells(BOB, 7, "3", "1"), "2")],
    );
    let third = Amount(2 * ONE.0 / 3);
    assert_eq!(super::legs(&odd).unwrap()[1].cash, third);
}

/// `input` with word `n` of its arguments set to `word`.
fn with_word(input: &str, n: usize, word: &str) -> String {
    let at = 10 + n * 64;
    format!("{}{word:0>64}{}", &input[..at], &input[at + 64..])
}
#[test]
fn what_is_not_laid_out_as_a_settlement_is_read_as_nothing() {
    let good = alice_buys();
    assert!(legs(&good).is_some());
    let each = order_words(&buys(ALICE, 7, "1", "2")).len();
    // Where the parts of the call are: the taker's order, the list of the others, and
    // how much of each is used.
    let (taker, makers) = (5, 5 + each);
    let parts = makers + 1 + 2 + 2 * each;
    let first_maker = makers + 1 + 2;
    let wrong: Vec<(&str, String)> = vec![
        ("no call at all", "0x".into()),
        ("cut off in a word", good[..good.len() - 3].to_owned()),
        ("cut off after a word", good[..good.len() - 64].to_owned()),
        ("no hex", good.replacen("ab", "zz", 1)),
        ("an offset inside a word", with_word(&good, 0, "a1")),
        ("an offset past the end", with_word(&good, 1, "ffffe0")),
        ("no order to take", with_word(&good, makers, "0")),
        ("more orders than parts", with_word(&good, makers, "3")),
        ("fewer parts than orders", with_word(&good, parts, "1")),
        ("a side that is neither", with_word(&good, taker + 10, "2")),
        ("no token", with_word(&good, taker + 4, "0")),
        (
            "an order that gives nothing",
            with_word(&good, taker + 5, "0"),
        ),
        ("an account that is no address", {
            with_word(&good, taker + 1, &"f".repeat(64))
        }),
        (
            "a signature somewhere else",
            with_word(&good, taker + 12, "1c0"),
        ),
        (
            "a kind of signature nobody has",
            with_word(&good, taker + 11, "9"),
        ),
        ("more used than the order gives", {
            with_word(&good, parts + 1, &format!("{:x}", a("61").0))
        }),
        ("the taker pays more than a share is worth", {
            with_word(&good, 2, &format!("{:x}", a("51").0))
        }),
        ("the taker gets nothing", with_word(&good, 3, "0")),
        ("a price above one on the other side", {
            // BOB wants 61 for his 60 shares.
            with_word(&good, first_maker + 6, &format!("{:x}", a("61").0))
        }),
    ];
    for (what, input) in wrong {
        assert_eq!(legs(&input), None, "{what}");
    }
    // As many orders as were ever seen, and far more, are no trouble. One too many is.
    let many = |count: usize| {
        let others = (0..count).map(|_| (sells(BOB, 7, "1", "0.5"), "1"));
        let others = others.collect::<Vec<_>>();
        call(&buys(ALICE, 7, "200", "400"), "128", "256", &others)
    };
    assert_eq!(legs(&many(MAX_ORDERS)).unwrap().len(), MAX_ORDERS + 1);
    assert_eq!(legs(&many(MAX_ORDERS + 1)), None);
}

#[test]
fn a_pushed_transaction_is_taken_up_only_if_it_could_be_a_settlement() {
    let input = alice_buys();
    let tx = pushed(1, SENDER, &input);
    let heard = heard(&tx).unwrap();
    assert_eq!(
        (heard.tx.as_str(), heard.from.as_str()),
        (hash(1).as_str(), SENDER)
    );
    assert_eq!(heard.route(), format!("{VENUE}:0x{SELECTOR}"));
    // Upper case is the same contract, function and sender.
    let mut loud = pushed(1, &SENDER.to_uppercase().replace("0X", "0x"), &input);
    loud["input"] = json!(input.to_uppercase().replace("0X", "0x"));
    loud["to"] = json!(VENUE.to_uppercase().replace("0X", "0x"));
    let same = super::heard(&loud).unwrap();
    assert_eq!(
        (same.route(), same.from),
        (heard.route(), heard.from.clone())
    );
    // Without its number nothing can be said of whether it has settled before.
    for number in [Value::Null, json!(1), json!("1"), json!("0x")] {
        let mut tx = pushed(1, SENDER, &input);
        tx["nonce"] = number;
        assert!(super::heard(&tx).is_none(), "{}", tx["nonce"]);
    }
    // A transfer, a contract being made, a hash that is none.
    let mut tx = pushed(1, SENDER, &input);
    tx["input"] = json!("0xa9059cbb");
    assert!(super::heard(&tx).is_none());
    let mut tx = pushed(1, SENDER, &input);
    tx["to"] = Value::Null;
    assert!(super::heard(&tx).is_none());
    let mut tx = pushed(1, SENDER, &input);
    tx["hash"] = json!("0x1234");
    assert!(super::heard(&tx).is_none());
    // Only a hash was pushed.
    assert!(super::heard(&json!(hash(1))).is_none());

    let names = Names::of(&[ALICE.to_owned()].into());
    assert!(names.mentioned(&input));
    assert!(names.mentioned(&input.to_uppercase().replace("0X", "0x")));
    assert!(!Names::of(&[COPYCAT.to_owned()].into()).mentioned(&input));
    assert!(!Names::default().mentioned(&input));
    // The same digits across two words are not the account.
    let split = format!("0x{SELECTOR}{:0>96}{:0<32}", &ALICE[2..], "");
    assert!(!names.mentioned(&split));
    assert!(!names.mentioned("0x"));
}

fn spot(wallet: &str, side: Side) -> Spot {
    Spot {
        wallet: wallet.into(),
        market: "77".into(),
        dir: U,
        side,
    }
}
/// A buy of ALICE in market 77, as a call or a log has it.
fn alice(qty: &str, cash: &str, asks: &[(&str, &str)]) -> Placed {
    Placed {
        spot: spot(ALICE, Side::Buy),
        taker: true,
        qty: a(qty),
        cash: a(cash),
        least: (a("5"), a("1")),
        asks: Some(asks.iter().map(|(p, q)| (a(p), a(q))).collect()),
    }
}
fn heard_from(tx: u64, from: &str) -> Value {
    pushed(tx, from, &alice_buys())
}
/// Log number `index` of its block, from node 0, which came at `at`: its block is of
/// that second.
fn log(index: u64, at: i64) -> Origin<'static> {
    Origin {
        node: 0,
        index,
        stamp: Some(at - at.rem_euclid(1000)),
        exchange: EXCHANGE,
    }
}
/// A log of some other settlement from node 0, of a block of the second `at`.
fn heard_until(watch: &mut Watch, at: i64) {
    watch.logged(&hash(u64::MAX), None, at, log(0, at));
}
/// Everything that a sweep at `t` finds, written to the ledger.
fn write(c: &Connection, watch: &mut Watch, t: i64) -> Result<Done> {
    let cfg = Config::load("config.json")?;
    let done = watch.sweep(t);
    store(c, &cfg, &done, t)?;
    Ok(done)
}
fn kept(c: &Connection) -> Result<Vec<Sight>> {
    sights(c, beijing_day(T))
}
/// The bot's own feed had a fill of `tx` at `at`, of a block made at `block`, and handed
/// it to the decision 40 ms later.
fn fed(c: &Connection, tx: u64, index: u64, at: i64, block: i64) -> Result<()> {
    let id = format!("56:{}:{index}", hash(tx));
    db::raw(c, "chain", &id, at, &json!({}))?;
    c.execute(
        "INSERT INTO timings VALUES(?,?,?,?)",
        params![id, block, at + 10, at + 40],
    )?;
    Ok(())
}

#[test]
fn logs_that_repeat_a_call_make_a_record_and_bear_out_where_it_came_from() -> Result<()> {
    let c = db::memory()?;
    let mut watch = Watch::default();
    let route = format!("{VENUE}:0x{SELECTOR}");
    let tx = heard_from(1, SENDER);
    let call = told(&tx);
    assert!(!watch.knows(&route));
    watch.pushed(&call, vec![alice("50", "26", &[("0.52", "40")])], T, 0);
    // The same again, from another node, is not a second transaction.
    watch.pushed(&call, vec![alice("50", "26", &[("0.9", "1")])], T + 5, 1);
    assert_eq!(watch.waiting(), 1);
    // Its fill comes in two logs, and one of an account that is not tracked.
    let first = alice("30", "15.6", &[("0.55", "40")]);
    watch.logged(&hash(1), Some(first.clone()), T + 310, log(4, T + 310));
    watch.logged(&hash(1), None, T + 311, log(5, T + 311));
    let second = alice("20", "10.4", &[("0.99", "1")]);
    watch.logged(&hash(1), Some(second), T + 312, log(6, T + 312));
    // Another node sends the first of them too. It is the same log.
    let other = Origin {
        node: 1,
        ..log(4, T + 400)
    };
    watch.logged(&hash(1), Some(first), T + 400, other);
    // Nothing is written up before the other logs of the block can have come. That it
    // was pushed and has settled is counted at once.
    let early = write(&c, &mut watch, T + 310 + SETTLE_MS - 1)?;
    assert!(early.drafts.is_empty() && early.known.is_none());
    assert_eq!(
        early.tally,
        Tally {
            pushed: 1,
            settled: 1,
            ..Tally::default()
        }
    );
    assert!(!watch.knows(&route));
    let done = write(&c, &mut watch, T + 310 + SETTLE_MS)?;
    assert_eq!((done.drafts.len(), watch.waiting()), (1, 0));
    assert_eq!(done.tally, Tally::default());
    // The call said what the logs say. Both came from the nodes of the watch, so that is
    // no more than their word: nothing is learned before the bot's own have confirmed it.
    assert!(done.known.is_none() && !watch.knows(&route));
    assert!(!watch.trusts(SENDER, &route) && !watch.settles(&route, EXCHANGE));
    assert!(watch.claim(T + 310 + SETTLE_MS - 1).is_none());
    assert_eq!(confirm(&mut watch, T + 310 + SETTLE_MS), 1);
    // Then its contract and function are the venue's, and so is whoever sent it.
    assert!(watch.knows(&route) && watch.trusts(SENDER, &route));
    assert!(!watch.trusts(OTHER, &route));
    assert!(watch.settles(&route, EXCHANGE) && !watch.settles(&route, ELSEWHERE));
    assert!(watch.settles(&route, &EXCHANGE.to_uppercase()));
    let done = write(&c, &mut watch, T + 310 + SETTLE_MS)?;
    assert_eq!(Known::load(&c)?, done.known.unwrap());
    let sight = &kept(&c)?[0];
    assert_eq!(
        (
            sight.tx.as_str(),
            sight.wallet.as_str(),
            sight.market.as_str()
        ),
        (hash(1).as_str(), ALICE, "77")
    );
    assert_eq!((sight.dir, sight.side, sight.taker), (U, Side::Buy, true));
    assert_eq!((sight.qty, sight.cash), (a("50"), a("26")));
    assert_eq!(
        (sight.pushed, sight.node, sight.logged, sight.stamp),
        (Some(T), Some(0), Some(T + 310), Some(T))
    );
    // The bot's own feed did not have the fill: the watch's log says when it could be
    // seen, since it came with its block.
    assert_eq!((sight.fed, sight.handed, sight.block), (None, None, None));
    assert_eq!((sight.lead(), sight.same), (Some(310), Some(true)));
    // Nobody could have relied on the sender then: it was borne out only afterwards.
    assert!(!sight.known);
    // And only for calls to that contract: one that it sends elsewhere is a stranger's.
    assert!(watch.trusts(SENDER, &route));
    assert!(!watch.trusts(SENDER, &format!("{OTHER}:0x{SELECTOR}")));
    // They paid 0.52, and with the chase of one cent we pay 0.53 at the most. The
    // smallest order is 5 shares, and a buy of 1 in cash is fewer than that.
    assert_eq!((sight.limit, sight.need), (Some(a("0.53")), Some(a("5"))));
    assert_eq!((sight.ask0, sight.room0), (Some(a("0.52")), Some(a("40"))));
    assert_eq!((sight.ask1, sight.room1), (Some(a("0.55")), Some(ZERO)));

    // The next transaction of that sender could have been relied on when it was pushed.
    watch.pushed(
        &told(&heard_from(2, SENDER)),
        vec![alice("50", "26", &[])],
        T + 5_000,
        1,
    );
    watch.logged(
        &hash(2),
        Some(alice("50", "26", &[])),
        T + 5_200,
        log(1, T + 5_200),
    );
    write(&c, &mut watch, T + 60_000)?;
    let sights = kept(&c)?;
    assert_eq!(sights.len(), 2);
    assert!(sights[1].known && sights[1].node == Some(1));
    // No asks at either moment: there is a book, and nothing in it.
    assert_eq!((sights[1].ask0, sights[1].room0), (None, Some(ZERO)));
    // That a sender was seen again is written up only now and then: the venue settles
    // many times a second, and each time would be a write to the ledger.
    assert_eq!(Known::load(&c)?.senders[SENDER].times, 1);
    let wrote = T + 310 + SETTLE_MS;
    assert!(write(&c, &mut watch, wrote + AGAIN_MS - 1)?.known.is_none());
    assert!(write(&c, &mut watch, wrote + AGAIN_MS)?.known.is_some());
    assert_eq!(Known::load(&c)?.senders[SENDER].times, 2);
    assert_eq!(Known::load(&c)?.senders[SENDER].nonce, Some(2));
    // A sender that is new is written up as soon as it is confirmed, however lately the
    // others were. Its call named nobody, so that there is nothing else to write up.
    let t = wrote + AGAIN_MS + 10;
    watch.pushed(&told(&heard_from(3, OTHER)), vec![], t, 0);
    watch.logged(&hash(3), None, t + 200, log(1, t + 200));
    assert!(write(&c, &mut watch, t + 200 + SETTLE_MS)?.known.is_none());
    assert_eq!(confirm(&mut watch, t + 200 + SETTLE_MS), 1);
    assert!(write(&c, &mut watch, t + 200 + SETTLE_MS)?.known.is_some());
    assert!(Known::load(&c)?.senders.contains_key(OTHER));
    // And not again while nothing has come.
    assert!(write(&c, &mut watch, wrote + 3 * AGAIN_MS)?.is_empty());
    Ok(())
}

#[test]
fn when_a_fill_could_be_seen_is_what_the_bots_own_feed_says() -> Result<()> {
    let c = db::memory()?;
    let fresh = || Watch::with(known_of(&format!("{VENUE}:0x{SELECTOR}"), &[SENDER]));
    let mut watch = fresh();
    let push = |watch: &mut Watch, tx: u64, at: i64| {
        let call = heard_from(tx, SENDER);
        let then = alice("50", "26", &[("0.52", "40")]);
        watch.pushed(&told(&call), vec![then], at, 0);
    };
    let later = || Some(alice("50", "26", &[("0.52", "9")]));
    // The node of the watch ran seven seconds behind the chain: its log is no measure.
    // The bot's own feed had the fill 450 ms after the push, of a block made 200 ms
    // after it.
    push(&mut watch, 1, T);
    fed(&c, 1, 3, T + 450, T + 200)?;
    fed(&c, 1, 4, T + 470, T + 200)?;
    let stale = Origin {
        stamp: Some(T),
        ..log(3, T + 7_000)
    };
    watch.logged(&hash(1), later(), T + 7_000, stale);
    // The same, and the bot's feed did not have the fill: nothing says when.
    push(&mut watch, 2, T);
    watch.logged(&hash(2), later(), T + 7_000, stale);
    // A log that came with its block, 150 ms after the bot's own.
    push(&mut watch, 3, T);
    fed(&c, 3, 1, T + 300, T + 100)?;
    watch.logged(&hash(3), later(), T + 450, log(1, T + 450));
    // No log at all from the watch's nodes, and the bot's feed had the fill.
    push(&mut watch, 4, T);
    fed(&c, 4, 1, T + 600, T + 500)?;
    // A node that gives no block times: its log is no measure either.
    push(&mut watch, 5, T);
    let bare = Origin {
        stamp: None,
        ..log(1, T + 300)
    };
    watch.logged(&hash(5), later(), T + 300, bare);
    // A fill that the bot only found later, reading the blocks, has no time with it.
    push(&mut watch, 6, T);
    db::raw(
        &c,
        "chain",
        &format!("56:{}:2", hash(6)),
        T + 90_000,
        &json!({}),
    )?;
    write(&c, &mut watch, T + LOST_MS)?;
    let by = |tx: u64| kept(&c).unwrap().into_iter().find(|s| s.tx == hash(tx));
    let one = by(1).unwrap();
    assert_eq!((one.fed, one.block), (Some(T + 450), Some(T + 200)));
    // It was handed to the decision 40 ms after the first of its logs came.
    assert_eq!(one.handed, Some(T + 490));
    assert_eq!((one.landed(), one.lead()), (Some(T + 450), Some(450)));
    // The book of seven seconds later is not the book of the moment.
    assert_eq!(
        (one.room0, one.ask1, one.room1),
        (Some(a("40")), None, None)
    );
    assert_eq!(one.same, Some(true));
    let two = by(2).unwrap();
    assert_eq!(
        (two.logged, two.landed(), two.lead()),
        (Some(T + 7_000), None, None)
    );
    assert_eq!((two.ask1, two.room1), (None, None));
    let three = by(3).unwrap();
    assert_eq!((three.landed(), three.lead()), (Some(T + 300), Some(300)));
    assert_eq!((three.ask1, three.room1), (Some(a("0.52")), Some(a("9"))));
    let four = by(4).unwrap();
    assert_eq!(
        (four.logged, four.lead(), four.same),
        (None, Some(600), None)
    );
    let five = by(5).unwrap();
    assert_eq!((five.landed(), five.room1), (None, None));
    let six = by(6).unwrap();
    assert_eq!((six.logged, six.fed, six.landed()), (None, None, None));
    assert!(filled(&c, &six)? && !filled(&c, &two)? && !filled(&c, &four)?);
    // A log that came more than a moment after the bot's own is left out as well.
    let mut watch = fresh();
    push(&mut watch, 7, T);
    fed(&c, 7, 1, T + 300, T + 100)?;
    watch.logged(&hash(7), later(), T + 300 + NEAR_MS + 1, log(1, T + 601));
    write(&c, &mut watch, T + LOST_MS)?;
    assert_eq!(
        (by(7).unwrap().lead(), by(7).unwrap().room1),
        (Some(300), None)
    );
    Ok(())
}

#[test]
fn a_transaction_that_only_looks_like_the_venues_bears_out_nothing() -> Result<()> {
    let c = db::memory()?;
    let route = format!("{VENUE}:0x{SELECTOR}");
    let mut watch = Watch::default();
    watch.hears(0, T - 1_000);
    // Somebody sends the call of a real settlement to the same contract. It has another
    // hash, and the logs of the real one do not come under it.
    let copy = heard_from(9, COPYCAT);
    watch.pushed(
        &told(&copy),
        vec![alice("50", "26", &[("0.52", "40")])],
        T,
        0,
    );
    watch.logged(
        &hash(1),
        Some(alice("50", "26", &[("0.52", "40")])),
        T + 300,
        log(1, T + 300),
    );
    heard_until(&mut watch, T + LOST_MS - MARGIN_MS);
    assert!(write(&c, &mut watch, T + LOST_MS - 1)?.known.is_none());
    // The real fill, which nobody pushed, is written up after the wait for a late push.
    assert_eq!(kept(&c)?.len(), 1);
    assert_eq!((kept(&c)?[0].pushed, kept(&c)?[0].same), (None, None));
    // Anyone can push one. So it is not counted as one of the venue's that did not
    // settle, and it is no record of the account that it names.
    let strange = Tally {
        strange: 1,
        ..Tally::default()
    };
    let done = write(&c, &mut watch, T + LOST_MS)?;
    assert_eq!(done.tally, strange);
    assert!(done.known.is_none() && !watch.knows(&route));
    assert_eq!(confirm(&mut watch, T + LOST_MS), 0);
    assert!(Known::load(&c)?.senders.is_empty());
    assert_eq!(kept(&c)?.len(), 1);

    // The same once the route is known, with a call that names no tracked account: it
    // is looked at for its sender alone, and no block ever holds it.
    let mut watch = Watch::with(known_of(&route, &[SENDER]));
    watch.hears(0, T - 1_000);
    watch.pushed(&told(&copy), vec![], T, 0);
    assert_eq!(watch.waiting(), 1);
    heard_until(&mut watch, T + LOST_MS);
    let done = watch.sweep(T + LOST_MS);
    assert_eq!(done.tally, strange);
    assert!(done.drafts.is_empty() && done.known.is_none());
    assert!(!watch.trusts(COPYCAT, &route) && watch.trusts(SENDER, &route));
    // A call along a route that nothing has borne out, naming nobody, is not kept.
    let mut watch = Watch::default();
    watch.pushed(&told(&copy), vec![], T, 0);
    assert_eq!(watch.waiting(), 0);
    assert!(watch.sweep(T + LOST_MS).is_empty());
    Ok(())
}

#[test]
fn that_no_log_came_counts_only_if_a_node_was_heard_all_the_while() {
    let route = format!("{VENUE}:0x{SELECTOR}");
    // What the day's count says of a call that was pushed at T and had no log.
    let verdict = |prepare: &dyn Fn(&mut Watch)| {
        let mut watch = Watch::with(known_of(&route, &[SENDER]));
        let call = heard_from(1, SENDER);
        prepare(&mut watch);
        watch.pushed(&told(&call), vec![], T, 0);
        watch.sweep(T + LOST_MS).tally
    };
    let lost = Tally {
        pushed: 1,
        lost: 1,
        ..Tally::default()
    };
    let blind = Tally {
        pushed: 1,
        blind: 1,
        ..Tally::default()
    };
    let until = T + LOST_MS - MARGIN_MS;
    // A node was listened to from before the push, and has sent logs of blocks up to
    // the end of the wait.
    assert_eq!(
        verdict(&|w| {
            w.hears(0, T - 1);
            heard_until(w, until);
        }),
        lost
    );
    // No node was listened to at all.
    assert_eq!(verdict(&|_| {}), blind);
    // Its logs stopped: the newest block it sent is too old.
    assert_eq!(
        verdict(&|w| {
            w.hears(0, T - 1);
            heard_until(w, until - 1_000);
        }),
        blind
    );
    // It was only listened to from after the push: the logs may have come before.
    assert_eq!(
        verdict(&|w| {
            w.hears(0, T + 1);
            heard_until(w, until);
        }),
        blind
    );
    // The connection was made anew after the push, and the new one does not know what
    // the old one missed.
    assert_eq!(
        verdict(&|w| {
            w.hears(0, T - 1);
            w.hears(0, T + 1);
            heard_until(w, until);
        }),
        blind
    );
    // One node of two is enough, and the logs of another do not stand in for it.
    assert_eq!(
        verdict(&|w| {
            w.hears(0, T + 1);
            w.hears(1, T - 1);
            heard_until(w, until);
        }),
        blind
    );
    assert_eq!(
        verdict(&|w| {
            w.hears(0, T + 1);
            w.hears(1, T - 1);
            let at = until + 400;
            let from = Origin {
                node: 1,
                ..log(0, at)
            };
            w.logged(&hash(u64::MAX), None, at, from);
        }),
        lost
    );
}

#[test]
fn logs_that_say_something_else_bear_out_nothing() -> Result<()> {
    let c = db::memory()?;
    let route = format!("{VENUE}:0x{SELECTOR}");
    // A cent less in cash. Fewer shares. A sale where the call said a buy. No log of
    // the account at all, only one of somebody else.
    let sale = Placed {
        spot: spot(ALICE, Side::Sell),
        ..alice("50", "26", &[])
    };
    let cases = [
        Some(alice("50", "25.99", &[])),
        Some(alice("49.999999999999999999", "26", &[])),
        Some(sale),
        None,
    ];
    for (n, logged) in cases.into_iter().enumerate() {
        let mut watch = Watch::default();
        let tx = n as u64 + 1;
        watch.pushed(
            &told(&heard_from(tx, SENDER)),
            vec![alice("50", "26", &[])],
            T,
            0,
        );
        watch.logged(&hash(tx), logged, T + 200, log(1, T + 200));
        let done = write(&c, &mut watch, T + 200 + SETTLE_MS)?;
        assert!(done.known.is_none() && !watch.knows(&route), "case {n}");
        // It is not even put up to be confirmed.
        assert_eq!(confirm(&mut watch, T + LOST_MS), 0, "case {n}");
        assert_eq!(done.tally.settled, 1, "case {n}");
        let mine = kept(&c)?.into_iter().filter(|s| s.tx == hash(tx));
        assert!(mine.clone().count() >= 1, "case {n}");
        assert!(mine.into_iter().all(|s| s.same == Some(false)), "case {n}");
    }
    Ok(())
}

#[test]
fn a_fill_is_kept_whether_its_transaction_was_pushed_late_or_never() -> Result<()> {
    let c = db::memory()?;
    let route = format!("{VENUE}:0x{SELECTOR}");
    let mut watch = Watch::with(known_route(&route));
    // The log first, and its transaction a moment later.
    watch.logged(&hash(1), Some(alice("50", "26", &[])), T, log(1, T));
    watch.pushed(
        &told(&heard_from(1, SENDER)),
        vec![alice("50", "26", &[])],
        T + 120,
        0,
    );
    // A log whose transaction no node pushes.
    watch.logged(
        &hash(2),
        Some(alice("10", "5", &[])),
        T + 50,
        log(1, T + 50),
    );
    // The first log of a transaction can be of other accounts. Its late push is still
    // the push of the fill that the next log tells of.
    watch.logged(&hash(3), None, T + 60, log(1, T + 60));
    watch.logged(&hash(3), Some(alice("8", "4", &[])), T + 61, log(2, T + 61));
    watch.pushed(
        &told(&heard_from(3, SENDER)),
        vec![alice("8", "4", &[])],
        T + 90,
        0,
    );
    let done = write(&c, &mut watch, T + 61 + SETTLE_MS)?;
    assert_eq!((done.drafts.len(), watch.waiting()), (2, 1));
    let third = kept(&c)?.into_iter().find(|s| s.tx == hash(3)).unwrap();
    // Its time is that of the log that tells of the tracked account.
    assert_eq!((third.pushed, third.logged), (Some(T + 90), Some(T + 61)));
    assert_eq!((third.lead(), third.same), (None, Some(true)));
    // A transaction with logs is the venue's, whichever came first. Two of one sender
    // are not both put up: one is enough to confirm it.
    assert_eq!((done.tally.pushed, done.tally.settled), (2, 2));
    assert_eq!(confirm(&mut watch, T + 61 + SETTLE_MS), 1);
    assert!(watch.trusts(SENDER, &route));
    let late = kept(&c)?.into_iter().find(|s| s.tx == hash(1)).unwrap();
    assert_eq!((late.pushed, late.logged), (Some(T + 120), Some(T)));
    assert_eq!((late.lead(), late.same), (None, Some(true)));
    assert!(
        write(&c, &mut watch, T + 50 + LATE_MS - 1)?
            .drafts
            .is_empty()
    );
    assert_eq!(write(&c, &mut watch, T + 50 + LATE_MS)?.drafts.len(), 1);
    let never = kept(&c)?.into_iter().find(|s| s.tx == hash(2)).unwrap();
    assert_eq!((never.pushed, never.node, never.same), (None, None, None));
    assert_eq!((never.qty, never.cash), (a("10"), a("5")));
    Ok(())
}

#[test]
fn settlements_between_other_accounts_are_only_counted() {
    let route = format!("{VENUE}:0x{SELECTOR}");
    let mut watch = Watch::with(known_of(&route, &[SENDER, OTHER]));
    watch.hears(0, T - 1_000);
    watch.pushed(&told(&heard_from(1, SENDER)), vec![], T, 0);
    watch.pushed(&told(&heard_from(2, OTHER)), vec![], T, 0);
    // A log of a transaction that was never pushed is nothing to keep. Where a node
    // pushes it only after that, it is not one more that waits for its logs.
    watch.logged(&hash(3), None, T + 100, log(1, T + 100));
    assert_eq!(watch.waiting(), 2);
    watch.pushed(&told(&heard_from(3, OTHER)), vec![], T + 150, 0);
    assert_eq!(watch.waiting(), 2);
    watch.logged(&hash(1), None, T + 200, log(2, T + 200));
    watch.logged(&hash(1), None, T + 201, log(3, T + 201));
    assert_eq!(watch.waiting(), 1);
    // A slower node pushes the first only now. It is done with, and not another.
    watch.pushed(&told(&heard_from(1, SENDER)), vec![], T + 300, 1);
    assert_eq!(watch.waiting(), 1);
    heard_until(&mut watch, T + LOST_MS);
    let done = watch.sweep(T + LOST_MS);
    assert!(done.drafts.is_empty());
    assert_eq!(
        done.tally,
        Tally {
            pushed: 2,
            settled: 1,
            lost: 1,
            ..Tally::default()
        }
    );
    // That SENDER settled once more is kept, with the number that its transaction had.
    let known = done.known.unwrap();
    assert_eq!(
        known.senders[SENDER],
        Met {
            times: 2,
            last: T + 200,
            with: [route.clone()].into(),
            nonce: Some(1),
        }
    );
    assert_eq!(
        (known.senders[OTHER].times, known.senders[OTHER].nonce),
        (1, None)
    );
    // That it was done with is not remembered for ever: only for as long as a node may
    // lag. After that its number says so, for as long as its sender is remembered.
    let again = |watch: &mut Watch, at: i64| {
        watch.pushed(&told(&heard_from(1, SENDER)), vec![], at, 1);
        assert_eq!(watch.waiting(), 0);
        watch.sweep(at).tally.stale
    };
    assert_eq!(again(&mut watch, T + RECENT_MS), 0);
    watch.sweep(T + 200 + RECENT_MS);
    assert_eq!(again(&mut watch, T + 201 + RECENT_MS), 1);

    // More than can wait are let go by, and said so.
    let mut watch = Watch::with(known_of(&route, &[SENDER]));
    let input = alice_buys();
    for n in 0..OPEN as u64 + 3 {
        watch.pushed(&told(&pushed(n, SENDER, &input)), vec![], T, 0);
    }
    // A fill of a tracked account is let go by as well, and one of a transaction that
    // waits already is not.
    watch.logged(&hash(1 << 40), Some(alice("1", "0.5", &[])), T, log(1, T));
    watch.logged(&hash(5), Some(alice("1", "0.5", &[])), T, log(2, T));
    assert_eq!(watch.waiting(), OPEN);
    let done = watch.sweep(T + 1);
    assert_eq!((done.tally.pushed, done.tally.dropped), (OPEN as u64, 4));
}

#[test]
fn only_so_many_senders_are_remembered_and_the_stalest_go() {
    let mut all = BTreeMap::new();
    for n in 0..SENDERS as i64 {
        Known::met(&mut all, &format!("0x{n:040x}"), "a", T + n, SENDERS);
    }
    assert_eq!(all.len(), SENDERS);
    // One more: the one that settled longest ago goes.
    Known::met(&mut all, COPYCAT, "a", T + SENDERS as i64, SENDERS);
    assert_eq!(all.len(), SENDERS);
    assert!(all.contains_key(COPYCAT) && !all.contains_key(&format!("0x{:040x}", 0)));
    assert!(all.contains_key(&format!("0x{:040x}", 1)));
    // A week later all of those are stale, and go at once when there is no room.
    let later = T + SENDERS as i64 + KNOWN_MS + 1;
    assert!(Known::met(&mut all, SENDER, "a", later, SENDERS));
    assert_eq!(all.keys().collect::<Vec<_>>(), [SENDER]);
    assert_eq!(
        all[SENDER],
        Met {
            times: 1,
            last: later,
            with: ["a".to_owned()].into(),
            nonce: None,
        }
    );
    // Seen again with what it was seen with, it is nothing new. With something else it is.
    assert!(!Known::met(&mut all, SENDER, "a", later + 1, SENDERS));
    assert!(Known::met(&mut all, SENDER, "b", later + 2, SENDERS));
    assert_eq!((all[SENDER].times, all[SENDER].with.len()), (3, 2));
}

/// A finished buy of `wallet`, pushed `lead` before its log. Negative: after it.
#[allow(clippy::too_many_arguments)]
fn seen(
    c: &Connection,
    watch: &mut Watch,
    tx: u64,
    wallet: &str,
    lead: i64,
    at: i64,
    then: &[(&str, &str)],
    later: &[(&str, &str)],
) -> Result<()> {
    let placed = |asks: &[(&str, &str)]| Placed {
        spot: spot(wallet, Side::Buy),
        ..alice("50", "26", asks)
    };
    let call = pushed(tx, SENDER, &alice_buys());
    watch.pushed(&told(&call), vec![placed(then)], at - lead, 0);
    watch.logged(&hash(tx), Some(placed(later)), at, log(1, at));
    write(c, watch, at + LATE_MS)?;
    confirm(watch, at + LATE_MS);
    Ok(())
}

#[test]
fn the_page_counts_a_day_of_what_was_seen() -> Result<()> {
    let c = db::memory()?;
    let mut watch = Watch::default();
    watch.hears(0, T - 10_000);
    let copied: BTreeSet<String> = [ALICE.to_owned()].into();
    let empty = page(&c, false, &copied, "", T)?;
    assert!(empty.contains("【开关】关。发 /ahead on 打开"), "{empty}");
    assert!(empty.contains("这一天没有记到跟单对象的成交。"), "{empty}");
    assert!(!empty.contains("打开后要等"), "{empty}");
    assert!(page(&c, true, &copied, "", T)?.contains("没有在运行"));
    assert!(page(&c, true, &copied, "明年", T)?.contains("看不懂这个日期"));

    let (deep, thin): (&[_], &[_]) = (&[("0.52", "40")], &[("0.52", "4"), ("0.56", "90")]);
    // The bot's own feed had the first fill 180 ms after it was pushed, of a block that
    // was made 120 ms after the push.
    fed(&c, 1, 3, T - 20, T - 80)?;
    fed(&c, 1, 9, T + 900, T - 80)?;
    // Another transaction whose hash only starts the same is not that fill.
    let near = format!("56:{}0:1", hash(2));
    db::raw(&c, "chain", &near, T - 5_000, &json!({}))?;
    c.execute(
        "INSERT INTO timings VALUES(?,?,?,?)",
        params![near, T, T, T],
    )?;
    // Four buys of ALICE pushed ahead: the book has enough within our limit at both
    // moments, only at the push, only at the log, and at neither.
    seen(&c, &mut watch, 1, ALICE, 200, T, deep, deep)?;
    seen(&c, &mut watch, 2, ALICE, 300, T + 1, deep, thin)?;
    seen(&c, &mut watch, 3, ALICE, 400, T + 2, thin, deep)?;
    seen(&c, &mut watch, 4, ALICE, 500, T + 3, thin, thin)?;
    // One pushed after its log, and one of an account that is only watched.
    seen(&c, &mut watch, 5, ALICE, -40, T + 4, deep, deep)?;
    seen(&c, &mut watch, 6, BOB, 250, T + 5, deep, &[("0.51", "40")])?;
    // A sale that no node pushed, and a buy that no block held.
    let sale = Placed {
        spot: spot(ALICE, Side::Sell),
        asks: None,
        ..alice("10", "5", &[])
    };
    watch.logged(&hash(7), Some(sale), T + 6, log(1, T + 6));
    let call = |tx: u64| pushed(tx, SENDER, &alice_buys());
    let buy = || vec![alice("50", "26", deep)];
    watch.pushed(&told(&call(8)), buy(), T + 7, 0);
    // One whose log came from a node that ran five seconds behind, and one that the
    // watch had no log of and that the bot found later, reading the blocks.
    watch.pushed(&told(&call(9)), buy(), T + 8, 0);
    let stale = Origin {
        stamp: Some(T),
        ..log(1, T + 5_008)
    };
    watch.logged(&hash(9), Some(alice("50", "26", deep)), T + 5_008, stale);
    watch.pushed(&told(&call(10)), buy(), T + 20_000, 0);
    // The node's logs reach far enough to say that the eighth never settled, and not
    // far enough for the tenth.
    heard_until(&mut watch, T + 63_000);
    write(&c, &mut watch, T + 20_000 + LOST_MS)?;
    db::raw(
        &c,
        "chain",
        &format!("56:{}:4", hash(10)),
        T + 90_000,
        &json!({}),
    )?;
    db::put(
        &c,
        STATE,
        &State {
            since: T - 3_600_000,
            at: T + 20_000 + LOST_MS,
            lines: vec![
                Line {
                    host: "node.example".into(),
                    state: "在推送".into(),
                    pushes: 900,
                },
                Line {
                    host: "other.example".into(),
                    state: "不推送待打包交易，只用它的成交日志".into(),
                    pushes: 0,
                },
            ],
        },
    )?;
    let t = T + 20_000 + LOST_MS + 10_000;
    let text = page(&c, true, &copied, "", t)?;
    for line in [
        "提前看 · 今天 12-16",
        "【开关】开，21:32 起在记录",
        "【节点】node.example：在推送；other.example：不推送待打包交易，只用它的成交日志",
        "【平台的结算交易】提前推送 9 笔，成交 7 笔，60 秒内没成交 1 笔，\
         没法判断 1 笔（那段时间节点的成交日志断了或落后）；已认出平台的发送地址 1 个",
        "【跟单对象的成交】10 笔（买 9，卖 1）",
        "提前看到 5 笔（50%），比机器人收到这笔成交早 0.30 秒（中位数，一半在 0.25–0.40 秒）",
        "比机器人开始判断这笔成交早 0.22 秒（中位数）",
        "推送到达时，离这笔成交所在区块的出块时间还有 0.12 秒（中位数）",
        // The first of them bore the sender out, so that it was known for the others.
        "提前看到的里面，发送地址当时已经认出的 4 笔（80%）",
        "推送得比成交还晚 1 笔；一直没推送 1 笔；推送了但没成交 1 笔（60 秒内没有成交日志，账本里也没有）",
        "另有 2 笔推送过、也成交了，但当时链上数据来得晚，算不出早多久",
        "推送的内容和链上成交一致 7 笔，不一致 0 笔",
        "【买入时的盘口】提前看到、两个时刻都有盘口的买入 5 笔",
        "提前看到时限价内够买、到机器人收到成交时已经不够：1 笔（20%）",
        "两个时刻都够买：2 笔；都不够：1 笔；后来才够：1 笔",
        "卖一价：后一个时刻变贵 0 笔，没变 4 笔，变便宜 1 笔",
        "0x00000000…：9 笔，提前看到 4 笔，早 0.30 秒；1 笔买入只有提前时够买",
        "0x00000000…（仅观察）：1 笔，提前看到 1 笔，早 0.25 秒",
        "发 /ahead 昨天 或 /ahead YYYY-MM-DD 看别的日子，/ahead off 关掉记录。",
    ] {
        assert!(text.contains(line), "{line}\n--- in ---\n{text}");
    }
    // The next day it is yesterday's, and today has nothing yet.
    let next = t + 86_400_000;
    assert!(page(&c, true, &copied, "昨天", next)?.contains("提前看 · 昨天 12-16"));
    assert!(page(&c, true, &copied, "2026-12-16", next)?.contains("提前看到 5 笔"));
    let today = page(&c, true, &copied, "", next)?;
    assert!(today.contains("这一天没有记到跟单对象的成交。打开后要等对方有成交才有记录。"));
    // Its nodes were written a day ago: the watch does not run.
    assert!(today.contains("没有在运行") && !today.contains("【节点】"));

    assert!(page(&c, false, &copied, "明年", t)?.contains("看不懂这个日期"));
    Ok(())
}

#[test]
fn a_push_that_came_after_its_blocks_own_time_is_said_so() -> Result<()> {
    let c = db::memory()?;
    let mut watch = Watch::with(known_of(&format!("{VENUE}:0x{SELECTOR}"), &[SENDER]));
    // The block was made 150 ms before the node pushed the transaction, and the bot's
    // feed had the fill 300 ms after the push.
    let call = heard_from(1, SENDER);
    watch.pushed(&told(&call), vec![alice("50", "26", &[])], T, 0);
    fed(&c, 1, 2, T + 300, T - 150)?;
    write(&c, &mut watch, T + LOST_MS)?;
    let text = page(&c, false, &BTreeSet::new(), "", T + LOST_MS)?;
    for line in [
        "提前看到 1 笔（100%），比机器人收到这笔成交早 0.30 秒",
        "比机器人开始判断这笔成交早 0.34 秒（中位数）",
        "推送到达时，这笔成交所在的区块已经出块 0.15 秒（中位数），只是区块还没传到节点",
        // The watch had no log of it: nothing says whether the call was right.
        "推送的内容和链上成交一致 0 笔，不一致 0 笔",
        "0x00000000…（仅观察）：1 笔，提前看到 1 笔，早 0.30 秒",
    ] {
        assert!(text.contains(line), "{line}\n--- in ---\n{text}");
    }
    // No node's logs were heard, so that the count cannot say whether it settled. The
    // record can: the bot's own feed had the fill.
    assert!(text.contains("提前推送 1 笔，成交 0 笔，60 秒内没成交 0 笔，没法判断 1 笔"));
    assert!(text.contains("推送了但没成交 0 笔") && !text.contains("算不出早多久"));
    // There is no book of the later moment to compare with.
    assert!(!text.contains("【买入时的盘口】"), "{text}");
    Ok(())
}

#[test]
fn the_count_of_the_venues_settlements_is_kept_by_day_for_some_days() -> Result<()> {
    let c = db::memory()?;
    let cfg = Config::load("config.json")?;
    let mut buys = Buys::default();
    buys.note(None);
    buys.note(Some("盘口过期"));
    let one = Done {
        tally: Tally {
            pushed: 3,
            settled: 2,
            lost: 1,
            ..Tally::default()
        },
        buys: buys.clone(),
        ..Done::default()
    };
    for day in 0..DAYS + 2 {
        store(&c, &cfg, &one, T + day * 86_400_000)?;
        store(&c, &cfg, &one, T + day * 86_400_000 + 1)?;
    }
    let days = db::get::<BTreeMap<i64, Tally>>(&c, TALLY)?.unwrap();
    let last = beijing_day(T) + DAYS + 1;
    let kept = days.keys().copied().collect::<Vec<_>>();
    assert_eq!(kept, (last - DAYS + 1..=last).collect::<Vec<_>>());
    assert!(days.values().all(|day| day.pushed == 6 && day.lost == 2));
    // What was done about the pushed buys is counted by day and kept as long.
    let done = db::get::<BTreeMap<i64, Buys>>(&c, BUYS)?.unwrap();
    assert_eq!(done.keys().copied().collect::<Vec<_>>(), kept);
    let twice = Buys {
        made: 2,
        left: BTreeMap::from([("盘口过期".to_owned(), 2)]),
        unsettled: 0,
    };
    assert!(done.values().all(|day| *day == twice), "{done:?}");
    assert_eq!(super::buys(&c, last)?, twice);
    assert_eq!(super::buys(&c, last - DAYS)?, Buys::default());
    // Nothing to write leaves the ledger alone.
    assert!(Done::default().is_empty() && !one.is_empty());
    store(&c, &cfg, &Done::default(), T)?;
    assert_eq!(db::get::<BTreeMap<i64, Tally>>(&c, TALLY)?.unwrap(), days);
    Ok(())
}

/// The records serve nothing that the bot does. The ledger's tidying drops them after the
/// days that the page and the chat name, and not before.
#[test]
fn records_go_with_the_ledgers_tidying_after_the_days_that_are_named() -> Result<()> {
    let mut c = db::memory()?;
    let route = format!("{VENUE}:0x{SELECTOR}");
    let mut watch = Watch::with(known_route(&route));
    let (day, kept_ms) = (86_400_000, KEPT_DAYS * 86_400_000);
    seen(&c, &mut watch, 1, ALICE, 300, T, &[], &[])?;
    seen(&c, &mut watch, 2, ALICE, 300, T + day, &[], &[])?;
    let left = |c: &Connection| -> Result<i64> {
        let count = "SELECT count(*) FROM raw WHERE source=?";
        Ok(c.query_row(count, [SOURCE], |r| r.get(0))?)
    };
    assert_eq!(left(&c)?, 2);
    db::prune(&mut c, T + kept_ms - 60_000)?;
    assert_eq!(left(&c)?, 2);
    db::prune(&mut c, T + kept_ms + 60_000)?;
    assert_eq!(left(&c)?, 1);
    assert_eq!(sights(&c, beijing_day(T + day))?.len(), 1);
    db::prune(&mut c, T + day + kept_ms + 60_000)?;
    assert_eq!(left(&c)?, 0);
    Ok(())
}

/// `bytes` in hex.
fn spelled(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// The fills of an order are logged under the name that its exchange signs for it. An
/// order that was made ahead of a buy is told from a second one by that name, so it has
/// to be the exchange's to the last bit.
///
/// What is expected here was worked out apart from this program, with another
/// implementation of the hash. `docs/validation.md` says how the names were compared
/// with those in the venue's own logs.
#[test]
fn an_order_goes_by_the_name_its_exchange_gives_it() {
    const HERE: &str = "0x00000000000000000000000000000000000e8c4a";
    const THERE: &str = "0x00000000000000000000000000000000000e8c4b";
    let input = alice_buys();
    let all = legs(&input).unwrap();
    let (hers, his) = (all[0].order, all[1].order);
    assert_eq!(
        spelled(&hers),
        "697a24325b168a9775aaab0cd050084a1201651441eda20ada591035bfd4ad2c"
    );
    assert_eq!(
        spelled(&his),
        "88b8cff4ca41241a76e22004c9a888131448ae1a8ddcd7e30e6b8a1f11ada5dc"
    );
    let named = |order: &[u8; 32], exchange: &str| order_name(order, exchange).unwrap();
    assert_eq!(
        named(&hers, HERE),
        "0xbdb44003eeb38fe988e684754dbb71820eae5c3b5103e6749f788f93c6ed4c6b"
    );
    assert_eq!(
        named(&his, HERE),
        "0xd4c4a127c83473081d65b763147e60131a44466d165c02a57cd3a13e05f5e781"
    );
    // The same orders at another exchange are other orders.
    assert_eq!(
        named(&hers, THERE),
        "0x1bd8752e2fdbea082de989bb9a44d54538515b776b3333e5e95d9ce8b69b6704"
    );
    assert_eq!(
        named(&his, THERE),
        "0xa637c260239972aa1353c179a24d6308f35384d202663aa728e99987779466b0"
    );
    // However the exchange's address is spelled.
    let loud = HERE.to_uppercase().replace("0X", "0x");
    assert_eq!(named(&hers, &loud), named(&hers, HERE));
    // What is no address names nothing.
    let long = format!("{HERE}00");
    let odd = HERE.replace('e', "g");
    for no_address in ["", "0x", &HERE[2..], &HERE[..41], &HERE[..40], &long, &odd] {
        assert_eq!(order_name(&hers, no_address), None, "{no_address:?}");
    }

    // Each of an order's twelve words is part of its name. The taker's order starts at
    // word 5 of the call's arguments.
    let name = |input: &str| order(&input[10..], 5).map(|o| o.name);
    assert_eq!(name(&input), Some(hers));
    let bob = &BOB[2..];
    let wei = |text: &str| format!("{:x}", a(text).0);
    let other: [(usize, String); 12] = [
        (5, "4e".into()),
        (6, bob.into()),
        (7, bob.into()),
        (8, bob.into()),
        (9, "8".into()),
        (10, wei("53")),
        (11, wei("101")),
        (12, "1".into()),
        (13, "1".into()),
        (14, "1".into()),
        (15, "1".into()),
        (16, "1".into()),
    ];
    let mut names = BTreeSet::from([hers]);
    for (n, word) in &other {
        let changed = name(&with_word(&input, *n, word));
        names.insert(changed.unwrap_or_else(|| panic!("word {n} is not read")));
    }
    assert_eq!(names.len(), 13);
    // Its signature is not: how long it is and what it says changes nothing.
    for (n, word) in [(18, "56"), (19, "11"), (20, "22"), (21, "33")] {
        assert_eq!(name(&with_word(&input, n, word)), Some(hers), "word {n}");
    }
}

/// Only a push of a sender that was seen to settle along a route that was seen to carry
/// settlements is one to act on, and only the first time it is heard of.
#[test]
fn a_push_is_one_to_act_on_only_from_where_settlements_were_seen_to_come() -> Result<()> {
    let c = db::memory()?;
    let mut watch = Watch::default();
    let route = format!("{VENUE}:0x{SELECTOR}");
    let buy = || vec![alice("50", "26", &[("0.52", "40")])];
    let push = |watch: &mut Watch, tx: &Value, at: i64, node: usize| {
        watch.pushed(&told(tx), buy(), at, node)
    };
    // Nobody is known at first: the call is watched, and no more.
    assert!(!push(&mut watch, &heard_from(1, SENDER), T, 0));
    watch.logged(&hash(1), Some(buy().remove(0)), T + 300, log(1, T + 300));
    write(&c, &mut watch, T + 300 + SETTLE_MS)?;
    confirm(&mut watch, T + 300 + SETTLE_MS);
    assert!(watch.trusts(SENDER, &route));

    // The next call of that sender is one to act on. Once: another node repeats it.
    let next = heard_from(2, SENDER);
    assert!(push(&mut watch, &next, T + 5_000, 0));
    assert!(!push(&mut watch, &next, T + 5_001, 1));
    // A call laid out alike, to the same contract, by a sender nobody saw settle.
    assert!(!push(&mut watch, &heard_from(3, COPYCAT), T + 5_002, 0));
    // The sender that is known, calling another contract.
    let mut elsewhere = heard_from(4, SENDER);
    elsewhere["to"] = json!(OTHER);
    assert!(!push(&mut watch, &elsewhere, T + 5_003, 0));
    // A call whose log was here first has settled: there is nothing to be ahead of.
    watch.logged(
        &hash(5),
        Some(buy().remove(0)),
        T + 6_000,
        log(1, T + 6_000),
    );
    assert!(!push(&mut watch, &heard_from(5, SENDER), T + 6_001, 0));
    // Nor is there once it was done with: pushed, logged and written up.
    watch.logged(
        &hash(2),
        Some(buy().remove(0)),
        T + 5_300,
        log(2, T + 5_300),
    );
    write(&c, &mut watch, T + 6_000 + LATE_MS)?;
    assert!(!push(&mut watch, &next, T + 6_000 + LATE_MS + 1, 0));
    // A call that names no tracked account is as much the venue's. Whether anything in
    // a call is to be bought is for whoever asks to find out.
    let none = |watch: &mut Watch, tx: u64, at: i64| {
        watch.pushed(&told(&heard_from(tx, SENDER)), vec![], at, 0)
    };
    assert!(none(&mut watch, 6, T + 30_000));
    Ok(())
}

/// The same as [`told`], but the sender that the node names has not signed it.
fn unsigned(tx: &Value) -> Heard<'_> {
    let mut heard = told(tx);
    heard.proven = false;
    heard
}
/// A node can name whom it likes as the sender, and push what it likes under the hash of a
/// true transaction. A copy that its sender has not signed is as if it had not come. The
/// true one is still the first when another node pushes it, and it is its own sender that
/// counts when the logs come.
#[test]
fn a_copy_that_its_sender_has_not_signed_is_as_if_it_had_not_come() -> Result<()> {
    let route = format!("{VENUE}:0x{SELECTOR}");
    let buy = || vec![alice("50", "26", &[])];
    let mut watch = Watch::with(known_of(&route, &[SENDER]));
    let tx = heard_from(9, SENDER);
    for at in [T, T + 1] {
        assert!(!watch.pushed(&unsigned(&tx), buy(), at, 0));
        assert!(!watch.has(&hash(9)) && watch.waiting() == 0);
    }
    assert!(watch.pushed(&told(&tx), buy(), T + 2, 1));
    // The true one is here now: another copy is a repetition, whatever it says.
    assert!(!watch.pushed(&unsigned(&tx), buy(), T + 3, 0));
    // A call that is none of the venue's, and names nobody, is not even counted.
    let mut other = heard_from(10, SENDER);
    other["to"] = json!(OTHER);
    assert!(!watch.pushed(&unsigned(&other), vec![], T + 4, 0));
    let counts = Tally {
        pushed: 1,
        forged: 2,
        ..Tally::default()
    };
    assert_eq!(watch.sweep(T + 5).tally, counts);

    // An attacker puts its own address in the place of the sender of a true settlement, and
    // its copy comes first. Whether the logs come after it or came before it: nobody is
    // put up for having sent it, and it is written up as never pushed.
    for (tx, logs_first) in [(20, false), (21, true)] {
        let copy = heard_from(tx, COPYCAT);
        let at = T + 1_000 * tx as i64;
        let log = |watch: &mut Watch| {
            watch.logged(&hash(tx), buy().pop(), at + 400, log(1, at + 400));
        };
        if logs_first {
            log(&mut watch);
        }
        assert!(!watch.pushed(&unsigned(&copy), buy(), at + 500, 0));
        if !logs_first {
            log(&mut watch);
        }
        let done = watch.sweep(at + 400 + LATE_MS);
        assert!(done.drafts.iter().any(|d| d.tx == hash(tx)));
        let its = done.drafts.iter().filter(|d| d.tx == hash(tx));
        assert!(its.clone().count() == 1 && its.clone().all(|d| d.call.is_none()));
        assert_eq!((done.tally.forged, done.tally.settled), (1, 0));
        assert_eq!(confirm(&mut watch, at + 400 + LATE_MS), 0);
        assert!(!watch.trusts(COPYCAT, &route));
        // So its own transactions, which it can sign, are a stranger's still.
        assert!(!watch.pushed(&told(&heard_from(tx + 10, COPYCAT)), buy(), at + 600, 0));
    }
    Ok(())
}

/// The chain takes the numbers of a sender's transactions once each, and in order. What is
/// pushed with one that has settled, or with one before it, is an old transaction that
/// somebody kept: no block will ever hold it. The numbers are written up with the senders,
/// so that a start does not forget them.
#[test]
fn a_number_that_its_sender_has_used_is_not_taken_up_again() -> Result<()> {
    let c = db::memory()?;
    let cfg = Config::load("config.json")?;
    let route = format!("{VENUE}:0x{SELECTOR}");
    let mut watch = Watch::with(known_of(&route, &[SENDER, OTHER]));
    let buy = || vec![alice("50", "26", &[])];
    let push = |watch: &mut Watch, tx: u64, from: &str, nonce: u64, at: i64| {
        let mut tx = heard_from(tx, from);
        tx["nonce"] = json!(format!("0x{nonce:x}"));
        watch.pushed(&told(&tx), buy(), at, 0)
    };
    // None of its numbers is known, so any will do. What was only pushed has used none up.
    assert!(push(&mut watch, 1, SENDER, 7, T));
    assert!(push(&mut watch, 2, SENDER, 6, T + 1));
    watch.logged(&hash(1), buy().pop(), T + 400, log(1, T + 400));
    for (tx, used) in [(3, 7), (4, 6), (5, 0)] {
        assert!(!push(&mut watch, tx, SENDER, used, T + 500), "{used}");
        assert!(!watch.has(&hash(tx)), "{used}");
    }
    assert!(push(&mut watch, 6, SENDER, 8, T + 500));
    // Every sender has its own count.
    assert!(push(&mut watch, 7, OTHER, 3, T + 500));
    // The logs of two blocks can come in either order. That does not set the count back.
    watch.logged(&hash(2), buy().pop(), T + 510, log(2, T + 510));
    assert!(!push(&mut watch, 8, SENDER, 7, T + 520));
    let counts = Tally {
        pushed: 4,
        settled: 2,
        stale: 4,
        ..Tally::default()
    };
    let done = watch.sweep(T + 600);
    assert_eq!(done.tally, counts);
    store(&c, &cfg, &done, T + 600)?;

    // After a start as well.
    let known = Known::load(&c)?;
    assert_eq!(known.senders[SENDER].nonce, Some(7));
    assert_eq!(known.senders[OTHER].nonce, None);
    let mut watch = Watch::with(known);
    assert!(!push(&mut watch, 1, SENDER, 7, T + 9_000));
    assert!(!push(&mut watch, 2, SENDER, 6, T + 9_000));
    assert!(push(&mut watch, 6, SENDER, 8, T + 9_000));
    // A settlement whose logs were here first has used its number itself. Its push that
    // comes late is its push, and no old one.
    watch.logged(&hash(9), buy().pop(), T + 9_100, log(1, T + 9_100));
    assert!(!push(&mut watch, 9, SENDER, 7, T + 9_200));
    let done = watch.sweep(T + 9_300);
    assert_eq!((done.tally.stale, done.tally.settled), (2, 1));
    Ok(())
}

/// A sender counts along the routes that it was seen to settle along, and a route for the
/// exchanges whose fills it was seen to bring. Each other pair is a stranger's until it is
/// borne out itself: an address that may send to one contract may be nobody's at the next.
#[test]
fn a_sender_counts_for_the_routes_and_a_route_for_the_exchanges_it_was_seen_with() -> Result<()> {
    let c = db::memory()?;
    let here = format!("{VENUE}:0x{SELECTOR}");
    let there = format!("{COPYCAT}:0x{SELECTOR}");
    let mut known = known_of(&here, &[SENDER]);
    let mut met = known.routes[&here].clone();
    met.with = [ELSEWHERE.to_owned()].into();
    known.routes.insert(there.clone(), met);
    let mut watch = Watch::with(known);
    let buy = || vec![alice("50", "26", &[])];
    let of = |exchange: &'static str, at: i64| Origin {
        exchange,
        ..log(1, at)
    };
    assert!(watch.trusts(SENDER, &here) && !watch.trusts(SENDER, &there));
    assert!(watch.settles(&there, ELSEWHERE) && !watch.settles(&there, EXCHANGE));

    // Its first transaction to the other contract is not one to act on.
    let to_there = |tx: u64| {
        let mut tx = heard_from(tx, SENDER);
        tx["to"] = json!(COPYCAT);
        tx
    };
    assert!(!watch.pushed(&told(&to_there(1)), buy(), T, 0));
    watch.logged(&hash(1), buy().pop(), T + 300, of(ELSEWHERE, T + 300));
    assert!(!watch.trusts(SENDER, &there), "nobody has confirmed it");
    assert!(!watch.pushed(&told(&to_there(2)), buy(), T + 400, 0));
    assert_eq!(confirm(&mut watch, T + 300 + SETTLE_MS), 1);
    assert!(watch.trusts(SENDER, &there) && watch.trusts(SENDER, &here));
    assert!(watch.pushed(&told(&to_there(3)), buy(), T + 2_400, 0));

    // A settlement along a route that is known, by a sender that is known there, brings
    // fills of an exchange that it never brought before. That is to be confirmed as well.
    assert!(watch.pushed(&told(&heard_from(4, SENDER)), buy(), T + 3_000, 0));
    watch.logged(&hash(4), buy().pop(), T + 3_300, of(ELSEWHERE, T + 3_300));
    assert!(!watch.settles(&here, ELSEWHERE));
    let claim = watch.claim(T + 3_300 + SETTLE_MS).unwrap();
    assert!(!watch.settles(&here, ELSEWHERE));
    watch.confirmed(&claim);
    assert!(watch.settles(&here, ELSEWHERE) && watch.settles(&here, EXCHANGE));
    // All of it is kept.
    write(&c, &mut watch, T + 3_300 + SETTLE_MS)?;
    let known = Known::load(&c)?;
    let with = |met: &Met| met.with.iter().cloned().collect::<Vec<_>>();
    let mut both = [EXCHANGE.to_lowercase(), ELSEWHERE.to_lowercase()];
    both.sort();
    assert_eq!(with(&known.routes[&here]), both);
    let mut routes = [here, there];
    routes.sort();
    assert_eq!(with(&known.senders[SENDER]), routes);
    Ok(())
}

/// What the version before this one kept names senders on a node's word, and for whatever
/// contract. They are learned anew. The routes stay, so that the calls along them are
/// looked at from the first one on. What is kept now is read by that version as well.
#[test]
fn senders_that_an_older_version_kept_are_learned_anew() -> Result<()> {
    let c = db::memory()?;
    let route = format!("{VENUE}:0x{SELECTOR}");
    let old = json!({
        "routes": {&route: {"times": 900, "last": T}},
        "senders": {SENDER: {"times": 450, "last": T}, COPYCAT: {"times": 1, "last": T}},
    });
    db::put(&c, KNOWN, &old)?;
    let known = Known::load(&c)?;
    assert_eq!((known.routes[&route].times, known.senders.len()), (900, 0));
    let mut watch = Watch::with(known);
    assert!(watch.knows(&route) && !watch.trusts(SENDER, &route));
    assert!(!watch.settles(&route, EXCHANGE));
    let buy = || vec![alice("50", "26", &[])];
    assert!(!watch.pushed(&told(&heard_from(1, SENDER)), buy(), T, 0));
    watch.logged(&hash(1), buy().pop(), T + 300, log(1, T + 300));
    assert_eq!(confirm(&mut watch, T + 300 + SETTLE_MS), 1);
    assert!(watch.trusts(SENDER, &route) && watch.settles(&route, EXCHANGE));
    assert!(!watch.trusts(COPYCAT, &route));
    write(&c, &mut watch, T + 300 + SETTLE_MS)?;
    // What the older version asks of each is there still.
    #[derive(Deserialize)]
    struct Before {
        times: u64,
        last: i64,
    }
    let kept = db::get::<BTreeMap<String, BTreeMap<String, Before>>>(&c, KNOWN)?.unwrap();
    let (route, sender) = (&kept["routes"][&route], &kept["senders"][SENDER]);
    assert_eq!((route.times, route.last), (901, T + 300));
    assert_eq!((sender.times, sender.last), (1, T + 300));
    // Nothing kept yet, and nothing in it.
    let c = db::memory()?;
    assert_eq!(Known::load(&c)?, Known::default());
    db::put(&c, KNOWN, &json!({}))?;
    assert_eq!(Known::load(&c)?, Known::default());
    Ok(())
}

/// The nodes of the watch tell of a settlement, and another node is asked for its receipt.
/// It holds only if that says the same of all of it: whose, to whom, that it went through,
/// at one of the venue's exchanges, and every fill to the last unit. A node that makes up a
/// transaction of its own can make up the logs to it, and not what other nodes have.
#[test]
fn a_settlement_holds_only_if_another_nodes_receipt_says_all_of_it() {
    let route = format!("{VENUE}:0x{SELECTOR}");
    let input = alice_buys();
    // What is put up for the call `input` of SENDER, whose first log is of `exchange`.
    let claim = |input: &str, exchange: &'static str| {
        let mut watch = Watch::with(known_route(&route));
        let tx = pushed(1, SENDER, input);
        assert!(!watch.pushed(&told(&tx), vec![], T, 0));
        let from = Origin {
            exchange,
            ..log(1, T + 300)
        };
        watch.logged(&hash(1), None, T + 300, from);
        assert!(watch.claim(T + 300 + SETTLE_MS - 1).is_none());
        watch.claim(T + 300 + SETTLE_MS).expect("nothing is put up")
    };
    let whole = receipt(&hash(1), SENDER, EXCHANGE, &input);
    let its = claim(&input, EXCHANGE);
    assert!(its.holds(&whole));
    let but = |change: &dyn Fn(&mut Value)| {
        let mut receipt = whole.clone();
        change(&mut receipt);
        its.holds(&receipt)
    };
    let logs = |r: &mut Value| r["logs"].as_array_mut().unwrap().clone();
    // In whatever order its logs are, and whatever else it logged, in whatever case.
    assert!(but(&|r| r["logs"].as_array_mut().unwrap().reverse()));
    assert!(but(&|r| drop(r["logs"].as_array_mut().unwrap().remove(0))));
    assert!(but(&|r| r["from"] = json!(SENDER.to_uppercase())));
    // Another transaction, another sender or another contract, and one that was undone.
    assert!(!but(&|r| r["transactionHash"] = json!(hash(2))));
    assert!(!but(&|r| r["from"] = json!(COPYCAT)));
    assert!(!but(&|r| r["to"] = json!(OTHER)));
    assert!(!but(&|r| r["to"] = Value::Null));
    for status in [json!("0x0"), json!(1), Value::Null] {
        assert!(!but(&|r| r["status"] = status.clone()), "{status}");
    }
    // No receipt, one without logs, with a fill too few and with one too many.
    assert!(!its.holds(&Value::Null));
    assert!(!but(&|r| r["logs"] = Value::Null));
    assert!(!but(&|r| r["logs"] = json!([])));
    for n in 1..=3 {
        assert!(!but(&|r| drop(r["logs"].as_array_mut().unwrap().remove(n))));
        assert!(!but(&|r| {
            let again = logs(r)[n].clone();
            r["logs"].as_array_mut().unwrap().push(again);
        }));
        // Its exchange is another than the watch was told, and so for one of its fills.
        assert!(!but(&|r| r["logs"][n]["address"] = json!(ELSEWHERE)));
        // Somebody else's, and each amount a unit more.
        assert!(!but(
            &|r| r["logs"][n]["topics"][2] = json!(topic_address(COPYCAT))
        ));
        for word in [2, 3] {
            assert!(!but(&|r| {
                let data = r["logs"][n]["data"].as_str().unwrap();
                let at = 2 + word * 64;
                let more = u128::from_str_radix(&data[at..at + 64], 16).unwrap() + 1;
                let data = format!("{}{more:064x}{}", &data[..at], &data[at + 64..]);
                r["logs"][n]["data"] = json!(data);
            }));
        }
        // The other way round, with the same shares and the same cash, and nothing but the
        // token another.
        let words = |r: &Value| -> Vec<String> {
            let data = r["logs"][n]["data"].as_str().unwrap();
            let word = |at: usize| data[2 + at * 64..][..64].to_owned();
            (0..5).map(word).collect()
        };
        let with = |r: &mut Value, words: &[String]| {
            r["logs"][n]["data"] = json!(format!("0x{}", words.concat()));
        };
        assert!(but(&|r| with(r, &words(r))));
        assert!(!but(&|r| {
            let mut w = words(r);
            w.swap(0, 1);
            w.swap(2, 3);
            with(r, &w);
        }));
        assert!(!but(&|r| {
            let mut w = words(r);
            let token = w[..2].iter_mut().find(|w| w.contains(|c| c != '0'));
            *token.unwrap() = format!("{:064x}", 9);
            with(r, &w);
        }));
    }
    assert!(!its.holds(&receipt(&hash(1), SENDER, ELSEWHERE, &input)));
    // The call that was pushed said something else than what settled: ALICE gets 49 shares.
    let other = claim(&with_word(&input, 3, &format!("{:x}", a("49").0)), EXCHANGE);
    assert!(!other.holds(&whole));
    // A contract that is none of the venue's exchanges bears out nothing, whoever logs it.
    let foreign = claim(&input, COPYCAT);
    assert!(!foreign.holds(&receipt(&hash(1), SENDER, COPYCAT, &input)));
    assert!(claim(&input, ELSEWHERE).holds(&receipt(&hash(1), SENDER, ELSEWHERE, &input)));
}

/// Anyone can send the nodes any number of transactions that look like the venue's. They
/// have a small room of their own, in which the newest push out the oldest. So they take
/// no room from the venue's, leave nothing to write up, and never come to count.
#[test]
fn a_flood_of_strangers_takes_no_room_from_the_venue() {
    let route = format!("{VENUE}:0x{SELECTOR}");
    let mut watch = Watch::with(known_of(&route, &[SENDER]));
    watch.hears(0, T - 1_000);
    let buy = || vec![alice("50", "26", &[])];
    let input = alice_buys();
    let flood = |watch: &mut Watch, first: u64, at: i64| {
        for n in first..first + 3_000 {
            let from = format!("0x{:040x}", 0xbad_0000 + n);
            let tx = pushed(n, &from, &input);
            assert!(!watch.pushed(&told(&tx), buy(), at, 0));
        }
    };
    assert!(watch.pushed(&told(&heard_from(1, SENDER)), buy(), T, 0));
    flood(&mut watch, 10_000, T + 1);
    assert_eq!(watch.waiting(), 1 + STRANGERS);
    // The newest of them are the ones that wait.
    assert!(!watch.has(&hash(10_000)) && watch.has(&hash(12_999)));
    // The venue's next one is taken up, and the first of a new address of the venue's is
    // put where the strangers are. It has its log before so many others have come.
    assert!(watch.pushed(&told(&heard_from(2, SENDER)), buy(), T + 40, 0));
    assert!(!watch.pushed(&told(&heard_from(3, OTHER)), buy(), T + 41, 0));
    assert_eq!(watch.waiting(), 2 + STRANGERS);
    watch.logged(&hash(3), buy().pop(), T + 400, log(1, T + 400));
    // With that it is none of them any more.
    flood(&mut watch, 20_000, T + 401);
    assert_eq!(watch.waiting(), 3 + STRANGERS);
    assert_eq!(confirm(&mut watch, T + 400 + SETTLE_MS), 1);
    assert!(watch.trusts(OTHER, &route));
    watch.logged(&hash(1), buy().pop(), T + 402, log(2, T + 402));
    watch.logged(&hash(2), buy().pop(), T + 403, log(3, T + 403));
    let done = watch.sweep(T + 403 + SETTLE_MS);
    let mut kept = done.drafts.iter().map(|d| &d.tx).collect::<Vec<_>>();
    kept.sort();
    assert_eq!(kept, [&hash(1), &hash(2), &hash(3)]);
    let gone = 6_000 - STRANGERS as u64;
    let counts = Tally {
        pushed: 3,
        settled: 3,
        strange: gone,
        ..Tally::default()
    };
    assert_eq!(done.tally, counts);
    // No log ever comes for the rest. Nobody claimed that these were the venue's, so they
    // are not among its settlements that failed, and nothing is written up of them.
    heard_until(&mut watch, T + 401 + LOST_MS);
    let done = watch.sweep(T + 401 + LOST_MS);
    assert!(done.drafts.is_empty() && watch.waiting() == 0);
    let counts = Tally {
        strange: STRANGERS as u64,
        ..Tally::default()
    };
    assert_eq!(done.tally, counts);
}

/// The ledger has one writer, and orders and sales wait for it as well. So what a minute of
/// pushes leaves is written up in parts, with room for them in between.
#[test]
fn what_is_found_finished_is_written_up_in_parts() -> Result<()> {
    let c = db::memory()?;
    let cfg = Config::load("config.json")?;
    let route = format!("{VENUE}:0x{SELECTOR}");
    let mut watch = Watch::with(known_of(&route, &[SENDER]));
    let many = 2 * AT_ONCE as u64 + 7;
    for n in 1..=many {
        let tx = heard_from(n, SENDER);
        assert!(watch.pushed(&told(&tx), vec![alice("50", "26", &[])], T, 0));
    }
    let mut done = watch.sweep(T + LOST_MS);
    done.known = Some(Known::default());
    done.buys.note(None);
    assert_eq!(done.drafts.len() as u64, many);
    let parts = done.clone().parts();
    let sizes = parts.iter().map(|part| part.drafts.len());
    assert_eq!(sizes.collect::<Vec<_>>(), [AT_ONCE, AT_ONCE, 7]);
    // Every record once, in order, and the counts once.
    let order = |parts: &[Done]| {
        let drafts = parts.iter().flat_map(|part| &part.drafts);
        drafts.map(|d| d.tx.clone()).collect::<Vec<_>>()
    };
    assert_eq!(order(&parts), order(std::slice::from_ref(&done)));
    for part in &parts[..2] {
        assert!(part.known.is_none() && part.buys.is_empty());
        assert_eq!(part.tally, Tally::default());
    }
    assert_eq!((parts[2].tally, &parts[2].buys), (done.tally, &done.buys));
    assert_eq!(parts[2].known, done.known);
    for part in &parts {
        store(&c, &cfg, part, T + LOST_MS)?;
    }
    assert_eq!(kept(&c)?.len() as u64, many);
    assert_eq!(super::buys(&c, beijing_day(T))?.made, 1);
    // What fits in one goes in one, and so does nothing.
    done.drafts.truncate(AT_ONCE);
    assert_eq!(done.parts().len(), 1);
    assert_eq!(Done::default().parts().len(), 1);
    Ok(())
}

/// Every order says when it runs out, and the exchange takes none after that. A settlement
/// is over with the first of its orders.
#[test]
fn a_settlement_ends_with_the_first_of_its_orders() {
    let input = alice_buys();
    let ends = |input: &str| super::ends(&legs(input).unwrap());
    // None of them has an end.
    assert_eq!(ends(&input), i64::MAX);
    // The taker's order starts at word 5, and the two that it takes behind it, after the
    // number of them and where each starts.
    let each = order_words(&buys(ALICE, 7, "1", "2")).len();
    let starts = [5, 5 + each + 3, 5 + 2 * each + 3];
    let at = |n: usize, input: &str, seconds: u64| {
        with_word(input, starts[n] + 7, &format!("{seconds:x}"))
    };
    for n in 0..3 {
        assert_eq!(ends(&at(n, &input, 1_797_431_590)), 1_797_431_590_000);
    }
    let all = at(0, &at(1, &at(2, &input, 50), 40), 60);
    assert_eq!(ends(&all), 40_000);
    // One that never runs out has no say, and a time beyond all counting is as good as none.
    assert_eq!(ends(&at(1, &all, 0)), 50_000);
    let never = with_word(&input, starts[1] + 7, &"f".repeat(64));
    assert_eq!(ends(&never), i64::MAX);
    assert_eq!(ends(&at(2, &never, 70)), 70_000);
}

/// Which node pushes first says which are worth having. Only what this run has seen counts:
/// in an earlier one the numbers can have stood for other nodes.
#[test]
fn the_page_says_which_node_pushed_first() -> Result<()> {
    let c = db::memory()?;
    let route = format!("{VENUE}:0x{SELECTOR}");
    let mut watch = Watch::with(known_of(&route, &[SENDER]));
    let firsts = [(1, 0), (2, 1), (3, 1), (4, 1), (5, 0)];
    for (tx, node) in firsts {
        // The first of them is from before the run began.
        let at = T + 1_000 * tx as i64;
        let tx = heard_from(tx, SENDER);
        let buy = || vec![alice("50", "26", &[])];
        assert!(watch.pushed(&told(&tx), buy(), at, node));
        // The other node is later by a little.
        assert!(!watch.pushed(&told(&tx), buy(), at + 3, 1 - node));
        watch.logged(&told(&tx).tx, buy().pop(), at + 400, log(1, at + 400));
    }
    let t = T + 5_400 + SETTLE_MS;
    write(&c, &mut watch, t)?;
    let line = |host: &str| Line {
        host: host.into(),
        state: "在推送".into(),
        pushes: 1,
    };
    let mut state = State {
        since: T + 2_000,
        at: t,
        lines: vec![line("one.example"), line("two.example")],
    };
    db::put(&c, STATE, &state)?;
    let said = "跟单对象的成交，先推到的节点：one.example 1 笔（25%），two.example 3 笔（75%）\n";
    let text = page(&c, true, &BTreeSet::new(), "", t)?;
    assert!(text.contains(said), "{text}");
    // With one node there is nothing to compare, and without a push nothing to count.
    state.lines.truncate(1);
    db::put(&c, STATE, &state)?;
    assert!(!page(&c, true, &BTreeSet::new(), "", t)?.contains("先推到的节点"));
    (state.since, state.lines) = (t, vec![line("one.example"), line("two.example")]);
    db::put(&c, STATE, &state)?;
    assert!(!page(&c, true, &BTreeSet::new(), "", t)?.contains("先推到的节点"));
    Ok(())
}

/// The transactions that orders were made for are kept by the time of the first order,
/// and the newest of those times is what a start asks for.
#[test]
fn what_an_order_was_made_for_is_kept_by_when_it_was_first_made() -> Result<()> {
    let c = db::memory()?;
    assert_eq!(last_ordered(&c)?, 0);
    ordered(&c, &hash(1), T)?;
    ordered(&c, &hash(2), T + 500)?;
    // Another account's buy in the same transaction: the first order's time stays.
    ordered(&c, &hash(2), T + 900)?;
    assert_eq!(last_ordered(&c)?, T + 500);
    let kept = db::get::<BTreeMap<String, i64>>(&c, WAITING)?.unwrap();
    assert_eq!(kept, [(hash(1), T), (hash(2), T + 500)].into());
    Ok(())
}

/// A byte string the way RLP writes it, form by form, and not by the code that is tested.
#[cfg(feature = "exchange")]
fn text(bytes: &[u8]) -> Vec<u8> {
    let mut out = match bytes.len() {
        1 if bytes[0] < 0x80 => vec![],
        n @ 0..=55 => vec![0x80 + n as u8],
        n @ 56..=255 => vec![0xb8, n as u8],
        n => vec![0xb9, (n >> 8) as u8, n as u8],
    };
    out.extend(bytes);
    out
}
/// A list of what is written already.
#[cfg(feature = "exchange")]
fn list(items: &[Vec<u8>]) -> Vec<u8> {
    let body = items.concat();
    let mut out = match body.len() {
        n @ 0..=55 => vec![0xc0 + n as u8],
        n @ 56..=255 => vec![0xf8, n as u8],
        n => vec![0xf9, (n >> 8) as u8, n as u8],
    };
    out.extend(body);
    out
}
/// A number in as few bytes as it takes, and zero in none.
#[cfg(feature = "exchange")]
fn least(bytes: &[u8]) -> Vec<u8> {
    bytes[bytes.iter().take_while(|b| **b == 0).count()..].to_vec()
}
/// The account that signs with `key`.
#[cfg(feature = "exchange")]
pub(crate) fn account_of(key: &k256::ecdsa::SigningKey) -> String {
    let point = key.verifying_key().to_sec1_point(false);
    let hashed = Keccak256::digest(&point.as_bytes()[1..]);
    format!("0x{}", hex::encode(&hashed[12..]))
}
/// A transaction of the kind the venue sends, signed with `key` for the chain `chain`, as
/// a node pushes it. `from` is what the node says of it.
#[cfg(feature = "exchange")]
pub(crate) fn signed(
    key: &k256::ecdsa::SigningKey,
    chain: u64,
    nonce: u64,
    input: &str,
    from: &str,
) -> Value {
    let number = |n: u64| least(&n.to_be_bytes());
    let quantity = |bytes: &[u8]| match hex::encode(bytes).trim_start_matches('0') {
        "" => "0x0".to_owned(),
        digits => format!("0x{digits}"),
    };
    let (tip, most, gas) = (1_000_000u64, 50_000_000u64, 800_000u64);
    let mut items = vec![
        text(&number(chain)),
        text(&number(nonce)),
        text(&number(tip)),
        text(&number(most)),
        text(&number(gas)),
        text(&hex::decode(&VENUE[2..]).unwrap()),
        text(&[]),
        text(&hex::decode(&input[2..]).unwrap()),
        list(&[]),
    ];
    let signed_for: [u8; 32] = Keccak256::digest([&[2u8][..], &list(&items)].concat()).into();
    let (signature, parity) = key.sign_prehash_recoverable(&signed_for);
    let both = signature.to_bytes();
    let (r, s) = (least(&both[..32]), least(&both[32..]));
    let parity = number(u64::from(parity.to_byte()));
    items.extend([text(&parity), text(&r), text(&s)]);
    let named = Keccak256::digest([&[2u8][..], &list(&items)].concat());
    json!({
        "type": "0x2", "chainId": quantity(&number(chain)), "nonce": quantity(&number(nonce)),
        "maxPriorityFeePerGas": quantity(&number(tip)), "maxFeePerGas": quantity(&number(most)),
        "gas": quantity(&number(gas)), "to": VENUE, "value": "0x0", "input": input,
        "accessList": [], "yParity": quantity(&parity), "r": quantity(&r), "s": quantity(&s),
        "hash": format!("0x{}", hex::encode(named)), "from": from,
    })
}

/// The hash that a transaction with the fields of `tx` goes by, whoever signed it.
#[cfg(feature = "exchange")]
fn named(tx: &Value) -> String {
    let bytes = |key: &str| {
        let digits = tx[key].as_str().unwrap()[2..].trim_start_matches('0');
        hex::decode(format!("{}{digits}", ["", "0"][digits.len() % 2])).unwrap()
    };
    let whole = |key: &str| hex::decode(&tx[key].as_str().unwrap()[2..]).unwrap();
    let mut items: Vec<Vec<u8>> = [
        "chainId",
        "nonce",
        "maxPriorityFeePerGas",
        "maxFeePerGas",
        "gas",
    ]
    .iter()
    .map(|key| text(&bytes(key)))
    .collect();
    items.extend([
        text(&whole("to")),
        text(&bytes("value")),
        text(&whole("input")),
        list(&[]),
    ]);
    items.extend(["yParity", "r", "s"].iter().map(|key| text(&bytes(key))));
    format!(
        "0x{}",
        hex::encode(Keccak256::digest([&[2u8][..], &list(&items)].concat()))
    )
}

#[cfg(feature = "exchange")]
#[test]
fn lengths_are_written_the_way_the_chain_writes_them() {
    // The examples of the Ethereum wiki's page on RLP.
    assert_eq!(rlp_text(b"dog"), [0x83, b'd', b'o', b'g']);
    assert_eq!(rlp_text(b""), [0x80]);
    assert_eq!(rlp_text(&[0x0f]), [0x0f]);
    assert_eq!(rlp_text(&[0x04, 0x00]), [0x82, 0x04, 0x00]);
    let lorem = b"Lorem ipsum dolor sit amet, consectetur adipisicing elit";
    assert_eq!(lorem.len(), 56);
    assert_eq!(rlp_text(lorem), [&[0xb8, 0x38][..], lorem].concat());
    // A single byte stands for itself only below 0x80.
    assert_eq!(rlp_text(&[0x7f]), [0x7f]);
    assert_eq!(rlp_text(&[0x80]), [0x81, 0x80]);
    assert_eq!(rlp_text(&[0x00]), [0x00]);
    // Up to 55 bytes the length is in the first byte, and from 56 on in bytes of its own.
    for n in [
        2usize, 20, 32, 55, 56, 255, 256, 1_024, 1_988, 65_535, 65_536,
    ] {
        let bytes = vec![0xabu8; n];
        let head = match n {
            0..=55 => vec![0x80 + n as u8],
            56..=255 => vec![0xb8, n as u8],
            256..=65_535 => vec![0xb9, (n >> 8) as u8, n as u8],
            _ => vec![0xba, (n >> 16) as u8, (n >> 8) as u8, n as u8],
        };
        assert_eq!(rlp_text(&bytes), [&head[..], &bytes].concat(), "{n} bytes");
        // The encoder of these tests writes the same, as far as it goes.
        if n <= 65_535 {
            assert_eq!(text(&bytes), rlp_text(&bytes), "{n} bytes");
        }
    }
    // The same for what a list holds.
    assert_eq!(rlp_length(0, 0xc0), [0xc0]);
    assert_eq!(rlp_length(8, 0xc0), [0xc8]);
    assert_eq!(rlp_length(55, 0xc0), [0xf7]);
    assert_eq!(rlp_length(56, 0xc0), [0xf8, 0x38]);
    assert_eq!(rlp_length(1_024, 0xc0), [0xf9, 0x04, 0x00]);
    assert_eq!(
        rlp_length(2_100, 0xc0),
        list(&[vec![0u8; 2_100]])[..3].to_vec()
    );
}

#[cfg(feature = "exchange")]
#[test]
fn who_sent_a_transaction_is_worked_out_from_its_signature_and_not_taken_on_word() {
    use k256::ecdsa::SigningKey;
    // The account of the key that is the number one is known to everybody.
    let mut one = [0u8; 32];
    one[31] = 1;
    let one = SigningKey::from_slice(&one).unwrap();
    assert_eq!(
        account_of(&one),
        "0x7e5f4552091a69125d5dfcb7b8c2659029395bdf"
    );
    let key = SigningKey::from_slice(&[7u8; 32]).unwrap();
    let (sender, input) = (account_of(&key), alice_buys());
    assert_ne!(sender, account_of(&one));
    // The settlement call takes the longer form of a length: more than 255 bytes.
    assert_eq!(input.len(), 2 + 2 * (4 + 62 * 32));

    // Whoever the node says it is from: the signature says who sent it.
    for (signs, from) in [(&key, COPYCAT), (&key, sender.as_str()), (&one, SENDER)] {
        for nonce in [0, 1, 127, 128, 255, 256, 70_000] {
            let tx = signed(signs, 56, nonce, &input, from);
            assert_eq!(signer(&tx), Some(account_of(signs)), "nonce {nonce}");
        }
    }
    let tx = signed(&key, 56, 9, &input, COPYCAT);
    assert_eq!(signer(&tx), Some(sender.clone()));
    // The hash it goes by is spelled either way.
    let mut shouted = tx.clone();
    shouted["hash"] = json!(format!(
        "0x{}",
        tx["hash"].as_str().unwrap()[2..].to_uppercase()
    ));
    assert_eq!(signer(&shouted), Some(sender.clone()));

    // A signature whose halves begin with a zero byte is written shorter by the node.
    let (mut short_r, mut short_s) = (false, false);
    for nonce in 0..20_000 {
        let tx = signed(&key, 56, nonce, &input, COPYCAT);
        let (r, s) = (
            tx["r"].as_str().unwrap().len(),
            tx["s"].as_str().unwrap().len(),
        );
        if r < 65 || s < 65 {
            assert_eq!(signer(&tx), Some(sender.clone()), "nonce {nonce}");
            short_r |= r < 65;
            short_s |= s < 65;
        }
        if short_r && short_s {
            break;
        }
    }
    assert!(short_r && short_s, "no such signature among 20,000");

    // Another call under the hash of this one: the hash is not that of what was signed.
    let other = with_word(&input, 10, &format!("{:064x}", a("90").0));
    let mut swapped = tx.clone();
    swapped["input"] = json!(other);
    assert_eq!(signer(&swapped), None);
    // With the hash worked out anew it is a transaction that somebody signed, and that
    // is not the sender: the signature was made for the other call.
    let anew = signed(&key, 56, 9, &other, COPYCAT);
    swapped["hash"] = anew["hash"].clone();
    assert_eq!(signer(&swapped), None, "the hash covers the signature too");
    let mut forged = anew.clone();
    for part in ["yParity", "r", "s"] {
        forged[part] = tx[part].clone();
    }
    assert_eq!(signer(&forged), None);
    assert_eq!(signer(&anew), Some(sender.clone()));
    // The sender's signature of one call, put on another and named rightly: it is a
    // transaction that some key signed, and that key is not the sender's.
    assert_eq!(named(&tx), tx["hash"].as_str().unwrap());
    forged["hash"] = json!(named(&forged));
    let whose = signer(&forged);
    assert_ne!(whose, Some(sender.clone()));
    assert_ne!(whose, None, "a signature always has a signer");

    // Any field that is changed, left out or not of the kind that is read.
    let changed = |key: &str, to: Value| {
        let mut tx = tx.clone();
        tx[key] = to;
        signer(&tx)
    };
    assert_eq!(changed("nonce", json!("0xa")), None);
    assert_eq!(changed("gas", json!("0xc3501")), None);
    assert_eq!(changed("maxFeePerGas", json!("0x2faf081")), None);
    assert_eq!(changed("maxPriorityFeePerGas", json!("0xf4241")), None);
    assert_eq!(changed("value", json!("0x1")), None);
    assert_eq!(changed("to", json!(SENDER)), None);
    assert_eq!(changed("to", json!(&VENUE[..40])), None);
    assert_eq!(changed("chainId", json!("0x1")), None);
    assert_eq!(changed("yParity", json!("0x2")), None);
    assert_eq!(changed("r", json!("0x1")), None);
    assert_eq!(changed("s", json!("0x1")), None);
    assert_eq!(changed("input", json!("0x")), None);
    assert_eq!(changed("input", json!(input[2..])), None);
    for key in [
        "type",
        "chainId",
        "nonce",
        "maxPriorityFeePerGas",
        "maxFeePerGas",
        "gas",
        "to",
        "value",
        "input",
        "accessList",
        "yParity",
        "r",
        "s",
        "hash",
    ] {
        assert_eq!(changed(key, Value::Null), None, "{key} left out");
    }
    // The other half of the signature's two answers is another account, and the hash
    // says it was not this transaction.
    let flipped = match tx["yParity"].as_str().unwrap() {
        "0x0" => "0x1",
        _ => "0x0",
    };
    assert_eq!(changed("yParity", json!(flipped)), None);

    // Some nodes give the parity as `v` alone, or pad the numbers.
    let mut by_v = tx.clone();
    by_v["v"] = by_v["yParity"].take();
    assert_eq!(signer(&by_v), Some(sender.clone()));
    by_v["v"] = json!(flipped);
    assert_eq!(signer(&by_v), None);
    by_v["v"] = json!("0x1b");
    assert_eq!(signer(&by_v), None, "the older kind's way to say it");
    let mut padded = tx.clone();
    for key in ["type", "chainId", "nonce", "gas", "value"] {
        let digits = tx[key].as_str().unwrap()[2..].to_owned();
        padded[key] = json!(format!("0x{digits:0>8}"));
    }
    assert_eq!(signer(&padded), Some(sender.clone()));

    // Only what is read is believed. Each of these is signed and named rightly for what
    // it says, but for a kind of transaction, a list of what it accesses or a chain that
    // is not looked at: were the check left out, it would be read as the venue's kind.
    assert_eq!(changed("type", json!("0x0")), None);
    assert_eq!(changed("type", json!("0x4")), None);
    let listed = json!([{"address": VENUE, "storageKeys": []}]);
    assert_eq!(changed("accessList", listed), None);
    let elsewhere = signed(&key, 1, 9, &input, COPYCAT);
    assert_eq!(signer(&elsewhere), None);
    assert_eq!(signer(&json!({})), None);
    assert_eq!(signer(&json!("0x2")), None);
}

/// Whoever has seen a signature can work out its twin. To the arithmetic it is as good, and
/// the transaction goes by another hash with it: one that nobody has heard of, for a
/// settlement that has been on the chain for days. No block takes such a one (EIP-2), and
/// nor does the bot.
#[cfg(feature = "exchange")]
#[test]
fn the_twin_of_a_signature_is_none() {
    use k256::ecdsa::{RecoveryId, Signature, SigningKey, VerifyingKey};
    let key = SigningKey::from_slice(&[7u8; 32]).unwrap();
    let (sender, input) = (account_of(&key), alice_buys());
    // The order of the curve: the two second halves of a signature add up to it.
    let order = "fffffffffffffffffffffffffffffffebaaedce6af48a03bbfd25e8cd0364141";
    let order = U256::from_str_radix(order, 16).unwrap();
    for nonce in 0..8 {
        let tx = signed(&key, 56, nonce, &input, &sender);
        assert_eq!(signer(&tx), Some(sender.clone()), "nonce {nonce}");
        let s = U256::from_str_radix(&tx["s"].as_str().unwrap()[2..], 16).unwrap();
        let mut twin = tx.clone();
        twin["s"] = json!(format!("{:#x}", order - s));
        let other = match tx["yParity"].as_str().unwrap() {
            "0x0" => "0x1",
            _ => "0x0",
        };
        (twin["yParity"], twin["v"]) = (json!(other), json!(other));
        twin["hash"] = json!(named(&twin));
        assert_ne!(twin["hash"], tx["hash"]);
        assert_eq!(signer(&twin), None, "nonce {nonce}");
        // It is its twin: the same account comes out of it, as far as the curve goes.
        let bytes = |tx: &Value| {
            let half = |key: &str| format!("{:0>64}", &tx[key].as_str().unwrap()[2..]);
            hex::decode(half("r") + &half("s")).unwrap()
        };
        let any = [9u8; 32];
        let by = |tx: &Value| {
            let signature = Signature::from_slice(&bytes(tx)).unwrap();
            let odd = u8::from(tx["yParity"] == "0x1");
            let id = RecoveryId::from_byte(odd).unwrap();
            VerifyingKey::recover_from_prehash(&any, &signature, id).unwrap()
        };
        assert_eq!(by(&twin), by(&tx), "nonce {nonce}");
    }
}
