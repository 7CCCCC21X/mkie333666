//! Transactions that a node has been sent and that no block holds yet.
//!
//! The venue settles matched orders with transactions of its own. A node that pushes the
//! transactions it has heard of shows such a settlement some tenths of a second before
//! its logs. This module looks, and keeps a record of what it saw: which fills of the
//! tracked accounts could be seen ahead, by how long, and what the book offered at either
//! moment. What is bought with, if that is turned on, `net::ahead` and the engine decide.
//!
//! Anyone can send a node a transaction, and a node can say of one what it likes. Nothing
//! read from one counts before logs under the same transaction hash bear it out. What is
//! learned that way is kept: the contract and function the venue settles through, and the
//! addresses it sends from. The logs come from the same nodes as the transactions. So two
//! things more are asked before an address is learned. Its signature has to be on the
//! transaction: see [`Heard::prove`]. And the bot's own nodes have to confirm the
//! settlement, with every fill that its call spoke of: see [`Claim`].
use crate::{
    config::Config,
    db,
    orders::Intent,
    protocol::{Book, Direction, FILL_ID, FILLED, Log, Side},
    risk::{self, Risk, WalletRule},
    units::{Amount, ONE, ZERO, beijing_day, clock, hex, price},
};
use anyhow::Result;
use ethnum::U256;
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha3::{Digest, Keccak256};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::sync::LazyLock;

/// The rows of `raw` that hold what was seen.
pub const SOURCE: &str = "ahead";
/// For how many days `db::prune` keeps what is written up here.
pub const KEPT_DAYS: i64 = crate::db::PRUNE_RETENTION_MS / 86_400_000;
const KNOWN: &str = "ahead:known";
const TALLY: &str = "ahead:tally";
/// The days' counts of what was done about the pushed buys: see [`Buys`].
const BUYS: &str = "ahead:buys";
/// The transactions that an order was made for and that the ledger holds no fill of yet,
/// with when the order was made.
const WAITING: &str = "ahead:waiting";
/// How long the ledger's record of the chain may take to show whether such a transaction
/// settled, before that is told as not found out.
pub const UNSURE_MS: i64 = 600_000;
/// What the alert for an order whose transaction no block held goes by.
pub const UNSETTLED: &str = "提前下单未兑现";
/// With this many such orders in a day no more are made: `Risk::ahead_buys` is turned off.
pub const UNSETTLED_MOST: u64 = 2;
/// What the nodes are doing, for the page.
pub const STATE: &str = "ahead:state";
/// The hosts of the nodes that the program has for the watch, which it notes as it starts.
pub const NODES: &str = "ahead:nodes";
/// When and why the bot turned the early orders off itself, until a person turns them on.
const STOPPED: &str = "ahead:stopped";
/// How long a transaction that was pushed may stay out of the blocks before it is
/// written off.
pub const LOST_MS: i64 = 60_000;
/// From the first log of a transaction, until the others of its block have come and the
/// bot's own feed has stored the fill.
pub const SETTLE_MS: i64 = 2_000;
/// A fill whose log came first gets this long for its transaction to be pushed after all.
pub const LATE_MS: i64 = 15_000;
/// Orders in one settlement. Those seen had some twenty at the most.
const MAX_ORDERS: usize = 256;
/// Price levels kept of a book.
const LEVELS: usize = 40;
/// Transactions that may wait to be written up. More than pushes and logs of a minute
/// ever came to.
const OPEN: usize = 8_192;
/// How many of them may be of senders that nothing has borne out. Anyone can send the nodes
/// any number of such transactions. The venue's have their logs within a second, and there
/// are some fifteen of those in a second. So whoever sends too many pushes out none of them.
const STRANGERS: usize = 128;
/// Settlements that may wait for the bot's own nodes to confirm them. A sender that finds
/// no room comes again with its next one.
const CLAIMS: usize = 64;
/// What is written up in one go. The ledger has one writer, and orders wait for it too.
const AT_ONCE: usize = 64;
/// An order that runs out within this has as good as run out: no block has taken it yet.
pub const SOON_MS: i64 = 1_000;
/// Addresses and routes that are remembered, and for how long without a settlement.
const SENDERS: usize = 4_096;
const ROUTES: usize = 16;
const KNOWN_MS: i64 = 7 * 86_400_000;
/// Between two times that senders which were only seen again are written up.
const AGAIN_MS: i64 = 60_000;
/// Days of `Tally` that are kept.
const DAYS: i64 = 8;
/// A log that comes this long after its block's own time tells nothing of when the fill
/// could be seen: the node that sent it ran behind the chain. The block times of logs
/// are whole seconds.
const FRESH_MS: i64 = 3_000;
/// The book at the watch's own log stands for the book at the bot's, if that log came no
/// later than this after the bot had the fill.
const NEAR_MS: i64 = 300;
/// A node's logs cover the time up to this long before the newest block it has sent.
const MARGIN_MS: i64 = 5_000;
/// How long a transaction that is done with is remembered, so that the same one from a
/// slower node is not taken for another.
const RECENT_MS: i64 = 120_000;

/// One order's part of a settlement, as the call says it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Leg {
    pub who: String,
    /// The outcome token, in decimal as the markets name it.
    pub token: String,
    pub side: Side,
    /// Whether this is the order that took the others.
    pub taker: bool,
    pub qty: Amount,
    pub cash: Amount,
    /// When the order runs out, in seconds. Zero: never.
    pub expires: u64,
    /// The order's twelve words under the name of their kind. An exchange gives the
    /// order its name from this: see [`order_name`].
    pub order: [u8; 32],
}
/// When the first of a settlement's orders runs out, in milliseconds. The exchange takes
/// none of them from then on.
pub fn ends(legs: &[Leg]) -> i64 {
    let ends = legs.iter().map(|leg| leg.expires).filter(|at| *at > 0);
    let first = ends.min().and_then(|at| i64::try_from(at).ok());
    first.map_or(i64::MAX, |at| at.saturating_mul(1000))
}

/// What an exchange of the older kind calls an order, and itself, where it signs for one.
/// `net::exchange::signing` signs our own orders under the same names.
const ORDER: &str = "Order(uint256 salt,address maker,address signer,address taker,uint256 tokenId,uint256 makerAmount,uint256 takerAmount,uint256 expiration,uint256 nonce,uint256 feeRateBps,uint8 side,uint8 signatureType)";
const DOMAIN: &str =
    "EIP712Domain(string name,string version,uint256 chainId,address verifyingContract)";
static ORDER_KIND: LazyLock<[u8; 32]> = LazyLock::new(|| Keccak256::digest(ORDER).into());
/// All of an exchange's own name but its address.
static DOMAIN_HEAD: LazyLock<[u8; 128]> = LazyLock::new(|| {
    let mut head = [0u8; 128];
    head[..32].copy_from_slice(&Keccak256::digest(DOMAIN));
    head[32..64].copy_from_slice(&Keccak256::digest("predict.fun CTF Exchange"));
    head[64..96].copy_from_slice(&Keccak256::digest("1"));
    head[127] = 56;
    head
});

/// The bytes that `text` spells in hex, without a prefix.
fn unhex(text: &str) -> Option<Vec<u8>> {
    let digit = |b: u8| (b as char).to_digit(16).map(|d| d as u8);
    let pairs = text.as_bytes().chunks_exact(2);
    (text.len().is_multiple_of(2)).then_some(())?;
    pairs
        .map(|p| Some(digit(p[0])? << 4 | digit(p[1])?))
        .collect()
}
/// The name that the exchange at `exchange` gives the order with the words `order`: the
/// hash that is signed for it, under which its fills are logged.
pub fn order_name(order: &[u8; 32], exchange: &str) -> Option<String> {
    let at = unhex(exchange.strip_prefix("0x")?).filter(|a| a.len() == 20)?;
    let mut domain = Keccak256::new();
    domain.update(*DOMAIN_HEAD);
    domain.update([0u8; 12]);
    domain.update(at);
    let mut named = Keccak256::new();
    named.update([0x19, 0x01]);
    named.update(domain.finalize());
    named.update(order);
    Some(format!("0x{:x}", named.finalize()))
}

/// How a length is written in front of what it measures: see the Ethereum Yellow Paper,
/// appendix B.
#[cfg(feature = "exchange")]
fn rlp_length(length: usize, short: u8) -> Vec<u8> {
    if length < 56 {
        return vec![short + length as u8];
    }
    let bytes = length.to_be_bytes();
    let bytes = &bytes[bytes.iter().take_while(|b| **b == 0).count()..];
    [&[short + 55 + bytes.len() as u8], bytes].concat()
}
#[cfg(feature = "exchange")]
fn rlp_text(bytes: &[u8]) -> Vec<u8> {
    match bytes {
        [one] if *one < 0x80 => vec![*one],
        _ => [&rlp_length(bytes.len(), 0x80), bytes].concat(),
    }
}
/// Who signed the transaction that a node pushed, and only if the hash it goes by is
/// the hash of what was signed. A node says who sent a transaction. An order is not
/// made on its word: the sender is worked out here from the signature.
///
/// Only the kind of transaction that the venue sends is read (EIP-1559, with nothing
/// listed as accessed).
///
/// Every signature has a twin that whoever has seen it can work out. It is as good to the
/// arithmetic, and the transaction goes by another hash with it. The chain takes the one
/// whose second half is the lower one (EIP-2), and so is only that one taken here: with the
/// other, a settlement that has long been on the chain would look like a new one.
#[cfg(feature = "exchange")]
pub fn signer(tx: &Value) -> Option<String> {
    use k256::ecdsa::{RecoveryId, Signature, VerifyingKey};
    let field = |key: &str| tx[key].as_str()?.strip_prefix("0x");
    // A number is written with no zero in front, and zero as nothing.
    let number = |key: &str| {
        let digits = field(key)?.trim_start_matches('0');
        let odd = if digits.len().is_multiple_of(2) {
            ""
        } else {
            "0"
        };
        unhex(&format!("{odd}{digits}")).filter(|n| n.len() <= 32)
    };
    (number("type")? == [2] && tx["accessList"].as_array()?.is_empty()).then_some(())?;
    (number("chainId")? == [56]).then_some(())?;
    let mut body = vec![];
    for key in [
        "chainId",
        "nonce",
        "maxPriorityFeePerGas",
        "maxFeePerGas",
        "gas",
    ] {
        body.extend(rlp_text(&number(key)?));
    }
    body.extend(rlp_text(&unhex(field("to")?).filter(|to| to.len() == 20)?));
    body.extend(rlp_text(&number("value")?));
    body.extend(rlp_text(&unhex(field("input")?)?));
    // The empty list of what is accessed.
    body.push(0xc0);
    let whole = |body: &[u8]| [&[2u8][..], &rlp_length(body.len(), 0xc0), body].concat();
    let signed_for = Keccak256::digest(whole(&body));
    // Nodes give the parity by either of two names, and most by both.
    let parity = number("yParity").or_else(|| number("v"))?;
    let (r, s) = (number("r")?, number("s")?);
    for part in [&parity, &r, &s] {
        body.extend(rlp_text(part));
    }
    let hash = format!("0x{:x}", Keccak256::digest(whole(&body)));
    tx["hash"]
        .as_str()?
        .eq_ignore_ascii_case(&hash)
        .then_some(())?;
    let mut both = [0u8; 64];
    both[32 - r.len()..32].copy_from_slice(&r);
    both[64 - s.len()..].copy_from_slice(&s);
    let parity = match parity[..] {
        [] => 0,
        [1] => 1,
        _ => return None,
    };
    let signature = Signature::from_slice(&both).ok()?;
    (signature.normalize_s() == signature).then_some(())?;
    let id = RecoveryId::from_byte(parity)?;
    let key = VerifyingKey::recover_from_prehash(&signed_for, &signature, id);
    let point = key.ok()?.to_sec1_point(false);
    let account = Keccak256::digest(&point.as_bytes()[1..]);
    Some(format!("0x{}", hex::encode(&account[12..])))
}

/// A 32-byte word of a call's arguments, by its number.
fn word(args: &str, n: usize) -> Option<&str> {
    args.get(n.checked_mul(64)?..n.checked_add(1)?.checked_mul(64)?)
}
/// A word that holds an offset, a count or a choice.
fn small(w: &str) -> Option<usize> {
    let (high, low) = w.split_at_checked(48)?;
    let low = usize::from_str_radix(low, 16).ok()?;
    high.bytes().all(|b| b == b'0').then_some(low)
}
/// A word that holds an address.
fn account(w: &str) -> Option<String> {
    let (pad, a) = w.split_at_checked(24)?;
    pad.bytes()
        .all(|b| b == b'0')
        .then(|| format!("0x{}", a.to_ascii_lowercase()))
}
fn amount(w: &str) -> Option<Amount> {
    Amount::from_hex(w).ok()
}
struct Order {
    who: String,
    token: String,
    give: Amount,
    want: Amount,
    expires: u64,
    side: Side,
    name: [u8; 32],
}
/// The order whose twelve fixed words start at word `at`. Its signature, the one part of
/// varying length, lies right behind them.
fn order(args: &str, at: usize) -> Option<Order> {
    let who = account(word(args, at + 1)?)?;
    // The signer, and the only account that may take the order.
    account(word(args, at + 2)?)?;
    account(word(args, at + 3)?)?;
    let token = U256::from_str_radix(word(args, at + 4)?, 16).ok()?;
    let give = amount(word(args, at + 5)?)?;
    let want = amount(word(args, at + 6)?)?;
    // A time too far off for a count of seconds is as good as none.
    let expires = small(word(args, at + 7)?).map_or(u64::MAX, |at| at as u64);
    let side = match small(word(args, at + 10)?)? {
        0 => Side::Buy,
        1 => Side::Sell,
        _ => return None,
    };
    // The kind of signature, and where it starts.
    small(word(args, at + 11)?).filter(|kind| *kind < 8)?;
    small(word(args, at + 12)?).filter(|start| *start == 13 * 32)?;
    let words = unhex(args.get(at.checked_mul(64)?..(at + 12).checked_mul(64)?)?)?;
    let mut name = Keccak256::new();
    name.update(*ORDER_KIND);
    name.update(words);
    (token != U256::ZERO && give > ZERO && want > ZERO).then(|| Order {
        who,
        token: token.to_string(),
        give,
        want,
        expires,
        side,
        name: name.finalize().into(),
    })
}
/// A price above one, or nothing on one side, is not a fill.
fn leg(o: Order, taker: bool, qty: Amount, cash: Amount) -> Option<Leg> {
    (cash > ZERO && qty >= cash).then_some(Leg {
        who: o.who,
        token: o.token,
        side: o.side,
        taker,
        qty,
        cash,
        expires: o.expires,
        order: o.name,
    })
}
/// The fills that a settlement call would make, or `None` if `input` is not laid out as
/// one: the order that takes, the orders it takes, what the taker gives and gets, and how
/// much of each of the others is used.
///
/// The layout is the one that the venue's settlements were seen to have. It is nowhere
/// taken on trust: see [`Watch`].
pub fn legs(input: &str) -> Option<Vec<Leg>> {
    let args = input.strip_prefix("0x")?.get(8..)?;
    // Only whole words are looked at. The venue's calls end in a tag of 31 bytes.
    if !args.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    // Where a part starts, in words: the call gives it in bytes.
    let at = |n: usize| {
        let bytes = small(word(args, n)?)?;
        (bytes.is_multiple_of(32) && bytes / 32 < args.len() / 64).then_some(bytes / 32)
    };
    let (taker, makers, parts) = (at(0)?, at(1)?, at(4)?);
    let gave = amount(word(args, 2)?)?;
    let got = amount(word(args, 3)?)?;
    let count = small(word(args, makers)?)?;
    if count == 0 || count > MAX_ORDERS || small(word(args, parts)?)? != count {
        return None;
    }
    let first = order(args, taker)?;
    let (qty, cash) = match first.side {
        Side::Buy => (got, gave),
        Side::Sell => (gave, got),
    };
    let mut all = vec![leg(first, true, qty, cash)?];
    for j in 0..count {
        let o = order(args, makers + 1 + at(makers + 1 + j)?)?;
        // How much of what the order gives is used, and what that buys at its own price.
        let part = amount(word(args, parts + 1 + j)?)?;
        if part > o.give {
            return None;
        }
        let other = part.ratio(o.want, o.give).ok()?;
        let (qty, cash) = match o.side {
            Side::Buy => (other, part),
            Side::Sell => (part, other),
        };
        all.push(leg(o, false, qty, cash)?);
    }
    Some(all)
}

/// A transaction as a node pushed it: what is needed of it, borrowed.
pub struct Heard<'a> {
    #[cfg(feature = "exchange")]
    raw: &'a Value,
    pub tx: String,
    pub from: String,
    to: String,
    pub input: &'a str,
    /// Its number among those of its sender. The chain takes each number once, in order.
    nonce: u64,
    /// What its call will fill: see [`says`].
    says: [u8; 32],
    /// See [`Heard::prove`].
    proven: bool,
}
impl Heard<'_> {
    /// The contract and the function that is called there.
    pub fn route(&self) -> String {
        format!("{}:{}", self.to, self.input[..10].to_ascii_lowercase())
    }
    /// Works out whether the sender that the node names has signed it. Without that
    /// [`Watch::pushed`] takes nothing of it up. The simulated ledger risks nothing, and
    /// takes the node's word. `legs` is what its call says.
    pub fn prove(mut self, legs: &[Leg]) -> Self {
        self.says = says(legs);
        #[cfg(feature = "exchange")]
        {
            self.proven = signer(self.raw).as_deref() == Some(self.from.as_str());
        }
        #[cfg(not(feature = "exchange"))]
        {
            self.proven = true;
        }
        self
    }
}
/// `None` for what cannot be a settlement: no contract is called, or there is no room
/// for the shortest of them.
pub fn heard(tx: &Value) -> Option<Heard<'_>> {
    let text = |key: &str, bytes: usize| {
        let v = tx[key].as_str()?;
        hex(v, bytes).then(|| v.to_ascii_lowercase())
    };
    let input = tx["input"].as_str()?;
    // The five words in front, and two orders of thirteen words each.
    (input.len() >= 10 + 64 * 31 && input.is_char_boundary(10)).then_some(())?;
    let nonce = tx["nonce"].as_str()?.strip_prefix("0x")?;
    Some(Heard {
        #[cfg(feature = "exchange")]
        raw: tx,
        tx: text("hash", 32)?,
        from: text("from", 20)?,
        to: text("to", 20)?,
        input,
        nonce: u64::from_str_radix(nonce, 16).ok()?,
        says: [0; 32],
        proven: false,
    })
}

/// The accounts whose fills are looked for.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Names {
    pub accounts: BTreeSet<String>,
    /// Each of them as a word of a call.
    words: HashSet<String>,
}
impl Names {
    pub fn of(accounts: &BTreeSet<String>) -> Self {
        let padded = |a: &String| format!("{:0>64}", a.trim_start_matches("0x"));
        Self {
            words: accounts.iter().map(padded).collect(),
            accounts: accounts.clone(),
        }
    }
    /// Whether a call names one of them in a word of its own.
    pub fn mentioned(&self, input: &str) -> bool {
        let Some(args) = input.get(10..) else {
            return false;
        };
        (0..args.len() / 64).any(|n| {
            let Some(w) = word(args, n) else {
                return false;
            };
            // Most words are numbers or parts of a signature.
            w.starts_with("000000000000000000000000")
                && match w.bytes().any(|b| b.is_ascii_uppercase()) {
                    true => self.words.contains(&w.to_ascii_lowercase()),
                    false => self.words.contains(w),
                }
        })
    }
}

/// What a buyer of `dir` could take from `book`, the cheapest first. `None` without a
/// book.
pub fn asks(book: Option<&Book>, dir: Direction) -> Option<Vec<(Amount, Amount)>> {
    let mut levels = book?.levels(dir, Side::Buy).ok()?;
    levels.truncate(LEVELS);
    Some(levels)
}

/// Where a fill of a tracked account belongs.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Spot {
    pub wallet: String,
    pub market: String,
    pub dir: Direction,
    pub side: Side,
}
/// A fill of a tracked account in a tracked market: in a call, or in a log.
#[derive(Clone, Debug)]
pub struct Placed {
    pub spot: Spot,
    pub taker: bool,
    pub qty: Amount,
    pub cash: Amount,
    /// The smallest order of the market: in shares, and a buy in cash.
    pub least: (Amount, Amount),
    /// What a buyer could take when it was seen. Only looked at for a buy.
    pub asks: Option<Vec<(Amount, Amount)>>,
}

/// Where a log came from: the node, the log's number in its block, the block's own time if
/// the node gave it, and the exchange that logged it.
#[derive(Clone, Copy, Debug, Default)]
pub struct Origin<'a> {
    pub node: usize,
    pub index: u64,
    pub stamp: Option<i64>,
    pub exchange: &'a str,
}

/// What is known of one side of one transaction.
#[derive(Clone, Debug, Default)]
struct Part {
    taker: bool,
    least: (Amount, Amount),
    /// Shares and cash: as the call said, and as the logs have it.
    said: Option<(Amount, Amount)>,
    got: Option<(Amount, Amount)>,
    asks0: Option<Vec<(Amount, Amount)>>,
    asks1: Option<Vec<(Amount, Amount)>>,
}
#[derive(Clone, Debug)]
struct Called {
    at: i64,
    node: usize,
    from: String,
    to: String,
    route: String,
    nonce: u64,
    says: [u8; 32],
    /// Whether the sender and the route were known before.
    known: bool,
}
#[derive(Clone, Debug, Default)]
struct Open {
    call: Option<Called>,
    /// When its first log came, the time of that log's block, and the exchange it is of.
    logged: Option<i64>,
    stamp: Option<i64>,
    exchange: String,
    /// The logs that were counted, by their number: two nodes send the same log.
    counted: BTreeSet<u64>,
    parts: BTreeMap<Spot, Part>,
}
impl Open {
    /// When it is finished, if a call without a log is given up after `lost`.
    fn due(&self, lost: i64) -> i64 {
        match (&self.call, self.logged) {
            (Some(_), Some(logged)) => logged + SETTLE_MS,
            (None, Some(logged)) => logged + LATE_MS,
            (Some(call), None) => call.at + lost,
            (None, None) => 0,
        }
    }
    /// A log of it came at `at`. Says whether it is the first.
    fn log(&mut self, at: i64, from: &Origin) -> bool {
        let first = self.logged.is_none();
        if first {
            (self.logged, self.stamp) = (Some(at), from.stamp);
            self.exchange = from.exchange.to_ascii_lowercase();
        }
        first
    }
}

/// Shares and cash with `more` on top.
fn sum(so_far: Option<(Amount, Amount)>, more: (Amount, Amount)) -> (Amount, Amount) {
    let (qty, cash) = so_far.unwrap_or_default();
    (
        Amount(qty.0.saturating_add(more.0.0)),
        Amount(cash.0.saturating_add(more.1.0)),
    )
}

/// How often something was borne out, and when last.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default)]
pub struct Met {
    pub times: u64,
    pub last: i64,
    /// What it was borne out with: a route with the exchanges whose fills its settlements
    /// logged, a sender with the routes along which it settled. It counts for those alone.
    pub with: BTreeSet<String>,
    /// Of a sender: the highest number that a settled transaction of its had.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub nonce: Option<u64>,
}
/// What the logs have borne out so far, and the bot's own nodes have confirmed.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default)]
pub struct Known {
    /// Contract and function of calls whose fills the logs repeated: see `Heard::route`.
    pub routes: BTreeMap<String, Met>,
    /// Who sent transactions there that settled.
    pub senders: BTreeMap<String, Met>,
}
impl Known {
    /// What an older version wrote names senders without the routes they settled along. It
    /// took a node's word for who they were, so they are left out, and learned anew with
    /// their next settlements. Its routes stay: nothing is bought along one until then.
    pub fn load(c: &Connection) -> Result<Self> {
        let mut known: Self = db::get(c, KNOWN)?.unwrap_or_default();
        known.senders.retain(|_, met| !met.with.is_empty());
        Ok(known)
    }
    /// A settlement that `call` made, with fills of `exchange`. Says whether anything of
    /// it is new.
    fn bear_out(&mut self, call: &Called, exchange: &str, at: i64) -> bool {
        let route = Self::met(&mut self.routes, &call.route, exchange, at, ROUTES);
        let sender = Self::met(&mut self.senders, &call.from, &call.route, at, SENDERS);
        if let Some(met) = self.senders.get_mut(&call.from) {
            met.nonce = met.nonce.max(Some(call.nonce));
        }
        route || sender
    }
    /// Whether `key` is new, or was never borne out with `with`.
    fn met(all: &mut BTreeMap<String, Met>, key: &str, with: &str, at: i64, most: usize) -> bool {
        let met = all.entry(key.to_owned()).or_default();
        let new = met.with.insert(with.to_owned());
        (met.times, met.last) = (met.times + 1, at);
        // Those that were not seen for long go, and beyond that the stalest.
        if all.len() > most {
            all.retain(|_, met| met.last >= at - KNOWN_MS);
        }
        while all.len() > most {
            let stalest = all.iter().min_by_key(|(_, met)| met.last);
            let Some(key) = stalest.map(|(key, _)| key.clone()) else {
                break;
            };
            all.remove(&key);
        }
        new
    }
}

/// A day's count of the venue's settlements that were pushed, of any account.
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default)]
pub struct Tally {
    pub pushed: u64,
    /// Those whose logs came.
    pub settled: u64,
    /// Those that no block held within `LOST_MS`.
    pub lost: u64,
    /// Those of which nothing can be said: no node's logs covered that time.
    pub blind: u64,
    /// Those that were not looked at because too many waited.
    pub dropped: u64,
    /// What is not counted as the venue's, since anyone can have a node push it. Pushed by
    /// a sender that nothing has borne out, and no log came.
    pub strange: u64,
    /// The sender that the node named has not signed it.
    pub forged: u64,
    /// Its sender has settled a transaction of this number or a later one before.
    pub stale: u64,
}
impl Tally {
    fn add(&mut self, more: &Self) {
        self.strange += more.strange;
        self.forged += more.forged;
        self.stale += more.stale;
        self.pushed += more.pushed;
        self.settled += more.settled;
        self.lost += more.lost;
        self.blind += more.blind;
        self.dropped += more.dropped;
    }
}

/// A day's count of what was done about the pushed buys of followed accounts while
/// `Risk::ahead_buys` was on.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default)]
pub struct Buys {
    /// Orders that were made.
    pub made: u64,
    /// Buys that no order was made for, by the reason.
    pub left: BTreeMap<String, u64>,
    /// Orders whose transaction no block held.
    pub unsettled: u64,
}
impl Buys {
    pub fn is_empty(&self) -> bool {
        self.made == 0 && self.left.is_empty() && self.unsettled == 0
    }
    /// One more buy: an order was made for it, or none was, for `why`.
    pub fn note(&mut self, why: Option<&str>) {
        match why {
            None => self.made += 1,
            Some(why) => *self.left.entry(why.to_owned()).or_default() += 1,
        }
    }
    fn add(&mut self, more: &Self) {
        self.made += more.made;
        self.unsettled += more.unsettled;
        for (why, times) in &more.left {
            *self.left.entry(why.clone()).or_default() += times;
        }
    }
}

/// One side of one transaction, ready to be written up.
#[derive(Clone, Debug)]
pub struct Draft {
    tx: String,
    spot: Spot,
    part: Part,
    call: Option<Called>,
    logged: Option<i64>,
    stamp: Option<i64>,
}
/// What a sweep found finished.
#[derive(Clone, Debug, Default)]
pub struct Done {
    pub drafts: Vec<Draft>,
    pub tally: Tally,
    /// Only when it has changed.
    pub known: Option<Known>,
    /// What was done about the pushed buys. The watch does not know: whoever had the
    /// orders made puts it in.
    pub buys: Buys,
}
impl Done {
    pub fn is_empty(&self) -> bool {
        self.drafts.is_empty()
            && self.tally == Tally::default()
            && self.known.is_none()
            && self.buys.is_empty()
    }
    /// Takes `later` in, which a sweep after this one found.
    pub fn add(&mut self, later: Self) {
        self.drafts.extend(later.drafts);
        self.tally.add(&later.tally);
        self.known = later.known.or(self.known.take());
        self.buys.add(&later.buys);
    }
    /// The same in parts of at most [`AT_ONCE`] drafts, each to be written up on its own:
    /// what waits for the ledger's one writer gets its turn in between. The last one has
    /// everything that is no draft.
    pub fn parts(mut self) -> Vec<Self> {
        let mut parts = vec![];
        while self.drafts.len() > AT_ONCE {
            let rest = self.drafts.split_off(AT_ONCE);
            parts.push(Self {
                drafts: std::mem::replace(&mut self.drafts, rest),
                ..Self::default()
            });
        }
        parts.push(self);
        parts
    }
}

/// A settlement by a sender, along a route or with an exchange that is not known, as the
/// nodes of the watch tell of it. A node that makes a transaction up, signed with a key of
/// its own, can make up the log to it as well. So whoever runs the watch has the bot's own
/// nodes confirm it, and only then is anything learned: see [`Watch::confirmed`].
#[derive(Clone, Debug)]
pub struct Claim {
    pub tx: String,
    call: Called,
    exchange: String,
    /// When its first log came.
    at: i64,
}
/// All fills of a settlement as one number: whose, of what, which way and how much, in
/// whatever order they are told.
fn digest(mut fills: Vec<String>) -> [u8; 32] {
    fills.sort_unstable();
    Keccak256::digest(fills.join("\n")).into()
}
fn fill(who: &str, token: &str, side: Side, qty: Amount, cash: Amount) -> String {
    format!("{who} {token} {side:?} {} {}", qty.0, cash.0)
}
/// What a call says that it will fill.
fn says(legs: &[Leg]) -> [u8; 32] {
    let fills = legs.iter();
    digest(
        fills
            .map(|leg| fill(&leg.who, &leg.token, leg.side, leg.qty, leg.cash))
            .collect(),
    )
}
impl Claim {
    /// Whether `receipt`, by which another node answers for the transaction, says the same
    /// of it: it went through, was sent by that sender to that contract, and one of the
    /// venue's exchanges logged every fill that the call spoke of, to the last unit, and no
    /// other. A receipt has all logs of its transaction, so there is none to wait for.
    pub fn holds(&self, receipt: &Value) -> bool {
        let is = |v: &Value, want: &str| v.as_str().is_some_and(|v| v.eq_ignore_ascii_case(want));
        let logs = receipt["logs"].as_array().into_iter().flatten();
        let filled = logs
            .filter(|log| is(&log["topics"][0], &FILLED))
            .map(|log| {
                let log = serde_json::from_value::<Log>(log.clone()).ok()?;
                let (token, side, qty, cash) = log.moved().ok()?;
                log.address
                    .eq_ignore_ascii_case(&self.exchange)
                    .then_some(())?;
                Some(fill(&log.owner().ok()?, &token, side, qty, cash))
            });
        is(&receipt["transactionHash"], &self.tx)
            && is(&receipt["from"], &self.call.from)
            && is(&receipt["to"], &self.call.to)
            && is(&receipt["status"], "0x1")
            && filled
                .collect::<Option<Vec<_>>>()
                .is_some_and(|fills| digest(fills) == self.call.says)
    }
}

/// The transactions that were pushed or logged and are not written up yet.
///
/// A call is never believed. Its sender is put up as a [`Claim`] when logs come under the
/// hash of a transaction that it sent along a known route, and its route as well when the
/// logs of a transaction repeat, to the last unit, what its call said of the tracked
/// accounts. A transaction that only looks like one of the venue's has another hash, and no
/// log ever comes under it.
#[derive(Default)]
pub struct Watch {
    open: BTreeMap<String, Open>,
    /// Those of `open` that have no log yet and whose sender nothing has borne out, the
    /// oldest first: see [`STRANGERS`].
    strangers: BTreeSet<(i64, String)>,
    /// Those that are done with, and when.
    recent: HashMap<String, i64>,
    known: Known,
    claims: VecDeque<Claim>,
    /// A route or a sender is new, so that `known` is to be written up.
    changed: bool,
    /// Some were only seen again. That is written up now and then, since `written`.
    seen_again: bool,
    written: i64,
    tally: Tally,
    /// The nodes whose logs are heard: since when, and the newest block time in them.
    ears: BTreeMap<usize, (i64, i64)>,
    /// How long a call waits for its logs, if not for `LOST_MS`.
    lost: Option<i64>,
}
impl Watch {
    pub fn with(known: Known) -> Self {
        Self {
            known,
            ..Self::default()
        }
    }
    /// The same, giving up a call without logs after `lost` and not after `LOST_MS`.
    pub fn gives_up_after(mut self, lost: i64) -> Self {
        self.lost = Some(lost);
        self
    }
    /// Whether calls along `route` are looked at whatever accounts they name.
    pub fn knows(&self, route: &str) -> bool {
        self.known.routes.contains_key(route)
    }
    /// Whether `sender` has settled along `route` before.
    pub fn trusts(&self, sender: &str, route: &str) -> bool {
        let sender = self.known.senders.get(sender);
        self.knows(route) && sender.is_some_and(|met| met.with.contains(route))
    }
    /// Whether settlements along `route` have filled orders of `exchange` before.
    pub fn settles(&self, route: &str, exchange: &str) -> bool {
        let exchange = exchange.to_ascii_lowercase();
        let route = self.known.routes.get(route);
        route.is_some_and(|met| met.with.contains(&exchange))
    }
    /// Whether `tx` was pushed before, or is done with.
    pub fn has(&self, tx: &str) -> bool {
        let called = |open: &Open| open.call.is_some();
        self.recent.contains_key(tx) || self.open.get(tx).is_some_and(called)
    }
    /// The logs of `node` are heard from `at` on, over a new connection: what the one
    /// before it missed is not known.
    pub fn hears(&mut self, node: usize, at: i64) {
        self.ears.insert(node, (at, 0));
    }
    /// A call that a node pushed at `at`, with its fills of tracked accounts. One that
    /// was pushed before, by this node or another, is not looked at again. One whose sender
    /// has not signed it is as if it had not come: another node may yet push the true one.
    ///
    /// Says whether it is one to act on: nothing of it was here before, neither a push nor
    /// a log, its sender has settled along its route before, and no transaction that came
    /// after it in that sender's count has.
    pub fn pushed(&mut self, heard: &Heard, placed: Vec<Placed>, at: i64, node: usize) -> bool {
        let route = heard.route();
        if (placed.is_empty() && !self.knows(&route)) || self.has(&heard.tx) {
            return false;
        }
        if !heard.proven {
            self.tally.forged += 1;
            return false;
        }
        // Its logs can have been here first.
        let landed = self.open.contains_key(&heard.tx);
        let sender = self.known.senders.get(&heard.from);
        if !landed && sender.is_some_and(|met| met.nonce >= Some(heard.nonce)) {
            // The chain will not take this number again. Whoever kept an old transaction of
            // the venue can have it pushed as often as they like.
            self.tally.stale += 1;
            return false;
        }
        let known = self.trusts(&heard.from, &route);
        if !known && !landed {
            while self.strangers.len() >= STRANGERS {
                let Some((_, oldest)) = self.strangers.pop_first() else {
                    break;
                };
                self.open.remove(&oldest);
                self.tally.strange += 1;
            }
        }
        if !landed && self.open.len() >= OPEN {
            self.tally.dropped += 1;
            return false;
        }
        match known || landed {
            true => self.tally.pushed += 1,
            // It is the venue's once it has a log: see `settled`.
            false => drop(self.strangers.insert((at, heard.tx.clone()))),
        }
        let open = self.open.entry(heard.tx.clone()).or_default();
        for p in placed {
            let part = open.parts.entry(p.spot).or_default();
            part.said = Some(sum(part.said, (p.qty, p.cash)));
            (part.taker, part.least) = (part.taker || p.taker, p.least);
            part.asks0 = part.asks0.take().or(p.asks);
        }
        open.call = Some(Called {
            at,
            node,
            from: heard.from.clone(),
            to: heard.to.clone(),
            route,
            nonce: heard.nonce,
            says: heard.says,
            known,
        });
        // Its logs were here first: the transaction has settled.
        if let Some(logged) = open.logged {
            self.settled(&heard.tx, logged);
            return false;
        }
        known
    }
    /// A fill log of the exchanges under the hash `tx` came at `at`: with `fill` if it is
    /// one of a tracked account in a tracked market.
    pub fn logged(&mut self, tx: &str, fill: Option<Placed>, at: i64, from: Origin) {
        if let (Some(ear), Some(stamp)) = (self.ears.get_mut(&from.node), from.stamp) {
            ear.1 = ear.1.max(stamp);
        }
        if let Some(open) = self.open.get_mut(tx)
            && open.log(at, &from)
            && open.call.is_some()
        {
            self.settled(tx, at);
        }
        let Some(p) = fill else {
            // Nothing is written up of a settlement between other accounts. It is done
            // with, also where its push only comes now: that one would wait for logs
            // that have been and gone.
            match self.open.get(tx).map(|open| open.parts.is_empty()) {
                Some(false) => {}
                Some(true) => {
                    self.open.remove(tx);
                    self.recent.insert(tx.to_owned(), at);
                }
                None => {
                    self.recent.entry(tx.to_owned()).or_insert(at);
                }
            }
            return;
        };
        if !self.open.contains_key(tx) && self.open.len() >= OPEN {
            self.tally.dropped += 1;
            return;
        }
        // A log of other accounts in this transaction may have come first and have put
        // it down as done with. It is not: a push that comes late is still its push.
        self.recent.remove(tx);
        let open = self.open.entry(tx.to_owned()).or_default();
        open.log(at, &from);
        // The same log from another node.
        if !open.counted.insert(from.index) {
            return;
        }
        let part = open.parts.entry(p.spot).or_default();
        part.got = Some(sum(part.got, (p.qty, p.cash)));
        if part.said.is_none() {
            (part.taker, part.least) = (p.taker, p.least);
        }
        part.asks1 = part.asks1.take().or(p.asks);
    }
    /// The transaction `tx`, which was pushed, has logs: whoever sent it along a known
    /// route is one of the venue's, if the bot's own nodes say the same.
    fn settled(&mut self, tx: &str, at: i64) {
        let Some(open) = self.open.get(tx) else {
            return;
        };
        let Some(call) = open.call.clone() else {
            return;
        };
        let exchange = open.exchange.clone();
        self.tally.settled += 1;
        if self.strangers.remove(&(call.at, tx.to_owned())) {
            self.tally.pushed += 1;
        }
        if self.trusts(&call.from, &call.route) && self.settles(&call.route, &exchange) {
            self.known.bear_out(&call, &exchange, at);
            self.seen_again = true;
        } else if self.knows(&call.route) {
            self.put_up(tx, call, exchange, at);
        }
    }
    /// Has a settlement wait to be confirmed: one at a time of a sender along a route.
    fn put_up(&mut self, tx: &str, call: Called, exchange: String, at: i64) {
        let same = |c: &Claim| (&c.call.from, &c.call.route) == (&call.from, &call.route);
        if self.claims.len() < CLAIMS && !self.claims.iter().any(same) {
            self.claims.push_back(Claim {
                tx: tx.to_owned(),
                call,
                exchange,
                at,
            });
        }
    }
    /// The next settlement that is to be confirmed, taken out. Not before other nodes can
    /// be expected to have its block.
    pub fn claim(&mut self, t: i64) -> Option<Claim> {
        let next = self.claims.front()?;
        (next.at + SETTLE_MS <= t).then(|| self.claims.pop_front())?
    }
    /// The bot's own nodes say of `claim` what the watch's have said.
    pub fn confirmed(&mut self, claim: &Claim) {
        let new = self.known.bear_out(&claim.call, &claim.exchange, claim.at);
        self.changed |= new;
        self.seen_again = true;
    }
    /// What is finished at `t`, taken out.
    pub fn sweep(&mut self, t: i64) -> Done {
        let lost = self.lost.unwrap_or(LOST_MS);
        let due = self.open.iter().filter(|(_, open)| open.due(lost) <= t);
        let due = due.map(|(tx, _)| tx.clone()).collect::<Vec<_>>();
        let mut done = Done::default();
        for tx in due {
            let Some(open) = self.open.remove(&tx) else {
                continue;
            };
            self.recent.insert(tx.clone(), t);
            // Nothing says that it was ever the venue's. It is counted, and no more.
            if let Some(call) = &open.call
                && self.strangers.remove(&(call.at, tx.clone()))
            {
                self.tally.strange += 1;
                continue;
            }
            if let Some(call) = open.call.as_ref().filter(|_| open.logged.is_none()) {
                // That no log came says something only if a node was listened to from
                // before the push and has sent logs of blocks up to the end of the wait.
                let until = call.at + lost - MARGIN_MS;
                let heard = |(since, fresh): &(i64, i64)| *since <= call.at && *fresh >= until;
                match self.ears.values().any(heard) {
                    true => self.tally.lost += 1,
                    false => self.tally.blind += 1,
                }
            }
            // The logs said of every tracked account what the call had said: calls laid
            // out like it, to that contract, are the venue's settlements.
            let repeated = !open.parts.is_empty()
                && open
                    .parts
                    .values()
                    .all(|part| part.said.is_some() && part.said == part.got);
            if let Some(call) = open.call.as_ref().filter(|_| repeated)
                && !self.knows(&call.route)
            {
                let at = open.logged.unwrap_or(t);
                self.put_up(&tx, call.clone(), open.exchange.clone(), at);
            }
            for (spot, part) in open.parts {
                done.drafts.push(Draft {
                    tx: tx.clone(),
                    spot,
                    part,
                    call: open.call.clone(),
                    logged: open.logged,
                    stamp: open.stamp,
                });
            }
        }
        self.recent.retain(|_, at| *at > t - RECENT_MS);
        done.tally = std::mem::take(&mut self.tally);
        // The venue settles many times a second, each time by a sender that is known
        // already. When each was seen last matters only to which are forgotten first.
        let again = self.seen_again && t - self.written >= AGAIN_MS;
        if std::mem::take(&mut self.changed) || again {
            (self.seen_again, self.written) = (false, t);
            done.known = Some(self.known.clone());
        }
        done
    }
    /// How many transactions wait.
    pub fn waiting(&self) -> usize {
        self.open.len()
    }
}

/// One side of one transaction as it is kept: a buy or a sale of a tracked account in a
/// tracked market, when it was pushed and when its log came.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct Sight {
    pub tx: String,
    pub wallet: String,
    pub market: String,
    pub dir: Direction,
    pub side: Side,
    pub taker: bool,
    /// Shares and cash, as the logs have them, or else as the call said.
    pub qty: Amount,
    pub cash: Amount,
    /// When a node pushed the transaction, and which node. `None`: none did.
    pub pushed: Option<i64>,
    pub node: Option<usize>,
    /// When its first log came on a connection of the watch, and the time of that
    /// log's block, in whole seconds. `None`: none came.
    pub logged: Option<i64>,
    pub stamp: Option<i64>,
    /// When the bot's own feed had the fill as it happened, when it handed the fill to
    /// the decision, and the time of its block to the millisecond: if the feed had it by
    /// the time this was written.
    pub fed: Option<i64>,
    pub handed: Option<i64>,
    pub block: Option<i64>,
    /// Whether the logs repeated what the call said.
    pub same: Option<bool>,
    /// Whether the sender and the route had been borne out before the push.
    pub known: bool,
    /// For a buy: the most we would pay after it, and the fewest shares that make an
    /// order at that price.
    pub limit: Option<Amount>,
    pub need: Option<Amount>,
    /// The cheapest ask and the shares within `limit`: at the push, and at the log.
    pub ask0: Option<Amount>,
    pub room0: Option<Amount>,
    pub ask1: Option<Amount>,
    pub room1: Option<Amount>,
}
impl Sight {
    fn id(&self) -> String {
        let (dir, side) = (self.dir, self.side);
        format!(
            "{}:{}:{}:{dir:?}:{side:?}",
            self.tx, self.wallet, self.market
        )
    }
    /// The moment it belongs to: when it was on the chain, or else its push.
    fn at(&self) -> i64 {
        let chain = self.landed().or(self.logged);
        chain.or(self.pushed).unwrap_or_default()
    }
    /// When the fill could be seen on the chain: when the bot's own feed had it, which
    /// is what the bot acts on. Without that, the log of the watch's own connection,
    /// unless the node ran behind the chain then.
    pub fn landed(&self) -> Option<i64> {
        let fresh = |logged: &i64| self.stamp.is_some_and(|stamp| logged - stamp <= FRESH_MS);
        self.fed.or(self.logged.filter(fresh))
    }
    /// How long before that it was pushed. `None` unless the push came first.
    pub fn lead(&self) -> Option<i64> {
        let (pushed, landed) = (self.pushed?, self.landed()?);
        (pushed < landed).then_some(landed - pushed)
    }
    /// Whether the asks within the limit made an order of ours, then and later.
    fn could(&self) -> Option<(bool, bool)> {
        let need = self.need?;
        let enough = |room: Amount| room > ZERO && room >= need;
        Some((enough(self.room0?), enough(self.room1?)))
    }
}
/// The shares that `asks` offer up to `limit`.
fn room(asks: &[(Amount, Amount)], limit: Amount) -> Amount {
    let within = asks.iter().take_while(|(price, _)| *price <= limit);
    Amount(within.fold(0u128, |sum, (_, size)| sum.saturating_add(size.0)))
}
impl Draft {
    fn sight(
        &self,
        c: &Connection,
        cfg: &Config,
        risk: &Risk,
        rule: Option<&WalletRule>,
    ) -> Result<Sight> {
        let (spot, part) = (&self.spot, &self.part);
        let (qty, cash) = part.got.or(part.said).unwrap_or_default();
        let mut limit = None;
        if spot.side == Side::Buy && qty > ZERO {
            limit = risk.most_for(cfg, cash.ratio(ONE, qty)?, rule).ok();
        }
        let need = limit.filter(|limit| *limit > ZERO).and_then(|limit| {
            let (shares, value) = part.least;
            Some(shares.max(value.ceil_ratio(ONE, limit).ok()?))
        });
        let best = |asks: &Option<Vec<(Amount, Amount)>>| {
            let first = asks.as_ref()?.first()?;
            Some(first.0)
        };
        let within = |asks: &Option<Vec<(Amount, Amount)>>| Some(room(asks.as_ref()?, limit?));
        // The bot stores a fill under its transaction and the number of its log, and
        // the times of those that it had as they happened.
        let (fed, handed, block) = c
            .prepare_cached(
                "SELECT min(r.observed_ms),min(t.flush_ms),min(t.block_ms)
                 FROM raw r JOIN timings t ON t.id=r.id
                 WHERE r.source='chain' AND r.id>?1||':' AND r.id<?1||';'",
            )?
            .query_row([format!("{FILL_ID}{}", self.tx)], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get::<_, Option<i64>>(2)?))
            })?;
        // The book at the watch's log is the book of the moment the fill could be seen
        // only if that log came in time.
        let timely = match (self.logged, fed) {
            (Some(logged), Some(fed)) => logged <= fed + NEAR_MS,
            (Some(logged), None) => self.stamp.is_some_and(|stamp| logged - stamp <= FRESH_MS),
            (None, _) => false,
        };
        let later = part.asks1.as_ref().filter(|_| timely).cloned();
        Ok(Sight {
            tx: self.tx.clone(),
            wallet: spot.wallet.clone(),
            market: spot.market.clone(),
            dir: spot.dir,
            side: spot.side,
            taker: part.taker,
            qty,
            cash,
            pushed: self.call.as_ref().map(|call| call.at),
            node: self.call.as_ref().map(|call| call.node),
            logged: self.logged,
            stamp: self.stamp,
            fed,
            handed,
            block,
            same: match (part.said, part.got) {
                (Some(said), Some(got)) => Some(said == got),
                // The call did not name this account, or the logs did not.
                (None, Some(_)) if self.call.is_some() => Some(false),
                (Some(_), None) if self.logged.is_some() => Some(false),
                _ => None,
            },
            known: self.call.as_ref().is_some_and(|call| call.known),
            limit,
            need,
            ask0: best(&part.asks0),
            room0: within(&part.asks0),
            ask1: best(&later),
            room1: within(&later),
        })
    }
}

/// Writes up what a sweep found finished.
pub fn store(c: &Connection, cfg: &Config, done: &Done, t: i64) -> Result<()> {
    if !done.drafts.is_empty() {
        let risk = Risk::load(c, cfg)?;
        let rules = risk::wallet_rules(c)?;
        for draft in &done.drafts {
            let sight = draft.sight(c, cfg, &risk, rules.get(&draft.spot.wallet))?;
            db::raw(c, SOURCE, &sight.id(), sight.at(), &sight)?;
        }
    }
    if done.tally != Tally::default() {
        let mut days = db::get::<BTreeMap<i64, Tally>>(c, TALLY)?.unwrap_or_default();
        let today = beijing_day(t);
        days.entry(today).or_default().add(&done.tally);
        days.retain(|day, _| *day > today - DAYS);
        db::put(c, TALLY, &days)?;
    }
    if let Some(known) = &done.known {
        db::put(c, KNOWN, known)?;
    }
    if !done.buys.is_empty() {
        count(c, &done.buys, t)?;
    }
    Ok(())
}
/// Adds `more` to the count of the day of `t`.
fn count(c: &Connection, more: &Buys, t: i64) -> Result<Buys> {
    let mut days = db::get::<BTreeMap<i64, Buys>>(c, BUYS)?.unwrap_or_default();
    let today = beijing_day(t);
    let day = days.entry(today).or_default();
    day.add(more);
    let day = day.clone();
    days.retain(|day, _| *day > today - DAYS);
    db::put(c, BUYS, &days)?;
    Ok(day)
}

/// An order was made at `t` for a buy that the pushed transaction `tx` holds. Whether a
/// block came to hold the transaction is looked up later: see [`unsettled`].
pub fn ordered(c: &Connection, tx: &str, t: i64) -> Result<()> {
    let mut waiting = db::get::<BTreeMap<String, i64>>(c, WAITING)?.unwrap_or_default();
    waiting.entry(tx.to_owned()).or_insert(t);
    db::put(c, WAITING, &waiting)
}
/// When the newest order was made whose transaction is not known to have settled. Zero if
/// none waits.
pub fn last_ordered(c: &Connection) -> Result<i64> {
    let waiting = db::get::<BTreeMap<String, i64>>(c, WAITING)?.unwrap_or_default();
    Ok(waiting.into_values().max().unwrap_or(0))
}
/// Whether the ledger holds a fill of `tx`. A fill of a followed account is kept under one
/// of these two, whether it came as it happened or with the confirmed record, and whether
/// or not its market was one the bot knew.
pub(crate) fn landed(c: &Connection, tx: &str) -> Result<bool> {
    Ok(c.prepare_cached(
        "SELECT EXISTS(SELECT 1 FROM raw WHERE source IN ('chain','unmapped')
         AND id>?1||':' AND id<?1||';')",
    )?
    .query_row([format!("{FILL_ID}{tx}")], |r| r.get(0))?)
}
/// Whether an order was made for a transaction that the ledger has no fill of so far, and
/// that is not given up yet: see [`unsettled`]. No other one is made meanwhile. Else a
/// sender whose transactions do not settle could have the bot buy with one after another,
/// for as long as it takes to find that out.
pub fn unproven(c: &Connection) -> Result<bool> {
    let waiting = db::get::<BTreeMap<String, i64>>(c, WAITING)?.unwrap_or_default();
    for tx in waiting.keys() {
        if !landed(c, tx)? {
            return Ok(true);
        }
    }
    Ok(false)
}
/// Tells of the orders that were made for `tx`, which did not settle: as far as the
/// ledger's record of the chain goes if `read`, and else as what could not be found out.
/// Returns how many it told of.
fn tell(c: &Connection, tx: &str, read: bool, t: i64) -> Result<u64> {
    let head = format!("{}{tx}", crate::engine::AHEAD_ID);
    let mut q = c.prepare_cached(
        "SELECT id,intent FROM decisions WHERE id>?1||':' AND id<?1||';' AND intent IS NOT NULL",
    )?;
    let rows = q.query_map([&head], |r| {
        Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
    })?;
    let mut told = 0;
    for row in rows.collect::<rusqlite::Result<Vec<_>>>()? {
        let (id, hash) = row;
        let Some(order) = Intent::by_hash(c, &hash)? else {
            continue;
        };
        let name = crate::monitor::display_name(c, &order.leader)?;
        let got = result(&order);
        let held = order.filled.qty > ZERO;
        let what = match read {
            true => format!(
                "但那笔交易之后 {} 秒内没有上链，对方这笔买入没有发生",
                LOST_MS / 1000
            ),
            false => format!(
                "那笔交易有没有上链一直查不出来：机器人自己的链上记录 {} 分钟都没有读到那里",
                UNSURE_MS / 60_000
            ),
        };
        let body = format!(
            "按 {name} 一笔还没上链的买入提前下了单，{what}。\n\
             市场 {} · 买{}（{}），我们的订单 {}…：{got}{}",
            order.market,
            order.dir.cn(),
            closes(c, &order.market, t)?,
            hash.get(..10).unwrap_or(&hash),
            match held || order.status.open() {
                true => format!("\n{BY_HAND}"),
                false => String::new(),
            }
        );
        if db::emit(c, &format!("unsettled:{id}"), UNSETTLED, t, &body)? {
            told += 1;
        }
    }
    Ok(told)
}
/// What one may do with shares that were bought for a buy that never came.
const BY_HAND: &str = "已买到的不会自动卖出，留到收盘按结果结算。想提前了结，可以在 Predict 网页手动卖出：\
    机器人会发现份额对不上，只冻结这一场，别的场次照常";
/// What an order has brought so far.
fn result(order: &Intent) -> String {
    use crate::units::short;
    let (qty, mut cash) = (order.filled.qty, order.filled.cash);
    if order.fee_in_cash {
        cash = Amount(cash.0.saturating_add(order.filled.fee_asset.0));
    }
    match (qty > ZERO, order.status.open()) {
        (true, false) => format!("已成交 {} 份，花了 {} U", short(qty), short(cash)),
        (true, true) => format!(
            "已成交 {} 份，花了 {} U，还没有最后结果",
            short(qty),
            short(cash)
        ),
        (false, true) => "还没有结果".into(),
        (false, false) => "没有成交".into(),
    }
}
/// How long a market has left.
fn closes(c: &Connection, market: &str, t: i64) -> Result<String> {
    let meta = db::get::<Value>(c, &format!("market_meta:{market}"))?;
    Ok(match meta.and_then(|m| m["end"].as_i64()) {
        None => "收盘时间未知".into(),
        Some(end) if end <= t => format!("{} 已收盘", clock(end)),
        Some(end) => {
            let left = (end - t) / 1000;
            format!(
                "{} 收盘，还剩 {} 分 {} 秒",
                clock(end),
                left / 60,
                left % 60
            )
        }
    })
}
/// The bot turned the early orders off at `t`, for `why`.
pub(crate) fn stopped(c: &Connection, why: &str, t: i64) -> Result<()> {
    db::put(c, STOPPED, &(t, why))
}
/// A person turned them on again.
pub(crate) fn started(c: &Connection) -> Result<()> {
    c.execute("DELETE FROM kv WHERE key=?", [STOPPED])?;
    Ok(())
}
/// Looks up, by the ledger's own record of the chain, whether the transactions that orders
/// were made for have settled. Tells of each that has not, and with [`UNSETTLED_MOST`]
/// such orders in a day turns `Risk::ahead_buys` off. Says whether some are still to be
/// looked up.
///
/// A transaction has settled once the ledger holds a fill of it. It has not once the
/// confirmed record has read every block of the [`LOST_MS`] after the order and holds
/// none. While that record is behind, nothing can be said of it; after [`UNSURE_MS`] of
/// that it is told as not found out, and counted all the same.
///
/// An order stands for itself once it is made: nothing is sold for this. Whoever is
/// followed could have such a transaction fail on purpose, at the cost of its fee, to
/// have the bot buy what they sell. So it must not go on.
pub fn unsettled(c: &Connection, cfg: &Config, t: i64) -> Result<bool> {
    let waiting = db::get::<BTreeMap<String, i64>>(c, WAITING)?.unwrap_or_default();
    if waiting.is_empty() {
        return Ok(false);
    }
    let (before, mut left) = (waiting.len(), BTreeMap::new());
    let mut days = BTreeMap::<i64, u64>::new();
    for (tx, made) in waiting {
        if landed(c, &tx)? {
            continue;
        }
        // A block's time is in whole seconds and our clock is not the chain's, so the
        // block that held it may be dated a little before the order.
        let read = crate::net::chain::recorded(c, made - MARGIN_MS, made + LOST_MS)?;
        if !read && t - made < LOST_MS + UNSURE_MS {
            left.insert(tx, made);
            continue;
        }
        *days.entry(made).or_default() += tell(c, &tx, read, t)?;
    }
    if left.len() != before {
        db::put(c, WAITING, &left)?;
    }
    for (made, told) in days.into_iter().filter(|(_, told)| *told > 0) {
        let more = Buys {
            unsettled: told,
            ..Buys::default()
        };
        let day = count(c, &more, made)?;
        if day.unsettled >= UNSETTLED_MOST {
            let why = format!(
                "已有 {} 笔提前下的单，依据的交易没有上链，机器人已自动关闭提前下单",
                day.unsettled
            );
            risk::stop_ahead_buys(c, cfg, &why, t)?;
        }
    }
    Ok(!left.is_empty())
}

/// What one node is doing, in plain words, and how many transactions it has pushed since
/// the watch began.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default)]
pub struct Line {
    pub host: String,
    pub state: String,
    pub pushes: u64,
}
/// What the watch is doing: since when it runs, and each node. Written while it runs, and
/// while it is turned on without a node to listen to: then no node is in there.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default)]
pub struct State {
    pub since: i64,
    pub at: i64,
    pub lines: Vec<Line>,
}
/// `State::at` older than this: the watch does not run.
const STATE_MS: i64 = 60_000;

/// The middle of `all`, and the middle of each half.
fn quartiles(all: &mut [i64]) -> Option<(i64, i64, i64)> {
    all.sort_unstable();
    let last = all.len().checked_sub(1)?;
    let at = |part: usize| all.get(last * part / 4).copied();
    Some((at(1)?, at(2)?, at(3)?))
}
/// Milliseconds as seconds, to the hundredth.
fn hundredths(ms: i64) -> String {
    format!("{}.{:02}", ms / 1000, ms % 1000 / 10)
}
fn seconds(ms: i64) -> String {
    format!("{} 秒", hundredths(ms))
}
fn share(part: usize, of: usize) -> String {
    match of {
        0 => String::new(),
        _ => format!("（{}%）", (part * 100 + of / 2) / of),
    }
}

/// A day's sights, counted.
#[derive(Debug, Default)]
struct Counted {
    buys: usize,
    sales: usize,
    /// Pushed before the fill could be seen on the chain: by how long, how long before
    /// the bot handed the fill to its decision, and how long before the block's own
    /// time. That last can be after it.
    leads: Vec<i64>,
    handed: Vec<i64>,
    blocks: Vec<i64>,
    /// Pushed after. Never pushed. Pushed and on the chain, and nothing says when it
    /// could be seen there. Pushed, and never on the chain.
    late: usize,
    unpushed: usize,
    untimed: usize,
    lost: usize,
    same: usize,
    differs: usize,
    /// Pushed ahead, and the sender was known by then.
    known: usize,
    /// Buys pushed ahead whose book is known at both moments: shares within our limit
    /// then and later, only then, only later, at neither.
    both: usize,
    only_then: usize,
    only_later: usize,
    neither: usize,
    /// How much dearer the cheapest ask was later, in thousandths, where it moved.
    dearer: Vec<i64>,
    cheaper: usize,
    level: usize,
}
impl Counted {
    /// `filled`: whether the ledger has a fill of this transaction by now.
    fn add(&mut self, s: &Sight, filled: bool) {
        match s.side {
            Side::Buy => self.buys += 1,
            Side::Sell => self.sales += 1,
        }
        match (s.pushed, s.landed()) {
            (None, _) => self.unpushed += 1,
            (Some(_), None) if s.logged.is_some() || filled => self.untimed += 1,
            (Some(_), None) => self.lost += 1,
            (Some(pushed), Some(landed)) if pushed >= landed => self.late += 1,
            (Some(pushed), Some(landed)) => {
                self.leads.push(landed - pushed);
                self.known += usize::from(s.known);
                if let Some(handed) = s.handed {
                    self.handed.push(handed - pushed);
                }
                if let Some(block) = s.block {
                    self.blocks.push(block - pushed);
                }
            }
        }
        match s.same {
            Some(true) => self.same += 1,
            Some(false) => self.differs += 1,
            None => {}
        }
        if s.side != Side::Buy || s.lead().is_none() {
            return;
        }
        match s.could() {
            Some((true, true)) => self.both += 1,
            Some((true, false)) => self.only_then += 1,
            Some((false, true)) => self.only_later += 1,
            Some((false, false)) => self.neither += 1,
            None => {}
        }
        if let (Some(then), Some(later)) = (s.ask0, s.ask1) {
            let step = (ONE.0 / 1000) as i128;
            match (later.0 as i128 - then.0 as i128) / step {
                0 => self.level += 1,
                moved if moved > 0 => self.dearer.push(moved as i64),
                _ => self.cheaper += 1,
            }
        }
    }
    fn all(&self) -> usize {
        self.buys + self.sales
    }
}

/// The sights of a Beijing day, the oldest first.
fn sights(c: &Connection, day: i64) -> Result<Vec<Sight>> {
    let from = day * 86_400_000 - 28_800_000;
    let mut q = c.prepare_cached(
        "SELECT payload FROM raw WHERE source=?1 AND observed_ms>=?2 AND observed_ms<?3 ORDER BY observed_ms",
    )?;
    let rows = q.query_map(params![SOURCE, from, from + 86_400_000], |r| {
        r.get::<_, String>(0)
    })?;
    let mut all = vec![];
    for row in rows {
        // A row that a later version wrote differently is left out.
        if let Ok(sight) = serde_json::from_str(&row?) {
            all.push(sight);
        }
    }
    Ok(all)
}
/// Whether the ledger has a fill of the transaction of `s` by now, however it got there.
/// Only asked where neither a log nor the bot's feed had it when `s` was written: a fill
/// that the bot only found later, reading the blocks, was no failed settlement.
fn filled(c: &Connection, s: &Sight) -> Result<bool> {
    if s.pushed.is_none() || s.logged.is_some() || s.fed.is_some() {
        return Ok(false);
    }
    let mut q = c.prepare_cached(
        "SELECT EXISTS(SELECT 1 FROM raw WHERE source='chain' AND id>?1||':' AND id<?1||';')",
    )?;
    Ok(q.query_row([format!("{FILL_ID}{}", s.tx)], |r| r.get(0))?)
}
/// The day that `arg` names: see `review::parse_day_arg`.
fn day_of(arg: &str, t: i64) -> Option<(i64, String)> {
    let today = beijing_day(t);
    let day = crate::review::parse_day_arg(arg, today)?;
    let date = crate::units::bjt(day * 86_400_000 - 28_800_000);
    let short = date.get(5..10).unwrap_or_default().to_owned();
    Some(match today - day {
        0 => (day, format!("今天 {short}")),
        1 => (day, format!("昨天 {short}")),
        _ => (day, date.get(..10).unwrap_or_default().to_owned()),
    })
}
/// What is kept beside the sights: the day's count of the venue's settlements, what the
/// nodes are doing if the watch runs, and how many senders are known.
fn around(c: &Connection, day: i64, t: i64) -> Result<(Tally, Option<State>, Known)> {
    let tally = db::get::<BTreeMap<i64, Tally>>(c, TALLY)?
        .and_then(|days| days.get(&day).copied())
        .unwrap_or_default();
    let state = db::get::<State>(c, STATE)?.filter(|s| t - s.at <= STATE_MS);
    Ok((tally, state, Known::load(c)?))
}
/// What was done about the pushed buys on `day`.
pub fn buys(c: &Connection, day: i64) -> Result<Buys> {
    let days = db::get::<BTreeMap<i64, Buys>>(c, BUYS)?;
    Ok(days
        .and_then(|mut days| days.remove(&day))
        .unwrap_or_default())
}

/// Of several nodes, how often each was the first to push. Only since this run began: in an
/// earlier one the numbers may have stood for other nodes.
fn first(state: &State, all: &[Sight]) -> String {
    let mut counts = vec![0; state.lines.len()];
    let pushed = all
        .iter()
        .filter(|s| s.pushed.is_some_and(|at| at >= state.since));
    for node in pushed.filter_map(|s| s.node) {
        if let Some(n) = counts.get_mut(node) {
            *n += 1;
        }
    }
    let sum = counts.iter().sum::<usize>();
    if counts.len() < 2 || sum == 0 {
        return String::new();
    }
    let each = state.lines.iter().zip(counts);
    let each = each.map(|(line, n)| format!("{} {n} 笔{}", line.host, share(n, sum)));
    format!(
        "跟单对象的成交，先推到的节点：{}\n",
        each.collect::<Vec<_>>().join("，")
    )
}
/// The hosts of the nodes that the program has for the watch: none where `AHEAD_WSS` is not
/// set. What is turned on then has nothing to listen to.
pub fn nodes(c: &Connection) -> Result<Vec<String>> {
    Ok(db::get(c, NODES)?.unwrap_or_default())
}
/// What the summaries of the settings add where the watch is on and has no node.
pub fn lacks_nodes(c: &Connection) -> Result<&'static str> {
    Ok(match nodes(c)?.is_empty() {
        true => "，但没配置 AHEAD_WSS，没有在运行",
        false => "",
    })
}
/// The early orders that have no result yet: how many have not been sent, and how many
/// have. Only a live order is ever sent.
pub fn open_orders(c: &Connection) -> Result<(i64, i64)> {
    let mut q = c.prepare_cached(
        "SELECT count(*) FILTER(WHERE NOT sent),count(*) FILTER(WHERE sent) FROM
           (SELECT EXISTS(SELECT 1 FROM kv WHERE key='transmit:'||hash) AS sent FROM intents
            WHERE status IN ('UNKNOWN','PENDING') AND source>'ahead:' AND source<'ahead;')",
    )?;
    Ok(q.query_row([], |r| Ok((r.get(0)?, r.get(1)?)))?)
}
/// What is said of the watch where it is turned on and no node is set for it. It never
/// falls back on the nodes that the bot works with: some of those bill every message.
pub const UNSET: &str = "没有配置 AHEAD_WSS（提前看专用的节点），所以没有在记录，也不会提前下单。\
    不会自动改用 BSC_WSS，免得耗尽按量计费的额度。\
    在服务器上执行 sudo bash live.sh ahead-nodes 设置，再执行 sudo bash live.sh start 生效";

/// What the watch asks of its nodes, for who chooses them. Measured on a public node: some
/// 97 transactions a second, and 20 to 40 fills of the venue.
pub const COSTS: &str = "节点推送的是全网的待打包交易和平台所有人的成交日志，\
    每个节点一天一千多万条、约 30 GB 入站流量（公开节点上量的）。\
    节点按量计费的话，几小时到一天就可能用完一个月的额度，所以只用免费的、或者包月不限量的节点；\
    服务器按流量计费的话也会多出这一部分。";

/// How many accounts the page lists.
const SHOWN: usize = 8;
/// How many reasons for making no order it lists.
const REASONS: usize = 6;
/// How many orders whose transaction did not settle it lists.
const SHOWN_LOST: usize = 5;

/// The lines on the orders made for pushed buys, and on the pushed buys that none was
/// made for. Nothing while this is off and the day has none of either.
fn bought(day: &Buys, on: bool) -> String {
    if !on && day.is_empty() {
        return String::new();
    }
    let mut text = match on {
        true => "【提前下单】开。发 /aheadbuy off 关掉\n".to_owned(),
        false => "【提前下单】关。发 /aheadbuy on 打开\n".to_owned(),
    };
    let left: u64 = day.left.values().sum();
    text += &format!(
        "推送里跟单对象的买入：下了单 {} 笔，没下单 {left} 笔",
        day.made
    );
    if left > 0 {
        let mut why = day.left.iter().collect::<Vec<_>>();
        why.sort_by_key(|(why, n)| (std::cmp::Reverse(**n), *why));
        let shown = why.iter().take(REASONS);
        let listed = shown.map(|(why, n)| format!("{why} {n} 笔"));
        text += &format!("（{}", listed.collect::<Vec<_>>().join("、"));
        if why.len() > REASONS {
            let rest: u64 = why.iter().skip(REASONS).map(|(_, n)| **n).sum();
            text += &format!("、其他原因 {rest} 笔");
        }
        text += "）";
    }
    text += "\n";
    if day.unsettled > 0 {
        text += &format!(
            "下了单、但依据的交易没有上链（或一直查不出来）：{} 笔。一天满 {UNSETTLED_MOST} 笔自动关闭提前下单\n",
            day.unsettled
        );
    }
    text
}

/// What came of the early orders of `day`, with each whose transaction did not settle.
fn outcomes(c: &Connection, day: i64, t: i64) -> Result<String> {
    use crate::units::short;
    let mut q = c.prepare_cached(
        "SELECT d.intent,EXISTS(SELECT 1 FROM alerts a WHERE a.id='unsettled:'||d.id)
         FROM decisions d WHERE d.id>'ahead:' AND d.id<'ahead;' AND d.decided_ms>=?1
         AND d.decided_ms<?2 AND d.intent IS NOT NULL ORDER BY d.decided_ms DESC",
    )?;
    let from = day * 86_400_000 - 28_800_000;
    let rows = q.query_map([from, from + 86_400_000], |r| {
        Ok((r.get::<_, String>(0)?, r.get::<_, bool>(1)?))
    })?;
    let (mut filled, mut open, mut nothing) = (0, 0, 0);
    let (mut cash, mut lost) = (ZERO, vec![]);
    for row in rows.collect::<rusqlite::Result<Vec<_>>>()? {
        let Some(order) = Intent::by_hash(c, &row.0)? else {
            continue;
        };
        *match (order.status.open(), order.filled.qty > ZERO) {
            (true, _) => &mut open,
            (false, true) => &mut filled,
            (false, false) => &mut nothing,
        } += 1;
        cash = cash.plus(order.filled.cash)?;
        if row.1 {
            lost.push(order);
        }
    }
    if filled + open + nothing == 0 {
        return Ok(String::new());
    }
    let mut text = format!("其中买上 {filled} 笔，没买上 {nothing} 笔");
    if open > 0 {
        text += &format!("，等结果 {open} 笔");
    }
    text += &format!("，共花 {} U\n", short(cash));
    for order in lost.iter().take(SHOWN_LOST) {
        text += &format!(
            "⚠️ 依据没有上链：{} 市场 {} 买{}，{}，{}\n",
            crate::monitor::display_name(c, &order.leader)?,
            order.market,
            order.dir.cn(),
            result(order),
            closes(c, &order.market, t)?
        );
    }
    if lost.len() > SHOWN_LOST {
        text += &format!(
            "另有 {} 笔依据没有上链的没有列出\n",
            lost.len() - SHOWN_LOST
        );
    }
    let holds = |x: &Intent| x.filled.qty > ZERO || x.status.open();
    if lost.iter().any(holds) {
        text += &format!("{BY_HAND}\n");
    }
    Ok(text)
}

/// The page of `/ahead`: what the watch saw on the day that `arg` names. `copied` are the
/// accounts that are followed now.
pub fn page(
    c: &Connection,
    on: bool,
    copied: &BTreeSet<String>,
    arg: &str,
    t: i64,
) -> Result<String> {
    let Some((day, title)) = day_of(arg, t) else {
        return Ok("看不懂这个日期。用法：/ahead、/ahead 昨天 或 /ahead 2027-01-02".into());
    };
    let all = sights(c, day)?;
    let buying = Risk::buys_ahead(c)?;
    let mut text = format!("提前看 · {title}\n");
    text += match buying {
        false => "只记录，不下单。",
        true => "提前下单开着：推送里有跟单对象的买入时，不等它上链就下单。",
    };
    text += "平台把成交发上链之前，节点有时会先把那笔交易推过来。\
        这里记的是：跟单对象的成交有多少能提前看到、早多久、两个时刻的盘口差多少。\n\n";
    let (tally, state, known) = around(c, day, t)?;
    text += &match (on, &state) {
        (true, Some(s)) if s.lines.is_empty() => format!("【开关】开，但{UNSET}\n"),
        (true, Some(s)) => format!("【开关】开，{} 起在记录\n", clock(s.since)),
        (true, None) => "【开关】开，但记录没有在运行（机器人没启动，或刚打开还没连上）\n".into(),
        (false, _) => "【开关】关。发 /ahead on 打开\n".into(),
    };
    if let Some(s) = state.filter(|s| on && !s.lines.is_empty()) {
        let lines = s.lines.iter().map(|l| format!("{}：{}", l.host, l.state));
        text += &format!("【节点】{}\n", lines.collect::<Vec<_>>().join("；"));
        text += &first(&s, &all);
    }
    if tally.pushed > 0 {
        text += &format!(
            "【平台的结算交易】提前推送 {} 笔，成交 {} 笔，{} 秒内没成交 {} 笔",
            tally.pushed,
            tally.settled,
            LOST_MS / 1000,
            tally.lost
        );
        if tally.blind > 0 {
            text += &format!(
                "，没法判断 {} 笔（那段时间节点的成交日志断了或落后）",
                tally.blind
            );
        }
        if tally.dropped > 0 {
            text += &format!("，来不及看 {} 笔", tally.dropped);
        }
        text += &format!("；已认出平台的发送地址 {} 个\n", known.senders.len());
    }
    let ignored = [
        (tally.forged, "签名和发送地址对不上"),
        (tally.stale, "交易编号已经用过"),
        (tally.strange, "陌生地址发来、一直没成交"),
    ];
    let ignored = ignored.iter().filter(|(n, _)| *n > 0);
    let ignored = ignored.map(|(n, why)| format!("{why} {n} 笔"));
    let ignored = ignored.collect::<Vec<_>>();
    if !ignored.is_empty() {
        text += &format!("没有采用的推送：{}\n", ignored.join("、"));
    }
    text += &bought(&buys(c, day)?, buying);
    text += &outcomes(c, day, t)?;
    let stopped = db::get::<(i64, String)>(c, STOPPED)?.filter(|_| !buying);
    if let Some((at, why)) = stopped {
        let at = crate::units::bjt(at);
        text += &format!(
            "提前下单是机器人自己关的（{}）：{why}\n",
            at.get(5..16).unwrap_or(&at)
        );
    }
    if all.is_empty() {
        text += "\n这一天没有记到跟单对象的成交。";
        if on {
            text += "打开后要等对方有成交才有记录。";
        }
        return Ok(text);
    }
    let mut n = Counted::default();
    let mut each = BTreeMap::<&str, Counted>::new();
    for s in &all {
        let filled = filled(c, s)?;
        n.add(s, filled);
        each.entry(s.wallet.as_str()).or_default().add(s, filled);
    }
    text += &format!(
        "\n【跟单对象的成交】{} 笔（买 {}，卖 {}）\n",
        n.all(),
        n.buys,
        n.sales
    );
    let ahead = n.leads.len();
    text += &format!("提前看到 {ahead} 笔{}", share(ahead, n.all()));
    if let Some((low, mid, high)) = quartiles(&mut n.leads.clone()) {
        text += &format!(
            "，比机器人收到这笔成交早 {}（中位数，一半在 {}–{}）",
            seconds(mid),
            hundredths(low),
            seconds(high)
        );
    }
    text += "\n";
    if let Some((_, mid, _)) = quartiles(&mut n.handed.clone()) {
        text += &format!("比机器人开始判断这笔成交早 {}（中位数）\n", seconds(mid));
    }
    // A block's own time is when it was made. It takes a while to reach a node.
    if let Some((_, mid, _)) = quartiles(&mut n.blocks.clone()) {
        text += &match mid >= 0 {
            true => format!(
                "推送到达时，离这笔成交所在区块的出块时间还有 {}（中位数）\n",
                seconds(mid)
            ),
            false => format!(
                "推送到达时，这笔成交所在的区块已经出块 {}（中位数），只是区块还没传到节点\n",
                seconds(-mid)
            ),
        };
    }
    if ahead > 0 {
        text += &format!(
            "提前看到的里面，发送地址当时已经认出的 {} 笔{}\n",
            n.known,
            share(n.known, ahead)
        );
    }
    text += &format!(
        "推送得比成交还晚 {} 笔；一直没推送 {} 笔；推送了但没成交 {} 笔（{} 秒内没有成交日志，账本里也没有）\n",
        n.late,
        n.unpushed,
        n.lost,
        LOST_MS / 1000
    );
    if n.untimed > 0 {
        text += &format!(
            "另有 {} 笔推送过、也成交了，但当时链上数据来得晚，算不出早多久\n",
            n.untimed
        );
    }
    text += &format!(
        "推送的内容和链上成交一致 {} 笔，不一致 {} 笔\n",
        n.same, n.differs
    );
    let judged = n.both + n.only_then + n.only_later + n.neither;
    if judged > 0 {
        text += &format!("\n【买入时的盘口】提前看到、两个时刻都有盘口的买入 {judged} 笔\n");
        text += &format!(
            "提前看到时限价内够买、到机器人收到成交时已经不够：{} 笔{}\n",
            n.only_then,
            share(n.only_then, judged)
        );
        text += &format!(
            "两个时刻都够买：{} 笔；都不够：{} 笔；后来才够：{} 笔\n",
            n.both, n.neither, n.only_later
        );
        if n.dearer.len() + n.cheaper + n.level > 0 {
            text += &format!("卖一价：后一个时刻变贵 {} 笔", n.dearer.len());
            if let Some((_, mid, _)) = quartiles(&mut n.dearer.clone()) {
                text += &format!("（中位数贵 {}）", price(Amount(mid as u128 * ONE.0 / 1000)));
            }
            text += &format!("，没变 {} 笔，变便宜 {} 笔\n", n.level, n.cheaper);
        }
        text += "“够买”按这笔成交的价格加上现在的追价算限价，限价内的卖单够一笔最小订单就算。\n";
    }
    let mut each = each.into_iter().collect::<Vec<_>>();
    each.sort_by_key(|(wallet, n)| (!copied.contains(*wallet), std::cmp::Reverse(n.all())));
    text += "\n按账号：\n";
    for (wallet, n) in each.iter().take(SHOWN) {
        let name = crate::monitor::display_name(c, wallet)?;
        let role = match copied.contains(*wallet) {
            true => "",
            false => "（仅观察）",
        };
        text += &format!(
            "{name}{role}：{} 笔，提前看到 {} 笔",
            n.all(),
            n.leads.len()
        );
        if let Some((_, mid, _)) = quartiles(&mut n.leads.clone()) {
            text += &format!("，早 {}", seconds(mid));
        }
        if n.only_then > 0 {
            text += &format!("；{} 笔买入只有提前时够买", n.only_then);
        }
        text += "\n";
    }
    if each.len() > SHOWN {
        text += &format!("另有 {} 个账号没有列出。\n", each.len() - SHOWN);
    }
    text += "\n发 /ahead 昨天 或 /ahead YYYY-MM-DD 看别的日子，/ahead off 关掉记录。";
    Ok(text)
}

#[cfg(test)]
pub(crate) mod tests;
