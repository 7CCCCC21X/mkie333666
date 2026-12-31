//! Gas that funding wallets hand out.
//!
//! A new wallet needs BNB before it can move anything, and the wallet that sends it is a
//! tie to that wallet's owner. BNB moves without a log, so the scan of USDT logs never
//! sees it. Every few seconds the number of transactions each funding wallet has sent is
//! compared with the one of the last look. New ones are found by halving the blocks in
//! between and read from their blocks. A plain transfer of BNB to a wallet that is no
//! contract makes its receiver an address under review. What that receiver has paid in
//! USDT since, in blocks the scan has already passed, is read here as well. The scan sees
//! everything later, because the receiver is then one of the addresses it asks for.
//!
//! The look runs beside the scan and never in its way: it has a loop of its own, and it
//! holds the ledger only for the one step that stores what it found. That step checks that
//! the scan still stands at the block the receivers' transfers were read up to. If the scan
//! has moved on, the blocks it passed meanwhile are read as well and the step is tried
//! again, so that no block falls between the two.
//!
//! What a look cannot read is tried again with the next one. A wallet's transactions that
//! stay out of reach are told as such and passed over: nodes keep the state of only the
//! last hundred or so blocks.
//!
//! A wallet whose owner lets a contract act in its name (EIP-7702) is a wallet all the same:
//! its key moves what it holds as before. An earlier version took such a wallet for a
//! contract, and what counts as a contract links nothing again. So with every start, the
//! addresses that count as contracts are read once more, a few with each look.
//!
//! Not seen: gas a contract hands on, gas for an address that pays USDT in the very block
//! it got the gas in, a second wallet in a row that only passes gas on, and what the
//! contract a wallet lends its name to pays out of it inside somebody else's transaction.
use super::{
    Network,
    chain::{Head, height, parse_header},
    http::ReadClients,
};
use crate::{
    config::{Config, USDT, Watchlist},
    db,
    monitor::{BNB, Graph, Tracker},
    protocol::{TRANSFER, Transfer, scalar, topic_address},
    units::{Amount, ZERO, address, hex, hex_height, now},
};
use anyhow::{Context, Result, ensure};
use futures_util::{StreamExt, TryStreamExt, stream};
use rusqlite::Connection;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet, btree_map::Entry},
    ops::Bound,
    time::Duration,
};
use tokio::time::{sleep, timeout};

/// Key: what each funding wallet had sent when it was last looked at.
pub const SEEN: &str = "gas_seen";
/// The name of the look among the data sources.
pub const SOURCE: &str = "资金钱包 Gas";
/// From the start of one look to the start of the next. A look costs one small request per
/// funding wallet, and the receiver of gas needs a moment before it pays anything.
const EVERY: Duration = Duration::from_secs(15);
/// How far back a wallet's count of transactions is asked for. Nodes keep the state of
/// about the last 128 blocks.
pub(super) const SERVED_STATE: u64 = 100;
/// No look while the scan is further than this behind the newest block, as after a stop:
/// the nodes no longer have the state of the block it stands at.
pub(super) const NEAR: u64 = 40;
/// A wallet that has sent more than this between two looks is not read transaction by
/// transaction: it is an exchange's or a program's. What it sent before the blocks that the
/// nodes still have the state of is left out of the count: the bot was stopped then, or the
/// scan far behind, and that says nothing of the wallet.
pub(super) const MOST_NEW: u64 = 8;
/// Nor is one read further that has had this many transactions read within the hour. Each
/// costs some ten requests, and the nodes are the ones that trading depends on.
pub(super) const MOST_HOURLY: u64 = 40;
/// After this many looks in a row that could not find a wallet's new transactions, they
/// are told as not found. By then their blocks are nearly out of reach.
pub(super) const TRIES: u32 = 3;
/// How often the step that stores a look reads on to where the scan has moved meanwhile.
const REACHES: usize = 6;
/// The longest one look may take.
const LOOK: Duration = Duration::from_secs(20);
/// The longest finding one wallet's new transactions may take.
const FIND: Duration = Duration::from_secs(8);
/// How many of the addresses that count as contracts are read again with one look.
pub(super) const MARKS: usize = 16;
const HOUR_MS: i64 = 3_600_000;
const COUNTS: &str = "节点返回的交易计数前后矛盾";
const MISSING: &str = "节点返回的区块里没有预期的交易";

/// A funding wallet at its last look.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Seen {
    /// The transactions it had sent by the end of `block`.
    pub nonce: u64,
    pub block: u64,
    /// Looks in a row that could not find what it has sent since.
    #[serde(default)]
    pub misses: u32,
    /// The hour of the chain's clock that `read` counts in.
    #[serde(default)]
    pub hour: i64,
    /// How many of its transactions were read in that hour.
    #[serde(default)]
    pub read: u64,
}
pub type Cursor = BTreeMap<String, Seen>;

/// What one wallet has sent since its last look.
#[derive(Default)]
struct Sent {
    /// Transactions from before the blocks the nodes still have the state of.
    older: u64,
    /// The others were too many to read one by one. Then nothing was read.
    many: bool,
    /// The gas it handed out, with how many transactions each receiver had sent before.
    gas: Vec<(Transfer, Option<u64>)>,
    /// USDT the receivers have paid since, in blocks the scan has passed.
    late: Vec<Transfer>,
    /// Whose USDT was read for that, see [`Look::read`].
    read: BTreeMap<String, usize>,
    /// Addresses they paid that are contracts, see [`Look::contracts`].
    contracts: BTreeSet<String>,
}

/// What a look has read, before any of it is stored.
pub(super) struct Look {
    /// The scan's checkpoint when the look began. The wallets were counted at its block.
    head: Head,
    /// Where each wallet stands after this look.
    next: Cursor,
    gas: Vec<(Transfer, Option<u64>)>,
    late: Vec<Transfer>,
    /// The addresses whose USDT was read here because the scan did not ask for them, each
    /// with how many transfers lie between it and the gas.
    read: BTreeMap<String, usize>,
    /// Those of them that are contracts. What a contract pays on is nobody's own doing,
    /// and nothing is followed through one.
    contracts: BTreeSet<String>,
    /// The block that reading has reached. The scan takes over from the one after it.
    reach: Head,
    /// Wallets with transactions that were not read: how many, and the count after them.
    unseen: Vec<(String, u64, u64)>,
    /// Wallets that send too much to read, with how many transactions.
    busy: Vec<(String, u64)>,
    /// The graph the look began with: who was known then.
    graph: Graph,
}
impl Look {
    /// Stores the look in one step. If the scan has moved on since the receivers' transfers
    /// were read, nothing is stored: the look comes back with the scan's checkpoint, to be
    /// read up to.
    fn apply(self, c: &Connection, w: &Watchlist, cfg: &Config) -> Result<Option<(Self, Head)>> {
        ensure!(!db::flag(c, "reorg")?, "链重组停机中");
        let head = db::get::<Head>(c, "head")?.context("账本没有检查点")?;
        ensure!(head.height >= self.head.height, "检查点已回退");
        if !self.read.is_empty() && head != self.reach {
            ensure!(head.height > self.reach.height, "检查点已被其他事务更新");
            return Ok(Some((self, head)));
        }
        db::put(c, SEEN, &self.next)?;
        if self.gas.is_empty() && self.unseen.is_empty() && self.busy.is_empty() {
            return Ok(None);
        }
        let mut graph = Graph::load(c, w)?;
        let tracker = Tracker::new(w, cfg);
        graph.found_contracts(c, self.contracts.iter().cloned(), self.head.time)?;
        let mut events: Vec<Transfer> = self.gas.iter().map(|(hop, _)| hop.clone()).collect();
        events.extend(self.late.iter().cloned());
        // A wallet that pays out to many addresses at once is public, gas or not.
        tracker.classify_batch(c, &mut graph, &events)?;
        for (hop, before) in &self.gas {
            tracker.gas(c, &mut graph, hop, *before)?;
        }
        for paid in &self.late {
            tracker.late(c, &mut graph, paid)?;
        }
        for (a, count, nonce) in &self.unseen {
            graph.gas_unseen(c, a, *count, *nonce, self.head.time)?;
        }
        for (a, count) in &self.busy {
            graph.gas_busy(c, a, *count, self.head.time)?;
        }
        graph.save(c)?;
        Ok(None)
    }
}

/// The transaction as a transfer of BNB, if it is one and nothing else.
fn plain_transfer(t: &Value, block: &Head) -> Result<Option<Transfer>> {
    let (Some(from), Some(to)) = (t["from"].as_str(), t["to"].as_str()) else {
        // Without a receiver it creates a contract.
        return Ok(None);
    };
    if t["input"].as_str() != Some("0x") {
        return Ok(None);
    }
    let amount = Amount::from_hex(&scalar(&t["value"])?)?;
    if amount == ZERO {
        return Ok(None);
    }
    let tx = scalar(&t["hash"])?.to_ascii_lowercase();
    ensure!(hex(&tx, 32), "交易哈希错误");
    Ok(Some(Transfer {
        token: BNB.into(),
        from: address(from)?,
        to: address(to)?,
        amount,
        block: block.height,
        index: hex_height(&scalar(&t["transactionIndex"])?)?,
        tx,
        time: block.time,
    }))
}

/// Whether a block accounts for the `count` that a wallet's count of transactions went up
/// by in it, from `before`: with the wallet's `own` transactions there, and with what it
/// signed for a contract to act in its name (EIP-7702). Such a permission takes a number of
/// the count too, and whoever likes may send it. A block names who sent a transaction and
/// not who signed a permission in it, so one stands for the wallet's when it bears the very
/// number that is left over.
fn accounted(own: &[&Value], block: &[Value], before: u64, count: u64) -> Result<bool> {
    let sent = own.len() as u64;
    if sent >= count {
        return Ok(sent == count);
    }
    let number = |v: &Value| hex_height(&scalar(v)?);
    let mut open: BTreeSet<u64> = (before..before.saturating_add(count)).collect();
    for t in own {
        open.remove(&number(&t["nonce"])?);
    }
    let lists = block
        .iter()
        .filter_map(|t| t["authorizationList"].as_array());
    for permission in lists.flatten() {
        if let Ok(n) = number(&permission["nonce"]) {
            open.remove(&n);
        }
    }
    Ok(open.is_empty())
}

impl ReadClients {
    /// How many transactions `a` had sent by the end of block `n`.
    pub(super) async fn sent(&self, a: &str, n: u64) -> Result<u64> {
        let params = json!([address(a)?, height(n)]);
        hex_height(&scalar(
            &self.rpc("eth_getTransactionCount", params).await?,
        )?)
    }
    /// The blocks after `from.0` up to `to.0` in which the count of `a` went up, each with
    /// the count before it and by how much. `from.1` and `to.1` are its counts at both ends.
    async fn sent_in(
        &self,
        a: &str,
        from: (u64, u64),
        to: (u64, u64),
    ) -> Result<Vec<(u64, u64, u64)>> {
        let mut found = vec![];
        let mut open = vec![(from, to)];
        while let Some(((low, before), (high, after))) = open.pop() {
            ensure!(low < high && before <= after, COUNTS);
            if before == after {
                continue;
            }
            if high == low + 1 {
                found.push((high, before, after - before));
                continue;
            }
            let middle = low + (high - low) / 2;
            let at = self.sent(a, middle).await?;
            ensure!(before <= at && at <= after, COUNTS);
            open.push(((middle, at), (high, after)));
            open.push(((low, before), (middle, at)));
        }
        found.sort_unstable();
        Ok(found)
    }
    /// Block `n` with its transactions. It is the block the node names at that height when
    /// asked for the header alone, as the scan asks.
    async fn block_of(&self, n: u64) -> Result<(Head, Vec<Value>)> {
        let mut block = self
            .rpc("eth_getBlockByNumber", json!([height(n), true]))
            .await?;
        let (head, _) = parse_header(&block)?;
        ensure!(
            head.height == n && self.header(n).await?.hash == head.hash,
            "区块头不一致"
        );
        let transactions = match block["transactions"].take() {
            Value::Array(rows) => rows,
            _ => anyhow::bail!("区块缺少交易列表"),
        };
        Ok((head, transactions))
    }
}

impl Network {
    /// Looks at the funding wallets every few seconds, beside the scan. A look that fails is
    /// a data source that is down. Nothing else waits for it.
    pub(super) async fn gas_loop(&self) -> Result<()> {
        // What counts as a contract is read again from the first address, with every start.
        let mut marks = Some(String::new());
        loop {
            let began = tokio::time::Instant::now();
            self.gas_look(&mut marks).await?;
            let rest = EVERY.saturating_sub(began.elapsed());
            sleep(rest.max(Duration::from_secs(1))).await;
        }
    }
    /// One look, and what it came to as the state of its data source. After a look that
    /// went well, some of the addresses that count as contracts are read again, on from
    /// `marks`. Reading them is in no hurry: what is cut short goes on with the next look.
    pub(super) async fn gas_look(&self, marks: &mut Option<String>) -> Result<()> {
        let mut state = match timeout(LOOK, self.gas_once()).await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(e)) => Err(format!("{e:#}")),
            Err(_) => Err("查询超时".to_owned()),
        };
        if state.is_ok()
            && let Ok(Err(e)) = timeout(FIND, self.marks_once(marks)).await
        {
            state = Err(format!("{e:#}"));
        }
        self.health_of(SOURCE, state).await
    }
    /// Reads again whether the next few addresses that count as contracts are contracts, on
    /// from the one after `after`, which is `None` once all have been read. One that is a
    /// wallet links again from then on.
    pub async fn marks_once(&self, after: &mut Option<String>) -> Result<()> {
        let Some(last) = after.clone() else {
            return Ok(());
        };
        let watch = self.watch.clone();
        let marked = self
            .db
            .run(move |c| {
                if db::flag(c, "reorg")? {
                    return Ok(None);
                }
                let graph = Graph::load(c, &watch)?;
                let rest = (Bound::Excluded(last), Bound::Unbounded);
                let next = graph.contracts.range(rest).take(MARKS).cloned();
                Ok(Some(next.collect::<Vec<String>>()))
            })
            .await?;
        let Some(marked) = marked else {
            return Ok(());
        };
        if marked.is_empty() {
            *after = None;
            return Ok(());
        }
        // The newest state: nodes no longer have that of a block far behind.
        let top = self.later.tip().await?.saturating_sub(self.cfg.blocks);
        for a in marked {
            // Nothing that is no address can have been read as a contract.
            if address(&a).is_ok() && !self.later.contract(&a, top).await? {
                let (watch, wallet) = (self.watch.clone(), a.clone());
                self.db
                    .atomic(move |c| {
                        let mut graph = Graph::load(c, &watch)?;
                        if !db::flag(c, "reorg")? && graph.found_wallet(c, &wallet, now())? {
                            graph.save(c)?;
                        }
                        Ok(())
                    })
                    .await?;
            }
            // Only now: a step that is cut short reads this address again.
            *after = Some(a);
        }
        Ok(())
    }
    /// Looks at what the funding wallets have sent since the last look, up to the block the
    /// confirmed scan has reached, and stores what it finds.
    pub async fn gas_once(&self) -> Result<()> {
        match self.gas_find().await? {
            Some(look) => self.gas_store(look).await,
            None => Ok(()),
        }
    }
    /// Reads what there is to store, if anything. Nothing is written.
    pub(super) async fn gas_find(&self) -> Result<Option<Look>> {
        let watch = self.watch.clone();
        let read = self
            .db
            .run(move |c| {
                if db::flag(c, "reorg")? {
                    return Ok(None);
                }
                let Some(head) = db::get::<Head>(c, "head")? else {
                    return Ok(None);
                };
                let graph = Graph::load(c, &watch)?;
                let cursor = db::get::<Cursor>(c, SEEN)?.unwrap_or_default();
                Ok(Some((head, graph, cursor)))
            })
            .await?;
        let Some((head, graph, cursor)) = read else {
            return Ok(None);
        };
        let sources = graph.gas_sources(&self.watch);
        if sources.is_empty() && cursor.is_empty() {
            return Ok(None);
        }
        let top = head.height;
        if self.later.tip().await?.saturating_sub(top) > NEAR {
            return Ok(None);
        }
        let counts: BTreeMap<String, u64> = stream::iter(sources)
            .map(|a| async move {
                let sent = self.later.sent(&a, top).await?;
                Ok::<_, anyhow::Error>((a, sent))
            })
            .buffer_unordered(6)
            .try_collect()
            .await?;
        let tracked = graph.addresses(&self.watch);
        let hour = head.time.div_euclid(HOUR_MS);
        let mut look = Look {
            reach: head.clone(),
            head,
            next: Cursor::new(),
            gas: vec![],
            late: vec![],
            read: BTreeMap::new(),
            contracts: BTreeSet::new(),
            unseen: vec![],
            busy: vec![],
            graph,
        };
        for (a, &sent) in &counts {
            let Some(old) = cursor.get(a) else {
                // The first look takes the wallet as it stands. What it sent before is not
                // looked up.
                let first = Seen {
                    nonce: sent,
                    block: top,
                    hour,
                    ..Seen::default()
                };
                look.next.insert(a.clone(), first);
                continue;
            };
            if old.block >= top {
                look.next.insert(a.clone(), old.clone());
                continue;
            }
            // Read so far in this hour.
            let spent = if old.hour == hour { old.read } else { 0 };
            let at = |nonce, block, misses, read| Seen {
                nonce,
                block,
                misses,
                hour,
                read,
            };
            if sent <= old.nonce {
                look.next.insert(a.clone(), at(sent, top, 0, spent));
                continue;
            }
            let new = sent - old.nonce;
            let found = self.sent_since(a, old, (sent, spent), top, &look.graph, &tracked);
            let found = timeout(FIND, found).await;
            match found.unwrap_or_else(|_| Err(anyhow::anyhow!("查询超时"))) {
                Ok(found) => {
                    if found.older > 0 {
                        let after = old.nonce + found.older;
                        look.unseen.push((a.clone(), found.older, after));
                    }
                    // What was out of reach cost no request, and counts as nothing read.
                    let new = new - found.older;
                    if found.many {
                        look.busy.push((a.clone(), new));
                    }
                    look.gas.extend(found.gas);
                    look.late.extend(found.late);
                    look.contracts.extend(found.contracts);
                    for (a, depth) in found.read {
                        let known = look.read.entry(a).or_insert(depth);
                        *known = depth.min(*known);
                    }
                    look.next.insert(a.clone(), at(sent, top, 0, spent + new));
                }
                Err(e) if old.misses + 1 < TRIES => {
                    eprintln!("{SOURCE}：{a} 的新交易暂时没查到，稍后再查：{e:#}");
                    let again = at(old.nonce, old.block, old.misses + 1, spent);
                    look.next.insert(a.clone(), again);
                }
                Err(e) => {
                    eprintln!("{SOURCE}：{a} 的新交易没能查到，不再重试：{e:#}");
                    look.unseen.push((a.clone(), new, sent));
                    look.next.insert(a.clone(), at(sent, top, 0, spent));
                }
            }
        }
        if look.next == cursor {
            return Ok(None);
        }
        ensure!(
            self.later.header(top).await?.hash == look.head.hash,
            "核对期间区块头变化"
        );
        Ok(Some(look))
    }
    /// Stores a look. The receivers' transfers have been read up to the block the scan stood
    /// at when the look began. When the scan has passed further blocks by now, those are read
    /// first, as often as it takes to meet the scan where it stands.
    pub(super) async fn gas_store(&self, mut look: Look) -> Result<()> {
        for _ in 0..REACHES {
            let (watch, settings) = (self.watch.clone(), self.cfg.clone());
            let moved = self
                .db
                .atomic(move |c| look.apply(c, &watch, &settings))
                .await?;
            let Some((back, head)) = moved else {
                return Ok(());
            };
            look = back;
            let (after, graph) = (look.reach.height, &look.graph);
            let more = self
                .paid_since(
                    &mut look.read,
                    &mut look.contracts,
                    after,
                    head.height,
                    graph,
                )
                .await?;
            look.late.extend(more);
            look.reach = head;
        }
        // Nothing is stored. The next look reads it all again.
        anyhow::bail!("扫描前进得太快，这次查到的没能存下")
    }
    /// What `a` has sent since `old`, given that it has sent `sent.0` transactions by the end
    /// of block `top`, and that `sent.1` of its transactions were read within the hour.
    async fn sent_since(
        &self,
        a: &str,
        old: &Seen,
        sent: (u64, u64),
        top: u64,
        graph: &Graph,
        tracked: &BTreeSet<String>,
    ) -> Result<Sent> {
        let (sent, spent) = sent;
        let from = old.block.max(top.saturating_sub(SERVED_STATE));
        let at_from = if from == old.block {
            old.nonce
        } else {
            self.later.sent(a, from).await?
        };
        ensure!(old.nonce <= at_from && at_from <= sent, COUNTS);
        let mut found = Sent {
            older: at_from - old.nonce,
            ..Sent::default()
        };
        // Only what it sent in the blocks in reach was sent in the time of some looks.
        let new = sent - at_from;
        if new > MOST_NEW || spent + new > MOST_HOURLY {
            found.many = true;
            return Ok(found);
        }
        for (n, before, count) in self.later.sent_in(a, (from, at_from), (top, sent)).await? {
            let (block, transactions) = self.later.block_of(n).await?;
            let own: Vec<&Value> = transactions
                .iter()
                .filter(|t| {
                    t["from"]
                        .as_str()
                        .is_some_and(|x| x.eq_ignore_ascii_case(a))
                })
                .collect();
            ensure!(accounted(&own, &transactions, before, count)?, MISSING);
            for t in own {
                let Some(hop) = plain_transfer(t, &block)? else {
                    continue;
                };
                // An address the scan asks for already needs nothing read again.
                if !tracked.contains(&hop.to) {
                    if self.later.contract(&hop.to, top).await? {
                        continue;
                    }
                    let mut read = BTreeMap::from([(hop.to.clone(), 0)]);
                    let paid = self
                        .paid_since(&mut read, &mut found.contracts, n, top, graph)
                        .await?;
                    found.late.extend(paid);
                    for (a, depth) in read {
                        let known = found.read.entry(a).or_insert(depth);
                        *known = depth.min(*known);
                    }
                }
                let before = self.later.sent(&hop.to, n - 1).await.ok();
                found.gas.push((hop, before));
            }
        }
        Ok(found)
    }
    /// The USDT that the addresses in `read`, and whoever they paid, have sent in the blocks
    /// after `after` up to `top`, in the order of the chain. The scan has passed these
    /// blocks without asking for these addresses. `read` names each address with how many
    /// transfers lie between it and the gas, and takes up those that are paid here. An
    /// address that far from the gas that nothing it pays can be linked is not asked for.
    /// Nor is a contract, which `contracts` takes up: an exchange's or a pool's pays whoever
    /// comes next, and that is nobody the gas has to do with.
    async fn paid_since(
        &self,
        read: &mut BTreeMap<String, usize>,
        contracts: &mut BTreeSet<String>,
        after: u64,
        top: u64,
        graph: &Graph,
    ) -> Result<Vec<Transfer>> {
        let tracker = Tracker::new(&self.watch, &self.cfg);
        // The receiver of the gas holds a path of one hop. A path may grow while it is no
        // longer than `hops`.
        let far = self.cfg.hops;
        let mut found = BTreeMap::new();
        let mut frontier: BTreeSet<String> = read
            .iter()
            .filter(|(a, depth)| **depth < far && !contracts.contains(*a))
            .map(|(a, _)| a.clone())
            .collect();
        while !frontier.is_empty() {
            let senders: Vec<&String> = frontier.iter().collect();
            let mut next = BTreeSet::new();
            let mut start = after + 1;
            while start <= top {
                let end = (start + self.cfg.max_block_range.max(1) - 1).min(top);
                for chunk in senders.chunks(64) {
                    let keys: Vec<_> = chunk.iter().map(|a| topic_address(a)).collect();
                    let topics = json!([*TRANSFER, keys]);
                    for log in self.later.logs(start, end, json!(USDT), topics).await? {
                        ensure!(log.address.eq_ignore_ascii_case(USDT), "非 USDT 合约");
                        let mut test = log.clone();
                        test.block_timestamp = Some("0x0".into());
                        let paid = test.transfer()?;
                        ensure!(frontier.contains(&paid.from), "节点返回无关转账");
                        let depth = read[&paid.from] + 1;
                        if tracker.candidate_recipient(&paid, graph)
                            && read.get(&paid.to).is_none_or(|known| *known > depth)
                        {
                            read.insert(paid.to.clone(), depth);
                            if depth < far {
                                next.insert(paid.to);
                            }
                        }
                        found.insert(log.order()?, log);
                    }
                }
                start = end + 1;
            }
            ensure!(
                read.len() <= self.cfg.relay_max_candidates,
                "本次中转地址过多，请缩小范围"
            );
            frontier = BTreeSet::new();
            for a in next {
                if self.later.contract(&a, top).await? {
                    contracts.insert(a);
                } else {
                    frontier.insert(a);
                }
            }
        }
        let mut headers = BTreeMap::new();
        let mut paid = vec![];
        for ((block, _), mut log) in found {
            ensure!(block > after && block <= top, "节点返回越界日志");
            let header = match headers.entry(block) {
                Entry::Occupied(known) => known.into_mut(),
                Entry::Vacant(new) => new.insert(self.later.header(block).await?),
            };
            ensure!(
                !log.removed
                    && log
                        .block_hash
                        .as_ref()
                        .is_some_and(|hash| hash.eq_ignore_ascii_case(&header.hash)),
                "节点返回的日志与区块头不是同一个区块"
            );
            log.block_timestamp = Some(height((header.time / 1000) as u64));
            paid.push(log.transfer()?);
        }
        Ok(paid)
    }
}
