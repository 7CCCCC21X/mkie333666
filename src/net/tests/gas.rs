//! The look at what the funding wallets have sent, against a made-up chain as one node
//! tells it. Every address here is made up.
use super::*;
use crate::{
    follow,
    monitor::{BNB, FUNDING_MOVE, GAS_GIVEN, GAS_PAID, funders_change, funders_preview},
    net::gas::{Cursor, MARKS, MOST_HOURLY, MOST_NEW, NEAR, SEEN, SERVED_STATE, SOURCE, TRIES},
};

#[derive(Default)]
struct Chain {
    base: i64,
    tip: AtomicU64,
    /// Transactions by block, each with its sender, as the node gives them.
    sent: Mutex<Vec<(u64, String, Value)>>,
    /// What a wallet had sent before the first block.
    before: Mutex<BTreeMap<String, u64>>,
    logs: Mutex<Vec<Value>>,
    contracts: Mutex<BTreeSet<String>>,
    /// Wallets that let a contract's code run in their name (EIP-7702).
    delegated: Mutex<BTreeSet<String>>,
    /// Counts that went up without a transaction of the wallet, by block: as a permission
    /// does that the wallet signed for a contract to act in its name.
    bumps: Mutex<Vec<(u64, String)>>,
    profiles: Mutex<BTreeSet<String>>,
    /// Blocks that the node gives with their transactions as those of another chain: under
    /// another hash than the header alone has.
    other: Mutex<BTreeSet<u64>>,
    /// What the node refuses for now: a method, or "full" for a block with transactions.
    down: Mutex<BTreeSet<&'static str>>,
    /// A ledger whose checkpoint moves on by one block whenever logs are asked for.
    restless: Mutex<Option<rusqlite::Connection>>,
    /// Every question asked: the method, or "full" for a block with transactions.
    asked: Mutex<Vec<String>>,
    /// Whose transfers were asked for, as each such question named the senders.
    senders: Mutex<Vec<String>>,
    /// When each question came.
    came: Mutex<Vec<std::time::Instant>>,
}
impl Chain {
    /// How far the count of `a` has come with everything added so far.
    fn count(&self, a: &str) -> u64 {
        let before = self.before.lock().unwrap().get(a).copied().unwrap_or(0);
        let sent = self.sent.lock().unwrap();
        let own = sent.iter().filter(|(_, from, _)| from == a).count();
        let bumps = self.bumps.lock().unwrap();
        before + (own + bumps.iter().filter(|(_, wallet)| wallet == a).count()) as u64
    }
    /// A transaction of `from` in `block`.
    fn send(&self, block: u64, from: &str, to: Option<&str>, bnb: &str, input: &str) {
        let nonce = self.count(from);
        let mut sent = self.sent.lock().unwrap();
        let index = sent.len();
        let transaction = json!({
            "hash": keccak(format!("transaction {index}")),
            "from": from,
            "to": to,
            "value": format!("0x{:x}", amount(bnb).0),
            "input": input,
            "nonce": format!("0x{nonce:x}"),
            "transactionIndex": format!("0x{index:x}"),
        });
        sent.push((block, from.to_owned(), transaction));
    }
    /// A transaction of `sender` in `block` with the permission of `wallet` for a contract
    /// to act in its name (EIP-7702). The permission takes the next number of the wallet's
    /// count: the one after the transaction's own when the wallet sends it itself.
    fn permits(&self, block: u64, sender: &str, wallet: &str) {
        let number = self.count(wallet) + u64::from(sender == wallet);
        self.send(block, sender, Some(wallet), "0", "0x");
        let mut sent = self.sent.lock().unwrap();
        let transaction = &mut sent.last_mut().unwrap().2;
        transaction["type"] = json!("0x4");
        transaction["authorizationList"] = json!([{
            "chainId": "0x38", "address": made_up(0x7702), "nonce": format!("0x{number:x}"),
            "yParity": "0x0", "r": keccak("r"), "s": keccak("s"),
        }]);
        drop(sent);
        self.bumps.lock().unwrap().push((block, wallet.to_owned()));
    }
    fn pays(&self, block: u64, index: u64, from: &str, to: &str, usdt: &str) {
        self.pays_in(keccak(block.to_string()), block, index, from, to, usdt);
    }
    /// A payment in the block of that height which has the hash `hash`.
    fn pays_in(&self, hash: String, block: u64, index: u64, from: &str, to: &str, usdt: &str) {
        self.logs.lock().unwrap().push(json!({
            "blockNumber": format!("0x{block:x}"), "blockHash": hash,
            "logIndex": format!("0x{index:x}"), "transactionHash": keccak(format!("payment {index}")),
            "address": USDT, "topics": [*TRANSFER, topic_address(from), topic_address(to)],
            "data": format!("0x{:064x}", amount(usdt).0),
        }));
    }
    fn refuse(&self, what: &[&'static str]) {
        *self.down.lock().unwrap() = what.iter().copied().collect();
    }
    fn asked(&self, what: &str) -> usize {
        let asked = self.asked.lock().unwrap();
        asked.iter().filter(|a| a.as_str() == what).count()
    }
    /// Whether the transfers that `a` sent were ever asked for.
    fn asked_what_sent(&self, a: &str) -> bool {
        let senders = self.senders.lock().unwrap();
        senders
            .iter()
            .any(|named| named.contains(&topic_address(a)))
    }
    fn answer(&self, path: &str, v: &Value) -> (u16, Value) {
        if let Some((_, a)) = path.split_once("/v1/account/") {
            let a = a.split([' ', '?', '/']).next().unwrap_or_default();
            return if self
                .profiles
                .lock()
                .unwrap()
                .contains(&a.to_ascii_lowercase())
            {
                (200, json!({"data": {"address": a, "username": "newcomer"}}))
            } else {
                (404, Value::Null)
            };
        }
        let p = &v["params"];
        let method = v["method"].as_str().unwrap();
        let full = method == "eth_getBlockByNumber" && p[1] == json!(true);
        let what = if full { "full" } else { method };
        self.asked.lock().unwrap().push(what.to_owned());
        self.came.lock().unwrap().push(std::time::Instant::now());
        if self.down.lock().unwrap().contains(what) {
            let error = json!({"code": -32000, "message": "missing trie node"});
            return (200, json!({"jsonrpc": "2.0", "id": 1, "error": error}));
        }
        let number = |v: &Value| hex_height(v.as_str().unwrap()).unwrap();
        match method {
            "eth_blockNumber" => rpc(json!(format!("0x{:x}", self.tip.load(SeqCst)))),
            "eth_getBlockByNumber" => {
                let n = number(&p[0]);
                let mut header = block(n, self.base + 1000 * n as i64);
                if full {
                    if self.other.lock().unwrap().contains(&n) {
                        header["hash"] = json!(keccak("another chain"));
                    }
                    let sent = self.sent.lock().unwrap();
                    let here: Vec<&Value> = sent
                        .iter()
                        .filter(|(at, ..)| *at == n)
                        .map(|(.., t)| t)
                        .collect();
                    header["transactions"] = json!(here);
                }
                rpc(header)
            }
            "eth_getTransactionCount" => {
                let (a, n) = (p[0].as_str().unwrap(), number(&p[1]));
                let before = self.before.lock().unwrap().get(a).copied().unwrap_or(0);
                let sent = self.sent.lock().unwrap();
                let since = sent
                    .iter()
                    .filter(|(at, from, _)| *at <= n && from == a)
                    .count();
                let bumps = self.bumps.lock().unwrap();
                let bumps = bumps.iter().filter(|(at, wallet)| *at <= n && wallet == a);
                rpc(json!(format!(
                    "0x{:x}",
                    before + (since + bumps.count()) as u64
                )))
            }
            "eth_getLogs" => {
                if let Some(c) = self.restless.lock().unwrap().as_ref() {
                    let mut head = db::get::<Head>(c, "head").unwrap().unwrap();
                    head.height += 1;
                    head.hash = keccak(head.height.to_string());
                    db::put(c, "head", &head).unwrap();
                }
                let senders = p[0]["topics"][1].to_string();
                self.senders.lock().unwrap().push(senders);
                rpc(filter_logs(&p[0], &self.logs.lock().unwrap()))
            }
            "eth_call" => rpc(json!(format!("0x{:064x}", 0))),
            "eth_getCode" => {
                let a = p[0].as_str().unwrap();
                rpc(json!(if self.contracts.lock().unwrap().contains(a) {
                    "0x60806040".to_owned()
                } else if self.delegated.lock().unwrap().contains(a) {
                    // The mark of a wallet that lets this contract act in its name.
                    format!("0xEF0100{}", &made_up(0x7702)[2..])
                } else {
                    "0x".to_owned()
                }))
            }
            _ => panic!("unexpected RPC method {method}"),
        }
    }
}

/// A bot on that chain. Its scan moves when the test says so.
struct Watching {
    net: Network,
    c: rusqlite::Connection,
    w: Watchlist,
    chain: Arc<Chain>,
    /// A funding address of the watchlist, which had sent 30 transactions before.
    source: String,
    _node: Mock,
    _files: tempfile::TempDir,
}
impl Watching {
    /// Scanned up to block 100, and looked at once: the wallets are taken as they stand.
    async fn start() -> Result<Self> {
        let (cfg, w) = settings()?;
        // Blocks a second apart, the first 3600 of them within one hour of the clock.
        const HOUR: i64 = 3_600_000;
        let chain = Arc::new(Chain {
            base: (now() - 3 * HOUR).div_euclid(HOUR) * HOUR,
            ..Chain::default()
        });
        let node = chain.clone();
        let mock = Mock::start(move |path, v| node.answer(path, v)).await?;
        let files = tempfile::tempdir()?;
        let path = files.path().join("test.sqlite");
        let clients = ReadClients::local(mock.url.clone(), local_ws().await?.1)?;
        let net = Network::new(&path, cfg, w.clone(), clients, vec![])?;
        let source = w.funding_and_relay[0].clone();
        chain.before.lock().unwrap().insert(source.clone(), 30);
        let bot = Self {
            net,
            c: db::open(&path)?,
            w,
            chain,
            source,
            _node: mock,
            _files: files,
        };
        // Before the first scan there is nothing to look from.
        bot.net.gas_once().await?;
        assert_eq!(db::get::<Cursor>(&bot.c, SEEN)?, None);
        bot.scan(100).await?;
        bot.net.gas_once().await?;
        assert_eq!(bot.seen(&bot.source)?, at(30, 100, 0));
        assert_eq!(bot.cursor()?.len(), bot.w.funding_and_relay.len());
        assert!(bot.told()?.is_empty());
        Ok(bot)
    }
    /// The confirmed scan, up to `block`.
    async fn scan(&self, block: u64) -> Result<()> {
        let (cfg, _) = settings()?;
        self.chain.tip.store(block + cfg.blocks, SeqCst);
        while self.net.sync_once(12).await? {}
        assert_eq!(db::get::<Head>(&self.c, "head")?.unwrap().height, block);
        Ok(())
    }
    fn cursor(&self) -> Result<Cursor> {
        Ok(db::get(&self.c, SEEN)?.unwrap_or_default())
    }
    /// Where a wallet stands: its count of transactions, the block, and the failed tries.
    fn seen(&self, a: &str) -> Result<(u64, u64, u32)> {
        let seen = &self.cursor()?[a];
        Ok((seen.nonce, seen.block, seen.misses))
    }
    fn graph(&self) -> Result<Graph> {
        Graph::load(&self.c, &self.w)
    }
    /// The alerts about funding wallets, oldest first.
    fn told(&self) -> Result<Vec<String>> {
        let mut q = self
            .c
            .prepare("SELECT body FROM alerts WHERE kind=? ORDER BY rowid")?;
        let rows = q.query_map([FUNDING_MOVE], |r| r.get(0))?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }
}
fn at(nonce: u64, block: u64, misses: u32) -> (u64, u64, u32) {
    (nonce, block, misses)
}
fn made_up(i: u32) -> String {
    format!("0x{i:040x}")
}

/// The scan and the checks beside it can wait. Once the nodes refuse requests, those of all of
/// them come one at a time, and leave the rest to the orders.
#[tokio::test]
async fn the_scan_and_the_checks_beside_it_leave_room_once_nodes_refuse_requests() -> Result<()> {
    let b = Watching::start().await?;
    b.net
        .cache
        .write()
        .await
        .markets
        .insert("77".to_owned(), market()?);
    // Something for each of them to do.
    let fresh = made_up(0xf1);
    b.chain.send(105, &b.source, Some(&fresh), "0.004", "0x");
    b.net.http.refused();
    b.net.later.rpc("eth_blockNumber", json!([])).await?;
    for what in ["scan", "gas", "candidate", "shares"] {
        // The last request before is one of those that can wait, and so is the one after.
        let last = b.chain.came.lock().unwrap().pop().context("no request")?;
        *b.chain.came.lock().unwrap() = vec![last];
        match what {
            "scan" => b.scan(106).await?,
            "gas" => b.net.gas_once().await?,
            "candidate" => {
                assert!(b.graph()?.candidates.contains_key(&fresh));
                b.net.review_once().await?;
            }
            // This chain knows nothing of shares. How it is asked is what counts here.
            _ => assert!(b.net.positions_once().await.is_err()),
        }
        b.net.later.rpc("eth_blockNumber", json!([])).await?;
        let came = b.chain.came.lock().unwrap().clone();
        assert!(came.len() > 2, "{what} asked nothing");
        for (i, pair) in came.windows(2).enumerate() {
            let apart = pair[1] - pair[0];
            assert!(apart >= Duration::from_millis(100), "{what} {i}: {apart:?}");
        }
    }
    Ok(())
}

#[tokio::test]
async fn gas_for_a_new_wallet_is_found_with_what_that_wallet_has_paid_since() -> Result<()> {
    let b = Watching::start().await?;
    let (fresh, newcomer) = (made_up(0xf1), made_up(0xf2));
    let account = b.w.accounts[0].address.clone();
    // The funding wallet sends gas. Some blocks later its receiver pays into an account.
    b.chain.send(105, &b.source, Some(&fresh), "0.004", "0x");
    b.chain.pays(149, 1, &fresh, &account, "41250.5");
    b.scan(157).await?;
    // The scan of USDT logs alone sees the payment arrive and no more.
    assert!(b.graph()?.candidates.is_empty() && b.told()?.is_empty());
    b.net.gas_once().await?;
    let g = b.graph()?;
    let hop = &g.candidates[&fresh].path[0];
    assert_eq!(g.candidates[&fresh].reason, GAS_GIVEN);
    assert_eq!(
        (hop.token.as_str(), hop.block, hop.amount, hop.from.as_str()),
        (BNB, 105, amount("0.004"), b.source.as_str())
    );
    assert_eq!(hop.time, b.chain.base / 1000 * 1000 + 105_000);
    let told = b.told()?;
    assert_eq!(told.len(), 2, "{told:?}");
    assert!(
        told[0].contains("转出 0.004 BNB") && told[0].contains("是新地址"),
        "{}",
        told[0]
    );
    assert!(
        told[1].contains(&account)
            && told[1].contains("收到 41250.5 U，来自 0x")
            && told[1].contains("付款地址的 Gas 来自资金钱包"),
        "{}",
        told[1]
    );
    assert_eq!(b.seen(&b.source)?, at(31, 157, 0));
    // One block of transactions was read, and no state older than the last look.
    assert_eq!(b.chain.asked("full"), 1);
    // Another look finds nothing new and tells nothing twice.
    b.net.gas_once().await?;
    assert_eq!(b.told()?.len(), 2);
    assert_eq!(b.chain.asked("full"), 1);
    // From here on the scan asks for the receiver: what it pays next is linked there.
    b.chain.pays(165, 2, &fresh, &newcomer, "800");
    b.scan(170).await?;
    let g = b.graph()?;
    assert_eq!(g.candidates[&newcomer].reason, GAS_PAID);
    assert_eq!(g.candidates[&newcomer].path.len(), 2);
    // Once it is a Predict account, it is followed with a cap of its own on one order.
    let (cfg, _) = settings()?;
    let configured = follow::configured(&cfg, &b.w, false);
    follow::adopt(&b.c, &cfg, &b.w, &configured, now())?;
    follow::set_auto(&b.c, true, now())?;
    b.chain.profiles.lock().unwrap().insert(newcomer.clone());
    b.net.review_once().await?;
    let g = b.graph()?;
    assert_eq!(g.accounts[&newcomer].name, "newcomer");
    assert!(g.candidates.contains_key(&fresh));
    assert_eq!(follow::has(&b.c, &newcomer)?, Some(true));
    let rule = &crate::risk::wallet_rules(&b.c)?[&newcomer];
    assert_eq!(rule.max_order, Some(follow::GAS_TRIAL));
    let found: String = b.c.query_row(
        "SELECT body FROM alerts WHERE kind='新关联账号'",
        [],
        |r| r.get(0),
    )?;
    assert!(
        found.contains("BNB（Gas）") && found.contains("先按单笔上限 5 U 试跟"),
        "{found}"
    );
    Ok(())
}

#[tokio::test]
async fn a_payment_between_the_gas_and_the_look_to_a_new_wallet_is_linked_too() -> Result<()> {
    let b = Watching::start().await?;
    let (fresh, paid, onward, other) = (made_up(0xf1), made_up(0xf2), made_up(0xf3), made_up(0xf4));
    b.chain.send(103, &b.source, Some(&fresh), "0.01", "0x");
    // Before the look, in blocks the scan passes without asking for these wallets.
    b.chain.pays(110, 1, &fresh, &paid, "2000");
    b.chain.pays(112, 2, &paid, &onward, "1999");
    // A transfer of nothing, which anyone can make in the wallet's name, and one it received.
    b.chain.pays(111, 3, &fresh, &other, "0");
    b.chain.pays(111, 4, &other, &fresh, "500");
    b.scan(130).await?;
    assert!(b.graph()?.candidates.is_empty());
    b.net.gas_once().await?;
    let g = b.graph()?;
    assert_eq!(g.candidates[&fresh].reason, GAS_GIVEN);
    assert_eq!(g.candidates[&paid].reason, GAS_PAID);
    assert_eq!(g.candidates[&onward].path.len(), 3);
    assert!(!g.candidates.contains_key(&other));
    assert_eq!(g.candidates.len(), 3);
    assert_eq!(b.told()?.len(), 1);
    Ok(())
}

#[tokio::test]
async fn what_is_no_plain_transfer_to_a_wallet_is_no_gas() -> Result<()> {
    let b = Watching::start().await?;
    let (contract, stranger) = (made_up(0xc1), made_up(0xc2));
    b.chain.contracts.lock().unwrap().insert(contract.clone());
    let account = b.w.accounts[0].address.clone();
    // A token transfer, a new contract, BNB into a contract, nothing at all, BNB that comes
    // with a call, BNB for an account the bot knows, and BNB a stranger sends to the
    // funding wallet.
    b.chain.send(104, &b.source, Some(USDT), "0", "0xa9059cbb");
    b.chain.send(104, &b.source, None, "0", "0x6080");
    b.chain.send(105, &b.source, Some(&contract), "1", "0x");
    b.chain
        .send(105, &b.source, Some(&made_up(0xc3)), "0", "0x");
    b.chain
        .send(105, &b.source, Some(&made_up(0xc4)), "0.5", "0xabcdef");
    b.chain.send(106, &b.source, Some(&account), "0.01", "0x");
    b.chain.send(106, &stranger, Some(&b.source), "0.01", "0x");
    b.scan(110).await?;
    b.net.gas_once().await?;
    assert!(b.graph()?.candidates.is_empty() && b.told()?.is_empty());
    assert_eq!(b.seen(&b.source)?, at(36, 110, 0));
    Ok(())
}

#[tokio::test]
async fn transactions_a_look_cannot_read_are_tried_again_and_then_told_as_not_seen() -> Result<()> {
    let b = Watching::start().await?;
    let (fresh, later) = (made_up(0xf1), made_up(0xf2));
    b.chain.send(105, &b.source, Some(&fresh), "0.0025", "0x");
    b.scan(110).await?;
    // The node does not give the block. The wallet stays where it was, and the others move on.
    b.chain.refuse(&["full"]);
    let other = b.w.funding_and_relay[1].clone();
    for tried in 1..TRIES {
        b.net.gas_once().await?;
        assert_eq!(b.seen(&b.source)?, at(30, 100, tried));
        assert_eq!(b.seen(&other)?, at(0, 110, 0));
        assert!(b.told()?.is_empty() && b.graph()?.candidates.is_empty());
    }
    // After the last try it is told, and passed over.
    b.net.gas_once().await?;
    assert_eq!(b.seen(&b.source)?, at(31, 110, 0));
    let told = b.told()?;
    assert_eq!(told.len(), 1);
    assert!(
        told[0].contains("有 1 笔新交易，没能自动查看") && told[0].contains(&b.source),
        "{}",
        told[0]
    );
    assert!(b.graph()?.candidates.is_empty());
    // What was not read does not count as read within the hour.
    assert_eq!(b.cursor()?[&b.source].read, 0);
    // A try that works in between starts the count over.
    b.chain.send(112, &b.source, Some(&fresh), "0.0025", "0x");
    b.scan(115).await?;
    b.net.gas_once().await?;
    assert_eq!(b.seen(&b.source)?, at(31, 110, 1));
    b.chain.refuse(&[]);
    b.net.gas_once().await?;
    assert_eq!(b.seen(&b.source)?, at(32, 115, 0));
    assert!(b.graph()?.candidates.contains_key(&fresh));
    // The bot was away: two transactions from before the blocks the nodes still have the
    // state of, and one within them.
    let top = 115 + 3 * SERVED_STATE;
    b.chain
        .send(120, &b.source, Some(&made_up(0xf5)), "0.0025", "0x");
    b.chain
        .send(121, &b.source, Some(&made_up(0xf6)), "0.0025", "0x");
    b.chain
        .send(top - 5, &b.source, Some(&later), "0.0025", "0x");
    b.scan(top).await?;
    b.net.gas_once().await?;
    assert_eq!(b.seen(&b.source)?, at(35, top, 0));
    let g = b.graph()?;
    assert!(g.candidates.contains_key(&later) && !g.candidates.contains_key(&made_up(0xf5)));
    let told = b.told()?;
    assert!(
        told.iter()
            .any(|t| t.contains("有 2 笔新交易，没能自动查看")),
        "{told:?}"
    );
    Ok(())
}

#[tokio::test]
async fn what_a_wallet_sent_while_the_bot_was_away_is_not_taken_for_a_burst() -> Result<()> {
    let b = Watching::start().await?;
    let other = b.w.funding_and_relay[1].clone();
    // The bot was away for longer than the nodes keep the state of. One wallet sent more
    // in that time than is read in an hour, and one thing since. The other sent a little
    // in that time, and since then more than is read between two looks.
    let away = MOST_HOURLY + 4;
    for i in 0..away {
        let to = made_up(0x100 + i as u32);
        b.chain.send(102 + i, &b.source, Some(&to), "0.0025", "0x");
    }
    for i in 0..3 {
        let to = made_up(0x200 + i);
        b.chain
            .send(110 + u64::from(i), &other, Some(&to), "0.0025", "0x");
    }
    let top = 102 + away + 3 * SERVED_STATE;
    let (late, later) = (made_up(0xf1), made_up(0xf2));
    b.chain
        .send(top - 5, &b.source, Some(&late), "0.0025", "0x");
    for i in 0..=MOST_NEW {
        let to = made_up(0x300 + i as u32);
        b.chain
            .send(top - 20 + i, &other, Some(&to), "0.0025", "0x");
    }
    b.scan(top).await?;
    b.net.gas_once().await?;
    assert_eq!(b.seen(&b.source)?, at(30 + away + 1, top, 0));
    assert_eq!(b.seen(&other)?, at(3 + MOST_NEW + 1, top, 0));
    let told = b.told()?;
    let about = |a: &str, what: &str| {
        let said = told.iter().filter(|t| t.contains(a) && t.contains(what));
        said.count()
    };
    // What is out of reach is told as not read, however many there are, and is no burst.
    let unread = format!("有 {away} 笔新交易，没能自动查看");
    assert_eq!(about(&b.source, &unread), 1, "{told:?}");
    assert_eq!(about(&b.source, "太多"), 0, "{told:?}");
    // What is in reach is read as ever.
    let g = b.graph()?;
    assert!(g.candidates.contains_key(&late) && !g.candidates.contains_key(&made_up(0x100)));
    assert_eq!(about(&b.source, &late), 1, "{told:?}");
    // Only what is in reach makes a burst, and is told with its own number.
    assert_eq!(about(&other, "有 3 笔新交易，没能自动查看"), 1, "{told:?}");
    let burst = format!("发了 {} 笔交易，太多", MOST_NEW + 1);
    assert_eq!(about(&other, &burst), 1, "{told:?}");
    assert!(!g.candidates.contains_key(&made_up(0x300)));
    assert_eq!(told.len(), 4, "{told:?}");
    // None of what was out of reach counts as read within the hour: the wallet is read on.
    assert_eq!(b.cursor()?[&b.source].read, 1);
    assert_eq!(b.cursor()?[&other].read, MOST_NEW + 1);
    b.chain
        .send(top + 2, &b.source, Some(&later), "0.0025", "0x");
    b.scan(top + 4).await?;
    b.net.gas_once().await?;
    assert!(b.graph()?.candidates.contains_key(&later));
    assert_eq!(b.cursor()?[&b.source].read, 2);
    assert_eq!(b.told()?.len(), 5);
    Ok(())
}

#[tokio::test]
async fn a_wallet_that_sends_a_lot_is_not_read_transaction_by_transaction() -> Result<()> {
    let b = Watching::start().await?;
    for i in 0..=MOST_NEW as u32 {
        b.chain.send(
            102 + u64::from(i),
            &b.source,
            Some(&made_up(0x100 + i)),
            "0.0025",
            "0x",
        );
    }
    b.scan(120).await?;
    b.net.gas_once().await?;
    assert_eq!(b.seen(&b.source)?, at(30 + MOST_NEW + 1, 120, 0));
    assert_eq!(b.chain.asked("full"), 0);
    assert!(b.graph()?.candidates.is_empty());
    let told = b.told()?;
    assert_eq!(told.len(), 1);
    assert!(
        told[0].contains(&format!("发了 {} 笔交易，太多", MOST_NEW + 1)),
        "{}",
        told[0]
    );
    // Once more the same day: not told again.
    for i in 0..=MOST_NEW as u32 {
        b.chain.send(
            122 + u64::from(i),
            &b.source,
            Some(&made_up(0x200 + i)),
            "0.0025",
            "0x",
        );
    }
    b.scan(140).await?;
    b.net.gas_once().await?;
    assert_eq!(b.told()?.len(), 1);
    assert!(b.graph()?.candidates.is_empty());
    // As many as the limit are read, two of them in one block.
    for i in 0..MOST_NEW as u32 {
        let block = 141 + u64::from(i).max(1);
        b.chain
            .send(block, &b.source, Some(&made_up(0x300 + i)), "0.0025", "0x");
    }
    b.scan(150).await?;
    b.net.gas_once().await?;
    assert_eq!(b.graph()?.candidates.len(), MOST_NEW as usize);
    assert_eq!(b.told()?.len(), 1 + MOST_NEW as usize);
    Ok(())
}

#[tokio::test]
async fn a_look_that_fails_is_a_data_source_that_is_down_and_stores_nothing() -> Result<()> {
    let b = Watching::start().await?;
    let health = || db::get::<bool>(&b.c, &format!("health:{SOURCE}"));
    let fresh = made_up(0xf1);
    b.chain.send(105, &b.source, Some(&fresh), "0.0025", "0x");
    b.scan(110).await?;
    b.chain.refuse(&["eth_getTransactionCount"]);
    b.net.gas_look(&mut None).await?;
    assert_eq!(health()?, Some(false));
    let why = db::get::<String>(&b.c, &format!("why:{SOURCE}"))?.unwrap_or_default();
    assert!(why.contains("eth_getTransactionCount"), "{why}");
    assert_eq!(b.seen(&b.source)?, at(30, 100, 0));
    // When the node answers again, what was missed is found.
    b.chain.refuse(&[]);
    b.net.gas_look(&mut None).await?;
    assert_eq!(health()?, Some(true));
    assert!(b.graph()?.candidates.contains_key(&fresh));
    // While the chain is stopped for a reorganisation, nothing is looked at.
    db::put(&b.c, "reorg", &true)?;
    b.chain
        .send(112, &b.source, Some(&made_up(0xf2)), "0.0025", "0x");
    let asked = b.chain.asked("eth_getTransactionCount");
    b.net.gas_look(&mut None).await?;
    assert_eq!(b.chain.asked("eth_getTransactionCount"), asked);
    assert_eq!(health()?, Some(true));
    db::put(&b.c, "reorg", &false)?;
    // Nor while the scan is far behind the newest block, as after a stop: the nodes no
    // longer have the state of the block it stands at.
    b.chain.tip.store(110 + NEAR + 1, SeqCst);
    b.net.gas_look(&mut None).await?;
    assert_eq!(b.chain.asked("eth_getTransactionCount"), asked);
    b.chain.tip.store(110 + NEAR, SeqCst);
    b.net.gas_look(&mut None).await?;
    assert!(b.chain.asked("eth_getTransactionCount") > asked);
    Ok(())
}

#[tokio::test]
async fn what_the_receiver_pays_while_the_scan_moves_on_is_read_before_the_look_is_stored()
-> Result<()> {
    let b = Watching::start().await?;
    let (fresh, first, second, onward, third) = (
        made_up(0xf1),
        made_up(0xf2),
        made_up(0xf3),
        made_up(0xf4),
        made_up(0xf5),
    );
    b.chain.send(105, &b.source, Some(&fresh), "0.0025", "0x");
    b.chain.pays(108, 1, &fresh, &first, "300");
    b.scan(110).await?;
    let look = b.net.gas_find().await?.expect("gas to store");
    // Nothing is stored yet, and the scan passes blocks without asking for the receiver.
    assert!(b.graph()?.candidates.is_empty());
    assert_eq!(b.seen(&b.source)?, at(30, 100, 0));
    b.chain.pays(113, 2, &fresh, &second, "400");
    b.chain.pays(114, 3, &second, &onward, "399");
    b.scan(116).await?;
    assert!(b.graph()?.candidates.is_empty());
    b.net.gas_store(look).await?;
    let g = b.graph()?;
    assert_eq!(g.candidates[&first].reason, GAS_PAID);
    assert_eq!(g.candidates[&second].reason, GAS_PAID);
    assert_eq!(g.candidates[&onward].path.len(), 3);
    assert_eq!(b.seen(&b.source)?, at(31, 110, 0));
    // From here on the scan asks for the receiver itself.
    b.chain.pays(120, 4, &fresh, &third, "500");
    b.scan(125).await?;
    assert_eq!(b.graph()?.candidates[&third].reason, GAS_PAID);
    Ok(())
}

#[tokio::test]
async fn a_look_that_cannot_catch_up_with_the_scan_stores_nothing_and_is_done_again() -> Result<()>
{
    let b = Watching::start().await?;
    let (fresh, paid) = (made_up(0xf1), made_up(0xf2));
    b.chain.send(105, &b.source, Some(&fresh), "0.0025", "0x");
    b.chain.pays(108, 1, &fresh, &paid, "300");
    b.scan(110).await?;
    // The checkpoint moves whenever the receiver's transfers are read up to it.
    let ledger = db::open(b._files.path().join("test.sqlite"))?;
    *b.chain.restless.lock().unwrap() = Some(ledger);
    let failed = b.net.gas_once().await.unwrap_err();
    assert!(failed.to_string().contains("扫描前进得太快"), "{failed:#}");
    assert!(b.graph()?.candidates.is_empty() && b.told()?.is_empty());
    assert_eq!(b.seen(&b.source)?, at(30, 100, 0));
    // Once it stands still, the same look goes through.
    *b.chain.restless.lock().unwrap() = None;
    let head = db::get::<Head>(&b.c, "head")?.unwrap();
    b.scan(head.height + 2).await?;
    b.net.gas_once().await?;
    let g = b.graph()?;
    assert!(g.candidates.contains_key(&fresh) && g.candidates.contains_key(&paid));
    assert_eq!(b.told()?.len(), 1);
    // A checkpoint that went back, as after the chain was read anew, stores nothing either.
    b.chain.send(
        head.height + 3,
        &b.source,
        Some(&made_up(0xf3)),
        "0.0025",
        "0x",
    );
    b.scan(head.height + 6).await?;
    let look = b.net.gas_find().await?.expect("gas to store");
    let mut back = db::get::<Head>(&b.c, "head")?.unwrap();
    back.height -= 1;
    db::put(&b.c, "head", &back)?;
    let failed = b.net.gas_store(look).await.unwrap_err();
    assert!(failed.to_string().contains("检查点已回退"), "{failed:#}");
    assert!(!b.graph()?.candidates.contains_key(&made_up(0xf3)));
    Ok(())
}

#[tokio::test]
async fn a_wallet_whose_transactions_were_read_all_hour_is_left_alone_until_the_next() -> Result<()>
{
    let b = Watching::start().await?;
    // Calls of a token contract: each is found and read, and none is gas.
    let (mut block, mut sent) = (100, 30);
    while sent - 30 < MOST_HOURLY {
        for _ in 0..MOST_NEW.min(MOST_HOURLY - (sent - 30)) {
            block += 1;
            sent += 1;
            b.chain
                .send(block, &b.source, Some(USDT), "0", "0xa9059cbb");
        }
        block += 1;
        b.scan(block).await?;
        b.net.gas_once().await?;
        assert_eq!(b.seen(&b.source)?, at(sent, block, 0));
    }
    let read = b.chain.asked("full");
    assert_eq!(read as u64, MOST_HOURLY);
    assert!(b.told()?.is_empty());
    // One more within the hour is counted and not read. That is told once a day.
    for _ in 0..2 {
        block += 1;
        sent += 1;
        b.chain
            .send(block, &b.source, Some(&made_up(0xf1)), "0.0025", "0x");
        block += 1;
        b.scan(block).await?;
        b.net.gas_once().await?;
        assert_eq!(b.seen(&b.source)?, at(sent, block, 0));
    }
    assert_eq!(b.chain.asked("full"), read);
    assert!(b.graph()?.candidates.is_empty());
    let told = b.told()?;
    assert_eq!(told.len(), 1, "{told:?}");
    assert!(told[0].contains("太多，没有逐笔查看"), "{}", told[0]);
    // In the next hour of the chain's clock it is read again.
    block += 3600;
    b.scan(block).await?;
    b.net.gas_once().await?;
    b.chain
        .send(block + 2, &b.source, Some(&made_up(0xf2)), "0.0025", "0x");
    b.scan(block + 4).await?;
    b.net.gas_once().await?;
    assert!(b.graph()?.candidates.contains_key(&made_up(0xf2)));
    Ok(())
}

#[tokio::test]
async fn what_a_node_tells_of_another_chain_is_not_taken() -> Result<()> {
    let b = Watching::start().await?;
    let (fresh, paid) = (made_up(0xf1), made_up(0xf2));
    b.chain.send(105, &b.source, Some(&fresh), "0.0025", "0x");
    b.scan(110).await?;
    // The block with its transactions is another one than the header alone names.
    b.chain.other.lock().unwrap().insert(105);
    b.net.gas_once().await?;
    assert_eq!(b.seen(&b.source)?, at(30, 100, 1));
    assert!(b.graph()?.candidates.is_empty() && b.told()?.is_empty());
    b.chain.other.lock().unwrap().clear();
    // What the receiver has paid since lies in a block the node's own header does not name.
    b.chain
        .pays_in(keccak("another chain"), 108, 1, &fresh, &paid, "300");
    b.net.gas_once().await?;
    assert_eq!(b.seen(&b.source)?, at(30, 100, 2));
    assert!(b.graph()?.candidates.is_empty() && b.told()?.is_empty());
    b.chain.logs.lock().unwrap().clear();
    b.chain.pays(108, 1, &fresh, &paid, "300");
    b.net.gas_once().await?;
    assert_eq!(b.seen(&b.source)?, at(31, 110, 0));
    let g = b.graph()?;
    assert!(g.candidates.contains_key(&fresh) && g.candidates.contains_key(&paid));
    // The ledger stands at a block the node no longer names at that height: nothing is
    // stored on top of it.
    b.chain
        .send(112, &b.source, Some(&made_up(0xf3)), "0.0025", "0x");
    b.scan(115).await?;
    let head = db::get::<Head>(&b.c, "head")?.unwrap();
    let mut replaced = head.clone();
    replaced.hash = keccak("replaced");
    db::put(&b.c, "head", &replaced)?;
    let failed = b.net.gas_once().await.unwrap_err();
    assert!(failed.to_string().contains("区块头变化"), "{failed:#}");
    assert_eq!(b.seen(&b.source)?, at(31, 110, 0));
    assert!(!b.graph()?.candidates.contains_key(&made_up(0xf3)));
    db::put(&b.c, "head", &head)?;
    // The chain is found to have reorganised after the look was read: it is not stored.
    let look = b.net.gas_find().await?.expect("gas to store");
    db::put(&b.c, "reorg", &true)?;
    let failed = b.net.gas_store(look).await.unwrap_err();
    assert!(failed.to_string().contains("链重组停机中"), "{failed:#}");
    assert_eq!(b.seen(&b.source)?, at(31, 110, 0));
    assert!(!b.graph()?.candidates.contains_key(&made_up(0xf3)));
    db::put(&b.c, "reorg", &false)?;
    b.net.gas_once().await?;
    assert!(b.graph()?.candidates.contains_key(&made_up(0xf3)));
    Ok(())
}

#[tokio::test]
async fn a_wallet_the_user_names_is_followed_like_a_built_in_one_unless_it_is_a_contract()
-> Result<()> {
    let b = Watching::start().await?;
    let (named, contract) = (made_up(0xa1), made_up(0xa2));
    let (paid, other, fresh) = (made_up(0xa3), made_up(0xa4), made_up(0xa5));
    b.chain.contracts.lock().unwrap().insert(contract.clone());
    let (cfg, _) = settings()?;
    let item = |a: &String, name: &str| follow::Item {
        address: a.clone(),
        follow: false,
        name: name.into(),
    };
    let items = [item(&named, "金主"), item(&contract, "多签")];
    let checked = funders_preview(&b.c, &cfg, &b.w, &items, false)?;
    let (by, revision) = (follow::By::Web, checked.revision.as_str());
    funders_change(&b.c, &cfg, &b.w, &items, false, by, now(), revision)?;
    // USDT out of a named wallet links its receiver at once. One that turns out to be a
    // contract links nothing, and that is told.
    b.chain.pays(104, 1, &named, &paid, "700");
    b.chain.pays(105, 2, &contract, &other, "700");
    b.scan(110).await?;
    let g = b.graph()?;
    assert_eq!(g.candidates[&paid].reason, "直接资金关联");
    assert!(g.contracts.contains(&contract) && !g.candidates.contains_key(&other));
    let told = b.told()?;
    assert_eq!(told.len(), 1, "{told:?}");
    assert!(
        told[0].contains("是合约地址") && told[0].contains("多签"),
        "{}",
        told[0]
    );
    // The look takes the named wallet as it stands, and leaves the contract out.
    b.net.gas_once().await?;
    assert_eq!(b.seen(&named)?, at(0, 110, 0));
    assert!(!b.cursor()?.contains_key(&contract));
    // From then on the gas it hands out is found.
    b.chain.send(112, &named, Some(&fresh), "0.003", "0x");
    b.scan(115).await?;
    b.net.gas_once().await?;
    assert_eq!(b.graph()?.candidates[&fresh].reason, GAS_GIVEN);
    let told = b.told()?;
    assert!(
        told[1].contains("资金钱包 金主（0x") && told[1].contains("转出 0.003 BNB"),
        "{}",
        told[1]
    );
    // Taken off the list, it is no longer counted.
    let gone = [item(&named, "")];
    let checked = funders_preview(&b.c, &cfg, &b.w, &gone, true)?;
    let (by, revision) = (follow::By::Web, checked.revision.as_str());
    funders_change(&b.c, &cfg, &b.w, &gone, true, by, now(), revision)?;
    b.scan(118).await?;
    b.net.gas_once().await?;
    assert!(!b.cursor()?.contains_key(&named));
    assert!(!b.graph()?.candidates.contains_key(&fresh));
    Ok(())
}

#[tokio::test]
async fn a_funding_wallet_that_hands_gas_to_many_is_public_from_then_on() -> Result<()> {
    let b = Watching::start().await?;
    let (cfg, _) = settings()?;
    let many = cfg.fanout as u32;
    let (mut block, mut given) = (100, 0);
    // Look after look, each with no more than a look reads.
    while given < many {
        for _ in 0..(many - given).min(MOST_NEW as u32) {
            block += 1;
            given += 1;
            let to = made_up(0x500 + given);
            b.chain.send(block, &b.source, Some(&to), "0.002", "0x");
        }
        block += 1;
        b.scan(block).await?;
        b.net.gas_once().await?;
        if given < many {
            assert_eq!(b.graph()?.candidates.len(), given as usize);
        }
    }
    // With the last of them it pays out to the public: nothing it sent links any more.
    let g = b.graph()?;
    assert!(g.public.contains(&b.source) && g.candidates.is_empty());
    // And it is no longer looked at.
    b.chain
        .send(block + 1, &b.source, Some(&made_up(0x600)), "0.002", "0x");
    b.scan(block + 3).await?;
    b.net.gas_once().await?;
    assert!(!b.cursor()?.contains_key(&b.source));
    assert!(b.graph()?.candidates.is_empty());
    Ok(())
}

#[tokio::test]
async fn a_wallet_that_lets_a_contract_act_in_its_name_is_still_a_wallet() -> Result<()> {
    let b = Watching::start().await?;
    let (fresh, paid, named, linked) = (made_up(0xd1), made_up(0xd2), made_up(0xd3), made_up(0xd4));
    // Both have given a contract the say in their name (EIP-7702), and so have code. Their
    // keys still move their money: they are wallets.
    let wallets = [fresh.clone(), named.clone()];
    b.chain.delegated.lock().unwrap().extend(wallets);
    let (cfg, _) = settings()?;
    let items = [follow::Item {
        address: named.clone(),
        follow: false,
        name: "金主".into(),
    }];
    let checked = funders_preview(&b.c, &cfg, &b.w, &items, false)?;
    let (by, revision) = (follow::By::Web, checked.revision.as_str());
    funders_change(&b.c, &cfg, &b.w, &items, false, by, now(), revision)?;
    // Gas for one is gas for a wallet, and USDT out of one links its receiver.
    b.chain.send(105, &b.source, Some(&fresh), "0.003", "0x");
    b.chain.pays(106, 1, &named, &linked, "700");
    b.scan(110).await?;
    b.net.gas_once().await?;
    let g = b.graph()?;
    assert!(g.contracts.is_empty(), "{:?}", g.contracts);
    assert_eq!(g.candidates[&fresh].reason, GAS_GIVEN);
    assert_eq!(g.candidates[&linked].reason, "直接资金关联");
    let told = b.told()?;
    assert!(
        told.len() == 1 && told[0].contains("转出 0.003 BNB"),
        "{told:?}"
    );
    assert!(b.cursor()?.contains_key(&named));
    // What the wallet that got the gas pays on is linked as well.
    b.chain.pays(112, 2, &fresh, &paid, "700");
    b.scan(115).await?;
    assert_eq!(b.graph()?.candidates[&paid].reason, GAS_PAID);
    // A review that finds no Predict account at such an address leaves it a wallet.
    b.net.review_once().await?;
    let g = b.graph()?;
    assert!(g.contracts.is_empty() && g.candidates.contains_key(&fresh));
    Ok(())
}

#[tokio::test]
async fn what_counts_as_a_contract_is_read_again_after_a_start() -> Result<()> {
    let b = Watching::start().await?;
    let (fresh, relay, paid, named) = (made_up(0xd1), made_up(0xd2), made_up(0xd3), made_up(0xd4));
    let health = || db::get::<bool>(&b.c, &format!("health:{SOURCE}"));
    // Three wallets that lend their name to a contract, and one with no code at all.
    let (plain, lent) = (made_up(0xd5), [fresh.clone(), relay.clone(), named.clone()]);
    b.chain.delegated.lock().unwrap().extend(lent.clone());
    let real: BTreeSet<String> = (0..2 * MARKS as u32).map(|i| made_up(0xc000 + i)).collect();
    b.chain.contracts.lock().unwrap().extend(real.clone());
    let (cfg, _) = settings()?;
    let items = [follow::Item {
        address: named.clone(),
        follow: false,
        name: "金主".into(),
    }];
    let checked = funders_preview(&b.c, &cfg, &b.w, &items, false)?;
    let (by, revision) = (follow::By::Web, checked.revision.as_str());
    funders_change(&b.c, &cfg, &b.w, &items, false, by, now(), revision)?;
    // The funding wallet pays one of them, which is then under review.
    b.chain.pays(103, 1, &b.source, &relay, "900");
    b.scan(104).await?;
    assert!(b.graph()?.candidates.contains_key(&relay));
    // The ledger as an earlier version left it: all of them taken for contracts.
    let mut g = b.graph()?;
    g.contracts.extend(real.iter().cloned().chain(lent));
    g.contracts.insert(plain);
    g.save(&b.c)?;
    // While they count as contracts, they link nothing: no gas for one, and what the other
    // pays on is not even asked for. Nor is the named wallet looked at.
    b.chain.send(105, &b.source, Some(&fresh), "0.003", "0x");
    b.chain.pays(106, 2, &relay, &paid, "899");
    b.scan(110).await?;
    b.net.gas_once().await?;
    assert_eq!(b.graph()?.candidates.len(), 1);
    assert!(b.told()?.is_empty() && !b.cursor()?.contains_key(&named));
    // A start reads them again, a few with each look. Nothing is read twice.
    let (mut marks, mut looks) = (Some(String::new()), 0);
    let codes = b.chain.asked("eth_getCode");
    b.net.gas_look(&mut marks).await?;
    assert_eq!(b.chain.asked("eth_getCode") - codes, MARKS);
    // A node that will not answer leaves the reading where it stands, as a source that is
    // down. Nor is anything read while the chain is stopped for a reorganisation.
    let stands = marks.clone();
    b.chain.refuse(&["eth_getCode"]);
    b.net.gas_look(&mut marks).await?;
    assert_eq!((health()?, &marks), (Some(false), &stands));
    b.chain.refuse(&[]);
    db::put(&b.c, "reorg", &true)?;
    let codes = b.chain.asked("eth_getCode");
    b.net.gas_look(&mut marks).await?;
    assert_eq!((b.chain.asked("eth_getCode"), &marks), (codes, &stands));
    db::put(&b.c, "reorg", &false)?;
    while marks.is_some() {
        b.net.gas_look(&mut marks).await?;
        looks += 1;
        assert!(looks < 9, "{marks:?}");
    }
    // Two more looks for the rest, and one that finds none left.
    assert_eq!((looks, health()?), (3, Some(true)));
    assert_eq!(b.chain.asked("eth_getCode") - codes, MARKS + 4);
    // Only the contracts still count as such. The named wallet is of use again, and told so.
    assert_eq!(b.graph()?.contracts, real);
    let told = b.told()?;
    assert!(
        told.len() == 1 && told[0].contains("金主") && told[0].contains("是普通钱包"),
        "{told:?}"
    );
    assert!(b.cursor()?.contains_key(&named));
    let codes = b.chain.asked("eth_getCode");
    b.net.gas_look(&mut marks).await?;
    assert_eq!(b.chain.asked("eth_getCode"), codes);
    // From here on they link like any wallet.
    b.chain.send(112, &b.source, Some(&fresh), "0.002", "0x");
    b.chain.pays(113, 3, &relay, &paid, "898");
    b.scan(115).await?;
    b.net.gas_once().await?;
    let g = b.graph()?;
    assert_eq!(g.candidates[&fresh].reason, GAS_GIVEN);
    assert!(g.candidates.contains_key(&paid));
    assert_eq!(g.contracts, real);
    Ok(())
}

#[tokio::test]
async fn what_a_contract_pays_on_is_not_followed_from_the_gas() -> Result<()> {
    let b = Watching::start().await?;
    let (fresh, pool, stranger) = (made_up(0xa1), made_up(0xa2), made_up(0xa3));
    let (wallet, friend) = (made_up(0xa4), made_up(0xa5));
    b.chain.contracts.lock().unwrap().insert(pool.clone());
    // A wallet gets gas and sells its USDT into a pool, and the pool pays whoever trades
    // there next. It also pays a wallet, which pays on. All before the look.
    b.chain.send(103, &b.source, Some(&fresh), "0.01", "0x");
    b.chain.pays(110, 1, &fresh, &pool, "2000");
    b.chain.pays(111, 2, &pool, &stranger, "1500");
    b.chain.pays(112, 3, &fresh, &wallet, "300");
    b.chain.pays(113, 4, &wallet, &friend, "299");
    b.scan(120).await?;
    b.net.gas_once().await?;
    let g = b.graph()?;
    assert!(!g.candidates.contains_key(&stranger), "{:?}", g.candidates);
    assert_eq!(g.candidates[&friend].path.len(), 3);
    assert_eq!(g.candidates.len(), 4);
    // The pool counts as a contract from here on, and the scan does not ask for it.
    assert_eq!(g.contracts, BTreeSet::from([pool.clone()]));
    assert!(!g.addresses(&b.w).contains(&pool));
    // Nor is anything followed through it in the blocks the scan passes meanwhile.
    b.chain.pays(125, 5, &pool, &made_up(0xa6), "900");
    b.scan(130).await?;
    assert_eq!(b.graph()?.candidates.len(), 4);
    // Nor in the blocks the scan passes between a look and its storing, which are read
    // before it is stored.
    let (late, market, other) = (made_up(0xa7), made_up(0xa8), made_up(0xa9));
    b.chain.contracts.lock().unwrap().insert(market.clone());
    b.chain.send(131, &b.source, Some(&late), "0.01", "0x");
    b.chain.pays(133, 6, &late, &market, "700");
    b.scan(135).await?;
    let look = b.net.gas_find().await?.expect("gas to store");
    b.chain.pays(137, 7, &market, &other, "650");
    b.scan(140).await?;
    b.net.gas_store(look).await?;
    let g = b.graph()?;
    assert!(!g.candidates.contains_key(&other), "{:?}", g.candidates);
    assert!(g.candidates.contains_key(&late) && g.candidates.contains_key(&market));
    // What the contracts have sent was not even asked for: that can be a great deal.
    assert!(b.chain.asked_what_sent(&late));
    assert!(!b.chain.asked_what_sent(&pool) && !b.chain.asked_what_sent(&market));
    assert_eq!(g.contracts, BTreeSet::from([pool, market]));
    Ok(())
}

#[tokio::test]
async fn the_loop_reads_what_counts_as_a_contract_again_from_its_start() -> Result<()> {
    let b = Watching::start().await?;
    let mut g = b.graph()?;
    g.contracts.insert(made_up(0xd1));
    g.save(&b.c)?;
    // The first turn of the loop is a look, and after it the reading again.
    let read = async {
        while !b.graph()?.contracts.is_empty() {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        anyhow::Ok(())
    };
    tokio::select! {
        ended = b.net.gas_loop() => panic!("the loop ended: {ended:?}"),
        read = tokio::time::timeout(std::time::Duration::from_secs(10), read) => read??,
    }
    Ok(())
}

#[test]
fn only_the_very_mark_of_a_lent_name_is_no_contract() {
    use crate::net::chain::Code;
    let mark = format!("0xef0100{:040x}", 7702);
    assert_eq!(Code::of("0x"), Code::None);
    assert_eq!(Code::of(&mark), Code::Lent);
    assert_eq!(Code::of(&mark.replace("ef", "EF")), Code::Lent);
    // Longer, shorter, or another first three bytes: code like any other.
    let longer = format!("{mark}00");
    let (other, older) = (
        mark.replace("ef0100", "ef0101"),
        mark.replace("ef0100", "ef0000"),
    );
    for code in [
        "0x60806040",
        "0x00",
        "0xef0100",
        &mark[..46],
        &longer,
        &other,
        &older,
    ] {
        assert_eq!(Code::of(code), Code::Contract, "{code}");
    }
}

#[tokio::test]
async fn a_count_that_a_permission_raises_is_no_transaction_gone_missing() -> Result<()> {
    let b = Watching::start().await?;
    let (fresh, sponsor) = (made_up(0xe1), made_up(0xe2));
    // The funding wallet lets a contract act in its name, in a transaction of its own: that
    // takes two numbers of its count. In the same block it hands out gas. Later it does so
    // anew in a transaction that somebody else sends: one number, and nothing sent by it.
    b.chain.permits(104, &b.source, &b.source);
    b.chain.send(104, &b.source, Some(&fresh), "0.003", "0x");
    b.chain.permits(106, &sponsor, &b.source);
    b.scan(110).await?;
    b.net.gas_once().await?;
    assert_eq!(b.seen(&b.source)?, at(34, 110, 0));
    assert_eq!(b.graph()?.candidates[&fresh].reason, GAS_GIVEN);
    let told = b.told()?;
    assert!(
        told.len() == 1 && told[0].contains("转出 0.003 BNB"),
        "{told:?}"
    );
    // A count that nothing in its block accounts for is a node that leaves something out.
    // The permission of another wallet, with a number of that wallet's count, is nothing.
    b.chain.bumps.lock().unwrap().push((112, b.source.clone()));
    b.chain.permits(112, &sponsor, &made_up(0xe3));
    b.scan(115).await?;
    b.net.gas_once().await?;
    assert_eq!(b.seen(&b.source)?, at(34, 110, 1));
    assert_eq!(b.told()?.len(), 1);
    Ok(())
}
