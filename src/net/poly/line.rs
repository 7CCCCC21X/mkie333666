//! What the accounts trade on Polymarket, as the nodes of Polygon tell it.
//!
//! Every fill there is settled on Polygon. The contract that does it logs whose order it was,
//! which side of which market, how many shares and for how much, and a node pushes the logs of
//! the accounts one asks for as soon as it has the block. That is some seconds before the
//! data service has the trade. A connection is kept to every node that is set, or to two public
//! ones of different operators, and what several of them tell counts once.
use super::*;
use crate::{
    net::socket::Next,
    poly::Piece,
    protocol::{Log, scalar, topic_address},
    units::hex_height,
};

/// The number of Polygon as nodes give it.
const POLYGON: &str = "0x89";
/// How many blocks before now a new line reads as soon as it works: two minutes of them. One
/// of the nodes gives at most 100 at once.
const PAST: u64 = 90;

/// Whose trades the nodes are to tell of. Without anybody there is no connection.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(super) struct Wanted {
    pub accounts: BTreeSet<String>,
    /// One more each time the lines have turned out to miss trades. They connect anew then.
    pub again: u64,
}
/// What comes from the lines, each of which has a number.
pub(super) enum News {
    /// From now on it tells of everything that these accounts trade. What they did in the
    /// blocks just before follows at once.
    Up(usize, BTreeSet<String>),
    /// It is gone, with the reason unless it is not needed any more.
    Down(usize, Option<String>),
    /// A fill of an account, and when it came.
    Fill(Piece, i64),
}

/// The times of the newest blocks by their numbers, as their heads have them.
#[derive(Default)]
struct Times(BTreeMap<u64, i64>);
impl Times {
    fn learn(&mut self, head: &Value) {
        let field = |name: &str| hex_height(head[name].as_str()?).ok();
        if let (Some(number), Some(seconds)) = (field("number"), field("timestamp")) {
            self.0.insert(number, seconds as i64 * 1000);
            while self.0.len() > 4 {
                self.0.pop_first();
            }
        }
    }
    /// When a block was made that says it was at `time`. There is one every one and a half
    /// seconds, and they have whole ones: every other one leaves out half a second. It is the
    /// one that comes one second after the block before it, which came two after its own.
    fn made(&self, block: u64, time: i64) -> i64 {
        let at = |back: u64| self.0.get(&block.checked_sub(back)?).copied();
        match (at(1), at(2)) {
            (Some(last), Some(older)) if (time - last, last - older) == (1000, 2000) => time + 500,
            _ => time,
        }
    }
}

/// The accounts a node has been asked to tell of.
struct Topic {
    accounts: BTreeSet<String>,
    /// The number of the request. The next one asks for the blocks before.
    id: u64,
    since: Instant,
    /// What the node calls it, once it has agreed.
    name: String,
    /// Whether the blocks before have been asked for, …
    past: bool,
    /// … and what came while they had not been answered. A sale must not be told before the
    /// purchases that a missing connection has kept from us.
    held: Vec<(Piece, i64)>,
}

fn filter(accounts: &BTreeSet<String>) -> Value {
    let who = accounts
        .iter()
        .map(|a| topic_address(a))
        .collect::<Vec<_>>();
    json!({"address": poly::EXCHANGES, "topics": [&*poly::FILLED, null, who]})
}
async fn ask(ws: &mut Socket, id: u64, method: &str, params: Value) -> Result<()> {
    let request = json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params});
    socket::send(ws, request).await
}
/// A fill from a log. A log that is none at all ends the line: nodes push such a thing when
/// they drop a subscription.
fn fill(v: &Value, times: &Times) -> Result<Option<Piece>> {
    let log = serde_json::from_value::<Log>(v.clone());
    let log = log.map_err(|_| anyhow::anyhow!("推送的日志无效"))?;
    let read = || -> Result<Option<Piece>> {
        let Some(mut piece) = poly::piece(&log)? else {
            return Ok(None);
        };
        piece.made = times.made(log.order()?.0, piece.made);
        Ok(Some(piece))
    };
    Ok(read().unwrap_or_else(|e| {
        eprintln!("Polygon 上有一笔成交无法识别：{e:#}");
        None
    }))
}

/// Keeps a connection to the node at `url` while there is somebody to watch.
pub(super) async fn keep(
    line: usize,
    url: &Url,
    mut wanted: watch::Receiver<Wanted>,
    tell: mpsc::Sender<News>,
    pace: Pace,
) -> Result<()> {
    let mut failures = 0;
    loop {
        if wanted.wait_for(|w| !w.accounts.is_empty()).await.is_err() {
            return Ok(());
        }
        let began = Instant::now();
        let ended = listen(line, url, &mut wanted, &tell, pace).await;
        let why = ended.err().map(|e| format!("{} {e:#}", host(url)));
        if tell.send(News::Down(line, why)).await.is_err() {
            return Ok(());
        }
        if began.elapsed() > Duration::from_secs(60) {
            failures = 0;
        }
        backoff(&mut failures).await;
    }
}
/// One connection. Ends without an error once nobody is to be watched any more.
async fn listen(
    line: usize,
    url: &Url,
    wanted: &mut watch::Receiver<Wanted>,
    tell: &mpsc::Sender<News>,
    pace: Pace,
) -> Result<()> {
    let mut ws = timeout(pace.answer, socket::connect(url.clone(), false, None))
        .await
        .map_err(|_| anyhow::anyhow!("连接超时"))??;
    ask(&mut ws, 1, "eth_chainId", json!([])).await?;
    ask(&mut ws, 2, "eth_subscribe", json!(["newHeads"])).await?;
    let (mut heads, mut last, mut times) = (String::new(), 2, Times::default());
    let (mut on, mut next): (Option<Topic>, Option<Topic>) = (None, None);
    let again = wanted.borrow().again;
    let mut heard = Instant::now();
    loop {
        let now_wanted = wanted.borrow_and_update().clone();
        if now_wanted.accounts.is_empty() {
            return Ok(());
        }
        ensure!(now_wanted.again == again, "漏推了成交，重新连接");
        // Somebody new is on the list. The old subscription stays until the new one is
        // complete. One that has more accounts than are wanted does no harm.
        let covers = |t: &Topic| now_wanted.accounts.is_subset(&t.accounts);
        if next.is_none() && !on.as_ref().is_some_and(covers) {
            let id = last + 1;
            last += 2;
            let logs = json!(["logs", filter(&now_wanted.accounts)]);
            ask(&mut ws, id, "eth_subscribe", logs).await?;
            next = Some(Topic {
                accounts: now_wanted.accounts,
                id,
                since: Instant::now(),
                name: String::new(),
                past: false,
                held: vec![],
            });
        }
        let quiet = pace.silent;
        let read = timeout_at(heard + quiet, socket::next_or(&mut ws, wanted.changed())).await;
        let message = match read {
            Err(_) => anyhow::bail!("已经 {} 秒没有新区块", quiet.as_secs()),
            Ok(Ok(Next::Woken(changed))) => {
                changed?;
                continue;
            }
            Ok(Ok(Next::Message(message))) => message,
            Ok(Err(e)) => return Err(e),
        };
        let came = now();
        let late = next
            .as_ref()
            .is_some_and(|t| t.since.elapsed() > pace.answer);
        ensure!(!late, "订阅确认超时");
        if let Some(id) = message["id"].as_u64() {
            match (id, &mut next) {
                (1, _) => ensure!(message["result"] == POLYGON, "不是 Polygon 的节点"),
                (2, _) => heads = scalar(&message["result"])?,
                (_, Some(topic)) if id == topic.id => topic.name = scalar(&message["result"])?,
                (_, Some(topic)) if id == topic.id + 1 => {
                    let past = message["result"].as_array().context("补读的日志无效")?;
                    let past = past.iter().map(|v| fill(v, &times));
                    let past = past.collect::<Result<Vec<_>>>()?;
                    tell.send(News::Up(line, topic.accounts.clone())).await?;
                    // They happened a while ago. When they came says nothing of how fast.
                    let past = past.into_iter().flatten().map(|mut piece| {
                        piece.reread = true;
                        (piece, came)
                    });
                    for (piece, came) in past.chain(std::mem::take(&mut topic.held)) {
                        tell.send(News::Fill(piece, came)).await?;
                    }
                    if let Some(old) = std::mem::replace(&mut on, next.take()) {
                        ask(&mut ws, 0, "eth_unsubscribe", json!([old.name])).await?;
                    }
                }
                _ => {}
            }
            continue;
        }
        let Some(name) = message["params"]["subscription"].as_str() else {
            continue;
        };
        let result = &message["params"]["result"];
        if name == heads {
            heard = Instant::now();
            times.learn(result);
            // The first block after the node has agreed: it pushes what comes from here on.
            if let Some(topic) = next.as_mut().filter(|t| !t.name.is_empty() && !t.past) {
                topic.past = true;
                let newest = hex_height(&scalar(&result["number"])?)?;
                let mut logs = filter(&topic.accounts);
                logs["fromBlock"] = json!(format!("0x{:x}", newest.saturating_sub(PAST)));
                // By its number a node may refuse the newest one: another of its machines
                // answers this, and does not have it yet.
                logs["toBlock"] = json!("latest");
                ask(&mut ws, topic.id + 1, "eth_getLogs", json!([logs])).await?;
            }
        } else if on.as_ref().is_some_and(|t| t.name == name) {
            if let Some(piece) = fill(result, &times)? {
                tell.send(News::Fill(piece, came)).await?;
            }
        } else if let Some(topic) = next.as_mut().filter(|t| t.name == name) {
            let piece = fill(result, &times)?;
            topic.held.extend(piece.map(|piece| (piece, came)));
        }
    }
}
