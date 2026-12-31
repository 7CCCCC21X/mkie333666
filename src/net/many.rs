//! Many reads of contracts with one request. Public nodes count the requests, however much
//! each of them asks for, and refuse those that come too often.
use crate::{
    monitor::Balances,
    protocol::{keccak, topic_address},
    units::*,
};
use anyhow::{Context, Result, ensure};
use ethnum::U256;

const ODD_ANSWER: &str = "批量读取返回格式异常";

/// What a contract is asked: its address, and the question in hex.
pub(super) type Question = (String, String);

/// The question to the view `method` of `contract` that takes only addresses, which are `of`.
pub(super) fn question(contract: &str, method: &str, of: &[&str]) -> Result<Question> {
    let mut asked = keccak(method)[..10].to_owned();
    for a in of {
        asked.push_str(&topic_address(&address(a)?)[2..]);
    }
    Ok((contract.to_owned(), asked))
}
/// The call of [`MULTICALL`](crate::config::MULTICALL) that puts all `questions`: a list of contracts with what each is
/// asked. Offsets count bytes from the first one of the list.
pub(super) fn calls(questions: &[Question]) -> Result<String> {
    let count = questions.len();
    let (mut offsets, mut entries) = (String::new(), String::new());
    for (contract, asked) in questions {
        let asked = asked.strip_prefix("0x").context("合约查询无效")?;
        let whole = asked.len().is_multiple_of(2) && asked.bytes().all(|b| b.is_ascii_hexdigit());
        ensure!(whole, "合约查询无效");
        offsets.push_str(&format!("{:064x}", 32 * count + entries.len() / 2));
        // The contract, where its question begins, how long that is, and the question itself,
        // filled up to whole words.
        let contract = topic_address(&address(contract)?);
        let fill = asked.len().next_multiple_of(64) - asked.len();
        entries.push_str(&format!("{}{:064x}", &contract[2..], 64));
        entries.push_str(&format!("{:064x}{asked}", asked.len() / 2));
        entries.push_str(&"0".repeat(fill));
    }
    let selector = &keccak("aggregate((address,bytes)[])")[..10];
    Ok(format!(
        "{selector}{:064x}{count:064x}{offsets}{entries}",
        32
    ))
}
/// What that call returned: the answers in the order of the questions, `count` of them. With
/// `n`, that has to be the block it ran at.
pub(super) fn answers(data: &str, count: usize, n: Option<u64>) -> Result<Vec<String>> {
    let data = data.strip_prefix("0x").context(ODD_ANSWER)?;
    let whole = data.len().is_multiple_of(64) && data.bytes().all(|b| b.is_ascii_hexdigit());
    ensure!(whole, ODD_ANSWER);
    let word = |i: usize| -> Result<usize> {
        let word = data.get(64 * i..64 * (i + 1)).context(ODD_ANSWER)?;
        usize::try_from(U256::from_str_radix(word, 16)?).context(ODD_ANSWER)
    };
    let ran_at = word(0)?;
    if let Some(n) = n {
        ensure!(ran_at as u64 == n, "批量读取来自另一个区块");
    }
    ensure!(word(1)? == 64 && word(2)? == count, ODD_ANSWER);
    // Offsets count bytes from the first of them, and the answers follow in order.
    const FIRST: usize = 3;
    let mut at = FIRST + count;
    let mut found = Vec::with_capacity(count);
    for i in 0..count {
        ensure!(word(FIRST + i)? == 32 * (at - FIRST), ODD_ANSWER);
        let digits = word(at)?.checked_mul(2).context(ODD_ANSWER)?;
        let from = 64 * (at + 1);
        let to = from.checked_add(digits).context(ODD_ANSWER)?;
        found.push(format!("0x{}", data.get(from..to).context(ODD_ANSWER)?));
        at = to.div_ceil(64);
    }
    ensure!(64 * at == data.len(), ODD_ANSWER);
    Ok(found)
}
/// The call that reads how much of `token` each of `wallets` has.
pub(super) fn balance_calls(token: &str, wallets: &[String]) -> Result<String> {
    let of = |wallet: &String| question(token, "balanceOf(address)", &[wallet.as_str()]);
    calls(&wallets.iter().map(of).collect::<Result<Vec<_>>>()?)
}
/// What that call returned: see [`answers`].
pub(super) fn balance_answers(data: &str, wallets: &[String], n: Option<u64>) -> Result<Balances> {
    let found = answers(data, wallets.len(), n)?;
    let one = |(wallet, held): (&String, String)| {
        ensure!(hex(&held, 32), ODD_ANSWER);
        Ok((wallet.clone(), Amount::from_hex(&held)?))
    };
    wallets.iter().zip(found).map(one).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::net::tests::answered;

    #[test]
    fn an_answer_that_does_not_fit_the_questions_is_refused() {
        let told = [
            "0x01".to_owned(),
            format!("0x{}", "cd".repeat(40)),
            "0x".into(),
        ];
        let good = answered(9, &told);
        assert_eq!(answers(&good, 3, Some(9)).unwrap(), told);
        // The state of another block, or another number of answers.
        assert!(answers(&good, 3, Some(8)).is_err());
        assert!(answers(&good, 3, None).is_ok());
        assert!(answers(&good, 2, Some(9)).is_err() && answers(&good, 4, Some(9)).is_err());
        // Cut short anywhere, or with something else in its place.
        for cut in (2..good.len()).step_by(16) {
            assert!(answers(&good[..cut], 3, Some(9)).is_err(), "{cut}");
        }
        assert!(answers("0x", 3, Some(9)).is_err());
        for word in [1, 2, 3, 4, 5, 6, 8] {
            let at = 2 + 64 * word;
            let huge = format!("{}{}{}", &good[..at], "f".repeat(64), &good[at + 64..]);
            assert!(answers(&huge, 3, Some(9)).is_err(), "{word}");
        }
    }
}
