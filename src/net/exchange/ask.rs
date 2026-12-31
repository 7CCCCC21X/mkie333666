//! What the check of the execution wallet asks contracts, with as few requests as it takes.
use crate::{
    config::MULTICALL,
    net::{
        http::ReadClients,
        many::{Question, answers, calls},
    },
    protocol::scalar,
};
use anyhow::Result;
use futures_util::future::join_all;
use serde_json::json;

/// How many questions are out at the same time where each needs a request of its own.
const SINGLE_AT_ONCE: usize = 8;

impl ReadClients {
    /// What the contracts answer to `questions` at block `n`, with one request.
    ///
    /// A node that cannot do that is asked one after the other. A question that is not
    /// answered then is an error of its own, but the first: a node that does not answer that
    /// one either is not asked for the rest. Nor is one that says it is asked too often: that
    /// would be asking more often still.
    pub(super) async fn many(&self, questions: &[Question], n: u64) -> Result<Vec<Result<String>>> {
        let Some((first, rest)) = questions.split_first() else {
            return Ok(vec![]);
        };
        let (all, told) = (
            (MULTICALL.to_owned(), calls(questions)?),
            self.limits_told(),
        );
        let read = self.view(&all, n).await;
        match read.and_then(|data| answers(&data, questions.len(), Some(n))) {
            Ok(found) => Ok(found.into_iter().map(Ok).collect()),
            Err(e) if self.limits_told() != told => Err(e),
            Err(_) => {
                let mut found = vec![Ok(self.view(first, n).await?)];
                for some in rest.chunks(SINGLE_AT_ONCE) {
                    found.extend(join_all(some.iter().map(|one| self.view(one, n))).await);
                }
                Ok(found)
            }
        }
    }
    /// What one contract answers at block `n`.
    async fn view(&self, (contract, asked): &Question, n: u64) -> Result<String> {
        let call = json!([{"to":contract,"data":asked},format!("0x{n:x}")]);
        scalar(&self.rpc("eth_call", call).await?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::net::tests::{Mock, answered, questions, rpc};
    use std::sync::{Arc, Mutex};
    use url::Url;

    /// A node whose contracts answer every question with their own name and the question.
    #[derive(Default)]
    struct Told {
        /// It does not carry out a call that puts many questions.
        one_by_one: bool,
        /// Questions without an answer.
        silent: Vec<Question>,
        /// It takes this many requests and says of the rest that it is asked too often, in
        /// `words` if there are any.
        takes: Option<usize>,
        words: Option<&'static str>,
    }
    fn echo((contract, asked): &Question) -> String {
        format!("{contract}{}", &asked[2..])
    }
    async fn node(told: Told) -> Result<(Mock, ReadClients, Arc<Mutex<Vec<Question>>>)> {
        let asked = Arc::new(Mutex::new(vec![]));
        let log = asked.clone();
        let mock = Mock::start(move |_, b| {
            let mut log = log.lock().unwrap();
            let call = &b["params"][0];
            let text = |k: &str| call[k].as_str().unwrap().to_owned();
            let one = (text("to"), text("data"));
            log.push(one.clone());
            if told.takes.is_some_and(|takes| log.len() > takes) {
                let Some(words) = told.words else {
                    return (429, json!({}));
                };
                let error = json!({"code": -32005, "message": words});
                return (200, json!({"jsonrpc":"2.0","id":1,"error":error}));
            }
            assert_eq!(b["params"][1], "0x9");
            let known = |q: &Question| (!told.silent.contains(q)).then(|| echo(q));
            let answer = if one.0 != MULTICALL {
                known(&one)
            } else if told.one_by_one {
                None
            } else {
                let all: Option<Vec<_>> = questions(&one.1).iter().map(known).collect();
                all.map(|all| answered(9, &all))
            };
            match answer {
                Some(answer) => rpc(json!(answer)),
                None => {
                    let error = json!({"code": -32000, "message": "execution reverted"});
                    (200, json!({"jsonrpc":"2.0","id":1,"error":error}))
                }
            }
        })
        .await?;
        let ws = Url::parse("ws://127.0.0.1:1/")?;
        let http = ReadClients::local(mock.url.clone(), ws)?;
        Ok((mock, http, asked))
    }
    /// Questions of different length for different contracts.
    fn some(count: usize) -> Vec<Question> {
        let one = |i: usize| {
            let contract = format!("0x{:040x}", 0xc0de + i);
            (contract, format!("0x{}", "ab".repeat(4 + 7 * i)))
        };
        (0..count).map(one).collect()
    }

    #[tokio::test]
    async fn many_questions_go_out_as_one_request_and_come_back_in_their_order() -> Result<()> {
        let (_node, http, asked) = node(Told::default()).await?;
        for count in [1, 2, 30] {
            asked.lock().unwrap().clear();
            let want = some(count);
            let found = http.many(&want, 9).await?;
            let found = found.into_iter().collect::<Result<Vec<_>>>()?;
            assert_eq!(found, want.iter().map(echo).collect::<Vec<_>>());
            assert_eq!(asked.lock().unwrap().len(), 1);
        }
        asked.lock().unwrap().clear();
        assert!(http.many(&[], 9).await?.is_empty());
        assert!(asked.lock().unwrap().is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn a_node_that_takes_one_question_at_a_time_is_asked_one_by_one() -> Result<()> {
        let want = some(20);
        let told = |silent: &[usize]| Told {
            one_by_one: true,
            silent: silent.iter().map(|i| want[*i].clone()).collect(),
            ..Told::default()
        };
        // A question without an answer costs that one only.
        let (_node, http, asked) = node(told(&[3, 11])).await?;
        let found = http.many(&want, 9).await?;
        assert_eq!(found.len(), want.len());
        for (i, (found, want)) in found.into_iter().zip(&want).enumerate() {
            match i {
                3 | 11 => assert!(found.is_err(), "{i}"),
                _ => assert_eq!(found?, echo(want), "{i}"),
            }
        }
        assert_eq!(asked.lock().unwrap().len(), 1 + want.len());
        // One that does not answer the first of them is not asked for the rest.
        let (_node, http, asked) = node(told(&[0])).await?;
        assert!(http.many(&want, 9).await.is_err());
        assert_eq!(asked.lock().unwrap().len(), 2);
        Ok(())
    }

    #[tokio::test]
    async fn a_node_that_is_asked_too_often_is_not_asked_one_by_one() -> Result<()> {
        let limited = Some("daily request count exceeded, request rate limited");
        for (words, code) in [(None, "429"), (limited, "-32005")] {
            let told = Told {
                takes: Some(0),
                words,
                ..Told::default()
            };
            let (_node, http, asked) = node(told).await?;
            let failed = http.many(&some(20), 9).await.unwrap_err();
            assert!(failed.to_string().contains(code), "{failed}");
            assert_eq!(asked.lock().unwrap().len(), 1);
        }
        Ok(())
    }
}
