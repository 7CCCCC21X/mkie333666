//! The buttons under an alert that a person is likely to act on. They only open a card or a
//! page, work whenever they are tapped, and are left out wherever others read along.
use super::*;

/// The alerts about one account that somebody may want to follow, by the start of their id:
/// one the bot has found, one with much money, and one that a funding wallet has paid.
const ABOUT_ACCOUNTS: [&str; 3] = ["discovered:", "cross:", "paid-in:"];
/// And the one about the first bet of an account that is only watched, by its kind.
const FIRST_BET: &str = "首笔观察";

impl Bot {
    /// The buttons an alert carries in this chat. None in a group, and for the alerts that
    /// tell of orders, which are many and have nothing to decide.
    pub(super) fn alert_buttons(&self, job: &Delivery) -> Option<Screen> {
        // Telegram gives a private chat the id of the person in it.
        if !self.poll || job.chat <= 0 || !self.users.contains(&job.chat) {
            return None;
        }
        let rows = if let Some(rest) = job.id.strip_prefix("missed:") {
            // `missed:<market>:<wallet>:<direction>:<reason>`
            let (poly, address) = account_of(rest.split(':').nth(1)?)?;
            vec![vec![
                key("⚙️ 调整该钱包参数", account_code("c", poly, &address, None)),
                key("📋 今日未跟排查", "o:x"),
            ]]
        } else if job.kind == FIRST_BET
            || ABOUT_ACCOUNTS.iter().any(|start| job.id.starts_with(start))
        {
            let (poly, address) = subject(job)?;
            let code = |what: &str| account_code(what, poly, &address, None);
            let mut second = vec![key("📊 详情", code("d")), home(poly, &address)];
            if !poly {
                second.insert(0, key("🔇 屏蔽", code("m")));
            }
            vec![
                vec![key("🟢 配置跟单", code("f")), key("👀 只观察", code("w"))],
                second,
            ]
        } else {
            return None;
        };
        Some(Screen {
            text: String::new(),
            rows,
        })
    }
}
/// The site and the address in the id of an account.
fn account_of(id: &str) -> Option<(bool, String)> {
    let poly = crate::poly::address_of(id);
    let address = crate::units::address(poly.unwrap_or(id)).ok()?;
    Some((poly.is_some(), address))
}
/// The account an alert is about: the one its id names, or the first in its text, where the
/// link to its page says which site it is on.
fn subject(job: &Delivery) -> Option<(bool, String)> {
    // What an account did on Polymarket is named by its plain address there. The site stands
    // at the head of that name: `decision:poly:<tx>:<account>:…`.
    let there = job
        .id
        .split_once(':')
        .is_some_and(|(_, of)| of.starts_with(crate::poly::FILL_ID));
    if let Some((poly, address)) = job.id.split(':').find_map(account_of) {
        return Some((poly || there, address));
    }
    let words = || {
        job.text
            .split(|ch: char| ch.is_whitespace() || "（）()，。；".contains(ch))
    };
    let address = words().find_map(|word| crate::units::address(word).ok())?;
    let poly = words().any(|word| {
        crate::poly::has_link(word) && crate::poly::extract(word).as_ref() == Some(&address)
    });
    Some((poly, address))
}
