//! How a message is cut, marked and sounded before it goes to Telegram.
use super::*;

/// Telegram takes up to 4096 UTF-16 code units in one message. Leave some room.
pub(super) const MESSAGE_UNITS: usize = 4000;
/// Ends a message that had to be cut, so that nobody takes it for the whole text.
pub(super) const CUT: &str = "\n…（太长，后面的已截断）";
pub(super) fn fit(text: &str) -> String {
    let units = |s: &str| s.encode_utf16().count();
    if units(text) <= MESSAGE_UNITS {
        return text.to_owned();
    }
    let room = MESSAGE_UNITS - units(CUT);
    let mut used = 0;
    let mut kept: String = text
        .chars()
        .take_while(|c| {
            used += c.len_utf16();
            used <= room
        })
        .collect();
    kept.push_str(CUT);
    kept
}
/// Maximum Telegram messages one long read-only report may split across.
pub(super) const MAX_PAGES: usize = 10;
/// Room reserved at the end of each page for `\n（第 i/N 页）`.
pub(super) const PAGE_FOOT_MARGIN: usize = 24;
/// Splits an overlong message on newline boundaries so long read-only reports
/// (`/list`, `/review`, `/rank`) arrive complete instead of losing trailing lines.
/// Short messages are returned unchanged as a single item.
pub(super) fn split_pages(text: &str) -> Vec<String> {
    split_within(text, MESSAGE_UNITS)
}
/// The same for pages of at most `most` units, where each shares its message with something
/// else.
pub(super) fn split_within(text: &str, most: usize) -> Vec<String> {
    let units = |s: &str| s.encode_utf16().count();
    if units(text) <= most {
        return vec![text.to_owned()];
    }
    let room = most - PAGE_FOOT_MARGIN;
    let mut pages: Vec<String> = vec![];
    let mut cur = String::new();
    let mut cur_u = 0usize;
    let mut overflowed = false;
    for line in text.split('\n') {
        if overflowed {
            break;
        }
        let line_u = units(line);
        let sep_u = usize::from(!cur.is_empty());
        if cur_u + sep_u + line_u <= room {
            if !cur.is_empty() {
                cur.push('\n');
                cur_u += 1;
            }
            cur.push_str(line);
            cur_u += line_u;
            continue;
        }
        if !cur.is_empty() {
            if pages.len() + 1 >= MAX_PAGES {
                overflowed = true;
                break;
            }
            pages.push(std::mem::take(&mut cur));
            cur_u = 0;
        }
        if line_u <= room {
            cur.push_str(line);
            cur_u = line_u;
        } else {
            for ch in line.chars() {
                let u = ch.len_utf16();
                if cur_u + u > room {
                    if pages.len() + 1 >= MAX_PAGES {
                        overflowed = true;
                        break;
                    }
                    pages.push(std::mem::take(&mut cur));
                    cur_u = 0;
                }
                cur.push(ch);
                cur_u += u;
            }
        }
    }
    if !cur.is_empty() || pages.is_empty() {
        pages.push(cur);
    }
    if pages.len() == 1 && !overflowed {
        return pages;
    }
    let total = pages.len();
    for (i, page) in pages.iter_mut().enumerate() {
        let foot = format!("\n（第 {}/{total} 页）", i + 1);
        if i + 1 == total && overflowed {
            let keep = most - units(CUT) - units(&foot);
            let mut used = 0;
            let kept: String = page
                .chars()
                .take_while(|c| {
                    used += c.len_utf16();
                    used <= keep
                })
                .collect();
            *page = format!("{kept}{CUT}{foot}");
        } else {
            page.push_str(&foot);
        }
    }
    pages
}
/// Telegram does not take more marks than this in one message.
pub(super) const MOST_CODES: usize = 100;
/// Each whole wallet address in `text`, marked as code, which Telegram copies with one tap.
/// Offsets and lengths count UTF-16 units, as the Bot API wants them.
pub(super) fn codes(text: &str) -> Vec<Value> {
    let b = text.as_bytes();
    let word = |i: usize| {
        b.get(i)
            .is_some_and(|c| c.is_ascii_alphanumeric() || *c == b'_')
    };
    let (mut marks, mut units, mut counted, mut from) = (vec![], 0, 0, 0);
    while marks.len() < MOST_CODES {
        let Some(at) = text[from..].find("0x").map(|n| n + from) else {
            break;
        };
        let end = at + 42;
        // Marking part of a link would cut the link short, so an address in one stays plain.
        let linked = || {
            text[..at]
                .rsplit(char::is_whitespace)
                .next()
                .is_some_and(|w| w.contains("://"))
        };
        if end <= b.len()
            && b[at + 2..end].iter().all(u8::is_ascii_hexdigit)
            && (at == 0 || !word(at - 1))
            && !word(end)
            && !linked()
        {
            units += text[counted..at].encode_utf16().count();
            marks.push(json!({"type":"code","offset":units,"length":42}));
            units += 42;
            (counted, from) = (end, end);
        } else {
            from = at + 2;
        }
    }
    marks
}
/// Alerts that arrive without a sound: routine news nobody has to act on at once.
/// Anything that stops trading, needs a person or concerns real money still rings.
pub(super) fn quiet(kind: &str, text: &str) -> bool {
    match kind {
        "跳过" | "未买上" | "首笔观察" | "模拟跟单" => true,
        // A paper round's review is routine. A live one is about real money.
        crate::orders::REVIEW => text.starts_with("【模拟"),
        // The line after the header names the source and what happened to it.
        "数据源状态" => text
            .lines()
            .nth(1)
            .is_some_and(|line| line.contains(" 已恢复")),
        "未卖出" => text.contains(crate::engine::LEFT_ALONE),
        // Real money stands still for a reason nobody chose. A pause a person asked for,
        // and a paper ledger, are told without a sound.
        crate::check::STILL_PAUSED => {
            text.starts_with("【模拟") || crate::check::reminds_of_own_pause(text)
        }
        // A daily report that found a problem rings.
        crate::check::DAILY => text.contains("\n结论：正常"),
        _ => false,
    }
}
