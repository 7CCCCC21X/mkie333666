//! The fixed chase, which is the most a buy may cost above the trader's average price, can be
//! set while the bot runs. Offline: no network, no real order.

use anyhow::{Context, Result};
use predict_cluster::{
    config::{Config, Watchlist, read_json},
    db,
    engine::{Engine, Observation},
    follow,
    orders::Intent,
    protocol::{Book, Direction::U, Fill, Market, Side::Buy, keccak},
    replay::Simulation,
    risk::{self, Risk, WalletRule},
    units::{Amount, ZERO},
};
use rusqlite::Connection;
use serde_json::{Value, json};
use std::path::Path;

fn a(s: &str) -> Amount {
    s.parse().expect("amount")
}

/// A chase of 0.01 in the file, and every buy of 100 U or more followed with 10 U.
fn config() -> Result<Config> {
    let mut cfg = Config::load("config.json")?;
    cfg.cash = a("500");
    cfg.fixed = a("10");
    cfg.ratio = ZERO;
    cfg.max_order = a("50");
    cfg.max_market = a("150");
    cfg.loss = a("500");
    cfg.max_price = a("0.95");
    cfg.chase = a("0.01");
    Ok(cfg)
}
fn started(cfg: &Config) -> Result<Connection> {
    let mut c = db::memory()?;
    db::write(&mut c, |c| risk::adopt(c, cfg, 1_000))?;
    Ok(c)
}
/// Changes the settings as the console does.
fn set(c: &Connection, cfg: &Config, with: impl FnOnce(&mut Risk)) -> Result<Vec<String>> {
    let base = Risk::load(c, cfg)?;
    let mut new = base.clone();
    with(&mut new);
    risk::change(c, cfg, &base, &new, 2_000)
}
/// The chase that counts, and what the ledger says of it.
fn now_at(c: &Connection, cfg: &Config) -> Result<(Amount, Option<Amount>)> {
    let risk = Risk::load(c, cfg)?;
    Ok((risk.fixed_chase(cfg), risk.chase))
}
/// The texts of the alerts about changed limits so far, oldest first.
fn told(c: &Connection) -> Result<Vec<String>> {
    Ok(
        c.prepare("SELECT body FROM alerts WHERE kind='风控已修改' ORDER BY rowid")?
            .query_map([], |r| r.get(0))?
            .collect::<rusqlite::Result<_>>()?,
    )
}

struct Shop {
    cfg: Config,
    w: Watchlist,
    m: Market,
}
impl Shop {
    fn new() -> Result<Self> {
        let mut m = read_json::<Simulation>("simulation.json")?.market(Path::new("fixtures"))?;
        m.precision = 3;
        m.fee_rate_bps = 0;
        m.fee_exponent = 0;
        Ok(Self {
            cfg: config()?,
            w: Watchlist::load("watchlist.json")?,
            m,
        })
    }
    fn who(&self) -> &str {
        &self.w.accounts[0].address
    }
    /// The trader buys 600 shares at 0.50 while the best offer is at `ask`.
    fn buys(&self, c: &mut Connection, ask: Amount) -> Result<(&'static str, Option<Intent>)> {
        let t = self.m.start + 30_000;
        let tx = keccak("chase");
        let f = Fill {
            id: format!("56:{tx}:1"),
            hash: keccak("their order"),
            tx,
            block: 100,
            index: 1,
            time: t,
            market: self.m.id.clone(),
            wallet: self.who().to_owned(),
            taker: true,
            side: Buy,
            dir: U,
            cash: a("300"),
            qty: a("600"),
            fee: ZERO,
            fee_in_cash: false,
        };
        let book = Book {
            time: t,
            asks: vec![(ask, a("5000"))],
            bids: vec![(a("0.01"), a("5000"))],
        };
        let e = Engine::new(&self.cfg, &self.w);
        let made = db::write(c, |c| {
            let o = Observation {
                fill: &f,
                market: &self.m,
                book: Some(&book),
                observed: t,
                now: t,
                history: false,
            };
            e.ingest(c, o, &f)
        })?;
        Ok((made.reason, Intent::by_hash_of(c)?))
    }
}
trait OnlyOrder: Sized {
    fn by_hash_of(c: &Connection) -> Result<Option<Self>>;
}
impl OnlyOrder for Intent {
    /// The one order in the ledger, if any.
    fn by_hash_of(c: &Connection) -> Result<Option<Self>> {
        let all: Vec<String> = c
            .prepare("SELECT hash FROM intents")?
            .query_map([], |r| r.get(0))?
            .collect::<rusqlite::Result<_>>()?;
        assert!(all.len() < 2, "{all:?}");
        all.first()
            .map_or(Ok(None), |hash| Intent::by_hash(c, hash))
    }
}

/// The trader pays 0.50. What a buy of ours may cost then follows from the fixed chase in
/// force, the relative cap, the highest price and what the wallet has of its own.
#[test]
fn the_chase_that_is_set_decides_what_a_buy_may_cost() -> Result<()> {
    type Change = fn(&mut Risk, &mut WalletRule);
    let cases: [(&str, Change, &str); 12] = [
        ("the file alone", |_, _| {}, "0.51"),
        ("more", |r, _| r.chase = Some(a("0.2")), "0.7"),
        ("less", |r, _| r.chase = Some(a("0.004")), "0.504"),
        ("nothing above", |r, _| r.chase = Some(ZERO), "0.5"),
        (
            "a tighter cap in percent",
            |r, _| (r.chase, r.max_chase_pct) = (Some(a("0.2")), a("0.05")),
            "0.525",
        ),
        (
            "a wider cap in percent",
            |r, _| (r.chase, r.max_chase_pct) = (Some(a("0.2")), a("0.5")),
            "0.7",
        ),
        (
            "the highest price",
            |r, _| (r.chase, r.max_price) = (Some(a("0.2")), Some(a("0.6"))),
            "0.6",
        ),
        (
            "less for the wallet",
            |r, w| (r.chase, w.chase) = (Some(a("0.2")), Some(a("0.03"))),
            "0.53",
        ),
        (
            "more for the wallet",
            |r, w| (r.chase, w.chase) = (Some(a("0.2")), Some(a("0.4"))),
            "0.7",
        ),
        (
            "more for the wallet than for all, less than in the file",
            |r, w| (r.chase, w.chase) = (Some(a("0.005")), Some(a("0.008"))),
            "0.505",
        ),
        (
            "more for the wallet than the file, which alone counts",
            |_, w| w.chase = Some(a("0.2")),
            "0.51",
        ),
        (
            "a tighter cap in percent for the wallet",
            |r, w| (r.chase, w.max_chase_pct) = (Some(a("0.2")), Some(a("0.1"))),
            "0.55",
        ),
    ];
    let s = Shop::new()?;
    for (name, change, most) in cases {
        let most = a(most);
        // At the most it may cost, and one step above.
        for (ask, bought) in [(most, true), (most.plus(a("0.001"))?, false)] {
            let mut c = started(&s.cfg)?;
            let mut rule = WalletRule::default();
            let mut new = Risk::load(&c, &s.cfg)?;
            new.instant_follow = true;
            change(&mut new, &mut rule);
            set(&c, &s.cfg, |r| *r = new)?;
            risk::set_wallet_rule(&c, s.who(), Some(rule.clone()), 3_000)?;
            let risk = Risk::load(&c, &s.cfg)?;
            assert_eq!(
                risk.most_for(&s.cfg, a("0.5"), Some(&rule))?,
                most,
                "{name}"
            );
            let (reason, order) = s.buys(&mut c, ask)?;
            let want = if bought {
                "BUY"
            } else {
                "深度、限价或起订量"
            };
            assert_eq!(reason, want, "{name}: {ask}");
            assert_eq!(order.map(|i| i.limit), bought.then_some(most), "{name}");
        }
    }
    Ok(())
}

/// What is set here stays over a restart. Another chase in the file is the newer word.
#[test]
fn another_chase_in_the_file_replaces_the_one_that_was_set() -> Result<()> {
    let mut cfg = config()?;
    let c = started(&cfg)?;
    assert_eq!(risk::adopt(&c, &cfg, 5_000)?, None);
    let (had, set_to) = (a("0.01"), a("0.2"));
    assert_eq!(now_at(&c, &cfg)?, (had, None));
    let lines = set(&c, &cfg, |r| {
        r.chase = Some(set_to);
        r.max_price = Some(a("0.7"));
    })?;
    assert_eq!(lines, ["最高买价：0.95 → 0.7", "固定追价：0.01 → 0.2"]);
    assert_eq!(now_at(&c, &cfg)?, (set_to, Some(set_to)));
    assert!(
        told(&c)?[0].contains("固定追价：0.01 → 0.2"),
        "{:?}",
        told(&c)?
    );

    // The same file again.
    assert_eq!(risk::adopt(&c, &cfg, 6_000)?, None);
    assert_eq!(now_at(&c, &cfg)?, (set_to, Some(set_to)));
    // Another order size in the file is no word on the chase.
    cfg.max_order = a("40");
    let text = risk::adopt(&c, &cfg, 7_000)?.context("no alert")?;
    assert!(
        text.contains("单笔上限") && !text.contains("追价"),
        "{text}"
    );
    assert_eq!(now_at(&c, &cfg)?, (set_to, Some(set_to)));
    // Another chase is. It says so once, and leaves the highest price as it was set.
    cfg.chase = a("0.05");
    let text = risk::adopt(&c, &cfg, 8_000)?.context("no alert")?;
    assert_eq!(text.matches("固定追价").count(), 1, "{text}");
    assert!(text.contains("固定追价：0.2 → 0.05"), "{text}");
    assert_eq!(now_at(&c, &cfg)?, (a("0.05"), None));
    assert_eq!(Risk::load(&c, &cfg)?.max_price, Some(a("0.7")));
    // With nothing set here the file's own change is told as well.
    cfg.chase = a("0.03");
    let text = risk::adopt(&c, &cfg, 9_000)?.context("no alert")?;
    assert_eq!(text.matches("固定追价").count(), 1, "{text}");
    assert!(text.contains("固定追价：0.05 → 0.03"), "{text}");
    assert_eq!(now_at(&c, &cfg)?, (a("0.03"), None));
    assert_eq!(risk::adopt(&c, &cfg, 10_000)?, None);
    // The file says what had been set here: nothing changes, and there is nothing to tell.
    set(&c, &cfg, |r| r.chase = Some(a("0.08")))?;
    cfg.chase = a("0.08");
    assert_eq!(risk::adopt(&c, &cfg, 11_000)?, None);
    assert_eq!(now_at(&c, &cfg)?, (a("0.08"), None));
    Ok(())
}

/// Versions that could only change the chase in the file noted the other three settings of
/// the last start. The first start of this version takes the file as it is then.
#[test]
fn a_ledger_of_an_older_version_is_taken_over_without_a_word() -> Result<()> {
    let mut cfg = config()?;
    let c = started(&cfg)?;
    set(&c, &cfg, |r| r.max_price = Some(a("0.7")))?;
    let note = || -> Result<Value> {
        Ok(db::get(&c, "risk_file_strategy")?.expect("the note of the last start"))
    };
    let mut old = note()?;
    assert_eq!(
        old.as_object_mut().unwrap().remove("chase"),
        Some(json!("0.01"))
    );
    db::put(&c, "risk_file_strategy", &old)?;
    let before = told(&c)?.len();
    // The file was given a larger chase while the older version was still the one in use.
    cfg.chase = a("0.2");
    assert_eq!(risk::adopt(&c, &cfg, 6_000)?, None);
    assert_eq!(told(&c)?.len(), before);
    assert_eq!(now_at(&c, &cfg)?, (a("0.2"), None));
    assert_eq!(Risk::load(&c, &cfg)?.max_price, Some(a("0.7")));
    // From now on a change is seen.
    assert_eq!(note()?["chase"], json!("0.2"));
    cfg.chase = a("0.1");
    let text = risk::adopt(&c, &cfg, 7_000)?.context("no alert")?;
    assert!(text.contains("固定追价：0.2 → 0.1"), "{text}");
    Ok(())
}

/// An older version refuses a ledger with a setting it does not know. Back at what the file
/// says, the chase leaves nothing of itself there.
#[test]
fn the_files_own_chase_is_not_written_to_the_ledger() -> Result<()> {
    let cfg = config()?;
    let c = started(&cfg)?;
    let written = || -> Result<bool> {
        let risk: Value = db::get(&c, "risk")?.expect("the limits in force");
        Ok(risk.as_object().unwrap().contains_key("chase"))
    };
    assert!(!written()?);
    set(&c, &cfg, |r| r.chase = Some(a("0.2")))?;
    assert!(written()?);
    let lines = set(&c, &cfg, |r| r.chase = Some(a("0.01")))?;
    assert_eq!(lines, ["固定追价：0.2 → 0.01"]);
    assert!(!written()?);
    // Nor is it a change to ask for what there is already.
    let same = set(&c, &cfg, |r| r.chase = Some(a("0.01")));
    assert_eq!(same.unwrap_err().to_string(), "没有改动");
    Ok(())
}

#[test]
fn only_a_price_below_one_may_be_set() -> Result<()> {
    let cfg = config()?;
    let c = started(&cfg)?;
    for bad in ["1", "1.5", "20"] {
        let said = set(&c, &cfg, |r| r.chase = Some(a(bad))).unwrap_err();
        let said = said.to_string();
        assert!(said.contains("固定追价是价格，不是百分比"), "{bad}: {said}");
        assert_eq!(now_at(&c, &cfg)?, (a("0.01"), None), "{bad}");
    }
    for good in ["0.999", "0"] {
        set(&c, &cfg, |r| r.chase = Some(a(good)))?;
        assert_eq!(now_at(&c, &cfg)?, (a(good), Some(a(good))));
    }
    Ok(())
}

/// A larger chase is a looser limit, whether the smaller one came from here or the file.
#[test]
fn a_larger_chase_counts_as_looser() -> Result<()> {
    let cfg = config()?;
    let at = |chase: Option<&str>| Risk {
        chase: chase.map(a),
        ..Risk::of(&cfg)
    };
    for (from, to, looser) in [
        (None, Some("0.02"), true),
        (Some("0.02"), Some("0.03"), true),
        (Some("0.005"), None, true),
        (None, Some("0.005"), false),
        (Some("0.03"), Some("0.02"), false),
        (Some("0.02"), None, false),
        (None, Some("0.01"), false),
    ] {
        let (old, new) = (at(from), at(to));
        assert_eq!(old.raises_with(&new, &cfg, true), looser, "{from:?} {to:?}");
        // Without the file there is only something to say when both are set.
        if let (Some(from), Some(to)) = (from, to) {
            assert_eq!(old.raises(&new), looser, "{from} {to}");
            assert_eq!(old.changes(&new), [format!("固定追价：{from} → {to}")]);
        }
    }
    assert_eq!(
        at(None).changes(&at(Some("0.02"))),
        ["固定追价：调整为 0.02"]
    );
    Ok(())
}

/// What an account may pay on top of its own is compared with the chase in force, whatever
/// the file says.
#[test]
fn an_accounts_own_chase_is_held_against_the_one_in_force() -> Result<()> {
    let cfg = config()?;
    let risk = Risk {
        chase: Some(a("0.05")),
        ..Risk::of(&cfg)
    };
    let own = |chase: &str| WalletRule {
        chase: Some(a(chase)),
        ..Default::default()
    };
    let none: [&str; 0] = [];
    assert_eq!(own("0.03").overruled(&risk, &cfg), none);
    assert_eq!(own("0.05").overruled(&risk, &cfg), none);
    assert_eq!(
        own("0.06").overruled(&risk, &cfg),
        ["允许追价填的 0.06 高于全局的 0.05，按 0.05 生效"]
    );
    Ok(())
}

/// Before a change is saved it is said what it comes to: three examples, the win rate that
/// the highest price takes, and what still holds the chase back.
#[test]
fn what_a_change_comes_to_is_said_before_it_is_saved() -> Result<()> {
    let cfg = config()?;
    let c = started(&cfg)?;
    let notes = |from: &Risk, to: &Risk| risk::chase_notes(&c, &cfg, from, to);
    let old = Risk::of(&cfg);
    let with = |change: fn(&mut Risk)| {
        let mut r = old.clone();
        change(&mut r);
        r
    };
    // Nothing of the three changes.
    assert!(notes(&old, &with(|r| r.max_order = a("20")))?.is_empty());
    // The file's own value is no change either.
    assert!(notes(&old, &with(|r| r.chase = Some(a("0.01"))))?.is_empty());

    let wide = with(|r| {
        r.chase = Some(a("0.2"));
        r.max_price = Some(a("0.7"));
    });
    let rate = "按 0.7 买到的，胜率要超过 70% 才不亏，手续费还没算";
    assert_eq!(
        notes(&old, &wide)?,
        [
            "最多出到（对方均价 → 我们）：0.2 → 0.4，0.5 → 0.7，0.7 → 0.7",
            rate
        ]
    );
    // Down again there is no risk to speak of.
    assert_eq!(
        notes(&wide, &old)?,
        ["最多出到（对方均价 → 我们）：0.2 → 0.21，0.5 → 0.51，0.7 → 0.71"]
    );
    // The highest price alone changes what a buy may cost as well.
    let lower = with(|r| {
        r.chase = Some(a("0.2"));
        r.max_price = Some(a("0.6"));
    });
    assert_eq!(
        notes(&wide, &lower)?,
        ["最多出到（对方均价 → 我们）：0.2 → 0.4，0.5 → 0.6，0.7 → 0.6"]
    );
    assert_eq!(notes(&lower, &wide)?[1], rate);
    // The cap in percent leaves next to nothing of the larger chase.
    let capped = with(|r| {
        r.chase = Some(a("0.2"));
        r.max_chase_pct = a("0.05");
    });
    let before = with(|r| r.max_chase_pct = a("0.05"));
    let said = notes(&before, &capped)?;
    assert_eq!(
        said[..2],
        [
            "最多出到（对方均价 → 我们）：0.2 → 0.21，0.5 → 0.525，0.7 → 0.735",
            "按 0.525 买到的，胜率要超过 52.5% 才不亏，手续费还没算"
        ]
    );
    assert!(
        said.len() == 3
            && said[2].starts_with("相对追价上限 +5% 比固定追价 0.2 更紧，先按它算")
            && said[2].contains("/chasepct off"),
        "{said:?}"
    );
    // Taking the cap away is what makes the difference then.
    let freed = with(|r| r.chase = Some(a("0.2")));
    assert_eq!(notes(&capped, &freed)?[1], rate);

    // Who has a smaller one of their own keeps it. Not those who are not followed.
    let w = Watchlist::load("watchlist.json")?;
    let all: Vec<&str> = w.accounts.iter().map(|x| x.address.as_str()).collect();
    follow::adopt(&c, &cfg, &w, &follow::configured(&cfg, &w, false), 4_000)?;
    let strangers = "0x00000000000000000000000000000000000000aa";
    let own = |chase: &str| WalletRule {
        chase: Some(a(chase)),
        ..Default::default()
    };
    risk::set_wallet_rule(&c, all[0], Some(own("0.03")), 5_000)?;
    risk::set_wallet_rule(&c, all[1], Some(own("0.5")), 5_000)?;
    risk::set_wallet_rule(&c, strangers, Some(own("0.03")), 5_000)?;
    // The old chase of 0.01 was below their 0.03: it is theirs that they go up to now.
    let said = notes(&old, &wide)?;
    assert_eq!(said.len(), 3, "{said:?}");
    assert!(
        said[2].starts_with("自己设了更低追价或最高买价的账号只变到自己的设置为止：")
            && said[2].ends_with("（0.5 → 原来 0.51，现在 0.53）")
            && !said[2].contains('、'),
        "{said:?}"
    );
    // From a chase that was above theirs already, nothing changes for them.
    let mid = with(|r| {
        r.chase = Some(a("0.1"));
        r.max_price = Some(a("0.7"));
    });
    let said = notes(&mid, &wide)?;
    assert_eq!(said.len(), 3, "{said:?}");
    assert!(
        said[2].starts_with("自己设了更低追价或最高买价的账号不受影响：")
            && said[2].ends_with("（0.5 → 0.53）")
            && !said[2].contains('、'),
        "{said:?}"
    );
    // Of many, three are named. Both kinds are told apart.
    assert!(all.len() > 4, "{}", all.len());
    for wallet in &all[..5] {
        risk::set_wallet_rule(&c, wallet, Some(own("0.03")), 6_000)?;
    }
    let said = notes(&old, &wide)?;
    assert!(
        said.len() == 3
            && said[2].matches("（0.5 → 原来 0.51，现在 0.53）").count() == 3
            && said[2].ends_with("等 5 个"),
        "{said:?}"
    );
    risk::set_wallet_rule(&c, all[0], Some(own("0.005")), 7_000)?;
    let said = notes(&old, &wide)?;
    assert!(
        said.len() == 4
            && said[2].starts_with("自己设了更低追价或最高买价的账号不受影响：")
            && said[2].ends_with("（0.5 → 0.505）")
            && said[3].contains("只变到自己的设置为止：")
            && said[3].ends_with("等 4 个"),
        "{said:?}"
    );
    risk::set_wallet_rule(&c, all[0], Some(own("0.03")), 8_000)?;
    // Nobody is left behind by a smaller chase.
    assert_eq!(notes(&wide, &old)?.len(), 1);
    Ok(())
}
