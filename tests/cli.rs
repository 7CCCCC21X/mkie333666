use anyhow::{Context, Result, ensure};
use serde_json::Value;
use std::{
    io::{BufRead, BufReader},
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    time::{Duration, Instant},
};

fn bot(path: &Path) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_predict-cluster"));
    cmd.env_clear().env("DATA_DIR", path);
    cmd
}
#[test]
fn offline_replay_never_touches_credentials_or_data_dir() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let output = bot(dir.path())
        .env("TELEGRAM_SEND", "yes")
        .env("TELEGRAM_BOT_TOKEN_FILE", "/does/not/exist")
        .env("FEED", "network")
        .arg("replay")
        .output()?;
    assert!(output.status.success());
    let data: Value = serde_json::from_slice(&output.stdout)?;
    assert_eq!(data["historical"]["logs"], 977);
    assert!(dir.path().read_dir()?.next().is_none());
    Ok(())
}
#[test]
fn live_and_bad_notification_config_are_rejected_without_printing_values() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let out = bot(dir.path()).env("MODE", "live").arg("run").output()?;
    assert!(!out.status.success());
    let sentinel = "invalid-token-for-redaction-test";
    let out = bot(dir.path())
        .env("TELEGRAM_SEND", "yes")
        .env("TELEGRAM_BOT_TOKEN", sentinel)
        .arg("tg-test")
        .output()?;
    assert!(!out.status.success());
    assert!(!String::from_utf8(out.stderr)?.contains(sentinel));
    let out = bot(dir.path())
        .env("TELEGRAM_BOT_TOKEN_FILE", "/never/read")
        .arg("tg-test")
        .output()?;
    assert!(out.status.success() && String::from_utf8(out.stdout)?.contains("预览"));
    Ok(())
}
#[test]
fn offline_instance_has_heartbeat_singleton_and_persistent_stop() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let cmd = |arg: &str| bot(dir.path()).arg(arg).output();
    let mut child = bot(dir.path())
        .arg("run")
        .stdout(std::process::Stdio::null())
        .spawn()?;
    let start = Instant::now();
    while !cmd("health")?.status.success() {
        if start.elapsed() > Duration::from_secs(10) {
            let _ = child.kill();
            let _ = child.wait();
            anyhow::bail!("heartbeat timeout")
        }
        std::thread::yield_now();
    }
    let status: Value = serde_json::from_slice(&cmd("status")?.stdout)?;
    let duplicate = cmd("run")?;
    let emergency = cmd("emergency")?;
    child.kill()?;
    child.wait()?;
    // The resident process says which build it is, for the console to compare with its own.
    let ledger = rusqlite::Connection::open(dir.path().join("predict-rust-paper.sqlite"))?;
    let build: String =
        ledger.query_row("SELECT value FROM kv WHERE key='resident_build'", [], |r| {
            r.get(0)
        })?;
    assert_eq!(build, "\"未记录\"");
    assert_eq!(status["mode"], "paper");
    assert_eq!(status["exchange_compiled"], cfg!(feature = "exchange"));
    assert_eq!(status["feed"], "offline");
    assert_eq!(status["telegram"], "preview");
    assert_eq!(status["accounts"], 13);
    assert_eq!(status["wallets"], 56);
    assert_eq!(status["signals"], 12);
    assert!(!duplicate.status.success() && emergency.status.success());
    let stopped: Value = serde_json::from_slice(&cmd("status")?.stdout)?;
    assert_eq!(stopped["emergency"], true);
    assert_eq!(
        serde_json::from_slice::<Value>(&cmd("resume")?.stdout)?["paused"],
        false
    );
    Ok(())
}

/// Lifting a reorganisation stop takes two steps and the ledger alone: `recover` says what
/// it would do, `recover yes` leaves the request for the resident process.
#[test]
fn a_reorganisation_stop_is_explained_first_and_lifted_only_on_yes() -> Result<()> {
    use predict_cluster::db;
    let dir = tempfile::tempdir()?;
    let run = |args: &[&str]| -> Result<(bool, String)> {
        let out = bot(dir.path())
            // Not needed: a stop can be lifted while the settings do not load.
            .args(["--config", "/does/not/exist"])
            .args(args)
            .output()?;
        let text = [out.stdout, out.stderr].concat();
        Ok((out.status.success(), String::from_utf8(text)?))
    };
    let refused = |args: &[&str], why: &str| -> Result<()> {
        let (ok, text) = run(args)?;
        assert!(!ok && text.contains(why), "{args:?}: {text}");
        Ok(())
    };
    refused(&["recover", "yes"], "还没有账本")?;
    assert!(dir.path().read_dir()?.next().is_none());
    let c = db::open(dir.path().join(db::DATABASE))?;
    refused(&["recover"], "没有链重组停机")?;
    refused(&["recover", "yes"], "没有链重组停机")?;
    for flag in ["reorg", "emergency", "pause"] {
        db::put(&c, flag, &true)?;
    }
    refused(&["recover", "no"], "yes")?;
    let resume = bot(dir.path()).arg("resume").output()?;
    let text = String::from_utf8(resume.stderr)?;
    assert!(
        !resume.status.success() && text.contains("predict-cluster recover"),
        "{text}"
    );
    let (ok, text) = run(&["recover"])?;
    assert!(ok && text.contains("predict-cluster recover yes"), "{text}");
    assert!(!db::flag(&c, "recover")?, "only explained");
    let (ok, text) = run(&["recover", "yes"])?;
    assert!(ok && text.contains("没有在运行"), "{text}");
    assert!(db::flag(&c, "recover")?);
    // The scan lifts the stop, not the command.
    for flag in ["reorg", "emergency", "pause"] {
        assert!(db::flag(&c, flag)?, "{flag}");
    }
    Ok(())
}
#[test]
fn resuming_after_the_total_loss_limit_starts_a_new_count_and_says_so() -> Result<()> {
    use predict_cluster::{
        config::Config,
        db,
        risk::{self, Risk, TotalLoss},
        units::now,
    };
    let dir = tempfile::tempdir()?;
    let cfg = Config::load("config.json")?;
    let c = db::open(dir.path().join(db::DATABASE))?;
    risk::adopt(&c, &cfg, now())?;
    let base = Risk::load(&c, &cfg)?;
    let new = Risk {
        total_loss: "50".parse()?,
        ..base.clone()
    };
    risk::change(&c, &cfg, &base, &new, now())?;
    let since = now() - 86_400_000;
    let used = TotalLoss {
        since,
        net_wei: -50 * 10_i128.pow(18),
        stopped: false,
    };
    db::put(&c, "total_loss", &used)?;
    TotalLoss::check(&c)?;
    let status = |arg: &str| -> Result<Value> {
        let out = bot(dir.path()).arg(arg).output()?;
        assert!(out.status.success(), "{}", String::from_utf8(out.stderr)?);
        Ok(serde_json::from_slice(&out.stdout)?)
    };
    let before = status("status")?;
    assert_eq!(before["paused"], true);
    let shown = &before["total_loss"];
    assert_eq!(
        (
            &shown["limit"],
            &shown["lost"],
            &shown["left"],
            &shown["stopped"]
        ),
        (&"50".into(), &"50".into(), &"0".into(), &true.into())
    );
    let after = status("resume")?;
    assert_eq!(after["paused"], false);
    assert_eq!(after["total_loss"]["lost"], "0");
    assert!(TotalLoss::load(&c, &new)?.unwrap().since > since);
    let told: String = c.query_row(
        "SELECT body FROM alerts WHERE id LIKE 'control:Resume:%'",
        [],
        |r| r.get(0),
    )?;
    assert!(told.contains("\n累计亏损 0 / 50 U（"), "{told}");
    Ok(())
}
/// What `live.sh start` prints last: nothing while the bot trades, and otherwise every
/// stop that a restart does not lift, each with its way out. It only reads.
#[test]
fn stops_says_nothing_while_trading_and_names_each_stop_with_the_way_out() -> Result<()> {
    use predict_cluster::db;
    let dir = tempfile::tempdir()?;
    let run = |arg: &str| -> Result<(bool, String, String)> {
        let out = bot(dir.path()).arg(arg).output()?;
        Ok((
            out.status.success(),
            String::from_utf8(out.stdout)?,
            String::from_utf8(out.stderr)?,
        ))
    };
    // A ledger that trades: not a word, and no error.
    let (ok, said, err) = run("stops")?;
    assert!(ok && said.is_empty(), "{said}{err}");
    // Paused by the strategy.
    {
        let c = db::open(dir.path().join(db::DATABASE))?;
        db::pause(&c, "exit", "退出没有全部成交\n请核对剩余持仓")?;
    }
    let (ok, said, err) = run("stops")?;
    assert!(ok, "{err}");
    let lines: Vec<&str> = said.lines().collect();
    assert_eq!(lines.len(), 2, "{said}");
    assert_eq!(lines[0], "注意：机器人现在不会开新仓，重启也不会自己恢复。");
    assert!(
        lines[1].starts_with("· 已暂停开仓：退出没有全部成交；请核对剩余持仓，")
            && lines[1].ends_with("。核对后在服务器上执行 predict-cluster resume 解除"),
        "{said}"
    );
    // It changed nothing: the same again, and the pause is still on.
    assert_eq!(run("stops")?.1, said);
    let status: Value = serde_json::from_str(&run("status")?.1)?;
    assert_eq!(status["paused"], true);
    // An emergency stop by a person.
    assert!(run("emergency")?.0);
    let (ok, said, _) = run("stops")?;
    assert!(
        ok && said.lines().count() == 2
            && said.contains("· 紧急停止中，全部自动交易已冻结。核对持仓后在服务器上执行 predict-cluster resume 解除\n"),
        "{said}"
    );
    // Resumed: silent again.
    assert!(run("resume")?.0);
    let (ok, said, err) = run("stops")?;
    assert!(ok && said.is_empty(), "{said}{err}");
    Ok(())
}
/// 份额核对 takes its day as a plain word, the way every action of live.sh takes what it
/// needs: the person at the server cannot type an option with dashes.
/// `ahead` is the page of Telegram's `/ahead`, for a day named by a plain word. It reads
/// only: the switch is in the chat.
#[test]
fn what_was_pushed_ahead_is_shown_for_a_day_named_by_a_plain_word() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let run = |args: &[&str]| -> Result<(bool, String)> {
        let out = bot(dir.path()).args(args).output()?;
        Ok((out.status.success(), String::from_utf8(out.stdout)?))
    };
    let (ok, said) = run(&["ahead"])?;
    assert!(ok && said.starts_with("提前看 · 今天 "), "{said}");
    assert!(said.contains("\n【开关】关。发 /ahead on 打开\n"), "{said}");
    let (ok, said) = run(&["ahead", "2026-12-01"])?;
    assert!(ok && said.starts_with("提前看 · 2026-12-01\n"), "{said}");
    let (ok, said) = run(&["ahead", "昨天"])?;
    assert!(ok && said.starts_with("提前看 · 昨天 "), "{said}");
    let (ok, said) = run(&["ahead", "x"])?;
    assert!(ok && said.starts_with("看不懂这个日期"), "{said}");
    // It is no switch.
    let (ok, said) = run(&["ahead", "on"])?;
    assert!(ok && said.starts_with("看不懂这个日期"), "{said}");
    Ok(())
}

#[test]
fn the_share_check_takes_its_day_as_a_plain_word() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let run = |args: &[&str]| -> Result<(bool, String)> {
        let out = bot(dir.path()).args(args).output()?;
        Ok((out.status.success(), String::from_utf8(out.stdout)?))
    };
    let (ok, said) = run(&["shares"])?;
    assert!(ok && said.starts_with("份额核对 · 今天 "), "{said}");
    assert!(
        said.contains("\n这一天没有看到名单里的账号买入。\n"),
        "{said}"
    );
    let (ok, said) = run(&["shares", "2026-12-01"])?;
    assert!(ok && said.starts_with("份额核对 · 2026-12-01\n"), "{said}");
    let (ok, said) = run(&["shares", "昨天"])?;
    assert!(ok && said.starts_with("份额核对 · 20"), "{said}");
    let (ok, said) = run(&["shares", "x"])?;
    assert!(ok && said.starts_with("用法：/shares"), "{said}");
    Ok(())
}
#[test]
fn comparison_is_read_only_and_does_not_invent_missing_books() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let report = bot(dir.path())
        .env("FEED", "network")
        .env("TELEGRAM_SEND", "yes")
        .env("TELEGRAM_BOT_TOKEN_FILE", "/never/read")
        .arg("compare")
        .output()?;
    assert!(report.status.success());
    let data: Value = serde_json::from_slice(&report.stdout)?;
    assert_eq!(data["status"], "insufficient");
    assert_eq!(
        data["extra_delays_ms"],
        serde_json::json!([500, 1000, 2000, 3000, 5000])
    );
    assert_eq!(data["scenarios"], serde_json::json!([]));
    assert!(dir.path().read_dir()?.next().is_none());
    Ok(())
}
#[test]
fn web_console_serves_the_ledger_with_a_private_token() -> Result<()> {
    use std::io::{BufRead, BufReader, Read, Write};
    let dir = tempfile::tempdir()?;
    let print = || bot(dir.path()).args(["web", "--print-token"]).output();
    let first = print()?;
    assert!(first.status.success());
    let token = String::from_utf8(first.stdout)?.trim().to_owned();
    assert_eq!(token.len(), 43);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let file = std::fs::metadata(dir.path().join("web-token"))?;
        assert_eq!(file.permissions().mode() & 0o777, 0o600);
    }
    assert_eq!(String::from_utf8(print()?.stdout)?.trim(), token);
    // A weak token or a bad host list stops the command without echoing the value.
    let weak = "weak-secret";
    let out = bot(dir.path())
        .env("WEB_TOKEN", weak)
        .args(["web", "--print-token"])
        .output()?;
    assert!(!out.status.success());
    assert!(!String::from_utf8(out.stderr)?.contains(weak));
    let out = bot(dir.path())
        .env("WEB_HOSTS", "console.example:8787")
        .args(["web", "--bind", "127.0.0.1:0"])
        .output()?;
    assert!(!out.status.success());

    let mut child = bot(dir.path())
        .args(["web", "--bind", "127.0.0.1:0"])
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::null())
        .spawn()?;
    // The pipe stays open until the console has stopped: it prints more lines after the first,
    // and printing to a closed pipe would end it early.
    let mut out = BufReader::new(child.stdout.take().expect("piped stdout")).lines();
    let mut talk = || -> Result<(Result<String>, Result<String>)> {
        let banner = out.next().transpose()?.unwrap_or_default();
        let address = banner
            .split("http://")
            .nth(1)
            .and_then(|rest| rest.split('（').next())
            .ok_or_else(|| anyhow::anyhow!("no console address in {banner:?}"))?;
        let get = |auth: Option<&str>| -> Result<String> {
            let mut stream = std::net::TcpStream::connect(address)?;
            stream.set_read_timeout(Some(Duration::from_secs(10)))?;
            let auth = auth.map_or(String::new(), |t| format!("Authorization: Bearer {t}\r\n"));
            write!(
                stream,
                "GET /api/overview HTTP/1.1\r\nHost: {address}\r\n{auth}Connection: close\r\n\r\n"
            )?;
            let mut reply = String::new();
            stream.read_to_string(&mut reply)?;
            Ok(reply)
        };
        Ok((get(None), get(Some(&token))))
    };
    let talked = talk();
    // systemd stops the console with SIGTERM. The child is stopped before any check fails.
    #[cfg(unix)]
    let term = Command::new("kill")
        .args(["-TERM", &child.id().to_string()])
        .status();
    #[cfg(not(unix))]
    let term = child.kill().map(|()| std::process::ExitStatus::default());
    if !term.as_ref().is_ok_and(|s| s.success()) {
        let _ = child.kill();
    }
    let exit = child.wait()?;
    drop(out);
    term?;
    let (refused, reply) = talked?;
    assert!(refused?.starts_with("HTTP/1.1 401"));
    let reply = reply?;
    assert!(reply.starts_with("HTTP/1.1 200"), "{reply}");
    let body = reply.split_once("\r\n\r\n").map_or("", |(_, body)| body);
    let overview: Value = serde_json::from_str(body)?;
    assert_eq!(overview["mode"], "paper");
    assert_eq!(overview["accounts"], 13);
    assert_eq!(overview["portfolio"]["cash"], "100");
    assert!(
        cfg!(not(unix)) || exit.success(),
        "SIGTERM ends the console: {exit}"
    );
    Ok(())
}
#[test]
fn latency_test_needs_both_nodes_and_never_prints_their_addresses() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let out = bot(dir.path()).arg("latency").output()?;
    assert!(!out.status.success());
    assert!(String::from_utf8(out.stderr)?.contains("请配置 BSC_RPC"));
    let secret = "node-key-for-redaction-test";
    let (https, wss) = ("https://127.0.0.1:9/", "wss://127.0.0.1:9/");
    // The nodes of Polygon may be left out, but one that is named has to be of use.
    for (nodes, error) in [
        (&[("BSC_RPC", https)][..], "请配置 BSC_WSS"),
        (
            &[("BSC_RPC", "http://127.0.0.1:9/"), ("BSC_WSS", wss)],
            "BSC_RPC 须使用 https",
        ),
        (
            &[("BSC_RPC", https), ("BSC_WSS", wss), ("POLY_RPC", wss)],
            "POLY_RPC 须使用 https",
        ),
        (
            &[("BSC_RPC", https), ("BSC_WSS", wss), ("POLY_WSS", https)],
            "POLY_WSS 须使用 wss",
        ),
    ] {
        let mut cmd = bot(dir.path());
        cmd.arg("latency");
        for (key, node) in nodes {
            cmd.env(key, format!("{node}{secret}"));
        }
        let out = cmd.output()?;
        assert!(!out.status.success());
        let text = String::from_utf8(out.stderr)? + &String::from_utf8(out.stdout)?;
        assert!(text.contains(error), "{text}");
        assert!(!text.contains(secret), "{text}");
    }
    // A test shorter than 10 seconds sees too few blocks to report anything.
    let out = bot(dir.path())
        .args(["latency", "--seconds", "5"])
        .output()?;
    assert!(!out.status.success());
    Ok(())
}
#[test]
fn live_check_refuses_paper_and_bad_key_files_before_any_network_call() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let out = bot(dir.path()).arg("live-check").output()?;
    assert!(!out.status.success());
    assert!(String::from_utf8(out.stderr)?.contains("实盘预检需要"));
    let secrets = tempfile::tempdir()?;
    let key = secrets.path().join("key");
    let value = format!("0x{}", "4f".repeat(32));
    std::fs::write(&key, format!("{value}\n"))?;
    std::fs::copy("deploy/live/risk.json", secrets.path().join("risk.json"))?;
    let wallet = "0x1111111111111111111111111111111111111111";
    let live = || {
        let mut cmd = bot(dir.path());
        cmd.env("MODE", "live")
            .env("FEED", "network")
            .env("EXECUTION_KIND", "eoa")
            .env("EXECUTION_ADDRESS", wallet)
            .env("EXECUTION_KEY_FILE", &key)
            .env("LIVE_CONFIRM", format!("I_ACCEPT_REAL_ORDERS_FOR_{wallet}"))
            .env("LIVE_RISK_FILE", secrets.path().join("risk.json"))
            .env("LIVE_ALLOWLIST", "all")
            // Unreachable on purpose: every case below has to stop before the network.
            .env("BSC_RPC", "https://127.0.0.1:9/")
            .env("BSC_WSS", "wss://127.0.0.1:9/")
            .env("PREDICT_API_KEY", "local-only")
            .arg("live-check");
        cmd
    };
    let mut cases = vec![];
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&key, std::fs::Permissions::from_mode(0o644))?;
        cases.push(("执行密钥文件仅可由所有者读取", live().output()?));
        std::fs::set_permissions(&key, std::fs::Permissions::from_mode(0o600))?;
    }
    // The key belongs to another address than the plain wallet named.
    cases.push(("签名者与执行钱包类型不匹配", live().output()?));
    for (expected, out) in cases {
        let err = String::from_utf8(out.stderr)?;
        if cfg!(feature = "exchange") {
            assert!(err.contains(expected), "{err}");
        } else {
            assert!(err.contains("不支持该运行模式"), "{err}");
        }
        assert!(!out.status.success() && !err.contains(&value[2..]));
    }
    assert!(dir.path().read_dir()?.next().is_none());
    Ok(())
}
#[test]
fn closing_orders_by_hand_is_for_a_live_ledger_only() -> Result<()> {
    use predict_cluster::db;
    let dir = tempfile::tempdir()?;
    // Anything but yes is a typing error, not a preview.
    let out = bot(dir.path()).args(["settle", "no"]).output()?;
    assert_eq!(out.status.code(), Some(2));
    for args in [&["settle"][..], &["settle", "yes"]] {
        let out = bot(dir.path()).args(args).output()?;
        assert!(!out.status.success());
        assert!(String::from_utf8(out.stderr)?.contains("了结订单只用于实盘"));
    }
    assert!(dir.path().read_dir()?.next().is_none());
    if !cfg!(feature = "exchange") {
        return Ok(());
    }
    let secrets = tempfile::tempdir()?;
    let risk = secrets.path().join("risk.json");
    std::fs::copy("deploy/live/risk.json", &risk)?;
    let wallet = "0x1111111111111111111111111111111111111111";
    {
        let c = db::open(dir.path().join("predict-rust-live.sqlite"))?;
        db::put(&c, "live", &true)?;
        db::put(&c, "executor", wallet)?;
    }
    for args in [&["settle"][..], &["settle", "yes"]] {
        let out = bot(dir.path())
            .env("MODE", "live")
            .env("FEED", "network")
            .env("EXECUTION_ADDRESS", wallet)
            .env("LIVE_CONFIRM", format!("I_ACCEPT_REAL_ORDERS_FOR_{wallet}"))
            .env("LIVE_RISK_FILE", &risk)
            .env("LIVE_ALLOWLIST", "all")
            .args(args)
            .output()?;
        let err = String::from_utf8_lossy(&out.stderr).into_owned();
        assert!(out.status.success(), "{err}");
        assert_eq!(
            String::from_utf8(out.stdout)?.trim(),
            "没有等结果的订单，不需要了结"
        );
    }
    Ok(())
}
/// A ledger that is being compacted: the new file is made already, and takes the place of
/// the old one in a moment. What goes into the old one meanwhile is lost.
struct Compaction {
    dir: tempfile::TempDir,
    path: PathBuf,
    made: PathBuf,
    _lock: std::fs::File,
}
impl Compaction {
    fn new() -> Result<Self> {
        use predict_cluster::db;
        let dir = tempfile::tempdir()?;
        let path = dir.path().join(db::DATABASE);
        // A command that needs the whole ledger, settings included, has been here before.
        assert!(bot(dir.path()).arg("status").output()?.status.success());
        let (lock, made) = (db::lock_exclusive(&path)?, dir.path().join("made"));
        std::fs::copy(&path, &made)?;
        Ok(Self {
            dir,
            path,
            made,
            _lock: lock,
        })
    }
    /// Starts a stop, and waits until it is either done or put aside.
    fn stop(&self, stop: &str) -> Result<Child> {
        let mut child = bot(self.dir.path())
            .arg(stop)
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()?;
        let start = Instant::now();
        while child.try_wait()?.is_none() && !self.path.with_extension(stop).exists() {
            ensure!(start.elapsed() < Duration::from_secs(20), "{stop} hangs");
            std::thread::sleep(Duration::from_millis(5));
        }
        Ok(child)
    }
    fn done(self) -> Result<(tempfile::TempDir, PathBuf)> {
        std::fs::rename(&self.made, &self.path)?;
        // Let go of outright. Only closing the file leaves the lock held for as long as a
        // child process that another test is just starting still has its copy of the file,
        // and whoever asks for the lock in that moment is turned away.
        self._lock.unlock()?;
        Ok((self.dir, self.path))
    }
}

/// Somebody stops the bot while its ledger is being compacted, and waits for the answer or
/// closes the window. Either way the stop is in force from then on: without the answer it
/// goes in with whatever opens the ledger next.
#[test]
fn a_stop_during_a_compaction_is_not_lost() -> Result<()> {
    use predict_cluster::db;
    for (stop, title) in [("emergency", "紧急停止"), ("pause", "暂停新开仓")] {
        for next in ["", "run", "status"] {
            let closed = !next.is_empty();
            let run = Compaction::new()?;
            let mut child = run.stop(stop)?;
            if closed {
                let _ = child.kill();
                child.wait()?;
            }
            let (dir, path) = run.done()?;
            if !closed {
                let out = child.wait_with_output()?;
                let told = String::from_utf8(out.stderr)?;
                assert!(out.status.success(), "{told}");
                assert!(told.contains(&format!("{title}已经记下")), "{told}");
            }
            if next == "run" {
                // The bot shows as running a moment before it has taken the stop in, so a
                // health check that passes says nothing of it yet. The line it starts with
                // comes after that, and before anything trades.
                let mut resident = bot(dir.path()).arg("run").stdout(Stdio::piped()).spawn()?;
                let said = resident.stdout.take().context("no output to read")?;
                let (started, up) = std::sync::mpsc::channel();
                std::thread::spawn(move || {
                    let mut lines = BufReader::new(said).lines().map_while(Result::ok);
                    let _ = started.send(lines.any(|line| line.contains(" 钱包 | ")));
                    // The bot goes on writing until it is stopped.
                    lines.for_each(drop);
                });
                let up = up.recv_timeout(Duration::from_secs(20)).unwrap_or(false);
                resident.kill()?;
                resident.wait()?;
                assert!(up, "the bot does not start");
            } else if closed {
                let out = bot(dir.path()).arg(next).output()?;
                let now: Value = serde_json::from_slice(&out.stdout)?;
                assert_eq!(now["paused"], true, "{stop} is not shown");
            }
            let c = db::open_readonly(&path)?;
            assert!(db::flag(&c, "pause")?, "{stop} is lost, next: {next}");
            assert_eq!(db::flag(&c, "emergency")?, stop == "emergency");
            let told: Vec<String> = c
                .prepare("SELECT body FROM alerts WHERE kind=?")?
                .query_map([title], |r| r.get(0))?
                .collect::<rusqlite::Result<_>>()?;
            assert_eq!(told.len(), 1, "{told:?}");
            assert_eq!(told[0].contains("压缩数据库期间收到"), closed, "{told:?}");
            drop(c);
            // Lifted once, it does not come back.
            for arg in ["resume", "status"] {
                let out = bot(dir.path()).arg(arg).output()?;
                let now: Value = serde_json::from_slice(&out.stdout)?;
                assert_eq!(
                    (&now["paused"], &now["emergency"]),
                    (&false.into(), &false.into())
                );
            }
        }
    }
    Ok(())
}

/// Every other command is turned away while a compaction runs. The ones that write would
/// seem to work, and what they wrote would be gone.
#[test]
fn other_commands_are_turned_away_during_a_compaction() -> Result<()> {
    use predict_cluster::db;
    let run = Compaction::new()?;
    for args in [&["resume"][..], &["status"], &["report"], &["recover"]] {
        let out = bot(run.dir.path()).args(args).output()?;
        let told = String::from_utf8(out.stderr)?;
        assert!(
            !out.status.success() && told.contains("账本锁"),
            "{args:?}: {told}"
        );
    }
    // A command that is just running does not turn a compaction away. It waits a moment.
    let (dir, path) = run.done()?;
    let short = db::lock_shared(&path)?;
    let done = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(700));
        drop(short);
    });
    let out = bot(dir.path()).arg("compact").output()?;
    let told = String::from_utf8(out.stderr)?;
    assert!(out.status.success(), "{told}");
    done.join().expect("the short command");
    Ok(())
}
#[test]
fn live_kill_switch_and_health_work_when_the_risk_file_no_longer_loads() -> Result<()> {
    use predict_cluster::{db, units::now};
    let dir = tempfile::tempdir()?;
    let secrets = tempfile::tempdir()?;
    let risk = secrets.path().join("risk.json");
    std::fs::copy("deploy/live/risk.json", &risk)?;
    let wallet = "0x1111111111111111111111111111111111111111";
    let live = |arg: &str| {
        bot(dir.path())
            .env("MODE", "live")
            .env("FEED", "network")
            .env("EXECUTION_ADDRESS", wallet)
            .env("LIVE_CONFIRM", format!("I_ACCEPT_REAL_ORDERS_FOR_{wallet}"))
            .env("LIVE_RISK_FILE", &risk)
            .env("LIVE_ALLOWLIST", "all")
            .arg(arg)
            .output()
    };
    if !cfg!(feature = "exchange") {
        let out = live("pause")?;
        assert!(!out.status.success());
        assert!(String::from_utf8(out.stderr)?.contains("不支持该运行模式"));
        return Ok(());
    }
    // No live ledger yet: nothing to stop, and nothing is created.
    let out = live("pause")?;
    assert!(String::from_utf8(out.stderr)?.contains("未初始化实盘账本"));
    assert!(!out.status.success() && dir.path().read_dir()?.next().is_none());
    let path = dir.path().join("predict-rust-live.sqlite");
    {
        let c = db::open(&path)?;
        db::put(&c, "live", &true)?;
        db::put(&c, "executor", wallet)?;
        db::put(&c, "heartbeat", &now())?;
    }
    // Every setting loads: the usual full status.
    let out = live("pause")?;
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let report: Value = serde_json::from_slice(&out.stdout)?;
    assert_eq!(
        (report["mode"].as_str(), report["paused"].as_bool()),
        (Some("live"), Some(true))
    );
    assert!(report["portfolio"].is_object());
    // The risk file is edited by hand while the bot keeps trading with the old one.
    std::fs::write(&risk, "{\"capital\":")?;
    for arg in ["status", "resume"] {
        let out = live(arg)?;
        assert!(!out.status.success(), "{arg} must still need every setting");
    }
    // Nor does a compaction that is running turn it away: it is put aside, and goes in then.
    let (lock, left) = (db::lock_exclusive(&path)?, path.with_extension("emergency"));
    let put_aside = std::thread::spawn(move || {
        let start = Instant::now();
        while !left.exists() && start.elapsed() < Duration::from_secs(20) {
            std::thread::sleep(Duration::from_millis(5));
        }
        let there = left.exists();
        drop(lock);
        there
    });
    let out = live("emergency")?;
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(put_aside.join().expect("the compaction"));
    assert!(String::from_utf8(out.stderr)?.contains("已紧急停止"));
    let report: Value = serde_json::from_slice(&out.stdout)?;
    assert_eq!(report["emergency"], true);
    assert!(live("health")?.status.success());
    let c = db::open(&path)?;
    assert!(db::flag(&c, "pause")? && db::flag(&c, "emergency")?);
    let bodies = c
        .prepare("SELECT kind,body FROM alerts WHERE id LIKE 'control:%' ORDER BY rowid")?
        .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    assert_eq!(bodies.len(), 2);
    assert!(bodies[0].0 == "暂停新开仓" && bodies[0].1.contains("钱包余额"));
    assert!(bodies[1].0 == "紧急停止" && bodies[1].1.contains("无法读取"));
    // A stopped process fails the health check whatever the settings.
    db::put(&c, "heartbeat", &0)?;
    assert!(!live("health")?.status.success());
    Ok(())
}
