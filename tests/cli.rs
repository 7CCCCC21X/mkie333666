use anyhow::Result;
use serde_json::Value;
use std::{
    path::Path,
    process::Command,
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
