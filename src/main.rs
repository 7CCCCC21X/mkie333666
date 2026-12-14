use anyhow::{Context, Result, ensure};
use clap::{Parser, Subcommand};
use predict_cluster::{
    config::{Config, Watchlist, read_json},
    db::{self, Control},
    monitor::Graph,
    net::{self, Network, http::ReadClients},
    orders::Portfolio,
    replay,
    telegram::Bot,
    units::{bjt, now},
};
use rusqlite::Connection;
use serde_json::{Value, json};
use std::{
    env,
    fs::{self, File},
    path::{Path, PathBuf},
    time::Duration,
};

#[derive(Parser)]
#[command(
    name = "predict-cluster",
    version,
    about = "Predict 集群监控、Telegram 提醒和模拟跟单。没有实盘入口。"
)]
struct Cli {
    #[arg(long, default_value = "config.json")]
    config: PathBuf,
    #[arg(long, default_value = "watchlist.json")]
    watchlist: PathBuf,
    #[arg(long, default_value = "markets.json")]
    markets: PathBuf,
    #[arg(long)]
    data_dir: Option<PathBuf>,
    #[command(subcommand)]
    command: Option<Command>,
}
#[derive(Subcommand)]
enum Command {
    /// 启动常驻进程，默认离线
    Run,
    /// 验证样本、三遍回放并报告模拟结果，无需密钥
    Replay {
        #[arg(long, default_value = "fixtures")]
        fixtures: PathBuf,
        #[arg(long, default_value = "simulation.json")]
        simulation: PathBuf,
    },
    /// 查看模拟仓位、数据源、状态及延迟分位数
    Status,
    /// 检查常驻进程心跳
    Health,
    /// 查看观察名单和待复核路径
    Watch,
    /// 查看现金、可跟踪持仓估值及外部余额
    Balances,
    /// 查看最近 20 条提醒
    Alerts,
    /// 测试提醒，默认只预览，显式启用发送后才会向白名单发送
    TgTest,
    /// 只查询最近 /start 和 /status 消息的聊天、用户 ID，不发消息也不授权
    TgChats,
    /// 暂停新开仓，保留减仓
    Pause,
    /// 紧急停止全部模拟动作
    Emergency,
    /// 本地解除人工暂停，不解锁链重组和冲突市场
    Resume,
}
fn print(value: Value) -> Result<()> {
    println!("{}", serde_json::to_string_pretty(&value)?);
    Ok(())
}
fn status(c: &Connection, cfg: &Config, w: &Watchlist) -> Result<Value> {
    let g = Graph::load(c, w)?;
    let beat = db::get::<i64>(c, "heartbeat")?;
    let mut health = serde_json::Map::new();
    let mut q =
        c.prepare("SELECT key,value FROM kv WHERE key LIKE 'health:%' OR key LIKE 'lock:%'")?;
    for row in q.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))? {
        let (key, v) = row?;
        health.insert(key, serde_json::from_str(&v)?);
    }
    Ok(json!({
        "mode":"paper","live":false,"feed":db::get::<String>(c,"feed")?,
        "running":beat.is_some_and(|t|now()-t<15000&&t>0),
        "heartbeat":beat.filter(|t|*t>0).map(bjt),"head":db::get::<Value>(c,"head")?,
        "wallets":w.seeds().len(),"signals":w.signals().len(),"accounts":g.accounts.len(),"candidates":g.candidates.len(),
        "paused":db::flag(c,"pause")?,"emergency":db::flag(c,"emergency")?,"reorg":db::flag(c,"reorg")?,
        "pending":db::pending(c,None)?,"portfolio":Portfolio::load(c,cfg,now())?,
        "telegram":if db::get::<Vec<i64>>(c,"routes")?.is_some_and(|v|!v.is_empty()){"enabled"}else{"preview"},
        "delivery":db::notifications(c)?,"metrics":db::metrics(c,false)?,"sources":health,
    }))
}
async fn shutdown() -> Result<()> {
    #[cfg(unix)]
    {
        let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
        tokio::select! {v=tokio::signal::ctrl_c()=>v?,_=term.recv()=>{}}
    }
    #[cfg(not(unix))]
    tokio::signal::ctrl_c().await?;
    Ok(())
}
async fn heartbeat(path: &Path) -> Result<()> {
    let c = db::open(path)?;
    loop {
        db::put(&c, "heartbeat", &now())?;
        tokio::time::sleep(Duration::from_secs(4)).await
    }
}
async fn serve(path: &Path, cfg: Config, w: Watchlist, markets: &Path) -> Result<()> {
    let instance = File::options()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(path.with_extension("lock"))?;
    instance.try_lock().context("数据目录已有运行实例")?;
    let bot = Bot::load(&cfg)?;
    let feed = env::var("FEED").unwrap_or_else(|_| "offline".into());
    ensure!(
        matches!(feed.as_str(), "offline" | "network"),
        "FEED 只接受 offline 或 network"
    );
    let ms = net::load_markets(markets)?;
    let service = if feed == "network" {
        Some(Network::new(
            path,
            cfg.clone(),
            w.clone(),
            ReadClients::load()?,
            ms,
        )?)
    } else {
        None
    };
    let mut c = db::open(path)?;
    db::write(&mut c, |c| {
        bot.install(c)?;
        db::put(c, "heartbeat", &now())?;
        db::put(c, "feed", &feed)?;
        c.execute("DELETE FROM kv WHERE key LIKE 'health:%'", [])?;
        if cfg.telegram_notify_startup {
            let t = now();
            db::emit(
                c,
                &format!("startup:{t}"),
                "机器人启动",
                t,
                &format!(
                    "数据源 {feed}，{} 个初始钱包，模拟信号 {} 个。实盘关闭。",
                    w.seeds().len(),
                    w.signals().len()
                ),
            )?;
        }
        Ok(())
    })?;
    println!(
        "PAPER | {feed} | {} 钱包 | {} 模拟信号 | Telegram {}",
        w.seeds().len(),
        w.signals().len(),
        if bot.enabled() {
            "已启用"
        } else {
            "仅预览"
        }
    );
    let result = tokio::select! {
        res=shutdown()=>res,
        res=heartbeat(path)=>res,
        res=bot.run_sender(path)=>res,
        res=bot.run_commands(path),if bot.polls()=>res,
        res=async{match &service{Some(net)=>net.run().await,None=>std::future::pending().await}}=>res
    };
    db::put(&c, "heartbeat", &0)?;
    result
}

#[tokio::main(worker_threads = 4)]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    ensure!(
        env::var("MODE").unwrap_or_else(|_| "paper".into()) == "paper",
        "仅允许 MODE=paper，不加载交易密钥"
    );
    let cfg = Config::load(cli.config)?;
    let w = Watchlist::load(cli.watchlist)?;
    let command = cli.command.unwrap_or(Command::Run);
    if let Command::Replay {
        fixtures,
        simulation,
    } = command
    {
        return print(replay::run(&fixtures, &read_json(simulation)?, &cfg, &w)?);
    }
    if let Command::TgChats = command {
        return print(Bot::chat_ids(&cfg).await?);
    }
    if let Command::TgTest = command {
        let bot = Bot::load(&cfg)?;
        let mut mem = db::memory()?;
        bot.install(&mem)?;
        db::emit(
            &mem,
            "test",
            "提醒测试",
            now(),
            "Predict 集群监控测试消息，实盘关闭。",
        )?;
        while bot.deliver(&mut mem).await? {}
        let report = db::notifications(&mem)?;
        print(report.clone())?;
        ensure!(
            report.get("failed").is_none() && report.get("queued").is_none(),
            "Telegram 测试没有全部成功"
        );
        return Ok(());
    }
    let dir = cli
        .data_dir
        .or_else(|| env::var_os("DATA_DIR").map(PathBuf::from))
        .unwrap_or_else(|| PathBuf::from("data"));
    fs::create_dir_all(&dir)?;
    let path = dir.join(db::DATABASE);
    if matches!(command, Command::Run) {
        return serve(&path, cfg, w, &cli.markets).await;
    }
    let mut c = db::open(&path)?;
    match command {
        Command::Watch => {
            let g = Graph::load(&c, &w)?;
            print(
                json!({"accounts":g.accounts,"pending":g.candidates,"paths":g.paths,"public":g.public}),
            )
        }
        Command::Balances => {
            let g = Graph::load(&c, &w)?;
            print(
                json!({"as_of_block":db::get::<Value>(&c,"head")?,"balances":g.balances,"external_above":g.external_above(&cfg),"marks":db::get::<Value>(&c,"balance_report")?}),
            )
        }
        Command::Alerts => {
            let mut q =
                c.prepare("SELECT kind,created_ms,body FROM alerts ORDER BY rowid DESC LIMIT 20")?;
            let rows=q.query_map([],|r|Ok(json!({"kind":r.get::<_,String>(0)?,"time":bjt(r.get(1)?),"text":r.get::<_,String>(2)?})))?.collect::<rusqlite::Result<Vec<_>>>()?;
            print(json!(rows))
        }
        Command::Health => {
            ensure!(
                db::get::<i64>(&c, "heartbeat")?
                    .is_some_and(|t| t > 0 && (0..15000).contains(&(now() - t))),
                "运行心跳失效"
            );
            Ok(())
        }
        Command::Pause | Command::Emergency | Command::Resume => {
            let action = match command {
                Command::Pause => Control::Pause,
                Command::Emergency => Control::Emergency,
                _ => Control::Resume,
            };
            db::write(&mut c, |c| {
                db::control(c, action)?;
                let time = now();
                let status = match action {
                    Control::Pause => "暂停新开仓",
                    Control::Emergency => "紧急停止",
                    Control::Resume => "本地恢复",
                };
                db::emit(
                    c,
                    &format!("control:{action:?}:{time}"),
                    status,
                    time,
                    &Portfolio::load(c, &cfg, time)?.summary(),
                )?;
                Ok(())
            })?;
            print(status(&c, &cfg, &w)?)
        }
        Command::Status => print(status(&c, &cfg, &w)?),
        _ => unreachable!(),
    }
}
