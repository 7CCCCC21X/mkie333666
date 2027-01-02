use anyhow::{Context, Result, ensure};
use clap::{Parser, Subcommand};
use predict_cluster::{
    ahead, check,
    config::{Config, Watchlist, read_json},
    db::{self, Control},
    follow,
    monitor::Graph,
    net::{self, Network, http::ReadClients},
    orders::{self, Portfolio},
    replay,
    report::status,
    review, risk,
    telegram::{Bot, Page},
    units::{bjt, now},
    web,
};
use serde_json::{Value, json};
use std::{
    env, fs,
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

#[derive(Parser)]
#[command(
    name = "predict-cluster",
    version,
    about = "Predict 集群监控、Telegram 提醒和跟单，默认离线模拟。"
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
    Run {
        /// 只读对账模式：仅同步链上成交、更新目标持仓与核对未决订单，严禁提交任何新买单或卖单
        #[arg(long, default_value_t = false)]
        reconcile_only: bool,
    },
    /// 验证样本、三遍回放并报告模拟结果，无需密钥
    Replay {
        #[arg(long, default_value = "fixtures")]
        fixtures: PathBuf,
        #[arg(long, default_value = "simulation.json")]
        simulation: PathBuf,
    },
    /// 用已保存的实际盘口和确认成交比较额外延迟及单双账号信号
    Compare {
        /// 数字市场 ID，省略时选择最新有成交且已结算的市场
        #[arg(long)]
        market: Option<String>,
        /// 对账本内所有完整已结算场次做延迟/追价/模式全参数敏感性扫描（含样本外切分）
        #[arg(long, default_value_t = false)]
        sweep: bool,
        /// 对仓库历史成交样本（配合成静态盘口）执行敏感性扫描，仅用于离线验证
        #[arg(long, default_value_t = false)]
        fixture_sweep: bool,
    },
    /// 查看策略仓位、数据源、状态及延迟分位数
    Status,
    /// 全面检查：运行、版本、数据源、市场、资金、持仓、信号、延迟和提醒，与 Telegram /check 相同
    Report,
    /// 最近决策：跟随钱包最近 10 笔实时成交跟了没有、没跟的原因，与 Telegram /decisions 相同
    Decisions,
    /// 订单持仓：现金、持仓和最近 8 笔订单的结果，与 Telegram /orders 相同
    Orders,
    /// 复盘：今天每一期的盈亏、胜率、跟单对象的成绩和没跟的原因，与 Telegram /review 相同
    Review,
    /// 份额核对：按跟单对象列出对方买入的份额、我们买上的份额和其余份额没跟的原因，与 Telegram /shares 相同
    Shares {
        /// 哪一天：昨天、前天或 2026-12-18 这样的日期，省略是今天
        day: Option<String>,
    },
    /// 谁跟得快：本机器人和其他观察账号的买入，比跟单对象的第一笔主动买入晚几个区块，没跟到的也算，与 Telegram /race 相同
    Race {
        /// 看多久：12小时、3天这样的写法，最多 7 天，省略是最近 24 小时
        time: Option<String>,
    },
    /// 提前看：节点提前推送的平台结算交易里，跟单对象的成交能早多久看到、按它提前下了几单，与 Telegram /ahead 相同。开关在 Telegram 私信里（/ahead、/aheadbuy）
    Ahead {
        /// 哪一天：昨天、前天或 2026-12-18 这样的日期，省略是今天
        day: Option<String>,
    },
    /// 跟单质量与盈亏归因：目标原始 vs 我方跟单表现、滑点、手续费与亏钱原因诊断，与 Telegram /quality 相同
    Quality,
    /// 停机提示：开仓暂停、紧急停止或链重组停机时，说明原因和解除办法；都没有就不输出
    Stops,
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
    /// 紧急停止全部自动动作
    Emergency,
    /// 本地解除暂停和紧急停止。链重组停机要先 recover，冻结的市场不会解锁
    Resume,
    /// 解除链重组停机：先说明会做什么，加 yes 才执行。买卖仍然停着，之后再 resume
    Recover {
        /// 确认解除
        #[arg(value_parser = ["yes"], value_name = "yes")]
        confirm: Option<String>,
    },
    /// 实盘：列出没有结果的订单、原因和了结后的账，加 yes 才按这个账了结。不下单也不撤单
    Settle {
        /// 确认了结
        #[arg(value_parser = ["yes"], value_name = "yes")]
        confirm: Option<String>,
    },
    /// 实盘预检：只读核对私钥、钱包类型、签名人、余额、授权和交易所登录，不下单。需要 MODE=live
    LiveCheck,
    /// 测速：实测出块到下单各阶段的耗时，结果存入账本以便复盘。需要 BSC_RPC 和 BSC_WSS
    Latency {
        /// 监听链上成交的秒数
        #[arg(long, default_value_t = 60, value_parser = clap::value_parser!(u64).range(10..=600))]
        seconds: u64,
    },
    /// 启动网页控制台：看板、暂停和紧急停止，默认只接受本机连接
    Web {
        /// 监听地址
        #[arg(long, default_value = "127.0.0.1:8787")]
        bind: SocketAddr,
        /// 只显示访问令牌，首次使用时生成，不启动服务
        #[arg(long)]
        print_token: bool,
    },
    /// 安全压缩数据库：清空历史 books 盘口快照并回收磁盘空间，完整保留所有订单/决策/复盘/配置
    Compact {
        /// 可选保留最近 N 小时的盘口快照（默认 0，清空全部历史 books 以最大程度回收磁盘）
        #[arg(long, default_value_t = 0)]
        keep_books_hours: u32,
    },
}
fn print(value: Value) -> Result<()> {
    println!("{}", serde_json::to_string_pretty(&value)?);
    Ok(())
}
/// A new data directory is private to the account that runs the bot, as the systemd
/// unit already ensures with UMask=0077. An existing one keeps its mode.
fn private_dir(dir: &Path) -> Result<()> {
    let mut builder = fs::DirBuilder::new();
    builder.recursive(true);
    #[cfg(unix)]
    std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
    Ok(builder.create(dir)?)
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
/// What the daily report needs: the settings it reports against and its minute.
type Daily = (Config, Watchlist, i64);
async fn heartbeat(path: &Path, daily: Option<Daily>, lease_id: String) -> Result<()> {
    let con = Arc::new(std::sync::Mutex::new(db::open(path)?));
    let mut retry = db::Retry::new("运行心跳");
    let mut failing = false;
    let mut last_prune = std::time::Instant::now();
    loop {
        let beat_res = {
            let con = con.clone();
            let lid = lease_id.clone();
            tokio::task::spawn_blocking(move || {
                let mut c = con
                    .lock()
                    .map_err(|_| anyhow::anyhow!("心跳数据库连接锁异常"))?;
                let t = now();
                db::write(&mut c, |tx| {
                    db::put(tx, "heartbeat", &t)?;
                    db::renew_exec_lease(tx, &lid, t)?;
                    Ok(())
                })
            })
            .await
            .context("心跳任务异常退出")?
        };
        if let Err(ref e) = beat_res
            && e.downcast_ref::<db::ExecLeaseLost>().is_some()
        {
            return beat_res;
        }
        retry.step(beat_res)?;
        // A report that could not be queued waits for the next beat. It never stops
        // the bot, and says so once per run of failures.
        if let Some((cfg, w, at)) = &daily {
            let (con, cfg, w, at) = (con.clone(), cfg.clone(), w.clone(), *at);
            let res = tokio::task::spawn_blocking(move || {
                let mut c = con
                    .lock()
                    .map_err(|_| anyhow::anyhow!("心跳数据库连接锁异常"))?;
                check::daily(&mut c, &cfg, &w, now(), at)
            })
            .await
            .context("每日巡检任务异常退出")?;
            match res {
                Ok(_) => failing = false,
                Err(e) if !failing => {
                    failing = true;
                    eprintln!("每日巡检暂时没有发出，稍后重试：{e:#}");
                }
                Err(_) => {}
            }
        }
        // Hourly bounded pruning of high-volume non-ledger tables (old books, market_frames,
        // unmapped/signer raw noise) plus passive WAL checkpoint to keep 7x24 disk use bounded.
        if last_prune.elapsed() >= Duration::from_secs(3600) {
            last_prune = std::time::Instant::now();
            let con = con.clone();
            let _ = tokio::task::spawn_blocking(move || {
                if let Ok(mut c) = con.lock() {
                    let at = now();
                    match db::prune(&mut c, at) {
                        Ok(s) => {
                            let _ = db::put(
                                &c,
                                "last_prune",
                                &serde_json::json!({
                                    "time_ms": at,
                                    "books": s.books,
                                    "market_frames": s.market_frames,
                                    "raw_noise": s.raw_noise,
                                }),
                            );
                        }
                        Err(e) => eprintln!("历史快照定期清理失败（不影响交易）：{e:#}"),
                    }
                }
            })
            .await;
        }
        tokio::time::sleep(Duration::from_secs(4)).await
    }
}
async fn serve(
    path: &Path,
    cfg: Config,
    w: Watchlist,
    markets: &Path,
    executor: Option<String>,
    reconcile_only: bool,
) -> Result<()> {
    let live = executor.is_some();
    let label = if live {
        if reconcile_only {
            "LIVE-RECONCILE-ONLY"
        } else {
            "LIVE"
        }
    } else if reconcile_only {
        "PAPER-RECONCILE-ONLY"
    } else {
        "PAPER"
    };
    let _instance = db::lock_runner(path).context("数据目录已有运行实例或维护任务")?;
    let lease_id = db::new_instance_id();
    let bot = {
        let (cfg, w) = (cfg.clone(), w.clone());
        Bot::load(&cfg)?
            .with_settings(cfg.clone(), w.clone())
            .with_pages(Arc::new(move |c, page| match page {
                Page::Check => check::text(c, &cfg, &w, now()),
                Page::Decisions => check::decisions(c, &cfg, &w, now()),
                Page::Orders => check::orders(c, &cfg, &w, now()),
                Page::Review => review::page(c, &cfg, &w, now()),
                Page::Missed => review::missed_page(c, &cfg, &w, "", now()),
                Page::Rank => review::rank_page(c, &w, now()),
                Page::Quality => review::quality_page(c, &cfg, &w, now()),
                Page::List => follow::text(c, &cfg, &w),
            }))
    };
    let daily = check::daily_at(&cfg)?.map(|at| (cfg.clone(), w.clone(), at));
    let feed = env::var("FEED").unwrap_or_else(|_| "offline".into());
    ensure!(
        matches!(feed.as_str(), "offline" | "network"),
        "FEED 只接受 offline 或 network"
    );
    let ms = net::load_markets(markets)?;
    // Host names only, for the full check: a node address can carry an access key.
    let (mut nodes, mut ahead_nodes) = (None, vec![]);
    let service = if feed == "network" {
        let clients = ReadClients::load()?;
        nodes = Some(clients.hosts());
        ahead_nodes = clients.ahead_hosts();
        let net = Network::new(path, cfg.clone(), w.clone(), clients, ms)?;
        net.set_full_book_archive(net::archive_books_enabled());
        Some(net)
    } else {
        None
    };
    #[cfg(feature = "exchange")]
    let service = match (service, executor.as_deref()) {
        (Some(mut net), Some(wallet)) => {
            net.attach_exchange_with_lease(wallet, Some(lease_id.clone()), reconcile_only)?;
            Some(net)
        }
        (None, Some(_)) => anyhow::bail!("实盘需要只读行情和持仓核对"),
        (svc, None) => svc,
    };
    let mut c = db::open(path)?;
    let signals = db::write(&mut c, |c| {
        ensure!(
            db::get::<bool>(c, "live")?.is_none_or(|v| v == live),
            "拒绝混用实盘与模拟账本"
        );
        let t0 = now();
        db::acquire_exec_lease(c, &lease_id, label, reconcile_only, t0)?;
        db::put(c, "live", &live)?;
        db::put(c, "reconcile_only", &reconcile_only)?;
        db::put(c, "wallet_ready", &false)?;
        db::put(c, "funds_ready", &false)?;
        if let Some(wallet) = executor.as_ref() {
            ensure!(
                db::get::<String>(c, "executor")?.is_none_or(|x| x == *wallet),
                "执行钱包与账本不符"
            );
            db::put(c, "executor", wallet)?;
        }
        bot.install(c)?;
        risk::adopt(c, &cfg, t0)?;
        if live && orders::live_cash(c)?.is_some() && !db::pending(c, None)? {
            orders::Portfolio::load(c, &cfg, t0)?.save(c)?;
        }
        follow::adopt(c, &cfg, &w, &follow::configured(&cfg, &w, live), t0)?;
        let signals = follow::list(c, &cfg, &w)?.len();
        db::put(c, "heartbeat", &t0)?;
        db::put(c, "started", &t0)?;
        check::record_build(c)?;
        db::put(c, "feed", &feed)?;
        db::put(c, ahead::NODES, &ahead_nodes)?;
        match &nodes {
            Some(n) => db::put(c, "nodes", n)?,
            None => {
                c.execute("DELETE FROM kv WHERE key='nodes'", [])?;
            }
        }
        for (lo, hi) in [
            ("health:", "health;"),
            ("why:", "why;"),
            ("outage:", "outage;"),
        ] {
            c.execute("DELETE FROM kv WHERE key>?1 AND key<?2", [lo, hi])?;
        }
        if cfg.telegram_notify_startup {
            let t = now();
            db::emit(
                c,
                &format!("startup:{t}"),
                "机器人启动",
                t,
                &format!(
                    "模式 {label}{}，数据源 {feed}，{} 个初始钱包，跟单 {signals} 个账号，版本 {}。",
                    if reconcile_only {
                        "（仅对账只读模式，不自动下单）"
                    } else {
                        ""
                    },
                    w.seeds().len(),
                    check::version()
                ),
            )?;
        }
        Ok(signals)
    })?;
    // Before anything trades.
    db::take_stops(&mut c, path, None, now())?;
    println!(
        "{label} | {feed} | {} 钱包 | 跟单 {signals} 个账号 | Telegram {} | 版本 {}",
        w.seeds().len(),
        if bot.enabled() {
            "已启用"
        } else {
            "仅预览"
        },
        check::version()
    );
    let result = tokio::select! {
        res=shutdown()=>res,
        res=heartbeat(path,daily,lease_id.clone())=>res,
        res=bot.run_sender(path)=>res,
        res=bot.run_commands(path),if bot.polls()=>res,
        res=async{match &service{Some(net)=>net.run().await,None=>std::future::pending().await}}=>res
    };
    // Book snapshots wait a moment to share a commit. Keep the last ones on the way out.
    let archived = match &service {
        Some(net) => net.flush_books_force().await,
        None => Ok(()),
    };
    let _ = db::write(&mut c, |tx| {
        db::put(tx, "heartbeat", &0)?;
        db::put(tx, "reconcile_only", &false)?;
        db::release_exec_lease(tx, &lease_id)
    });
    result.and(archived)
}

type Settings = (Config, Watchlist, Option<String>);
/// What every command but the live kill switch needs. In live mode this includes the
/// separate risk file, the local confirmation and the allowlist.
fn settings(config: &Path, watchlist: &Path, live: bool) -> Result<Settings> {
    let cfg = Config::load(config)?;
    let w = Watchlist::checked(watchlist, live)?;
    #[cfg(feature = "exchange")]
    if live {
        let mut cfg = cfg;
        let address = net::exchange::configure(&mut cfg, &w)?;
        return Ok((cfg, w, Some(address)));
    }
    Ok((cfg, w, None))
}
const LIVE_DATABASE: &str = "predict-rust-live.sqlite";
/// Opens the ledger for one command, with the lock that keeps a compaction from replacing
/// the file meanwhile. A compaction does not turn a `stop` away: that is kept beside the
/// ledger, so that it holds even if this is closed, and goes in as soon as it can.
fn ledger(path: &Path, stop: Option<Control>) -> Result<(fs::File, rusqlite::Connection)> {
    let lock = match (db::lock_shared(path), stop) {
        (Err(_), Some(stop)) => {
            db::leave_stop(path, stop)?;
            eprintln!(
                "正在压缩数据库。{}已经记下，压缩完成后写入账本，请稍候。现在关掉窗口也不会丢。",
                stop.title()
            );
            db::wait_shared(path)?
        }
        (lock, _) => lock?,
    };
    let mut c = db::open(path)?;
    db::take_stops(&mut c, path, stop, now())?;
    Ok((lock, c))
}
/// Live pause, emergency stop and the health check act on the live ledger alone. A risk
/// file, allowlist or confirmation that no longer loads must not keep the local kill
/// switch or the container health check from working while the resident process trades
/// with the settings it started with. Resume still needs every setting.
fn live_control(dir: &Path, command: &Command, settings: Result<Settings>) -> Result<()> {
    let path = dir.join(LIVE_DATABASE);
    ensure!(path.is_file(), "未初始化实盘账本");
    if matches!(command, Command::Health) {
        let c = db::open_readonly(&path)?;
        ensure!(db::flag(&c, "live")?, "账本模式不符");
        ensure!(db::running(&c, now())?, "运行心跳失效");
        return Ok(());
    }
    let action = match command {
        Command::Pause => Control::Pause,
        _ => Control::Emergency,
    };
    let title = action.title();
    let (_lock, mut c) = ledger(&path, Some(action))?;
    ensure!(db::flag(&c, "live")?, "账本模式不符");
    db::write(&mut c, |c| {
        db::control(c, action)?;
        let time = now();
        let summary = match &settings {
            Ok((cfg, ..)) => Portfolio::load(c, cfg, time).ok().map(|p| p.summary()),
            Err(_) => None,
        };
        db::emit(
            c,
            &format!("control:{action:?}:{time}"),
            title,
            time,
            summary
                .as_deref()
                .unwrap_or("实盘配置当前无法读取，本条提醒不含持仓摘要。"),
        )?;
        Ok(())
    })?;
    match settings {
        Ok((cfg, w, _)) => print(status(&c, &cfg, &w)?),
        Err(e) => {
            eprintln!("已{title}。实盘配置当前无法读取，修复前不能启动或恢复：{e:#}");
            print(json!({
                "mode": "live",
                "paused": db::flag(&c, "pause")?,
                "emergency": db::flag(&c, "emergency")?,
            }))
        }
    }
}
/// Asks the running service to lift a reorganisation stop, or says what that would do. Like
/// the kill switch, this needs the ledger alone.
fn recover(path: &Path, live: bool, confirmed: bool) -> Result<()> {
    ensure!(path.is_file(), "还没有账本");
    let (_lock, mut c) = ledger(path, None)?;
    ensure!(db::flag(&c, "live")? == live, "账本模式不符");
    println!(
        "{}",
        db::write(&mut c, |c| net::chain::request_recovery(c, confirmed))?
    );
    Ok(())
}

#[tokio::main(worker_threads = 4)]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    let live = match env::var("MODE").as_deref() {
        Ok("paper") | Err(env::VarError::NotPresent) => false,
        Ok("live") if cfg!(feature = "exchange") => true,
        _ => anyhow::bail!("当前构建或参数不支持该运行模式。默认仅允许 MODE=paper"),
    };
    let command = cli.command.unwrap_or(Command::Run {
        reconcile_only: false,
    });
    ensure!(
        !live
            || !matches!(
                command,
                Command::Replay { .. }
                    | Command::Compare { .. }
                    | Command::TgTest
                    | Command::TgChats
            ),
        "回放、延迟对比和通知调试只能使用 MODE=paper"
    );
    let dir = cli
        .data_dir
        .clone()
        .or_else(|| env::var_os("DATA_DIR").map(PathBuf::from))
        .unwrap_or_else(|| PathBuf::from("data"));
    if let Command::Compact { keep_books_hours } = command {
        let path = dir.join(if live { LIVE_DATABASE } else { db::DATABASE });
        // Another command may just be running. It is done in a moment.
        let wait = Duration::from_secs(15);
        return print(db::compact(&path, keep_books_hours, now(), wait)?);
    }
    if let Command::Recover { confirm } = &command {
        let path = dir.join(if live { LIVE_DATABASE } else { db::DATABASE });
        return recover(&path, live, confirm.is_some());
    }
    if live
        && matches!(
            command,
            Command::Pause | Command::Emergency | Command::Health
        )
    {
        let loaded = settings(&cli.config, &cli.watchlist, true);
        return live_control(&dir, &command, loaded);
    }
    let (cfg, w, executor) = settings(&cli.config, &cli.watchlist, live)?;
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
            "Predict 集群监控测试消息：提醒已送达。",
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
    if let Command::LiveCheck = command {
        #[cfg(feature = "exchange")]
        if let Some(wallet) = executor.as_deref() {
            // Check the limits the start puts in force. Those set on the web console stay
            // unless the risk file changed.
            let mut cfg = cfg;
            let ledger = dir.join(LIVE_DATABASE);
            let mut console = false;
            let mut total_loss = predict_cluster::units::ZERO;
            let configured = follow::configured(&cfg, &w, true);
            let mut follows = configured.clone();
            let mut refused_follows = Vec::new();
            let mut preflight_ctx = net::exchange::PreflightContext::default();
            if ledger.is_file() {
                let c = db::open_readonly(&ledger)?;
                ensure!(db::flag(&c, "live")?, "实盘账本模式不符");
                ensure!(
                    db::get::<String>(&c, "executor")?.is_none_or(|x| x == wallet),
                    "执行钱包与现有实盘账本不符"
                );
                let next = risk::next_start(&c, &cfg)?;
                // Only what the file holds. A setting made on the console or in the chat
                // alone does not make the limits below the console's.
                console = !next.file_limits_same(&cfg);
                total_loss = next.total_loss;
                next.apply(&mut cfg);
                preflight_ctx.has_open_positions = Portfolio::load(&c, &cfg, now())?
                    .positions
                    .values()
                    .any(|p| p.qty >= predict_cluster::protocol::MIN_SHARES);
                preflight_ctx.has_unresolved_orders = db::pending(&c, None)?;
                preflight_ctx.has_wallet_ratio_rule = risk::wallet_rules(&c)?
                    .values()
                    .any(|r| r.ratio.is_some_and(|v| v > predict_cluster::units::ZERO));
                let merge = follow::next_start_detail(&c, &cfg, &configured)?;
                follows = merge.list;
                refused_follows = merge.refused;
            }
            let mut report =
                net::exchange::check_with_context(&cfg, &w, wallet, preflight_ctx).await?;
            let settings = Bot::load(&cfg).and_then(|_| check::daily_at(&cfg));
            check::refuse_settings(&mut report, settings.map(drop));
            // The accounts the start will follow, the console's changes included.
            report["signals"] = json!(follows.len());
            report["signals_limit"] = json!(follow::MOST);
            if !refused_follows.is_empty()
                && let Some(notes) = report["notes"].as_array_mut()
            {
                notes.push(json!(format!(
                    "跟单账号已满 {} 个，本次配置新增的 {} 个账号将被拒绝（不会裁剪已有跟单名单）",
                    follow::MOST,
                    refused_follows.len()
                )));
            }
            if follows != configured
                && let Some(notes) = report["notes"].as_array_mut()
            {
                notes.push(json!(format!(
                    "跟单名单含网页控制台的改动：启动后跟单 {} / {} 个账号，LIVE_ALLOWLIST 里是 {} 个。在控制台“集群”页可以查看和修改",
                    follows.len(),
                    follow::MOST,
                    configured.len()
                )));
            }
            // With the amounts, so that an edited risk file can be checked before start. The
            // file's capital limits nothing: the wallet's whole balance can be used.
            report["limits"] = json!({
                "max_order": cfg.max_order,
                "max_market": cfg.max_market,
                "max_markets": cfg.max_markets,
                "daily_loss": cfg.loss,
                "trigger": cfg.trigger,
                "fixed": cfg.fixed,
                "ratio": cfg.ratio,
                "source": if console { "网页控制台" } else { "风控文件" },
            });
            // Set on the console alone.
            if total_loss > predict_cluster::units::ZERO {
                report["limits"]["total_loss"] = json!(total_loss);
            }
            if console && let Some(notes) = report["notes"].as_array_mut() {
                notes.push(json!(
                    "资金类风控沿用网页控制台改过的数值，风控文件没改过。想换回文件里的数值，在控制台改回，或者改风控文件后再 start"
                ));
            }
            print(report.clone())?;
            ensure!(
                report["ready"] == true,
                "实盘预检未通过，请按 problems 逐项处理"
            );
            return Ok(());
        }
        anyhow::bail!("实盘预检需要 exchange 构建和 MODE=live");
    }
    if matches!(command, Command::Settle { .. }) {
        // A paper order is booked together with its decision and never waits for a result.
        ensure!(live, "了结订单只用于实盘，需要 exchange 构建和 MODE=live");
    }
    if let Command::Compare {
        market,
        sweep,
        fixture_sweep,
    } = command
    {
        if fixture_sweep {
            return print(predict_cluster::study::sweep_fixture(
                Path::new("fixtures"),
                &read_json("simulation.json")?,
                &cfg,
                &w,
                predict_cluster::protocol::Direction::U,
            )?);
        }
        if sweep {
            return print(predict_cluster::study::sweep_archive(
                &dir.join(db::DATABASE),
                &cfg,
                &w,
            )?);
        }
        return print(predict_cluster::study::compare(
            &dir.join(db::DATABASE),
            &cfg,
            &w,
            market.as_deref(),
        )?);
    }
    private_dir(&dir)?;
    let path = dir.join(if live { LIVE_DATABASE } else { db::DATABASE });
    if let Command::Run { reconcile_only } = command {
        let env_reconcile = env::var("RECONCILE_ONLY").ok().is_some_and(|v| {
            matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "yes" | "true")
        });
        return serve(
            &path,
            cfg,
            w,
            &cli.markets,
            executor,
            reconcile_only || env_reconcile,
        )
        .await;
    }
    if matches!(command, Command::Health) {
        ensure!(path.is_file(), "运行心跳失效");
        let c = db::open_readonly(&path)?;
        ensure!(
            db::flag(&c, "live")? == live && db::get::<String>(&c, "executor")? == executor,
            "账本模式或执行钱包不符"
        );
        ensure!(db::running(&c, now())?, "运行心跳失效");
        return Ok(());
    }
    if live {
        ensure!(path.is_file(), "未初始化实盘账本");
    }
    let action = match command {
        Command::Pause => Some(Control::Pause),
        Command::Emergency => Some(Control::Emergency),
        Command::Resume => Some(Control::Resume),
        _ => None,
    };
    let stop = action.filter(|a| *a != Control::Resume);
    // The web console keeps this lock for as long as it runs (A14).
    let (_lock, mut c) = ledger(&path, stop)?;
    ensure!(
        db::flag(&c, "live")? == live && db::get::<String>(&c, "executor")? == executor,
        "账本模式或执行钱包不符"
    );
    if let Some(action) = action {
        db::write(&mut c, |c| {
            db::control(c, action)?;
            let time = now();
            db::emit(
                c,
                &format!("control:{action:?}:{time}"),
                action.title(),
                time,
                &format!(
                    "{}{}",
                    Portfolio::load(c, &cfg, time)?.summary(),
                    risk::TotalLoss::below(c)
                ),
            )?;
            Ok(())
        })?;
        return print(status(&c, &cfg, &w)?);
    }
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
        Command::Health | Command::Recover { .. } => unreachable!(),
        Command::Status => print(status(&c, &cfg, &w)?),
        Command::Stops => {
            print!("{}", check::stops_text(&c, now())?);
            Ok(())
        }
        Command::Report
        | Command::Decisions
        | Command::Orders
        | Command::Review
        | Command::Shares { .. }
        | Command::Race { .. }
        | Command::Ahead { .. }
        | Command::Quality => {
            // One snapshot, while the service keeps writing.
            let tx = c.transaction()?;
            let page = match command {
                Command::Decisions => check::decisions(&tx, &cfg, &w, now())?,
                Command::Orders => check::orders(&tx, &cfg, &w, now())?,
                Command::Review => review::page(&tx, &cfg, &w, now())?,
                Command::Shares { day } => {
                    review::shares_page(&tx, &cfg, &w, day.as_deref().unwrap_or(""), now())?
                }
                Command::Race { time } => predict_cluster::race::page(
                    &tx,
                    &cfg,
                    &w,
                    time.as_deref().unwrap_or(""),
                    now(),
                )?,
                Command::Ahead { day } => {
                    let on = predict_cluster::risk::Risk::watches_ahead(&tx)?;
                    let copied = follow::copied(&tx, &cfg, &w)?;
                    ahead::page(&tx, on, &copied, day.as_deref().unwrap_or(""), now())?
                }
                Command::Quality => review::quality_page(&tx, &cfg, &w, now())?,
                _ => check::text(&tx, &cfg, &w, now())?,
            };
            println!("{page}");
            Ok(())
        }
        #[cfg(feature = "exchange")]
        Command::Settle { confirm } => {
            let text = net::exchange::settle(&mut c, &cfg, confirm.is_some(), now())?;
            println!("{text}");
            Ok(())
        }
        Command::Latency { seconds } => {
            let http = ReadClients::load()?;
            println!("测速中，约需 {} 秒……", seconds + 5);
            let report = net::latency::run(&mut c, &dir, &cfg, &http, seconds).await?;
            print!("{}", net::latency::text(&report));
            Ok(())
        }
        Command::Web { bind, print_token } => {
            let (token, file) = web::token(&dir)?;
            if print_token {
                println!("{token}");
                return Ok(());
            }
            let hosts = web::extra_hosts(&env::var("WEB_HOSTS").unwrap_or_default())?;
            let app = web::App::new(&path, cfg, w, live, &token, bind, hosts)?;
            drop(c);
            let listener = tokio::net::TcpListener::bind(bind)
                .await
                .with_context(|| format!("无法监听 {bind}"))?;
            let local = listener.local_addr()?;
            let ledger = if live { "实盘" } else { "模拟" };
            println!("网页控制台 http://{}（{ledger}账本）", web::shown(local));
            match file {
                Some(file) => println!(
                    "访问令牌保存在 {}，也可用 web --print-token 查看",
                    file.display()
                ),
                None => println!("访问令牌来自 WEB_TOKEN"),
            }
            if !local.ip().is_loopback() {
                eprintln!(
                    "注意：正在监听非本机地址 {local}，通信是明文 HTTP。请只经 SSH 隧道、内网或 HTTPS 反向代理访问"
                );
            }
            println!("按 Ctrl+C 停止");
            web::serve(listener, app, shutdown()).await
        }
        _ => unreachable!(),
    }
}
