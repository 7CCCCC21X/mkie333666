use super::*;
use futures_util::future::join_all;
use std::time::Instant;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    sync::oneshot,
};

const TOKEN: &str = "test-token-0123456789-abcdef";

struct Console {
    addr: SocketAddr,
    path: PathBuf,
    app: Arc<App>,
    _dir: tempfile::TempDir,
    _stop: oneshot::Sender<()>,
}
impl Console {
    async fn start(live: bool) -> Result<Self> {
        Self::start_as(live, None).await
    }
    /// A console built from the commit `build`. The test binary itself has none.
    async fn start_as(live: bool, build: Option<&'static str>) -> Result<Self> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("ledger.sqlite");
        let mut c = db::open(&path)?;
        db::write(&mut c, |c| db::put(c, "live", &live))?;
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let mut app = App::new(
            &path,
            Config::load("config.json")?,
            Watchlist::load("watchlist.json")?,
            live,
            TOKEN,
            addr,
            vec!["console.example".into(), CLOUD_SHELL.into()],
        )?;
        if let Some(build) = build {
            Arc::get_mut(&mut app)
                .context("console already shared")?
                .build = build;
        }
        let (stop, stopped) = oneshot::channel::<()>();
        tokio::spawn(serve(listener, app.clone(), async {
            let _ = stopped.await;
            Ok(())
        }));
        Ok(Self {
            addr,
            path,
            app,
            _dir: dir,
            _stop: stop,
        })
    }
    fn host(&self) -> String {
        self.addr.to_string()
    }
    /// A raw request, so that every header is exactly what the test says.
    async fn send(&self, head: &str, body: &str) -> Result<Answer> {
        let mut s = TcpStream::connect(self.addr).await?;
        let request = format!("{head}Connection: close\r\n\r\n{body}");
        s.write_all(request.as_bytes()).await?;
        let mut raw = vec![];
        timeout(Duration::from_secs(10), s.read_to_end(&mut raw)).await??;
        let text = String::from_utf8(raw)?;
        let (top, body) = text.split_once("\r\n\r\n").context("没有响应头")?;
        let mut lines = top.lines();
        let status = lines
            .next()
            .and_then(|l| l.split(' ').nth(1))
            .context("没有状态行")?
            .parse()?;
        let headers = lines
            .filter_map(|l| l.split_once(':'))
            .map(|(k, v)| (k.trim().to_ascii_lowercase(), v.trim().to_owned()))
            .collect();
        Ok(Answer {
            status,
            headers,
            body: serde_json::from_str(body).unwrap_or_else(|_| Value::String(body.into())),
        })
    }
    async fn get(&self, path: &str, token: Option<&str>) -> Result<Answer> {
        let auth = token.map_or(String::new(), |t| format!("Authorization: Bearer {t}\r\n"));
        self.send(
            &format!("GET {path} HTTP/1.1\r\nHost: {}\r\n{auth}", self.host()),
            "",
        )
        .await
    }
    /// A control request the way the console page sends it.
    async fn post(&self, path: &str, extra: &str) -> Result<Answer> {
        let host = self.host();
        self.send(
            &format!(
                "POST {path} HTTP/1.1\r\nHost: {host}\r\nAuthorization: Bearer {TOKEN}\r\nOrigin: http://{host}\r\nSec-Fetch-Site: same-origin\r\nContent-Type: application/json\r\nContent-Length: 2\r\n{extra}"
            ),
            "{}",
        )
        .await
    }
    /// A JSON body sent the way the console page sends it.
    async fn post_json(&self, path: &str, body: &Value) -> Result<Answer> {
        let host = self.host();
        let body = body.to_string();
        self.send(
            &format!(
                "POST {path} HTTP/1.1\r\nHost: {host}\r\nX-Console-Token: {TOKEN}\r\nOrigin: http://{host}\r\nSec-Fetch-Site: same-origin\r\nContent-Type: application/json\r\nContent-Length: {}\r\n",
                body.len()
            ),
            &body,
        )
        .await
    }
    fn flag(&self, key: &str) -> Result<bool> {
        db::flag(&db::open(&self.path)?, key)
    }
    fn risk(&self) -> Result<Risk> {
        Risk::load(&db::open(&self.path)?, &Config::load("config.json")?)
    }
    fn alerts(&self, kind: &str) -> Result<Vec<String>> {
        let c = db::open(&self.path)?;
        let mut q = c.prepare("SELECT body FROM alerts WHERE kind=? ORDER BY rowid")?;
        let rows = q
            .query_map([kind], |r| r.get(0))?
            .collect::<rusqlite::Result<Vec<String>>>()?;
        Ok(rows)
    }
}
struct Answer {
    status: u16,
    headers: Vec<(String, String)>,
    body: Value,
}
impl Answer {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(k, _)| k == name)
            .map(|(_, v)| v.as_str())
    }
    fn hardened(&self) -> bool {
        self.header("content-security-policy") == Some(CSP)
            && self.header("x-frame-options") == Some("DENY")
            && self.header("x-content-type-options") == Some("nosniff")
            && self.header("cache-control") == Some("no-store")
            && self.header("referrer-policy") == Some("no-referrer")
    }
}

#[tokio::test]
async fn pages_are_served_only_under_allowed_host_names() -> Result<()> {
    let s = Console::start(false).await?;
    for (path, kind) in [
        ("/", "text/html; charset=utf-8"),
        ("/app.js", "text/javascript; charset=utf-8"),
        ("/app.css", "text/css; charset=utf-8"),
    ] {
        let a = s.get(path, None).await?;
        assert_eq!((a.status, a.header("content-type")), (200, Some(kind)));
        assert!(a.hardened(), "{path}");
    }
    let port = s.addr.port();
    for host in [
        "localhost".to_owned(),
        "LOCALHOST:1".into(),
        format!("[::1]:{port}"),
        "127.0.0.1".into(),
        // Through an SSH tunnel or a published container port, the port differs.
        "127.0.0.1:9000".into(),
        "console.example".into(),
    ] {
        let a = s
            .send(&format!("GET / HTTP/1.1\r\nHost: {host}\r\n"), "")
            .await?;
        assert_eq!(a.status, 200, "{host}");
    }
    // A rebinding attack uses its own domain name, even with a stolen token.
    for host in [
        format!("attacker.example:{port}"),
        "127.0.0.1.attacker.example".into(),
        "localhost.attacker.example".into(),
        format!("user@127.0.0.1:{port}"),
        "console.example.attacker.example".into(),
        "".into(),
    ] {
        let a = s
            .send(
                &format!(
                    "GET /api/overview HTTP/1.1\r\nHost: {host}\r\nAuthorization: Bearer {TOKEN}\r\n"
                ),
                "",
            )
            .await?;
        assert_eq!(a.status, 421, "{host}");
        assert!(a.hardened() && a.body.get("mode").is_none());
    }
    let host = s.host();
    for head in [
        format!("GET / HTTP/1.1\r\nHost: {host}\r\nHost: attacker.example\r\n"),
        "GET / HTTP/1.0\r\n".into(),
        // Absolute form names the host in the request line, where the check would not look.
        format!("GET http://attacker.example/ HTTP/1.1\r\nHost: {host}\r\n"),
    ] {
        let a = s.send(&head, "").await?;
        assert!(matches!(a.status, 400 | 421), "{head:?} {}", a.status);
    }
    let a = s.get("/missing", None).await?;
    assert!(a.status == 404 && a.hardened());
    let a = s
        .send(
            &format!("POST / HTTP/1.1\r\nHost: {host}\r\nContent-Length: 0\r\n"),
            "",
        )
        .await?;
    assert_eq!((a.status, a.header("allow")), (405, Some("GET")));
    for method in ["PUT", "DELETE", "OPTIONS", "PATCH"] {
        let a = s
            .send(
                &format!("{method} /api/control/pause HTTP/1.1\r\nHost: {host}\r\n"),
                "",
            )
            .await?;
        assert_eq!(
            (a.status, a.header("allow")),
            (405, Some("GET, POST")),
            "{method}"
        );
        // Never a CORS answer that could let another site in.
        assert!(a.header("access-control-allow-origin").is_none() && a.hardened());
    }
    Ok(())
}

#[tokio::test]
async fn every_view_needs_the_token_and_a_wrong_one_is_slow() -> Result<()> {
    let s = Console::start(false).await?;
    let host = s.host();
    let start = Instant::now();
    let denied = join_all(
        [
            String::new(),
            "Authorization: Bearer wrong-token-0123456789\r\n".into(),
            format!("Authorization: Bearer {TOKEN}x\r\n"),
            format!("Authorization: Bearer {}\r\n", &TOKEN[1..]),
            format!("Authorization: Basic {TOKEN}\r\n"),
            format!("Authorization: {TOKEN}\r\n"),
            format!("Authorization: Bearer {TOKEN}\r\nAuthorization: Bearer {TOKEN}\r\n"),
            "Authorization: Bearer \r\n".into(),
        ]
        .map(|auth| {
            let head = format!("GET /api/overview HTTP/1.1\r\nHost: {host}\r\n{auth}");
            let s = &s;
            async move { s.send(&head, "").await }
        }),
    )
    .await;
    for a in denied {
        let a = a?;
        assert_eq!(a.status, 401);
        assert!(a.hardened() && a.body.get("mode").is_none());
    }
    assert!(start.elapsed() >= DENIED);
    // Unknown paths answer only after the token check, like the views.
    assert_eq!(s.get("/api/unknown", None).await?.status, 401);
    assert_eq!(s.get("/api/unknown", Some(TOKEN)).await?.status, 404);
    let a = s
        .send(
            &format!(
                "GET /api/overview HTTP/1.1\r\nHost: {host}\r\nAuthorization: bearer {TOKEN}\r\n"
            ),
            "",
        )
        .await?;
    assert_eq!(a.status, 200);
    let o = &a.body;
    assert_eq!(
        (
            &o["mode"],
            &o["paused"],
            &o["limits"]["max_order"],
            &o["portfolio"]["cash"]
        ),
        (&json!("paper"), &json!(false), &json!("5"), &json!("100"))
    );
    assert!(o["now"].is_i64() && o["metrics"]["samples"] == 0 && o["running"] == false);
    for path in [
        "/api/positions",
        "/api/decisions",
        "/api/alerts",
        "/api/watch",
        "/api/latency",
        "/api/review",
        "/api/review?day=2026-12-16",
        "/api/shares",
        "/api/shares?day=2026-12-16",
    ] {
        let a = s.get(path, Some(TOKEN)).await?;
        assert!(a.status == 200 && a.hardened(), "{path}");
        assert_eq!(
            a.header("content-type"),
            Some("application/json; charset=utf-8")
        );
    }
    let watch = s.get("/api/watch", Some(TOKEN)).await?.body;
    assert_eq!(watch["accounts"].as_array().map(Vec::len), Some(13));
    let a = s
        .send(
            &format!(
                "POST /api/overview HTTP/1.1\r\nHost: {host}\r\nAuthorization: Bearer {TOKEN}\r\nContent-Length: 0\r\n"
            ),
            "",
        )
        .await?;
    assert_eq!((a.status, a.header("allow")), (405, Some("GET")));
    Ok(())
}

/// Cloud Shell's web preview: a per-user name under cloudshell.dev, HTTPS, and a proxy that
/// may add an Authorization header of its own. The page's token header decides.
#[tokio::test]
async fn cloud_shell_preview_reaches_the_console_with_its_own_token_header() -> Result<()> {
    let s = Console::start(true).await?;
    let preview = "8080-cs-123456789-default.cs-asia-east1-cats.cloudshell.dev";
    let a = s
        .send(&format!("GET / HTTP/1.1\r\nHost: {preview}\r\n"), "")
        .await?;
    assert_eq!(a.status, 200);
    let view = |auth: String| {
        let s = &s;
        async move {
            s.send(
                &format!("GET /api/overview HTTP/1.1\r\nHost: {preview}\r\n{auth}"),
                "",
            )
            .await
        }
    };
    for auth in [
        format!("X-Console-Token: {TOKEN}\r\n"),
        format!(
            "X-Console-Token: {TOKEN}\r\nAuthorization: Bearer proxy-credential-0123456789\r\n"
        ),
        format!("Authorization: Bearer {TOKEN}\r\n"),
    ] {
        let a = view(auth.clone()).await?;
        assert_eq!(
            (a.status, &a.body["mode"]),
            (200, &json!("live")),
            "{auth:?}"
        );
    }
    let denied = join_all(
        [
            "X-Console-Token: wrong-token-0123456789\r\n".to_owned(),
            // The page's header decides even when a valid Authorization header comes along.
            format!("X-Console-Token: wrong-token-0123456789\r\nAuthorization: Bearer {TOKEN}\r\n"),
            format!("X-Console-Token: {TOKEN}\r\nX-Console-Token: {TOKEN}\r\n"),
            "X-Console-Token: \r\n".into(),
        ]
        .map(view),
    )
    .await;
    for a in denied {
        assert_eq!(a?.status, 401);
    }
    // Only names Google assigns under the domain, never the domain alone or a look-alike.
    for host in [
        "cloudshell.dev",
        "cloudshell.dev.attacker.example",
        "8080-cs-1.cloudshell.dev.attacker.example",
        "attacker-cloudshell.dev",
    ] {
        let a = s
            .send(
                &format!(
                    "GET /api/overview HTTP/1.1\r\nHost: {host}\r\nX-Console-Token: {TOKEN}\r\n"
                ),
                "",
            )
            .await?;
        assert_eq!(a.status, 421, "{host}");
    }
    // Controls. The proxy may pass on the preview's name as Host or a loopback one of its
    // own, so the browser's Sec-Fetch-Site decides whether the page itself sent them.
    let local = s.host();
    let page = format!("https://{preview}");
    let control = |path: &str, host: &str, origin: &str, site: &str| {
        format!(
            "POST /api/control/{path} HTTP/1.1\r\nHost: {host}\r\nOrigin: {origin}\r\n{site}X-Console-Token: {TOKEN}\r\nContent-Type: application/json\r\nContent-Length: 2\r\n"
        )
    };
    // A page on another preview address is another site to the browser.
    let other = "https://8080-cs-987654321-default.cs-asia-east1-cats.cloudshell.dev";
    for site in ["cross-site", "same-site"] {
        for host in [preview, &local] {
            let site = format!("Sec-Fetch-Site: {site}\r\n");
            let a = s.send(&control("pause", host, other, &site), "{}").await?;
            assert_eq!(a.status, 403, "{site:?} {host}");
            let why = a.body["error"].as_str().unwrap_or_default();
            assert!(why.contains("来自其他网页"), "{why}");
        }
    }
    // Without Sec-Fetch-Site only Origin can tell, and it has to match Host.
    let a = s.send(&control("pause", &local, &page, ""), "{}").await?;
    assert_eq!(a.status, 403);
    let why = a.body["error"].as_str().unwrap_or_default();
    assert!(
        why.contains(&format!("来源 {page} 与访问地址 {local} 不一致")),
        "{why}"
    );
    assert!(!s.flag("pause")? && !s.flag("emergency")?);
    // The page itself, through a proxy that replaced Host with a loopback name.
    let same = "Sec-Fetch-Site: same-origin\r\n";
    let a = s.send(&control("pause", &local, &page, same), "{}").await?;
    assert_eq!((a.status, &a.body["paused"]), (200, &json!(true)));
    // And through one that kept the preview's name.
    let a = s
        .send(&control("emergency", preview, &page, same), "{}")
        .await?;
    assert_eq!((a.status, &a.body["emergency"]), (200, &json!(true)));
    assert!(s.flag("pause")? && s.flag("emergency")?);
    Ok(())
}

#[tokio::test]
async fn controls_follow_the_command_line_rules_and_only_from_the_page() -> Result<()> {
    let s = Console::start(false).await?;
    let host = s.host();
    let a = s.post("/api/control/pause", "").await?;
    assert_eq!((a.status, &a.body["paused"]), (200, &json!(true)));
    assert!(s.flag("pause")? && !s.flag("emergency")?);
    let a = s.post("/api/control/emergency", "").await?;
    assert_eq!((a.status, &a.body["emergency"]), (200, &json!(true)));
    let alerts = s.get("/api/alerts", Some(TOKEN)).await?.body;
    let kinds = alerts
        .as_array()
        .context("alerts")?
        .iter()
        .map(|a| a["kind"].as_str().unwrap_or_default())
        .collect::<Vec<_>>();
    assert_eq!(kinds, ["紧急停止", "暂停新开仓"]);
    assert!(
        alerts[0]["text"]
            .as_str()
            .unwrap_or_default()
            .contains("来自网页控制台")
    );
    assert_eq!(alerts[0]["delivery"], json!({"queued":1}));
    let a = s.post("/api/control/resume", "").await?;
    assert_eq!(
        (a.status, &a.body["paused"], &a.body["emergency"]),
        (200, &json!(false), &json!(false))
    );
    let audited: i64 = db::open(&s.path)?.query_row(
        "SELECT count(*) FROM audit WHERE kind='control'",
        [],
        |r| r.get(0),
    )?;
    assert_eq!(audited, 3);

    // Requests another site could make the browser send, and ones a proxy could misread.
    for (extra, status) in [
        ("Origin: http://attacker.example\r\n", 403),
        ("Origin: null\r\n", 403),
        ("Origin: https://127.0.0.1.attacker.example\r\n", 403),
        ("Sec-Fetch-Site: cross-site\r\n", 403),
        ("Sec-Fetch-Site: same-site\r\n", 403),
        ("Content-Type: text/plain\r\n", 415),
        ("Transfer-Encoding: chunked\r\n", 400),
    ] {
        // The test header comes first. A repeated Origin, Sec-Fetch-Site or Content-Type is refused.
        let head = format!("POST /api/control/pause HTTP/1.1\r\nHost: {host}\r\n{extra}");
        let a = s
            .send(
                &format!(
                    "{head}Authorization: Bearer {TOKEN}\r\nContent-Length: 2\r\n{}",
                    if extra.starts_with("Content-Type") {
                        ""
                    } else {
                        "Content-Type: application/json\r\n"
                    }
                ),
                "{}",
            )
            .await?;
        assert_eq!(a.status, status, "{extra:?}");
    }
    let refused = [
        format!(
            "Origin: http://attacker.example\r\nOrigin: http://{host}\r\nContent-Type: application/json\r\nContent-Length: 2\r\n"
        ),
        "Content-Type: application/json\r\nContent-Type: text/plain\r\nContent-Length: 2\r\n"
            .into(),
        "Content-Length: 2\r\n".into(),
    ];
    for extra in refused {
        let head = format!(
            "POST /api/control/pause HTTP/1.1\r\nHost: {host}\r\nAuthorization: Bearer {TOKEN}\r\n{extra}"
        );
        let a = s.send(&head, "{}").await?;
        assert!(matches!(a.status, 403 | 415), "{extra:?}");
    }
    for (body, status) in [("[1]", 400), ("{", 400), (&"x".repeat(2000) as &str, 413)] {
        let head = format!(
            "POST /api/control/pause HTTP/1.1\r\nHost: {host}\r\nAuthorization: Bearer {TOKEN}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n",
            body.len()
        );
        assert_eq!(s.send(&head, body).await?.status, status, "{body:.8}");
    }
    let a = s.get("/api/control/pause", Some(TOKEN)).await?;
    assert_eq!((a.status, a.header("allow")), (405, Some("POST")));
    // None of the refused requests paused anything.
    assert!(!s.flag("pause")?);
    // Scripts with the token may leave out Origin and an empty body.
    let a = s
        .send(
            &format!(
                "POST /api/control/pause HTTP/1.1\r\nHost: {host}\r\nAuthorization: Bearer {TOKEN}\r\nContent-Type: application/json\r\nContent-Length: 0\r\n"
            ),
            "",
        )
        .await?;
    assert_eq!(a.status, 200);
    assert!(s.flag("pause")?);

    // An order in an unknown state blocks resume, as on the command line.
    db::open(&s.path)?.execute(
        "INSERT INTO intents VALUES('cluster:1:1','0xabc','1','UNKNOWN','56:tx:1','{}')",
        [],
    )?;
    let a = s.post("/api/control/resume", "").await?;
    assert_eq!(a.status, 409);
    assert!(s.flag("pause")?);
    Ok(())
}

#[tokio::test]
async fn a_live_ledger_can_be_stopped_but_not_resumed_from_the_web() -> Result<()> {
    let s = Console::start(true).await?;
    assert_eq!(s.post("/api/control/emergency", "").await?.status, 200);
    let a = s.post("/api/control/resume", "").await?;
    assert_eq!(a.status, 403);
    assert!(s.flag("pause")? && s.flag("emergency")?);
    let o = s.get("/api/overview", Some(TOKEN)).await?.body;
    assert_eq!((&o["mode"], &o["live"]), (&json!("live"), &json!(true)));
    Ok(())
}

#[tokio::test]
async fn the_total_loss_limit_says_what_it_counts_before_it_is_saved() -> Result<()> {
    let s = Console::start(true).await?;
    let cfg = Config::load("config.json")?;
    let mut c = db::open(&s.path)?;
    db::write(&mut c, |c| risk::adopt(c, &cfg, now()))?;
    db::put(&c, "execution_cash", &json!("150"))?;
    let o = s.get("/api/overview", Some(TOKEN)).await?.body;
    assert_eq!(
        (&o["limits"]["total_loss"], o.get("total_loss")),
        (&Value::Null, None)
    );
    let base = o["limits"]["risk"].clone();
    let with = |limit: Option<&str>| {
        let mut new = base.clone();
        match limit {
            Some(x) => new["totalLoss"] = json!(x),
            None => {
                new.as_object_mut().unwrap().remove("totalLoss");
            }
        }
        new
    };
    let send = async |from: &Value, to: &Value, check: bool| -> Result<Value> {
        let body = match check {
            true => json!({"base": from, "limits": to, "check": true}),
            false => json!({"base": from, "limits": to}),
        };
        let a = s.post_json("/api/limits", &body).await?;
        assert_eq!(a.status, 200, "{}", a.body);
        Ok(a.body)
    };
    // Turned on: no more risk than before, and what it does not count is said.
    let on = with(Some("100"));
    let a = send(&base, &on, true).await?;
    assert_eq!(
        a["changes"],
        json!(["累计亏损上限：关闭 → 100 U（从现在起累计）"])
    );
    assert_eq!(a["raises"], json!(false));
    assert_eq!(
        a["notes"],
        json!(["累计亏损从保存这一刻起算，之前已经亏的不算在内"])
    );
    // The check saved nothing.
    assert_eq!(db::get::<Value>(&c, "total_loss")?, None);
    let a = send(&base, &with(Some("151")), true).await?;
    assert!(
        a["notes"][1]
            .as_str()
            .is_some_and(|n| n.contains("还能再亏 151 U，比全部资金 150 U")),
        "{a}"
    );
    let o = send(&base, &on, false).await?;
    assert_eq!(o["limits"]["risk"], on);
    let shown = &o["limits"]["total_loss"];
    assert_eq!(
        (&shown["limit"], &shown["lost"], &shown["left"]),
        (&json!("100"), &json!("0"), &json!("100"))
    );
    assert_eq!(&o["total_loss"], shown);
    let alerts = s.alerts(risk::CHANGED)?;
    assert!(
        alerts[0].contains("\n累计亏损 0 / 100 U（"),
        "{}",
        alerts[0]
    );
    // 95 U later: another number goes on with the count, and only a person resumes.
    let count = |net: i128, stopped: bool| {
        db::put(
            &c,
            "total_loss",
            &json!({"since": 1_797_431_548_000_i64, "net_wei": net, "stopped": stopped}),
        )
    };
    count(-95 * 10_i128.pow(18), true)?;
    db::put(&c, "pause", &true)?;
    let more = with(Some("120"));
    let a = send(&on, &more, true).await?;
    assert_eq!(a["raises"], json!(true));
    assert_eq!(
        a["notes"],
        json!([
            "接着原来的数算：累计亏损 95 / 120 U（12-16 22:32 起算）",
            "现在是暂停开仓状态，改上限不会恢复开仓，要另外执行 sudo bash live.sh resume"
        ])
    );
    // Lower than what is lost: it says that saving pauses opening.
    db::put(&c, "pause", &false)?;
    count(-95 * 10_i128.pow(18), false)?;
    let less = with(Some("95.5"));
    let a = send(&on, &less, true).await?;
    assert_eq!(a["raises"], json!(false));
    assert_eq!(a["notes"][1], json!("剩下的不到 1 U，保存后马上暂停开仓"));
    assert!(!s.flag("pause")?, "a check pauses nothing");
    send(&on, &less, false).await?;
    assert!(s.flag("pause")?);
    let told = s.alerts("暂停新开仓")?;
    assert_eq!(told.len(), 1);
    assert!(
        told[0].contains("累计亏损 95 U，上限 95.5 U\n"),
        "{}",
        told[0]
    );
    // Off again: more risk, and the count is gone.
    let off = with(None);
    let a = send(&less, &off, true).await?;
    assert_eq!(a["raises"], json!(true));
    assert_eq!(
        a["notes"],
        json!(["已累计的亏损会清掉，以后再设上时从 0 开始"])
    );
    let o = send(&less, &off, false).await?;
    assert_eq!(o["limits"]["risk"], base);
    assert_eq!(db::get::<Value>(&c, "total_loss")?, None);
    Ok(())
}

#[tokio::test]
async fn money_limits_change_after_a_check_from_the_page_only() -> Result<()> {
    let s = Console::start(true).await?;
    let o = s.get("/api/overview", Some(TOKEN)).await?.body;
    let base = o["limits"]["risk"].clone();
    assert_eq!(
        base,
        json!({"capital":"100","fixed":"5","ratio":"0","maxOrder":"5","maxMarket":"10","maxMarkets":1,"loss":"20"})
    );
    assert_eq!(o["limits"]["configured"], base);
    // Until a bot of this version has started on the ledger, it would ignore a change.
    assert_eq!(o["limits"]["editable"], json!(false));
    let mut new = base.clone();
    new["fixed"] = json!("8");
    new["maxOrder"] = json!("8");
    new["maxMarket"] = json!("16");
    let check = json!({"base": base, "limits": new, "check": true});
    let a = s.post_json("/api/limits", &check).await?;
    assert_eq!(a.status, 409);
    assert!(
        a.body["error"]
            .as_str()
            .unwrap_or_default()
            .contains("旧版本")
    );
    let cfg = Config::load("config.json")?;
    let mut c = db::open(&s.path)?;
    db::write(&mut c, |c| risk::adopt(c, &cfg, now()))?;
    // Wallet has 5 U, less than the proposed 8 U order -> check warns about wallet cash.
    db::put(&c, "execution_cash", &json!("5"))?;
    assert_eq!(
        s.get("/api/overview", Some(TOKEN)).await?.body["limits"]["editable"],
        json!(true)
    );

    // A check lists the change and saves nothing.
    let a = s.post_json("/api/limits", &check).await?;
    assert_eq!(a.status, 200, "{}", a.body);
    assert_eq!(
        a.body["changes"],
        json!([
            "每单金额：5 U → 8 U",
            "单笔上限：5 → 8 U",
            "每期累计买入：10 → 16 U"
        ])
    );
    assert_eq!(a.body["raises"], json!(true));
    assert!(
        a.body["notes"][0]
            .as_str()
            .unwrap_or_default()
            .contains("执行钱包现在有 5 U 现金，不够一单 8 U")
    );
    // Raising single-order above old capital (100 U) is allowed in live mode when wallet covers it.
    db::put(&c, "execution_cash", &json!("300"))?;
    let mut big = base.clone();
    big["fixed"] = json!("150");
    big["maxOrder"] = json!("150");
    big["maxMarket"] = json!("300");
    big["loss"] = json!("300");
    let big_check = s
        .post_json(
            "/api/limits",
            &json!({"base": base, "limits": big, "check": true}),
        )
        .await?;
    assert_eq!(big_check.status, 200, "{}", big_check.body);
    assert_eq!(big_check.body["notes"], json!([]));
    assert_eq!(s.risk()?, Risk::of(&cfg));
    assert!(s.alerts(risk::CHANGED)?.is_empty());

    // Requests another site could make the browser send.
    let body = json!({"base": base, "limits": new}).to_string();
    let host = s.host();
    for (extra, status) in [
        (
            "Origin: http://attacker.example\r\nContent-Type: application/json\r\n",
            403,
        ),
        (
            "Sec-Fetch-Site: cross-site\r\nContent-Type: application/json\r\n",
            403,
        ),
        ("Content-Type: text/plain\r\n", 415),
    ] {
        let head = format!(
            "POST /api/limits HTTP/1.1\r\nHost: {host}\r\n{extra}X-Console-Token: {TOKEN}\r\nContent-Length: {}\r\n",
            body.len()
        );
        assert_eq!(s.send(&head, &body).await?.status, status, "{extra:?}");
    }
    let head = format!(
        "POST /api/limits HTTP/1.1\r\nHost: {host}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n",
        body.len()
    );
    assert_eq!(s.send(&head, &body).await?.status, 401);
    let a = s.get("/api/limits", Some(TOKEN)).await?;
    assert_eq!((a.status, a.header("allow")), (405, Some("POST")));
    // Amounts are decimal strings, and nothing unknown is accepted.
    let mut number = new.clone();
    number["loss"] = json!(20);
    let mut extra = new.clone();
    extra["unknownField"] = json!("100");
    for body in [
        json!({"base": base, "limits": number}),
        json!({"base": base, "limits": extra}),
        json!({"base": base}),
        json!({"base": base, "limits": new, "sell": true}),
    ] {
        let a = s.post_json("/api/limits", &body).await?;
        assert_eq!(a.status, 400, "{body}");
    }
    assert_eq!(s.risk()?, Risk::of(&cfg));

    // Saved: the overview shows it at once, and Telegram gets an alert.
    let a = s
        .post_json("/api/limits", &json!({"base": base, "limits": new}))
        .await?;
    assert_eq!(a.status, 200, "{}", a.body);
    assert_eq!(a.body["limits"]["risk"], new);
    assert_eq!(a.body["limits"]["max_order"], json!("8"));
    assert_eq!(a.body["limits"]["configured"], base);
    let alerts = s.alerts(risk::CHANGED)?;
    assert_eq!(alerts.len(), 1);
    assert!(alerts[0].contains("来自网页控制台") && alerts[0].contains("单笔上限：5 → 8 U"));
    // The same page cannot save again over its own change.
    let a = s
        .post_json("/api/limits", &json!({"base": base, "limits": new}))
        .await?;
    assert_eq!(a.status, 409);
    assert!(
        a.body["error"]
            .as_str()
            .unwrap_or_default()
            .contains("已过期")
    );
    // Limits that could never open an entry are refused with the reason.
    let mut bad = new.clone();
    bad["loss"] = json!("6");
    let a = s
        .post_json("/api/limits", &json!({"base": new, "limits": bad}))
        .await?;
    assert_eq!(a.status, 409);
    assert_eq!(
        a.body["error"],
        json!("每单金额 8 U 超过亏损上限 6 U，这样的一单开不出来")
    );
    assert_eq!(s.risk()?.max_order, "8".parse()?);
    assert_eq!(s.alerts(risk::CHANGED)?.len(), 1);
    Ok(())
}

#[tokio::test]
async fn the_cluster_page_confirms_imports_and_changes_whom_the_bot_follows() -> Result<()> {
    let s = Console::start(true).await?;
    let cfg = Config::load("config.json")?;
    let mut w = Watchlist::load("watchlist.json")?;
    let leader = w.accounts[0].address.clone();
    let pending = format!("0x{:040x}", 0x8899_131d_u64);
    let fresh = format!("0x{:040x}", 0xa1_u64);
    let one = |a: &str, follow: bool| json!({"items": [{"address": a, "follow": follow}]});
    // A bot of an older version reads no list from the ledger.
    let a = s.get("/api/watch", Some(TOKEN)).await?;
    assert_eq!(a.body["follow_editable"], json!(false));
    let a = s.post_json("/api/follow", &one(&fresh, true)).await?;
    assert_eq!(a.status, 409);
    assert!(
        a.body["error"]
            .as_str()
            .unwrap_or_default()
            .contains("旧版本")
    );

    // The bot starts with this version, following one account, and the review leaves an
    // address pending.
    w.live_allowlist = vec![leader.clone()];
    let mut c = db::open(&s.path)?;
    db::write(&mut c, |c| {
        follow::adopt(c, &cfg, &w, &follow::configured(&cfg, &w, true), now())?;
        db::put(c, "executor", &format!("0x{:040x}", 0xe0_u64))?;
        let mut g = crate::monitor::Graph::load(c, &w)?;
        g.candidates.insert(
            pending.clone(),
            crate::monitor::Candidate {
                path: vec![crate::protocol::Transfer {
                    token: crate::config::USDT.into(),
                    from: leader.clone(),
                    to: pending.clone(),
                    amount: "2153".parse()?,
                    block: 7,
                    index: 0,
                    tx: format!("0x{:064x}", 7),
                    time: now(),
                }],
                next_ms: now(),
                attempts: 1,
                reason: "直接资金关联".into(),
            },
        );
        g.save(c)
    })?;
    let a = s.get("/api/watch", Some(TOKEN)).await?;
    assert_eq!(
        (
            &a.body["follow_editable"],
            &a.body["follow_count"],
            &a.body["live"]
        ),
        (&json!(true), &json!(1), &json!(true))
    );
    let followed = |body: &Value, a: &str| {
        body["accounts"]
            .as_array()
            .and_then(|l| l.iter().find(|x| x["address"] == a))
            .map(|x| x["follow"].clone())
    };
    assert_eq!(followed(&a.body, &leader), Some(json!(true)));
    assert_eq!(a.body["candidates"][0]["address"], json!(pending));

    // A check says what saving would do and saves nothing.
    let mut check = one(&pending, true);
    check["check"] = json!(true);
    let a = s.post_json("/api/follow", &check).await?;
    assert_eq!(a.status, 200, "{}", a.body);
    assert_eq!(
        (
            &a.body["rows"][0]["state"],
            &a.body["rows"][0]["changes"],
            &a.body["count"]
        ),
        (&json!("candidate"), &json!(true), &json!(2))
    );
    assert!(s.alerts(follow::CHANGED)?.is_empty());

    // Requests another site could make the browser send, and bodies the page never sends.
    let body = one(&pending, true).to_string();
    let host = s.host();
    for (extra, status) in [
        (
            "Sec-Fetch-Site: cross-site\r\nContent-Type: application/json\r\n",
            403,
        ),
        (
            "Origin: http://attacker.example\r\nContent-Type: application/json\r\n",
            403,
        ),
        ("Content-Type: text/plain\r\n", 415),
    ] {
        let head = format!(
            "POST /api/follow HTTP/1.1\r\nHost: {host}\r\n{extra}X-Console-Token: {TOKEN}\r\nContent-Length: {}\r\n",
            body.len()
        );
        assert_eq!(s.send(&head, &body).await?.status, status, "{extra:?}");
    }
    let head = format!(
        "POST /api/follow HTTP/1.1\r\nHost: {host}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n",
        body.len()
    );
    assert_eq!(s.send(&head, &body).await?.status, 401);
    let a = s.get("/api/follow", Some(TOKEN)).await?;
    assert_eq!((a.status, a.header("allow")), (405, Some("POST")));
    // The follow list takes a longer body than the other controls, up to a limit.
    let huge = "x".repeat(FOLLOW_LIMIT + 1);
    let head = format!(
        "POST /api/follow HTTP/1.1\r\nHost: {host}\r\nX-Console-Token: {TOKEN}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n",
        huge.len()
    );
    assert_eq!(s.send(&head, &huge).await?.status, 413);
    let many = (1..=follow::MOST_ITEMS as u64 + 1)
        .map(|n| json!({"address": format!("0x{n:040x}"), "follow": false}))
        .collect::<Vec<_>>();
    for bad in [
        json!({"items": []}),
        json!({"items": many}),
        json!({"items": [{"address": pending, "follow": "yes"}]}),
        json!({"items": [{"address": pending, "follow": true, "group": "original9"}]}),
        json!({"items": [{"address": pending, "follow": true}], "sell": true}),
    ] {
        assert_eq!(s.post_json("/api/follow", &bad).await?.status, 400, "{bad}");
    }
    // A full import with names fits in one request.
    let names = (1..=follow::MOST_ITEMS as u64)
        .map(|n| json!({"address": format!("0x{n:040x}"), "follow": false, "name": "名".repeat(follow::NAME)}))
        .collect::<Vec<_>>();
    let a = s
        .post_json("/api/follow", &json!({"items": names, "check": true}))
        .await?;
    assert_eq!(a.status, 200, "{}", a.body);
    let rev0 = a.body["revision"].as_str().context("revision")?.to_owned();
    // Our own wallet is refused with the reason, and nothing is saved.
    let mut own_req = one(&format!("0x{:040x}", 0xe0_u64), true);
    own_req["revision"] = json!(rev0);
    let a = s.post_json("/api/follow", &own_req).await?;
    assert_eq!(a.status, 409);
    assert!(
        a.body["error"]
            .as_str()
            .unwrap_or_default()
            .contains("本机器人自己的钱包")
    );
    // An unversioned request (e.g. from an older cached console tab) is strictly refused.
    let missing_rev = s.post_json("/api/follow", &one(&pending, true)).await?;
    assert_eq!(missing_rev.status, 409);
    assert!(
        missing_rev.body["error"]
            .as_str()
            .unwrap_or_default()
            .contains("缺少跟单名单版本号"),
        "{}",
        missing_rev.body
    );

    // Confirmed and followed: the page shows it at once, and Telegram gets an alert.
    let mut save_pending = one(&pending, true);
    save_pending["revision"] = json!(rev0);
    let a = s.post_json("/api/follow", &save_pending).await?;
    assert_eq!(a.status, 200, "{}", a.body);
    assert_eq!(
        a.body["changes"],
        json!([format!(
            "确认为关联账号并加入跟单：{pending}（直接资金关联）"
        )])
    );
    assert_eq!(followed(&a.body, &pending), Some(json!(true)));
    assert_eq!(a.body["candidates"], json!([]));
    assert_eq!(a.body["follow_count"], json!(2));
    let rev1 = a.body["follow_revision"]
        .as_str()
        .context("follow_revision")?
        .to_owned();
    let alerts = s.alerts(follow::CHANGED)?;
    assert_eq!(alerts.len(), 1);
    assert!(alerts[0].contains("来自网页控制台") && alerts[0].contains("现在跟单 2 个账号"));
    assert_eq!(
        s.get("/api/overview", Some(TOKEN)).await?.body["signals"],
        json!(2)
    );
    // An imported address watched only, then the leader dropped.
    let a = s
        .post_json(
            "/api/follow",
            &json!({"items": [{"address": fresh, "follow": false, "name": "备注"}, {"address": leader, "follow": false}], "revision": rev1}),
        )
        .await?;
    assert_eq!(a.status, 200, "{}", a.body);
    assert_eq!(followed(&a.body, &fresh), Some(json!(false)));
    assert_eq!(followed(&a.body, &leader), Some(json!(false)));
    assert_eq!(a.body["follow_count"], json!(1));
    assert_eq!(s.alerts(follow::CHANGED)?.len(), 2);
    Ok(())
}

#[tokio::test]
async fn views_show_recorded_data_without_display_tricks() -> Result<()> {
    let s = Console::start(false).await?;
    let w = Watchlist::load("watchlist.json")?;
    let leader = &w.accounts[0];
    let c = db::open(&s.path)?;
    c.execute(
        "INSERT INTO decisions VALUES('56:tx:1','7',?,'Buy','U',1000,1500,1600,0,'未首次跨线',42,NULL,NULL,NULL)",
        [&leader.address],
    )?;
    db::emit(
        &c,
        "a1",
        "提醒测试",
        5000,
        "金额 \u{202e}001 U\u{2066}，\u{7}完成",
    )?;
    let d = s.get("/api/decisions", Some(TOKEN)).await?.body;
    assert_eq!(
        (&d[0]["name"], &d[0]["reason"], &d[0]["decision_us"]),
        (&json!(leader.name), &json!("未首次跨线"), &json!(42))
    );
    let a = s.get("/api/alerts", Some(TOKEN)).await?.body;
    let text = a[0]["text"].as_str().context("text")?;
    assert!(
        text.ends_with("金额 001 U，完成") && text.contains('\n'),
        "{text:?}"
    );
    assert_eq!(a[0]["time_ms"], 5000);
    Ok(())
}

#[tokio::test]
async fn the_review_view_shows_a_chosen_day_and_refuses_anything_else() -> Result<()> {
    let s = Console::start(false).await?;
    let w = Watchlist::load("watchlist.json")?;
    let leader = &w.accounts[0].address;
    let c = db::open(&s.path)?;
    // A round that closed at 2026-12-16 22:30 Beijing time: 5 U for 10 shares of the winner.
    let end: i64 = 1_797_431_400_000;
    db::put(
        &c,
        "market_meta:7",
        &json!({"id": "7", "start": end - 300_000, "end": end}),
    )?;
    db::put(&c, "winner:7", &crate::protocol::Direction::U)?;
    let intent = json!({
        "id": "cluster:7:1", "hash": "h1", "market": "7", "source": "56:tx:1", "leader": leader,
        "dir": "U", "side": "BUY", "seq": 1, "target_qty": "0", "requested": "5", "limit": "0.6",
        "vwap": "0.48", "slippage": "", "expected": {"qty":"0","cash":"0","fee":"0","fee_in_received_asset":"0","avg":"0","worst":"0","impact":"","full":true},
        "status": "FILLED", "filled": {"cash": "5", "qty": "10", "fee_asset": "0"}
    });
    c.execute(
        "INSERT INTO intents VALUES('cluster:7:1','h1','7','FILLED','56:tx:1',?)",
        [intent.to_string()],
    )?;
    let a = s.get("/api/review?day=2026-12-16", Some(TOKEN)).await?;
    assert_eq!(a.status, 200, "{}", a.body);
    let v = &a.body;
    assert_eq!(v["day"], "2026-12-16");
    assert!(v["days"].as_array().unwrap().contains(&json!("2026-12-16")));
    let x = &v["rounds"][0];
    assert_eq!(
        (&x["market"], &x["window"], &x["state"]),
        (&json!("7"), &json!("22:25–22:30"), &json!("赢"))
    );
    assert_eq!(
        (&x["pnl"], &x["price"], &x["leader_price"]),
        (&json!("+5"), &json!("0.5"), &json!("0.48"))
    );
    assert_eq!(x["name"], json!(w.accounts[0].name));
    assert_eq!(
        (&v["summary"]["pnl"], &v["summary"]["win_rate"]),
        (&json!("+5"), &json!(100))
    );
    assert_eq!(v["overall_leaders"][0]["leader"], json!(leader));
    // Nothing holds opening back and nothing happened that day; no sells after the entry.
    assert_eq!(v["now"], json!(["开仓正常"]));
    assert_eq!(
        (&v["controls"], &v["controls_total"], &v["frozen"]),
        (&json!([]), &json!(0), &json!([]))
    );
    assert!(x["exits"].is_null());
    // Paused by hand at 22:20 and the market frozen at 22:29. Both show with that day.
    c.execute(
        "INSERT INTO audit(time_ms,kind,data) VALUES(?,'control','\"Pause\"')",
        [end - 600_000],
    )?;
    db::emit(
        &c,
        "lock:7:测试原因",
        "市场已冻结",
        end - 60_000,
        "市场 7\n测试原因",
    )?;
    let v = s.get("/api/review?day=2026-12-16", Some(TOKEN)).await?.body;
    assert_eq!(
        (&v["controls"], &v["controls_total"]),
        (
            &json!([{"time_ms": end - 600_000, "text": "手动暂停开仓"}]),
            &json!(1)
        )
    );
    assert_eq!(
        v["frozen"],
        json!([{"reason": "测试原因", "count": 1, "last_ms": end - 60_000, "market": "7"}])
    );
    // The market has ended, so it holds nothing back now.
    assert_eq!(v["now"], json!(["开仓正常"]));
    // Another day, empty, still lists the days that have rounds.
    let v = s.get("/api/review?day=2026-12-15", Some(TOKEN)).await?.body;
    assert_eq!(
        (&v["day"], &v["rounds"], &v["controls"], &v["frozen"]),
        (&json!("2026-12-15"), &json!([]), &json!([]), &json!([]))
    );
    assert!(v["days"].as_array().unwrap().contains(&json!("2026-12-16")));
    for bad in [
        "/api/review?day=2026-12-32",
        "/api/review?day=2026-1-5",
        "/api/review?day=",
        "/api/review?date=2026-12-16",
        "/api/review?day=2026-12-16&x=1",
        "/api/review?day=2026-12-16%00",
    ] {
        let a = s.get(bad, Some(TOKEN)).await?;
        assert_eq!(a.status, 400, "{bad}");
        assert_eq!(a.body["error"], "日期格式应为 2026-12-18", "{bad}");
    }
    assert_eq!(s.get("/api/review", None).await?.status, 401);
    Ok(())
}

/// 份额核对 reads every fill of a day again. The console works it out once a minute, and at
/// once after a change of the settings it shows.
#[tokio::test]
async fn the_share_check_is_worked_out_once_a_minute() -> Result<()> {
    let s = Console::start(false).await?;
    let mut c = db::open(&s.path)?;
    let cfg = Config::load("config.json")?;
    db::write(&mut c, |c| risk::adopt(c, &cfg, now()))?;
    // A buy seen after a reconnect is counted by its line alone.
    let late = |n: usize| {
        let at = now() - 1000;
        c.execute(
            "INSERT INTO decisions VALUES(?1,'7','0xaa','BUY','U',?2,?2,?2,1,'历史补账',1,NULL,NULL,NULL)",
            rusqlite::params![format!("56:tx:{n}"), at],
        )
    };
    let shown = async || -> Result<Value> {
        let a = s.get("/api/shares", Some(TOKEN)).await?;
        assert_eq!(a.status, 200, "{}", a.body);
        Ok(a.body)
    };
    let set = async |fixed: &str| -> Result<()> {
        let o = s.get("/api/overview", Some(TOKEN)).await?.body;
        let base = o["limits"]["risk"].clone();
        let mut limits = base.clone();
        limits["fixed"] = json!(fixed);
        let a = s
            .post_json("/api/limits", &json!({"base": base, "limits": limits}))
            .await?;
        assert_eq!(a.status, 200, "{}", a.body);
        Ok(())
    };
    let minute = || {
        let t = now();
        (t.div_euclid(60_000), crate::units::beijing_day(t - 1000))
    };
    // Again if a minute ended meanwhile, or the day did.
    loop {
        let began = minute();
        c.execute("DELETE FROM decisions", [])?;
        set("1").await?;
        late(1)?;
        let first = shown().await?;
        late(2)?;
        let second = shown().await?;
        set("2").await?;
        let after = shown().await?;
        // One that another process makes, as the bot does for Telegram, shows at once too.
        late(3)?;
        let mut risk = Risk::load(&c, &cfg)?;
        risk.fixed = "3".parse()?;
        db::put(&c, "risk", &risk)?;
        let elsewhere = shown().await?;
        // It is as if that had been a minute ago.
        late(4)?;
        s.app
            .shares_cache
            .lock()
            .unwrap()
            .as_mut()
            .unwrap()
            .minute_bucket -= 1;
        let next = shown().await?;
        if minute() == began {
            assert_eq!((&first["late"], &first), (&json!(1), &second));
            assert_eq!((&after["late"], &elsewhere["late"]), (&json!(2), &json!(3)));
            assert_eq!(next["late"], 4);
            for (v, size) in [
                (&first, "每单固定 1 U，"),
                (&after, "每单固定 2 U，"),
                (&elsewhere, "每单固定 3 U，"),
            ] {
                assert!(v["sizing"].as_str().unwrap().starts_with(size), "{v}");
            }
            break;
        }
    }
    // Another day is not answered with this one.
    let v = s.get("/api/shares?day=2026-12-15", Some(TOKEN)).await?.body;
    assert_eq!((&v["day"], &v["late"]), (&json!("2026-12-15"), &json!(0)));
    for bad in ["/api/shares?day=2026-12-32", "/api/shares?date=2026-12-16"] {
        let a = s.get(bad, Some(TOKEN)).await?;
        assert_eq!(
            (a.status, &a.body["error"]),
            (400, &json!("日期格式应为 2026-12-18")),
            "{bad}"
        );
    }
    assert_eq!(s.get("/api/shares", None).await?.status, 401);
    Ok(())
}

/// 谁跟得快 looks back over a day, or over as many hours as it is asked for, a week at most.
/// It reads every fill of that time, so it is worked out at most once a minute.
#[tokio::test]
async fn the_comparison_covers_a_day_or_the_hours_it_is_asked_for() -> Result<()> {
    let s = Console::start(true).await?;
    for (path, hours) in [
        ("/api/race", 24),
        ("/api/race?hours=72", 72),
        ("/api/race?hours=168", 168),
    ] {
        let a = s.get(path, Some(TOKEN)).await?;
        assert_eq!((a.status, &a.body["hours"]), (200, &json!(hours)), "{path}");
        assert_eq!(
            (&a.body["live"], &a.body["races"]),
            (&json!(true), &json!([]))
        );
        assert_eq!(a.body["spots"][3], json!(["same_after", "同块在后"]));
    }
    for bad in [
        "hours=0",
        "hours=169",
        "hours=-1",
        "hours=x",
        "day=2026-12-16",
        "hours",
    ] {
        let a = s.get(&format!("/api/race?{bad}"), Some(TOKEN)).await?;
        assert_eq!(
            (a.status, &a.body["error"]),
            (400, &json!("小时数应为 1 到 168")),
            "{bad}"
        );
    }
    assert_eq!(s.get("/api/race", None).await?.status, 401);
    // What is kept is for the hours it was worked out for, and goes with a change.
    let kept = || s.app.race_cache.lock().unwrap().as_ref().map(|x| x.hours);
    assert_eq!(kept(), Some(168));
    s.app.clear_caches();
    assert_eq!(kept(), None);
    Ok(())
}

/// Puts an order into the ledger that followed the decision `source`, with `more` on top of
/// what every order has, in place of the one of that name.
fn kept_order(c: &rusqlite::Connection, hash: &str, source: &str, more: &Value) -> Result<()> {
    let mut order = json!({
        "id": hash, "hash": hash, "market": "7", "source": source, "leader": "0x1",
        "dir": "U", "side": "BUY", "seq": 1, "target_qty": "0", "requested": "5",
        "limit": "0.53", "vwap": "0.5", "slippage": "", "status": "CANCELLED",
        "expected": {"qty": "0", "cash": "0", "fee": "0", "fee_in_received_asset": "0",
            "avg": "0", "worst": "0", "impact": "", "full": true},
        "filled": {"cash": "0", "qty": "0", "fee_asset": "0"},
    });
    for (k, v) in more.as_object().context("fields")? {
        order[k] = v.clone();
    }
    let status = order["status"].as_str().context("status")?.to_owned();
    c.execute(
        "INSERT OR REPLACE INTO intents VALUES(?1,?1,'7',?2,?3,?4)",
        rusqlite::params![hash, status, source, order.to_string()],
    )?;
    Ok(())
}

#[tokio::test]
async fn latency_view_splits_each_signal_into_stages_and_lists_saved_tests() -> Result<()> {
    let s = Console::start(false).await?;
    let w = Watchlist::load("watchlist.json")?;
    let leader = &w.accounts[0].address;
    let c = db::open(&s.path)?;
    // A paper buy: block at 1000, pushed at 1150, header checked at 1230, handed over at
    // 1231, decided from 1233 in 40 us, reserved in 10 us.
    c.execute(
        "INSERT INTO decisions VALUES('56:tx:1','7',?,'Buy','U',1000,1150,1233,0,'BUY',40,10,5,'h1')",
        [leader],
    )?;
    c.execute("INSERT INTO timings VALUES('56:tx:1',1000,1230,1231)", [])?;
    // A skipped fill in another block, and a history fill that has no stages.
    c.execute(
        "INSERT INTO decisions VALUES('56:tx:2','7',?,'Buy','U',2000,2300,2400,0,'未首次跨线',20,NULL,NULL,NULL)",
        [leader],
    )?;
    c.execute("INSERT INTO timings VALUES('56:tx:2',2000,2300,2390)", [])?;
    c.execute(
        "INSERT INTO decisions VALUES('56:tx:3','7',?,'Buy','U',3000,9000,9100,1,'仅观察',20,NULL,NULL,NULL)",
        [leader],
    )?;
    // A bet on Polymarket is told of by another chain: made at 4500, there at 4560, handed
    // over at 4600 and decided on from 4602.
    c.execute(
        "INSERT INTO decisions VALUES('poly:b:0','7','poly-0xb','Buy','U',4000,4560,4602,0,'BUY',40,10,5,'h2')",
        [],
    )?;
    c.execute("INSERT INTO timings VALUES('poly:b:0',4500,4560,4600)", [])?;
    for (time, p50) in [(100, 210.0), (200, 190.0)] {
        c.execute(
            "INSERT INTO latency_runs(started_ms,report) VALUES(?,?)",
            rusqlite::params![
                time,
                json!({"started_ms":time,"estimates":{"paper_buy":{"p50":p50}}}).to_string()
            ],
        )?;
    }
    let v = s.get("/api/latency", Some(TOKEN)).await?.body;
    // Newest test first, with the id it was saved under.
    assert_eq!(
        (&v["runs"][0]["id"], &v["runs"][0]["started_ms"]),
        (&json!(2), &json!(200))
    );
    assert_eq!(v["runs"].as_array().map(Vec::len), Some(2));
    let recent = &v["signals"]["recent"];
    assert_eq!(recent.as_array().map(Vec::len), Some(2));
    let skip = &recent[0];
    assert_eq!(
        [
            &skip["push"],
            &skip["header"],
            &skip["wait"],
            &skip["queue"],
            &skip["order"]
        ],
        [
            &json!(300.0),
            &json!(0.0),
            &json!(90.0),
            &json!(10.0),
            &Value::Null
        ]
    );
    let buy = &recent[1];
    assert_eq!(
        (&buy["name"], &buy["ordered"]),
        (&json!(w.accounts[0].name), &json!(true))
    );
    assert_eq!(
        [
            &buy["push"],
            &buy["header"],
            &buy["wait"],
            &buy["queue"],
            &buy["decision"],
            &buy["order"],
            &buy["total"]
        ],
        [
            &json!(150.0),
            &json!(80.0),
            &json!(1.0),
            &json!(2.0),
            &json!(0.04),
            &json!(0.01),
            &json!(233.05)
        ]
    );
    let stages = &v["signals"]["stages"];
    assert_eq!(
        (&stages["push"]["n"], &stages["order"]["n"]),
        (&json!(2), &json!(1))
    );
    assert_eq!(v["signals"]["orders"]["p50"], 233.05);
    // It has figures of its own, and no header to wait for.
    let stages = &v["poly"]["stages"];
    assert_eq!(
        ["push", "wait", "queue", "total"].map(|k| (&stages[k]["n"], &stages[k]["p50"])),
        [60.0, 40.0, 2.0, 102.05]
            .map(|p50| (json!(1), json!(p50)))
            .each_ref()
            .map(|x| (&x.0, &x.1))
    );
    assert!(stages["header"].is_null());
    assert_eq!(v["poly"]["orders"]["p50"], 102.05);
    let bet = &v["poly"]["recent"][0];
    assert_eq!(
        (&bet["wallet"], &bet["header"], &v["poly"]["recent"][1]),
        (&json!("poly-0xb"), &Value::Null, &Value::Null)
    );
    // A live order counts from the decision until the venue answered. An older version noted
    // the marker that it wrote before, and how long it took from there.
    db::put(&c, "live", &true)?;
    db::put(&c, "transmit:h1", &1250_i64)?;
    c.execute(
        "UPDATE decisions SET submit_us=180000 WHERE id='56:tx:1'",
        [],
    )?;
    let timing = |sending: Value| json!({"exec_timing": {"sending": sending}});
    let never = json!({"cancel_source": "PREFLIGHT", "terminal_reason": "NOT_SENT:订单签名失败"});
    for (what, more, order, total) in [
        ("older, sent", json!({}), json!(196.96), 430.0),
        ("older, never sent", never, Value::Null, 233.04),
        (
            "sent and answered",
            timing(json!({"marked_ms": 1250, "sent_ms": 1260, "answered_ms": 1432})),
            json!(198.96),
            432.0,
        ),
        (
            "sent, and no answer",
            timing(json!({"marked_ms": 1250, "sent_ms": 1260})),
            Value::Null,
            233.04,
        ),
        (
            "never sent",
            timing(json!({"marked_ms": 1250, "signing_ms": 1251})),
            Value::Null,
            233.04,
        ),
    ] {
        kept_order(&c, "h1", "56:tx:1", &more)?;
        let live = report::latency(&c, &w, 10, 10)?;
        let buy = &live["signals"]["recent"][1];
        assert_eq!(
            (&buy["order"], &buy["total"]),
            (&order, &json!(total)),
            "{what}"
        );
        // Only those with a time of their own are among the placed ones.
        let placed = live["signals"]["orders"]["n"].as_u64().unwrap_or(0);
        assert_eq!(placed, u64::from(!order.is_null()), "{what}");
    }
    Ok(())
}

/// An order that was made before a block held the buy is timed as well, apart from the rest:
/// from the push to the send, and how long that was before the block. The orders' own times
/// and how far behind theirs ours landed are told for the live ledger alone.
#[test]
fn orders_made_ahead_have_times_of_their_own() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let c = db::open(dir.path().join("ledger.sqlite"))?;
    let w = Watchlist::load("watchlist.json")?;
    let leader = &w.accounts[0].address;
    let (tx, other) = ("0xaa", "0xbb");
    // Pushed at 1000, its signature checked by 1004, handed over at 1010, decided on from
    // there in 2 ms and reserved in 3 ms. The second is a second later, and bought nothing.
    for (n, (at, tx, hash)) in [(1000, tx, Some("h1")), (2000, other, None)]
        .into_iter()
        .enumerate()
    {
        let id = format!("{}{tx}:{leader}:U", crate::engine::AHEAD_ID);
        c.execute(
            "INSERT INTO decisions VALUES(?1,'7',?2,'BUY','U',?3,?3,?4,0,?5,2000,3000,5,?6)",
            rusqlite::params![
                id,
                leader,
                at,
                at + 10,
                if n == 0 { "BUY" } else { "超限价" },
                hash
            ],
        )?;
        c.execute(
            "INSERT INTO timings VALUES(?1,?2,?3,?4)",
            rusqlite::params![id, at, at + 4, at + 10],
        )?;
    }
    // The chain shows the first one later: in a block of the time 1500, seen at 1620.
    c.execute(
        "INSERT INTO decisions VALUES(?1,'7',?2,'BUY','U',1500,1620,1630,0,'已提前下单',40,NULL,NULL,NULL)",
        [&format!("{}{tx}:3", crate::protocol::FILL_ID), leader],
    )?;
    c.execute(
        "INSERT INTO timings VALUES(?1,1500,1622,1625)",
        [&format!("{}{tx}:3", crate::protocol::FILL_ID)],
    )?;
    let paper = report::latency(&c, &w, 10, 10)?;
    let stages = &paper["ahead"]["stages"];
    let mid = |k: &str| (stages[k]["n"].clone(), stages[k]["p50"].clone());
    for (stage, n, p50) in [
        ("header", 2, 4.0),
        ("wait", 2, 6.0),
        ("decision", 2, 2.0),
        ("order", 1, 3.0),
        // The first one is through at 1015, 485 ms before the time of the block.
        ("lead", 1, 485.0),
    ] {
        assert_eq!(mid(stage), (json!(n), json!(p50)), "{stage}: {stages}");
    }
    // No block held them, so there is no time from one to the push.
    assert!(
        stages["push"].is_null() && stages["queue"].is_null(),
        "{stages}"
    );
    assert_eq!(paper["ahead"]["orders"]["p50"], 15.0);
    let recent = &paper["ahead"]["recent"];
    assert_eq!(recent.as_array().map(Vec::len), Some(2));
    assert_eq!(
        (&recent[0]["ahead"], &recent[0]["lead"]),
        (&json!(true), &Value::Null)
    );
    assert_eq!(
        (&recent[1]["lead"], &recent[1]["total"]),
        (&json!(485.0), &json!(15.0))
    );
    // The other figures are without them.
    assert_eq!(paper["signals"]["stages"]["total"]["n"], 1);
    assert_eq!(paper["signals"]["recent"][0]["reason"], "已提前下单");
    assert_eq!(paper["signals"]["recent"][0]["ahead"], false);
    assert!(paper["poly"]["stages"]["total"].is_null());
    let nothing = &json!({});
    assert_eq!(&paper["execution"], nothing);
    assert_eq!(paper["landing"]["ahead"]["all"], 0);

    // In the live ledger the request counts. The marker before it was there at 1030, the
    // request started at 1040 and was answered 170 ms later.
    db::put(&c, "live", &true)?;
    db::put(&c, "transmit:h1", &1030_i64)?;
    c.execute(
        "UPDATE decisions SET submit_us=180000 WHERE intent='h1'",
        [],
    )?;
    let id = format!("{}{tx}:{leader}:U", crate::engine::AHEAD_ID);
    let timed = |sending: Value| {
        json!({"exec_timing": {"reserved_ms": 1015, "submit_ms": 170,
            "venue_terminal_ms": 900, "confirm_ms": 2100, "sending": sending}})
    };
    let sent = |at: i64| {
        json!({"marked_ms": 1030, "signing_ms": 1031, "signed_ms": 1033, "sent_ms": at,
            "answered_ms": at + 170, "accepted": true})
    };
    kept_order(&c, "h1", &id, &timed(sent(1040)))?;
    let live = report::latency(&c, &w, 10, 10)?;
    assert_eq!(live["ahead"]["recent"][1]["lead"], 460.0);
    assert_eq!(live["ahead"]["recent"][1]["total"], 210.0);
    for (stage, ms) in [
        ("prepare", 15.0),
        ("sign", 2.0),
        ("leave", 25.0),
        ("submit", 170.0),
        ("venue", 900.0),
        ("confirm", 2100.0),
    ] {
        let of = &live["execution"][stage];
        assert_eq!((&of["n"], &of["p50"]), (&json!(1), &json!(ms)), "{stage}");
    }
    assert_eq!(
        live["execution"]["orders"],
        json!({"n": 1, "sent": 1, "unsent": 0, "timed": 1, "accepted": 1, "unanswered": 0,
            "outcomes": [{"fate": "unfilled", "name": "未成交", "n": 1}], "reasons": []})
    );
    assert_eq!(
        live["landing"],
        json!({"followed": {"all": 0, "hits": 0, "rate": null, "spots": {}},
            "ahead": {"all": 1, "hits": 0, "rate": "0.0", "spots": {"none": 1}}})
    );
    // The speed page says the same in words.
    let page = crate::check::latency_page(&c, &w, 10_000)?;
    for line in [
        "\n上链前下的单：2 笔（单位：ms，从节点推送算起）\n",
        "\n请求开始时离对方成交的区块出块还有 460 ms（中位数）\n",
        "\n订单自己的耗时，请求已经开始的最近 1 笔（单位：ms，后三行从请求开始算起）\n决策到防重发标记落盘：P50 15｜",
        "\n签名：P50 2.0｜",
        "\n决策到请求开始：P50 25｜",
        "\n到平台给出结果：P50 900｜",
        "\n最近 1 笔实盘订单：请求发出 1 笔（未成交 1）\n",
        "\n最近的上链前下的单跟上对方 0/1（0.0%）：没买上 1 笔\n跟上：",
    ] {
        assert!(page.contains(line), "{line}: {page}");
    }
    // One that left after the block is told as that.
    kept_order(&c, "h1", &id, &timed(sent(1530)))?;
    let page = crate::check::latency_page(&c, &w, 10_000)?;
    let late = "\n请求开始时对方成交的区块已经出块 30 ms（中位数）\n";
    assert!(page.contains(late), "{page}");

    // The marker alone says nothing of a request: an order that could not be signed has it,
    // and so has one that an older version sent. Neither is given a time, or a lead. The
    // first is no order that went out.
    let unsigned = json!({
        "cancel_source": "PREFLIGHT", "terminal_reason": "NOT_SENT:订单签名失败",
        "exec_timing": {"reserved_ms": 1015, "sending": {"marked_ms": 1030, "signing_ms": 1031}},
    });
    let older = json!({"exec_timing": {"reserved_ms": 1015, "submit_ms": 180}});
    for (what, more, said) in [
        (
            "could not be signed",
            unsigned,
            "\n最近 1 笔实盘订单：请求发出 0 笔；没有发出 1 笔（签名失败 1）\n",
        ),
        (
            "sent by an older version",
            older,
            "\n最近 1 笔实盘订单：请求发出 1 笔（未成交 1）。其中 1 笔是旧版本发的，没有记请求开始的时间，不算在耗时里\n",
        ),
    ] {
        kept_order(&c, "h1", &id, &more)?;
        let live = report::latency(&c, &w, 10, 10)?;
        assert!(live["ahead"]["recent"][1]["lead"].is_null(), "{what}");
        assert!(live["ahead"]["stages"]["lead"].is_null(), "{what}");
        assert!(live["execution"]["submit"].is_null(), "{what}");
        let page = crate::check::latency_page(&c, &w, 10_000)?;
        assert!(page.contains(said), "{what}: {page}");
        for none in ["请求开始时", "订单自己的耗时"] {
            assert!(!page.contains(none), "{what}, {none}: {page}");
        }
    }
    Ok(())
}

#[test]
fn views_read_through_a_connection_that_cannot_write() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("ledger.sqlite");
    let app = App::new(
        &path,
        Config::load("config.json")?,
        Watchlist::load("watchlist.json")?,
        false,
        TOKEN,
        "127.0.0.1:0".parse()?,
        vec![],
    )?;
    let reader = app.lock_reader();
    assert!(db::put(&reader, "pause", &true).is_err());
    assert!(report::overview(&reader, &app.cfg, &app.w).is_ok());
    Ok(())
}

#[tokio::test]
async fn connections_beyond_the_limit_are_closed_at_once() -> Result<()> {
    let s = Console::start(false).await?;
    let mut held = vec![];
    for _ in 0..CONNECTIONS {
        held.push(TcpStream::connect(s.addr).await?);
    }
    // Accepted in order, so this one finds every slot taken.
    let mut extra = TcpStream::connect(s.addr).await?;
    let mut buf = [0u8; 1];
    let n = timeout(Duration::from_secs(5), extra.read(&mut buf)).await??;
    assert_eq!(n, 0);
    drop(held);
    let start = Instant::now();
    loop {
        match s.get("/", None).await {
            Ok(a) if a.status == 200 => break,
            _ if start.elapsed() < Duration::from_secs(5) => sleep(Duration::from_millis(20)).await,
            other => panic!("slots were not released: {}", other.is_ok()),
        }
    }
    Ok(())
}

#[test]
fn a_generated_token_is_private_and_reused() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let (token, file) = token_from(None, dir.path())?;
    let file = file.context("file")?;
    assert_eq!(token.len(), 43);
    assert!(
        token
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(fs::metadata(&file)?.permissions().mode() & 0o777, 0o600);
    }
    assert_eq!(
        token_from(None, dir.path())?,
        (token.clone(), Some(file.clone()))
    );
    // A token from the environment wins and is never written to disk.
    let given = "operator-chosen-token-123".to_owned();
    assert_eq!(token_from(Some(given.clone()), dir.path())?, (given, None));
    for weak in ["short", "has space in the token", "contröl-characters-ok?"] {
        assert!(token_from(Some(weak.into()), dir.path()).is_err(), "{weak}");
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&file, fs::Permissions::from_mode(0o644))?;
        let err = token_from(None, dir.path()).unwrap_err().to_string();
        assert!(err.contains("权限过宽"), "{err}");
        fs::set_permissions(&file, fs::Permissions::from_mode(0o600))?;
        fs::write(&file, "\n")?;
        let err = format!("{:#}", token_from(None, dir.path()).unwrap_err());
        assert!(err.contains("删除该文件"), "{err}");
        fs::remove_file(&file)?;
        std::os::unix::fs::symlink("/etc/hostname", &file)?;
        let err = token_from(None, dir.path()).unwrap_err().to_string();
        assert!(err.contains("不是普通文件"), "{err}");
    }
    Ok(())
}

#[test]
fn host_names_and_shown_addresses() -> Result<()> {
    assert_eq!(
        extra_hosts(" Console.Example ,10.0.0.5,[fd00::1],")?,
        ["console.example", "10.0.0.5", "[fd00::1]"]
    );
    assert!(extra_hosts("")?.is_empty());
    assert_eq!(
        extra_hosts("127.0.0.1, .CloudShell.dev")?,
        ["127.0.0.1", CLOUD_SHELL]
    );
    for bad in [
        "host:8787",
        "user@host",
        "a b",
        "host/path",
        "*",
        ".dev",
        ".example.com",
        "*.cloudshell.dev",
        ".cloudshell.dev:443",
    ] {
        assert!(extra_hosts(bad).is_err(), "{bad}");
    }
    assert_eq!(
        shown("0.0.0.0:8787".parse()?),
        "127.0.0.1:8787".parse::<SocketAddr>()?
    );
    assert_eq!(shown("[::]:1".parse()?), "[::1]:1".parse::<SocketAddr>()?);
    assert_eq!(
        shown("10.0.0.5:1".parse()?),
        "10.0.0.5:1".parse::<SocketAddr>()?
    );
    Ok(())
}

#[tokio::test]
async fn the_cluster_page_turns_automatic_following_on_and_off() -> Result<()> {
    let s = Console::start(true).await?;
    let cfg = Config::load("config.json")?;
    let mut w = Watchlist::load("watchlist.json")?;
    let on = json!({"on": true});
    // A bot of an older version would never follow anyone automatically.
    let a = s.post_json("/api/follow-auto", &on).await?;
    assert_eq!(a.status, 409);
    assert!(
        a.body["error"]
            .as_str()
            .unwrap_or_default()
            .contains("旧版本")
    );
    w.live_allowlist = vec![w.accounts[0].address.clone()];
    let mut c = db::open(&s.path)?;
    db::write(&mut c, |c| {
        follow::adopt(c, &cfg, &w, &follow::configured(&cfg, &w, true), now())?;
        Ok(())
    })?;
    let a = s.get("/api/watch", Some(TOKEN)).await?;
    assert_eq!(a.body["follow_auto"], json!(false));

    // Requests another site could make the browser send, and bodies the page never sends.
    let body = on.to_string();
    let host = s.host();
    for (extra, status) in [
        (
            "Sec-Fetch-Site: cross-site\r\nContent-Type: application/json\r\n",
            403,
        ),
        (
            "Origin: http://attacker.example\r\nContent-Type: application/json\r\n",
            403,
        ),
        ("Content-Type: text/plain\r\n", 415),
    ] {
        let head = format!(
            "POST /api/follow-auto HTTP/1.1\r\nHost: {host}\r\n{extra}X-Console-Token: {TOKEN}\r\nContent-Length: {}\r\n",
            body.len()
        );
        assert_eq!(s.send(&head, &body).await?.status, status, "{extra:?}");
    }
    let head = format!(
        "POST /api/follow-auto HTTP/1.1\r\nHost: {host}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n",
        body.len()
    );
    assert_eq!(s.send(&head, &body).await?.status, 401);
    let a = s.get("/api/follow-auto", Some(TOKEN)).await?;
    assert_eq!((a.status, a.header("allow")), (405, Some("POST")));
    for bad in [
        json!({}),
        json!({"on": "yes"}),
        json!({"on": true, "follow": true}),
    ] {
        let a = s.post_json("/api/follow-auto", &bad).await?;
        assert_eq!(a.status, 400, "{bad}");
    }
    assert!(!follow::auto(&c)?);
    assert!(s.alerts(follow::CHANGED)?.is_empty());

    // On: the page, the overview and Telegram say so. The live ledger warns of real money.
    let a = s.post_json("/api/follow-auto", &on).await?;
    assert_eq!(a.status, 200, "{}", a.body);
    assert_eq!(a.body["follow_auto"], json!(true));
    let overview = s.get("/api/overview", Some(TOKEN)).await?;
    assert_eq!(overview.body["follow_auto"], json!(true));
    let sent = s.alerts(follow::CHANGED)?;
    assert_eq!(sent.len(), 1);
    assert!(
        sent[0].contains("新关联账号自动跟单已打开") && sent[0].contains("真钱"),
        "{}",
        sent[0]
    );
    // Twice is refused, so that a second open page learns it is on already.
    let a = s.post_json("/api/follow-auto", &on).await?;
    assert_eq!(
        (a.status, a.body["error"].as_str()),
        (409, Some("已经是打开的"))
    );
    let a = s
        .post_json("/api/follow-auto", &json!({"on": false}))
        .await?;
    assert_eq!(a.status, 200, "{}", a.body);
    assert_eq!(a.body["follow_auto"], json!(false));
    assert!(!follow::auto(&c)?);
    let sent = s.alerts(follow::CHANGED)?;
    assert_eq!(sent.len(), 2);
    assert!(sent[1].contains("已关闭"), "{}", sent[1]);
    Ok(())
}

/// The wallets whose gas and USDT going out are watched: checked first, saved only against
/// the list the check saw, and only from the page.
#[tokio::test]
async fn the_cluster_page_adds_and_removes_funding_wallets() -> Result<()> {
    let s = Console::start(false).await?;
    let w = Watchlist::load("watchlist.json")?;
    let c = db::open(&s.path)?;
    let wallet = "0x00000000000000000000000000000000000000fd";
    let other = "0x00000000000000000000000000000000000000fe";
    let funders = || crate::monitor::funders(&c);
    let a = s.get("/api/watch", Some(TOKEN)).await?;
    assert_eq!(a.body["funders"], json!([]));
    assert_eq!(a.body["funders_limit"], json!(20));
    assert_eq!(a.body["builtin_funders"], json!(w.funding_and_relay.len()));

    // Requests another site could make the browser send, and bodies the page never sends.
    let add = json!({"items": [{"address": wallet, "name": "金主"}]});
    let body = add.to_string();
    let host = s.host();
    for (extra, status) in [
        (
            "Sec-Fetch-Site: cross-site\r\nContent-Type: application/json\r\n",
            403,
        ),
        (
            "Origin: http://attacker.example\r\nContent-Type: application/json\r\n",
            403,
        ),
        ("Content-Type: text/plain\r\n", 415),
    ] {
        let head = format!(
            "POST /api/funders HTTP/1.1\r\nHost: {host}\r\n{extra}X-Console-Token: {TOKEN}\r\nContent-Length: {}\r\n",
            body.len()
        );
        assert_eq!(s.send(&head, &body).await?.status, status, "{extra:?}");
    }
    let head = format!(
        "POST /api/funders HTTP/1.1\r\nHost: {host}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n",
        body.len()
    );
    assert_eq!(s.send(&head, &body).await?.status, 401);
    let a = s.get("/api/funders", Some(TOKEN)).await?;
    assert_eq!((a.status, a.header("allow")), (405, Some("POST")));
    let many = (0..21)
        .map(|i| json!({"address": format!("0x{:040x}", 0x1000 + i)}))
        .collect::<Vec<_>>();
    for bad in [
        json!({}),
        json!({"items": []}),
        json!({"items": many}),
        json!({"items": [{"address": "0x12"}]}),
        json!({"items": [{"address": wallet, "follow": true}]}),
        json!({"items": [{"address": wallet}], "on": true}),
    ] {
        let a = s.post_json("/api/funders", &bad).await?;
        assert_eq!(a.status, 400, "{bad}");
    }
    // Saving without the list the check saw is refused.
    let a = s.post_json("/api/funders", &add).await?;
    assert_eq!(
        (a.status, a.body["error"].as_str()),
        (409, Some("资金钱包名单刚被改过，请重新发送"))
    );
    assert!(funders()?.is_empty());
    assert!(s.alerts("资金钱包已修改")?.is_empty());

    // A check says what saving would do and saves nothing.
    let mut check = add.clone();
    check["check"] = json!(true);
    let plan = s.post_json("/api/funders", &check).await?;
    assert_eq!(plan.status, 200, "{}", plan.body);
    assert_eq!(
        plan.body["lines"],
        json!([format!("添加：{wallet}，备注 金主")])
    );
    assert_eq!(
        (
            &plan.body["save"],
            &plan.body["count"],
            &plan.body["problems"]
        ),
        (&json!(1), &json!(1), &json!([]))
    );
    assert!(funders()?.is_empty());
    // What cannot be a funding wallet is named with the reason and is not counted.
    let known = &w.accounts[0].address;
    let refused = s
        .post_json(
            "/api/funders",
            &json!({"items": [{"address": known}, {"address": &w.funding_and_relay[0]}], "check": true}),
        )
        .await?;
    assert_eq!(refused.body["save"], json!(0), "{}", refused.body);
    let lines = refused.body["lines"].as_array().unwrap();
    assert!(
        lines[0].as_str().unwrap().contains("不能添加")
            && lines[0].as_str().unwrap().contains("Predict 账号"),
        "{lines:?}"
    );
    assert!(lines[1].as_str().unwrap().contains("内置"), "{lines:?}");

    // Saved against that list: the page shows it, Telegram is told, the audit says who.
    let mut save = add.clone();
    save["revision"] = plan.body["revision"].clone();
    let a = s.post_json("/api/funders", &save).await?;
    assert_eq!(a.status, 200, "{}", a.body);
    assert_eq!(
        a.body["changes"],
        json!([
            format!("添加：{wallet}，备注 金主"),
            "现在盯 1 个资金钱包。从现在起，它转 Gas 或 USDT 给谁都会跟进，之前的转账不补查"
        ])
    );
    let row = &a.body["funders"][0];
    assert_eq!(
        (&row["address"], &row["name"], &row["state"]),
        (&json!(wallet), &json!("金主"), &json!("ok"))
    );
    assert_eq!(funders()?[wallet].name, "金主");
    let sent = s.alerts("资金钱包已修改")?;
    assert_eq!(sent.len(), 1);
    assert!(
        sent[0].contains("来自网页控制台：资金钱包已修改"),
        "{}",
        sent[0]
    );
    let audit: String = c.query_row(
        "SELECT data FROM audit WHERE kind='funders' ORDER BY id DESC LIMIT 1",
        [],
        |r| r.get(0),
    )?;
    let audit: Value = serde_json::from_str(&audit)?;
    assert_eq!(audit["by"], json!("web"));
    // The same check again is stale: the list has changed since.
    let again = json!({"items": [{"address": other}], "revision": plan.body["revision"]});
    let a = s.post_json("/api/funders", &again).await?;
    assert_eq!(a.status, 409, "{}", a.body);
    assert_eq!(funders()?.len(), 1);

    // A check says whether what the wallet leads to is followed without asking. Once that
    // has been switched elsewhere, what the check said is wrong and it is not saved.
    assert_eq!(plan.body["follow_auto"], json!(false));
    {
        // The switch can be set once the bot has stored whom it follows.
        let cfg = Config::load("config.json")?;
        let mut c = db::open(&s.path)?;
        db::write(&mut c, |c| {
            follow::adopt(c, &cfg, &w, &follow::configured(&cfg, &w, false), now())?;
            Ok(())
        })?;
    }
    let ask = json!({"items": [{"address": other}], "check": true});
    for (seen, now_on) in [(false, true), (true, false)] {
        let plan = s.post_json("/api/funders", &ask).await?;
        assert_eq!(plan.body["follow_auto"], json!(seen), "{}", plan.body);
        let a = s
            .post_json("/api/follow-auto", &json!({"on": now_on}))
            .await?;
        assert_eq!(a.status, 200, "{}", a.body);
        let stale = json!({"items": [{"address": other}], "revision": plan.body["revision"]});
        let a = s.post_json("/api/funders", &stale).await?;
        assert_eq!(
            (a.status, a.body["error"].as_str()),
            (
                409,
                Some("自动跟单的开关刚被改过，核对时说的已经不对，请重新发送")
            )
        );
        assert_eq!(funders()?.len(), 1);
    }

    // Gas it hands out shows among the addresses under review as an amount of BNB. A
    // wallet that links nothing any more shows as such.
    let cfg = Config::load("config.json")?;
    let fresh = "0x00000000000000000000000000000000000000fc";
    let mut g = crate::monitor::Graph::load(&c, &w)?;
    let hop = crate::protocol::Transfer {
        token: crate::monitor::BNB.into(),
        from: wallet.into(),
        to: fresh.into(),
        amount: "0.004".parse()?,
        block: 9,
        index: 0,
        tx: crate::protocol::keccak("gas"),
        time: now(),
    };
    assert!(crate::monitor::Tracker::new(&w, &cfg).gas(&c, &mut g, &hop, Some(0))?);
    g.save(&c)?;
    let a = s.get("/api/watch", Some(TOKEN)).await?;
    let rows = a.body["candidates"].as_array().unwrap();
    let row = rows.iter().find(|r| r["address"] == json!(fresh)).unwrap();
    assert_eq!(
        (&row["bnb"], &row["by_gas"], &row["amount"], &row["from"]),
        (&json!(true), &json!(true), &json!("0.004"), &json!(wallet))
    );
    for state in ["public", "contract"] {
        let mut g = crate::monitor::Graph::load(&c, &w)?;
        g.public.clear();
        match state {
            "public" => g.public.insert(wallet.into()),
            _ => g.contracts.insert(wallet.into()),
        };
        g.save(&c)?;
        let a = s.get("/api/watch", Some(TOKEN)).await?;
        assert_eq!(a.body["funders"][0]["state"], json!(state));
    }

    // Removing is checked and saved the same way.
    let gone = json!({"items": [{"address": wallet}], "remove": true, "check": true});
    let plan = s.post_json("/api/funders", &gone).await?;
    assert_eq!(plan.body["lines"], json!(["移除：金主（0x00000000…）"]));
    assert_eq!(plan.body["count"], json!(0));
    assert_eq!(funders()?.len(), 1);
    // Taking one off the list says nothing of the switch, and is saved whatever that is.
    let a = s
        .post_json("/api/follow-auto", &json!({"on": true}))
        .await?;
    assert_eq!(a.status, 200, "{}", a.body);
    let a = s
        .post_json(
            "/api/funders",
            &json!({"items": [{"address": wallet}], "remove": true, "revision": plan.body["revision"]}),
        )
        .await?;
    assert_eq!(a.status, 200, "{}", a.body);
    assert_eq!(a.body["funders"], json!([]));
    assert!(funders()?.is_empty());
    assert_eq!(s.alerts("资金钱包已修改")?.len(), 2);
    Ok(())
}

#[tokio::test]
async fn the_cluster_page_adds_and_removes_accounts_on_polymarket() -> Result<()> {
    let s = Console::start(false).await?;
    let mut c = db::open(&s.path)?;
    let cfg = Config::load("config.json")?;
    let first = "0x00000000000000000000000000000000000b0b01";
    let second = "0x00000000000000000000000000000000000b0b02";
    let accounts = || crate::poly::accounts(&c);
    let a = s.get("/api/watch", Some(TOKEN)).await?;
    let list = (&a.body["poly"], &a.body["poly_limit"]);
    assert_eq!(list, (&json!([]), &json!(20)));

    // Requests another site could make the browser send, and bodies the page never sends.
    let text = format!("{first} 甲\nhttps://polymarket.com/profile/{second}");
    let add = json!({"text": text, "follow": true});
    let body = add.to_string();
    let host = s.host();
    for (extra, status) in [
        (
            "Sec-Fetch-Site: cross-site\r\nContent-Type: application/json\r\n",
            403,
        ),
        (
            "Origin: http://attacker.example\r\nContent-Type: application/json\r\n",
            403,
        ),
        ("Content-Type: text/plain\r\n", 415),
    ] {
        let head = format!(
            "POST /api/poly HTTP/1.1\r\nHost: {host}\r\n{extra}X-Console-Token: {TOKEN}\r\nContent-Length: {}\r\n",
            body.len()
        );
        assert_eq!(s.send(&head, &body).await?.status, status, "{extra:?}");
    }
    let head = format!(
        "POST /api/poly HTTP/1.1\r\nHost: {host}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n",
        body.len()
    );
    assert_eq!(s.send(&head, &body).await?.status, 401);
    let a = s.get("/api/poly", Some(TOKEN)).await?;
    assert_eq!((a.status, a.header("allow")), (405, Some("POST")));
    let many = (0..21)
        .map(|i| format!("0x{:040x}", 0x1000 + i))
        .collect::<Vec<_>>();
    for (bad, why) in [
        (json!({}), "格式不对"),
        (json!({"text": [first]}), "格式不对"),
        (json!({"text": first, "remark": "甲"}), "格式不对"),
        (json!({"text": ""}), "一次填 1 到 20 个地址"),
        (json!({"text": many.join("\n")}), "一次填 1 到 20 个地址"),
        (json!({"text": "0x12 甲"}), "不是有效的账号地址：0x12"),
        (
            json!({"text": format!("https://bscscan.com/address/{first}")}),
            "不是有效的账号地址",
        ),
        (json!({"text": "a.com/1 b.com/2 c.com/3 d.com/4"}), "4 处"),
    ] {
        let a = s.post_json("/api/poly", &bad).await?;
        let said = a.body["error"].as_str().unwrap_or_default();
        assert!(a.status == 400 && said.contains(why), "{bad}: {said}");
    }
    // Saving without the list the check saw is refused.
    let a = s.post_json("/api/poly", &add).await?;
    assert_eq!(
        (a.status, a.body["error"].as_str()),
        (409, Some("Poly 名单刚被改过，请重新发送"))
    );
    assert!(accounts()?.is_empty());

    // A check says what saving would do and saves nothing.
    let mut check = add.clone();
    check["check"] = json!(true);
    let plan = s.post_json("/api/poly", &check).await?;
    assert_eq!(plan.status, 200, "{}", plan.body);
    let lines = json!([
        format!("添加，跟单：甲 {first}"),
        format!("添加，跟单：{second}")
    ]);
    assert_eq!(plan.body["lines"], lines);
    assert_eq!(
        (
            &plan.body["save"],
            &plan.body["count"],
            &plan.body["problems"]
        ),
        (&json!(2), &json!(2), &json!([]))
    );
    let terms = plan.body["terms"].as_str().unwrap();
    assert!(
        terms.contains("在 Predict 同一场买同方向") && !terms.contains("真钱"),
        "{terms}"
    );
    assert!(terms.contains("（12%）结果相反"), "{terms}");
    assert!(accounts()?.is_empty() && s.alerts("Poly 名单已修改")?.is_empty());

    // Saved against that list: the page shows it, Telegram is told, the audit says who.
    let mut save = add.clone();
    save["revision"] = plan.body["revision"].clone();
    let a = s.post_json("/api/poly", &save).await?;
    assert_eq!(a.status, 200, "{}", a.body);
    let changes = a.body["changes"].as_array().unwrap();
    assert_eq!(changes[..2], *lines.as_array().unwrap(), "{changes:?}");
    let rows = a.body["poly"].as_array().unwrap();
    let of = |rows: &[Value], address: &str| {
        let id = json!(crate::poly::id(address));
        rows.iter().find(|r| r["address"] == id).unwrap().clone()
    };
    assert_eq!(rows.len(), 2);
    let (one, two) = (of(rows, first), of(rows, second));
    assert_eq!(
        (&one["name"], &one["follow"], &one["cash"]),
        (&json!("甲（Poly）"), &json!(true), &Value::Null)
    );
    assert_eq!(two["name"], json!("Poly 0x000000…"));
    assert_eq!(accounts()?[first].name, "甲");
    // They are no accounts on Predict: the other table does not have them.
    let others = a.body["accounts"].as_array().unwrap();
    let theirs = |r: &&Value| r["address"].as_str().is_some_and(crate::poly::is);
    assert_eq!(others.iter().filter(theirs).count(), 0);
    let sent = s.alerts("Poly 名单已修改")?;
    assert_eq!(sent.len(), 1);
    assert!(
        sent[0].contains("来自网页控制台：Poly 名单已修改") && !sent[0].contains("poly-"),
        "{}",
        sent[0]
    );
    let audit: String = c.query_row(
        "SELECT data FROM audit WHERE kind='poly_accounts' ORDER BY id DESC LIMIT 1",
        [],
        |r| r.get(0),
    )?;
    assert_eq!(
        serde_json::from_str::<Value>(&audit)?["by"],
        json!("web"),
        "{audit}"
    );
    // The same check again is stale: the list has changed since.
    let a = s.post_json("/api/poly", &save).await?;
    assert_eq!(a.status, 409, "{}", a.body);

    // One of them by itself: watched only, and with a share and limits of its own.
    let ask = json!({"text": crate::poly::id(second), "check": true});
    let plan = s.post_json("/api/poly", &ask).await?;
    assert_eq!(plan.body["lines"], json!([format!("改为只观察：{second}")]));
    let save = json!({"text": second, "revision": plan.body["revision"]});
    let a = s.post_json("/api/poly", &save).await?;
    let two = of(a.body["poly"].as_array().unwrap(), second);
    assert_eq!((a.status, &two["follow"]), (200, &json!(false)));
    let ratio = json!({"wallet": crate::poly::id(first), "ratio": "0.03", "check": true});
    let plan = s.post_json("/api/wallet-ratio", &ratio).await?;
    assert_eq!(plan.status, 200, "{}", plan.body);
    // What is shown of it is the address, not the id that names the account in the ledger.
    let mut shown = plan.body.clone();
    assert_eq!(shown["wallet"].take(), json!(crate::poly::id(first)));
    assert!(!shown.to_string().contains("poly-"), "{shown}");
    let ratio = json!({
        "wallet": crate::poly::id(first),
        "ratio": "0.03",
        "revision": plan.body["revision"],
        "global_risk_revision": plan.body["global_risk_revision"],
    });
    let a = s.post_json("/api/wallet-ratio", &ratio).await?;
    assert_eq!(a.status, 200, "{}", a.body);
    let a = s.get("/api/watch", Some(TOKEN)).await?;
    let one = of(a.body["poly"].as_array().unwrap(), first);
    assert_eq!(one["rule"]["ratio"], json!("0.03"), "{one}");
    let set = s.alerts("单钱包跟单比例已修改")?;
    assert!(
        set.len() == 1 && !set[0].contains("poly-") && set[0].contains("甲"),
        "{set:?}"
    );

    // Its bets stand among the decisions and in the review under its name.
    let m = {
        let set = crate::config::read_json::<crate::replay::Simulation>("simulation.json")?;
        set.market(Path::new("fixtures"))?
    };
    let row = json!({
        "proxy_wallet": first,
        "transaction_hash": crate::protocol::keccak("bet"),
        "slug": format!("btc-updown-5m-{}", m.start / 1000),
        "side": "BUY", "outcome": "Up", "size": 1000, "price": 0.5,
        "timestamp": m.start / 1000 + 30,
    });
    let bet = crate::poly::trade(&row)?;
    let mut total = crate::poly::Total::default();
    total.add(&bet)?;
    let e = crate::engine::Engine::new(&cfg, &Watchlist::load("watchlist.json")?);
    let seen = m.start + 32_000;
    db::write(&mut c, |c| {
        let fill = crate::poly::fresh(c, &bet, total, &m)?.context("nothing new")?;
        let o = crate::engine::Observation {
            fill: &fill,
            market: &m,
            book: None,
            observed: seen,
            now: seen,
            history: false,
        };
        e.ingest_poly(c, o, None).map(|_| ())
    })?;
    let a = s.get("/api/decisions", Some(TOKEN)).await?;
    let row = &a.body[0];
    assert_eq!(
        (&row["wallet"], &row["name"]),
        (&json!(crate::poly::id(first)), &json!("甲（Poly）")),
        "{}",
        a.body
    );

    // The overview counts them, by whether they are followed.
    let o = s.get("/api/overview", Some(TOKEN)).await?.body;
    assert_eq!(
        (&o["poly_followed"], &o["poly_watched"]),
        (&json!(1), &json!(1)),
        "{o}"
    );
    // Whether a position of ours came after one of them, or an order without a result.
    let ours = |body: &Value, address: &str| {
        let row = of(body["poly"].as_array().unwrap(), address);
        (
            row["has_open_position"].clone(),
            row["has_pending_order"].clone(),
        )
    };
    let a = s.get("/api/watch", Some(TOKEN)).await?.body;
    assert_eq!(a["poly_rounds"], json!("BTC 5 分钟场"));
    assert_eq!(ours(&a, first), (json!(false), json!(false)));
    let id = crate::poly::id(first);
    let intent = json!({
        "id": "cluster:1:1", "hash": "0xh1", "market": m.id, "source": "56:tx:1",
        "leader": id, "dir": "U", "side": "BUY", "seq": 1,
        "target_qty": "0", "requested": "5", "limit": "0.6", "vwap": "0.5", "slippage": "",
        "expected": {"qty":"10","cash":"5","fee":"0","fee_in_received_asset":"0","avg":"0.5","worst":"0.5","impact":"","full":true},
        "status": "UNKNOWN", "filled": {"cash":"0","qty":"0","fee_asset":"0"}
    });
    c.execute(
        "INSERT INTO intents VALUES('cluster:1:1','0xh1',?,'UNKNOWN','56:tx:1',?)",
        rusqlite::params![m.id, intent.to_string()],
    )?;
    let a = s.get("/api/watch", Some(TOKEN)).await?.body;
    assert_eq!(ours(&a, first), (json!(false), json!(true)));
    assert_eq!(ours(&a, second), (json!(false), json!(false)));
    c.execute("DELETE FROM intents", [])?;
    db::write(&mut c, |c| {
        let mut p = Portfolio::load(c, &cfg, seen)?;
        let mut held = serde_json::Map::new();
        for (key, value) in [
            ("leader", json!(id)),
            ("dir", json!("U")),
            ("opens", json!(1)),
            ("sold", json!(false)),
            ("seq", json!(1)),
        ] {
            held.insert(key.into(), value);
        }
        for key in ["qty", "basis", "spent"] {
            held.insert(key.into(), json!("10"));
        }
        let held = serde_json::from_value(Value::Object(held))?;
        p.positions.insert(format!("{}#{id}", m.id), held);
        p.save(c)
    })?;
    let a = s.get("/api/watch", Some(TOKEN)).await?.body;
    assert_eq!(ours(&a, first), (json!(true), json!(false)));
    assert_eq!(ours(&a, second), (json!(false), json!(false)));

    // It stays on the list until that position is closed.
    let gone = json!({"text": first, "remove": true, "check": true});
    let plan = s.post_json("/api/poly", &gone).await?.body;
    let kept = plan["lines"][0].as_str().unwrap_or_default();
    assert!(kept.starts_with(&format!("不能移除：{first}")), "{plan}");
    assert_eq!(plan["save"], json!(0));
    c.execute("DELETE FROM kv WHERE key='portfolio'", [])?;
    // Removing is checked and saved the same way, and takes its own share with it.
    let plan = s.post_json("/api/poly", &gone).await?;
    assert_eq!(
        plan.body["lines"],
        json!([format!("移除：甲 {first}")]),
        "{}",
        plan.body
    );
    assert!(plan.body["terms"].as_str().unwrap().contains("移除后"));
    let gone = json!({"text": first, "remove": true, "revision": plan.body["revision"]});
    let a = s.post_json("/api/poly", &gone).await?;
    assert_eq!(a.status, 200, "{}", a.body);
    assert_eq!(a.body["poly"].as_array().unwrap().len(), 1);
    let left = db::open(&s.path)?;
    assert!(!crate::poly::accounts(&left)?.contains_key(first));
    assert!(!crate::risk::wallet_rules(&left)?.contains_key(&crate::poly::id(first)));
    assert_eq!(s.alerts("Poly 名单已修改")?.len(), 3);
    Ok(())
}

#[tokio::test]
async fn concurrent_follow_revision_conflict_and_review_cache_invalidation() -> Result<()> {
    let s = Console::start(false).await?;
    let cfg = Config::load("config.json")?;
    let w = Watchlist::load("watchlist.json")?;
    let leader = w.signals().into_iter().next().context("signal")?;
    let fresh = format!("0x{:040x}", 0xbeef_u64);
    let mut c = db::open(&s.path)?;
    db::write(&mut c, |c| {
        follow::adopt(c, &cfg, &w, &follow::configured(&cfg, &w, false), now())?;
        Ok(())
    })?;

    // Watch exposes follow_revision; check returns the same revision.
    let w1 = s.get("/api/watch", Some(TOKEN)).await?;
    let rev1 = w1.body["follow_revision"]
        .as_str()
        .context("follow_revision")?
        .to_owned();
    let chk = s
        .post_json(
            "/api/follow",
            &json!({"items": [{"address": fresh, "follow": true}], "check": true}),
        )
        .await?;
    assert_eq!(chk.status, 200);
    assert_eq!(chk.body["revision"], json!(rev1));

    // Another window unfollows `leader`, advancing revision.
    let drop_res = s
        .post_json(
            "/api/follow",
            &json!({"items": [{"address": leader, "follow": false}], "revision": rev1}),
        )
        .await?;
    assert_eq!(drop_res.status, 200, "{}", drop_res.body);
    let rev2 = drop_res.body["follow_revision"]
        .as_str()
        .context("rev2")?
        .to_owned();
    assert_ne!(rev1, rev2);

    // First window attempts to save with stale `rev1`: HTTP 409 Conflict, nothing overwritten.
    let stale = s
        .post_json(
            "/api/follow",
            &json!({"items": [{"address": leader, "follow": true}, {"address": fresh, "follow": true}], "revision": rev1}),
        )
        .await?;
    assert_eq!(stale.status, 409, "{}", stale.body);
    assert!(
        stale.body["error"]
            .as_str()
            .unwrap_or_default()
            .contains("其他窗口或设备修改"),
        "{}",
        stale.body
    );
    assert_eq!(follow::has(&c, &leader)?, Some(false));
    assert_eq!(follow::has(&c, &fresh)?, Some(false));

    // Overview carries P2 `performance` stats and rankings; review carries `stats`/`day_stats`/`rankings`
    // and invalidates its cache immediately when the console pauses opening.
    let ov = s.get("/api/overview", Some(TOKEN)).await?;
    assert!(ov.body["performance"]["today"].is_object());
    assert!(ov.body["performance"]["stats"]["points"].is_array());
    assert!(ov.body["performance"]["rankings"]["all"].is_array());
    let r1 = s.get("/api/review", Some(TOKEN)).await?;
    assert_eq!(r1.status, 200);
    assert!(r1.body["stats"]["points"].is_array());
    assert!(r1.body["day_stats"]["points"].is_array());
    assert!(r1.body["rankings"]["h24"].is_array());
    // Same response served from cache, then immediately reflects a control write.
    let r2 = s.get("/api/review", Some(TOKEN)).await?;
    assert_eq!(r1.body["controls_total"], r2.body["controls_total"]);
    assert_eq!(s.post("/api/control/pause", "").await?.status, 200);
    let r3 = s.get("/api/review", Some(TOKEN)).await?;
    assert_eq!(
        r3.body["controls_total"],
        json!(r1.body["controls_total"].as_u64().unwrap_or(0) + 1)
    );
    Ok(())
}

#[tokio::test]
async fn extended_limits_and_wallet_rule_api_work_end_to_end() -> Result<()> {
    let s = Console::start(true).await?;
    let cfg = Config::load("config.json")?;
    let mut c = db::open(&s.path)?;
    db::write(&mut c, |c| risk::adopt(c, &cfg, now()))?;
    db::put(&c, "execution_cash", &json!("300"))?;

    // 1. Live-edit maxPrice, trigger, windowMs, and streak protections via POST /api/limits.
    let o1 = s.get("/api/overview", Some(TOKEN)).await?.body;
    let base = o1["limits"]["risk"].clone();
    let mut new = base.clone();
    new["maxPrice"] = json!("0.85");
    new["trigger"] = json!("600");
    new["windowMs"] = json!(5000);
    new["maxLossStreak"] = json!(3);
    new["walletLossStreak"] = json!(2);
    new["walletCooldownMins"] = json!(45);
    let chk = s
        .post_json(
            "/api/limits",
            &json!({"base": base, "limits": new, "check": true}),
        )
        .await?;
    assert_eq!(chk.status, 200, "{}", chk.body);
    assert!(
        chk.body["changes"]
            .as_array()
            .unwrap()
            .iter()
            .any(|l| l.as_str().unwrap_or("").contains("最高买价")),
        "{}",
        chk.body
    );
    let saved = s
        .post_json("/api/limits", &json!({"base": base, "limits": new}))
        .await?;
    assert_eq!(saved.status, 200, "{}", saved.body);
    assert_eq!(saved.body["limits"]["max_price"], json!("0.85"));
    assert_eq!(saved.body["limits"]["trigger"], json!("600"));
    assert_eq!(saved.body["limits"]["window_ms"], json!(5000));
    assert_eq!(saved.body["limits"]["max_loss_streak"], json!(3));
    assert_eq!(saved.body["limits"]["wallet_loss_streak"], json!(2));
    assert_eq!(saved.body["limits"]["wallet_cooldown_mins"], json!(45));

    // 2. Set and clear an independent per-wallet rule via POST /api/wallet-rule with optimistic revision lock.
    let target = Watchlist::load("watchlist.json")?.accounts[0]
        .address
        .clone();
    // Missing revision (legacy client) must be refused with 409 Conflict.
    let no_rev = s
        .post_json(
            "/api/wallet-rule",
            &json!({"wallet": target, "rule": {"fixed": "12"}}),
        )
        .await?;
    assert_eq!(no_rev.status, 409, "{}", no_rev.body);

    let watch0 = s.get("/api/watch", Some(TOKEN)).await?;
    let rev0 = decided_on(&watch0.body);
    let set_res = s
        .post_json(
            "/api/wallet-rule",
            &json!({
                "wallet": target,
                "rule": {"fixed": "12", "maxPrice": "0.8", "dailyLoss": "30", "lossStreak": 2, "cooldownMins": 60},
                "revision": rev0
            }),
        )
        .await?;
    assert_eq!(set_res.status, 200, "{}", set_res.body);
    // Two of them are above the global limits. The answer and the alert say what holds.
    let over = [
        "每单金额填的 12 U 高于全局的 5 U，按 5 U 生效",
        "日亏损上限填的 30 U 高于全局的 20 U，按 20 U 生效",
    ];
    assert_eq!(set_res.body["overruled"], json!(over));
    let told = s.alerts("风控已修改")?.pop().unwrap_or_default();
    let notes = over.map(|line| format!("\n注意：{line}")).concat();
    assert!(told.ends_with(&notes), "{told}");
    let rev1 = decided_on(&set_res.body);
    assert_ne!(rev0, rev1);

    // High 4: second window submitting with stale rev0 must be rejected without wiping Window A's dailyLoss.
    let stale_res = s
        .post_json(
            "/api/wallet-rule",
            &json!({
                "wallet": target,
                "rule": {"fixed": "15"},
                "revision": rev0
            }),
        )
        .await?;
    assert_eq!(stale_res.status, 409, "{}", stale_res.body);

    let acc = set_res.body["accounts"]
        .as_array()
        .unwrap()
        .iter()
        .find(|a| a["address"] == json!(target))
        .unwrap();
    assert_eq!(acc["rule"]["fixed"], json!("12"));
    assert_eq!(acc["rule"]["maxPrice"], json!("0.8"));
    assert_eq!(acc["rule"]["dailyLoss"], json!("30"));
    assert!(
        acc["rule_text"]
            .as_str()
            .unwrap_or("")
            .contains("每单 12 U"),
        "{acc}"
    );
    // Clear the rule back to global defaults using latest revision rev1.
    let clr_res = s
        .post_json(
            "/api/wallet-rule",
            &json!({"wallet": target, "rule": null, "revision": rev1}),
        )
        .await?;
    assert_eq!(clr_res.status, 200, "{}", clr_res.body);
    assert_eq!(clr_res.body["overruled"], json!([]));
    let acc2 = clr_res.body["accounts"]
        .as_array()
        .unwrap()
        .iter()
        .find(|a| a["address"] == json!(target))
        .unwrap();
    assert!(acc2["rule"].is_null());

    // 3. Med 5: live mode with cash_dirty=true exposes post-fill available_cash (12.34)
    // separately from stale on-chain execution_cash (17.34), and limits check returns preview.
    let c = db::open(&s.path)?;
    db::put(&c, "live", &true)?;
    db::put(&c, "execution_cash", &"17.34")?;
    db::put(&c, "cash_dirty", &true)?;
    let mut pf = crate::orders::Portfolio::load(&c, &cfg, now())?;
    pf.cash = "12.34".parse()?;
    pf.save(&c)?;
    let ov_dirty = s.get("/api/overview", Some(TOKEN)).await?;
    assert_eq!(ov_dirty.body["execution_cash"], json!("17.34"));
    assert_eq!(ov_dirty.body["available_cash"], json!("12.34"));
    assert_eq!(ov_dirty.body["cash_dirty"], json!(true));
    assert_eq!(ov_dirty.body["limits"]["risk"]["maxLossStreak"], json!(3));
    let base_dirty = ov_dirty.body["limits"]["risk"].clone();
    let mut next_dirty = base_dirty.clone();
    next_dirty["fixed"] = json!("4");
    next_dirty["maxOrder"] = json!("4");
    let chk = s
        .post_json(
            "/api/limits",
            &json!({"base": base_dirty, "limits": next_dirty, "check": true}),
        )
        .await?;
    assert_eq!(chk.status, 200, "{}", chk.body);
    assert_eq!(chk.body["preview"]["effective_order"], json!("4"));
    assert_eq!(chk.body["preview"]["available_cash"], json!("12.34"));
    assert_eq!(chk.body["preview"]["cash_losses"], json!(3));

    // 4. Toggle instantFollow on and off via /api/limits (one-click switch in Web Console).
    let mut inst_on = base_dirty.clone();
    inst_on["instantFollow"] = json!(true);
    let chk_inst = s
        .post_json(
            "/api/limits",
            &json!({"base": base_dirty, "limits": inst_on, "check": true}),
        )
        .await?;
    assert_eq!(chk_inst.status, 200, "{}", chk_inst.body);
    assert_eq!(chk_inst.body["raises"], json!(true), "{}", chk_inst.body);
    let saved_inst = s
        .post_json(
            "/api/limits",
            &json!({"base": base_dirty, "limits": inst_on}),
        )
        .await?;
    assert_eq!(saved_inst.status, 200, "{}", saved_inst.body);
    assert_eq!(saved_inst.body["limits"]["instant_follow"], json!(true));
    assert_eq!(
        saved_inst.body["limits"]["risk"]["instantFollow"],
        json!(true)
    );
    Ok(())
}

#[tokio::test]
async fn watch_snapshot_revision_matches_rules_and_overview_exposes_order_split_and_exit_gaps()
-> Result<()> {
    let s = Console::start(false).await?;
    let cfg = Config::load("config.json")?;
    let w = Watchlist::load("watchlist.json")?;
    let target = w.accounts[0].address.clone();
    let mut c = db::open(&s.path)?;
    db::write(&mut c, |tx| {
        risk::adopt(tx, &cfg, now())?;
        risk::set_wallet_rule(
            tx,
            &target,
            Some(risk::WalletRule {
                fixed: Some("8".parse()?),
                daily_loss: Some("25".parse()?),
                ..Default::default()
            }),
            now(),
        )?;
        // Populate split order states (PENDING, CANCELLED, FAILED, FILLED) for A3 metrics check.
        for (idx, (id, hash, st)) in [
            ("cluster:1:1", "0xh1", "PENDING"),
            ("cluster:1:2", "0xh2", "CANCELLED"),
            ("cluster:1:3", "0xh3", "FAILED"),
            ("cluster:1:4", "0xh4", "FILLED"),
        ]
        .into_iter()
        .enumerate()
        {
            let intent = json!({
                "id": id, "hash": hash, "market": "1", "source": format!("56:tx:{idx}"),
                "leader": target, "dir": "U", "side": "BUY", "seq": idx + 1,
                "target_qty": "0", "requested": "5", "limit": "0.6", "vwap": "0.5", "slippage": "",
                "expected": {"qty":"10","cash":"5","fee":"0","fee_in_received_asset":"0","avg":"0.5","worst":"0.5","impact":"","full":true},
                "status": st, "filled": {"cash":"0","qty":"0","fee_asset":"0"}
            });
            tx.execute(
                "INSERT INTO intents VALUES(?,?,'1',?,'src',?)",
                rusqlite::params![id, hash, st, intent.to_string()],
            )?;
        }
        // Populate an active ExitGap for R05 surfacing check.
        db::put(
            tx,
            "exit_gap:77",
            &crate::engine::ExitGap {
                market: "77".into(),
                leader: target.clone(),
                dir: crate::protocol::Direction::U,
                actual_qty: "10".parse()?,
                ideal_qty: "5".parse()?,
                gap_qty: "5".parse()?,
                target_before: "1000".parse()?,
                target_after: "500".parse()?,
                reason: "历史补账".into(),
                fill_id: "56:tx:1".into(),
                time: now(),
            },
        )?;
        Ok(())
    })?;

    // UX-02: `/api/watch` revision must match `wallet_rules_hash` of the exact snapshot rules.
    let watch = s.get("/api/watch", Some(TOKEN)).await?;
    assert_eq!(watch.status, 200);
    let rules = risk::wallet_rules(&c)?;
    assert_eq!(
        watch.body["wallet_rules_revision"],
        json!(risk::wallet_rules_hash(&rules)?)
    );

    // A3 + R05: `/api/overview` splits pending/cancelled/failed orders and exposes `exit_gaps`.
    let ov = s.get("/api/overview", Some(TOKEN)).await?;
    assert_eq!(ov.status, 200);
    assert_eq!(ov.body["metrics"]["orders"], json!(4));
    assert_eq!(ov.body["metrics"]["pending_orders"], json!(1));
    assert_eq!(ov.body["metrics"]["cancelled_orders"], json!(1));
    assert_eq!(ov.body["metrics"]["failed"], json!(1));
    assert_eq!(ov.body["exit_gaps"]["77"]["gap_qty"], json!("5"));

    let pos = s.get("/api/positions", Some(TOKEN)).await?;
    assert_eq!(pos.status, 200);
    assert_eq!(pos.body["exit_gaps"]["77"]["ideal_qty"], json!("5"));

    // UX-09: Warm review cache + emergency stop commits cleanly and invalidates review cache.
    let _ = s.get("/api/review", Some(TOKEN)).await?;
    let em = s.post("/api/control/emergency", "").await?;
    assert_eq!(em.status, 200, "{}", em.body);
    assert_eq!(em.body["emergency"], json!(true));
    assert_eq!(em.body["paused"], json!(true));
    assert!(s.flag("emergency")?);

    // Ended historical frozen markets fold into `ended_locks`, while active ones stay in `sources`.
    let t = now();
    db::write(&mut c, |tx| {
        db::put(
            tx,
            "market_meta:5300001",
            &json!({"id":"5300001","start":t - 600_000,"end":t - 300_000}),
        )?;
        db::put(tx, "lock:5300001", &true)?;
        db::put(
            tx,
            "market_meta:5399999",
            &json!({"id":"5399999","start":t - 60_000,"end":t + 240_000}),
        )?;
        db::put(tx, "lock:5399999", &true)?;
        Ok(())
    })?;
    let ov_locks = s.get("/api/overview", Some(TOKEN)).await?;
    assert_eq!(ov_locks.body["ended_locks"], json!(1));
    assert!(ov_locks.body["sources"].get("lock:5300001").is_none());
    assert_eq!(ov_locks.body["sources"]["lock:5399999"], json!(true));
    Ok(())
}

#[tokio::test]
async fn mute_endpoint_and_predict_absence_badges_work_end_to_end() -> Result<()> {
    let s = Console::start(false).await?;
    let cfg = Config::load("config.json")?;
    let w = Watchlist::load("watchlist.json")?;
    let target = w.accounts[0].address.clone();
    let non_predict = format!("0x{:040x}", 0x9999_8888u64);
    let mut c = db::open(&s.path)?;
    db::write(&mut c, |tx| {
        follow::adopt(tx, &cfg, &w, &follow::configured(&cfg, &w, false), now())?;
        follow::change(
            tx,
            &cfg,
            &w,
            &[follow::Item {
                address: non_predict.clone(),
                follow: true,
                name: String::new(),
            }],
            follow::By::Web,
            now(),
        )?;
        db::put(tx, &format!("predict_exists:{non_predict}"), &false)?;
        Ok(())
    })?;

    let w0 = s.get("/api/watch", Some(TOKEN)).await?;
    assert_eq!(w0.status, 200);
    assert_eq!(w0.body["muted_count"], json!(0));
    assert_eq!(w0.body["missing_predict_count"], json!(1));
    let rev0 = w0.body["follow_revision"]
        .as_str()
        .context("follow_revision")?
        .to_owned();
    let find = |body: &Value, addr: &str| {
        body["accounts"]
            .as_array()
            .unwrap()
            .iter()
            .find(|a| a["address"] == json!(addr))
            .unwrap()
            .clone()
    };
    assert_eq!(find(&w0.body, &non_predict)["predict_exists"], json!(false));
    assert_eq!(find(&w0.body, &non_predict)["muted"], json!(false));
    assert_eq!(find(&w0.body, &non_predict)["follow"], json!(true));

    // Missing or stale revision is rejected with 409 Conflict.
    let no_rev = s
        .post_json(
            "/api/mute",
            &json!({"addresses": [non_predict], "mute": true}),
        )
        .await?;
    assert_eq!(no_rev.status, 409, "{}", no_rev.body);

    // Muting both `non_predict` and `target` removes them from follow and hides missing count.
    let muted = s
        .post_json(
            "/api/mute",
            &json!({"addresses": [non_predict, target], "mute": true, "revision": rev0}),
        )
        .await?;
    assert_eq!(muted.status, 200, "{}", muted.body);
    assert_eq!(muted.body["muted_count"], json!(2));
    assert_eq!(muted.body["missing_predict_count"], json!(0));
    assert_eq!(find(&muted.body, &non_predict)["muted"], json!(true));
    assert_eq!(find(&muted.body, &non_predict)["follow"], json!(false));
    let rev1 = muted.body["follow_revision"]
        .as_str()
        .context("rev1")?
        .to_owned();
    assert_ne!(rev0, rev1);

    // Trying to follow a muted address via /api/follow is refused with 409.
    let refollow = s
        .post_json(
            "/api/follow",
            &json!({"items": [{"address": non_predict, "follow": true}], "revision": rev1}),
        )
        .await?;
    assert_eq!(refollow.status, 409, "{}", refollow.body);

    // Unmuting restores as watch-only (`follow: false`) and restores `missing_predict_count: 1`.
    let unmuted = s
        .post_json(
            "/api/mute",
            &json!({"addresses": [non_predict], "mute": false, "revision": rev1}),
        )
        .await?;
    assert_eq!(unmuted.status, 200, "{}", unmuted.body);
    assert_eq!(unmuted.body["muted_count"], json!(1));
    assert_eq!(unmuted.body["missing_predict_count"], json!(1));
    assert_eq!(find(&unmuted.body, &non_predict)["muted"], json!(false));
    assert_eq!(find(&unmuted.body, &non_predict)["follow"], json!(false));
    Ok(())
}

#[tokio::test]
async fn monitor_tier_and_wake_endpoints_work_end_to_end() -> Result<()> {
    let s = Console::start(false).await?;
    let cfg = Config::load("config.json")?;
    let w = Watchlist::load("watchlist.json")?;
    let watch_only = w
        .accounts
        .iter()
        .find(|a| !a.paper_signal)
        .unwrap_or(&w.accounts[0])
        .address
        .clone();
    let now_ms = now();
    let ten_days_ago = now_ms - 10 * 86_400_000;
    let mut c = db::open(&s.path)?;
    db::write(&mut c, |tx| {
        follow::adopt(tx, &cfg, &w, &follow::configured(&cfg, &w, false), now_ms)?;
        // Ensure `watch_only` is watch-only and has 10 days of confirmed zero balance + clean activity.
        let mut list = follow::list(tx, &cfg, &w)?;
        list.remove(&watch_only);
        db::put(tx, follow::IN_FORCE, &list)?;
        let mut g = crate::monitor::Graph::load(tx, &w)?;
        g.snapshot(
            tx,
            &cfg,
            &crate::monitor::Balances::from([(watch_only.clone(), crate::units::ZERO)]),
            100,
            ten_days_ago,
        )?;
        g.snapshot(
            tx,
            &cfg,
            &crate::monitor::Balances::from([(watch_only.clone(), crate::units::ZERO)]),
            200,
            now_ms - 60_000,
        )?;
        g.save(tx)?;
        let mut st = crate::tier::WalletMonitor::load_one(tx, &watch_only)?;
        st.zero_since_ms = Some(ten_days_ago);
        st.balance_checked_ms = now_ms - 60_000;
        st.save_one(tx, &watch_only)?;
        db::put(
            tx,
            &format!("activity_status:{watch_only}"),
            &follow::WalletActivityStatus {
                last_checked_ms: now_ms - 60_000,
                last_ok_ms: Some(now_ms - 60_000),
                v1_ok: Some(true),
                v2_ok: Some(true),
                consecutive_failures: 0,
                last_error: None,
            },
        )?;
        Ok(())
    })?;

    // 1. `/api/watch` exposes `monitor_summary`, `tier_config`, `follow_limit: 100`, and Dormant row.
    let w0 = s.get("/api/watch", Some(TOKEN)).await?;
    assert_eq!(w0.status, 200, "{}", w0.body);
    assert_eq!(w0.body["follow_limit"], json!(100));
    assert_eq!(w0.body["tier_config"]["enabled"], json!(true));
    assert_eq!(w0.body["monitor_summary"]["dormant"], json!(1));
    let find = |body: &Value, addr: &str| {
        body["accounts"]
            .as_array()
            .unwrap()
            .iter()
            .find(|a| a["address"] == json!(addr))
            .unwrap()
            .clone()
    };
    let row0 = find(&w0.body, &watch_only);
    assert_eq!(row0["tier"], json!("dormant"));
    assert_eq!(row0["follow"], json!(false));

    // 2. `POST /api/monitor-tier` turns smart dormancy OFF -> Dormant immediately restores to Normal.
    let off = s
        .post_json("/api/monitor-tier", &json!({"config": {"enabled": false}}))
        .await?;
    assert_eq!(off.status, 200, "{}", off.body);
    assert_eq!(off.body["tier_config"]["enabled"], json!(false));
    assert_eq!(off.body["monitor_summary"]["dormant"], json!(0));
    assert_eq!(find(&off.body, &watch_only)["tier"], json!("normal"));

    // Invalid threshold rejected with 409 Conflict.
    let bad = s
        .post_json(
            "/api/monitor-tier",
            &json!({"config": {"lowIdleHours": 9999}}),
        )
        .await?;
    assert_eq!(bad.status, 409, "{}", bad.body);

    // Re-enable smart dormancy -> returns to Dormant cleanly.
    let on = s
        .post_json("/api/monitor-tier", &json!({"config": {"enabled": true}}))
        .await?;
    assert_eq!(on.status, 200, "{}", on.body);
    assert_eq!(find(&on.body, &watch_only)["tier"], json!("dormant"));

    // 3. `POST /api/wake` wakes the dormant wallet to Priority WITHOUT auto-enabling follow.
    let woken = s
        .post_json(
            "/api/wake",
            &json!({"address": watch_only, "refresh": false}),
        )
        .await?;
    assert_eq!(woken.status, 200, "{}", woken.body);
    let row_w = find(&woken.body, &watch_only);
    assert_eq!(row_w["tier"], json!("priority"));
    assert_eq!(row_w["follow"], json!(false));

    // 4. `POST /api/wake` with `refresh: true` succeeds cleanly.
    let ref_r = s
        .post_json(
            "/api/wake",
            &json!({"address": watch_only, "refresh": true}),
        )
        .await?;
    assert_eq!(ref_r.status, 200, "{}", ref_r.body);
    assert_eq!(find(&ref_r.body, &watch_only)["follow"], json!(false));

    // 5. `/api/alerts` normalizes legacy `/profile/` & `/zh-cn/profile/` links without modifying SQLite.
    let target = "0x02d202e2ff628c84f3458575dc49a7ce1bb74137";
    let expected = "https://predict.fun/zh-cn/portfolio/0x02d202e2fF628C84f3458575dC49a7CE1bB74137";
    let raw_legacy = format!(
        "【模拟 · 余额超线】2026-12-19 08:00:00 北京时间\n旧A：https://predict.fun/profile/{target}\n旧B：https://predict.fun/zh-cn/profile/{target}"
    );
    db::write(&mut c, |tx| {
        tx.execute(
            "INSERT INTO alerts(id,kind,created_ms,body) VALUES('web-legacy-1','余额超线',?,?)",
            rusqlite::params![now_ms, raw_legacy],
        )?;
        Ok(())
    })?;
    let al = s.get("/api/alerts", Some(TOKEN)).await?;
    assert_eq!(al.status, 200);
    let row_al = al
        .body
        .as_array()
        .unwrap()
        .iter()
        .find(|a| a["id"] == "web-legacy-1")
        .unwrap();
    let txt = row_al["text"].as_str().unwrap();
    assert!(txt.contains(&format!("旧A：{expected}")), "{txt}");
    assert!(txt.contains(&format!("旧B：{expected}")), "{txt}");
    assert!(!txt.contains("/profile/"), "{txt}");
    let db_body: String =
        c.query_row("SELECT body FROM alerts WHERE id='web-legacy-1'", [], |r| {
            r.get(0)
        })?;
    assert_eq!(db_body, raw_legacy);
    Ok(())
}

/// The fixed chase is changed on the console like the highest price. The check before saving
/// says what the change comes to.
#[tokio::test]
async fn the_fixed_chase_is_changed_on_the_console() -> Result<()> {
    let s = Console::start(false).await?;
    let cfg = Config::load("config.json")?;
    assert_eq!(cfg.chase, "0.01".parse()?);
    let mut c = db::open(&s.path)?;
    db::write(&mut c, |c| risk::adopt(c, &cfg, now()))?;
    let limits = async || -> Result<Value> {
        Ok(s.get("/api/overview", Some(TOKEN)).await?.body["limits"].clone())
    };
    let first = limits().await?;
    let base = first["risk"].clone();
    assert_eq!(first["chase"], json!("0.01"));
    assert!(base.get("chase").is_none(), "{base}");

    let mut next = base.clone();
    next["chase"] = json!("0.2");
    let ask = json!({"base": base, "limits": next, "check": true});
    let check = s.post_json("/api/limits", &ask).await?;
    assert_eq!(check.status, 200, "{}", check.body);
    assert_eq!(check.body["changes"], json!(["固定追价：0.01 → 0.2"]));
    assert_eq!(check.body["raises"], json!(true));
    let notes = check.body["notes"].as_array().context("no notes")?;
    let note = |part: &str| {
        notes
            .iter()
            .any(|n| n.as_str().is_some_and(|n| n.contains(part)))
    };
    assert!(
        note("0.2 → 0.4，0.5 → 0.7") && note("胜率要超过 70%"),
        "{notes:?}"
    );
    assert_eq!(limits().await?["chase"], json!("0.01"));

    // One of an account's own stays below that for all.
    let who = Watchlist::load("watchlist.json")?.accounts[0]
        .address
        .clone();
    for own in ["0.05", "0.5"] {
        let rule = risk::WalletRule {
            chase: Some(own.parse()?),
            ..Default::default()
        };
        db::write(&mut c, |c| {
            risk::set_wallet_rule(c, &who, Some(rule), now())
        })?;
    }
    let saved = json!({"base": base, "limits": next});
    let saved = s.post_json("/api/limits", &saved).await?;
    assert_eq!(saved.status, 200, "{}", saved.body);
    let now_in_force = limits().await?;
    assert_eq!(now_in_force["chase"], json!("0.2"));
    assert_eq!(now_in_force["risk"]["chase"], json!("0.2"));
    let watch = s.get("/api/watch", Some(TOKEN)).await?.body;
    let accounts = watch["accounts"].as_array().context("no accounts")?;
    let row = accounts.iter().find(|a| a["address"] == json!(who));
    let row = &row.context("no row")?["effective_rule"];
    assert_eq!(row["chase"], json!("0.2"));
    // How long the rest of its buys is waited for: as for everybody, until it is set.
    assert_eq!(row["buy_quiet_ms"], json!(30));
    for (own, held) in [(Some(0), 0), (Some(250), 80), (None, 30)] {
        let revision = decided_on(&s.get("/api/watch", Some(TOKEN)).await?.body);
        let rule = own.map(|ms| json!({"buyQuietMs": ms}));
        let saved = json!({"wallet": who, "rule": rule, "revision": revision});
        let saved = s.post_json("/api/wallet-rule", &saved).await?;
        assert_eq!(saved.status, 200, "{}", saved.body);
        let rows = saved.body["accounts"].as_array().context("no accounts")?;
        let row = rows.iter().find(|a| a["address"] == json!(who));
        let row = row.context("no row")?;
        assert_eq!(row["effective_rule"]["buy_quiet_ms"], json!(held));
        assert_eq!(row["rule"]["buyQuietMs"], json!(own));
    }
    let revision = decided_on(&s.get("/api/watch", Some(TOKEN)).await?.body);
    let long = json!({"wallet": who, "rule": {"buyQuietMs": 251}, "revision": revision});
    let long = s.post_json("/api/wallet-rule", &long).await?;
    assert_eq!(long.status, 409, "{}", long.body);
    assert!(long.body["error"].as_str().unwrap().contains("250 毫秒"));

    // A percentage or cents typed by mistake is refused with the reason.
    let current = now_in_force["risk"].clone();
    for bad in ["1", "20"] {
        let mut next = current.clone();
        next["chase"] = json!(bad);
        let r = json!({"base": current, "limits": next});
        let r = s.post_json("/api/limits", &r).await?;
        assert_eq!(r.status, 409, "{}", r.body);
        let why = r.body["error"].as_str().unwrap_or_default();
        assert!(why.contains("固定追价是价格，不是百分比"), "{why}");
    }
    // Something else changed: no word on the chase.
    let mut next = current.clone();
    next["maxMarkets"] = json!(3);
    let ask = json!({"base": current, "limits": next, "check": true});
    let check = s.post_json("/api/limits", &ask).await?;
    assert_eq!(check.status, 200, "{}", check.body);
    assert!(
        !check.body.to_string().contains("最多出到"),
        "{}",
        check.body
    );
    Ok(())
}

#[tokio::test]
async fn execution_enhancement_limits_round_trip_via_api() -> Result<()> {
    let s = Console::start(false).await?;
    let cfg = Config::load("config.json")?;
    let mut c = db::open(&s.path)?;
    db::write(&mut c, |c| risk::adopt(c, &cfg, now()))?;

    let o0 = s.get("/api/overview", Some(TOKEN)).await?.body;
    let base = o0["limits"]["risk"].clone();
    assert_eq!(o0["limits"]["sizing_mode"], json!("target_cash"));
    assert_eq!(o0["limits"]["max_balance_pct"], json!("0"));
    assert_eq!(o0["limits"]["max_chase_pct"], json!("0"));
    assert_eq!(o0["limits"]["dynamic_shrink"], json!(false));
    assert_eq!(o0["limits"]["min_fill_ratio"], json!("0.95"));
    assert_eq!(o0["limits"]["limit_wait_ms"], json!(0));

    let mut next = base.clone();
    next["fixed"] = json!("0");
    next["ratio"] = json!("0.1");
    next["sizingMode"] = json!("target_shares");
    next["maxBalancePct"] = json!("0.1");
    next["maxChasePct"] = json!("0.2");
    next["dynamicShrink"] = json!(true);
    next["minFillRatio"] = json!("0.9");
    next["limitWaitMs"] = json!(250);

    // 1. Check lists human-readable diffs without persisting.
    let chk = s
        .post_json(
            "/api/limits",
            &json!({"base": base, "limits": next, "check": true}),
        )
        .await?;
    assert_eq!(chk.status, 200, "{}", chk.body);
    let changes = chk.body["changes"].to_string();
    assert!(changes.contains("目标买入份额"), "{changes}");
    assert!(changes.contains("单笔余额占比上限"), "{changes}");
    assert!(changes.contains("相对追价上限"), "{changes}");
    assert!(changes.contains("盘口不足动态缩单"), "{changes}");
    assert!(changes.contains("限价回落短等"), "{changes}");
    assert_eq!(s.risk()?, Risk::of(&cfg));

    // 2. Save persists and surfaces immediately in /api/overview.
    let saved = s
        .post_json("/api/limits", &json!({"base": base, "limits": next}))
        .await?;
    assert_eq!(saved.status, 200, "{}", saved.body);
    let o1 = s.get("/api/overview", Some(TOKEN)).await?.body;
    assert_eq!(o1["limits"]["sizing_mode"], json!("target_shares"));
    assert_eq!(o1["limits"]["max_balance_pct"], json!("0.1"));
    assert_eq!(o1["limits"]["max_chase_pct"], json!("0.2"));
    assert_eq!(o1["limits"]["dynamic_shrink"], json!(true));
    assert_eq!(o1["limits"]["min_fill_ratio"], json!("0.9"));
    assert_eq!(o1["limits"]["limit_wait_ms"], json!(250));
    assert_eq!(o1["limits"]["risk"]["sizingMode"], json!("target_shares"));
    assert_eq!(o1["limits"]["risk"]["maxBalancePct"], json!("0.1"));
    assert_eq!(o1["limits"]["risk"]["maxChasePct"], json!("0.2"));
    assert_eq!(o1["limits"]["risk"]["dynamicShrink"], json!(true));
    assert_eq!(o1["limits"]["risk"]["minFillRatio"], json!("0.9"));
    assert_eq!(o1["limits"]["risk"]["limitWaitMs"], json!(250));

    // 3. Invalid bounds are rejected with HTTP 409 and never mutate persisted state.
    let current = o1["limits"]["risk"].clone();
    for (field, bad_val) in [
        ("limitWaitMs", json!(3000)),
        ("minFillRatio", json!("0.05")),
        ("maxBalancePct", json!("1.5")),
        ("maxChasePct", json!("2")),
    ] {
        let mut bad = current.clone();
        bad[field] = bad_val;
        let r = s
            .post_json("/api/limits", &json!({"base": current, "limits": bad}))
            .await?;
        assert_eq!(r.status, 409, "{field}: {}", r.body);
        assert!(
            r.body["error"].as_str().is_some_and(|e| !e.is_empty()),
            "{field}: {}",
            r.body
        );
    }

    // 4. Switching to balance sizing and resetting helpers to defaults works cleanly.
    let mut reset = current.clone();
    reset["sizingMode"] = json!("balance");
    reset["maxBalancePct"] = json!("0");
    reset["maxChasePct"] = json!("0");
    reset["dynamicShrink"] = json!(false);
    reset["minFillRatio"] = json!("0.95");
    reset["limitWaitMs"] = json!(0);
    let r2 = s
        .post_json("/api/limits", &json!({"base": current, "limits": reset}))
        .await?;
    assert_eq!(r2.status, 200, "{}", r2.body);
    let o2 = s.get("/api/overview", Some(TOKEN)).await?.body;
    assert_eq!(o2["limits"]["sizing_mode"], json!("balance"));
    assert_eq!(o2["limits"]["dynamic_shrink"], json!(false));
    assert_eq!(o2["limits"]["limit_wait_ms"], json!(0));
    Ok(())
}

#[tokio::test]
async fn independent_mode_wallet_rules_and_hedges_api_work_end_to_end() -> Result<()> {
    let s = Console::start(false).await?;
    let cfg = Config::load("config.json")?;
    let w = Watchlist::load("watchlist.json")?;
    let wa = w.accounts[0].address.clone();
    let wb = w.accounts[1].address.clone();
    let mut c = db::open(&s.path)?;
    db::write(&mut c, |tx| {
        risk::adopt(tx, &cfg, now())?;
        follow::adopt(tx, &cfg, &w, &follow::configured(&cfg, &w, false), now())?;
        Ok(())
    })?;

    // 1. Default copy_mode is single_leader.
    let o0 = s.get("/api/overview", Some(TOKEN)).await?.body;
    assert_eq!(o0["limits"]["copy_mode"], json!("single_leader"));
    let base = o0["limits"]["risk"].clone();

    // 2. Switch to independent mode via /api/limits.
    let mut indep = base.clone();
    indep["copyMode"] = json!("independent");
    let chk = s
        .post_json(
            "/api/limits",
            &json!({"base": base, "limits": indep, "check": true}),
        )
        .await?;
    assert_eq!(chk.status, 200, "{}", chk.body);
    assert!(chk.body["changes"].to_string().contains("多地址独立"));
    let saved = s
        .post_json("/api/limits", &json!({"base": base, "limits": indep}))
        .await?;
    assert_eq!(saved.status, 200, "{}", saved.body);
    assert_eq!(saved.body["limits"]["copy_mode"], json!("independent"));

    // 3. Switch to quorum mode with 3 confirmations, and reject quorum with 1.
    let base2 = saved.body["limits"]["risk"].clone();
    let mut bad_q = base2.clone();
    bad_q["copyMode"] = json!("quorum");
    bad_q["confirmations"] = json!(1);
    let bad_resp = s
        .post_json("/api/limits", &json!({"base": base2, "limits": bad_q}))
        .await?;
    assert_eq!(bad_resp.status, 409, "{}", bad_resp.body);

    let mut quorum = base2.clone();
    quorum["copyMode"] = json!("quorum");
    quorum["confirmations"] = json!(3);
    let q_resp = s
        .post_json("/api/limits", &json!({"base": base2, "limits": quorum}))
        .await?;
    assert_eq!(q_resp.status, 200, "{}", q_resp.body);
    assert_eq!(q_resp.body["limits"]["copy_mode"], json!("quorum"));
    assert_eq!(q_resp.body["limits"]["confirmations"], json!(3));

    // 4. Save full extended WalletRule via /api/wallet-rule (verifies raised body limit & serialization).
    let w0 = s.get("/api/watch", Some(TOKEN)).await?.body;
    let rev0 = decided_on(&w0);
    let full_rule = json!({
        "ratio": "0.08",
        "maxOrder": "15",
        "maxMarket": "25",
        "chase": "0.015",
        "maxPrice": "0.82",
        "dailyLoss": "40",
        "lossStreak": 2,
        "cooldownMins": 45,
        "followSell": false,
        "allowReversal": false
    });
    let wr_ok = s
        .post_json(
            "/api/wallet-rule",
            &json!({"wallet": wa, "rule": full_rule, "revision": rev0}),
        )
        .await?;
    assert_eq!(wr_ok.status, 200, "{}", wr_ok.body);
    let acc_a = wr_ok.body["accounts"]
        .as_array()
        .unwrap()
        .iter()
        .find(|x| x["address"] == wa)
        .expect("wallet A row");
    assert_eq!(acc_a["effective_rule"]["ratio"], json!("0.08"));
    assert_eq!(acc_a["effective_rule"]["follow_sell"], json!(false));
    assert_eq!(acc_a["effective_rule"]["allow_reversal"], json!(false));
    assert!(
        acc_a["rule_text"]
            .as_str()
            .is_some_and(|t| t.contains("关闭跟卖") && t.contains("禁止反手"))
    );

    // Reject simultaneous fixed + ratio on one wallet.
    let rev1 = decided_on(&wr_ok.body);
    let bad_wr = s
        .post_json(
            "/api/wallet-rule",
            &json!({"wallet": wa, "rule": {"fixed": "10", "ratio": "0.1"}, "revision": rev1}),
        )
        .await?;
    assert_eq!(bad_wr.status, 409, "{}", bad_wr.body);

    // 5. Opposite-direction independent positions surface `hedges` in /api/overview & /api/positions.
    db::write(&mut c, |tx| {
        let mut pf = Portfolio::load(tx, &cfg, now())?;
        pf.positions.insert(
            format!("5499999#{wa}"),
            crate::orders::Position {
                leader: wa.clone(),
                dir: crate::protocol::Direction::U,
                qty: "80".parse()?,
                basis: "48".parse()?,
                spent: "48".parse()?,
                opens: 1,
                adds: 0,
                last_buy_ms: 0,
                buy_order_hashes: Vec::new(),
                sold: false,
                seq: 1,
                leg_cost: "48".parse()?,
                leg_proceeds: crate::units::ZERO,
                buy_fee_shares: crate::units::ZERO,
                rebate_shares: crate::units::ZERO,
                buy_proof_height: 0,
                rebate_checked_height: 0,
                pre_buy_shares: crate::units::ZERO,
            },
        );
        pf.positions.insert(
            format!("5499999#{wb}"),
            crate::orders::Position {
                leader: wb.clone(),
                dir: crate::protocol::Direction::D,
                qty: "80".parse()?,
                basis: "36".parse()?,
                spent: "36".parse()?,
                opens: 1,
                adds: 0,
                last_buy_ms: 0,
                buy_order_hashes: Vec::new(),
                sold: false,
                seq: 2,
                leg_cost: "36".parse()?,
                leg_proceeds: crate::units::ZERO,
                buy_fee_shares: crate::units::ZERO,
                rebate_shares: crate::units::ZERO,
                buy_proof_height: 0,
                rebate_checked_height: 0,
                pre_buy_shares: crate::units::ZERO,
            },
        );
        pf.save(tx)?;
        Ok(())
    })?;
    let ov = s.get("/api/overview", Some(TOKEN)).await?.body;
    assert_eq!(ov["portfolio"]["open"], json!(2));
    assert_eq!(ov["portfolio"]["open_markets"], json!(1));
    assert_eq!(ov["hedges"][0]["market"], json!("5499999"));
    assert_eq!(ov["hedges"][0]["guaranteed_loss"], json!(true));
    assert_eq!(ov["hedges"][0]["if_up_wins"], json!("-4"));
    assert_eq!(ov["hedges"][0]["if_down_wins"], json!("-4"));

    let pos = s.get("/api/positions", Some(TOKEN)).await?.body;
    assert_eq!(pos["positions"].as_array().unwrap().len(), 2);
    assert_eq!(pos["positions"][0]["market"], json!("5499999"));
    assert_eq!(pos["hedges"][0]["total_cost"], json!("84"));
    Ok(())
}

#[tokio::test]
async fn limits_endpoint_accepts_full_payload_over_1kb_and_detects_confirmation_weakening()
-> Result<()> {
    let s = Console::start(false).await?;
    let cfg = Config::load("config.json")?;
    let mut c = db::open(&s.path)?;
    db::write(&mut c, |tx| {
        crate::risk::adopt(tx, &cfg, now())?;
        Ok(())
    })?;

    // First save a fully populated non-default Risk so subsequent edits carry all fields in BOTH `base` and `limits`.
    let base = s.get("/api/overview", Some(TOKEN)).await?.body["limits"]["risk"].clone();
    let mut populated = base.clone();
    populated["copyMode"] = json!("quorum");
    populated["confirmations"] = json!(3);
    populated["capital"] = json!("12345.123456789012345678");
    populated["fixed"] = json!("123.456789012345678901");
    populated["maxOrder"] = json!("234.567890123456789012");
    populated["maxMarket"] = json!("345.678901234567890123");
    populated["loss"] = json!("456.789012345678901234");
    populated["trigger"] = json!("567.890123456789012345");
    populated["windowMs"] = json!(15000);
    populated["maxPrice"] = json!("0.881234567890123456");
    populated["maxLossStreak"] = json!(5);
    populated["walletLossStreak"] = json!(3);
    populated["walletCooldownMins"] = json!(45);
    populated["maxBalancePct"] = json!("0.151234567890123456");
    populated["maxChasePct"] = json!("0.251234567890123456");
    populated["sizingMode"] = json!("target_shares");
    populated["dynamicShrink"] = json!(true);
    populated["minFillRatio"] = json!("0.921234567890123456");
    populated["limitWaitMs"] = json!(1500);
    let r1 = s
        .post_json("/api/limits", &json!({"base": base, "limits": populated}))
        .await?;
    assert_eq!(r1.status, 200, "{}", r1.body);

    // Second edit carries all 22 non-default fields in BOTH `base` and `limits`, exceeding 1024 bytes.
    let base2 = r1.body["limits"]["risk"].clone();
    let mut updated = base2.clone();
    updated["confirmations"] = json!(4);
    let payload = json!({"base": base2, "limits": updated});
    assert!(
        serde_json::to_string(&payload)?.len() > 1024,
        "test payload must exceed legacy 1024-byte limit (got {} bytes)",
        serde_json::to_string(&payload)?.len()
    );
    let resp = s.post_json("/api/limits", &payload).await?;
    assert_eq!(resp.status, 200, "{}", resp.body);
    assert_eq!(resp.body["limits"]["copy_mode"], json!("quorum"));
    assert_eq!(resp.body["limits"]["confirmations"], json!(4));

    // Verify Risk::raises_with & Risk::changes_with catch confirmation weakening cleanly.
    let mut cfg_two = cfg.clone();
    cfg_two.confirmations = 2;
    let r_old = crate::risk::Risk::of(&cfg_two);
    let mut r_new = r_old.clone();
    r_new.confirmations = Some(1);
    assert!(
        r_old.raises_with(&r_new, &cfg_two, false),
        "lowering confirmations from 2 to 1 must count as raising risk"
    );
    assert!(
        r_old
            .changes_with(&r_new, &cfg_two, false)
            .iter()
            .any(|line| line.contains("同场多钱包模式：") && line.contains("需 2 个钱包同向")),
        "changes_with must report confirmation diff"
    );
    Ok(())
}

#[tokio::test]
async fn web_api_roundtrips_addons_requote_shrink_40pct_and_missed_by_market() -> Result<()> {
    let s = Console::start(false).await?;
    let cfg = Config::load("config.json")?;
    let w = Watchlist::load("watchlist.json")?;
    let wa = w.accounts[0].address.clone();
    let mut c = db::open(&s.path)?;
    db::write(&mut c, |tx| {
        risk::adopt(tx, &cfg, now())?;
        follow::adopt(tx, &cfg, &w, &follow::configured(&cfg, &w, false), now())?;
        Ok(())
    })?;

    // 1. Save minFillRatio=0.35, maxAdds=2, requoteOnZeroFill=true (preview notes missing limitWaitMs).
    let base = s.get("/api/overview", Some(TOKEN)).await?.body["limits"]["risk"].clone();
    let mut next = base.clone();
    next["dynamicShrink"] = json!(true);
    next["minFillRatio"] = json!("0.35");
    next["maxAdds"] = json!(2);
    next["requoteOnZeroFill"] = json!(true);
    let chk = s
        .post_json(
            "/api/limits",
            &json!({"base": base, "limits": next, "check": true}),
        )
        .await?;
    assert_eq!(chk.status, 200, "{}", chk.body);
    assert!(
        chk.body["notes"].to_string().contains("限价回落短等"),
        "expected limit_wait_ms reminder note: {}",
        chk.body
    );

    next["limitWaitMs"] = json!(400);
    let saved = s
        .post_json("/api/limits", &json!({"base": base, "limits": next}))
        .await?;
    assert_eq!(saved.status, 200, "{}", saved.body);
    assert_eq!(saved.body["limits"]["min_fill_ratio"], json!("0.35"));
    assert_eq!(saved.body["limits"]["max_adds"], json!(2));
    assert_eq!(saved.body["limits"]["requote_on_zero_fill"], json!(true));

    // Reject maxAdds > 10 with HTTP 409.
    let base2 = saved.body["limits"]["risk"].clone();
    let mut bad_adds = base2.clone();
    bad_adds["maxAdds"] = json!(11);
    let r_bad = s
        .post_json("/api/limits", &json!({"base": base2, "limits": bad_adds}))
        .await?;
    assert_eq!(r_bad.status, 409, "{}", r_bad.body);

    // 2. Per-wallet `maxAdds` round-trips via /api/wallet-rule.
    let w0 = s.get("/api/watch", Some(TOKEN)).await?.body;
    let rev = decided_on(&w0);
    let wr = s
        .post_json(
            "/api/wallet-rule",
            &json!({"wallet": wa, "rule": {"maxAdds": 1}, "revision": rev}),
        )
        .await?;
    assert_eq!(wr.status, 200, "{}", wr.body);
    let acc_a = wr.body["accounts"]
        .as_array()
        .unwrap()
        .iter()
        .find(|x| x["address"] == wa)
        .expect("wallet A row");
    assert_eq!(acc_a["effective_rule"]["max_adds"], json!(1));
    assert!(
        acc_a["rule_text"]
            .as_str()
            .is_some_and(|t| t.contains("最多同向加仓 1 次")),
        "{}",
        acc_a["rule_text"]
    );

    // 3. `/api/decisions` returns linked intent status & terminal reason, and `/api/review` returns `missed_by_market`.
    let t = now();
    let hash = crate::protocol::keccak("web-exp-1");
    let intent = crate::orders::Intent {
        id: "cluster:5365692:1".into(),
        hash: hash.clone(),
        market: "5365692".into(),
        source: "sig:web:1".into(),
        leader: wa.clone(),
        dir: crate::protocol::Direction::U,
        side: crate::protocol::Side::Buy,
        seq: 1,
        target_qty: "1000".parse()?,
        requested: "50".parse()?,
        limit: "0.53".parse()?,
        vwap: "0.52".parse()?,
        slippage: "0".into(),
        expected: crate::orders::Quote::default(),
        status: crate::orders::Status::Cancelled,
        filled: crate::orders::Receipt::default(),
        shares: None,
        fee_in_cash: false,
        fee_hold: crate::units::ZERO,
        sizing: None,
        target_cash: Some("520".parse()?),
        shrunk: false,
        waited_ms: None,
        pre_buy_shares: crate::units::ZERO,
        is_add: false,
        requote_attempt: 0,
        part_by_design: false,
        written_off: None,
        terminal_reason: Some("EXPIRED".into()),
        submit_book: Some(crate::orders::SubmitBook {
            best_price: "0.52".parse()?,
            worst_price: "0.53".parse()?,
            limit: "0.53".parse()?,
            depth_cash: "80".parse()?,
            depth_qty: "153.84".parse()?,
            book_age_ms: 12,
        }),
        exec_timing: Some(crate::orders::ExecTiming {
            reserved_ms: Some(t - 1800),
            submit_ms: Some(38),
            venue_terminal_ms: Some(190),
            confirm_ms: Some(3600),
            ..Default::default()
        }),
        source_order_hash: None,
        raw_venue_status: Some("EXPIRED".into()),
        error_code: None,
        error_message: None,
        cancel_source: Some("EXCHANGE".into()),
        same_order_partial: false,
        net_desired_qty: None,
        net_planned_delta: None,
        net_catchup_shares: crate::units::ZERO,
        net_catchup_lots: Vec::new(),
        chase_refs: Vec::new(),
        ioc: false,
        net_clears_small_accum: false,
        global_ratio: None,
        wallet_ratio: None,
        effective_ratio: None,
        ratio_source: None,
        risk_version_used: 0,
        net_target_before: None,
        net_target_after: None,
        net_our_before: None,
        net_limit_reason: None,
        net_round_id: None,
        signal_time_ms: 0,
        signal: None,
    };
    db::write(&mut c, |tx| {
        tx.execute(
            "INSERT INTO intents VALUES(?,?,?,?,?,?)",
            rusqlite::params![
                intent.id,
                intent.hash,
                intent.market,
                "CANCELLED",
                intent.source,
                serde_json::to_string(&intent)?
            ],
        )?;
        tx.execute(
            "INSERT INTO decisions VALUES('sig:web:1','5365692',?,'BUY','U',?,?,?,0,'BUY',90,38000,3600000,?)",
            rusqlite::params![wa, t - 2000, t - 1900, t - 1800, hash],
        )?;
        Ok(())
    })?;

    let decs = s.get("/api/decisions", Some(TOKEN)).await?.body;
    let d0 = &decs.as_array().unwrap()[0];
    assert_eq!(d0["intent_status"], json!("CANCELLED"));
    assert_eq!(d0["terminal_reason"], json!("EXPIRED"));
    assert!(
        d0["terminal_reason_cn"]
            .as_str()
            .is_some_and(|s| s.contains("EXPIRED")),
        "{d0}"
    );
    assert_eq!(d0["exec_timing"]["submit_ms"], json!(38));

    let rev_view = s.get("/api/review", Some(TOKEN)).await?.body;
    let by_m = rev_view["missed_by_market"].as_array().unwrap();
    assert_eq!(by_m.len(), 1, "{by_m:?}");
    assert_eq!(by_m[0]["market"], json!("5365692"));
    assert_eq!(by_m[0]["order_unfilled"], json!(1));

    // Both tables say why an order has no result, and only for one that has none.
    let mut open = intent.clone();
    open.status = crate::orders::Status::Unknown;
    open.terminal_reason = None;
    db::put(
        &c,
        &crate::orders::unsettled_key(&hash),
        &"交易所显示还在挂单",
    )?;
    for (i, status, why) in [
        (&intent, "CANCELLED", None),
        (&open, "UNKNOWN", Some("交易所显示还在挂单")),
    ] {
        c.execute(
            "UPDATE intents SET status=?,data=? WHERE hash=?",
            rusqlite::params![status, serde_json::to_string(i)?, hash],
        )?;
        let table = s.get("/api/decisions", Some(TOKEN)).await?.body;
        assert_eq!(table[0]["unsettled"].as_str(), why, "{table}");
        let table = s.get("/api/positions", Some(TOKEN)).await?.body;
        assert_eq!(table["orders"][0]["unsettled"].as_str(), why, "{table}");
    }
    Ok(())
}

#[tokio::test]
async fn master_web_api_exposes_capital_locks_db_health_diags_and_new_risk_guardrails() -> Result<()>
{
    let s = Console::start(false).await?;
    let cfg = Config::load("config.json")?;
    let w = Watchlist::load("watchlist.json")?;
    let wa = w.accounts[0].address.clone();
    let t = now();
    let mut c = db::open(&s.path)?;
    db::write(&mut c, |tx| {
        risk::adopt(tx, &cfg, t)?;
        db::put(
            tx,
            "last_prune",
            &json!({"time_ms": t - 60_000, "books": 12, "market_frames": 3, "raw_noise": 1}),
        )?;
        db::put(
            tx,
            "market_meta:5399001",
            &json!({"id": "5399001", "start": t - 30_000, "end": t + 270_000}),
        )?;
        db::lock(tx, "5399001", "当前场次测试冻结")?;
        db::put(
            tx,
            "diag:sig:web:diag1",
            &crate::engine::DecisionDiag {
                cause_code: "PRICE_PRECISION_BOUNDARY".into(),
                cause_cn: "价格精度边界".into(),
                precision_boundary_hit: true,
                raw_vwap: Some("0.519999999999999999".parse()?),
                recovered_vwap: Some("0.52".parse()?),
                recorded_ms: t,
                ..Default::default()
            },
        )?;
        tx.execute(
            "INSERT INTO decisions VALUES('sig:web:diag1','5399001',?,'BUY','U',?,?,?,0,'深度、限价或起订量',180,NULL,NULL,NULL)",
            rusqlite::params![wa, t - 2_000, t - 1_900, t - 1_800],
        )?;
        Ok(())
    })?;

    // 1. Overview exposes capital_breakdown, 4-bucket locked_markets, db_health, shadow_requotes, and default-OFF flags.
    let ov = s.get("/api/overview", Some(TOKEN)).await?.body;
    assert!(
        ov["capital_breakdown"]["available_cash"].is_string(),
        "{ov}"
    );
    assert_eq!(ov["locked_markets"]["counts"]["active_blocking"], json!(1));
    assert_eq!(ov["db_health"]["tables"]["diag_kv"], json!(1));
    assert!(ov["shadow_requotes"].is_array());
    assert_eq!(ov["limits"]["exact_tick_recovery"], json!(false));
    assert_eq!(ov["limits"]["add_min_interval_ms"], json!(0));
    assert_eq!(ov["limits"]["add_no_raise_avg_cost"], json!(false));

    // 2. Round-trip all 5 new risk guardrails through /api/limits.
    let base = ov["limits"]["risk"].clone();
    let mut next = base.clone();
    next["exactTickRecovery"] = json!(true);
    next["maxAdds"] = json!(2);
    next["addMinIntervalMs"] = json!(3000);
    next["addMaxOrder"] = json!("20");
    next["addNoRaiseAvgCost"] = json!(true);
    next["addCutoffMs"] = json!(45000);
    let chk = s
        .post_json(
            "/api/limits",
            &json!({"base": base, "limits": next, "check": true}),
        )
        .await?;
    assert_eq!(chk.status, 200, "{}", chk.body);
    let saved = s
        .post_json("/api/limits", &json!({"base": base, "limits": next}))
        .await?;
    assert_eq!(saved.status, 200, "{}", saved.body);
    assert_eq!(saved.body["limits"]["exact_tick_recovery"], json!(true));
    assert_eq!(saved.body["limits"]["add_min_interval_ms"], json!(3000));
    assert_eq!(saved.body["limits"]["add_max_order"], json!("20"));
    assert_eq!(saved.body["limits"]["add_no_raise_avg_cost"], json!(true));
    assert_eq!(saved.body["limits"]["add_cutoff_ms"], json!(45000));

    // 3. Decisions & Review expose granular cause_code, diag, missed_summary_buckets, granular_reasons.
    let decs = s.get("/api/decisions", Some(TOKEN)).await?.body;
    let d0 = &decs.as_array().unwrap()[0];
    assert_eq!(d0["cause_code"], json!("PRICE_PRECISION_BOUNDARY"));
    assert_eq!(d0["diag"]["precision_boundary_hit"], json!(true));
    assert_eq!(d0["diag"]["recovered_vwap"], json!("0.52"));

    let rev = s.get("/api/review", Some(TOKEN)).await?.body;
    assert_eq!(
        rev["missed_summary_buckets"]["precision_boundary_hits"],
        json!(1)
    );
    assert!(rev["granular_reasons"].is_array());
    Ok(())
}

#[tokio::test]
async fn audit_3f672a9_web_api_wallet_impacts_preround_and_submitted_flag() -> Result<()> {
    let s = Console::start(false).await?;
    let cfg = Config::load("config.json")?;
    let w = Watchlist::load("watchlist.json")?;
    let wa = w.accounts[0].address.clone();
    let t = now();
    let mut c = db::open(&s.path)?;
    db::write(&mut c, |tx| {
        risk::adopt(tx, &cfg, t)?;
        // Set a per-wallet rule inheriting global sizingMode (`ratio = 10%`, `sizing_mode = None`).
        let mut rules = std::collections::BTreeMap::new();
        rules.insert(
            wa.clone(),
            risk::WalletRule {
                ratio: Some("0.1".parse()?),
                ..Default::default()
            },
        );
        db::put(tx, "wallet_rules", &rules)?;
        Ok(())
    })?;

    // 1. BUG 02: Global sizingMode switch + pre-round fields check warns about wallet-rule impact
    //    and flags `raises = true`, then round-trips cleanly.
    let ov = s.get("/api/overview", Some(TOKEN)).await?.body;
    let base = ov["limits"]["risk"].clone();
    let mut next = base.clone();
    next["ratio"] = json!("0.1");
    next["sizingMode"] = json!("target_shares");
    next["allowPreRound"] = json!(false);
    next["preRoundSecs"] = json!(30);
    next["preRoundMaxOrder"] = json!("4");
    next["preRoundAllowAdd"] = json!(false);
    let chk = s
        .post_json(
            "/api/limits",
            &json!({"base": base, "limits": next, "check": true}),
        )
        .await?;
    assert_eq!(chk.status, 200, "{}", chk.body);
    assert_eq!(chk.body["raises"], json!(true), "{}", chk.body);
    assert!(
        chk.body["notes"]
            .as_array()
            .unwrap()
            .iter()
            .any(|v| v.as_str().unwrap_or("").contains("影响单钱包规则")),
        "BUG 02: /api/limits check must list impacted per-wallet rules: {}",
        chk.body
    );
    let saved = s
        .post_json("/api/limits", &json!({"base": base, "limits": next}))
        .await?;
    assert_eq!(saved.status, 200, "{}", saved.body);
    assert_eq!(saved.body["limits"]["allow_pre_round"], json!(false));
    assert_eq!(saved.body["limits"]["pre_round_secs"], json!(30));
    assert_eq!(saved.body["limits"]["pre_round_max_order"], json!("4"));
    assert_eq!(saved.body["limits"]["pre_round_allow_add"], json!(false));

    // 2. BUG 02: Per-wallet `sizingMode` saves cleanly through `/api/wallet_rule`.
    let watch = s.get("/api/watch", Some(TOKEN)).await?.body;
    let rev = decided_on(&watch);
    let wr_res = s
        .post_json(
            "/api/wallet-rule",
            &json!({
                "wallet": wa,
                "revision": rev,
                "rule": { "ratio": "0.1", "sizingMode": "target_shares" }
            }),
        )
        .await?;
    assert_eq!(wr_res.status, 200, "{}", wr_res.body);
    let rules_after = risk::wallet_rules(&db::open(&s.path)?)?;
    assert_eq!(
        rules_after.get(&wa).and_then(|r| r.sizing_mode),
        Some(risk::SizingMode::TargetShares)
    );
    Ok(())
}

#[tokio::test]
async fn delete_and_restore_accounts_with_position_guards_and_reimport() -> Result<()> {
    let s = Console::start(false).await?;
    let cfg = Config::load("config.json")?;
    let w = Watchlist::load("watchlist.json")?;
    let wa = w.accounts[0].address.clone();
    let wa_name = w.accounts[0].name.clone();
    let wb = w.accounts[1].address.clone();
    let manual_addr = "0x1111111111111111111111111111111111119999".to_owned();
    let t = now();
    let mut c = db::open(&s.path)?;
    db::write(&mut c, |tx| {
        let configured = follow::configured(&cfg, &w, false);
        follow::adopt(tx, &cfg, &w, &configured, t)?;
        risk::adopt(tx, &cfg, t)?;
        Ok(())
    })?;

    // 1. Add a manual account (`网页添加`) via /api/follow so we test deleting BOTH manual and watchlist accounts.
    let w0 = s.get("/api/watch", Some(TOKEN)).await?.body;
    let rev0 = w0["follow_revision"].as_str().unwrap().to_owned();
    let add_res = s
        .post_json(
            "/api/follow",
            &json!({
                "items": [{"address": manual_addr, "follow": false, "name": "TempTrader99"}],
                "revision": rev0
            }),
        )
        .await?;
    assert_eq!(add_res.status, 200, "{}", add_res.body);
    let rev1 = add_res.body["follow_revision"].as_str().unwrap().to_owned();

    // 2. Give `wb` an open strategy position -> `/api/watch` must report `can_delete = false`
    //    and `/api/delete-accounts` must refuse with 409 Conflict!
    db::write(&mut c, |tx| {
        let mut pf = Portfolio::load(tx, &cfg, t)?;
        pf.positions.insert(
            format!("5500101#{wb}"),
            crate::orders::Position {
                leader: wb.clone(),
                dir: crate::protocol::Direction::U,
                qty: "25".parse()?,
                basis: "10".parse()?,
                spent: "10".parse()?,
                opens: 1,
                adds: 0,
                last_buy_ms: t,
                buy_order_hashes: Vec::new(),
                sold: false,
                seq: 1,
                leg_cost: "10".parse()?,
                leg_proceeds: crate::units::ZERO,
                buy_fee_shares: crate::units::ZERO,
                rebate_shares: crate::units::ZERO,
                buy_proof_height: 0,
                rebate_checked_height: 0,
                pre_buy_shares: crate::units::ZERO,
            },
        );
        pf.save(tx)?;
        Ok(())
    })?;
    let w_pos = s.get("/api/watch", Some(TOKEN)).await?.body;
    let wb_row = w_pos["accounts"]
        .as_array()
        .unwrap()
        .iter()
        .find(|x| x["address"] == wb)
        .expect("wb row");
    assert_eq!(wb_row["can_delete"], json!(false));
    assert!(wb_row["delete_block_reason"].as_str().is_some());

    let refuse_pos = s
        .post_json(
            "/api/delete-accounts",
            &json!({"addresses": [wb], "revision": rev1}),
        )
        .await?;
    assert_eq!(refuse_pos.status, 409, "{}", refuse_pos.body);
    assert!(
        refuse_pos.body["error"]
            .as_str()
            .unwrap_or("")
            .contains("未平仓"),
        "{}",
        refuse_pos.body
    );

    // 3. Stale/missing revision must be refused with 409 Conflict.
    let refuse_rev = s
        .post_json(
            "/api/delete-accounts",
            &json!({"addresses": [manual_addr], "revision": "stale"}),
        )
        .await?;
    assert_eq!(refuse_rev.status, 409, "{}", refuse_rev.body);

    // 4. Delete BOTH the manual account AND a watchlist account (`wa`) in one batch!
    let del_res = s
        .post_json(
            "/api/delete-accounts",
            &json!({"addresses": [manual_addr, wa], "revision": rev1}),
        )
        .await?;
    assert_eq!(del_res.status, 200, "{}", del_res.body);
    assert_eq!(del_res.body["deleted_count"], json!(2));
    let accs = del_res.body["accounts"].as_array().unwrap();
    assert!(!accs.iter().any(|x| x["address"] == manual_addr));
    assert!(!accs.iter().any(|x| x["address"] == wa));

    // Verify Graph::load stays deleted, next_start_detail does NOT resurrect `wa`, and historical
    // Names::new still resolves both archived usernames!
    let c_read = db::open(&s.path)?;
    let g_after = crate::monitor::Graph::load(&c_read, &w)?;
    assert!(!g_after.accounts.contains_key(&manual_addr));
    assert!(!g_after.accounts.contains_key(&wa));
    assert!(!g_after.addresses(&w).contains(&wa));
    assert_eq!(
        g_after.deleted_names.get(&manual_addr).map(String::as_str),
        Some("TempTrader99")
    );
    let names = crate::check::Names::new(&g_after);
    assert_eq!(names.of(&manual_addr), "TempTrader99");
    if !wa_name.is_empty() {
        assert_eq!(names.of(&wa), crate::units::clip(&wa_name, 20));
    }
    let configured = follow::configured(&cfg, &w, false);
    let merge = follow::next_start_detail(&c_read, &cfg, &configured)?;
    assert!(
        !merge.list.contains(&wa),
        "deleted configured account must not be resurrected into follow list on restart"
    );

    // 5. Restore `wa` via /api/restore-accounts -> returns as watch-only (follow == false).
    let rev2 = del_res.body["follow_revision"].as_str().unwrap().to_owned();
    let rest_res = s
        .post_json(
            "/api/restore-accounts",
            &json!({"addresses": [wa], "revision": rev2}),
        )
        .await?;
    assert_eq!(rest_res.status, 200, "{}", rest_res.body);
    assert_eq!(rest_res.body["deleted_count"], json!(1));
    let wa_restored = rest_res.body["accounts"]
        .as_array()
        .unwrap()
        .iter()
        .find(|x| x["address"] == wa)
        .expect("wa restored");
    assert_eq!(wa_restored["follow"], json!(false));

    // 6. Re-import `manual_addr` with empty name via /api/follow -> clears tombstone and preserves archived name!
    let rev3 = rest_res.body["follow_revision"]
        .as_str()
        .unwrap()
        .to_owned();
    let reimp = s
        .post_json(
            "/api/follow",
            &json!({
                "items": [{"address": manual_addr, "follow": false, "name": ""}],
                "revision": rev3
            }),
        )
        .await?;
    assert_eq!(reimp.status, 200, "{}", reimp.body);
    assert_eq!(reimp.body["deleted_count"], json!(0));
    let m_row = reimp.body["accounts"]
        .as_array()
        .unwrap()
        .iter()
        .find(|x| x["address"] == manual_addr)
        .expect("manual_addr re-imported");
    assert_eq!(m_row["name"], json!("TempTrader99"));
    Ok(())
}

/// E84–E89: `X-Console-Version` header & 409 mismatch guard, `TargetNetPosition` limits roundtrip
/// + pre-existing target seeding, `POST /api/takeover` preview/refusal/confirm, `GET /api/positions`
/// `net_tracking`, and `GET /api/decisions?before=<rowid>&limit=...` pagination >200 rows.
#[tokio::test]
async fn net_position_web_api_version_guard_takeover_and_decisions_pagination() -> Result<()> {
    let s = Console::start(false).await?;
    let cfg = Config::load("config.json")?;
    let w = Watchlist::load("watchlist.json")?;
    let wa = w.accounts[0].address.clone();
    let t = now();

    let hdr = |a: &Answer, k: &str| -> Option<String> {
        a.headers
            .iter()
            .find(|(hk, _)| hk.eq_ignore_ascii_case(k))
            .map(|(_, v)| v.clone())
    };

    // E84: `GET /` injects `<meta name="console-version">` and carries `X-Console-Version` header.
    let home = s.get("/", None).await?;
    assert_eq!(home.status, 200);
    let ver = console_version();
    assert_eq!(hdr(&home, "x-console-version").as_deref(), Some(ver));
    let html = home.body.as_str().unwrap_or("");
    assert!(
        html.contains(&format!("name=\"console-version\" content=\"{ver}\"")),
        "missing injected console-version meta tag"
    );

    // E85: POST with mismatched `X-Console-Version` is rejected with 409 Conflict;
    // POST with matching `X-Console-Version` succeeds. Pause and emergency stop are the
    // exception, covered by `a_page_from_before_an_update_can_still_pause_and_stop`.
    let stale_post = s
        .post("/api/control/resume", "X-Console-Version: deadbeef0000\r\n")
        .await?;
    assert_eq!(stale_post.status, 409, "{}", stale_post.body);
    assert!(
        stale_post.body["error"]
            .as_str()
            .unwrap_or("")
            .contains("刷新页面"),
        "{}",
        stale_post.body
    );
    // P2-1: Duplicate X-Console-Version header on POST is rejected with 400 Bad Request.
    let dup_ver = s
        .post(
            "/api/control/pause",
            &format!("X-Console-Version: {ver}\r\nX-Console-Version: {ver}\r\n"),
        )
        .await?;
    assert_eq!(dup_ver.status, 400, "{}", dup_ver.body);

    let ok_post = s
        .post(
            "/api/control/pause",
            &format!("X-Console-Version: {ver}\r\n"),
        )
        .await?;
    assert_eq!(ok_post.status, 200, "{}", ok_post.body);
    let _ = s.post("/api/control/resume", "").await?;

    // Seed pre-existing target balance + >220 decision rows + reconcile_only & exec_lease.
    let mut c = db::open(&s.path)?;
    db::write(&mut c, |tx| {
        risk::adopt(tx, &cfg, t)?;
        db::put(
            tx,
            &format!("target:5399100:{wa}"),
            &json!({"up": "1000", "down": "0"}),
        )?;
        db::put(tx, "reconcile_only", &true)?;
        let _ = db::acquire_exec_lease(tx, "web-test-lease", "paper", true, t)?;
        for i in 0..225i64 {
            let ts = t - (225 - i) * 100;
            tx.execute(
                "INSERT INTO decisions(id,market,wallet,side,outcome,source_ms,observed_ms,decided_ms,history,reason,decision_us,submit_us,fill_us,intent)
                 VALUES(?1,'5399100',?2,'BUY','U',?3,?3,?3,0,'未首次跨线',50,NULL,NULL,NULL)",
                rusqlite::params![format!("pg-dec-{i}"), wa, ts],
            )?;
        }
        Ok(())
    })?;

    // E86: `/api/limits` round-trips `target_net_position` + all 7 new fields and seeds `waiting_new_round`.
    let ov = s.get("/api/overview", Some(TOKEN)).await?.body;
    assert_eq!(ov["reconcile_only"], json!(true));
    assert_eq!(ov["exec_lease"]["instance_id"], json!("web-test-lease"));
    let base = ov["limits"]["risk"].clone();
    let mut next = base.clone();
    next["sizingMode"] = json!("target_net_position");
    next["ratio"] = json!("0.05");
    next["netContinuousAdd"] = json!(true);
    next["catchupEnabled"] = json!(true);
    next["catchupMaxAgeMs"] = json!(45000);
    next["catchupMaxOrder"] = json!("20");
    let bad_cu = s
        .post_json(
            "/api/limits",
            &json!({"check": true, "base": base, "limits": next}),
        )
        .await?;
    assert_eq!(
        bad_cu.status, 409,
        "catchupMaxOrder > maxOrder must be rejected"
    );
    next["catchupMaxOrder"] = json!("4");
    next["catchupUseCurrentLimit"] = json!(true);
    next["autoSyncInFlight"] = json!(false);
    next["followMakerBuys"] = json!(true);
    // The page has no field for these four and sends back what it was given.
    next["iocBuys"] = json!(true);
    next["finalSooner"] = json!(true);
    next["aheadWatch"] = json!(true);
    next["aheadBuys"] = json!(true);
    next["smallFillAccumulate"] = json!(true);
    next["allowManualTakeover"] = json!(false);
    next["netDeviationAlertBps"] = json!(500);
    let chk = s
        .post_json(
            "/api/limits",
            &json!({"check": true, "base": base, "limits": next}),
        )
        .await?;
    assert_eq!(chk.status, 200, "{}", chk.body);
    let saved = s
        .post_json(
            "/api/limits",
            &json!({"check": false, "base": base, "limits": next}),
        )
        .await?;
    assert_eq!(saved.status, 200, "{}", saved.body);
    assert_eq!(
        saved.body["limits"]["sizing_mode"],
        json!("target_net_position")
    );
    assert_eq!(saved.body["limits"]["catchup_enabled"], json!(true));
    assert_eq!(saved.body["limits"]["catchup_max_age_ms"], json!(45000));
    assert_eq!(
        saved.body["limits"]["catchup_use_current_limit"],
        json!(true)
    );
    assert_eq!(saved.body["limits"]["auto_sync_in_flight"], json!(false));
    assert_eq!(saved.body["limits"]["follow_maker_buys"], json!(true));
    assert_eq!(saved.body["limits"]["ioc_buys"], json!(true));
    assert_eq!(saved.body["limits"]["risk"]["iocBuys"], json!(true));
    assert_eq!(saved.body["limits"]["final_sooner"], json!(true));
    assert_eq!(saved.body["limits"]["risk"]["finalSooner"], json!(true));
    assert_eq!(saved.body["limits"]["ahead_watch"], json!(true));
    assert_eq!(saved.body["limits"]["risk"]["aheadWatch"], json!(true));
    assert_eq!(saved.body["limits"]["ahead_buys"], json!(true));
    assert_eq!(saved.body["limits"]["risk"]["aheadBuys"], json!(true));
    assert_eq!(saved.body["limits"]["small_fill_accumulate"], json!(true));
    assert_eq!(saved.body["limits"]["allow_manual_takeover"], json!(false));

    // E89: `/api/positions` exposes seeded `net_tracking` row in `WAITING_NEW_ROUND`.
    let pos = s.get("/api/positions", Some(TOKEN)).await?.body;
    let nt = pos["net_tracking"].as_array().unwrap();
    assert_eq!(nt.len(), 1, "{pos}");
    assert_eq!(nt[0]["market"], json!("5399100"));
    assert_eq!(nt[0]["status_tag"], json!("WAITING_NEW_ROUND"));
    assert_eq!(nt[0]["can_takeover"], json!(true));
    assert_eq!(nt[0]["allow_manual_takeover"], json!(false));

    // E87: `POST /api/takeover` preview succeeds, commit refuses while allow_manual_takeover=false,
    // then succeeds after enabling allow_manual_takeover!
    let prev = s
        .post_json(
            "/api/takeover",
            &json!({"market": "5399100", "wallet": wa, "dir": "U", "mode": "future_only", "check": true}),
        )
        .await?;
    assert_eq!(prev.status, 200, "{}", prev.body);
    assert_eq!(prev.body["allow_manual_takeover"], json!(false));
    assert_eq!(prev.body["desired_qty"], json!("0"));
    assert_eq!(prev.body["full_target_desired_qty"], json!("50"));
    let refused = s
        .post_json(
            "/api/takeover",
            &json!({"market": "5399100", "wallet": wa, "dir": "U", "mode": "future_only", "check": false}),
        )
        .await?;
    assert_eq!(refused.status, 409, "{}", refused.body);

    // Enable allowManualTakeover; stale pre-enable preview & missing snapshot token MUST be refused (A07),
    // then a fresh preview + snapshot-bound commit succeeds!
    let base2 = saved.body["limits"]["risk"].clone();
    let mut next2 = base2.clone();
    next2["allowManualTakeover"] = json!(true);
    let en = s
        .post_json(
            "/api/limits",
            &json!({"check": false, "base": base2, "limits": next2}),
        )
        .await?;
    assert_eq!(en.status, 200, "{}", en.body);
    let no_tok = s
        .post_json(
            "/api/takeover",
            &json!({"market": "5399100", "wallet": wa, "dir": "U", "mode": "future_only", "check": false}),
        )
        .await?;
    assert_eq!(no_tok.status, 409, "{}", no_tok.body);
    let stale_tok = s
        .post_json(
            "/api/takeover",
            &json!({
                "market": "5399100",
                "wallet": wa,
                "dir": "U",
                "mode": "future_only",
                "check": false,
                "snapshot_token": prev.body["snapshot_token"],
                "round_id": prev.body["round_id"],
                "preview_ms": prev.body["preview_ms"],
                "expires_ms": prev.body["expires_ms"],
                "target_qty": prev.body["target_qty"],
                "our_qty": prev.body["our_qty"],
                "ratio": prev.body["ratio"],
                "risk_version": prev.body["risk_version"],
            }),
        )
        .await?;
    assert_eq!(stale_tok.status, 409, "{}", stale_tok.body);
    let prev2 = s
        .post_json(
            "/api/takeover",
            &json!({"market": "5399100", "wallet": wa, "dir": "U", "mode": "future_only", "check": true}),
        )
        .await?;
    assert_eq!(prev2.status, 200, "{}", prev2.body);
    let taken = s
        .post_json(
            "/api/takeover",
            &json!({
                "market": "5399100",
                "wallet": wa,
                "dir": "U",
                "mode": "future_only",
                "check": false,
                "snapshot_token": prev2.body["snapshot_token"],
                "round_id": prev2.body["round_id"],
                "preview_ms": prev2.body["preview_ms"],
                "expires_ms": prev2.body["expires_ms"],
                "target_qty": prev2.body["target_qty"],
                "our_qty": prev2.body["our_qty"],
                "ratio": prev2.body["ratio"],
                "risk_version": prev2.body["risk_version"],
            }),
        )
        .await?;
    assert_eq!(taken.status, 200, "{}", taken.body);
    let pos2 = s.get("/api/positions", Some(TOKEN)).await?.body;
    assert_eq!(pos2["net_tracking"][0]["status_tag"], json!("TAKEN_OVER"));

    // P0-2: Rolling back from target_net_position to fixed sizing (ratio=0, sizingMode reset) succeeds cleanly.
    let base3 = en.body["limits"]["risk"].clone();
    let mut back_fixed = base3.clone();
    back_fixed["ratio"] = json!("0");
    back_fixed.as_object_mut().unwrap().remove("sizingMode");
    let rb = s
        .post_json(
            "/api/limits",
            &json!({"check": false, "base": base3, "limits": back_fixed}),
        )
        .await?;
    assert_eq!(rb.status, 200, "{}", rb.body);
    assert_eq!(rb.body["limits"]["sizing_mode"], json!("target_cash"));
    assert_eq!(rb.body["limits"]["risk"]["ratio"], json!("0"));

    // E88: `GET /api/decisions?before=<rowid>&limit=100` paginates >220 rows cleanly with headers.
    let p1 = s.get("/api/decisions?limit=100", Some(TOKEN)).await?;
    assert_eq!(p1.status, 200);
    assert_eq!(p1.body.as_array().unwrap().len(), 100);
    assert_eq!(hdr(&p1, "x-decisions-total").as_deref(), Some("225"));
    assert_eq!(hdr(&p1, "x-decisions-has-more").as_deref(), Some("true"));
    let next_before = hdr(&p1, "x-decisions-next-before").unwrap();
    let p2 = s
        .get(
            &format!("/api/decisions?before={next_before}&limit=100"),
            Some(TOKEN),
        )
        .await?;
    assert_eq!(p2.status, 200);
    assert_eq!(p2.body.as_array().unwrap().len(), 100);
    assert_eq!(hdr(&p2, "x-decisions-has-more").as_deref(), Some("true"));
    let next_before2 = hdr(&p2, "x-decisions-next-before").unwrap();
    let p3 = s
        .get(
            &format!("/api/decisions?before={next_before2}&limit=100"),
            Some(TOKEN),
        )
        .await?;
    assert_eq!(p3.status, 200);
    assert_eq!(p3.body.as_array().unwrap().len(), 25);
    assert_eq!(hdr(&p3, "x-decisions-has-more").as_deref(), Some("false"));

    Ok(())
}

/// Scenarios 101, 103, 104, 109, 111, 115, 119:
/// `POST /api/wallet-ratio` preview & commit, 5% -> 0.05 precision, preserving other rules on reset,
/// optimistic revision conflict (409), unresolved order warnings, zero auto-orders on ratio change,
/// enriched `/api/watch` fields, and `/api/decisions` historical ratio snapshot immutability.
#[tokio::test]
async fn wallet_ratio_api_and_concurrency_regression_scenarios_101_119() -> Result<()> {
    let s = Console::start(false).await?;
    let cfg = Config::load("config.json")?;
    let w = Watchlist::load("watchlist.json")?;
    let wa = w.accounts[0].address.clone();
    let wa_eip55 = crate::units::checksum_address(&wa)?;
    let t = now();
    let mut c = db::open(&s.path)?;
    let mut r = risk::Risk::of(&cfg);
    r.capital = "1000".parse()?;
    r.fixed = "50".parse()?;
    r.ratio = "0.05".parse()?;
    r.max_order = "100".parse()?;
    r.max_market = "200".parse()?;
    r.loss = "500".parse()?;
    r.sizing_mode = risk::SizingMode::TargetNetPosition;
    r.copy_mode = risk::CopyMode::Independent;
    db::put(&c, "risk_file", &risk::Risk::of(&cfg))?;
    db::put(&c, "risk", &r)?;
    db::put(&c, "capital", &"1000".parse::<crate::units::Amount>()?)?;
    // Seed an active target holding, an open strategy position, and a PENDING order for wa (Scenarios 103, 104, 115).
    db::put(
        &c,
        &format!("target:5399500:{wa}"),
        &json!({"up": "1000", "down": "0"}),
    )?;
    let mut pf = crate::orders::Portfolio::load(&c, &cfg, t)?;
    let pk = crate::orders::pos_key("5399500", &wa, true);
    pf.positions.insert(
        pk,
        crate::orders::Position {
            leader: wa.clone(),
            dir: crate::protocol::Direction::U,
            qty: "50".parse()?,
            basis: "25".parse()?,
            spent: "25".parse()?,
            leg_cost: "25".parse()?,
            leg_proceeds: crate::units::ZERO,
            opens: 1,
            adds: 0,
            seq: 1,
            sold: false,
            last_buy_ms: t - 5000,
            buy_order_hashes: vec![],
            buy_fee_shares: crate::units::ZERO,
            rebate_shares: crate::units::ZERO,
            buy_proof_height: 0,
            rebate_checked_height: 0,
            pre_buy_shares: crate::units::ZERO,
        },
    );
    pf.save(&c)?;
    // Seed a historical filled intent with immutable ratio snapshot + a PENDING order (Scenarios 115 & 119).
    let filled_hash = crate::protocol::keccak("hist-ratio-119");
    let mut hist_intent = crate::orders::Intent::plan(
        &crate::protocol::Fill {
            id: "sig:hist:1".into(),
            market: "5399500".into(),
            wallet: wa.clone(),
            side: crate::protocol::Side::Buy,
            dir: crate::protocol::Direction::U,
            qty: "1000".parse()?,
            cash: "500".parse()?,
            fee: crate::units::ZERO,
            fee_in_cash: false,
            taker: true,
            block: 100,
            time: t - 10_000,
            hash: crate::protocol::keccak("ord-hist-1"),
            tx: crate::protocol::keccak("tx-hist-1"),
            index: 0,
        },
        1,
        "25".parse()?,
        "0.51".parse()?,
        "0.5".parse()?,
        crate::orders::Quote::default(),
    );
    hist_intent.hash = filled_hash.clone();
    hist_intent.status = crate::orders::Status::Filled;
    hist_intent.filled = crate::orders::Receipt {
        cash: "25".parse()?,
        qty: "50".parse()?,
        fee_asset: "0.2".parse()?,
    };
    hist_intent.global_ratio = Some("0.05".parse()?);
    hist_intent.wallet_ratio = Some("0.1".parse()?);
    hist_intent.effective_ratio = Some("0.1".parse()?);
    hist_intent.ratio_source = Some("independent".into());
    hist_intent.risk_version_used = 7;
    hist_intent.net_target_before = Some(crate::units::ZERO);
    hist_intent.net_target_after = Some("1000".parse()?);
    hist_intent.net_our_before = Some(crate::units::ZERO);
    hist_intent.net_desired_qty = Some("100".parse()?);
    hist_intent.net_planned_delta = Some("100".parse()?);
    hist_intent.net_limit_reason = Some("受单笔金额上限 25 U 约束".into());
    let mut pend_intent = hist_intent.clone();
    pend_intent.id = "cluster:5399500:2".into();
    pend_intent.hash = crate::protocol::keccak("pend-order-115");
    pend_intent.source = "sig:pend:2".into();
    pend_intent.status = crate::orders::Status::Pending;
    pend_intent.filled = crate::orders::Receipt::default();
    db::write(&mut c, |tx| {
        tx.execute(
            "INSERT INTO intents VALUES(?,?,?,?,?,?)",
            rusqlite::params![
                hist_intent.id,
                hist_intent.hash,
                hist_intent.market,
                "FILLED",
                hist_intent.source,
                serde_json::to_string(&hist_intent)?
            ],
        )?;
        tx.execute(
            "INSERT INTO decisions VALUES(?,?,?,?,?,?,?,?,0,'BUY',80,1000,1500,?)",
            rusqlite::params![
                hist_intent.source,
                hist_intent.market,
                wa,
                "BUY",
                "U",
                t - 10_000,
                t - 9_900,
                t - 9_850,
                hist_intent.hash
            ],
        )?;
        tx.execute(
            "INSERT INTO intents VALUES(?,?,?,?,?,?)",
            rusqlite::params![
                pend_intent.id,
                pend_intent.hash,
                pend_intent.market,
                "PENDING",
                pend_intent.source,
                serde_json::to_string(&pend_intent)?
            ],
        )?;
        // Also seed an existing independent rule on wa (`max_price=0.80`, `max_open_cost=60`).
        risk::set_wallet_rule(
            tx,
            &wa,
            Some(risk::WalletRule {
                max_price: Some("0.8".parse()?),
                max_open_cost: Some("60".parse()?),
                ..Default::default()
            }),
            t - 20_000,
        )?;
        Ok(())
    })?;
    let db_path = s.path.clone();
    drop(c);

    // Scenario 109 + 104 + 115: Check `/api/wallet-ratio` with mixed-case EIP-55 address and ratio 0.1 (10%).
    let pv = s
        .post_json(
            "/api/wallet-ratio",
            &json!({
                "wallet": wa_eip55,
                "ratio": "0.1",
                "effective_mode": "next_trade",
                "check": true
            }),
        )
        .await?;
    assert_eq!(pv.status, 200, "{}", pv.body);
    assert_eq!(pv.body["wallet"], json!(wa));
    assert_eq!(pv.body["old_ratio_cn"], json!("5%（全局）"));
    assert_eq!(pv.body["new_ratio_cn"], json!("10%（独立）"));
    assert_eq!(pv.body["total_target_qty"], json!("1000"));
    assert_eq!(pv.body["total_our_qty"], json!("50"));
    assert_eq!(pv.body["total_old_desired_qty"], json!("50"));
    assert_eq!(pv.body["total_new_desired_qty"], json!("100"));
    assert_eq!(pv.body["pending_orders_count"], json!(1));
    assert_eq!(pv.body["has_unresolved_orders"], json!(true));
    let rev1 = pv.body["revision"].as_str().unwrap().to_owned();

    // Reject ratio = 0 (Scenario 99).
    let z = s
        .post_json(
            "/api/wallet-ratio",
            &json!({"wallet": wa, "ratio": "0", "check": true}),
        )
        .await?;
    assert_eq!(z.status, 409, "{}", z.body);

    // Commit ratio = 0.10 with `reevaluate_now` — Scenario 103: MUST NOT place any new order!
    let saved = s
        .post_json(
            "/api/wallet-ratio",
            &json!({
                "wallet": wa_eip55,
                "ratio": "0.1",
                "effective_mode": "reevaluate_now",
                "check": false,
                "revision": rev1
            }),
        )
        .await?;
    assert_eq!(saved.status, 200, "{}", saved.body);
    let rev2 = decided_on(&saved.body);
    assert_ne!(rev1, rev2);

    // Verify watch payload exposes ratio_info, open_cost, global_risk, and preserved max_price & max_open_cost!
    let wa_row = saved.body["accounts"]
        .as_array()
        .unwrap()
        .iter()
        .find(|a| a["address"] == json!(wa))
        .unwrap();
    assert_eq!(wa_row["ratio_info"]["effective_ratio"], json!("0.1"));
    assert_eq!(wa_row["ratio_info"]["ratio_source"], json!("independent"));
    assert_eq!(wa_row["open_cost"], json!("25"));
    assert_eq!(wa_row["rule"]["maxPrice"], json!("0.8"));
    assert_eq!(wa_row["rule"]["maxOpenCost"], json!("60"));
    assert_eq!(saved.body["global_risk"]["ratio"], json!("0.05"));

    // Scenario 111: Stale revision `rev1` MUST be rejected with 409 CONFLICT!
    let stale = s
        .post_json(
            "/api/wallet-ratio",
            &json!({
                "wallet": wa,
                "ratio": "0.03",
                "check": false,
                "revision": rev1
            }),
        )
        .await?;
    assert_eq!(stale.status, 409, "{}", stale.body);

    // Scenario 101: One-click restore global ratio (`clear_ratio: true`) clears ONLY `ratio`,
    // preserving `maxPrice=0.8` and `maxOpenCost=60`!
    let reset = s
        .post_json(
            "/api/wallet-ratio",
            &json!({
                "wallet": wa,
                "clear_ratio": true,
                "check": false,
                "revision": rev2
            }),
        )
        .await?;
    assert_eq!(reset.status, 200, "{}", reset.body);
    let wa_after = reset.body["accounts"]
        .as_array()
        .unwrap()
        .iter()
        .find(|a| a["address"] == json!(wa))
        .unwrap();
    assert_eq!(wa_after["ratio_info"]["ratio_source"], json!("global"));
    assert_eq!(wa_after["ratio_info"]["effective_ratio"], json!("0.05"));
    assert!(wa_after["rule"]["ratio"].is_null());
    assert_eq!(wa_after["rule"]["maxPrice"], json!("0.8"));
    assert_eq!(wa_after["rule"]["maxOpenCost"], json!("60"));

    // Scenario 103 check: STILL exactly 2 intents in DB (zero automatic orders placed!).
    let c2 = db::open(&db_path)?;
    let intent_cnt: i64 = c2.query_row("SELECT COUNT(*) FROM intents", [], |r| r.get(0))?;
    assert_eq!(intent_cnt, 2);

    // Scenario 119: Historical decision still reports immutable ratio=0.1 / independent / limit_reason even after reset!
    let decs = s.get("/api/decisions?limit=10", Some(TOKEN)).await?;
    assert_eq!(decs.status, 200);
    let d0 = &decs.body.as_array().unwrap()[0];
    assert_eq!(d0["effective_ratio"], json!("0.1"));
    assert_eq!(d0["ratio_source"], json!("independent"));
    assert_eq!(d0["risk_version_used"], json!(7));
    assert_eq!(d0["net_limit_reason"], json!("受单笔金额上限 25 U 约束"));
    assert_eq!(d0["filled_fee"], json!("0.2"));

    Ok(())
}

#[tokio::test]
async fn etag_returns_304_when_unchanged_and_200_on_new_decision() -> Result<()> {
    let s = Console::start(false).await?;
    let r1 = s.get("/api/decisions?limit=50", Some(TOKEN)).await?;
    assert_eq!(r1.status, 200);
    let etag1 = r1.header("etag").context("missing ETag")?.to_owned();
    assert!(etag1.starts_with('"') && etag1.ends_with('"'));
    assert_eq!(r1.header("x-decisions-total"), Some("0"));

    // Repeating with matching If-None-Match returns 304 with empty body + pagination + hardened headers.
    let r2 = s
        .send(
            &format!(
                "GET /api/decisions?limit=50 HTTP/1.1\r\nHost: {}\r\nAuthorization: Bearer {TOKEN}\r\nIf-None-Match: {etag1}\r\n",
                s.host()
            ),
            "",
        )
        .await?;
    assert_eq!(r2.status, 304);
    assert!(r2.hardened());
    assert!(r2.header("x-console-version").is_some());
    assert_eq!(r2.body, json!(""));
    assert_eq!(r2.header("etag"), Some(etag1.as_str()));
    assert_eq!(r2.header("x-decisions-total"), Some("0"));

    // After inserting a new decision, the same If-None-Match receives 200 + updated ETag.
    let c = db::open(&s.path)?;
    let t = now();
    c.execute(
        "INSERT INTO decisions(id,market,wallet,side,outcome,source_ms,observed_ms,decided_ms,history,reason,decision_us,submit_us,fill_us,intent) VALUES('d-etag','5440001','0x0000000000000000000000000000000000000001','BUY','U',?1,?1,?1,0,'BUY',100,NULL,NULL,NULL)",
        [t],
    )?;
    let r3 = s
        .send(
            &format!(
                "GET /api/decisions?limit=50 HTTP/1.1\r\nHost: {}\r\nAuthorization: Bearer {TOKEN}\r\nIf-None-Match: {etag1}\r\n",
                s.host()
            ),
            "",
        )
        .await?;
    assert_eq!(r3.status, 200);
    let etag3 = r3.header("etag").context("missing new ETag")?.to_owned();
    assert_ne!(etag3, etag1);
    assert_eq!(r3.body.as_array().map(Vec::len), Some(1));
    assert_eq!(r3.header("x-decisions-total"), Some("1"));
    Ok(())
}

/// A page left open across an update still sends the version it was loaded with. Saving
/// settings from it is refused, but the two actions that only stop trading must go through:
/// the owner who reaches for the emergency stop is not helped by "please reload first".
#[tokio::test]
async fn a_page_from_before_an_update_can_still_pause_and_stop() -> Result<()> {
    const STALE: &str = "X-Console-Version: deadbeef0000\r\n";
    for (path, flag) in [
        ("/api/control/pause", "pause"),
        ("/api/control/emergency", "emergency"),
    ] {
        let s = Console::start(true).await?;
        let a = s.post(path, STALE).await?;
        assert_eq!(a.status, 200, "{path}: {}", a.body);
        assert!(db::flag(&db::open(&s.path)?, flag)?, "{path}");
    }
    // Everything that can raise risk still needs the current page.
    let s = Console::start(false).await?;
    assert_eq!(s.post("/api/control/pause", "").await?.status, 200);
    let resume = s.post("/api/control/resume", STALE).await?;
    assert_eq!(resume.status, 409, "{}", resume.body);
    assert!(db::flag(&db::open(&s.path)?, "pause")?);
    let limits = s.post("/api/limits", STALE).await?;
    assert_eq!(limits.status, 409, "{}", limits.body);
    // A repeated header is a malformed request whatever it asks for.
    let twice = s
        .post("/api/control/emergency", &format!("{STALE}{STALE}"))
        .await?;
    assert_eq!(twice.status, 400, "{}", twice.body);
    assert!(!db::flag(&db::open(&s.path)?, "emergency")?);
    Ok(())
}

/// The stop is recorded even when the position summary for its alert cannot be read.
#[tokio::test]
async fn the_stop_does_not_depend_on_a_readable_portfolio() -> Result<()> {
    for (path, flag, kind) in [
        ("/api/control/pause", "pause", "暂停新开仓"),
        ("/api/control/emergency", "emergency", "紧急停止"),
    ] {
        let s = Console::start(true).await?;
        let c = db::open(&s.path)?;
        c.execute(
            "INSERT OR REPLACE INTO kv VALUES('portfolio','{\"cash\":true}')",
            [],
        )?;
        let a = s.post(path, "").await?;
        assert_eq!(a.status, 200, "{path}: {}", a.body);
        assert!(db::flag(&c, flag)?, "{path}");
        let body: String = c.query_row(
            "SELECT body FROM alerts WHERE kind=? ORDER BY rowid DESC LIMIT 1",
            [kind],
            |r| r.get(0),
        )?;
        assert!(body.contains("来自网页控制台"), "{body}");
        assert!(body.contains("持仓摘要"), "{body}");
    }
    Ok(())
}

/// What a page that shows `view` sends along with a change to one wallet's settings.
fn decided_on(view: &serde_json::Value) -> String {
    let part = |key: &str| view[key].as_str().expect("a revision").to_owned();
    format!(
        "{}:{}",
        part("wallet_rules_revision"),
        part("global_risk_revision")
    )
}

/// One page opens a wallet's rules to go back to the global 5 %. Meanwhile the global ratio is
/// set to 50 % on another page.
#[tokio::test]
async fn a_wallet_change_decided_on_other_global_limits_is_refused() -> Result<()> {
    let s = Console::start(false).await?;
    let mut c = db::open(&s.path)?;
    let cfg = Config::load("config.json")?;
    db::write(&mut c, |c| risk::adopt(c, &cfg, now()))?;
    let who = Watchlist::load("watchlist.json")?.accounts[0]
        .address
        .clone();
    let row = |view: &serde_json::Value| -> serde_json::Value {
        let all = view["accounts"].as_array().unwrap();
        all.iter().find(|a| a["address"] == json!(who)).unwrap()["effective_rule"].clone()
    };
    let set_global = async |ratio: &str| -> Result<()> {
        let shown = s.get("/api/overview", Some(TOKEN)).await?.body;
        let base = shown["limits"]["risk"].clone();
        let mut next = base.clone();
        next["ratio"] = json!(ratio);
        let a = s
            .post_json("/api/limits", &json!({"base": base, "limits": next}))
            .await?;
        assert_eq!(a.status, 200, "{}", a.body);
        Ok(())
    };
    let form = |rule: serde_json::Value, view: &serde_json::Value| {
        json!({
            "wallet": who, "rule": rule, "revision": view["wallet_rules_revision"],
            "global_risk_revision": view["global_risk_revision"],
        })
    };
    let quick = |view: &serde_json::Value| {
        json!({
            "wallet": who, "clear_ratio": true, "check": false,
            "revision": view["wallet_rules_revision"],
            "global_risk_revision": view["global_risk_revision"],
        })
    };
    set_global("0.05").await?;
    let first = s.get("/api/watch", Some(TOKEN)).await?.body;
    let own = json!({"ratio": "0.03", "maxPrice": "0.8"});
    let a = s.post_json("/api/wallet-rule", &form(own, &first)).await?;
    assert_eq!(a.status, 200, "{}", a.body);
    let opened = s.get("/api/watch", Some(TOKEN)).await?.body;
    assert_eq!(row(&opened)["effective_ratio"], json!("0.03"));
    set_global("0.5").await?;

    // The full form and the quick entry, and a page that does not say what it was decided on.
    for (path, body) in [
        ("/api/wallet-rule", form(json!(null), &opened)),
        ("/api/wallet-ratio", quick(&opened)),
    ] {
        let a = s.post_json(path, &body).await?;
        assert_eq!(a.status, 409, "{path}：{}", a.body);
        let why = a.body["error"].as_str().unwrap().to_owned();
        assert!(why.contains("全局风控"), "{path}：{why}");
        let mut old = body.clone();
        old.as_object_mut().unwrap().remove("global_risk_revision");
        let a = s.post_json(path, &old).await?;
        assert_eq!(a.status, 409, "{path}：{}", a.body);
        let why = a.body["error"].as_str().unwrap().to_owned();
        assert!(why.contains("刷新页面"), "{path}：{why}");
    }
    let now_ = s.get("/api/watch", Some(TOKEN)).await?.body;
    assert_eq!(row(&now_)["effective_ratio"], json!("0.03"));

    // With what is in force now it goes through, and only then does the 50 % apply.
    let a = s
        .post_json("/api/wallet-rule", &form(json!(null), &now_))
        .await?;
    assert_eq!(a.status, 200, "{}", a.body);
    assert_eq!(row(&a.body)["effective_ratio"], json!("0.5"));
    Ok(())
}

/// After an update the console can run a newer build than the bot that is still trading.
/// That bot may not be able to read a setting the console writes, or may ignore it, so
/// until both are the same build the console only stops trading.
#[tokio::test]
async fn a_console_of_another_build_than_the_bot_changes_no_settings() -> Result<()> {
    const WRITES: [&str; 14] = [
        "/api/limits",
        "/api/follow",
        "/api/follow-auto",
        "/api/funders",
        "/api/poly",
        "/api/wallet-rule",
        "/api/wallet-ratio",
        "/api/mute",
        "/api/delete-accounts",
        "/api/restore-accounts",
        "/api/wake",
        "/api/monitor-tier",
        "/api/takeover",
        "/api/control/resume",
    ];
    let s = Console::start_as(false, Some("c0ffee1")).await?;
    let c = db::open(&s.path)?;
    let refused = |a: &Answer| {
        a.status == 409
            && a.body["error"]
                .as_str()
                .is_some_and(|e| e.contains("版本") && e.contains("live.sh start"))
    };
    // No bot has started on this ledger, then one of an older build did.
    for older in [None, Some("0ldb0t1")] {
        if let Some(build) = older {
            db::put(&c, "resident_build", build)?;
        }
        for path in WRITES {
            let a = s.post(path, "").await?;
            assert!(refused(&a), "{older:?} {path}: {} {}", a.status, a.body);
        }
        assert_eq!(s.get("/api/overview", Some(TOKEN)).await?.status, 200);
    }
    assert_eq!(
        c.query_row("SELECT COUNT(*) FROM audit", [], |r| r.get::<_, i64>(0))?,
        0
    );
    // Stopping is understood by every build.
    assert_eq!(s.post("/api/control/pause", "").await?.status, 200);
    assert!(db::flag(&c, "pause")?);
    // The bot restarted on the console's build, or on one without a recorded commit,
    // which cannot be told apart.
    for same in ["c0ffee1", "未记录"] {
        db::put(&c, "resident_build", same)?;
        for path in WRITES {
            let a = s.post(path, "").await?;
            assert!(!refused(&a), "{same} {path}: {} {}", a.status, a.body);
        }
    }
    // A console without a recorded commit cannot tell either.
    let s = Console::start(false).await?;
    db::put(&db::open(&s.path)?, "resident_build", "0ldb0t1")?;
    let a = s.post("/api/limits", "").await?;
    assert!(!refused(&a), "{} {}", a.status, a.body);
    Ok(())
}

/// Every kind of alert the program stores has its place in the filter of the alerts page:
/// one without a group shows under 全部 alone. The kinds are read from the calls that store
/// an alert. Where a call takes the kind from a variable, the place and what it can be are
/// named here.
#[test]
fn every_alert_kind_has_a_group_on_the_alerts_page() -> Result<()> {
    let stops = [Control::Pause, Control::Emergency, Control::Resume].map(Control::title);
    let trades = ["首笔观察", "实盘意图", "模拟跟单", "未买上", "跳过"];
    let lists = [follow::CHANGED, follow::ADDED];
    let picked: [(&str, &str, &[&str]); 6] = [
        ("src/main.rs", "title", &stops),
        ("src/main.rs", "action.title()", &stops),
        ("src/db.rs", "stop.title()", &stops),
        ("src/web/mod.rs", "kind", &stops),
        ("src/engine.rs", "kind", &trades),
        ("src/follow.rs", "kind", &lists),
    ];
    // Stored in a ledger in memory to try the delivery, and listed nowhere.
    let unlisted = ["提醒测试"];

    fn sources(dir: &Path, out: &mut Vec<(String, String)>) -> Result<()> {
        for entry in fs::read_dir(dir)? {
            let path = entry?.path();
            let name = path.to_string_lossy().replace('\\', "/");
            if path.is_dir() {
                sources(&path, out)?;
            } else if name.ends_with(".rs")
                && !name.ends_with("tests.rs")
                && !name.contains("/tests/")
            {
                let text = fs::read_to_string(&path)?;
                // Without the tests at the end of the file.
                let tests = text
                    .match_indices("#[cfg(test)]\nmod ")
                    .find(|(at, _)| text[*at..].lines().nth(1).is_some_and(|l| l.ends_with('{')));
                let own = tests.map_or(text.len(), |(at, _)| at);
                out.push((name, text[..own].to_owned()));
            }
        }
        Ok(())
    }
    /// What the call that opens just before `from` is given, as it is written.
    fn arguments(text: &str, from: usize) -> Vec<String> {
        let (mut depth, mut quoted, mut escaped) = (1, false, false);
        let (mut all, mut one) = (vec![], String::new());
        for ch in text[from..].chars() {
            if quoted {
                one.push(ch);
                if escaped {
                    escaped = false;
                } else if ch == '\\' {
                    escaped = true;
                } else if ch == '"' {
                    quoted = false;
                }
                continue;
            }
            match ch {
                '"' => quoted = true,
                '(' | '[' | '{' => depth += 1,
                ')' | ']' | '}' => depth -= 1,
                _ => {}
            }
            if depth == 0 {
                break;
            }
            if ch == ',' && depth == 1 {
                all.push(std::mem::take(&mut one).trim().to_owned());
            } else {
                one.push(ch);
            }
        }
        all.push(one.trim().to_owned());
        all
    }
    let mut files = vec![];
    sources(Path::new("src"), &mut files)?;
    // The text constants of each file: where, the name and what it says.
    let mut named = vec![];
    for (file, text) in &files {
        for line in text.lines() {
            let line = line.trim_start();
            let line = ["pub(crate) ", "pub(super) ", "pub "]
                .iter()
                .find_map(|p| line.strip_prefix(p))
                .unwrap_or(line);
            if let Some(rest) = line.strip_prefix("const ")
                && let Some((name, says)) = rest.split_once(": &str = \"")
                && let Some(says) = says.strip_suffix("\";")
            {
                named.push((file.as_str(), name, says));
            }
        }
    }
    let mut kinds = std::collections::BTreeSet::new();
    for (file, text) in &files {
        for (at, _) in text.match_indices("emit(") {
            let before = text[..at].chars().next_back().unwrap_or(' ');
            if before.is_alphanumeric() || before == '_' || text[..at].ends_with("fn ") {
                continue;
            }
            let given = arguments(text, at + "emit(".len());
            let kind = given.get(2).with_context(|| format!("{file}: {given:?}"))?;
            if let Some(said) = kind.strip_prefix('"').and_then(|k| k.strip_suffix('"')) {
                kinds.insert(said.to_owned());
                continue;
            }
            let (module, name) = match kind.rsplit_once("::") {
                Some((path, name)) => (path.rsplit("::").next(), name),
                None => (None, kind.as_str()),
            };
            let constant = !name.is_empty()
                && name
                    .chars()
                    .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == '_');
            if constant {
                let of = |stem: &str| {
                    let ends = [format!("/{stem}.rs"), format!("/{stem}/mod.rs")];
                    named
                        .iter()
                        .find(|(f, n, _)| *n == name && ends.iter().any(|e| f.ends_with(e)))
                };
                let here = named.iter().find(|(f, n, _)| *n == name && f == file);
                let found = module.and_then(of).or(here);
                let (.., says) = found.with_context(|| format!("{file}: {kind}"))?;
                kinds.insert((*says).to_owned());
                continue;
            }
            let known = picked.iter().find(|(f, k, _)| f == file && k == kind);
            let (.., can_be) = known.with_context(|| {
                format!("{file} stores an alert of the kind `{kind}`: name here what it can be")
            })?;
            kinds.extend(can_be.iter().map(|k| (*k).to_owned()));
        }
    }
    // The calls were found: a ledger tells of far more than thirty things.
    assert!(kinds.len() > 30, "{kinds:?}");
    let from = SCRIPT.find("const ALERT_GROUPS = {").context("groups")?;
    let groups = &SCRIPT[from..];
    let groups = &groups[..groups.find("\n  };").context("end of the groups")?];
    for kind in kinds.iter().filter(|k| !unlisted.contains(&k.as_str())) {
        let places = groups.matches(&format!("'{kind}'")).count();
        assert_eq!(places, 1, "{kind} is in {places} groups of the alerts page");
    }
    Ok(())
}

/// A colour that the stylesheet names and never defines is no colour: the browser falls back
/// to the one inherited, without a word. The labels of the narrow account table were
/// written with such a name.
#[test]
fn every_colour_the_page_names_is_one_it_defines() {
    use std::collections::BTreeSet;
    // A name ends at the first sign that is not part of one. What follows it tells a
    // definition, `--name: …`, from a use.
    let cut = |rest: &'static str| {
        let end = rest.find(|c: char| !(c.is_ascii_alphanumeric() || c == '-' || c == '_'));
        rest.split_at(end.unwrap_or(rest.len()))
    };
    let used: BTreeSet<&str> = STYLE.split("var(--").skip(1).map(|x| cut(x).0).collect();
    let defined: BTreeSet<&str> = STYLE
        .split("--")
        .skip(1)
        .map(cut)
        .filter(|(_, after)| after.trim_start().starts_with(':'))
        .map(|(name, _)| name)
        .collect();
    assert!(used.len() > 10 && used.contains("ink-2"), "{used:?}");
    let unknown: Vec<_> = used.difference(&defined).collect();
    assert!(
        unknown.is_empty(),
        "the stylesheet never defines {unknown:?}"
    );
    // Neither the page nor the script sets a colour of its own.
    assert!(!INDEX.contains("var(--") && !SCRIPT.contains("var(--"));
}
