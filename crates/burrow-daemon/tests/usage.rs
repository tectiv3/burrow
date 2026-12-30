//! Usage reports end to end: the three built-in sources against a local mock
//! HTTP server, cache/TTL, provider gating, streaming updates, legacy list and
//! live observation merges.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use base64::Engine as _;
use burrow_daemon::{Config, Daemon, Running, start};
use burrow_provider::{Provider, ProviderError, ProviderEvent, ProviderInfo, Session, SessionSpec};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async};

const WAIT: Duration = Duration::from_secs(10);

fn env_lock() -> &'static Mutex<()> {
    static LOCK: OnceLock<Mutex<()>> = OnceLock::new();
    LOCK.get_or_init(|| Mutex::new(()))
}

struct FakeProvider {
    id: &'static str,
    events: Mutex<Option<mpsc::UnboundedSender<ProviderEvent>>>,
}

impl FakeProvider {
    fn new(id: &'static str) -> Self {
        Self {
            id,
            events: Mutex::new(None),
        }
    }

    fn sender(&self) -> mpsc::UnboundedSender<ProviderEvent> {
        self.events
            .lock()
            .unwrap()
            .clone()
            .expect("provider session started")
    }
}

impl Provider for FakeProvider {
    fn info(&self) -> ProviderInfo {
        ProviderInfo {
            id: self.id.into(),
            label: self.id.into(),
            ..ProviderInfo::default()
        }
    }

    fn start(&self, _spec: SessionSpec) -> Result<Session, ProviderError> {
        let (commands, mut command_rx) = mpsc::unbounded_channel();
        let (events, events_rx) = mpsc::unbounded_channel::<ProviderEvent>();
        *self.events.lock().unwrap() = Some(events);
        tokio::spawn(async move { while command_rx.recv().await.is_some() {} });
        Ok(Session {
            commands,
            events: events_rx,
            control: None,
        })
    }
}

#[derive(Clone)]
struct MockReply {
    status: u16,
    body: Value,
    headers: Vec<(String, String)>,
    delay: Duration,
}

impl MockReply {
    fn new(status: u16, body: Value) -> Self {
        Self {
            status,
            body,
            headers: Vec::new(),
            delay: Duration::ZERO,
        }
    }

    fn header(mut self, name: &str, value: &str) -> Self {
        self.headers.push((name.into(), value.into()));
        self
    }

    fn delay(mut self, delay: Duration) -> Self {
        self.delay = delay;
        self
    }
}

struct MockServer {
    base: String,
    requests: Arc<Mutex<Vec<(String, HashMap<String, String>)>>>,
}

impl MockServer {
    async fn start(routes: HashMap<&'static str, (u16, Value)>) -> Self {
        let replies = routes
            .into_iter()
            .map(|(path, (status, body))| (path.to_string(), vec![MockReply::new(status, body)]))
            .collect();
        Self::start_replies(replies).await
    }

    async fn start_replies(routes: HashMap<String, Vec<MockReply>>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let requests = Arc::new(Mutex::new(Vec::new()));
        let recorded = requests.clone();
        let routes = Arc::new(Mutex::new(routes));
        let shared_routes = routes.clone();
        tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    return;
                };
                let recorded = recorded.clone();
                let routes = shared_routes.clone();
                tokio::spawn(async move {
                    let mut raw = Vec::new();
                    let mut buf = [0u8; 4096];
                    loop {
                        let n = socket.read(&mut buf).await.unwrap_or(0);
                        if n == 0 {
                            return;
                        }
                        raw.extend_from_slice(&buf[..n]);
                        if raw.windows(4).any(|window| window == b"\r\n\r\n") {
                            break;
                        }
                    }
                    let text = String::from_utf8_lossy(&raw);
                    let mut lines = text.lines();
                    let request_line = lines.next().unwrap_or_default();
                    let path = request_line
                        .split_whitespace()
                        .nth(1)
                        .unwrap_or_default()
                        .to_string();
                    let mut headers = HashMap::new();
                    for line in lines {
                        if let Some((name, value)) = line.split_once(':') {
                            headers
                                .insert(name.trim().to_ascii_lowercase(), value.trim().to_string());
                        }
                    }
                    recorded.lock().unwrap().push((path.clone(), headers));
                    let reply = {
                        let mut map = routes.lock().unwrap();
                        match map.get_mut(&path) {
                            Some(queue) if !queue.is_empty() => {
                                if queue.len() > 1 {
                                    queue.remove(0)
                                } else {
                                    queue[0].clone()
                                }
                            }
                            _ => MockReply::new(404, json!({"error": "not found"})),
                        }
                    };
                    if !reply.delay.is_zero() {
                        tokio::time::sleep(reply.delay).await;
                    }
                    let text = reply.body.to_string();
                    let reason = match reply.status {
                        200 => "OK",
                        401 => "Unauthorized",
                        403 => "Forbidden",
                        429 => "Too Many Requests",
                        _ => "Error",
                    };
                    let mut extra = String::new();
                    for (name, value) in reply.headers {
                        extra.push_str(&format!("{name}: {value}\r\n"));
                    }
                    let response = format!(
                        "HTTP/1.1 {} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n{extra}\r\n{text}",
                        reply.status,
                        text.len()
                    );
                    let _ = socket.write_all(response.as_bytes()).await;
                });
            }
        });
        Self { base, requests }
    }

    fn count(&self, path: &str) -> usize {
        self.requests
            .lock()
            .unwrap()
            .iter()
            .filter(|(requested, _)| requested == path)
            .count()
    }

    fn headers(&self, path: &str) -> Vec<HashMap<String, String>> {
        self.requests
            .lock()
            .unwrap()
            .iter()
            .filter(|(requested, _)| requested == path)
            .map(|(_, headers)| headers.clone())
            .collect()
    }
}

fn write(path: &Path, value: &Value) {
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, value.to_string()).unwrap();
}

fn claim_token() -> String {
    let payload = json!({
        "https://api.openai.com/auth": {
            "chatgpt_account_id": "acct-1",
            "chatgpt_user_id": "user-1",
        },
        "email": "codex@example.test",
    });
    let encoded =
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(payload.to_string().as_bytes());
    format!("header.{encoded}.signature")
}

struct EnvGuard {
    saved: Vec<(String, Option<String>)>,
}

impl EnvGuard {
    fn set(values: &[(&str, &str)], removed: &[&str]) -> Self {
        let mut keys: Vec<String> = values.iter().map(|(key, _)| key.to_string()).collect();
        keys.extend(removed.iter().map(|key| key.to_string()));
        let saved = keys
            .iter()
            .map(|key| (key.clone(), std::env::var(key).ok()))
            .collect();
        // Tests in this binary that touch the process environment are
        // serialized by `env_lock`, so mutation cannot race another test.
        for key in removed {
            unsafe { std::env::remove_var(key) };
        }
        for (key, value) in values {
            unsafe { std::env::set_var(key, value) };
        }
        Self { saved }
    }
}

impl Drop for EnvGuard {
    fn drop(&mut self) {
        for (key, value) in &self.saved {
            unsafe {
                match value {
                    Some(value) => std::env::set_var(key, value),
                    None => std::env::remove_var(key),
                }
            }
        }
    }
}

type Ws = WebSocketStream<MaybeTlsStream<TcpStream>>;

async fn connect(running: &Running) -> Ws {
    connect_async(running.url().as_str()).await.unwrap().0
}

fn hello_frame() -> Value {
    json!({
        "type": "hello", "clientId": "cid_usage_test", "clientType": "cli",
        "protocolVersion": 1, "appVersion": "usage-test",
        "capabilities": {"hello_rejection": true, "owned_subscriptions": true,
                         "selective_agent_timeline": true, "explicit_event_subscriptions": true},
    })
}

async fn send(ws: &mut Ws, message: Value) {
    ws.send(Message::text(
        json!({"type": "session", "message": message}).to_string(),
    ))
    .await
    .unwrap();
}

async fn next_json(ws: &mut Ws) -> Value {
    loop {
        let frame = timeout(WAIT, ws.next())
            .await
            .expect("frame in time")
            .expect("open")
            .expect("websocket");
        if let Message::Text(text) = frame {
            return serde_json::from_str(text.as_str()).expect("json");
        }
    }
}

async fn admitted(running: &Running) -> (Ws, Value) {
    let mut ws = connect(running).await;
    ws.send(Message::text(hello_frame().to_string()))
        .await
        .unwrap();
    let info = next_json(&mut ws).await;
    (ws, info)
}

async fn request(ws: &mut Ws, mut message: Value, id: &str) -> Value {
    message["requestId"] = id.into();
    send(ws, message).await;
    loop {
        let frame = next_json(ws).await;
        let message = &frame["message"];
        if message["type"] == "session"
            || message["payload"]["requestId"] == id
                && !message["type"]
                    .as_str()
                    .unwrap_or_default()
                    .ends_with(".update")
        {
            return message.clone();
        }
    }
}

async fn list_reports(ws: &mut Ws, id: &str, extra: Value) -> (Vec<Value>, Value) {
    let mut message = json!({"type": "usage.list_reports.request"});
    if let Some(extra) = extra.as_object() {
        for (key, value) in extra {
            message[key] = value.clone();
        }
    }
    message["requestId"] = id.into();
    send(ws, message).await;
    let mut reports = Vec::new();
    loop {
        let frame = next_json(ws).await;
        let message = &frame["message"];
        if message["payload"]["requestId"] != id {
            continue;
        }
        match message["type"].as_str() {
            Some("usage.list_reports.update") => reports.push(message["payload"]["report"].clone()),
            Some("usage.list_reports.response") => return (reports, message["payload"].clone()),
            _ => {}
        }
    }
}

async fn shutdown(running: Running, daemon: Arc<Daemon>) {
    running.shutdown().await;
    let _ = daemon.close();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn usage_reports_sources_cache_gate_live_merges_and_legacy() {
    let _guard = env_lock().lock().unwrap();
    let root: PathBuf =
        std::env::temp_dir().join(format!("burrow-usage-{}", burrow_daemon::ids::agent_id()));
    std::fs::create_dir_all(&root).unwrap();

    let access_token = claim_token();
    let claude_dir = root.join("claude");
    let opencode_auth = root.join(".local/share/opencode/auth.json");
    let codex_auth = root.join(".codex/auth.json");
    write(
        &opencode_auth,
        &json!({"opencode-go": {"type": "api", "key": "go-key"}}),
    );
    write(
        &claude_dir.join(".credentials.json"),
        &json!({"claudeAiOauth": {
            "accessToken": "claude-token",
            "expiresAt": 9_999_999_999_999i64,
            "subscriptionType": "max",
            "rateLimitTier": "default_claude_max_5x"
        }}),
    );
    write(
        &codex_auth,
        &json!({"tokens": {
            "access_token": access_token,
            "account_id": "acct-1"
        }}),
    );

    let mut routes = HashMap::new();
    routes.insert(
        "/console/api/go/status",
        (500, json!({"error": "console down"})),
    );
    routes.insert(
        "/zen/go/v1/usage",
        (
            200,
            json!({"usage": {
                "rolling": {"status": "ok", "percent": 12, "resetsAt": "2026-11-26T20:40:00.000Z"},
                "weekly": {"status": "ok", "percent": 34, "resetsAt": "2026-11-29T02:00:00.000Z"},
                "monthly": {"status": "warning", "percent": 56, "resetsAt": "2026-12-01T00:00:00.000Z"}
            }}),
        ),
    );
    routes.insert(
        "/api/oauth/profile",
        (
            200,
            json!({
                "account": {"uuid": "acct-1", "email": "claude@example.test"},
                "organization": {
                    "uuid": "org-1", "organization_type": "claude_max",
                    "rate_limit_tier": "default_claude_max_20x"
                }
            }),
        ),
    );
    routes.insert(
        "/api/oauth/usage",
        (
            200,
            json!({
                "five_hour": {"utilization": 12.5, "resets_at": "2026-11-26T21:00:00.000Z"},
                "seven_day": {"utilization": 80, "resets_at": "2026-11-29T02:00:00.000Z"},
                "extra_usage": {
                    "is_enabled": true, "monthly_limit": 1000,
                    "used_credits": 250, "currency": "USD"
                }
            }),
        ),
    );
    routes.insert(
        "/backend-api/wham/usage",
        (
            200,
            json!({
                "plan_type": "plus",
                "rate_limit": {
                    "primary_window": {
                        "used_percent": 24, "limit_window_seconds": 18000, "reset_at": 1795725600
                    },
                    "secondary_window": {
                        "used_percent": 92, "limit_window_seconds": 604800, "reset_at": 1795917600
                    }
                },
                "spend_control": {"individual_limit": {
                    "unit": "credit", "used": "2500", "limit": "250000",
                    "remaining": "247500", "used_percent": 1, "reset_at": 1795996800
                }},
                "credits": {"balance": "42.5"}
            }),
        ),
    );
    let server = MockServer::start(routes).await;

    let _env = EnvGuard::set(
        &[
            ("HOME", root.to_str().unwrap()),
            ("CLAUDE_CONFIG_DIR", claude_dir.to_str().unwrap()),
            (
                "CLAUDE_SECURESTORAGE_CONFIG_DIR",
                root.join("secure").to_str().unwrap(),
            ),
            ("BURROW_USAGE_BASE_URL_OPENCODE_GO", &server.base),
            ("BURROW_USAGE_BASE_URL_CLAUDE", &server.base),
            ("BURROW_USAGE_BASE_URL_CODEX", &server.base),
        ],
        &[
            "XDG_DATA_HOME",
            "CODEX_HOME",
            "PI_CODING_AGENT_DIR",
            "CLAUDE_CODE_OAUTH_TOKEN",
            "ANTHROPIC_API_KEY",
            "ANTHROPIC_AUTH_TOKEN",
            "ANTHROPIC_BASE_URL",
            "CLAUDE_CODE_USE_BEDROCK",
            "CLAUDE_CODE_USE_VERTEX",
            "CLAUDE_CODE_USE_FOUNDRY",
            "CODEX_API_KEY",
            "CODEX_ACCESS_TOKEN",
            "OPENAI_BASE_URL",
        ],
    );

    let daemon = Daemon::new(Config::ephemeral());
    let providers: HashMap<&str, Arc<FakeProvider>> = ["opencode", "claude", "codex", "pi"]
        .into_iter()
        .map(|id| {
            let provider = Arc::new(FakeProvider::new(id));
            daemon.agents.register(provider.clone());
            (id, provider)
        })
        .collect();
    let running = start(daemon.clone()).await.unwrap();
    let (mut ws, info) = admitted(&running).await;
    let features = &info["message"]["payload"]["features"];
    assert_eq!(features["usageSources"], true);
    assert_eq!(features["providerUsageList"], true);
    assert_eq!(features["usageReportUpdates"], true);

    let subscription = request(
        &mut ws,
        json!({
            "type": "session.events.set_subscription.request",
            "events": ["status.usage_report_changed"]
        }),
        "sub-1",
    )
    .await;
    assert!(subscription["payload"]["subscriptionId"].is_string());

    let (reports, response) = list_reports(&mut ws, "list-1", json!({})).await;
    assert!(response["error"].is_null(), "{response}");
    assert_eq!(reports.len(), 3, "{reports:#?}");

    let opencode = reports
        .iter()
        .find(|report| report["sourceId"] == "opencode-go")
        .unwrap();
    assert_eq!(opencode["sourceLabel"], "OpenCode Go");
    assert_eq!(opencode["report"]["status"], "available");
    assert_eq!(opencode["report"]["planLabel"], "Go");
    let opencode_windows = opencode["report"]["windows"].as_array().unwrap();
    assert_eq!(
        opencode_windows
            .iter()
            .map(|window| (
                window["id"].as_str().unwrap(),
                window["label"].as_str().unwrap(),
                window["shortLabel"].as_str().unwrap(),
                window["usedPct"].as_f64().unwrap()
            ))
            .collect::<Vec<_>>(),
        vec![
            ("rolling", "Rolling", "", 12.0),
            ("weekly", "Weekly", "wk", 34.0),
            ("monthly", "Monthly", "mo", 56.0),
        ]
    );
    assert_eq!(
        opencode_windows[2]["tone"], "danger",
        "a non-ok window status forces danger regardless of percent"
    );
    assert_eq!(server.count("/console/api/go/status"), 1);
    assert_eq!(server.count("/zen/go/v1/usage"), 1);
    let headers = server.headers("/zen/go/v1/usage");
    assert_eq!(headers[0]["authorization"], "Bearer go-key");

    let claude = reports
        .iter()
        .find(|report| report["sourceId"] == "claude")
        .unwrap();
    assert_eq!(claude["id"], "claude:acct-1.org-1");
    assert_eq!(claude["account"]["label"], "claude@example.test");
    assert_eq!(
        claude["providerInstances"],
        json!([
            {"id": "claude", "label": "claude"},
            {"id": "pi", "label": "pi"}
        ])
    );
    assert_eq!(claude["report"]["status"], "available");
    assert_eq!(claude["report"]["planLabel"], "Max 20x");
    let claude_windows = claude["report"]["windows"].as_array().unwrap();
    assert_eq!(
        claude_windows
            .iter()
            .map(|window| (
                window["id"].as_str().unwrap(),
                window["label"].as_str().unwrap(),
                window["shortLabel"].as_str().unwrap(),
                window["usedPct"].as_f64().unwrap()
            ))
            .collect::<Vec<_>>(),
        vec![
            ("five_hour", "Session", "5h", 12.5),
            ("weekly", "Weekly", "wk", 80.0),
        ]
    );
    assert_eq!(claude_windows[0]["durationSeconds"], 18_000);
    assert_eq!(claude_windows[0]["resetsAt"], "2026-11-26T21:00:00.000Z");
    assert_eq!(claude_windows[0]["tone"], "ok");
    assert_eq!(claude_windows[1]["tone"], "warning");
    assert_eq!(
        claude["report"]["balances"],
        json!([{
            "id": "extra_usage_monthly", "label": "Extra usage", "shortLabel": "extra",
            "used": 2.5, "remaining": 7.5, "limit": 10, "unit": "usd", "tone": "ok"
        }])
    );
    assert_eq!(
        claude["report"]["details"],
        json!([{"id": "extra_usage", "label": "Extra usage", "value": "Enabled"}])
    );
    let claude_usage_headers = server.headers("/api/oauth/usage");
    assert_eq!(
        claude_usage_headers[0]["authorization"],
        "Bearer claude-token"
    );
    assert_eq!(
        claude_usage_headers[0]["anthropic-beta"],
        "oauth-2025-04-20"
    );

    let codex = reports
        .iter()
        .find(|report| report["sourceId"] == "codex")
        .unwrap();
    assert_eq!(codex["id"], "codex:user-1.acct-1");
    assert_eq!(codex["account"]["label"], "codex@example.test");
    assert_eq!(codex["report"]["planLabel"], "plus");
    let codex_windows = codex["report"]["windows"].as_array().unwrap();
    assert_eq!(
        codex_windows
            .iter()
            .map(|window| (
                window["id"].as_str().unwrap(),
                window["label"].as_str().unwrap(),
                window["usedPct"].as_f64().unwrap()
            ))
            .collect::<Vec<_>>(),
        vec![
            ("five_hour", "5-hour", 24.0),
            ("weekly", "Weekly", 92.0),
            ("individual_limit", "Individual spend limit", 1.0),
        ]
    );
    assert_eq!(
        codex["report"]["balances"].as_array().unwrap().len(),
        2,
        "credits plus spend credits: {:?}",
        codex["report"]["balances"]
    );
    let codex_headers = server.headers("/backend-api/wham/usage");
    assert_eq!(codex_headers[0]["chatgpt-account-id"], "acct-1");

    // Cache hit: a second list makes no requests.
    let before = server.requests.lock().unwrap().len();
    let (cached, cached_response) = list_reports(&mut ws, "list-2", json!({})).await;
    assert!(cached_response["error"].is_null());
    assert_eq!(cached.len(), 3);
    assert_eq!(server.requests.lock().unwrap().len(), before);
    // forceRefresh goes back to the sources.
    let (_forced, forced_response) =
        list_reports(&mut ws, "list-3", json!({"forceRefresh": true})).await;
    assert!(forced_response["error"].is_null());
    assert!(server.requests.lock().unwrap().len() > before);

    // Live observation merges into the cached Claude report and pushes the
    // status event without another vendor request.
    let created = request(
        &mut ws,
        json!({
            "type": "agent.create.request", "labels": {},
            "config": {"provider": "claude", "cwd": root.to_string_lossy()}
        }),
        "agent-1",
    )
    .await;
    assert!(created["payload"]["agent"]["id"].is_string() || created["agent"]["id"].is_string());
    let before_observe = server.requests.lock().unwrap().len();
    providers["claude"]
        .sender()
        .send(ProviderEvent::UsageObserved {
            source_id: "claude".into(),
            observation: json!({"windows": [{
                "id": "five_hour", "label": "Session", "shortLabel": "5h", "summary": true,
                "usedPct": 73, "remainingPct": 27, "durationSeconds": 18_000,
                "resetsAt": "2026-11-26T20:40:00.000Z", "tone": "warning"
            }]}),
        })
        .unwrap();
    let changed = loop {
        let frame = next_json(&mut ws).await;
        if frame["message"]["type"] == "status"
            && frame["message"]["payload"]["status"] == "usage_report_changed"
        {
            break frame["message"]["payload"].clone();
        }
    };
    assert_eq!(changed["report"]["id"], "claude:acct-1.org-1");
    let changed_windows = changed["report"]["report"]["windows"].as_array().unwrap();
    assert_eq!(changed_windows[0]["usedPct"], 73);
    assert_eq!(changed_windows[0]["tone"], "warning");
    assert_eq!(changed_windows[1]["usedPct"], 80);
    assert_eq!(server.requests.lock().unwrap().len(), before_observe);

    // Legacy flattened list comes from the same cache.
    let legacy = request(
        &mut ws,
        json!({"type": "provider.usage.list.request"}),
        "legacy-1",
    )
    .await;
    assert_eq!(legacy["type"], "provider.usage.list.response");
    let providers = legacy["payload"]["providers"].as_array().unwrap();
    assert_eq!(providers.len(), 3);
    assert!(
        providers
            .iter()
            .all(|provider| provider["status"] == "available")
    );
    let legacy_claude = providers
        .iter()
        .find(|provider| provider["providerId"] == "claude")
        .unwrap();
    assert_eq!(legacy_claude["displayName"], "Claude (claude@example.test)");
    assert_eq!(legacy_claude["planLabel"], "Max 20x");

    // Host-scoped requests are gated when no provider is offered; agent
    // scoped requests are not, but still need an existing agent.
    let gated = Daemon::new(Config::ephemeral());
    let gated_running = start(gated.clone()).await.unwrap();
    let (mut gated_ws, _) = admitted(&gated_running).await;
    let (gated_reports, gated_response) = list_reports(&mut gated_ws, "gated-1", json!({})).await;
    assert!(gated_response["error"].is_null());
    assert_eq!(gated_reports.len(), 3);
    for report in &gated_reports {
        assert_eq!(report["report"]["status"], "not_fetched", "{report}");
        assert_eq!(report["defaultEnabled"], false, "{report}");
    }
    let (invalid, error) = list_reports(
        &mut gated_ws,
        "bad-1",
        json!({"agentId": "nope", "reportIds": ["claude:acct-1.org-1"]}),
    )
    .await;
    assert!(invalid.is_empty());
    assert_eq!(error["error"], "agentId and reportIds cannot be combined");

    drop(ws);
    shutdown(running, daemon).await;
    drop(gated_ws);
    shutdown(gated_running, gated).await;
    let _ = std::fs::remove_dir_all(&root);
}

fn claim_token_with(account: &str, user: &str, email: &str) -> String {
    let payload = json!({
        "https://api.openai.com/auth": {
            "chatgpt_account_id": account,
            "chatgpt_user_id": user,
        },
        "email": email,
    });
    let encoded =
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(payload.to_string().as_bytes());
    format!("header.{encoded}.signature")
}

async fn create_agent(
    ws: &mut Ws,
    root: &Path,
    provider: &str,
    model: Option<&str>,
    id: &str,
) -> String {
    let mut config = json!({"provider": provider, "cwd": root.to_string_lossy()});
    if let Some(model) = model {
        config["model"] = model.into();
    }
    let created = request(
        ws,
        json!({"type": "agent.create.request", "labels": {}, "config": config}),
        id,
    )
    .await;
    created["payload"]["agent"]["id"]
        .as_str()
        .or_else(|| created["agent"]["id"].as_str())
        .or_else(|| created["payload"]["id"].as_str())
        .unwrap_or_else(|| panic!("agent id in {created}"))
        .to_string()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn report_ids_agent_scopes_console_success_and_provider_instances() {
    let _guard = env_lock().lock().unwrap();
    let root =
        std::env::temp_dir().join(format!("burrow-usage-{}", burrow_daemon::ids::agent_id()));
    std::fs::create_dir_all(&root).unwrap();
    write(
        &root.join(".local/share/opencode/auth.json"),
        &json!({"opencode-go": {"type": "api", "key": "go-key"}}),
    );
    let claude_dir = root.join("claude");
    write(
        &claude_dir.join(".credentials.json"),
        &json!({"claudeAiOauth": {
            "accessToken": "claude-token",
            "expiresAt": 9_999_999_999_999i64,
            "subscriptionType": "pro"
        }}),
    );
    let mut routes = HashMap::new();
    routes.insert(
        "/console/api/go/status".to_string(),
        vec![MockReply::new(
            200,
            json!({
                "product": "go-plus",
                "access": {"meters": {
                    "fiveHour": {"limitMicroCents": 500, "usedMicroCents": 125, "resetsAt": "2026-11-26T20:40:00.000Z"},
                    "week": {"limitMicroCents": "1000", "usedMicroCents": "700", "resetsAt": "2026-11-29T02:00:00.000Z"},
                    "month": {"limitMicroCents": 2000, "usedMicroCents": 4000, "resetsAt": "2026-12-01T00:00:00.000Z"}
                }}
            }),
        )],
    );
    routes.insert(
        "/zen/go/v1/usage".to_string(),
        vec![MockReply::new(200, json!({}))],
    );
    routes.insert(
        "/api/oauth/profile".to_string(),
        vec![MockReply::new(
            200,
            json!({
                "account": {"uuid": "acct-1", "email": "claude@example.test"},
                "organization": {"uuid": "org-1"}
            }),
        )],
    );
    routes.insert(
        "/api/oauth/usage".to_string(),
        vec![MockReply::new(
            200,
            json!({
                "five_hour": {"utilization": 12.5, "resets_at": "2026-11-26T21:00:00.000Z"}
            }),
        )],
    );
    let server = MockServer::start_replies(routes).await;
    let _env = EnvGuard::set(
        &[
            ("HOME", root.to_str().unwrap()),
            ("CLAUDE_CONFIG_DIR", claude_dir.to_str().unwrap()),
            (
                "CLAUDE_SECURESTORAGE_CONFIG_DIR",
                root.join("secure").to_str().unwrap(),
            ),
            ("BURROW_USAGE_BASE_URL_OPENCODE_GO", &server.base),
            ("BURROW_USAGE_BASE_URL_CLAUDE", &server.base),
            ("BURROW_USAGE_CLOCK_OFFSET_MS", "0"),
        ],
        &[
            "XDG_DATA_HOME",
            "CODEX_HOME",
            "PI_CODING_AGENT_DIR",
            "CLAUDE_CODE_OAUTH_TOKEN",
            "ANTHROPIC_API_KEY",
            "ANTHROPIC_AUTH_TOKEN",
            "ANTHROPIC_BASE_URL",
            "CLAUDE_CODE_USE_BEDROCK",
            "CLAUDE_CODE_USE_VERTEX",
            "CLAUDE_CODE_USE_FOUNDRY",
            "CODEX_API_KEY",
            "CODEX_ACCESS_TOKEN",
            "OPENAI_BASE_URL",
        ],
    );
    let daemon = Daemon::new(Config::ephemeral());
    for id in ["opencode", "claude", "pi"] {
        daemon.agents.register(Arc::new(FakeProvider::new(id)));
    }
    let running = start(daemon.clone()).await.unwrap();
    let (mut ws, _) = admitted(&running).await;

    // reportIds selects a subset and leaves the other sources untouched.
    let (selected, response) = list_reports(
        &mut ws,
        "ids-1",
        json!({"reportIds": ["claude:acct-1.org-1", "missing:id"]}),
    )
    .await;
    assert!(response["error"].is_null(), "{response}");
    assert_eq!(selected.len(), 1, "{selected:#?}");
    assert_eq!(selected[0]["id"], "claude:acct-1.org-1");
    assert_eq!(selected[0]["report"]["planLabel"], "Pro");
    assert_eq!(server.count("/console/api/go/status"), 0);
    assert_eq!(
        selected[0]["providerInstances"],
        json!([
            {"id": "claude", "label": "claude"},
            {"id": "pi", "label": "pi"}
        ])
    );

    // Console success returns the Go windows without touching the zen fallback.
    let (reports, response) = list_reports(&mut ws, "all-1", json!({})).await;
    assert!(response["error"].is_null(), "{response}");
    assert_eq!(reports.len(), 2, "{reports:#?}");
    let opencode = reports
        .iter()
        .find(|report| report["sourceId"] == "opencode-go")
        .unwrap();
    assert_eq!(opencode["report"]["planLabel"], "Go");
    assert_eq!(
        opencode["report"]["windows"]
            .as_array()
            .unwrap()
            .iter()
            .map(|window| (
                window["id"].as_str().unwrap(),
                window["usedPct"].as_f64().unwrap()
            ))
            .collect::<Vec<_>>(),
        vec![("rolling", 25.0), ("weekly", 70.0), ("monthly", 100.0)]
    );
    assert_eq!(
        opencode["providerInstances"],
        json!([
            {"id": "opencode", "label": "opencode"},
            {"id": "pi", "label": "pi"}
        ])
    );
    assert_eq!(server.count("/console/api/go/status"), 1);
    assert_eq!(server.count("/zen/go/v1/usage"), 0);

    // Agent scopes route by provider and model; OpenCode Go needs an explicit
    // opencode-go/ model.
    let opencode_agent = create_agent(
        &mut ws,
        &root,
        "opencode",
        Some("opencode-go/glm-5"),
        "agent-open",
    )
    .await;
    let (scoped, response) =
        list_reports(&mut ws, "scope-open", json!({"agentId": opencode_agent})).await;
    assert!(response["error"].is_null(), "{response}");
    assert_eq!(scoped.len(), 1, "{scoped:#?}");
    assert_eq!(scoped[0]["sourceId"], "opencode-go");

    let wrong_model = create_agent(
        &mut ws,
        &root,
        "opencode",
        Some("other/model"),
        "agent-wrong",
    )
    .await;
    let (none, response) =
        list_reports(&mut ws, "scope-wrong", json!({"agentId": wrong_model})).await;
    assert!(response["error"].is_null(), "{response}");
    assert!(none.is_empty(), "{none:#?}");

    let unset_pi = create_agent(&mut ws, &root, "pi", None, "agent-pi-unset").await;
    let (none, response) =
        list_reports(&mut ws, "scope-pi-unset", json!({"agentId": unset_pi})).await;
    assert!(response["error"].is_null(), "{response}");
    assert!(none.is_empty(), "{none:#?}");

    let claude_agent = create_agent(&mut ws, &root, "claude", None, "agent-claude").await;
    let (scoped, response) =
        list_reports(&mut ws, "scope-claude", json!({"agentId": claude_agent})).await;
    assert!(response["error"].is_null(), "{response}");
    assert_eq!(scoped.len(), 1, "{scoped:#?}");
    assert_eq!(scoped[0]["sourceId"], "claude");

    drop(ws);
    shutdown(running, daemon).await;
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ttl_expiry_refetches_an_available_report() {
    let _guard = env_lock().lock().unwrap();
    let root =
        std::env::temp_dir().join(format!("burrow-usage-{}", burrow_daemon::ids::agent_id()));
    std::fs::create_dir_all(&root).unwrap();
    write(
        &root.join(".local/share/opencode/auth.json"),
        &json!({"opencode-go": {"type": "api", "key": "go-key"}}),
    );
    let mut routes = HashMap::new();
    routes.insert(
        "/console/api/go/status".to_string(),
        vec![MockReply::new(500, json!({"error": "down"}))],
    );
    let usage = json!({"usage": {
        "rolling": {"status": "ok", "percent": 12, "resetsAt": "2026-11-26T20:40:00.000Z"},
        "weekly": {"status": "ok", "percent": 34, "resetsAt": "2026-11-29T02:00:00.000Z"},
        "monthly": {"status": "ok", "percent": 56, "resetsAt": "2026-12-01T00:00:00.000Z"}
    }});
    routes.insert(
        "/zen/go/v1/usage".to_string(),
        vec![MockReply::new(200, usage)],
    );
    let server = MockServer::start_replies(routes).await;
    let _env = EnvGuard::set(
        &[
            ("HOME", root.to_str().unwrap()),
            ("BURROW_USAGE_BASE_URL_OPENCODE_GO", &server.base),
            ("BURROW_USAGE_CLOCK_OFFSET_MS", "0"),
        ],
        &[
            "XDG_DATA_HOME",
            "PI_CODING_AGENT_DIR",
            "CLAUDE_CONFIG_DIR",
            "CLAUDE_SECURESTORAGE_CONFIG_DIR",
        ],
    );
    let daemon = Daemon::new(Config::ephemeral());
    daemon
        .agents
        .register(Arc::new(FakeProvider::new("opencode")));
    let running = start(daemon.clone()).await.unwrap();
    let (mut ws, _) = admitted(&running).await;
    let (first, response) = list_reports(&mut ws, "ttl-1", json!({})).await;
    assert!(response["error"].is_null(), "{response}");
    assert_eq!(first.len(), 1);
    assert_eq!(server.count("/zen/go/v1/usage"), 1);

    let (cached, _) = list_reports(&mut ws, "ttl-2", json!({})).await;
    assert_eq!(cached.len(), 1);
    assert_eq!(server.count("/zen/go/v1/usage"), 1);

    // Past the 5-minute opencode-go TTL, the next list fetches again.
    unsafe { std::env::set_var("BURROW_USAGE_CLOCK_OFFSET_MS", "360000") };
    let (expired, response) = list_reports(&mut ws, "ttl-3", json!({})).await;
    assert!(response["error"].is_null(), "{response}");
    assert_eq!(expired.len(), 1);
    assert_eq!(expired[0]["report"]["status"], "available");
    assert_eq!(server.count("/zen/go/v1/usage"), 2);

    drop(ws);
    shutdown(running, daemon).await;
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn multi_login_account_is_gated_by_any_available_provider() {
    let _guard = env_lock().lock().unwrap();
    let root =
        std::env::temp_dir().join(format!("burrow-usage-{}", burrow_daemon::ids::agent_id()));
    std::fs::create_dir_all(&root).unwrap();
    let token = claim_token();
    write(
        &root.join(".codex/auth.json"),
        &json!({"tokens": {"access_token": token, "account_id": "acct-1"}}),
    );
    write(
        &root.join(".local/share/opencode/auth.json"),
        &json!({"openai": {
            "type": "oauth", "access": token, "accountId": "acct-1",
            "expires": 9_999_999_999_999i64
        }}),
    );
    write(
        &root.join(".pi/agent/auth.json"),
        &json!({"openai-codex": {
            "type": "oauth", "access": token, "accountId": "acct-1",
            "expires": 9_999_999_999_999i64
        }}),
    );
    let mut routes = HashMap::new();
    routes.insert(
        "/backend-api/wham/usage".to_string(),
        vec![MockReply::new(
            200,
            json!({
                "plan_type": "plus",
                "rate_limit": {
                    "primary_window": {"used_percent": 24, "limit_window_seconds": 18000},
                    "secondary_window": {"used_percent": 40, "limit_window_seconds": 604800}
                }
            }),
        )],
    );
    let server = MockServer::start_replies(routes).await;
    let _env = EnvGuard::set(
        &[
            ("HOME", root.to_str().unwrap()),
            ("BURROW_USAGE_BASE_URL_CODEX", &server.base),
            ("BURROW_USAGE_CLOCK_OFFSET_MS", "0"),
        ],
        &[
            "XDG_DATA_HOME",
            "CODEX_HOME",
            "PI_CODING_AGENT_DIR",
            "CODEX_API_KEY",
            "CODEX_ACCESS_TOKEN",
            "OPENAI_BASE_URL",
        ],
    );

    // One of three hinted providers is available: the account is not disabled
    // and all of its logins are fetched.
    let partial = Daemon::new(Config::ephemeral());
    partial.agents.register(Arc::new(FakeProvider::new("pi")));
    let partial_running = start(partial.clone()).await.unwrap();
    let (mut ws, _) = admitted(&partial_running).await;
    let (reports, response) = list_reports(&mut ws, "multi-1", json!({})).await;
    assert!(response["error"].is_null(), "{response}");
    assert_eq!(reports.len(), 1, "{reports:#?}");
    assert_eq!(reports[0]["id"], "codex:user-1.acct-1");
    assert_eq!(reports[0]["report"]["status"], "available");
    assert_eq!(server.count("/backend-api/wham/usage"), 3);
    drop(ws);
    shutdown(partial_running, partial).await;

    // With every hinted provider absent the same account is not_fetched.
    let server_before = server.count("/backend-api/wham/usage");
    let gated = Daemon::new(Config::ephemeral());
    let gated_running = start(gated.clone()).await.unwrap();
    let (mut ws, _) = admitted(&gated_running).await;
    let (reports, response) = list_reports(&mut ws, "multi-2", json!({})).await;
    assert!(response["error"].is_null(), "{response}");
    assert_eq!(reports.len(), 1, "{reports:#?}");
    assert_eq!(reports[0]["report"]["status"], "not_fetched");
    assert_eq!(reports[0]["defaultEnabled"], false);
    assert_eq!(server.count("/backend-api/wham/usage"), server_before);
    drop(ws);
    shutdown(gated_running, gated).await;
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn claude_429_retry_after_backs_off_then_promotes_on_success() {
    let _guard = env_lock().lock().unwrap();
    let root =
        std::env::temp_dir().join(format!("burrow-usage-{}", burrow_daemon::ids::agent_id()));
    std::fs::create_dir_all(&root).unwrap();
    let claude_dir = root.join("claude");
    write(
        &claude_dir.join(".credentials.json"),
        &json!({"claudeAiOauth": {
            "accessToken": "claude-token",
            "expiresAt": 9_999_999_999_999i64,
            "subscriptionType": "max",
            "rateLimitTier": "default_claude_max_5x"
        }}),
    );
    let mut routes = HashMap::new();
    routes.insert(
        "/api/oauth/profile".to_string(),
        vec![MockReply::new(
            200,
            json!({
                "account": {"uuid": "acct-1", "email": "claude@example.test"},
                "organization": {"uuid": "org-1", "organization_type": "claude_max",
                                 "rate_limit_tier": "default_claude_max_5x"}
            }),
        )],
    );
    routes.insert(
        "/api/oauth/usage".to_string(),
        vec![
            MockReply::new(429, json!({"error": "rate limited"})).header("Retry-After", "1200"),
            MockReply::new(
                200,
                json!({
                    "five_hour": {"utilization": 12.5, "resets_at": "2026-11-26T21:00:00.000Z"}
                }),
            ),
        ],
    );
    let server = MockServer::start_replies(routes).await;
    let _env = EnvGuard::set(
        &[
            ("HOME", root.to_str().unwrap()),
            ("CLAUDE_CONFIG_DIR", claude_dir.to_str().unwrap()),
            (
                "CLAUDE_SECURESTORAGE_CONFIG_DIR",
                root.join("secure").to_str().unwrap(),
            ),
            ("BURROW_USAGE_BASE_URL_CLAUDE", &server.base),
            ("BURROW_USAGE_CLOCK_OFFSET_MS", "0"),
        ],
        &[
            "CLAUDE_CODE_OAUTH_TOKEN",
            "ANTHROPIC_API_KEY",
            "ANTHROPIC_AUTH_TOKEN",
            "ANTHROPIC_BASE_URL",
            "CLAUDE_CODE_USE_BEDROCK",
            "CLAUDE_CODE_USE_VERTEX",
            "CLAUDE_CODE_USE_FOUNDRY",
            "PI_CODING_AGENT_DIR",
        ],
    );
    let daemon = Daemon::new(Config::ephemeral());
    daemon
        .agents
        .register(Arc::new(FakeProvider::new("claude")));
    let running = start(daemon.clone()).await.unwrap();
    let (mut ws, _) = admitted(&running).await;
    let (first, response) = list_reports(&mut ws, "rl-1", json!({})).await;
    assert!(response["error"].is_null(), "{response}");
    assert_eq!(first.len(), 1);
    assert_eq!(first[0]["report"]["status"], "error");
    let retry_at = first[0]["report"]["retryAt"].as_str().expect("retryAt");
    let retry_ms = burrow_daemon::clock::parse_iso_ms(retry_at).expect("iso retryAt");
    let now_ms = burrow_daemon::clock::now_ms();
    assert!(
        retry_ms - now_ms >= 20 * 60_000 - 5_000,
        "Retry-After 1200 must push retryAt past the 5m floor: {retry_at}"
    );
    assert_eq!(server.count("/api/oauth/usage"), 1);

    // While the backoff is active the cached error is served without a fetch.
    let (cached, response) = list_reports(&mut ws, "rl-2", json!({})).await;
    assert!(response["error"].is_null(), "{response}");
    assert_eq!(cached[0]["report"]["status"], "error");
    assert_eq!(cached[0]["report"]["retryAt"], retry_at);
    assert_eq!(server.count("/api/oauth/usage"), 1);

    // Past retryAt the next list fetches and promotes back to available.
    unsafe { std::env::set_var("BURROW_USAGE_CLOCK_OFFSET_MS", "1560000") };
    let (promoted, response) = list_reports(&mut ws, "rl-3", json!({})).await;
    assert!(response["error"].is_null(), "{response}");
    assert_eq!(promoted.len(), 1);
    assert_eq!(promoted[0]["report"]["status"], "available");
    assert_eq!(promoted[0]["report"]["planLabel"], "Max 5x");
    assert_eq!(server.count("/api/oauth/usage"), 2);

    drop(ws);
    shutdown(running, daemon).await;
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn codex_discovers_opencode_and_pi_oauth_routes() {
    let _guard = env_lock().lock().unwrap();
    let root =
        std::env::temp_dir().join(format!("burrow-usage-{}", burrow_daemon::ids::agent_id()));
    std::fs::create_dir_all(&root).unwrap();
    let open_token = claim_token_with("acct-open", "user-open", "open@example.test");
    let pi_token = claim_token_with("acct-pi", "user-pi", "pi@example.test");
    write(
        &root.join(".local/share/opencode/auth.json"),
        &json!({"openai": {
            "type": "oauth", "access": open_token, "accountId": "acct-open",
            "expires": 9_999_999_999_999i64
        }}),
    );
    write(
        &root.join(".pi/agent/auth.json"),
        &json!({"openai-codex": {
            "type": "oauth", "access": pi_token, "accountId": "acct-pi",
            "expires": 9_999_999_999_999i64
        }}),
    );
    let mut routes = HashMap::new();
    routes.insert(
        "/backend-api/wham/usage".to_string(),
        vec![MockReply::new(
            200,
            json!({
                "plan_type": "plus",
                "rate_limit": {
                    "primary_window": {"used_percent": 10, "limit_window_seconds": 18000}
                }
            }),
        )],
    );
    let server = MockServer::start_replies(routes).await;
    let _env = EnvGuard::set(
        &[
            ("HOME", root.to_str().unwrap()),
            ("BURROW_USAGE_BASE_URL_CODEX", &server.base),
            ("BURROW_USAGE_CLOCK_OFFSET_MS", "0"),
        ],
        &[
            "XDG_DATA_HOME",
            "CODEX_HOME",
            "PI_CODING_AGENT_DIR",
            "CODEX_API_KEY",
            "CODEX_ACCESS_TOKEN",
            "OPENAI_BASE_URL",
        ],
    );
    let daemon = Daemon::new(Config::ephemeral());
    for id in ["codex", "opencode", "pi"] {
        daemon.agents.register(Arc::new(FakeProvider::new(id)));
    }
    let running = start(daemon.clone()).await.unwrap();
    let (mut ws, _) = admitted(&running).await;
    let (reports, response) = list_reports(&mut ws, "codex-routes", json!({})).await;
    assert!(response["error"].is_null(), "{response}");
    assert_eq!(reports.len(), 2, "{reports:#?}");
    let open = reports
        .iter()
        .find(|report| report["id"] == "codex:user-open.acct-open")
        .unwrap();
    assert_eq!(open["account"]["label"], "open@example.test");
    assert_eq!(open["report"]["status"], "available");
    let pi = reports
        .iter()
        .find(|report| report["id"] == "codex:user-pi.acct-pi")
        .unwrap();
    assert_eq!(pi["account"]["label"], "pi@example.test");
    assert_eq!(pi["report"]["status"], "available");
    assert_eq!(server.count("/backend-api/wham/usage"), 2);
    let auths = server
        .headers("/backend-api/wham/usage")
        .into_iter()
        .filter_map(|headers| headers.get("authorization").cloned())
        .collect::<Vec<_>>();
    assert!(
        auths
            .iter()
            .any(|value| value == &format!("Bearer {open_token}"))
    );
    assert!(
        auths
            .iter()
            .any(|value| value == &format!("Bearer {pi_token}"))
    );

    drop(ws);
    shutdown(running, daemon).await;
    let _ = std::fs::remove_dir_all(&root);
}

#[cfg(target_os = "macos")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn keychain_timeout_falls_back_to_the_credentials_file() {
    use std::os::unix::fs::PermissionsExt;

    let _guard = env_lock().lock().unwrap();
    let root =
        std::env::temp_dir().join(format!("burrow-usage-{}", burrow_daemon::ids::agent_id()));
    std::fs::create_dir_all(&root).unwrap();
    let claude_dir = root.join("claude");
    write(
        &claude_dir.join(".credentials.json"),
        &json!({"claudeAiOauth": {
            "accessToken": "claude-token",
            "expiresAt": 9_999_999_999_999i64,
            "subscriptionType": "max"
        }}),
    );
    let fakebin = root.join("bin");
    std::fs::create_dir_all(&fakebin).unwrap();
    let marker = root.join("security-called");
    let script = fakebin.join("security");
    std::fs::write(
        &script,
        format!(
            "#!/bin/sh\necho called >> \"{}\"\nif [ \"$2\" = \"-a\" ]; then while :; do :; done; fi\nexit 1\n",
            marker.display()
        ),
    )
    .unwrap();
    std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
    let path = format!(
        "{}:{}",
        fakebin.to_string_lossy(),
        std::env::var("PATH").unwrap_or_default()
    );
    let mut routes = HashMap::new();
    routes.insert(
        "/api/oauth/profile".to_string(),
        vec![MockReply::new(
            200,
            json!({
                "account": {"uuid": "acct-1", "email": "claude@example.test"},
                "organization": {"uuid": "org-1", "organization_type": "claude_max"}
            }),
        )],
    );
    routes.insert(
        "/api/oauth/usage".to_string(),
        vec![MockReply::new(
            200,
            json!({"five_hour": {"utilization": 5, "resets_at": "2026-11-26T21:00:00.000Z"}}),
        )],
    );
    let server = MockServer::start_replies(routes).await;
    let _env = EnvGuard::set(
        &[
            ("HOME", root.to_str().unwrap()),
            ("PATH", &path),
            ("CLAUDE_CONFIG_DIR", claude_dir.to_str().unwrap()),
            (
                "CLAUDE_SECURESTORAGE_CONFIG_DIR",
                root.join("secure").to_str().unwrap(),
            ),
            ("BURROW_USAGE_BASE_URL_CLAUDE", &server.base),
            ("BURROW_USAGE_CLOCK_OFFSET_MS", "0"),
        ],
        &[
            "CLAUDE_CODE_OAUTH_TOKEN",
            "ANTHROPIC_API_KEY",
            "ANTHROPIC_AUTH_TOKEN",
            "ANTHROPIC_BASE_URL",
            "CLAUDE_CODE_USE_BEDROCK",
            "CLAUDE_CODE_USE_VERTEX",
            "CLAUDE_CODE_USE_FOUNDRY",
            "PI_CODING_AGENT_DIR",
        ],
    );
    let daemon = Daemon::new(Config::ephemeral());
    daemon
        .agents
        .register(Arc::new(FakeProvider::new("claude")));
    let running = start(daemon.clone()).await.unwrap();
    let (mut ws, _) = admitted(&running).await;
    let started = std::time::Instant::now();
    let (reports, response) = list_reports(&mut ws, "kc-1", json!({})).await;
    assert!(response["error"].is_null(), "{response}");
    assert_eq!(reports.len(), 1, "{reports:#?}");
    assert_eq!(reports[0]["report"]["status"], "available");
    assert!(marker.exists(), "the fake security command must have run");
    assert!(
        started.elapsed() >= Duration::from_millis(1800),
        "the 2s keychain timeout must have elapsed before falling back"
    );

    drop(ws);
    shutdown(running, daemon).await;
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_lists_share_a_single_vendor_fetch() {
    let _guard = env_lock().lock().unwrap();
    let root =
        std::env::temp_dir().join(format!("burrow-usage-{}", burrow_daemon::ids::agent_id()));
    std::fs::create_dir_all(&root).unwrap();
    write(
        &root.join(".local/share/opencode/auth.json"),
        &json!({"opencode-go": {"type": "api", "key": "go-key"}}),
    );
    let mut routes = HashMap::new();
    routes.insert(
        "/console/api/go/status".to_string(),
        vec![MockReply::new(500, json!({"error": "down"}))],
    );
    routes.insert(
        "/zen/go/v1/usage".to_string(),
        vec![MockReply::new(
            200,
            json!({"usage": {
                "rolling": {"status": "ok", "percent": 12, "resetsAt": "2026-11-26T20:40:00.000Z"},
                "weekly": {"status": "ok", "percent": 34, "resetsAt": "2026-11-29T02:00:00.000Z"},
                "monthly": {"status": "ok", "percent": 56, "resetsAt": "2026-12-01T00:00:00.000Z"}
            }}),
        )
        .delay(Duration::from_millis(400))],
    );
    let server = MockServer::start_replies(routes).await;
    let _env = EnvGuard::set(
        &[
            ("HOME", root.to_str().unwrap()),
            ("BURROW_USAGE_BASE_URL_OPENCODE_GO", &server.base),
            ("BURROW_USAGE_CLOCK_OFFSET_MS", "0"),
        ],
        &[
            "XDG_DATA_HOME",
            "PI_CODING_AGENT_DIR",
            "CLAUDE_CONFIG_DIR",
            "CLAUDE_SECURESTORAGE_CONFIG_DIR",
        ],
    );
    let daemon = Daemon::new(Config::ephemeral());
    daemon
        .agents
        .register(Arc::new(FakeProvider::new("opencode")));
    let running = start(daemon.clone()).await.unwrap();
    let (mut ws1, _) = admitted(&running).await;
    let (mut ws2, _) = admitted(&running).await;
    let (first, second) = tokio::join!(
        list_reports(&mut ws1, "shared-1", json!({})),
        list_reports(&mut ws2, "shared-2", json!({}))
    );
    assert!(first.1["error"].is_null(), "{}", first.1);
    assert!(second.1["error"].is_null(), "{}", second.1);
    assert_eq!(first.0.len(), 1);
    assert_eq!(second.0.len(), 1);
    assert_eq!(first.0[0]["report"]["status"], "available");
    assert_eq!(second.0[0]["report"]["status"], "available");
    assert_eq!(
        server.count("/zen/go/v1/usage"),
        1,
        "concurrent lists must share one in-flight fetch"
    );
    drop(ws1);
    drop(ws2);
    shutdown(running, daemon).await;
    let _ = std::fs::remove_dir_all(&root);
}
