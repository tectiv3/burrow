//! The loopback control client against a fake endpoint shaped like the
//! generated Pi extension (and Paseo's `fake-pi.ts` fixture): token auth,
//! owner-only discovery, `/control` JSON and `/events` chunked NDJSON.

use std::collections::HashMap;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use burrow_provider::SubagentControlAction;
use burrow_provider_pi::control::{
    BridgeEvent, CONTROL_DISCOVERY_FILENAME, CONTROL_DISCOVERY_VERSION, CONTROL_EVENTS_PATH,
    CONTROL_HTTP_PATH, ControlError, ControlTimeouts, PiControlClient,
};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;

const WAIT: Duration = Duration::from_secs(5);

#[derive(Debug, Clone)]
struct Request {
    method: String,
    path: String,
    headers: HashMap<String, String>,
    body: Vec<u8>,
}

impl Request {
    fn json(&self) -> Value {
        serde_json::from_slice(&self.body).unwrap_or(Value::Null)
    }

    fn authorization(&self) -> Option<&str> {
        self.headers.get("authorization").map(String::as_str)
    }
}

type Handler =
    Arc<dyn Fn(Request, TcpStream) -> Pin<Box<dyn Future<Output = ()> + Send>> + Send + Sync>;

struct FakeServer {
    dir: PathBuf,
    discovery: PathBuf,
    port: u16,
    requests: Arc<Mutex<Vec<Request>>>,
    accept: JoinHandle<()>,
    children: Arc<Mutex<Vec<JoinHandle<()>>>>,
}

impl Drop for FakeServer {
    fn drop(&mut self) {
        self.accept.abort();
        for child in self.children.lock().unwrap().drain(..) {
            child.abort();
        }
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

impl FakeServer {
    async fn start(handler: Handler, token: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "burrow-control-test-{}",
            uuid::Uuid::new_v4().simple()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700)).unwrap();
        }
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let requests = Arc::new(Mutex::new(Vec::new()));
        let discovery = dir.join(CONTROL_DISCOVERY_FILENAME);
        write_discovery(&discovery, port, token, std::process::id());
        let children: Arc<Mutex<Vec<JoinHandle<()>>>> = Arc::new(Mutex::new(Vec::new()));
        let child_spawner = children.clone();
        let recorded = requests.clone();
        let accept = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let handler = handler.clone();
                let recorded = recorded.clone();
                let child = tokio::spawn(async move {
                    let Some(request) = read_request(&mut stream).await else {
                        return;
                    };
                    recorded.lock().unwrap().push(request.clone());
                    handler(request, stream).await;
                });
                child_spawner.lock().unwrap().push(child);
            }
        });
        Self {
            dir,
            discovery,
            port,
            requests,
            accept,
            children,
        }
    }

    fn client(&self) -> Arc<PiControlClient> {
        Arc::new(PiControlClient::new(self.discovery.clone()).with_timeouts(fast_timeouts()))
    }

    fn write_discovery(&self, token: &str) {
        write_discovery(&self.discovery, self.port, token, std::process::id());
    }
}

fn fast_timeouts() -> ControlTimeouts {
    ControlTimeouts {
        request: Duration::from_millis(500),
        list: Duration::from_millis(300),
        bg_run_stop: Duration::from_millis(300),
        discovery_wait: Duration::from_millis(200),
        discovery_poll: Duration::from_millis(10),
        event_reconnect: Duration::from_millis(80),
        event_discovery: Duration::from_millis(200),
        event_headers: Duration::from_millis(200),
    }
}

fn write_discovery(path: &Path, port: u16, token: &str, pid: u32) {
    #[cfg(unix)]
    use std::os::unix::fs::PermissionsExt;
    let text = json!({
        "version": CONTROL_DISCOVERY_VERSION,
        "port": port,
        "token": token,
        "pid": pid,
    })
    .to_string();
    std::fs::write(path, text).unwrap();
    #[cfg(unix)]
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)).unwrap();
}

async fn read_request(stream: &mut TcpStream) -> Option<Request> {
    let mut buffer = Vec::new();
    let mut temp = [0u8; 4096];
    let header_end;
    loop {
        let read = stream.read(&mut temp).await.ok()?;
        if read == 0 {
            return None;
        }
        buffer.extend_from_slice(&temp[..read]);
        if let Some(pos) = find_subslice(&buffer, b"\r\n\r\n") {
            header_end = pos + 4;
            break;
        }
    }
    let head = String::from_utf8_lossy(&buffer[..header_end]);
    let mut lines = head.split("\r\n");
    let request_line = lines.next()?;
    let mut parts = request_line.split_whitespace();
    let method = parts.next()?.to_string();
    let path = parts.next()?.to_string();
    let mut headers = HashMap::new();
    for line in lines {
        if let Some((name, value)) = line.split_once(':') {
            headers.insert(name.trim().to_ascii_lowercase(), value.trim().to_string());
        }
    }
    let length = headers
        .get("content-length")
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or(0);
    let mut body = buffer[header_end..].to_vec();
    while body.len() < length {
        let read = stream.read(&mut temp).await.ok()?;
        if read == 0 {
            break;
        }
        body.extend_from_slice(&temp[..read]);
    }
    body.truncate(length);
    Some(Request {
        method,
        path,
        headers,
        body,
    })
}

fn find_subslice(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack
        .windows(needle.len())
        .position(|window| window == needle)
}

async fn respond_json(mut stream: TcpStream, status: u16, body: &Value) {
    let text = body.to_string();
    let head = format!(
        "HTTP/1.1 {status} OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        text.len()
    );
    let _ = stream.write_all(head.as_bytes()).await;
    let _ = stream.write_all(text.as_bytes()).await;
    let _ = stream.shutdown().await;
}

async fn respond_raw_json(mut stream: TcpStream, status: u16, body: &str) {
    let head = format!(
        "HTTP/1.1 {status} OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    let _ = stream.write_all(head.as_bytes()).await;
    let _ = stream.write_all(body.as_bytes()).await;
    let _ = stream.shutdown().await;
}

fn json_handler(respond: impl Fn(&Request) -> (u16, Value) + Send + Sync + 'static) -> Handler {
    let respond = Arc::new(respond);
    Arc::new(move |request: Request, stream: TcpStream| {
        let respond = respond.clone();
        Box::pin(async move {
            let (status, body) = respond(&request);
            respond_json(stream, status, &body).await;
        })
    })
}

#[tokio::test]
async fn token_is_required_and_malformed_or_missing_discovery_is_unavailable() {
    let token = "a".repeat(64);
    let expected = format!("Bearer {token}");
    let expected = Arc::new(expected);
    let handler: Handler = {
        let expected = expected.clone();
        Arc::new(move |request: Request, stream: TcpStream| {
            let expected = expected.clone();
            Box::pin(async move {
                if request.authorization() != Some(expected.as_str()) {
                    respond_raw_json(stream, 401, r#"{"error":"Unauthorized"}"#).await;
                    return;
                }
                respond_json(stream, 200, &json!({"ok": true})).await;
            })
        })
    };
    let server = FakeServer::start(handler, &token).await;
    let client =
        Arc::new(PiControlClient::new(server.discovery.clone()).with_timeouts(fast_timeouts()));
    let reply = client
        .request(json!({"op": "ping"}), Duration::from_secs(1))
        .await
        .unwrap();
    assert_eq!(reply["ok"], true);

    // Rotating the token: the daemon re-reads discovery every request.
    server.write_discovery("wrong-token");
    let error = client
        .request(json!({"op": "ping"}), Duration::from_secs(1))
        .await
        .unwrap_err();
    assert!(
        matches!(&error, ControlError::Unavailable(message) if message.contains("rejected the token")),
        "{error:?}"
    );
    server.write_discovery(&token);

    // Missing discovery.
    std::fs::remove_file(&server.discovery).unwrap();
    let error = client
        .request(json!({"op": "ping"}), Duration::from_secs(1))
        .await
        .unwrap_err();
    assert!(error.is_unavailable(), "{error:?}");

    // Malformed JSON and wrong schema both say invalid.
    std::fs::write(&server.discovery, "{").unwrap();
    let error = client
        .request(json!({"op": "ping"}), Duration::from_secs(1))
        .await
        .unwrap_err();
    assert!(
        matches!(&error, ControlError::Unavailable(m) if m.contains("invalid")),
        "{error:?}"
    );
    std::fs::write(
        &server.discovery,
        json!({"version": 2, "port": server.port, "token": token}).to_string(),
    )
    .unwrap();
    let error = client
        .request(json!({"op": "ping"}), Duration::from_secs(1))
        .await
        .unwrap_err();
    assert!(
        matches!(&error, ControlError::Unavailable(m) if m.contains("invalid")),
        "{error:?}"
    );
}

#[tokio::test]
async fn first_request_waits_for_discovery_and_polls() {
    let token = "b".repeat(64);
    let handler = json_handler(|_| (200, json!({"ok": true})));
    let server = FakeServer::start(handler, &token).await;
    std::fs::remove_file(&server.discovery).unwrap();
    let mut timeouts = fast_timeouts();
    timeouts.discovery_wait = Duration::from_millis(400);
    timeouts.discovery_poll = Duration::from_millis(20);
    let client = Arc::new(PiControlClient::new(server.discovery.clone()).with_timeouts(timeouts));
    let discovery = server.discovery.clone();
    let token = token.clone();
    let port = server.port;
    let writer = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(80)).await;
        write_discovery(&discovery, port, &token, std::process::id());
    });
    let started = Instant::now();
    let reply = client
        .request(json!({"op": "ping"}), Duration::from_secs(2))
        .await
        .unwrap();
    writer.await.unwrap();
    assert_eq!(reply["ok"], true);
    assert!(
        started.elapsed() >= Duration::from_millis(70),
        "{:?}",
        started.elapsed()
    );
}

#[tokio::test]
async fn request_timeout_starts_after_discovery() {
    let token = "e".repeat(64);
    let handler: Handler = Arc::new(|_request, stream| {
        Box::pin(async move {
            tokio::time::sleep(Duration::from_millis(200)).await;
            respond_json(stream, 200, &json!({"ok": true})).await;
        })
    });
    let server = FakeServer::start(handler, &token).await;
    std::fs::remove_file(&server.discovery).unwrap();
    let mut timeouts = fast_timeouts();
    timeouts.request = Duration::from_millis(300);
    timeouts.discovery_wait = Duration::from_millis(400);
    timeouts.discovery_poll = Duration::from_millis(10);
    let client = Arc::new(PiControlClient::new(server.discovery.clone()).with_timeouts(timeouts));
    let discovery = server.discovery.clone();
    let port = server.port;
    let writer = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(200)).await;
        write_discovery(&discovery, port, &token, std::process::id());
    });
    let reply = client
        .request(json!({"op": "ping"}), Duration::from_millis(300))
        .await
        .expect("discovery time must not count against the request");
    writer.await.unwrap();
    assert_eq!(reply["ok"], true);
}

#[tokio::test]
async fn discovery_is_reread_each_request_and_token_rotates() {
    let handler = json_handler(|request| {
        let body = request.json();
        (200, json!({"ok": true, "seen": body}))
    });
    let server1 = FakeServer::start(handler.clone(), &"c".repeat(64)).await;
    let server2 = FakeServer::start(handler, &"d".repeat(64)).await;
    let dir = std::env::temp_dir().join(format!(
        "burrow-control-rotate-{}",
        uuid::Uuid::new_v4().simple()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let discovery = dir.join(CONTROL_DISCOVERY_FILENAME);
    write_discovery(
        &discovery,
        server1.port,
        &"c".repeat(64),
        std::process::id(),
    );
    let client = Arc::new(PiControlClient::new(&discovery).with_timeouts(fast_timeouts()));
    client
        .request(json!({"op": "first"}), Duration::from_secs(1))
        .await
        .unwrap();
    assert_eq!(server1.requests.lock().unwrap().len(), 1);

    write_discovery(
        &discovery,
        server2.port,
        &"d".repeat(64),
        std::process::id(),
    );
    client
        .request(json!({"op": "second"}), Duration::from_secs(1))
        .await
        .unwrap();
    assert_eq!(server1.requests.lock().unwrap().len(), 1);
    assert_eq!(server2.requests.lock().unwrap().len(), 1);
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn socket_errors_and_timeouts_map_to_unavailable() {
    // A closed port.
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let port = listener.local_addr().unwrap().port();
    drop(listener);
    let dir = std::env::temp_dir().join(format!(
        "burrow-control-dead-{}",
        uuid::Uuid::new_v4().simple()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let discovery = dir.join(CONTROL_DISCOVERY_FILENAME);
    write_discovery(&discovery, port, "token", std::process::id());
    let client = Arc::new(PiControlClient::new(&discovery).with_timeouts(fast_timeouts()));
    let error = client
        .request(json!({"op": "x"}), Duration::from_millis(200))
        .await
        .unwrap_err();
    assert!(error.is_unavailable(), "{error:?}");

    // A server that accepts and never answers.
    let handler: Handler = Arc::new(|_request, stream| {
        Box::pin(async move {
            tokio::time::sleep(Duration::from_secs(2)).await;
            drop(stream);
        })
    });
    let server = FakeServer::start(handler, "token").await;
    let client = server.client();
    let started = Instant::now();
    let error = client
        .request(json!({"op": "x"}), Duration::from_millis(80))
        .await
        .unwrap_err();
    assert!(
        matches!(&error, ControlError::Unavailable(m) if m.contains("timed out")),
        "{error:?}"
    );
    assert!(started.elapsed() < Duration::from_secs(1));

    // A server that accepts and closes without a response.
    let handler: Handler = Arc::new(|_request, stream| {
        Box::pin(async move {
            drop(stream);
        })
    });
    let server = FakeServer::start(handler, "token").await;
    let client = server.client();
    let error = client
        .request(json!({"op": "x"}), Duration::from_millis(500))
        .await
        .unwrap_err();
    assert!(error.is_unavailable(), "{error:?}");
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn non_2xx_json_error_propagates_and_bad_responses_are_unavailable() {
    let status = Arc::new(Mutex::new(500u16));
    let body = Arc::new(Mutex::new(r#"{"error":"provider exploded"}"#.to_string()));
    let handler: Handler = {
        let status = status.clone();
        let body = body.clone();
        Arc::new(move |_request, stream| {
            let status = status.clone();
            let body = body.clone();
            Box::pin(async move {
                let status = *status.lock().unwrap();
                let body = body.lock().unwrap().clone();
                respond_raw_json(stream, status, &body).await;
            })
        })
    };
    let server = FakeServer::start(handler, "token").await;
    let client = server.client();
    let error = client
        .request(json!({"op": "x"}), Duration::from_secs(1))
        .await
        .unwrap_err();
    assert_eq!(
        error,
        ControlError::Request {
            status: 500,
            message: "provider exploded".into()
        }
    );
    // The higher-level action propagates the sentence without inventing a refusal code.
    match client
        .control_subagent(SubagentControlAction::Stop, "run-1")
        .await
    {
        burrow_provider::SubagentControlOutcome::Refused { code, reason, .. } => {
            assert_eq!(code, None);
            assert_eq!(reason, "provider exploded");
        }
        other => panic!("{other:?}"),
    }

    *status.lock().unwrap() = 500;
    *body.lock().unwrap() = "not json".into();
    let error = client
        .request(json!({"op": "x"}), Duration::from_secs(1))
        .await
        .unwrap_err();
    assert_eq!(
        error,
        ControlError::Request {
            status: 500,
            message: "Pi control request failed with status 500".into()
        }
    );

    *status.lock().unwrap() = 403;
    *body.lock().unwrap() = r#"{"error":"Forbidden"}"#.into();
    let error = client
        .request(json!({"op": "x"}), Duration::from_secs(1))
        .await
        .unwrap_err();
    assert!(
        matches!(&error, ControlError::Unavailable(m) if m.contains("rejected the token")),
        "{error:?}"
    );

    *status.lock().unwrap() = 200;
    *body.lock().unwrap() = "<html>no</html>".into();
    let error = client
        .request(json!({"op": "x"}), Duration::from_secs(1))
        .await
        .unwrap_err();
    assert!(
        matches!(&error, ControlError::Unavailable(m) if m.contains("not JSON")),
        "{error:?}"
    );

    *status.lock().unwrap() = 200;
    *body.lock().unwrap() = format!("{{\"pad\":\"{}\"}}", "x".repeat(4 * 1024 * 1024));
    let error = client
        .request(json!({"op": "x"}), Duration::from_secs(1))
        .await
        .unwrap_err();
    assert!(
        matches!(&error, ControlError::Unavailable(m) if m.contains("too large")),
        "{error:?}"
    );
}

#[tokio::test]
async fn malformed_http_responses_map_to_no_control_channel() {
    let raw = Arc::new(Mutex::new(String::new()));
    let handler: Handler = {
        let raw = raw.clone();
        Arc::new(move |_request, mut stream: TcpStream| {
            let raw = raw.clone();
            Box::pin(async move {
                let raw = raw.lock().unwrap().clone();
                let _ = stream.write_all(raw.as_bytes()).await;
                let _ = stream.shutdown().await;
            })
        })
    };
    let server = FakeServer::start(handler, "token").await;
    let client = server.client();
    let long_header = format!("HTTP/1.1 200 OK\r\nX: {}\r\n\r\n{{}}", "a".repeat(9000));
    let responses = [
        ("garbage\r\n\r\n".to_string(), "no HTTP status"),
        (
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n".to_string(),
            "inside its headers",
        ),
        (
            "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\nnot-hex\r\n".to_string(),
            "bad chunk size",
        ),
        (long_header, "too long"),
    ];

    for (response, expected) in responses {
        *raw.lock().unwrap() = response;
        let error = client
            .request(json!({"op": "x"}), Duration::from_secs(1))
            .await
            .unwrap_err();
        assert!(
            matches!(&error, ControlError::Unavailable(message) if message.contains(expected)),
            "{expected}: {error:?}"
        );
        let list = client.list_subagent_controls().await.unwrap_err();
        assert!(
            matches!(&list, ControlError::Unavailable(message) if message.contains("Pi control endpoint is unavailable")),
            "{expected}: {list:?}"
        );
        match client
            .control_subagent(SubagentControlAction::Stop, "run-1")
            .await
        {
            burrow_provider::SubagentControlOutcome::Refused { code, reason, .. } => {
                assert_eq!(code.as_deref(), Some("no_control_channel"), "{expected}");
                assert!(
                    reason.contains("Pi control endpoint is unavailable"),
                    "{expected}: {reason}"
                );
            }
            other => panic!("{expected}: {other:?}"),
        }
    }
}

#[tokio::test]
async fn control_replies_filter_entries_and_propagate_refusals() {
    let handler = json_handler(|request| {
        let body = request.json();
        match (body["op"].as_str(), body["action"].as_str()) {
            (Some("subagent_control"), Some("list")) => (
                200,
                json!({"ok": true, "runs": [
                    {"id": "run-1", "status": "running", "capabilities": ["stop", "background"]},
                    {"id": "run-2", "status": "completed", "capabilities": []},
                    {"id": "bad", "status": "weird"},
                    {"status": "running"},
                ]}),
            ),
            (Some("subagent_control"), Some("stop")) => (
                200,
                json!({"ok": true, "id": "run-1", "status": "canceled"}),
            ),
            (Some("subagent_control"), Some("background")) => {
                if body["id"] == "run-unsupported" {
                    (
                        200,
                        json!({"ok": false, "id": "run-unsupported", "code": "unsupported_version",
                               "reason": "Pi subagent control does not support protocol version 2"}),
                    )
                } else {
                    (
                        200,
                        json!({"ok": false, "id": body["id"], "code": "something_else",
                               "reason": "run-1 already finished — nothing to background"}),
                    )
                }
            }
            _ => (
                200,
                json!({"ok": false, "reason": "Unknown control operation"}),
            ),
        }
    });
    let server = FakeServer::start(handler, "token").await;
    let client = server.client();
    let entries = client.list_subagent_controls().await.unwrap();
    assert_eq!(entries.len(), 2);
    assert_eq!(entries[0].id, "run-1");
    assert_eq!(entries[0].capabilities, vec!["stop", "background"]);
    assert_eq!(entries[1].status.as_str(), "completed");

    match client
        .control_subagent(SubagentControlAction::Stop, "run-1")
        .await
    {
        burrow_provider::SubagentControlOutcome::Ok { id, status } => {
            assert_eq!(id, "run-1");
            assert_eq!(status.as_str(), "canceled");
        }
        other => panic!("{other:?}"),
    }
    match client
        .control_subagent(SubagentControlAction::Background, "run-1")
        .await
    {
        burrow_provider::SubagentControlOutcome::Refused { code, reason, .. } => {
            assert_eq!(code, None);
            assert_eq!(reason, "run-1 already finished — nothing to background");
        }
        other => panic!("{other:?}"),
    }
    match client
        .control_subagent(SubagentControlAction::Background, "run-unsupported")
        .await
    {
        burrow_provider::SubagentControlOutcome::Refused { code, reason, .. } => {
            assert_eq!(code.as_deref(), Some("unsupported_version"));
            assert!(reason.contains("protocol version 2"));
        }
        other => panic!("{other:?}"),
    }

    // Missing discovery: list errors with the channel sentence, control refuses
    // with no_control_channel.
    std::fs::remove_file(&server.discovery).unwrap();
    let error = client.list_subagent_controls().await.unwrap_err();
    assert!(
        matches!(&error, ControlError::Unavailable(message) if message.contains("Pi control endpoint is unavailable")),
        "{error:?}"
    );
    match client
        .control_subagent(SubagentControlAction::Background, "run-2")
        .await
    {
        burrow_provider::SubagentControlOutcome::Refused { code, reason, .. } => {
            assert_eq!(code.as_deref(), Some("no_control_channel"));
            assert!(reason.contains("Pi control endpoint is unavailable"));
        }
        other => panic!("{other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_requests_are_independent() {
    let handler: Handler = Arc::new(|request: Request, stream: TcpStream| {
        Box::pin(async move {
            let body = request.json();
            let id = body["id"].as_u64().unwrap_or(0);
            let delay = (8 - id % 8) * 5;
            tokio::time::sleep(Duration::from_millis(delay)).await;
            respond_json(
                stream,
                200,
                &json!({"ok": true, "id": id, "token": body["token"]}),
            )
            .await;
        })
    });
    let server = FakeServer::start(handler, "token").await;
    let client = server.client();
    let mut tasks = Vec::new();
    for id in 0..8 {
        let client = client.clone();
        tasks.push(tokio::spawn(async move {
            let reply = client
                .request(
                    json!({"op": "echo", "id": id, "token": format!("t{id}")}),
                    Duration::from_secs(2),
                )
                .await
                .unwrap();
            assert_eq!(reply["id"], id);
            assert_eq!(reply["token"], format!("t{id}"));
        }));
    }
    for task in tasks {
        tokio::time::timeout(WAIT, task).await.unwrap().unwrap();
    }
    assert_eq!(server.requests.lock().unwrap().len(), 8);
}

async fn write_chunk(stream: &mut TcpStream, text: &str) {
    let chunk = format!("{:x}\r\n{}\r\n", text.len(), text);
    let _ = stream.write_all(chunk.as_bytes()).await;
    let _ = stream.flush().await;
}

#[tokio::test]
async fn event_stream_reconnects_and_skips_malformed_lines() {
    let connections = Arc::new(AtomicUsize::new(0));
    let handler: Handler = {
        let connections = connections.clone();
        Arc::new(move |request: Request, mut stream: TcpStream| {
            let connections = connections.clone();
            Box::pin(async move {
                if request.method != "GET" || request.path != CONTROL_EVENTS_PATH {
                    respond_raw_json(stream, 404, r#"{"error":"Not Found"}"#).await;
                    return;
                }
                if request.authorization() != Some("Bearer token") {
                    respond_raw_json(stream, 401, r#"{"error":"Unauthorized"}"#).await;
                    return;
                }
                let number = connections.fetch_add(1, Ordering::SeqCst) + 1;
                let head = "HTTP/1.1 200 OK\r\nContent-Type: application/x-ndjson\r\nTransfer-Encoding: chunked\r\nConnection: keep-alive\r\n\r\n";
                let _ = stream.write_all(head.as_bytes()).await;
                if number == 1 {
                    write_chunk(
                        &mut stream,
                        "not json\n\n{\"type\":\"background_work\",\"items\":[{\"status\":\"running\"}]}\n",
                    )
                    .await;
                    // Drop the connection without the terminal chunk: reconnect.
                } else if number == 2 {
                    write_chunk(&mut stream, "{\"type\":\"steer_released\",\"id\":\"m1\"}\n").await;
                    tokio::time::sleep(Duration::from_secs(2)).await;
                } else {
                    tokio::time::sleep(Duration::from_secs(2)).await;
                }
            })
        })
    };
    let server = FakeServer::start(handler, "token").await;
    let client = server.client();
    let (mut events, handle) = client.subscribe_events();
    let first = tokio::time::timeout(WAIT, events.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(first["type"], "background_work");
    assert_eq!(
        BridgeEvent::parse(&first),
        BridgeEvent::BackgroundWork {
            items: vec![json!({"status":"running"})]
        }
    );
    let second = tokio::time::timeout(WAIT, events.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(second["type"], "steer_released");
    assert_eq!(second["id"], "m1");
    assert_eq!(
        BridgeEvent::parse(&second),
        BridgeEvent::SteerReleased { id: "m1".into() }
    );
    assert!(connections.load(Ordering::SeqCst) >= 2);
    client.close();
    let closed = tokio::time::timeout(WAIT, events.recv()).await.unwrap();
    assert!(closed.is_none());
    let _ = tokio::time::timeout(WAIT, handle).await;
}

#[tokio::test]
async fn event_stream_header_timeout_reconnects() {
    let connections = Arc::new(AtomicUsize::new(0));
    let handler: Handler = {
        let connections = connections.clone();
        Arc::new(move |request: Request, mut stream: TcpStream| {
            let connections = connections.clone();
            Box::pin(async move {
                if request.method != "GET" || request.path != CONTROL_EVENTS_PATH {
                    respond_raw_json(stream, 404, r#"{"error":"Not Found"}"#).await;
                    return;
                }
                let number = connections.fetch_add(1, Ordering::SeqCst) + 1;
                if number == 1 {
                    tokio::time::sleep(Duration::from_secs(2)).await;
                    return;
                }
                let head = "HTTP/1.1 200 OK\r\nContent-Type: application/x-ndjson\r\nTransfer-Encoding: chunked\r\nConnection: keep-alive\r\n\r\n";
                let _ = stream.write_all(head.as_bytes()).await;
                write_chunk(&mut stream, "{\"type\":\"steer_released\",\"id\":\"m1\"}\n").await;
                tokio::time::sleep(Duration::from_secs(2)).await;
            })
        })
    };
    let server = FakeServer::start(handler, "token").await;
    let mut timeouts = fast_timeouts();
    timeouts.event_headers = Duration::from_millis(100);
    timeouts.event_reconnect = Duration::from_millis(50);
    let client = Arc::new(PiControlClient::new(server.discovery.clone()).with_timeouts(timeouts));
    let (mut events, handle) = client.subscribe_events();
    let event = tokio::time::timeout(WAIT, events.recv())
        .await
        .expect("event in time")
        .expect("event");
    assert_eq!(event["type"], "steer_released");
    assert!(connections.load(Ordering::SeqCst) >= 2);
    client.close();
    let _ = tokio::time::timeout(WAIT, handle).await;
}

#[tokio::test]
async fn closing_the_client_cancels_pending_requests() {
    let handler: Handler = Arc::new(|_request, stream| {
        Box::pin(async move {
            tokio::time::sleep(Duration::from_secs(5)).await;
            drop(stream);
        })
    });
    let server = FakeServer::start(handler, "token").await;
    let client = server.client();
    let waiting = {
        let client = client.clone();
        tokio::spawn(async move {
            client
                .request(json!({"op": "hang"}), Duration::from_secs(10))
                .await
        })
    };
    tokio::time::sleep(Duration::from_millis(50)).await;
    client.close();
    let result = tokio::time::timeout(WAIT, waiting).await.unwrap().unwrap();
    let error = result.unwrap_err();
    assert!(
        matches!(&error, ControlError::Unavailable(message) if message.contains("closed")),
        "{error:?}"
    );
}

#[test]
fn bridge_event_parses_submitted_user_entry_steer_id() {
    let inside = serde_json::json!({
        "type": "submitted_user_entry",
        "entry": {"id": "e1", "text": "hello", "steerId": "m1"}
    });
    assert_eq!(
        BridgeEvent::parse(&inside),
        BridgeEvent::SubmittedUserEntry {
            entry: serde_json::json!({"id": "e1", "text": "hello", "steerId": "m1"})
        }
    );
    let outside = serde_json::json!({
        "type": "submitted_user_entry",
        "entry": {"id": "e2", "text": "hello"},
        "steerId": "m2"
    });
    assert_eq!(
        BridgeEvent::parse(&outside),
        BridgeEvent::SubmittedUserEntry {
            entry: serde_json::json!({"id": "e2", "text": "hello", "steerId": "m2"})
        }
    );
}

#[tokio::test]
async fn steering_ops_send_the_pi_control_payloads() {
    let handler = json_handler(|request| {
        let body = request.json();
        match body["op"].as_str() {
            Some("steer_queue") => (200, json!({"queued": true})),
            Some("steer_withdraw") => (200, json!({"withdrawn": true})),
            Some("steer_clear") => (200, json!({"cleared": true})),
            _ => (200, json!({"ok": false})),
        }
    });
    let server = FakeServer::start(handler, "token").await;
    let client = server.client();
    let images = [burrow_provider::Image {
        data: "aGk=".into(),
        mime_type: "image/png".into(),
    }];
    assert!(client.steer_queue("m1", "hello", &images).await.unwrap());
    assert!(client.steer_withdraw("m1").await.unwrap());
    assert!(client.steer_clear().await.unwrap());
    let recorded = server.requests.lock().unwrap().clone();
    assert_eq!(recorded.len(), 3);
    assert_eq!(
        recorded[0].json(),
        json!({"op": "steer_queue", "id": "m1", "text": "hello",
               "images": [{"type": "image", "data": "aGk=", "mimeType": "image/png"}]})
    );
    assert_eq!(
        recorded[1].json(),
        json!({"op": "steer_withdraw", "id": "m1"})
    );
    assert_eq!(recorded[2].json(), json!({"op": "steer_clear"}));
    let _ = CONTROL_HTTP_PATH;
}

#[test]
fn default_timeouts_match_paseo() {
    let timeouts = ControlTimeouts::default();
    assert_eq!(timeouts.request, Duration::from_secs(30));
    assert_eq!(timeouts.list, Duration::from_secs(2));
    assert_eq!(timeouts.bg_run_stop, Duration::from_secs(15));
    assert_eq!(timeouts.event_reconnect, Duration::from_millis(1000));
    assert_eq!(timeouts.discovery_wait, Duration::from_millis(500));
    assert_eq!(timeouts.discovery_poll, Duration::from_millis(20));
}

#[tokio::test]
async fn steering_ops_report_refusals_and_request_errors() {
    let status = Arc::new(Mutex::new(200u16));
    let body = Arc::new(Mutex::new(json!({"queued": false}).to_string()));
    let handler: Handler = {
        let status = status.clone();
        let body = body.clone();
        Arc::new(move |_request: Request, stream: TcpStream| {
            let status = status.clone();
            let body = body.clone();
            Box::pin(async move {
                let status = *status.lock().unwrap();
                let body = body.lock().unwrap().clone();
                respond_raw_json(stream, status, &body).await;
            })
        })
    };
    let server = FakeServer::start(handler, "token").await;
    let client = server.client();

    assert!(!client.steer_queue("m1", "hello", &[]).await.unwrap());
    *body.lock().unwrap() = json!({"withdrawn": false}).to_string();
    assert!(!client.steer_withdraw("m1").await.unwrap());
    *body.lock().unwrap() = json!({"ok": true}).to_string();
    assert!(client.steer_queue("m1", "hello", &[]).await.is_err());
    assert!(client.steer_withdraw("m1").await.is_err());
    assert!(client.steer_clear().await.is_err());
    *body.lock().unwrap() = json!({"cleared": true}).to_string();
    assert!(client.steer_clear().await.unwrap());

    *status.lock().unwrap() = 500;
    *body.lock().unwrap() = json!({"error": "bridge exploded"}).to_string();
    let error = client.steer_queue("m1", "hello", &[]).await.unwrap_err();
    assert_eq!(
        error,
        ControlError::Request {
            status: 500,
            message: "bridge exploded".into()
        }
    );
    let error = client.steer_withdraw("m1").await.unwrap_err();
    assert!(matches!(
        &error,
        ControlError::Request { message, .. } if message == "bridge exploded"
    ));
}
