//! `burrow sandbox` and the direct-invocation guard.

use std::path::{Path, PathBuf};
use std::process::{Command, Output};

fn root(name: &str) -> PathBuf {
    let exe = std::env::current_exe().unwrap();
    let base = exe.parent().unwrap();
    let dir = base
        .join("sandbox-cli-tests")
        .join(format!("{name}-{}", uuid::Uuid::new_v4().simple()));
    std::fs::create_dir_all(dir.join(".config/paseo")).unwrap();
    std::fs::canonicalize(dir).unwrap()
}

fn burrow(root: &Path, args: &[&str]) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_burrow"));
    command
        .args(args)
        .env("HOME", root)
        .env("XDG_CONFIG_HOME", root.join(".config"))
        .env("BURROW_HOME", root.join("state"))
        .env("PASEO_HOME", root.join("paseo"))
        .env_remove("PASEO_SANDBOX")
        .env_remove("PASEO_SANDBOX_HASH")
        .env_remove("PASEO_PS_HELPER")
        .env_remove("PASEO_HOST")
        .env_remove("PASEO_AGENT_ID")
        .env_remove("VISUAL")
        .env_remove("EDITOR");
    command
}

fn out(mut command: Command) -> Output {
    command.output().expect("run burrow")
}

#[test]
fn show_reports_missing_config_and_a_configured_profile() {
    let dir = root("show");
    let o = out(burrow(&dir, &["sandbox", "show"]));
    assert!(o.status.success(), "{}", String::from_utf8_lossy(&o.stderr));
    let text = String::from_utf8_lossy(&o.stdout);
    assert!(text.contains("(missing: the sandbox is off)"), "{text}");
    assert!(text.contains("running: off"), "{text}");
    assert!(text.contains("configured: off"), "{text}");

    std::fs::write(
        dir.join(".config/paseo/sandbox.json"),
        r#"{"enabled": true, "write": ["~/code"]}"#,
    )
    .unwrap();
    let o = out(burrow(&dir, &["sandbox", "show", "--json"]));
    assert!(o.status.success(), "{}", String::from_utf8_lossy(&o.stderr));
    let data: serde_json::Value = serde_json::from_slice(&o.stdout).unwrap();
    assert_eq!(data["exists"], true);
    assert_eq!(data["running"], "off");
    assert!(
        data["configured"]
            .as_str()
            .unwrap()
            .starts_with("seatbelt (")
    );
    assert!(!data["restartRequired"].as_bool().unwrap_or(false));
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn show_reports_an_unreadable_or_invalid_config_as_invalid_not_missing() {
    let dir = root("show-invalid");
    let file = dir.join(".config/paseo/sandbox.json");
    std::fs::write(&file, "{ nope").unwrap();
    let o = out(burrow(&dir, &["sandbox", "show", "--json"]));
    assert!(o.status.success(), "{}", String::from_utf8_lossy(&o.stderr));
    let data: serde_json::Value = serde_json::from_slice(&o.stdout).unwrap();
    assert_eq!(data["exists"], true, "{data}");
    assert!(data["config"].is_null(), "{data}");
    assert!(
        data["configured"].as_str().unwrap().starts_with("invalid:"),
        "{data}"
    );
    let o = out(burrow(&dir, &["sandbox", "show"]));
    let text = String::from_utf8_lossy(&o.stdout);
    assert!(!text.contains("missing"), "{text}");
    assert!(text.contains("configured: invalid:"), "{text}");

    // Invalid UTF-8 cannot be read as a string; the file still exists.
    std::fs::write(&file, [0xff, 0xfe]).unwrap();
    let o = out(burrow(&dir, &["sandbox", "show", "--json"]));
    assert!(o.status.success(), "{}", String::from_utf8_lossy(&o.stderr));
    let data: serde_json::Value = serde_json::from_slice(&o.stdout).unwrap();
    assert_eq!(data["exists"], true, "{data}");
    assert!(
        data["configured"].as_str().unwrap().starts_with("invalid:"),
        "{data}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn edit_writes_the_template_and_refuses_inside_the_sandbox() {
    let dir = root("edit");
    let mut cmd = burrow(&dir, &["sandbox", "edit"]);
    cmd.env("EDITOR", "true");
    let o = out(cmd);
    assert!(o.status.success(), "{}", String::from_utf8_lossy(&o.stderr));
    let text = String::from_utf8_lossy(&o.stdout);
    assert!(
        text.contains("Saved") && text.contains("enabled: false"),
        "{text}"
    );
    let config: serde_json::Value = serde_json::from_str(
        &std::fs::read_to_string(dir.join(".config/paseo/sandbox.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(config["enabled"], false);
    assert_eq!(config["allowKeychain"], true);

    let mut cmd = burrow(&dir, &["sandbox", "edit"]);
    cmd.env("PASEO_SANDBOX", "seatbelt").env("EDITOR", "true");
    let o = out(cmd);
    assert!(!o.status.success());
    let err = String::from_utf8_lossy(&o.stderr);
    assert!(err.contains("inside the sandbox"), "{err}");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn exec_without_sandbox_runs_the_daemon_arguments_directly() {
    let dir = root("exec-off");
    let o = out(burrow(&dir, &["sandbox", "exec", "--", "--version"]));
    assert!(o.status.success(), "{}", String::from_utf8_lossy(&o.stderr));
    let text = String::from_utf8_lossy(&o.stdout);
    assert!(text.starts_with("burrow "), "{text}");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn direct_invocation_refuses_when_the_config_enables_the_sandbox() {
    let dir = root("guard");
    std::fs::write(
        dir.join(".config/paseo/sandbox.json"),
        r#"{"enabled": true}"#,
    )
    .unwrap();
    let o = out(burrow(
        &dir,
        &[
            "--listen",
            "127.0.0.1:0",
            "--no-claude",
            "--no-codex",
            "--no-agy",
            "--no-pi",
            "--no-cursor",
            "--no-opencode",
            "--no-gemini",
            "--no-paseo-lock",
            "--no-push",
            "--echo-provider",
        ],
    ));
    assert!(!o.status.success());
    let err = String::from_utf8_lossy(&o.stderr);
    #[cfg(target_os = "macos")]
    assert!(err.contains("burrow sandbox exec"), "{err}");
    #[cfg(not(target_os = "macos"))]
    assert!(err.contains("SANDBOX_UNAVAILABLE"), "{err}");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn invalid_config_is_a_hard_error() {
    let dir = root("invalid");
    std::fs::write(dir.join(".config/paseo/sandbox.json"), "{ nope").unwrap();
    let o = out(burrow(&dir, &["sandbox", "exec", "--", "--version"]));
    assert!(!o.status.success());
    let err = String::from_utf8_lossy(&o.stderr);
    assert!(err.contains("SANDBOX_CONFIG_INVALID"), "{err}");
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn server_info_and_daemon_status_carry_commit_and_sandbox() {
    use futures_util::{SinkExt, StreamExt};
    use serde_json::{Value, json};
    use std::time::Duration;
    use tokio::net::TcpStream;
    use tokio::time::{Instant, sleep, timeout};
    use tokio_tungstenite::tungstenite::Message;
    use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async};

    type Ws = WebSocketStream<MaybeTlsStream<TcpStream>>;
    let dir = root("status-wire");
    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let mut cmd = burrow(
        &dir,
        &[
            "--home",
            &dir.join("state").to_string_lossy(),
            "--listen",
            &format!("127.0.0.1:{port}"),
            "--no-claude",
            "--no-codex",
            "--no-agy",
            "--no-pi",
            "--no-cursor",
            "--no-opencode",
            "--no-gemini",
            "--no-paseo-lock",
            "--no-push",
            "--echo-provider",
        ],
    );
    cmd.stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null());
    let mut child = cmd.spawn().expect("start burrow");
    let url = format!("ws://127.0.0.1:{port}/ws");
    let deadline = Instant::now() + Duration::from_secs(15);
    let mut ws: Ws = loop {
        assert!(child.try_wait().unwrap().is_none(), "burrow exited");
        match connect_async(url.as_str()).await {
            Ok((ws, _)) => break ws,
            Err(_) if Instant::now() < deadline => sleep(Duration::from_millis(50)).await,
            Err(err) => panic!("connect to {url}: {err}"),
        }
    };
    let hello = json!({"type":"hello","clientId":"cid_sandbox","clientType":"cli",
        "protocolVersion":1,"appVersion":"sandbox-test","capabilities":{}});
    ws.send(Message::text(hello.to_string())).await.unwrap();
    let next = async |ws: &mut Ws| -> Value {
        loop {
            let frame = timeout(Duration::from_secs(10), ws.next())
                .await
                .expect("frame in time")
                .expect("open")
                .expect("ok");
            if let Message::Text(text) = frame {
                return serde_json::from_str(text.as_str()).expect("json");
            }
        }
    };
    let info = next(&mut ws).await;
    let payload = &info["message"]["payload"];
    assert_eq!(payload["status"], "server_info");
    assert_eq!(payload["features"]["sandboxStatus"], true);
    assert_eq!(payload["commit"], env!("BURROW_COMMIT"));

    let request = json!({"type":"session","message":{
        "type":"daemon.get_status.request","requestId":"s1"}});
    ws.send(Message::text(request.to_string())).await.unwrap();
    let status = loop {
        let frame = next(&mut ws).await;
        if frame["message"]["payload"]["requestId"] == "s1" {
            break frame["message"]["payload"].clone();
        }
    };
    assert_eq!(status["commit"], env!("BURROW_COMMIT"));
    assert_eq!(status["sandbox"]["mode"], "off");
    assert!(status["sandbox"]["hash"].is_null());
    assert_eq!(status["sandbox"]["configError"], Value::Null);
    assert_eq!(status["sandbox"]["restartRequired"], false);
    assert_eq!(status["sandbox"]["config"]["enabled"], false);
    assert!(
        status["sandbox"]["configFile"]
            .as_str()
            .unwrap()
            .ends_with("/paseo/sandbox.json"),
        "{status}"
    );
    let _ = ws.close(None).await;
    let _ = child.kill();
    let _ = child.wait();
    let _ = std::fs::remove_dir_all(&dir);
}

fn unused_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn daemon_args(port: u16) -> Vec<String> {
    vec![
        "--listen".into(),
        format!("127.0.0.1:{port}"),
        "--no-claude".into(),
        "--no-codex".into(),
        "--no-agy".into(),
        "--no-pi".into(),
        "--no-cursor".into(),
        "--no-opencode".into(),
        "--no-gemini".into(),
        "--no-paseo-lock".into(),
        "--no-push".into(),
        "--echo-provider".into(),
    ]
}

#[test]
fn show_reads_a_custom_homes_lock_without_paseo_lock() {
    use std::time::{Duration, Instant};

    let dir = root("show-custom-home");
    let state = dir.join("state");
    let port = unused_port();
    let mut args = vec!["--home".to_string(), state.to_string_lossy().into_owned()];
    args.extend(daemon_args(port));
    let arg_refs: Vec<&str> = args.iter().map(String::as_str).collect();
    let mut cmd = burrow(&dir, &arg_refs);
    cmd.env("PASEO_SANDBOX", "seatbelt")
        .env("PASEO_SANDBOX_HASH", "customhome")
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null());
    let mut child = cmd.spawn().expect("start burrow");
    let lock = state.join("burrow.pid");
    let deadline = Instant::now() + Duration::from_secs(15);
    while !lock.is_file() {
        assert!(
            child.try_wait().unwrap().is_none(),
            "burrow exited before writing its lock"
        );
        assert!(Instant::now() < deadline, "no burrow.pid in {state:?}");
        std::thread::sleep(Duration::from_millis(25));
    }
    let mut show = burrow(
        &dir,
        &[
            "--home",
            &state.to_string_lossy(),
            "sandbox",
            "show",
            "--json",
        ],
    );
    show.env_remove("BURROW_HOME");
    let o = out(show);
    assert!(o.status.success(), "{}", String::from_utf8_lossy(&o.stderr));
    let data: serde_json::Value = serde_json::from_slice(&o.stdout).unwrap();
    assert_eq!(data["running"], "seatbelt (customhome)", "{data}");
    let _ = child.kill();
    let _ = child.wait();
    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(target_os = "macos")]
fn real_sandbox_ready(test: &str) -> bool {
    use std::io::Write as _;
    if std::env::var_os("PASEO_SANDBOX").is_some_and(|v| !v.is_empty()) {
        let _ = writeln!(
            std::io::stderr(),
            "SKIP {test}: real sandbox-exec tests cannot run inside a Paseo sandbox (PASEO_SANDBOX is set)"
        );
        if std::env::var_os("BURROW_REQUIRE_REAL_SANDBOX").is_some_and(|v| !v.is_empty()) {
            panic!("{test} requires a real sandbox-exec but PASEO_SANDBOX is set");
        }
        return false;
    }
    let status = Command::new("/usr/bin/sandbox-exec")
        .args(["-p", "(version 1)(allow default)", "/usr/bin/true"])
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status();
    match status {
        Ok(status) if status.success() => true,
        other => panic!("{test}: unsandboxed macOS cannot run /usr/bin/sandbox-exec: {other:?}"),
    }
}

#[cfg(target_os = "macos")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn real_sandbox_daemon_starts_with_temp_burrow_home_and_worktrees_root() {
    use futures_util::{SinkExt, StreamExt};
    use serde_json::{Value, json};
    use std::time::Duration;
    use tokio::net::TcpStream;
    use tokio::time::{Instant, sleep, timeout};
    use tokio_tungstenite::tungstenite::Message;
    use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async};

    type Ws = WebSocketStream<MaybeTlsStream<TcpStream>>;
    let test_name = "real_sandbox_daemon_starts_with_temp_burrow_home_and_worktrees_root";
    if !real_sandbox_ready(test_name) {
        return;
    }
    let dir = root("real-daemon");
    std::fs::write(
        dir.join(".config/paseo/sandbox.json"),
        r#"{"enabled": true}"#,
    )
    .unwrap();
    let state = dir.join("state");
    let worktrees = dir.join("worktrees");
    let port = unused_port();
    let log_path = dir.join("daemon.log");
    let daemon = daemon_args(port);
    let mut args: Vec<String> = vec![
        "sandbox".into(),
        "exec".into(),
        "--".into(),
        "--worktrees-root".into(),
        worktrees.to_string_lossy().into_owned(),
    ];
    args.extend(daemon);
    let arg_refs: Vec<&str> = args.iter().map(String::as_str).collect();
    let mut cmd = burrow(&dir, &arg_refs);
    let log = std::fs::File::create(&log_path).unwrap();
    cmd.stdin(std::process::Stdio::null())
        .stdout(log.try_clone().unwrap())
        .stderr(log);
    let mut child = cmd.spawn().expect("start burrow sandbox exec");
    let url = format!("ws://127.0.0.1:{port}/ws");
    let deadline = Instant::now() + Duration::from_secs(20);
    let mut ws: Ws = loop {
        if let Some(status) = child.try_wait().unwrap() {
            let log = std::fs::read_to_string(&log_path).unwrap_or_default();
            panic!("sandboxed daemon exited early ({status}):\n{log}");
        }
        match connect_async(url.as_str()).await {
            Ok((ws, _)) => break ws,
            Err(_) if Instant::now() < deadline => sleep(Duration::from_millis(50)).await,
            Err(err) => {
                let log = std::fs::read_to_string(&log_path).unwrap_or_default();
                panic!("connect to {url}: {err}\n{log}");
            }
        }
    };
    let hello = json!({"type":"hello","clientId":"cid_real_sandbox","clientType":"cli",
        "protocolVersion":1,"appVersion":"sandbox-test","capabilities":{}});
    ws.send(Message::text(hello.to_string())).await.unwrap();
    let next = async |ws: &mut Ws| -> Value {
        loop {
            let frame = timeout(Duration::from_secs(10), ws.next())
                .await
                .expect("frame in time")
                .expect("open")
                .expect("ok");
            if let Message::Text(text) = frame {
                return serde_json::from_str(text.as_str()).expect("json");
            }
        }
    };
    let info = next(&mut ws).await;
    assert_eq!(info["message"]["payload"]["status"], "server_info");
    let request = json!({"type":"session","message":{
        "type":"daemon.get_status.request","requestId":"s1"}});
    ws.send(Message::text(request.to_string())).await.unwrap();
    let status = loop {
        let frame = next(&mut ws).await;
        if frame["message"]["payload"]["requestId"] == "s1" {
            break frame["message"]["payload"].clone();
        }
    };
    assert_eq!(status["sandbox"]["mode"], "seatbelt", "{status}");
    assert_eq!(status["sandbox"]["config"]["enabled"], true, "{status}");
    assert_eq!(status["sandbox"]["restartRequired"], false, "{status}");
    assert!(status["sandbox"]["hash"].is_string(), "{status}");
    for name in ["server-id", "burrow.pid"] {
        assert!(
            state.join(name).is_file(),
            "daemon did not write {name} to its BURROW_HOME"
        );
    }

    let mut show = burrow(
        &dir,
        &[
            "--home",
            &state.to_string_lossy(),
            "sandbox",
            "show",
            "--json",
        ],
    );
    show.env_remove("BURROW_HOME");
    let o = out(show);
    assert!(o.status.success(), "{}", String::from_utf8_lossy(&o.stderr));
    let data: Value = serde_json::from_slice(&o.stdout).unwrap();
    assert!(
        data["running"].as_str().unwrap().starts_with("seatbelt ("),
        "{data}"
    );
    assert_eq!(data["running"], data["configured"], "{data}");
    assert_eq!(data["restartRequired"], false, "{data}");

    let _ = ws.close(None).await;
    let _ = child.kill();
    let _ = child.wait();
    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(target_os = "macos")]
type SandboxWs =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

#[cfg(target_os = "macos")]
async fn sandbox_ask(
    ws: &mut SandboxWs,
    message: serde_json::Value,
    request_id: &str,
) -> serde_json::Value {
    use futures_util::{SinkExt, StreamExt};
    use std::time::Duration;
    use tokio::time::timeout;
    use tokio_tungstenite::tungstenite::Message;

    let frame = serde_json::json!({"type": "session", "message": message});
    ws.send(Message::text(frame.to_string())).await.unwrap();
    loop {
        let frame = timeout(Duration::from_secs(10), ws.next())
            .await
            .expect("frame in time")
            .expect("open")
            .expect("ok");
        let Message::Text(text) = frame else { continue };
        let value: serde_json::Value = serde_json::from_str(text.as_str()).expect("json");
        if value["message"]["payload"]["requestId"] == request_id {
            return value["message"].clone();
        }
    }
}

#[cfg(target_os = "macos")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn restart_under_seatbelt_re_execs_in_place_with_the_same_profile_and_args() {
    use futures_util::{SinkExt, StreamExt};
    use serde_json::{Value, json};
    use std::time::Duration;
    use tokio::net::TcpStream;
    use tokio::time::{Instant, sleep, timeout};
    use tokio_tungstenite::tungstenite::Message;
    use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async};

    type Ws = WebSocketStream<MaybeTlsStream<TcpStream>>;
    let dir = root("restart-seatbelt");
    let file = dir.join(".config/paseo/sandbox.json");
    std::fs::write(&file, r#"{"enabled": true}"#).unwrap();
    let show = out(burrow(&dir, &["sandbox", "show", "--json"]));
    assert!(
        show.status.success(),
        "{}",
        String::from_utf8_lossy(&show.stderr)
    );
    let shown: Value = serde_json::from_slice(&show.stdout).unwrap();
    let configured = shown["configured"].as_str().unwrap();
    let hash = configured
        .strip_prefix("seatbelt (")
        .unwrap()
        .strip_suffix(')')
        .unwrap()
        .to_string();

    let state = dir.join("state");
    let port = unused_port();
    let log_path = dir.join("daemon.log");
    let mut args = vec!["--home".to_string(), state.to_string_lossy().into_owned()];
    args.extend(daemon_args(port));
    let arg_refs: Vec<&str> = args.iter().map(String::as_str).collect();
    let mut cmd = burrow(&dir, &arg_refs);
    let log = std::fs::File::create(&log_path).unwrap();
    cmd.env("PASEO_SANDBOX", "seatbelt")
        .env("PASEO_SANDBOX_HASH", &hash)
        .stdin(std::process::Stdio::null())
        .stdout(log.try_clone().unwrap())
        .stderr(log);
    let mut child = cmd.spawn().expect("start burrow");
    let pid = child.id();
    let url = format!("ws://127.0.0.1:{port}/ws");
    let deadline = Instant::now() + Duration::from_secs(15);
    let mut ws: Ws = loop {
        if let Some(status) = child.try_wait().unwrap() {
            let log = std::fs::read_to_string(&log_path).unwrap_or_default();
            panic!("daemon exited early ({status}):\n{log}");
        }
        match connect_async(url.as_str()).await {
            Ok((ws, _)) => break ws,
            Err(_) if Instant::now() < deadline => sleep(Duration::from_millis(50)).await,
            Err(err) => {
                let log = std::fs::read_to_string(&log_path).unwrap_or_default();
                panic!("connect to {url}: {err}\n{log}");
            }
        }
    };
    let hello = json!({"type":"hello","clientId":"cid_restart_sandbox","clientType":"cli",
        "protocolVersion":1,"appVersion":"sandbox-test","capabilities":{}});
    ws.send(Message::text(hello.to_string())).await.unwrap();
    let next = async |ws: &mut Ws| -> Value {
        loop {
            let frame = timeout(Duration::from_secs(10), ws.next())
                .await
                .expect("frame in time")
                .expect("open")
                .expect("ok");
            if let Message::Text(text) = frame {
                return serde_json::from_str(text.as_str()).expect("json");
            }
        }
    };
    let info = next(&mut ws).await;
    assert_eq!(info["message"]["payload"]["status"], "server_info");
    let before = sandbox_ask(
        &mut ws,
        json!({"type": "daemon.get_status.request", "requestId": "s1"}),
        "s1",
    )
    .await;
    assert_eq!(before["payload"]["sandbox"]["mode"], "seatbelt", "{before}");
    assert_eq!(
        before["payload"]["sandbox"]["hash"],
        hash.as_str(),
        "{before}"
    );

    // Change the config while running, then restart: the daemon must re-exec
    // directly under the existing Seatbelt profile, not run a nested
    // sandbox-exec, and therefore keeps the old hash until a stop/start.
    std::fs::write(&file, r#"{"enabled": true, "write": ["~/new"]}"#).unwrap();
    let restarting = sandbox_ask(
        &mut ws,
        json!({"type": "restart_server_request", "requestId": "r1", "reason": "test"}),
        "r1",
    )
    .await;
    assert_eq!(
        restarting["payload"]["status"], "restart_requested",
        "{restarting}"
    );
    let closed = timeout(Duration::from_secs(10), async {
        while let Some(Ok(frame)) = ws.next().await {
            if let Message::Close(_) = frame {
                break;
            }
        }
    })
    .await;
    assert!(closed.is_ok(), "the socket closed");
    sleep(Duration::from_millis(300)).await;

    let deadline = Instant::now() + Duration::from_secs(15);
    let mut ws: Ws = loop {
        if let Some(status) = child.try_wait().unwrap() {
            let log = std::fs::read_to_string(&log_path).unwrap_or_default();
            panic!("daemon exited on restart ({status}):\n{log}");
        }
        match connect_async(url.as_str()).await {
            Ok((ws, _)) => break ws,
            Err(_) if Instant::now() < deadline => sleep(Duration::from_millis(50)).await,
            Err(err) => {
                let log = std::fs::read_to_string(&log_path).unwrap_or_default();
                panic!("reconnect to {url}: {err}\n{log}");
            }
        }
    };
    assert_eq!(child.id(), pid, "restart keeps the process");
    ws.send(Message::text(hello.to_string())).await.unwrap();
    let info = next(&mut ws).await;
    assert_eq!(info["message"]["payload"]["status"], "server_info");
    let after = sandbox_ask(
        &mut ws,
        json!({"type": "daemon.get_status.request", "requestId": "s2"}),
        "s2",
    )
    .await;
    assert_eq!(after["payload"]["sandbox"]["mode"], "seatbelt", "{after}");
    assert_eq!(
        after["payload"]["sandbox"]["hash"],
        hash.as_str(),
        "{after}"
    );
    assert_eq!(
        after["payload"]["sandbox"]["restartRequired"], true,
        "{after}"
    );
    let _ = ws.close(None).await;
    let _ = child.kill();
    let _ = child.wait();
    let _ = std::fs::remove_dir_all(&dir);
}
