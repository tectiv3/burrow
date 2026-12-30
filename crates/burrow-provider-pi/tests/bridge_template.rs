//! Smoke test for the embedded control-only Pi extension, run under Node
//! when one is on PATH.

use std::path::Path;

use burrow_provider_pi::bridge::BridgeDir;

#[test]
fn the_generated_bridge_extension_serves_control_and_cleans_up() {
    let Some(node) = which("node") else {
        eprintln!("node not found; skipping bridge template smoke test");
        return;
    };
    let bridge = BridgeDir::create().expect("bridge dir");
    let fixture = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/bridge_smoke.mjs");
    let output = std::process::Command::new(node)
        .arg(&fixture)
        .arg(bridge.extension())
        .output()
        .expect("run node");
    assert!(
        output.status.success(),
        "bridge smoke failed\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(String::from_utf8_lossy(&output.stdout).contains("bridge smoke ok"));
}

fn which(program: &str) -> Option<std::path::PathBuf> {
    let path = std::env::var_os("PATH")?;
    std::env::split_paths(&path)
        .map(|dir| dir.join(program))
        .find(|candidate| candidate.is_file())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_rust_client_talks_to_the_generated_extension() {
    use std::time::Duration;

    use burrow_provider::SubagentControlAction;
    use burrow_provider_pi::control::{ControlTimeouts, PiControlClient};

    let Some(node) = which("node") else {
        eprintln!("node not found; skipping bridge template smoke test");
        return;
    };
    let bridge = BridgeDir::create().expect("bridge dir");
    let fixture = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/bridge_smoke.mjs");
    let mut child = std::process::Command::new(node)
        .arg(&fixture)
        .arg(bridge.extension())
        .arg("serve")
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .expect("spawn node");
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while !bridge.discovery().exists() && std::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(bridge.discovery().exists(), "node bridge discovery");
    let timeouts = ControlTimeouts {
        request: Duration::from_secs(2),
        list: Duration::from_secs(2),
        bg_run_stop: Duration::from_secs(2),
        discovery_wait: Duration::from_millis(500),
        discovery_poll: Duration::from_millis(20),
        event_reconnect: Duration::from_millis(100),
        event_discovery: Duration::from_millis(500),
    };
    let client = std::sync::Arc::new(
        PiControlClient::new(bridge.discovery().to_path_buf()).with_timeouts(timeouts),
    );
    let entries = client.list_subagent_controls().await.expect("list");
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].id, "run-1");
    assert_eq!(entries[0].capabilities, vec!["stop", "background"]);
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
    let (mut events, handle) = client.subscribe_events();
    let event = tokio::time::timeout(Duration::from_secs(3), events.recv())
        .await
        .expect("event in time")
        .expect("event");
    assert!(
        matches!(
            event["type"].as_str(),
            Some("entry_capture" | "background_work")
        ),
        "{event}"
    );
    client.close();
    let _ = tokio::time::timeout(Duration::from_secs(3), handle).await;
    let _ = child.kill();
    let _ = child.wait();
}
