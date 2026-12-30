//! Unit 1 of the fork-delta port: the new payload shapes and handler stubs
//! are present on the wire, advertised flags are unchanged, and requests
//! whose handlers land later still answer `unknown_schema`.

use std::time::Duration;

use burrow_daemon::{Config, Daemon, Running, start};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::net::TcpStream;
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async};

type Ws = WebSocketStream<MaybeTlsStream<TcpStream>>;

const WAIT: Duration = Duration::from_secs(10);

async fn daemon() -> Running {
    start(Daemon::new(Config::ephemeral()))
        .await
        .expect("start")
}

async fn connect(running: &Running) -> (Ws, Value) {
    let (mut ws, _) = connect_async(running.url().as_str())
        .await
        .expect("connect");
    let hello = json!({
        "type": "hello", "clientId": "cid_unit1", "clientType": "cli",
        "protocolVersion": 1, "appVersion": "unit1-test",
        "capabilities": {"hello_rejection": true, "owned_subscriptions": true,
                         "selective_agent_timeline": true, "explicit_event_subscriptions": true},
    });
    ws.send(Message::text(hello.to_string())).await.unwrap();
    let welcome = next_json(&mut ws).await;
    assert_eq!(welcome["message"]["type"], "status");
    assert_eq!(welcome["message"]["payload"]["status"], "server_info");
    (ws, welcome)
}

async fn next_json(ws: &mut Ws) -> Value {
    loop {
        let frame = timeout(WAIT, ws.next())
            .await
            .expect("frame in time")
            .expect("open")
            .expect("ok");
        if let Message::Text(text) = frame {
            return serde_json::from_str(text.as_str()).expect("json");
        }
    }
}

async fn request(ws: &mut Ws, id: &str, mut message: Value) -> Value {
    message["requestId"] = id.into();
    ws.send(Message::text(
        json!({"type": "session", "message": message}).to_string(),
    ))
    .await
    .unwrap();
    loop {
        let frame = next_json(ws).await;
        if frame["message"]["payload"]["requestId"] == id {
            return frame["message"].clone();
        }
    }
}

#[tokio::test]
async fn server_info_and_status_report_commit_and_landed_features() {
    let running = daemon().await;
    let (mut ws, welcome) = connect(&running).await;
    let hello = &welcome["message"]["payload"];
    assert_eq!(hello["commit"].as_str(), Some(env!("BURROW_COMMIT")));
    for (_, flags) in burrow_protocol::server_info::PORT_GATES {
        for flag in *flags {
            assert!(
                hello["features"].get(*flag).is_none(),
                "{flag} must not be advertised yet"
            );
        }
    }
    for flag in [
        "sandboxStatus",
        "usageSources",
        "providerUsageList",
        "usageReportUpdates",
    ] {
        assert_eq!(
            hello["features"].get(flag),
            Some(&Value::Bool(true)),
            "{flag}"
        );
    }
    assert_eq!(
        hello["features"].get("checkoutDiffAll"),
        Some(&Value::Bool(true))
    );

    let response = request(
        &mut ws,
        "events",
        json!({"type": "session.events.set_subscription.request",
               "events": ["status.usage_report_changed"]}),
    )
    .await;
    assert_eq!(response["type"], "session.events.set_subscription.response");

    let status = request(
        &mut ws,
        "status",
        json!({"type": "daemon.get_status.request"}),
    )
    .await;
    assert_eq!(status["type"], "daemon.get_status.response");
    assert_eq!(status["payload"]["commit"], env!("BURROW_COMMIT"));
    let expected_mode = if std::env::var("PASEO_SANDBOX").as_deref() == Ok("seatbelt") {
        "seatbelt"
    } else {
        "off"
    };
    assert_eq!(status["payload"]["sandbox"]["mode"], expected_mode);
    assert!(status["payload"]["sandbox"]["configFile"].is_string());
    assert!(status["payload"]["sandbox"]["restartRequired"].is_boolean());
    running.shutdown().await;
}

#[tokio::test]
async fn track_steer_requires_a_message_id() {
    let running = daemon().await;
    let (mut ws, _) = connect(&running).await;
    let response = request(
        &mut ws,
        "track-steer",
        json!({"type": "send_agent_message_request", "agentId": "a1",
               "text": "steer", "trackSteer": true}),
    )
    .await;
    assert_eq!(response["type"], "rpc_error", "{response}");
    assert_eq!(response["payload"]["code"], "unknown_schema");
    assert_eq!(
        response["payload"]["requestType"],
        "send_agent_message_request"
    );
    running.shutdown().await;
}

#[tokio::test]
async fn new_request_kinds_are_unknown_schema_until_their_units_land() {
    let running = daemon().await;
    let (mut ws, _) = connect(&running).await;
    let requests = [
        (
            "list",
            json!({"type": "agent.provider_subagents.list.request",
                   "parentAgentId": "p1"}),
        ),
        (
            "archive",
            json!({"type": "agent.provider_subagents.archive.request",
                   "parentAgentId": "p1"}),
        ),
        (
            "clear",
            json!({"type": "agent.provider_subagents.clear.request",
                   "parentAgentId": "p1"}),
        ),
        (
            "timeline",
            json!({"type": "agent.provider_subagents.timeline.get.request",
                   "parentAgentId": "p1", "subagentId": "c1"}),
        ),
        (
            "control",
            json!({"type": "agent.provider_subagents.control.request",
                   "parentAgentId": "p1", "subagentId": "c1", "action": "stop"}),
        ),
        (
            "steer",
            json!({"type": "agent.steer.withdraw.request",
                   "agentId": "a1", "messageId": "m1"}),
        ),
        (
            "graph",
            json!({"type": "checkout.commits.graph.request", "cwd": "/tmp",
                   "scope": "local", "expanded": [], "limit": 100}),
        ),
        (
            "commit",
            json!({"type": "checkout.commits.get.request", "cwd": "/tmp",
                   "sha": "a".repeat(40)}),
        ),
        (
            "file",
            json!({"type": "checkout.commits.file_diff.request", "cwd": "/tmp",
                   "sha": "a".repeat(40), "path": "a.txt"}),
        ),
    ];
    for (id, message) in requests {
        let response = request(&mut ws, id, message.clone()).await;
        assert_eq!(response["type"], "rpc_error", "{id}: {response}");
        assert_eq!(response["payload"]["code"], "unknown_schema", "{id}");
        assert_eq!(response["payload"]["requestType"], message["type"], "{id}");
    }
    running.shutdown().await;
}
