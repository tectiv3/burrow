//! Provider subagents on the wire: events, counters, list/archive/clear and
//! timeline reads, driven by a scripted provider and checked against the
//! shapes Paseo clients decode.

use std::collections::VecDeque;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use burrow_daemon::{Config, Daemon, Running, start};
use burrow_provider::controlled::{ControlledProvider, Controller, Sessions};
use burrow_provider::{ProviderEvent, SubagentEvent, SubagentStatus, SubagentUpsert};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::net::TcpStream;
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async};

type Ws = WebSocketStream<MaybeTlsStream<TcpStream>>;
const WAIT: Duration = Duration::from_secs(10);

fn scratch(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "burrow-provider-subagents-{name}-{}",
        uuid::Uuid::new_v4()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

struct Wire {
    ws: Ws,
    pushed: VecDeque<Value>,
    next: u64,
}

impl Wire {
    async fn connect(running: &Running) -> Self {
        let (mut ws, _) = connect_async(running.url().as_str())
            .await
            .expect("connect");
        let hello = json!({
            "type": "hello", "clientId": format!("cid_subagents_{}", uuid::Uuid::new_v4()),
            "clientType": "browser", "protocolVersion": 1, "appVersion": "subagent-test",
            "capabilities": {
                "owned_subscriptions": true, "explicit_event_subscriptions": true,
                "provider_subagents": true, "projected_subagent_timeline": true,
                "selective_agent_timeline": true, "timeline_provider_switches": true,
            },
        });
        ws.send(Message::text(hello.to_string())).await.unwrap();
        let mut wire = Self {
            ws,
            pushed: VecDeque::new(),
            next: 0,
        };
        let info = wire.frame().await;
        assert_eq!(info["payload"]["status"], "server_info", "{info}");
        wire
    }

    async fn frame(&mut self) -> Value {
        loop {
            let frame = timeout(WAIT, self.ws.next())
                .await
                .expect("frame in time")
                .expect("open")
                .expect("ok");
            if let Message::Text(text) = frame {
                let value: Value = serde_json::from_str(text.as_str()).unwrap();
                return value["message"].clone();
            }
        }
    }

    async fn request(&mut self, mut message: Value) -> Value {
        self.next += 1;
        let id = format!("r-{}", self.next);
        message["requestId"] = id.clone().into();
        self.ws
            .send(Message::text(
                json!({"type": "session", "message": message}).to_string(),
            ))
            .await
            .unwrap();
        loop {
            let message = self.frame().await;
            if message["payload"]["requestId"] == id.as_str() {
                assert_ne!(message["type"], "rpc_error", "{message}");
                return message["payload"].clone();
            }
            self.pushed.push_back(message);
        }
    }

    async fn update(&mut self, kind: &str) -> Value {
        let matches = |m: &Value| {
            m["type"] == "agent.provider_subagents.update"
                && (kind == "*" || m["payload"]["kind"] == kind)
        };
        if let Some(at) = self.pushed.iter().position(matches) {
            return self.pushed.remove(at).unwrap()["payload"].clone();
        }
        loop {
            let message = self.frame().await;
            if matches(&message) {
                return message["payload"].clone();
            }
            self.pushed.push_back(message);
        }
    }

    /// Waits for a timeline read to see at least `max_seq`, for events whose
    /// processing is not announced through a subscription.
    async fn wait_timeline_window(&mut self, parent: &str, subagent: &str, max_seq: u64) -> Value {
        let deadline = tokio::time::Instant::now() + WAIT;
        loop {
            let response = self
                .request(json!({
                    "type": "agent.provider_subagents.timeline.get.request",
                    "parentAgentId": parent, "subagentId": subagent,
                    "direction": "tail", "limit": 200,
                }))
                .await;
            if response["window"]["maxSeq"].as_u64().unwrap_or(0) >= max_seq {
                return response;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "timeline never reached maxSeq {max_seq}: {response}"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
}

struct Harness {
    running: Running,
    sessions: Sessions,
    cwd: PathBuf,
}

async fn harness(home: Option<&std::path::Path>) -> Harness {
    let cwd = scratch("cwd");
    let mut config = Config::ephemeral();
    config.home = home.map(std::path::Path::to_path_buf);
    let daemon = Daemon::open(config).expect("open");
    let (controlled, sessions) = ControlledProvider::new("controlled");
    daemon.agents.register(Arc::new(controlled));
    let running = start(daemon).await.expect("start");
    Harness {
        running,
        sessions,
        cwd,
    }
}

impl Harness {
    async fn parent(&mut self, wire: &mut Wire) -> (String, Controller) {
        let created = wire
            .request(json!({
                "type": "agent.create.request", "labels": {},
                "config": {"provider": "controlled", "cwd": self.cwd.to_string_lossy()},
            }))
            .await;
        assert!(created["error"].is_null(), "{created}");
        let id = created["agent"]["id"].as_str().unwrap().to_string();
        let cli = self.sessions.next().await;
        (id, cli)
    }

    async fn stop(self) {
        self.running.shutdown().await;
        let _ = std::fs::remove_dir_all(&self.cwd);
    }
}

fn upsert(id: &str, status: SubagentStatus, timestamp: &str) -> SubagentUpsert {
    SubagentUpsert {
        id: id.into(),
        provider: "pi".into(),
        title: Some(Some("scout".into())),
        description: Some(Some("Find the answer".into())),
        status: Some(status),
        tool_call_id: Some(Some(format!("call-{id}"))),
        control_id: Some(Some(format!("run-{id}"))),
        timestamp: Some(timestamp.into()),
        ..SubagentUpsert::default()
    }
}

async fn emit_upsert(wire: &mut Wire, cli: &Controller, update: SubagentUpsert) -> Value {
    cli.emit(ProviderEvent::Subagent {
        event: SubagentEvent::Upsert(update),
    });
    wire.update("upsert").await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn provider_subagent_wire_lifecycle_and_legacy_turn_speed_filter() {
    let mut h = harness(None).await;
    let mut wire = Wire::connect(&h.running).await;
    wire.request(json!({
        "type": "session.events.set_subscription.request",
        "events": ["agent.provider_subagents.update"], "notifications": false,
    }))
    .await;
    let (parent, cli) = h.parent(&mut wire).await;

    // Creation has a live session; its counters start at zero.
    let fetched = wire
        .request(json!({"type": "fetch_agent_request", "agentId": parent}))
        .await;
    assert_eq!(
        fetched["agent"]["subagents"],
        json!({"running": 0, "failed": 0, "total": 0})
    );

    cli.emit(ProviderEvent::Subagent {
        event: SubagentEvent::Upsert(upsert(
            "child-1",
            SubagentStatus::Running,
            "2026-12-30T00:00:00.000Z",
        )),
    });
    let update = wire.update("upsert").await;
    let row = &update["subagent"];
    assert_eq!(row["id"], "child-1");
    assert_eq!(row["parentAgentId"], parent);
    assert_eq!(row["provider"], "pi");
    assert_eq!(row["title"], "scout");
    assert_eq!(row["description"], "Find the answer");
    assert_eq!(row["status"], "running");
    assert_eq!(row["toolCallId"], "call-child-1");
    assert_eq!(row["capabilities"], json!([]));
    assert_eq!(row["controlChannel"], false);
    assert_eq!(row["cwd"], Value::Null);
    assert_eq!(row["subtitle"], Value::Null);
    assert_eq!(row["parentSubagentId"], Value::Null);
    assert_eq!(row["archivedAt"], Value::Null);
    for internal in ["terminalAt", "terminalObservedAt", "controlId"] {
        assert!(row.get(internal).is_none(), "{internal} leaked: {row}");
    }

    let list = wire
        .request(json!({"type": "agent.provider_subagents.list.request", "parentAgentId": parent}))
        .await;
    assert_eq!(list["error"], Value::Null);
    assert_eq!(list["parentAgentId"], parent);
    assert_eq!(list["subagents"][0]["id"], "child-1");
    assert_eq!(list["subagents"][0]["capabilities"], json!([]));
    assert_eq!(list["subagents"][0]["controlChannel"], false);

    let fetched = wire
        .request(json!({"type": "fetch_agent_request", "agentId": parent}))
        .await;
    assert_eq!(
        fetched["agent"]["subagents"],
        json!({"running": 1, "failed": 0, "total": 1})
    );

    cli.emit(ProviderEvent::Subagent {
        event: SubagentEvent::Timeline {
            id: "child-1".into(),
            item: json!({"type": "assistant_message", "text": "Found it.", "messageId": "m1"}),
            timestamp: Some("2026-12-30T00:00:01.000Z".into()),
        },
    });
    let timeline_update = wire.update("timeline").await;
    assert_eq!(timeline_update["parentAgentId"], parent);
    assert_eq!(timeline_update["subagentId"], "child-1");
    assert_eq!(timeline_update["provider"], "pi");
    assert_eq!(timeline_update["seq"], 1);
    assert_eq!(timeline_update["timestamp"], "2026-12-30T00:00:01.000Z");
    let epoch = timeline_update["epoch"].as_str().unwrap().to_string();

    // A legacy plugin/turn-speed row stays stored (it moves the window) but
    // is never served in rows.
    cli.emit(ProviderEvent::Subagent {
        event: SubagentEvent::Timeline {
            id: "child-1".into(),
            item: json!({"type": "plugin", "pluginId": "turn-speed", "id": "speed-1"}),
            timestamp: Some("2026-12-30T00:00:02.000Z".into()),
        },
    });
    let timeline = wire.wait_timeline_window(&parent, "child-1", 2).await;
    assert_eq!(timeline["error"], Value::Null);
    assert_eq!(timeline["provider"], "pi");
    assert_eq!(timeline["projection"], "projected");
    assert_eq!(timeline["direction"], "tail");
    assert_eq!(timeline["epoch"], epoch);
    assert_eq!(
        timeline["window"],
        json!({"minSeq": 1, "maxSeq": 2, "nextSeq": 3})
    );
    assert!(timeline.get("hasMore").is_none());
    assert!(timeline.get("hasOlder").is_some());
    assert_eq!(timeline["rows"].as_array().unwrap().len(), 1);
    assert_eq!(timeline["rows"][0]["item"]["text"], "Found it.");
    assert_eq!(timeline["rows"][0]["seq"], 1);
    assert_eq!(timeline["rows"][0]["seqStart"], 1);
    assert_eq!(timeline["rows"][0]["seqEnd"], 1);
    assert_eq!(
        timeline["rows"][0]["sourceSeqRanges"],
        json!([{"startSeq": 1, "endSeq": 1}])
    );
    assert_eq!(timeline["descriptor"]["id"], "child-1");
    assert_eq!(timeline["descriptor"]["capabilities"], json!([]));
    assert_eq!(timeline["descriptor"]["controlChannel"], false);
    assert!(timeline["descriptor"].get("terminalObservedAt").is_none());

    // Completing a row settles its counters and retention stamp.
    cli.emit(ProviderEvent::Subagent {
        event: SubagentEvent::Upsert(upsert(
            "child-1",
            SubagentStatus::Completed,
            "2026-12-30T00:00:03.000Z",
        )),
    });
    let completed = wire.update("upsert").await;
    assert_eq!(completed["subagent"]["status"], "completed");
    let fetched = wire
        .request(json!({"type": "fetch_agent_request", "agentId": parent}))
        .await;
    assert_eq!(
        fetched["agent"]["subagents"],
        json!({"running": 0, "failed": 0, "total": 1})
    );

    let archived = wire
        .request(json!({
            "type": "agent.provider_subagents.archive.request", "parentAgentId": parent,
        }))
        .await;
    assert_eq!(archived["error"], Value::Null);
    let archived_at = archived["archived"][0]["archivedAt"]
        .as_str()
        .unwrap()
        .to_string();
    assert_eq!(archived["archived"][0]["subagentId"], "child-1");
    assert_eq!(archived["skippedIds"], json!([]));
    let archived_update = wire.update("upsert").await;
    assert_eq!(archived_update["subagent"]["archivedAt"], archived_at);

    let listed = wire
        .request(json!({"type": "agent.provider_subagents.list.request", "parentAgentId": parent}))
        .await;
    assert_eq!(listed["subagents"], json!([]));
    let all = wire
        .request(json!({
            "type": "agent.provider_subagents.list.request", "parentAgentId": parent,
            "includeArchived": true,
        }))
        .await;
    assert_eq!(all["subagents"][0]["id"], "child-1");
    assert_eq!(all["subagents"][0]["archivedAt"], archived_at);
    let fetched = wire
        .request(json!({"type": "fetch_agent_request", "agentId": parent}))
        .await;
    assert_eq!(
        fetched["agent"]["subagents"],
        json!({"running": 0, "failed": 0, "total": 0})
    );

    // An archived row's timeline keeps its descriptor and history.
    let timeline = wire
        .request(json!({
            "type": "agent.provider_subagents.timeline.get.request",
            "parentAgentId": parent, "subagentId": "child-1",
            "direction": "before", "cursor": {"epoch": epoch, "seq": 2}, "limit": 1,
        }))
        .await;
    assert_eq!(timeline["error"], Value::Null);
    assert_eq!(timeline["descriptor"]["archivedAt"], archived_at);
    assert_eq!(timeline["rows"][0]["item"]["text"], "Found it.");

    // Naming the archived row clears it; an unnamed clear would leave it.
    let cleared = wire
        .request(json!({
            "type": "agent.provider_subagents.clear.request", "parentAgentId": parent,
            "subagentIds": ["child-1"],
        }))
        .await;
    assert_eq!(cleared["error"], Value::Null);
    assert_eq!(cleared["cleared"], json!(["child-1"]));
    let removed = wire.update("remove").await;
    assert_eq!(removed["parentAgentId"], parent);
    assert_eq!(removed["subagentId"], "child-1");
    let gone = wire
        .request(json!({
            "type": "agent.provider_subagents.timeline.get.request",
            "parentAgentId": parent, "subagentId": "child-1",
        }))
        .await;
    assert_eq!(gone["descriptor"], Value::Null);
    assert_eq!(gone["rows"], json!([]));
    assert_eq!(gone["error"], "Provider subagent not found");

    let remaining = wire
        .request(json!({
            "type": "agent.provider_subagents.list.request", "parentAgentId": parent,
            "includeArchived": true,
        }))
        .await;
    assert_eq!(remaining["subagents"], json!([]));
    h.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn managed_children_count_until_archived_and_parent_closed_omits_counts() {
    let mut h = harness(None).await;
    let mut wire = Wire::connect(&h.running).await;
    let (parent, _parent_cli) = h.parent(&mut wire).await;
    let created = wire
        .request(json!({
            "type": "agent.create.request", "labels": {},
            "config": {"provider": "controlled", "cwd": h.cwd.to_string_lossy()},
            "callerAgentId": parent,
        }))
        .await;
    assert!(created["error"].is_null(), "{created}");
    let child = created["agent"]["id"].as_str().unwrap().to_string();
    let mut child_cli = h.sessions.next().await;
    let fetched = wire
        .request(json!({"type": "fetch_agent_request", "agentId": parent}))
        .await;
    assert_eq!(
        fetched["agent"]["subagents"],
        json!({"running": 0, "failed": 0, "total": 1})
    );

    let sent = wire
        .request(json!({
            "type": "send_agent_message_request", "agentId": child, "text": "work",
            "messageId": uuid::Uuid::new_v4().to_string(),
        }))
        .await;
    assert_eq!(sent["accepted"], true, "{sent}");
    let turn = child_cli.prompt().await.turn_id;
    child_cli.started(&turn);
    let deadline = tokio::time::Instant::now() + WAIT;
    loop {
        let fetched = wire
            .request(json!({"type": "fetch_agent_request", "agentId": parent}))
            .await;
        if fetched["agent"]["subagents"]["running"] == 1 {
            assert_eq!(
                fetched["agent"]["subagents"],
                json!({"running": 1, "failed": 0, "total": 1})
            );
            break;
        }
        assert!(tokio::time::Instant::now() < deadline, "{fetched}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    child_cli.complete(&turn);

    let archived = wire
        .request(json!({
            "type": "archive_agent_request", "agentId": child,
            "requestId": uuid::Uuid::new_v4().to_string(),
        }))
        .await;
    assert!(archived["archivedAt"].is_string(), "{archived}");
    let deadline = tokio::time::Instant::now() + WAIT;
    loop {
        let fetched = wire
            .request(json!({"type": "fetch_agent_request", "agentId": parent}))
            .await;
        if fetched["agent"]["subagents"]["total"] == 0 {
            assert_eq!(
                fetched["agent"]["subagents"],
                json!({"running": 0, "failed": 0, "total": 0})
            );
            break;
        }
        assert!(tokio::time::Instant::now() < deadline, "{fetched}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    h.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn provider_subagent_store_persists_across_restart() {
    let home = scratch("home");
    let parent;
    {
        let mut h = harness(Some(&home)).await;
        let mut wire = Wire::connect(&h.running).await;
        let (id, cli) = h.parent(&mut wire).await;
        parent = id;
        cli.emit(ProviderEvent::Subagent {
            event: SubagentEvent::Upsert(upsert(
                "child-1",
                SubagentStatus::Completed,
                "2026-12-30T00:00:00.000Z",
            )),
        });
        cli.emit(ProviderEvent::Subagent {
            event: SubagentEvent::Timeline {
                id: "child-1".into(),
                item: json!({"type": "assistant_message", "text": "Persisted."}),
                timestamp: Some("2026-12-30T00:00:01.000Z".into()),
            },
        });
        let archived = wire
            .request(json!({"type": "agent.provider_subagents.archive.request", "parentAgentId": parent}))
            .await;
        assert_eq!(archived["archived"][0]["subagentId"], "child-1");
        assert!(archived["archived"][0]["archivedAt"].is_string());
        drop(wire);
        let daemon = h.running.daemon.clone();
        h.running.shutdown().await;
        daemon.close().unwrap();
        let _ = std::fs::remove_dir_all(&h.cwd);
    }
    // Reopen the same home: the archived descriptor and timeline remain
    // addressable, while the restored non-live parent carries no counts.
    let cwd = scratch("reopen-cwd");
    let mut config = Config::ephemeral();
    config.home = Some(home.clone());
    let daemon = Daemon::open(config).expect("reopen");
    let (controlled, _sessions) = ControlledProvider::new("controlled");
    daemon.agents.register(Arc::new(controlled));
    let running = start(daemon).await.expect("start");
    let mut wire = Wire::connect(&running).await;
    let fetched = wire
        .request(json!({"type": "fetch_agent_request", "agentId": parent}))
        .await;
    assert!(fetched["agent"].get("subagents").is_none(), "{fetched}");
    let list = wire
        .request(json!({
            "type": "agent.provider_subagents.list.request", "parentAgentId": parent,
            "includeArchived": true,
        }))
        .await;
    assert_eq!(list["subagents"][0]["id"], "child-1");
    assert!(list["subagents"][0]["archivedAt"].is_string());
    let timeline = wire
        .request(json!({
            "type": "agent.provider_subagents.timeline.get.request",
            "parentAgentId": parent, "subagentId": "child-1",
        }))
        .await;
    assert_eq!(timeline["descriptor"]["id"], "child-1");
    assert_eq!(timeline["rows"][0]["item"]["text"], "Persisted.");
    drop(wire);
    running.shutdown().await;
    let _ = std::fs::remove_dir_all(&cwd);
    let _ = std::fs::remove_dir_all(&home);
}

fn descriptor(id: &str, parent: &str, status: &str, observed: Option<&str>) -> Value {
    json!({
        "id": id,
        "parentAgentId": parent,
        "provider": "pi",
        "status": status,
        "createdAt": "2026-01-01T00:00:00.000Z",
        "updatedAt": "2026-01-01T00:00:00.000Z",
        "terminalAt": "2026-01-01T00:00:00.000Z",
        "terminalObservedAt": observed,
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retention_expires_on_read_and_legacy_terminal_rows_are_counted() {
    let home = scratch("retention-home");
    let parent;
    {
        let mut h = harness(Some(&home)).await;
        let mut wire = Wire::connect(&h.running).await;
        let (id, _cli) = h.parent(&mut wire).await;
        parent = id;
        drop(wire);
        let daemon = h.running.daemon.clone();
        h.running.shutdown().await;
        daemon.close().unwrap();
        let _ = std::fs::remove_dir_all(&h.cwd);
    }
    let old =
        burrow_daemon::clock::iso(time::OffsetDateTime::now_utc() - time::Duration::minutes(10));
    let document = json!({
        "format": 1,
        "parentAgentId": parent,
        "subagents": [
            descriptor("expired", &parent, "completed", Some(&old)),
            descriptor("legacy", &parent, "failed", None),
        ],
        "timelines": {},
    });
    std::fs::write(
        home.join("subagents").join(format!("{parent}.json")),
        serde_json::to_vec(&document).unwrap(),
    )
    .unwrap();

    let cwd = scratch("retention-cwd");
    let mut config = Config::ephemeral();
    config.home = Some(home.clone());
    let daemon = Daemon::open(config).expect("reopen");
    let (controlled, mut sessions) = ControlledProvider::new("controlled");
    daemon.agents.register(Arc::new(controlled));
    let running = start(daemon).await.expect("start");
    let mut wire = Wire::connect(&running).await;
    let sent = wire
        .request(json!({
            "type": "send_agent_message_request",
            "agentId": parent,
            "text": "wake up",
            "messageId": uuid::Uuid::new_v4().to_string(),
        }))
        .await;
    assert_eq!(sent["accepted"], true, "{sent}");
    let mut cli = sessions.next().await;
    let turn = cli.prompt().await.turn_id;
    cli.started(&turn);
    cli.reply(&turn, "awake");
    cli.complete(&turn);

    let deadline = tokio::time::Instant::now() + WAIT;
    let fetched = loop {
        let fetched = wire
            .request(json!({"type": "fetch_agent_request", "agentId": parent}))
            .await;
        if fetched["agent"]["status"] == "idle" && fetched["agent"]["subagents"].is_object() {
            break fetched;
        }
        assert!(tokio::time::Instant::now() < deadline, "{fetched}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    };
    // The snapshot read stamps the legacy row and applies retention to the
    // expired one, without waiting for another mutation.
    assert_eq!(
        fetched["agent"]["subagents"],
        json!({"running": 0, "failed": 1, "total": 1}),
        "{fetched}"
    );
    running.daemon.flush().unwrap();
    let saved: Value = serde_json::from_slice(
        &std::fs::read(home.join("subagents").join(format!("{parent}.json"))).unwrap(),
    )
    .unwrap();
    let legacy = saved["subagents"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["id"] == "legacy")
        .unwrap();
    assert!(legacy["terminalObservedAt"].is_string(), "{legacy}");

    let listed = wire
        .request(json!({"type": "agent.provider_subagents.list.request", "parentAgentId": parent}))
        .await;
    let ids: Vec<_> = listed["subagents"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row["id"].as_str().unwrap())
        .collect();
    assert_eq!(ids, ["legacy"], "{listed}");
    let again = wire
        .request(json!({"type": "fetch_agent_request", "agentId": parent}))
        .await;
    assert_eq!(
        again["agent"]["subagents"],
        json!({"running": 0, "failed": 1, "total": 1})
    );
    drop(wire);
    running.shutdown().await;
    let _ = std::fs::remove_dir_all(&cwd);
    let _ = std::fs::remove_dir_all(&home);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn archive_filters_and_skips_running_while_clear_distinguishes_named_rows() {
    let mut h = harness(None).await;
    let mut wire = Wire::connect(&h.running).await;
    wire.request(json!({
        "type": "session.events.set_subscription.request",
        "events": ["agent.provider_subagents.update"], "notifications": false,
    }))
    .await;
    let (parent, cli) = h.parent(&mut wire).await;
    emit_upsert(
        &mut wire,
        &cli,
        upsert("run", SubagentStatus::Running, "2026-12-30T00:00:00.000Z"),
    )
    .await;
    emit_upsert(
        &mut wire,
        &cli,
        upsert(
            "done",
            SubagentStatus::Completed,
            "2026-12-30T00:00:01.000Z",
        ),
    )
    .await;
    let mut nested = upsert(
        "nested",
        SubagentStatus::Completed,
        "2026-12-30T00:00:02.000Z",
    );
    nested.parent_subagent_id = Some(Some("done".into()));
    emit_upsert(&mut wire, &cli, nested).await;
    let mut running_child = upsert(
        "running_child",
        SubagentStatus::Running,
        "2026-12-30T00:00:03.000Z",
    );
    running_child.parent_subagent_id = Some(Some("done".into()));
    emit_upsert(&mut wire, &cli, running_child).await;
    let mut other = upsert(
        "other",
        SubagentStatus::Completed,
        "2026-12-30T00:00:04.000Z",
    );
    other.parent_subagent_id = Some(Some("other".into()));
    emit_upsert(&mut wire, &cli, other).await;

    let archived = wire
        .request(json!({
            "type": "agent.provider_subagents.archive.request",
            "parentAgentId": parent,
            "parentSubagentId": "done",
        }))
        .await;
    assert_eq!(archived["error"], Value::Null, "{archived}");
    let archived_ids: Vec<_> = archived["archived"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row["subagentId"].as_str().unwrap())
        .collect();
    assert_eq!(archived_ids, ["nested"], "{archived}");
    assert_eq!(
        archived["skippedIds"],
        json!(["running_child"]),
        "{archived}"
    );

    let all = wire
        .request(json!({
            "type": "agent.provider_subagents.list.request",
            "parentAgentId": parent, "includeArchived": true,
        }))
        .await;
    let nested = all["subagents"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["id"] == "nested")
        .unwrap();
    assert!(nested["archivedAt"].is_string(), "{all}");

    // Unnamed clear drops terminal non-archived rows only.
    let cleared = wire
        .request(json!({
            "type": "agent.provider_subagents.clear.request",
            "parentAgentId": parent,
        }))
        .await;
    let mut cleared_ids: Vec<_> = cleared["cleared"]
        .as_array()
        .unwrap()
        .iter()
        .map(|id| id.as_str().unwrap().to_string())
        .collect();
    cleared_ids.sort();
    assert_eq!(cleared_ids, ["done", "other"], "{cleared}");
    let remaining = wire
        .request(json!({
            "type": "agent.provider_subagents.list.request",
            "parentAgentId": parent, "includeArchived": true,
        }))
        .await;
    let mut remaining_ids: Vec<_> = remaining["subagents"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row["id"].as_str().unwrap().to_string())
        .collect();
    remaining_ids.sort();
    assert_eq!(remaining_ids, ["nested", "run", "running_child"]);

    // Named clear addresses an archived terminal row but still never a running one.
    let cleared = wire
        .request(json!({
            "type": "agent.provider_subagents.clear.request",
            "parentAgentId": parent,
            "subagentIds": ["nested", "run"],
        }))
        .await;
    assert_eq!(cleared["cleared"], json!(["nested"]), "{cleared}");
    let remaining = wire
        .request(json!({
            "type": "agent.provider_subagents.list.request",
            "parentAgentId": parent, "includeArchived": true,
        }))
        .await;
    let mut remaining_ids: Vec<_> = remaining["subagents"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row["id"].as_str().unwrap().to_string())
        .collect();
    remaining_ids.sort();
    assert_eq!(remaining_ids, ["run", "running_child"]);
    h.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn timeline_pagination_archived_parent_and_stored_gap_reads() {
    let home = scratch("timeline-home");
    let parent;
    let epoch;
    {
        let mut h = harness(Some(&home)).await;
        let mut wire = Wire::connect(&h.running).await;
        let (id, cli) = h.parent(&mut wire).await;
        parent = id;
        cli.emit(ProviderEvent::Subagent {
            event: SubagentEvent::Upsert(upsert(
                "child",
                SubagentStatus::Completed,
                "2026-12-30T00:00:00.000Z",
            )),
        });
        for (index, (id, text)) in [("m1", "one"), ("m2", "two"), ("m3", "three")]
            .into_iter()
            .enumerate()
        {
            cli.emit(ProviderEvent::Subagent {
                event: SubagentEvent::Timeline {
                    id: "child".into(),
                    item: json!({
                        "type": "assistant_message",
                        "text": text,
                        "messageId": id,
                    }),
                    timestamp: Some(format!("2026-12-30T00:00:0{}.000Z", index + 1)),
                },
            });
        }
        let timed = wire.wait_timeline_window(&parent, "child", 3).await;
        epoch = timed["epoch"].as_str().unwrap().to_string();

        let tail = wire
            .request(json!({
                "type": "agent.provider_subagents.timeline.get.request",
                "parentAgentId": parent, "subagentId": "child",
                "direction": "tail", "limit": 1,
            }))
            .await;
        assert_eq!(tail["rows"].as_array().unwrap().len(), 1, "{tail}");
        assert_eq!(tail["rows"][0]["seq"], 3);
        assert_eq!(tail["hasOlder"], true);
        assert_eq!(tail["hasNewer"], false);

        let before = wire
            .request(json!({
                "type": "agent.provider_subagents.timeline.get.request",
                "parentAgentId": parent, "subagentId": "child",
                "direction": "before",
                "cursor": {"epoch": epoch, "seq": 3},
                "limit": 1,
            }))
            .await;
        assert_eq!(before["rows"][0]["seq"], 2, "{before}");
        assert_eq!(before["hasOlder"], true);
        assert_eq!(before["hasNewer"], true);

        let after = wire
            .request(json!({
                "type": "agent.provider_subagents.timeline.get.request",
                "parentAgentId": parent, "subagentId": "child",
                "direction": "after",
                "cursor": {"epoch": epoch, "seq": 1},
                "limit": 1,
            }))
            .await;
        assert_eq!(after["rows"][0]["seq"], 2, "{after}");
        assert_eq!(after["hasOlder"], true);
        assert_eq!(after["hasNewer"], true);

        let stale = wire
            .request(json!({
                "type": "agent.provider_subagents.timeline.get.request",
                "parentAgentId": parent, "subagentId": "child",
                "direction": "after",
                "cursor": {"epoch": "stale-epoch", "seq": 2},
                "limit": 10,
            }))
            .await;
        assert_eq!(stale["staleCursor"], true, "{stale}");
        assert_eq!(stale["reset"], true);
        assert_eq!(stale["direction"], "after");
        assert_eq!(stale["epoch"], epoch);
        assert_eq!(stale["rows"].as_array().unwrap().len(), 3);

        let archived = wire
            .request(json!({
                "type": "archive_agent_request", "agentId": parent,
                "requestId": uuid::Uuid::new_v4().to_string(),
            }))
            .await;
        assert!(archived["archivedAt"].is_string(), "{archived}");
        let fetched = wire
            .request(json!({"type": "fetch_agent_request", "agentId": parent}))
            .await;
        assert!(fetched["agent"]["archivedAt"].is_string(), "{fetched}");
        assert!(fetched["agent"].get("subagents").is_none(), "{fetched}");
        let listed = wire
            .request(json!({
                "type": "agent.provider_subagents.list.request", "parentAgentId": parent,
            }))
            .await;
        assert_eq!(listed["subagents"][0]["id"], "child", "{listed}");
        let read = wire
            .request(json!({
                "type": "agent.provider_subagents.timeline.get.request",
                "parentAgentId": parent, "subagentId": "child",
            }))
            .await;
        assert_eq!(read["rows"].as_array().unwrap().len(), 3, "{read}");

        drop(wire);
        let daemon = h.running.daemon.clone();
        h.running.shutdown().await;
        daemon.close().unwrap();
        let _ = std::fs::remove_dir_all(&h.cwd);
    }
    // A timeline whose first stored seq is past the client's cursor is a gap.
    let timeline_path = home
        .join("subagents")
        .join("timelines")
        .join(&parent)
        .join("child.jsonl");
    let mut text = serde_json::to_string(&json!({"format": 1, "epoch": "gap-epoch"})).unwrap();
    text.push('\n');
    for seq in [5u64, 6] {
        let row = json!({
            "seq": seq,
            "provider": "pi",
            "item": {"type": "assistant_message", "text": format!("stored {seq}"), "messageId": format!("m{seq}")},
            "timestamp": "2026-12-31T00:00:00.000Z",
        });
        text.push_str(&serde_json::to_string(&row).unwrap());
        text.push('\n');
    }
    std::fs::write(&timeline_path, text).unwrap();

    let cwd = scratch("timeline-reopen-cwd");
    let mut config = Config::ephemeral();
    config.home = Some(home.clone());
    let daemon = Daemon::open(config).expect("reopen");
    let (controlled, _sessions) = ControlledProvider::new("controlled");
    daemon.agents.register(Arc::new(controlled));
    let running = start(daemon).await.expect("start");
    let mut wire = Wire::connect(&running).await;
    let stored = wire
        .request(json!({
            "type": "agent.provider_subagents.timeline.get.request",
            "parentAgentId": parent, "subagentId": "child",
        }))
        .await;
    assert_eq!(stored["rows"].as_array().unwrap().len(), 2, "{stored}");
    assert_eq!(stored["rows"][0]["seq"], 5);

    let gap = wire
        .request(json!({
            "type": "agent.provider_subagents.timeline.get.request",
            "parentAgentId": parent, "subagentId": "child",
            "direction": "after",
            "cursor": {"epoch": "gap-epoch", "seq": 1},
            "limit": 10,
        }))
        .await;
    assert_eq!(gap["gap"], true, "{gap}");
    assert_eq!(gap["staleCursor"], false);
    assert_eq!(gap["reset"], true);
    assert_eq!(gap["direction"], "after");
    assert_eq!(
        gap["window"],
        json!({"minSeq": 5, "maxSeq": 6, "nextSeq": 7})
    );
    assert_eq!(gap["rows"].as_array().unwrap().len(), 2);

    let tail = wire
        .request(json!({
            "type": "agent.provider_subagents.timeline.get.request",
            "parentAgentId": parent, "subagentId": "child",
            "direction": "tail", "limit": 1,
        }))
        .await;
    assert_eq!(tail["hasOlder"], true);
    assert_eq!(tail["hasNewer"], false);
    assert_eq!(tail["rows"][0]["seq"], 6);

    let before = wire
        .request(json!({
            "type": "agent.provider_subagents.timeline.get.request",
            "parentAgentId": parent, "subagentId": "child",
            "direction": "before",
            "cursor": {"epoch": "gap-epoch", "seq": 6},
            "limit": 1,
        }))
        .await;
    assert_eq!(before["hasOlder"], false, "{before}");
    assert_eq!(before["hasNewer"], true);
    assert_eq!(before["rows"][0]["seq"], 5);
    drop(wire);
    running.shutdown().await;
    let _ = std::fs::remove_dir_all(&cwd);
    let _ = std::fs::remove_dir_all(&home);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn multi_row_remove_drops_the_spawn_ghost_and_keeps_child_metadata() {
    let home = scratch("ghost-home");
    let mut h = harness(Some(&home)).await;
    let mut wire = Wire::connect(&h.running).await;
    wire.request(json!({
        "type": "session.events.set_subscription.request",
        "events": ["agent.provider_subagents.update"], "notifications": false,
    }))
    .await;
    let (parent, cli) = h.parent(&mut wire).await;

    emit_upsert(
        &mut wire,
        &cli,
        upsert(
            "call-1",
            SubagentStatus::Running,
            "2026-12-30T00:00:00.000Z",
        ),
    )
    .await;
    cli.emit(ProviderEvent::Subagent {
        event: SubagentEvent::Timeline {
            id: "call-1".into(),
            item: json!({"type": "assistant_message", "text": "ghost history"}),
            timestamp: Some("2026-12-30T00:00:01.000Z".into()),
        },
    });
    wire.update("timeline").await;

    for (id, title, control) in [
        ("call-1:0", "scout", "run-a"),
        ("call-1:1", "reviewer", "run-b"),
    ] {
        let child = SubagentUpsert {
            id: id.into(),
            provider: "pi".into(),
            title: Some(Some(title.into())),
            description: Some(Some("Fan out".into())),
            status: Some(SubagentStatus::Completed),
            tool_call_id: Some(Some("call-1".into())),
            control_id: Some(Some(control.into())),
            timestamp: Some("2026-12-30T00:00:02.000Z".into()),
            ..SubagentUpsert::default()
        };
        emit_upsert(&mut wire, &cli, child).await;
    }

    cli.emit(ProviderEvent::Subagent {
        event: SubagentEvent::Remove {
            id: "call-1".into(),
        },
    });
    let removed = wire.update("remove").await;
    assert_eq!(removed["parentAgentId"], parent);
    assert_eq!(removed["subagentId"], "call-1");

    let listed = wire
        .request(json!({
            "type": "agent.provider_subagents.list.request",
            "parentAgentId": parent, "includeArchived": true,
        }))
        .await;
    let rows = listed["subagents"].as_array().unwrap();
    let ids: Vec<_> = rows.iter().map(|row| row["id"].as_str().unwrap()).collect();
    assert_eq!(ids, ["call-1:0", "call-1:1"], "{listed}");
    let first = rows.iter().find(|row| row["id"] == "call-1:0").unwrap();
    assert_eq!(first["title"], "scout");
    assert_eq!(first["description"], "Fan out");
    assert_eq!(first["toolCallId"], "call-1");

    let ghost = wire
        .request(json!({
            "type": "agent.provider_subagents.timeline.get.request",
            "parentAgentId": parent, "subagentId": "call-1",
        }))
        .await;
    assert_eq!(ghost["error"], "Provider subagent not found", "{ghost}");
    assert_eq!(ghost["rows"], json!([]));
    assert_eq!(ghost["descriptor"], Value::Null);

    h.running.daemon.flush().unwrap();
    let saved: Value = serde_json::from_slice(
        &std::fs::read(home.join("subagents").join(format!("{parent}.json"))).unwrap(),
    )
    .unwrap();
    let stored = saved["subagents"].as_array().unwrap();
    assert!(stored.iter().all(|row| row["id"] != "call-1"), "{saved}");
    let first = stored.iter().find(|row| row["id"] == "call-1:0").unwrap();
    assert_eq!(first["title"], "scout");
    assert_eq!(first["description"], "Fan out");
    assert_eq!(first["toolCallId"], "call-1");
    assert_eq!(first["controlId"], "run-a");
    let second = stored.iter().find(|row| row["id"] == "call-1:1").unwrap();
    assert_eq!(second["controlId"], "run-b");
    assert!(
        !home
            .join("subagents")
            .join("timelines")
            .join(&parent)
            .join("call-1.jsonl")
            .exists(),
        "ghost timeline file must be removed"
    );

    drop(wire);
    h.running.shutdown().await;
    let _ = std::fs::remove_dir_all(&h.cwd);
    let _ = std::fs::remove_dir_all(&home);
}
