//! `agent.provider_subagents.control.request` end to end: refusal codes,
//! the shared accepted/error + ok envelope, live capability refresh and
//! `unsupported_version` propagation.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use burrow_daemon::client::Client;
use burrow_daemon::{Config, Daemon, Running, start};
use burrow_provider::echo::EchoProvider;
use burrow_provider::{
    Capabilities, ControlFuture, Image, Provider, ProviderError, ProviderInfo, Session,
    SessionControl, SessionSpec, SubagentControlAction, SubagentControlEntry,
    SubagentControlOutcome, SubagentEvent, SubagentStatus, SubagentUpsert,
};
use serde_json::{Value, json};
use tokio::sync::mpsc;

const WAIT: Option<Duration> = Some(Duration::from_secs(10));

#[derive(Debug)]
struct TestControl {
    outcome: Mutex<SubagentControlOutcome>,
    list: Mutex<Result<Vec<SubagentControlEntry>, String>>,
    calls: Mutex<Vec<String>>,
}

impl TestControl {
    fn new() -> Self {
        Self {
            outcome: Mutex::new(SubagentControlOutcome::Ok {
                id: "run-1".into(),
                status: SubagentStatus::Canceled,
            }),
            list: Mutex::new(Ok(vec![SubagentControlEntry {
                id: "run-1".into(),
                status: SubagentStatus::Canceled,
                capabilities: vec!["background".into()],
            }])),
            calls: Mutex::new(Vec::new()),
        }
    }

    fn set_outcome(&self, outcome: SubagentControlOutcome) {
        *self.outcome.lock().unwrap() = outcome;
    }

    fn set_list(&self, list: Result<Vec<SubagentControlEntry>, String>) {
        *self.list.lock().unwrap() = list;
    }
}

impl SessionControl for TestControl {
    fn list_subagent_controls(
        &self,
    ) -> ControlFuture<'_, Result<Vec<SubagentControlEntry>, String>> {
        let list = self.list.lock().unwrap().clone();
        Box::pin(async move { list })
    }

    fn control_subagent(
        &self,
        action: SubagentControlAction,
        control_id: &str,
    ) -> ControlFuture<'_, SubagentControlOutcome> {
        let outcome = self.outcome.lock().unwrap().clone();
        self.calls
            .lock()
            .unwrap()
            .push(format!("{}:{control_id}", action.as_str()));
        Box::pin(async move { outcome })
    }

    fn steer_queue(
        &self,
        _id: &str,
        _text: &str,
        _images: Vec<Image>,
    ) -> ControlFuture<'_, Result<bool, String>> {
        Box::pin(async { Err("not used".into()) })
    }

    fn steer_withdraw(&self, _id: &str) -> ControlFuture<'_, Result<bool, String>> {
        Box::pin(async { Err("not used".into()) })
    }

    fn steer_clear(&self) -> ControlFuture<'_, Result<bool, String>> {
        Box::pin(async { Err("not used".into()) })
    }
}

struct ControlProvider {
    id: String,
    control: Option<Arc<TestControl>>,
    starts: Arc<AtomicUsize>,
}

impl Provider for ControlProvider {
    fn info(&self) -> ProviderInfo {
        ProviderInfo {
            id: self.id.clone(),
            label: "Control".into(),
            description: None,
            modes: Vec::new(),
            default_mode_id: None,
            models: Vec::new(),
            capabilities: Capabilities {
                streaming: true,
                session_persistence: true,
                steer: true,
                ..Capabilities::default()
            },
        }
    }

    fn start(&self, _spec: SessionSpec) -> Result<Session, ProviderError> {
        self.starts.fetch_add(1, Ordering::SeqCst);
        let (commands, mut received) = mpsc::unbounded_channel();
        let (events, event_rx) = mpsc::unbounded_channel();
        tokio::spawn(async move {
            while let Some(command) = received.recv().await {
                if matches!(command, burrow_provider::Command::Shutdown) {
                    let _ = events.send(burrow_provider::ProviderEvent::Exited { error: None });
                    break;
                }
            }
        });
        Ok(Session {
            commands,
            events: event_rx,
            control: self
                .control
                .clone()
                .map(|control| control as Arc<dyn SessionControl>),
        })
    }
}

struct Harness {
    running: Running,
    daemon: Arc<Daemon>,
    client: Client,
    cwd: std::path::PathBuf,
    control: Arc<TestControl>,
    starts: Arc<AtomicUsize>,
}

async fn harness() -> Harness {
    harness_in(None).await
}

async fn harness_in(home: Option<std::path::PathBuf>) -> Harness {
    let cwd = std::env::temp_dir().join(format!("burrow-control-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&cwd).unwrap();
    let mut config = Config::ephemeral();
    config.home = home;
    let daemon = match config.home.clone() {
        Some(_) => Daemon::open(config).expect("open"),
        None => Daemon::new(config),
    };
    let starts = Arc::new(AtomicUsize::new(0));
    let control = Arc::new(TestControl::new());
    daemon.agents.register(Arc::new(ControlProvider {
        id: "control".into(),
        control: Some(control.clone()),
        starts: starts.clone(),
    }));
    daemon.agents.register(Arc::new(ControlProvider {
        id: "nocontrol".into(),
        control: None,
        starts: starts.clone(),
    }));
    daemon.agents.register(Arc::new(EchoProvider::default()));
    let running = start(daemon.clone()).await.expect("start");
    let client = Client::connect(&running.local_addr.to_string())
        .await
        .expect("connect");
    Harness {
        running,
        daemon,
        client,
        cwd,
        control,
        starts,
    }
}

impl Harness {
    async fn create(&mut self, provider: &str) -> String {
        let created = self
            .client
            .request(
                json!({"type": "agent.create.request", "labels": {},
                       "config": {"provider": provider, "cwd": self.cwd.to_string_lossy()}}),
                WAIT,
            )
            .await
            .expect("create");
        assert!(created["error"].is_null(), "{created}");
        created["agent"]["id"].as_str().unwrap().to_string()
    }

    fn row(&self, parent: &str, subagent: &str, provider: &str, control_id: Option<&str>) {
        burrow_daemon::subagents::apply_provider_event(
            &self.daemon,
            parent,
            SubagentEvent::Upsert(SubagentUpsert {
                id: subagent.into(),
                provider: provider.into(),
                status: Some(SubagentStatus::Running),
                control_id: control_id.map(|id| Some(id.to_string())),
                timestamp: Some("2026-01-01T00:00:00.000Z".into()),
                ..SubagentUpsert::default()
            }),
        );
    }

    async fn control(&mut self, parent: &str, subagent: &str, action: &str) -> Value {
        self.client
            .request(
                json!({"type": "agent.provider_subagents.control.request",
                       "parentAgentId": parent, "subagentId": subagent, "action": action}),
                WAIT,
            )
            .await
            .expect("control response")
    }

    async fn stop(self) {
        drop(self.client);
        self.running.shutdown().await;
        self.daemon.close().unwrap();
        let _ = std::fs::remove_dir_all(&self.cwd);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn control_success_carries_accepted_error_ok_and_live_capabilities() {
    let mut h = harness().await;
    let parent = h.create("control").await;
    h.row(&parent, "sub-1", "control", Some("run-1"));
    h.control.set_outcome(SubagentControlOutcome::Ok {
        id: "run-1".into(),
        status: SubagentStatus::Canceled,
    });
    h.control.set_list(Ok(vec![SubagentControlEntry {
        id: "run-1".into(),
        status: SubagentStatus::Canceled,
        capabilities: vec!["stop".into(), "background".into()],
    }]));
    let reply = h.control(&parent, "sub-1", "stop").await;
    let payload = &reply;
    assert_eq!(payload["parentAgentId"], parent.as_str());
    assert_eq!(payload["subagentId"], "sub-1");
    assert_eq!(payload["action"], "stop");
    assert_eq!(payload["accepted"], true);
    assert!(payload["error"].is_null());
    assert_eq!(payload["ok"], true);
    assert_eq!(payload["status"], "canceled");
    assert_eq!(payload["capabilities"], json!(["stop", "background"]));
    assert!(payload.get("code").is_none());
    assert!(payload.get("reason").is_none());
    assert_eq!(
        h.control.calls.lock().unwrap().last().unwrap(),
        "stop:run-1"
    );
    let updated = h
        .daemon
        .read(|store| store.subagents.get(&parent, "sub-1"))
        .unwrap();
    assert_eq!(
        updated.status,
        burrow_protocol::subagents::ProviderSubagentStatus::Canceled
    );
    assert_eq!(
        updated.capabilities,
        Some(vec!["stop".to_string(), "background".to_string()])
    );
    assert!(updated.control_channel);
    let listed = h
        .client
        .request(
            json!({"type": "agent.provider_subagents.list.request", "parentAgentId": parent}),
            WAIT,
        )
        .await
        .expect("list");
    assert_eq!(
        listed["subagents"][0]["capabilities"],
        json!(["stop", "background"])
    );
    assert_eq!(listed["subagents"][0]["controlChannel"], true);

    // A failed capability refresh keeps the provider's status and omits capabilities.
    h.control.set_list(Err("list failed".into()));
    h.control.set_outcome(SubagentControlOutcome::Ok {
        id: "run-1".into(),
        status: SubagentStatus::Completed,
    });
    let reply = h.control(&parent, "sub-1", "background").await;
    let payload = &reply;
    assert_eq!(payload["accepted"], true);
    assert_eq!(payload["ok"], true);
    assert_eq!(payload["status"], "completed");
    assert!(payload.get("capabilities").is_none());
    h.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn list_and_timeline_refresh_live_capabilities_and_clear_missing_rows() {
    let mut h = harness().await;
    let parent = h.create("control").await;
    h.row(&parent, "sub-1", "control", Some("run-1"));
    h.control.set_list(Ok(vec![SubagentControlEntry {
        id: "run-1".into(),
        status: SubagentStatus::Running,
        capabilities: vec!["stop".into()],
    }]));

    let listed = h
        .client
        .request(
            json!({"type": "agent.provider_subagents.list.request", "parentAgentId": parent}),
            WAIT,
        )
        .await
        .expect("list");
    assert_eq!(listed["subagents"][0]["capabilities"], json!(["stop"]));
    assert_eq!(listed["subagents"][0]["controlChannel"], true);
    let stored = h
        .daemon
        .read(|store| store.subagents.get(&parent, "sub-1"))
        .unwrap();
    assert_eq!(stored.capabilities, Some(vec!["stop".to_string()]));
    assert!(stored.control_channel);

    h.control.set_list(Ok(vec![SubagentControlEntry {
        id: "run-1".into(),
        status: SubagentStatus::Running,
        capabilities: vec!["background".into()],
    }]));
    let timeline = h
        .client
        .request(
            json!({"type": "agent.provider_subagents.timeline.get.request",
                   "parentAgentId": parent, "subagentId": "sub-1"}),
            WAIT,
        )
        .await
        .expect("timeline");
    assert_eq!(
        timeline["descriptor"]["capabilities"],
        json!(["background"])
    );
    assert_eq!(timeline["descriptor"]["controlChannel"], true);

    // A successful listing that drops the run clears the stale offer.
    h.control.set_list(Ok(Vec::new()));
    let listed = h
        .client
        .request(
            json!({"type": "agent.provider_subagents.list.request", "parentAgentId": parent}),
            WAIT,
        )
        .await
        .expect("list");
    assert_eq!(listed["subagents"][0]["capabilities"], json!([]));
    assert_eq!(listed["subagents"][0]["controlChannel"], true);
    let stored = h
        .daemon
        .read(|store| store.subagents.get(&parent, "sub-1"))
        .unwrap();
    assert_eq!(stored.capabilities, Some(Vec::new()));

    // A failed listing keeps the last offer; a missing live channel clears it.
    h.control.set_list(Ok(vec![SubagentControlEntry {
        id: "run-1".into(),
        status: SubagentStatus::Running,
        capabilities: vec!["stop".into()],
    }]));
    let _ = h
        .client
        .request(
            json!({"type": "agent.provider_subagents.list.request", "parentAgentId": parent}),
            WAIT,
        )
        .await
        .expect("list");
    h.control.set_list(Err("list failed".into()));
    let listed = h
        .client
        .request(
            json!({"type": "agent.provider_subagents.list.request", "parentAgentId": parent}),
            WAIT,
        )
        .await
        .expect("list");
    assert_eq!(listed["subagents"][0]["capabilities"], json!(["stop"]));
    assert_eq!(listed["subagents"][0]["controlChannel"], true);

    h.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn successful_control_with_missing_row_clears_capabilities() {
    let mut h = harness().await;
    let parent = h.create("control").await;
    h.row(&parent, "sub-1", "control", Some("run-1"));
    h.control.set_list(Ok(vec![SubagentControlEntry {
        id: "run-1".into(),
        status: SubagentStatus::Running,
        capabilities: vec!["stop".into()],
    }]));
    let _ = h
        .client
        .request(
            json!({"type": "agent.provider_subagents.list.request", "parentAgentId": parent}),
            WAIT,
        )
        .await
        .expect("list");

    h.control.set_outcome(SubagentControlOutcome::Ok {
        id: "run-1".into(),
        status: SubagentStatus::Completed,
    });
    h.control.set_list(Ok(Vec::new()));
    let reply = h.control(&parent, "sub-1", "stop").await;
    assert_eq!(reply["accepted"], true);
    assert_eq!(reply["ok"], true);
    assert_eq!(reply["status"], "completed");
    assert_eq!(reply["capabilities"], json!([]));
    let stored = h
        .daemon
        .read(|store| store.subagents.get(&parent, "sub-1"))
        .unwrap();
    assert_eq!(stored.capabilities, Some(Vec::new()));
    assert_eq!(
        stored.status,
        burrow_protocol::subagents::ProviderSubagentStatus::Completed
    );
    h.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn control_returning_to_running_clears_archived_at() {
    let mut h = harness().await;
    let parent = h.create("control").await;
    burrow_daemon::subagents::apply_provider_event(
        &h.daemon,
        &parent,
        SubagentEvent::Upsert(SubagentUpsert {
            id: "done".into(),
            provider: "control".into(),
            status: Some(SubagentStatus::Completed),
            control_id: Some(Some("run-1".into())),
            timestamp: Some("2026-01-01T00:00:00.000Z".into()),
            ..SubagentUpsert::default()
        }),
    );
    let archived = h
        .client
        .request(
            json!({"type": "agent.provider_subagents.archive.request", "parentAgentId": parent}),
            WAIT,
        )
        .await
        .expect("archive");
    assert!(
        archived["archived"][0]["archivedAt"].is_string(),
        "{archived}"
    );
    assert!(
        h.daemon
            .read(|store| store.subagents.get(&parent, "done"))
            .unwrap()
            .archived_at
            .is_some()
    );

    h.control.set_outcome(SubagentControlOutcome::Ok {
        id: "run-1".into(),
        status: SubagentStatus::Running,
    });
    h.control.set_list(Ok(vec![SubagentControlEntry {
        id: "run-1".into(),
        status: SubagentStatus::Running,
        capabilities: vec!["stop".into()],
    }]));
    let reply = h.control(&parent, "done", "background").await;
    assert_eq!(reply["accepted"], true, "{reply}");
    assert_eq!(reply["status"], "running");
    let stored = h
        .daemon
        .read(|store| store.subagents.get(&parent, "done"))
        .unwrap();
    assert_eq!(stored.archived_at, None);
    assert_eq!(
        stored.status,
        burrow_protocol::subagents::ProviderSubagentStatus::Running
    );
    let listed = h
        .client
        .request(
            json!({"type": "agent.provider_subagents.list.request", "parentAgentId": parent}),
            WAIT,
        )
        .await
        .expect("list");
    assert_eq!(listed["subagents"][0]["id"], "done");
    assert_eq!(listed["subagents"][0]["archivedAt"], Value::Null);
    h.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn control_refusal_codes_and_provider_refusals_use_the_shared_envelope() {
    let mut h = harness().await;
    let parent = h.create("control").await;
    h.row(&parent, "sub-1", "control", Some("run-1"));
    h.row(&parent, "no-id", "control", None);

    let missing = h.control(&parent, "gone", "stop").await;
    assert_eq!(
        missing,
        json!({
            "requestId": missing["requestId"],
            "parentAgentId": parent,
            "subagentId": "gone",
            "action": "stop",
            "accepted": false,
            "error": "This subagent is no longer listed for the agent.",
            "ok": false,
            "code": "subagent_missing",
            "reason": "This subagent is no longer listed for the agent.",
        })
    );

    let no_id = h.control(&parent, "no-id", "stop").await;
    assert_eq!(no_id["code"], "no_control_id");
    assert_eq!(no_id["accepted"], false);
    assert_eq!(no_id["ok"], false);
    assert_eq!(
        no_id["error"],
        "Provider 'control' reports this subagent without a way to control it."
    );

    h.control.set_outcome(SubagentControlOutcome::Refused {
        id: "run-1".into(),
        code: Some("unsupported_version".into()),
        reason: "Pi subagent control does not support protocol version 2".into(),
    });
    let unsupported = h.control(&parent, "sub-1", "background").await;
    assert_eq!(
        unsupported,
        json!({
            "requestId": unsupported["requestId"],
            "parentAgentId": parent,
            "subagentId": "sub-1",
            "action": "background",
            "accepted": false,
            "error": "Pi subagent control does not support protocol version 2",
            "ok": false,
            "code": "unsupported_version",
            "reason": "Pi subagent control does not support protocol version 2",
        })
    );

    h.control.set_outcome(SubagentControlOutcome::Refused {
        id: "run-1".into(),
        code: None,
        reason: "run-1 already finished — nothing to background".into(),
    });
    let refused = h.control(&parent, "sub-1", "background").await;
    assert_eq!(refused["accepted"], false);
    assert_eq!(refused["ok"], false);
    assert!(refused.get("code").is_none());
    assert_eq!(
        refused["reason"],
        "run-1 already finished — nothing to background"
    );
    assert_eq!(
        refused["error"],
        "run-1 already finished — nothing to background"
    );

    // A provider with no control handle.
    let plain = h.create("nocontrol").await;
    h.row(&plain, "sub-1", "nocontrol", Some("run-1"));
    let no_channel = h.control(&plain, "sub-1", "stop").await;
    assert_eq!(no_channel["code"], "no_control_channel");
    assert_eq!(
        no_channel["reason"],
        "Provider 'nocontrol' does not expose subagent controls."
    );
    assert_eq!(no_channel["accepted"], false);
    assert_eq!(no_channel["ok"], false);

    // Unknown parent.
    let unknown = h.control("nope", "sub-1", "stop").await;
    assert_eq!(unknown["accepted"], false);
    assert_eq!(unknown["ok"], false);
    assert!(unknown.get("code").is_none());
    assert_eq!(unknown["error"], "Agent not found: nope");
    h.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn control_on_stored_closed_parent_is_refused_without_spawning_a_session() {
    let home = std::env::temp_dir().join(format!("burrow-control-home-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&home).unwrap();
    let parent;
    {
        let mut h = harness_in(Some(home.clone())).await;
        parent = h.create("control").await;
        h.row(&parent, "sub-1", "control", Some("run-1"));
        assert_eq!(h.starts.load(Ordering::SeqCst), 1);
        h.stop().await;
    }

    let mut h = harness_in(Some(home.clone())).await;
    assert!(!h.daemon.agents.is_live(&parent));
    assert_eq!(h.starts.load(Ordering::SeqCst), 0);
    let refused = h.control(&parent, "sub-1", "stop").await;
    assert_eq!(refused["ok"], false, "{refused}");
    assert_eq!(refused["accepted"], false, "{refused}");
    assert_eq!(refused["code"], "no_control_channel", "{refused}");
    assert_eq!(
        refused["reason"],
        "Provider 'control' does not expose subagent controls."
    );
    assert_eq!(
        h.starts.load(Ordering::SeqCst),
        0,
        "control request must not restore the provider session"
    );
    assert!(!h.daemon.agents.is_live(&parent));
    h.stop().await;
    let _ = std::fs::remove_dir_all(&home);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn invalid_control_requests_are_unknown_schema() {
    let mut h = harness().await;
    let parent = h.create("control").await;
    let error = h
        .client
        .request(
            json!({"type": "agent.provider_subagents.control.request",
                   "parentAgentId": parent, "subagentId": "sub-1", "action": "kill"}),
            WAIT,
        )
        .await
        .expect_err("invalid action");
    assert!(error.contains("Unknown request"), "{error}");
    h.stop().await;
}
