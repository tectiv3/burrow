//! Unit 5: tracked steers, withdrawal, undelivered rows, and turn metrics on
//! both wire surfaces.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use burrow_daemon::{Config, Daemon, Running, start};
use burrow_protocol::barrier::Barriers;
use burrow_provider::controlled::{
    ControlledProvider, ControlledSteer, ControlledSteerCall, Controller, Sessions,
};
use burrow_provider::metrics::AgentMetric;
use burrow_provider::{ProviderEvent, SteerAnswer};
use paseo_client::{Client, ConnState, Event, EventReceiver};
use serde_json::{Value, json};
use tokio::time::timeout;

const WAIT: Duration = Duration::from_secs(10);

struct Harness {
    running: Running,
    daemon: Arc<Daemon>,
    client: Client,
    events: EventReceiver,
    sessions: Sessions,
    provider: String,
    steer_control: ControlledSteer,
    cwd: PathBuf,
    barriers: Barriers,
}

async fn harness() -> Harness {
    harness_with(Config::ephemeral()).await
}

async fn harness_with(config: Config) -> Harness {
    let (controlled, sessions) = ControlledProvider::new("controlled");
    harness_provider(config, controlled, sessions).await
}

async fn harness_pi() -> Harness {
    let (controlled, sessions) = ControlledProvider::new("pi");
    harness_provider(Config::ephemeral(), controlled, sessions).await
}

async fn harness_provider(
    config: Config,
    controlled: ControlledProvider,
    sessions: Sessions,
) -> Harness {
    let provider = controlled.id().to_string();
    let steer_control = controlled.steer_control();
    let cwd =
        std::env::temp_dir().join(format!("burrow-steers-{}", burrow_daemon::ids::agent_id()));
    std::fs::create_dir_all(&cwd).unwrap();
    let barriers = config.barriers.clone();
    let daemon = Daemon::new(config);
    daemon.agents.register(Arc::new(controlled));
    let running = start(daemon.clone()).await.unwrap();
    let client = Client::connect(paseo_client::Config::new(
        running.local_addr.to_string(),
        paseo_client::generate_client_id(),
    ));
    let events = client.events();
    timeout(WAIT, async {
        loop {
            if let Event::State(ConnState::Connected(_)) = events.recv().await.unwrap() {
                return;
            }
        }
    })
    .await
    .expect("connected");
    Harness {
        running,
        daemon,
        client,
        events,
        sessions,
        provider,
        steer_control,
        cwd,
        barriers,
    }
}

impl Harness {
    async fn request(&self, message: Value) -> Value {
        self.client.request(message).await.expect("request")
    }

    async fn create(&self, model: Option<&str>) -> String {
        let mut config = json!({"provider": self.provider, "cwd": self.cwd.to_string_lossy()});
        if let Some(model) = model {
            config["model"] = model.into();
        }
        let reply = self
            .request(json!({"type": "agent.create.request", "labels": {}, "config": config}))
            .await;
        assert!(reply["error"].is_null(), "{reply}");
        let id = reply["agent"]["id"].as_str().unwrap().to_string();
        self.request(json!({"type": "agent.timeline.set_subscription.request", "agentIds": [id]}))
            .await;
        id
    }

    async fn fetch(&self, agent: &str) -> Value {
        self.request(json!({"type": "fetch_agent_request", "agentId": agent}))
            .await["agent"]
            .clone()
    }

    async fn until_agent(&self, agent: &str, what: &str, holds: impl Fn(&Value) -> bool) -> Value {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            let snapshot = self.fetch(agent).await;
            if holds(&snapshot) {
                return snapshot;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "{what}: not within 5s; snapshot {snapshot}"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    async fn timeline(&self, agent: &str) -> Vec<Value> {
        let page = self
            .request(json!({
                "type": "fetch_agent_timeline_request", "agentId": agent,
                "direction": "tail", "limit": 100, "projection": "canonical"
            }))
            .await;
        page["entries"].as_array().unwrap().clone()
    }

    async fn until_event(&self, what: &str, matches: impl Fn(&Value) -> bool) -> Vec<Value> {
        let mut seen = Vec::new();
        timeout(WAIT, async {
            loop {
                if let Event::Message(message) = self.events.recv().await.unwrap() {
                    let hit = matches(&message);
                    seen.push(message);
                    if hit {
                        return;
                    }
                }
            }
        })
        .await
        .unwrap_or_else(|_| panic!("no {what} within {WAIT:?}; saw {seen:#?}"));
        seen
    }

    async fn until_steer_calls(
        &self,
        what: &str,
        holds: impl Fn(&[ControlledSteerCall]) -> bool,
    ) -> Vec<ControlledSteerCall> {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            let calls = self.steer_control.calls();
            if holds(&calls) {
                return calls;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "{what}: not within 5s; calls {calls:?}"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    async fn running_turn(&mut self) -> (String, Controller, String) {
        let agent = self.create(None).await;
        let sent = self.request(person(&agent, "start", "m-start")).await;
        assert_eq!(sent["accepted"], true, "{sent}");
        let mut cli = self.sessions.next().await;
        let turn = cli.prompt().await.turn_id;
        cli.started(&turn);
        (agent, cli, turn)
    }

    async fn stop(self) {
        drop(self.client);
        self.running.shutdown().await;
        self.daemon.close().unwrap();
        let _ = std::fs::remove_dir_all(&self.cwd);
    }
}

fn person(agent: &str, text: &str, id: &str) -> Value {
    json!({
        "type": "send_agent_message_request", "agentId": agent, "text": text,
        "messageId": id
    })
}

fn tracked_steer(agent: &str, text: &str, id: &str) -> Value {
    json!({
        "type": "send_agent_message_request", "agentId": agent, "text": text,
        "messageId": id, "activeTurnBehavior": "steer", "trackSteer": true
    })
}

fn withdraw(agent: &str, id: &str, request: &str) -> Value {
    json!({
        "type": "agent.steer.withdraw.request", "agentId": agent,
        "messageId": id, "requestId": request
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tracked_steer_waits_for_turn_end_then_starts_the_next_turn() {
    let mut h = harness().await;
    let (agent, mut cli, turn) = h.running_turn().await;
    let reply = h
        .request(tracked_steer(&agent, "steer me", "m-steer"))
        .await;
    assert_eq!(reply["accepted"], true, "{reply}");
    let snapshot = h
        .until_agent(&agent, "waiting steer", |a| {
            a["waitingSteers"].as_array().is_some_and(|list| {
                list.len() == 1
                    && list[0]["messageId"] == "m-steer"
                    && list[0]["text"] == "steer me"
                    && list[0]["sentAt"].is_string()
            })
        })
        .await;
    assert_eq!(snapshot["waitingSteers"].as_array().unwrap().len(), 1);
    assert!(
        cli.try_command().is_none(),
        "no immediate steer reached the provider"
    );

    cli.complete(&turn);
    let next = cli.prompt().await;
    assert!(next.text.contains("steer me"), "{next:?}");
    cli.started(&next.turn_id);
    h.until_agent(&agent, "waiting clears", |a| {
        a["waitingSteers"]
            .as_array()
            .is_none_or(|list| list.is_empty())
    })
    .await;
    let entries = h.timeline(&agent).await;
    assert!(entries.iter().any(|entry| {
        entry["item"]["type"] == "user_message"
            && entry["item"]["messageId"] == "m-steer"
            && entry["item"]["text"] == "steer me"
    }));
    h.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn withdrawing_a_held_steer_removes_it_and_reports_reasons() {
    let mut h = harness().await;
    let (agent, mut cli, turn) = h.running_turn().await;
    h.request(tracked_steer(&agent, "take me back", "m-withdraw"))
        .await;
    h.until_agent(&agent, "waiting steer", |a| {
        a["waitingSteers"]
            .as_array()
            .is_some_and(|list| list.iter().any(|s| s["messageId"] == "m-withdraw"))
    })
    .await;
    let response = h.request(withdraw(&agent, "m-withdraw", "w1")).await;
    assert_eq!(response["requestId"], "w1", "{response}");
    assert_eq!(response["agentId"], agent.as_str(), "{response}");
    assert_eq!(response["messageId"], "m-withdraw", "{response}");
    assert_eq!(response["withdrawn"], true, "{response}");
    assert_eq!(response["error"], Value::Null, "{response}");
    assert!(response.get("reason").is_none(), "{response}");
    h.until_agent(&agent, "waiting clear", |a| {
        a["waitingSteers"]
            .as_array()
            .is_none_or(|list| list.is_empty())
    })
    .await;

    let again = h.request(withdraw(&agent, "m-withdraw", "w2")).await;
    assert_eq!(again["withdrawn"], false, "{again}");
    assert_eq!(again["reason"], "not_found", "{again}");
    assert_eq!(again["error"], Value::Null, "{again}");
    let unknown = h.request(withdraw(&agent, "missing", "w3")).await;
    assert_eq!(unknown["withdrawn"], false, "{unknown}");
    assert_eq!(unknown["reason"], "not_found", "{unknown}");
    let bad_agent = h.request(withdraw("no-such-agent", "m1", "w4")).await;
    assert_eq!(bad_agent["withdrawn"], false, "{bad_agent}");
    assert_eq!(bad_agent["reason"], "error", "{bad_agent}");
    assert!(bad_agent["error"].is_string(), "{bad_agent}");

    cli.complete(&turn);
    assert_eq!(
        h.request(person(&agent, "sentinel after withdraw", "m-sentinel"))
            .await["accepted"],
        true
    );
    let sentinel = cli.prompt().await;
    assert!(
        sentinel.text.contains("sentinel after withdraw")
            && !sentinel.text.contains("take me back"),
        "withdrawn steer was delivered: {sentinel:?}"
    );
    cli.started(&sentinel.turn_id);
    cli.complete(&sentinel.turn_id);
    h.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn withdrawing_a_held_steer_can_be_refused_by_the_provider() {
    let (controlled, sessions) = ControlledProvider::refusing_steer_withdraw("controlled");
    let mut h = harness_provider(Config::ephemeral(), controlled, sessions).await;
    let (agent, mut cli, turn) = h.running_turn().await;
    h.request(tracked_steer(&agent, "kept steer", "m-refused"))
        .await;
    h.until_agent(&agent, "waiting steer", |a| {
        a["waitingSteers"]
            .as_array()
            .is_some_and(|list| list.iter().any(|s| s["messageId"] == "m-refused"))
    })
    .await;
    let refused = h.request(withdraw(&agent, "m-refused", "w-refused")).await;
    assert_eq!(refused["withdrawn"], false, "{refused}");
    assert_eq!(refused["reason"], "refused", "{refused}");
    assert_eq!(refused["error"], Value::Null, "{refused}");
    let snapshot = h.fetch(&agent).await;
    assert!(
        snapshot["waitingSteers"]
            .as_array()
            .is_some_and(|list| list.iter().any(|s| s["messageId"] == "m-refused")),
        "a refused steer must stay waiting: {snapshot}"
    );

    cli.complete(&turn);
    let next = cli.prompt().await;
    assert!(next.text.contains("kept steer"), "{next:?}");
    cli.started(&next.turn_id);
    cli.complete(&next.turn_id);
    h.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stop_drops_held_steers_with_undelivered_rows() {
    let mut h = harness().await;
    let (agent, mut cli, turn) = h.running_turn().await;
    h.request(tracked_steer(&agent, "never delivered", "m-drop"))
        .await;
    h.until_agent(&agent, "waiting steer", |a| {
        a["waitingSteers"]
            .as_array()
            .is_some_and(|list| list.iter().any(|s| s["messageId"] == "m-drop"))
    })
    .await;
    let stop = tokio::spawn({
        let address = h.running.local_addr.to_string();
        let agent = agent.clone();
        async move {
            let client = Client::connect(paseo_client::Config::new(
                address,
                paseo_client::generate_client_id(),
            ));
            client
                .request(json!({
                    "type": "cancel_agent_request", "agentId": agent,
                    "requestId": "stop-1"
                }))
                .await
                .expect("cancel")
        }
    });
    let interrupt = cli.interrupt().await;
    assert_eq!(interrupt.as_deref(), Some(turn.as_str()));
    cli.canceled(&turn);
    let stopped = timeout(WAIT, stop).await.unwrap().unwrap();
    assert_eq!(stopped["error"], Value::Null, "{stopped}");
    assert_eq!(stopped["agent"]["status"], "idle", "{stopped}");
    h.until_agent(&agent, "waiting clear", |a| {
        a["waitingSteers"]
            .as_array()
            .is_none_or(|list| list.is_empty())
    })
    .await;
    let entries = h.timeline(&agent).await;
    assert!(
        entries.iter().any(|entry| {
            entry["item"]["type"] == "user_message"
                && entry["item"]["messageId"] == "m-drop"
                && entry["item"]["text"] == "never delivered"
                && entry["item"]["undelivered"] == true
        }),
        "{entries:#?}"
    );
    assert_eq!(
        h.request(person(&agent, "sentinel after stop", "m-sentinel-stop"))
            .await["accepted"],
        true
    );
    let sentinel = cli.prompt().await;
    assert!(
        sentinel.text.contains("sentinel after stop") && !sentinel.text.contains("never delivered"),
        "dropped steer was delivered: {sentinel:?}"
    );
    cli.started(&sentinel.turn_id);
    cli.complete(&sentinel.turn_id);
    h.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn turn_metrics_reach_the_live_event_and_the_footer_row() {
    let mut h = harness().await;
    let agent = h.create(Some("test-model")).await;
    let sent = h.request(person(&agent, "go", "m-go")).await;
    assert_eq!(sent["accepted"], true, "{sent}");
    let mut cli = h.sessions.next().await;
    let turn = cli.prompt().await.turn_id;
    cli.started(&turn);
    cli.reply(&turn, "Done");
    cli.emit(burrow_provider::ProviderEvent::TurnCompleted {
        turn: Some(turn.clone()),
        usage: None,
        metrics: vec![
            AgentMetric::plain("Speed", "~150 tok/s"),
            AgentMetric {
                label: "Cache".into(),
                value: "75%".into(),
                tone: Some(burrow_provider::metrics::MetricTone::Ok),
            },
        ],
    });
    let seen = h
        .until_event("turn_completed", |message| {
            message["type"] == "agent_stream"
                && message["payload"]["event"]["type"] == "turn_completed"
        })
        .await;
    let completed = seen
        .iter()
        .find(|m| m["type"] == "agent_stream" && m["payload"]["event"]["type"] == "turn_completed")
        .expect("turn_completed");
    assert_eq!(
        completed["payload"]["event"]["metrics"],
        json!([
            {"label": "Model", "value": "test-model"},
            {"label": "Speed", "value": "~150 tok/s"},
            {"label": "Cache", "value": "75%", "tone": "ok"}
        ])
    );
    let entries = h.timeline(&agent).await;
    let footer = entries
        .iter()
        .find(|entry| entry["item"]["type"] == "assistant_message")
        .expect("assistant footer");
    assert_eq!(
        footer["turnMetrics"],
        json!([
            {"label": "Model", "value": "test-model"},
            {"label": "Speed", "value": "~150 tok/s"},
            {"label": "Cache", "value": "75%", "tone": "ok"}
        ])
    );
    let user_row = entries
        .iter()
        .find(|entry| entry["item"]["type"] == "user_message")
        .expect("user row");
    assert!(user_row.get("turnMetrics").is_none(), "{user_row}");
    h.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn held_steers_are_released_one_per_turn_boundary() {
    let mut h = harness().await;
    let (agent, mut cli, turn) = h.running_turn().await;
    h.request(tracked_steer(&agent, "first steer", "m-one"))
        .await;
    h.request(tracked_steer(&agent, "second steer", "m-two"))
        .await;
    h.until_agent(&agent, "two waiting", |a| {
        a["waitingSteers"]
            .as_array()
            .is_some_and(|list| list.len() == 2)
    })
    .await;

    cli.complete(&turn);
    let first = cli.prompt().await;
    assert!(first.text.contains("first steer"), "{first:?}");
    assert!(!first.text.contains("second steer"), "{first:?}");
    cli.started(&first.turn_id);
    h.until_agent(&agent, "one waiting left", |a| {
        a["waitingSteers"]
            .as_array()
            .is_some_and(|list| list.len() == 1 && list[0]["messageId"] == "m-two")
    })
    .await;
    assert!(cli.try_command().is_none(), "second steer went early");

    cli.complete(&first.turn_id);
    let second = cli.prompt().await;
    assert!(second.text.contains("second steer"), "{second:?}");
    cli.started(&second.turn_id);
    h.until_agent(&agent, "waiting clear", |a| {
        a["waitingSteers"]
            .as_array()
            .is_none_or(|list| list.is_empty())
    })
    .await;
    h.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn footer_turn_metrics_survive_a_restart() {
    let home = std::env::temp_dir().join(format!("burrow-steers-home-{}", uuid::Uuid::new_v4()));
    let cwd = std::env::temp_dir().join(format!("burrow-steers-cwd-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&home).unwrap();
    std::fs::create_dir_all(&cwd).unwrap();
    let config = || {
        let mut config = Config::ephemeral();
        config.home = Some(home.clone());
        config
    };
    let daemon = Daemon::open(config()).unwrap();
    let (controlled, mut sessions) = ControlledProvider::new("controlled");
    daemon.agents.register(Arc::new(controlled));
    let running = start(daemon.clone()).await.unwrap();
    let client = Client::connect(paseo_client::Config::new(
        running.local_addr.to_string(),
        paseo_client::generate_client_id(),
    ));
    let events = client.events();
    timeout(WAIT, async {
        loop {
            if let Event::State(ConnState::Connected(_)) = events.recv().await.unwrap() {
                return;
            }
        }
    })
    .await
    .expect("connected");
    let created = client
        .request(json!({
            "type": "agent.create.request", "labels": {},
            "config": {"provider": "controlled", "cwd": cwd.to_string_lossy(), "model": "test-model"}
        }))
        .await
        .expect("create");
    let agent = created["agent"]["id"].as_str().unwrap().to_string();
    client
        .request(json!({"type": "agent.timeline.set_subscription.request", "agentIds": [agent]}))
        .await
        .expect("subscribe");
    client
        .request(person(&agent, "go", "m-go"))
        .await
        .expect("send");
    let mut cli = sessions.next().await;
    let turn = cli.prompt().await.turn_id;
    cli.started(&turn);
    cli.reply(&turn, "Done");
    cli.emit(burrow_provider::ProviderEvent::TurnCompleted {
        turn: Some(turn.clone()),
        usage: None,
        metrics: vec![AgentMetric::plain("Speed", "~150 tok/s")],
    });
    let events = events;
    timeout(WAIT, async {
        loop {
            if let Event::Message(message) = events.recv().await.unwrap()
                && message["type"] == "agent_stream"
                && message["payload"]["event"]["type"] == "turn_completed"
            {
                return;
            }
        }
    })
    .await
    .expect("turn_completed");
    drop(client);
    running.shutdown().await;
    daemon.close().unwrap();

    let daemon = Daemon::open(config()).unwrap();
    let (controlled, _sessions) = ControlledProvider::new("controlled");
    daemon.agents.register(Arc::new(controlled));
    let running = start(daemon.clone()).await.unwrap();
    let client = Client::connect(paseo_client::Config::new(
        running.local_addr.to_string(),
        paseo_client::generate_client_id(),
    ));
    let events = client.events();
    timeout(WAIT, async {
        loop {
            if let Event::State(ConnState::Connected(_)) = events.recv().await.unwrap() {
                return;
            }
        }
    })
    .await
    .expect("reconnected");
    let page = client
        .request(json!({
            "type": "fetch_agent_timeline_request", "agentId": agent,
            "direction": "tail", "limit": 100, "projection": "canonical"
        }))
        .await
        .expect("timeline");
    let footer = page["entries"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["item"]["type"] == "assistant_message")
        .expect("footer");
    assert_eq!(
        footer["turnMetrics"],
        json!([
            {"label": "Model", "value": "test-model"},
            {"label": "Speed", "value": "~150 tok/s"}
        ])
    );
    drop(client);
    running.shutdown().await;
    daemon.close().unwrap();
    let _ = std::fs::remove_dir_all(&home);
    let _ = std::fs::remove_dir_all(&cwd);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tracked_steer_failure_records_undelivered_before_terminal_event() {
    let mut h = harness().await;
    let (agent, cli, turn) = h.running_turn().await;
    let first = h.request(tracked_steer(&agent, "doomed", "m-doomed")).await;
    assert_eq!(first["accepted"], true, "{first}");
    let duplicate = h.request(tracked_steer(&agent, "doomed", "m-doomed")).await;
    assert_eq!(duplicate["accepted"], true, "{duplicate}");
    assert_eq!(duplicate["disposition"], "duplicate", "{duplicate}");
    h.until_agent(&agent, "one waiting", |a| {
        a["waitingSteers"]
            .as_array()
            .is_some_and(|list| list.len() == 1)
    })
    .await;

    cli.fail(&turn, "boom");
    h.until_event("turn_failed", |message| {
        message["type"] == "agent_stream" && message["payload"]["event"]["type"] == "turn_failed"
    })
    .await;
    let snapshot = h.fetch(&agent).await;
    assert!(
        snapshot["waitingSteers"]
            .as_array()
            .is_none_or(|list| list.is_empty()),
        "waitingSteers was stale at turn_failed: {snapshot}"
    );
    let entries = h.timeline(&agent).await;
    let undelivered: Vec<_> = entries
        .iter()
        .filter(|entry| {
            entry["item"]["type"] == "user_message" && entry["item"]["undelivered"] == true
        })
        .collect();
    assert_eq!(undelivered.len(), 1, "{entries:#?}");
    assert_eq!(undelivered[0]["item"]["messageId"], "m-doomed");
    h.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn withdrawing_a_released_then_read_steer_reports_its_state() {
    let mut h = harness().await;
    let (agent, mut cli, turn) = h.running_turn().await;
    h.request(tracked_steer(&agent, "stateful", "m-state"))
        .await;
    h.until_agent(&agent, "waiting steer", |a| {
        a["waitingSteers"]
            .as_array()
            .is_some_and(|list| list.iter().any(|s| s["messageId"] == "m-state"))
    })
    .await;
    let gate = h.barriers.arm("queue-drain");
    cli.complete(&turn);
    tokio::time::timeout(Duration::from_secs(10), gate.reached())
        .await
        .expect("the released prompt never reached the pump");

    let released = h.request(withdraw(&agent, "m-state", "w-released")).await;
    assert_eq!(released["withdrawn"], false, "{released}");
    assert_eq!(released["reason"], "released", "{released}");
    gate.release();

    let next = cli.prompt().await;
    assert!(next.text.contains("stateful"), "{next:?}");
    let read = h.request(withdraw(&agent, "m-state", "w-read")).await;
    assert_eq!(read["withdrawn"], false, "{read}");
    assert_eq!(read["reason"], "read", "{read}");
    cli.started(&next.turn_id);
    cli.complete(&next.turn_id);
    h.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn archiving_an_agent_drops_held_steers_with_undelivered_rows() {
    let mut h = harness().await;
    let (agent, cli, turn) = h.running_turn().await;
    h.request(tracked_steer(&agent, "archived steer", "m-archived"))
        .await;
    h.until_agent(&agent, "waiting steer", |a| {
        a["waitingSteers"]
            .as_array()
            .is_some_and(|list| list.iter().any(|s| s["messageId"] == "m-archived"))
    })
    .await;
    let gate = h.barriers.arm("queue-drain");
    cli.complete(&turn);
    tokio::time::timeout(Duration::from_secs(10), gate.reached())
        .await
        .expect("the released prompt never reached the pump");

    let archived = h
        .request(json!({"type": "archive_agent_request", "agentId": agent}))
        .await;
    assert!(archived["archivedAt"].is_string(), "{archived}");
    gate.release();
    let entries = h.timeline(&agent).await;
    assert!(
        entries.iter().any(|entry| {
            entry["item"]["type"] == "user_message"
                && entry["item"]["messageId"] == "m-archived"
                && entry["item"]["undelivered"] == true
        }),
        "{entries:#?}"
    );
    let fetched = h.fetch(&agent).await;
    assert!(
        fetched["waitingSteers"]
            .as_array()
            .is_none_or(|list| list.is_empty()),
        "{fetched}"
    );
    h.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_duplicate_sends_hold_once_and_withdraw_once() {
    let mut h = harness().await;
    let (agent, _cli, _turn) = h.running_turn().await;
    let address = h.running.local_addr.to_string();
    let send = |agent: String| {
        let address = address.clone();
        async move {
            let client = Client::connect(paseo_client::Config::new(
                address,
                paseo_client::generate_client_id(),
            ));
            client
                .request(tracked_steer(&agent, "concurrent", "m-both"))
                .await
                .expect("send")
        }
    };
    let (a, b) = tokio::join!(send(agent.clone()), send(agent.clone()));
    assert_eq!(a["accepted"], true, "{a}");
    assert_eq!(b["accepted"], true, "{b}");
    let mut dispositions = vec![
        a["disposition"].as_str().unwrap().to_string(),
        b["disposition"].as_str().unwrap().to_string(),
    ];
    dispositions.sort();
    assert_eq!(dispositions, ["duplicate", "queued"]);
    h.until_agent(&agent, "one held", |snapshot| {
        snapshot["waitingSteers"]
            .as_array()
            .is_some_and(|list| list.len() == 1)
    })
    .await;

    let withdraw = |agent: String, id: &'static str| {
        let address = address.clone();
        async move {
            let client = Client::connect(paseo_client::Config::new(
                address,
                paseo_client::generate_client_id(),
            ));
            client
                .request(withdraw(&agent, "m-both", id))
                .await
                .expect("withdraw")
        }
    };
    let (w1, w2) = tokio::join!(
        withdraw(agent.clone(), "c-w1"),
        withdraw(agent.clone(), "c-w2")
    );
    let mut results = [
        (w1["withdrawn"].as_bool().unwrap(), w1["reason"].clone()),
        (w2["withdrawn"].as_bool().unwrap(), w2["reason"].clone()),
    ];
    results.sort_by_key(|(withdrawn, _)| *withdrawn);
    assert_eq!(results[0].0, false);
    assert_eq!(results[0].1, "not_found");
    assert_eq!(results[1].0, true);
    h.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn turn_metrics_are_sanitized_in_event_and_footer() {
    let mut h = harness().await;
    let agent = h.create(None).await;
    let sent = h.request(person(&agent, "go", "m-go")).await;
    assert_eq!(sent["accepted"], true, "{sent}");
    let mut cli = h.sessions.next().await;
    let turn = cli.prompt().await.turn_id;
    cli.started(&turn);
    cli.reply(&turn, "Done");
    let long = "x".repeat(300);
    let metrics: Vec<AgentMetric> = (0..40)
        .map(|i| AgentMetric::plain(format!("L{i}"), long.clone()))
        .collect();
    cli.emit(burrow_provider::ProviderEvent::TurnCompleted {
        turn: Some(turn.clone()),
        usage: None,
        metrics,
    });
    let seen = h
        .until_event("turn_completed", |message| {
            message["type"] == "agent_stream"
                && message["payload"]["event"]["type"] == "turn_completed"
        })
        .await;
    let completed = seen
        .iter()
        .find(|m| m["type"] == "agent_stream" && m["payload"]["event"]["type"] == "turn_completed")
        .expect("turn_completed");
    let metrics = completed["payload"]["event"]["metrics"]
        .as_array()
        .expect("metrics");
    assert_eq!(metrics.len(), 32);
    assert_eq!(metrics[0]["label"], "L0");
    assert_eq!(metrics[0]["value"].as_str().unwrap().len(), 256);
    assert_eq!(metrics[31]["label"], "L31");
    let entries = h.timeline(&agent).await;
    let footer = entries
        .iter()
        .find(|entry| entry["item"]["type"] == "assistant_message")
        .expect("footer");
    assert_eq!(footer["turnMetrics"].as_array().unwrap().len(), 32);
    assert_eq!(
        footer["turnMetrics"][0]["value"].as_str().unwrap().len(),
        256
    );
    h.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn model_metric_respects_the_32_metric_cap() {
    let mut h = harness().await;
    let agent = h.create(Some("test-model")).await;
    let sent = h.request(person(&agent, "go", "m-go")).await;
    assert_eq!(sent["accepted"], true, "{sent}");
    let mut cli = h.sessions.next().await;
    let turn = cli.prompt().await.turn_id;
    cli.started(&turn);
    cli.reply(&turn, "Done");
    let metrics: Vec<AgentMetric> = (0..32)
        .map(|i| AgentMetric::plain(format!("L{i}"), "v"))
        .collect();
    cli.emit(burrow_provider::ProviderEvent::TurnCompleted {
        turn: Some(turn.clone()),
        usage: None,
        metrics,
    });
    let seen = h
        .until_event("turn_completed", |message| {
            message["type"] == "agent_stream"
                && message["payload"]["event"]["type"] == "turn_completed"
        })
        .await;
    let completed = seen
        .iter()
        .find(|m| m["type"] == "agent_stream" && m["payload"]["event"]["type"] == "turn_completed")
        .expect("turn_completed");
    let metrics = completed["payload"]["event"]["metrics"]
        .as_array()
        .expect("metrics");
    assert_eq!(metrics.len(), 32);
    assert_eq!(metrics[0]["label"], "Model");
    assert_eq!(metrics[0]["value"], "test-model");
    assert_eq!(metrics[1]["label"], "L0");
    assert_eq!(metrics[31]["label"], "L30");
    let entries = h.timeline(&agent).await;
    let footer = entries
        .iter()
        .find(|entry| entry["item"]["type"] == "assistant_message")
        .expect("footer");
    assert_eq!(footer["turnMetrics"].as_array().unwrap().len(), 32);
    assert_eq!(footer["turnMetrics"][0]["label"], "Model");
    assert_eq!(footer["turnMetrics"][31]["label"], "L30");
    h.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_send_forwards_uploaded_image_attachments_to_the_provider() {
    let home = std::env::temp_dir().join(format!("burrow-steers-upload-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&home).unwrap();
    let mut config = Config::ephemeral();
    config.home = Some(home.clone());
    let cwd =
        std::env::temp_dir().join(format!("burrow-steers-upload-cwd-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&cwd).unwrap();
    let daemon = Daemon::open(config).unwrap();
    let (controlled, mut sessions) = ControlledProvider::new("controlled");
    daemon.agents.register(Arc::new(controlled));
    let running = start(daemon).await.unwrap();
    let client = Client::connect(paseo_client::Config::new(
        running.local_addr.to_string(),
        paseo_client::generate_client_id(),
    ));
    let events = client.events();
    timeout(WAIT, async {
        loop {
            if let Event::State(ConnState::Connected(_)) = events.recv().await.unwrap() {
                return;
            }
        }
    })
    .await
    .expect("connected");
    let created = client
        .request(json!({
            "type": "agent.create.request", "labels": {},
            "config": {"provider": "controlled", "cwd": cwd.to_string_lossy()}
        }))
        .await
        .expect("create");
    let agent = created["agent"]["id"].as_str().unwrap().to_string();
    let upload = home.join("uploads").join("upload_1");
    std::fs::create_dir_all(&upload).unwrap();
    let png = b"\x89PNG\r\n\x1a\nrest of it";
    std::fs::write(upload.join("image.png"), png).unwrap();
    let attachment = |path: &std::path::Path| {
        json!({"type": "uploaded_file", "role": "image", "id": "upload_1",
               "fileName": "image.png", "mimeType": "image/jpeg", "size": png.len(),
               "path": path.to_string_lossy()})
    };
    let outside = home.join("image.png");
    std::fs::write(&outside, png).unwrap();
    let mut refused = person(&agent, "Look", "m-out");
    refused["attachments"] = json!([attachment(&outside)]);
    let refused = client.request(refused).await.expect("refused");
    assert_eq!(refused["accepted"], false, "{refused}");
    assert_eq!(
        refused["error"],
        "Uploaded image path is outside the uploads directory."
    );

    let mut looked = person(&agent, "Look", "m-up");
    looked["attachments"] = json!([attachment(&upload.join("image.png"))]);
    let answer = client.request(looked).await.expect("send");
    assert_eq!(answer["accepted"], true, "{answer}");
    let mut cli = sessions.next().await;
    let prompt = cli.prompt().await;
    assert_eq!(prompt.images.len(), 1);
    assert_eq!(prompt.images[0].mime_type, "image/png", "by its bytes");
    cli.started(&prompt.turn_id);
    cli.complete(&prompt.turn_id);
    drop(client);
    running.shutdown().await;
    let _ = std::fs::remove_dir_all(&home);
    let _ = std::fs::remove_dir_all(&cwd);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pi_bridge_tracked_steer_release_and_submitted_entry_settle_withdraw_reasons() {
    let mut h = harness_pi().await;
    let (agent, mut cli, turn) = h.running_turn().await;
    let reply = h.request(tracked_steer(&agent, "pi steer", "m-pi")).await;
    assert_eq!(reply["accepted"], true, "{reply}");
    assert_eq!(reply["disposition"], "queued", "{reply}");
    h.until_steer_calls("bridge queue", |calls| {
        matches!(
            calls,
            [ControlledSteerCall::Queue { id, text, .. }]
                if id == "m-pi" && text == "pi steer"
        )
    })
    .await;
    h.until_agent(&agent, "waiting pi steer", |a| {
        a["waitingSteers"]
            .as_array()
            .is_some_and(|list| list.iter().any(|s| s["messageId"] == "m-pi"))
    })
    .await;
    assert!(
        cli.try_command().is_none(),
        "daemon must not send a bridge-managed steer to Pi"
    );

    let before = h.fetch(&agent).await["updatedAt"]
        .as_str()
        .unwrap()
        .to_string();
    cli.emit(ProviderEvent::SteerReleased { id: "m-pi".into() });
    h.until_agent(&agent, "release applied", |a| {
        a["updatedAt"]
            .as_str()
            .is_some_and(|updated| updated > before.as_str())
    })
    .await;
    let released = h.request(withdraw(&agent, "m-pi", "w-released")).await;
    assert_eq!(released["withdrawn"], false, "{released}");
    assert_eq!(released["reason"], "released", "{released}");
    assert_eq!(released["error"], Value::Null, "{released}");

    cli.emit(ProviderEvent::SubmittedUserEntry {
        entry: json!({"id": "entry-1", "parentId": null, "text": "pi steer", "steerId": "m-pi"}),
    });
    h.until_agent(&agent, "read clears waiting", |a| {
        a["waitingSteers"]
            .as_array()
            .is_none_or(|list| list.is_empty())
    })
    .await;
    let entries = h.timeline(&agent).await;
    let rows: Vec<_> = entries
        .iter()
        .filter(|entry| {
            entry["item"]["type"] == "user_message" && entry["item"]["messageId"] == "m-pi"
        })
        .collect();
    assert_eq!(rows.len(), 1, "{entries:#?}");
    assert_eq!(rows[0]["item"]["text"], "pi steer");
    assert_ne!(rows[0]["item"]["undelivered"], json!(true));

    let read = h.request(withdraw(&agent, "m-pi", "w-read")).await;
    assert_eq!(read["withdrawn"], false, "{read}");
    assert_eq!(read["reason"], "read", "{read}");
    assert_eq!(
        h.steer_control.calls().len(),
        1,
        "no bridge withdraw was sent"
    );

    cli.complete(&turn);
    h.until_agent(&agent, "turn ended", |a| a["status"] == "idle")
        .await;
    assert!(
        cli.try_command().is_none(),
        "the daemon must not release a Pi bridge steer at turn end"
    );
    assert_eq!(h.steer_control.calls().len(), 1);
    h.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pi_bridge_refusal_and_error_map_to_withdraw_reasons() {
    let mut h = harness_pi().await;
    let (agent, _cli, _turn) = h.running_turn().await;
    h.request(tracked_steer(&agent, "refuse me", "m-ref")).await;
    h.until_agent(&agent, "waiting steer", |a| {
        a["waitingSteers"]
            .as_array()
            .is_some_and(|list| list.iter().any(|s| s["messageId"] == "m-ref"))
    })
    .await;

    h.steer_control.withdraw_result(Ok(false));
    let refused = h.request(withdraw(&agent, "m-ref", "w-refused")).await;
    assert_eq!(refused["withdrawn"], false, "{refused}");
    assert_eq!(refused["reason"], "refused", "{refused}");
    assert_eq!(refused["error"], Value::Null, "{refused}");
    h.until_agent(&agent, "refused stays waiting", |a| {
        a["waitingSteers"]
            .as_array()
            .is_some_and(|list| list.iter().any(|s| s["messageId"] == "m-ref"))
    })
    .await;

    h.steer_control.withdraw_result(Err("bridge down".into()));
    let error = h.request(withdraw(&agent, "m-ref", "w-error")).await;
    assert_eq!(error["withdrawn"], false, "{error}");
    assert_eq!(error["reason"], "error", "{error}");
    assert_eq!(error["error"], "bridge down", "{error}");
    h.until_agent(&agent, "error stays waiting", |a| {
        a["waitingSteers"]
            .as_array()
            .is_some_and(|list| list.iter().any(|s| s["messageId"] == "m-ref"))
    })
    .await;

    h.steer_control.withdraw_result(Ok(true));
    let withdrawn = h.request(withdraw(&agent, "m-ref", "w-ok")).await;
    assert_eq!(withdrawn["withdrawn"], true, "{withdrawn}");
    assert!(withdrawn.get("reason").is_none(), "{withdrawn}");
    h.until_agent(&agent, "withdrawn clears waiting", |a| {
        a["waitingSteers"]
            .as_array()
            .is_none_or(|list| list.is_empty())
    })
    .await;
    let missing = h.request(withdraw(&agent, "m-ref", "w-missing")).await;
    assert_eq!(missing["withdrawn"], false, "{missing}");
    assert_eq!(missing["reason"], "not_found", "{missing}");
    h.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pi_bridge_queue_false_falls_back_to_immediate_steer() {
    let mut h = harness_pi().await;
    let (agent, mut cli, turn) = h.running_turn().await;
    h.steer_control.queue_result(Ok(false));
    let address = h.running.local_addr.to_string();
    let agent_id = agent.clone();
    let request = json!({
        "type": "send_agent_message_request", "agentId": agent_id,
        "text": "fallback steer", "messageId": "m-fallback",
        "activeTurnBehavior": "steer", "trackSteer": true
    });
    let send = tokio::spawn(async move {
        let client = Client::connect(paseo_client::Config::new(
            address,
            paseo_client::generate_client_id(),
        ));
        client.request(request).await.expect("send")
    });
    let steering = cli.steer().await;
    assert_eq!(steering.message_id, "m-fallback");
    assert_eq!(steering.text, "fallback steer");
    cli.steered("m-fallback", SteerAnswer::Joined);
    let reply = timeout(WAIT, send).await.unwrap().unwrap();
    assert_eq!(reply["accepted"], true, "{reply}");
    assert_eq!(reply["disposition"], "steered", "{reply}");
    let snapshot = h.fetch(&agent).await;
    assert!(
        snapshot["waitingSteers"]
            .as_array()
            .is_none_or(|list| list.is_empty()),
        "{snapshot}"
    );
    assert_eq!(
        h.steer_control.calls(),
        vec![ControlledSteerCall::Queue {
            id: "m-fallback".into(),
            text: "fallback steer".into(),
            images: 0
        }]
    );
    cli.complete(&turn);
    h.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pi_bridge_queue_error_treats_steer_as_possibly_queued() {
    let mut h = harness_pi().await;
    let (agent, mut cli, turn) = h.running_turn().await;
    h.steer_control
        .queue_result(Err("request timed out".into()));
    let reply = h
        .request(tracked_steer(&agent, "ambiguous steer", "m-ambiguous"))
        .await;
    assert_eq!(reply["accepted"], false, "{reply}");
    assert!(
        reply["error"]
            .as_str()
            .is_some_and(|error| error.contains("request timed out")),
        "{reply}"
    );
    assert!(
        cli.try_command().is_none(),
        "an ambiguous queue error fell back to an immediate steer"
    );
    let entries = h.timeline(&agent).await;
    assert!(
        !entries.iter().any(|entry| {
            entry["item"]["type"] == "user_message" && entry["item"]["messageId"] == "m-ambiguous"
        }),
        "ambiguous queue error admitted the steer into the inbox: {entries:#?}"
    );

    // The bridge may have queued it before the response was lost: its later
    // events still settle the reserved steer once, with no inbox duplicate.
    cli.emit(ProviderEvent::SteerReleased {
        id: "m-ambiguous".into(),
    });
    h.until_agent(&agent, "ambiguous steer released", |a| {
        a["waitingSteers"]
            .as_array()
            .is_some_and(|list| list.iter().any(|s| s["messageId"] == "m-ambiguous"))
    })
    .await;
    cli.emit(ProviderEvent::SubmittedUserEntry {
        entry: json!({
            "id": "entry-ambiguous", "parentId": null,
            "text": "ambiguous steer", "steerId": "m-ambiguous"
        }),
    });
    h.until_agent(&agent, "ambiguous steer settled", |a| {
        a["waitingSteers"]
            .as_array()
            .is_none_or(|list| list.is_empty())
    })
    .await;
    assert!(
        cli.try_command().is_none(),
        "ambiguous queue error later reached the provider directly"
    );
    let entries = h.timeline(&agent).await;
    let rows: Vec<_> = entries
        .iter()
        .filter(|entry| {
            entry["item"]["type"] == "user_message" && entry["item"]["messageId"] == "m-ambiguous"
        })
        .collect();
    assert_eq!(rows.len(), 1, "{entries:#?}");
    assert_eq!(rows[0]["item"]["text"], "ambiguous steer");
    assert_ne!(rows[0]["item"]["undelivered"], json!(true));
    assert_eq!(
        h.steer_control.calls(),
        vec![ControlledSteerCall::Queue {
            id: "m-ambiguous".into(),
            text: "ambiguous steer".into(),
            images: 0
        }]
    );
    cli.complete(&turn);
    h.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pi_bridge_late_events_redeem_turn_end_undelivered_row_without_duplicates() {
    for submitted_first in [false, true] {
        let mut h = harness_pi().await;
        let (agent, mut cli, turn) = h.running_turn().await;
        h.request(tracked_steer(&agent, "raced steer", "m-raced"))
            .await;
        h.until_agent(&agent, "waiting steer", |a| {
            a["waitingSteers"]
                .as_array()
                .is_some_and(|list| list.iter().any(|s| s["messageId"] == "m-raced"))
        })
        .await;

        // Invert the real race: the turn's end arrives before the bridge's
        // release and submitted-entry events for the steer it ran.
        cli.complete(&turn);
        h.until_agent(&agent, "turn ended with undelivered row", |a| {
            a["status"] == "idle"
                && a["waitingSteers"]
                    .as_array()
                    .is_none_or(|list| list.is_empty())
        })
        .await;
        let entries = h.timeline(&agent).await;
        let rows: Vec<_> = entries
            .iter()
            .filter(|entry| {
                entry["item"]["type"] == "user_message" && entry["item"]["messageId"] == "m-raced"
            })
            .collect();
        assert_eq!(rows.len(), 1, "{entries:#?}");
        assert_eq!(rows[0]["item"]["undelivered"], json!(true));

        let submitted = |cli: &mut Controller| {
            cli.emit(ProviderEvent::SubmittedUserEntry {
                entry: json!({
                    "id": "entry-raced", "parentId": null,
                    "text": "raced steer", "steerId": "m-raced"
                }),
            });
        };
        let released = |cli: &mut Controller| {
            cli.emit(ProviderEvent::SteerReleased {
                id: "m-raced".into(),
            });
        };
        if submitted_first {
            submitted(&mut cli);
            released(&mut cli);
        } else {
            released(&mut cli);
            submitted(&mut cli);
        }
        cli.emit(ProviderEvent::ModeChanged {
            mode_id: "plan".into(),
        });
        h.until_agent(&agent, "late bridge events applied", |a| {
            a["currentModeId"] == "plan" && a["status"] == "idle"
        })
        .await;

        let entries = h.timeline(&agent).await;
        let rows: Vec<_> = entries
            .iter()
            .filter(|entry| {
                entry["item"]["type"] == "user_message" && entry["item"]["messageId"] == "m-raced"
            })
            .collect();
        assert_eq!(rows.len(), 1, "no duplicate row: {entries:#?}");
        assert_eq!(rows[0]["item"]["text"], "raced steer");
        assert_ne!(rows[0]["item"]["undelivered"], json!(true));
        assert!(
            cli.try_command().is_none(),
            "late bridge events must not start another turn"
        );
        let read = h.request(withdraw(&agent, "m-raced", "w-raced")).await;
        assert_eq!(read["withdrawn"], false, "{read}");
        assert_eq!(read["reason"], "read", "{read}");
        h.stop().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pi_stop_sends_steer_clear_and_records_one_undelivered_row() {
    let mut h = harness_pi().await;
    let (agent, mut cli, turn) = h.running_turn().await;
    h.request(tracked_steer(&agent, "never delivered", "m-pi-drop"))
        .await;
    h.until_agent(&agent, "waiting steer", |a| {
        a["waitingSteers"]
            .as_array()
            .is_some_and(|list| list.iter().any(|s| s["messageId"] == "m-pi-drop"))
    })
    .await;
    let stop = tokio::spawn({
        let address = h.running.local_addr.to_string();
        let agent = agent.clone();
        async move {
            let client = Client::connect(paseo_client::Config::new(
                address,
                paseo_client::generate_client_id(),
            ));
            client
                .request(json!({
                    "type": "cancel_agent_request", "agentId": agent,
                    "requestId": "stop-pi"
                }))
                .await
                .expect("cancel")
        }
    });
    let interrupt = cli.interrupt().await;
    assert_eq!(interrupt.as_deref(), Some(turn.as_str()));
    h.until_steer_calls("bridge steer_clear", |calls| {
        calls
            .iter()
            .any(|call| matches!(call, ControlledSteerCall::Clear))
    })
    .await;
    cli.canceled(&turn);
    let stopped = timeout(WAIT, stop).await.unwrap().unwrap();
    assert_eq!(stopped["error"], Value::Null, "{stopped}");
    h.until_agent(&agent, "waiting clears", |a| {
        a["waitingSteers"]
            .as_array()
            .is_none_or(|list| list.is_empty())
    })
    .await;
    let entries = h.timeline(&agent).await;
    let rows: Vec<_> = entries
        .iter()
        .filter(|entry| {
            entry["item"]["type"] == "user_message" && entry["item"]["messageId"] == "m-pi-drop"
        })
        .collect();
    assert_eq!(rows.len(), 1, "{entries:#?}");
    assert_eq!(rows[0]["item"]["undelivered"], json!(true));

    // Late bridge events for the dropped steer must not add a second row or
    // bring it back into waitingSteers.
    cli.emit(ProviderEvent::SteerReleased {
        id: "m-pi-drop".into(),
    });
    cli.emit(ProviderEvent::SubmittedUserEntry {
        entry: json!({"id": "entry-late", "parentId": null, "text": "never delivered", "steerId": "m-pi-drop"}),
    });
    cli.emit(ProviderEvent::ModeChanged {
        mode_id: "plan".into(),
    });
    h.until_agent(&agent, "late events settled", |a| {
        a["currentModeId"] == "plan"
    })
    .await;
    let entries = h.timeline(&agent).await;
    let rows: Vec<_> = entries
        .iter()
        .filter(|entry| {
            entry["item"]["type"] == "user_message" && entry["item"]["messageId"] == "m-pi-drop"
        })
        .collect();
    assert_eq!(rows.len(), 1, "{entries:#?}");
    let snapshot = h.fetch(&agent).await;
    assert!(
        snapshot["waitingSteers"]
            .as_array()
            .is_none_or(|list| list.is_empty()),
        "{snapshot}"
    );
    h.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pi_turn_end_settles_released_as_read_and_drops_unreleased() {
    let mut h = harness_pi().await;
    let (agent, mut cli, turn) = h.running_turn().await;
    h.request(tracked_steer(&agent, "released steer", "m-released"))
        .await;
    h.until_agent(&agent, "waiting released steer", |a| {
        a["waitingSteers"]
            .as_array()
            .is_some_and(|list| list.iter().any(|s| s["messageId"] == "m-released"))
    })
    .await;
    let before = h.fetch(&agent).await["updatedAt"]
        .as_str()
        .unwrap()
        .to_string();
    cli.emit(ProviderEvent::SteerReleased {
        id: "m-released".into(),
    });
    h.until_agent(&agent, "release applied", |a| {
        a["updatedAt"]
            .as_str()
            .is_some_and(|updated| updated > before.as_str())
    })
    .await;
    cli.complete(&turn);
    h.until_agent(&agent, "first turn ended", |a| a["status"] == "idle")
        .await;
    assert!(
        cli.try_command().is_none(),
        "the daemon must not release a Pi bridge steer at turn end"
    );
    let entries = h.timeline(&agent).await;
    let rows: Vec<_> = entries
        .iter()
        .filter(|entry| {
            entry["item"]["type"] == "user_message" && entry["item"]["messageId"] == "m-released"
        })
        .collect();
    assert_eq!(rows.len(), 1, "{entries:#?}");
    assert_ne!(rows[0]["item"]["undelivered"], json!(true));
    let read = h.request(withdraw(&agent, "m-released", "w-read")).await;
    assert_eq!(read["reason"], "read", "{read}");

    let sent = h.request(person(&agent, "second turn", "m-second")).await;
    assert_eq!(sent["accepted"], true, "{sent}");
    let second = cli.prompt().await;
    cli.started(&second.turn_id);
    h.request(tracked_steer(&agent, "held steer", "m-held"))
        .await;
    h.until_agent(&agent, "waiting held steer", |a| {
        a["waitingSteers"]
            .as_array()
            .is_some_and(|list| list.iter().any(|s| s["messageId"] == "m-held"))
    })
    .await;
    cli.complete(&second.turn_id);
    h.until_agent(&agent, "second turn ended", |a| {
        a["status"] == "idle"
            && a["waitingSteers"]
                .as_array()
                .is_none_or(|list| list.is_empty())
    })
    .await;
    assert!(cli.try_command().is_none(), "nothing released for m-held");
    let entries = h.timeline(&agent).await;
    let rows: Vec<_> = entries
        .iter()
        .filter(|entry| {
            entry["item"]["type"] == "user_message" && entry["item"]["messageId"] == "m-held"
        })
        .collect();
    assert_eq!(rows.len(), 1, "{entries:#?}");
    assert_eq!(rows[0]["item"]["undelivered"], json!(true));
    h.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pi_bridge_submitted_entry_ignores_ordinary_text_collisions() {
    let mut h = harness_pi().await;
    let (agent, cli, turn) = h.running_turn().await;
    h.request(tracked_steer(&agent, "same text", "m-pi")).await;
    h.until_agent(&agent, "waiting pi steer", |a| {
        a["waitingSteers"]
            .as_array()
            .is_some_and(|list| list.iter().any(|s| s["messageId"] == "m-pi"))
    })
    .await;

    // Pi reports every user message, not only tracked steers.
    cli.emit(ProviderEvent::SubmittedUserEntry {
        entry: json!({"id": "ordinary-held", "parentId": null, "text": "same text"}),
    });
    cli.emit(ProviderEvent::ModeChanged {
        mode_id: "plan".into(),
    });
    h.until_agent(&agent, "held collision processed", |a| {
        a["currentModeId"] == "plan"
    })
    .await;
    let snapshot = h.fetch(&agent).await;
    assert!(
        snapshot["waitingSteers"]
            .as_array()
            .is_some_and(|list| list.iter().any(|s| s["messageId"] == "m-pi")),
        "held steer was falsely settled: {snapshot}"
    );
    let entries = h.timeline(&agent).await;
    assert!(
        !entries.iter().any(|entry| {
            entry["item"]["type"] == "user_message" && entry["item"]["messageId"] == "m-pi"
        }),
        "{entries:#?}"
    );

    let before = h.fetch(&agent).await["updatedAt"]
        .as_str()
        .unwrap()
        .to_string();
    cli.emit(ProviderEvent::SteerReleased { id: "m-pi".into() });
    h.until_agent(&agent, "release applied", |a| {
        a["updatedAt"]
            .as_str()
            .is_some_and(|updated| updated > before.as_str())
    })
    .await;
    cli.emit(ProviderEvent::SubmittedUserEntry {
        entry: json!({"id": "ordinary-released", "parentId": null, "text": "same text"}),
    });
    cli.emit(ProviderEvent::SubmittedUserEntry {
        entry: json!({
            "id": "wrong-steer", "parentId": null, "text": "same text",
            "steerId": "m-other"
        }),
    });
    cli.emit(ProviderEvent::ModeChanged {
        mode_id: "default".into(),
    });
    h.until_agent(&agent, "released collision processed", |a| {
        a["currentModeId"] == "default"
    })
    .await;
    let snapshot = h.fetch(&agent).await;
    assert!(
        snapshot["waitingSteers"]
            .as_array()
            .is_some_and(|list| list.iter().any(|s| s["messageId"] == "m-pi")),
        "released steer was falsely settled: {snapshot}"
    );

    cli.emit(ProviderEvent::SubmittedUserEntry {
        entry: json!({
            "id": "real-entry", "parentId": null, "text": "same text",
            "steerId": "m-pi"
        }),
    });
    h.until_agent(&agent, "real entry settles", |a| {
        a["waitingSteers"]
            .as_array()
            .is_none_or(|list| list.is_empty())
    })
    .await;
    let entries = h.timeline(&agent).await;
    let rows: Vec<_> = entries
        .iter()
        .filter(|entry| {
            entry["item"]["type"] == "user_message" && entry["item"]["messageId"] == "m-pi"
        })
        .collect();
    assert_eq!(rows.len(), 1, "{entries:#?}");
    assert_eq!(rows[0]["item"]["text"], "same text");
    assert_ne!(rows[0]["item"]["undelivered"], json!(true));
    let read = h.request(withdraw(&agent, "m-pi", "w-read")).await;
    assert_eq!(read["reason"], "read", "{read}");
    cli.complete(&turn);
    h.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pi_bridge_submitted_entry_image_only_uses_steer_id_not_empty_text() {
    let mut h = harness_pi().await;
    let (agent, cli, turn) = h.running_turn().await;
    let mut request = tracked_steer(&agent, "", "m-img");
    request["images"] = json!([{"data": "iVBORw0KGgo=", "mimeType": "image/png"}]);
    let reply = h.request(request).await;
    assert_eq!(reply["accepted"], true, "{reply}");
    assert_eq!(reply["disposition"], "queued", "{reply}");
    h.until_agent(&agent, "waiting image steer", |a| {
        a["waitingSteers"]
            .as_array()
            .is_some_and(|list| list.iter().any(|s| s["messageId"] == "m-img"))
    })
    .await;
    let before = h.fetch(&agent).await["updatedAt"]
        .as_str()
        .unwrap()
        .to_string();
    cli.emit(ProviderEvent::SteerReleased { id: "m-img".into() });
    h.until_agent(&agent, "release applied", |a| {
        a["updatedAt"]
            .as_str()
            .is_some_and(|updated| updated > before.as_str())
    })
    .await;
    cli.emit(ProviderEvent::SubmittedUserEntry {
        entry: json!({"id": "ordinary-empty", "parentId": null, "text": ""}),
    });
    cli.emit(ProviderEvent::ModeChanged {
        mode_id: "plan".into(),
    });
    h.until_agent(&agent, "empty collision processed", |a| {
        a["currentModeId"] == "plan"
    })
    .await;
    let snapshot = h.fetch(&agent).await;
    assert!(
        snapshot["waitingSteers"]
            .as_array()
            .is_some_and(|list| list.iter().any(|s| s["messageId"] == "m-img")),
        "image-only steer was falsely settled by empty text: {snapshot}"
    );
    cli.emit(ProviderEvent::SubmittedUserEntry {
        entry: json!({
            "id": "entry-img", "parentId": null, "text": "", "steerId": "m-img"
        }),
    });
    h.until_agent(&agent, "image steer settles", |a| {
        a["waitingSteers"]
            .as_array()
            .is_none_or(|list| list.is_empty())
    })
    .await;
    let entries = h.timeline(&agent).await;
    let rows: Vec<_> = entries
        .iter()
        .filter(|entry| {
            entry["item"]["type"] == "user_message" && entry["item"]["messageId"] == "m-img"
        })
        .collect();
    assert_eq!(rows.len(), 1, "{entries:#?}");
    assert_ne!(rows[0]["item"]["undelivered"], json!(true));
    cli.complete(&turn);
    h.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pi_withdraw_during_inflight_queue_does_not_deliver() {
    let mut h = harness_pi().await;
    let (agent, mut cli, _turn) = h.running_turn().await;
    let gate = h.steer_control.gate_queue();
    let send = {
        let address = h.running.local_addr.to_string();
        let request = tracked_steer(&agent, "inflight withdraw", "m-inflight-w");
        tokio::spawn(async move {
            let client = Client::connect(paseo_client::Config::new(
                address,
                paseo_client::generate_client_id(),
            ));
            client.request(request).await.expect("send")
        })
    };
    h.until_steer_calls("bridge queue", |calls| {
        calls.iter().any(
            |call| matches!(call, ControlledSteerCall::Queue { id, .. } if id == "m-inflight-w"),
        )
    })
    .await;
    let withdrawn = h
        .request(withdraw(&agent, "m-inflight-w", "w-inflight"))
        .await;
    assert_eq!(withdrawn["withdrawn"], true, "{withdrawn}");
    gate.release();
    let reply = timeout(WAIT, send).await.unwrap().unwrap();
    assert_eq!(reply["accepted"], true, "{reply}");
    assert!(
        cli.try_command().is_none(),
        "withdrawn in-flight steer reached the provider"
    );
    let snapshot = h.fetch(&agent).await;
    assert!(
        snapshot["waitingSteers"]
            .as_array()
            .is_none_or(|list| list.is_empty()),
        "{snapshot}"
    );
    let entries = h.timeline(&agent).await;
    assert!(
        !entries.iter().any(|entry| {
            entry["item"]["type"] == "user_message" && entry["item"]["messageId"] == "m-inflight-w"
        }),
        "{entries:#?}"
    );
    h.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pi_stop_during_inflight_queue_drops_with_undelivered_row() {
    let mut h = harness_pi().await;
    let (agent, mut cli, turn) = h.running_turn().await;
    let gate = h.steer_control.gate_queue();
    let send = {
        let address = h.running.local_addr.to_string();
        let request = tracked_steer(&agent, "inflight stop", "m-inflight-stop");
        tokio::spawn(async move {
            let client = Client::connect(paseo_client::Config::new(
                address,
                paseo_client::generate_client_id(),
            ));
            client.request(request).await.expect("send")
        })
    };
    h.until_steer_calls("bridge queue", |calls| {
        calls.iter().any(
            |call| matches!(call, ControlledSteerCall::Queue { id, .. } if id == "m-inflight-stop"),
        )
    })
    .await;
    let stop = tokio::spawn({
        let address = h.running.local_addr.to_string();
        let agent = agent.clone();
        async move {
            let client = Client::connect(paseo_client::Config::new(
                address,
                paseo_client::generate_client_id(),
            ));
            client
                .request(json!({
                    "type": "cancel_agent_request", "agentId": agent,
                    "requestId": "stop-inflight"
                }))
                .await
                .expect("cancel")
        }
    });
    let interrupt = cli.interrupt().await;
    assert_eq!(interrupt.as_deref(), Some(turn.as_str()));
    h.until_steer_calls("bridge steer_clear", |calls| {
        calls
            .iter()
            .any(|call| matches!(call, ControlledSteerCall::Clear))
    })
    .await;
    cli.canceled(&turn);
    let stopped = timeout(WAIT, stop).await.unwrap().unwrap();
    assert_eq!(stopped["error"], Value::Null, "{stopped}");
    gate.release();
    let reply = timeout(WAIT, send).await.unwrap().unwrap();
    assert_eq!(reply["accepted"], true, "{reply}");
    assert!(
        cli.try_command().is_none(),
        "stopped in-flight steer reached the provider"
    );
    let snapshot = h.fetch(&agent).await;
    assert!(
        snapshot["waitingSteers"]
            .as_array()
            .is_none_or(|list| list.is_empty()),
        "{snapshot}"
    );
    let entries = h.timeline(&agent).await;
    let rows: Vec<_> = entries
        .iter()
        .filter(|entry| {
            entry["item"]["type"] == "user_message"
                && entry["item"]["messageId"] == "m-inflight-stop"
        })
        .collect();
    assert_eq!(rows.len(), 1, "{entries:#?}");
    assert_eq!(rows[0]["item"]["undelivered"], json!(true));
    h.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn slow_or_failed_steer_clear_does_not_hold_up_stop() {
    let mut h = harness_pi().await;
    let (agent, mut cli, turn) = h.running_turn().await;
    let before = h.fetch(&agent).await["updatedAt"]
        .as_str()
        .unwrap()
        .to_string();
    h.request(tracked_steer(&agent, "released then stopped", "m-rel-stop"))
        .await;
    h.until_agent(&agent, "waiting released steer", |a| {
        a["waitingSteers"]
            .as_array()
            .is_some_and(|list| list.iter().any(|s| s["messageId"] == "m-rel-stop"))
    })
    .await;
    cli.emit(ProviderEvent::SteerReleased {
        id: "m-rel-stop".into(),
    });
    h.until_agent(&agent, "release applied", |a| {
        a["updatedAt"]
            .as_str()
            .is_some_and(|updated| updated > before.as_str())
    })
    .await;

    let gate = h.steer_control.gate_clear();
    h.steer_control.clear_result(Err("clear failed".into()));
    let stop = tokio::spawn({
        let address = h.running.local_addr.to_string();
        let agent = agent.clone();
        async move {
            let client = Client::connect(paseo_client::Config::new(
                address,
                paseo_client::generate_client_id(),
            ));
            client
                .request(json!({
                    "type": "cancel_agent_request", "agentId": agent,
                    "requestId": "stop-slow-clear"
                }))
                .await
                .expect("cancel")
        }
    });
    h.until_steer_calls("bridge steer_clear", |calls| {
        calls
            .iter()
            .any(|call| matches!(call, ControlledSteerCall::Clear))
    })
    .await;
    // The clear call stays blocked on its gate until after this returns, so
    // the interrupt arriving proves Stop did not wait for steer_clear.
    let interrupt = timeout(WAIT, cli.interrupt())
        .await
        .expect("interrupt not held up by steer_clear");
    assert_eq!(interrupt.as_deref(), Some(turn.as_str()));
    cli.canceled(&turn);
    let stopped = timeout(WAIT, stop).await.unwrap().unwrap();
    assert_eq!(stopped["error"], Value::Null, "{stopped}");
    let snapshot = h.fetch(&agent).await;
    assert!(
        snapshot["waitingSteers"]
            .as_array()
            .is_none_or(|list| list.is_empty()),
        "{snapshot}"
    );
    let entries = h.timeline(&agent).await;
    let rows: Vec<_> = entries
        .iter()
        .filter(|entry| {
            entry["item"]["type"] == "user_message" && entry["item"]["messageId"] == "m-rel-stop"
        })
        .collect();
    assert_eq!(rows.len(), 1, "{entries:#?}");
    assert_eq!(rows[0]["item"]["undelivered"], json!(true));
    gate.release();
    h.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn slow_steer_queue_does_not_block_other_admissions() {
    let mut h = harness_pi().await;
    let (agent, _cli, _turn) = h.running_turn().await;
    let gate = h.steer_control.gate_queue();
    let send = {
        let address = h.running.local_addr.to_string();
        let request = tracked_steer(&agent, "slow steer", "m-slow");
        tokio::spawn(async move {
            let client = Client::connect(paseo_client::Config::new(
                address,
                paseo_client::generate_client_id(),
            ));
            client.request(request).await.expect("send")
        })
    };
    h.until_steer_calls("bridge queue", |calls| {
        calls
            .iter()
            .any(|call| matches!(call, ControlledSteerCall::Queue { id, .. } if id == "m-slow"))
    })
    .await;
    let mut second = person(&agent, "later", "m-later");
    second["activeTurnBehavior"] = json!("queue");
    let reply = timeout(WAIT, h.request(second))
        .await
        .expect("a second send waited on the slow ride");
    assert_eq!(reply["accepted"], true, "{reply}");
    gate.release();
    let reply = timeout(WAIT, send).await.unwrap().unwrap();
    assert_eq!(reply["accepted"], true, "{reply}");
    assert_eq!(reply["disposition"], "queued", "{reply}");
    h.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pi_turn_failure_and_cancel_settle_released_steers() {
    for cancel in [false, true] {
        let mut h = harness_pi().await;
        let (agent, cli, turn) = h.running_turn().await;
        h.request(tracked_steer(&agent, "released before end", "m-rel-end"))
            .await;
        h.until_agent(&agent, "waiting released steer", |a| {
            a["waitingSteers"]
                .as_array()
                .is_some_and(|list| list.iter().any(|s| s["messageId"] == "m-rel-end"))
        })
        .await;
        let before = h.fetch(&agent).await["updatedAt"]
            .as_str()
            .unwrap()
            .to_string();
        cli.emit(ProviderEvent::SteerReleased {
            id: "m-rel-end".into(),
        });
        h.until_agent(&agent, "release applied", |a| {
            a["updatedAt"]
                .as_str()
                .is_some_and(|updated| updated > before.as_str())
        })
        .await;
        h.request(tracked_steer(&agent, "held until end", "m-held-end"))
            .await;
        h.until_agent(&agent, "two waiting steers", |a| {
            a["waitingSteers"]
                .as_array()
                .is_some_and(|list| list.len() == 2)
        })
        .await;
        if cancel {
            cli.canceled(&turn);
        } else {
            cli.fail(&turn, "boom");
        }
        h.until_agent(&agent, "turn gone and steers settled", |a| {
            a["status"] != "running"
                && a["waitingSteers"]
                    .as_array()
                    .is_none_or(|list| list.is_empty())
        })
        .await;
        let entries = h.timeline(&agent).await;
        let rows = |id: &str| -> Vec<_> {
            entries
                .iter()
                .filter(|entry| {
                    entry["item"]["type"] == "user_message" && entry["item"]["messageId"] == id
                })
                .collect()
        };
        let released = rows("m-rel-end");
        assert_eq!(released.len(), 1, "{entries:#?}");
        assert_ne!(released[0]["item"]["undelivered"], json!(true));
        let held = rows("m-held-end");
        assert_eq!(held.len(), 1, "{entries:#?}");
        assert_eq!(held[0]["item"]["undelivered"], json!(true));
        let read = h.request(withdraw(&agent, "m-rel-end", "w-rel-end")).await;
        assert_eq!(read["reason"], "read", "{read}");
        h.stop().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn non_pi_control_error_on_withdraw_is_an_error_and_keeps_the_steer() {
    let (controlled, sessions) = ControlledProvider::new("controlled");
    let mut h = harness_provider(Config::ephemeral(), controlled, sessions).await;
    let (agent, _cli, _turn) = h.running_turn().await;
    h.request(tracked_steer(&agent, "kept on error", "m-err"))
        .await;
    h.until_agent(&agent, "waiting steer", |a| {
        a["waitingSteers"]
            .as_array()
            .is_some_and(|list| list.iter().any(|s| s["messageId"] == "m-err"))
    })
    .await;
    h.steer_control.withdraw_result(Err("bridge down".into()));
    let error = h.request(withdraw(&agent, "m-err", "w-err")).await;
    assert_eq!(error["withdrawn"], false, "{error}");
    assert_eq!(error["reason"], "error", "{error}");
    assert_eq!(error["error"], "bridge down", "{error}");
    let snapshot = h.fetch(&agent).await;
    assert!(
        snapshot["waitingSteers"]
            .as_array()
            .is_some_and(|list| list.iter().any(|s| s["messageId"] == "m-err")),
        "an errored cancel must keep the steer: {snapshot}"
    );
    h.stop().await;
}
