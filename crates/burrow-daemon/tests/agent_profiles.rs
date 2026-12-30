//! Daemon config, agent profiles and agent config apply, end to end.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use burrow_daemon::{Config, Daemon, Running, start};
use burrow_provider::echo::EchoProvider;
use paseo_client::{Client, ConnState, Event, EventReceiver};
use serde_json::{Value, json};
use tokio::time::timeout;

const WAIT: Duration = Duration::from_secs(10);

fn scratch(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "burrow-agent-profiles-{name}-{}",
        burrow_daemon::ids::agent_id()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

struct Harness {
    running: Running,
    daemon: Arc<Daemon>,
    client: Client,
    events: EventReceiver,
    cwd: PathBuf,
}

impl Harness {
    async fn open(home: &Path, paseo_home: Option<&Path>) -> Self {
        let mut config = Config::ephemeral();
        config.home = Some(home.to_path_buf());
        config.paseo_home = Some(
            paseo_home
                .map(Path::to_path_buf)
                .unwrap_or_else(|| home.join("no-paseo")),
        );
        let daemon = Daemon::open(config).unwrap();
        daemon.agents.register(Arc::new(EchoProvider {
            chunk_delay: Duration::from_millis(2),
            slow_delay: Duration::from_millis(100),
        }));
        let running = start(daemon.clone()).await.unwrap();
        let client = Client::connect(paseo_client::Config::new(
            running.local_addr.to_string(),
            paseo_client::generate_client_id(),
        ));
        let events = client.events();
        timeout(WAIT, async {
            loop {
                if let Event::State(ConnState::Connected(info)) = events.recv().await.unwrap() {
                    assert_eq!(info.features["agentProfiles"], true);
                    assert_eq!(info.features["agentConfigApply"], true);
                    return;
                }
            }
        })
        .await
        .expect("connected");
        let cwd = scratch("cwd");
        Self {
            running,
            daemon,
            client,
            events,
            cwd,
        }
    }

    async fn request(&self, message: Value) -> Value {
        self.client.request(message).await.expect("request")
    }

    async fn push_status(&self) -> Value {
        timeout(WAIT, async {
            loop {
                if let Event::Message(message) = self.events.recv().await.unwrap() {
                    if message["type"] == "status" {
                        return message;
                    }
                }
            }
        })
        .await
        .expect("status push")
    }

    async fn stop(self) {
        drop(self.client);
        self.running.shutdown().await;
        self.daemon.close().unwrap();
        let _ = std::fs::remove_dir_all(&self.cwd);
    }
}

fn kefir_config() -> Value {
    json!({
        "$schema": "https://paseo.sh/schemas/paseo.config.v1.json",
        "version": 1,
        "daemon": {
            "listen": "0.0.0.0:6767",
            "browserTools": {"enabled": false},
            "agentProfiles": [
                {
                    "id": "agent_profile_mw7pdtqo_nrwrx1ycmyd",
                    "name": "default",
                    "icon": "sparkles",
                    "provider": "pi",
                    "model": "opencode-go/deepseek-v4.1-flash",
                    "thinkingOptionId": "high",
                    "notes": "always"
                },
                {
                    "id": "agent_profile_mxjvd4j8_lrkvymo6alq",
                    "name": "Opus 5.5",
                    "provider": "claude",
                    "model": "claude-opus-5-5",
                    "modeId": "auto",
                    "thinkingOptionId": "high"
                }
            ],
            "relay": {"enabled": false}
        },
        "agents": {"providers": {"codex": {"enabled": false}}},
        "features": {"dictation": {"enabled": false}}
    })
}

fn deepseek_profile() -> Value {
    json!({
        "id": "agent_profile_mw3s2g1u_dmigvce7xxa",
        "name": "DeepSeek V4.1 Flash",
        "icon": "sparkles",
        "provider": "pi",
        "model": "opencode-go/deepseek-v4.1-flash",
        "thinkingOptionId": "high",
        "notes": "default"
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn paseo_config_profiles_are_visible_read_only_and_seed_burrow_on_first_write() {
    let burrow_home = scratch("fallback-home");
    let paseo_home = scratch("fallback-paseo");
    let mut config = kefir_config();
    config["daemon"]["terminalProfiles"] = json!([
        {"id": "shell", "name": "Shell", "command": "bash", "args": ["-l"], "custom": 1}
    ]);
    config["daemon"]["customDaemonKey"] = json!({"kept": true});
    let paseo_file = paseo_home.join("config.json");
    std::fs::write(&paseo_file, serde_json::to_vec_pretty(&config).unwrap()).unwrap();
    let original = std::fs::read(&paseo_file).unwrap();

    let h = Harness::open(&burrow_home, Some(&paseo_home)).await;
    let got = h
        .request(json!({"type": "get_daemon_config_request"}))
        .await;
    let wire = &got["config"];
    let profiles = wire["agentProfiles"].as_array().unwrap();
    assert_eq!(profiles.len(), 2, "{wire}");
    assert_eq!(profiles[0], config["daemon"]["agentProfiles"][0]);
    assert_eq!(profiles[1], config["daemon"]["agentProfiles"][1]);
    assert_eq!(
        wire["terminalProfiles"],
        config["daemon"]["terminalProfiles"]
    );
    assert_eq!(wire["customDaemonKey"], json!({"kept": true}));
    assert_eq!(wire["browserTools"]["enabled"], false);
    assert_eq!(wire["providers"]["codex"]["enabled"], false);
    assert_eq!(wire["mcp"]["injectIntoAgents"], true);

    // `list_profiles` reports the same stored profiles, including notes.
    let listed = burrow_daemon::mcp::tools::call(&h.daemon, None, "list_profiles", json!({}))
        .await
        .unwrap();
    assert_eq!(listed["profiles"].as_array().unwrap().len(), 2);
    assert_eq!(listed["profiles"][0]["notes"], "always");
    assert_eq!(listed["profiles"][1]["modeId"], "auto");

    // Also check the DeepSeek profile form used on casa/utgard.
    let second_home = scratch("deepseek-home");
    let second_paseo = scratch("deepseek-paseo");
    std::fs::write(
        second_paseo.join("config.json"),
        serde_json::to_vec(
            &json!({"version": 1, "daemon": {"agentProfiles": [deepseek_profile()]}}),
        )
        .unwrap(),
    )
    .unwrap();
    let h2 = Harness::open(&second_home, Some(&second_paseo)).await;
    let got2 = h2
        .request(json!({"type": "get_daemon_config_request"}))
        .await;
    assert_eq!(got2["config"]["agentProfiles"][0], deepseek_profile());
    h2.stop().await;
    std::fs::remove_dir_all(&second_home).unwrap();
    std::fs::remove_dir_all(&second_paseo).unwrap();

    // First write creates Burrow's config seeded from the Paseo effective one.
    let edited = json!([{
        "id": "agent_profile_mw7pdtqo_nrwrx1ycmyd",
        "name": "default edited",
        "icon": "sparkles",
        "provider": "pi",
        "model": "opencode-go/deepseek-v4.1-flash",
        "thinkingOptionId": "high",
        "notes": "always",
        "featureValues": {"web_search": true},
        "futureField": {"kept": 1}
    }]);
    let set = h
        .request(json!({"type": "set_daemon_config_request", "config": {"agentProfiles": edited}}))
        .await;
    assert_eq!(set["config"]["agentProfiles"][0]["name"], "default edited");
    assert_eq!(
        set["config"]["agentProfiles"][0]["options"],
        json!({"web_search": true})
    );
    assert_eq!(
        set["config"]["agentProfiles"][0]["featureValues"],
        json!({"web_search": true})
    );
    assert_eq!(
        set["config"]["agentProfiles"][0]["futureField"],
        json!({"kept": 1})
    );
    assert_eq!(
        std::fs::read(&paseo_file).unwrap(),
        original,
        "Paseo config untouched"
    );
    let saved: Value =
        serde_json::from_slice(&std::fs::read(burrow_home.join("config.json")).unwrap()).unwrap();
    assert_eq!(saved["version"], 1);
    assert_eq!(saved["daemon"]["customDaemonKey"]["kept"], true);
    assert_eq!(saved["daemon"]["terminalProfiles"][0]["id"], "shell");
    assert_eq!(
        saved["daemon"]["agentProfiles"][0]["name"],
        "default edited"
    );
    assert_eq!(
        saved["daemon"]["agentProfiles"][0]["options"],
        json!({"web_search": true})
    );
    assert!(
        saved["daemon"]["agentProfiles"][0]
            .get("featureValues")
            .is_none()
    );
    h.stop().await;

    // Restart uses Burrow's own config, not Paseo's now-unrelated profiles.
    let h = Harness::open(&burrow_home, Some(&paseo_home)).await;
    let got = h
        .request(json!({"type": "get_daemon_config_request"}))
        .await;
    assert_eq!(got["config"]["agentProfiles"].as_array().unwrap().len(), 1);
    assert_eq!(got["config"]["agentProfiles"][0]["name"], "default edited");
    h.stop().await;
    std::fs::remove_dir_all(&burrow_home).unwrap();
    std::fs::remove_dir_all(&paseo_home).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn set_reload_broadcast_invalid_rejection_and_persistence() {
    let home = scratch("rpc-home");
    let h = Harness::open(&home, None).await;
    let sub = h
        .request(json!({
            "type": "session.events.set_subscription.request",
            "events": ["status.daemon_config_changed"]
        }))
        .await;
    assert!(sub["subscriptionId"].is_string());

    // Unknown keys, duplicate ids and profile order survive.
    let profiles = json!([
        {"id": "dup", "name": "One", "provider": "claude", "model": "m", "x": 1},
        {"id": "dup", "name": "Two", "provider": "pi", "future": [1, 2]}
    ]);
    let set = h
        .request(json!({
            "type": "set_daemon_config_request",
            "config": {
                "agentProfiles": profiles,
                "terminalProfiles": [{"id": "t", "name": "T", "command": "sh"}],
                "appendSystemPrompt": "be brief"
            }
        }))
        .await;
    assert_eq!(set["config"]["agentProfiles"], profiles);
    assert_eq!(set["config"]["terminalProfiles"][0]["id"], "t");
    assert_eq!(set["config"]["appendSystemPrompt"], "be brief");
    let push = h.push_status().await;
    assert_eq!(push["payload"]["status"], "daemon_config_changed");
    assert_eq!(push["payload"]["config"]["agentProfiles"], profiles);
    assert_eq!(push["payload"]["subscriptionId"], sub["subscriptionId"]);
    assert_eq!(
        h.request(json!({"type": "get_daemon_config_request"}))
            .await["config"]["terminalProfiles"][0]["id"],
        "t"
    );

    // Old client writes featureValues: options are patched over stored ones.
    let set = h
        .request(json!({
            "type": "set_daemon_config_request",
            "config": {"agentProfiles": [
                {"id": "dup", "name": "One", "provider": "claude", "options": {"a": 1, "b": 2}},
                {"id": "p", "name": "P", "provider": "claude", "featureValues": {"c": 3}}
            ]}
        }))
        .await;
    assert_eq!(
        set["config"]["agentProfiles"][0]["options"],
        json!({"a": 1, "b": 2})
    );
    assert_eq!(
        set["config"]["agentProfiles"][1]["options"],
        json!({"c": 3})
    );
    let _ = h.push_status().await;

    // Invalid profile is rejected as unknown_schema and changes nothing.
    let before = h
        .request(json!({"type": "get_daemon_config_request"}))
        .await;
    let error = h
        .client
        .request(json!({
            "type": "set_daemon_config_request",
            "config": {"agentProfiles": [{"id": "bad", "name": "Bad"}]}
        }))
        .await
        .unwrap_err();
    assert!(format!("{error:?}").contains("unknown_schema"), "{error:?}");
    assert_eq!(
        h.request(json!({"type": "get_daemon_config_request"}))
            .await["config"],
        before["config"]
    );

    // Edit Burrow's config by hand, then reload reports applied paths and pushes.
    let file = home.join("config.json");
    let mut saved: Value = serde_json::from_slice(&std::fs::read(&file).unwrap()).unwrap();
    saved["daemon"]["appendSystemPrompt"] = json!("changed on disk");
    saved["daemon"]["agentProfiles"][0]["name"] = json!("Renamed on disk");
    saved["daemon"]["listen"] = json!("127.0.0.1:9999");
    std::fs::write(&file, serde_json::to_vec_pretty(&saved).unwrap()).unwrap();
    let reloaded = h
        .request(json!({"type": "daemon.config.reload.request"}))
        .await;
    let applied: Vec<&str> = reloaded["appliedPaths"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap())
        .collect();
    assert!(applied.contains(&"daemon.agentProfiles"), "{applied:?}");
    assert!(
        applied.contains(&"daemon.appendSystemPrompt"),
        "{applied:?}"
    );
    assert_eq!(reloaded["restartRequiredPaths"], json!(["daemon.listen"]));
    assert_eq!(reloaded["overrideControlledPaths"], json!([]));
    let push = h.push_status().await;
    assert_eq!(
        push["payload"]["config"]["daemon.agentProfiles"],
        Value::Null
    );
    assert_eq!(
        push["payload"]["config"]["agentProfiles"][0]["name"],
        "Renamed on disk"
    );
    assert_eq!(
        push["payload"]["config"]["appendSystemPrompt"],
        "changed on disk"
    );

    // Bad JSON applies nothing and is a correlated handler error.
    let good = std::fs::read(&file).unwrap();
    std::fs::write(&file, b"{ not json").unwrap();
    let error = h
        .client
        .request(json!({"type": "daemon.config.reload.request"}))
        .await
        .unwrap_err();
    assert!(format!("{error:?}").contains("Invalid JSON"), "{error:?}");
    assert_eq!(
        h.request(json!({"type": "get_daemon_config_request"}))
            .await["config"]["appendSystemPrompt"],
        "changed on disk"
    );
    std::fs::write(&file, good).unwrap();
    h.stop().await;

    // Profiles survive a restart from Burrow's config.json.
    let h = Harness::open(&home, None).await;
    let got = h
        .request(json!({"type": "get_daemon_config_request"}))
        .await;
    assert_eq!(got["config"]["agentProfiles"][0]["name"], "Renamed on disk");
    assert_eq!(got["config"]["appendSystemPrompt"], "changed on disk");
    h.stop().await;
    std::fs::remove_dir_all(&home).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn missing_and_malformed_configs_start_with_defaults_and_do_not_create_files() {
    let home = scratch("missing-home");
    let paseo = scratch("missing-paseo");
    let h = Harness::open(&home, Some(&paseo)).await;
    let got = h
        .request(json!({"type": "get_daemon_config_request"}))
        .await;
    assert!(got["config"].get("agentProfiles").is_none());
    assert_eq!(got["config"]["mcp"]["injectIntoAgents"], true);
    h.stop().await;
    assert!(!home.join("config.json").exists());
    assert!(!paseo.join("config.json").exists());

    std::fs::write(home.join("config.json"), b"{ bad json").unwrap();
    let h = Harness::open(&home, Some(&paseo)).await;
    let got = h
        .request(json!({"type": "get_daemon_config_request"}))
        .await;
    assert!(got["config"].get("agentProfiles").is_none());
    // First write replaces the unreadable file atomically.
    let set = h
        .request(json!({
            "type": "set_daemon_config_request",
            "config": {"agentProfiles": [deepseek_profile()]}
        }))
        .await;
    assert_eq!(set["config"]["agentProfiles"][0], deepseek_profile());
    h.stop().await;
    let saved: Value =
        serde_json::from_slice(&std::fs::read(home.join("config.json")).unwrap()).unwrap();
    assert_eq!(saved["daemon"]["agentProfiles"][0], deepseek_profile());

    // Bad Paseo fallback likewise does not stop startup or get written.
    std::fs::remove_file(home.join("config.json")).unwrap();
    std::fs::write(paseo.join("config.json"), b"not json").unwrap();
    let h = Harness::open(&home, Some(&paseo)).await;
    let got = h
        .request(json!({"type": "get_daemon_config_request"}))
        .await;
    assert!(got["config"].get("agentProfiles").is_none());
    h.stop().await;
    assert_eq!(
        std::fs::read(paseo.join("config.json")).unwrap(),
        b"not json"
    );
    std::fs::remove_dir_all(&home).unwrap();
    std::fs::remove_dir_all(&paseo).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn profile_creation_fields_and_agent_config_apply_work() {
    let home = scratch("apply-home");
    let h = Harness::open(&home, None).await;
    let created = h
        .request(json!({
            "type": "agent.create.request",
            "labels": {},
            "config": {
                "provider": "echo",
                "cwd": h.cwd.to_string_lossy(),
                "modeId": "default",
                "model": "echo-1",
                "thinkingOptionId": "none",
                "systemPrompt": "Focus on layout",
                "featureValues": {"a": 1},
                "providerOptions": {"b": 2}
            }
        }))
        .await;
    let agent = created["agent"]["id"].as_str().unwrap().to_string();
    assert_eq!(created["agent"]["model"], "echo-1");
    assert_eq!(created["agent"]["currentModeId"], "default");
    assert_eq!(created["agent"]["thinkingOptionId"], "none");
    let config = h
        .daemon
        .read(|store| store.provider_config(&agent).cloned())
        .unwrap();
    assert_eq!(config["systemPrompt"], "Focus on layout");
    assert_eq!(config["providerOptions"], json!({"a": 1, "b": 2}));

    let applied = h
        .request(json!({
            "type": "agent.config.apply.request",
            "agentId": agent,
            "config": {
                "modelId": null,
                "modeId": "bypassPermissions",
                "thinkingOptionId": "none",
                "featureValues": {"x": 1},
                "options": {"y": 2}
            }
        }))
        .await;
    assert_eq!(applied["accepted"], true, "{applied}");
    assert!(applied["error"].is_null());
    let snapshot = h
        .request(json!({"type": "fetch_agent_request", "agentId": agent}))
        .await;
    assert!(snapshot["agent"]["model"].is_null());
    assert_eq!(snapshot["agent"]["currentModeId"], "bypassPermissions");
    let config = h
        .daemon
        .read(|store| store.provider_config(&agent).cloned())
        .unwrap();
    assert_eq!(
        config["providerOptions"],
        json!({"a": 1, "b": 2, "x": 1, "y": 2})
    );

    let feature = h
        .request(json!({
            "type": "set_agent_feature_request",
            "agentId": agent,
            "featureId": "x",
            "value": null
        }))
        .await;
    assert_eq!(feature["accepted"], true, "{feature}");
    let config = h
        .daemon
        .read(|store| store.provider_config(&agent).cloned())
        .unwrap();
    assert_eq!(config["providerOptions"], json!({"a": 1, "b": 2, "y": 2}));

    let bad_mode = h
        .request(json!({
            "type": "agent.config.apply.request",
            "agentId": agent,
            "config": {"modeId": ""}
        }))
        .await;
    assert_eq!(bad_mode["accepted"], false);
    assert!(!bad_mode["error"].as_str().unwrap().is_empty());
    h.stop().await;
    std::fs::remove_dir_all(&home).unwrap();
}
