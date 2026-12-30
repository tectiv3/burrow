//! `burrow import-paseo` against a made-up Paseo home: what comes over
//! shows up through the normal reads, what does not is reported, and a
//! second run changes nothing.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::Duration;

use burrow_daemon::paseo_import::{self, Options, Report};
use burrow_daemon::{Config, Daemon, start};
use paseo_client::{Client, ConnState, Event, EventReceiver};
use rusqlite::{Connection, params};
use serde_json::{Value, json};
use tokio::time::timeout;

const WAIT: Duration = Duration::from_secs(10);
const CWD: &str = "/home/user/code";
const ACTIVE: &str = "0b6e5d1c-2f4a-4c1e-9a43-6d0f1c2b3a41";
const ARCHIVED: &str = "5c7d9e2f-8a1b-4d3c-b6e5-7f0a1b2c3d42";
const PI: &str = "9e8d7c6b-5a49-4382-a1b0-c9d8e7f6a543";
const CODEX: &str = "1a2b3c4d-5e6f-4a7b-8c9d-0e1f2a3b4c51";
const CURSOR: &str = "2b3c4d5e-6f7a-4b8c-9d0e-1f2a3b4c5d62";
const AGY: &str = "3c4d5e6f-7a8b-4c9d-8e1f-2a3b4c5d6e73";
const OPENCODE: &str = "4d5e6f7a-8b9c-4d0e-9f2a-3b4c5d6e7f84";
const SESSION: &str = "8b32c0de-0000-4000-8000-000000000001";
const PI_SESSION: &str = "8b32c0de-0000-4000-8000-000000000002";
const THREAD: &str = "01a087d8-e44f-7c50-aa9b-4fe2043b7641";
const AGY_HANDLE: &str = r#"plugin:{"version":1,"data":{"conversationId":"9194a736"}}"#;

fn scratch() -> PathBuf {
    let dir =
        std::env::temp_dir().join(format!("burrow-import-{}", burrow_daemon::ids::agent_id()));
    fs::create_dir_all(&dir).unwrap();
    dir
}

fn write(path: &Path, text: &str) {
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, text).unwrap();
}

fn agent(id: &str, provider: &str, title: &str) -> Value {
    json!({
        "id": id, "provider": provider, "cwd": CWD, "workspaceId": "wks_0123456789abcdef",
        "createdAt": "2026-09-01T10:00:00.000Z", "updatedAt": "2026-09-02T10:00:00.000Z",
        "lastActivityAt": "2026-09-03T10:00:00.000Z",
        "lastUserMessageAt": "2026-09-03T09:59:00.000Z",
        "title": title, "labels": {"team": "core"}, "lastStatus": "idle",
        "lastModeId": "bypassPermissions",
        "config": {"modeId": "default", "model": "claude-opus-5-5", "thinkingOptionId": "high"},
        "runtimeInfo": {"provider": provider, "sessionId": SESSION, "model": "claude-opus-5-5",
                        "modeId": "bypassPermissions", "extra": {}},
        "features": [],
        "persistence": {"provider": provider, "sessionId": SESSION, "nativeHandle": SESSION,
                        "metadata": {"cwd": CWD}},
        "requiresAttention": true, "attentionReason": "finished",
        "attentionTimestamp": "2026-09-03T10:00:00.000Z",
        "internal": false, "archivedAt": null,
    })
}

/// `record` resuming `session` instead, as its provider names it.
fn resuming(mut record: Value, session: &str, mode: &str) -> Value {
    record["persistence"]["sessionId"] = session.into();
    record["persistence"]["nativeHandle"] = session.into();
    record["runtimeInfo"]["sessionId"] = session.into();
    record["lastModeId"] = mode.into();
    record
}

/// A Paseo home with an active Claude agent (with a transcript), an archived
/// Claude agent (without one), pi (with its session file), Codex, Cursor and
/// Antigravity agents, an OpenCode agent Burrow has no provider for, and a
/// corrupt record; a Claude config directory with the transcript, and pi's
/// sessions directory beside it (`pi`).
fn paseo_home(root: &Path) -> (PathBuf, PathBuf) {
    let paseo = root.join("paseo");
    let claude = root.join("claude");
    write(
        &paseo.join("projects/projects.json"),
        &json!([
            {"projectId": "prj_0123456789abcdef", "rootPath": CWD, "kind": "non_git",
             "displayName": "code", "projectKey": CWD, "customName": "Code",
             "createdAt": "2026-09-01T10:00:00.000Z", "updatedAt": "2026-09-01T10:00:00.000Z",
             "archivedAt": null},
            {"projectId": "prj_fedcba9876543210", "rootPath": "/home/user/old", "kind": "git",
             "displayName": "old", "createdAt": "2026-08-01T10:00:00.000Z",
             "updatedAt": "2026-08-01T10:00:00.000Z", "archivedAt": "2026-08-02T10:00:00.000Z"},
        ])
        .to_string(),
    );
    write(
        &paseo.join("projects/workspaces.json"),
        &json!([
            {"workspaceId": "wks_0123456789abcdef", "projectId": "prj_0123456789abcdef",
             "cwd": CWD, "kind": "directory", "displayName": "code", "title": null,
             "pinnedAt": "2026-09-01T11:00:00.000Z", "labels": ["infra"],
             "createdAt": "2026-09-01T10:00:00.000Z", "updatedAt": "2026-09-01T10:00:00.000Z",
             "archivedAt": null},
        ])
        .to_string(),
    );
    write(
        &paseo.join("projects/workspace-labels.json"),
        &json!([
            {"name": "infra", "color": "teal"},
            {"name": "Ready to ship", "color": "emerald"},
            {"name": "hex", "color": "#336699"},
        ])
        .to_string(),
    );
    let dir = paseo.join("agents/home-user-code");
    write(
        &dir.join(format!("{ACTIVE}.json")),
        &agent(ACTIVE, "claude", "Fix the build").to_string(),
    );
    let mut archived = agent(ARCHIVED, "claude", "Old work");
    archived["archivedAt"] = "2026-09-04T10:00:00.000Z".into();
    archived["persistence"]["sessionId"] = "no-such-session".into();
    write(&dir.join(format!("{ARCHIVED}.json")), &archived.to_string());
    write(
        &dir.join(format!("{PI}.json")),
        &resuming(agent(PI, "pi", "Pi agent"), PI_SESSION, "default").to_string(),
    );
    write(
        &dir.join(format!("{CODEX}.json")),
        &resuming(agent(CODEX, "codex", "Codex agent"), THREAD, "full-access").to_string(),
    );
    write(
        &dir.join(format!("{CURSOR}.json")),
        &resuming(agent(CURSOR, "cursor", "Cursor agent"), SESSION, "agent").to_string(),
    );
    let mut agy = resuming(
        agent(AGY, "antigravity", "Agy agent"),
        AGY_HANDLE,
        "default",
    );
    agy["persistence"]
        .as_object_mut()
        .unwrap()
        .remove("nativeHandle");
    write(&dir.join(format!("{AGY}.json")), &agy.to_string());
    write(
        &dir.join(format!("{OPENCODE}.json")),
        &agent(OPENCODE, "opencode", "OpenCode agent").to_string(),
    );
    let pi_session = [
        r#"{"type":"session","version":3,"id":"s1","timestamp":"2026-09-03T09:00:00.000Z","cwd":"/home/user/code"}"#,
        r#"{"type":"message","id":"b","parentId":null,"timestamp":"2026-09-03T09:00:01.000Z","message":{"role":"user","content":[{"type":"text","text":"Count the files"}]}}"#,
        r#"{"type":"message","id":"c","parentId":"b","timestamp":"2026-09-03T09:00:02.000Z","message":{"role":"assistant","content":[{"type":"text","text":"Three."}]}}"#,
    ]
    .join("\n");
    write(
        &root.join(format!(
            "pi/--home-user-code--/2026-09-03T09-00-00-000Z_{PI_SESSION}.jsonl"
        )),
        &pi_session,
    );
    write(&dir.join("broken.json"), "{\"id\": \"half a rec");

    let transcript = [
        json!({"type": "user", "uuid": "u1", "timestamp": "2026-09-03T09:59:00.000Z",
               "message": {"role": "user", "content": "Why does the build fail?"}}),
        json!({"type": "assistant", "uuid": "a1", "timestamp": "2026-09-03T09:59:30.000Z",
               "message": {"content": [{"type": "text", "text": "A missing semicolon."}]}}),
    ]
    .map(|line| line.to_string())
    .join("\n");
    write(
        &claude.join(format!("projects/-home-user-code/{SESSION}.jsonl")),
        &transcript,
    );
    (paseo, claude)
}

/// Every file under `dir` with its contents.
fn contents(dir: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    let mut files = BTreeMap::new();
    for entry in fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            files.extend(contents(&path));
        } else {
            files.insert(path.clone(), fs::read(&path).unwrap());
        }
    }
    files
}

fn options(paseo: &Path, home: &Path, claude: &Path, dry_run: bool) -> Options {
    Options {
        from: paseo.into(),
        home: home.into(),
        claude_dir: claude.into(),
        pi_sessions: claude.parent().unwrap().join("pi"),
        // No Codex here: its threads are read at the agent's first prompt.
        codex: None,
        dry_run,
    }
}

fn import(paseo: &Path, home: &Path, claude: &Path, dry_run: bool) -> Report {
    paseo_import::run(&options(paseo, home, claude, dry_run)).expect("import")
}

async fn connected(events: &EventReceiver) {
    timeout(WAIT, async {
        loop {
            if let Event::State(ConnState::Connected(_)) = events.recv().await.unwrap() {
                return;
            }
        }
    })
    .await
    .expect("connected in time");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn imports_every_shared_providers_agents_once() {
    let root = scratch();
    let (paseo, claude) = paseo_home(&root);
    let home = root.join("burrow");
    let before = contents(&paseo);

    let dry = import(&paseo, &home, &claude, true);
    assert_eq!((dry.agents, dry.projects, dry.workspaces), (6, 1, 1));
    assert!(!home.exists(), "a dry run writes nothing");

    let report = import(&paseo, &home, &claude, false);
    let text = report.lines.join("\n");
    assert_eq!(
        (report.agents, report.projects, report.workspaces),
        (6, 1, 1)
    );
    assert_eq!(
        report.lines, dry.lines,
        "the dry run said what would happen"
    );
    assert!(
        text.contains(&format!(
            "skip: agent {OPENCODE}: provider \"opencode\" (Burrow has no such provider)"
        )),
        "{text}"
    );
    assert!(
        text.contains(&format!(
            "agent {PI} \"Pi agent\": 2 timeline items, resumes Pi session {PI_SESSION}"
        )),
        "{text}"
    );
    assert!(
        text.contains(&format!(
            "warning: agent {CODEX}: Codex is not here to read thread {THREAD}"
        )),
        "{text}"
    );
    assert!(
        text.contains(&format!("warning: agent {CURSOR}: Cursor replays nothing")),
        "{text}"
    );
    assert!(
        text.contains("skip: agents/home-user-code/broken.json"),
        "{text}"
    );
    assert!(text.contains("skip: project prj_fedcba9876543210 /home/user/old: archived"));
    assert!(
        text.contains(&format!(
            "warning: agent {ARCHIVED}: no transcript for Claude session no-such-session"
        )),
        "{text}"
    );
    assert!(text.contains(&format!(
        "agent {ACTIVE} \"Fix the build\": 2 timeline items"
    )));
    assert_eq!(report.labels, 2);
    assert!(text.contains("label \"Ready to ship\""), "{text}");
    assert!(
        text.contains("skip: label #3 in projects/workspace-labels.json"),
        "{text}"
    );
    assert_eq!(report.skipped, 4);

    // Burrow serves it like any agent of its own after a restart.
    let mut config = Config::ephemeral();
    config.home = Some(home.clone());
    let daemon = Daemon::open(config).expect("open home");
    let running = start(daemon.clone()).await.expect("start");
    let client = Client::connect(paseo_client::Config::new(
        running.local_addr.to_string(),
        paseo_client::generate_client_id(),
    ));
    connected(&client.events()).await;
    let agents = client
        .request(json!({"type": "fetch_agents_request", "scope": "active"}))
        .await
        .expect("agents");
    let entries = agents["entries"].as_array().unwrap();
    assert_eq!(entries.len(), 5, "every active agent: {agents}");
    let entry = |id: &str| {
        entries
            .iter()
            .find(|e| e["agent"]["id"] == id)
            .unwrap_or_else(|| panic!("{id} in {agents}"))
    };
    let agent = &entry(ACTIVE)["agent"];
    assert_eq!(agent["id"], ACTIVE);
    assert_eq!(agent["title"], "Fix the build");
    assert_eq!(agent["labels"], json!({"team": "core"}));
    assert_eq!(agent["status"], "closed");
    assert_eq!(agent["workspaceId"], "wks_0123456789abcdef");
    assert_eq!(agent["currentModeId"], "bypassPermissions");
    assert_eq!(agent["model"], "claude-opus-5-5");
    assert_eq!(agent["thinkingOptionId"], "high");
    assert_eq!(agent["persistence"]["sessionId"], SESSION);
    assert_eq!(agent["createdAt"], "2026-09-01T10:00:00.000Z");
    assert_eq!(agent["updatedAt"], "2026-09-03T10:00:00.000Z");
    assert_eq!(agent["requiresAttention"], true);
    assert_eq!(agent["attentionReason"], "finished");
    assert_eq!(entry(ACTIVE)["project"]["projectName"], "Code");
    // The others resume their own provider's session, from Paseo's handle.
    for (id, provider, session, mode) in [
        (PI, "pi", PI_SESSION, "default"),
        (CODEX, "codex", THREAD, "full-access"),
        (CURSOR, "cursor", SESSION, "agent"),
        (AGY, "antigravity", AGY_HANDLE, "default"),
    ] {
        let agent = &entry(id)["agent"];
        assert_eq!(agent["provider"], provider, "{agent}");
        assert_eq!(agent["persistence"]["sessionId"], session, "{agent}");
        assert_eq!(agent["currentModeId"], mode, "{agent}");
        assert_eq!(agent["status"], "closed");
    }

    let page = client
        .request(
            json!({"type": "fetch_agent_timeline_request", "agentId": ACTIVE,
                        "direction": "tail", "limit": 40}),
        )
        .await
        .expect("timeline");
    let items: Vec<&Value> = page["entries"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| &e["item"])
        .collect();
    assert_eq!(items.len(), 2, "{page}");
    assert_eq!(items[0]["type"], "user_message");
    assert_eq!(items[0]["text"], "Why does the build fail?");
    assert_eq!(items[1]["text"], "A missing semicolon.");

    let archived = client
        .request(json!({"type": "fetch_agent_request", "agentId": ARCHIVED}))
        .await
        .expect("archived agent");
    assert_eq!(archived["agent"]["archivedAt"], "2026-09-04T10:00:00.000Z");
    assert_eq!(archived["agent"]["title"], "Old work");
    let pi = client
        .request(
            json!({"type": "fetch_agent_timeline_request", "agentId": PI,
                        "direction": "tail", "limit": 40}),
        )
        .await
        .expect("pi timeline");
    let texts: Vec<&Value> = pi["entries"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| &e["item"]["text"])
        .collect();
    assert_eq!(texts, [&json!("Count the files"), &json!("Three.")], "{pi}");
    let opencode = client
        .request(json!({"type": "fetch_agent_request", "agentId": OPENCODE}))
        .await
        .expect("opencode agent");
    assert!(opencode["agent"].is_null());

    let workspaces = client
        .request(json!({"type": "fetch_workspaces_request"}))
        .await
        .expect("workspaces");
    let workspace = &workspaces["entries"][0];
    assert_eq!(workspace["id"], "wks_0123456789abcdef");
    assert_eq!(workspace["projectId"], "prj_0123456789abcdef");
    assert_eq!(workspace["labels"], json!(["infra"]));
    assert_eq!(workspace["pinnedAt"], "2026-09-01T11:00:00.000Z");
    // The catalog, so the assignment keeps its colour.
    let labels = client
        .request(json!({"type": "workspace.label.list.request"}))
        .await
        .expect("labels");
    assert_eq!(
        labels["labels"],
        json!([{"name": "infra", "color": "teal"}, {"name": "Ready to ship", "color": "emerald"}])
    );

    // Changes made in Burrow since then.
    daemon.apply(|store| {
        let mut agent = store.agents.get(ACTIVE).cloned().unwrap();
        agent.title = Some("Renamed in burrow".into());
        ((), store.upsert_agent(agent))
    });
    client
        .request(
            json!({"type": "workspace.label.update.request", "name": "infra",
                        "color": "red"}),
        )
        .await
        .expect("recolour");
    drop(client);
    running.shutdown().await;
    daemon.close().unwrap();
    drop(daemon);

    let saved = fs::read(home.join(format!("agents/{ACTIVE}.json"))).unwrap();
    let timeline = fs::read(home.join(format!("timelines/{ACTIVE}.jsonl"))).unwrap();
    let again = import(&paseo, &home, &claude, false);
    assert_eq!(
        (again.agents, again.projects, again.workspaces),
        (0, 0, 0),
        "{:?}",
        again.lines
    );
    assert_eq!(again.labels, 0);
    assert_eq!(again.present, 10, "{:?}", again.lines);
    let catalog = burrow_daemon::persist::read(&home).unwrap().labels;
    assert_eq!(
        serde_json::to_value(&catalog).unwrap(),
        json!([{"name": "infra", "color": "red"}, {"name": "Ready to ship", "color": "emerald"}]),
        "Burrow's colour wins"
    );
    assert_eq!(
        fs::read(home.join(format!("agents/{ACTIVE}.json"))).unwrap(),
        saved,
        "the second run leaves the agent as Burrow has it"
    );
    assert_eq!(
        fs::read(home.join(format!("timelines/{ACTIVE}.jsonl"))).unwrap(),
        timeline
    );
    assert!(String::from_utf8_lossy(&saved).contains("Renamed in burrow"));

    assert_eq!(contents(&paseo), before, "the Paseo home is never written");
    fs::remove_dir_all(&root).unwrap();
}

/// A new Burrow takes Paseo's server id, so clients see the same host; one
/// that has its own keeps it.
#[test]
fn a_new_burrow_takes_paseos_server_id() {
    let root = scratch();
    let (paseo, claude) = paseo_home(&root);
    write(&paseo.join("server-id"), "srv_paseo_host\n");
    let fresh = root.join("fresh");
    import(&paseo, &fresh, &claude, true);
    assert!(
        !fresh.join("server-id").exists(),
        "a dry run writes nothing"
    );
    let report = import(&paseo, &fresh, &claude, false);
    assert!(report.lines.iter().any(|l| l.contains("srv_paseo_host")));
    assert_eq!(
        fs::read_to_string(fresh.join("server-id")).unwrap(),
        "srv_paseo_host"
    );
    let own = root.join("own");
    write(&own.join("server-id"), "srv_burrows_own");
    import(&paseo, &own, &claude, false);
    assert_eq!(
        fs::read_to_string(own.join("server-id")).unwrap(),
        "srv_burrows_own"
    );
    fs::remove_dir_all(&root).unwrap();
}

#[test]
fn the_phones_paseo_notified_come_over() {
    let root = scratch();
    let (paseo, claude) = paseo_home(&root);
    write(
        &paseo.join("push-tokens.json"),
        r#"{"subscriptions": [
            {"token": "ExponentPushToken[phone]", "expiresAt": "2099-01-01T00:00:00.000Z"},
            {"token": "ExponentPushToken[lapsed]", "expiresAt": "2020-01-01T00:00:00.000Z"}]}"#,
    );
    let home = root.join("burrow");
    let dry = import(&paseo, &home, &claude, true);
    assert!(
        dry.lines
            .iter()
            .any(|l| l == "1 push token for Paseo's apps"),
        "{:?}",
        dry.lines
    );
    assert!(
        !home.join("push-tokens.json").exists(),
        "a dry run writes nothing"
    );
    import(&paseo, &home, &claude, false);
    let tokens = burrow_daemon::push::Tokens::open(Some(&home));
    assert_eq!(tokens.active(), ["ExponentPushToken[phone]"]);
    fs::remove_dir_all(&root).unwrap();
}

#[test]
fn paseos_schedules_come_over_as_they_are() {
    let root = scratch();
    let (paseo, claude) = paseo_home(&root);
    let heartbeat = json!({
        "id": "4f2a9c1e", "name": "Daily delivery", "prompt": "Report in",
        "cadence": {"type": "cron", "expression": "0 9,17 * * *", "timezone": "America/Chicago"},
        "target": {"type": "agent", "agentId": ACTIVE}, "status": "paused",
        "createdAt": "2026-10-18T04:38:37.607Z", "updatedAt": "2026-10-19T05:53:43.528Z",
        "nextRunAt": null, "lastRunAt": null, "pausedAt": "2026-10-19T05:53:43.528Z",
        "expiresAt": null, "maxRuns": 44, "runs": [],
    });
    write(
        &paseo.join("schedules/4f2a9c1e.json"),
        &heartbeat.to_string(),
    );
    write(&paseo.join("schedules/broken.json"), "{");
    let home = root.join("burrow");
    let dry = import(&paseo, &home, &claude, true);
    let line = "schedule 4f2a9c1e \"Daily delivery\", paused";
    assert!(dry.lines.iter().any(|l| l == line), "{:?}", dry.lines);
    assert!(!home.join("schedules").exists(), "a dry run writes nothing");
    import(&paseo, &home, &claude, false);
    let copied: Value =
        serde_json::from_str(&fs::read_to_string(home.join("schedules/4f2a9c1e.json")).unwrap())
            .unwrap();
    assert_eq!(copied, heartbeat);
    let again = import(&paseo, &home, &claude, false);
    assert!(
        again
            .lines
            .iter()
            .any(|l| l == "already in burrow: schedule 4f2a9c1e \"Daily delivery\"")
    );
    fs::remove_dir_all(&root).unwrap();
}

#[test]
fn refuses_a_home_inside_the_paseo_home() {
    let root = scratch();
    let (paseo, claude) = paseo_home(&root);
    let result = paseo_import::run(&options(&paseo, &paseo.join("burrow"), &claude, false));
    assert!(result.is_err());
    assert!(!paseo.join("burrow").exists());
    fs::remove_dir_all(&root).unwrap();
}

#[test]
fn an_agent_outside_any_workspace_gets_one_for_its_cwd() {
    let root = scratch();
    let (paseo, claude) = paseo_home(&root);
    let mut record = agent(ACTIVE, "claude", "Loose");
    record.as_object_mut().unwrap().remove("workspaceId");
    write(
        &paseo.join(format!("agents/home-user-code/{ACTIVE}.json")),
        &record.to_string(),
    );
    fs::remove_file(paseo.join("projects/workspaces.json")).unwrap();
    let home = root.join("burrow");
    let report = import(&paseo, &home, &claude, false);
    assert_eq!(report.workspaces, 0);
    let loaded = burrow_daemon::persist::read(&home).unwrap();
    let imported = loaded
        .agents
        .iter()
        .find(|a| a.snapshot.id == ACTIVE)
        .unwrap();
    let workspace = loaded
        .workspaces
        .iter()
        .find(|w| Some(&w.workspace_id) == imported.snapshot.workspace_id.as_ref())
        .expect("a workspace for its cwd");
    assert_eq!(workspace.cwd, CWD);
    // Paseo's project for that root is the one it joins.
    assert_eq!(workspace.project_id, "prj_0123456789abcdef");
    fs::remove_dir_all(&root).unwrap();
}

fn database_workspace(id: &str, project_id: &str, archived_at: Option<&str>) -> Value {
    json!({
        "workspaceId": id, "projectId": project_id, "cwd": CWD, "kind": "directory",
        "displayName": "code", "title": null, "branch": null, "worktreeRoot": null,
        "baseBranch": null, "isPaseoOwnedWorktree": false, "isPaseoOwnedDirectory": false,
        "mainRepoRoot": null, "createdAt": "2026-09-01T10:00:00.000Z",
        "updatedAt": "2026-09-01T10:00:00.000Z", "archivedAt": archived_at,
        "pinnedAt": "2026-09-01T11:00:00.000Z", "labels": ["infra"], "metadata": {},
        "background": false,
    })
}

fn insert_database_agent(conn: &Connection, record: &Value) {
    let record_json = record.to_string();
    conn.execute(
        "INSERT INTO agents (id, provider, cwd, workspace_id, title, last_status, internal, \
         background, created_at, updated_at, last_activity_at, last_user_message_at, archived_at, \
         record_json) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14)",
        params![
            record["id"].as_str().unwrap_or("missing-id"),
            record["provider"].as_str().unwrap_or("claude"),
            record["cwd"].as_str().unwrap_or(CWD),
            record["workspaceId"].as_str(),
            record["title"].as_str(),
            record["lastStatus"].as_str().unwrap_or("closed"),
            record["internal"].as_bool().map(i64::from).unwrap_or(0),
            record["background"].as_bool().map(i64::from).unwrap_or(0),
            record["createdAt"]
                .as_str()
                .unwrap_or("2026-09-01T10:00:00.000Z"),
            record["updatedAt"]
                .as_str()
                .unwrap_or("2026-09-01T10:00:00.000Z"),
            record["lastActivityAt"].as_str(),
            record["lastUserMessageAt"].as_str(),
            record["archivedAt"].as_str(),
            record_json,
        ],
    )
    .unwrap();
}

fn insert_database_workspace(conn: &Connection, record: &Value) {
    let record_json = record.to_string();
    conn.execute(
        "INSERT INTO workspaces (workspace_id, project_id, background, created_at, updated_at, \
         archived_at, record_json) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
        params![
            record["workspaceId"]
                .as_str()
                .unwrap_or("missing-workspace"),
            record["projectId"].as_str(),
            record["background"].as_bool().map(i64::from).unwrap_or(0),
            record["createdAt"]
                .as_str()
                .unwrap_or("2026-09-01T10:00:00.000Z"),
            record["updatedAt"]
                .as_str()
                .unwrap_or("2026-09-01T10:00:00.000Z"),
            record["archivedAt"].as_str(),
            record_json,
        ],
    )
    .unwrap();
}

fn write_database(paseo: &Path, agents: &[Value], workspaces: &[Value]) {
    fs::create_dir_all(paseo).unwrap();
    let conn = Connection::open(paseo.join("paseo.db")).unwrap();
    conn.execute_batch(
        "CREATE TABLE agents (
            id TEXT PRIMARY KEY,
            provider TEXT NOT NULL,
            cwd TEXT NOT NULL,
            workspace_id TEXT,
            title TEXT,
            last_status TEXT NOT NULL,
            internal INTEGER NOT NULL DEFAULT 0,
            background INTEGER NOT NULL DEFAULT 0,
            owner_daemon_id TEXT,
            owner_execution_id TEXT,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            last_activity_at TEXT,
            last_user_message_at TEXT,
            archived_at TEXT,
            record_json TEXT NOT NULL
        );
        CREATE TABLE workspaces (
            workspace_id TEXT PRIMARY KEY,
            project_id TEXT,
            background INTEGER NOT NULL DEFAULT 0,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            archived_at TEXT,
            record_json TEXT NOT NULL
        );",
    )
    .unwrap();
    for record in agents {
        insert_database_agent(&conn, record);
    }
    for record in workspaces {
        insert_database_workspace(&conn, record);
    }
}

#[test]
fn imports_agents_and_workspaces_from_paseo_023_database() {
    let root = scratch();
    let paseo = root.join("paseo");
    let claude = root.join("claude");
    let active_workspace = "wks_0123456789abcdef";
    let archived_workspace = "wks_archived_in_use";
    let unused_archived_workspace = "wks_archived_unused";
    let archived_agent = "5c7d9e2f-8a1b-4d3c-b6e5-7f0a1b2c3d42";
    write(
        &paseo.join("projects/projects.json"),
        &json!([
            {"projectId": "prj_0123456789abcdef", "rootPath": CWD, "kind": "non_git",
             "displayName": "code", "projectKey": CWD, "customName": "Code",
             "createdAt": "2026-09-01T10:00:00.000Z", "updatedAt": "2026-09-01T10:00:00.000Z",
             "archivedAt": null},
            {"projectId": "prj_fedcba9876543210", "rootPath": "/home/user/old", "kind": "git",
             "displayName": "old", "createdAt": "2026-08-01T10:00:00.000Z",
             "updatedAt": "2026-08-01T10:00:00.000Z", "archivedAt": "2026-08-02T10:00:00.000Z"},
        ])
        .to_string(),
    );
    write(
        &paseo.join("projects/workspace-labels.json"),
        &json!([
            {"name": "infra", "color": "teal"},
            {"name": "Ready to ship", "color": "emerald"},
        ])
        .to_string(),
    );
    // Paseo 0.23 leaves these behind after moving the registries to SQLite.
    fs::create_dir_all(paseo.join("agents.migrated")).unwrap();
    write(
        &paseo.join("projects/workspaces.v2.json.sqlite-migrated"),
        r#"{"migratedToSqlite":true,"database":"paseo.db"}"#,
    );
    let mut archived_agent_record = agent(archived_agent, "claude", "Old work");
    archived_agent_record["archivedAt"] = "2026-09-04T10:00:00.000Z".into();
    archived_agent_record["persistence"]["sessionId"] = "no-such-session".into();
    let mut archived_workspace_record = database_workspace(
        archived_workspace,
        "prj_0123456789abcdef",
        Some("2026-09-05T10:00:00.000Z"),
    );
    archived_workspace_record["title"] = "Archived but still in use".into();
    let mut active_agent = agent(ACTIVE, "claude", "Fix the build");
    active_agent["workspaceId"] = archived_workspace.into();
    write_database(
        &paseo,
        &[
            active_agent,
            archived_agent_record,
            agent(OPENCODE, "opencode", "OpenCode agent"),
            json!({"id": "not-a-valid-agent"}),
        ],
        &[
            database_workspace(active_workspace, "prj_0123456789abcdef", None),
            archived_workspace_record,
            database_workspace(
                unused_archived_workspace,
                "prj_0123456789abcdef",
                Some("2026-09-06T10:00:00.000Z"),
            ),
        ],
    );
    let transcript = [
        json!({"type": "user", "uuid": "u1", "timestamp": "2026-09-03T09:59:00.000Z",
               "message": {"role": "user", "content": "Why does the build fail?"}}),
        json!({"type": "assistant", "uuid": "a1", "timestamp": "2026-09-03T09:59:30.000Z",
               "message": {"content": [{"type": "text", "text": "A missing semicolon."}]}}),
    ]
    .map(|line| line.to_string())
    .join("\n");
    write(
        &claude.join(format!("projects/-home-user-code/{SESSION}.jsonl")),
        &transcript,
    );

    let home = root.join("burrow");
    let dry = import(&paseo, &home, &claude, true);
    assert_eq!((dry.agents, dry.projects, dry.workspaces), (2, 1, 2));
    assert_eq!(dry.labels, 2);
    assert_eq!(dry.skipped, 4);
    assert!(!home.exists(), "a dry run writes nothing");
    assert!(
        !dry.lines
            .iter()
            .any(|line| line.contains("shows Paseo moved")),
        "the database answered for both registries: {:?}",
        dry.lines
    );

    let report = import(&paseo, &home, &claude, false);
    assert_eq!(
        (
            report.agents,
            report.projects,
            report.workspaces,
            report.labels
        ),
        (2, 1, 2, 2)
    );
    assert_eq!(report.lines, dry.lines);
    let text = report.lines.join("\n");
    assert!(text.contains("paseo.db: 3 agents"), "{text}");
    assert!(text.contains("paseo.db: 3 workspaces"), "{text}");
    assert!(
        text.contains("skip: agent #4 in paseo.db"),
        "a corrupt database record is skipped on its own: {text}"
    );
    assert!(
        text.contains(&format!(
            "skip: workspace {unused_archived_workspace} {CWD}: archived"
        )),
        "{text}"
    );

    let loaded = burrow_daemon::persist::read(&home).unwrap();
    let active = loaded
        .agents
        .iter()
        .find(|record| record.snapshot.id == ACTIVE)
        .expect("the active agent");
    assert_eq!(active.snapshot.title.as_deref(), Some("Fix the build"));
    assert_eq!(
        active.snapshot.workspace_id.as_deref(),
        Some(archived_workspace)
    );
    assert_eq!(
        active.snapshot.labels.get("team").map(String::as_str),
        Some("core")
    );
    assert_eq!(
        active.snapshot.persistence.as_ref().unwrap()["sessionId"],
        SESSION
    );
    assert_eq!(active.snapshot.updated_at, "2026-09-03T10:00:00.000Z");
    let archived = loaded
        .agents
        .iter()
        .find(|record| record.snapshot.id == archived_agent)
        .expect("the archived agent");
    assert_eq!(
        archived.snapshot.archived_at.as_deref(),
        Some("2026-09-04T10:00:00.000Z")
    );
    assert!(
        loaded
            .agents
            .iter()
            .all(|record| record.snapshot.id != OPENCODE)
    );

    let workspace = loaded
        .workspaces
        .iter()
        .find(|workspace| workspace.workspace_id == active_workspace)
        .expect("the active workspace from paseo.db");
    assert_eq!(workspace.project_id, "prj_0123456789abcdef");
    assert_eq!(workspace.cwd, CWD);
    assert_eq!(workspace.labels, ["infra"]);
    assert_eq!(
        workspace.pinned_at.as_deref(),
        Some("2026-09-01T11:00:00.000Z")
    );
    let archived_workspace_record = loaded
        .workspaces
        .iter()
        .find(|workspace| workspace.workspace_id == archived_workspace)
        .expect("the archived workspace used by an active agent");
    assert_eq!(archived_workspace_record.project_id, "prj_0123456789abcdef");
    assert_eq!(
        archived_workspace_record.title.as_deref(),
        Some("Archived but still in use")
    );
    assert_eq!(archived_workspace_record.archived_at, None);
    assert!(
        loaded
            .workspaces
            .iter()
            .all(|workspace| workspace.workspace_id != unused_archived_workspace)
    );
    assert!(
        loaded
            .projects
            .iter()
            .any(|project| project.project_id == "prj_0123456789abcdef")
    );
    assert!(
        loaded
            .projects
            .iter()
            .all(|project| project.project_id != "prj_fedcba9876543210")
    );
    assert_eq!(
        loaded
            .labels
            .iter()
            .map(|label| label.name.as_str())
            .collect::<Vec<_>>(),
        ["infra", "Ready to ship"]
    );
    fs::remove_dir_all(&root).unwrap();
}

#[test]
fn database_rows_win_when_legacy_files_also_exist() {
    let root = scratch();
    let paseo = root.join("paseo");
    write(
        &paseo.join("projects/projects.json"),
        &json!([
            {"projectId": "prj_0123456789abcdef", "rootPath": CWD, "kind": "non_git",
             "displayName": "code", "projectKey": CWD,
             "createdAt": "2026-09-01T10:00:00.000Z", "updatedAt": "2026-09-01T10:00:00.000Z",
             "archivedAt": null},
        ])
        .to_string(),
    );
    let legacy_agent = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa";
    write(
        &paseo.join(format!("agents/home-user-code/{legacy_agent}.json")),
        &agent(legacy_agent, "claude", "Legacy agent").to_string(),
    );
    write(
        &paseo.join("projects/workspaces.json"),
        &json!([
            {"workspaceId": "wks_legacy", "projectId": "prj_0123456789abcdef",
             "cwd": CWD, "kind": "directory", "displayName": "legacy",
             "createdAt": "2026-09-01T10:00:00.000Z",
             "updatedAt": "2026-09-01T10:00:00.000Z", "archivedAt": null},
        ])
        .to_string(),
    );
    let mut db_agent = agent(ACTIVE, "claude", "Database agent");
    db_agent["workspaceId"] = "wks_database".into();
    write_database(
        &paseo,
        &[db_agent],
        &[database_workspace(
            "wks_database",
            "prj_0123456789abcdef",
            None,
        )],
    );
    let home = root.join("burrow");
    let report = import(&paseo, &home, &root.join("claude"), false);
    assert_eq!((report.agents, report.workspaces), (1, 1));
    let loaded = burrow_daemon::persist::read(&home).unwrap();
    assert!(
        loaded
            .agents
            .iter()
            .any(|record| record.snapshot.id == ACTIVE)
    );
    assert!(
        loaded
            .agents
            .iter()
            .all(|record| record.snapshot.id != legacy_agent)
    );
    assert!(
        loaded
            .workspaces
            .iter()
            .any(|workspace| workspace.workspace_id == "wks_database")
    );
    assert!(
        loaded
            .workspaces
            .iter()
            .all(|workspace| workspace.workspace_id != "wks_legacy")
    );
    fs::remove_dir_all(&root).unwrap();
}

#[test]
fn falls_back_to_legacy_json_when_database_tables_are_absent_or_empty() {
    let root = scratch();
    let (paseo, claude) = paseo_home(&root);
    let conn = Connection::open(paseo.join("paseo.db")).unwrap();
    conn.execute_batch(
        "CREATE TABLE workspaces (
            workspace_id TEXT PRIMARY KEY,
            project_id TEXT,
            background INTEGER NOT NULL DEFAULT 0,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            archived_at TEXT,
            record_json TEXT NOT NULL
        );",
    )
    .unwrap();
    let home = root.join("burrow");
    let report = import(&paseo, &home, &claude, false);
    assert_eq!(
        (report.agents, report.projects, report.workspaces),
        (6, 1, 1),
        "{:?}",
        report.lines
    );
    fs::remove_dir_all(&root).unwrap();
}

#[test]
fn warns_when_migrated_files_have_no_readable_database() {
    let root = scratch();
    let paseo = root.join("paseo");
    fs::create_dir_all(paseo.join("agents.migrated")).unwrap();
    write(
        &paseo.join("projects/workspaces.v2.json.sqlite-migrated"),
        r#"{"migratedToSqlite":true,"database":"paseo.db"}"#,
    );
    write(&paseo.join("projects/projects.json"), "[]");
    let home = root.join("burrow");
    let report = import(&paseo, &home, &root.join("claude"), true);
    assert_eq!((report.agents, report.workspaces), (0, 0));
    let text = report.lines.join("\n");
    assert_eq!(report.warnings, 2, "{text}");
    assert!(text.contains("agents.migrated"), "{text}");
    assert!(
        text.contains("projects/workspaces.v2.json.sqlite-migrated"),
        "{text}"
    );
    assert_eq!(text.matches("restore paseo.db").count(), 2, "{text}");

    write(&paseo.join("paseo.db"), "not sqlite");
    let report = import(&paseo, &home, &root.join("claude"), true);
    let text = report.lines.join("\n");
    assert!(text.contains("paseo.db: cannot read database"), "{text}");
    assert!(text.contains("agents.migrated"), "{text}");
    assert!(
        text.contains("projects/workspaces.v2.json.sqlite-migrated"),
        "{text}"
    );
    assert_eq!(report.agents, 0);
    assert_eq!(report.workspaces, 0);
    fs::remove_dir_all(&root).unwrap();
}
