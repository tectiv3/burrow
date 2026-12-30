//! Commit explorer requests and workspace worktree stats through
//! `paseo-client` on scratch repositories.

use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;

use burrow_daemon::git::canonical;
use burrow_daemon::{Config, Daemon, Running, start};
use burrow_provider::echo::EchoProvider;
use paseo_client::{Client, ConnState, Event, EventReceiver};
use serde_json::{Value, json};
use tokio::time::timeout;

const WAIT: Duration = Duration::from_secs(20);

struct Temp(PathBuf);

impl Temp {
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "burrow-commits-int-{name}-{}",
            burrow_daemon::ids::agent_id()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        Self(canonical(&dir))
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for Temp {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn text(path: &Path) -> String {
    path.to_string_lossy().into_owned()
}

fn git(dir: &Path, args: &[&str]) -> String {
    let config = std::env::temp_dir().join("burrow-commits-int-gitconfig");
    let _ = std::fs::write(&config, "");
    let output = Command::new("git")
        .arg("-C")
        .arg(dir)
        .args(args)
        .env("GIT_EDITOR", "true")
        .env("GIT_SEQUENCE_EDITOR", "true")
        .env("EDITOR", "true")
        .env("VISUAL", "true")
        .env("GIT_CONFIG_GLOBAL", &config)
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .output()
        .expect("git runs");
    assert!(
        output.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8_lossy(&output.stdout).trim().to_string()
}

fn init_repo(dir: &Path) {
    git(dir, &["init", "-q", "-b", "main"]);
    git(dir, &["config", "user.name", "Test"]);
    git(dir, &["config", "user.email", "test@example.invalid"]);
}

fn repo(dir: &Path) {
    init_repo(dir);
    std::fs::write(dir.join("notes.txt"), "one\ntwo\n").unwrap();
    git(dir, &["add", "."]);
    git(dir, &["commit", "-q", "-m", "first"]);
    std::fs::write(dir.join("notes.txt"), "one\nthree\n").unwrap();
    git(dir, &["add", "."]);
    git(dir, &["commit", "-q", "-m", "second\n\nBody line."]);
}

struct Side {
    running: Running,
    daemon: Arc<Daemon>,
    client: Client,
    events: EventReceiver,
    _home: Temp,
}

impl Side {
    async fn connect() -> Self {
        let home = Temp::new("home");
        let mut config = Config::ephemeral();
        config.home = Some(home.path().to_path_buf());
        let daemon = Daemon::open(config).unwrap();
        daemon.agents.register(Arc::new(EchoProvider::default()));
        let running = start(daemon.clone()).await.unwrap();
        let client = Client::connect(paseo_client::Config::new(
            running.local_addr.to_string(),
            paseo_client::generate_client_id(),
        ));
        let events = client.events();
        timeout(WAIT, async {
            loop {
                if let Event::State(ConnState::Connected(info)) = events.recv().await.unwrap() {
                    assert!(info.has("commitGraph"));
                    assert!(info.has("checkoutDiffAll"));
                    return;
                }
            }
        })
        .await
        .expect("connected");
        Self {
            running,
            daemon,
            client,
            events,
            _home: home,
        }
    }

    async fn request(&self, message: Value) -> Value {
        self.client.request(message).await.expect("request")
    }

    async fn until(&self, what: &str, matches: impl Fn(&Value) -> bool) -> Vec<Value> {
        let mut seen = Vec::new();
        timeout(WAIT, async {
            loop {
                let Event::Message(message) = self.events.recv().await.expect("client open") else {
                    continue;
                };
                let hit = matches(&message);
                seen.push(message);
                if hit {
                    return;
                }
            }
        })
        .await
        .unwrap_or_else(|_| panic!("no {what} within {WAIT:?}; saw {seen:#?}"));
        seen
    }

    async fn stop(self) {
        drop(self.client);
        self.running.shutdown().await;
        self.daemon.close().unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn commit_graph_get_and_file_diff_work_over_the_wire() {
    let dir = Temp::new("graph");
    repo(dir.path());
    let side = Side::connect().await;
    let head = git(dir.path(), &["rev-parse", "HEAD"]);
    let parent = git(dir.path(), &["rev-parse", "HEAD^"]);

    let graph = side
        .request(json!({
            "type": "checkout.commits.graph.request",
            "cwd": text(dir.path()),
            "scope": "local",
            "expanded": [],
            "limit": 1,
        }))
        .await;
    assert!(graph["error"].is_null(), "{graph}");
    assert_eq!(graph["headSha"], head);
    assert_eq!(graph["hasMore"], true);
    let commits = graph["commits"].as_array().unwrap();
    assert_eq!(commits.len(), 1);
    assert_eq!(commits[0]["sha"], head);
    assert_eq!(commits[0]["parents"], json!([parent]));
    assert_eq!(commits[0]["subject"], "second");
    assert_eq!(commits[0]["hasBody"], true);
    assert_eq!(commits[0]["isOnRemote"], true);
    assert_eq!(commits[0]["isOnOrigin"], false);
    assert_eq!(commits[0]["refs"][0]["name"], "main");

    let full = side
        .request(json!({
            "type": "checkout.commits.graph.request",
            "cwd": text(dir.path()),
            "scope": "local",
            "expanded": [],
            "limit": 300,
        }))
        .await;
    assert_eq!(full["hasMore"], false);
    assert_eq!(full["commits"].as_array().unwrap().len(), 2);

    let detail = side
        .request(json!({
            "type": "checkout.commits.get.request",
            "cwd": text(dir.path()),
            "sha": head,
        }))
        .await;
    assert!(detail["error"].is_null(), "{detail}");
    assert_eq!(detail["body"], "Body line.");
    assert_eq!(detail["files"][0]["path"], "notes.txt");
    assert_eq!(detail["files"][0]["status"], "modified");

    let diff = side
        .request(json!({
            "type": "checkout.commits.file_diff.request",
            "cwd": text(dir.path()),
            "sha": head,
            "path": "notes.txt",
        }))
        .await;
    assert!(diff["error"].is_null(), "{diff}");
    assert_eq!(diff["file"]["path"], "notes.txt");
    assert_eq!(diff["file"]["status"], "ok");
    assert_eq!(diff["file"]["additions"], 1);
    assert_eq!(diff["file"]["deletions"], 1);

    // Renamed and edited content reports the old path and the edits.
    git(dir.path(), &["mv", "notes.txt", "renamed.txt"]);
    std::fs::write(dir.path().join("renamed.txt"), "one\nthree\nfour\n").unwrap();
    git(dir.path(), &["add", "-A"]);
    git(dir.path(), &["commit", "-q", "-m", "rename and edit"]);
    let rename = git(dir.path(), &["rev-parse", "HEAD"]);
    let renamed = side
        .request(json!({
            "type": "checkout.commits.file_diff.request",
            "cwd": text(dir.path()),
            "sha": rename,
            "path": "renamed.txt",
        }))
        .await;
    assert!(renamed["error"].is_null(), "{renamed}");
    assert_eq!(renamed["file"]["oldPath"], "notes.txt");
    assert_eq!(renamed["file"]["status"], "ok");
    assert_eq!(renamed["file"]["isNew"], false);
    assert_eq!(renamed["file"]["additions"], 1);
    assert_eq!(renamed["file"]["deletions"], 0);

    let plain = Temp::new("plain");
    let error = side
        .request(json!({
            "type": "checkout.commits.graph.request",
            "cwd": text(plain.path()),
            "scope": "local",
            "expanded": [],
            "limit": 10,
        }))
        .await;
    assert_eq!(error["error"]["code"], "NOT_GIT_REPO");
    assert_eq!(error["commits"], json!([]));
    assert_eq!(error["hasMore"], false);

    let invalid = side
        .client
        .request(json!({
            "type": "checkout.commits.graph.request",
            "cwd": text(dir.path()),
            "scope": "local",
            "expanded": [],
            "limit": 0,
        }))
        .await
        .expect_err("limit out of range is refused");
    assert!(
        matches!(invalid, paseo_client::Error::Rpc { code: Some(ref code), .. } if code == "unknown_schema"),
        "{invalid}"
    );
    side.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn workspace_descriptor_carries_uncommitted_worktree_stat() {
    let dir = Temp::new("stat");
    repo(dir.path());
    let side = Side::connect().await;
    let project = side
        .request(json!({"type": "project.add.request", "cwd": text(dir.path())}))
        .await;
    assert!(project["error"].is_null(), "{project}");
    let made = side
        .request(json!({
            "type": "workspace.create.request",
            "source": {"kind": "directory", "path": text(dir.path())},
        }))
        .await;
    assert!(made["error"].is_null(), "{made}");
    assert_eq!(
        made["workspace"]["worktreeStat"],
        json!({"additions": 0, "deletions": 0})
    );
    let workspace_id = made["workspace"]["id"].as_str().unwrap().to_string();

    // Subscribe so the refreshed stat arrives as a workspace_update.
    let listed = side
        .request(json!({"type": "fetch_workspaces_request", "subscribe": {}}))
        .await;
    let listed_entries = listed["entries"].as_array().unwrap();
    assert!(
        listed_entries
            .iter()
            .any(|w| w["id"] == workspace_id.as_str())
    );

    std::fs::write(dir.path().join("notes.txt"), "one\nchanged\nmore\n").unwrap();
    std::fs::write(dir.path().join("untracked.txt"), "new1\nnew2\n").unwrap();
    side.daemon.worktree_stats.invalidate(dir.path());
    // The fetch returns immediately with the cached value while scheduling
    // the blocking git scan in the background.
    let _ = side
        .request(json!({"type": "fetch_workspaces_request"}))
        .await;
    side.until("the worktree stat update", |m| {
        m["type"] == "workspace_update"
            && m["payload"]["workspace"]["id"] == workspace_id.as_str()
            && m["payload"]["workspace"]["worktreeStat"] == json!({"additions": 4, "deletions": 1})
    })
    .await;
    let refreshed = side
        .request(json!({"type": "fetch_workspaces_request"}))
        .await;
    let workspace = refreshed["entries"]
        .as_array()
        .unwrap()
        .iter()
        .find(|w| w["id"] == workspace_id.as_str())
        .expect("workspace listed");
    assert_eq!(
        workspace["worktreeStat"],
        json!({"additions": 4, "deletions": 1})
    );
    side.stop().await;
}
