//! The linked worktree an agent last worked in (`workingCheckout`).
//!
//! Its `cwd` is fixed at creation, but it can create or switch into a
//! worktree of the same repository and work there. A completed edit, write
//! or shell call is the evidence: the file it wrote, the shell's reported
//! cwd, or its leading `cd` target. Reads and searches say nothing about
//! where it works.

use std::collections::{HashMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};

use burrow_protocol::directory::AgentWorkingCheckout;
use serde_json::Value;
use tokio::sync::Semaphore;

use crate::daemon::Daemon;
use crate::git;

#[derive(Default)]
struct TrackerState {
    pending: VecDeque<Value>,
    running: bool,
}

fn tracker() -> &'static Mutex<HashMap<String, TrackerState>> {
    static TRACKER: OnceLock<Mutex<HashMap<String, TrackerState>>> = OnceLock::new();
    TRACKER.get_or_init(Default::default)
}

fn track_permit() -> &'static Arc<Semaphore> {
    static PERMITS: OnceLock<Arc<Semaphore>> = OnceLock::new();
    PERMITS.get_or_init(|| Arc::new(Semaphore::new(4)))
}

pub fn exists(checkout: &AgentWorkingCheckout) -> bool {
    std::fs::metadata(&checkout.path).is_ok_and(|meta| meta.is_dir())
}

pub fn same(left: Option<&AgentWorkingCheckout>, right: Option<&AgentWorkingCheckout>) -> bool {
    match (left, right) {
        (None, None) => true,
        (Some(left), Some(right)) => {
            git::same_path(&left.path, &right.path) && left.branch == right.branch
        }
        _ => false,
    }
}

/// `cd X && …`, `cd "X"; …`: the directory a one-shot shell command runs
/// the rest of its line in.
pub fn leading_cd_target(command: &str) -> Option<String> {
    let rest = command.trim_start_matches(char::is_whitespace);
    let rest = rest.strip_prefix("cd")?;
    let first = rest.chars().next()?;
    if !first.is_whitespace() {
        return None;
    }
    let rest = rest.trim_start_matches(char::is_whitespace);
    if rest.is_empty() {
        return None;
    }
    let (target, after) = if let Some(quoted) = rest.strip_prefix('"') {
        let (target, after) = quoted.split_once('"')?;
        if target.is_empty() {
            return None;
        }
        (target, after)
    } else if let Some(quoted) = rest.strip_prefix('\'') {
        let (target, after) = quoted.split_once('\'')?;
        if target.is_empty() {
            return None;
        }
        (target, after)
    } else {
        let end = rest
            .char_indices()
            .find(|(_, c)| c.is_whitespace() || matches!(c, '&' | ';' | '|'))
            .map(|(index, _)| index)
            .unwrap_or(rest.len());
        if end == 0 {
            return None;
        }
        (&rest[..end], &rest[end..])
    };
    if target == "-" {
        return None;
    }
    let whitespace = after.len() - after.trim_start_matches(char::is_whitespace).len();
    let rest = &after[whitespace..];
    let whitespace_had_newline = after[..whitespace].contains('\n');
    let valid = rest.is_empty()
        || rest.starts_with("&&")
        || rest.starts_with(';')
        || whitespace_had_newline;
    valid.then(|| target.to_string())
}

fn resolve_path(base: &str, path: &str) -> String {
    git::resolve_against(Path::new(base), path)
        .to_string_lossy()
        .into_owned()
}

/// Files and directories a completed tool call says the agent worked in.
pub fn path_evidence(item: &Value, agent_cwd: &str) -> Option<(String, bool)> {
    if item["type"] != "tool_call" || item["status"] != "completed" {
        return None;
    }
    let detail = &item["detail"];
    match detail["type"].as_str()? {
        "edit" | "write" => {
            let path = detail["filePath"].as_str().filter(|p| !p.is_empty())?;
            Some((resolve_path(agent_cwd, path), true))
        }
        "shell" => {
            let target = detail["cwd"]
                .as_str()
                .filter(|cwd| !cwd.is_empty())
                .map(str::to_string)
                .or_else(|| detail["command"].as_str().and_then(leading_cd_target))?;
            Some((resolve_path(agent_cwd, &target), false))
        }
        _ => None,
    }
}

fn is_completed_shell(item: &Value) -> bool {
    item["type"] == "tool_call"
        && item["status"] == "completed"
        && item["detail"]["type"] == "shell"
}

enum Resolution {
    Unchanged,
    Home,
    Linked(AgentWorkingCheckout),
}

fn nearest_existing_directory(path: &str, is_file: bool) -> Option<PathBuf> {
    let path = Path::new(path);
    let mut current = if is_file {
        path.parent()?.to_path_buf()
    } else {
        path.to_path_buf()
    };
    loop {
        if std::fs::metadata(&current).is_ok_and(|meta| meta.is_dir()) {
            return Some(current);
        }
        let parent = current.parent()?.to_path_buf();
        if parent == current {
            return None;
        }
        current = parent;
    }
}

fn resolve_working_checkout(path: &str, is_file: bool, agent_cwd: &str) -> Resolution {
    let Some(directory) = nearest_existing_directory(path, is_file) else {
        return Resolution::Unchanged;
    };
    let Some(home) = git::probe(Path::new(agent_cwd)) else {
        return Resolution::Unchanged;
    };
    let Some(touched) = git::probe(&directory) else {
        return Resolution::Unchanged;
    };
    if git::same_path(&touched.worktree_root, &home.worktree_root) {
        return Resolution::Home;
    }
    let touched_repo = touched
        .main_repo_root
        .as_deref()
        .unwrap_or(&touched.worktree_root);
    let home_repo = home
        .main_repo_root
        .as_deref()
        .unwrap_or(&home.worktree_root);
    if !git::same_path(touched_repo, home_repo) {
        return Resolution::Unchanged;
    }
    Resolution::Linked(AgentWorkingCheckout {
        path: touched.worktree_root,
        branch: touched.branch,
    })
}

fn apply_evidence(
    current: Option<AgentWorkingCheckout>,
    evidence: Option<&(String, bool)>,
    agent_cwd: &str,
) -> Option<AgentWorkingCheckout> {
    let mut next = current;
    if let Some((path, is_file)) = evidence {
        match resolve_working_checkout(path, *is_file, agent_cwd) {
            Resolution::Home => next = None,
            Resolution::Linked(checkout) => next = Some(checkout),
            Resolution::Unchanged => {}
        }
    }
    if next.as_ref().is_some_and(|checkout| !exists(checkout)) {
        next = None;
    }
    next
}

/// Infers the checkout from persisted timeline items (newest evidence
/// first), for agents whose record predates it or had none.
pub fn infer<'a>(
    agent_cwd: &str,
    items: impl DoubleEndedIterator<Item = &'a Value>,
) -> Option<AgentWorkingCheckout> {
    for item in items.rev() {
        let Some((path, is_file)) = path_evidence(item, agent_cwd) else {
            continue;
        };
        match resolve_working_checkout(&path, is_file, agent_cwd) {
            Resolution::Home => return None,
            Resolution::Linked(checkout) => {
                return exists(&checkout).then_some(checkout);
            }
            Resolution::Unchanged => continue,
        }
    }
    None
}

/// Follows one completed tool call: resolves the new checkout off the async
/// threads, in order per agent, and stores it. A single worker per agent
/// coalesces queue state and is removed when its queue drains, so the map
/// cannot grow with deleted agents.
pub fn track(daemon: &Arc<Daemon>, agent_id: &str, item: &Value) {
    if item["type"] != "tool_call" || item["status"] != "completed" {
        return;
    }
    if !matches!(
        item["detail"]["type"].as_str(),
        Some("edit" | "write" | "shell")
    ) {
        return;
    }
    let start = {
        let mut map = tracker().lock().unwrap_or_else(|p| p.into_inner());
        let state = map.entry(agent_id.to_string()).or_default();
        state.pending.push_back(item.clone());
        if state.running {
            false
        } else {
            state.running = true;
            true
        }
    };
    if !start {
        return;
    }
    let daemon = daemon.clone();
    let agent_id = agent_id.to_string();
    tokio::spawn(async move {
        loop {
            let next = {
                let mut map = tracker().lock().unwrap_or_else(|p| p.into_inner());
                let Some(state) = map.get_mut(&agent_id) else {
                    return;
                };
                match state.pending.pop_front() {
                    Some(item) => Some(item),
                    None => {
                        map.remove(&agent_id);
                        None
                    }
                }
            };
            let Some(item) = next else {
                return;
            };
            process_tracked(&daemon, &agent_id, item).await;
        }
    });
}

async fn process_tracked(daemon: &Arc<Daemon>, agent_id: &str, item: Value) {
    let Some(agent) = daemon.read(|store| store.agent(agent_id).cloned()) else {
        return;
    };
    let evidence = path_evidence(&item, &agent.cwd);
    if evidence.is_none() && !(is_completed_shell(&item) && agent.working_checkout.is_some()) {
        return;
    }
    let agent_cwd = agent.cwd.clone();
    let previous = agent.working_checkout.clone();
    let fallback = previous.clone();
    let Ok(_permit) = track_permit().acquire().await else {
        return;
    };
    let computed = tokio::task::spawn_blocking(move || {
        apply_evidence(previous, evidence.as_ref(), &agent_cwd)
    })
    .await
    .unwrap_or(fallback);
    daemon.apply(|store| {
        let events = store.set_working_checkout(agent_id, computed);
        ((), events)
    });
}

/// Infers the checkout from the agent's resident or saved timeline and
/// applies it when the record has none yet. Blocking git work runs off the
/// async threads.
pub async fn infer_and_apply(daemon: &Arc<Daemon>, agent_id: &str) {
    let (cwd, current, items) = daemon.apply(|store| {
        let Some(agent) = store.agent(agent_id).cloned() else {
            return ((String::new(), None, Vec::new()), Vec::new());
        };
        let (cwd, current) = (agent.cwd, agent.working_checkout);
        if current.is_some() {
            return ((cwd, current, Vec::new()), Vec::new());
        }
        let Some(timeline) = store.ensure_timeline(agent_id) else {
            return ((cwd, current, Vec::new()), Vec::new());
        };
        let items: Vec<Value> = timeline.rows().iter().map(|row| row.item.clone()).collect();
        ((cwd, current, items), Vec::new())
    });
    if cwd.is_empty() || current.is_some() {
        return;
    }
    let Ok(_permit) = track_permit().acquire().await else {
        return;
    };
    let still_none = daemon.read(|store| {
        store
            .agent(agent_id)
            .is_some_and(|agent| agent.working_checkout.is_none())
    });
    if !still_none {
        return;
    }
    let inferred = tokio::task::spawn_blocking(move || infer(&cwd, items.iter()))
        .await
        .ok()
        .flatten();
    if let Some(checkout) = inferred {
        daemon.apply(|store| {
            let events = if store
                .agent(agent_id)
                .is_some_and(|agent| agent.working_checkout.is_none())
            {
                store.set_working_checkout(agent_id, Some(checkout))
            } else {
                Vec::new()
            };
            ((), events)
        });
    }
}

/// Schedules timeline inference without blocking the caller.
pub fn infer_and_apply_later(daemon: &Arc<Daemon>, agent_id: &str) {
    if tokio::runtime::Handle::try_current().is_err() {
        return;
    }
    let daemon = daemon.clone();
    let agent_id = agent_id.to_string();
    tokio::spawn(async move {
        infer_and_apply(&daemon, &agent_id).await;
    });
}

/// Restores working checkouts off the async threads at startup: drops one
/// whose folder is gone and infers missing ones from saved timeline evidence.
pub async fn restore_on_start(daemon: &Arc<Daemon>) {
    let Some(persist) = daemon.read(|store| store.persist().cloned()) else {
        return;
    };
    let agents: Vec<(String, String, Option<AgentWorkingCheckout>)> = daemon.read(|store| {
        store
            .all_agents()
            .map(|agent| {
                (
                    agent.id.clone(),
                    agent.cwd.clone(),
                    agent.working_checkout.clone(),
                )
            })
            .collect()
    });
    if agents.is_empty() {
        return;
    }
    let updates = tokio::task::spawn_blocking(move || {
        let mut updates = Vec::new();
        for (agent_id, cwd, current) in agents {
            let mut next = current;
            let mut changed = false;
            if next.as_ref().is_some_and(|checkout| !exists(checkout)) {
                next = None;
                changed = true;
            }
            if next.is_none()
                && let Ok(Some((_, rows))) = persist.load_timeline(&agent_id)
            {
                let items: Vec<&Value> = rows.iter().map(|row| &row.item).collect();
                if let Some(checkout) = infer(&cwd, items.into_iter()) {
                    next = Some(checkout);
                    changed = true;
                }
            }
            if changed {
                updates.push((agent_id, next));
            }
        }
        updates
    })
    .await
    .unwrap_or_default();
    if updates.is_empty() {
        return;
    }
    daemon.apply(|store| {
        store.restore_working_checkouts(updates);
        ((), Vec::new())
    });
}

/// Clears a checkout whose folder is gone before one agent's snapshot is
/// read. Only the requested agent's checkout is stat'ed.
pub fn revalidate_agent(daemon: &Daemon, agent_id: &str) {
    let checkout = daemon.read(|store| {
        store
            .agent(agent_id)
            .and_then(|agent| agent.working_checkout.clone())
    });
    let Some(checkout) = checkout else {
        return;
    };
    if exists(&checkout) {
        return;
    }
    daemon.apply(|store| {
        let events = store.set_working_checkout(agent_id, None);
        ((), events)
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tool(detail: Value, status: &str) -> Value {
        serde_json::json!({"type": "tool_call", "callId": "c", "name": "t",
                           "detail": detail, "status": status})
    }

    #[test]
    fn leading_cd_reads_one_shot_directory_changes() {
        assert_eq!(
            leading_cd_target("cd /a/b && git status").as_deref(),
            Some("/a/b")
        );
        assert_eq!(
            leading_cd_target("  cd \"/a b/c\"; ls").as_deref(),
            Some("/a b/c")
        );
        assert_eq!(
            leading_cd_target("cd '.worktrees/x'\nmake").as_deref(),
            Some(".worktrees/x")
        );
        assert_eq!(leading_cd_target("cd /a/b").as_deref(), Some("/a/b"));
        assert_eq!(leading_cd_target("cd /a/b\nmake").as_deref(), Some("/a/b"));
    }

    #[test]
    fn leading_cd_ignores_other_commands() {
        assert_eq!(leading_cd_target("git status && cd /a"), None);
        assert_eq!(leading_cd_target("cd - && ls"), None);
        assert_eq!(
            leading_cd_target("cd $(git rev-parse --show-toplevel) | cat"),
            None
        );
        assert_eq!(leading_cd_target("cd /a | cat"), None);
    }

    fn git(dir: &Path, args: &[&str]) {
        let config = std::env::temp_dir().join("burrow-working-checkout-gitconfig");
        let _ = std::fs::write(&config, "");
        let output = std::process::Command::new("git")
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
    }

    fn init_repo(dir: &Path) {
        std::fs::create_dir_all(dir).unwrap();
        git(dir, &["init", "-q", "-b", "main"]);
        git(dir, &["config", "user.name", "Test"]);
        git(dir, &["config", "user.email", "test@example.invalid"]);
        std::fs::write(dir.join("tracked.txt"), "tracked\n").unwrap();
        git(dir, &["add", "."]);
        git(dir, &["commit", "-q", "-m", "initial"]);
    }

    #[test]
    fn resolution_names_linked_worktrees_and_home() {
        let root = std::env::temp_dir().join(format!("burrow-wc-{}", crate::ids::agent_id()));
        std::fs::create_dir_all(&root).unwrap();
        let root = git::canonical(&root);
        let repo = root.join("repo");
        let other = root.join("other");
        init_repo(&repo);
        init_repo(&other);
        let worktree = repo.join(".worktrees").join("spike");
        let worktree_text = worktree.to_string_lossy().into_owned();
        git(
            &repo,
            &["worktree", "add", "-q", "-b", "spike/one", &worktree_text],
        );
        let repo_text = repo.to_string_lossy().into_owned();
        let worktree_text = worktree.to_string_lossy().into_owned();
        match resolve_working_checkout(
            &worktree
                .join("new")
                .join("dir")
                .join("file.ts")
                .to_string_lossy(),
            true,
            &repo_text,
        ) {
            Resolution::Linked(checkout) => {
                assert_eq!(checkout.path, worktree_text);
                assert_eq!(checkout.branch.as_deref(), Some("spike/one"));
            }
            _ => panic!("expected a linked worktree"),
        }
        assert!(matches!(
            resolve_working_checkout(
                &repo.join("tracked.txt").to_string_lossy(),
                true,
                &repo_text
            ),
            Resolution::Home
        ));
        assert!(matches!(
            resolve_working_checkout(&worktree_text, false, &worktree_text),
            Resolution::Home
        ));
        match resolve_working_checkout(&repo_text, false, &worktree_text) {
            Resolution::Linked(checkout) => {
                assert_eq!(checkout.path, repo_text);
                assert_eq!(checkout.branch.as_deref(), Some("main"));
            }
            _ => panic!("expected the main checkout as a linked one"),
        }
        assert!(matches!(
            resolve_working_checkout(
                &other.join("tracked.txt").to_string_lossy(),
                true,
                &repo_text
            ),
            Resolution::Unchanged
        ));
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn path_evidence_uses_completed_writes_and_shells_only() {
        assert_eq!(
            path_evidence(
                &tool(
                    serde_json::json!({"type": "edit", "filePath": "src/a.ts"}),
                    "completed"
                ),
                "/repo"
            ),
            Some(("/repo/src/a.ts".into(), true))
        );
        assert_eq!(
            path_evidence(
                &tool(
                    serde_json::json!({"type": "shell", "command": "cd .worktrees/x && ls"}),
                    "completed"
                ),
                "/repo"
            ),
            Some(("/repo/.worktrees/x".into(), false))
        );
        assert_eq!(
            path_evidence(
                &tool(
                    serde_json::json!({"type": "shell", "command": "ls", "cwd": "/elsewhere"}),
                    "completed"
                ),
                "/repo"
            ),
            Some(("/elsewhere".into(), false))
        );
        assert_eq!(
            path_evidence(
                &tool(
                    serde_json::json!({"type": "write", "filePath": "/repo/a"}),
                    "running"
                ),
                "/repo"
            ),
            None
        );
        assert_eq!(
            path_evidence(
                &tool(
                    serde_json::json!({"type": "read", "filePath": "/repo/a"}),
                    "completed"
                ),
                "/repo"
            ),
            None
        );
        assert_eq!(
            path_evidence(
                &tool(
                    serde_json::json!({"type": "shell", "command": "ls"}),
                    "completed"
                ),
                "/repo"
            ),
            None
        );
    }
    fn temp_root(name: &str) -> PathBuf {
        let root =
            std::env::temp_dir().join(format!("burrow-wc-{name}-{}", crate::ids::agent_id()));
        std::fs::create_dir_all(&root).unwrap();
        root
    }

    fn worktree_fixture(root: &Path) -> (PathBuf, PathBuf) {
        let repo = root.join("repo");
        init_repo(&repo);
        let worktree = repo.join(".worktrees").join("spike");
        let text = worktree.to_string_lossy().into_owned();
        git(&repo, &["worktree", "add", "-q", "-b", "spike/one", &text]);
        (repo, crate::git::canonical(&worktree))
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn tracking_follows_worktree_edits_and_persists_the_checkout() {
        let root = temp_root("track");
        let (repo, worktree) = worktree_fixture(&root);
        let home = root.join("home");
        let mut config = crate::Config::ephemeral();
        config.home = Some(home.clone());
        let daemon = Daemon::open(config).unwrap();
        let agent_id = crate::ids::agent_id();
        let repo_text = repo.to_string_lossy().into_owned();
        let agent = crate::seed::agent(&agent_id, &repo_text, None, "Worker");
        daemon.apply(|store| {
            let events = store.upsert_agent(agent);
            ((), events)
        });

        let edit = serde_json::json!({
            "type": "tool_call",
            "callId": "c1",
            "name": "edit",
            "status": "completed",
            "detail": {
                "type": "edit",
                "filePath": worktree.join("new.ts").to_string_lossy(),
            }
        });
        track(&daemon, &agent_id, &edit);
        let expected = AgentWorkingCheckout {
            path: worktree.to_string_lossy().into_owned(),
            branch: Some("spike/one".into()),
        };
        let mut current = None;
        for _ in 0..200 {
            current = daemon.read(|store| {
                store
                    .agent(&agent_id)
                    .and_then(|agent| agent.working_checkout.clone())
            });
            if current == Some(expected.clone()) {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        }
        assert_eq!(current, Some(expected));
        daemon.flush().unwrap();
        let saved: Value = serde_json::from_slice(
            &std::fs::read(home.join("agents").join(format!("{agent_id}.json"))).unwrap(),
        )
        .unwrap();
        assert_eq!(
            saved["workingCheckout"]["path"],
            worktree.to_string_lossy().as_ref()
        );
        assert_eq!(saved["workingCheckout"]["branch"], "spike/one");

        let home_edit = serde_json::json!({
            "type": "tool_call",
            "callId": "c2",
            "name": "edit",
            "status": "completed",
            "detail": {
                "type": "edit",
                "filePath": repo.join("tracked.txt").to_string_lossy(),
            }
        });
        track(&daemon, &agent_id, &home_edit);
        let mut cleared = false;
        for _ in 0..200 {
            cleared = daemon.read(|store| {
                store
                    .agent(&agent_id)
                    .is_some_and(|agent| agent.working_checkout.is_none())
            });
            if cleared {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        }
        assert!(cleared);
        daemon.flush().unwrap();
        let saved: Value = serde_json::from_slice(
            &std::fs::read(home.join("agents").join(format!("{agent_id}.json"))).unwrap(),
        )
        .unwrap();
        assert!(saved.get("workingCheckout").is_none());
        let mut drained = false;
        for _ in 0..200 {
            drained = tracker().lock().unwrap().is_empty();
            if drained {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        }
        assert!(
            drained,
            "the tracker removes the agent once its queue drains"
        );
        daemon.close().unwrap();
        let _ = std::fs::remove_dir_all(&root);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn revalidation_drops_gone_checkouts_and_startup_restores_from_timeline() {
        let root = temp_root("restore");
        let (repo, worktree) = worktree_fixture(&root);
        let home = root.join("home");
        let mut config = crate::Config::ephemeral();
        config.home = Some(home.clone());
        let daemon = Daemon::open(config.clone()).unwrap();
        let repo_text = repo.to_string_lossy().into_owned();
        let gone_agent = crate::ids::agent_id();
        let gone_id = gone_agent.clone();
        let gone = AgentWorkingCheckout {
            path: root.join("gone-checkout").to_string_lossy().into_owned(),
            branch: Some("gone".into()),
        };
        let mut snapshot = crate::seed::agent(&gone_id, &repo_text, None, "Gone");
        snapshot.working_checkout = Some(gone);
        let inferred_agent = crate::ids::agent_id();
        let inferred_id = inferred_agent.clone();
        let inferred = crate::seed::agent(&inferred_id, &repo_text, None, "Inferred");
        let item = serde_json::json!({
            "type": "tool_call",
            "callId": "c1",
            "name": "edit",
            "status": "completed",
            "detail": {
                "type": "edit",
                "filePath": worktree.join("new.ts").to_string_lossy(),
            }
        });
        daemon.apply(|store| {
            let mut events = store.upsert_agent(snapshot);
            events.extend(store.upsert_agent(inferred));
            events.extend(store.append_timeline(&inferred_id, item, None, crate::clock::now_iso()));
            ((), events)
        });
        revalidate_agent(&daemon, &gone_id);
        assert!(daemon.read(|store| store.agent(&gone_id).unwrap().working_checkout.is_none()));
        // A missing checkout is only cleared for the requested agent.
        assert!(daemon.read(|store| {
            store
                .agent(&inferred_id)
                .unwrap()
                .working_checkout
                .is_none()
        }));
        daemon.flush().unwrap();
        daemon.close().unwrap();

        let daemon = Daemon::open(config.clone()).unwrap();
        restore_on_start(&daemon).await;
        let restored =
            daemon.read(|store| store.agent(&inferred_id).unwrap().working_checkout.clone());
        assert!(
            restored.is_some(),
            "timeline evidence restores the checkout"
        );
        daemon.flush().unwrap();
        daemon.close().unwrap();

        let daemon = Daemon::open(config).unwrap();
        let persisted =
            daemon.read(|store| store.agent(&inferred_id).unwrap().working_checkout.clone());
        assert_eq!(persisted, restored);
        daemon.close().unwrap();
        let _ = std::fs::remove_dir_all(&root);
    }
}
