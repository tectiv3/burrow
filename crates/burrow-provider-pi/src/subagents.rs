//! Pi's provider subagents: the child runs launched through the `subagent`
//! tool, tracked from the RPC frames vanilla pi emits.
//!
//! Vanilla pi exposes a spawn's identity in `tool_execution_end.result.details`
//! (`asyncId`, `asyncDir`, `asyncSessionFile`, and for foreground/older
//! extensions `results[].subagentId`, `sessionFile`/`sessionPath`, `status`,
//! `usage`) and settles background runs through a `subagent-notify` custom
//! session entry delivered as `entry_appended` (older pi delivered it as a
//! custom message). Child transcripts are Pi session JSONL files read with
//! [`crate::history`].

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime};

use burrow_provider::{
    HistoryItem, ProviderEvent, Sticky, SubagentEvent, SubagentStatus, SubagentUpsert,
};
use serde_json::{Value, json};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tracing::debug;

use crate::history;

/// How often a child transcript is checked for new rows.
const FOLLOW_INTERVAL: Duration = Duration::from_millis(200);
/// A child transcript named by a spawn may not exist yet. Once it has been
/// missing this long, stop polling rather than leak a task for a file that
/// will never appear.
const MISSING_FILE_GRACE: Duration = Duration::from_secs(1);

#[derive(Debug)]
enum FollowCommand {
    Finish,
}

struct Follower {
    commands: mpsc::UnboundedSender<FollowCommand>,
    handle: JoinHandle<()>,
}

#[derive(Default)]
struct Generations {
    current: HashMap<String, u64>,
    next: u64,
}

#[derive(Clone)]
struct Delivery {
    delivered: Arc<Mutex<HashMap<String, Vec<HistoryItem>>>>,
    emitted: Arc<Mutex<HashMap<String, Vec<u64>>>>,
    generations: Arc<Mutex<Generations>>,
}

impl Delivery {
    /// Serializes a retarget handoff with any in-flight publish: a follower
    /// that already passed its poll must either publish before this snapshot,
    /// or see that its generation is stale and drop its batch.
    fn snapshot(&self, id: &str) -> (u64, Vec<u64>) {
        let mut generations = self.generations.lock().unwrap();
        generations.next += 1;
        let generation = generations.next;
        generations.current.insert(id.to_string(), generation);
        let emitted = self
            .emitted
            .lock()
            .unwrap()
            .get(id)
            .cloned()
            .unwrap_or_default();
        self.delivered.lock().unwrap().remove(id);
        (generation, emitted)
    }

    #[allow(clippy::too_many_arguments)]
    fn publish(
        &self,
        id: &str,
        generation: u64,
        marks: Vec<u64>,
        history: Option<Vec<HistoryItem>>,
        timelines: Vec<(Value, String)>,
        subtitle: Option<String>,
        events: &mpsc::UnboundedSender<ProviderEvent>,
    ) -> bool {
        let generations = self.generations.lock().unwrap();
        if generations.current.get(id).copied() != Some(generation) {
            return false;
        }
        self.emitted.lock().unwrap().insert(id.to_string(), marks);
        if let Some(history) = history {
            self.delivered
                .lock()
                .unwrap()
                .insert(id.to_string(), history);
        }
        for (item, timestamp) in timelines {
            let _ = events.send(ProviderEvent::Subagent {
                event: SubagentEvent::Timeline {
                    id: id.to_string(),
                    item,
                    timestamp: Some(timestamp),
                },
            });
        }
        if let Some(subtitle) = subtitle {
            let _ = events.send(ProviderEvent::Subagent {
                event: SubagentEvent::Upsert(SubagentUpsert {
                    id: id.to_string(),
                    provider: "pi".into(),
                    subtitle: Some(Some(subtitle)),
                    ..SubagentUpsert::default()
                }),
            });
        }
        true
    }

    fn finish(&self, id: &str, generation: u64) {
        let generations = self.generations.lock().unwrap();
        if generations.current.get(id).copied() == Some(generation) {
            self.delivered.lock().unwrap().remove(id);
        }
    }

    fn clear_delivered(&self, id: &str) {
        self.delivered.lock().unwrap().remove(id);
    }

    fn forget_finished(&self, id: &str) {
        let mut generations = self.generations.lock().unwrap();
        generations.current.remove(id);
        self.delivered.lock().unwrap().remove(id);
    }

    fn forget(&self, id: &str) {
        let mut generations = self.generations.lock().unwrap();
        generations.current.remove(id);
        self.emitted.lock().unwrap().remove(id);
        self.delivered.lock().unwrap().remove(id);
    }
}

/// State a Pi session keeps for its provider subagents.
pub struct Tracker {
    events: mpsc::UnboundedSender<ProviderEvent>,
    /// `details.asyncDir` (or a notice's `asyncToken`) to the row id.
    async_runs: HashMap<String, String>,
    /// Control/subagent run id suffix (`shortId`) to the row id.
    short_runs: HashMap<String, String>,
    /// Completion `runId` to the calling row id.
    calls_by_run: HashMap<String, String>,
    /// Row id to the transcript path followed for it. One path per row so two
    /// spellings of the same child cannot append duplicate rows.
    followed: HashMap<String, PathBuf>,
    followers: HashMap<String, Follower>,
    /// Full rows delivered by an active follower, cleared as soon as it stops
    /// so finished children do not pin transcript-sized history in memory.
    delivered: Arc<Mutex<HashMap<String, Vec<HistoryItem>>>>,
    /// Emitted-row fingerprints kept across finish and prune so a re-follow or
    /// retarget still skips rows already delivered; dropped when the row is removed.
    emitted: Arc<Mutex<HashMap<String, Vec<u64>>>>,
    generations: Arc<Mutex<Generations>>,
    /// Agent name per row, for generated subtitles.
    agents: HashMap<String, String>,
    /// One delivery of a settlement notice can arrive through both
    /// `entry_appended` and `message_end`; process it once.
    seen_notices: HashSet<String>,
}

impl Tracker {
    pub fn new(events: mpsc::UnboundedSender<ProviderEvent>) -> Self {
        Self {
            events,
            async_runs: HashMap::new(),
            short_runs: HashMap::new(),
            calls_by_run: HashMap::new(),
            followed: HashMap::new(),
            followers: HashMap::new(),
            delivered: Arc::new(Mutex::new(HashMap::new())),
            emitted: Arc::new(Mutex::new(HashMap::new())),
            generations: Arc::new(Mutex::new(Generations::default())),
            agents: HashMap::new(),
            seen_notices: HashSet::new(),
        }
    }

    fn delivery(&self) -> Delivery {
        Delivery {
            delivered: Arc::clone(&self.delivered),
            emitted: Arc::clone(&self.emitted),
            generations: Arc::clone(&self.generations),
        }
    }

    fn emit(&self, event: SubagentEvent) {
        let _ = self.events.send(ProviderEvent::Subagent { event });
    }

    fn upsert(&self, event: SubagentUpsert) {
        self.emit(SubagentEvent::Upsert(event));
    }

    fn prune_followers(&mut self) {
        let finished: Vec<String> = self
            .followers
            .iter()
            .filter(|(_, follower)| follower.handle.is_finished())
            .map(|(id, _)| id.clone())
            .collect();
        for id in finished {
            self.followers.remove(&id);
            self.followed.remove(&id);
            self.delivery().forget_finished(&id);
        }
    }

    fn finish_followers(&mut self, id: &str) {
        if let Some(follower) = self.followers.get(id) {
            let _ = follower.commands.send(FollowCommand::Finish);
        }
        self.delivery().clear_delivered(id);
    }

    fn stop_follower(&mut self, id: &str) {
        if let Some(follower) = self.followers.remove(id) {
            follower.handle.abort();
        }
        self.followed.remove(id);
        self.delivery().forget(id);
    }

    /// Handles the end of a tool call; only `subagent` spawns/resumes and
    /// `bg_wait` completions produce rows.
    pub fn on_tool_end(
        &mut self,
        call_id: &str,
        tool_name: &str,
        args: &Value,
        result: &Value,
        is_error: bool,
    ) {
        if tool_name == "bg_wait" {
            self.on_bg_wait(result);
            return;
        }
        if tool_name != "subagent" {
            return;
        }
        let Some(args_object) = args.as_object() else {
            return;
        };
        if let Some(resume) = args_object.get("resume") {
            if resume.as_str().is_some_and(|s| !s.trim().is_empty()) {
                let task = args_object
                    .get("task")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty());
                let requested_agent = args_object
                    .get("agent")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty());
                self.on_resume(call_id, task, requested_agent, result, is_error);
            }
            return;
        }
        if args_object.contains_key("action") {
            return;
        }
        let Some(target) = spawn_target(args_object) else {
            return;
        };
        let details = result.get("details").unwrap_or(&Value::Null);
        let run_id = details_run_id(details);
        if !valid_details(details) || details["mode"].as_str() == Some("management") {
            if is_error {
                let mut upsert = base_upsert(
                    call_id,
                    Some(&target.agent),
                    Some(&target.task),
                    SubagentStatus::Failed,
                    Some(call_id),
                );
                if let Some(run_id) = run_id {
                    upsert.control_id = Some(Some(run_id));
                }
                self.upsert(upsert);
            }
            return;
        }

        if let Some(run_id) = details["runId"].as_str().filter(|s| !s.is_empty()) {
            self.calls_by_run
                .insert(run_id.to_string(), call_id.to_string());
        }

        // Older/foreground `completions` name a previous spawn's run id.
        if let Some(completions) = details["completions"].as_array() {
            for completion in completions {
                let Some(owner) = completion["runId"]
                    .as_str()
                    .and_then(|run_id| self.calls_by_run.get(run_id))
                    .cloned()
                else {
                    continue;
                };
                let results = completion["results"]
                    .as_array()
                    .cloned()
                    .unwrap_or_default();
                let mapped = self.map_rows(&owner, &results, None, None, false, false);
                if !mapped.upserts.is_empty() {
                    self.emit_mapped(&owner, mapped, true);
                }
            }
        }

        let async_id = details["asyncId"]
            .as_str()
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        let async_dir = details["asyncDir"]
            .as_str()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        let async_session = details["asyncSessionFile"]
            .as_str()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        let results = details["results"].as_array().cloned().unwrap_or_default();
        let args_async = args_object.get("async").and_then(Value::as_bool) == Some(true);

        if results.is_empty() {
            if async_id.is_some() || args_async {
                let status = if is_error {
                    SubagentStatus::Failed
                } else {
                    SubagentStatus::Running
                };
                let mut upsert = base_upsert(
                    call_id,
                    Some(&target.agent),
                    Some(&target.task),
                    status,
                    Some(call_id),
                );
                if let Some(id) = async_id.as_deref() {
                    upsert.control_id = Some(Some(id.to_string()));
                }
                if let Some(cwd) = args_object
                    .get("cwd")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    upsert.cwd = Some(Some(cwd.to_string()));
                }
                self.upsert(upsert);
                if !is_error {
                    if let Some(dir) = async_dir {
                        self.async_runs.insert(dir, call_id.to_string());
                    }
                    if let Some(id) = async_id.as_deref() {
                        self.remember_run_id(call_id, id);
                    }
                    if let Some(file) = async_session {
                        self.follow(call_id, &file, Some(&target.agent));
                    }
                }
                if status.is_terminal() {
                    self.finish_followers(call_id);
                }
            } else if target.workflow || is_error {
                let status = if is_error {
                    SubagentStatus::Failed
                } else {
                    SubagentStatus::Completed
                };
                let mut upsert = base_upsert(
                    call_id,
                    Some(&target.agent),
                    Some(&target.task),
                    status,
                    Some(call_id),
                );
                if let Some(run_id) = run_id {
                    upsert.control_id = Some(Some(run_id));
                }
                self.upsert(upsert);
            }
            return;
        }

        if let Some(async_id) = async_id.as_deref() {
            self.remember_run_id(call_id, async_id);
        }
        if let Some(dir) = async_dir {
            self.async_runs.insert(dir, call_id.to_string());
        }
        let owner = call_id.to_string();
        let mapped = self.map_rows(
            &owner,
            &results,
            Some(&target.task),
            Some(&target.agent),
            is_error,
            target.workflow,
        );
        if !mapped.upserts.is_empty() {
            self.emit_mapped(&owner, mapped, true);
        }
    }

    fn on_resume(
        &mut self,
        call_id: &str,
        task: Option<&str>,
        requested_agent: Option<&str>,
        result: &Value,
        is_error: bool,
    ) {
        if is_error {
            return;
        }
        let details = result.get("details").unwrap_or(&Value::Null);
        if !valid_details(details) || details["mode"].as_str() != Some("single") {
            return;
        }
        let results = details["results"].as_array().cloned().unwrap_or_default();
        let async_id = details["asyncId"].as_str().filter(|s| !s.is_empty());
        if results.is_empty() {
            let Some(async_dir) = details["asyncDir"]
                .as_str()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            else {
                return;
            };
            let Some(async_id) = async_id else {
                return;
            };
            let run_id = details["runId"]
                .as_str()
                .filter(|s| !s.is_empty())
                .unwrap_or(async_id);
            self.calls_by_run
                .insert(run_id.to_string(), call_id.to_string());
            self.async_runs
                .insert(async_dir.to_string(), call_id.to_string());
            self.remember_run_id(call_id, async_id);
            let title = requested_agent.unwrap_or("Subagent");
            let mut upsert = base_upsert(
                call_id,
                Some(title),
                task,
                SubagentStatus::Running,
                Some(call_id),
            );
            upsert.control_id = Some(Some(async_id.to_string()));
            self.upsert(upsert);
            if let Some(file) = details["asyncSessionFile"]
                .as_str()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                self.follow(call_id, file, Some(title));
            }
            return;
        }
        if async_id.is_some() {
            return;
        }
        let owner = call_id.to_string();
        let mapped = self.map_rows(&owner, &results, task, requested_agent, false, false);
        if !mapped.upserts.is_empty() {
            self.emit_mapped(&owner, mapped, true);
        }
    }

    fn on_bg_wait(&mut self, result: &Value) {
        let Some(completions) = result["details"]["completions"].as_array() else {
            return;
        };
        for completion in completions {
            let Some(owner) = completion["runId"]
                .as_str()
                .and_then(|run_id| self.calls_by_run.get(run_id))
                .cloned()
            else {
                continue;
            };
            let results = completion["results"]
                .as_array()
                .cloned()
                .unwrap_or_default();
            let mapped = self.map_rows(&owner, &results, None, None, false, false);
            if !mapped.upserts.is_empty() {
                self.emit_mapped(&owner, mapped, true);
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn map_rows(
        &mut self,
        owner: &str,
        rows: &[Value],
        task: Option<&str>,
        requested_agent: Option<&str>,
        is_error: bool,
        workflow: bool,
    ) -> MappedRows {
        let mut upserts = Vec::new();
        let mut sessions = Vec::new();
        let single = rows.len() == 1;
        for (index, row) in rows.iter().enumerate() {
            // A workflow flattens independent runs whose local indices can all start at zero.
            let position = if workflow {
                index as u64
            } else {
                row["index"].as_u64().unwrap_or(index as u64)
            };
            let id = if single || (workflow && index == 0) {
                owner.to_string()
            } else {
                format!("{owner}:{position}")
            };
            let agent = row["agent"]
                .as_str()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .or(requested_agent);
            let status = row_status(row, is_error, workflow);
            let mut upsert = base_upsert(&id, agent, task, status, Some(owner));
            if let Some(subagent_id) = row["subagentId"]
                .as_str()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                upsert.control_id = Some(Some(subagent_id.to_string()));
                self.remember_run_id(&id, subagent_id);
            }
            if let Some(parent) = row["parentSubagentId"]
                .as_str()
                .filter(|s| !s.trim().is_empty())
            {
                upsert.parent_subagent_id = Some(Some(parent.to_string()));
            }
            if let Some(cwd) = row["cwd"].as_str().map(str::trim).filter(|s| !s.is_empty()) {
                upsert.cwd = Some(Some(cwd.to_string()));
            }
            let subtitle =
                build_subtitle_from_parts(agent, row["model"].as_str(), row.get("usage"));
            if let Some(subtitle) = subtitle {
                upsert.subtitle = Some(Some(subtitle));
            }
            let file = row["sessionFile"]
                .as_str()
                .or_else(|| row["sessionPath"].as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string);
            if let Some(file) = file {
                sessions.push((id.clone(), file, agent.map(str::to_string)));
            }
            upserts.push(upsert);
        }
        MappedRows { upserts, sessions }
    }

    fn emit_mapped(&mut self, owner: &str, mapped: MappedRows, drop_unsettled_owner: bool) {
        let settled: Vec<(String, Option<SubagentStatus>)> = mapped
            .upserts
            .iter()
            .map(|upsert| (upsert.id.clone(), upsert.status))
            .collect();
        for upsert in mapped.upserts {
            self.upsert(upsert);
        }
        for (id, file, agent) in mapped.sessions {
            self.follow(&id, &file, agent.as_deref());
        }
        for (id, status) in &settled {
            if status.is_some_and(SubagentStatus::is_terminal) {
                self.finish_followers(id);
            }
        }
        // A multi-child settlement re-keys the spawn row onto `owner:<n>`;
        // leaving the old `owner` row behind would ghost it as running.
        if drop_unsettled_owner && !settled.is_empty() && !settled.iter().any(|(id, _)| id == owner)
        {
            self.stop_follower(owner);
            self.emit(SubagentEvent::Remove {
                id: owner.to_string(),
            });
        }
    }

    fn remember_run_id(&mut self, row_id: &str, run_id: &str) {
        let short: String = run_id
            .chars()
            .rev()
            .take(8)
            .collect::<Vec<_>>()
            .into_iter()
            .rev()
            .collect();
        if !short.is_empty() {
            self.short_runs.insert(short, row_id.to_string());
        }
    }

    fn follow(&mut self, id: &str, file: &str, agent: Option<&str>) {
        self.prune_followers();
        let path = PathBuf::from(file);
        let path = std::fs::canonicalize(&path).unwrap_or(path);
        let active_same = self.followed.get(id) == Some(&path)
            && self
                .followers
                .get(id)
                .is_some_and(|follower| !follower.handle.is_finished());
        if active_same {
            if let Some(agent) = agent {
                self.agents.insert(id.to_string(), agent.to_string());
            }
            return;
        }
        if let Some(previous) = self.followers.remove(id) {
            previous.handle.abort();
        }
        self.followed.insert(id.to_string(), path.clone());
        if let Some(agent) = agent {
            self.agents.insert(id.to_string(), agent.to_string());
        }
        let agent = agent
            .map(str::to_string)
            .or_else(|| self.agents.get(id).cloned());
        let events = self.events.clone();
        let id = id.to_string();
        let delivery = self.delivery();
        let (generation, emitted) = delivery.snapshot(&id);
        let (commands, command_rx) = mpsc::unbounded_channel();
        let handle = tokio::spawn(follow_loop(
            id.clone(),
            generation,
            path,
            agent,
            emitted,
            delivery,
            events,
            command_rx,
        ));
        self.followers.insert(id, Follower { commands, handle });
    }

    /// A custom `subagent-notify` entry (vanilla pi delivers it through
    /// `entry_appended`) or a custom message (older pi) settles one or more runs.
    pub fn on_notice(
        &mut self,
        custom_type: &str,
        details: &Value,
        content_text: &str,
        timestamp: Option<String>,
    ) -> bool {
        if custom_type != "subagent-notify" {
            return false;
        }
        let mut payload = details.clone();
        if !payload.is_object() {
            payload = json!({});
        }
        if payload.get("content").is_none() && !content_text.trim().is_empty() {
            payload["content"] = Value::String(content_text.to_string());
        }
        let Some(notice) = parse_notice(&payload, content_text) else {
            debug!("unreadable subagent-notify entry");
            return false;
        };
        let key = notice_key(&notice);
        if self.seen_notices.contains(&key) {
            return true;
        }

        let mut resolved = Vec::new();
        if notice.runs.is_empty() {
            let owner = notice
                .async_token
                .as_deref()
                .and_then(|token| self.async_runs.get(token))
                .or_else(|| {
                    notice
                        .short_id
                        .as_deref()
                        .and_then(|short| self.short_runs.get(short))
                })
                .cloned();
            if let Some(owner) = owner {
                resolved.push((owner, notice.inline_sessions.clone()));
            }
        } else {
            for run in &notice.runs {
                let direct = run
                    .dir
                    .as_deref()
                    .and_then(|dir| self.async_runs.get(dir))
                    .cloned();
                let fallback = || {
                    if notice.runs.len() != 1 {
                        return None;
                    }
                    notice
                        .async_token
                        .as_deref()
                        .and_then(|token| self.async_runs.get(token))
                        .or_else(|| {
                            notice
                                .short_id
                                .as_deref()
                                .and_then(|short| self.short_runs.get(short))
                        })
                        .cloned()
                };
                if let Some(owner) = direct.or_else(fallback) {
                    resolved.push((owner, run.sessions.clone()));
                }
            }
        }

        if resolved.is_empty() && notice.notification.is_none() {
            debug!(
                agent = ?notice.agent,
                "subagent-notify names a run this session did not see spawn"
            );
            return false;
        }
        self.seen_notices.insert(key);

        let first_owner = resolved.first().map(|(owner, _)| owner.clone());
        for (owner, sessions) in resolved {
            let mut upsert = SubagentUpsert {
                id: owner.clone(),
                provider: "pi".into(),
                status: Some(notice.status),
                timestamp: timestamp.clone(),
                ..SubagentUpsert::default()
            };
            if notice.runs.len() <= 1
                && let Some(agent) = &notice.agent
            {
                self.agents
                    .entry(owner.clone())
                    .or_insert_with(|| agent.clone());
                upsert.title = Some(Some(agent.clone()));
            }
            self.upsert(upsert);
            for file in sessions {
                self.follow(&owner, &file, notice.agent.as_deref());
            }
            if notice.status.is_terminal() {
                self.finish_followers(&owner);
            }
        }

        if let Some(item) = notice_row(&notice, first_owner.as_deref()) {
            let _ = self.events.send(ProviderEvent::Item { turn: None, item });
        }
        true
    }
}

impl Drop for Tracker {
    fn drop(&mut self) {
        for (_, follower) in self.followers.drain() {
            follower.handle.abort();
        }
        let generations = self.generations.lock().unwrap();
        self.emitted.lock().unwrap().clear();
        self.delivered.lock().unwrap().clear();
        drop(generations);
    }
}

struct MappedRows {
    upserts: Vec<SubagentUpsert>,
    sessions: Vec<(String, String, Option<String>)>,
}

fn notice_key(notice: &Notice) -> String {
    format!(
        "{:?}|{:?}|{:?}|{:?}|{:?}|{:?}",
        notice.status,
        notice.agent,
        notice.async_token,
        notice.short_id,
        notice.runs,
        notice.notification
    )
}

fn base_upsert(
    id: &str,
    agent: Option<&str>,
    task: Option<&str>,
    status: SubagentStatus,
    tool_call_id: Option<&str>,
) -> SubagentUpsert {
    SubagentUpsert {
        id: id.to_string(),
        provider: "pi".into(),
        title: agent.map(|v| Some(v.to_string())),
        description: task.map(|v| Some(v.to_string())),
        status: Some(status),
        tool_call_id: tool_call_id.map(|v| Some(v.to_string())),
        ..SubagentUpsert::default()
    }
}

struct SpawnTarget {
    agent: String,
    task: String,
    workflow: bool,
}

fn spawn_target(args: &serde_json::Map<String, Value>) -> Option<SpawnTarget> {
    let async_false = args.get("async").and_then(Value::as_bool) == Some(false);
    let workflow = args
        .get("workflow")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let workflow_script = args
        .get("workflowScript")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty());
    if async_false && (workflow.is_some() || workflow_script.is_some()) {
        return Some(SpawnTarget {
            agent: "workflow".into(),
            task: workflow.unwrap_or("Workflow").to_string(),
            workflow: true,
        });
    }
    let agent = args
        .get("agent")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())?;
    let task = args
        .get("task")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())?;
    Some(SpawnTarget {
        agent: agent.to_string(),
        task: task.to_string(),
        workflow: false,
    })
}

fn valid_details(details: &Value) -> bool {
    details.as_object().is_some_and(|details| {
        details.get("mode").is_some_and(Value::is_string)
            && details.get("results").is_some_and(Value::is_array)
    })
}

fn details_run_id(details: &Value) -> Option<String> {
    if !valid_details(details) {
        return None;
    }
    if let Some(id) = details["asyncId"].as_str().filter(|s| !s.is_empty()) {
        return Some(id.to_string());
    }
    let results = details["results"].as_array()?;
    if results.len() == 1 {
        results[0]["subagentId"]
            .as_str()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
    } else {
        None
    }
}

fn row_status(row: &Value, is_error: bool, workflow: bool) -> SubagentStatus {
    if workflow && row["detached"] == true {
        return SubagentStatus::Running;
    }
    if workflow && row["interrupted"] == true {
        return SubagentStatus::Canceled;
    }
    if !workflow && is_error {
        return SubagentStatus::Failed;
    }
    let success = match row["success"].as_bool() {
        Some(success) => success,
        None => row["exitCode"].as_f64() == Some(0.0),
    };
    if success {
        SubagentStatus::Completed
    } else {
        SubagentStatus::Failed
    }
}

fn parse_status(text: &str) -> Option<SubagentStatus> {
    match text.trim().to_ascii_lowercase().as_str() {
        "running" | "started" => Some(SubagentStatus::Running),
        "completed" | "succeeded" | "success" | "done" => Some(SubagentStatus::Completed),
        "failed" | "failed_error" | "error" | "errored" => Some(SubagentStatus::Failed),
        "canceled" | "cancelled" | "aborted" | "stopped" | "interrupted" => {
            Some(SubagentStatus::Canceled)
        }
        _ => None,
    }
}

#[derive(Debug, Clone)]
pub(crate) struct NoticeNotification {
    pub(crate) short_id: String,
    pub(crate) text: String,
}

#[derive(Debug, Clone)]
pub(crate) struct NoticeRun {
    dir: Option<String>,
    sessions: Vec<String>,
}

#[derive(Debug, Clone)]
pub(crate) struct Notice {
    pub(crate) agent: Option<String>,
    pub(crate) status: SubagentStatus,
    async_token: Option<String>,
    short_id: Option<String>,
    runs: Vec<NoticeRun>,
    inline_sessions: Vec<String>,
    pub(crate) notification: Option<NoticeNotification>,
}

pub(crate) fn parse_notice(value: &Value, content_text: &str) -> Option<Notice> {
    let content = value
        .get("content")
        .map(history::user_text)
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| content_text.to_string());
    let lines: Vec<&str> = content.lines().map(str::trim).collect();
    let status = value["status"]
        .as_str()
        .and_then(parse_status)
        .or_else(|| notice_status(&lines))?;
    let mut agent = value["agent"]
        .as_str()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let mut async_token = value["asyncToken"]
        .as_str()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let mut runs: Vec<NoticeRun> = Vec::new();
    let mut inline_sessions = Vec::new();
    let mut awaiting_session = false;
    for line in &lines {
        if let Some(token) = line.strip_prefix("Retention-managed async directory: ") {
            let token = token.trim();
            if !token.is_empty() {
                async_token.get_or_insert_with(|| token.to_string());
                runs.push(NoticeRun {
                    dir: Some(token.to_string()),
                    sessions: Vec::new(),
                });
                awaiting_session = true;
            }
            continue;
        }
        if let Some(file) = line.strip_prefix("Session file: ") {
            let file = file.trim();
            if !file.is_empty() {
                inline_sessions.push(file.to_string());
                if awaiting_session && let Some(run) = runs.last_mut() {
                    run.sessions.push(file.to_string());
                    awaiting_session = false;
                }
            }
        }
    }
    if agent.is_none() {
        agent = value["notification"]["text"]
            .as_str()
            .and_then(agent_from_notification);
    }
    if agent.is_none() {
        agent = lines.iter().find_map(|line| {
            line.strip_prefix("Background task")
                .and_then(|rest| rest.split_once(": **"))
                .map(|(_, rest)| rest.trim_end_matches('*').trim().to_string())
                .filter(|s| !s.is_empty())
        });
    }
    let short_id = value["notification"]["shortId"]
        .as_str()
        .or_else(|| value["shortId"].as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let notification = value["notification"].as_object().and_then(|notification| {
        let short_id = notification.get("shortId")?.as_str()?.trim();
        let text = notification.get("text")?.as_str()?;
        (!short_id.is_empty()).then(|| NoticeNotification {
            short_id: short_id.to_string(),
            text: text.to_string(),
        })
    });
    Some(Notice {
        agent,
        status,
        async_token,
        short_id,
        runs,
        inline_sessions,
        notification,
    })
}

fn notice_status(lines: &[&str]) -> Option<SubagentStatus> {
    let first = *lines.iter().find(|line| !line.is_empty())?;
    if first.starts_with("Background tasks completed") {
        return Some(SubagentStatus::Completed);
    }
    for prefix in ["Background task ", "Detached foreground task "] {
        if let Some(rest) = first.strip_prefix(prefix) {
            if rest.starts_with("completed: **") {
                return Some(SubagentStatus::Completed);
            }
            if rest.starts_with("failed: **") {
                return Some(SubagentStatus::Failed);
            }
            if rest.starts_with("stopped: **") {
                return Some(SubagentStatus::Canceled);
            }
        }
    }
    None
}

fn agent_from_notification(text: &str) -> Option<String> {
    let heading = text.lines().next()?;
    if let Some(rest) = heading.strip_prefix("Background subagent ")
        && let Some((_, after)) = rest.split_once('(')
        && let Some((agent, _)) = after.split_once(')')
    {
        let agent = agent.trim();
        if !agent.is_empty() {
            return Some(agent.to_string());
        }
    }
    None
}

/// The model-only instructions in a settlement report, stripped before the
/// row shows the report.
pub(crate) fn strip_notice_boilerplate(text: &str) -> String {
    text.split("\n\n")
        .filter(|block| {
            let block = block.trim();
            if block == "If you already collected this id, no action is needed." {
                return false;
            }
            if let Some(rest) = block.strip_prefix("Call subagent_collect { id: \"")
                && let Some(id) = rest.strip_suffix("\" } for the full result.")
                && !id.is_empty()
                && !id.contains(['"', '\n'])
            {
                return false;
            }
            if let Some(rest) = block.strip_prefix("/subagents resume ")
                && !rest.is_empty()
                && !rest.chars().any(char::is_whitespace)
            {
                return false;
            }
            true
        })
        .collect::<Vec<_>>()
        .join("\n\n")
        .trim()
        .to_string()
}

/// A terminal notice as one synthetic `agent_message` timeline row.
pub(crate) fn notice_row(notice: &Notice, owner: Option<&str>) -> Option<Value> {
    let agent = notice.agent.as_deref()?;
    let notification = notice.notification.as_ref()?;
    let text = strip_notice_boilerplate(&notification.text);
    if text.is_empty() {
        return None;
    }
    let completed = notice.status == SubagentStatus::Completed;
    let base = json!({
        "type": "tool_call",
        "callId": format!(
            "paseo-subagent-notice:{}",
            owner.unwrap_or(&notification.short_id)
        ),
        "name": "agent_message",
        "agentMessage": {
            "event": if completed { "finished" } else { "errored" },
            "sender": {"id": notification.short_id, "title": agent},
            "text": text,
        },
        "detail": {"type": "plain_text", "text": text, "icon": "bot"},
    });
    Some(if completed {
        let mut item = base;
        item["status"] = json!("completed");
        item["error"] = Value::Null;
        item
    } else {
        let mut item = base;
        item["status"] = json!("failed");
        item["error"] = json!(text);
        item
    })
}

/// The short ids of every `Background subagent ...` settlement block in
/// `text`, or `None` when the text is not one of the notifications.
pub(crate) fn mirrored_headers(text: &str) -> Option<Vec<(String, String)>> {
    let mut headers = Vec::new();
    let mut at = 0usize;
    for line in text.split('\n') {
        let line_start = at;
        at += line.len() + 1;
        if let Some(rest) = line.strip_prefix("Background subagent ")
            && let Some((short_id, after)) = rest.split_once(" (")
            && let Some((agent, outcome)) = after.split_once(") ")
            && matches!(
                outcome.trim_end_matches('.'),
                "finished" | "failed" | "aborted"
            )
            && line.ends_with('.')
            && (line_start == 0 || text[..line_start].ends_with("\n\n"))
        {
            headers.push((short_id.to_string(), agent.to_string()));
        }
    }
    (!headers.is_empty()).then_some(headers)
}

/// One-shot claim for a notice row's mirrored user prompt. Returns true when
/// every header in `text` matches a registered notice, consuming them.
pub(crate) fn claim_mirrored_notice(claims: &mut Vec<(String, String)>, text: &str) -> bool {
    let Some(headers) = mirrored_headers(text) else {
        return false;
    };
    if !headers
        .iter()
        .all(|(short, agent)| claims.iter().any(|(s, a)| s == short && a == agent))
    {
        return false;
    }
    for (short, agent) in headers {
        if let Some(at) = claims.iter().position(|(s, a)| *s == short && *a == agent) {
            claims.remove(at);
        }
    }
    true
}

async fn follow_loop(
    id: String,
    generation: u64,
    path: PathBuf,
    agent: Option<String>,
    emitted: Vec<u64>,
    delivery: Delivery,
    events: mpsc::UnboundedSender<ProviderEvent>,
    mut commands: mpsc::UnboundedReceiver<FollowCommand>,
) {
    let mut state = FollowerState::with_emitted(path, agent, emitted);
    let mut finishing = false;
    loop {
        let (next, outcome) = match tokio::task::spawn_blocking(move || {
            let mut state = state;
            let outcome = state.poll();
            (state, outcome)
        })
        .await
        {
            Ok(value) => value,
            Err(_) => break,
        };
        state = next;
        let FollowerOutcome {
            timelines,
            history,
            subtitle,
            stop,
        } = outcome;
        if !delivery.publish(
            &id,
            generation,
            state.emitted.clone(),
            history,
            timelines,
            subtitle,
            &events,
        ) {
            break;
        }
        if finishing || stop {
            break;
        }
        tokio::select! {
            command = commands.recv() => match command {
                Some(FollowCommand::Finish) => finishing = true,
                None => break,
            },
            _ = tokio::time::sleep(FOLLOW_INTERVAL) => {}
        }
    }
    delivery.finish(&id, generation);
}

struct FollowerOutcome {
    timelines: Vec<(Value, String)>,
    history: Option<Vec<HistoryItem>>,
    subtitle: Option<String>,
    stop: bool,
}

struct FollowerState {
    path: PathBuf,
    agent: Option<String>,
    raw: Vec<u8>,
    offset: u64,
    file_id: Option<(u64, u64)>,
    modified: Option<SystemTime>,
    missing_since: Option<Instant>,
    emitted: Vec<u64>,
    last_subtitle: Option<String>,
}

impl FollowerState {
    #[cfg(test)]
    fn new(path: PathBuf, agent: Option<String>) -> Self {
        Self::with_emitted(path, agent, Vec::new())
    }

    fn with_emitted(path: PathBuf, agent: Option<String>, emitted: Vec<u64>) -> Self {
        Self {
            path,
            agent,
            raw: Vec::new(),
            offset: 0,
            file_id: None,
            modified: None,
            missing_since: None,
            emitted,
            last_subtitle: None,
        }
    }

    fn poll(&mut self) -> FollowerOutcome {
        let mut outcome = FollowerOutcome {
            timelines: Vec::new(),
            history: None,
            subtitle: None,
            stop: false,
        };
        let meta = match std::fs::metadata(&self.path) {
            Ok(meta) => meta,
            Err(_) => {
                let since = *self.missing_since.get_or_insert_with(Instant::now);
                if since.elapsed() >= MISSING_FILE_GRACE {
                    outcome.stop = true;
                }
                return outcome;
            }
        };
        self.missing_since = None;
        let identity = file_identity(&meta);
        let len = meta.len();
        let modified = meta.modified().ok();
        let mut reset = false;
        if self.file_id.is_some_and(|id| id != identity) || len < self.offset {
            reset = true;
        } else if len == self.offset && modified != self.modified && self.file_id.is_some() {
            reset = true;
        } else if len > self.offset
            && self.offset > 0
            && !self.prefix_matches(&self.path, self.offset)
        {
            reset = true;
        }
        if reset {
            self.raw.clear();
            self.offset = 0;
        }
        self.file_id = Some(identity);
        if len > self.offset {
            match read_from(&self.path, self.offset) {
                Ok(bytes) if !bytes.is_empty() => {
                    self.raw.extend_from_slice(&bytes);
                    self.offset += bytes.len() as u64;
                }
                _ => {}
            }
        }
        self.modified = modified;
        let text = String::from_utf8_lossy(&self.raw).into_owned();
        if !text.is_empty() {
            let items = history::parse(&text);
            let marks: Vec<u64> = items.iter().map(history_mark).collect();
            let prefix = common_prefix(&self.emitted, &marks);
            if prefix < items.len() {
                outcome.history = Some(items.clone());
                for entry in items.iter().skip(prefix) {
                    let timestamp = entry.timestamp.clone().unwrap_or_else(now_iso);
                    outcome.timelines.push((entry.item.clone(), timestamp));
                }
            }
            self.emitted = marks;
            if let Some(agent) = &self.agent
                && let Some(subtitle) = subtitle_from_transcript(&text, agent)
                && self.last_subtitle.as_deref() != Some(subtitle.as_str())
            {
                self.last_subtitle = Some(subtitle.clone());
                outcome.subtitle = Some(subtitle);
            }
        }
        outcome
    }

    fn prefix_matches(&self, path: &Path, offset: u64) -> bool {
        use std::io::{Read, Seek, SeekFrom};
        let check = offset.min(64) as usize;
        if check == 0 || self.raw.len() < check {
            return true;
        }
        let Ok(mut file) = std::fs::File::open(path) else {
            return false;
        };
        if file.seek(SeekFrom::Start(offset - check as u64)).is_err() {
            return false;
        }
        let mut bytes = vec![0u8; check];
        if file.read_exact(&mut bytes).is_err() {
            return false;
        }
        bytes == self.raw[self.raw.len() - check..]
    }
}

fn read_from(path: &Path, offset: u64) -> std::io::Result<Vec<u8>> {
    use std::io::{Read, Seek, SeekFrom};
    let mut file = std::fs::File::open(path)?;
    file.seek(SeekFrom::Start(offset))?;
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes)?;
    Ok(bytes)
}

fn file_identity(meta: &std::fs::Metadata) -> (u64, u64) {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        (meta.dev(), meta.ino())
    }
    #[cfg(not(unix))]
    {
        let modified = meta
            .modified()
            .ok()
            .and_then(|at| at.duration_since(std::time::UNIX_EPOCH).ok())
            .map_or(0, |d| d.as_secs());
        (meta.len(), modified)
    }
}

fn common_prefix<T: PartialEq>(left: &[T], right: &[T]) -> usize {
    left.iter().zip(right).take_while(|(a, b)| a == b).count()
}

fn history_mark(entry: &HistoryItem) -> u64 {
    use std::hash::{Hash, Hasher};
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    entry.timestamp.hash(&mut hasher);
    entry.item.to_string().hash(&mut hasher);
    hasher.finish()
}

fn now_iso() -> String {
    let format = time::macros::format_description!(
        "[year]-[month]-[day]T[hour]:[minute]:[second].[subsecond digits:3]Z"
    );
    time::OffsetDateTime::now_utc()
        .format(&format)
        .unwrap_or_default()
}

#[derive(Default)]
struct UsageTotals {
    input: f64,
    output: f64,
    cache_read: f64,
    cache_write: f64,
    cost: f64,
    context_tokens: f64,
    turns: u64,
    model: Option<String>,
}

fn usage_totals_from_message(message: &Value, totals: &mut UsageTotals) {
    let usage = match message.get("usage") {
        Some(usage) if usage.is_object() => usage,
        _ => return,
    };
    let number = |key: &str| usage.get(key).and_then(Value::as_f64).unwrap_or(0.0);
    let cost = usage["cost"]["total"].as_f64().unwrap_or(0.0);
    let total_tokens = usage["totalTokens"].as_f64().unwrap_or(0.0);
    let zero = number("input") == 0.0
        && number("output") == 0.0
        && number("cacheRead") == 0.0
        && number("cacheWrite") == 0.0
        && total_tokens == 0.0
        && cost == 0.0;
    if zero {
        return;
    }
    totals.turns += 1;
    if totals.model.is_none()
        && let Some(model) = message["model"]
            .as_str()
            .map(str::trim)
            .filter(|s| !s.is_empty())
    {
        totals.model = Some(model.to_string());
    }
    totals.input += number("input");
    totals.output += number("output");
    totals.cache_read += number("cacheRead");
    totals.cache_write += number("cacheWrite");
    totals.cost += cost;
    if total_tokens > 0.0 {
        totals.context_tokens = total_tokens;
    }
}

fn subtitle_from_transcript(text: &str, agent: &str) -> Option<String> {
    let mut totals = UsageTotals::default();
    for line in text.lines() {
        let Ok(entry) = serde_json::from_str::<Value>(line) else {
            continue;
        };
        if entry["type"] == "message" && entry["message"]["role"] == "assistant" {
            usage_totals_from_message(&entry["message"], &mut totals);
        }
    }
    build_subtitle(agent, &totals)
}

fn build_subtitle_from_parts(
    agent: Option<&str>,
    model: Option<&str>,
    usage: Option<&Value>,
) -> Option<String> {
    let usage = usage?;
    let number = |key: &str| usage.get(key).and_then(Value::as_f64).unwrap_or(0.0);
    let totals = UsageTotals {
        input: number("input"),
        output: number("output"),
        cache_read: number("cacheRead"),
        cache_write: number("cacheWrite"),
        cost: number("cost"),
        context_tokens: number("contextTokens"),
        turns: usage.get("turns").and_then(Value::as_u64).unwrap_or(0),
        model: model
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string),
    };
    build_subtitle(agent.unwrap_or_default(), &totals)
}

fn build_subtitle(agent: &str, totals: &UsageTotals) -> Option<String> {
    let mut details = Vec::new();
    if let Some(model) = totals
        .model
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        details.push(model.to_string());
    }
    if totals.turns > 0 {
        details.push(format!("{}t", totals.turns));
    }
    if totals.context_tokens > 0.0 {
        details.push(format!("ctx {}", format_count(totals.context_tokens)));
    }
    let mut directions = Vec::new();
    if totals.input > 0.0 {
        directions.push(format!("↑{}", format_count(totals.input)));
    }
    if totals.output > 0.0 {
        directions.push(format!("↓{}", format_count(totals.output)));
    }
    if !directions.is_empty() {
        details.push(directions.join(" "));
    }
    if totals.cost > 0.0 {
        details.push(format_cost(totals.cost));
    }
    if details.is_empty() {
        return None;
    }
    let agent = agent.trim();
    if agent.is_empty() {
        Some(details.join(" · "))
    } else {
        details.insert(0, agent.to_string());
        Some(details.join(" · "))
    }
}

fn format_count(count: f64) -> String {
    if count < 1000.0 {
        format!("{}", count.round())
    } else if count < 10_000.0 {
        format!("{:.1}k", count / 1000.0)
    } else if count < 1_000_000.0 {
        format!("{}k", (count / 1000.0).round())
    } else {
        format!("{:.1}M", count / 1_000_000.0)
    }
}

fn format_cost(cost: f64) -> String {
    if cost < 0.0001 {
        format!("${cost:.6}")
    } else if cost < 0.01 {
        format!("${cost:.4}")
    } else {
        format!("${cost:.2}")
    }
}

/// A sticky field from an optional JSON value: missing leaves it, `null` clears it,
/// a trimmed non-empty string sets it.
pub fn sticky_text(value: Option<&Value>) -> Sticky<String> {
    let value = value?;
    if value.is_null() {
        return Some(None);
    }
    Some(
        value
            .as_str()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn subtitle_matches_pi_presentation() {
        let text = include_str!("../tests/fixtures/real_subagent_child.jsonl");
        let subtitle = subtitle_from_transcript(text, "scout").unwrap();
        assert_eq!(
            subtitle,
            "scout · deepseek-v4.1-flash · 1t · ctx 3.9k · ↑3.9k ↓4 · $0.0006"
        );
    }

    #[tokio::test]
    async fn parses_live_spawn_details_and_notice() {
        let events = mpsc::unbounded_channel();
        let mut tracker = Tracker::new(events.0);
        tracker.on_tool_end(
            "call_1",
            "subagent",
            &json!({"agent": "scout", "task": "Reply with PONG"}),
            &json!({"details": {
                "mode": "single", "agentScope": "user", "projectAgentsDir": null,
                "results": [],
                "asyncId": "01a2c484-d8e3-7797-a790-80860fc0602f",
                "asyncDir": "/tmp/x/01a2c484-d8e3-7797-a790-80860fc0602f.async",
                "asyncSessionFile": "/tmp/does-not-exist"
            }}),
            false,
        );
        let mut rx = events.1;
        let upsert = match rx.try_recv().unwrap() {
            ProviderEvent::Subagent {
                event: SubagentEvent::Upsert(upsert),
            } => upsert,
            other => panic!("{other:?}"),
        };
        assert_eq!(upsert.id, "call_1");
        assert_eq!(upsert.title, Some(Some("scout".into())));
        assert_eq!(upsert.description, Some(Some("Reply with PONG".into())));
        assert_eq!(upsert.status, Some(SubagentStatus::Running));
        assert_eq!(
            upsert.control_id,
            Some(Some("01a2c484-d8e3-7797-a790-80860fc0602f".into()))
        );
        assert!(tracker.on_notice(
            "subagent-notify",
            &json!({
                "agent": "scout", "status": "succeeded",
                "asyncToken": "/tmp/x/01a2c484-d8e3-7797-a790-80860fc0602f.async",
                "content": "Background task completed: **scout**"
            }),
            "",
            Some("2026-12-30T01:16:13.205Z".into()),
        ));
        let done = match rx.try_recv().unwrap() {
            ProviderEvent::Subagent {
                event: SubagentEvent::Upsert(upsert),
            } => upsert,
            other => panic!("{other:?}"),
        };
        assert_eq!(done.id, "call_1");
        assert_eq!(done.status, Some(SubagentStatus::Completed));
    }

    #[tokio::test]
    async fn parses_result_rows_completions_and_custom_message_notice() {
        use burrow_provider::SubagentEvent;
        let (tx, mut rx) = mpsc::unbounded_channel();
        let mut tracker = Tracker::new(tx);
        tracker.on_tool_end(
            "call_fg",
            "subagent",
            &json!({"agent": "worker", "task": "Check it"}),
            &json!({"details": {
                "mode": "single",
                "runId": "run-1",
                "results": [{
                    "agent": "worker",
                    "subagentId": "sub-1",
                    "sessionFile": "/tmp/child.jsonl",
                    "success": true,
                    "model": "mock/model",
                    "usage": {"input": 100, "output": 2, "cost": 0.001, "turns": 2, "contextTokens": 1200},
                    "cwd": "/workspace/child"
                }]
            }}),
            false,
        );
        let mut seen = Vec::new();
        while let Ok(ProviderEvent::Subagent { event }) = rx.try_recv() {
            seen.push(event);
        }
        let upsert = seen
            .iter()
            .find_map(|event| match event {
                SubagentEvent::Upsert(upsert) if upsert.id == "call_fg" => Some(upsert),
                _ => None,
            })
            .expect("foreground row");
        assert_eq!(upsert.status, Some(SubagentStatus::Completed));
        assert_eq!(upsert.control_id, Some(Some("sub-1".into())));
        assert_eq!(upsert.cwd, Some(Some("/workspace/child".into())));
        assert_eq!(
            upsert.subtitle,
            Some(Some(
                "worker · mock/model · 2t · ctx 1.2k · ↑100 ↓2 · $0.0010".into()
            ))
        );

        // An older custom message has only the tracker lines; the spawn's
        // async directory token resolves the row.
        let (tx2, mut rx2) = mpsc::unbounded_channel();
        let mut tracker = Tracker::new(tx2);
        tracker.on_tool_end(
            "call_bg",
            "subagent",
            &json!({"agent": "scout", "task": "Wait"}),
            &json!({"details": {
                "mode": "single", "results": [],
                "asyncId": "sub-bg",
                "asyncDir": "/agent/subagents/sub-bg.async",
                "asyncSessionFile": "/agent/subagents/sub-bg.async/transcript.jsonl"
            }}),
            false,
        );
        let _ = rx2.try_recv().unwrap();
        assert!(tracker.on_notice(
            "subagent-notify",
            &json!({}),
            "Background task stopped: **scout**\n\nRetention-managed async directory: /agent/subagents/sub-bg.async",
            Some("2026-12-30T00:00:02.000Z".into()),
        ));
        let done = match rx2.try_recv().unwrap() {
            ProviderEvent::Subagent {
                event: SubagentEvent::Upsert(upsert),
            } => upsert,
            other => panic!("{other:?}"),
        };
        assert_eq!(done.id, "call_bg");
        assert_eq!(done.status, Some(SubagentStatus::Canceled));
    }
    fn temp_dir(name: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!("{name}-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn child_line(id: &str, parent: Option<&str>, text: &str, timestamp: &str) -> String {
        json!({
            "type": "message",
            "id": id,
            "parentId": parent,
            "timestamp": timestamp,
            "message": {"role": "assistant", "content": [{"type": "text", "text": text}]},
        })
        .to_string()
    }

    async fn wait_for_follower_finish(tracker: &mut Tracker, id: &str) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        loop {
            if tracker
                .followers
                .get(id)
                .is_none_or(|follower| follower.handle.is_finished())
            {
                return;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "follower did not stop"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    async fn timelines_until(
        rx: &mut mpsc::UnboundedReceiver<ProviderEvent>,
        id: &str,
        text: &str,
    ) -> Vec<String> {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        let mut texts = Vec::new();
        loop {
            match rx.try_recv() {
                Ok(ProviderEvent::Subagent {
                    event: SubagentEvent::Timeline { id: got, item, .. },
                }) if got == id => {
                    let got_text = item["text"].as_str().unwrap_or_default().to_string();
                    texts.push(got_text.clone());
                    if got_text == text {
                        return texts;
                    }
                }
                Ok(_) => {}
                Err(_) => {
                    assert!(
                        tokio::time::Instant::now() < deadline,
                        "timeline {text} not emitted"
                    );
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            }
        }
    }

    async fn extra_timelines(
        rx: &mut mpsc::UnboundedReceiver<ProviderEvent>,
        id: &str,
        duration: Duration,
    ) -> Vec<String> {
        let deadline = tokio::time::Instant::now() + duration;
        let mut texts = Vec::new();
        loop {
            while let Ok(event) = rx.try_recv() {
                if let ProviderEvent::Subagent {
                    event: SubagentEvent::Timeline { id: got, item, .. },
                } = event
                    && got == id
                {
                    texts.push(item["text"].as_str().unwrap_or_default().to_string());
                }
            }
            if tokio::time::Instant::now() >= deadline {
                return texts;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    #[tokio::test]
    async fn refollowing_finished_same_path_follower_does_not_replay_rows() {
        use std::io::Write;
        let dir = temp_dir("burrow-subagent-refollow-finished");
        let path = dir.join("child.jsonl");
        let a = child_line("a", None, "A", "2026-01-01T00:00:01.000Z");
        let b = child_line("b", Some("a"), "B", "2026-01-01T00:00:02.000Z");
        let c = child_line("c", Some("b"), "C", "2026-01-01T00:00:03.000Z");
        std::fs::write(&path, format!("{a}\n{b}\n")).unwrap();
        let (tx, mut rx) = mpsc::unbounded_channel();
        let mut tracker = Tracker::new(tx);
        tracker.follow("call-1", path.to_str().unwrap(), Some("scout"));
        assert_eq!(timelines_until(&mut rx, "call-1", "B").await, ["A", "B"]);
        tracker.finish_followers("call-1");
        wait_for_follower_finish(&mut tracker, "call-1").await;
        while rx.try_recv().is_ok() {}
        tracker.follow("call-1", path.to_str().unwrap(), Some("scout"));
        {
            let mut file = std::fs::OpenOptions::new()
                .append(true)
                .open(&path)
                .unwrap();
            writeln!(file, "{c}").unwrap();
        }
        assert_eq!(timelines_until(&mut rx, "call-1", "C").await, ["C"]);
        let extra = extra_timelines(&mut rx, "call-1", FOLLOW_INTERVAL * 2).await;
        assert!(extra.is_empty(), "replayed rows: {extra:?}");
        drop(tracker);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn retargeting_onto_a_shared_prefix_emits_only_new_rows() {
        let dir = temp_dir("burrow-subagent-retarget-prefix");
        let first = dir.join("first.jsonl");
        let second = dir.join("second.jsonl");
        let a = child_line("a", None, "A", "2026-01-01T00:00:01.000Z");
        let b = child_line("b", Some("a"), "B", "2026-01-01T00:00:02.000Z");
        let c = child_line("c", Some("b"), "C", "2026-01-01T00:00:03.000Z");
        std::fs::write(&first, format!("{a}\n{b}\n")).unwrap();
        std::fs::write(&second, format!("{a}\n{b}\n{c}\n")).unwrap();
        let (tx, mut rx) = mpsc::unbounded_channel();
        let mut tracker = Tracker::new(tx);
        tracker.follow("call-1", first.to_str().unwrap(), Some("scout"));
        assert_eq!(timelines_until(&mut rx, "call-1", "B").await, ["A", "B"]);
        while rx.try_recv().is_ok() {}
        tracker.follow("call-1", second.to_str().unwrap(), Some("scout"));
        assert_eq!(timelines_until(&mut rx, "call-1", "C").await, ["C"]);
        let extra = extra_timelines(&mut rx, "call-1", FOLLOW_INTERVAL * 2).await;
        assert!(extra.is_empty(), "replayed prefix: {extra:?}");
        drop(tracker);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn stale_follower_cannot_publish_after_retarget_snapshot() {
        let dir = temp_dir("burrow-subagent-retarget-race");
        let first = dir.join("first.jsonl");
        let second = dir.join("second.jsonl");
        let a = child_line("a", None, "A", "2026-01-01T00:00:01.000Z");
        let b = child_line("b", Some("a"), "B", "2026-01-01T00:00:02.000Z");
        let c = child_line("c", Some("b"), "C", "2026-01-01T00:00:03.000Z");
        std::fs::write(&first, format!("{a}\n{b}\n")).unwrap();
        std::fs::write(&second, format!("{a}\n{b}\n{c}\n")).unwrap();
        let (tx, mut rx) = mpsc::unbounded_channel();
        let mut tracker = Tracker::new(tx.clone());
        tracker.follow("call-1", first.to_str().unwrap(), Some("scout"));
        assert_eq!(timelines_until(&mut rx, "call-1", "B").await, ["A", "B"]);
        while rx.try_recv().is_ok() {}
        let old_generation = tracker
            .generations
            .lock()
            .unwrap()
            .current
            .get("call-1")
            .copied()
            .expect("active follower generation");
        let delivery = tracker.delivery();
        tracker.follow("call-1", second.to_str().unwrap(), Some("scout"));

        // Simulate the old follower having completed its blocking poll before
        // the retarget snapshot and trying to publish the same rows afterwards.
        let stale = HistoryItem {
            timestamp: Some("2026-01-01T00:00:04.000Z".into()),
            item: json!({"type": "assistant_message", "text": "STALE"}),
        };
        assert!(
            !delivery.publish(
                "call-1",
                old_generation,
                vec![history_mark(&stale)],
                Some(vec![stale.clone()]),
                vec![(stale.item.clone(), stale.timestamp.clone().unwrap())],
                Some("stale subtitle".into()),
                &tx,
            ),
            "stale generation must be refused"
        );
        assert!(
            rx.try_recv().is_err(),
            "stale follower emitted after retarget"
        );

        assert_eq!(timelines_until(&mut rx, "call-1", "C").await, ["C"]);
        let extra = extra_timelines(&mut rx, "call-1", FOLLOW_INTERVAL * 2).await;
        assert!(extra.is_empty(), "duplicate rows after retarget: {extra:?}");
        drop(tracker);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn delivered_history_is_released_on_finish_prune_and_removal() {
        use std::io::Write;
        let dir = temp_dir("burrow-subagent-delivered-cleanup");
        let path = dir.join("child.jsonl");
        let a = child_line("a", None, "A", "2026-01-01T00:00:01.000Z");
        let b = child_line("b", Some("a"), "B", "2026-01-01T00:00:02.000Z");
        let c = child_line("c", Some("b"), "C", "2026-01-01T00:00:03.000Z");
        std::fs::write(&path, format!("{a}\n{b}\n")).unwrap();
        let (tx, mut rx) = mpsc::unbounded_channel();
        let mut tracker = Tracker::new(tx);
        tracker.follow("call-1", path.to_str().unwrap(), Some("scout"));
        assert_eq!(timelines_until(&mut rx, "call-1", "B").await, ["A", "B"]);
        assert!(tracker.delivered.lock().unwrap().contains_key("call-1"));

        tracker.finish_followers("call-1");
        wait_for_follower_finish(&mut tracker, "call-1").await;
        assert!(
            tracker.delivered.lock().unwrap().get("call-1").is_none(),
            "finished follower kept its full delivered history"
        );
        tracker.prune_followers();
        assert!(
            tracker.delivered.lock().unwrap().is_empty(),
            "pruned follower kept delivered history"
        );

        // The compact prefix marks survive prune so re-following does not replay.
        {
            let mut file = std::fs::OpenOptions::new()
                .append(true)
                .open(&path)
                .unwrap();
            writeln!(file, "{c}").unwrap();
        }
        while rx.try_recv().is_ok() {}
        tracker.follow("call-1", path.to_str().unwrap(), Some("scout"));
        assert_eq!(timelines_until(&mut rx, "call-1", "C").await, ["C"]);
        tracker.finish_followers("call-1");
        wait_for_follower_finish(&mut tracker, "call-1").await;
        assert!(tracker.delivered.lock().unwrap().is_empty());

        assert!(tracker.emitted.lock().unwrap().contains_key("call-1"));
        tracker.stop_follower("call-1");
        assert!(
            tracker.emitted.lock().unwrap().get("call-1").is_none(),
            "removed row kept its emitted marks"
        );
        assert!(tracker.delivered.lock().unwrap().is_empty());
        drop(tracker);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn grouped_notice_settles_every_run_and_pairs_session_files() {
        let dir = temp_dir("burrow-subagent-grouped");
        let file_a = dir.join("a.jsonl");
        let file_b = dir.join("b.jsonl");
        std::fs::write(&file_a, "").unwrap();
        std::fs::write(&file_b, "").unwrap();
        let (tx, mut rx) = mpsc::unbounded_channel();
        let mut tracker = Tracker::new(tx);
        for (call, run, async_dir) in [
            ("call_a", "run-a", dir.join("a.async")),
            ("call_b", "run-b", dir.join("b.async")),
        ] {
            tracker.on_tool_end(
                call,
                "subagent",
                &json!({"agent": "scout", "task": "task"}),
                &json!({"details": {
                    "mode": "single",
                    "asyncId": run,
                    "asyncDir": async_dir.to_string_lossy(),
                    "results": [],
                }}),
                false,
            );
        }
        while rx.try_recv().is_ok() {}
        let content = format!(
            "Background tasks completed (2):\n\nRetention-managed async directory: {}\n\nSession file: {}\n\nRetention-managed async directory: {}\n\nSession file: {}",
            dir.join("a.async").display(),
            file_a.display(),
            dir.join("b.async").display(),
            file_b.display(),
        );
        assert!(tracker.on_notice(
            "subagent-notify",
            &json!({}),
            &content,
            Some("2026-12-30T00:00:02.000Z".into()),
        ));
        let mut upserts = Vec::new();
        while let Ok(ProviderEvent::Subagent { event }) = rx.try_recv() {
            if let SubagentEvent::Upsert(upsert) = event {
                upserts.push(upsert);
            }
        }
        let mut settled: Vec<_> = upserts
            .iter()
            .filter_map(|u| (u.status == Some(SubagentStatus::Completed)).then(|| u.id.as_str()))
            .collect();
        settled.sort_unstable();
        assert_eq!(settled, ["call_a", "call_b"]);
        let followed = |id: &str| std::fs::canonicalize(tracker.followed.get(id).unwrap()).unwrap();
        assert_eq!(followed("call_a"), std::fs::canonicalize(&file_a).unwrap());
        assert_eq!(followed("call_b"), std::fs::canonicalize(&file_b).unwrap());
        drop(tracker);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn multi_row_completion_drops_owner_and_keeps_old_metadata() {
        let (tx, mut rx) = mpsc::unbounded_channel();
        let mut tracker = Tracker::new(tx);
        tracker.on_tool_end(
            "call-1",
            "subagent",
            &json!({"agent": "scout", "task": "Original task"}),
            &json!({"details": {
                "mode": "single",
                "runId": "run-1",
                "asyncId": "run-1",
                "asyncDir": "/tmp/x.async",
                "results": [],
            }}),
            false,
        );
        let running = match rx.try_recv().unwrap() {
            ProviderEvent::Subagent {
                event: SubagentEvent::Upsert(upsert),
            } => upsert,
            other => panic!("{other:?}"),
        };
        assert_eq!(running.id, "call-1");
        assert_eq!(running.description, Some(Some("Original task".into())));
        tracker.on_tool_end(
            "wait-1",
            "bg_wait",
            &json!({"agent": "other", "task": "New task"}),
            &json!({"details": {
                "mode": "management",
                "results": [],
                "completions": [{
                    "runId": "run-1",
                    "results": [
                        {"index": 0, "agent": "scout", "subagentId": "run-a", "success": true},
                        {"index": 1, "agent": "reviewer", "subagentId": "run-b", "success": true}
                    ]
                }]
            }}),
            false,
        );
        let mut events = Vec::new();
        while let Ok(ProviderEvent::Subagent { event }) = rx.try_recv() {
            events.push(event);
        }
        let upserts: Vec<_> = events
            .iter()
            .filter_map(|event| match event {
                SubagentEvent::Upsert(upsert) => Some(upsert),
                _ => None,
            })
            .collect();
        assert_eq!(upserts.len(), 2);
        assert_eq!(upserts[0].id, "call-1:0");
        assert_eq!(upserts[0].title, Some(Some("scout".into())));
        assert_eq!(upserts[0].description, None);
        assert_eq!(upserts[1].id, "call-1:1");
        assert_eq!(upserts[1].title, Some(Some("reviewer".into())));
        assert_eq!(upserts[1].description, None);
        assert!(matches!(
            events.last(),
            Some(SubagentEvent::Remove { id }) if id == "call-1"
        ));
    }

    #[tokio::test]
    async fn follower_handles_append_truncate_rewrite_and_rotation() {
        use std::io::Write;
        let dir = temp_dir("burrow-subagent-follower");
        let path = dir.join("child.jsonl");
        let a = child_line("a", None, "A", "2026-01-01T00:00:01.000Z");
        let b = child_line("b", Some("a"), "B", "2026-01-01T00:00:02.000Z");
        let c = child_line("c", Some("b"), "C", "2026-01-01T00:00:03.000Z");
        let d = child_line("d", Some("b"), "D", "2026-01-01T00:00:04.000Z");
        let e = child_line(
            "e",
            Some("b"),
            "E with a longer rewritten branch",
            "2026-01-01T00:00:05.000Z",
        );
        let f = child_line(
            "f",
            Some("b"),
            "F after rotation",
            "2026-01-01T00:00:06.000Z",
        );
        std::fs::write(&path, format!("{a}\n{b}\n")).unwrap();
        let mut state = FollowerState::new(path.clone(), None);
        let texts = |outcome: FollowerOutcome| {
            outcome
                .timelines
                .into_iter()
                .filter_map(|(item, _)| item["text"].as_str().map(str::to_string))
                .collect::<Vec<_>>()
        };
        assert_eq!(texts(state.poll()), ["A", "B"]);
        assert!(state.poll().timelines.is_empty());
        {
            let mut file = std::fs::OpenOptions::new()
                .append(true)
                .open(&path)
                .unwrap();
            writeln!(file, "{c}").unwrap();
        }
        assert_eq!(texts(state.poll()), ["C"]);
        std::fs::write(&path, format!("{a}\n{b}\n")).unwrap();
        assert!(state.poll().timelines.is_empty());
        {
            let mut file = std::fs::OpenOptions::new()
                .append(true)
                .open(&path)
                .unwrap();
            writeln!(file, "{d}").unwrap();
        }
        assert_eq!(texts(state.poll()), ["D"]);
        std::fs::write(&path, format!("{a}\n{b}\n{e}\n")).unwrap();
        assert_eq!(texts(state.poll()), ["E with a longer rewritten branch"]);
        let replacement = dir.join("next.jsonl");
        std::fs::write(&replacement, format!("{a}\n{b}\n{f}\n")).unwrap();
        std::fs::rename(&replacement, &path).unwrap();
        assert_eq!(texts(state.poll()), ["F after rotation"]);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn failed_spawn_without_details_finishes_its_descriptor() {
        let (tx, mut rx) = mpsc::unbounded_channel();
        let mut tracker = Tracker::new(tx);
        tracker.on_tool_end(
            "failed",
            "subagent",
            &json!({"agent": "scout", "task": "Inspect"}),
            &json!({"content": [{"type": "text", "text": "spawn failed"}]}),
            true,
        );
        let upsert = match rx.try_recv().unwrap() {
            ProviderEvent::Subagent {
                event: SubagentEvent::Upsert(upsert),
            } => upsert,
            other => panic!("{other:?}"),
        };
        assert_eq!(upsert.id, "failed");
        assert_eq!(upsert.title, Some(Some("scout".into())));
        assert_eq!(upsert.description, Some(Some("Inspect".into())));
        assert_eq!(upsert.status, Some(SubagentStatus::Failed));
        assert_eq!(upsert.tool_call_id, Some(Some("failed".into())));
        assert_eq!(upsert.control_id, None);
    }

    #[tokio::test]
    async fn resume_and_action_failures_emit_no_phantom_rows() {
        let (tx, mut rx) = mpsc::unbounded_channel();
        let mut tracker = Tracker::new(tx);
        let cases = [
            (
                "action",
                json!({"action": "status", "id": "run-a"}),
                json!({"details": {"mode": "single", "results": []}}),
                true,
            ),
            (
                "resume-failed",
                json!({"resume": "run-a", "task": "Continue"}),
                json!({"details": {"mode": "single", "asyncId": "run-a", "asyncDir": "/tmp/r.async", "results": []}}),
                true,
            ),
            (
                "resume-fg-failed",
                json!({"resume": "run-a", "task": "Continue"}),
                json!({"details": {"mode": "single", "results": [{"agent": "scout", "exitCode": 1}]}}),
                true,
            ),
            (
                "resume-management",
                json!({"resume": "run-a", "task": "Continue"}),
                json!({"details": {"mode": "management", "asyncId": "run-a", "asyncDir": "/tmp/r.async", "results": []}}),
                false,
            ),
            (
                "resume-no-async-id",
                json!({"resume": "run-a", "task": "Continue"}),
                json!({"details": {"mode": "single", "asyncDir": "/tmp/r.async", "results": []}}),
                false,
            ),
            (
                "resume-no-async-dir",
                json!({"resume": "run-a", "task": "Continue"}),
                json!({"details": {"mode": "single", "asyncId": "run-a", "results": []}}),
                false,
            ),
            (
                "resume-async-with-results",
                json!({"resume": "run-a", "task": "Continue"}),
                json!({"details": {"mode": "single", "asyncId": "run-a", "asyncDir": "/tmp/r.async", "results": [{"agent": "scout", "success": true}]}}),
                false,
            ),
        ];
        for (call_id, args, result, is_error) in cases {
            tracker.on_tool_end(call_id, "subagent", &args, &result, is_error);
            assert!(
                rx.try_recv().is_err(),
                "{call_id} must not emit a phantom row"
            );
        }
    }

    #[tokio::test]
    async fn successful_resume_registers_an_async_attempt() {
        let dir = temp_dir("burrow-subagent-resume");
        let file = dir.join("transcript.jsonl");
        let (tx, mut rx) = mpsc::unbounded_channel();
        let mut tracker = Tracker::new(tx);
        tracker.on_tool_end(
            "resume-b",
            "subagent",
            &json!({"resume": "run-a", "task": "Continue"}),
            &json!({"details": {
                "mode": "single",
                "asyncId": "run-a",
                "asyncDir": dir.join("run-a.async").to_string_lossy(),
                "asyncSessionFile": file.to_string_lossy(),
                "results": []
            }}),
            false,
        );
        let upsert = match rx.try_recv().unwrap() {
            ProviderEvent::Subagent {
                event: SubagentEvent::Upsert(upsert),
            } => upsert,
            other => panic!("{other:?}"),
        };
        assert_eq!(upsert.id, "resume-b");
        assert_eq!(upsert.title, Some(Some("Subagent".into())));
        assert_eq!(upsert.description, Some(Some("Continue".into())));
        assert_eq!(upsert.control_id, Some(Some("run-a".into())));
        assert_eq!(upsert.status, Some(SubagentStatus::Running));
        let canonical = std::fs::canonicalize(&file).unwrap_or(file.clone());
        assert_eq!(tracker.followed.get("resume-b"), Some(&canonical));
        drop(tracker);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn row_status_requires_success_or_zero_exit() {
        assert_eq!(
            row_status(&json!({"agent": "scout"}), false, false),
            SubagentStatus::Failed
        );
        assert_eq!(
            row_status(&json!({"agent": "scout", "success": true}), false, false),
            SubagentStatus::Completed
        );
        assert_eq!(
            row_status(&json!({"agent": "scout", "success": false}), false, false),
            SubagentStatus::Failed
        );
        assert_eq!(
            row_status(&json!({"agent": "scout", "exitCode": 0}), false, false),
            SubagentStatus::Completed
        );
        assert_eq!(
            row_status(&json!({"agent": "scout", "exitCode": 2}), false, false),
            SubagentStatus::Failed
        );
        assert_eq!(
            row_status(&json!({"agent": "scout", "detached": true}), false, true),
            SubagentStatus::Running
        );
        assert_eq!(
            row_status(&json!({"agent": "scout", "interrupted": true}), false, true),
            SubagentStatus::Canceled
        );
    }

    #[tokio::test]
    async fn a_stopped_follower_restarts_when_followed_again() {
        let dir = temp_dir("burrow-subagent-refollow");
        let missing = dir.join("child.jsonl");
        let (tx, mut rx) = mpsc::unbounded_channel();
        let mut tracker = Tracker::new(tx);
        tracker.follow("call-1", missing.to_str().unwrap(), Some("scout"));
        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        loop {
            if tracker
                .followers
                .get("call-1")
                .is_none_or(|follower| follower.handle.is_finished())
            {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "follower did not stop"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        std::fs::write(
            &missing,
            format!(
                "{}\n",
                child_line("a", None, "RECOVERED", "2026-01-01T00:00:01.000Z")
            ),
        )
        .unwrap();
        tracker.follow("call-1", missing.to_str().unwrap(), Some("scout"));
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        loop {
            match rx.try_recv() {
                Ok(ProviderEvent::Subagent {
                    event: SubagentEvent::Timeline { id, item, .. },
                }) if id == "call-1" && item["text"] == "RECOVERED" => break,
                Ok(_) => {}
                Err(_) => {
                    assert!(
                        tokio::time::Instant::now() < deadline,
                        "restarted follower emitted no timeline"
                    );
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            }
        }
        drop(tracker);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn a_notice_retargets_the_follower_to_the_real_session_file() {
        let dir = temp_dir("burrow-subagent-retarget");
        let missing = dir.join("spawn-missing.jsonl");
        let real = dir.join("real.jsonl");
        std::fs::write(
            &real,
            format!(
                "{}\n",
                child_line("a", None, "FROM REAL", "2026-01-01T00:00:01.000Z")
            ),
        )
        .unwrap();
        let async_dir = dir.join("run.async");
        let (tx, mut rx) = mpsc::unbounded_channel();
        let mut tracker = Tracker::new(tx);
        tracker.on_tool_end(
            "call-1",
            "subagent",
            &json!({"agent": "scout", "task": "Wait"}),
            &json!({"details": {
                "mode": "single",
                "asyncId": "run-1",
                "asyncDir": async_dir.to_string_lossy(),
                "asyncSessionFile": missing.to_string_lossy(),
                "results": []
            }}),
            false,
        );
        while rx.try_recv().is_ok() {}
        let content = format!(
            "Background task completed: **scout**\n\nRetention-managed async directory: {}\n\nSession file: {}",
            async_dir.display(),
            real.display()
        );
        assert!(tracker.on_notice(
            "subagent-notify",
            &json!({
                "agent": "scout",
                "status": "succeeded",
                "asyncToken": async_dir.to_string_lossy(),
                "content": content,
            }),
            "",
            Some("2026-12-30T00:00:02.000Z".into()),
        ));
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        loop {
            match rx.try_recv() {
                Ok(ProviderEvent::Subagent {
                    event: SubagentEvent::Timeline { id, item, .. },
                }) if id == "call-1" && item["text"] == "FROM REAL" => break,
                Ok(_) => {}
                Err(_) => {
                    assert!(
                        tokio::time::Instant::now() < deadline,
                        "retargeted follower emitted no timeline"
                    );
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            }
        }
        assert_eq!(
            tracker.followed.get("call-1"),
            Some(&std::fs::canonicalize(&real).unwrap())
        );
        drop(tracker);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn terminal_notice_stops_a_missing_file_follower_and_dedupes_notices() {
        let dir = temp_dir("burrow-subagent-stop");
        let missing = dir.join("never.jsonl");
        let async_dir = dir.join("run.async");
        let (tx, mut rx) = mpsc::unbounded_channel();
        let mut tracker = Tracker::new(tx);
        tracker.on_tool_end(
            "call-1",
            "subagent",
            &json!({"agent": "scout", "task": "Wait"}),
            &json!({"details": {
                "mode": "single",
                "asyncId": "run-1",
                "asyncDir": async_dir.to_string_lossy(),
                "asyncSessionFile": missing.to_string_lossy(),
                "results": [],
            }}),
            false,
        );
        while rx.try_recv().is_ok() {}
        let details = json!({
            "agent": "scout",
            "status": "succeeded",
            "asyncToken": async_dir.to_string_lossy(),
            "content": "Background task completed: **scout**",
        });
        assert!(tracker.on_notice("subagent-notify", &details, "", None));
        assert!(tracker.on_notice("subagent-notify", &details, "", None));
        let mut upserts = 0;
        while let Ok(ProviderEvent::Subagent { event }) = rx.try_recv() {
            if matches!(event, SubagentEvent::Upsert(_)) {
                upserts += 1;
            }
        }
        assert_eq!(upserts, 1, "duplicate delivery is settled once");
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        loop {
            if tracker
                .followers
                .get("call-1")
                .is_none_or(|follower| follower.handle.is_finished())
            {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "follower did not stop"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        drop(tracker);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
