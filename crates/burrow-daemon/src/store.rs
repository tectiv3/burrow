//! The in-memory directory: projects, workspaces, agents, timelines, and the
//! label catalog (`labels.rs`).
//!
//! Every change bumps the owning collection's `seq` and yields a
//! [`StoreEvent`]. All collections share one `generation`, a UUID per
//! process, so a client cursor from before a restart reads as
//! `generation_changed` and gets a fresh snapshot. With a home directory,
//! every change is also handed to [`Persist`] in order, and timelines load
//! lazily from disk with their epoch and seqs intact.

use std::collections::{BTreeMap, HashMap, VecDeque};

use burrow_protocol::codes::DIRECTORY_TOMBSTONES;
use burrow_protocol::directory::{
    AgentSnapshot, AgentStatus, AgentWorkingCheckout, AttentionReason, Checkout, ProjectDescriptor,
    ProjectKind, ProjectPlacement, StateBucket, SyncCursor, SyncMeta, SyncMode, SyncReason,
    SyncRemoval, WorkspaceDescriptor, WorkspaceKind, WorktreeStat,
};
use burrow_protocol::metrics::AgentMetric;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::archive_lists::Heads;
use crate::clock;
use crate::git::GitFacts;
use crate::ids;
use crate::labels::{LabelChange, Labels};
use crate::persist::{AgentRecord, Loaded, Persist};
use crate::subagents::SubagentsStore;
use crate::timeline::{Row, Timeline};
use burrow_provider::SubagentEvent;

/// One sequenced collection.
#[derive(Debug, Clone)]
pub struct Collection<T> {
    items: BTreeMap<String, Versioned<T>>,
    head_seq: u64,
    tombstones: VecDeque<SyncRemoval>,
    /// Removals with seq up to here were forgotten; older cursors expire.
    horizon: u64,
}

#[derive(Debug, Clone)]
struct Versioned<T> {
    value: T,
    seq: u64,
}

/// How a sequenced read answers a cursor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SyncPlan {
    pub meta: SyncMeta,
    /// In `changes` mode, the cursor: only items with a later seq are sent.
    pub after: Option<u64>,
}

impl<T> Default for Collection<T> {
    fn default() -> Self {
        Self {
            items: BTreeMap::new(),
            head_seq: 0,
            tombstones: VecDeque::new(),
            horizon: 0,
        }
    }
}

impl<T> Collection<T> {
    pub fn head_seq(&self) -> u64 {
        self.head_seq
    }

    pub fn get(&self, id: &str) -> Option<&T> {
        self.items.get(id).map(|item| &item.value)
    }

    pub fn get_mut(&mut self, id: &str) -> Option<&mut T> {
        self.items.get_mut(id).map(|item| &mut item.value)
    }

    /// Items with the seq of their latest change, in id order.
    pub fn iter(&self) -> impl Iterator<Item = (&T, u64)> {
        self.items.values().map(|item| (&item.value, item.seq))
    }

    pub fn len(&self) -> usize {
        self.items.len()
    }

    pub fn is_empty(&self) -> bool {
        self.items.is_empty()
    }

    pub fn upsert(&mut self, id: &str, value: T) -> u64 {
        self.head_seq += 1;
        let seq = self.head_seq;
        self.items.insert(id.to_string(), Versioned { value, seq });
        seq
    }

    /// Re-sequences an item whose derived projection changed.
    pub fn touch(&mut self, id: &str) -> Option<u64> {
        let item = self.items.get_mut(id)?;
        self.head_seq += 1;
        item.seq = self.head_seq;
        Some(item.seq)
    }

    pub fn remove(&mut self, id: &str) -> Option<(T, u64)> {
        let item = self.items.remove(id)?;
        self.head_seq += 1;
        let seq = self.head_seq;
        self.tombstones.push_back(SyncRemoval {
            id: id.to_string(),
            seq,
        });
        while self.tombstones.len() > DIRECTORY_TOMBSTONES {
            if let Some(dropped) = self.tombstones.pop_front() {
                self.horizon = dropped.seq;
            }
        }
        Some((item.value, seq))
    }

    /// Answers a directory-sync cursor (`sync` on a directory read).
    pub fn plan(&self, generation: &str, cursor: &SyncCursor) -> SyncPlan {
        let snapshot = |reason| SyncPlan {
            meta: SyncMeta {
                generation: generation.to_string(),
                head_seq: self.head_seq,
                mode: SyncMode::Snapshot,
                reason: Some(reason),
                removals: Vec::new(),
            },
            after: None,
        };
        let (Some(their_generation), Some(after)) = (&cursor.generation, cursor.after_seq) else {
            return snapshot(SyncReason::NoCursor);
        };
        if their_generation != generation {
            return snapshot(SyncReason::GenerationChanged);
        }
        if after > self.head_seq || after < self.horizon {
            return snapshot(SyncReason::CursorExpired);
        }
        SyncPlan {
            meta: SyncMeta {
                generation: generation.to_string(),
                head_seq: self.head_seq,
                mode: SyncMode::Changes,
                reason: None,
                removals: self
                    .tombstones
                    .iter()
                    .filter(|removal| removal.seq > after)
                    .cloned()
                    .collect(),
            },
            after: Some(after),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProjectRecord {
    pub project_id: String,
    pub project_key: String,
    pub root_path: String,
    pub kind: ProjectKind,
    pub display_name: String,
    pub custom_name: Option<String>,
}

impl ProjectRecord {
    pub fn name(&self) -> &str {
        self.custom_name.as_deref().unwrap_or(&self.display_name)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkspaceRecord {
    pub workspace_id: String,
    pub project_id: String,
    pub cwd: String,
    pub kind: WorkspaceKind,
    pub display_name: String,
    pub title: Option<String>,
    pub pinned_at: Option<String>,
    pub labels: Vec<String>,
    /// The checkout, when the workspace is a git work tree.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub git: Option<GitFacts>,
    /// Uncommitted work against HEAD, last known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worktree_stat: Option<WorktreeStat>,
    /// A background workspace: made so by its creator, and listed only to
    /// clients that ask for them.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub background: bool,
    /// The exact ref a worktree Burrow made was cut from (`baseBranch`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_branch: Option<String>,
    /// When it was archived; an archived workspace is out of the directory.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub archived_at: Option<String>,
    /// What a worktree Burrow made had checked out when it was archived and
    /// its folder removed: `refs/heads/<branch>`, or a commit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub head: Option<String>,
    /// The agents archived along with it, to bring back with it. Absent from
    /// one archived before 0.3.1.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub archived_agents: Option<Vec<String>>,
    /// When it was made. Absent for one made before Burrow kept it: its
    /// first agent's creation stands in.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_at: Option<String>,
    /// Its setup's latest status (`running`, `completed`, `failed`,
    /// `blocked`), absent when it has none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub setup_status: Option<String>,
}

impl WorkspaceRecord {
    /// `ProjectCheckoutLite` for an agent working in `cwd` here.
    pub fn checkout(&self, cwd: &str) -> Checkout {
        match &self.git {
            Some(git) => Checkout {
                cwd: cwd.to_string(),
                is_git: true,
                current_branch: git.branch.clone(),
                remote_url: git.remote_url.clone(),
                worktree_root: Some(git.worktree_root.clone()),
                is_paseo_owned_worktree: git.paseo_owned,
                main_repo_root: git.main_repo_root.clone(),
            },
            None => Checkout::not_git(cwd),
        }
    }

    /// The folder name of a worktree Burrow made (`worktreeSlug`).
    pub fn worktree_slug(&self) -> Option<String> {
        let git = self.git.as_ref().filter(|git| git.paseo_owned)?;
        std::path::Path::new(&git.worktree_root)
            .file_name()
            .map(|name| name.to_string_lossy().into_owned())
    }

    pub fn name(&self) -> &str {
        self.title.as_deref().unwrap_or(&self.display_name)
    }

    /// The branch checked out, as last seen.
    pub fn branch(&self) -> Option<&str> {
        self.git.as_ref()?.branch.as_deref()
    }
}

/// A change, published to every connection after the store applied it.
#[derive(Debug, Clone, PartialEq)]
pub enum StoreEvent {
    Agent {
        seq: u64,
        change: AgentChange,
    },
    Workspace {
        seq: u64,
        change: WorkspaceChange,
    },
    Project {
        seq: u64,
        change: ProjectChange,
    },
    /// A label catalog change, sequenced by the label journal.
    Label {
        seq: u64,
        change: LabelChange,
    },
    Timeline {
        agent_id: String,
        epoch: String,
        row: Row,
    },
    /// The timeline was rebuilt under a new epoch; subscribers refetch it.
    TimelineReplacement {
        agent_id: String,
        epoch: String,
    },
    /// A live `agent_stream` event without a seq: `turn_started`,
    /// `turn_completed`, `thread_started`, `permission_requested`, ...
    Stream {
        agent_id: String,
        event: Value,
        timestamp: String,
    },
    /// A session event for `session.events.set_subscription.request`
    /// subscribers: `kind` is its name (`agent_permission_request`,
    /// `agent_permission_resolved`, `agent_attention_required`, ...) and
    /// `payload` the message payload.
    Session {
        kind: &'static str,
        payload: Value,
    },
    /// The providers snapshot changed (a provider finished loading): the
    /// `providers_snapshot_update` payload in the plain and the compact
    /// encoding, for each socket to pick its own.
    Providers {
        plain: Value,
        compact: Value,
    },
    /// A synced collection changed (`<prefix>.update`), in its own sequence,
    /// published under its owner's lock: an agent's cell, or the store.
    Synced {
        resource: crate::synced::Resource,
        change: crate::synced::Change,
    },
    /// The access directory changed (`access.accounts.changed` observers).
    Access {
        accounts: Vec<burrow_protocol::access::AccountEntry>,
        invitations: Vec<burrow_protocol::access::InvitationSummary>,
    },
}

#[derive(Debug, Clone, PartialEq)]
pub enum AgentChange {
    Upsert {
        agent: Box<AgentSnapshot>,
        project: ProjectPlacement,
        /// The agent is in a background workspace.
        background: bool,
    },
    Remove {
        agent_id: String,
    },
}

#[derive(Debug, Clone, PartialEq)]
pub enum WorkspaceChange {
    Upsert(Box<WorkspaceDescriptor>),
    Remove {
        id: String,
        /// The workspace's project when it has no other workspace left, as a
        /// client that sees background workspaces counts them, and as one
        /// that does not.
        empty_project: Option<Box<ProjectDescriptor>>,
        empty_project_without_background: Option<Box<ProjectDescriptor>>,
        /// The project went with it (`project.remove`); then there is no
        /// `emptyProject`.
        removed_project_id: Option<String>,
    },
    /// A project removed while none of its workspaces was in the directory.
    /// Paseo still pushes a removal, unsequenced, for its first archived
    /// workspace or else the project's own id, so clients drop the project.
    /// `seq` is the collection head, not a new one.
    ProjectGone {
        id: String,
        project_id: String,
    },
}

#[derive(Debug, Clone, PartialEq)]
pub enum ProjectChange {
    Upsert(ProjectDescriptor),
    Remove { project_id: String },
}

#[derive(Debug, Clone)]
pub struct Store {
    pub generation: String,
    /// The daemon's identity, for the project keys of local folders.
    pub server_id: String,
    pub projects: Collection<ProjectRecord>,
    pub workspaces: Collection<WorkspaceRecord>,
    /// Archived workspaces: out of the directory, kept on disk.
    pub archived_workspaces: BTreeMap<String, WorkspaceRecord>,
    /// The active (unarchived) agent directory.
    pub agents: Collection<AgentSnapshot>,
    /// The workspace label catalog (`labels.rs`).
    pub labels: Labels,
    /// Archived agents: out of the active directory, still readable.
    pub archived: BTreeMap<String, AgentSnapshot>,
    /// Provider subagents and their loaded child timelines, grouped by parent.
    pub subagents: SubagentsStore,
    /// Agents with a provider session loaded now; subagent counters are
    /// computed only for these.
    live_agents: std::collections::HashSet<String>,
    /// The archive as clients sync it ([`crate::archive_lists`]).
    pub(crate) heads: Heads,
    /// Provider settings per agent, kept with its record.
    provider_configs: HashMap<String, Value>,
    timelines: HashMap<String, Timeline>,
    persist: Option<Persist>,
}

impl Default for Store {
    fn default() -> Self {
        Self::new()
    }
}

/// Agents saved before Burrow kept a last-reply preview get one from their
/// saved timeline, once, at startup: read from disk and not kept in memory,
/// before any client is connected, and with `updatedAt` left alone. An agent
/// with no reply gets an empty preview, so it is not read again.
fn fill_reply_previews(persist: &Persist, loaded: &mut Loaded) {
    for record in &mut loaded.agents {
        let agent = &record.snapshot;
        if agent.last_reply_preview.is_some() || agent.archived_at.is_some() {
            continue;
        }
        let rows = match persist.load_timeline(&agent.id) {
            Ok(Some((_, rows))) => rows,
            Ok(None) => Vec::new(),
            Err(err) => {
                tracing::warn!(agent_id = agent.id, %err, "unreadable timeline; no reply preview");
                continue;
            }
        };
        let text = crate::agents::reply_text(&rows);
        record.snapshot.last_reply_preview = Some(crate::agents::preview(&text));
        persist.agent(record.clone());
    }
}

impl Store {
    pub fn new() -> Self {
        Self {
            generation: ids::generation(),
            server_id: String::new(),
            projects: Collection::default(),
            workspaces: Collection::default(),
            archived_workspaces: BTreeMap::new(),
            agents: Collection::default(),
            labels: Labels::default(),
            archived: BTreeMap::new(),
            subagents: SubagentsStore::default(),
            live_agents: std::collections::HashSet::new(),
            heads: Heads::default(),
            provider_configs: HashMap::new(),
            timelines: HashMap::new(),
            persist: None,
        }
    }

    /// A store backed by a home directory, with what was saved there.
    ///
    /// Agents come back `closed` (resumable, nothing running) until they are
    /// used again; the agent manager starts their provider lazily.
    pub fn open(persist: Persist, mut loaded: Loaded) -> Self {
        fill_reply_previews(&persist, &mut loaded);
        let mut store = Self::restore(loaded);
        store.persist = Some(persist);
        store
    }

    /// What was saved, held in memory only: changes are not written back.
    pub fn restore(loaded: Loaded) -> Self {
        let mut store = Self::new();
        store.labels = Labels::restore(loaded.labels);
        store.subagents = SubagentsStore::from_documents(loaded.subagents);
        for project in loaded.projects {
            let id = project.project_id.clone();
            store.projects.upsert(&id, project);
        }
        for workspace in loaded.workspaces {
            let id = workspace.workspace_id.clone();
            if workspace.archived_at.is_some() {
                store.archived_workspaces.insert(id, workspace);
            } else {
                store.workspaces.upsert(&id, workspace);
            }
        }
        for record in loaded.agents {
            let AgentRecord {
                mut snapshot,
                provider_config,
                ..
            } = record;
            if let Some(config) = provider_config {
                store.provider_configs.insert(snapshot.id.clone(), config);
            }
            snapshot.subagents = None;
            if snapshot.archived_at.is_some() {
                store.archived.insert(snapshot.id.clone(), snapshot);
                continue;
            }
            if snapshot.status != AgentStatus::Closed {
                snapshot.status = AgentStatus::Closed;
                snapshot.active_turn = None;
            }
            // A permission or question was asked by a CLI that is gone: one
            // a daemon that stopped cleanly let go of it, but one that was
            // killed (out of memory, say) saved it pending. Nothing can
            // answer it now; kept, the agent would read as asking for good,
            // and an answer would find no request.
            snapshot.pending_permissions.clear();
            let id = snapshot.id.clone();
            store.agents.upsert(&id, snapshot);
        }
        store
    }

    pub fn persist(&self) -> Option<&Persist> {
        self.persist.as_ref()
    }

    pub fn provider_config(&self, agent_id: &str) -> Option<&Value> {
        self.provider_configs.get(agent_id)
    }

    pub fn set_provider_config(&mut self, agent_id: &str, config: Value) {
        self.provider_configs.insert(agent_id.to_string(), config);
    }

    /// [`set_provider_config`](Self::set_provider_config), saved with the
    /// agent's record now, its snapshot as it is (nothing is published).
    pub fn save_provider_config(&mut self, agent_id: &str, config: Value) {
        self.set_provider_config(agent_id, config);
        if let Some(agent) = self.agent(agent_id).cloned() {
            self.save_agent(&agent);
        }
    }

    fn save_projects(&self) {
        if let Some(persist) = &self.persist {
            persist.projects(self.projects.iter().map(|(p, _)| p.clone()).collect());
        }
    }

    pub(crate) fn save_workspaces(&self) {
        if let Some(persist) = &self.persist {
            let active = self.workspaces.iter().map(|(w, _)| w.clone());
            let archived = self.archived_workspaces.values().cloned();
            persist.workspaces(active.chain(archived).collect());
        }
    }

    fn save_agent(&self, snapshot: &AgentSnapshot) {
        if let Some(persist) = &self.persist {
            persist.agent(AgentRecord {
                // Live-only tracking does not outlive the process: a stop
                // ends background work and subagent counts, and waiting
                // steers cannot be withdrawn once their session is gone.
                snapshot: AgentSnapshot {
                    background_work: None,
                    waiting_on: None,
                    waiting_steers: None,
                    subagents: None,
                    ..snapshot.clone()
                },
                last_status: None,
                provider_config: self.provider_configs.get(&snapshot.id).cloned(),
            });
        }
    }

    /// Any agent, active or archived.
    pub fn agent(&self, agent_id: &str) -> Option<&AgentSnapshot> {
        self.agents
            .get(agent_id)
            .or_else(|| self.archived.get(agent_id))
    }

    /// Every agent, active ones first.
    pub fn all_agents(&self) -> impl Iterator<Item = &AgentSnapshot> {
        (self.agents.iter().map(|(agent, _)| agent)).chain(self.archived.values())
    }

    /// Any workspace, active or archived.
    pub fn workspace(&self, id: &str) -> Option<&WorkspaceRecord> {
        (self.workspaces.get(id)).or_else(|| self.archived_workspaces.get(id))
    }

    /// Every workspace, active ones first.
    pub fn all_workspaces(&self) -> impl Iterator<Item = &WorkspaceRecord> {
        (self.workspaces.iter().map(|(workspace, _)| workspace))
            .chain(self.archived_workspaces.values())
    }

    fn workspace_of(&self, agent: &AgentSnapshot) -> Option<&WorkspaceRecord> {
        self.workspace(agent.workspace_id.as_deref()?)
    }

    pub fn project_descriptor(&self, project: &ProjectRecord) -> ProjectDescriptor {
        ProjectDescriptor {
            project_id: project.project_id.clone(),
            project_key: project.project_key.clone(),
            project_display_name: project.name().to_string(),
            project_custom_name: project.custom_name.clone(),
            project_custom_icon_revision: None,
            project_root_path: project.root_path.clone(),
            project_kind: project.kind,
            sync_seq: None,
        }
    }

    /// Projects with no workspace (`emptyProjects`). For a client that does
    /// not see background workspaces, as for Paseo, a project with only
    /// those is empty.
    pub fn empty_projects(&self, include_background: bool) -> Vec<ProjectDescriptor> {
        self.projects
            .iter()
            .filter(|(project, _)| {
                !self.workspaces.iter().any(|(workspace, _)| {
                    workspace.project_id == project.project_id
                        && (include_background || !workspace.background)
                })
            })
            .map(|(project, _)| self.project_descriptor(project))
            .collect()
    }

    /// The sync generation a directory read is answered with. Paseo gives a
    /// read that includes background workspaces its own, so a cursor taken
    /// without them never resumes one that has them, or the other way round.
    pub fn generation_for(&self, include_background: bool) -> String {
        background_generation(&self.generation, include_background)
    }

    /// Whether an agent is in a background workspace.
    pub fn in_background(&self, agent: &AgentSnapshot) -> bool {
        self.workspace_of(agent)
            .is_some_and(|workspace| workspace.background)
    }

    /// The label names of the agent's workspace; none when it has none.
    pub fn workspace_labels(&self, agent: &AgentSnapshot) -> Vec<String> {
        (agent.workspace_id.as_deref())
            .and_then(|id| self.workspaces.get(id))
            .map(|workspace| workspace.labels.clone())
            .unwrap_or_default()
    }

    pub fn workspace_descriptor(&self, workspace: &WorkspaceRecord) -> WorkspaceDescriptor {
        let project = self.projects.get(&workspace.project_id);
        let members = || {
            self.agents
                .iter()
                .map(|(agent, _)| agent)
                .filter(|agent| agent.workspace_id.as_deref() == Some(&workspace.workspace_id))
        };
        let status = members()
            .map(agent_bucket)
            .min_by_key(|bucket| bucket_rank(*bucket))
            .unwrap_or(StateBucket::Done);
        let waiting_on = members().filter_map(|agent| agent.waiting_on).sum::<u64>();
        let activity_at = members().map(|agent| agent.updated_at.clone()).max();
        let last_user_message_at = members()
            .filter_map(|agent| agent.last_user_message_at.clone())
            .max();
        let created_at = workspace.created_at.clone().or_else(|| {
            (members().chain(self.archived.values()))
                .filter(|agent| agent.workspace_id.as_deref() == Some(&workspace.workspace_id))
                .map(|agent| agent.created_at.clone())
                .min()
        });
        WorkspaceDescriptor {
            id: workspace.workspace_id.clone(),
            project_id: workspace.project_id.clone(),
            project_display_name: project.map(|p| p.name().to_string()).unwrap_or_default(),
            project_custom_name: project.and_then(|p| p.custom_name.clone()),
            project_custom_icon_revision: None,
            project_root_path: project.map(|p| p.root_path.clone()).unwrap_or_default(),
            workspace_directory: workspace.cwd.clone(),
            worktree_slug: workspace.worktree_slug(),
            project_kind: project.map_or(ProjectKind::NonGit, |p| p.kind),
            workspace_kind: workspace.kind,
            name: workspace.name().to_string(),
            title: workspace.title.clone(),
            pinned_at: workspace.pinned_at.clone(),
            labels: workspace.labels.clone(),
            background: workspace.background,
            archiving_at: None,
            status,
            waiting_on: (waiting_on > 0).then_some(waiting_on),
            status_entered_at: None,
            activity_at,
            created_at,
            last_user_message_at,
            setup_status: workspace.setup_status.clone(),
            diff_stat: None,
            worktree_stat: workspace.git.as_ref().and(workspace.worktree_stat),
            scripts: Vec::new(),
            git_runtime: workspace.git.as_ref().map(|git| {
                serde_json::json!({
                    "currentBranch": git.branch,
                    "remoteUrl": git.remote_url,
                    "isPaseoOwnedWorktree": git.paseo_owned,
                })
            }),
            github_runtime: None,
            project: Some(self.workspace_placement(workspace)),
            sync_seq: None,
        }
    }

    fn workspace_placement(&self, workspace: &WorkspaceRecord) -> ProjectPlacement {
        let project = self.projects.get(&workspace.project_id);
        ProjectPlacement {
            project_key: project.map_or_else(|| workspace.cwd.clone(), |p| p.project_key.clone()),
            project_name: project.map_or_else(|| basename(&workspace.cwd), |p| p.name().into()),
            workspace_name: Some(workspace.name().to_string()),
            checkout: workspace.checkout(&workspace.cwd),
        }
    }

    /// Where an agent sits in the project tree.
    pub fn agent_placement(&self, agent: &AgentSnapshot) -> ProjectPlacement {
        match self.workspace_of(agent) {
            Some(workspace) => ProjectPlacement {
                checkout: workspace.checkout(&agent.cwd),
                ..self.workspace_placement(workspace)
            },
            None => ProjectPlacement {
                project_key: agent.cwd.clone(),
                project_name: basename(&agent.cwd),
                workspace_name: None,
                checkout: Checkout::not_git(&agent.cwd),
            },
        }
    }

    pub fn upsert_project(&mut self, project: ProjectRecord) -> Vec<StoreEvent> {
        let id = project.project_id.clone();
        let descriptor = self.project_descriptor(&project);
        let seq = self.projects.upsert(&id, project);
        self.save_projects();
        self.heads.touch();
        vec![StoreEvent::Project {
            seq,
            change: ProjectChange::Upsert(ProjectDescriptor {
                sync_seq: Some(seq),
                ..descriptor
            }),
        }]
    }

    pub fn upsert_workspace(&mut self, workspace: WorkspaceRecord) -> Vec<StoreEvent> {
        let id = workspace.workspace_id.clone();
        self.workspaces.upsert(&id, workspace);
        self.save_workspaces();
        self.workspace_changed(&id).into_iter().collect()
    }

    /// Applies working checkouts restored off the async threads at startup,
    /// saving changed records without republishing directory events.
    pub fn restore_working_checkouts(
        &mut self,
        updates: Vec<(String, Option<AgentWorkingCheckout>)>,
    ) {
        for (agent_id, checkout) in updates {
            if let Some(agent) = self.agents.get(&agent_id).cloned() {
                if crate::working_checkout::same(agent.working_checkout.as_ref(), checkout.as_ref())
                {
                    continue;
                }
                let mut agent = agent;
                agent.working_checkout = checkout;
                self.save_agent(&agent);
                if let Some(slot) = self.agents.get_mut(&agent_id) {
                    *slot = agent;
                }
            } else if let Some(agent) = self.archived.get(&agent_id).cloned() {
                if crate::working_checkout::same(agent.working_checkout.as_ref(), checkout.as_ref())
                {
                    continue;
                }
                let mut agent = agent;
                agent.working_checkout = checkout;
                self.save_agent(&agent);
                self.archived.insert(agent_id, agent);
            }
        }
    }

    /// Replaces the agent's inferred working checkout and saves its record.
    pub fn set_working_checkout(
        &mut self,
        agent_id: &str,
        checkout: Option<AgentWorkingCheckout>,
    ) -> Vec<StoreEvent> {
        if let Some(agent) = self.agents.get(agent_id).cloned() {
            if crate::working_checkout::same(agent.working_checkout.as_ref(), checkout.as_ref()) {
                return Vec::new();
            }
            let mut agent = agent;
            agent.working_checkout = checkout;
            agent.updated_at = clock::after(&agent.updated_at);
            return self.upsert_agent(agent);
        }
        if let Some(agent) = self.archived.get(agent_id).cloned() {
            if crate::working_checkout::same(agent.working_checkout.as_ref(), checkout.as_ref()) {
                return Vec::new();
            }
            let mut agent = agent;
            agent.working_checkout = checkout;
            agent.updated_at = clock::after(&agent.updated_at);
            self.save_agent(&agent);
            self.archived.insert(agent_id.to_string(), agent);
            self.heads.touch();
        }
        Vec::new()
    }

    /// Records workspace worktree stats, one small persisted record and one
    /// directory event per changed workspace, so clients observe the new
    /// snapshot without rewriting the workspace list.
    pub fn set_workspace_worktree_stats(
        &mut self,
        updates: impl IntoIterator<Item = (String, Option<WorktreeStat>)>,
    ) -> Vec<StoreEvent> {
        let mut changed = Vec::new();
        for (id, stat) in updates {
            let Some(workspace) = self.workspaces.get_mut(&id) else {
                continue;
            };
            if workspace.worktree_stat == stat {
                continue;
            }
            workspace.worktree_stat = stat;
            changed.push((id, stat));
        }
        if changed.is_empty() {
            return Vec::new();
        }
        if let Some(persist) = &self.persist {
            for (id, stat) in &changed {
                persist.workspace_stat(id, *stat);
            }
        }
        changed
            .into_iter()
            .filter_map(|(id, _)| self.workspace_changed(&id))
            .collect()
    }

    /// Records a workspace's latest worktree stat and emits its update.
    pub fn set_workspace_worktree_stat(
        &mut self,
        id: &str,
        stat: Option<WorktreeStat>,
    ) -> Vec<StoreEvent> {
        self.set_workspace_worktree_stats([(id.to_string(), stat)])
    }

    /// Titles a workspace, or with none goes back to its derived name.
    /// Returns whether it is in the directory.
    pub fn set_workspace_title(
        &mut self,
        id: &str,
        title: Option<&str>,
    ) -> (bool, Vec<StoreEvent>) {
        let Some(mut workspace) = self.workspaces.get(id).cloned() else {
            return (false, Vec::new());
        };
        workspace.title = title.map(str::to_string);
        (true, self.upsert_workspace(workspace))
    }

    /// Takes a workspace out of the directory and keeps it as archived. Its
    /// agents are the caller's to archive first. The removal names the
    /// project when no workspace is left in it.
    pub fn archive_workspace(&mut self, id: &str, archived_at: &str) -> Vec<StoreEvent> {
        let Some((mut workspace, seq)) = self.workspaces.remove(id) else {
            return Vec::new();
        };
        let project_id = workspace.project_id.clone();
        workspace.archived_at = Some(archived_at.to_string());
        self.archived_workspaces.insert(id.to_string(), workspace);
        self.save_workspaces();
        self.heads.touch();
        let remaining = |include_background: bool| {
            self.workspaces
                .iter()
                .any(|(w, _)| w.project_id == project_id && (include_background || !w.background))
        };
        let empty = |include_background: bool| {
            (!remaining(include_background))
                .then(|| self.projects.get(&project_id))
                .flatten()
                .map(|project| Box::new(self.project_descriptor(project)))
        };
        vec![StoreEvent::Workspace {
            seq,
            change: WorkspaceChange::Remove {
                id: id.to_string(),
                empty_project: empty(true),
                empty_project_without_background: empty(false),
                removed_project_id: None,
            },
        }]
    }

    /// Puts an archived workspace back in the directory, its checkout as
    /// `git` now is, with the agents that were archived along with it.
    pub fn unarchive_workspace(
        &mut self,
        id: &str,
        git: Option<GitFacts>,
    ) -> Result<Vec<StoreEvent>, String> {
        let workspace = (self.archived_workspaces.get(id))
            .ok_or_else(|| format!("Workspace not archived: {id}"))?;
        if self.projects.get(&workspace.project_id).is_none() {
            return Err(format!("Unknown project: {}", workspace.project_id));
        }
        let back = WorkspaceRecord {
            git,
            archived_at: None,
            head: None,
            archived_agents: None,
            ..workspace.clone()
        };
        // Agents are saved first: a crash before the workspace is saved
        // leaves it archived, to be unarchived again. The other way round it
        // would be back without them. Clients hear of the workspace first.
        let mut agents = Vec::new();
        let along = self.archived_along(workspace);
        // The agents' placement is read from it as they go out.
        if let Some(workspace) = self.archived_workspaces.get_mut(id) {
            workspace.git = back.git.clone();
        }
        for agent_id in along {
            agents.extend(self.unarchive_agent(&agent_id));
        }
        self.archived_workspaces.remove(id);
        self.heads.touch();
        let mut events = self.upsert_workspace(back);
        events.extend(agents);
        Ok(events)
    }

    /// The agents to bring back with a workspace. For one archived before
    /// 0.3.1, which did not list them, those archived in the minute before
    /// it, as Paseo guesses for its own old archives
    /// (`unarchiveWorkspaceAgents`).
    fn archived_along(&self, workspace: &WorkspaceRecord) -> Vec<String> {
        let at = |agent: &AgentSnapshot| agent.archived_at.as_deref().and_then(clock::parse_iso_ms);
        let Some(all) = workspace
            .archived_at
            .as_deref()
            .and_then(clock::parse_iso_ms)
        else {
            return Vec::new();
        };
        let here =
            |agent: &&AgentSnapshot| agent.workspace_id.as_ref() == Some(&workspace.workspace_id);
        let along: Vec<&AgentSnapshot> = match &workspace.archived_agents {
            // One archived again since is meant to stay so.
            Some(ids) => (ids.iter())
                .filter_map(|id| self.archived.get(id))
                .filter(here)
                .filter(|agent| at(agent).is_some_and(|one| one <= all))
                .collect(),
            None => (self.archived.values())
                .filter(here)
                .filter(|agent| at(agent).is_some_and(|one| (0..=60_000).contains(&(all - one))))
                .collect(),
        };
        along.into_iter().map(|agent| agent.id.clone()).collect()
    }

    /// `project.remove`: archives the project's workspaces still in the
    /// directory (their agents are the caller's to archive first) and
    /// forgets the project. Archived workspaces keep their records, project
    /// id included, as in Paseo. Returns the workspaces archived.
    pub fn remove_project(
        &mut self,
        project_id: &str,
        archived_at: &str,
    ) -> (Vec<String>, Vec<StoreEvent>) {
        let ids: Vec<String> = (self.workspaces.iter())
            .filter(|(w, _)| w.project_id == project_id)
            .map(|(w, _)| w.workspace_id.clone())
            .collect();
        let mut events = Vec::new();
        for id in &ids {
            let Some((mut workspace, seq)) = self.workspaces.remove(id) else {
                continue;
            };
            workspace.archived_at = Some(archived_at.to_string());
            self.archived_workspaces.insert(id.clone(), workspace);
            events.push(StoreEvent::Workspace {
                seq,
                change: WorkspaceChange::Remove {
                    id: id.clone(),
                    empty_project: None,
                    empty_project_without_background: None,
                    removed_project_id: Some(project_id.to_string()),
                },
            });
        }
        if !ids.is_empty() {
            self.save_workspaces();
        } else {
            let id = (self.archived_workspaces.values())
                .find(|w| w.project_id == project_id)
                .map_or_else(|| project_id.to_string(), |w| w.workspace_id.clone());
            events.push(StoreEvent::Workspace {
                seq: self.workspaces.head_seq(),
                change: WorkspaceChange::ProjectGone {
                    id,
                    project_id: project_id.to_string(),
                },
            });
        }
        self.heads.touch();
        if let Some((_, seq)) = self.projects.remove(project_id) {
            self.save_projects();
            events.push(StoreEvent::Project {
                seq,
                change: ProjectChange::Remove {
                    project_id: project_id.to_string(),
                },
            });
        }
        (ids, events)
    }

    /// Re-derives a workspace's descriptor after its agents changed.
    pub(crate) fn workspace_changed(&mut self, id: &str) -> Option<StoreEvent> {
        let descriptor = self.workspace_descriptor(self.workspaces.get(id)?);
        let seq = self.workspaces.touch(id)?;
        Some(StoreEvent::Workspace {
            seq,
            change: WorkspaceChange::Upsert(Box::new(WorkspaceDescriptor {
                sync_seq: Some(seq),
                ..descriptor
            })),
        })
    }

    pub fn mark_live(&mut self, agent_id: &str) {
        self.live_agents.insert(agent_id.to_string());
    }

    pub fn mark_not_live(&mut self, agent_id: &str) {
        self.live_agents.remove(agent_id);
    }

    pub fn save_subagents(&self, parent_agent_id: &str) {
        if let Some(persist) = &self.persist
            && let Some(mut document) = self.subagents.document(parent_agent_id)
        {
            // Child timelines are appended to their own files, so a
            // descriptor change never rewrites every child's history.
            document.timelines.clear();
            persist.subagents(&document);
        }
    }

    pub fn stamp_legacy_subagents(&mut self, parent_agent_id: &str) -> bool {
        let now = clock::now_iso();
        let changed = self.subagents.stamp_legacy_terminal(parent_agent_id, &now);
        if changed {
            self.save_subagents(parent_agent_id);
        }
        changed
    }

    pub fn subagent_counts_for(
        &mut self,
        parent_agent_id: &str,
        parent_turn_ended: bool,
    ) -> burrow_protocol::directory::AgentSubagentCounts {
        self.stamp_legacy_subagents(parent_agent_id);
        let cutoff = if parent_turn_ended {
            clock::now_ms() - crate::subagents::PROVIDER_SUBAGENT_TERMINAL_RETENTION_MS
        } else {
            i64::MIN
        };
        let (mut running, mut failed, mut total) = self.subagents.counts(parent_agent_id, cutoff);
        for (child, _) in self.agents.iter() {
            if child.id == parent_agent_id {
                continue;
            }
            if child
                .labels
                .get(crate::agents::PARENT_AGENT_LABEL)
                .map(String::as_str)
                != Some(parent_agent_id)
                || child.archived_at.is_some()
            {
                continue;
            }
            total += 1;
            match child.status {
                AgentStatus::Running => running += 1,
                AgentStatus::Error => failed += 1,
                _ => {}
            }
        }
        burrow_protocol::directory::AgentSubagentCounts {
            running,
            failed,
            total,
        }
    }

    fn snapshot_counts_for(
        &mut self,
        agent: &AgentSnapshot,
    ) -> Option<burrow_protocol::directory::AgentSubagentCounts> {
        if !self.live_agents.contains(&agent.id)
            || agent.archived_at.is_some()
            || agent.status == AgentStatus::Closed
        {
            return None;
        }
        let ended = parent_turn_ended(agent);
        Some(self.subagent_counts_for(&agent.id, ended))
    }

    /// A snapshot with its subagent counters recomputed at read time, so
    /// retention expiry is reflected without waiting for another mutation.
    pub fn agent_with_fresh_counts(&mut self, agent: &AgentSnapshot) -> AgentSnapshot {
        let mut snapshot = agent.clone();
        snapshot.subagents = self.snapshot_counts_for(agent);
        snapshot
    }

    pub fn ensure_subagent_timeline(&mut self, parent_agent_id: &str, id: &str) -> String {
        let created = self.subagents.timeline(parent_agent_id, id).is_none();
        let timeline = self.subagents.ensure_timeline(parent_agent_id, id);
        let epoch = timeline.epoch.clone();
        if created && let Some(persist) = &self.persist {
            persist.subagent_timeline_new(parent_agent_id, id, &epoch);
        }
        epoch
    }

    pub fn clear_subagents(
        &mut self,
        parent_agent_id: &str,
        subagent_ids: Option<&[String]>,
    ) -> Vec<String> {
        let cleared = self.subagents.clear_terminal(parent_agent_id, subagent_ids);
        if !cleared.is_empty() {
            self.save_subagents(parent_agent_id);
            if let Some(persist) = &self.persist {
                for id in &cleared {
                    persist.delete_subagent_timeline(parent_agent_id, id);
                }
            }
        }
        cleared
    }

    /// Recomputes a live agent's `subagents` counters and publishes its
    /// snapshot only when they changed.
    pub fn refresh_agent_counts(&mut self, agent_id: &str) -> Vec<StoreEvent> {
        let Some(parent) = self.agents.get(agent_id).cloned() else {
            return Vec::new();
        };
        let counts = self.snapshot_counts_for(&parent);
        if parent.subagents == counts {
            return Vec::new();
        }
        let mut parent = parent;
        parent.subagents = counts;
        let workspace_id = parent.workspace_id.clone();
        let project = self.agent_placement(&parent);
        let background = self.in_background(&parent);
        self.save_agent(&parent);
        let seq = self.agents.upsert(agent_id, parent.clone());
        self.ensure_timeline(agent_id);
        let mut events = vec![StoreEvent::Agent {
            seq,
            change: AgentChange::Upsert {
                agent: Box::new(parent),
                project,
                background,
            },
        }];
        events.extend(workspace_id.and_then(|id| self.workspace_changed(&id)));
        events
    }

    pub fn refresh_parent_counts(&mut self, parent_agent_id: &str) -> Vec<StoreEvent> {
        self.refresh_agent_counts(parent_agent_id)
    }

    pub fn apply_provider_subagent_event(
        &mut self,
        parent_agent_id: &str,
        event: SubagentEvent,
    ) -> Vec<StoreEvent> {
        let now = clock::now_iso();
        let mut events = Vec::new();
        match event {
            SubagentEvent::Upsert(update) => {
                let had_timeline = self
                    .subagents
                    .timeline(parent_agent_id, &update.id)
                    .is_some();
                let descriptor = self.subagents.upsert(parent_agent_id, update, &now);
                if !had_timeline
                    && let Some(timeline) = self.subagents.timeline(parent_agent_id, &descriptor.id)
                    && let Some(persist) = &self.persist
                {
                    persist.subagent_timeline_new(parent_agent_id, &descriptor.id, &timeline.epoch);
                }
                self.save_subagents(parent_agent_id);
                events.push(StoreEvent::Session {
                    kind: "agent.provider_subagents.update",
                    payload: json!({"kind": "upsert", "subagent": descriptor.payload()}),
                });
                events.extend(self.refresh_parent_counts(parent_agent_id));
            }
            SubagentEvent::Timeline {
                id,
                item,
                timestamp,
            } => {
                let Some(provider) = self.subagents.get(parent_agent_id, &id).map(|d| d.provider)
                else {
                    return events;
                };
                let had_timeline = self.subagents.timeline(parent_agent_id, &id).is_some();
                let Some((row, epoch)) = self.subagents.apply_timeline(
                    parent_agent_id,
                    &provider,
                    &id,
                    item,
                    timestamp,
                    &now,
                ) else {
                    return events;
                };
                if let Some(persist) = &self.persist {
                    if !had_timeline {
                        persist.subagent_timeline_new(parent_agent_id, &id, &epoch);
                    }
                    persist.subagent_timeline_rows(parent_agent_id, &id, vec![row.clone()]);
                }
                if crate::subagents::legacy_turn_speed_visible(&row.item) {
                    events.push(StoreEvent::Session {
                        kind: "agent.provider_subagents.update",
                        payload: json!({
                            "kind": "timeline",
                            "parentAgentId": parent_agent_id,
                            "subagentId": id,
                            "provider": provider,
                            "item": row.item,
                            "timestamp": row.timestamp,
                            "seq": row.seq,
                            "epoch": epoch,
                        }),
                    });
                }
            }
            SubagentEvent::Remove { id } => {
                if let Some(removed) = self.subagents.remove(parent_agent_id, &id) {
                    self.save_subagents(parent_agent_id);
                    if let Some(persist) = &self.persist {
                        persist.delete_subagent_timeline(parent_agent_id, &removed.id);
                    }
                    events.push(StoreEvent::Session {
                        kind: "agent.provider_subagents.update",
                        payload: json!({
                            "kind": "remove",
                            "parentAgentId": parent_agent_id,
                            "subagentId": removed.id,
                        }),
                    });
                    events.extend(self.refresh_parent_counts(parent_agent_id));
                }
            }
        }
        events
    }

    pub fn upsert_agent(&mut self, mut agent: AgentSnapshot) -> Vec<StoreEvent> {
        let id = agent.id.clone();
        let old_parent = self
            .agents
            .get(&id)
            .and_then(|a| a.labels.get(crate::agents::PARENT_AGENT_LABEL).cloned());
        let new_parent = agent.labels.get(crate::agents::PARENT_AGENT_LABEL).cloned();
        agent.subagents = self.snapshot_counts_for(&agent);
        let workspace_id = agent.workspace_id.clone();
        let project = self.agent_placement(&agent);
        let background = self.in_background(&agent);
        if self.archived.remove(&id).is_some() {
            self.heads.touch();
        }
        self.touch_archive_of(&agent);
        self.save_agent(&agent);
        let seq = self.agents.upsert(&id, agent.clone());
        self.ensure_timeline(&id);
        let mut events = vec![StoreEvent::Agent {
            seq,
            change: AgentChange::Upsert {
                agent: Box::new(agent),
                project,
                background,
            },
        }];
        events.extend(workspace_id.and_then(|id| self.workspace_changed(&id)));
        for parent in [old_parent, new_parent].into_iter().flatten() {
            if parent != id {
                events.extend(self.refresh_parent_counts(&parent));
            }
        }
        events
    }

    /// An archived workspace lists its agents, one that a message brought
    /// back on its own among them.
    fn touch_archive_of(&mut self, agent: &AgentSnapshot) {
        let shown = |a: &AgentSnapshot| {
            (
                a.title.clone(),
                a.provider.clone(),
                a.last_user_message_at.clone(),
            )
        };
        // At work it is written many times a second, with nothing there new.
        let same = (self.agents.get(&agent.id)).is_some_and(|was| shown(was) == shown(agent));
        let workspace = agent.workspace_id.as_deref().unwrap_or_default();
        if !same && self.archived_workspaces.contains_key(workspace) {
            self.heads.touch();
        }
    }

    /// Takes an agent out of the active directory.
    pub fn remove_agent(&mut self, agent_id: &str) -> Vec<StoreEvent> {
        let Some((agent, seq)) = self.agents.remove(agent_id) else {
            return Vec::new();
        };
        self.touch_archive_of(&agent);
        let parent = agent
            .labels
            .get(crate::agents::PARENT_AGENT_LABEL)
            .cloned()
            .filter(|parent| parent != agent_id);
        let mut events = vec![StoreEvent::Agent {
            seq,
            change: AgentChange::Remove {
                agent_id: agent_id.to_string(),
            },
        }];
        events.extend(
            agent
                .workspace_id
                .and_then(|id| self.workspace_changed(&id)),
        );
        if let Some(parent) = parent {
            events.extend(self.refresh_parent_counts(&parent));
        }
        events
    }

    /// Moves an agent to the archive; it stays readable by id.
    pub fn archive_agent(&mut self, agent_id: &str, archived_at: &str) -> Vec<StoreEvent> {
        let Some(mut agent) = self.agents.get(agent_id).cloned() else {
            return Vec::new();
        };
        agent.archived_at = Some(archived_at.to_string());
        agent.updated_at = archived_at.to_string();
        agent.requires_attention = false;
        agent.attention_reason = None;
        agent.attention_timestamp = None;
        agent.active_turn = None;
        agent.background_work = None;
        agent.waiting_on = None;
        agent.waiting_steers = None;
        agent.subagents = None;
        self.live_agents.remove(agent_id);
        if agent.status == AgentStatus::Running || agent.status == AgentStatus::Initializing {
            agent.status = AgentStatus::Closed;
        }
        let events = self.remove_agent(agent_id);
        self.save_agent(&agent);
        self.archived.insert(agent_id.to_string(), agent);
        self.heads.touch();
        events
    }

    /// Puts an archived agent back in the directory, closed.
    pub fn unarchive_agent(&mut self, agent_id: &str) -> Vec<StoreEvent> {
        let Some(mut agent) = self.archived.get(agent_id).cloned() else {
            return Vec::new();
        };
        agent.archived_at = None;
        agent.status = AgentStatus::Closed;
        agent.updated_at = clock::after(&agent.updated_at);
        self.upsert_agent(agent)
    }

    /// Forgets an agent, active or archived, with its timeline and its
    /// files. Returns whether it was there, and the directory events.
    pub fn delete_agent(&mut self, agent_id: &str) -> (bool, Vec<StoreEvent>) {
        let archived = self.archived.remove(agent_id).is_some();
        let events = self.remove_agent(agent_id);
        let found = archived || !events.is_empty();
        if found {
            self.heads.touch();
            self.timelines.remove(agent_id);
            self.provider_configs.remove(agent_id);
            self.live_agents.remove(agent_id);
            self.subagents.delete_parent(agent_id);
            if let Some(persist) = &self.persist {
                persist.delete_agent(agent_id);
                persist.delete_subagents(agent_id);
            }
        }
        (found, events)
    }

    /// Saves an agent that is already archived (an imported one). It goes
    /// straight to the archive, so no directory event is published.
    pub fn insert_archived_agent(&mut self, mut agent: AgentSnapshot) {
        let id = agent.id.clone();
        agent.subagents = None;
        self.save_agent(&agent);
        self.archived.insert(id.clone(), agent);
        self.heads.touch();
        self.ensure_timeline(&id);
    }

    pub fn timeline(&self, agent_id: &str) -> Option<&Timeline> {
        self.timelines.get(agent_id)
    }

    /// Makes an agent's timeline resident: read from disk, or started empty.
    /// One that cannot be read is started empty too, its file kept aside.
    pub fn ensure_timeline(&mut self, agent_id: &str) -> Option<&Timeline> {
        self.agent(agent_id)?;
        if !self.timelines.contains_key(agent_id) {
            let loaded = match &self.persist {
                Some(persist) => persist.load_timeline(agent_id).unwrap_or_else(|err| {
                    tracing::warn!(
                        agent_id, %err,
                        "unreadable timeline; keeping it aside and starting a new epoch"
                    );
                    None
                }),
                None => None,
            };
            let timeline = match loaded {
                Some((epoch, rows)) => Timeline::restore(epoch, rows),
                None => {
                    let timeline = Timeline::new();
                    if let Some(persist) = &self.persist {
                        persist.new_timeline(agent_id, &timeline.epoch);
                    }
                    timeline
                }
            };
            self.timelines.insert(agent_id.to_string(), timeline);
        }
        self.timelines.get(agent_id)
    }

    pub fn append_timeline(
        &mut self,
        agent_id: &str,
        item: Value,
        turn_id: Option<String>,
        timestamp: String,
    ) -> Option<StoreEvent> {
        let provider = self.agent(agent_id)?.provider.clone();
        self.append_timeline_of(agent_id, &provider, item, turn_id, timestamp)
    }

    /// [`append_timeline`](Self::append_timeline), the row written by
    /// `provider`: a provider switch's marker is the new provider's.
    pub fn append_timeline_of(
        &mut self,
        agent_id: &str,
        provider: &str,
        item: Value,
        turn_id: Option<String>,
        timestamp: String,
    ) -> Option<StoreEvent> {
        self.ensure_timeline(agent_id)?;
        let timeline = self.timelines.get_mut(agent_id)?;
        let row = timeline.append(provider, item, turn_id, timestamp);
        if let Some(persist) = &self.persist {
            persist.rows(agent_id, vec![row.clone()]);
        }
        Some(StoreEvent::Timeline {
            agent_id: agent_id.to_string(),
            epoch: timeline.epoch.clone(),
            row,
        })
    }

    /// Amends a turn-end undelivered row once a late bridge event redeems
    /// it, bumping the timeline epoch so clients reload the corrected row
    /// rather than keeping the false undelivered entry.
    pub fn amend_undelivered_row(&mut self, agent_id: &str, seq: u64) -> Option<StoreEvent> {
        let timeline = self.timelines.get_mut(agent_id)?;
        timeline.clear_undelivered(seq)?;
        let epoch = ids::generation();
        timeline.set_epoch(epoch.clone());
        let rows = timeline.rows().to_vec();
        if let Some(persist) = &self.persist {
            persist.replace_timeline(agent_id, &epoch, rows);
        }
        Some(StoreEvent::TimelineReplacement {
            agent_id: agent_id.to_string(),
            epoch,
        })
    }

    /// Stamps completed-turn metrics onto the turn's footer row and persists it.
    pub fn stamp_turn_metrics(
        &mut self,
        agent_id: &str,
        turn_id: Option<&str>,
        metrics: &[AgentMetric],
    ) -> Option<Row> {
        let timeline = self.timelines.get_mut(agent_id)?;
        let epoch = timeline.epoch.clone();
        let seq = timeline.stamp_turn_metrics(turn_id, metrics)?;
        let row = timeline.rows().iter().find(|row| row.seq == seq)?.clone();
        if let Some(persist) = &self.persist {
            persist.stamp_row(agent_id, &epoch, seq, metrics.to_vec());
        }
        Some(row)
    }

    /// `fetch_agent_request` lookup: a full id, a unique id prefix, or an
    /// exact title, among active agents first, then archived ones. A key
    /// shaped like a whole agent id names only that agent: when no agent has
    /// it, nothing matches, as in Paseo (`resolveAgentIdentifier`), rather
    /// than a prefix or a title.
    pub fn find_agent(&self, key: &str) -> Option<&AgentSnapshot> {
        let key = key.trim();
        if key.is_empty() {
            return None;
        }
        if let Some(agent) = self.agent(key) {
            return Some(agent);
        }
        if is_full_agent_id(key) {
            return None;
        }
        let mut by_prefix = self.all_agents().filter(|agent| agent.id.starts_with(key));
        if let (Some(agent), None) = (by_prefix.next(), by_prefix.next()) {
            return Some(agent);
        }
        self.all_agents()
            .find(|agent| agent.title.as_deref() == Some(key))
    }
}

/// Whether `key` has the shape of a whole agent id, Paseo's
/// `FULL_AGENT_ID_PATTERN`: hex in groups of 8-4-4-4-12, either case.
pub fn is_full_agent_id(key: &str) -> bool {
    let groups: Vec<&str> = key.split('-').collect();
    groups.len() == 5
        && groups
            .iter()
            .zip([8, 4, 4, 4, 12])
            .all(|(group, len)| group.len() == len && group.bytes().all(|b| b.is_ascii_hexdigit()))
}

/// `deriveAgentStateBucket`.
pub fn agent_bucket(agent: &AgentSnapshot) -> StateBucket {
    let reason = agent.attention_reason;
    if !agent.pending_permissions.is_empty() || reason == Some(AttentionReason::Permission) {
        StateBucket::NeedsInput
    } else if agent.status == AgentStatus::Error || reason == Some(AttentionReason::Error) {
        StateBucket::Failed
    } else if agent.status == AgentStatus::Running {
        StateBucket::Running
    } else if agent.waiting() {
        StateBucket::Waiting
    } else if agent.requires_attention {
        StateBucket::Attention
    } else {
        StateBucket::Done
    }
}

fn bucket_rank(bucket: StateBucket) -> u8 {
    match bucket {
        StateBucket::NeedsInput => 0,
        StateBucket::Failed => 1,
        StateBucket::Running => 2,
        StateBucket::Waiting => 3,
        StateBucket::Attention => 4,
        StateBucket::Done => 5,
    }
}

/// `generationFor` in Paseo's directory sync: the plain generation, or with
/// `:background` for reads and pushes that include background workspaces.
pub fn background_generation(generation: &str, include_background: bool) -> String {
    if include_background {
        format!("{generation}:background")
    } else {
        generation.to_string()
    }
}

fn parent_turn_ended(parent: &AgentSnapshot) -> bool {
    parent.active_turn.is_none()
        && !matches!(
            parent.status,
            AgentStatus::Running | AgentStatus::Initializing
        )
}

fn basename(path: &str) -> String {
    path.trim_end_matches(['/', '\\'])
        .rsplit(['/', '\\'])
        .next()
        .unwrap_or(path)
        .to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cursor(generation: &str, after: u64) -> SyncCursor {
        SyncCursor {
            generation: Some(generation.into()),
            after_seq: Some(after),
        }
    }

    #[test]
    fn sync_plans_match_paseo_modes() {
        let mut items: Collection<u32> = Collection::default();
        for n in 0..5 {
            items.upsert(&format!("i{n}"), n);
        }
        items.remove("i0");
        let head = items.head_seq();
        assert_eq!(head, 6);

        let none = items.plan("g", &SyncCursor::default());
        assert_eq!(none.meta.reason, Some(SyncReason::NoCursor));
        let current = items.plan("g", &cursor("g", head));
        assert_eq!(current.meta.mode, SyncMode::Changes);
        assert!(current.meta.removals.is_empty());
        let behind = items.plan("g", &cursor("g", 4));
        assert_eq!(behind.after, Some(4));
        assert_eq!(behind.meta.removals.len(), 1);
        let restarted = items.plan("g", &cursor("other", 1));
        assert_eq!(restarted.meta.reason, Some(SyncReason::GenerationChanged));
        let future = items.plan("g", &cursor("g", head + 1000));
        assert_eq!(future.meta.reason, Some(SyncReason::CursorExpired));
    }

    fn project(id: &str) -> ProjectRecord {
        ProjectRecord {
            project_id: id.into(),
            project_key: format!("host:srv:/{id}"),
            root_path: format!("/{id}"),
            kind: ProjectKind::NonGit,
            display_name: id.into(),
            custom_name: None,
        }
    }

    fn workspace(id: &str, project_id: &str) -> WorkspaceRecord {
        WorkspaceRecord {
            workspace_id: id.into(),
            project_id: project_id.into(),
            cwd: format!("/{project_id}"),
            kind: WorkspaceKind::Directory,
            display_name: id.into(),
            title: None,
            pinned_at: None,
            labels: Vec::new(),
            git: None,
            worktree_stat: None,
            background: false,
            base_branch: None,
            archived_at: None,
            head: None,
            archived_agents: None,
            created_at: None,
            setup_status: None,
        }
    }

    #[test]
    fn removed_projects_push_sequenced_and_unsequenced_removals() {
        use crate::subscriptions::{Subscription, Subscriptions};
        let mut store = Store::new();
        store.upsert_project(project("p1"));
        store.upsert_project(project("p2"));
        store.upsert_workspace(workspace("w1", "p1"));
        let mut subs = Subscriptions::default();
        subs.open(Subscription::Workspaces {
            project_id: None,
            from_seq: store.workspaces.head_seq(),
            sync: true,
            background: false,
        });

        // An active workspace leaves sequenced, naming the project.
        let (removed, events) = store.remove_project("p1", "2026-10-20T00:00:00Z");
        assert_eq!(removed, ["w1"]);
        let frames: Vec<Value> = (events.iter())
            .flat_map(|e| subs.route(e, &store.generation))
            .collect();
        let payload = &frames[0]["message"]["payload"];
        assert_eq!(payload["removedProjectId"], "p1");
        assert!(payload["seq"].is_u64());
        assert!(payload.get("emptyProject").is_none());
        assert!(store.archived_workspaces["w1"].archived_at.is_some());
        assert!(store.projects.get("p1").is_none());

        // An empty one is named by its own id, unsequenced, and reaches a
        // subscription opened at the current head.
        let (removed, events) = store.remove_project("p2", "2026-10-20T00:00:00Z");
        assert!(removed.is_empty());
        let frames: Vec<Value> = (events.iter())
            .flat_map(|e| subs.route(e, &store.generation))
            .collect();
        assert_eq!(frames.len(), 1, "{frames:#?}");
        let payload = &frames[0]["message"]["payload"];
        assert_eq!(payload["id"], "p2");
        assert_eq!(payload["removedProjectId"], "p2");
        assert!(payload.get("seq").is_none());
        assert!(store.projects.is_empty());
    }

    fn tracked_agent(id: &str) -> AgentSnapshot {
        use burrow_protocol::directory::{AgentSubagentCounts, BackgroundWork, WaitingSteer};
        let mut agent = crate::seed::agent(id, "/tmp/x", None, id);
        agent.background_work = Some(BackgroundWork {
            count: 1,
            ..BackgroundWork::default()
        });
        agent.waiting_on = Some(1);
        agent.waiting_steers = Some(vec![WaitingSteer {
            message_id: "m1".into(),
            text: "steer".into(),
            attachments: None,
            sent_at: "2026-01-01T00:00:00Z".into(),
        }]);
        agent.subagents = Some(AgentSubagentCounts {
            running: 1,
            failed: 0,
            total: 1,
        });
        agent
    }

    #[test]
    fn archived_agents_drop_live_only_tracking() {
        let mut store = Store::new();
        store.upsert_agent(tracked_agent("a1"));
        store.archive_agent("a1", "2026-01-01T00:00:00Z");
        let archived = store.archived.get("a1").expect("archived");
        assert!(archived.background_work.is_none());
        assert!(archived.waiting_on.is_none());
        assert!(archived.waiting_steers.is_none());
        assert!(archived.subagents.is_none());
    }

    #[test]
    fn saved_agents_drop_live_only_tracking() {
        let home =
            std::env::temp_dir().join(format!("burrow-store-save-{}", crate::ids::agent_id()));
        let (persist, writer, loaded) = Persist::open(&home).unwrap();
        let mut store = Store::open(persist, loaded);
        store.upsert_agent(tracked_agent("a1"));
        writer.close().unwrap();
        let saved: Value =
            serde_json::from_str(&std::fs::read_to_string(home.join("agents/a1.json")).unwrap())
                .unwrap();
        for key in ["backgroundWork", "waitingOn", "waitingSteers", "subagents"] {
            assert!(saved.get(key).is_none(), "{key}");
        }
        std::fs::remove_dir_all(&home).unwrap();
    }

    #[test]
    fn workspace_worktree_stat_updates_emit_upserts_and_skip_unchanged() {
        let mut store = Store::new();
        let mut first = workspace("w1", "p1");
        first.git = Some(GitFacts {
            worktree_root: "/p1".into(),
            branch: Some("main".into()),
            remote_url: None,
            main_repo_root: None,
            paseo_owned: false,
        });
        let mut second = workspace("w2", "p1");
        second.git = Some(GitFacts {
            worktree_root: "/p1".into(),
            branch: Some("other".into()),
            remote_url: None,
            main_repo_root: None,
            paseo_owned: false,
        });
        store.upsert_workspace(first);
        store.upsert_workspace(second);
        let before = store.workspaces.head_seq();
        let events = store.set_workspace_worktree_stats([
            (
                "w1".into(),
                Some(WorktreeStat {
                    additions: 2,
                    deletions: 1,
                }),
            ),
            (
                "w2".into(),
                Some(WorktreeStat {
                    additions: 1,
                    deletions: 0,
                }),
            ),
        ]);
        assert_eq!(events.len(), 2);
        assert_eq!(store.workspaces.head_seq(), before + 2);
        for event in &events {
            let StoreEvent::Workspace {
                seq,
                change: WorkspaceChange::Upsert(descriptor),
            } = event
            else {
                panic!("expected workspace upsert: {event:?}");
            };
            assert_eq!(descriptor.sync_seq, Some(*seq));
            assert!(descriptor.worktree_stat.is_some());
        }
        let same = store.set_workspace_worktree_stat(
            "w1",
            Some(WorktreeStat {
                additions: 2,
                deletions: 1,
            }),
        );
        assert!(same.is_empty());
        let single = store.set_workspace_worktree_stat(
            "w1",
            Some(WorktreeStat {
                additions: 3,
                deletions: 0,
            }),
        );
        assert_eq!(single.len(), 1);
    }

    #[test]
    fn workspace_worktree_stats_persist_without_rewriting_the_workspace_list() {
        let home =
            std::env::temp_dir().join(format!("burrow-store-stat-{}", crate::ids::agent_id()));
        std::fs::create_dir_all(&home).unwrap();
        let (persist, writer, loaded) = crate::persist::Persist::open(&home).unwrap();
        let mut store = Store::open(persist, loaded);
        store.upsert_project(project("p1"));
        store.upsert_workspace(workspace("w1", "p1"));
        store.persist().unwrap().flush().unwrap();
        let list_before = std::fs::read(home.join("workspaces.json")).unwrap();

        let stat = WorktreeStat {
            additions: 2,
            deletions: 1,
        };
        assert_eq!(store.set_workspace_worktree_stat("w1", Some(stat)).len(), 1);
        store.persist().unwrap().flush().unwrap();
        assert_eq!(
            std::fs::read(home.join("workspaces.json")).unwrap(),
            list_before
        );
        assert!(home.join("workspace-stats").join("w1.json").exists());
        drop(store);
        writer.close().unwrap();

        let (persist, writer, loaded) = crate::persist::Persist::open(&home).unwrap();
        assert_eq!(loaded.workspaces[0].worktree_stat, Some(stat));
        let mut store = Store::open(persist, loaded);
        assert!(store.set_workspace_worktree_stat("w1", None).len() == 1);
        store.persist().unwrap().flush().unwrap();
        drop(store);
        writer.close().unwrap();

        let (persist, writer, loaded) = crate::persist::Persist::open(&home).unwrap();
        assert_eq!(loaded.workspaces[0].worktree_stat, None);
        drop(persist);
        writer.close().unwrap();
        std::fs::remove_dir_all(&home).unwrap();
    }

    #[test]
    fn basename_handles_both_separators() {
        assert_eq!(basename("/tmp/demo/"), "demo");
        assert_eq!(basename(r"C:\work\demo"), "demo");
    }
}
