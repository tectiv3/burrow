//! Provider subagents: their stored descriptors, child timelines, retention
//! and the wire handlers that read and mutate them.
//!
//! Persistence is one document per parent under
//! `$BURROW_HOME/subagents/<parentAgentId>.json`; each child's timeline is
//! an append-only file under
//! `$BURROW_HOME/subagents/timelines/<parentAgentId>/<childId>.jsonl`.
//! Clearing or removing a row deletes both its descriptor and its timeline.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use burrow_protocol::envelope::session;
use burrow_protocol::subagents::{
    ArchiveRequest, ArchiveResponse, ArchivedSubagent, CONTROL_REQUEST, CONTROL_RESPONSE,
    ClearRequest, ClearResponse, ListRequest, ListResponse,
    PROVIDER_SUBAGENT_CONTROL_REFUSAL_CODES, ProviderSubagentAction, ProviderSubagentControlCode,
    ProviderSubagentControlRequest, ProviderSubagentControlResponse, ProviderSubagentDescriptor,
    ProviderSubagentStatus, TimelineRequest, TimelineResponse, TimelineRow,
};
use burrow_protocol::timeline::Direction;
use burrow_provider::{
    Sticky, SubagentControlAction, SubagentControlEntry, SubagentControlOutcome, SubagentEvent,
    SubagentStatus, SubagentUpsert,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tracing::debug;

use crate::agent_requests::Late;
use crate::clock;
use crate::daemon::Daemon;
use crate::store::StoreEvent;
use crate::timeline::{Row, Timeline};

/// How long a terminal provider row stays in list responses after the
/// daemon first observed it terminal.
pub const PROVIDER_SUBAGENT_TERMINAL_RETENTION_MS: i64 = 5 * 60 * 1000;

/// How long a list or timeline read waits for the live control channel to
/// answer a capability refresh before falling back to the stored offer.
const LIVE_CONTROL_REFRESH_TIMEOUT: Duration = Duration::from_secs(2);

pub const KINDS: &[&str] = &[
    "agent.provider_subagents.list.request",
    "agent.provider_subagents.clear.request",
    "agent.provider_subagents.archive.request",
    "agent.provider_subagents.timeline.get.request",
    CONTROL_REQUEST,
];

/// A stored provider-subagent row. `terminal_at`, `terminal_observed_at`
/// and `control_id` are internal and never cross the wire.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Descriptor {
    pub id: String,
    pub parent_agent_id: String,
    #[serde(default)]
    pub parent_subagent_id: Option<String>,
    pub provider: String,
    #[serde(default)]
    pub title: Option<String>,
    #[serde(default)]
    pub description: Option<String>,
    pub status: ProviderSubagentStatus,
    pub created_at: String,
    pub updated_at: String,
    #[serde(default)]
    pub terminal_at: Option<String>,
    #[serde(default)]
    pub terminal_observed_at: Option<String>,
    #[serde(default)]
    pub tool_call_id: Option<String>,
    #[serde(default)]
    pub cwd: Option<String>,
    #[serde(default)]
    pub subtitle: Option<String>,
    #[serde(default)]
    pub control_id: Option<String>,
    #[serde(default)]
    pub capabilities: Option<Vec<String>>,
    #[serde(default)]
    pub control_channel: bool,
    #[serde(default)]
    pub archived_at: Option<String>,
}

impl Descriptor {
    /// The descriptor as the wire carries it. `capabilities` is always
    /// emitted, empty until a live control listing supplied them.
    pub fn payload(&self) -> ProviderSubagentDescriptor {
        ProviderSubagentDescriptor {
            id: self.id.clone(),
            parent_agent_id: self.parent_agent_id.clone(),
            parent_subagent_id: self.parent_subagent_id.clone(),
            provider: self.provider.clone(),
            title: self.title.clone(),
            description: self.description.clone(),
            status: self.status,
            created_at: self.created_at.clone(),
            updated_at: self.updated_at.clone(),
            tool_call_id: self.tool_call_id.clone(),
            cwd: self.cwd.clone(),
            subtitle: self.subtitle.clone(),
            capabilities: self.capabilities.clone().unwrap_or_default(),
            control_channel: self.control_channel,
            archived_at: self.archived_at.clone(),
        }
    }

    fn within_retention(&self, cutoff_ms: i64) -> bool {
        if self.archived_at.is_some() {
            return true;
        }
        if !self.status.is_terminal() {
            return true;
        }
        let Some(observed) = self.terminal_observed_at.as_deref() else {
            return true;
        };
        let Some(ms) = clock::parse_iso_ms(observed) else {
            return true;
        };
        ms > cutoff_ms
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PersistedTimeline {
    pub(crate) epoch: String,
    pub(crate) rows: Vec<Row>,
}

/// One parent's stored document. `format` is checked so a future layout is
/// not read as this one.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ParentDocument {
    #[serde(default = "format_version")]
    pub format: u32,
    #[serde(default)]
    pub parent_agent_id: String,
    #[serde(default)]
    pub subagents: Vec<Descriptor>,
    #[serde(default)]
    pub timelines: HashMap<String, PersistedTimeline>,
}

fn format_version() -> u32 {
    1
}

#[derive(Debug, Clone, Default)]
pub struct ParentState {
    pub descriptors: Vec<Descriptor>,
    pub timelines: HashMap<String, Timeline>,
}

#[derive(Debug, Clone, Default)]
pub struct SubagentsStore {
    parents: HashMap<String, ParentState>,
}

#[derive(Debug, Clone, Default)]
pub struct ArchiveOutcome {
    pub archived: Vec<(String, String)>,
    pub skipped: Vec<String>,
    pub events: Vec<Descriptor>,
}

impl SubagentsStore {
    pub fn from_documents(documents: Vec<ParentDocument>) -> Self {
        let mut store = Self::default();
        for doc in documents {
            if doc.format != 1 {
                tracing::warn!(
                    parent = %doc.parent_agent_id,
                    format = doc.format,
                    "ignoring a provider-subagent document of an unknown format"
                );
                continue;
            }
            let timelines = doc
                .timelines
                .into_iter()
                .map(|(id, t)| (id, Timeline::restore(t.epoch, t.rows)))
                .collect();
            store.parents.insert(
                doc.parent_agent_id,
                ParentState {
                    descriptors: doc.subagents,
                    timelines,
                },
            );
        }
        store
    }

    pub fn document(&self, parent_agent_id: &str) -> Option<ParentDocument> {
        let parent = self.parents.get(parent_agent_id)?;
        let timelines = parent
            .timelines
            .iter()
            .map(|(id, timeline)| {
                (
                    id.clone(),
                    PersistedTimeline {
                        epoch: timeline.epoch.clone(),
                        rows: timeline.rows().to_vec(),
                    },
                )
            })
            .collect();
        Some(ParentDocument {
            format: 1,
            parent_agent_id: parent_agent_id.to_string(),
            subagents: parent.descriptors.clone(),
            timelines,
        })
    }

    pub fn has(&self, parent_agent_id: &str) -> bool {
        self.parents
            .get(parent_agent_id)
            .is_some_and(|p| !p.descriptors.is_empty() || !p.timelines.is_empty())
    }

    fn parent_mut(&mut self, parent_agent_id: &str) -> &mut ParentState {
        self.parents.entry(parent_agent_id.to_string()).or_default()
    }

    pub fn delete_parent(&mut self, parent_agent_id: &str) -> bool {
        self.parents.remove(parent_agent_id).is_some()
    }

    fn find(&self, parent_agent_id: &str, id: &str) -> Option<&Descriptor> {
        self.parents
            .get(parent_agent_id)?
            .descriptors
            .iter()
            .find(|d| d.id == id)
    }

    pub fn get(&self, parent_agent_id: &str, id: &str) -> Option<Descriptor> {
        self.find(parent_agent_id, id).cloned()
    }

    /// Stamps terminal rows saved before `terminalObservedAt` existed so
    /// their retention starts when the daemon first reads them.
    pub fn stamp_legacy_terminal(&mut self, parent_agent_id: &str, now: &str) -> bool {
        let Some(parent) = self.parents.get_mut(parent_agent_id) else {
            return false;
        };
        let mut changed = false;
        for descriptor in &mut parent.descriptors {
            if descriptor.status.is_terminal()
                && descriptor.terminal_observed_at.is_none()
                && descriptor.archived_at.is_none()
            {
                descriptor.terminal_observed_at = Some(now.to_string());
                changed = true;
            }
        }
        changed
    }

    pub fn upsert(
        &mut self,
        parent_agent_id: &str,
        update: SubagentUpsert,
        now: &str,
    ) -> Descriptor {
        let status = update.status.map(to_protocol_status);
        let provider = if update.provider.trim().is_empty() {
            "pi".to_string()
        } else {
            update.provider.clone()
        };
        let parent = self.parent_mut(parent_agent_id);
        let existing = parent.descriptors.iter().position(|d| d.id == update.id);
        let previous = existing.map(|at| parent.descriptors[at].clone());
        let descriptor = resolve_upsert(
            parent_agent_id,
            &provider,
            update,
            previous.as_ref(),
            status,
            now,
        );
        match existing {
            Some(at) => parent.descriptors[at] = descriptor.clone(),
            None => parent.descriptors.push(descriptor.clone()),
        }
        parent
            .timelines
            .entry(descriptor.id.clone())
            .or_insert_with(Timeline::new);
        descriptor
    }

    pub fn apply_timeline(
        &mut self,
        parent_agent_id: &str,
        provider: &str,
        id: &str,
        item: Value,
        timestamp: Option<String>,
        now: &str,
    ) -> Option<(Row, String)> {
        let parent = self.parents.get_mut(parent_agent_id)?;
        let stored_provider = parent
            .descriptors
            .iter()
            .find(|d| d.id == id)?
            .provider
            .clone();
        let provider = if provider.trim().is_empty() {
            stored_provider
        } else {
            provider.to_string()
        };
        let timeline = parent.timelines.entry(id.to_string()).or_default();
        let row = timeline.append(
            &provider,
            item,
            None,
            timestamp.unwrap_or_else(|| now.to_string()),
        );
        let epoch = timeline.epoch.clone();
        Some((row, epoch))
    }

    /// The parent's stored rows in creation order, archived ones only when
    /// asked for; retention is applied by [`Self::list_projected`].
    pub fn list_stored(
        &self,
        parent_agent_id: &str,
        include_archived: bool,
        ids: Option<&HashSet<String>>,
    ) -> Vec<Descriptor> {
        let Some(parent) = self.parents.get(parent_agent_id) else {
            return Vec::new();
        };
        let mut rows: Vec<Descriptor> = parent
            .descriptors
            .iter()
            .filter(|d| include_archived || d.archived_at.is_none())
            .filter(|d| ids.is_none_or(|ids| ids.contains(&d.id)))
            .cloned()
            .collect();
        rows.sort_by(|a, b| {
            (a.created_at.as_str(), a.id.as_str()).cmp(&(b.created_at.as_str(), b.id.as_str()))
        });
        rows
    }

    pub fn list_projected(
        &self,
        parent_agent_id: &str,
        include_archived: bool,
        now_ms: i64,
        parent_turn_ended: bool,
    ) -> Vec<Descriptor> {
        let cutoff = now_ms - PROVIDER_SUBAGENT_TERMINAL_RETENTION_MS;
        self.list_stored(parent_agent_id, include_archived, None)
            .into_iter()
            .filter(|d| !parent_turn_ended || d.within_retention(cutoff))
            .collect()
    }

    /// Provider rows that count for `parent_agent_id` at `cutoff_ms`
    /// (`i64::MIN` while the parent's turn is in flight).
    pub fn counts(&self, parent_agent_id: &str, cutoff_ms: i64) -> (u64, u64, u64) {
        let Some(parent) = self.parents.get(parent_agent_id) else {
            return (0, 0, 0);
        };
        let mut running = 0;
        let mut failed = 0;
        let mut total = 0;
        for descriptor in &parent.descriptors {
            if descriptor.archived_at.is_some() || !descriptor.within_retention(cutoff_ms) {
                continue;
            }
            total += 1;
            if descriptor.status == ProviderSubagentStatus::Running {
                running += 1;
            }
            if descriptor.status == ProviderSubagentStatus::Failed {
                failed += 1;
            }
        }
        (running, failed, total)
    }

    pub fn archive_finished(
        &mut self,
        parent_agent_id: &str,
        subagent_ids: Option<&[String]>,
        parent_subagent_id: Option<Option<&str>>,
        stamp: &str,
    ) -> ArchiveOutcome {
        let Some(parent) = self.parents.get_mut(parent_agent_id) else {
            return ArchiveOutcome::default();
        };
        let requested: Option<HashSet<&str>> =
            subagent_ids.map(|ids| ids.iter().map(String::as_str).collect());
        let mut ordered: Vec<Descriptor> = parent.descriptors.clone();
        ordered.sort_by(|a, b| {
            (a.created_at.as_str(), a.id.as_str()).cmp(&(b.created_at.as_str(), b.id.as_str()))
        });
        let mut outcome = ArchiveOutcome::default();
        for descriptor in ordered {
            if let Some(requested) = &requested
                && !requested.contains(descriptor.id.as_str())
            {
                continue;
            }
            if let Some(expected) = parent_subagent_id
                && descriptor.parent_subagent_id.as_deref() != expected
            {
                continue;
            }
            if descriptor.status == ProviderSubagentStatus::Running {
                outcome.skipped.push(descriptor.id);
                continue;
            }
            if let Some(archived_at) = descriptor.archived_at {
                outcome.archived.push((descriptor.id, archived_at));
                continue;
            }
            let mut next = descriptor;
            next.archived_at = Some(stamp.to_string());
            if let Some(at) = parent.descriptors.iter().position(|d| d.id == next.id) {
                parent.descriptors[at] = next.clone();
            }
            outcome.archived.push((next.id.clone(), stamp.to_string()));
            outcome.events.push(next);
        }
        outcome
    }

    pub fn clear_terminal(
        &mut self,
        parent_agent_id: &str,
        subagent_ids: Option<&[String]>,
    ) -> Vec<String> {
        let Some(parent) = self.parents.get_mut(parent_agent_id) else {
            return Vec::new();
        };
        let requested: Option<HashSet<&str>> =
            subagent_ids.map(|ids| ids.iter().map(String::as_str).collect());
        let include_archived = requested.is_some();
        let mut ordered: Vec<Descriptor> = parent
            .descriptors
            .iter()
            .filter(|d| include_archived || d.archived_at.is_none())
            .filter(|d| {
                requested
                    .as_ref()
                    .is_none_or(|ids| ids.contains(d.id.as_str()))
            })
            .filter(|d| d.status.is_terminal())
            .cloned()
            .collect();
        ordered.sort_by(|a, b| {
            (a.created_at.as_str(), a.id.as_str()).cmp(&(b.created_at.as_str(), b.id.as_str()))
        });
        let cleared: Vec<String> = ordered.into_iter().map(|d| d.id).collect();
        for id in &cleared {
            parent.descriptors.retain(|d| &d.id != id);
            parent.timelines.remove(id);
        }
        cleared
    }

    pub fn remove(&mut self, parent_agent_id: &str, id: &str) -> Option<Descriptor> {
        let parent = self.parents.get_mut(parent_agent_id)?;
        let at = parent.descriptors.iter().position(|d| d.id == id)?;
        let removed = parent.descriptors.remove(at);
        parent.timelines.remove(id);
        Some(removed)
    }

    /// Applies a live control observation to a stored row and returns it only
    /// when something changed, so callers publish one update per mutation.
    pub fn update_control(
        &mut self,
        parent_agent_id: &str,
        id: &str,
        status: Option<ProviderSubagentStatus>,
        capabilities: Option<Vec<String>>,
        control_channel: Option<bool>,
        now: &str,
    ) -> Option<Descriptor> {
        let parent = self.parents.get_mut(parent_agent_id)?;
        let descriptor = parent.descriptors.iter_mut().find(|d| d.id == id)?;
        let mut changed = false;
        if let Some(status) = status {
            if descriptor.status != status {
                descriptor.status = status;
                descriptor.updated_at = now.to_string();
                if status.is_terminal() {
                    descriptor
                        .terminal_at
                        .get_or_insert_with(|| now.to_string());
                    descriptor
                        .terminal_observed_at
                        .get_or_insert_with(|| now.to_string());
                } else {
                    descriptor.terminal_at = None;
                    descriptor.terminal_observed_at = None;
                    descriptor.archived_at = None;
                }
                changed = true;
            } else if status == ProviderSubagentStatus::Running
                && descriptor.archived_at.take().is_some()
            {
                changed = true;
            }
        }
        if let Some(capabilities) = capabilities
            && descriptor.capabilities.as_deref() != Some(capabilities.as_slice())
        {
            descriptor.capabilities = Some(capabilities);
            changed = true;
        }
        if let Some(control_channel) = control_channel
            && descriptor.control_channel != control_channel
        {
            descriptor.control_channel = control_channel;
            changed = true;
        }
        changed.then(|| descriptor.clone())
    }

    /// Merges a live control listing into every stored row of `parent_agent_id`.
    /// A missing channel clears control fields; a successful listing clears
    /// capabilities for rows the provider no longer names; a failed listing
    /// (`entries: None`) keeps the last capabilities but still reflects the
    /// channel's existence.
    pub fn refresh_live_control(
        &mut self,
        parent_agent_id: &str,
        channel: bool,
        entries: Option<&HashMap<String, Vec<String>>>,
    ) -> bool {
        let Some(parent) = self.parents.get_mut(parent_agent_id) else {
            return false;
        };
        let mut changed = false;
        for descriptor in &mut parent.descriptors {
            let control_channel = channel && descriptor.control_id.is_some();
            if descriptor.control_channel != control_channel {
                descriptor.control_channel = control_channel;
                changed = true;
            }
            let capabilities = if !control_channel {
                None
            } else if let Some(entries) = entries {
                Some(
                    descriptor
                        .control_id
                        .as_ref()
                        .and_then(|id| entries.get(id).cloned())
                        .unwrap_or_default(),
                )
            } else {
                descriptor.capabilities.clone()
            };
            if descriptor.capabilities != capabilities {
                descriptor.capabilities = capabilities;
                changed = true;
            }
        }
        changed
    }

    pub fn timeline(&self, parent_agent_id: &str, id: &str) -> Option<&Timeline> {
        self.parents.get(parent_agent_id)?.timelines.get(id)
    }

    pub fn ensure_timeline(&mut self, parent_agent_id: &str, id: &str) -> &Timeline {
        let parent = self.parent_mut(parent_agent_id);
        parent.timelines.entry(id.to_string()).or_default()
    }
}

fn resolve_upsert(
    parent_agent_id: &str,
    provider: &str,
    update: SubagentUpsert,
    previous: Option<&Descriptor>,
    status: Option<ProviderSubagentStatus>,
    now: &str,
) -> Descriptor {
    let provider_timestamp = update.timestamp.clone();
    let timestamp = provider_timestamp
        .clone()
        .unwrap_or_else(|| now.to_string());
    let previous_terminal = previous.is_some_and(|p| p.status.is_terminal());
    let status_provided = status.is_some();
    let status =
        status.unwrap_or_else(|| previous.map_or(ProviderSubagentStatus::Running, |p| p.status));
    let updated_at = if previous_terminal && !status_provided {
        previous.map_or_else(|| timestamp.clone(), |p| p.updated_at.clone())
    } else {
        timestamp.clone()
    };
    let (terminal_at, terminal_observed_at) = if !status.is_terminal() {
        (None, None)
    } else if previous_terminal {
        (
            previous.and_then(|p| p.terminal_at.clone()).or_else(|| {
                status_provided
                    .then(|| provider_timestamp.clone())
                    .flatten()
            }),
            previous
                .and_then(|p| p.terminal_observed_at.clone())
                .or_else(|| Some(now.to_string())),
        )
    } else {
        (provider_timestamp.clone(), Some(now.to_string()))
    };
    let archived_at = if update.status == Some(SubagentStatus::Running) {
        None
    } else {
        previous.and_then(|p| p.archived_at.clone())
    };
    let sticky = |next: Sticky<String>, previous_value: Option<String>| -> Option<String> {
        match next {
            Some(Some(value)) => Some(value),
            Some(None) => None,
            None => previous_value,
        }
    };
    let control_id = sticky(
        update.control_id,
        previous.and_then(|p| p.control_id.clone()),
    );
    let resumed = status_provided && !status.is_terminal() && previous_terminal;
    let invalidate_control = control_id.is_none()
        || previous.is_some_and(|p| p.control_id != control_id)
        || resumed
        || (status_provided && status.is_terminal());
    let capabilities = match update.capabilities {
        Some(Some(value)) => Some(value),
        Some(None) => None,
        None if invalidate_control => None,
        None => previous.and_then(|p| p.capabilities.clone()),
    };
    let control_channel = if invalidate_control {
        false
    } else {
        previous.is_some_and(|p| p.control_channel)
    };
    Descriptor {
        id: update.id.clone(),
        parent_agent_id: parent_agent_id.to_string(),
        parent_subagent_id: sticky(
            update.parent_subagent_id,
            previous.and_then(|p| p.parent_subagent_id.clone()),
        ),
        provider: provider.to_string(),
        title: sticky(update.title, previous.and_then(|p| p.title.clone())),
        description: sticky(
            update.description,
            previous.and_then(|p| p.description.clone()),
        ),
        status,
        created_at: previous.map_or_else(|| timestamp.clone(), |p| p.created_at.clone()),
        updated_at,
        terminal_at,
        terminal_observed_at,
        tool_call_id: sticky(
            update.tool_call_id,
            previous.and_then(|p| p.tool_call_id.clone()),
        ),
        cwd: sticky(update.cwd, previous.and_then(|p| p.cwd.clone())),
        subtitle: sticky(update.subtitle, previous.and_then(|p| p.subtitle.clone())),
        control_id,
        capabilities,
        control_channel,
        archived_at,
    }
}

fn to_protocol_status(status: SubagentStatus) -> ProviderSubagentStatus {
    match status {
        SubagentStatus::Running => ProviderSubagentStatus::Running,
        SubagentStatus::Completed => ProviderSubagentStatus::Completed,
        SubagentStatus::Failed => ProviderSubagentStatus::Failed,
        SubagentStatus::Canceled => ProviderSubagentStatus::Canceled,
    }
}

/// Whether a timeline item is a legacy turn-speed plugin row that is no
/// longer shown to clients.
pub fn is_legacy_turn_speed(item: &Value) -> bool {
    item["type"] == "plugin" && item["pluginId"] == "turn-speed"
}

pub fn legacy_turn_speed_visible(item: &Value) -> bool {
    !is_legacy_turn_speed(item)
}

/// Applies one provider event received from a live session.
pub fn apply_provider_event(daemon: &Daemon, parent_agent_id: &str, event: SubagentEvent) {
    daemon.apply(|store| {
        // A deleted agent's session can still drain events; applying them
        // would recreate orphan subagent documents and timeline files.
        if !parent_exists(store, parent_agent_id) {
            return ((), Vec::new());
        }
        (
            (),
            store.apply_provider_subagent_event(parent_agent_id, event),
        )
    });
}

fn has_in_flight_parent(store: &crate::store::Store, parent_agent_id: &str) -> bool {
    store.agent(parent_agent_id).is_some_and(|agent| {
        agent.active_turn.is_some()
            || matches!(
                agent.status,
                burrow_protocol::directory::AgentStatus::Running
                    | burrow_protocol::directory::AgentStatus::Initializing
            )
    })
}

fn parent_exists(store: &crate::store::Store, parent_agent_id: &str) -> bool {
    store.agent(parent_agent_id).is_some()
}

pub fn handle(
    daemon: &Arc<Daemon>,
    kind: &str,
    message: &Value,
    late: &Late,
) -> Option<Vec<Value>> {
    Some(match kind {
        "agent.provider_subagents.list.request" => {
            let request: ListRequest = serde_json::from_value(message.clone()).ok()?;
            let daemon = daemon.clone();
            let late = late.clone();
            tokio::spawn(async move {
                let _ = late.send(list(&daemon, request).await);
            });
            Vec::new()
        }
        "agent.provider_subagents.clear.request" => {
            let request: ClearRequest = serde_json::from_value(message.clone()).ok()?;
            clear(daemon, request)
        }
        "agent.provider_subagents.archive.request" => {
            let request: ArchiveRequest = serde_json::from_value(message.clone()).ok()?;
            archive(daemon, request)
        }
        "agent.provider_subagents.timeline.get.request" => {
            let request: TimelineRequest = serde_json::from_value(message.clone()).ok()?;
            let daemon = daemon.clone();
            let late = late.clone();
            tokio::spawn(async move {
                let _ = late.send(timeline_get(&daemon, request).await);
            });
            Vec::new()
        }
        CONTROL_REQUEST => {
            let request: ProviderSubagentControlRequest =
                serde_json::from_value(message.clone()).ok()?;
            let daemon = daemon.clone();
            let late = late.clone();
            tokio::spawn(async move {
                let _ = late.send(control(&daemon, request).await);
            });
            Vec::new()
        }
        _ => return None,
    })
}

#[derive(Debug, Default)]
struct ControlResult {
    ok: bool,
    code: Option<ProviderSubagentControlCode>,
    reason: Option<String>,
    status: Option<ProviderSubagentStatus>,
    capabilities: Option<Vec<String>>,
}

impl ControlResult {
    fn refused(code: Option<ProviderSubagentControlCode>, reason: impl Into<String>) -> Self {
        Self {
            ok: false,
            code,
            reason: Some(reason.into()),
            status: None,
            capabilities: None,
        }
    }
}

#[derive(Debug)]
struct ControlRefresh {
    channel: bool,
    entries: Option<HashMap<String, Vec<String>>>,
}

fn filter_capabilities(capabilities: impl IntoIterator<Item = String>) -> Vec<String> {
    capabilities
        .into_iter()
        .filter(|capability| matches!(capability.as_str(), "stop" | "background"))
        .collect()
}

async fn control_refresh(daemon: &Arc<Daemon>, parent_agent_id: &str) -> ControlRefresh {
    let Some(control) = daemon.agents.live_control(parent_agent_id) else {
        return ControlRefresh {
            channel: false,
            entries: None,
        };
    };
    match tokio::time::timeout(
        LIVE_CONTROL_REFRESH_TIMEOUT,
        control.list_subagent_controls(),
    )
    .await
    {
        Ok(Ok(entries)) => {
            let entries = entries
                .into_iter()
                .map(|entry: SubagentControlEntry| {
                    (entry.id, filter_capabilities(entry.capabilities))
                })
                .collect();
            ControlRefresh {
                channel: true,
                entries: Some(entries),
            }
        }
        Ok(Err(error)) => {
            debug!(%error, parent_agent_id, "Provider subagent control listing failed");
            ControlRefresh {
                channel: true,
                entries: None,
            }
        }
        Err(_) => {
            debug!(
                parent_agent_id,
                "Provider subagent control listing timed out"
            );
            ControlRefresh {
                channel: true,
                entries: None,
            }
        }
    }
}

async fn control(daemon: &Arc<Daemon>, request: ProviderSubagentControlRequest) -> Value {
    let result = control_inner(daemon, &request).await;
    let reason = result.reason.clone();
    let response = ProviderSubagentControlResponse {
        request_id: request.request_id.clone(),
        parent_agent_id: request.parent_agent_id.clone(),
        subagent_id: request.subagent_id.clone(),
        action: request.action,
        accepted: Some(result.ok),
        error: if result.ok {
            None
        } else {
            Some(
                reason
                    .clone()
                    .unwrap_or_else(|| "The provider refused the subagent control request.".into()),
            )
        },
        ok: result.ok,
        code: result.code,
        reason,
        status: result.status,
        capabilities: result.capabilities,
    };
    session(
        CONTROL_RESPONSE,
        serde_json::to_value(response).unwrap_or(Value::Null),
    )
}

async fn control_inner(
    daemon: &Arc<Daemon>,
    request: &ProviderSubagentControlRequest,
) -> ControlResult {
    let parent = daemon.read(|store| store.agent(&request.parent_agent_id).cloned());
    let Some(parent) = parent else {
        return ControlResult::refused(
            None,
            format!("Agent not found: {}", request.parent_agent_id),
        );
    };
    if parent.archived_at.is_some() {
        return ControlResult::refused(
            None,
            format!("Agent is archived: {}", request.parent_agent_id),
        );
    }
    let Some(row) = daemon.read(|store| {
        store
            .subagents
            .get(&request.parent_agent_id, &request.subagent_id)
    }) else {
        return ControlResult::refused(
            Some(ProviderSubagentControlCode::SubagentMissing),
            "This subagent is no longer listed for the agent.",
        );
    };
    let Some(control_id) = row.control_id.clone() else {
        return ControlResult::refused(
            Some(ProviderSubagentControlCode::NoControlId),
            format!(
                "Provider '{}' reports this subagent without a way to control it.",
                row.provider
            ),
        );
    };
    // Live-only: controlling an already-closed or unavailable provider
    // cannot start a session to get a control channel, so it is refused the
    // same way as a provider with no control handle.
    let Some(control) = daemon.agents.live_control(&request.parent_agent_id) else {
        return ControlResult::refused(
            Some(ProviderSubagentControlCode::NoControlChannel),
            format!(
                "Provider '{}' does not expose subagent controls.",
                row.provider
            ),
        );
    };
    let action = match request.action {
        ProviderSubagentAction::Stop => SubagentControlAction::Stop,
        ProviderSubagentAction::Background => SubagentControlAction::Background,
    };
    let outcome_status = match control.control_subagent(action, &control_id).await {
        SubagentControlOutcome::Refused { code, reason, .. } => {
            let code = code.as_deref().and_then(parse_refusal_code);
            return ControlResult::refused(code, reason);
        }
        SubagentControlOutcome::Ok { status, .. } => status,
    };
    let mut final_status = to_protocol_status(outcome_status);
    let (capabilities, control_channel) = match tokio::time::timeout(
        LIVE_CONTROL_REFRESH_TIMEOUT,
        control.list_subagent_controls(),
    )
    .await
    {
        Ok(Ok(entries)) => {
            if let Some(entry) = entries.into_iter().find(|entry| entry.id == control_id) {
                final_status = to_protocol_status(entry.status);
                (Some(filter_capabilities(entry.capabilities)), Some(true))
            } else {
                (Some(Vec::new()), Some(true))
            }
        }
        Ok(Err(error)) => {
            debug!(
                %error,
                parent_agent_id = request.parent_agent_id,
                subagent_id = request.subagent_id,
                "Provider subagent control refresh failed"
            );
            (None, None)
        }
        Err(_) => {
            debug!(
                parent_agent_id = request.parent_agent_id,
                subagent_id = request.subagent_id,
                "Provider subagent control refresh timed out"
            );
            (None, None)
        }
    };
    let now = clock::now_iso();
    daemon.apply(|store| {
        let updated = store.subagents.update_control(
            &request.parent_agent_id,
            &request.subagent_id,
            Some(final_status),
            capabilities.clone(),
            control_channel,
            &now,
        );
        let Some(descriptor) = updated else {
            return ((), Vec::new());
        };
        store.save_subagents(&request.parent_agent_id);
        let mut events = vec![StoreEvent::Session {
            kind: "agent.provider_subagents.update",
            payload: json!({"kind": "upsert", "subagent": descriptor.payload()}),
        }];
        events.extend(store.refresh_parent_counts(&request.parent_agent_id));
        ((), events)
    });
    ControlResult {
        ok: true,
        code: None,
        reason: None,
        status: Some(final_status),
        capabilities,
    }
}

fn parse_refusal_code(code: &str) -> Option<ProviderSubagentControlCode> {
    if !PROVIDER_SUBAGENT_CONTROL_REFUSAL_CODES.contains(&code) {
        return None;
    }
    Some(match code {
        "subagent_missing" => ProviderSubagentControlCode::SubagentMissing,
        "no_control_channel" => ProviderSubagentControlCode::NoControlChannel,
        "no_control_id" => ProviderSubagentControlCode::NoControlId,
        "unsupported_version" => ProviderSubagentControlCode::UnsupportedVersion,
        _ => return None,
    })
}

async fn list(daemon: &Arc<Daemon>, request: ListRequest) -> Value {
    let parent_present = daemon.read(|store| parent_exists(store, &request.parent_agent_id));
    let refresh = if parent_present {
        control_refresh(daemon, &request.parent_agent_id).await
    } else {
        ControlRefresh {
            channel: false,
            entries: None,
        }
    };
    let payload = daemon.apply(|store| {
        let payload = if !parent_exists(store, &request.parent_agent_id) {
            ListResponse {
                request_id: request.request_id.clone(),
                parent_agent_id: request.parent_agent_id.clone(),
                subagents: Vec::new(),
                error: Some(format!("Agent not found: {}", request.parent_agent_id)),
            }
        } else {
            let now_ms = clock::now_ms();
            store.stamp_legacy_subagents(&request.parent_agent_id);
            if parent_present
                && store.subagents.refresh_live_control(
                    &request.parent_agent_id,
                    refresh.channel,
                    refresh.entries.as_ref(),
                )
            {
                store.save_subagents(&request.parent_agent_id);
            }
            let parent_turn_ended = !has_in_flight_parent(store, &request.parent_agent_id);
            let subagents = store
                .subagents
                .list_projected(
                    &request.parent_agent_id,
                    request.include_archived == Some(true),
                    now_ms,
                    parent_turn_ended,
                )
                .into_iter()
                .map(|d| d.payload())
                .collect();
            ListResponse {
                request_id: request.request_id.clone(),
                parent_agent_id: request.parent_agent_id.clone(),
                subagents,
                error: None,
            }
        };
        (payload, Vec::new())
    });
    session(
        "agent.provider_subagents.list.response",
        serde_json::to_value(payload).unwrap_or(Value::Null),
    )
}

fn clear(daemon: &Daemon, request: ClearRequest) -> Vec<Value> {
    let payload = daemon.apply(|store| {
        if !parent_exists(store, &request.parent_agent_id) {
            return (
                ClearResponse {
                    request_id: request.request_id.clone(),
                    parent_agent_id: request.parent_agent_id.clone(),
                    cleared: Vec::new(),
                    error: Some(format!("Agent not found: {}", request.parent_agent_id)),
                },
                Vec::new(),
            );
        }
        let cleared =
            store.clear_subagents(&request.parent_agent_id, request.subagent_ids.as_deref());
        let mut events = Vec::new();
        for id in &cleared {
            events.push(StoreEvent::Session {
                kind: "agent.provider_subagents.update",
                payload: json!({
                    "kind": "remove",
                    "parentAgentId": request.parent_agent_id,
                    "subagentId": id,
                }),
            });
        }
        events.extend(store.refresh_parent_counts(&request.parent_agent_id));
        (
            ClearResponse {
                request_id: request.request_id.clone(),
                parent_agent_id: request.parent_agent_id.clone(),
                cleared,
                error: None,
            },
            events,
        )
    });
    vec![session(
        "agent.provider_subagents.clear.response",
        serde_json::to_value(payload).unwrap_or(Value::Null),
    )]
}

fn archive(daemon: &Daemon, request: ArchiveRequest) -> Vec<Value> {
    let payload = daemon.apply(|store| {
        if !parent_exists(store, &request.parent_agent_id) {
            return (
                ArchiveResponse {
                    request_id: request.request_id.clone(),
                    parent_agent_id: request.parent_agent_id.clone(),
                    archived: Vec::new(),
                    skipped_ids: Vec::new(),
                    error: Some(format!("Agent not found: {}", request.parent_agent_id)),
                },
                Vec::new(),
            );
        }
        let stamp = clock::now_iso();
        let outcome = store.subagents.archive_finished(
            &request.parent_agent_id,
            request.subagent_ids.as_deref(),
            request
                .parent_subagent_id
                .as_ref()
                .map(|value| value.as_deref()),
            &stamp,
        );
        if !outcome.events.is_empty() {
            store.save_subagents(&request.parent_agent_id);
        }
        let mut events = Vec::new();
        for descriptor in &outcome.events {
            events.push(StoreEvent::Session {
                kind: "agent.provider_subagents.update",
                payload: json!({"kind": "upsert", "subagent": descriptor.payload()}),
            });
        }
        events.extend(store.refresh_parent_counts(&request.parent_agent_id));
        (
            ArchiveResponse {
                request_id: request.request_id.clone(),
                parent_agent_id: request.parent_agent_id.clone(),
                archived: outcome
                    .archived
                    .into_iter()
                    .map(|(subagent_id, archived_at)| ArchivedSubagent {
                        subagent_id,
                        archived_at,
                    })
                    .collect(),
                skipped_ids: outcome.skipped,
                error: None,
            },
            events,
        )
    });
    vec![session(
        "agent.provider_subagents.archive.response",
        serde_json::to_value(payload).unwrap_or(Value::Null),
    )]
}

async fn timeline_get(daemon: &Arc<Daemon>, request: TimelineRequest) -> Value {
    let direction = request.direction.unwrap_or(if request.cursor.is_some() {
        Direction::After
    } else {
        Direction::Tail
    });
    let limit = request.limit.map_or(
        if direction == Direction::After {
            0
        } else {
            burrow_protocol::codes::TIMELINE_DEFAULT_LIMIT
        },
        |limit| limit as usize,
    );
    let target_present = daemon.read(|store| {
        parent_exists(store, &request.parent_agent_id)
            && store
                .subagents
                .get(&request.parent_agent_id, &request.subagent_id)
                .is_some()
    });
    let refresh = if target_present {
        control_refresh(daemon, &request.parent_agent_id).await
    } else {
        ControlRefresh {
            channel: false,
            entries: None,
        }
    };
    let payload = daemon.apply(|store| {
        if !parent_exists(store, &request.parent_agent_id) {
            return (
                TimelineResponse::failed(
                    &request,
                    direction,
                    format!("Agent not found: {}", request.parent_agent_id),
                    None,
                    None,
                ),
                Vec::new(),
            );
        }
        store.stamp_legacy_subagents(&request.parent_agent_id);
        if target_present
            && store.subagents.refresh_live_control(
                &request.parent_agent_id,
                refresh.channel,
                refresh.entries.as_ref(),
            )
        {
            store.save_subagents(&request.parent_agent_id);
        }
        let Some(descriptor) = store
            .subagents
            .get(&request.parent_agent_id, &request.subagent_id)
        else {
            return (
                TimelineResponse::failed(
                    &request,
                    direction,
                    "Provider subagent not found".into(),
                    None,
                    None,
                ),
                Vec::new(),
            );
        };
        store.ensure_subagent_timeline(&request.parent_agent_id, &request.subagent_id);
        let page = store
            .subagents
            .timeline(&request.parent_agent_id, &request.subagent_id)
            .expect("timeline ensured above")
            .fetch(direction, request.cursor.as_ref(), limit, false, true);
        let rows: Vec<TimelineRow> = page
            .entries
            .into_iter()
            .filter(|entry| legacy_turn_speed_visible(&entry.item))
            .map(|entry| TimelineRow {
                item: entry.item,
                timestamp: entry.timestamp,
                seq: entry.seq_end,
                seq_start: entry.seq_start,
                seq_end: entry.seq_end,
                source_seq_ranges: entry.source_seq_ranges,
            })
            .collect();
        (
            TimelineResponse {
                request_id: request.request_id.clone(),
                parent_agent_id: request.parent_agent_id.clone(),
                subagent_id: request.subagent_id.clone(),
                provider: Some(descriptor.provider.clone()),
                direction,
                epoch: page.epoch,
                projection: "projected",
                start_cursor: page.start_cursor,
                end_cursor: page.end_cursor,
                reset: page.reset,
                stale_cursor: page.stale_cursor,
                gap: page.gap,
                window: page.window,
                has_older: page.has_older,
                has_newer: page.has_newer,
                descriptor: Some(descriptor.payload()),
                rows,
                error: None,
            },
            Vec::new(),
        )
    });
    session(
        "agent.provider_subagents.timeline.get.response",
        serde_json::to_value(payload).unwrap_or(Value::Null),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use burrow_provider::SubagentStatus;

    fn upsert(id: &str, status: SubagentStatus) -> SubagentUpsert {
        SubagentUpsert {
            id: id.into(),
            provider: "pi".into(),
            title: Some(Some("scout".into())),
            description: Some(Some("task".into())),
            status: Some(status),
            tool_call_id: Some(Some(id.into())),
            control_id: Some(Some(format!("run-{id}"))),
            timestamp: Some("2026-01-01T00:00:00.000Z".into()),
            ..SubagentUpsert::default()
        }
    }

    #[test]
    fn upserts_are_sticky_and_terminal_stamps_never_move() {
        let mut store = SubagentsStore::default();
        let first = store.upsert(
            "parent-a",
            upsert("child-1", SubagentStatus::Running),
            "2026-01-01T00:00:00.000Z",
        );
        assert_eq!(first.created_at, "2026-01-01T00:00:00.000Z");
        assert_eq!(first.updated_at, "2026-01-01T00:00:00.000Z");
        assert_eq!(first.terminal_at, None);
        assert_eq!(first.terminal_observed_at, None);

        let mut done = upsert("child-1", SubagentStatus::Completed);
        done.title = None;
        done.description = Some(None);
        done.timestamp = Some("2026-01-01T00:05:00.000Z".into());
        let settled = store.upsert("parent-a", done, "2026-01-01T00:05:01.000Z");
        assert_eq!(settled.title.as_deref(), Some("scout"));
        assert_eq!(settled.description, None);
        assert_eq!(settled.status, ProviderSubagentStatus::Completed);
        assert_eq!(
            settled.terminal_at.as_deref(),
            Some("2026-01-01T00:05:00.000Z")
        );
        assert_eq!(
            settled.terminal_observed_at.as_deref(),
            Some("2026-01-01T00:05:01.000Z")
        );

        let presentation = SubagentUpsert {
            id: "child-1".into(),
            provider: "pi".into(),
            subtitle: Some(Some("scout · 2t".into())),
            timestamp: Some("2026-01-01T00:20:00.000Z".into()),
            ..SubagentUpsert::default()
        };
        let reviewed = store.upsert("parent-a", presentation, "2026-01-01T00:20:01.000Z");
        assert_eq!(reviewed.subtitle.as_deref(), Some("scout · 2t"));
        assert_eq!(
            reviewed.updated_at, settled.updated_at,
            "a presentation-only upsert leaves a terminal row's clock alone"
        );
        assert_eq!(reviewed.terminal_observed_at, settled.terminal_observed_at);

        let mut again = upsert("child-1", SubagentStatus::Completed);
        again.timestamp = Some("2026-01-01T00:30:00.000Z".into());
        let reannounced = store.upsert("parent-a", again, "2026-01-01T00:30:01.000Z");
        assert_eq!(reannounced.terminal_at, settled.terminal_at);
        assert_eq!(
            reannounced.terminal_observed_at,
            settled.terminal_observed_at
        );

        // Running clears the terminal stamps and archivedAt.
        let resumed = store.upsert(
            "parent-a",
            upsert("child-1", SubagentStatus::Running),
            "2026-01-01T00:40:00.000Z",
        );
        assert_eq!(resumed.terminal_at, None);
        assert_eq!(resumed.terminal_observed_at, None);
    }

    #[test]
    fn running_clears_archived_at_and_terminal_preserves_it() {
        let mut store = SubagentsStore::default();
        store.upsert(
            "parent-a",
            upsert("child-1", SubagentStatus::Completed),
            "2026-01-01T00:00:00.000Z",
        );
        let out = store.archive_finished("parent-a", None, None, "2026-01-01T00:01:00.000Z");
        assert_eq!(
            out.archived,
            [(
                "child-1".to_string(),
                "2026-01-01T00:01:00.000Z".to_string()
            )]
        );
        assert_eq!(out.events.len(), 1);
        let archived = store.get("parent-a", "child-1").unwrap();
        assert_eq!(
            archived.archived_at.as_deref(),
            Some("2026-01-01T00:01:00.000Z")
        );

        let resumed = store.upsert(
            "parent-a",
            upsert("child-1", SubagentStatus::Running),
            "2026-01-01T00:02:00.000Z",
        );
        assert_eq!(resumed.archived_at, None);

        let _archived_again = store.upsert(
            "parent-a",
            upsert("child-1", SubagentStatus::Completed),
            "2026-01-01T00:03:00.000Z",
        );
        assert_eq!(
            store
                .archive_finished("parent-a", None, None, "2026-01-01T00:04:00.000Z")
                .events
                .len(),
            1
        );
        let late = store.upsert(
            "parent-a",
            upsert("child-1", SubagentStatus::Completed),
            "2026-01-01T00:05:00.000Z",
        );
        assert_eq!(
            late.archived_at.as_deref(),
            Some("2026-01-01T00:04:00.000Z")
        );
    }

    #[test]
    fn retention_projects_lists_but_rows_stay_stored() {
        let mut store = SubagentsStore::default();
        let now = clock::parse_iso_ms("2026-12-11T12:00:00.000Z").unwrap();
        store.upsert(
            "parent-a",
            SubagentUpsert {
                id: "running".into(),
                provider: "pi".into(),
                status: Some(SubagentStatus::Running),
                timestamp: Some("2020-01-01T00:00:00.000Z".into()),
                ..SubagentUpsert::default()
            },
            "2026-12-11T11:00:00.000Z",
        );
        store.upsert(
            "parent-a",
            SubagentUpsert {
                id: "fresh".into(),
                provider: "pi".into(),
                status: Some(SubagentStatus::Completed),
                timestamp: Some("2026-12-11T11:59:00.000Z".into()),
                ..SubagentUpsert::default()
            },
            "2026-12-11T11:59:00.000Z",
        );
        store.upsert(
            "parent-a",
            SubagentUpsert {
                id: "stale".into(),
                provider: "pi".into(),
                status: Some(SubagentStatus::Completed),
                timestamp: Some("2026-12-11T11:00:00.000Z".into()),
                ..SubagentUpsert::default()
            },
            "2026-12-11T11:00:00.000Z",
        );
        let listed = store.list_projected("parent-a", false, now, true);
        assert_eq!(
            listed.iter().map(|d| d.id.as_str()).collect::<Vec<_>>(),
            ["running", "fresh"]
        );
        let live = store.list_projected("parent-a", false, now, false);
        assert_eq!(live.len(), 3, "a parent mid-turn keeps settled rows");
        assert_eq!(
            store.get("parent-a", "stale").unwrap().id,
            "stale",
            "the stale row stays addressable by id"
        );
        let counts = store.counts("parent-a", now - PROVIDER_SUBAGENT_TERMINAL_RETENTION_MS);
        assert_eq!(counts, (1, 0, 2));
    }

    #[test]
    fn archive_skips_running_and_filters_parent_subagent_id() {
        let mut store = SubagentsStore::default();
        store.upsert(
            "parent-a",
            upsert("top", SubagentStatus::Completed),
            "2026-01-01T00:00:00.000Z",
        );
        store.upsert(
            "parent-a",
            upsert("running", SubagentStatus::Running),
            "2026-01-01T00:00:01.000Z",
        );
        let mut nested = upsert("nested", SubagentStatus::Completed);
        nested.parent_subagent_id = Some(Some("top".into()));
        store.upsert("parent-a", nested, "2026-01-01T00:00:02.000Z");
        let out = store.archive_finished("parent-a", None, None, "2026-01-02T00:00:00.000Z");
        assert_eq!(out.skipped, ["running"]);
        assert_eq!(out.archived.len(), 2);

        let mut store = SubagentsStore::default();
        store.upsert(
            "parent-b",
            upsert("top", SubagentStatus::Completed),
            "2026-01-01T00:00:00.000Z",
        );
        let mut nested = upsert("nested", SubagentStatus::Completed);
        nested.parent_subagent_id = Some(Some("top".into()));
        store.upsert("parent-b", nested, "2026-01-01T00:00:02.000Z");
        let out = store.archive_finished(
            "parent-b",
            None,
            Some(Some("top")),
            "2026-01-02T00:00:00.000Z",
        );
        assert_eq!(out.archived.len(), 1);
        assert_eq!(out.archived[0].0, "nested");
    }

    #[test]
    fn clear_semantics_differ_with_and_without_named_ids() {
        let mut store = SubagentsStore::default();
        store.upsert(
            "parent-a",
            upsert("done", SubagentStatus::Completed),
            "2026-01-01T00:00:00.000Z",
        );
        store.upsert(
            "parent-a",
            upsert("archived", SubagentStatus::Completed),
            "2026-01-01T00:00:01.000Z",
        );
        store.archive_finished(
            "parent-a",
            Some(&["archived".to_string()]),
            None,
            "2026-01-01T00:01:00.000Z",
        );
        store.upsert(
            "parent-a",
            upsert("running", SubagentStatus::Running),
            "2026-01-01T00:00:02.000Z",
        );
        // Without ids: only terminal, non-archived rows.
        assert_eq!(store.clear_terminal("parent-a", None), ["done"]);
        assert!(store.get("parent-a", "archived").is_some());
        assert!(store.get("parent-a", "running").is_some());

        // With ids: archived terminal rows are addressable, running is never cleared.
        assert_eq!(
            store.clear_terminal(
                "parent-a",
                Some(&["archived".to_string(), "running".to_string()])
            ),
            ["archived"]
        );
        assert!(store.get("parent-a", "archived").is_none());
        assert!(store.get("parent-a", "running").is_some());
    }

    #[test]
    fn timeline_events_for_an_unknown_or_removed_child_are_dropped() {
        let mut store = SubagentsStore::default();
        assert!(
            store
                .apply_timeline(
                    "parent-a",
                    "pi",
                    "ghost",
                    json!({"type": "assistant_message", "text": "orphan"}),
                    Some("2026-01-01T00:00:01.000Z".into()),
                    "2026-01-01T00:00:01.000Z",
                )
                .is_none()
        );
        assert!(store.timeline("parent-a", "ghost").is_none());
        assert!(!store.has("parent-a"));

        store.upsert(
            "parent-a",
            upsert("child-1", SubagentStatus::Running),
            "2026-01-01T00:00:00.000Z",
        );
        store.remove("parent-a", "child-1");
        assert!(
            store
                .apply_timeline(
                    "parent-a",
                    "pi",
                    "child-1",
                    json!({"type": "assistant_message", "text": "late"}),
                    None,
                    "2026-01-01T00:00:02.000Z",
                )
                .is_none()
        );
        assert!(store.timeline("parent-a", "child-1").is_none());
    }

    #[test]
    fn persisted_document_keeps_stamps_and_timelines() {
        let mut store = SubagentsStore::default();
        store.upsert(
            "parent-a",
            upsert("child-1", SubagentStatus::Completed),
            "2026-01-01T00:00:00.000Z",
        );
        let (row, epoch) = store
            .apply_timeline(
                "parent-a",
                "pi",
                "child-1",
                json!({"type": "assistant_message", "text": "Found it."}),
                Some("2026-01-01T00:00:01.000Z".into()),
                "2026-01-01T00:00:01.000Z",
            )
            .unwrap();
        assert_eq!(row.seq, 1);
        let document = store.document("parent-a").unwrap();
        let restored = SubagentsStore::from_documents(vec![document]);
        let descriptor = restored.get("parent-a", "child-1").unwrap();
        assert_eq!(
            descriptor.terminal_observed_at.as_deref(),
            Some("2026-01-01T00:00:00.000Z")
        );
        let timeline = restored.timeline("parent-a", "child-1").unwrap();
        assert_eq!(timeline.epoch, epoch);
        assert_eq!(timeline.rows().len(), 1);
    }

    #[test]
    fn wire_payload_omits_internal_fields_and_keeps_no_control_channel() {
        let mut store = SubagentsStore::default();
        store.upsert(
            "parent-a",
            upsert("child-1", SubagentStatus::Running),
            "2026-01-01T00:00:00.000Z",
        );
        let value =
            serde_json::to_value(store.get("parent-a", "child-1").unwrap().payload()).unwrap();
        assert!(value.get("terminalAt").is_none());
        assert!(value.get("terminalObservedAt").is_none());
        assert!(value.get("controlId").is_none());
        assert_eq!(value["capabilities"], json!([]));
        assert_eq!(value["controlChannel"], false);
        assert_eq!(value["parentSubagentId"], Value::Null);
        assert_eq!(value["cwd"], Value::Null);
        assert_eq!(value["subtitle"], Value::Null);
        assert_eq!(value["archivedAt"], Value::Null);
    }

    #[test]
    fn update_control_running_clears_archived_and_stale_terminal_stamps() {
        let mut store = SubagentsStore::default();
        store.upsert(
            "parent-a",
            upsert("child-1", SubagentStatus::Completed),
            "2026-01-01T00:00:00.000Z",
        );
        store.archive_finished("parent-a", None, None, "2026-01-01T00:01:00.000Z");
        assert!(
            store
                .get("parent-a", "child-1")
                .unwrap()
                .archived_at
                .is_some()
        );

        let updated = store
            .update_control(
                "parent-a",
                "child-1",
                Some(ProviderSubagentStatus::Running),
                Some(vec!["stop".into()]),
                Some(true),
                "2026-01-01T00:02:00.000Z",
            )
            .expect("changed");
        assert_eq!(updated.status, ProviderSubagentStatus::Running);
        assert_eq!(updated.archived_at, None);
        assert_eq!(updated.terminal_at, None);
        assert_eq!(updated.terminal_observed_at, None);
        assert_eq!(updated.capabilities, Some(vec!["stop".into()]));
        assert!(updated.control_channel);
    }

    #[test]
    fn refresh_live_control_clears_missing_entries_and_no_channel() {
        let mut store = SubagentsStore::default();
        store.upsert(
            "parent-a",
            upsert("child-1", SubagentStatus::Running),
            "2026-01-01T00:00:00.000Z",
        );
        let mut entries = HashMap::new();
        entries.insert("run-child-1".to_string(), vec!["stop".to_string()]);
        assert!(store.refresh_live_control("parent-a", true, Some(&entries)));
        let row = store.get("parent-a", "child-1").unwrap();
        assert_eq!(row.capabilities, Some(vec!["stop".into()]));
        assert!(row.control_channel);
        assert!(
            !store.refresh_live_control("parent-a", true, Some(&entries)),
            "unchanged refresh writes nothing"
        );

        // The channel answers but no longer lists the run.
        assert!(store.refresh_live_control("parent-a", true, Some(&HashMap::new())));
        let row = store.get("parent-a", "child-1").unwrap();
        assert_eq!(row.capabilities, Some(Vec::new()));
        assert!(row.control_channel);

        // A failed listing keeps the last offer on the known channel.
        store.refresh_live_control("parent-a", true, Some(&entries));
        assert!(!store.refresh_live_control("parent-a", true, None));
        let row = store.get("parent-a", "child-1").unwrap();
        assert_eq!(row.capabilities, Some(vec!["stop".into()]));
        assert!(row.control_channel);

        // Without a live channel both fields are cleared.
        assert!(store.refresh_live_control("parent-a", false, None));
        let row = store.get("parent-a", "child-1").unwrap();
        assert_eq!(row.capabilities, None);
        assert!(!row.control_channel);
    }

    #[test]
    fn live_refresh_ignores_child_without_control_id() {
        let mut store = SubagentsStore::default();
        let mut update = upsert("child-1", SubagentStatus::Running);
        update.control_id = Some(None);
        update.capabilities = Some(Some(vec!["stop".into()]));
        store.upsert("parent-a", update, "2026-01-01T00:00:00.000Z");
        assert!(store.refresh_live_control("parent-a", true, Some(&HashMap::new())));
        let row = store.get("parent-a", "child-1").unwrap();
        assert_eq!(row.capabilities, None);
        assert!(!row.control_channel);
    }

    #[test]
    fn resolve_upsert_drops_control_offer_for_new_run_or_terminal_status() {
        let mut store = SubagentsStore::default();
        let mut first = upsert("child-1", SubagentStatus::Running);
        first.control_id = Some(Some("run-1".into()));
        first.capabilities = Some(Some(vec!["stop".into()]));
        store.upsert("parent-a", first, "2026-01-01T00:00:00.000Z");
        let mut entries = HashMap::new();
        entries.insert("run-1".to_string(), vec!["stop".to_string()]);
        store.refresh_live_control("parent-a", true, Some(&entries));

        // A presentation-only update keeps the refreshed offer.
        let presentation = SubagentUpsert {
            id: "child-1".into(),
            provider: "pi".into(),
            subtitle: Some(Some("scout".into())),
            ..SubagentUpsert::default()
        };
        let kept = store.upsert("parent-a", presentation, "2026-01-01T00:00:01.000Z");
        assert_eq!(kept.capabilities, Some(vec!["stop".into()]));
        assert!(kept.control_channel);

        // Terminal status clears the stale offer and channel.
        let mut done = upsert("child-1", SubagentStatus::Completed);
        done.control_id = None;
        done.capabilities = None;
        let terminal = store.upsert("parent-a", done, "2026-01-01T00:00:02.000Z");
        assert_eq!(terminal.capabilities, None);
        assert!(!terminal.control_channel);

        // A new control id on a fresh running row also starts clear.
        let mut second = upsert("child-1", SubagentStatus::Running);
        second.control_id = Some(Some("run-2".into()));
        second.capabilities = None;
        store.refresh_live_control("parent-a", true, Some(&entries));
        let renewed = store.upsert("parent-a", second, "2026-01-01T00:00:03.000Z");
        assert_eq!(renewed.capabilities, None);
        assert!(!renewed.control_channel);
    }
}
