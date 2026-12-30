//! Provider subagent control requests (`agent.provider_subagents.control.request`).
//!
//! Unit 4a implements listing, archive, clear and timeline; this module owns
//! the live control round trip and its refusals.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use burrow_protocol::envelope::session;
use burrow_protocol::provider_subagents::{
    CONTROL_RESPONSE, PROVIDER_SUBAGENT_CONTROL_REFUSAL_CODES, ProviderSubagentAction,
    ProviderSubagentCapability, ProviderSubagentControlCode, ProviderSubagentControlRequest,
    ProviderSubagentControlResponse, ProviderSubagentStatus,
};
use burrow_provider::{SubagentControlAction, SubagentControlOutcome, SubagentStatus};
use serde_json::Value;
use tracing::debug;

use crate::agent_requests::Late;
use crate::daemon::Daemon;

/// The requests this module owns.
pub const KINDS: &[&str] = burrow_protocol::provider_subagents::REQUEST_KINDS;

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SubagentControlTarget {
    pub provider: String,
    pub control_id: Option<String>,
    pub status: Option<ProviderSubagentStatus>,
}

/// The control facts unit 4a's subagent store keeps per row (`controlId`,
/// `provider`, `status`). It is a separate leaf so the live control handler
/// can be tested and used before that store lands.
#[derive(Debug, Default)]
pub struct SubagentControlTargets {
    rows: Mutex<HashMap<(String, String), SubagentControlTarget>>,
}

impl SubagentControlTargets {
    pub fn insert(&self, parent_agent_id: &str, subagent_id: &str, target: SubagentControlTarget) {
        self.rows
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert((parent_agent_id.into(), subagent_id.into()), target);
    }

    pub fn get(&self, parent_agent_id: &str, subagent_id: &str) -> Option<SubagentControlTarget> {
        self.rows
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(&(parent_agent_id.into(), subagent_id.into()))
            .cloned()
    }

    pub fn set_status(
        &self,
        parent_agent_id: &str,
        subagent_id: &str,
        status: ProviderSubagentStatus,
    ) {
        if let Some(target) = self
            .rows
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get_mut(&(parent_agent_id.into(), subagent_id.into()))
        {
            target.status = Some(status);
        }
    }

    pub fn remove_parent(&self, parent_agent_id: &str) {
        self.rows
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .retain(|(parent, _), _| parent != parent_agent_id);
    }
}

/// `None`: the message did not validate.
pub fn handle(
    daemon: &Arc<Daemon>,
    kind: &str,
    message: &Value,
    late: &Late,
) -> Option<Vec<Value>> {
    if kind != burrow_protocol::provider_subagents::CONTROL_REQUEST {
        return None;
    }
    let request: ProviderSubagentControlRequest = serde_json::from_value(message.clone()).ok()?;
    let daemon = daemon.clone();
    let late = late.clone();
    tokio::spawn(async move {
        let _ = late.send(control(&daemon, request).await);
    });
    Some(Vec::new())
}

#[derive(Debug, Default)]
struct ControlResult {
    ok: bool,
    code: Option<ProviderSubagentControlCode>,
    reason: Option<String>,
    status: Option<ProviderSubagentStatus>,
    capabilities: Option<Vec<ProviderSubagentCapability>>,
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
    let Some(target) = daemon
        .subagent_control_targets
        .get(&request.parent_agent_id, &request.subagent_id)
    else {
        return ControlResult::refused(
            Some(ProviderSubagentControlCode::SubagentMissing),
            "This subagent is no longer listed for the agent.",
        );
    };
    let Some(control_id) = target.control_id.clone() else {
        return ControlResult::refused(
            Some(ProviderSubagentControlCode::NoControlId),
            format!(
                "Provider '{}' reports this subagent without a way to control it.",
                target.provider
            ),
        );
    };
    let control = match crate::agents::control_channel(daemon, &request.parent_agent_id) {
        Ok(Some(control)) => control,
        Ok(None) => {
            return ControlResult::refused(
                Some(ProviderSubagentControlCode::NoControlChannel),
                format!(
                    "Provider '{}' does not expose subagent controls.",
                    target.provider
                ),
            );
        }
        Err(error) => return ControlResult::refused(None, error),
    };
    let action = match request.action {
        ProviderSubagentAction::Stop => SubagentControlAction::Stop,
        ProviderSubagentAction::Background => SubagentControlAction::Background,
    };
    let outcome = control.control_subagent(action, &control_id).await;
    let status = match outcome {
        SubagentControlOutcome::Refused { code, reason, .. } => {
            let code = code.as_deref().and_then(parse_refusal_code);
            return ControlResult::refused(code, reason);
        }
        SubagentControlOutcome::Ok { status, .. } => status,
    };
    let mut final_status = to_protocol_status(status);
    let mut capabilities = None;
    match control.list_subagent_controls().await {
        Ok(entries) => {
            if let Some(entry) = entries.into_iter().find(|entry| entry.id == control_id) {
                final_status = to_protocol_status(entry.status);
                capabilities = Some(
                    entry
                        .capabilities
                        .iter()
                        .filter_map(|capability| parse_capability(capability))
                        .collect(),
                );
            }
        }
        Err(error) => {
            debug!(
                %error,
                parent_agent_id = request.parent_agent_id,
                subagent_id = request.subagent_id,
                "Provider subagent control refresh failed"
            );
        }
    }
    daemon.subagent_control_targets.set_status(
        &request.parent_agent_id,
        &request.subagent_id,
        final_status,
    );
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

fn parse_capability(capability: &str) -> Option<ProviderSubagentCapability> {
    Some(match capability {
        "stop" => ProviderSubagentCapability::Stop,
        "background" => ProviderSubagentCapability::Background,
        _ => return None,
    })
}

fn to_protocol_status(status: SubagentStatus) -> ProviderSubagentStatus {
    match status {
        SubagentStatus::Running => ProviderSubagentStatus::Running,
        SubagentStatus::Completed => ProviderSubagentStatus::Completed,
        SubagentStatus::Failed => ProviderSubagentStatus::Failed,
        SubagentStatus::Canceled => ProviderSubagentStatus::Canceled,
    }
}
