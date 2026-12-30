//! Provider subagents: the child runs a provider keeps inside an agent.
//!
//! Wire shapes follow `packages/protocol/src/messages.ts` at fork-delta
//! (`ProviderSubagentDescriptorPayloadSchema` and the
//! `agent.provider_subagents.*` request/response schemas).

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::timeline::{Direction, SeqRange, TimelineCursor, TimelineWindow};

pub const LIST_REQUEST: &str = "agent.provider_subagents.list.request";
pub const CLEAR_REQUEST: &str = "agent.provider_subagents.clear.request";
pub const ARCHIVE_REQUEST: &str = "agent.provider_subagents.archive.request";
pub const TIMELINE_REQUEST: &str = "agent.provider_subagents.timeline.get.request";
pub const CONTROL_REQUEST: &str = "agent.provider_subagents.control.request";
pub const CONTROL_RESPONSE: &str = "agent.provider_subagents.control.response";
pub const UPDATE: &str = "agent.provider_subagents.update";

/// Every inbound request kind this module models.
pub const REQUEST_KINDS: &[&str] = &[
    LIST_REQUEST,
    CLEAR_REQUEST,
    ARCHIVE_REQUEST,
    TIMELINE_REQUEST,
    CONTROL_REQUEST,
];

/// Machine-readable daemon refusals for a control request; provider
/// refusals carry no code.
pub const PROVIDER_SUBAGENT_CONTROL_REFUSAL_CODES: &[&str] = &[
    "subagent_missing",
    "no_control_channel",
    "no_control_id",
    "unsupported_version",
];

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ProviderSubagentStatus {
    Running,
    Completed,
    Failed,
    Canceled,
}

impl ProviderSubagentStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Running => "running",
            Self::Completed => "completed",
            Self::Failed => "failed",
            Self::Canceled => "canceled",
        }
    }

    pub fn is_terminal(self) -> bool {
        self != Self::Running
    }

    pub fn parse(text: &str) -> Option<Self> {
        Some(match text {
            "running" => Self::Running,
            "completed" => Self::Completed,
            "failed" => Self::Failed,
            "canceled" => Self::Canceled,
            _ => return None,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ProviderSubagentAction {
    Stop,
    Background,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProviderSubagentControlCode {
    SubagentMissing,
    NoControlChannel,
    NoControlId,
    UnsupportedVersion,
}

/// `agent.provider_subagents.control.request`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderSubagentControlRequest {
    pub request_id: String,
    pub parent_agent_id: String,
    pub subagent_id: String,
    pub action: ProviderSubagentAction,
}

/// `agent.provider_subagents.control.response` payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderSubagentControlResponse {
    pub request_id: String,
    pub parent_agent_id: String,
    pub subagent_id: String,
    pub action: ProviderSubagentAction,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub accepted: Option<bool>,
    pub error: Option<String>,
    pub ok: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub code: Option<ProviderSubagentControlCode>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status: Option<ProviderSubagentStatus>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capabilities: Option<Vec<String>>,
}

/// `ProviderSubagentDescriptorPayloadSchema`. Every key is always emitted;
/// nullable fields carry `null`, as the daemon's own payload helper does.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderSubagentDescriptor {
    pub id: String,
    pub parent_agent_id: String,
    pub parent_subagent_id: Option<String>,
    pub provider: String,
    pub title: Option<String>,
    pub description: Option<String>,
    pub status: ProviderSubagentStatus,
    pub created_at: String,
    pub updated_at: String,
    pub tool_call_id: Option<String>,
    pub cwd: Option<String>,
    pub subtitle: Option<String>,
    pub capabilities: Vec<String>,
    pub control_channel: bool,
    pub archived_at: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ListRequest {
    pub parent_agent_id: String,
    pub request_id: String,
    #[serde(default)]
    pub include_archived: Option<bool>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ListResponse {
    pub request_id: String,
    pub parent_agent_id: String,
    pub subagents: Vec<ProviderSubagentDescriptor>,
    pub error: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ClearRequest {
    pub parent_agent_id: String,
    pub request_id: String,
    #[serde(default)]
    pub subagent_ids: Option<Vec<String>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ClearResponse {
    pub request_id: String,
    pub parent_agent_id: String,
    pub cleared: Vec<String>,
    pub error: Option<String>,
}

fn present_nullable<'de, D>(deserializer: D) -> Result<Option<Option<String>>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Ok(Some(Option::<String>::deserialize(deserializer)?))
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ArchiveRequest {
    pub request_id: String,
    pub parent_agent_id: String,
    #[serde(default)]
    pub subagent_ids: Option<Vec<String>>,
    #[serde(default, deserialize_with = "present_nullable")]
    pub parent_subagent_id: Option<Option<String>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ArchivedSubagent {
    pub subagent_id: String,
    pub archived_at: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ArchiveResponse {
    pub request_id: String,
    pub parent_agent_id: String,
    pub archived: Vec<ArchivedSubagent>,
    pub skipped_ids: Vec<String>,
    pub error: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TimelineRequest {
    pub parent_agent_id: String,
    pub subagent_id: String,
    pub request_id: String,
    #[serde(default)]
    pub direction: Option<Direction>,
    #[serde(default)]
    pub cursor: Option<TimelineCursor>,
    #[serde(default)]
    pub limit: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TimelineRow {
    pub item: Value,
    pub timestamp: String,
    pub seq: u64,
    pub seq_start: u64,
    pub seq_end: u64,
    pub source_seq_ranges: Vec<SeqRange>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TimelineResponse {
    pub request_id: String,
    pub parent_agent_id: String,
    pub subagent_id: String,
    pub provider: Option<String>,
    pub direction: Direction,
    pub epoch: String,
    pub projection: &'static str,
    pub start_cursor: Option<TimelineCursor>,
    pub end_cursor: Option<TimelineCursor>,
    pub reset: bool,
    pub stale_cursor: bool,
    pub gap: bool,
    pub window: TimelineWindow,
    pub has_older: bool,
    pub has_newer: bool,
    pub descriptor: Option<ProviderSubagentDescriptor>,
    pub rows: Vec<TimelineRow>,
    pub error: Option<String>,
}

impl TimelineResponse {
    pub fn failed(
        request: &TimelineRequest,
        direction: Direction,
        error: String,
        provider: Option<String>,
        descriptor: Option<ProviderSubagentDescriptor>,
    ) -> Self {
        Self {
            request_id: request.request_id.clone(),
            parent_agent_id: request.parent_agent_id.clone(),
            subagent_id: request.subagent_id.clone(),
            provider,
            direction,
            epoch: String::new(),
            projection: "projected",
            start_cursor: None,
            end_cursor: None,
            reset: false,
            stale_cursor: false,
            gap: false,
            window: TimelineWindow {
                min_seq: 0,
                max_seq: 0,
                next_seq: 0,
            },
            has_older: false,
            has_newer: false,
            descriptor,
            rows: Vec::new(),
            error: Some(error),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn control_request_and_response_use_the_shared_envelope() {
        let request: ProviderSubagentControlRequest = serde_json::from_value(json!({
            "type": CONTROL_REQUEST, "requestId": "r1", "parentAgentId": "p1",
            "subagentId": "c1", "action": "background",
        }))
        .unwrap();
        assert_eq!(request.action, ProviderSubagentAction::Background);
        assert!(
            serde_json::from_value::<ProviderSubagentControlRequest>(json!({
                "requestId": "r2", "parentAgentId": "p1", "subagentId": "c1", "action": "kill",
            }))
            .is_err()
        );
        let success = ProviderSubagentControlResponse {
            request_id: "r1".into(),
            parent_agent_id: "p1".into(),
            subagent_id: "c1".into(),
            action: ProviderSubagentAction::Stop,
            accepted: Some(true),
            error: None,
            ok: true,
            code: None,
            reason: None,
            status: Some(ProviderSubagentStatus::Canceled),
            capabilities: Some(vec!["stop".into()]),
        };
        assert_eq!(
            serde_json::to_value(&success).unwrap(),
            json!({
                "requestId": "r1", "parentAgentId": "p1", "subagentId": "c1",
                "action": "stop", "accepted": true, "error": null, "ok": true,
                "status": "canceled", "capabilities": ["stop"],
            })
        );
        for code in PROVIDER_SUBAGENT_CONTROL_REFUSAL_CODES {
            let refused: ProviderSubagentControlResponse = serde_json::from_value(json!({
                "requestId": "r", "parentAgentId": "p", "subagentId": "c",
                "action": "stop", "accepted": false, "error": "no", "ok": false,
                "code": code, "reason": "no",
            }))
            .unwrap();
            assert_eq!(serde_json::to_value(refused).unwrap()["code"], json!(code));
        }
        assert_eq!(
            serde_json::to_value(ProviderSubagentControlCode::UnsupportedVersion).unwrap(),
            json!("unsupported_version")
        );
    }
}
