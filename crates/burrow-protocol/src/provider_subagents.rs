//! Provider subagents: the sidechains a provider runs inside an agent.
//!
//! Wire shapes follow Paseo's `ProviderSubagent*` schemas and the
//! `agent.provider_subagents.*` requests, responses and update event.

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::timeline::{Direction, SeqRange, TimelineCursor, TimelineWindow};

pub const LIST_REQUEST: &str = "agent.provider_subagents.list.request";
pub const LIST_RESPONSE: &str = "agent.provider_subagents.list.response";
pub const ARCHIVE_REQUEST: &str = "agent.provider_subagents.archive.request";
pub const ARCHIVE_RESPONSE: &str = "agent.provider_subagents.archive.response";
pub const CLEAR_REQUEST: &str = "agent.provider_subagents.clear.request";
pub const CLEAR_RESPONSE: &str = "agent.provider_subagents.clear.response";
pub const TIMELINE_REQUEST: &str = "agent.provider_subagents.timeline.get.request";
pub const TIMELINE_RESPONSE: &str = "agent.provider_subagents.timeline.get.response";
pub const CONTROL_REQUEST: &str = "agent.provider_subagents.control.request";
pub const CONTROL_RESPONSE: &str = "agent.provider_subagents.control.response";
pub const UPDATE: &str = "agent.provider_subagents.update";

/// Every inbound request kind this module models.
pub const REQUEST_KINDS: &[&str] = &[
    LIST_REQUEST,
    ARCHIVE_REQUEST,
    CLEAR_REQUEST,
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

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ProviderSubagentCapability {
    Stop,
    Background,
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

/// `ProviderSubagentDescriptorPayloadSchema`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderSubagentDescriptor {
    pub id: String,
    pub parent_agent_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_subagent_id: Option<String>,
    pub provider: String,
    pub title: Option<String>,
    pub description: Option<String>,
    pub status: ProviderSubagentStatus,
    pub created_at: String,
    pub updated_at: String,
    pub tool_call_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subtitle: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capabilities: Option<Vec<ProviderSubagentCapability>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub control_channel: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub archived_at: Option<String>,
}

/// `agent.provider_subagents.list.request`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderSubagentListRequest {
    pub request_id: String,
    pub parent_agent_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub include_archived: Option<bool>,
}

/// `agent.provider_subagents.list.response` payload.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderSubagentListResponse {
    pub request_id: String,
    pub parent_agent_id: String,
    pub subagents: Vec<ProviderSubagentDescriptor>,
    pub error: Option<String>,
}

/// `agent.provider_subagents.archive.request`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderSubagentArchiveRequest {
    pub request_id: String,
    pub parent_agent_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subagent_ids: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_subagent_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ArchivedProviderSubagent {
    pub subagent_id: String,
    pub archived_at: String,
}

/// `agent.provider_subagents.archive.response` payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderSubagentArchiveResponse {
    pub request_id: String,
    pub parent_agent_id: String,
    pub archived: Vec<ArchivedProviderSubagent>,
    pub skipped_ids: Vec<String>,
    pub error: Option<String>,
}

/// `agent.provider_subagents.clear.request`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderSubagentClearRequest {
    pub request_id: String,
    pub parent_agent_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subagent_ids: Option<Vec<String>>,
}

/// `agent.provider_subagents.clear.response` payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderSubagentClearResponse {
    pub request_id: String,
    pub parent_agent_id: String,
    pub cleared: Vec<String>,
    pub error: Option<String>,
}

/// `agent.provider_subagents.control.request`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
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
    pub capabilities: Option<Vec<ProviderSubagentCapability>>,
}

/// `agent.provider_subagents.timeline.get.request`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderSubagentTimelineRequest {
    pub request_id: String,
    pub parent_agent_id: String,
    pub subagent_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub direction: Option<Direction>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<TimelineCursor>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<u64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ProviderSubagentTimelineProjection {
    Projected,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderSubagentTimelineRow {
    pub item: Value,
    pub timestamp: String,
    pub seq: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seq_start: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seq_end: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_seq_ranges: Option<Vec<SeqRange>>,
}

/// `agent.provider_subagents.timeline.get.response` payload.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderSubagentTimelineResponse {
    pub request_id: String,
    pub parent_agent_id: String,
    pub subagent_id: String,
    pub provider: Option<String>,
    pub direction: Direction,
    pub epoch: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub projection: Option<ProviderSubagentTimelineProjection>,
    pub start_cursor: Option<TimelineCursor>,
    pub end_cursor: Option<TimelineCursor>,
    pub reset: bool,
    pub stale_cursor: bool,
    pub gap: bool,
    pub window: TimelineWindow,
    pub has_older: bool,
    pub has_newer: bool,
    pub descriptor: Option<ProviderSubagentDescriptor>,
    pub rows: Vec<ProviderSubagentTimelineRow>,
    pub error: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderSubagentUpsertUpdate {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subscription_id: Option<String>,
    pub subagent: ProviderSubagentDescriptor,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderSubagentTimelineUpdate {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subscription_id: Option<String>,
    pub parent_agent_id: String,
    pub subagent_id: String,
    pub provider: String,
    pub item: Value,
    pub timestamp: String,
    pub seq: u64,
    pub epoch: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderSubagentRemoveUpdate {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subscription_id: Option<String>,
    pub parent_agent_id: String,
    pub subagent_id: String,
}

/// `agent.provider_subagents.update` payload.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "lowercase")]
pub enum ProviderSubagentUpdate {
    Upsert(ProviderSubagentUpsertUpdate),
    Timeline(ProviderSubagentTimelineUpdate),
    Remove(ProviderSubagentRemoveUpdate),
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn requests_parse_with_their_optional_fields_and_enums() {
        let list: ProviderSubagentListRequest = serde_json::from_value(json!({
            "type": LIST_REQUEST, "requestId": "r1", "parentAgentId": "p1",
            "includeArchived": true,
        }))
        .unwrap();
        assert_eq!(list.include_archived, Some(true));
        let bare: ProviderSubagentListRequest = serde_json::from_value(json!({
            "type": LIST_REQUEST, "requestId": "r2", "parentAgentId": "p1",
        }))
        .unwrap();
        assert_eq!(bare.include_archived, None);

        let archive: ProviderSubagentArchiveRequest = serde_json::from_value(json!({
            "type": ARCHIVE_REQUEST, "requestId": "r3", "parentAgentId": "p1",
            "subagentIds": ["c1"], "parentSubagentId": null,
        }))
        .unwrap();
        assert_eq!(archive.subagent_ids, Some(vec!["c1".into()]));
        assert_eq!(archive.parent_subagent_id, None);

        let clear: ProviderSubagentClearRequest = serde_json::from_value(json!({
            "type": CLEAR_REQUEST, "requestId": "r4", "parentAgentId": "p1",
        }))
        .unwrap();
        assert_eq!(clear.subagent_ids, None);

        let control: ProviderSubagentControlRequest = serde_json::from_value(json!({
            "type": CONTROL_REQUEST, "requestId": "r5", "parentAgentId": "p1",
            "subagentId": "c1", "action": "background",
        }))
        .unwrap();
        assert_eq!(control.action, ProviderSubagentAction::Background);
        assert!(
            serde_json::from_value::<ProviderSubagentControlRequest>(json!({
                "requestId": "r6", "parentAgentId": "p1", "subagentId": "c1", "action": "kill",
            }))
            .is_err()
        );

        let timeline: ProviderSubagentTimelineRequest = serde_json::from_value(json!({
            "type": TIMELINE_REQUEST, "requestId": "r7", "parentAgentId": "p1",
            "subagentId": "c1", "direction": "before", "cursor": {"epoch": "e", "seq": 4},
            "limit": 0,
        }))
        .unwrap();
        assert_eq!(timeline.direction, Some(Direction::Before));
        assert_eq!(timeline.cursor.unwrap().seq, 4);
        assert_eq!(timeline.limit, Some(0));
    }

    #[test]
    fn descriptor_serializes_required_nulls_and_optional_fields() {
        let descriptor: ProviderSubagentDescriptor = serde_json::from_value(json!({
            "id": "c1", "parentAgentId": "p1", "parentSubagentId": null,
            "provider": "pi", "title": null, "description": null, "status": "running",
            "createdAt": "2026-01-01T00:00:00Z", "updatedAt": "2026-01-01T00:00:01Z",
            "toolCallId": null, "cwd": "/tmp/x", "subtitle": null,
            "capabilities": ["stop", "background"], "controlChannel": true,
            "archivedAt": null,
        }))
        .unwrap();
        assert_eq!(descriptor.status, ProviderSubagentStatus::Running);
        assert_eq!(
            descriptor.capabilities,
            Some(vec![
                ProviderSubagentCapability::Stop,
                ProviderSubagentCapability::Background
            ])
        );
        assert_eq!(descriptor.control_channel, Some(true));
        let wire = serde_json::to_value(&descriptor).unwrap();
        assert!(wire["title"].is_null());
        assert!(wire["description"].is_null());
        assert!(wire["toolCallId"].is_null());
        assert_eq!(wire["cwd"], "/tmp/x");
        assert_eq!(wire["capabilities"], json!(["stop", "background"]));
        // Optional nullable fields are left out when absent.
        let thin: ProviderSubagentDescriptor = serde_json::from_value(json!({
            "id": "c2", "parentAgentId": "p1", "provider": "claude",
            "title": "Explore", "description": null, "status": "completed",
            "createdAt": "2026-01-01T00:00:00Z", "updatedAt": "2026-01-01T00:00:01Z",
            "toolCallId": "call-1",
        }))
        .unwrap();
        let wire = serde_json::to_value(&thin).unwrap();
        assert!(!wire.as_object().unwrap().contains_key("parentSubagentId"));
        assert!(!wire.as_object().unwrap().contains_key("cwd"));
        assert!(!wire.as_object().unwrap().contains_key("capabilities"));
        assert!(!wire.as_object().unwrap().contains_key("controlChannel"));
        assert!(!wire.as_object().unwrap().contains_key("archivedAt"));
        assert_eq!(wire["title"], "Explore");
        assert!(wire["description"].is_null());
        assert_eq!(wire["toolCallId"], "call-1");
        // The status vocabulary is closed.
        for status in ["errored", "", "done"] {
            let invalid = json!({
                "id": "c3", "parentAgentId": "p1", "provider": "pi", "title": null,
                "description": null, "status": status,
                "createdAt": "2026-01-01T00:00:00Z", "updatedAt": "2026-01-01T00:00:01Z",
                "toolCallId": null,
            });
            assert!(
                serde_json::from_value::<ProviderSubagentDescriptor>(invalid).is_err(),
                "{status}"
            );
        }
    }

    #[test]
    fn responses_and_update_events_have_paseos_shapes() {
        let list = ProviderSubagentListResponse {
            request_id: "r1".into(),
            parent_agent_id: "p1".into(),
            subagents: vec![],
            error: None,
        };
        assert_eq!(
            serde_json::to_value(&list).unwrap(),
            json!({"requestId": "r1", "parentAgentId": "p1", "subagents": [], "error": null})
        );

        let archive = ProviderSubagentArchiveResponse {
            request_id: "r2".into(),
            parent_agent_id: "p1".into(),
            archived: vec![ArchivedProviderSubagent {
                subagent_id: "c1".into(),
                archived_at: "2026-12-16T00:00:00Z".into(),
            }],
            skipped_ids: vec!["c2".into()],
            error: None,
        };
        assert_eq!(
            serde_json::to_value(&archive).unwrap(),
            json!({"requestId": "r2", "parentAgentId": "p1",
                   "archived": [{"subagentId": "c1", "archivedAt": "2026-12-16T00:00:00Z"}],
                   "skippedIds": ["c2"], "error": null})
        );

        let clear = ProviderSubagentClearResponse {
            request_id: "r3".into(),
            parent_agent_id: "p1".into(),
            cleared: vec!["c1".into()],
            error: None,
        };
        assert_eq!(
            serde_json::to_value(&clear).unwrap(),
            json!({"requestId": "r3", "parentAgentId": "p1", "cleared": ["c1"], "error": null})
        );

        let control: ProviderSubagentControlResponse = serde_json::from_value(json!({
            "requestId": "r4", "parentAgentId": "p1", "subagentId": "c1",
            "action": "stop", "accepted": false,
            "error": "This subagent is no longer listed for the agent.",
            "ok": false, "code": "subagent_missing",
            "reason": "This subagent is no longer listed for the agent.",
        }))
        .unwrap();
        assert_eq!(
            control.code,
            Some(ProviderSubagentControlCode::SubagentMissing)
        );
        let success = ProviderSubagentControlResponse {
            request_id: "r5".into(),
            parent_agent_id: "p1".into(),
            subagent_id: "c1".into(),
            action: ProviderSubagentAction::Stop,
            accepted: Some(true),
            error: None,
            ok: true,
            code: None,
            reason: None,
            status: Some(ProviderSubagentStatus::Canceled),
            capabilities: Some(vec![]),
        };
        assert_eq!(
            serde_json::to_value(&success).unwrap(),
            json!({"requestId": "r5", "parentAgentId": "p1", "subagentId": "c1",
                   "action": "stop", "accepted": true, "error": null, "ok": true,
                   "status": "canceled", "capabilities": []})
        );
        for code in [
            "subagent_missing",
            "no_control_channel",
            "no_control_id",
            "unsupported_version",
        ] {
            assert!(PROVIDER_SUBAGENT_CONTROL_REFUSAL_CODES.contains(&code));
            let response: ProviderSubagentControlResponse = serde_json::from_value(json!({
                "requestId": "r", "parentAgentId": "p", "subagentId": "c",
                "action": "stop", "error": "no", "ok": false, "code": code,
                "reason": "no",
            }))
            .unwrap();
            assert_eq!(serde_json::to_value(response).unwrap()["code"], json!(code));
        }
    }

    #[test]
    fn timeline_response_and_update_kinds_round_trip() {
        let response: ProviderSubagentTimelineResponse = serde_json::from_value(json!({
            "requestId": "r1", "parentAgentId": "p1", "subagentId": "c1",
            "provider": null, "direction": "tail", "epoch": "e1",
            "projection": "projected",
            "startCursor": null, "endCursor": null,
            "reset": false, "staleCursor": false, "gap": false,
            "window": {"minSeq": 0, "maxSeq": 0, "nextSeq": 1},
            "hasOlder": false, "hasNewer": false,
            "descriptor": null,
            "rows": [{
                "item": {"type": "assistant_message", "text": "hi", "systemError": true},
                "timestamp": "2026-01-01T00:00:00Z", "seq": 1,
                "seqStart": 1, "seqEnd": 1,
                "sourceSeqRanges": [{"startSeq": 1, "endSeq": 1}],
            }],
            "error": null,
        }))
        .unwrap();
        assert_eq!(response.provider, None);
        assert_eq!(response.descriptor, None);
        let wire = serde_json::to_value(&response).unwrap();
        assert!(wire["provider"].is_null());
        assert!(wire["descriptor"].is_null());
        assert_eq!(wire["projection"], "projected");
        assert_eq!(wire["rows"][0]["seq"], 1);

        let upsert = ProviderSubagentUpdate::Upsert(ProviderSubagentUpsertUpdate {
            subscription_id: Some("s1".into()),
            subagent: ProviderSubagentDescriptor {
                id: "c1".into(),
                parent_agent_id: "p1".into(),
                parent_subagent_id: None,
                provider: "pi".into(),
                title: None,
                description: None,
                status: ProviderSubagentStatus::Running,
                created_at: "2026-01-01T00:00:00Z".into(),
                updated_at: "2026-01-01T00:00:01Z".into(),
                tool_call_id: None,
                cwd: None,
                subtitle: None,
                capabilities: Some(vec![]),
                control_channel: Some(false),
                archived_at: None,
            },
        });
        let wire = serde_json::to_value(&upsert).unwrap();
        assert_eq!(wire["kind"], "upsert");
        assert_eq!(wire["subscriptionId"], "s1");
        assert_eq!(wire["subagent"]["id"], "c1");
        assert_eq!(
            serde_json::from_value::<ProviderSubagentUpdate>(wire).unwrap(),
            upsert
        );

        let timeline = ProviderSubagentUpdate::Timeline(ProviderSubagentTimelineUpdate {
            subscription_id: None,
            parent_agent_id: "p1".into(),
            subagent_id: "c1".into(),
            provider: "claude".into(),
            item: json!({"type": "assistant_message", "text": "Found it."}),
            timestamp: "2026-07-12T10:00:00Z".into(),
            seq: 4,
            epoch: "e1".into(),
        });
        let wire = serde_json::to_value(&timeline).unwrap();
        assert_eq!(wire["kind"], "timeline");
        assert_eq!(wire["parentAgentId"], "p1");
        assert_eq!(wire["seq"], 4);
        assert_eq!(
            serde_json::from_value::<ProviderSubagentUpdate>(wire).unwrap(),
            timeline
        );

        let remove = ProviderSubagentUpdate::Remove(ProviderSubagentRemoveUpdate {
            subscription_id: None,
            parent_agent_id: "p1".into(),
            subagent_id: "c1".into(),
        });
        let wire = serde_json::to_value(&remove).unwrap();
        assert_eq!(
            wire,
            json!({"kind": "remove", "parentAgentId": "p1", "subagentId": "c1"})
        );
        assert_eq!(
            serde_json::from_value::<ProviderSubagentUpdate>(wire).unwrap(),
            remove
        );
    }
}
