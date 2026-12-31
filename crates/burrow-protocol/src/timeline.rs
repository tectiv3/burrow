//! Agent timelines: history reads and live stream envelopes.
//!
//! A timeline is an ordered list of canonical rows per agent. Each row has a
//! `seq` that grows by one, starting at 1 within an `epoch`; the epoch is a
//! UUID that changes when the daemon rebuilds the timeline. History reads
//! return *projected* entries (tool-call lifecycles and text chunks folded
//! together), live `agent_stream` frames carry canonical rows.

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::directory::AgentSnapshot;
use crate::metrics::AgentMetric;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TimelineCursor {
    pub epoch: String,
    pub seq: u64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Direction {
    #[default]
    Tail,
    Before,
    After,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Projection {
    #[default]
    Projected,
    Canonical,
}

pub const USER_MESSAGE_TYPE: &str = "user_message";
pub const ASSISTANT_MESSAGE_TYPE: &str = "assistant_message";

/// A `user_message` timeline item, including the fork's `undelivered`
/// flag for a steer the turn ended without reading.
#[derive(Debug, Clone, PartialEq)]
pub struct UserMessageItem {
    pub text: String,
    pub message_id: Option<String>,
    pub client_message_id: Option<String>,
    pub images: Option<Vec<Value>>,
    /// Non-image attachments as sent, kept for clients that render files.
    pub attachments: Option<Vec<Value>>,
    pub author: Option<Value>,
    pub undelivered: Option<bool>,
}

impl Serialize for UserMessageItem {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        #[derive(Serialize)]
        #[serde(rename_all = "camelCase")]
        struct Wire<'a> {
            #[serde(rename = "type")]
            kind: &'static str,
            text: &'a str,
            #[serde(skip_serializing_if = "Option::is_none")]
            message_id: Option<&'a str>,
            #[serde(skip_serializing_if = "Option::is_none")]
            client_message_id: Option<&'a str>,
            #[serde(skip_serializing_if = "Option::is_none")]
            images: Option<&'a Vec<Value>>,
            #[serde(skip_serializing_if = "Option::is_none")]
            attachments: Option<&'a Vec<Value>>,
            #[serde(skip_serializing_if = "Option::is_none")]
            author: Option<&'a Value>,
            #[serde(skip_serializing_if = "Option::is_none")]
            undelivered: Option<bool>,
        }
        Wire {
            kind: USER_MESSAGE_TYPE,
            text: &self.text,
            message_id: self.message_id.as_deref(),
            client_message_id: self.client_message_id.as_deref(),
            images: self.images.as_ref(),
            attachments: self.attachments.as_ref(),
            author: self.author.as_ref(),
            undelivered: self.undelivered,
        }
        .serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for UserMessageItem {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Wire {
            #[serde(rename = "type", default)]
            kind: Option<String>,
            text: String,
            #[serde(default)]
            message_id: Option<String>,
            #[serde(default)]
            client_message_id: Option<String>,
            #[serde(default)]
            images: Option<Vec<Value>>,
            #[serde(default)]
            attachments: Option<Vec<Value>>,
            #[serde(default)]
            author: Option<Value>,
            #[serde(default)]
            undelivered: Option<bool>,
        }
        let wire = Wire::deserialize(deserializer)?;
        if let Some(kind) = &wire.kind
            && kind != USER_MESSAGE_TYPE
        {
            return Err(serde::de::Error::custom(format!(
                "expected {USER_MESSAGE_TYPE} item, got {kind}"
            )));
        }
        Ok(Self {
            text: wire.text,
            message_id: wire.message_id,
            client_message_id: wire.client_message_id,
            images: wire.images,
            attachments: wire.attachments,
            author: wire.author,
            undelivered: wire.undelivered,
        })
    }
}

/// An `assistant_message` timeline item, including the fork's
/// `systemError` flag for a daemon-generated error row.
#[derive(Debug, Clone, PartialEq)]
pub struct AssistantMessageItem {
    pub text: String,
    pub message_id: Option<String>,
    pub system_error: Option<bool>,
}

impl Serialize for AssistantMessageItem {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        #[derive(Serialize)]
        #[serde(rename_all = "camelCase")]
        struct Wire<'a> {
            #[serde(rename = "type")]
            kind: &'static str,
            text: &'a str,
            #[serde(skip_serializing_if = "Option::is_none")]
            message_id: Option<&'a str>,
            #[serde(skip_serializing_if = "Option::is_none")]
            system_error: Option<bool>,
        }
        Wire {
            kind: ASSISTANT_MESSAGE_TYPE,
            text: &self.text,
            message_id: self.message_id.as_deref(),
            system_error: self.system_error,
        }
        .serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for AssistantMessageItem {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Wire {
            #[serde(rename = "type", default)]
            kind: Option<String>,
            text: String,
            #[serde(default)]
            message_id: Option<String>,
            #[serde(default)]
            system_error: Option<bool>,
        }
        let wire = Wire::deserialize(deserializer)?;
        if let Some(kind) = &wire.kind
            && kind != ASSISTANT_MESSAGE_TYPE
        {
            return Err(serde::de::Error::custom(format!(
                "expected {ASSISTANT_MESSAGE_TYPE} item, got {kind}"
            )));
        }
        Ok(Self {
            text: wire.text,
            message_id: wire.message_id,
            system_error: wire.system_error,
        })
    }
}

/// `FetchAgentTimelineRequestMessageSchema`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FetchTimelineRequest {
    pub request_id: String,
    pub agent_id: String,
    #[serde(default)]
    pub direction: Option<Direction>,
    #[serde(default)]
    pub cursor: Option<TimelineCursor>,
    /// Projected entries, not seqs. 0 means all.
    #[serde(default)]
    pub limit: Option<u64>,
    #[serde(default)]
    pub projection: Option<Projection>,
    #[serde(default)]
    pub merge_window: Option<bool>,
    /// Tail and older pages keep turns whole (Paseo 0.14,
    /// `wholeTurnTimeline`).
    #[serde(default)]
    pub whole_turns: Option<bool>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SeqRange {
    pub start_seq: u64,
    pub end_seq: u64,
}

/// `AgentTimelineEntryPayloadSchema`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TimelineEntry {
    pub provider: String,
    /// An `AgentTimelineItem`: `user_message`, `assistant_message`,
    /// `reasoning`, `tool_call`, `todo`, `error`, `notification`, `compaction`
    /// or `plugin`.
    pub item: Value,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub turn_id: Option<String>,
    pub timestamp: String,
    pub seq_start: u64,
    pub seq_end: u64,
    pub source_seq_ranges: Vec<SeqRange>,
    /// Which folding rules merged rows into this entry:
    /// `assistant_merge`, `reasoning_merge`, `tool_lifecycle`, `identity`.
    pub collapsed: Vec<String>,
    /// Completed-turn metrics stamped on the turn's footer row.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_metrics: Option<Vec<AgentMetric>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TimelineWindow {
    pub min_seq: u64,
    pub max_seq: u64,
    pub next_seq: u64,
}

/// `FetchAgentTimelineResponseMessageSchema.payload`.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct FetchTimelineResponse {
    pub request_id: String,
    pub agent_id: String,
    pub agent: Option<AgentSnapshot>,
    pub direction: Direction,
    pub projection: Projection,
    pub epoch: String,
    pub reset: bool,
    pub stale_cursor: bool,
    pub gap: bool,
    pub window: TimelineWindow,
    pub start_cursor: Option<TimelineCursor>,
    pub end_cursor: Option<TimelineCursor>,
    pub has_older: bool,
    pub has_newer: bool,
    /// Paseo 0.19's: the seq of the chat's latest `provider_switch` row,
    /// where the history its current provider has begins; 0 when it never
    /// switched (`session.ts:9324` at v0.19.1).
    pub active_segment_start_seq: u64,
    pub entries: Vec<TimelineEntry>,
    pub error: Option<String>,
}

/// `agent.timeline.set_subscription.request`: the complete desired set.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TimelineSubscriptionRequest {
    pub request_id: String,
    pub agent_ids: Vec<String>,
}

/// The `agent_stream` payload around one stream event. `seq` and `epoch`
/// are present only for `event.type == "timeline"`.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentStream {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub subscription_id: Option<String>,
    pub agent_id: String,
    pub event: Value,
    pub timestamp: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub seq: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub epoch: Option<String>,
}

#[cfg(test)]
mod item_tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn user_message_undelivered_round_trips_with_the_type_tag() {
        let item: UserMessageItem = serde_json::from_value(json!({
            "type": "user_message", "text": "carry on", "messageId": "m1",
            "clientMessageId": "c1", "undelivered": true,
        }))
        .unwrap();
        assert_eq!(item.undelivered, Some(true));
        assert_eq!(item.message_id.as_deref(), Some("m1"));
        let wire = serde_json::to_value(&item).unwrap();
        assert_eq!(
            wire,
            json!({"type": "user_message", "text": "carry on", "messageId": "m1",
                   "clientMessageId": "c1", "undelivered": true})
        );
        let plain: UserMessageItem = serde_json::from_value(json!({
            "type": "user_message", "text": "hello",
        }))
        .unwrap();
        assert_eq!(plain.undelivered, None);
        let wire = serde_json::to_value(&plain).unwrap();
        assert_eq!(wire, json!({"type": "user_message", "text": "hello"}));
        assert!(
            serde_json::from_value::<UserMessageItem>(json!({
                "type": "assistant_message", "text": "no",
            }))
            .is_err()
        );
    }

    #[test]
    fn assistant_message_system_error_round_trips_with_the_type_tag() {
        let item: AssistantMessageItem = serde_json::from_value(json!({
            "type": "assistant_message", "text": "[System Error] boom",
            "messageId": "t:error", "systemError": true,
        }))
        .unwrap();
        assert_eq!(item.system_error, Some(true));
        assert_eq!(
            serde_json::to_value(&item).unwrap(),
            json!({"type": "assistant_message", "text": "[System Error] boom",
                   "messageId": "t:error", "systemError": true})
        );
        let plain: AssistantMessageItem = serde_json::from_value(json!({
            "type": "assistant_message", "text": "done",
        }))
        .unwrap();
        assert_eq!(plain.system_error, None);
        assert_eq!(
            serde_json::to_value(&plain).unwrap(),
            json!({"type": "assistant_message", "text": "done"})
        );
        assert!(
            serde_json::from_value::<AssistantMessageItem>(json!({
                "type": "user_message", "text": "no",
            }))
            .is_err()
        );
    }
}
