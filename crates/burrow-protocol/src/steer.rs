//! Withdrawing a tracked steer before its provider reads it.

use serde::{Deserialize, Serialize};

pub const WITHDRAW_REQUEST: &str = "agent.steer.withdraw.request";
pub const WITHDRAW_RESPONSE: &str = "agent.steer.withdraw.response";

/// `agent.steer.withdraw.request`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SteerWithdrawRequest {
    pub request_id: String,
    pub agent_id: String,
    pub message_id: String,
}

/// Why a steer withdrawal did not take.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SteerWithdrawReason {
    Read,
    Released,
    NotFound,
    Refused,
    Error,
}

/// `agent.steer.withdraw.response` payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SteerWithdrawResponse {
    pub request_id: String,
    pub agent_id: String,
    pub message_id: String,
    pub withdrawn: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<SteerWithdrawReason>,
    pub error: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn request_and_response_match_the_fork_shapes() {
        let request: SteerWithdrawRequest = serde_json::from_value(json!({
            "type": WITHDRAW_REQUEST, "agentId": "a1", "messageId": "m1",
            "requestId": "r1",
        }))
        .unwrap();
        assert_eq!(
            request,
            SteerWithdrawRequest {
                request_id: "r1".into(),
                agent_id: "a1".into(),
                message_id: "m1".into(),
            }
        );

        let success = SteerWithdrawResponse {
            request_id: "r1".into(),
            agent_id: "a1".into(),
            message_id: "m1".into(),
            withdrawn: true,
            reason: None,
            error: None,
        };
        let wire = serde_json::to_value(&success).unwrap();
        assert_eq!(
            wire,
            json!({"requestId": "r1", "agentId": "a1", "messageId": "m1",
                   "withdrawn": true, "error": null})
        );
        assert_eq!(
            serde_json::from_value::<SteerWithdrawResponse>(wire).unwrap(),
            success
        );

        let refused = SteerWithdrawResponse {
            request_id: "r2".into(),
            agent_id: "a1".into(),
            message_id: "m1".into(),
            withdrawn: false,
            reason: Some(SteerWithdrawReason::NotFound),
            error: Some("no such steer".into()),
        };
        assert_eq!(
            serde_json::to_value(&refused).unwrap(),
            json!({"requestId": "r2", "agentId": "a1", "messageId": "m1",
                   "withdrawn": false, "reason": "not_found", "error": "no such steer"})
        );
        for reason in ["read", "released", "not_found", "refused", "error"] {
            let response: SteerWithdrawResponse = serde_json::from_value(json!({
                "requestId": "r", "agentId": "a", "messageId": "m",
                "withdrawn": false, "reason": reason, "error": null,
            }))
            .unwrap();
            assert_eq!(
                serde_json::to_value(response).unwrap()["reason"],
                json!(reason)
            );
        }
        assert!(
            serde_json::from_value::<SteerWithdrawResponse>(json!({
                "requestId": "r", "agentId": "a", "messageId": "m",
                "withdrawn": false, "reason": "bogus", "error": null,
            }))
            .is_err()
        );
    }
}
