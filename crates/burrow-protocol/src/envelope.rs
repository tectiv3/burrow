//! Frame-level envelopes in both directions.

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};

use crate::hello::{DeviceAlg, Hello};

/// A parsed inbound text frame.
#[derive(Debug, Clone, PartialEq)]
pub enum Inbound {
    Hello(Box<Hello>),
    /// The bare liveness ping. Its first use claims the socket lease.
    Ping,
    /// Voice only; carries `isRecording`.
    RecordingState(Value),
    /// The inner `message` of a session frame, still unvalidated.
    Session(Value),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InboundError {
    /// Not JSON, or not an object with a string `type`.
    Malformed(String),
    /// A JSON object whose `type` names no frame kind.
    UnknownFrame(String),
    /// A `hello` that does not validate.
    InvalidHello(String),
}

impl std::fmt::Display for InboundError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            InboundError::Malformed(why) => f.write_str(why),
            InboundError::UnknownFrame(kind) => write!(f, "Unknown frame type '{kind}'"),
            InboundError::InvalidHello(why) => write!(f, "Invalid hello: {why}"),
        }
    }
}

impl std::error::Error for InboundError {}

/// Parses one inbound text frame.
pub fn parse_inbound(text: &str) -> Result<Inbound, InboundError> {
    let value: Value =
        serde_json::from_str(text).map_err(|err| InboundError::Malformed(err.to_string()))?;
    let Value::Object(mut frame) = value else {
        return Err(InboundError::Malformed("Expected a JSON object".into()));
    };
    let kind = match frame.get("type") {
        Some(Value::String(kind)) => kind.clone(),
        _ => return Err(InboundError::Malformed("Missing frame type".into())),
    };
    match kind.as_str() {
        "hello" => Hello::from_frame(Value::Object(frame))
            .map(|hello| Inbound::Hello(Box::new(hello)))
            .map_err(InboundError::InvalidHello),
        "ping" => Ok(Inbound::Ping),
        "recording_state" => Ok(Inbound::RecordingState(Value::Object(frame))),
        "session" => match frame.remove("message") {
            Some(message @ Value::Object(_)) => Ok(Inbound::Session(message)),
            _ => Err(InboundError::Malformed(
                "Session frame without a message object".into(),
            )),
        },
        _ => Err(InboundError::UnknownFrame(kind)),
    }
}

/// The `type` of a correlated failure.
pub const RPC_ERROR: &str = "rpc_error";

/// `{"type":"session","message":{"type":kind,"payload":payload}}`.
pub fn session(kind: &str, payload: impl Serialize) -> Value {
    json!({
        "type": "session",
        "message": { "type": kind, "payload": payload },
    })
}

/// The bare reply to a bare `ping`.
pub fn pong() -> Value {
    json!({ "type": "pong" })
}

pub const HELLO_CHALLENGE: &str = "hello.challenge";
pub const HELLO_PROOF: &str = "hello.proof";
pub const HELLO_REJECTED: &str = "hello.rejected";

/// Why a hello was refused (`hello.rejected.reason`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RejectReason {
    PasswordRequired,
    IncorrectPassword,
    IncompatibleProtocol,
    AuthRequired,
    InvalidCredential,
    CredentialRevoked,
    InvalidInvite,
    InviteExpired,
    InviteUsed,
    AccountRevoked,
}

impl RejectReason {
    pub fn as_str(self) -> &'static str {
        match self {
            RejectReason::PasswordRequired => "password_required",
            RejectReason::IncorrectPassword => "incorrect_password",
            RejectReason::IncompatibleProtocol => "incompatible_protocol",
            RejectReason::AuthRequired => "auth_required",
            RejectReason::InvalidCredential => "invalid_credential",
            RejectReason::CredentialRevoked => "credential_revoked",
            RejectReason::InvalidInvite => "invalid_invite",
            RejectReason::InviteExpired => "invite_expired",
            RejectReason::InviteUsed => "invite_used",
            RejectReason::AccountRevoked => "account_revoked",
        }
    }

    /// What the client may retry with (`AccessService.acceptedAuthMethods`).
    pub fn accepts(self, password_configured: bool) -> &'static [&'static str] {
        match self {
            RejectReason::PasswordRequired | RejectReason::IncorrectPassword => &["password"],
            RejectReason::AuthRequired
            | RejectReason::InvalidCredential
            | RejectReason::CredentialRevoked => {
                if password_configured {
                    &["password", "device_auth", "invite"]
                } else {
                    &["device_auth", "invite"]
                }
            }
            RejectReason::InvalidInvite
            | RejectReason::InviteExpired
            | RejectReason::InviteUsed => &["invite"],
            RejectReason::AccountRevoked => &["device_auth", "invite"],
            RejectReason::IncompatibleProtocol => &[],
        }
    }
}

/// `hello.rejected.action`, shape of an `open_url` action
/// (`HelloRejectedOpenUrlActionSchema`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HelloRejectedAction {
    #[serde(rename = "type")]
    pub kind: HelloRejectedActionType,
    pub url: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HelloRejectedActionType {
    #[default]
    OpenUrl,
}

impl HelloRejectedAction {
    pub fn open_url(url: impl Into<String>, label: Option<impl Into<String>>) -> Self {
        Self {
            kind: HelloRejectedActionType::OpenUrl,
            url: url.into(),
            label: label.map(Into::into),
        }
    }

    pub fn into_value(self) -> Value {
        serde_json::to_value(self).expect("action serializes")
    }
}

/// The bare frame sent before closing a refused socket. This legacy one-argument
/// form keeps the old `["password"]` accepts list for callers that predate the
/// access-control reasons; new callers use [`hello_rejected_with`].
pub fn hello_rejected(reason: RejectReason) -> Value {
    json!({ "type": HELLO_REJECTED, "reason": reason.as_str(), "accepts": ["password"] })
}

/// A `hello.rejected` frame with Paseo's full shape. `accepts` is serialized
/// verbatim; `message` and `action` are omitted when absent.
pub fn hello_rejected_with(
    reason: RejectReason,
    accepts: &[&str],
    message: Option<&str>,
    action: Option<Value>,
) -> Value {
    let mut frame = Map::new();
    frame.insert("type".into(), HELLO_REJECTED.into());
    frame.insert("reason".into(), reason.as_str().into());
    frame.insert(
        "accepts".into(),
        Value::Array(accepts.iter().map(|value| (*value).into()).collect()),
    );
    if let Some(message) = message {
        frame.insert("message".into(), message.into());
    }
    if let Some(action) = action {
        frame.insert("action".into(), action);
    }
    Value::Object(frame)
}

/// `hello.challenge` payload. `serverId` is optional in the schema for older
/// daemons, but [`hello_challenge`] always emits it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HelloChallenge {
    pub nonce: String,
    pub daemon_public_key_b64: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub server_id: Option<String>,
}

impl HelloChallenge {
    pub fn frame(&self) -> Value {
        let mut frame = serde_json::to_value(self).expect("challenge serializes");
        frame["type"] = HELLO_CHALLENGE.into();
        frame
    }
}

/// The daemon's `hello.challenge` frame, with `serverId` always present.
pub fn hello_challenge(
    nonce: impl Into<String>,
    daemon_public_key_b64: impl Into<String>,
    server_id: impl Into<String>,
) -> Value {
    HelloChallenge {
        nonce: nonce.into(),
        daemon_public_key_b64: daemon_public_key_b64.into(),
        server_id: Some(server_id.into()),
    }
    .frame()
}

/// `hello.proof` payload (`WSHelloProofMessageSchema`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HelloProof {
    pub alg: DeviceAlg,
    pub signature_b64: String,
}

impl HelloProof {
    pub fn from_frame(value: Value) -> Result<Self, String> {
        if value.get("type").and_then(Value::as_str) != Some(HELLO_PROOF) {
            return Err("expected a hello.proof frame".into());
        }
        serde_json::from_value(value).map_err(|err| err.to_string())
    }

    pub fn frame(&self) -> Value {
        let mut frame = serde_json::to_value(self).expect("proof serializes");
        frame["type"] = HELLO_PROOF.into();
        frame
    }
}

/// The client's `hello.proof` frame with the only supported algorithm.
pub fn hello_proof(signature_b64: impl Into<String>) -> Value {
    HelloProof {
        alg: DeviceAlg::Ed25519,
        signature_b64: signature_b64.into(),
    }
    .frame()
}

/// A correlated failure: `rpc_error`.
pub fn rpc_error(request_id: &str, request_type: Option<&str>, error: &str, code: &str) -> Value {
    let mut payload = Map::new();
    payload.insert("requestId".into(), request_id.into());
    if let Some(request_type) = request_type {
        payload.insert("requestType".into(), request_type.into());
    }
    payload.insert("error".into(), error.into());
    payload.insert("code".into(), code.into());
    session(RPC_ERROR, Value::Object(payload))
}

/// An uncorrelated failure: `status{status:"error"}`. It never closes the socket.
pub fn status_error(message: &str) -> Value {
    session("status", json!({ "status": "error", "message": message }))
}

/// The `requestId` of an inbound session message, if it has a string one.
pub fn request_id(message: &Value) -> Option<&str> {
    message.get("requestId").and_then(Value::as_str)
}

/// A session message as a client sends it: flat, with the arguments next to
/// `type`. The counterpart of [`parse_inbound`].
pub fn request_frame(message: Value) -> Value {
    json!({ "type": "session", "message": message })
}

/// The session message inside a frame. A bare frame is its own message.
pub fn unwrap_session(frame: &Value) -> &Value {
    if frame["type"] == "session" {
        &frame["message"]
    } else {
        frame
    }
}

/// The `requestId` a reply echoes, inside its `payload`. The counterpart of
/// [`request_id`].
pub fn reply_request_id(message: &Value) -> Option<&str> {
    message
        .get("payload")
        .and_then(|payload| payload.get("requestId"))
        .and_then(Value::as_str)
}

/// What a client reads from an `rpc_error` payload. The counterpart of
/// [`rpc_error`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RpcFailure {
    pub code: Option<String>,
    pub message: String,
}

impl RpcFailure {
    pub fn from_payload(payload: &Value) -> Self {
        Self {
            code: payload["code"].as_str().map(str::to_string),
            message: payload["error"]
                .as_str()
                .unwrap_or("request failed")
                .to_string(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_each_frame_kind() {
        assert_eq!(parse_inbound(r#"{"type":"ping"}"#), Ok(Inbound::Ping));
        let Ok(Inbound::Session(message)) = parse_inbound(
            r#"{"type":"session","message":{"type":"fetch_agents_request","requestId":"r1"}}"#,
        ) else {
            panic!("session frame")
        };
        assert_eq!(request_id(&message), Some("r1"));
        assert!(matches!(
            parse_inbound("this is not json"),
            Err(InboundError::Malformed(_))
        ));
        assert!(matches!(
            parse_inbound(r#"{"type":"nope"}"#),
            Err(InboundError::UnknownFrame(_))
        ));
    }

    #[test]
    fn outbound_session_messages_nest_the_payload() {
        let frame = session("pong", json!({"requestId": "r1"}));
        assert_eq!(frame["type"], "session");
        assert_eq!(frame["message"]["type"], "pong");
        assert_eq!(frame["message"]["payload"]["requestId"], "r1");
        let error = rpc_error("r2", Some("x"), "nope", "unknown_schema");
        assert_eq!(error["message"]["payload"]["code"], "unknown_schema");
    }

    #[test]
    fn a_client_reads_what_the_daemon_writes() {
        let error = rpc_error("r2", Some("x"), "nope", "unknown_schema");
        let message = unwrap_session(&error);
        assert_eq!(message["type"], RPC_ERROR);
        assert_eq!(reply_request_id(message), Some("r2"));
        assert_eq!(
            RpcFailure::from_payload(&message["payload"]),
            RpcFailure {
                code: Some("unknown_schema".into()),
                message: "nope".into()
            }
        );
        assert_eq!(
            RpcFailure::from_payload(&json!({})),
            RpcFailure {
                code: None,
                message: "request failed".into()
            }
        );
    }

    #[test]
    fn a_daemon_reads_what_the_client_writes() {
        let frame = request_frame(json!({"type": "fetch_agents_request", "requestId": "r1"}));
        let Ok(Inbound::Session(message)) = parse_inbound(&frame.to_string()) else {
            panic!("session frame")
        };
        assert_eq!(request_id(&message), Some("r1"));
        assert_eq!(unwrap_session(&json!({"type": "pong"}))["type"], "pong");
    }

    #[test]
    fn every_reject_reason_has_its_wire_name() {
        let cases = [
            (RejectReason::PasswordRequired, "password_required"),
            (RejectReason::IncorrectPassword, "incorrect_password"),
            (RejectReason::IncompatibleProtocol, "incompatible_protocol"),
            (RejectReason::AuthRequired, "auth_required"),
            (RejectReason::InvalidCredential, "invalid_credential"),
            (RejectReason::CredentialRevoked, "credential_revoked"),
            (RejectReason::InvalidInvite, "invalid_invite"),
            (RejectReason::InviteExpired, "invite_expired"),
            (RejectReason::InviteUsed, "invite_used"),
            (RejectReason::AccountRevoked, "account_revoked"),
        ];
        for (reason, expected) in cases {
            assert_eq!(reason.as_str(), expected);
        }
    }

    #[test]
    fn accepts_matrix_matches_paseo() {
        for reason in [
            RejectReason::PasswordRequired,
            RejectReason::IncorrectPassword,
        ] {
            assert_eq!(reason.accepts(true), &["password"]);
            assert_eq!(reason.accepts(false), &["password"]);
        }
        for reason in [
            RejectReason::AuthRequired,
            RejectReason::InvalidCredential,
            RejectReason::CredentialRevoked,
        ] {
            assert_eq!(reason.accepts(true), &["password", "device_auth", "invite"]);
            assert_eq!(reason.accepts(false), &["device_auth", "invite"]);
        }
        for reason in [
            RejectReason::InvalidInvite,
            RejectReason::InviteExpired,
            RejectReason::InviteUsed,
        ] {
            assert_eq!(reason.accepts(true), &["invite"]);
        }
        assert_eq!(
            RejectReason::AccountRevoked.accepts(true),
            &["device_auth", "invite"]
        );
        assert_eq!(
            RejectReason::IncompatibleProtocol.accepts(true),
            &[] as &[&str]
        );
    }

    #[test]
    fn legacy_rejected_frame_is_unchanged() {
        assert_eq!(
            hello_rejected(RejectReason::IncorrectPassword),
            json!({
                "type": "hello.rejected",
                "reason": "incorrect_password",
                "accepts": ["password"],
            })
        );
    }

    #[test]
    fn rejected_frame_carries_optional_message_and_action() {
        let action = HelloRejectedAction::open_url("https://example.test/help", Some("Help"));
        let frame = hello_rejected_with(
            RejectReason::AuthRequired,
            RejectReason::AuthRequired.accepts(false),
            Some("An invite is required"),
            Some(action.into_value()),
        );
        assert_eq!(
            frame,
            json!({
                "type": "hello.rejected",
                "reason": "auth_required",
                "accepts": ["device_auth", "invite"],
                "message": "An invite is required",
                "action": {
                    "type": "open_url",
                    "url": "https://example.test/help",
                    "label": "Help",
                },
            })
        );
        let bare = hello_rejected_with(
            RejectReason::InvalidCredential,
            &["device_auth"],
            None,
            None,
        );
        assert_eq!(
            bare,
            json!({
                "type": "hello.rejected",
                "reason": "invalid_credential",
                "accepts": ["device_auth"],
            })
        );
        assert!(bare.get("message").is_none());
        assert!(bare.get("action").is_none());
    }

    #[test]
    fn challenge_and_proof_round_trip() {
        let challenge = hello_challenge("nonce-b64", "daemon-key-b64", "srv_abc");
        assert_eq!(
            challenge,
            json!({
                "type": "hello.challenge",
                "nonce": "nonce-b64",
                "daemonPublicKeyB64": "daemon-key-b64",
                "serverId": "srv_abc",
            })
        );
        let parsed: HelloChallenge = serde_json::from_value(challenge).unwrap();
        assert_eq!(parsed.server_id.as_deref(), Some("srv_abc"));
        assert_eq!(parsed.frame()["type"], "hello.challenge");

        let proof = hello_proof("signature-b64");
        assert_eq!(
            proof,
            json!({
                "type": "hello.proof",
                "alg": "ed25519",
                "signatureB64": "signature-b64",
            })
        );
        let parsed = HelloProof::from_frame(proof.clone()).unwrap();
        assert_eq!(parsed.alg, DeviceAlg::Ed25519);
        assert_eq!(parsed.signature_b64, "signature-b64");
        assert_eq!(parsed.frame(), proof);
        assert!(
            HelloProof::from_frame(
                json!({"type": "hello.proof", "alg": "x25519", "signatureB64": "x"})
            )
            .is_err()
        );
        assert!(
            HelloProof::from_frame(json!({"type": "ping", "alg": "ed25519", "signatureB64": "x"}))
                .is_err()
        );
    }
}
