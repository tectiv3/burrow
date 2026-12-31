//! The Paseo daemon WebSocket protocol, version 1, as Burrow speaks it.
//!
//! The wire is one JSON object per text frame, plus a few binary frame kinds
//! (terminal I/O, file transfer). Three envelope shapes exist:
//!
//! * bare frames: `hello`, `ping`/`pong`, `recording_state`, `hello.rejected`;
//! * inbound session frames: `{"type":"session","message":{"type":..,"requestId":..,<args>}}`,
//!   flat, with the arguments next to `type`;
//! * outbound session frames: `{"type":"session","message":{"type":..,"payload":{..}}}`,
//!   where `requestId` and `subscriptionId` live inside `payload`.
//!
//! This crate holds the parts of the protocol that are rules rather than
//! data (reply naming, close codes, error codes) and typed payloads for the
//! messages Burrow produces. Everything else stays `serde_json::Value`
//! until a phase needs it typed. See `docs/burrow/migration-audit.md` and the generated
//! `crates/paseo-protocol` sidecar.

#![forbid(unsafe_code)]

pub mod access;
pub mod barrier;
pub mod checkout_commits;
pub mod codes;
pub mod daemon_status;
pub mod directory;
pub mod envelope;
pub mod file_transfer;
pub mod frame_transport;
pub mod hello;
pub mod labels;
pub mod metrics;
pub mod notices;
pub mod queue;
pub mod reply;
pub mod routing;
pub mod server_info;
pub mod steer;
pub mod subagents;
pub mod synced;
pub mod terminal;
pub mod timeline;
pub mod usage;

/// The protocol version in `hello.protocolVersion` and `server_info`. The
/// daemon refuses anything lower; there has never been a higher one.
pub const PROTOCOL_VERSION: u32 = 1;
