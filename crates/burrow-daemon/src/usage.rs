//! Usage report requests (`usage.list_reports`, `provider.usage.list`).
//! Unit 6 implements the handlers; until then every request stays
//! `unknown_schema`.

use std::sync::Arc;

use serde_json::Value;

use crate::agent_requests::Late;
use crate::daemon::Daemon;

/// The requests this module owns.
pub const KINDS: &[&str] = burrow_protocol::usage::REQUEST_KINDS;

/// `None`: the message did not validate or is not implemented yet.
pub fn handle(
    _daemon: &Arc<Daemon>,
    _kind: &str,
    _message: &Value,
    _late: &Late,
) -> Option<Vec<Value>> {
    None
}
