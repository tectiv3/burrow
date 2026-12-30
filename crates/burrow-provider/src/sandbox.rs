//! What the daemon knows about its sandbox, from the environment its
//! launcher set. Setting `PASEO_SANDBOX=seatbelt` by hand does not sandbox
//! the process: it bypasses the direct-start guard and disables or weakens
//! providers' own sandboxes, so only the launcher may set it. Status and
//! process-table queries read the same claim.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

pub const SANDBOX_ENV: &str = "PASEO_SANDBOX";
pub const SANDBOX_HASH_ENV: &str = "PASEO_SANDBOX_HASH";
pub const PS_HELPER_ENV: &str = "PASEO_PS_HELPER";
pub const PS_HELPER_MISSING: &str = "PASEO_PS_HELPER must be an absolute path when PASEO_SANDBOX=seatbelt; refusing to fall back to ps.";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SandboxMode {
    Seatbelt,
    Off,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SandboxState {
    pub mode: SandboxMode,
    pub hash: Option<String>,
}

impl Default for SandboxState {
    fn default() -> Self {
        Self {
            mode: SandboxMode::Off,
            hash: None,
        }
    }
}

impl SandboxState {
    pub fn seatbelt(hash: Option<String>) -> Self {
        Self {
            mode: SandboxMode::Seatbelt,
            hash,
        }
    }

    pub fn is_seatbelt(&self) -> bool {
        self.mode == SandboxMode::Seatbelt
    }
}

pub fn state_from_values(sandbox: Option<&str>, hash: Option<&str>) -> SandboxState {
    if sandbox != Some("seatbelt") {
        return SandboxState::default();
    }
    let hash = hash.filter(|h| !h.is_empty()).map(str::to_string);
    SandboxState::seatbelt(hash)
}

pub fn read_sandbox_state_map(env: &BTreeMap<String, String>) -> SandboxState {
    state_from_values(
        env.get(SANDBOX_ENV).map(String::as_str),
        env.get(SANDBOX_HASH_ENV).map(String::as_str),
    )
}

pub fn read_sandbox_state() -> SandboxState {
    let sandbox = std::env::var(SANDBOX_ENV).ok();
    let hash = std::env::var(SANDBOX_HASH_ENV).ok();
    state_from_values(sandbox.as_deref(), hash.as_deref())
}

pub fn is_seatbelt_sandboxed() -> bool {
    read_sandbox_state().is_seatbelt()
}

/// The command the daemon's process queries run, from a known state and
/// helper value. Outside the sandbox it is `ps`; inside it must be the
/// absolute helper, because `/bin/ps` is setuid and cannot run under Seatbelt.
pub fn process_table_command_for(
    state: &SandboxState,
    helper: Option<&str>,
) -> Result<String, String> {
    if !state.is_seatbelt() {
        return Ok("ps".into());
    }
    let helper = helper.map(str::trim).filter(|h| !h.is_empty());
    match helper {
        Some(helper) if std::path::Path::new(helper).is_absolute() => Ok(helper.to_string()),
        _ => Err(PS_HELPER_MISSING.into()),
    }
}

pub fn process_table_command() -> Result<String, String> {
    let state = read_sandbox_state();
    let helper = std::env::var(PS_HELPER_ENV).ok();
    process_table_command_for(&state, helper.as_deref())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn outside_the_sandbox_ps_is_used_whatever_the_helper_says() {
        let off = SandboxState::default();
        assert_eq!(process_table_command_for(&off, None).unwrap(), "ps");
        assert_eq!(
            process_table_command_for(&off, Some("/tmp/evil")).unwrap(),
            "ps"
        );
        let forged = state_from_values(Some("off"), None);
        assert_eq!(
            process_table_command_for(&forged, Some("/tmp/evil")).unwrap(),
            "ps"
        );
    }

    #[test]
    fn inside_the_sandbox_the_helper_is_absolute_or_it_fails_closed() {
        let state = SandboxState::seatbelt(Some("hash".into()));
        assert_eq!(
            process_table_command_for(&state, Some("/x/paseo-ps")).unwrap(),
            "/x/paseo-ps"
        );
        for helper in [None, Some(""), Some("   "), Some("bin/paseo-ps")] {
            let error = process_table_command_for(&state, helper).unwrap_err();
            assert!(
                error.contains("PASEO_PS_HELPER must be an absolute path"),
                "{error}"
            );
        }
    }

    #[test]
    fn state_is_off_without_the_claim_and_carries_the_hash_with_it() {
        assert_eq!(state_from_values(None, Some("h")), SandboxState::default());
        assert_eq!(
            state_from_values(Some("off"), Some("h")),
            SandboxState::default()
        );
        assert_eq!(
            state_from_values(Some("seatbelt"), Some("abcdef0123456789")),
            SandboxState::seatbelt(Some("abcdef0123456789".into()))
        );
        assert_eq!(
            state_from_values(Some("seatbelt"), Some("")),
            SandboxState::seatbelt(None)
        );
        assert_eq!(
            state_from_values(Some("seatbelt"), None),
            SandboxState::seatbelt(None)
        );
    }
}
