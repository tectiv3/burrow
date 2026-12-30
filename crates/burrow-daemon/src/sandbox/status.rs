//! Sandbox state as status reports show it: what this process runs under,
//! what `sandbox.json` would start, and whether a restart is needed.

use std::collections::BTreeMap;

use burrow_provider::sandbox::{SandboxMode, SandboxState, read_sandbox_state_map};
use serde::Serialize;

use super::config::{SandboxConfig, read_sandbox_config, sandbox_config_hash, sandbox_config_path};

pub const SANDBOX_RESTART_HINT: &str = "sandbox.json differs from the running daemon's sandbox. Run `paseo daemon stop` then `paseo daemon start` to apply it; `restart` re-execs the daemon in place and keeps an existing sandbox profile.";

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SandboxStatus {
    /// `seatbelt (<hash>)` or `off`, from the running instance's pid lock.
    /// Advisory.
    pub running: String,
    /// What `sandbox.json` would start now, or the reason it cannot be read.
    pub configured: String,
    pub restart_required: bool,
}

fn label(mode: SandboxMode, hash: Option<&str>) -> String {
    match mode {
        SandboxMode::Seatbelt => {
            format!("seatbelt ({})", hash.unwrap_or("unknown"))
        }
        SandboxMode::Off => "off".into(),
    }
}

pub fn describe_sandbox_status(
    instance: Option<&SandboxState>,
    env: &BTreeMap<String, String>,
    home: &str,
) -> SandboxStatus {
    let running = match instance {
        Some(state) => label(state.mode, state.hash.as_deref()),
        None => "off".into(),
    };
    let config_file = sandbox_config_path(env, home);
    let configured = match read_sandbox_config(&config_file) {
        Ok(config) if config.enabled => label(
            SandboxMode::Seatbelt,
            Some(&sandbox_config_hash(&config, home)),
        ),
        Ok(_) => "off".into(),
        Err(error) => {
            return SandboxStatus {
                running,
                configured: format!("invalid: {}", error.message),
                restart_required: false,
            };
        }
    };
    let restart_required = instance.is_some() && running != configured;
    SandboxStatus {
        running,
        configured,
        restart_required,
    }
}

/// What the running daemon reports to its clients. The mode is the daemon's
/// own environment, set by the launcher; the config is read from
/// `sandbox.json`, which a sandboxed daemon may read.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SandboxReport {
    pub mode: SandboxMode,
    pub hash: Option<String>,
    pub config_file: String,
    pub config: Option<SandboxConfig>,
    pub config_error: Option<String>,
    pub restart_required: bool,
}

pub fn read_sandbox_report(env: &BTreeMap<String, String>, home: &str) -> SandboxReport {
    let state = read_sandbox_state_map(env);
    let config_file = sandbox_config_path(env, home);
    let config_file_text = config_file.to_string_lossy().into_owned();
    match read_sandbox_config(&config_file) {
        Ok(config) => {
            let configured = if config.enabled {
                (
                    SandboxMode::Seatbelt,
                    Some(sandbox_config_hash(&config, home)),
                )
            } else {
                (SandboxMode::Off, None)
            };
            let running = (
                state.mode,
                if state.is_seatbelt() {
                    state.hash.clone()
                } else {
                    None
                },
            );
            SandboxReport {
                mode: state.mode,
                hash: state.hash,
                config_file: config_file_text,
                config: Some(config),
                config_error: None,
                restart_required: running != configured,
            }
        }
        Err(error) => SandboxReport {
            mode: state.mode,
            hash: state.hash,
            config_file: config_file_text,
            config: None,
            config_error: Some(error.message),
            restart_required: false,
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sandbox::config::SandboxConfig;
    use std::path::PathBuf;

    fn scratch(name: &str) -> PathBuf {
        let exe = std::env::current_exe().unwrap();
        let base = exe
            .parent()
            .and_then(|deps| {
                (deps.file_name() == Some(std::ffi::OsStr::new("deps")))
                    .then(|| deps.parent())
                    .flatten()
            })
            .unwrap_or_else(|| exe.parent().unwrap());
        let dir = base
            .join("sandbox-tests")
            .join(format!("{name}-{}", uuid::Uuid::new_v4().simple()));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::canonicalize(dir).unwrap()
    }

    fn setup(name: &str, config: Option<&str>) -> (PathBuf, BTreeMap<String, String>) {
        let root = scratch(name);
        std::fs::create_dir_all(root.join("paseo")).unwrap();
        if let Some(config) = config {
            std::fs::write(root.join("paseo/sandbox.json"), config).unwrap();
        }
        let mut env = BTreeMap::new();
        env.insert(
            "XDG_CONFIG_HOME".into(),
            root.to_string_lossy().into_owned(),
        );
        (root, env)
    }

    #[test]
    fn reports_off_with_no_file_and_nothing_to_restart() {
        let (root, env) = setup("status-off", None);
        let report = read_sandbox_report(&env, &root.to_string_lossy());
        assert_eq!(report.mode, SandboxMode::Off);
        assert_eq!(report.config_error, None);
        assert!(!report.restart_required);
        assert!(report.config.is_some());
        std::fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn asks_for_restart_when_file_enables_sandbox_not_running() {
        let (root, env) = setup(
            "status-enable",
            Some(r#"{"enabled": true, "write": ["~/code"]}"#),
        );
        let root_text = root.to_string_lossy().into_owned();
        let report = read_sandbox_report(&env, &root_text);
        assert_eq!(report.mode, SandboxMode::Off);
        assert!(report.restart_required);
        assert_eq!(report.config.unwrap().write, ["~/code"]);
        std::fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn current_when_running_profile_matches_config() {
        let (root, mut env) = setup(
            "status-current",
            Some(r#"{"enabled": true, "write": ["~/code"]}"#),
        );
        let root_text = root.to_string_lossy().into_owned();
        let config: SandboxConfig =
            serde_json::from_str(r#"{"enabled": true, "write": ["~/code"]}"#).unwrap();
        let hash = sandbox_config_hash(&config, &root_text);
        env.insert("PASEO_SANDBOX".into(), "seatbelt".into());
        env.insert("PASEO_SANDBOX_HASH".into(), hash.clone());
        let report = read_sandbox_report(&env, &root_text);
        assert_eq!(report.mode, SandboxMode::Seatbelt);
        assert_eq!(report.hash.as_deref(), Some(hash.as_str()));
        assert!(!report.restart_required);
        std::fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn seatbelt_without_a_hash_still_differs_from_off() {
        let (root, mut env) = setup("status-missing-hash", Some(r#"{"enabled": false}"#));
        env.insert("PASEO_SANDBOX".into(), "seatbelt".into());
        let report = read_sandbox_report(&env, &root.to_string_lossy());
        assert_eq!(report.mode, SandboxMode::Seatbelt);
        assert_eq!(report.hash, None);
        assert!(report.restart_required);
        std::fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn asks_for_restart_when_sandbox_turned_off_in_file() {
        let (root, mut env) = setup("status-disabled", Some(r#"{"enabled": false}"#));
        env.insert("PASEO_SANDBOX".into(), "seatbelt".into());
        env.insert("PASEO_SANDBOX_HASH".into(), "abc".into());
        let report = read_sandbox_report(&env, &root.to_string_lossy());
        assert!(report.restart_required);
        std::fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn reports_unreadable_file_instead_of_throwing() {
        let (root, env) = setup("status-broken", Some("{ nope"));
        let report = read_sandbox_report(&env, &root.to_string_lossy());
        assert!(report.config.is_none());
        assert!(report.config_error.unwrap().contains("sandbox.json"));
        std::fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn describe_status_does_not_ask_to_restart_for_an_invalid_config() {
        let (root, env) = setup("status-describe-invalid", Some("{ nope"));
        let root_text = root.to_string_lossy().into_owned();
        let state = SandboxState::seatbelt(Some("abc".into()));
        let status = describe_sandbox_status(Some(&state), &env, &root_text);
        assert_eq!(status.running, "seatbelt (abc)");
        assert!(status.configured.starts_with("invalid:"));
        assert!(!status.restart_required);
        std::fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn describe_status_uses_lock_sandbox_as_advisory_running_state() {
        let (root, env) = setup(
            "status-describe",
            Some(r#"{"enabled": true, "write": ["~/code"]}"#),
        );
        let root_text = root.to_string_lossy().into_owned();
        let no_lock = describe_sandbox_status(None, &env, &root_text);
        assert_eq!(no_lock.running, "off");
        assert!(no_lock.configured.starts_with("seatbelt ("));
        assert!(!no_lock.restart_required);
        let state = SandboxState::seatbelt(Some("abc".into()));
        let with_lock = describe_sandbox_status(Some(&state), &env, &root_text);
        assert_eq!(with_lock.running, "seatbelt (abc)");
        assert!(with_lock.restart_required);
        std::fs::remove_dir_all(&root).unwrap();
    }
}
