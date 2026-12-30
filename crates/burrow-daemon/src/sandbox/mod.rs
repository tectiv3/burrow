//! The macOS Seatbelt sandbox: policy config, profile builder, launcher and
//! status. The whole daemon process tree runs under one profile built from
//! `$XDG_CONFIG_HOME/paseo/sandbox.json`, or unsandboxed when that file is
//! absent or disabled.

pub mod config;
pub mod filesystem;
pub mod launch;
pub mod profile;
pub mod provider_paths;
pub mod status;

use std::collections::BTreeMap;
use std::path::Path;

use burrow_provider::sandbox::{SandboxMode, read_sandbox_state_map};

pub use status::SANDBOX_RESTART_HINT;

pub mod state {
    pub use burrow_provider::sandbox::{
        PS_HELPER_ENV, PS_HELPER_MISSING, SANDBOX_ENV, SANDBOX_HASH_ENV, SandboxMode, SandboxState,
        is_seatbelt_sandboxed, process_table_command, process_table_command_for,
        read_sandbox_state, read_sandbox_state_map, state_from_values,
    };
}

pub fn env_map() -> BTreeMap<String, String> {
    std::env::vars_os()
        .filter_map(|(key, value)| {
            Some((
                key.into_string().ok()?,
                value.to_string_lossy().into_owned(),
            ))
        })
        .collect()
}

pub fn user_home_from(env: &BTreeMap<String, String>) -> std::path::PathBuf {
    env.get("HOME")
        .or_else(|| env.get("USERPROFILE"))
        .map(std::path::PathBuf::from)
        .or_else(|| std::env::var_os("HOME").map(std::path::PathBuf::from))
        .unwrap_or_default()
}

/// A directly launched daemon refuses to start when `sandbox.json` enables
/// the sandbox: falling back silently to an unsandboxed daemon would defeat
/// the policy the user turned on. `burrow sandbox exec` is the only entry
/// point that sets the claim.
pub fn check_direct_invocation(
    env: &BTreeMap<String, String>,
    home: &Path,
) -> Result<(), config::SandboxError> {
    let home_text = home.to_string_lossy().into_owned();
    let config_file = config::sandbox_config_path(env, &home_text);
    let config = config::read_sandbox_config(&config_file)?;
    if !config.enabled {
        return Ok(());
    }
    if !cfg!(target_os = "macos") {
        return Err(config::SandboxError::unavailable(format!(
            "The sandbox is enabled in {} but {} is not available on this machine. Set \"enabled\": false to run without it.",
            config_file.display(),
            launch::SANDBOX_EXEC
        )));
    }
    if read_sandbox_state_map(env).mode != SandboxMode::Seatbelt {
        return Err(config::SandboxError::new(
            config::NOT_LAUNCHED,
            format!(
                "The sandbox is enabled in {}, but this Burrow was not started under it. Start it with `burrow sandbox exec -- <daemon arguments>` instead of running it directly.",
                config_file.display()
            ),
        ));
    }
    Ok(())
}
