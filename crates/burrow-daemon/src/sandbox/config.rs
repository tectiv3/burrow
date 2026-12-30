//! The macOS Seatbelt sandbox policy config, at
//! `$XDG_CONFIG_HOME/paseo/sandbox.json`.
//!
//! A missing file means the sandbox is off. A file that cannot be read or
//! parsed is a hard error: silently starting unsandboxed after a user enabled
//! the sandbox would be worse than refusing to start.

use std::collections::BTreeMap;
use std::fmt;
use std::path::{Component, Path, PathBuf};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

/// Bump when the generated profile's shape changes, so running instances are
/// told to restart.
pub const SANDBOX_PROFILE_FORMAT_VERSION: u32 = 1;

pub const INVALID: &str = "SANDBOX_CONFIG_INVALID";
pub const UNSAFE: &str = "SANDBOX_CONFIG_UNSAFE";
pub const UNAVAILABLE: &str = "SANDBOX_UNAVAILABLE";
pub const PROFILE_INVALID: &str = "SANDBOX_PROFILE_INVALID";
pub const NOT_LAUNCHED: &str = "SANDBOX_NOT_LAUNCHED";
pub const EDIT_FROM_SANDBOX: &str = "SANDBOX_EDIT_FROM_SANDBOX";
pub const EDITOR_FAILED: &str = "EDITOR_FAILED";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SandboxError {
    pub code: &'static str,
    pub message: String,
}

impl SandboxError {
    pub fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }

    pub fn invalid(message: impl Into<String>) -> Self {
        Self::new(INVALID, message)
    }

    pub fn unsafe_placement(message: impl Into<String>) -> Self {
        Self::new(UNSAFE, message)
    }

    pub fn unavailable(message: impl Into<String>) -> Self {
        Self::new(UNAVAILABLE, message)
    }

    pub fn profile_invalid(message: impl Into<String>) -> Self {
        Self::new(PROFILE_INVALID, message)
    }
}

impl fmt::Display for SandboxError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.code, self.message)
    }
}

impl std::error::Error for SandboxError {}

fn allow_keychain_default() -> bool {
    true
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SandboxConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default)]
    pub write: Vec<String>,
    #[serde(default)]
    pub read: Vec<String>,
    #[serde(default)]
    pub deny: Vec<String>,
    #[serde(default = "allow_keychain_default")]
    pub allow_keychain: bool,
}

impl Default for SandboxConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            write: Vec::new(),
            read: Vec::new(),
            deny: Vec::new(),
            allow_keychain: true,
        }
    }
}

fn valid_config_path(value: &str) -> Result<(), String> {
    if value.is_empty() {
        return Err("must not be empty".into());
    }
    let anchored = value == "~" || value.starts_with("~/") || Path::new(value).is_absolute();
    if !anchored {
        return Err("must be absolute or start with ~/".into());
    }
    if value.chars().any(|c| (c as u32) <= 0x1f) {
        return Err("must not contain control characters".into());
    }
    Ok(())
}

fn validate_config(config: &SandboxConfig, file: &Path) -> Result<(), SandboxError> {
    let mut issues = Vec::new();
    for (field, entries) in [
        ("write", &config.write),
        ("read", &config.read),
        ("deny", &config.deny),
    ] {
        for (index, value) in entries.iter().enumerate() {
            if let Err(reason) = valid_config_path(value) {
                issues.push(format!("{field}.{index} {reason}"));
            }
        }
    }
    if issues.is_empty() {
        return Ok(());
    }
    Err(SandboxError::invalid(format!(
        "Invalid {}: {}",
        file.display(),
        issues.join("; ")
    )))
}

pub fn resolve_xdg_config_home(env: &BTreeMap<String, String>, home: &str) -> String {
    match env.get("XDG_CONFIG_HOME").map(|v| v.trim()) {
        Some(xdg) if !xdg.is_empty() && Path::new(xdg).is_absolute() => normalize_path(xdg),
        _ => normalize_path(&join_path(home, ".config")),
    }
}

/// `$XDG_CONFIG_HOME/paseo/sandbox.json`, from the launcher's own environment.
pub fn sandbox_config_path(env: &BTreeMap<String, String>, home: &str) -> PathBuf {
    PathBuf::from(join_path(
        &join_path(&resolve_xdg_config_home(env, home), "paseo"),
        "sandbox.json",
    ))
}

pub fn read_sandbox_config(file: &Path) -> Result<SandboxConfig, SandboxError> {
    let text = match std::fs::read_to_string(file) {
        Ok(text) => text,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            return Ok(SandboxConfig::default());
        }
        Err(err) => {
            return Err(SandboxError::invalid(format!(
                "Cannot read {}: {err}",
                file.display()
            )));
        }
    };
    let config: SandboxConfig = serde_json::from_str(&text)
        .map_err(|err| SandboxError::invalid(format!("Invalid {}: {err}", file.display())))?;
    validate_config(&config, file)?;
    Ok(config)
}

pub fn join_path(base: &str, rest: &str) -> String {
    if rest.is_empty() {
        return base.to_string();
    }
    if base == "/" {
        return format!("/{rest}");
    }
    format!(
        "{}/{}",
        base.trim_end_matches('/'),
        rest.trim_start_matches('/')
    )
}

/// Collapses `.` and `..` without touching the filesystem, as Node's path
/// resolution does for config entries.
pub fn normalize_path(input: &str) -> String {
    let mut out = PathBuf::new();
    for component in Path::new(input).components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir => {
                if !out.pop() {
                    out.push("..");
                }
            }
            other => out.push(other.as_os_str()),
        }
    }
    if out.as_os_str().is_empty() {
        ".".into()
    } else {
        out.to_string_lossy().into_owned()
    }
}

pub fn expand_home(value: &str, home: &str) -> String {
    if value == "~" {
        return normalize_path(home);
    }
    if let Some(rest) = value.strip_prefix("~/") {
        return normalize_path(&join_path(home, rest));
    }
    // Profile resolution collapses `.` and `..` for every path, so the hash
    // must too; `/x/a/../b` and `/x/b` are the same policy.
    normalize_path(value)
}

/// Identifies the policy, from the normalized config and the profile format
/// only. The generated text depends on the launcher's PATH and the
/// filesystem, so it would differ between two starts of the same config.
pub fn sandbox_config_hash(config: &SandboxConfig, home: &str) -> String {
    let sorted = |entries: &[String]| {
        let mut paths: Vec<String> = entries
            .iter()
            .map(|entry| expand_home(entry, home))
            .collect();
        paths.sort();
        paths
    };
    // Field order matches the fork's normalized JSON, so the hash is stable
    // across Burrow and Fork/Paseo for the same config.
    #[derive(Serialize)]
    #[serde(rename_all = "camelCase")]
    struct Normalized {
        format: u32,
        enabled: bool,
        allow_keychain: bool,
        write: Vec<String>,
        read: Vec<String>,
        deny: Vec<String>,
    }
    let normalized = Normalized {
        format: SANDBOX_PROFILE_FORMAT_VERSION,
        enabled: config.enabled,
        allow_keychain: config.allow_keychain,
        write: sorted(&config.write),
        read: sorted(&config.read),
        deny: sorted(&config.deny),
    };
    let text = serde_json::to_string(&normalized).unwrap_or_default();
    let digest = Sha256::digest(text.as_bytes());
    let hex: String = digest.iter().map(|byte| format!("{byte:02x}")).collect();
    hex[..16].to_string()
}

/// Inherited claims are never trusted: only the launcher sets them.
pub fn strip_sandbox_env(env: &BTreeMap<String, String>) -> BTreeMap<String, String> {
    env.iter()
        .filter(|(key, _)| !key.starts_with("PASEO_SANDBOX"))
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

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

    #[test]
    fn config_path_follows_an_absolute_xdg_config_home_else_home() {
        let home = "/Users/test";
        let empty = BTreeMap::new();
        assert_eq!(
            sandbox_config_path(&empty, home),
            PathBuf::from("/Users/test/.config/paseo/sandbox.json")
        );
        let mut env = BTreeMap::new();
        env.insert("XDG_CONFIG_HOME".into(), "relative".into());
        assert_eq!(
            sandbox_config_path(&env, home),
            PathBuf::from("/Users/test/.config/paseo/sandbox.json")
        );
        env.insert("XDG_CONFIG_HOME".into(), "/Volumes/xdg".into());
        assert_eq!(
            sandbox_config_path(&env, home),
            PathBuf::from("/Volumes/xdg/paseo/sandbox.json")
        );
    }

    #[test]
    fn a_missing_file_is_off_and_a_broken_one_is_an_error() {
        let dir = scratch("config");
        let file = dir.join("sandbox.json");
        assert_eq!(
            read_sandbox_config(&file).unwrap(),
            SandboxConfig::default()
        );
        for bad in [
            "{ nope",
            r#"{"write": ["relative"]}"#,
            r#"{"write": ["/a\n(allow default)"]}"#,
            r#"{"writes": []}"#,
            r#"{"read": [""]}"#,
        ] {
            std::fs::write(&file, bad).unwrap();
            let error = read_sandbox_config(&file).unwrap_err();
            assert_eq!(error.code, INVALID, "{bad}: {error}");
            assert!(error.message.contains("sandbox.json"), "{error}");
        }
        std::fs::write(&file, r#"{"enabled": true, "write": ["~/code"]}"#).unwrap();
        let config = read_sandbox_config(&file).unwrap();
        assert!(config.enabled);
        assert_eq!(config.write, ["~/code"]);
        assert!(config.allow_keychain, "default on");
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn hashes_the_normalized_config_not_its_order_or_generated_text() {
        let home = "/Users/test";
        let a = SandboxConfig {
            enabled: true,
            write: vec!["~/code".into()],
            read: vec!["~/.zshrc".into()],
            deny: vec![],
            allow_keychain: true,
        };
        let b = SandboxConfig {
            write: vec!["/Users/test/code".into()],
            ..a.clone()
        };
        assert_eq!(sandbox_config_hash(&a, home), sandbox_config_hash(&b, home));
        let reordered = SandboxConfig {
            write: vec!["~/z".into(), "~/a".into()],
            ..a.clone()
        };
        let mut sorted = reordered.clone();
        sorted.write = vec!["~/a".into(), "~/z".into()];
        assert_eq!(
            sandbox_config_hash(&reordered, home),
            sandbox_config_hash(&sorted, home)
        );
        let changed = SandboxConfig {
            write: vec!["~/other".into()],
            ..a.clone()
        };
        assert_ne!(
            sandbox_config_hash(&a, home),
            sandbox_config_hash(&changed, home)
        );
        let hash = sandbox_config_hash(&a, home);
        assert_eq!(hash.len(), 16);
        assert!(hash.chars().all(|c| c.is_ascii_hexdigit()));
    }

    #[test]
    fn hash_normalizes_tilde_relative_and_absolute_entries() {
        let home = "/Users/test";
        let tilde = SandboxConfig {
            enabled: true,
            write: vec!["~/a/../b".into()],
            read: vec![],
            deny: vec![],
            allow_keychain: true,
        };
        let normalized = SandboxConfig {
            write: vec!["/Users/test/b".into()],
            ..tilde.clone()
        };
        assert_eq!(
            sandbox_config_hash(&tilde, home),
            sandbox_config_hash(&normalized, home)
        );
        let raw_absolute = SandboxConfig {
            write: vec!["/Users/test/a/../b".into()],
            ..tilde
        };
        assert_eq!(
            sandbox_config_hash(&raw_absolute, home),
            sandbox_config_hash(&normalized, home)
        );
        let outside = SandboxConfig {
            write: vec!["/x/a/../b".into()],
            ..SandboxConfig::default()
        };
        let outside_normalized = SandboxConfig {
            write: vec!["/x/b".into()],
            ..SandboxConfig::default()
        };
        assert_eq!(
            sandbox_config_hash(&outside, home),
            sandbox_config_hash(&outside_normalized, home)
        );
        let relative = SandboxConfig {
            write: vec!["./a/../b".into()],
            ..SandboxConfig::default()
        };
        let relative_normalized = SandboxConfig {
            write: vec!["b".into()],
            ..SandboxConfig::default()
        };
        assert_eq!(
            sandbox_config_hash(&relative, home),
            sandbox_config_hash(&relative_normalized, home)
        );
    }

    #[test]
    fn inherited_claims_are_stripped_and_other_env_kept() {
        let mut env = BTreeMap::new();
        env.insert("PASEO_SANDBOX".into(), "off".into());
        env.insert("PASEO_SANDBOX_HASH".into(), "forged".into());
        env.insert("PASEO_SANDBOX_X".into(), "1".into());
        env.insert("PATH".into(), "/usr/bin".into());
        let stripped = strip_sandbox_env(&env);
        assert_eq!(stripped.len(), 1);
        assert_eq!(stripped.get("PATH").unwrap(), "/usr/bin");
    }

    #[test]
    fn expand_home_normalizes_tilde_and_absolute_paths() {
        assert_eq!(expand_home("~", "/Users/test"), "/Users/test");
        assert_eq!(expand_home("~/code", "/Users/test"), "/Users/test/code");
        assert_eq!(expand_home("~/a/../b/", "/Users/test"), "/Users/test/b");
        assert_eq!(expand_home("/Volumes/work", "/Users/test"), "/Volumes/work");
        assert_eq!(
            expand_home("/Users/test/a/../b", "/Users/test"),
            "/Users/test/b"
        );
        assert_eq!(expand_home("/x/a/../b/", "/Users/test"), "/x/b");
    }
}
