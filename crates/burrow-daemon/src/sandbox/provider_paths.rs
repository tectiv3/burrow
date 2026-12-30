//! Filesystem declarations for the built-in providers: each provider's state
//! directories and config-file families, its default command and the
//! directories its binary is known to live in.
//!
//! Custom provider commands are never granted; a user who runs one adds its
//! paths to `read` in sandbox.json themselves.

use std::collections::BTreeMap;
use std::path::Path;

use super::config::{expand_home, join_path, normalize_path};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProviderSandboxPaths {
    pub provider_id: String,
    /// Read and write; each is a directory.
    pub state_dirs: Vec<String>,
    /// Read and write; a file plus the temp and lock siblings written beside it.
    pub state_file_families: Vec<String>,
    /// Default command, resolved on the launcher's PATH; `None` for none.
    pub command: Option<String>,
    /// Directories the command's realpath is known to live in, granted
    /// read-only when it resolves under $HOME.
    pub binary_install_dirs: Vec<String>,
}

const ABSOLUTE_PATH_VARIABLES: &[&str] = &[
    "CLAUDE_CONFIG_DIR",
    "CODEX_HOME",
    "OPENCODE_CONFIG_DIR",
    "XDG_CONFIG_HOME",
    "XDG_DATA_HOME",
    "XDG_CACHE_HOME",
    "XDG_STATE_HOME",
    "PI_CODING_AGENT_SESSION_DIR",
    "PI_CONFIG_DIR",
];

// An empty or relative override would otherwise become a grant on the
// launcher's working directory once the profile builder resolves it. Pi alone
// documents a `~` form.
fn sanitize_env(env: &BTreeMap<String, String>) -> BTreeMap<String, String> {
    let mut clean = env.clone();
    for name in ABSOLUTE_PATH_VARIABLES {
        let value = clean.get(*name).map(|v| v.trim().to_string());
        match value {
            Some(value)
                if !value.is_empty()
                    && (*name == "PI_CONFIG_DIR" || Path::new(&value).is_absolute()) =>
            {
                clean.insert((*name).to_string(), value);
            }
            _ => {
                clean.remove(*name);
            }
        }
    }
    let pi_agent = clean
        .get("PI_CODING_AGENT_DIR")
        .map(|v| v.trim().to_string());
    let keep_pi = pi_agent.as_deref().is_some_and(|value| {
        Path::new(value).is_absolute() || value == "~" || value.starts_with("~/")
    });
    if keep_pi {
        clean.insert("PI_CODING_AGENT_DIR".into(), pi_agent.unwrap());
    } else {
        clean.remove("PI_CODING_AGENT_DIR");
    }
    clean
}

fn resolve_pi_agent_dir(env: &BTreeMap<String, String>, home: &str) -> String {
    match env.get("PI_CODING_AGENT_DIR").map(|v| v.trim()) {
        Some("~") => normalize_path(home),
        Some(value) if value.starts_with("~/") => expand_home(value, home),
        Some(value) if !value.is_empty() => normalize_path(value),
        _ => join_path(home, ".pi/agent"),
    }
}

fn xdg(env: &BTreeMap<String, String>, home: &str, variable: &str, fallback: &str) -> String {
    match env.get(variable).filter(|v| !v.is_empty()) {
        Some(value) => normalize_path(value),
        None => join_path(home, fallback),
    }
}

fn claude_config_dir(env: &BTreeMap<String, String>, home: &str) -> String {
    match env.get("CLAUDE_CONFIG_DIR").filter(|v| !v.is_empty()) {
        Some(dir) => normalize_path(dir),
        None => join_path(home, ".claude"),
    }
}

fn codex_home_dir(env: &BTreeMap<String, String>, home: &str) -> String {
    match env.get("CODEX_HOME").filter(|v| !v.is_empty()) {
        Some(dir) => normalize_path(dir),
        None => join_path(home, ".codex"),
    }
}

fn opencode_config_dir(env: &BTreeMap<String, String>, home: &str) -> String {
    match env.get("OPENCODE_CONFIG_DIR").filter(|v| !v.is_empty()) {
        Some(dir) => normalize_path(dir),
        None => join_path(&xdg(env, home, "XDG_CONFIG_HOME", ".config"), "opencode"),
    }
}

fn unique(paths: Vec<String>) -> Vec<String> {
    let mut seen = std::collections::BTreeSet::new();
    paths
        .into_iter()
        .filter(|entry| !entry.is_empty() && Path::new(entry).is_absolute())
        .filter(|entry| seen.insert(entry.clone()))
        .collect()
}

pub fn collect_provider_sandbox_paths(
    env: &BTreeMap<String, String>,
    home: &str,
) -> Vec<ProviderSandboxPaths> {
    let env = sanitize_env(env);
    let mut declarations = vec![
        ProviderSandboxPaths {
            provider_id: "claude".into(),
            state_dirs: vec![claude_config_dir(&env, home)],
            // With CLAUDE_CONFIG_DIR set Claude keeps `.claude.json` inside it,
            // already covered.
            state_file_families: if env.contains_key("CLAUDE_CONFIG_DIR") {
                Vec::new()
            } else {
                vec![join_path(home, ".claude.json")]
            },
            command: Some("claude".into()),
            binary_install_dirs: vec![join_path(home, ".local/share/claude")],
        },
        ProviderSandboxPaths {
            provider_id: "codex".into(),
            state_dirs: vec![codex_home_dir(&env, home)],
            state_file_families: Vec::new(),
            command: Some("codex".into()),
            binary_install_dirs: Vec::new(),
        },
        ProviderSandboxPaths {
            provider_id: "opencode".into(),
            state_dirs: vec![
                opencode_config_dir(&env, home),
                join_path(
                    &xdg(&env, home, "XDG_DATA_HOME", ".local/share"),
                    "opencode",
                ),
                join_path(&xdg(&env, home, "XDG_CACHE_HOME", ".cache"), "opencode"),
                join_path(
                    &xdg(&env, home, "XDG_STATE_HOME", ".local/state"),
                    "opencode",
                ),
            ],
            state_file_families: Vec::new(),
            command: Some("opencode".into()),
            binary_install_dirs: vec![join_path(home, ".opencode")],
        },
        ProviderSandboxPaths {
            provider_id: "pi".into(),
            state_dirs: {
                let mut dirs = vec![resolve_pi_agent_dir(&env, home)];
                if let Some(sessions) = env
                    .get("PI_CODING_AGENT_SESSION_DIR")
                    .filter(|v| !v.is_empty())
                {
                    dirs.push(normalize_path(sessions));
                }
                dirs
            },
            state_file_families: Vec::new(),
            command: Some("pi".into()),
            binary_install_dirs: vec![join_path(home, "Library/pnpm")],
        },
        // Burrow's ACP agents and Antigravity. Their state locations are the
        // conventional user directories; a custom binary install goes in read.
        ProviderSandboxPaths {
            provider_id: "antigravity".into(),
            state_dirs: vec![join_path(home, ".gemini")],
            state_file_families: Vec::new(),
            command: Some("agy".into()),
            binary_install_dirs: Vec::new(),
        },
        ProviderSandboxPaths {
            provider_id: "cursor".into(),
            state_dirs: vec![
                join_path(home, ".cursor"),
                join_path(home, ".local/share/cursor-agent"),
            ],
            state_file_families: Vec::new(),
            command: Some("cursor-agent".into()),
            binary_install_dirs: Vec::new(),
        },
        ProviderSandboxPaths {
            provider_id: "gemini".into(),
            state_dirs: vec![join_path(home, ".gemini")],
            state_file_families: Vec::new(),
            command: Some("gemini".into()),
            binary_install_dirs: Vec::new(),
        },
        ProviderSandboxPaths {
            provider_id: "shared-skills".into(),
            state_dirs: vec![
                join_path(home, ".agents"),
                join_path(home, ".gemini/config/skills"),
            ],
            state_file_families: Vec::new(),
            command: None,
            binary_install_dirs: Vec::new(),
        },
    ];
    for entry in &mut declarations {
        entry.state_dirs = unique(std::mem::take(&mut entry.state_dirs));
        entry.state_file_families = unique(std::mem::take(&mut entry.state_file_families));
        entry.binary_install_dirs = unique(std::mem::take(&mut entry.binary_install_dirs));
    }
    declarations
}

#[cfg(test)]
mod tests {
    use super::*;

    const HOME: &str = "/home/test";

    fn paths(env: BTreeMap<String, String>, provider_id: &str) -> ProviderSandboxPaths {
        collect_provider_sandbox_paths(&env, HOME)
            .into_iter()
            .find(|entry| entry.provider_id == provider_id)
            .unwrap_or_else(|| panic!("no declaration for {provider_id}"))
    }

    fn env(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect()
    }

    #[test]
    fn uses_each_providers_default_state_directory() {
        let empty = BTreeMap::new();
        assert_eq!(
            paths(empty.clone(), "claude").state_dirs,
            ["/home/test/.claude"]
        );
        assert_eq!(
            paths(empty.clone(), "claude").state_file_families,
            ["/home/test/.claude.json"]
        );
        assert_eq!(
            paths(empty.clone(), "codex").state_dirs,
            ["/home/test/.codex"]
        );
        assert_eq!(
            paths(empty.clone(), "pi").state_dirs,
            ["/home/test/.pi/agent"]
        );
        assert_eq!(
            paths(empty.clone(), "opencode").state_dirs,
            [
                "/home/test/.config/opencode",
                "/home/test/.local/share/opencode",
                "/home/test/.cache/opencode",
                "/home/test/.local/state/opencode"
            ]
        );
        assert_eq!(
            paths(empty.clone(), "cursor").state_dirs,
            ["/home/test/.cursor", "/home/test/.local/share/cursor-agent"]
        );
        assert_eq!(
            paths(empty.clone(), "antigravity").state_dirs,
            ["/home/test/.gemini"]
        );
        assert_eq!(
            paths(empty.clone(), "gemini").state_dirs,
            ["/home/test/.gemini"]
        );
        assert_eq!(
            paths(empty, "shared-skills").state_dirs,
            ["/home/test/.agents", "/home/test/.gemini/config/skills"]
        );
    }

    #[test]
    fn follows_the_launchers_environment_overrides() {
        assert_eq!(
            paths(env(&[("CODEX_HOME", "/x/codex")]), "codex").state_dirs,
            ["/x/codex"]
        );
        assert_eq!(
            paths(env(&[("PI_CODING_AGENT_DIR", "/x/pi")]), "pi").state_dirs,
            ["/x/pi"]
        );
        assert_eq!(
            paths(env(&[("PI_CODING_AGENT_DIR", "~/pi")]), "pi").state_dirs,
            ["/home/test/pi"]
        );
        assert!(
            paths(env(&[("PI_CODING_AGENT_SESSION_DIR", "/x/sessions")]), "pi")
                .state_dirs
                .contains(&"/x/sessions".to_string())
        );
        assert_eq!(
            paths(env(&[("OPENCODE_CONFIG_DIR", "/x/oc")]), "opencode").state_dirs[0],
            "/x/oc"
        );
        assert!(
            paths(env(&[("XDG_DATA_HOME", "/x/data")]), "opencode")
                .state_dirs
                .contains(&"/x/data/opencode".to_string())
        );
    }

    #[test]
    fn drops_empty_and_relative_overrides_instead_of_granting_the_working_directory() {
        let env = env(&[
            ("CLAUDE_CONFIG_DIR", ""),
            ("CODEX_HOME", "   "),
            ("OPENCODE_CONFIG_DIR", "relative/oc"),
            ("XDG_CONFIG_HOME", ""),
            ("XDG_DATA_HOME", "data"),
            ("PI_CODING_AGENT_DIR", "pi"),
        ]);
        assert_eq!(
            paths(env.clone(), "claude").state_dirs,
            ["/home/test/.claude"]
        );
        assert_eq!(
            paths(env.clone(), "claude").state_file_families,
            ["/home/test/.claude.json"]
        );
        assert_eq!(
            paths(env.clone(), "codex").state_dirs,
            ["/home/test/.codex"]
        );
        assert_eq!(
            paths(env.clone(), "pi").state_dirs,
            ["/home/test/.pi/agent"]
        );
        for entry in collect_provider_sandbox_paths(&env, HOME) {
            for dir in entry.state_dirs.iter().chain(&entry.state_file_families) {
                assert!(Path::new(dir).is_absolute(), "{dir}");
            }
        }
    }

    #[test]
    fn keeps_claude_json_inside_claude_config_dir() {
        let claude = paths(env(&[("CLAUDE_CONFIG_DIR", "/x/claude")]), "claude");
        assert_eq!(claude.state_dirs, ["/x/claude"]);
        assert!(claude.state_file_families.is_empty());
    }

    #[test]
    fn declares_a_command_for_every_provider_and_none_for_shared_skills() {
        for entry in collect_provider_sandbox_paths(&BTreeMap::new(), HOME) {
            assert_eq!(
                entry.command.is_none(),
                entry.provider_id == "shared-skills",
                "{}",
                entry.provider_id
            );
        }
    }

    #[test]
    fn lists_each_directory_once() {
        let omp = paths(env(&[("XDG_DATA_HOME", "/x/data")]), "opencode").state_dirs;
        assert_eq!(new_unique_len(&omp), omp.len());
    }

    fn new_unique_len(items: &[String]) -> usize {
        items
            .iter()
            .collect::<std::collections::BTreeSet<_>>()
            .len()
    }
}
