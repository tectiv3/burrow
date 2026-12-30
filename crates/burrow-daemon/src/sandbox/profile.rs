//! Builds the Seatbelt (SBPL) profile from `sandbox.json`, the provider
//! declarations and the launcher's environment.
//!
//! Rule order matters: `(allow default)` lets reads outside `$HOME` through,
//! a blanket write deny comes next, the home read deny is re-allowed for the
//! allowlisted paths, and `deny` entries are emitted last so a deny always
//! wins over any grant.

use std::collections::BTreeSet;

use super::config::{SandboxConfig, SandboxError, expand_home, join_path, sandbox_config_hash};
use super::filesystem::{PathKind, SandboxFilesystem};
use super::provider_paths::ProviderSandboxPaths;

pub struct ResolvedProviderBinary {
    pub command: String,
    /// Realpath of the command found on the launcher's PATH.
    pub real_path: String,
    pub install_dirs: Vec<String>,
}

pub struct SeatbeltProfileInput<'a> {
    pub config: SandboxConfig,
    pub home: String,
    pub paseo_home: String,
    pub config_file: String,
    pub providers: Vec<ProviderSandboxPaths>,
    pub provider_binaries: Vec<ResolvedProviderBinary>,
    /// What the daemon itself needs to start: its runtime, code and helpers.
    /// Read-only.
    pub launcher_reads: Vec<String>,
    /// Burrow's state directory (`--home`, `$BURROW_HOME`, else
    /// `~/.burrow`): the daemon writes its lock, records, timelines and TLS
    /// identity there.
    pub burrow_home: Option<String>,
    /// Where git worktrees go (`--worktrees-root`, else
    /// `<burrow_home>/worktrees`): the daemon writes them there.
    pub worktrees_root: Option<String>,
    /// Resolved `$XDG_CONFIG_HOME` for the launcher environment; defaults to
    /// `~/.config`.
    pub xdg_config_home: Option<String>,
    pub fs: &'a dyn SandboxFilesystem,
}

pub struct SeatbeltProfile {
    pub profile: String,
    pub hash: String,
    pub warnings: Vec<String>,
}

// Directories every agent needs, beyond the providers' own state.
const SHARED_READ_WRITE: &[&str] = &[".npm", ".cache", "Library/Caches", "Library/Logs"];
const SYSTEM_READ_WRITE: &[&str] = &["/private/tmp", "/private/var/tmp", "/private/var/folders"];
const ALWAYS_READ: &[&str] = &[".npmrc", ".gitconfig"];
const DEVICE_LITERALS: &[&str] = &[
    "/dev/null",
    "/dev/zero",
    "/dev/random",
    "/dev/urandom",
    "/dev/tty",
    "/dev/stdin",
    "/dev/stdout",
    "/dev/stderr",
    "/dev/ptmx",
];

pub fn quote_seatbelt_string(value: &str) -> String {
    let escaped = value.replace('\\', "\\\\").replace('"', "\\\"");
    format!("\"{escaped}\"")
}

fn escape_regex_literal(value: &str) -> Result<String, SandboxError> {
    if value.contains('"') {
        return Err(SandboxError::invalid(format!(
            "Path cannot be used in a regex rule: {value}"
        )));
    }
    let mut out = String::with_capacity(value.len());
    for ch in value.chars() {
        if matches!(
            ch,
            '.' | '[' | ']' | '{' | '}' | '(' | ')' | '*' | '+' | '?' | '^' | '$' | '|' | '\\'
        ) {
            out.push('\\');
        }
        out.push(ch);
    }
    Ok(out)
}

fn state_file_family_pattern(family: &str) -> Result<String, SandboxError> {
    Ok(format!(
        "^{}(\\.[^/]*)?(/.*)?$",
        escape_regex_literal(family)?
    ))
}

fn git_config_path(home: &str, xdg_config_home: Option<&str>) -> String {
    let xdg = xdg_config_home
        .map(str::to_string)
        .unwrap_or_else(|| join_path(home, ".config"));
    join_path(&xdg, "git/config")
}

pub fn is_inside(path: &str, root: &str) -> bool {
    if path == root {
        return true;
    }
    let trimmed = root.trim_end_matches('/');
    if trimmed.is_empty() {
        return path.starts_with('/');
    }
    path.len() > trimmed.len()
        && path.starts_with(trimmed)
        && path.as_bytes().get(trimmed.len()) == Some(&b'/')
}

// What the profile grants read and write, resolved once: the builder and the
// placement check must agree on it.
struct ReadWrite {
    dirs: Vec<String>,
    families: Vec<String>,
    write: Vec<String>,
    roots: Vec<String>,
}

fn resolve_paths(
    fs: &dyn SandboxFilesystem,
    paths: &[String],
) -> Result<Vec<String>, SandboxError> {
    paths.iter().map(|path| fs.resolve(path)).collect()
}

fn resolve_read_write(
    config: &SandboxConfig,
    home: &str,
    paseo_home: &str,
    burrow_home: Option<&str>,
    worktrees_root: Option<&str>,
    providers: &[ProviderSandboxPaths],
    fs: &dyn SandboxFilesystem,
) -> Result<ReadWrite, SandboxError> {
    let state_dirs: Vec<String> = providers
        .iter()
        .flat_map(|provider| provider.state_dirs.iter().cloned())
        .collect();
    let families: Vec<String> = providers
        .iter()
        .flat_map(|provider| provider.state_file_families.iter().cloned())
        .collect();
    let shared: Vec<String> = SHARED_READ_WRITE
        .iter()
        .map(|name| join_path(home, name))
        .collect();
    let system: Vec<String> = SYSTEM_READ_WRITE.iter().map(|p| (*p).to_string()).collect();
    let write: Vec<String> = config
        .write
        .iter()
        .map(|entry| expand_home(entry, home))
        .collect();
    let resolved_state_dirs = resolve_paths(fs, &state_dirs)?;
    let resolved_families = resolve_paths(fs, &families)?;
    let resolved_shared = resolve_paths(fs, &shared)?;
    let resolved_system = resolve_paths(fs, &system)?;
    let resolved_write = resolve_paths(fs, &write)?;
    let paseo_home = fs.resolve(paseo_home)?;
    let mut dirs = vec![paseo_home.clone()];
    for path in [burrow_home, worktrees_root].into_iter().flatten() {
        if !path.is_empty() {
            dirs.push(fs.resolve(path)?);
        }
    }
    dirs.extend(resolved_state_dirs);
    dirs.extend(resolved_shared);
    dirs.extend(resolved_system);
    let mut roots = dirs.clone();
    roots.extend(resolved_write.clone());
    Ok(ReadWrite {
        dirs,
        families: resolved_families,
        write: resolved_write,
        roots,
    })
}

fn target(path: &str, kind: PathKind) -> Result<String, SandboxError> {
    let quoted = quote_seatbelt_path(path)?;
    Ok(match kind {
        PathKind::File => format!("(literal {quoted})"),
        _ => format!("(subpath {quoted})"),
    })
}

fn quote_seatbelt_path(path: &str) -> Result<String, SandboxError> {
    if !std::path::Path::new(path).is_absolute() {
        return Err(SandboxError::invalid(format!(
            "Path is not absolute: {path}"
        )));
    }
    Ok(quote_seatbelt_string(path))
}

fn dirname(path: &str) -> String {
    std::path::Path::new(path)
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .map(|p| p.to_string_lossy().into_owned())
        .unwrap_or_else(|| "/".into())
}

pub fn build_seatbelt_profile(
    input: SeatbeltProfileInput<'_>,
) -> Result<SeatbeltProfile, SandboxError> {
    let config = input.config.clone();
    let home = input.home.clone();
    let paseo_home = input.paseo_home.clone();
    let config_file = input.config_file.clone();
    let providers = input.providers;
    let provider_binaries = input.provider_binaries;
    let launcher_reads = input.launcher_reads;
    let burrow_home = input.burrow_home;
    let worktrees_root = input.worktrees_root;
    let xdg_config_home = input.xdg_config_home;
    let fs = input.fs;
    let mut warnings: Vec<String> = Vec::new();
    let mut rules: Vec<String> = Vec::new();

    let home_real = fs.resolve(&home)?;
    let resolve_entries = |entries: &[String]| -> Result<Vec<String>, SandboxError> {
        let expanded: Vec<String> = entries
            .iter()
            .map(|entry| expand_home(entry, &home))
            .collect();
        resolve_paths(fs, &expanded)
    };

    let read_write = resolve_read_write(
        &config,
        &home,
        &paseo_home,
        burrow_home.as_deref(),
        worktrees_root.as_deref(),
        &providers,
        fs,
    )?;
    let read_entries = resolve_entries(&config.read)?;
    let launcher_reads = resolve_paths(fs, &launcher_reads)?;
    let deny_entries = resolve_entries(&config.deny)?;
    let config_file = fs.resolve(&config_file)?;
    let mut always_read = Vec::new();
    for name in ALWAYS_READ {
        always_read.push(fs.resolve(&join_path(&home, name))?);
    }
    always_read.push(fs.resolve(&git_config_path(&home, xdg_config_home.as_deref()))?);
    let keychains = fs.resolve(&join_path(&home, "Library/Keychains"))?;

    let mut granted_roots = read_write.roots.clone();
    granted_roots.extend(read_entries.clone());
    granted_roots.extend(launcher_reads.clone());
    granted_roots.push(config_file.clone());

    // Seatbelt matches a grant against the directory's own realpath, so a
    // symlink inside it that resolves elsewhere stays denied. Report it
    // rather than granting the target: one config directory can hold links
    // into a whole dotfiles repository. Reads are open outside $HOME, so
    // only a write grant needs to hear about a target ungranted anywhere.
    let warn_denied_symlinks = |warnings: &mut Vec<String>,
                                dir: &str,
                                kind: PathKind,
                                scope: &str|
     -> Result<(), SandboxError> {
        if kind != PathKind::Dir {
            return Ok(());
        }
        for entry in fs.symlinks(dir) {
            let resolved = fs.resolve(&entry)?;
            if granted_roots.iter().any(|root| is_inside(&resolved, root)) {
                continue;
            }
            if scope == "read" && !is_inside(&resolved, &home_real) {
                continue;
            }
            warnings.push(format!(
                    "{dir} contains a symlink to {resolved}, which stays denied; add the target to read or write."
                ));
        }
        Ok(())
    };

    rules.push("(version 1)".into());
    rules.push("(allow default)".into());
    rules.push("(deny file-write*)".into());
    rules.push(format!(
        "(deny file-read* (subpath {}))",
        quote_seatbelt_path(&home_real)?
    ));
    // Node's realpathSync lstats arbitrary ancestors; content stays denied.
    rules.push(format!(
        "(allow file-read-metadata (subpath {}))",
        quote_seatbelt_path(&home_real)?
    ));

    // Directory listing for pickers: $HOME and the ancestors of every allowed
    // path, entry names only.
    let mut listed: BTreeSet<String> = BTreeSet::new();
    listed.insert(home_real.clone());
    let allowed_paths: Vec<String> = read_write
        .roots
        .iter()
        .chain(&read_entries)
        .chain(&launcher_reads)
        .chain(std::iter::once(&config_file))
        .cloned()
        .collect();
    for allowed in &allowed_paths {
        let mut dir = dirname(allowed);
        while is_inside(&dir, &home_real) && !listed.contains(&dir) {
            let parent = dirname(&dir);
            listed.insert(dir.clone());
            if parent == dir {
                break;
            }
            dir = parent;
        }
    }
    for dir in &listed {
        rules.push(format!(
            "(allow file-read-data (literal {}))",
            quote_seatbelt_path(dir)?
        ));
    }

    for path in &read_write.dirs {
        rules.push(format!(
            "(allow file-read* file-write* (subpath {}))",
            quote_seatbelt_path(path)?
        ));
    }
    for family in &read_write.families {
        let quoted = quote_seatbelt_path(family)?;
        rules.push(format!("(allow file-read* file-write* (literal {quoted}))"));
        let pattern = state_file_family_pattern(family)?;
        rules.push(format!(
            "(allow file-read* file-write* (regex #\"{pattern}\"))"
        ));
    }
    for path in &read_write.write {
        let kind = fs.kind(path);
        rules.push(format!(
            "(allow file-read* file-write* {})",
            target(path, kind)?
        ));
        warn_denied_symlinks(&mut warnings, path, kind, "write")?;
    }

    rules.push(format!(
        "(allow file-read* (literal {}))",
        quote_seatbelt_path(&config_file)?
    ));
    for path in &always_read {
        rules.push(format!(
            "(allow file-read* (literal {}))",
            quote_seatbelt_path(path)?
        ));
    }
    for binary in &provider_binaries {
        if read_write
            .roots
            .iter()
            .any(|root| is_inside(&binary.real_path, root))
        {
            warnings.push(format!(
                "Ignoring {} at {}: it sits in a writable directory, where an agent could replace it.",
                binary.command, binary.real_path
            ));
            continue;
        }
        rules.push(format!(
            "(allow file-read* (literal {}))",
            quote_seatbelt_path(&binary.real_path)?
        ));
        for dir in &binary.install_dirs {
            let resolved = fs.resolve(dir)?;
            rules.push(format!(
                "(allow file-read* (subpath {}))",
                quote_seatbelt_path(&resolved)?
            ));
        }
    }
    for path in &launcher_reads {
        let kind = fs.kind(path);
        rules.push(format!("(allow file-read* {})", target(path, kind)?));
    }
    for entry in &read_entries {
        let kind = fs.kind(entry);
        rules.push(format!("(allow file-read* {})", target(entry, kind)?));
        warn_denied_symlinks(&mut warnings, entry, kind, "read")?;
    }

    for path in SYSTEM_READ_WRITE {
        rules.push(format!(
            "(allow file-write* (subpath {}))",
            quote_seatbelt_path(path)?
        ));
    }
    for device in DEVICE_LITERALS {
        rules.push(format!(
            "(allow file-write* (literal {}))",
            quote_seatbelt_path(device)?
        ));
    }
    rules.push("(allow file-write* (subpath \"/dev/fd\"))".into());
    rules.push("(allow file-write* (regex #\"^/dev/ttys[0-9]+$\"))".into());

    if config.allow_keychain {
        for path in [keychains, "/Library/Keychains".to_string()] {
            rules.push(format!(
                "(allow file-read* file-write* (subpath {}))",
                quote_seatbelt_path(&path)?
            ));
        }
    }

    // Last, so a deny always wins.
    for entry in &deny_entries {
        let kind = fs.kind(entry);
        rules.push(format!(
            "(deny file-read* file-write* {})",
            target(entry, kind)?
        ));
    }

    Ok(SeatbeltProfile {
        profile: format!("{}\n", rules.join("\n")),
        hash: sandbox_config_hash(&config, &home),
        warnings,
    })
}

fn is_placement_denied(file: &str, roots: &[String], families: &[String]) -> String {
    if let Some(root) = roots.iter().find(|root| is_inside(file, root)) {
        return format!("inside {root}");
    }
    if let Some(family) = families.iter().find(|family| matches_family(file, family)) {
        return format!("in the writable state-file family {family}");
    }
    String::new()
}

/// `^<family>(\.[^/]*)?(/.*)?$`: the family itself, a sibling suffixed with
/// `.tmp`/`.lock`, or a path below any of those.
fn matches_family(file: &str, family: &str) -> bool {
    let Some(rest) = file.strip_prefix(family) else {
        return false;
    };
    rest.is_empty() || rest.starts_with('.') || rest.starts_with('/')
}

/// The config file's own path and every parent must be out of reach of the
/// sandbox. Seatbelt checks a rename against the renamed directory's own
/// path, so a writable ancestor would let an agent move the folder and
/// replace the file.
pub fn assert_config_placement(
    config_file: &str,
    paseo_home: &str,
    config: &SandboxConfig,
    providers: &[ProviderSandboxPaths],
    home: &str,
    burrow_home: Option<&str>,
    worktrees_root: Option<&str>,
    fs: &dyn SandboxFilesystem,
) -> Result<(), SandboxError> {
    let file = fs.resolve(config_file)?;
    let read_write = resolve_read_write(
        config,
        home,
        paseo_home,
        burrow_home,
        worktrees_root,
        providers,
        fs,
    )?;
    let where_ = is_placement_denied(&file, &read_write.roots, &read_write.families);
    if !where_.is_empty() {
        return Err(SandboxError::unsafe_placement(format!(
            "{file} is {where_}, which sandboxed processes can write. Move sandbox.json out of it (default: ~/.config/paseo/sandbox.json)."
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sandbox::config::sandbox_config_hash;
    use crate::sandbox::provider_paths::collect_provider_sandbox_paths;
    use std::collections::BTreeMap;

    const HOME: &str = "/Users/test";

    struct FakeFs {
        files: Vec<String>,
        links: Vec<(String, String)>,
        symlinks: Vec<(String, Vec<String>)>,
    }

    impl FakeFs {
        fn new() -> Self {
            Self {
                files: Vec::new(),
                links: Vec::new(),
                symlinks: Vec::new(),
            }
        }
        fn files(mut self, files: &[&str]) -> Self {
            self.files = files.iter().map(|f| (*f).to_string()).collect();
            self
        }
        fn links(mut self, links: Vec<(String, String)>) -> Self {
            self.links = links;
            self
        }
        fn symlinks(mut self, dir: &str, entries: Vec<String>) -> Self {
            self.symlinks.push((dir.to_string(), entries));
            self
        }
    }

    impl SandboxFilesystem for FakeFs {
        fn resolve(&self, path: &str) -> Result<String, SandboxError> {
            let mut resolved = path.to_string();
            for (from, to) in &self.links {
                if path == from || path.starts_with(&format!("{from}/")) {
                    resolved = format!("{to}{}", &path[from.len()..]);
                    break;
                }
            }
            Ok(resolved)
        }
        fn kind(&self, path: &str) -> PathKind {
            if self.files.iter().any(|file| file == path) {
                PathKind::File
            } else {
                PathKind::Dir
            }
        }
        fn symlinks(&self, path: &str) -> Vec<String> {
            self.symlinks
                .iter()
                .find(|(dir, _)| dir == path)
                .map(|(_, entries)| entries.clone())
                .unwrap_or_default()
        }
    }

    fn config(json: serde_json::Value) -> SandboxConfig {
        serde_json::from_value(json).unwrap()
    }

    fn build(
        overrides: impl FnOnce(&mut SeatbeltProfileInput<'_>),
        fs: &FakeFs,
    ) -> Result<SeatbeltProfile, SandboxError> {
        let mut input = SeatbeltProfileInput {
            config: config(serde_json::json!({
                "enabled": true, "write": ["~/code"], "read": ["~/.zshrc"]
            })),
            home: HOME.into(),
            paseo_home: format!("{HOME}/.paseo"),
            config_file: format!("{HOME}/.config/paseo/sandbox.json"),
            providers: Vec::new(),
            provider_binaries: Vec::new(),
            launcher_reads: Vec::new(),
            burrow_home: None,
            worktrees_root: None,
            xdg_config_home: None,
            fs,
        };
        overrides(&mut input);
        build_seatbelt_profile(input)
    }

    #[test]
    fn orders_rules_so_deny_is_last_and_home_deny_precedes_reallows() {
        let fs = FakeFs::new();
        let built = build(
            |input| {
                input.config = config(serde_json::json!({
                    "enabled": true, "write": ["~/code"], "deny": ["~/code/secrets"]
                }));
            },
            &fs,
        )
        .unwrap();
        let lines: Vec<&str> = built.profile.trim().split('\n').collect();
        assert_eq!(
            &lines[..4],
            [
                "(version 1)",
                "(allow default)",
                "(deny file-write*)",
                "(deny file-read* (subpath \"/Users/test\"))"
            ]
        );
        assert_eq!(
            *lines.last().unwrap(),
            "(deny file-read* file-write* (subpath \"/Users/test/code/secrets\"))"
        );
        let deny_index = lines
            .iter()
            .position(|line| line.starts_with("(deny file-read* (subpath"))
            .unwrap();
        let write_allow = lines
            .iter()
            .position(|line| line.contains("/Users/test/code\""))
            .unwrap();
        assert!(write_allow > deny_index);
    }

    #[test]
    fn uses_literal_for_files_and_subpath_for_directories() {
        let fs = FakeFs::new().files(&[&format!("{HOME}/.zshrc")]);
        let built = build(|_| {}, &fs).unwrap();
        assert!(
            built
                .profile
                .contains("(allow file-read* (literal \"/Users/test/.zshrc\"))")
        );
        assert!(
            built
                .profile
                .contains("(allow file-read* file-write* (subpath \"/Users/test/code\"))")
        );
    }

    #[test]
    fn resolves_symlinks_including_for_paths_that_do_not_exist_yet() {
        let fs = FakeFs::new().links(vec![(format!("{HOME}/code"), "/Volumes/work/code".into())]);
        let built = build(|_| {}, &fs).unwrap();
        assert!(built.profile.contains("(subpath \"/Volumes/work/code\")"));
        assert!(!built.profile.contains("(subpath \"/Users/test/code\")"));
    }

    #[test]
    fn lists_home_and_allowed_paths_ancestors() {
        let fs = FakeFs::new();
        let built = build(
            |input| {
                input.config = config(serde_json::json!({
                    "enabled": true, "write": ["~/a/b/c"]
                }));
            },
            &fs,
        )
        .unwrap();
        for dir in [
            HOME,
            "/Users/test/a",
            "/Users/test/a/b",
            "/Users/test/.config",
            "/Users/test/.config/paseo",
        ] {
            assert!(
                built
                    .profile
                    .contains(&format!("(allow file-read-data (literal \"{dir}\"))")),
                "{dir}: {}",
                built.profile
            );
        }
    }

    #[test]
    fn quotes_backslashes_and_quotes() {
        assert_eq!(quote_seatbelt_string("/a\"b\\c"), "\"/a\\\"b\\\\c\"");
    }

    #[test]
    fn grants_keychain_only_when_allowed() {
        let fs = FakeFs::new();
        let on = build(|_| {}, &fs).unwrap();
        let off = build(
            |input| {
                input.config = config(serde_json::json!({
                    "enabled": true, "allowKeychain": false
                }));
            },
            &fs,
        )
        .unwrap();
        assert!(on.profile.contains("/Users/test/Library/Keychains"));
        assert!(!off.profile.contains("Keychains"));
    }

    #[test]
    fn ignores_a_provider_binary_that_sits_in_a_writable_directory() {
        let fs = FakeFs::new();
        let built = build(
            |input| {
                input.provider_binaries = vec![
                    ResolvedProviderBinary {
                        command: "claude".into(),
                        real_path: format!("{HOME}/code/bin/claude"),
                        install_dirs: Vec::new(),
                    },
                    ResolvedProviderBinary {
                        command: "pi".into(),
                        real_path: format!("{HOME}/Library/pnpm/pi"),
                        install_dirs: vec![format!("{HOME}/Library/pnpm")],
                    },
                ];
            },
            &fs,
        )
        .unwrap();
        assert!(!built.profile.contains("/Users/test/code/bin/claude"));
        assert_eq!(built.warnings.len(), 1);
        assert!(
            built
                .profile
                .contains("(allow file-read* (literal \"/Users/test/Library/pnpm/pi\"))")
        );
        assert!(
            built
                .profile
                .contains("(allow file-read* (subpath \"/Users/test/Library/pnpm\"))")
        );
    }

    #[test]
    fn grants_provider_state_dirs_and_file_families() {
        let fs = FakeFs::new();
        let built = build(
            |input| {
                input.providers = vec![ProviderSandboxPaths {
                    provider_id: "claude".into(),
                    state_dirs: vec![format!("{HOME}/.claude")],
                    state_file_families: vec![format!("{HOME}/.claude.json")],
                    command: Some("claude".into()),
                    binary_install_dirs: Vec::new(),
                }];
            },
            &fs,
        )
        .unwrap();
        assert!(
            built
                .profile
                .contains("(allow file-read* file-write* (subpath \"/Users/test/.claude\"))")
        );
        assert!(
            built
                .profile
                .contains("(literal \"/Users/test/.claude.json\")")
        );
        assert!(
            built
                .profile
                .contains("(regex #\"^/Users/test/\\.claude\\.json(\\.[^/]*)?(/.*)?$\")")
        );
    }

    #[test]
    fn grants_burrow_home_and_worktrees_root_read_write() {
        let fs = FakeFs::new();
        let built = build(
            |input| {
                input.burrow_home = Some(format!("{HOME}/.burrow"));
                input.worktrees_root = Some("/Volumes/worktrees".into());
            },
            &fs,
        )
        .unwrap();
        assert!(
            built
                .profile
                .contains("(allow file-read* file-write* (subpath \"/Users/test/.burrow\"))")
        );
        assert!(
            built
                .profile
                .contains("(allow file-read* file-write* (subpath \"/Volumes/worktrees\"))")
        );
    }

    #[test]
    fn placement_rejects_config_inside_burrow_home_or_worktrees_root() {
        let fs = FakeFs::new();
        let (_, paseo_home) = base_placement();
        let config = config(serde_json::json!({}));
        for (file, burrow_home, worktrees_root) in [
            (
                format!("{HOME}/.burrow/paseo/sandbox.json"),
                Some(format!("{HOME}/.burrow")),
                None,
            ),
            (
                format!("/Volumes/worktrees/paseo/sandbox.json"),
                Some(format!("{HOME}/.burrow")),
                Some("/Volumes/worktrees".to_string()),
            ),
        ] {
            let error = assert_config_placement(
                &file,
                &paseo_home,
                &config,
                &[],
                HOME,
                burrow_home.as_deref(),
                worktrees_root.as_deref(),
                &fs,
            )
            .unwrap_err();
            assert_eq!(error.code, "SANDBOX_CONFIG_UNSAFE", "{file}: {error}");
        }
    }

    #[test]
    fn grants_git_config_under_launcher_xdg_config_home_read_only() {
        let fs = FakeFs::new();
        let defaults = build(|_| {}, &fs).unwrap();
        assert!(
            defaults
                .profile
                .contains("(allow file-read* (literal \"/Users/test/.config/git/config\"))")
        );
        assert!(
            defaults
                .profile
                .contains("(allow file-read* (literal \"/Users/test/.gitconfig\"))")
        );
        let custom = build(
            |input| {
                input.xdg_config_home = Some("/Volumes/xdg".into());
            },
            &fs,
        )
        .unwrap();
        assert!(
            custom
                .profile
                .contains("(allow file-read* (literal \"/Volumes/xdg/git/config\"))")
        );
        assert!(
            !custom
                .profile
                .contains("(literal \"/Users/test/.config/git/config\")")
        );
    }

    #[test]
    fn hash_covers_config_not_generated_text() {
        let fs = FakeFs::new();
        let a = build(|_| {}, &fs).unwrap();
        let b = build(
            |input| {
                input.provider_binaries = vec![ResolvedProviderBinary {
                    command: "x".into(),
                    real_path: "/opt/x".into(),
                    install_dirs: Vec::new(),
                }];
            },
            &fs,
        )
        .unwrap();
        assert_eq!(a.hash, b.hash);
        let original = config(serde_json::json!({
            "enabled": true, "write": ["~/code"], "read": ["~/.zshrc"]
        }));
        assert_eq!(sandbox_config_hash(&original, HOME), a.hash);
        let changed = config(serde_json::json!({
            "enabled": true, "write": ["~/other"], "read": ["~/.zshrc"]
        }));
        assert_ne!(sandbox_config_hash(&changed, HOME), a.hash);
    }

    #[test]
    fn warns_about_granted_dir_symlink_to_denied_home_path_only() {
        let fs = FakeFs::new()
            .symlinks(
                &format!("{HOME}/code"),
                vec![
                    format!("{HOME}/code/link-to-denied"),
                    format!("{HOME}/code/link-to-outside"),
                ],
            )
            .links(vec![
                (
                    format!("{HOME}/code/link-to-denied"),
                    format!("{HOME}/.ssh/id_rsa"),
                ),
                (
                    format!("{HOME}/code/link-to-outside"),
                    "/outside/target.txt".into(),
                ),
            ])
            .files(&[&format!("{HOME}/.zshrc")]);
        let built = build(|_| {}, &fs).unwrap();
        let mut warnings = built.warnings.clone();
        warnings.sort();
        let mut expected = vec![
            format!(
                "{HOME}/code contains a symlink to /outside/target.txt, which stays denied; add the target to read or write."
            ),
            format!(
                "{HOME}/code contains a symlink to {HOME}/.ssh/id_rsa, which stays denied; add the target to read or write."
            ),
        ];
        expected.sort();
        assert_eq!(warnings, expected);
    }

    fn base_placement() -> (String, String) {
        (
            format!("{HOME}/.config/paseo/sandbox.json"),
            format!("{HOME}/.paseo"),
        )
    }

    #[test]
    fn placement_accepts_default_location_and_rejects_writable_roots() {
        let fs = FakeFs::new();
        let (file, paseo_home) = base_placement();
        let default = config(serde_json::json!({"write": ["~/code"]}));
        assert!(
            assert_config_placement(&file, &paseo_home, &default, &[], HOME, None, None, &fs)
                .is_ok()
        );
        for write in ["~/.config", "~/.config/paseo"] {
            let rejecting = config(serde_json::json!({"write": [write]}));
            let error =
                assert_config_placement(&file, &paseo_home, &rejecting, &[], HOME, None, None, &fs)
                    .unwrap_err();
            assert_eq!(error.code, "SANDBOX_CONFIG_UNSAFE", "{write}: {error}");
        }
        let config_in_paseo = format!("{HOME}/.paseo/sandbox.json");
        let error = assert_config_placement(
            &config_in_paseo,
            &paseo_home,
            &default,
            &[],
            HOME,
            None,
            None,
            &fs,
        )
        .unwrap_err();
        assert_eq!(error.code, "SANDBOX_CONFIG_UNSAFE");
        let config_in_cache = format!("{HOME}/.cache/paseo/sandbox.json");
        let error = assert_config_placement(
            &config_in_cache,
            &paseo_home,
            &default,
            &[],
            HOME,
            None,
            None,
            &fs,
        )
        .unwrap_err();
        assert_eq!(error.code, "SANDBOX_CONFIG_UNSAFE");
    }

    #[test]
    fn placement_rejects_hostile_xdg_matching_state_file_family() {
        let fs = FakeFs::new();
        let (_, paseo_home) = base_placement();
        let providers = vec![ProviderSandboxPaths {
            provider_id: "claude".into(),
            state_dirs: vec![format!("{HOME}/.claude")],
            state_file_families: vec![format!("{HOME}/.claude.json")],
            command: None,
            binary_install_dirs: Vec::new(),
        }];
        let config = config(serde_json::json!({}));
        for file in [
            format!("{HOME}/.claude.json/paseo/sandbox.json"),
            format!("{HOME}/.claude.json.lock/paseo/sandbox.json"),
        ] {
            let error = assert_config_placement(
                &file,
                &paseo_home,
                &config,
                &providers,
                HOME,
                None,
                None,
                &fs,
            )
            .unwrap_err();
            assert_eq!(error.code, "SANDBOX_CONFIG_UNSAFE", "{file}: {error}");
        }
    }

    #[test]
    fn shared_gemini_skills_declaration_gives_the_exact_path() {
        let fs = FakeFs::new();
        let env = BTreeMap::new();
        let providers = collect_provider_sandbox_paths(&env, HOME);
        let built = build(
            |input| {
                input.providers = providers;
            },
            &fs,
        )
        .unwrap();
        assert!(built.profile.contains(
            "(allow file-read* file-write* (subpath \"/Users/test/.gemini/config/skills\"))"
        ));
    }
}

#[cfg(all(test, target_os = "macos"))]
mod macos_tests {
    use super::*;
    use crate::sandbox::config::{SandboxConfig, join_path};
    use crate::sandbox::filesystem::create_sandbox_filesystem;
    use crate::sandbox::launch::resolve_ps_helper;
    use std::path::{Path, PathBuf};
    use std::process::{Command, Stdio};

    fn can_run(test: &str) -> bool {
        if std::env::var_os("PASEO_SANDBOX").is_some_and(|v| !v.is_empty()) {
            use std::io::Write as _;
            let _ = writeln!(
                std::io::stderr(),
                "SKIP {test}: real sandbox-exec tests cannot run inside a Paseo sandbox (PASEO_SANDBOX is set)"
            );
            if std::env::var_os("BURROW_REQUIRE_REAL_SANDBOX").is_some_and(|v| !v.is_empty()) {
                panic!("{test} requires a real sandbox-exec but PASEO_SANDBOX is set");
            }
            return false;
        }
        let output = Command::new("/usr/bin/sandbox-exec")
            .args(["-p", "(version 1)(allow default)", "/usr/bin/true"])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
        match output {
            Ok(status) if status.success() => true,
            other => {
                panic!("{test}: unsandboxed macOS cannot run /usr/bin/sandbox-exec: {other:?}")
            }
        }
    }

    fn fixture(name: &str) -> Option<(PathBuf, String)> {
        if !can_run(name) {
            return None;
        }
        let exe = std::env::current_exe().unwrap();
        let root = exe
            .parent()
            .unwrap()
            .join("sandbox-tests")
            .join(format!("{name}-{}", uuid::Uuid::new_v4().simple()));
        let home = std::fs::canonicalize({
            std::fs::create_dir_all(&root).unwrap();
            root.clone()
        })
        .unwrap();
        let home_text = home.to_string_lossy().into_owned();
        for dir in [
            "code/project",
            "code/project/secrets",
            "ro",
            ".ssh",
            ".config/paseo",
            "toolchain",
            ".paseo",
        ] {
            std::fs::create_dir_all(home.join(dir)).unwrap();
        }
        let write = |path: &str, data: &str| {
            std::fs::write(home.join(path), data).unwrap();
        };
        write("code/project/file.txt", "work");
        write("code/project/secrets/key", "secret");
        write("ro/readme", "ro");
        write(".ssh/id_rsa", "PRIVATE");
        write(".config/paseo/sandbox.json", "{}");
        write("toolchain/tool.sh", "#!/bin/sh\necho tool-ran\n");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(
                home.join("toolchain/tool.sh"),
                std::fs::Permissions::from_mode(0o755),
            )
            .unwrap();
        }
        let outside = home.join("outside");
        std::fs::create_dir_all(&outside).unwrap();
        write("outside/target.txt", "linked");
        #[cfg(unix)]
        {
            std::os::unix::fs::symlink(
                home.join("outside/target.txt"),
                home.join("code/link-outside"),
            )
            .unwrap();
            std::os::unix::fs::symlink(home.join(".ssh/id_rsa"), home.join("code/link-denied"))
                .unwrap();
        }
        Some((home, home_text))
    }

    fn build(home: &str) -> (String, Vec<String>, String) {
        let ps_helper = resolve_ps_helper().expect("ps helper");
        let config = SandboxConfig {
            enabled: true,
            write: vec![join_path(home, "code")],
            read: vec![join_path(home, "ro")],
            deny: vec![join_path(home, "code/project/secrets")],
            allow_keychain: false,
        };
        let built = build_seatbelt_profile(SeatbeltProfileInput {
            config,
            home: home.into(),
            paseo_home: join_path(home, ".paseo"),
            config_file: join_path(home, ".config/paseo/sandbox.json"),
            providers: Vec::new(),
            provider_binaries: vec![ResolvedProviderBinary {
                command: "tool".into(),
                real_path: join_path(home, "toolchain/tool.sh"),
                install_dirs: vec![join_path(home, "toolchain")],
            }],
            launcher_reads: vec![ps_helper.clone()],
            burrow_home: Some(join_path(home, ".burrow")),
            worktrees_root: Some(join_path(home, "worktrees")),
            xdg_config_home: Some(join_path(home, ".config")),
            fs: &create_sandbox_filesystem(),
        })
        .unwrap();
        (built.profile, built.warnings, ps_helper)
    }

    fn run(profile: &str, script: &str) -> std::process::Output {
        Command::new("/usr/bin/sandbox-exec")
            .args(["-p", profile, "/bin/sh", "-c", script])
            .output()
            .unwrap()
    }

    #[test]
    fn denials_and_allowlists_hold_under_real_sandbox_exec() {
        let Some((home, home_text)) = fixture("real-profile") else {
            return;
        };
        let (profile, warnings, ps_helper) = build(&home_text);
        assert!(
            run(&profile, &format!("cat {home_text}/.ssh/id_rsa"))
                .status
                .code()
                != Some(0)
        );
        assert_eq!(
            String::from_utf8_lossy(
                &run(&profile, &format!("cat {home_text}/code/project/file.txt")).stdout
            ),
            "work"
        );
        assert_eq!(
            String::from_utf8_lossy(&run(&profile, &format!("cat {home_text}/ro/readme")).stdout),
            "ro"
        );
        assert!(
            run(&profile, &format!("echo x > {home_text}/ro/new"))
                .status
                .code()
                != Some(0)
        );
        assert!(
            run(&profile, &format!("echo x > {home_text}/code/project/new"))
                .status
                .success()
        );
        assert!(
            run(&profile, &format!("echo x > {home_text}/elsewhere"))
                .status
                .code()
                != Some(0)
        );
        assert!(
            run(
                &profile,
                &format!("cat {home_text}/code/project/secrets/key")
            )
            .status
            .code()
                != Some(0)
        );
        assert!(
            run(
                &profile,
                &format!("echo x > {home_text}/code/project/secrets/new")
            )
            .status
            .code()
                != Some(0)
        );
        assert_eq!(
            String::from_utf8_lossy(
                &run(
                    &profile,
                    &format!("cat {home_text}/.config/paseo/sandbox.json")
                )
                .stdout
            ),
            "{}"
        );
        assert!(
            run(
                &profile,
                &format!("echo x > {home_text}/.config/paseo/sandbox.json")
            )
            .status
            .code()
                != Some(0)
        );
        assert!(
            run(
                &profile,
                &format!("mv {home_text}/.config/paseo {home_text}/.config/moved")
            )
            .status
            .code()
                != Some(0)
        );
        assert_eq!(
            String::from_utf8_lossy(
                &run(&profile, &format!("{home_text}/toolchain/tool.sh")).stdout
            )
            .trim(),
            "tool-ran"
        );
        assert_eq!(
            String::from_utf8_lossy(
                &run(&profile, &format!("cat {home_text}/code/link-outside")).stdout
            ),
            "linked"
        );
        assert!(
            warnings.iter().any(|w| w.contains(".ssh/id_rsa")),
            "{warnings:?}"
        );
        // The helper answers the daemon's queries from inside the sandbox.
        let out = run(
            &profile,
            &format!(
                "{} -ww -p {} -o lstart= -o command=",
                ps_helper,
                std::process::id()
            ),
        );
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        let _ = std::fs::remove_dir_all(Path::new(&home));
    }

    #[test]
    fn ps_on_the_sandbox_path_is_the_helper_and_bin_ps_is_refused() {
        let Some((home, home_text)) = fixture("real-ps") else {
            return;
        };
        let (profile, _, ps_helper) = build(&home_text);
        let shim_dir = home.join(".paseo/bin");
        std::fs::create_dir_all(&shim_dir).unwrap();
        let shim = shim_dir.join("ps");
        #[cfg(unix)]
        std::os::unix::fs::symlink(&ps_helper, &shim).unwrap();
        let out = Command::new("/usr/bin/sandbox-exec")
            .args([
                "-p",
                &profile,
                "/bin/sh",
                "-c",
                &format!("command -v ps; ps -p {} -o pid=", std::process::id()),
            ])
            .env(
                "PATH",
                format!(
                    "{}:{}",
                    shim_dir.display(),
                    std::env::var("PATH").unwrap_or_default()
                ),
            )
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        let text = String::from_utf8_lossy(&out.stdout);
        assert!(text.starts_with(&shim.display().to_string()), "{text}");
        assert!(text.contains(&std::process::id().to_string()), "{text}");
        assert!(run(&profile, "/bin/ps aux").status.code() != Some(0));
        let _ = std::fs::remove_dir_all(&home);
    }
}
