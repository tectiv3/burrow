//! Builds the `sandbox-exec` launch: the profile, the launcher environment
//! claim, and the `ps` shim under `$PASEO_HOME/bin`.

use std::collections::BTreeMap;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use super::config::{
    SandboxError, read_sandbox_config, resolve_xdg_config_home, sandbox_config_path,
    strip_sandbox_env,
};
use super::filesystem::{SandboxFilesystem, create_sandbox_filesystem};
use super::profile::{
    ResolvedProviderBinary, SeatbeltProfileInput, assert_config_placement, build_seatbelt_profile,
};
use super::provider_paths::collect_provider_sandbox_paths;

pub const SANDBOX_EXEC: &str = "/usr/bin/sandbox-exec";
pub const PS_SHIM_DIRECTORY: &str = "bin";
const PS_HELPER_NAME: &str = "paseo-ps";

#[derive(Debug, Clone)]
pub struct SandboxLaunch {
    pub command: PathBuf,
    pub args: Vec<std::ffi::OsString>,
    pub env: BTreeMap<String, String>,
    pub hash: String,
    pub warnings: Vec<String>,
}

#[derive(Debug, Clone)]
pub struct PrepareSandboxLaunchInput {
    pub paseo_home: PathBuf,
    pub command: PathBuf,
    pub args: Vec<std::ffi::OsString>,
    /// The launcher's own environment: the only environment the profile is
    /// derived from.
    pub env: BTreeMap<String, String>,
    /// Overrides the target OS for tests (`darwin`, `linux`).
    pub platform: Option<String>,
    pub sandbox_exec: Option<PathBuf>,
    pub home: Option<PathBuf>,
    /// Burrow's state directory (`--home`, `$BURROW_HOME`, else `~/.burrow`).
    pub burrow_home: Option<PathBuf>,
    /// `--worktrees-root`, when given; else inside `burrow_home`.
    pub worktrees_root: Option<PathBuf>,
}

fn home_of(env: &BTreeMap<String, String>) -> PathBuf {
    let from_env = env
        .get("HOME")
        .or_else(|| env.get("USERPROFILE"))
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty());
    from_env
        .map(PathBuf::from)
        .or_else(|| std::env::var_os("HOME").map(PathBuf::from))
        .unwrap_or_default()
}

fn resolve_launch_environment(input: &PrepareSandboxLaunchInput) -> (PathBuf, String, String) {
    let env_home = input
        .env
        .get("HOME")
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty());
    let home = input
        .home
        .clone()
        .or_else(|| env_home.map(PathBuf::from))
        .unwrap_or_else(|| home_of(&input.env));
    let env_path = input
        .env
        .get("PATH")
        .map(|v| v.trim().to_string())
        .unwrap_or_default();
    let home_text = home.to_string_lossy().into_owned();
    let xdg_config_home = resolve_xdg_config_home(&input.env, &home_text);
    (home, env_path, xdg_config_home)
}

#[cfg(unix)]
fn is_executable(path: &Path) -> bool {
    use std::os::unix::fs::PermissionsExt;
    std::fs::metadata(path)
        .map(|meta| meta.is_file() && meta.permissions().mode() & 0o111 != 0)
        .unwrap_or(false)
}

#[cfg(not(unix))]
fn is_executable(path: &Path) -> bool {
    path.is_file()
}

fn find_on_path(command: &str, path_value: &str) -> Option<String> {
    for dir in std::env::split_paths(path_value) {
        if !dir.is_absolute() {
            continue;
        }
        let candidate = dir.join(command);
        if is_executable(&candidate) {
            let resolved = std::fs::canonicalize(&candidate).unwrap_or(candidate);
            return Some(resolved.to_string_lossy().into_owned());
        }
    }
    None
}

fn ps_helper_candidates() -> Vec<PathBuf> {
    let mut candidates = Vec::new();
    if let Ok(exe) = std::env::current_exe()
        && let Some(dir) = exe.parent()
    {
        candidates.push(dir.join(PS_HELPER_NAME));
        if dir.file_name() == Some(std::ffi::OsStr::new("deps"))
            && let Some(parent) = dir.parent()
        {
            candidates.push(parent.join(PS_HELPER_NAME));
        }
    }
    if let Some(built) = option_env!("BURROW_PS_HELPER") {
        candidates.push(PathBuf::from(built));
    }
    candidates
}

/// The compiled `ps` helper beside the daemon (or, in a test build, the one
/// the build script put in the profile directory).
pub fn resolve_ps_helper() -> Result<String, SandboxError> {
    let candidates = ps_helper_candidates();
    for candidate in &candidates {
        if candidate.is_file() {
            let resolved = std::fs::canonicalize(candidate).unwrap_or_else(|_| candidate.clone());
            return Ok(resolved.to_string_lossy().into_owned());
        }
    }
    let shown = candidates
        .first()
        .map(|path| path.display().to_string())
        .unwrap_or_else(|| PS_HELPER_NAME.to_string());
    Err(SandboxError::unavailable(format!(
        "{shown} is missing. Build it with: cargo build --release -p burrow-daemon"
    )))
}

fn shell_quote(value: &str) -> String {
    format!("'{}'", value.replace('\'', "'\\''"))
}

/// `ps` is one of the setuid binaries `sandbox-exec` refuses to exec, so
/// every process under the sandbox finds a stand-in first on PATH. Reconciled
/// on each launch: an update moves the helper, and a stale link would be
/// worse than none. Returns the directory to prepend, or `None` when neither
/// a symlink nor a wrapper could be written.
fn install_ps_shim(paseo_home: &Path, helper: &str) -> Option<PathBuf> {
    let directory = paseo_home.join(PS_SHIM_DIRECTORY);
    let shim = directory.join("ps");
    let _ = crate::paseo_lock::private_dir(&directory);
    let remove_shim = || match std::fs::remove_file(&shim) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error),
    };
    #[cfg(unix)]
    {
        if remove_shim().is_ok() && std::os::unix::fs::symlink(helper, &shim).is_ok() {
            return Some(directory);
        }
    }
    // A filesystem without symlinks still gets a wrapper, as long as the path
    // is free again.
    if remove_shim().is_err() {
        return None;
    }
    let wrapper = format!("#!/bin/sh\nexec {} \"$@\"\n", shell_quote(helper));
    if crate::paseo_lock::private_file(&shim)
        .and_then(|mut file| {
            use std::io::Write;
            file.write_all(wrapper.as_bytes())
        })
        .is_err()
    {
        return None;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if std::fs::set_permissions(&shim, std::fs::Permissions::from_mode(0o755)).is_err() {
            return None;
        }
    }
    Some(directory)
}

// Puts the shim directory first without duplicating a copy already on PATH.
fn prepend_to_path(path_value: &str, directory: &str) -> String {
    let mut entries: Vec<&str> = path_value
        .split(':')
        .filter(|entry| !entry.is_empty() && *entry != directory)
        .collect();
    entries.insert(0, directory);
    entries.join(":")
}

fn preflight(sandbox_exec: &Path, profile: &str) -> Result<(), SandboxError> {
    let mut child = Command::new(sandbox_exec)
        .args(["-p", profile, "/usr/bin/true"])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|error| {
            SandboxError::unavailable(format!(
                "{} is not available on this machine: {error}",
                sandbox_exec.display()
            ))
        })?;
    let deadline = Instant::now() + Duration::from_secs(10);
    let status = loop {
        match child.try_wait() {
            Ok(Some(status)) => break Some(status),
            Ok(None) if Instant::now() >= deadline => {
                let _ = child.kill();
                let _ = child.wait();
                break None;
            }
            Ok(None) => std::thread::sleep(Duration::from_millis(10)),
            Err(_) => {
                let _ = child.kill();
                let _ = child.wait();
                break None;
            }
        }
    };
    let mut stderr = String::new();
    if let Some(mut pipe) = child.stderr.take() {
        let _ = pipe.read_to_string(&mut stderr);
    }
    let stderr = stderr.trim().to_string();
    match status {
        Some(status) if status.success() => Ok(()),
        Some(_) => {
            let detail = if stderr.is_empty() {
                "sandbox profile was rejected".to_string()
            } else {
                stderr.clone()
            };
            let nest = if stderr.to_lowercase().contains("not permitted") {
                " (sandbox-exec cannot nest: start the daemon from a shell outside Paseo terminals)"
            } else {
                ""
            };
            Err(SandboxError::profile_invalid(format!(
                "The sandbox profile was rejected by {}: {detail}{nest}",
                sandbox_exec.display()
            )))
        }
        None => Err(SandboxError::profile_invalid(format!(
            "The sandbox profile check with {} timed out",
            sandbox_exec.display()
        ))),
    }
}

/// The command a daemon is started with when `sandbox.json` enables the
/// sandbox, or `None` when it does not. Throws a `SandboxError`
/// (`SANDBOX_UNAVAILABLE`, `SANDBOX_CONFIG_UNSAFE`, `SANDBOX_PROFILE_INVALID`)
/// rather than starting unsandboxed: a user who turned it on expects it.
pub fn prepare_sandbox_launch(
    input: PrepareSandboxLaunchInput,
) -> Result<Option<SandboxLaunch>, SandboxError> {
    let (home_path, env_path, xdg_config_home) = resolve_launch_environment(&input);
    let home = home_path.to_string_lossy().into_owned();
    let config_file = sandbox_config_path(&input.env, &home);
    let config = read_sandbox_config(&config_file)?;
    if !config.enabled {
        return Ok(None);
    }

    let platform = input
        .platform
        .clone()
        .unwrap_or_else(|| std::env::consts::OS.to_string());
    let sandbox_exec = input
        .sandbox_exec
        .clone()
        .unwrap_or_else(|| PathBuf::from(SANDBOX_EXEC));
    let available = (platform == "darwin" || platform == "macos") && is_executable(&sandbox_exec);
    if !available {
        return Err(SandboxError::unavailable(format!(
            "The sandbox is enabled in {} but {} is not available on this machine. Set \"enabled\": false to run without it.",
            config_file.display(),
            sandbox_exec.display()
        )));
    }

    let providers = collect_provider_sandbox_paths(&input.env, &home);
    let fs = create_sandbox_filesystem();
    let paseo_home = input.paseo_home.to_string_lossy().into_owned();
    let config_file_text = config_file.to_string_lossy().into_owned();
    let burrow_home = input
        .burrow_home
        .as_ref()
        .map(|path| path.to_string_lossy().into_owned());
    let worktrees_root = input
        .worktrees_root
        .as_ref()
        .map(|path| path.to_string_lossy().into_owned());
    assert_config_placement(
        &config_file_text,
        &paseo_home,
        &config,
        &providers,
        &home,
        burrow_home.as_deref(),
        worktrees_root.as_deref(),
        &fs,
    )?;

    let provider_binaries: Vec<ResolvedProviderBinary> = providers
        .iter()
        .filter_map(|provider| {
            let command = provider.command.as_ref()?;
            let real_path = find_on_path(command, &env_path)?;
            Some(ResolvedProviderBinary {
                command: command.clone(),
                real_path,
                install_dirs: provider.binary_install_dirs.clone(),
            })
        })
        .collect();

    let ps_helper = resolve_ps_helper()?;
    let command_text = input.command.to_string_lossy().into_owned();
    let mut launcher_reads = vec![ps_helper.clone()];
    let command_read = if Path::new(&command_text).is_absolute() {
        let resolved = fs.resolve(&command_text)?;
        resolved
    } else if let Some(found) = find_on_path(&command_text, &env_path) {
        found
    } else {
        command_text.clone()
    };
    launcher_reads.push(command_read);

    let built = build_seatbelt_profile(SeatbeltProfileInput {
        config: config.clone(),
        home: home.clone(),
        paseo_home: paseo_home.clone(),
        config_file: config_file_text,
        providers,
        provider_binaries,
        launcher_reads,
        burrow_home,
        worktrees_root,
        xdg_config_home: Some(xdg_config_home),
        fs: &fs,
    })?;
    let mut warnings = built.warnings.clone();
    let shim_directory = install_ps_shim(&input.paseo_home, &ps_helper);
    if shim_directory.is_none() {
        warnings.push(format!(
            "Could not install the sandbox `ps` shim in {}; `ps` stays unavailable inside the sandbox.",
            input.paseo_home.join(PS_SHIM_DIRECTORY).display()
        ));
    }

    // A profile that fails here would otherwise fail in a background spawn
    // with stdio ignored.
    preflight(&sandbox_exec, &built.profile)?;

    let mut env = strip_sandbox_env(&input.env);
    env.insert(super::state::SANDBOX_ENV.into(), "seatbelt".into());
    env.insert(super::state::SANDBOX_HASH_ENV.into(), built.hash.clone());
    env.insert(super::state::PS_HELPER_ENV.into(), ps_helper);
    if let Some(directory) = &shim_directory {
        env.insert(
            "PATH".into(),
            prepend_to_path(&env_path, &directory.to_string_lossy()),
        );
    }

    let mut args: Vec<std::ffi::OsString> = vec![
        "-p".into(),
        built.profile.into(),
        input.command.into_os_string(),
    ];
    args.extend(input.args);

    Ok(Some(SandboxLaunch {
        command: sandbox_exec,
        args,
        env,
        hash: built.hash,
        warnings,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sandbox::config::{INVALID, PROFILE_INVALID, UNAVAILABLE, UNSAFE};
    use std::collections::BTreeMap;
    use std::path::PathBuf;

    fn fixture_root(name: &str) -> PathBuf {
        let exe = std::env::current_exe().unwrap();
        let base = exe.parent().unwrap();
        let root = base
            .join("sandbox-tests")
            .join(format!("{name}-{}", uuid::Uuid::new_v4().simple()));
        std::fs::create_dir_all(root.join(".config/paseo")).unwrap();
        std::fs::canonicalize(root).unwrap()
    }

    fn fixture(name: &str, config: Option<&str>) -> PrepareSandboxLaunchInput {
        let root = fixture_root(name);
        if let Some(config) = config {
            std::fs::write(root.join(".config/paseo/sandbox.json"), config).unwrap();
        }
        let mut env = BTreeMap::new();
        env.insert("PATH".into(), "/usr/bin:/bin".into());
        env.insert(
            "XDG_CONFIG_HOME".into(),
            root.join(".config").to_string_lossy().into_owned(),
        );
        env.insert("HOME".into(), root.to_string_lossy().into_owned());
        PrepareSandboxLaunchInput {
            paseo_home: root.join(".paseo"),
            command: std::env::current_exe().unwrap(),
            args: vec!["--listen".into(), "127.0.0.1:0".into()],
            env,
            platform: None,
            sandbox_exec: None,
            home: Some(root.clone()),
            burrow_home: Some(root.join(".burrow")),
            worktrees_root: Some(root.join("worktrees")),
        }
    }

    #[cfg(unix)]
    fn stub_sandbox_exec(root: &Path, name: &str, body: &str) -> PathBuf {
        use std::os::unix::fs::PermissionsExt;
        let path = root.join(name);
        std::fs::write(&path, body).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
        path
    }

    fn accepting(root: &Path) -> PathBuf {
        stub_sandbox_exec(root, "accepting-sandbox-exec", "#!/bin/sh\nexit 0\n")
    }

    #[test]
    fn missing_or_disabled_config_returns_none() {
        let input = fixture("launch-none", None);
        assert!(prepare_sandbox_launch(input.clone()).unwrap().is_none());
        let disabled = fixture("launch-off", Some(r#"{"enabled": false}"#));
        assert!(prepare_sandbox_launch(disabled).unwrap().is_none());
        let _ = std::fs::remove_dir_all(input.paseo_home.parent().unwrap());
    }

    #[test]
    fn refuses_a_broken_config_rather_than_starting_unsandboxed() {
        for config in ["{ nope", r#"{"enabled": true, "write": ["relative"]}"#] {
            let input = fixture("launch-broken", Some(config));
            let error = prepare_sandbox_launch(input.clone()).unwrap_err();
            assert_eq!(error.code, INVALID, "{config}: {error}");
            let _ = std::fs::remove_dir_all(input.paseo_home.parent().unwrap());
        }
    }

    #[test]
    fn fails_closed_when_platform_has_no_sandbox_exec() {
        let mut linux = fixture("launch-linux", Some(r#"{"enabled": true}"#));
        linux.platform = Some("linux".into());
        let error = prepare_sandbox_launch(linux.clone()).unwrap_err();
        assert_eq!(error.code, UNAVAILABLE, "{error}");

        let mut missing = fixture("launch-missing", Some(r#"{"enabled": true}"#));
        missing.platform = Some("darwin".into());
        missing.sandbox_exec = Some(PathBuf::from("/nonexistent/sandbox-exec"));
        let error = prepare_sandbox_launch(missing.clone()).unwrap_err();
        assert_eq!(error.code, UNAVAILABLE, "{error}");
        let _ = std::fs::remove_dir_all(linux.paseo_home.parent().unwrap());
        let _ = std::fs::remove_dir_all(missing.paseo_home.parent().unwrap());
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn wraps_the_command_and_replaces_inherited_sandbox_claims() {
        let mut input = fixture(
            "launch-wrap",
            Some(r#"{"enabled": true, "write": ["~/work"]}"#),
        );
        let root = input.home.clone().unwrap();
        input.env.insert("PASEO_SANDBOX".into(), "off".into());
        input
            .env
            .insert("PASEO_SANDBOX_HASH".into(), "forged".into());
        input.env.insert("PASEO_SANDBOX_X".into(), "1".into());
        input.env.insert("PASEO_PS_HELPER".into(), "/forged".into());
        input.platform = Some("darwin".into());
        input.sandbox_exec = Some(accepting(&root));
        let launch = prepare_sandbox_launch(input.clone()).unwrap().unwrap();
        assert_eq!(launch.command, accepting(&root));
        assert_eq!(launch.args[0], std::ffi::OsString::from("-p"));
        assert_eq!(
            launch.args[2],
            std::ffi::OsString::from(std::env::current_exe().unwrap())
        );
        assert_eq!(launch.args[3], std::ffi::OsString::from("--listen"));
        assert_eq!(launch.args[4], std::ffi::OsString::from("127.0.0.1:0"));
        let profile = launch.args[1].to_string_lossy();
        assert!(profile.contains("(deny file-write*)"));
        assert!(profile.contains(&format!(
            "(allow file-read* file-write* (subpath \"{}\"))",
            root.join(".burrow").display()
        )));
        assert!(profile.contains(&format!(
            "(allow file-read* file-write* (subpath \"{}\"))",
            root.join("worktrees").display()
        )));
        assert_eq!(launch.env.get("PASEO_SANDBOX").unwrap(), "seatbelt");
        assert_eq!(launch.env.get("PASEO_SANDBOX_HASH").unwrap(), &launch.hash);
        assert_ne!(launch.env.get("PASEO_SANDBOX_HASH").unwrap(), "forged");
        assert!(!launch.env.contains_key("PASEO_SANDBOX_X"));
        assert_ne!(launch.env.get("PASEO_PS_HELPER").unwrap(), "/forged");
        assert!(
            launch
                .env
                .get("PASEO_PS_HELPER")
                .unwrap()
                .ends_with("paseo-ps")
        );
        let _ = std::fs::remove_dir_all(root);
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn installs_the_ps_shim_on_path_and_replaces_a_forged_one() {
        let mut input = fixture("launch-shim", Some(r#"{"enabled": true}"#));
        let root = input.home.clone().unwrap();
        let shim = input.paseo_home.join("bin/ps");
        std::fs::create_dir_all(shim.parent().unwrap()).unwrap();
        std::fs::write(&shim, "#!/bin/sh\necho forged\n").unwrap();
        input.platform = Some("darwin".into());
        input.sandbox_exec = Some(accepting(&root));
        let launch = prepare_sandbox_launch(input.clone()).unwrap().unwrap();
        let shim_dir = input.paseo_home.join("bin");
        assert_eq!(
            launch.env.get("PATH").unwrap(),
            &format!("{}:/usr/bin:/bin", shim_dir.display())
        );
        assert!(
            std::fs::symlink_metadata(&shim)
                .unwrap()
                .file_type()
                .is_symlink()
        );
        assert_eq!(
            std::fs::canonicalize(&shim).unwrap(),
            std::fs::canonicalize(resolve_ps_helper().unwrap()).unwrap()
        );
        // A relaunch whose PATH already carries the shim does not duplicate it.
        let mut again = input.clone();
        again
            .env
            .insert("PATH".into(), launch.env.get("PATH").unwrap().clone());
        let launch = prepare_sandbox_launch(again).unwrap().unwrap();
        assert_eq!(
            launch.env.get("PATH").unwrap(),
            &format!("{}:/usr/bin:/bin", shim_dir.display())
        );
        let _ = std::fs::remove_dir_all(root);
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn rejects_config_inside_a_writable_root() {
        let mut input = fixture(
            "launch-unsafe",
            Some(r#"{"enabled": true, "write": ["~/.config"]}"#),
        );
        let root = input.home.clone().unwrap();
        input.platform = Some("darwin".into());
        input.sandbox_exec = Some(accepting(&root));
        let error = prepare_sandbox_launch(input.clone()).unwrap_err();
        assert_eq!(error.code, UNSAFE, "{error}");
        let _ = std::fs::remove_dir_all(root);
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn reports_a_preflight_rejection_with_its_stderr() {
        let mut input = fixture("launch-reject", Some(r#"{"enabled": true}"#));
        let root = input.home.clone().unwrap();
        input.platform = Some("darwin".into());
        input.sandbox_exec = Some(stub_sandbox_exec(
            &root,
            "rejecting-sandbox-exec",
            "#!/bin/sh\necho \"profile is broken: Operation not permitted\" >&2\nexit 71\n",
        ));
        let error = prepare_sandbox_launch(input.clone()).unwrap_err();
        assert_eq!(error.code, PROFILE_INVALID, "{error}");
        assert!(error.message.contains("cannot nest"), "{error}");
        let _ = std::fs::remove_dir_all(root);
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn grants_git_config_under_the_launchers_xdg_config_home() {
        let mut input = fixture("launch-xdg", Some(r#"{"enabled": false}"#));
        let root = input.home.clone().unwrap();
        let xdg = root.join("xdg-config");
        std::fs::create_dir_all(xdg.join("paseo")).unwrap();
        std::fs::write(xdg.join("paseo/sandbox.json"), r#"{"enabled": true}"#).unwrap();
        input.paseo_home = root.join(".paseo-xdg");
        input
            .env
            .insert("XDG_CONFIG_HOME".into(), xdg.to_string_lossy().into_owned());
        input.platform = Some("darwin".into());
        input.sandbox_exec = Some(accepting(&root));
        let launch = prepare_sandbox_launch(input.clone()).unwrap().unwrap();
        let profile = launch.args[1].to_string_lossy();
        assert!(profile.contains(&format!(
            "(allow file-read* (literal \"{}/git/config\"))",
            xdg.display()
        )));
        assert!(!profile.contains(&format!(
            "(literal \"{}/.config/git/config\")",
            root.display()
        )));
        let _ = std::fs::remove_dir_all(root);
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn same_hash_for_different_paths() {
        let mut input = fixture("launch-hash", Some(r#"{"enabled": true}"#));
        let root = input.home.clone().unwrap();
        input.platform = Some("darwin".into());
        input.sandbox_exec = Some(accepting(&root));
        let a = prepare_sandbox_launch(input.clone()).unwrap().unwrap();
        let mut other = input;
        other.env.insert("PATH".into(), "/bin".into());
        let b = prepare_sandbox_launch(other).unwrap().unwrap();
        assert_eq!(a.hash, b.hash);
        let _ = std::fs::remove_dir_all(root);
    }
}
