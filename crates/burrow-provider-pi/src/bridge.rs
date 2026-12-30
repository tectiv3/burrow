//! The per-session control-only Pi extension file and its temporary folder.
//!
//! The extension is a trimmed copy of Paseo's generated `paseo-extension.ts`
//! (control HTTP server, `pi.events` relay and steer hold/release hooks only).
//! Each session gets a private directory (`0700`) holding the extension
//! (`0600`) and its sibling discovery file.

use std::io;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

use crate::control::CONTROL_DISCOVERY_FILENAME;

pub const BRIDGE_DIR_PREFIX: &str = "paseo-pi-extension-";
pub const EXTENSION_FILENAME: &str = "paseo-integration.mjs";
pub const OWNER_FILENAME: &str = "paseo-owner.json";
/// A directory younger than this is never swept: another daemon may have
/// just created it and not written its owner file yet.
const STALE_BRIDGE_GRACE: Duration = Duration::from_secs(5 * 60);
const DISCOVERY_PLACEHOLDER: &str = "__BURROW_CONTROL_DISCOVERY_PATH__";
const BRIDGE_TEMPLATE: &str = include_str!("bridge.mjs");

pub fn render_bridge_source(discovery_path: &Path) -> String {
    let path = serde_json::to_string(&discovery_path.to_string_lossy())
        .unwrap_or_else(|_| "\"\"".to_string());
    BRIDGE_TEMPLATE.replace(DISCOVERY_PLACEHOLDER, &path)
}

/// One session's extension directory; dropping it removes the whole folder.
#[derive(Debug)]
pub struct BridgeDir {
    dir: PathBuf,
    extension: PathBuf,
    discovery: PathBuf,
}

impl BridgeDir {
    pub fn create() -> io::Result<Self> {
        Self::create_in(&std::env::temp_dir())
    }

    pub fn create_in(root: &Path) -> io::Result<Self> {
        let mut last_error = None;
        for _ in 0..8 {
            let dir = root.join(format!(
                "{BRIDGE_DIR_PREFIX}{}",
                uuid::Uuid::new_v4().simple()
            ));
            match create_private_dir(&dir) {
                Ok(()) => {}
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                    last_error = Some(error);
                    continue;
                }
                Err(error) => return Err(error),
            }
            let extension = dir.join(EXTENSION_FILENAME);
            let discovery = dir.join(CONTROL_DISCOVERY_FILENAME);
            let owner = dir.join(OWNER_FILENAME);
            let write = write_private_file(&owner, &owner_contents())
                .and_then(|()| write_private_file(&extension, &render_bridge_source(&discovery)));
            match write {
                Ok(()) => {
                    return Ok(Self {
                        dir,
                        extension,
                        discovery,
                    });
                }
                Err(error) => {
                    let _ = std::fs::remove_dir_all(&dir);
                    return Err(error);
                }
            }
        }
        Err(last_error.unwrap_or_else(|| io::Error::other("could not create bridge directory")))
    }

    pub fn extension(&self) -> &Path {
        &self.extension
    }

    pub fn discovery(&self) -> &Path {
        &self.discovery
    }
}

impl Drop for BridgeDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

#[cfg(unix)]
fn create_private_dir(dir: &Path) -> io::Result<()> {
    use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
    let mut builder = std::fs::DirBuilder::new();
    builder.mode(0o700);
    builder.create(dir)?;
    std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700))
}

#[cfg(not(unix))]
fn create_private_dir(dir: &Path) -> io::Result<()> {
    std::fs::create_dir(dir)
}

#[cfg(unix)]
fn write_private_file(path: &Path, contents: &str) -> io::Result<()> {
    use std::io::Write;
    use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)?;
    file.write_all(contents.as_bytes())?;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))
}

#[cfg(not(unix))]
fn write_private_file(path: &Path, contents: &str) -> io::Result<()> {
    std::fs::write(path, contents)
}

fn owner_contents() -> String {
    format!("{{\"pid\":{}}}", std::process::id())
}

/// Removes `paseo-pi-extension-*` folders left by sessions whose process is
/// gone. Fresh folders and folders owned by a live Burrow or Pi process are
/// kept so parallel daemons and Pi restarts never lose a live bridge.
///
/// Ownership is only a PID check: a directory abandoned while its creating
/// daemon stays alive, or whose owner PID was reused, is kept until a later
/// daemon start sweeps it.
pub fn cleanup_stale_bridge_dirs() {
    cleanup_stale_bridge_dirs_in(&std::env::temp_dir());
}

pub fn cleanup_stale_bridge_dirs_in(root: &Path) {
    let Ok(entries) = std::fs::read_dir(root) else {
        return;
    };
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        if !name.starts_with(BRIDGE_DIR_PREFIX) {
            continue;
        }
        let dir = entry.path();
        if !dir.is_dir() {
            continue;
        }
        if is_stale(&dir, SystemTime::now()) {
            let _ = std::fs::remove_dir_all(&dir);
        }
    }
}

// A live owner PID is treated as proof the bridge may still be in use; this
// cannot tell an abandoned session from an active one, or a reused PID from
// the original owner.
fn is_stale(dir: &Path, now: SystemTime) -> bool {
    let Ok(metadata) = std::fs::metadata(dir) else {
        return false;
    };
    if let Ok(modified) = metadata.modified()
        && now.duration_since(modified).unwrap_or_default() < STALE_BRIDGE_GRACE
    {
        return false;
    }
    let owner = read_pid(&dir.join(OWNER_FILENAME));
    if owner.is_some_and(process_alive) {
        return false;
    }
    !read_pid(&dir.join(CONTROL_DISCOVERY_FILENAME)).is_some_and(process_alive)
}

fn read_pid(path: &Path) -> Option<u64> {
    let text = std::fs::read_to_string(path).ok()?;
    let value: serde_json::Value = serde_json::from_str(&text).ok()?;
    value["pid"].as_u64()
}

#[cfg(unix)]
fn process_alive(pid: u64) -> bool {
    if pid == 0 || pid > i32::MAX as u64 {
        return false;
    }
    std::process::Command::new("kill")
        .arg("-0")
        .arg(pid.to_string())
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .is_ok_and(|status| status.success())
}

#[cfg(not(unix))]
fn process_alive(_pid: u64) -> bool {
    false
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_bridge_dir_is_private_and_removed_on_drop() {
        let root = std::env::temp_dir().join(format!(
            "burrow-bridge-test-{}",
            uuid::Uuid::new_v4().simple()
        ));
        std::fs::create_dir_all(&root).unwrap();
        let dir = BridgeDir::create_in(&root).unwrap();
        let source = std::fs::read_to_string(dir.extension()).unwrap();
        assert!(source.contains("paseo-control.json"));
        assert!(!source.contains(DISCOVERY_PLACEHOLDER));
        assert!(source.starts_with("import"));
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let parent = dir.extension().parent().unwrap();
            assert_eq!(
                std::fs::metadata(parent).unwrap().permissions().mode() & 0o777,
                0o700
            );
            assert_eq!(
                std::fs::metadata(dir.extension())
                    .unwrap()
                    .permissions()
                    .mode()
                    & 0o777,
                0o600
            );
        }
        let path = dir.extension().parent().unwrap().to_path_buf();
        drop(dir);
        assert!(!path.exists());
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn stale_bridge_dirs_are_swept_but_fresh_and_live_ones_kept() {
        let root = std::env::temp_dir().join(format!(
            "burrow-bridge-sweep-{}",
            uuid::Uuid::new_v4().simple()
        ));
        std::fs::create_dir_all(&root).unwrap();
        let old = SystemTime::now() - Duration::from_secs(3600);
        let make_old = |path: &Path| {
            std::fs::File::open(path)
                .unwrap()
                .set_modified(old)
                .unwrap();
        };
        let stale = root.join(format!("{BRIDGE_DIR_PREFIX}stale"));
        std::fs::create_dir_all(&stale).unwrap();
        make_old(&stale);
        let dead = root.join(format!("{BRIDGE_DIR_PREFIX}dead"));
        std::fs::create_dir_all(&dead).unwrap();
        std::fs::write(
            dead.join(CONTROL_DISCOVERY_FILENAME),
            r#"{"version":1,"port":1,"token":"t","pid":99999999}"#,
        )
        .unwrap();
        make_old(&dead);
        let live = root.join(format!("{BRIDGE_DIR_PREFIX}live"));
        std::fs::create_dir_all(&live).unwrap();
        std::fs::write(
            live.join(CONTROL_DISCOVERY_FILENAME),
            format!(
                r#"{{"version":1,"port":1,"token":"t","pid":{}}}"#,
                std::process::id()
            ),
        )
        .unwrap();
        make_old(&live);
        let owned = root.join(format!("{BRIDGE_DIR_PREFIX}owned"));
        std::fs::create_dir_all(&owned).unwrap();
        std::fs::write(
            owned.join(OWNER_FILENAME),
            format!(r#"{{"pid":{}}}"#, std::process::id()),
        )
        .unwrap();
        make_old(&owned);
        let fresh = root.join(format!("{BRIDGE_DIR_PREFIX}fresh"));
        std::fs::create_dir_all(&fresh).unwrap();
        let other = root.join("not-a-bridge");
        std::fs::create_dir_all(&other).unwrap();
        cleanup_stale_bridge_dirs_in(&root);
        assert!(!stale.exists());
        assert!(!dead.exists());
        assert!(live.exists());
        assert!(
            owned.exists(),
            "live Burrow owner keeps the dir during a Pi restart"
        );
        assert!(fresh.exists(), "a fresh dir may belong to another daemon");
        assert!(other.exists());
        std::fs::remove_dir_all(root).unwrap();
    }
}
