//! The per-session control-only Pi extension file and its temporary folder.
//!
//! The extension is a trimmed copy of Paseo's generated `paseo-extension.ts`
//! (control HTTP server, `pi.events` relay and steer hold/release hooks only).
//! Each session gets a private directory (`0700`) holding the extension
//! (`0600`) and its sibling discovery file.

use std::io;
use std::path::{Path, PathBuf};

use crate::control::CONTROL_DISCOVERY_FILENAME;

pub const BRIDGE_DIR_PREFIX: &str = "paseo-pi-extension-";
pub const EXTENSION_FILENAME: &str = "paseo-integration.mjs";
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
            let write = write_private_file(&extension, &render_bridge_source(&discovery));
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

/// Removes `paseo-pi-extension-*` folders left by sessions whose process is
/// gone. A live session's discovery file names its Pi pid, which protects it
/// from another daemon's sweep.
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
        if is_stale(&dir) {
            let _ = std::fs::remove_dir_all(&dir);
        }
    }
}

fn is_stale(dir: &Path) -> bool {
    let Ok(text) = std::fs::read_to_string(dir.join(CONTROL_DISCOVERY_FILENAME)) else {
        return true;
    };
    let Ok(value) = serde_json::from_str::<serde_json::Value>(&text) else {
        return true;
    };
    let Some(pid) = value["pid"].as_u64() else {
        return true;
    };
    !process_alive(pid)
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
    fn stale_bridge_dirs_are_swept_but_live_ones_kept() {
        let root = std::env::temp_dir().join(format!(
            "burrow-bridge-sweep-{}",
            uuid::Uuid::new_v4().simple()
        ));
        std::fs::create_dir_all(&root).unwrap();
        let stale = root.join(format!("{BRIDGE_DIR_PREFIX}stale"));
        std::fs::create_dir_all(&stale).unwrap();
        let dead = root.join(format!("{BRIDGE_DIR_PREFIX}dead"));
        std::fs::create_dir_all(&dead).unwrap();
        std::fs::write(
            dead.join(CONTROL_DISCOVERY_FILENAME),
            r#"{"version":1,"port":1,"token":"t","pid":99999999}"#,
        )
        .unwrap();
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
        let other = root.join("not-a-bridge");
        std::fs::create_dir_all(&other).unwrap();
        cleanup_stale_bridge_dirs_in(&root);
        assert!(!stale.exists());
        assert!(!dead.exists());
        assert!(live.exists());
        assert!(other.exists());
        std::fs::remove_dir_all(root).unwrap();
    }
}
