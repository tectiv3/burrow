//! Real filesystem resolution for the profile builder. Seatbelt matches real
//! paths, so symlinks are resolved, and a path that does not exist yet is
//! resolved against its nearest existing ancestor.

use std::path::{Path, PathBuf};

use super::config::{SandboxError, join_path, normalize_path};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PathKind {
    Dir,
    File,
    Missing,
}

pub trait SandboxFilesystem {
    /// Real path of an existing path; for a missing one, its nearest existing
    /// ancestor plus the rest.
    fn resolve(&self, path: &str) -> Result<String, SandboxError>;
    fn kind(&self, path: &str) -> PathKind;
    /// Absolute paths of the symlinks directly inside a directory; empty when
    /// it cannot be read.
    fn symlinks(&self, path: &str) -> Vec<String>;
}

fn resolve_with_ancestor(absolute: &Path) -> std::io::Result<PathBuf> {
    match std::fs::canonicalize(absolute) {
        Ok(path) => Ok(path),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            let Some(parent) = absolute.parent() else {
                return Ok(absolute.to_path_buf());
            };
            let parent_text = parent.to_string_lossy();
            if parent_text.is_empty() || parent == absolute {
                return Ok(absolute.to_path_buf());
            }
            let resolved_parent = resolve_with_ancestor(parent)?;
            let Some(name) = absolute.file_name() else {
                return Ok(resolved_parent);
            };
            Ok(resolved_parent.join(name))
        }
        Err(error) => Err(error),
    }
}

fn absolute_path(path: &str) -> PathBuf {
    let normalized = normalize_path(path);
    if Path::new(&normalized).is_absolute() {
        PathBuf::from(normalized)
    } else {
        match std::env::current_dir() {
            Ok(cwd) => cwd.join(normalized),
            Err(_) => PathBuf::from(normalized),
        }
    }
}

pub struct RealSandboxFilesystem;

impl SandboxFilesystem for RealSandboxFilesystem {
    fn resolve(&self, path: &str) -> Result<String, SandboxError> {
        let absolute = absolute_path(path);
        resolve_with_ancestor(&absolute)
            .map(|resolved| resolved.to_string_lossy().into_owned())
            .map_err(|error| {
                SandboxError::invalid(format!(
                    "Cannot resolve {}: {error}",
                    Path::new(path).display()
                ))
            })
    }

    fn kind(&self, path: &str) -> PathKind {
        match std::fs::metadata(path) {
            Ok(meta) if meta.is_dir() => PathKind::Dir,
            Ok(_) => PathKind::File,
            Err(_) => PathKind::Missing,
        }
    }

    fn symlinks(&self, path: &str) -> Vec<String> {
        let Ok(entries) = std::fs::read_dir(path) else {
            return Vec::new();
        };
        entries
            .flatten()
            .filter(|entry| {
                entry
                    .file_type()
                    .map(|kind| kind.is_symlink())
                    .unwrap_or(false)
            })
            .map(|entry| join_path(path, &entry.file_name().to_string_lossy()))
            .collect()
    }
}

pub fn create_sandbox_filesystem() -> RealSandboxFilesystem {
    RealSandboxFilesystem
}
