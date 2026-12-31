//! Workspace file browsing and reads for `file_explorer_request`, matching
//! Paseo's file-explorer service, path resolution and daemon-state guard.
//!
//! Listing and inline reads are filesystem operations scoped to the request's
//! `cwd`; binary reads stream `FileBegin`/`FileChunk`/`FileEnd` frames through
//! the connection's outbound queue and report any error as a JSON response.

use std::cmp::Ordering;
use std::fs::{File, Metadata, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Component, Path, PathBuf};

use base64::{
    Engine,
    engine::general_purpose::{STANDARD, STANDARD_NO_PAD},
};
use burrow_protocol::access::Permission;
use burrow_protocol::envelope::session;
use burrow_protocol::file_transfer::{
    FileBeginMetadata, FileEncoding, FileTransferFrame, OUTBOUND_CHUNK_BYTES,
};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::access_requests::AccessCaller;
use crate::clock;
use crate::connection::Frames;
use crate::daemon::Daemon;
use crate::handlers::{Failure, Outcome};
use crate::subscriptions::Subscriptions;

const DAEMON_STATE_ACCESS_MESSAGE: &str = "Access to Paseo daemon state is not allowed";
const ACCESS_OUTSIDE_WORKSPACE_MESSAGE: &str = "Access outside of workspace is not allowed";
const CWD_REQUIRED: &str = "cwd is required";
const FILE_TOO_LARGE: &str = "File is too large to display";
const FILE_TOO_LARGE_TO_EDIT: &str = "File is too large to edit";
const BINARY_CANNOT_BE_EDITED: &str = "Binary files cannot be edited";
const NOT_A_FILE: &str = "Requested path is not a file";
const NOT_A_DIRECTORY: &str = "Requested path is not a directory";
const PARENT_NOT_A_DIRECTORY: &str = "Parent path is not a directory";
const INVALID_NAME: &str = "Invalid name";
const NAME_SEPARATORS: &str = "Name cannot contain path separators";
const FILE_CHANGED: &str = "File changed during transfer";
const FILE_TYPE_SAMPLE_BYTES: usize = 8192;
const MAX_EDITABLE_FILE_BYTES: u64 = 1024 * 1024;

const USER_CONTENT_DIRECTORIES: [&str; 5] = [
    "uploads",
    "paseo-attachments",
    "desktop-attachments",
    "plans",
    "workspaces",
];

const SECRET_TOP_LEVEL_PREFIXES: [&str; 6] = [
    "local-credential",
    "daemon-keypair.json",
    "client-keypair.json",
    "hub-relationship",
    "hub-credentials.json",
    "hosts.json",
];

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct FileExplorerRequest {
    request_id: String,
    cwd: String,
    #[serde(default)]
    path: Option<String>,
    mode: Mode,
    #[serde(default)]
    accept_binary: Option<bool>,
    #[serde(default)]
    max_bytes: Option<u64>,
    #[serde(default)]
    if_revision: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
enum Mode {
    List,
    File,
}

impl Mode {
    fn as_str(self) -> &'static str {
        match self {
            Self::List => "list",
            Self::File => "file",
        }
    }
}

pub(crate) fn handle(
    daemon: &Daemon,
    subs: &mut Subscriptions,
    caller: &AccessCaller,
    message: &Value,
) -> Outcome {
    let request = FileExplorerRequest::deserialize(message).map_err(|_| Failure::Schema)?;
    if request.max_bytes == Some(0) {
        return Err(Failure::Schema);
    }
    let frames = subs.frames.clone();
    let owner = is_owner(caller);
    let guard = guard_for(daemon);
    let binary_requested = request.accept_binary == Some(true);
    match fulfill(daemon, &guard, owner, frames.as_ref(), &request) {
        Ok(Some(frame)) => Ok(vec![frame]),
        Ok(None) => Ok(vec![]),
        Err(error) => {
            let frame = error_frame(&request, &error);
            if binary_requested && frames.is_some() {
                frames.expect("checked above").text(&frame);
                Ok(vec![])
            } else {
                Ok(vec![frame])
            }
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct EntryCreateRequest {
    request_id: String,
    cwd: String,
    parent_path: String,
    name: String,
    kind: EntryKind,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
enum EntryKind {
    File,
    Directory,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct FileWriteRequest {
    request_id: String,
    cwd: String,
    path: String,
    content: String,
    #[serde(default)]
    content_encoding: Option<WriteContentEncoding>,
    expected_modified_at: String,
    #[serde(default)]
    expected_revision: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
enum WriteContentEncoding {
    #[serde(rename = "utf-8")]
    Utf8,
    #[serde(rename = "base64")]
    Base64,
}

pub(crate) fn handle_entry_create(
    daemon: &Daemon,
    caller: &AccessCaller,
    message: &Value,
) -> Outcome {
    let request = EntryCreateRequest::deserialize(message).map_err(|_| Failure::Schema)?;
    let guard = guard_for(daemon);
    let owner = is_owner(caller);
    let target_path = join_node_path(&request.parent_path, &request.name);
    let result = if request.cwd.trim().is_empty() {
        Err(CWD_REQUIRED.to_string())
    } else if guard.reaches(owner, &request.cwd, &request.parent_path)
        || guard.reaches(owner, &request.cwd, &target_path)
    {
        Err(DAEMON_STATE_ACCESS_MESSAGE.to_string())
    } else {
        create_explorer_entry(
            &request.cwd,
            &request.parent_path,
            &request.name,
            request.kind,
        )
    };
    let (path, success, error) = match result {
        Ok(path) => (json!(path), true, Value::Null),
        Err(error) => (Value::Null, false, json!(error)),
    };
    Ok(vec![session(
        "fs.entry.create.response",
        json!({
            "cwd": request.cwd,
            "parentPath": request.parent_path,
            "path": path,
            "success": success,
            "error": error,
            "requestId": request.request_id,
        }),
    )])
}

pub(crate) fn handle_file_write(
    daemon: &Daemon,
    caller: &AccessCaller,
    message: &Value,
) -> Outcome {
    let request = FileWriteRequest::deserialize(message).map_err(|_| Failure::Schema)?;
    let guard = guard_for(daemon);
    let owner = is_owner(caller);
    let result = if request.cwd.trim().is_empty() {
        write_error_result(CWD_REQUIRED)
    } else if guard.reaches(owner, &request.cwd, &request.path) {
        write_error_result(DAEMON_STATE_ACCESS_MESSAGE)
    } else {
        write_explorer_file(
            &request.cwd,
            &request.path,
            &request.content,
            request
                .content_encoding
                .unwrap_or(WriteContentEncoding::Utf8),
            &request.expected_modified_at,
            request.expected_revision.as_deref(),
        )
    };
    Ok(vec![session(
        "fs.file.write.response",
        json!({"result": result, "requestId": request.request_id}),
    )])
}

fn is_owner(caller: &AccessCaller) -> bool {
    caller.permissions.contains(&Permission::DaemonManage)
        && caller.permissions.contains(&Permission::AccessManage)
}

fn requested_path(request: &FileExplorerRequest) -> String {
    request.path.clone().unwrap_or_else(|| ".".to_string())
}

fn error_frame(request: &FileExplorerRequest, error: &str) -> Value {
    let cwd = if error == CWD_REQUIRED {
        request.cwd.clone()
    } else {
        request.cwd.trim().to_string()
    };
    session(
        "file_explorer_response",
        json!({
            "cwd": cwd,
            "path": requested_path(request),
            "mode": request.mode.as_str(),
            "directory": null,
            "file": null,
            "error": error,
            "requestId": request.request_id,
        }),
    )
}

fn fulfill(
    daemon: &Daemon,
    guard: &DaemonStateGuard,
    owner: bool,
    frames: Option<&Frames>,
    request: &FileExplorerRequest,
) -> Result<Option<Value>, String> {
    let mut cwd = request.cwd.trim().to_string();
    let mut requested = requested_path(request);
    if cwd.is_empty() {
        // Burrow's older prompt-image route sent absolute kept-image paths with
        // no cwd; keep that shape working while requiring cwd for everything
        // else, as Paseo's clients do.
        match legacy_attachment_path(daemon, &requested) {
            Some((parent, name)) => {
                cwd = parent;
                requested = name;
            }
            None => return Err(CWD_REQUIRED.to_string()),
        }
    }

    if guard.reaches(owner, &cwd, &requested) {
        return Err(DAEMON_STATE_ACCESS_MESSAGE.to_string());
    }

    match request.mode {
        Mode::List => {
            let listed = list_directory_entries(&cwd, &requested)?;
            let entries: Vec<Value> = listed
                .entries
                .into_iter()
                .filter(|entry| !guard.reaches(owner, &cwd, &entry.path))
                .map(ListEntry::into_json)
                .collect();
            let payload = json!({
                "cwd": cwd,
                "path": listed.path,
                "mode": "list",
                "directory": {"path": listed.path, "entries": entries},
                "file": null,
                "error": null,
                "requestId": request.request_id,
            });
            Ok(Some(session("file_explorer_response", payload)))
        }
        Mode::File => {
            let if_revision = request
                .if_revision
                .as_deref()
                .filter(|value| !value.is_empty());
            if let Some(expected) = if_revision {
                if let Ok(version) = explorer_file_version(&cwd, &requested) {
                    if let Some(max) = request.max_bytes
                        && version.size > max
                    {
                        return Err(FILE_TOO_LARGE.to_string());
                    }
                    if version.revision == expected {
                        let payload = json!({
                            "cwd": cwd,
                            "path": version.path,
                            "mode": "file",
                            "directory": null,
                            "file": null,
                            "error": null,
                            "requestId": request.request_id,
                            "notModified": true,
                            "revision": version.revision,
                            "modifiedAt": version.modified_at,
                            "size": version.size,
                            "mimeType": version.mime_type,
                            "kind": version.kind,
                        });
                        return Ok(Some(session("file_explorer_response", payload)));
                    }
                }
            } else if let Some(max) = request.max_bytes {
                let info = downloadable_file_info(&cwd, &requested)?;
                if info.size > max {
                    return Err(FILE_TOO_LARGE.to_string());
                }
            }

            if request.accept_binary == Some(true)
                && let Some(frames) = frames
            {
                stream_explorer_file(&cwd, &requested, &request.request_id, frames)?;
                return Ok(None);
            }

            let file = read_explorer_file(&cwd, &requested)?;
            let payload = json!({
                "cwd": cwd,
                "path": file["path"],
                "mode": "file",
                "directory": null,
                "file": file,
                "error": null,
                "requestId": request.request_id,
            });
            Ok(Some(session("file_explorer_response", payload)))
        }
    }
}

fn legacy_attachment_path(daemon: &Daemon, requested: &str) -> Option<(String, String)> {
    let path = Path::new(requested);
    if !path.is_absolute() {
        return None;
    }
    let name = path.file_name()?.to_string_lossy().into_owned();
    let parent = path.parent()?.to_string_lossy().into_owned();
    let dir = daemon.attachments.dir().canonicalize().ok()?;
    let file = path.canonicalize().ok()?;
    if file == dir || !file.starts_with(&dir) {
        return None;
    }
    Some((parent, name))
}

// ---------------------------------------------------------------------------
// Daemon-state guard
// ---------------------------------------------------------------------------

pub(crate) fn config_paseo_home(config: &crate::daemon::Config) -> PathBuf {
    let paseo_home = config.paseo_home.clone().unwrap_or_else(|| {
        let user_home = user_home();
        crate::paseo_lock::paseo_home(std::env::var_os("PASEO_HOME"), &user_home)
    });
    lexical_normalize(&absolutize(&paseo_home))
}

pub(crate) fn daemon_paseo_home(daemon: &Daemon) -> PathBuf {
    config_paseo_home(&daemon.config)
}

struct DaemonStateGuard {
    paseo_home: PathBuf,
    readable_roots: Vec<PathBuf>,
}

fn guard_for(daemon: &Daemon) -> DaemonStateGuard {
    let mut guard = DaemonStateGuard::new(
        daemon_paseo_home(daemon),
        daemon.config.worktrees_root.clone(),
    );
    // Burrow keeps prompt images under its own home, which is normally
    // outside Paseo's; when it lies inside the daemon state it is still
    // owner content served to clients like uploads.
    guard
        .readable_roots
        .push(lexical_normalize(&absolutize(daemon.attachments.dir())));
    guard
}

impl DaemonStateGuard {
    fn new(paseo_home: PathBuf, worktrees_root: Option<PathBuf>) -> Self {
        let paseo_home = lexical_normalize(&absolutize(&paseo_home));
        let worktrees = match worktrees_root {
            Some(root) => {
                let expanded = crate::git::expand_tilde(&root.to_string_lossy());
                let candidate = PathBuf::from(expanded);
                if candidate.is_absolute() {
                    lexical_normalize(&candidate)
                } else {
                    lexical_normalize(&paseo_home.join(candidate))
                }
            }
            None => lexical_normalize(&paseo_home.join("worktrees")),
        };
        let mut readable_roots = vec![worktrees];
        readable_roots.extend(
            USER_CONTENT_DIRECTORIES
                .iter()
                .map(|name| lexical_normalize(&paseo_home.join(name))),
        );
        Self {
            paseo_home,
            readable_roots,
        }
    }

    fn reaches(&self, owner: bool, cwd: &str, relative_path: &str) -> bool {
        let base = expand_user_path(cwd);
        let requested = resolve_path_from_base(&base, relative_path);
        self.is_daemon_state(owner, &requested)
    }

    fn is_daemon_state(&self, owner: bool, requested: &Path) -> bool {
        let home = normalize_path_identity(&self.paseo_home);
        let target = normalize_path_identity(requested);
        let Some(relative) = relative_inside(&home, &target) else {
            return false;
        };
        if is_blanket_banned_secret(&relative) {
            return true;
        }
        if owner {
            return false;
        }
        !self.readable_roots.iter().any(|readable_root| {
            let root = normalize_path_identity(readable_root);
            relative_inside(&root, &home).is_none() && relative_inside(&root, &target).is_some()
        })
    }
}

fn is_blanket_banned_secret(relative: &Path) -> bool {
    let text = relative.to_string_lossy();
    let Some(first) = text.split(['/', '\\']).next() else {
        return false;
    };
    let first = first.to_lowercase();
    if first.is_empty() {
        return false;
    }
    if first == "terminal-worker" {
        return true;
    }
    let normalized = first.strip_prefix('.').unwrap_or(&first);
    if normalized.starts_with("hosts-") {
        return true;
    }
    SECRET_TOP_LEVEL_PREFIXES
        .iter()
        .any(|prefix| normalized == *prefix || normalized.starts_with(&format!("{prefix}.")))
}

fn normalize_path_identity(value: &Path) -> PathBuf {
    let value = lexical_normalize(&absolutize(value));
    let mut current = value.clone();
    let mut tail: Vec<std::ffi::OsString> = Vec::new();
    loop {
        if let Ok(real) = std::fs::canonicalize(&current) {
            let mut identity = lexical_normalize(&real);
            for part in tail.iter().rev() {
                identity.push(part);
            }
            return lexical_normalize(&identity);
        }
        let Some(name) = current.file_name() else {
            return value;
        };
        tail.push(name.to_os_string());
        let Some(parent) = current.parent() else {
            return value;
        };
        if parent == current {
            return value;
        }
        current = parent.to_path_buf();
    }
}

// ---------------------------------------------------------------------------
// Request execution
// ---------------------------------------------------------------------------

struct ListEntry {
    name: String,
    path: String,
    kind: &'static str,
    size: u64,
    modified_at: String,
    modified_ms: i64,
}

impl ListEntry {
    fn into_json(self) -> Value {
        json!({
            "name": self.name,
            "path": self.path,
            "kind": self.kind,
            "size": self.size,
            "modifiedAt": self.modified_at,
        })
    }
}

struct DirectoryListing {
    path: String,
    entries: Vec<ListEntry>,
}

struct ScopedPath {
    canonical_root: PathBuf,
    requested_path: PathBuf,
    resolved_path: PathBuf,
}

struct FileVersion {
    path: String,
    size: u64,
    modified_at: String,
    revision: String,
    kind: &'static str,
    mime_type: String,
}

struct DownloadableInfo {
    size: u64,
}

fn list_directory_entries(root: &str, relative_path: &str) -> Result<DirectoryListing, String> {
    let directory = resolve_scoped_path(root, relative_path, None)?;
    let metadata = std::fs::metadata(&directory.resolved_path)
        .map_err(|error| node_error("stat", &directory.resolved_path, &error))?;
    if !metadata.is_dir() {
        return Err(NOT_A_DIRECTORY.to_string());
    }
    let relative_directory =
        normalize_relative_path(&expand_user_path(root), &directory.requested_path);
    let reader = std::fs::read_dir(&directory.resolved_path)
        .map_err(|error| node_error("scandir", &directory.resolved_path, &error))?;
    let mut names = Vec::new();
    for entry in reader {
        let entry =
            entry.map_err(|error| node_error("scandir", &directory.resolved_path, &error))?;
        names.push(entry.file_name().to_string_lossy().into_owned());
    }
    let mut entries = Vec::new();
    for name in names {
        if let Some(entry) =
            build_entry(root, &directory.canonical_root, &relative_directory, &name)?
        {
            entries.push(entry);
        }
    }
    entries.sort_by(|left, right| {
        right
            .modified_ms
            .cmp(&left.modified_ms)
            .then_with(|| locale_compare(&left.name, &right.name))
    });
    Ok(DirectoryListing {
        path: relative_directory,
        entries,
    })
}

fn build_entry(
    root: &str,
    canonical_root: &Path,
    relative_directory: &str,
    name: &str,
) -> Result<Option<ListEntry>, String> {
    let listed_path = if relative_directory == "." || relative_directory.is_empty() {
        name.to_string()
    } else {
        format!("{relative_directory}/{name}")
    };
    let workspace = expand_user_path(root);
    let requested = resolve_path_from_base(&workspace, &listed_path);
    if !requested.starts_with(&workspace) {
        return Ok(None);
    }
    let resolved_path = if requested == workspace {
        canonical_root.to_path_buf()
    } else {
        match std::fs::canonicalize(&requested) {
            Ok(canonical) => {
                if !canonical.starts_with(canonical_root) {
                    return Ok(None);
                }
                canonical
            }
            Err(error) if is_missing_entry_error(&error) => requested.clone(),
            Err(error) if is_permission_error(&error) => return Ok(None),
            Err(error) => return Err(node_error("realpath", &requested, &error)),
        }
    };
    let metadata = match std::fs::metadata(&resolved_path) {
        Ok(metadata) => metadata,
        Err(error) if is_missing_entry_error(&error) || is_permission_error(&error) => {
            return Ok(None);
        }
        Err(error) => return Err(node_error("stat", &resolved_path, &error)),
    };
    let stamp = metadata_stamp(&metadata);
    Ok(Some(ListEntry {
        name: name.to_string(),
        path: listed_path,
        kind: if metadata.is_dir() {
            "directory"
        } else {
            "file"
        },
        size: metadata.len(),
        modified_at: stamp.modified_at,
        modified_ms: stamp.modified_ms,
    }))
}

fn read_explorer_file(root: &str, relative_path: &str) -> Result<Value, String> {
    let scoped = resolve_scoped_path(root, relative_path, None)?;
    let mut file = open_for_read(&scoped.resolved_path)?;
    let metadata = file
        .metadata()
        .map_err(|error| node_error("fstat", &scoped.resolved_path, &error))?;
    if !metadata.is_file() {
        return Err(NOT_A_FILE.to_string());
    }
    let ext = node_extname(&scoped.resolved_path).to_ascii_lowercase();
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes)
        .map_err(|error| node_error("read", &scoped.resolved_path, &error))?;
    let stamp = metadata_stamp(&metadata);
    let path = normalize_relative_path(&expand_user_path(root), &scoped.requested_path);

    let (kind, encoding, mime, content) = if let Some(mime) = image_mime(&ext) {
        (
            "image",
            "base64",
            mime.to_string(),
            Some(STANDARD.encode(&bytes)),
        )
    } else if let Some(mime) = binary_mime(&ext) {
        ("binary", "none", mime.to_string(), None)
    } else if is_likely_binary(&bytes) || !is_valid_utf8(&bytes) {
        (
            "binary",
            "none",
            "application/octet-stream".to_string(),
            None,
        )
    } else {
        (
            "text",
            "utf-8",
            text_mime(&ext).to_string(),
            Some(String::from_utf8_lossy(&bytes).into_owned()),
        )
    };

    let mut payload = json!({
        "path": path,
        "kind": kind,
        "encoding": encoding,
        "mimeType": mime,
        "size": stamp.size,
        "modifiedAt": stamp.modified_at,
        "revision": stamp.revision,
    });
    if let Some(content) = content {
        payload["content"] = content.into();
    }
    Ok(payload)
}

fn join_node_path(parent: &str, name: &str) -> String {
    let combined = match (parent.is_empty(), name.is_empty()) {
        (true, _) => name.to_string(),
        (_, true) => parent.to_string(),
        _ => format!("{parent}/{name}"),
    };
    lexical_normalize(Path::new(&combined))
        .to_string_lossy()
        .into_owned()
}

fn create_explorer_entry(
    root: &str,
    parent_path: &str,
    name: &str,
    kind: EntryKind,
) -> Result<String, String> {
    let trimmed = name.trim();
    if trimmed.is_empty() || trimmed == "." || trimmed == ".." {
        return Err(INVALID_NAME.to_string());
    }
    if trimmed.contains('/') || trimmed.contains('\\') {
        return Err(NAME_SEPARATORS.to_string());
    }
    let parent = resolve_scoped_path(root, parent_path, None)?;
    let metadata = std::fs::metadata(&parent.resolved_path)
        .map_err(|error| node_error("stat", &parent.resolved_path, &error))?;
    if !metadata.is_dir() {
        return Err(PARENT_NOT_A_DIRECTORY.to_string());
    }
    let target = parent.resolved_path.join(trimmed);
    let creation = match kind {
        EntryKind::Directory => std::fs::create_dir(&target),
        EntryKind::File => {
            let mut options = OpenOptions::new();
            options.write(true).create_new(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                options.mode(0o644);
            }
            options.open(&target).map(|_file| ())
        }
    };
    if let Err(error) = creation {
        if is_entry_exists_error(&error) {
            return Err(format!("\"{trimmed}\" already exists"));
        }
        let operation = match kind {
            EntryKind::Directory => "mkdir",
            EntryKind::File => "open",
        };
        return Err(node_error(operation, &target, &error));
    }
    Ok(normalize_relative_path(
        &expand_user_path(root),
        &parent.requested_path.join(trimmed),
    ))
}

fn write_error_result(error: impl Into<String>) -> Value {
    json!({"status": "error", "error": error.into()})
}

fn conflict_missing(cwd: &str, path: &str) -> Value {
    json!({
        "status": "conflict",
        "version": {"status": "missing", "cwd": cwd, "path": path},
    })
}

fn conflict_ready(cwd: &str, path: &str, stamp: &Stamp) -> Value {
    json!({
        "status": "conflict",
        "version": {
            "status": "ready",
            "cwd": cwd,
            "path": path,
            "size": stamp.size,
            "modifiedAt": stamp.modified_at,
            "revision": stamp.revision,
        },
    })
}

fn matches_expected_revision(
    stamp: &Stamp,
    expected_modified_at: &str,
    expected_revision: Option<&str>,
) -> bool {
    match expected_revision {
        Some(revision) => stamp.revision == revision,
        None => stamp.modified_at == expected_modified_at,
    }
}

fn decode_write_content(content: &str, encoding: WriteContentEncoding) -> Result<Vec<u8>, String> {
    match encoding {
        WriteContentEncoding::Utf8 => Ok(content.as_bytes().to_vec()),
        WriteContentEncoding::Base64 => {
            // Node's base64 decoder ignores characters outside the alphabet and
            // accepts missing padding, so mirror that instead of rejecting.
            let mut cleaned = Vec::with_capacity(content.len());
            for byte in content.bytes() {
                match byte {
                    b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'+' | b'/' => cleaned.push(byte),
                    b'-' => cleaned.push(b'+'),
                    b'_' => cleaned.push(b'/'),
                    b'=' => break,
                    _ => {}
                }
            }
            if cleaned.len() % 4 == 1 {
                cleaned.pop();
            }
            STANDARD_NO_PAD
                .decode(&cleaned)
                .map_err(|error| error.to_string())
        }
    }
}

fn is_missing_error_message(error: &str) -> bool {
    error.starts_with("ENOENT:") || error.starts_with("ENOTDIR:") || error.starts_with("ELOOP:")
}

fn file_mode(metadata: &Metadata) -> u32 {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        metadata.permissions().mode() & 0o7777
    }
    #[cfg(not(unix))]
    {
        let _ = metadata;
        0o600
    }
}

fn write_explorer_file(
    root: &str,
    relative_path: &str,
    content: &str,
    encoding: WriteContentEncoding,
    expected_modified_at: &str,
    expected_revision: Option<&str>,
) -> Value {
    let encoded = match decode_write_content(content, encoding) {
        Ok(bytes) => bytes,
        Err(error) => return write_error_result(error),
    };
    if encoded.len() as u64 > MAX_EDITABLE_FILE_BYTES {
        return write_error_result(FILE_TOO_LARGE_TO_EDIT);
    }

    let cwd_abs = expand_user_path(root);
    let cwd = cwd_abs.to_string_lossy().into_owned();
    let scoped = match resolve_scoped_path(root, relative_path, None) {
        Ok(scoped) => scoped,
        Err(error) => {
            if is_missing_error_message(&error) {
                return conflict_missing(&cwd, relative_path);
            }
            return write_error_result(error);
        }
    };
    let mut handle = match open_for_read(&scoped.resolved_path) {
        Ok(handle) => handle,
        Err(error) => {
            if is_missing_error_message(&error) {
                return conflict_missing(&cwd, relative_path);
            }
            return write_error_result(error);
        }
    };
    let metadata = match handle.metadata() {
        Ok(metadata) => metadata,
        Err(error) => {
            let message = node_error("fstat", &scoped.resolved_path, &error);
            if is_missing_error_message(&message) {
                return conflict_missing(&cwd, relative_path);
            }
            return write_error_result(message);
        }
    };
    if !metadata.is_file() {
        return write_error_result(NOT_A_FILE);
    }
    let current_stamp = metadata_stamp(&metadata);
    if current_stamp.size > MAX_EDITABLE_FILE_BYTES {
        return write_error_result(FILE_TOO_LARGE_TO_EDIT);
    }
    if encoding == WriteContentEncoding::Utf8 {
        let mut existing = Vec::new();
        if let Err(error) = handle.read_to_end(&mut existing) {
            let message = node_error("read", &scoped.resolved_path, &error);
            if is_missing_error_message(&message) {
                return conflict_missing(&cwd, relative_path);
            }
            return write_error_result(message);
        }
        if is_likely_binary(&existing) || !is_valid_utf8(&existing) {
            return write_error_result(BINARY_CANNOT_BE_EDITED);
        }
    }
    let mode = file_mode(&metadata);
    drop(handle);

    let normalized_path = normalize_relative_path(&cwd_abs, &scoped.requested_path);
    let expected_revision = expected_revision.filter(|value| !value.is_empty());
    if !matches_expected_revision(&current_stamp, expected_modified_at, expected_revision) {
        return conflict_ready(&cwd, &normalized_path, &current_stamp);
    }

    let Some(parent) = scoped.resolved_path.parent() else {
        return write_error_result(format!(
            "ENOENT: no such file or directory, open '{}'",
            scoped.resolved_path.display()
        ));
    };
    let temporary_path = parent.join(format!(".paseo-{}.tmp", uuid::Uuid::new_v4()));
    let temporary_result = (|| -> Result<(), std::io::Error> {
        let mut options = OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(mode);
        }
        let mut temporary = options.open(&temporary_path)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            temporary.set_permissions(std::fs::Permissions::from_mode(mode & 0o7777))?;
        }
        temporary.write_all(&encoded)?;
        temporary.sync_all()?;
        Ok(())
    })();
    if let Err(error) = temporary_result {
        let _ = std::fs::remove_file(&temporary_path);
        return write_error_result(node_error("write", &temporary_path, &error));
    }

    let latest_metadata = match std::fs::metadata(&scoped.resolved_path) {
        Ok(metadata) => metadata,
        Err(error) => {
            let _ = std::fs::remove_file(&temporary_path);
            return write_error_result(node_error("stat", &scoped.resolved_path, &error));
        }
    };
    let latest_stamp = metadata_stamp(&latest_metadata);
    if !matches_expected_revision(&latest_stamp, expected_modified_at, expected_revision) {
        let _ = std::fs::remove_file(&temporary_path);
        return conflict_ready(&cwd, &normalized_path, &latest_stamp);
    }
    if let Err(error) = std::fs::rename(&temporary_path, &scoped.resolved_path) {
        let _ = std::fs::remove_file(&temporary_path);
        return write_error_result(node_error("rename", &temporary_path, &error));
    }
    let final_metadata = match std::fs::metadata(&scoped.resolved_path) {
        Ok(metadata) => metadata,
        Err(error) => return write_error_result(node_error("stat", &scoped.resolved_path, &error)),
    };
    let final_stamp = metadata_stamp(&final_metadata);
    json!({
        "status": "written",
        "modifiedAt": final_stamp.modified_at,
        "size": final_stamp.size,
        "revision": final_stamp.revision,
    })
}

fn explorer_file_version(root: &str, relative_path: &str) -> Result<FileVersion, String> {
    let scoped = resolve_scoped_path(root, relative_path, None)?;
    let mut file = open_for_read(&scoped.resolved_path)?;
    let metadata = file
        .metadata()
        .map_err(|error| node_error("fstat", &scoped.resolved_path, &error))?;
    if !metadata.is_file() {
        return Err(NOT_A_FILE.to_string());
    }
    let ext = node_extname(&scoped.resolved_path).to_ascii_lowercase();
    let (kind, mime_type) = sniff_file_type(&mut file, &ext, &scoped.resolved_path)?;
    let stamp = metadata_stamp(&metadata);
    Ok(FileVersion {
        path: normalize_relative_path(&expand_user_path(root), &scoped.requested_path),
        size: stamp.size,
        modified_at: stamp.modified_at,
        revision: stamp.revision,
        kind,
        mime_type,
    })
}

fn downloadable_file_info(root: &str, relative_path: &str) -> Result<DownloadableInfo, String> {
    let scoped = resolve_scoped_path(root, relative_path, None)?;
    let mut file = open_for_read(&scoped.resolved_path)?;
    let metadata = file
        .metadata()
        .map_err(|error| node_error("fstat", &scoped.resolved_path, &error))?;
    if !metadata.is_file() {
        return Err(NOT_A_FILE.to_string());
    }
    let ext = node_extname(&scoped.resolved_path).to_ascii_lowercase();
    let _ = sniff_file_type(&mut file, &ext, &scoped.resolved_path)?;
    Ok(DownloadableInfo {
        size: metadata.len(),
    })
}

fn stream_explorer_file(
    root: &str,
    relative_path: &str,
    request_id: &str,
    frames: &Frames,
) -> Result<(), String> {
    let scoped = resolve_scoped_path(root, relative_path, None)?;
    let mut file = open_for_read(&scoped.resolved_path)?;
    let metadata = file
        .metadata()
        .map_err(|error| node_error("fstat", &scoped.resolved_path, &error))?;
    if !metadata.is_file() {
        return Err(NOT_A_FILE.to_string());
    }
    let advertised_size = metadata.len();
    let stamp = metadata_stamp(&metadata);
    let advertised_revision = stamp.revision;
    let ext = node_extname(&scoped.resolved_path).to_ascii_lowercase();
    let (mime, is_binary) = if let Some(mime) = image_mime(&ext) {
        (mime.to_string(), true)
    } else if let Some(mime) = binary_mime(&ext) {
        (mime.to_string(), true)
    } else if is_file_handle_binary(&mut file, advertised_size, &scoped.resolved_path)? {
        ("application/octet-stream".to_string(), true)
    } else {
        (text_mime(&ext).to_string(), false)
    };

    let begin = FileTransferFrame::Begin {
        request_id: request_id.to_string(),
        metadata: FileBeginMetadata {
            mime,
            size: advertised_size,
            encoding: if is_binary {
                FileEncoding::Binary
            } else {
                FileEncoding::Utf8
            },
            modified_at: stamp.modified_at,
            revision: Some(advertised_revision.clone()),
            file_name: None,
        },
    };
    frames.binary(begin.encode().map_err(|error| error.to_string())?);

    file.seek(SeekFrom::Start(0))
        .map_err(|error| node_error("read", &scoped.resolved_path, &error))?;
    let mut position = 0u64;
    let mut buffer = vec![0u8; OUTBOUND_CHUNK_BYTES];
    while position < advertised_size {
        let want = (OUTBOUND_CHUNK_BYTES as u64).min(advertised_size - position) as usize;
        let read = file
            .read(&mut buffer[..want])
            .map_err(|error| node_error("read", &scoped.resolved_path, &error))?;
        if read == 0 {
            return Err(FILE_CHANGED.to_string());
        }
        position += read as u64;
        let chunk = FileTransferFrame::Chunk {
            request_id: request_id.to_string(),
            payload: buffer[..read].to_vec(),
        };
        frames.binary(chunk.encode().map_err(|error| error.to_string())?);
    }
    let final_metadata = file
        .metadata()
        .map_err(|error| node_error("fstat", &scoped.resolved_path, &error))?;
    if metadata_stamp(&final_metadata).revision != advertised_revision {
        return Err(FILE_CHANGED.to_string());
    }
    let end = FileTransferFrame::End {
        request_id: request_id.to_string(),
    };
    frames.binary(end.encode().map_err(|error| error.to_string())?);
    Ok(())
}

fn is_file_handle_binary(file: &mut File, size: u64, path: &Path) -> Result<bool, String> {
    if size == 0 {
        return Ok(false);
    }
    let mut decoder = Utf8Stream::new();
    let mut suspicious = 0u64;
    let mut position = 0u64;
    let mut buffer = vec![0u8; OUTBOUND_CHUNK_BYTES];
    while position < size {
        let want = (OUTBOUND_CHUNK_BYTES as u64).min(size - position) as usize;
        let read = file
            .read(&mut buffer[..want])
            .map_err(|error| node_error("read", path, &error))?;
        if read == 0 {
            return Err(FILE_CHANGED.to_string());
        }
        let bytes = &buffer[..read];
        for &byte in bytes {
            if byte == 0 {
                return Ok(true);
            }
            let is_control = byte < 32 && byte != 9 && byte != 10 && byte != 13;
            if is_control || byte == 127 {
                suspicious += 1;
            }
        }
        if !decoder.feed(bytes) {
            return Ok(true);
        }
        position += read as u64;
    }
    if !decoder.finish() {
        return Ok(true);
    }
    Ok((suspicious as f64) / (size as f64) > 0.3)
}

struct Utf8Stream {
    pending: Vec<u8>,
}

impl Utf8Stream {
    fn new() -> Self {
        Self {
            pending: Vec::new(),
        }
    }

    fn feed(&mut self, bytes: &[u8]) -> bool {
        let mut combined = std::mem::take(&mut self.pending);
        combined.extend_from_slice(bytes);
        match std::str::from_utf8(&combined) {
            Ok(_) => true,
            Err(error) => {
                if error.error_len().is_some() {
                    return false;
                }
                let valid = error.valid_up_to();
                self.pending = combined[valid..].to_vec();
                true
            }
        }
    }

    fn finish(&mut self) -> bool {
        self.pending.is_empty()
    }
}

fn sniff_file_type(
    file: &mut File,
    ext: &str,
    path: &Path,
) -> Result<(&'static str, String), String> {
    if let Some(mime) = image_mime(ext) {
        return Ok(("image", mime.to_string()));
    }
    if let Some(mime) = binary_mime(ext) {
        return Ok(("binary", mime.to_string()));
    }
    let mut sample = vec![0u8; FILE_TYPE_SAMPLE_BYTES];
    let read = file
        .read(&mut sample)
        .map_err(|error| node_error("read", path, &error))?;
    let sample = &sample[..read];
    if is_likely_binary(sample) || !is_valid_utf8_prefix(sample) {
        return Ok(("binary", "application/octet-stream".to_string()));
    }
    Ok(("text", text_mime(ext).to_string()))
}

fn resolve_scoped_path(
    root: &str,
    relative_path: &str,
    known_canonical_root: Option<&Path>,
) -> Result<ScopedPath, String> {
    let workspace = expand_user_path(root);
    let requested = resolve_path_from_base(&workspace, relative_path);
    assert_within_workspace(&workspace, &requested)?;
    let canonical_root = match known_canonical_root {
        Some(root) => root.to_path_buf(),
        None => std::fs::canonicalize(&workspace)
            .map_err(|error| node_error("realpath", &workspace, &error))?,
    };
    if requested == workspace {
        return Ok(ScopedPath {
            canonical_root: canonical_root.clone(),
            requested_path: requested,
            resolved_path: canonical_root,
        });
    }
    match std::fs::canonicalize(&requested) {
        Ok(canonical) => {
            assert_within_workspace(&canonical_root, &canonical)?;
            Ok(ScopedPath {
                canonical_root,
                requested_path: requested,
                resolved_path: canonical,
            })
        }
        Err(error) if is_missing_entry_error(&error) => Ok(ScopedPath {
            canonical_root,
            requested_path: requested.clone(),
            resolved_path: requested,
        }),
        Err(error) => Err(node_error("realpath", &requested, &error)),
    }
}

fn assert_within_workspace(root: &Path, candidate: &Path) -> Result<(), String> {
    if candidate.starts_with(root) {
        Ok(())
    } else {
        Err(ACCESS_OUTSIDE_WORKSPACE_MESSAGE.to_string())
    }
}

fn open_for_read(path: &Path) -> Result<File, String> {
    let mut options = OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NOFOLLOW);
    }
    options
        .open(path)
        .map_err(|error| node_error("open", path, &error))
}

// ---------------------------------------------------------------------------
// Path manipulation
// ---------------------------------------------------------------------------

fn user_home() -> PathBuf {
    std::env::var_os("HOME")
        .filter(|value| !value.is_empty())
        .or_else(|| std::env::var_os("USERPROFILE"))
        .map(PathBuf::from)
        .unwrap_or_default()
}

fn has_home_prefix(value: &str) -> bool {
    value == "~" || value.starts_with("~/") || (cfg!(windows) && value.starts_with("~\\"))
}

fn expand_user_path(value: &str) -> PathBuf {
    resolve_path_from_base(Path::new("."), value.trim())
}

fn resolve_path_from_base(base: &Path, requested: &str) -> PathBuf {
    if has_home_prefix(requested) {
        let relative = if requested == "~" {
            String::new()
        } else if cfg!(windows) && requested.starts_with("~\\") {
            requested[2..].replace('\\', "/")
        } else {
            requested[2..].to_string()
        };
        return join_absolute(&user_home(), &relative);
    }
    join_absolute(base, requested)
}

fn join_absolute(base: &Path, requested: &str) -> PathBuf {
    let base = absolutize(base);
    let path = Path::new(requested);
    let combined = if path.is_absolute() {
        path.to_path_buf()
    } else {
        base.join(path)
    };
    lexical_normalize(&combined)
}

fn absolutize(path: &Path) -> PathBuf {
    if path.is_absolute() {
        lexical_normalize(path)
    } else {
        let base = std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."));
        lexical_normalize(&base.join(path))
    }
}

fn lexical_normalize(path: &Path) -> PathBuf {
    let mut output = PathBuf::new();
    for component in path.components() {
        match component {
            Component::Prefix(prefix) => output.push(prefix.as_os_str()),
            Component::RootDir => output.push(component.as_os_str()),
            Component::CurDir => {}
            Component::ParentDir => {
                output.pop();
            }
            Component::Normal(part) => output.push(part),
        }
    }
    if output.as_os_str().is_empty() {
        PathBuf::from(".")
    } else {
        output
    }
}

fn normalize_relative_path(root: &Path, target: &Path) -> String {
    let relative = target.strip_prefix(root).unwrap_or(target);
    if relative.as_os_str().is_empty() {
        return ".".to_string();
    }
    let mut parts = Vec::new();
    for component in relative.components() {
        match component {
            Component::Normal(part) => parts.push(part.to_string_lossy().into_owned()),
            Component::ParentDir => parts.push("..".to_string()),
            _ => {}
        }
    }
    if parts.is_empty() {
        ".".to_string()
    } else {
        parts.join("/")
    }
}

fn relative_inside(root: &Path, candidate: &Path) -> Option<PathBuf> {
    candidate.strip_prefix(root).ok().map(Path::to_path_buf)
}

fn node_extname(path: &Path) -> String {
    match path.extension() {
        Some(extension) => format!(".{}", extension.to_string_lossy()),
        None => String::new(),
    }
}

fn locale_compare(left: &str, right: &str) -> Ordering {
    left.to_lowercase()
        .cmp(&right.to_lowercase())
        .then_with(|| left.cmp(right))
}

// ---------------------------------------------------------------------------
// Classification, metadata and errors
// ---------------------------------------------------------------------------

fn image_mime(ext: &str) -> Option<&'static str> {
    match ext {
        ".png" => Some("image/png"),
        ".jpg" | ".jpeg" => Some("image/jpeg"),
        ".gif" => Some("image/gif"),
        ".webp" => Some("image/webp"),
        ".svg" => Some("image/svg+xml"),
        _ => None,
    }
}

fn binary_mime(ext: &str) -> Option<&'static str> {
    match ext {
        ".pdf" => Some("application/pdf"),
        ".zip" => Some("application/zip"),
        ".gz" => Some("application/gzip"),
        ".mp3" => Some("audio/mpeg"),
        ".mp4" => Some("video/mp4"),
        ".woff2" => Some("font/woff2"),
        _ => None,
    }
}

fn text_mime(ext: &str) -> &'static str {
    match ext {
        ".json" => "application/json",
        _ => "text/plain",
    }
}

fn is_likely_binary(bytes: &[u8]) -> bool {
    if bytes.is_empty() {
        return false;
    }
    let mut suspicious = 0usize;
    for &byte in bytes {
        if byte == 0 {
            return true;
        }
        let is_control = byte < 32 && byte != 9 && byte != 10 && byte != 13;
        if is_control || byte == 127 {
            suspicious += 1;
        }
    }
    (suspicious as f64) / (bytes.len() as f64) > 0.3
}

fn is_valid_utf8(bytes: &[u8]) -> bool {
    std::str::from_utf8(bytes).is_ok()
}

fn is_valid_utf8_prefix(bytes: &[u8]) -> bool {
    match std::str::from_utf8(bytes) {
        Ok(_) => true,
        Err(error) => error.error_len().is_none(),
    }
}

struct Stamp {
    size: u64,
    modified_at: String,
    modified_ms: i64,
    revision: String,
}

#[cfg(unix)]
fn metadata_stamp(metadata: &Metadata) -> Stamp {
    use std::os::unix::fs::MetadataExt;
    let size = metadata.len();
    let seconds = metadata.mtime();
    let nanos = metadata.mtime_nsec();
    let mtime_ns = i128::from(seconds) * 1_000_000_000 + i128::from(nanos);
    let modified_ms = mtime_ns.div_euclid(1_000_000) as i64;
    Stamp {
        size,
        modified_at: clock::iso_from_ms(modified_ms),
        modified_ms,
        revision: format!(
            "{}:{}:{}:{}",
            metadata.dev(),
            metadata.ino(),
            size,
            mtime_ns
        ),
    }
}

#[cfg(not(unix))]
fn metadata_stamp(metadata: &Metadata) -> Stamp {
    let size = metadata.len();
    let duration = metadata
        .modified()
        .ok()
        .and_then(|time| time.duration_since(std::time::UNIX_EPOCH).ok());
    let modified_ms = duration.map_or(0, |value| value.as_millis() as i64);
    let mtime_ns = i128::from(modified_ms) * 1_000_000;
    Stamp {
        size,
        modified_at: clock::iso_from_ms(modified_ms),
        modified_ms,
        revision: format!("0:0:{}:{}", size, mtime_ns),
    }
}

fn error_code(error: &std::io::Error) -> &'static str {
    #[cfg(unix)]
    if let Some(code) = error.raw_os_error() {
        if code == libc::ENOENT {
            return "ENOENT";
        }
        if code == libc::EACCES {
            return "EACCES";
        }
        if code == libc::EPERM {
            return "EPERM";
        }
        if code == libc::ENOTDIR {
            return "ENOTDIR";
        }
        if code == libc::ELOOP {
            return "ELOOP";
        }
        if code == libc::EEXIST {
            return "EEXIST";
        }
        if code == libc::EISDIR {
            return "EISDIR";
        }
        if code == libc::EINVAL {
            return "EINVAL";
        }
        if code == libc::EMFILE {
            return "EMFILE";
        }
        if code == libc::ENFILE {
            return "ENFILE";
        }
        if code == libc::ENAMETOOLONG {
            return "ENAMETOOLONG";
        }
        if code == libc::ENOTEMPTY {
            return "ENOTEMPTY";
        }
        if code == libc::ENOSPC {
            return "ENOSPC";
        }
        if code == libc::EROFS {
            return "EROFS";
        }
        if code == libc::EIO {
            return "EIO";
        }
    }
    match error.kind() {
        std::io::ErrorKind::NotFound => "ENOENT",
        std::io::ErrorKind::PermissionDenied => "EACCES",
        std::io::ErrorKind::AlreadyExists => "EEXIST",
        std::io::ErrorKind::InvalidInput => "EINVAL",
        _ => "EIO",
    }
}

fn error_description(code: &str) -> &'static str {
    match code {
        "ENOENT" => "no such file or directory",
        "EACCES" => "permission denied",
        "EPERM" => "operation not permitted",
        "ENOTDIR" => "not a directory",
        "ELOOP" => "too many symbolic links encountered",
        "EEXIST" => "file already exists",
        "EISDIR" => "illegal operation on a directory",
        "EINVAL" => "invalid argument",
        "EMFILE" => "too many open files",
        "ENFILE" => "file table overflow",
        "ENAMETOOLONG" => "name too long",
        "ENOTEMPTY" => "directory not empty",
        "ENOSPC" => "no space left on device",
        "EROFS" => "read-only file system",
        _ => "i/o error",
    }
}

fn node_error(operation: &str, path: &Path, error: &std::io::Error) -> String {
    let code = error_code(error);
    format!(
        "{code}: {}, {operation} '{}'",
        error_description(code),
        path.to_string_lossy()
    )
}

#[cfg(unix)]
fn is_missing_entry_error(error: &std::io::Error) -> bool {
    matches!(
        error.raw_os_error(),
        Some(code) if code == libc::ENOENT || code == libc::ENOTDIR || code == libc::ELOOP
    )
}

#[cfg(not(unix))]
fn is_missing_entry_error(error: &std::io::Error) -> bool {
    matches!(
        error.kind(),
        std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory
    )
}

#[cfg(unix)]
fn is_permission_error(error: &std::io::Error) -> bool {
    matches!(
        error.raw_os_error(),
        Some(code) if code == libc::EACCES || code == libc::EPERM
    )
}

#[cfg(not(unix))]
fn is_permission_error(error: &std::io::Error) -> bool {
    matches!(error.kind(), std::io::ErrorKind::PermissionDenied)
}

#[cfg(unix)]
fn is_entry_exists_error(error: &std::io::Error) -> bool {
    matches!(error.raw_os_error(), Some(code) if code == libc::EEXIST)
}

#[cfg(not(unix))]
fn is_entry_exists_error(error: &std::io::Error) -> bool {
    matches!(error.kind(), std::io::ErrorKind::AlreadyExists)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn scratch(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "burrow-file-explorer-unit-{name}-{}",
            uuid::Uuid::new_v4().simple()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn guard_distinguishes_owner_and_scoped_principals() {
        let root = scratch("guard");
        let paseo = root.join("paseo-home");
        std::fs::create_dir_all(paseo.join("uploads/upload-1")).unwrap();
        std::fs::write(paseo.join("uploads/upload-1/a.txt"), "ok").unwrap();
        std::fs::create_dir_all(paseo.join("native-message-images/v1")).unwrap();
        std::fs::write(paseo.join("native-message-images/v1/a.json"), "{}").unwrap();
        std::fs::write(paseo.join("config.json"), "{}").unwrap();
        std::fs::write(paseo.join("local-credential"), "secret").unwrap();
        std::fs::create_dir_all(paseo.join("terminal-worker")).unwrap();
        std::fs::write(paseo.join("terminal-worker/worker.json"), "{}").unwrap();
        let guard = DaemonStateGuard::new(paseo.clone(), None);
        let paseo_text = paseo.to_string_lossy().into_owned();

        assert!(!guard.reaches(true, &paseo_text, "config.json"));
        assert!(!guard.reaches(true, &paseo_text, "native-message-images/v1/a.json"));
        assert!(!guard.reaches(true, &paseo_text, "uploads/upload-1/a.txt"));
        assert!(guard.reaches(true, &paseo_text, "local-credential"));
        assert!(guard.reaches(true, &paseo_text, ".local-credential.tmp"));
        assert!(guard.reaches(true, &paseo_text, "daemon-keypair.json"));
        assert!(guard.reaches(true, &paseo_text, "client-keypair.json"));
        assert!(guard.reaches(true, &paseo_text, "hub-relationship.json"));
        assert!(guard.reaches(true, &paseo_text, "hub-credentials.json"));
        assert!(guard.reaches(true, &paseo_text, "hosts.json"));
        assert!(guard.reaches(true, &paseo_text, ".hosts-abc.tmp"));
        assert!(guard.reaches(true, &paseo_text, "terminal-worker/worker.json"));

        assert!(!guard.reaches(false, &paseo_text, "uploads/upload-1/a.txt"));
        assert!(!guard.reaches(false, &paseo_text, "worktrees/proj/feature/file.txt"));
        assert!(guard.reaches(false, &paseo_text, "config.json"));
        assert!(
            guard.reaches(false, &paseo_text, "native-message-images/v1/a.json"),
            "the manifest directory is owner-only"
        );
        assert!(guard.reaches(false, &paseo_text, "local-credential"));

        let inner = paseo.join("workspaces/wks_0123456789abcdef");
        std::fs::create_dir_all(&inner).unwrap();
        std::fs::write(inner.join("notes.txt"), "ok").unwrap();
        assert!(!guard.reaches(false, &inner.to_string_lossy(), "notes.txt"));
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn burrow_home_attachments_are_owner_content_when_inside_daemon_home() {
        let root = scratch("attachments-guard");
        let paseo = root.join("paseo-home");
        let burrow = paseo.join("burrow-home");
        let attachments = burrow.join("attachments");
        std::fs::create_dir_all(&attachments).unwrap();
        std::fs::write(attachments.join("a.png"), b"png").unwrap();
        let mut config = crate::Config::ephemeral();
        config.home = Some(burrow.clone());
        config.paseo_home = Some(paseo.clone());
        let daemon = crate::Daemon::new(config);
        let guard = guard_for(&daemon);
        let paseo_text = paseo.to_string_lossy().into_owned();
        assert!(
            !guard.reaches(false, &paseo_text, "burrow-home/attachments/a.png"),
            "the Burrow attachments leaf is readable like uploads"
        );
        assert!(guard.reaches(false, &paseo_text, "burrow-home/server-id"));
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn configured_worktrees_root_is_allowed_when_it_is_inside_home() {
        let root = scratch("worktrees");
        let paseo = root.join("paseo-home");
        let custom = paseo.join("custom-worktrees/proj");
        std::fs::create_dir_all(&custom).unwrap();
        std::fs::write(custom.join("a.txt"), "ok").unwrap();
        let paseo_text = paseo.to_string_lossy().into_owned();
        let custom_text = custom.to_string_lossy().into_owned();

        let default_guard = DaemonStateGuard::new(paseo.clone(), None);
        assert!(default_guard.reaches(false, &custom_text, "a.txt"));

        let configured =
            DaemonStateGuard::new(paseo.clone(), Some(PathBuf::from("custom-worktrees")));
        assert!(!configured.reaches(false, &custom_text, "a.txt"));

        let home_root = DaemonStateGuard::new(paseo.clone(), Some(paseo.clone()));
        assert!(
            home_root.reaches(false, &paseo_text, "custom-worktrees/proj/a.txt"),
            "a worktrees root at home itself opens nothing"
        );
        std::fs::remove_dir_all(root).unwrap();
    }
}
