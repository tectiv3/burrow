//! `file.upload.request` and inbound binary upload frames, matching Paseo's
//! upload store: one connection-scoped pending upload per request id, written
//! under `<paseoHome>/uploads/upload_<uuid>/<sanitized name>`.
//!
//! Binary frames are collected by [`UploadCollector`] and only written once a
//! complete `FileEnd` arrives, so an interrupted upload never leaves a file
//! behind. Pending uploads are dropped with their socket.

use std::collections::HashMap;
use std::path::PathBuf;

use burrow_protocol::envelope::session;
use burrow_protocol::file_transfer::{FileTransferFrame, UploadCollector, UploadEvent};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::daemon::Daemon;
use crate::file_explorer::daemon_paseo_home;
use crate::handlers::{Failure, Outcome};

const MAX_FILE_NAME_BYTES: usize = 255;
const DEFAULT_FILE_NAME: &str = "upload";

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct FileUploadRequest {
    request_id: String,
    file_name: String,
    mime_type: String,
    size: u64,
    modified_at: String,
}

#[derive(Debug)]
struct PendingUpload {
    request_id: String,
    id: String,
    file_name: String,
    mime_type: String,
    size: u64,
    directory: PathBuf,
    path: PathBuf,
}

#[derive(Debug, Default)]
pub struct Uploads {
    collector: UploadCollector,
    pending: HashMap<String, PendingUpload>,
}

impl Drop for Uploads {
    fn drop(&mut self) {
        for (_, upload) in self.pending.drain() {
            let _ = std::fs::remove_dir_all(&upload.directory);
        }
    }
}

pub(crate) fn handle_request(daemon: &Daemon, uploads: &mut Uploads, message: &Value) -> Outcome {
    let request = FileUploadRequest::deserialize(message).map_err(|_| Failure::Schema)?;
    if request.file_name.is_empty() || request.mime_type.is_empty() {
        return Err(Failure::Schema);
    }
    // Field is part of the request schema and must be a string even though the
    // store only uses the request's own metadata.
    let _ = &request.modified_at;
    uploads.begin(daemon, request);
    Ok(Vec::new())
}

impl Uploads {
    fn begin(&mut self, daemon: &Daemon, request: FileUploadRequest) {
        if let Some(previous) = self.pending.remove(&request.request_id) {
            let _ = std::fs::remove_dir_all(&previous.directory);
        }
        let file_name = sanitize_file_name(&request.file_name);
        let id = format!("upload_{}", uuid::Uuid::new_v4());
        let directory = daemon_paseo_home(daemon).join("uploads").join(&id);
        let path = directory.join(&file_name);
        self.collector.expect(&request.request_id, request.size);
        self.pending.insert(
            request.request_id.clone(),
            PendingUpload {
                request_id: request.request_id,
                id,
                file_name,
                mime_type: request.mime_type,
                size: request.size,
                directory,
                path,
            },
        );
    }

    pub(crate) fn receive_frame(&mut self, frame: FileTransferFrame) -> Option<Value> {
        let event = self.collector.receive(frame);
        self.apply_event(event)
    }

    fn apply_event(&mut self, event: UploadEvent) -> Option<Value> {
        match event {
            UploadEvent::Ignored | UploadEvent::Started { .. } | UploadEvent::Chunk { .. } => None,
            UploadEvent::Failed { request_id, error } => {
                if let Some(upload) = self.pending.remove(&request_id) {
                    let _ = std::fs::remove_dir_all(&upload.directory);
                }
                Some(upload_error_response(&request_id, &error))
            }
            UploadEvent::Completed(collected) => {
                let upload = self.pending.remove(&collected.request_id)?;
                Some(session(
                    "file.upload.response",
                    complete_upload(upload, &collected.bytes),
                ))
            }
        }
    }
}

fn upload_error_response(request_id: &str, error: &str) -> Value {
    session(
        "file.upload.response",
        json!({
            "requestId": request_id,
            "file": null,
            "error": error,
        }),
    )
}

fn complete_upload(upload: PendingUpload, bytes: &[u8]) -> Value {
    match write_upload_file(&upload, bytes) {
        Ok(()) => json!({
            "requestId": upload.request_id,
            "file": {
                "type": "uploaded_file",
                "id": upload.id,
                "fileName": upload.file_name,
                "mimeType": upload.mime_type,
                "size": upload.size,
                "path": upload.path.to_string_lossy(),
            },
            "error": null,
        }),
        Err(error) => {
            let _ = std::fs::remove_dir_all(&upload.directory);
            json!({
                "requestId": upload.request_id,
                "file": null,
                "error": error,
            })
        }
    }
}

fn write_upload_file(upload: &PendingUpload, bytes: &[u8]) -> Result<(), String> {
    std::fs::create_dir_all(&upload.directory).map_err(|error| error.to_string())?;
    std::fs::write(&upload.path, bytes).map_err(|error| error.to_string())?;
    let stats = std::fs::symlink_metadata(&upload.path)
        .map_err(|_| "Uploaded file is missing on disk.".to_string())?;
    if !stats.is_file() {
        return Err("Uploaded file is not a regular file.".to_string());
    }
    if stats.len() != upload.size {
        return Err(format!(
            "Uploaded file size mismatch: expected {}, found {} on disk.",
            upload.size,
            stats.len()
        ));
    }
    Ok(())
}

fn sanitize_file_name(value: &str) -> String {
    let base = node_basename(value);
    let replaced: String = base
        .chars()
        .map(|character| {
            if character.is_control()
                || matches!(
                    character,
                    '\\' | '/' | ':' | '*' | '?' | '"' | '<' | '>' | '|'
                )
            {
                '_'
            } else {
                character
            }
        })
        .collect();
    let trimmed = replaced.trim();
    let candidate = if trimmed.is_empty() || trimmed == "." || trimmed == ".." {
        DEFAULT_FILE_NAME
    } else {
        trimmed
    };
    fit_file_name_length(candidate)
}

fn node_basename(value: &str) -> &str {
    let trimmed = value.trim_end_matches('/');
    if trimmed.is_empty() {
        return "";
    }
    trimmed.rsplit('/').next().unwrap_or("")
}

fn node_extname(name: &str) -> &str {
    match name.rfind('.') {
        Some(index) if index > 0 => &name[index..],
        _ => "",
    }
}

fn fit_file_name_length(name: &str) -> String {
    if name.len() <= MAX_FILE_NAME_BYTES {
        return name.to_string();
    }
    let extension = node_extname(name);
    let kept_extension = if extension.len() < MAX_FILE_NAME_BYTES {
        extension
    } else {
        ""
    };
    let stem = &name[..name.len() - kept_extension.len()];
    let mut fitted = String::new();
    for character in stem.chars() {
        if fitted.len() + character.len_utf8() + kept_extension.len() > MAX_FILE_NAME_BYTES {
            break;
        }
        fitted.push(character);
    }
    fitted.push_str(kept_extension);
    fitted
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sanitizes_traversal_separators_controls_and_long_names() {
        assert_eq!(sanitize_file_name("../../etc/passwd"), "passwd");
        assert_eq!(sanitize_file_name("dir\\name.txt"), "dir_name.txt");
        assert_eq!(sanitize_file_name("a<b>:\"c|?*.txt"), "a_b___c___.txt");
        assert_eq!(sanitize_file_name("line\nbreak.txt"), "line_break.txt");
        assert_eq!(sanitize_file_name(".."), "upload");
        assert_eq!(sanitize_file_name("   "), "upload");
        assert_eq!(sanitize_file_name("/"), "upload");

        let long = format!("{}.xlsx", "绩".repeat(100));
        let fitted = sanitize_file_name(&long);
        assert_eq!(fitted, format!("{}.xlsx", "绩".repeat(83)));
        assert!(fitted.len() <= MAX_FILE_NAME_BYTES);
    }
}
