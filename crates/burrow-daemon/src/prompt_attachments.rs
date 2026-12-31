//! Prompt attachments beyond inline images: validation, provider text, and
//! uploaded image attachments, following Paseo's `prompt-attachments.ts`.
//!
//! Paseo's `AgentAttachmentSchema` union is normalized before a prompt is
//! admitted. Uploaded files with `role: "image"` become image blocks (read
//! from the uploads directory); every other attachment is rendered as text
//! for the provider and kept on the user message and queue for clients.

use std::sync::Arc;

use burrow_provider::Image;
use serde_json::{Value, json};

use crate::daemon::Daemon;

pub(crate) fn is_uploaded_image(attachment: &Value) -> bool {
    attachment["type"] == "uploaded_file" && attachment["role"] == "image"
}

/// Drops entries Paseo's `AgentAttachmentsSchema` would reject.
pub(crate) fn normalize(attachments: Option<&[Value]>) -> Vec<Value> {
    attachments
        .unwrap_or(&[])
        .iter()
        .filter(|attachment| valid(attachment))
        .cloned()
        .collect()
}

fn text_field<'a>(value: &'a Value, key: &str) -> Option<&'a str> {
    value.get(key)?.as_str()
}

fn valid(value: &Value) -> bool {
    let Some(object) = value.as_object() else {
        return false;
    };
    let Some(kind) = object.get("type").and_then(Value::as_str) else {
        return false;
    };
    let string = |key: &str| object.get(key).and_then(Value::as_str).is_some();
    match kind {
        "uploaded_file" => {
            string("id")
                && string("fileName")
                && string("mimeType")
                && string("path")
                && object.get("size").and_then(Value::as_u64).is_some()
                && object
                    .get("role")
                    .is_none_or(|role| role.as_str() == Some("image"))
        }
        "text" => {
            let mime_ok = object
                .get("mimeType")
                .is_none_or(|mime| mime.as_str() == Some("text/plain"));
            mime_ok
                && (object.get("text").and_then(Value::as_str).is_some()
                    || object.get("content").and_then(Value::as_str).is_some())
        }
        "review" => {
            string("cwd")
                && object
                    .get("mode")
                    .and_then(Value::as_str)
                    .is_some_and(|mode| matches!(mode, "uncommitted" | "base" | "all"))
                && object.get("comments").and_then(Value::as_array).is_some()
        }
        "forge_change_request" | "github_pr" => {
            object
                .get("number")
                .and_then(Value::as_u64)
                .is_some_and(|n| n > 0)
                && string("title")
                && string("url")
        }
        "forge_issue" | "github_issue" => {
            object
                .get("number")
                .and_then(Value::as_u64)
                .is_some_and(|n| n > 0)
                && string("title")
                && string("url")
        }
        _ => false,
    }
}

fn truthy_string(value: Option<&Value>) -> Option<&str> {
    value
        .and_then(Value::as_str)
        .filter(|text| !text.is_empty())
}

struct Forge {
    label: &'static str,
    change_request: &'static str,
    change_request_prefix: &'static str,
    issue_prefix: &'static str,
}

fn forge(id: &str) -> Forge {
    match id {
        "github" => Forge {
            label: "GitHub",
            change_request: "PR",
            change_request_prefix: "#",
            issue_prefix: "#",
        },
        "gitlab" => Forge {
            label: "GitLab",
            change_request: "MR",
            change_request_prefix: "!",
            issue_prefix: "#",
        },
        "gitea" => Forge {
            label: "Gitea",
            change_request: "PR",
            change_request_prefix: "#",
            issue_prefix: "#",
        },
        "forgejo" => Forge {
            label: "Forgejo",
            change_request: "PR",
            change_request_prefix: "#",
            issue_prefix: "#",
        },
        "codeberg" => Forge {
            label: "Codeberg",
            change_request: "PR",
            change_request_prefix: "#",
            issue_prefix: "#",
        },
        _ => Forge {
            label: "",
            change_request: "PR",
            change_request_prefix: "#",
            issue_prefix: "#",
        },
    }
}

fn forge_id<'a>(attachment: &'a Value, default: &'a str) -> &'a str {
    attachment
        .get("forge")
        .and_then(Value::as_str)
        .unwrap_or(default)
}

fn forge_label(id: &str) -> String {
    let definition = forge(id);
    if definition.label.is_empty() {
        id.to_string()
    } else {
        definition.label.to_string()
    }
}

fn pad_line_number(line: &Value) -> String {
    let text = line
        .as_u64()
        .map(|number| number.to_string())
        .unwrap_or_else(|| "-".to_string());
    format!("{text:>2}")
}

/// `renderPromptAttachmentAsText` (`prompt-attachment-text.ts`).
pub(crate) fn render_as_text(attachment: &Value) -> Option<String> {
    if is_uploaded_image(attachment) {
        return None;
    }
    let kind = attachment.get("type")?.as_str()?;
    match kind {
        "uploaded_file" => Some(
            [
                format!(
                    "Uploaded file: {}",
                    text_field(attachment, "fileName").unwrap_or_default()
                ),
                format!(
                    "Path: {}",
                    text_field(attachment, "path").unwrap_or_default()
                ),
                format!(
                    "MIME: {}",
                    text_field(attachment, "mimeType").unwrap_or_default()
                ),
                format!(
                    "Size: {} bytes",
                    attachment.get("size").and_then(Value::as_u64).unwrap_or(0)
                ),
            ]
            .join("\n"),
        ),
        "text" => Some(
            attachment
                .get("text")
                .or_else(|| attachment.get("content"))
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string(),
        ),
        "review" => {
            let mode = text_field(attachment, "mode")?;
            let cwd = text_field(attachment, "cwd")?;
            let mut lines = vec![
                format!("Paseo review attachment ({mode})"),
                format!("CWD: {cwd}"),
            ];
            if let Some(base_ref) = truthy_string(attachment.get("baseRef")) {
                lines.push(format!("Base: {base_ref}"));
            }
            for (index, comment) in attachment.get("comments")?.as_array()?.iter().enumerate() {
                lines.push(String::new());
                lines.push(format!(
                    "Comment {}: {}:{}:{}",
                    index + 1,
                    text_field(comment, "filePath").unwrap_or_default(),
                    text_field(comment, "side").unwrap_or_default(),
                    comment
                        .get("lineNumber")
                        .and_then(Value::as_u64)
                        .unwrap_or(0)
                ));
                lines.push(text_field(comment, "body").unwrap_or_default().to_string());
                let context = comment.get("context")?;
                lines.push(
                    text_field(context, "hunkHeader")
                        .unwrap_or_default()
                        .to_string(),
                );
                let target = context.get("targetLine")?;
                for line in context.get("lines")?.as_array()? {
                    let is_target = ["oldLineNumber", "newLineNumber", "type", "content"]
                        .iter()
                        .all(|key| line.get(*key) == target.get(*key));
                    let prefix = if is_target { "> " } else { "  " };
                    let old = pad_line_number(line.get("oldLineNumber").unwrap_or(&Value::Null));
                    let new = pad_line_number(line.get("newLineNumber").unwrap_or(&Value::Null));
                    let marker = match text_field(line, "type") {
                        Some("add") => "+",
                        Some("remove") => "-",
                        _ => " ",
                    };
                    lines.push(format!(
                        "{prefix}{old} {new} {marker}{}",
                        text_field(line, "content").unwrap_or_default()
                    ));
                }
            }
            Some(lines.join("\n"))
        }
        "forge_change_request" | "github_pr" => {
            let id = forge_id(attachment, "github");
            let definition = forge(id);
            let number = attachment.get("number")?.as_u64()?;
            let mut lines = vec![
                format!(
                    "{} {} {}{}: {}",
                    forge_label(id),
                    definition.change_request,
                    definition.change_request_prefix,
                    number,
                    text_field(attachment, "title")?
                ),
                text_field(attachment, "url")?.to_string(),
            ];
            if let Some(project) = truthy_string(attachment.get("projectPath")) {
                lines.push(format!("Project: {project}"));
            }
            if let Some(base) = truthy_string(attachment.get("baseRefName")) {
                lines.push(format!("Base: {base}"));
            }
            if let Some(head) = truthy_string(attachment.get("headRefName")) {
                lines.push(format!("Head: {head}"));
            }
            if let Some(body) = truthy_string(attachment.get("body")) {
                lines.push(String::new());
                lines.push(body.to_string());
            }
            Some(lines.join("\n"))
        }
        "forge_issue" | "github_issue" => {
            let id = forge_id(attachment, "github");
            let definition = forge(id);
            let number = attachment.get("number")?.as_u64()?;
            let mut lines = vec![
                format!(
                    "{} Issue {}{}: {}",
                    forge_label(id),
                    definition.issue_prefix,
                    number,
                    text_field(attachment, "title")?
                ),
                text_field(attachment, "url")?.to_string(),
            ];
            if let Some(project) = truthy_string(attachment.get("projectPath")) {
                lines.push(format!("Project: {project}"));
            }
            if let Some(body) = truthy_string(attachment.get("body")) {
                lines.push(String::new());
                lines.push(body.to_string());
            }
            Some(lines.join("\n"))
        }
        _ => None,
    }
}

/// How non-image attachments split around the user's text.
pub(crate) struct RenderedAttachments {
    /// Text attachments with `contextKind: "chat_history"`, ahead of the
    /// prompt as Paseo's `buildAgentPrompt` places them.
    pub before: Vec<String>,
    /// Other non-image attachments, after the prompt and images.
    pub after: Vec<String>,
    /// The original non-image attachments, for the user message.
    pub non_image: Vec<Value>,
}

pub(crate) fn render_attachments(attachments: &[Value]) -> RenderedAttachments {
    let mut rendered = RenderedAttachments {
        before: Vec::new(),
        after: Vec::new(),
        non_image: Vec::new(),
    };
    for attachment in attachments {
        if is_uploaded_image(attachment) || !valid(attachment) {
            continue;
        }
        let Some(text) = render_as_text(attachment) else {
            continue;
        };
        let history = attachment["type"] == "text"
            && attachment["contextKind"].as_str() == Some("chat_history");
        if history {
            rendered.before.push(text);
        } else {
            rendered.after.push(text);
        }
        rendered.non_image.push(attachment.clone());
    }
    rendered
}

pub(crate) struct UploadedImages {
    pub images: Vec<Image>,
    pub metadata: Vec<Value>,
}

/// Reads the `uploaded_file` attachments with `role: "image"` from the
/// uploads directory, in order, as Paseo's `resolveAgentPrompt` does.
pub(crate) async fn resolve_uploaded_images(
    daemon: Arc<Daemon>,
    attachments: &[Value],
) -> Result<UploadedImages, String> {
    let images: Vec<Value> = attachments
        .iter()
        .filter(|attachment| is_uploaded_image(attachment))
        .cloned()
        .collect();
    if images.is_empty() {
        return Ok(UploadedImages {
            images: Vec::new(),
            metadata: Vec::new(),
        });
    }
    let read = tokio::task::spawn_blocking(move || {
        let mut result = UploadedImages {
            images: Vec::new(),
            metadata: Vec::new(),
        };
        for attachment in &images {
            let (image, metadata) = daemon.attachments.uploaded_image(attachment)?;
            result.images.push(image);
            result.metadata.push(metadata);
        }
        Ok::<_, String>(result)
    });
    read.await.unwrap_or_else(|error| Err(error.to_string()))
}

/// A synthetic `uploaded_file` attachment for an inline image saved as a
/// kept file, as Paseo's `writeUploadedImage` returns one.
pub(crate) fn uploaded_image_attachment(metadata: &Value) -> Value {
    json!({
        "type": "uploaded_file",
        "role": "image",
        "id": metadata["id"],
        "fileName": metadata["fileName"],
        "mimeType": metadata["mimeType"],
        "size": metadata["size"],
        "path": metadata["path"],
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn attachment_text_matches_paseo_rendering() {
        assert_eq!(
            render_as_text(&json!({
                "type": "uploaded_file", "id": "upload_1", "fileName": "report.pdf",
                "mimeType": "application/pdf", "size": 512, "path": "/srv/uploads/report.pdf",
            })),
            Some(
                "Uploaded file: report.pdf\nPath: /srv/uploads/report.pdf\nMIME: application/pdf\nSize: 512 bytes"
                    .into()
            )
        );
        assert_eq!(
            render_as_text(&json!({
                "type": "forge_change_request", "mimeType": "application/paseo-forge-change-request",
                "forge": "github", "number": 123, "title": "Fix worktree naming",
                "url": "https://github.com/getpaseo/paseo/pull/123",
                "baseRefName": "main", "headRefName": "fix/worktree-naming",
            })),
            Some(
                "GitHub PR #123: Fix worktree naming\nhttps://github.com/getpaseo/paseo/pull/123\nBase: main\nHead: fix/worktree-naming"
                    .into()
            )
        );
        assert_eq!(
            render_as_text(&json!({
                "type": "github_issue", "mimeType": "application/github-issue",
                "number": 55, "title": "Improve startup error details",
                "url": "https://github.com/getpaseo/paseo/issues/55",
            })),
            Some(
                "GitHub Issue #55: Improve startup error details\nhttps://github.com/getpaseo/paseo/issues/55"
                    .into()
            )
        );
        assert_eq!(
            render_as_text(&json!({"type": "text", "mimeType": "text/plain", "text": "hello"})),
            Some("hello".into())
        );
        assert_eq!(
            render_as_text(&json!({
                "type": "review", "mimeType": "application/paseo-review",
                "cwd": "/repo", "mode": "uncommitted", "baseRef": null,
                "comments": [{
                    "filePath": "a.rs", "side": "new", "lineNumber": 4, "body": "note",
                    "context": {
                        "hunkHeader": "@@ -1,2 +1,2 @@",
                        "targetLine": {"oldLineNumber": 3, "newLineNumber": 4, "type": "add", "content": "x"},
                        "lines": [
                            {"oldLineNumber": 3, "newLineNumber": 4, "type": "add", "content": "x"},
                            {"oldLineNumber": null, "newLineNumber": null, "type": "context", "content": "y"},
                        ],
                    },
                }],
            })),
            Some(
                "Paseo review attachment (uncommitted)\nCWD: /repo\n\nComment 1: a.rs:new:4\nnote\n@@ -1,2 +1,2 @@\n>  3  4 +x\n   -  -  y"
                    .into()
            )
        );
    }

    #[test]
    fn chat_history_attachments_render_before_the_prompt_and_others_after() {
        let attachments = normalize(Some(&[
            json!({"type": "text", "mimeType": "text/plain", "contextKind": "chat_history",
                   "text": "<chat-history-summary>old</chat-history-summary>"}),
            json!({"type": "text", "mimeType": "text/plain", "text": "appendix"}),
            json!({"type": "unknown", "text": "dropped"}),
        ]));
        assert_eq!(attachments.len(), 2);
        let rendered = render_attachments(&attachments);
        assert_eq!(
            rendered.before,
            vec!["<chat-history-summary>old</chat-history-summary>".to_string()]
        );
        assert_eq!(rendered.after, vec!["appendix".to_string()]);
        assert_eq!(rendered.non_image.len(), 2);
    }
}
