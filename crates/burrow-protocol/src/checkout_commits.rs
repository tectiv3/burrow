//! Checkout commit history on the wire: the commit graph, one commit's
//! detail, and one file's diff from a commit.

use serde::{Deserialize, Serialize};
use serde_json::Value;

pub const GRAPH_REQUEST: &str = "checkout.commits.graph.request";
pub const GRAPH_RESPONSE: &str = "checkout.commits.graph.response";
pub const GET_REQUEST: &str = "checkout.commits.get.request";
pub const GET_RESPONSE: &str = "checkout.commits.get.response";
pub const FILE_DIFF_REQUEST: &str = "checkout.commits.file_diff.request";
pub const FILE_DIFF_RESPONSE: &str = "checkout.commits.file_diff.response";

/// Every inbound request kind this module models.
pub const REQUEST_KINDS: &[&str] = &[GRAPH_REQUEST, GET_REQUEST, FILE_DIFF_REQUEST];

/// `CommitShaSchema`: a full lowercase SHA-1 or SHA-256 commit id.
pub fn is_commit_sha(value: &str) -> bool {
    (40..=64).contains(&value.len())
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum CommitGraphScope {
    Local,
    Current,
    All,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(try_from = "RawCommitGraphRequest")]
pub struct CheckoutCommitsGraphRequest {
    pub request_id: String,
    pub cwd: String,
    pub scope: CommitGraphScope,
    pub expanded: Vec<String>,
    pub limit: u32,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawCommitGraphRequest {
    request_id: String,
    cwd: String,
    scope: CommitGraphScope,
    expanded: Vec<String>,
    limit: u32,
}

impl TryFrom<RawCommitGraphRequest> for CheckoutCommitsGraphRequest {
    type Error = String;

    fn try_from(raw: RawCommitGraphRequest) -> Result<Self, Self::Error> {
        if !(1..=3000).contains(&raw.limit) {
            return Err("commit graph limit must be between 1 and 3000".into());
        }
        if let Some(bad) = raw.expanded.iter().find(|sha| !is_commit_sha(sha)) {
            return Err(format!("not a commit sha: {bad}"));
        }
        Ok(Self {
            request_id: raw.request_id,
            cwd: raw.cwd,
            scope: raw.scope,
            expanded: raw.expanded,
            limit: raw.limit,
        })
    }
}

impl Serialize for CheckoutCommitsGraphRequest {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeStruct;
        let mut out = serializer.serialize_struct("CheckoutCommitsGraphRequest", 5)?;
        out.serialize_field("requestId", &self.request_id)?;
        out.serialize_field("cwd", &self.cwd)?;
        out.serialize_field("scope", &self.scope)?;
        out.serialize_field("expanded", &self.expanded)?;
        out.serialize_field("limit", &self.limit)?;
        out.end()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(try_from = "RawCommitGetRequest")]
pub struct CheckoutCommitsGetRequest {
    pub request_id: String,
    pub cwd: String,
    pub sha: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawCommitGetRequest {
    request_id: String,
    cwd: String,
    sha: String,
}

impl TryFrom<RawCommitGetRequest> for CheckoutCommitsGetRequest {
    type Error = String;

    fn try_from(raw: RawCommitGetRequest) -> Result<Self, Self::Error> {
        if !is_commit_sha(&raw.sha) {
            return Err(format!("not a commit sha: {}", raw.sha));
        }
        Ok(Self {
            request_id: raw.request_id,
            cwd: raw.cwd,
            sha: raw.sha,
        })
    }
}

impl Serialize for CheckoutCommitsGetRequest {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeStruct;
        let mut out = serializer.serialize_struct("CheckoutCommitsGetRequest", 3)?;
        out.serialize_field("requestId", &self.request_id)?;
        out.serialize_field("cwd", &self.cwd)?;
        out.serialize_field("sha", &self.sha)?;
        out.end()
    }
}

/// `checkout.commits.file_diff.request`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CheckoutCommitsFileDiffRequest {
    pub request_id: String,
    pub cwd: String,
    pub sha: String,
    pub path: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum CommitGraphRefKind {
    Branch,
    Remote,
    Tag,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CommitGraphRef {
    pub name: String,
    pub kind: CommitGraphRefKind,
    pub is_current: bool,
    pub worktree_path: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CommitGraphCommit {
    pub sha: String,
    pub short_sha: String,
    pub parents: Vec<String>,
    pub subject: String,
    pub has_body: bool,
    pub author_name: String,
    pub author_date: String,
    pub is_on_remote: bool,
    pub is_on_origin: bool,
    pub refs: Vec<CommitGraphRef>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum CommitFileStatus {
    Added,
    Modified,
    Deleted,
    Renamed,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CommitFile {
    pub path: String,
    pub additions: u64,
    pub deletions: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status: Option<CommitFileStatus>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum CheckoutErrorCode {
    NotGitRepo,
    NotAllowed,
    MergeConflict,
    Unknown,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CheckoutError {
    pub code: CheckoutErrorCode,
    pub message: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output: Option<String>,
}

/// `checkout.commits.graph.response` payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CheckoutCommitsGraphResponse {
    pub request_id: String,
    pub cwd: String,
    pub head_sha: Option<String>,
    pub commits: Vec<CommitGraphCommit>,
    pub has_more: bool,
    pub error: Option<CheckoutError>,
}

/// `checkout.commits.get.response` payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CheckoutCommitsGetResponse {
    pub request_id: String,
    pub cwd: String,
    pub sha: String,
    pub short_sha: String,
    pub parents: Vec<String>,
    pub subject: String,
    pub body: String,
    pub author_name: String,
    pub author_date: String,
    pub files: Vec<CommitFile>,
    pub error: Option<CheckoutError>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HighlightToken {
    pub text: String,
    pub style: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum DiffLineType {
    Add,
    Remove,
    Context,
    Header,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiffLine {
    #[serde(rename = "type")]
    pub kind: DiffLineType,
    pub content: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tokens: Option<Vec<HighlightToken>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiffHunk {
    pub old_start: u64,
    pub old_count: u64,
    pub new_start: u64,
    pub new_count: u64,
    pub lines: Vec<DiffLine>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ParsedDiffFileStatus {
    Ok,
    TooLarge,
    Binary,
}

/// `ParsedDiffFileSchema`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ParsedDiffFile {
    pub path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub old_path: Option<String>,
    pub is_new: bool,
    pub is_deleted: bool,
    pub additions: u64,
    pub deletions: u64,
    pub hunks: Vec<DiffHunk>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status: Option<ParsedDiffFileStatus>,
}

/// `checkout.commits.file_diff.response` payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CheckoutCommitsFileDiffResponse {
    pub request_id: String,
    pub cwd: String,
    pub sha: String,
    pub path: String,
    pub file: Option<ParsedDiffFile>,
    pub error: Option<CheckoutError>,
}

/// A JSON value typed as the diff file a file-diff response carries, kept
/// for callers that already hold one from the diff parser.
pub type DiffFileValue = Value;

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const SHA: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

    #[test]
    fn requests_validate_their_wire_constraints() {
        let request: CheckoutCommitsGraphRequest = serde_json::from_value(json!({
            "type": GRAPH_REQUEST, "cwd": "/tmp/repo", "scope": "local",
            "expanded": [SHA], "limit": 300, "requestId": "r1",
        }))
        .unwrap();
        assert_eq!(request.scope, CommitGraphScope::Local);
        assert_eq!(request.limit, 300);
        assert_eq!(
            serde_json::from_value::<CheckoutCommitsGraphRequest>(json!({
                "requestId": "r1", "cwd": "/tmp/repo", "scope": "remote",
                "expanded": [], "limit": 1,
            }))
            .is_err(),
            true
        );
        for bad in [
            json!({"limit": 0}),
            json!({"limit": 3001}),
            json!({"limit": 1.5}),
            json!({"expanded": ["--all"]}),
        ] {
            let mut wire = json!({
                "type": GRAPH_REQUEST, "cwd": "/tmp/repo", "scope": "all",
                "expanded": [SHA], "limit": 300, "requestId": "r1",
            });
            for (key, value) in bad.as_object().unwrap() {
                wire[key] = value.clone();
            }
            assert!(
                serde_json::from_value::<CheckoutCommitsGraphRequest>(wire).is_err(),
                "{bad}"
            );
        }

        let get: CheckoutCommitsGetRequest = serde_json::from_value(json!({
            "type": GET_REQUEST, "cwd": "/tmp/repo", "sha": SHA, "requestId": "r2",
        }))
        .unwrap();
        assert_eq!(get.sha, SHA);
        for sha in [
            "HEAD",
            &"a".repeat(39),
            &"a".repeat(65),
            &"A".repeat(40),
            &format!("{SHA}\n"),
        ] {
            assert!(
                serde_json::from_value::<CheckoutCommitsGetRequest>(json!({
                    "requestId": "r", "cwd": "/tmp/repo", "sha": sha,
                }))
                .is_err(),
                "{sha:?}"
            );
        }
        let long: CheckoutCommitsGetRequest = serde_json::from_value(json!({
            "requestId": "r", "cwd": "/tmp/repo", "sha": "a".repeat(64),
        }))
        .unwrap();
        assert_eq!(long.sha.len(), 64);

        let file_diff: CheckoutCommitsFileDiffRequest = serde_json::from_value(json!({
            "type": FILE_DIFF_REQUEST, "cwd": "/tmp/repo", "sha": "not-a-sha",
            "path": "src/a.ts", "requestId": "r3",
        }))
        .unwrap();
        assert_eq!(file_diff.path, "src/a.ts");
    }

    #[test]
    fn graph_and_get_responses_serialize_nulls_and_enums() {
        let response = CheckoutCommitsGraphResponse {
            request_id: "r1".into(),
            cwd: "/tmp/repo".into(),
            head_sha: Some(SHA.into()),
            commits: vec![CommitGraphCommit {
                sha: SHA.into(),
                short_sha: "aaaaaaa".into(),
                parents: vec!["b".repeat(40)],
                subject: "Add feature".into(),
                has_body: false,
                author_name: "Ada".into(),
                author_date: "2026-06-13T10:00:00Z".into(),
                is_on_remote: true,
                is_on_origin: false,
                refs: vec![
                    CommitGraphRef {
                        name: "main".into(),
                        kind: CommitGraphRefKind::Branch,
                        is_current: true,
                        worktree_path: None,
                    },
                    CommitGraphRef {
                        name: "topic".into(),
                        kind: CommitGraphRefKind::Branch,
                        is_current: false,
                        worktree_path: Some("/tmp/topic".into()),
                    },
                    CommitGraphRef {
                        name: "origin/main".into(),
                        kind: CommitGraphRefKind::Remote,
                        is_current: false,
                        worktree_path: None,
                    },
                    CommitGraphRef {
                        name: "v1".into(),
                        kind: CommitGraphRefKind::Tag,
                        is_current: false,
                        worktree_path: None,
                    },
                ],
            }],
            has_more: true,
            error: None,
        };
        let wire = serde_json::to_value(&response).unwrap();
        assert_eq!(wire["headSha"], SHA);
        assert_eq!(
            wire["commits"][0]["refs"][0],
            json!({
                "name": "main", "kind": "branch", "isCurrent": true, "worktreePath": null,
            })
        );
        assert_eq!(wire["commits"][0]["refs"][1]["worktreePath"], "/tmp/topic");
        assert!(wire["error"].is_null());
        assert_eq!(
            serde_json::from_value::<CheckoutCommitsGraphResponse>(wire).unwrap(),
            response
        );

        let empty: CheckoutCommitsGraphResponse = serde_json::from_value(json!({
            "requestId": "r2", "cwd": "/tmp/repo", "headSha": null,
            "commits": [], "hasMore": false,
            "error": {"code": "NOT_GIT_REPO", "message": "not a repo"},
        }))
        .unwrap();
        assert_eq!(empty.head_sha, None);
        assert_eq!(
            empty.error.as_ref().unwrap().code,
            CheckoutErrorCode::NotGitRepo
        );
        assert_eq!(
            serde_json::to_value(&empty).unwrap()["error"],
            json!({"code": "NOT_GIT_REPO", "message": "not a repo"})
        );

        let get: CheckoutCommitsGetResponse = serde_json::from_value(json!({
            "requestId": "r3", "cwd": "/tmp/repo", "sha": SHA, "shortSha": "aaaaaaa",
            "parents": ["b".repeat(40), "c".repeat(40)], "subject": "Merge feature",
            "body": "Why it was merged.", "authorName": "Ada",
            "authorDate": "2026-06-13T10:00:00Z",
            "files": [{"path": "src/a.ts", "additions": 10, "deletions": 2,
                       "status": "modified"}],
            "error": null,
        }))
        .unwrap();
        assert_eq!(get.files[0].status, Some(CommitFileStatus::Modified));
        let wire = serde_json::to_value(&get).unwrap();
        assert!(wire["error"].is_null());
        assert_eq!(
            serde_json::from_value::<CheckoutCommitsGetResponse>(wire).unwrap(),
            get
        );
        let no_status: CommitFile = serde_json::from_value(json!({
            "path": "src/c.ts", "additions": 1, "deletions": 1,
        }))
        .unwrap();
        let wire = serde_json::to_value(no_status).unwrap();
        assert!(!wire.as_object().unwrap().contains_key("status"));
    }

    #[test]
    fn file_diff_response_serializes_a_parsed_file_or_null() {
        let response = CheckoutCommitsFileDiffResponse {
            request_id: "r1".into(),
            cwd: "/tmp/repo".into(),
            sha: SHA.into(),
            path: "src/a.ts".into(),
            file: Some(ParsedDiffFile {
                path: "src/a.ts".into(),
                old_path: None,
                is_new: false,
                is_deleted: false,
                additions: 2,
                deletions: 1,
                hunks: vec![DiffHunk {
                    old_start: 1,
                    old_count: 2,
                    new_start: 1,
                    new_count: 3,
                    lines: vec![
                        DiffLine {
                            kind: DiffLineType::Header,
                            content: "@@ -1,2 +1,3 @@".into(),
                            tokens: None,
                        },
                        DiffLine {
                            kind: DiffLineType::Context,
                            content: "first".into(),
                            tokens: Some(vec![HighlightToken {
                                text: "first".into(),
                                style: None,
                            }]),
                        },
                        DiffLine {
                            kind: DiffLineType::Remove,
                            content: "old".into(),
                            tokens: None,
                        },
                        DiffLine {
                            kind: DiffLineType::Add,
                            content: "new".into(),
                            tokens: None,
                        },
                    ],
                }],
                status: Some(ParsedDiffFileStatus::Ok),
            }),
            error: None,
        };
        let wire = serde_json::to_value(&response).unwrap();
        assert_eq!(wire["file"]["hunks"][0]["lines"][0]["type"], "header");
        assert_eq!(
            wire["file"]["hunks"][0]["lines"][1]["tokens"][0]["style"],
            json!(null)
        );
        assert_eq!(wire["file"]["status"], "ok");
        assert_eq!(
            serde_json::from_value::<CheckoutCommitsFileDiffResponse>(wire).unwrap(),
            response
        );

        let missing = CheckoutCommitsFileDiffResponse {
            request_id: "r2".into(),
            cwd: "/tmp/repo".into(),
            sha: SHA.into(),
            path: "src/missing.ts".into(),
            file: None,
            error: None,
        };
        let wire = serde_json::to_value(&missing).unwrap();
        assert!(wire["file"].is_null());
        assert!(wire["error"].is_null());
        assert_eq!(
            serde_json::from_value::<CheckoutCommitsFileDiffResponse>(wire).unwrap(),
            missing
        );
        let error = CheckoutCommitsFileDiffResponse {
            request_id: "r3".into(),
            cwd: "/tmp/repo".into(),
            sha: SHA.into(),
            path: "src/a.ts".into(),
            file: None,
            error: Some(CheckoutError {
                code: CheckoutErrorCode::Unknown,
                message: "boom".into(),
                output: Some("stderr".into()),
            }),
        };
        assert_eq!(
            serde_json::to_value(&error).unwrap()["error"],
            json!({"code": "UNKNOWN", "message": "boom", "output": "stderr"})
        );
    }
}
