//! `checkout.commits.graph`, `checkout.commits.get` and
//! `checkout.commits.file_diff`: Paseo 0.21.6's commit explorer.
//!
//! The graph folds merges to their first parent unless the client names the
//! merge in `expanded`; only visible rows count toward `limit`. Git runs
//! read-only (`GIT_OPTIONAL_LOCKS=0`) and each request keeps its git calls
//! bounded: HEAD, refs and remotes are read once, and `rev-list` is skipped
//! when there is nothing to compare.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock};
use std::time::{Duration, Instant};

use tokio::sync::Semaphore;

use burrow_protocol::envelope::session;
use serde::Deserialize;
use serde_json::{Value, json};

use crate::agent_requests::Late;
use crate::checkout_diff::{self, Hunk};
use crate::{git, worktrees};

const READ_ONLY: &[(&str, &str)] = &[("GIT_OPTIONAL_LOCKS", "0"), ("LC_ALL", "C")];
const OUTPUT_MAX: usize = 20 * 1024 * 1024;
/// Commit messages cannot contain NUL, so NUL-separated fields are safe.
const FIELD: char = '\0';
const RECORD: char = '\x1e';
const REF_FORMAT: &str = "%(refname)%00%(objectname)%00%(*objectname)%00%(objecttype)%00%(*objecttype)%00%(upstream)%00%(upstream:remoteref)%00%(worktreepath)%00%(HEAD)%00%(symref)%00";
const REF_FIELDS: usize = 10;
const COMMIT_FORMAT: &str = "%H%x00%h%x00%P%x00%an%x00%aI%x00%s%x00%b";
const COMMIT_FIELDS: usize = 7;
const LOG_FORMAT: &str = "%x1e%H%x00%h%x00%an%x00%aI%x00%s";

pub const KINDS: &[&str] = &[
    "checkout.commits.graph.request",
    "checkout.commits.get.request",
    "checkout.commits.file_diff.request",
];

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
enum Scope {
    Local,
    Current,
    All,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct GraphRequest {
    request_id: String,
    cwd: String,
    scope: Scope,
    expanded: Vec<String>,
    limit: u64,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct GetRequest {
    request_id: String,
    cwd: String,
    sha: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct FileDiffRequest {
    request_id: String,
    cwd: String,
    sha: String,
    path: String,
}

fn is_commit_sha(sha: &str) -> bool {
    (40..=64).contains(&sha.len()) && sha.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

#[derive(Debug)]
struct CommitError {
    code: &'static str,
    message: String,
}

impl CommitError {
    fn not_git(cwd: &Path) -> Self {
        Self {
            code: "NOT_GIT_REPO".into(),
            message: format!("Not a git repository: {}", cwd.display()),
        }
    }

    fn other(message: impl Into<String>) -> Self {
        Self {
            code: "UNKNOWN",
            message: message.into(),
        }
    }

    fn json(&self) -> Value {
        json!({"code": self.code, "message": self.message})
    }
}

/// Runs git, returning its output when the exit code is accepted.
fn git_output(
    cwd: &Path,
    args: &[&str],
    input: Option<&str>,
    accept: &[i32],
) -> Result<git::Output, CommitError> {
    let output = git::run_with_input(
        cwd,
        args,
        READ_ONLY,
        git::DEFAULT_TIMEOUT,
        Some(OUTPUT_MAX),
        input,
    )
    .map_err(CommitError::other)?;
    let code = output.code.unwrap_or(-1);
    if !accept.contains(&code) {
        let stderr = output.stderr.trim();
        let message = if stderr.is_empty() {
            format!("git {} failed", args.join(" "))
        } else {
            stderr.to_string()
        };
        return Err(CommitError::other(message));
    }
    Ok(output)
}

fn read_git(
    cwd: &Path,
    args: &[&str],
    input: Option<&str>,
    accept: &[i32],
) -> Result<String, CommitError> {
    let output = git_output(cwd, args, input, accept)?;
    if output.truncated {
        return Err(CommitError::other("Git output exceeded the limit"));
    }
    Ok(output.stdout)
}

fn require_git_repo(cwd: &Path) -> Result<(), CommitError> {
    match git::run(
        cwd,
        &["rev-parse", "--git-dir"],
        READ_ONLY,
        git::DEFAULT_TIMEOUT,
    ) {
        Ok(output) if output.ok() => Ok(()),
        _ => Err(CommitError::not_git(cwd)),
    }
}

fn require_git_worktree_root(cwd: &Path) -> Result<PathBuf, CommitError> {
    let output = git::run(
        cwd,
        &["rev-parse", "--show-toplevel"],
        READ_ONLY,
        git::DEFAULT_TIMEOUT,
    );
    match output {
        Ok(output) if output.ok() && !output.stdout.trim().is_empty() => {
            Ok(PathBuf::from(git::native(output.stdout.trim())))
        }
        _ => Err(CommitError::not_git(cwd)),
    }
}

fn resolve_commit_sha(cwd: &Path, revision: &str) -> Result<Option<String>, CommitError> {
    let candidate = format!("{revision}^{{commit}}");
    let output = git_output(
        cwd,
        &["rev-parse", "--verify", "--quiet", &candidate],
        None,
        &[0, 1],
    )?;
    if output.code != Some(0) {
        return Ok(None);
    }
    let sha = output.stdout.trim();
    Ok((!sha.is_empty()).then(|| sha.to_string()))
}

struct ListedRef {
    full_name: String,
    commit_sha: String,
    upstream: String,
    kind: &'static str,
    name: String,
    is_current: bool,
    worktree_path: Option<String>,
}

struct RefsSnapshot {
    refs: HashSet<String>,
    upstreams: HashMap<String, String>,
    remote_heads: HashMap<String, String>,
    remotes: Vec<String>,
}

struct RefListing {
    listed: Vec<ListedRef>,
    snapshot: RefsSnapshot,
}

impl ListedRef {
    fn wire(&self) -> Value {
        json!({
            "name": self.name,
            "kind": self.kind,
            "isCurrent": self.is_current,
            "worktreePath": if self.is_current { Value::Null } else { self.worktree_path.clone().map_or(Value::Null, Value::from) },
        })
    }
}

fn is_remote_head(full_name: &str) -> bool {
    full_name
        .strip_prefix("refs/remotes/")
        .and_then(|rest| rest.split_once('/'))
        .is_some_and(|(_, tail)| tail == "HEAD")
}

fn list_refs(cwd: &Path, remotes: &[String]) -> Result<RefListing, CommitError> {
    let output = read_git(
        cwd,
        &[
            "for-each-ref",
            &format!("--format={REF_FORMAT}"),
            "refs/heads/",
            "refs/remotes/",
            "refs/tags/",
        ],
        None,
        &[0],
    )?;
    let fields: Vec<&str> = output.split(FIELD).collect();
    let mut refs = Vec::new();
    let mut snapshot = RefsSnapshot {
        refs: HashSet::new(),
        upstreams: HashMap::new(),
        remote_heads: HashMap::new(),
        remotes: remotes.to_vec(),
    };
    for record in fields.chunks_exact(REF_FIELDS) {
        let [
            raw_name,
            object_sha,
            peeled_sha,
            object_type,
            peeled_type,
            upstream,
            upstream_remoteref,
            worktree_path,
            head_marker,
            symref,
        ] = record
        else {
            continue;
        };
        let full_name = raw_name.trim_start();
        let (kind, prefix) = if full_name.starts_with("refs/heads/") {
            ("branch", "refs/heads/")
        } else if full_name.starts_with("refs/remotes/") {
            ("remote", "refs/remotes/")
        } else if full_name.starts_with("refs/tags/") {
            ("tag", "refs/tags/")
        } else {
            continue;
        };
        if kind == "branch" || kind == "remote" {
            snapshot.refs.insert(full_name.to_string());
        }
        if kind == "branch"
            && !upstream.trim().is_empty()
            && upstream_remoteref.trim() == full_name
            && upstream.starts_with("refs/remotes/")
        {
            snapshot
                .upstreams
                .insert(full_name.to_string(), upstream.trim().to_string());
        }
        if kind == "remote" && full_name.ends_with("/HEAD") && !symref.trim().is_empty() {
            let remote = full_name
                .strip_prefix("refs/remotes/")
                .and_then(|rest| rest.strip_suffix("/HEAD"))
                .unwrap_or_default();
            if !remote.is_empty() && snapshot.refs.contains(symref.trim()) {
                snapshot
                    .remote_heads
                    .insert(remote.to_string(), symref.trim().to_string());
            }
        }
        if is_remote_head(full_name) {
            continue;
        }
        // A tag to a tree or blob cannot be walked as a commit.
        let commit_sha = if *peeled_type == "commit" {
            *peeled_sha
        } else if *object_type == "commit" {
            *object_sha
        } else {
            continue;
        };
        if commit_sha.is_empty() {
            continue;
        }
        let is_current = *head_marker == "*";
        let worktree_path = if is_current {
            None
        } else {
            let path = worktree_path.trim();
            (!path.is_empty()).then(|| path.to_string())
        };
        refs.push(ListedRef {
            full_name: full_name.to_string(),
            commit_sha: commit_sha.to_string(),
            upstream: upstream.trim().to_string(),
            kind,
            name: full_name[prefix.len()..].to_string(),
            is_current,
            worktree_path,
        });
    }
    Ok(RefListing {
        listed: refs,
        snapshot,
    })
}

fn configured_remotes(cwd: &Path) -> Vec<String> {
    let mut remotes: Vec<String> = git::read(cwd, &["remote"])
        .unwrap_or_default()
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .map(str::to_string)
        .collect();
    remotes.sort_by(|left, right| right.len().cmp(&left.len()).then_with(|| left.cmp(right)));
    remotes
}

fn current_branch(cwd: &Path) -> Option<String> {
    git::read(cwd, &["symbolic-ref", "--short", "-q", "HEAD"])
}

fn branch_name_from_ref(reference: &str) -> String {
    worktrees::branch_name_from_ref(reference)
}

fn is_qualified_branch_ref(reference: &str) -> bool {
    reference.starts_with("refs/heads/") || reference.starts_with("refs/remotes/")
}

fn is_exact_commit_base_ref(reference: &str) -> bool {
    reference.starts_with("refs/tags/")
        || ((40..=64).contains(&reference.len())
            && reference.bytes().all(|b| b.is_ascii_hexdigit()))
}

fn tracked_base_ref<'a>(snapshot: &'a RefsSnapshot, branch: &str) -> Option<&'a String> {
    let local = format!("refs/heads/{branch}");
    snapshot
        .upstreams
        .get(&local)
        .filter(|reference| snapshot.refs.contains(*reference))
}

fn remote_for_branch(snapshot: &RefsSnapshot, branch: &str) -> Option<String> {
    let origin = format!("refs/remotes/origin/{branch}");
    if snapshot.refs.contains(&origin) {
        return Some(origin);
    }
    let matches: Vec<String> = snapshot
        .remotes
        .iter()
        .map(|remote| format!("refs/remotes/{remote}/{branch}"))
        .filter(|reference| snapshot.refs.contains(reference))
        .collect();
    (matches.len() == 1).then(|| matches[0].clone())
}

fn resolve_unmatched_bare_base_ref(
    cwd: &Path,
    base: &str,
    snapshot: &RefsSnapshot,
) -> Result<String, String> {
    let base = base.trim();
    if base.is_empty()
        || base == "HEAD"
        || base.ends_with("/HEAD")
        || base.contains("..")
        || base.contains("@{")
    {
        return Err(format!("Base branch not found: {base}"));
    }
    if base.starts_with("refs/tags/") {
        return resolve_commit_sha(cwd, base)
            .ok()
            .flatten()
            .map(|_| base.to_string())
            .ok_or_else(|| format!("Base branch not found: {base}"));
    }
    if base.starts_with("refs/heads/") || base.starts_with("refs/remotes/") {
        return snapshot
            .refs
            .contains(base)
            .then(|| base.to_string())
            .ok_or_else(|| format!("Base branch not found: {base}"));
    }
    if base.starts_with("refs/") {
        return Err(format!("Base branch not found: {base}"));
    }
    if snapshot.remotes.iter().any(|remote| {
        base.starts_with(&format!("{remote}/"))
            && snapshot.refs.contains(&format!("refs/remotes/{base}"))
    }) {
        return Ok(format!("refs/remotes/{base}"));
    }
    if let Some(tracked) = tracked_base_ref(snapshot, base) {
        return Ok(tracked.clone());
    }
    if let Some(remote_ref) = remote_for_branch(snapshot, base) {
        return Ok(remote_ref);
    }
    let local = format!("refs/heads/{base}");
    if snapshot.refs.contains(&local) {
        return Ok(local);
    }
    let tag = format!("refs/tags/{base}");
    if resolve_commit_sha(cwd, &tag).ok().flatten().is_some() {
        return Ok(tag);
    }
    if (4..=64).contains(&base.len()) && base.bytes().all(|b| b.is_ascii_hexdigit()) {
        if resolve_commit_sha(cwd, base).ok().flatten().is_some() {
            return Ok(base.to_string());
        }
    }
    Err(format!("Base branch not found: {base}"))
}

fn resolve_most_ahead_base_ref(
    cwd: &Path,
    base_ref: &str,
    snapshot: &RefsSnapshot,
) -> Result<String, String> {
    let base_ref = base_ref.trim();
    if is_exact_commit_base_ref(base_ref) {
        return resolve_commit_sha(cwd, base_ref)
            .ok()
            .flatten()
            .map(|_| base_ref.to_string())
            .ok_or_else(|| format!("Base branch not found: {base_ref}"));
    }
    if is_qualified_branch_ref(base_ref) {
        if snapshot.refs.contains(base_ref) {
            return Ok(base_ref.to_string());
        }
        return Err(format!("Base branch not found: {base_ref}"));
    }
    let name = branch_name_from_ref(base_ref);
    let local = format!("refs/heads/{name}");
    let origin = format!("refs/remotes/origin/{name}");
    let has_local = snapshot.refs.contains(&local);
    let has_origin = snapshot.refs.contains(&origin);
    if let Some(tracked) = tracked_base_ref(snapshot, &name)
        && tracked != &origin
    {
        return Ok(tracked.clone());
    }
    if !has_local && !has_origin {
        return resolve_unmatched_bare_base_ref(cwd, base_ref, snapshot);
    }
    if !has_origin {
        return Ok(local);
    }
    if !has_local {
        return Ok(origin);
    }
    let output = git::run(
        cwd,
        &[
            "rev-list",
            "--left-right",
            "--count",
            &format!("{local}...{origin}"),
        ],
        READ_ONLY,
        git::DEFAULT_TIMEOUT,
    )
    .map_err(|err| err.to_string())?;
    if !output.ok() {
        return Err(output.stderr.trim().to_string());
    }
    let mut counts = output.stdout.split_whitespace();
    let local_only = counts
        .next()
        .and_then(|n| n.parse::<u64>().ok())
        .unwrap_or(0);
    let origin_only = counts
        .next()
        .and_then(|n| n.parse::<u64>().ok())
        .unwrap_or(0);
    Ok(if origin_only > local_only {
        origin
    } else {
        local
    })
}

fn try_resolve_commit_base(
    cwd: &Path,
    base_ref: Option<&str>,
    current: Option<&str>,
    snapshot: &RefsSnapshot,
) -> Result<Option<String>, String> {
    let Some(base_ref) = base_ref.map(str::trim).filter(|base| !base.is_empty()) else {
        return Ok(None);
    };
    let normalized = branch_name_from_ref(base_ref);
    if normalized.is_empty() {
        return Ok(None);
    }
    if !is_qualified_branch_ref(base_ref) && current == Some(normalized.as_str()) {
        return Ok(None);
    }
    match resolve_most_ahead_base_ref(cwd, base_ref, snapshot) {
        Ok(selected) => Ok(Some(selected)),
        Err(_) if is_qualified_branch_ref(base_ref) => {
            Err(format!("Base branch not found: {base_ref}"))
        }
        Err(_) => Ok(None),
    }
}

const CONVENTIONAL_DEFAULT_BRANCHES: &[&str] = &["main", "master", "trunk", "develop"];

fn branch_of_qualified_ref(
    snapshot: &RefsSnapshot,
    reference: &str,
) -> Option<(Option<String>, String)> {
    if let Some(branch) = reference.strip_prefix("refs/heads/") {
        return Some((None, branch.to_string()));
    }
    let rest = reference.strip_prefix("refs/remotes/")?;
    let remote = snapshot
        .remotes
        .iter()
        .find(|remote| rest.starts_with(&format!("{remote}/")))?;
    Some((Some(remote.clone()), rest[remote.len() + 1..].to_string()))
}

fn default_branch_name(snapshot: &RefsSnapshot, exact: &str) -> String {
    branch_of_qualified_ref(snapshot, exact)
        .map(|(_, branch)| branch)
        .unwrap_or_else(|| branch_name_from_ref(exact))
}

fn default_ref(cwd: &Path, snapshot: &RefsSnapshot, current: Option<&str>) -> Option<String> {
    if let Some(origin) = snapshot.remote_heads.get("origin") {
        let branch = origin
            .strip_prefix("refs/remotes/origin/")
            .map(str::to_string)
            .unwrap_or_else(|| branch_name_from_ref(origin));
        return Some(
            tracked_base_ref(snapshot, &branch)
                .cloned()
                .unwrap_or_else(|| origin.clone()),
        );
    }
    if snapshot.remote_heads.len() == 1 {
        return snapshot.remote_heads.values().next().cloned();
    }
    if snapshot.remote_heads.len() > 1 {
        let current = current.map(str::to_string).or_else(|| current_branch(cwd));
        let mut preferred: HashSet<String> = HashSet::new();
        let candidates: Vec<String> = CONVENTIONAL_DEFAULT_BRANCHES
            .iter()
            .map(|branch| (*branch).to_string())
            .chain(current)
            .collect();
        for branch in candidates {
            if let Some(tracked) = tracked_base_ref(snapshot, &branch) {
                if let Some((_, target)) = snapshot
                    .remote_heads
                    .iter()
                    .find(|(remote, _)| tracked.starts_with(&format!("refs/remotes/{remote}/")))
                {
                    preferred.insert(target.clone());
                }
            }
        }
        if preferred.len() == 1 {
            return preferred.into_iter().next();
        }
        if let Some(upstream) = snapshot.remote_heads.get("upstream") {
            return Some(upstream.clone());
        }
        let mut heads: Vec<(&String, &String)> = snapshot.remote_heads.iter().collect();
        heads.sort_by(|left, right| left.0.cmp(right.0));
        return heads.first().map(|(_, target)| (*target).clone());
    }
    for branch in CONVENTIONAL_DEFAULT_BRANCHES {
        if let Some(reference) = tracked_base_ref(snapshot, branch)
            .cloned()
            .or_else(|| remote_for_branch(snapshot, branch))
        {
            return Some(reference);
        }
    }
    let locals: Vec<&String> = snapshot
        .refs
        .iter()
        .filter(|reference| reference.starts_with("refs/heads/"))
        .collect();
    let conventional_local = CONVENTIONAL_DEFAULT_BRANCHES
        .iter()
        .find(|branch| snapshot.refs.contains(&format!("refs/heads/{branch}")));
    let selected = if let Some(branch) = conventional_local {
        Some(format!("refs/heads/{branch}"))
    } else if locals.len() == 1 {
        Some(locals[0].clone())
    } else {
        let current = current.map(str::to_string).or_else(|| current_branch(cwd));
        current.and_then(|branch| {
            let reference = format!("refs/heads/{branch}");
            snapshot.refs.contains(&reference).then_some(reference)
        })
    };
    selected.map(|reference| {
        let branch = reference.strip_prefix("refs/heads/").unwrap_or(&reference);
        tracked_base_ref(snapshot, branch)
            .cloned()
            .unwrap_or(reference)
    })
}

fn stored_base_ref(cwd: &Path) -> Option<String> {
    let root = git::read(cwd, &["rev-parse", "--show-toplevel"])
        .map(|path| PathBuf::from(git::native(&path)))?;
    let metadata = worktrees::read_metadata(&root)?;
    let base = metadata["baseRef"]
        .as_str()
        .or_else(|| metadata["baseRefName"].as_str())?
        .trim()
        .to_string();
    (!base.is_empty()).then_some(base)
}

fn resolve_base_sha(cwd: &Path, current: Option<&str>, snapshot: &RefsSnapshot) -> Option<String> {
    let stored = stored_base_ref(cwd);
    let default_exact = if stored.is_none() {
        default_ref(cwd, snapshot, current)
    } else {
        None
    };
    let resolved_base_ref = match &stored {
        Some(base) => Some(base.clone()),
        None => default_exact
            .as_deref()
            .map(|reference| default_branch_name(snapshot, reference)),
    };
    let normalized = resolved_base_ref
        .as_deref()
        .map(branch_name_from_ref)
        .filter(|name| !name.is_empty());
    let mut comparison =
        try_resolve_commit_base(cwd, resolved_base_ref.as_deref(), current, snapshot).ok()?;
    if comparison.is_none()
        && normalized
            .as_deref()
            .is_some_and(|name| Some(name) != current)
    {
        let default = default_exact.or_else(|| default_ref(cwd, snapshot, current));
        if let Some(default) = default {
            let name = default_branch_name(snapshot, &default);
            comparison = try_resolve_commit_base(cwd, Some(&name), current, snapshot)
                .ok()
                .flatten();
        }
    }
    resolve_commit_sha(cwd, &comparison?).ok().flatten()
}

fn resolve_tips(
    cwd: &Path,
    scope: Scope,
    head_sha: Option<&str>,
    current: Option<&str>,
    refs: &[ListedRef],
    snapshot: &RefsSnapshot,
) -> Vec<String> {
    let mut tips: Vec<String> = Vec::new();
    let mut seen: HashSet<String> = HashSet::new();
    let mut add = |sha: String| {
        if !sha.is_empty() && seen.insert(sha.clone()) {
            tips.push(sha);
        }
    };
    if let Some(head) = head_sha {
        add(head.to_string());
    }
    match scope {
        Scope::All => {
            for r in refs {
                add(r.commit_sha.clone());
            }
        }
        Scope::Local => {
            let by_name: HashMap<&str, &str> = (refs.iter())
                .map(|r| (r.full_name.as_str(), r.commit_sha.as_str()))
                .collect();
            for r in refs.iter().filter(|r| r.kind == "branch") {
                add(r.commit_sha.clone());
                if let Some(upstream) = by_name.get(r.upstream.as_str()) {
                    add((*upstream).to_string());
                }
            }
            if let Some(base) = resolve_base_sha(cwd, current, snapshot) {
                add(base);
            }
        }
        Scope::Current => {}
    }
    tips
}

#[derive(Clone)]
struct GraphRow {
    sha: String,
    short_sha: String,
    parents: Vec<String>,
    author_name: String,
    author_date: String,
    subject: String,
    has_body: bool,
}

struct CommitLogPage {
    rows: Vec<GraphRow>,
    has_more: bool,
}

struct UnfoldedLog {
    rows: Vec<GraphRow>,
    has_more: bool,
    revisions: Vec<String>,
}

fn read_commit_log(
    cwd: &Path,
    revisions: &[String],
    max_count: usize,
) -> Result<CommitLogPage, CommitError> {
    let mut input = String::new();
    for revision in revisions {
        input.push_str(revision);
        input.push('\n');
    }
    let max = format!("--max-count={}", max_count.saturating_add(1));
    let format = format!("--format={COMMIT_FORMAT}");
    let output = git_output(
        cwd,
        &[
            "log",
            "--first-parent",
            "--topo-order",
            &max,
            "--no-show-signature",
            "-z",
            &format,
            "--stdin",
        ],
        Some(&input),
        &[0],
    )?;
    if output.truncated {
        return Err(CommitError::other(
            "Commit graph exceeded the git output limit",
        ));
    }
    let fields: Vec<&str> = output.stdout.split(FIELD).collect();
    let mut rows = Vec::new();
    for record in fields.chunks_exact(COMMIT_FIELDS) {
        let [
            sha,
            short_sha,
            parents,
            author_name,
            author_date,
            subject,
            body,
        ] = record
        else {
            continue;
        };
        rows.push(GraphRow {
            sha: (*sha).to_string(),
            short_sha: (*short_sha).to_string(),
            parents: parents
                .split(' ')
                .filter(|p| !p.is_empty())
                .map(str::to_string)
                .collect(),
            author_name: (*author_name).to_string(),
            author_date: (*author_date).to_string(),
            subject: (*subject).to_string(),
            has_body: !body.trim().is_empty(),
        });
    }
    let has_more = rows.len() > max_count;
    rows.truncate(max_count);
    Ok(CommitLogPage { rows, has_more })
}

fn drop_unreachable_rows(
    rows: &[GraphRow],
    tips: &[String],
    expanded: &HashSet<String>,
) -> Vec<GraphRow> {
    let by_sha: HashMap<&str, &GraphRow> = rows.iter().map(|row| (row.sha.as_str(), row)).collect();
    let mut reached: HashSet<&str> = HashSet::new();
    let mut pending: Vec<&str> = tips.iter().map(String::as_str).collect();
    while let Some(sha) = pending.pop() {
        let Some(row) = by_sha.get(sha) else {
            continue;
        };
        if !reached.insert(row.sha.as_str()) {
            continue;
        }
        if expanded.contains(&row.sha) {
            for parent in &row.parents {
                pending.push(parent.as_str());
            }
        } else if let Some(parent) = row.parents.first() {
            pending.push(parent.as_str());
        }
    }
    rows.iter()
        .filter(|row| reached.contains(row.sha.as_str()))
        .cloned()
        .collect()
}

fn place_parents_below_children(rows: Vec<GraphRow>) -> Vec<GraphRow> {
    let index_by_sha: HashMap<&str, usize> = rows
        .iter()
        .enumerate()
        .map(|(index, row)| (row.sha.as_str(), index))
        .collect();
    let parent_indexes: Vec<Vec<usize>> = rows
        .iter()
        .map(|row| {
            row.parents
                .iter()
                .filter_map(|parent| index_by_sha.get(parent.as_str()).copied())
                .collect()
        })
        .collect();
    let mut children_left = vec![0usize; rows.len()];
    for parent in parent_indexes.iter().flatten() {
        children_left[*parent] += 1;
    }
    let mut ordered: Vec<Option<GraphRow>> = vec![None; rows.len()];
    let mut order: Vec<usize> = Vec::with_capacity(rows.len());
    for scanned in 0..rows.len() {
        let mut ready: Vec<usize> = Vec::new();
        if children_left[scanned] == 0 {
            ready.push(scanned);
        }
        while let Some(index) = ready.pop() {
            if ordered[index].is_some() {
                continue;
            }
            ordered[index] = Some(rows[index].clone());
            order.push(index);
            for &parent in parent_indexes[index].iter().rev() {
                children_left[parent] = children_left[parent].saturating_sub(1);
                if children_left[parent] == 0 && parent < scanned {
                    ready.push(parent);
                }
            }
        }
    }
    for index in 0..rows.len() {
        if ordered[index].is_none() {
            ordered[index] = Some(rows[index].clone());
            order.push(index);
        }
    }
    order
        .into_iter()
        .filter_map(|index| ordered[index].take())
        .collect()
}

fn read_unfolded_log(
    cwd: &Path,
    tips: &[String],
    expanded: &HashSet<String>,
    limit: usize,
) -> Result<UnfoldedLog, CommitError> {
    let mut revisions: Vec<String> = tips.to_vec();
    let mut revision_set: HashSet<String> = tips.iter().cloned().collect();
    let mut max_count = limit;
    loop {
        let log = read_commit_log(cwd, &revisions, max_count)?;
        let rows = drop_unreachable_rows(&log.rows, tips, expanded);
        let mut new_parents = Vec::new();
        for row in rows.iter().filter(|row| expanded.contains(&row.sha)) {
            for parent in row.parents.iter().skip(1) {
                if !revision_set.contains(parent) && !new_parents.contains(parent) {
                    new_parents.push(parent.clone());
                }
            }
        }
        for parent in &new_parents {
            revision_set.insert(parent.clone());
            revisions.push(parent.clone());
        }
        let is_short_page = rows.len() < limit && log.has_more;
        if new_parents.is_empty() && !is_short_page {
            let visible = rows.len();
            let ordered = place_parents_below_children(rows);
            let has_more = log.has_more || visible > limit;
            let rows = ordered.into_iter().take(limit).collect();
            return Ok(UnfoldedLog {
                rows,
                has_more,
                revisions,
            });
        }
        if new_parents.is_empty() {
            max_count = max_count.saturating_mul(2);
            if max_count == 0 || max_count > 1_000_000 {
                return Err(CommitError::other(
                    "Commit graph exceeded the git output limit",
                ));
            }
        }
    }
}

struct Missing {
    all: bool,
    shas: HashSet<String>,
}

impl Missing {
    fn contains(&self, sha: &str) -> bool {
        self.all || self.shas.contains(sha)
    }
}

fn find_commits_missing_from(
    cwd: &Path,
    revisions: &[String],
    refs: &[ListedRef],
    option: &str,
    ref_prefix: &str,
) -> Result<Missing, CommitError> {
    if !refs.iter().any(|r| r.full_name.starts_with(ref_prefix)) {
        return Ok(Missing {
            all: true,
            shas: HashSet::new(),
        });
    }
    let mut input = String::new();
    for revision in revisions {
        input.push_str(revision);
        input.push('\n');
    }
    let output = read_git(
        cwd,
        &["rev-list", "--stdin", "--not", option],
        Some(&input),
        &[0],
    )?;
    Ok(Missing {
        all: false,
        shas: output
            .lines()
            .map(str::trim)
            .filter(|line| !line.is_empty())
            .map(str::to_string)
            .collect(),
    })
}

fn graph(
    cwd: &Path,
    scope: Scope,
    expanded: &[String],
    limit: usize,
) -> Result<Value, CommitError> {
    require_git_repo(cwd)?;
    let head_sha = resolve_commit_sha(cwd, "HEAD")?;
    let current = current_branch(cwd);
    let remotes = configured_remotes(cwd);
    let has_remote = !remotes.is_empty();
    let listing = list_refs(cwd, &remotes)?;
    let refs = listing.listed;
    let snapshot = listing.snapshot;
    let tips = resolve_tips(
        cwd,
        scope,
        head_sha.as_deref(),
        current.as_deref(),
        &refs,
        &snapshot,
    );
    if tips.is_empty() {
        return Ok(json!({
            "headSha": head_sha,
            "commits": [],
            "hasMore": false,
        }));
    }
    let expanded_set: HashSet<String> = expanded.iter().cloned().collect();
    let log = read_unfolded_log(cwd, &tips, &expanded_set, limit)?;
    let is_unpushed = if has_remote {
        find_commits_missing_from(cwd, &log.revisions, &refs, "--remotes", "refs/remotes/")?
    } else {
        Missing {
            all: false,
            shas: HashSet::new(),
        }
    };
    let is_missing_origin = find_commits_missing_from(
        cwd,
        &log.revisions,
        &refs,
        "--remotes=origin",
        "refs/remotes/origin/",
    )?;
    let mut refs_by_sha: HashMap<&str, Vec<Value>> = HashMap::new();
    for r in &refs {
        refs_by_sha
            .entry(r.commit_sha.as_str())
            .or_default()
            .push(r.wire());
    }
    let commits: Vec<Value> = log
        .rows
        .iter()
        .map(|row| {
            json!({
                "sha": row.sha,
                "shortSha": row.short_sha,
                "parents": row.parents,
                "subject": row.subject,
                "hasBody": row.has_body,
                "authorName": row.author_name,
                "authorDate": row.author_date,
                "isOnRemote": !is_unpushed.contains(&row.sha),
                "isOnOrigin": !is_missing_origin.contains(&row.sha),
                "refs": refs_by_sha.get(row.sha.as_str()).cloned().unwrap_or_default(),
            })
        })
        .collect();
    Ok(json!({
        "headSha": head_sha,
        "commits": commits,
        "hasMore": log.has_more,
    }))
}

struct ParsedCommit {
    sha: String,
    short_sha: String,
    author_name: String,
    author_date: String,
    subject: String,
    files: Vec<Value>,
}

fn map_status(letter: char) -> Option<&'static str> {
    match letter {
        'A' | 'C' => Some("added"),
        'M' | 'T' => Some("modified"),
        'D' => Some("deleted"),
        'R' => Some("renamed"),
        _ => None,
    }
}

fn parse_numstat_record(
    field: &str,
    fields: &[&str],
    index: &mut usize,
) -> Option<(String, u64, u64)> {
    let parts: Vec<&str> = field.split('\t').collect();
    if parts.len() < 3 {
        return None;
    }
    let mut path = parts[2..].join("\t");
    if path.is_empty() {
        *index += 1;
        path = fields.get(*index).copied().unwrap_or_default().to_string();
        if path.is_empty() {
            return None;
        }
    }
    let additions = parts[0].parse::<u64>().unwrap_or(0);
    let deletions = parts[1].parse::<u64>().unwrap_or(0);
    Some((path, additions, deletions))
}

fn parse_commit_records(stdout: &str) -> Vec<ParsedCommit> {
    let fields: Vec<&str> = stdout.split(FIELD).collect();
    let mut commits: Vec<ParsedCommit> = Vec::new();
    let mut statuses: HashMap<String, &'static str> = HashMap::new();
    let mut has_commit = false;
    let mut index = 0usize;
    while index < fields.len() {
        let field = fields[index];
        index += 1;
        if let Some(sha) = field.strip_prefix(RECORD) {
            let next = |index: &mut usize| {
                let value = fields.get(*index).copied().unwrap_or("");
                *index += 1;
                value
            };
            let short_sha = next(&mut index).to_string();
            let author_name = next(&mut index).to_string();
            let author_date = next(&mut index).to_string();
            let subject = next(&mut index).to_string();
            commits.push(ParsedCommit {
                sha: sha.to_string(),
                short_sha,
                author_name,
                author_date,
                subject,
                files: Vec::new(),
            });
            statuses.clear();
            has_commit = true;
            continue;
        }
        if !has_commit || field.is_empty() {
            continue;
        }
        let header = field.strip_prefix('\n').unwrap_or(field);
        if header.starts_with(':') {
            let status_token = header.rsplit(' ').next().unwrap_or("");
            let letter = status_token.chars().next().unwrap_or(' ');
            if letter == 'R' || letter == 'C' {
                index += 1;
            }
            let path = fields.get(index).copied().unwrap_or_default();
            index += 1;
            if let Some(status) = map_status(letter)
                && !path.is_empty()
            {
                statuses.insert(path.to_string(), status);
            }
            continue;
        }
        if let Some((path, additions, deletions)) = parse_numstat_record(field, &fields, &mut index)
        {
            let status = statuses.get(&path).copied();
            let Some(commit) = commits.last_mut() else {
                continue;
            };
            let mut file = json!({
                "path": path,
                "additions": additions,
                "deletions": deletions,
            });
            if let Some(status) = status {
                file["status"] = status.into();
            }
            commit.files.push(file);
        }
    }
    commits
}

fn get_commit_records(
    cwd: &Path,
    revision: &str,
    max_count: Option<usize>,
) -> Result<Vec<ParsedCommit>, CommitError> {
    let format = format!("--format={LOG_FORMAT}");
    let max = max_count.map(|count| format!("--max-count={count}"));
    let mut args: Vec<&str> = vec!["log", revision];
    if let Some(max) = &max {
        args.push(max);
    }
    args.extend([
        "--root",
        "--diff-merges=first-parent",
        "--no-show-signature",
        "--no-relative",
        "-z",
        &format,
        "--raw",
        "--numstat",
        "-M",
    ]);
    let output = git_output(cwd, &args, None, &[0])?;
    if output.truncated {
        return Err(CommitError::other(
            "Commit history exceeded the git output limit",
        ));
    }
    Ok(parse_commit_records(&output.stdout))
}

fn commit_detail(cwd: &Path, sha: &str) -> Result<Value, CommitError> {
    require_git_repo(cwd)?;
    let records = get_commit_records(cwd, sha, Some(1))?;
    let Some(record) = records.into_iter().next() else {
        return Err(CommitError::other(format!("Commit not found: {sha}")));
    };
    let message = read_git(
        cwd,
        &[
            "log",
            "--max-count=1",
            "--no-show-signature",
            "--format=%P%x00%b",
            sha,
        ],
        None,
        &[0],
    )?;
    let (parents_raw, body_raw) = message.split_once(FIELD).unwrap_or((&message, ""));
    let parents: Vec<&str> = parents_raw.split(' ').filter(|p| !p.is_empty()).collect();
    Ok(json!({
        "sha": record.sha,
        "shortSha": record.short_sha,
        "parents": parents,
        "subject": record.subject,
        "body": body_raw.trim_end(),
        "authorName": record.author_name,
        "authorDate": record.author_date,
        "files": record.files,
    }))
}

fn require_safe_path(path: &str) -> Result<(), CommitError> {
    let invalid = path.is_empty()
        || path.contains('\0')
        || Path::new(path).is_absolute()
        || path.split(['/', '\\']).any(|part| part == "..");
    if invalid {
        Err(CommitError::other(format!("Invalid path: {path}")))
    } else {
        Ok(())
    }
}

#[derive(Clone, Default)]
struct CommitFiles {
    statuses: HashMap<String, char>,
    old_paths: HashMap<String, String>,
}

impl CommitFiles {
    fn status(&self, path: &str) -> Option<char> {
        self.statuses.get(path).copied()
    }

    fn old_path(&self, path: &str) -> Option<&str> {
        self.old_paths.get(path).map(String::as_str)
    }
}

struct CachedCommitFiles {
    files: Arc<CommitFiles>,
    fetched_at: Instant,
}

#[derive(Default)]
struct CommitFilesCache {
    ready: HashMap<(String, String), CachedCommitFiles>,
    loading: HashSet<(String, String)>,
}

const COMMIT_FILES_TTL: Duration = Duration::from_secs(60);
const COMMIT_FILES_MAX: usize = 100;

fn commit_files_cache() -> &'static (Mutex<CommitFilesCache>, Condvar) {
    static CACHE: OnceLock<(Mutex<CommitFilesCache>, Condvar)> = OnceLock::new();
    CACHE.get_or_init(|| (Mutex::new(CommitFilesCache::default()), Condvar::new()))
}

fn prune_commit_files(cache: &mut CommitFilesCache, now: Instant) {
    cache
        .ready
        .retain(|_, entry| now.duration_since(entry.fetched_at) < COMMIT_FILES_TTL);
    while cache.ready.len() >= COMMIT_FILES_MAX {
        let Some(oldest) = cache
            .ready
            .iter()
            .min_by_key(|(_, entry)| entry.fetched_at)
            .map(|(key, _)| key.clone())
        else {
            break;
        };
        cache.ready.remove(&oldest);
    }
}

fn read_commit_files(cwd: &Path, sha: &str) -> Result<CommitFiles, CommitError> {
    let output = git_output(
        cwd,
        &[
            "show",
            sha,
            "--format=",
            "--diff-merges=first-parent",
            "--name-status",
            "-z",
            "-M",
            "--diff-filter=ACDMRT",
            "--root",
        ],
        None,
        &[0],
    )?;
    if output.truncated {
        return Err(CommitError::other(
            "Commit changes exceeded the git output limit",
        ));
    }
    let fields: Vec<&str> = output.stdout.split(FIELD).collect();
    let mut files = CommitFiles::default();
    let mut index = 0usize;
    while index < fields.len() {
        let raw = fields[index].trim_start_matches('\n');
        index += 1;
        if raw.is_empty() {
            continue;
        }
        let code = raw.chars().next().unwrap_or(' ');
        if code == 'R' || code == 'C' {
            if index + 1 >= fields.len() {
                break;
            }
            let old = fields[index];
            let new = fields[index + 1];
            index += 2;
            if !new.is_empty() {
                files.statuses.insert(new.to_string(), code);
                if !old.is_empty() {
                    files.old_paths.insert(new.to_string(), old.to_string());
                }
            }
        } else {
            if index >= fields.len() {
                break;
            }
            let path = fields[index];
            index += 1;
            if !path.is_empty() {
                files.statuses.insert(path.to_string(), code);
            }
        }
    }
    Ok(files)
}

fn commit_files(cwd: &Path, sha: &str) -> Result<Arc<CommitFiles>, CommitError> {
    // Symbolic refs and abbreviated ids can move; only a full commit id is cacheable.
    if !is_commit_sha(sha) {
        return read_commit_files(cwd, sha).map(Arc::new);
    }
    let key = (cwd.to_string_lossy().into_owned(), sha.to_string());
    let (lock, cv) = commit_files_cache();
    let mut cache = lock.lock().unwrap_or_else(|p| p.into_inner());
    loop {
        if git::cancelled() {
            return Err(CommitError::other("cancelled"));
        }
        prune_commit_files(&mut cache, Instant::now());
        if let Some(entry) = cache.ready.get(&key) {
            return Ok(entry.files.clone());
        }
        if cache.loading.insert(key.clone()) {
            break;
        }
        let (guard, _) = cv
            .wait_timeout(cache, Duration::from_millis(50))
            .unwrap_or_else(|p| p.into_inner());
        cache = guard;
    }
    drop(cache);
    let fetched = if git::cancelled() {
        Err(CommitError::other("cancelled"))
    } else {
        read_commit_files(cwd, sha)
    };
    let mut cache = lock.lock().unwrap_or_else(|p| p.into_inner());
    cache.loading.remove(&key);
    let result = match fetched {
        Ok(files) => {
            let files = Arc::new(files);
            prune_commit_files(&mut cache, Instant::now());
            cache.ready.insert(
                key,
                CachedCommitFiles {
                    files: files.clone(),
                    fetched_at: Instant::now(),
                },
            );
            Ok(files)
        }
        Err(error) => Err(error),
    };
    cv.notify_all();
    result
}

fn commit_file_diff(cwd: &Path, sha: &str, path: &str) -> Result<Option<Value>, CommitError> {
    let root = require_git_worktree_root(cwd)?;
    if sha.starts_with('-') {
        return Err(CommitError::other(format!("Invalid commit: {sha}")));
    }
    worktrees::assert_safe_ref(sha, "commit").map_err(CommitError::other)?;
    require_safe_path(path)?;
    let files = commit_files(&root, sha)?;
    let Some(status) = files.status(path) else {
        return Ok(None);
    };
    let old_path = files.old_path(path);
    let mut args: Vec<String> = vec![
        "-c".into(),
        "diff.suppressBlankEmpty=false".into(),
        "show".into(),
        "--no-ext-diff".into(),
        "--no-textconv".into(),
        "--no-color".into(),
        "--src-prefix=a/".into(),
        "--dst-prefix=b/".into(),
        sha.into(),
        "--format=".into(),
        "--diff-merges=first-parent".into(),
        "-M".into(),
    ];
    if old_path.is_some() {
        args.push("--diff-filter=RC".into());
    }
    args.push("--".into());
    if let Some(old) = old_path {
        args.push(format!(":(literal){old}"));
    }
    args.push(format!(":(literal){path}"));
    let arg_refs: Vec<&str> = args.iter().map(String::as_str).collect();
    let output = git_output(&root, &arg_refs, None, &[0])?;
    if output.truncated {
        return Err(CommitError::other(
            "Commit diff exceeded the git output limit",
        ));
    }
    let stdout = output.stdout;
    if stdout.trim().is_empty() {
        return Ok(None);
    }
    let binary = stdout
        .lines()
        .any(|line| line.starts_with("Binary files ") && line.ends_with(" differ"));
    let hunks: Vec<Hunk> = checkout_diff::parse_hunks(&stdout);
    let (additions, deletions, diff_status, hunks) = if binary {
        (0, 0, "binary", Vec::new())
    } else {
        let additions = hunks
            .iter()
            .flat_map(|hunk| hunk.lines.iter())
            .filter(|(kind, _)| *kind == "add")
            .count() as u64;
        let deletions = hunks
            .iter()
            .flat_map(|hunk| hunk.lines.iter())
            .filter(|(kind, _)| *kind == "remove")
            .count() as u64;
        (
            additions,
            deletions,
            "ok",
            checkout_diff::hunks_json(&hunks),
        )
    };
    let mut file = json!({
        "path": path,
        "isNew": status == 'A',
        "isDeleted": status == 'D',
        "additions": additions,
        "deletions": deletions,
        "hunks": hunks,
        "status": diff_status,
    });
    if let Some(old) = old_path {
        file["oldPath"] = old.into();
    }
    Ok(Some(file))
}

const MAX_COMMIT_TASKS: usize = 4;

fn commit_permits() -> &'static Arc<Semaphore> {
    static PERMITS: OnceLock<Arc<Semaphore>> = OnceLock::new();
    PERMITS.get_or_init(|| Arc::new(Semaphore::new(MAX_COMMIT_TASKS)))
}

async fn run_commit_work<F>(late: &Late, work: F) -> Option<Value>
where
    F: FnOnce() -> Value + Send + 'static,
{
    if late.is_closed() {
        return None;
    }
    let permits = commit_permits().clone();
    let _permit = tokio::select! {
        permit = permits.acquire_owned() => permit.ok()?,
        _ = late.closed() => return None,
    };
    if late.is_closed() {
        return None;
    }
    let cancel = Arc::new(AtomicBool::new(false));
    let monitor = {
        let cancel = cancel.clone();
        let late = late.clone();
        tokio::spawn(async move {
            late.closed().await;
            cancel.store(true, Ordering::Relaxed);
        })
    };
    let result = tokio::task::spawn_blocking(move || git::with_cancel(cancel, work))
        .await
        .ok();
    monitor.abort();
    if late.is_closed() {
        return None;
    }
    result
}

fn respond(late: &Late, kind: &'static str, payload: Value) {
    let _ = late.send(session(kind, payload));
}

/// `None` when the message is not one of these requests or does not validate.
pub fn handle(kind: &str, message: &Value, late: &Late) -> Option<Vec<Value>> {
    let late = late.clone();
    match kind {
        "checkout.commits.graph.request" => {
            let request: GraphRequest = serde_json::from_value(message.clone()).ok()?;
            if !(1..=3000).contains(&request.limit)
                || !request.expanded.iter().all(|sha| is_commit_sha(sha))
            {
                return None;
            }
            tokio::spawn(async move {
                let payload = run_commit_work(&late, move || {
                    let cwd = git::expand_tilde(&request.cwd);
                    let path = PathBuf::from(&cwd);
                    let scope = request.scope;
                    let expanded = request.expanded.clone();
                    let limit = request.limit as usize;
                    let result =
                        graph(&path, scope, &expanded, limit).map_err(|error| error.json());
                    match result {
                        Ok(mut payload) => {
                            payload["cwd"] = request.cwd.into();
                            payload["error"] = Value::Null;
                            payload["requestId"] = request.request_id.into();
                            payload
                        }
                        Err(error) => json!({
                            "cwd": request.cwd,
                            "headSha": null,
                            "commits": [],
                            "hasMore": false,
                            "error": error,
                            "requestId": request.request_id,
                        }),
                    }
                })
                .await;
                if let Some(payload) = payload {
                    respond(&late, "checkout.commits.graph.response", payload);
                }
            });
            Some(Vec::new())
        }
        "checkout.commits.get.request" => {
            let request: GetRequest = serde_json::from_value(message.clone()).ok()?;
            if !is_commit_sha(&request.sha) {
                return None;
            }
            tokio::spawn(async move {
                let payload = run_commit_work(&late, move || {
                    let cwd = git::expand_tilde(&request.cwd);
                    let path = PathBuf::from(&cwd);
                    let sha = request.sha.clone();
                    let result = commit_detail(&path, &sha).map_err(|error| error.json());
                    match result {
                        Ok(mut commit) => {
                            commit["cwd"] = request.cwd.into();
                            commit["error"] = Value::Null;
                            commit["requestId"] = request.request_id.into();
                            commit
                        }
                        Err(error) => json!({
                            "cwd": request.cwd,
                            "sha": request.sha,
                            "shortSha": "",
                            "parents": [],
                            "subject": "",
                            "body": "",
                            "authorName": "",
                            "authorDate": "",
                            "files": [],
                            "error": error,
                            "requestId": request.request_id,
                        }),
                    }
                })
                .await;
                if let Some(payload) = payload {
                    respond(&late, "checkout.commits.get.response", payload);
                }
            });
            Some(Vec::new())
        }
        "checkout.commits.file_diff.request" => {
            let request: FileDiffRequest = serde_json::from_value(message.clone()).ok()?;
            tokio::spawn(async move {
                let payload = run_commit_work(&late, move || {
                    let cwd = git::expand_tilde(&request.cwd);
                    let path = PathBuf::from(&cwd);
                    let sha = request.sha.clone();
                    let file_path = request.path.clone();
                    let result =
                        commit_file_diff(&path, &sha, &file_path).map_err(|error| error.json());
                    match result {
                        Ok(file) => json!({
                            "cwd": request.cwd,
                            "sha": request.sha,
                            "path": request.path,
                            "file": file,
                            "error": null,
                            "requestId": request.request_id,
                        }),
                        Err(error) => json!({
                            "cwd": request.cwd,
                            "sha": request.sha,
                            "path": request.path,
                            "file": null,
                            "error": error,
                            "requestId": request.request_id,
                        }),
                    }
                })
                .await;
                if let Some(payload) = payload {
                    respond(&late, "checkout.commits.file_diff.response", payload);
                }
            });
            Some(Vec::new())
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::process::Command;

    struct Repo {
        dir: PathBuf,
        config: PathBuf,
    }

    impl Drop for Repo {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.dir);
            let _ = std::fs::remove_file(&self.config);
        }
    }

    impl Repo {
        fn git(&self, args: &[&str]) -> String {
            let output = Command::new("git")
                .arg("-C")
                .arg(&self.dir)
                .args(args)
                .env("GIT_EDITOR", "true")
                .env("GIT_SEQUENCE_EDITOR", "true")
                .env("EDITOR", "true")
                .env("VISUAL", "true")
                .env("GIT_CONFIG_GLOBAL", &self.config)
                .env("GIT_CONFIG_NOSYSTEM", "1")
                .output()
                .expect("git runs");
            assert!(
                output.status.success(),
                "git {args:?}: {}",
                String::from_utf8_lossy(&output.stderr)
            );
            String::from_utf8_lossy(&output.stdout).trim().to_string()
        }

        fn init(name: &str) -> Self {
            let dir = std::env::temp_dir()
                .join(format!("burrow-commits-{name}-{}", crate::ids::agent_id()));
            std::fs::create_dir_all(&dir).unwrap();
            let config = std::env::temp_dir().join(format!(
                "burrow-commits-gitconfig-{}",
                crate::ids::agent_id()
            ));
            std::fs::write(&config, "").unwrap();
            let repo = Self { dir, config };
            repo.git(&["init", "-q", "-b", "main"]);
            repo.git(&["config", "user.name", "Paseo Test"]);
            repo.git(&["config", "user.email", "test@example.invalid"]);
            repo
        }

        fn commit(&self, message: &str) {
            self.git(&["add", "-A"]);
            self.git(&["commit", "-q", "-m", message]);
        }

        fn commit_empty(&self, message: &str) -> String {
            self.git(&["commit", "--allow-empty", "-q", "-m", message]);
            self.git(&["rev-parse", "HEAD"])
        }

        fn git_at(&self, seconds: u64, args: &[&str]) -> String {
            let date = format!("{seconds} +0000");
            let output = Command::new("git")
                .arg("-C")
                .arg(&self.dir)
                .args(args)
                .env("GIT_EDITOR", "true")
                .env("GIT_SEQUENCE_EDITOR", "true")
                .env("EDITOR", "true")
                .env("VISUAL", "true")
                .env("GIT_AUTHOR_DATE", &date)
                .env("GIT_COMMITTER_DATE", &date)
                .env("GIT_CONFIG_GLOBAL", &self.config)
                .env("GIT_CONFIG_NOSYSTEM", "1")
                .output()
                .expect("git runs");
            assert!(
                output.status.success(),
                "git {args:?}: {}",
                String::from_utf8_lossy(&output.stderr)
            );
            String::from_utf8_lossy(&output.stdout).trim().to_string()
        }

        fn write_metadata(&self, worktree: &Path, base_ref_name: &str, base_ref: Option<&str>) {
            let path = crate::worktrees::metadata_path(worktree).unwrap();
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            let mut metadata = json!({"version": 1, "baseRefName": base_ref_name});
            if let Some(base_ref) = base_ref {
                metadata["baseRef"] = base_ref.into();
            }
            std::fs::write(path, metadata.to_string()).unwrap();
        }
    }

    fn no_parent_above_child(graph: &Value) -> bool {
        let commits = graph["commits"].as_array().unwrap();
        let mut seen = std::collections::HashSet::new();
        for commit in commits {
            let sha = commit["sha"].as_str().unwrap();
            for parent in commit["parents"].as_array().unwrap() {
                if seen.contains(parent.as_str().unwrap()) {
                    return false;
                }
            }
            seen.insert(sha.to_string());
        }
        true
    }

    fn subjects(graph: &Value) -> Vec<String> {
        graph["commits"]
            .as_array()
            .unwrap()
            .iter()
            .map(|commit| commit["subject"].as_str().unwrap().to_string())
            .collect()
    }

    #[test]
    fn graph_lists_linear_history_and_folds_merges() {
        let repo = Repo::init("linear");
        std::fs::write(repo.dir.join("a.txt"), "a\n").unwrap();
        repo.commit("first");
        let first = repo.git(&["rev-parse", "HEAD"]);
        std::fs::write(repo.dir.join("a.txt"), "a\nb\n").unwrap();
        repo.commit("second\n\nBody here.");
        let second = repo.git(&["rev-parse", "HEAD"]);
        let listed = graph(&repo.dir, Scope::Local, &[], 300).unwrap();
        assert_eq!(listed["headSha"], second);
        assert_eq!(subjects(&listed), ["second", "first"]);
        let commits = listed["commits"].as_array().unwrap();
        assert_eq!(commits[0]["parents"], json!([first]));
        assert_eq!(commits[0]["hasBody"], true);
        assert_eq!(commits[0]["isOnRemote"], true);
        assert_eq!(commits[0]["isOnOrigin"], false);
        assert_eq!(commits[0]["refs"][0]["name"], "main");
        assert_eq!(commits[0]["refs"][0]["kind"], "branch");
        assert_eq!(commits[0]["refs"][0]["isCurrent"], true);

        repo.git(&["checkout", "-q", "-b", "side", &first]);
        std::fs::write(repo.dir.join("b.txt"), "b\n").unwrap();
        repo.commit("side work");
        repo.git(&["checkout", "-q", "main"]);
        repo.git(&["merge", "-q", "--no-ff", "-m", "merge side", "side"]);
        let merge = repo.git(&["rev-parse", "HEAD"]);
        repo.git(&["branch", "-D", "side"]);
        let folded = graph(&repo.dir, Scope::Local, &[], 300).unwrap();
        assert_eq!(subjects(&folded), ["merge side", "second", "first"]);
        let unfolded = graph(&repo.dir, Scope::Local, &[merge.clone()], 300).unwrap();
        assert_eq!(
            subjects(&unfolded),
            ["merge side", "side work", "second", "first"]
        );
        assert_eq!(folded["commits"][0]["parents"].as_array().unwrap().len(), 2);
    }

    #[test]
    fn graph_limit_counts_visible_rows_and_has_more() {
        let repo = Repo::init("limit");
        repo.commit_empty("one");
        repo.commit_empty("two");
        repo.commit_empty("three");
        let partial = graph(&repo.dir, Scope::Local, &[], 2).unwrap();
        assert_eq!(subjects(&partial), ["three", "two"]);
        assert_eq!(partial["hasMore"], true);
        let complete = graph(&repo.dir, Scope::Local, &[], 3).unwrap();
        assert_eq!(subjects(&complete), ["three", "two", "one"]);
        assert_eq!(complete["hasMore"], false);
    }

    #[test]
    fn graph_scopes_select_refs_and_remote_flags() {
        let repo = Repo::init("scopes");
        repo.commit_empty("base");
        let base = repo.git(&["rev-parse", "HEAD"]);
        let origin = repo.commit_empty("on origin");
        let _local = repo.commit_empty("local only");
        repo.git(&[
            "remote",
            "add",
            "origin",
            "https://example.invalid/repo.git",
        ]);
        repo.git(&["update-ref", "refs/remotes/origin/main", &origin]);
        repo.git(&["branch", "topic", &base]);
        repo.git(&["tag", "v1", &base]);

        let current = graph(&repo.dir, Scope::Current, &[], 300).unwrap();
        assert_eq!(subjects(&current), ["local only", "on origin", "base"]);
        assert_eq!(current["commits"][0]["isOnRemote"], false);
        assert_eq!(current["commits"][1]["isOnRemote"], true);
        assert_eq!(current["commits"][1]["isOnOrigin"], true);

        let all = graph(&repo.dir, Scope::All, &[], 300).unwrap();
        let base_row = all["commits"]
            .as_array()
            .unwrap()
            .iter()
            .find(|c| c["sha"] == base.as_str())
            .unwrap();
        let refs = base_row["refs"].as_array().unwrap();
        assert!(
            refs.iter()
                .any(|r| r["name"] == "topic" && r["kind"] == "branch")
        );
        assert!(refs.iter().any(|r| r["name"] == "v1" && r["kind"] == "tag"));
    }

    #[test]
    fn graph_and_commit_detail_report_not_git_and_missing_sha() {
        let dir = std::env::temp_dir().join(format!("burrow-plain-{}", crate::ids::agent_id()));
        std::fs::create_dir_all(&dir).unwrap();
        let error = graph(&dir, Scope::Local, &[], 300).unwrap_err();
        assert_eq!(error.code, "NOT_GIT_REPO");
        let _ = std::fs::remove_dir_all(&dir);

        let repo = Repo::init("missing");
        repo.commit_empty("only");
        let missing = "1".repeat(40);
        let error = commit_detail(&repo.dir, &missing).unwrap_err();
        assert!(error.message.contains(&missing), "{}", error.message);
    }

    #[test]
    fn commit_detail_and_file_diff_include_files_and_renames() {
        let repo = Repo::init("detail");
        std::fs::write(repo.dir.join("notes.txt"), "one\ntwo\n").unwrap();
        repo.commit("Add notes\n\nFirst line.\n\n  Indented.");
        let sha = repo.git(&["rev-parse", "HEAD"]);
        let detail = commit_detail(&repo.dir, &sha).unwrap();
        assert_eq!(detail["subject"], "Add notes");
        assert_eq!(detail["body"], "First line.\n\n  Indented.");
        assert_eq!(detail["parents"], json!([]));
        assert_eq!(detail["files"][0]["path"], "notes.txt");
        assert_eq!(detail["files"][0]["additions"], 2);
        assert_eq!(detail["files"][0]["status"], "added");

        let file = commit_file_diff(&repo.dir, &sha, "notes.txt")
            .unwrap()
            .unwrap();
        assert_eq!(file["path"], "notes.txt");
        assert_eq!(file["isNew"], true);
        assert_eq!(file["isDeleted"], false);
        assert!(file.get("oldPath").is_none());
        assert_eq!(file["status"], "ok");
        assert_eq!(file["additions"], 2);

        repo.git(&["mv", "notes.txt", "renamed.txt"]);
        repo.commit("rename");
        let rename = repo.git(&["rev-parse", "HEAD"]);
        let detail = commit_detail(&repo.dir, &rename).unwrap();
        assert_eq!(detail["files"][0]["path"], "renamed.txt");
        assert_eq!(detail["files"][0]["status"], "renamed");
        let file = commit_file_diff(&repo.dir, &rename, "renamed.txt")
            .unwrap()
            .unwrap();
        assert_eq!(file["path"], "renamed.txt");
        assert_eq!(file["oldPath"], "notes.txt");
        assert_eq!(file["status"], "ok");
        assert_eq!(file["isNew"], false);
        assert_eq!(file["isDeleted"], false);
        assert_eq!(file["hunks"], json!([]));
        assert_eq!(
            commit_file_diff(&repo.dir, &rename, "missing.txt").unwrap(),
            None
        );
        let safe = commit_file_diff(&repo.dir, &rename, "../escape").unwrap_err();
        assert_eq!(safe.code, "UNKNOWN");
    }

    #[test]
    fn file_diff_detects_renamed_modified_content_and_binary_changes() {
        let repo = Repo::init("diff-rename-edit");
        std::fs::write(repo.dir.join("old.txt"), "same\nkeep\nlast\n").unwrap();
        repo.commit("initial");
        repo.git(&["mv", "old.txt", "new.txt"]);
        std::fs::write(repo.dir.join("new.txt"), "same\nKEEP\nlast\n").unwrap();
        repo.commit("rename and edit");
        let sha = repo.git(&["rev-parse", "HEAD"]);
        let file = commit_file_diff(&repo.dir, &sha, "new.txt")
            .unwrap()
            .unwrap();
        assert_eq!(file["path"], "new.txt");
        assert_eq!(file["oldPath"], "old.txt");
        assert_eq!(file["status"], "ok");
        assert_eq!(file["isNew"], false);
        assert_eq!(file["isDeleted"], false);
        assert_eq!(file["additions"], 1);
        assert_eq!(file["deletions"], 1);
        let lines = &file["hunks"][0]["lines"];
        assert!(
            lines
                .as_array()
                .unwrap()
                .iter()
                .any(|line| line["type"] == "remove" && line["content"] == "keep")
        );
        assert!(
            lines
                .as_array()
                .unwrap()
                .iter()
                .any(|line| line["type"] == "add" && line["content"] == "KEEP")
        );

        std::fs::write(repo.dir.join("image.bin"), [0u8, 1, 2, 3, 4]).unwrap();
        repo.commit("binary");
        let binary = repo.git(&["rev-parse", "HEAD"]);
        let binary_file = commit_file_diff(&repo.dir, &binary, "image.bin")
            .unwrap()
            .unwrap();
        assert_eq!(binary_file["path"], "image.bin");
        assert_eq!(binary_file["status"], "binary");
        assert_eq!(binary_file["additions"], 0);
        assert_eq!(binary_file["deletions"], 0);
        assert_eq!(binary_file["hunks"], json!([]));
    }

    #[test]
    fn file_diff_does_not_treat_content_lines_as_file_headers() {
        let repo = Repo::init("diff-literal-headers");
        std::fs::write(repo.dir.join("notes.txt"), "one\ntwo\nthree\n").unwrap();
        repo.commit("initial");
        std::fs::write(
            repo.dir.join("notes.txt"),
            "one\n--- /dev/null\n+++ /dev/null\nthree\n",
        )
        .unwrap();
        repo.commit("literal header lines");
        let sha = repo.git(&["rev-parse", "HEAD"]);
        let file = commit_file_diff(&repo.dir, &sha, "notes.txt")
            .unwrap()
            .unwrap();
        assert_eq!(file["isNew"], false);
        assert_eq!(file["isDeleted"], false);
        assert_eq!(file["status"], "ok");
        assert_eq!(file["additions"], 2);
        assert_eq!(file["deletions"], 1);
    }

    #[test]
    fn commit_files_cache_uses_full_shas_and_rediscovers_moving_refs() {
        let repo = Repo::init("cache");
        std::fs::write(repo.dir.join("old.txt"), "same\n").unwrap();
        repo.commit("initial");
        repo.git(&["mv", "old.txt", "new.txt"]);
        repo.commit("rename");
        let sha = repo.git(&["rev-parse", "HEAD"]);
        let first = commit_files(&repo.dir, &sha).unwrap();
        let second = commit_files(&repo.dir, &sha).unwrap();
        assert!(Arc::ptr_eq(&first, &second));

        // Symbolic refs are not cached: a moved HEAD is read again.
        let head_before = commit_file_diff(&repo.dir, "HEAD", "new.txt")
            .unwrap()
            .unwrap();
        assert_eq!(head_before["oldPath"], "old.txt");
        repo.git(&["mv", "new.txt", "moved.txt"]);
        repo.commit("move again");
        let head_after = commit_file_diff(&repo.dir, "HEAD", "moved.txt")
            .unwrap()
            .unwrap();
        assert_eq!(head_after["oldPath"], "new.txt");
    }

    #[test]
    fn graph_handles_unborn_detached_tags_worktrees_and_octopus() {
        let unborn = Repo::init("unborn");
        for scope in [Scope::Local, Scope::Current, Scope::All] {
            let listed = graph(&unborn.dir, scope, &[], 300).unwrap();
            assert_eq!(listed["headSha"], Value::Null);
            assert_eq!(listed["commits"], json!([]));
            assert_eq!(listed["hasMore"], false);
        }
        unborn.commit_empty("other work");
        unborn.git(&["branch", "-m", "other"]);
        // checkout --orphan leaves HEAD unborn while other keeps its commit.
        unborn.git(&["checkout", "-q", "--orphan", "orphan"]);
        let local = graph(&unborn.dir, Scope::Local, &[], 300).unwrap();
        assert_eq!(local["headSha"], Value::Null);
        assert_eq!(subjects(&local), ["other work"]);
        let current = graph(&unborn.dir, Scope::Current, &[], 300).unwrap();
        assert!(current["commits"].as_array().unwrap().is_empty());

        let repo = Repo::init("detached");
        repo.commit_empty("base");
        let base = repo.git(&["rev-parse", "HEAD"]);
        repo.git(&["checkout", "-q", "--detach"]);
        let detached = repo.commit_empty("detached");
        let listed = graph(&repo.dir, Scope::Local, &[], 300).unwrap();
        assert_eq!(listed["headSha"], detached);
        assert_eq!(subjects(&listed), ["detached", "base"]);
        assert!(
            listed["commits"][1]["refs"]
                .as_array()
                .unwrap()
                .iter()
                .any(|r| r["name"] == "main")
        );

        repo.git(&["checkout", "-q", "main"]);
        repo.git(&["tag", "-a", "v1", "-m", "release", &base]);
        repo.git(&["tag", "tree-tag", "main^{tree}"]);
        repo.git(&["update-ref", "refs/remotes/origin/HEAD", &base]);
        let all = graph(&repo.dir, Scope::All, &[], 300).unwrap();
        assert!(subjects(&all).contains(&"base".to_string()));
        assert!(all["commits"].as_array().unwrap().iter().any(|c| {
            c["sha"] == base.as_str()
                && c["refs"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|r| r["name"] == "v1" && r["kind"] == "tag")
        }));

        // Linked worktree branch is reported with its path.
        let repo = Repo::init("worktree");
        repo.commit_empty("base");
        let base = repo.git(&["rev-parse", "HEAD"]);
        repo.git(&["branch", "topic", &base]);
        let linked = repo.dir.join("linked");
        let linked_add = linked.to_string_lossy().into_owned();
        repo.git(&["worktree", "add", "-q", &linked_add, "topic"]);
        let linked = crate::git::canonical(&linked);
        let linked_text = linked.to_string_lossy().into_owned();
        let from_main = graph(&repo.dir, Scope::Local, &[], 300).unwrap();
        assert!(
            from_main["commits"][0]["refs"]
                .as_array()
                .unwrap()
                .iter()
                .any(|r| r["name"] == "topic" && r["worktreePath"] == linked_text.as_str()),
            "{from_main} linked={linked_text}"
        );
        let from_linked = graph(&linked, Scope::Local, &[], 300).unwrap();
        assert!(
            from_linked["commits"][0]["refs"]
                .as_array()
                .unwrap()
                .iter()
                .any(|r| r["name"] == "topic" && r["isCurrent"] == true)
        );

        // Octopus merge folds to its first parent and unfolds every parent.
        let repo = Repo::init("octopus");
        repo.commit_empty("base");
        let base = repo.git(&["rev-parse", "HEAD"]);
        repo.git(&["checkout", "-q", "-b", "left"]);
        let left = repo.commit_empty("left");
        repo.git(&["checkout", "-q", "-b", "right", &base]);
        let right = repo.commit_empty("right");
        repo.git(&["checkout", "-q", "main"]);
        let main = repo.commit_empty("main work");
        repo.git(&["merge", "-q", "--no-ff", "-m", "octopus", "left", "right"]);
        let merge = repo.git(&["rev-parse", "HEAD"]);
        repo.git(&["branch", "-D", "left", "right"]);
        let folded = graph(&repo.dir, Scope::Local, &[], 300).unwrap();
        assert_eq!(subjects(&folded), ["octopus", "main work", "base"]);
        assert_eq!(folded["commits"][0]["parents"], json!([main, left, right]));
        let unfolded = graph(&repo.dir, Scope::Local, &[merge], 300).unwrap();
        let mut sorted = subjects(&unfolded);
        sorted.sort();
        assert_eq!(
            sorted,
            vec!["base", "left", "main work", "octopus", "right"]
        );
        assert!(no_parent_above_child(&unfolded));
    }

    #[test]
    fn expanded_graph_orders_children_above_parents_and_fills_limited_pages() {
        let repo = Repo::init("expanded-order");
        std::fs::write(repo.dir.join("base.txt"), "base\n").unwrap();
        repo.commit_at(1_700_000_000, "base");
        let base = repo.git(&["rev-parse", "HEAD"]);
        repo.git(&["checkout", "-q", "-b", "side"]);
        let mut parent = base.clone();
        for n in 1..=5 {
            std::fs::write(repo.dir.join("side.txt"), format!("side {n}\n")).unwrap();
            repo.git(&["add", "."]);
            repo.git_at(
                1_700_000_100 + n,
                &["commit", "-q", "-m", &format!("side {n}")],
            );
            parent = repo.git(&["rev-parse", "HEAD"]);
        }
        let side = parent;
        repo.git(&["checkout", "-q", "main"]);
        std::fs::write(repo.dir.join("main.txt"), "main\n").unwrap();
        repo.git(&["add", "."]);
        repo.git_at(1_600_000_000, &["commit", "-q", "-m", "main work"]);
        let main = repo.git(&["rev-parse", "HEAD"]);
        repo.git_at(
            1_600_000_001,
            &["merge", "-q", "--no-ff", "-m", "merge", "side"],
        );
        let merge = repo.git(&["rev-parse", "HEAD"]);
        assert!(!side.is_empty());
        assert!(!main.is_empty());
        let complete = graph(&repo.dir, Scope::Local, &[merge.clone()], 8).unwrap();
        assert_eq!(complete["commits"].as_array().unwrap().len(), 8);
        assert_eq!(complete["hasMore"], false);
        assert!(no_parent_above_child(&complete));

        let partial = graph(&repo.dir, Scope::Local, &[merge], 3).unwrap();
        assert_eq!(subjects(&partial), ["merge", "side 5", "side 4"]);
        assert_eq!(partial["hasMore"], true);
    }

    impl Repo {
        fn commit_at(&self, seconds: u64, message: &str) {
            self.git(&["add", "-A"]);
            self.git_at(seconds, &["commit", "-q", "-m", message]);
        }
    }

    #[test]
    fn graph_reads_shallow_repositories_and_missing_remote_refs() {
        let repo = Repo::init("shallow-source");
        std::fs::write(repo.dir.join("a.txt"), "a\n").unwrap();
        repo.commit("first");
        std::fs::write(repo.dir.join("a.txt"), "b\n").unwrap();
        repo.commit("second");
        let clone_dir =
            std::env::temp_dir().join(format!("burrow-commits-shallow-{}", crate::ids::agent_id()));
        let url = format!("file://{}", repo.dir.display());
        let output = Command::new("git")
            .args(["clone", "-q", "--depth", "1", &url])
            .arg(&clone_dir)
            .env("GIT_CONFIG_GLOBAL", &repo.config)
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .output()
            .expect("git runs");
        assert!(
            output.status.success(),
            "clone: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let shallow = graph(&clone_dir, Scope::Local, &[], 300).unwrap();
        assert_eq!(subjects(&shallow), ["second"]);
        let _ = std::fs::remove_dir_all(&clone_dir);

        let repo = Repo::init("missing-remote");
        repo.commit_empty("only");
        repo.git(&[
            "remote",
            "add",
            "origin",
            "https://example.invalid/repo.git",
        ]);
        repo.git(&["config", "branch.main.remote", "origin"]);
        repo.git(&["config", "branch.main.merge", "refs/heads/main"]);
        let listed = graph(&repo.dir, Scope::Local, &[], 300).unwrap();
        assert_eq!(subjects(&listed), ["only"]);
        assert_eq!(listed["commits"][0]["isOnRemote"], false);
    }

    #[test]
    fn graph_base_resolution_matches_fork_default_and_stored_fallbacks() {
        let repo = Repo::init("base-remote");
        repo.commit_empty("base");
        let base = repo.git(&["rev-parse", "HEAD"]);
        repo.git(&[
            "remote",
            "add",
            "origin",
            "https://example.invalid/repo.git",
        ]);
        let tree = repo.git(&["rev-parse", &format!("{base}^{{tree}}")]);
        let remote_work = repo.git(&["commit-tree", &tree, "-p", &base, "-m", "remote work"]);
        repo.git(&["update-ref", "refs/remotes/origin/release", &remote_work]);
        let worktrees_root = repo
            .dir
            .join("..")
            .join(format!("burrow-base-worktrees-{}", crate::ids::agent_id()));
        let worktree = worktrees_root.join("repo-hash").join("feature");
        let worktree_text = worktree.to_string_lossy().into_owned();
        repo.git(&[
            "worktree",
            "add",
            "-q",
            "-b",
            "feature/wt",
            &worktree_text,
            "main",
        ]);
        repo.write_metadata(&worktree, "release", Some("refs/remotes/origin/release"));
        // A stored base that exists only as a remote-tracking ref is a tip.
        let listed = graph(&worktree, Scope::Local, &[], 300).unwrap();
        assert!(subjects(&listed).contains(&"remote work".to_string()));

        // A stored bare base that is gone falls back to the repository's
        // default branch, including its remote tip when that is ahead.
        repo.git(&["update-ref", "refs/remotes/origin/main", &remote_work]);
        repo.git(&[
            "symbolic-ref",
            "refs/remotes/origin/HEAD",
            "refs/remotes/origin/main",
        ]);
        repo.write_metadata(&worktree, "gone", Some("gone-branch"));
        let listed = graph(&worktree, Scope::Local, &[], 300).unwrap();
        assert!(subjects(&listed).contains(&"remote work".to_string()));

        // A qualified stored base whose branch name matches the current
        // branch still resolves (unlike a bare name).
        let repo = Repo::init("base-qualified");
        repo.commit_empty("base");
        let base = repo.git(&["rev-parse", "HEAD"]);
        repo.git(&[
            "remote",
            "add",
            "origin",
            "https://example.invalid/repo.git",
        ]);
        let tree = repo.git(&["rev-parse", &format!("{base}^{{tree}}")]);
        let remote_work = repo.git(&["commit-tree", &tree, "-p", &base, "-m", "remote work"]);
        repo.git(&["update-ref", "refs/remotes/origin/main", &remote_work]);
        repo.write_metadata(&repo.dir, "main", Some("refs/remotes/origin/main"));
        let listed = graph(&repo.dir, Scope::Local, &[], 300).unwrap();
        assert!(subjects(&listed).contains(&"remote work".to_string()));

        // A gone qualified stored base does not fall back to the default.
        repo.write_metadata(&repo.dir, "gone", Some("refs/remotes/origin/gone"));
        let listed = graph(&repo.dir, Scope::Local, &[], 300).unwrap();
        assert!(!subjects(&listed).contains(&"remote work".to_string()));
        let _ = std::fs::remove_dir_all(&worktrees_root);
    }

    #[tokio::test]
    async fn commit_requests_validate_limits_and_shas() {
        let late = tokio::sync::mpsc::unbounded_channel().0;
        let base = json!({
            "type": "checkout.commits.graph.request",
            "cwd": "/tmp",
            "scope": "local",
            "expanded": [],
            "limit": 300,
            "requestId": "r1",
        });
        assert!(handle("checkout.commits.graph.request", &base, &late).is_some());
        for limit in [json!(0), json!(3001), json!(-1)] {
            let mut invalid = base.clone();
            invalid["limit"] = limit;
            assert!(handle("checkout.commits.graph.request", &invalid, &late).is_none());
        }
        let mut invalid_expanded = base.clone();
        invalid_expanded["expanded"] = json!(["not-a-sha"]);
        assert!(handle("checkout.commits.graph.request", &invalid_expanded, &late).is_none());
        let get = json!({
            "type": "checkout.commits.get.request",
            "cwd": "/tmp",
            "sha": "abc",
            "requestId": "r2",
        });
        assert!(handle("checkout.commits.get.request", &get, &late).is_none());
    }

    #[test]
    fn commit_log_records_stay_aligned_across_commits() {
        let repo = Repo::init("records");
        std::fs::write(repo.dir.join("a.txt"), "a\n").unwrap();
        repo.commit("first");
        std::fs::write(repo.dir.join("a.txt"), "a\nb\n").unwrap();
        repo.commit("second");
        let records = get_commit_records(&repo.dir, "HEAD", None).unwrap();
        assert_eq!(records.len(), 2);
        assert_eq!(records[0].subject, "second");
        assert_eq!(records[0].files.len(), 1);
        assert_eq!(records[1].subject, "first");
        assert_eq!(records[1].files.len(), 1);
    }
}
