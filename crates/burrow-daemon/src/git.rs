//! What a workspace's checkout is, and the `git` CLI that reads and changes
//! it, as Paseo shells out to it.

use std::cell::RefCell;
use std::io::Read;
use std::path::{Component, Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock};
use std::time::{Duration, Instant};

use burrow_protocol::directory::WorktreeStat;
use serde::{Deserialize, Serialize};

/// How long a git command that has no timeout of its own may run.
pub const DEFAULT_TIMEOUT: Duration = Duration::from_secs(120);

/// Paseo's read-only git environment: no optional locks.
pub const READ_ONLY: &[(&str, &str)] = &[("GIT_OPTIONAL_LOCKS", "0")];

/// Paseo's default git scheduler: at most this many git processes at once,
/// and this many starts per second.
const MAX_GIT_CONCURRENCY: usize = 8;
const MAX_GIT_STARTS_PER_SECOND: usize = 64;

struct BudgetState {
    active: usize,
    window_start: Instant,
    window_count: usize,
}

fn budget() -> &'static (Mutex<BudgetState>, Condvar) {
    static BUDGET: OnceLock<(Mutex<BudgetState>, Condvar)> = OnceLock::new();
    BUDGET.get_or_init(|| {
        (
            Mutex::new(BudgetState {
                active: 0,
                window_start: Instant::now(),
                window_count: 0,
            }),
            Condvar::new(),
        )
    })
}

struct BudgetPermit;

impl Drop for BudgetPermit {
    fn drop(&mut self) {
        let (lock, cv) = budget();
        let mut state = lock.lock().unwrap_or_else(|p| p.into_inner());
        state.active = state.active.saturating_sub(1);
        cv.notify_all();
    }
}

fn acquire_budget() -> Option<BudgetPermit> {
    let (lock, cv) = budget();
    let mut state = lock.lock().unwrap_or_else(|p| p.into_inner());
    loop {
        if cancelled() {
            return None;
        }
        let now = Instant::now();
        let elapsed = now.duration_since(state.window_start);
        if elapsed >= Duration::from_secs(1) {
            state.window_start = now;
            state.window_count = 0;
        }
        if state.active < MAX_GIT_CONCURRENCY && state.window_count < MAX_GIT_STARTS_PER_SECOND {
            state.active += 1;
            state.window_count += 1;
            return Some(BudgetPermit);
        }
        let wait = if state.active >= MAX_GIT_CONCURRENCY {
            Duration::from_millis(20)
        } else {
            let until_window =
                Duration::from_secs(1).saturating_sub(now.duration_since(state.window_start));
            until_window
                .min(Duration::from_millis(20))
                .max(Duration::from_millis(1))
        };
        let (guard, _) = cv
            .wait_timeout(state, wait)
            .unwrap_or_else(|p| p.into_inner());
        state = guard;
    }
}

thread_local! {
    static CANCEL: RefCell<Option<Arc<AtomicBool>>> = const { RefCell::new(None) };
}

/// Runs blocking git work under a cancellation flag; a set flag kills any
/// git child spawned on this thread during `work`. Blocking callers only.
pub fn with_cancel<R>(cancel: Arc<AtomicBool>, work: impl FnOnce() -> R) -> R {
    struct Restore(Option<Arc<AtomicBool>>);
    impl Drop for Restore {
        fn drop(&mut self) {
            CANCEL.with(|slot| *slot.borrow_mut() = self.0.take());
        }
    }
    let previous = CANCEL.with(|slot| slot.borrow_mut().replace(cancel));
    let _restore = Restore(previous);
    work()
}

pub(crate) fn cancelled() -> bool {
    CANCEL.with(|slot| {
        slot.borrow()
            .as_ref()
            .is_some_and(|cancel| cancel.load(Ordering::Relaxed))
    })
}

/// The facts clients show for a git checkout.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GitFacts {
    pub worktree_root: String,
    pub branch: Option<String>,
    pub remote_url: Option<String>,
    /// The main checkout when this is a linked worktree (`mainRepoRoot`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub main_repo_root: Option<String>,
    /// A worktree Burrow made under its worktrees root
    /// (`isPaseoOwnedWorktree`).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub paseo_owned: bool,
}

/// One finished git command.
#[derive(Debug, Clone)]
pub struct Output {
    pub code: Option<i32>,
    pub stdout: String,
    pub stderr: String,
    /// Stdout was cut off at a byte cap ([`run_limited`]). The bytes kept are
    /// not a complete result.
    pub truncated: bool,
}

impl Output {
    pub fn ok(&self) -> bool {
        self.code == Some(0)
    }

    /// stdout, trimmed.
    pub fn text(&self) -> String {
        self.stdout.trim().to_string()
    }
}

/// Runs `git -C <cwd> <args>` with extra environment and a timeout. Blocking:
/// run it off the async threads. A git that cannot start is an `Err`; one that
/// fails is an `Ok` with its exit code.
pub fn run(
    cwd: &Path,
    args: &[&str],
    env: &[(&str, &str)],
    timeout: Duration,
) -> Result<Output, String> {
    run_limited(cwd, args, env, timeout, None)
}

/// [`run`], stopping once stdout passes `max_stdout` bytes. The child is
/// killed and [`Output::truncated`] is set, so a diff larger than Paseo will
/// parse does not have to be read to the end.
pub fn run_limited(
    cwd: &Path,
    args: &[&str],
    env: &[(&str, &str)],
    timeout: Duration,
    max_stdout: Option<usize>,
) -> Result<Output, String> {
    run_with_input(cwd, args, env, timeout, max_stdout, None)
}

/// [`run_limited`] with bytes written to the child's stdin (e.g. git's
/// `--stdin` revision lists).
pub fn run_with_input(
    cwd: &Path,
    args: &[&str],
    env: &[(&str, &str)],
    timeout: Duration,
    max_stdout: Option<usize>,
    input: Option<&str>,
) -> Result<Output, String> {
    let Some(_budget) = acquire_budget() else {
        return Err(format!("git {}: cancelled", args.join(" ")));
    };
    let mut command = Command::new("git");
    burrow_provider::withhold_password(&mut command)
        .arg("-C")
        .arg(cwd)
        .args(args)
        .stdin(if input.is_some() {
            Stdio::piped()
        } else {
            Stdio::null()
        })
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .env("GIT_TERMINAL_PROMPT", "0");
    for (key, value) in env {
        command.env(key, value);
    }
    run_command_limited(command, timeout, max_stdout, input.map(str::as_bytes))
        .map_err(|err| format!("git {}: {err}", args.join(" ")))
}

/// Runs a prepared command, killing it after `timeout`. Its output is read on
/// threads of its own, so a chatty child cannot fill a pipe and stall.
pub fn run_command(command: Command, timeout: Duration) -> std::io::Result<Output> {
    run_command_limited(command, timeout, None, None)
}

#[cfg(unix)]
fn kill_process_group(leader: u32) {
    let _ = Command::new("kill")
        .args(["-s", "KILL", "--", &format!("-{leader}")])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status();
}

fn run_command_limited(
    mut command: Command,
    timeout: Duration,
    max_stdout: Option<usize>,
    input: Option<&[u8]>,
) -> std::io::Result<Output> {
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        command.process_group(0);
    }
    let mut child = command.spawn()?;
    let child_pid = child.id();
    let stdin = child.stdin.take().map(|mut pipe| {
        let bytes = input.unwrap_or_default().to_vec();
        std::thread::spawn(move || {
            use std::io::Write as _;
            let _ = pipe.write_all(&bytes);
        })
    });
    let overflow = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let stdout = {
        let overflow = overflow.clone();
        let pipe = child
            .stdout
            .take()
            .map(|p| Box::new(p) as Box<dyn Read + Send>);
        std::thread::spawn(move || read_pipe(pipe, max_stdout, &overflow))
    };
    let stderr = {
        let pipe = child
            .stderr
            .take()
            .map(|p| Box::new(p) as Box<dyn Read + Send>);
        std::thread::spawn(move || {
            read_pipe(pipe, None, &std::sync::atomic::AtomicBool::new(false))
        })
    };
    let deadline = Instant::now() + timeout;
    let mut stop_reason = None;
    let status = loop {
        if let Some(status) = child.try_wait()? {
            break Some(status);
        }
        let reason = if cancelled() {
            Some("cancelled")
        } else if overflow.load(Ordering::Relaxed) {
            Some("output limit")
        } else if Instant::now() >= deadline {
            Some("timeout")
        } else {
            None
        };
        if let Some(reason) = reason {
            #[cfg(unix)]
            kill_process_group(child_pid);
            let _ = child.kill();
            let _ = child.wait();
            stop_reason = Some(reason);
            break None;
        }
        std::thread::sleep(Duration::from_millis(5));
    };
    if let Some(stdin) = stdin {
        let _ = stdin.join();
    }
    let (stdout, truncated) = stdout.join().unwrap_or_default();
    let (mut stderr, _) = stderr.join().unwrap_or_default();
    if status.is_none() {
        match stop_reason {
            Some("cancelled") => stderr.push_str("\ncancelled"),
            Some("timeout") if !truncated => {
                stderr.push_str(&format!("\ntimed out after {}s", timeout.as_secs()));
            }
            _ => {}
        }
    }
    Ok(Output {
        code: status.and_then(|s| s.code()),
        stdout,
        stderr,
        truncated: truncated || overflow.load(std::sync::atomic::Ordering::Relaxed),
    })
}

/// Reads a pipe to the end, or until `max` bytes have been passed. Setting
/// `overflow` lets the parent kill a child whose stdout will not be kept.
fn read_pipe(
    pipe: Option<Box<dyn Read + Send>>,
    max: Option<usize>,
    overflow: &std::sync::atomic::AtomicBool,
) -> (String, bool) {
    let mut bytes = Vec::new();
    let mut truncated = false;
    if let Some(mut pipe) = pipe {
        let mut buf = [0u8; 8192];
        loop {
            match pipe.read(&mut buf) {
                Ok(0) => break,
                Ok(n) => {
                    bytes.extend_from_slice(&buf[..n]);
                    if max.is_some_and(|max| bytes.len() > max) {
                        truncated = true;
                        overflow.store(true, std::sync::atomic::Ordering::Relaxed);
                        break;
                    }
                }
                Err(_) => break,
            }
        }
    }
    (String::from_utf8_lossy(&bytes).into_owned(), truncated)
}

/// A read: trimmed stdout when git succeeds with some, else `None`.
pub fn read(cwd: &Path, args: &[&str]) -> Option<String> {
    let output = run(cwd, args, READ_ONLY, DEFAULT_TIMEOUT).ok()?;
    let text = output.text();
    (output.ok() && !text.is_empty()).then_some(text)
}

/// A command that must succeed: its stdout, or its stderr as the error.
pub fn must(cwd: &Path, args: &[&str], timeout: Duration) -> Result<String, String> {
    let output = run(cwd, args, &[], timeout)?;
    if output.ok() {
        Ok(output.stdout)
    } else {
        let stderr = output.stderr.trim();
        Err(if stderr.is_empty() {
            format!("git {} failed", args.join(" "))
        } else {
            stderr.to_string()
        })
    }
}

/// Whether a git command exits 0.
pub fn succeeds(cwd: &Path, args: &[&str]) -> bool {
    run(cwd, args, READ_ONLY, DEFAULT_TIMEOUT).is_ok_and(|o| o.ok())
}

/// `None` when `cwd` is not inside a git work tree (or git is missing).
/// Blocking: run it off the async threads.
pub fn probe(cwd: &Path) -> Option<GitFacts> {
    let root = native(&read(cwd, &["rev-parse", "--show-toplevel"])?);
    // Names the branch even before the first commit; none when detached.
    let branch = read(cwd, &["symbolic-ref", "--short", "-q", "HEAD"]);
    let remote_url = read(cwd, &["config", "--get", "remote.origin.url"]);
    let main_repo_root = main_repo_root(cwd).filter(|main| !same_path(main, &root));
    Some(GitFacts {
        worktree_root: root,
        branch,
        remote_url,
        main_repo_root,
        paseo_owned: false,
    })
}

/// What a worktree has checked out, to check it out again later:
/// `refs/heads/<branch>`, or the commit of a detached one
/// (`readWorktreeHeadReference`).
pub fn head_reference(worktree: &Path) -> Option<String> {
    // Without its own, git would answer for a repository around it.
    if !worktree.join(".git").exists() {
        return None;
    }
    read(worktree, &["symbolic-ref", "--quiet", "HEAD"])
        .or_else(|| read(worktree, &["rev-parse", "--verify", "HEAD"]))
}

/// The repository's main checkout: the parent of the shared git directory
/// (`--git-common-dir`), or that directory itself for a bare repository.
pub fn main_repo_root(cwd: &Path) -> Option<String> {
    let common = read(cwd, &["rev-parse", "--git-common-dir"])?;
    let common = resolve_against(cwd, &native(&common));
    let common = canonical(&common);
    let root = if common.file_name().is_some_and(|n| n == ".git") {
        common.parent().map(Path::to_path_buf).unwrap_or(common)
    } else {
        common
    };
    Some(root.to_string_lossy().into_owned())
}

/// Git prints `C:/x` on Windows; Burrow's paths use the native separator.
pub fn native(path: &str) -> String {
    if cfg!(windows) {
        path.replace('/', "\\")
    } else {
        path.to_string()
    }
}

/// Node's `path.resolve`: absolute, with `.` and `..` folded, no symlinks read.
pub fn resolve(path: &Path) -> PathBuf {
    let absolute = std::path::absolute(path).unwrap_or_else(|_| path.to_path_buf());
    let mut out = PathBuf::new();
    for component in absolute.components() {
        match component {
            Component::ParentDir => {
                out.pop();
            }
            Component::CurDir => {}
            other => out.push(other),
        }
    }
    out
}

/// `path` resolved against `base` when it is relative.
pub fn resolve_against(base: &Path, path: &str) -> PathBuf {
    let path = Path::new(path);
    if path.is_absolute() {
        resolve(path)
    } else {
        resolve(&base.join(path))
    }
}

/// `realpath`, falling back to [`resolve`]; without Windows' `\\?\` prefix.
pub fn canonical(path: &Path) -> PathBuf {
    match std::fs::canonicalize(path) {
        Ok(real) => strip_verbatim(real),
        Err(_) => resolve(path),
    }
}

fn strip_verbatim(path: PathBuf) -> PathBuf {
    let text = path.to_string_lossy();
    match text.strip_prefix(r"\\?\") {
        Some(rest) if rest.as_bytes().get(1) == Some(&b':') => PathBuf::from(rest),
        _ => path,
    }
}

/// Paseo's `expandTilde`: `~` and `~/…` name the user's home.
pub fn expand_tilde(path: &str) -> String {
    let home = || {
        std::env::var("HOME")
            .or_else(|_| std::env::var("USERPROFILE"))
            .unwrap_or_default()
    };
    if path == "~" {
        home()
    } else if let Some(rest) = path.strip_prefix("~/") {
        Path::new(&home()).join(rest).to_string_lossy().into_owned()
    } else {
        path.to_string()
    }
}

/// Whether two paths name the same place, symlinks resolved where they exist.
pub fn same_path(a: &str, b: &str) -> bool {
    canonical(Path::new(a)) == canonical(Path::new(b))
}

/// `candidate` relative to `root` when it is inside it (`""` for the root
/// itself), comparing both as given and with symlinks resolved, as Paseo's
/// `getRealpathAwareRelativePath` does.
pub fn relative_inside(root: &Path, candidate: &Path) -> Option<PathBuf> {
    let pairs = [
        (resolve(root), resolve(candidate)),
        (canonical(root), canonical(candidate)),
    ];
    pairs
        .into_iter()
        .find_map(|(root, candidate)| candidate.strip_prefix(&root).ok().map(Path::to_path_buf))
}

/// The empty tree id in this repository's object format (SHA-1 or SHA-256),
/// for diffing an unborn `HEAD` against nothing.
pub fn empty_tree(cwd: &Path) -> Option<String> {
    let output = run_with_input(
        cwd,
        &["hash-object", "-t", "tree", "--stdin"],
        READ_ONLY,
        DEFAULT_TIMEOUT,
        None,
        Some(""),
    )
    .ok()?;
    let id = output.text();
    (output.ok() && !id.is_empty()).then_some(id)
}

/// Uncommitted work against HEAD (`git diff --shortstat HEAD` plus untracked
/// additions). `None` means git failed or its output could not be parsed, so
/// callers can keep a previously known value instead of showing a clean 0/0.
/// The untracked scan is bounded, counting at most
/// [`UNTRACKED_LINE_BUDGET`] files and skipping files over
/// [`UNTRACKED_FILE_MAX`] bytes, so a large untracked set can be undercounted.
pub fn worktree_stat(cwd: &Path) -> Option<WorktreeStat> {
    const ENV: &[(&str, &str)] = &[("GIT_OPTIONAL_LOCKS", "0"), ("LC_ALL", "C")];
    enum Tracked {
        Known(u64, u64),
        Unborn,
    }
    let tracked = match run(cwd, &["diff", "--shortstat", "HEAD"], ENV, DEFAULT_TIMEOUT) {
        Ok(output) if output.ok() => match parse_shortstat(&output.stdout) {
            Some((additions, deletions)) => Tracked::Known(additions, deletions),
            None => return None,
        },
        Ok(output) if is_unborn_head(&output.stderr) => Tracked::Unborn,
        _ => return None,
    };
    let untracked = untracked_additions(cwd, ENV)?;
    let (additions, deletions) = match tracked {
        Tracked::Known(additions, deletions) => (additions, deletions),
        Tracked::Unborn => {
            let base = empty_tree(cwd)?;
            let output = run(cwd, &["diff", "--shortstat", &base], ENV, DEFAULT_TIMEOUT).ok()?;
            if !output.ok() {
                return None;
            }
            parse_shortstat(&output.stdout)?
        }
    };
    Some(WorktreeStat {
        additions: additions.saturating_add(untracked),
        deletions,
    })
}

fn is_unborn_head(stderr: &str) -> bool {
    stderr.contains("ambiguous argument 'HEAD'")
        || stderr.contains("ambiguous argument \"HEAD\"")
        || stderr.contains("unknown revision")
}

fn parse_shortstat(text: &str) -> Option<(u64, u64)> {
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return Some((0, 0));
    }
    let tokens: Vec<&str> = trimmed.split_whitespace().collect();
    let mut additions = 0u64;
    let mut deletions = 0u64;
    let mut recognized = false;
    for pair in tokens.windows(2) {
        let value = pair[0].parse::<u64>().ok();
        if pair[1].starts_with("insertion") {
            additions = value.unwrap_or(0);
            recognized = true;
        } else if pair[1].starts_with("deletion") {
            deletions = value.unwrap_or(0);
            recognized = true;
        } else if pair[1].starts_with("file") && value.is_some() {
            recognized = true;
        }
    }
    recognized.then_some((additions, deletions))
}

const UNTRACKED_LINE_BUDGET: usize = 500;
const UNTRACKED_FILE_MAX: u64 = 1024 * 1024;
const UNTRACKED_SNIFF_BYTES: usize = 16 * 1024;

fn untracked_additions(cwd: &Path, env: &[(&str, &str)]) -> Option<u64> {
    let output = run(
        cwd,
        &["ls-files", "-z", "--others", "--exclude-standard"],
        env,
        DEFAULT_TIMEOUT,
    )
    .ok()?;
    if !output.ok() {
        return None;
    }
    let mut additions = 0u64;
    for path in output
        .stdout
        .split('\0')
        .filter(|p| !p.is_empty())
        .take(UNTRACKED_LINE_BUDGET)
    {
        let absolute = cwd.join(path);
        let Ok(meta) = std::fs::symlink_metadata(&absolute) else {
            continue;
        };
        if !meta.file_type().is_file() || meta.len() > UNTRACKED_FILE_MAX {
            continue;
        }
        let Ok(bytes) = std::fs::read(&absolute) else {
            continue;
        };
        if bytes.is_empty() || looks_binary(&bytes[..bytes.len().min(UNTRACKED_SNIFF_BYTES)]) {
            continue;
        }
        let newlines = bytes.iter().filter(|b| **b == b'\n').count() as u64;
        additions += if bytes.last() == Some(&b'\n') {
            newlines
        } else {
            newlines + 1
        };
    }
    Some(additions)
}

fn looks_binary(bytes: &[u8]) -> bool {
    if bytes.is_empty() {
        return false;
    }
    let mut suspicious = 0usize;
    for &byte in bytes {
        if byte == 0 {
            return true;
        }
        if byte < 7 || (byte > 14 && byte < 32) || byte == 127 {
            suspicious += 1;
        }
    }
    suspicious * 10 > bytes.len() * 3
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_plain_directory_is_not_a_checkout() {
        let dir = std::env::temp_dir().join(format!("burrow-git-{}", crate::ids::agent_id()));
        std::fs::create_dir_all(&dir).unwrap();
        assert_eq!(probe(&dir), None);
        let initialized = Command::new("git")
            .args(["init", "-q", "-b", "trunk"])
            .current_dir(&dir)
            .status()
            .is_ok_and(|s| s.success());
        if initialized {
            let facts = probe(&dir).expect("a checkout");
            assert!(
                facts
                    .worktree_root
                    .ends_with(dir.file_name().unwrap().to_str().unwrap())
            );
            assert_eq!(facts.remote_url, None);
            assert_eq!(facts.main_repo_root, None);
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }

    fn test_git(dir: &Path, args: &[&str]) {
        let config = std::env::temp_dir().join("burrow-git-tests-gitconfig");
        let _ = std::fs::write(&config, "");
        let output = Command::new("git")
            .arg("-C")
            .arg(dir)
            .args(args)
            .env("GIT_EDITOR", "true")
            .env("GIT_SEQUENCE_EDITOR", "true")
            .env("EDITOR", "true")
            .env("VISUAL", "true")
            .env("GIT_CONFIG_GLOBAL", &config)
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .output()
            .expect("git runs");
        assert!(
            output.status.success(),
            "git {args:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    #[test]
    fn shortstat_parses_git_words() {
        assert_eq!(parse_shortstat(""), Some((0, 0)));
        assert_eq!(
            parse_shortstat(" 1 file changed, 2 insertions(+), 3 deletions(-)\n"),
            Some((2, 3))
        );
        assert_eq!(
            parse_shortstat(" 1 file changed, 1 insertion(+)\n"),
            Some((1, 0))
        );
        assert_eq!(parse_shortstat(" 1 file changed\n"), Some((0, 0)));
    }

    #[test]
    fn worktree_stat_counts_tracked_changes_and_untracked_additions() {
        let dir = std::env::temp_dir().join(format!("burrow-git-stat-{}", crate::ids::agent_id()));
        std::fs::create_dir_all(&dir).unwrap();
        test_git(&dir, &["init", "-q", "-b", "main"]);
        test_git(&dir, &["config", "user.name", "Test"]);
        test_git(&dir, &["config", "user.email", "test@example.invalid"]);
        std::fs::write(dir.join("tracked.txt"), "one\ntwo\n").unwrap();
        test_git(&dir, &["add", "tracked.txt"]);
        test_git(&dir, &["commit", "-q", "-m", "first"]);
        assert_eq!(
            worktree_stat(&dir),
            Some(WorktreeStat {
                additions: 0,
                deletions: 0
            })
        );
        std::fs::write(dir.join("tracked.txt"), "one\nchanged\nmore\n").unwrap();
        std::fs::write(dir.join("new.txt"), "u1\nu2\n").unwrap();
        assert_eq!(
            worktree_stat(&dir),
            Some(WorktreeStat {
                additions: 4,
                deletions: 1
            })
        );
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn worktree_stat_handles_an_unborn_head_with_staged_and_untracked_files() {
        let dir =
            std::env::temp_dir().join(format!("burrow-git-unborn-{}", crate::ids::agent_id()));
        std::fs::create_dir_all(&dir).unwrap();
        test_git(&dir, &["init", "-q", "-b", "main"]);
        std::fs::write(dir.join("staged.txt"), "one\ntwo\n").unwrap();
        test_git(&dir, &["add", "staged.txt"]);
        std::fs::write(dir.join("new.txt"), "three\n").unwrap();
        assert_eq!(
            worktree_stat(&dir),
            Some(WorktreeStat {
                additions: 3,
                deletions: 0
            })
        );
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn worktree_stat_handles_an_unborn_sha256_repository() {
        let dir = std::env::temp_dir().join(format!(
            "burrow-git-unborn-sha256-{}",
            crate::ids::agent_id()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        test_git(
            &dir,
            &["init", "-q", "--object-format=sha256", "-b", "main"],
        );
        std::fs::write(dir.join("staged.txt"), "one\ntwo\n").unwrap();
        test_git(&dir, &["add", "staged.txt"]);
        std::fs::write(dir.join("new.txt"), "three\n").unwrap();
        assert_eq!(
            worktree_stat(&dir),
            Some(WorktreeStat {
                additions: 3,
                deletions: 0
            })
        );
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn worktree_stat_is_unknown_on_parse_or_git_failure() {
        assert_eq!(parse_shortstat("not a shortstat"), None);
        let missing =
            std::env::temp_dir().join(format!("burrow-git-missing-{}", crate::ids::agent_id()));
        assert_eq!(worktree_stat(&missing), None);
    }

    #[test]
    fn cancelling_kills_a_running_git_child() {
        let dir =
            std::env::temp_dir().join(format!("burrow-git-cancel-{}", crate::ids::agent_id()));
        std::fs::create_dir_all(&dir).unwrap();
        test_git(&dir, &["init", "-q"]);
        let cancel = Arc::new(AtomicBool::new(false));
        let flag = cancel.clone();
        let setter = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(80));
            flag.store(true, Ordering::Relaxed);
        });
        let started = Instant::now();
        let output = with_cancel(cancel, || {
            run(
                &dir,
                &["-c", "alias.slow=!sleep 10", "slow"],
                &[],
                Duration::from_secs(30),
            )
        })
        .unwrap();
        setter.join().unwrap();
        assert!(output.code.is_none(), "{output:?}");
        assert!(output.stderr.contains("cancelled"), "{}", output.stderr);
        assert!(started.elapsed() < Duration::from_secs(5));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn paths_resolve_like_node() {
        let base = std::env::temp_dir();
        let folded = resolve(&base.join("a").join("..").join("b").join("."));
        assert_eq!(folded, resolve(&base.join("b")));
        let inside = relative_inside(&base, &base.join("x").join("y")).unwrap();
        assert_eq!(inside, Path::new("x").join("y"));
        assert_eq!(relative_inside(&base.join("x"), &base), None);
        assert_eq!(expand_tilde("/abs"), "/abs");
    }
}
