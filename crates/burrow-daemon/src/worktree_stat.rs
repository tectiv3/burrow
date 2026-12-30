//! The workspace snapshot's `worktreeStat`: uncommitted work against HEAD.
//!
//! Kept in its own TTL cache, separate from any base-branch comparison, and
//! retaining the last known value when a later git read fails. Reads never
//! block on git: a fetch schedules a bounded background refresh and clients
//! get the update through `workspace_update`.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use burrow_protocol::directory::WorktreeStat;
use futures_util::StreamExt;

use crate::daemon::Daemon;
use crate::git;

const TTL: Duration = Duration::from_secs(15);
const REFRESH_CONCURRENCY: usize = 4;
const MAX_ENTRIES: usize = 1_000;

#[derive(Debug, Clone, Copy, Default)]
struct Entry {
    known: Option<WorktreeStat>,
    checked: Option<Instant>,
    in_flight: bool,
}

struct Due {
    id: String,
    cwd: PathBuf,
}

#[derive(Default)]
pub struct WorktreeStats {
    entries: Mutex<HashMap<PathBuf, Entry>>,
}

impl WorktreeStats {
    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<PathBuf, Entry>> {
        self.entries.lock().unwrap_or_else(|p| p.into_inner())
    }

    fn key(cwd: &Path) -> PathBuf {
        git::resolve(cwd)
    }

    /// Records a stat computed while making a workspace, so the first reads
    /// do not immediately rescan its checkout.
    pub fn remember(&self, cwd: &Path, stat: WorktreeStat) {
        let key = Self::key(cwd);
        let mut entries = self.lock();
        if entries.len() >= MAX_ENTRIES && !entries.contains_key(&key) {
            entries.retain(|_, entry| {
                entry.in_flight || entry.checked.is_some_and(|at| at.elapsed() < TTL)
            });
            if entries.len() >= MAX_ENTRIES {
                entries.clear();
            }
        }
        entries.insert(
            key,
            Entry {
                known: Some(stat),
                checked: Some(Instant::now()),
                in_flight: false,
            },
        );
    }

    /// Forces the next fetch to schedule a fresh read.
    pub fn invalidate(&self, cwd: &Path) {
        let key = Self::key(cwd);
        if let Some(entry) = self.lock().get_mut(&key) {
            entry.checked = None;
        }
    }

    fn due(&self, workspaces: Vec<(String, PathBuf, Option<WorktreeStat>)>) -> Vec<Due> {
        let now = Instant::now();
        let mut entries = self.lock();
        if entries.len() >= MAX_ENTRIES {
            entries.retain(|_, entry| {
                entry.in_flight || entry.checked.is_some_and(|at| now.duration_since(at) < TTL)
            });
        }
        let mut due = Vec::new();
        for (id, cwd, previous) in workspaces {
            let key = Self::key(&cwd);
            let entry = entries.entry(key).or_insert(Entry {
                known: previous,
                checked: None,
                in_flight: false,
            });
            if entry.known.is_none() {
                entry.known = previous;
            }
            let stale = entry.checked.is_none_or(|at| now.duration_since(at) >= TTL);
            if stale && !entry.in_flight {
                entry.in_flight = true;
                due.push(Due { id, cwd });
            }
        }
        due
    }

    fn finish(&self, cwd: &Path, result: Option<WorktreeStat>) -> Option<WorktreeStat> {
        let key = Self::key(cwd);
        let mut entries = self.lock();
        let entry = entries.entry(key).or_default();
        entry.in_flight = false;
        entry.checked = Some(Instant::now());
        if result.is_some() {
            entry.known = result;
        }
        entry.known
    }
}

/// Schedules a background refresh of every active git workspace whose stat is
/// missing or past its TTL. Never blocks the calling request.
pub fn refresh_workspaces(daemon: &Arc<Daemon>) {
    let workspaces: Vec<(String, PathBuf, Option<WorktreeStat>)> = daemon.read(|store| {
        store
            .workspaces
            .iter()
            .filter_map(|(workspace, _)| {
                workspace.git.as_ref()?;
                Some((
                    workspace.workspace_id.clone(),
                    PathBuf::from(&workspace.cwd),
                    workspace.worktree_stat,
                ))
            })
            .collect()
    });
    let due = daemon.worktree_stats.due(workspaces);
    if due.is_empty() {
        return;
    }
    let Ok(runtime) = tokio::runtime::Handle::try_current() else {
        for item in due {
            daemon.worktree_stats.finish(&item.cwd, None);
        }
        return;
    };
    let daemon = daemon.clone();
    runtime.spawn(async move {
        let results = futures_util::stream::iter(due)
            .map(|item| async move {
                let cwd = item.cwd.clone();
                let stat = tokio::task::spawn_blocking(move || git::worktree_stat(&cwd))
                    .await
                    .ok()
                    .flatten();
                (item.id, item.cwd, stat)
            })
            .buffer_unordered(REFRESH_CONCURRENCY)
            .collect::<Vec<_>>()
            .await;
        let updates: Vec<(String, Option<WorktreeStat>)> = results
            .into_iter()
            .map(|(id, cwd, stat)| (id, daemon.worktree_stats.finish(&cwd, stat)))
            .collect();
        daemon.apply(|store| {
            let events = store.set_workspace_worktree_stats(updates);
            ((), events)
        });
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    fn stat(additions: u64, deletions: u64) -> WorktreeStat {
        WorktreeStat {
            additions,
            deletions,
        }
    }

    #[test]
    fn successful_and_failed_refreshes_keep_last_known_value() {
        let stats = WorktreeStats::default();
        let dir = PathBuf::from("/tmp/burrow-stat-cache-test");
        assert!(stats.due(vec![("w".into(), dir.clone(), None)]).len() == 1);
        assert_eq!(stats.finish(&dir, Some(stat(3, 1))), Some(stat(3, 1)));

        // Within the TTL the fresh value is reused without another read.
        assert!(
            stats
                .due(vec![("w".into(), dir.clone(), Some(stat(3, 1)))])
                .is_empty()
        );

        stats.invalidate(&dir);
        let due = stats.due(vec![("w".into(), dir.clone(), Some(stat(3, 1)))]);
        assert_eq!(due.len(), 1);
        // A failed read retains the previously known value instead of showing 0/0.
        assert_eq!(stats.finish(&dir, None), Some(stat(3, 1)));
    }

    #[test]
    fn unknown_stays_unknown_when_a_read_fails() {
        let stats = WorktreeStats::default();
        let dir = PathBuf::from("/tmp/burrow-stat-unknown-test");
        assert_eq!(stats.due(vec![("w".into(), dir.clone(), None)]).len(), 1);
        assert_eq!(stats.finish(&dir, None), None);
        // The failed attempt is cached until the TTL expires or it is invalidated.
        assert!(stats.due(vec![("w".into(), dir, None)]).is_empty());
    }
}
