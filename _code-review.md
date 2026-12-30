# Code Review: Unit 4a Subagents

## Summary
Resolved: Upsert now precedes follower spawn; orphan guard (`subagents.rs:587-597`) blocks deleted-parent writes; no stale docs/files recreated. Blocking: history-seeding handoff race and unbounded `delivered` retention remain.

## Critical Issues (Blocking)
1. Retarget race duplicates rows: `follow()` aborts the old task and snapshots `delivered` (`crates/burrow-provider-pi/src/subagents.rs:516-534`), while the old `follow_loop` can already be past its await and then update `delivered` and emit timelines (`subagents.rs:1085-1096`). New follower seeds the pre-update snapshot and replays the same rows. Handoff must be serialized (await/join old task or perform snapshot+insert under one generation-checked lock).
2. `delivered` is never released on completion/prune/daemon removal; only `stop_follower` clears it (`subagents.rs:103-115`), so every finished child's full history leaks for the session lifetime.

## Required Changes
Tests cover same-path refollow and prefix retarget, but do not deterministically exercise the retarget-during-poll race or bounded-memory cleanup.

## Untested Assumptions
Tests were inspected, not executed (`cargo` unavailable in PATH). Archived parents still pass `parent_exists` and can accept late subagent events.

## Verdict
Request Changes
