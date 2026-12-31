# Burrow implementation plan — close paseo-native parity gaps

Target: latest paseo fork protocol (`../paseo` @ `bd2947f1e` / 0.23.x, wire fixture baseline commit `a6f5850a1`) and the `paseo-native` client, sole user, migrating off paseo on kefir/casa/utgard. One-way, latest-only — no backward compatibility with older protocol versions or clients.

Evidence base:
- `docs/burrow/migration-audit.md` — client-visible gaps filtered to actual usage.
- `docs/burrow/wire-conformance.md` — first conformance run of `../paseo` wire tests against Burrow (27 pass / 53 fail / 20 skip).
- `docs/burrow/compatibility.md` — current per-provider notes, latest-only.

## Decisions locked with the user

- Phase order: **P0 → P1 → P2 → P3 → P4 → P5**, each component verified and committed independently; `migration-audit.md` / `wire-conformance.md` updated per phase.
- **Permanently out of scope** (flags stay unadvertised; no stubs): deflate-raw compression codec, daemon password management / Paseo bcrypt config hash, `connectedClients`/`connectedHosts`/`daemon.clients.list`/`daemonPasswordManagement`, plugins (install/RPC/settings/plugin config), relay/pairing, `diagnostics.request`, usage reports, PR/forge/commit-graph/git mutations other than discard, `fs.file.subscribe/unsubscribe`, `file_download_token_request`, `fs.entry.rename/duplicate/delete` (no `paseo-native` call site found; revisit only if a call site appears), script tunnels, `heartbeat.live.sync`, `schedule/create target:"self"`, `fetch_agents filter.query`/`order:"attention"`/`totalCount`, `list_commands draftConfig`, `workspace.archive.inspect` (client uses `workspace.recovery.inspect`, already implemented).
- Diff-stat refresh: **filesystem watcher** (notify), recursive with entry caps and liveness canary, proper gitdir/common-dir resolution, debounced ~300ms, 15s cache invalidated on watcher events; push `workspace_update` + emit `checkout_status_update`.
- pi parity: **reimplement Paseo's pi extension semantics natively in the Rust pi adapter** (no JS extension loaded by pi).
- Terminal restart survival: **out of scope**; keep `terminalsSurviveRestart` unadvertised.
- Conformance harness: keep spawn fixture in `../paseo` (`PASEO_TEST_DAEMON=burrow`) for no-agent wire tests; port blocked agent-dependent wire tests into Burrow's Rust suite using the echo provider or a test scripted provider (does not exercise real Claude/Codex adapters — those have their own fixture tests).
- Codex feature parity: provider is disabled on kefir/casa/utgard (utgard config has claude/pi profiles, no codex provider entry). **Full Codex adapter parity deferred**; keep only the honest unavailable status / metadata fixes. Re-open if the provider is enabled.
- Approved plan lives at `docs/burrow/implementation-plan.md` (commit when approved; update per phase).
- Feature flags: added to `server_info.features` only in the same change that implements and tests the feature; never advertise stubs.

## Working rules

1. Behaviour spec is read from `../paseo` server/protocol source and `paseo-native` call sites before coding each component; do not rely on the plan's summaries for wire details. Each component's brief names the exact source files to copy semantics from.
2. Wire additions must be added to `crates/burrow-protocol` types + handlers/dispatch and covered by tests; client call sites must be cited in the commit/PR description for any handler added.
3. Per component: build (`nix develop -c cargo build --release -p burrow-daemon`), run affected `cargo test`, run the conformance file set (`cd ../paseo/packages/server && PASEO_TEST_DAEMON=burrow BURROW_BIN=/Users/fenrir/code/burrow/target/release/burrow ../../node_modules/.bin/vitest run <files> --maxWorkers=1`), update conformance/migration docs. No commit until acceptance passes.
4. Changes to `../paseo` are limited to the test fixture/harness; commit there separately (no pushes except `casa`).
5. Each subagent gets one bounded component; multi-component phases are dispatched component-by-component with a main-thread checkpoint.
6. Kill every spawned process and remove temp homes; scratch work lives in `.scratch/` (gitignored) and is cleaned up periodically.
7. Client verification on utgard names exact steps and expected observable values; no whole-screen screenshots. Where the client's decode logic can be exercised without UI, prefer a headless/fixture test.

## Pre-phase spikes (blocking, before P0/P1 code)

- **S0 (with P0 design)**: read `../paseo/packages/server/src/server/session/files/` + binary frame handling and `paseo-native` (`HostStore+MessageImages.swift`, `HostStore+HostPane.swift`, `DaemonConnection.swift`, `Transport/ChunkedReceiver.swift`, `Models/MessageImages.swift`, `AgentView.swift`) and write the exact client→daemon RPC/frame sequences for: image manifest sync, image read, file list, file read, upload (JSON + binary), image load in markdown/user messages. Deliver as `docs/burrow/compatibility.md` "Files and images" section. Also confirm the exact daemon-state guard rules (home/state roots blocked, `~` expansion, cwd-relative resolution, allowed `~/.paseo/native-message-images/v1`, uploads/attachments paths).
- **S1 (before P1 watcher)**: verify from `paseo-native` that the client consumes pushed `workspace_update`/`checkout_status_update` (not only fetches on connect), and measure watcher behaviour on macOS FSEvents + Linux inotify with nested edits, `.git`-file worktrees, entry-count caps and fallback. Record numbers in `.scratch/` and the plan doc's P1 notes before implementing.
- **S2 (before P3)**: confirm which of claude/pi/codex are enabled/used on kefir/casa/utgard (already probed: pi everywhere, claude on kefir/utgard, codex disabled everywhere) and capture provider stream fixtures needed for Claude Task/subagent mapping; identify Paseo's pi extension tests/behaviour as the oracle for the Rust reimplementation.

## P0 — Binary transport + files/images (blocking)

Components (separate dispatches):
- **P0.1 Binary frame transport**: `0x10/0x11/0x12` FileBegin/FileChunk/FileEnd in both directions with request-id correlation, per-frame/maxBytes caps, error/abort frames; **`0x31` chunked-frame receive/validation** enabled by hello `binary_chunking_v1` (no deflate-raw compression codec), closing `1002` on malformed chunk metadata, oversized frames and decompression-bomb-equivalent validation limits; advertise `binaryChunkingV1` in `server_info.features` in the same change. Specs from `../paseo` websocket/frame code + `DaemonConnection.swift`/`ChunkedReceiver.swift`.
- **P0.2 `file_explorer_request` full implementation**: `mode:"list"` entries per client model; `mode:"file"` text/binary with `ifRevision`/revision/`modifiedAt`; `~` expansion; cwd-relative resolution; daemon-state guard per S0 (blocks Burrow's state home, allows workspace paths, uploads/attachments, and `~/.paseo/native-message-images/v1`); Paseo error wording including `ENOENT`; `acceptBinary` honored.
- **P0.3 FS writes + upload**: `fs.entry.create.request` (exclusive `wx`), `fs.file.write.request` (`expectedRevision`, `expectedModifiedAt` checks), `file.upload.request` + binary follow + response `attachment.path` absolute; features `fsEntryOps`, `workspaceFileEditing`.
- **P0.4 Prompt image/file attachments**: image manifest sync against `~/.paseo/native-message-images/v1` exactly as client does (`fs.entry.create` with `~/.paseo`/nested cwd, `fs.file.write`, `file_explorer_request` read with `ENOENT` absence), attachments in `agent.create`, workspace initial agent, `send_agent_message` (non-image files too), images from other clients rendered via `item.images`/manifest; storage layout documented in `docs/burrow/compatibility.md`.

Acceptance (per component, behavioral):
- P0.1: Rust tests craft client-shaped binary frames and assert server responses/close codes; port the conformance `malformed chunk metadata ... 1002` case into Rust if it stays provider-independent; conformance `frame-compression` deflate-raw cases explicitly classified out of scope; `websocket-server.file-transfer.e2e.test.ts` binary/file cases pass (or malformed chunk test moved to Rust).
- P0.2/P0.3: Rust tests run the exact client RPC sequences from S0 against temp workspaces: create manifest dir → `file_explorer_request` read missing returns `ENOENT` → write with revision → reread new content/revision → stale `expectedRevision` rejected → upload binary → returned absolute path readable → list entries/types/sizes; traversal outside allowed roots rejected while `~/.paseo/native-message-images/v1`, uploads/attachments allowed; exclusive-create conflict; maxBytes boundary; concurrent upload/early-close.
- P0.4: Rust asserts the full manifest + attachment round-trip (image + non-image, agent.create/send/workspace-initial); one utgard client check: attach image in composer and send (prompt shows image), attach a .txt file, open Files panel → list a directory → open/edit a file and confirm the change is on disk; a second client/message shows the image sent from the other client.
- Conformance delta recorded in `docs/burrow/wire-conformance.md`.

## P1 — Diff counts

- **P1.1 Stat computation parity**: `diffStat` (merge-base vs comparisonRef + untracked, 500-file / 1-MiB caps from `checkout-git.ts`; comparisonRef resolution matching Paseo incl. base-branch source; resolve base-branch data source here), `worktreeStat` (HEAD shortstat + untracked; `0/0` for git workspaces, `null` non-git), `gitRuntime` `isDirty`/`aheadBehind`/`aheadOfOrigin`/`behindOfOrigin`, `hasUncommittedChanges`; `checkout.diff.get.request` handler (moved here); relevant workspace descriptor fields (`updatedAt`, `branch`, `baseBranch`, `metadata`, `heartbeatCount`, `parentWorkspaceId`). Spec: `../paseo/packages/server/src/utils/checkout-git.ts`, `workspace-git-service.ts`, `workspace-directory.ts`.
- **P1.2 Watcher + push**: notify-based recursive watcher with entry caps, gitignored-dir handling, `.git` file + `gitCommonDir` resolution, liveness canary and failure fallback (poll) per S1; debounce 300ms; 15s cache invalidated/forced on watcher events; push `workspace_update` and emit `checkout_status_update`; recompute after daemon git actions and turn settle; lifecycle on workspace create/archive/delete.

Acceptance:
- P1.1 Rust tests compare every case against real `git diff --shortstat` ground truth in temp repos: clean, modified, untracked, staged, renamed, binary, mode-only, branch ahead of base (merge-base), detached/no-upstream, caps at boundary; `worktreeStat` null/0; `checkout.diff.get` response matches.
- P1.2 test: save a file in a nested dir → `workspace_update` arrives with counts equal to `git` ground truth for that exact mutation; `checkout_status_update` emitted; worktree (`.git` file) repo works; watcher failure falls back; cache invalidation proven by edit inside the TTL window.
- Client check on utgard: create/modify a file → sidebar counts move to the expected numbers; toggle `diff.uncommittedOnly` off → branch diff count appears; agent edits a file → counts change without reconnecting.

## P2 — Missing daily-use handlers (one component per dispatch)

- **P2.1 Workspace scripts**: discover scripts from `paseo.json` (match Paseo), descriptor `scripts` populated, `workspace.script.list/start/stop.request` (client's dynamic `workspace.script.\(action)`), `workspace.setup.run.request`, `script_status_update` pushes; process group supervision/kill on stop, daemon shutdown, workspace delete. Tests assert spawned process exists with cwd/env, stop kills the group (process gone), status pushes started/stopped, UI no longer hides scripts.
- **P2.2 Orchestration skills installer**: vendor Paseo's bundled skill assets (`../paseo/skills`) using `../paseo/packages/server/src/server/orchestration-skills` as spec; implement `agent.skills.get_status/reconcile/uninstall/save_selection.request` writing/removing SKILL.md bundles under the four roots (`~/.agents/skills`, `~/.claude/skills`, `~/.gemini/config/skills`, `~/.codex/skills`), selection persisted in Burrow config; tests assert files on disk and status response. (No dependency on pi reimplementation.)
- **P2.3 Claude slash commands**: `list_commands_request` listing real Claude commands (from Paseo's discovery path); for providers without implemented discovery return their honest supported set (no fake list) and keep the client graceful. Per-provider command listing lands with each provider in P3.
- **P2.4 `agent.fork_context.request`**: implement Paseo's exact response shape (`../paseo/packages/server/src/server/session.ts:11545-11590`): `attachment`, `itemCount`, `boundaryCursor`, `boundaryMessageId` (client `HostStore.swift:1305-1310`, `AgentView.swift:424`), sendable through P0's attachment path; tests assert exact fields, attachment content covers conversation to boundary, round-trips through a new agent.
- **P2.5 Git discard**: `checkout.discard_changes.request` + `checkoutDiscardChanges` flag; tests assert actual working-tree files restored/removed and `git status` for modified/staged/deleted/untracked/renamed/binary/mode-only cases per Paseo's discard rules.
- **P2.6 Workspace state handlers**: `workspace.pin.set`, `workspace.clear_attention`, `workspace.mark_unread`, `workspace.base_branch.set` (only if client call site confirmed in S0/brief; drop if none), `workspace.archive.undo`; flags `workspaceArchiveUndo`, `workspaceMarkUnread`, `workspaceBaseBranch`; tests assert persisted record + `workspace_update` push and undo restores worktree + agents.
- **P2.7 Core session/workspace correctness**: `agent.create.request` `idempotencyKey` dedupe (duplicate returns same agent); workspace status buckets parity (root non-background agents + provider-subagent/terminal folding, `statusEnteredAt`, `heartbeatCount`); advertise `agentDetach` once the existing `agent.detach.request` handler is tested to parity; `managed_directory` workspace source (verify client call site; else classify out of scope); accept the two event-subscribe names without `unknown_schema` (`agent.background_work.update` handled by P2.9; `plugin.notification` accepted, never emitted); `activity_log` emission only if client subscribes/calls (verify call site).
- **P2.9 Background work**: implement `agent.background_work.list.request`/`stop.request` and `agent.background_work.update` event/subscription (list live background work, stop requested work, push updates) and advertise `agentBackgroundWork`/`agentBackgroundWorkStop`; tests assert list/stop changes live state and pushes updates.

Acceptance per component: behavioral assertions on real state as named above + conformance cases touching that handler; manual utgard check per user-facing component (scripts start/stop in UI, slash menu shows commands, fork creates chat with history, discard button removes changes, pin/unread update sidebar).

## P3 — Provider parity (split; one bounded component per dispatch)

Order inside P3 (each component committed separately):
- **P3.1 pi core semantics** (Rust, no JS extension): system prompt parity (`--append-system-prompt` equivalence), MCP server registration, user entry capture, model metadata/thinking descriptions. Oracle: `../paseo` pi extension source + its tests/fixtures, with comparison tests over the same pi fixture sessions (fixture capture in S2).
- **P3.2 pi rewind**: `agent.rewind.request` for pi implemented via provider session state and replacing the daemon timeline; capabilities `supportsRewind*` truthful; tests assert daemon timeline replaced and provider session state matches Paseo's rewind oracle.
- **P3.3 pi commands + session listing/import**: extension commands surfaced through `list_commands_request`; pi session listing/import matching Paseo; tests assert command list matches fixture and import creates an agent.
- **P3.4 pi ask-user/todo/goal adapters**: combined ask-user question with comment mapping; todo/goal extension adapters; tests via pi fixture streams.
- **P3.5 Claude subagent mapping**: stop dropping `parent_tool_use_id` frames; emit `provider_subagents` events/timeline via `subagents.rs`; capture real Claude CLI fixtures for task/stream events (prerequisite task in S2); tests assert subagent objects/timeline from recorded fixture and `agent.provider_subagents.list/timeline.get` responses; manual check: Claude Task shows a subagent pane on utgard.
- **P3.6 Claude rewind**: implement `agent.rewind.request` for Claude and advertise `supportsRewindConversation/Files/Both` matching `../paseo/packages/server/src/server/agent/providers/claude/agent.ts:525-527`; tests assert timeline replacement + provider session state. If implementation blocks on provider capability, record the deferral explicitly in docs rather than hiding via missing capability flag.
- **P3.7 Provider metadata + honest capability flags**: `AgentSnapshot.features`/`AgentSnapshotPayload.features` real; `list_provider_features_request`; unavailable provider status `"unavailable"`; model/mode descriptor drift (`icon`/`colorTier`/metadata); provider snapshot cache fields (`notModified`/`snapshotHash`/`fetchedAt`); `AgentCapabilities`/snapshot fields the client decodes (`options`, `controls`, `localWaitingOn`, `nextTurnPending` as applicable).
- **P3.8 Refresh reconcile**: `refresh_agent_request` rehydrates provider history (timeline replace) matching Paseo; test with a provider fixture whose history changed after timeline creation.
- Codex: metadata/unavailable status fixes only (in P3.7); full Codex parity (subagents, Plan/Speed, commands, images, async questions) stays deferred until the provider is enabled.

Acceptance: provider fixture/CLI tests per component as named; `docs/burrow/compatibility.md` updated; utgard manual checks: pi chat + rewind + commands + skills settings flow; Claude chat + Task subagent pane + rewind; provider settings shows unavailable status correctly. No agent-dependent behavior claimed from the echo/scripted conformance suite.

## P4 — Terminal semantics + protocol odds

- **P4.1 Terminal semantics + flags** (from conformance §5): honor client-supplied `terminalId`; `trm_<16 hex>` ids; reject duplicate ids with `terminal_id_in_use` including concurrent creates; remove terminal from list before `kill_terminal_request` success; missing-command error wording `<cmd>: command not found`; terminal activity/attention states (`activity` non-null transitions + `terminal_attention_required` emission) matching client decode; advertise `terminalCreateWithId`; implement workspace-less terminal listing across workspaces (including script-owned terminals, coordinating with P2.1) and advertise `terminalCollection`. Tests assert each rule, including race (two creates same id), kill-then-list ordering, and collection listing shapes from the conformance tests.
- **P4.2 Protocol/config odds**: `set_daemon_config_request` policy: accept and round-trip unknown/out-of-scope keys (e.g. `pluginsEnabled`) instead of erroring/silently dropping, so client settings saves work; keep `MutableDaemonConfigPatchSchema` type checks for known fields; test round-trip. `client_heartbeat`/`register_push_token` field gaps only where client sends them (verify call sites). `checkout.refresh.request` if client calls it (verify call site in P2/P1 brief; drop if none).
- **P4.3 Daemon config runtime consumers**: implement and test the settings the client exposes that map to existing behavior — `agents.providers` enable/disable → provider availability; `appendSystemPrompt`; `mcp.injectIntoAgents`; `idleRuntimeCleanup`; `enableTerminalAgentHooks`. Explicitly deferred with rationale (not silently inert): `autoArchiveAfterMerge` (no PR/merge actions exist to trigger it), `browserTools` (browser automation surface not in scope), `metadataGeneration` (needs a metadata/title generation pipeline design — backlog). Each implemented toggle tested by changing config and observing the behaviour.
- Conformance disposition table for terminal-workspace-sdk / owned-subscriptions-client failures: each failing test enumerated with resolved or out-of-scope classification (plugins/`set_daemon_config` test etc.).

Acceptance: Rust tests for each terminal rule; conformance rerun with each in-scope failure resolved and out-of-scope ones listed in `wire-conformance.md`; utgard client check: terminal create/kill/rename/attention, settings save round-trip.

## P5 — Test consolidation + standing gate

- Port remaining blocked agent-dependent wire tests into `crates/burrow-daemon/tests/` using echo or a shared scripted test provider (file-transfer timeline framing, oversized-message send failure, client-activity, owned subscriptions where behavior is provider-independent); deterministic, no external CLIs.
- Document exact conformance invocation + pinned `../paseo` fixture commit (`a6f5850a1`) in `docs/burrow/wire-conformance.md`; keep fixture changes limited to harness.
- Refresh `docs/burrow/migration-audit.md` to closed/still-open table. Backlog (not in this plan): emitted-frame schema oracle, deferred Codex parity, deferred terminal restart survival, optional endpoints listed under permanent exclusions.

Acceptance: `cargo test --workspace` covers ported scenarios; final conformance run recorded; audit doc matches actual state.

## Risks / unknowns (resolved at the named spike, not during implementation)

- S0 determines exact file-access guard rules and all image/upload RPC sequences before P0 coding. Confirm image read route (`MarkdownImage`/`hostFileReader` cwd/path split) in S0.
- S1 determines whether a watcher is viable and whether client consumes push updates before P1.2.
- S2 captures provider fixtures and confirms enabled providers before P3; verify client call sites for conditional P2.6/P2.7 endpoints, `agent.background_work.*` usage, and feasibility of `browserTools`/`metadataGeneration` (record deferrals explicitly if infeasible).
- Conformance tests in `../paseo` are a frozen reference at `a6f5850a1`; changes there are harness-only.
