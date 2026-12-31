# Compatibility between Burrow and Paseo

Burrow speaks Paseo daemon protocol v1 against the **current Paseo fork HEAD** (`../paseo`, `packages/protocol` 0.23.x) for the
**paseo-native** client. **Latest only**: no backward compatibility with older Paseo versions, Crusteo or Reef, and no legacy clients.
Claims are checked against this tree's Rust adapters/daemon and 0.23.0 schemas, with tests in `crates/burrow-daemon/tests` and provider
crates; `crates/paseo-protocol` is the generated 0.23.0 sidecar. Client-visible parity audit and gap list:
[migration-audit.md](migration-audit.md).

## Claude

The adapter (`crates/burrow-provider-claude`) runs `claude` in stream-json control mode as Paseo's Agent SDK does: streamed
text/reasoning, tool calls, `can_use_tool` permissions, `AskUserQuestion`, plans (`ExitPlanMode`), steer, interrupt, resume, transcript
history, `modelUsage` context meter.

- **Task/subagent traffic is dropped**: frames with `parent_tool_use_id` are ignored (`session.rs:732-735`); `providerSubagents` exists
  but only pi emits subagent events, so Claude subagent panes stay empty.
- Models come from a no-message `claude -p ... initialize` probe (aliases folded, fixed-manifest fallback, Burrow context-window
  table); entries carry `version`/`installKind` and running agents `cli {version, newerInstalled}` (idle ones restart next prompt,
  `restart_superseded`).
- `CLAUDE_CODE_ENTRYPOINT=Burrow`; `default` mode falls back to `manual` when refused and maps back; a token file is given as
  `CLAUDE_CODE_OAUTH_TOKEN`.

## Codex

The adapter (`crates/burrow-provider-codex`) runs `codex app-server` per agent following the current fork's mapping (checked against
codex-cli 0.162.1): modes `auto`/`auto-review`/`full-access`, `model/list`, `codex-turn-N`, streamed text/reasoning, `shell`,
`apply_patch` as `edit`, MCP, `web_search`, plans/todo, `request_user_input`, approvals, `runtimeInfo`, `lastUsage`.

- **Turn numbering** continues across restarts (Paseo restarts `codex-turn-0` per process); **thread start** is background, so
  `thread_started` can arrive during the first turn.
- **Not offered:** Speed and Plan features (no plan mode or plan approvals; default service tier only), slash commands (`/compact`,
  `/goal`, skills), "applies next turn" notices, archiving the thread.
- **Not mapped:** subagent threads (`provider_subagent` notifications dropped), image items and MCP image results, asynchronous
  questions, terminal interaction rows.
- **Other:** `persistence.metadata` lacks Codex extras (`threadId`, `thinkingOptionId`, `systemPrompt`); permission ids are
  `permission-<uuid>`; resume uses `excludeTurns`; `serverRequest/resolved` withdraws any pending request. Under Burrow's macOS sandbox
  Codex's sandbox is off and `read-only` is refused.

## pi

The adapter (`crates/burrow-provider-pi`) drives `pi --mode rpc` as Paseo's pi provider does (pi 1.0.3): `get_available_models` at
daemon start, `--model`/`--thinking`/`--session`, timeline items, extension dialogs as question requests (`kind: "question"`),
`clear_queue` then `abort` interrupts, `thread_started`.

- **Turn ids** are `foreground-turn-N` (Paseo UUIDs). Usage comes from `get_session_stats` on `turn_completed` with `lastUsage` (Paseo
  updates separately and polls every 3 s); `user_message` uses the client message id; `persistence.nativeHandle` is pi's session id
  (Paseo the session file).
- **No Paseo pi extension:** Paseo loads its extension for system prompt, MCP servers, user entry capture and rewind. Burrow writes
  only one registering MCP servers; system prompt uses `--append-system-prompt`. Burrow therefore has no rewind, orchestration skills,
  extension commands or `list_commands` content, and no pi session listing/import.
- **Unported extension adapters:** `pi-ask-user`'s combined question with a comment is unmapped as a combined form (plain questions; an
  optional comment/input placeholder becomes an allow-empty response), as are todo/goal extensions and `pi-mcp-adapter` names.
- Model metadata/thinking descriptions are absent; `/compact` and `/autocompact` go as typed. Pi's subagent extension is
  bridge-tracked; pi is the only provider emitting subagent events.

## Antigravity

The `antigravity` provider runs `agy --dangerously-skip-permissions acp` through the shared ACP client, offered when `agy --version`
prints `x.y.z` >= 1.5.31 (`--agy-bin`, `--no-agy`).

- **Models/modes:** `agy models` (effort in the id, e.g. `gemini-4-neon-high`), read at startup and when a session starts with none;
  model changes apply at once. Only `full-access` is offered.
- **Turn messages:** join at any point, read after agy's current step. agy answers the running `session/prompt` with `end_turn` when
  another joins and continues under the new one; Burrow treats that as read and ends the turn with the last prompt's answer. No
  question cards; agy asks in reply.
- **Timeline/tools:** assistant deltas keyed by agy's step id; tool calls use agy's names, MCP calls `mcp__<server>__<tool>`, edits
  carry replacement text, relayed subagent calls are left out; internal errors reported as text in a good turn fail it.
- **Prompt/MCP/plugins:** system prompt via `_meta.antigravity.systemPrompt`; `mcpServers` and `_meta.antigravity.eagerMcpServers`
  carry Burrow's server; legacy plugin files under `~/.gemini/config/plugins/burrow/` are removed when exactly as written.
- **Interrupt/resume/persistence:** `session/cancel` ends the turn while the CLI keeps running; resume tries `session/resume` then
  `session/load`, failing the prompt with the reason rather than starting an empty conversation. `sessionId` is agy's id; usage per
  turn on `turn_completed`, context meter from `usage_update` summed over joined messages. Turn ids `foreground-turn-N` (Paseo UUIDs).
  If agy is not signed in, the agent is created and its first prompt fails with Paseo's sign-in message (Paseo fails the create).
  Checked with agy 1.5.32 and 1.6.0.

## Cursor (ACP)

Paseo adds Cursor as a custom ACP provider (`cursor-agent acp`); Burrow offers it when `cursor-agent` is on PATH (`--cursor-bin`,
`--no-cursor`) through its shared ACP client.

- **Catalog:** a startup probe (`initialize`, `session/new` in home) reads `cursor/list_available_models`; modes are the session's
  (`agent`, `plan`, `ask`), no default. Burrow adds `full-access` (`cursor-agent --force acp`, Cursor's `agent` mode), selectable only
  at creation; a session started otherwise refuses/hides it. Snapshots say `loading` until the probe ends, then push
  `providers_snapshot_update`.
- **Agents/timeline/settings:** turn and permission ids are UUIDs; snapshot modes, `runtimeInfo` and inner `provider: "acp"` follow
  Paseo. Text/thought chunks, merged tool calls, plans as `todo` items and canceled calls follow Paseo; Cursor gives no message ids so
  each gets a UUID. Mode/model/thinking apply via `session/set_mode`, `session/set_model`, `session/set_config_option` before the first
  prompt; selecting a model changes Cursor's CLI default. After restart `session/load` replays the conversation, which Burrow does not
  show or keep again.
- **MCP calls** are called `mcp__<server>__<tool>` (Cursor `rawInput`, Gemini/OpenCode titles) where Paseo names them `other`.
- **Differences:** an unloadable session is replaced by a new one (Paseo fails the load); a refused mode/model/thinking is logged and
  skipped (Paseo fails create); `runtimeInfo.provider` is always `cursor`; replayed `session/load` tool calls are not kept, so later
  cancels never mark them canceled. Not yet: `auto_accept`, Cursor `fast`, slash commands (`available_commands_update`). Checked with
  `cursor-agent` 2026.10.01.

## OpenCode and Gemini (ACP)

- **OpenCode**, `opencode acp` (`--opencode-bin`, `--no-opencode`): id/label `opencode`/`OpenCode`. Paseo drives OpenCode through
  `opencode serve` and its HTTP API instead, so timeline, models and resume are not Paseo's; an OpenCode agent made under Paseo does
  not resume under Burrow.
- **Gemini**, `gemini --acp` (`--gemini-bin`, `--no-gemini`): id/label `gemini`/`Gemini`. Paseo has no Gemini provider; there it is a
  custom ACP provider with the same command.
- Models and modes come from the probe session, no default mode (checked OpenCode 1.18.33, Gemini CLI 0.64.0).

## Agent tools (MCP)

Burrow gives Claude, Codex, pi and ACP agents the `paseo` MCP server with the current Paseo fork's `paseo-tools.ts` catalogue; agents
get the agent-scoped catalogue, other clients the top-level one.

- **Handoff:** Claude `--mcp-config` beside user servers; Codex `config.mcp_servers` on `thread/start`/`thread/resume`; pi via a Burrow
  extension calling `pi.registerMcpServer` (user `mcp.json` untouched); ACP `mcpServers` on `session/new`/`load`/`resume` (HTTP when
  allowed, else stdio `burrow mcp-bridge` with the agent token in its environment); Antigravity also
  `_meta.antigravity.eagerMcpServers`. ACP tool rows are named `mcp__<server>__<tool>`.
- **Server/tokens:** loopback `127.0.0.1` on its own port with `Host` checked; each agent entry has its own bearer token naming the
  caller; top-level clients use `<home>/mcp-token` (owner-only, kept across restarts); missing/unknown tokens are refused.
- **Served (32 of Paseo's 40):** `list_hosts`, `create_workspace`, `list_workspaces`, `archive_workspace`, `rename_workspace`,
  `create_agent`, `send_agent_prompt`, `get_agent_status`, `get_agent_activity`, `list_agents`, `cancel_agent`, `archive_agent`,
  `kill_agent`, `update_agent`, `set_agent_mode`, `list_pending_permissions`, `respond_to_permission`, schedule/heartbeat tools,
  `list_providers`, `list_models`, `list_profiles`, `inspect_provider`.
- **Scoping:** caller creations are its children in its workspace, paths resolve against its directory, `list_agents` defaults there,
  heartbeats are its own, and `send_agent_prompt` steers as a message from it, answered at admission; `list_agents` also
  accepts/returns `workspaceLabels`.
- **Finish notices:** `notifyOnFinish` follows the fork's `finish-subscriptions` rules (error/close/cancel/permission as they happen;
  `finished` at turn end; watch pending work until settled or 24 h; a child that reported itself is not told). Subscriptions persist in
  `finish-subscriptions.json`, replacing earlier ones for the caller/child; notices go under `<subscription>:final` or
  `<subscription>:permission:<request>`, never unarchiving the caller; `wait_for_finish` waits for queued work first; a Stop answers
  once the queue is on disk.
- **Not served:** terminal tools, workspace script tools, `speak`, pull-request checkout, provider features in create/update,
  cross-host actions without a routed fleet. Paseo's two-second agent-message batching is not done; messages are delivered at once.

## Importing a session

Burrow supports Paseo's Import session flow for **Claude and Codex only**; other providers list nothing and import is refused
("Provider 'x' does not support importing sessions"). `burrow-daemon/tests/import_sessions.rs` and provider unit tests cover it.

- **Listing:** `fetch_recent_provider_sessions_request` takes `providers`, `cwd` (symlinks resolved), `since`, `query` (name, prompt or
  folder name, any case), `limit` (1–200), newest first. Active agents' sessions are excluded and counted in
  `filteredAlreadyImportedCount` (archived ones listed); failures go in `providerErrors`; empty keys omitted.
- **Records:** Claude transcripts read first lines and the last 512 KiB (earlier prompts in very long transcripts are not shown as
  latest); named by `/rename`, else summary, else first prompt, slash commands as typed, id = transcript filename (`claude --resume`).
  Codex `thread/list` is asked for the folder and filtered again; named by its name else preview.
- **Importing:** `import_agent_request` answers a `status` frame (`agent_resumed` or `agent_create_failed` with reason). The agent
  starts `closed` with the conversation as timeline (no CLI starts); its first prompt resumes the session. It joins the requested
  workspace or the folder's workspace (made with project if missing), named by `/rename` (Claude) or first prompt; an archived agent
  comes back in place of a new one.
- **Differences:** a session whose folder is gone is refused ("Working directory does not exist or is not a directory: <cwd>"); an
  archived workspace is not brought back (a new one is made); a failed import sends no `activity_log` entry.

## Provider switching

Burrow ported Paseo's switch (`agents/switch.rs`), advertises `features.providerSwitching`, and keeps conversations across providers.

- **Request/response:** `agent.provider.switch.request {agentId, provider, model?, modeId?, thinkingOptionId?, providerOptions?, text,
  messageId, images?, activeTurnBehavior?: "queue"}` answers `accepted` once the first turn on the new provider starts; queued answers
  `deliveryStatus: "queued"` and `messageId` (asked to, or behind messages queued for the old provider, which go first); otherwise
  refused with Paseo's words.
- **Retries/images:** one request per `messageId` at a time; receipts kept for the last 256 switches (completed retry accepted again
  and starts nothing; pending retry `agent_request_outcome_unknown`; different content `agent_request_key_conflict`). Images are inline
  then `uploaded_file` image attachments from `<home>/uploads` (<= 50 MB), in order.
- **Started means taken:** Codex once `turn/start` answers or `turn/started` names it; Claude once in the prompt input; pi once
  `prompt` answers or a run starts; ACP on output/tool/plan/permission/answer. A refused/lost prompt fails without starting; a held
  failed batch stays queued.
- **The move:** the new session opens first (self-opening Codex/ACP waited on until it names itself or fails); under the old session's
  event lock it is checked, rows flushed, it goes without closing the agent, and a `provider_switch` row records the new
  provider/model/mode/thinking (nothing inherited; old session in `previousSessions`). The next prompt carries the last 80 projected
  entries in whole turns as text ahead of it (`handoff.rs`), repeated until a turn is taken up. A queued switch released during a turn
  cuts it off (`canceled`, cause `switch`).
- **Timeline/settings:** `activeSegmentStartSeq` is the latest `provider_switch` row seq (0 if none); the row opens a whole-turn page
  and stops tool-call folding across it; clients without `timeline_provider_switches` get none. `expectedProvider` on
  `set_agent_mode/model/thinking_request` refuses changes during a switch or when on another provider.
- **Crash/differences:** the switch is saved with where the timeline ended; at next start a later `provider_switch` row moves the
  record (closed), one without is dropped. Claude/pi name their session only at first turn, so `toSessionId` is null; no rewinds;
  provider options pass to nothing; a new session taking over 60 s fails; an ACP error before acting is a refusal; a switch is under
  way from when its prompt turn is sent. Where Paseo's code and e2e test disagree, Burrow follows the code: a held message goes first,
  to the provider it was sent for.

## The host queue on the wire

- **Sync:** `agent.queue.sync.request {args: {agentId}, subscribe?: {}, sync?: {epoch, afterSeq}}` answers `{sync: {mode, epoch,
  headSeq, reason?}, snapshot | delta, subscriptionId?, error}` with `QueuedAgentMessagePayloadSchema` items and `meta: {held}` on one
  sequence. Same-epoch cursors get changes since (last 5,000 removals kept); others get a snapshot. Later changes are
  `agent.queue.update {subscriptionId, epoch, prevSeq, seq, event: {upserts, removals, meta?}}`; the epoch is per start and
  `subscription.release.request` ends it. Entries carry no attachments.
- **Withdraw/promote** answer `withdrawn`/`promoted` (`not_found`/`already_dispatching`) after saving; promote sends a message and
  everything queued before it with `steer`/`interrupt`.
- **Receipts/behaviours:** messages admitted to the queue (except a person's steer/interrupt) answer at admission with `deliveryStatus:
  "queued"`, `messageId`, `activeTurnBehavior`, `guidance`; retries get the same receipt. A person's steer/interrupt answers with
  `turnId` once it has a turn. An agent message without a behaviour steers (queued behind a non-steering provider), a person's
  interrupts. Burrow's CLI and `paseo-client` send `agent_active_turn_behaviors`.

## Agent message markers

Non-plain prompts use Paseo's marker form: raw text first (leading whitespace removed), a blank line, then `<paseo-message kind="…"
message-id="…" [source-agent-id="…"] [source-server-id="…"] [source-agent-title="…"] [event="…"] [source-url="…"] length="N"/>`, with
`N` the UTF-16 length and XML-escaped attributes in order.

- **Kinds:** `agent-message` (`source-agent-title` when known), `agent-notification` (`event`: `finished`, `errored`,
  `permission-required`, `closed`), `user-message` (only when sharing a prompt or holding marker syntax), `schedule`,
  `change-request-update` (Paseo only); outside messages (`burrow send --from`) are `agent-message` from `external:<name>`. Batches are
  marked and joined by a blank line, read from the end by each `N`.
- **Timeline rows:** `agent_message` tool call (`callId` `paseo-agent-message:<message id>`, `agentMessage: {event: "message", sender:
  {id, serverId?, title?}, text}`); notices as plain calls `agent_finished`/`agent_errored`/`agent_needs_permission`/`agent_closed`
  (`detail: {type: "plain_text", label: <sender title else id>, text, icon: "bot"}`); `user_message`; `heartbeat`.

## Workspace labels

`features.workspaceLabels` is advertised; requests follow Paseo's `workspace-labels/` service: `workspace.label.list.request`
(`subscribe`/`sync`), `workspace.label.assignment.set.request {workspaceId, label: {name, color}, assigned}`,
`workspace.label.update.request {name, newName?, color?}`, `workspace.label.delete.request` and `.delete.inspect.request`.

- Labels have no ids; names compare case-insensitively with whitespace collapsed and store trimmed; colours are Paseo's ten names
  (others do not validate). Assigning a missing label makes it at the catalog end; an existing label keeps its name/colour; renaming
  onto another is refused (`workspace_not_found`, `label_name_empty`, `label_not_found`, `label_name_taken`).
- Pushes go to every label subscription (`workspace.label.update` upsert/remove with `generation`/`seq`); changed workspaces get
  `workspace_update`. Cursors read a 256-change journal folded as Paseo folds it; an older/foreign cursor gets the catalog. Descriptors
  carry `labels` in assignment order (omitted when empty). Persistence: `workspace-labels.json` plus workspace records.
- **Differences:** catalog and registry are two files (a crash can leave a new label unassigned or a deleted one shown); journal
  generation is the shared directory generation; a `sync` cursor missing `generation`/`afterSeq` reads as no cursor (Paseo refuses
  malformed).

## Projects and workspaces

Advertised: `projectAdd`, `stableProjectIdentity`, `projectCreateDirectory`, `projectRemove`, `workspaceMultiplicity`; handlers follow
Paseo's provisioning, worktree and project-key services.

- **Projects/folders:** root is the folder as given (`~` expanded, resolved), kind `git`/`non_git`; existing folders update
  (`project.update`), no `git init`; missing folders answer `directory_not_found`, `project.create_directory` returns Paseo's refusal
  codes and removes an unregistered folder. Keys use `deriveProjectKey` (`remote:<host>[:<port>]/<path>` with `#subdir:<path>`, else
  `host:<serverId>:<real path>`). Folder search follows Paseo's ranking, skips `~/Library` on macOS, uses a round-robin walk with
  shared slots and no cache.
- **Workspaces/worktrees:** `workspace.create.request` never reuses a workspace. A `directory` source makes a
  `local_checkout`/`worktree` named after its branch; a `worktree` source cuts from `cwd`'s checkout: `action: "checkout"` checks
  out/fetches `refName` (or `<name>-1` if taken), otherwise branches off `refName`, `baseBranch` or default (`origin/HEAD`, `main`,
  `master`). The record carries `worktreeSlug`, `gitRuntime.isPaseoOwnedWorktree: true`, `baseBranch`; creation phases bump `revision`,
  push `workspace.create.update` when subscribed and answer `failed` with `failedStage`/`outcomeUnknown`; `idempotencyKey` dedupes in
  memory. Worktrees live at `<home>/worktrees/<hash>/<slug>` or `--worktrees-root` (Paseo's eight base-36 SHA-256 digits of the main
  checkout path); metadata is `<git dir>/paseo/worktree.json` plus `paseo.json` when git did not bring one. `agent.create` git options
  (`git`, legacy `worktreeName`, `worktree`) make a worktree, branch off or switch in the checkout (refusing uncommitted changes);
  `callerAgentId` joins the caller's workspace. With a `workspaceId` Burrow keeps the agent's `cwd` (Paseo moves it); without one
  Burrow reuses the directory's workspace (Paseo makes a new one).
- **Setup:** `paseo.json` `worktree.setup` runs via `bash -c` (PowerShell on Windows) with Paseo's `PASEO_SOURCE_CHECKOUT_PATH`,
  `PASEO_ROOT_PATH`, `PASEO_WORKTREE_PATH`, `PASEO_BRANCH_NAME`, `PASEO_WORKTREE_PORT`; first failure stops the rest. Progress goes to
  `workspace_setup_progress`; `workspace.setup.status` answers the last snapshot.
- **Archiving/recovery:** `archive_workspace_request` archives agents then workspace, pushes removal (and `emptyProject`), removes a
  Burrow-made worktree once unused (`worktree.teardown`, `git worktree remove --force`, retries, prune; branch stays); teardown has a
  60 s deadline (`worktree.teardownTimeoutMs`), failures leave the folder (`directoryLeftBehind`). Without `force` Burrow keeps nested
  worktrees, checks uncommitted changes and ignores copied `paseo.json`. `workspace.recovery.inspect/restore` restores the workspace,
  archived agents and removed worktree on its branch/commit (`refs/burrow/archived/<id>`). Archive collections:
  `workspace.archive.list`, `fetch_agent_history_request` (`archivedOnly`, `excludeSubagents`, `search`, `archived_at`) and
  `workspace.archive`/`agent.archive` syncs of the latest 100. `project.remove.request` archives open workspaces, leaves files, forgets
  the project, accepts unknown ids, pushes removals then `project.update`.
- **Not implemented:** change-request checkout/forge search; no model call for first-agent title or branch naming; setup reports per
  command start/end only; `worktree.terminals`/service scripts do not apply; in-memory workspace receipts (`workspaceRequestReceipts`,
  `creation.subscribe.request` unserved); no `archivingAt` push; `paseo_worktree_archive_request` and `workspace.archive.undo`.

## Prompt images

Burrow keeps prompt images in the daemon state home at `<home>/attachments/<sha256>.<ext>` and records them on every `user_message`
timeline item (live `agent_stream` and fetched history) as Paseo's `UploadedImage[]`:
`images: [{id, fileName, mimeType, size, path}]` (`id` `upload_<uuid>`, `fileName` `image.<subtype>`, absolute `path`). Inline
`images` and `uploaded_file` attachments with `role: "image"` become provider image blocks; uploaded images are read from
`<paseoHome>/uploads` (and legacy `<home>/uploads`) with Paseo's validation and error wording. Non-image attachments (`uploaded_file`,
`text`, forge change-request/issue, `review`) are normalized per `AgentAttachmentSchema`, rendered as provider text per Paseo's
`renderPromptAttachmentAsText`, persisted in queued messages across restarts, and kept on the user message as `attachments` for
clients that render files. `file_explorer_request` serves a kept image at its emitted path; the Burrow home `attachments` leaf is an
allowed readable root when it lies inside daemon state. Burrow does not write the `native-message-images` sidecar manifest. Reply
Markdown image links to PNG/JPEG/GIF/WebP (<= 8 MB) inside the workspace, temp or provider picture folders are copied there and
repointed. `fsEntryOps`, `workspaceFileEditing`, `fileByteWrites` and `uploadedImageAttachments` are advertised.

## Schedules

`schedule/*` (`create`, `list`, `inspect`, `logs`, `pause`, `resume`, `delete`, `run-once`, `update`) follows Paseo's service: `every`
N ms or five-field cron in an IANA time zone, one run at a time, missed slots skipped, interrupted runs failed at next start. Agent
targets get the marker-headed prompt and a `heartbeat` call; new-agent targets get a workspace, labels and archive after the run.
Schedules live in `<home>/schedules/<id>.json`; gaps: `self` target rejected, no `heartbeat.live.sync`.

## Deleting agents

`delete_agent_request` removes the exact id (record/timeline), closes a running session without interrupt, leaves provider session
files, and replies `agent_deleted {agentId, requestId}`; Burrow pushes removal to every subscription on every socket (Paseo only the
deleting session's).

## Notifications

Attention follows Paseo's policy (present clients over 3 minutes since `client_heartbeat`; focused visible client suppresses; else most
recently active gets `shouldNotify`; else registered Expo push tokens in `push-tokens.json`); terminal attention is not sent because
activity is not tracked.

## Known incompatibilities

- **Interrupts:** Burrow interrupts with `cancel_queued: true`, also withdrawing messages still queued in the CLI; it does not withdraw
  a single message with `cancel_async_message` before a turn starts.
- **Provider subagents:** wire protocol/persistence complete, but only pi emits events; Claude drops Task/subagent traffic and Codex
  subagent threads are unmapped.
- **Not offered yet:** ACP agents beyond Cursor, OpenCode, Gemini and Antigravity; `list_commands` content; rewind/fork;
  background-work panel; archive undo; workspace scripts and setup "Run Again"; file browser/viewer and editing; git discard and
  commit/branch/PR diffs; forge search and change-request checkout; voice, plugins, connected hosts and relay pairing; terminals
  surviving restart and terminal attention/activity; history search `filter.query`; per-agent provider features. Full client-visible
  list: [migration-audit.md](migration-audit.md).
- **Direct-mode/auth:** Paseo's bcrypt daemon password hash in `config.json` is not read (Burrow uses `PASEO_PASSWORD` or
  `--password-file` and refuses to start with Paseo's password present otherwise, unless `--no-paseo-lock`). Daemon config fallback,
  environment and inert fields are documented in [migration-audit.md](migration-audit.md).

## Files and images

Spike S0 contract, read from `../paseo` (source `bd2947f1e` + fixture commit `a6f5850a1`) and `../paseo-native`
(`6ce96cb`). Repo roots below are `paseo/` and `paseo-native/`.

### Envelope, binary frames, chunking

- Session messages travel as `{"type":"session","message":{type,requestId,...params}}` in both directions; replies are wrapped the same
  way and correlated by `payload.requestId` (`paseo-native/PaseoKit/Sources/PaseoKit/Client/DaemonConnection.swift:334-395,400-446`).
  The client treats a message as a reply when the type ends `_response`, `.response` or `/response`, or is `rpc_error` / `agent_archived` /
  `status` with one of the listed statuses; a matching `payload.requestId` must be pending, otherwise it is an event. `file_explorer_response`
  and `file.upload.response` use `payload.requestId`; `file_explorer_request`, `fs.*` and `file.upload.request` put fields at message top level
  (no `payload`).
- **File-transfer binary frames are app-level opcodes only** (`paseo/packages/protocol/src/binary-frames/file-transfer-wire.ts:3-15,
  81-160`):

  | Opcode | Frame layout | Payload |
  |---|---|---|
  | `0x10` FileBegin | `op, requestIdLen(1), requestId(utf8), metaLen(uint16 BE), metaJSON` | JSON `FileBeginMetadata` |
  | `0x11` FileChunk | `op, requestIdLen(1), requestId(utf8), bytes...` | raw bytes |
  | `0x12` FileEnd | `op, requestIdLen(1), requestId(utf8)` | none (body must be 0) |

- Limits/validation: requestId UTF-8 length 1..255; FileBegin metadata JSON <= `0xffff` bytes; metadata fields `mime` non-empty string, `size`
  non-negative int, `encoding:"utf-8"|"binary"`, `modifiedAt` string, optional `revision`, optional `fileName`; FileBegin requires
  `metaLen == bodyLen-2`. Malformed frames decode to `null` (dropped, not a close) (`file-transfer-wire.ts:57-79,111-160`). **There are no
  error/abort binary opcodes**: failures are JSON (`file_explorer_response.payload.error`, `file.upload.response.payload.error`). A read that
  fails after streaming emits the JSON error frame after whatever binary frames already went out (`paseo/packages/server/src/server/session/files/workspace-files-session.ts:418-453`).
- Server read stream (`workspace-files-session.ts:381-417`): one `0x10` with metadata `{mime,size,encoding,modifiedAt,revision}` (no
  `fileName`), then `0x11` chunks of exactly `FILE_EXPLORER_STREAM_CHUNK_BYTES = 256*1024` bytes, then `0x12`; no JSON success frame when
  `acceptBinary` is true and a binary channel exists. The stream fails with `File changed during transfer` if size/revision moves
  (`paseo/packages/server/src/server/file-explorer/service.ts:118-119,323-426`).
- Native sender/wire builder (`paseo-native/PaseoKit/Sources/PaseoKit/Client/HostStore+HostPane.swift:78-135,848-884`): frame =
  `[op, UInt8(rid.count), rid..., body]`; upload begin body = `uint16BE(metaUTF8.count) + metaJSON`; upload metadata is
  `{mime,size,encoding:"binary",modifiedAt,fileName}` (ISO8601 without fractional seconds); chunks are 128 KiB; receiver validates
  requestId lookup, FileBegin metadata, appends chunks, on FileEnd requires `received == size` else error `File transfer incomplete`, and
  classifies kind as `image` if `mime` starts `image/`, else text if `encoding == "utf-8"` or mime starts `text/` / is `application/json`,
  else binary.
- **`0x31` chunked framing** (`paseo/packages/protocol/src/frame-transport.ts:20-26,224-247,380-462,
  paseo-native/PaseoKit/Sources/PaseoKit/Transport/ChunkedReceiver.swift:1-62`): wire `[0x31, version=1, kind(0 text/1 binary), flags,
  payload...]`; flags bit0 `START=1`, bit1 `END=2`, bit2 `ENCODED=4`; valid mask `0x07`. Server enables send/receive chunking only when
  hello capability `binary_chunking_v1: true` (`paseo/packages/server/src/server/websocket-server.ts:2059-2078`, negotiated in
  `paseo/packages/protocol/src/client-capabilities.ts:1-4`; native sends it at `HostStore.swift:644-664`). Server advertises
  `server_info.features.binaryChunkingV1: true` (`websocket-server.ts:3695`); `server_info` itself is sent before chunking/codecs apply.
  Server adds `features.frameCodecs` only if codecs exist; native does not advertise `frame_codecs`, so no codec is negotiated. Native
  `ChunkedReceiver` rejects any frame with `flags & ~3 != 0` (i.e. rejects ENCODED), requires `data.count > 4` (at least 1 payload byte),
  `version == 1`, `kind <= 1`, throws `Invalid chunk header` / `Invalid chunk sequence` / `Chunk kind changed` / `Interrupted chunked message` /
  `Logical message too large` (>100 MiB) / `Invalid UTF-8 in chunked text`; it never sends `0x31` and does not check `server_info` before
  reassembling. Server closes the socket `1002 "Invalid frame transport"` on any `FrameTransportProtocolError` (bad header/version/flags,
  sequence/kind/encoding change, interrupted chunk, decoded size > `MAX_WEBSOCKET_MESSAGE_BYTES = 100*1024*1024`, inbound decode queue
  overflow, missing codec for ENCODED); `websocket-server.ts:2092-2094,4728-4741`, `frame-transport.ts:88-106,337-363,380-464`,
  `paseo/packages/protocol/src/websocket-message-limit.ts:1-4`. Physical direct-WS frame budget is `DIRECT_WEBSOCKET_FRAME_BYTES = 512*1024`
  (`websocket-server.ts:282,1502,1521`); chunk payload capacity = frameBytes - 4; ws `maxPayload` = 100 MiB (oversize at ws layer closes
  1009).
- Relevant `server_info.features` (`websocket-server.ts:3672-3960`): `binaryChunkingV1` (3695), `fsEntryOps` (3949), `workspaceFileEditing`
  (3858), `fileByteWrites` (3860), `fsEntryDuplicate` (3951), `projectCustomIcon` (3936). Native feature gates: manifest sync requires
  `fsEntryOps && workspaceFileEditing` (`HostStore+MessageImages.swift:10-12`); `createEmptyFile` requires `fsEntryOps`
  (`HostStore+HostPane.swift:258-266`); list/read/upload have no feature gate. Native does not check `fileByteWrites`.
- Permissions (`paseo/packages/server/src/server/authorization/operation-permissions.ts:166-176`): `file_explorer_request`,
  `file_download_token_request`, `fs.file.subscribe/unsubscribe` need `workspace.read`; `file.upload.request`, `fs.entry.create/rename/
  duplicate/delete.request`, `fs.file.write.request` need `workspace.write`; inbound file-transfer binary frames are silently dropped without
  `workspace.write` (`paseo/packages/server/src/server/session.ts:4930-4947`).

### Path resolution and daemon-state guard

- `file_explorer_request`/`fs.*` resolve paths through `expandUserPath` + `resolvePathFromBase`
  (`paseo/packages/server/src/server/path-utils.ts:10-36`): `~` or `~/...` (and `~\` on win32) expands to `homedir()`; anything else is
  `resolve(baseCwd, requestedPath)`. `cwd` is trimmed; relative `cwd` resolves against the daemon process cwd (usually not home/workspace);
  `path`/`parentPath` resolve relative to expanded `cwd`; a `~` in `path` expands to homedir and must still pass workspace containment.
  Empty/whitespace `cwd` answers `file_explorer_response.payload.error = "cwd is required"` (same for download token/icon).
- Workspace containment (`paseo/packages/server/src/server/file-explorer/service.ts:844-876,907-934`): `resolveScopedPath` expands `root`,
  resolves `relativePath` (default `.`), lexically asserts inside root (`Access outside of workspace is not allowed`), computes
  `canonicalRoot = realpath(root)`, then if path exists checks `realpath(requested)` inside `canonicalRoot` (blocks symlink escape);
  missing paths fall back to requested path and fail later with `ENOENT`/`ENOTDIR`/`ELOOP`. Reads use `O_NOFOLLOW` on POSIX (line 121-122).
  Listings resolve each child the same way and drop children that are missing, EACCES/EPERM, or outside the workspace; symlink metadata
  follows the target while the entry keeps the link name/path (`service.ts:171-222,877-905`).
- **Daemon-state guard** (`paseo/packages/server/src/server/daemon-state-guard.ts:10-125`), `paseoHome` = daemon state home (Paseo
  `$PASEO_HOME`, default `~/.paseo`):
  - Paths are normalized with `normalizePathForIdentity` (realpath of existing ancestor/file + normalized tail), so `..` and symlinks
    resolve before comparison (`daemon-state-guard.ts:103-125`, `paseo/packages/server/src/utils/path.ts:126-205`).
  - Always-allowed readable leaves under home: configured worktrees root, `uploads`, `paseo-attachments`, `desktop-attachments`, `plans`,
    `workspaces` (`daemon-state-guard.ts:19-26,93-99`); download/upload/subscription paths also check the readable roots.
  - Always refused (even owners): top-level dir `terminal-worker`; top-level names after stripping one leading dot matching prefix or
    `<prefix>.` of `local-credential`, `daemon-keypair.json`, `client-keypair.json`, `hub-relationship`, `hub-credentials.json`,
    `hosts.json`, and `hosts-*` (`daemon-state-guard.ts:29-57`).
  - Anything else under home is allowed only when `canAccessDaemonState()` is true, i.e. session has `daemon.manage` AND `access.manage`
    (`paseo/packages/server/src/server/session.ts:1299-1306`); direct/owner sessions hold `OWNER_PERMISSIONS`
    (`paseo/packages/server/src/server/authorization/index.ts:54`). Otherwise refused with exact string
    `Access to Paseo daemon state is not allowed`; list mode filters such entries out, and create/write/rename/duplicate/delete return
    `{status:"error",error:"Access to Paseo daemon state is not allowed"}` / `success:false,error:...` (`daemon-state-guard.ts:10`,
    `workspace-files-session.ts:184-287,312-320,600`).
  - **Manifest directory is not in the explicit allowlist**: `~/.paseo/native-message-images/v1` is allowed for the owner session only via the
    owner bypass (it is absent from `USER_CONTENT_DIRECTORIES`). It is also unchecked if the daemon's `paseoHome` differs from `~/.paseo`.
    `~/.paseo` itself must already exist: the client creates `native-message-images` with `cwd:"~/.paseo"`, never creates `~/.paseo`
    (`HostStore+MessageImages.swift:91-108`). Client path is literal OS home, not `$PASEO_HOME`/`$BURROW_HOME`
    (`MessageImages.swift:13`).

### `file_explorer_request` / `file_explorer_response`

- Schemas: request `{type:"file_explorer_request",cwd:string,path?:string,mode:"list"|"file",requestId:string,acceptBinary?:bool,
  maxBytes?:positive int,ifRevision?:string}`; response `{type:"file_explorer_response",payload:{cwd,path,mode,directory:null|{path,entries},
  file:null|{path,kind:"text"|"image"|"binary",encoding:"utf-8"|"base64"|"none",content?,mimeType?,size,modifiedAt,revision?},error:null|string,
  requestId,notModified?,revision?,modifiedAt?,size?,mimeType?,kind?}}` (`paseo/packages/protocol/src/messages.ts:3820-3860,8126-8147`).
  Entry = `{name,path,kind:"file"|"directory",size,modifiedAt}`. Response `path`/entry paths are POSIX relative to `cwd` (`"."` for root),
  `modifiedAt` ISO string, `revision` `${dev}:${ino}:${size}:${mtimeNs}` (`service.ts:125-127,921-925`).
- `mode:"list"` (`workspace-files-session.ts:314-338`, `service.ts:171-222`): requested path must be a directory else `Requested path is not a
  directory`; entries are sorted by `modifiedAt` descending then `name.localeCompare`; daemon-state entries filtered; missing child entries
  omitted; directory = `{path,entries}`. `path` omitted defaults `"."`.
- `mode:"file"` (`workspace-files-session.ts:340-455`):
  - If `ifRevision`: reads version; if status `ready` checks `maxBytes` (`File is too large to display`) then if revision matches emits JSON
    only with `notModified:true, revision, modifiedAt, size, mimeType, kind, file:null, directory:null, error:null` and no binary frames. If
    version is `missing` it falls through to the normal read (missing file -> JSON error containing `ENOENT`); if version is `error` also falls
    through. If no `ifRevision` and `maxBytes` set, size checked before read (`File is too large to display`).
  - If `acceptBinary` and server has a binary channel: streams `0x10/0x11/0x12` only, no JSON (see above). On any thrown error (including
    `ENOENT`, guard refusal, `Requested path is not a file`, size error, mid-stream failure) emits JSON error envelope with `file:null,
    directory:null, path:requestedPath, error:<message>` (`workspace-files-session.ts:418-453`).
  - Otherwise inline JSON: text -> `encoding:"utf-8"` with `content`; image -> `encoding:"base64"` with base64 `content`; binary ->
    `encoding:"none"` with no `content` (`service.ts:225-266`). MIME: `.json` application/json, text default `text/plain`; images
    png/jpeg/gif/webp/svg; binary pdf/zip/gzip/mp3/mp4/woff2 else `application/octet-stream`; classification by extension + 8 KiB sample /
    full bytes for read (`service.ts:88-117,268-321`).
  - Errors are Node errno message strings (`getErrorMessage`), e.g. `ENOENT: no such file or directory, open '<abs>'` / `stat` /
    `realpath`, plus guard/wording above. Native `EmptyFileCreation.isMissing` requires `error.hasPrefix("ENOENT:")`; manifest read matches
    `error.contains("ENOENT")`.

### `fs.entry.create.request`, `fs.file.write.request`

- Create request `{type:"fs.entry.create.request",cwd,parentPath,name,kind:"file"|"directory",requestId}`; response
  `{type:"fs.entry.create.response",payload:{cwd,parentPath,path:string|null,success:bool,error:string|null,requestId}}`
  (`messages.ts:3907-3915,8181-8192`). Guards `parentPath` and `parentPath/name`. Name is trimmed; empty/`.`/`..` -> `Invalid name`;
  `/` or `\` -> `Name cannot contain path separators`; parent not dir -> `Parent path is not a directory`; `kind:"directory"` uses
  `fs.mkdir` (non-recursive), `kind:"file"` uses `fs.open(target,"wx",0o644)` (exclusive; concurrent same name fails); EEXIST ->
  `"<name>" already exists`; success `path` is relative (`service.ts:629-671`).
- Write request `{type:"fs.file.write.request",cwd,path,content,contentEncoding?:"utf-8"|"base64",expectedModifiedAt:string,
  expectedRevision?:string,requestId}`; response `{type:"fs.file.write.response",payload:{result,requestId}}` where result =
  `{status:"written",modifiedAt,size,revision?}` | `{status:"conflict",version:FileVersion}` | `{status:"error",error:string}`
  (`messages.ts:3895-3906,8162-8179`; `FileVersion` at 3855-3879: ready/missing/error). `writeExplorerFile`
  (`service.ts:474-566`): decode utf8/base64; encoded or existing file > `MAX_EDITABLE_FILE_BYTES = 1 MiB` -> `error:"File is too large to edit"`;
  non-file -> `Requested path is not a file`; utf-8 overwrite of binary/invalid-UTF-8 existing file -> `Binary files cannot be edited`
  (base64 allowed); revision match prefers `expectedRevision` else compares `mtime.toISOString() === expectedModifiedAt`; mismatch ->
  `conflict` with current ready version; missing file -> `conflict` with `{status:"missing",cwd,path}` (never creates). On match writes
  `.paseo-<uuid>.tmp` in same dir (`wx`, original mode), fsync, re-checks revision, renames; returns written `modifiedAt,size,revision`.
  Daemon-state hit short-circuits to `{status:"error",error:"Access to Paseo daemon state is not allowed"}`
  (`workspace-files-session.ts:184-199`).

### `file.upload.request` / uploads / attachment paths

- Request `{type:"file.upload.request",fileName:string(min1),mimeType:string(min1),size:non-negative int,modifiedAt:string,requestId}`; no
  cwd/workspace field. Response `{type:"file.upload.response",payload:{requestId,file:UploadedFileAttachment|null,error:string|null}}`
  (`messages.ts:3962-3970,8284-8292`). `UploadedFileAttachment` = `{type:"uploaded_file",id,fileName,mimeType,size,path,role?:"image"}`
  (`messages.ts:1652-1661`).
- Store (`paseo/packages/server/src/server/file-upload/index.ts:139-354`, paths in
  `paseo/packages/server/src/server/attachment-files.ts:10-56`): `id = upload_<canonical lowercase uuid>`; directory
  `<paseoHome>/uploads/upload_<uuid>`; file `<sanitized fileName>` (basename; controls `\ / : * ? " < > |` -> `_`, trimmed, empty/./.. ->
  `upload`, max 255 UTF-8 bytes keeping extension). First `0x10` creates empty file; `0x11` appends; `0x12` verifies received == declared and
  `lstat` exists/regular/size match; success response path is absolute. Windows/others errors: `Upload begin frame repeated.`,
  `Upload chunks arrived before file begin.`, `Upload exceeded declared size: expected N, received M.`, `Upload ended before file begin.`,
  `Upload size mismatch: expected N, received M.`, `Uploaded file is missing on disk.`, `Uploaded file is not a regular file.`,
  `Uploaded file size mismatch: expected N, found M on disk.` Failure removes the upload dir and emits `file:null,error`. Pending uploads are
  source-socket-scoped (frames from another socket with same requestId ignored), stale timeout 10 min, same requestId replaces previous,
  ownership release/socket close cancels and cleans up (`index.ts:126-137,139-167,170-213`; `file-upload/index.ts:219-335`). Begin frame
  metadata is decode-validated but the store takes fileName/mime/size/path from the JSON request, not the metadata.
- Client `upload()` (`HostStore+HostPane.swift:848-884`): `requestId` = lowercase UUID used for both JSON and frames; timeout 600 s; sends
  JSON via `request(..., requestId:, afterSend:)` so binary frames start only after the JSON text send completes. Client caps picked
  files/pasted text at 50 MiB before upload (`App/Sources/UI/ComposerView.swift:1420-1428`); server really reads `uploaded_file role:image`
  prompt attachments with `MAX_UPLOADED_IMAGE_BYTES = 50*1024*1024`, realpath strictly inside `uploads`, regular file, errors
  `Uploaded image path is outside the uploads directory.`, `Uploaded image not found: <fileName>`, `Uploaded image path is not a regular
  file.`, `Uploaded image exceeds the 52428800 byte limit (<size> bytes).` (`file-upload/index.ts:36-79`). Inline `images` payloads are saved
  by the daemon as `uploaded_file` with `role:"image"` under `<paseoHome>/uploads/upload_<uuid>/image.<mimeSubtype>` (`file-upload/index.ts:81-108`).
- Recognized attachment layouts for scoped reads (`attachment-files.ts:12,29-56`): `uploads/upload_<8-4-4-4-12 hex>/<non-slash name>` and
  `paseo-attachments/<64 lowercase hex>.<alnum ext>`.

### Client call sites and exact sequences

Handshake prerequisite: native sends `hello` with `clientType:"mobile"`, `protocolVersion:1`, `capabilities` including
`binary_chunking_v1:true` and no `frame_codecs`; direct/owner connection gets `OWNER_PERMISSIONS`; server answers `session`/`status`
`server_info` before chunking (`DaemonConnection.swift:185-235, HostStore.swift:644-664`, `websocket-server.ts:2059-2078`). All RPCs below use
`request()` (default timeout 60 s, auto lowercase UUID `requestId`) unless noted.

1. **Image manifest sync** (`HostStore+MessageImages.swift:7-63`; triggered before sending a message with inline images):
   1. Gate: `server_info.features.fsEntryOps && workspaceFileEditing` else throw `Image sync failed. Please try again.`.
   2. Existing read: `messageImages(messageId)` -> cache miss issues `file_explorer_request {cwd:"~/.paseo/native-message-images/v1",
      path: sha256Hex(messageId)+ ".json", mode:"file", acceptBinary:false, maxBytes:131072}` (timeout 8 s). `payload.error` containing
      `ENOENT` => no manifest; other error throws rejected; `payload.file` null => unavailable; requires `file.encoding=="utf-8"` and string
      `content`; empty content = reserved/interrupted file => no manifest; non-empty decodes manifest (validations below). If existing non-empty,
      require `existing.map(sha256) == fingerprints` and `existing.map(mimeType) == images.mimeTypes` else invalid manifest; return without
      writing.
   3. For each image `i`: upload via step 6 with `fileName: "image-\(i+1).\(suffix)"` where suffix `png` for `image/png`, `jpg` for
      `image/jpeg`, else `image`; `mimeType: image.mimeType`, `data: image.data`. Require `payload.file.path` starts `/`, else invalid
      manifest. Reference = `{id: payload.file.id, path: payload.file.path, mimeType, sha256: sha256Hex(imageData)}` (no fileName).
   4. Encode manifest JSON `{version:1,messageId,images:[{id,path,mimeType,sha256}]}`; require UTF-8 byte length <= 131072.
   5. `ensureMessageImageDirectory` (cached task until success): for `("~/.paseo","native-message-images")` then
      `("~/.paseo/native-message-images","v1")`: `fs.entry.create.request {cwd:parent,parentPath:".",name,kind:"directory"}`; if
      `payload.success != true` (normally error `"<name>" already exists`), verify with `file_explorer_request {cwd:parent+"/"+name,
      path:".",mode:"list"}` requiring non-null `directory` and null/absent `error`; else throw unavailable. If `~/.paseo` itself is missing this
      fails on both steps.
   6. `fs.entry.create.request {cwd:"~/.paseo/native-message-images/v1",parentPath:".",name:<sha256(messageId)hex+".json">,kind:"file"}`
      (exclusive; client does not require `success:true`).
   7. `readMessageImageFile` again (same `file_explorer_request` as 2); if null/error throws (`ENOENT` -> created error or unavailable). If
      `content` non-empty: decode as winner, require same sha256/mimeType order, remember, return. Else require `payload.file.revision` and
      `payload.file.modifiedAt` strings else unavailable.
   8. `fs.file.write.request {cwd:"~/.paseo/native-message-images/v1",path:<filename>,content:<manifest JSON string>,
      contentEncoding:"utf-8",expectedRevision:<revision>,expectedModifiedAt:<modifiedAt>}`; require `payload.result.status == "written"` else
      unavailable. Remember references in local cache. Only then does the caller send the prompt RPC (which includes inline `images`).
2. **Receiver manifest read / rendering** (`UserMessageImages.swift:33-48`, `HostStore+MessageImages.swift:65-76`, `MessageImages.swift:12-83`):
   for a `user_message` row with no local `sentImages`, while connected, 3 attempts 1 s apart on thrown errors. `reader.messageImages(messageId)`
   -> `HostStore.messageImages` -> actor cache (4 lanes, coalesced, FIFO eviction at 512 ids). Reads the same
   `file_explorer_request {cwd:"~/.paseo/native-message-images/v1",path:sha256(messageId)+".json",mode:"file",acceptBinary:false,
   maxBytes:131072}`, timeout 8 s. `payload.error` contains `ENOENT` -> `nil` -> empty list (not an error; cached empty). Other error ->
   rejected. `payload.file` null -> unavailable. Requires `encoding == "utf-8"` and string `content`; empty content -> empty list. Manifest
   decode requires <=131072 bytes, `version == 1`, `messageId` equals row id, images non-empty, unique non-empty ids, `path.hasPrefix("/")`,
   `mimeType.hasPrefix("image/")`, sha256 length 64. `messageId` is `TimelineItem.userMessage(messageId: item["messageId"] ?? item["clientMessageId"])`
   and row id = that messageId (`Models.swift:531,547`, `AgentTimeline.swift:225-240`); a manifest keyed by a different id is unreachable.
   Native does **not** read `user_message.images` from timeline payloads at all (`Models.swift:547`).
3. **Image file read** (manifest thumbnails and Markdown reply images) (`UserMessageImages.swift:69-71`, `MarkdownView.swift:1064-1153`,
   `TimelineImageLoader.swift:37-62`, `AgentView.swift:435-439`, `HostStore+HostPane.swift:137-158,270-293`): `MarkdownImage(url: image.path)` ->
   `TimelineImageLoader.data`: HTTP(S) fetched directly; on macOS a `file://` URL is read with `Data(contentsOf:)` first; otherwise calls
   `reader.read(path)`. `HostFileReader.read` in `AgentView` prepends `agent.cwd ?? workspace.directory ?? "/"` unless path starts `/`, then
   splits absolute path into `cwd = parent dir` and `path = last component`, and calls `host.readFile(cwd: dir, path: name, maxBytes: 20 MiB)`.
   `readFile` opens `fileTransfers[requestId]` (requestId lowercase UUID), then sends raw `file_explorer_request {cwd, path, mode:"file",
   acceptBinary:true, maxBytes, ifRevision?}`; `ifRevision` is included only when `recentFiles` holds a previous content for the same
   `(cwd,path)` key. 120 s timeout rejects `Read timed out`; disconnect rejects `Disconnected` (`HostStore+HostPane.swift:74-75,270-293`).
   Success is `0x10/0x11/0x12` binary (no JSON); JSON `file_explorer_response` arrives only for error, `notModified:true` (resolves using
   held content; if no held content -> `Read Failed`), or legacy/no-binary file content (`encoding:"base64"` decoded, else UTF-8). Because
   `readFile` does not register a pending request, its JSON reply routes through `isReply` -> event stream -> `handleHostPane`.
4. **File listing** (`HostStore+HostPane.swift:251-256`, `HostPane.swift:314`): `request("file_explorer_request", {cwd, path, mode:"list"})`;
   client requires no `payload.error`, returns `payload.directory.entries` compacted by `{name,path,kind,size,modifiedAt}`; throws
   `ActionError.rejected(error)` on `payload.error`. `HostPane` lists `cwd: workspace.directory, path: <relative dir>` (`.` for root).
5. **File read (general)** (`HostStore+HostPane.swift:270-293`, `App/Sources/UI/HostPane.swift:647-657`): same as step 3 with `maxBytes` 64 MiB
   default (Files viewer 16 MiB; Markdown/reader 20 MiB); no `acceptBinary:false` path is used by native except the manifest read in 1/2.
6. **File upload** (`HostStore+HostPane.swift:848-884`): send `session` message `file.upload.request` with `requestId` = lowercase UUID,
   `fileName`, `mimeType`, `size`, `modifiedAt` (ISO8601 no fraction), timeout 600 s; after the JSON send completes:
   `0x10 [op,len,rid,uint16BE(metaLen),{mime,size,encoding:"binary",modifiedAt,fileName}]`; then `0x11` frames of 128 KiB covering the data;
   then `0x12` (no payload). Resolve on `file.upload.response`: success requires `payload.file != null` and string `payload.file.id`; return
   `UploadedFile{id,fileName:payload.file.fileName ?? fileName,size:data.count,attachment:payload.file}`; error throws
   `payload.error ?? "Upload Failed"`. The `attachment` value sent later is exactly `payload.file` i.e.
   `{type:"uploaded_file",id:"upload_<uuid>",fileName:<sanitized>,mimeType,size,path:"<paseoHome>/uploads/upload_<uuid>/<sanitized>"}`. Empty file =
   `0x10` then `0x12`; server accepts received 0 == size 0.
7. **Attachments in prompts**: native carries two independent things: `images` = `[{data: base64, mimeType}]` (inline; `HostStore.swift:68`)
   and `attachments` = array of `AgentAttachment` objects (for uploads: the full `uploaded_file` object above). Prompt image durability is the
   separate manifest in step 1 keyed by `messageId`/`clientMessageId`; the daemon's canonical user row also carries `images` (array of
   `{id,fileName,mimeType,size,path}`) per `paseo/packages/protocol/src/messages.ts:969-976`, `paseo/packages/server/src/server/agent/agent-manager.ts:943-961`, but native ignores it.
   - `send_agent_message_request` (`HostStore.swift:1159-1188`): `{agentId, text, messageId:"msg_<32 hex>", activeTurnBehavior:"interrupt"|"steer"|"queue",
     images?:[{data,mimeType}], attachments?:[...], trackSteer?:true}` (trackSteer only when steer and `features.steerTracking`). Calls
     `persistMessageImages(images, messageId)` **before** the request; a manifest failure aborts the send and drops the pending row. Request
     schema `paseo/packages/protocol/src/messages.ts:1895-1924`.
   - `agent.create.request` (`HostStore.swift:1631-1656`): `{idempotencyKey:"create-<uuid>", workspaceId:"wks_<16 hex>", config:{provider,cwd,
     model?,modeId?,thinkingOptionId?}, initialPrompt, clientMessageId:"msg_<32 hex>", labels:{}, images?, attachments?}`;
     `persistMessageImages(images, clientMessageId)` before; timeout `ComposerMediaPayload.sendTimeout = 60 + totalImageBytes/100000` s
     (`App/Sources/UI/VideoAttachments.swift:206-210`). Schema `messages.ts:2309-2348`.
   - workspace initial agent (`HostStore.swift:1397-1425`): `workspace.create.request {idempotencyKey:"ws-<uuid>", source:{...}, title?,
     agent:{config:{provider,cwd,...}, labels:{}, initialPrompt, clientMessageId:"msg_<32 hex>", images?, attachments?}}`;
     `agent` is `WorkspaceInitialAgentSchema` (no top-level images/attachments on the request). `clientMessageId`/`images`/manifest sync are
     added only inside `if let prompt`; `attachments` are added even without a prompt. Timeout 900 s. Schema `messages.ts:2349-2358,3724-3732`.
   - Other attachment carriers accepted by the protocol: legacy `send_agent_message` (`messages.ts:1716-1725`), `agent.provider.switch.request`
     `images`/`attachments` (`messages.ts:2837-2856`); `AgentAttachmentSchema` union at `messages.ts:1662-1669` includes `uploaded_file`,
     `text`, `review`, `forge_change_request`, `forge_issue`, `github_pr`, `github_issue`.
- **Files panel create** (`HostStore+HostPane.swift:258-266`, `App/Sources/UI/HostPane.swift:660-668`, `EmptyFileCreation.swift:3-30`): on a
  missing-file error (`hasPrefix("ENOENT:")`) the Files viewer shows Create File; it splits the path into `cwd` (original dir) +
  `parentPath` (relative dir) + `name` (rejects empty, `.`, `..`, `/`, `\`, NUL, untrimmed names), sends `fs.entry.create.request
  {cwd,parentPath,name,kind:"file"}` and requires `payload.success == true`. The native client has **no file edit/save, rename, duplicate or
  delete UI call site**; `fs.file.write.request` is used only by manifest publication (step 1).

