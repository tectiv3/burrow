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

Burrow records prompt images on `user_message` as `images: [{path, mimeType}]` and stores each once under
`<home>/attachments/<sha256>.<ext>`; `file_explorer_request` `mode: "file"` serves only these and copied reply pictures (base64 JSON,
`maxBytes`). Reply Markdown image links to PNG/JPEG/GIF/WebP (<= 8 MB) inside the workspace, temp or provider picture folders are
copied there and repointed. There are no `file.upload`/`fs.*` handlers and no `fsEntryOps`/`workspaceFileEditing`, so `paseo-native`
refuses attachment sends and does not render these images (see [migration-audit.md](migration-audit.md)).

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
