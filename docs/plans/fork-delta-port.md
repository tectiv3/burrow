# Port Paseo `fork-delta` daemon changes to Burrow

Source: `/Users/fenrir/code/paseo` branch `fork-delta` (upstream base `7db8dd804` + 10
commits `f23b56c7a..a0f0860db`). Bridge contract/template/client/fixture references are on
paseo `main` `bd2947f1e` (casa/main), not fork-delta. Target: burrow Rust daemon.

Clients that must work: `/Users/fenrir/code/paseo-native` and the official Paseo iOS
client. Nothing else matters: no need to be upstreamable, share the work, or support
third-party/other-user deployments. Where the two clients differ, prefer the native
client's surface and accept feature loss on official iOS, but never break the official
client's protocol compatibility (omit unimplemented feature flags so it degrades).

Compatibility rule: **advertise a `server_info.features` flag only when its handler is
implemented.** Both clients treat a missing flag as "off" and degrade. Wire protocol stays
WS v1; only additive optional fields and new request/response types.

## In scope

### 1. Protocol surface (`484bc2d39`)

New inbound handlers (typed payloads in `burrow-protocol`, dispatch in
`crates/burrow-daemon/src/handlers.rs` or a module with `KINDS`+`handle`):

- `agent.provider_subagents.list.request` / `.timeline.get.request` / `.archive.request`
  / `.clear.request` / `.control.request`
- `agent.steer.withdraw.request`
- `checkout.commits.graph.request`, `checkout.commits.get.request`,
  `checkout.commits.file_diff.request`
- `usage.list_reports.request`, `provider.usage.list.request`

New/additional payload fields:

- `AgentSnapshotPayload` carries `agentId`-scoped state; `AgentListItemPayload` carries
  only `subagents` (fork `messages.ts:1279`). Specifically:
  - `subagents: {running, failed, total}` on **both** snapshot and list item — optional
    object. Omit it on stored, non-live, or archived rows (native client treats absent as
    "not computed" and does not render 0); when present all three integers are required.
  - `workingCheckout: {path: string, branch: string|null}` — **snapshot only**; both keys
    required when present (branch nullable, not optional); inferred from latest
    completed edit/write/shell tool calls (leading `cd` targets), persisted with the
    agent record.
  - `waitingSteers[]` (`{messageId, text, attachments?, sentAt}`, oldest first, only when
    `trackSteer` was requested) — **snapshot only**.
  - subagent rows: `capabilities` always emitted (never omitted); `controlChannel: true`
    only when the Pi loopback control endpoint is reachable.
- `send_agent_message_request`: `trackSteer?: bool` (requires `messageId`).
- `WorkspaceDescriptorPayload`: `worktreeStat: {additions, deletions} | null` (object =
  known incl. 0/0; absent/null = unknown/non-git; app falls back to `diffStat`).
- `ServerInfoStatusPayload.commit?: string|null` (from build commit, `"unknown"` when
  absent); `DaemonGetStatusResponse.payload.commit`, `.sandbox`.
- Timeline items: `user_message.undelivered?: true`, `assistant_message.systemError?: true`.

New features added when implemented: `providerSubagents`, `providerSubagentNesting`,
`providerSubagentClear`, `providerSubagentArchive`, `providerSubagentControl`,
`projectedSubagentTimeline`, `steerTracking`, `commitGraph`, `sandboxStatus`,
`usageSources`, `providerUsageList`, `usageReportUpdates`.
`checkoutDiffAll` is already advertised in `burrow-protocol/src/server_info.rs:128` and
stays as-is (not re-added).

Flag→unit mapping (never flip a flag before its handler exists):
- unit 2 → `sandboxStatus`
- unit 3 → `commitGraph`
- unit 4a → `providerSubagents`, `providerSubagentNesting`, `providerSubagentClear`,
  `providerSubagentArchive`, `projectedSubagentTimeline`
- unit 4b → `providerSubagentControl` only
- unit 5 → `steerTracking`
- unit 6 → `usageSources`, `providerUsageList`, `usageReportUpdates`

Native client gates on the subagent/steer/commit/sandbox flags (see paseo-native
`HostStore*`, `ProviderSubagentTab.swift`, `DaemonSettingsView.swift`); it does not check
`providerSubagentControl` (control is exercised whenever `providerSubagents` is present).
`usageReportUpdates` gates subscribing to `status.usage_report_changed` for official
clients; native ignores it.

`steerTracking` is advertised because tracked steers are implemented: the native client
only sends `trackSteer: true` (and reads `waitingSteers` / calls `agent.steer.withdraw`)
when it sees `server_info.features.steerTracking === true`; without the flag it keeps
sending plain untracked steers, which stay on the immediate path.

Permissions (exact, from fork `operation-permissions.ts`):
- `agent.provider_subagents.clear.request`, `.archive.request`, `.control.request`:
  `workspace.write`
- `agent.steer.withdraw.request`: `workspace.write` + `hub.execute`
- `checkout.commits.get.request`, `.graph.request`, `.file_diff.request`: `workspace.read`
- `usage.list_reports.request`, `provider.usage.list.request`: `daemon.read`
- Responses mirror their request's scope; list/timeline read scopes as fork.

### 2. Subscription/event additions

- `status.usage_report_changed` emitted from live observations.
- `agent.provider_subagents.update` is **already** in `subscriptions.rs` and
  `crates/fleet/src/sync.rs` (`SUBAGENTS_EVENT`): only wire up emission/push; do not
  duplicate the entry. `status.usage_report_changed` **is new** and must be added to the
  subscriber whitelist and dispatch (`subscriptions.rs` + push gating) so
  `session.events.set_subscription` accepts it.

### 3. Sandbox (`1548619a1`, `ca988d100` partly)

macOS Seatbelt only, mirroring fork; PASEO naming for compatibility:

- Config: `$XDG_CONFIG_HOME/paseo/sandbox.json` (`enabled`, `write[]`, `read[]`, `deny[]`,
  `allowKeychain`), default off, invalid/unreadable config is a hard error, hash
  (sha256/16 of normalized config + profile format version) for `restartRequired`.
- Namespace: `PASEO_SANDBOX`, `PASEO_SANDBOX_HASH`, `PASEO_PS_HELPER`; state helper at
  `<paseo_home>/bin/ps` via `paseo_lock::paseo_home()` (`$PASEO_HOME` else `~/.paseo`);
  `<paseo_home>/bin` prepended to PATH for sandboxed processes. Do not hardcode
  `~/.paseo`.
- **Launcher is the only sandbox entry point**: new subcommand
  `burrow sandbox exec -- <daemon args>` (e.g. `burrow sandbox exec -- --listen host:port`)
  builds the SBPL profile and execs exactly
  `/usr/bin/sandbox-exec -p <profile> <current_exe> <daemon args>` with claim env set and
  inherited `PASEO_SANDBOX*` stripped first; `burrow sandbox show|edit` mirrors fork CLI.
  Plain `burrow --listen ...` never sandboxes itself.
- **Direct invocation guard**: if config enabled and `PASEO_SANDBOX` unset, a directly
  launched daemon refuses to start with an error naming `burrow sandbox exec`. Never
  silently falls back.
- Profile rules as fork: default deny file-write, deny read of real `$HOME` subpath,
  config allow lists, optional keychain dirs, `deny` last; refuse config placement inside
  a write root / `$PASEO_HOME`; warn on grants not covering a path; refuse nested start.
- `ps` helper: compiled C helper (`paseo-ps` equivalent, macOS only) used by
  `burrow-provider` (`group.rs`) and `paseo_lock.rs` process queries; used absolutely when
  sandboxed, no `ps` fallback. Build via a `build.rs` (`cc`/clang) on target darwin,
  embedded/installed next to the daemon (flake package installs it), then reconciled to
  `<paseo_home>/bin/ps` at sandbox launch like fork.
- Provider declarations: claude, codex, pi (state dirs/file families, command/binary dirs,
  env sanitization) plus burrow's agy/cursor ACP dirs where identifiable; custom provider
  commands never granted.
- Provider adaptations under daemon sandbox: Claude own-sandbox disabled in flag
  settings; Codex forced `sandbox_mode="danger-full-access"` in argv/thread/turn and
  Codex `read-only` mode refused with explanatory error; approvals untouched.
- `daemon.get_status.sandbox`: `{mode: "seatbelt"|"off", hash, configFile, config|null,
  configError, restartRequired}`; pid-lock record gains advisory `sandbox {mode, hash}`.
- Linux: `sandbox.json` enabled → `SANDBOX_UNAVAILABLE` hard error; absent/disabled → off.
- Packaging/integration: update `packaging/burrow/*.plist` and `*.service` (currently
  `exec .../burrow --listen ...`) plus `docs/burrow/install.md` and the macOS upgrade
  script to launch through `burrow sandbox exec -- --listen ...` (no second `burrow`
  token); document that enabling sandbox with a direct-invocation unit makes the daemon
  refuse to start.
  `restart_server_request` stays in-process (same profile, hash unchanged): it reports
  `restartRequired` from hash comparison and never re-execs into a second sandbox.
- Not ported: terminal worker protocol 11 (burrow PTYs run in-process and inherit the
  daemon's sandbox); `upload-staging.ts` (unwired in fork).

### 4. Provider subagents (`97983467d`, `cd3a689d3` storage parts)

Split into **4a** (tracking/storage/read handlers — verifiable now) and **4b** (control
IPC — gated on the bridge contract landing in both repos).

#### 4a. Tracking, store, read/clear/timeline

- Rust-only tracking in `burrow-provider-pi` from existing RPC frames:
  `tool_execution_end.result.details` (pi-subagents `Details`: mode, runId/asyncId,
  asyncDir, asyncSessionFile, results[subagentId, agent, sessionFile, status, usage],
  completions) and `message_end` custom `subagent-notify`; optional `entry_appended`
  handling if live trace shows vanilla pi emits custom entries that way.
- **Pre-flight before 4a**: capture a recorded live Pi trace (real `pi --mode rpc` with
  the installed pi/subagent extension) to freeze the exact frame shapes actually emitted
  (`tool_execution_end.result.details`, `subagent-notify`, `entry_appended` or not, child
  `sessionFile`/`asyncSessionFile` presence); use it as the replay test fixture.
- Child session timeline by following child `sessionFile`/`asyncSessionFile` JSONL with
  the existing Pi history parser; confirm `history.rs` already preserves
  `custom`/`toolResult` details for replay before relying on it.
- Provider-subagent store: `$BURROW_HOME/subagents/<parentAgentId>.json` (atomic write
  like other records, one file per parent). Stored descriptor fields: id, parentAgentId,
  parentSubagentId, provider, title, description, status
  (`running|completed|failed|canceled`), createdAt, updatedAt, terminalAt,
  terminalObservedAt, toolCallId, cwd, subtitle, controlId, capabilities, archivedAt.
  Wire descriptor (`ProviderSubagentDescriptorPayload`) carries only: id, parentAgentId,
  parentSubagentId?, provider, title (`string|null`), description (`string|null`), status,
  createdAt, updatedAt, toolCallId (`string|null`), cwd?, subtitle?, capabilities?,
  controlChannel?, archivedAt? — `terminalAt`, `terminalObservedAt`, `controlId` are
  internal and never serialized on the wire. Sticky upsert semantics: omitted field
  preserves stored value, explicit null clears; status `running` clears `archivedAt`;
  retention window `PROVIDER_SUBAGENT_TERMINAL_RETENTION_MS = 5 * 60 * 1000` from
  `terminalObservedAt` for list projection; archivedAt persisted and rows addressable
  after retention. 4a emits `capabilities: []` (and controlChannel false) until 4b
  supplies live capabilities from the provider list.
- `subagents` counters: provider running/failed + managed children via
  `paseo.parent-agent-id` label; archived children excluded; pushed on lifecycle events.
- Timeline row filters keep legacy `plugin/turn-speed` rows hidden.
- `list.request {parentAgentId, requestId, includeArchived?}` (no `parentSubagentId` on
  list — that field is archive-only) → `list.response {requestId, parentAgentId,
  subagents: [ProviderSubagentDescriptorPayload], error}`.
- `clear.request {parentAgentId, requestId, subagentIds?: string[]}` →
  `clear.response {requestId, parentAgentId, cleared: string[], error: null}` clears
  terminal rows only, never running rows. Fork semantics: with `subagentIds` supplied it
  lists with `includeArchived: true` and clears any named terminal row (archived or not);
  without `subagentIds` it clears terminal non-archived rows only. `archive.request
  {parentAgentId, requestId, subagentIds?: string[], parentSubagentId?: string|null}` →
  `archive.response {requestId, parentAgentId, archived: [{subagentId, archivedAt}],
  skippedIds: string[], error}` sets `archivedAt`. Both handlers and their flags
  (`providerSubagentArchive`, `providerSubagentClear`) belong to unit 4a.
- `timeline.get.request {parentAgentId, subagentId, direction?:
  "tail"|"before"|"after", cursor?, limit}` → `timeline.get.response {requestId,
  parentAgentId, subagentId, rows, hasOlder, hasNewer, startCursor, endCursor, descriptor:
  ProviderSubagentDescriptorPayload | null, projection, epoch, direction, reset,
  staleCursor, gap, window {minSeq, maxSeq, nextSeq}, error, provider}` (no `hasMore` —
  that belongs to commit graph; `descriptor` null when the row is not found/purged; fork
  `messages.ts:6535-6578`).

#### 4b. Control channel via bridge loopback IPC

Contract is **landed** on both sides: paseo `bd2947f1e` (casa/main) + pi-extensions
`57a67e6`. Burrow implements the Rust client and embeds the control-only JS template.

- **Bridge injection**: generated per session as `paseo-integration.mjs` (mode 0600) in
  a fresh `mkdtemp` dir (`paseo-pi-extension-*`, mode 0700) passed via Pi `--extension`;
  the discovery JSON is its sibling in that dir. Burrow embeds the control-only parts of
  paseo main `bd2947f1e`'s
  `packages/server/src/server/agent/providers/pi/paseo-extension.ts` (trimmed/adapted
  copy, not a fresh protocol
  rewrite: control HTTP server + `pi.events` relay + steer hold/release hooks; no paseo
  tools/system-prompt/MCP blocks — burrow's `burrow-mcp-servers.mjs` stays separate). Only
  `node:*` imports; no relative imports. The per-session dir is removed on session
  close/process exit (fork `rmSync(dir, {recursive:true, force:true})`); clean up on failed
  start and remove stale `paseo-pi-extension-*` dirs on daemon startup/cleanup.
- **Discovery**: sibling file `paseo-control.json`, JSON `{version:1, port, token, pid?}`
  (`version` must be exactly 1, `port` 1..65535, non-empty token string); dir mode 0700,
  file mode 0600; token = 32 random bytes hex; written on listen, unlinked on
  `session_shutdown`/process exit only if the file still holds our token; daemon re-reads
  it every request and waits up to 500 ms (poll 20 ms) for the first request.
- **HTTP**: `POST /control` (JSON request → JSON result); `GET /events`
  (`application/x-ndjson`, keep-alive, flush queued events then live, queue max 500 dropping
  oldest); every request requires `Authorization: Bearer <token>` (timing-safe compare);
  401/400/404/500 return JSON `{error}`. Caps: request body 1 MiB, response 4 MiB.
- **Ops** (`control-protocol.ts`): `{op:"subagent_control", action:"list"}` →
  `{ok:true, runs:[{id,status,capabilities}]}`; `action:"stop"|"background"` + `id` →
  `{ok:true, id, status}` or `{ok:false, id, code?, reason}`; `bg_run_stop {id}`;
  `steer_queue {id, text, images?}` → `{queued}`; `steer_withdraw {id}` → `{withdrawn}`;
  `steer_clear` → `{cleared:true}`; `navigate_tree {targetId}`; `capture_entries {reason}`.
- **Events stream**: `entry_capture`, `submitted_user_entry`, `background_work`,
  `steer_released` (plain JSON lines, no envelope version).
- **pi.events contract (version 1)** mirrors pi-extensions `paseo-control.ts` / paseo main
  `bd2947f1e` `packages/server/src/server/agent/providers/pi/paseo-extension.ts:33-44`:
  `paseo:control:describe` (+`:reply`, 200 ms),
  `paseo:control:availability`, `paseo:subagent:control` (+`:reply`, 500 ms),
  `paseo:bg-run:control` (+`:reply`, list 500 ms / stop 14 s),
  `paseo:bg-run:control:changed`. Missing peer or shut-down session → immediate
  `no_control_channel`; bad/missing version → immediate `unsupported_version`.
- **Rust client** (`burrow-provider-pi`): resolve discovery every request, validate as
  above; map malformed/missing discovery, socket errors (ENOENT, ECONNREFUSED,
  ECONNRESET, EPIPE, EHOSTUNREACH, ENETUNREACH, EADDRNOTAVAIL, ETIMEDOUT), 401/403
  (`token rejected`), non-JSON 200, and oversize to `no_control_channel`; propagate
  non-2xx JSON `.error` as an error, not `no_control_channel`. Timeouts: default 30 s,
  subagent list 2 s, bg-run stop 15 s. Event client reconnects every 1000 ms, skips
  malformed lines, closes on session close. No marker parsing, slash prompts, base64url,
  or `pendingExtensionResults` in Rust.
- **Wire refusal codes**: `{subagent_missing, no_control_channel, no_control_id,
  unsupported_version}` (`unsupported_version` added by paseo `bd2947f1e` to both wire enum
  and `PROVIDER_SUBAGENT_CONTROL_REFUSAL_CODES`). Control response payload carries
  `{requestId, parentAgentId, subagentId, action, accepted, error, ok, code?, reason?,
  status?, capabilities?}` — `accepted`/`error` for shared-`check()` clients; paseo-native
  reads `ok`/`code`/`reason`/`status`/`capabilities` (`HostStore.swift:1123-1131`).
  Descriptor `capabilities` come from the live provider list: pi-extensions
  `57a67e6` advertises `["stop","background"]` for operable runs that can still be
  backgrounded (not already runtime-backgrounded), and a live-service refusal (e.g. run
  already finished) is codeless `ok:false` with a reason; `background` is not stripped.

### 5. Steers, turn speed (`cd3a689d3`)

- Tracked steers (`trackSteer:true`) for Pi use the bridge socket (fork-exact):
  `steer_queue {id, text, images?}` → `{queued}` (held FIFO while busy; `queued:false` if
  idle/unavailable), `steer_withdraw {id}` → `{withdrawn}`, `steer_clear` on Stop/cancel.
  Release one per step on `turn_end`/`agent_end`/`agent_before_settle` via
  `pi.sendUserMessage(..., {deliverAs:"steer"})`, emitting `steer_released {id}`;
  `submitted_user_entry` settles the steer as read; `agent_settled` clears held steers.
  Untracked steers keep today's immediate RPC path. Providers without bridge/steer ops
  keep the transport-independent daemon-side hold baseline (release at `turn_end`, same
  `waitingSteers` bookkeeping). Flows with no steer capability are unchanged.
- `agent.steer.withdraw.request {agentId, messageId, requestId}` →
  `agent.steer.withdraw.response {requestId, agentId, messageId, withdrawn, reason?,
  error: null}`; `reason` enum exactly
  `read|released|not_found|refused|error` (fork `messages.ts:6490-6520`).
- Held-steer lifecycle on Stop/cancel/failure: held steers that were never released are
  dropped, removed from `waitingSteers`, and each emits a `user_message.undelivered`
  timeline row (messageId + text) so the native client renders it as a failed row with
  resend.
- Claude + Codex turn speed meters (Claude request speed meter timing first
  `stream_event` → stop, output tok/s, replacing `duration_api_ms` for model time; Codex
  turn meter from `thread/tokenUsage/updated` + local tool timing, excluding startup
  latency), emitted on **both** wire surfaces: the live `turn_completed` agent-stream
  event carries `metrics: AgentMetric[]` (`messages.ts:1055-1059`; native reads
  `event["metrics"]`, `AgentTimeline.swift:199-200`), and the persisted completed-turn
  footer timeline row carries `turnMetrics: AgentMetric[]` (`messages.ts:6273-6274`;
  native `AgentTimeline.swift:136,154`). Persist/project both; do not substitute one key
  for the other.

### 6. Usage (`231aa6190` + protocol)

Pragmatic 3-source registry natively in Rust (`ureq` already in daemon deps):

- **openCode-go** (`providers: ["opencode","pi"]`, 5 min TTL): OpenCode v1 auth.json
  `$XDG_DATA_HOME|~/.local/share` + `/opencode/auth.json`
  `{opencode-go:{type:"api",key}}`; Pi
  `$PI_CODING_AGENT_DIR|~/.pi/agent/auth.json` entries `opencode-go` / `opencode-go-*`
  with `type:"api_key"` (label = `value.label` or entry name; each entry its own account,
  key = sha256([authFile, entry]), harness/provider `pi`; global discovery prefers
  OpenCode accounts, Pi fallback). Calls `https://opencode.ai/console/api/go/status`
  (3 s budget, Bearer) then `https://opencode.ai/zen/go/v1/usage` fallback; mapping to
  Rolling/Weekly(wk)/Monthly(mo) windows, planLabel "Go".
- **claude** (`providers: ["claude","pi"]`, 15 min TTL): `$CLAUDE_CONFIG_DIR|~/.claude`
  `.credentials.json`; macOS Keychain via `security find-generic-password` (service
  `Claude Code-credentials` normally, suffixed `-<8hex>` where `<8hex>` = first 8 hex of
  sha256(NFC-normalized config dir) when `CLAUDE_SECURESTORAGE_CONFIG_DIR` is non-empty or
  (when unset/absent) `CLAUDE_CONFIG_DIR` is set; an explicitly empty
  `CLAUDE_SECURESTORAGE_CONFIG_DIR` forces the unsuffixed service. Account: `$USER` if it
  matches `/^[a-zA-Z0-9._-]+$/` else `claude-code-user`; 2 s timeout; no-account
  fallback; Pi auth.json `anthropic` oauth.
  `api.anthropic.com/api/oauth/usage` + `/profile` with `anthropic-beta: oauth-2025-04-20`;
  session/weekly/scoped/extra-usage mapping, plan label, rate-limit backoff.
- **codex** (`providers: ["codex","opencode","pi"]`, 5 min TTL): `$CODEX_HOME|~/.codex/auth.json`,
  OpenCode auth.json `openai` oauth entry
  (`$XDG_DATA_HOME|~/.local/share/opencode/auth.json`), Pi auth.json `openai-codex` oauth;
  `chatgpt.com/backend-api/wham/usage` with JWT `chatgpt_account_id` + email label; window
  mapping by reported duration, spend limit/credits balances.
- Disabled-provider gate from daemon provider availability (`--no-<id>` / missing binary
  as in providers snapshot): gated entries → `not_fetched` + `defaultEnabled:false`,
  not fetched, not cached. Host-scoped gated, agent-scoped not gated.
- `usage.list_reports.request {forceRefresh?: bool, agentId?, reportIds?: string[]}`
  streams `usage.list_reports.update {requestId, report: entry}` per entry, then
  `usage.list_reports.response {requestId, error: string|null}`. Legacy
  `provider.usage.list.request` maps the same registry to `{fetchedAt, providers}`.
- Full entry shape (`UsageReportEntrySchema`, fork `messages.ts:8667-8682`): `{id,
  account: {label?}, fetchedAt, sourceId, sourceLabel, icon?, defaultEnabled?,
  providerInstances?: [{id,label}], refresh?: "automatic"|"manual", report: available |
  unavailable | error | {status:"not_fetched"}, successfulAt?,
  refreshDeferred?: {reason, retryAt}, lastSuccessful?: {fetchedAt, report: available},
  loginErrors?: [{harness, report}]}`. `available` report: `{status:"available",
  planLabel?, observedAt?, windows[], balances?, details?}`; `unavailable`:
  `{status:"unavailable", problem: {kind:"expired"|"rejected"|"no_quota", status?,
  expiresAt?, refreshedBy?, detail?}}`; `error`: `{status:"error", error, retryAt?}`.
  Window: `{id,label,shortLabel?,summary?,usedPct?,remainingPct?,resetsAt?,
  durationSeconds?,runsOutAt?,shortfallPct?,tone?}`; tone from
  `toneFromUsedPct` (>90 danger, >=70 warning, else ok); remainingPct = max(0,100-usedPct).
  Disabled-provider gating emits `not_fetched` + `defaultEnabled:false`; agent-scoped
  requests (`agentId` set) skip the gate.
- Live observations: **provider parsing must be added** (grep confirms burrow
  `burrow-provider-claude`/`-codex` have no rate-limit parsing today):
  - Claude stream-json `rate_limit_event` (`rate_limit_info`) → observation windows in
    the Claude usage vocabulary; `rate_limit_info.status === "rejected"` also sets turn
    failure code `rate_limit` (fork `claude/rate-limit-usage.ts`, `agent.ts:5617-5623`).
  - Codex app-server notification `account/rateLimits/updated` → canonical
    windows/balances/plan (fork `codex/rate-limit-usage.ts:129`).
  Merge observations into cached reports without fetching, emit
  `status.usage_report_changed`; add parser unit tests with fork fixture frames.
- Cache is in-memory only (fork semantics): TTL 5 min for opencode-go/codex, 15 min for
  claude; no disk cache file (restart refetches). Expired/rejected problems carry
  `refreshedBy` (e.g. "pi"). Live observations merge into cached reports without fetching.
- Test seam: per-source base-URL override pinned as
  `BURROW_USAGE_BASE_URL_<SOURCE>` (`OPENCODE_GO`, `CLAUDE`, `CODEX`; uppercase,
  underscores) so integration tests point at a local mock HTTP server; `ureq = "3"`
  already resolves rustls + webpki-roots in `Cargo.lock`, so HTTPS works without extra
  features.

### 7. Git surface (`368f934bf`, workingCheckout from `a26fa45c6`)

- `checkout.commits.graph`: scopes `local|current|all`, `expanded` merge expansion with
  first-parent folding, `limit 1..3000` over visible rows, `hasMore`, refs
  `[{name, kind: branch|remote|tag, isCurrent, worktreePath}]`, `isOnRemote`,
  `isOnOrigin`, author/subject/hasBody; spawn budget, `GIT_OPTIONAL_LOCKS=0`.
- `checkout.commits.get`: full body + files; `checkout.commits.file_diff`: DiffFile.
- `worktreeStat` on the workspace git snapshot: `git diff --shortstat HEAD` + untracked
  additions, separate cache from base `diffStat`, keep previous known value on failure.
- `workingCheckout` resolution: inferred from latest completed edit/write/shell tool
  calls (leading `cd` targets); wire shape `{path: string, branch: string|null}` (both
  keys required); resolution runs over live provider events and persisted timeline tool
  inputs, and the resolved path/branch is persisted with the agent record;
  `workingCheckoutExists` revalidates the path on read.
- **Project keys unchanged** (skip `root:<sha>` derivation and migration; existing
  `remote:`/`host:` keys stay).

## Non-goals / explicitly skipped

- `f23b56c7a` CI/branding/updater (`APP_UPDATES_DISABLED`, flake dev shell, desktop
  build) — desktop/app only, no analogue.
- Bootstrap cleanup stack / `dispose()` (Rust Drop covers it).
- Terminal worker protocol 11 / worker sandbox adoption (no worker process in burrow).
- Marker-based Pi control transport (slash-command/base64url/`PASEO_*` notify markers) —
  removed in fork `bd2947f1e`; replaced by the bridge loopback IPC above. Other socket ops
  consumed by daemon (bg-run, tree nav, capture, pushes) are not ported in this pass; the
  IPC client design leaves room for them.
- Full fork Pi adapter/bridge set; gotgenes runtime bridge.
- Pi SDK host / vendoring / Rust reimplementation: stay on the `pi --mode rpc` sidecar.
- GitHub `--repo` workspace-host resolution (`a0f0860db`) — burrow has no forge service.
- Project key `root:<sha>` change (`a26fa45c6` key part only).
- OpenCode v2 `opencode auth export --standalone` / OAuth console branch, `opencode.db`
  SQLite reads, `codex app-server` keyring route, other 8 fork usage sources
  (copilot/grok/kimi/minimax/omp/openrouter-host/zai).
- Linux sandbox backend (Linux config enabled → hard error).
- Burrow daemon config store / `config.*` RPCs.

## Execution plan (subagent units, checkpoint between each)

1. Protocol surface + feature gates + permissions + timeline flags + `commit`/status shape.
2. Sandbox module + `burrow sandbox` CLI + launcher self-exec + ps helper + pid-lock +
   provider adaptations (Claude/Codex) + `sandboxStatus` advertisement.
3. Git: commit graph/get/file_diff + worktreeStat + workingCheckout.
4a. Pi subagent tracking + store + counts + list/clear/archive/timeline + subscriptions
    (verifiable now; starts with a recorded live Pi trace to freeze frame shapes). Owns
    handlers and flags for `providerSubagents`, `providerSubagentNesting`,
    `providerSubagentClear`, `providerSubagentArchive`, `projectedSubagentTimeline`.
4b. Bridge loopback IPC: Rust HTTP/NDJSON client (discovery re-read each request,
    token auth, error mapping/timeouts, event reconnect) + embed control-only JS bridge
    template (control server, pi.events relay, steer hold/release hooks) injected via
    `--extension`; owns only `agent.provider_subagents.control.request/response`,
    `unsupported_version` code, and the `providerSubagentControl` flag. Contract is
    landed (paseo main `bd2947f1e`, pi-extensions `57a67e6`), not gated.
5. Steer tracking hold/withdraw + Claude/Codex turn speed metrics. Pi tracked-steer ops
   `steer_queue`/`steer_withdraw`/`steer_clear` use unit 4b's bridge client, so 4b must
   land before the Pi half of unit 5; non-Pi providers use the daemon-side hold baseline.
6. Usage: three sources + registry/cache + both handlers + gating + live observations
   (incl. Claude `rate_limit_event` and Codex `account/rateLimits/updated` parsing).
7. Verification sweep + live native-app check on kefir via ktd.

## Verification

- Per area: Rust unit/integration tests with fixtures **copied into burrow** (tests must
  not read sibling repos): provider-subagent goldens from
  `../paseo-native/AppTests/Fixtures/` and fork-delta branch
  `packages/protocol/tests/fixtures/provider-subagents/` (checked out at
  `../paseo/.worktrees/fork-delta`; or extract with `git show fork-delta:<path>`),
  identical set + `SHA256SUMS`, assert checksums; timeline `.jsonl` fixtures from
  `paseo-native/AppTests/Fixtures/`; target `crates/burrow-daemon/tests/fixtures/...`.
- Bridge IPC client tests (4b): mirror the loopback bridge fixture from paseo `main`
  `bd2947f1e` `providers/pi/test-utils/fake-pi.ts` (token mint, 0600 discovery in 0700
  dir, 401, `/events` NDJSON queue max 500, `/control` op dispatch). Cover token required, missing/malformed discovery,
  socket errors, 401/403 → "token rejected", non-JSON 200, oversize →
  `no_control_channel`, stale/missing endpoint and timeout mapping, fail-fast refusal
  (no responder/shut-down) vs timeout, `unsupported_version` propagation, discovery
  unlinked + token rotated on session exit, concurrent/interleaved requests, event
  stream reconnect every 1000 ms and malformed-line skipping, control response carries
  both `accepted`/`error` and `ok`.
- Real daemon WS integration tests: echo provider for subagent/steer/commit flows; local
  mock HTTP server for usage sources via per-source base-URL override (no external
  network); real `sandbox-exec` tests `#[cfg(target_os = "macos")]` and skipped when
  already sandboxed.
- `cargo test` workspace + `cargo build --release -p burrow-daemon` / `nix build`.
- Final kefir check: isolate everything the daemon reads — tmp `BURROW_HOME`, tmp
  `XDG_CONFIG_HOME` (sandbox config lives in `$XDG_CONFIG_HOME/paseo/sandbox.json`),
  tmp `PASEO_HOME` (ps shim under `<paseo_home>/bin/ps`), non-default `--listen` port,
  `--no-paseo-lock` or verified lock isolation, `--no-push`; teardown names the tmp
  homes, sandbox config/shim and any Pi child processes. Pre-stage the paseo-native
  build and logs before the single ktd observation pass (screenshots from kefir only; no
  whole-screen capture on utgard).
