# Burrow wire-conformance run against paseo fork tests

Date: 2026-12-31 (host utgard, aarch64-darwin, Node v24.21.0)
Burrow binary: `target/release/burrow` built with `nix develop -c cargo build --release -p burrow-daemon`.

## Harness (in ../paseo, committed)

- `packages/server/src/server/test-utils/burrow-daemon.ts` (new): spawns the real Burrow binary. Flags:
  `--home <tmp>/.burrow --listen <host>:<freeport> --server-id srv_test_<per-home> --allow-host 127.0.0.1 --allow-host localhost --echo-provider --no-paseo-lock --no-push --no-claude --no-codex --no-pi --no-agy --no-cursor --no-opencode --no-gemini`
  (plus `--advertise-version` when `daemonVersion` is passed). Isolated env: `PASEO_HOME=<tmp>/.paseo`, `BURROW_HOME=<tmp>/.burrow`, `XDG_CONFIG_HOME=<tmp>/.config`, password env/`BURROW_LISTEN`/`BURROW_REQUIRE_TLS` stripped. Waits for TCP accept on 127.0.0.1:<port>; SIGTERM then SIGKILL on close; removes only dirs it created unless `cleanup:false`. Exposes `{ port, paseoHome, workDir, ownerEndpoint, config, daemon, close }` with `daemon.getServerId/getOwnerEndpoint/stop` and an `agentManager` shim that throws for in-process-only `appendTimelineItem`/`getAgent`.
- `packages/server/src/server/test-utils/paseo-daemon.ts`: dispatches to the spawn fixture when `PASEO_TEST_DAEMON=burrow`; default in-process TS daemon unchanged.
- `packages/server/src/server/websocket-server.daemon-password.test.ts`: wraps the suite in `describe.skipIf(process.env.PASEO_TEST_DAEMON === "burrow")` because Burrow cannot read Paseo bcrypt config hashes and lacks Paseo's live password-management/owner-IPC API; static `PASEO_PASSWORD`/`--password-file` is a separate, narrower feature.

## Run commands

Build:
```sh
cd /Users/fenrir/code/burrow && nix develop -c cargo build --release -p burrow-daemon
```

Complete selected run (run in two passes locally because the first combined run was interrupted after ~5 min; combining them is equivalent):
```sh
cd /Users/fenrir/code/paseo/packages/server
PASEO_TEST_DAEMON=burrow BURROW_BIN=/Users/fenrir/code/burrow/target/release/burrow \
  ../../node_modules/.bin/vitest run \
  src/server/websocket-server.file-transfer.e2e.test.ts \
  src/server/websocket-server.liveness.e2e.test.ts \
  src/server/daemon-e2e/connection-offer.e2e.test.ts \
  src/server/daemon-e2e/frame-compression.e2e.test.ts \
  src/server/daemon-e2e/oversized-message.e2e.test.ts \
  src/server/daemon-e2e/terminal-byte-headless-parity.e2e.test.ts \
  src/server/owned-subscriptions-client.e2e.test.ts \
  src/server/connected-clients.e2e.test.ts \
  src/server/client-activity.e2e.test.ts \
  src/server/daemon-e2e/terminal-workspace-sdk.e2e.test.ts \
  src/server/websocket-server.daemon-password.test.ts \
  --maxWorkers=1
```
First pass (8 files): file-transfer, connection-offer, frame-compression, terminal-byte-headless-parity, owned-subscriptions-client, connected-clients, client-activity, terminal-workspace-sdk. Second pass (3 files): liveness, oversized-message, daemon-password. Run logs were temporary.

## Results (100 tests total: 27 passed, 53 failed, 20 skipped)

| Test file | Passed | Failed | Skipped |
|---|---:|---:|---:|
| websocket-server.liveness.e2e.test.ts | 1 | 0 | 0 |
| websocket-server.file-transfer.e2e.test.ts | 0 | 3 | 0 |
| daemon-e2e/connection-offer.e2e.test.ts | 2 | 1 | 0 |
| daemon-e2e/frame-compression.e2e.test.ts | 1 | 6 | 0 |
| daemon-e2e/oversized-message.e2e.test.ts | 1 | 2 | 0 |
| daemon-e2e/terminal-byte-headless-parity.e2e.test.ts | 1 | 0 | 0 |
| owned-subscriptions-client.e2e.test.ts | 0 | 3 | 0 |
| connected-clients.e2e.test.ts | 0 | 7 | 0 |
| client-activity.e2e.test.ts | 0 | 19 | 0 |
| daemon-e2e/terminal-workspace-sdk.e2e.test.ts | 21 | 12 | 0 |
| websocket-server.daemon-password.test.ts | 0 | 0 | 20 |

## Real Burrow protocol / behaviour gaps (24 failures + 20 skipped)

### 1. `server_info.features` omitted (9 failures + gates)
Burrow's `P0_FEATURES` omits flags Paseo clients and these tests gate on; wire message is `session` → `status` (`payload.status = "server_info"`):
- `connectedClients` — connected-clients `lists and observes live sessions...`: `expect(owner.getLastServerInfoMessage()?.features?.connectedClients).toBe(true)` got `undefined`.
- `connectedHosts` — connected-clients `reports outbound host scopes/version...`: client threw `Update the managing daemon to use connected hosts` (`code: unsupported_capability`).
- `terminalCollection` — terminal-workspace-sdk `host-wide terminal observation...` and `terminal collection reports workspace script ownership...`: got `undefined`; client also throws `Update the host to list terminals across workspaces.`
- `terminalCreateWithId` — terminal-workspace-sdk `a terminal created with a UUID...` and `...opaque string...`: `expect(...features?.terminalCreateWithId).toBe(true)` got `undefined`.
- `frameCodecs` — frame-compression `answers a hello that advertises a codec ...`: `server_info` matches failed on missing `features.frameCodecs: ["deflate-raw"]` (and the hello advertised `capabilities.frame_codecs`).
- `daemonPasswordManagement` — connected-clients `keeps one session for a device that reconnects with the password it just set`: client threw `Update the host to manage the daemon password.`

### 2. Compressed/binary frame transport absent (4 failures, timeouts)
- frame-compression `daemon rejects a decompression bomb with close code 1002...`: timed out at 30 s; Burrow never closed the socket / did not process hello `capabilities.frame_codecs:["deflate-raw"]` + binary opcode `0x31` frame.
- file-transfer `a large file stays ordered...`: `file_explorer_request` with `acceptBinary:true` timed out 30 s waiting for binary FileTransfer frames (`FileBegin`/`FileChunk`/`FileEnd`); no binary frames arrived.
- file-transfer `malformed chunk metadata closes the daemon socket with a protocol error`: sent binary `[0x31,2,0,3,65]`; timed out 30 s waiting for close code `1002` (socket stayed open).
- (frame-compression `negotiates deflate-raw...` would also test this but is blocked first by missing `claude` provider; see fixture section.)

### 3. `checkout.diff.get.request` unknown request (1 failure)
- oversized-message `a direct client receives progress before a large response completes`: `DaemonRpcError: Unknown request, try upgrading the daemon (currently v0.2.0-burrow+2c4829c-dirty)` for request `checkout.diff.get.request`, code `unknown_schema`. Burrow implements `subscribe_checkout_diff_request`, not the legacy get RPC.

### 4. Other unknown session requests (3 failures)
All return `rpc_error` with `code: "unknown_schema"`, message `Unknown request, try upgrading the daemon (currently v0.2.0-burrow+2c4829c-dirty)`:
- owned-subscriptions-client `public SDK scope cancellation during bootstrap...`: `diagnostics.request`.
- terminal-workspace-sdk `plugin handlers operate terminals...`: fails at setup on `set_daemon_config_request` (after `patchDaemonConfig({pluginsEnabled:true})`), before `plugin.directory.install.request`/`plugin.rpc.invoke.request`.
- terminal-workspace-sdk `script status started and stopped...`: `start_workspace_script_request` (also no `script_status_update` support).

### 5. Terminal semantics gaps (7 failures)
- terminal-workspace-sdk `a terminal created with a UUID...` / `...opaque string...`: `create_terminal_request` ignores client-supplied `terminalId` (burrow generates its own UUID); feature flag also missing.
- `a create without a terminal id is given a trm_ id`: `create_terminal_response.terminal.id` was a bare UUID (`8fcdefde-...`), expected `/^trm_[0-9a-f]{16}$/`.
- `a second create with a taken terminal id is refused...`: expected `{terminal:null,error:"terminal_id_in_use"}`, got `error:null` (second terminal created).
- `concurrent creates with one terminal id...`: expected `[null,"terminal_id_in_use"]`, got `[null,null]`.
- `a missing command fails creation...`: error text mismatch; expected `paseo-test-absent-terminal-command: command not found`, got `paseo-test-absent-terminal-command: U…` (Burrow returns raw OS/portable-pty error).
- `SDK creates a command terminal and sends literal input and key tokens`: after `kill_terminal_request` response `{success:true}`, `list_terminals_request` still returned the killed terminal; expected `[]` immediately (Burrow removes only asynchronously when the PTY thread reaps the child).

### 6. Connected clients / password features (4 password-suite failures + 1 list feature)
- done above via missing `connectedClients`/`daemonPasswordManagement`/`connectedHosts`.
- connected-clients password describe (4 tests) additionally hit `daemon.clients.list.request` → `unknown_schema`; the fixture ignores `auth` (Paseo bcrypt hash) because Burrow cannot read Paseo bcrypt config.
- websocket-server.daemon-password.test.ts: 20 tests skipped — Burrow only supports a static plaintext password (`PASEO_PASSWORD`/`--password-file`) and hashes for its own auth, not Paseo's bcrypt `config.json`, live password set/remove RPCs, owner IPC endpoint (`ownerEndpoint` is absent), config reload eviction, or `passwordManagedByEnv` accepted-mutation semantics.

## Fixture / harness limitations (not classified as Burrow wire gaps)

- **No Paseo fake provider injection (26 failures):** Paseo's in-process tests use injected fake `claude`/`codex` agent clients (`createTestAgentClients`). A spawned Burrow offers only `echo`; tests creating `provider:"claude"` or `"codex"` fail immediately with `Provider 'claude' is not available` / `Provider 'codex' is not available`. Affected: client-activity (19), frame-compression (4), file-transfer `an awaited timeline framing overflow...` (1), oversized-message `fails the send...` (1), owned-subscriptions-client (2). These tests did not exercise their intended wire paths.
- **In-process `daemonManager` shim:** `daemon.daemon.agentManager.appendTimelineItem`/`getAgent` are in-process Paseo test affordances with no wire RPC; the shim throws a clear error. Tests relying on timeline injection are blocked even where a provider exists.
- **Paseo state layout:** `daemon.paseoHome` is a Paseo-style `.paseo` directory, while Burrow state lives in `.burrow`; terminal-workspace-sdk `editing paseo.json refreshes...` failed reading Paseo sqlite `paseoHome/paseo.db` (`No stored workspaces at .../.paseo/paseo.db`) — fixture/state-format mismatch, not wire.
- **Non-wire tests:** connection-offer tests 1–2 passed but call Paseo's local `generateLocalPairingOffer`/keypair helpers against `.paseo`; no Burrow wire request is involved, so these passes are not conformance evidence. connection-offer test 3 independently spawns Paseo's TS supervisor with `--no-relay` and timed out waiting for its listening log (`timed out waiting for server listening log`); unrelated to the Burrow fixture.
- **Passing Burrow coverage worth noting:** liveness lease expiry (1), terminal byte-stream headless parity (1), oversized-create rejection with connection kept up (1), and 21 terminal-workspace-sdk assertions (CLI capture validation/error codes, workspace/terminal ownership listing, archived/unknown owner rejection, blank terminal id rejection).

## Cleanup verified

`pgrep -fl 'burrow|vitest'` empty; temp `paseo-home-*`/`paseo-work-*` dirs from this run removed.

## P0.1 binary frame transport delta (uncommitted)

- `server_info.features.binaryChunkingV1: true` is advertised now; `fsEntryOps` and `workspaceFileEditing` remain absent until P0.2/P0.3.
- `0x31` receive/validation (no frame codecs; ENCODED rejected with 1002) and outbound chunking above the 512 KiB direct frame budget are implemented and gated on hello capability `binary_chunking_v1`.
- Reran `src/server/websocket-server.file-transfer.e2e.test.ts -t "malformed chunk metadata"`: 1 passed (2 skipped). The other file-transfer cases still need P0.2's binary `file_explorer_request` streaming and P0.3's upload store.
- Reran `src/server/daemon-e2e/oversized-message.e2e.test.ts`: 1 passed (oversized creation rejected with connection kept up), 2 failed outside P0.1 — `fails the send` needs the unavailable `claude` provider; large-response progress still lacks `checkout.diff.get.request`.
- `frame-compression.e2e.test.ts` deflate-raw cases remain explicitly out of scope; only unencoded chunking exists.

## P0.3 FS writes + upload delta (uncommitted)

- `server_info.features.fsEntryOps`, `workspaceFileEditing` and `fileByteWrites` are advertised now; byte writes are implemented via `contentEncoding: "base64"`.
- `fs.entry.create.request` creates files with exclusive `wx` mode `0644` and directories non-recursively; existing names return `success:false` with `"<name>" already exists`, with the Paseo daemon-state guard and workspace containment applied.
- `fs.file.write.request` performs atomic `.paseo-<uuid>.tmp` replace with `expectedRevision` preferred over `expectedModifiedAt`, returns `written`/`conflict`/`error` per Paseo, and never creates missing files.
- `file.upload.request` begins a connection-scoped upload collected from `0x10`/`0x11`/`0x12` frames via `UploadCollector`; complete uploads land in `<paseoHome>/uploads/upload_<uuid>/<sanitized name>` and answer `file.upload.response` with the absolute attachment path. Malformed frames stay dropped per P0.1; partial/early-close uploads leave no files.
- Rust tests: `crates/burrow-daemon/tests/file_writes.rs` plus existing `file_explorer`, `frame_transport`, `wire` suites. Conformance fixtures for these handlers were not rerun in this component.
