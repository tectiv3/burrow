# Burrow: Rust → Go port plan

Working plan for rewriting this repository's Rust workspace in Go. No code has been
written for it; nothing here changes the Rust tree. Established numbers: 13 crates,
156,704 lines of Rust (of which 29.1k in `paseo-protocol` is generated from
`@getpaseo/protocol` 0.23.0 and 18,100 in `fleet` is pure client-side reducers with no
I/O), 300 packages in `Cargo.lock`, two binaries (`burrow` and the test-only `fake-ssh`
in `crates/paseo-client/Cargo.toml:10`), no database crate.

## 1. Verdict

No hard blocker: every dependency has a Go counterpart or a narrowed replacement, the
protocol has a machine-readable source of truth, and the state machine is ordinary
async plumbing rather than something Go cannot express. What is hard is
`burrow-daemon`'s state machine — agent/timeline/inbox transitions, the exact
snapshot-plus-publish ordering under the store lock, and the terminal emulator whose
snapshot bytes existing clients may already have on screen. What is easy is storage
(JSON files plus append-only JSONL), protocol type generation (Node tool, new emitter),
and the providers (spawn a CLI, parse JSON/JSONL on stdio).

Headline effort: about 58 agent-days (11.6 agent-weeks) for daemon, providers, term,
TLS and packaging without `fleet`, or about 68 agent-days (13.6 agent-weeks) with
`fleet`. Uncertainty is ±30% until the Rust build and test baseline is actually run
(see §7). The largest single risk is the terminal emulator, not the network path.

## 2. Target layout

One Go module, `burrow`, at the repository root. Layout mirrors the crates so a Rust
reader can find the corresponding Go file, but Go's package rules flatten it into
`internal/`:

```
cmd/burrow/                 -> crates/burrow-daemon (main)
internal/daemon/            -> daemon.rs, server.rs, connection.rs, router.rs, commands.rs
internal/store/             -> store.rs, projection.rs, labels.rs, coalesce.rs
internal/persist/           -> persist.rs
internal/protocol/          -> burrow-protocol hand-written wire structs
internal/paseo/             -> paseo-protocol generated types + validator (schema.json)
internal/agents/            -> agents/{cell,inbox,turn,queue,receipt,...}.rs
internal/providers/         -> burrow-provider trait + echo
internal/providers/claude|codex|pi|acp|antigravity/
internal/term/              -> crates/term
internal/tls/               -> crates/burrow-tls
internal/mcp/               -> crates/burrow-daemon/src/mcp
internal/schedules/         -> schedules.rs
internal/worktrees/         -> worktrees.rs, git.rs
internal/paseo/client/      -> crates/paseo-client (tests only)
internal/fleet/             -> crates/fleet (if in scope)
```

Non-negotiable constraints:

- Binary name stays `burrow`; `BURROW_*` env names, `--long` flag spellings, subcommand
  names (`main.rs:195` `enum Subcommand`, including `pin` at `main.rs:412`), and
  `--help`/`--version` behavior stay as Rust has them. Help prose may change; flag and
  env precedence may not.
- CLI parsing: `urfave/cli/v3`. Reason: the CLI already has ~15 subcommands, each with
  its own flags, env bindings (`BURROW_LISTEN`, `BURROW_REQUIRE_TLS`,
  `BURROW_PASSWORD_FILE`, `BURROW_WORKTREES_ROOT`), comma-delimited lists
  (`--listen`), and a boolean-with-value parser (`main.rs:22`). stdlib `flag` has no
  subcommands and no env binding; cobra brings a larger surface for no gain here.
- Home layout and on-disk formats stay byte-compatible: `~/.burrow` (or `--home`),
  `server-id`, JSON/JSONL files written temp-then-rename, `<home>/tls-identity.pem`
  (mode 0600), `<home>/schedules/<id>.json`, `<home>/push-tokens.json`, attachments and
  upload directories named after `server_id`. Existing state must be readable by the Go
  binary with no migration step, and state written by Go must be readable by the Rust
  binary (this is what makes alternating runs and rollback safe).
- Namespace rule from `AGENTS.md` unchanged: `BURROW_*` for build and environment,
  wire-visible `crusteo.*` label keys and `crusteo_t*` tiers kept as they are, `PASEO_*`
  kept where the protocol or client expects it.
- Provenance: Apache-2.0, `LICENSE` and `NOTICE` carried over, per-file notices from
  Crusteo/Paseo preserved. A port is a derivative work; dropping attribution is not an
  option.

## 3. Dependency map

| Rust dependency | Role | Go choice | Why |
| --- | --- | --- | --- |
| tokio 1.53 | runtime, timers, sync, tasks | stdlib goroutines, channels, `context`, `time` | Direct fit for 66 spawn sites; no runtime to thread through. |
| tokio `broadcast` | store event fanout with lag | mutex + condition/bounded ring or per-subscriber queue that drops-and-reports lag | Ordering and lag semantics must match Rust, not tokio's API shape. |
| tokio-tungstenite 0.28 | WS server and client | `github.com/coder/websocket` | Maintained, `context`-aware, no cgo; gorilla is maintenance-mode. |
| hyper + http | MCP HTTP server | `net/http` | stdlib. |
| rmcp 3.17 | MCP server SDK | official Go MCP SDK (`modelcontextprotocol/go-sdk`), verified at M0 | Maturity must be proven on the actual MCP surface Burrow exposes (`internal/mcp`), not assumed. |
| alacritty_terminal 0.26 + vte 0.15 | VT parsing and screen model | `github.com/charmbracelet/x/vt`, fork allowed | Thinner than alacritty; the fork allowance exists because snapshot/restore parity is the top risk (§8). |
| portable-pty 0.9 | PTY allocation | `github.com/creack/pty` | Standard choice, works on Linux and macOS. |
| rustls 0.23 + aws-lc-rs + aws-lc-sys | TLS 1.3, ML-DSA-87, PQ kx lists | `crypto/tls` + `crypto/x509` (option A, §4), or `cloudflare/circl` + a non-stdlib stack (option B) | stdlib x509 does not expose ML-DSA and `crypto/tls` has no pluggable kx list. |
| rcgen 0.14 | self-signed identity | `crypto/x509.CreateCertificate` (A) or circl (B) | With A this is ~20 lines and no dependency. |
| webpki-roots | root store for unpinned `wss://` | `crypto/x509` system pool | Slight semantic change (system vs bundled roots); check with the unpinned-proxy case in `docs/burrow/install.md`. |
| serde / serde_json | wire and persisted JSON | `encoding/json` | The hard part is not marshalling (see §5 and §8). |
| sha2, base64, hex-ish | pins, digests, tokens | `crypto/sha256`, `encoding/base64` | stdlib. |
| uuid | ids | `github.com/google/uuid`, or `crypto/rand` hex | Match Burrow's id shape (v4 vs derived); decide at M2 from persisted fixture ids. |
| jiff | IANA time zones for schedule cron | `time.LoadLocation` | IANA tz data required; verify zone error text parity is irrelevant, zone acceptance is not. |
| cron logic | 5-field cron, no names, minute-by-minute | port `schedules.rs:207` `parse_cron` by hand | The grammar is already Burrow's own and narrow; `robfig/cron` adds seconds, descriptors and names that Burrow rejects. |
| ureq | Expo push HTTP client | `net/http` | stdlib. |
| indexmap | ordered maps | slice of pairs, or map + order slice | Only where order is observable on the wire or on disk. |
| regex 1 | schema pattern checks (`paseo-protocol/src/check.rs`) | `regexp` (RE2) | Checked: `generated/schema.json` carries no `pattern`/`format` constraints; the only regex found is the hand-written `ISO_DATE` at `check.rs:206`, which is RE2-legal. Re-verify on the full corpus at M1. |
| url | URL parsing, `?pin=` | `net/url` | stdlib. |
| clap | flags, env, subcommands | `urfave/cli/v3` | See §2. |
| tracing | structured logs | `log/slog` | Same shape (levels, key-value), no dep. |
| git worktrees | worktrees, checkout diff | `os/exec` to `git` | Rust already shells out (`git.rs:77`); same behavior, same git binary. |
| watcher/fs bits | home lock, discovery | `syscall.Flock`, `fsnotify` or polling | Match existing lock semantics (`home_lock.rs`) for two-binary safety. |
| tests | spawned binaries, fake CLIs, fake-ssh | `os/exec` + `go test` | No testing framework needed. |

Dependencies Go does not get for free: the VT emulator (`x/vt` is not a drop-in for
alacritty's screen model and snapshot fidelity); the MCP SDK (needs M0 spike); circl if
option B; a JSON-schema validator if runtime schema validation is kept, otherwise
generated validators carry it. Note also that `paseo-protocol/src/check.rs` implements
Paseo's `safeParseSkippingUnknownVariants` by hand, so the Go port needs the same
hand-written validator rather than a generic validator library.

## 4. The TLS decision

Current behavior (`crates/burrow-tls/src/lib.rs`, verified lines): server identity is
self-signed ML-DSA-87 (`PKCS_ML_DSA_87` at `:107`) for CN `burrow.invalid`, persisted as
cert+key PEM in `tls-identity.pem` (`:172`, `kept_in` at `:142`, `from_pem` at `:115`),
reused forever if present; TLS 1.3 only; provider kx preference
`[SECP384R1MLKEM1024, X25519MLKEM768]` (`:84`); client verifier `Pinned` compares
SHA-256 of cert DER against `?pin=sha256-…` (`verify_server_cert` at `:348`) and refuses
mismatch; no pin falls through to webpki roots; `supported_verify_schemes` returns only
`[ML_DSA_87]` (`:388`–`:389`); the daemon distinguishes TLS from plain WS by the first
byte `0x16` (`HANDSHAKE_RECORD` at `:34`, `starts_tls` at `:288`). The pin is out-of-band only
(startup log, `burrow pin`, `tls_endpoint`); there is no TOFU, no pin store, no wire
field carrying the fingerprint. `server_id` is independent state (`home.rs:31`,
`ids.rs:35`), not derived from the certificate. The only known TLS peers are Burrow's
own Rust client and Reef in the Crusteo repository; the official Paseo app and CLI
cannot connect to a `wss://` Burrow (`docs/burrow/install.md:193` "Encrypt it").

Option A — ECDSA P-256 identity with stdlib TLS and `crypto/x509`: one-time identity
reset. Touchpoints in a Go port: identity generation (`Identity::generate` beside
`:107`), `from_pem`/`kept_in` (`:115`, `:142`), server config (drop the kx override at
`:84`, stdlib offers X25519MLKEM768 by default), client verifier (`verify_server_cert`
at `:348`), `supported_verify_schemes` (`:388`). Migration: stop daemon, move or delete
`~/.burrow/tls-identity.pem`, restart, read the new pin from `burrow pin` or the log,
re-paste the URL/pin into each client (`docs/burrow/install.md:200`). Loss: the
certificate is no longer post-quantum; the key exchange still is, with stdlib TLS.
Gain: no `aws-lc-sys`/circl dependency, no custom TLS stack, nix drops `pkgs.aws-lc`
and `cmake` (`flake.nix:69`, `:73`).

Option B — keep ML-DSA-87 via `cloudflare/circl` and a non-stdlib TLS stack (uTLS or a
custom `crypto/tls` fork): preserves the certificate algorithm and the kx preference
list, but puts a non-stdlib handshake implementation in the trust path of a daemon that
listens on a network, and adds two dependencies the Rust build did not need for that
purpose. If Go's stdlib later exposes ML-DSA signing (it is internal today), B collapses
into a small change; it does not today.

Must be checked in the Crusteo repository before choosing A: Reef's TLS client
implementation — whether it pins and validates with a scheme list of
`[ML_DSA_87]` (like this repo's `:388`) or accepts ECDSA, whether it enforces the kx
group list, and how it handles a pin mismatch. If Reef hardcodes ML-DSA-87 as the
only accepted signature scheme, option A requires a Reef change (or a mixed-mode
window), which is outside this repository's control and changes the migration cost.
Also check whether any installed Reef or Crusteo client has a compiled-in pin store
that would need re-seeding.

Recommendation: option A, conditional on the Reef check coming back clean (accepts
ECDSA P-256 and does not require ML-DSA). The migration costs one pin re-paste per
client and one daemon restart; it removes a C crypto build and keeps Go's TLS stack
within the standard library, which is the difference between a reviewable port and a
crypto rewrite. Option B remains the fallback if Reef cannot be changed in the same
window. Note the kx preference in Rust is already a preference, not a requirement
(X25519MLKEM768-only peers are accepted), so option A narrows the algorithm of the
certificate, not the ability to reach classical peers; classical-only peers stay
refused in both options, which is intended.

## 5. Protocol strategy

`crates/paseo-protocol/src/generated/schema.json` (from `@getpaseo/protocol` 0.23.0,
pinned in `tools/protocol-gen/package.json:15`) is the source of truth. Keep the Node
tool and add a Go emitter next to the Rust one: `npm run generate` writes both
`crates/paseo-protocol/src/generated` and `internal/paseo/generated`, and the Go emitter
also emits the validator tables that `check.rs` hand-implements today. The differential
check (`npm run compare`) stays in Node and gains a Go target, or M1 adds a tiny Go
binary that runs the same corpus through Paseo's validator and Go's validator and diffs
the outcomes; either way the comparison is against Paseo's own `zod` validator, not
against the Rust port. `parity/captures/` stays; its round-trip tests move to Go.

Decision on `burrow-protocol`: one generated layer plus thin hand-written types.
Generated code covers Paseo message types (the 0.23.0 schema). Hand-written Go covers
envelopes, directory/timeline/inbox payloads that Burrow itself defines and that the
schema does not describe (`burrow-protocol` plus the daemon's own request kinds and
error shapes). Do not keep two overlapping hand-written copies of Paseo types; where
`burrow-protocol` currently mirrors a schema type, the generated type replaces it and
a thin wrapper carries only Burrow's extra fields.

Unsettled tension to resolve at M1: `docs/burrow/compatibility.md:32` and `:406` declare
the compatibility target for Burrow 0.3.0 as Paseo 0.19.1, while the sidecar pins
0.23.0 and `docs/burrow/install.md:131` cites 0.19.1's rules. The parity captures are
from 0.22.4. Decide which version the Go daemon targets (the 0.23.0 schema with
Burrow's 0.19.1 behavior deltas, or a 0.19.1 pin) before generating Go types, because
the answer changes which fields are required and which variants exist.

Serde semantics that `encoding/json` does not give you, and so are explicit work in
M1: internally tagged enums (`#[serde(tag = "kind", rename_all = "kebab-case")]`),
adjacent tagging, `rename_all = "camelCase"` on every struct, `skip_serializing_if`
omission, `Option` as null-vs-absent, unknown-variant skipping
(`safeParseSkippingUnknownVariants`), and integer sizes. Plan: generated types use
explicit `json.RawMessage` + a tagged dispatch layer or generated `UnmarshalJSON`, plus a
round-trip contract test over every capture. Do not rely on default struct tagging.

## 6. Milestones

Effort in agent-days, one agent working one bounded deliverable per run.

| Milestone | Deliverable | Exit gate (observable artifact) | Effort |
| --- | --- | --- | --- |
| M0 Harness and oracles | Dual-binary differential harness: one WS client suite run against Rust `burrow` and Go `burrow`; capture replay; golden fixtures (persist files, term snapshots produced by Rust); TLS interop matrix script; spikes for `x/vt`, Go MCP SDK, `coder/websocket`; establish the Rust build/test baseline (currently unverified) | `cargo build --release` and `cargo test` results recorded with pass/fail counts; both binaries answer the same recorded script with diffable transcripts; three spikes produce a committed decision note with working code paths | 5 |
| M1 Protocol and codegen | Go types from `schema.json`, Go validator, Go emitter in `tools/protocol-gen`; `burrow-protocol` hand types | Every `parity/captures` recording round-trips through Go types and the Go validator agrees with Paseo's validator on every message (diff report empty); version target decided in writing | 7 |
| M2 Store and persistence | In-memory store, event fanout (snapshot+push atomic, lag reporting), JSON/JSONL files, `server_id`, project keys | Golden persist files written by Rust are read by Go and re-written byte-identically, and files written by Go are read and re-written byte-identically by Rust; a lagged subscriber test shows the same drop/notify outcome as Rust | 6 |
| M3 Daemon core | Listener, ws/wss sniff on port, connections, router, subscriptions, directory/timeline/envelope, inbox and agent-cell state machine, commands, schedules, worktrees, MCP server, push | The M0 differential suite passes against recordings and scripts; wire frames from Go match Rust's for the scripted scenarios (normalized for ids/timestamps); schedules fire and persist in `<home>/schedules/<id>.json` in Paseo's format | 19 |
| M4 Providers | Echo, then claude, codex, pi, acp, antigravity | Per-provider fixture tests with fake CLIs; Go adapter and Rust adapter produce the same timeline events and persisted rows from the same fake CLI script | 10 |
| M5 Terminals and term | `creack/pty` + chosen VT emulator; snapshot/restore/attachment replay; DSR/DA replies; key and paste encoding; selection | Golden corpus from Rust `term` (snapshots, replay bytes, captures, key/paste encodings) reproduced by Go byte-for-byte; a client consuming a Go-emitted attachment replay sees the same screen as from Rust | 5 |
| M6 TLS, client, fleet, packaging | Option A or B landing; pin/endpoint compatibility; `burrow pin`; `buildGoModule` in `flake.nix` without `aws-lc`/`cmake`; launchd/systemd units and upgrade script; `paseo-client` and `fleet` ports | TLS matrix shows Go server accepted by Rust client with matching pin and Rust server accepted by Go client; `nix build` produces a working `burrow` on both systems; both binaries run alternately on the same `~/.burrow` without rewriting state unexpectedly; rollback documented | 6 (+10 with `fleet`) |

Totals: 58 agent-days (11.6 weeks) through M6 without `fleet`; 68 agent-days (13.6
weeks) with `fleet`. If `fleet` is dropped from scope, the 8–12-week figure applies.

## 7. Verification doctrine

An oracle exists: the Rust binary plus the captures in `parity/captures/`. A port claim
of "works" means a real artifact — identical persisted bytes after a Rust→Go→Rust
cycle, identical wire frames on replay, an identical term snapshot from the same input
bytes, a TLS handshake between a Rust peer and a Go peer that succeeds with the pin and
fails with a wrong pin. Log lines, self-tests that measure adjacent behavior, and "the
test suite passed" are not evidence. No milestone gate may substitute a proxy signal for
one of these artifacts.

Caveat that gates everything: the Rust build and test baseline is currently unverified
(`flake.nix:78` sets `doCheck = false`; the repo notes say tests have not been run;
`nix build .#burrow` succeeded on aarch64-darwin per repo memory, and x86_64-linux and
the test suite have not been confirmed). M0 must record the baseline before any parity
gate is trusted, because a failing Rust oracle makes a Go mismatch unreadable.

## 8. Risks

| Risk | Why it bites | Mitigation |
| --- | --- | --- |
| Terminal emulator parity | `x/vt` is thinner than alacritty+vte; snapshots, cursor/color encoding, selection, DSR/DA replies may diverge | Rust-generated golden corpus first (M0/M5); fork allowance; snapshot serialization owned by Burrow, not the library. |
| tokio cancellation and broadcast semantics | `select!` drops futures at await points; broadcast lag, ordering and exact snapshot+push under the store lock (`daemon.rs:211`, `:294`, lag at `connection.rs:416`, `agents/requests.rs:157`) are observable on the wire | Mutex + explicit event ring designed in M2; lag tests; differential replay of reconnect scenarios. |
| serde JSON semantics vs `encoding/json` | Tagged enums, camelCase, skip/omit, null vs absent, unknown-variant skipping | Generated marshal/unmarshal layer plus capture round-trip contract test (M1). |
| regexp RE2 gap | No backreferences or lookaround; schema patterns could use them | Checked now: none in `schema.json`; hand-written patterns in `check.rs` are RE2-legal; re-check on every schema bump. |
| MCP SDK maturity | Go MCP SDK is younger than rmcp; tool surface may lack features Burrow uses | M0 spike against the real MCP endpoints; fallback is a small hand-written JSON-RPC handler over `net/http`. |
| Reef TLS peer | Reef's client may require ML-DSA-87 (like `:389`) or the kx list | Check in Crusteo before choosing A; option B fallback; option choice recorded as an open decision. |
| 0.19.1 vs 0.23.0 protocol divergence | Docs target 0.19.1, sidecar pins 0.23.0, captures are 0.22.4 | Settle target at M1 before codegen; keep captures in sync with the chosen version. |
| 300-package lockfile shrinks, new Go dependency risk | Fewer deps but new ones (x/vt, MCP SDK, uTLS/circl if B, urfave/cli) | Each new dep gets an M0 or milestone spike and a documented reason; stdlib first. |
| Licensing and attribution | Port is a derivative of Apache-2.0 code with Paseo notices | Keep `LICENSE`, `NOTICE`, file notices; record provenance in the new files' headers. |
| Losing test coverage in the rewrite | No test-parity assumption; Rust tests encode hard-won behavior (inbox, receipts, queue sync, TLS) | Port tests alongside code, or replace with differential cases from the oracle; do not delete a Rust behavior without a fixture that pins it. |

## 9. Open decisions

1. Is `fleet` in scope for the port (18,100 lines, pure reducers, client-side only)?
   Answer changes the headline from 11.6 to 13.6 agent-weeks.
2. TLS option A (ECDSA P-256 identity, one-time pin re-paste) or B (circl + non-stdlib
   stack, keep ML-DSA-87)? Recommendation A, after the Reef check.
3. Protocol target version: 0.23.0 (sidecar pin) or 0.19.1 (`docs/burrow/compatibility.md`
   target), and how the 0.22.4 captures are updated.
4. Keep the Rust tree buildable during the transition (so alternating runs and rollback
   stay possible), or freeze it after the last green baseline?
5. Does the Go `burrow` replace the nix package `burrow` at cutover, or coexist as a
   second package/attribute during transition?
6. For option A: is a Reef-side change acceptable in the same window? If not, is a
   mixed-mode window (both identities accepted) required, and who owns the Reef change?
