# Working on Burrow

Burrow is the standalone Rust daemon extracted from
[Crusteo](https://github.com/chicagobuss/crusteo) that runs coding agents on one
host and speaks the [Paseo](https://github.com/getpaseo/paseo) daemon WebSocket
protocol (version 1). Official Paseo apps and CLI connect to it, as do the
Crusteo desktop client and Reef (from the Crusteo repository).

## Provenance and license

This repository is a fork of the Burrow daemon extracted from Crusteo 0.3.3.
It is licensed under the Apache License, Version 2.0 (see `LICENSE`). The
`NOTICE` file records attribution to Crusteo and to Paseo, including the
portions derived from Paseo's protocol and sources. Do not remove or weaken
the attribution in `NOTICE`, `LICENSE`, or source-file notices.

## Layout

- `crates/burrow-daemon`: the `burrow` binary: listener, connections,
  subscriptions, store, persistence, agent manager, protocol handlers.
- `crates/burrow-protocol`: wire rules and typed payloads for protocol v1
  (serde only, no I/O).
- `crates/paseo-protocol`: sidecar reference crate generated from pinned
  `@getpaseo/protocol` 0.23.0, with checks, codec and round-trip tests.
- `crates/burrow-provider`: provider adapter interface and echo provider.
- `crates/burrow-provider-*`: Claude Code, Codex, pi, Antigravity and ACP
  provider adapters.
- `crates/burrow-tls`: TLS and certificate handling for `wss://`.
- `crates/fleet`: client-side directory state and timeline display.
- `crates/paseo-client`: Paseo protocol client used for compatibility and
  tests.
- `crates/term`: terminal emulation shared with the daemon.
- `docs/burrow/`: design, install, compatibility, migration audit and go-port plan docs.
- `docs/protocol/`: protocol notes and captures.
- `docs/reef/search.md`: Reef search protocol notes.
- `packaging/burrow/`: systemd units, launchd plist and macOS upgrade script.
- `scripts/`: compatibility and host-check scripts.
- `tools/protocol-gen/`: generator for `crates/paseo-protocol/src/generated`.
- `parity/captures/`: Paseo 0.22.4 daemon recordings used by
  `paseo-protocol` round-trip tests.

## Key docs

- `README.md`: project overview and quick start.
- `docs/burrow/README.md`: daemon status, flags and tests.
- `docs/burrow/install.md`: installing, running as a service, upgrading.
- `docs/burrow/design.md`: architecture and roadmap.
- `docs/burrow/compatibility.md`: latest Paseo fork protocol compatibility notes for `paseo-native` (providers, imports, queue, workspaces, MCP).
- `docs/burrow/migration-audit.md`: current client-visible parity audit and gap list.

## Build and test

This fork has not been built or tested yet. Do not assume a build succeeds
until it has been run:

```sh
cargo build --release -p burrow-daemon
cargo test -p burrow-daemon
```

The binary is `target/release/burrow`.

## Protocol pipeline

`crates/paseo-protocol` is a sidecar reference crate generated from the pinned
`@getpaseo/protocol` 0.23.0 package. `burrow-protocol` and the daemon still use
Burrow's hand-written subset; the sidecar is reference and validation only.

From `tools/protocol-gen`:

```sh
npm install
npm run generate    # rewrites crates/paseo-protocol/src/generated
npm run compare     # differential check against @getpaseo/protocol's validator
npm run typecheck
```

From the repository root:

```sh
cargo test -p paseo-protocol
```

To bump the Paseo protocol version, change the pinned version in
`tools/protocol-gen/package.json`, refresh the lockfile with `npm install`,
regenerate with `npm run generate`, then run `npm run typecheck`,
`npm run compare` and `cargo test -p paseo-protocol`. Do not edit
`crates/paseo-protocol/src/generated` by hand.

## Namespace rule

Build and environment identity uses the `BURROW_*` namespace (for example
`BURROW_VERSION`, `BURROW_COMMIT`, `BURROW_HOME`, `BURROW_LISTEN`). Wire-visible
`crusteo.*` label keys and `crusteo_t*` tier prefixes are intentionally kept
unchanged for compatibility with existing clients and persisted state. Likewise,
`PASEO_*` environment variables and Paseo client compatibility references remain
where the protocol or client expects them.

## Scope and clients

Burrow is used only by the user's own stack: `../paseo-native` and the official Paseo
iOS client. There is no requirement to share the work, support other users, or stay
upstreamable; optimize for this stack and never trade capability or simplicity for
upstreamability or third-party compatibility. Where the two clients differ, prefer
`../paseo-native` capabilities and accept feature loss on official iOS, but keep
official-client protocol compatibility (omit unimplemented `server_info.features` flags
so it degrades).

## Comments

Write code that explains itself. Where it can't, add a comment saying
**why**: a constraint, a surprise, a reason it isn't done the obvious way,
something elsewhere that depends on it. Don't write comments that say what
the code does or how it does it. They go stale without anything noticing,
and the next reader trusts them.

When you edit code, fix or delete any comment there that the change makes
wrong. Don't copy the comment density of the surrounding code.
