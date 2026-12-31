# Burrow

Burrow is a standalone Rust daemon that runs coding agents on one host and
speaks the [Paseo](https://github.com/getpaseo/paseo) daemon WebSocket protocol,
version 1. It targets the current Paseo fork HEAD (`../paseo`, `packages/protocol`
0.23.x) for the `paseo-native` client; older Paseo versions, Crusteo and Reef are
not supported targets.

Burrow was extracted from the Crusteo repository as a standalone fork of the
Burrow 0.3.3 daemon. This fork has not yet been built or tested; the code is
being staged from the Crusteo source tree.

## Status

- Rust daemon speaking Paseo daemon protocol v1.
- Latest Paseo fork target (`packages/protocol` 0.23.x, `paseo-native` only, no
  backward compatibility); compatibility notes in
  [docs/burrow/compatibility.md](docs/burrow/compatibility.md), current
  client-visible gaps in [docs/burrow/migration-audit.md](docs/burrow/migration-audit.md).
- Runs next to Paseo's daemon on its own port (`127.0.0.1:6797`) and state
  folder (`~/.burrow`), or replaces Paseo on a host and imports its state.

## Providers

Burrow uses your own installed agent CLIs:

- Claude Code
- Codex
- pi
- Antigravity (`agy`)
- Cursor, OpenCode and Gemini CLI through the Agent Client Protocol (ACP)

## Repository layout

- `crates/burrow-daemon`: the `burrow` binary.
- `crates/burrow-protocol`: protocol v1 wire types and rules.
- `crates/paseo-protocol`: sidecar reference crate generated from the pinned
  `@getpaseo/protocol` 0.23.0 package, with schema checks, codec and round-trip
  tests.
- `crates/burrow-provider`: provider interface and echo provider.
- `crates/burrow-provider-claude`, `-codex`, `-pi`, `-antigravity`, `-acp`:
  provider adapters.
- `crates/burrow-tls`: TLS support for `wss://`.
- `crates/fleet`, `crates/paseo-client`, `crates/term`: client/timeline and
  terminal support crates.
- `docs/burrow/`, `docs/protocol/`, `docs/reef/search.md`: documentation.
- `packaging/burrow/`: systemd units, launchd plist and upgrade script.
- `scripts/`: compatibility and host-check scripts.
- `tools/protocol-gen/`: Node generator that turns `@getpaseo/protocol` into
  `crates/paseo-protocol/src/generated`.
- `parity/captures/`: Paseo 0.22.4 daemon recordings used by
  `paseo-protocol` round-trip tests.

## Quick start

Build from source:

```sh
cargo build --release -p burrow-daemon
./target/release/burrow --help
```

The build has not been run in this fork yet, and there are no prebuilt release
binaries for this repository yet.

For service setup, TLS, passwords, upgrading and moving a host from Paseo, see
[docs/burrow/install.md](docs/burrow/install.md).

## Protocol pipeline

`crates/paseo-protocol` is a sidecar reference implementation generated from
the pinned `@getpaseo/protocol` 0.23.0 package. The daemon and
`burrow-protocol` still use Burrow's hand-written protocol subset; the sidecar
is used for reference and validation.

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

`paseo-protocol`'s recordings test reads the Paseo 0.22.4 captures in
`parity/captures` and checks that each message survives decode and encode.

To move to a new Paseo protocol release, change the pin in
`tools/protocol-gen/package.json`, install to refresh the lockfile, run
`npm run generate`, then `npm run typecheck`, `npm run compare` and
`cargo test -p paseo-protocol`.

## Documentation

- [docs/burrow/README.md](docs/burrow/README.md): daemon status, flags, tests.
- [docs/burrow/install.md](docs/burrow/install.md): install and operations.
- [docs/burrow/design.md](docs/burrow/design.md): architecture and roadmap.
- [docs/burrow/compatibility.md](docs/burrow/compatibility.md): latest-only
  provider and subsystem compatibility notes.
- [docs/burrow/migration-audit.md](docs/burrow/migration-audit.md): current
  `paseo-native` client-visible parity audit and gap list.
- [docs/protocol/](docs/protocol/): protocol captures and notes.

## Compatible clients

Burrow speaks Paseo daemon protocol v1 against the current Paseo fork for the
`paseo-native` client, for the features it advertises. See
[docs/burrow/compatibility.md](docs/burrow/compatibility.md) for the latest-only
compatibility notes and [docs/burrow/migration-audit.md](docs/burrow/migration-audit.md)
for the current client-visible gaps.

## License and attribution

Licensed under the Apache License, Version 2.0. See [LICENSE](LICENSE) and
[NOTICE](NOTICE) for attribution to Crusteo, Paseo and Corso.
