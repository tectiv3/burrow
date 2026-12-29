# Burrow

Burrow is a standalone Rust daemon that runs coding agents on one host and
speaks the [Paseo](https://github.com/getpaseo/paseo) daemon WebSocket protocol,
version 1. Official Paseo apps and CLI connect to it, as do the Crusteo desktop
client and Reef.

Burrow was extracted from the Crusteo repository as a standalone fork of the
Burrow 0.3.3 daemon. This fork has not yet been built or tested; the code is
being staged from the Crusteo source tree.

## Status

- Rust daemon speaking Paseo daemon protocol v1.
- Paseo compatibility target: 0.19.1, with the known gaps recorded in
  [docs/burrow/compatibility.md](docs/burrow/compatibility.md).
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
- `crates/burrow-provider`: provider interface and echo provider.
- `crates/burrow-provider-claude`, `-codex`, `-pi`, `-antigravity`, `-acp`:
  provider adapters.
- `crates/burrow-tls`: TLS support for `wss://`.
- `crates/fleet`, `crates/paseo-client`, `crates/term`: client/timeline and
  terminal support crates.
- `docs/burrow/`, `docs/protocol/`, `docs/reef/search.md`: documentation.
- `packaging/burrow/`: systemd units, launchd plist and upgrade script.
- `scripts/`: compatibility and host-check scripts.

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

## Documentation

- [docs/burrow/README.md](docs/burrow/README.md): daemon status, flags, tests.
- [docs/burrow/install.md](docs/burrow/install.md): install and operations.
- [docs/burrow/design.md](docs/burrow/design.md): architecture and roadmap.
- [docs/burrow/compatibility.md](docs/burrow/compatibility.md): compatibility
  matrix and known gaps.
- [docs/burrow/protocol-inventory.md](docs/burrow/protocol-inventory.md):
  protocol v1 message inventory.
- [docs/protocol/](docs/protocol/): protocol captures and notes.

## Compatible clients

Burrow speaks Paseo daemon protocol v1, so Paseo's official clients and CLI
work against it for the features it advertises. Crusteo and Reef also connect
to it. See [docs/burrow/compatibility.md](docs/burrow/compatibility.md) for the
versions checked and the current limitations.

## License and attribution

Licensed under the Apache License, Version 2.0. See [LICENSE](LICENSE) and
[NOTICE](NOTICE) for attribution to Crusteo and Paseo.
