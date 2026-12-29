# paseo-protocol

Message types, checks and codec for the messages that Paseo clients and
daemons exchange, matching `@getpaseo/protocol` 0.23.0. This crate is a
sidecar reference for Burrow: the daemon and `burrow-protocol` still use their
hand-written protocol subset.

- `src/generated` is written by `tools/protocol-gen` from
  `@getpaseo/protocol` 0.23.0. Do not edit it by hand.
- `codec::decode` checks a message against the original's rules and then reads
  it. `codec::encode` writes one.
- Items of an unknown kind inside a list are skipped, as the original does.
  Anywhere else they fail the message.

`cargo test -p paseo-protocol` reads every message recorded in
`parity/captures` (Paseo 0.22.4 daemon recordings), writes it back and compares
the two.

Known difference: `activity_log.timestamp` accepts ISO dates only. The original
accepts whatever JavaScript's `Date` can parse.
