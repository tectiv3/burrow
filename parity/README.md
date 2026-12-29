# Parity captures

`captures/` holds Paseo 0.22.4 daemon recordings from Corso. They are used by
`crates/paseo-protocol`'s round-trip test (`tests/recordings.rs`): every recorded
message must decode and re-encode without losing, adding or changing fields.

The full parity scenario harness from Corso has not been ported to Burrow yet.
