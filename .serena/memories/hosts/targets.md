# Host targets

- `utgard`, `kefir`: `aarch64-darwin` (Apple silicon Macs).
- `casa`: `x86_64-linux` (Ubuntu, x86_64); Nix is single-user/daemonless, 3.7 GB RAM, 4 cores.
- Nix versions: utgard 2.35.3, kefir 2.35.6.
- utgard has no `cargo`/`rustc` on PATH; Rust tooling comes from Nix.
