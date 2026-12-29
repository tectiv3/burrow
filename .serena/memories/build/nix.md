# Nix build (as of 2026-12-29)

- `flake.nix`: systems `aarch64-darwin` and `x86_64-linux`; inputs `nixpkgs` (nixos-unstable) and `rust-overlay` following nixpkgs.
- Toolchain is `rust-bin.stable.latest.default.override { extensions = ["rust-src" "rust-analyzer" "clippy" "rustfmt"]; }`; no `rust-toolchain.toml` in the repo.
- `packages.default` / `packages.burrow` is `rustPlatform.buildRustPackage`: builds only `-p burrow-daemon`, installs `target/release/burrow`, `doCheck = false` because workspace tests spawn built binaries, git, and `fake-ssh`.
- `Cargo.lock` was generated locally on 2026-12-29 with `nix shell nixpkgs#cargo -c cargo generate-lockfile`; it was not part of the original import.
- `crates/burrow-tls` uses aws-lc-rs 1.18.1 (rustls `aws_lc_rs` feature), so `aws-lc-sys` builds C via CMake; `cmake` is in both devShell and `nativeBuildInputs`, `pkg-config` alongside it, `apple-sdk` on Darwin.
- NOT VERIFIED: no `nix build`, `nix flake check`, or cargo build/test has been run for this repo. First real `nix build .#burrow` must confirm cargoBuildFlags/installPhase/doCheck and aws-lc-sys CMake behavior under Nix.
