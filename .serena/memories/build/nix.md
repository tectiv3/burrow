# Nix build (as of 2026-12-29)

- `flake.nix`: systems `aarch64-darwin` and `x86_64-linux`; inputs `nixpkgs` (nixos-unstable) and `rust-overlay` following nixpkgs.
- Toolchain is `rust-bin.stable.latest.default.override { extensions = ["rust-src" "rust-analyzer" "clippy" "rustfmt"]; }`; no `rust-toolchain.toml` in the repo.
- `packages.default` / `packages.burrow` is `rustPlatform.buildRustPackage`: builds only `-p burrow-daemon`, installs `target/release/burrow`, `doCheck = false` because workspace tests spawn built binaries, git, and `fake-ssh`.
- `Cargo.lock` was generated locally on 2026-12-29 with `nix shell nixpkgs#cargo -c cargo generate-lockfile`; it was not part of the original import.
- `crates/burrow-tls` uses aws-lc-rs 1.18.1 (rustls `aws_lc_rs` feature), so `aws-lc-sys` 0.48 builds C via CMake. Nixpkgs' `cargoUseSystemLibs` hook exports `AWS_LC_SYS_USE_SYSTEM=1` for every buildRustPackage build, so the package must add `pkgs.aws-lc` to `buildInputs` (pkg-config in nativeBuildInputs); otherwise aws-lc-sys fails with "AWS_LC_SYS_USE_SYSTEM=1 requires a system-installed AWS-LC". `cmake` is in the devShell for local cargo builds.
- Verified 2026-12-29: `nix build .#burrow` on aarch64-darwin produced the binary (`result/bin/burrow --help` works). `x86_64-linux` build not run; tests not run.
