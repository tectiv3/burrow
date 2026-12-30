{
  description = "Burrow - Paseo-compatible coding agent daemon";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";
    rust-overlay = {
      url = "github:oxalica/rust-overlay";
      inputs.nixpkgs.follows = "nixpkgs";
    };
  };

  outputs =
    {
      self,
      nixpkgs,
      rust-overlay,
      ...
    }:
    let
      systems = [
        "aarch64-darwin"
        "x86_64-linux"
      ];
      forAllSystems =
        f:
        nixpkgs.lib.genAttrs systems (
          system:
          f (
            import nixpkgs {
              inherit system;
              overlays = [ (import rust-overlay) ];
            }
          )
        );
      toolchainFor =
        pkgs:
        pkgs.rust-bin.stable.latest.default.override {
          extensions = [
            "rust-src"
            "rust-analyzer"
            "clippy"
            "rustfmt"
          ];
        };
    in
    {
      packages = forAllSystems (
        pkgs:
        let
          toolchain = toolchainFor pkgs;
          rustPlatform = pkgs.makeRustPlatform {
            cargo = toolchain;
            rustc = toolchain;
          };
        in
        rec {
          default = burrow;
          burrow = rustPlatform.buildRustPackage {
            pname = "burrow";
            version = (pkgs.lib.importTOML ./Cargo.toml).workspace.package.version;
            src = self;
            BURROW_COMMIT = self.rev or self.dirtyRev or "unknown";
            cargoLock.lockFile = ./Cargo.lock;
            cargoBuildFlags = [
              "-p"
              "burrow-daemon"
            ];

            nativeBuildInputs = [
              pkgs.cmake
              pkgs.pkg-config
            ]
            ++ pkgs.lib.optional pkgs.stdenv.hostPlatform.isDarwin pkgs.clang;
            buildInputs =
              [
                pkgs.aws-lc
                pkgs.sqlite
              ]
              ++ pkgs.lib.optional pkgs.stdenv.hostPlatform.isDarwin pkgs.apple-sdk;

            # Workspace tests spawn built binaries, git, and the fake-ssh
            # stand-in, so they are not hermetic in the Nix build sandbox.
            doCheck = false;

            # The macOS ps helper is compiled beside the daemon by build.rs,
            # under CARGO_TARGET_DIR and optionally a --target triple.
            postInstall = pkgs.lib.optionalString pkgs.stdenv.hostPlatform.isDarwin ''
              target_dir="''${CARGO_TARGET_DIR:-target}"
              helper="$target_dir/release/paseo-ps"
              if [ ! -f "$helper" ]; then
                helper="$(find "$target_dir" -type f -name paseo-ps | head -n 1)"
              fi
              test -n "$helper" || { echo "paseo-ps was not built under $target_dir" >&2; exit 1; }
              mkdir -p "$out/bin"
              install -m 0755 "$helper" "$out/bin/paseo-ps"
            '';

            meta = {
              description = "Daemon that speaks the Paseo WebSocket protocol";
              homepage = "https://github.com/tectiv3/burrow";
              license = pkgs.lib.licenses.asl20;
              mainProgram = "burrow";
            };
          };
        }
      );

      devShells = forAllSystems (
        pkgs:
        let
          toolchain = toolchainFor pkgs;
        in
        {
          default = pkgs.mkShell {
            packages =
              [
                toolchain
                pkgs.pkg-config
                # aws-lc-sys (via burrow-tls' aws-lc-rs) builds C with CMake.
                pkgs.cmake
                pkgs.clang
              ]
              ++ pkgs.lib.optional pkgs.stdenv.hostPlatform.isDarwin pkgs.apple-sdk;
          };
        }
      );
    };
}
