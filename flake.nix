# dayfly — Nix flake (an additional build path, not a replacement for Cargo:
# `cargo build` / `cargo test` still work standalone).
#
# Approach: nixpkgs' own rustPlatform (buildRustPackage). It is chosen over
# crane / naersk deliberately: it needs no third-party flake input to track,
# it reads Cargo.lock directly, and this is a single-binary crate with no
# workspace or cross-compilation complexity that would justify crane's
# incremental-caching machinery. If build times become a problem, crane is the
# first alternative to revisit, not a custom vendored toolchain.
#
# nixpkgs tracks nixos-unstable, NOT a stable branch. The AWS SDK crates pinned
# in Cargo.lock require rustc 1.94.1 while nixos-25.11 ships 1.91.1, so the
# build fails outright on the stable branch with a rustc-too-old error naming
# 23 AWS crates. Move back to a stable channel once one carries rustc 1.94.1.
#
# Commit the generated flake.lock so the exact nixpkgs commit is pinned too.

{
  description = "dayfly: ephemeral paste and file store for LLM agents, backed by a private Garage bucket";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";
  };

  outputs =
    { self, nixpkgs }:
    let
      # One version source: Cargo.toml. The package version and the container
      # tag both read it, so a release bump changes only that file.
      cargoToml = builtins.fromTOML (builtins.readFile ./Cargo.toml);
      version = cargoToml.package.version;
      systems = [
        "x86_64-linux"
        "aarch64-linux"
      ];
      forEachSystem =
        f: nixpkgs.lib.genAttrs systems (system: f system (import nixpkgs { inherit system; }));
    in
    {
      packages = forEachSystem (
        system: pkgs:
        let
          dayfly = pkgs.rustPlatform.buildRustPackage {
            pname = "dayfly";
            inherit version;
            src = ./.;
            cargoLock.lockFile = ./Cargo.lock;
            # nixpkgs' cargo setup hook exports AWS_LC_SYS_USE_SYSTEM=1,
            # so aws-lc-sys links the system AWS-LC instead of building
            # it from source. Give the build that library and pkg-config,
            # the same inputs the nixpkgs crate override uses for the
            # per-crate build.
            nativeBuildInputs = [ pkgs.pkg-config ];
            nativeCheckInputs = [ pkgs.git ];
            buildInputs = [ pkgs.aws-lc ];
          };
          # Local cleanup for the current checkout. It removes the result
          # symlinks, target/, and .direnv/; --rust-cache also clears the
          # Cargo and sccache caches.
          clean = pkgs.writeShellApplication {
            name = "dayfly-clean";
            runtimeInputs = [
              pkgs.coreutils
              pkgs.findutils
              pkgs.git
            ];
            text = builtins.readFile ./scripts/clean.sh;
          };
          # OCI image for the HTTP server. Layered rather than one blob so a
          # registry stores the dependency layers once across versions instead
          # of re-uploading the whole binary every release. The name and tag
          # stay generic here; the workflow retags for ghcr.io, so the flake
          # does not hard-code a registry.
          container = pkgs.dockerTools.buildLayeredImage {
            name = "dayfly";
            tag = version;
            contents = [
              pkgs.dockerTools.binSh
              pkgs.dockerTools.fakeNss
              pkgs.dockerTools.caCertificates
              dayfly
            ];
            config = {
              Entrypoint = [ "${dayfly}/bin/dayfly" ];
              Cmd = [ "serve" ];
              Env = [
                "SSL_CERT_FILE=/etc/ssl/certs/ca-bundle.crt"
                # The binary defaults to 127.0.0.1, which is unreachable
                # through a published port, so the image binds all interfaces.
                # Set DAYFLY_HTTP_BIND at runtime to change it.
                "DAYFLY_HTTP_BIND=0.0.0.0:8080"
              ];
              ExposedPorts = {
                "8080/tcp" = { };
              };
              # Unprivileged: the server binds 8080 and reads all configuration
              # from the environment, so nothing needs root. fakeNss supplies a
              # passwd entry for this uid.
              User = "65534:65534";
              WorkingDir = "/";
            };
          };
        in
        {
          default = dayfly;
          inherit clean container;
        }
      );

      devShells = forEachSystem (system: pkgs: {
        default = pkgs.mkShell {
          packages = [
            pkgs.cargo
            pkgs.rustc
            pkgs.rust-analyzer
            pkgs.clippy
            pkgs.rustfmt
            # Local dev loop: scripts/dev.sh uses cargo-watch, jq, and the
            # OpenBao CLI to load the Garage settings from the cluster.
            pkgs.cargo-watch
            pkgs.curl
            pkgs.jq
            pkgs.openbao
            # The shellHook below asks git for this repository's common
            # directory; git is not part of the devshell otherwise.
            pkgs.git
          ];

          # One Cargo target directory per repository, shared by every linked
          # worktree: <main checkout>/.git/cargo-target. A new worktree then
          # reuses the dependencies that are already built instead of
          # compiling all of them again, while separate repositories keep
          # separate directories and never wait on each other's lock. Left
          # alone when the caller chose a directory, and skipped outside a
          # git checkout.
          shellHook = ''
            if [ -z "''${CARGO_TARGET_DIR:-}" ] && common="$(git rev-parse --path-format=absolute --git-common-dir 2>/dev/null)"; then
              CARGO_TARGET_DIR="$common/cargo-target"
              export CARGO_TARGET_DIR
            fi
          '';
        };
      });

      apps = forEachSystem (system: pkgs: {
        default = {
          type = "app";
          program = "${self.packages.${system}.default}/bin/dayfly";
        };
        clean = {
          type = "app";
          program = "${self.packages.${system}.clean}/bin/dayfly-clean";
        };
      });
    };
}
