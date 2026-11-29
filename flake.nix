{
  description = "lifeboat: git for AI agents with big files, built on SlateDB";

  inputs.nixpkgs.url = "github:NixOS/nixpkgs/nixos-26.11";

  outputs = { self, nixpkgs }:
    let
      systems = [ "x86_64-linux" "aarch64-linux" "x86_64-darwin" "aarch64-darwin" ];
      forAllSystems = f: nixpkgs.lib.genAttrs systems (system: f nixpkgs.legacyPackages.${system});
    in
    {
      # `nix build` builds the `lifeboat` binary into ./result/bin/lifeboat.
      packages = forAllSystems (pkgs: rec {
        lifeboat = pkgs.rustPlatform.buildRustPackage {
          pname = "lifeboat";
          version = (builtins.fromTOML (builtins.readFile ./Cargo.toml)).package.version;
          src = pkgs.lib.cleanSource ./.;
          cargoLock.lockFile = ./Cargo.lock;
          # TLS for S3 uses AWS-LC. nixpkgs builds Rust packages against the
          # system copy (AWS_LC_SYS_USE_SYSTEM=1), so provide it.
          nativeBuildInputs = [ pkgs.pkg-config ];
          buildInputs = [ pkgs.aws-lc ];
          # The tests run with `cargo test` and in CI; skipping them here keeps
          # image builds fast.
          doCheck = false;
          meta = {
            description = "Keeps an AI agent's working folder safe in object storage";
            license = pkgs.lib.licenses.mit;
            mainProgram = "lifeboat";
          };
        };
        default = lifeboat;
      });

      # `nix develop` gives a shell with the Rust toolchain.
      devShells = forAllSystems (pkgs: {
        default = pkgs.mkShell {
          packages = [ pkgs.rustc pkgs.cargo pkgs.clippy pkgs.rustfmt pkgs.cmake pkgs.perl ];
        };
      });
    };
}
