{
  # Development shell for jj-server, for the developers who use Nix.
  #
  #   nix develop          # or, with direnv: echo 'use flake' > .envrc && direnv allow
  #   cargo build
  #   cargo test
  #
  # The Rust toolchain is the exact version pinned in rust-toolchain.toml (the
  # same one CI uses), as it is for rustup users. Bumping the pin there is a
  # deliberate edit; if the shell then says the release is not available, run
  # `nix flake update rust-overlay` to get a newer rust-overlay.
  description = "jj-server: jj sync server, development shell";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";
    rust-overlay = {
      url = "github:oxalica/rust-overlay";
      inputs.nixpkgs.follows = "nixpkgs";
    };
  };

  outputs = {
    nixpkgs,
    rust-overlay,
    ...
  }: let
    systems = ["x86_64-linux" "aarch64-linux"];
    forAllSystems = f:
      nixpkgs.lib.genAttrs systems (system:
        f (import nixpkgs {
          inherit system;
          overlays = [(import rust-overlay)];
        }));
  in {
    devShells = forAllSystems (pkgs: let
      # Everything rust-toolchain.toml asks for, plus the sources and
      # rust-analyzer for editors.
      toolchain = (builtins.fromTOML (builtins.readFile ./rust-toolchain.toml)).toolchain;
      rust = pkgs.rust-bin.fromRustupToolchain (toolchain
        // {
          components = (toolchain.components or []) ++ ["rust-src" "rust-analyzer"];
        });
    in {
      default = pkgs.mkShell {
        packages = [
          rust
          pkgs.cargo-nextest
          pkgs.git # tests run git init and git import
          pkgs.procps # kill, pkill and pgrep, which the tests use to stop daemons
        ];
      };
    });
  };
}
