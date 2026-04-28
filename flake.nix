{
  description = "ruby-pipecat — Pipecat voice agent on Falcon via Rubyx";
  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";
    utils.url = "github:numtide/flake-utils";
  };
  outputs = { self, nixpkgs, utils }:
    utils.lib.eachDefaultSystem (system:
      let
        pkgs = nixpkgs.legacyPackages.${system};
      in
      {
        devShells.default = pkgs.mkShell {
          nativeBuildInputs = with pkgs; [
            pkg-config
            clang
          ];
          buildInputs = with pkgs; [
            ruby_3_4
            libyaml
            openssl
            rustc
            cargo
            python312
          ];

          shellHook = ''
            export GEM_HOME="$PWD/.gem"
            export GEM_PATH="$GEM_HOME"
            export PATH="$GEM_HOME/bin:$PATH"
            export BUNDLE_PATH="$GEM_HOME"
            export BUNDLE_BIN="$GEM_HOME/bin"
            export LIBCLANG_PATH="${pkgs.llvmPackages.libclang.lib}/lib"

            # Ensure bundler version matches Gemfile.lock
            if ! gem list bundler -i -v 4.0.6 > /dev/null 2>&1; then
              echo "[nix] Installing bundler 4.0.6..."
              gem install bundler -v 4.0.6 --no-document > /dev/null 2>&1
            fi
          '';
        };
      }
    );
}
