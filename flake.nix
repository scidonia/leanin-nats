{
  description = "nats-lean — a NATS client written in Lean 4";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";
  };

  outputs =
    { self, nixpkgs }:
    let
      lib = nixpkgs.lib;
      # aarch64-linux is deliberately absent: nixpkgs builds Lean from source
      # there, and nothing in this repository has been run on Arm.  Add it when
      # a builder that can produce it exists, rather than advertising a shell
      # nobody has built.
      systems = [ "x86_64-linux" ];
      forAllSystems = f: lib.genAttrs systems (system: f nixpkgs.legacyPackages.${system});

      # The toolchain is the one nixpkgs' `leanPackages` carries, and
      # `lean-toolchain` names the same version, so a `lake` invocation inside
      # the shell never has to fetch a toolchain of its own.  The repository has
      # no Lake dependencies: every module elaborates from Lean's own library,
      # so there is no store-provided package whose read-only `.lake/build/ir`
      # directory would need copying into a writable cache.
      shellPackages =
        pkgs: with pkgs; [
          leanPackages.lean4
          # `lake` links an executable through a C compiler; Lean's own
          # `leanc` looks for `clang` on `PATH`.
          llvmPackages.clang
          # The broker and its command-line client, so a transport test can
          # start a server and publish to it without reaching outside the shell.
          nats-server
          natscli
          # The auth-nkey package's Ed25519 bridge compiles and links against
          # OpenSSL; its C target and `-lcrypto` link need the library and
          # headers in the shell.
          openssl
          git
          coreutils
          gnugrep
          gnused
          jq
        ];

      # `nix flake check` builds and runs the test executable in a sandbox, so a
      # change that breaks elaboration or a wire check fails a check rather than
      # waiting for someone to run the suite by hand.
      check =
        pkgs:
        pkgs.runCommand "nats-lean-check"
          {
            nativeBuildInputs = with pkgs; [
              leanPackages.lean4
              llvmPackages.clang
              openssl
              git
              coreutils
              # The package checks drive a real broker; the test executable is
              # built here, and a run needs `nats-server` on `PATH`.
              nats-server
            ];
          }
          ''
            cp -r ${self} src
            chmod -R u+w src
            cd src
            export HOME=$TMPDIR
            export LAKE_NO_CACHE=1
            bash scripts/packages-build.sh
            touch $out
          '';
    in
    {
      devShells = forAllSystems (pkgs: {
        default = pkgs.mkShell {
          name = "nats-lean";

          packages = shellPackages pkgs;

          shellHook = ''
            unset -f lake lean
            # Nothing is served from a build cache: the shell's Lean elaborates
            # every module from source, which is what makes a build here
            # reproducible from the flake alone.
            export LAKE_NO_CACHE=1
            printf 'nats-lean: %s\n' "$(lean --version)"
          '';
        };
      });

      checks = forAllSystems (pkgs: {
        build = check pkgs;
      });
    };
}
