{
  description = "nats-lean — a NATS client written in Lean 4";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";
    # The WebSocket package's protocol library, pinned to the release commit.
    # It is a plain source tree (no flake) so the sandbox check can place it at
    # the path Lake is told to use, without a network fetch.
    leanws = {
      url = "github:theoriclabs/leanws/f7619d85534f33309e328ee0da40d90089efcfcd";
      flake = false;
    };
  };

  outputs =
    { self, nixpkgs, leanws }:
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
      # the shell never has to fetch a toolchain of its own.  The core has no
      # Lake dependencies; the transports share `packages/transport-tls`, whose
      # OpenSSL bridge this shell's compiler and OpenSSL build, and
      # `packages/transport-ws` declares `leanws`, whose source the shell
      # fetches once into that package's own `.lake/packages` directory.
      # Nothing is served from a build cache.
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
          # The auth-nkey package's Ed25519 bridge and the shared
          # `packages/transport-tls` bridge compile and link against OpenSSL;
          # their C targets and `-lssl -lcrypto` links need the library and
          # headers in the shell.
          openssl
          git
          coreutils
          gnugrep
          gnused
          jq
        ];

      # `nix flake check` runs the workspace gate in a sandbox: it builds the
      # core and every optional package, then runs the core suite, the transport
      # and auth package suites, the auth-nkey pure checks, flow contract and
      # live checks, and each package's scenario drivers, whose lists are derived
      # from the contract files under `packages/transport-tcp/tests/` and
      # `packages/transport-ws/tests/`.  It builds the echo example and both
      # JetStream echo server entry points, and runs the JetStream examples'
      # scenarios as separate steps: the echo round trip and its two contracts,
      # the KV example's ten contracts (KV1–KV10), the object example's eight
      # (JO1 and JO3–JO8 against an isolated broker, JO2 over its caller-supplied
      # fake), the administration example's build and three contracts (AD1–AD3),
      # and the service example's build and four live scenarios (JS1 push
      # completion and acknowledgement, JS2 pull bounded window, JS3
      # failed-handler redelivery, JS4 pull failure exit).
      # The slow set — four `wss://` and nine direct-TLS contract executables —
      # is not part of this check.  The live checks generate their credentials
      # with `nats auth` and start their own brokers.  A change that breaks
      # elaboration or a check fails a check rather than waiting for someone to
      # run the gate by hand.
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
              # The transport and auth package suites drive a real broker; they
              # are built here, and a run needs `nats-server` on `PATH`.  The
              # auth-nkey live script generates its operator and account
              # credentials with `nats auth`, so the client is here too.
              nats-server
              natscli
            ];
          }
          ''
            cp -r ${self} src
            chmod -R u+w src
            # The check runs without network.  `packages/transport-ws` pins
            # `leanws` as a git dependency, so the same source is committed as
            # the flake input and placed where the sandbox-only override file
            # points Lake at it.  The package's own manifest stays a normal git
            # pin for builds outside Nix; the override lives only here and is
            # never committed.
            mkdir -p src/packages/transport-ws/.lake/packages
            rm -rf src/packages/transport-ws/.lake/packages/leanws
            cp -r ${leanws} src/packages/transport-ws/.lake/packages/leanws
            chmod -R u+w src/packages/transport-ws/.lake/packages/leanws
            cat > src/packages/transport-ws/.lake/package-overrides.json <<'EOF'
            {"version": "1.3.0",
             "packages": [
               {"name": "leanws",
                "scope": "",
                "configFile": "lakefile.lean",
                "manifestFile": null,
                "inherited": false,
                "type": "path",
                "dir": ".lake/packages/leanws",
                "copy": false}]}
            EOF
            cd src
            export HOME=$TMPDIR
            export LAKE_NO_CACHE=1
            bash scripts/check.sh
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
