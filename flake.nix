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
    # The LeanIn runtime and its socket/TLS bridge, pinned to the revision the
    # `transport-leanin` package's Lake dependency names.  A plain source tree
    # (no flake), as `leanws` is; Lake fetches the pin from git into that
    # package's own `.lake/packages` directory.
    leanin = {
      url = "github:scidonia/leanin/c1f95f08bf330d2a6515091e4905954e76d9a94c";
      flake = false;
    };
  };

  outputs =
    { self, nixpkgs, leanws, leanin }:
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
      # Lake dependencies; `packages/transport-tcp` and `packages/transport-ws`
      # share `packages/transport-tls`, whose OpenSSL bridge this shell's
      # compiler and OpenSSL build, and `packages/transport-ws` and
      # `packages/transport-leanin` declare `leanws` and `leanin` as git
      # dependencies: outside Nix, a `lake` invocation resolves each pin and
      # fetches it into that package's own `.lake/packages` directory.  The dev
      # shell fetches neither itself — Nix fetches the flake's own pinned copies
      # when it evaluates the flake — and the offline check stages those copies
      # at the same paths and writes each package's override file, because it
      # runs without network.  Nothing is served from a build cache.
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
          # LeanIn's `netuv` socket shim compiles against libuv's headers
          # (`uv.h`, in the `dev` output) and links `-luv`; the smoke
          # executable links the same library, so both outputs are here.
          libuv
          libuv.dev
          git
          coreutils
          gnugrep
          gnused
          jq
        ];

      # `nix flake check` runs the workspace gate in a sandbox: it builds the
      # core and the packages under test, then runs the core suite, the transport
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
              # LeanIn's `netuv` shim compiles against `uv.h` and links `-luv`;
              # libuv is that package's other native dependency, alongside the
              # OpenSSL `leanintls` uses.
              libuv
              libuv.dev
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
            # `leanws` and `packages/transport-leanin` pins `leanin`, each as a
            # git dependency, so the same sources are committed as flake inputs
            # and placed where the sandbox-only override files point Lake at
            # them.  The packages' own manifests stay normal git pins for builds
            # outside Nix; the overrides live only here and are never committed.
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
            mkdir -p src/packages/transport-leanin/.lake/packages
            rm -rf src/packages/transport-leanin/.lake/packages/leanin
            cp -r ${leanin} src/packages/transport-leanin/.lake/packages/leanin
            chmod -R u+w src/packages/transport-leanin/.lake/packages/leanin
            cat > src/packages/transport-leanin/.lake/package-overrides.json <<'EOF'
            {"version": "1.3.0",
             "packages": [
               {"name": "leanin",
                "scope": "",
                "configFile": "lakefile.lean",
                "manifestFile": null,
                "inherited": false,
                "type": "path",
                "dir": ".lake/packages/leanin",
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
