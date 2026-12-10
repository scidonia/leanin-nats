{
  description = "nats-lean — a NATS client written in Lean 4";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";
    # The `sc-http-lean` v0.15.0 release commit supplies the WebSocket client
    # `transport-ws` builds on (`websocket-std`) and, through that client's
    # dependency graph, the `http` and `transport-std` packages.
    # `transport-leanin` uses its `http` package for the WebSocket codecs.  It
    # is a plain source tree (no flake) so the sandbox check can place each
    # package at the path Lake is told to use, without a network fetch.
    sc-http-lean = {
      url = "github:scidonia/sc-http-lean/31f2227d747e97438603d1ab483d6ed71c7bafb6";
      flake = false;
    };
    # The verified TLS session every carrier uses: the shared `sc_tls` v0.6.0
    # at the revision `packages/transport-leanin`, `packages/transport-tcp`
    # and `packages/transport-ws` all resolve.  A plain source tree (no flake),
    # so the offline check can place it at each root's override path.
    sc-tls-lean-v06 = {
      url = "github:scidonia/sc-tls-lean/de0adf131e4ee262e2ec9777b2f5fe9084857970";
      flake = false;
    };
    # The LeanIn runtime and its socket/TLS bridge, pinned to the v0.9.2 release
    # commit, whose `sc_tls` v0.6.0 dependency is `sc-tls-lean-v06` above. This
    # root-flake input is a separate declaration from the package's Lake
    # dependency, and its revision is maintained independently. It is a plain
    # source tree (no flake); Lake resolves the package dependency into that
    # package's own `.lake/packages` directory.
    leanin = {
      url = "github:scidonia/leanin/10f532be87525381cd681fff1012ebaab7b8757b";
      flake = false;
    };
  };

  outputs =
    { self, nixpkgs, sc-http-lean, sc-tls-lean-v06, leanin }:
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
      # Lake dependencies; `packages/transport-tcp`, `packages/transport-ws`
      # and `packages/transport-leanin` declare the shared `sc_tls` v0.6.0
      # session, whose OpenSSL bridge this shell's compiler and OpenSSL build,
      # and `packages/transport-ws` and `packages/transport-leanin` also declare
      # `websocket-std` (with its `http` and `transport-std` packages) and
      # `http`/`leanin` as git dependencies: outside Nix, a `lake` invocation
      # resolves each pin and fetches it into that package's own
      # `.lake/packages` directory.  The dev shell fetches none itself — Nix
      # fetches the flake's own pinned copies when it evaluates the flake — and
      # the offline check stages those copies at the same paths and writes each
      # package's override file, because it runs without network.  Nothing is
      # served from a build cache.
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
          # The auth-nkey package's Ed25519 bridge and the shared `sc_tls`
          # session every TLS carrier links compile and link against OpenSSL;
          # their C targets and `-lssl -lcrypto` links need the library and
          # headers in the shell.
          openssl
          # The fake TLS terminator the TCP contract driver starts for the
          # advertised `tls://` route.  It comes from the locked nixpkgs input,
          # never from a host profile.
          socat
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

      # `nix flake check` sets `NATS_LEAN_SANDBOX=1`, builds the core and the
      # packages under test, and runs the pure checks in a sandbox: the core
      # suite, the transport and auth package suites and checks, the auth-nkey
      # pure checks, flow contract and each package's scenario drivers.  The
      # live example scenarios (echo, JetStream echo, KV, object, admin,
      # service, jetstream-queue, jetstream-push-window, service-micro and
      # jetstream-dlq) start brokers and client processes, so the sandboxed
      # check skips them; the workspace gate runs them, and the check workflow
      # runs that gate in a separate step.  The transport-tcp and
      # transport-ws driver lists are derived from the `Running` sections of the
      # contract files under `packages/transport-tcp/tests/` and
      # `packages/transport-ws/tests/`; transport-leanin's four contract drivers
      # (channel, client, service and JetStream) and their selectors are named
      # explicitly in the gate script.  It builds the echo example and both
      # JetStream echo server entry points; the JetStream examples' live
      # scenarios are skipped by this sandboxed check and run in the workspace
      # gate: the echo round trip and its two contracts,
      # the KV example's ten contracts (KV1–KV10), the object example's eight
      # (JO1 and JO3–JO8 against an isolated broker, JO2 over its caller-supplied
      # fake), the administration example's build and three contracts (AD1–AD3),
      # and the service example's build and four live scenarios (JS1 push
      # completion and acknowledgement, JS2 pull bounded window, JS3
      # failed-handler redelivery, JS4 pull failure exit).
      # The slow set — LeanIn's direct-TLS and `wss://` channel selectors
      # (`tls1`, `lbc1tls`, `lbc2tls`, `lbc1wss`, `lbc2wss`, `lbc4wss`, `wss1`,
      # `wss2`, `wss3`) and client selectors (`tls`, `wss`), the four `wss://`
      # transport-ws contracts and the nine direct-TLS transport-tcp contracts —
      # is not part of this check.  The live steps generate their credentials
      # with `nats auth` or start their own brokers, which is why the sandboxed
      # check skips the example scenarios.  A change that breaks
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
              # OpenSSL `sc_tls` uses.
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
            # `websocket-std` — and, through it, the `http` and
            # `transport-std` packages — and `packages/transport-leanin` pins
            # `http` and `leanin`; each is a git dependency, so the same sources
            # are committed as flake inputs and placed where the sandbox-only
            # override files point Lake at them.  Every carrier and every
            # example resolves the same shared `sc_tls` v0.6.0 session, so one
            # staged source serves them all.  Every destination is cleared
            # first so no build can read a stale seed.  The packages' own
            # manifests stay normal git pins for builds outside Nix; the
            # overrides live only here and are never committed.
            ws_packages=src/packages/transport-ws/.lake/packages
            mkdir -p "$ws_packages"
            rm -rf "$ws_packages/http" "$ws_packages/websocket-std" \
                   "$ws_packages/transport-std" "$ws_packages/sc_tls" \
                   "$ws_packages/leanws"
            cp -r ${sc-http-lean} "$ws_packages/http"
            cp -r ${sc-http-lean}/packages/websocket-std "$ws_packages/websocket-std"
            cp -r ${sc-http-lean}/packages/transport-std "$ws_packages/transport-std"
            cp -r ${sc-tls-lean-v06} "$ws_packages/sc_tls"
            chmod -R u+w "$ws_packages/http" "$ws_packages/websocket-std" \
                         "$ws_packages/transport-std" "$ws_packages/sc_tls"
            cat > src/packages/transport-ws/.lake/package-overrides.json <<'EOF'
            {"version": "1.3.0",
             "packages": [
               {"name": "http",
                "scope": "",
                "configFile": "lakefile.lean",
                "manifestFile": null,
                "inherited": false,
                "type": "path",
                "dir": ".lake/packages/http",
                "copy": false},
               {"name": "«websocket-std»",
                "scope": "",
                "configFile": "lakefile.lean",
                "manifestFile": null,
                "inherited": false,
                "type": "path",
                "dir": ".lake/packages/websocket-std",
                "copy": false},
               {"name": "«transport-std»",
                "scope": "",
                "configFile": "lakefile.lean",
                "manifestFile": null,
                "inherited": false,
                "type": "path",
                "dir": ".lake/packages/transport-std",
                "copy": false},
               {"name": "sc_tls",
                "scope": "",
                "configFile": "lakefile.lean",
                "manifestFile": null,
                "inherited": false,
                "type": "path",
                "dir": ".lake/packages/sc_tls",
                "copy": false}]}
            EOF
            leanin_packages=src/packages/transport-leanin/.lake/packages
            mkdir -p "$leanin_packages"
            rm -rf "$leanin_packages/http" "$leanin_packages/leanin" \
                   "$leanin_packages/sc_tls"
            cp -r ${sc-http-lean} "$leanin_packages/http"
            cp -r ${leanin} "$leanin_packages/leanin"
            cp -r ${sc-tls-lean-v06} "$leanin_packages/sc_tls"
            chmod -R u+w "$leanin_packages/http" "$leanin_packages/leanin" \
                         "$leanin_packages/sc_tls"
            cat > src/packages/transport-leanin/.lake/package-overrides.json <<'EOF'
            {"version": "1.3.0",
             "packages": [
               {"name": "http",
                "scope": "",
                "configFile": "lakefile.lean",
                "manifestFile": null,
                "inherited": false,
                "type": "path",
                "dir": ".lake/packages/http",
                "copy": false},
               {"name": "leanin",
                "scope": "",
                "configFile": "lakefile.lean",
                "manifestFile": null,
                "inherited": false,
                "type": "path",
                "dir": ".lake/packages/leanin",
                "copy": false},
               {"name": "sc_tls",
                "scope": "",
                "configFile": "lakefile.lean",
                "manifestFile": null,
                "inherited": true,
                "type": "path",
                "dir": ".lake/packages/sc_tls",
                "copy": false}]}
            EOF
            # The direct `tls://` route lives in `packages/transport-tcp`, and
            # every example reaches it through that package.  Each root is its
            # own Lake workspace, so each gets the staged `sc_tls` source and an
            # override entry; the TCP manifest and every regenerated example
            # manifest name the same v0.6.0 revision.
            stage_sc_tls() {
              root="$1"
              mkdir -p "$root/.lake/packages"
              rm -rf "$root/.lake/packages/sc_tls"
              cp -r ${sc-tls-lean-v06} "$root/.lake/packages/sc_tls"
              chmod -R u+w "$root/.lake/packages/sc_tls"
              cat > "$root/.lake/package-overrides.json" <<'EOF'
              {"version": "1.3.0",
               "packages": [
                 {"name": "sc_tls",
                  "scope": "",
                  "configFile": "lakefile.lean",
                  "manifestFile": null,
                  "inherited": false,
                  "type": "path",
                  "dir": ".lake/packages/sc_tls",
                  "copy": false}]}
            EOF
            }
            stage_sc_tls src/packages/transport-tcp
            for example in auth-nkey echo jetstream-admin jetstream-dlq \
                           jetstream-echo jetstream-kv jetstream-object \
                           jetstream-push-window jetstream-queue \
                           jetstream-service service-micro; do
              stage_sc_tls "src/examples/$example"
            done
            cd src
            export HOME=$TMPDIR
            export LAKE_NO_CACHE=1
            # The live example scenarios start brokers and client processes;
            # this sandboxed check builds the packages and runs the pure checks,
            # and the workspace gate (also run by the check workflow) runs the
            # live steps.
            export NATS_LEAN_SANDBOX=1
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
