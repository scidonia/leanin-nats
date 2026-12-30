{
  description = "leanin-nats — a NATS client and service library written in Lean 4";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";
    # The `sc-http-lean` v0.36.0 release commit (fa1034d2, the peeled commit
    # the annotated tag object `2b4cad14c54c363a599429e3ad9f8c34c8ca9c3c`
    # dereferences to) supplies the root `http` package and the sibling `«transport-leanin»`
    # and `«websocket-leanin»` sub-packages that carry the WebSocket connection
    # layer (`WebSocketLeanin`) over the LeanIn carrier. It is a plain source
    # tree (no flake) so the sandbox check can place the whole tree at the path
    # Lake is told to use, without a network fetch.
    sc-http-lean = {
      url = "github:scidonia/sc-http-lean/fa1034d25435b1f7f0cae1ead1d8fc0f149908b0";
      flake = false;
    };
    # The verified TLS session the LeanIn carrier uses: the shared `sc_tls`
    # v0.9.0 at the peeled commit the annotated tag
    # `784ccd30a9c99d6d81b90dce89d148e4ee5d7503` dereferences to. A plain
    # source tree (no flake), so the offline check can place it at each root's
    # override path.
    sc-tls-lean-v09 = {
      url = "github:scidonia/sc-tls-lean/d6496a88f9a08288b9fb418a40144095175deb86";
      flake = false;
    };
    # The LeanIn runtime, pinned to the v0.36.0 release commit. LeanIn v0.36.0
    # declares no `sc_tls` dependency of its own; `packages/transport-leanin`
    # therefore declares `sc_tls` v0.9.0 directly, at the revision
    # `sc-tls-lean-v09` above names. LeanIn v0.36.0 splits its core into the
    # package-relative `leanin-core` package, which resolves as an inherited
    # path package under the staged `leanin` tree. This root-flake input is a
    # separate declaration from the package's Lake dependency, and its revision
    # is maintained independently. It is a plain source tree (no flake); Lake
    # resolves the package dependency into that package's own `.lake/packages`
    # directory.
    leanin = {
      url = "github:scidonia/leanin/02b5feb520ee03e2a33eef7cb38591c84be6e70a";
      flake = false;
    };
  };

  outputs =
    { self, nixpkgs, sc-http-lean, sc-tls-lean-v09, leanin }:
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
      # the shell never has to fetch a toolchain of its own. The core has no
      # Lake dependencies; `packages/transport-leanin` declares the shared
      # `sc_tls` v0.9.0 session, whose OpenSSL bridge this shell's compiler and
      # OpenSSL build, and also declares `http`, `«transport-leanin»`,
      # `«websocket-leanin»` (the three packages of the pinned `sc-http-lean`
      # tree) and `leanin` as git dependencies: outside Nix, a `lake`
      # invocation resolves each pin and fetches it into that package's own
      # `.lake/packages` directory. The dev shell fetches none itself — Nix
      # fetches the flake's own pinned copies when it evaluates the flake — and
      # the offline check stages those copies and writes each package's
      # override file, because it runs without network. Nothing is served from
      # a build cache.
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
          # A test TLS terminator for loopback scenarios. It comes from the
          # locked nixpkgs input, never from a host profile.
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
      # suite, the auth and auth-nkey package suites and checks, the auth-nkey
      # pure checks and flow contract, the leanin-nats-transport package and its
      # contract drivers, and every example package's build. The live example
      # scenarios (echo, JetStream echo, KV, object, admin, service,
      # jetstream-queue, jetstream-push-window, service-micro and jetstream-dlq)
      # start brokers and client processes, so the sandboxed check skips them;
      # the workspace gate runs them, and the check workflow runs that gate in a
      # separate step. transport-leanin's contract drivers (channel, client,
      # service and JetStream) and their selectors are named explicitly in the
      # gate script. The slow set — LeanIn's direct-TLS and `wss://` channel
      # selectors, its `wsf` framing probe, its client TLS and `wss://`
      # selectors, and its service `tls` selector — is not part of this check.
      # The live steps generate their credentials with `nats auth` or start
      # their own brokers, which is why the sandboxed check skips the example
      # scenarios. A change that breaks elaboration or a check fails a check
      # rather than waiting for someone to run the gate by hand.
      check =
        pkgs:
        pkgs.runCommand "leanin-nats-check"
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
            # The check runs without network. `packages/transport-leanin` and
            # every example pin `http`, `«transport-leanin»`,
            # `«websocket-leanin»` (the three packages of the pinned
            # `sc-http-lean` tree), `leanin` and `sc_tls` as git dependencies,
            # so the same sources are committed as flake inputs and placed
            # where the sandbox-only override files point Lake at them. Each
            # root's `.lake/packages/sc-http-lean` holds the whole pinned tree
            # once, so the sub-packages' sibling path requirements (the root
            # `http` package at `../..` and `«transport-leanin»` at
            # `../transport-leanin`) resolve inside it. Every destination is
            # cleared first so no build can read a stale seed. The packages'
            # own manifests stay normal git pins for builds outside Nix; the
            # overrides live only here and are never committed.
            leanin_packages=src/packages/transport-leanin/.lake/packages
            mkdir -p "$leanin_packages"
            rm -rf "$leanin_packages/sc-http-lean" \
                   "$leanin_packages/http" "$leanin_packages/transport-leanin" \
                   "$leanin_packages/websocket-leanin" \
                   "$leanin_packages/leanin" "$leanin_packages/sc_tls"
            cp -r ${sc-http-lean} "$leanin_packages/sc-http-lean"
            cp -r ${leanin} "$leanin_packages/leanin"
            cp -r ${sc-tls-lean-v09} "$leanin_packages/sc_tls"
            chmod -R u+w "$leanin_packages/sc-http-lean" \
                         "$leanin_packages/leanin" "$leanin_packages/sc_tls"
            cat > src/packages/transport-leanin/.lake/package-overrides.json <<'EOF'
            {"version": "1.3.0",
             "packages": [
               {"name": "http",
                "scope": "",
                "configFile": "lakefile.lean",
                "manifestFile": null,
                "inherited": false,
                "type": "path",
                "dir": ".lake/packages/sc-http-lean",
                "copy": false},
               {"name": "«transport-leanin»",
                "scope": "",
                "configFile": "lakefile.lean",
                "manifestFile": null,
                "inherited": false,
                "type": "path",
                "dir": ".lake/packages/sc-http-lean/packages/transport-leanin",
                "copy": false},
               {"name": "«websocket-leanin»",
                "scope": "",
                "configFile": "lakefile.lean",
                "manifestFile": null,
                "inherited": false,
                "type": "path",
                "dir": ".lake/packages/sc-http-lean/packages/websocket-leanin",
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
                "inherited": false,
                "type": "path",
                "dir": ".lake/packages/sc_tls",
                "copy": false}]}
            EOF
            # Every example reaches the transport through
            # `packages/transport-leanin`, and each example is its own Lake
            # workspace. Stage the five inherited packages and the override
            # entry for each example root.
            stage_leanin_deps() {
              root="$1"
              mkdir -p "$root/.lake/packages"
              rm -rf "$root/.lake/packages/sc-http-lean" \
                     "$root/.lake/packages/http" \
                     "$root/.lake/packages/transport-leanin" \
                     "$root/.lake/packages/websocket-leanin" \
                     "$root/.lake/packages/leanin" "$root/.lake/packages/sc_tls"
              cp -r ${sc-http-lean} "$root/.lake/packages/sc-http-lean"
              cp -r ${leanin} "$root/.lake/packages/leanin"
              cp -r ${sc-tls-lean-v09} "$root/.lake/packages/sc_tls"
              chmod -R u+w "$root/.lake/packages/sc-http-lean" \
                           "$root/.lake/packages/leanin" \
                           "$root/.lake/packages/sc_tls"
              cat > "$root/.lake/package-overrides.json" <<'EOF'
              {"version": "1.3.0",
               "packages": [
                 {"name": "http",
                  "scope": "",
                  "configFile": "lakefile.lean",
                  "manifestFile": null,
                  "inherited": false,
                  "type": "path",
                  "dir": ".lake/packages/sc-http-lean",
                  "copy": false},
                 {"name": "«transport-leanin»",
                  "scope": "",
                  "configFile": "lakefile.lean",
                  "manifestFile": null,
                  "inherited": false,
                  "type": "path",
                  "dir": ".lake/packages/sc-http-lean/packages/transport-leanin",
                  "copy": false},
                 {"name": "«websocket-leanin»",
                  "scope": "",
                  "configFile": "lakefile.lean",
                  "manifestFile": null,
                  "inherited": false,
                  "type": "path",
                  "dir": ".lake/packages/sc-http-lean/packages/websocket-leanin",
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
                  "inherited": false,
                  "type": "path",
                  "dir": ".lake/packages/sc_tls",
                  "copy": false}]}
            EOF
            }
            for example in auth-nkey echo jetstream-admin jetstream-dlq \
                           jetstream-echo jetstream-kv jetstream-object \
                           jetstream-push-window jetstream-queue \
                           jetstream-service service-micro sys-plane; do
              stage_leanin_deps "src/examples/$example"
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
          name = "leanin-nats";

          packages = shellPackages pkgs;

          shellHook = ''
            unset -f lake lean
            # Nothing is served from a build cache: the shell's Lean elaborates
            # every module from source, which is what makes a build here
            # reproducible from the flake alone.
            export LAKE_NO_CACHE=1
            printf 'leanin-nats: %s\n' "$(lean --version)"
          '';
        };
      });

      checks = forAllSystems (pkgs: {
        build = check pkgs;
      });
    };
}
