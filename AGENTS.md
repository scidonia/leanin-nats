# Repository instructions

## Toolchain

Lean and Lake come from the flake. Run every toolchain command through it:

```bash
nix develop -c lake build
nix develop -c .lake/build/bin/nats-test
nix develop -c bash scripts/check.sh
nix flake check
```

The core is the repository root, the Lake package `nats`, and has no Lake
dependencies: every module elaborates from Lean's own library, so the core
builds without a network beyond the flake's own inputs. Optional packages under
`packages/` declare their own dependencies — a runtime, a crypto library, an
HTTP library, a shared TLS stream — and the core never imports them;
`scripts/check.sh` is the gate: it runs the core suite, the `transport-tcp` and
`transport-ws` suites (each of which builds the shared `packages/transport-tls`
dependency), `packages/auth/scripts/test.sh` (pure and live), the auth-nkey pure
checks, the auth-nkey flow contract, the auth-nkey live script, the echo and
JetStream echo builds, the JetStream echo's three live scenarios, the JetStream
KV example's ten contracts (KV1–KV10), the object example's eight (JO1 and
JO3–JO8 against an isolated broker, JO2 over a caller-supplied fake), the
administration example's build and three contracts (AD1–AD3), the service
example's build and four live scenarios (JS1 push completion and acknowledgement,
JS2 pull bounded window, JS3 failed-handler redelivery, JS4 pull failure exit),
and the TCP and WebSocket packages' scenario drivers. Each of those driver
lists is derived from the `Running` section of its contract files under
`packages/transport-tcp/tests/` and `packages/transport-ws/tests/`, not listed
in the script, and the gate prebuilds the modules those drivers need
before running them. The `transport-tcp` suite is 15 checks and the
`transport-ws` suite 19. The four `wss://` contract executables (WSS1–WSS4) and
the nine direct-TLS contract executables (TLS1–TLS9) are the slow set: they
generate certificates and start real brokers or test-controlled loopback peers,
so `scripts/check-slow.sh` (or `NATS_LEAN_SLOW=1` with `scripts/check.sh`) runs
them and the default gate skips them. Their `Running` sections name those
non-default executables rather than the `lake env lean --run` form, so the
derived fast driver list does not pick them up. The verified TLS stream itself
lives in `packages/transport-tls`, which depends on neither the core nor
`leanws`; the TCP and WebSocket transports use it for `wss://` and direct
`tls://`, while `packages/transport-leanin` uses LeanIn's own `leanintls`
OpenSSL bridge.
`scripts/packages-build.sh` is the separate build-only helper (the core build,
`nats-test`, and every package and example build).
`packages/README.md` states the boundary and the interfaces a package plugs
into. When a package adds a dependency, that dependency belongs in the flake's
check inputs and in that package's manifest, never in the core.

`packages/transport-leanin` runs in that gate: `scripts/check.sh` builds its
four contract drivers and runs the plain TCP/WebSocket selectors, and its TLS
and `wss://` selectors are in the slow set. These commands remain the
package-local way to run one selector:

```bash
nix develop -c bash -c 'cd packages/transport-leanin && lake build'
nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-channel'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-channel tcp1'
nix develop -c bash -c 'cd packages/transport-leanin && lake build nats-transport-leanin-contract-client'
nix develop -c bash -c 'cd packages/transport-leanin && lake env ./.lake/build/bin/nats-transport-leanin-contract-client lifecycle'
```

Its contracts live in its own `tests/`; the channel driver's other selectors
(`tcp2`, `tls1`–`tls8`, `ws1`–`ws2`, `wss1`–`wss3`, `can5`, the `lbc*` set)
and the client's `tcp`, `tls`, `lifecycle`, `ws`, `wss` and `errors` selectors
are listed in
`packages/transport-leanin/README.md`. The package has a service driver: the
service runtime and machine handlers are present, with the `service`, `machine`,
`drain` and `failure` selectors.

`lean-toolchain` and the flake's `leanPackages.lean4` are one unit: moving one
without the other gives a `lake` that tries to fetch a toolchain of its own, and
the failure looks like a build failure rather than a missing toolchain.

## Verification

A property is established by the strongest instrument that fits it, and a claim
says which instrument produced it.

- An invariant over the pure core is proven as a theorem, not sampled by a
  check. A theorem's axiom dependencies are collected by a build-enforced check
  that fails compilation when the theorem rests on `sorryAx` or on any axiom
  outside `{propext, Classical.choice, Quot.sound}` — the command
  `#assert_core_axioms` in `Nats/Connection/Invariants.lean`, imported by
  `Nats.lean` — and the check reports every theorem it examined, passing or
  failing, so a clean run is visible rather than merely silent. A theorem whose
  audit is not clean does not establish its invariant, however green the rest of
  the build.
- Byte-level and API-level behavior is covered by a check in `NatsTest`, run by
  `nats-test`. The `NatsTest` library and `nats-test` executable are default
  targets, so `lake build` compiles both; compiling a check does not run it, and
  a failing assertion is reported only when `nats-test` runs, which
  `scripts/packages-build.sh` and `nix flake check` make it do. A check drives
  the public API with literal bytes and asserts on the ordered effects a caller
  and a transport would carry out.
- The `transport-tcp` and `transport-ws` suites, `packages/auth/scripts/test.sh`
  (pure and live), the auth-nkey pure checks, flow contract and live script, the
  echo and JetStream example builds and their contract steps (including the
  service example's JS1–JS4) and the TCP and WebSocket packages' scenario
  drivers — TCP from
  `packages/transport-tcp/tests/`, WebSocket from `packages/transport-ws/tests/` —
  are run by `scripts/check.sh`; the four `wss://` and nine direct-TLS contract
  executables are the slow set under `scripts/check-slow.sh`; `nix flake check`
  runs that gate in a sandbox. The `transport-leanin` package runs in the gate:
  its plain TCP/WebSocket selectors are in the default set and its TLS/`wss://`
  selectors in the slow set.
- Server behavior is observed against a real broker once a transport lands, and
  a claim about it says what was observed and against which broker. Until then
  it is not claimed: a scripted byte sequence establishes what the client emits
  for those bytes, not what a server accepts. The direct-TLS observations are a
  loopback `nats-server` 2.15.3 TLS listener and two test-controlled peers; the
  `wss://` observations are a loopback WebSocket listener, a test-controlled
  TCP peer that withholds its TLS response, and, for the pre-terminated case, a
  test-only terminator. None is a general server, proxy or trust-store guarantee.
- The shared `transport-tls` OpenSSL bridge is trusted native code: OpenSSL
  makes the trust, chain and host-name decisions for `wss://` and direct
  `tls://`, and the contracts observe the refusals and the accepted connections
  rather than proving that a peer was verified.
- A focused observation is used only for a property that can be neither proven
  nor checked, and it is recorded with what was observed, because it does not
  repeat itself.

## Tests

- Checks live in `NatsTest/`, in the `NatsTest` library, and run from the
  `nats-test` executable. Both are default targets, so a default `lake build`
  compiles them, but it does not run them: a check that does not elaborate fails
  `lake build`, while a check whose assertion fails is reported only by
  `nats-test`. `scripts/check.sh` runs the core suite, the transport and auth
  package suites, the auth-nkey pure checks, flow contract and live script, the
  echo and JetStream echo builds and the JetStream examples' contract steps
  (including the service example's build and JS1–JS4), and
  the TCP and WebSocket packages' scenario drivers; the four `wss://` and nine
  direct-TLS contracts are the slow set under `scripts/check-slow.sh`;
  `nix flake check` runs that gate in a sandbox.
- A check names the property it establishes, not the function it calls:
  "HPUB reports the header size and the header-plus-payload total" rather than
  "encodeHpub works".
- Wire behavior gets a check that distinguishes *incomplete* (`none`) from
  *malformed* (an error). A truncated frame must stay retryable, and a frame
  that cannot become valid must not.
- A failing run prints each check's line and its expected and actual bytes;
  `Bytes` renders as text when it is printable ASCII and as hex otherwise, so
  the CRLFs in a frame stay visible.

## Style

- `Nats/Wire.lean` is pure: no `IO`, no sockets. Transport belongs in its own
  module.
- Payload lengths are byte counts. Do not compute them from `String.length`.
- Protocol docstrings cite the sentence of the protocol they implement.
