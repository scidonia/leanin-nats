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
HTTP library, a TLS stream — and the core never imports them;
`scripts/check.sh` is the gate: it runs the core suite, the `transport-tcp` and
`transport-ws` suites (the first builds the shared `sc_tls` v0.6.0 session
dependency, the second the pinned `sc-http-lean` and `sc_tls` v0.6.0
dependencies), `packages/auth/scripts/test.sh` (pure and live), the auth-nkey pure
checks, the auth-nkey flow contract, the auth-nkey live script, the echo and
JetStream echo builds, the JetStream echo's three live scenarios, the JetStream
KV example's ten contracts (KV1–KV10), the object example's eight (JO1 and
JO3–JO8 against an isolated broker, JO2 over a caller-supplied fake), the
administration example's build and three contracts (AD1–AD3), the service
example's build and four live scenarios (JS1 push completion and acknowledgement,
JS2 pull bounded window, JS3 failed-handler redelivery, JS4 pull failure exit),
the queue, push-window, service-micro and dead-letter examples' builds, and their
thirteen live steps — JQ1; PW1 and PW1-CAP; SM1–SM7; and JDP1–JDP3, whose
selectors are `duplicate`, `dead-letter` and `eviction` — and the TCP and
WebSocket packages' scenario drivers. `nix flake check` sets
`NATS_LEAN_SANDBOX=1`, so its sandboxed run performs the gate's explicit build
steps and the pure checks, and prints `skipped` for each live step; a live step
whose script builds its example (the KV and object examples) is skipped whole,
and the workspace gate runs those steps. Each of those two driver
lists is derived from the `Running` section of its contract files under
`packages/transport-tcp/tests/` and `packages/transport-ws/tests/`, not listed
in the script, and the gate prebuilds the modules those drivers need
before running them. The `transport-tcp` suite is 15 checks and the
`transport-ws` suite 19. The `transport-leanin` package is listed explicitly
instead: the script builds its four contract drivers (channel, client, service
and JetStream) and names their selectors, so its
tcp/ws/lifecycle/errors/fetch/cross-call/released-loop client selectors, the
service, machine, drain and failure selectors, and the broker-backed JetStream
driver's selectors (`c1`–`c6`,
`c7a`, `c7b`, `c8`, `c9`, `kv`, `object`, `flow`, `try-next`, `pull`, `push`,
`broker`) run by default. The slow set holds its channel and
client TLS and `wss://` selectors alongside the four `wss://` contract
executables (WSS1–WSS4) and the nine direct-TLS contract executables
(TLS1–TLS9): they generate certificates and start real brokers or
test-controlled loopback peers, so `scripts/check-slow.sh` (or
`NATS_LEAN_SLOW=1` with `scripts/check.sh`) runs them and the default gate
skips them. TLS9 is `packages/transport-tcp`'s cross-package contract, not a
LeanIn route. The LeanIn boundary's observed coverage is the channel
`tls1`–`tls8` and `wss1`–`wss3` selectors plus the public-client WSS1–WSS4
contracts; channel WSS2 passes with the exact TLS refusal
`the server's certificate chain did not verify`, and the untrusted connection
receives no Upgrade. The TCP and
WebSocket `Running` sections name those non-default executables rather than the
`lake env lean --run` form, so the derived fast driver lists do not pick them
up. The TCP package's verified
direct `tls://` drives the shared `sc_tls` v0.6.0 session through
`Nats.Transport.TLS`, and depends on neither the core nor a WebSocket library;
the WebSocket package uses `WebSocketStd` from `sc-http-lean` v0.15.0, whose
verified `wss://` session is the same `sc_tls` v0.6.0 library this package
requires directly; separately, `packages/transport-leanin` carries the
`Http.WebSocket` codecs over LeanIn v0.10.1's pinned TCP carrier, and its own
`Tls.lean` module drives the inherited `sc_tls` v0.6.0 `Tls` library over that
connected handle without importing LeanIn's `LeanIn.Net.Tls`. LeanIn v0.10.1
keeps `LeanIn.Net.Tls` and the optional `LeanIn.Http` library but removes its
WebSocket client and crypto modules; this package still owns TLS through its
`sc_tls` adapter and keeps the WebSocket layer downstream in `sc-http-lean`.
The package's Lake manifest and the root flake's `leanin`
input are separate declarations and resolutions.
`scripts/packages-build.sh` is the separate build-only helper (the core build,
`nats-test`, and every package and example build).
`packages/README.md` states the boundary and the interfaces a package plugs
into. When a package adds a dependency, that dependency belongs in the flake's
check inputs and in that package's manifest, never in the core.

`packages/transport-leanin` runs in that gate: `scripts/check.sh` builds its
four contract drivers and runs a partial selector list (full list: `scripts/check.sh:131-162,452-466`);
its TLS and `wss://` selectors are in the slow set. These commands remain the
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
and the client's `tcp`, `tls`, `lifecycle`, `errors`, `ws`, `wss`, `fetch`,
`cross-call`, `released-loop` and `reconnect-replay` selectors are listed in
`packages/transport-leanin/README.md`, where the focused, non-default
`reconnect-replay` covers one established loss on each of the four carriers and
`reconnect-controls` the initial-retry controls and exhausted replacement
deadlines on plaintext `tcp`; the `tcp` client contract also drives
grouped delivery through `Client.subscribe`'s optional queue group. The package
has a service driver: the five service entry points (`start`, `startMachine`,
`startWildcard`, `startQueueGroup`, `startMachineQueueGroup`) are present, with
the `service`, `machine`, `drain` and `failure` selectors, and
`service-without-hp4`, which runs the service relations without HP4. The
`service` selector covers handler publishing for the IO `start` and
`startQueueGroup` routes via
`packages/transport-leanin/tests/L4-service.contract.md`. Queue-group
subscription and delivery topology, including same-subject distribution,
remain open.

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
  echo and JetStream example builds and their contract steps — including the
  service example's JS1–JS4 and the queue, push-window, service-micro and
  dead-letter examples' JQ1, PW1/PW1-CAP, SM1–SM7 and JDP1–JDP3 — and the TCP
  and WebSocket packages' scenario
  drivers — TCP from
  `packages/transport-tcp/tests/`, WebSocket from `packages/transport-ws/tests/` —
  are run by `scripts/check.sh`, as is the `transport-leanin` package: its four
  contract drivers are explicit in the script rather than derived, and its
  plain TCP/WebSocket channel and client selectors, fetch run, service selectors
  and the broker-backed JetStream driver's selectors (`c1`–`c6`, `c7a`, `c7b`,
  `c8`, `c9`, `kv`, `object`, `flow`, `try-next`, `pull`, `push`, `broker`) are
  in the default set. The slow set under `scripts/check-slow.sh`
  is the four `wss://` and nine direct-TLS contract executables plus LeanIn's
  channel and client TLS/`wss://` selectors; `nix flake check` builds the
  packages, the gate's explicit example builds and the pure checks in a sandbox
  and prints `skipped` for each live step, while the live example scenarios run
  in the workspace gate (the check workflow runs it too).
- Server behavior is observed against a real broker once a transport lands, and
  a claim about it says what was observed and against which broker. Until then
  it is not claimed: a scripted byte sequence establishes what the client emits
  for those bytes, not what a server accepts. The direct-TLS observations are a
  loopback `nats-server` 2.15.3 TLS listener and two test-controlled peers; the
  `wss://` observations are a loopback WebSocket listener, a test-controlled
  TCP peer that withholds its TLS response, and, for the pre-terminated case, a
  test-only terminator. None is a general server, proxy or trust-store guarantee.
- The shared `sc_tls` v0.6.0 OpenSSL session is trusted native code: OpenSSL
  makes the trust, chain and host-name decisions for direct `tls://`, `wss://`
  and the LeanIn transport's TLS, and the
  contracts observe the refusals and the accepted connections
  rather than proving that a peer was verified. `packages/transport-tcp`
  drives it through `Nats.Transport.TLS`, `packages/transport-ws` through its
  pinned `WebSocketStd`, and `packages/transport-leanin` through its own
  `Tls.lean` over the inherited `sc_tls` v0.6.0 session, all on the same terms.
- `packages/transport-leanin`'s TLS boundary is its own `Tls.lean` adapter over
  the inherited `sc_tls` v0.6.0 session and its OpenSSL bridge, trusted on the
  same terms. The observed LeanIn
  boundary coverage is the channel `tls1`–`tls8` and `wss1`–`wss3` selectors
  plus the public-client WSS1–WSS4 contracts. Channel WSS2 (C11) passes with
  the exact TLS refusal `the server's certificate chain did not verify`; the
  untrusted connection receives no Upgrade. TLS9 is
  `packages/transport-tcp`'s cross-package contract, not a LeanIn route.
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
  (the service example's build and JS1–JS4, and the queue, push-window,
  service-micro and dead-letter examples' builds and JQ1, PW1/PW1-CAP, SM1–SM7
  and JDP1–JDP3), and
  the TCP and WebSocket packages' scenario drivers and the LeanIn package's
  explicit contract drivers and default selectors; the four `wss://` and nine
  direct-TLS contracts with LeanIn's TLS/`wss://` selectors are the slow set
  under `scripts/check-slow.sh`; `nix flake check` builds the packages, example
  builds and the pure checks in a sandbox and prints `skipped` for each live
  step, while the live example scenarios run in the workspace gate (the check
  workflow runs it too).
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
