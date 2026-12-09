# Optional packages

The core is the repository root: the Lake package `nats` holds the pure
protocol, the client model, the service model — a contract, a handler whose
`respond` is `IO` and returns its typed `Response` (an optional header block and
the bytes) together with the proof that it keeps the contract, and the pure
responder session that holds the accepted work and emits the publish effect for
that response, which the runtime carries to the network — the JetStream layer
with its exchange values, pure delivery engine and submit model, message-get,
key-value, object-store and administration models and transport-neutral clients,
its pull request model and batch receive machine, its transport-neutral `Runtime/Push`,
`Runtime/Flow` and `Runtime/Pull` IO loops, and their invariants and checks.
Beside them the core carries the push/pull service binding
`Nats.JetStream.Service`, its delivery policy `Nats.JetStream.Service.Policy`
with the pure `Model` and the by-name `Invariants` (three log results registered
at `Service/Policy/Invariants.lean:165-168`, outside the default build), and the
ADR-32 discovery surface `Nats.Service.Micro`; none of the three is imported by
`Nats.lean`, and `Micro` states no gated result. It has
**no Lake dependencies** — it elaborates from Lean's own library — and it never
imports anything from this directory.

It also holds the responder runtime the TCP and WebSocket transports serve through,
`Nats/Service/Runtime.lean` (`:1-459`). The session is pure; the runtime is
where serving happens in `IO`, and a handler's `respond` is the model's one
`IO` hook. The runtime is not in `Nats.lean`'s import graph
(`Nats.lean:10-33`), so a consumer of the pure model does not pull it in, and the
TCP and WebSocket packages import it directly. It adds no second copy of the model's
semantics: each inbound message becomes a `Nats.Service.Request` for
`Nats.Service.Session.step` under the model mutex, the handler's `respond` runs
in a task of its own with that mutex released, the completion is applied under
it, and the returned answer's response — its optional header block and bytes —
is published after it is released, in the model's own effect order.

The JetStream runtime is transport-neutral on the same terms:
`Nats/JetStream/Runtime/Push.lean`, `Flow.lean` and `Pull.lean` are `IO` loops
parameterized by caller-supplied operations, and none is in `Nats.lean`'s import
graph. Push dispatches handler tasks while serializing delivery-engine decisions
and settlements, Flow layers flow-control and idle-heartbeat replies, drain, a
liveness bound and ordered mode over Push, and Pull keeps a bounded
completion-paced window and settles after each handler completes. They name no
concrete transport; `examples/jetstream-service/` supplies the TCP operations.
`Push` uses the pure `Delivery` engine, `Flow` builds on `Delivery` and `Push`,
and `Pull` uses `Delivery` and `Fetch`; none imports `Submit`.
`Push.Config.deliverGroup` hands the consumer's queue group to
`Push.Ops.subscribeWithQueue`, whose default ignores the group and delegates to
`subscribe`; `Push.Config.maxInFlight` is `none` for unbounded dispatch with
settlements in handler-completion order, `some n` for a slot held before dispatch
with the explicit acknowledgement and failure negative acknowledgement published
in consumer-delivery order, and `some 0` is refused before subscribing. Their checks drive
scripted `Ops` and fakes with a check-supplied clock, so they exercise selected
loop paths but do not prove generic runtime IO completion or settlement.
`Nats.JetStream.Submit` is a separate pure classification, correlation and retry
model used by the service caller and the TCP and WebSocket submit adapters; it has
no audited theorem. Neither adapter is an advertised route; the TCP adapter's
`submit` path is exercised by JS1–JS3 through `JetStreamServiceCaller` under the
service's local `nats-server` v2.15.3 scenarios — service-composition coverage, not
a dedicated adapter-package broker contract — while the WebSocket adapter has no
broker contract.

Everything that chooses a runtime, a crypto implementation, or a wire transport
lives under `packages/` as its own Lake package:

> The LeanIn package targets LeanIn v0.9.2 at `10f532be87525381cd681fff1012ebaab7b8757b` with the inherited `sc_tls` v0.6.0 at `de0adf131e4ee262e2ec9777b2f5fe9084857970`; its Lake manifest and the root flake inputs are separate declarations and resolutions, and the earlier release pin is historical.

| directory | what it is | depends on |
|---|---|---|
| `auth/` | the user/password and token credentials; no crypto | the core |
| `auth-nkey/` | seed-only NKey, seeded `.creds` JWT and bearer JWT; Ed25519 via OpenSSL | the core, OpenSSL |
| `transport-tls/` | the repository's own verified TLS stream: `Nats.Transport.TLS.Config`, `Error` and `establish` over a caller-owned socket, and the OpenSSL memory-BIO bridge (`NatsTransportTls/OpenSSL.c`, linked with `-lssl -lcrypto`); it serves the TCP package's direct `tls://` route | OpenSSL only — no core, no WebSocket library, no transport |
| `transport-tcp/` | the socket reader/writer, the plaintext `nats://` feed loop, verified direct `tls://` on the same socket through `transport-tls`, the TCP operations over the shared responder runtime, the two JetStream primitives a one-shot pull needs — a reply-capable publish and a batch fetch on a `FETCH.<inboxId>.<counter>` inbox, classified and counted by the core's `Nats.JetStream.Fetch` model — and a submit adapter (`NatsTransport/JetStream.lean`) that compiles and drives the core's `Submit` model; the adapter is not an advertised route, and its `submit` path is exercised by JS1–JS3 through `JetStreamServiceCaller` under the service's local `nats-server` v2.15.3 scenarios — service-composition coverage, not a dedicated adapter-package broker contract | the core, its runtime (Lean's `Std.Async`), `transport-tls` |
| `transport-ws/` | the RFC 6455 upgrade and binary carrier over `WebSocketStd` from `sc-http-lean` v0.4.0 (`packages/transport-ws/lakefile.lean:35`), plaintext `ws://` or verified `wss://` through the pinned `sc-tls-lean` v0.1.0 session that client establishes, the read loop, the WebSocket operations over the same responder runtime, the same reply-capable publish and one-shot batch fetch as the TCP package, and a submit adapter (`NatsTransport/WS/JetStream.lean`) that compiles and drives the core's `Submit` model; the adapter is not an advertised route and has no broker contract | the core, `sc-http-lean` v0.4.0 (`websocket-std`, `http`, `transport-std`), `sc-tls-lean` v0.1.0 |
| `transport-leanin/` | the LeanIn-backed byte channel for `nats://`, `tls://`, `ws://` and `wss://`, built on the shared `Http.WebSocket` codecs over LeanIn v0.9.2's TCP and TLS, and the public client over the core session, including bounded JetStream reply-stream fetch; its TLS decision is `LeanIn.Net.Tls` over the inherited `sc_tls` v0.6.0 session's OpenSSL bridge, not the `transport-tls` stream; the JetStream runtime adapts the core Flow, Pull, and Push loops over LeanIn; its four service entry points and per-invocation responder shells serve the core `Nats.Service.Session` transitions, and its JetStream transport adapter is present | the core, LeanIn v0.9.2 (`10f532be87525381cd681fff1012ebaab7b8757b`; inherited `sc_tls` v0.6.0 at `de0adf131e4ee262e2ec9777b2f5fe9084857970`; libuv and OpenSSL at the native layer), `sc-http-lean` v0.4.0 (`http` codecs) |

All six exist. A package is added when its work starts, not before.

`packages/transport-leanin` builds and runs its contracts from its directory
(`nix develop -c bash -c 'cd packages/transport-leanin && lake build'`);
`scripts/check.sh` builds its four contract drivers and runs a partial
selector list (full list: `scripts/check.sh:108-139`), leaving its TLS and `wss://`
selectors in the slow set. The four service entry points — `start`,
`startMachine`, `startQueueGroup` and `startMachineQueueGroup` — are in this
tree: each call builds its own responder shell over the supplied client and
serves the core responder model. The queue-group routes have no approved
path-specific route contract and the service topology outcomes C1, C2, C3, C5,
C6 and C9 remain open. `NatsTransport/LeanIn/JetStream.lean` supplies the
JetStream adapter, and `packages/transport-leanin/README.md` states the current
interface.

Runnable examples live in `examples/`, outside the packages: they use the
packages from outside, the way a caller does, and each is a worked use of a
published interface. `examples/echo/` is the echo service and client;
`examples/jetstream-echo/` is a worker and client over a JetStream stream and
durable pull consumer, whose `scripts/test.sh` runs the round trip by default and
the terminal-malformed-work and failed-publication contracts by selector, each
against an isolated `nats-server` v2.15.3 with JetStream enabled, and whose
non-default `jetstream-echo-fault-server` refuses the first echo so the
redelivery is observable; `examples/jetstream-kv/` supplies the TCP host for the
core KV client and ten live contracts (KV1–KV10) over a bucket's writes, reads,
deletes, purges, history, watches, key enumeration and bucket lifecycle, each
against an isolated `nats-server` v2.15.3 with JetStream enabled and a temporary
store directory (`examples/jetstream-kv/README.md`); `examples/jetstream-object/`
supplies the TCP adapter for the core object client and eight contracts: the
multi-chunk lifecycle (JO1) and JO3–JO8 against an isolated `nats-server` v2.15.3
with JetStream enabled and a temporary store, and a purge failure (JO2) over a
caller-supplied fake broker, with no broker process and no port
(`examples/jetstream-object/README.md`);
`examples/jetstream-admin/` supplies the TCP host for the core administration
client and three contracts (AD1–AD3) over a stream lifecycle, a consumer
lifecycle and the list/names pages, each against an isolated `nats-server`
v2.15.3 with JetStream enabled (`examples/jetstream-admin/README.md`);
`examples/jetstream-service/` supplies the caller and the two workers that run
the service binding's push and pull modes over TCP, with four
real-broker scenarios (JS1 push completion and acknowledgement, JS2 pull bounded
window, JS3 failed-handler redelivery, JS4 pull failure exit), each against an
isolated `nats-server` v2.15.3 with JetStream enabled, and JS4 kills its broker
with `SIGKILL`;
`examples/jetstream-queue/` supplies a worker over a grouped explicit-ack push
consumer and the JQ1 driver, which runs the direct `Push.run` route as a gate
step and verifies the group in the `SUB` frame and one `+ACK` per delivery, while
grouped `ack_policy=all`/`.none` and the flow runtime stay unpromised;
`examples/jetstream-push-window/` runs PW1 (gate step) over a broker for capped
settlement order, the omitted default and a zero window refused, and PW1-CAP
(gate step) over a fake transport for the finite cap; `examples/service-micro/`
serves an ADR-32 definition through `Micro.build` and runs SM1–SM7 as gate steps,
with SM5 and SM6 configuration-only and SM1–SM4 and SM7 against a broker;
`examples/jetstream-dlq/` runs a worker under `Nats.JetStream.Service.Policy` and
its JDP1–JDP3 as gate steps under the selectors `duplicate`, `dead-letter` and
`eviction`; `examples/auth-nkey/` holds the fake-peer client-route
scenarios and the live NKey/seeded/bearer broker checks.

The three JetStream clients and the three runtime loops are core modules, and
their adapters are the examples':
`Nats.JetStream.Kv.Client` sequences each bucket operation as a bounded
request/reply exchange or a bounded pull through its `Host` callbacks;
`Nats.JetStream.Object.Client` sequences object operations over
`Broker.request`, `Broker.publish`, the acknowledged `Broker.publishAck` and the
bounded `Broker.pullBatch` (`Nats/JetStream/Object/Client.lean:103`), with
`publishAck` the path a metadata write uses because a sealed stream drops a
no-reply publish; and `Nats.JetStream.Admin.Client` sequences the closed
eleven-operation stream and consumer administration set through a `Host` of one
bounded request/reply exchange per request, aggregating a listing's pages from
the server-reported `offset + limit`. None imports a transport or a package, so the
core carries no socket; the examples map those seams onto
`Nats.Transport.TCP.Client` and own the connection's lifetime. The service
example likewise supplies the runtime loops' operations. The TCP and WebSocket
submit adapters are package modules
(`NatsTransport/JetStream.lean`, `NatsTransport/WS/JetStream.lean`); each
compiles and drives the pure `Submit` model, and neither is an advertised route.
The TCP adapter's `submit` path is exercised by JS1–JS3 through
`JetStreamServiceCaller` under the service's local `nats-server` v2.15.3
scenarios — service-composition coverage, not a dedicated adapter-package broker
contract — while the WebSocket adapter has no broker contract. The example
packages' checks therefore build the KV, object and administration adapters,
while `nats-test` checks the models and drives the runtime loops through scripted
operations and fakes.

## The interfaces a package plugs into

The core establishes that these exist and never depends on an implementation:

- **Auth** — `Nats.Connection.Credential` (user/password, token, NKey, or
  JWT with an optional seed) and `Nats.Auth.Signer` (a function answering the
  server's nonce). The core carries a `Credential` and a `Signer`; a seeded JWT
  or NKey with no signer refuses to handshake rather than send an unsigned
  credential, while a bearer JWT (no seed) needs no signer. `noSigner` is the
  refusing default. A package supplies `Signer` implementations; two packages
  may implement the same algorithm side by side.
- **Transport** — the pure receive path (`Nats.Wire`/`Nats.Connection`/the
  client `feed` and the ordered effect list). A transport package owns the IO
  and calls that seam; the core never names a socket, a runtime thread, or a
  library.
- **Service** — the handler and its contract relation (in the core). A package
  may offer a facade over it but not an alternative semantics: the transport
  packages supply only the operations the core's transport-neutral runtime
  (`Nats.Service.Runtime`) drives, and the pure responder session keeps its own
  transition.

## Typed headers on the wire

The header block a message carries is `Nats.Headers.HeaderBlock`: an optional
three-digit status with its description, and the ordered `key: value` fields,
each key and value a view of the segment the block came from. A caller supplies
that value and does not assemble the wire segment. `HeaderBlock.encode`
(`Nats/Headers.lean`) is the only encoder, and the only convenience API beyond
the typed block; there is no builder or field-accessor layer. It writes the
canonical `NATS/1.0` block at exactly `HeaderBlock.encodedSize` bytes, or refuses
a block `parseHeaders` could not have produced before writing any byte.

- The client `publish` and `request` commands take an optional block
  (`headers := some block`). `none` keeps the payload-only `PUB`; `some` emits
  `HPUB` with the block's canonical bytes and the same reply-subject handling
  and payload. A header send requires the server's greeting to advertise header
  support (the `INFO` `headers` member); without it the command is refused
  before anything is sent, because a server that did not announce headers did
  not promise to understand `HPUB`. The `maxPayload` check counts the complete
  declared body — the encoded header block plus the payload — and refuses only
  when that total exceeds the limit, so a body of exactly `maxPayload` is
  accepted.
- On the service side, an inbound request's optional block is
  `Nats.Service.Request.headers`, and the handler's `respond` receives it as an
  argument. It is inspectable metadata, not an operand of `accepts` or
  `relates`. An answer is a `Nats.Service.Response` — an optional header block
  and bytes — and the contract relation constrains the response block and bytes;
  a response carrying a block leaves as `HPUB`, one without as `PUB`.

## Adding a package

1. Create `packages/<name>/lakefile.toml` with `[[require]] name = "nats"` and a
   relative `path` back to the root; keep the package's own dependencies there.
   The exception is a native C target: Lake 4.35's TOML has no key for a C
   source, so `auth-nkey`, `transport-tls` and `transport-ws` use
   `lakefile.lean` with their C targets, archives and link libraries
   (`-lcrypto` for the signer; `-lssl -lcrypto` for the `transport-tls`
   bridge; `transport-ws`'s only native target is the test-only WSS3
   terminator), and
   OpenSSL is in the flake's shell and check inputs.
2. Build it with `lake build` from its directory, and add its build and checks
   to `scripts/check.sh` so the workspace gate runs them.
3. Say in the package's `README` what evidence it carries: the checks it runs,
   any proof it adds, and which dependency (a runtime, a crypto library) is
   trusted rather than proven.

The workspace gate is `nix develop -c bash scripts/check.sh`; it builds the
core, runs `nats-test`, and then runs the `transport-tcp` and `transport-ws`
suites, `packages/auth/scripts/test.sh` (pure and live), the auth-nkey pure
checks, flow contract and live script, the echo and JetStream echo builds, the
JetStream echo's three live scenarios (the round trip, terminal malformed work,
and a failed echo publication recovered by redelivery), the JetStream KV
example's ten contracts (KV1–KV10), the object example's eight (JO1 and JO3–JO8
against an isolated broker, JO2 over a caller-supplied fake), the administration
example's build and three contracts (AD1–AD3), the service example's build
and four live scenarios (JS1 push completion and acknowledgement, JS2 pull
bounded window, JS3 failed-handler redelivery, JS4 pull failure exit), the queue,
push-window, service-micro and dead-letter examples' builds and their thirteen
live steps (JQ1; PW1 and PW1-CAP; SM1–SM7; and JDP1–JDP3, selectors `duplicate`,
`dead-letter` and `eviction`) as separate steps, the TCP and WebSocket packages'
scenario drivers, and the `transport-leanin` contract drivers. The TCP and WebSocket lists are derived
from their contract files under `packages/transport-tcp/tests/` and
`packages/transport-ws/tests/`, not listed by hand; only the
`lake env lean --run` drivers enter those lists, so the slow-set executables
stay out of them. LeanIn is instead explicit in the script, which builds the
package's four drivers (channel, client, service and JetStream) and names their
selectors, so its plain TCP and WebSocket channel and client selectors, the
fetch run, the service, machine, drain and failure selectors, and the
broker-backed JetStream driver's selectors (`c1`–`c6`, `c7a`, `c7b`, `c8`,
`c9`, `kv`, `object`, `flow`, `try-next`, `pull`, `push`, `broker`) run by
default. The slow set — `scripts/check-slow.sh` or `NATS_LEAN_SLOW=1` — holds
LeanIn's channel and client TLS and `wss://` selectors together with the four
`wss://` contract executables (the `Channel` contract, the direct client, the
pre-terminated client and the typed TLS errors) and the nine direct-TLS
contract executables (TLS1–TLS9), not the default gate. TLS9 is
`transport-tcp`'s cross-package contract, not a LeanIn route. The LeanIn
boundary's observed coverage is the channel `tls1`–`tls8` and `wss1`/`wss3`
selectors plus the public-client WSS1–WSS4 contracts; channel WSS2's
exact-message assertion requires the generic chain refusal whose message is
exactly `the server's certificate chain did not verify`, and the `wss2`
selector passes.
`transport-tls` is built as a dependency of the TCP transport,
`websocket-std` and its `sc-tls-lean` session as dependencies of the WebSocket
transport, and LeanIn plus `http` as dependencies of the LeanIn transport.
`scripts/packages-build.sh` is the separate build-only
helper: the core build, `nats-test`, and every package and example build.
`nix flake check` builds the packages, the gate's explicit example builds and
runs the pure checks in a sandbox, printing `skipped` for each live step; the
live example scenarios run in the workspace gate (the check workflow runs it
too). When a package
pulls in a dependency, that dependency belongs in the flake's check inputs and
in the package's own manifest — never in the core.

## Trust boundary

The core's proofs are the core's evidence. A package's runtime, its crypto, and
its HTTP library are the package's evidence and are named as such: a signature
this repository did not prove is not a signature this repository proved. The
`auth-nkey` OpenSSL bridge is trusted native code: it validates a 32-byte seed
and moves raw Ed25519 signature and public-key bytes, while the base64url and
NKey spellings are Lean code covered by checks. Its live evidence is limited to
the server version and configuration named in `packages/auth-nkey/README.md`.
The `transport-tls` OpenSSL bridge is trusted native code as well: OpenSSL makes
the trust, chain and host-name decisions for the direct `tls://` peers reached
through it, and the contracts observe the refusals and the
accepted connections rather than proving that a peer was verified. The
WebSocket package's `wss://` session is `sc-tls-lean`'s, reached through its
pinned `sc-http-lean` dependency, and trusted on the same terms.
`packages/transport-leanin` does not use that bridge: `LeanIn.Net.Tls` over the
inherited `sc_tls` v0.6.0 session's OpenSSL bridge makes the same decisions for
its `tls://` and `wss://` routes, and it is trusted on the same terms. No
transport reimplements either bridge.
