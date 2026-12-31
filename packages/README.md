# Optional packages

The core is the repository root: the Lake package `leanin-nats` holds the pure
protocol, the client model, the service model — a contract, a handler whose
`respond` is `IO` and returns its typed `Response` (an optional header block and
the bytes) together with the proof that it keeps the contract, and the pure
responder session that holds the accepted work and emits the publish effect for
that response, which the runtime carries to the network — the JetStream layer
with the checked API root `Nats.JetStream.ApiPrefix` (default `$JS.API`,
domain `$JS.<domain>.API` or any dotted-token imported/remapped prefix), its
exchange values, pure delivery engine and submit model, stream,
consumer, message and account administration models, message-get, key-value,
object-store and transport-neutral clients,
its pull request model and batch receive machine, its transport-neutral `Runtime/Push`,
`Runtime/Flow` and `Runtime/Pull` IO loops, and their invariants and checks.
Beside them the core carries the push/pull service binding
`Nats.JetStream.Service`, its delivery policy `Nats.JetStream.Service.Policy`
with the pure `Model` and the by-name `Invariants` (three log results registered
at `Service/Policy/Invariants.lean:165-168`, outside the default build), and the
ADR-32 discovery surface `Nats.Service.Micro` (name/SemVer/discovery-prefix/
queue-group build validation with typed `BuildError` refusals, configurable
discovery prefix and queue group reported in `INFO`/`STATS`, error responses and
handler-return counters, and typed `parseServiceError` with the error-response
helpers in `Nats.Service.Handler`); none of the three is imported by
`Nats.lean`, and `Micro` states no gated result. It has
**no Lake dependencies** — it elaborates from Lean's own library — and it never
imports anything from this directory.

It also holds a transport-neutral responder runtime,
`Nats/Service/Runtime.lean` (`:1-459`), for a transport that supplies its `Ops`
record; no package in this tree imports it. The session is pure; the runtime is
where serving happens in `IO`, and a handler's `respond` and `respondWithPublish`
fields are the model's `IO` hooks. The runtime is not in `Nats.lean`'s import graph
(`Nats.lean:10-38`), so a consumer of the pure model does not pull it in. It
adds no second copy of the model's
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
concrete transport; `examples/jetstream-service/` supplies the LeanIn operations.
`Push` uses the pure `Delivery` engine, `Flow` builds on `Delivery` and `Push`,
and `Pull` uses `Delivery` and `Fetch`; none imports `Submit`.
`Push.Config.deliverGroup` hands the consumer's queue group to
`Push.Ops.subscribeWithQueue`, whose default ignores the group and delegates to
`subscribe`, and accepts a group only with explicit acknowledgement;
`Push.Config.maxInFlight` is `none` for unbounded dispatch with settlements in
handler-completion order, `some n` for a slot held before dispatch with every
settlement — explicit acknowledgement, failure negative acknowledgement, `.term`,
`working`, cumulative `.all` acknowledgements once the completion frontier
allows them, and deferred retries — published in consumer-delivery order, and
`some 0` is refused before subscribing. Push refuses a grouped non-explicit
consumer, a `.none` consumer with a finite `maxAckPending`, and an `.all` or
`.flowControl` consumer with a finite `maxAckPending` before any transport call
as `.handler` failures beginning `invalid Push config:`; ungrouped push `.all`
with `maxAckPending := none` settles cumulatively through the completion
frontier, `.none` is dispatch-only, and raw `.flowControl` retains its
`all`-like accounting. Flow inherits those refusals and keeps its flow-control
reply-header limitation. Their checks drive scripted `Ops` and fakes with a
check-supplied clock, so they exercise selected loop paths but do not prove
generic runtime IO completion or settlement.
`Nats.JetStream.Submit` is a separate pure classification, correlation and retry
model used by the service caller and the LeanIn submit adapter
(`packages/transport-leanin/NatsTransport/LeanIn/JetStream.lean`); it also
carries an optional per-message `Nats-TTL` through `Submission.ttlNs`,
`Submission.headers?` and `publishHeaders?`, using the shared `Nats.JetStream.Ttl`
encoder and refusing sub-second values before publishing. It has no
audited theorem. The adapter is not an advertised route; its `submit` path is
exercised by JS1–JS3 through `JetStreamServiceCaller` under the service's local
`nats-server` v2.15.3 scenarios — service-composition coverage, not a dedicated
adapter-package broker contract.

Everything that chooses a runtime, a crypto implementation, or a wire transport
lives under `packages/` as its own Lake package:

> The LeanIn package targets LeanIn v0.36.0 at `02b5feb520ee03e2a33eef7cb38591c84be6e70a` and `sc-http-lean` v0.36.0 at `fa1034d25435b1f7f0cae1ead1d8fc0f149908b0` (annotated tag object `2b4cad14c54c363a599429e3ad9f8c34c8ca9c3c`; `flake.lock` node read-back `narHash` `sha256-Tb9Czu7LKYEnuCSYSQvHR42IAsfdhQ7m2JH//vRpAnU=`, `lastModified` `1798588924` for sc-http-lean; `narHash` `sha256-zQvp8SShdlwSfXIYF9OokxETxefFsdLUn5LdhT+ZUrc=`, `lastModified` `1798479674` for LeanIn; the three Lake requirements and the package and twelve example manifests carry the sc-http-lean rev as `rev`/`inputRev`); `sc_tls` v0.9.0 at `d6496a88f9a08288b9fb418a40144095175deb86` (`sc-tls-lean-v09` flake input; `flake.lock` node read-back `narHash` `sha256-oKPMT2TZASCy22XdjVZKJT50BmMJaFegE943k+SwqGA=`, `lastModified` `1798128037`) is required directly because LeanIn v0.36.0 declares no `sc_tls` dependency, and sc_tls v0.9.0 is unchanged. Both pin moves are compile-cone source-compatible with no compatibility shim and no nats-relevant API change: LeanIn v0.36.0 is an additive public API release with no public API change to existing run/spawn/spawnAwait signatures and no new classifier, effect-verb or awaitability row — #334 adds `Pinned.local`/`Pinned.withLocal` for ambient `Task.Local` in `Pinned` computations with lexical restore, entry seeding from firing `Task.Ctx.local`, propagation through `Pinned` ops/derived contexts, compiled/hand-written `Task.EAsync` wrappers seeing `ctx.«local»`, and per-request keep-alive installation via `withLocal`; existing `Pinned` signatures/awaitability unchanged; only non-test/non-doc source change `LeanIn/Runtime/Net.lean`; this repository does not call `Pinned.local`/`withLocal` and needs no source adaptation; sc-http-lean v0.36.0 moves the pin compile-cone source-compatible with no compatibility shim, no production source adaptation and no nats-relevant API change (sc_tls v0.9.0 unchanged), carrying the earlier HTTP-client/H2 and W3/adapter surfaces and adding #260's server H2 start/complete telemetry and `HttpOtel.ServerH2StartAdapter`, #261's client `CallOptions`/parenting/lifecycle token/destination-role redaction, and #262's unified H1/h2c and TLS H1/H2 streaming-sink routes — opt-in/inert or client-facade surfaces not adopted here (no feature adoption); its carried HTTP-client/H2 surface is `Http.H2.ReceiveWindowSettings`/`h2ReceiveWindow`, incremental `maxBodyBytes` on retaining HTTP/2 streaming, the async shared-Executor helpers `Client.runOn`/`openStreamOn`/`closeAsync`, `Standalone.newOn`/`runOn`/`openStreamOn`/`closeOn`, `StreamHandle.*On`, typed `Error.streamProtocol`, `Error.unprocessedFor?` and `StreamHandle.unprocessed?`, the non-retaining HTTPS H2 body-source and the mixed H2/H1 benchmark, with package code adapted where hand-written `runWithAbort` wrappers exist. Carried earlier sc-http-lean releases add #251's end-to-end HTTP/3 client benchmark (loopback-only), #252's explicit client protocol policy (auto negotiation never selects or probes H3; H3 is opt-in) and #254's `TransportQuic` congestion-write retry and congestion-refusal retry, carry #248's `tlsServerName` server-name override (adopted here as the `Tls.Config.serverName` mapping, with the URL authority, Upgrade `Host` and resolver input staying the endpoint host and no resolver mapping), and fix #253's `TransportStd` HTTPS `BodySource` upload across TLS records (not adopted here); available and not adopted (deferred migrations) are H2 non-retaining client streaming (#240, `TransportLeanin` client streaming with `retainBody := false`), adaptive HTTPS `.negotiate` ALPN backend (#241), server-side TLS (#238, `packages/http-server-leanin`), the H1 streaming-sink `Expect: 100-continue` policy (#242, `packages/http-server-leanin`), standalone HTTP/3 (#249, `packages/transport-quic`) and sc_tls v0.9.0's `Tls.Server` server-mode record session (`AlpnPolicy`, `Config`, `Error`, opaque `Context`/`Session` and their operations, re-exported by `Tls`), while `Tls.Handshake` remains available and not adopted. LeanIn v0.36.0 splits its core into the inherited `leanin-core` package at `.lake/packages/leanin/leanin-core`, recorded as an inherited path entry in the package manifest, and folds its native archives into the single `libleanin_LeanIn.so` loader. Its Lake manifest and the root flake inputs are separate declarations and resolutions, and the earlier release pin is historical.

| directory | what it is | depends on |
|---|---|---|
| `auth/` | the user/password and token credentials; no crypto | the core |
| `auth-nkey/` | seed-only NKey, seeded `.creds` JWT and bearer JWT; Ed25519 via OpenSSL | the core, OpenSSL |
| `transport-leanin/` | the transport boundary: the LeanIn-backed byte channel for `nats://`, `tls://`, `ws://` and `wss://`, the public worker-bound `Connection` owner started per worker with `Connection.startOn`, short-lived `Client` and `Service` handles created by `Connection.client`/`Connection.service` with independent per-handle defaults, the shared typed `ConnectionError`, `Client.collect`/`Connection.Internal.collect` (one bounded broadcast collection with a `COLLECT.<inboxId>.<counter>` reply inbox, deadline or empty-terminator stop and inbox withdrawal on every path), the seed and advertised `INFO.connect_urls` server pool (`Connection.Config.seeds`, `Connection.serverPool`, `Connection.currentEndpoint?`) with failover across known servers while caller close/drain stay terminal, the program-owned connection registry (`Connection.closeAll`/`drainAll`), the worker connection engine serving client operations and durable service registrations (`tcp`/`tls` episodes over the compiled `PinnedConn`-carried `connectionBody`/`connectionReader` machines and `Runtime.connectPinned`; `ws`/`wss` episodes over compiled non-`PinnedConn` `wsConnectionBody`/`wsConnectionReader` machines spawned on the worker lane with a pinned `WebSocketLeanin` dial and no second connection), the thin `WebSocketLeanin` adapter (one send mailbox per connection over `SendMailbox.offer` and `flushMailbox`/`writtenSeq`, with `write` and `sendBinary` payloads chunked at `min(socketWriteChunkBytes, writeQueue.maxQueuedBytes)` when the byte bound is positive (default 1 MiB) and flush-before-offer at `maxQueuedMessages`/`maxQueuedBytes` bounds so payloads beyond the queue bound complete as consecutive binary messages, mapped `writeQueue`/`outboundFragmentBytes`/`maxOutboundMessageBytes` and `closeTimeout` default `none` with caller-set bounded budgets, one `writeLock` across each whole write operation and `closeLock` then `writeLock` for close/abort, `Http.WebSocket.RetainedBuffer`/`ByteView` retained-suffix reads, pre-dial target validation, text refusal, 8 MiB/65,536-fragment bounds; `Socket.readView?`/`readWithView?` delegation and `Client.startPump` not adopted), bounded JetStream reply-stream fetch, the JetStream runtime adapter over Flow/Pull/Push, the retained bounded `Handoff` with the `Episode`/`PullSubscription` facade, the standalone cluster contract driver (`nats-transport-leanin-contract-cluster`, `cluster` selector CD1–CD5), and the five service routes registered on a `Service` handle's worker connection over all four carriers — `tcp`, `tls`, `ws` and `wss` — through the per-worker connection engine and its socket view; direct `tls://` uses the package's own `Tls.lean` over the directly required `sc_tls` v0.9.0 session (with `Tls.startOn`/`Tls.readPrefaceOn` over any `LeanIn.Net.Transport` handle plus unchanged `PinnedClient` wrappers), while `wss://` maps its `caFile` into `WebSocketLeanin`'s `TransportLeanin.Config` over the same `sc_tls` v0.9.0 session; `Tls.Handshake` remains available and not adopted and `Tls.Server` (server-mode record session) is available and not adopted; the carried sc-http-lean v0.36.0 HTTP-client/H2 and W3/adapter surfaces (#260 server H2 start/complete telemetry and `HttpOtel.ServerH2StartAdapter`, #261 client `CallOptions`/parenting/lifecycle token/destination-role redaction, #262 unified H1/h2c and TLS H1/H2 streaming-sink routes are opt-in/inert or client-facade surfaces not adopted here, no feature adoption), with `Http.H2.ReceiveWindowSettings`/`h2ReceiveWindow`, incremental `maxBodyBytes`, async `Client.runOn`/`openStreamOn`/`closeAsync`, `Standalone.newOn`/`runOn`/`openStreamOn`/`closeOn`, `StreamHandle.*On`, typed `Error.streamProtocol`, `Error.unprocessedFor?` and `StreamHandle.unprocessed?`, non-retaining HTTPS H2 body-source and mixed H2/H1 benchmark, package code adapted where hand-written `runWithAbort` wrappers exist, sc_tls v0.9.0 unchanged, no production source adaptation, no nats-relevant API change, compile-cone source-compatible; #251 loopback HTTP/3 client benchmark, #252 explicit client protocol policy with auto negotiation never selecting or probing H3, #254 `TransportQuic` congestion-write retry and congestion-refusal retry, carrying #248 `tlsServerName` adopted, and fixes #253 `TransportStd` HTTPS `BodySource` upload across TLS records (not adopted here); LeanIn v0.36.0 additive public API with no public API change to existing run/spawn/spawnAwait signatures, #334 `Pinned.local`/`Pinned.withLocal` for ambient `Task.Local` in `Pinned` computations with lexical restore, entry seeding from firing `Task.Ctx.local`, propagation through `Pinned` ops/derived contexts, compiled/hand-written `Task.EAsync` wrappers seeing `ctx.«local»`, per-request keep-alive installation via `withLocal`, existing `Pinned` signatures/awaitability unchanged, only non-test/non-doc source change `LeanIn/Runtime/Net.lean`; H2 non-retaining client streaming #240, adaptive `.negotiate` ALPN #241, server-side TLS #238, H1 streaming-sink `Expect: 100-continue` #242, standalone HTTP/3 #249 and `Tls.Server` available and not adopted, deferred migrations) | the core, LeanIn v0.36.0 (`02b5feb520ee03e2a33eef7cb38591c84be6e70a`; inherited `leanin-core` path entry at `.lake/packages/leanin/leanin-core`; single `libleanin_LeanIn.so` loader; `sc_tls` v0.9.0 required directly at `d6496a88f9a08288b9fb418a40144095175deb86`; libuv and OpenSSL at the native layer), `sc-http-lean` v0.36.0 at `fa1034d25435b1f7f0cae1ead1d8fc0f149908b0` (`http`, `«transport-leanin»` and `«websocket-leanin»`) |

All three exist. A package is added when its work starts, not before.

`packages/transport-leanin` is the transport boundary and builds and runs its
contracts from its directory
(`nix develop -c bash -c 'cd packages/transport-leanin && lake build'`);
`scripts/check.sh` builds its six contract drivers and runs a partial selector
list (full list: `scripts/check.sh:86-137,384-416`), leaving its TLS and
`wss://` selectors (including `tls-mtls`, `tls-server-name`,
`tls-insecure-refused`, `tls-facts`, `tls-reload`, `wss-server-name`,
`wss-mtls`, `tls-required`, `connection-tls-facts`, `client-tls-config` and
`client-wss-config`), the client cluster discovery and failover selector
(`cluster`, CD1–CD5), service `tls` and channel `wsf` in the slow set. Each
NATS-using worker owns one connection started by `Connection.startOn` on that
worker's executor; worker selection uses the public machine-awaitable
`Task.Async.currentOwnerLane?` accessor directly. The connection accepts
additional seeds (`Connection.Config.seeds`), maintains the pool from the
configured seeds and advertised `INFO.connect_urls` (`Connection.serverPool`,
`Connection.currentEndpoint?`), and selects the next known server under the
shared `Nats.Client.Recovery` policy on initial retry, established loss and
failed replacement attempts while caller `close`/`drain` stay terminal.
Advertised `connect_urls` are client TCP listener addresses (`ws_connect_urls`
is not parsed), so a `ws`/`wss` route dialing an advertised address may fail
behind a ws/wss-only ingress or distinct WS port and fall through the pool and
seeds; the live cluster contracts CD1–CD5 run over plaintext `tcp`.
`Client.collect` is the bounded collection operation on the client handle: it
publishes one subject with a `COLLECT.<inboxId>.<counter>` reply inbox, collects
every reply received until its deadline (or until the first empty-payload
terminator when `stopOnEmpty` is set) and withdraws the inbox on every
completion, refusal and deadline path; `Connection.Internal.collect` forwards
to the worker engine on the worker lane, and the existing request and fetch
paths are unchanged. `examples/sys-plane` uses this surface through its LeanIn
host for the system-plane broadcast helpers (`examples/sys-plane/README.md`).
The public `Connection` owner is created by `Connection.startOn`; short-lived
`Client` and `Service` handles created by `Connection.client` and
`Connection.service` carry independent defaults and reach the worker connection
engine, which serves that worker's operations, durable handler registrations
and program-owned registry close/drain. `tcp`/`tls` connection episodes run their
long-lived `Runtime.connectPinned` body as the compiled `PinnedConn`-carried
pinned-body `async def` `connectionBody` machine with a spawned compiled
`connectionReader`, awaiting `PinnedConn.recvAsync` and `PinnedConn.sendAsync`
through the machine-awaitable forms, with direct TLS over `Tls.Stream.transport`.
`ws`/`wss` episodes instead run compiled non-`PinnedConn` `wsConnectionBody` and
`wsConnectionReader` machines spawned on the worker lane through
`Task.Async.spawn` from `runEpisode` with `DispatchRoute` awaits and a pinned
`WebSocketLeanin` dial through `setupWebSocketChannel` (no `Runtime.connectPinned`
body and no second connection; the reader stays parked in the view read). Local
dispatch runs as compiled `async def` machines, and the outer retry loop
consumes the typed `PinnedBodyExit` `.done`/`.lost` outcomes and re-dials per
episode. There is no hand-built writer child or custom owner-route awaitable,
and no `Channel.connect` or `PinnedClient.transport` fallback. The WebSocket
connection layer is sc-http-lean's `WebSocketLeanin` (`packages/websocket-leanin`
over `packages/transport-leanin`, pinned at `fa1034d2…`); the adapter validates
a `.wss` `Tls.Config` before any dial and maps the endpoint/TLS configuration
(`clientKind := .pinned`; `caFile`, `clientCertFile` and `clientKeyFile` mapped
to `TransportLeanin.Config`'s `caFile`, `tlsClientCertFile` and
`tlsClientKeyFile`; `Tls.Config.serverName` mapped to
`TransportLeanin.Config.tlsServerName` for sc-http-lean #248's adopted
server-name override, `none` for `ws://` or no override, so TLS SNI,
verification and `tlsFacts` use the effective server name while the URL
authority, Upgrade `Host` and resolver input stay the endpoint host with no
resolver mapping; 8 MiB message
bound, 65,536 fragments, and the W3 knobs `writeQueue`, `outboundFragmentBytes`,
`maxOutboundMessageBytes`, `socketWriteChunkBytes` defaulting to
`writeFrameBytes` 1 MiB with `0` falling back, and `closeTimeout` defaulting to
`none`), opens one `SendMailbox` per connection and routes view `write` and
`sendBinary` payloads through `SendMailbox.offer` plus
`Client.flushMailbox`/`FlushResult.writtenSeq` coverage (both split at the
effective chunk bound `min(Config.socketWriteChunkBytes,
writeQueue.maxQueuedBytes)` when `maxQueuedBytes` is positive, with default
`writeFrameBytes` 1 MiB and `0` falling back; the adapter tracks unflushed
message count and payload octets and flushes before an offer would exceed
`writeQueue.maxQueuedMessages` or `writeQueue.maxQueuedBytes`, so payloads
beyond the queue byte bound complete as consecutive complete binary messages
instead of parking; `sendBinary` stays one message within the bound and splits
larger payloads the same way; a NATS `FLUSH`/PING
buffer written after prior `PUB` buffers is ordered after them at mailbox
sequence and the pinned write slot; chunks stay distinct
complete binary messages; `writeQueue.coalesce` only batches wire frames;
`maxOutboundMessageBytes` yields the typed non-fatal `.messageLimit` refusal
before an offer), holds one `writeLock` across each whole
`write`/`sendBinary`/`flush` enqueue-and-flush loop and `closeLock` then
`writeLock` for close/abort, refuses text on the
binary route, and validates the target before any dial. `Channel` reads stay
message-level while writes use the view; the engine's `ws`/`wss` channel uses the
view for reads, and mixing the adapter's two read surfaces is unsupported
because the view's retained suffix is not drained by
`recv`/`recv?`. Pinned v0.36.0 supplies write admission, close fencing and
`Config.closeTimeout` plus the `Http.WebSocket.Session` core and W3's additive
client surface; the adapter reads through `ReceiveControls`/`receiveWith?` with
`Http.WebSocket.RetainedBuffer`/`ByteView` for the retained suffix (no suffix
copy), orders close stop-read → await settlement → `Socket.close`, and
deliberately does not adopt `Socket.readView?`/`readWithView?` delegation
(pinned text-to-UTF-8 and abrupt-end `.protocol` semantics) or
`Client.startPump` (read-admission ownership `.busy` and duplication of the
persistent `wsConnectionReader`/channel stop/reconnect policy). sc-http-lean
v0.36.0 moves the pin compile-cone source-compatible with no compatibility
shim, no production source adaptation and no nats-relevant API change (sc_tls
v0.9.0 unchanged), leaving the `WebSocketLeanin` client surface unchanged:
carries the earlier HTTP-client/H2 and W3/adapter surfaces and adds #260's
server H2 start/complete telemetry and `HttpOtel.ServerH2StartAdapter`, #261's
client `CallOptions`/parenting/lifecycle token/destination-role redaction, and
#262's unified H1/h2c and TLS H1/H2 streaming-sink routes — opt-in/inert or
client-facade surfaces not adopted here (no feature adoption). It carries
#251's end-to-end
HTTP/3 client benchmark (loopback-only), #252's explicit client protocol policy
(auto negotiation never selects or probes H3; H3 is opt-in), #254's
`TransportQuic` congestion-write retry and congestion-refusal retry, and
#248's `tlsServerName` server-name override (adopted here), and fixes #253's
`TransportStd` HTTPS `BodySource` upload across TLS records (not adopted here);
its carried HTTP-client/H2 surface is `Http.H2.ReceiveWindowSettings`/
`h2ReceiveWindow`, incremental `maxBodyBytes` on retaining HTTP/2 streaming,
the async shared-Executor helpers `Client.runOn`/`openStreamOn`/`closeAsync`,
`Standalone.newOn`/`runOn`/`openStreamOn`/`closeOn`, `StreamHandle.*On`, typed
`Error.streamProtocol`, `Error.unprocessedFor?` and
`StreamHandle.unprocessed?`, the non-retaining HTTPS H2 body-source and the
mixed H2/H1 benchmark, with package code adapted where hand-written
`runWithAbort` wrappers exist; available and not adopted (deferred migrations)
remain H2 non-retaining client streaming (#240, `TransportLeanin` client
streaming with `retainBody := false`), the adaptive HTTPS `.negotiate` ALPN
backend (#241), server-side TLS (#238, `packages/http-server-leanin`), the H1
streaming-sink `Expect: 100-continue` policy (#242,
`packages/http-server-leanin`), standalone HTTP/3 (#249,
`packages/transport-quic`) and `Tls.Server`. LeanIn v0.36.0 is an additive
public API release with no public API change to existing run/spawn/spawnAwait
signatures and no new classifier, effect-verb or awaitability row: #334 adds
`Pinned.local`/`Pinned.withLocal` for ambient `Task.Local` in `Pinned`
computations with lexical restore, entry seeding from firing `Task.Ctx.local`,
propagation through `Pinned` ops/derived contexts, compiled/hand-written
`Task.EAsync` wrappers seeing `ctx.«local»`, and per-request keep-alive
installation via `withLocal`; existing `Pinned` signatures/awaitability
unchanged; only non-test/non-doc source change `LeanIn/Runtime/Net.lean`; this
repository does not call `Pinned.local`/`withLocal` and needs no source
adaptation; compile-cone source-compatible.
The five service entry points — `start`,
`startMachine`, `startWildcard`, `startQueueGroup` and `startMachineQueueGroup`
— are in this tree: each takes a `Service` handle from `Connection.service` and
registers durable subscriptions on that handle's worker connection over all
four carriers — `tcp`, `tls`, `ws` and `wss` — through the per-worker
connection engine and its socket view, and serves the core responder model.
Per-worker registrations share one NATS queue group for load balancing,
separate subscriptions fan out, and an ordered or stateful service stays on one
worker's connection; a stopped worker closes its connection while the other
workers keep serving. Handler publishing on the IO `start` and
`startQueueGroup` routes is covered by
`packages/transport-leanin/tests/L4-service.contract.md`; one connection per
worker and the service topology are pinned by the service `wconn` and
`topology` selectors, and queue-group distribution, fault scoping and
end-to-end per-subscription ordering by the dispatch `hq`, `hf` and `hd`
selectors. The handle selectors `connection-handle`, `client-handle` and
`service-handle` run in the default client and service loops. The client
driver's focused `worker-local`, `worker-reconnect` and `worker-carriers`
selectors and the service driver's `wconn`, `topology`, `wildcard`, `overlap`,
`c2`, `service-without-hp4`, `handler-publish`, `handler-await` and
`handler-http` selectors are non-default focused commands; the three
`handler-*` selectors cover the compiled machine's `Capability.publish`,
`Capability.request` and `Capability.httpSend` behaviors (C14–C16 in
`packages/transport-leanin/tests/L4-machine-handler.contract.md`). The
dispatch driver's focused `hoff`, `shared`, `worker-source`, `pull-worker`,
`hoff-owner`, `hoff-destroy`, `pull-close`, `return-queued`, `compiled-loop`
and `compiled-local` selectors are likewise non-default. `compiled-loop`
evaluates ten relations over the elaborated `NatsTransport.LeanIn.Dispatch`
module environment rather than source text, and `compiled-local` evaluates eight
relations over `Dispatch.lean` source. The former `hoff-source` and
`cleanup-fault` selectors are not part of the driver.
`NatsTransport/LeanIn/JetStream.lean` supplies the JetStream adapter, and
`packages/transport-leanin/README.md` states the current interface.

Runnable examples live in `examples/`, outside the packages: they use the
packages from outside, the way a caller does, and each is a worked use of a
published interface. `examples/echo/` is the echo service and client;
`examples/jetstream-echo/` is a worker and client over a JetStream stream and
durable pull consumer, whose `scripts/test.sh` runs the round trip by default and
the terminal-malformed-work and failed-publication contracts by selector, each
against an isolated `nats-server` v2.15.3 with JetStream enabled, and whose
non-default `jetstream-echo-fault-server` refuses the first echo so the
redelivery is observable; `examples/jetstream-kv/` supplies the LeanIn host for
the core KV client and fourteen live contracts (KV1–KV14) over a bucket's writes,
reads, deletes, purges, history, watches, key enumeration and bucket lifecycle,
including KV14's domain-configured API/fetch prefix round trip with a
default-prefix control, each
against an isolated `nats-server` v2.15.3 with JetStream enabled and a temporary
store directory (`examples/jetstream-kv/README.md`); `examples/jetstream-object/`
supplies the LeanIn adapter for the core object client and fourteen contracts:
the multi-chunk lifecycle (JO1), JO3–JO11, JO13 and JO14 against an isolated
`nats-server` v2.15.3 with JetStream enabled and a temporary store, with JO14
domain-configured, a purge
failure (JO2) over a caller-supplied fake broker with no broker process and no
port, and a resume refusal (JO12) whose three broker cases — missing-prefix
refusal, stored-prefix-at-index-0 refusal with its index-1 control, and the
untouched-prefix control — run against the isolated broker while its two fake
cases — unsupported-response refusal and listed-prefix control — run over a
caller-supplied fake broker
(`examples/jetstream-object/README.md`);
`examples/jetstream-admin/` supplies the LeanIn hosts for the core administration
and snapshot/restore clients and twenty-two contracts (AD1–AD22) over a stream
lifecycle, a consumer lifecycle, the list/names pages, stream and consumer
configuration breadth, direct get, message get and delete, stream purge by
bounds and by subject filter,
account info and limits over the default `$JS.API.INFO` route, consumer pause/resume
with structured info, the consumer priority/pause configuration round trip AD15,
typed consumer priority-group info state AD16, general-publish `Nats-TTL` expiry,
`max_age` bound and typed refusals AD17, stream subject transforms config and
live transformed storage AD18, the multi-chunk snapshot and restore round trip
AD19, the typed snapshot/restore errors and subscription release AD20, the
domain-configured snapshot/restore prefix with verbatim server-returned chunk
subjects AD21, the default-window snapshot in-flight delivery and bounded-read
scenario AD22, the domain-configured admin/direct-get/publish
round trip AD13 and the static explicit-accounts mapped/imported prefix AD14 (no
operator-plane/JWT/resolver management), each against an isolated `nats-server`
v2.15.3 with JetStream enabled (AD11 with an explicit account-limits
configuration, AD13 and AD21 domain-configured, AD14 static explicit accounts;
`examples/jetstream-admin/README.md`);
`examples/jetstream-service/` supplies the caller and the two workers that run
the service binding's push and pull modes over the LeanIn transport, with five
command-line real-broker scenarios (JS1 push completion and acknowledgement, JS2
pull bounded window, JS3 failed-handler redelivery, JS4 pull failure exit, JS5
domain-configured service setup and push/pull fetch route with a default-prefix
control) and four binding scenarios (JSB3 grouped non-explicit refusals, JSB4
ungrouped push `.none` dispatch and pull `.none` refusal, JSB5 ungrouped push
`.all` cumulative order and refusals, JSB6 `.working` exposure and refusal), each against an
isolated `nats-server` v2.15.3 with JetStream enabled, and JS4 kills its broker
with `SIGKILL`;
`examples/jetstream-queue/` supplies a worker over a grouped explicit-ack push
consumer and the JQ1 driver, which runs the direct `Push.run` route as a gate
step and verifies the group in the `SUB` frame and one `+ACK` per delivery, while
grouped non-explicit policies are refused typed before transport by the Service
binding and `Push.run` (JSB3) and the flow runtime is outside JQ1;
`examples/jetstream-push-window/` runs PW1 (gate step) over a broker for capped
settlement order, the omitted default and a zero window refused, and PW1-CAP
(gate step) over a fake transport for the finite cap; `examples/service-micro/`
serves an ADR-32 definition through `Micro.build` and runs SM1–SM17 as gate
steps, with SM5, SM6, SM8, SM9 and SM17 configuration-only and SM1–SM4, SM7 and
SM10–SM16 against a broker;
`examples/jetstream-dlq/` runs a worker under `Nats.JetStream.Service.Policy` and
its JDP1–JDP4 as gate steps under the selectors `duplicate`, `dead-letter`,
`eviction` and `policy-boundary`; `examples/auth-nkey/` holds the fake-peer
client-route scenarios and the live NKey/seeded/bearer broker checks;
`examples/sys-plane/` supplies the LeanIn host (`SysPlaneSupport.lean`,
`TransportBridge.lean`) for the transport-neutral `Nats.Sys` client — typed
nats-server v2.15.3 server and account monitoring, server control, account
claims and user info — and five live scenarios: SP5 server monitoring and
bounded filter-mismatch collection, SP6 account monitoring with `PING`/`NSUBS`,
SP7 `RELOAD`/`LDM`/`KICK`, SP8 claims list/update/lookup/pack against an
operator + FULL directory resolver broker, and SP9 user info. Its `tests/` holds
the ADR-32 contract documents `SP1`–`SP9`, and `examples/sys-plane/README.md`
records the live-versus-pure coverage and limitations (pure-only
`ROUTEZ`/`GATEWAYZ`/`LEAFZ` and nonzero-duration `PROFILEZ`, empty `Connz`
`connections: null`, pure-only `CLAIMS.DELETE` and valid-absent-key lookup, and
direct targeted `$SYS.REQ.USER.<user>.INFO` empty identity).

The four JetStream clients and the three runtime loops are core modules, and
their adapters are the examples':
`Nats.JetStream.Kv.Client` sequences each bucket operation as a bounded
request/reply exchange or a bounded pull through its `Host` callbacks;
`Nats.JetStream.Object.Client` sequences object operations — including the
streamed `putFromSource` and `getToSink` over caller-supplied `Source` and `Sink`
callbacks, `info` with its stored-chunk listing, and `resumeUpload` by stored
chunk index or per-chunk digest — over `Broker.request`, `Broker.publish`, the
acknowledged `Broker.publishAck` and the bounded `Broker.pullBatch`
(`Nats/JetStream/Object/Client.lean:115`), with
`publishAck` the path a metadata write uses because a sealed stream drops a
no-reply publish; `Nats.JetStream.Admin.Client` sequences the closed eighteen-operation
administration set — stream, consumer, message and account operations over
`Api.Stream`, `Api.Consumer`, `Api.Msg`, `Api.Account` and the `Nats.JetStream.Get`
leaf — through a `Host` of one bounded request/reply exchange per request,
aggregating a listing's pages from the server-reported `offset + limit`; and
`Nats.JetStream.Snapshot.Client` sequences chunked stream snapshot and restore
— `snapshotStream` and `restoreStream` over `Api.Stream`'s snapshot/restore wire
shapes — through a `Host` of a bounded request/reply exchange, a publish and a
subscribe returning a `Subscription` with a bounded `nextWithin` and an
`unsubscribe`, acknowledging each reply-bearing snapshot chunk on the exact
server reply subject, treating a reply-less trailing partial chunk as valid and
unacknowledged, and streaming restore chunks and the terminator to the
server-returned deliver subject. A host must size a snapshot delivery
subscription to at least `Nats.JetStream.Snapshot.maxSubscriptionCapacity`
(`32769` messages), the worst-case `maxInflight + 1` offered by nats-server
v2.15.3's clamps (`chunk_size` 1 KiB..1 MiB, `window_size` 1 KiB..32 MiB,
`maxInflight = wndSize / chunk_size ≤ 32768`, including the reply-less trailing
partial chunk on a slot and the terminal message without a slot), or otherwise
guarantee no drop; the example `snapshotHost` sizes each snapshot delivery
subscription to it. Each
client carries `apiPrefix : ApiPrefix := .default` (the object client's
`create` takes that trailing parameter), and the LeanIn `Client.Config` carries
the same field for `Client.fetch`; configured prefixes move only JetStream
API/fetch request subjects while KV `$KV...`/object `$O...` data subjects,
payloads, headers, acknowledgement parsing and server-returned snapshot ack and
restore-deliver subjects stay unchanged. None
imports a transport or a package, so the
core carries no socket; the examples map those seams onto the LeanIn transport
(through their local `TransportBridge`) and own the connection's lifetime. The
snapshot/restore bounded receive is built on the existing `TransportBridge`
subscription runtime in the example, with no `packages/transport-leanin` change.
The
service example likewise supplies the runtime loops' operations. The LeanIn
submit adapter is a package module
(`NatsTransport/LeanIn/JetStream.lean`); it compiles and drives the pure `Submit`
model — including the optional per-message `Nats-TTL` and its pre-exchange
validation — and is not an advertised route. Its `submit` path is exercised by JS1–JS3
through `JetStreamServiceCaller` under the service's local `nats-server` v2.15.3
scenarios — service-composition coverage, not a dedicated adapter-package broker
contract. The example packages' checks therefore build the KV, object,
administration, snapshot/restore and system-plane adapters, while `nats-test`
checks the models, drives the runtime loops, exercises the snapshot/restore
client through scripted operations and fakes, and checks the system-plane
models and client operations over deterministic fake hosts.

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
(`Nats/Headers.lean`) is the only encoder; it writes the canonical `NATS/1.0`
block at exactly `HeaderBlock.encodedSize` bytes, or refuses a block
`parseHeaders` could not have produced before writing any byte. The pure
`Nats/Headers/Builder.lean` module adds the checked from-pairs constructor
`HeaderBlock.fromPairs` and the exact-byte-key merge helpers
`HeaderBlock.mergeFields` and `Nats.Headers.mergeHeaders`, and `Nats.lean`
exports it; there is no field-accessor layer.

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

1. Create `packages/<name>/lakefile.toml` with `[[require]] name = "leanin-nats"` and a
   relative `path` back to the root; keep the package's own dependencies there.
   The exception is a native C target: Lake 4.35's TOML has no key for a C
   source, so `auth-nkey` uses `lakefile.lean` with its C target, archive and
   link libraries (`-lcrypto` for the signer). A package that only links a
   dependency's bridge names the system libraries at package level instead, as
   `leanin-nats-transport` names the LeanIn, OpenSSL and libuv link libraries its
   native drivers need. OpenSSL is in the flake's shell and check inputs.
2. Build it with `lake build` from its directory, and add its build and checks
   to `scripts/check.sh` so the workspace gate runs them.
3. Say in the package's `README` what evidence it carries: the checks it runs,
   any proof it adds, and which dependency (a runtime, a crypto library) is
   trusted rather than proven.

The workspace gate is `nix develop -c bash scripts/check.sh`; it builds the
core, runs `nats-test`, and then runs `packages/auth/scripts/test.sh` (pure and
live), the auth-nkey pure checks, flow contract and live script, the echo and
JetStream echo builds, the JetStream echo's three live scenarios (the round
trip, terminal malformed work, and a failed echo publication recovered by
redelivery), the JetStream KV example's fourteen contracts (KV1–KV14), the object
example's fourteen (JO1, JO3–JO11, JO13 and JO14 against an isolated broker,
with JO14 domain-configured; JO2 over
a caller-supplied fake; JO12's three broker cases — missing-prefix refusal,
stored-prefix-at-index-0 refusal with its index-1 control, and the
untouched-prefix control — and its two fake-`Broker` cases —
unsupported-response refusal and listed-prefix control), the administration
example's build and twenty-two contracts (AD1–AD22, including domain-configured
AD13 and AD21, static explicit-accounts mapped/imported prefix AD14, the
priority/pause configuration, priority-group info, general publish `Nats-TTL`
and stream subject-transform scenarios AD15–AD18, the snapshot/restore
round-trip, typed-error, domain-prefix and default-window in-flight/bounded-read
scenarios AD19–AD22), the service
example's build and nine live scenarios (JS1 push
completion and acknowledgement, JS2 pull bounded window, JS3 failed-handler
redelivery, JS4 pull failure exit, JS5 domain-configured service setup and
push/pull fetch route, JSB3 grouped non-explicit refusals, JSB4 ungrouped push
`.none` dispatch and pull `.none` refusal, JSB5 ungrouped push `.all` cumulative
order and refusals, JSB6 `.working` exposure and refusal), the queue,
push-window, service-micro and dead-letter examples' builds and their twenty-four
live steps (JQ1; PW1 and PW1-CAP; SM1–SM17; and JDP1–JDP4, selectors
`duplicate`, `dead-letter`, `eviction` and `policy-boundary`), the system-plane
example's build and five live scenarios (SP5 server monitoring, SP6 account
monitoring, SP7 server control, SP8 account claims, SP9 user info, each against
a loopback `nats-server` v2.15.3), as separate
steps, and the `leanin-nats-transport` contract drivers.
The domain/prefix scenarios run against `nats-server` v2.15.3, pair configured
subjects with same-run default-prefix controls, use static explicit accounts
only for the mapped-prefix case, and claim no operator-plane account
management or domain-token acknowledgement shape.
LeanIn is explicit in the script, which builds the package's six drivers
(channel, client, service, dispatch, JetStream and standalone cluster) and names
their selectors, so its plain TCP and WebSocket channel selectors, the client `tcp`, `ws`,
`lifecycle`, `errors`, `cross-call`, `released-loop`, `connection-handle` and
`client-handle` selectors plus the fetch run, the service `service`, `machine`,
`drain`, `failure` and `service-handle` selectors, the dispatch `ar`, `ha`,
`hc`, `hb`, `hw`, `hf`, `hq`, `hd` and `ec` selectors, and the
broker-backed JetStream driver's selectors (`c1`–`c6`, `c7a`, `c7b`, `c8`,
`c9`, `kv`, `object`, `flow`, `try-next`, `pull`, `push`, `broker`) run by
default. The slow set — `scripts/check-slow.sh` or `NATS_LEAN_SLOW=1` — holds
LeanIn's channel and client TLS and `wss://` selectors (including the channel
`tls-mtls`, `tls-server-name`, `tls-insecure-refused`, `tls-facts`,
`tls-reload`, `wss-server-name` and `wss-mtls` selectors and the client
`tls-required`, `connection-tls-facts`, `client-tls-config` and
`client-wss-config` selectors), the client cluster discovery and failover
selector (`cluster`, CD1–CD5), the service `tls`
selector and the channel `wsf` framing probe, not the default gate. The LeanIn
boundary's observed coverage is the channel `tls1`–`tls8`, `wss1`–`wss3` and
`wsf` selectors, the channel `tls-mtls` (TLS10–TLS11), `tls-server-name`
(TLS12), `tls-insecure-refused` (TLS13), `tls-facts` (TLS14), `tls-reload`
(TLS15), `wss-server-name` (WSS8) and `wss-mtls` (WSS9) selectors, the client
`tls`/`wss` selectors including the ported TLS2/3/5/8/9 relations and the new
`client-tls-config` (C25), `client-wss-config` (C26), `tls-required` (C23) and
`connection-tls-facts` (C24) selectors, the cluster driver's `cluster` selector
(CD1–CD5: seed and advertised `INFO.connect_urls` pool, live two-node failover
with subscription delivery, multi-seed order, later-`INFO` update and caller
close/drain no failover, over plaintext `tcp` and controlled loopback peers;
`packages/transport-leanin/tests/L8-client-cluster-failover.contract.md`), and
the service `tls` selector. Channel WSS2 passes with the exact TLS refusal
`the server's certificate chain did not verify`; the untrusted connection
receives no Upgrade. TLS2/3/5 are kept-as and ported, TLS7 is ported to the
service driver, and TLS8/9 are ported with the `.transport` nested-cause
category rename so an abrupt idle verified close remains observed.
The shared `sc_tls` v0.9.0 session is a direct dependency of the LeanIn
transport package, along with `leanin` and the three sc-http-lean packages
(`http`, `«transport-leanin»` and `«websocket-leanin»`); `flake.nix` stages the
full sc-http-lean tree under `.lake/packages/sc-http-lean` with overrides for
all three and the same staging in every example; the dependency contract
`packages/transport-leanin/tests/L0-pin-migration.contract.md` M7 pins those
declarations, manifests and staging blocks (with M2–M5 retained).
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
The shared `sc_tls` v0.9.0 OpenSSL session is trusted native code as well:
OpenSSL makes the trust, chain and host-name decisions for the LeanIn
transport's direct `tls://` and `wss://` TLS peers reached through it, and the
contracts observe the refusals and the accepted connections rather than proving
that a peer was verified. `packages/transport-leanin` drives that session for
direct `tls://` through its own `Tls.lean` adapter; for `wss://` the endpoint's
`caFile`, `clientCertFile`/`clientKeyFile` and `serverName` override
(`tlsServerName`) are mapped into `WebSocketLeanin`'s `TransportLeanin.Config`,
whose `TransportLeanin` drives the same shared `sc_tls` v0.9.0 session before
the Upgrade; no transport reimplements the bridge. The package's `Tls.Config`
extends `caFile` with the client identity pair, `serverName` override and the
refused `insecureSkipVerify := true` (mandatory verification; sc-tls-lean #26),
exposes `Tls.Facts` (#27), and reads the certificate/key/CA files per new
session. `sc_tls` v0.9.0 keeps the client
`Tls.Session`, `Tls.Config` and `Tls.Error` unchanged, keeps `Tls.Handshake`
available and not adopted, and adds `Tls.Server` (server-mode record session),
available and not adopted. sc-http-lean v0.36.0 moves the pin compile-cone
source-compatible with no compatibility shim, no production source adaptation
and no nats-relevant API change (sc_tls v0.9.0 unchanged), leaving the
`WebSocketLeanin` client surface unchanged; it carries the earlier
HTTP-client/H2 and W3/adapter surfaces and adds #260's server H2 start/complete
telemetry and `HttpOtel.ServerH2StartAdapter`, #261's client
`CallOptions`/parenting/lifecycle token/destination-role redaction, and #262's
unified H1/h2c and TLS H1/H2 streaming-sink routes — opt-in/inert or
client-facade surfaces not adopted here (no feature adoption). It carries
#251's end-to-end HTTP/3 client benchmark (loopback-only),
#252's explicit client protocol policy (auto negotiation never selects or
probes H3; H3 is opt-in), #254's `TransportQuic` congestion-write retry and
congestion-refusal retry, and #248's `tlsServerName` server-name override
(adopted here), and fixes #253's `TransportStd` HTTPS `BodySource` upload
across TLS records (not adopted here); its carried HTTP-client/H2 surface is
`Http.H2.ReceiveWindowSettings`/`h2ReceiveWindow`, incremental `maxBodyBytes`
on retaining HTTP/2 streaming, the async shared-Executor helpers
`Client.runOn`/`openStreamOn`/`closeAsync`,
`Standalone.newOn`/`runOn`/`openStreamOn`/`closeOn`, `StreamHandle.*On`, typed
`Error.streamProtocol`, `Error.unprocessedFor?` and
`StreamHandle.unprocessed?`, the non-retaining HTTPS H2 body-source and the
mixed H2/H1 benchmark, with package code adapted where hand-written
`runWithAbort` wrappers exist; sc_tls v0.9.0 is unchanged. Its H2
non-retaining client streaming (#240, `retainBody := false`), adaptive HTTPS
`.negotiate` ALPN backend (#241), server-side TLS (#238,
`packages/http-server-leanin`), H1 streaming-sink `Expect: 100-continue`
policy (#242, `packages/http-server-leanin`), standalone HTTP/3 (#249,
`packages/transport-quic`) and `Tls.Server` are available and not adopted,
deferred migrations; LeanIn v0.36.0 is an additive public API release with no
public API change to existing run/spawn/spawnAwait signatures and no new
classifier, effect-verb or awaitability row: #334 adds
`Pinned.local`/`Pinned.withLocal` for ambient `Task.Local` in `Pinned`
computations with lexical restore, entry seeding from firing `Task.Ctx.local`,
propagation through `Pinned` ops/derived contexts, compiled/hand-written
`Task.EAsync` wrappers seeing `ctx.«local»`, and per-request keep-alive
installation via `withLocal`; existing `Pinned` signatures/awaitability
unchanged; only non-test/non-doc source change `LeanIn/Runtime/Net.lean`; this
repository does not call `Pinned.local`/`withLocal` and needs no source
adaptation; compile-cone source-compatible.
sc-http-lean's `WebSocketLeanin` over `TransportLeanin` is trusted for the
WebSocket dial, HTTP Upgrade, RFC 6455 framing/reassembly, message and fragment
bounds, ping/pong, close handshake and close-code parsing at pinned rev
`fa1034d2…`, with its own contracts in `Http/WebSocket/*`,
`packages/websocket-leanin/check/*` and `tests/websocket/*`; the package adapter
and contracts observe only the NATS-visible behavior on top of it.
